// Structured agent results: result file/sentinel parsing, sanitizing and the result nudge. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { lstatSync, readFileSync } from 'node:fs';
import { isPlainObject } from '../lib/hires.mjs';
import { isResultPathConfined } from './agent-result-path.mjs';
import { AGENT_RESULT_KEY } from './task-envelope.mjs';
import { MAX_CAPTURE_BYTES } from './harness-shell.mjs';

// Structured result channel (agent → harness). A coding CLI streams a lot of
// noisy prose/tool output on stdout, so scraping it for the job's structured
// result is fragile. Instead the harness hands the agent a private file path in
// `AGENT_RESULT_FILE`; the agent writes a JSON object of *job result variables*
// there (e.g. `{ "status": "needs_input", "question": "…" }`). The harness reads
// it after the run and merges those variables into the job's completion, so the
// model sees them as first-class outputs. A `::nano:result:: {json}` stdout
// sentinel (or a trailing ```json fence) is honoured as a fallback for agents
// that cannot write the file. The harness stays app-agnostic: it merges whatever
// object the agent returns; the *app's prompt* owns the field vocabulary.
export const AGENT_RESULT_FILE_ENV = 'AGENT_RESULT_FILE';
// #283: an agent run is headless, so any git command that launches an editor
// would block until the tool timeout kills the run (which then ends with no
// result). Point every editor git might spawn at a non-interactive no-op so
// `commit` (no -m), `rebase -i`, `merge`/`revert` (no --no-edit) and `tag -a`
// (no -m) return at once instead of hanging. The no-op value is `:` — NOT
// `true`. Git's editor launcher (launch_specified_editor in editor.c)
// special-cases the exact value `:`: `strcmp(editor, ":")` is 0, so it skips
// launching any child process or shell altogether and treats the on-disk
// (unchanged) buffer as accepted. Because no process is spawned, the no-op
// needs NO executable on PATH and NO shell — which is what keeps it working on
// supported Windows host runs and in minimal environments where a standalone
// `true` executable may be absent (a bare `true` relies on git exec'ing or
// shelling out to a real `true` binary, and can fail with "cannot run true"
// where that binary is missing). This is the SINGLE source of truth, applied
// unconditionally at the runAgentJob boundary for EVERY job (repo-provisioned
// or not) and also folded into provisioning's gitEnv so finalizeGit's own
// rebase inherits it.
export const EDITOR_NOOP_VALUE = ':';
export const EDITOR_NOOP_ENV = Object.freeze({
  GIT_EDITOR: EDITOR_NOOP_VALUE,
  GIT_SEQUENCE_EDITOR: EDITOR_NOOP_VALUE,
  EDITOR: EDITOR_NOOP_VALUE,
  VISUAL: EDITOR_NOOP_VALUE,
});
export const RESULT_SENTINEL = '::nano:result::';
// Completion keys the harness owns — an agent's returned result can never
// overwrite these (nor anything in the reserved `io.nanobpm.*` namespace), so a
// stray `output`/`exitCode`/git field in the agent's JSON can't corrupt the
// audit envelope or process bookkeeping.
export const RESERVED_RESULT_KEYS = new Set([
  AGENT_RESULT_KEY, 'output', 'exitCode', 'agent', 'truncated',
  'branch', 'commits', 'pushed', 'pullRequest', 'forcedReap',
  // The host-authored Git result contract (issue #231): these carry the "push
  // rejected" signal, the recovery SHAs, and the branch-mismatch detail into
  // io.nanobpm.agentResult. Reserve them alongside branch/commits/pushed so
  // untrusted agent output cannot inject/shadow them as top-level completion vars
  // and spoof the finalize contract downstream (thread 6772). `scanError` marks an
  // INCOMPLETE local scan (partial strandedCommits, no push attempted) distinctly
  // from a rejected push — reserve it too so an agent can't forge it. `pushError`
  // is the host-authored "the push was ATTEMPTED and rejected" detail — reserve it
  // alongside `pushFailed` so an untrusted agent result cannot emit a top-level
  // `pushError` that spreads into the completion vars and forges the git-failure
  // signal for consumers (the nested envelope is host-built and correct, but the
  // flat completion vars must not be spoofable).
  'pushFailed', 'pushError', 'strandedCommits', 'branchMismatch', 'scanError',
  // `worldMarker` is the host-authored world-restore marker (buildWorldMarker,
  // nano-workforce #324): shape `{commitSha, effects}`, emitted ONLY on a real push
  // with a 40-hex head. It is spread into the completion vars AFTER the agent's
  // sanitized result, but ONLY when the host actually built one — so without
  // reserving it here an agent-supplied `worldMarker` survives sanitizeResultVars
  // and, whenever this round produced no host marker (no push, or an abbreviated
  // head SHA), leaks through UNSHADOWED into the completion. That forges a world
  // push-checkpoint / points world-restore at an arbitrary SHA, so reserve it
  // alongside the other host-owned git-result keys (thread 4117276817).
  'worldMarker',
  // `resumeFromCheckpoint` is the host/process-owned resume pointer (issue #295):
  // the plugin writes it at the PROCESS scope so a re-entered (new element
  // instance) activation can find the predecessor's WIP checkpoint. When it is a
  // bare STRING it is trusted as an EXPLICIT, occurrence-authoritative ref that
  // BYPASSES both the elementId correlation AND the ambiguity guard
  // (resumeRefIsExplicit). Because a successful agent result is merged into the
  // process variables, an unreserved `resumeFromCheckpoint` lets an untrusted
  // harness emit a bare-string ref that a later activation then trusts as
  // occurrence-authoritative — restoring an ARBITRARY WIP ref from the repository
  // with no correlation or guard. Reserve it so the agent result can never inject
  // or shadow the host/process-owned pointer (Copilot review on #296, thread
  // 4243776734).
  'resumeFromCheckpoint',
]);

// Parse `text` as a JSON object, returning it only when it is a plain object.
// Never throws — malformed agent output degrades to `null`.
export function parseAgentResultObject(text) {
  if (typeof text !== 'string' || !text.trim()) return null;
  try {
    const v = JSON.parse(text);
    return isPlainObject(v) ? v : null;
  } catch { return null; }
}

// Read + parse the agent's result file, if it wrote one. Best-effort; a missing
// or malformed file is treated as "no structured result". The file is
// agent-controlled, so guard against a symlink or an oversized payload (DoS):
// only a regular file no larger than the cap is read. A well-formed result is a
// tiny JSON object, so the cap is generous.
export const MAX_RESULT_FILE_BYTES = 1_048_576; // 1 MiB
export function readAgentResultFile(path, root = null) {
  if (!path || (root && !isResultPathConfined(path, root))) return null; // #335: no symlinked ancestor
  try {
    const st = lstatSync(path); // lstat: never follow a symlink the agent planted
    if (!st.isFile() || st.size > MAX_RESULT_FILE_BYTES) return null;
    return parseAgentResultObject(readFileSync(path, 'utf8'));
  } catch { return null; }
}

// Fallback extraction from stdout, robust to the surrounding transcript: prefer
// the LAST `::nano:result:: {json}` sentinel line (cheapest + most explicit),
// else the LAST ```json fenced block. "Last wins" so a re-stated result
// supersedes an earlier draft.
export function parseResultFromStdout(stdout) {
  if (typeof stdout !== 'string' || !stdout) return null;
  const lines = stdout.split(/\r?\n/);
  for (let i = lines.length - 1; i >= 0; i--) {
    const idx = lines[i].indexOf(RESULT_SENTINEL);
    if (idx === -1) continue;
    const obj = parseAgentResultObject(lines[i].slice(idx + RESULT_SENTINEL.length).trim());
    if (obj) return obj;
  }
  // Match the opening fence tolerantly (optional language tag, CRLF or LF) so a
  // Windows agent's `\r\n` output still parses.
  const fences = [...stdout.matchAll(/```[^\n]*\r?\n([\s\S]*?)```/g)];
  for (let i = fences.length - 1; i >= 0; i--) {
    const obj = parseAgentResultObject(fences[i][1].trim());
    if (obj) return obj;
  }
  return null;
}

// The domain result variables an agent may return: the parsed object with the
// harness-reserved keys (and the `io.nanobpm.*` namespace) stripped, so it can
// never clobber the audit envelope, transcript, or git facts. The agent's output
// is untrusted, so build the result on a null-prototype object and drop the
// prototype-pollution keys — a merged `__proto__`/`constructor`/`prototype`
// must never mutate object prototypes when spread into the job completion.
export const PROTO_POLLUTION_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
export function sanitizeResultVars(obj) {
  if (!isPlainObject(obj)) return {};
  const out = Object.create(null);
  for (const [k, v] of Object.entries(obj)) {
    if (RESERVED_RESULT_KEYS.has(k)) continue;
    if (PROTO_POLLUTION_KEYS.has(k)) continue;
    if (k.startsWith('io.nanobpm.')) continue;
    out[k] = v;
  }
  return out;
}

// The transport protocol a worker will ACTUALLY use, which is what the startup
// command↔protocol mismatch check must be evaluated against (issue #275
// follow-up). A container sandbox runs the harness over the pipe path today
// REGARDLESS of the declared `protocol` (runAgentJob's `void protocol`), so its
// effective protocol is always `pipe` — an ACP selector baked into a container
// profile's command (`command: nano-coder --acp`, `protocol: acp`) would still
// feed plain JSON to an ACP-speaking harness (the same empty-husk mismatch),
// which the host-only `!isContainer` guard used to miss. Reducing the effective
// protocol to `pipe` for containers makes detectProtocolMismatch flag exactly
// that case while still passing a plain (non-ACP) container command.
export function effectiveHarnessProtocol(protocol, isContainer) {
  return isContainer ? 'pipe' : String(protocol || 'pipe').trim().toLowerCase();
}

// Result-nudge (#678). A weak / non-Claude agent can finish a result-contract
// job (exit 0, real work done) yet never emit the machine-readable result — the
// downstream gateway then falls through to its default (e.g. a completed review
// silently re-waits instead of converging). Rather than accept the empty result,
// give the agent exactly ONE bounded "emit your result now" turn, feeding back
// its own prior output, in the SAME workspace. This never redoes work; it only
// recovers a dropped result. Bounded independently of the main run so a second
// hang can't double a long idle window.
export const NUDGE_IDLE_TIMEOUT_MS = 120_000;
export const NUDGE_HARD_CAP_MS = 300_000;
// Cap the prior transcript we echo back so a huge run can't blow the nudge prompt.
// This is a UTF-16 code-unit (character) cap, not a byte cap: `String.slice`
// counts code units, so with multi-byte output the byte size may be larger.
export const NUDGE_CONTEXT_CAP_CHARS = 24_000;

// The bespoke prompt for the re-emit turn: derive the status from the work the
// agent already did, write ONLY the result, change nothing else.
// ACP `StopReason` values (#301). Only `end_turn` means the agent finished its
// turn on its own; anything else (`max_turn_requests`, `max_tokens`, `refusal`,
// `cancelled`, …) means the turn was CUT OFF, so the work may be incomplete.
export function acpStopReasonFrom(promptResult) {
  const r = promptResult?.stopReason;
  return typeof r === 'string' && r.trim() ? r.trim().slice(0, 64) : null;
}
export function isTruncatedStopReason(stopReason) {
  return typeof stopReason === 'string' && stopReason !== '' && stopReason !== 'end_turn';
}

export function buildResultNudgePrompt(priorStdout, { hasResultFile = true, stopReason = null } = {}) {
  const ctx = typeof priorStdout === 'string' ? priorStdout.slice(-NUDGE_CONTEXT_CAP_CHARS) : '';
  // #301: never ASSERT completion. A budget-cut turn gets a bounded continuation
  // that asks the agent to preserve its work and report honestly; a clean
  // end_turn gets a softened re-emit that still allows `blocked`.
  const intro = isTruncatedStopReason(stopReason)
    ? [
        `Your previous turn was CUT OFF before you finished (stop reason: ${stopReason}).`,
        'You did NOT emit a machine-readable result, and the task may be INCOMPLETE.',
        '',
        'Do not start new work. If you have uncommitted changes that belong to the task,',
        'commit them (`git commit -s`) so they are not lost. gh and git work normally',
        'through the broker; denied: gh auth token/status -t, aliases and extensions,',
        'host file paths, other hosts.',
        'Then report your TRUE status as a single flat JSON object of result variables.',
        'Use "blocked" (with a "summary" and a "question" explaining what remains) unless',
        'you actually delivered the full task (e.g. the PR is open). Never claim',
        '"completed" for work that was not committed and delivered.',
        '',
      ]
    : [
        'Your previous turn ended, but you did NOT emit a machine-readable result, so',
        'the orchestrator cannot read your status and the run cannot advance.',
        '',
        'Do NOT redo the work, re-run tools, edit files, push, or open/modify a PR. Just',
        'report your TRUE status for the work so far: a single flat JSON object of your',
        'result variables (at minimum {"status":"..."}). If the task is not actually',
        'finished, report "blocked" with a "summary" and a "question" — do not claim',
        'completion for work you did not deliver.',
        '',
      ];
  // When the harness could not create the result file, AGENT_RESULT_FILE is NOT
  // exported (runAgentJob only sets it for a truthy resultFile), so the usual
  // "write to $AGENT_RESULT_FILE" instruction is impossible. Lead with the stdout
  // sentinel in that case so weaker agents don't waste the turn chasing an unset
  // env var; otherwise keep the file the primary path with the sentinel fallback.
  const how = hasResultFile
    ? [
        'Write it to the file named by the AGENT_RESULT_FILE environment variable, e.g.:',
        '',
        '    printf \'%s\' \'{"status":"...","summary":"..."}\' > "$AGENT_RESULT_FILE"',
        '',
        'If you truly cannot write that file, print exactly one line: ::nano:result:: {json}',
      ]
    : [
        'The AGENT_RESULT_FILE environment variable is unset/empty in this run, so you',
        'CANNOT write a result file. Instead, print exactly one line to stdout:',
        '',
        '    ::nano:result:: {"status":"...","summary":"..."}',
      ];
  return [
    ...intro,
    ...how,
    '',
    'Your previous output (reference — derive the status/summary from it):',
    '-----',
    ctx,
  ].join('\n');
}

// Given a finished agent run, decide whether it dropped its result and, if so,
// perform ONE re-emit nudge via the injected `rerun(nudgeText)` (which re-invokes
// the agent in the same workspace, writing to the same AGENT_RESULT_FILE).
// `rerun` is injected so this is unit-testable without a real model. Returns the
// (possibly appended) stdout and whether a nudge was attempted; the caller reads
// the structured result from the result file / stdout afterwards as usual.
// Cap a string to MAX_CAPTURE_BYTES of UTF-8 keeping the TAIL (so a trailing
// `::nano:result::` sentinel / fenced JSON block survives the trim) and skipping
// any partial leading continuation byte so we start on a char boundary. Mirrors
// the per-stream capture cap for the nudge's post-concatenation stdout. Returns
// `{ text, truncated }`.
export function capStdoutTail(s) {
  const buf = Buffer.from(s, 'utf8');
  if (buf.length <= MAX_CAPTURE_BYTES) return { text: s, truncated: false };
  let start = buf.length - MAX_CAPTURE_BYTES;
  while (start < buf.length && (buf[start] & 0xc0) === 0x80) start += 1;
  return { text: buf.subarray(start).toString('utf8'), truncated: true };
}

// #301: statuses that already report an honest non-success; left untouched.
// `needs_input` belongs here too: it is a supported non-success result that
// carries the actual `question` a human must answer. Rewriting it to `blocked`
// would replace that question with the generic budget-retry prompt and lose the
// information needed to unblock the task (Copilot review on #302, "previously
// missed" — see agent-workers.test.mjs for needs_input as a supported status).
export const HONEST_NON_SUCCESS_STATUSES = new Set(['blocked', 'escalated', 'failed', 'incomplete', 'needs_input']);
export function isWorkDelivered(git) {
  if (!git) return false;
  // A PR only proves delivery while it is OPEN or MERGED. `reconcileAgentPr`
  // searches `--state all`, so `found: true` also matches a CLOSED, unmerged PR
  // — e.g. an old, abandoned PR on the same branch. Treating that as delivered
  // would leave a claimed `completed` result unchanged for work that never
  // shipped, so a closed-unmerged PR is NOT delivery proof (Copilot review on
  // #302, discussion_r4464312576). `state` is the gh `pr list` field
  // (OPEN/CLOSED/MERGED); an absent/unknown state fails closed (not delivered).
  if (git.pr?.found) {
    const state = typeof git.pr.state === 'string' ? git.pr.state.trim().toUpperCase() : '';
    if (state === 'OPEN' || state === 'MERGED') return true;
    // CLOSED (unmerged) or unknown: fall through to the commit proof below.
  }
  return git.pushed === true && Array.isArray(git.commits) && git.commits.length > 0;
}
// Given the picked raw result of a run whose ACP turn ended with `stopReason`,
// return an honest `blocked` result when the turn was cut off (non-`end_turn`)
// and the work was NOT verifiably delivered. Otherwise return `raw` unchanged.
export function downgradeBudgetStopResult(raw, { stopReason, git } = {}) {
  if (!isTruncatedStopReason(stopReason)) return raw;
  if (isWorkDelivered(git)) return raw;
  const status = isPlainObject(raw) && typeof raw.status === 'string' ? raw.status.trim().toLowerCase() : null;
  if (status && HONEST_NON_SUCCESS_STATUSES.has(status)) return raw;
  const prior = isPlainObject(raw) && typeof raw.summary === 'string' && raw.summary.trim() ? ` Agent's own summary: ${raw.summary.trim().slice(0, 2000)}` : '';
  const msg = `The agent's turn was cut off (stopReason=${stopReason}) before it delivered the task (no PR found, no commits pushed).${prior}`;
  return {
    ...(isPlainObject(raw) ? raw : {}),
    status: 'blocked',
    summary: msg,
    question: `Agent run stopped early (${stopReason}) without delivering. Retry with a larger budget, or recover the WIP checkpoint and continue?`,
    stopReason,
    claimedStatus: status,
  };
}
