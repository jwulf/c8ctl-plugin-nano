// Capture cap, PTY loading, shell-word parsing of harness command lines and ACP protocol helpers. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { accessSync, chmodSync, constants, existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { requireFromHere } from '../lib/runtime.mjs';
import { isPlainObject } from '../lib/hires.mjs';

// ---- One-shot capture (shared by host + container executors) ---------------
export const MAX_CAPTURE_BYTES = 1_048_576; // 1 MiB per stream

// macOS: node-pty starts every child through its `spawn-helper`, which the npm tarball ships without
// the execute bit, so each spawn fails with "posix_spawnp failed" (issue #637). Set the bit; false when
// it cannot be set (e.g. a root-owned install), so the caller falls back to a pipe.
export function ensurePtyHelperExecutable(ptyDir, { platform = process.platform, arch = process.arch } = {}) {
  if (platform !== 'darwin') return true;
  // Same order as node-pty's own native-module lookup.
  const dir = ['build/Release', 'build/Debug', `prebuilds/${platform}-${arch}`].map((d) => join(ptyDir, d)).find((d) => existsSync(join(d, 'pty.node')));
  if (!dir) return true; // a layout we don't know: let node-pty decide
  const helper = join(dir, 'spawn-helper');
  try { accessSync(helper, constants.X_OK); return true; } catch { /* not executable */ }
  try { chmodSync(helper, 0o755); return true; } catch { return false; }
}

// ---- PTY capture (C3 #42 — full terminal for roles opted into `terminal: pty`)
// node-pty is a NATIVE, OPTIONAL dependency: a role that runs its harness on a
// real PTY needs it, but the vast majority of workers run on plain pipes, and we
// must never let a missing/failed native build break `npm install` or the test
// suite on stock Node. It is therefore an optionalDependency, lazily required
// only when a PTY role actually runs, and memoized. Returns null when it is not
// installed so the caller can fall back to a pipe.
export let ptyModuleCache; // undefined = not tried; null = unavailable; object = loaded
export function loadPtyModule() {
  if (ptyModuleCache !== undefined) return ptyModuleCache;
  try {
    const pty = requireFromHere('node-pty');
    ptyModuleCache = ensurePtyHelperExecutable(dirname(requireFromHere.resolve('node-pty/package.json'))) ? pty : null;
  } catch {
    ptyModuleCache = null;
  }
  return ptyModuleCache;
}

export function ptyAvailable(ptyFactory) {
  if (process.platform === 'win32') return false;
  // An injected factory only counts if it actually looks like a node-pty
  // factory (has a spawn()); a bad injection degrades to the pipe fallback
  // rather than routing to the PTY path and failing the job.
  if (ptyFactory) return typeof ptyFactory.spawn === 'function';
  return loadPtyModule() != null;
}

// Split a shell command line into WORDS. A shell WORD is a contiguous run of
// quoted and/or unquoted segments with no whitespace between them (so `FOO='a b'`
// is ONE word), which is why a naive `\S+` split is wrong. Returns each word with
// its shell quoting stripped (POSIX single-quotes AND double-quotes). Shared by
// ensureAcpFlag (via unquoteShellWord) and the shell-wrapper descent below.
export function unquoteShellWord(tok) {
  let out = '';
  const seg = /'((?:[^']|'\\'')*)'|"((?:[^"\\]|\\.)*)"|([^\s'"]+)/g;
  let m;
  while ((m = seg.exec(tok)) !== null) {
    if (m[1] !== undefined) out += m[1].replace(/'\\''/g, "'");
    else if (m[2] !== undefined) out += m[2].replace(/\\(["\\$`])/g, '$1');
    else out += m[3];
  }
  return out;
}
export function tokenizeShellWords(commandLine) {
  const words = commandLine.match(/(?:'(?:[^']|'\\'')*'|"(?:[^"\\]|\\.)*"|[^\s'"]+)+/g) || [];
  return words.map(unquoteShellWord);
}

// A shell wrapper runs its `-c <script>` argument through a shell, so an ACP
// selector INSIDE that script is live even though the top-level tokenizer sees
// only the wrapper (`sh -c 'nano-coder --acp'`). Return the inner <script> so the
// selector scan can descend into what the wrapper actually launches; null when the
// line is not a recognised `<shell> [-opts] -c <script>` wrapper (thread 4118471822).
//
// The shell need not be word 0: a profile may prefix it with a run of environment
// assignments (`FOO=1 sh -c …`) or an `env` wrapper (`env FOO=1 sh -c …`,
// `env -i sh -c …`). Skip that leading prefix — assignments, the `env` command and
// its options/assignments — so the shell lookup lands on the real shell token
// (thread 4118560608). Mirrors the leading-assignment skip in ensureAcpFlag.
export const WRAPPER_SHELL_BASENAMES = new Set(['sh', 'bash', 'dash', 'zsh', 'ash', 'ksh']);
// A leading `NAME=value` environment assignment (POSIX name, `=` present).
export const ENV_ASSIGNMENT_RE = /^[A-Za-z_][A-Za-z0-9_]*=/;
// The shell-word tokenizer regex (a run of quoted/unquoted segments with no
// whitespace between them). Shared so both the read (`shellWrappedScript`) and
// the rewrite (`ensureAcpFlag`'s wrapper injection) tokenize identically.
export const SHELL_WORD_RE = /(?:'(?:[^']|'\\'')*'|"(?:[^"\\]|\\.)*"|[^\s'"]+)+/g;
// Locate the `-c <script>` payload of a shell wrapper. Returns the RAW tokens
// (quoting preserved) and the index of the `<script>` token — or null when the
// line is not a recognised `<prefix> <shell> [-opts] -c <script>` wrapper. The
// prefix-skip (leading `NAME=value` assignments / an `env` wrapper) and the
// shell/`-c` detection live here ONCE, shared by `shellWrappedScript` (which
// just reads the inner script) and `ensureAcpFlag` (which rewrites it to inject
// the ACP flag INSIDE the script) so the two can never drift.
// Skip a leading `NAME=value` env-assignment run and an optional `env` wrapper
// (`env` itself, its options `-i`/`--null`/`-u NAME`/bare `-`, and any
// assignments it carries) to reach the index of the REAL command token. Shared
// by `locateShellWrapperScript` (to find the wrapping shell past the prefix) and
// `ensureAcpFlag` (to find the command token for the `*-acp` adapter check) so an
// `env`-wrapped adapter (`env claude-agent-acp`, `env FOO=1 claude-agent-acp`) is
// unwrapped identically on both paths — otherwise the adapter check treats `env`
// as the executable and misses the selector (thread 4118839851).
export function commandStartIndex(tokens) {
  let i = 0;
  // Skip a leading run of `NAME=value` assignments (`FOO=1 sh -c …`).
  while (i < tokens.length && ENV_ASSIGNMENT_RE.test(unquoteShellWord(tokens[i]))) i++;
  // Skip an `env` wrapper: `env` itself, its options (`-i`, `-u NAME`, `--null`),
  // and any `NAME=value` assignments it carries, up to the command it runs.
  if (i < tokens.length && unquoteShellWord(tokens[i]).replace(/^.*[\\/]/, '') === 'env') {
    i++;
    while (i < tokens.length) {
      const w = unquoteShellWord(tokens[i]);
      if (ENV_ASSIGNMENT_RE.test(w)) { i++; continue; }
      // `env` options: a switch that is not yet the command. `-u`/`--unset` take a
      // NAME argument — skip it too. A bare `-` (env's "ignore rest") ends options.
      if (w === '-') { i++; break; }
      if (w.startsWith('-')) {
        if (w === '-u' || w === '--unset') { i += 2; continue; }
        i++;
        continue;
      }
      break; // first non-option, non-assignment word is the command env runs
    }
  }
  return i;
}
export function locateShellWrapperScript(commandLine) {
  const tokens = String(commandLine).match(SHELL_WORD_RE) || [];
  if (tokens.length < 3) return null;
  const i = commandStartIndex(tokens);
  if (tokens.length - i < 3) return null;
  const base = unquoteShellWord(tokens[i]).replace(/^.*[\\/]/, '');
  if (!WRAPPER_SHELL_BASENAMES.has(base)) return null;
  for (let j = i + 1; j < tokens.length; j++) {
    const w = unquoteShellWord(tokens[j]);
    if (!w.startsWith('-')) return null; // reached the command/script without a -c
    // `-c` (possibly combined with other short opts, e.g. `-lc`, `-euxc`) takes
    // the NEXT word as the script to run.
    if (/^-[a-z]*c$/i.test(w)) return j + 1 < tokens.length ? { tokens, scriptIndex: j + 1 } : null;
  }
  return null;
}

// The steer control byte the cockpit sends to interrupt a live ACP turn: ETX
// (Ctrl-C, 0x03), matching terminal semantics. Any other inbound steer text is
// treated as a mid-turn steer prompt (a fresh `session/prompt` on the live
// session). This keeps the ACP steer surface consistent with the PTY path
// (where Ctrl-C already interrupts) without needing a PTY.
export const ACP_INTERRUPT_BYTE = '\x03';

// After the main session/prompt turn resolves we wait for the child's `close`
// event (so $AGENT_RESULT_FILE is fully flushed before the caller reads it). A
// well-behaved agent exits promptly once stdin closes; this bounds how long a
// finished-but-lingering agent may hold the turn open before it is force-reaped,
// so a completed turn is never held hostage to the full run timeout. Resolved at
// call time (see acpPostTurnGraceMs) so tests can shrink it and exercise the
// force-reap path without a 10s wait.
export const ACP_POST_TURN_GRACE_DEFAULT_MS = 10_000;
export function acpPostTurnGraceMs() {
  const v = Number(process.env.NANO_ACP_POST_TURN_GRACE_MS);
  return Number.isFinite(v) && v >= 0 ? v : ACP_POST_TURN_GRACE_DEFAULT_MS;
}

// Hard cap on a single un-terminated JSON-RPC frame. ACP frames are one compact
// JSON object per `\n`-terminated line; a conformant agent never emits a line
// this large. Without a cap a peer that streams bytes without a newline would
// grow `rxBuf` without bound (and keep re-arming the idle timer), risking memory
// exhaustion — so once the pending (newline-free) tail exceeds this we treat it
// as a framing violation and fail the run rather than buffer forever.
export const ACP_MAX_LINE_BYTES = 8 * 1024 * 1024; // 8 MiB

// Drive an ACP (Agent Client Protocol) agent over JSON-RPC 2.0 on stdio.
//
// This executor drives ACP end-to-end. Each `session/update` is mapped to the
// CANONICAL transcript-chunk wire form via the shared `@nanobpm/agentic` bridge
// (`acpUpdateToTranscriptChunk` — nanobpm/nano-ide#534) and published on the relay
// session's transcript-chunk seam (`relayTap.relayTranscriptChunk`) — the exact
// `{ nwfTranscriptEvent: 1, kind, … }` bytes the cockpit's `parseTranscriptEvent` +
// `deriveView` decode into messages / tool cards. The raw relay TRANSPORT is
// untouched (still `relaySession.relay(text)`); only the payload shape on the lane
// changes. When an update has no canonical mapping (an `ignored` classification), or
// the relay exposes no transcript seam (minimal mode / a plain tap), it falls back
// to the human-TEXT chunk on the same lane (`relayTap.onData`) so nothing is
// dropped. The raw JSON-RPC is never tee'd either way.
//
// Framing: ACP frames are newline-delimited JSON-RPC 2.0 messages on stdio (one
// compact JSON object per line, `\n`-terminated). We implement a tiny inline
// framer/parser rather than pull a dependency.
//
// Sequence: initialize → session/new { cwd } → session/prompt { prompt } →
// consume session/update notifications until the prompt request resolves
// (end-of-turn) → end stdin for a clean shutdown → wait for the child's `close`
// to settle the promise. Settling on the real exit (rather than the instant the
// turn resolves) avoids racing the caller's result-file read and surfaces a late
// non-zero/early exit as a failure. The result-file merge is unchanged: the
// agent writes `$AGENT_RESULT_FILE` (already set in `env`) and the caller reads
// it exactly as in pipe mode.
//
// Permission: inbound `session/request_permission` requests are answered by the
// `permission` policy switch — see below. `yolo` auto-allow-always is the only
// policy enforced today; `escalate`/`filter` fall back to a warned safe interim
// policy pending nano-workforce#559.
//
// Same result contract as spawnCaptureOneShot/spawnCapturePty so buildResultEnvelope
// and every caller work unchanged. Because the raw stream is JSON-RPC (not human
// output), `stdout` here is the accumulated human-readable transcript text (what
// we relay), and `stderr` is the child's real stderr (agent diagnostics).
// `session/new` params. A resumed job's prior plan rides `_meta.plan` ONLY for an agent
// that advertises `agentCapabilities._meta.planSeed === true` (e.g. rusty-harness), so
// every other agent gets exactly the params it always did. `planInPrompt` tells the
// agent the resume prompt already shows the plan, so it restores it without restating
// it to the model.
export function acpSessionNewParams({ cwd, init, resumePlan }) {
  const params = { cwd, mcpServers: [] };
  if (resumePlan && typeof resumePlan === 'object' && init?.agentCapabilities?._meta?.planSeed === true) {
    params._meta = { plan: resumePlan, planInPrompt: true };
  }
  return params;
}

// The agent's explicit end-of-task report, when its `session/prompt` result carries
// `_meta.outcome` (rusty-harness's `report_outcome` tool): `{ status: 'completed' |
// 'blocked', summary }`. Anything else — no `_meta`, another agent, a malformed
// value — is `null`, so agents that don't send it are handled exactly as before.
export const ACP_OUTCOME_STATUSES = new Set(['completed', 'blocked']);
export const ACP_OUTCOME_SUMMARY_MAX_CHARS = 8_000;
export function acpOutcomeFrom(promptResult) {
  const o = promptResult?._meta?.outcome;
  if (!isPlainObject(o) || !ACP_OUTCOME_STATUSES.has(o.status)) return null;
  const summary = typeof o.summary === 'string' ? o.summary.trim().slice(0, ACP_OUTCOME_SUMMARY_MAX_CHARS) : '';
  if (!summary) return null;
  return { status: o.status, summary };
}

// Result vars implied by an ACP outcome, used ONLY when the agent wrote no result
// file / sentinel of its own. `blocked` maps to the workforce escalation contract
// (`status: "blocked"` with a non-blank `question`), so the job escalates instead of
// spending a re-emit nudge turn. `completed` implies no vars: job-specific status
// values can't be guessed, so the normal result / nudge path still applies.
export function resultVarsFromAcpOutcome(outcome) {
  if (outcome?.status !== 'blocked') return null;
  return { status: 'blocked', summary: outcome.summary, question: outcome.summary };
}
