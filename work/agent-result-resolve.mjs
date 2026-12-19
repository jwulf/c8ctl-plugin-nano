// Agent result resolution: empty-job / protocol-mismatch detection and the result nudge. Moved from c8ctl-plugin.js.

import { buildAgentCommandLine } from './agent-command.mjs';
import { RESULT_SENTINEL, buildResultNudgePrompt, capStdoutTail, isTruncatedStopReason, parseAgentResultObject, parseResultFromStdout, readAgentResultFile, sanitizeResultVars } from './agent-result.mjs';
import { resultVarsFromAcpOutcome } from './harness-shell.mjs';
import { ensureAcpFlag } from './capture/acp.mjs';
import { shellWrappedScript } from './capture/pipe.mjs';

/**
 * Resolve the effective per-job liveness values (#130) from the task envelope
 * with precedence: envelope override → worker-flag default → built-in default.
 * Each override is clamped to a sane max so a task envelope can't request an
 * unbounded window. Absent/invalid envelope fields fall through to the
 * worker-flag value unchanged. `hardCapMs` (0 = no absolute cap) is preserved as
 * the ultimate backstop; an envelope `timeoutMs` can raise it (clamped).
 */

// ===========================================================================
// Agent task envelope + sandboxed execution (issue #8, increment 1)
// ===========================================================================



// True when `obj` carries at least one EFFECTIVE result var: a key that survives
// sanitizeResultVars (reserved / io.nanobpm.* / proto keys stripped) AND whose
// value is not null/undefined. A key present with a null/undefined value (e.g.
// `{"status":null}`) is NOT effective — it leaves downstream gateways with no
// decision value — so it must neither shadow a usable ACP outcome (pickAgentResult)
// nor suppress the dropped-result nudge (resolveAgentResultWithNudge). Both
// predicates route through here so they stay consistent.
export function hasEffectiveResultVars(obj) {
  for (const v of Object.values(sanitizeResultVars(obj))) {
    if (v !== null && v !== undefined) return true;
  }
  return false;
}

// Remove from `stdout` only the result markers that carry NO effective vars — a
// `::nano:result:: {…}` sentinel, or a fenced JSON block, whose parsed object is
// empty / reserved-keys-only / null-valued (so `hasEffectiveResultVars` is false).
// A marker that DID carry effective vars, and every other line of ordinary prose,
// is left intact. Used by the empty-job detector so that a run whose sole stdout
// is a value-less result sentinel/fence is treated as producing no work (issue
// #275, thread 4118471796) while substantive stdout still counts as evidence.
//
// Only the marker itself is stripped, NOT the whole line: a sentinel can share a
// line with substantive prose (`work done ::nano:result:: {}`), and dropping the
// entire line would mis-classify that run as a husk even though the harness
// produced real output (thread 4118560562). The sentinel runs to end-of-line, so
// we cut from the sentinel start to EOL and keep the prefix (trimmed); a line
// that is ONLY the sentinel reduces to '' and is dropped.
export function stdoutStrippedOfEmptyResult(stdout) {
  if (typeof stdout !== 'string' || stdout === '') return '';
  const keptLines = stdout.split(/\r?\n/).map((line) => {
    const idx = line.indexOf(RESULT_SENTINEL);
    if (idx === -1) return line;
    const obj = parseAgentResultObject(line.slice(idx + RESULT_SENTINEL.length).trim());
    // Strip the sentinel only when it parsed to a value-less result object; keep
    // an unparseable sentinel (it isn't a recognised result) or one that carried
    // real vars. Preserve any substantive text BEFORE the sentinel on the same
    // line (thread 4118560562) rather than dropping the whole line.
    if (obj && !hasEffectiveResultVars(obj)) return line.slice(0, idx).replace(/\s+$/, '');
    return line;
  });
  return keptLines
    .join('\n')
    .replace(/```[^\n]*\r?\n([\s\S]*?)```/g, (whole, inner) => {
      const obj = parseAgentResultObject(inner.trim());
      return obj && !hasEffectiveResultVars(obj) ? '' : whole;
    });
}

// Choose the agent's structured result from its candidate sources (result file,
// stdout sentinel, ACP outcome) in priority order. Prefer the first candidate
// that carries at least one EFFECTIVE var (i.e. survives sanitizeResultVars —
// the reserved / io.nanobpm.* / proto keys stripped, with a non-null value) so an
// empty `{}`, a reserved-keys-only, or a null-valued-only result file/sentinel
// does NOT shadow a usable `blocked`
// ACP outcome via raw `??` nullish precedence: `??` only falls through on
// null/undefined, so a present-but-empty object would otherwise win and force
// the dropped-result nudge even though the ACP outcome already escalates. Falls
// back to the FIRST present-but-empty candidate when none carries effective vars
// so the raw object is still surfaced to the audit envelope and the
// dropped-result nudge still fires. Candidates are thunks so a later source is
// only computed when an earlier one is absent/empty (preserving the previous
// short-circuit evaluation and never double-reading the result file needlessly).
export function pickAgentResult(...thunks) {
  let firstPresent;
  for (const thunk of thunks) {
    const candidate = thunk();
    if (candidate == null) continue;
    if (firstPresent === undefined) firstPresent = candidate;
    if (hasEffectiveResultVars(candidate)) return candidate;
  }
  return firstPresent ?? null;
}

// Issue #275 (1): the empty-job detector. A harness run that exits 0 yet produced
// NOTHING — no result vars, no output, no commits, no push — did no work (the
// canonical case: a protocol-mismatched harness, e.g. an ACP-mode binary fed a
// pipe payload, rejects stdin and exits 0 empty). COMPLETING such a job silently
// drops whatever the job carried (an escalation answer, a review verdict) because
// downstream gateways see no status and fall through to their default — so the
// worker FAILS the job instead, preserving retries so it reactivates (ideally on
// a healthy worker) and surfaces as an incident.
//
// `hasTurns`/`hasPlan` attest the harness genuinely engaged (a real ACP session
// emitted updates / a plan); `hasOutcome` attests the agent reported an explicit
// ACP `_meta.outcome`. Any one of these means the run was real work, not a husk.
// A non-empty `stderr` is deliberately NOT a work signal: the canonical husk (a
// protocol-mismatched harness fed a pipe payload) prints an ACP parse error to
// stderr while producing nothing on stdout/result vars/transcript/git, so treating
// stderr diagnostics as evidence of work would let exactly the run this detector
// exists to catch slip through. Only a POSITIVE stdout/result/ACP/git signal counts.
//
// stdout counts as a work signal only when it carries SUBSTANTIVE content. A run
// whose ONLY stdout is an empty/reserved/null-valued result sentinel or fence
// (`::nano:result:: {}`, a `{}`/reserved-keys-only/null-valued JSON fence) did no
// work: `parseResultFromStdout` accepts it but it yields no EFFECTIVE vars, so the
// job would otherwise be COMPLETED with no usable result — the husk this detector
// exists to catch (thread 4118471796). `stdoutStrippedOfEmptyResult` removes only
// those value-less result markers; any other prose survives and still attests work.
// Pure + exported for tests; the caller folds the result into the settle path.
export function detectEmptyAgentJob({ resultVars, stdout, gitResult, hasTurns, hasPlan, hasOutcome, transcriptFloorOnly } = {}) {
  if (hasEffectiveResultVars(resultVars)) return null;
  // A synthetic ACP transcript FLOOR (see `maybeEmitTranscriptFloor`) is captured
  // into stdout even when the harness produced no real work, so when the returned
  // stdout is ONLY that floor it is NOT evidence of agent work — skip the stdout
  // check so a no-op ACP husk is still detected as empty (thread 4118913047).
  if (transcriptFloorOnly !== true && typeof stdout === 'string' && stdoutStrippedOfEmptyResult(stdout).trim() !== '') return null;
  if (hasTurns === true || hasPlan === true || hasOutcome === true) return null;
  if ((gitResult?.commits?.length ?? 0) > 0) return null;
  if (gitResult?.pushed === true) return null;
  return {
    reason:
      'agent exited 0 but produced nothing — no result vars, no output, no transcript turns, ' +
      'no commits and no push. This is the signature of a protocol-mismatched or no-op harness ' +
      '(e.g. an ACP-mode binary driven over protocol "pipe"): completing the job would silently ' +
      'drop what it carried, so it is failed (retries preserved) instead of completed.',
  };
}

// Issue #275 (2): command ↔ protocol consistency. The incident behind #275 was a
// hire whose command ran the harness in ACP mode (`nano-coder --acp`) while the
// profile protocol stayed `pipe`, so the worker piped plain JSON to an
// ACP-speaking binary that rejected it and exited 0 empty. Detect the mismatch
// from the command line itself:
//   - `protocol: pipe` (or anything else) while the command line carries an ACP
//     selector (`--acp` / `acp` subcommand / `*-acp` adapter binary) → the
//     harness will speak JSON-RPC while the worker pipes plain JSON. Refused.
//   - `protocol: acp` with no ACP selector on the line is NOT an error:
//     `ensureAcpFlag` appends `--acp` at spawn time, so that shape is supported.
// The selector scan reuses ensureAcpFlag's contract: a line where ensureAcpFlag
// returns the line UNCHANGED already carries a selector. A shell wrapper hides
// the selector inside its `-c` script (which the pipe executor runs through a
// shell), so descend into that script too (bounded recursion). Pure + exported.
export function commandLineHasAcpSelector(commandLine, depth = 0) {
  if (typeof commandLine !== 'string' || commandLine.trim() === '') return false;
  if (ensureAcpFlag(commandLine) === commandLine) return true;
  if (depth >= 4) return false; // bound recursion against pathological nesting
  const script = shellWrappedScript(commandLine);
  return script != null && commandLineHasAcpSelector(script, depth + 1);
}

/**
 * @param {Record<string, any>} [opts]
 */
export function detectProtocolMismatch({ command, args = [], protocol } = {}) {
  const line = buildAgentCommandLine(String(command || ''), Array.isArray(args) ? args : []);
  if (!line.trim()) return null;
  const proto = String(protocol || 'pipe').trim().toLowerCase();
  if (proto !== 'acp' && commandLineHasAcpSelector(line)) {
    return {
      reason:
        `command "${line}" selects ACP mode (an --acp/acp token or a *-acp adapter binary) but ` +
        `protocol is "${proto}" — the worker would pipe plain JSON to an ACP-speaking harness that ` +
        'rejects it and exits 0 empty, silently completing jobs with no work done (issue #275). ' +
        'Re-hire with --protocol acp (or drop the ACP selector from the command).',
    };
  }
  return null;
}


export async function resolveAgentResultWithNudge({ result, resultFile, resultRoot = null, rerun, logger, logPrefix = '' }) {
  const stdout0 = result && typeof result.stdout === 'string' ? result.stdout : '';
  // A parsed result only counts as usable if it still carries at least one
  // *effective* var after sanitizeResultVars strips the reserved / io.nanobpm.* /
  // proto keys AND ignoring null/undefined values. An empty `{}`, a reserved-keys-
  // only, or a null-valued-only (e.g. `{"status":null}`) object leaves downstream
  // gateways with no status/decision vars — exactly the dropped-result case the
  // nudge exists to recover — so gate on effective vars, not raw object presence.
  const hasUsableResult = (parsed) => hasEffectiveResultVars(parsed);
  // A `blocked` ACP outcome is a usable result (it escalates), so it needs no nudge.
  const already = pickAgentResult(
    () => readAgentResultFile(resultFile, resultRoot),
    () => parseResultFromStdout(stdout0),
    () => resultVarsFromAcpOutcome(result?.acpOutcome),
  );
  // Only nudge a clean run that produced NO usable result but DID produce output
  // (silence means a crash/hang the idle path already handles, not a dropped result).
  // A null `resultFile` (temp-dir creation failed) is NOT a reason to skip: the
  // read-back already falls through to `parseResultFromStdout`, and the nudge
  // prompt explicitly offers the `::nano:result::` stdout sentinel, so recovery
  // still works in stdout-sentinel-only mode.
  if (hasUsableResult(already) || !result?.ok || !stdout0.trim() || typeof rerun !== 'function') {
    // No nudge: `stdout0` is the incoming stdout verbatim, so keep the returned
    // `truncated` flag consistent with it — echo the incoming `result.truncated`
    // rather than hardcoding false, so callers that trust the return value don't
    // see an already-truncated stdout reported as untruncated.
    return { stdout: stdout0, nudged: false, truncated: result?.truncated === true, acpOutcome: result?.acpOutcome ?? null, transcriptFloorOnly: result?.acpTranscriptFloorOnly === true };
  }
  let nudge = null;
  let nudgeError = null;
  const stopReason = result?.stopReason ?? null;
  try { nudge = await rerun(buildResultNudgePrompt(stdout0, { hasResultFile: resultFile != null, stopReason })); } catch (err) { nudge = null; nudgeError = err; }
  const nudgeOut = nudge && typeof nudge.stdout === 'string' ? nudge.stdout : '';
  // Re-apply the per-stream capture cap after concatenation: `result.stdout` is
  // forwarded verbatim into the job vars (`output`) and the audit envelope, so
  // the nudge must not let the combined output bypass MAX_CAPTURE_BYTES. Keep the
  // tail so a `::nano:result::` sentinel emitted by the nudge survives the trim,
  // and surface truncation so `result.truncated` stays honest.
  const capped = capStdoutTail(nudgeOut ? `${stdout0}\n${nudgeOut}` : stdout0);
  const stdout = capped.text;
  // The returned `stdout` still starts with `stdout0`, so if the FIRST turn was
  // already truncated the returned output is truncated regardless of whether the
  // post-concatenation cap trimmed anything: an empty/short nudge leaves
  // `capped.truncated` false even though `stdout0` was clipped. OR in the incoming
  // flag so `truncated` stays consistent with the returned stdout (and with the
  // no-nudge early return above).
  const truncated = result?.truncated === true || capped.truncated;
  const recovered = hasUsableResult(readAgentResultFile(resultFile, resultRoot) ?? parseResultFromStdout(stdout));
  // The nudge turn has its OWN ACP `stopReason` (#301, Copilot review on #302,
  // discussion_r4464312610). It must NOT be discarded: when the first turn ended
  // cleanly (`end_turn`) but the NUDGE was itself cut off (`max_turn_requests`,
  // `max_tokens`, …) after writing `status:"completed"`, the delivery check must
  // still see a truncated reason or it would permit completion without delivery
  // and the logs/audit would show only the first turn's reason. Prefer the
  // nudge's reason when it is truncated; otherwise keep the first turn's.
  const nudgeStopReason = nudge && typeof nudge.stopReason === 'string' && nudge.stopReason.trim() ? nudge.stopReason.trim() : null;
  const effectiveStopReason = (isTruncatedStopReason(nudgeStopReason) ? nudgeStopReason : null) ?? stopReason;
  if (nudgeError && logger?.warn) {
    logger.warn(`${logPrefix} re-emit nudge rerun threw — ${nudgeError?.message ?? nudgeError}`);
  }
  if (logger?.info) {
    logger.info(recovered
      ? `${logPrefix} no result on the first turn${stopReason ? ` (stopReason=${stopReason})` : ''} — recovered it via one ${isTruncatedStopReason(stopReason) ? 'budget-continuation' : 're-emit'} nudge${nudgeStopReason ? ` (nudge stopReason=${nudgeStopReason})` : ''}`
      : `${logPrefix} no result on the first turn${stopReason ? ` (stopReason=${stopReason})` : ''} — ${isTruncatedStopReason(stopReason) ? 'budget-continuation' : 're-emit'} nudge did not recover one${nudgeStopReason ? ` (nudge stopReason=${nudgeStopReason})` : ''}`);
  }
  // Propagate the rerun turn's OWN validated ACP outcome back to the caller (#263):
  // the nudge is a continuation, so a fresh `_meta.outcome` it reports (e.g. a
  // `blocked` that wrote no file/sentinel) is the latest state and must reach
  // `workAgent` — otherwise the escalation and the recorded envelope outcome would
  // silently reflect only the first turn's outcome. Fall back to the first result's
  // outcome when the nudge reported none.
  // The combined stdout is FLOOR-ONLY only when both turns produced no real work:
  // the first turn was floor-only AND the nudge added nothing real (no output, or
  // its own turn was floor-only). Any real nudge output makes the stdout genuine
  // agent work (thread 4118913047).
  const transcriptFloorOnly = result?.acpTranscriptFloorOnly === true
    && (!nudgeOut.trim() || nudge?.acpTranscriptFloorOnly === true);
  // #565: a memory-killed nudge must fail the job (retryably) even though the first turn was ok.
  const memoryError = nudge && nudge.ok === false && typeof nudge.error === 'string' && /^out-of-memory:/.test(nudge.error) ? nudge.error : null;
  return { stdout, nudged: true, truncated, acpOutcome: nudge?.acpOutcome ?? result?.acpOutcome ?? null, transcriptFloorOnly, stopReason: effectiveStopReason, nudgeStopReason, memoryError };
}
