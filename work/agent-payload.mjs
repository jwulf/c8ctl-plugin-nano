// Agent stdin payload, base harness env, world marker and the result envelope. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { isPlainObject } from '../lib/hires.mjs';
import { RESULT_ENVELOPE_SCHEMA_VERSION } from './task-envelope.mjs';

export function buildAgentPayload(profile, job, envelope) {
  const variables = job.variables && typeof job.variables === 'object' ? job.variables : {};
  return {
    jobKey: job.jobKey,
    jobType: job.type,
    processInstanceKey: job.processInstanceKey ?? null,
    elementInstanceKey: job.elementInstanceKey ?? null,
    elementId: job.elementId ?? null,
    bpmnProcessId: job.bpmnProcessId ?? job.processDefinitionId ?? null,
    prompt: envelope?.task?.prompt ?? variables.prompt ?? variables.task ?? null,
    task: envelope || null,
    variables,
    customHeaders: job.customHeaders ?? {},
    profile: {
      name: profile.name,
      rank: profile.rank,
      model: profile.model,
      capabilities: profile.capabilities,
    },
  };
}

// Build the exact bytes handed to the harness on stdin for a run (#678).
//
// Normal run: the JSON job envelope from `buildAgentPayload`. Every non-ACP
// harness (pipe/PTY/container) reads that JSON off stdin, so the shape is a
// contract — a re-emit nudge must NOT replace it with a bare string or the
// harness fails to parse its job. So when a `nudgePayload` (the bounded "re-emit
// your result" prompt) is present:
//   - ACP delivers stdin verbatim as the `session/prompt` text, so it takes the
//     raw nudge string.
//   - Non-ACP keeps the JSON envelope and overrides its prompt fields (top-level
//     `prompt` and the reserved `task.task.prompt`, i.e. `envelope.task.prompt`)
//     so a harness that dispatches on either sees the nudge. The shared envelope
//     is copied, never mutated.
export function buildAgentStdin(profile, job, envelope, { nudgePayload = null, acp = false } = {}) {
  if (nudgePayload == null) return JSON.stringify(buildAgentPayload(profile, job, envelope));
  const nudgeText = String(nudgePayload);
  if (acp) return nudgeText;
  const base = buildAgentPayload(profile, job, envelope);
  base.prompt = nudgeText;
  if (isPlainObject(base.task) && isPlainObject(base.task.task)) {
    base.task = { ...base.task, task: { ...base.task.task, prompt: nudgeText } };
  }
  return JSON.stringify(base);
}

export function baseAgentEnv(profile, job) {
  return {
    AGENT_PROFILE: profile.name,
    AGENT_RANK: profile.rank,
    AGENT_MODEL: profile.model || '',
    AGENT_CAPABILITIES: (profile.capabilities || []).join(','),
    AGENT_JOB_TYPE: String(job.type ?? ''),
  };
}

export function buildWorldMarker(gitResult) {
  if (!gitResult || !gitResult.pushed) return null;
  const commitSha = typeof gitResult.headSha === 'string' ? gitResult.headSha.trim() : '';
  if (!/^[0-9a-f]{40}$/i.test(commitSha)) return null;
  const branch = gitResult.branch ? String(gitResult.branch) : null;
  return {
    commitSha,
    effects: [
      { kind: 'push', idempotencyKey: commitSha, ...(branch ? { description: `push ${branch}@${commitSha.slice(0, 12)}` } : {}) },
    ],
  };
}

export function buildResultEnvelope(result, { sandbox, image, git, result: agentResult, promptResourceKey } = {}) {
  const status = result.ok ? 'completed' : (result.timedOut ? 'timedOut' : 'failed');
  const env = {
    schemaVersion: RESULT_ENVELOPE_SCHEMA_VERSION,
    status,
    sandbox,
    image: image || null,
    output: result.stdout ?? '',
    truncated: !!result.truncated,
    stderrTruncated: !!result.stderrTruncated,
    exitCode: result.exitCode ?? null,
    signal: result.signal ?? null,
    error: result.error ?? null,
  };
  // Audit: a turn that completed but whose child had to be force-reaped on
  // shutdown (didn't exit on its own within the post-turn grace) — surfaced so
  // consistently-hanging agents are visible rather than hidden behind a success.
  if (result.forcedReap) env.forcedReap = true;
  // #560: processes the end-of-job sweep had to kill (leaked past the harness).
  if (result.processSweep && Array.isArray(result.processSweep.killed) && result.processSweep.killed.length) {
    env.leakedProcesses = { count: result.processSweep.killed.length, forced: result.processSweep.forced || 0, processes: result.processSweep.killed.slice(0, 50) };
  }
  // The agent's explicit ACP end-of-task report (`_meta.outcome`), host-recorded
  // alongside whatever result vars it returned.
  if (result.acpOutcome) env.outcome = result.acpOutcome;
  // #301: why the (first) ACP turn ended — `end_turn` or a budget cut-off. After a
  // nudge this is the EFFECTIVE reason (the nudge's when it was truncated), and the
  // nudge turn's own reason is recorded separately so the audit shows both turns.
  if (result.stopReason) env.stopReason = result.stopReason;
  if (result.nudgeStopReason) env.nudgeStopReason = result.nudgeStopReason;
  if (result.budgetDowngraded) env.budgetDowngraded = true;
  // Audit (issue #63): record which linked-resource key supplied the base prompt.
  // The engine only keeps `latest` per resourceId (no pinning), so recording the
  // resolved key is the only reproducibility handle for which prompt version ran.
  if (promptResourceKey != null) env.promptResourceKey = String(promptResourceKey);
  // The agent's structured result (as returned via $AGENT_RESULT_FILE / sentinel),
  // preserved verbatim for auditability even when merged into the completion vars.
  if (isPlainObject(agentResult)) env.result = agentResult;
  if (git) {
    env.repository = git.remote ?? null;
    env.branch = git.branch ?? null;
    env.baseSha = git.baseSha ?? null;
    env.headSha = git.headSha ?? null;
    env.commits = git.commits ?? [];
    env.pushed = !!git.pushed;
    if (git.pushError) env.pushError = git.pushError;
    // Forward the explicit failure flag AND the stranded SHAs together: consumers
    // of io.nanobpm.agentResult key off `pushFailed` for the hard "push rejected"
    // signal, and `strandedCommits` carries the SHAs to recover (see README).
    if (git.pushFailed) env.pushFailed = true;
    if (git.strandedCommits && git.strandedCommits.length) env.strandedCommits = git.strandedCommits;
    // Distinguish an INCOMPLETE local commit scan from a real rejected push. The
    // incomplete-graph path in finalizeGit sets `pushFailed=true` even though NO push
    // was attempted (a critical rev-list did not complete), recording the cause in
    // `scanError` — and in that case `strandedCommits` may be only PARTIAL. Forwarding
    // only `pushFailed`/`strandedCommits` makes (a) a rejected push and (b) an
    // incomplete scan look identical, so a consumer cannot tell that the stranded list
    // is best-effort and the run must be recovered manually (advisory: envelope drops
    // scanError). Thread `scanError` through so the two are distinguishable; a plain
    // rejected push carries `pushError`, not `scanError`.
    if (git.scanError) env.scanError = git.scanError;
    // #549: supervisor-verified per-run ownership of the pushed branch.
    if (git.runOwnership) env.runOwnership = git.runOwnership;
    // Forward the branch-mismatch detail too (thread 6530): for a branch-mismatch
    // refusal the README/finalizeGit contract lists `branchMismatch` as part of the
    // envelope, and it is the only field carrying the expected-vs-actual ref a
    // consumer needs to route recovery — the SHAs alone don't say which ref they sit
    // on. Without this the mismatch reason is dropped from io.nanobpm.agentResult.
    if (git.branchMismatch) env.branchMismatch = git.branchMismatch;
    // #673: a rebase the harness left off the work branch that finalizeGit adopted
    // (branch moved from -> to, and `forced` when pushed with --force-with-lease).
    // The durable io.nanobpm.agentResult must record that automatic rewrite.
    if (git.adoptedStray) env.adoptedStray = git.adoptedStray;
    // #787: stash entries whose changes are not in the pushed branch (workspace kept for them).
    if (git.leftoverStashes && git.leftoverStashes.length) env.leftoverStashes = git.leftoverStashes;
    // #805: commits the agent replaced on the work branch (amend, in-place rebase, squash).
    if (git.supersededCommits && git.supersededCommits.length) env.supersededCommits = git.supersededCommits;
    if (git.pr) env.pr = git.pr;
    if (git.error) env.gitError = git.error;
    // #295: a durable recovery ref (refs/nano/recovered/<eik>) an SLA-cancelled or
    // force-stopped run left behind — carried in the outcome so the escalation /
    // resume can recover the snapshot from it even after the workspace is reaped.
    if (git.recoveryRef) env.recoveryRef = git.recoveryRef;
    if (git.recoverySha) env.recoverySha = git.recoverySha;
  }
  return env;
}
