// Issue #706: when a job asks for a repository, the agent must never start
// without a checkout. These pure helpers decide whether a repository was
// requested, the default clone timeout, and the failure message.

const isPlainObject = (v) => v != null && typeof v === 'object' && !Array.isArray(v);

// Default clone timeout (ms) when neither the envelope (`repository.cloneTimeoutMs`)
// nor the worker (`--clone-timeout`) sets one. A blobless/treeless or single-branch
// clone of a large repo can exceed the plain 120s default on a slow link, so those
// get a longer default.
export const DEFAULT_CLONE_TIMEOUT_MS = 120_000;
export const DEFAULT_SCOPED_CLONE_TIMEOUT_MS = 300_000;

export function defaultCloneTimeoutMs(repo) {
  if (repo && (repo.filter || repo.singleBranch)) return DEFAULT_SCOPED_CLONE_TIMEOUT_MS;
  return DEFAULT_CLONE_TIMEOUT_MS;
}

// Resolve the clone timeout: envelope override > worker flag > scoped default.
export function resolveCloneTimeoutMs(repo, flagMs) {
  if (repo && Number(repo.cloneTimeoutMs) > 0) return Number(repo.cloneTimeoutMs);
  if (Number(flagMs) > 0) return Number(flagMs);
  return defaultCloneTimeoutMs(repo);
}

// Defensive check after provisioning reported success: the workspace must be an
// existing git checkout, or the agent would run without one (issue #706).
export function checkoutProblem(workspaceDir, { exists }) {
  if (!workspaceDir) return 'no workspace directory was provisioned';
  if (!exists(workspaceDir)) return `workspace ${workspaceDir} does not exist`;
  if (!exists(`${workspaceDir}/.git`)) return `workspace ${workspaceDir} is not a git checkout`;
  return null;
}

export function provisioningFailureMessage(cause) {
  const text = cause instanceof Error ? cause.message : String(cause ?? 'unknown error');
  return /^workspace provisioning failed: /.test(text) ? text : `workspace provisioning failed: ${text}`;
}

// Provisioning runs synchronously (spawnSync), so lock heartbeats cannot renew
// the job lease while a clone runs (Copilot review on #751). Cap each clone
// attempt so that the clone plus one auth-retry clone stay within 80% of the
// lease (recovery window); the rest is left for settling the job.
// No floor above the lease-derived budget: a floor would let a short lease be
// exceeded (Copilot review on #751). Only a 1ms floor keeps the timeout positive.
export const MIN_CLONE_TIMEOUT_MS = 1;
export function capCloneTimeoutToLease(timeoutMs, leaseMs) {
  const lease = Number(leaseMs);
  if (!(lease > 0)) return timeoutMs;
  const cap = Math.max(MIN_CLONE_TIMEOUT_MS, Math.floor(lease * 0.4));
  return Math.min(timeoutMs, cap);
}

// The cap must bind the timeout git actually gets: `provisionRepo` prefers
// `repository.cloneTimeoutMs` over its `timeoutMs` argument, so cap BOTH, and cap
// against the shortest lease in play — the worker-level recovery window the
// dispatcher activates with and any per-task override (Copilot review on #751).
// Setup before provisioning (awaited AgentInstance/resume reads) can consume the
// lease since the last heartbeat, so budget against the lease GUARANTEED to remain:
// the last beat may have fired up to one extend interval ago (Copilot review on
// #751; the same rule finalization applies).
export function guaranteedLeaseMs(leaseMs, extendIntervalMs) {
  const lease = Number(leaseMs);
  if (!(lease > 0)) return leaseMs;
  const interval = Number(extendIntervalMs);
  return interval > 0 ? Math.max(1, lease - interval) : lease;
}

export function leaseCappedClone(envelope, flagTimeoutMs, ...leasesMs) {
  const leases = leasesMs.map(Number).filter((n) => n > 0);
  const lease = leases.length ? Math.min(...leases) : undefined;
  const timeoutMs = capCloneTimeoutToLease(resolveCloneTimeoutMs(envelope?.repository, flagTimeoutMs), lease);
  const repo = envelope?.repository;
  if (!repo || !(Number(repo.cloneTimeoutMs) > 0)) return { envelope, timeoutMs };
  return { envelope: { ...envelope, repository: { ...repo, cloneTimeoutMs: timeoutMs } }, timeoutMs };
}
