// Supervisor-verified per-run ownership marker (issue #549).
//
// `finalizeGit` reports `commits` as `startSha..HEAD`, which includes commits that
// already existed when the agent checked out an existing branch, so `pushedHead` +
// `commits` do not prove that THIS run authored the branch head. This module builds a
// marker the supervisor derives itself, never from agent-reported data:
//
// - `runCommits`: commits reachable from the pushed work branch that were neither
//   reachable from the run's start commit nor from any remote-tracking ref just
//   before the supervisor's push (so commits fetched from an existing branch are
//   excluded). Computed before the push updates `refs/remotes/origin/<branch>`.
// - `branchCreatedByPush`: the server reported `[new branch]` for the supervisor's
//   own push, so the branch did not exist on the remote before this run pushed it.
// - `ownsBranch`: both of the above hold, the push succeeded, and every commit on
//   the pushed branch since the start commit is a run commit.
//
// It fails closed: an unreadable scan, a push the agent already made itself (the
// server then reports nothing new), or a forced update all give `ownsBranch: false`.

export const RUN_OWNERSHIP_VERSION = 1;

// Commits on `ref` that are new in this run. Returns null when the scan fails.
export function scanRunCommits(runGit, { workspaceDir, gitEnv, startSha, ref, timeoutMs }) {
  if (!ref) return null;
  const args = ['rev-list', ref, '--not', ...(startSha ? [startSha] : []), '--remotes'];
  const r = runGit(args, { cwd: workspaceDir, env: gitEnv, timeoutMs });
  if (!r || r.status !== 0) return null;
  return String(r.stdout || '').trim().split('\n').filter(Boolean);
}

// True when the push output names `branch` as a branch the server created.
export function pushCreatedBranch(push, branch) {
  if (!push || push.status !== 0 || !branch) return false;
  const text = `${push.stdout || ''}\n${push.stderr || ''}`;
  return text.split('\n').some((line) => /^\s*\*\s+\[new branch\]\s/.test(line) && line.trim().endsWith(`-> ${branch}`));
}

// Pure: assemble the marker.
export function buildRunOwnership({ runId = null, branch = null, startSha = null, headSha = null, branchCommits = [], runCommits = null, pushed = false, branchCreatedByPush = false }) {
  const scanned = Array.isArray(runCommits);
  const runSet = new Set(scanned ? runCommits : []);
  const all = [...new Set(branchCommits || [])];
  const allOwned = scanned && all.length > 0 && all.every((c) => runSet.has(c));
  const headOwned = !!headSha && runSet.has(headSha);
  const ownsBranch = !!(pushed && branchCreatedByPush && allOwned && headOwned);
  return {
    version: RUN_OWNERSHIP_VERSION,
    runId,
    branch,
    startSha: startSha || null,
    headSha: headSha || null,
    runCommits: scanned ? runCommits : null,
    scanError: !scanned,
    pushed: !!pushed,
    branchCreatedByPush: !!branchCreatedByPush,
    headOwned,
    ownsBranch,
  };
}
