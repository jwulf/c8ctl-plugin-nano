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
// - `provenanceUnverified`: the workspace was seeded from a WIP checkpoint, whose commits
//   have no per-run provenance, or a brokered fetch succeeded but its tips could not all be read
//   from the private FETCH_HEAD (missing, unreadable, or not rewritten by git, e.g. any spelling of
//   --no-write-fetch-head / --dry-run), so
//   ownership is never claimed: `runCommits` is null and `headOwned`/`ownsBranch` are false.
//   A brokered fetch with ANY failed attempt (even one a transport/auth retry hid) also marks it
//   (a non-atomic fetch may have imported refs).
//
// Limit: history imported OUTSIDE the brokered fetch (e.g. objects copied into the store and
// referenced only by the work branch, with every other ref deleted) is not detected.
//
// It fails closed: an unreadable scan, a push the agent already made itself (the
// server then reports nothing new), or a forced update all give `ownsBranch: false`.

import { closeSync, constants, fstatSync, openSync, readFileSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';

export const RUN_OWNERSHIP_VERSION = 1;

// Commits on `ref` that are new in this run. Returns null when the scan fails.
// `importedTips`: every tip a brokered fetch imported during the run, recorded by the supervisor
// outside the workspace, so a later fetch rewriting FETCH_HEAD cannot drop an earlier exclusion.
export function scanRunCommits(runGit, { workspaceDir, gitEnv, startSha, ref, timeoutMs, importedTips = [] }) {
  if (!ref) return null;
  // `timeoutMs` may be a function returning the remaining budget: it is re-read before EACH git
  // command so a slow first command cannot let the second overrun the caller's deadline.
  const budget = () => (typeof timeoutMs === 'function' ? timeoutMs() : timeoutMs);
  // Exclude every other history the workspace holds, not only remote-tracking refs: other local
  // branches, tags, nano's own refs (checkpoints) and EVERY FETCH_HEAD entry can all carry commits
  // that existed before this run (e.g. a single-branch clone fetching existing branches).
  const short = ref.startsWith('refs/heads/') ? ref.slice('refs/heads/'.length) : ref;
  const fetchHeads = readFetchHeadShas(runGit, { workspaceDir, gitEnv, timeoutMs: budget() });
  if (fetchHeads === null) return null; // a failed probe is a scan error, never "no FETCH_HEAD"
  // Every ref except the scanned branch itself (`--exclude=<full ref>` then `--all`): custom
  // namespaces such as `refs/imported/*` are excluded too. `--all` also adds HEAD, which points at
  // the scanned branch at finalization and would exclude every commit, so HEAD is excluded as well
  // (any other branch HEAD could name is still excluded through `--all`).
  const full = ref.startsWith('refs/') ? ref : `refs/heads/${short}`;
  const args = ['rev-list', ref, '--not', ...(startSha ? [startSha] : []), ...new Set([...fetchHeads, ...validTips(importedTips)]), `--exclude=${full}`, '--exclude=HEAD', '--all'];
  const r = runGit(args, { cwd: workspaceDir, env: gitEnv, timeoutMs: budget() });
  if (!r || r.status !== 0) return null;
  return String(r.stdout || '').trim().split('\n').filter(Boolean);
}

// Every object id recorded in FETCH_HEAD ([] when there is none), or null when it cannot be read.
export function readFetchHeadShas(runGit, { workspaceDir, gitEnv, timeoutMs }) {
  const p = runGit(['rev-parse', '--git-path', 'FETCH_HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs });
  if (!p || p.status !== 0) return null;
  const rel = String(p.stdout || '').trim();
  if (!rel) return null;
  // Non-blocking, no-follow open and a regular-file check: a FIFO (or device) planted at FETCH_HEAD
  // must not block the worker outside every git timeout. Only ENOENT means "no entries".
  let text;
  let fd;
  try {
    fd = openSync(isAbsolute(rel) ? rel : join(workspaceDir || '.', rel), constants.O_RDONLY | (constants.O_NOFOLLOW || 0) | (constants.O_NONBLOCK || 0));
    if (!fstatSync(fd).isFile()) return null;
    text = readFileSync(fd, 'utf8');
  } catch (e) { return e && e.code === 'ENOENT' ? [] : null; } finally { if (fd !== undefined) try { closeSync(fd); } catch { /* ignore */ } }
  const shas = [];
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    const m = /^([0-9a-f]{40}|[0-9a-f]{64})(\t|$)/.exec(line);
    if (!m) return null; // unrecognised shape: fail closed
    shas.push(m[1]);
  }
  return [...new Set(shas)];
}

function validTips(tips) {
  return [...(tips || [])].filter((s) => typeof s === 'string' && /^([0-9a-f]{40}|[0-9a-f]{64})$/.test(s));
}

// True when the push output names `branch` as a branch the server created.
export function pushCreatedBranch(push, branch) {
  if (!push || push.status !== 0 || !branch) return false;
  const text = `${push.stdout || ''}\n${push.stderr || ''}`;
  return text.split('\n').some((line) => /^\s*\*\s+\[new branch\]\s/.test(line) && line.trim().endsWith(`-> ${branch}`));
}

// Pure: assemble the marker.
export function buildRunOwnership({ runId = null, branch = null, startSha = null, headSha = null, branchCommits = [], runCommits = null, pushed = false, branchCreatedByPush = false, provenanceUnverified = false }) {
  const scanned = Array.isArray(runCommits);
  const runSet = new Set(scanned ? runCommits : []);
  const all = [...new Set(branchCommits || [])];
  const allOwned = scanned && all.length > 0 && all.every((c) => runSet.has(c));
  // Unverified provenance withholds every authorship claim, not only ownsBranch.
  const headOwned = !provenanceUnverified && !!headSha && runSet.has(headSha);
  const ownsBranch = !!(!provenanceUnverified && pushed && branchCreatedByPush && allOwned && headOwned);
  return {
    version: RUN_OWNERSHIP_VERSION,
    runId,
    branch,
    startSha: startSha || null,
    headSha: headSha || null,
    runCommits: scanned && !provenanceUnverified ? runCommits : null,
    scanError: !scanned,
    pushed: !!pushed,
    branchCreatedByPush: !!branchCreatedByPush,
    headOwned,
    provenanceUnverified: !!provenanceUnverified,
    ownsBranch,
  };
}
