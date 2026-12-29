// Issue #805: commits the agent REPLACED on the work branch itself (an amend, an in-place
// rebase, a squash with a soft reset) stay in the reflog, so finalizeGit's reflog walk took
// them for stranded work and refused to push the finished branch. These helpers tell them
// apart: a stray is superseded when it was part of the work branch's own history, HEAD ended
// on the work branch, and that branch carries new commits of its own. Every doubt (a failed
// git call, no reflog) leaves the commit a stray, i.e. the refuse-and-preserve path.
import { chmodSync, mkdirSync, readdirSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';

const BUNDLE_MAX_AGE_MS = 7 * 24 * 60 * 60 * 1000;
const lines = (r) => String(r?.stdout || '').trim().split('\n').filter(Boolean);

// A reflog, newest first: [{ sha, subject }], or null when it cannot be read.
function readReflog(git, ref) {
  const r = git(['log', '-g', '--format=%H%x09%gs', ref, '--']);
  if (r.status !== 0) return null;
  return lines(r).map((l) => { const i = l.indexOf('\t'); return i < 0 ? { sha: l, subject: '' } : { sha: l.slice(0, i), subject: l.slice(i + 1) }; });
}

/**
 * The commits a rebase of `branch` made on the detached HEAD, from the HEAD reflog (newest
 * first). Only the step's own commit counts, never its ancestors. A segment is a rebase of
 * `branch` when it ends with "returning to refs/heads/<branch>". A segment with a checkout in
 * it is ignored: HEAD left the rebase. In an ABORTED rebase only the rebase's own copies count,
 * not a commit the agent made by hand there.
 */
export function rebaseStepCommits(entries, branch) {
  const out = new Set();
  let seg = null; // { steps: [{ sha, byRebase }], left }
  for (const { sha, subject } of [...entries].reverse()) {
    // `[^:]*` keeps a commit subject ("commit: … (start): …") from posing as a rebase entry.
    const m = /^(?:rebase|pull)\b[^:]*?\(?(start|finish|finished|abort|continue|\w+)\)?: (.*)$/.exec(subject);
    const kind = m?.[1];
    if (kind === 'start') { seg = { steps: [], left: false }; continue; }
    if (!seg) continue;
    if (kind === 'finish' || kind === 'finished' || kind === 'abort') {
      if (!seg.left && m[2] === `returning to refs/heads/${branch}`) for (const s of seg.steps) if (s.byRebase || kind !== 'abort') out.add(s.sha);
      seg = null;
    } else if (/^checkout:/.test(subject)) seg.left = true;
    else if (m) seg.steps.push({ sha, byRebase: true });
    else if (/^(?:commit|cherry-pick)\b/.test(subject)) seg.steps.push({ sha, byRebase: false });
  }
  return out;
}

/**
 * Split `strays` by whether they were part of the work branch's own history.
 * @param {object} o
 * @param {(args: string[]) => {status:number|null, stdout?:string}} o.git
 * @param {string} o.workingBranch
 * @param {string|null} [o.startSha]
 * @param {string[]} [o.strays]
 * @returns {{ ok: boolean, history: Set<string>, hasOwnCommits: boolean, leaseSha: string|null, replacedRemote: string[] }}
 *   `history`: the strays that were on the work branch (or are steps of its rebases).
 *   `hasOwnCommits`: the branch ends with commits of this run.
 *   `leaseSha`: the remote work-branch tip a push must replace, set only when that tip was part
 *   of the work branch's history (never for commits that were merely fetched).
 *   `replacedRemote`: the commits such a push removes from the remote branch.
 */
export function inspectWorkBranch({ git, workingBranch, startSha = null, strays = [] }) {
  const none = { ok: false, history: new Set(), hasOwnCommits: false, leaseSha: null, replacedRemote: [] };
  const work = `refs/heads/${workingBranch}`;
  const remote = `refs/remotes/origin/${workingBranch}`;
  const otherRemotes = [`--exclude=origin/${workingBranch}`, '--remotes'];
  const head = git(['symbolic-ref', '-q', 'HEAD']);
  if (head.status !== 0 || String(head.stdout || '').trim() !== work) return none;
  const workLog = readReflog(git, work);
  const headLog = readReflog(git, 'HEAD');
  if (!workLog?.length || !headLog) return none;
  const roots = [...new Set(workLog.map((e) => e.sha))];
  const steps = rebaseStepCommits(headLog, workingBranch);

  const rt = git(['rev-parse', '--verify', '--quiet', `${remote}^{commit}`]);
  if (rt.status !== 0 && !(rt.status === 1 && !rt.signal && !rt.timedOut)) return none;
  const remoteTip = rt.status === 0 ? String(rt.stdout || '').trim() : null;
  // Tips of the remote work branch this run did not push itself: another author's commits, so
  // a branch that merely sits on them has nothing of its own.
  let foreign = [];
  if (remoteTip) {
    const remoteLog = readReflog(git, remote);
    if (!remoteLog) return none;
    foreign = remoteLog.length ? [...new Set(remoteLog.filter((e) => !/^update by push\b/.test(e.subject)).map((e) => e.sha))] : [remoteTip];
  }
  const own = git(['rev-list', '--max-count=1', work, '--not', ...(startSha ? [startSha] : []), ...foreign, ...otherRemotes]);
  if (own.status !== 0) return none;
  const hasOwnCommits = lines(own).length > 0;

  const history = new Set();
  if (strays.length) {
    const reach = git(['rev-list', ...roots, '--not', work, '--remotes']);
    if (reach.status !== 0) return none;
    const reachable = new Set(lines(reach));
    for (const c of strays) if (reachable.has(c) || steps.has(c)) history.add(c);
  }

  let leaseSha = null;
  let replacedRemote = [];
  if (remoteTip && hasOwnCommits) {
    const gone = git(['rev-list', remoteTip, '--not', work]);
    const unseen = git(['rev-list', '--max-count=1', remoteTip, '--not', ...roots]);
    if (gone.status !== 0 || unseen.status !== 0) return none;
    if (lines(gone).length && !lines(unseen).length) {
      leaseSha = remoteTip;
      const r = git(['rev-list', remoteTip, '--not', work, ...otherRemotes]);
      if (r.status !== 0) return none;
      replacedRemote = lines(r);
    }
  }
  return { ok: true, history, hasOwnCommits, leaseSha, replacedRemote };
}

/**
 * Keep superseded commits recoverable after the workspace is reaped: write them to a git bundle
 * in `dir` on this host. They are not pushed: an amend is also how a secret is taken out of a
 * commit. Returns the bundle path, or null (the caller then keeps the workspace instead).
 * @param {{ git: (args: string[]) => {status:number|null, stdout?:string}, dir: string|null, name: string, commits: string[], workingBranch: string, now?: number }} o
 */
export function bundleSuperseded({ git, dir, name, commits, workingBranch, now = Date.now() }) {
  if (!dir || !commits.length) return null;
  const file = join(dir, `${String(name).replace(/[^\w.-]/g, '_')}.bundle`);
  try {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    for (const n of readdirSync(dir)) {
      if (!n.endsWith('.bundle')) continue;
      const p = join(dir, n);
      try { if (now - statSync(p).mtimeMs > BUNDLE_MAX_AGE_MS) rmSync(p, { force: true }); } catch { /* a concurrent worker removed it */ }
    }
    // A bundle can only name refs; the refs also keep the objects alive in a kept workspace.
    const prefix = 'refs/nano/superseded/';
    for (const c of commits) if (git(['update-ref', `${prefix}${c}`, c]).status !== 0) return null;
    const r = git(['bundle', 'create', '--quiet', file, `--glob=${prefix}*`, '--not', `refs/heads/${workingBranch}`, `--exclude=origin/${workingBranch}`, '--remotes']);
    if (r.status !== 0) { rmSync(file, { force: true }); return null; }
    chmodSync(file, 0o600);
    return file;
  } catch { return null; }
}
