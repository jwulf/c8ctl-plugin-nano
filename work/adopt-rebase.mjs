// Adopt a rebase the harness left on a scratch branch / detached HEAD (issue #673).
//
// Agents often rebase on a temporary branch or a detached HEAD and then check the
// work branch back out without moving it. finalizeGit would refuse the push (the
// rebased commits are off the work branch) and the work would be retried from
// scratch. When EXACTLY ONE stray tip is an unambiguous rebase (or fast-forward) of
// the work branch, move the work branch to it so it can be pushed; anything
// ambiguous is left to the existing refuse-and-preserve path.
import { existsSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';

const lines = (r) => (r && r.status === 0 ? (r.stdout || '').trim().split('\n').filter(Boolean) : null);
const one = (r) => (r && r.status === 0 ? ((r.stdout || '').trim() || null) : null);

/**
 * Tips of a stray commit set: strays that are not a parent of another stray.
 * Returns null when the parent scan fails.
 */
export function strayTips(strays, git) {
  if (!strays.length) return [];
  const rows = lines(git(['rev-list', '--no-walk', '--parents', ...strays]));
  if (!rows) return null;
  const set = new Set(strays);
  const parents = new Set();
  for (const row of rows) for (const p of row.split(' ').slice(1)) if (set.has(p)) parents.add(p);
  return [...set].filter((c) => !parents.has(c));
}

/**
 * Decide and perform the adoption.
 * @param {object} o
 * @param {string} o.workspaceDir
 * @param {string} o.workingBranch
 * @param {string} [o.baseBranch]
 * @param {string[]} o.strays  unpublished commits the work-branch push would not publish
 * @param {(args: string[]) => {status:number, stdout?:string}} o.git  runs git in the workspace
 * @returns {{ adopted: true, from: string, to: string, kind: 'fast-forward'|'rebase', leaseSha: string|null } | { adopted: false, reason: string }}
 */
export function adoptRebasedStray({ workspaceDir, workingBranch, baseBranch = '', strays, git }) {
  const no = (reason) => ({ adopted: false, reason });
  if (!workingBranch || !strays?.length) return no('no strays');
  for (const p of ['rebase-merge', 'rebase-apply', 'MERGE_HEAD', 'CHERRY_PICK_HEAD']) {
    let path = one(git(['rev-parse', '--git-path', p]));
    if (!path) return no('could not read the git dir');
    if (!isAbsolute(path)) path = join(workspaceDir, path);
    if (existsSync(path)) return no(`a ${p} is in progress`);
  }
  const from = one(git(['rev-parse', '--verify', '--quiet', `refs/heads/${workingBranch}^{commit}`]));
  if (!from) return no('the work branch does not resolve');
  const tips = strayTips(strays, git);
  if (!tips) return no('stray tip scan failed');
  if (tips.length !== 1) return no(`${tips.length} stray tips (ambiguous)`);
  const to = tips[0];
  const isAncestor = (a, b) => git(['merge-base', '--is-ancestor', a, b]).status === 0;
  // Only a genuine REBASE onto the current base is adopted: commits merely stacked on
  // a side branch may be unrelated work, so they keep the refuse-and-preserve path.
  const base = baseBranch && !baseBranch.startsWith('-') ? one(git(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${baseBranch}^{commit}`])) : null;
  if (!base) return no('no origin base to check the rebase against');
  if (!isAncestor(base, to)) return no('the stray tip is not on top of the current base');
  if (isAncestor(base, from)) return no('the work branch already contains the base (not a rebase)');
  // Every work-branch commit must be present (by patch-id) in the stray tip.
  const cherry = lines(git(['cherry', to, from]));
  if (!cherry) return no('patch-id comparison failed');
  if (cherry.some((l) => l.startsWith('+'))) return no('the stray tip is missing work-branch commits');
  // `git cherry` ignores merge commits, so a rebase that dropped merge-only changes
  // (e.g. conflict resolutions) would pass the patch-id check. Refuse when the work
  // branch has any merge commit the stray tip does not contain.
  const merges = lines(git(['rev-list', '--merges', from, '--not', to]));
  if (!merges) return no('merge-commit scan failed');
  if (merges.length) return no('the work branch has merge commits the stray tip does not contain');
  // The lease below may overwrite the remote work branch: only when everything on it
  // is already in the local work branch or the stray tip (never someone else's newer commits).
  const remoteTip = one(git(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${workingBranch}^{commit}`]));
  if (remoteTip && !isAncestor(remoteTip, from) && !isAncestor(remoteTip, to)) return no('the remote work branch has commits absent from the work branch and the stray tip');
  const kind = isAncestor(from, to) ? 'fast-forward' : 'rebase';
  // Move the branch. Keep the worktree consistent with where HEAD points.
  const head = one(git(['symbolic-ref', '-q', 'HEAD']));
  if (head === `refs/heads/${workingBranch}`) {
    if (git(['reset', '-q', '--keep', to]).status !== 0) return no('could not move the work branch (local changes)');
  } else {
    if (git(['update-ref', '-m', 'nano: adopt rebased commits', `refs/heads/${workingBranch}`, to, from]).status !== 0) return no('could not move the work branch');
    const headSha = one(git(['rev-parse', 'HEAD']));
    if (headSha === to && !head) git(['checkout', '-q', workingBranch]); // detached at the tip: re-attach (same tree)
  }
  const leaseSha = remoteTip && !isAncestor(remoteTip, to) ? remoteTip : null;
  return { adopted: true, from, to, kind, leaseSha };
}

const WORK_BRANCH_NOTE_HEADING = '## Stay on your work branch';

/** Append the "rebase in place" note to an envelope's task prompt (idempotent, never mutates). */
export function withWorkBranchNote(envelope, workingBranch) {
  if (!workingBranch || !envelope || typeof envelope !== 'object' || !envelope.task || typeof envelope.task.prompt !== 'string') return envelope;
  if (envelope.task.prompt.includes(WORK_BRANCH_NOTE_HEADING)) return envelope;
  const note = [
    '',
    WORK_BRANCH_NOTE_HEADING,
    `Your work is published from the branch \`${workingBranch}\`. Rebase or merge it IN PLACE (\`git rebase origin/<base>\` while on \`${workingBranch}\`)`,
    `and finish with \`${workingBranch}\` checked out at your final commit. Do not do the work on a scratch branch or a detached HEAD:`,
    'commits left off the work branch may not be published.',
  ].join('\n');
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n${note}` } };
}
