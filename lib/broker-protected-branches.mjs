// The git push broker protected-branch set. Moved from c8ctl-plugin.js.



/**
 * #438: the broker's protected set — base names (provisioned, envelope base, baseRef) plus
 * main/master, ALWAYS kept, even when one of them is also the working branch (a job working on
 * `main` must not get a brokered mid-job push to it; finalizeGit's own policy handles that).
 * Names are short: a qualified base (`refs/heads/x`) is returned as `x`.
 */
export function brokerProtectedBranches(provisioned, envelope) {
  return [...new Set([provisioned?.baseBranch, envelope?.branch?.base, envelope?.repository?.baseRef, 'main', 'master']
    .filter((b) => typeof b === 'string' && b.trim()).map((b) => b.trim().replace(/^refs\/heads\//, '')))];
}
