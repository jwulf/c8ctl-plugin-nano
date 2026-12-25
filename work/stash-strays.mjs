// Issue #787: `git rev-list --reflog` also walks the reflog of refs/stash, so a stash
// entry's own commit and its index/untracked parents looked like stranded work and
// blocked the push. These helpers identify exactly those internal commits (never the
// stash's FIRST parent, which can be a genuinely stranded commit) and report stashes
// whose changes are not in the pushed branch, so the workspace is kept for them.

const PATH_BATCH = 200;
const lines = (s) => String(s || '').trim().split('\n').filter(Boolean);

// Every stash entry: { sha, parents }. `git` is (args) => { status, stdout }.
export function listStashEntries(git) {
  const has = git(['rev-parse', '-q', '--verify', 'refs/stash']);
  // Only a clean "ref missing" (exit 1, no signal/timeout/spawn error) means "no stash";
  // anything else is a failed scan the caller must record (fail closed).
  if (has.status === 1 && !has.signal && !has.timedOut) return { ok: true, entries: [] };
  if (has.status !== 0) return { ok: false, entries: [] };
  const r = git(['log', '-g', '--format=%H %P', 'refs/stash']);
  if (r.status !== 0) return { ok: false, entries: [] };
  const entries = lines(r.stdout).map((l) => { const [sha, ...parents] = l.split(' ').filter(Boolean); return { sha, parents }; });
  return { ok: true, entries };
}

// The stash-internal commits: each entry's own commit plus its 2nd (index) and 3rd (untracked) parents.
export function stashInternalCommits(entries) {
  const out = new Set();
  for (const e of entries) { out.add(e.sha); for (const p of e.parents.slice(1)) out.add(p); }
  return out;
}

// Entries whose changes are not all present, identically, in `ref` (the pushed branch).
// Path lists are NUL-separated and compared as sets, never passed back as pathspecs: git
// quotes unusual names, and a quoted name matches nothing, which would read as "covered".
// A failed git call counts as "not covered" (fail closed: keep the workspace).
// Every call runs with `--no-literal-pathspecs` (an inherited GIT_LITERAL_PATHSPECS=1 would make
// `:(literal)x` a filename). Diffs use the `diff-tree` plumbing, which ignores the repo's diff.*
// UI config, with `--no-textconv --no-ext-diff` (repo-configured drivers must never run on the
// host) and `--ignore-submodules=none` (`submodule.<name>.ignore` and .gitmodules reach plumbing
// too, and would hide a submodule-pointer update). A name decoded lossily (U+FFFD: not valid UTF-8 on disk)
// cannot be passed back as a pathspec, so its stash counts as "not covered".
export function uncoveredStashes(git0, entries, ref) {
  const git = (args) => git0(['--no-literal-pathspecs', ...args]);
  const DIFF = ['diff-tree', '-r', '--no-textconv', '--no-ext-diff', '--no-renames', '--ignore-submodules=none'];
  const paths = (args) => {
    const r = git(args);
    if (r.status !== 0) throw new Error(`git ${args[0]} failed`);
    const out = String(r.stdout || '').split('\0').filter(Boolean);
    if (out.some((n) => n.includes('\uFFFD'))) throw new Error('lossy path name');
    return out;
  };
  const changed = (a, b) => paths([...DIFF, '--name-only', '-z', a, b]);
  // Every path in `names` is identical in `tree` and `ref`. Compared with `diff-tree --quiet`
  // over bounded batches of literal pathspecs, so no whole-tree path list is captured.
  const inRef = (names, tree) => {
    for (let i = 0; i < names.length; i += PATH_BATCH) {
      const r = git([...DIFF, '--quiet', tree, ref, '--', ...names.slice(i, i + PATH_BATCH).map((n) => `:(literal)${n}`)]);
      if (r.status === 1 && !r.signal && !r.timedOut) return false;
      if (r.status !== 0) throw new Error('git diff-tree --quiet failed');
    }
    return true;
  };
  const covered = ({ sha, parents: [base, index, untracked] }) => {
    if (!base || !index) return false;
    const worktree = changed(base, sha);
    if (!inRef(worktree, sha)) return false;
    // A staged change the worktree version replaced is superseded; one that exists only in the index is not.
    const seen = new Set(worktree);
    if (!inRef(changed(base, index).filter((n) => !seen.has(n)), index)) return false;
    return !untracked || inRef(paths(['ls-tree', '-r', '--name-only', '-z', untracked]), untracked);
  };
  return entries.filter((e) => { try { return !covered(e); } catch { return true; } }).map((e) => e.sha);
}
