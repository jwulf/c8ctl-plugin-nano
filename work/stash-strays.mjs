// Issue #787: `git rev-list --reflog` also walks the reflog of refs/stash, so a stash
// entry's own commit and its index/untracked parents looked like stranded work and
// blocked the push. These helpers identify exactly those internal commits (never the
// stash's FIRST parent, which can be a genuinely stranded commit) and report stashes
// whose changes are not in the pushed branch, so the workspace is kept for them.

const lines = (s) => String(s || '').trim().split('\n').filter(Boolean);

// Every stash entry: { sha, parents }. `git` is (args) => { status, stdout }.
export function listStashEntries(git) {
  const has = git(['rev-parse', '-q', '--verify', 'refs/stash']);
  if (has.status !== 0) return { ok: true, entries: [] };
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
// A failed git call counts as "not covered" (fail closed: keep the workspace).
export function uncoveredStashes(git, entries, ref) {
  const out = [];
  for (const e of entries) {
    const [base, , untracked] = e.parents;
    let covered = !!base;
    if (covered) {
      const changed = git(['diff', '--name-only', '--no-renames', base, e.sha]);
      if (changed.status !== 0) covered = false;
      else if (lines(changed.stdout).length) {
        const d = git(['diff', '--name-only', '--no-renames', e.sha, ref, '--', ...lines(changed.stdout)]);
        covered = d.status === 0 && lines(d.stdout).length === 0;
      }
    }
    if (covered && untracked) {
      const files = git(['ls-tree', '-r', '--name-only', untracked]);
      if (files.status !== 0) covered = false;
      else if (lines(files.stdout).length) {
        const d = git(['diff', '--name-only', '--no-renames', untracked, ref, '--', ...lines(files.stdout)]);
        covered = d.status === 0 && lines(d.stdout).length === 0;
      }
    }
    if (!covered) out.push(e.sha);
  }
  return out;
}
