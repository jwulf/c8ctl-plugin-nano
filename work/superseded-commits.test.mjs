// Issue #805: commits replaced on the work branch itself (amend, in-place rebase, squash) are
// superseded, not stranded: finalizeGit pushes the finished branch and lists them.
import '../test-support/hermetic-service.mjs';
import '../test-support/hermetic-state-home.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { appendGitConfigEnv } from '../lib/host-git-env.mjs';
import { provisionRepo } from './provision.mjs';
import { finalizeGit } from './finalize.mjs';
import { shouldPreserveRunDir } from './agent-pr.mjs';
import { buildResultEnvelope } from './agent-payload.mjs';
import { bundleSuperseded, pruneSupersededBundles, rebaseStepCommits, wasWrittenHere } from './superseded-commits.mjs';

// A fetch, commit, rebase or merge starts `git maintenance run --auto --detach`. With two packs it
// repacks in the background, and the cleanup of the test then fails with ENOTEMPTY. process.env, not
// the env of `g`: provisionRepo and finalizeGit run git here too.
Object.assign(process.env, appendGitConfigEnv(process.env, [['maintenance.auto', 'false'], ['gc.auto', '0']]));

const skip = spawnSync('git', ['--version']).status !== 0;
const g = (args, cwd, env = {}) => {
  const r = spawnSync('git', ['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', ...args], { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1', GIT_EDITOR: 'true', ...env } });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')} failed: ${r.stderr || r.stdout}`);
  return (r.stdout || '').trim();
};
const tip = (dir, ref = 'HEAD') => g(['rev-parse', ref], dir);
const commit = (dir, file, text, ...extra) => { writeFileSync(join(dir, file), text); g(['add', '-A'], dir); g(['commit', '-q', '-m', `edit ${file}`, ...extra], dir); return tip(dir); };

function run(name, body, { existing = false } = {}) {
  test(name, { skip }, () => {
    const root = mkdtempSync(join(tmpdir(), 'nano-superseded-'));
    const trace = join(root, 'git-trace'); const priorTrace = process.env.GIT_TRACE;
    process.env.GIT_TRACE = trace;
    try {
      const src = join(root, 'src'); mkdirSync(src);
      g(['init', '-q', '-b', 'main', src]);
      commit(src, 'README.md', '# seed\n');
      const origin = join(root, 'origin.git');
      g(['clone', '-q', '--bare', src, origin]);
      g(['config', 'receive.autogc', 'false'], origin); // git drops GIT_CONFIG_* for the receiving side of a local push
      if (existing) { g(['checkout', '-q', '-b', 'feat/work'], src); commit(src, 'old.txt', 'old\n'); g(['push', '-q', origin, 'feat/work'], src); g(['checkout', '-q', 'main'], src); }
      const envelope = {
        schemaVersion: 1,
        repository: { provider: 'github', url: origin, ref: existing ? 'feat/work' : 'main', submodules: false },
        branch: existing ? { base: 'main', push: true } : { base: 'main', create: 'feat/work', push: true },
        setup: { commands: [], env: {}, secretRefs: [] },
        task: { allowPr: false },
      };
      const prov = provisionRepo({ envelope, token: null, runDir: mkdtempSync(join(root, 'run-')) });
      const ws = prov.workspaceDir;
      assert.equal(prov.workingBranch, 'feat/work');
      const logs = [];
      const log = (m) => logs.push(m);
      const bundles = join(root, 'bundles');
      const finalize = (opts = {}) => finalizeGit({ ...prov, envelope, token: null, runId: 'run-1', supersededDir: bundles, logger: { debug() {}, info: log, warn: log, error: log }, ...opts });
      const moveBase = () => { commit(src, 'base.txt', 'advance\n'); g(['push', '-q', origin, 'main'], src); g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main'], ws); };
      const remote = () => tip(origin, 'refs/heads/feat/work');
      const pushed = (out, superseded) => {
        assert.equal(out.pushFailed, undefined, JSON.stringify(out));
        assert.equal(out.pushed, true);
        assert.equal(remote(), tip(ws));
        assert.deepEqual([...(out.supersededCommits || [])].sort(), [...superseded].sort());
      };
      const refused = (out, stray) => {
        assert.equal(out.pushFailed, true, JSON.stringify(out));
        assert.equal(out.pushed, false);
        assert.ok(out.strandedCommits.includes(stray));
        assert.equal(shouldPreserveRunDir(out), true);
      };
      body({ root, src, origin, ws, bundles, logs, finalize, moveBase, remote, pushed, refused });
      const background = readFileSync(trace, 'utf8').split('\n').filter((l) => /run_command:.* (?:maintenance run|gc --auto)/.test(l));
      assert.deepEqual(background, [], 'no git command may leave maintenance running in a repository the test deletes');
    } finally {
      if (priorTrace === undefined) delete process.env.GIT_TRACE; else process.env.GIT_TRACE = priorTrace;
      rmSync(root, { recursive: true, force: true });
    }
  });
}

run('an amend is pushed; the old commit is listed and restorable from the bundle', ({ ws, src, bundles, finalize, pushed }) => {
  const old = commit(ws, 'a.txt', '1\n');
  commit(ws, 'a.txt', '2\n', '--amend');
  mkdirSync(bundles);
  const stale = join(bundles, 'stale.bundle'); writeFileSync(stale, ''); utimesSync(stale, 1, 1);
  const out = finalize();
  pushed(out, [old]);
  assert.equal(shouldPreserveRunDir(out), false);
  assert.equal(existsSync(stale), false, 'aged bundles are pruned');
  if (process.platform !== 'win32') assert.equal(statSync(out.supersededBundle).mode & 0o777, 0o600);
  g(['fetch', '-q', out.supersededBundle, 'refs/nano/superseded/*:refs/nano/superseded/*'], src);
  assert.equal(g(['show', `${old}:a.txt`], src), '1');
  assert.equal(out.runOwnership.ownsBranch, true);
});

test('pruning removes only expired bundles and reports a failure instead of throwing', () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-prune-'));
  try {
    const day = 24 * 60 * 60; const now = Date.now();
    const file = (n, days) => { const p = join(root, n); writeFileSync(p, ''); utimesSync(p, now / 1000 - days * day, now / 1000 - days * day); return p; };
    const gone = [file('old.bundle', 8), file('killed.bundle.lock', 8)];
    const kept = [file('new.bundle', 6), file('other.txt', 8)];
    mkdirSync(join(root, 'a.bundle')); utimesSync(join(root, 'a.bundle'), 1, 1); // cannot be removed as a file
    const r = pruneSupersededBundles({ dir: root, now });
    assert.equal(r.removed, 2);
    assert.ok(r.error);
    assert.deepEqual([...gone, ...kept].map((p) => existsSync(p)), [false, false, true, true]);
    assert.ok(pruneSupersededBundles({ dir: kept[1] }).error, 'an unreadable directory is reported');
    assert.deepEqual(pruneSupersededBundles({ dir: join(root, 'missing') }), { removed: 0, error: null });
    assert.deepEqual(pruneSupersededBundles({ dir: null }), { removed: 0, error: null });
  } finally { rmSync(root, { recursive: true, force: true }); }
});

run('without a bundle the workspace is kept', ({ ws, finalize, pushed }) => {
  const old = commit(ws, 'a.txt', '1\n');
  commit(ws, 'a.txt', '2\n', '--amend');
  const out = finalize({ supersededDir: null });
  pushed(out, [old]);
  assert.equal(shouldPreserveRunDir(out), true);
});

run('an in-place rebase onto a moved base is pushed', ({ ws, finalize, moveBase, pushed }) => {
  const a = commit(ws, 'a.txt', '1\n'); const b = commit(ws, 'b.txt', '1\n');
  moveBase();
  g(['rebase', '-q', 'origin/main'], ws);
  pushed(finalize(), [a, b]);
});

run('amend, rebase, amend is pushed', ({ ws, finalize, moveBase, pushed }) => {
  const a = commit(ws, 'a.txt', '1\n');
  const b = commit(ws, 'a.txt', '2\n', '--amend');
  moveBase();
  g(['rebase', '-q', 'origin/main'], ws);
  const c = tip(ws);
  commit(ws, 'a.txt', '3\n', '--amend');
  pushed(finalize(), [a, b, c]);
});

run('a squash with a soft reset is pushed', ({ ws, finalize, pushed }) => {
  const a = commit(ws, 'a.txt', '1\n'); const b = commit(ws, 'b.txt', '1\n');
  g(['reset', '-q', '--soft', 'HEAD~2'], ws);
  g(['commit', '-q', '-m', 'squashed'], ws);
  pushed(finalize(), [a, b]);
});

run('the intermediate commits of an interactive rebase are superseded', ({ ws, finalize, moveBase, pushed }) => {
  const old = [commit(ws, 'a.txt', '1\n'), commit(ws, 'b.txt', '1\n'), commit(ws, 'c.txt', '1\n')];
  moveBase();
  g(['rebase', '-q', '-i', 'origin/main'], ws, { GIT_SEQUENCE_EDITOR: `sed -i.bak -e '2,3s/^pick/fixup/'` });
  const steps = g(['log', '-g', '--format=%H %gs', 'HEAD'], ws).split('\n').filter((l) => /rebase \((pick|fixup)\)/.test(l)).map((l) => l.split(' ')[0]);
  pushed(finalize(), [...new Set([...old, ...steps])].filter((c) => c !== tip(ws)));
});

run('a backup branch of the replaced commits does not block the push', ({ ws, finalize, pushed }) => {
  const old = commit(ws, 'a.txt', '1\n');
  g(['branch', 'backup'], ws);
  commit(ws, 'a.txt', '2\n', '--amend');
  pushed(finalize(), [old]);
});

run('an amend of a commit the agent already pushed goes out with a lease', ({ ws, finalize, pushed }) => {
  const old = commit(ws, 'a.txt', '1\n');
  g(['push', '-q', 'origin', 'feat/work'], ws);
  commit(ws, 'a.txt', '2\n', '--amend');
  pushed(finalize(), [old]);
});

run('a rebase of an existing remote branch goes out with a lease', ({ ws, finalize, moveBase, pushed }) => {
  const old = tip(ws);
  moveBase();
  g(['rebase', '-q', 'origin/main'], ws);
  pushed(finalize(), [old]);
}, { existing: true });

// PR #806 review: a lease never overwrites a base branch, however the envelope names it.
for (const base of ['feat/work', 'refs/heads/feat/work']) {
  for (const [field, opts] of [
    ['the effective base', { baseBranch: base }],
    ['branch.base', { envelope: { branch: { base, push: true }, repository: {}, task: { allowPr: false } } }],
    ['repository.baseRef', { envelope: { branch: { base: 'main', push: true }, repository: { baseRef: base }, task: { allowPr: false } } }],
  ]) {
    run(`an amend never overwrites the work branch when ${field} is '${base}'`, ({ ws, finalize, remote }) => {
      const before = remote();
      commit(ws, 'old.txt', 'new\n', '--amend');
      const out = finalize(opts);
      assert.equal(remote(), before);
      assert.equal(out.pushFailed, true, JSON.stringify(out));
      assert.equal(shouldPreserveRunDir(out), true);
    }, { existing: true });
  }
  run(`an adopted rebase never overwrites the work branch when repository.baseRef is '${base}'`, ({ ws, finalize, moveBase, remote }) => {
    const before = remote();
    moveBase();
    g(['checkout', '-q', '-b', 'scratch'], ws);
    g(['rebase', '-q', 'origin/main'], ws);
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalize({ envelope: { branch: { base: 'main', push: true }, repository: { baseRef: base }, task: { allowPr: false } } });
    assert.equal(out.adoptedStray?.forced, false, JSON.stringify(out));
    assert.equal(remote(), before);
    assert.equal(out.pushFailed, true);
    assert.equal(shouldPreserveRunDir(out), true);
  }, { existing: true });
}

const theirPush = (src, origin) => { g(['checkout', '-q', 'feat/work'], src); const sha = commit(src, 'theirs.txt', '1\n'); g(['push', '-q', origin, 'feat/work'], src); return sha; };

run('the lease refuses when someone else moved the remote branch', ({ ws, src, origin, finalize, remote }) => {
  commit(ws, 'old.txt', 'new\n', '--amend');
  const theirs = theirPush(src, origin);
  const out = finalize();
  assert.equal(out.pushFailed, true);
  assert.ok(out.pushError);
  assert.equal(remote(), theirs);
}, { existing: true });

run('commits that were fetched but never on the work branch are not overwritten', ({ ws, src, origin, finalize, remote }) => {
  commit(ws, 'old.txt', 'new\n', '--amend');
  const theirs = theirPush(src, origin);
  g(['fetch', '-q', 'origin', '+refs/heads/feat/work:refs/remotes/origin/feat/work'], ws);
  const out = finalize();
  assert.equal(out.pushFailed, true);
  assert.ok(out.pushError);
  assert.equal(remote(), theirs);
}, { existing: true });

// PR #806 review: visiting someone else's commit does not make it this branch's to replace.
const fetchTheirs = (ws, src, origin) => {
  const theirs = theirPush(src, origin);
  g(['fetch', '-q', 'origin', '+refs/heads/feat/work:refs/remotes/origin/feat/work'], ws);
  return theirs;
};
for (const [name, visit] of [
  ['a reset', (ws, theirs) => g(['reset', '-q', '--hard', theirs], ws)],
  ['a fast-forward', (ws, theirs) => { g(['reset', '-q', '--hard', 'HEAD@{1}'], ws); g(['merge', '-q', '--ff-only', theirs], ws); }],
  ['a commit pushed on top of it', (ws, theirs) => { g(['reset', '-q', '--hard', theirs], ws); commit(ws, 'top.txt', '1\n'); g(['push', '-q', 'origin', 'feat/work'], ws); }],
]) {
  run(`someone else's remote commit visited by ${name} is not overwritten`, ({ ws, src, origin, finalize, remote }) => {
    const mine = commit(ws, 'old.txt', 'new\n', '--amend');
    visit(ws, fetchTheirs(ws, src, origin));
    const before = remote();
    g(['reset', '-q', '--hard', mine], ws);
    const out = finalize();
    assert.equal(out.pushFailed, true, JSON.stringify(out));
    assert.ok(out.pushError);
    assert.equal(remote(), before);
    assert.equal(shouldPreserveRunDir(out), true);
  }, { existing: true });
}

run('someone else\'s remote commit that a rebase carried over goes out with a lease', ({ ws, src, origin, finalize, moveBase, pushed }) => {
  const old = tip(ws);
  const theirs = fetchTheirs(ws, src, origin);
  g(['merge', '-q', '--ff-only', theirs], ws);
  g(['checkout', '-q', 'main'], src);
  moveBase();
  g(['rebase', '-q', 'origin/main'], ws);
  pushed(finalize(), [old, theirs]);
}, { existing: true });

run('work dropped by a reset to someone else\'s remote tip is refused', ({ ws, src, origin, finalize, refused }) => {
  const mine = commit(ws, 'mine.txt', '1\n');
  theirPush(src, origin);
  g(['fetch', '-q', 'origin', '+refs/heads/feat/work:refs/remotes/origin/feat/work'], ws);
  g(['reset', '-q', '--hard', 'origin/feat/work'], ws);
  refused(finalize(), mine);
}, { existing: true });

// Issue #805 review: fetched history must not pass for the run's own work, whatever ref it left.
for (const [name, fetch] of [
  ['FETCH_HEAD', (ws, origin) => { g(['fetch', '-q', origin, 'refs/pull/9/head'], ws); return 'FETCH_HEAD'; }],
  ['a FETCH_HEAD a later fetch replaced', (ws, origin) => { g(['fetch', '-q', origin, 'refs/pull/9/head'], ws); const x = tip(ws, 'FETCH_HEAD'); g(['fetch', '-q', origin, 'main'], ws); return x; }],
  ['a local branch', (ws, origin) => { g(['fetch', '-q', origin, 'refs/pull/9/head:pr9'], ws); return 'pr9'; }],
]) {
  run(`work dropped by a reset to history fetched into ${name} is refused`, ({ ws, src, origin, finalize, refused }) => {
    const mine = commit(ws, 'mine.txt', '1\n');
    g(['checkout', '-q', '-b', 'pr'], src); commit(src, 'theirs.txt', '1\n');
    g(['push', '-q', origin, 'pr:refs/pull/9/head'], src);
    g(['reset', '-q', '--hard', fetch(ws, origin)], ws);
    refused(finalize(), mine);
  });
}

run('work dropped by a reset to fetched commits on top of a pushed commit is refused', ({ root, ws, origin, finalize, refused }) => {
  commit(ws, 'a.txt', '1\n');
  g(['push', '-q', 'origin', 'feat/work'], ws);
  const mine = commit(ws, 'mine.txt', '1\n');
  const other = join(root, 'other');
  g(['clone', '-q', '-b', 'feat/work', origin, other], root);
  commit(other, 'theirs.txt', '1\n');
  g(['push', '-q', 'origin', 'HEAD:refs/pull/9/head'], other);
  g(['fetch', '-q', origin, 'refs/pull/9/head'], ws);
  g(['reset', '-q', '--hard', 'FETCH_HEAD'], ws);
  refused(finalize(), mine);
});

run('an amend is still pushed after the agent pushed and fetched its own tip', ({ ws, finalize, pushed }) => {
  const old = commit(ws, 'a.txt', '1\n');
  commit(ws, 'a.txt', '2\n', '--amend');
  g(['push', '-q', 'origin', 'feat/work'], ws);
  g(['fetch', '-q', 'origin', 'feat/work'], ws);
  pushed(finalize(), [old]);
});

for (const existing of [false, true]) {
  run(`the bundle restores a replaced commit without the work branch (${existing ? 'existing' : 'new'} branch)`, ({ root, ws, origin, finalize, pushed }) => {
    commit(ws, 'a.txt', '1\n');
    const old = commit(ws, 'b.txt', '1\n');
    commit(ws, 'b.txt', '2\n', '--amend');
    const out = finalize();
    pushed(out, [old]);
    const fresh = join(root, 'fresh');
    g(['clone', '-q', '--single-branch', '-b', 'main', `file://${origin}`, fresh], root);
    g(['fetch', '-q', out.supersededBundle, 'refs/nano/superseded/*:refs/nano/superseded/*'], fresh);
    assert.equal(g(['show', `${old}:b.txt`], fresh), '1');
    assert.equal(g(['show', `${old}~1:a.txt`], fresh), '1');
  }, { existing });
}

run('no bundle is made when a partial clone lacks an object it needs', ({ root, src, origin, bundles }) => {
  const base = tip(src);
  g(['checkout', '-q', '-b', 'old'], src);
  commit(src, 'f.txt', '1\n'); const last = commit(src, 'f.txt', '2\n');
  g(['push', '-q', origin, 'old'], src);
  g(['config', 'uploadpack.allowFilter', 'true'], origin);
  const partial = join(root, 'partial');
  g(['clone', '-q', '--filter=blob:none', '-b', 'old', `file://${origin}`, partial], root);
  const git = (args) => spawnSync('git', args, { cwd: partial, encoding: 'utf8', env: { ...process.env, GIT_NO_LAZY_FETCH: '1' } });
  assert.equal(bundleSuperseded({ git, dir: bundles, name: 'p', commits: [last], baseShas: [base] }), null);
  assert.equal(existsSync(join(bundles, 'p.bundle')), false);
});

run('a commit on another branch is refused, also after an amend', ({ ws, logs, finalize, refused }) => {
  const old = commit(ws, 'a.txt', '1\n');
  commit(ws, 'a.txt', '2\n', '--amend');
  g(['checkout', '-q', '-b', 'side'], ws);
  const side = commit(ws, 'side.txt', '1\n');
  g(['checkout', '-q', 'feat/work'], ws);
  const out = finalize();
  refused(out, side);
  assert.deepEqual(out.branchMismatch, { expected: 'feat/work', actual: null, offBranch: true, strandedOnBranch: 1 });
  assert.deepEqual(out.supersededCommits, [old]);
  assert.ok(logs.some((m) => /1 commit\(s\) that were never part of it/.test(m)));
});

run('a commit on an abandoned detached HEAD is refused', ({ ws, finalize, refused }) => {
  commit(ws, 'a.txt', '1\n');
  g(['checkout', '-q', '--detach'], ws);
  const stray = commit(ws, 'b.txt', '1\n');
  g(['checkout', '-q', 'feat/work'], ws);
  refused(finalize(), stray);
});

run('a hard reset that dropped the work is refused, naming that reason', ({ ws, logs, finalize, moveBase, refused }) => {
  const lost = commit(ws, 'a.txt', '1\n');
  moveBase();
  g(['reset', '-q', '--hard', 'origin/main'], ws);
  const out = finalize();
  refused(out, lost);
  assert.deepEqual(out.branchMismatch, { expected: 'feat/work', actual: null, dropped: 1, strandedOnBranch: 0 });
  assert.ok(logs.some((m) => /dropped from 'feat\/work'/.test(m)));
  assert.ok(!logs.some((m) => /another local branch/.test(m)));
});

run('an off-branch rebase is still adopted after an amend', ({ ws, finalize, moveBase, pushed }) => {
  const old = commit(ws, 'a.txt', '1\n');
  commit(ws, 'a.txt', '2\n', '--amend');
  moveBase();
  g(['checkout', '-q', '-b', 'tmp'], ws);
  g(['rebase', '-q', 'origin/main'], ws);
  g(['checkout', '-q', 'feat/work'], ws);
  const out = finalize();
  assert.equal(out.adoptedStray?.kind, 'rebase');
  pushed(out, [old]);
});

test('rebaseStepCommits: only finished or aborted rebases of the branch count', () => {
  const steps = (...subjects) => [...rebaseStepCommits(subjects.map((subject, i) => ({ sha: `c${i}`, subject })).reverse(), 'w')];
  const start = 'rebase (start): checkout origin/main';
  const done = 'rebase (finish): returning to refs/heads/w';
  assert.deepEqual(steps(start, 'rebase (pick): a', 'commit (amend): a', 'reset: moving to HEAD^', done), ['c1', 'c2']);
  assert.deepEqual(steps('rebase -i (start): checkout x', 'rebase -i (pick): a', 'rebase -i (finish): returning to refs/heads/w'), ['c1']);
  assert.deepEqual(steps(start, 'rebase (pick): a', 'commit: by hand', 'rebase (abort): returning to refs/heads/w'), ['c1']);
  assert.deepEqual(steps(start, 'rebase (pick): a', 'rebase (finish): returning to refs/heads/other'), []);
  assert.deepEqual(steps(start, 'checkout: moving from x to y', 'commit: b', done), []);
  assert.deepEqual(steps(start, 'rebase (pick): a'), []);
  assert.deepEqual(steps('commit: rebase (start): checkout x', 'commit: b', done), []);
});

test('wasWrittenHere: only commands that write a commit count', () => {
  const written = (subject) => wasWrittenHere([{ sha: 'x', subject }], 'x');
  for (const s of ['commit: a', 'commit (amend): a', 'commit (initial): a', 'commit (merge): a', 'commit: fast-forward', 'cherry-pick: a', 'revert: a', 'am: a',
    'rebase (pick): a', 'rebase -i (fixup): a', 'rebase (continue): a', 'pull --rebase origin main (pick): a',
    "merge side: Merge made by the 'ort' strategy.", "pull https://example.com/r.git: Merge made by the 'ort' strategy."]) assert.equal(written(s), true, s);
  for (const s of ['reset: moving to FETCH_HEAD', 'checkout: moving from a to b', 'merge FETCH_HEAD: Fast-forward', 'pull origin x: Fast-forward', 'cherry-pick: fast-forward',
    'rebase (pick): fast-forward', 'rebase (start): checkout origin/main', 'rebase (finish): refs/heads/w onto abc', 'branch: Created from HEAD', '']) assert.equal(written(s), false, s);
  assert.equal(wasWrittenHere([{ sha: 'y', subject: 'commit: a' }], 'x'), false);
});

test('supersededCommits is forwarded into io.nanobpm.agentResult', () => {
  assert.deepEqual(buildResultEnvelope({ ok: true }, { sandbox: 'none', git: { supersededCommits: ['abc'] } }).supersededCommits, ['abc']);
  assert.equal('supersededCommits' in buildResultEnvelope({ ok: true }, { sandbox: 'none', git: {} }), false);
});
