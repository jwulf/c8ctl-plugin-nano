// Issue #805: commits replaced on the work branch itself (amend, in-place rebase, squash) are
// superseded, not stranded: finalizeGit pushes the finished branch and lists them.
import '../test-support/hermetic-service.mjs';
import '../test-support/hermetic-state-home.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, mkdirSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { provisionRepo } from './provision.mjs';
import { finalizeGit } from './finalize.mjs';
import { shouldPreserveRunDir } from './agent-pr.mjs';
import { buildResultEnvelope } from './agent-payload.mjs';
import { rebaseStepCommits } from './superseded-commits.mjs';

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
    try {
      const src = join(root, 'src'); mkdirSync(src);
      g(['init', '-q', '-b', 'main', src]);
      commit(src, 'README.md', '# seed\n');
      const origin = join(root, 'origin.git');
      g(['clone', '-q', '--bare', src, origin]);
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
    } finally { rmSync(root, { recursive: true, force: true }); }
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

run('work dropped by a reset to someone else\'s remote tip is refused', ({ ws, src, origin, finalize, refused }) => {
  const mine = commit(ws, 'mine.txt', '1\n');
  theirPush(src, origin);
  g(['fetch', '-q', 'origin', '+refs/heads/feat/work:refs/remotes/origin/feat/work'], ws);
  g(['reset', '-q', '--hard', 'origin/feat/work'], ws);
  refused(finalize(), mine);
}, { existing: true });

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

test('supersededCommits is forwarded into io.nanobpm.agentResult', () => {
  assert.deepEqual(buildResultEnvelope({ ok: true }, { sandbox: 'none', git: { supersededCommits: ['abc'] } }).supersededCommits, ['abc']);
  assert.equal('supersededCommits' in buildResultEnvelope({ ok: true }, { sandbox: 'none', git: {} }), false);
});
