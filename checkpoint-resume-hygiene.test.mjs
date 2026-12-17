// Issue #623: WIP checkpoints leave out scratch + generated files, a restore carries a
// manifest of unpushed vs uncommitted work, and already-delivered checkpoints are skipped.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import {
  createGitRunner, snapshotWorktree, fetchCheckpoint, pushCheckpoint, restoreCheckpoint,
  checkpointRestoredNote, restoreManifest, isScratchPath, checkpointContainedIn, isPriorFallbackBranch,
} from './agent-checkpoint.mjs';

const ENV = {
  ...process.env,
  GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com',
  GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com',
  GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
};
const sh = (cwd, ...args) => {
  const r = spawnSync('git', args, { cwd, env: ENV, encoding: 'utf8' });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')}: ${r.stderr}`);
  return r.stdout.trim();
};
function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'ckpt623-'));
  const remote = join(root, 'remote.git');
  sh(root, 'init', '-q', '--bare', '-b', 'main', remote);
  const seed = join(root, 'seed');
  sh(root, 'clone', '-q', remote, seed);
  writeFileSync(join(seed, 'a.txt'), 'one\n');
  mkdirSync(join(seed, 'gen'));
  writeFileSync(join(seed, 'gen', 'out.js'), 'v1\n');
  writeFileSync(join(seed, '.gitattributes'), 'gen/** linguist-generated=true\n');
  sh(seed, 'add', '-A');
  sh(seed, 'commit', '-q', '-m', 'init');
  sh(seed, 'push', '-q', 'origin', 'HEAD:main');
  const clone = (name) => {
    const dir = join(root, name);
    sh(root, 'clone', '-q', remote, dir);
    return { dir, git: createGitRunner({ cwd: dir, env: ENV }) };
  };
  return { root, clone, cleanup: () => rmSync(root, { recursive: true, force: true }) };
}
const treeFiles = (dir, sha) => sh(dir, 'ls-tree', '-r', '--name-only', sha).split('\n');

test('isScratchPath', () => {
  assert.equal(isScratchPath('.scratch/rd.java'), true);
  assert.equal(isScratchPath('sub/.scratch/x'), true);
  assert.equal(isScratchPath('scratch/x'), false);
});

test('snapshot leaves out untracked scratch and declared-generated drift', async () => {
  const f = fixture();
  try {
    const { dir, git } = f.clone('w');
    const base = sh(dir, 'rev-parse', 'HEAD');
    mkdirSync(join(dir, '.scratch'));
    writeFileSync(join(dir, '.scratch', 'rd.java'), 'probe\n');
    writeFileSync(join(dir, 'gen', 'out.js'), 'drift\n');
    writeFileSync(join(dir, 'a.txt'), 'two\n');
    const snap = await snapshotWorktree({ git, baseSha: base });
    assert.ok(snap.sha);
    const files = treeFiles(dir, snap.sha);
    assert.ok(!files.includes('.scratch/rd.java'));
    assert.equal(sh(dir, 'show', `${snap.sha}:gen/out.js`), 'v1');
    assert.equal(sh(dir, 'show', `${snap.sha}:a.txt`), 'two');
    assert.deepEqual(snap.excluded.map((e) => e.why).sort(), ['generated', 'scratch']);
  } finally { f.cleanup(); }
});

test('restore carries a manifest of unpushed commits, uncommitted and differing files; note warns about debug edits', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const base = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'b.txt'), 'committed\n');
    sh(a.dir, 'add', 'b.txt'); sh(a.dir, 'commit', '-q', '-m', 'local only commit');
    writeFileSync(join(a.dir, 'a.txt'), 'wip\n');
    const snap = await snapshotWorktree({ git: a.git, baseSha: base });
    const ref = 'refs/nano/wip/1';
    assert.equal((await pushCheckpoint({ git: a.git, ref, sha: snap.sha })).ok, true);
    const b = f.clone('b');
    const cp = await fetchCheckpoint({ git: b.git, ref });
    const r = await restoreCheckpoint({ git: b.git, checkpoint: cp });
    assert.equal(r.restored, true);
    assert.deepEqual(r.manifest.unpushedCommits.map((c) => c.subject), ['local only commit']);
    assert.deepEqual(r.manifest.uncommitted, ['a.txt']);
    assert.deepEqual(r.manifest.differsFromRemote.sort(), ['a.txt', 'b.txt']);
    const note = checkpointRestoredNote(r);
    assert.match(note, /local only commit/);
    assert.match(note, /Committed but NOT pushed/);
    assert.match(note, /Uncommitted working-tree changes:\n {2}a\.txt/);
    assert.match(note, /debug code/);
  } finally { f.cleanup(); }
});

test('a checkpoint already contained in the remote branch is not restored', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const base = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'a.txt'), 'done\n');
    const snap = await snapshotWorktree({ git: a.git, baseSha: base });
    const ref = 'refs/nano/wip/2';
    await pushCheckpoint({ git: a.git, ref, sha: snap.sha });
    // The work is then committed and pushed (delivered).
    sh(a.dir, 'commit', '-qam', 'deliver'); sh(a.dir, 'push', '-q', 'origin', 'HEAD:main');
    const b = f.clone('b');
    const cp = await fetchCheckpoint({ git: b.git, ref });
    const r = await restoreCheckpoint({ git: b.git, checkpoint: cp });
    assert.equal(r.restored, false);
    assert.equal(r.alreadyDelivered, true);
    assert.equal(sh(b.dir, 'status', '--porcelain'), '');
    assert.match(checkpointRestoredNote(r), /ALREADY DELIVERED/);
    assert.equal(r.deliveredIsHead, true);
    assert.match(checkpointRestoredNote(r), /Continue from the current branch state/);
  } finally { f.cleanup(); }
});

test('a checkpoint contained in an open PR head (deliveredShas) is not restored', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const base = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'a.txt'), 'pr\n');
    const snap = await snapshotWorktree({ git: a.git, baseSha: base });
    const ref = 'refs/nano/wip/3';
    await pushCheckpoint({ git: a.git, ref, sha: snap.sha });
    sh(a.dir, 'commit', '-qam', 'pr work'); sh(a.dir, 'push', '-q', 'origin', 'HEAD:refs/heads/feat/x');
    const prHead = sh(a.dir, 'rev-parse', 'HEAD');
    const b = f.clone('b');
    const cp = await fetchCheckpoint({ git: b.git, ref });
    sh(b.dir, 'fetch', '-q', 'origin', 'feat/x');
    const notDelivered = await restoreCheckpoint({ git: createGitRunner({ cwd: f.clone('c').dir, env: ENV }), checkpoint: { ...cp } });
    assert.equal(notDelivered.restored, true);
    const r = await restoreCheckpoint({ git: b.git, checkpoint: cp, deliveredShas: [prHead] });
    assert.equal(r.alreadyDelivered, true);
    assert.equal(r.deliveredIn, prHead);
    assert.equal(r.deliveredIsHead, false);
    const note = checkpointRestoredNote(r);
    assert.ok(note.includes(prHead), 'note names the delivered SHA');
    assert.match(note, /NOT checked out/);
    assert.doesNotMatch(note, /Continue from the current branch state/);
  } finally { f.cleanup(); }
});

test('snapshot reverts deletions of tracked generated files', async () => {
  const f = fixture();
  try {
    const { dir, git } = f.clone('w');
    const base = sh(dir, 'rev-parse', 'HEAD');
    rmSync(join(dir, 'gen', 'out.js'));
    writeFileSync(join(dir, 'a.txt'), 'two\n');
    const snap = await snapshotWorktree({ git, baseSha: base });
    assert.equal(sh(dir, 'show', `${snap.sha}:gen/out.js`), 'v1');
    assert.deepEqual(snap.excluded, [{ path: 'gen/out.js', why: 'generated' }]);
  } finally { f.cleanup(); }
});

test('an empty-base checkpoint compares local commits against the empty tree', async () => {
  const root = mkdtempSync(join(tmpdir(), 'ckpt623e-'));
  try {
    const dir = join(root, 'w');
    sh(root, 'init', '-q', '-b', 'main', dir);
    const git = createGitRunner({ cwd: dir, env: ENV });
    writeFileSync(join(dir, 'x.txt'), 'local\n');
    sh(dir, 'add', '-A'); sh(dir, 'commit', '-q', '-m', 'first local');
    const snap = await snapshotWorktree({ git, baseSha: '' });
    assert.ok(snap.sha);
    const parent = sh(dir, 'rev-parse', `${snap.sha}^1`);
    // A later, unrelated non-empty head does not contain the committed-only work.
    sh(dir, 'checkout', '-q', '--orphan', 'other'); sh(dir, 'rm', '-rqf', '.');
    writeFileSync(join(dir, 'y.txt'), 'y\n'); sh(dir, 'add', '-A'); sh(dir, 'commit', '-q', '-m', 'other');
    const other = sh(dir, 'rev-parse', 'HEAD');
    assert.equal(await checkpointContainedIn({ git, checkpoint: { sha: snap.sha, parent, base: '' }, candidate: other }), false);
    assert.equal(await checkpointContainedIn({ git, checkpoint: { sha: snap.sha, parent, base: '' }, candidate: parent }), true);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('manifest baseline is the explicit remote working-branch tip, not the clone HEAD', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const base = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'b.txt'), 'pushed\n');
    sh(a.dir, 'add', 'b.txt'); sh(a.dir, 'commit', '-q', '-m', 'pushed commit');
    sh(a.dir, 'push', '-q', 'origin', 'HEAD:refs/heads/feat/x');
    const tip = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'a.txt'), 'wip\n');
    const snap = await snapshotWorktree({ git: a.git, baseSha: base });
    await pushCheckpoint({ git: a.git, ref: 'refs/nano/wip/9', sha: snap.sha });
    const b = f.clone('b'); // cloned at main, not feat/x
    sh(b.dir, 'fetch', '-q', 'origin', 'feat/x');
    const cp = await fetchCheckpoint({ git: b.git, ref: 'refs/nano/wip/9' });
    const r = await restoreCheckpoint({ git: b.git, checkpoint: cp, remoteTip: tip });
    assert.equal(r.restored, true);
    assert.deepEqual(r.manifest.unpushedCommits, []);
    assert.deepEqual(r.manifest.differsFromRemote, ['a.txt']);
  } finally { f.cleanup(); }
});

test('isPriorFallbackBranch validates the prior fallback identity across run ids', () => {
  const cp = { branch: 'nano/agent-work/main-run-1', runId: 'run-1', baseRef: 'main' };
  const expectedBranch = 'nano/agent-work/main-run-2';
  assert.equal(isPriorFallbackBranch({ checkpoint: cp, expectedBranch, expectedBranchEphemeral: true, expectedBaseRef: 'main' }), true);
  assert.equal(isPriorFallbackBranch({ checkpoint: cp, expectedBranch, expectedBranchEphemeral: false, expectedBaseRef: 'main' }), false);
  assert.equal(isPriorFallbackBranch({ checkpoint: { ...cp, runId: 'other' }, expectedBranch, expectedBranchEphemeral: true, expectedBaseRef: 'main' }), false);
  assert.equal(isPriorFallbackBranch({ checkpoint: { ...cp, baseRef: 'dev' }, expectedBranch, expectedBranchEphemeral: true, expectedBaseRef: 'main' }), false);
  assert.equal(isPriorFallbackBranch({ checkpoint: { ...cp, branch: 'feature/x' }, expectedBranch, expectedBranchEphemeral: true, expectedBaseRef: 'main' }), false);
});

test('manifest labels prior-run commits replayed into the worktree (not on the branch)', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const tip = sh(a.dir, 'rev-parse', 'HEAD');
    sh(a.dir, 'checkout', '-qb', 'side');
    writeFileSync(join(a.dir, 'r.txt'), 'x\n'); sh(a.dir, 'add', 'r.txt'); sh(a.dir, 'commit', '-qm', 'prior local work');
    const parent = sh(a.dir, 'rev-parse', 'HEAD');
    sh(a.dir, 'checkout', '-q', tip);
    const m = await restoreManifest({ git: a.git, remoteTip: tip, checkpointParent: parent });
    assert.equal(m.replayedCommits.length, 1);
    assert.equal(m.replayedCommits[0].sha, parent);
    assert.match(checkpointRestoredNote({ restored: true, manifest: m }), /REPLAYED[\s\S]*prior local work/);
    const m2 = await restoreManifest({ git: a.git, remoteTip: tip, checkpointParent: tip });
    assert.equal(m2.replayedCommits.length, 0);
  } finally { f.cleanup(); }
});

test('manifest lists only commits replayed when the remote base was force-pushed', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const oldBase0 = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'o.txt'), 'old\n'); sh(a.dir, 'add', 'o.txt'); sh(a.dir, 'commit', '-qm', 'old base commit');
    const oldBase = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'w.txt'), 'w\n'); sh(a.dir, 'add', 'w.txt'); sh(a.dir, 'commit', '-qm', 'prior work A');
    writeFileSync(join(a.dir, 'v.txt'), 'v\n'); sh(a.dir, 'add', 'v.txt'); sh(a.dir, 'commit', '-qm', 'prior work B');
    const parent = sh(a.dir, 'rev-parse', 'HEAD');
    // Force-pushed base: rewritten from oldBase0, and already carries a cherry-pick of work A.
    sh(a.dir, 'checkout', '-q', oldBase0);
    writeFileSync(join(a.dir, 'n.txt'), 'new\n'); sh(a.dir, 'add', 'n.txt'); sh(a.dir, 'commit', '-qm', 'rewritten base');
    writeFileSync(join(a.dir, 'w.txt'), 'w\n'); sh(a.dir, 'add', 'w.txt'); sh(a.dir, 'commit', '-qm', 'prior work A (picked)');
    const tip = sh(a.dir, 'rev-parse', 'HEAD');
    const m = await restoreManifest({ git: a.git, remoteTip: tip, checkpointParent: parent, checkpointBase: oldBase });
    assert.deepEqual(m.replayedCommits.map((c) => c.subject), ['prior work B']);
    assert.ok(!m.replayedCommits.some((c) => c.sha === oldBase));
  } finally { f.cleanup(); }
});

test('manifestBaselineTip falls back to the prior fallback branch tip (#623)', async () => {
  const { manifestBaselineTip } = await import('./work/workspace-checkpoints.mjs');
  assert.equal(manifestBaselineTip('', 'abc'), 'abc');
  assert.equal(manifestBaselineTip('def', 'abc'), 'def');
  assert.equal(manifestBaselineTip('', ''), '');
});

test('a delivery tip HEAD already includes (then changed the same file) counts as checked out', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const base = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'a.txt'), 'pr\n');
    const snap = await snapshotWorktree({ git: a.git, baseSha: base });
    await pushCheckpoint({ git: a.git, ref: 'refs/nano/wip/9', sha: snap.sha });
    sh(a.dir, 'commit', '-qam', 'pr work');
    const prTip = sh(a.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(a.dir, 'a.txt'), 'newer\n');
    sh(a.dir, 'commit', '-qam', 'newer'); sh(a.dir, 'push', '-q', 'origin', 'HEAD:main');
    const b = f.clone('b');
    const cp = await fetchCheckpoint({ git: b.git, ref: 'refs/nano/wip/9' });
    const r = await restoreCheckpoint({ git: b.git, checkpoint: cp, deliveredShas: [prTip] });
    assert.equal(r.alreadyDelivered, true);
    assert.equal(r.deliveredIn, prTip);
    assert.equal(r.deliveredIsHead, true);
    assert.doesNotMatch(checkpointRestoredNote(r), /NOT checked out/);
  } finally { f.cleanup(); }
});

test('checkpointContainedIn sees gitlink changes despite diff.ignoreSubmodules=all', async () => {
  const f = fixture();
  try {
    const a = f.clone('a');
    const base = sh(a.dir, 'rev-parse', 'HEAD');
    sh(a.dir, 'config', 'diff.ignoreSubmodules', 'all');
    sh(a.dir, 'update-index', '--add', '--cacheinfo', `160000,${base},sub`);
    sh(a.dir, 'commit', '-qm', 'gitlink');
    const sha = sh(a.dir, 'rev-parse', 'HEAD');
    assert.equal(await checkpointContainedIn({ git: a.git, checkpoint: { sha, base }, candidate: base }), false);
    assert.equal(await checkpointContainedIn({ git: a.git, checkpoint: { sha, base }, candidate: sha }), true);
  } finally { f.cleanup(); }
});

test('containment treats magic-looking filenames literally (no pathspec magic)', async () => {
  const root = mkdtempSync(join(tmpdir(), 'ckpt623p-'));
  try {
    const dir = join(root, 'w');
    sh(root, 'init', '-q', '-b', 'main', dir);
    const git = createGitRunner({ cwd: dir, env: ENV });
    writeFileSync(join(dir, 'base.txt'), 'b\n');
    sh(dir, 'add', '-A'); sh(dir, 'commit', '-q', '-m', 'base');
    const base = sh(dir, 'rev-parse', 'HEAD');
    writeFileSync(join(dir, ':(exclude)*'), 'work\n');
    const snap = await snapshotWorktree({ git, baseSha: base });
    assert.ok(snap.sha);
    assert.equal(await checkpointContainedIn({ git, checkpoint: { sha: snap.sha, parent: base, base }, candidate: base }), false);
    assert.equal(await checkpointContainedIn({ git, checkpoint: { sha: snap.sha, parent: base, base }, candidate: snap.sha }), true);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
