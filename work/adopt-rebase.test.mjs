// Issue #673: finalizeGit adopts a rebase the harness left on a scratch branch /
// detached HEAD instead of refusing the push and stranding the work.
import '../test-support/hermetic-service.mjs';
import '../test-support/hermetic-state-home.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { provisionRepo } from './provision.mjs';
import { finalizeGit } from './finalize.mjs';

const gitOk = spawnSync('git', ['--version']).status === 0;
const g = (args, cwd) => {
  const r = spawnSync('git', args, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')} failed: ${r.stderr || r.stdout}`);
  return (r.stdout || '').trim();
};
const ID = ['-c', 'user.name=nano', '-c', 'user.email=nano@example.com'];
const commit = (dir, file, text, msg) => { writeFileSync(join(dir, file), text); g(['add', '-A'], dir); g([...ID, 'commit', '-q', '-m', msg], dir); return g(['rev-parse', 'HEAD'], dir); };

// origin: main (seed) + feat/work (one commit), then main advances (so feat/work must be rebased).
function setup({ pushFirst = false } = {}) {
  const root = mkdtempSync(join(tmpdir(), 'nano-adopt-'));
  const src = join(root, 'src'); mkdirSync(src);
  g(['init', '-q', src]); g(['checkout', '-q', '-B', 'main'], src);
  commit(src, 'README.md', '# seed\n', 'seed');
  const origin = join(root, 'origin.git');
  g(['clone', '-q', '--bare', src, origin]);
  const envelope = {
    schemaVersion: 1,
    repository: { provider: 'github', url: origin, submodules: false },
    branch: { base: 'main', create: 'feat/work', push: true },
    setup: { commands: [], env: {}, secretRefs: [] },
    task: { allowPr: false },
  };
  const prov = provisionRepo({ envelope, token: null, runDir: mkdtempSync(join(root, 'run-')) });
  const ws = prov.workspaceDir;
  // The agent commits on the work branch (optionally pushes it), then the base advances.
  commit(ws, 'work.txt', 'work\n', 'work');
  if (pushFirst) g(['push', '-q', 'origin', 'feat/work'], ws);
  commit(src, 'base.txt', 'advance\n', 'base advance');
  g(['push', '-q', origin, 'main'], src);
  return { root, origin, envelope, prov };
}

test('rebase on a temp branch, check out the work branch → adopted and force-pushed', { skip: !gitOk }, () => {
  const { root, origin, envelope, prov } = setup({ pushFirst: true });
  try {
    const ws = prov.workspaceDir;
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], ws), 'feat/work');
    const oldTip = g(['rev-parse', 'HEAD'], ws);
    g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main'], ws);
    g(['checkout', '-q', '-b', 'tmp-rebase'], ws);
    g([...ID, 'rebase', '-q', 'origin/main'], ws);
    const rebased = g(['rev-parse', 'HEAD'], ws);
    g(['checkout', '-q', 'feat/work'], ws);
    assert.equal(g(['rev-parse', 'HEAD'], ws), oldTip);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, undefined, JSON.stringify(out));
    assert.equal(out.pushed, true);
    assert.deepEqual(out.adoptedStray, { from: oldTip, to: rebased, kind: 'rebase', forced: true });
    assert.equal(g(['rev-parse', 'refs/heads/feat/work'], origin), rebased);
    assert.equal(g(['rev-parse', 'HEAD'], ws), rebased);
    assert.equal(g(['status', '--porcelain'], ws), '');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('rebase on a detached HEAD, back on the work branch → adopted', { skip: !gitOk }, () => {
  const { root, origin, envelope, prov } = setup();
  try {
    const ws = prov.workspaceDir;
    g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main'], ws);
    g(['checkout', '-q', '--detach'], ws);
    g([...ID, 'rebase', '-q', 'origin/main'], ws);
    const rebased = g(['rev-parse', 'HEAD'], ws);
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, JSON.stringify(out));
    assert.equal(out.adoptedStray?.kind, 'rebase');
    assert.equal(out.adoptedStray?.forced, false, 'never pushed before: a plain push');
    assert.equal(g(['rev-parse', 'refs/heads/feat/work'], origin), rebased);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('two competing stray tips → ambiguous, still refused and preserved', { skip: !gitOk }, () => {
  const { root, envelope, prov } = setup();
  try {
    const ws = prov.workspaceDir;
    g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main'], ws);
    g(['checkout', '-q', '-b', 'tmp-a'], ws); g([...ID, 'rebase', '-q', 'origin/main'], ws);
    g(['checkout', '-q', '-b', 'tmp-b', 'feat/work'], ws); commit(ws, 'other.txt', 'x\n', 'other');
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true);
    assert.equal(out.adoptedStray, undefined);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a stray tip that drops a work-branch commit is not adopted', { skip: !gitOk }, () => {
  const { root, envelope, prov } = setup();
  try {
    const ws = prov.workspaceDir;
    g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main'], ws);
    g(['checkout', '-q', '-b', 'tmp', 'origin/main'], ws); commit(ws, 'unrelated.txt', 'y\n', 'unrelated');
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true);
    assert.equal(out.adoptedStray, undefined);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a work branch with a merge commit the stray tip lacks is not adopted', { skip: !gitOk }, () => {
  const { root, envelope, prov } = setup();
  try {
    const ws = prov.workspaceDir;
    g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main'], ws);
    g(['checkout', '-q', '-b', 'side', 'feat/work~1'], ws); commit(ws, 'side.txt', 's\n', 'side');
    g(['checkout', '-q', 'feat/work'], ws); g([...ID, 'merge', '-q', '--no-ff', '--no-commit', 'side'], ws);
    // A merge-only change (like a conflict resolution): git cherry cannot see it.
    writeFileSync(join(ws, 'resolution.txt'), 'r\n'); g(['add', '-A'], ws); g([...ID, 'commit', '-q', '-m', 'merge side'], ws);
    g(['checkout', '-q', '-b', 'tmp', 'origin/main'], ws); g([...ID, 'cherry-pick', 'feat/work^1', 'side'], ws);
    g(['branch', '-q', '-D', 'side'], ws);
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.adoptedStray, undefined);
    assert.equal(out.pushFailed, true);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a remote work branch with commits absent locally is never overwritten', { skip: !gitOk }, () => {
  const { root, origin, envelope, prov } = setup({ pushFirst: true });
  try {
    const ws = prov.workspaceDir;
    // Another contributor advances the remote work branch.
    const other = join(root, 'other'); g(['clone', '-q', '-b', 'feat/work', origin, other]);
    const theirs = commit(other, 'theirs.txt', 't\n', 'theirs'); g(['push', '-q', 'origin', 'feat/work'], other);
    g(['fetch', '-q', 'origin', 'main:refs/remotes/origin/main', 'feat/work:refs/remotes/origin/feat/work'], ws);
    g(['checkout', '-q', '-b', 'tmp-rebase'], ws); g([...ID, 'rebase', '-q', 'origin/main'], ws);
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.adoptedStray, undefined);
    assert.equal(g(['rev-parse', 'refs/heads/feat/work'], origin), theirs);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('withWorkBranchNote appends once and never mutates', async () => {
  const { withWorkBranchNote } = await import('./adopt-rebase.mjs');
  const env = { task: { prompt: 'do it' } };
  const a = withWorkBranchNote(env, 'feat/x');
  assert.equal(env.task.prompt, 'do it');
  assert.match(a.task.prompt, /Stay on your work branch[\s\S]*feat\/x/);
  assert.equal(withWorkBranchNote(a, 'feat/x'), a);
  assert.equal(withWorkBranchNote(env, ''), env);
});
