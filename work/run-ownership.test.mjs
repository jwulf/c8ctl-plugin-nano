import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buildRunOwnership, pushCreatedBranch, scanRunCommits } from './run-ownership.mjs';
import { buildResultEnvelope } from './agent-payload.mjs';

test('pushCreatedBranch reads the server [new branch] line', () => {
  assert.equal(pushCreatedBranch({ status: 0, stderr: 'To x\n * [new branch]      feat/a -> feat/a\n' }, 'feat/a'), true);
  assert.equal(pushCreatedBranch({ status: 0, stderr: '   abc..def  feat/a -> feat/a\n' }, 'feat/a'), false);
  assert.equal(pushCreatedBranch({ status: 0, stderr: 'Everything up-to-date\n' }, 'feat/a'), false);
  assert.equal(pushCreatedBranch({ status: 1, stderr: ' * [new branch]      feat/a -> feat/a\n' }, 'feat/a'), false);
  assert.equal(pushCreatedBranch({ status: 0, stderr: ' * [new branch]      feat/ab -> feat/ab\n' }, 'feat/a'), false);
});

test('buildRunOwnership fails closed', () => {
  const base = { runId: 'r', branch: 'b', headSha: 'h2', branchCommits: ['h2', 'h1'], runCommits: ['h2', 'h1'], pushed: true, branchCreatedByPush: true };
  assert.equal(buildRunOwnership(base).ownsBranch, true);
  assert.equal(buildRunOwnership({ ...base, branchCreatedByPush: false }).ownsBranch, false);
  assert.equal(buildRunOwnership({ ...base, pushed: false }).ownsBranch, false);
  assert.equal(buildRunOwnership({ ...base, runCommits: ['h2'] }).ownsBranch, false, 'a pre-existing commit');
  const s = buildRunOwnership({ ...base, runCommits: null });
  assert.equal(s.ownsBranch, false); assert.equal(s.scanError, true);
  assert.equal(buildRunOwnership({ ...base, branchCommits: [] }).ownsBranch, false);
  const r = buildRunOwnership({ ...base, provenanceUnverified: true });
  assert.equal(r.ownsBranch, false, 'checkpoint-restored commits'); assert.equal(r.provenanceUnverified, true);
});

for (const [name, importRef] of [['FETCH_HEAD', null], ['a local branch', 'refs/heads/other'], ['a nano checkpoint ref', 'refs/nano/wip/7'], ['a tag', 'refs/tags/t']]) {
  test(`scanRunCommits excludes pre-existing commits imported via ${name}`, () => {
    const dir = mkdtempSync(join(tmpdir(), 'own-'));
    try {
      const env = { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com' };
      const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', env }).trim();
      g('init', '-q', '-b', 'main');
      g('commit', '-q', '--allow-empty', '-m', 'base');
      const start = g('rev-parse', 'HEAD');
      g('commit', '-q', '--allow-empty', '-m', 'imported');
      const old = g('rev-parse', 'HEAD');
      g('reset', '-q', '--hard', start);
      if (importRef) g('update-ref', importRef, old);
      else execFileSync('sh', ['-c', `printf '%s\\t\\tbranch x\\n' ${old} > .git/FETCH_HEAD`], { cwd: dir });
      g('checkout', '-q', '-b', 'feat');
      g('merge', '-q', '--ff-only', old);
      g('commit', '-q', '--allow-empty', '-m', 'mine');
      const mine = g('rev-parse', 'HEAD');
      const runGit = (args, o) => { try { return { status: 0, stdout: execFileSync('git', args, { cwd: o.cwd, encoding: 'utf8' }) }; } catch { return { status: 1, stdout: '' }; } };
      assert.deepEqual(scanRunCommits(runGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' }), [mine]);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });
}

test('scanRunCommits excludes commits fetched from an existing remote branch', () => {
  const dir = mkdtempSync(join(tmpdir(), 'own-'));
  try {
    const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', env: { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com' } }).trim();
    g('init', '-q', '-b', 'main');
    g('commit', '-q', '--allow-empty', '-m', 'base');
    const start = g('rev-parse', 'HEAD');
    g('commit', '-q', '--allow-empty', '-m', 'old');
    const old = g('rev-parse', 'HEAD');
    g('update-ref', 'refs/remotes/origin/feat', old); // a pre-existing remote branch
    g('checkout', '-q', '-b', 'feat');
    g('commit', '-q', '--allow-empty', '-m', 'mine');
    const mine = g('rev-parse', 'HEAD');
    const runGit = (args, o) => { try { return { status: 0, stdout: execFileSync('git', args, { cwd: o.cwd, encoding: 'utf8' }) }; } catch (e) { return { status: 1, stdout: '' }; } };
    assert.deepEqual(scanRunCommits(runGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' }), [mine]);
    assert.equal(scanRunCommits(runGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/nope' }), null);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('the result envelope forwards runOwnership', () => {
  const runOwnership = buildRunOwnership({ runId: 'r' });
  const env = buildResultEnvelope({ ok: true }, { sandbox: 'none', git: { runOwnership } });
  assert.deepEqual(env.runOwnership, runOwnership);
});
