import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buildRunOwnership, pushCreatedBranch, readFetchHeadShas, scanRunCommits } from './run-ownership.mjs';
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

function fhRepo() {
  const dir = mkdtempSync(join(tmpdir(), 'own-'));
  const env = { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com' };
  const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', env }).trim();
  g('init', '-q', '-b', 'main');
  g('commit', '-q', '--allow-empty', '-m', 'base');
  const start = g('rev-parse', 'HEAD');
  const tips = [];
  for (const n of ['a', 'b']) { g('commit', '-q', '--allow-empty', '-m', n); tips.push(g('rev-parse', 'HEAD')); g('reset', '-q', '--hard', start); }
  execFileSync('sh', ['-c', `printf '%s\\t\\tbranch a\\n%s\\tnot-for-merge\\tbranch b\\n' ${tips[0]} ${tips[1]} > .git/FETCH_HEAD`], { cwd: dir });
  g('checkout', '-q', '-b', 'feat');
  g('merge', '-q', '--no-edit', tips[0], tips[1]);
  g('commit', '-q', '--allow-empty', '-m', 'mine');
  return { dir, g, start, tips };
}
const realGit = (args, o) => { try { return { status: 0, stdout: execFileSync('git', args, { cwd: o.cwd, encoding: 'utf8' }) }; } catch { return { status: 1, stdout: '' }; } };

test('scanRunCommits excludes EVERY FETCH_HEAD entry', () => {
  const { dir, g, start, tips } = fhRepo();
  try {
    const got = scanRunCommits(realGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' });
    assert.ok(Array.isArray(got));
    for (const t of tips) assert.ok(!got.includes(t), 'imported tip excluded');
    assert.ok(got.includes(g('rev-parse', 'HEAD')));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('scanRunCommits fails closed when the FETCH_HEAD probe fails or is unreadable', () => {
  const { dir, start } = fhRepo();
  try {
    for (const bad of [{ status: null, stdout: '' }, { status: 1, stdout: '' }, null]) {
      const runGit = (args, o) => (args[0] === 'rev-parse' ? bad : realGit(args, o));
      assert.equal(scanRunCommits(runGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' }), null);
    }
    execFileSync('sh', ['-c', 'printf "garbage\\n" > .git/FETCH_HEAD'], { cwd: dir });
    assert.equal(scanRunCommits(realGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' }), null);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('scanRunCommits re-reads a timeout function before each git command', () => {
  const { dir, start } = fhRepo();
  try {
    let left = 1000; const seen = [];
    const runGit = (args, o) => { seen.push(o.timeoutMs); left -= 400; return realGit(args, o); };
    scanRunCommits(runGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat', timeoutMs: () => left });
    assert.deepEqual(seen, [1000, 600]);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('scanRunCommits keeps excluding tips imported by an earlier fetch after FETCH_HEAD is rewritten', () => {
  const { dir, g, start, tips } = fhRepo();
  try {
    // A second fetch replaced FETCH_HEAD: only the supervisor-recorded tips remember the first import.
    execFileSync('sh', ['-c', 'rm -f .git/FETCH_HEAD'], { cwd: dir });
    const lost = scanRunCommits(realGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' });
    assert.ok(tips.some((t) => lost.includes(t)), 'precondition: without the record the import leaks');
    const got = scanRunCommits(realGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat', importedTips: new Set([...tips, 'not-a-sha']) });
    for (const t of tips) assert.ok(!got.includes(t), 'recorded tip excluded');
    assert.ok(got.includes(g('rev-parse', 'HEAD')));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('readFetchHeadShas fails closed (without blocking) on a FIFO or symlink FETCH_HEAD', { skip: process.platform === 'win32' }, () => {
  const { dir, start } = fhRepo();
  try {
    for (const make of ['rm -f .git/FETCH_HEAD && mkfifo .git/FETCH_HEAD', 'rm -f .git/FETCH_HEAD && ln -s HEAD .git/FETCH_HEAD']) {
      execFileSync('sh', ['-c', make], { cwd: dir });
      assert.equal(readFetchHeadShas(realGit, { workspaceDir: dir }), null);
      assert.equal(scanRunCommits(realGit, { workspaceDir: dir, startSha: start, ref: 'refs/heads/feat' }), null);
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('publishFetchResult reports every fetched tip to the supervisor hook', async () => {
  const { mkdtempSync, writeFileSync } = await import('node:fs');
  const { join } = await import('node:path');
  const { tmpdir } = await import('node:os');
  const { publishFetchResult } = await import('../lib/fetch-head-isolation.mjs');
  const privDir = mkdtempSync(join(tmpdir(), 'fh-priv-')); const gitDir = mkdtempSync(join(tmpdir(), 'fh-git-'));
  try {
    const a = 'a'.repeat(40), b = 'b'.repeat(40);
    writeFileSync(join(privDir, 'FETCH_HEAD'), `${a}\t\tbranch 'x' of r\n${b}\tnot-for-merge\tbranch 'y' of r\n`);
    const seen = [];
    publishFetchResult({ privDir, gitDir }, { status: 0 }, null, (s) => seen.push(...s));
    assert.deepEqual(seen, [a, b]);
    const none = [];
    publishFetchResult({ privDir, gitDir }, { status: 1 }, null, (s) => none.push(...s));
    assert.deepEqual(none, []);
  } finally { rmSync(privDir, { recursive: true, force: true }); rmSync(gitDir, { recursive: true, force: true }); }
});
