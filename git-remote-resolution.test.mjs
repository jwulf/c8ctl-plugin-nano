// Issue #456: the broker resolves a bare `git push`/`git fetch` destination the way git does,
// including a repository whose only remote is not `origin`, cross-checked against git itself.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { execFileSync } from 'node:child_process';
import { gitPushRemoteOf, gitFetchRemoteOf } from './gh-broker.mjs';

const git = (cwd, args) => execFileSync('git', args, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null' } });
const out = async (cwd, args) => { try { return git(cwd, args); } catch { return ''; } };

function fixture(remotes) {
  const root = mkdtempSync(join(tmpdir(), 'nano-456-'));
  const work = join(root, 'w');
  git(root, ['init', '-q', '-b', 'main', work]);
  git(work, ['-c', 'user.name=t', '-c', 'user.email=t@example.com', 'commit', '-q', '--allow-empty', '-m', 'x']);
  for (const name of remotes) {
    const bare = join(root, `${name}.git`);
    git(root, ['init', '-q', '--bare', bare]);
    git(work, ['remote', 'add', name, bare]);
  }
  return { root, work };
}

test('sole non-origin remote: push and fetch resolve to it, matching git push --dry-run --porcelain', async () => {
  const { root, work } = fixture(['upstream']);
  try {
    assert.equal(await gitPushRemoteOf(work, 'main', out), 'upstream');
    assert.equal(await gitFetchRemoteOf(work, 'main', out), 'upstream');
    const porcelain = git(work, ['push', '--dry-run', '--porcelain', 'upstream', 'main']);
    assert.match(porcelain, /^To .*upstream\.git$/m);
    // git itself pushes a bare `git push <refspec>`-less push to the same remote.
    const bare = execFileSync('git', ['-c', 'push.default=current', 'push', '--dry-run', '--porcelain'], { cwd: work, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null' } });
    assert.match(bare, /^To .*upstream\.git$/m);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('several remotes without configuration fall back to origin', async () => {
  const { root, work } = fixture(['origin', 'upstream']);
  try {
    assert.equal(await gitPushRemoteOf(work, 'main', out), 'origin');
    assert.equal(await gitFetchRemoteOf(work, 'main', out), 'origin');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('remote.pushDefault and branch.<b>.remote still win over the sole-remote fallback', async () => {
  const { root, work } = fixture(['upstream', 'fork']);
  try {
    git(work, ['config', 'remote.pushDefault', 'fork']);
    git(work, ['config', 'branch.main.remote', 'upstream']);
    assert.equal(await gitPushRemoteOf(work, 'main', out), 'fork');
    assert.equal(await gitFetchRemoteOf(work, 'main', out), 'upstream');
  } finally { rmSync(root, { recursive: true, force: true }); }
});
