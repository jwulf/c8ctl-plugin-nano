// Issue #617: local-only git (temp-dir repos, path/file:// remotes) runs straight through the git
// shim, whatever the cwd; a network remote outside the workspace is still brokered and refused.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join, delimiter } from 'node:path';
import { tmpdir } from 'node:os';
import { spawn, execFileSync } from 'node:child_process';
import { installGitShim, startGhBroker, buildGhScope, isLocalGitUrl, gitDestinationIsLocal, GH_BROKER_SOCKET_ENV } from './gh-broker.mjs';

test('isLocalGitUrl: paths and file:// only', () => {
  for (const u of ['/tmp/r.git', './r', '../r', 'r.git', 'file:///tmp/r.git', 'a/b:c']) assert.equal(isLocalGitUrl(u), true, u);
  for (const u of ['https://github.com/a/b.git', 'ssh://git@x/y', 'git@github.com:a/b.git', 'ext::sh -c x', 'host:path', '']) assert.equal(isLocalGitUrl(u), false, u);
});

test('gitDestinationIsLocal: remote names resolve through git, unknown names and --repo are not local', () => {
  const cfg = { 'remote.loc.url': '/srv/r.git', 'remote.net.url': 'https://github.com/a/b.git', 'remote.vcs.url': '/x', 'remote.vcs.vcs': 'hg' };
  const git = (a) => {
    if (a[0] === 'config') return cfg[a[2]] ?? null;
    if (a[0] === 'symbolic-ref') return 'main\n';
    if (a[0] === 'remote') return cfg[`remote.${a.at(-1)}.url`];
    if (a[0] === 'ls-remote') return a.at(-1);
    return null;
  };
  assert.equal(gitDestinationIsLocal(['fetch', 'loc'], git), true);
  assert.equal(gitDestinationIsLocal(['push', 'loc', 'main'], git), true);
  assert.equal(gitDestinationIsLocal(['push', 'net'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch', 'vcs'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch', 'nosuch'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch', '/abs/path.git'], git), true);
  assert.equal(gitDestinationIsLocal(['push', '--repo=loc'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch', '--all'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch'], git), false); // default origin not configured
});

test('e2e: temp-dir repo with a local remote outside the workspace: init, commit, fetch, push work; https is refused', { skip: process.platform === 'win32' }, async () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-617-'));
  const ws = join(root, 'ws'); const bin = join(root, 'bin'); const sock = join(root, 's.sock');
  execFileSync('git', ['init', '-q', ws]);
  const calls = [];
  const broker = await startGhBroker({ socketPath: sock, scope: buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] }), roots: [ws], pushRoots: [ws],
    logger: { info() {}, warn() {} }, gitFetch: (r) => { calls.push(r); return { status: 0, stdout: '', stderr: '' }; }, gitPush: (r) => { calls.push(r); return { status: 0, stdout: '', stderr: '' }; } });
  const env = { PATH: [bin, process.env.PATH].join(delimiter), HOME: root, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0', [GH_BROKER_SOCKET_ENV]: sock,
    GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@t', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@t' };
  try {
    installGitShim(bin, { socketPath: sock });
    const tmp = join(root, 'scratch');
    // Async: the broker answers in this process, so a sync spawn would deadlock.
    const sb = (cwd, ...args) => new Promise((res) => {
      const c = spawn('git', args, { cwd, env }); let stderr = '';
      c.stderr.on('data', (d) => { stderr += d; }); c.on('close', (status) => res({ status, stderr }));
    });
    const ok = (r) => assert.equal(r.status, 0, r.stderr);
    ok(await sb(root, 'init', '-q', '--bare', join(root, 'up.git')));
    ok(await sb(root, 'init', '-q', '-b', 'main', tmp));
    writeFileSync(join(tmp, 'a.txt'), 'a');
    ok(await sb(tmp, 'add', 'a.txt'));
    ok(await sb(tmp, 'commit', '-qm', 'a'));
    ok(await sb(tmp, 'remote', 'add', 'origin', join(root, 'up.git')));
    ok(await sb(tmp, 'push', '-q', 'origin', 'main'));
    ok(await sb(tmp, 'fetch', '-q', 'origin'));
    ok(await sb(tmp, 'fetch', '-q', `file://${join(root, 'up.git')}`, 'main'));
    ok(await sb(root, '-C', tmp, 'push', '-q', '../up.git', 'main:other'));
    assert.equal(calls.length, 0, 'local operations never reach the broker');
    ok(await sb(tmp, 'remote', 'add', 'gh', 'https://github.com/acme/app.git'));
    const bad = await sb(tmp, 'fetch', 'gh');
    assert.notEqual(bad.status, 0);
    assert.match(bad.stderr, /outside the job workspace/);
    assert.equal(calls.length, 0);
  } finally { await broker.close(); rmSync(root, { recursive: true, force: true }); }
});
