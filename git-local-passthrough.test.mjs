// Issue #617: local-only git (temp-dir repos, path/file:// remotes) runs straight through the git
// shim, whatever the cwd; a network remote outside the workspace is still brokered and refused.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync, mkdirSync, readFileSync, symlinkSync, realpathSync, existsSync } from 'node:fs';
import { join, delimiter } from 'node:path';
import { tmpdir } from 'node:os';
import { spawn, execFileSync } from 'node:child_process';
import { installGitShim, startGhBroker, buildGhScope, isLocalGitUrl, gitDestinationIsLocal, gitLocalPathExists, withLocalPassthroughPins, GIT_LOCAL_PASSTHROUGH_CONFIG, GH_BROKER_SOCKET_ENV } from './gh-broker.mjs';

test('isLocalGitUrl: paths and file:// only', () => {
  for (const u of ['/tmp/r.git', './r', '../r', 'r.git', 'file:///tmp/r.git', 'a/b:c']) assert.equal(isLocalGitUrl(u), true, u);
  for (const u of ['https://github.com/a/b.git', 'ssh://git@x/y', 'git@github.com:a/b.git', 'ext::sh -c x', 'host:path', '']) assert.equal(isLocalGitUrl(u), false, u);
});

test('gitDestinationIsLocal: remote names resolve through git, unknown names and --repo are not local', () => {
  const cfg = { 'remote.loc.url': '/srv/r.git', 'remote.net.url': 'https://github.com/a/b.git', 'remote.vcs.url': '/x', 'remote.vcs.vcs': 'hg' };
  const git = (a) => {
    if (a[0] === 'config') return cfg[a[2]] ?? null;
    if (a[0] === 'symbolic-ref') return 'refs/heads/main\n';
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

test('gitDestinationIsLocal: review round 1 bypass classes fail closed; relative paths and slash names resolve', () => {
  const cfg = { 'remote.loc.url': '/srv/r.git', 'remote.origin.url': 'https://github.com/a/b.git', 'remote.team/up.url': '/srv/t.git' };
  let pushRewrite = '';
  const git = (a) => {
    if (a[0] === 'config' && a[1] === '--get-regexp') return pushRewrite || null;
    if (a[0] === 'config') return cfg[a[2]] ?? null;
    if (a[0] === 'symbolic-ref') return 'refs/heads/main\n';
    if (a[0] === 'remote') return cfg[`remote.${a.at(-1)}.url`];
    if (a[0] === 'ls-remote') return a.at(-1);
    if (a[0] === 'rev-parse') return `.git/${a.at(-1)}\n`;
    return null;
  };
  // multi-remote fetch forms, anywhere in argv, abbreviated or clustered
  for (const argv of [['fetch', '-m', 'loc', 'origin'], ['fetch', 'loc', '--multiple', 'origin'], ['fetch', 'loc', '--mult', 'origin'], ['fetch', '-qm', 'loc', 'origin'], ['fetch', 'loc', '--al'], ['fetch', 'loc', '--stdin'], ['push', 'loc', '--rep=origin']])
    assert.equal(gitDestinationIsLocal(argv, git), false, argv.join(' '));
  // explicit submodule recursion
  for (const argv of [['fetch', '--recurse-submodules=yes', 'loc'], ['fetch', '--recurse-submodules', 'loc'], ['push', '--recurse-submodules=on-demand', 'loc'], ['fetch', '--recurse', 'loc']])
    assert.equal(gitDestinationIsLocal(argv, git), false, argv.join(' '));
  assert.equal(gitDestinationIsLocal(['fetch', '--recurse-submodules=no', 'loc'], git), true);
  // pushInsteadOf rewrites stay brokered for push
  pushRewrite = 'url.https://example.com/app.git.pushinsteadof /tmp/up.git';
  assert.equal(gitDestinationIsLocal(['push', '/tmp/up.git', 'HEAD'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch', '/tmp/up.git'], git), true);
  pushRewrite = '';
  // relative paths that exist, and remote names containing '/'
  const exists = (p) => p === 'up.git' || p === 'fixtures/up.git';
  assert.equal(gitDestinationIsLocal(['push', 'up.git', 'main'], git, exists), true);
  assert.equal(gitDestinationIsLocal(['fetch', 'fixtures/up.git'], git, exists), true);
  assert.equal(gitDestinationIsLocal(['fetch', 'nosuch'], git, exists), false);
  assert.equal(gitDestinationIsLocal(['fetch', 'host:path'], git, () => true), false);
  assert.equal(gitDestinationIsLocal(['fetch', 'team/up'], git), true);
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
    // Review round 6: the direct local push runs with lazy (promisor) fetching disabled, so a
    // partial clone's missing objects can never trigger an unbrokered network fetch.
    const hooks = join(root, 'hooks'); mkdirSync(hooks);
    writeFileSync(join(hooks, 'pre-push'), `#!/bin/sh\nprintf '%s' "$GIT_NO_LAZY_FETCH" > '${join(root, 'lazy.txt')}'\n`, { mode: 0o755 });
    ok(await sb(tmp, '-c', `core.hooksPath=${hooks}`, 'push', '-q', 'origin', 'main:lazy'));
    assert.equal(readFileSync(join(root, 'lazy.txt'), 'utf8'), '1');
    assert.equal(calls.length, 0, 'local operations never reach the broker');
    ok(await sb(tmp, 'remote', 'add', 'gh', 'https://github.com/acme/app.git'));
    const bad = await sb(tmp, 'fetch', 'gh');
    assert.notEqual(bad.status, 0);
    assert.match(bad.stderr, /outside the job workspace/);
    assert.equal(calls.length, 0);
    // Review round 8: `-C alias/..` follows the symlink like git's chdir. `alias` -> real/sub, so
    // git runs in `real` (https origin), not lexically in `start` (local origin): stay brokered.
    const start = join(root, 'start'); const real = join(root, 'real');
    ok(await sb(root, 'init', '-q', start)); ok(await sb(start, 'remote', 'add', 'origin', join(root, 'up.git')));
    ok(await sb(root, 'init', '-q', real)); ok(await sb(real, 'remote', 'add', 'origin', 'https://github.com/acme/app.git'));
    mkdirSync(join(real, 'sub')); symlinkSync(join(real, 'sub'), join(start, 'alias'));
    const sym = await sb(start, '-C', 'alias/..', 'fetch', 'origin');
    assert.notEqual(sym.status, 0);
    assert.match(sym.stderr, /outside the job workspace/);
    ok(await sb(real, '-C', '../start', 'fetch', '-q', 'origin'));
    // Review round 12: a relative path operand `lnk/../up.git` follows the symlink (lnk -> real/sub,
    // so it names real/up.git, a valid local repo): run locally, never brokered and refused.
    ok(await sb(root, 'init', '-q', '--bare', join(real, 'up.git')));
    symlinkSync(join(real, 'sub'), join(tmp, 'lnk'));
    ok(await sb(tmp, 'push', '-q', 'lnk/../up.git', 'main:viasym'));
    ok(await sb(tmp, 'fetch', '-q', 'lnk/../up.git', 'viasym'));
    assert.equal(calls.length, 0, 'symlinked local path never reaches the broker');
    // A path that exists only LEXICALLY (tmp/lex.git; real/lex.git does not) is not local: brokered and refused.
    ok(await sb(root, 'init', '-q', '--bare', join(tmp, 'lex.git')));
    const esc = await sb(tmp, 'fetch', 'lnk/../lex.git');
    assert.notEqual(esc.status, 0);
    assert.match(esc.stderr, /outside the job workspace/);
  } finally { await broker.close(); rmSync(root, { recursive: true, force: true }); }
});

test('gitDestinationIsLocal: review round 2 — option values, remote groups, fetch.all, pin precedence', () => {
  const cfg = { 'remote.loc.url': '/srv/r.git', 'remote.origin.url': 'https://github.com/a/b.git', 'remotes.grp': 'loc origin', 'remote.grp.url': '/srv/g.git' };
  const git = (a) => {
    if (a[0] === 'config' && a[1] === '--get-regexp') return null;
    if (a[0] === 'config') return cfg[a[2]] ?? null;
    if (a[0] === 'symbolic-ref') return 'refs/heads/main\n';
    if (a[0] === 'remote') return cfg[`remote.${a.at(-1)}.url`];
    if (a[0] === 'ls-remote') return a.at(-1);
    return null;
  };
  // option values must not be taken as the destination
  for (const argv of [['fetch', '--server-opt', 'loc', 'origin'], ['fetch', '-qo', 'loc', 'origin'], ['fetch', '-o', 'loc', 'origin'], ['push', '--push-opt', 'loc', 'origin'], ['fetch', '-qj', '2', 'origin']])
    assert.equal(gitDestinationIsLocal(argv, git), false, argv.join(' '));
  assert.equal(gitDestinationIsLocal(['fetch', '-qo', 'x', 'loc'], git), true);
  assert.equal(gitDestinationIsLocal(['fetch', '-ox', 'loc'], git), true);
  // a remote group fetches several remotes
  assert.equal(gitDestinationIsLocal(['fetch', 'grp'], git), false);
  // pins: fetch.all disabled, and placed after the caller's global options so they win
  assert.ok(GIT_LOCAL_PASSTHROUGH_CONFIG.includes('fetch.all=false'));
  assert.deepEqual(withLocalPassthroughPins(['-c', 'fetch.recurseSubmodules=true', '-C', 'd', 'fetch', 'loc']),
    ['-c', 'fetch.recurseSubmodules=true', '-C', 'd', ...GIT_LOCAL_PASSTHROUGH_CONFIG, 'fetch', '--recurse-submodules=no', 'loc']);
  assert.deepEqual(withLocalPassthroughPins(['push', 'loc']), [...GIT_LOCAL_PASSTHROUGH_CONFIG, 'push', '--recurse-submodules=no', 'loc']);
  assert.deepEqual(withLocalPassthroughPins(['status']), [...GIT_LOCAL_PASSTHROUGH_CONFIG, 'status']);
});

test('gitDestinationIsLocal: review rounds 5-6 — fetch -u stays brokered, bundle URIs stay brokered, --porcelain is a flag', () => {
  const cfg = { 'remote.origin.url': 'https://github.com/a/b.git', 'remote.loc.url': '/srv/r.git' };
  let bundle = null;
  const git = (a) => {
    if (a[0] === 'config' && a[1] === '--get-regexp') return null;
    if (a[0] === 'config') return (a[2] === 'fetch.bundleURI' ? bundle : cfg[a[2]]) ?? null;
    if (a[0] === 'symbolic-ref') return 'refs/heads/main\n';
    if (a[0] === 'remote') return cfg[`remote.${a.at(-1)}.url`];
    if (a[0] === 'ls-remote') return a.at(-1);
    return null;
  };
  assert.equal(gitDestinationIsLocal(['fetch', '-u', '/usr/bin/git-upload-pack', 'origin'], git), false);
  assert.equal(gitDestinationIsLocal(['fetch', '-qu', '/usr/bin/git-upload-pack', 'origin'], git), false);
  assert.equal(gitDestinationIsLocal(['push', '-u', 'loc', 'main'], git), true);
  // Round 6: fetch's `-u` is the --update-head-ok flag, so `fetch -u net` names `net` as the
  // destination; it must never be skipped into a local default — any fetch `-u` stays brokered.
  const local = (a) => (a[0] === 'config' && a[2] === 'remote.origin.url' ? '/srv/r.git' : a[0] === 'remote' && a.at(-1) === 'origin' ? '/srv/r.git' : git(a));
  cfg['remote.net.url'] = 'https://github.com/a/b.git';
  assert.equal(gitDestinationIsLocal(['fetch', '-u', 'net'], local), false);
  assert.equal(gitDestinationIsLocal(['fetch', '-qu', 'net'], local), false);
  assert.equal(gitDestinationIsLocal(['fetch', '-u', 'loc'], local), false);
  assert.equal(gitDestinationIsLocal(['fetch', 'loc'], local), true);
  assert.equal(gitDestinationIsLocal(['fetch', 'loc'], git), true);
  bundle = 'https://example.com/b.bundle';
  assert.equal(gitDestinationIsLocal(['fetch', 'loc'], git), false);
  assert.equal(gitDestinationIsLocal(['push', '--porcelain', '/tmp/up.git', 'HEAD'], git), true);
  assert.equal(gitDestinationIsLocal(['push', '--porcel', '/tmp/up.git', 'HEAD'], git), false);
});

test('gitDestinationIsLocal: review round 9 — three-character abbreviations and pushurl-only remotes stay brokered', () => {
  const cfg = { 'remote.loc.url': '/srv/r.git', 'remote.net.url': 'https://github.com/a/b.git', 'remote.../up.git.pushurl': 'https://github.com/a/b.git' };
  const git = (a) => {
    if (a[0] === 'config' && a[1] === '--get-regexp') return null;
    if (a[0] === 'config') return cfg[a[2]] ?? null;
    if (a[0] === 'symbolic-ref') return 'refs/heads/main\n';
    if (a[0] === 'remote') return a.includes('--push') ? (cfg[`remote.${a.at(-1)}.pushurl`] ?? cfg[`remote.${a.at(-1)}.url`]) : (cfg[`remote.${a.at(-1)}.url`] ?? a.at(-1));
    if (a[0] === 'ls-remote') return a.at(-1);
    return null;
  };
  for (const argv of [['fetch', '--m', 'loc', 'net'], ['fetch', 'loc', '--a'], ['fetch', 'loc', '--s'], ['push', '--r=net', 'loc']])
    assert.equal(gitDestinationIsLocal(argv, git), false, argv.join(' '));
  assert.equal(gitDestinationIsLocal(['push', '../up.git', 'HEAD'], git), false);
  assert.equal(gitDestinationIsLocal(['push', 'loc', 'HEAD'], git), true);
});

test('e2e: a path-shaped remote with only an https pushurl is not local (real git)', { skip: process.platform === 'win32' }, () => {
  const d = mkdtempSync(join(tmpdir(), 'nano-pushurl-'));
  try {
    execFileSync('git', ['init', '-q', d]);
    execFileSync('git', ['-C', d, 'config', 'remote.../up.git.pushurl', 'https://github.com/a/b.git']);
    const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
    assert.equal(gitDestinationIsLocal(['push', '../up.git', 'HEAD'], git), false);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('e2e: a trailing EMPTY pushurl/url value does not hide a network url (real git)', { skip: process.platform === 'win32' }, () => {
  for (const key of ['pushurl', 'url']) {
    const d = mkdtempSync(join(tmpdir(), 'nano-pushurl-'));
    try {
      execFileSync('git', ['init', '-q', d]);
      execFileSync('git', ['-C', d, 'config', '--add', `remote.../up.git.${key}`, 'https://github.com/a/b.git']);
      execFileSync('git', ['-C', d, 'config', '--add', `remote.../up.git.${key}`, '']);
      const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
      assert.equal(gitDestinationIsLocal(['push', '../up.git', 'HEAD'], git), false, key);
      // fetch of a pushurl-only remote really reads the local path, so only the url variant must stay brokered.
      if (key === 'url') assert.equal(gitDestinationIsLocal(['fetch', '../up.git'], git), false, key);
    } finally { rmSync(d, { recursive: true, force: true }); }
  }
});

test('e2e: a push uses the local pushurl, not an unused network fetch url (real git)', { skip: process.platform === 'win32' }, () => {
  const d = mkdtempSync(join(tmpdir(), 'nano-pushurl-'));
  try {
    execFileSync('git', ['init', '-q', d]);
    execFileSync('git', ['-C', d, 'config', 'remote.origin.url', 'https://github.com/a/b.git']);
    execFileSync('git', ['-C', d, 'config', 'remote.origin.pushurl', '/tmp/up.git']);
    const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
    assert.equal(gitDestinationIsLocal(['push', 'origin', 'HEAD'], git), true);
    assert.equal(gitDestinationIsLocal(['fetch', 'origin'], git), false);
    // A network pushurl beside a local one, or an only-empty pushurl over a network url, stays brokered.
    execFileSync('git', ['-C', d, 'config', '--add', 'remote.origin.pushurl', 'https://github.com/a/b.git']);
    assert.equal(gitDestinationIsLocal(['push', 'origin', 'HEAD'], git), false);
    execFileSync('git', ['-C', d, 'config', '--unset-all', 'remote.origin.pushurl']);
    execFileSync('git', ['-C', d, 'config', '--add', 'remote.origin.pushurl', '']);
    assert.equal(gitDestinationIsLocal(['push', 'origin', 'HEAD'], git), false);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('gitLocalPathExists: symlinks are followed before .. (filesystem, not lexical, semantics)', { skip: process.platform === 'win32' }, () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'nano-617p-')));
  try {
    mkdirSync(join(root, 'real', 'sub'), { recursive: true }); mkdirSync(join(root, 'real', 'r.git'));
    mkdirSync(join(root, 'cwd')); mkdirSync(join(root, 'cwd', 'lex.git'));
    symlinkSync(join(root, 'real', 'sub'), join(root, 'cwd', 'lnk'));
    const cwd = join(root, 'cwd');
    assert.equal(gitLocalPathExists(cwd, 'lnk/../r.git'), true, 'real/r.git via the symlink');
    assert.equal(gitLocalPathExists(cwd, 'lnk/../lex.git'), false, 'lexical cwd/lex.git is not what git opens');
    assert.equal(gitLocalPathExists(cwd, 'nosuch'), false);
    assert.equal(gitLocalPathExists(cwd, join(root, 'real', 'r.git')), true);
    assert.equal(gitLocalPathExists(cwd, ''), false);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('gitDestinationIsLocal: review round 10 — legacy named remotes stay brokered (real git)', { skip: process.platform === 'win32' }, () => {
  for (const dir of ['remotes', 'branches']) {
    const d = realpathSync(mkdtempSync(join(tmpdir(), 'nano-legacy-')));
    try {
      execFileSync('git', ['init', '-q', d]);
      mkdirSync(join(d, 'loc')); mkdirSync(join(d, '.git', dir), { recursive: true });
      writeFileSync(join(d, '.git', dir, 'loc'), dir === 'remotes' ? 'URL: ./loc\nURL: https://github.com/a/b.git\n' : './loc\n');
      const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', cwd: d, stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
      const exists = (p) => gitLocalPathExists(d, p);
      assert.equal(gitDestinationIsLocal(['push', 'loc', 'HEAD'], git, exists), false, dir);
      assert.equal(gitDestinationIsLocal(['fetch', 'loc'], git, exists), false, dir);
    } finally { rmSync(d, { recursive: true, force: true }); }
  }
});

test('gitDestinationIsLocal: review round 10 — a network URL rewritten to a local path by insteadOf is local (real git)', { skip: process.platform === 'win32' }, () => {
  const d = realpathSync(mkdtempSync(join(tmpdir(), 'nano-rewrite-')));
  try {
    execFileSync('git', ['init', '-q', d]);
    execFileSync('git', ['-C', d, 'config', `url.file://${d}/up.git.insteadOf`, 'https://example.com/up.git']);
    const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
    const exists = (p) => gitLocalPathExists(d, p);
    assert.equal(gitDestinationIsLocal(['fetch', 'https://example.com/up.git'], git, exists), true);
    assert.equal(gitDestinationIsLocal(['push', 'https://example.com/up.git', 'HEAD'], git, exists), true);
    assert.equal(gitDestinationIsLocal(['fetch', 'https://example.com/other.git'], git, exists), false);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('gitDestinationIsLocal: review round 11 — a named remote whose url/pushurl insteadOf rewrites to local is local (real git)', { skip: process.platform === 'win32' }, () => {
  const d = realpathSync(mkdtempSync(join(tmpdir(), 'nano-rewrite-named-')));
  try {
    execFileSync('git', ['init', '-q', d]);
    execFileSync('git', ['-C', d, 'config', `url.file://${d}/up.git.insteadOf`, 'https://example.com/up.git']);
    execFileSync('git', ['-C', d, 'config', 'remote.origin.url', 'https://example.com/up.git']);
    const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
    const exists = (p) => gitLocalPathExists(d, p);
    assert.equal(gitDestinationIsLocal(['fetch', 'origin'], git, exists), true);
    assert.equal(gitDestinationIsLocal(['push', 'origin', 'HEAD'], git, exists), true);
    // A pushurl rewritten to local is local too.
    execFileSync('git', ['-C', d, 'config', 'remote.origin.pushurl', 'https://example.com/up.git']);
    assert.equal(gitDestinationIsLocal(['push', 'origin', 'HEAD'], git, exists), true);
    // A second, un-rewritten network entry stays brokered — even behind a trailing empty reset.
    execFileSync('git', ['-C', d, 'config', '--add', 'remote.origin.pushurl', 'https://github.com/a/b.git']);
    execFileSync('git', ['-C', d, 'config', '--add', 'remote.origin.pushurl', '']);
    assert.equal(gitDestinationIsLocal(['push', 'origin', 'HEAD'], git, exists), false);
    execFileSync('git', ['-C', d, 'config', '--add', 'remote.origin.url', 'https://github.com/a/b.git']);
    execFileSync('git', ['-C', d, 'config', '--add', 'remote.origin.url', '']);
    assert.equal(gitDestinationIsLocal(['fetch', 'origin'], git, exists), false);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('gitDestinationIsLocal: review round 7 — a tag named like the branch does not hide branch.<b>.remote', () => {
  const cfg = { 'remote.origin.url': '/srv/r.git', 'remote.net.url': 'https://github.com/a/b.git', 'branch.main.remote': 'net', 'branch.main.pushRemote': 'net' };
  const git = (a) => {
    if (a[0] === 'config' && a[1] === '--get-regexp') return null;
    if (a[0] === 'config') return cfg[a[2]] ?? null;
    // `--short` would answer `heads/main` here; the full ref must be read and stripped.
    if (a[0] === 'symbolic-ref') return a.includes('--short') ? 'heads/main\n' : 'refs/heads/main\n';
    if (a[0] === 'remote' && a.length === 1) return 'origin\nnet\n';
    if (a[0] === 'remote') return cfg[`remote.${a.at(-1)}.url`];
    if (a[0] === 'ls-remote') return a.at(-1);
    return null;
  };
  assert.equal(gitDestinationIsLocal(['fetch'], git), false);
  assert.equal(gitDestinationIsLocal(['push'], git), false);
  // Detached HEAD (symbolic-ref fails): default origin.
  const detached = (a) => (a[0] === 'symbolic-ref' ? null : git(a));
  assert.equal(gitDestinationIsLocal(['fetch'], detached), true);
});

test('gitDestinationIsLocal: review round 12 — a bare fetch/push honours git\'s sole-remote fallback (real git)', { skip: process.platform === 'win32' }, () => {
  const d = mkdtempSync(join(tmpdir(), 'nano-sole-'));
  try {
    execFileSync('git', ['init', '-q', '-b', 'main', d]);
    mkdirSync(join(d, 'origin'));
    const git = (a) => { try { return execFileSync('git', ['-C', d, ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; } };
    const exists = (p) => existsSync(join(d, p));
    // A sole HTTPS remote: git uses it, not the local directory named `origin`.
    execFileSync('git', ['-C', d, 'remote', 'add', 'net', 'https://github.com/a/b.git']);
    assert.equal(gitDestinationIsLocal(['fetch'], git, exists), false);
    assert.equal(gitDestinationIsLocal(['push'], git, exists), false);
    // A sole LOCAL remote is passed through.
    execFileSync('git', ['-C', d, 'remote', 'set-url', 'net', '/srv/up.git']);
    assert.equal(gitDestinationIsLocal(['fetch'], git, exists), true);
    // Remote enumeration failing fails closed.
    const broken = (a) => (a[0] === 'remote' && a.length === 1 ? null : git(a));
    assert.equal(gitDestinationIsLocal(['fetch'], broken, exists), false);
  } finally { rmSync(d, { recursive: true, force: true }); }
});
