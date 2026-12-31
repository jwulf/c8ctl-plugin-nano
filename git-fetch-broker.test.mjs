// Issue #505: brokered `git fetch` — policy table and an end-to-end run where a credential-less
// sandboxed partial clone fetches origin, then rebases and diffs against origin/<base> with no
// lazy blob download and no credential prompt.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, writeFileSync, rmSync, realpathSync } from 'node:fs';
import { join, delimiter } from 'node:path';
import { spawn, spawnSync, execFileSync } from 'node:child_process';
import {
  evaluateFetchPolicy, canonicalFetchOption, buildGhScope, startGhBroker, installGitShim, brokerPushEnv,
  GH_BROKER_SOCKET_ENV, GIT_FETCH_REQUEST, GIT_PUSH_SAFE_CONFIG, GH_BROKER_AGENT_NOTE,
} from './gh-broker.mjs';
import { brokeredFetchAndHydrate } from './lib/partial-clone.mjs';

const scope = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] });
const ctx = { cwd: '/ws', remoteRepos: { origin: 'acme/app', fork: 'me/app', gl: null } };
const pol = (argv, c = ctx) => evaluateFetchPolicy(argv, scope, c);

test('fetch policy: pass-through for a configured github.com remote', () => {
  for (const [argv, args, remote] of [
    [['fetch'], [], 'origin'],
    [['fetch', 'origin'], ['origin'], 'origin'],
    [['fetch', '--prune', 'origin', 'main'], ['--prune', 'origin', 'main'], 'origin'],
    [['fetch', 'origin', '+refs/heads/main:refs/remotes/origin/main'], ['origin', '+refs/heads/main:refs/remotes/origin/main'], 'origin'],
    [['fetch', '--depth', '5', 'fork'], ['--depth', '5', 'fork'], 'fork'],
    [['fetch', '-q', '--no-tags', '--recurse-submodules=no'], ['-q', '--no-tags', '--recurse-submodules=no'], 'origin'],
    [['-c', 'color.ui=never', 'fetch', 'origin'], ['origin'], 'origin'],
    [['fetch', '-q', '--end-of-options', 'fork', 'main'], ['-q', '--', 'fork', 'main'], 'fork'], // #630: forwarded as `--`
    [['fetch', '-o', '--end-of-options', 'fork'], ['-o', '--end-of-options', 'fork'], 'fork'], // here it is a value
  ]) {
    const d = pol(argv);
    assert.equal(d.allow, true, `${argv.join(' ')}: ${d.reason}`);
    assert.equal(d.kind, GIT_FETCH_REQUEST);
    assert.deepEqual(d.fetchArgs, args);
    assert.equal(d.remote, remote);
    assert.equal(d.trackingRemote, remote);
  }
  assert.equal(pol(['fetch', 'origin']).repo, 'acme/app');
});

test('fetch policy: the deny-list', () => {
  for (const [argv, re] of [
    [['fetch', '--upload-pack=touch /tmp/x', 'origin'], /runs a program/],
    [['fetch', '--upload', 'x', 'origin'], /runs a program/],
    [['fetch', '-u', 'x', 'origin'], /runs a program/],
    [['fetch', '-qu', 'x', 'origin'], /runs a program/],
    [['fetch', '--all'], /--all/],
    [['fetch', '--server-opt', 'origin', 'fork'], /abbreviated/],
    [['fetch', '--dep', '1', 'origin'], /abbreviated/],
    [['fetch', '--made-up', 'origin'], /abbreviated/],
    [['fetch', '--multiple', 'origin', 'fork'], /--multiple/],
    [['fetch', '-m', 'origin', 'fork'], /--multiple/],
    [['fetch', '-qm', 'origin', 'fork'], /--multiple/],
    [['fetch', '-Z', 'origin'], /unknown short option/],
    [['fetch', '--stdin', 'origin'], /--stdin/],
    [['fetch', '--recurse-submodules', 'origin'], /submodules/],
    [['fetch', '--recurse-submodules=yes', 'origin'], /submodules/],
    [['fetch', 'https://github.com/evil/app.git'], /is a URL/],
    [['fetch', '/tmp/other'], /is a URL/],
    [['fetch', 'nope'], /no remote named 'nope'/],
    [['fetch', 'gl'], /single github\.com repository/],
    [['-c', 'core.sshCommand=x', 'fetch'], /not allowed/],
    [['-c', 'fetch.prune=true', 'fetch'], /not forwarded/],
    [['--git-dir=/x', 'fetch'], /global option/],
    [['push'], /only `git fetch`/],
    [['fetch', 'origin', ...Array(65).fill('main')], /too many refspecs/],
  ]) {
    const d = pol(argv);
    assert.equal(d.allow, false, argv.join(' '));
    assert.match(d.reason, re, argv.join(' '));
  }
  assert.match(pol(['fetch'], { remoteRepos: ctx.remoteRepos }).reason, /outside the job workspace/);
  assert.equal(canonicalFetchOption('--upl'), '--upload-pack');
  assert.equal(canonicalFetchOption('--unshallow'), '--unshallow');
  // The brokered fetch never recurses into submodules or starts gc/maintenance.
  const env = brokerPushEnv({});
  const pins = Object.fromEntries(GIT_PUSH_SAFE_CONFIG.map(([k, v]) => [k, v]));
  assert.equal(pins['fetch.recurseSubmodules'], 'false');
  assert.equal(pins['gc.auto'], '0');
  assert.equal(env.GIT_NO_LAZY_FETCH, '1');
  assert.match(GH_BROKER_AGENT_NOTE, /git fetch/);
});

const git = (cwd, ...args) => execFileSync('git', args, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@t', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@t' } }).trim();
const commit = (cwd, file, body, msg) => { writeFileSync(join(cwd, file), body); git(cwd, 'add', '.'); git(cwd, 'commit', '-q', '-m', msg); };
function run(cmd, args, { cwd, env }) {
  return new Promise((res) => {
    const c = spawn(cmd, args, { cwd, env });
    let out = ''; let err = '';
    c.stdout.on('data', (d) => { out += d; });
    c.stderr.on('data', (d) => { err += d; });
    c.on('close', (code) => res({ code, out, err }));
  });
}

function fixture() {
  const root = realpathSync(mkdtempSync(join('/tmp', 'ngf-')));
  const seed = join(root, 'seed');
  git(root, 'init', '-q', '-b', 'main', seed);
  commit(seed, 'shared.txt', 'line1\nline2\nline3\n', 'c1');
  commit(seed, 'big.txt', 'x'.repeat(4000), 'c2');
  const bare = join(root, 'remote.git');
  git(root, 'clone', '-q', '--bare', seed, bare);
  git(bare, 'config', 'uploadpack.allowFilter', 'true');
  git(bare, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
  // The HOST clones (as provisioning does): a blob:none single-branch clone of main, origin = github.
  const ws = join(root, 'ws');
  git(root, 'clone', '-q', '--no-tags', '--filter=blob:none', '--single-branch', '--branch', 'main', `file://${bare}`, ws);
  git(ws, 'remote', 'set-url', 'origin', 'https://github.com/acme/app.git');
  git(ws, 'checkout', '-q', '-b', 'feat/x');
  commit(ws, 'feat.txt', 'feature\n', 'feat work');
  // Upstream main advances after the clone.
  commit(seed, 'shared.txt', 'line1 changed\nline2\nline3\n', 'main advances');
  commit(seed, 'new.txt', 'y'.repeat(3000), 'main adds a file');
  git(bare, 'fetch', '-q', seed, '+main:main');
  const hostGlobal = join(root, 'host.gitconfig');
  writeFileSync(hostGlobal, `[url "file://${bare}"]\n\tinsteadOf = https://github.com/acme/app.git\n`);
  return { root, bare, ws, hostGlobal, bin: join(root, 'bin'), sock: join(root, 's.sock') };
}

// No credentials and no route to the remote: every lazy fetch or prompt in the sandbox fails.
const sandboxEnv = (f) => ({
  PATH: [f.bin, process.env.PATH].join(delimiter), HOME: f.root, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0', [GH_BROKER_SOCKET_ENV]: f.sock,
  GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'url.https://127.0.0.1:9/nonexistent-505/.insteadOf', GIT_CONFIG_VALUE_0: 'https://github.com/',
  GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@t', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@t',
});

test('e2e: a credential-less sandboxed partial clone runs git fetch origin, rebase and diff against origin/<base>', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  const logs = [];
  const logger = { info: (m) => logs.push(m), warn: (m) => logs.push(m) };
  const hostEnv = { ...process.env, GIT_CONFIG_GLOBAL: f.hostGlobal, GIT_CONFIG_NOSYSTEM: '1' };
  const calls = [];
  const broker = await startGhBroker({
    socketPath: f.sock, scope: { ...scope }, roots: [f.ws], pushRoots: [f.ws], logger,
    gitFetch: (req) => {
      calls.push(req);
      return brokeredFetchAndHydrate({
        fetchArgs: req.fetchArgs, base: 'main', logger,
        local: (args) => spawnSync('git', args, { cwd: f.ws, env: { ...brokerPushEnv(hostEnv), GIT_NO_LAZY_FETCH: '1' }, encoding: 'utf8' }),
        fetch: (args) => brokeredAgentPush({ verb: 'fetch', pushArgs: args, signal: req.signal, trackingRemote: req.trackingRemote, rawUrls: req.rawUrls, workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: hostEnv, token: null, credentialSource: null, logger }),
      });
    },
  });
  try {
    const realGit = installGitShim(f.bin, { socketPath: f.sock });
    const sb = (...args) => run('git', args, { cwd: f.ws, env: sandboxEnv(f) });
    // Without the broker the sandbox can neither fetch nor lazy-load a blob.
    const direct = await run(realGit, ['fetch', 'origin'], { cwd: f.ws, env: sandboxEnv(f) });
    assert.notEqual(direct.code, 0, 'the sandbox has no route to the remote of its own');
    const fetch = await sb('fetch', 'origin');
    assert.equal(fetch.code, 0, `${fetch.err}\n${logs.join('\n')}`);
    assert.equal(calls.length, 1);
    assert.deepEqual(calls[0].fetchArgs, ['origin']);
    assert.equal(git(f.ws, 'rev-parse', 'refs/remotes/origin/main'), git(f.bare, 'rev-parse', 'main'));
    assert.ok(logs.some((l) => /hydrated partial clone/.test(l)), logs.join('\n'));
    const diff = await sb('diff', '--stat', 'origin/main...HEAD');
    assert.equal(diff.code, 0, diff.err);
    assert.match(diff.out, /feat\.txt/);
    const both = await sb('diff', 'HEAD', 'origin/main');
    assert.equal(both.code, 0, both.err);
    assert.match(both.out, /line1 changed/);
    const rebase = await sb('rebase', 'origin/main');
    assert.equal(rebase.code, 0, rebase.err);
    assert.equal(git(f.ws, 'show', 'HEAD:new.txt'), 'y'.repeat(3000));
    // The deny-list is enforced through the shim too.
    const bad = await sb('fetch', '--upload-pack=touch /tmp/pwn-505', 'origin');
    assert.notEqual(bad.code, 0);
    assert.match(bad.err, /refused — --upload-pack runs a program/);
    assert.equal(calls.length, 1);
  } finally { await broker.close(); rmSync(f.root, { recursive: true, force: true }); }
});

test('the shim client tells fetch from push behind every wrapper version, whatever the job environment exports (#630, #838)', { skip: process.platform === 'win32' }, async () => {
  // A worker that drains during an update writes its own, older wrapper next to the client it copies from the new install.
  const f = fixture();
  const broker = await startGhBroker({ socketPath: f.sock, scope, roots: [f.ws], pushRoots: [f.ws], logger: { info() {}, warn() {} } });
  try {
    installGitShim(f.bin, { socketPath: f.sock });
    const wrapper = join(f.bin, 'git'); const text = readFileSync(wrapper, 'utf8');
    assert.doesNotMatch(text, /NANO_GIT_SUBCOMMAND/);
    // The wrapper before #630 passed no subcommand and did not know these two options.
    const older = text.replace('|--attr-source|--shallow-file)', ')');
    // The wrapper of #630 passed the subcommand in a variable.
    const withVariable = text.replace(' exec ', ' NANO_GIT_SUBCOMMAND="$sub" exec ');
    assert.notEqual(older, text);
    assert.notEqual(withVariable, text);
    const both = [['fetch', 'fetch', 'origin'], ['fetch', '-c', 'color.ui=never', 'fetch', 'origin', 'push'], ['push', 'push', 'origin', 'feat/x'], ['push', '-c', 'color.ui=never', 'push', 'origin', 'fetch']];
    const newer = [...both, ['fetch', '--shallow-file', 'push', 'fetch', 'origin'], ['push', '--attr-source', 'fetch', 'push', 'origin']];
    for (const [name, body, cases] of [['current', text, newer], ['older', older, both], ['with variable', withVariable, newer]]) {
      writeFileSync(wrapper, body);
      for (const inherited of [undefined, 'push', 'fetch']) {
        const env = { ...sandboxEnv(f), ...(inherited && { NANO_GIT_SUBCOMMAND: inherited }) };
        for (const [kind, ...args] of cases) {
          const r = await run('git', args, { cwd: f.ws, env });
          assert.notEqual(r.code, 0);
          assert.match(r.err, new RegExp(`git ${kind} is not brokered`), `${name} wrapper, inherited ${inherited}: ${args.join(' ')}`); // no transport here: the refusal names the request kind
        }
      }
    }
  } finally { await broker.close(); rmSync(f.root, { recursive: true, force: true }); }
});

test('#505 review: a bare git fetch validates the branch remote, not always origin', async () => {
  const { evaluateFetchPolicy, gitFetchRemoteOf } = await import('./gh-broker.mjs');
  const d = evaluateFetchPolicy(['fetch'], { primary: 'acme/app' }, { cwd: '/w', remoteRepos: { origin: 'acme/app', fork: 'me/app' }, fetchRemote: 'fork' });
  assert.equal(d.allow, true, d.reason);
  assert.equal(d.remote, 'fork');
  assert.equal(d.repo, 'me/app');
  assert.equal(await gitFetchRemoteOf('/w', 'feat', async (_c, a) => (a[2] === 'branch.feat.remote' ? 'fork\n' : '')), 'fork');
  assert.equal(await gitFetchRemoteOf('/w', 'feat', async (_c, a) => (a[0] === 'remote' ? 'origin\nfork\n' : '.\n')), 'origin');
  // No branch config: git falls back to the SOLE remote, else origin (issue #456).
  assert.equal(await gitFetchRemoteOf('/w', null, async (_c, a) => (a[0] === 'remote' ? 'origin\nfork\n' : assert.fail('no branch lookup'))), 'origin');
  assert.equal(await gitFetchRemoteOf('/w', null, async (_c, a) => (a[0] === 'remote' ? 'upstream\n' : assert.fail('no branch lookup'))), 'upstream');
});

test('#505 review r4: host fetch refuses remote groups and fsck skip lists, pins fetch.all=false', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const root = mkdtempSync(join(process.env.TMPDIR || '/tmp', 'r4-'));
  try {
    const bare = join(root, 'b.git'); const ws = join(root, 'ws');
    execFileSync('git', ['init', '-q', '--bare', bare]);
    execFileSync('git', ['init', '-q', ws]);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', `file://${bare}`]);
    const calls = [];
    const go = (trackingRemote = 'origin') => brokeredAgentPush({ verb: 'fetch', pushArgs: [trackingRemote], trackingRemote, workspaceDir: ws, _remoteUrl: `file://${bare}`, _hostCa: {}, gitEnv: process.env, token: null, credentialSource: null,
      _runner: async (args, o) => { calls.push(o.env); return { status: 0, stdout: '', stderr: '' }; } });
    const ok = await go();
    assert.equal(ok.status, 0, ok.stderr);
    const env = calls[0]; const keys = Object.keys(env).filter((k) => /^GIT_CONFIG_KEY_/.test(k));
    assert.ok(keys.some((k) => env[k] === 'fetch.all' && env[k.replace('KEY', 'VALUE')] === 'false'));
    execFileSync('git', ['-C', ws, 'config', 'remotes.origin', 'origin other']);
    assert.match((await go()).stderr, /remote group/);
    execFileSync('git', ['-C', ws, 'config', '--unset', 'remotes.origin']);
    for (const k of ['fetch.fsck.skipList', 'transfer.fsck.skipList', 'fsck.skipList']) {
      execFileSync('git', ['-C', ws, 'config', k, join(root, 'secret')]);
      assert.match((await go()).stderr, /fsck skip list/, k);
      execFileSync('git', ['-C', ws, 'config', '--unset', k]);
    }
    assert.equal(calls.length, 1);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#505 review r5: host fetch never writes through a FETCH_HEAD symlink and refuses fetch.bundleURI', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const { symlinkSync, writeFileSync, readFileSync, lstatSync } = await import('node:fs');
  const root = mkdtempSync(join(process.env.TMPDIR || '/tmp', 'r5-'));
  try {
    const bare = join(root, 'b.git'); const ws = join(root, 'ws'); const victim = join(root, 'victim');
    execFileSync('git', ['init', '-q', '--bare', bare]);
    execFileSync('git', ['init', '-q', ws]);
    execFileSync('git', ['-C', ws, '-c', 'user.name=a', '-c', 'user.email=a@b', 'commit', '-q', '--allow-empty', '-m', 'x']);
    execFileSync('git', ['-C', ws, 'push', '-q', bare, 'HEAD:refs/heads/main']);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', `file://${bare}`]);
    writeFileSync(victim, 'worker secret\n');
    symlinkSync(victim, join(ws, '.git', 'FETCH_HEAD'));
    const go = () => brokeredAgentPush({ verb: 'fetch', pushArgs: ['origin', 'main'], trackingRemote: 'origin', workspaceDir: ws, _remoteUrl: `file://${bare}`, _hostCa: {}, gitEnv: process.env, token: null, credentialSource: null });
    const r = await go();
    assert.equal(r.status, 0, r.stderr);
    assert.equal(readFileSync(victim, 'utf8'), 'worker secret\n');
    assert.ok(!lstatSync(join(ws, '.git', 'FETCH_HEAD')).isSymbolicLink());
    assert.match(readFileSync(join(ws, '.git', 'FETCH_HEAD'), 'utf8'), /^[0-9a-f]{40}\t/);
    assert.equal(execFileSync('git', ['-C', ws, 'rev-parse', 'origin/main'], { encoding: 'utf8' }).trim(), execFileSync('git', ['-C', bare, 'rev-parse', 'main'], { encoding: 'utf8' }).trim());
    execFileSync('git', ['-C', ws, 'config', 'fetch.bundleURI', `file://${victim}`]);
    assert.match((await go()).stderr, /fetch\.bundleURI/);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#505 review r8: a repository config include (conditional or not) is refused before the isolated fetch', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const { writeFileSync } = await import('node:fs');
  const root = mkdtempSync(join(process.env.TMPDIR || '/tmp', 'r8-'));
  try {
    const bare = join(root, 'b.git'); const ws = join(root, 'ws'); const inc = join(root, 'inc.cfg');
    execFileSync('git', ['init', '-q', '--bare', bare]);
    execFileSync('git', ['init', '-q', ws]);
    execFileSync('git', ['-C', ws, '-c', 'user.name=a', '-c', 'user.email=a@b', 'commit', '-q', '--allow-empty', '-m', 'x']);
    execFileSync('git', ['-C', ws, 'push', '-q', bare, 'HEAD:refs/heads/main']);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', `file://${bare}`]);
    writeFileSync(inc, `[fetch]\n\tbundleURI = file://${join(root, 'victim')}\n`);
    const go = () => brokeredAgentPush({ verb: 'fetch', pushArgs: ['origin', 'main'], trackingRemote: 'origin', workspaceDir: ws, _remoteUrl: `file://${bare}`, _hostCa: {}, gitEnv: process.env, token: null, credentialSource: null });
    for (const key of ['includeIf.gitdir:**/nano-fetchdir-*/.path', 'include.path']) {
      execFileSync('git', ['-C', ws, 'config', key, inc]);
      const r = await go();
      assert.notEqual(r.status, 0);
      assert.match(r.stderr, /includes/);
      execFileSync('git', ['-C', ws, 'config', '--unset', key]);
    }
    assert.equal((await go()).status, 0);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#505 review r6: re-enabled FETCH_HEAD write is isolated, --append keeps entries, failed publish fails the fetch', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const { symlinkSync, writeFileSync, readFileSync, lstatSync, mkdirSync } = await import('node:fs');
  const root = mkdtempSync(join(process.env.TMPDIR || '/tmp', 'r6-'));
  try {
    const bare = join(root, 'b.git'); const ws = join(root, 'ws'); const victim = join(root, 'victim');
    execFileSync('git', ['init', '-q', '--bare', bare]);
    execFileSync('git', ['init', '-q', ws]);
    execFileSync('git', ['-C', ws, '-c', 'user.name=a', '-c', 'user.email=a@b', 'commit', '-q', '--allow-empty', '-m', 'x']);
    execFileSync('git', ['-C', ws, 'push', '-q', bare, 'HEAD:refs/heads/main', 'HEAD:refs/heads/dev']);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', `file://${bare}`]);
    writeFileSync(victim, 'worker secret\n');
    const fh = join(ws, '.git', 'FETCH_HEAD');
    symlinkSync(victim, fh);
    const go = (args) => brokeredAgentPush({ verb: 'fetch', pushArgs: args, trackingRemote: 'origin', workspaceDir: ws, _remoteUrl: `file://${bare}`, _hostCa: {}, gitEnv: process.env, token: null, credentialSource: null });
    for (const args of [['--no-write-fetch-head', '--write-fetch-head', 'origin', 'main'], ['--dry-run', '--no-dry-run', 'origin', 'main']]) {
      const r = await go(args);
      assert.equal(r.status, 0, r.stderr);
      assert.equal(readFileSync(victim, 'utf8'), 'worker secret\n', args.join(' '));
      assert.ok(!lstatSync(fh).isSymbolicLink());
    }
    assert.equal((await go(['origin', 'main'])).status, 0);
    for (const flag of ['--append', '-a']) {
      assert.equal((await go(['origin', 'main'])).status, 0);
      assert.equal((await go([flag, 'origin', 'dev'])).status, 0, flag);
      const text = readFileSync(fh, 'utf8');
      assert.match(text, /branch 'main'/, flag); assert.match(text, /branch 'dev'/, flag);
    }
    rmSync(fh); mkdirSync(join(fh, 'x'), { recursive: true });
    const bad = await go(['origin', 'main']);
    assert.notEqual(bad.status, 0);
    assert.match(bad.stderr, /could not publish FETCH_HEAD/);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#505 r5: readRegularFileNoFollow refuses a FIFO / non-regular file without blocking', { skip: process.platform === 'win32' }, async () => {
  const { readRegularFileNoFollow } = await import('./lib/fetch-head-isolation.mjs');
  const { symlinkSync } = await import('node:fs');
  const d = mkdtempSync(join(realpathSync((await import('node:os')).tmpdir()), 'nano-fifo-'));
  try {
    const fifo = join(d, 'FETCH_HEAD');
    execFileSync('mkfifo', [fifo]);
    assert.equal(readRegularFileNoFollow(fifo), null);
    assert.equal(readRegularFileNoFollow(d), null); // directory
    writeFileSync(join(d, 'f'), 'ok\n');
    symlinkSync(join(d, 'f'), join(d, 'l'));
    assert.equal(readRegularFileNoFollow(join(d, 'l')), null);
    assert.equal(readRegularFileNoFollow(join(d, 'f')), 'ok\n');
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('#505 review r9: fetch refuses symlinked shared metadata (reflog, shallow) and per-worktree config', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const { symlinkSync, writeFileSync, readFileSync, mkdirSync, unlinkSync } = await import('node:fs');
  const root = mkdtempSync(join(process.env.TMPDIR || '/tmp', 'r9-'));
  try {
    const bare = join(root, 'b.git'); const ws = join(root, 'ws'); const victim = join(root, 'victim');
    execFileSync('git', ['init', '-q', '--bare', bare]);
    execFileSync('git', ['init', '-q', ws]);
    execFileSync('git', ['-C', ws, '-c', 'user.name=a', '-c', 'user.email=a@b', 'commit', '-q', '--allow-empty', '-m', 'x']);
    execFileSync('git', ['-C', ws, 'push', '-q', bare, 'HEAD:refs/heads/main']);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', `file://${bare}`]);
    writeFileSync(victim, 'worker secret\n');
    mkdirSync(join(ws, '.git', 'nano-tmp'), { recursive: true });
    symlinkSync(victim, join(ws, '.git', 'nano-tmp', 'link')); // harness dir: ignored
    const go = () => brokeredAgentPush({ verb: 'fetch', pushArgs: ['origin', 'main'], trackingRemote: 'origin', workspaceDir: ws, _remoteUrl: `file://${bare}`, _hostCa: {}, gitEnv: process.env, token: null, credentialSource: null });
    const logDir = join(ws, '.git', 'logs', 'refs', 'remotes', 'origin');
    mkdirSync(logDir, { recursive: true });
    for (const link of [join(logDir, 'main'), join(ws, '.git', 'shallow')]) {
      symlinkSync(victim, link);
      const r = await go();
      assert.notEqual(r.status, 0, link);
      assert.match(r.stderr, /symlink/);
      assert.equal(readFileSync(victim, 'utf8'), 'worker secret\n');
      unlinkSync(link);
    }
    execFileSync('git', ['-C', ws, 'config', 'extensions.worktreeConfig', 'true']);
    const w = await go();
    assert.notEqual(w.status, 0);
    assert.match(w.stderr, /per-worktree config/);
    execFileSync('git', ['-C', ws, 'config', '--unset', 'extensions.worktreeConfig']);
    assert.equal((await go()).status, 0);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#505 review r10: a regular .git/commondir redirecting the store is refused (fetch and push)', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const { writeFileSync, unlinkSync, readFileSync: rf } = await import('node:fs');
  const root = mkdtempSync(join(process.env.TMPDIR || '/tmp', 'r10-'));
  try {
    const bare = join(root, 'b.git'); const ws = join(root, 'ws'); const victim = join(root, 'victim');
    execFileSync('git', ['init', '-q', '--bare', bare]);
    execFileSync('git', ['init', '-q', victim]);
    execFileSync('git', ['init', '-q', ws]);
    execFileSync('git', ['-C', ws, '-c', 'user.name=a', '-c', 'user.email=a@b', 'commit', '-q', '--allow-empty', '-m', 'x']);
    execFileSync('git', ['-C', ws, 'push', '-q', bare, 'HEAD:refs/heads/main']);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', `file://${bare}`]);
    const before = rf(join(victim, '.git', 'config'), 'utf8');
    const go = (verb, pushArgs) => brokeredAgentPush({ verb, pushArgs, trackingRemote: 'origin', workspaceDir: ws, _remoteUrl: `file://${bare}`, _hostCa: {}, gitEnv: process.env, token: null, credentialSource: null });
    for (const name of ['commondir', 'gitdir']) {
      writeFileSync(join(ws, '.git', name), `${join(victim, '.git')}\n`);
      for (const [verb, args] of [['fetch', ['origin', 'main']], ['push', ['origin', 'HEAD:refs/heads/r10']]]) {
        const r = await go(verb, args);
        assert.notEqual(r.status, 0, `${verb} with ${name}`);
        assert.match(r.stderr, /redirects the repository store/);
      }
      unlinkSync(join(ws, '.git', name));
    }
    assert.equal(rf(join(victim, '.git', 'config'), 'utf8'), before);
    assert.equal((await go('fetch', ['origin', 'main'])).status, 0);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#549 R9043: hydration after an ordinary agent fetch keeps provenance complete (real partial clone)', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  const logs = [];
  const logger = { info: (m) => logs.push(m), warn: (m) => logs.push(m) };
  const hostEnv = { ...process.env, GIT_CONFIG_GLOBAL: f.hostGlobal, GIT_CONFIG_NOSYSTEM: '1' };
  const tips = new Set(); let incomplete = false; let hydrateCalls = 0;
  const onFetchedTips = (shas, complete) => { for (const s of shas) tips.add(s); if (!complete) incomplete = true; };
  const opts = { workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: hostEnv, token: null, credentialSource: null, logger, onFetchedTips };
  const local = (args) => spawnSync('git', args, { cwd: f.ws, env: { ...brokerPushEnv(hostEnv), GIT_NO_LAZY_FETCH: '1' }, encoding: 'utf8' });
  const call = (fetchArgs) => brokeredFetchAndHydrate({
    fetchArgs, base: 'main', logger, local,
    fetch: (args) => brokeredAgentPush({ ...opts, verb: 'fetch', pushArgs: args }),
    hydrate: (args) => { hydrateCalls++; return brokeredAgentPush({ ...opts, onFetchedTips: null, verb: 'fetch', pushArgs: args }); },
  });
  try {
    const r = await call(['origin']);
    assert.equal(r.status, 0, `${r.stderr}\n${logs.join('\n')}`);
    assert.ok(hydrateCalls > 0, 'the fetch needed blob hydration');
    assert.equal(incomplete, false, 'host hydration fetches must not mark provenance incomplete');
    assert.ok(tips.has(git(f.bare, 'rev-parse', 'main')), 'the agent fetch tip is recorded');
    // The agent's own --no-write-fetch-head fetch keeps the strict rule.
    const r2 = await call(['--no-write-fetch-head', 'origin', 'main:refs/imported/x']);
    assert.equal(r2.status, 0, r2.stderr);
    assert.equal(incomplete, true);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});
