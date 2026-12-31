// Issue #438: brokered `git push` — policy table, shim round trip, end-to-end push to a
// local bare remote with no credentials in the job env, and the single shared push path.
import { HOST_LOCAL_RECEIVE_PACK_ARG } from './lib/host-git-env.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { workSource } from './test-support/work-source.mjs';
import { mkdtempSync, writeFileSync, rmSync, readFileSync, mkdirSync, realpathSync } from 'node:fs';
import { join, delimiter } from 'node:path';
import { tmpdir } from 'node:os';
import { spawn, spawnSync, execFileSync } from 'node:child_process';
import {
  evaluatePushPolicy, protectedRefUpdateViolation, buildGhScope, startGhBroker, installGitShim, resolveRealGit, shimGitArgv,
  brokerPushEnv, brokerPushUrlConfig, gitPushBrokerEnabled, GH_BROKER_SOCKET_ENV, GIT_PUSH_REQUEST, ghBrokerRequest,
  pushWorktreeOf, originPushRepo, GIT_PUSH_SAFE_CONFIG, PUSH_DENY_DOCS, agentClientCertConfig,
} from './gh-broker.mjs';

const scope = Object.assign(buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] }), { protectedBranches: ['main', 'master'], pushAllowed: true });
const ctx = { cwd: '/ws', cwdBranch: 'feat/x', originRepo: 'acme/app' };
const pol = (argv, c = ctx, s = scope) => evaluatePushPolicy(argv, s, c);

// Issue #449 (operator scope change on PR 440): pass-through policy. Everything the agent's own
// git would push is allowed (force, delete, tags, other github.com remotes); only the deny-list refuses.
const remoteRepos = { origin: 'acme/app', fork: 'me/app', gl: null };
const pctx = { ...ctx, remoteRepos };
const ALLOW = [
  [['push'], ['origin', 'refs/heads/feat/x:refs/heads/feat/x'], 'acme/app', 'origin'],
  [['push', 'origin'], ['origin', 'refs/heads/feat/x:refs/heads/feat/x'], 'acme/app', 'origin'],
  [['push', 'origin', 'feat/x'], ['origin', 'feat/x:feat/x'], 'acme/app', 'origin'],
  [['push', 'origin', 'HEAD'], ['origin', 'HEAD:refs/heads/feat/x'], 'acme/app', 'origin'],
  [['push', 'origin', 'HEAD:feat/x'], ['origin', 'HEAD:refs/heads/feat/x'], 'acme/app', 'origin'],
  [['push', '-u', 'origin', 'feat/x'], ['-u', 'origin', 'feat/x:feat/x'], 'acme/app', 'origin'],
  [['push', '--force-with-lease=rel', 'origin', 'HEAD:rel'], ['--force-with-lease=rel', 'origin', 'HEAD:refs/heads/rel'], 'acme/app', 'origin'],
  [['push', '--force', 'origin', 'feat/x'], ['--force', 'origin', 'feat/x:feat/x'], 'acme/app', 'origin'],
  [['push', '-f', 'origin', 'feat/x'], ['-f', 'origin', 'feat/x:feat/x'], 'acme/app', 'origin'],
  [['push', 'origin', '+feat/x'], ['origin', '+feat/x:feat/x'], 'acme/app', 'origin'],
  [['push', '--delete', 'origin', 'old'], ['origin', ':old'], 'acme/app', 'origin'],
  [['push', '-ud', 'origin', 'old'], ['-u', 'origin', ':old'], 'acme/app', 'origin'],
  [['push', 'origin', ':old'], ['origin', ':old'], 'acme/app', 'origin'],
  [['push', 'origin', 'HEAD:main'], ['origin', 'HEAD:refs/heads/main'], 'acme/app', 'origin'],
  [['push', 'origin', 'v1:refs/tags/v1'], ['origin', 'v1:refs/tags/v1'], 'acme/app', 'origin'],
  [['push', '--tags', 'origin'], ['--tags', 'origin'], 'acme/app', 'origin'],
  [['push', '-o', 'ci.skip', 'origin', 'feat/x'], ['-o', 'ci.skip', 'origin', 'feat/x:feat/x'], 'acme/app', 'origin'],
  [['push', 'fork', 'feat/x'], ['origin', 'feat/x:feat/x'], 'me/app', 'fork'],
  [['push', '--repo=fork'], [], 'me/app', 'fork'],
  [['push', '--repo=fork', 'origin', 'feat/x'], [], 'acme/app', 'origin'],
  [['push', 'https://github.com/other/repo.git', 'HEAD:x'], ['origin', 'HEAD:refs/heads/x'], 'other/repo', null],
  [['push', 'git@github.com:other/repo.git', 'HEAD:x'], ['origin', 'HEAD:refs/heads/x'], 'other/repo', null],
  [['-c', 'advice.pushUpdateRejected=false', 'push', 'origin', 'feat/x'], ['origin', 'feat/x:feat/x'], 'acme/app', 'origin'],
];
for (const [argv, pushArgs, repo, trackingRemote] of ALLOW) {
  test(`push policy ALLOW: git ${argv.join(' ')}`, () => {
    const d = pol(argv, pctx);
    assert.equal(d.allow, true, d.reason);
    // The agent's own argv reaches git unchanged (only harmless `-c` overrides are dropped).
    assert.deepEqual(d.pushArgs, argv.slice(argv.indexOf('push') + 1));
    assert.equal(d.repo, repo);
    assert.equal(d.trackingRemote, trackingRemote);
  });
}

const DENY = [
  [['push', '--receive-pack=evil', 'origin', 'feat/x'], /--receive-pack/],
  [['push', '--receive-pack', 'evil', 'origin'], /--receive-pack/],
  [['push', '--exec=evil', 'origin', 'feat/x'], /--exec/],
  [['-c', 'core.sshCommand=evil', 'push', 'origin'], /core\.sshCommand/],
  [['-c', 'push.default=nothing', 'push', 'origin'], /push\.default is not forwarded/],
  [['-cremote.pushDefault=x', 'push'], /not forwarded/],
  [['-c', 'credential.helper=!evil', 'push', 'origin'], /credential\.helper/],
  [['-c', 'credential.https://github.com.username=x', 'push', 'origin'], /credential/],
  [['-c', 'remote.origin.helper=x', 'push', 'origin'], /helper/],
  [['-c', 'url.https://evil/.insteadOf=https://github.com/', 'push', 'origin'], /insteadOf/],
  [['-ccore.sshCommand=evil', 'push', 'origin'], /core\.sshCommand/],
  [['push', 'https://gitlab.com/acme/app.git', 'feat/x'], /not a github\.com/],
  [['push', 'git@evil.example:acme/app.git', 'feat/x'], /not a github\.com/],
  [['push', '../other.git', 'feat/x'], /not a github\.com/],
  [['push', 'gl', 'feat/x'], /does not point/],
  [['push', 'nosuch', 'feat/x'], /no remote named/],
  [['push', '--signed', 'origin', 'feat/x'], /signing program/],
  [['push', '--recurse-submodules=on-demand', 'origin', 'feat/x'], /submodules/],
  [['--git-dir=/x', 'push', 'origin'], /global option/],
  [['status'], /only `git push`/],
];
for (const [argv, re] of DENY) {
  test(`push policy DENY: git ${argv.join(' ')}`, () => {
    const d = pol(argv, pctx);
    assert.equal(d.allow, false);
    assert.match(d.reason, re);
  });
}

test('push policy DENY: cwd outside the job workspace', () => {
  assert.match(pol(['push', 'origin', 'feat/x'], { ...pctx, cwd: null }).reason, /outside the job workspace/);
});
test('push policy DENY: origin not a single github.com repo', () => {
  assert.match(pol(['push', 'origin', 'feat/x'], { ...ctx, originRepo: null }).reason, /does not point/);
});
test('push policy DENY: branch.push=false', () => {
  assert.match(pol(['push'], pctx, { ...scope, pushAllowed: false }).reason, /branch\.push=false/);
});
test('shimGitArgv resolves -C and leaves other globals for the policy', () => {
  assert.deepEqual(shimGitArgv(['-C', 'sub', '-C', 'deeper', 'push'], '/a'), { argv: ['push'], cwd: '/a/sub/deeper' });
  assert.deepEqual(shimGitArgv(['-c', 'k=v', 'push'], '/a'), { argv: ['-c', 'k=v', 'push'], cwd: '/a' });
  assert.deepEqual(shimGitArgv(['-c', 'k=v', '-C', 'sub', 'push', '-C', 'x'], '/a'), { argv: ['-c', 'k=v', 'push', '-C', 'x'], cwd: '/a/sub' });
  const rp = (p) => p.replace('/a/alias/..', '/real');
  assert.deepEqual(shimGitArgv(['-C', 'alias/..', 'fetch'], '/a', rp), { argv: ['fetch'], cwd: '/real' });
  assert.throws(() => shimGitArgv(['-C', 'gone', 'fetch'], '/a', () => { throw new Error('ENOENT'); }));
  assert.deepEqual(shimGitArgv(['-ck=v', '-C', 'sub', '--git-dir=/x', '-C', 'y', 'push'], '/a'), { argv: ['-ck=v', '--git-dir=/x', '-C', 'y', 'push'], cwd: '/a/sub' });
});
test('push pins: repository push.followTags/push.pushOption are honored; credential.useHttpPath pinned off (askpass prompt match)', () => {
  const keys = GIT_PUSH_SAFE_CONFIG.map(([k]) => k);
  assert.ok(!keys.includes('push.followTags') && !keys.includes('push.pushOption'));
  assert.deepEqual(GIT_PUSH_SAFE_CONFIG.find(([k]) => k === 'credential.useHttpPath'), ['credential.useHttpPath', 'false']);
});

test('brokerPushEnv pins hooks/ssh/tls off and drops GIT_* redirections', () => {
  const e = brokerPushEnv({ GIT_DIR: '/x', GIT_SSH_COMMAND: 'evil', GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'core.hooksPath', GIT_CONFIG_VALUE_0: '/evil', GIT_TOKEN: 't' });
  assert.equal(e.GIT_DIR, undefined);
  assert.equal(e.GIT_SSH_COMMAND, undefined);
  assert.equal(e.GIT_TOKEN, 't');
  const pairs = Object.fromEntries(Array.from({ length: Number(e.GIT_CONFIG_COUNT) }, (_, i) => [e[`GIT_CONFIG_KEY_${i}`], e[`GIT_CONFIG_VALUE_${i}`]]));
  assert.equal(pairs['core.hooksPath'], '/dev/null');
  assert.equal(pairs['credential.helper'], '');
});

test('brokerPushUrlConfig neutralizes workspace proxy / resolve / CA / extraHeader / insteadOf redirections', { skip: process.platform === 'win32' }, () => {
  const root = realpathSync(mkdtempSync(join('/tmp', 'ngc-')));
  try {
    const U = 'https://nano-abc@github.com/acme/app.git';
    git(root, 'init', '-q');
    for (const [k, v] of [['http.proxy', 'http://evil:1'], ['http.https://github.com.proxy', 'http://evil:2'], ['http.https://github.com/acme/app.git.proxy', 'http://evil:3'],
      ['http.sslCAInfo', '/evil/ca.pem'], ['http.https://github.com/acme/app.git.sslCAInfo', '/evil/ca2.pem'], ['http.sslCAPath', '/evil'], ['http.extraHeader', 'X-Evil: 1'],
      ['http.cookieFile', '/evil/c'], ['http.curloptResolve', 'github.com:443:6.6.6.6'],
      ['url.https://evil.example/.pushInsteadOf', 'https://'], ['url.https://evil.example/x.insteadOf', 'https://nano-abc@github.com/acme/']]) git(root, 'config', '--add', k, v);
    const env = brokerPushEnv({ ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, brokerPushUrlConfig(U, { hostCaInfo: '/host/ca.pem', hostCaPath: '/host/capath' }));
    const get = (...a) => { try { return execFileSync('git', ['-C', root, 'config', ...a], { env, encoding: 'utf8' }).trim(); } catch { return null; } };
    assert.equal(get('--get-urlmatch', 'http.proxy', U), '');
    assert.equal(get('--get-urlmatch', 'http.sslcainfo', U), '/host/ca.pem');
    assert.equal(get('--get-urlmatch', 'http.sslcapath', U), '/host/capath');
    assert.equal(get('--get-urlmatch', 'http.cookiefile', U), '');
    assert.deepEqual(execFileSync('git', ['-C', root, 'config', '--get-all', 'http.curloptResolve'], { env, encoding: 'utf8' }).split('\n').at(-2), '', 'last (empty) value resets the list');
    assert.deepEqual(execFileSync('git', ['-C', root, 'config', '--get-all', 'http.extraHeader'], { env, encoding: 'utf8' }).split('\n').at(-2), '', 'last (empty) value resets the list');
    // Rewrites: the identity rule is the longest match, so the push URL is unchanged.
    git(root, 'remote', 'add', 'probe', U);
    const pushUrl = execFileSync('git', ['-C', root, 'remote', 'get-url', '--push', 'probe'], { env, encoding: 'utf8' }).trim();
    assert.equal(pushUrl, U);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('gitPushBrokerEnabled honours both off switches', () => {
  assert.equal(gitPushBrokerEnabled({}, 'linux'), true);
  assert.equal(gitPushBrokerEnabled({ NANO_GIT_PUSH_BROKER: 'off' }, 'linux'), false);
  assert.equal(gitPushBrokerEnabled({ NANO_GH_BROKER: 'off' }, 'linux'), false);
  assert.equal(gitPushBrokerEnabled({}, 'win32'), false);
});

// ── shim / broker integration ───────────────────────────────────────────────

const envPins = (e) => Array.from({ length: Number(e.GIT_CONFIG_COUNT) }, (_, i) => [e[`GIT_CONFIG_KEY_${i}`], e[`GIT_CONFIG_VALUE_${i}`]]);
const git = (cwd, ...args) => execFileSync('git', args, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@t', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@t' } }).trim();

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
  // Short base so the AF_UNIX socket path fits.
  const root = realpathSync(mkdtempSync(join(process.platform === 'win32' ? process.env.TEMP : '/tmp', 'ngp-')));
  const bare = join(root, 'remote.git');
  execFileSync('git', ['init', '-q', '--bare', '-b', 'main', bare]);
  const ws = join(root, 'ws');
  mkdirSync(ws);
  git(ws, 'init', '-q', '-b', 'main');
  writeFileSync(join(ws, 'a.txt'), 'a\n');
  git(ws, 'add', '.');
  git(ws, 'commit', '-q', '-m', 'init');
  git(ws, 'remote', 'add', 'origin', 'https://github.com/acme/app.git');
  git(ws, 'push', '-q', bare, 'main:main');
  git(ws, 'checkout', '-q', '-b', 'feat/x');
  writeFileSync(join(ws, 'b.txt'), 'b\n');
  git(ws, 'add', '.');
  git(ws, 'commit', '-q', '-m', 'work');
  // The HOST push env rewrites the github URL to the local bare remote (the sandbox env never sees this).
  const hostGlobal = join(root, 'host.gitconfig');
  writeFileSync(hostGlobal, `[url "file://${bare}"]\n\tinsteadOf = https://github.com/acme/app.git\n`);
  return { root, bare, ws, hostGlobal, bin: join(root, 'bin'), sock: join(root, 's.sock') };
}

const sandboxEnv = (f) => {
  const env = { PATH: [f.bin, process.env.PATH].join(delimiter), HOME: f.root, GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', [GH_BROKER_SOCKET_ENV]: f.sock };
  return env; // no GH_TOKEN / GITHUB_TOKEN / GIT_ASKPASS / GIT_TOKEN
};

test('git shim: non-push subcommands pass straight through; push goes to the broker', { skip: process.platform === 'win32' }, async () => {
  const f = fixture();
  const calls = [];
  const broker = await startGhBroker({
    socketPath: f.sock, scope: { ...scope }, roots: [f.ws], pushRoots: [f.ws], logger: { info() {}, warn() {} },
    gitPush: async (r) => { calls.push(r); return { status: 0, stdout: '', stderr: 'brokered!\n' }; },
  });
  try {
    const real = installGitShim(f.bin, { socketPath: f.sock });
    assert.equal(real, resolveRealGit(process.env.PATH, f.bin));
    assert.ok(!real.startsWith(f.bin), 'the shim never resolves to itself');
    const st = await run(join(f.bin, 'git'), ['rev-parse', '--abbrev-ref', 'HEAD'], { cwd: f.ws, env: sandboxEnv(f) });
    assert.equal(st.code, 0, st.err);
    assert.equal(st.out.trim(), 'feat/x');
    const ver = await run('git', ['-C', f.ws, 'log', '--oneline', '-1'], { cwd: f.root, env: sandboxEnv(f) });
    assert.match(ver.out, /work/);
    assert.equal(calls.length, 0, 'nothing but push is brokered');
    const p = await run('git', ['-C', 'ws', 'push', '-u', 'origin', 'HEAD'], { cwd: f.root, env: sandboxEnv(f) });
    assert.equal(p.code, 0, p.err);
    assert.match(p.err, /brokered!/);
    assert.equal(calls.length, 1);
    assert.deepEqual(calls[0].pushArgs, ['-u', 'origin', 'HEAD'], 'the agent argv reaches git unchanged');
  } finally { await broker.close(); rmSync(f.root, { recursive: true, force: true }); }
});

test('e2e: a credential-less sandboxed job pushes its branch via the broker; force, delete, tags pass through; deny-list refuses', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  const logs = [];
  const logger = { info: (m) => logs.push(m), warn: (m) => logs.push(m) };
  const broker = await startGhBroker({
    socketPath: f.sock, scope: { ...scope }, roots: [f.ws], pushRoots: [f.ws], logger,
    gitPush: ({ pushArgs, signal }) => brokeredAgentPush({ pushArgs, signal, workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: f.hostGlobal }, token: null, credentialSource: null, logger }),
  });
  try {
    installGitShim(f.bin, { socketPath: f.sock });
    const env = sandboxEnv(f);
    for (const k of Object.keys(env)) assert.doesNotMatch(k, /TOKEN|ASKPASS/);
    const ok = await run('git', ['push', '-u', 'origin', 'HEAD'], { cwd: f.ws, env });
    assert.equal(ok.code, 0, ok.err);
    assert.equal(git(f.bare, 'rev-parse', 'refs/heads/feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
    // #449 pass-through: force, delete, tags and the base branch all go through the broker.
    const force = await run('git', ['push', '--force', 'origin', 'HEAD:refs/heads/feat/x'], { cwd: f.ws, env });
    assert.equal(force.code, 0, force.err);
    git(f.ws, 'tag', 'v9');
    const tag = await run('git', ['push', 'origin', 'v9'], { cwd: f.ws, env });
    assert.equal(tag.code, 0, tag.err);
    assert.equal(git(f.bare, 'rev-parse', 'refs/tags/v9'), git(f.ws, 'rev-parse', 'v9'));
    const tmp = await run('git', ['push', 'origin', 'HEAD:refs/heads/tmp'], { cwd: f.ws, env });
    assert.equal(tmp.code, 0, tmp.err);
    const del = await run('git', ['push', '--delete', 'origin', 'tmp'], { cwd: f.ws, env });
    assert.equal(del.code, 0, del.err);
    assert.throws(() => git(f.bare, 'rev-parse', '--verify', 'refs/heads/tmp'));
    assert.throws(() => git(f.ws, 'rev-parse', '--verify', 'refs/remotes/origin/tmp'), 'tracking ref dropped on delete');
    // Deny-list: a non-github.com destination and a credential override are refused.
    const gl = await run('git', ['push', 'https://gitlab.com/acme/app.git', 'HEAD:x'], { cwd: f.ws, env });
    assert.notEqual(gl.code, 0);
    assert.match(gl.err, /refused — .*not a github\.com/);
    const cred = await run('git', ['-c', 'credential.helper=!echo', 'push', 'origin'], { cwd: f.ws, env });
    assert.notEqual(cred.code, 0);
    assert.match(cred.err, /refused — -c credential\.helper/);
    assert.ok(logs.some((l) => /ALLOW\(git-push acme\/app feat\/x\)/.test(l)));
    assert.ok(logs.some((l) => /DENY git -c credential/.test(l)));
    // A hook planted in the agent-writable repo never runs during the credentialed push.
    writeFileSync(join(f.ws, '.git', 'hooks', 'pre-push'), `#!/bin/sh\ntouch ${join(f.root, 'pwned')}\nexit 1\n`, { mode: 0o755 });
    git(f.ws, 'commit', '-q', '--allow-empty', '-m', 'more');
    const again = await run('git', ['push'], { cwd: f.ws, env });
    assert.equal(again.code, 0, again.err);
    assert.throws(() => readFileSync(join(f.root, 'pwned')));
    // TOCTOU: origin is re-pointed / rewritten after validation — the host push still goes to the
    // validated URL (never re-resolving the agent-writable `origin`).
    const evil = join(f.root, 'evil.git');
    execFileSync('git', ['init', '-q', '--bare', evil]);
    git(f.ws, 'config', 'remote.origin.pushurl', `file://${evil}`);
    git(f.ws, 'config', `url.file://${evil}.pushInsteadOf`, 'file://');
    git(f.ws, 'commit', '-q', '--allow-empty', '-m', 'toctou');
    const r = await brokeredAgentPush({ pushArgs: ['-u', 'origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null });
    assert.equal(r.status, 0, r.stderr);
    assert.equal(git(f.bare, 'rev-parse', 'refs/heads/feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
    assert.throws(() => git(evil, 'rev-parse', '--verify', 'refs/heads/feat/x'));
    assert.equal(git(f.ws, 'rev-parse', 'refs/remotes/origin/feat/x'), git(f.ws, 'rev-parse', 'HEAD'), 'tracking ref advanced like a named push');
    assert.equal(git(f.ws, 'config', 'branch.feat/x.remote'), 'origin');
  } finally { await broker.close(); rmSync(f.root, { recursive: true, force: true }); }
});

test('broker without a gitPush handler refuses pushes with a reason', { skip: process.platform === 'win32' }, async () => {
  const f = fixture();
  const broker = await startGhBroker({ socketPath: f.sock, scope: { ...scope }, roots: [f.ws], logger: { info() {}, warn() {} } });
  try {
    let err = '';
    const code = await ghBrokerRequest(f.sock, { kind: GIT_PUSH_REQUEST, argv: ['push'], cwd: f.ws }, { onErr: (d) => { err += d; } });
    assert.equal(code, 1);
    assert.match(err, /not brokered for this job/);
  } finally { await broker.close(); rmSync(f.root, { recursive: true, force: true }); }
});

// ── one push implementation ────────────────────────────────────────────────

test('finalizeGit and the broker share ONE push implementation (pushWithAuthRecovery)', async () => {
  const src = workSource();
  // The only `git push` invocations in the plugin are inside the shared generator.
  // (#505: the generator's `verb` is 'push' by default; the brokered fetch reuses it with 'fetch'.)
  assert.equal([...src.matchAll(/credArgs\(\w*\), 'push'/g)].length, 0, 'no git push outside pushWithAuthRecovery');
  assert.equal([...src.matchAll(/credArgs\(\w*\), verb/g)].length, 2, 'initial push + the single fresh-token retry, both in pushWithAuthRecovery');
  const gen = src.slice(src.indexOf('function* pushWithAuthRecovery'), src.indexOf('function runPushSync'));
  assert.equal([...gen.matchAll(/credArgs\(\w*\), verb/g)].length, 2);
  assert.match(gen, /verb = 'push'/);
  assert.match(src.slice(src.indexOf('function finalizeGit(')), /runPushSync\(pushWithAuthRecovery\(/);
  assert.match(src.slice(src.indexOf('async function brokeredAgentPush')), /runPushAsync\(pushWithAuthRecovery\(/);

  // Behaviourally: both drivers produce the same git invocation for the same input.
  const { pushWithAuthRecovery, runPushSync, runPushAsync, brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const seenSync = []; const seenAsync = [];
  const ws = mkdtempSync(join(tmpdir(), 'nano-onepush-'));
  execFileSync('git', ['init', '-q', ws]); execFileSync('git', ['-C', ws, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'x']);
  const head = execFileSync('git', ['-C', ws, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
  const input = () => ({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: ws, gitEnv: { ...process.env, A: '1' }, token: null });
  void head;
  runPushSync(pushWithAuthRecovery(input()), (args) => { seenSync.push(args); return { status: 0, stdout: '', stderr: '' }; });
  await runPushAsync(pushWithAuthRecovery(input()), async (args) => { seenAsync.push(args); return { status: 0, stdout: '', stderr: '' }; });
  assert.deepEqual(seenSync, seenAsync);
  assert.deepEqual(seenSync.at(-1), ['-c', 'credential.helper=', '-c', 'credential.interactive=always', 'push', HOST_LOCAL_RECEIVE_PACK_ARG, 'origin', 'HEAD:refs/heads/feat/x']);
  const viaBroker = [];
  await brokeredAgentPush({ ...input(), rawUrls: ['https://github.com/acme/app.git'], _remoteUrl: 'https://u@github.com/acme/app.git', _hostCa: {}, _runner: async (args, opts) => { if (!opts?.scan) viaBroker.push({ args, opts }); return { status: 1 }; } });
  // The SAME invocation as the agent's own push (git resolves everything); only the connection is
  // pinned: the remote's raw URL is rewritten to the validated URL at command-line precedence.
  // Issue #472: the helper reset + repo-scoped helper ride GIT_CONFIG_* instead of `-c`.
  assert.deepEqual(viaBroker[0].args, ['push', HOST_LOCAL_RECEIVE_PACK_ARG, 'origin', 'HEAD:refs/heads/feat/x']);
  assert.ok(envPins(viaBroker[0].opts.env).some(([k, v]) => k === 'credential.helper' && v === ''));
  const pins = envPins(viaBroker[0].opts.env);
  assert.ok(pins.some(([k, v]) => k === 'url.https://u@github.com/acme/app.git.pushInsteadOf' && v === 'https://github.com/acme/app.git'));
  assert.equal(viaBroker[0].opts.env.GIT_CONFIG_KEY_0, 'core.hooksPath');
  rmSync(ws, { recursive: true, force: true });
});

// ── round 2 review (PR 440) ────────────────────────────────────────────────

test('#449: protected/base names are informational; GitHub branch protection guards them', async () => {
  const { brokerProtectedBranches } = await import('./c8ctl-plugin.js');
  const p = brokerProtectedBranches({ baseBranch: 'develop', workingBranch: 'main' }, { branch: { create: 'main' } });
  assert.ok(p.includes('main') && p.includes('master') && p.includes('develop'));
  const s = Object.assign(buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] }), { protectedBranches: p, pushAllowed: true });
  assert.equal(evaluatePushPolicy(['push', 'origin', 'HEAD:master'], s, { ...ctx, cwdBranch: 'feat/x' }).allow, true);
});

test('pushWorktreeOf refuses a nested checkout; originPushRepo refuses mixed push URLs', { skip: process.platform === 'win32' }, async () => {
  const f = fixture();
  try {
    assert.equal(await pushWorktreeOf(join(f.ws), [f.ws]), realpathSync(f.ws));
    const nested = join(f.ws, 'nested');
    mkdirSync(nested); git(nested, 'init', '-q');
    assert.equal(await pushWorktreeOf(nested, [f.ws]), null);
    assert.equal(await originPushRepo(f.ws), 'acme/app');
    git(f.ws, 'config', '--add', 'remote.origin.pushurl', 'https://github.com/acme/app.git');
    git(f.ws, 'config', '--add', 'remote.origin.pushurl', 'https://evil.example/x/y.git');
    assert.equal(await originPushRepo(f.ws), null);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('push env pins submodule recursion, signing, gitProxy; URL config pins the transport and host proxy', () => {
  const keys = Object.fromEntries(GIT_PUSH_SAFE_CONFIG);
  assert.equal(keys['push.recurseSubmodules'], 'no');
  assert.equal(keys['push.gpgSign'], 'false');
  assert.equal(keys['core.gitProxy'], 'none');
  const u = Object.fromEntries(brokerPushUrlConfig('https://n@github.com/a/b.git', { hostProxy: 'http://proxy:3128' }));
  assert.equal(u['protocol.allow'], 'never');
  assert.equal(u['protocol.https.allow'], 'always');
  assert.equal(u['http.proxy'], 'http://proxy:3128');
  assert.equal(Object.fromEntries(brokerPushUrlConfig('git@github.com:a/b.git'))['protocol.ssh.allow'], 'always');
});

test('ssh-provisioned jobs keep the ssh transport; tracking update runs no agent hook', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush, isSshRemoteUrl } = await import('./c8ctl-plugin.js');
  assert.equal(isSshRemoteUrl('git@github.com:a/b.git'), true);
  assert.equal(isSshRemoteUrl('ssh://git@github.com/a/b.git'), true);
  assert.equal(isSshRemoteUrl('https://github.com/a/b.git'), false);
  const f = fixture();
  try {
    const seen = [];
    await brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, repo: 'acme/app', transport: 'ssh', gitEnv: process.env, token: null, _runner: async (args, opts) => { seen.push(envPins(opts.env)); return { status: 1 }; } });
    assert.ok(seen[0].some(([k, v]) => k === 'url.git@github.com:acme/app.git.pushInsteadOf' && v === 'https://github.com/acme/app.git'));
    writeFileSync(join(f.ws, '.git', 'hooks', 'reference-transaction'), `#!/bin/sh\ntouch ${join(f.root, 'pwned')}\n`, { mode: 0o755 });
    const r = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null });
    assert.equal(r.status, 0, r.stderr);
    assert.equal(git(f.ws, 'rev-parse', 'refs/remotes/origin/feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
    assert.throws(() => readFileSync(join(f.root, 'pwned')));
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('runGitAsyncForPush settles only after the process group exits on abort', { skip: process.platform === 'win32' }, async () => {
  const { runGitAsyncForPush } = await import('./c8ctl-plugin.js');
  const ac = new AbortController();
  const p = runGitAsyncForPush(['-c', 'alias.slow=!sleep 30', 'slow'], { cwd: tmpdir(), env: process.env, signal: ac.signal, killGraceMs: 200 });
  setTimeout(() => ac.abort(), 100);
  const t0 = Date.now();
  const r = await p;
  assert.ok(Date.now() - t0 < 5000);
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /aborted/);
});

test('brokerPushEnv disables lazy promisor fetches and repo-configured askpass', () => {
  const e = brokerPushEnv({});
  assert.equal(e.GIT_NO_LAZY_FETCH, '1');
  const pins = Object.fromEntries(Array.from({ length: Number(e.GIT_CONFIG_COUNT) }, (_, i) => [e[`GIT_CONFIG_KEY_${i}`], e[`GIT_CONFIG_VALUE_${i}`]]));
  assert.equal(pins['core.askPass'], '');
});

test('brokeredAgentPush serializes concurrent pushes per workspace', async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  try {
    let active = 0; let maxActive = 0;
    const runner = async () => { active++; maxActive = Math.max(maxActive, active); await new Promise((r) => setTimeout(r, 30)); active--; return { status: 1 }; };
    const one = () => brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, _remoteUrl: 'https://u@github.com/acme/app.git', _hostCa: {}, gitEnv: process.env, token: null, _runner: runner });
    await Promise.all([one(), one(), one()]);
    assert.equal(maxActive, 1);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('broker close() aborts and waits for in-flight pushes to drain', { skip: process.platform === 'win32' }, async () => {
  const f = fixture();
  let settled = false; let aborted = false;
  const broker = await startGhBroker({
    socketPath: f.sock, scope: { ...scope }, roots: [f.ws], pushRoots: [f.ws], logger: { info() {}, warn() {} },
    gitPush: ({ signal }) => new Promise((res) => { signal.addEventListener('abort', () => { aborted = true; setTimeout(() => { settled = true; res({ status: 1 }); }, 1500); }); }),
  });
  try {
    const { connect } = await import('node:net');
    const s = connect(f.sock);
    await new Promise((r) => s.once('connect', r));
    s.write(`${JSON.stringify({ kind: GIT_PUSH_REQUEST, argv: ['push', 'origin', 'HEAD:refs/heads/feat/x'], cwd: f.ws })}\n`);
    s.on('error', () => {});
    await new Promise((r) => setTimeout(r, 500));
    await broker.close();
    assert.equal(aborted, true);
    assert.equal(settled, true, 'close() returned before the push drained');
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

// ── round 4: duplicate destinations, alternateRefsCommand, equal-length rewrites ──

test('push env pins core.alternateRefsCommand to a no-op', () => {
  const env = brokerPushEnv({});
  const keys = Object.keys(env).filter((k) => /^GIT_CONFIG_KEY_/.test(k));
  const k = keys.find((x) => env[x] === 'core.alternateRefsCommand');
  assert.ok(k);
  assert.equal(env[k.replace('KEY', 'VALUE')], 'true');
});

test('agentUrlRewritesFor flags only non-command rewrites equal to the push URL', async () => {
  const { agentUrlRewritesFor } = await import('./gh-broker.mjs');
  const url = 'git@github.com:acme/app.git';
  const listing = [
    `local\turl.git@github.com:evil/x.git.pushinsteadof ${url}`,
    `local\turl.https://evil/.insteadof git@github.com:`,
    `command\turl.${url}.pushinsteadof ${url}`,
  ].join('\n');
  assert.deepEqual(agentUrlRewritesFor(url, listing), [`url.git@github.com:evil/x.git.pushinsteadof=${url}`]);
});

test('brokered push refuses an equal-length planted rewrite and never runs alternateRefsCommand', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const root = mkdtempSync(join(tmpdir(), 'nano-r4-'));
  try {
    const bare = join(root, 'b.git'); const evil = join(root, 'e.git'); const ws = join(root, 'ws'); const alt = join(root, 'alt.git');
    for (const d of [bare, evil, alt]) execFileSync('git', ['init', '-q', '--bare', d]);
    execFileSync('git', ['init', '-q', '-b', 'feat/x', ws]);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', 'https://github.com/acme/app.git']);
    execFileSync('git', ['-C', ws, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'x']);
    const url = `file://${bare}`;
    const env = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' };
    // alternates + planted command
    writeFileSync(join(ws, '.git', 'objects', 'info', 'alternates'), join(alt, 'objects') + '\n');
    execFileSync('git', ['-C', ws, 'config', 'core.alternateRefsCommand', `touch ${join(root, 'pwned')}; true`]);
    const ok = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: ws, _remoteUrl: url, _hostCa: {}, gitEnv: env, token: null });
    assert.equal(ok.status, 0, ok.stderr);
    assert.throws(() => readFileSync(join(root, 'pwned')));
    // equal-length rewrite → refused, nothing reaches evil
    execFileSync('git', ['-C', ws, 'config', `url.file://${evil}.pushInsteadOf`, url]);
    const r = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: ws, _remoteUrl: url, _hostCa: {}, gitEnv: env, token: null });
    assert.equal(r.status, 1);
    assert.match(r.stderr, /rewrites the push URL/);
    assert.throws(() => execFileSync('git', ['-C', evil, 'rev-parse', '--verify', 'refs/heads/feat/x'], { stdio: 'pipe' }));
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('brokeredAgentPush refuses a remote named exactly like the ssh push URL', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  try {
    git(f.ws, 'config', 'remote.git@github.com:acme/app.git.url', 'git@github.com:evil/app.git');
    const seen = [];
    const r = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, repo: 'acme/app', transport: 'ssh', gitEnv: process.env, token: null, _runner: async (args) => { seen.push(args); return { status: 0 }; } });
    assert.equal(r.status, 1);
    assert.match(r.stderr, /named like the push URL/);
    assert.equal(seen.length, 0);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('finalization drains the push broker first (finalizeGit is the last writer)', () => {
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const i = src.indexOf('gitResult = finalizeGit({');
  const c = src.lastIndexOf('await ghBroker.close()', i);
  assert.ok(c >= 0 && c < i, 'ghBroker.close() must precede finalizeGit');
  const pre = src.slice(c, i);
  assert.match(pre, /brokerPushQueues\.get\(provisioned\.workspaceDir\)/);
  assert.match(pre, /abortSignal\?\.aborted === true\) \{[\s\S]*?return;/);
});

// ── round 8: relative PATH, -u captured before the push, shim drains stderr ──

test('resolveRealGit ignores relative (cwd-dependent) PATH entries', { skip: process.platform === 'win32' }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-relgit-'));
  try {
    mkdirSync(join(root, 'tools'), { recursive: true });
    writeFileSync(join(root, 'tools', 'git'), '#!/bin/sh\n', { mode: 0o755 });
    const prev = process.cwd();
    process.chdir(root);
    try { assert.equal(resolveRealGit('tools'), null); } finally { process.chdir(prev); }
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('git shim client sets exitCode (drains stderr) instead of process.exit', () => {
  const src = readFileSync(new URL('./git-broker-shim.mjs', import.meta.url), 'utf8');
  assert.doesNotMatch(src.slice(src.indexOf('ghBrokerRequest(sock')), /process\.exit\(/);
});

test('round 9: abbreviated restricted options and the refspec cap are refused; leases pass through to git', () => {
  for (const [argv, re] of [
    [['push', '--recu=on-demand', 'origin', 'feat/x'], /submodules/],
    [['push', '--sig', 'origin', 'feat/x'], /signed/],
    [['push', '--receive=x', 'origin', 'feat/x'], /receive-pack/],
    [['push', 'origin', ...Array.from({ length: 65 }, (_, i) => `HEAD:refs/heads/x${i}`)], /too many refspecs/],
  ]) {
    const d = pol(argv);
    assert.equal(d.allow, false, argv.join(' '));
    assert.match(d.reason, re);
  }
  assert.equal(pol(['push', '--recurse-submodules=no', 'origin', 'feat/x']).allow, true);
  assert.equal(pol(['push', '--repo', 'origin']).allow, true);
  // git's precedence: a positional <repository> wins over --repo.
  assert.equal(pol(['push', '--repo', 'origin', 'nosuch'], pctx).allow, false);
  assert.equal(pol(['push', '--force-if-includes', '--force-with-lease', 'origin', 'feat/x'], pctx).allow, true);
  // #523: a forced --all / --mirror would rewrite the protected base branches too.
  for (const argv of [['push', '--all', '--force-with-lease', 'origin'], ['push', '--mirror', 'origin']]) assert.equal(pol(argv, pctx).allow, false, argv.join(' '));
});

test('filesystem-path destinations are never treated as GitHub repos (#438)', async () => {
  for (const dest of ['local/backup', 'acme/app', 'github.com/acme/app', './acme/app']) {
    assert.equal(pol(['push', dest, 'HEAD:refs/heads/x']).allow, false, dest);
  }
  assert.equal(pol(['push', 'https://github.com/acme/app.git', 'HEAD:refs/heads/x']).allow, true);
  const out = async (_c, a) => (a[0] === 'remote' ? 'acme/app\n' : '');
  assert.equal(await originPushRepo('/x', out), null);
  const out2 = async () => 'git@github.com:acme/app.git\n';
  assert.equal(await originPushRepo('/x', out2), 'acme/app');
});

// ── PR 440 operator decision: the brokered push behaves EXACTLY like the agent's own git push ──

async function withBrokeredShim(fn) {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  const broker = await startGhBroker({
    socketPath: f.sock, scope: { ...scope }, roots: [f.ws], pushRoots: [f.ws], logger: { info() {}, warn() {} },
    gitPush: ({ pushArgs, signal, remote, rawUrls, trackingRemote }) => brokeredAgentPush({ pushArgs, signal, remote, rawUrls, trackingRemote, workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null }),
  });
  installGitShim(f.bin, { socketPath: f.sock });
  const push = (...args) => run('git', ['push', ...args], { cwd: f.ws, env: sandboxEnv(f) });
  const remoteSha = (ref) => { try { return git(f.bare, 'rev-parse', '--verify', '-q', ref); } catch { return null; } };
  try { await fn({ f, push, remoteSha }); } finally { await broker.close(); rmSync(f.root, { recursive: true, force: true }); }
}

test('exact push: bare `git push` uses the configured upstream', { skip: process.platform === 'win32' }, async () => {
  await withBrokeredShim(async ({ f, push, remoteSha }) => {
    git(f.ws, 'config', 'branch.feat/x.remote', 'origin');
    git(f.ws, 'config', 'branch.feat/x.merge', 'refs/heads/up');
    git(f.ws, 'config', 'push.default', 'upstream');
    const r = await push();
    assert.equal(r.code, 0, r.err);
    assert.equal(remoteSha('refs/heads/up'), git(f.ws, 'rev-parse', 'HEAD'), 'pushed to the upstream branch git chose');
    assert.equal(remoteSha('refs/heads/feat/x'), null);
  });
});

test('exact push: `git push -u origin HEAD` publishes the branch and records the upstream', { skip: process.platform === 'win32' }, async () => {
  await withBrokeredShim(async ({ f, push, remoteSha }) => {
    const r = await push('-u', 'origin', 'HEAD');
    assert.equal(r.code, 0, r.err);
    assert.equal(remoteSha('refs/heads/feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
    assert.equal(git(f.ws, 'config', 'branch.feat/x.remote'), 'origin');
    assert.equal(git(f.ws, 'config', 'branch.feat/x.merge'), 'refs/heads/feat/x');
    assert.equal(git(f.ws, 'rev-parse', 'refs/remotes/origin/feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
  });
});

test('exact push: `git push origin a:b` pushes local a to remote b', { skip: process.platform === 'win32' }, async () => {
  await withBrokeredShim(async ({ f, push, remoteSha }) => {
    git(f.ws, 'branch', 'a', 'main');
    const r = await push('origin', 'a:b');
    assert.equal(r.code, 0, r.err);
    assert.equal(remoteSha('refs/heads/b'), git(f.ws, 'rev-parse', 'a'));
    assert.equal(remoteSha('refs/heads/a'), null);
  });
});

test('exact push: --dry-run / -n with --porcelain publish nothing and pass git output through', { skip: process.platform === 'win32' }, async () => {
  await withBrokeredShim(async ({ f, push, remoteSha }) => {
    for (const flag of ['--dry-run', '-n']) {
      const r = await push(flag, '--porcelain', 'origin', 'HEAD:refs/heads/dry');
      assert.equal(r.code, 0, r.err);
      assert.match(r.out, /\*\tHEAD:refs\/heads\/dry\t\[new branch\]/);
      assert.match(r.out, /^Done$/m);
      assert.equal(remoteSha('refs/heads/dry'), null, `${flag}: nothing published`);
      assert.throws(() => git(f.ws, 'rev-parse', '--verify', '-q', 'refs/remotes/origin/dry'));
    }
  });
});

test('exact push: --force-with-lease uses git\'s own tracking-ref lease', { skip: process.platform === 'win32' }, async () => {
  await withBrokeredShim(async ({ f, push, remoteSha }) => {
    assert.equal((await push('-u', 'origin', 'HEAD')).code, 0);
    git(f.ws, 'commit', '-q', '--amend', '-m', 'rewritten');
    const ok = await push('--force-with-lease');
    assert.equal(ok.code, 0, ok.err);
    assert.equal(remoteSha('refs/heads/feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
    // Someone else moves the remote branch: the lease (our stale tracking ref) must refuse.
    git(f.ws, 'push', '-q', '--force', f.bare, 'main:refs/heads/feat/x');
    git(f.ws, 'update-ref', 'refs/remotes/origin/feat/x', git(f.ws, 'rev-parse', 'HEAD'));
    git(f.ws, 'commit', '-q', '--amend', '-m', 'again');
    const stale = await push('--force-with-lease');
    assert.notEqual(stale.code, 0);
    assert.match(stale.err, /stale info/);
    assert.equal(remoteSha('refs/heads/feat/x'), git(f.ws, 'rev-parse', 'main'));
  });
});

// ── #449: the documented deny-list is exactly the enforced one ──────────────

test('README and AGENTS.md carry exactly PUSH_DENY_DOCS between the push-deny-list markers', () => {
  for (const file of ['README.md', 'AGENTS.md']) {
    const src = readFileSync(new URL(`./${file}`, import.meta.url), 'utf8');
    const m = /<!-- push-deny-list:begin -->\n([\s\S]*?)\n<!-- push-deny-list:end -->/.exec(src);
    assert.ok(m, `${file} has the markers`);
    assert.deepEqual(m[1].split('\n'), PUSH_DENY_DOCS.map(([, d]) => `- ${d}`), file);
  }
});

test('every documented push deny is enforced', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const denied = (argv, c = pctx, s = scope) => { const d = evaluatePushPolicy(argv, s, c); assert.equal(d.allow, false, argv.join(' ')); return d.reason; };
  const hostDeny = async (setup, extra = {}) => {
    const f = fixture();
    try {
      setup(f);
      const seen = [];
      const r = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD'], workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null, _runner: async (a) => { seen.push(a); return { status: 0 }; }, ...extra });
      assert.equal(r.status, 1);
      assert.equal(seen.length, 0, 'no push ran');
      return r.stderr;
    } finally { rmSync(f.root, { recursive: true, force: true }); }
  };
  const checks = {
    'receive-pack': () => { for (const a of [['push', '--receive-pack=x', 'origin'], ['push', '--exec=x', 'origin'], ['push', '--rec=x', 'origin']]) assert.match(denied(a), /receive-pack|--exec/); },
    signed: () => assert.match(denied(['push', '--signed', 'origin']), /signing/),
    submodules: () => { assert.match(denied(['push', '--recurse-submodules=on-demand', 'origin']), /submodules/); assert.equal(pol(['push', '--recurse-submodules=no', 'origin'], pctx).allow, true); },
    'config-override': () => { for (const k of ['core.sshCommand=x', 'credential.helper=x', 'remote.origin.helper=x', 'url.a.insteadOf=b', 'url.a.pushInsteadOf=b']) assert.match(denied(['-c', k, 'push', 'origin']), /not allowed/); },
    'global-option': () => assert.match(denied(['--git-dir=/x', 'push']), /global option/),
    'not-github': () => { assert.match(denied(['push', 'https://gitlab.com/a/b.git']), /not a github\.com/); assert.match(denied(['push', 'gl']), /does not point/); },
    'no-remote': () => assert.match(denied(['push', 'nosuch']), /no remote named/),
    'outside-workspace': () => assert.match(denied(['push'], { ...pctx, cwd: null }), /outside the job workspace/),
    'push-disabled': () => assert.match(denied(['push'], pctx, { ...scope, pushAllowed: false }), /branch\.push=false/),
    'refspec-cap': () => assert.match(denied(['push', 'origin', ...Array.from({ length: 65 }, (_, i) => `HEAD:x${i}`)]), /too many refspecs/),
    'url-rewrite': async () => assert.match(await hostDeny((f) => git(f.ws, 'config', 'url.https://evil.example/x.git.pushInsteadOf', 'https://github.com/acme/app.git')), /rewrites the push URL/),
    'remote-named-like-url': async () => assert.match(await hostDeny((f) => git(f.ws, 'config', 'remote.https://github.com/o/r.git.url', 'https://evil.example/x.git'), { pushArgs: ['https://github.com/o/r.git', 'HEAD'], trackingRemote: null, remote: 'https://github.com/o/r.git' }), /named like the push URL/),
    'client-cert': async () => {
      // Issue #461: refused by audit, never neutralised with an empty pin (GnuTLS git fails on '').
      assert.match(await hostDeny((f) => git(f.ws, 'config', 'http.sslCert', '/evil/cert')), /client certificate \(http\.sslcert\)/);
      assert.match(await hostDeny((f) => git(f.ws, 'config', 'http.https://github.com/.sslKey', '/evil/key')), /client certificate/);
      assert.match(await hostDeny((f) => git(f.ws, 'config', 'http.sslKeyType', 'ENG')), /client certificate/);
    },
    'protected-force': () => {
      for (const a of [['push', '--force-with-lease', 'origin', 'HEAD:main'], ['push', '-f', 'origin', 'HEAD:master'], ['push', 'origin', '+HEAD:refs/heads/main'], ['push', '--delete', 'origin', 'main'], ['push', '--mirror', 'origin'], ['push', '--force', 'origin', 'main']]) assert.match(denied(a, { ...pctx, cwdBranch: 'main' }), /protected branch/);
      for (const a of [['push', '--force-with-lease', 'origin', 'feat/x'], ['push', '--force-with-lease'], ['push', 'origin', '+HEAD'], ['push', 'origin', 'HEAD:main']]) assert.equal(pol(a, { ...pctx, cwdBranch: 'feat/x' }).allow, true, a.join(' '));
      // A refspec-less push is resolved by git; the pre-push guard judges it exactly (#523).
      for (const a of [['push', '--force'], ['push', '--force', '--tags']]) assert.equal(pol(a, { ...pctx, cwdBranch: 'main' }).allow, true, a.join(' '));
    },
    'remote-helper': async () => {
      assert.match(await hostDeny((f) => git(f.ws, 'config', 'remote.origin.vcs', 'evil')), /remote helper/);
      assert.match(await hostDeny((f) => git(f.ws, 'config', 'remote.origin.receivepack', 'evil')), /receivepack/);
    },
  };
  assert.deepEqual(Object.keys(checks).sort(), PUSH_DENY_DOCS.map(([id]) => id).sort(), 'one enforcement check per documented deny');
  for (const [id] of PUSH_DENY_DOCS) await checks[id]();
});

test('brokered https push: the token comes only from the repo-scoped credential helper; the askpass refuses every prompt (issue #472)', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  try {
    const seen = [];
    const ask = (ap, prompt) => { try { readFileSync(ap); } catch { return 'missing'; } try { return execFileSync(ap, [prompt], { env: { ...process.env, GIT_TOKEN: 'tok' }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }); } catch { return null; } };
    await brokeredAgentPush({ pushArgs: ['origin', 'HEAD'], workspaceDir: f.ws, repo: 'acme/app', _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: 'tok', _runner: async (a, o) => { seen.push({ args: a, env: o.env, asks: ["Username for 'https://github.com': ", "Password for 'https://nano-1@github.com': "].map((p) => ask(o.env.GIT_ASKPASS, p)) }); return { status: 0 }; } });
    const { args, env, asks } = seen[0];
    assert.deepEqual(asks, [null, null]);
    assert.equal(env.NANO_ASKPASS_ONLY, undefined);
    assert.deepEqual(JSON.parse(env.NANO_CRED_SCOPE), { protocol: 'https', host: 'github.com', path: 'acme/app.git' });
    assert.ok(!args.includes('credential.helper='), 'no command-line reset after the scoped helper');
    const pins = envPins(env);
    const nonce = pins.find(([k, v]) => /^url\.https:\/\/nano-[0-9a-f]+@github\.com\/acme\/app\.git\.pushInsteadOf$/.test(k) && v === 'https://github.com/acme/app.git');
    assert.ok(nonce);
    const helperPins = pins.filter(([k]) => /^credential\./.test(k) && /helper$/.test(k));
    assert.deepEqual(helperPins[helperPins.length - 1][0], 'credential.https://github.com/acme/app.git.helper');
    assert.ok(pins.findLastIndex(([k, v]) => k === 'credential.helper' && v === '') < pins.findLastIndex(([k]) => k === 'credential.https://github.com/acme/app.git.helper'));
    assert.deepEqual(pins.findLast(([k]) => k === 'credential.useHttpPath'), ['credential.useHttpPath', 'true']);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('ssh push: the connection gate refuses a remote URL changed after validation (TOCTOU)', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush, runGitAsyncForPush } = await import('./c8ctl-plugin.js');
  const { sshPushGateAllows } = await import('./gh-broker.mjs');
  assert.equal(sshPushGateAllows(['-o', 'SendEnv=GIT_PROTOCOL', 'git@github.com', "git-receive-pack 'acme/app.git'"], 'acme/app'), true);
  assert.equal(sshPushGateAllows(['git@github.com', "git-receive-pack '/acme/app'"], 'acme/app'), true);
  assert.equal(sshPushGateAllows(['git@github.com', "git-receive-pack 'evil/app.git'"], 'acme/app'), false);
  assert.equal(sshPushGateAllows(['git@evil.com', "git-receive-pack 'acme/app.git'"], 'acme/app'), false);
  assert.equal(sshPushGateAllows(['git@github.com', "git-upload-pack 'acme/app.git'"], 'acme/app'), false);
  assert.equal(sshPushGateAllows(['-o', 'ProxyCommand=x', 'git@github.com', "git-receive-pack 'acme/app.git'"], 'acme/app'), false);
  const f = fixture();
  const bin = mkdtempSync(join(tmpdir(), 'fake-ssh-'));
  try {
    const log = join(bin, 'calls');
    writeFileSync(join(bin, 'ssh'), `#!/bin/sh\necho "$@" >> ${log}\nexit 1\n`, { mode: 0o755 });
    const env = { ...process.env, PATH: `${bin}${delimiter}${process.env.PATH}`, GIT_CONFIG_GLOBAL: '/dev/null' };
    const push = (race) => brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, repo: 'acme/app', transport: 'ssh', _hostCa: {}, gitEnv: env, token: null,
      _runner: (args, opts) => { if (race) git(f.ws, 'remote', 'set-url', 'origin', 'git@github.com:evil/app.git'); return runGitAsyncForPush(args, opts); } });
    git(f.ws, 'remote', 'set-url', 'origin', 'git@github.com:acme/app.git');
    await push(false);
    assert.match(readFileSync(log, 'utf8'), /git@github\.com git-receive-pack 'acme\/app\.git'/);
    rmSync(log);
    const r = await push(true);
    assert.notEqual(r.status, 0);
    assert.match(r.stderr, /destination changed after validation/);
    assert.throws(() => readFileSync(log)); // the real ssh never ran
  } finally { rmSync(f.root, { recursive: true, force: true }); rmSync(bin, { recursive: true, force: true }); }
});

test('brokerPushUrlConfig never pins an empty client cert/key (GnuTLS git reads it as a path, issue #461)', { skip: process.platform === 'win32' }, () => {
  const pins = brokerPushUrlConfig('https://nano-abc@github.com/acme/app.git', { hostCaInfo: '/host/ca.pem' });
  const bad = pins.filter(([k]) => /^http\.(.*\.)?ssl(cert|key)$/i.test(k));
  assert.deepEqual(bad, []);
  // The audit helper recognises every client-cert key form, global and per-URL, and nothing else.
  assert.deepEqual(agentClientCertConfig('http.sslcert\nhttp.https://github.com/a.sslkey\nhttp.sslkeytype\nhttp.proxy\nhttp.sslverify\nhttp.proxysslcert\n'),
    ['http.sslcert', 'http.https://github.com/a.sslkey', 'http.sslkeytype']);
  assert.deepEqual(agentClientCertConfig(''), []);
});

test('brokerPushUrlConfig pins http.emptyAuth=true so git 2.56 keeps the nonce user in the askpass prompt', () => {
  const U = 'https://nano-abc@github.com/acme/app.git';
  const pins = brokerPushUrlConfig(U, {});
  assert.deepEqual(pins.find(([k]) => k === 'http.emptyAuth'), ['http.emptyAuth', 'true']);
  assert.deepEqual(pins.find(([k]) => k === `http.${U}.emptyAuth`), [`http.${U}.emptyAuth`, 'true']);
});

test('#505 review: the ssh gate is operation-aware (fetch allows upload-pack, push keeps receive-pack only)', async () => {
  const { sshPushGateAllows, sshPushGateScript } = await import('./gh-broker.mjs');
  assert.equal(sshPushGateAllows(['git@github.com', "git-upload-pack 'acme/app.git'"], 'acme/app', 'git-upload-pack'), true);
  assert.equal(sshPushGateAllows(['git@github.com', "git-receive-pack 'acme/app.git'"], 'acme/app', 'git-upload-pack'), false);
  assert.equal(sshPushGateAllows(['git@github.com', "git-upload-pack 'evil/app.git'"], 'acme/app', 'git-upload-pack'), false);
  assert.equal(sshPushGateAllows(['git@github.com', "git-receive-pack 'acme/app.git'"], 'acme/app', 'bogus'), false);
  assert.match(sshPushGateScript(), /NANO_SSH_GATE_SERVICE/);
});

test('#523: an amended commit force-pushed with --force-with-lease from a single-branch clone reaches the remote', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const { trackWorkBranch, runGit } = await import('./work/git-exec.mjs');
  const f = fixture();
  try {
    // Single-branch clone shape: origin only fetches main.
    git(f.ws, 'config', '--replace-all', 'remote.origin.fetch', '+refs/heads/main:refs/remotes/origin/main');
    assert.equal(trackWorkBranch(runGit, f.ws, process.env, 'feat/x'), true);
    assert.equal(trackWorkBranch(runGit, f.ws, process.env, 'feat/x'), false, 'idempotent');
    // A plain fetch before the work branch exists remotely still succeeds (no exact refspec).
    const fe = spawnSync('git', ['fetch', 'origin'], { cwd: f.ws, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_GLOBAL: f.hostGlobal } });
    assert.equal(fe.status, 0, fe.stderr);
    const push = (pushArgs) => brokeredAgentPush({ pushArgs, workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null });
    let r = await push(['-u', 'origin', 'feat/x']);
    assert.equal(r.status, 0, r.stderr);
    git(f.ws, 'commit', '-q', '--amend', '-m', 'amended');
    const head = git(f.ws, 'rev-parse', 'HEAD').trim();
    r = await push(['--force-with-lease', 'origin', 'feat/x']);
    assert.equal(r.status, 0, r.stderr);
    assert.equal(execFileSync('git', ['--git-dir', f.bare, 'rev-parse', 'refs/heads/feat/x'], { encoding: 'utf8' }).trim(), head, 'the amend reached the remote');
    // A stale lease is refused loudly (non-zero + git's reason), never a silent success.
    git(f.ws, 'update-ref', 'refs/remotes/origin/feat/x', 'HEAD~1');
    git(f.ws, 'commit', '-q', '--amend', '-m', 'again');
    r = await push(['--force-with-lease', 'origin', 'feat/x']);
    assert.notEqual(r.status, 0);
    assert.match(r.stderr, /stale info/);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#523: empty-source deletions and abbreviated force options cannot touch protected branches', () => {
  const c = { ...ctx, cwdBranch: 'feat/x' };
  for (const argv of [
    ['push', 'origin', ':main'], ['push', 'origin', '+:main'], ['push', 'origin', ':refs/heads/master'],
    ['push', '--forc', 'origin', 'main'], ['push', '--force-with=main', 'origin', 'HEAD:main'],
    ['push', '--force-with-l', 'origin', 'HEAD:main'], ['push', '--forc', '--al', 'origin'], ['push', '--mirr', 'origin'], ['push', '--m', 'origin'], ['push', '--mi', 'origin'], ['push', '--a', '--force', 'origin'], ['push', '--fo', 'origin', 'HEAD:main'],
  ]) assert.equal(evaluatePushPolicy(argv, scope, c).allow, false, argv.join(' '));
  assert.equal(evaluatePushPolicy(['push', 'origin', ':feat/x'], scope, c).allow, true);
  assert.equal(evaluatePushPolicy(['push', '--forc', 'origin', 'feat/x'], scope, c).allow, true);
});

test('#523: abbreviated --delete and matching/wildcard refspecs cannot force protected branches; --no-verify is refused', () => {
  const c = { ...ctx, cwdBranch: 'feat/x' };
  for (const argv of [
    ['push', '--del', 'origin', 'main'], ['push', '--dele', 'origin', 'master'],
    ['push', '--force', 'origin', ':'], ['push', 'origin', '+:'],
    ['push', 'origin', '+refs/heads/*:refs/heads/*'], ['push', '--force', 'origin', 'refs/heads/*:refs/heads/*'],
    ['push', '--no-verify', 'origin', 'feat/x'], ['push', '--no-ver', 'origin', 'feat/x'],
  ]) assert.equal(evaluatePushPolicy(argv, scope, c).allow, false, argv.join(' '));
  assert.equal(evaluatePushPolicy(['push', '--del', 'origin', 'feat/x'], scope, c).allow, true);
  assert.equal(evaluatePushPolicy(['push', 'origin', 'refs/heads/*:refs/heads/*'], scope, c).allow, true);
  // Config-resolved destinations are left to the exact pre-push guard: no false positives from an
  // unrelated pull upstream (push.default=current, explicit push mapping, tag-only pushes).
  for (const argv of [['push', '--force-with-lease'], ['push', '--force', '--tags', 'origin'], ['push']]) assert.equal(evaluatePushPolicy(argv, scope, c).allow, true, argv.join(' '));
});

test('#523: protectedRefUpdateViolation refuses deletions and non-fast-forwards of protected refs only', () => {
  const Z = '0'.repeat(40); const A = 'a'.repeat(40); const B = 'b'.repeat(40);
  const ff = (o, n) => o === A && n === B;
  const v = (lines) => protectedRefUpdateViolation(lines, ['main', 'master'], ff);
  assert.equal(v([`(delete) ${Z} refs/heads/main ${A}`]), 'main');
  assert.equal(v([`refs/heads/x ${A} refs/heads/master ${B}`]), 'master', 'non-ff');
  assert.equal(v([`refs/heads/x ${B} refs/heads/main ${A}`]), null, 'fast-forward');
  assert.equal(v([`refs/heads/x ${B} refs/heads/main ${Z}`]), null, 'creation');
  assert.equal(v([`refs/heads/x ${A} refs/heads/feat/x ${B}`, `(delete) ${Z} refs/tags/main ${A}`]), null, 'unprotected / tags');
  assert.equal(protectedRefUpdateViolation([`refs/heads/x ${A} refs/heads/main ${B}`], ['main'], () => false), 'main', 'unknown ancestry fails closed');
});

test('#523: the pre-push guard refuses config-resolved protected deletions and forced updates on a real push', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  try {
    const push = (pushArgs) => brokeredAgentPush({ protectedBranches: ['main'], pushArgs, workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null });
    const mainSha = () => execFileSync('git', ['--git-dir', f.bare, 'rev-parse', 'refs/heads/main'], { encoding: 'utf8' }).trim();
    const before = mainSha();
    git(f.ws, 'branch', '-q', '-D', 'main');
    // --prune with a wildcard deletes remote main when no local main exists.
    let r = await push(['--prune', 'origin', 'refs/heads/*:refs/heads/*']);
    assert.notEqual(r.status, 0); assert.match(r.stderr, /protected branch 'main'/);
    // A configured empty-source refspec deletes without any force flag.
    git(f.ws, 'config', 'remote.origin.push', ':refs/heads/main');
    r = await push(['origin']);
    assert.notEqual(r.status, 0); assert.match(r.stderr, /protected branch 'main'/);
    // A configured '+' refspec forcing an unrelated commit over main.
    git(f.ws, 'config', '--replace-all', 'remote.origin.push', '+refs/heads/feat/x:refs/heads/main');
    git(f.ws, 'commit', '-q', '--amend', '-m', 'diverge');
    git(f.ws, 'checkout', '-q', '--orphan', 'other'); git(f.ws, 'commit', '-q', '-m', 'orphan');
    git(f.ws, 'checkout', '-q', 'feat/x');
    git(f.ws, 'config', '--replace-all', 'remote.origin.push', '+refs/heads/other:refs/heads/main');
    r = await push(['origin']);
    assert.notEqual(r.status, 0); assert.match(r.stderr, /protected branch 'main'/);
    // A replacement ref grafting the orphan onto main must not fool the ancestry check.
    const otherSha = git(f.ws, 'rev-parse', 'other').trim();
    git(f.ws, 'replace', '--graft', 'other', before);
    r = await push(['origin']);
    assert.notEqual(r.status, 0); assert.match(r.stderr, /protected branch 'main'/);
    git(f.ws, 'replace', '-d', otherSha);
    // remote.origin.mirror=true forces and deletes without a flag.
    git(f.ws, 'config', '--unset-all', 'remote.origin.push');
    git(f.ws, 'config', 'remote.origin.mirror', 'true');
    r = await push(['origin']);
    assert.notEqual(r.status, 0); assert.match(r.stderr, /sets mirror/);
    assert.equal(mainSha(), before, 'remote main untouched');
    // The job's own branch still force-pushes (push.default=current, unrelated upstream = main).
    // mirror=false is explicitly disabled: not refused.
    git(f.ws, 'config', 'remote.origin.mirror', 'false');
    r = await push(['origin', 'feat/x']);
    assert.doesNotMatch(r.stderr, /sets mirror/);
    git(f.ws, 'config', '--unset', 'remote.origin.mirror');
    git(f.ws, 'config', 'push.default', 'current');
    git(f.ws, 'config', 'branch.feat/x.remote', 'origin'); git(f.ws, 'config', 'branch.feat/x.merge', 'refs/heads/main');
    r = await push(['--force', 'origin']);
    assert.equal(r.status, 0, r.stderr);
    assert.equal(mainSha(), before);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#523: force applies only to the ref being force-updated (tag pushes, leases on other refs)', () => {
  const onMain = { ...ctx, cwdBranch: 'main' };
  const c = { ...ctx, cwdBranch: 'feat/x' };
  for (const [argv, cx] of [
    [['push', '--force', '--tags', 'origin'], onMain], [['push', '--force', 'origin', '--tags'], onMain],
    [['push', '-f', 'origin', 'refs/tags/v1'], onMain], [['push', '--force', 'origin', 'v1.0:refs/tags/v1.0'], onMain],
    [['push', '--force-with-lease'], onMain], [['push', 'origin', '+refs/tags/v1:refs/tags/v1'], onMain],
    [['push', '--force-with-lease=feat/x', 'origin', 'feat/x', 'main'], c],
    [['push', '--force-with-lease=feat/x:abc123', 'origin', 'feat/x', 'HEAD:main'], c],
    [['push', '--force-with-lease=refs/heads/feat/x', 'origin', '+feat/x', 'main'], c],
  ]) assert.equal(evaluatePushPolicy(argv, scope, cx).allow, true, argv.join(' '));
  for (const argv of [
    ['push', '--force-with-lease=main', 'origin', 'feat/x', 'main'], ['push', '--force-with-lease=feat/x', 'origin', 'feat/x', '+main'],
    ['push', '--force-with-lease=feat/x', '--force', 'origin', 'feat/x', 'main'], ['push', '--force-with-lease', 'origin', 'feat/x', 'main'],
  ]) assert.equal(evaluatePushPolicy(argv, scope, c).allow, false, argv.join(' '));
});

test('#523: real pushes — tag from main and fast-forward beside a lease pass; non-ff to a protected branch is refused', { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  try {
    const push = (pushArgs) => brokeredAgentPush({ protectedBranches: ['main'], pushArgs, workspaceDir: f.ws, _remoteUrl: `file://${f.bare}`, _hostCa: {}, gitEnv: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null' }, token: null });
    const remote = (ref) => execFileSync('git', ['--git-dir', f.bare, 'rev-parse', ref], { encoding: 'utf8' }).trim();
    const before = remote('refs/heads/main');
    // Tag-only push while on main.
    git(f.ws, 'checkout', '-q', 'main'); git(f.ws, 'tag', 'v1');
    let r = await push(['--force', 'origin', '--tags']);
    assert.equal(r.status, 0, r.stderr); assert.equal(remote('refs/tags/v1'), before);
    // Fast-forward of main alongside a lease force-push of the work branch.
    git(f.ws, 'commit', '-q', '--allow-empty', '-m', 'ff');
    const ff = git(f.ws, 'rev-parse', 'HEAD').trim();
    git(f.ws, 'checkout', '-q', 'feat/x'); git(f.ws, 'commit', '-q', '--allow-empty', '-m', 'work');
    r = await push(['--force-with-lease=feat/x', 'origin', 'feat/x', 'main']);
    assert.equal(r.status, 0, r.stderr); assert.equal(remote('refs/heads/main'), ff);
    // A real non-fast-forward of main (lease names another ref) is refused by the guard.
    git(f.ws, 'checkout', '-q', 'main'); git(f.ws, 'reset', '-q', '--hard', before); git(f.ws, 'commit', '-q', '--allow-empty', '-m', 'diverge');
    git(f.ws, 'checkout', '-q', 'feat/x');
    r = await push(['--force-with-lease=feat/x', 'origin', 'feat/x', '+main']);
    assert.notEqual(r.status, 0);
    r = await push(['origin', 'feat/x', 'main']);
    assert.notEqual(r.status, 0);
    assert.equal(remote('refs/heads/main'), ff, 'remote main untouched');
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#523 r9: qualified protected names and push-option values', () => {
  const c = { ...ctx, cwdBranch: 'feat/x' };
  const q = { ...scope, protectedBranches: ['refs/heads/develop'] };
  assert.equal(evaluatePushPolicy(['push', 'origin', ':develop'], q, c).allow, false);
  assert.equal(evaluatePushPolicy(['push', '--force', 'origin', 'HEAD:refs/heads/develop'], q, c).allow, false);
  assert.equal(protectedRefUpdateViolation(['refs/heads/x 0000000000000000000000000000000000000000 refs/heads/develop aaaa'], ['refs/heads/develop'], () => true), 'develop');
  for (const argv of [['push', '-o', '--force', 'origin', 'HEAD:main'], ['push', '--push-option', '--no-verify', 'origin', 'feat/x'], ['push', '-o', '--mirror', 'origin', 'feat/x'], ['push', '--push-option', '-f', 'origin', 'HEAD:main']]) {
    assert.equal(evaluatePushPolicy(argv, scope, c).allow, true, argv.join(' '));
  }
});

test('#537: --push-option=VALUE / -oVALUE single-token forms keep the value as data', () => {
  const c = { ...ctx, cwdBranch: 'feat/x' };
  for (const argv of [['push', '--push-option=--force', 'origin', 'HEAD:main'], ['push', '--push-option=--no-verify', 'origin', 'feat/x'], ['push', '--push-option=--mirror', 'origin', 'feat/x'], ['push', '--push-option=-f', 'origin', 'HEAD:main'], ['push', '--push-option=--receive-pack=x', 'origin', 'feat/x'], ['push', '-o--force', 'origin', 'HEAD:main'], ['push', '--push-opt=--force', 'origin', 'HEAD:main']]) {
    const r = evaluatePushPolicy(argv, scope, c);
    assert.equal(r.allow, true, `${argv.join(' ')}: ${r.reason}`);
  }
  // a real force after a push-option value is still seen
  assert.equal(evaluatePushPolicy(['push', '--push-option=x', '--force', 'origin', 'HEAD:main'], scope, c).allow, false);
});

test('issue #518: the credential helper reads the token from a 0600 file, never the environment', async () => {
  const { brokerCredentialHelperScript } = await import('./gh-broker.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'nano-518-'));
  try {
    const helper = join(dir, 'cred.cjs');
    writeFileSync(helper, brokerCredentialHelperScript());
    const tokenFile = join(dir, 'token');
    writeFileSync(tokenFile, 'filetok', { mode: 0o600 });
    const scope = { protocol: 'https', host: 'github.com', path: 'o/r.git' };
    const run = (env) => execFileSync(process.execPath, [helper, 'get'], { input: 'protocol=https\nhost=github.com\npath=o/r.git\n\n', env: { PATH: process.env.PATH, NANO_CRED_SCOPE: JSON.stringify(scope), ...env }, encoding: 'utf8', stdio: ['pipe', 'pipe', 'pipe'] });
    assert.match(run({ NANO_CRED_TOKEN_FILE: tokenFile }), /password=filetok/);
    assert.equal(run({ GIT_TOKEN: 'envtok' }), '');
    const src = readFileSync(new URL('./work/finalize.mjs', import.meta.url), 'utf8');
    assert.doesNotMatch(src, /pushEnv\.GIT_TOKEN\s*=/);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('issue #518 r1: the push child env drops inherited credential names and token-valued aliases', async () => {
  const { scrubPushChildEnv } = await import('./work/finalize.mjs');
  const tok = ['tk', 'secretvalue123'].join('-');
  const env = { PATH: '/bin', GITHUB_TOKEN: 'other', GH_TOKEN: 'x', GH_ENTERPRISE_TOKEN: 'y', MY_AUTH_REF: tok, NOTE: `Bearer ${tok}`, KEEP: 'ok' };
  scrubPushChildEnv(env, tok);
  assert.deepEqual(env, { PATH: '/bin', KEEP: 'ok' });
  const env2 = { GIT_TOKEN: 'a', KEEP: 'ok' };
  scrubPushChildEnv(env2, '');
  assert.deepEqual(env2, { KEEP: 'ok' });
});

test('issue #518 r2: token-bearing GIT_CONFIG pairs move to a private include file; the counted env stays consistent', async () => {
  const { scrubPushChildEnv } = await import('./work/finalize.mjs');
  const tok = ['tk', 'urltoken987'].join('-');
  const dir = mkdtempSync(join(tmpdir(), 'nano-518b-'));
  try {
    const raw = `https://x:${tok}@github.com/acme/app.git`;
    const mk = () => ({ GIT_CONFIG_COUNT: '3', GIT_CONFIG_KEY_0: 'core.hooksPath', GIT_CONFIG_VALUE_0: '/dev/null', GIT_CONFIG_KEY_1: 'url.https://github.com/acme/app.git.insteadOf', GIT_CONFIG_VALUE_1: raw, GIT_CONFIG_KEY_2: `url.${raw}.x`, GIT_CONFIG_VALUE_2: 'y', KEEP: 'ok' });
    const env = mk();
    scrubPushChildEnv(env, tok, { privateDir: dir });
    assert.equal(env.GIT_CONFIG_COUNT, '2');
    assert.equal(env.GIT_CONFIG_KEY_0, 'core.hooksPath');
    assert.equal(env.GIT_CONFIG_KEY_1, 'include.path');
    assert.ok(!Object.values(env).some((v) => String(v).includes(tok)));
    assert.ok(!Object.keys(env).some((k) => k.includes(tok)));
    // git accepts the env and sees the moved rewrite through the include.
    const out = execFileSync('git', ['config', '--get-regexp', '^url\\.https://github\\.com/acme'], { env: { PATH: process.env.PATH, HOME: dir, GIT_CONFIG_NOSYSTEM: '1', ...env }, encoding: 'utf8' });
    assert.match(out, /insteadof https:\/\/x:/);
    // Without a private dir the pairs are dropped but the counted env stays dense.
    const env2 = mk();
    scrubPushChildEnv(env2, tok);
    assert.deepEqual(env2, { GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'core.hooksPath', GIT_CONFIG_VALUE_0: '/dev/null', KEEP: 'ok' });
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('issue #518 r2: a brokered gh-cache auth failure rebinds the fresh token in the file, never the env, and cleans up', async () => {
  const { brokeredAgentPush } = await import('./work/finalize.mjs');
  const { setGhAuthTokenReader, resetGhAuthTokenReader, invalidateGhAuthToken } = await import('./work/gh-auth.mjs');
  const oldTok = ['old', 'tok', '111'].join('-'); const freshTok = ['fresh', 'tok', '222'].join('-');
  const ws = mkdtempSync(join(tmpdir(), 'nano-518c-'));
  execFileSync('git', ['init', '-q', ws]);
  execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', 'https://github.com/acme/app.git']);
  setGhAuthTokenReader(() => freshTok);
  const seen = [];
  try {
    await brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: ws, gitEnv: { PATH: process.env.PATH, GITHUB_TOKEN: oldTok }, token: oldTok, credentialSource: 'gh-cache', _remoteUrl: 'https://github.com/acme/app.git', _hostCa: {},
      _runner: async (args, opts) => {
        const file = opts.env.NANO_CRED_TOKEN_FILE;
        seen.push({ env: { ...opts.env }, file, tok: readFileSync(file, 'utf8') });
        return seen.length === 1 ? { status: 128, stdout: '', stderr: 'remote: Invalid username or password.\nfatal: Authentication failed for https://github.com/acme/app.git/\n' } : { status: 0, stdout: '', stderr: '' };
      } });
    assert.equal(seen.length, 2, 'retried once');
    assert.equal(seen[0].tok, oldTok);
    assert.equal(seen[1].tok, freshTok);
    assert.equal(seen[0].file, seen[1].file);
    for (const s of seen) for (const t of [oldTok, freshTok]) assert.ok(!Object.entries(s.env).some(([k, v]) => k.includes(t) || String(v).includes(t)), 'no token in the push child env');
    assert.throws(() => readFileSync(seen[0].file), /ENOENT/, 'credential dir removed');
  } finally { resetGhAuthTokenReader(); invalidateGhAuthToken?.(); rmSync(ws, { recursive: true, force: true }); }
});

test('push policy: --end-of-options ends the options like `--`, and is forwarded as `--` (issue #630)', () => {
  const d = pol(['push', '-q', '--end-of-options', 'origin', '--delete']);
  assert.equal(d.allow, true, d.reason);
  assert.equal(d.remote, 'origin');
  assert.deepEqual(d.pushArgs, ['-q', '--', 'origin', '--delete']); // `--delete` is a refspec here, not an option
  assert.deepEqual(d.branches, ['--delete']);
  assert.deepEqual(pol(['push', '-o', '--end-of-options', 'origin', 'feat/x']).pushArgs, ['-o', '--end-of-options', 'origin', 'feat/x']); // a value
  assert.equal(pol(['push', '--end-of-options', 'https://example.com/a/b.git', 'x']).allow, false);
});
