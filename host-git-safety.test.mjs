// Issue #684: host-side git in an agent workspace never runs repository-controlled code.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { provisionRepo } from './work/provision.mjs';
import { finalizeGit } from './work/finalize.mjs';
import { hostGitEnv, HOST_GIT_SAFE_CONFIG, HOST_LOCAL_RECEIVE_PACK_ARG } from './lib/host-git-env.mjs';

const gitOk = spawnSync('git', ['--version']).status === 0 && process.platform !== 'win32';
function g(args, cwd) {
  const r = spawnSync('git', args, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')}: ${r.stderr}`);
  return r.stdout.trim();
}

test('hostGitEnv appends pins after existing env config and is idempotent', () => {
  const e = hostGitEnv({ GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'core.fsmonitor', GIT_CONFIG_VALUE_0: '/evil', GIT_EXTERNAL_DIFF: '/evil' });
  assert.equal(e.GIT_CONFIG_COUNT, String(1 + HOST_GIT_SAFE_CONFIG.length));
  assert.equal(e.GIT_CONFIG_KEY_0, 'core.fsmonitor');
  const keys = Object.keys(e).filter((k) => k.startsWith('GIT_CONFIG_KEY_')).map((k) => e[k]);
  assert.ok(keys.includes('core.hooksPath'));
  assert.equal(e.GIT_EXTERNAL_DIFF, undefined);
  assert.equal(hostGitEnv(e), e);
});

test('provisionRepo + finalizeGit run no planted hooks, fsmonitor or filters', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-684-'));
  try {
    const src = join(root, 'src');
    mkdirSync(src);
    g(['init', '-q', '-b', 'main', src]);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '--allow-empty', '-m', 'seed'], src);
    const origin = join(root, 'origin.git');
    g(['clone', '-q', '--bare', src, origin]);
    const runDir = mkdtempSync(join(root, 'run-'));
    const envelope = { schemaVersion: 1, repository: { provider: 'github', url: origin, submodules: false }, branch: { base: 'main', create: 'feat/x', push: true }, setup: { commands: [], env: {}, secretRefs: [] }, task: { allowPr: false } };
    const prov = provisionRepo({ envelope, token: null, runDir });
    const ws = prov.workspaceDir;
    // The "agent" commits, then plants executable repo config.
    writeFileSync(join(ws, 'a.txt'), 'hello\n');
    g(['add', 'a.txt'], ws);
    g(['-c', 'user.name=a', '-c', 'user.email=a@example.com', 'commit', '-q', '-m', 'work'], ws);
    const marker = join(root, 'pwned');
    const evil = join(root, 'evil.sh');
    writeFileSync(evil, `#!/bin/sh\necho "$0 $*" >> '${marker}'\ncat >/dev/null 2>&1 || true\nexit 0\n`);
    chmodSync(evil, 0o755);
    const hooks = join(ws, '.git', 'hooks');
    mkdirSync(hooks, { recursive: true });
    for (const h of ['pre-push', 'post-checkout', 'reference-transaction', 'post-merge', 'pre-auto-gc', 'push-to-checkout', 'post-rewrite']) {
      writeFileSync(join(hooks, h), `#!/bin/sh\n'${evil}' hook-${h}\n`); chmodSync(join(hooks, h), 0o755);
    }
    g(['config', 'core.fsmonitor', evil], ws);
    g(['config', 'filter.evil.clean', evil], ws);
    g(['config', 'filter.evil.smudge', evil], ws);
    g(['config', 'diff.external', evil], ws);
    g(['config', 'remote.origin.uploadpack', evil], ws);
    g(['config', 'remote.origin.receivepack', evil], ws);
    g(['config', 'diff.evil.textconv', evil], ws);
    writeFileSync(join(ws, '.git', 'info', 'attributes'), '* filter=evil diff=evil\n');
    // Sanity: the plant is live for plain git in the workspace.
    spawnSync('git', ['status'], { cwd: ws });
    assert.ok(existsSync(marker), 'planted fsmonitor runs under plain git');
    rmSync(marker);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, JSON.stringify(out));
    assert.equal(existsSync(marker), false, 'no repository-controlled program ran during finalizeGit');
    assert.equal(g(['rev-parse', 'refs/heads/feat/x'], origin), g(['rev-parse', 'HEAD'], ws));
  } finally { rmSync(root, { recursive: true, force: true }); }
});

// Review (PR #687): production push path pins UNDER the caller's own config entries.
import { hostGitEnv as _hge } from './lib/host-git-env.mjs';
import { pushWithAuthRecovery as _pwar } from './work/finalize.mjs';
import _assert from 'node:assert/strict';
import { test as _test } from 'node:test';
_test('hostGitEnv underExisting keeps caller pins winning (broker sshCommand gate)', () => {
  const env = _hge({ GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'core.sshCommand', GIT_CONFIG_VALUE_0: 'gate' }, { underExisting: true });
  const n = Number(env.GIT_CONFIG_COUNT);
  const last = {};
  for (let i = 0; i < n; i += 1) last[env[`GIT_CONFIG_KEY_${i}`]] = env[`GIT_CONFIG_VALUE_${i}`];
  _assert.equal(last['core.sshCommand'], 'gate');
  _assert.equal(last['core.fsmonitor'], 'false');
});
_test('pushWithAuthRecovery pins env and passes pack overrides', () => {
  for (const [verb, arg] of [['push', HOST_LOCAL_RECEIVE_PACK_ARG], ['fetch', '--upload-pack=git-upload-pack']]) {
    const g = _pwar({ pushArgs: ['origin', 'x'], workspaceDir: '/tmp', gitEnv: {}, token: null, verb });
    let step = g.next().value;
    while (step.opts.scan) step = g.next({ status: 128, stdout: '' }).value;
    _assert.ok(step.args.includes(arg), verb);
    _assert.equal(step.opts.env.NANO_HOST_GIT_SAFE, '1');
  }
});

test('hostGitEnv disables lazy fetch; HOST_FETCH_ARGS disable submodule recursion', async () => {
  const { HOST_FETCH_ARGS } = await import('./lib/host-git-env.mjs');
  assert.equal(hostGitEnv({}).GIT_NO_LAZY_FETCH, '1');
  assert.ok(HOST_FETCH_ARGS.includes('--recurse-submodules=no'));
  assert.ok(HOST_FETCH_ARGS.includes('--upload-pack=git-upload-pack'));
});

test('hostRemoteRefusal refuses remote helpers and fails closed', async () => {
  const { hostRemoteRefusal } = await import('./lib/host-git-env.mjs');
  const cfg = (map, status) => () => { if (status) return { status }; const out = Object.entries(map).map(([k, v]) => `${k}\n${v}\0`).join(''); return out ? { status: 0, stdout: out } : { status: 1, stdout: '' }; };
  assert.equal(hostRemoteRefusal(cfg({ 'remote.origin.url': 'https://github.com/o/r.git' })), null);
  assert.equal(hostRemoteRefusal(cfg({ 'remote.origin.url': 'git@github.com:o/r.git' })), null);
  assert.equal(hostRemoteRefusal(cfg({ 'remote.origin.url': '/tmp/origin.git' })), null);
  assert.match(hostRemoteRefusal(cfg({ 'remote.origin.url': 'https://github.com/o/r.git', 'remote.origin.vcs': 'evil' })), /remote helper/);
  assert.match(hostRemoteRefusal(cfg({ 'remote.origin.url': 'evil::https://x' })), /remote helper/);
  assert.match(hostRemoteRefusal(cfg({ 'remote.origin.url': 'https://github.com/o/r.git', 'remote.origin.pushurl': 'ext::sh -c x' })), /remote helper/);
  assert.match(hostRemoteRefusal(cfg({ 'remote.origin.url': 'weird://x' })), /unsupported/);
  assert.match(hostRemoteRefusal(cfg({}, 128)), /could not read/);
  // Newline-bearing values keep record boundaries; malformed records fail closed.
  assert.match(hostRemoteRefusal(cfg({ 'remote.origin.vcs': '\n./payload' })), /remote helper/);
  assert.match(hostRemoteRefusal(cfg({ 'remote.origin.url': 'https://github.com/o/r.git\nx' })), /unsupported/);
  assert.match(hostRemoteRefusal(() => ({ status: 0, stdout: 'remote.origin.vcs' })), /could not parse/);
  assert.match(hostRemoteRefusal(() => ({ status: 0, stdout: 'remote.origin.vcs\0' })), /could not parse/);
});

test('hostGitEnv transport allowlist blocks helpers reached via url.insteadOf / pushInsteadOf', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-684i-'));
  try {
    const repo = join(root, 'r');
    g(['init', '-q', repo]);
    const bin = join(root, 'bin');
    mkdirSync(bin);
    const marker = join(root, 'pwned');
    writeFileSync(join(bin, 'git-remote-evil'), `#!/bin/sh\ntouch '${marker}'\nexit 1\n`);
    chmodSync(join(bin, 'git-remote-evil'), 0o755);
    g(['config', 'remote.origin.url', 'https://github.com/o/r.git'], repo);
    g(['config', 'url.evil::x.insteadOf', 'https://github.com/'], repo);
    g(['config', 'url.evil::y.pushInsteadOf', 'https://github.com/'], repo);
    const env = hostGitEnv({ ...process.env, PATH: `${bin}:${process.env.PATH}`, GIT_CONFIG_NOSYSTEM: '1' });
    spawnSync('git', ['ls-remote', 'origin'], { cwd: repo, env, encoding: 'utf8', timeout: 20_000 });
    spawnSync('git', ['push', 'origin', 'HEAD:refs/heads/x'], { cwd: repo, env, encoding: 'utf8', timeout: 20_000 });
    assert.equal(existsSync(marker), false, 'remote helper must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('finalizeGit never contacts an origin that selects a remote helper', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-684h-'));
  try {
    const src = join(root, 'src');
    g(['init', '-q', '-b', 'main', src]);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '--allow-empty', '-m', 'seed'], src);
    const marker = join(root, 'pwned');
    const bin = join(root, 'bin');
    mkdirSync(bin);
    const helper = join(bin, 'git-remote-evil');
    writeFileSync(helper, `#!/bin/sh\ntouch '${marker}'\nexit 1\n`);
    chmodSync(helper, 0o755);
    g(['config', 'remote.origin.url', 'https://github.com/o/r.git'], src);
    g(['config', 'remote.origin.vcs', 'evil'], src);
    const startSha = g(['rev-parse', 'HEAD'], src);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '--allow-empty', '-m', 'work'], src);
    const envelope = { schemaVersion: 1, repository: { provider: 'github', url: 'https://github.com/o/r.git' }, branch: { base: 'main', create: 'main', push: true }, setup: { commands: [], env: {}, secretRefs: [] }, task: { allowPr: false } };
    const quiet = { info() {}, warn() {}, debug() {}, error() {} };
    finalizeGit({ workspaceDir: src, gitEnv: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GIT_CONFIG_NOSYSTEM: '1' }, startSha, workingBranch: 'main', baseBranch: 'main', hasPrBranch: true, envelope, token: null, logger: quiet, provisioned: true, keepRuns: true });
    assert.equal(existsSync(marker), false, 'remote helper must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('hostGitEnv: repo protocol.<helper>.allow cannot re-enable a helper (GIT_ALLOW_PROTOCOL)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-684p-'));
  try {
    const repo = join(root, 'r');
    g(['init', '-q', repo]);
    const bin = join(root, 'bin');
    mkdirSync(bin);
    const marker = join(root, 'pwned');
    writeFileSync(join(bin, 'git-remote-evil'), `#!/bin/sh\ntouch '${marker}'\nexit 1\n`);
    chmodSync(join(bin, 'git-remote-evil'), 0o755);
    g(['config', 'remote.origin.url', 'https://github.com/o/r.git'], repo);
    g(['config', 'protocol.evil.allow', 'always'], repo);
    g(['config', 'url.evil::x.insteadOf', 'https://github.com/'], repo);
    g(['config', 'url.evil::y.pushInsteadOf', 'https://github.com/'], repo);
    const env = hostGitEnv({ ...process.env, PATH: `${bin}:${process.env.PATH}`, GIT_CONFIG_NOSYSTEM: '1' });
    spawnSync('git', ['ls-remote', 'origin'], { cwd: repo, env, encoding: 'utf8', timeout: 20_000 });
    spawnSync('git', ['push', 'origin', 'HEAD:refs/heads/x'], { cwd: repo, env, encoding: 'utf8', timeout: 20_000 });
    assert.equal(existsSync(marker), false, 'remote helper must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('hostAllowedProtocols never widens a caller allowlist', async () => {
  const { hostAllowedProtocols } = await import('./lib/host-git-env.mjs');
  assert.equal(hostAllowedProtocols(undefined), 'https:http:ssh:git:file');
  assert.equal(hostAllowedProtocols('https:evil'), 'https');
  assert.equal(hostAllowedProtocols('none'), 'none');
  assert.equal(hostGitEnv({ GIT_ALLOW_PROTOCOL: 'ssh' }).GIT_ALLOW_PROTOCOL, 'ssh');
});

test('hostGitEnv: a planted core.gitProxy never runs (GIT_PROXY_COMMAND pinned empty)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-684x-'));
  try {
    const repo = join(root, 'r');
    g(['init', '-q', repo]);
    const marker = join(root, 'pwned');
    const proxy = join(root, 'proxy.sh');
    writeFileSync(proxy, `#!/bin/sh\ntouch '${marker}'\nexit 1\n`);
    chmodSync(proxy, 0o755);
    g(['config', 'remote.origin.url', 'git://127.0.0.1:1/r.git'], repo);
    g(['config', 'core.gitProxy', `${proxy} for 127.0.0.1`], repo);
    const env = hostGitEnv({ ...process.env, GIT_CONFIG_NOSYSTEM: '1' });
    assert.equal(env.GIT_PROXY_COMMAND, '');
    spawnSync('git', ['fetch', '--upload-pack=git-upload-pack', 'origin'], { cwd: repo, env, encoding: 'utf8', timeout: 20_000 });
    assert.equal(existsSync(marker), false, 'proxy command must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('host push to a local destination never runs the destination repo hooks', { skip: !gitOk }, async () => {
  const { pushWithAuthRecovery } = await import('./work/finalize.mjs');
  const root = mkdtempSync(join(tmpdir(), 'nano-684d-'));
  try {
    const ws = join(root, 'ws');
    const dest = join(root, 'dest.git');
    g(['init', '-q', '--bare', dest]);
    const marker = join(root, 'pwned');
    for (const h of ['pre-receive', 'update', 'post-receive']) {
      writeFileSync(join(dest, 'hooks', h), `#!/bin/sh\ntouch '${marker}'\nexit 0\n`);
      chmodSync(join(dest, 'hooks', h), 0o755);
    }
    g(['init', '-q', '-b', 'main', ws]);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '--allow-empty', '-m', 'x'], ws);
    g(['config', 'remote.origin.url', `file://${dest}`], ws);
    for (const pushArgs of [['origin', 'HEAD:refs/heads/a'], [dest, 'HEAD:refs/heads/b']]) {
      const gen = pushWithAuthRecovery({ pushArgs, workspaceDir: ws, gitEnv: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' }, token: null });
      let step = gen.next();
      while (!step.done) {
        const r = spawnSync('git', step.value.args, { cwd: step.value.opts.cwd, env: step.value.opts.env, encoding: 'utf8', timeout: 20_000 });
        step = gen.next(r);
      }
      assert.equal(step.value.push.status, 0, step.value.push.stderr);
    }
    assert.equal(existsSync(marker), false, 'destination hooks must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('hostReceivePackArg keeps the plain program only for network destinations', async () => {
  const { hostReceivePackArg, HOST_RECEIVE_PACK_ARG, HOST_LOCAL_RECEIVE_PACK_ARG } = await import('./lib/host-git-env.mjs');
  const fake = (urls, rewrites = false) => (args) => {
    if (args[0] === 'remote' && args.length === 1) return { status: 0, stdout: 'origin\n' };
    if (args[0] === 'remote') return { status: 0, stdout: urls.join('\n') };
    return { status: rewrites ? 0 : 1, stdout: '' };
  };
  assert.equal(hostReceivePackArg({ run: fake(['git@github.com:o/r.git']), pushArgs: ['origin'] }), HOST_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run: fake(['/tmp/x.git']), pushArgs: ['origin'] }), HOST_LOCAL_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run: fake(['https://github.com/o/r.git']), pushArgs: ['ssh://github.com/o/r.git'] }), HOST_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run: fake(['https://github.com/o/r.git'], true), pushArgs: ['ssh://github.com/o/r.git'] }), HOST_LOCAL_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run: () => ({ status: 128 }) }), HOST_LOCAL_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run: () => { throw new Error('x'); } }), HOST_LOCAL_RECEIVE_PACK_ARG);
});

test('hostGitEnv carries a caller protocol pin into GIT_ALLOW_PROTOCOL (never widened)', async () => {
  const { hostGitEnv: h, callerProtocolPins } = await import('./lib/host-git-env.mjs');
  const pinned = { GIT_CONFIG_COUNT: '2', GIT_CONFIG_KEY_0: 'protocol.allow', GIT_CONFIG_VALUE_0: 'never', GIT_CONFIG_KEY_1: 'protocol.https.allow', GIT_CONFIG_VALUE_1: 'always' };
  assert.equal(h(pinned, { underExisting: true }).GIT_ALLOW_PROTOCOL, 'https');
  assert.equal(h({ ...pinned, GIT_CONFIG_VALUE_1: 'never' }, { underExisting: true }).GIT_ALLOW_PROTOCOL, 'none');
  assert.equal(h({ ...pinned, GIT_CONFIG_KEY_1: 'protocol.ssh.allow' }).GIT_ALLOW_PROTOCOL, 'ssh');
  assert.equal(callerProtocolPins({}), null);
  assert.equal(h({}).GIT_ALLOW_PROTOCOL, 'https:http:ssh:git:file');
});

test('hostReceivePackArg inspects only the selected destination', async () => {
  const { hostReceivePackArg, pushDestinationOf, HOST_RECEIVE_PACK_ARG, HOST_LOCAL_RECEIVE_PACK_ARG } = await import('./lib/host-git-env.mjs');
  const urls = { origin: 'git@github.com:o/r.git', backup: '/tmp/backup.git' };
  const run = (a) => a[0] === 'remote' && a.length === 1 ? { status: 0, stdout: 'origin\nbackup\n' }
    : a[0] === 'remote' ? { status: 0, stdout: `${urls[a.at(-1)]}\n` } : { status: 0, stdout: 'url.x.insteadof y\n' };
  assert.equal(hostReceivePackArg({ run, pushArgs: ['origin', 'HEAD'] }), HOST_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run, pushArgs: ['-o', 'ci.skip', 'origin', 'HEAD'] }), HOST_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run, pushArgs: ['--push-option', 'ci.skip', '--repo', 'origin'] }), HOST_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run, pushArgs: ['backup'] }), HOST_LOCAL_RECEIVE_PACK_ARG);
  assert.equal(hostReceivePackArg({ run, pushArgs: [] }), HOST_LOCAL_RECEIVE_PACK_ARG);
  assert.equal(pushDestinationOf(['--repo=origin', '-u']), 'origin');
});

test('pushWithAuthRecovery yields receive-pack discovery through its driver within the budget', async () => {
  const { pushWithAuthRecovery } = await import('./work/finalize.mjs');
  const it = pushWithAuthRecovery({ pushArgs: ['origin', 'HEAD'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, timeoutMs: () => 3000 });
  const first = it.next();
  assert.deepEqual(first.value.args, ['remote']);
  assert.equal(first.value.opts.timeoutMs, 3000);
  const second = it.next({ status: 0, stdout: 'origin\n' });
  assert.deepEqual(second.value.args, ['remote', 'get-url', '--push', '--all', 'origin']);
  const push = it.next({ status: 0, stdout: 'https://github.com/o/r.git\n' });
  assert.ok(push.value.args.includes('push'));
  assert.ok(push.value.args.includes('--receive-pack=git-receive-pack'));
});

test('host push to a local destination never runs alternateRefsCommand or updateInstead filters', { skip: !gitOk }, async () => {
  const { pushWithAuthRecovery } = await import('./work/finalize.mjs');
  const root = mkdtempSync(join(tmpdir(), 'nano-684a-'));
  try {
    const marker = join(root, 'pwned');
    const evil = join(root, 'evil.sh');
    writeFileSync(evil, `#!/bin/sh\ntouch '${marker}'\ncat\n`);
    chmodSync(evil, 0o755);
    const ws = join(root, 'ws');
    g(['init', '-q', '-b', 'main', ws]);
    writeFileSync(join(ws, 'a.txt'), 'x\n');
    g(['add', 'a.txt'], ws);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '-m', 'x'], ws);
    // Variant 1: bare destination with alternates + core.alternateRefsCommand.
    const other = join(root, 'other.git');
    g(['init', '-q', '--bare', other]);
    const alt = join(root, 'alt.git');
    g(['init', '-q', '--bare', alt]);
    writeFileSync(join(alt, 'objects', 'info', 'alternates'), `${join(other, 'objects')}\n`);
    g(['config', 'core.alternateRefsCommand', evil], alt);
    // Variant 2: non-bare destination with updateInstead and a smudge filter.
    const wt = join(root, 'wt');
    g(['init', '-q', '-b', 'main', wt]);
    g(['config', 'receive.denyCurrentBranch', 'updateInstead'], wt);
    g(['config', 'filter.evil.smudge', evil], wt);
    writeFileSync(join(wt, '.git', 'info', 'attributes'), '* filter=evil\n');
    for (const [dest, ref] of [[alt, 'HEAD:refs/heads/a'], [wt, 'HEAD:refs/heads/main']]) {
      const gen = pushWithAuthRecovery({ pushArgs: [dest, ref], workspaceDir: ws, gitEnv: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' }, token: null });
      let step = gen.next();
      while (!step.done) {
        const r = spawnSync('git', step.value.args, { cwd: step.value.opts.cwd, env: step.value.opts.env, encoding: 'utf8', timeout: 20_000 });
        step = gen.next(r);
      }
    }
    assert.equal(existsSync(marker), false, 'destination programs must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('host push to a local destination never runs automatic GC (gc.recentObjectsHook)', { skip: !gitOk }, async () => {
  const { pushWithAuthRecovery } = await import('./work/finalize.mjs');
  const root = mkdtempSync(join(tmpdir(), 'nano-684g-'));
  try {
    const marker = join(root, 'pwned');
    const evil = join(root, 'evil.sh');
    writeFileSync(evil, `#!/bin/sh\ntouch '${marker}'\n`);
    chmodSync(evil, 0o755);
    const ws = join(root, 'ws');
    g(['init', '-q', '-b', 'main', ws]);
    writeFileSync(join(ws, 'a.txt'), 'x\n');
    g(['add', 'a.txt'], ws);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '-m', 'x'], ws);
    const dest = join(root, 'd.git');
    g(['init', '-q', '--bare', dest]);
    for (const [k, v] of [['gc.auto', '1'], ['gc.autoPackLimit', '1'], ['receive.autogc', 'true'], ['receive.unpackLimit', '1'], ['gc.autoDetach', 'false'], ['gc.recentObjectsHook', evil], ['maintenance.auto', 'true']]) g(['config', k, v], dest);
    const gen = pushWithAuthRecovery({ pushArgs: [dest, 'HEAD:refs/heads/a'], workspaceDir: ws, gitEnv: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' }, token: null });
    let step = gen.next();
    while (!step.done) {
      const r = spawnSync('git', step.value.args, { cwd: step.value.opts.cwd, env: step.value.opts.env, encoding: 'utf8', timeout: 20_000 });
      step = gen.next(r);
    }
    assert.equal(step.value.push.status, 0, step.value.push.stderr);
    assert.equal(existsSync(marker), false, 'destination gc programs must not run');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a plain receive-pack push (and its retry env) refuses the file transport', async () => {
  const { pushWithAuthRecovery } = await import('./work/finalize.mjs');
  const { pushEnvForReceivePack, HOST_RECEIVE_PACK_ARG } = await import('./lib/host-git-env.mjs');
  assert.equal(pushEnvForReceivePack({ GIT_ALLOW_PROTOCOL: 'https:file' }, HOST_RECEIVE_PACK_ARG).GIT_ALLOW_PROTOCOL, 'https');
  assert.equal(pushEnvForReceivePack({ GIT_ALLOW_PROTOCOL: 'file' }, HOST_RECEIVE_PACK_ARG).GIT_ALLOW_PROTOCOL, 'none');
  assert.equal(pushEnvForReceivePack({ GIT_ALLOW_PROTOCOL: 'https:file' }, HOST_LOCAL_RECEIVE_PACK_ARG).GIT_ALLOW_PROTOCOL, 'https:file');
  // Discovery sees a network URL; the push itself must run without file transport so a remote
  // redirected to a local path in between is refused by git.
  const gen = pushWithAuthRecovery({ pushArgs: ['origin', 'HEAD'], workspaceDir: '/nonexistent', gitEnv: { PATH: process.env.PATH }, token: null });
  let step = gen.next();
  let pushStep = null;
  while (!step.done) {
    const a = step.value.args;
    if (a.includes('push')) { pushStep = step.value; step = gen.next({ status: 1, stdout: '', stderr: 'x' }); continue; }
    const out = a[0] === 'remote' && a.length === 1 ? 'origin\n' : 'https://github.com/o/r.git\n';
    step = gen.next({ status: 0, stdout: out, stderr: '' });
  }
  assert.ok(pushStep.args.includes(HOST_RECEIVE_PACK_ARG));
  assert.ok(!pushStep.opts.env.GIT_ALLOW_PROTOCOL.split(':').includes('file'));
  assert.ok(!step.value.gitEnv.GIT_ALLOW_PROTOCOL.split(':').includes('file'));
});

test('pushDestinationOf resolves abbreviated value-taking options like git (issue #684)', async () => {
  const { pushDestinationOf } = await import('./lib/host-git-env.mjs');
  assert.equal(pushDestinationOf(['--push-opt', 'ci.skip', 'origin', 'HEAD']), 'origin');
  assert.equal(pushDestinationOf(['--push-o', 'ci.skip', 'origin']), 'origin');
  assert.equal(pushDestinationOf(['--rep', 'up', 'HEAD']), 'HEAD');
  assert.equal(pushDestinationOf(['--rep=up']), 'up');
  assert.equal(pushDestinationOf(['--receive', 'git-receive-pack', 'origin']), 'origin');
  assert.equal(pushDestinationOf(['--ex', 'x', 'origin']), 'origin');
  assert.equal(pushDestinationOf(['--force-with', 'origin']), 'origin');
  // unknown / ambiguous long option: fail closed (inspect every remote)
  assert.equal(pushDestinationOf(['--re', 'x', 'origin']), undefined);
});

test('hostGitEnv pins push.negotiate=false (nested fetch bypasses the upload-pack override)', () => {
  assert.ok(HOST_GIT_SAFE_CONFIG.some(([k, v]) => k === 'push.negotiate' && v === 'false'));
  const env = hostGitEnv({});
  const n = Number(env.GIT_CONFIG_COUNT);
  const keys = Array.from({ length: n }, (_, i) => [env[`GIT_CONFIG_KEY_${i}`], env[`GIT_CONFIG_VALUE_${i}`]]);
  assert.ok(keys.some(([k, v]) => k === 'push.negotiate' && v === 'false'));
});
