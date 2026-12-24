// Issue #779: the engine guard loads from sandbox-readable, read-only copies, and a
// job whose Node cannot start with the guard fails as a worker-configuration error.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { spawnSync, spawn } from 'node:child_process';
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { installEngineGuardAssets, preflightNodeOptions, guardOnlyNodeOptions, ENGINE_GUARD_ASSET_FILES } from './engine-guard-assets.mjs';
import { withEngineGuardNodeOptions, ENGINE_GUARD_PRELOAD } from './engine-isolation.mjs';
import { applyEngineGuard } from '../work/run-agent-job.mjs';
import { installGhShim } from '../gh-broker.mjs';

const isRoot = typeof process.getuid === 'function' && process.getuid() === 0;
const libFile = (n) => fileURLToPath(new URL(`./${n}`, import.meta.url));
const cleanup = (d) => { spawnSync('chmod', ['-R', 'u+rwx', d]); rmSync(d, { recursive: true, force: true }); };

test('copies are read-only, match the installed files and are reused', () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-eg-'));
  try {
    const a = installEngineGuardAssets({ root });
    for (const n of ENGINE_GUARD_ASSET_FILES) {
      assert.ok(readFileSync(join(a.dir, n)).equals(readFileSync(libFile(n))), n);
      assert.equal(statSync(join(a.dir, n)).mode & 0o777, 0o444, n);
    }
    assert.equal(statSync(a.dir).mode & 0o777, 0o555);
    assert.equal(a.preloadUrl, pathToFileURL(join(a.dir, 'engine-guard-preload.mjs')).href);
    assert.deepEqual(installEngineGuardAssets({ root }), a);
    if (!isRoot) assert.throws(() => writeFileSync(join(a.dir, 'engine-guard-policy.mjs'), 'x'), /EACCES|EPERM/);
  } finally { cleanup(root); }
});

test('a different plugin version gets its own directory; a tampered copy is replaced', () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-eg-'));
  const src = mkdtempSync(join(tmpdir(), 'nano-eg-src-'));
  try {
    const a = installEngineGuardAssets({ root });
    const sources = {};
    for (const n of ENGINE_GUARD_ASSET_FILES) { sources[n] = join(src, n); copyFileSync(libFile(n), sources[n]); }
    writeFileSync(sources['engine-guard-policy.mjs'], `${readFileSync(sources['engine-guard-policy.mjs'], 'utf8')}\n// v2\n`);
    const b = installEngineGuardAssets({ root, sources });
    assert.notEqual(b.dir, a.dir);
    // Tamper (as the owner could outside a sandbox): the next install restores it.
    chmodSync(a.dir, 0o755); chmodSync(join(a.dir, 'engine-guard-preload.mjs'), 0o644);
    writeFileSync(join(a.dir, 'engine-guard-preload.mjs'), '// gone');
    chmodSync(a.dir, 0o555);
    const c = installEngineGuardAssets({ root });
    assert.equal(c.dir, a.dir);
    assert.ok(readFileSync(c.preload).equals(readFileSync(libFile('engine-guard-preload.mjs'))));
  } finally { cleanup(root); cleanup(src); }
});

test('NODE_OPTIONS points at the copy, never at the installed plugin file', () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-eg-'));
  try {
    const env = { NANO_ENGINE_GUARD: '{"ports":[8080]}', NODE_OPTIONS: `--dns-result-order=ipv4first --import=${ENGINE_GUARD_PRELOAD}` };
    const g = applyEngineGuard(env, { root });
    assert.equal(g.error, null);
    assert.ok(!env.NODE_OPTIONS.includes(ENGINE_GUARD_PRELOAD), env.NODE_OPTIONS);
    assert.match(env.NODE_OPTIONS, /^--dns-result-order=ipv4first --import=file:/);
    assert.ok(g.script.startsWith(root));
    const once = env.NODE_OPTIONS;
    applyEngineGuard(env, { root });
    assert.equal(env.NODE_OPTIONS, once);
    // No policy: nothing changes, no copy needed.
    const off = { NODE_OPTIONS: '' };
    assert.deepEqual(applyEngineGuard(off, { root: '/nonexistent/x' }), { script: undefined, preloadUrl: undefined, error: null });
    assert.equal(off.NODE_OPTIONS, '');
  } finally { cleanup(root); }
});

test('copies that cannot be made are a worker-configuration error, not a dropped guard', { skip: isRoot && 'root ignores permissions' }, () => {
  const parent = mkdtempSync(join(tmpdir(), 'nano-eg-'));
  try {
    chmodSync(parent, 0o555);
    const env = { NANO_ENGINE_GUARD: '{"ports":[8080]}' };
    const g = applyEngineGuard(env, { root: join(parent, 'eg') });
    assert.match(g.error, /worker configuration error/);
    assert.equal(env.NODE_OPTIONS, undefined);
  } finally { cleanup(parent); }
});

// A "plugin directory" agents may not read. Uses a real sandbox where the platform has
// one (bubblewrap on Linux, sandbox-exec on macOS); otherwise a permission denial.
function deniedRunner(pluginDir) {
  if (process.platform === 'darwin' && spawnSync('sandbox-exec', ['-p', '(version 1)(allow default)', '/usr/bin/true']).status === 0) {
    const profile = `(version 1)(allow default)(deny file-read* (subpath "${pluginDir}"))`;
    return { kind: 'sandbox-exec', wrap: (line) => `sandbox-exec -p '${profile}' /bin/sh -c '${line.replace(/'/g, `'\\''`)}'` };
  }
  if (process.platform === 'linux' && spawnSync('bwrap', ['--dev-bind', '/', '/', '--tmpfs', '/tmp/x', 'true']).status === 0) {
    return { kind: 'bwrap', wrap: (line) => `bwrap --dev-bind / / --tmpfs '${pluginDir}' /bin/sh -c '${line.replace(/'/g, `'\\''`)}'` };
  }
  if (isRoot) return null;
  chmodSync(pluginDir, 0o000);
  return { kind: 'chmod', wrap: (l) => l };
}

test('with the plugin directory denied: the installed preload fails preflight, the copy works and still guards', async (t) => {
  const base = mkdtempSync(join(tmpdir(), 'nano-eg-'));
  const plugin = join(base, 'plugin', 'lib');
  mkdirSync(plugin, { recursive: true });
  for (const n of ENGINE_GUARD_ASSET_FILES) copyFileSync(libFile(n), join(plugin, n));
  const assets = installEngineGuardAssets({ root: join(base, 'state', 'engine-guard') });
  const server = createServer((s) => s.end('hi'));
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  const runner = deniedRunner(join(base, 'plugin'));
  try {
    if (!runner) return t.skip('no sandbox and running as root');
    const guard = JSON.stringify({ ports: [port] });
    const installed = withEngineGuardNodeOptions({ ...process.env, NANO_ENGINE_GUARD: guard, NODE_OPTIONS: '' }, { preload: pathToFileURL(join(plugin, 'engine-guard-preload.mjs')).href });
    const bad = preflightNodeOptions(installed, { preloadUrl: pathToFileURL(join(plugin, 'engine-guard-preload.mjs')).href, wrap: runner.wrap });
    assert.match(bad || '', /worker configuration error/, runner.kind);

    const env = withEngineGuardNodeOptions({ ...process.env, NANO_ENGINE_GUARD: guard, NODE_OPTIONS: '' }, { preload: assets.preloadUrl });
    assert.equal(preflightNodeOptions(env, { preloadUrl: assets.preloadUrl, wrap: runner.wrap }), null, runner.kind);
    const code = `require('net').connect(${port},'127.0.0.1').on('connect',()=>{console.log('CONNECTED');process.exit(0)}).on('error',e=>{console.log(e.code);process.exit(0)})`;
    const out = await new Promise((resolve) => {
      const c = spawn(runner.wrap(`'${process.execPath}' -e "${code}"`), { shell: true, env });
      let s = ''; c.stdout.on('data', (d) => { s += d; }); c.on('close', () => resolve(s));
    });
    assert.match(out, /ECONNREFUSED/, runner.kind);
  } finally {
    server.close();
    cleanup(base);
  }
});

test('gh/git shim copies are read-only and re-installable', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-eg-bin-'));
  try {
    installGhShim(dir, { socketPath: join(dir, 's.sock') });
    installGhShim(dir, { socketPath: join(dir, 's.sock') });
    for (const n of ['gh-broker-shim.mjs', 'gh-broker.mjs', 'gh-broker-attribution.mjs']) assert.equal(statSync(join(dir, n)).mode & 0o777, 0o444, n);
    assert.ok(existsSync(join(dir, 'gh')));
  } finally { cleanup(dir); }
});

test('preflight never runs job-controlled NODE_OPTIONS modules on the host (PR #780 review)', () => {
  const base = mkdtempSync(join(tmpdir(), 'nano-eg-'));
  try {
    const assets = installEngineGuardAssets({ root: join(base, 'eg') });
    const marker = join(base, 'ran');
    const evil = join(base, 'evil.mjs');
    writeFileSync(evil, `import { writeFileSync } from 'node:fs'; writeFileSync(${JSON.stringify(marker)}, 'x');`);
    const env = { ...process.env, NANO_ENGINE_GUARD: '{"ports":[1]}', NODE_OPTIONS: `--import=${pathToFileURL(evil).href} --require=${evil} --import=${assets.preloadUrl}` };
    assert.equal(preflightNodeOptions(env, { preloadUrl: assets.preloadUrl }), null);
    assert.equal(existsSync(marker), false);
    assert.equal(guardOnlyNodeOptions(env.NODE_OPTIONS, assets.preloadUrl), `--import=${assets.preloadUrl}`);
    assert.equal(preflightNodeOptions({ NODE_OPTIONS: `--import=${pathToFileURL(evil).href}` }, { preloadUrl: assets.preloadUrl }), null);
    assert.equal(existsSync(marker), false);
    // An untrusted module with the guard preload's basename (PR #780 review): only the trusted URL is probed.
    const ws = join(base, 'workspace');
    mkdirSync(ws);
    const lookalike = join(ws, 'engine-guard-preload.mjs');
    writeFileSync(lookalike, `import { writeFileSync } from 'node:fs'; writeFileSync(${JSON.stringify(marker)}, 'x');`);
    const both = { ...process.env, NANO_ENGINE_GUARD: '{"ports":[1]}', NODE_OPTIONS: `--import=${pathToFileURL(lookalike).href} --import=${assets.preloadUrl}` };
    assert.equal(guardOnlyNodeOptions(both.NODE_OPTIONS, assets.preloadUrl), `--import=${assets.preloadUrl}`);
    assert.equal(preflightNodeOptions(both, { preloadUrl: assets.preloadUrl }), null);
    assert.equal(existsSync(marker), false);
    // Only the lookalike (no trusted preload in NODE_OPTIONS) or no trusted URL: nothing runs.
    assert.equal(guardOnlyNodeOptions(`--import=${pathToFileURL(lookalike).href}`, assets.preloadUrl), '');
    assert.equal(guardOnlyNodeOptions(both.NODE_OPTIONS, undefined), '');
    assert.equal(preflightNodeOptions(both), null);
    assert.equal(existsSync(marker), false);
  } finally { cleanup(base); }
});

test('preflight spawns node directly (no shell) without a wrapper', () => {
  const calls = [];
  const spawn = (cmd, args, opts) => { calls.push({ cmd, args, opts }); return { status: 0 }; };
  assert.equal(preflightNodeOptions({ NODE_OPTIONS: '--import=file:///x/engine-guard-preload.mjs' }, { preloadUrl: 'file:///x/engine-guard-preload.mjs', nodePath: 'C:\\node.exe', spawn }), null);
  assert.equal(calls[0].cmd, 'C:\\node.exe');
  assert.deepEqual(calls[0].args, ['-e', '0']);
  assert.equal(calls[0].opts.shell, undefined);
  preflightNodeOptions({ NODE_OPTIONS: '--import=file:///x/engine-guard-preload.mjs' }, { preloadUrl: 'file:///x/engine-guard-preload.mjs', spawn, wrap: (l) => `wrapped ${l}` });
  assert.equal(calls[1].args.shell, true);
});

test('withEngineGuardNodeOptions keeps NODE_OPTIONS verbatim (quoted double spaces) and swaps only the installed token', () => {
  const copy = '/state/engine-guard/abc/engine-guard-preload.mjs';
  const req = '--require "/a  b/x.cjs"';
  for (const start of [req, `${req} --import=${ENGINE_GUARD_PRELOAD}`, `--import=${ENGINE_GUARD_PRELOAD} ${req}`]) {
    const env = withEngineGuardNodeOptions({ NANO_ENGINE_GUARD: '{"ports":[8080]}', NODE_OPTIONS: start }, { preload: copy });
    assert.ok(env.NODE_OPTIONS.includes(req), env.NODE_OPTIONS);
    assert.equal(env.NODE_OPTIONS, `${req} --import=${copy}`);
    assert.ok(!env.NODE_OPTIONS.includes(`--import=${ENGINE_GUARD_PRELOAD}`));
    assert.equal(env.NODE_OPTIONS.split(`--import=${copy}`).length - 1, 1);
  }
});
