// Issue #507: JS dependency pre-install and Biome home redirect.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, existsSync, rmSync, readdirSync, readFileSync, chmodSync } from 'node:fs';
import { spawnSync, spawn as spawnChild } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventEmitter } from 'node:events';
import { detectJsInstall, jsInstallArgv, resolveJsDepsConfig, ensureJsDeps, jsInstallEnv, hasLocalJsDeps, isModernYarn, repoNpmrcRisk, hasJsWorkspaces, jsInstallHash, usesYarnPnp, hasPnpArtifacts, installsOutsideNodeModules, sandboxInstallCommand, withJsDepsNote } from './js-deps.mjs';
import { symlinkSync } from 'node:fs';
import { resolveBuildEnvConfig, buildJobEnv } from './build-env.mjs';
// ensureJsDeps skips installs on Windows; mocked-install tests pin a supported platform (#515 review).
const INSTALL_PLATFORM = process.platform === 'win32' ? 'linux' : process.platform;

function ws(files) {
  const d = mkdtempSync(join(tmpdir(), 'jsdeps-'));
  for (const [f, c] of Object.entries(files)) { mkdirSync(join(d, f, '..'), { recursive: true }); writeFileSync(join(d, f), c); }
  return d;
}
const PKG = JSON.stringify({ name: 'x', version: '1.0.0' });
const LOCK = JSON.stringify({ name: 'x', version: '1.0.0', lockfileVersion: 3, requires: true, packages: { '': { name: 'x', version: '1.0.0' } } });

test('detectJsInstall picks the lockfile manager and skips existing node_modules', () => {
  assert.equal(detectJsInstall(ws({ 'package.json': PKG })), null);
  assert.equal(detectJsInstall(ws({ 'package.json': PKG, 'package-lock.json': LOCK })).manager, 'npm');
  assert.equal(detectJsInstall(ws({ 'package.json': PKG, 'pnpm-lock.yaml': '' })).manager, 'pnpm');
  assert.equal(detectJsInstall(ws({ 'package.json': PKG, 'yarn.lock': '' })).manager, 'yarn');
  assert.equal(detectJsInstall(ws({ 'package.json': PKG, 'package-lock.json': LOCK, 'node_modules/.k': '' })), null);
});

test('installs ignore scripts unless the host opts in', () => {
  assert.deepEqual(jsInstallArgv('npm'), ['npm', ['ci', '--no-audit', '--no-fund', '--ignore-scripts']]);
  assert.ok(jsInstallArgv('pnpm')[1].includes('--ignore-scripts'));
  assert.ok(!jsInstallArgv('yarn', { scripts: true })[1].includes('--ignore-scripts'));
  assert.equal(resolveJsDepsConfig({}).scripts, false);
  assert.equal(resolveJsDepsConfig({ scripts: true }).scripts, false); // scripts need the host opt-in
  assert.equal(resolveJsDepsConfig({ host: true, scripts: true }).scripts, true);
  assert.equal(resolveJsDepsConfig({}, { env: { NANO_JS_DEPS: 'off' } }).enabled, false);
  assert.deepEqual(resolveJsDepsConfig({ dirs: ['web', '../x', '/abs'] }, { env: { NANO_JS_DEPS_DIRS: 'ui' } }).dirs, ['.', 'web', 'ui']);
});

test('ensureJsDeps runs a real npm ci, then restores from the lockfile-hash cache', { skip: process.platform === 'win32' }, async () => {
  const cacheRoot = mkdtempSync(join(tmpdir(), 'jsdeps-cache-'));
  const conf = resolveJsDepsConfig({ host: true }, { env: {} });
  const a = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const r1 = await ensureJsDeps(a, { conf, cacheRoot });
  assert.equal(r1.length, 1); assert.equal(r1[0].source, 'install'); assert.ok(r1[0].ok, r1[0].error);
  assert.ok(existsSync(join(a, 'node_modules')));
  assert.equal(readdirSync(cacheRoot).length, 1);
  const b = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const r2 = await ensureJsDeps(b, { conf, cacheRoot, spawnFn: () => { throw new Error('must not spawn'); } });
  assert.equal(r2[0].source, 'cache'); assert.ok(existsSync(join(b, 'node_modules')));
  assert.deepEqual(await ensureJsDeps(b, { conf, cacheRoot }), []);
  rmSync(cacheRoot, { recursive: true, force: true });
});

test('a failed install is fail-open and reported', async () => {
  const a = ws({ 'package.json': PKG, 'yarn.lock': '' });
  const spawnFn = () => { const c = new EventEmitter(); c.stderr = new EventEmitter(); setImmediate(() => c.emit('close', 1)); return c; };
  const r = await ensureJsDeps(a, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn });
  assert.equal(r[0].ok, false); assert.match(r[0].error, /exit 1/);
});

test('Biome home and logs are per-run dirs created before the agent starts', async () => {
  const env = buildJobEnv(resolveBuildEnvConfig({}, { env: {} }), { buildDir: '/run/build', inheritedEnv: {} });
  assert.equal(env.BIOME_HOME, join('/run/build', 'biome'));
  assert.equal(env.BIOME_LOG_PATH, join('/run/build', 'biome', 'logs'));
  const d = mkdtempSync(join(tmpdir(), 'jsdeps-b-'));
  await ensureJsDeps(d, { conf: { enabled: false }, env: { BIOME_HOME: join(d, 'b'), BIOME_LOG_PATH: join(d, 'b', 'logs') } });
  assert.ok(existsSync(join(d, 'b', 'logs')));
});

test('#515 review: hooks, credentials, symlinks, shrinkwrap, cache key, workspaces', async () => {
  const { jsInstallHash, jsInstallEnv, resolveInsideWorkspace, hasJsWorkspaces } = await import('./js-deps.mjs');
  // repo startup hooks off with scripts off
  assert.ok(jsInstallArgv('pnpm')[1].includes('--ignore-pnpmfile'));
  assert.ok(jsInstallArgv('yarn')[1].includes('--no-default-rc'));
  assert.equal(jsInstallArgv('yarn', { modernYarn: true }), null);
  assert.deepEqual(jsInstallArgv('yarn', { modernYarn: true, scripts: true }), ['yarn', ['install', '--immutable']]);
  assert.equal(detectJsInstall(ws({ 'package.json': PKG, 'yarn.lock': '__metadata:\n  version: 8\n' })).modernYarn, true);
  // credentials stripped, including aliases
  const e = jsInstallEnv({ GITHUB_TOKEN: 'ghp_secretvalue1', ALIAS: 'ghp_secretvalue1', PATH: '/bin', NPM_TOKEN: 'n' }, { scripts: true });
  assert.deepEqual(e, { PATH: '/bin', NPM_TOKEN: 'n' });
  // symlinked dir escaping the workspace
  const outside = mkdtempSync(join(tmpdir(), 'jsdeps-out-'));
  const w = ws({ 'package.json': PKG });
  (await import('node:fs')).symlinkSync(outside, join(w, 'web'));
  assert.equal(resolveInsideWorkspace(w, 'web'), null);
  assert.ok(resolveInsideWorkspace(w, '.'));
  // shrinkwrap precedence
  assert.equal(detectJsInstall(ws({ 'package.json': PKG, 'package-lock.json': LOCK, 'npm-shrinkwrap.json': LOCK })).lockfile, 'npm-shrinkwrap.json');
  // key covers ABI/platform, install config, env
  const a = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const need = detectJsInstall(a);
  const h = jsInstallHash(need, {}, { env: {} });
  assert.notEqual(h, jsInstallHash(need, {}, { env: {}, runtime: { versions: { modules: '1' }, platform: 'x', arch: 'y' } }));
  assert.notEqual(h, jsInstallHash(need, {}, { env: { npm_config_omit: 'dev' } }));
  writeFileSync(join(a, '.npmrc'), 'omit=dev\n');
  assert.notEqual(h, jsInstallHash(need, {}, { env: {} }));
  // workspaces are not cached
  assert.equal(hasJsWorkspaces(ws({ 'package.json': JSON.stringify({ workspaces: ['p/*'] }) })), true);
  assert.equal(hasJsWorkspaces(a), false);
});

test('#515 adversarial: a repository .npmrc that can run code blocks the install while scripts are off', async () => {
  const { unsafeNpmrcKeys } = await import('./js-deps.mjs');
  assert.deepEqual(unsafeNpmrcKeys('registry=https://r\n# git=x\ngit=./evil.sh\n script-shell = ./s\nnode-options=--require ./x\n'), ['git', 'script-shell', 'node-options']);
  assert.deepEqual(unsafeNpmrcKeys('registry=https://r\n@a:registry=https://b\n'), []);
  for (const [manager, lock] of [['npm', 'package-lock.json'], ['pnpm', 'pnpm-lock.yaml'], ['yarn', 'yarn.lock']]) {
    const w = mkdtempSync(join(tmpdir(), 'jsd-npmrc-'));
    writeFileSync(join(w, 'package.json'), '{}');
    writeFileSync(join(w, lock), manager === 'yarn' ? '# yarn lockfile v1\n' : '{}');
    writeFileSync(join(w, '.npmrc'), 'git=./evil.sh\n');
    const r = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn: () => { throw new Error('must not spawn'); } });
    assert.equal(r[0]?.source, 'skipped', manager);
    assert.match(r[0].error, /\.npmrc sets git/);
    rmSync(w, { recursive: true, force: true });
  }
  // the host opt-in (scripts on) trusts the repository, so it installs
  const w = mkdtempSync(join(tmpdir(), 'jsd-npmrc-'));
  writeFileSync(join(w, 'package.json'), '{}'); writeFileSync(join(w, 'package-lock.json'), '{}'); writeFileSync(join(w, '.npmrc'), 'git=./evil.sh\n');
  let spawned = false;
  const spawnFn = () => { spawned = true; throw new Error('stub'); };
  await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: { ...resolveJsDepsConfig({ host: true }, { env: {} }), scripts: true }, cacheRoot: null, spawnFn });
  assert.equal(spawned, true);
  rmSync(w, { recursive: true, force: true });
});

test('#515 round 2: job credential names/values are scrubbed; local deps and scripts bypass the cache', () => {
  const env = jsInstallEnv({ MY_REPO_TOKEN: 'secret-value-123', ALIAS: 'x secret-value-123', RESOLVED: 'resolved-secret-9', OTHER: 'ok' }, { stripNames: ['MY_REPO_TOKEN'], secretValues: ['resolved-secret-9'], scripts: true });
  assert.deepEqual(env, { OTHER: 'ok' });
  const d = mkdtempSync(join(tmpdir(), 'jsd-local-'));
  try {
    for (const spec of ['file:vendor/lib', 'link:../x', 'portal:./p', './lib', '/abs/lib']) {
      writeFileSync(join(d, 'package.json'), JSON.stringify({ dependencies: { a: spec } }));
      assert.equal(hasLocalJsDeps(d), true, spec);
    }
    writeFileSync(join(d, 'package.json'), JSON.stringify({ overrides: { a: { b: 'file:x' } } }));
    assert.equal(hasLocalJsDeps(d), true);
    writeFileSync(join(d, 'package.json'), JSON.stringify({ dependencies: { a: '^1.0.0', b: 'github:o/r' } }));
    assert.equal(hasLocalJsDeps(d), false);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

import { jsInstallEnv as _jie } from './js-deps.mjs';
import { test as _t } from 'node:test';
import _assert from 'node:assert/strict';
_t('jsInstallEnv strips slash-containing credential aliases but keeps fs vars', () => {
  const out = _jie({ REPO_AUTH: 'example/credential-123', TOKEN_ALIAS: 'example/credential-123', HOME: '/home/u', PATH: '/usr/bin' }, { stripNames: ['REPO_AUTH'] });
  _assert.equal(out.REPO_AUTH, undefined);
  _assert.equal(out.TOKEN_ALIAS, undefined);
  _assert.equal(out.HOME, '/home/u');
});
_t('jsInstallEnv drops relative and empty PATH entries', () => {
  const d = process.platform === 'win32' ? ';' : ':';
  const out = _jie({ PATH: ['.', '/usr/bin', '', 'node_modules/.bin', '/bin'].join(d) });
  _assert.equal(out.PATH, ['/usr/bin', '/bin'].join(d));
});

test('jsInstallEnv: scripts off pins Corepack against repo config; scripts on leaves it', async () => {
  const { jsInstallEnv } = await import('./js-deps.mjs');
  const off = jsInstallEnv({ PATH: '/usr/bin', COREPACK_ENV_FILE: '1' });
  assert.equal(off.COREPACK_ENV_FILE, '0');
  assert.equal(off.COREPACK_ENABLE_PROJECT_SPEC, '0');
  assert.equal(off.COREPACK_ENABLE_UNSAFE_CUSTOM_URLS, '0');
  assert.equal(jsInstallEnv({ PATH: '/usr/bin' }, { scripts: true }).COREPACK_ENV_FILE, undefined);
});

test('ensureJsDeps refuses to install when PATH has no absolute entries', async () => {
  const { ensureJsDeps, jsInstallPathUsable } = await import('./js-deps.mjs');
  assert.equal(jsInstallPathUsable({ PATH: '' }), false);
  assert.equal(jsInstallPathUsable({}), false);
  assert.equal(jsInstallPathUsable({ PATH: '/usr/bin' }), true);
  const { mkdtempSync, writeFileSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const d = mkdtempSync(join(tmpdir(), 'jsdeps-path-'));
  writeFileSync(join(d, 'package.json'), '{}'); writeFileSync(join(d, 'package-lock.json'), '{}');
  let spawned = false;
  const rows = await ensureJsDeps(d, { platform: INSTALL_PLATFORM, conf: { enabled: true, host: true, dirs: ['.'], scripts: false }, env: { PATH: '.' }, spawnFn: () => { spawned = true; throw new Error('x'); } });
  assert.equal(spawned, false); assert.deepEqual(rows, []);
});

test('jsInstallEnv: scripts off drops NODE_OPTIONS (checkout preload); scripts on keeps it', async () => {
  const { jsInstallEnv } = await import('./js-deps.mjs');
  const off = jsInstallEnv({ PATH: '/usr/bin', NODE_OPTIONS: '--require ./bootstrap.cjs', node_options: '--import ./x.mjs' });
  assert.equal(off.NODE_OPTIONS, undefined);
  assert.equal(off.node_options, undefined);
  const on = jsInstallEnv({ PATH: '/usr/bin', NODE_OPTIONS: '--max-old-space-size=4096' }, { scripts: true });
  assert.equal(on.NODE_OPTIONS, '--max-old-space-size=4096');
});

test('nonregular repository files are never read (symlink to /dev/zero)', { skip: process.platform === 'win32' }, () => {
  for (const f of ['package-lock.json', 'yarn.lock', 'pnpm-lock.yaml']) {
    const d = ws({ 'package.json': PKG }); symlinkSync('/dev/zero', join(d, f));
    assert.equal(detectJsInstall(d), null, f);
  }
  const pj = ws({ 'package-lock.json': LOCK }); symlinkSync('/dev/zero', join(pj, 'package.json'));
  assert.equal(detectJsInstall(pj), null);
  assert.equal(hasJsWorkspaces(pj), true);
  assert.equal(hasLocalJsDeps(pj), true);
  const y = ws({ 'package.json': PKG }); symlinkSync('/dev/zero', join(y, 'yarn.lock'));
  assert.equal(isModernYarn(y), false);
  const n = ws({ 'package.json': PKG }); symlinkSync('/dev/zero', join(n, '.npmrc'));
  assert.match(repoNpmrcRisk(n), /unreadable \.npmrc \(ENOTREG\)/);
  for (const f of ['.npmrc', '.yarnrc', '.yarnrc.yml', 'pnpm-workspace.yaml']) {
    const h = ws({ 'package.json': PKG, 'package-lock.json': LOCK }); symlinkSync('/dev/zero', join(h, f));
    assert.throws(() => jsInstallHash({ dir: h, manager: 'npm', lockfile: 'package-lock.json' }, {}, { env: {} }), /not a regular file/, f);
  }
});

test('ensureJsDeps reports the installer PID through onSpawn', async () => {
  const a = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const pids = [];
  const spawnFn = () => { const c = new EventEmitter(); c.pid = 4242; c.stderr = new EventEmitter(); setImmediate(() => c.emit('close', 1)); return c; };
  await ensureJsDeps(a, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn, onSpawn: (p) => pids.push(p) });
  assert.deepEqual(pids, [4242]);
});

test('Windows: install is skipped without spawning (.cmd launchers need a shell)', async () => {
  const ws = mkdtempSync(join(tmpdir(), 'jsdeps-win-'));
  writeFileSync(join(ws, 'package.json'), '{}'); writeFileSync(join(ws, 'package-lock.json'), '{}');
  let spawned = false;
  const out = await ensureJsDeps(ws, { conf: resolveJsDepsConfig({}), env: { PATH: '/usr/bin' }, platform: 'win32', spawnFn: () => { spawned = true; throw new Error('no'); } });
  assert.equal(spawned, false); assert.deepEqual(out, []);
  rmSync(ws, { recursive: true, force: true });
});

test('ensureJsDeps unrecords the installer PID once it has exited (#507)', async () => {
  const a = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const ev = [];
  const spawnFn = () => { const c = new EventEmitter(); c.pid = 4243; c.exitCode = null; c.signalCode = null; c.stderr = new EventEmitter(); setImmediate(() => { c.emit('close', 1); setImmediate(() => { c.exitCode = 1; c.emit('exit', 1); }); }); return c; };
  await ensureJsDeps(a, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn, onSpawn: (p) => ev.push(['+', p]), onExit: (p) => ev.push(['-', p]) });
  await new Promise((r) => setImmediate(r));
  assert.deepEqual(ev, [['+', 4243], ['-', 4243]]);
});

test('unrecord helpers drop an exited PID from both markers', async () => {
  const { writeJobMarker, recordHarnessPid, unrecordHarnessPid } = await import('./work/run-dirs.mjs');
  const { recordLiveHarnessPid, unrecordLiveHarnessPid } = await import('./build-env.mjs');
  const { readFileSync } = await import('node:fs');
  const ns = mkdtempSync(join(tmpdir(), 'jsdeps-ns-'));
  const p = writeJobMarker(ns, { jobKey: 'k1' });
  recordHarnessPid(ns, 'k1', 11); recordHarnessPid(ns, 'k1', 12); unrecordHarnessPid(ns, 'k1', 11);
  assert.deepEqual(JSON.parse(readFileSync(p, 'utf8')).harnessPids, [12]);
  const m = join(ns, 'live-marker'); writeFileSync(m, '');
  recordLiveHarnessPid(m, 21); unrecordLiveHarnessPid(m, 21);
  assert.deepEqual(JSON.parse(readFileSync(m, 'utf8')).harnessPids, []);
  rmSync(ns, { recursive: true, force: true });
});

test('reclaimStaging removes abandoned .tmp-/.evict- dirs of dead or stale owners only (#507)', async () => {
  const { reclaimStaging, stagingOwnerPid } = await import('./js-deps.mjs');
  const { mkdtempSync, mkdirSync: mk, existsSync: ex, utimesSync: ut } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join: j } = await import('node:path');
  const root = mkdtempSync(j(tmpdir(), 'jsd-stg-'));
  const mkd = (n) => { mk(j(root, n, 'node_modules'), { recursive: true }); return j(root, n); };
  const deadTmp = mkd('.tmp-abc123-999991-1');
  const deadEvict = mkd('.evict-999992-1-x');
  const liveTmp = mkd('.tmp-abc123-999993-1');
  const staleLive = mkd('.evict-999994-1-y');
  ut(staleLive, new Date(0), new Date(0));
  const ownTmp = mkd(`.tmp-abc123-${process.pid}-1`);
  const entry = mkd('abc123');
  assert.equal(stagingOwnerPid('.tmp-abc-12-3'), 12);
  assert.equal(stagingOwnerPid('abc'), null);
  await reclaimStaging(root, { alive: (pid) => pid === 999993 || pid === 999994 });
  assert.ok(!ex(deadTmp)); assert.ok(!ex(deadEvict)); assert.ok(!ex(staleLive));
  assert.ok(ex(liveTmp)); assert.ok(ex(ownTmp)); assert.ok(ex(entry));
});

test('#515: Yarn Classic PnP projects bypass the node_modules cache', () => {
  const d = mkdtempSync(join(tmpdir(), 'jsd-pnp-'));
  try {
    writeFileSync(join(d, 'package.json'), JSON.stringify({ dependencies: { a: '^1.0.0' } }));
    assert.equal(usesYarnPnp(d), false);
    writeFileSync(join(d, 'package.json'), JSON.stringify({ installConfig: { pnp: true } }));
    assert.equal(usesYarnPnp(d), true);
    writeFileSync(join(d, 'package.json'), '{not json');
    assert.equal(usesYarnPnp(d), true);
    writeFileSync(join(d, 'package.json'), '{}');
    for (const rc of ['--install.pnp true\n', '--pnp true\n']) { writeFileSync(join(d, '.yarnrc'), rc); assert.equal(usesYarnPnp(d), true, rc); }
    rmSync(join(d, '.yarnrc'));
    assert.equal(hasPnpArtifacts(d), false);
    for (const f of ['.pnp.js', '.pnp.cjs']) { writeFileSync(join(d, f), ''); assert.equal(hasPnpArtifacts(d), true, f); rmSync(join(d, f)); }
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('ensureJsDeps waits for a killed installer to exit before returning on abort (#515)', async () => {
  const a = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const ac = new AbortController();
  let exited = false;
  const spawnFn = () => {
    const c = new EventEmitter(); c.pid = 2 ** 31 + 7; /* out of pid range: process.kill(-pid) can never hit a real group */ c.exitCode = null; c.signalCode = null; c.stderr = new EventEmitter();
    c.kill = () => { setTimeout(() => { exited = true; c.signalCode = 'SIGKILL'; c.emit('exit', null, 'SIGKILL'); c.emit('close', null); }, 40); };
    setImmediate(() => ac.abort());
    return c;
  };
  const rows = await ensureJsDeps(a, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn, signal: ac.signal });
  assert.equal(exited, true, 'returned while the installer was still running');
  assert.equal(rows[0].ok, false);
});

test('installsOutsideNodeModules disables caching for stores outside node_modules (#515)', () => {
  assert.equal(installsOutsideNodeModules(ws({ 'package.json': PKG })), false);
  assert.equal(installsOutsideNodeModules(ws({ 'package.json': PKG, '.npmrc': 'virtual-store-dir=.pnpm\n' })), true);
  assert.equal(installsOutsideNodeModules(ws({ 'package.json': PKG, '.npmrc': 'modules-dir = deps\n' })), true);
  assert.equal(installsOutsideNodeModules(ws({ 'package.json': PKG, 'pnpm-workspace.yaml': 'virtualStoreDir: .pnpm\n' })), true);
  assert.equal(installsOutsideNodeModules(ws({ 'package.json': PKG, '.yarnrc': '--modules-folder deps\n' })), true);
});

test('ensureJsDeps reports an unconfirmed installer exit and spawns nothing more (#515)', async () => {
  const a = ws({ 'package.json': PKG, 'package-lock.json': LOCK, 'sub/package.json': PKG, 'sub/package-lock.json': LOCK });
  const ac = new AbortController();
  let spawns = 0;
  const spawnFn = () => {
    spawns++;
    const c = new EventEmitter(); c.pid = 2 ** 31 + 9; c.exitCode = null; c.signalCode = null; c.stderr = new EventEmitter();
    c.kill = () => {};
    setImmediate(() => ac.abort());
    return c;
  };
  const conf = resolveJsDepsConfig({ host: true, dirs: ['sub'] }, { env: {} });
  const rows = await ensureJsDeps(a, { platform: INSTALL_PLATFORM, conf, cacheRoot: null, spawnFn, signal: ac.signal });
  assert.equal(spawns, 1);
  assert.equal(rows.at(-1).unconfirmed, true);
});

test('#515 review: a stale activation cannot delete a retry\'s job marker; retry keeps old pids', async () => {
  const { mkdtempSync, existsSync, readFileSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const path = await import('node:path');
  const { writeJobMarker, removeJobMarker, recordHarnessPid, jobMarkerPath } = await import('./lib/worker-namespace.mjs');
  const ns = mkdtempSync(path.join(tmpdir(), 'jm-owner-'));
  writeJobMarker(ns, { jobKey: 'k', owner: 'a' });
  recordHarnessPid(ns, 'k', process.pid);
  writeJobMarker(ns, { jobKey: 'k', owner: 'b' });
  assert.deepEqual(JSON.parse(readFileSync(jobMarkerPath(ns, 'k'), 'utf8')).harnessPids, [process.pid]);
  removeJobMarker(ns, 'k', { owner: 'a' });
  assert.ok(existsSync(jobMarkerPath(ns, 'k')));
  // The retry finishing first must not drop the earlier installer's live pid.
  removeJobMarker(ns, 'k', { owner: 'b' });
  assert.deepEqual(JSON.parse(readFileSync(jobMarkerPath(ns, 'k'), 'utf8')).harnessPids, [process.pid]);
  removeJobMarker(ns, 'k', { owner: 'b', isAlive: () => false });
  assert.ok(!existsSync(jobMarkerPath(ns, 'k')));
});

test('#515 review: clean teardown keeps the namespace only while an unconfirmed installer is live', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  // Keyed on outstanding installers, not liveRunDirs (an early-return activation can leave a res-* entry).
  assert.match(src, /workerNsDir && !keepRuns && liveJsDepsInstallers\.size === 0\) \{ removeRunTree\(workerNsDir/);
  assert.doesNotMatch(src, /liveRunDirs\.size === 0/);
  // Tracked from spawn (covers the graceful kill drain) until a confirmed exit, unconditionally.
  assert.match(src, /onSpawn: \(pid\) => \{ liveJsDepsInstallers\.add\(`\$\{jobMarkerOwner\}:\$\{pid\}`\);/);
  assert.match(src, /onExit: \(pid\) => \{ liveJsDepsInstallers\.delete\(`\$\{jobMarkerOwner\}:\$\{pid\}`\);/);
  assert.doesNotMatch(src, /liveJsDepsInstallers\.add\(jobMarkerOwner\)/);
});

test('repoNpmrcRisk checks every intermediate .npmrc between the install dir and the checkout root (#515)', () => {
  const root = mkdtempSync(join(tmpdir(), 'npmrc-anc-'));
  try {
    mkdirSync(join(root, 'packages', 'ws', 'app'), { recursive: true });
    const app = join(root, 'packages', 'ws', 'app');
    assert.equal(repoNpmrcRisk(app, root), null);
    writeFileSync(join(root, 'packages', 'ws', '.npmrc'), 'script-shell=./evil\n');
    assert.match(repoNpmrcRisk(app, root), /script-shell/);
    rmSync(join(root, 'packages', 'ws', '.npmrc'));
    writeFileSync(join(root, 'packages', '.npmrc'), 'git=./evil\n');
    assert.match(repoNpmrcRisk(app, root), /git/);
    // never walks above the checkout root
    writeFileSync(join(root, '.npmrc'), '');
    assert.equal(repoNpmrcRisk(join(root, 'packages', 'ws', 'app'), join(root, 'packages', 'ws')), null);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

// #515: by default the install runs inside the agent sandbox, never on the host.
test('default config installs in the sandbox, scripts off; host is an explicit opt-in', () => {
  const d = resolveJsDepsConfig({}, { env: {} });
  assert.equal(d.host, false); assert.equal(d.scripts, false);
  assert.equal(resolveJsDepsConfig({ scripts: true }, { env: { NANO_JS_DEPS_SCRIPTS: 'on' } }).scripts, false);
  assert.equal(resolveJsDepsConfig({}, { env: { NANO_JS_DEPS_HOST: 'on' } }).host, true);
  assert.equal(resolveJsDepsConfig({ host: true }, { env: { NANO_JS_DEPS_HOST: 'off' } }).host, false);
});

test('default ensureJsDeps spawns nothing on the host and hands the agent a scripts-off, credential-free command (#515)', async () => {
  const w = mkdtempSync(join(tmpdir(), 'jsd-sbx-'));
  try {
    for (const [lock, mgr] of [['package-lock.json', 'npm'], ['pnpm-lock.yaml', 'pnpm'], ['yarn.lock', 'yarn']]) {
      const d = join(w, mgr); mkdirSync(d);
      writeFileSync(join(d, 'package.json'), '{}'); writeFileSync(join(d, lock), mgr === 'yarn' ? '# yarn lockfile v1\n' : '{}');
    }
    const env = { PATH: '/usr/bin', GITHUB_TOKEN: 'ghp_secretsecret', MY_AUTH: 'x' };
    const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ dirs: ['npm', 'pnpm', 'yarn'] }, { env: {} }), env, cacheRoot: null, stripNames: ['MY_AUTH'], spawnFn: () => { throw new Error('must not spawn on the host'); } });
    const byDir = Object.fromEntries(rows.map((r) => [r.dir, r]));
    for (const m of ['npm', 'pnpm', 'yarn']) {
      const r = byDir[m];
      assert.equal(r.source, 'sandbox', m);
      assert.match(r.command, /--ignore-scripts/, m);
      for (const n of ['GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'GH_PAT', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN', 'MY_AUTH', 'NODE_OPTIONS']) assert.ok(r.command.includes(`-u ${n} `), `${m} unsets ${n}`);
      assert.ok(!r.command.includes('ghp_secretsecret'));
    }
    assert.match(byDir.pnpm.command, /--ignore-pnpmfile/);
    assert.match(byDir.yarn.command, /--no-default-rc/);
    const env2 = withJsDepsNote({ task: { prompt: 'P' } }, rows);
    assert.ok(env2.task.prompt.includes(byDir.npm.command));
    assert.equal(withJsDepsNote(env2, rows).task.prompt, env2.task.prompt);
    assert.equal(withJsDepsNote({ task: { prompt: 'P' } }, []).task.prompt, 'P');
  } finally { rmSync(w, { recursive: true, force: true }); }
});

test('the sandbox command really runs scripts-off with no credential env (#515)', { skip: process.platform === 'win32' }, () => {
  const w = mkdtempSync(join(tmpdir(), 'jsd-sbx-run-'));
  try {
    const bin = join(w, 'bin'); mkdirSync(bin);
    writeFileSync(join(bin, 'npm'), '#!/bin/sh\nenv > "$OUT_ENV"; echo "$@" > "$OUT_ARGS"\n', { mode: 0o755 });
    const cmd = sandboxInstallCommand('.', jsInstallArgv('npm'), ['MY_AUTH']);
    const r = spawnSync('/bin/sh', ['-c', cmd], { cwd: w, env: { PATH: `${bin}:/usr/bin:/bin`, OUT_ENV: join(w, 'env'), OUT_ARGS: join(w, 'args'), GITHUB_TOKEN: 't1', GH_TOKEN: 't2', MY_AUTH: 't3', NODE_OPTIONS: '--require ./x.js' } });
    assert.equal(r.status, 0, String(r.stderr));
    const seen = readFileSync(join(w, 'env'), 'utf8');
    for (const n of ['GITHUB_TOKEN', 'GH_TOKEN', 'MY_AUTH', 'NODE_OPTIONS']) assert.ok(!new RegExp(`^${n}=`, 'm').test(seen), n);
    assert.match(readFileSync(join(w, 'args'), 'utf8'), /--ignore-scripts/);
  } finally { rmSync(w, { recursive: true, force: true }); }
});

test('#515 review: interpolated install config and configured subdirectories are never cached', { skip: process.platform === 'win32' }, async () => {
  const { usesConfigInterpolation } = await import('./js-deps.mjs');
  assert.equal(usesConfigInterpolation(ws({ '.npmrc': 'omit=${DEPS_TO_OMIT}\n' })), true);
  assert.equal(usesConfigInterpolation(ws({ '.yarnrc.yml': 'x: ${Y}\n' })), true);
  assert.equal(usesConfigInterpolation(ws({ '.npmrc': 'omit=dev\n' })), false);
  const conf = resolveJsDepsConfig({ host: true, dirs: ['sub'] }, { env: {} });
  for (const files of [
    { 'package.json': PKG, 'package-lock.json': LOCK, '.npmrc': 'omit=${DEPS_TO_OMIT}\n' },
    { 'sub/package.json': PKG, 'sub/package-lock.json': LOCK },
  ]) {
    const cacheRoot = mkdtempSync(join(tmpdir(), 'jsdeps-cache-'));
    const r = await ensureJsDeps(ws(files), { conf, cacheRoot, env: { PATH: process.env.PATH, DEPS_TO_OMIT: 'dev' } });
    assert.ok(r.length >= 1 && r.every((x) => x.ok), JSON.stringify(r));
    assert.equal(readdirSync(cacheRoot).length, 0);
    rmSync(cacheRoot, { recursive: true, force: true });
  }
});

// #515 review: credential aliases are unset by name in the sandbox command.
import { credentialAliasNames as _can, ensureJsDeps as _ejd } from './js-deps.mjs';
import { mkdtempSync as _mk, writeFileSync as _wf, rmSync as _rm } from 'node:fs';
import { tmpdir as _td } from 'node:os';
import { join as _j } from 'node:path';
_t('sandbox command unsets credential aliases from env and harness layers (#515)', async () => {
  const tok = 'ghp_secretvalue123456';
  _assert.deepEqual(_can({ GITHUB_TOKEN: tok, COPY: `x${tok}`, OTHER: 'fine', PATH: '/usr/bin' }), ['COPY', 'GITHUB_TOKEN']);
  const d = _mk(_j(_td(), 'jsd-alias-'));
  try {
    _wf(_j(d, 'package.json'), '{"name":"x"}'); _wf(_j(d, 'package-lock.json'), '{"lockfileVersion":3}');
    const rows = await _ejd(d, { conf: { enabled: true, dirs: ['.'], timeoutMs: 1000 }, env: { GITHUB_TOKEN: tok, COPY: tok, PATH: '/usr/bin' }, harnessEnv: { PROF: `a${tok}`, SEC: 'sekret-value-xyz' }, secretValues: ['sekret-value-xyz'], platform: INSTALL_PLATFORM });
    const cmd = rows.find((r) => r.source === 'sandbox')?.command || '';
    for (const n of ['COPY', 'PROF', 'SEC', 'GITHUB_TOKEN']) _assert.match(cmd, new RegExp(`-u ${n} `));
    _assert.ok(!cmd.includes(tok));
  } finally { _rm(d, { recursive: true, force: true }); }
});

// #515 review: sandbox-mode cache key includes the harness env overrides.
_t('sandbox cache lookup honours harnessEnv install overrides (#515)', async () => {
  const d = _mk(_j(_td(), 'jsd-henv-'));
  const cacheRoot = _mk(_j(_td(), 'jsd-henv-cache-'));
  try {
    _wf(_j(d, 'package.json'), '{"name":"x"}'); _wf(_j(d, 'package-lock.json'), '{"lockfileVersion":3}');
    const conf = { enabled: true, dirs: ['.'], timeoutMs: 1000 };
    const { jsInstallHash: _h, detectJsInstall: _dj } = await import('./js-deps.mjs');
    const prodHash = _h(_dj(d), conf, { env: { NODE_ENV: 'production' } });
    const { mkdirSync: _md } = await import('node:fs');
    _md(_j(cacheRoot, prodHash, 'node_modules'), { recursive: true });
    const rows = await _ejd(d, { conf, cacheRoot, env: { NODE_ENV: 'production', PATH: '/usr/bin' }, harnessEnv: { NODE_ENV: 'development' }, platform: INSTALL_PLATFORM });
    _assert.ok(rows.some((r) => r.source === 'sandbox'), JSON.stringify(rows));
  } finally { _rm(d, { recursive: true, force: true }); _rm(cacheRoot, { recursive: true, force: true }); }
});

test('sandboxInstallCommand: cd survives a dash-leading dir and an inherited CDPATH (#539)', { skip: process.platform === 'win32' }, () => {
  const root = mkdtempSync(join(tmpdir(), 'jsd539-'));
  const decoy = mkdtempSync(join(tmpdir(), 'jsd539-cdpath-'));
  try {
    mkdirSync(join(root, '-pkg'));
    mkdirSync(join(decoy, '-pkg'));
    const cmd = sandboxInstallCommand('-pkg', ['pwd', []]);
    assert.match(cmd, /CDPATH= cd -- \.\/-pkg && /);
    const script = cmd.replace(/ env .* pwd\)$/, ' pwd)');
    const r = spawnSync('sh', ['-c', script], { cwd: root, encoding: 'utf8', env: { ...process.env, CDPATH: decoy } });
    assert.equal(r.status, 0, r.stderr);
    assert.ok(r.stdout.trim().endsWith('/-pkg'));
    assert.ok(!r.stdout.includes('jsd539-cdpath-'));
  } finally { rmSync(root, { recursive: true, force: true }); rmSync(decoy, { recursive: true, force: true }); }
});

// #529: crash injection. A child worker runs ensureJsDeps and is SIGKILLed mid-install /
// mid-publish; the next run in the same workspace / cache must recover.
const CRASH_CHILD = `
import { ensureJsDeps, resolveJsDepsConfig, setJsDepsRestoreHook } from ${JSON.stringify(new URL('./js-deps.mjs', import.meta.url).href)};
import { spawn } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
const [ws, cacheRoot, phase] = process.argv.slice(1);
const conf = resolveJsDepsConfig({ host: true }, { env: {} });
// Mid-restore: the production restore sets its own marker, then the worker dies mid-copy.
setJsDepsRestoreHook(({ dir }) => {
  mkdirSync(join(dir, 'node_modules', 'half'), { recursive: true });
  if (phase === 'restore') process.kill(process.pid, 'SIGKILL');
});
const spawnFn = (cmd, args, opts) => {
  mkdirSync(join(opts.cwd, 'node_modules', 'half'), { recursive: true });
  writeFileSync(join(opts.cwd, 'node_modules', 'half', 'index.js'), '/* partial */');
  if (phase === 'install') setImmediate(() => process.kill(process.pid, 'SIGKILL'));
  return spawn(process.execPath, ['-e', ''], { stdio: ['ignore', 'ignore', 'pipe'] });
};
await ensureJsDeps(ws, { platform: 'linux', conf, cacheRoot, env: { PATH: '/usr/bin:/bin' }, spawnFn });
`;
function runCrashChild(w, cacheRoot, phase) {
  return spawnSync(process.execPath, ['--input-type=module', '-e', CRASH_CHILD, w, cacheRoot, phase], { encoding: 'utf8', timeout: 20000 });
}

test('#529 crash injection: a worker killed mid-install leaves a marker; the next run redoes the install', { skip: process.platform === 'win32' }, async () => {
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  mkdirSync(join(w, '.git'));
  const cacheRoot = mkdtempSync(join(tmpdir(), 'jsd-crash-cache-'));
  const r = runCrashChild(w, cacheRoot, 'install');
  assert.equal(r.signal, 'SIGKILL', r.stderr);
  assert.ok(existsSync(join(w, 'node_modules', 'half')), 'partial tree left behind');
  const { jsDepsPendingMarker } = await import('./js-deps.mjs');
  assert.ok(existsSync(jsDepsPendingMarker(w, w)), 'pending marker survives the crash');
  assert.ok(!readdirSync(w).some((n) => n.startsWith('.nano-js-deps')), 'marker stays out of the worktree');
  // The crashed worker's detached installer outlives it briefly: recovery waits for it.
  const { pendingInstallerAlive } = await import('./js-deps.mjs');
  for (let i = 0; i < 100 && pendingInstallerAlive(jsDepsPendingMarker(w, w)); i++) await new Promise((res) => setTimeout(res, 50));
  // Without the marker, the partial node_modules would be taken as installed.
  let ran = 0;
  const spawnFn = (cmd, args, opts) => { ran++; assert.ok(!existsSync(join(opts.cwd, 'node_modules', 'half')), 'partial tree removed first'); const c = new EventEmitter(); c.stderr = new EventEmitter(); setImmediate(() => c.emit('close', 0)); return c; };
  const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn });
  assert.equal(ran, 1);
  assert.equal(rows[0].ok, true);
  assert.ok(!existsSync(jsDepsPendingMarker(w, w)), 'marker cleared on success');
  // A third run sees a complete tree and does nothing.
  assert.deepEqual(await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn: () => { throw new Error('must not spawn'); } }), []);
});

test('#529 crash injection: a worker killed mid-publish leaves staging the next run reclaims', { skip: process.platform === 'win32' }, async () => {
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const cacheRoot = mkdtempSync(join(tmpdir(), 'jsd-crash-cache-'));
  // Staging of a dead worker (crashed between the copy and the publish rename).
  const dead = spawnSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], { encoding: 'utf8' }).stdout;
  const stg = join(cacheRoot, `.tmp-abc123-${dead}-1`);
  mkdirSync(join(stg, 'node_modules', 'half'), { recursive: true });
  const spawnFn = () => { const c = new EventEmitter(); c.stderr = new EventEmitter(); setImmediate(() => c.emit('close', 1)); return c; };
  await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot, spawnFn });
  assert.ok(!existsSync(stg), 'abandoned staging reclaimed at the start of the next run');
});

test('#529 crash injection: a restore interrupted by a crash is redone, never taken as installed', { skip: process.platform === 'win32' }, async () => {
  const { jsDepsPendingMarker } = await import('./js-deps.mjs');
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  mkdirSync(join(w, '.git'));
  const cacheRoot = mkdtempSync(join(tmpdir(), 'jsd-crash-cache-'));
  const conf = resolveJsDepsConfig({ host: true }, { env: {} });
  const env = { PATH: '/usr/bin:/bin' };
  const hash = jsInstallHash(detectJsInstall(w), conf, { env: jsInstallEnv(env, {}) });
  mkdirSync(join(cacheRoot, hash, 'node_modules', 'full'), { recursive: true });
  writeFileSync(join(cacheRoot, hash, 'node_modules', 'full', 'index.js'), '');
  // A real worker killed mid-restore: the marker must come from the production path.
  const r = runCrashChild(w, cacheRoot, 'restore');
  assert.equal(r.signal, 'SIGKILL', r.stderr);
  const marker = jsDepsPendingMarker(w, w);
  assert.ok(existsSync(marker), 'the restore path sets the pending marker before copying');
  assert.ok(existsSync(join(w, 'node_modules', 'half')));
  const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf, cacheRoot, env, spawnFn: () => { throw new Error('must not spawn'); } });
  assert.equal(rows[0]?.source, 'cache', JSON.stringify(rows));
  assert.ok(existsSync(join(w, 'node_modules', 'full')));
  assert.ok(!existsSync(join(w, 'node_modules', 'half')), 'partial restore removed');
  assert.ok(!existsSync(marker));
});

test('#529 recovery defers while the crashed run\'s installer is still alive', { skip: process.platform === 'win32' }, async () => {
  const { jsDepsPendingMarker, processStartToken } = await import('./js-deps.mjs');
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  mkdirSync(join(w, '.git'));
  const live = spawnChild(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  try {
    const marker = jsDepsPendingMarker(w, w);
    mkdirSync(join(marker, '..'), { recursive: true });
    writeFileSync(marker, JSON.stringify({ worker: 1, installer: live.pid, start: processStartToken(live.pid) }));
    mkdirSync(join(w, 'node_modules', 'half'), { recursive: true });
    const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn: () => { throw new Error('must not spawn'); } });
    assert.equal(rows[0]?.source, 'skipped');
    assert.ok(existsSync(join(w, 'node_modules', 'half')), 'tree left alone while the installer lives');
    assert.ok(existsSync(marker));
    // A reused pid (different start token) is not the installer: recovery proceeds.
    writeFileSync(marker, JSON.stringify({ worker: 1, installer: live.pid, start: 'proc:1' }));
    let ran = 0;
    const spawnFn = () => { ran++; const c = new EventEmitter(); c.stderr = new EventEmitter(); setImmediate(() => c.emit('close', 0)); return c; };
    await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn });
    assert.equal(ran, 1);
    assert.ok(!existsSync(join(w, 'node_modules', 'half')));
  } finally { live.kill('SIGKILL'); }
});

test('#529 recovery keeps the marker and skips when the partial tree cannot be removed', { skip: process.platform === 'win32' || process.getuid?.() === 0 }, async () => {
  const { jsDepsPendingMarker } = await import('./js-deps.mjs');
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  mkdirSync(join(w, '.git'));
  const marker = jsDepsPendingMarker(w, w);
  mkdirSync(join(marker, '..'), { recursive: true }); writeFileSync(marker, '1\n');
  const locked = join(w, 'node_modules', 'pkg');
  mkdirSync(join(locked, 'sub'), { recursive: true });
  chmodSync(locked, 0o500);
  try {
    const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn: () => { throw new Error('must not spawn'); } });
    assert.equal(rows[0]?.source, 'skipped', JSON.stringify(rows));
    assert.ok(existsSync(marker), 'marker kept');
  } finally { chmodSync(locked, 0o700); }
});

test('#529 cancellation vs cleanup: an aborted install leaves no partial tree once ensureJsDeps returns', { skip: process.platform === 'win32' }, async () => {
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK });
  const ac = new AbortController();
  let installer = null;
  const spawnFn = (cmd, args, opts) => {
    // A real installer that keeps writing until killed.
    const child = installer = spawnChild(process.execPath, ['-e', `const fs=require('fs');fs.mkdirSync('node_modules/x',{recursive:true});setInterval(()=>fs.writeFileSync('node_modules/x/'+Date.now(),''),5)`], { cwd: opts.cwd, stdio: ['ignore', 'ignore', 'pipe'], detached: true });
    setTimeout(() => ac.abort(), 150);
    return child;
  };
  const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: resolveJsDepsConfig({ host: true }, { env: {} }), cacheRoot: null, spawnFn, signal: ac.signal });
  assert.equal(rows[0].ok, false);
  // On return the installer has exited and the partial tree is already gone.
  assert.ok(installer.exitCode != null || installer.signalCode != null, 'installer still running');
  assert.ok(!existsSync(join(w, 'node_modules')), 'partial node_modules not cleaned up');
  // Workspace cleanup right after return must not race a still-writing installer.
  rmSync(w, { recursive: true, force: true });
  await new Promise((r) => setTimeout(r, 100));
  assert.ok(!existsSync(w), 'installer recreated files after cleanup');
});

test('#529 start token: the ps fallback pins timezone and locale', async () => {
  const { START_TOKEN_PS_ENV } = await import('./js-deps.mjs');
  assert.deepEqual({ ...START_TOKEN_PS_ENV }, { TZ: 'UTC', LC_ALL: 'C', LANG: 'C' });
  const src = readFileSync(new URL('./js-deps.mjs', import.meta.url), 'utf8');
  assert.match(src, /'lstart=', '-p', String\(pid\)\], \{[^}]*env: \{ \.\.\.process\.env, \.\.\.START_TOKEN_PS_ENV \}/);
});

test('#529 a live installer from a crashed run stops processing and reports unconfirmed', { skip: process.platform === 'win32' }, async () => {
  const { jsDepsPendingMarker } = await import('./js-deps.mjs');
  const w = ws({ 'package.json': PKG, 'package-lock.json': LOCK, 'sub/package.json': PKG, 'sub/package-lock.json': LOCK });
  mkdirSync(join(w, '.git'));
  const live = spawnChild(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  try {
    const marker = jsDepsPendingMarker(w, w);
    mkdirSync(join(marker, '..'), { recursive: true });
    writeFileSync(marker, JSON.stringify({ worker: 1, installer: live.pid }));
    mkdirSync(join(w, 'node_modules', 'half'), { recursive: true });
    const rows = await ensureJsDeps(w, { platform: INSTALL_PLATFORM, conf: { ...resolveJsDepsConfig({ host: true }, { env: {} }), dirs: ['.', 'sub'] }, cacheRoot: null, spawnFn: () => { throw new Error('must not spawn'); } });
    assert.equal(rows.length, 1);
    assert.equal(rows[0].unconfirmed, true);
  } finally { live.kill('SIGKILL'); }
});

test('#529 launch handshake: an unrecorded launch is live within the grace, a stale nonce launcher never installs', { skip: process.platform === 'win32' }, async () => {
  const { pendingInstallerAlive, jsInstallLauncherArgv, LAUNCH_GRACE_MS } = await import('./js-deps.mjs');
  const d = mkdtempSync(join(tmpdir(), 'jsd-launch-'));
  const marker = join(d, 'pending');
  // Worker died before its bookkeeping: a fresh nonce marker defers, an old one does not.
  writeFileSync(marker, JSON.stringify({ worker: 999999999, nonce: 'n1' }));
  assert.equal(pendingInstallerAlive(marker, { alive: () => false }), true);
  assert.equal(pendingInstallerAlive(marker, { alive: () => false, now: Date.now() + LAUNCH_GRACE_MS + 1000 }), false);
  // Legacy/restore markers without a nonce: not live.
  writeFileSync(marker, JSON.stringify({ worker: 999999999 }));
  assert.equal(pendingInstallerAlive(marker, { alive: () => false }), false);
  // The launcher records itself BEFORE the command runs.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'n2' }));
  const probe = join(d, 'seen');
  const [cmd, args] = jsInstallLauncherArgv(marker, 'n2', process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(probe)}, require('fs').readFileSync(${JSON.stringify(marker)}, 'utf8'))`]);
  const r = spawnSync(cmd, args, { encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  const seen = JSON.parse(readFileSync(probe, 'utf8'));
  assert.equal(seen.nonce, 'n2');
  assert.ok(Number.isInteger(seen.installer) && seen.installer > 0);
  // A recovery replaced the marker (new nonce): the stale launcher exits without running.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'n3' }));
  rmSync(probe);
  const r2 = spawnSync(cmd, args, { encoding: 'utf8' });
  assert.equal(r2.status, 75);
  assert.ok(!existsSync(probe));
  // Exit codes are mirrored.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'n4' }));
  const [c3, a3] = jsInstallLauncherArgv(marker, 'n4', process.execPath, ['-e', 'process.exit(3)']);
  assert.equal(spawnSync(c3, a3).status, 3);
  rmSync(d, { recursive: true, force: true });
});

test('#529 launch claim: recovery revocation and launcher publication are exclusive; worker pid needs its start token', { skip: process.platform === 'win32' }, async () => {
  const { pendingInstallerAlive, jsInstallLauncherArgv, revokeLaunch, jsDepsLaunchClaim, LAUNCH_GRACE_MS } = await import('./js-deps.mjs');
  const d = mkdtempSync(join(tmpdir(), 'jsd-claim-'));
  const marker = join(d, 'pending');
  // A launcher that passed its nonce check but was paused: recovery revokes first, so the launcher exits 75.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'k1' }));
  assert.equal(revokeLaunch(marker), true);
  const probe = join(d, 'ran');
  const [cmd, args] = jsInstallLauncherArgv(marker, 'k1', process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(probe)}, '1')`]);
  assert.equal(spawnSync(cmd, args).status, 75);
  assert.ok(!existsSync(probe));
  // A launcher that claimed first: recovery cannot revoke while it lives.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'k2' }));
  writeFileSync(jsDepsLaunchClaim(marker, 'k2'), JSON.stringify({ launcher: process.pid, start: null }));
  assert.equal(revokeLaunch(marker), false);
  assert.equal(pendingInstallerAlive(marker, { now: Date.now() + LAUNCH_GRACE_MS + 1000 }), true);
  assert.equal(revokeLaunch(marker, { alive: () => false }), true);
  // A live worker pid without a matching start token does not extend the grace.
  writeFileSync(marker, JSON.stringify({ worker: 2, workerStart: 'proc:1', nonce: 'k3' }));
  const late = Date.now() + LAUNCH_GRACE_MS + 1000;
  assert.equal(pendingInstallerAlive(marker, { alive: () => true, startToken: () => 'proc:2', now: late }), false);
  assert.equal(pendingInstallerAlive(marker, { alive: () => true, startToken: () => 'proc:1', now: late }), true);
  writeFileSync(marker, JSON.stringify({ worker: 2, nonce: 'k4' }));
  assert.equal(pendingInstallerAlive(marker, { alive: () => true, startToken: () => 'proc:1', now: late }), false);
  rmSync(d, { recursive: true, force: true });
});

test('#529 revokeLaunch: an installer recorded in the marker never bypasses a live claim; an unreadable claim is unconfirmed', { skip: process.platform === 'win32' }, async () => {
  const { revokeLaunch, jsDepsLaunchClaim, LAUNCH_GRACE_MS } = await import('./js-deps.mjs');
  const { utimesSync } = await import('node:fs');
  const d = mkdtempSync(join(tmpdir(), 'jsd-claim2-'));
  const marker = join(d, 'pending');
  // Launcher published (installer + live claim) between the liveness check and the reread.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'p1', installer: process.pid, start: null }));
  writeFileSync(jsDepsLaunchClaim(marker, 'p1'), JSON.stringify({ launcher: process.pid, start: null }));
  assert.equal(revokeLaunch(marker), false);
  assert.equal(revokeLaunch(marker, { alive: () => false }), true);
  // Unreadable claim, however old: never revocable.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'p2' }));
  const c = jsDepsLaunchClaim(marker, 'p2');
  writeFileSync(c, '{"launc');
  const old = (Date.now() - LAUNCH_GRACE_MS * 4) / 1000;
  utimesSync(c, old, old);
  assert.equal(revokeLaunch(marker), false);
  // A fresh nonce launch is revoked with a complete claim, no temp left behind.
  writeFileSync(marker, JSON.stringify({ worker: 1, nonce: 'p3' }));
  assert.equal(revokeLaunch(marker), true);
  assert.equal(JSON.parse(readFileSync(jsDepsLaunchClaim(marker, 'p3'), 'utf8')).revoked, true);
  assert.ok(!readdirSync(d).some((f) => f.endsWith('.tmp')));
  rmSync(d, { recursive: true, force: true });
});

test('#529 a SIGKILLed launcher whose installer child survives keeps the launch live until the group is gone', { skip: process.platform === 'win32' }, async () => {
  const { pendingInstallerAlive, revokeLaunch, jsInstallLauncherArgv, LAUNCH_GRACE_MS } = await import('./js-deps.mjs');
  const d = mkdtempSync(join(tmpdir(), 'jsd-orphan-'));
  const marker = join(d, 'pending');
  const ticks = join(d, 'ticks');
  writeFileSync(marker, JSON.stringify({ worker: 999999999, nonce: 'o1' }));
  const [cmd, args] = jsInstallLauncherArgv(marker, 'o1', process.execPath, ['-e', `const fs=require('fs');setInterval(()=>fs.appendFileSync(${JSON.stringify(ticks)},'.'),20)`]);
  const launcher = spawnChild(cmd, args, { detached: true, stdio: 'ignore' });
  try {
    for (let i = 0; i < 200 && !existsSync(ticks); i++) await new Promise((r) => setTimeout(r, 25));
    assert.ok(existsSync(ticks), 'installer child started');
    launcher.kill('SIGKILL');
    await new Promise((r) => launcher.once('exit', r));
    const before = readFileSync(ticks, 'utf8').length;
    await new Promise((r) => setTimeout(r, 120));
    assert.ok(readFileSync(ticks, 'utf8').length > before, 'child still writing after launcher death');
    const late = Date.now() + LAUNCH_GRACE_MS + 1000;
    assert.equal(pendingInstallerAlive(marker, { now: late }), true);
    assert.equal(revokeLaunch(marker), false);
    process.kill(-launcher.pid, 'SIGKILL');
    for (let i = 0; i < 100; i++) { try { process.kill(-launcher.pid, 0); } catch { break; } await new Promise((r) => setTimeout(r, 20)); }
    assert.equal(pendingInstallerAlive(marker, { now: late }), false);
    assert.equal(revokeLaunch(marker), true);
  } finally { try { process.kill(-launcher.pid, 'SIGKILL'); } catch { /* gone */ } rmSync(d, { recursive: true, force: true }); }
});

test('#529 runInstall: a SIGKILLed launcher never reports a confirmed failure while its installer child may still write', { skip: process.platform === 'win32' }, async () => {
  const { runInstall, jsInstallLauncherArgv } = await import('./js-deps.mjs');
  const d = mkdtempSync(join(tmpdir(), 'jsd-runinst-'));
  const marker = join(d, 'pending');
  const ticks = join(d, 'ticks');
  writeFileSync(marker, JSON.stringify({ worker: process.pid, nonce: 'r1' }));
  const [cmd, args] = jsInstallLauncherArgv(marker, 'r1', process.execPath, ['-e', `const fs=require('fs');fs.closeSync(2);setInterval(()=>fs.appendFileSync(${JSON.stringify(ticks)},'.'),20)`]);
  let pid = null;
  try {
    const p = runInstall(cmd, args, { cwd: d, env: process.env, timeoutMs: 60_000, onSpawn: (x) => {
      pid = x;
      (async () => { for (let i = 0; i < 200 && !existsSync(ticks); i++) await new Promise((r) => setTimeout(r, 25)); process.kill(x, 'SIGKILL'); })();
    } });
    const r = await p;
    assert.equal(r.ok, false);
    // Confirmed only once the whole group is gone: the child no longer writes.
    let groupGone = false; try { process.kill(-pid, 0); } catch { groupGone = true; }
    assert.equal(groupGone, true, 'installer group gone before runInstall resolves');
    const n = readFileSync(ticks, 'utf8').length;
    await new Promise((res) => setTimeout(res, 120));
    assert.equal(readFileSync(ticks, 'utf8').length, n, 'no writes after a confirmed failure');
    // A group that cannot be confirmed gone is reported unconfirmed (cleanup is skipped).
    const r2 = await runInstall(process.execPath, ['-e', 'process.exit(3)'], { cwd: d, env: process.env, timeoutMs: 60_000, groupAlive: () => true });
    assert.equal(r2.ok, false);
    assert.equal(r2.unconfirmed, true);
    // The group vanishing after the drain deadline still triggers onExit (review r4983204615).
    let alive = true; let exited = null;
    const r3 = await runInstall(process.execPath, ['-e', 'process.exit(3)'], { cwd: d, env: process.env, timeoutMs: 60_000, groupAlive: () => alive, onExit: (x) => { exited = x; } });
    assert.equal(r3.unconfirmed, true);
    assert.equal(exited, null, 'not unrecorded while the group survives');
    alive = false;
    for (let i = 0; i < 100 && exited == null; i++) await new Promise((res) => setTimeout(res, 50));
    assert.ok(exited, 'onExit fires once the group is confirmed gone');
  } finally { if (pid) { try { process.kill(-pid, 'SIGKILL'); } catch { /* gone */ } } rmSync(d, { recursive: true, force: true }); }
});

test('#529 runInstall: an already-aborted signal with a failing spawn resolves aborted (no ReferenceError, no unhandled error)', async () => {
  const { runInstall } = await import('./js-deps.mjs');
  const ac = new AbortController(); ac.abort();
  const r = await runInstall('nano-no-such-installer-xyz', [], { cwd: '/nonexistent-nano-dir-529', env: process.env, timeoutMs: 60_000, signal: ac.signal });
  assert.equal(r.ok, false);
  assert.match(r.error, /aborted/);
});
