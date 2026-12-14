// Issue #507: JS dependency pre-install and Biome home redirect.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, existsSync, rmSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventEmitter } from 'node:events';
import { detectJsInstall, jsInstallArgv, resolveJsDepsConfig, ensureJsDeps } from './js-deps.mjs';
import { resolveBuildEnvConfig, buildJobEnv } from './build-env.mjs';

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
  assert.equal(resolveJsDepsConfig({ scripts: true }).scripts, true);
  assert.equal(resolveJsDepsConfig({}, { env: { NANO_JS_DEPS: 'off' } }).enabled, false);
  assert.deepEqual(resolveJsDepsConfig({ dirs: ['web', '../x', '/abs'] }, { env: { NANO_JS_DEPS_DIRS: 'ui' } }).dirs, ['.', 'web', 'ui']);
});

test('ensureJsDeps runs a real npm ci, then restores from the lockfile-hash cache', async () => {
  const cacheRoot = mkdtempSync(join(tmpdir(), 'jsdeps-cache-'));
  const conf = resolveJsDepsConfig({}, { env: {} });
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
  const r = await ensureJsDeps(a, { conf: resolveJsDepsConfig({}, { env: {} }), cacheRoot: null, spawnFn });
  assert.equal(r[0].ok, false); assert.match(r[0].error, /exit 1/);
});

test('Biome home and logs are per-run dirs created before the agent starts', async () => {
  const env = buildJobEnv(resolveBuildEnvConfig({}, { env: {} }), { buildDir: '/run/build', inheritedEnv: {} });
  assert.equal(env.BIOME_HOME, '/run/build/biome');
  assert.equal(env.BIOME_LOG_PATH, '/run/build/biome/logs');
  const d = mkdtempSync(join(tmpdir(), 'jsdeps-b-'));
  await ensureJsDeps(d, { conf: { enabled: false }, env: { BIOME_HOME: join(d, 'b'), BIOME_LOG_PATH: join(d, 'b', 'logs') } });
  assert.ok(existsSync(join(d, 'b', 'logs')));
});
