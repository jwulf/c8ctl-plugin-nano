import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, readFileSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { alireEnv, alireJobDirs, alireJobEnv, alireProvisionEnabled, detectAlireCrate, devShmAvailable, hostAlireSettingsDir, planAlireProvision, provisionAlire, withAlireNote } from './alire-provision.mjs';

const tmp = () => mkdtempSync(join(tmpdir(), 'alire-'));
const quiet = { warn() {}, info() {} };

test('planner: settings, toolchain select only when none, update, dependency fetch', () => {
  assert.deepEqual(planAlireProvision({ toolchainSelected: false }).map((s) => s.name), ['settings', 'toolchain', 'update', 'fetch']);
  assert.deepEqual(planAlireProvision({ toolchainSelected: true }).map((s) => s.name), ['settings', 'update', 'fetch']);
  for (const s of planAlireProvision()) assert.equal(s.args[0], '-n');
  assert.deepEqual(planAlireProvision().at(-1).args, ['-n', 'build', '--stop-after=post-fetch']);
});

test('job env: private settings dir and XDG_RUNTIME_DIR under the job TMPDIR', () => {
  const d = alireJobDirs('/j/tmp');
  assert.deepEqual(alireJobEnv(d), { ALIRE_SETTINGS_DIR: '/j/tmp/alire-settings', XDG_RUNTIME_DIR: '/j/tmp/xdg-runtime' });
  assert.deepEqual(alireJobEnv(alireJobDirs(null)), {});
});

test('detect: alire.toml regular file only', () => {
  const d = tmp();
  assert.equal(detectAlireCrate(d), false);
  writeFileSync(join(d, 'x'), '');
  symlinkSync(join(d, 'x'), join(d, 'alire.toml'));
  assert.equal(detectAlireCrate(d), false);
  const e = tmp(); writeFileSync(join(e, 'alire.toml'), 'name = "x"\n');
  assert.equal(detectAlireCrate(e), true);
});

test('host settings dir, off switch, /dev/shm check', () => {
  assert.equal(hostAlireSettingsDir({ ALIRE_SETTINGS_DIR: '/s' }, '/h'), '/s');
  assert.equal(hostAlireSettingsDir({}, '/h'), '/h/.config/alire');
  assert.equal(alireProvisionEnabled({ NANO_ALIRE_PROVISION: 'off' }), false);
  assert.equal(alireProvisionEnabled({}), true);
  assert.equal(devShmAvailable({ platform: 'darwin' }), null);
  assert.equal(devShmAvailable({ platform: 'linux', exists: () => false }), false);
  assert.equal(devShmAvailable({ platform: 'linux', exists: () => true, canWrite: () => true }), true);
});

test('provision: runs the plan on the host with the job env and seeds host settings', async () => {
  const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), 'name = "x"\n');
  const jt = tmp(); const hs = tmp(); writeFileSync(join(hs, 'settings.toml'), '[toolchain]\n');
  const calls = [];
  const run = async (cmd, args, o) => { calls.push({ cmd, args, o }); return { code: 0, stdout: '', stderr: '' }; };
  const r = await provisionAlire(ws, { jobTmpDir: jt, run, logger: quiet, env: {}, hostSettingsDir: hs, shm: () => true });
  assert.equal(r.status, 'provisioned');
  assert.deepEqual(calls.map((c) => c.args[1]), ['settings', 'update', 'build']);
  for (const c of calls) { assert.equal(c.cmd, 'alr'); assert.equal(c.o.cwd, ws); assert.equal(c.o.env.ALIRE_SETTINGS_DIR, join(jt, 'alire-settings')); assert.equal(c.o.env.XDG_RUNTIME_DIR, join(jt, 'xdg-runtime')); }
  assert.equal(readFileSync(join(jt, 'alire-settings', 'settings.toml'), 'utf8'), '[toolchain]\n');
  assert.deepEqual(alireEnv(r), { ALIRE_SETTINGS_DIR: join(jt, 'alire-settings'), XDG_RUNTIME_DIR: join(jt, 'xdg-runtime') });
});

test('provision: no crate → nothing; failure → note + env, never throws; logs missing /dev/shm', async () => {
  assert.equal((await provisionAlire(tmp(), { jobTmpDir: tmp(), run: async () => assert.fail() })).status, 'none');
  const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), '');
  const warns = [];
  const r = await provisionAlire(ws, { jobTmpDir: tmp(), run: async () => ({ code: 1, stdout: '', stderr: 'boom' }), logger: { warn: (m) => warns.push(m), info() {} }, env: {}, hostSettingsDir: tmp(), shm: () => false });
  assert.equal(r.status, 'failed');
  assert.match(r.error, /dependencies.shared false failed: boom/);
  assert.ok(warns.some((w) => /\/dev\/shm/.test(w)));
  assert.match(alireEnv(r).NANO_ALIRE_UNAVAILABLE, /boom/);
  const env = { task: { prompt: 'p' } };
  const out = withAlireNote(env, r);
  assert.match(out.task.prompt, /## Alire environment[\s\S]*boom[\s\S]*\/dev\/shm/);
  assert.equal(withAlireNote(out, r), out);
  assert.equal(env.task.prompt, 'p');
});
