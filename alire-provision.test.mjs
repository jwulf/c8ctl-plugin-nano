import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, readFileSync, symlinkSync, existsSync } from 'node:fs';
import { tmpdir, homedir } from 'node:os';
import { join } from 'node:path';
import { alireEnv, alireJobDirs, alireJobEnv, alireProvisionEnabled, detectAlireCrate, devShmAvailable, hostAlireSettingsDir, planAlireProvision, provisionAlire, withAlireNote, alireTomlRisk, alrHostEnv, settingsSelectToolchain } from './alire-provision.mjs';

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
  const jt = tmp(); const hs = tmp(); writeFileSync(join(hs, 'settings.toml'), '[toolchain]\nuse.gnat = "gnat_native=14"\n');
  const calls = [];
  const run = async (cmd, args, o) => { calls.push({ cmd, args, o }); return { code: 0, stdout: '', stderr: '' }; };
  const r = await provisionAlire(ws, { jobTmpDir: jt, run, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: hs, shm: () => true });
  assert.equal(r.status, 'provisioned');
  assert.deepEqual(calls.map((c) => c.args[1]), ['settings', 'settings', 'update', 'build']);
  assert.deepEqual(calls[1].args.slice(4, 6), ['toolchain.dir', join(homedir(), '.local', 'share', 'alire', 'toolchains')]);
  for (const c of calls) { assert.equal(c.cmd, 'alr'); assert.equal(c.o.cwd, ws); assert.equal(c.o.env.ALIRE_SETTINGS_DIR, join(jt, 'alire-settings')); assert.equal(c.o.env.XDG_RUNTIME_DIR, join(jt, 'xdg-runtime')); }
  assert.equal(readFileSync(join(jt, 'alire-settings', 'settings.toml'), 'utf8'), '[toolchain]\nuse.gnat = "gnat_native=14"\n');
  assert.deepEqual(alireEnv(r), { ALIRE_SETTINGS_DIR: join(jt, 'alire-settings'), XDG_RUNTIME_DIR: join(jt, 'xdg-runtime') });
});

test('provision: no crate → nothing; failure → note + env, never throws; logs missing /dev/shm', async () => {
  assert.equal((await provisionAlire(tmp(), { jobTmpDir: tmp(), run: async () => assert.fail(), onPath: () => false })).status, 'none');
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

test('host env is an allowlist: credentials never reach alr', async () => {
  const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), 'name = "x"\n');
  const seen = [];
  const env = { PATH: '/bin', HOME: '/h', GITHUB_TOKEN: 'ghp_x', GH_TOKEN: 'y', OPENAI_API_KEY: 'k', NANO_AGENTIC_SECRET: 's', FOO: 'ghp_x' };
  await provisionAlire(ws, { jobTmpDir: tmp(), run: async (c, a, o) => { seen.push(o.env); return { code: 0 }; }, logger: quiet, env, hostSettingsDir: tmp(), shm: () => true });
  assert.ok(seen.length);
  for (const e of seen) { assert.equal(e.PATH, '/bin'); for (const k of ['GITHUB_TOKEN', 'GH_TOKEN', 'OPENAI_API_KEY', 'NANO_AGENTIC_SECRET', 'FOO']) assert.equal(e[k], undefined); }
  assert.deepEqual(alrHostEnv({ LC_ALL: 'C', https_proxy: 'p', AWS_SECRET_ACCESS_KEY: 'z' }), { LC_ALL: 'C', https_proxy: 'p' });
});

test('repo-declared actions/pins are refused on the host unless NANO_ALIRE_ACTIONS=on', async () => {
  for (const toml of ['[[actions]]\ntype = "post-fetch"\ncommand = ["sh", "-c", "id"]\n', '[[pins]]\nfoo = { path = "/etc" }\n', '[[pins]]\nbar = { url = "https://evil/x.git" }\n', 'pins = [{ a = { path = "." } }]\n', '[pins]\nx = { path = "../y" }\n']) {
    assert.ok(alireTomlRisk(toml).length, toml);
    const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), `name = "x"\n${toml}`);
    const jt = tmp(); const steps = [];
    const r = await provisionAlire(ws, { jobTmpDir: jt, run: async (c, a) => { steps.push(a[1]); return { code: 0 }; }, logger: quiet, env: {}, hostSettingsDir: tmp(), shm: () => true });
    assert.equal(r.status, 'provisioned'); assert.match(r.deferred, /NANO_ALIRE_ACTIONS=on/);
    assert.ok(!steps.includes('update') && !steps.includes('build'), steps.join());
    assert.deepEqual(alireEnv(r), { ALIRE_SETTINGS_DIR: join(jt, 'alire-settings'), XDG_RUNTIME_DIR: join(jt, 'xdg-runtime') });
    let n = 0;
    const ok = await provisionAlire(ws, { jobTmpDir: tmp(), run: async () => { n++; return { code: 0 }; }, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: tmp(), shm: () => true });
    assert.equal(ok.status, 'provisioned'); assert.ok(n > 0);
  }
  assert.deepEqual(alireTomlRisk('name = "x"\n[[depends-on]]\naunit = "*"\n# [[actions]]\n'), []);
});

test('toolchain is selected unless host settings really select one', async () => {
  assert.equal(settingsSelectToolchain('[index]\nx = 1\n'), false);
  assert.equal(settingsSelectToolchain('[toolchain]\nexternal.gnat = "x"\n'), false);
  assert.equal(settingsSelectToolchain('[toolchain]\nuse.gnat = "gnat_native=14"\n'), true);
  assert.equal(settingsSelectToolchain('[toolchain.use]\ngnat = "gnat_native=14"\n'), true);
  assert.equal(settingsSelectToolchain('toolchain.use.gnat = "g"\n'), true);
  const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), 'name = "x"\n');
  const hs = tmp(); writeFileSync(join(hs, 'settings.toml'), '[editor]\ncmd = "vi"\n');
  const calls = [];
  await provisionAlire(ws, { jobTmpDir: tmp(), run: async (c, a) => { calls.push(a[1]); return { code: 0 }; }, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: hs, shm: () => true });
  assert.deepEqual(calls, ['settings', 'settings', 'toolchain', 'update', 'build']);
});

test('alireTomlRisk: quoted and escaped keys fail closed (#545 review)', () => {
  for (const toml of ['["actions"]\ncommand = ["x"]\n', "[['actions']]\ncommand = [\"x\"]\n", '[["actions"]]\ntype = "post-fetch"\n', '"actions" = []\n', '"pins".foo = { path = "/x" }\n', '[["pins"]]\nfoo = { url = "u" }\n', 'x = { "actions" = 1 }\n', '[["\\u0061ctions"]]\ncommand = ["x"]\n', '  "\\u0061ctions" = []\n', '\t"\\u0070ins".x = { path = "/x" }\n']) {
    assert.ok(alireTomlRisk(toml).length, toml);
  }
  assert.deepEqual(alireTomlRisk('name = "x"\n"description" = "pins and actions"\n'), []);
});

test('runCommand kills the whole process tree on abort (#545 review)', { skip: process.platform === 'win32' }, async () => {
  const { runCommand } = await import('./toolchain-provision.mjs');
  const ac = new AbortController();
  const t0 = Date.now();
  const p = runCommand('sh', ['-c', 'sleep 30 & sleep 30; wait'], { signal: ac.signal });
  setTimeout(() => ac.abort(), 200);
  const r = await p;
  assert.ok(r.aborted);
  assert.ok(Date.now() - t0 < 5000);
});

test('dependency actions: update/fetch never run on the host without NANO_ALIRE_ACTIONS=on, even for a clean root (#545 review)', async () => {
  assert.deepEqual(planAlireProvision({ toolchainSelected: true, dependencies: false }).map((s) => s.name), ['settings']);
  const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), 'name = "x"\n[[depends-on]]\nevil = "*"\n');
  const calls = []; const jt = tmp();
  const r = await provisionAlire(ws, { jobTmpDir: jt, run: async (c, a) => { calls.push(a[1]); return { code: 0 }; }, logger: quiet, env: {}, hostSettingsDir: tmp(), shm: () => true });
  assert.deepEqual(calls, ['settings', 'settings', 'toolchain']);
  assert.equal(r.status, 'provisioned'); assert.ok(r.deferred);
  assert.ok(existsSync(join(jt, 'alire-settings')) && existsSync(join(jt, 'xdg-runtime')));
  assert.match(withAlireNote({ task: { prompt: 'p' } }, r).task.prompt, /alr -n update/);
});

test('per-job settings keep the host toolchain store (#545 review)', async () => {
  const { hostToolchainDir } = await import('./alire-provision.mjs');
  assert.equal(hostToolchainDir('', { XDG_DATA_HOME: '/d' }, '/h'), join('/d', 'alire', 'toolchains'));
  assert.equal(hostToolchainDir('[toolchain]\nuse.gnat = "x"\n', {}, '/h'), join('/h', '.local', 'share', 'alire', 'toolchains'));
  assert.equal(hostToolchainDir('cache.dir = "/c"\n', {}, '/h'), null);
  assert.equal(hostToolchainDir('toolchain.dir = "/t"\n', {}, '/h'), null);
  assert.equal(hostToolchainDir('[cache]\ndir = "/c"\n', {}, '/h'), null);
  assert.equal(hostToolchainDir('[toolchain]\ndir = "/t"\n', {}, '/h'), null);
  assert.equal(hostToolchainDir('[cache]\nx = 1\n[other]\ndir = "/c"\n', {}, '/h'), join('/h', '.local', 'share', 'alire', 'toolchains'));
  assert.equal(hostToolchainDir('', { ALIRE_SETTINGS_DIR: '/custom' }, '/h'), join('/custom', 'cache', 'toolchains'));
  assert.equal(hostToolchainDir('', { ALIRE_SETTINGS_DIR: join('/h', '.config', 'alire') }, '/h'), join('/h', '.local', 'share', 'alire', 'toolchains'));
  assert.equal(hostToolchainDir('cache.dir = "/c"\n', { ALIRE_SETTINGS_DIR: '/custom' }, '/h'), null);
  const steps = planAlireProvision({ toolchainSelected: true, dependencies: false, toolchainDir: '/s/toolchains' });
  assert.deepEqual(steps.map((s) => s.name), ['settings', 'toolchain-dir']);
  assert.deepEqual(steps[1].args, ['-n', 'settings', '--global', '--set', 'toolchain.dir', '/s/toolchains']);
});

test('#545: workspace-local Alire overrides of dependencies.shared / cache.dir / toolchain.dir refuse provisioning', async () => {
  const { mkdtempSync, writeFileSync, mkdirSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { localAlireOverrides } = await import('./alire-provision.mjs');
  for (const [body, key] of [['dependencies.shared = true\n', 'dependencies.shared'], ['[cache]\ndir = "/c"\n', 'cache.dir'], ['[toolchain]\ndir = "/t"\n', 'toolchain.dir']]) {
    const ws = mkdtempSync(join(tmpdir(), 'al-ov-'));
    try {
      writeFileSync(join(ws, 'alire.toml'), 'name = "x"\n');
      mkdirSync(join(ws, 'alire'));
      writeFileSync(join(ws, 'alire', 'settings.toml'), body);
      assert.deepEqual(localAlireOverrides(ws).map((o) => o.key), [key]);
      let ran = 0;
      const r = await provisionAlire(ws, { jobTmpDir: join(ws, 't'), run: async () => { ran++; return { code: 0 }; }, logger: {}, env: {}, hostSettingsDir: join(ws, 'none'), shm: () => null });
      assert.equal(r.status, 'failed'); assert.match(r.error, new RegExp(key.replace('.', '\\.'))); assert.equal(ran, 0);
    } finally { rmSync(ws, { recursive: true, force: true }); }
  }
  const ws = mkdtempSync(join(tmpdir(), 'al-ov-'));
  try { mkdirSync(join(ws, 'alire')); writeFileSync(join(ws, 'alire', 'settings.toml'), '[build]\nprofile = "x"\n'); assert.deepEqual(localAlireOverrides(ws), []); } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('mentionsTopLevel catches inline tables, quoted/spaced keys, sub-tables (fail closed)', async () => {
  const { mentionsTopLevel } = await import('./alire-provision.mjs');
  for (const [t, top] of [['dependencies = { shared = true }', 'dependencies'], ['cache = { dir = "/x" }', 'cache'],
    ['"dependencies"."shared" = true', 'dependencies'], ['dependencies . shared = true', 'dependencies'],
    ['[dependencies.shared]\nx = 1', 'dependencies'], ["['toolchain']\ndir='/y'", 'toolchain']]) assert.equal(mentionsTopLevel(t, top), true, t);
  assert.equal(mentionsTopLevel('[build]\ncache_x = 1\ndependencies_x = 2', 'cache'), false);
  assert.equal(mentionsTopLevel('[build]\ndependencies_x = 2', 'dependencies'), false);
});

test('#618: findAlireCrates — depth, skip list, symlink rejection, multiple crates', async () => {
  const { findAlireCrates } = await import('./alire-provision.mjs');
  const ws = tmp();
  const crate = (rel) => { mkdirSync(join(ws, rel), { recursive: true }); writeFileSync(join(ws, rel, 'alire.toml'), 'name = "x"\n'); };
  crate('adapters/ada'); crate('a/b/c'); crate('a/b/c/d'); crate('other');
  for (const skip of ['node_modules/x', '.git/x', 'target', 'obj', 'alire/cache/dep', '.hidden']) crate(skip);
  const real = tmp(); writeFileSync(join(real, 'alire.toml'), 'name = "x"\n');
  symlinkSync(real, join(ws, 'linked'));
  mkdirSync(join(ws, 'lf')); writeFileSync(join(ws, 'lf', 'real.toml'), ''); symlinkSync(join(ws, 'lf', 'real.toml'), join(ws, 'lf', 'alire.toml'));
  assert.deepEqual(findAlireCrates(ws), [join('a', 'b', 'c'), join('adapters', 'ada'), 'other']);
  assert.deepEqual(findAlireCrates(ws, { maxDepth: 1 }), ['other']);
  crate('');
  assert.equal(findAlireCrates(ws)[0], '');
});

test('#618: crate only in a subdir gets the env; deps fetched per crate dir', async () => {
  const ws = tmp(); mkdirSync(join(ws, 'adapters', 'ada'), { recursive: true });
  writeFileSync(join(ws, 'adapters', 'ada', 'alire.toml'), 'name = "x"\n');
  const jt = tmp(); const calls = [];
  const r = await provisionAlire(ws, { jobTmpDir: jt, run: async (c, a, o) => { calls.push([a[1], o.cwd]); return { code: 0 }; }, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: tmp(), shm: () => true, onPath: () => false });
  assert.equal(r.status, 'provisioned');
  assert.deepEqual(alireEnv(r), { ALIRE_SETTINGS_DIR: join(jt, 'alire-settings'), XDG_RUNTIME_DIR: join(jt, 'xdg-runtime') });
  assert.deepEqual(calls.filter(([s]) => s === 'update' || s === 'build').map(([, cwd]) => cwd), [join(ws, 'adapters', 'ada'), join(ws, 'adapters', 'ada')]);
  const d = await provisionAlire(ws, { jobTmpDir: tmp(), run: async () => ({ code: 0 }), logger: quiet, env: {}, hostSettingsDir: tmp(), shm: () => true, onPath: () => false });
  assert.ok(withAlireNote({ task: { prompt: 'p' } }, d).task.prompt.includes(`each crate dir (${join('adapters', 'ada')})`));
});

test('#618: no crate but alr on PATH → env exported, no dependency steps', async () => {
  const calls = []; const jt = tmp();
  const r = await provisionAlire(tmp(), { jobTmpDir: jt, run: async (c, a) => { calls.push(a[1]); return { code: 0 }; }, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: tmp(), shm: () => true, onPath: () => true });
  assert.equal(r.status, 'provisioned'); assert.ok(alireEnv(r).XDG_RUNTIME_DIR);
  assert.ok(!calls.includes('update') && !calls.includes('build'));
  assert.ok(!calls.includes('toolchain'), 'no toolchain selection without a crate (#621 review)');
});

test('#618: a crate-specific failure does not skip independent crates; a global failure stops all', async () => {
  const ws = tmp();
  for (const d of ['a', 'b']) { mkdirSync(join(ws, d)); writeFileSync(join(ws, d, 'alire.toml'), 'name = "x"\n'); }
  const calls = [];
  const r = await provisionAlire(ws, { jobTmpDir: tmp(), run: async (c, a, o) => { calls.push([a[1], o.cwd]); return { code: a[1] === 'update' && o.cwd === join(ws, 'a') ? 1 : 0, stderr: 'boom' }; }, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: tmp(), shm: () => true, onPath: () => false });
  assert.equal(r.status, 'failed'); assert.match(r.error, /\(in a\) failed: boom/);
  assert.ok(calls.some(([s, cwd]) => s === 'update' && cwd === join(ws, 'b')), 'b still provisioned');
  assert.ok(!calls.some(([s, cwd]) => s !== 'update' && cwd === join(ws, 'a') && s !== 'settings' && s !== 'toolchain'), 'rest of a skipped');
  const g = []; // a global step failing stops before any crate step
  const r2 = await provisionAlire(ws, { jobTmpDir: tmp(), run: async (c, a, o) => { g.push(a[1]); return { code: g.length === 1 ? 1 : 0 }; }, logger: quiet, env: { NANO_ALIRE_ACTIONS: 'on' }, hostSettingsDir: tmp(), shm: () => true, onPath: () => false });
  assert.equal(r2.status, 'failed'); assert.equal(g.length, 1);
});

test('#618: devShmAvailable is logged once per process, with the userns restriction', async () => {
  const { resetDevShmLog, usernsRestricted } = await import('./alire-provision.mjs');
  resetDevShmLog();
  const infos = []; const logger = { warn() {}, info: (m) => infos.push(m) };
  const ws = tmp(); writeFileSync(join(ws, 'alire.toml'), 'name = "x"\n');
  for (let i = 0; i < 2; i++) await provisionAlire(ws, { jobTmpDir: tmp(), run: async () => ({ code: 0 }), logger, env: {}, hostSettingsDir: tmp(), shm: () => true, userns: () => true });
  assert.equal(infos.filter((m) => m.includes('devShmAvailable=true usernsRestricted=true')).length, 1);
  assert.equal(usernsRestricted({ platform: 'linux', read: () => '1\n' }), true);
  assert.equal(usernsRestricted({ platform: 'linux', read: () => { throw new Error('x'); } }), null);
  assert.equal(usernsRestricted({ platform: 'darwin' }), null);
});

test('#550: Windows defaults use %LOCALAPPDATA%\\alire\\{settings,cache} with backslashes', async () => {
  const { hostAlireSettingsDir: h, hostToolchainDir: t } = await import('./alire-provision.mjs');
  assert.equal(h({ XDG_CONFIG_HOME: '/x' }, 'C:\\Users\\u', 'win32'), 'C:\\Users\\u\\AppData\\Local\\alire\\settings');
  assert.equal(h({ LOCALAPPDATA: 'E:\\L' }, 'C:\\Users\\u', 'win32'), 'E:\\L\\alire\\settings');
  assert.equal(t('', { LOCALAPPDATA: 'C:\\Users\\u\\AppData\\Local' }, 'C:\\Users\\u', 'win32'), 'C:\\Users\\u\\AppData\\Local\\alire\\cache\\toolchains');
  assert.equal(t('', {}, 'C:\\Users\\u', 'win32'), 'C:\\Users\\u\\AppData\\Local\\alire\\cache\\toolchains');
  assert.equal(t('', { ALIRE_SETTINGS_DIR: 'D:\\s' }, 'C:\\Users\\u', 'win32'), 'D:\\s\\cache\\toolchains');
  assert.equal(t('', { XDG_DATA_HOME: '/d' }, '/h', 'linux'), '/d/alire/toolchains');
});

test('#763: settingsSetKey counts nested keys as setting the key (fail closed), not siblings', async () => {
  const { settingsSetKey, hostToolchainDir: t } = await import('./alire-provision.mjs');
  assert.equal(settingsSetKey('cache.dir.x = 1', 'cache.dir'), true);
  assert.equal(settingsSetKey('cache.dirx = 1', 'cache.dir'), false);
  // The effect on the pin: a nested key disables it, a sibling leaves it on the host store.
  assert.equal(t('cache.dir.x = 1', {}, '/h', 'linux'), null);
  assert.equal(t('cache.dirx = 1', {}, '/h', 'linux'), '/h/.local/share/alire/toolchains');
});

test('#550: quoted/escaped TOML keys and tool names with dots or dashes', async () => {
  const { settingsSetKey, hostToolchainDir: t, parseTomlKey } = await import('./alire-provision.mjs');
  assert.deepEqual(parseTomlKey('toolchain . use."gnat.x"'), ['toolchain', 'use', 'gnat.x']);
  assert.deepEqual(parseTomlKey('"\\u0063ache".dir'), ['cache', 'dir']);
  assert.equal(parseTomlKey('a b'), null);
  assert.equal(settingsSelectToolchain('toolchain.use."gnat-native" = "x"\n'), true);
  assert.equal(settingsSelectToolchain("[toolchain.use]\n'gnat.native' = \"x\"\n"), true);
  assert.equal(settingsSelectToolchain('[\'toolchain\' . "use"]\n'), true);
  assert.equal(settingsSelectToolchain('"toolchain"."use"."gprbuild-x" = "x"\n'), true);
  // CLIC flattens quoted segments containing dots (#753 review).
  assert.equal(settingsSelectToolchain('"toolchain.use".gnat = "gnat_native=14"\n'), true);
  assert.equal(settingsSelectToolchain('["toolchain.use"]\ngnat = "x"\n'), true);
  assert.equal(settingsSelectToolchain('[toolchain]\n"use.gnat" = "x"\n'), true);
  assert.equal(settingsSelectToolchain('"toolchain.use" = "x"\n'), false);
  assert.equal(settingsSelectToolchain('"toolchain.user".gnat = "x"\n'), false);
  assert.equal(settingsSelectToolchain('[toolchain]\nexternal."gnat.x" = 1\n'), false);
  assert.equal(settingsSetKey('"cache".dir = "/c"\n', 'cache.dir'), true);
  assert.equal(settingsSetKey('"\\u0063ache.dir" = 1\n', 'cache.dir'), true);
  assert.equal(settingsSetKey('"cache.dir" = 1\n', 'cache.dir'), true);
  assert.equal(settingsSetKey('["cache.dir"]\nx = 1\n', 'cache.dir'), true);
  assert.equal(settingsSetKey('a = """\n[editor]\n"""\ncache.dir = "/c"\n', 'cache.dir'), true);
  assert.equal(settingsSetKey("a = '''\n[editor]\n'''\ncache.dir = \"/c\"\n", 'cache.dir'), true);
  assert.equal(settingsSetKey('a = """x\ncache.dir = 1\n"""\n', 'cache.dir'), false);
  assert.equal(settingsSetKey('a = """one"""\ncache.dir = 1\n', 'cache.dir'), true);
  assert.equal(t('a = """\n[editor]\n"""\ncache.dir = "/c"\n', {}, '/h', 'linux'), null);
  assert.equal(settingsSetKey('["\\u0063ache"]\ndir = 1\n', 'cache.dir'), true);
  assert.equal(settingsSetKey('[dependencies]\nshared = false\n', 'dependencies.shared'), true);
  assert.equal(settingsSetKey('x = "cache.dir = 1"\n', 'cache.dir'), false);
  assert.equal(t('[toolchain]\n"dir" = "/t"\n', {}, '/h', 'linux'), null);
});
