import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { hostname, tmpdir } from 'node:os';
import { join } from 'node:path';
import { createDiskAdmission, createDiskGate, defaultDiskFloorBytes, evaluateDisk, measureContainer, measureDirs, readReservations, resolveJobReserveBytes, serverDiskReserveBytes } from './disk-admission.mjs';
import { runAgentJob } from './run-agent-job.mjs';
import { createEngineRootLookup, dockerRootDir } from './sandbox-hygiene.mjs';
import { supervisorBlockedLines } from '../lib/supervisor-client.mjs';
import { supervisorServiceEnv } from '../supervisor/js/lifecycle.mjs';
import { summarizeSupervisorWorker } from '../supervisor/js/status.mjs';

const GIB = 1024 ** 3;
const disk = (freeGib, totalGib = 200) => () => ({ bavail: freeGib * 1024, blocks: totalGib * 1024, bsize: 1024 ** 2 });
const quiet = { info() {}, warn() {} };

function tempDir(t) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-disk-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}
const worker = (dir, opts = {}) => createDiskAdmission({
  dir: join(dir, 'reservations'), paths: () => [], jobPath: () => dir, devOf: () => 1, logger: quiet, measure: async () => null, ...opts,
});

test('the default floor scales with the disk and stays above the server threshold', () => {
  assert.equal(defaultDiskFloorBytes(200 * GIB), 30 * GIB);
  for (const total of [1, 4, 10, 20, 50, 100, 200, 1000, 8000]) {
    const floor = defaultDiskFloorBytes(total * GIB);
    assert.ok(floor > serverDiskReserveBytes(total * GIB), `${total} GiB`);
    assert.ok(floor <= total * GIB * 0.6 + 1, `${total} GiB`);
  }
});

test('an idle small disk can still take a job', () => {
  for (const total of [1, 4, 10, 20]) {
    assert.equal(evaluateDisk({ jobPath: '/', statfs: disk(total * 0.95, total) }).ok, true, `${total} GiB`);
  }
  assert.equal(evaluateDisk({ jobPath: '/', statfs: disk(3, 20) }).ok, false);
});

test('--min-free-mb overrides the floor and 0 turns the check off', () => {
  assert.equal(evaluateDisk({ jobPath: '/', statfs: disk(25) }).ok, false);
  assert.equal(evaluateDisk({ jobPath: '/', floorBytes: GIB, statfs: disk(25) }).ok, true);
  assert.equal(evaluateDisk({ jobPath: '/', floorBytes: 0, statfs: disk(0) }).ok, true);
});

test('an unreadable filesystem never blocks work', async (t) => {
  const statfs = () => { throw new Error('EACCES'); };
  assert.equal(evaluateDisk({ paths: ['/'], jobPath: '/', statfs }).ok, true);
  assert.equal((await worker(tempDir(t), { statfs }).reserve()).ok, true);
});

test('a second filesystem needs its floor, but no room for the job', () => {
  const statfs = (p) => (p === '/' ? disk(5, 20)() : disk(150)());
  const devOf = (p) => (p === '/' ? 2 : 1);
  assert.equal(evaluateDisk({ paths: ['/'], jobPath: tmpdir(), statfs, devOf }).ok, true);
  const low = evaluateDisk({ paths: ['/'], jobPath: tmpdir(), floorBytes: 6 * GIB, statfs, devOf });
  assert.deepEqual([low.ok, low.path, low.expected], [false, '/', 0]);
});

test('the reservation per job: env over config, 0 and off allowed', () => {
  assert.equal(resolveJobReserveBytes(undefined, {}), null);
  assert.equal(resolveJobReserveBytes(2048, {}), 2 * GIB);
  assert.equal(resolveJobReserveBytes(2048, { NANO_JOB_DISK_RESERVE_MB: '1024' }), GIB);
  assert.equal(resolveJobReserveBytes(2048, { NANO_JOB_DISK_RESERVE_MB: 'off' }), 0);
  assert.equal(resolveJobReserveBytes('junk', {}), null);
});

test('a configured job size is not cut down to a small disk', () => {
  const opts = { jobPath: '/', floorBytes: 3 * GIB, jobReserveBytes: 20 * GIB };
  const res = evaluateDisk({ ...opts, statfs: disk(18, 20) });
  assert.deepEqual([res.ok, res.expected], [false, 20 * GIB]);
  assert.equal(evaluateDisk({ ...opts, jobReserveBytes: 14 * GIB, statfs: disk(18, 20) }).job.expectedBytes, 14 * GIB);
});

test('of two workers that would together go below the floor only one starts', async (t) => {
  const dir = tempDir(t);
  const statfs = disk(45); // floor 30 + one job of 10 fits, two do not
  const results = await Promise.all([worker(dir, { statfs }).reserve(), worker(dir, { statfs }).reserve()]);
  assert.deepEqual(results.map((r) => r.ok).sort(), [false, true]);
  const third = worker(dir, { statfs });
  assert.equal(third.check().ok, false);
  results.find((r) => r.ok).release();
  assert.equal(third.check().ok, true);
});

test('a reservation shrinks by what the workspace uses, and release is final', async (t) => {
  const dir = tempDir(t);
  const statfs = disk(45);
  const job = await worker(dir, { statfs, measure: async () => 6 * GIB }).reserve();
  assert.equal(worker(dir, { statfs }).check().ok, false);
  await job.refresh();
  assert.equal(worker(dir, { statfs }).check().ok, true); // 4 GiB still outstanding
  job.release();
  await job.refresh();
  assert.deepEqual(readReservations(join(dir, 'reservations')), []);
});

test('usage on another filesystem does not shrink the reservation', async (t) => {
  const dir = tempDir(t);
  const statfs = disk(49);
  const measured = [];
  const devOf = (p) => { if (p === '/gone') throw new Error('ENOENT'); return p === '/other' ? 2 : 1; };
  const measure = async (dirs) => { measured.push(dirs); return dirs.length ? GIB : null; };
  const job = await worker(dir, { statfs, devOf, measure }).reserve({ runDirs: () => ['/other', '/gone'] });
  await job.refresh();
  assert.deepEqual(measured, [[]]);
  assert.equal(worker(dir, { statfs }).check().ok, false);
  job.release();
});

test("a container's writable layer shrinks its reservation", async (t) => {
  const dir = tempDir(t);
  const statfs = disk(45);
  let layer = null; let container = null;
  const job = await worker(dir, { statfs, measureLayer: async (engine, name, { daemonEnv }) => { assert.deepEqual([engine, name, daemonEnv], ['docker', 'nano-1', { DOCKER_CONTEXT: 'b' }]); return layer; } })
    .reserve({ container: () => container });
  const used = () => readReservations(join(dir, 'reservations'))[0].usedBytes;
  await job.refresh();
  container = { engine: 'docker', name: 'nano-1', daemonEnv: { DOCKER_CONTEXT: 'b' } };
  await job.refresh();
  assert.equal(used(), 0);
  layer = 10 * GIB;
  await job.refresh();
  assert.equal(worker(dir, { statfs }).check().ok, true);
  layer = null; // unreadable for a moment: the last figure stays
  await job.refresh();
  assert.equal(used(), 10 * GIB);
  job.release();
});

test('measureContainer reads SizeRw from the engine', { skip: process.platform === 'win32' }, async (t) => {
  const engine = join(tempDir(t), 'engine');
  const stub = (body) => writeFileSync(engine, `#!/bin/sh\n${body}\n`, { mode: 0o755 });
  stub('[ "$*" = "container inspect --size --format {{.SizeRw}} nano-1" ] && echo 4096');
  assert.equal(await measureContainer(engine, 'nano-1'), 4096);
  assert.equal(await measureContainer(engine, 'nano-2'), null);
  stub('echo "<nil>"');
  assert.equal(await measureContainer(engine, 'nano-1'), null);
  assert.equal(await measureContainer(`${engine}-missing`, 'nano-1'), null);
});

test('the disk probes ask the daemon the job was launched on', { skip: process.platform === 'win32' }, async (t) => {
  const dir = tempDir(t);
  const engine = join(dir, 'docker');
  // One daemon per DOCKER_HOST/HOME pair: only the launch's knows the container.
  writeFileSync(engine, `#!/bin/sh
[ "$DOCKER_HOST|$HOME" = "unix:///b.sock|/launch-home" ] || exit 1
case "$1" in container) echo 4096 ;; info) echo /data-b ;; run) cat >/dev/null ;; *) exit 1 ;; esac
`, { mode: 0o755 });
  const saved = { PATH: process.env.PATH, DOCKER_HOST: process.env.DOCKER_HOST };
  t.after(() => { for (const [k, v] of Object.entries(saved)) if (v === undefined) delete process.env[k]; else process.env[k] = v; });
  process.env.PATH = `${dir}:${saved.PATH}`;
  process.env.DOCKER_HOST = 'unix:///a.sock';
  let launched = null;
  // The profile picks the config home, the job's setup the daemon.
  const res = await runAgentJob({ name: 'w', command: 'true' }, { jobKey: '1', variables: {} }, {
    sandbox: 'docker', image: 'img:1', runId: 'r1', timeoutMs: 10_000, onContainer: (c) => { launched = c; },
    profileEnv: { HOME: '/launch-home', DOCKER_HOST: 'unix:///c.sock' }, envelope: { setup: { env: { DOCKER_HOST: 'unix:///b.sock', OTHER: 'x' } } },
  });
  assert.equal(res.ok, true, res.error);
  assert.equal(launched.name, 'nano-r1');
  assert.equal(launched.daemonEnv.OTHER, undefined);
  assert.equal(await measureContainer('docker', launched.name), null);
  assert.equal(await measureContainer('docker', launched.name, launched), 4096);
  assert.equal(dockerRootDir('docker'), null);
  assert.equal(dockerRootDir('docker', { env: { ...process.env, ...launched.daemonEnv } }), '/data-b');
});

test('a job is checked and reserved on the disk it writes to', async (t) => {
  const dir = tempDir(t);
  const other = join(dir, 'other');
  mkdirSync(other);
  let otherFree = 5;
  const opts = { statfs: (p) => disk(p === other ? otherFree : 49)(), devOf: (p) => (p === other ? 2 : 1) };
  const low = await worker(dir, opts).reserve({ jobPath: other });
  assert.deepEqual([low.ok, low.path], [false, other]);
  otherFree = 49;
  const job = await worker(dir, opts).reserve({ jobPath: other });
  assert.equal(readReservations(join(dir, 'reservations'))[0].dev, 2);
  assert.equal((await worker(dir, opts).reserve({ jobPath: other })).ok, false);
  assert.equal(worker(dir, opts).check().ok, true); // the default disk is not charged
  job.release();
  // Unknown is not the default disk.
  assert.deepEqual([(await worker(dir, { statfs: disk(5) }).reserve({ jobPath: null })).ok, worker(dir, { statfs: disk(5) }).check().ok], [true, false]);
});

test('the data root is looked up per daemon, and only for a local one', () => {
  let now = 0; let down = false; const asked = [];
  const ask = (engine, { env }) => { asked.push(env.DOCKER_HOST); return down ? null : `/data${env.DOCKER_HOST.slice(7)}`; };
  const root = createEngineRootLookup('docker', { ask, now: () => now, exists: (p) => p !== '/data/vm.sock' });
  const at = (DOCKER_HOST, more = {}) => root({ HOME: '/h', DOCKER_HOST, ...more });
  assert.deepEqual([at('unix:///a.sock'), at('unix:///b.sock'), at('unix:///a.sock', { OTHER: 'x' })], ['/data/a.sock', '/data/b.sock', '/data/a.sock']);
  assert.equal(asked.length, 2);
  assert.equal(at('unix:///vm.sock'), null);
  for (const remote of ['tcp://daemon.example.com:2376', 'ssh://daemon.example.com']) assert.equal(at(remote), null);
  assert.equal(asked.length, 3);
  down = true;
  assert.deepEqual([at('unix:///c.sock'), at('unix:///c.sock'), asked.length], [null, null, 4]);
  down = false; now = 60_001;
  assert.equal(at('unix:///c.sock'), '/data/c.sock');
});

// A Docker CLI config directory with the named contexts ({ name: endpoint }).
function dockerConfigDir(t, contexts) {
  const dir = tempDir(t);
  for (const [name, Host] of Object.entries(contexts)) {
    const meta = join(dir, 'contexts', 'meta', createHash('sha256').update(name).digest('hex'));
    mkdirSync(meta, { recursive: true });
    writeFileSync(join(meta, 'meta.json'), JSON.stringify({ Name: name, Endpoints: { docker: { Host } } }));
  }
  return dir;
}

test('a docker context switch is picked up after the retry interval, with no lookup in between', (t) => {
  const DOCKER_CONFIG = dockerConfigDir(t, { rootless: 'unix:///run/user/1000/docker.sock' });
  const config = join(DOCKER_CONFIG, 'config.json');
  const use = (currentContext) => writeFileSync(config, JSON.stringify({ currentContext }));
  let now = 0; let asked = 0;
  const ask = () => { asked += 1; return `/data/${JSON.parse(readFileSync(config, 'utf8')).currentContext}`; };
  const root = createEngineRootLookup('docker', { ask, now: () => now, exists: () => true });
  const env = { HOME: '/h', DOCKER_CONFIG };
  use('default');
  assert.deepEqual([root(env), root(env), asked], ['/data/default', '/data/default', 1]);
  use('rootless');
  now = 59_999;
  assert.deepEqual([root(env), asked], ['/data/default', 1]);
  now = 60_000;
  assert.deepEqual([root(env), root(env), asked], ['/data/rootless', '/data/rootless', 2]);
  now = 119_999;
  assert.deepEqual([root(env), asked], ['/data/rootless', 2]);
});

test('a local DOCKER_HOST does not hide a remote DOCKER_CONTEXT', (t) => {
  const DOCKER_CONFIG = dockerConfigDir(t, { far: 'tcp://daemon.example.com:2376' });
  let asked = 0;
  const root = createEngineRootLookup('docker', { ask: () => { asked += 1; return '/data'; }, now: () => 0, exists: () => true });
  const env = { HOME: '/h', DOCKER_CONFIG, DOCKER_HOST: 'unix:///a.sock' };
  assert.deepEqual([root({ ...env, DOCKER_CONTEXT: 'far' }), asked], [null, 0]);
  assert.deepEqual([root(env), asked], ['/data', 1]);
});

test('an installed supervisor service keeps the disk controls', () => {
  const set = { NANO_MIN_FREE_MB: '0', NANO_JOB_DISK_RESERVE_MB: '2048', NANO_DISK_RESERVATIONS_DIR: '/srv/reservations' };
  const env = supervisorServiceEnv({ PATH: '/bin', ...set });
  for (const [k, v] of Object.entries(set)) assert.equal(env[k], v, k);
});

test("a dead worker's reservation is ignored and removed", (t) => {
  const dir = tempDir(t);
  const store = join(dir, 'reservations');
  mkdirSync(store);
  const { pid } = spawnSync(process.execPath, ['-e', '0']);
  const file = join(store, 'dead.json');
  writeFileSync(file, JSON.stringify({ pid, pidStart: null, host: hostname(), dev: 1, expectedBytes: 100 * GIB, usedBytes: 0 }));
  writeFileSync(join(store, 'damaged.json'), '{');
  assert.equal(worker(dir, { statfs: disk(45) }).check().ok, true);
  assert.equal(existsSync(file), false);
});

test('without a usable reservation directory jobs still run', async (t) => {
  const dir = tempDir(t);
  writeFileSync(join(dir, 'file'), '');
  const res = await worker(dir, { dir: join(dir, 'file', 'sub'), statfs: disk(100) }).reserve();
  assert.equal(res.ok, true);
  res.release();
});

test('measureDirs reports disk usage', { skip: process.platform === 'win32' }, async (t) => {
  const dir = tempDir(t);
  writeFileSync(join(dir, 'f'), Buffer.alloc(3 * 1024 ** 2, 1));
  assert.ok(await measureDirs([dir]) >= 2 * 1024 ** 2);
  assert.equal(await measureDirs([]), null);
});

test('a measurement settles when the tool closes its output before it exits', { skip: process.platform === 'win32' }, (t) => {
  const dir = tempDir(t);
  writeFileSync(join(dir, 'du'), '#!/bin/sh\necho "2048 x"\nexec >&- 2>&-\nsleep 0.5\n', { mode: 0o755 });
  writeFileSync(join(dir, 'engine'), '#!/bin/sh\necho 4096\nexec >&- 2>&-\nsleep 0.5\n', { mode: 0o755 });
  const module = JSON.stringify(new URL('./disk-admission.mjs', import.meta.url).href);
  // A process of its own: nothing else may keep its event loop alive.
  for (const [call, expected] of [["measureDirs(['x'])", 2048 * 1024], [`measureContainer(${JSON.stringify(join(dir, 'engine'))}, 'c')`, 4096]]) {
    const res = spawnSync(process.execPath, ['--input-type=module', '-e', `import { measureContainer, measureDirs } from ${module}; console.log(await ${call});`], {
      encoding: 'utf8', timeout: 30_000, env: { ...process.env, PATH: `${dir}:${process.env.PATH}` },
    });
    assert.deepEqual([res.status, res.stdout.trim()], [0, String(expected)], `${call}: ${res.stderr}`);
  }
});

test('the gate pauses below the floor, logs once each way, and resumes', () => {
  let free = 10; let tick = null; const log = []; const paused = [];
  const gate = createDiskGate({
    check: () => evaluateDisk({ jobPath: '/', statfs: disk(free) }),
    setPaused: (on) => paused.push(on), setTimer: (fn) => { tick = fn; return 1; }, clearTimer() {}, now: () => 5,
    logger: { info: (m) => log.push(m), warn: (m) => log.push(m) },
  });
  assert.equal(gate.admit(), false);
  free = 12; tick();
  assert.equal(gate.admit(), false);
  assert.equal(log.length, 1);
  assert.match(gate.state().reason, /low disk on \/: 12\.0 GiB free, floor 30\.0 GiB/);
  assert.equal(gate.state().sinceMs, 5);
  free = 100; tick();
  assert.equal(gate.admit(), true);
  assert.deepEqual([paused, log.length, gate.state().blocked], [[true, false], 2, false]);
});

test('supervisor status shows the disk pause', () => {
  const blocked = { reason: 'low disk on /data: 12.0 GiB free, floor 30.0 GiB', sinceMs: Date.now(), kind: 'disk' };
  const row = summarizeSupervisorWorker(
    { id: 'w1', pid: process.pid, args: [], startedAt: new Date().toISOString() }, Date.now(),
    { readActivity: () => ({ pid: process.pid, updatedAt: Date.now(), jobs: [], blocked }) },
  );
  assert.equal(row.blocked.kind, 'disk');
  assert.match(supervisorBlockedLines([{ ...row, state: 'running' }]).join('\n'), /w1 paused for disk.*\/data: 12\.0 GiB free, floor 30\.0 GiB/);
});
