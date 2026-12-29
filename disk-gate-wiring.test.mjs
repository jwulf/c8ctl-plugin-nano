// Issue #801: the real `workAgent` against a fake engine, with a fake `statfs`: a worker below the
// floor never asks for work, says so on its activity marker, and resumes once space is back.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createServer } from 'node:http';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(fn, what, ms = 20_000) {
  for (const end = Date.now() + ms; Date.now() < end;) { if (fn()) return; await sleep(50); }
  assert.fail(what());
}

/** The real worker with one hired agent against a fake engine that hands out job 9001 `maxJobs` times. */
async function startWorker(t, { prepare, hire = {}, variables = () => ({}), workerEnv = () => ({}), maxJobs = 1, flags = {} }) {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-disk-gate-'));
  let child = null; let exited = null;
  t.after(async () => {
    if (child) { child.kill('SIGKILL'); await exited; }
    server.closeAllConnections(); server.close();
    spawnSync('chmod', ['-R', 'u+rwx', HOME]); // the engine-guard copies are read-only
    rmSync(HOME, { recursive: true, force: true });
  });
  const activity = join(HOME, 'activity.json');
  const seen = { activations: 0, completed: 0, failures: [], reservedWhileRunning: 0, out: '' };
  const server = createServer((req, res) => {
    let sent = '';
    req.on('data', (d) => { sent += d; });
    req.on('end', () => {
      if (req.url.endsWith('/jobs/activation')) {
        seen.activations += 1;
        const jobs = seen.activations > maxJobs ? [] : [{
          jobKey: '9001', type: 'senior', processInstanceKey: '1', elementInstanceKey: '2', elementId: 'task', processDefinitionKey: '3',
          bpmnProcessId: 'p', processDefinitionVersion: 1, retries: 3, deadline: Date.now() + 600_000, worker: 'w', tenantId: '<default>',
          customHeaders: {}, variables: { prompt: 'hello', ...variables(HOME) },
        }];
        setTimeout(() => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ jobs })); }, jobs.length ? 0 : 200);
        return;
      }
      if (req.url.endsWith('/jobs/9001/completion')) {
        seen.completed += 1;
        seen.reservedWhileRunning = readdirSync(join(HOME, 'disk-reservations')).filter((f) => f.endsWith('.json')).length;
      }
      if (req.url.endsWith('/jobs/9001/failure')) seen.failures.push(JSON.parse(sent));
      res.writeHead(204); res.end();
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));

  prepare(HOME);
  const harness = join(HOME, 'harness.sh');
  writeFileSync(harness, '#!/bin/sh\ncat >/dev/null\nprintf \'{"status":"done"}\' > "$AGENT_RESULT_FILE"\n', { mode: 0o755 });
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({ hires: { faker: { name: 'faker', rank: 'senior', command: harness, model: '', capabilities: [], ...hire } } }));
  const driver = join(HOME, 'driver.mjs');
  writeFileSync(driver, `
    import fs from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';
    import { dirname } from 'node:path';
    // The free space of a directory is the number in its nearest free-gib file, going up.
    fs.statfsSync = (path) => {
      let dir = path;
      while (!fs.existsSync(dir + '/free-gib') && dir !== '/') dir = dirname(dir);
      const file = dir === '/' ? ${JSON.stringify(join(HOME, 'free-gib'))} : dir + '/free-gib';
      return { bsize: 1048576, blocks: 200 * 1024, bavail: Number(fs.readFileSync(file, 'utf8')) * 1024 };
    };
    syncBuiltinESMExports();
    const log = (...a) => console.log(...a);
    globalThis.c8ctl = {
      createClient: () => ({ getConfig: () => ({ restAddress: 'http://127.0.0.1:${server.address().port}/v2' }), getAuthHeaders: async () => ({}) }),
      getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
    };
    const mod = await import(${JSON.stringify(pluginUrl)});
    await mod.workAgent({ positional: ['faker'] }, ${JSON.stringify(flags)});
  `);
  const env = { ...process.env, C8CTL_NANO_HOME: HOME, NANO_AGENTIC: 'off', NANO_SECRET_PREFLIGHT: 'off', NANO_DISK_RECHECK_MS: '100',
    NANO_SUPERVISOR_ACTIVITY_FILE: activity, NANO_SUPERVISOR_DAEMON_PID: String(process.pid), ...workerEnv(HOME) };
  delete env.NANO_MIN_FREE_MB;
  // An agent job's own engine addresses must not win over this test's fake engine.
  for (const k of ['NANO_REST_URL', 'NANO_BASE_URL', 'CAMUNDA_REST_ADDRESS', 'CAMUNDA_BASE_URL', 'ZEEBE_REST_ADDRESS', 'CAMUNDA_CLUSTER_URL']) {
    if (env[k]) env[k] = `http://127.0.0.1:${server.address().port}`;
  }
  child = spawn(process.execPath, [driver], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout.on('data', (d) => { seen.out += d; });
  child.stderr.on('data', (d) => { seen.out += d; });
  exited = new Promise((r) => child.on('exit', r));

  await until(() => /Polling for work/.test(seen.out), () => `worker never started:\n${seen.out}`);
  return { HOME, activity, seen };
}

test('a worker below the disk floor claims nothing and resumes on its own', { skip: process.platform === 'win32' }, async (t) => {
  const { HOME, activity, seen } = await startWorker(t, { prepare: (home) => writeFileSync(join(home, 'free-gib'), '12') });
  await sleep(1000);
  assert.equal(seen.activations, 0, seen.out);
  const { blocked } = JSON.parse(readFileSync(activity, 'utf8'));
  assert.equal(blocked.kind, 'disk');
  assert.match(blocked.reason, /12\.0 GiB free, floor 30\.0 GiB/);

  writeFileSync(join(HOME, 'free-gib'), '100');
  await until(() => seen.completed === 1, () => `job never completed:\n${seen.out}`);
  assert.equal(seen.reservedWhileRunning, 1);
  await until(() => readdirSync(join(HOME, 'disk-reservations')).every((f) => !f.endsWith('.json')), () => 'reservation not released');
  assert.equal(JSON.parse(readFileSync(activity, 'utf8')).blocked ?? null, null);
  assert.equal(seen.out.match(/paused for disk/g).length, 1, seen.out);
  assert.equal(seen.out.match(/disk space is back/g).length, 1, seen.out);
});

test("a container job is checked on the disk of the daemon its setup picks", { skip: process.platform === 'win32' }, async (t) => {
  const { HOME, seen } = await startWorker(t, {
    maxJobs: 1000,
    prepare(home) {
      writeFileSync(join(home, 'free-gib'), '100');
      for (const [name, free] of [['a', '49'], ['b', '5']]) { mkdirSync(join(home, name)); writeFileSync(join(home, name, 'free-gib'), free); }
      mkdirSync(join(home, 'bin'));
      // Two daemons: each socket has its data root beside it.
      writeFileSync(join(home, 'bin', 'docker'), `#!/bin/sh
root=$(dirname "\${DOCKER_HOST#unix://}")
case "$1" in
  version) echo 1 ;;
  info) echo "$root" ;;
  run) cat >/dev/null; echo "$root" >> "${home}/ran" ;;
esac
`, { mode: 0o755 });
    },
    hire: { sandbox: 'docker', image: 'img:1' },
    variables: (home) => ({ 'io.nanobpm.agentTask': { setup: { env: { DOCKER_HOST: `unix://${home}/b/docker.sock` } } } }),
    workerEnv: (home) => ({ PATH: `${home}/bin:${process.env.PATH}`, DOCKER_HOST: `unix://${home}/a/docker.sock` }),
  });
  await until(() => seen.failures.length > 0, () => `job never handed back:\n${seen.out}`);
  assert.equal(existsSync(join(HOME, 'ran')), false, seen.out);
  assert.equal(seen.failures[0].retries, 3);
  assert.match(seen.failures[0].errorMessage, /low disk on .*\/b: 5\.0 GiB free, floor 30\.0 GiB/);

  writeFileSync(join(HOME, 'b', 'free-gib'), '100');
  await until(() => existsSync(join(HOME, 'ran')), () => `job never ran:\n${seen.out}`);
  assert.equal(readFileSync(join(HOME, 'ran'), 'utf8').split('\n')[0], join(HOME, 'b'));
});

// Issue #805: a bundle can hold a secret an amend removed, so its expiry must not wait for a later
// job that supersedes commits. Lives here for `startWorker`.
test('the worker prunes expired superseded-commit bundles at startup and on its reap, whatever fails', { skip: process.platform === 'win32' }, async (t) => {
  const bundle = (home, n) => join(home, 'superseded-commits', n);
  const { HOME, seen } = await startWorker(t, {
    flags: { 'reap-interval': '200' },
    prepare(home) {
      writeFileSync(join(home, 'free-gib'), '100');
      mkdirSync(bundle(home, 'stuck.bundle'), { recursive: true }); // a directory: removing it as a file fails
      for (const n of ['old.bundle', 'new.bundle']) writeFileSync(bundle(home, n), '');
      for (const n of ['old.bundle', 'stuck.bundle']) utimesSync(bundle(home, n), 1, 1);
    },
  });
  assert.equal(existsSync(bundle(HOME, 'old.bundle')), false, seen.out); // gone before the first poll
  await until(() => seen.completed === 1, () => `job never completed:\n${seen.out}`);
  assert.match(seen.out, /bundle prune warning/);
  assert.deepEqual(seen.failures, []);
  assert.equal(existsSync(bundle(HOME, 'new.bundle')), true);

  utimesSync(bundle(HOME, 'new.bundle'), 1, 1); // it expires while the worker runs
  await until(() => !existsSync(bundle(HOME, 'new.bundle')), () => `the periodic reap kept it:\n${seen.out}`);
});
