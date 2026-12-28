// Issue #801: the real `workAgent` against a fake engine, with a fake `statfs`: a worker below the
// floor never asks for work, says so on its activity marker, and resumes once space is back.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(fn, what, ms = 20_000) {
  for (const end = Date.now() + ms; Date.now() < end;) { if (fn()) return; await sleep(50); }
  assert.fail(what());
}

test('a worker below the disk floor claims nothing and resumes on its own', { skip: process.platform === 'win32' }, async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-disk-gate-'));
  let child = null; let exited = null;
  t.after(async () => {
    if (child) { child.kill('SIGKILL'); await exited; }
    server.closeAllConnections(); server.close();
    spawnSync('chmod', ['-R', 'u+rwx', HOME]); // the engine-guard copies are read-only
    rmSync(HOME, { recursive: true, force: true });
  });
  const freeFile = join(HOME, 'free-gib');
  const activity = join(HOME, 'activity.json');
  let activations = 0; let completed = 0; let reservedWhileRunning = 0;
  const server = createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.url.endsWith('/jobs/activation')) {
        activations += 1;
        const jobs = activations > 1 ? [] : [{
          jobKey: '9001', type: 'senior', processInstanceKey: '1', elementInstanceKey: '2', elementId: 'task', processDefinitionKey: '3',
          bpmnProcessId: 'p', processDefinitionVersion: 1, retries: 3, deadline: Date.now() + 600_000, worker: 'w', tenantId: '<default>',
          customHeaders: {}, variables: { prompt: 'hello' },
        }];
        setTimeout(() => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ jobs })); }, jobs.length ? 0 : 200);
        return;
      }
      if (req.url.endsWith('/jobs/9001/completion')) {
        completed += 1;
        reservedWhileRunning = readdirSync(join(HOME, 'disk-reservations')).filter((f) => f.endsWith('.json')).length;
      }
      res.writeHead(204); res.end();
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));

  writeFileSync(freeFile, '12');
  const harness = join(HOME, 'harness.sh');
  writeFileSync(harness, '#!/bin/sh\ncat >/dev/null\nprintf \'{"status":"done"}\' > "$AGENT_RESULT_FILE"\n', { mode: 0o755 });
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({ hires: { faker: { name: 'faker', rank: 'senior', command: harness, model: '', capabilities: [] } } }));
  const driver = join(HOME, 'driver.mjs');
  writeFileSync(driver, `
    import fs from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';
    fs.statfsSync = () => ({ bsize: 1048576, blocks: 200 * 1024, bavail: Number(fs.readFileSync(${JSON.stringify(freeFile)}, 'utf8')) * 1024 });
    syncBuiltinESMExports();
    const log = (...a) => console.log(...a);
    globalThis.c8ctl = {
      createClient: () => ({ getConfig: () => ({ restAddress: 'http://127.0.0.1:${server.address().port}/v2' }), getAuthHeaders: async () => ({}) }),
      getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
    };
    const mod = await import(${JSON.stringify(pluginUrl)});
    await mod.workAgent({ positional: ['faker'] }, {});
  `);
  const env = { ...process.env, C8CTL_NANO_HOME: HOME, NANO_AGENTIC: 'off', NANO_SECRET_PREFLIGHT: 'off', NANO_DISK_RECHECK_MS: '100',
    NANO_SUPERVISOR_ACTIVITY_FILE: activity, NANO_SUPERVISOR_DAEMON_PID: String(process.pid) };
  delete env.NANO_MIN_FREE_MB;
  // An agent job's own engine addresses must not win over this test's fake engine.
  for (const k of ['NANO_REST_URL', 'NANO_BASE_URL', 'CAMUNDA_REST_ADDRESS', 'CAMUNDA_BASE_URL', 'ZEEBE_REST_ADDRESS', 'CAMUNDA_CLUSTER_URL']) {
    if (env[k]) env[k] = `http://127.0.0.1:${server.address().port}`;
  }
  child = spawn(process.execPath, [driver], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  let out = '';
  child.stdout.on('data', (d) => { out += d; });
  child.stderr.on('data', (d) => { out += d; });
  exited = new Promise((r) => child.on('exit', r));

  await until(() => /Polling for work/.test(out), () => `worker never started:\n${out}`);
  await sleep(1000);
  assert.equal(activations, 0, out);
  const { blocked } = JSON.parse(readFileSync(activity, 'utf8'));
  assert.equal(blocked.kind, 'disk');
  assert.match(blocked.reason, /12\.0 GiB free, floor 30\.0 GiB/);

  writeFileSync(freeFile, '100');
  await until(() => completed === 1, () => `job never completed:\n${out}`);
  assert.equal(reservedWhileRunning, 1);
  await until(() => readdirSync(join(HOME, 'disk-reservations')).every((f) => !f.endsWith('.json')), () => 'reservation not released');
  assert.equal(JSON.parse(readFileSync(activity, 'utf8')).blocked ?? null, null);
  assert.equal(out.match(/paused for disk/g).length, 1, out);
  assert.equal(out.match(/disk space is back/g).length, 1, out);
});
