// Issue #453: concurrent key listing, and what a worker reports when the startup read runs out of time.
import '../test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { searchDefinitionKeys } from './definition-search.mjs';
import { activityMarkerReadyFor } from '../lib/supervisor-state.mjs';
import { resolveAutoJobTypes } from './auto-job-types.mjs';
import { supervisorServiceEnv } from '../supervisor/js/lifecycle.mjs';
import { supervisorJobCell, supervisorStatusSignature } from '../supervisor/js/status.mjs';

function pagedFetch(count, { totalItems = count, failFrom } = {}) {
  const stats = { froms: [], inFlight: 0, peak: 0 };
  const fetch = async (_url, init) => {
    const { from, limit } = JSON.parse(init.body).page;
    stats.froms.push(from);
    stats.peak = Math.max(stats.peak, ++stats.inFlight);
    await new Promise((r) => { setImmediate(r); });
    stats.inFlight -= 1;
    if (from === failFrom) return { ok: false, status: 403, statusText: 'Forbidden' };
    const items = Array.from({ length: Math.max(0, Math.min(limit, count - from)) }, (_, i) => ({ processDefinitionKey: String(from + i) }));
    return { ok: true, status: 200, json: async () => ({ items, page: totalItems === null ? {} : { totalItems } }) };
  };
  return { fetch, stats };
}
const list = (fetch) => searchDefinitionKeys({ restAddress: 'http://localhost/v2', fetch });
const keysOf = (n) => Array.from({ length: n }, (_, i) => String(i));

test('pages are listed concurrently, in order, at most 8 at a time', async () => {
  const { fetch, stats } = pagedFetch(2000);
  assert.deepEqual(await list(fetch), keysOf(2000));
  assert.equal(stats.peak, 8);
  assert.equal(stats.froms.length, 21, 'no more requests than the sequential listing');
});

test('a missing, low, capped or too high total never loses keys', async () => {
  for (const count of [0, 99, 100, 101, 1050]) {
    for (const totalItems of [null, 0, 100, 1000, 5000]) {
      assert.deepEqual(await list(pagedFetch(count, { totalItems }).fetch), keysOf(count), `${count} keys, total ${totalItems}`);
    }
  }
});

test('one failed page fails the listing and carries its HTTP status', async () => {
  await assert.rejects(list(pagedFetch(1000, { failFrom: 300 }).fetch), (err) => err.status === 403 && /search failed: 403/.test(err.message));
});

test('one failed page cancels the pages still in flight, through the real reader', async (t) => {
  const stalled = new Map(); // offset -> whether its connection was closed by the client
  let sawAll;
  const allArrived = new Promise((r) => { sawAll = r; });
  let sawClosed;
  const allClosed = new Promise((r) => { sawClosed = r; });
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    const { from } = JSON.parse(body).page;
    if (from === 0) {
      const items = Array.from({ length: 100 }, (_, i) => ({ processDefinitionKey: String(i) }));
      res.end(JSON.stringify({ items, page: { totalItems: 450 } }));
    } else if (from === 200) {
      await allArrived;
      res.statusCode = 403;
      res.end('{}');
    } else {
      stalled.set(from, false);
      res.on('close', () => {
        stalled.set(from, true);
        if ([...stalled.values()].every(Boolean)) sawClosed();
      });
      // One sibling stalls after its headers, the others before them.
      if (from === 100) res.write('{"items":[');
      if (stalled.size === 3) sawAll();
    }
  });
  await new Promise((r) => { server.listen(0, '127.0.0.1', r); });
  t.after(() => { server.closeAllConnections(); server.close(); });
  await assert.rejects(
    resolveAutoJobTypes({ restConfig: { baseUrl: `http://127.0.0.1:${server.address().port}` }, authHeaders: {}, timeoutMs: 60_000 }),
    (err) => err.status === 403,
  );
  let timer;
  const late = new Promise((r) => { timer = setTimeout(r, 5_000); });
  await Promise.race([allClosed, late]);
  clearTimeout(timer);
  assert.deepEqual(Object.fromEntries(stalled), { 100: true, 300: true, 400: true });
});

test('an installed supervisor service passes the startup read timeout to its workers', () => {
  assert.equal(supervisorServiceEnv({ PATH: '/bin', NANO_AUTO_ENGINE_READ_TIMEOUT_MS: '60000' }).NANO_AUTO_ENGINE_READ_TIMEOUT_MS, '60000');
});

test('supervisor status shows incomplete discovery', () => {
  const w = { id: 'w', state: 'running', activity: { state: 'idle', jobs: [] } };
  const partial = { ...w, discovery: { state: 'partial', read: 1, total: 2 } };
  assert.equal(supervisorJobCell(partial), 'idle (discovery partial: 1/2 definitions)');
  assert.equal(supervisorJobCell({ ...w, discovery: { state: 'failed', read: 0, total: null } }), 'idle (discovery failed, retrying)');
  assert.equal(supervisorJobCell({ ...w, discovery: null }), 'idle');
  assert.notEqual(supervisorStatusSignature([w]), supervisorStatusSignature([partial]));
});

const model = (key) => `<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"><bpmn:process id="p${key}" isExecutable="true"><bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="senior:t${key}"/><zeebe:agentDefinition agentType="external"/></bpmn:extensionElements></bpmn:serviceTask></bpmn:process></bpmn:definitions>`;

// Runs the real `workAgent --auto` in a child against a fake engine. `stall` names what does not
// answer until `release()`: the key search, or the XML of definition 2.
async function startWorker(t, stall) {
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-auto-partial-'));
  writeFileSync(join(home, 'config.json'), JSON.stringify({ hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } } }));
  let release;
  const gate = new Promise((r) => { release = r; });
  const activated = new Set();
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    if (req.url.endsWith('/process-definitions/search')) {
      if (stall === 'search') await gate;
      res.end(JSON.stringify({ items: [{ processDefinitionKey: '1' }, { processDefinitionKey: '2' }], page: { totalItems: 2 } }));
    } else if (req.url.endsWith('/xml')) {
      const key = req.url.split('/').at(-2);
      if (stall === 'xml' && key === '2') await gate;
      res.end(model(key));
    } else if (req.url.endsWith('/jobs/activation')) {
      activated.add(JSON.parse(body).type);
      setTimeout(() => { res.setHeader('content-type', 'application/json'); res.end('{"jobs":[]}'); }, 50);
    } else { res.statusCode = 404; res.end('{}'); }
  });
  await new Promise((r) => { server.listen(0, '127.0.0.1', r); });
  const activityFile = join(home, 'activity.json');
  const script = join(home, 'worker.mjs');
  writeFileSync(script, `
    const log = (...a) => console.log(...a);
    globalThis.c8ctl = {
      createClient: () => ({ getConfig: () => ({ restAddress: 'http://127.0.0.1:${server.address().port}/v2' }), getAuthHeaders: async () => ({}) }),
      getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
    };
    const mod = await import(${JSON.stringify(new URL('../c8ctl-plugin.js', import.meta.url).href)});
    mod.workAgent({ positional: ['faker'] }, { auto: true, transport: 'rest' });
  `);
  const env = { ...process.env, C8CTL_NANO_HOME: home, NANO_AGENTIC: 'off', GITHUB_TOKEN: 'x', NANO_AUTO_ENGINE_READ_TIMEOUT_MS: '1000', NANO_SUPERVISOR_ACTIVITY_FILE: activityFile, NANO_SUPERVISOR_DAEMON_PID: String(process.pid) };
  for (const k of ['NANO_REST_URL', 'NANO_BASE_URL', 'NANO_ENGINE_GUARD', 'NODE_OPTIONS']) delete env[k];
  const child = spawn(process.execPath, [script], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  let out = '';
  child.stdout.on('data', (d) => { out += d; });
  child.stderr.on('data', (d) => { out += d; });
  t.after(async () => {
    release();
    if (child.exitCode === null && child.signalCode === null) {
      const gone = new Promise((r) => { child.once('exit', r); });
      child.kill('SIGKILL');
      await gone;
    }
    server.closeAllConnections();
    server.close();
    rmSync(home, { recursive: true, force: true });
  });
  const marker = async (what, ok) => {
    const deadline = Date.now() + 30_000;
    for (;;) {
      let m = null;
      try { m = JSON.parse(readFileSync(activityFile, 'utf8')); } catch { /* not written yet */ }
      if (m && ok(m)) return m;
      if (Date.now() > deadline) assert.fail(`no marker with ${what}: ${JSON.stringify(m)}\n${out}`);
      await new Promise((r) => { setTimeout(r, 50); });
    }
  };
  return { release, marker, activated, pid: child.pid, output: () => out };
}

test('deadline during the XML reads: the worker is ready on the types it found and reports the read as partial', async (t) => {
  const w = await startWorker(t, 'xml');
  const m = await w.marker('readyAt', (x) => x.readyAt);
  assert.deepEqual(m.discovery, { state: 'partial', read: 1, total: 2 });
  assert.equal(m.jobTypeCount, 1);
  assert.equal(activityMarkerReadyFor(m, w.pid), true);
  assert.deepEqual([...w.activated], ['senior:t1']);
  assert.match(w.output(), /initial engine read partial — 1\/2 definition\(s\) not fetched \(engine read timed out after 1000ms\)/);

  w.release();
  const full = await w.marker('complete discovery', (x) => !x.discovery);
  assert.equal(full.jobTypeCount, 2);
});

test('deadline during the key search: the worker is not ready and reports the read as failed', async (t) => {
  const w = await startWorker(t, 'search');
  const m = await w.marker('failed discovery', (x) => x.discovery);
  assert.deepEqual(m.discovery, { state: 'failed', read: 0, total: null });
  assert.equal(m.readyAt, null);
  assert.equal(activityMarkerReadyFor(m, w.pid), false);

  w.release();
  const full = await w.marker('readiness after the reconcile', (x) => x.readyAt && !x.discovery);
  assert.equal(full.jobTypeCount, 2);
});
