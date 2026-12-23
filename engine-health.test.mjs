// @ts-check
// Issue #543: engine reachability as a worker health state.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { EventEmitter } from 'node:events';
import {
  createEngineHealth,
  createUnreachableHook,
  decorateConnectWithHealth,
  engineHealthPayload,
  filterActivationNoise,
  resolveEngineHealthConfig,
  wrapRawEngineForHealth,
  wrapReaderForHealth,
} from './work/engine-health.mjs';
import { coerceEngineHealth } from './lib/engine-health-state.mjs';
import { buildActivityPayload } from './work/agentic.mjs';
import { supervisorBlockedLines } from './lib/supervisor-client.mjs';
import { formatSupervisorStatus, supervisorEngineCell, reconstructWorkArgs } from './supervisor/js/status.mjs';

const clock = (t = 1_000_000) => ({ now: () => t, advance: (ms) => { t += ms; } });

// A fake endpoint: a port that WAS listening and is now closed (connection refused).
async function deadEndpoint() {
  const srv = createServer();
  await new Promise((r) => srv.listen(0, '127.0.0.1', () => r(undefined)));
  const { port } = /** @type {import('node:net').AddressInfo} */ (srv.address());
  await new Promise((r) => srv.close(r));
  return `http://127.0.0.1:${port}`;
}

test('a worker pointed at a dead endpoint turns engine-unreachable after N failures and recovers', async () => {
  const base = await deadEndpoint();
  let alive = false;
  const raw = {
    activate: async () => {
      if (alive) return [];
      const res = await fetch(`${base}/v2/jobs/activation`, { method: 'POST' });
      return res.json();
    },
  };
  const transitions = [];
  const health = createEngineHealth({ failures: 3, afterMs: 60_000, onTransition: (cur) => transitions.push(cur.state) });
  const engine = wrapRawEngineForHealth(raw, health);
  for (let i = 0; i < 3; i++) await assert.rejects(engine.activate({ type: 't' }));
  assert.equal(health.state().state, 'unreachable');
  assert.equal(health.state().consecutiveFailures, 3);
  assert.ok(health.state().lastError);
  alive = true;
  await engine.activate({ type: 't' });
  assert.equal(health.state().state, 'reachable');
  assert.deepEqual(transitions, ['unreachable', 'reachable']);
});

test('time threshold: no successful poll for afterMs flags it even below N failures', () => {
  const c = clock();
  const health = createEngineHealth({ failures: 100, afterMs: 180_000, now: c.now });
  health.recordSuccess();
  c.advance(10_000);
  health.recordFailure(new Error('Cancelled'));
  assert.equal(health.check().state, 'reachable');
  c.advance(180_000);
  assert.equal(health.check().state, 'unreachable');
});

test('an idle worker (no failures) is never flagged by time alone', () => {
  const c = clock();
  const health = createEngineHealth({ failures: 5, afterMs: 1000, now: c.now });
  c.advance(10_000_000);
  assert.equal(health.check().state, 'reachable');
});

test('an aborted (shutdown) activation does not count as a failure', async () => {
  const health = createEngineHealth({ failures: 1 });
  const ac = new AbortController();
  ac.abort();
  const engine = wrapRawEngineForHealth({ activate: async () => { throw new Error('aborted'); } }, health);
  await assert.rejects(engine.activate({}, ac.signal));
  assert.equal(health.state().state, 'reachable');
});

test('the hook runs once per transition, rate-limited, not every poll', () => {
  const c = clock();
  const spawned = [];
  const spawnImpl = (cmd, args, opts) => { spawned.push({ cmd, args, env: opts.env }); const e = /** @type {any} */ (new EventEmitter()); e.kill = () => {}; children.push(e); return e; };
  const children = [];
  const hook = createUnreachableHook({ command: 'echo kick', minIntervalMs: 300_000, spawnImpl, now: c.now });
  const health = createEngineHealth({ failures: 2, now: c.now, onTransition: (cur) => hook.fire(cur, { engine: 'http://e', worker: 'w1' }) });
  for (let i = 0; i < 20; i++) health.recordFailure(new Error('Cancelled'));
  assert.equal(spawned.length, 1);
  assert.equal(spawned[0].env.NANO_ENGINE_STATE, 'unreachable');
  assert.equal(spawned[0].env.NANO_WORKER, 'w1');
  // recover + fail again within the rate-limit window: skipped
  health.recordSuccess();
  health.recordFailure(new Error('x')); health.recordFailure(new Error('x'));
  assert.equal(spawned.length, 1);
  // after the window (and once the first run exited): runs again
  children.at(-1).emit('exit', 0);
  health.recordSuccess();
  c.advance(300_000);
  health.recordFailure(new Error('x')); health.recordFailure(new Error('x'));
  assert.equal(spawned.length, 2);
});

test('activation-error noise collapses to one line per cycle while unreachable', () => {
  const c = clock();
  const lines = [];
  const logger = { info: () => {}, warn: (m) => lines.push(m) };
  const health = createEngineHealth({ failures: 1, now: c.now });
  const log = filterActivationNoise(logger, health, { cycleMs: 30_000, now: c.now });
  log.warn('activation error — x (type a stays subscribed; retrying in 30000ms)');
  assert.equal(lines.length, 1); // still reachable: passes through
  health.recordFailure(new Error('Cancelled'));
  for (const t of ['a', 'b', 'c', 'd']) log.warn(`activation error — Cancelled (type ${t} stays subscribed; retrying in 30000ms)`);
  assert.equal(lines.length, 2);
  assert.match(lines[1], /engine unreachable/);
  c.advance(30_000);
  log.warn('activation error — Cancelled (type a …)');
  assert.equal(lines.length, 3);
  log.warn('something else');
  assert.equal(lines.at(-1), 'something else');
});

test('activity JSON and supervisor status carry the state', () => {
  const health = createEngineHealth({ failures: 1 });
  health.recordFailure(new Error('SDK activateJobs failed: Cancelled'));
  const payload = buildActivityPayload(/** @type {any} */ ({ pid: 1, updatedAt: 1, jobs: [], engineHealth: engineHealthPayload(health) }));
  assert.equal(payload.engineHealth.state, 'unreachable');
  const coerced = coerceEngineHealth(JSON.parse(JSON.stringify(payload)).engineHealth);
  assert.equal(coerced.state, 'unreachable');
  assert.equal(coerceEngineHealth({ state: 'bogus' }), null);
  const w = { id: 'w1', profile: 'p', state: 'running', restarts: 0, uptimeMs: 1, activity: { state: 'idle', jobs: [] }, engine: 'http://127.0.0.1:18080', engineHealth: coerced };
  assert.equal(supervisorEngineCell(w), '127.0.0.1:18080 (unreachable)');
  const text = formatSupervisorStatus(/** @type {any} */ ({ running: true, daemon: {}, workers: [w] }));
  assert.match(text, /engine-unreachable/);
  assert.match(supervisorBlockedLines([w]).join('\n'), /w1 engine-unreachable/);
  assert.equal(buildActivityPayload(/** @type {any} */ ({ pid: 1, updatedAt: 1, jobs: [] })).engineHealth, null);
});

test('presence registrations carry engineHealth and a transition re-registers', () => {
  const health = createEngineHealth({ failures: 1 });
  const regs = [];
  const raw = { register: (i, c) => regs.push([i, c]), deregister: () => {}, heartbeat: () => {} };
  const connect = decorateConnectWithHealth(() => raw, health);
  const client = connect();
  client.register('inst-1', { rank: 'senior' });
  assert.equal(regs[0][1].engineHealth.state, 'reachable');
  assert.equal(regs[0][1].rank, 'senior');
  health.recordFailure(new Error('down'));
  assert.equal(regs.length, 2);
  assert.equal(regs[1][1].engineHealth.state, 'unreachable');
});

test('config precedence: flag > env > profile > defaults', () => {
  assert.deepEqual(resolveEngineHealthConfig({ env: {} }), { failures: 5, afterMs: 180_000, hook: null, hookMinIntervalMs: 300_000, authFailures: 3, authAfterMs: 60_000 });
  const profile = { engine: { unreachableHook: 'p', unreachableFailures: 7 } };
  assert.equal(resolveEngineHealthConfig({ profile, env: {} }).hook, 'p');
  assert.equal(resolveEngineHealthConfig({ profile, env: {} }).failures, 7);
  assert.equal(resolveEngineHealthConfig({ profile, env: { NANO_ENGINE_UNREACHABLE_HOOK: 'e' } }).hook, 'e');
  assert.equal(resolveEngineHealthConfig({ profile, flags: { 'on-engine-unreachable': 'f' }, env: { NANO_ENGINE_UNREACHABLE_HOOK: 'e' } }).hook, 'f');
});

test('a poll that hangs (never fails) is flagged after afterMs (two ticks), even after a success', async () => {
  const c = clock();
  const h = createEngineHealth({ failures: 5, afterMs: 1000, now: c.now });
  /** @type {any} */ let release;
  const raw = { activate: () => new Promise((r) => { release = r; }) };
  const p = wrapRawEngineForHealth(raw, h).activate({});
  c.advance(999); assert.equal(h.check().state, 'reachable');
  c.advance(1); assert.equal(h.check().state, 'reachable', 'one stalled tick is debounced');
  c.advance(1); assert.equal(h.check().state, 'unreachable');
  release([]); await p;
  assert.equal(h.state().state, 'reachable');
});

test('reconcile reader failures (auto worker, no poll targets) feed health', async () => {
  const c = clock();
  const h = createEngineHealth({ failures: 2, afterMs: 1e9, now: c.now });
  const r = wrapReaderForHealth({ searchProcessDefinitionKeys: async () => { throw new Error('ECONNREFUSED'); } }, h);
  await assert.rejects(r.searchProcessDefinitionKeys());
  await assert.rejects(r.searchProcessDefinitionKeys());
  assert.equal(h.state().state, 'unreachable');
});

test('supervisor add forwards --on-engine-unreachable', () => {
  assert.deepEqual(reconstructWorkArgs({ 'on-engine-unreachable': 'systemctl restart x' }), ['--on-engine-unreachable', 'systemctl restart x']);
});

test('the hook runs in its own process group and the group is killed on timeout', { skip: process.platform === 'win32' }, async () => {
  /** @type {any} */ let opts;
  const child = /** @type {any} */ (new EventEmitter()); child.pid = 424242; child.kill = () => {};
  const killed = [];
  const orig = process.kill;
  process.kill = (pid, sig) => { killed.push([pid, sig]); return true; };
  try {
    const hook = createUnreachableHook({ command: 'sleep 100 & wait', timeoutMs: 5, spawnImpl: (_s, _a, o) => { opts = o; return child; } });
    hook.fire({ state: 'unreachable' });
    await new Promise((r) => setTimeout(r, 30));
  } finally { process.kill = orig; }
  assert.equal(opts.detached, true);
  assert.deepEqual(killed, [[-424242, 'SIGKILL']]);
});

test('a long poll pending past afterMs but within its request timeout is not a stall (#543)', () => {
  let t = 0;
  const h = createEngineHealth({ afterMs: 20_000, requestTimeoutMs: 300_000, now: () => t });
  const a = h.beginAttempt();
  t = 299_000;
  assert.equal(h.check().state, 'reachable');
  t = 300_000 + 150_000 + 1;
  assert.equal(h.check().state, 'reachable', 'first stalled tick is debounced');
  t += 1000;
  assert.equal(h.check().state, 'unreachable');
  h.endAttempt(a);
  t = 0;
  const d = createEngineHealth({ afterMs: 20_000, now: () => t });
  d.beginAttempt(); t = 20_000;
  d.check();
  assert.equal(d.check().state, 'unreachable');
});

test('a discovery success between failed activations resets the streak (#543 answer)', async () => {
  const h = createEngineHealth({ failures: 2, afterMs: 1e9 });
  const raw = wrapRawEngineForHealth({ activate: async () => { throw new Error('ECONNREFUSED'); } }, h);
  const r = wrapReaderForHealth({ searchProcessDefinitionKeys: async () => [] }, h);
  await assert.rejects(raw.activate({}));
  await r.searchProcessDefinitionKeys();
  await assert.rejects(raw.activate({}));
  assert.equal(h.state().state, 'reachable');
  await assert.rejects(raw.activate({}));
  assert.equal(h.state().state, 'unreachable');
  await r.searchProcessDefinitionKeys();
  assert.equal(h.state().state, 'reachable', 'a successful discovery clears a stale unreachable');
});

test('caller-aborted discovery reads are not engine failures (#543)', async () => {
  const h = createEngineHealth({ failures: 1, afterMs: 1e9 });
  const ac = new AbortController(); ac.abort();
  const abortErr = async () => { throw new Error('aborted'); };
  const r = wrapReaderForHealth({ searchProcessDefinitionKeys: abortErr, getProcessDefinitionXml: abortErr }, h);
  await assert.rejects(r.searchProcessDefinitionKeys(ac.signal));
  await assert.rejects(r.getProcessDefinitionXml('k', ac.signal));
  assert.equal(h.state().state, 'reachable');
  assert.equal(h.state().consecutiveFailures, 0);
});

test('shutdown during a pending probe runs no recovery (#543 lifecycle)', async () => {
  let fired = 0;
  const hook = createUnreachableHook({ command: 'x', spawnImpl: () => { fired += 1; const c = /** @type {any} */ (new EventEmitter()); c.kill = () => {}; return c; } });
  const h = createEngineHealth({ failures: 1, afterMs: 1e9, onTransition: (cur) => hook.fire(cur) });
  /** @type {any} */ let rejectProbe;
  const raw = wrapRawEngineForHealth({ activate: () => new Promise((_r, j) => { rejectProbe = j; }) }, h);
  const p = raw.activate({});
  h.dispose(); hook.dispose();
  rejectProbe(new Error('ECONNREFUSED'));
  await assert.rejects(p);
  assert.equal(h.check().state, 'reachable');
  assert.equal(hook.fire({ state: 'unreachable' }), false);
  assert.equal(fired, 0);
  assert.equal(h.listenerCount(), 0);
});

test('reload leaves exactly one active hook (#543 lifecycle)', () => {
  const h = createEngineHealth({ failures: 1, afterMs: 1e9 });
  const spawned = [];
  const mk = (tag) => createUnreachableHook({ command: 'x', minIntervalMs: 0, spawnImpl: () => { spawned.push(tag); const c = /** @type {any} */ (new EventEmitter()); c.pid = undefined; c.kill = () => { c.killed = true; }; return c; } });
  const listener = (cur) => current.fire(cur);
  let current = mk('old');
  h.onTransition(listener);
  current.fire({ state: 'unreachable' });
  assert.equal(current.isRunning(), true);
  const old = current;
  old.dispose();
  assert.equal(old.isRunning(), false, 'reload kills the running hook');
  current = mk('new');
  h.onTransition(listener); // re-subscribing on reload is idempotent
  assert.equal(h.listenerCount(), 1);
  h.recordFailure(new Error('down'));
  assert.deepEqual(spawned, ['old', 'new']);
  assert.equal(old.fire({ state: 'unreachable' }), false);
});

test('a single late probe does not trigger recovery (#543 debounce)', () => {
  let t = 0; let transitions = 0;
  const h = createEngineHealth({ afterMs: 10_000, now: () => t, onTransition: () => { transitions += 1; } });
  const a = h.beginAttempt();
  t = 10_000;
  assert.equal(h.check().state, 'reachable');
  h.endAttempt(a); h.recordSuccess();
  t = 20_000;
  assert.equal(h.check().state, 'reachable');
  assert.equal(transitions, 0);
});

test('one hook run at a time: a second transition while running is skipped', () => {
  let n = 0;
  const hook = createUnreachableHook({ command: 'x', minIntervalMs: 0, spawnImpl: () => { n += 1; const c = /** @type {any} */ (new EventEmitter()); c.kill = () => {}; return c; } });
  assert.equal(hook.fire({ state: 'unreachable' }), true);
  assert.equal(hook.fire({ state: 'unreachable' }), false);
  assert.equal(n, 1);
  hook.dispose();
});

test('#543 answer: failure, success, failure triggers no recovery', () => {
  let t = 0;
  const fired = [];
  const hook = createUnreachableHook({ command: 'true', spawnImpl: () => { fired.push(1); return /** @type {any} */ (new EventEmitter()); }, now: () => t });
  const h = createEngineHealth({ failures: 2, afterMs: 1000, now: () => t, onTransition: (cur) => hook.fire(cur) });
  h.recordFailure(new Error('x')); t += 10;
  h.recordSuccess(); t += 10;
  h.recordFailure(new Error('y')); t += 10;
  assert.equal(h.state().state, 'reachable');
  assert.equal(fired.length, 0);
  // time-only flip marks unreachable but never runs recovery (< N consecutive failures)
  t += 5000; h.check();
  assert.equal(h.state().state, 'unreachable');
  assert.equal(fired.length, 0);
  h.recordFailure(new Error('z'));
  assert.equal(fired.length, 1, 'streak reaching N while already unreachable runs recovery once');
  h.recordFailure(new Error('w'));
  assert.equal(fired.length, 1, 'later failures do not re-fire');
});

test('#543 adversarial: stall flips first, then N failures run the hook exactly once', () => {
  let t = 0;
  const fired = [];
  const calls = [];
  const hook = createUnreachableHook({ command: 'true', minIntervalMs: 0, spawnImpl: () => { fired.push(1); const c = /** @type {any} */ (new EventEmitter()); setImmediate(() => c.emit('exit', 0)); return c; }, now: () => t });
  const h = createEngineHealth({ failures: 3, afterMs: 1000, requestTimeoutMs: 10, now: () => t, onTransition: (cur, prev, info) => { calls.push(info?.thresholdCrossed ? 'crossed' : cur.state); hook.fire(cur); } });
  const id = h.beginAttempt();
  t += 60_000; h.check(); h.check();
  assert.equal(h.state().state, 'unreachable');
  assert.equal(fired.length, 0);
  h.endAttempt(id);
  h.recordFailure(new Error('a')); h.recordFailure(new Error('b'));
  assert.equal(fired.length, 0);
  h.recordFailure(new Error('c'));
  assert.equal(fired.length, 1);
  h.recordFailure(new Error('d'));
  assert.equal(fired.length, 1);
  assert.deepEqual(calls, ['unreachable', 'crossed']);
  // after recovery, a new outage is eligible again
  h.recordSuccess();
  for (const e of ['x', 'y', 'z']) h.recordFailure(new Error(e));
  assert.equal(h.state().state, 'unreachable');
});

test('#543 answer: a discovery success resets the streak even after activations', () => {
  const h = createEngineHealth({ failures: 2, afterMs: 1e9 });
  h.recordFailure(new Error('a'));
  h.recordSuccess({ source: 'discovery' });
  h.recordFailure(new Error('b'));
  assert.equal(h.state().state, 'reachable');
  assert.equal(h.state().consecutiveFailures, 1);
});

test('#543 answer: a stale unreachable entry clears on activation and cancels a running recovery', async () => {
  let killed = 0;
  const child = /** @type {any} */ (new EventEmitter()); child.kill = () => { killed += 1; };
  const hook = createUnreachableHook({ command: 'sleep 100', spawnImpl: () => child });
  const h = createEngineHealth({ failures: 1, afterMs: 1e9, onTransition: (cur) => { if (cur.state === 'reachable') hook.cancel(); hook.fire(cur); } });
  h.recordFailure(new Error('down'));
  assert.equal(h.state().state, 'unreachable');
  assert.equal(hook.isRunning(), true);
  const raw = { activate: async () => [] };
  await wrapRawEngineForHealth(raw, h).activate({});
  assert.equal(h.state().state, 'reachable');
  assert.equal(hook.isRunning(), false);
  assert.ok(killed >= 0);
});

test('#543 answer: old and new hub/marker engineHealth payloads both parse', () => {
  const cur = { state: 'unreachable', sinceMs: 5, consecutiveFailures: 3, lastSuccessAt: null, lastError: 'e' };
  assert.equal(coerceEngineHealth(cur).state, 'unreachable');
  assert.equal(coerceEngineHealth('engine-unreachable').state, 'unreachable');
  assert.equal(coerceEngineHealth('reachable').state, 'reachable');
  assert.equal(coerceEngineHealth({ status: 'unreachable', since: 7, failures: 2, error: 'boom' }).sinceMs, 7);
  assert.equal(coerceEngineHealth({ status: 'unreachable', failures: 2, error: 'boom' }).lastError, 'boom');
  assert.equal(coerceEngineHealth({ unreachable: true }).state, 'unreachable');
  assert.equal(coerceEngineHealth({ reachable: true }).state, 'reachable');
  assert.equal(coerceEngineHealth({ engineHealth: cur }).consecutiveFailures, 3);
  assert.equal(coerceEngineHealth({ state: 'weird' }), null);
  assert.equal(coerceEngineHealth([]), null);
});

test('cached discovery reads are not engine health successes (PR #644 review)', async () => {
  const { clearDefinitionSearchCache, withDefinitionSearchCache } = await import('./work/auto-job-types.mjs');
  clearDefinitionSearchCache({ disk: false });
  let up = true;
  const raw = {
    searchProcessDefinitionKeys: async () => { if (!up) throw new Error('ECONNREFUSED'); return ['1']; },
    getProcessDefinitionXml: async () => { if (!up) throw new Error('ECONNREFUSED'); return '<x/>'; },
  };
  const h = createEngineHealth({ failures: 1, afterMs: 1e9 });
  const r = wrapReaderForHealth(withDefinitionSearchCache(raw, 'http://cached-health/v2', { ttlMs: 1e9 }), h);
  await r.searchProcessDefinitionKeys();
  await r.getProcessDefinitionXml('1');
  up = false;
  const eng = wrapRawEngineForHealth({ activate: async () => { throw new Error('ECONNREFUSED'); } }, h);
  await assert.rejects(eng.activate({}));
  assert.equal(h.state().state, 'unreachable');
  await r.searchProcessDefinitionKeys(); // memory hit
  await r.getProcessDefinitionXml('1'); // memory hit
  assert.equal(h.state().state, 'unreachable', 'a cache hit does not clear unreachable');
  clearDefinitionSearchCache({ disk: false });
});

test('disk XML cache hits are not engine health successes (PR #644 review)', async () => {
  const { withDiskXmlCache } = await import('./xml-cache.mjs');
  const h = createEngineHealth({ failures: 1, afterMs: 1e9 });
  const raw = { searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => { throw new Error('ECONNREFUSED'); } };
  const r = wrapReaderForHealth(withDiskXmlCache(raw, { get: async () => '<x/>', put: async () => {} }), h);
  const eng = wrapRawEngineForHealth({ activate: async () => { throw new Error('ECONNREFUSED'); } }, h);
  await assert.rejects(eng.activate({}));
  assert.equal(h.state().state, 'unreachable');
  await r.getProcessDefinitionXml('1');
  assert.equal(h.state().state, 'unreachable');
});
