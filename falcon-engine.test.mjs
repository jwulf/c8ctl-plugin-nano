// @ts-check
// Issue #548: the Falcon (push) engine client, transport selection and the supervisor race
// over both transports.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { MIN_C8CTL_FOR_FALCON, compareVersions, createFalconEngineClient, isOutcomeUnknown, resolveWorkerTransport, selectEngineTransport } from './work/falcon-engine.mjs';
import { settleRunError } from './work/git-exec.mjs';
import { normalizeStoredProfile } from './lib/hires.mjs';
import { buildActivityPayload } from './work/agentic.mjs';
import { supervisorEngineCell } from './supervisor/js/status.mjs';
import { sdkFake } from './test-support/sdk-fake.mjs';

// A fake Falcon job stream: per-type queues; jobs are pushed asynchronously while the
// subscription holds credits (like a server), never after a revoke.
function fakeStream({ leaseSupported = true, transport = 'falcon' } = {}) {
  const queues = new Map();
  const subs = new Map();
  const settled = [];
  let nextKey = 1;
  let maxOutstanding = 0;
  const outstanding = () => [...subs.values()].reduce((n, s) => n + s.credits, 0);
  const pump = () => setImmediate(() => {
    for (const s of subs.values()) {
      const q = queues.get(s.type) ?? [];
      while (s.credits > 0 && q.length > 0 && !s.closed) {
        s.credits -= 1;
        s.delivered += 1;
        const raw = q.shift();
        s.onJob({
          ...raw,
          complete: async (variables) => { settled.push({ op: 'complete', jobKey: raw.jobKey, variables, via: 'falcon' }); },
          fail: async (o) => { settled.push({ op: 'fail', jobKey: raw.jobKey, ...o, via: 'falcon' }); },
        });
      }
    }
  });
  const stream = {
    transport,
    leaseSupported,
    isOpen: true,
    closed: false,
    subscribe(o) {
      if (o.withLease && !leaseSupported) throw new Error('lease unsupported');
      const s = {
        type: o.type, credits: o.credits ?? 0, delivered: 0, closed: false, onJob: o.onJob, opts: o,
        grant(n) { s.credits += n; maxOutstanding = Math.max(maxOutstanding, outstanding()); pump(); },
        revoke() { s.credits = 0; },
        unsubscribe() { s.credits = 0; s.closed = true; },
      };
      subs.set(o.type, s);
      return s;
    },
    close() { stream.closed = true; for (const s of subs.values()) s.unsubscribe(); },
  };
  const push = (type, n = 1) => {
    if (!queues.has(type)) queues.set(type, []);
    for (let i = 0; i < n; i++) {
      const k = String(nextKey++);
      queues.get(type).push({ jobKey: k, type, retries: 3, jobLeaseToken: `lease-${k}` });
    }
    pump();
  };
  return { stream, push, subs, settled, outstanding, maxOutstanding: () => maxOutstanding };
}

const fakeRest = (log = []) => ({
  extendLock: async (...a) => { log.push(['extendLock', ...a]); },
  complete: async (...a) => { log.push(['complete', ...a]); },
  fail: async (...a) => { log.push(['fail', ...a]); },
  activate: async () => [],
});

test('resolveWorkerTransport: flag > profile > env, default auto, unknown throws', () => {
  assert.equal(resolveWorkerTransport({ env: {} }), 'auto');
  assert.equal(resolveWorkerTransport({ env: { CAMUNDA_WORKER_TRANSPORT: 'rest' } }), 'rest');
  assert.equal(resolveWorkerTransport({ env: { NANO_WORKER_TRANSPORT: 'falcon', CAMUNDA_WORKER_TRANSPORT: 'rest' } }), 'falcon');
  assert.equal(resolveWorkerTransport({ profile: { transport: 'REST' }, env: { NANO_WORKER_TRANSPORT: 'falcon' } }), 'rest');
  assert.equal(resolveWorkerTransport({ flags: { transport: 'falcon' }, profile: { transport: 'rest' }, env: {} }), 'falcon');
  assert.throws(() => resolveWorkerTransport({ flags: { transport: 'grpc' }, env: {} }), /unknown worker transport/);
});

test('selectEngineTransport: auto uses Falcon when offered with leases', async () => {
  const f = fakeStream();
  const sel = await selectEngineTransport({ mode: 'auto', camunda: sdkFake({ openJobStream: async () => f.stream }), rest: fakeRest() });
  assert.equal(sel.transport, 'falcon');
});

test('selectEngineTransport: auto falls back to REST (REST-only engine, blocked WebSocket, no lease, old SDK)', async () => {
  const rest = fakeRest();
  for (const camunda of [
    sdkFake({}), // host SDK without openJobStream
    sdkFake({ openJobStream: async () => ({ transport: 'unavailable', unavailableReason: 'no falcon endpoint', close() {} }) }),
    sdkFake({ openJobStream: async () => { throw new Error('WebSocket blocked'); } }),
    sdkFake({ openJobStream: async () => fakeStream({ leaseSupported: false }).stream }),
  ]) {
    const sel = await selectEngineTransport({ mode: 'auto', camunda, rest });
    assert.equal(sel.transport, 'rest');
    assert.equal(sel.client, rest);
    assert.ok(sel.reason);
    await assert.rejects(selectEngineTransport({ mode: 'falcon', camunda, rest }), /falcon unavailable/);
  }
  const forcedRest = await selectEngineTransport({ mode: 'rest', camunda: sdkFake({ openJobStream: async () => { throw new Error('must not open'); } }), rest });
  assert.equal(forcedRest.transport, 'rest');
});

test('activate grants credits only for the request and revokes them after', async () => {
  const f = fakeStream();
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), worker: 'w1' });
  f.push('a', 5);
  const jobs = await c.activate({ type: 'a', maxJobsToActivate: 2, requestTimeoutMs: 1000, lockMs: 15000 });
  assert.ok(jobs.length >= 1 && jobs.length <= 2);
  assert.equal(f.outstanding(), 0);
  const sub = f.subs.get('a');
  assert.equal(sub.opts.withLease, true);
  assert.equal(sub.opts.timeout, 15000);
  assert.equal(sub.opts.worker, 'w1');
  assert.equal(jobs[0].leaseToken, `lease-${jobs[0].jobKey}`);
  // Empty: waits the request timeout, returns nothing, no credit left behind.
  const none = await c.activate({ type: 'b', maxJobsToActivate: 1, requestTimeoutMs: 20, lockMs: 15000 });
  assert.deepEqual(none, []);
  assert.equal(f.outstanding(), 0);
});

test('an interrupted (losing) activate revokes; a job arriving after it is passed on at once', async () => {
  const f = fakeStream();
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest() });
  const ac = new AbortController();
  const p = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5000, lockMs: 1000 }, ac.signal);
  await new Promise((r) => setImmediate(r));
  ac.abort();
  assert.deepEqual(await p, []);
  assert.equal(f.outstanding(), 0);
  // A job the server dispatched before it saw the revoke arrives late: the receiver gets it.
  const late = [];
  c.onLateJobs((jobs, left) => late.push([jobs.map((j) => j.jobKey), left > 900]));
  f.subs.get('a').onJob({ jobKey: '42', type: 'a', jobLeaseToken: 'l42' });
  assert.deepEqual(late, [[['42'], true]]);
  // Surplus jobs pushed while an activate is in progress go the same way when it ends.
  const q = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  await new Promise((r) => setImmediate(r));
  for (const k of ['43', '44']) f.subs.get('a').onJob({ jobKey: k, type: 'a', jobLeaseToken: 'l' });
  assert.deepEqual((await q).map((j) => j.jobKey), ['43']);
  assert.deepEqual(late[1], [['44'], true]);
});

test('complete/fail go through the pushed job; extendLock and unknown jobs use REST; no auto-fail', async () => {
  const f = fakeStream();
  const log = [];
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(log) });
  f.push('a', 2);
  const [j1] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  const [j2] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  await c.extendLock(j1.jobKey, 5000, j1.leaseToken);
  await c.complete(j1.jobKey, { ok: 1 }, j1.leaseToken);
  await c.fail(j2.jobKey, { retries: 2, errorMessage: 'x', leaseToken: j2.leaseToken });
  await c.complete('999', {}, 't');
  assert.deepEqual(f.settled.map((s) => [s.op, s.jobKey]), [['complete', j1.jobKey], ['fail', j2.jobKey]]);
  assert.deepEqual(log.map((l) => l[0]), ['extendLock', 'complete']);
  // After a reload the new stream never saw job 999: its settle goes over REST with its own lease token (fenced).
  assert.deepEqual(log[1], ['complete', '999', {}, 't']);
  assert.deepEqual(log[0], ['extendLock', j1.jobKey, 5000, j1.leaseToken, undefined]);
  // Outcome-unknown: the error surfaces; no failJob follows.
  const log2 = [];
  let onJob;
  const stream = { transport: 'falcon', leaseSupported: true, subscribe(o) { onJob = o.onJob; return { closed: false, credits: 0, grant() { onJob({ jobKey: '7', type: 'a', jobLeaseToken: 'l', complete: async () => { throw new Error('outcome unknown'); } }); }, revoke() {} }; }, close() {} };
  const c2 = createFalconEngineClient({ stream, rest: fakeRest(log2) });
  const [k] = await c2.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  await assert.rejects(c2.complete(k.jobKey, {}, k.leaseToken), /outcome unknown/);
  assert.deepEqual(log2, []);
});

test('revokeAll (drain) drops every credit; close settles later jobs over REST', async () => {
  const f = fakeStream();
  const log = [];
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(log) });
  f.push('a', 1);
  const [j] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  const p = c.activate({ type: 'b', maxJobsToActivate: 3, requestTimeoutMs: 50, lockMs: 1000 });
  await new Promise((r) => setImmediate(r));
  c.revokeAll();
  assert.equal(f.outstanding(), 0);
  await p;
  c.close();
  assert.equal(f.stream.closed, true);
  await c.complete(j.jobKey, {}, j.leaseToken);
  assert.equal(log[0][0], 'complete');
});

// Issue #846: like the SDK's stream: `onPush` takes what the server sends, and drops a job without a credit.
function crossingStream() {
  const f = fakeStream();
  const subscribe = f.stream.subscribe.bind(f.stream);
  const dropped = [];
  let subscribed = 0;
  f.stream.subscribe = (o) => {
    if (f.subs.get(o.type) && !f.subs.get(o.type).closed) throw new Error('already subscribed');
    subscribed += 1;
    const s = subscribe(o);
    s.onPush = (raw) => {
      if (s.closed || s.credits <= 0 || !raw.jobLeaseToken) return void dropped.push(raw.jobKey);
      s.credits -= 1;
      o.onJob(raw);
    };
    return s;
  };
  const job = (jobKey, lease = 'l') => ({ jobKey, type: 'a', retries: 3, jobLeaseToken: lease });
  return { ...f, dropped, job, subscribed: () => subscribed };
}
const lateOf = (c) => { const late = []; c.onLateJobs((jobs, left) => late.push(...jobs.map((j) => [j.jobKey, j.retries, j.leaseToken, left > 900]))); return late; };

test('a job that crosses a credit revoke goes to the late-jobs receiver', async () => {
  const f = crossingStream();
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest() });
  const late = lateOf(c);
  const ac = new AbortController();
  const p = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5000, lockMs: 1000 }, ac.signal);
  await new Promise((r) => setImmediate(r));
  ac.abort();
  assert.deepEqual(await p, []);
  f.subs.get('a').onPush(f.job('1'));
  assert.deepEqual(late, [['1', 3, 'l', true]]);
  // Without a lease token nothing fences a hand-back: left to the SDK.
  f.subs.get('a').onPush(f.job('2', ''));
  assert.deepEqual([late.length, f.dropped], [1, ['2']]);
  // The crossing job uses the credit of the next request; the job that one was for has none left and is passed on.
  const q = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  await new Promise((r) => setImmediate(r));
  for (const k of ['3', '4']) f.subs.get('a').onPush(f.job(k));
  assert.deepEqual((await q).map((j) => j.jobKey), ['3']);
  assert.deepEqual(late.map((l) => l[0]), ['1', '4']);
  c.close();
});

test('close keeps the stream open just long enough for a job that crosses the revoke', async () => {
  const f = crossingStream();
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), revokeGraceMs: 50 });
  const late = lateOf(c);
  const p = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5000, lockMs: 1000 });
  await new Promise((r) => setImmediate(r));
  c.close();
  assert.deepEqual([await p, f.outstanding(), f.stream.closed], [[], 0, false]);
  f.subs.get('a').onPush(f.job('1'));
  assert.deepEqual(late, [['1', 3, 'l', true]]);
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(f.stream.closed, true);
  // Nothing can be on its way when no credit was taken back: closed at once.
  const g = crossingStream();
  const idle = createFalconEngineClient({ stream: g.stream, rest: fakeRest() });
  const q = idle.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  await new Promise((r) => setImmediate(r));
  g.subs.get('a').onPush(g.job('1'));
  assert.equal((await q).length, 1);
  idle.close();
  assert.equal(g.stream.closed, true);
});

for (const how of ['close', 'retainTypes']) {
  test(`${how} still waits for a request's job when an earlier crossing job used its credit`, async () => {
    const f = crossingStream();
    const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), revokeGraceMs: 200 });
    const late = lateOf(c);
    const wait = (ms) => new Promise((r) => setTimeout(r, ms));
    const ask = (signal) => c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5000, lockMs: 1000 }, signal);
    const ac = new AbortController();
    const first = ask(ac.signal);
    await wait(0);
    ac.abort();
    assert.deepEqual(await first, []);
    await wait(120);
    const second = ask();
    await wait(0);
    f.subs.get('a').onPush(f.job('1')); // the first request's job
    assert.deepEqual((await second).map((j) => j.jobKey), ['1']);
    if (how === 'close') c.close();
    else c.retainTypes([]);
    await wait(120); // past the first revoke's grace time, within the second's
    f.subs.get('a').onPush(f.job('2'));
    assert.deepEqual([late, f.dropped], [[['2', 3, 'l', true]], []]);
    await wait(150);
    assert.equal(f.subs.get('a').closed, true);
    c.close();
  });
}

test('a revoke long ago, or a second revoke, does not make close wait', async () => {
  const f = crossingStream();
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), revokeGraceMs: 40 });
  assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5, lockMs: 1000 }), []);
  await new Promise((r) => setTimeout(r, 25));
  c.revokeAll();
  await new Promise((r) => setTimeout(r, 25));
  c.close();
  assert.equal(f.stream.closed, true);
});

test('a removed type gives back a crossing job, and can be asked for again meanwhile', async () => {
  const f = crossingStream();
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), revokeGraceMs: 50 });
  const late = lateOf(c);
  const ask = async (jobKey) => {
    const p = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
    await new Promise((r) => setImmediate(r));
    if (jobKey) f.subs.get('a').onPush(f.job(jobKey));
    else c.retainTypes([]);
    return (await p).map((j) => j.jobKey);
  };
  assert.deepEqual(await ask(), []);
  f.subs.get('a').onPush(f.job('1'));
  assert.deepEqual(late.map((l) => l[0]), ['1']);
  assert.deepEqual(await ask('2'), ['2']);
  assert.equal(f.subscribed(), 1, 'the same subscription');
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(f.subs.get('a').closed, false, 'in use again, so it stays');
  assert.deepEqual(await ask(), []);
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(f.subs.get('a').closed, true);
  assert.deepEqual(await ask('3'), ['3']);
  assert.equal(f.subscribed(), 2);
  c.close();
});

// The supervisor's own race (activateWinner) over both transports: K types, S slots. A round keeps every
// batch that answered (issue #797), so the bound here is S per TYPE; the slot bound is asserted below.
async function raceRounds({ engineRaw, push, K, S, perType, rt }) {
  const types = Array.from({ length: K }, (_, i) => `t${i}`);
  for (const t of types) push(t, perType);
  const engine = rt.makeEngineClient(engineRaw);
  const seen = new Set();
  const cfg = { ...rt.defaultActivationConfig, requestTimeoutMs: 50, minEmptyPollIntervalMs: 0 };
  let free = S;
  for (let round = 0; round < K * perType * 2 && seen.size < K * perType; round++) {
    const targets = types.map((type) => ({ type, freeSlots: free }));
    const batch = await rt.Effect.runPromise(rt.activateWinner(engine, targets, cfg));
    for (const type of types) {
      const n = batch.filter((j) => j.type === type).length;
      assert.ok(n <= S, `round ${round}: ${n} jobs of ${type} exceed S=${S}`);
    }
    for (const j of batch) {
      assert.ok(!seen.has(j.jobKey), `job ${j.jobKey} delivered twice`);
      seen.add(j.jobKey);
    }
  }
  return seen.size;
}

/** The engine side of a hand-back: the job of that type is offered again (under a new key here). */
function offeringAgain(raw, push) {
  const typeOf = new Map();
  const note = (jobs) => { for (const j of jobs) typeOf.set(j.jobKey, j.type); return jobs; };
  return {
    ...raw,
    activate: async (req, signal) => note(await raw.activate(req, signal)),
    onLateJobs: (h) => raw.onLateJobs?.((jobs, left) => h(note(jobs), left)),
    fail: async (key) => push(typeOf.get(key), 1),
  };
}

// The whole supervisor over a transport: losers of a round are handed back, never run beyond S, lost or run twice.
async function superviseAll({ engineRaw, push, K, S, perType, rt }) {
  const types = Array.from({ length: K }, (_, i) => `t${i}`);
  for (const t of types) push(t, perType);
  const total = K * perType;
  const { Effect, Fiber } = rt;
  const ran = [];
  let running = 0, peak = 0, allRan;
  const done = new Promise((r) => { allRan = r; });
  const runner = rt.makeJobRunner({
    run: async (job) => {
      ran.push(job.jobKey);
      peak = Math.max(peak, ++running);
      await new Promise((r) => setTimeout(r, 5));
      running--;
      if (ran.length >= total) allRan();
    },
  });
  const registry = await Effect.runPromise(rt.makeRegistry());
  await Effect.runPromise(registry.add('w', types, S));
  const sup = await Effect.runPromise(rt.makeSupervisor({
    engine: rt.makeEngineClient(offeringAgain(engineRaw, push)),
    runner,
    registry,
    reconcileReader: rt.makeReconcileReader({ searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => '' }),
    scan: () => [],
    config: { idleSpacingMs: 10, activation: { requestTimeoutMs: 50, minEmptyPollIntervalMs: 0 } },
  }));
  const fiber = Effect.runFork(sup.run);
  let timer;
  await Promise.race([done, new Promise((r) => { timer = setTimeout(r, 15_000); })]);
  clearTimeout(timer);
  await Effect.runPromise(Fiber.interrupt(fiber));
  assert.equal(ran.length, total, `ran ${ran.length} of ${total}`);
  assert.equal(new Set(ran).size, total, 'a job ran twice');
  assert.ok(peak <= S, `${peak} jobs ran at once with S=${S}`);
}

test('supervisor race: at most S per type each round, S never exceeded running, every job once (falcon + rest)', async () => {
  const rt = await import('./supervisor.dist.js');
  const K = 4, S = 2, perType = 3;
  // Falcon
  const f = fakeStream();
  const falcon = createFalconEngineClient({ stream: f.stream, rest: fakeRest() });
  assert.equal(await raceRounds({ engineRaw: falcon, push: f.push, K, S, perType, rt }), K * perType);
  assert.equal(f.outstanding(), 0);
  const f2 = fakeStream();
  await superviseAll({ engineRaw: createFalconEngineClient({ stream: f2.stream, rest: fakeRest() }), push: f2.push, K, S, perType, rt });
  // REST (an in-memory activateJobs)
  const queues = new Map();
  let key = 1;
  const rest = {
    ...fakeRest(),
    activate: async (req, signal) => {
      const q = queues.get(req.type) ?? [];
      if (q.length === 0) {
        await new Promise((r) => { const t = setTimeout(r, req.requestTimeoutMs); signal?.addEventListener('abort', () => { clearTimeout(t); r(); }, { once: true }); });
        return [];
      }
      await new Promise((r) => setImmediate(r)); // the winner's tick interrupts the losers first
      if (signal?.aborted) return [];
      return q.splice(0, req.maxJobsToActivate);
    },
  };
  const pushRest = (type, n) => { if (!queues.has(type)) queues.set(type, []); for (let i = 0; i < n; i++) queues.get(type).push({ jobKey: String(key++), type }); };
  assert.equal(await raceRounds({ engineRaw: rest, push: pushRest, K, S, perType, rt }), K * perType);
  await superviseAll({ engineRaw: rest, push: pushRest, K, S, perType, rt });
});

test('status: the transport is on the activity marker and in the ENGINE cell', () => {
  const p = buildActivityPayload(/** @type {any} */ ({ pid: 1, updatedAt: 1, jobs: [], engine: 'http://localhost:8080', transport: 'falcon' }));
  assert.equal(p.transport, 'falcon');
  assert.equal(buildActivityPayload(/** @type {any} */ ({ pid: 1, updatedAt: 1, jobs: [], transport: 'bogus' })).transport, null);
  const w = { state: 'running', activity: { state: 'idle', jobs: [] }, engine: 'http://localhost:8080', transport: 'falcon' };
  assert.equal(supervisorEngineCell(w), 'localhost:8080 [falcon]');
  assert.equal(supervisorEngineCell({ ...w, transport: 'rest' }), 'localhost:8080 [rest]');
  assert.equal(supervisorEngineCell({ ...w, transport: null }), 'localhost:8080');
});

// Review round 2 (PR 633): settlement classes.
const oneJobStream = (makeJob) => {
  let onJob;
  return { transport: 'falcon', leaseSupported: true, subscribe(o) { onJob = o.onJob; return { closed: false, credits: 0, grant() { onJob(makeJob()); }, revoke() {} }; }, close() {} };
};

test('outcome-unknown settle errors keep the classification and suppress the fallback fail', async () => {
  for (const cause of [Object.assign(new Error('x'), { outcomeUnknown: true }), Object.assign(new Error('x'), { code: 'OUTCOME_UNKNOWN' }), new Error('outcome unknown')]) {
    for (const op of ['complete', 'fail']) {
      const c = createFalconEngineClient({ stream: oneJobStream(() => ({ jobKey: '7', type: 'a', jobLeaseToken: 'l', complete: async () => { throw cause; }, fail: async () => { throw cause; } })), rest: fakeRest() });
      const [k] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
      const err = await (op === 'complete' ? c.complete(k.jobKey, {}, k.leaseToken) : c.fail(k.jobKey, { leaseToken: k.leaseToken })).catch((e) => e);
      assert.equal(err.outcomeUnknown, true);
      assert.equal(isOutcomeUnknown(new Error('wrapped', { cause: err })), true);
      let failed = 0;
      const logger = { warn() {}, error() {} };
      await settleRunError({ err: new Error('wrapped', { cause: err }), settleJob: { fail: async () => { failed++; } }, profileName: 'p', jobType: 't', jobKey: '7', retries: 1, logger, abortSignal: undefined });
      assert.equal(failed, 0);
    }
  }
  // A known rejection still gets the fallback fail.
  let failed = 0;
  await settleRunError({ err: new Error('boom'), settleJob: { fail: async () => { failed++; } }, profileName: 'p', jobType: 't', jobKey: '7', retries: 1, abortSignal: undefined, logger: { warn() {}, error() {} } });
  assert.equal(failed, 1);
});

test('a stale activation settles over REST with its own token after same-key redelivery', async () => {
  let n = 0;
  const viaSocket = [];
  const c = createFalconEngineClient({ stream: oneJobStream(() => { n++; const t = `l${n}`; return { jobKey: '7', type: 'a', jobLeaseToken: t, complete: async () => { viaSocket.push(['complete', t]); }, fail: async () => { viaSocket.push(['fail', t]); } }; }), rest: fakeRest((globalThis.__rl = [])) });
  const log = globalThis.__rl;
  const [old] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  const [fresh] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 });
  await c.complete(old.jobKey, {}, old.leaseToken);
  await c.fail(old.jobKey, { leaseToken: old.leaseToken });
  assert.deepEqual(log.map((l) => l[0]), ['complete', 'fail']);
  assert.equal(log[0][3], old.leaseToken);
  // The newer activation is still cached and settles over the socket with its own job.
  await c.complete(fresh.jobKey, {}, fresh.leaseToken);
  assert.deepEqual(viaSocket, [['complete', fresh.leaseToken]]);
});

test('unsettled activations are bounded and releasable', async () => {
  let n = 0;
  const viaSocket = [];
  const log = [];
  const c = createFalconEngineClient({ maxPushed: 2, stream: oneJobStream(() => { n++; const k = String(n); return { jobKey: k, type: 'a', jobLeaseToken: `l${k}`, complete: async () => { viaSocket.push(k); } }; }), rest: fakeRest(log) });
  const jobs = [];
  for (let i = 0; i < 3; i++) jobs.push(...await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 }));
  await c.complete(jobs[0].jobKey, {}, jobs[0].leaseToken); // evicted → REST
  c.releaseJob(jobs[1].jobKey, jobs[1].leaseToken);
  await c.complete(jobs[1].jobKey, {}, jobs[1].leaseToken); // released → REST
  await c.complete(jobs[2].jobKey, {}, jobs[2].leaseToken);
  assert.deepEqual(log.map((l) => l[1]), ['1', '2']);
  assert.deepEqual(viaSocket, ['3']);
});

test('a failed credit grant rejects activate instead of returning an empty batch', async () => {
  let revoked = 0;
  const stream = { transport: 'falcon', leaseSupported: true, subscribe() { return { closed: false, credits: 0, grant() { throw new Error('grant refused'); }, revoke() { revoked++; } }; }, close() {} };
  const c = createFalconEngineClient({ stream, rest: fakeRest() });
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000, lockMs: 1000 }), /grant refused/);
  assert.equal(revoked, 1);
});

test('a stored profile keeps its transport through normalization', () => {
  const { profile } = normalizeStoredProfile('w', { rank: 'senior', command: 'x', transport: 'rest' });
  assert.equal(profile.transport, 'rest');
  assert.equal(resolveWorkerTransport({ profile, env: { NANO_WORKER_TRANSPORT: 'falcon' } }), 'rest');
});

test('an aborted activate never revokes the credits of a replacement that reused the subscription', async () => {
  let credits = 0;
  const stream = { transport: 'falcon', leaseSupported: true, subscribe() { return { closed: false, credits: 0, grant(n) { credits += n; }, revoke() { credits = 0; } }; }, close() {} };
  const c = createFalconEngineClient({ stream, rest: fakeRest() });
  const ac1 = new AbortController();
  const p1 = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5000, lockMs: 1000 }, ac1.signal);
  ac1.abort();
  const ac2 = new AbortController();
  const p2 = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5000, lockMs: 1000 }, ac2.signal);
  assert.deepEqual(await p1, []);
  await new Promise((r) => setImmediate(r));
  assert.equal(credits, 1, 'the replacement keeps its credit');
  ac2.abort();
  await p2;
  assert.equal(credits, 0);
});

test('failProvisioningJob sends no fallback fail after an outcome-unknown rejection', async () => {
  const { failProvisioningJob } = await import('./work/secrets.mjs');
  let calls = 0;
  const settleJob = { fail: async () => { calls++; const e = new Error('wrapped', { cause: Object.assign(new Error('x'), { outcomeUnknown: true }) }); throw e; } };
  const logger = { error() {}, warn() {}, info() {} };
  assert.equal(await failProvisioningJob(settleJob, { errorMessage: 'm', retries: 2 }, { logger }), undefined);
  assert.equal(calls, 1);
  let plain = 0;
  await failProvisioningJob({ fail: async () => { plain++; throw new Error('rejected'); } }, { errorMessage: 'm', retries: 2 }, { logger });
  assert.equal(plain, 2, 'an ordinary rejection still retries once');
});

test('Falcon is the default on Nano: auto picks Falcon when the SDK has openJobStream, REST otherwise (issue #636)', async () => {
  const rest = fakeRest();
  const mode = resolveWorkerTransport({ env: {} });
  assert.equal(mode, 'auto');
  const f = fakeStream();
  const onNano = await selectEngineTransport({ mode, camunda: sdkFake({ openJobStream: async () => f.stream }), rest });
  assert.equal(onNano.transport, 'falcon');
  assert.notEqual(onNano.client, rest);
  onNano.client.close?.();
  const oldSdk = await selectEngineTransport({ mode, camunda: sdkFake({}), rest });
  assert.equal(oldSdk.transport, 'rest');
  assert.equal(oldSdk.client, rest);
  assert.match(oldSdk.reason, new RegExp(`>= ${MIN_C8CTL_FOR_FALCON.replace(/\./g, '\\.')}`));
});

test('minimum c8ctl for Falcon matches package.json c8ctl.minVersion', () => {
  const pkg = JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf8'));
  assert.equal(pkg.c8ctl.minVersion, MIN_C8CTL_FOR_FALCON);
  assert.equal(MIN_C8CTL_FOR_FALCON, '4.8.0-alpha.118');
});

test('selectEngineTransport: no lease names the c8ctl upgrade on an old host c8ctl, the engine otherwise (issue #696)', async () => {
  const rest = fakeRest();
  const noLease = sdkFake({ openJobStream: async () => fakeStream({ leaseSupported: false }).stream });
  const old = await selectEngineTransport({ mode: 'auto', camunda: noLease, rest, hostC8ctlVersion: '4.8.0-alpha.117' });
  assert.equal(old.transport, 'rest');
  assert.equal(old.reason, "the host c8ctl SDK can't detect leased activation on Nano; upgrade c8ctl to >= 4.8.0-alpha.118");
  for (const v of ['4.8.0-alpha.118', '4.8.0', '4.9.1', null]) {
    const cur = await selectEngineTransport({ mode: 'auto', camunda: noLease, rest, hostC8ctlVersion: v });
    assert.equal(cur.reason, 'the engine does not support leased activation over Falcon', String(v));
  }
  await assert.rejects(selectEngineTransport({ mode: 'falcon', camunda: noLease, rest, hostC8ctlVersion: '4.8.0-alpha.104' }), /upgrade c8ctl/);
  const f = fakeStream();
  const ok = await selectEngineTransport({ mode: 'auto', camunda: sdkFake({ openJobStream: async () => f.stream }), rest, hostC8ctlVersion: '4.8.0-alpha.104' });
  assert.equal(ok.transport, 'falcon');
  assert.equal(ok.reason, undefined);
  ok.client.close?.();
});

test('compareVersions orders prereleases numerically', () => {
  assert.equal(compareVersions('4.8.0-alpha.99', '4.8.0-alpha.118'), -1);
  assert.equal(compareVersions('4.8.0', '4.8.0-alpha.118'), 1);
  assert.equal(compareVersions('4.8.0-alpha.118', '4.8.0-alpha.118'), 0);
  assert.equal(compareVersions('junk', '4.8.0'), null);
});

// Issue #634: buffered jobs of a removed type are handed back; a stalled stream is reported and reopened.
test('retainTypes drops a removed type\'s buffer and logs the job keys; idle types are swept', async () => {
  const f = fakeStream();
  const warns = [];
  let t = 1_000_000;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn: (m) => warns.push(m) }, typeIdleMs: 1000, stallMs: 0, now: () => t });
  const late = [];
  c.onLateJobs((jobs) => late.push(...jobs.map((j) => j.jobKey)));
  const p = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000 });
  await new Promise((r) => setImmediate(r));
  for (const k of ['1', '2', '3']) f.subs.get('a').onJob({ jobKey: k, type: 'a', retries: 3 });
  assert.deepEqual(c.retainTypes(['b']).sort(), ['1', '2', '3']);
  assert.deepEqual(late, ['1', '2', '3']);
  await p;
  assert.match(warns.join('\n'), /handed back 3 buffered job\(s\) of type a \(type removed\): 1, 2, 3/);
  assert.equal(f.subs.get('a').closed, true);
  // idle sweep: type b asked once, then not for > typeIdleMs
  await c.activate({ type: 'b', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  t += 5000;
  await c.activate({ type: 'c', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  assert.equal(f.subs.get('b').closed, true);
});

test('a stalled stream (no frame, ping unanswered) fails activate and is reopened', async () => {
  const f = fakeStream();
  f.stream.ping = () => new Promise(() => {});
  const f2 = fakeStream();
  let t = 0;
  let reopened = 0;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, now: () => t, reopen: async () => { reopened++; return f2.stream; } });
  assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), []); // fresh: no probe
  t = 1000;
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), (/** @type {any} */ e) => e.falconStalled && /stalled.*reopened/.test(e.message));
  assert.equal(reopened, 1);
  assert.equal(f.stream.closed, true);
  f2.push('a', 1);
  assert.equal((await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000 })).length, 1);
  // an answered ping keeps the stream
  f2.stream.ping = async () => {};
  t = 5000;
  assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), []);
  assert.equal(reopened, 1);
  // a closed socket is stalled even without ping
  f2.stream.isOpen = false;
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), /socket closed/);
});

test('concurrent stalled activations share one recovery (no healthy replacement closed)', async () => {
  const f = fakeStream();
  f.stream.ping = () => new Promise(() => {});
  let t = 0;
  let reopened = 0;
  const made = [];
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, now: () => t, reopen: async () => { reopened++; const n = fakeStream(); made.push(n); return n.stream; } });
  await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  await c.activate({ type: 'b', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  t = 1000;
  const rs = await Promise.allSettled([
    c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }),
    c.activate({ type: 'b', maxJobsToActivate: 1, requestTimeoutMs: 5 }),
  ]);
  assert.ok(rs.every((r) => r.status === 'rejected'));
  assert.equal(reopened, 1);
  assert.notEqual(made[0].stream.closed, true);
});

test('a stream reopened after close() is closed, not adopted', async () => {
  const f = fakeStream();
  f.stream.ping = () => new Promise(() => {});
  const f2 = fakeStream();
  let t = 0;
  /** @type {any} */ let release;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, now: () => t, reopen: () => new Promise((r) => { release = () => r(f2.stream); }) });
  await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  t = 1000;
  const p = c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  while (!release) await new Promise((r) => setTimeout(r, 1));
  c.close();
  release();
  await assert.rejects(p, (/** @type {any} */ e) => e.falconStalled && !/reopened/.test(e.message));
  assert.equal(f2.stream.closed, true);
});

test('a closed stream that rejects subscribe() is reopened before setup', async () => {
  for (const which of ['subscribe']) {
    const f = fakeStream();
    const f2 = fakeStream();
    let reopened = 0;
    const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, reopen: async () => { reopened++; return f2.stream; } });
    f.stream.isOpen = false;
    f.stream.subscribe = () => { throw new Error('stream closed'); };
    await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), (/** @type {any} */ e) => e.falconStalled && /reopened/.test(e.message));
    assert.equal(reopened, 1, which);
    f2.push('a', 1);
    assert.equal((await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000 })).length, 1, which);
  }
});

test('a subscription grant() that throws on a closed stream triggers reopen (not a pre-check)', async () => {
  const f = fakeStream();
  const f2 = fakeStream();
  let reopened = 0;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, reopen: async () => { reopened++; return f2.stream; } });
  const origSub = f.stream.subscribe.bind(f.stream);
  f.stream.subscribe = (o) => { const sub = origSub(o); sub.grant = () => { f.stream.closed = true; throw new Error('stream closed'); }; return sub; };
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), (/** @type {any} */ e) => e.falconStalled);
  assert.equal(reopened, 1);
});

test('a frame that arrives while the ping is pending prevents a reopen', async () => {
  const f = fakeStream();
  let t = 0;
  f.stream.ping = () => { t = 1000; f.stream.lastFrameAt = 1000; return new Promise(() => {}); };
  let reopened = 0;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, now: () => t, reopen: async () => { reopened++; return fakeStream().stream; } });
  t = 500;
  assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), []);
  assert.equal(reopened, 0);
  assert.notEqual(f.stream.closed, true);
  c.close();
});

test('idle types are swept without any further activate (last type removed)', async () => {
  const f = fakeStream();
  let t = 1_000_000;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), typeIdleMs: 20, stallMs: 0, now: () => t });
  await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  t += 5000;
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(f.subs.get('a').closed, true);
  c.close();
});

test('a stream without ping() (SDK JobStream: isOpen only) is refreshed once frames go stale', async () => {
  const f = fakeStream();
  delete f.stream.ping;
  const f2 = fakeStream();
  delete f2.stream.ping;
  let t = 0;
  let reopened = 0;
  let fail = false;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, now: () => t, reopen: async () => { reopened++; if (fail) throw new Error('down'); return f2.stream; } });
  assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), []);
  t = 1000;
  // open but silent: refreshed (not a failure), old stream closed
  assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), []);
  assert.equal(reopened, 1);
  assert.equal(f.stream.closed, true);
  f2.push('a', 1);
  assert.equal((await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000 })).length, 1);
  // a refresh that cannot reopen is reported as a stall
  t = 5000;
  fail = true;
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), (/** @type {any} */ e) => e.falconStalled && /no ping; refresh failed/.test(e.message));
});

test('replacing the stream drops cached settlers: in-flight jobs settle over REST', async () => {
  for (const withPing of [true, false]) {
    const f = fakeStream();
    if (withPing) f.stream.ping = () => new Promise(() => {});
    let t = 0;
    const restLog = [];
    const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(restLog), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, now: () => t, reopen: async () => fakeStream().stream });
    f.push('a', 1);
    const [job] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 1000 });
    t = 1000;
    if (withPing) await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), /reopened/);
    else assert.deepEqual(await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), []);
    assert.equal(f.stream.closed, true);
    await c.complete(job.jobKey, { ok: 1 }, job.leaseToken);
    assert.equal(f.settled.length, 0, `withPing=${withPing}`);
    assert.equal(restLog.filter((e) => e[0] === 'complete').length, 1, `withPing=${withPing}`);
  }
});

// Issue #680: repeated stalls back off the reopen and are reported as persistent.
test('repeated stalls count a streak, back off reopens and reset on a frame', async () => {
  const mk = () => { const s = fakeStream(); s.stream.ping = () => new Promise(() => {}); return s; };
  const f = mk();
  let t = 0;
  let reopened = 0;
  let cur = f;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 5, reopenBackoffMs: 1000, persistentStalls: 3, now: () => t, reopen: async () => { reopened++; cur = mk(); return cur.stream; } });
  const act = (ms = 5) => c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: ms });
  t = 1000;
  await assert.rejects(act(), (/** @type {any} */ e) => e.falconStallStreak === 1 && !e.falconStallPersistent && /reopened/.test(e.message));
  assert.equal(reopened, 1);
  t = 1200; // stalled again, inside the 1s backoff: no reopen
  await assert.rejects(act(), (/** @type {any} */ e) => e.falconStallStreak === 2 && /backing off/.test(e.message) && /2 stalls in a row/.test(e.message));
  assert.equal(reopened, 1);
  t = 3000; // past backoff (1000 * 2^1)
  await assert.rejects(act(), (/** @type {any} */ e) => e.falconStallStreak === 3 && e.falconStallPersistent && /persistent/.test(e.message) && /reopened/.test(e.message));
  assert.equal(reopened, 2);
  assert.equal(c.streamHealth().persistent, true);
  cur.push('a', 1);
  assert.equal((await act(1000)).length, 1);
  assert.deepEqual(c.streamHealth().stallStreak, 0);
  c.close?.();
});

test('a slow but live ping (answered after the timeout) widens the ping timeout', async () => {
  const f = fakeStream();
  /** @type {any} */ let resolvePing;
  f.stream.ping = () => new Promise((r) => { resolvePing = r; });
  let t = 0;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, maxPingTimeoutMs: 500, now: () => t, reopen: async () => { const n = fakeStream(); n.stream.ping = async () => {}; return n.stream; } });
  t = 1000;
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), /ping unanswered/);
  t = 1300;
  resolvePing();
  await new Promise((r) => setImmediate(r));
  assert.equal(c.streamHealth().pingTimeoutMs, 500);
  c.close?.();
});

test('a healthy SDK frame (non-job traffic) between stalls resets the streak', async () => {
  const f = fakeStream();
  f.stream.ping = () => new Promise(() => {});
  let t = 0;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 5, reopenBackoffMs: 1000, now: () => t, reopen: async () => null });
  const act = () => c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 });
  t = 1000;
  await assert.rejects(act(), (/** @type {any} */ e) => e.falconStallStreak === 1);
  f.stream.lastFrameAt = 1500; // heartbeat frame from the SDK
  t = 1550;
  assert.deepEqual(await act(), []);
  assert.equal(c.streamHealth().stallStreak, 0);
  c.close?.();
});

test('a late pong on the still-current stream marks it healthy; a cancelled ping widens the timeout', async () => {
  const f = fakeStream();
  /** @type {any} */ let resolvePing;
  f.stream.ping = () => new Promise((r) => { resolvePing = r; });
  let t = 0;
  const c = createFalconEngineClient({ stream: f.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, maxPingTimeoutMs: 500, now: () => t, reopen: async () => null });
  t = 1000;
  await assert.rejects(c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), /ping unanswered/);
  assert.equal(c.streamHealth().stallStreak, 1);
  t = 1020;
  resolvePing();
  await new Promise((r) => setImmediate(r));
  assert.equal(c.streamHealth().stallStreak, 0);
  c.close?.();

  const g = fakeStream();
  /** @type {any} */ let rejectPing;
  g.stream.ping = () => new Promise((_, rej) => { rejectPing = rej; });
  const origClose = g.stream.close.bind(g.stream);
  g.stream.close = () => { origClose(); rejectPing(new Error('closed')); };
  t = 0;
  const d = createFalconEngineClient({ stream: g.stream, rest: fakeRest(), logger: { warn() {} }, stallMs: 100, pingTimeoutMs: 10, maxPingTimeoutMs: 500, now: () => t, reopen: async () => fakeStream().stream });
  t = 1000;
  await assert.rejects(d.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 5 }), /reopened/);
  await new Promise((r) => setImmediate(r));
  assert.equal(d.streamHealth().pingTimeoutMs, 20);
  d.close?.();
});
