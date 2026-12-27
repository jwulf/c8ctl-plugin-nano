// @ts-check
// Issue #797: jobs that reach the client after their poll was interrupted, over both real clients.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createLateJobs } from './lib/late-jobs.mjs';
import { createRawEngineClient } from './supervisor-engine.mjs';
import { createFalconEngineClient } from './work/falcon-engine.mjs';

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (ok, ms = 10_000) => { for (let t = 0; t < ms && !ok(); t += 10) await wait(10); };

/** An engine whose types answer `delays[type]` ms after a poll; fix-ci always has work, others `left[type]` jobs. */
function engine({ delays, left }) {
  let n = 0;
  const log = { failed: [], extended: [] };
  const next = (type) => {
    if (!(left[type] > 0)) return null;
    left[type] -= 1;
    return { jobKey: `${++n}`, type, retries: 3, jobLeaseToken: `l${n}` };
  };
  const fetchImpl = async (url, init) => {
    const path = new URL(String(url)).pathname;
    const body = init?.body ? JSON.parse(init.body) : {};
    const json = (v) => new Response(JSON.stringify(v), { status: 200, headers: { 'content-type': 'application/json' } });
    if (path.endsWith('/jobs/activation')) {
      await wait(delays[body.type] ?? 200);
      const job = next(body.type);
      return json({ jobs: job ? [job] : [] });
    }
    if (path.endsWith('/failure')) log.failed.push(path.split('/').at(-2));
    else if (init?.method === 'PATCH') log.extended.push(path.split('/').at(-1));
    return new Response(null, { status: 204 });
  };
  const rest = createRawEngineClient({ baseUrl: 'http://engine.example.com', fetchImpl: /** @type {any} */ (fetchImpl) });
  const falcon = () => {
    const stream = {
      transport: 'falcon', leaseSupported: true, isOpen: true, closed: false,
      subscribe: (o) => ({
        closed: false,
        // Delivered even when revoked meanwhile: the server dispatched it before it saw the revoke.
        grant: () => { setTimeout(() => { const j = next(o.type); if (j) o.onJob({ ...j, fail: async () => { log.failed.push(j.jobKey); } }); }, delays[o.type]); },
        revoke() {}, unsubscribe() {},
      }),
      close() {},
    };
    return createFalconEngineClient({ stream, rest, stallMs: 0 });
  };
  return { log, rest, falcon };
}

async function supervise(client, { runMs, agingMs, initialLockMs }, body) {
  const rt = await import('./supervisor.dist.js');
  const { Effect, Fiber } = rt;
  const ran = [];
  const registry = await Effect.runPromise(rt.makeRegistry());
  await Effect.runPromise(registry.add('w', ['fix-ci', 'analysis'], 1));
  const sup = await Effect.runPromise(rt.makeSupervisor({
    engine: rt.makeEngineClient(client),
    runner: rt.makeJobRunner({ run: async (job) => { ran.push(job.type); await wait(runMs); } }),
    registry,
    reconcileReader: rt.makeReconcileReader({ searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => '' }),
    scan: () => [],
    config: {
      idleSpacingMs: 10,
      activation: { requestTimeoutMs: 200, minEmptyPollIntervalMs: 10, initialLockMs },
      priority: { order: [['fix-ci'], ['*'], ['analysis']], agingMs, gatherWindowMs: 20 },
    },
  }));
  const fiber = Effect.runFork(sup.run);
  try { await body(ran); } finally { await Effect.runPromise(Fiber.interrupt(fiber)); client.close(); }
}

for (const transport of ['rest', 'falcon']) {
  test(`${transport}: a job arriving after the gather window is parked and renewed, then run (not lost or handed back)`, async () => {
    const e = engine({ delays: { 'fix-ci': 1, analysis: 80 }, left: { 'fix-ci': 1, analysis: 1 } });
    await supervise(transport === 'rest' ? e.rest : e.falcon(), { runMs: 1_500, agingMs: 60_000, initialLockMs: 600 }, async (ran) => {
      await until(() => ran.length >= 2);
      assert.deepEqual(ran, ['fix-ci', 'analysis']);
      assert.ok(e.log.extended.includes('2'), 'its lease was renewed while the slot was busy');
      assert.deepEqual(e.log.failed, []);
    });
  });

  test(`${transport}: a type that always answers late is not starved by constant preferred work`, async () => {
    const e = engine({ delays: { 'fix-ci': 1, analysis: 80 }, left: { 'fix-ci': 1e6, analysis: 1e6 } });
    await supervise(transport === 'rest' ? e.rest : e.falcon(), { runMs: 400, agingMs: 300, initialLockMs: 600 }, async (ran) => {
      await until(() => ran.includes('analysis'));
      assert.ok(ran.includes('analysis'), ran.join(','));
      assert.equal(ran[0], 'fix-ci');
    });
  });
}

test('falcon: a hand-back the stream rejected is retried over REST with the same lease', async () => {
  const calls = [];
  const rest = { fail: async (...a) => { calls.push(a); }, close() {} };
  const stream = {
    transport: 'falcon', leaseSupported: true,
    subscribe: (o) => ({ closed: false, grant: () => o.onJob({ jobKey: '7', type: 'a', jobLeaseToken: 'l', fail: async () => { throw new Error('HTTP 503'); } }), revoke() {} }),
    close() {},
  };
  const c = createFalconEngineClient({ stream, rest });
  const [j] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 100, lockMs: 1_000 });
  const opts = { retries: 1, leaseToken: j.leaseToken };
  await assert.rejects(c.fail('7', opts), /503/);
  await c.fail('7', opts);
  assert.deepEqual(calls, [['7', opts]]);
  c.close();
});

test('without a receiver (or when it throws) late jobs are handed back with their retries and lease', async () => {
  for (const handler of [null, () => { throw new Error('boom'); }]) {
    const calls = [];
    const late = createLateJobs(async (key, o) => { calls.push([key, o.retries, o.leaseToken]); });
    late.setHandler(handler);
    late.emit([{ jobKey: '1', retries: 2, leaseToken: 'l' }, {}], 100);
    assert.deepEqual(calls, [['1', 2, 'l']]);
  }
});
