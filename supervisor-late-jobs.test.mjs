// @ts-check
// Issue #797: jobs that reach the client after their poll was interrupted, over both real clients.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRawEngineClient } from './supervisor-engine.mjs';
import { createFalconEngineClient } from './work/falcon-engine.mjs';

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (ok, ms = 10_000) => { for (let t = 0; t < ms && !ok(); t += 10) await wait(10); };

/** An engine whose types answer `delays[type]` ms after a poll; fix-ci always has work, others `left[type]` jobs.
 *  `dropRevoked`: a revoked Falcon credit brings nothing. */
function engine({ delays, left, dropRevoked = false }) {
  let n = 0;
  const log = { failed: [], extended: [], leased: [], handedBack: [] };
  const typeOf = {};
  // A handed-back job is offered again.
  const handedBack = (key, retries) => { log.failed.push([typeOf[key], retries]); log.handedBack.push(key); left[typeOf[key]] += 1; };
  const next = (type) => {
    if (!(left[type] > 0)) return null;
    left[type] -= 1;
    typeOf[++n] = type;
    log.leased.push(`${n}`);
    return { jobKey: `${n}`, type, retries: 3, jobLeaseToken: `l${n}` };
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
    if (path.endsWith('/failure')) handedBack(path.split('/').at(-2), body.retries);
    else if (init?.method === 'PATCH') log.extended.push(path.split('/').at(-1));
    return new Response(null, { status: 204 });
  };
  const newRest = () => createRawEngineClient({ baseUrl: 'http://engine.example.com', fetchImpl: /** @type {any} */ (fetchImpl) });
  const falcon = () => {
    const stream = {
      transport: 'falcon', leaseSupported: true, isOpen: true, closed: false,
      subscribe: (o) => {
        let credit = 0;
        return {
          closed: false,
          // Unless `dropRevoked`, delivered even when revoked meanwhile: the server dispatched it before it saw the revoke.
          grant: () => {
            const mine = ++credit;
            setTimeout(() => {
              if (dropRevoked && mine !== credit) return;
              const j = next(o.type);
              if (j) o.onJob({ ...j, fail: async (o) => handedBack(j.jobKey, o.retries) });
            }, delays[o.type]);
          },
          revoke() { credit += 1; }, unsubscribe() { credit += 1; },
        };
      },
      close() {},
    };
    return createFalconEngineClient({ stream, rest: newRest(), stallMs: 0 });
  };
  return { log, rest: newRest(), falcon, client: (transport) => (transport === 'rest' ? newRest() : falcon()) };
}

async function supervise(client, { runMs, agingMs, initialLockMs, requestTimeoutMs = 200 }, body) {
  const rt = await import('./supervisor.dist.js');
  const { Effect, Fiber } = rt;
  const ran = [];
  const keys = [];
  const registry = await Effect.runPromise(rt.makeRegistry());
  await Effect.runPromise(registry.add('w', ['fix-ci', 'analysis'], 1));
  const sup = await Effect.runPromise(rt.makeSupervisor({
    engine: rt.makeEngineClient(client),
    runner: rt.makeJobRunner({ run: async (job) => { ran.push(job.type); keys.push(job.jobKey); await wait(runMs); } }),
    registry,
    reconcileReader: rt.makeReconcileReader({ searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => '' }),
    scan: () => [],
    config: {
      idleSpacingMs: 10,
      activation: { requestTimeoutMs, minEmptyPollIntervalMs: 10, initialLockMs },
      priority: { order: [['fix-ci'], ['*'], ['analysis']], agingMs, gatherWindowMs: 20 },
    },
  }));
  const fiber = Effect.runFork(sup.run);
  try { await body(ran, { keys, drain: () => Effect.runPromise(registry.quiesce()) }); } finally { await Effect.runPromise(Fiber.interrupt(fiber)); client.close(); }
}

for (const transport of ['rest', 'falcon']) {
  test(`${transport}: a job arriving after the gather window is handed back at once with its retries, then run`, async () => {
    const e = engine({ delays: { 'fix-ci': 1, analysis: 80 }, left: { 'fix-ci': 1, analysis: 1 } });
    await supervise(transport === 'rest' ? e.rest : e.falcon(), { runMs: 1_500, agingMs: 60_000, initialLockMs: 600 }, async (ran) => {
      await until(() => ran.length >= 2);
      assert.deepEqual(ran, ['fix-ci', 'analysis']);
      assert.deepEqual(e.log.failed, [['analysis', 3]]);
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

  // Issue #822: polls that stay open after their round.
  const slow = { runMs: 1_500, agingMs: 300, initialLockMs: 15_000, requestTimeoutMs: 5_000 };
  /** Every job leased was run or handed back, once. */
  const assertAccounted = (e, ...keys) => {
    const settled = [...keys.flat(), ...e.log.handedBack];
    assert.equal(new Set(settled).size, settled.length, 'settled once');
    assert.deepEqual(settled.map(Number).sort((a, b) => a - b), e.log.leased.map(Number), 'none left leased');
  };

  test(`${transport}: a type that needs longer than a tick may wait is served under constant preferred work`, async () => {
    const e = engine({ delays: { 'fix-ci': 1, analysis: 1_200 }, left: { 'fix-ci': 1e6, analysis: 1e6 }, dropRevoked: true });
    await supervise(e.client(transport), slow, async (ran) => {
      await until(() => ran.includes('analysis'), 40_000);
      assert.ok(ran.includes('analysis'), ran.join(','));
      assert.equal(ran[0], 'fix-ci');
    });
  });

  for (const how of ['drain', 'shutdown']) {
    test(`${transport}: ${how} with an open poll leaves no job leased without a slot`, async () => {
      const e = engine({ delays: { 'fix-ci': 1, analysis: 600 }, left: { 'fix-ci': 1e6, analysis: 1e6 } });
      let keys = [];
      await supervise(e.client(transport), slow, async (ran, h) => {
        keys = h.keys;
        await until(() => ran.length === 1);
        await wait(200); // the round is over, analysis is still being asked
        assert.equal(e.log.leased.length, 1);
        if (how === 'drain') { await h.drain(); await wait(1_000); assertAccounted(e, keys); }
      });
      await wait(800);
      assert.equal(keys.length, 1);
      assertAccounted(e, keys);
    });
  }

  test(`${transport}: handoff to a replacement worker runs every job once and leaves none leased`, async () => {
    const e = engine({ delays: { 'fix-ci': 1, analysis: 600 }, left: { 'fix-ci': 1, analysis: 1 } });
    await supervise(e.client(transport), slow, async (ran, old) => {
      await until(() => ran.length === 1);
      await wait(200);
      await old.drain();
      await supervise(e.client(transport), slow, async (ran2, next) => {
        await until(() => ran2.length === 1);
        await wait(800);
        assert.deepEqual([...ran, ...ran2], ['fix-ci', 'analysis']);
        assertAccounted(e, old.keys, next.keys);
      });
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
  assert.deepEqual(calls, [['7', opts, undefined]]);
  c.close();
});

test('falcon: a hand-back whose stream fail hangs is retried over REST, not on the stuck socket', async () => {
  const calls = [];
  let streamFails = 0;
  const rest = { fail: async (...a) => { calls.push(a); }, close() {} };
  const stream = {
    transport: 'falcon', leaseSupported: true,
    subscribe: (o) => ({ closed: false, grant: () => o.onJob({ jobKey: '8', type: 'a', jobLeaseToken: 'l', fail: () => { streamFails += 1; return new Promise(() => {}); } }), revoke() {} }),
    close() {},
  };
  const c = createFalconEngineClient({ stream, rest });
  const [j] = await c.activate({ type: 'a', maxJobsToActivate: 1, requestTimeoutMs: 100, lockMs: 1_000 });
  const opts = { retries: 1, leaseToken: j.leaseToken };
  void c.fail('8', opts); // hangs (the supervisor's timeout abandons it)
  await c.fail('8', opts);
  assert.equal(streamFails, 1);
  assert.deepEqual(calls, [['8', opts, undefined]]);
  c.close();
});
