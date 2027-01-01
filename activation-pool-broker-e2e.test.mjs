// Issue #627: the activation pool (issue #551) through the host SDK against a REAL gateway. The counting server of
// activation-connection-churn.test.mjs and its raw `fetch` cannot show how the SDK's own HTTP agent and its
// `cancel()` behave, nor whether the engine leases a job to a long-poll whose client is gone.
//
// The SDK client is the one c8ctl builds for plugins (the pinned @camunda8/cli). It reaches a disposable engine
// (test-support/broker-e2e.mjs) through a TCP tap that counts connections and activation requests; the test's own calls
// go straight to the engine. Every lock is far longer than the test, so a job that is lost instead of handed back
// cannot come back by itself. Required in the "Activation pool against a real gateway" CI job (NANO_E2E_REQUIRED=1).
import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createRawEngineClient } from './supervisor-engine.mjs';
import { run, skip, sleep, startEngine, stop } from './test-support/broker-e2e.mjs';
import { falconGate, frameDecoder } from './test-support/falcon-gate.mjs';
import { selectEngineTransport } from './work/falcon-engine.mjs';
import { bindJobSettle } from './work/job-settle.mjs';

const HOST_SDK = new URL('./node_modules/@camunda8/cli/dist/core/client.js', import.meta.url).href;
const LOCK_MS = 600_000;
const POLL_MS = 60_000;
const RETRIES = 3;

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="pool" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t"/>
    <bpmn:serviceTask id="t">
      <bpmn:extensionElements><zeebe:taskDefinition type="=jobType" retries="${RETRIES}"/></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e"/>
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>`;

const children = [];
const taps = [];
let dir;
let env;
let engine;
let sdk; // address -> host SDK client
let control; // straight to the engine

/** Fail with `what` instead of hanging until the test times out. */
function within(ms, what, promise) {
  let t;
  return Promise.race([promise, new Promise((_r, reject) => { t = setTimeout(() => reject(new Error(`timed out after ${ms}ms: ${what}`)), ms); })]).finally(() => clearTimeout(t));
}
async function until(what, ok, ms = 10_000) {
  for (const end = Date.now() + ms; !ok(); await sleep(10)) if (Date.now() > end) assert.fail(`timed out waiting for ${what}`);
}

const POLL_LINE = 'POST /v2/jobs/activation ';
/** Counts the activation requests of ONE connection; a request line may be split over any number of chunks. */
function pollCounter() {
  let tail = ''; // shorter than POLL_LINE, so nothing is counted twice
  return (chunk) => {
    const text = tail + chunk.toString('latin1');
    tail = text.slice(-(POLL_LINE.length - 1));
    return text.split(POLL_LINE).length - 1;
  };
}

test('the tap counts activation requests however TCP splits them', () => {
  const poll = `${POLL_LINE}HTTP/1.1\r\nHost: localhost\r\n\r\n{}`;
  const wire = Buffer.from(`${poll}POST /v2/jobs/1/completion HTTP/1.1\r\n\r\n{}${poll}`);
  const total = (chunks) => { const count = pollCounter(); return chunks.reduce((n, c) => n + count(c), 0); };
  assert.equal(total([wire]), 2);
  for (let i = 1; i < wire.length; i++) assert.equal(total([wire.subarray(0, i), wire.subarray(i)]), 2, `split at byte ${i}`);
  assert.equal(total(Array.from(wire, (b) => Buffer.from([b]))), 2, 'one byte at a time');
});

test('the gate reads WebSocket frames however TCP splits them', () => {
  const frame = (op, text, mask) => {
    const data = Buffer.from(text);
    const n = data.length;
    const size = n < 126 ? [n] : n < 65_536 ? [126, n >> 8, n & 255] : [127, 0, 0, 0, 0, 0, n >> 16, (n >> 8) & 255, n & 255];
    if (mask) size[0] |= 0x80;
    return Buffer.concat([Buffer.from([0x80 | op, ...size, ...(mask ?? [])]), mask ? data.map((b, i) => b ^ mask[i % 4]) : data]);
  };
  const head = Buffer.from('GET / HTTP/1.1\r\nUpgrade: websocket\r\n\r\n');
  const messages = [{ a: 1 }, { b: 'x'.repeat(300) }, { c: 'y'.repeat(70_000) }];
  for (const mask of [null, [1, 2, 3, 250]]) {
    const wire = Buffer.concat([head, ...messages.map((m) => frame(1, JSON.stringify(m), mask)), frame(8, '\x03\xe8bye', mask)]);
    const expected = [...messages.map((json) => ({ op: 1, json })), { op: 8, json: null }];
    const read = (chunks) => { const decode = frameDecoder(); return chunks.flatMap((c) => decode(c)); };
    assert.deepEqual(read([wire]), expected);
    for (let i = 1; i < 400; i++) assert.deepEqual(read([wire.subarray(0, i), wire.subarray(i)]), expected, `split at byte ${i}`);
  }
  assert.deepEqual(frameDecoder()(Buffer.from('GET / HTTP/1.1\r\n\r\n\x81\x02{}', 'latin1')), [], 'not a WebSocket');
});

/**
 * A TCP pass-through to the engine: `opened` connections, those still `open`, and activation requests seen. A `gate`
 * decides when the worker gets what the engine sends over Falcon.
 */
async function startTap(gate) {
  const tap = { opened: 0, open: new Set(), polls: 0, url: '' };
  const server = createServer((client) => {
    tap.opened += 1;
    tap.open.add(client);
    const upstream = connect(engine.port, '127.0.0.1');
    const count = pollCounter();
    client.on('data', (d) => { tap.polls += count(d); });
    client.on('close', () => { tap.open.delete(client); upstream.destroy(); });
    upstream.on('close', () => client.destroy());
    client.on('error', () => {});
    upstream.on('error', () => {});
    if (gate) gate.wire(client, upstream);
    else client.pipe(upstream).pipe(client);
  });
  await new Promise((resolve, reject) => { server.once('error', reject).listen(0, '127.0.0.1', resolve); });
  tap.url = `http://127.0.0.1:${server.address().port}`;
  tap.close = () => { for (const c of tap.open) c.destroy(); server.close(); };
  taps.push(tap);
  return tap;
}

/** Start an instance whose one job has type `jobType`; resolves when the instance has completed. */
const work = (jobType) => {
  const done = control.createProcessInstance({ processDefinitionId: 'pool', variables: { jobType }, awaitCompletion: true, requestTimeout: 60_000 });
  done.catch(() => {}); // reported where it is awaited
  return done;
};
const request = (type) => ({ type, maxJobsToActivate: 1, requestTimeoutMs: POLL_MS, lockMs: LOCK_MS });

before(async () => {
  if (skip) return;
  dir = realpathSync(mkdtempSync(join(tmpdir(), 'nano-pool-')));
  for (const d of ['home', 'tmp']) mkdirSync(join(dir, d));
  env = { PATH: process.env.PATH, HOME: join(dir, 'home'), TMPDIR: join(dir, 'tmp') };
  engine = await startEngine({ dir: join(dir, 'engine'), env, children });
  const { createClientFromConfig } = await import(HOST_SDK);
  sdk = (baseUrl) => createClientFromConfig({ baseUrl }, { env: {} });
  control = sdk(engine.url);
  await control.createDeployment({ resources: [new File([BPMN], 'pool.bpmn')] });
});
after(async () => {
  for (const t of taps) t.close();
  await stop(children);
  if (dir) rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
});

/** `rounds` supervisor-style races of `types`: one job arrives, its poll wins, the losers are interrupted. */
async function race(types, rounds, reuseActivations) {
  const tap = await startTap();
  const client = createRawEngineClient({ baseUrl: tap.url, camunda: sdk(tap.url), reuseActivations });
  const keys = new Set();
  try {
    for (let i = 0; i < rounds; i++) {
      const before = tap.polls;
      const polls = types.map((type) => {
        const ac = new AbortController();
        return { type, ac, jobs: client.activate(request(type), ac.signal) };
      });
      for (const p of polls) p.jobs.catch(() => {});
      // Pooled: only the last winner needs a new request.
      await until('the polls to reach the gateway', () => tap.polls - before >= (reuseActivations && i > 0 ? 1 : types.length));
      const wanted = types[i % types.length];
      const done = work(wanted);
      const winner = await within(20_000, `round ${i}: a job of ${wanted}`, Promise.any(polls.map((p) => p.jobs.then((jobs) => ({ type: p.type, jobs })))));
      for (const p of polls) if (p.type !== winner.type) p.ac.abort();
      assert.equal(winner.type, wanted);
      assert.equal(winner.jobs.length, 1);
      assert.ok(!keys.has(winner.jobs[0].jobKey), 'every round activates a new job');
      keys.add(winner.jobs[0].jobKey);
      await bindJobSettle(client, winner.jobs[0]).complete({});
      await within(20_000, `round ${i}: the instance to complete`, done);
    }
    return { opened: tap.opened, polls: tap.polls };
  } finally {
    client.close();
    tap.close();
  }
}

test('reuse: interrupted long-polls keep their SDK connections and are adopted by the next round', { skip, timeout: 110_000 }, async (t) => {
  const K = 12;
  const ROUNDS = 15;
  const types = (p) => Array.from({ length: K }, (_, i) => `${p}-${i}`);
  const cancelled = await race(types('churn'), ROUNDS, false);
  const pooled = await race(types('reuse'), ROUNDS, true);
  t.diagnostic(`K=${K} rounds=${ROUNDS}: cancelled losers ${cancelled.opened} connections, pooled ${pooled.opened}`);
  // Cancelling the losers through the SDK does close their connections: what the pool is for.
  assert.ok(cancelled.opened > 5 * K, `cancelled losers should churn connections, got ${cancelled.opened}`);
  // K long-polls plus the calls that settle a job meanwhile.
  assert.ok(pooled.opened <= K + 3, `pooled polls must reuse connections, got ${pooled.opened}`);
  assert.equal(pooled.polls, K + ROUNDS - 1, 'one new request per round: the winner\'s');
});

test('cancellation: an interrupted pooled poll stays on the wire and the next poll gets its job', { skip, timeout: 60_000 }, async () => {
  const tap = await startTap();
  const client = createRawEngineClient({ baseUrl: tap.url, camunda: sdk(tap.url) });
  try {
    const ac = new AbortController();
    const first = client.activate(request('adopt'), ac.signal);
    await until('the poll to reach the gateway', () => tap.polls === 1);
    ac.abort();
    await assert.rejects(first, { name: 'AbortError' });
    const second = client.activate(request('adopt'));
    const done = work('adopt');
    const [job] = await within(20_000, 'the adopted poll to answer', second);
    assert.equal(job.type, 'adopt');
    assert.deepEqual([tap.polls, tap.opened], [1, 1], 'the same request on the same connection');
    await bindJobSettle(client, job).complete({});
    await within(20_000, 'the instance to complete', done);
  } finally {
    client.close();
  }
});

test('cancellation: the SDK ends an unpooled long-poll, and the gateway leases it no job', { skip, timeout: 60_000 }, async () => {
  const tap = await startTap();
  const client = createRawEngineClient({ baseUrl: tap.url, camunda: sdk(tap.url), reuseActivations: false });
  const ac = new AbortController();
  const cancelled = client.activate(request('cancel'), ac.signal);
  await until('the poll to reach the gateway', () => tap.polls === 1);
  ac.abort();
  await assert.rejects(cancelled, /cancelled/i);
  await until('the connection to close', () => tap.open.size === 0);
  const done = work('cancel');
  const [job] = await within(20_000, 'the job to reach a live poll', client.activate(request('cancel')));
  await bindJobSettle(client, job).complete({});
  await within(20_000, 'the instance to complete', done);
});

// The runtime `nano work` composes (createSupervisorDeps + makeSupervisor), in its own process: it serves one job, so
// that the other types' polls are detached, then stops the way a worker does. Nothing calls process.exit.
const WORKER = `
const [root, sdkModule, baseUrl, types, transport] = [process.argv[1], process.argv[2], process.argv[3], process.argv[4].split(','), process.argv[5]];
const { createClientFromConfig } = await import(sdkModule);
const { createSupervisorDeps } = await import(new URL('work/supervisor-deps.mjs', root));
const { bindJobSettle } = await import(new URL('work/job-settle.mjs', root));
const camunda = createClientFromConfig({ baseUrl }, { env: {} });
const activateJobs = camunda.activateJobs.bind(camunda);
camunda.activateJobs = (input, ...rest) => { console.log('lock=' + input.timeout); return activateJobs(input, ...rest); };
let served;
const first = new Promise((r) => { served = r; });
const s = await createSupervisorDeps({
  camunda, restConfig: { baseUrl }, worker: 'shutdown-e2e', transport,
  workers: [{ id: 'w', types, capacity: 1 }], xmlCacheRoot: null, env: {},
  config: { activation: { requestTimeoutMs: ${POLL_MS}, initialLockMs: ${LOCK_MS} } },
  runner: { run: async (job) => { await bindJobSettle(s.settle, job).complete({}); served(); } },
});
const fiber = s.Effect.runFork((await s.Effect.runPromise(s.makeSupervisor(s.deps))).run);
await first;
process.once('SIGTERM', async () => {
  await s.Effect.runPromise(s.Fiber.interrupt(fiber));
  s.closeActivations();
  console.log('stopped');
});
`;

test('shutdown: a stopping worker ends its detached long-polls, exits, and strands no later job', { skip, timeout: 90_000 }, async (t) => {
  const tap = await startTap();
  const types = Array.from({ length: 5 }, (_, i) => `shutdown-${i}`);
  const worker = run(process.execPath, ['--input-type=module', '-e', WORKER, new URL('./', import.meta.url).href, HOST_SDK, tap.url, types.join(','), 'rest'], { cwd: dir, env: { ...env, C8CTL_NANO_HOME: join(dir, 'state') } });
  children.push(worker);
  t.after(() => stop([worker]));
  const early = worker.exited.then((code) => assert.fail(`the worker exited (${code})\n${worker.log.slice(-4000)}`));
  early.catch(() => {});
  await Promise.race([early, until('the first round of polls', () => tap.polls === types.length, 30_000)]);
  await Promise.race([early, within(20_000, 'the worker to serve a job', work(types[0]))]);
  await until('the winner to be polled again', () => tap.polls === types.length + 1);
  assert.equal(tap.opened <= types.length + 2, true, `the worker reuses its connections, got ${tap.opened}`);

  worker.kill('SIGTERM');
  // Far less than POLL_MS, which the polls would run.
  const code = await within(15_000, `the worker to exit\n${worker.log.slice(-2000)}`, worker.exited);
  assert.equal(code, 0, worker.log);
  assert.match(worker.log, /stopped/);
  // A shorter lock could expire while the other worker waits below, and hide a job leased to an abandoned poll.
  assert.deepEqual([...new Set(worker.log.match(/lock=\S+/g))], [`lock=${LOCK_MS}`]);
  await until('its connections to close', () => tap.open.size === 0);

  const other = createRawEngineClient({ baseUrl: engine.url, camunda: control });
  try {
    for (const type of types) {
      const done = work(type);
      const [job] = await within(20_000, `${type} to reach another worker`, other.activate(request(type)));
      await bindJobSettle(other, job).complete({});
      await within(20_000, `the ${type} instance to complete`, done);
    }
  } finally {
    other.close();
  }
});

test('lease recovery: a batch interrupted in the tick it was delivered is handed back and leased again', { skip, timeout: 60_000 }, async () => {
  const tap = await startTap();
  const client = createRawEngineClient({ baseUrl: tap.url, camunda: sdk(tap.url) });
  const late = [];
  client.onLateJobs((jobs, lockMs) => late.push({ jobs, lockMs }));
  try {
    const ac = new AbortController();
    const poll = client.activate(request('same-tick'), ac.signal);
    const lost = poll.then((jobs) => { ac.abort(); return jobs; }); // the race picked another type
    const done = work('same-tick');
    const [job] = await within(20_000, 'the job', lost);
    assert.deepEqual(late, [{ jobs: [job], lockMs: LOCK_MS }]);
    await bindJobSettle(client, job).fail({ retries: job.retries, errorMessage: 'not started' });
    const [again] = await within(20_000, 'the job to be offered again', client.activate(request('same-tick')));
    assert.deepEqual([again.jobKey, again.retries], [job.jobKey, RETRIES]);
    await assert.rejects(bindJobSettle(client, job).complete({}), 'the lost lease no longer settles the job');
    await bindJobSettle(client, again).complete({});
    await within(20_000, 'the instance to complete', done);
  } finally {
    client.close();
  }
});

/**
 * The real supervisor on the host SDK, serving `types` with one slot. While `gate.held` is an array, answers that carry
 * jobs wait there, so the test decides when two REAL answers complete. `path(jobKey)` tells how the pool delivered a job.
 */
async function gatedSupervisor(types) {
  const rt = await import('./supervisor.dist.js');
  const { Effect, Fiber } = rt;
  const tap = await startTap();
  const camunda = sdk(tap.url);
  const gate = { held: null };
  const activateJobs = camunda.activateJobs.bind(camunda);
  camunda.activateJobs = (input, ...rest) => {
    const p = activateJobs(input, ...rest);
    const gated = p.then((r) => (gate.held && r.jobs.length > 0 ? new Promise((resolve) => { gate.held.push(() => resolve(r)); }) : r));
    return Object.assign(gated, { cancel: () => p.cancel() });
  };
  const handedBack = [];
  const failJob = camunda.failJob.bind(camunda);
  camunda.failJob = (input, ...rest) => { const p = failJob(input, ...rest); p.then(() => handedBack.push(input), () => {}); return p; };

  const client = createRawEngineClient({ baseUrl: tap.url, camunda });
  const ran = [];
  const delivered = new Map(); // resolved to the supervisor's poll -> whether the round was over by then (its job ran)
  const late = new Set(); // given to the supervisor's late-jobs handler
  const { activate, onLateJobs } = client;
  client.activate = (req, signal) => {
    const p = activate(req, signal);
    p.then((jobs) => jobs.forEach((j) => { if (!delivered.has(j.jobKey)) delivered.set(j.jobKey, ran.length > 0); }), () => {});
    return p;
  };
  client.onLateJobs = (handler) => onLateJobs((jobs, lockMs) => { jobs.forEach((j) => late.add(j.jobKey)); handler(jobs, lockMs); });

  const slot = { finish: () => {} };
  let fiber = null;
  return {
    client, gate, handedBack, ran, slot,
    // A poll outlives its round (issue #822), so an answer after the round reaches the open poll, not the pool's late handler.
    path: (key) => {
      if (late.has(key)) return delivered.has(key) ? 'sameTick' : 'detached';
      return delivered.get(key) ? 'detached' : 'collected';
    },
    async start() {
      const registry = await Effect.runPromise(rt.makeRegistry());
      await Effect.runPromise(registry.add('w', types, 1));
      const supervisor = await Effect.runPromise(rt.makeSupervisor({
        engine: rt.makeEngineClient(client),
        runner: rt.makeJobRunner({ run: async (job) => {
          ran.push(job);
          await new Promise((r) => { slot.finish = r; });
          await bindJobSettle(client, job).complete({});
        } }),
        registry,
        reconcileReader: rt.makeReconcileReader({ searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => '' }),
        scan: () => [],
        config: { idleSpacingMs: 10, activation: { requestTimeoutMs: POLL_MS, initialLockMs: LOCK_MS }, priority: { order: [], agingMs: 0, gatherWindowMs: 0 } },
      }));
      fiber = Effect.runFork(supervisor.run);
    },
    stop: () => (fiber ? Effect.runPromise(Fiber.interrupt(fiber)) : undefined),
  };
}
const microtasks = async (n) => { for (let i = 0; i < n; i++) await null; };

test('lease recovery: of two completions around the end of a round, one runs and the other is handed back', { skip, timeout: 60_000 }, async (t) => {
  const types = ['race-a', 'race-b'];
  const s = await gatedSupervisor(types);
  // The gap between the two answers moves the second one from inside the round to after its poll was detached.
  const gaps = [...[0, 1, 2, 4, 8].map((n) => () => microtasks(n)), () => new Promise((r) => { setImmediate(r); }), () => sleep(5), () => until('the round to end', () => s.ran.length === 1)];
  const paths = { collected: 0, sameTick: 0, detached: 0 };
  await s.start();
  try {
    for (const [i, gap] of gaps.entries()) {
      s.ran.length = s.handedBack.length = 0;
      s.gate.held = [];
      const done = types.map(work);
      await until(`gap ${i}: both answers`, () => s.gate.held.length === 2, 20_000);
      const [first, second] = s.gate.held;
      s.gate.held = null;
      first();
      await gap();
      second();
      await until(`gap ${i}: one job to run and the other to be handed back`, () => s.ran.length === 1 && s.handedBack.length === 1);
      const lost = s.handedBack[0];
      assert.notEqual(lost.jobKey, s.ran[0].jobKey);
      paths[s.path(lost.jobKey)] += 1;
      s.slot.finish();
      await until(`gap ${i}: the handed-back job to run`, () => s.ran.length === 2);
      assert.deepEqual([s.ran[1].jobKey, s.ran[1].retries], [lost.jobKey, RETRIES], 'the same job, no retry used');
      s.slot.finish();
      await within(20_000, `gap ${i}: both instances to complete`, Promise.all(done));
      assert.deepEqual([s.ran.length, s.handedBack.length], [2, 1], 'each job ran once');
    }
  } finally {
    await s.stop();
    s.client.close();
  }
  t.diagnostic(`second answer: ${JSON.stringify(paths)}`);
  assert.ok(paths.collected > 0 && paths.detached > 0, `both sides of the round's end were reached: ${JSON.stringify(paths)}`);
});

test('lease recovery: a race interrupted in the tick two answers complete hands both jobs back', { skip, timeout: 60_000 }, async (t) => {
  const types = ['tick-a', 'tick-b'];
  const s = await gatedSupervisor(types);
  const paths = { collected: 0, sameTick: 0, detached: 0 };
  try {
    // The stop lands `n` microtasks after the answers: before the pool delivers them, between the pool and the
    // Effect race (only the pool can still save the job), and after the race recorded them.
    for (let n = 0; n < 24; n++) {
      s.ran.length = s.handedBack.length = 0;
      s.gate.held = [];
      await s.start();
      const done = types.map(work);
      await until(`stop ${n}: both answers`, () => s.gate.held.length === 2, 20_000);
      const release = s.gate.held;
      s.gate.held = null;
      for (const r of release) r();
      await microtasks(n);
      await within(20_000, `stop ${n}: the supervisor to stop`, s.stop());
      await until(`stop ${n}: both jobs to be handed back`, () => s.handedBack.length === 2);
      assert.equal(s.ran.length, 0);
      for (const { jobKey } of s.handedBack) paths[s.path(jobKey)] += 1;
      for (const type of types) {
        const [job] = await within(20_000, `stop ${n}: ${type} to be leased again`, s.client.activate(request(type)));
        assert.ok(s.handedBack.some((h) => h.jobKey === job.jobKey), 'the same job');
        assert.equal(job.retries, RETRIES, 'no retry used');
        await bindJobSettle(s.client, job).complete({});
      }
      await within(20_000, `stop ${n}: both instances to complete`, Promise.all(done));
    }
  } finally {
    await s.stop();
    s.client.close();
  }
  t.diagnostic(`jobs: ${JSON.stringify(paths)}`);
  assert.ok(paths.collected > 0 && paths.sameTick > 0 && paths.detached > 0, `every side of the interruption was reached: ${JSON.stringify(paths)}`);
});

// Issue #846: the same promises over Falcon (the WebSocket the worker uses by default).

/** A Falcon engine client; `handedBack` are its settled hand-backs, `asking` the types it is waiting for now. */
async function falconClient(baseUrl = engine.url) {
  const camunda = sdk(baseUrl);
  const { client, transport } = await selectEngineTransport({ mode: 'falcon', camunda, rest: createRawEngineClient({ baseUrl, camunda }), worker: 'falcon-e2e' });
  assert.equal(transport, 'falcon');
  const handedBack = [];
  const asking = new Set();
  const { activate, fail } = client;
  client.activate = (req, signal) => { asking.add(req.type); return activate(req, signal).finally(() => asking.delete(req.type)); };
  client.fail = async (jobKey, opts, signal) => { await fail(jobKey, opts, signal); handedBack.push({ jobKey, retries: opts.retries }); };
  return { client, handedBack, asking };
}

/** The real supervisor over Falcon with one slot; the first job, of type `types[0]`, occupies it until `finish()`. */
async function busyFalconSupervisor(types) {
  const { Effect, Fiber, ...rt } = await import('./supervisor.dist.js');
  const f = await falconClient();
  const ran = [];
  const slot = { finish: () => {} };
  const registry = await Effect.runPromise(rt.makeRegistry());
  await Effect.runPromise(registry.add('w', types, 1));
  const supervisor = await Effect.runPromise(rt.makeSupervisor({
    engine: rt.makeEngineClient(f.client),
    runner: rt.makeJobRunner({ run: async (job) => {
      ran.push(job);
      await new Promise((r) => { slot.finish = r; });
      await bindJobSettle(f.client, job).complete({});
    } }),
    registry,
    reconcileReader: rt.makeReconcileReader({ searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => '' }),
    scan: () => [],
    config: { idleSpacingMs: 10, activation: { requestTimeoutMs: POLL_MS, initialLockMs: LOCK_MS } },
  }));
  const fiber = Effect.runFork(supervisor.run);
  let stopping;
  const stopIt = () => (stopping ??= Effect.runPromise(Fiber.interrupt(fiber)).finally(() => f.client.close()));
  try {
    await until('both types to be polled', () => types.every((type) => f.asking.has(type)));
    const first = work(types[0]);
    await until('the slot to be taken', () => ran.length === 1);
    await sleep(100); // past the gather window: the round is over
    assert.deepEqual([...f.asking], [types[1]], 'the other type is still being asked');
    return { ...f, ran, first, finish: () => slot.finish(), drain: async () => { await Effect.runPromise(registry.quiesce()); f.client.revokeAll(); }, stop: stopIt };
  } catch (e) {
    await stopIt();
    throw e;
  }
}

/** A job of `type` started now is leased, unused, by another worker, long before a lost lease could end. */
async function reachesAnotherWorker(type) {
  const other = createRawEngineClient({ baseUrl: engine.url, camunda: control });
  try {
    const done = work(type);
    const [job] = await within(20_000, `${type} to reach another worker`, other.activate(request(type)));
    assert.equal(job.retries, RETRIES);
    await bindJobSettle(other, job).complete({});
    await within(20_000, `the ${type} instance to complete`, done);
  } finally {
    other.close();
  }
}

test('falcon: a job that arrives on an open poll while the slot is busy is handed back once, then runs', { skip, timeout: 60_000 }, async () => {
  const s = await busyFalconSupervisor(['falcon-busy', 'falcon-open']);
  try {
    const second = work('falcon-open');
    await until('the job to be handed back', () => s.handedBack.length > 0);
    await sleep(500); // a second hand-back would come at once
    assert.deepEqual([s.ran.length, s.handedBack.length, s.handedBack[0].retries], [1, 1, RETRIES]);
    s.finish();
    await until('the handed-back job to run', () => s.ran.length === 2);
    assert.deepEqual([s.ran[1].jobKey, s.ran[1].type, s.ran[1].retries], [s.handedBack[0].jobKey, 'falcon-open', RETRIES], 'the same job, no retry used');
    s.finish();
    await within(20_000, 'both instances to complete', Promise.all([s.first, second]));
    assert.equal(s.handedBack.length, 1);
  } finally {
    await s.stop();
  }
});

test('falcon: after a drain with an open poll, a new job of its type reaches another worker', { skip, timeout: 60_000 }, async () => {
  const s = await busyFalconSupervisor(['falcon-drain-busy', 'falcon-drain']);
  try {
    await s.drain();
    await until('the open poll to end', () => s.asking.size === 0);
    await reachesAnotherWorker('falcon-drain');
    s.finish(); // the running job is not affected
    await within(20_000, 'the running job to complete', s.first);
    await reachesAnotherWorker('falcon-drain-busy');
    assert.equal(s.ran.length, 1);
  } finally {
    await s.stop();
  }
});

test('falcon: a stopping worker exits, and new jobs of its types reach another worker', { skip, timeout: 90_000 }, async (t) => {
  const tap = await startTap();
  const types = ['falcon-stop-a', 'falcon-stop-b'];
  const worker = run(process.execPath, ['--input-type=module', '-e', WORKER, new URL('./', import.meta.url).href, HOST_SDK, tap.url, types.join(','), 'falcon'], { cwd: dir, env: { ...env, C8CTL_NANO_HOME: join(dir, 'state') } });
  children.push(worker);
  t.after(() => stop([worker]));
  const early = worker.exited.then((code) => assert.fail(`the worker exited (${code})\n${worker.log.slice(-4000)}`));
  early.catch(() => {});
  await Promise.race([early, within(30_000, 'the worker to serve a job', work(types[0]))]);
  await sleep(200); // it asks for both types again
  assert.equal(tap.polls, 0, 'no REST poll');
  worker.kill('SIGTERM');
  const code = await within(15_000, 'the worker to exit', worker.exited);
  assert.equal(code, 0, worker.log);
  assert.match(worker.log, /stopped/);
  await until('its connections to close', () => tap.open.size === 0);
  for (const type of types) await reachesAnotherWorker(type);
});

/** A Falcon client behind a gate; like the supervisor, it hands back every job that comes too late. */
async function gatedFalconClient() {
  const gate = falconGate();
  const tap = await startTap(gate);
  const f = await falconClient(tap.url);
  f.client.onLateJobs((jobs) => {
    for (const j of jobs) f.client.fail(j.jobKey, { retries: j.retries, errorMessage: 'not started', leaseToken: j.leaseToken }).catch(() => {});
  });
  return { ...f, gate };
}

for (const how of ['revoke', 'close']) {
  const ending = how === 'revoke' ? 'revokes its credit' : 'closes the stream';
  const end = (client, ac) => (how === 'revoke' ? ac.abort() : client.close());

  test(`falcon: a job the engine pushes while the worker ${ending} is handed back`, { skip, timeout: 100_000 }, async () => {
    const other = createRawEngineClient({ baseUrl: engine.url, camunda: control });
    let f = await gatedFalconClient();
    try {
      for (let round = 0; round < 5; round++) {
        const { client, gate } = f;
        f.handedBack.length = 0;
        const type = `falcon-${how}-${round}`;
        const ac = new AbortController();
        const pushed = gate.hold(type);
        const poll = client.activate(request(type), ac.signal);
        const done = work(type);
        // The job is on the wire: the engine has leased and sent it, the worker has not seen it.
        const { jobKey } = await within(20_000, `round ${round}: the engine to push the job`, pushed);
        end(client, ac);
        assert.deepEqual(await within(20_000, `round ${round}: the poll to end`, poll), [], 'the worker had no job yet');
        await until(`round ${round}: the gate to see the worker ${how}`, () => !gate.holding);
        await until(`round ${round}: the job to be handed back`, () => f.handedBack.length > 0);
        const [job] = await within(20_000, `round ${round}: the job to be offered again`, other.activate(request(type)));
        assert.deepEqual([job.jobKey, job.retries], [jobKey, RETRIES], 'the same job, no retry used');
        await bindJobSettle(other, job).complete({});
        await within(20_000, `round ${round}: the instance to complete`, done);
        assert.deepEqual(f.handedBack, [{ jobKey, retries: RETRIES }], 'handed back once');
        if (how === 'close') f = await gatedFalconClient();
      }
    } finally {
      f.client.close();
      other.close();
    }
  });

  test(`falcon: a job delivered before the worker ${ending} stays with its caller`, { skip, timeout: 60_000 }, async () => {
    const { client, handedBack } = await falconClient();
    const late = [];
    client.onLateJobs((jobs) => late.push(...jobs));
    try {
      const type = `falcon-delivered-${how}`;
      const ac = new AbortController();
      const poll = client.activate(request(type), ac.signal);
      const done = work(type);
      const [job] = await within(20_000, 'the job to be delivered', poll);
      await sleep(5); // past the tick of the delivery, in which an abort still hands the job back
      end(client, ac);
      assert.equal(job.retries, RETRIES);
      await bindJobSettle(client, job).complete({});
      await within(20_000, 'the instance to complete', done);
      assert.deepEqual([late, handedBack], [[], []]);
    } finally {
      client.close();
    }
  });
}
