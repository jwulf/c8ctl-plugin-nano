// Issue #635: the issue #548 race (K job types, S shared slots) against a LIVE Nano engine
// over a real Falcon job stream. `falcon-engine.test.mjs` covers the same race on a fake
// stream; this one starts a real nanobpmn server, deploys K service-task processes, and checks
// that the supervisor race (`activateWinner` over `createFalconEngineClient`) never holds more
// than S jobs while every job is delivered exactly once and the instances complete.
//
// It needs two things the plugin does not depend on, so it SKIPS (with the reason) without them:
//   - a nanobpmn server binary: NANOBPMN_BINARY, or whatever `resolveBinary` finds
//     (configured bin, platform package, repo build);
//   - an @camunda8/orchestration-cluster-api SDK with `openJobStream`: NANO_TEST_SDK (a path to
//     the package directory or its entry file), else a resolvable package, else the one bundled
//     with a globally installed c8ctl (`npm root -g`/@camunda8/cli).
// NANO_LIVE_TEST=off skips it explicitly.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createFalconEngineClient } from './work/falcon-engine.mjs';
import { resolveBinary } from './lib/config.mjs';

const SDK_PKG = '@camunda8/orchestration-cluster-api';

function findBinary() {
  try { return resolveBinary({}).path; } catch (err) { return { skip: `no nanobpmn binary (${String(err?.message ?? err).split('\n')[0]})` }; }
}

async function importSdk() {
  const candidates = [];
  if (process.env.NANO_TEST_SDK) {
    const p = process.env.NANO_TEST_SDK;
    candidates.push(existsSync(p) && statSync(p).isDirectory() ? join(p, 'dist', 'index.js') : p);
  }
  candidates.push(SDK_PKG);
  try {
    const root = execFileSync('npm', ['root', '-g'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 15000 }).trim();
    candidates.push(join(root, '@camunda8', 'cli', 'node_modules', '@camunda8', 'orchestration-cluster-api', 'dist', 'index.js'));
  } catch { /* no npm */ }
  for (const c of candidates) {
    try {
      const mod = await import(c.startsWith('@') ? c : pathToFileURL(c).href);
      if (typeof mod.createCamundaClient !== 'function') continue;
      // An SDK that predates Falcon has no openJobStream: keep looking for a usable candidate.
      const probe = mod.createCamundaClient({ config: { CAMUNDA_REST_ADDRESS: 'http://127.0.0.1:9', CAMUNDA_AUTH_STRATEGY: 'NONE' } });
      if (typeof probe?.openJobStream === 'function') return mod;
    } catch { /* try the next */ }
  }
  return null;
}

const freePort = () => new Promise((resolve, reject) => {
  const s = createServer();
  s.once('error', reject);
  s.listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); });
});

const bpmn = (id, type) => `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d-${id}" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="${id}" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
    <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="${type}" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>
`;

async function startEngine(binary) {
  const port = await freePort();
  const dir = mkdtempSync(join(tmpdir(), 'nano-falcon-live-'));
  const url = `http://127.0.0.1:${port}`;
  let log = '';
  const env = { ...process.env, PORT: String(port), NANOBPMN_NODE_ID: '0', NANOBPMN_NODES: url, NANOBPMN_PARTITIONS: '1', NANOBPMN_RF: '1', NANOBPMN_DATA_DIR: join(dir, 'data'), NANOBPMN_WORKSPACE_DIR: join(dir, 'ws'), NANOBPMN_CONSOLE: 'off' };
  delete env.NANOBPMN_INTERNAL_ADDR;
  delete env.NANOBPMN_CLUSTER_TLS;
  const child = spawn(binary, [], { env, cwd: dir, stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout.on('data', (d) => { log += d; });
  child.stderr.on('data', (d) => { log += d; });
  const stop = () => { try { child.kill('SIGKILL'); } catch { /* gone */ } try { rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ } };
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) { stop(); throw new Error(`nanobpmn exited (${child.exitCode}): ${log.slice(-2000)}`); }
    // Bound each probe by the remaining startup budget: a server that accepts the connection but
    // never answers must not hold the loop past the deadline (cleanup would then never register).
    const budget = Math.max(1, deadline - Date.now());
    try { if ((await fetch(`${url}/v2/topology`, { signal: AbortSignal.timeout(Math.min(budget, 5000)) })).ok) return { url, stop, dir }; } catch { /* not yet */ }
    await new Promise((r) => setTimeout(r, 200));
  }
  stop();
  throw new Error(`nanobpmn not ready in 30s: ${log.slice(-2000)}`);
}

test('live Nano: K types, S slots — the race never holds more than S, every job delivered once (issue #635)', { timeout: 120000 }, async (t) => {
  if (/^(off|0|false)$/i.test(process.env.NANO_LIVE_TEST ?? '')) return t.skip('NANO_LIVE_TEST=off');
  const binary = findBinary();
  if (typeof binary !== 'string') return t.skip(binary.skip);
  const sdk = await importSdk();
  if (!sdk) return t.skip(`no ${SDK_PKG} with openJobStream found (set NANO_TEST_SDK)`);

  const engine = await startEngine(binary);
  t.after(() => engine.stop());
  const camunda = sdk.createCamundaClient({ config: { CAMUNDA_REST_ADDRESS: engine.url, CAMUNDA_AUTH_STRATEGY: 'NONE' } });
  if (typeof camunda.openJobStream !== 'function') return t.skip('the SDK has no openJobStream');

  const K = 4, S = 2, perType = 3;
  const types = Array.from({ length: K }, (_, i) => `falcon-live-t${i}`);
  const files = types.map((type, i) => { const f = join(engine.dir, `p${i}.bpmn`); writeFileSync(f, bpmn(`falconLive${i}`, type)); return f; });
  await camunda.deployResourcesFromFiles(files);
  const instances = [];
  for (let i = 0; i < K; i++) {
    for (let n = 0; n < perType; n++) instances.push(String((await camunda.createProcessInstance({ processDefinitionId: `falconLive${i}` })).processInstanceKey));
  }

  const stream = await camunda.openJobStream({ connectTimeoutMs: 10000 });
  t.after(() => { try { stream.close(); } catch { /* ignore */ } });
  assert.equal(stream.transport, 'falcon', `engine offers no Falcon stream: ${stream.unavailableReason ?? ''}`);
  // Leased activation (the "falconLease" capability) is what `auto` requires in production; an
  // engine without it still pushes jobs, so the K×S race is exercised either way.
  const withLease = stream.leaseSupported === true;
  if (!withLease) t.diagnostic('engine does not advertise falconLease: racing without leases');

  // Count every job the server pushes (before the client buffers it), per subscription, and the
  // jobs pushed but not yet settled (held by the race OR buffered by a losing subscription).
  let pushed = 0;
  const outstanding = new Set();
  let maxOutstanding = 0;
  const counted = {
    get transport() { return stream.transport; },
    get leaseSupported() { return stream.leaseSupported; },
    get isOpen() { return stream.isOpen; },
    subscribe: (o) => stream.subscribe({ ...o, onJob: (j) => { pushed++; outstanding.add(String(j.jobKey)); maxOutstanding = Math.max(maxOutstanding, outstanding.size); return o.onJob(j); } }),
    close: () => stream.close(),
  };
  const rest = {
    activate: async () => [],
    extendLock: async () => {},
    complete: async (jobKey, variables) => camunda.completeJob({ jobKey, variables: variables ?? {} }),
    fail: async (jobKey, o) => camunda.failJob({ jobKey, retries: o?.retries ?? 0, errorMessage: o?.errorMessage, ...(o?.leaseToken ? { jobLeaseToken: o.leaseToken } : {}) }),
  };
  const client = createFalconEngineClient({ stream: counted, rest, worker: 'falcon-live', withLease });
  t.after(() => client.close());
  // As the supervisor does: a job without a slot goes back to the engine, which offers it again.
  let handedBack = 0;
  const handBack = (jobs) => Promise.all(jobs.map(async (j) => {
    handedBack++;
    await client.fail(j.jobKey, { retries: j.retries, leaseToken: j.leaseToken });
    outstanding.delete(String(j.jobKey));
  }));
  const lateHandBacks = [];
  client.onLateJobs((jobs) => { lateHandBacks.push(handBack(jobs)); });

  const rt = await import('./supervisor.dist.js');
  const raced = rt.makeEngineClient(client);
  const cfg = { ...rt.defaultActivationConfig, requestTimeoutMs: 500, minEmptyPollIntervalMs: 0, initialLockMs: 3000 };
  const total = K * perType;
  const seen = new Set();
  const held = [];
  let maxHeld = 0;
  let partialActivations = 0;
  for (let round = 0; round < total * 12 && seen.size < total; round++) {
    const free = S - held.length;
    if (free > 0) {
      if (free < S) partialActivations++;
      // The test's signal interrupts the race (and its retry timers) when the test times out.
      const got = await rt.Effect.runPromise(rt.activateWinner(raced, types.map((type) => ({ type, freeSlots: free })), cfg), { signal: t.signal });
      // Types answering together can exceed the free slots: the surplus goes back.
      const batch = got.slice(0, free);
      await handBack(got.slice(free));
      for (const j of batch) {
        assert.ok(types.includes(j.type), `unexpected type ${j.type}`);
        assert.ok(!seen.has(j.jobKey), `job ${j.jobKey} delivered twice`);
        seen.add(j.jobKey);
        held.push(j);
      }
    }
    maxHeld = Math.max(maxHeld, held.length);
    assert.ok(held.length <= S, `round ${round}: ${held.length} jobs held, S=${S}`);
    // Finish a job only when the pool is full, so a job is retained between rounds and the race
    // runs against a partially occupied pool (freeSlots < S), not only an empty one.
    const done = held.length >= S ? held.shift() : undefined;
    if (done) { await client.complete(done.jobKey, { ok: true }, done.leaseToken); outstanding.delete(String(done.jobKey)); }
  }
  for (const j of held.splice(0)) { await client.complete(j.jobKey, { ok: true }, j.leaseToken); outstanding.delete(String(j.jobKey)); }

  assert.equal(seen.size, total, 'every job delivered');
  assert.equal(maxHeld, S, `peak held ${maxHeld}: the pool never filled to S=${S}`);
  assert.ok(partialActivations > 0, 'no activation ran against a partially occupied pool');
  // Credits are granted only per request: the server can never have pushed more than were asked for.
  await Promise.all(lateHandBacks);
  assert.ok(pushed <= total + handedBack, `server pushed ${pushed} jobs for ${total} (+${handedBack} handed back)`);
  // Pushed-but-unsettled jobs: the race holds at most S, and a losing subscription can buffer at
  // most the credits it was granted (its free-slot batch, <= S) before its revoke lands, so the
  // design bound is S + K*S. Jobs without a slot are handed back, never dropped
  // (work/falcon-engine.mjs); a tighter bound would assert behaviour the design does not promise.
  t.diagnostic(`peak pushed-but-unsettled: ${maxOutstanding}`);
  assert.ok(maxOutstanding <= S + K * S, `peak outstanding ${maxOutstanding} exceeds S + K*S = ${S + K * S}`);
  assert.equal(outstanding.size, 0, `jobs pushed but never settled: ${[...outstanding].join(', ')}`);

  // Every instance completes on the engine.
  const deadline = Date.now() + 20000;
  let remaining = instances;
  while (remaining.length && Date.now() < deadline) {
    const left = [];
    for (const key of remaining) {
      const pi = await camunda.getProcessInstance({ processInstanceKey: key }, { consistency: { waitUpToMs: 0 } }).catch(() => null);
      if (pi?.state !== 'COMPLETED') left.push(key);
    }
    remaining = left;
    if (remaining.length) await new Promise((r) => setTimeout(r, 250));
  }
  assert.deepEqual(remaining, [], 'every process instance completed');
});
