#!/usr/bin/env node
// Issue #846: what the polls of issue #822 (`supervisor/src/open-polls.ts`) cost a fleet. Several one-slot supervisors
// share a disposable REAL engine (a new one per row, one row at a time); the preferred type always has work and the low
// one always has a job waiting. Counts, per slot and minute, the jobs leased and those handed back, and how long a low
// job waited for its run.
//   node scripts/bench-open-polls.mjs [--seconds 120] [--workers 1,4,8] [--run-ms 8000] [--aging-ms 10000]
//     [--answer-ms 0,1200] [--transports falcon,rest] [--low-jobs 2]
// `--answer-ms`: added to every activation, as from a slow engine; above 1000 a type counts as slow and is asked early.
// Needs a server binary (see test-support/broker-e2e.mjs).
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { createClientFromConfig } from '../node_modules/@camunda8/cli/dist/core/client.js';
import * as rt from '../supervisor.dist.js';
import { createRawEngineClient } from '../supervisor-engine.mjs';
import { skip, sleep, startEngine, stop } from '../test-support/broker-e2e.mjs';
import { selectEngineTransport } from '../work/falcon-engine.mjs';

const { values: o } = parseArgs({ options: {
  seconds: { type: 'string', default: '120' }, workers: { type: 'string', default: '1,4,8' }, 'run-ms': { type: 'string', default: '8000' },
  'aging-ms': { type: 'string', default: '10000' }, 'answer-ms': { type: 'string', default: '0,1200' },
  transports: { type: 'string', default: 'falcon,rest' }, 'low-jobs': { type: 'string', default: '2' },
} });
const list = (v) => v.split(',').map(Number);
const seconds = Number(o.seconds);
const { Effect, Fiber } = rt;

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="bench" isExecutable="true"><bpmn:startEvent id="s"/><bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t"/>
    <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="=jobType" retries="3"/></bpmn:extensionElements></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e"/><bpmn:endEvent id="e"/></bpmn:process>
</bpmn:definitions>`;

/** One fleet of `workers` supervisors, on two job types. */
async function fleet({ url, control, transport, workers, answerMs }) {
  const id = `${transport}-${workers}-${answerMs}`;
  const [high, low] = [`high-${id}`, `low-${id}`];
  const count = { leased: 0, handedBack: 0, ran: 0, lowRan: 0, retriesLost: 0 };
  const waits = [];
  // A batch interrupted in the tick it was delivered also comes to `onLateJobs`: one lease, counted once.
  const leases = new Set();
  const leased = (jobs) => { for (const j of jobs) leases.add(`${j.jobKey}/${j.leaseToken}`); count.leased = leases.size; };
  const start = (jobType) => control.createProcessInstance({ processDefinitionId: 'bench', variables: { jobType, since: Date.now() } });
  for (let i = 0; i < workers * 2; i++) await start(high);
  for (let i = 0; i < Number(o['low-jobs']); i++) await start(low);
  const stops = [];
  for (let i = 0; i < workers; i++) {
    const camunda = createClientFromConfig({ baseUrl: url }, { env: {} });
    const { client } = await selectEngineTransport({ mode: transport, camunda, rest: createRawEngineClient({ baseUrl: url, camunda }), worker: `w${i}` });
    const engine = {
      ...client,
      activate: async (req, signal) => {
        if (answerMs > 0) await sleep(answerMs);
        if (signal?.aborted) return [];
        const jobs = await client.activate(req, signal);
        leased(jobs);
        return jobs;
      },
      onLateJobs: (h) => client.onLateJobs((jobs, left) => { leased(jobs); h(jobs, left); }),
      fail: async (...a) => { await client.fail(...a); count.handedBack += 1; },
    };
    const registry = await Effect.runPromise(rt.makeRegistry());
    await Effect.runPromise(registry.add('w', [high, low], 1));
    const supervisor = await Effect.runPromise(rt.makeSupervisor({
      engine: rt.makeEngineClient(engine),
      registry,
      runner: rt.makeJobRunner({ run: async (job) => {
        count.ran += 1;
        if (job.retries !== 3) count.retriesLost += 1;
        if (job.type === low) { count.lowRan += 1; waits.push(Date.now() - job.variables.since); }
        await sleep(Number(o['run-ms']) * (0.5 + Math.random()));
        await client.complete(job.jobKey, {}, job.leaseToken);
        await start(job.type).catch(() => {}); // keep the backlog level
      } }),
      reconcileReader: rt.makeReconcileReader({ searchProcessDefinitionKeys: async () => [], getProcessDefinitionXml: async () => '' }),
      scan: () => [],
      config: { priority: { order: [[high], [low]], agingMs: Number(o['aging-ms']), gatherWindowMs: 50 } },
    }));
    const fiber = Effect.runFork(supervisor.run);
    stops.push(async () => { await Effect.runPromise(Fiber.interrupt(fiber)); client.close(); });
  }
  await sleep(seconds * 1000);
  const c = { ...count };
  await Promise.all(stops.map((s) => s()));
  const perSlotMinute = (n) => Number((n / workers / (seconds / 60)).toFixed(2));
  waits.sort((a, b) => a - b);
  return {
    transport, answerMs, workers, 'leased/slot/min': perSlotMinute(c.leased), 'handed back/slot/min': perSlotMinute(c.handedBack),
    'handed back/min (fleet)': Number((c.handedBack / (seconds / 60)).toFixed(1)), ran: c.ran, 'low ran': c.lowRan,
    'low wait p50 s': Math.round((waits[waits.length >> 1] ?? NaN) / 1000), 'low wait max s': Math.round((waits.at(-1) ?? NaN) / 1000), 'retries lost': c.retriesLost,
  };
}

if (skip) { console.error(`cannot run: ${skip}`); process.exit(1); }
const setups = o.transports.split(',').flatMap((transport) => list(o['answer-ms']).flatMap((answerMs) => list(o.workers).map((workers) => ({ transport, answerMs, workers }))));
const rows = [];
// One after the other, each on a new engine: a fleet must not be measured under the load or the leftovers of another.
for (const setup of setups) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-bench-'));
  const children = [];
  try {
    mkdirSync(join(dir, 'home'));
    const { url } = await startEngine({ dir: join(dir, 'engine'), env: { PATH: process.env.PATH, HOME: join(dir, 'home') }, children });
    const control = createClientFromConfig({ baseUrl: url }, { env: {} });
    await control.createDeployment({ resources: [new File([BPMN], 'bench.bpmn')] });
    rows.push(await fleet({ url, control, ...setup }));
    console.error(`${rows.length} of ${setups.length} done`);
  } finally {
    await stop(children);
    rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
  }
}
console.table(rows);
process.exit(0);
