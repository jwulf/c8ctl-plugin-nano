import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServingNothingChecker, servingNothingState, servingNothingWarning } from './serving-nothing.mjs';
import { addSupervisorInstances, instancesFromArgv, noWorkersRestoredNote, SUPERVISOR_MUTATION_TIMEOUT_MS } from '../supervisor/js/client.mjs';
import { supervisorJobCell } from '../supervisor/js/status.mjs';
import { WORKER_FORCE_STOP_BACKSTOP_MS } from '../lib/paths.mjs';

const quiet = { info() {}, warn() {}, error() {} };

test('servingNothingState: flags a worker polling no deployed type', () => {
  assert.deepEqual(servingNothingState(['senior'], ['senior:feature', 'senior:review']), { jobTypes: ['senior'], deployed: ['senior:feature', 'senior:review'] });
  assert.equal(servingNothingState(['senior:feature'], ['senior:feature']), null);
  assert.equal(servingNothingState(['x'], null), null, 'unknown deployed set never alarms');
  assert.match(servingNothingWarning(servingNothingState(['a'], ['b']), { profile: 'p' }), /SERVING NOTHING.*--auto/);
});

test('checker logs once per flip and reports state', async () => {
  let deployed = ['b'];
  const warns = [];
  let changes = 0;
  const c = createServingNothingChecker({ readDeployed: async () => deployed, getJobTypes: () => ['a'], onChange: () => changes++, logger: { ...quiet, warn: (m) => warns.push(m) }, intervalMs: 0 });
  await c.check(); await c.check();
  assert.equal(warns.length, 1); assert.equal(changes, 1); assert.ok(c.state());
  deployed = ['a'];
  await c.check();
  assert.equal(c.state(), null); assert.equal(changes, 2);
  c.stop();
});

test('status JOB cell shows serving-nothing instead of idle', () => {
  const w = { state: 'running', activity: { state: 'idle', jobs: [] }, servingNothing: { jobTypes: ['senior'], deployed: [] } };
  assert.match(supervisorJobCell(w), /^serving-nothing/);
  assert.equal(supervisorJobCell({ ...w, servingNothing: null }), 'idle');
});

test('--instances N issues N add requests', async () => {
  const calls = [];
  let n = 0;
  const request = async (req, opts) => { calls.push({ req, opts }); return { ok: true, worker: { id: `w${++n}`, pid: n } }; };
  const r = await addSupervisorInstances({ profile: 'p', count: 2, args: ['--auto'], logger: quiet, request });
  assert.equal(calls.length, 2);
  assert.deepEqual(r.ids, ['w1', 'w2']);
  assert.equal(calls[0].opts.responseTimeoutMs, SUPERVISOR_MUTATION_TIMEOUT_MS);
});

test('a failed add does not stop the remaining instances', async () => {
  let n = 0;
  const request = async () => { if (++n === 1) throw new Error('timed out'); return { ok: true, worker: { id: 'w' } }; };
  const r = await addSupervisorInstances({ profile: 'p', count: 3, logger: quiet, request });
  assert.equal(r.added, 2); assert.equal(r.failed, 1);
});

test('instancesFromArgv recovers a dropped flag', () => {
  assert.equal(instancesFromArgv(['node', 'c8', 'nano', 'supervisor', 'add', 'p', '--instances', '2']), '2');
  assert.equal(instancesFromArgv(['add', 'p', '--instances=3']), '3');
  assert.equal(instancesFromArgv(['add', 'p']), undefined);
});

test('mutation timeout covers the worker force-stop backstop', () => {
  assert.ok(SUPERVISOR_MUTATION_TIMEOUT_MS > WORKER_FORCE_STOP_BACKSTOP_MS);
});

test('start explains an empty fleet', () => {
  assert.ok(noWorkersRestoredNote({ reachable: true, workers: [] }));
  assert.equal(noWorkersRestoredNote({ reachable: true, workers: [{}] }), null);
  assert.equal(noWorkersRestoredNote({ reachable: false, workers: [] }), null);
});

test('instancesFromArgv returns the raw invalid value so validation rejects it', () => {
  assert.equal(instancesFromArgv(['add', 'p', '--instances', '0']), '0');
  assert.equal(instancesFromArgv(['add', 'p', '--instances=65']), '65');
  assert.equal(instancesFromArgv(['add', 'p', '--instances=abc']), 'abc');
});

test('supervisorStatusSignature changes when servingNothing flips', async () => {
  const { supervisorStatusSignature } = await import('../supervisor/js/status.mjs');
  const base = { id: 'w', state: 'running', activity: { state: 'idle', jobs: [] } };
  assert.notEqual(supervisorStatusSignature([base]), supervisorStatusSignature([{ ...base, servingNothing: { jobTypes: ['a'], deployed: ['b'] } }]));
});

test('scanAgentTaskLeaves includeOptOuts keeps autoSubscribe=false leaves', async () => {
  const { scanAgentTaskLeaves } = await import('./auto-job-types.mjs');
  const xml = '<bpmn:serviceTask id="T"><zeebe:property name="io.nanobpm.agentTask.autoSubscribe" value="false" /></bpmn:serviceTask>';
  const scan = () => [{ elementId: 'T', taskType: 't', process: 'p', external: true }];
  assert.deepEqual(scanAgentTaskLeaves(xml, scan), []);
  assert.deepEqual(scanAgentTaskLeaves(xml, scan, { includeOptOuts: true }), [{ taskType: 't', process: 'p' }]);
});

test('remove budget scales with the number of target workers', async () => {
  const { countRemoveTargets } = await import('../supervisor/js/client.mjs');
  const { mutationResponseTimeoutMs } = await import('../lib/supervisor-client.mjs');
  const ws = [{ id: 'a-1', profile: 'a' }, { id: 'a-2', profile: 'a' }, { id: 'b-1', profile: 'b' }];
  assert.equal(countRemoveTargets('all', ws), 3);
  assert.equal(countRemoveTargets('a', ws), 2);
  assert.equal(countRemoveTargets('b-1', ws), 1);
  assert.ok(mutationResponseTimeoutMs(2) >= 2 * WORKER_FORCE_STOP_BACKSTOP_MS);
  assert.equal(mutationResponseTimeoutMs(0), mutationResponseTimeoutMs(1));
});

test('checker republishes when unmatched subscription details change', async () => {
  let types = ['x'];
  let calls = 0;
  const c = createServingNothingChecker({ readDeployed: async () => ['d'], getJobTypes: () => types, onChange: () => { calls++; }, logger: quiet, intervalMs: 0 });
  await c.check();
  assert.equal(calls, 1);
  await c.check();
  assert.equal(calls, 1);
  types = ['y'];
  await c.check();
  assert.equal(calls, 2);
  assert.deepEqual(c.state().jobTypes, ['y']);
});

test('serving check reads the poll engine, token only same-origin', async () => {
  const { resolvePollEngineRestConfig } = await import('./engine-fetch.mjs');
  assert.deepEqual(resolvePollEngineRestConfig({ baseUrl: 'http://other.example.com', token: 't' }, 'http://localhost:8080'), { baseUrl: 'http://localhost:8080', token: '' });
  assert.deepEqual(resolvePollEngineRestConfig({ baseUrl: 'http://localhost:8080/v2', token: 't' }, 'http://localhost:8080'), { baseUrl: 'http://localhost:8080', token: 't' });
});

test('#810: every worker mutation op gets a default deadline above the force-stop backstop', async () => {
  const { defaultResponseTimeoutMs, SUPERVISOR_RESPONSE_TIMEOUT_MS } = await import('../lib/supervisor-client.mjs');
  for (const op of ['add', 'remove', 'restart']) assert.ok(defaultResponseTimeoutMs({ op }) > WORKER_FORCE_STOP_BACKSTOP_MS, op);
  assert.equal(defaultResponseTimeoutMs({ op: 'status' }), SUPERVISOR_RESPONSE_TIMEOUT_MS);
});
