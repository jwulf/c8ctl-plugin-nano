import { test } from 'node:test';
import assert from 'node:assert/strict';
import { formatRuntimeTag, withWorkerRuntime, workerRuntimeVariable } from './worker-runtime.mjs';

test('formatRuntimeTag includes plugin and agent CLI versions', () => {
  assert.equal(formatRuntimeTag({ plugin: '1.70.2', agentCli: '1.2.3', agentCliName: 'nano-coder' }), '[c8ctl-plugin-nano@1.70.2, nano-coder@1.2.3]');
  assert.equal(formatRuntimeTag({ plugin: '1.70.2' }), '[c8ctl-plugin-nano@1.70.2]');
  assert.equal(formatRuntimeTag({}), '[c8ctl-plugin-nano@unknown]');
});

function fakeSettler() {
  const calls = [];
  return { calls, complete: async (v) => { calls.push(['complete', v]); }, fail: async (o) => { calls.push(['fail', o]); } };
}

test('complete path carries workerRuntime', async () => {
  const s = fakeSettler();
  await withWorkerRuntime(s, () => ({ plugin: '1.70.2', agentCli: '9.9.9' })).complete({ a: 1 });
  assert.equal(s.calls[0][1].a, 1);
  assert.equal(s.calls[0][1].workerRuntime.plugin, '1.70.2');
  assert.equal(s.calls[0][1].workerRuntime.agentCli, '9.9.9');
  assert.ok('host' in s.calls[0][1].workerRuntime);
});

test('fail path tags errorMessage and variables (no AgentInstance needed)', async () => {
  const s = fakeSettler();
  let cli = null;
  const w = withWorkerRuntime(s, () => ({ plugin: '1.70.2', agentCli: cli, agentCliName: 'nano-coder' }));
  await w.fail({ errorMessage: 'boom', retries: 1 });
  assert.equal(s.calls[0][1].errorMessage, 'boom [c8ctl-plugin-nano@1.70.2]');
  assert.equal(s.calls[0][1].retries, 1);
  assert.equal(s.calls[0][1].variables.workerRuntime.plugin, '1.70.2');
  cli = '2.0.0';
  await w.fail({ errorMessage: 'x'.repeat(3000), variables: { k: 2 } });
  const m = s.calls[1][1].errorMessage;
  assert.ok(m.length <= 2000);
  assert.ok(m.endsWith('[c8ctl-plugin-nano@1.70.2, nano-coder@2.0.0]'));
  assert.equal(s.calls[1][1].variables.k, 2);
});

test('workerRuntimeVariable defaults', () => {
  assert.deepEqual(workerRuntimeVariable({ host: 'h' }), { plugin: null, agentCli: null, host: 'h' });
});
