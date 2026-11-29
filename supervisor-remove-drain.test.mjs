// Issue #216: single-worker removal drains by default; --force aborts.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildRemoveRequest, parseConsoleRemoveArgs, waitForWorkersDrained, selectWorkforceLiveWorkers } from './c8ctl-plugin.js';

test('buildRemoveRequest: drain by default, force opt-in', () => {
  assert.deepEqual(buildRemoveRequest('w1', {}), { op: 'remove', target: 'w1', force: false });
  assert.deepEqual(buildRemoveRequest('w1', undefined), { op: 'remove', target: 'w1', force: false });
  assert.deepEqual(buildRemoveRequest('w1', { force: true }), { op: 'remove', target: 'w1', force: true });
  assert.deepEqual(buildRemoveRequest('w1', { force: 'true' }), { op: 'remove', target: 'w1', force: true });
});

test('parseConsoleRemoveArgs: target + --force/-f in any order', () => {
  assert.deepEqual(parseConsoleRemoveArgs(['w1']), { target: 'w1', force: false });
  assert.deepEqual(parseConsoleRemoveArgs(['--force', 'w1']), { target: 'w1', force: true });
  assert.deepEqual(parseConsoleRemoveArgs(['w1', '-f']), { target: 'w1', force: true });
  assert.deepEqual(parseConsoleRemoveArgs([]), { target: null, force: false });
});

test('waitForWorkersDrained: streams progress until the worker leaves status', async () => {
  const snaps = [
    { running: true, reachable: true, workers: [{ id: 'w1', state: 'stopping', activity: { jobs: [{}] } }, { id: 'w2' }] },
    { running: true, reachable: true, workers: [{ id: 'w1', state: 'stopping', activity: { jobs: [{}] } }, { id: 'w2' }] },
    { running: true, reachable: true, workers: [{ id: 'w2' }] },
  ];
  const lines = [];
  let i = 0;
  const ok = await waitForWorkersDrained(['w1'], { info: (l) => lines.push(l) }, {
    label: 'w1', fetchWorkers: async () => snaps[Math.min(i++, snaps.length - 1)], sleep: async () => {},
  });
  assert.equal(ok, true);
  assert.equal(lines.filter((l) => l.startsWith('Draining w1')).length, 1);
  assert.equal(lines.at(-1), 'w1 drained.');
});

test('waitForWorkersDrained: false when the daemon goes away', async () => {
  const ok = await waitForWorkersDrained(['w1'], { info() {} }, { label: 'x', fetchWorkers: async () => ({ running: false }), sleep: async () => {} });
  assert.equal(ok, false);
});

test('selectWorkforceLiveWorkers: only the named profile of this manifest', () => {
  const live = [
    { id: 'wf-default-qwen-1', profile: 'qwen' },
    { id: 'wf-default-qwen-2', profile: 'qwen' },
    { id: 'wf-default-coder-1', profile: 'coder' },
    { id: 'wf-other-qwen-1', profile: 'qwen' },
    { id: 'manual', profile: 'qwen' },
  ];
  assert.deepEqual(selectWorkforceLiveWorkers(live, 'default', ['default', 'other'], 'qwen'), ['wf-default-qwen-1', 'wf-default-qwen-2']);
  assert.deepEqual(selectWorkforceLiveWorkers(live, 'default', ['default', 'other'], 'all').length, 3);
});

test('#216 resolveRemoveTargets: exact id validated, no profile fallback', async () => {
  const { resolveRemoveTargets } = await import('./c8ctl-plugin.js');
  const workers = new Map([['wf-a-1', { id: 'wf-a-1', profile: 'a' }], ['x1', { id: 'x1', profile: 'wf-gone' }]]);
  const legacy = (t) => (workers.has(t) ? [t] : [...workers.values()].filter((w) => w.profile === t).map((w) => w.id));
  assert.deepEqual(resolveRemoveTargets({ target: 'wf-a-1', exact: true, expectProfile: 'a' }, workers, legacy), { ids: ['wf-a-1'] });
  assert.ok(resolveRemoveTargets({ target: 'wf-a-1', exact: true, expectProfile: 'b' }, workers, legacy).error);
  assert.ok(resolveRemoveTargets({ target: 'wf-gone', exact: true, expectProfile: 'a' }, workers, legacy).error);
  assert.deepEqual(resolveRemoveTargets({ target: 'wf-gone' }, workers, legacy), { ids: ['x1'] });
  assert.deepEqual(buildRemoveRequest('w', {}, { exact: true, profile: 'p' }), { op: 'remove', target: 'w', force: false, exact: true, expectProfile: 'p' });
});
