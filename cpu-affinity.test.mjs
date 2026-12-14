// Tests for lib/cpu-affinity.mjs (issue #511).
import test from 'node:test';
import assert from 'node:assert/strict';
import { parseCpuList, formatCpuList, planCpuAffinity, createCpuAffinityBalancer, cpuAffinityEnabled } from './lib/cpu-affinity.mjs';

const eight = [0, 1, 2, 3, 4, 5, 6, 7];

test('parse/format CPU lists', () => {
  assert.deepEqual(parseCpuList('0-3,6'), [0, 1, 2, 3, 6]);
  assert.equal(parseCpuList('3-1'), null);
  assert.equal(parseCpuList('x'), null);
  assert.equal(formatCpuList([6, 0, 1, 2, 3]), '0-3,6');
});

test('2 workers on 8 CPUs get disjoint halves', () => {
  const p = planCpuAffinity({ ids: ['a', 'b'], cpuIds: eight });
  assert.deepEqual(p.get('a'), [0, 1, 2, 3]);
  assert.deepEqual(p.get('b'), [4, 5, 6, 7]);
});

test('reserve, uneven split, overrides and oversubscription', () => {
  const r = planCpuAffinity({ ids: ['a', 'b'], cpuIds: eight, reserve: 2 });
  assert.deepEqual(r.get('a'), [2, 3, 4]);
  assert.deepEqual(r.get('b'), [5, 6, 7]);
  const o = planCpuAffinity({ ids: ['a', 'b', 'c'], cpuIds: eight, overrides: { a: '0-1' } });
  assert.deepEqual(o.get('a'), [0, 1]);
  assert.deepEqual(o.get('b'), [2, 3, 4]);
  assert.deepEqual(o.get('c'), [5, 6, 7]);
  const many = planCpuAffinity({ ids: ['a', 'b', 'c'], cpuIds: [0, 1] });
  assert.deepEqual([...many.values()], [[0], [1], [0]]);
  assert.deepEqual(planCpuAffinity({ ids: ['a'], cpuIds: [0, 1], reserve: 5 }).get('a'), [1]);
});

test('balancer re-splits as workers come and go and records w.cpus', () => {
  const calls = [];
  const ws = [{ id: 'a', pid: 10 }];
  const b = createCpuAffinityBalancer({
    workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => eight,
    settings: () => ({ reserve: 0, overrides: {} }),
    setAffinity: (pid, list) => { calls.push([pid, list]); return true; },
  });
  b.rebalance();
  assert.equal(ws[0].cpus, '0-7');
  ws.push({ id: 'b', pid: 11 });
  b.rebalance();
  assert.equal(ws[0].cpus, '0-3');
  assert.equal(ws[1].cpus, '4-7');
  ws[1].pid = null;
  b.rebalance();
  assert.equal(ws[1].cpus, null);
  assert.deepEqual(calls.at(-1), [10, '0-7']);
});

test('enabled only on linux and not when switched off', () => {
  assert.equal(cpuAffinityEnabled({ platform: 'darwin', env: {} }), false);
  assert.equal(cpuAffinityEnabled({ platform: 'linux', env: {} }), true);
  assert.equal(cpuAffinityEnabled({ platform: 'linux', env: { NANO_SUPERVISOR_CPU_AFFINITY: 'off' } }), false);
});
