// Tests for lib/cpu-affinity.mjs (issue #511).
import test from 'node:test';
import assert from 'node:assert/strict';
import { parseCpuList, formatCpuList, planCpuAffinity, createCpuAffinityBalancer, cpuAffinityEnabled, makeSetAffinity, allowedCpuIds, affinityUnits } from './lib/cpu-affinity.mjs';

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

test('balancer re-splits as workers come and go and records w.cpus', async () => {
  const calls = [];
  const ws = [{ id: 'a', pid: 10 }];
  const b = createCpuAffinityBalancer({
    workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => eight,
    settings: () => ({ reserve: 0, overrides: {} }),
    setAffinity: (pid, list) => { calls.push([pid, list]); return true; },
  });
  await b.rebalance();
  assert.equal(ws[0].cpus, '0-7');
  ws.push({ id: 'b', pid: 11 });
  await b.rebalance();
  assert.equal(ws[0].cpus, '0-3');
  assert.equal(ws[1].cpus, '4-7');
  ws[1].pid = null;
  await b.rebalance();
  assert.equal(ws[1].cpus, null);
  assert.deepEqual(calls.at(-1), [10, '0-7']);
});

test('enabled only on linux and not when switched off', () => {
  assert.equal(cpuAffinityEnabled({ platform: 'darwin', env: {} }), false);
  assert.equal(cpuAffinityEnabled({ platform: 'linux', env: {} }), true);
  assert.equal(cpuAffinityEnabled({ platform: 'linux', env: { NANO_SUPERVISOR_CPU_AFFINITY: 'off' } }), false);
});

test('unsafe-integer CPU endpoints are rejected (no infinite loop)', () => {
  assert.equal(parseCpuList('9007199254740992'), null);
  assert.equal(parseCpuList('9007199254740991-9007199254740992'), null);
  assert.equal(parseCpuList('99999999999999999999'), null);
});

test('allowed CPUs come from Cpus_allowed_list; unknown -> null', () => {
  assert.deepEqual(allowedCpuIds({ readFile: () => 'Name:\tx\nCpus_allowed_list:\t4-7\n' }), [4, 5, 6, 7]);
  assert.equal(allowedCpuIds({ readFile: () => 'Name:\tx\n' }), null);
  assert.equal(allowedCpuIds({ readFile: () => { throw new Error('no /proc'); } }), null);
});

test('balancer skips when the allowed set is unknown, and plans over allowed ids', async () => {
  const ws = [{ id: 'a', pid: 1 }, { id: 'b', pid: 2 }];
  const calls = [];
  const mk = (ids) => createCpuAffinityBalancer({ workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => ids,
    settings: () => ({ reserve: 0, overrides: {} }), setAffinity: async (p, l) => { calls.push([p, l]); return true; } });
  await mk(null).rebalance();
  assert.equal(calls.length, 0);
  await mk([4, 5, 6, 7]).rebalance();
  assert.deepEqual(calls, [[1, '4-5'], [2, '6-7']]);
});

test('live retiring children are allocated too, keep the override, and drop out when exited', async () => {
  const old = { pid: 20, exited: false };
  const ws = [{ id: 'a', pid: 10, retiring: [old] }, { id: 'b', pid: 11 }];
  assert.deepEqual(affinityUnits(ws).map((u) => u.pid), [10, 20, 11]);
  const calls = new Map();
  const b = createCpuAffinityBalancer({ workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => [0, 1, 2, 3, 4, 5],
    settings: () => ({ reserve: 0, overrides: {} }), setAffinity: async (p, l) => { calls.set(p, l); return true; } });
  await b.rebalance();
  assert.deepEqual([...calls.entries()], [[10, '0-1'], [20, '2-3'], [11, '4-5']]);
  assert.equal(old.cpus, '2-3');
  old.exited = true;
  await b.rebalance();
  assert.equal(calls.get(10), '0-2');
  const o = createCpuAffinityBalancer({ workers: () => [{ id: 'a', pid: 10, retiring: [{ pid: 20 }] }], enabled: true, intervalMs: 0,
    cpuIds: () => [0, 1, 2, 3], settings: () => ({ reserve: 0, overrides: { a: '3' } }), setAffinity: async (p, l) => { calls.set(p, l); return true; } });
  await o.rebalance();
  assert.equal(calls.get(20), '3');
});

test('setter runs taskset only for new/changed pids, bounded, async', async () => {
  let tree = [1, 2, 3];
  const ran = [];
  let inflight = 0; let peak = 0;
  const set = makeSetAffinity({ tree: () => tree, startTime: () => '1', actual: () => null, concurrency: 2, run: async (p, l) => {
    inflight += 1; peak = Math.max(peak, inflight); await new Promise((r) => setTimeout(r, 5)); inflight -= 1; ran.push([p, l]); return true; } });
  assert.equal(await set(1, '0-3'), true);
  assert.equal(ran.length, 3);
  assert.ok(peak <= 2);
  await set(1, '0-3');
  assert.equal(ran.length, 3, 'unchanged tree spawns nothing');
  tree = [1, 2, 4];
  await set(1, '0-3');
  assert.deepEqual(ran.slice(3), [[4, '0-3']]);
  await set(1, '4-7');
  assert.equal(ran.length, 7);
});

test('passes never overlap; a request during a pass schedules one follow-up', async () => {
  let active = 0; let peak = 0; let count = 0;
  const b = createCpuAffinityBalancer({ workers: () => [{ id: 'a', pid: 1 }], enabled: true, intervalMs: 0, cpuIds: () => [0, 1],
    settings: () => ({ reserve: 0, overrides: {} }),
    setAffinity: async () => { active += 1; peak = Math.max(peak, active); count += 1; await new Promise((r) => setTimeout(r, 5)); active -= 1; return true; } });
  const p1 = b.rebalance(); b.rebalance(); b.rebalance();
  await p1;
  assert.equal(peak, 1);
  assert.equal(count, 2);
});

// #511 review round 3
import { createCpuAffinityBalancer as mkBal, containerCpusetArgs } from './lib/cpu-affinity.mjs';
import { test as t3 } from 'node:test';
import assert3 from 'node:assert/strict';

t3('suspend drains an in-flight pass and blocks later passes; resume re-applies', async () => {
  const calls = [];
  let release;
  const gate = new Promise((r) => { release = r; });
  const ws = [{ id: 'a', pid: 11 }, { id: 'b', pid: 12 }];
  const bal = mkBal({ workers: () => ws, enabled: true, cpuIds: () => [0, 1, 2, 3], settings: () => ({ reserve: 0, overrides: {} }), intervalMs: 0,
    setAffinity: async (pid, list) => { calls.push(`${pid}:${list}`); await gate; return true; } });
  bal.rebalance();
  const s = bal.suspend();
  release();
  await s;
  assert3.equal(calls.length, 1, 'no unit applied after suspend');
  await bal.rebalance();
  assert3.equal(calls.length, 1);
  await bal.resume();
  assert3.equal(calls.length, 3);
});

t3('a not-yet-applied worker is pinned first', async () => {
  const calls = [];
  const ws = [{ id: 'a', pid: 11 }, { id: 'b', pid: 12 }];
  const bal = mkBal({ workers: () => ws, enabled: true, cpuIds: () => [0, 1, 2, 3], settings: () => ({ reserve: 0, overrides: {} }), intervalMs: 0,
    setAffinity: async (pid) => { calls.push(pid); return true; } });
  await bal.rebalance();
  ws[1].pid = 13; // b restarted
  calls.length = 0;
  await bal.rebalance();
  assert3.equal(calls[0], 13);
});

t3('containerCpusetArgs mirrors a narrowed worker affinity only', () => {
  const rf = (l) => () => `Name:\tx\nCpus_allowed_list:\t${l}\n`;
  assert3.deepEqual(containerCpusetArgs({ enabled: true, env: { DOCKER_CONTEXT: 'default' }, readFile: rf('0-3'), hostCpuIds: () => 8 }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ enabled: true, readFile: rf('0-7'), hostCpuIds: () => 8 }), []);
  assert3.deepEqual(containerCpusetArgs({ enabled: false, readFile: rf('0-3'), hostCpuIds: () => 8 }), []);
});

t3('containerCpusetArgs skips rootless runtimes without a delegated cpuset controller', () => {
  const rf = (l, ctrl) => (path) => path.includes('containers') ? (() => { const e = new Error('x'); e.code = 'ENOENT'; throw e; })() : path.includes('cgroup.controllers') ? (ctrl ?? (() => { throw new Error('ENOENT'); })()) : `Cpus_allowed_list:\t${l}\n`;
  const base = { enabled: true, hostCpuIds: () => 8, env: { DOCKER_CONTEXT: 'default' } };
  assert3.deepEqual(containerCpusetArgs({ ...base, readFile: rf('0-3'), engine: 'podman', uid: 1000 }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, readFile: rf('0-3', 'cpu memory pids'), engine: 'podman', uid: 1000 }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, readFile: rf('0-3', 'cpuset cpu memory'), engine: 'podman', uid: 1000 }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { DOCKER_CONTEXT: 'default', DOCKER_HOST: 'unix:///run/user/1000/docker.sock' }, readFile: rf('0-3'), engine: 'docker', uid: 1000 }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, readFile: rf('0-3'), engine: 'podman', uid: 0 }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ ...base, readFile: rf('0-3'), engine: 'docker', uid: 1000 }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { DOCKER_CONTEXT: 'default', NANO_CONTAINER_CPUSET: 'off' }, readFile: rf('0-3'), engine: 'docker', uid: 0 }), []);
});

t3('resume() resets the real setter cache so rollback re-applies the original mask (#511)', async () => {
  const { makeSetAffinity: mk } = await import('./lib/cpu-affinity.mjs');
  const runs = [];
  const setAffinity = mk({ tree: (p) => [p], startTime: () => '1', actual: () => null, run: async (p, l) => { runs.push(`${p}:${l}`); return true; } });
  const ws = [{ id: 'a', pid: 11 }, { id: 'b', pid: 12 }];
  const bal = mkBal({ workers: () => ws, enabled: true, cpuIds: () => [0, 1, 2, 3], settings: () => ({}), setAffinity, intervalMs: 0 });
  await bal.rebalance();
  const first = runs.length;
  assert3.ok(first >= 2);
  bal.suspend();
  await bal.resume(); // a successor may have changed masks meanwhile: taskset must run again
  assert3.equal(runs.length, first * 2);
  bal.stop?.();
});

t3('container jobs check the effective container env for rootless docker (#511)', async () => {
  const { readFileSync: rfs } = await import('node:fs');
  assert3.match(rfs(new URL('./work/run-agent-job.mjs', import.meta.url), 'utf8'), /containerCpusetArgs\(\{ engine, env: containerEnv \}\)/);
});

test('setter does not reuse a cached mask for a reused pid (new start time) (#511)', async () => {
  const ran = [];
  let st = '100';
  const set = makeSetAffinity({ tree: (p) => [p], startTime: () => st, actual: () => null, run: async (p, l) => { ran.push([p, l]); return true; } });
  await set(7, '0-3');
  await set(7, '0-3');
  assert.equal(ran.length, 1);
  st = '200'; // pid 7 exited and the kernel reused it
  await set(7, '0-3');
  assert.equal(ran.length, 2, 'reused pid gets taskset again');
  st = null; // unknown identity never caches
  await set(7, '0-3'); await set(7, '0-3');
  assert.equal(ran.length, 4);
});

// #511 review: a new worker must start with its final mask, and installed services keep CPU settings.
import { pinnedSpawnCommand, CPU_CONTROL_ENV_KEYS, createCpuAffinityBalancer as mkBal2 } from './lib/cpu-affinity.mjs';
import { supervisorServiceEnv, buildSystemdUserUnit, buildLaunchAgentPlist } from './c8ctl-plugin.js';

test('initialCpus: a worker about to spawn gets its share of the split including itself', () => {
  const ws = [{ id: 'a', pid: 100 }];
  const b = mkBal2({ workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => [0, 1, 2, 3, 4, 5, 6, 7], settings: () => ({ reserve: 0, overrides: {} }), setAffinity: async () => true });
  assert.equal(b.initialCpus('b'), '4-7');
  ws.push({ id: 'b', pid: null }); // registered but not yet spawned
  assert.equal(b.initialCpus('b'), '4-7');
  const off = mkBal2({ workers: () => ws, enabled: false, cpuIds: () => [0, 1, 2, 3] });
  assert.equal(off.initialCpus('b'), null);
  const ov = mkBal2({ workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => [0, 1, 2, 3], settings: () => ({ reserve: 0, overrides: { b: '2' } }), setAffinity: async () => true });
  assert.equal(ov.initialCpus('b'), '2');
});

test('initialCpus: a restarted worker keeps its registered position (matches rebalance)', async () => {
  const ws = [{ id: 'a', pid: null, retiring: [{ pid: 300 }] }, { id: 'b', pid: 200 }];
  const set = new Map();
  const b = mkBal2({ workers: () => ws, enabled: true, intervalMs: 0, cpuIds: () => [0, 1, 2, 3, 4, 5, 6, 7, 8], settings: () => ({ reserve: 0, overrides: {} }), setAffinity: async (pid, l) => { set.set(pid, l); return true; } });
  const first = b.initialCpus('a');
  ws[0].pid = 100;
  await b.rebalance();
  assert.equal(first, set.get(100));
  const ws2 = [{ id: 'a', pid: null }, { id: 'b', pid: 200 }];
  const b2 = mkBal2({ workers: () => ws2, enabled: true, intervalMs: 0, cpuIds: () => [0, 1, 2, 3, 4, 5, 6, 7], settings: () => ({ reserve: 0, overrides: {} }), setAffinity: async () => true });
  assert.equal(b2.initialCpus('a'), '0-3');
});

test('pinnedSpawnCommand: wraps in taskset -c only with a valid list and taskset', () => {
  assert.deepEqual(pinnedSpawnCommand('/n', ['e', 'x'], '4-7', { taskset: '/usr/bin/taskset' }), { command: '/usr/bin/taskset', args: ['-c', '4-7', '/n', 'e', 'x'] });
  assert.deepEqual(pinnedSpawnCommand('/n', ['e'], null, { taskset: '/usr/bin/taskset' }), { command: '/n', args: ['e'] });
  assert.deepEqual(pinnedSpawnCommand('/n', ['e'], '4-7', { taskset: null }), { command: '/n', args: ['e'] });
  assert.deepEqual(pinnedSpawnCommand('/n', ['e'], '-c;rm', { taskset: '/t' }), { command: '/n', args: ['e'] });
});

test('supervisor install keeps CPU-control settings in the unit and plist', () => {
  const src = { PATH: '/usr/bin', NANO_SUPERVISOR_CPU_AFFINITY: 'off', NANO_SUPERVISOR_CPU_RESERVE: '2', NANO_CONTAINER_CPUSET: 'off' };
  const env = supervisorServiceEnv(src);
  for (const k of CPU_CONTROL_ENV_KEYS) assert.equal(env[k], src[k]);
  const unit = buildSystemdUserUnit({ exec: '/n', entry: '/e', env });
  const plist = buildLaunchAgentPlist({ label: 'l', exec: '/n', entry: '/e', env, stdoutPath: '/o', stderrPath: '/r' });
  for (const k of CPU_CONTROL_ENV_KEYS) {
    assert.ok(unit.includes(`Environment=${k}=${src[k]}`), k);
    assert.ok(plist.includes(`<key>${k}</key>`) && plist.includes(`<string>${src[k]}</string>`), k);
  }
});

test('setter re-pins a cached pid whose live mask drifted (stale launcher mask) (#511 review)', async () => {
  const ran = [];
  let live = '0-3';
  const set = makeSetAffinity({ tree: (p) => [p], startTime: () => '1', actual: () => live, run: async (p, l) => { ran.push([p, l]); live = l; return true; } });
  await set(9, '0-1');
  assert.equal(ran.length, 1);
  await set(9, '0-1');
  assert.equal(ran.length, 1, 'matching live mask: cache skip');
  live = '0-3'; // launcher applied its stale captured mask after the balancer
  await set(9, '0-1');
  assert.equal(ran.length, 2, 'drifted mask is repaired despite the cache');
});

test('procCpuList reads and normalizes Cpus_allowed_list', async () => {
  const { procCpuList } = await import('./lib/cpu-affinity.mjs');
  assert.equal(procCpuList(1, { readFile: () => 'Name:\tx\nCpus_allowed_list:\t0,1,2,3\n' }), '0-3');
  assert.equal(procCpuList(1, { readFile: () => { throw new Error('x'); } }), null);
});

t3('containerCpusetArgs fails closed on remote daemons and non-default contexts (#511)', () => {
  const enoent = () => { const e = new Error('x'); e.code = 'ENOENT'; throw e; };
  const rf = (cfg) => (p) => { if (String(p).endsWith('config.json')) { if (cfg === null) enoent(); return cfg; } if (String(p).includes('cgroup.controllers')) return 'cpu'; return 'Cpus_allowed_list:\t0-3\n'; };
  const base = { enabled: true, hostCpuIds: () => 8, engine: 'docker', uid: 1000 };
  const H = { HOME: '/home/u' };
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H, DOCKER_HOST: 'tcp://10.0.0.5:2376' }, readFile: rf(null) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H, DOCKER_HOST: 'ssh://u@remote' }, readFile: rf(null) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, uid: 0, env: { ...H, DOCKER_HOST: 'tcp://10.0.0.5:2376' }, readFile: rf(null) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H }, readFile: rf('{"currentContext":"rootless"}') }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H, DOCKER_CONTEXT: 'remote' }, readFile: rf(null) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H }, readFile: rf('not json') }), []);
  assert3.deepEqual(containerCpusetArgs({ ...base, engine: 'podman', uid: 0, env: { ...H, CONTAINER_HOST: 'ssh://core@vm/run/podman/podman.sock' }, readFile: rf(null) }), []);
  // podman default system connection / active_service is remote-capable (fail closed)
  const prf = (files) => (p) => { p = String(p); for (const [k, v] of Object.entries(files)) if (p.endsWith(k)) return v; if (p.includes('containers') || p.endsWith('config.json')) enoent(); return rf(null)(p); };
  const P = { ...base, engine: 'podman', uid: 0, env: { ...H } };
  assert3.deepEqual(containerCpusetArgs({ ...P, readFile: prf({ 'podman-connections.json': '{"Connection":{"Default":"vm"}}' }) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...P, readFile: prf({ 'podman-connections.json': 'nope' }) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...P, readFile: prf({ 'containers.conf': '[engine]\nactive_service = "vm"\n' }) }), []);
  assert3.deepEqual(containerCpusetArgs({ ...P, readFile: prf({}) }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ ...P, readFile: prf({ 'podman-connections.json': '{"Connection":{}}', 'containers.conf': '[engine]\n# active_service = "x"\n' }) }), ['--cpuset-cpus', '0-3']);
  // confirmed local stays on
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H }, readFile: rf(null) }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H }, readFile: rf('{"currentContext":"default"}') }), ['--cpuset-cpus', '0-3']);
  assert3.deepEqual(containerCpusetArgs({ ...base, env: { ...H, DOCKER_HOST: 'unix:///var/run/docker.sock' }, readFile: rf(null) }), ['--cpuset-cpus', '0-3']);
});

test('procThreadsCpuList checks every thread mask (#541)', async () => {
  const { procThreadsCpuList } = await import('./lib/cpu-affinity.mjs');
  const masks = { '1/task/1': '0-1', '1/task/2': '0-7' };
  const rf = (p) => { const k = String(p).replace(/^\/proc\//, '').replace(/\/status$/, ''); if (k in masks) return `Cpus_allowed_list:\t${masks[k]}\n`; if (k === '1') return 'Cpus_allowed_list:\t0-1\n'; throw new Error('x'); };
  const mixed = procThreadsCpuList(1, { readDir: () => ['1', '2'], readFile: rf });
  assert.match(mixed, /^mixed:/);
  masks['1/task/2'] = '0,1';
  assert.equal(procThreadsCpuList(1, { readDir: () => ['1', '2'], readFile: rf }), '0-1');
  assert.equal(procThreadsCpuList(1, { readDir: () => { throw new Error('x'); }, readFile: rf }), '0-1');
});

test('setter re-pins a cached pid when one thread has a wider mask (#541)', async () => {
  const ran = [];
  let live = '0-1';
  const set = makeSetAffinity({ tree: (p) => [p], startTime: () => '1', actual: () => live, run: async (p, l) => { ran.push([p, l]); live = l; return true; } });
  await set(5, '0-1');
  const before = ran.length;
  await set(5, '0-1');
  assert.equal(ran.length, before);
  live = 'mixed:0-1|0-7'; // a thread widened its mask
  await set(5, '0-1');
  assert.equal(ran.length, before + 1);
});

test('rootless docker without cpuset delegation degrades with a warning (#541)', async () => {
  const { containerCpusetArgs } = await import('./lib/cpu-affinity.mjs');
  const warns = [];
  const rf = (p) => { p = String(p); if (p.includes('cgroup.controllers')) return 'cpu memory'; if (p.endsWith('config.json')) { const e = new Error('x'); e.code = 'ENOENT'; throw e; } return 'Cpus_allowed_list:\t0-3\n'; };
  const args = containerCpusetArgs({ enabled: true, hostCpuIds: () => 8, engine: 'docker', uid: 1000, env: { HOME: '/h', DOCKER_HOST: 'unix:///run/user/1000/docker.sock' }, readFile: rf, warn: (m) => warns.push(m) });
  assert.deepEqual(args, []);
  assert.equal(warns.length, 1);
  assert.match(warns[0], /rootless/);
  const ok = containerCpusetArgs({ enabled: true, hostCpuIds: () => 8, engine: 'docker', uid: 1000, env: { HOME: '/h', DOCKER_HOST: 'unix:///run/user/1000/docker.sock' }, readFile: (p) => String(p).includes('cgroup.controllers') ? 'cpu cpuset' : rf(p), warn: (m) => warns.push(m) });
  assert.deepEqual(ok, ['--cpuset-cpus', '0-3']);
});

test('docker endpoint resolution: named contexts and DOCKER_HOST + DOCKER_CONTEXT (#541)', async () => {
  const { containerEndpoint } = await import('./lib/cpu-affinity.mjs');
  const { createHash } = await import('node:crypto');
  const metas = { remote: 'ssh://u@example.com', localctx: 'unix:///var/run/docker.sock', rl: 'unix:///run/user/1000/docker.sock' };
  const rf = (p) => {
    p = String(p);
    for (const [n, h] of Object.entries(metas)) if (p.endsWith(`/contexts/meta/${createHash('sha256').update(n).digest('hex')}/meta.json`)) return JSON.stringify({ Name: n, Endpoints: { docker: { Host: h } } });
    if (p.endsWith('/config.json')) return JSON.stringify({ currentContext: 'localctx' });
    throw Object.assign(new Error('x'), { code: 'ENOENT' });
  };
  const H = { HOME: '/h' };
  const ep = (env) => containerEndpoint({ engine: 'docker', env: { ...H, ...env }, readFile: rf });
  assert.equal(ep({}), 'local'); // currentContext resolved via its meta
  assert.equal(ep({ DOCKER_CONTEXT: 'remote' }), 'unknown');
  assert.equal(ep({ DOCKER_CONTEXT: 'rl' }), 'rootless');
  assert.equal(ep({ DOCKER_CONTEXT: 'missing' }), 'unknown');
  // remote context + local host: never local
  assert.equal(ep({ DOCKER_CONTEXT: 'remote', DOCKER_HOST: 'unix:///var/run/docker.sock' }), 'unknown');
  assert.equal(ep({ DOCKER_CONTEXT: 'localctx', DOCKER_HOST: 'unix:///var/run/docker.sock' }), 'local');
  assert.equal(ep({ DOCKER_CONTEXT: 'default', DOCKER_HOST: 'tcp://example.com:2376' }), 'unknown');
});

test('suspend aborts a pass mid-tree instead of re-pinning a whole busy tree (#342)', async () => {
  let calls = 0;
  let release;
  const gate = new Promise((r) => { release = r; });
  const pids = Array.from({ length: 50 }, (_, i) => 1000 + i);
  const setAffinity = makeSetAffinity({
    tree: () => pids, concurrency: 1, startTime: () => null, actual: () => null,
    run: async () => { calls += 1; if (calls === 1) await gate; return true; },
  });
  const w = { id: 'a', pid: 1000 };
  const b = createCpuAffinityBalancer({ workers: () => [w], enabled: true, cpuIds: () => eight, settings: () => ({ reserve: 0, overrides: {} }), setAffinity, intervalMs: 0 });
  const pass = b.rebalance();
  await new Promise((r) => setImmediate(r));
  const suspended = b.suspend();
  release();
  await suspended; await pass;
  assert.equal(calls, 1, 'no taskset runs after suspend');
  assert.equal(w.cpus, undefined, 'an aborted pass records nothing');
});
