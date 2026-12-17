import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  applyMemoryVerdict, computeMemoryBudget, containerMemoryArgs, createMemoryLimiter, parseMemorySize,
  MEMORY_CONTROL_ENV_KEYS, containerOomVerdict, parsePsTable, planMemoryKills, resolveMemoryLimitsConfig, treeRssBytes, withNodeHeapLimit, wrapCommandLineInScope,
} from './lib/memory-limits.mjs';

const G = 1024 ** 3;

test('parseMemorySize: units, percentages, plain MB, junk', () => {
  assert.equal(parseMemorySize('4G'), 4 * G);
  assert.equal(parseMemorySize('1.5GB'), 1.5 * G);
  assert.equal(parseMemorySize('512Mi'), 512 * 1024 ** 2);
  assert.equal(parseMemorySize('2048'), 2 * G);
  assert.equal(parseMemorySize(1024), G);
  assert.equal(parseMemorySize('25%', 8 * G), 2 * G);
  assert.equal(parseMemorySize('150%', G), null);
  assert.equal(parseMemorySize('lots'), null);
  assert.equal(parseMemorySize(null), null);
});

test('budget: pool = total − reserve, ceiling is a share of the pool', () => {
  const b = computeMemoryBudget({ reserve: '4G', runCeiling: '60%' }, 32 * G);
  assert.equal(b.poolBytes, 28 * G);
  assert.equal(b.ceilingBytes, Math.floor(28 * G * 0.6));
  const d = computeMemoryBudget(resolveMemoryLimitsConfig({}, {}), 100 * G);
  assert.equal(d.reserveBytes, 15 * G);
  assert.equal(d.nodeHeapMb, null);
  assert.ok(computeMemoryBudget({ reserve: '1G', runCeiling: '4G', nodeHeap: 'auto' }, 8 * G).nodeHeapMb >= 256);
});

test('config: env wins, mode aliases', () => {
  assert.equal(resolveMemoryLimitsConfig({ mode: 'watchdog' }, { NANO_MEMORY_LIMITS: 'off' }).mode, 'off');
  assert.equal(resolveMemoryLimitsConfig({ enabled: false }, {}).mode, 'off');
  assert.equal(resolveMemoryLimitsConfig({}, { NANO_MEMORY_LIMITS: 'on' }).mode, 'auto');
  assert.equal(resolveMemoryLimitsConfig({ reserve: '2G' }, { NANO_MEMORY_RESERVE: '3G' }).reserve, '3G');
});

test('planMemoryKills: ceiling first, then the largest run when the pool is exhausted', () => {
  const lim = { poolBytes: 10 * G, ceilingBytes: 6 * G };
  assert.deepEqual(planMemoryKills([{ runId: 'a', bytes: 5 * G }, { runId: 'b', bytes: 4 * G }], lim), []);
  // One run may use more than an even share while others are idle (elastic).
  assert.deepEqual(planMemoryKills([{ runId: 'a', bytes: 5.9 * G }, { runId: 'b', bytes: 0.1 * G }], lim), []);
  const k = planMemoryKills([{ runId: 'a', bytes: 7 * G }, { runId: 'b', bytes: 1 * G }], lim);
  assert.deepEqual(k.map((x) => [x.runId, x.reason]), [['a', 'run ceiling']]);
  const p = planMemoryKills([{ runId: 'a', bytes: 5 * G }, { runId: 'b', bytes: 4 * G }, { runId: 'c', bytes: 2 * G }], lim);
  assert.deepEqual(p.map((x) => [x.runId, x.reason]), [['a', 'pool exhausted']]);
});

test('treeRssBytes walks descendants by PPID plus the process group (detached children)', () => {
  const table = parsePsTable(`
    100 1 100 1000
    101 100 100 2000
    102 101 102 3000
    103 1 100 4000
    200 1 200 9999
  `);
  const t = treeRssBytes(100, table);
  assert.equal(t.bytes, (1000 + 2000 + 3000 + 4000) * 1024);
  assert.deepEqual(t.pids.sort(), [100, 101, 102, 103]);
});

test('container args, Node heap, scope wrapping', () => {
  assert.deepEqual(containerMemoryArgs({ mode: 'watchdog', budget: { ceilingBytes: 2 * G } }), ['--memory', '2048m', '--memory-swap', '2048m']);
  assert.deepEqual(containerMemoryArgs({ mode: 'off', budget: { ceilingBytes: G } }), []);
  assert.deepEqual(containerMemoryArgs(null), []);
  assert.equal(withNodeHeapLimit({ NODE_OPTIONS: '--dns-result-order=ipv4first' }, 700).NODE_OPTIONS, '--dns-result-order=ipv4first --max-old-space-size=700');
  assert.equal(withNodeHeapLimit({ NODE_OPTIONS: '--max-old-space-size=99' }, 700).NODE_OPTIONS, '--max-old-space-size=99');
  const line = wrapCommandLineInScope("echo 'hi'", { ceilingBytes: 123 });
  assert.match(line, /^systemd-run '--user' '--scope'/);
  assert.match(line, /'--slice=nano-agents\.slice'/);
  assert.match(line, /'MemoryMax=123' '-p' 'MemorySwapMax=0' '--' 'sh' '-c' 'echo '\\''hi'\\'''$/);
});

test('limiter: falls back to the watchdog when cgroups are unavailable; off on Windows', () => {
  const conf = resolveMemoryLimitsConfig({}, {});
  const w = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: false, why: 'no bus' }) });
  assert.equal(w.mode, 'watchdog');
  assert.equal(w.wrapHost('x', 'r'), 'x');
  assert.match(w.describe(), /cgroup unavailable: no bus/);
  const c = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: true }) });
  assert.equal(c.mode, 'cgroup');
  assert.match(c.wrapHost('x', 'r1'), /^systemd-run /);
  assert.equal(createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'win32' }).mode, 'off');
});

test('limiter admission control', () => {
  const conf = { ...resolveMemoryLimitsConfig({}, {}), reserve: '2G', admissionFree: '4G' };
  const l = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: false }) });
  assert.equal(l.admit({ available: 7 * G }).ok, true);
  assert.equal(l.admit({ available: 5 * G }).ok, false);
});

test('watchdog kills a runaway run tree and reports a clear failure', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const killed = [];
    const conf = { ...resolveMemoryLimitsConfig({}, {}), reserve: '2G', runCeiling: '100%', intervalMs: 60_000 };
    const table = [
      { pid: process.pid, ppid: 1, pgid: process.pid, rssBytes: 9 * G, start: 'S' },
      { pid: 424242, ppid: process.pid, pgid: process.pid, rssBytes: 1 * G, start: 'S2' },
    ];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, startToken: () => 'S', kill: (pid) => killed.push(pid) });
    const origKill = process.kill;
    process.kill = (pid, sig) => { if (sig === 'SIGKILL') return true; return origKill.call(process, pid, sig); };
    let h;
    try {
      h = l.track('run-a', process.pid);
      assert.ok(readdirSync(dir).includes('run-a.json'));
      const kills = await l.tick();
      assert.equal(kills.length, 1);
      assert.equal(kills[0].reason, 'run ceiling');
    } finally { process.kill = origKill; }
    assert.deepEqual(killed.sort(), [424242, process.pid].sort());
    const r = applyMemoryVerdict({ ok: false, signal: 'SIGKILL' }, h);
    assert.match(r.error, /^out-of-memory: run used 10\.0 GB, limit 8\.0 GB/);
    h.release();
    assert.ok(!readdirSync(dir).includes('run-a.json'));
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('parsePsTable keeps the lstart identity token', () => {
  const t = parsePsTable(' 10  1 10 2048 Thu Dec 17 10:00:00 2026\n 11 10 10 1024\n');
  assert.equal(t[0].start, 'Thu Dec 17 10:00:00 2026');
  assert.equal(t[1].start, null);
});

test('treeRssBytes keeps a detached descendant after its parent exits (reparented to PID 1)', () => {
  const t1 = [
    { pid: 10, ppid: 1, pgid: 10, rssBytes: 1, start: 'a' },
    { pid: 11, ppid: 10, pgid: 10, rssBytes: 1, start: 'b' },
    { pid: 12, ppid: 11, pgid: 12, rssBytes: 5, start: 'c' }, // own process group
  ];
  const first = treeRssBytes(10, t1);
  assert.equal(first.bytes, 7);
  // 11 exits; 12 is reparented to 1 and matches neither the PPID walk nor the group.
  const t2 = [t1[0], { ...t1[2], ppid: 1 }, { pid: 13, ppid: 12, pgid: 12, rssBytes: 2, start: 'd' }];
  assert.equal(treeRssBytes(10, t2).bytes, 1, 'without membership it escapes');
  const second = treeRssBytes(10, t2, first.members);
  assert.equal(second.bytes, 8);
  assert.deepEqual(second.pids.sort(), [10, 12, 13]);
  // A reused pid 12 (different start token) is NOT a member.
  assert.equal(treeRssBytes(10, [t1[0], { ...t1[2], ppid: 1, start: 'z' }], second.members).bytes, 1);
});

test('watchdog discards a registry entry whose pid was reused and never signals it', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    writeFileSync(join(dir, 'stale.json'), JSON.stringify({ pid: 4242, start: 'old', worker: 1 }));
    const killed = [];
    const conf = { ...resolveMemoryLimitsConfig({}, {}), reserve: '0', runCeiling: '10%', intervalMs: 60_000 };
    const table = [{ pid: 4242, ppid: 1, pgid: 4242, rssBytes: 9 * G, start: 'new' }];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, kill: (pid) => killed.push(pid) });
    assert.deepEqual(await l.tick(), []);
    assert.deepEqual(killed, []);
    assert.ok(!readdirSync(dir).includes('stale.json'));
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('cgroup mode: resolves the exact scope, arbitrates the pool by killing the largest scope, keeps OOM state', async () => {
  const root = mkdtempSync(join(tmpdir(), 'memcg-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({}, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
    const scopes = {};
    const l = createMemoryLimiter({
      conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: true }),
      resolveUnitCgroup: async (unit) => { const d = join(root, unit); mkdirSync(d, { recursive: true }); scopes[unit] = d; return d; },
    });
    l.wrapHost('a', 'small'); l.wrapHost('b', 'big');
    const hs = l.track('small', 1); const hb = l.track('big', 2);
    await new Promise((r) => setTimeout(r, 20));
    const [us, ub] = Object.keys(scopes).sort((x) => (x.includes('small') ? -1 : 1));
    for (const [u, n] of [[us, 4 * G], [ub, 7 * G]]) {
      writeFileSync(join(scopes[u], 'memory.current'), String(n));
      writeFileSync(join(scopes[u], 'memory.events'), 'oom 0\noom_kill 0\n');
    }
    const kills = await l.tick();
    assert.deepEqual(kills.map((k) => [k.runId, k.reason]), [['big', 'pool exhausted']]);
    assert.equal(readFileSync(join(scopes[ub], 'cgroup.kill'), 'utf8'), '1');
    assert.match(applyMemoryVerdict({ ok: false, signal: 'SIGKILL' }, hb).error, /pool exhausted/);
    // A kernel OOM recorded in memory.events is reported even without the peak.
    writeFileSync(join(scopes[us], 'memory.events'), 'oom 1\noom_kill 1\n');
    assert.match(applyMemoryVerdict({ ok: false, exitCode: 1 }, hs).error, /^out-of-memory: .*run ceiling/);
    hs.release(); hb.release(); l.stop();
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('container OOM verdict: exit 137 of a capped container, not a timeout', () => {
  const l = createMemoryLimiter({ conf: resolveMemoryLimitsConfig({}, {}), totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }) });
  assert.match(containerOomVerdict({ ok: false, exitCode: 137 }, l), /^out-of-memory:/);
  assert.equal(containerOomVerdict({ ok: false, exitCode: 137, timedOut: true }, l), null);
  assert.equal(containerOomVerdict({ ok: false, exitCode: 1 }, l), null);
  assert.equal(containerOomVerdict({ ok: false, exitCode: 137 }, null), null);
});

test('supervisor service env keeps the memory controls', async () => {
  const { supervisorServiceEnv } = await import('./supervisor/js/lifecycle.mjs');
  const env = supervisorServiceEnv({ PATH: '/bin', NANO_MEMORY_LIMITS: 'off', NANO_MEMORY_RESERVE: '4G' });
  assert.equal(env.NANO_MEMORY_LIMITS, 'off');
  assert.equal(env.NANO_MEMORY_RESERVE, '4G');
  assert.ok(MEMORY_CONTROL_ENV_KEYS.includes('NANO_MEMORY_NODE_HEAP'));
});
