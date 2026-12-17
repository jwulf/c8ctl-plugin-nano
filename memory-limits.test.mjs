import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  applyMemoryVerdict, computeMemoryBudget, containerMemoryArgs, createMemoryLimiter, parseMemorySize,
  parsePsTable, planMemoryKills, resolveMemoryLimitsConfig, treeRssBytes, withNodeHeapLimit, wrapCommandLineInScope,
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
      { pid: process.pid, ppid: 1, pgid: process.pid, rssBytes: 9 * G },
      { pid: 424242, ppid: process.pid, pgid: process.pid, rssBytes: 1 * G },
    ];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, kill: (pid) => killed.push(pid) });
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
