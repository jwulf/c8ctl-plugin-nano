import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { containerUsageBytes,
  containerCommandEnv,
  applyMemoryVerdict, computeMemoryBudget, containerMemoryArgs, createMemoryLimiter, parseMemorySize,
  MEMORY_CONTROL_ENV_KEYS, orphanGroupMembers, containerOomVerdict, intentionalTermination, parsePsTable, parseEtime, sameStart, planMemoryKills, resolveMemoryLimitsConfig, treeRssBytes, withNodeHeapLimit, parseContainerMemUsage, wrapCommandLineInScope,
  claimPoolKillSlot,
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
  const d = computeMemoryBudget(resolveMemoryLimitsConfig({ mode: 'auto' }, {}), 100 * G);
  assert.equal(d.reserveBytes, 15 * G);
  assert.equal(d.nodeHeapMb, null);
  assert.ok(computeMemoryBudget({ reserve: '1G', runCeiling: '4G', nodeHeap: 'auto' }, 8 * G).nodeHeapMb >= 256);
});

test('config: env wins, mode aliases', () => {
  assert.equal(resolveMemoryLimitsConfig({ mode: 'watchdog' }, { NANO_MEMORY_LIMITS: 'off' }).mode, 'off');
  assert.equal(resolveMemoryLimitsConfig({ enabled: false }, {}).mode, 'off');
  // Enforcement is opt-in until validated on real hosts: no config, unknown values -> off.
  assert.equal(resolveMemoryLimitsConfig({}, {}).mode, 'off');
  assert.equal(resolveMemoryLimitsConfig({ mode: 'bogus' }, {}).mode, 'off');
  assert.equal(resolveMemoryLimitsConfig({ enabled: true }, {}).mode, 'auto');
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
  assert.equal(withNodeHeapLimit({ NODE_OPTIONS: '--max_old_space_size=99' }, 700).NODE_OPTIONS, '--max_old_space_size=99');
  const line = wrapCommandLineInScope("echo 'hi'", { ceilingBytes: 123 });
  assert.match(line, /^systemd-run '--user' '--scope'/);
  assert.match(line, /'--slice=nano-agents\.slice'/);
  assert.match(line, /'MemoryMax=123' '-p' 'MemorySwapMax=0' '--' 'sh' '-c' 'eval "`printf '/);
  assert.equal(spawnSync('sh', ['-c', line.replace(/^systemd-run .* '--' /, '')], { encoding: 'utf8' }).stdout, 'hi\n');
});

test('limiter: falls back to the watchdog when cgroups are unavailable; off on Windows', () => {
  const conf = resolveMemoryLimitsConfig({ mode: 'auto' }, {});
  const w = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: false, why: 'no bus' }) });
  assert.equal(w.mode, 'watchdog');
  assert.equal(w.wrapHost('x', 'r'), 'x');
  assert.match(w.describe(), /cgroup unavailable: no bus/);
  const c = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: true }) });
  assert.equal(c.mode, 'cgroup');
  assert.match(c.wrapHost('x', 'r1'), /(^|[\/ ])systemd-run'? '?--user'?/);
  assert.equal(createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'win32' }).mode, 'off');
});

test('limiter: runs start in the fleet slice unless a test names its own', () => {
  const conf = resolveMemoryLimitsConfig({ mode: 'cgroup' }, {});
  const line = (o) => createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: true }), ...o }).wrapHost('x', 'r1');
  assert.match(line({}), /'--slice=nano-agents\.slice'/);
  assert.match(line({ slice: 'other.slice' }), /'--slice=other\.slice'/);
  assert.doesNotMatch(line({ slice: 'other.slice' }), /nano-agents/);
});

test('limiter admission control', () => {
  const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '2G', admissionFree: '4G' };
  const l = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: false }) });
  assert.equal(l.admit({ available: 7 * G }).ok, true);
  assert.equal(l.admit({ available: 5 * G }).ok, false);
});

test('watchdog kills a runaway run tree and reports a clear failure', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const killed = [];
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '2G', runCeiling: '100%', intervalMs: 60_000 };
    const table = [
      { pid: process.pid, ppid: 1, pgid: process.pid, rssBytes: 9 * G, start: 'S' },
      { pid: 424242, ppid: process.pid, pgid: process.pid, rssBytes: 1 * G, start: 'S2' },
    ];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, startToken: (p) => table.find((x) => x.pid === p)?.start, kill: (pid) => killed.push(pid) });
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

test('parsePsTable derives a numeric, timezone-free start token from etime', () => {
  const now = Date.UTC(2026, 11, 17, 12, 0, 0);
  const t = parsePsTable(' 10  1 10 2048 01:02:03\n 11 10 10 1024\n 12 1 12 4 2-00:00:05\n', now);
  assert.equal(t[0].start, now / 1000 - 3723);
  assert.equal(t[1].start, null);
  assert.equal(t[2].start, now / 1000 - 172805);
  assert.equal(parseEtime('05:07'), 307);
  assert.equal(parseEtime('Thu Dec 17 10:00:00 2026'), null);
});

test('start tokens survive a non-UTC TZ: a live worker registration is never swept', () => {
  const script = `import { processStartToken, parsePsTable, sameStart } from ${JSON.stringify(new URL('./lib/memory-limits.mjs', import.meta.url).href)};
import { execFileSync } from 'node:child_process';
const reg = processStartToken(process.pid);
const row = parsePsTable(execFileSync('ps', ['-A', '-o', 'pid=,ppid=,pgid=,rss=,etime='], { encoding: 'utf8' })).find((p) => p.pid === process.pid);
process.stdout.write(JSON.stringify({ reg, row: row?.start ?? null, same: sameStart(row?.start ?? null, reg) }));`;
  const tokens = ['UTC', 'Australia/Sydney', 'America/Los_Angeles'].map((TZ) => {
    const r = spawnSync(process.execPath, ['--input-type=module', '-e', script], { encoding: 'utf8', env: { ...process.env, TZ } });
    assert.equal(r.status, 0, r.stderr);
    const o = JSON.parse(r.stdout);
    assert.equal(typeof o.reg, 'number', TZ);
    assert.ok(o.same, `${TZ}: sampled start token matches the registration`);
    return o.reg;
  });
  assert.ok(sameStart(tokens[0], tokens[0]));
  assert.equal(sameStart(1000, 1010), false);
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
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '10%', intervalMs: 60_000 };
    const table = [{ pid: 4242, ppid: 1, pgid: 4242, rssBytes: 9 * G, start: 'new' }];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, startToken: () => 'new', kill: (pid) => killed.push(pid) });
    assert.deepEqual(await l.tick(), []);
    assert.deepEqual(killed, []);
    assert.ok(!readdirSync(dir).includes('stale.json'));
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('cgroup mode: resolves the exact scope, arbitrates the pool by killing the largest scope, keeps OOM state', async () => {
  const root = mkdtempSync(join(tmpdir(), 'memcg-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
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

test('cgroup mode: a worker arbitrating the pool kills ANOTHER worker\'s largest scope (revalidated by scope path)', async () => {
  const root = mkdtempSync(join(tmpdir(), 'memcg2-'));
  const dir = join(root, 'runs');
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
    const scopes = {};
    const mk = () => createMemoryLimiter({
      conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: true }), registryDir: dir,
      resolveUnitCgroup: async (unit) => { const d = join(root, unit); mkdirSync(d, { recursive: true }); scopes[unit] = d; return d; },
    });
    const a = mk(); const b = mk();
    a.wrapHost('x', 'big'); b.wrapHost('y', 'small');
    const ha = a.track('big', 1); const hb = b.track('small', 2);
    await new Promise((r) => setTimeout(r, 20));
    const ub = Object.keys(scopes).find((u) => u.includes('big'));
    const us = Object.keys(scopes).find((u) => u.includes('small'));
    for (const [u, n] of [[us, 4 * G], [ub, 7 * G]]) {
      writeFileSync(join(scopes[u], 'memory.current'), String(n));
      writeFileSync(join(scopes[u], 'memory.events'), 'oom 0\noom_kill 0\n');
    }
    const kills = await b.tick();
    assert.deepEqual(kills.map((k) => [k.runId, k.reason]), [['big', 'pool exhausted']]);
    assert.equal(readFileSync(join(scopes[ub], 'cgroup.kill'), 'utf8'), '1');
    ha.release(); hb.release(); a.stop(); b.stop();
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('container OOM verdict: exit 137 of a capped container, not a timeout', () => {
  const l = createMemoryLimiter({ conf: resolveMemoryLimitsConfig({ mode: 'auto' }, {}), totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }) });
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

test('Windows: host enforcement off but container ceilings and OOM verdicts stay on', () => {
  const l = createMemoryLimiter({ conf: resolveMemoryLimitsConfig({ mode: 'auto' }, {}), totalBytes: 10 * G, platform: 'win32' });
  assert.equal(l.mode, 'off');
  assert.equal(l.enabled, true);
  assert.ok(containerMemoryArgs(l).includes('--memory'));
  assert.match(containerOomVerdict({ ok: false, exitCode: 137 }, l), /^out-of-memory:/);
  assert.match(l.describe(), /containers only/);
  const off = createMemoryLimiter({ conf: { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), mode: 'off' }, totalBytes: 10 * G, platform: 'win32' });
  assert.deepEqual(containerMemoryArgs(off), []);
});

test('treeRssBytes with a dead root counts only identity-checked retained members', () => {
  const table = [
    { pid: 10, ppid: 1, pgid: 10, rssBytes: 5 * G, start: 'reused' },
    { pid: 11, ppid: 10, pgid: 10, rssBytes: 1 * G, start: 'x' },
    { pid: 20, ppid: 1, pgid: 99, rssBytes: 2 * G, start: 'C' },
  ];
  const t = treeRssBytes(10, table, new Map([[20, 'C']]), { rootAlive: false });
  assert.equal(t.bytes, 2 * G);
  assert.deepEqual(t.pids, [20]);
});

test('watchdog keeps accounting a detached child after the root exits, never signalling the old root/group', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const killed = [];
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '50%', intervalMs: 60_000 };
    let table = [
      { pid: 500, ppid: 1, pgid: 500, rssBytes: G, start: 'R' },
      { pid: 501, ppid: 500, pgid: 777, rssBytes: G, start: 'C' },
    ];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'win32x', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, startToken: (p) => table.find((x) => x.pid === p)?.start ?? (p === 500 ? 'R' : null), kill: (pid) => killed.push(pid) });
    const h = l.track('run-d', 500);
    assert.deepEqual(await l.tick(), []);
    table = [{ pid: 501, ppid: 1, pgid: 777, rssBytes: 6 * G, start: 'C' }];
    const origKill = process.kill; const groups = [];
    process.kill = (pid, sig) => { if (sig === 'SIGKILL') { groups.push(pid); return true; } return origKill.call(process, pid, sig); };
    let kills;
    try { kills = await l.tick(); } finally { process.kill = origKill; }
    assert.deepEqual(kills.map((k) => k.runId), ['run-d']);
    assert.deepEqual(killed, [501]);
    assert.deepEqual(groups, []);
    h.release(); l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('watchdog keeps a foreign registration that is newer than the process snapshot', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    writeFileSync(join(dir, 'late.json'), JSON.stringify({ pid: 4343, start: 'L', worker: 1 }));
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), intervalMs: 60_000 };
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], startToken: () => 'L' });
    await l.tick();
    assert.ok(readdirSync(dir).includes('late.json'));
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('containers join the shared pool: the largest container is killed when the pool is exhausted', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '60%', intervalMs: 60_000 };
    const usage = { 'nano-a': 5 * G, 'nano-b': 5.5 * G };
    const killed = [];
    const mk = () => createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true, containerUsage: async (_e, n) => usage[n] ?? null, containerKill: (e, n) => killed.push(`${e}:${n}`) });
    const l1 = mk(); const l2 = mk();
    const a = l1.trackContainer('a', { engine: 'docker', name: 'nano-a' });
    const b = l2.trackContainer('b', { engine: 'podman', name: 'nano-b' });
    const kills = await l1.tick();
    assert.deepEqual(kills.map((k) => [k.runId, k.reason]), [['b', 'pool exhausted']]);
    assert.deepEqual(killed, ['podman:nano-b']);
    assert.match(b.verdict(), /pool exhausted/);
    a.release(); b.release(); l1.stop(); l2.stop();
    assert.deepEqual(readdirSync(dir).filter((n) => n.endsWith('.json')), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('cgroup mode: a run released during the scope lookup leaves no registry entry or watcher', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    let resolveIt;
    const l = createMemoryLimiter({ conf: { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), intervalMs: 60_000 }, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: true }), registryDir: dir, resolveUnitCgroup: () => new Promise((r) => { resolveIt = r; }) });
    l.wrapHost('x', 'gone');
    const h = l.track('gone', 1);
    h.release();
    resolveIt(dir);
    await new Promise((r) => setTimeout(r, 10));
    assert.deepEqual(readdirSync(dir), []);
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('parseContainerMemUsage', () => {
  assert.equal(parseContainerMemUsage('512MiB / 2GiB'), 512 * 1024 ** 2);
  assert.equal(parseContainerMemUsage('1.5GB / 2GB'), 1.5e9);
  assert.equal(parseContainerMemUsage('--'), null);
});

test('disabled limiter: a container handle still has a no-op verdict()', () => {
  const l = createMemoryLimiter({ conf: { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), mode: 'off' }, totalBytes: 10 * G, platform: 'linux' });
  const h = l.trackContainer('x', { engine: 'docker', name: 'nano-x' });
  assert.equal(h.verdict(), null);
  h.release();
  assert.equal(l.track('y', 1).verdict(), null);
});

test('container stats and kill use the launch env daemon selection (own and foreign runs)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '60%', intervalMs: 60_000 };
    const seen = []; const killed = [];
    const mk = () => createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true,
      containerUsage: async (_e, n, o) => { seen.push([n, o?.daemonEnv?.DOCKER_HOST, o?.daemonEnv?.CONTAINER_HOST]); return n === 'nano-b' ? 6 * G : 5 * G; },
      containerKill: (_e, n, o) => killed.push([n, o?.daemonEnv?.CONTAINER_HOST]) });
    const l1 = mk(); const l2 = mk();
    const a = l1.trackContainer('a', { engine: 'docker', name: 'nano-a', env: { DOCKER_HOST: 'tcp://example.com:1', SECRET: 'x' } });
    const b = l2.trackContainer('b', { engine: 'podman', name: 'nano-b', env: { CONTAINER_HOST: 'unix:///alt.sock' } });
    await l1.tick();
    assert.deepEqual(seen.sort(), [['nano-a', 'tcp://example.com:1', undefined], ['nano-b', undefined, 'unix:///alt.sock']]);
    assert.deepEqual(killed, [['nano-b', 'unix:///alt.sock']]);
    assert.ok(!readFileSync(join(dir, 'a.json'), 'utf8').includes('SECRET'));
    a.release(); b.release(); l1.stop(); l2.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('container stats and kill use the launch HOME/XDG_CONFIG_HOME (overridden HOME)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '60%', intervalMs: 60_000 };
    const seen = []; const killed = [];
    const mk = () => createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true,
      containerUsage: async (_e, n, o) => { seen.push([n, containerCommandEnv(o?.daemonEnv, { HOME: '/worker', PATH: '/bin' }).HOME, o?.daemonEnv?.XDG_CONFIG_HOME]); return n === 'nano-b' ? 6 * G : 5 * G; },
      containerKill: (_e, n, o) => killed.push([n, containerCommandEnv(o?.daemonEnv, { HOME: '/worker' }).HOME]) });
    const l1 = mk(); const l2 = mk();
    const a = l1.trackContainer('a', { engine: 'docker', name: 'nano-a', env: { HOME: '/job-home', XDG_CONFIG_HOME: '/job-home/.cfg' } });
    const b = l2.trackContainer('b', { engine: 'podman', name: 'nano-b', env: { HOME: '/other-home' } });
    await l1.tick();
    assert.deepEqual(seen.sort(), [['nano-a', '/job-home', '/job-home/.cfg'], ['nano-b', '/other-home', undefined]]);
    assert.deepEqual(killed, [['nano-b', '/other-home']]);
    // Registrations without a stored HOME keep the worker's.
    assert.equal(containerCommandEnv({ DOCKER_HOST: 'tcp://example.com:1' }, { HOME: '/worker' }).HOME, '/worker');
    a.release(); b.release(); l1.stop(); l2.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('host run ceilings are enforced before (and independently of) container stats', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  const origKill = process.kill;
  process.kill = (pid, sig) => (sig === 'SIGKILL' ? true : origKill.call(process, pid, sig));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '50%', intervalMs: 60_000 };
    const table = [{ pid: 4242, ppid: 1, pgid: 4242, rssBytes: 8 * G, start: 'S' }];
    const order = [];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table,
      isLocalEngine: () => true, startToken: () => 'S', kill: (pid) => order.push(`kill:${pid}`), statsDeadlineMs: 20,
      containerUsage: () => { order.push('stats'); return new Promise(() => {}); } });
    const h = l.track('host', 4242);
    const c = l.trackContainer('c', { name: 'nano-c' });
    const kills = await l.tick(); // a hung stats call is bounded by the deadline
    assert.deepEqual(order, ['kill:4242', 'stats']);
    assert.deepEqual(kills.map((k) => [k.runId, k.reason]), [['host', 'run ceiling']]);
    assert.ok(readdirSync(dir).includes('c.json'), 'a pending sample never reclaims the registration');
    h.release(); c.release(); l.stop();
  } finally { process.kill = origKill; rmSync(dir, { recursive: true, force: true }); }
});

test('wrapHost: systemd-run uses the worker XDG_RUNTIME_DIR, the harness keeps its own', () => {
  const conf = resolveMemoryLimitsConfig({ mode: 'auto' }, {});
  const c = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: true }), launcherEnv: { XDG_RUNTIME_DIR: '/run/user/1' } });
  const line = c.wrapHost('echo "$XDG_RUNTIME_DIR"', 'r');
  assert.match(line, /^env __NANO_HX="\$\{XDG_RUNTIME_DIR-\}" __NANO_HXS="\$\{XDG_RUNTIME_DIR\+1\}" XDG_RUNTIME_DIR='\/run\/user\/1' systemd-run /);
  const none = createMemoryLimiter({ conf, totalBytes: 16 * G, platform: 'linux', probe: () => ({ ok: true }), launcherEnv: {} });
  // `-u` must precede every assignment: after one, `env` would exec `-u` (exit 127).
  assert.match(none.wrapHost('x', 'r'), /^env -u XDG_RUNTIME_DIR __NANO_HX=/);
  // Execute it with a fake systemd-run that records its own XDG_RUNTIME_DIR and runs the command.
  const bin = mkdtempSync(join(tmpdir(), 'memlim-bin-'));
  try {
    writeFileSync(join(bin, 'systemd-run'), '#!/bin/sh\necho "launcher=${XDG_RUNTIME_DIR-UNSET}"\nwhile [ "$1" != "--" ]; do shift; done; shift; exec "$@"\n', { mode: 0o755 });
    const cmd = c.wrapHost('echo "harness=${XDG_RUNTIME_DIR-UNSET}"', 'r');
    for (const [pre, expect] of [['export XDG_RUNTIME_DIR=/private;', 'harness=/private'], ['unset XDG_RUNTIME_DIR;', 'harness=UNSET']]) {
      const out = spawnSync('sh', ['-c', `${pre} ${cmd}`], { encoding: 'utf8', env: { PATH: `${bin}:${process.env.PATH}` } }).stdout.trim().split('\n');
      assert.deepEqual(out, ['launcher=/run/user/1', expect]);
    }
    // No worker XDG_RUNTIME_DIR (user manager reached via D-Bus): the branch must execute too.
    const cmdNone = none.wrapHost('echo "harness=${XDG_RUNTIME_DIR-UNSET}"', 'r');
    for (const [pre, expect] of [['export XDG_RUNTIME_DIR=/private;', 'harness=/private'], ['unset XDG_RUNTIME_DIR;', 'harness=UNSET']]) {
      const r = spawnSync('sh', ['-c', `${pre} ${cmdNone}`], { encoding: 'utf8', env: { PATH: `${bin}:${process.env.PATH}` } });
      assert.equal(r.status, 0, r.stderr);
      assert.deepEqual(r.stdout.trim().split('\n'), ['launcher=UNSET', expect]);
    }
  } finally { rmSync(bin, { recursive: true, force: true }); }
});

test('a host run that exits while container stats are awaited no longer counts toward the pool', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
    let table = [
      { pid: 5001, ppid: 1, pgid: 5001, rssBytes: 5 * G, start: 'big' },
      { pid: 5002, ppid: 1, pgid: 5002, rssBytes: 2 * G, start: 'small' },
    ];
    const killed = [];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir,
      sample: async () => table, startToken: (p) => table.find((x) => x.pid === p)?.start, isLocalEngine: () => true,
      kill: (pid) => killed.push(pid), containerKill: (_e, n) => killed.push(n), statsDeadlineMs: 1000,
      // The 2 GiB run exits while stats are in flight; its handle stays registered (deferred release).
      containerUsage: async () => { table = table.filter((p) => p.pid !== 5002); return 4 * G; } });
    const hb = l.track('big', 5001); const hs = l.track('small', 5002);
    const c = l.trackContainer('c', { name: 'nano-c' });
    const kills = await l.tick();
    assert.deepEqual(kills, [], 'live usage is 9 GiB of a 10 GiB pool: nothing is killed');
    assert.deepEqual(killed, []);
    hb.release(); hs.release(); c.release(); l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('container stats: one globally bounded collector; slow samples land in a later tick', async () => {
  const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
  let active = 0; let maxActive = 0; let calls = 0;
  const pending = [];
  const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), sample: async () => [],
    isLocalEngine: () => true, statsDeadlineMs: 10, statsConcurrency: 2,
    containerUsage: () => { calls++; active++; maxActive = Math.max(maxActive, active); return new Promise((res) => pending.push(() => { active--; res(3 * G); })); } });
  const hs = ['a', 'b', 'c', 'd', 'e', 'f'].map((n) => l.trackContainer(n, { name: `nano-${n}` }));
  for (let i = 0; i < 3; i++) await l.tick(); // every tick times out; no new collectors pile up
  assert.equal(maxActive, 2);
  assert.equal(calls, 2, 'queued samples are not re-launched by later ticks');
  // Release the slow calls one by one: the queue drains at the bound, every container sampled.
  while (pending.length) { pending.shift()(); await new Promise((r) => setImmediate(r)); }
  assert.equal(calls, 6);
  assert.equal(maxActive, 2);
  // The late results are usable: 6 x 3G over a 10G pool kills the largest runs.
  const kills = await l.tick();
  assert.ok(kills.some((k) => k.reason !== 'run ceiling'), JSON.stringify(kills));
  for (const h of hs) h.release();
  l.stop();
});

test('container stats: release and stop cancel queued and in-flight work (issue #631)', async () => {
  const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
  const pending = []; const aborted = []; let calls = 0;
  const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), sample: async () => [],
    isLocalEngine: () => true, statsDeadlineMs: 10, statsConcurrency: 1,
    containerUsage: (_e, name, { signal } = {}) => { calls++; signal?.addEventListener('abort', () => aborted.push(name)); return new Promise((res) => pending.push(() => res(3 * G))); } });
  const ha = l.trackContainer('a', { name: 'nano-a' });
  const hb = l.trackContainer('b', { name: 'nano-b' });
  const hc = l.trackContainer('c', { name: 'nano-c' });
  await l.tick(); // a in flight, b + c queued
  assert.deepEqual(l.retained().statsQueue, 2);
  hb.release(); // queued work for b is dropped
  assert.equal(l.retained().statsQueue, 1);
  ha.release(); // in-flight a is aborted; its late result is not cached
  assert.deepEqual(aborted, ['nano-a']);
  pending.shift()(); await new Promise((r) => setImmediate(r));
  assert.equal(l.retained().statsCache, 0, 'released run does not repopulate the cache');
  assert.equal(calls, 2, 'the collector moved on to c');
  l.stop(); // in-flight c aborted, nothing retained
  assert.deepEqual(aborted, ['nano-a', 'nano-c']);
  pending.shift()(); await new Promise((r) => setImmediate(r));
  const r = l.retained();
  assert.deepEqual([r.statsCache, r.statsPending, r.statsQueue, r.statsInFlight], [0, 0, 0, 0]);
  assert.equal(calls, 2, 'no stats work starts after stop');
  hc.release();
});

for (const how of ['release', 'stop']) {
  test(`container stats: ${how} during a tick ends the tick's wait at once (issue #631)`, async () => {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '100%', intervalMs: 60_000 };
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), sample: async () => [],
      isLocalEngine: () => true, statsDeadlineMs: 60_000, containerUsage: () => new Promise(() => {}) });
    const h = l.trackContainer('a', { name: 'nano-a' });
    const t0 = Date.now();
    const done = l.tick();
    await new Promise((r) => setImmediate(r));
    if (how === 'release') h.release(); else l.stop();
    await done;
    assert.ok(Date.now() - t0 < 5_000, 'tick did not wait out the stats deadline');
    if (how === 'stop') h.release(); else l.stop();
  });
}

test('containerUsageBytes passes the abort signal and resolves null when already aborted', async () => {
  const ac = new AbortController(); ac.abort();
  let ran = false;
  assert.equal(await containerUsageBytes('docker', 'x', { run: () => { ran = true; }, signal: ac.signal }), null);
  assert.equal(ran, false);
  const ac2 = new AbortController(); let opts;
  await containerUsageBytes('docker', 'x', { run: (_e, _a, o, cb) => { opts = o; cb(null, '1MiB / 2GiB'); }, signal: ac2.signal });
  assert.equal(opts.signal, ac2.signal);
});

test('remote container daemons are not accounted in the local pool', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', intervalMs: 60_000 };
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [] });
    const h = l.trackContainer('r', { engine: 'docker', name: 'nano-r', env: { DOCKER_HOST: 'tcp://example.com:2376' } });
    assert.deepEqual(readdirSync(dir), []);
    h.release(); l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('transient stats failure keeps a live worker\'s container registration', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', intervalMs: 60_000 };
    let t = 0;
    const mk = (alive) => createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true, now: () => t, containerUsage: async () => null, workerAlive: () => alive });
    const owner = mk(true);
    const h = owner.trackContainer('c', { name: 'nano-c' });
    t = 10 * 60_000;
    await mk(true).tick();
    assert.ok(readdirSync(dir).includes('c.json'));
    await mk(false).tick();
    assert.ok(!readdirSync(dir).includes('c.json'), 'reclaimed once the owning worker is gone');
    h.release(); owner.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('a container respawned under the same name is fenced from an older sample', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '60%', intervalMs: 60_000 };
    const killed = []; let h;
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true,
      containerKill: (_e, n) => killed.push(n),
      containerUsage: async () => { h.release(); h = l.trackContainer('c', { name: 'nano-c' }); return 9 * G; } });
    h = l.trackContainer('c', { name: 'nano-c' });
    await l.tick();
    assert.deepEqual(killed, []);
    assert.equal(h.verdict(), null);
    h.release(); l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('pool arbitration is fleet-wide: two workers seeing the same overage kill ONE run', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '60%', intervalMs: 60_000 };
    // Near-equal runs that two samples could rank differently.
    const usage = { 'nano-a': 5.5 * G, 'nano-b': 5 * G };
    const killed = [];
    const mk = () => createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true, containerUsage: async (_e, n) => usage[n] ?? null, containerKill: (_e, n) => killed.push(n) });
    const l1 = mk(); const l2 = mk();
    const a = l1.trackContainer('a', { name: 'nano-a' });
    const b = l2.trackContainer('b', { name: 'nano-b' });
    assert.deepEqual((await l1.tick()).map((k) => k.runId), ['a']);
    usage['nano-b'] = 5.6 * G; // the other worker's sample now ranks b largest
    assert.deepEqual(await l2.tick(), []);
    assert.deepEqual(await l1.tick(), []); // own pending victim also holds
    assert.deepEqual(killed, ['nano-a']);
    a.release(); b.release(); l1.stop(); l2.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('pool-kill slot claims never reclaim another worker\'s lock (concurrent expiry recovery)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const hold = 5000;
    assert.equal(claimPoolKillSlot({ dir, at: 1000, holdMs: hold }), true);
    // An expired claim is never unlinked: two workers recovering at the same time race on
    // ONE exclusive create, so exactly one wins.
    const t = 4 * hold + 10;
    const results = [claimPoolKillSlot({ dir, at: t, holdMs: hold }), claimPoolKillSlot({ dir, at: t + 1, holdMs: hold })];
    assert.deepEqual(results.sort(), [false, true]);
    // A claim in the adjacent slot (whichever created first) is refused: kills stay a hold apart.
    assert.equal(claimPoolKillSlot({ dir, at: 5 * hold + 1, holdMs: hold }), false);
    assert.equal(claimPoolKillSlot({ dir, at: 3 * hold + 1, holdMs: hold }), false);
    // Old slots are pruned by a later winner.
    assert.equal(claimPoolKillSlot({ dir, at: 9 * hold, holdMs: hold }), true);
    assert.ok(!readdirSync(dir).includes('_pool-kill.0.lock'));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('a rejected pool-kill claim does not block the next hold window (sustained pressure)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const hold = 1000;
    // Slot 0 wins; each later window alternates rejected/won instead of starving.
    const seq = [0, 1, 2, 3, 4, 5].map((n) => claimPoolKillSlot({ dir, at: n * hold + 1, holdMs: hold }));
    assert.deepEqual(seq, [true, false, true, false, true, false]);
    // Two adjacent claims that both see the other pending both decline (never both win),
    // and neither then blocks the following window.
    const d2 = mkdtempSync(join(tmpdir(), 'memlim-'));
    try {
      writeFileSync(join(d2, '_pool-kill.11.lock'), '{}');
      assert.equal(claimPoolKillSlot({ dir: d2, at: 10 * hold, holdMs: hold }), false);
      writeFileSync(join(d2, '_pool-kill.11.lock'), JSON.stringify({ rejected: true }));
      assert.equal(claimPoolKillSlot({ dir: d2, at: 12 * hold, holdMs: hold }), true);
      // A partial/unreadable neighbour counts as live (conservative).
      writeFileSync(join(d2, '_pool-kill.21.lock'), '');
      assert.equal(claimPoolKillSlot({ dir: d2, at: 20 * hold, holdMs: hold }), false);
    } finally { rmSync(d2, { recursive: true, force: true }); }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('intentional terminations are never inferred as OOM (force-reap, timeout, idle, abort)', () => {
  const l = createMemoryLimiter({ conf: { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), mode: 'watchdog' }, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }) });
  for (const r of [
    { ok: true, exitCode: null, signal: 'SIGKILL', forcedReap: true },
    { ok: true, exitCode: 137 },
    { ok: false, exitCode: 137, timedOut: true },
    { ok: false, exitCode: 137, timedOut: true, idle: true },
    { ok: false, exitCode: 137, aborted: true },
  ]) {
    assert.equal(intentionalTermination(r), true);
    assert.equal(containerOomVerdict(r, l), null);
  }
  assert.equal(intentionalTermination({ ok: false, exitCode: 137 }), false);
  l.stop();
});

test('watchdog: completed runs leave no per-run entries (bounded memory over days)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '1G', runCeiling: '100%', intervalMs: 60_000 };
    let table = [];
    const l = createMemoryLimiter({ conf, totalBytes: 64 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => table, startToken: (p) => table.find((x) => x.pid === p)?.start, isLocalEngine: () => true, containerUsage: async () => G, containerKill: () => {}, statsDeadlineMs: 50 });
    for (let i = 0; i < 50; i++) {
      const own = 10_000 + i; const foreign = 20_000 + i;
      table = [
        { pid: own, ppid: 1, pgid: own, rssBytes: G / 8, start: `o${i}` },
        { pid: own + 500, ppid: own, pgid: own, rssBytes: G / 8, start: `c${i}` },
        { pid: foreign, ppid: 1, pgid: foreign, rssBytes: G / 8, start: `f${i}` },
      ];
      // Another worker's run, registered on disk only.
      writeFileSync(join(dir, `foreign-${i}.json`), JSON.stringify({ pid: foreign, start: `f${i}`, cgroup: null, worker: 1 }));
      const h = l.track(`run-${i}`, own);
      const c = l.trackContainer(`ctr-${i}`, { engine: 'docker', name: `nano-${i}` });
      await l.tick();
      h.release(); c.release();
      rmSync(join(dir, `foreign-${i}.json`), { force: true }); // the other worker finished
      table = [];
    }
    await l.tick();
    assert.deepEqual(l.retained(), { runs: 0, units: 0, foreignMembers: 0, statsCache: 0, statsPending: 0, statsQueue: 0, statsInFlight: 0 });
    assert.deepEqual(readdirSync(dir).filter((n) => n.endsWith('.json')), []);
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('wrapCommandLineInScope: exec form, no `$` reaches systemd-run, command runs verbatim', () => {
  const bin = mkdtempSync(join(tmpdir(), 'memsr-'));
  try {
    // Fake systemd-run refuses any `$` in the command after `--` (expansion-sensitive argv).
    writeFileSync(join(bin, 'systemd-run'), '#!/bin/sh\nwhile [ "$1" != "--" ]; do shift; done; shift\nfor a in "$@"; do case "$a" in *\'$\'*) echo "DOLLAR:$a"; exit 9;; esac; done\nexec "$@"\n', { mode: 0o755 });
    const cmd = `X='a b'; printf '%s|%s|%s\\n' "$X" "\${X}" "\`echo q\`"; echo "100% \\\\ done"`;
    const line = wrapCommandLineInScope(cmd, { ceilingBytes: 1 });
    const argvTail = line.split(" '--' ")[1];
    assert.ok(!argvTail.includes('$'), argvTail);
    const r = spawnSync('sh', ['-c', line], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` }, encoding: 'utf8' });
    assert.equal(r.status, 0, r.stdout + r.stderr);
    const ref = spawnSync('sh', ['-c', cmd], { encoding: 'utf8' });
    assert.equal(r.stdout, ref.stdout);
  } finally { rmSync(bin, { recursive: true, force: true }); }
});

test('registry sweep never drops a LIVE worker registration, only completed/dead ones', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const t = 1_000_000;
    // Live worker: cgroup not created yet, and a pid entry without a start token yet.
    writeFileSync(join(dir, 'cg-live.json'), JSON.stringify({ cgroup: join(dir, 'nope'), at: t, worker: 77 }));
    writeFileSync(join(dir, 'pid-live.json'), JSON.stringify({ pid: 500, start: null, at: t, worker: 77 }));
    // Dead worker: both are swept. Completed run (identity gone) of a live worker: swept.
    writeFileSync(join(dir, 'cg-dead.json'), JSON.stringify({ cgroup: join(dir, 'nope'), at: t, worker: 88 }));
    writeFileSync(join(dir, 'pid-dead.json'), JSON.stringify({ pid: 501, start: null, at: t, worker: 88 }));
    writeFileSync(join(dir, 'done.json'), JSON.stringify({ pid: 502, start: 'old', at: t, worker: 77 }));
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), intervalMs: 60_000 };
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], startToken: () => null, now: () => t, workerAlive: (p) => p === 77 });
    await l.tick();
    assert.deepEqual(readdirSync(dir).sort(), ['cg-live.json', 'pid-live.json']);
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('resolveLauncherBins: resolves env/systemd-run/sh against the worker PATH (absolute only)', async () => {
  const { resolveLauncherBins } = await import('./lib/memory-limits.mjs');
  const have = new Set(['/w/bin/systemd-run', '/usr/bin/env', '/bin/sh']);
  const b = resolveLauncherBins('rel:/w/bin:/usr/bin:/bin', { exists: (f) => have.has(f) });
  assert.deepEqual(b, { env: '/usr/bin/env', systemdRun: '/w/bin/systemd-run', sh: '/bin/sh' });
  assert.deepEqual(resolveLauncherBins('', { exists: () => false }), { env: 'env', systemdRun: 'systemd-run', sh: 'sh' });
});

test('wrapCommandLineInScope: launcher utilities use absolute bins, so a narrowed job PATH cannot break the wrap', () => {
  const bins = { env: '/usr/bin/env', systemdRun: '/w/bin/systemd-run', sh: '/bin/sh' };
  for (const launcherXdg of [undefined, null, '/run/user/1']) {
    const opts = { ceilingBytes: 1, bins, ...(launcherXdg === undefined ? {} : { launcherXdg }) };
    const line = wrapCommandLineInScope('true', opts);
    assert.match(line, /'\/w\/bin\/systemd-run' /);
    assert.match(line, / '\/bin\/sh' '-c' /);
    if (launcherXdg !== undefined) assert.match(line, /^'\/usr\/bin\/env' /);
  }
});

test('cgroupArbitrationBytes: arbitration threshold sits below the hard slice limit', async () => {
  const { cgroupArbitrationBytes } = await import('./lib/memory-limits.mjs');
  const G = 1024 ** 3;
  assert.equal(cgroupArbitrationBytes(10 * G), 10 * G - Math.floor(10 * G * 0.05));
  assert.equal(cgroupArbitrationBytes(100 * G), 99 * G);
  assert.equal(cgroupArbitrationBytes(G), G - 64 * 1024 ** 2);
  for (const p of [1, 1000, 100 * 1024 ** 2, 50 * G]) { const a = cgroupArbitrationBytes(p); assert.ok(a < p || p === 1); assert.ok(a >= 1); }
});

test('#565 review: runAgentJob defers the memory release to the caller (after the process sweep)', async () => {
  const { runAgentJob } = await import('./work/run-agent-job.mjs');
  const events = [];
  const limiter = {
    env() {}, wrapHost: (l) => l,
    track(id, pid) { events.push('track'); return { verdict: () => null, release() { events.push('release'); } }; },
  };
  const profile = { name: 't', command: process.platform === 'win32' ? 'exit 0' : 'true' };
  const job = { jobKey: '1', type: 't', variables: {} };
  const deferred = [];
  await runAgentJob(profile, job, { memoryLimiter: limiter, deferMemoryRelease: deferred, timeoutMs: 10_000 });
  assert.deepEqual(events, ['track'], 'still tracked after the harness exits');
  assert.equal(deferred.length, 1);
  deferred.forEach((r) => r());
  assert.deepEqual(events, ['track', 'release']);
  events.length = 0;
  await runAgentJob(profile, job, { memoryLimiter: limiter, timeoutMs: 10_000 });
  assert.deepEqual(events, ['track', 'release'], 'released immediately without a deferral list');
});

test('#565 review: each harness invocation tracks under its own id and exposes a late verdict', async () => {
  const { runAgentJob } = await import('./work/run-agent-job.mjs');
  const ids = [];
  let oom = null;
  const limiter = {
    env() {}, wrapHost(line, id) { ids.push(['wrap', id]); return line; },
    track(id, pid) { ids.push(['track', id]); return { verdict: () => oom, release() {} }; },
  };
  const profile = { name: 't', command: process.platform === 'win32' ? 'exit 0' : 'true' };
  const job = { jobKey: '1', type: 't', variables: {} };
  const deferred = [];
  await runAgentJob(profile, job, { memoryLimiter: limiter, deferMemoryRelease: deferred, runId: 'r1', timeoutMs: 10_000 });
  await runAgentJob(profile, job, { memoryLimiter: limiter, deferMemoryRelease: deferred, runId: 'r1', timeoutMs: 10_000 });
  const tracked = ids.filter(([k]) => k === 'track').map(([, id]) => id);
  assert.equal(tracked.length, 2);
  assert.notEqual(tracked[0], tracked[1], 'a nudge must not reuse the first run\'s tracking id');
  assert.ok(tracked.every((id) => id.startsWith('r1-')));
  for (const [, id] of ids.filter(([k]) => k === 'wrap')) assert.ok(tracked.includes(id), 'scope unit and tracking share the id');
  assert.equal(deferred[0].verdict(), null);
  oom = 'out-of-memory: run used 2 GB, limit 1 GB';
  assert.equal(deferred[0].verdict(), oom, 'a late OOM is visible before release');
});

test('#565 review: retained descendants are swept before the blocking finalizeGit (watchdog timer stalls during sync git)', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const early = src.indexOf('(before finalization):');
  const fin = src.indexOf('gitResult = finalizeGit({');
  assert.ok(early > 0 && fin > 0 && early < fin, 'a process sweep must run before finalizeGit');
});

test('treeRssBytes accounts a dead root\'s orphaned process group only when a verified member corroborates it (#565 review)', () => {
  // The harness (pid 50) exited before the first tick; its detached child kept the group.
  const table = [
    { pid: 60, ppid: 1, pgid: 50, rssBytes: 7, start: 1000 },
    { pid: 61, ppid: 60, pgid: 61, rssBytes: 3, start: 1001 },
  ];
  const m = new Map([[60, 1000]]);
  assert.deepEqual(orphanGroupMembers(50, 999, table, m).map((p) => p.pid), [60]);
  assert.equal(treeRssBytes(50, table, m, { rootAlive: false, rootStart: 999 }).bytes, 10);
  // Uncorroborated (no verified member in the group): a reused pgid is never adopted.
  assert.deepEqual(orphanGroupMembers(50, 999, table), []);
  assert.deepEqual(orphanGroupMembers(50, 999, table, new Map([[60, 1500]])), []);
  assert.deepEqual(orphanGroupMembers(50, 999, table, new Map([[61, 1001]])), []);
  assert.equal(treeRssBytes(50, table, null, { rootAlive: false, rootStart: 999 }).bytes, 0);
  // A live process holding the root's pid means reuse: nothing is claimed.
  assert.deepEqual(orphanGroupMembers(50, 999, [...table, { pid: 50, ppid: 1, pgid: 50, rssBytes: 1, start: 2000 }], m), []);
  // A member older than the root cannot be its child.
  assert.deepEqual(orphanGroupMembers(50, 5000, table, m), []);
  // Without a known root identity nothing is claimed.
  assert.deepEqual(orphanGroupMembers(50, null, table, m), []);
});

test('a cgroup-mode monitor still samples and limits PID-based runs of a mixed fleet (#565 review)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const killed = [];
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '2G', runCeiling: '50%', intervalMs: 60_000 };
    const table = [{ pid: 424243, ppid: 1, pgid: 424243, rssBytes: 6 * G, start: 'W' }];
    writeFileSync(join(dir, 'foreign.json'), JSON.stringify({ pid: 424243, start: 'W', cgroup: null, at: Date.now(), worker: process.pid }));
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: true }), registryDir: dir, sample: async () => table, startToken: (p) => table.find((x) => x.pid === p)?.start, kill: (pid) => killed.push(pid) });
    assert.equal(l.mode, 'cgroup');
    const origKill = process.kill;
    process.kill = (pid, sig) => { if (sig === 'SIGKILL') return true; return origKill.call(process, pid, sig); };
    try {
      const kills = await l.tick();
      assert.deepEqual(kills.map((k) => [k.runId, k.reason]), [['foreign', 'run ceiling']]);
    } finally { process.kill = origKill; }
    assert.deepEqual(killed, [424243]);
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('cgroup mode: a failed ps sample keeps PID-based registrations and member identities', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-fail-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'cgroup' }, {}), reserve: '0', runCeiling: '50%', intervalMs: 60_000 };
    writeFileSync(join(dir, 'foreign.json'), JSON.stringify({ pid: 500, start: 'R', worker: process.pid, at: Date.now() }));
    let table = [{ pid: 500, ppid: 1, pgid: 500, rssBytes: G, start: 'R' }, { pid: 501, ppid: 500, pgid: 501, rssBytes: G, start: 'C' }];
    const killed = [];
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: true }), registryDir: dir,
      sample: async () => table, startToken: () => null, workerAlive: () => true, kill: (pid) => killed.push(pid) });
    await l.tick(); // records child 501 as a member of the foreign run
    table = null; // ps fails while the root exits
    await l.tick();
    assert.ok(readdirSync(dir).includes('foreign.json'), 'a failed sample must not drop the registration');
    table = [{ pid: 501, ppid: 1, pgid: 501, rssBytes: 8 * G, start: 'C' }];
    const kills = await l.tick();
    assert.deepEqual(kills.map((k) => k.runId), ['foreign'], 'the detached child is still accounted');
    l.stop();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('the worker stops its memory limiter on the common exit path (issue #631)', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const at = src.indexOf('      onExit: () => {\n');
  assert.ok(at >= 0, 'the exit path is found');
  const onExit = src.slice(at);
  assert.match(onExit.slice(0, 800), /memoryLimiter\.stop\(\)/);
});

test('a registration after stop() does not restart stats work (shutdown is latched, issue #631)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'memlim-'));
  try {
    const conf = { ...resolveMemoryLimitsConfig({ mode: 'auto' }, {}), reserve: '0', runCeiling: '60%', intervalMs: 60_000 };
    let calls = 0;
    const l = createMemoryLimiter({ conf, totalBytes: 10 * G, platform: 'linux', probe: () => ({ ok: false }), registryDir: dir, sample: async () => [], isLocalEngine: () => true,
      containerKill: () => {}, containerUsage: async () => { calls++; return 1 * G; } });
    l.stop();
    const h = l.trackContainer('c', { name: 'nano-c' });
    await l.tick();
    assert.equal(calls, 0);
    assert.equal(l.retained().statsCache, 0);
    assert.equal(l.retained().statsInFlight, 0);
    h.release();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('issue #639: a child that left the group but kept the session is accounted, even after its parent exited unsampled', async () => {
  const { OOM_GROUP_ARM } = await import('./lib/memory-limits.mjs');
  assert.ok(OOM_GROUP_ARM);
  const t = parsePsTable(' 10 1 10 1024 00:10 10\n 20 1 20 4096 00:05 10\n 30 1 30 8 00:05 30\n', 100_000);
  assert.equal(t[1].sid, 10);
  // Root alive: pid 20 (own group, reparented to 1, never seen before) is in the run's session.
  const live = treeRssBytes(10, t, null, { rootAlive: true });
  assert.deepEqual(live.pids.sort((a, b) => a - b), [10, 20]);
  // Root dead: the session member is adopted once corroborated by a retained member.
  const dead = t.filter((p) => p.pid !== 10);
  assert.deepEqual(orphanGroupMembers(10, 0, dead, live.members).map((p) => p.pid), [20]);
  assert.deepEqual(orphanGroupMembers(10, 0, dead, null), []);
});

test('issue #639: the scope wrapper arms memory.oom.group in-scope before the command, and reports failure', () => {
  const line = wrapCommandLineInScope('echo hi', { ceilingBytes: 1, unit: 'nano-run-x' });
  const bin = mkdtempSync(join(tmpdir(), 'memsr-'));
  try {
    writeFileSync(join(bin, 'systemd-run'), '#!/bin/sh\nwhile [ "$1" != "--" ]; do shift; done; shift\nexec "$@"\n', { mode: 0o755 });
    const r = spawnSync('sh', ['-c', line], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` }, encoding: 'utf8' });
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout, 'hi\n');
    // Without a unit (probe / test wraps) nothing is armed.
    assert.ok(!wrapCommandLineInScope('true', { ceilingBytes: 1 }).includes('oom'));
  } finally { rmSync(bin, { recursive: true, force: true }); }
});

test('issue #639: the in-scope arming uses builtins only, runs before the harness, and warns on a rejected write', async () => {
  const { oomGroupArm } = await import('./lib/memory-limits.mjs');
  const d = mkdtempSync(join(tmpdir(), 'memarm-'));
  try {
    const proc = join(d, 'cgroup');
    const root = join(d, 'cg');
    const scope = '/user.slice/nano-agents.slice/nano-run-x.scope';
    mkdirSync(join(root, scope), { recursive: true });
    writeFileSync(proc, `0::${scope}`); // no trailing newline: still parsed
    const harness = `if [ "$(cat '${join(root, scope, 'memory.oom.group')}')" = 1 ]; then echo armed-first; fi`;
    // PATH without sed/cat for the prologue: it must still arm (the harness check uses an absolute cat).
    const sh = spawnSync('sh', ['-c', 'command -v sh'], { encoding: 'utf8' }).stdout.trim();
    const cat = spawnSync('sh', ['-c', 'command -v cat'], { encoding: 'utf8' }).stdout.trim();
    const line = wrapCommandLineInScope(harness.replace('$(cat', `$(${cat}`), { ceilingBytes: 1, unit: 'nano-run-x', oomArm: oomGroupArm(proc, root), bins: { sh } });
    const bin = join(d, 'bin');
    mkdirSync(bin);
    writeFileSync(join(bin, 'systemd-run'), '#!/bin/sh\nwhile [ "$1" != "--" ]; do shift; done; shift\nexec "$@"\n', { mode: 0o755 });
        const ok = spawnSync(sh, ['-c', line], { env: { PATH: bin }, encoding: 'utf8' });
    assert.equal(ok.stdout, 'armed-first\n', ok.stderr);
    assert.equal(ok.stderr, '');
    // Rejected write: the scope dir is missing, so the redirection fails and a warning is emitted.
    rmSync(join(root, scope), { recursive: true, force: true });
    const bad = spawnSync(sh, ['-c', wrapCommandLineInScope('echo ran', { ceilingBytes: 1, unit: 'nano-run-x', oomArm: oomGroupArm(proc, root), bins: { sh } })], { env: { PATH: bin }, encoding: 'utf8' });
    assert.equal(bad.stdout, 'ran\n');
    assert.match(bad.stderr, /could not arm memory\.oom\.group on .*nano-run-x\.scope/);
    // A non-nano scope is never touched.
    writeFileSync(proc, '0::/user.slice/other.scope\n');
    const other = spawnSync(sh, ['-c', wrapCommandLineInScope('echo ran', { ceilingBytes: 1, unit: 'nano-run-x', oomArm: oomGroupArm(proc, root), bins: { sh } })], { env: { PATH: bin }, encoding: 'utf8' });
    assert.equal(other.stderr, '');
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('issue #639 (real Linux ps): a grandchild in its own group whose parent exited is still in the run session', { skip: process.platform !== 'linux' || spawnSync('python3', ['-c', '1']).status !== 0 }, async () => {
  const { spawn: sp, execFileSync: ef } = await import('node:child_process');
  // Root (session leader via detached) starts a middle shell that starts a sleep in a NEW
  // group (`set -m`) and exits at once, before any sample: the sleep is reparented.
  const root = sp('sh', ['-c', 'sh -c "python3 -c \\"import os; os.setpgid(0, 0); os.execvp(\'sleep\', [\'sleep\', \'5\'])\\" & echo \\$!" ; sleep 5'], { detached: true, stdio: ['ignore', 'pipe', 'ignore'] });
  try {
    const gpid = Number(await new Promise((res) => root.stdout.once('data', (d) => res(String(d).trim()))));
    await new Promise((r) => setTimeout(r, 200));
    const table = parsePsTable(ef('ps', ['-A', '-o', 'pid=,ppid=,pgid=,rss=,etime=,sid='], { encoding: 'utf8' }));
    const g = table.find((p) => p.pid === gpid);
    assert.ok(g && g.pgid !== root.pid && g.ppid !== root.pid, JSON.stringify(g));
    assert.ok(treeRssBytes(root.pid, table).pids.includes(gpid));
  } finally { try { process.kill(-root.pid, 'SIGKILL'); } catch {} try { ef('pkill', ['-KILL', '-s', String(root.pid)]); } catch {} }
});
