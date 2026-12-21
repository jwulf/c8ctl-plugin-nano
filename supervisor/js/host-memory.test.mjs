// Issue #720: host memory telemetry producer (contract hostMemory.v1, nano-workforce #1824).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import {
  HOST_MEMORY_MIN_INTERVAL_MS, buildHostMemorySample, createHostMemoryReporter, darwinPressure, hostMemoryIngestUrl,
  hostToken, parseLinuxPsi, parseMeminfo, parseSwapusageDarwin, parseVmStatDarwin, parseVmstat, readHostMetrics,
  resolveHostMemoryConfig, sumWorkerTrees, swapRates,
} from './host-memory.mjs';

const FIXTURE = JSON.parse(readFileSync(new URL('../../test-support/fixtures/host-memory-v1.json', import.meta.url), 'utf8'));
const CONTRACT_FIELDS = Object.keys(FIXTURE.samples[0]).sort();

// Mirror of the consumer's per-sample checks (nano-workforce app/hostMemory.ts validateHostMemorySample).
function conforms(s) {
  assert.deepEqual(Object.keys(s).sort(), CONTRACT_FIELDS);
  assert.equal(s.version, 1);
  assert.match(s.host, /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/);
  assert.match(s.source, /^[a-z0-9][a-z0-9._-]{0,63}$/);
  assert.match(s.sampledAt, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,3})?Z$/);
  for (const k of ['totalBytes', 'availableBytes', 'workerTreeRssBytes', 'workerCount', 'missingWorkerCount', 'swapUsedBytes']) {
    assert.ok(s[k] === null || (Number.isSafeInteger(s[k]) && s[k] >= 0), k);
  }
  for (const k of ['swapInBytesPerSec', 'swapOutBytesPerSec']) assert.ok(s[k] === null || (Number.isFinite(s[k]) && s[k] >= 0), k);
  if (s.totalBytes !== null && s.availableBytes !== null) assert.ok(s.availableBytes <= s.totalBytes);
  if (s.workerCount !== null && s.missingWorkerCount !== null) assert.ok(s.missingWorkerCount <= s.workerCount);
  assert.ok([null, 'normal', 'warning', 'critical'].includes(s.pressure));
  if (s.pressure !== null) assert.match(s.pressureSource, /^[a-z0-9][a-z0-9._-]{0,63}$/);
}

test('fixture conforms to the checker (contract compatibility)', () => { for (const s of FIXTURE.samples) conforms(s); });

const MEMINFO = 'MemTotal:       16000000 kB\nMemFree:  100 kB\nMemAvailable:    4000000 kB\nSwapTotal:       2000000 kB\nSwapFree:        1500000 kB\n';
const VMSTAT = 'nr_free_pages 1\npswpin 100\npswpout 250\n';

test('linux fixtures: meminfo, vmstat, PSI thresholds', () => {
  assert.deepEqual(parseMeminfo(MEMINFO), { totalBytes: 16000000 * 1024, availableBytes: 4000000 * 1024, swapUsedBytes: 500000 * 1024 });
  assert.deepEqual(parseMeminfo('MemTotal: 10 kB\n'), { totalBytes: 10240, availableBytes: null, swapUsedBytes: null });
  assert.deepEqual(parseVmstat(VMSTAT), { swapInPages: 100, swapOutPages: 250 });
  assert.deepEqual(parseVmstat(''), { swapInPages: null, swapOutPages: null });
  const psi = (v) => `some avg10=${v} avg60=0.00 avg300=0.00 total=1\nfull avg10=99.00 avg60=0 avg300=0 total=1\n`;
  assert.equal(parseLinuxPsi(psi('9.99')), 'normal');
  assert.equal(parseLinuxPsi(psi('10.00')), 'warning');
  assert.equal(parseLinuxPsi(psi('40.00')), 'critical');
  assert.equal(parseLinuxPsi(''), null);
});

const VM_STAT = `Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                               10000.
Pages active:                            200000.
Pages inactive:                           20000.
Pages speculative:                         1000.
Pages purgeable:                            500.
Swapins:                                    300.
Swapouts:                                   700.
`;

test('macOS fixtures: vm_stat, swapusage, pressure level', () => {
  assert.deepEqual(parseVmStatDarwin(VM_STAT), { pageSize: 16384, availableBytes: 31500 * 16384, swapInPages: 300, swapOutPages: 700 });
  assert.equal(parseSwapusageDarwin('total = 2048.00M  used = 1024.50M  free = 1023.50M  (encrypted)'), Math.round(1024.5 * 1024 ** 2));
  assert.equal(parseSwapusageDarwin('garbage'), null);
  assert.equal(darwinPressure('1\n'), 'normal');
  assert.equal(darwinPressure('2'), 'warning');
  assert.equal(darwinPressure('4'), 'critical');
  assert.equal(darwinPressure('7'), null);
  assert.equal(darwinPressure(null), null);
});

const fakeExec = (outputs) => (cmd, args, _o, cb) => {
  const key = [cmd, ...args].join(' ');
  if (key in outputs) cb(null, outputs[key]); else cb(new Error('ENOENT'));
};

test('readHostMetrics: linux, darwin and unsupported platforms', async () => {
  const files = { '/proc/meminfo': MEMINFO, '/proc/vmstat': VMSTAT, '/proc/pressure/memory': 'some avg10=50.00 avg60=1 avg300=1 total=1\n' };
  const lin = await readHostMetrics({ platform: 'linux', readFile: (p) => { if (p in files) return files[p]; throw new Error('ENOENT'); }, exec: fakeExec({ 'getconf PAGESIZE': '4096\n' }) });
  assert.equal(lin.pageSize, 4096);
  assert.equal(lin.pressure, 'critical');
  assert.equal(lin.pressureSource, 'linux-psi');
  // No PSI (older kernel): pressure unknown, not "normal".
  const noPsi = await readHostMetrics({ platform: 'linux', readFile: (p) => { if (p === '/proc/meminfo') return MEMINFO; throw new Error('ENOENT'); }, exec: fakeExec({}) });
  assert.deepEqual([noPsi.pressure, noPsi.pressureSource, noPsi.swapInPages, noPsi.pageSize], [null, null, null, null]);
  const mac = await readHostMetrics({ platform: 'darwin', total: () => 64 * 1024 ** 3, exec: fakeExec({ vm_stat: VM_STAT, 'sysctl -n vm.swapusage': 'total = 1.00G used = 512.00M free = 512.00M', 'sysctl -n kern.memorystatus_vm_pressure_level': '2' }) });
  assert.equal(mac.totalBytes, 64 * 1024 ** 3);
  assert.equal(mac.availableBytes, 31500 * 16384);
  assert.equal(mac.swapUsedBytes, 512 * 1024 ** 2);
  assert.deepEqual([mac.pressure, mac.pressureSource], ['warning', 'macos-memory-pressure']);
  const macFail = await readHostMetrics({ platform: 'darwin', total: () => 1024, exec: fakeExec({}) });
  assert.deepEqual([macFail.availableBytes, macFail.swapUsedBytes, macFail.pressure], [null, null, null]);
  const win = await readHostMetrics({ platform: 'win32' });
  assert.ok(Object.values(win).every((v) => v === null));
});

test('swap rates: page size, elapsed time, first sample and counter reset', () => {
  const prev = { atMs: 0, swapInPages: 100, swapOutPages: 200 };
  assert.deepEqual(swapRates(prev, { atMs: 2000, swapInPages: 110, swapOutPages: 200 }, 4096), { swapInBytesPerSec: 10 * 4096 / 2, swapOutBytesPerSec: 0 });
  assert.deepEqual(swapRates(null, { atMs: 1, swapInPages: 1, swapOutPages: 1 }, 4096), { swapInBytesPerSec: null, swapOutBytesPerSec: null });
  assert.deepEqual(swapRates(prev, { atMs: 1000, swapInPages: 5, swapOutPages: 300 }, 4096).swapInBytesPerSec, null);
  assert.deepEqual(swapRates(prev, { atMs: 0, swapInPages: 200, swapOutPages: 300 }, 4096), { swapInBytesPerSec: null, swapOutBytesPerSec: null });
  assert.deepEqual(swapRates(prev, { atMs: 1000, swapInPages: 200, swapOutPages: 300 }, null), { swapInBytesPerSec: null, swapOutBytesPerSec: null });
});

const row = (pid, ppid, rssKb, pgid = pid) => ({ pid, ppid, pgid, rssBytes: rssKb * 1024, start: 1 });

test('worker trees: same-tick distinct sum, overlap counted once, disappearing pids, ps failure', () => {
  const table = [row(100, 1, 10), row(101, 100, 20), row(102, 101, 30), row(200, 1, 5), row(201, 200, 7), row(300, 1, 1000)];
  assert.deepEqual(sumWorkerTrees([100, 200], table), { workerTreeRssBytes: 72 * 1024, workerCount: 2, missingWorkerCount: 0 });
  // Overlapping trees (101 is a supervised root AND inside 100's tree): its pages are not counted twice.
  assert.deepEqual(sumWorkerTrees([100, 101], table), { workerTreeRssBytes: 60 * 1024, workerCount: 2, missingWorkerCount: 0 });
  // A worker that exited between inventory and ps, and one without a pid: partial coverage.
  assert.deepEqual(sumWorkerTrees([100, 999, null], table), { workerTreeRssBytes: 60 * 1024, workerCount: 3, missingWorkerCount: 2 });
  // Nothing measurable → RSS unknown (null), never 0.
  assert.deepEqual(sumWorkerTrees([999], table), { workerTreeRssBytes: null, workerCount: 1, missingWorkerCount: 1 });
  assert.deepEqual(sumWorkerTrees([100], null), { workerTreeRssBytes: null, workerCount: 1, missingWorkerCount: null });
  // No workers: a real zero.
  assert.deepEqual(sumWorkerTrees([], table), { workerTreeRssBytes: 0, workerCount: 0, missingWorkerCount: 0 });
});

test('built samples conform; unsupported metrics are null, not zero; no extra fields', () => {
  const s = buildHostMemorySample({ host: 'worker-1', sampledAtMs: Date.UTC(2026, 11, 21), metrics: { totalBytes: 100, availableBytes: 50, pressure: 'warning', pressureSource: null, pids: [1, 2], cmd: 'x' }, trees: { workerTreeRssBytes: 10, workerCount: 1, missingWorkerCount: 0 }, rates: { swapInBytesPerSec: NaN, swapOutBytesPerSec: -1 } });
  conforms(s);
  assert.equal(s.pressure, null, 'pressure without a source is dropped');
  assert.equal(s.swapUsedBytes, null);
  assert.equal(s.swapInBytesPerSec, null);
  assert.equal(s.swapOutBytesPerSec, null);
});

test('config: off unless an explicit URL; origin checks; least-privilege secret; cadence bounds', () => {
  const none = () => ({});
  assert.equal(resolveHostMemoryConfig({}, {}, { readSecrets: none, hostname: () => 'h' }).enabled, false);
  const ok = resolveHostMemoryConfig({ url: 'https://example.com/prefix' }, { NANO_AGENTIC_SECRET: 's' }, { readSecrets: none, hostname: () => 'my host.local' });
  assert.equal(ok.enabled, true);
  assert.equal(ok.url, 'https://example.com/prefix/app/api/agentic/host-memory');
  assert.equal(ok.host, 'my-host.local');
  assert.equal(ok.intervalMs, 60_000);
  assert.equal(resolveHostMemoryConfig({ url: 'https://example.com', intervalMs: 1 }, { NANO_AGENTIC_SECRET: 's' }, { readSecrets: none }).intervalMs, HOST_MEMORY_MIN_INTERVAL_MS);
  assert.equal(resolveHostMemoryConfig({ url: 'https://example.com' }, { NANO_AGENTIC_SECRET: 's', NANO_HOST_MEMORY: 'off' }, { readSecrets: none }).enabled, false);
  assert.equal(resolveHostMemoryConfig({ url: 'https://example.com' }, {}, { readSecrets: none }).reason.includes('secret'), true);
  assert.equal(resolveHostMemoryConfig({ url: 'https://example.com' }, {}, { readSecrets: () => ({ NANO_PR_WEBHOOK_SECRET: 'w' }) }).secret, 'w');
  // readSecretsFile() shape: { secrets, exists, error, insecureMode }
  assert.equal(resolveHostMemoryConfig({ url: 'https://example.com' }, {}, { readSecrets: () => ({ secrets: { NANO_AGENTIC_SECRET: 'a' }, exists: true, error: null }) }).secret, 'a');
  assert.equal(hostMemoryIngestUrl('http://example.com'), null, 'plain http only to loopback');
  assert.equal(hostMemoryIngestUrl('http://localhost:3000'), 'http://localhost:3000/app/api/agentic/host-memory');
  assert.equal(hostMemoryIngestUrl('https://u:p@example.com'), null);
  assert.equal(hostMemoryIngestUrl('ftp://example.com'), null);
  assert.equal(hostMemoryIngestUrl('https://example.com/app/api/agentic/host-memory'), 'https://example.com/app/api/agentic/host-memory');
  assert.equal(hostToken('///'), null);
});

function harness({ responses = [], pids = [100] } = {}) {
  let t = Date.UTC(2026, 11, 21, 7, 0, 0);
  const calls = [];
  const logs = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url, init, body: JSON.parse(init.body) });
    const r = responses.shift() ?? { status: 200 };
    if (r.throw) throw new Error('boom');
    return { ok: r.status >= 200 && r.status < 300, status: r.status, json: async () => r.body ?? { accepted: 1, duplicates: 0, rejected: [] } };
  };
  let counter = 0;
  const rep = createHostMemoryReporter({
    config: { url: 'https://example.com/app/api/agentic/host-memory', secret: 'sek', host: 'worker-1', intervalMs: 60_000 },
    listWorkerPids: () => pids, fetchImpl, now: () => t, logger: { warn: (m) => logs.push(m), debug: () => {} },
    readMetrics: async () => ({ totalBytes: 1000, availableBytes: 500, swapUsedBytes: 0, swapInPages: (counter += 10), swapOutPages: 0, pageSize: 4096, pressure: 'normal', pressureSource: 'linux-psi' }),
    readTable: async () => [row(100, 1, 1)],
    setTimer: () => 1, clearTimer: () => {},
  });
  return { rep, calls, logs, advance: (ms) => { t += ms; } };
}

test('reporter: authenticated batch, rates after the first sample, no raw process info', async () => {
  const h = harness();
  await h.rep.tick(); h.advance(60_000); await h.rep.tick();
  assert.equal(h.calls.length, 2);
  assert.equal(h.calls[0].init.headers['x-hook-secret'], 'sek');
  assert.equal(h.calls[0].init.redirect, 'manual');
  const [a] = h.calls[0].body.samples; const [b] = h.calls[1].body.samples;
  conforms(a); conforms(b);
  assert.equal(a.swapInBytesPerSec, null);
  assert.equal(b.swapInBytesPerSec, (10 * 4096) / 60);
  assert.ok(!/"pid"|"pids"|command/.test(JSON.stringify(h.calls.map((c) => c.body))));
});

test('reporter: failed sends back off and retry the buffered samples (no storm)', async () => {
  const h = harness({ responses: [{ status: 503 }, { throw: true }] });
  await h.rep.tick();
  h.advance(1000); await h.rep.tick(); // inside backoff: sample buffered, no POST
  assert.equal(h.calls.length, 1);
  assert.equal(h.rep.stats().buffered, 2);
  h.advance(60_000); await h.rep.tick(); // backoff passed: network error → longer backoff
  assert.equal(h.calls.length, 2);
  h.advance(60_000); await h.rep.tick(); // still backing off (120s)
  assert.equal(h.calls.length, 2);
  h.advance(120_000); await h.rep.tick();
  assert.equal(h.calls.length, 3);
  assert.equal(h.calls[2].body.samples.length, 5, 'stale samples are resent oldest first');
  assert.equal(h.rep.stats().buffered, 0);
});

test('reporter: older/unconfigured Workforce pauses for a long cooldown; 400 drops the batch', async () => {
  const h = harness({ responses: [{ status: 404 }] });
  await h.rep.tick();
  for (let i = 0; i < 30; i++) { h.advance(60_000); await h.rep.tick(); }
  assert.equal(h.calls.length, 1, 'no retry storm within the cooldown');
  assert.equal(h.logs.length, 1);
  const d = harness({ responses: [{ status: 400 }] });
  await d.rep.tick();
  assert.equal(d.rep.stats().buffered, 0);
  assert.equal(d.rep.stats().dropped, 1);
});

test('reporter: buffer is bounded and old samples past retention are not sent', async () => {
  const h = harness({ responses: Array.from({ length: 10 }, () => ({ status: 401 })) });
  await h.rep.tick();
  h.advance(30 * 86_400_000); await h.rep.tick(); // way past the cooldown and retention
  const sent = h.calls.at(-1).body.samples;
  assert.equal(sent.length, 1, 'the 30-day-old sample was dropped before sending');
});

test('reporter teardown: stop clears the timer, flushes bounded, never throws, stops sampling', async () => {
  let cleared = 0;
  const hung = createHostMemoryReporter({
    config: { url: 'https://example.com/x', secret: 's', host: 'h', intervalMs: 60_000 },
    fetchImpl: (_u, init) => new Promise((_r, rej) => init.signal.addEventListener('abort', () => rej(new Error('aborted')))),
    readMetrics: async () => ({}), readTable: async () => null,
    setTimer: () => 7, clearTimer: () => { cleared++; },
  });
  hung.start();
  const tick = hung.tick();
  const t0 = Date.now();
  await hung.stop({ deadlineMs: 50 });
  await tick;
  assert.ok(Date.now() - t0 < 2000);
  assert.equal(cleared, 1);
  const before = hung.stats().samples;
  await hung.tick();
  assert.equal(hung.stats().samples, before, 'no samples after stop');
});

test('overhead: a tick on a large process table stays cheap', async () => {
  const table = [row(1, 0, 1)];
  for (let i = 2; i < 20_000; i++) table.push(row(i, i % 50 === 0 ? 1 : i - 1, 1, i));
  const t0 = performance.now();
  const r = sumWorkerTrees([2, 50, 100, 150], table);
  assert.ok(r.workerTreeRssBytes > 0);
  assert.ok(performance.now() - t0 < 1000);
});
