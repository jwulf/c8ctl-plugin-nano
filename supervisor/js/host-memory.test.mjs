// Issue #720: host memory telemetry producer (contract hostMemory.v1, nano-workforce #1824).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import {
  HOST_MEMORY_MIN_INTERVAL_MS, buildHostMemorySample, createHostMemoryReporter, darwinPressure, hostMemoryIngestUrl,
  hostToken, parseLinuxPsi, parseMeminfo, parseSwapusageDarwin, parseVmStatDarwin, parseVmstat, readHostMetrics,
  resolveHostMemoryConfig, sumWorkerTrees, swapRates, loadHostKey, stripHostKeyEnv, HOST_KEY_ENV_DENY, reconcileHostMemoryReporter,
} from './host-memory.mjs';
import { chmodSync, mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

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
  assert.deepEqual(parseVmStatDarwin(VM_STAT), { pageSize: 16384, availableBytes: 31000 * 16384, swapInPages: 300, swapOutPages: 700 });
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
  assert.equal(mac.availableBytes, 31000 * 16384);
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

function harness({ responses = [], pids = [100], loadKey = () => ({ key: 'hk-1' }), bufferMax } = {}) {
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
    config: { url: 'https://example.com/app/api/agentic/host-memory', secret: 'sek', host: 'worker-1', intervalMs: 60_000, loadKey: () => loadKey() },
    ...(bufferMax ? { bufferMax } : {}),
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
    config: { url: 'https://example.com/x', secret: 's', host: 'h', intervalMs: 60_000, key: 'k' },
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

test('reporter stop: a POST in flight at the deadline is counted as discarded and never requeued', async () => {
  const warns = [];
  let rejectLate;
  const rep = createHostMemoryReporter({
    config: { url: 'https://example.com/x', secret: 's', host: 'h', intervalMs: 60_000, key: 'k' },
    // ignores the abort: settles only when the test says so (after stop returned)
    fetchImpl: () => new Promise((_r, rej) => { rejectLate = rej; }),
    readMetrics: async () => ({}), readTable: async () => null,
    setTimer: () => 7, clearTimer: () => {},
    logger: { warn: (m) => warns.push(m), debug() {} },
  });
  void rep.tick();
  await new Promise((r) => setTimeout(r, 10));
  await rep.stop({ deadlineMs: 20 });
  assert.equal(rep.stats().dropped, 1);
  assert.ok(warns.some((m) => /discarded 1 unsent/.test(m)));
  rejectLate(new Error('late'));
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(rep.stats().buffered, 0, 'late failure did not requeue into the stopped reporter');
});

test('reporter stop: a delivered batch whose response body is still being read is not counted as lost', async () => {
  const warns = [];
  const rep = createHostMemoryReporter({
    config: { url: 'https://example.com/x', secret: 's', host: 'h', intervalMs: 60_000, key: 'k' },
    fetchImpl: async () => ({ ok: true, status: 200, json: () => new Promise(() => {}) }),
    readMetrics: async () => ({}), readTable: async () => null,
    setTimer: () => 7, clearTimer: () => {},
    logger: { warn: (m) => warns.push(m), debug() {} },
  });
  void rep.tick();
  await new Promise((r) => setTimeout(r, 10));
  await rep.stop({ deadlineMs: 20 });
  assert.equal(rep.stats().sent, 1);
  assert.equal(rep.stats().dropped, 0);
  assert.ok(!warns.some((m) => /discarded/.test(m)));
});

test('overhead: a tick on a large process table stays cheap', async () => {
  const table = [row(1, 0, 1)];
  for (let i = 2; i < 20_000; i++) table.push(row(i, i % 50 === 0 ? 1 : i - 1, 1, i));
  const t0 = performance.now();
  const r = sumWorkerTrees([2, 50, 100, 150], table);
  assert.ok(r.workerTreeRssBytes > 0);
  assert.ok(performance.now() - t0 < 1000);
});

// ── #726: per-host key ─────────────────────────────────────────────────────────────────────

test('host key: x-host-key is sent on every batch and never logged', async () => {
  const h = harness();
  await h.rep.tick(); h.advance(60_000); await h.rep.tick();
  assert.equal(h.calls.length, 2);
  for (const c of h.calls) assert.equal(c.init.headers['x-host-key'], 'hk-1');
  assert.ok(!JSON.stringify(h.calls.map((c) => c.body)).includes('hk-1'), 'key is not in the telemetry body');
  assert.ok(!h.logs.join('\n').includes('hk-1'));
});

test('host key: none configured → one log line, nothing sent, samples buffered (bounded)', async () => {
  const h = harness({ loadKey: () => ({ key: null, error: 'no host key file' }), bufferMax: 3 });
  for (let i = 0; i < 5; i++) { await h.rep.tick(); h.advance(60_000); }
  assert.equal(h.calls.length, 0, 'batches certain to be refused are not sent');
  assert.equal(h.logs.length, 1);
  assert.match(h.logs[0], /operator must issue/);
  assert.equal(h.rep.stats().buffered, 3);
  assert.equal(h.rep.stats().hostKey, 'missing');
});

test('host key: 401 keeps samples; a newly loaded key resends them; log is rate-limited; buffer bounded', async () => {
  let key = 'old';
  const h = harness({ responses: [{ status: 401 }], loadKey: () => ({ key }), bufferMax: 4 });
  await h.rep.tick();
  for (let i = 0; i < 5; i++) { h.advance(60_000); await h.rep.tick(); }
  assert.equal(h.calls.length, 1, 'no resend with the rejected key inside the cooldown');
  assert.equal(h.logs.filter((l) => /HTTP 401/.test(l)).length, 1);
  assert.match(h.logs[0], /rotate/);
  assert.equal(h.rep.stats().buffered, 4, 'buffer stays bounded while refused');
  assert.equal(h.rep.stats().hostKey, 'rejected');
  key = 'new';
  h.advance(60_000); await h.rep.tick();
  assert.equal(h.calls.length, 2);
  assert.equal(h.calls[1].init.headers['x-host-key'], 'new');
  assert.equal(h.calls[1].body.samples.length, 4, 'buffered samples resent');
  assert.equal(h.rep.stats().buffered, 0);
  assert.ok(!h.logs.join('\n').includes('old') && !h.logs.join('\n').includes('new"'));
});

test('host key: reloadKey picks up a rotated key file', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'hk-'));
  const file = join(dir, 'host.key');
  writeFileSync(file, 'first\n', { mode: 0o600 });
  const h = harness({ responses: [{ status: 401 }], loadKey: () => loadHostKey({ keyFile: file, runsRoot: () => join(dir, 'runs') }) });
  await h.rep.tick();
  assert.equal(h.calls[0].init.headers['x-host-key'], 'first');
  writeFileSync(file, 'second\n');
  h.rep.reloadKey();
  await h.rep.flush();
  assert.equal(h.calls.length, 2);
  assert.equal(h.calls[1].init.headers['x-host-key'], 'second');
});

test('loadHostKey: file preferred, insecure mode warned without the key, runs-dir file refused', () => {
  const dir = mkdtempSync(join(tmpdir(), 'hk-'));
  const runs = join(dir, 'runs'); mkdirSync(runs);
  const file = join(dir, 'host.key');
  writeFileSync(file, '  sekrit-key \n'); chmodSync(file, 0o644);
  const r = loadHostKey({ keyFile: file, inlineKey: 'inline', runsRoot: () => runs, platform: 'linux' });
  assert.equal(r.key, 'sekrit-key');
  assert.match(r.warning, /readable by other users/);
  assert.ok(!r.warning.includes('sekrit'));
  chmodSync(file, 0o600);
  assert.equal(loadHostKey({ keyFile: file, runsRoot: () => runs, platform: 'linux' }).warning, null);
  assert.equal(loadHostKey({ inlineKey: 'inline', runsRoot: () => runs }).key, 'inline');
  assert.equal(loadHostKey({ keyFile: join(dir, 'missing'), runsRoot: () => runs }).key, null);
  const inRuns = join(runs, 'host.key'); writeFileSync(inRuns, 'x', { mode: 0o600 });
  const refused = loadHostKey({ keyFile: inRuns, runsRoot: () => runs });
  assert.equal(refused.key, null);
  assert.match(refused.error, /agent runs directory/);
});

test('config: key only from a file path or config.json; an env key is ignored', () => {
  const none = () => ({});
  const c = resolveHostMemoryConfig({ url: 'https://example.com' }, { NANO_AGENTIC_SECRET: 's', NANO_HOST_MEMORY_KEY: 'envkey', NANO_HOST_MEMORY_KEY_FILE: '/nonexistent/k' }, { readSecrets: none });
  assert.equal(c.ignoredEnvKey, true);
  assert.equal(c.keyFile, '/nonexistent/k');
  assert.equal(c.loadKey().key, null, 'the env key value is never used');
  assert.ok(!JSON.stringify(c).includes('envkey'));
  const inline = resolveHostMemoryConfig({ url: 'https://example.com', key: 'cfgkey' }, { NANO_AGENTIC_SECRET: 's' }, { readSecrets: none });
  assert.equal(inline.loadKey().key, 'cfgkey');
});

test('agent child processes get neither the key nor its file', async () => {
  // The daemon spawns every worker with stripHostKeyEnv({ ...process.env, … }) (supervisor/js/daemon.mjs).
  const daemonSrc = readFileSync(new URL('./daemon.mjs', import.meta.url), 'utf8');
  assert.match(daemonSrc, /const childEnv = \{ \.\.\.process\.env[^\n]*\n(?:\s*\/\/[^\n]*\n)*\s*stripHostKeyEnv\(childEnv\);/);
  const env = { PATH: '/bin', NANO_HOST_MEMORY_KEY: 'k', NANO_HOST_KEY: 'k', NANO_HOST_MEMORY_KEY_FILE: '/x/host.key', OTHER: '1' };
  stripHostKeyEnv(env);
  for (const k of HOST_KEY_ENV_DENY) assert.equal(env[k], undefined);
  assert.equal(env.OTHER, '1');
  // A real child spawned with that env sees no key variable.
  const { execFileSync } = await import('node:child_process');
  const out = execFileSync(process.execPath, ['-e', 'process.stdout.write(JSON.stringify(Object.keys(process.env).filter((k) => /HOST_(MEMORY_)?KEY/.test(k))))'], { env });
  assert.equal(String(out), '[]');
  // The key file must not live where agent jobs can read it: it is refused inside the runs root,
  // and the default lives at the state-home root, outside it, created 0600 by the operator.
  const dir = mkdtempSync(join(tmpdir(), 'hk-'));
  const runs = join(dir, 'agent-runs', 'run-1', 'nested'); mkdirSync(runs, { recursive: true });
  const f = join(runs, 'k'); writeFileSync(f, 'v', { mode: 0o600 });
  assert.equal(loadHostKey({ keyFile: f, runsRoot: () => join(dir, 'agent-runs') }).key, null);
});

test('loadHostKey: a runs-dir descendant named with a `..` prefix is still refused; a sibling is not', () => {
  const dir = mkdtempSync(join(tmpdir(), 'hk-'));
  const runs = join(dir, 'runs'); mkdirSync(join(runs, '..keys'), { recursive: true });
  const inside = join(runs, '..keys', 'host.key'); writeFileSync(inside, 'k\n', { mode: 0o600 });
  const r = loadHostKey({ keyFile: inside, runsRoot: () => runs, platform: 'linux' });
  assert.equal(r.key, null); assert.match(r.error, /inside the agent runs/);
  const outside = join(dir, 'host.key'); writeFileSync(outside, 'k\n', { mode: 0o600 });
  assert.equal(loadHostKey({ keyFile: outside, runsRoot: () => runs, platform: 'linux' }).key, 'k');
});

test('host key: reloadKey(loader) adopts a changed key configuration without dropping the buffer', async () => {
  const h = harness({ responses: [{ status: 401 }], loadKey: () => ({ key: 'old' }) });
  await h.rep.tick();
  assert.equal(h.calls[0].init.headers['x-host-key'], 'old');
  h.rep.reloadKey(() => ({ key: 'fresh' }));
  await h.rep.flush();
  assert.equal(h.calls.length, 2);
  assert.equal(h.calls[1].init.headers['x-host-key'], 'fresh');
  assert.ok(h.calls[1].body.samples.length >= 1, 'buffered samples resent');
});

// Issue #725: rollout paths.
test('#725 auth failure (403): backs off and reports once, keeps the producer alive, resumes after the cooldown', async () => {
  const h = harness({ responses: [{ status: 403 }] });
  await h.rep.tick();
  for (let i = 0; i < 30; i++) { h.advance(60_000); await h.rep.tick(); }
  assert.equal(h.calls.length, 1, 'no spin within the cooldown');
  assert.equal(h.logs.filter((l) => l.includes('HTTP 403')).length, 1, 'reported once');
  assert.equal(h.rep.stats().lastError, 'HTTP 403');
  assert.equal(h.rep.stats().buffered, 31, 'samples kept, not silently dropped');
  h.advance(31 * 60_000); await h.rep.tick();
  assert.equal(h.calls.length, 2, 'producer still running after the cooldown');
  assert.equal(h.rep.stats().buffered, 0);
  assert.ok(h.rep.stats().samples >= 32);
});

test('#725 handover: stop flushes buffered samples despite a transient backoff, but not during a refusal cooldown', async () => {
  const h = harness({ responses: [{ status: 503 }] });
  await h.rep.tick(); h.advance(1000); await h.rep.tick();
  assert.equal(h.rep.stats().buffered, 2);
  await h.rep.stop({ deadlineMs: 1000 });
  assert.equal(h.calls.length, 2);
  assert.equal(h.calls[1].body.samples.length, 2, 'buffered samples handed over to Workforce');
  assert.equal(h.rep.stats().dropped, 0);
  const r = harness({ responses: [{ status: 404 }] });
  await r.rep.tick();
  await r.rep.stop({ deadlineMs: 1000 });
  assert.equal(r.calls.length, 1, 'refusal cooldown honoured at stop');
  assert.equal(r.rep.stats().dropped, 1);
  assert.ok(r.logs.some((l) => /discarded 1 unsent sample/.test(l)), 'loss is reported');
});

test('#725 review: a transient failure after an expired refusal cooldown is a backoff, flushed at stop', async () => {
  const h = harness({ responses: [{ status: 403 }, { status: 503 }] });
  await h.rep.tick();
  h.advance(61 * 60_000); await h.rep.tick();
  assert.equal(h.calls.length, 2, 'retried after the cooldown and hit a 503');
  await h.rep.stop({ deadlineMs: 1000 });
  assert.equal(h.calls.length, 3, 'stop overrides the transient backoff (stale refusal flag cleared)');
  assert.equal(h.rep.stats().dropped, 0);
});

test('#725 reload: enables a reporter that was off, restarts on a changed config, stops when disabled', async () => {
  const made = [];
  const create = (conf) => { const r = { conf, started: 0, stopped: 0, keys: 0, start() { this.started++; }, async stop() { this.stopped++; }, reloadKey() { this.keys++; } }; made.push(r); return r; };
  const logs = []; const logger = { warn: (m) => logs.push(m) };
  const conf = { enabled: true, url: 'https://example.com/x', host: 'h', intervalMs: 60_000, secret: 's', loadKey: () => ({ key: 'k' }) };
  assert.equal(await reconcileHostMemoryReporter({ current: null, conf: { enabled: false, reason: 'no ingest URL configured' }, create, logger }), null);
  const a = await reconcileHostMemoryReporter({ current: null, conf, create, logger });
  assert.equal(made.length, 1); assert.equal(a.reporter.started, 1);
  assert.ok(logs.some((l) => l.includes('enabled on reload')));
  const b = await reconcileHostMemoryReporter({ current: a, conf: { ...conf }, create, logger });
  assert.equal(b.reporter, a.reporter); assert.equal(a.reporter.keys, 1, 'unchanged config only re-reads the key');
  const c = await reconcileHostMemoryReporter({ current: b, conf: { ...conf, intervalMs: 120_000 }, create, logger });
  assert.equal(made.length, 2); assert.equal(a.reporter.stopped, 1); assert.equal(c.reporter.started, 1);
  assert.equal(await reconcileHostMemoryReporter({ current: c, conf: { enabled: false, reason: 'disabled' }, create, logger }), null);
  assert.equal(c.reporter.stopped, 1);
  const broken = await reconcileHostMemoryReporter({ current: c, conf, create: () => { throw new Error('x'); }, logger });
  assert.equal(broken, c, 'never throws');
});
