// Host memory telemetry producer (issue #720; consumer: nano-workforce #1824, contract `hostMemory.v1`).
//
// The supervisor daemon samples the WHOLE host once per tick (never per command): total/available
// memory, the OS pressure level, swap occupancy and swap-in/out activity, and a same-tick sum of the
// RSS of every distinct supervised worker process tree. Samples are POSTed in batches to the
// Workforce ingest route `POST <app>/app/api/agentic/host-memory` with `x-hook-secret`.
//
// Rules this module keeps (see docs/host-memory.md):
//   - a metric the platform cannot read is `null`, never 0 and never omitted;
//   - worker RSS is ONE `ps` table per tick, summed over distinct pids (a pid reachable from two
//     trees counts once); a worker whose tree cannot be measured is counted in `missingWorkerCount`;
//     when the table cannot be read at all, the RSS is null and coverage is unknown (null);
//   - RSS is an estimate: pages shared between processes count once per process;
//   - swap rates come from cumulative page counters (page size known, elapsed time measured); a
//     first sample, a counter reset or a non-positive interval yields null, never a guess;
//   - nothing but the contract fields is ever sent: no commands, paths or pids;
//   - disabled unless an ingest URL is configured explicitly; failures back off (bounded), an older
//     or unconfigured Workforce (401/403/404/405/410) pauses sending for a long cooldown, and no
//     error ever reaches the workers. Advisory only: no scheduling, enforcement or admission change.
import { execFile } from 'node:child_process';
import { readFileSync, realpathSync, statSync } from 'node:fs';
import { isAbsolute, join, relative, resolve as resolvePath, sep } from 'node:path';
import { hostname as osHostname, platform as osPlatform, totalmem } from 'node:os';
import { parsePsTable, treeRssBytes } from '../../lib/memory-limits.mjs';
import { agentRunsRoot, getStateHome } from '../../lib/paths.mjs';
import { defaultSecretsFilePath, readSecretsFile } from '../../lib/secrets-file.mjs';

export const HOST_MEMORY_VERSION = 1;
export const HOST_MEMORY_SOURCE = 'c8ctl-plugin-nano';
export const HOST_MEMORY_PATH = '/app/api/agentic/host-memory';
/** Cadence bounds (the app rejects samples closer than 10 s and suggests 30–60 s). */
export const HOST_MEMORY_DEFAULT_INTERVAL_MS = 60_000;
export const HOST_MEMORY_MIN_INTERVAL_MS = 30_000;
export const HOST_MEMORY_MAX_INTERVAL_MS = 10 * 60_000;
/** The app accepts at most 1000 samples per batch and keeps 30 days. */
export const HOST_MEMORY_BATCH_MAX = 100;
export const HOST_MEMORY_BUFFER_MAX = 1440; // one day at the default cadence
export const HOST_MEMORY_MAX_AGE_MS = 29 * 86_400_000;
export const HOST_MEMORY_BACKOFF_MAX_MS = 30 * 60_000;
/** Pause after the app says the route/secret is not there (older or unconfigured Workforce). */
export const HOST_MEMORY_UNAVAILABLE_COOLDOWN_MS = 60 * 60_000;
export const HOST_MEMORY_POST_TIMEOUT_MS = 15_000;
export const HOST_MEMORY_PROBE_TIMEOUT_MS = 5_000;
/** Env a supervisor service must keep for this feature (the service env is curated). */
export const HOST_MEMORY_ENV_KEYS = ['NANO_HOST_MEMORY', 'NANO_HOST_MEMORY_URL', 'NANO_HOST_MEMORY_INTERVAL_MS', 'NANO_HOST_MEMORY_HOST', 'NANO_HOST_MEMORY_KEY_FILE'];
/**
 * Per-host key (issue #726): issued by an operator on the Workforce side, presented as `x-host-key`.
 * Only a PATH may come from the environment (`NANO_HOST_MEMORY_KEY_FILE`); the key itself never rides
 * an env var, so no child process can inherit it. These names are stripped from every child env.
 */
export const HOST_KEY_HEADER = 'x-host-key';
export const HOST_KEY_ENV_DENY = ['NANO_HOST_MEMORY_KEY', 'NANO_HOST_KEY', 'NANO_HOST_MEMORY_KEY_FILE'];
export const HOST_KEY_ISSUE_HINT = 'an operator must issue one on the Workforce host (`npm run host-key:issue -- <app db> <host>`) and install it in the key file';
export const HOST_KEY_ROTATE_HINT = 'an operator must issue or rotate it (`npm run host-key:issue -- <app db> <host> --rotate`) and install the new key';

/** Default key file: `<stateHome>/host-memory.key` (0600, outside every agent run dir). */
export function defaultHostKeyFile() { return join(getStateHome(), 'host-memory.key'); }

/** Remove every host-key variable from a child env (in place; returns it). */
export function stripHostKeyEnv(env) {
  for (const k of HOST_KEY_ENV_DENY) delete env[k];
  return env;
}

const within = (root, p) => { const r = relative(root, p); return r === '' || (!!r && r !== '..' && !r.startsWith(`..${sep}`) && !r.startsWith('../') && !isAbsolute(r)); };

/**
 * Read this host's key. `keyFile` (preferred) or `inlineKey` (config.json `hostMemory.key`). Returns
 * `{ key, source, warning, error }` — never logs the key. A file readable by group/other gets a
 * warning; a file inside the agent runs root (sandbox-readable job workspaces) is refused.
 */
export function loadHostKey({ keyFile = null, inlineKey = null, readFile = readFileSync, stat = statSync, runsRoot = agentRunsRoot, platform = osPlatform(), realpath = realpathSync } = {}) {
  if (keyFile) {
    const path = resolvePath(String(keyFile));
    let real = path; try { real = realpath(path); } catch { /* checked by the read below */ }
    let root = null; try { root = resolvePath(runsRoot()); } catch { root = null; }
    if (root) {
      let realRoot = root; try { realRoot = realpath(root); } catch { /* not created yet */ }
      if (within(root, path) || within(realRoot, real)) return { key: null, source: 'file', warning: null, error: 'host key file is inside the agent runs directory (readable by agent jobs); move it out' };
    }
    let text;
    try { text = readFile(path, 'utf8'); } catch (err) { return { key: null, source: 'file', warning: null, error: err?.code === 'ENOENT' ? 'no host key file' : `host key file unreadable (${err?.code || 'error'})` }; }
    let warning = null;
    if (platform !== 'win32') {
      try { const m = stat(path).mode; if (m & 0o077) warning = `host key file is readable by other users (mode ${(m & 0o777).toString(8)}); run chmod 600 on it`; } catch { /* best effort */ }
    }
    const key = String(text ?? '').trim();
    return { key: key || null, source: 'file', warning, error: key ? null : 'host key file is empty' };
  }
  const key = String(inlineKey ?? '').trim();
  return { key: key || null, source: key ? 'config' : null, warning: null, error: key ? null : 'no host key configured' };
}

const HOST_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

/** A contract host token from a host name (`My Mac.local` → `My-Mac.local`), or null. */
export function hostToken(name) {
  const t = String(name ?? '').trim().replace(/[^A-Za-z0-9._-]+/g, '-').replace(/^[^A-Za-z0-9]+/, '').slice(0, 128);
  return HOST_RE.test(t) ? t : null;
}

const isLoopback = (h) => h === 'localhost' || h === '127.0.0.1' || h === '[::1]' || h.endsWith('.localhost');

/**
 * Validate the ingest URL (origin check): http(s) only, no credentials in it, plain http only to a
 * loopback host. A bare app origin/prefix gets the ingest path appended. Returns the URL or null.
 */
export function hostMemoryIngestUrl(raw) {
  if (!raw) return null;
  let u;
  try { u = new URL(String(raw)); } catch { return null; }
  if (u.username || u.password) return null;
  if (u.protocol !== 'https:' && !(u.protocol === 'http:' && isLoopback(u.hostname))) return null;
  u.hash = '';
  if (!u.pathname.replace(/\/+$/, '').endsWith(HOST_MEMORY_PATH)) u.pathname = `${u.pathname.replace(/\/+$/, '')}${HOST_MEMORY_PATH}`;
  return u.toString();
}

/**
 * Resolve the producer configuration: config.json `hostMemory` merged with `NANO_HOST_MEMORY_*` env
 * (env wins). Disabled unless a valid URL is configured; `NANO_HOST_MEMORY=off` (or `enabled: false`)
 * always wins. The secret is the agentic ingest secret workers already hold (`NANO_AGENTIC_SECRET`,
 * else `NANO_PR_WEBHOOK_SECRET`, from the env or the secrets file) — never an operator credential.
 */
export function resolveHostMemoryConfig(conf = {}, env = process.env, { readSecrets = () => readSecretsFile(defaultSecretsFilePath()), hostname = osHostname } = {}) {
  const c = conf && typeof conf === 'object' ? conf : {};
  const off = /^(0|off|false|no)$/i.test(String(env.NANO_HOST_MEMORY ?? '')) || c.enabled === false;
  const rawUrl = env.NANO_HOST_MEMORY_URL || c.url || null;
  const url = hostMemoryIngestUrl(rawUrl);
  const n = Number(env.NANO_HOST_MEMORY_INTERVAL_MS ?? c.intervalMs ?? HOST_MEMORY_DEFAULT_INTERVAL_MS);
  const intervalMs = Math.min(HOST_MEMORY_MAX_INTERVAL_MS, Math.max(HOST_MEMORY_MIN_INTERVAL_MS, Number.isFinite(n) ? n : HOST_MEMORY_DEFAULT_INTERVAL_MS));
  const host = hostToken(env.NANO_HOST_MEMORY_HOST || c.host || hostname());
  let secret = env.NANO_AGENTIC_SECRET || env.NANO_PR_WEBHOOK_SECRET || '';
  if (!secret && url && !off) {
    try { const r = readSecrets() || {}; const s = r.secrets && typeof r.secrets === 'object' ? r.secrets : r; secret = s.NANO_AGENTIC_SECRET || s.NANO_PR_WEBHOOK_SECRET || ''; } catch { secret = ''; }
  }
  let reason = null;
  if (off) reason = 'disabled';
  else if (!rawUrl) reason = 'no ingest URL configured';
  else if (!url) reason = 'ingest URL rejected (https, or http to localhost, without credentials)';
  else if (!host) reason = 'host name is not a valid token (set NANO_HOST_MEMORY_HOST)';
  else if (!secret) reason = 'no ingest secret (NANO_AGENTIC_SECRET / NANO_PR_WEBHOOK_SECRET)';
  // #726: the key PATH may come from env/config; an inline key only from config.json (never env).
  const keyFile = env.NANO_HOST_MEMORY_KEY_FILE || c.keyFile || (c.key ? null : defaultHostKeyFileSafe());
  const inlineKey = env.NANO_HOST_MEMORY_KEY_FILE || c.keyFile ? null : (typeof c.key === 'string' ? c.key : null);
  const ignoredEnvKey = !!(env.NANO_HOST_MEMORY_KEY || env.NANO_HOST_KEY);
  return { enabled: reason === null, reason, url, intervalMs, host, secret, keyFile, ignoredEnvKey, loadKey: () => loadHostKey({ keyFile, inlineKey }) };
}

function defaultHostKeyFileSafe() { try { return defaultHostKeyFile(); } catch { return null; } }

// ── platform parsers (pure) ────────────────────────────────────────────────────────────────

const num = (v) => (Number.isFinite(v) && v >= 0 ? v : null);

/** `/proc/meminfo` → bytes (null where a field is absent). */
export function parseMeminfo(text) {
  const kb = (k) => { const m = new RegExp(`^${k}:\\s+(\\d+)\\s*kB`, 'm').exec(String(text ?? '')); return m ? Number(m[1]) * 1024 : null; };
  const total = kb('MemTotal'); const avail = kb('MemAvailable');
  const swapTotal = kb('SwapTotal'); const swapFree = kb('SwapFree');
  return {
    totalBytes: total,
    availableBytes: avail,
    swapUsedBytes: swapTotal != null && swapFree != null ? Math.max(0, swapTotal - swapFree) : null,
  };
}

/** `/proc/vmstat` → cumulative swapped-in/out PAGES (null when absent). */
export function parseVmstat(text) {
  const get = (k) => { const m = new RegExp(`^${k}\\s+(\\d+)`, 'm').exec(String(text ?? '')); return m ? Number(m[1]) : null; };
  return { swapInPages: get('pswpin'), swapOutPages: get('pswpout') };
}

/** Linux PSI `some avg10` → normalised pressure (< 10 normal, < 40 warning, else critical). */
export function parseLinuxPsi(text) {
  const m = /^some\s.*\bavg10=(\d+(?:\.\d+)?)/m.exec(String(text ?? ''));
  if (!m) return null;
  const v = Number(m[1]);
  return v < 10 ? 'normal' : v < 40 ? 'warning' : 'critical';
}

/** macOS `vm_stat` → page size, available bytes (free + inactive + speculative; purgeable pages overlap active/inactive so are not added) and swap page counters. */
export function parseVmStatDarwin(text) {
  const t = String(text ?? '');
  const ps = /page size of (\d+) bytes/.exec(t);
  const pageSize = ps ? Number(ps[1]) : null;
  const get = (label) => { const m = new RegExp(`^${label}:\\s+(\\d+)\\.?`, 'm').exec(t); return m ? Number(m[1]) : null; };
  const free = get('Pages free'); const inactive = get('Pages inactive');
  const spec = get('Pages speculative');
  const availableBytes = pageSize && free != null && inactive != null ? (free + inactive + (spec ?? 0)) * pageSize : null;
  return { pageSize, availableBytes, swapInPages: get('Swapins'), swapOutPages: get('Swapouts') };
}

/** macOS `sysctl -n vm.swapusage` (`total = 2048.00M  used = 1024.50M  free = …`) → used bytes. */
export function parseSwapusageDarwin(text) {
  const m = /used\s*=\s*(\d+(?:\.\d+)?)([KMGT])/i.exec(String(text ?? ''));
  if (!m) return null;
  const mult = { K: 1024, M: 1024 ** 2, G: 1024 ** 3, T: 1024 ** 4 }[m[2].toUpperCase()];
  return Math.round(Number(m[1]) * mult);
}

/** macOS `kern.memorystatus_vm_pressure_level` (1/2/4) → normalised pressure, else null. */
export function darwinPressure(text) {
  return { 1: 'normal', 2: 'warning', 4: 'critical' }[String(text ?? '').trim()] ?? null;
}

/**
 * Swap rates in bytes/s from two cumulative page-counter readings. Null when there is no previous
 * reading, the page size is unknown, the interval is not positive, or a counter went backwards
 * (reboot/reset) — a missing rate is never reported as 0.
 */
export function swapRates(prev, cur, pageSize) {
  const rate = (a, b) => {
    if (!prev || a == null || b == null || !pageSize) return null;
    const dt = (cur.atMs - prev.atMs) / 1000;
    if (!(dt > 0) || b < a) return null;
    return ((b - a) * pageSize) / dt;
  };
  return { swapInBytesPerSec: rate(prev?.swapInPages, cur.swapInPages), swapOutBytesPerSec: rate(prev?.swapOutPages, cur.swapOutPages) };
}

/**
 * Same-tick RSS of the supervised worker trees. `roots` are the live workers' pids (null for a
 * worker without a pid). Each tree is walked in ONE ps table; a pid reached from several trees is
 * counted once. A root missing from the table (it exited between the inventory and the sample) or
 * without a pid is a missing worker. `table === null` (ps failed) → RSS and coverage unknown.
 */
export function sumWorkerTrees(roots, table) {
  const workerCount = roots.length;
  if (!Array.isArray(table)) return { workerTreeRssBytes: null, workerCount, missingWorkerCount: null };
  const byPid = new Map(table.map((p) => [p.pid, p]));
  const counted = new Set();
  let bytes = 0; let missing = 0;
  for (const pid of roots) {
    if (!Number.isInteger(pid) || pid <= 1 || !byPid.has(pid)) { missing++; continue; }
    for (const p of treeRssBytes(pid, table).pids) {
      if (counted.has(p)) continue;
      counted.add(p);
      bytes += byPid.get(p).rssBytes;
    }
  }
  return { workerTreeRssBytes: workerCount > missing || workerCount === 0 ? bytes : null, workerCount, missingWorkerCount: missing };
}

// ── host readers (I/O; injectable) ─────────────────────────────────────────────────────────

const run = (cmd, args, { exec = execFile, timeoutMs = HOST_MEMORY_PROBE_TIMEOUT_MS } = {}) => new Promise((resolve) => {
  try {
    exec(cmd, args, { timeout: timeoutMs, maxBuffer: 16 * 1024 * 1024, env: { PATH: process.env.PATH || '/usr/bin:/bin:/usr/sbin:/sbin', LC_ALL: 'C' } }, (err, stdout) => resolve(err ? null : String(stdout)));
  } catch { resolve(null); }
});

/**
 * Read the host-level metrics for `platform`: `{ totalBytes, availableBytes, swapUsedBytes,
 * swapInPages, swapOutPages, pageSize, pressure, pressureSource }` (null for anything unreadable).
 */
export async function readHostMetrics({ platform = osPlatform(), readFile = readFileSync, exec = execFile, total = totalmem } = {}) {
  const out = { totalBytes: null, availableBytes: null, swapUsedBytes: null, swapInPages: null, swapOutPages: null, pageSize: null, pressure: null, pressureSource: null };
  const tryRead = (p) => { try { return readFile(p, 'utf8'); } catch { return null; } };
  if (platform === 'linux') {
    const mi = parseMeminfo(tryRead('/proc/meminfo'));
    Object.assign(out, mi);
    Object.assign(out, parseVmstat(tryRead('/proc/vmstat')));
    const ps = await run('getconf', ['PAGESIZE'], { exec });
    out.pageSize = num(Number(String(ps ?? '').trim())) || null;
    const pressure = parseLinuxPsi(tryRead('/proc/pressure/memory'));
    if (pressure) { out.pressure = pressure; out.pressureSource = 'linux-psi'; }
  } else if (platform === 'darwin') {
    try { out.totalBytes = num(total()); } catch { /* unknown */ }
    const [vm, swap, level] = await Promise.all([
      run('vm_stat', [], { exec }),
      run('sysctl', ['-n', 'vm.swapusage'], { exec }),
      run('sysctl', ['-n', 'kern.memorystatus_vm_pressure_level'], { exec }),
    ]);
    if (vm != null) {
      const v = parseVmStatDarwin(vm);
      out.pageSize = v.pageSize; out.availableBytes = v.availableBytes;
      out.swapInPages = v.swapInPages; out.swapOutPages = v.swapOutPages;
    }
    out.swapUsedBytes = swap != null ? parseSwapusageDarwin(swap) : null;
    const pressure = darwinPressure(level);
    if (pressure) { out.pressure = pressure; out.pressureSource = 'macos-memory-pressure'; }
  }
  // The contract rejects available > total; drop an inconsistent pair rather than send it.
  if (out.totalBytes != null && out.availableBytes != null && out.availableBytes > out.totalBytes) out.availableBytes = null;
  return out;
}

/** One `ps` table (or null when ps is unavailable/fails). */
export async function readProcessTable({ exec = execFile, now = Date.now } = {}) {
  const text = await run('ps', ['-A', '-o', 'pid=,ppid=,pgid=,rss=,etime='], { exec });
  if (text == null) return null;
  const t = parsePsTable(text, now());
  return t.length ? t : null;
}

const int = (v) => (Number.isFinite(v) && v >= 0 ? Math.round(v) : null);

/** Build one contract sample. Only the contract fields — nothing else can ride along. */
export function buildHostMemorySample({ host, sampledAtMs, metrics, trees, rates }) {
  const pressure = metrics.pressure && metrics.pressureSource ? metrics.pressure : null;
  return {
    version: HOST_MEMORY_VERSION,
    host,
    sampledAt: new Date(sampledAtMs).toISOString(),
    source: HOST_MEMORY_SOURCE,
    totalBytes: int(metrics.totalBytes),
    availableBytes: int(metrics.availableBytes),
    workerTreeRssBytes: int(trees.workerTreeRssBytes),
    workerCount: int(trees.workerCount),
    missingWorkerCount: int(trees.missingWorkerCount),
    swapUsedBytes: int(metrics.swapUsedBytes),
    swapInBytesPerSec: num(rates.swapInBytesPerSec),
    swapOutBytesPerSec: num(rates.swapOutBytesPerSec),
    pressure,
    pressureSource: pressure ? metrics.pressureSource : null,
  };
}

// ── sampler + sender ───────────────────────────────────────────────────────────────────────

/**
 * Per-host sampler. `listWorkerPids()` returns the pids of the supervised workers alive right now
 * (null for one without a pid). `start()` arms an unref'd interval; overlapping ticks are skipped.
 * `stop({ deadlineMs })` clears the timer and makes one bounded flush attempt; it never throws.
 */
export function createHostMemoryReporter({
  config, listWorkerPids = () => [], logger = console, fetchImpl = globalThis.fetch,
  readMetrics = () => readHostMetrics(), readTable = () => readProcessTable(), now = () => Date.now(),
  setTimer = (fn, ms) => { const t = setTimeout(fn, ms); t.unref?.(); return t; }, clearTimer = clearTimeout,
  batchMax = HOST_MEMORY_BATCH_MAX, bufferMax = HOST_MEMORY_BUFFER_MAX, backoffMaxMs = HOST_MEMORY_BACKOFF_MAX_MS,
  cooldownMs = HOST_MEMORY_UNAVAILABLE_COOLDOWN_MS, postTimeoutMs = HOST_MEMORY_POST_TIMEOUT_MS,
} = {}) {
  const buffer = [];
  let prevCounters = null; let timer = null; let ticking = null; let posting = null; let stopped = false;
  let failures = 0; let pausedUntil = 0; let lastSampleMs = 0; let refusedPause = false; // #725: 401/403/404/405/410 cooldown (not a transient backoff)
  const stats = { samples: 0, sent: 0, dropped: 0, failures: 0, lastError: null, hostKey: 'unknown' };
  // #726 per-host key state. The key value lives only in this closure; never logged or sent elsewhere.
  let loadKey = typeof config.loadKey === 'function' ? config.loadKey : () => ({ key: config.key ?? null, error: config.key ? null : 'no host key configured' });
  let hostKey = null; let rejectedKey = null; let authPaused = false;
  let lastKeyNote = null; let last401LogMs = -Infinity; const loggedWarnings = new Set();
  if (config.ignoredEnvKey) logger.warn?.('[host-memory] ignoring a host key in the environment (it would leak into agent processes); put it in the key file');
  /** Re-read the key (file rotation / config reload). A key different from a rejected one resumes sending. */
  const refreshKey = () => {
    let r;
    try { r = loadKey() || {}; } catch { r = { key: null, error: 'host key unreadable' }; }
    if (r.warning && !loggedWarnings.has(r.warning)) { loggedWarnings.add(r.warning); logger.warn?.(`[host-memory] ${r.warning}`); }
    const next = r.key || null;
    if (!next) {
      const note = r.error || 'no host key configured';
      if (lastKeyNote !== note) { lastKeyNote = note; logger.warn?.(`[host-memory] ${note}: samples are kept but not sent; ${HOST_KEY_ISSUE_HINT}`); }
      stats.hostKey = 'missing';
    } else {
      if (next !== hostKey && hostKey !== null) logger.warn?.('[host-memory] host key changed; resending buffered samples');
      lastKeyNote = null;
      stats.hostKey = next === rejectedKey ? 'rejected' : 'loaded';
      if (authPaused && next !== rejectedKey) { authPaused = false; pausedUntil = 0; rejectedKey = null; refusedPause = false; }
    }
    hostKey = next;
    return hostKey;
  };
  const stopCtl = new AbortController();

  const enqueue = (s) => {
    buffer.push(s);
    while (buffer.length > bufferMax) { buffer.shift(); stats.dropped++; }
  };

  /** Take one sample now (never throws). */
  const sampleOnce = async () => {
    const atMs = now();
    let metrics; let table; let pids;
    try { pids = (listWorkerPids() || []).map((p) => (Number.isInteger(p) ? p : null)); } catch { pids = []; }
    try { [metrics, table] = await Promise.all([readMetrics(), readTable()]); } catch { metrics = {}; table = null; }
    metrics = metrics || {};
    const cur = { atMs, swapInPages: metrics.swapInPages ?? null, swapOutPages: metrics.swapOutPages ?? null };
    const rates = swapRates(prevCounters, cur, metrics.pageSize);
    prevCounters = cur;
    const sample = buildHostMemorySample({ host: config.host, sampledAtMs: atMs, metrics, trees: sumWorkerTrees(pids, table), rates });
    stats.samples++;
    lastSampleMs = atMs;
    return sample;
  };

  let inFlight = null; let finalized = false;
  const flush = () => {
    if (posting) return posting;
    if (finalized) return Promise.resolve();
    refreshKey();
    if (!config.url || !fetchImpl || buffer.length === 0 || now() < pausedUntil) return Promise.resolve();
    if (!hostKey) { while (buffer.length > bufferMax) { buffer.shift(); stats.dropped++; } return Promise.resolve(); } // certain to be refused
    // Never send what the app would reject as past retention.
    while (buffer.length && Date.parse(buffer[0].sampledAt) < now() - HOST_MEMORY_MAX_AGE_MS) { buffer.shift(); stats.dropped++; }
    const batch = buffer.splice(0, batchMax);
    if (!batch.length) return Promise.resolve();
    const key = hostKey;
    inFlight = batch;
    posting = (async () => {
      let status = 0;
      try {
        const parts = [stopCtl.signal, AbortSignal.timeout?.(postTimeoutMs)].filter(Boolean);
        const res = await fetchImpl(config.url, {
          method: 'POST',
          headers: { 'content-type': 'application/json', 'x-hook-secret': config.secret, [HOST_KEY_HEADER]: key },
          body: JSON.stringify({ samples: batch }),
          signal: AbortSignal.any ? AbortSignal.any(parts) : parts[parts.length - 1],
          redirect: 'manual', // never forward the secret to an unvalidated redirect target
        });
        status = res.status;
        if (res.ok) {
          stats.sent += batch.length; failures = 0; refusedPause = false;
          inFlight = null; // #725 review: delivered; a stop() during the body read must not count it lost
          const body = await res.json().catch(() => null);
          if (body?.rejected?.length) logger.debug?.(`[host-memory] Workforce rejected ${body.rejected.length} sample(s): ${String(body.rejected[0]?.error ?? '').slice(0, 200)}`);
          return;
        }
      } catch (err) { stats.lastError = err?.name === 'AbortError' ? 'timeout' : 'network error'; }
      if (status === 401) {
        // #726: key missing, wrong or revoked. Keep the samples; resume as soon as a different key is
        // loaded (checked every tick), else retry after the long cooldown. Log at most once per cooldown.
        buffer.unshift(...batch);
        rejectedKey = key; authPaused = true; stats.hostKey = 'rejected'; refusedPause = true;
        pausedUntil = now() + cooldownMs;
        stats.lastError = 'HTTP 401'; stats.failures++;
        if (now() - last401LogMs >= cooldownMs) {
          last401LogMs = now();
          logger.warn?.(`[host-memory] Workforce refused the host key (HTTP 401: missing, wrong or revoked); ${HOST_KEY_ROTATE_HINT}. Samples are kept and resent once a new key is loaded`);
        }
      } else if ([403, 404, 405, 410].includes(status)) {
        // Older Workforce (no route) or no/mismatched secret: keep the samples, pause for a long cooldown.
        buffer.unshift(...batch);
        pausedUntil = now() + cooldownMs; refusedPause = true;
        stats.lastError = `HTTP ${status}`;
        stats.failures++;
        logger.warn?.(`[host-memory] Workforce refused host memory samples (HTTP ${status}: ${status === 401 || status === 403 ? 'secret not accepted' : 'route not available — older Workforce?'}); pausing ${Math.round(cooldownMs / 60000)} min`);
      } else if (status >= 400 && status < 500 && status !== 408 && status !== 429) {
        stats.dropped += batch.length; stats.lastError = `HTTP ${status}`; failures = 0;
        logger.debug?.(`[host-memory] Workforce refused the batch (HTTP ${status}); dropped ${batch.length}`);
      } else {
        buffer.unshift(...batch);
        while (buffer.length > bufferMax) { buffer.shift(); stats.dropped++; }
        failures++; stats.failures++; refusedPause = false; // #725 review: this pause is a transient backoff
        if (status) stats.lastError = `HTTP ${status}`;
        pausedUntil = now() + Math.min(backoffMaxMs, config.intervalMs * 2 ** Math.min(failures - 1, 10));
      }
      while (buffer.length > bufferMax) { buffer.shift(); stats.dropped++; }
    })().finally(() => {
      posting = null; inFlight = null;
      // #725 review: stop() already counted this batch as discarded; a late settle must not requeue it.
      if (finalized && buffer.length) buffer.length = 0;
    });
    return posting;
  };

  const tick = async () => {
    if (stopped || ticking) return;
    ticking = (async () => {
      try {
        enqueue(await sampleOnce());
        await flush();
      } catch { /* never affects the daemon */ }
    })().finally(() => { ticking = null; });
    await ticking;
  };

  const arm = () => {
    if (stopped) return;
    timer = setTimer(() => { timer = null; void tick().finally(arm); }, config.intervalMs);
  };

  return {
    sampleOnce,
    tick,
    flush,
    /**
     * Re-read the key now (config reload); resumes a 401 pause when the key changed. A `loader` (from a
     * freshly resolved config) replaces the startup one, so a changed `hostMemory.key`/`keyFile` is
     * adopted without a restart; the buffer is kept.
     */
    reloadKey(loader) { if (typeof loader === 'function') loadKey = loader; refreshKey(); },
    start() { if (!stopped && !timer) arm(); },
    async stop({ deadlineMs = 3_000 } = {}) {
      stopped = true;
      if (timer) { clearTimer(timer); timer = null; }
      let t = null;
      const deadline = new Promise((r) => { t = setTimeout(() => { stopCtl.abort(); r(); }, Math.max(0, deadlineMs)); });
      // #725: one bounded hand-over flush. A transient backoff (network/5xx) is overridden — this is the
      // last chance before the buffer goes — but a refusal cooldown (401/403/404/405/410) is honoured.
      try {
        await Promise.race([(async () => {
          await ticking; await posting;
          if (now() < pausedUntil && !refusedPause) pausedUntil = 0;
          if (now() >= pausedUntil) await flush();
        })(), deadline]);
      } catch { /* best effort */ }
      clearTimeout(t);
      stopCtl.abort();
      finalized = true;
      // #725 review: a POST still in flight at the deadline holds its batch outside `buffer`; count it too.
      const lost = buffer.length + (inFlight ? inFlight.length : 0);
      buffer.length = 0;
      if (lost) {
        stats.dropped += lost;
        logger.warn?.(`[host-memory] stopping: discarded ${lost} unsent sample(s) (display-only telemetry)`);
      }
    },
    stats: () => ({ ...stats, buffered: buffer.length, pausedUntil, lastSampleMs }),
  };
}

/**
 * #725: adopt a changed `hostMemory` configuration on `supervisor reload` (the documented rollout step)
 * without a daemon restart. Starts the reporter when it was off and is now enabled, stops it when it is
 * now disabled, restarts it when url/host/interval/secret changed, else only re-reads the key.
 * Returns the reporter to keep (or null). Never throws.
 */
export async function reconcileHostMemoryReporter({ current = null, conf, create, logger = console, deadlineMs = 3_000 }) {
  const log = (m) => { try { (logger.warn || logger.log)?.call(logger, m); } catch { /* ignore */ } };
  try {
    if (!conf?.enabled) {
      if (current) { await current.reporter.stop({ deadlineMs }); log(`host memory telemetry stopped on reload: ${conf?.reason || 'disabled'}`); }
      return null;
    }
    const same = current && ['url', 'host', 'intervalMs', 'secret'].every((k) => current.conf?.[k] === conf[k]);
    if (same) { current.reporter.reloadKey(conf.loadKey); return { reporter: current.reporter, conf }; }
    if (current) await current.reporter.stop({ deadlineMs });
    const reporter = create(conf);
    reporter.start();
    log(`host memory telemetry: sampling every ${Math.round(conf.intervalMs / 1000)}s as host '${conf.host}'${current ? ' (configuration changed on reload)' : ' (enabled on reload)'}`);
    return { reporter, conf };
  } catch (err) {
    log(`host memory telemetry reload failed: ${err?.message || err}`);
    return current;
  }
}
