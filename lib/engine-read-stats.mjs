import { AsyncLocalStorage } from 'node:async_hooks';

// Per-route engine read counters (issue #642). The worker and the supervisor
// daemon count the engine reads they issue (and the cache hits that avoid one),
// so a regression in request load shows up as a number in the log.

const counts = new Map();

/** Count one engine read (or a cache hit, with a `:cached` route suffix). */
export function countEngineRead(route, n = 1) {
  counts.set(route, (counts.get(route) || 0) + n);
}

/** A snapshot of the counters: `{ [route]: count }`. */
export function engineReadStats() {
  return Object.fromEntries(counts);
}

export function resetEngineReadStats() {
  counts.clear();
}

/**
 * One log line with the counts since `prev` (a snapshot) over `elapsedMs`, or ''
 * when nothing was read. Each route shows its total and its rate per minute.
 */
export function formatEngineReadStats(prev = {}, elapsedMs = 0, now = engineReadStats()) {
  const parts = [];
  for (const route of Object.keys(now).sort()) {
    const delta = now[route] - (prev[route] || 0);
    if (delta <= 0) continue;
    const perMin = elapsedMs > 0 ? ` (${((delta * 60_000) / elapsedMs).toFixed(1)}/min)` : '';
    parts.push(`${route}=${delta}${perMin}`);
  }
  return parts.length ? `[engine-reads] ${parts.join(', ')}` : '';
}

export const ENGINE_READ_STATS_LOG_MS = 300_000;
let running = false;

/**
 * Log the per-route counts every `intervalMs` (`NANO_ENGINE_READ_STATS_MS`,
 * default 5 min, 0 disables). Returns a stop function. The timer is unref'd.
 * @param {Record<string, any>} [opts]
 */
export function startEngineReadStatsLog({ logger, intervalMs, env = process.env, setTimer = setInterval, clearTimer = clearInterval, now = Date.now } = {}) {
  const raw = env?.NANO_ENGINE_READ_STATS_MS;
  const ms = intervalMs ?? (raw !== undefined && raw !== '' && Number.isFinite(Number(raw)) ? Number(raw) : ENGINE_READ_STATS_LOG_MS);
  if (!(ms > 0) || !logger) return () => {};
  // One log per process: the worker and the supervisor daemon may both start it.
  if (running) return () => {};
  running = true;
  let prev = engineReadStats();
  let last = now();
  const timer = setTimer(() => {
    const snap = engineReadStats();
    const t = now();
    const line = formatEngineReadStats(prev, t - last, snap);
    prev = snap;
    last = t;
    if (line) logger.info?.(line);
  }, ms);
  timer?.unref?.();
  return () => { running = false; clearTimer(timer); };
}

// Cached reads are not engine contact (issue #642 review): a health wrapper runs a
// read inside `trackCachedRead`, and a cache layer that answers without a network
// request calls `markCachedRead()`, so the wrapper records neither a success nor a
// failure for it (a cache hit during an outage must not clear `engine-unreachable`).
const cachedReadScope = new AsyncLocalStorage();

/** Run `fn` and report whether it was answered from a cache: `{ value, cached }`. */
export async function trackCachedRead(fn) {
  const box = { cached: false };
  const value = await cachedReadScope.run(box, fn);
  return { value, cached: box.cached };
}

/** Mark the read in flight (if any is tracked) as answered without engine contact. */
export function markCachedRead() {
  const box = cachedReadScope.getStore();
  if (box) box.cached = true;
}
