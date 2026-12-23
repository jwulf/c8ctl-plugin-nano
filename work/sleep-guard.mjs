// Issue #735: on macOS, hold a `caffeinate -i -w <worker pid>` power assertion
// while this worker has at least one job in flight, so idle sleep cannot stop
// the worker from renewing its job locks. Released when the worker goes idle or
// shuts down; `-w` makes caffeinate exit with the worker if it dies first.
// `-i` prevents idle sleep only: closing the lid (clamshell sleep) still sleeps.
// If caffeinate exits or fails while jobs are still in flight, it is re-taken
// after a backoff (cancelled when the worker goes idle or shuts down).
// Issue #739: when the last job ends, the assertion lingers `lingerMs` before it
// is released, so the window after the runner settles (job completion call still
// in flight) and back-to-back jobs stay covered without respawning caffeinate.
// The extra awake time is bounded by `lingerMs`; shutdown releases at once.
// No-op on every other platform. `NANO_SLEEP_GUARD=off` disables it.
import { spawn as nodeSpawn } from 'node:child_process';

// Absolute path: a LaunchAgent's PATH may not include /usr/bin.
export const CAFFEINATE_PATH = '/usr/bin/caffeinate';

export const SLEEP_GUARD_RETRY_BASE_MS = 5_000;
export const SLEEP_GUARD_RETRY_MAX_MS = 300_000;
/** #739: how long the assertion outlives the last job (work-command default). */
export const SLEEP_GUARD_LINGER_MS = 30_000;

export function createSleepGuard({
  platform = process.platform,
  env = process.env,
  pid = process.pid,
  spawn = nodeSpawn,
  log = (/** @type {string} */ _msg) => {},
  setTimer = setTimeout,
  clearTimer = clearTimeout,
  retryBaseMs = SLEEP_GUARD_RETRY_BASE_MS,
  retryMaxMs = SLEEP_GUARD_RETRY_MAX_MS,
  lingerMs = 0,
} = {}) {
  const enabled = platform === 'darwin' && String(env.NANO_SLEEP_GUARD ?? '').toLowerCase() !== 'off';
  let child = null;
  let exitHook = null;
  let active = 0;
  let retryTimer = null;
  let failures = 0;
  let disposed = false;
  let lingerTimer = null;
  const cancelLinger = () => { if (lingerTimer) { clearTimer(lingerTimer); lingerTimer = null; } };
  const cancelRetry = () => { if (retryTimer) { clearTimer(retryTimer); retryTimer = null; } };
  const scheduleRetry = () => {
    if (disposed || active <= 0 || retryTimer || child) return;
    const delay = Math.min(retryMaxMs, retryBaseMs * 2 ** Math.min(failures, 16));
    failures += 1;
    log(`[sleep-guard] caffeinate gone while ${active} job(s) in flight; retrying in ${delay}ms`);
    retryTimer = setTimer(() => { retryTimer = null; if (!disposed && active > 0 && !child) take(); }, delay);
    retryTimer?.unref?.();
  };
  const lost = (c) => { if (child !== c) return; child = null; scheduleRetry(); };
  const take = () => {
    try {
      const c = spawn(CAFFEINATE_PATH, ['-i', '-w', String(pid)], { stdio: 'ignore', detached: false });
      c.on?.('error', (e) => { log(`[sleep-guard] caffeinate failed: ${e?.message ?? e}`); lost(c); });
      c.on?.('exit', () => lost(c));
      c.unref?.();
      if (c.pid == null) { scheduleRetry(); return; } // failed to start; 'error' follows asynchronously
      child = c;
      if (!exitHook) { exitHook = () => release('worker exit'); process.once('exit', exitHook); }
      log(`[sleep-guard] idle-sleep assertion taken (caffeinate pid ${c.pid})`);
    } catch (e) {
      log(`[sleep-guard] could not start caffeinate: ${e?.message ?? e}`);
      scheduleRetry();
    }
  };
  const release = (reason = 'idle') => {
    cancelLinger();
    cancelRetry();
    failures = 0;
    if (!child) return;
    const c = child;
    child = null;
    try { c.kill('SIGTERM'); } catch { /* already gone */ }
    log(`[sleep-guard] idle-sleep assertion released (${reason})`);
  };
  return {
    enabled,
    /** Reconcile with the number of jobs currently in flight. */
    sync(activeCount) {
      if (!enabled || disposed) return;
      active = activeCount;
      if (activeCount > 0) { cancelLinger(); if (!child && !retryTimer) take(); return; }
      if (!(lingerMs > 0) || !child) { release('idle'); return; }
      cancelRetry();
      if (lingerTimer) return;
      lingerTimer = setTimer(() => { lingerTimer = null; if (active <= 0) release('idle'); }, lingerMs);
      lingerTimer?.unref?.();
    },
    release(reason = 'shutdown') {
      active = 0;
      release(reason);
      if (exitHook) { process.removeListener('exit', exitHook); exitHook = null; }
    },
    /** Release for good: no later sync() can re-take the assertion. */
    dispose(reason = 'worker exit') {
      disposed = true;
      this.release(reason);
    },
    get disposed() { return disposed; },
    get held() { return child !== null; },
    get retryPending() { return retryTimer !== null; },
    get lingering() { return lingerTimer !== null; },
  };
}

/**
 * #735 review: hold one count for a whole runner activation. onDelta(+1) now, and
 * onDelta(-1) exactly once when `promise` settles (either way) or `signal` aborts
 * (lock lost / force stop: the job is no longer ours, so a pending settlement must
 * not keep the host awake). Retries inside the activation (e.g. a provisioning
 * failure report) never drop the count between attempts. Returns `promise`
 * unchanged so rejections keep their path. `start` may be the promise or a
 * function returning it; a function runs after the count is taken.
 */
export function trackActivation(start, signal, onDelta) {
  let released = false;
  const release = () => {
    if (released) return;
    released = true;
    if (signal) signal.removeEventListener('abort', release);
    onDelta(-1);
  };
  onDelta(1);
  if (signal?.aborted) release();
  else if (signal) signal.addEventListener('abort', release, { once: true });
  // `start` may be a function so the count is held BEFORE the runner's synchronous
  // setup runs (#735 review); a synchronous throw becomes a rejection and releases.
  let promise;
  try { promise = typeof start === 'function' ? start() : start; } catch (err) { promise = Promise.reject(err); }
  Promise.resolve(promise).then(release, release);
  return promise;
}
