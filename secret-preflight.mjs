// Secret preflight (issue #467): a worker whose required secrets do not resolve
// must not lease jobs it can only fail. While blocked it quiesces its activation
// loop (no activateJobs), reports the reason on its activity marker, and
// re-checks on a backoff so it recovers on its own once the secret appears.
//
// Pure-ish and injectable: `check(names)` resolves to `{ missing: string[],
// reason: string }`; `setPaused(on)` toggles the activation gate; `isDraining()`
// lets a graceful drain keep the gate shut; `onChange(state)` republishes status.

export const PREFLIGHT_MIN_BACKOFF_MS = 5_000;
export const PREFLIGHT_MAX_BACKOFF_MS = 120_000;
// While NOT blocked, re-check this often so a secret that disappears (gh logged
// out, secrets file removed) stops leasing before the next job is failed.
export const PREFLIGHT_HEALTHY_INTERVAL_MS = 60_000;

export function secretPreflightEnabled(env = process.env) {
  const v = String(env.NANO_SECRET_PREFLIGHT ?? '').trim().toLowerCase();
  return !(v === 'off' || v === '0' || v === 'false');
}

/** Plain one-line blocked reason for status: `missing secret GITHUB_TOKEN (gh not found on PATH)`. */
export function formatBlockedReason(missing, detail) {
  const names = (missing || []).join(', ');
  const d = String(detail ?? '').replace(/[<>]/g, '').replace(/\s+/g, ' ').trim();
  const base = `missing secret ${names}`;
  return (d ? `${base} (${d})` : base).slice(0, 300);
}

export function createSecretPreflight({
  names = [],
  check,
  setPaused,
  isDraining = () => false,
  onChange = () => {},
  logger = console,
  minBackoffMs = PREFLIGHT_MIN_BACKOFF_MS,
  maxBackoffMs = PREFLIGHT_MAX_BACKOFF_MS,
  healthyIntervalMs = PREFLIGHT_HEALTHY_INTERVAL_MS,
  setTimer = setTimeout,
  clearTimer = clearTimeout,
  now = Date.now,
} = {}) {
  let watched = new Set(names.filter(Boolean));
  let blocked = null; // { reason, missing, sinceMs }
  let backoff = minBackoffMs;
  let timer = null;
  let stopped = false;
  let checking = null;

  const schedule = (ms) => {
    if (stopped) return;
    if (timer) clearTimer(timer);
    timer = setTimer(() => { timer = null; void runCheck(); }, ms);
    if (timer && typeof timer.unref === 'function') timer.unref();
  };

  const block = (missing, detail) => {
    for (const n of missing) watched.add(n);
    const reason = formatBlockedReason(missing, detail);
    const was = blocked;
    blocked = { reason, missing: [...missing], sinceMs: was ? was.sinceMs : now() };
    try { setPaused(true); } catch { /* best effort */ }
    if (!was || was.reason !== reason) {
      logger.warn?.(`blocked: ${reason} — not leasing jobs; re-checking in ${Math.round(backoff / 1000)}s`);
      try { onChange(state()); } catch { /* best effort */ }
    }
  };

  const unblock = () => {
    if (!blocked) return;
    blocked = null;
    backoff = minBackoffMs;
    if (!isDraining()) { try { setPaused(false); } catch { /* best effort */ } }
    logger.info?.('secrets resolved — resuming job leasing');
    try { onChange(state()); } catch { /* best effort */ }
  };

  async function runCheck() {
    if (stopped) return state();
    if (checking) return checking;
    checking = (async () => {
      let res;
      try { res = await check([...watched]); } catch (err) { res = { missing: [], reason: '', error: err }; }
      if (stopped) return state();
      const missing = Array.isArray(res?.missing) ? res.missing : [];
      if (missing.length > 0) {
        block(missing, res.reason);
        schedule(backoff);
        backoff = Math.min(maxBackoffMs, backoff * 2);
      } else {
        unblock();
        schedule(healthyIntervalMs);
      }
      return state();
    })();
    try { return await checking; } finally { checking = null; }
  }

  function state() {
    return blocked ? { blocked: true, reason: blocked.reason, missing: [...blocked.missing], sinceMs: blocked.sinceMs } : { blocked: false };
  }

  return {
    /** Run the startup check (gates leasing BEFORE the first activation). */
    start: () => runCheck(),
    /** A job just failed for missing secrets: block now and re-check on backoff. */
    reportMissing(missing, detail) {
      if (stopped || !missing?.length) return;
      backoff = minBackoffMs;
      block(missing, detail);
      schedule(backoff);
      backoff = Math.min(maxBackoffMs, backoff * 2);
    },
    recheck: () => runCheck(),
    state,
    stop() { stopped = true; if (timer) clearTimer(timer); timer = null; },
  };
}
