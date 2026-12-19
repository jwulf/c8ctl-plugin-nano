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

// A secret NAME as the resolvers accept it (env-var shaped). Anything else — e.g.
// the `repository.authRef` sentinel resolveJobSecrets reports for a blank authRef
// (a malformed envelope, not a secret) — is never watched: it could never
// resolve, so watching it would block the worker forever (#467 review).
const SECRET_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
export function watchableSecretNames(names) {
  return [...new Set((Array.isArray(names) ? names : []).filter((n) => typeof n === 'string' && SECRET_NAME_RE.test(n)))];
}

/**
 * The secrets a worker requires up front. Default GITHUB_TOKEN (the agentic job
 * types clone/push/open PRs — issue #467); `NANO_SECRET_PREFLIGHT_REQUIRE` (comma
 * list) overrides it, and an empty value requires nothing up front (the worker
 * then blocks only on a secret a job actually reported missing).
 */
export function requiredPreflightSecrets(env = process.env) {
  const raw = env.NANO_SECRET_PREFLIGHT_REQUIRE;
  if (raw === undefined) return ['GITHUB_TOKEN'];
  return watchableSecretNames(String(raw).split(',').map((s) => s.trim()));
}

/** Plain one-line blocked reason for status: `missing secret GITHUB_TOKEN (gh not found on PATH)`. */
export function formatBlockedReason(missing, detail) {
  const names = (missing || []).join(', ');
  const d = String(detail ?? '').replace(/[<>]/g, '').replace(/\s+/g, ' ').trim();
  const base = `missing secret ${names}`;
  return (d ? `${base} (${d})` : base).slice(0, 300);
}

/** @param {Record<string, any>} [opts] */
export function createSecretPreflight({
  names = [],
  check,
  // Optional SYNCHRONOUS, cheap check (env/file + cached gh token) run before
  // every activation poll via admit(): `(names) => string[]` of missing names.
  quickCheck = null,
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
  let watched = new Set(watchableSecretNames(names));
  // Names a job needs from env/secrets file only (no gh fallback) — #467 review.
  const strict = new Set();
  let gen = 0; // bumped by reportMissing: an in-flight check older than it is stale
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
    for (const n of watchableSecretNames(missing)) watched.add(n);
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
    const startGen = gen;
    checking = (async () => {
      let res;
      const strictNow = new Set(strict);
      try { res = await check([...watched], strictNow); } catch (err) { res = { missing: [], reason: '', error: err }; }
      if (stopped) return state();
      // Strictness persists while the strict secret is still missing (else the
      // gh fallback would reopen leasing that provisioning still rejects), and is
      // dropped once a strict check resolved it from env/secrets file, so it never
      // sticks to the worker past the failure it came from (#467 review).
      if (startGen === gen && !res?.error) {
        const stillMissing = new Set(Array.isArray(res?.missing) ? res.missing : []);
        for (const n of strictNow) if (!stillMissing.has(n)) strict.delete(n);
      }
      if (startGen !== gen) {
        // A newer missing-secret report landed while this check was in flight: its
        // result may not cover that secret, so never reopen admission from it.
        // Re-check (with the newer watch set) on the short backoff instead.
        schedule(minBackoffMs);
        return state();
      }
      if (res?.error) {
        // A check that THREW proves nothing: keep an existing block (never resume
        // leasing without a successful resolution) and retry on the backoff; an
        // unblocked worker stays open (fail-open, the job path still catches it).
        logger.warn?.(`secret check failed: ${res.error?.message ?? res.error}`);
        if (blocked) {
          schedule(backoff);
          backoff = Math.min(maxBackoffMs, backoff * 2);
        } else {
          schedule(minBackoffMs);
        }
        return state();
      }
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
    reportMissing(missing, detail, { strict: strictNames = [] } = {}) {
      const names = watchableSecretNames(missing);
      if (stopped || !names.length) return;
      for (const n of watchableSecretNames(strictNames)) if (names.includes(n)) strict.add(n);
      missing = names;
      gen += 1;
      backoff = minBackoffMs;
      block(missing, detail);
      schedule(backoff);
      backoff = Math.min(maxBackoffMs, backoff * 2);
    },
    recheck: () => runCheck(),
    /**
     * Pre-activation gate (issue #467: check "before every activation"). Sync and
     * cheap: false while blocked; otherwise runs quickCheck on the watched names
     * and blocks at once (scheduling the full async re-check) if one is missing.
     * A throwing quickCheck admits (the job-path check still catches it).
     */
    admit() {
      if (stopped) return true;
      if (blocked) return false;
      if (typeof quickCheck !== 'function') return true;
      let missing = [];
      try { missing = watchableSecretNames(quickCheck([...watched], new Set(strict))); } catch { return true; }
      if (missing.length === 0) return true;
      gen += 1;
      backoff = minBackoffMs;
      block(missing, 'unresolvable at activation');
      schedule(backoff);
      backoff = Math.min(maxBackoffMs, backoff * 2);
      return false;
    },
    state,
    stop() { stopped = true; if (timer) clearTimer(timer); timer = null; },
  };
}
