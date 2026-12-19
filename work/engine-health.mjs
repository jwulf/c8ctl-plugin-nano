// Engine reachability as a first-class worker health state (issue #543).
//
// A worker whose engine endpoint is unreachable used to stay `running … idle`
// forever, logging one `activation error … retrying` line per job type every 30s.
// This module tracks activation outcomes and flips the worker to
// `engine-unreachable` after N consecutive failed activations OR no successful
// poll for a set time, back to `reachable` on the next success. It owns:
//
//   - `createEngineHealth`         the pure state machine (injectable clock);
//   - `wrapRawEngineForHealth`     feeds it from the raw engine client's `activate`;
//   - `filterActivationNoise`      collapses the per-type activation errors while down;
//   - `createUnreachableHook`      the optional, rate-limited recovery command;
//   - `decorateConnectWithHealth`  carries the state on the agentic presence capability.
//
// Raw JS, no imports from the entry (lib/work layering).

import { spawn as nodeSpawn } from 'node:child_process';
import { trackCachedRead } from '../lib/engine-read-stats.mjs';
import { findHttpStatus } from '../lib/http-auth-status.mjs';

export const ENGINE_UNREACHABLE_DEFAULT_FAILURES = 5;
export const ENGINE_UNREACHABLE_DEFAULT_MS = 180_000;
export const ENGINE_HOOK_DEFAULT_MIN_INTERVAL_MS = 300_000;
// #502: a structured 401/403 is not "unreachable" — the engine answered and
// rejected the credential. Flip to `auth-rejected` after this many consecutive
// rejected polls, or once rejections have lasted this long.
export const ENGINE_AUTH_REJECTED_DEFAULT_FAILURES = 3;
export const ENGINE_AUTH_REJECTED_DEFAULT_MS = 60_000;
export const ENGINE_HOOK_TIMEOUT_MS = 120_000;

const posInt = (v) => {
  const n = Number(v);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : null;
};

/**
 * Resolve the thresholds + hook from (in precedence order) the `nano work` flag,
 * the env, then the profile's `engine` block.
 * @returns {{ failures: number, afterMs: number, hook: string|null, hookMinIntervalMs: number, authFailures: number, authAfterMs: number }}
 */
export function resolveEngineHealthConfig({ profile = {}, flags = {}, env = process.env } = {}) {
  const pe = profile && typeof profile.engine === 'object' && profile.engine ? profile.engine : {};
  const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : null);
  return {
    failures: posInt(env.NANO_ENGINE_UNREACHABLE_FAILURES) ?? posInt(pe.unreachableFailures) ?? ENGINE_UNREACHABLE_DEFAULT_FAILURES,
    afterMs: posInt(env.NANO_ENGINE_UNREACHABLE_MS) ?? posInt(pe.unreachableAfterMs) ?? ENGINE_UNREACHABLE_DEFAULT_MS,
    hook: str(flags?.['on-engine-unreachable']) ?? str(env.NANO_ENGINE_UNREACHABLE_HOOK) ?? str(pe.unreachableHook),
    hookMinIntervalMs: posInt(env.NANO_ENGINE_UNREACHABLE_HOOK_INTERVAL_MS) ?? posInt(pe.unreachableHookIntervalMs) ?? ENGINE_HOOK_DEFAULT_MIN_INTERVAL_MS,
    authFailures: posInt(env.NANO_ENGINE_AUTH_REJECTED_FAILURES) ?? posInt(pe.authRejectedFailures) ?? ENGINE_AUTH_REJECTED_DEFAULT_FAILURES,
    authAfterMs: posInt(env.NANO_ENGINE_AUTH_REJECTED_MS) ?? posInt(pe.authRejectedAfterMs) ?? ENGINE_AUTH_REJECTED_DEFAULT_MS,
  };
}

/**
 * #502: the HTTP status of a structured engine auth rejection (401/403), else null.
 * Delegates to the shared classifier (`findHttpStatus`): the FIRST structured
 * status in the bounded cause chain decides, so an outer 503 wrapping a 401
 * cause is an outage and `response.statusCode: 401` is an auth rejection.
 * Never a message regex: a transport error mentioning "401" must not count.
 */
export function engineAuthStatus(err) {
  const n = findHttpStatus(err);
  return n === 401 || n === 403 ? n : null;
}

const errMessage = (err) => String(err?.message ?? err ?? 'unknown error').replace(/[<>]/g, '').slice(0, 300);

/**
 * The reachability state machine. `check()` re-evaluates the time threshold
 * (call it from a timer: a hung poll produces no outcome to react to).
 * `onTransition(state, previous)` fires once per change.
 */
export function createEngineHealth({ failures = ENGINE_UNREACHABLE_DEFAULT_FAILURES, afterMs = ENGINE_UNREACHABLE_DEFAULT_MS, now = Date.now, onTransition = null, pendingAuthRecovery = false, onAuthRecovered = null, requestTimeoutMs = 0, authFailures = ENGINE_AUTH_REJECTED_DEFAULT_FAILURES, authAfterMs = ENGINE_AUTH_REJECTED_DEFAULT_MS } = {}) {
  // A pending request is only "stalled" once it outlives BOTH afterMs and its own
  // long-poll request timeout (plus slack): a healthy idle long poll may legitimately
  // stay pending for the whole --poll-timeout.
  const rt = Number(requestTimeoutMs);
  const stallMs = Math.max(afterMs, Number.isFinite(rt) && rt > 0 ? rt + Math.max(30_000, Math.floor(rt / 2)) : 0);
  const startedAt = now();
  let status = 'reachable';
  let sinceMs = startedAt;
  let consecutiveFailures = 0;
  let lastSuccessAt = null;
  let lastError = null;
  let lastFailureAt = null;
  let streakStartAt = null;
  // #502: consecutive structured 401/403 rejections (the engine answered).
  let consecutiveAuthFailures = 0;
  let authStreakStartAt = null;
  let authStatus = null;
  // In-flight attempts (start times): a poll that hangs before it fails never
  // calls recordFailure, so check() also flags an attempt pending > afterMs.
  const pending = new Map();
  let nextAttempt = 0;
  // Discovery (reconcile reader) outcomes only stand in for activation health
  // until the worker has activation targets: once an activation has been
  // attempted, a healthy discovery endpoint must not mask failing activations.
  let activationSeen = false;
  const isDiscovery = (opts) => opts?.source === 'discovery';
  const listeners = [];
  if (typeof onTransition === 'function') listeners.push(onTransition);
  // Lifecycle: once disposed (worker shutdown), every late outcome is ignored and
  // no listener (hence no recovery hook) ever fires again.
  let disposed = false;
  // Debounce: a stalled request only flips the state when it is seen stalled on
  // two consecutive check() ticks, so one slow probe cannot trigger recovery.
  let stallStreak = 0;

  const snapshot = () => ({ state: status, sinceMs, consecutiveFailures, lastSuccessAt, lastError, failures, afterMs, authStatus, consecutiveAuthFailures });
  const set = (next) => {
    if (disposed || next === status) return;
    const prev = snapshot();
    status = next;
    sinceMs = now();
    const cur = snapshot();
    for (const fn of listeners) {
      try { fn(cur, prev); } catch { /* a listener never breaks the poll loop */ }
    }
  };
  const check = () => {
    if (disposed || status === 'unreachable') return snapshot();
    // #502: rejections are counted, not timed out by the stall/failure rules below
    // (those count only non-auth failures); re-check the auth time threshold here.
    if (consecutiveAuthFailures > 0 && status !== 'auth-rejected' && now() - authStreakStartAt >= authAfterMs) { set('auth-rejected'); return snapshot(); }
    // Auth-rejected stays put unless non-auth failures (an outage) now apply:
    // those still flow into the unreachable thresholds below.
    if (status === 'auth-rejected' && consecutiveFailures === 0 && pending.size === 0) return snapshot();
    // Time threshold applies only while failures are actually observed: a worker
    // that is merely idle (successful empty long polls) is never flagged.
    // Measured from the first failure of the CURRENT streak (no success since),
    // so a fail → success → fail sequence never inherits the earlier failure's age.
    const base = streakStartAt ?? lastSuccessAt ?? startedAt;
    const t = now();
    let stalled = false;
    for (const at of pending.values()) if (t - at >= stallMs) { stalled = true; break; }
    stallStreak = stalled ? stallStreak + 1 : 0;
    const stallConfirmed = stallStreak >= 2;
    if (stallConfirmed && !lastError) lastError = `engine request pending for over ${Math.round(stallMs / 1000)}s`;
    if (consecutiveFailures >= failures || (consecutiveFailures > 0 && t - base >= afterMs) || stallConfirmed) set('unreachable');
    return snapshot();
  };
  return {
    recordSuccess(opts) {
      if (disposed) return;
      // ANY successful probe (activation or discovery) proves the engine answers:
      // it resets the failure streak and the stall debounce, so recovery can only
      // fire after N consecutive failures with no success in between.
      const discovery = isDiscovery(opts);
      if (!discovery) activationSeen = true;
      // #502: a worker respawned after a profile-change drain carries the previous
      // process's auth-rejected state; its first successful ACTIVATION is the recovery.
      if (!discovery && pendingAuthRecovery) {
        pendingAuthRecovery = false;
        // When this worker itself is auth-rejected, set('reachable') below reports the
        // recovery through onTransition; tell the hook so it does not log it twice.
        try { onAuthRecovered?.({ reportedByTransition: status === 'auth-rejected' }); } catch { /* best effort */ }
      }
      consecutiveFailures = 0;
      streakStartAt = null;
      stallStreak = 0;
      lastSuccessAt = now();
      // #502: once activations run, only a successful ACTIVATION proves the
      // credential is accepted; a discovery read (maybe another endpoint or
      // credential) must not clear an activation auth rejection.
      if (discovery && activationSeen && (consecutiveAuthFailures > 0 || status === 'auth-rejected')) return;
      consecutiveAuthFailures = 0;
      authStreakStartAt = null;
      authStatus = null;
      lastError = null;
      set('reachable');
    },
    recordFailure(err, opts) {
      if (disposed) return;
      if (isDiscovery(opts)) { if (activationSeen) return; } else activationSeen = true;
      const auth = engineAuthStatus(err);
      if (auth) {
        // The engine answered: reachability is fine, the credential is not.
        consecutiveFailures = 0;
        streakStartAt = null;
        stallStreak = 0;
        consecutiveAuthFailures += 1;
        authStatus = auth;
        const t = now();
        lastFailureAt = t;
        if (authStreakStartAt == null) authStreakStartAt = t;
        lastError = errMessage(err);
        if (consecutiveAuthFailures >= authFailures || t - authStreakStartAt >= authAfterMs || status === 'unreachable') set('auth-rejected');
        return;
      }
      // A non-auth failure ends a rejection streak (a different problem now).
      consecutiveAuthFailures = 0;
      authStreakStartAt = null;
      if (status !== 'auth-rejected') authStatus = null;
      consecutiveFailures += 1;
      lastFailureAt = now();
      if (streakStartAt == null) streakStartAt = lastFailureAt;
      lastError = errMessage(err);
      // Already unreachable (flipped by the time threshold or a stall) and the
      // streak now reaches N: re-notify once so the recovery hook, which needs
      // N consecutive failures, gets its chance during this outage.
      if (status === 'unreachable' && consecutiveFailures === failures) {
        const cur = snapshot();
        for (const fn of listeners) {
          try { fn(cur, cur, { thresholdCrossed: true }); } catch { /* never break the poll loop */ }
        }
        return;
      }
      check();
    },
    /** Mark an engine request as started; returns a token for endAttempt. */
    beginAttempt(opts) {
      if (disposed) return null;
      if (isDiscovery(opts) && activationSeen) return null;
      if (!isDiscovery(opts)) activationSeen = true;
      const id = ++nextAttempt; pending.set(id, now()); return id;
    },
    endAttempt(id) { pending.delete(id); if (pending.size === 0) stallStreak = 0; check(); },
    check,
    state: snapshot,
    isUnreachable: () => status === 'unreachable',
    isAuthRejected: () => status === 'auth-rejected',
    lastFailureAt: () => lastFailureAt,
    /** Subscribe (idempotent per function); returns an unsubscribe. */
    onTransition(fn) {
      if (typeof fn !== 'function' || disposed) return () => {};
      if (!listeners.includes(fn)) listeners.push(fn);
      return () => { const i = listeners.indexOf(fn); if (i >= 0) listeners.splice(i, 1); };
    },
    listenerCount: () => listeners.length,
    /** Worker shutdown: drop listeners, ignore every later outcome. Idempotent. */
    dispose() { disposed = true; listeners.length = 0; pending.clear(); },
    isDisposed: () => disposed,
  };
}

/** Activity-marker / status shape (null-safe for readers of older markers). */
export function engineHealthPayload(health) {
  if (!health) return null;
  const s = health.state();
  return { state: s.state, sinceMs: s.sinceMs, consecutiveFailures: s.consecutiveFailures, lastSuccessAt: s.lastSuccessAt, lastError: s.lastError, authStatus: s.authStatus ?? null, consecutiveAuthFailures: s.consecutiveAuthFailures ?? 0 };
}

export { coerceEngineHealth } from '../lib/engine-health-state.mjs';

/**
 * Wrap the raw engine client so every `activate` outcome feeds `health`. An
 * activation aborted by our own shutdown (signal aborted) is not a failure.
 */
export function wrapRawEngineForHealth(raw, health) {
  if (!raw || !health || typeof raw.activate !== 'function') return raw;
  return {
    ...raw,
    activate: async (req, signal) => {
      const attempt = health.beginAttempt?.();
      try {
        const out = await raw.activate(req, signal);
        health.recordSuccess();
        return out;
      } catch (err) {
        if (!signal?.aborted) health.recordFailure(err);
        throw err;
      } finally {
        health.endAttempt?.(attempt);
      }
    },
  };
}

/**
 * Wrap the raw reconcile reader (`--auto` discovery) so its outcomes also feed
 * `health`: an auto worker with no poll targets yet never calls `activate`, so
 * without this a dead engine would stay `reachable` forever.
 */
const DISCOVERY = Object.freeze({ source: 'discovery' });

export function wrapReaderForHealth(reader, health) {
  if (!reader || !health) return reader;
  const wrapped = Object.create(reader);
  for (const name of ['searchProcessDefinitionKeys', 'getProcessDefinitionXml']) {
    if (typeof reader[name] !== 'function') continue;
    wrapped[name] = async (...args) => {
      const attempt = health.beginAttempt?.(DISCOVERY);
      // The caller's AbortSignal is the last argument (xml-cache / auto-job-types).
      const signal = args.length ? args[args.length - 1] : undefined;
      try {
        const { value: out, cached } = await trackCachedRead(() => reader[name](...args));
        // A cache hit never reached the engine: it proves nothing about its health.
        if (!cached) health.recordSuccess(DISCOVERY);
        return out;
      } catch (err) {
        // A read cancelled by our own teardown/reload is not an engine failure.
        if (!signal?.aborted) health.recordFailure(err, DISCOVERY);
        throw err;
      } finally {
        health.endAttempt?.(attempt);
      }
    };
  }
  return wrapped;
}

/**
 * Logger wrapper: while the engine is unreachable, drop the runtime's per-type
 * `activation error …` warns and emit at most ONE summary line per poll cycle
 * window (`cycleMs`) instead. Every other line passes through.
 */
export function filterActivationNoise(logger, health, { cycleMs = 30_000, now = Date.now } = {}) {
  if (!logger || !health) return logger;
  let lastSummaryAt = 0;
  let suppressed = 0;
  const warn = (msg, ...rest) => {
    const rejected = health.isAuthRejected?.() === true;
    if ((health.isUnreachable() || rejected) && typeof msg === 'string' && msg.startsWith('activation error')) {
      suppressed += 1;
      const t = now();
      if (t - lastSummaryAt >= cycleMs) {
        lastSummaryAt = t;
        const s = health.state();
        logger.warn(rejected
          ? `engine auth rejected (HTTP ${s.authStatus}) — activation still rejected (${s.consecutiveAuthFailures} consecutive, ${suppressed} per-type error line(s) collapsed)`
          : `engine unreachable — activation still failing (${s.consecutiveFailures} consecutive, ${suppressed} per-type error line(s) collapsed): ${s.lastError ?? 'unknown error'}`);
        suppressed = 0;
      }
      return;
    }
    return logger.warn(msg, ...rest);
  };
  return new Proxy(logger, { get: (t, k) => (k === 'warn' ? warn : typeof t[k] === 'function' ? t[k].bind(t) : t[k]) });
}

/** The one WARN/INFO line written per transition. */
export function engineHealthTransitionLine(cur, { engine, previous, profile } = {}) {
  const where = engine ? ` (${engine})` : '';
  if (cur.state === 'auth-rejected') {
    const p = profile ? ` for profile ${profile}` : '';
    return `ENGINE AUTH REJECTED${where} — HTTP ${cur.authStatus ?? '401/403'} on ${cur.consecutiveAuthFailures} consecutive activation(s): the engine rejected the credential${p}; update it with \`c8ctl add profile ${profile || '<name>'} …\` — this worker restarts itself when the profile changes`;
  }
  if (previous?.state === 'auth-rejected' && cur.state === 'reachable') return `engine auth ok again${where} — activations succeeding`;
  if (cur.state === 'unreachable') {
    return `ENGINE UNREACHABLE${where} — ${cur.consecutiveFailures} consecutive failed activation(s), last success ${cur.lastSuccessAt ? new Date(cur.lastSuccessAt).toISOString() : 'never'}: ${cur.lastError ?? 'unknown error'}`;
  }
  return `engine reachable again${where} — activations succeeding`;
}

/**
 * #502: watch the c8ctl profile files for a credential change. `read()` returns
 * an opaque fingerprint (hashes only — never the credential); `changed()` is true
 * once it differs from the baseline taken at creation. A read error yields null,
 * which never counts as a change (fail closed: no restart on an unreadable dir).
 */
export function createProfileChangeWatch({ read } = {}) {
  const safe = () => { try { const v = read(); return v == null ? null : String(v); } catch { return null; } };
  let baseline = safe();
  return {
    changed() {
      const cur = safe();
      if (cur == null) return false;
      if (baseline == null) { baseline = cur; return false; }
      return cur !== baseline;
    },
    baseline: () => baseline,
  };
}

/** Fingerprint of the credential-bearing c8ctl state files (`profiles.json`, `session.json`). */
export function c8ctlProfileFingerprint(fingerprint, dir) {
  const fp = fingerprint(dir, { files: ['profiles.json', 'session.json'] });
  // An unreadable file (EACCES, …) is unknown, not "missing": null never counts as a change.
  if (Object.values(fp).some((v) => v?.readError)) return null;
  return Object.entries(fp).map(([f, v]) => `${f}:${v.exists ? v.hash : '-'}`).join('|');
}

/**
 * The optional recovery hook: runs `command` through the shell on each transition
 * INTO `engine-unreachable`, at most once per `minIntervalMs`. Never on every poll.
 * The command gets NANO_ENGINE_STATE / NANO_ENGINE_URL / NANO_WORKER in its env.
 * @param {Record<string, any>} [opts]
 */
export function createUnreachableHook({ command, minIntervalMs = ENGINE_HOOK_DEFAULT_MIN_INTERVAL_MS, timeoutMs = ENGINE_HOOK_TIMEOUT_MS, spawnImpl = nodeSpawn, now = Date.now, logger = null, env = process.env } = {}) {
  let lastRunAt = null;
  let disposed = false;
  let running = null; // { child, detached, timer }
  const killRunning = () => {
    if (!running) return;
    const { child, detached, timer } = running;
    running = null;
    clearTimeout(timer);
    if (detached && typeof child.pid === 'number') {
      try { process.kill(-child.pid, 'SIGKILL'); return; } catch { /* fall through */ }
    }
    try { child.kill?.('SIGKILL'); } catch { /* gone */ }
  };
  return {
    /** @returns {boolean} whether the hook was started */
    fire(cur, { engine, worker } = {}) {
      if (disposed || !command || !cur || cur.state !== 'unreachable') return false;
      // Recovery only after N consecutive failed probes (no success in between):
      // a time/stall-only flip marks the worker unreachable but never recovers it.
      // (A bare `{ state }` without a threshold is a direct/manual fire: allowed.)
      if (Number.isInteger(cur.failures) && cur.failures > 0 && !(Number(cur.consecutiveFailures) >= cur.failures)) {
        logger?.info?.(`engine-unreachable hook skipped (${Number(cur.consecutiveFailures) || 0} of ${cur.failures} consecutive failed probes)`);
        return false;
      }
      if (running) {
        logger?.info?.('engine-unreachable hook skipped (previous run still active)');
        return false;
      }
      const t = now();
      if (lastRunAt != null && t - lastRunAt < minIntervalMs) {
        logger?.info?.(`engine-unreachable hook skipped (rate limit: last run ${Math.round((t - lastRunAt) / 1000)}s ago, min ${Math.round(minIntervalMs / 1000)}s)`);
        return false;
      }
      lastRunAt = t;
      logger?.warn?.(`engine-unreachable hook: running ${JSON.stringify(command)}`);
      try {
        const shell = process.platform === 'win32' ? 'cmd.exe' : '/bin/sh';
        const args = process.platform === 'win32' ? ['/d', '/s', '/c', command] : ['-c', command];
        const detached = process.platform !== 'win32';
        const child = spawnImpl(shell, args, {
          stdio: 'ignore',
          detached,
          env: { ...env, NANO_ENGINE_STATE: 'unreachable', NANO_ENGINE_URL: engine || '', NANO_WORKER: worker || '' },
        });
        // Kill the whole process group (detached => own group) so a compound
        // hook's subprocesses cannot outlive the timeout and overlap later runs.
        const entry = { child, detached, timer: null };
        entry.timer = setTimeout(() => { if (running === entry) killRunning(); }, timeoutMs);
        entry.timer.unref?.();
        running = entry;
        const done = () => { clearTimeout(entry.timer); if (running === entry) running = null; };
        child.on?.('error', (err) => { done(); logger?.warn?.(`engine-unreachable hook failed to start: ${err?.message || err}`); });
        child.on?.('exit', (code, sig) => {
          done();
          if (code === 0) logger?.info?.('engine-unreachable hook exited 0');
          else logger?.warn?.(`engine-unreachable hook exited ${code ?? sig}`);
        });
      } catch (err) {
        logger?.warn?.(`engine-unreachable hook failed to start: ${err?.message || err}`);
      }
      return true;
    },
    lastRunAt: () => lastRunAt,
    isRunning: () => running != null,
    /** The engine answered again: kill a still-running recovery (it is no longer wanted). */
    cancel() { killRunning(); },
    /** Worker shutdown/reload: never fire again and kill a still-running hook. */
    dispose() { disposed = true; killRunning(); },
  };
}

/**
 * Wrap a raw agentic connect factory (`() => rawClient`) so every presence
 * `register` carries `engineHealth` in its capability, and a transition
 * re-registers the known instances on the live client — the fleet-wide signal
 * the app's cockpit can show ("N workers on host X can't reach the engine").
 */
export function decorateConnectWithHealth(connect, health) {
  if (typeof connect !== 'function' || !health) return connect;
  let current = null;
  const registered = new Map();
  const cap = (c) => ({ ...(c || {}), engineHealth: engineHealthPayload(health) });
  health.onTransition(() => {
    if (!current) return;
    for (const [instance, c] of registered) {
      try { current.register(instance, cap(c)); } catch { /* best effort — the next reconnect resyncs */ }
    }
  });
  return () => {
    const raw = connect();
    const wrapped = Object.create(raw);
    wrapped.register = (instance, c) => { registered.set(instance, c); return raw.register(instance, cap(c)); };
    wrapped.deregister = (instance, reason) => { registered.delete(instance); return raw.deregister(instance, reason); };
    current = wrapped;
    return wrapped;
  };
}
