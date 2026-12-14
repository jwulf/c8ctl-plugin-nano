// The gh auth token cache and GitHub clone/push credential resolution (issue #293). Moved from c8ctl-plugin.js.

import { GH_AUTH_READ_FAILED, GH_AUTH_TOKEN_MAX_DEFER_MS, GH_AUTH_TOKEN_TTL_MS, GH_AUTH_TOKEN_UNSET, GH_NONINTERACTIVE_ENV, classifyGhAuthRead, describeGhAuthToken, ghAuthCacheGeneration, ghAuthTokenCache, ghAuthTokenInfo, ghAuthTokenReader, ghTokenFingerprint, ghTokenScopes, ghTokenScopesAsync, readGhAuthTokenAsync, readGhAuthTokenDefault, writeGhAuthCache } from './gh-auth.mjs';
import { normalizeAuthRef } from './git-identity.mjs';

// ---- Git provisioning (issue #8, increment 2a — host harness) --------------
// A repository-bearing task is provisioned on the HOST: clone into a throwaway
// run dir, check out / create the working branch, run the harness with the
// workspace as CWD, then push the branch + reconcile the agent-opened PR.
// Container-side provisioning (strong isolation) is a later increment.



// `sanitizeBranchSegment` (the deterministic fallback-work-branch segment builder,
// issue #231) now lives in ./agent-checkpoint.mjs as the single source of truth: the
// restore path reconstructs the generated `nano/agent-work/<base>-<runId>` identity to
// validate a benign per-run rename, so provisioning and restore must share one impl.


// A Promise while an ASYNC gh-token refresh (the periodic timer tick or the
// `reload-credentials` SIGUSR1 handler) is actually spawning `gh` subprocesses;
// null otherwise. This is the serialization point that keeps a refresh off the
// job path (Copilot review on #293): while it is set, the SYNCHRONOUS per-job
// lookup (`ghAuthTokenFromCli`) must NOT start its own blocking `spawnSync`
// re-read — it hands out the currently-cached token and lets the in-flight
// async refresh update the cache, so an async refresh overlapping a freshly
// activated job can never degrade into a 15s event-loop/lease-heartbeat stall.
// It also prevents the timer and the SIGUSR1 handler from racing two concurrent
// reads: a second async refresh awaits the first instead of spawning again.
export let ghAuthRefreshInFlight = null;

// Fold one (re)read result into the cache record. Shared by the sync and async
// refresh paths so both maintain identical cache semantics. Returns
// { token, changed, snapshotChanged } — `changed` is true when the token VALUE
// differs from what the cache previously held (including null → token and token
// → null), so a caller doing credential-rotation recovery fires exactly when the
// credential the worker hands out actually rotates. `snapshotChanged` is the
// broader "did the OBSERVABLE snapshot move" flag: `changed` OR a same-token
// scopes self-repair (a prior null scopes reading re-probed to a real value) —
// both of which change what `supervisor status`/the activity marker should show,
// so the log + republish paths gate on IT, not on `changed` (Copilot review on
// #293). `scopes` is read only when the token changed, on the first populate, or
// to re-probe a cached null reading.
export function adoptGhAuthToken(token, { scopesProbe = ghTokenScopes } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  if (token === GH_AUTH_READ_FAILED) {
    // Transient read failure: never discard a usable cached credential. Preserve
    // the prior record but bump `lastCheck` so the per-job hot path keeps serving
    // it via the TTL short-circuit (no blocking re-read on every lookup); the
    // off-path refresh timer retries on its own cadence. With no usable prior
    // token, fall back to anonymous (null) as before.
    if (prev && prev.token != null) {
      writeGhAuthCache({ ...prev, lastCheck: now });
      return { token: prev.token, changed: false, snapshotChanged: false };
    }
    token = null;
  }
  const changed = !prev || prev.token !== token;
  // On a CHANGE re-read the scopes; otherwise carry the previous reading forward
  // (a TTL re-read that finds the same token must not pay the scopes ping, and
  // must not silently DROP the scopes it already reported). BUT a prior probe
  // that failed transiently stored `scopes: null` — carrying that null forward
  // would leave the GH AUTH visibility unrepaired until the token rotates or the
  // worker restarts (Copilot review on #293). Re-probe when the cached scope
  // value is MISSING (null) while a token is present; reuse only a SUCCESSFUL
  // (non-null) prior reading.
  const scopes = token ? ((changed || !(prev && prev.scopes)) ? scopesProbe(token) : prev.scopes) : null;
  // `snapshotChanged` is true when the OBSERVABLE identity (the token-free
  // fingerprint + scopes that ghAuthTokenInfo/describeGhAuthToken surface) moved
  // — not only when the token VALUE rotated. A scopes self-repair (a prior
  // transient probe cached `scopes:null`, now re-probed to a real value) leaves
  // the token unchanged yet DOES change what `supervisor status` should show, so
  // the republish/log path must fire on it too; gating republishing on `changed`
  // alone leaves an idle worker reporting `?` scopes indefinitely (Copilot review
  // on #293).
  const snapshotChanged = changed || (!!prev && (prev.scopes ?? null) !== (scopes ?? null));
  writeGhAuthCache({
    token,
    fingerprint: ghTokenFingerprint(token),
    scopes: scopes ?? null,
    // `since` tracks the TOKEN's age (when THIS value was first seen) so status
    // can answer "how stale is the credential"; `lastCheck` tracks the CACHE's
    // age (when we last asked gh) so the TTL is honoured.
    since: prev && prev.token === token && token != null ? prev.since : now,
    lastCheck: now,
  });
  return { token, changed, snapshotChanged };
}

// The async twin of adoptGhAuthToken: identical cache semantics, but the scopes
// probe is awaited so it may return a Promise (the async ghTokenScopesAsync).
// `generation` (when provided by refreshGhAuthTokenAsync) is the cache generation
// snapshotted BEFORE this refresh started reading. If it no longer matches at
// commit time, a NEWER definitive write (a forced sync clone/push recovery, an
// invalidate, or another refresh) landed while we were reading/probing — so this
// read is stale and MUST NOT be committed, or it would resurrect the superseded
// token (Copilot review on #293). We leave the newer cache in place and report
// it as superseded.
export async function adoptGhAuthTokenAsync(token, { scopesProbe, generation = null } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  const superseded = () => {
    const c = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
    return { token: c ? c.token : null, changed: false, snapshotChanged: false, superseded: true };
  };
  if (token === GH_AUTH_READ_FAILED) {
    // Transient read failure (see adoptGhAuthToken): preserve the prior token and
    // bump `lastCheck` so the hot path keeps serving it; anonymous only with no prior.
    if (prev && prev.token != null) {
      if (generation != null && generation !== ghAuthCacheGeneration) return superseded();
      writeGhAuthCache({ ...prev, lastCheck: now });
      return { token: prev.token, changed: false, snapshotChanged: false };
    }
    token = null;
  }
  const changed = !prev || prev.token !== token;
  // Same re-probe-on-missing rule as the sync twin: a same-token refresh reuses a
  // successful prior scope reading but RE-PROBES when the cached value is null
  // (a prior transient probe failure), so the GH AUTH visibility self-repairs.
  const scopes = token ? ((changed || !(prev && prev.scopes)) ? await scopesProbe(token) : prev.scopes) : null;
  // See adoptGhAuthToken: publish when the observable snapshot (fingerprint +
  // scopes) moved, not only when the token value rotated, so a same-token scopes
  // self-repair still republishes the activity marker (Copilot review on #293).
  const snapshotChanged = changed || (!!prev && (prev.scopes ?? null) !== (scopes ?? null));
  // Generation fence: re-check AFTER the (awaited) scopes probe, the last point a
  // forced recovery could have slipped a newer credential in underneath us.
  if (generation != null && generation !== ghAuthCacheGeneration) return superseded();
  writeGhAuthCache({
    token,
    fingerprint: ghTokenFingerprint(token),
    scopes: scopes ?? null,
    since: prev && prev.token === token && token != null ? prev.since : now,
    lastCheck: now,
  });
  return { token, changed, snapshotChanged };
}

// One (re)read of `gh auth token`, folding the result into the cache record.
// Returns { token, changed } (see adoptGhAuthToken). SYNCHRONOUS (spawnSync) —
// safe off the job path (the startup prime and the clone/push auth-failure
// recovery, where the caller is already blocked waiting on git) but it blocks
// the event loop while it runs, so the periodic refresh AND the SIGUSR1
// reload-credentials handler use refreshGhAuthTokenAsync instead.
export function refreshGhAuthToken({ force = false, run = null, scopesProbe, budgetMs = null } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  if (!force && prev && now - prev.lastCheck < GH_AUTH_TOKEN_TTL_MS) {
    return { token: prev.token, changed: false, snapshotChanged: false };
  }
  // When a caller on the ACTIVE-JOB path (the clone/push auth-failure recovery)
  // threads its remaining lease budget, bound BOTH synchronous gh subprocesses
  // (the `gh auth token` read AND the scopes probe) to it so this forced
  // spawnSync re-read can never block the event loop / lock heartbeat past the
  // caller's lease-safe window — the finalizeGit/clone git ops are already
  // netDeadline-bounded, and this read must participate in the same budget
  // (Copilot review on #294). Absent a budget (startup prime, UNSET-cache hot
  // path, unit tests) the historical 10s read / 5s scopes caps stand.
  const haveBudget = Number.isFinite(budgetMs) && budgetMs > 0;
  const deadline = haveBudget ? now + budgetMs : null;
  const readTimeout = haveBudget ? Math.max(1, Math.min(10_000, budgetMs)) : 10_000;
  let token = null;
  if (run) {
    // Explicit per-call spawn injection (unit tests of this function in isolation).
    try {
      const r = run('gh', ['auth', 'token'], { encoding: 'utf8', timeout: readTimeout, env: GH_NONINTERACTIVE_ENV() });
      token = classifyGhAuthRead({ error: r.error, status: r.status, stdout: r.stdout, stderr: r.stderr });
    } catch {
      token = GH_AUTH_READ_FAILED;
    }
  } else {
    // The module reader (production: the real gh CLI; tests: setGhAuthTokenReader).
    token = (ghAuthTokenReader || readGhAuthTokenDefault)(readTimeout);
  }
  // The scopes probe gets whatever of the budget the read left (still capped at
  // 5s); a read that consumed the whole budget leaves it ~1ms so the probe fails
  // fast to null (scopes are best-effort) rather than overrunning the lease.
  const scopesTimeout = haveBudget ? Math.max(1, Math.min(5_000, deadline - Date.now())) : 5_000;
  // The scopes probe defaults to the live `gh api -i user` ping — but when a
  // test installed a token READER (hermetic, no network) and did not inject a
  // scopesProbe, skip the ping so a stubbed refresh never hits the network.
  const probe = scopesProbe ?? (ghAuthTokenReader ? (() => null) : ((t) => ghTokenScopes(t, { timeoutMs: scopesTimeout })));
  return adoptGhAuthToken(token, { scopesProbe: probe });
}


// The async twin of refreshGhAuthToken for the periodic timer: same TTL
// short-circuit and the same cache record, but the gh subprocesses are spawned
// (never spawnSync) so a refresh that DOES run while a job is active yields the
// event loop instead of blocking the lock heartbeat (Copilot review on #293).
// When a test installed a token READER (hermetic, no network) and did not
// inject a scopesProbe, the scopes ping is skipped — mirroring the sync path.
export async function refreshGhAuthTokenAsync({ force = false, scopesProbe, _spawn } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  if (!force && prev && now - prev.lastCheck < GH_AUTH_TOKEN_TTL_MS) {
    return { token: prev.token, changed: false, snapshotChanged: false };
  }
  // Serialize against any refresh already spawning (another timer tick, or the
  // reload-credentials SIGUSR1 handler): await IT and report its (already
  // applied) cache rather than starting a second concurrent `gh` read. This is
  // what lets the synchronous per-job path safely defer to an in-flight async
  // refresh instead of blocking (Copilot review on #293).
  // LOOP (not a one-shot `if`): re-check the marker after EVERY await so forced
  // refreshes stay serialized. A plain `if` let multiple forced callers all await
  // the SAME in-flight promise and then fall through together, each overwriting
  // ghAuthRefreshInFlight with its own read; the first to settle then clears the
  // marker (its `finally` nulls it) while another forced read is still active, so
  // the hot path (ghAuthTokenFromCli) sees no marker and resumes a blocking
  // synchronous re-read — the very stall the marker exists to prevent. Re-checking
  // in a loop means a forced caller that finds a NEW refresh in flight (started by
  // another forced caller that fell through first) awaits THAT one too, so at most
  // one forced read runs at a time and the marker is never cleared out from under
  // an active read (Copilot review on #293).
  while (ghAuthRefreshInFlight) {
    try { await ghAuthRefreshInFlight; } catch { /* swallowed — the owner logs/handles it */ }
    // A NON-forced caller (a periodic timer tick) is happy with whatever the
    // in-flight refresh just applied. A FORCED caller (the reload-credentials
    // SIGUSR1 handler) must NOT be: the in-flight read may have captured the OLD
    // token microseconds before the operator's `gh auth refresh`/`login` landed,
    // so returning its result would report "reloaded" while leaving the stale
    // credential cached until the next TTL. Loop back: once no refresh is in
    // flight, fall through to start a fresh forced read AFTER the signal.
    if (!force) {
      const c = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
      return { token: c ? c.token : null, changed: false, snapshotChanged: false };
    }
  }
  // Honor the module reader seam when a test installed one (mirroring the sync
  // path) so a stubbed refresh never spawns; production (reader null) spawns.
  // Snapshot the cache generation BEFORE the read begins: if a forced sync
  // recovery commits a newer credential while we read/probe, adoptGhAuthTokenAsync
  // sees the generation advance and refuses to clobber it (Copilot review on #293).
  const startGen = ghAuthCacheGeneration;
  const run = (async () => {
    const token = ghAuthTokenReader ? ((ghAuthTokenReader() || null)) : await readGhAuthTokenAsync({ _spawn });
    const probe = scopesProbe ?? (ghAuthTokenReader ? (() => null) : ((tok) => ghTokenScopesAsync(tok, { _spawn })));
    return adoptGhAuthTokenAsync(token, { scopesProbe: probe, generation: startGen });
  })();
  // Publish the in-flight marker BEFORE the first await inside `run` has a chance
  // to yield, so a job activated on the very next tick already sees it. The
  // marker never rejects (so a concurrent awaiter can't throw on it); the real
  // result/rejection is surfaced to this caller below.
  ghAuthRefreshInFlight = run.then(() => {}, () => {});
  try {
    return await run;
  } finally {
    ghAuthRefreshInFlight = null;
  }
}

export function ghAuthTokenFromCli() {
  // If an async refresh is already spawning (a timer tick or the
  // reload-credentials SIGUSR1 handler), do NOT start a blocking synchronous
  // re-read on this per-job path — that is exactly the 15s event-loop/lease
  // stall the async refresh exists to avoid (Copilot review on #293). Hand out
  // the currently-cached token; the in-flight refresh updates the cache for the
  // next lookup, and the clone/push auth-failure recovery still force-re-reads
  // if the handed-out token turns out stale. A not-yet-primed cache (UNSET)
  // yields null — the same anonymous fallback the refresh would briefly produce.
  if (ghAuthRefreshInFlight) {
    return ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache.token;
  }
  if (ghAuthTokenCache === GH_AUTH_TOKEN_UNSET) return refreshGhAuthToken({ force: true }).token;
  // A PRIMED cache is served verbatim — NEVER a synchronous TTL-triggered
  // re-read on this per-job hot path (Copilot review on #293). The async timer
  // DEFERS a tick while a job is active, so a skipped tick can leave the cache
  // past its TTL when the next job arrives; a `refreshGhAuthToken()` here would
  // then run `spawnSync('gh auth token')` + the synchronous scopes probe inline,
  // blocking the event loop (and the lock heartbeat) for up to 15s. Startup
  // priming, the async maintenance timer, and the clone/push auth-failure
  // recovery (which force-re-reads if the handed-out token turns out stale) own
  // every refresh; this path only hands out what they populated.
  return ghAuthTokenCache.token;
}

// Drop the cached gh token so the next lookup re-reads the CLI. A cache-reset
// primitive — exported and used by the tests to reset state between cases. NO
// production path calls it anymore: both the git clone/push auth-failure
// recovery (recoverGhTokenAfterAuthFailure) and the supervisor's
// `reload-credentials` broadcast (SIGUSR1) were made deliberately
// NON-destructive (a forced re-read that preserves/atomically-swaps the cached
// record), so neither drops the cache first (Copilot review on #294).
export function invalidateGhAuthToken() {
  writeGhAuthCache(GH_AUTH_TOKEN_UNSET);
}

// Recover from a git/gh auth failure on a gh-cache-derived credential: force a
// fresh `gh auth token` read and return it IFF it differs from the credential
// that just FAILED (`failingToken`), otherwise null.
//
// Deliberately does NOT `invalidateGhAuthToken()` first (Copilot review on
// #294). An invalidate-before-reread blows the cached record away, so if the
// forced re-read then fails TRANSIENTLY (gh momentarily unavailable), there is
// no prior record left for `adoptGhAuthToken` to preserve — it falls back to
// `{token:null}` and the worker is left "logged out", ERASING a still-usable —
// and possibly NEWER (a `reload-credentials` SIGUSR1 swap that landed mid-job)
// — cached credential. `refreshGhAuthToken({ force })` already re-reads past the
// TTL, and `adoptGhAuthToken` PRESERVES the prior cached token on a transient
// read failure, so a transient hiccup keeps the good token (and we even retry
// with a newer cached one) instead of discarding it. This mirrors the SIGUSR1
// reload-credentials handler, which is likewise deliberately NON-destructive.
//
// The retry is gated on `fresh !== failingToken` — NOT on the re-read's
// `changed` flag (which compares against the CACHE): when the cache already
// holds the newer token (the `reload-credentials` swap case), a forced re-read
// returns it with `changed:false`, yet that newer token is exactly the
// credential we want to retry with. `fresh !== failingToken` also covers the
// genuine-denial case (the re-read returns the SAME failing token → null → no
// retry) and the null→fresh recovery (a logged-out worker re-reads a real token
// after `gh auth login`).
// `budgetMs` (threaded by the clone/push recovery call sites from their
// remaining lease budget — provTimeoutMs()/netTimeoutMs()) bounds the forced
// synchronous `gh auth token` + scopes probe so this on-the-active-job-path
// re-read participates in the caller's lease-safe window instead of blocking the
// event loop / lock heartbeat for the full 15s (Copilot review on #294).
export function recoverGhTokenAfterAuthFailure(failingToken, { budgetMs = null } = {}) {
  const { token: fresh } = refreshGhAuthToken({ force: true, budgetMs });
  return fresh && fresh !== failingToken ? fresh : null;
}


// Warm the gh-token cache, off the job-handling path. Safe to call any number of
// times: within the TTL it is a no-op cache hit; past it (or after an
// invalidation) it re-reads the CLI. With a `logger` it reports the token's
// fingerprint + scopes on the FIRST populate and whenever the observable
// snapshot moves — a rotated token OR a scopes self-repair (a prior null reading
// re-probed to a real value) — the "which credential is this worker holding?"
// line from issue #293. Returns true once the cache is populated.
export function primeGhAuthToken({ logger = null } = {}) {
  const { snapshotChanged } = refreshGhAuthToken();
  if (logger && (snapshotChanged || ghAuthTokenCache === GH_AUTH_TOKEN_UNSET)) {
    logger.info(describeGhAuthToken(ghAuthTokenInfo()));
  }
  return ghAuthTokenCache !== GH_AUTH_TOKEN_UNSET;
}

// Keep the cache fresh for the worker's lifetime: re-prime on a TTL cadence so
// a `gh auth login`/`refresh` the operator runs while the fleet is up is adopted
// within one interval — WITHOUT ever blocking the job path (Copilot review on
// #293). Two guards make that true:
//   1. The refresh itself is ASYNC (refreshGhAuthTokenAsync — spawn, never
//      spawnSync), so even when a tick fires mid-job the gh subprocesses yield
//      the event loop instead of freezing the lock heartbeat for up to 15s.
//   2. `isIdle` (optional) lets the worker DEFER a tick while a job is active:
//      the refresh is then simply adopted by the next idle tick (staleness is
//      bounded by the job length + one interval, and the sync per-job paths —
//      TTL lookup, auth-failure recovery — remain as the safety net). That defer
//      is itself BOUNDED (`maxStaleMs`): once a PRIMED cache is stale beyond the
//      bound, the tick refreshes DESPITE an active job (still async/non-blocking),
//      so sustained back-to-back jobs can't keep deferring the refresh for the
//      worker's whole busy lifetime and serve an expired non-null cache to every
//      job (Copilot review on #294). An UNSET cache is never primed mid-job — the
//      defer there still holds — so a logged-out worker stays anonymous until idle.
// Ticks never overlap (a slow gh can't stack refreshes), a tick failure is
// swallowed (the next tick retries), and the change log fires from here so a
// rotation is visible even when no job runs. `onChange` (optional) fires on a
// genuine observable-snapshot change — a rotated token OR a scopes self-repair
// (a prior null scopes reading re-probed to a real value), both of which move
// what `supervisor status` should show — so the caller can republish the
// supervisor activity marker; an idle worker otherwise keeps reporting the
// pre-refresh fingerprint/scopes indefinitely (Copilot review on #293).
//
// The timer is UNREF'd (like the other maintenance/watchdog intervals): this is
// a background credential refresh, NOT a serving handle, so it must never be the
// thing that keeps the process alive. `unref()` does not starve the cadence —
// contrary to a common misconception, it does not deprioritise or defer the
// timer; it only drops the timer's claim on the event loop's "keep the process
// alive" accounting. A busy worker's poll/heartbeat fibers keep the loop running,
// so an unref'd interval still fires exactly on cadence. The one case where
// unref matters is the dangerous one: if the worker's supervisor runtime has
// unexpectedly terminated (its serving handles gone), a REF'd refresh timer
// would keep the PID alive forever, masking the dead worker so the daemon never
// observes the exit and never restarts the non-serving worker — whereas an
// unref'd timer lets the now-idle process exit and be restarted. (The `--auto`
// poll timer is deliberately the opposite — ref'd — because it IS a serving
// handle that must keep a 0-poller worker alive to retry.) The returned handle
// carries a `stop()` (clearInterval) so tests can halt it deterministically.
export function startGhAuthTokenRefresh({ logger = null, intervalMs = GH_AUTH_TOKEN_TTL_MS, isIdle = null, onChange = null, maxStaleMs = GH_AUTH_TOKEN_MAX_DEFER_MS, _spawn } = {}) {
  // Clamp to a 1s floor so a test can pass a tiny interval; an explicit 0 is
  // honoured (→ the floor), not treated as "use the default".
  const raw = Number.isFinite(Number(intervalMs)) ? Number(intervalMs) : GH_AUTH_TOKEN_TTL_MS;
  const every = Math.max(1000, raw || 1000);
  // The bounded-defer ceiling: a non-finite/negative value disables the bound
  // (pure defer-while-busy, the pre-#294 behaviour).
  const staleBound = Number.isFinite(Number(maxStaleMs)) && Number(maxStaleMs) >= 0 ? Number(maxStaleMs) : Infinity;
  let inFlight = false;
  const tick = async () => {
    if (inFlight) return; // a slow gh must not stack overlapping refreshes
    if (isIdle && !isIdle()) {
      // A job is active — normally defer so we don't even spawn gh mid-job. But
      // bound that defer: a PRIMED cache stale beyond `staleBound` must refresh
      // anyway (still async/non-blocking) rather than reach every subsequent job
      // for the worker's whole busy lifetime under sustained saturation (Copilot
      // review on #294). An UNSET cache is never primed mid-job (no bound applies),
      // so a logged-out worker stays anonymous until it goes idle, as before.
      const cached = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
      const staleBeyondBound = cached && (Date.now() - cached.lastCheck) >= staleBound;
      if (!staleBeyondBound) return; // defer to the next idle tick
    }
    inFlight = true;
    try {
      const { snapshotChanged } = await refreshGhAuthTokenAsync({ _spawn });
      if (logger && (snapshotChanged || ghAuthTokenCache === GH_AUTH_TOKEN_UNSET)) {
        logger.info(describeGhAuthToken(ghAuthTokenInfo()));
      }
      if (snapshotChanged && onChange) {
        try { onChange(); } catch { /* best effort — republishing is advisory */ }
      }
    } catch {
      // A failed tick (gh wedged, spawn error) must never crash the worker or
      // surface as an unhandled rejection — the next tick retries.
    } finally {
      inFlight = false;
    }
  };
  const t = setInterval(() => { tick(); }, every);
  // Unref so a dead worker runtime (serving handles gone) can exit and be
  // restarted — this maintenance refresh must not keep a non-serving PID alive
  // (see the header comment). Guarded for fake-timer test harnesses.
  if (typeof t.unref === 'function') t.unref();
  t.stop = () => clearInterval(t);
  return t;
}


// The env-var NAME the github clone/push credential is forwarded to the harness
// under. Single source of truth so `resolveJobSecrets` (which builds the
// `resolved` secret map) and the clone-recovery rotation glue (which keeps that
// map in sync when the token rotates) can NEVER drift on the key: a custom
// authRef uses its own name; the default github credential uses GITHUB_TOKEN.
// Returns null when no credential is forwarded (a non-github provider with no
// custom ref, or a blank/invalid authRef).
/** #470: resolved secrets that are GitHub credentials (token names + authRef) — never other secretRefs. */

// Resolve the github clone/push credential AND record where it came from. The
// default credential (env GITHUB_TOKEN) falls back to the gh CLI's stored token
// so `gh auth login` setups work without exporting GITHUB_TOKEN. A custom
// `authRef` is honored strictly (env/secret resolver only, no gh fallback) so a
// misconfigured named secret surfaces as missing rather than silently borrowing
// the operator's gh login. An authRef that is present but blank is a
// misconfiguration and yields no token (never the gh fallback). `ghAuthToken`
// is injectable for testing.
// The returned `source` matters downstream: the #293 auth-failure recovery
// (force-re-read `gh auth token`, retry once — NON-destructive, never drops the
// cache first) is only legitimate when
// the token CAME from that cache ('gh-cache'). Retrying an explicit
// GITHUB_TOKEN ('env') or a custom authRef ('custom') failure with the
// operator's unrelated gh login would silently swap the configured identity
// mid-job (Copilot review on #293), so those sources never take the fallback.
// A DEFAULT github lookup that found NO cached gh token ALSO reports
// 'gh-cache' (with `token: null`) rather than 'none': it is still the gh-cache
// credential path, merely a cache MISS. Tagging it 'gh-cache' keeps the
// clone/push auth-failure recovery ELIGIBLE so a worker that cached
// "logged out" can still self-heal (a forced re-read recovers null → fresh
// token after the operator runs `gh auth login`) instead of failing the job
// anonymous and waiting for the periodic TTL refresh (Copilot review on #293).
// 'none' is reserved for a non-github provider and an invalid/blank authRef —
// neither may borrow the gh login.
// Returns { token, source: 'env' | 'custom' | 'gh-cache' | 'none' }.
export function githubCloneTokenWithSource({ provider, authRef, secretResolver, ghAuthToken = ghAuthTokenFromCli }) {
  const prov = provider || 'github';
  const ref = normalizeAuthRef(authRef);
  if (ref.kind === 'invalid') return { token: null, source: 'none' };
  const usesDefault = prov === 'github' && ref.kind === 'default';
  const name = ref.kind === 'custom' ? ref.name : (prov === 'github' ? 'GITHUB_TOKEN' : null);
  const resolved = name ? (secretResolver.resolve(name) || null) : null;
  if (resolved) return { token: resolved, source: ref.kind === 'custom' ? 'custom' : 'env' };
  if (!resolved && usesDefault) {
    const token = ghAuthToken() || null;
    // A hit AND a miss both report 'gh-cache' (see the header): the miss keeps
    // the auth-failure recovery eligible so a post-`gh auth login` forced
    // re-read can still recover this job.
    return { token, source: 'gh-cache' };
  }
  return { token: null, source: 'none' };
}

// Resolve the github clone/push credential. The default credential (env
// GITHUB_TOKEN) falls back to the gh CLI's stored token so `gh auth login`
// setups work without exporting GITHUB_TOKEN. A custom `authRef` is honored
// strictly (env/secret resolver only, no gh fallback) so a misconfigured named
// secret surfaces as missing rather than silently borrowing the operator's gh
// login. An authRef that is present but blank is a misconfiguration and yields no
// token (never the gh fallback). `ghAuthToken` is injectable for testing.
// Returns a token or null. (Callers that need the credential's SOURCE — e.g. to
// gate the #293 gh-token auth-failure retry — use githubCloneTokenWithSource.)
export function githubCloneToken({ provider, authRef, secretResolver, ghAuthToken = ghAuthTokenFromCli }) {
  return githubCloneTokenWithSource({ provider, authRef, secretResolver, ghAuthToken }).token;
}
