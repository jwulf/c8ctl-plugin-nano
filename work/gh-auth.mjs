// Cached `gh auth token` reads, fingerprints and scopes. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { formatDuration } from '../lib/format.mjs';
import { summarizePath } from '../lib/path-summary.mjs';
import { coerceInt } from './task-envelope.mjs';

// Fall back to the `gh` CLI's stored credential when GITHUB_TOKEN is not exported
// to the env. Most interactive setups authenticate with `gh auth login` (keychain)
// rather than an env var, so an env-only secret resolver yields no token and a
// private/internal clone fails with "could not read Username". Best effort: returns
// a trimmed token, or null when gh is missing / not logged in. The token is fed to
// git via GIT_ASKPASS only (never argv/URL/helper), preserving the ephemeral-token
// guarantee.
//
// Caching (issue #293): the lookup is a synchronous spawnSync (up to a 10s
// timeout), so it cannot run on the per-job hot path — but a PROCESS-LIFETIME
// memo goes stale the moment the operator refreshes the gh login (re-login, a new
// scope, a rotation), and nothing told the worker (or the operator) it was now
// handing every job the OLD token. The cache is therefore a RECORD
// (`{ token, fingerprint, scopes, since, lastCheck }`) with a TTL:
//   - `ghAuthTokenFromCli()` (the per-job hot path) serves the PRIMED cache
//     record VERBATIM — even once `lastCheck` is older than
//     GH_AUTH_TOKEN_TTL_MS — and NEVER triggers a synchronous TTL re-read, so a
//     job never pays `gh auth token`'s spawn cost (Copilot review on #293). The
//     sole synchronous read is for a still-UNSET cache (a worker that never
//     primed), and even that defers to any async refresh already in flight. The
//     off-path refreshers below keep a primed record current.
//   - `nano work` PRIMES at startup (`primeGhAuthToken()`) AND re-primes on a
//     timer (`startGhAuthTokenRefresh`) so the TTL re-read happens OFF the job
//     path. The timer's refresh is ASYNC (spawn, never spawnSync) and DEFERRED
//     while a job is active, so it can never block the event loop / lock
//     heartbeat (Copilot review on #293) — a refreshed login is therefore
//     adopted within one TTL only when the worker is idle at a tick. Under
//     sustained back-to-back load the defer is BOUNDED by
//     GH_AUTH_TOKEN_MAX_DEFER_MS, after which the tick refreshes DESPITE an
//     active job (still async) to cap staleness at a few intervals. When the
//     identity changes it republishes the activity marker via an onChange
//     callback.
//   - A git/gh auth FAILURE (clone/push/PR-reconcile — see isGitAuthFailure)
//     forces one re-read (`refreshGhAuthToken({ force, budgetMs })`, bounded by
//     the caller's remaining lease budget so the synchronous re-read can't
//     overrun the lock heartbeat) and a single retry, so a rotated token
//     self-heals instead of failing the job. The re-read is
//     NON-destructive (it never invalidates the cache first), so a transient
//     re-read failure keeps the still-valid cached credential.
//   - `primeGhAuthToken({ logger })` logs the token's FINGERPRINT (a short sha256
//     prefix — never the value) and its OAuth scopes at startup and whenever the
//     token changes, so "this worker has a stale token" is a one-line check; the
//     same record rides the supervisor activity marker (`ghAuthTokenInfo()`) into
//     `supervisor status`, and `supervisor reload-credentials` re-reads it
//     fleet-wide (async; the old token is served until the new one lands)
//     without restarting workers.
// A sentinel distinguishes "not yet computed" from a cached null (gh missing /
// not logged in).
export const GH_AUTH_TOKEN_UNSET = Symbol('gh-auth-token-unset');
// How long a cached gh token is trusted before a re-read. 5 minutes bounds the
// staleness window after a `gh auth login`/`refresh` while keeping `gh auth
// token` (a cheap keychain read) off the per-job path. Override with
// NANO_GH_TOKEN_TTL_MS (0 = re-read on every lookup, honouring the spawn cost).
export const GH_AUTH_TOKEN_TTL_MS = Math.max(0, coerceInt(process.env.NANO_GH_TOKEN_TTL_MS, 5 * 60_000));
// Upper bound on how long the maintenance timer may KEEP DEFERRING its refresh
// while jobs run back-to-back. The tick normally defers while a job is active
// (`isIdle`) so it never even spawns `gh` mid-job — but that defer is only an
// optimization, because the refresh is async (spawn, never spawnSync) and so
// cannot block the event loop / lock heartbeat even when it DOES run mid-job.
// Under SUSTAINED saturation the worker is never idle at a tick, so an unbounded
// defer would leave an expired, non-null cache reaching every subsequent job for
// the worker's whole busy lifetime — defeating issue #293's "keep the token
// fresh for the worker's lifetime" goal (Copilot review on #294). Bound it: once
// a PRIMED cache is stale beyond this window, the tick refreshes DESPITE an
// active job (still async/non-blocking), capping staleness at a few intervals
// instead of the busy lifetime. Derived from the TTL (4 intervals) and overridable
// via NANO_GH_TOKEN_MAX_DEFER_MS. Priming an UNSET cache is NEVER forced mid-job
// (the defer there still holds), so a worker that starts logged-out stays anonymous
// until it goes idle, exactly as before.
export const GH_AUTH_TOKEN_MAX_DEFER_MS = Math.max(0, coerceInt(process.env.NANO_GH_TOKEN_MAX_DEFER_MS, 4 * GH_AUTH_TOKEN_TTL_MS));
// The gh subprocesses below must never block on an interactive prompt inside a
// worker (a missing/expired login would otherwise hang the event loop for the
// full timeout). GH_PROMPT_DISABLED fails fast instead; GH_NO_UPDATE_NOTIFIER
// keeps gh's upgrade check out of the captured output.
export const GH_NONINTERACTIVE_ENV = () => ({ ...process.env, GH_PROMPT_DISABLED: '1', GH_NO_UPDATE_NOTIFIER: '1' });
export let ghAuthTokenCache = GH_AUTH_TOKEN_UNSET;
// #470 review: read-only view of the primed cache (no refresh, no spawn).
export function primedGhAuthTokenValue() {
  const c = ghAuthTokenCache;
  return c && c !== GH_AUTH_TOKEN_UNSET && typeof c.token === 'string' && c.token ? c.token : null;
}

// Monotonic generation counter bumped on EVERY write to `ghAuthTokenCache`
// (`writeGhAuthCache` below is the single mutation point). It fences a stale
// async refresh against a newer forced recovery (Copilot review on #293): the
// synchronous clone/push auth-failure recovery (a forced `refreshGhAuthToken({
// force })`) CANNOT await an already-running async timer
// refresh (sync code can't await the `ghAuthRefreshInFlight` promise). So an
// async refresh can read the OLD token, yield across its scopes probe, the sync
// recovery can adopt the ROTATED token in the meantime, and then the async
// refresh's late `adoptGhAuthTokenAsync` would overwrite the cache with its
// now-stale read — resurrecting the revoked credential. `refreshGhAuthTokenAsync`
// snapshots this generation BEFORE it starts reading and `adoptGhAuthTokenAsync`
// refuses to commit when the generation has advanced (a newer definitive write
// landed), so an older read can never clobber a newer forced recovery.
export let ghAuthCacheGeneration = 0;
// The single mutation point for `ghAuthTokenCache`. Every write (adopt, preserve,
// invalidate/reset) goes through here so the generation fence above sees them all.
export function writeGhAuthCache(record) {
  ghAuthTokenCache = record;
  ghAuthCacheGeneration++;
  return record;
}
// Test-only seam: the `gh auth token` reader `refreshGhAuthToken` consults when
// no per-call `run` is injected. Production leaves this unset (the real
// spawnSync of the gh CLI); a test installs a stub so the clone/push
// invalidation-and-retry paths — which refresh through the MODULE cache, not a
// per-call `run` — can rotate the token deterministically. Always a function
// returning a trimmed token-or-null; reset with `resetGhAuthTokenReader()`.
export let ghAuthTokenReader = null;
export function setGhAuthTokenReader(fn) { ghAuthTokenReader = typeof fn === 'function' ? fn : null; }
export function resetGhAuthTokenReader() { ghAuthTokenReader = null; }

// Sentinel distinguishing a TRANSIENT `gh auth token` read failure from a
// definitive logout (Copilot review on #293). The readers used to collapse a
// timeout / spawn error / unrecognised nonzero exit into `null`, which the
// refresh path then adopted as a real "logged out" change — discarding a
// previously usable cached token, stamping the cache fresh with `null`, and
// dropping the worker (and its clone-auth recovery) to anonymous until the next
// interval. A read that returns this sentinel instead means "could not
// determine"; `adoptGhAuthToken*` preserves the prior credential rather than
// wiping it, and only a DEFINITIVE result (a real token, or a confirmed logout)
// ever changes the cache.
export const GH_AUTH_READ_FAILED = Symbol('gh-auth-read-failed');
// gh's not-logged-in signatures ("no oauth token found for github.com",
// "You are not logged into any GitHub hosts"). Matched on stderr ONLY for a
// nonzero exit, so an unrelated nonzero failure (keychain error, transient
// network) stays a transient read failure rather than a spurious logout.
export const GH_LOGGED_OUT_RE = /no oauth token|no token found|not logged in/i;
// Map one completed (or failed) `gh auth token` invocation to:
//   - a trimmed token string → logged in
//   - null → the read DEFINITIVELY established no login (clean exit with empty
//     output, or a nonzero exit whose stderr carries gh's logged-out message)
//   - GH_AUTH_READ_FAILED → the read could not be completed (spawn error,
//     timeout — spawnSync sets `.error` — or a nonzero exit WITHOUT a
//     logged-out signal), so the caller must preserve any prior cached token.
export function classifyGhAuthRead({ error = null, status = null, stdout = '', stderr = '' } = {}) {
  ghAuthLastReadFailure = describeGhAuthReadOutcome({ error, status, stdout, stderr });
  if (error) return GH_AUTH_READ_FAILED;
  if (status === 0) return (String(stdout ?? '').trim()) || null;
  if (GH_LOGGED_OUT_RE.test(String(stderr ?? ''))) return null;
  return GH_AUTH_READ_FAILED;
}

// Issue #467: WHY the last `gh auth token` read produced no token, in plain
// words, so the missing-secret diagnostic names the real cause ("gh not found on
// PATH" — the headless launchd plist PATH lacking /opt/homebrew/bin — versus "gh
// auth token failed: <stderr>") instead of a blanket "keyring locked". null when
// the last read returned a token (or none has run yet).
export let ghAuthLastReadFailure = null;
export function describeGhAuthReadOutcome({ error = null, status = null, stdout = '', stderr = '', path = process.env.PATH } = {}) {
  const errText = (t) => String(t ?? '').replace(/\s+/g, ' ').trim().slice(0, 200);
  if (error) {
    if (error.code === 'ENOENT') return `gh not found on PATH (PATH=${summarizePath(path)})`;
    if (error.code === 'ETIMEDOUT') return 'gh auth token timed out';
    return `gh auth token failed: ${errText(error.message || error.code || error)}`;
  }
  if (status === 0) return String(stdout ?? '').trim() ? null : 'gh auth token printed no token (not logged in)';
  const e = errText(stderr);
  return `gh auth token failed: ${e || `exit ${status}`}`;
}
export function ghAuthLastReadFailureReason() { return ghAuthLastReadFailure; }

export function readGhAuthTokenDefault(timeoutMs = 10_000) {
  let r;
  try {
    r = spawnSync('gh', ['auth', 'token'], { encoding: 'utf8', timeout: Math.max(1, timeoutMs), env: GH_NONINTERACTIVE_ENV() });
  } catch (e) {
    return classifyGhAuthRead({ error: e || new Error('spawn failed') });
  }
  return classifyGhAuthRead({ error: r.error, status: r.status, stdout: r.stdout, stderr: r.stderr });
}

// A short, non-reversible identity for a token so logs/status can show WHEN the
// credential changed (and that two workers hold the SAME one) without ever
// printing a usable fragment of the secret. 12 hex chars of sha256.
export function ghTokenFingerprint(token) {
  if (!token) return null;
  try { return createHash('sha256').update(String(token)).digest('hex').slice(0, 12); }
  catch { return null; }
}

// Read the token's OAuth scopes from the live `X-OAuth-Scopes` response header
// (the issue's own diagnostic). Best-effort and bounded: a single lightweight
// api.github.com ping, failure → null (scopes simply go unreported). The token
// rides the Authorization HEADER — never argv — so it can't leak via `ps`.
export function ghTokenScopes(token, { timeoutMs = 5_000, run = spawnSync } = {}) {
  if (!token) return null;
  try {
    const r = run('gh', ['api', '-i', '--include', 'user'], { encoding: 'utf8', timeout: timeoutMs, env: { ...GH_NONINTERACTIVE_ENV(), GH_TOKEN: token } });
    const out = `${r.stdout || ''}\n${r.stderr || ''}`;
    const m = out.match(/^x-oauth-scopes:\s*(.+)$/im);
    return m ? m[1].trim() : null;
  } catch {
    return null;
  }
}

// Async `gh auth token` read (spawn, never spawnSync) for the periodic refresh
// path — the whole point of the timer is that it must NOT block the worker's
// event loop (and with it the lock heartbeat) while a job runs. Same 10s bound
// and non-interactive env as the sync reader; resolves a trimmed token-or-null.
// `_spawn` is a test-only seam (production uses node:child_process.spawn).
export function readGhAuthTokenAsync({ _spawn = spawn } = {}) {
  return new Promise((resolve) => {
    let child;
    try {
      child = _spawn('gh', ['auth', 'token'], { env: GH_NONINTERACTIVE_ENV() });
    } catch (e) {
      resolve(classifyGhAuthRead({ error: e || new Error('spawn failed') }));
      return;
    }
    let out = '';
    let err = '';
    let settled = false;
    const finish = (token) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(token);
    };
    // Same 10s bound as the sync reader. On expiry SIGTERM the child (matching
    // spawnSync's timeout semantics) and resolve the transient sentinel — a
    // wedged gh must never pin the refresh chain, NOR masquerade as a logout.
    const timer = setTimeout(() => { try { child.kill('SIGTERM'); } catch { /* best effort */ } ghAuthLastReadFailure = 'gh auth token timed out'; finish(GH_AUTH_READ_FAILED); }, 10_000);
    if (typeof timer.unref === 'function') timer.unref();
    child.stdout?.on('data', (d) => { out += d; });
    // stderr is now CAPTURED (not just drained) so classifyGhAuthRead can tell a
    // definitive logout (gh's "no oauth token found" message) from a transient
    // nonzero failure that must preserve the cached credential.
    child.stderr?.on('data', (d) => { err += d; });
    // #467 review: guard BEFORE classifying — classifyGhAuthRead records the
    // failure reason, so a late `close` after a spawn `error` (or after the
    // timeout) must not overwrite the earlier, more precise diagnostic.
    child.on('error', (e) => { if (!settled) finish(classifyGhAuthRead({ error: e })); });
    child.on('close', (code) => { if (!settled) finish(classifyGhAuthRead({ status: code, stdout: out, stderr: err })); });
  });
}

// Async scopes probe mirroring ghTokenScopes (same 5s default bound, same
// header parse, same GH_TOKEN-in-env delivery so the token never touches argv).
// `_spawn` is a test-only seam.
export function ghTokenScopesAsync(token, { timeoutMs = 5_000, _spawn = spawn } = {}) {
  if (!token) return Promise.resolve(null);
  return new Promise((resolve) => {
    let child;
    try {
      child = _spawn('gh', ['api', '-i', '--include', 'user'], { env: { ...GH_NONINTERACTIVE_ENV(), GH_TOKEN: token } });
    } catch {
      resolve(null);
      return;
    }
    let out = '';
    let settled = false;
    const finish = (scopes) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(scopes);
    };
    const timer = setTimeout(() => { try { child.kill('SIGTERM'); } catch { /* best effort */ } finish(null); }, timeoutMs);
    if (typeof timer.unref === 'function') timer.unref();
    child.stdout?.on('data', (d) => { out += d; });
    child.stderr?.on('data', (d) => { out += d; });
    child.on('error', () => finish(null));
    child.on('close', () => {
      const m = out.match(/^x-oauth-scopes:\s*(.+)$/im);
      finish(m ? m[1].trim() : null);
    });
  });
}

// A snapshot of the cached token's observable identity for logs and the
// supervisor activity marker. Never carries the token value. `ageMs` is the
// TOKEN's age (since this value was first seen); `lastCheckAgoMs` is how long
// ago gh was last consulted (TTL freshness). Returns null when the cache has
// never been populated (a worker that has not primed yet).
export function ghAuthTokenInfo(now = Date.now()) {
  const c = ghAuthTokenCache;
  if (c === GH_AUTH_TOKEN_UNSET) return null;
  return {
    present: c.token != null,
    fingerprint: c.fingerprint ?? null,
    scopes: c.scopes ?? null,
    since: c.since ?? null,
    ageMs: Number.isFinite(c.since) ? Math.max(0, now - c.since) : null,
    lastCheckAgoMs: Number.isFinite(c.lastCheck) ? Math.max(0, now - c.lastCheck) : null,
  };
}

// One-line, token-free description for logs: `gho_…` →
// "gh auth token: fingerprint ab12cd34ef56 (scopes: gist, read:org, repo; age 2m)".
export function describeGhAuthToken(info) {
  if (!info) return 'gh auth token: (not yet read)';
  if (!info.present) return 'gh auth token: none (gh missing or not logged in)';
  const bits = [];
  bits.push(`fingerprint ${info.fingerprint || 'unknown'}`);
  bits.push(info.scopes ? `scopes: ${info.scopes}` : 'scopes: unknown');
  if (info.ageMs != null) bits.push(`age ${formatDuration(info.ageMs)}`);
  return `gh auth token: ${bits.join('; ')}`;
}
