// @ts-check
/** @typedef {import('../types/c8ctl-sdk.ts').CamundaClient} CamundaClient */
// Engine auth resolution, transient fetch retry, auth-failure detection and engine base URLs. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { isHttpAuthError } from '../lib/http-auth-status.mjs';
import { join } from 'node:path';
import { lookup as dnsLookup } from 'node:dns/promises';
import { AsyncLocalStorage } from 'node:async_hooks';
import { createDiskXmlCache, withDiskXmlCache, xmlCacheDirFor } from '../xml-cache.mjs';
import { DEFAULT_NANO_URL, getStateHome } from '../lib/paths.mjs';
import { readConfig } from '../lib/config.mjs';

// The broker REST base URL + optional bearer the harness uses to fetch resource
// content — the SAME nano endpoint the worker already talks to (env wins over
// persisted config, falling back to the default localhost port). A local nano
// cluster is unauthenticated, so the token is optional; when set (e.g. against a
// secured gateway) it is sent as a Bearer credential.
// Same-origin test for two URLs (protocol + host + port). Returns false if
// either string is missing or unparseable, so a token is never forwarded to an
// endpoint we can't positively confirm matches.
export function sameOrigin(a, b) {
  if (!a || !b) return false;
  try {
    // Compare with any FQDN trailing dot removed (`h.example.` and `h.example`
    // name the same host, issue #408) so a dotted profile keeps its credentials
    // while a genuinely different host still mismatches.
    return new URL(stripTrailingDotHost(a)).origin === new URL(stripTrailingDotHost(b)).origin;
  } catch {
    return false;
  }
}

export function resolveBrokerRestConfig(env = process.env, opts = {}) {
  // readConfig() swallows parse/IO errors and never throws (returns {}), so no
  // local try/catch is needed here. `opts.config` injects the config (tests).
  const cfg = opts.config || readConfig() || {};
  // `opts.baseUrl` lets a caller pin the effective base (e.g. the active c8ctl
  // profile's REST address — see resolveAutoRestConfig) while still running it
  // through the SAME token same-origin gate below, so the token logic stays
  // single-sourced (never duplicated per call site).
  const baseUrl =
    opts.baseUrl ||
    env.NANO_REST_URL ||
    env.NANO_BASE_URL ||
    cfg.nanoUrl ||
    DEFAULT_NANO_URL;
  // Engine REST auth (issue #466): ONLY an explicit NANO_REST_TOKEN. The
  // agentic channel secret is an app identity, never an engine credential — it
  // used to be forwarded here when agenticUrl was same-origin with the engine,
  // which REPLACED the profile's Basic/OAuth Authorization (401 behind a front
  // door). With no explicit token, callers fall through to the profile auth.
  const token = env.NANO_REST_TOKEN || '';
  return { baseUrl, token };
}

// The agentic channel secret for an AGENTIC-channel request (WS upgrade, hub
// discovery) to `targetUrl`, only when it is same-origin with the agentic URL
// (never leaked cross-origin). Issue #466: this is a channel identity, never
// engine REST auth — resolveBrokerRestConfig no longer returns it.
export function resolveSameOriginAgenticSecret(env = process.env, targetUrl, opts = {}) {
  const cfg = opts.config || readConfig() || {};
  const agenticToken = env.NANO_AGENTIC_SECRET
    || cfg.agenticSecret
    || env.NANO_AGENTIC_TOKEN
    || cfg.agenticToken
    || '';
  const agenticUrl =
    env.NANO_AGENTIC_URL ||
    cfg.agenticUrl ||
    cfg.nanoUrl ||
    env.NANO_BASE_URL ||
    DEFAULT_NANO_URL;
  return agenticToken && sameOrigin(targetUrl, agenticUrl) ? agenticToken : '';
}

// Resolve the C8 REST config the `--auto` engine-read reader is built from.
// This is the job-type-read analogue of resolveLinkedPromptSource: an explicit
// NANO_REST_URL / NANO_BASE_URL / cfg.nanoUrl override still wins (operator
// escape hatch), but with NONE of those set the base is derived from the SAME
// c8ctl client that activates jobs (its getConfig().restAddress) rather than the
// localhost default — so a worker that can activate jobs against a profile
// engine can also read the deployed job types from it. Without this, an `--auto`
// worker on an active remote profile reads from http://localhost:8080, finds no
// engine, discovers 0 job types, and crash-loops (jwulf/c8ctl-plugin-nano#93).
// Falls back to resolveBrokerRestConfig's localhost default only when the client
// exposes no usable restAddress. The token same-origin gate lives in
// resolveBrokerRestConfig (re-run against the profile base), never duplicated.
export function resolveAutoRestConfig(camunda, env = process.env) {
  // Derive the base from the single canonical resolver (explicit override →
  // profile restAddress → localhost), then run it through resolveBrokerRestConfig
  // so the token same-origin gate stays single-sourced. resolveWorkerEngineBase
  // always returns a base, so opts.baseUrl always pins it here.
  const baseUrl = resolveWorkerEngineBase(camunda, env);
  return resolveBrokerRestConfig(env, { baseUrl });
}

// Single source of truth for auth headers on hand-rolled engine REST requests
// (issue #315). Precedence:
//   1. Explicit ready-made `authHeaders` map (or per-call resolver function)
//   2. Bare REST bearer `token` (e.g. `restConfig.token` / `NANO_REST_TOKEN`)
//   3. The activating SDK client's `camunda.getAuthHeaders()`, resolved PER CALL
//      (so rotating OAuth tokens refresh and basic-auth / none profiles work
//      identically to the SDK's own job-activation calls).
//
// Returns a per-call async resolver `() => Promise<Record<string, string> | undefined>`
// when auth is configured (or `undefined` when no auth source is present). Guarded
// so an older/atypical SDK client degrades cleanly to unauthenticated rather than
// throwing.
//
// Same-origin gate (PR #316 review): when a `targetUrl` is supplied, the
// IMPLICIT SDK credentials (step 3) are only forwarded when `targetUrl` is
// same-origin as the SDK client's own `getConfig().restAddress`. An operator
// override (NANO_REST_URL / NANO_BASE_URL / cfg.nanoUrl) pointing at another
// host therefore never receives the profile's Basic password / OAuth token;
// explicit destination credentials (steps 1-2) still apply cross-origin. Fails
// closed: an unreadable/absent restAddress forwards nothing.
/**
 * @param {Partial<CamundaClient> | null | undefined} camunda
 * @param {string | URL | null | undefined} targetUrl
 */
export function sdkCredentialsAllowedFor(camunda, targetUrl) {
  if (targetUrl === undefined || targetUrl === null) return true;
  if (!camunda || typeof camunda.getConfig !== 'function') return false;
  try {
    const restAddress = camunda.getConfig()?.restAddress;
    return typeof restAddress === 'string' && sameOrigin(String(targetUrl), restAddress);
  } catch {
    return false;
  }
}

// The profile's NANOBPM_API_TOKEN is a profile credential too: when a profile
// restAddress is known, only send it same-origin (an override to another host
// must not receive it). With no known profile address (standalone discovery)
// there is nothing to compare, so it is allowed.
/**
 * @param {Partial<CamundaClient> | null | undefined} camunda
 * @param {string | URL | null | undefined} targetUrl
 */
export function profileTokenAllowedFor(camunda, targetUrl) {
  if (targetUrl === undefined || targetUrl === null) return true;
  let restAddress;
  try {
    restAddress = camunda && typeof camunda.getConfig === 'function' ? camunda.getConfig()?.restAddress : undefined;
  } catch {
    return false;
  }
  if (typeof restAddress !== 'string' || !restAddress.trim()) return true;
  return sameOrigin(String(targetUrl), restAddress);
}

/**
 * @param {{ camunda?: Partial<CamundaClient> | null, token?: string, authHeaders?: Record<string, string> | (() => Record<string, string> | Promise<Record<string, string>>), targetUrl?: string | URL }} [opts]
 */
export function createEngineAuthResolver({ camunda, token, authHeaders, targetUrl } = {}) {
  if (typeof authHeaders === 'function') {
    return async () => {
      try {
        const h = await authHeaders();
        return h && typeof h === 'object' ? h : undefined;
      } catch {
        return undefined;
      }
    };
  }
  if (authHeaders && typeof authHeaders === 'object') {
    const fixed = { ...authHeaders };
    return async () => fixed;
  }
  if (token) {
    const fixed = { Authorization: `Bearer ${token}` };
    return async () => fixed;
  }
  if (camunda && typeof camunda.getAuthHeaders === 'function' && sdkCredentialsAllowedFor(camunda, targetUrl)) {
    return async () => {
      try {
        const h = await camunda.getAuthHeaders();
        return h && typeof h === 'object' ? h : undefined;
      } catch {
        return undefined;
      }
    };
  }
  return undefined;
}

// ── Transient engine-fetch retry (issue #323) ──────────────────────────────
// Hand-rolled (non-activation) engine REST fetches open a fresh TLS connection
// after an idle gap; a relay ingress (e.g. a public relay of an overlay network) intermittently
// resets new handshakes. Retry those transient connection errors and
// 429/502/503/504 with jittered exponential backoff. 4xx (incl. 401/403) is
// never retried. The caller's `signal` (its whole-read timeout) stays the outer
// bound: an aborted signal stops retrying immediately.
export const TRANSIENT_FETCH_CODES = new Set([
  'ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT', 'EPIPE', 'UND_ERR_SOCKET',
  'UND_ERR_CONNECT_TIMEOUT', 'EAI_AGAIN', 'ENETUNREACH', 'EHOSTUNREACH',
]);
export const TRANSIENT_FETCH_STATUSES = new Set([429, 502, 503, 504]);
export const ENGINE_FETCH_RETRY_DEFAULTS = { attempts: 4, baseMs: 250, maxMs: 4000 };

// Walk a bounded `cause` chain and return the first `{ code, message }` found
// below the top-level error (the top `fetch failed` message hides the reason).
export function fetchErrorCause(err) {
  let cur = err && err.cause;
  for (let i = 0; cur && i < 5; i++, cur = cur.cause) {
    const code = cur.code ? String(cur.code) : '';
    const message = cur.message ? String(cur.message) : '';
    if (code || message) return { code, message };
  }
  return null;
}

// `fetch failed` → `fetch failed (ECONNRESET: Client network socket …)`.
export function describeFetchError(err) {
  const base = err && err.message ? String(err.message) : String(err);
  const c = fetchErrorCause(err);
  if (!c) return base;
  const detail = [c.code, c.message].filter(Boolean).join(': ');
  if (!detail || base.includes(detail)) return base;
  return `${base} (${detail})`;
}

export function isTransientFetchError(err) {
  if (!err || (err.name === 'AbortError')) return false;
  if (err.code && TRANSIENT_FETCH_CODES.has(String(err.code))) return true;
  let cur = err.cause;
  for (let i = 0; cur && i < 5; i++, cur = cur.cause) {
    if (cur.code && TRANSIENT_FETCH_CODES.has(String(cur.code))) return true;
    if (/before secure TLS connection was established|socket hang up/i.test(String(cur.message || ''))) return true;
  }
  return false;
}

export function engineRetryDelayMs(attempt, { baseMs, maxMs }, random = Math.random) {
  const exp = Math.min(maxMs, baseMs * 2 ** attempt);
  return Math.round(exp / 2 + random() * (exp / 2));
}

export function abortableSleep(ms, signal) {
  return new Promise((resolve) => {
    if (signal && signal.aborted) return resolve();
    let onAbort;
    const t = setTimeout(() => { if (signal) signal.removeEventListener('abort', onAbort); resolve(); }, ms);
    if (signal) {
      onAbort = () => { clearTimeout(t); resolve(); };
      signal.addEventListener('abort', onAbort, { once: true });
    }
  });
}

// Wrap a fetch so transient failures are retried. On final failure the thrown
// error's message carries the cause code/message (`describeFetchError`).
export function withTransientFetchRetry(fetchImpl, opts = {}) {
  const baseFetch = typeof fetchImpl === 'function' ? fetchImpl : ((input, init) => globalThis.fetch(input, init));
  const cfg = { ...ENGINE_FETCH_RETRY_DEFAULTS, ...opts };
  const sleep = typeof opts.sleep === 'function' ? opts.sleep : abortableSleep;
  return async (input, init = {}) => {
    const signal = init && init.signal;
    for (let attempt = 0; ; attempt++) {
      // Never start a RETRY once the caller has aborted (e.g. the `--auto` read
      // deadline fired during a backoff sleep) — no orphan background attempts.
      // The first attempt still goes to the underlying fetch, which owns its
      // own aborted-signal semantics.
      if (attempt > 0 && signal && signal.aborted) throw signal.reason instanceof Error ? signal.reason : new Error('engine fetch aborted');
      const last = attempt >= cfg.attempts - 1;
      let res;
      try {
        res = await baseFetch(input, init);
      } catch (err) {
        if (last || (signal && signal.aborted) || !isTransientFetchError(err)) {
          const msg = describeFetchError(err);
          if (err && typeof err === 'object' && msg !== err.message) {
            try { err.message = msg; } catch { /* frozen */ }
            if (err.message !== msg) throw new Error(msg, { cause: err });
          }
          throw err;
        }
        if (typeof opts.onRetry === 'function') opts.onRetry({ attempt: attempt + 1, reason: describeFetchError(err) });
        await sleep(engineRetryDelayMs(attempt, cfg), signal);
        continue;
      }
      if (!last && res && TRANSIENT_FETCH_STATUSES.has(res.status) && !(signal && signal.aborted)) {
        try { if (res.body && typeof res.body.cancel === 'function') await res.body.cancel(); } catch { /* best effort */ }
        if (typeof opts.onRetry === 'function') opts.onRetry({ attempt: attempt + 1, reason: `HTTP ${res.status}` });
        await sleep(engineRetryDelayMs(attempt, cfg), signal);
        continue;
      }
      return res;
    }
  };
}

// Detect a 401/403 authentication/authorization failure from an engine REST
// error, used to surface a loud, distinct auth-misconfigured warning on
// reconcile / `--auto` initial read (issue #315). Classifies ONLY from a
// structured HTTP status in the cause chain (the C8 REST reader attaches
// `err.status`), the same rule as the supervisor's `isAuthError` (issue #625):
// message text such as `HTTP 403` is never inspected.
export function isEngineAuthError(err) {
  return isHttpAuthError(err);
}

// Build the live C8 v2 REST reader from the broker REST config. `httpC8RestReader`
// appends `/process-definitions/...` to its `restAddress`, and the C8 v2 API is
// mounted under `/v2` on the broker (same base the linked-resource fetch uses),
// so the reader's address is `<baseUrl>/v2`. Auth headers are injected per call
// via `withEngineAuthFetch` (using the same `createEngineAuthResolver` source as
// the engine client and linked-resource fetch — covering basic auth, OAuth, bare
// bearer token, and unauthenticated local clusters, issue #315). The demand
// module is imported lazily through the single agentic surface (`agentic.mjs`)
// so the whole agentic module graph only loads when `--auto` is actually used.
//
// Cancellation: `httpC8RestReader` does not thread an AbortSignal, so the
// reader's methods accept an optional trailing `signal` which is carried to the
// (retrying) fetch through an AsyncLocalStorage scope — merged with any
// reader-wide `signal` option. An aborted read therefore stops retrying instead
// of running its backoff schedule in the background (PR #324 review).
export const readerSignalScope = new AsyncLocalStorage();
export function combineSignals(...signals) {
  const live = signals.filter(Boolean);
  if (live.length <= 1) return live[0];
  return AbortSignal.any(live);
}
// Root of the host-shared on-disk BPMN XML cache (issue #445); `null` when
// disabled with NANO_XML_CACHE=off.
export function defaultXmlCacheRoot(env = process.env) {
  if (/^(?:0|off|false|no)$/i.test(String(env.NANO_XML_CACHE || '').trim())) return null;
  return join(getStateHome(), 'xml-cache');
}

// Wrap a raw reader with the disk XML cache for `engineUrl` (issue #445), or
// return it unchanged when `xmlCacheRoot` is falsy.
export function withXmlCacheRoot(reader, xmlCacheRoot, engineUrl) {
  if (!xmlCacheRoot) return reader;
  return withDiskXmlCache(reader, createDiskXmlCache(xmlCacheDirFor(xmlCacheRoot, engineUrl)));
}

// Strip a trailing dot from the host of a URL (an absolute FQDN such as
// `engine.example.com.`). On a non-VPN resolver the dotted name can resolve to a
// foreign (captive-portal) gateway and fail TLS altname checks (issue #408).
// Non-URL strings are returned unchanged.
export function stripTrailingDotHost(url) {
  const s = String(url ?? '');
  return s.replace(/^([a-z][a-z0-9+.-]*:\/\/(?:[^@/?#]*@)?)([^/?#:\[\]]+?)\.+(?=[:/?#]|$)/i, '$1$2');
}

const TLS_ERROR_CODE = /^(ERR_TLS_|ERR_SSL_|CERT_|UNABLE_TO_|SELF_SIGNED|DEPTH_ZERO|UNABLE_TO_VERIFY)/;

// True when a fetch error (or any cause) is a TLS / certificate failure.
export function isTlsFetchError(err) {
  for (let cur = err, i = 0; cur && i < 6; i++, cur = cur.cause) {
    if (cur.code && TLS_ERROR_CODE.test(String(cur.code))) return true;
    if (/altnames|certificate/i.test(String(cur.message || cur.reason || ''))) return true;
  }
  return false;
}

// On a TLS/cert error, describe the failure naming the host and the address it
// resolved to, so an operator can spot a DNS hijack (issue #408). Returns null
// when the error is not TLS-related. `lookup` is injectable for tests.
// `signal` bounds the diagnostic lookup: when it aborts (the caller's fetch
// budget expired) the lookup is abandoned and reported as timed out.
/**
 * @param {any} err
 * @param {string} url
 * @param {{ lookup?: Function, signal?: AbortSignal }} [opts]
 */
export async function describeTlsFetchFailure(err, url, { lookup = dnsLookup, signal } = {}) {
  if (!isTlsFetchError(err)) return null;
  let host = '';
  try { host = new URL(String(url)).hostname; } catch { return null; }
  let resolved;
  try {
    if (signal && signal.aborted) throw Object.assign(new Error('aborted'), { code: 'ETIMEOUT' });
    let onAbort;
    const aborted = signal ? new Promise((_, rej) => {
      onAbort = () => rej(Object.assign(new Error('aborted'), { code: 'ETIMEOUT' }));
      signal.addEventListener('abort', onAbort, { once: true });
    }) : null;
    let r;
    try {
      r = await (aborted ? Promise.race([lookup(host, { all: true }), aborted]) : lookup(host, { all: true }));
    } finally {
      if (onAbort) signal.removeEventListener('abort', onAbort);
    }
    const addrs = (Array.isArray(r) ? r : [r]).map((a) => (a && a.address) || a).filter(Boolean);
    resolved = addrs.length ? addrs.join(', ') : 'no address';
  } catch (e) {
    resolved = `lookup failed: ${e && e.code ? e.code : (e && e.message) || e}`;
  }
  return `TLS error for host ${host} (resolved to ${resolved}): ${describeFetchError(err)} — check DNS: the host may resolve to a foreign gateway`;
}

// Build the content endpoint. Per issue #63 / nano-bpm #759 the non-binary
// `/content` variant is deprecated for non-RPA types (Markdown → 406), so the
// worker always fetches `/content/binary`.
export function resourceContentUrl(baseUrl, resourceKey) {
  const base = stripTrailingDotHost(String(baseUrl || '').replace(/\/+$/, ''));
  return `${base}/v2/resources/${encodeURIComponent(String(resourceKey))}/content/binary`;
}

// Normalize a client-configured REST address for use as a linked-resource fetch
// base. The SDK's restAddress may or may not already include the `/v2` API
// prefix (CAMUNDA_REST_ADDRESS accepts either); resourceContentUrl re-adds it,
// so strip a trailing `/v2` (and any trailing slashes) to avoid a double `/v2`.
export function normalizeRestBase(addr) {
  return stripTrailingDotHost(String(addr || '')).replace(/\/+$/, '').replace(/\/v2$/i, '');
}

// The ONE place that answers "what engine base does this worker use?" — the
// single source of truth for the worker's engine-base precedence chain:
//
//   explicit override (NANO_REST_URL → NANO_BASE_URL → persisted cfg.nanoUrl)
//     → active c8ctl profile restAddress (the client that activates jobs)
//     → localhost default (DEFAULT_NANO_URL).
//
// Every worker engine reference derives from this (derivation over duplication):
// the `--auto` job-type read (resolveAutoRestConfig, injecting it into the
// resolveBrokerRestConfig token gate), the linked-prompt fetch
// (resolveLinkedPromptSource), the `supervisor status` engine column
// (workerEngine), and the agentic visibility channel base (resolveAgenticConfig).
// Before this existed the chain was hand-copied at each site and the agentic copy
// silently lost the profile fallback, so a profile-only remote worker degraded to
// its own localhost and never enrolled (jwulf/c8ctl-plugin-nano#107, sibling of
// #93/#99). Sharing this resolver fixes that by construction and removes the
// drift surface. The token same-origin gate stays in resolveBrokerRestConfig,
// never duplicated here.
export function resolveWorkerEngineBase(camunda, env = process.env) {
  // readConfig() swallows parse/IO errors and returns {} — never throws.
  const cfg = readConfig() || {};
  const explicit = env.NANO_REST_URL || env.NANO_BASE_URL || cfg.nanoUrl;
  if (explicit) return normalizeRestBase(explicit);
  if (camunda && typeof camunda.getConfig === 'function') {
    try {
      const profileBase = normalizeRestBase(camunda.getConfig()?.restAddress);
      if (profileBase) return profileBase;
    } catch {
      // degrade to the localhost default below rather than throw
    }
  }
  return DEFAULT_NANO_URL;
}

// The engine authority reported in the supervisor activity marker's ENGINE
// column (#99): the base the worker actually POLLS JOBS from. The SDK job worker
// (`camunda.createJobWorker`) activates jobs against the client's OWN profile
// restAddress — which is NOT affected by the explicit NANO_REST_URL / NANO_BASE_URL
// / cfg.nanoUrl overrides that resolveWorkerEngineBase prefers for auxiliary REST
// reads (linked prompts, `--auto` reads, agentic channel). Reporting an override
// there would make the ENGINE column claim an engine the worker is not polling,
// violating supervisorEngineCell's "engine this worker polls jobs from" contract.
// So prefer the profile restAddress (the polling engine) and fall back to the
// canonical resolver only when the client exposes no usable base.
export function resolveWorkerPollEngineBase(camunda, env = process.env) {
  if (camunda && typeof camunda.getConfig === 'function') {
    try {
      const profileBase = normalizeRestBase(camunda.getConfig()?.restAddress);
      if (profileBase) return profileBase;
    } catch {
      // degrade to the canonical resolver below rather than throw
    }
  }
  return resolveWorkerEngineBase(camunda, env);
}

// Issue #333: the serving-nothing check must read deployments from the engine the
// worker POLLS (`workerEngine`), not the auxiliary-read override `restConfig` may
// point at. An explicit NANO_REST_TOKEN only follows when the auxiliary base is
// same-origin with the poll engine; otherwise the implicit SDK credentials (gated
// same-origin against the SDK's own restAddress) authenticate the read.
export function resolvePollEngineRestConfig(restConfig, workerEngine) {
  const base = workerEngine || restConfig?.baseUrl;
  let sameOrigin = false;
  try { sameOrigin = new URL(base).origin === new URL(restConfig?.baseUrl).origin; } catch { sameOrigin = false; }
  return { baseUrl: base, token: sameOrigin ? (restConfig?.token || '') : '' };
}
