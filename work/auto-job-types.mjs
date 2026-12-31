import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash } from 'node:crypto';
import { mkdirSync, openSync, closeSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { countEngineRead, markCachedRead } from '../lib/engine-read-stats.mjs';
// `nano work --auto` engine-read enrolment: agent task leaves, engine REST auth and readers. Moved from c8ctl-plugin.js.

import { DEFAULT_XML_FETCH_CONCURRENCY, mapSettledBounded } from '../xml-cache.mjs';
import { AUTO_ENGINE_READ_TIMEOUT_MS, DEFAULT_NANO_URL } from '../lib/paths.mjs';
import { searchDefinitionKeys } from './definition-search.mjs';
import { combineSignals, createEngineAuthResolver, profileTokenAllowedFor, readerSignalScope, resolveSameOriginAgenticSecret, withTransientFetchRetry, withXmlCacheRoot } from './engine-fetch.mjs';
import { AGENT_TASK_AUTO_SUBSCRIBE_PROP, AGENT_TASK_PROTOCOL_PROP, externalAgentElementIds, serviceTaskElementIds, serviceTaskIsDecision, serviceTaskOptsOutOfAutoSubscribe } from './auto-enrol.mjs';

// ---- Linked resources → live agent prompt (issue #63) ----------------------
// A job's `linkedResources` activation header carries KEYS (not content); the
// worker resolves each to the LATEST deployed bytes over the broker REST API, so
// an agent prompt can be updated by redeploying one Markdown resource — no
// process redeploy, no harness restart.



// ---------------------------------------------------------------------------
// `nano work --auto`: zero-config engine-read enrolment (issue #66).
//
// Subscribe a generic worker to ALL deployed *agent* job types by reading the
// demand straight from the engine (C8 REST) the worker already talks to — no
// capability, no app enrol endpoint, no hub rendezvous. The engine is the
// guaranteed shared rendezvous: if a worker can execute an app's agent jobs at
// all, it and the app are already on the same engine, so "what agent job types
// exist" is answerable from that engine alone.
//
// `@nanobpm/agentic/demand` already reads deployed `taskDefinition` leaves over
// C8 REST (`process-definitions/search` → `/{key}/xml`): `scanTaskDefinitions(xml)`
// yields every service-task leaf with its `taskType`/`process`/`elementId`. Since
// issue #235 the SINGLE auto-discovery convention is the external-agent marker
// `<zeebe:agentDefinition agentType="external">` (see below), not the earlier
// linked-prompt `agentic` flag or the legacy `io.nanobpm.agentTask` header. Not
// every service task is an agent task — plain connectors and record-keepers (e.g.
// `pr.record-plan`) carry no marker and are ordinary workers.
//
// Per AGENTS.md "Derivation Over Duplication: No Drift Surfaces", the authoritative
// task-type / process derivation still comes from `scanTaskDefinitions`; the plugin
// only supplements the "is this an external agent task?" answer locally until the
// package exposes an `external` leaf flag (`scanAgentTaskLeaves` prefers it when
// present). Advertise the raw job-type string the engine matches (`senior:plan`)
// verbatim — colon-named types are NOT forced through the agentic dot-grammar.
// ---------------------------------------------------------------------------


// The set of service-task element ids in `xml` opted out of `--auto`
// (`io.nanobpm.agentTask.autoSubscribe = "false"`).
export function autoSubscribeOptOutElementIds(xml) {
  return serviceTaskElementIds(xml, AGENT_TASK_AUTO_SUBSCRIBE_PROP, serviceTaskOptsOutOfAutoSubscribe);
}


// The set of service-task element ids in `xml` marked as decision tasks.
export function decisionTaskElementIds(xml) {
  return serviceTaskElementIds(xml, AGENT_TASK_PROTOCOL_PROP, serviceTaskIsDecision);
}

// Scan one deployed BPMN document for its `--auto`-eligible *agent* task-definition
// leaves: the subset of `@nanobpm/agentic` `demand.scanTaskDefinitions(xml)` leaves
// that carry the single-convention external-agent marker (issue #235) — preferring
// a package-supplied `leaf.external` flag, falling back to the local
// `externalAgentElementIds` scan — MINUS any leaf that opts out via
// `io.nanobpm.agentTask.autoSubscribe="false"`. Returns `{ taskType, process }`
// leaves in first-occurrence order. The published `scanTaskDefinitions` is INJECTED
// so this stays a pure, synchronous function; `readDeployedAgentJobTypes` supplies
// the real one from the lazily-imported demand surface (`agentic.mjs`).
// `protocol` (the worker's harness protocol), when given, keeps only the leaves
// that worker can run: decision tasks for `decide`, every other task otherwise.
export function scanAgentTaskLeaves(xml, scanTaskDefinitions, { protocol, includeOptOuts = false } = {}) {
  if (typeof scanTaskDefinitions !== 'function') {
    throw new TypeError(
      'scanAgentTaskLeaves: `scanTaskDefinitions` must be an injected function ' +
        `(got ${typeof scanTaskDefinitions}); pass demand.scanTaskDefinitions from ./agentic.mjs`
    );
  }
  const src = String(xml || '');
  const externalIds = externalAgentElementIds(src);
  const optedOutIds = includeOptOuts ? new Set() : autoSubscribeOptOutElementIds(src);
  const decisionIds = protocol === undefined ? null : decisionTaskElementIds(src);
  return scanTaskDefinitions(src)
    // A package-supplied boolean `leaf.external` is AUTHORITATIVE: `false` is not
    // the same as absent — it explicitly classifies the leaf as non-external, so
    // it must exclude the leaf even when the local marker scan sees the marker.
    // Fall back to the local `externalAgentElementIds` scan ONLY when the package
    // does not supply a boolean flag.
    .filter((leaf) =>
      typeof leaf.external === 'boolean' ? leaf.external : externalIds.has(leaf.elementId))
    .filter((leaf) => !optedOutIds.has(leaf.elementId))
    .filter((leaf) => decisionIds === null || decisionIds.has(leaf.elementId) === (protocol === 'decide'))
    .map((leaf) => ({ taskType: leaf.taskType, process: leaf.process }));
}

// Read the distinct deployed *agent* job types through a demand C8RestReader
// seam: enumerate the deployed definitions, fetch each one's BPMN XML, scan the
// agent leaves, and return the distinct job types in first-occurrence order. An
// optional `scope` narrows to one app/network — kept only when the leaf's
// `bpmn:process` id equals or is prefixed by the scope string.
export async function readDeployedAgentJobTypes(reader, { scope = '', protocol, includeOptOuts, concurrency = DEFAULT_XML_FETCH_CONCURRENCY, signal, onPartial, collected } = {}) {
  const { demand } = await import('../agentic.mjs');
  const keys = await reader.searchProcessDefinitionKeys(signal);
  // Issue #445: fetch with bounded concurrency and keep partial progress — one
  // failed fetch no longer throws away every other definition (the disk XML cache
  // behind the default reader keeps what was fetched for the next pass too).
  // `collected` (optional) receives each XML as it lands, so a caller whose
  // deadline expires mid-crawl can still use what completed (PR #450 review).
  if (collected) collected.total = keys.length;
  const settled = await mapSettledBounded(keys, concurrency, async (key) => {
    const xml = await reader.getProcessDefinitionXml(key, signal);
    if (collected) collected.xmls.push(xml);
    return xml;
  }, { signal });
  const failed = settled.filter((r) => r.status === 'rejected');
  if (failed.length > 0 && failed.length === settled.length) throw failed[0].reason;
  if (failed.length > 0 && typeof onPartial === 'function') {
    onPartial({ failed: failed.length, total: keys.length, error: failed[0].reason });
  }
  return agentJobTypesFromXmls(settled.filter((r) => r.status === 'fulfilled').map((r) => r.value), { scope, protocol, includeOptOuts, demand });
}

// Distinct agent job types (first-occurrence order) across BPMN XML documents.
export function agentJobTypesFromXmls(xmls, { scope = '', protocol, includeOptOuts, demand }) {
  const seen = new Set();
  const out = [];
  for (const xml of xmls) {
    for (const leaf of scanAgentTaskLeaves(xml, demand.scanTaskDefinitions, { protocol, includeOptOuts })) {
      if (scope && !(leaf.process === scope || leaf.process.startsWith(scope))) continue;
      if (seen.has(leaf.taskType)) continue;
      seen.add(leaf.taskType);
      out.push(leaf.taskType);
    }
  }
  return out;
}


/**
 * Issue #463: the single precedence for engine REST/WS credentials on a target
 * already proven to be the engine origin: caller `authHeaders` > explicit
 * `NANO_REST_TOKEN` > profile (SDK) Authorization > `NANOBPM_API_TOKEN` >
 * the implicit same-origin agentic channel secret (last: it is a channel
 * identity, so it must never shadow a real API credential).
 */
export async function resolveEngineRestAuthHeaders({ camunda, authHeaders, env = process.env, targetUrl, channelSecretFallback = false } = {}) {
  const hasAuthz = (h) => !!h && typeof h === 'object' && Object.keys(h).some((k) => k.toLowerCase() === 'authorization');
  if (authHeaders) {
    const r = createEngineAuthResolver({ authHeaders });
    return r ? await r() : undefined;
  }
  const explicit = typeof env.NANO_REST_TOKEN === 'string' ? env.NANO_REST_TOKEN.trim() : '';
  if (explicit) return { Authorization: `Bearer ${explicit}` };
  const profile = createEngineAuthResolver({ camunda, targetUrl });
  let h = profile ? await profile() : undefined;
  if (hasAuthz(h)) return h;
  const apiToken = profileTokenAllowedFor(camunda, targetUrl) && typeof env.NANOBPM_API_TOKEN === 'string' ? env.NANOBPM_API_TOKEN.trim() : '';
  // Issue #466: the agentic channel secret is never engine REST auth; only the
  // agentic channel legs (WS upgrade, hub discovery) opt into it, last resort.
  const fallback = apiToken || (channelSecretFallback ? resolveSameOriginAgenticSecret(env, targetUrl) : '');
  if (fallback) h = { ...(h && typeof h === 'object' ? h : {}), Authorization: `Bearer ${fallback}` };
  return h && typeof h === 'object' && Object.keys(h).length > 0 ? h : undefined;
}


// Wrap a `fetch` implementation so every outgoing engine REST request receives
// per-call auth headers from `createEngineAuthResolver` (issue #315). Used by
// `defaultC8RestReader` (so `@nanobpm/agentic`'s `httpC8RestReader` — which
// only natively accepts a static bearer `token` — sends basic-auth / OAuth /
// rotating SDK headers on both `POST /process-definitions/search` and
// `GET /process-definitions/{key}/xml`). Caller-supplied headers are preserved
// while auth headers from the resolver are merged in (avoiding duplicate
// case-variant `authorization` / `Authorization` keys).
export function withEngineAuthFetch(fetchImpl, authOpts) {
  // Transient connection errors / 429/502/503/504 are retried (issue #323).
  const baseFetch = withTransientFetchRetry(fetchImpl, (authOpts && authOpts.retry) || {});
  const resolveAuth = createEngineAuthResolver(authOpts);
  if (!resolveAuth) return baseFetch;
  return async (input, init = {}) => {
    // Race auth resolution against the caller's abort signal (PR #316 review):
    // a stalled SDK credential refresh (e.g. a hung OAuth token endpoint) must
    // not outlive the fetch's own timeout — otherwise an optional, time-boxed
    // caller like hub discovery (`fetchTimeoutMs`) stays pending on the auth
    // promise even after its AbortController fires, wedging worker startup.
    // On abort we proceed WITHOUT auth headers (matching the resolver's own
    // fail-open catch) so the request still honours its deadline. The loser is
    // listener-cleaned and .catch()-swallowed so a late-settling auth promise
    // never leaks a listener or an unhandled rejection.
    const signal = init && init.signal;
    let auth;
    if (signal) {
      if (signal.aborted) return baseFetch(input, init);
      let onAbort;
      const aborted = new Promise((resolve) => {
        onAbort = () => resolve(undefined);
        signal.addEventListener('abort', onAbort, { once: true });
      });
      const settling = resolveAuth().catch(() => undefined);
      auth = await Promise.race([settling, aborted]);
      signal.removeEventListener('abort', onAbort);
      settling.catch(() => {});
    } else {
      auth = await resolveAuth();
    }
    if (!auth || Object.keys(auth).length === 0) return baseFetch(input, init);
    const merged = {};
    if (init.headers) {
      // Tuple arrays first: arrays also have `forEach`, which would otherwise
      // write numeric keys (`0`, `1`, …) and drop the caller's headers.
      if (Array.isArray(init.headers)) {
        for (const [k, v] of init.headers) merged[k] = v;
      } else if (typeof init.headers.forEach === 'function') {
        init.headers.forEach((v, k) => { merged[k] = v; });
      } else if (typeof init.headers === 'object') {
        Object.assign(merged, init.headers);
      }
    }
    const authLowerKeys = new Set(Object.keys(auth).map((k) => k.toLowerCase()));
    for (const k of Object.keys(merged)) {
      if (authLowerKeys.has(k.toLowerCase())) delete merged[k];
    }
    Object.assign(merged, auth);
    return baseFetch(input, { ...init, headers: merged });
  };
}


// ---- Definition search cache (issue #642) -----------------------------------
// The supervisor reconciles every 30 s on every host, and each reconcile paged the
// whole `process-definitions/search` list. The deployed set changes only on a
// deploy, so the key list is cached per engine for `NANO_DEFINITION_SEARCH_TTL_MS`
// (default 5 min, 0 disables): every worker and reconcile in one process (the
// supervisor daemon) shares one search per TTL, and a deployment is picked up within
// one TTL. Concurrent callers share one in-flight search; a failed search is not
// cached. Definition XML is immutable per key, so it is cached in memory too
// (on top of the disk cache) and fetched only for keys not seen before.
export const DEFINITION_SEARCH_TTL_MS = 300_000;
const DEFINITION_XML_MEMORY_MAX = 2_000;
const definitionSearchCaches = new Map();

export function definitionSearchTtlMs(env = process.env) {
  const raw = env?.NANO_DEFINITION_SEARCH_TTL_MS;
  if (raw === undefined || String(raw).trim() === '') return DEFINITION_SEARCH_TTL_MS;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? n : DEFINITION_SEARCH_TTL_MS;
}

export function clearDefinitionSearchCache({ disk = true } = {}) {
  definitionSearchCaches.clear();
  if (!disk) return;
  // Also drop the shared key files this process wrote, so a clear means a cold search.
  for (const f of diskKeyFilesWritten) { try { rmSync(f, { force: true }); } catch { /* ignore */ } }
  diskKeyFilesWritten.clear();
}

// Cross-process sharing: the supervisor runs each worker in its own process, so the
// key list is also persisted under the XML cache root (`definition-keys-<hash>.json`,
// written atomically). Any process on the host reuses a fresh entry, so the host makes
// one search per TTL, not one per worker process. Unreadable/stale files are ignored.
const diskKeyFilesWritten = new Set();

function diskKeysPath(diskRoot, cacheKey) {
  if (!diskRoot) return null;
  return join(String(diskRoot), `definition-keys-${createHash('sha256').update(String(cacheKey)).digest('hex').slice(0, 16)}.json`);
}

// Identity of the cache root directory: changes when it is removed (and recreated).
function cacheRootSignature(diskRoot) {
  if (!diskRoot) return 'none';
  try { const st = statSync(String(diskRoot)); return `${st.dev}:${st.ino}:${st.birthtimeMs}`; } catch { return 'missing'; }
}

function readDiskKeys(file, ttlMs, nowMs) {
  if (!file) return null;
  try {
    const rec = JSON.parse(readFileSync(file, 'utf8'));
    if (!rec || !Array.isArray(rec.keys) || !Number.isFinite(rec.at)) return null;
    if (rec.at > nowMs || nowMs - rec.at >= ttlMs) return null;
    return { keys: rec.keys.map(String), at: rec.at };
  } catch { return null; }
}

function writeDiskKeys(file, keys, at) {
  if (!file) return;
  try {
    mkdirSync(join(file, '..'), { recursive: true, mode: 0o700 });
    const tmp = `${file}.${process.pid}.${Date.now()}.tmp`;
    writeFileSync(tmp, JSON.stringify({ at, keys }), { mode: 0o600 });
    renameSync(tmp, file);
    diskKeyFilesWritten.add(file);
  } catch { /* best effort: the in-process cache still applies */ }
}

// Cross-process refresh lock: of the workers that find the shared entry missing or
// expired at once, one crawls; the rest wait for its file (rechecking the cache after
// they get the lock), so the host still makes one search per TTL. A lock older than
// `lockStaleMs` (a crashed holder) is broken; a waiter that times out searches itself.
export const DEFINITION_LOCK_STALE_MS = 120_000;
export const DEFINITION_LOCK_WAIT_MS = 60_000;

function tryAcquireLock(lockFile, staleMs, nowMs) {
  for (let i = 0; i < 2; i++) {
    try {
      mkdirSync(join(lockFile, '..'), { recursive: true, mode: 0o700 });
      closeSync(openSync(lockFile, 'wx', 0o600));
      return true;
    } catch (err) {
      if (err?.code !== 'EEXIST') return null; // unusable directory: no coordination
      try {
        if (nowMs - statSync(lockFile).mtimeMs < staleMs) return false;
        rmSync(lockFile, { force: true });
      } catch { /* raced with the holder's release: retry */ }
    }
  }
  return false;
}

function sleepAbortable(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const t = setTimeout(done, ms);
    function done() { clearTimeout(t); signal?.removeEventListener?.('abort', done); resolve(); }
    signal?.addEventListener?.('abort', done, { once: true });
  });
}

export function withDefinitionSearchCache(reader, cacheKey, { ttlMs = definitionSearchTtlMs(), now = Date.now, diskRoot = null, countRequests = true, lockStaleMs = DEFINITION_LOCK_STALE_MS, lockWaitMs = DEFINITION_LOCK_WAIT_MS, lockPollMs = 200 } = {}) {
  let state = definitionSearchCaches.get(cacheKey);
  if (!state) {
    state = { keys: null, at: 0, inflight: null, xml: new Map(), rootSig: undefined };
    definitionSearchCaches.set(cacheKey, state);
  }
  const diskFile = diskKeysPath(diskRoot, cacheKey);
  // Keep the memory XML cache consistent with a freshly adopted key list: a reset of the
  // cache root (`nano clean` / `stop --purge`, possibly by another process) means the
  // engine may re-mint the same keys for different definitions, so drop everything;
  // otherwise evict XML for keys that are no longer deployed.
  const adoptKeys = (keys) => {
    const sig = cacheRootSignature(diskRoot);
    if (state.rootSig !== undefined && sig !== state.rootSig) state.xml.clear();
    state.rootSig = sig;
    if (!Array.isArray(keys)) return;
    const live = new Set(keys.map(String));
    for (const k of [...state.xml.keys()]) if (!live.has(k)) state.xml.delete(k);
  };
  const lockFile = diskFile ? `${diskFile}.lock` : null;
  const search = (signal) => {
    // A reader that counts its own HTTP requests (pages, retries) sets countRequests=false.
    if (countRequests) countEngineRead('POST /v2/process-definitions/search');
    return reader.searchProcessDefinitionKeys(signal);
  };
  // Resolves `{ keys, fromDisk }`: another process's fresh entry, or our own search.
  const refresh = async (signal) => {
    let held = lockFile ? tryAcquireLock(lockFile, lockStaleMs, now()) : null;
    const deadline = now() + lockWaitMs;
    while (held === false) {
      if (signal?.aborted || now() >= deadline) { held = null; break; }
      await sleepAbortable(lockPollMs, signal);
      const shared = readDiskKeys(diskFile, ttlMs, now());
      if (shared) return { keys: shared.keys, at: shared.at, fromDisk: true };
      held = tryAcquireLock(lockFile, lockStaleMs, now());
    }
    try {
      if (held) {
        // Another process may have refreshed between our miss and the lock.
        const shared = readDiskKeys(diskFile, ttlMs, now());
        if (shared) return { keys: shared.keys, at: shared.at, fromDisk: true };
      }
      const keys = await search(signal);
      if (Array.isArray(keys)) writeDiskKeys(diskFile, keys.slice(), now());
      return { keys, at: now(), fromDisk: false };
    } finally {
      if (held) { try { rmSync(lockFile, { force: true }); } catch { /* ignore */ } }
    }
  };
  return {
    ...reader,
    async searchProcessDefinitionKeys(signal) {
      if (!(ttlMs > 0)) return search(signal);
      if (state.keys && now() - state.at < ttlMs) {
        countEngineRead('process-definitions/search:cached');
        markCachedRead();
        return state.keys.slice();
      }
      if (!state.inflight) {
        const shared = readDiskKeys(diskFile, ttlMs, now());
        if (shared) {
          state.keys = shared.keys; state.at = shared.at;
          adoptKeys(shared.keys);
          countEngineRead('process-definitions/search:cached');
          markCachedRead();
          return shared.keys.slice();
        }
        const p = refresh(signal);
        state.inflight = p;
        p.then((r) => {
          if (Array.isArray(r.keys)) { state.keys = r.keys.slice(); state.at = r.at; adoptKeys(r.keys); }
        }, () => {}).finally(() => { if (state.inflight === p) state.inflight = null; });
      } else {
        countEngineRead('process-definitions/search:cached');
      }
      const r = await state.inflight;
      if (r.fromDisk) { countEngineRead('process-definitions/search:cached'); markCachedRead(); }
      return Array.isArray(r.keys) ? r.keys.slice() : r.keys;
    },
    async getProcessDefinitionXml(key, signal) {
      const k = String(key);
      if (state.xml.has(k) && cacheRootSignature(diskRoot) !== state.rootSig) state.xml.clear();
      if (state.xml.has(k)) { markCachedRead(); return state.xml.get(k); }
      const xml = await reader.getProcessDefinitionXml(key, signal);
      if (typeof xml === 'string') {
        if (state.rootSig === undefined) state.rootSig = cacheRootSignature(diskRoot);
        state.xml.set(k, xml);
        while (state.xml.size > DEFINITION_XML_MEMORY_MAX) state.xml.delete(state.xml.keys().next().value);
      }
      return xml;
    },
  };
}

// Route label for one outgoing engine request (method + path, numeric keys folded).
export function engineReadRouteOf(input, init) {
  let path = '';
  try {
    const u = typeof input === 'string' ? input : (input && (input.url || input.href)) || String(input);
    path = new URL(u, 'http://localhost').pathname;
  } catch { path = '?'; }
  path = path.replace(/^.*?(\/v2\/)/, '/v2/').replace(/\/\d+(?=\/|$)/g, '/{key}');
  const method = String((init && init.method) || (input && input.method) || 'GET').toUpperCase();
  return `${method} ${path}`;
}

// Per-call box recording the last HTTP status seen by the reader's fetch (issue #466).
const readerStatusScope = new AsyncLocalStorage();

/**
 * @param {any} restConfig
 * @param {{ camunda?: any, authHeaders?: Record<string, string>, fetchImpl?: any,
 *   signal?: AbortSignal, xmlCacheRoot?: string, env?: NodeJS.ProcessEnv }} [opts]
 */
export async function defaultC8RestReader(restConfig, { camunda, authHeaders, fetchImpl, signal, xmlCacheRoot, env = process.env } = {}) {
  const { demand } = await import('../agentic.mjs');
  const base = String(restConfig?.baseUrl || DEFAULT_NANO_URL).replace(/\/+$/, '');
  const rawFetch = fetchImpl || ((...a) => globalThis.fetch(...a));
  const countedFetch = (input, init) => {
    countEngineRead(engineReadRouteOf(input, init));
    return rawFetch(input, init);
  };
  const authedFetch = withEngineAuthFetch(countedFetch, {
    camunda,
    token: restConfig?.token,
    authHeaders,
    targetUrl: base,
  });
  const scopedFetch = (input, init = {}) => {
    const s = combineSignals(init && init.signal, signal, readerSignalScope.getStore());
    return authedFetch(input, s ? { ...init, signal: s } : init).then((res) => {
      // Record the HTTP status for the call in flight (issue #466): the upstream
      // reader throws a message-only Error, and auth classification reads ONLY a
      // structured status, so attach it to the rejection below.
      const box = readerStatusScope.getStore();
      if (box && res && typeof res.status === 'number') box.status = res.status;
      return res;
    });
  };
  const withStatus = async (callSignal, fn) => {
    const box = {};
    try {
      return await readerStatusScope.run(box, () => readerSignalScope.run(callSignal, fn));
    } catch (err) {
      if (Number.isInteger(box.status) && box.status >= 400 && err && typeof err === 'object' && err.status === undefined) {
        try { err.status = box.status; } catch { /* frozen error: leave as-is */ }
      }
      throw err;
    }
  };
  const inner = demand.httpC8RestReader({
    restAddress: `${base}/v2`,
    fetch: scopedFetch,
  });
  // HTTP-read stats count every outgoing request (each page of the upstream reader's
  // paginated crawl and each transport retry), so they are counted at the fetch below
  // the retry boundary, not once per reader call.
  return withDefinitionSearchCache(withXmlCacheRoot({
    searchProcessDefinitionKeys: (callSignal) =>
      withStatus(callSignal, () => searchDefinitionKeys({ restAddress: `${base}/v2`, fetch: scopedFetch })),
    getProcessDefinitionXml: (key, callSignal) => {
      return withStatus(callSignal, () => inner.getProcessDefinitionXml(key));
    },
  }, xmlCacheRoot, `${base}/v2`), `${base}/v2`, { ttlMs: definitionSearchTtlMs(env), diskRoot: xmlCacheRoot || null, countRequests: false });
}

// Resolve the desired job-type set for `--auto`: all deployed agent job types
// read from the engine, optionally scoped to one process-id/prefix. A test may
// inject an in-memory `readerFactory` to drive it without a live engine. The
// whole read is time-bounded (`timeoutMs`, 0 disables) and a timeout rejects
// with a clear error, so a stalled engine read settles the awaited promise
// (KEEP the running set) instead of wedging the reconcile — and, via shutdown's
// `await inFlightReconcile`, wedging `Ctrl-C`/SIGTERM.
/**
 * @param {Record<string, any>} [opts]
 */
export async function resolveAutoJobTypes({ restConfig, camunda, authHeaders, fetchImpl, scope = '', protocol, readerFactory, timeoutMs = AUTO_ENGINE_READ_TIMEOUT_MS, xmlCacheRoot, onPartial, includeOptOuts } = {}) {
  // Abort the read itself on timeout (not just stop awaiting it), so the
  // retrying fetch never keeps attempting in the background past the deadline
  // and overlaps the next crawl (PR #324 review).
  const controller = new AbortController();
  const collected = { xmls: [], total: 0 };
  const read = (async () => {
    const reader = readerFactory
      ? await readerFactory({ signal: controller.signal })
      : await defaultC8RestReader(restConfig, { camunda, authHeaders, fetchImpl, signal: controller.signal, xmlCacheRoot });
    return readDeployedAgentJobTypes(reader, { scope, protocol, includeOptOuts, signal: controller.signal, onPartial, collected });
  })();
  if (!(timeoutMs > 0)) return read;
  read.catch(() => {}); // a post-timeout abort rejection is expected, not unhandled
  let timer;
  const timeout = new Promise((_resolve, reject) => {
    timer = setTimeout(() => {
      const err = new Error(`engine read timed out after ${timeoutMs}ms`);
      controller.abort(err);
      reject(err);
    }, timeoutMs);
  });
  try {
    return await Promise.race([read, timeout]);
  } catch (err) {
    // Deadline hit mid-crawl: keep the definitions that DID land (a cold cache
    // over a slow link can need minutes) instead of discarding them; the rest
    // were aborted above and the reconcile fetches them (PR #450 review).
    if (!controller.signal.aborted || collected.xmls.length === 0) throw err;
    const { demand } = await import('../agentic.mjs');
    if (typeof onPartial === 'function') {
      onPartial({ failed: collected.total - collected.xmls.length, total: collected.total, error: err });
    }
    return agentJobTypesFromXmls(collected.xmls, { scope, protocol, includeOptOuts, demand });
  } finally {
    clearTimeout(timer);
  }
}
