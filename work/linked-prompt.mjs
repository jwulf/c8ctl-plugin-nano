// @ts-check
/** @typedef {import('@camunda8/orchestration-cluster-api').CamundaClient} CamundaClient */
// Linked resources → live agent prompt (issue #63). Moved from c8ctl-plugin.js.

import { DEFAULT_PROMPT_LINK_NAME, parseLinkedResources, pickLinkedResource } from './task-envelope.mjs';
import { createEngineAuthResolver, describeFetchError, describeTlsFetchFailure, normalizeRestBase, resolveWorkerPollEngineBase, resourceContentUrl, withTransientFetchRetry } from './engine-fetch.mjs';
import { ProvisionError } from './git-exec.mjs';

// Fetch a linked resource's bytes and decode UTF-8. A non-2xx or network error
// is surfaced as a ProvisionError so the caller fails the job with a clear
// provisioning message (never runs an agent with a silently-empty prompt).
//
// Issues #79 / #679: when a host SDK client is passed (`opts.client`) the prompt
// is read ONLY through its typed `getResourceContentBinary({ resourceKey })`
// (SDK v10+; c8ctl ships v11). A client without it (an outdated c8ctl) fails the
// job with an upgrade hint — the raw fallback for that case is retired. The raw
// `/content/binary` fetch below now serves only calls WITHOUT a client: the
// NANO_REST_URL / NANO_REST_TOKEN override, which steers the fetch to another
// base or supplies credentials the typed call would ignore.
/** @param {Partial<CamundaClient> | null | undefined} client */
export function hasTypedResourceContent(client) {
  return !!client && typeof client.getResourceContentBinary === 'function';
}

// Resource content is an eventually consistent read in the typed SDK: from
// @camunda8/orchestration-cluster-api 11.0.0-alpha.54 (bundled by c8ctl
// 4.8.0-alpha.104+), a call without a consistency option throws "Missing
// consistencyManagement parameter for eventually consistent endpoint". The
// resource was deployed before the job that links it was created, so no wait
// is needed — the same `waitUpToMs: 0` the plugin's other typed reads use.
export const RESOURCE_READ_CONSISTENCY = Object.freeze({ consistency: Object.freeze({ waitUpToMs: 0 }) });

async function decodeTypedContent(value) {
  if (value == null) return '';
  if (typeof value === 'string') return value;
  if (typeof value.text === 'function') return await value.text();
  if (typeof value.arrayBuffer === 'function') return Buffer.from(await value.arrayBuffer()).toString('utf8');
  if (value instanceof ArrayBuffer) return Buffer.from(value).toString('utf8');
  if (ArrayBuffer.isView(value)) return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('utf8');
  throw new Error(`unexpected content type ${Object.prototype.toString.call(value)}`);
}

// The typed call honours the same deadline as the raw fetch: on expiry the
// request is cancelled where the SDK supports it (a cancelable promise) and the
// job fails as a provisioning error instead of stalling the worker.
/**
 * @param {Pick<CamundaClient, 'getResourceContentBinary'>} client
 * @param {string | number} resourceKey
 * @param {{ timeoutMs?: number }} [opts]
 */
export async function fetchLinkedResourceContentTyped(client, resourceKey, { timeoutMs = 15_000 } = {}) {
  let value;
  let timer = null;
  try {
    const pending = client.getResourceContentBinary({ resourceKey: String(resourceKey) }, RESOURCE_READ_CONSISTENCY);
    if (timeoutMs > 0) {
      const deadline = new Promise((_, reject) => {
        timer = setTimeout(() => {
          try { if (pending && typeof pending.cancel === 'function') pending.cancel(); } catch { /* best effort */ }
          reject(new Error(`timed out after ${timeoutMs}ms`));
        }, timeoutMs);
      });
      Promise.resolve(pending).catch(() => {});
      value = await Promise.race([pending, deadline]);
    } else {
      value = await pending;
    }
  } catch (err) {
    throw new ProvisionError(`prompt resource ${resourceKey} fetch failed: ${describeFetchError(err)}`);
  } finally {
    if (timer) clearTimeout(timer);
  }
  try {
    return await decodeTypedContent(value);
  } catch (err) {
    throw new ProvisionError(`prompt resource ${resourceKey} decode failed: ${err && err.message ? err.message : String(err)}`);
  }
}

/**
 * @param {string | number} resourceKey
 * @param {{ client?: Partial<CamundaClient>, baseUrl?: string, token?: string, authHeaders?: Record<string, string>, fetchImpl?: typeof fetch, timeoutMs?: number, retry?: object, lookup?: Function }} [opts]
 */
export async function fetchLinkedResourceContent(resourceKey, opts = {}) {
  if (opts.client) {
    if (hasTypedResourceContent(opts.client)) return fetchLinkedResourceContentTyped(/** @type {Pick<CamundaClient, 'getResourceContentBinary'>} */ (opts.client), resourceKey, { timeoutMs: opts.timeoutMs ?? 15_000 });
    throw new ProvisionError(`prompt resource ${resourceKey} fetch failed: the c8ctl SDK client has no getResourceContentBinary (needs @camunda8/orchestration-cluster-api v10+); upgrade c8ctl, or set NANO_REST_URL to fetch the prompt over REST`);
  }
  const { baseUrl, token, authHeaders, fetchImpl = fetch, timeoutMs = 15_000, retry, lookup } = opts;
  const retryingFetch = withTransientFetchRetry(fetchImpl, retry || {});
  const url = resourceContentUrl(baseUrl, resourceKey);
  const controller = new AbortController();
  const timer = timeoutMs > 0 ? setTimeout(() => controller.abort(), timeoutMs) : null;
  let res;
  try {
    const headers = { Accept: 'application/octet-stream' };
    // A ready-made auth-headers map (from the activating SDK client's
    // getAuthHeaders(), covering OAuth/basic/none) wins over a bare token. An
    // empty map means unauthenticated — deliberately no Authorization header.
    if (authHeaders && typeof authHeaders === 'object') Object.assign(headers, authHeaders);
    else if (token) headers.Authorization = `Bearer ${token}`;
    res = await retryingFetch(url, { method: 'GET', headers, signal: controller.signal });
  } catch (err) {
    const tls = await describeTlsFetchFailure(err, url, { ...(lookup ? { lookup } : {}), signal: controller.signal }).catch(() => null);
    throw new ProvisionError(`prompt resource ${resourceKey} fetch failed: ${tls || describeFetchError(err)}`);
  } finally {
    if (timer) clearTimeout(timer);
  }
  if (!res || !res.ok) {
    const status = res ? res.status : '?';
    throw new ProvisionError(`prompt resource ${resourceKey} fetch failed: HTTP ${status} from ${url}`);
  }
  try {
    return await res.text();
  } catch (err) {
    throw new ProvisionError(`prompt resource ${resourceKey} decode failed: ${err && err.message ? err.message : String(err)}`);
  }
}

// Resolve the base prompt from a `linkName: prompt` linked resource, if the job
// declares one. Returns `{ basePrompt, resourceKey }` when a prompt resource is
// present and fetched, or null when no such entry exists (→ fall back to the
// header-baked task.prompt chain). Throws a ProvisionError when a declared
// prompt resource cannot be fetched — a provisioning failure, not a silent
// empty-prompt run.
/**
 * @param {unknown} customHeaders
 * @param {{ linkName?: string, baseUrl?: string, token?: string, authHeaders?: Record<string, string>, fetchImpl?: typeof fetch, timeoutMs?: number, client?: Partial<CamundaClient> }} [opts]
 */
export async function resolveLinkedPrompt(customHeaders, opts = {}) {
  const { linkName = DEFAULT_PROMPT_LINK_NAME, baseUrl, token, authHeaders, fetchImpl, timeoutMs, client } = opts;
  const entry = pickLinkedResource(parseLinkedResources(customHeaders), linkName);
  if (!entry) return null;
  const resourceKey = entry.resourceKey;
  const basePrompt = await fetchLinkedResourceContent(resourceKey, { baseUrl, token, authHeaders, fetchImpl, timeoutMs, client });
  return { basePrompt, resourceKey, resourceType: entry.resourceType ?? null, linkName: String(linkName) };
}


// The base URL for a linked-prompt fetch. A linked-resource `resourceKey` is
// BROKER-LOCAL: it lives on the engine the SDK client activated this job against
// — the polling engine (its OWN profile restAddress). So the prompt fetch must
// target that same broker, NOT the NANO_BASE_URL / cfg.nanoUrl auxiliary-read
// overrides that resolveWorkerEngineBase prefers. Those overrides steer reads
// that are NOT broker-local; honoring them here makes the base drift from the
// activation broker so a broker-local resourceKey 404s ("prompt resource N fetch
// failed") even while job activation still succeeds. Precedence:
//
//   explicit NANO_REST_URL  (same-broker escape hatch, e.g. a caching proxy in
//                            front of the polling engine)
//     → polling engine base (resolveWorkerPollEngineBase → profile restAddress)
//     → localhost default.
//
// NANO_REST_URL is retained as an explicit escape hatch, but NANO_BASE_URL /
// cfg.nanoUrl are deliberately NOT — steering the prompt fetch to a different
// engine than the one that issued the broker-local resourceKey is the very bug
// this resolves.
export function resolveLinkedPromptBase(camunda, env = process.env) {
  const explicit = env.NANO_REST_URL;
  if (explicit) return normalizeRestBase(explicit);
  return resolveWorkerPollEngineBase(camunda, env);
}

// Derive the linked-resource fetch base URL + auth headers from the SAME SDK
// client that activated the job. A linked-resource `resourceKey` is broker-local,
// so prompt content must be fetched from the broker this worker POLLS jobs from
// (the polling engine — its profile restAddress). The base comes from
// resolveLinkedPromptBase (explicit NANO_REST_URL escape hatch → polling engine
// base → localhost); it deliberately does NOT follow the NANO_BASE_URL /
// cfg.nanoUrl auxiliary-read overrides, since those would point the fetch at an
// engine that never issued this broker-local resourceKey (the cause of "prompt
// resource N fetch failed"). getAuthHeaders() is guarded so an older or atypical
// client runtime degrades to the legacy path rather than throw.
//
// The base URL is invariant for a worker's lifetime, so callers on the per-job
// hot path pass the once-at-startup `resolveLinkedPromptBase` result via
// `baseUrl` to skip the synchronous config.json read (existsSync + readFileSync)
// that this resolver would otherwise repeat on every job; only the auth headers
// (which the client may rotate) are resolved per call. When `baseUrl` is omitted
// it falls back to computing the base itself, so standalone callers and tests
// keep the single-argument behaviour.
//
// The typed SDK path (issue #79) is chosen by the caller via `client`; this
// resolver only feeds the raw /content/binary fallback.
/**
 * @param {Partial<CamundaClient> | null | undefined} camunda
 * @param {NodeJS.ProcessEnv} [env]
 * @param {{ baseUrl?: string }} [opts]
 */
export async function resolveLinkedPromptSource(camunda, env = process.env, { baseUrl: preResolvedBase } = {}) {
  // The fetch base follows resolveLinkedPromptBase (explicit NANO_REST_URL escape
  // hatch → polling engine base → localhost) so it tracks the broker the job was
  // activated against — the resourceKey is broker-local. A caller-supplied
  // pre-resolved base (already normalized at worker startup) is reused verbatim to
  // avoid a per-job config.json read.
  const baseUrl = preResolvedBase ?? resolveLinkedPromptBase(camunda, env);
  const resolveAuth = createEngineAuthResolver({ camunda, token: env.NANO_REST_TOKEN, targetUrl: baseUrl });
  const authHeaders = resolveAuth ? await resolveAuth() : undefined;
  return { baseUrl, authHeaders };
}
