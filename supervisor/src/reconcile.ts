/**
 * Single, cheap, cached reconcile of deployed agent job types.
 *
 * This reconcile runs **once per host** and:
 *   - caches the scanned agent leaves by `processDefinitionKey` (deployed XML is
 *     immutable per key) and **only fetches XML for keys it has never seen**. The
 *     XML itself is NOT kept in the heap (issue #445): only the small scan result
 *     is. The raw reader the monolith injects is backed by a persistent on-disk XML
 *     cache shared by every worker on the host, so a replacement worker re-scans
 *     from disk instead of re-crawling the engine;
 *   - fetches missing XML with **bounded concurrency** (`concurrency`, default 8);
 *   - **keeps partial progress** (issue #445): a failed fetch does not discard the
 *     keys fetched alongside it. The pass publishes the job types it could derive,
 *     leaves `keySetHash` unset so the next pass resumes with only the missing keys,
 *     and reports the failures in `failedKeys`/`error`;
 *   - **short-circuits the XML crawl entirely** when the definition-key set is
 *     unchanged and the previous pass was complete;
 *   - drops cache entries for keys that vanished from the engine.
 */
import { Effect } from "effect";
import type { ReconcileReader, ScanAgentLeaves, SupervisorError } from "./ports.ts";

export type AgentLeaf = { readonly taskType: string; readonly process: string };

export interface ReconcileCache {
  /** Order-insensitive fingerprint of the last COMPLETE pass's key set; "" otherwise. */
  readonly keySetHash: string;
  /** Scanned agent leaves keyed by processDefinitionKey (immutable per key). */
  readonly leavesByKey: ReadonlyMap<string, ReadonlyArray<AgentLeaf>>;
  /** The distinct agent job types, in first-occurrence order. */
  readonly jobTypes: ReadonlyArray<string>;
}

export const emptyCache: ReconcileCache = { keySetHash: "", leavesByKey: new Map(), jobTypes: [] };

export interface ReconcileResult {
  readonly cache: ReconcileCache;
  /** True when the key set changed (or the last pass was partial) and we (re)scanned. */
  readonly crawled: boolean;
  /** The keys whose XML we actually fetched this pass (new keys only). */
  readonly fetchedKeys: ReadonlyArray<string>;
  /** Keys whose fetch failed this pass; retried on the next pass. */
  readonly failedKeys: ReadonlyArray<string>;
  /**
   * A representative fetch error of a partial pass (undefined when complete): an
   * auth-looking (401/403) failure when any fetch had one, else the first.
   */
  readonly error?: SupervisorError;
  /** EVERY fetch error of this pass, so callers can classify all of them (PR #564 review). */
  readonly errors?: ReadonlyArray<SupervisorError>;
}

const AUTH_CODES = new Set([401, 403]);
/**
 * A 401/403 in a STATUS position of free text only (PR #564 review): `failed: 403`,
 * `HTTP 401`, `status 403`, `403 Forbidden`, `401 Unauthorized`. A bare number
 * elsewhere (e.g. a process-definition key in `process-definitions/403/xml`) is not
 * a status.
 */
const AUTH_STATUS_TEXT =
  /(?:\b(?:HTTP(?:\/\d(?:\.\d)?)?|status(?:\s*code)?)\s*[:=]?\s*|:\s+)(?:401|403)\b|\b(?:401\s+Unauthorized|403\s+Forbidden)\b/i;

const structuredStatus = (v: unknown): number | undefined => {
  if (typeof v === "number" && Number.isInteger(v)) return v;
  if (typeof v === "string" && /^\d{3}$/.test(v.trim())) return Number(v.trim());
  return undefined;
};

/**
 * Render an error message plus the first `code`/`message` found in its bounded
 * `cause` chain (issue #323): a bare `fetch failed` hides the reason
 * (e.g. `ECONNRESET`). Text already present in the message is not repeated.
 */
export function describeErrorWithCause(err: unknown): string {
  const base = err instanceof Error ? err.message : String(err);
  let cur: unknown = (err as { cause?: unknown } | null)?.cause;
  for (let i = 0; cur && i < 6; i++) {
    const c = cur as { code?: unknown; message?: unknown; cause?: unknown };
    const parts = [c.code, c.message].filter((v) => v !== undefined && v !== null && String(v) !== "").map(String);
    const fresh = parts.filter((p) => !base.includes(p));
    if (fresh.length > 0) return `${base} (${fresh.join(": ")})`;
    cur = c.cause;
  }
  return base;
}

/**
 * The ONE auth classifier (issue #466): a 401/403 in the message OR anywhere the
 * cause chain renders it, so a generic wrapper (`fetch failed`) cannot hide a 403.
 * Shared by reconcile's representative-error pick and the supervisor's backoff.
 */
export const isAuthError = (err: unknown): boolean => {
  if (!(err instanceof Error)) return false;
  // Walk the bounded cause chain directly (independent of diagnostic rendering,
  // which stops at the first fresh cause), so `fetch failed` → `request rejected`
  // → `403 Forbidden` is still auth (PR #564 review).
  // Structured HTTP statuses anywhere in the chain are AUTHORITATIVE: the first one
  // found decides, so `response.status: 503` overrides a message mentioning 401.
  // Only without any structured status does the text fallback (status positions) apply.
  const texts: string[] = [];
  let cur: unknown = err;
  for (let i = 0; cur && i < 7; i++) {
    const c = cur as {
      code?: unknown;
      message?: unknown;
      status?: unknown;
      statusCode?: unknown;
      response?: { status?: unknown; statusCode?: unknown } | null;
      cause?: unknown;
    };
    // SDK rejections may carry the status only on `response` (same shapes as dispatch.ts).
    const r = c.response && typeof c.response === "object" ? c.response : undefined;
    for (const v of [c.status, c.statusCode, r?.status, r?.statusCode, c.code]) {
      const n = structuredStatus(v);
      if (n !== undefined && n >= 100 && n <= 599) return AUTH_CODES.has(n);
    }
    if (typeof c.message === "string") texts.push(c.message);
    cur = c.cause;
  }
  return texts.some((t) => AUTH_STATUS_TEXT.test(t));
};

export const DEFAULT_RECONCILE_CONCURRENCY = 8;

/** Order-insensitive hash of a key list. Sorting makes reordering a non-change. */
export function hashKeys(keys: ReadonlyArray<string>): string {
  return [...keys].sort().join("\u0000");
}

function distinctJobTypes(
  keys: ReadonlyArray<string>,
  leavesByKey: ReadonlyMap<string, ReadonlyArray<AgentLeaf>>,
  scope: string,
): ReadonlyArray<string> {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const key of keys) {
    const leaves = leavesByKey.get(key);
    if (leaves === undefined) continue;
    for (const leaf of leaves) {
      if (scope && !(leaf.process === scope || leaf.process.startsWith(scope))) continue;
      if (seen.has(leaf.taskType)) continue;
      seen.add(leaf.taskType);
      out.push(leaf.taskType);
    }
  }
  return out;
}

type FetchOutcome =
  | { readonly key: string; readonly leaves: ReadonlyArray<AgentLeaf> }
  | { readonly key: string; readonly error: SupervisorError };

/**
 * Run one reconcile pass against `prev`. Always calls
 * `searchProcessDefinitionKeys()` (cheap) to fingerprint the key set, then
 * fetches XML for **new keys only**, `concurrency` at a time. A failure of the key
 * search fails the pass; a failure of individual XML fetches does NOT — the pass
 * succeeds with partial progress (see `failedKeys`).
 */
export const reconcile = (
  reader: ReconcileReader,
  scan: ScanAgentLeaves,
  prev: ReconcileCache,
  scope = "",
  concurrency = DEFAULT_RECONCILE_CONCURRENCY,
): Effect.Effect<ReconcileResult, SupervisorError> =>
  Effect.gen(function* () {
    const keys = yield* reader.searchProcessDefinitionKeys();
    const hash = hashKeys(keys);
    // "" is the "incomplete/never crawled" sentinel, never a match: an empty key
    // set also hashes to "" and must still drop stale job types (PR #450 review).
    if (prev.keySetHash !== "" && hash === prev.keySetHash) {
      return { cache: prev, crawled: false, fetchedKeys: [], failedKeys: [] };
    }

    const present = new Set(keys);
    const next = new Map<string, ReadonlyArray<AgentLeaf>>();
    for (const [key, leaves] of prev.leavesByKey) {
      if (present.has(key)) next.set(key, leaves);
    }
    const missing = [...new Set(keys)].filter((k) => !next.has(k));
    const outcomes = yield* Effect.forEach(
      missing,
      (key) =>
        reader.getProcessDefinitionXml(key).pipe(
          Effect.map((xml): FetchOutcome => ({ key, leaves: scan(xml).map((l) => ({ taskType: l.taskType, process: l.process })) })),
          Effect.catch((error: SupervisorError) => Effect.succeed<FetchOutcome>({ key, error })),
        ),
      { concurrency: Math.max(1, Math.floor(concurrency) || 1) },
    );
    const fetchedKeys: string[] = [];
    const failedKeys: string[] = [];
    const errors: SupervisorError[] = [];
    for (const o of outcomes) {
      if ("error" in o) {
        failedKeys.push(o.key);
        errors.push(o.error);
      } else {
        next.set(o.key, o.leaves);
        fetchedKeys.push(o.key);
      }
    }

    // Prefer an auth failure as the representative error, so a 404 that happened to
    // come first cannot hide a 403 from the caller's auth backoff (PR #564 review).
    const error = errors.find(isAuthError) ?? errors[0];
    // Nothing known and nothing fetched: fail the pass so the caller KEEPS its
    // running subscriptions through an outage instead of publishing [] (PR #450 review).
    if (error && next.size === 0) return yield* Effect.fail(error);
    const jobTypes = distinctJobTypes(keys, next, scope);
    return {
      cache: { keySetHash: failedKeys.length === 0 ? hash : "", leavesByKey: next, jobTypes },
      crawled: true,
      fetchedKeys,
      failedKeys,
      ...(error ? { error, errors } : {}),
    };
  });
