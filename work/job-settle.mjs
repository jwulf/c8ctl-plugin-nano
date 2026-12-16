// Supervisor runtime loading, agentic endpoint and job settlement guards. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { SETTLEMENT_PENDING_GHOST_TTL_MS } from '../lib/supervisor-client.mjs';

// Lazily load the bundled, Effect-backed single-owner supervisor runtime
// (`supervisor.dist.js`, authored in TypeScript under `supervisor/src/` and
// esbuild-bundled with Effect tree-shaken in — see AGENTS.md "Supervisor
// runtime"). The import is deferred so the ~100 KB Effect surface only loads
// when the new activation runtime is actually used, and the raw-JS plugin stays
// importable with zero Effect cost on every other code path. The returned module
// exposes `makeSupervisor`, the port interfaces, and the tree-shaken Effect
// namespaces (`Effect`, `Duration`, `Fiber`, …) a JS caller needs to run it.
export let _supervisorRuntime;
export function loadSupervisorRuntime() {
  // Cache the in-flight Promise (not just the resolved module) so concurrent
  // callers racing before the first import settles share a single import()
  // instead of each kicking off a redundant one. Clear the cache on failure so
  // a later call can retry rather than being wedged on a rejected Promise.
  if (!_supervisorRuntime) {
    _supervisorRuntime = import('../supervisor.dist.js').catch((err) => {
      _supervisorRuntime = undefined;
      throw err;
    });
  }
  return _supervisorRuntime;
}

// Build the concrete single host-connection agentic endpoint (issue #160) the
// supervisor consumes as `deps.agenticEndpoint`. Composes the raw-JS wire client
// (`agentic-endpoint.mjs`, one multiplexed connection over `@nanobpm/agentic`
// `^0.11.0`'s `claim`/`release` families, consumed through this plugin's single
// import surface) with the supervisor bundle's `makeAgenticEndpoint` adapter,
// which lifts the plain client into the Effect `AgenticHandle`. This is the ONE
// place the ownership/presence/transcript wire is instantiated for the
// single-owner runtime. It is the eventual replacement for the per-worker
// `createWorkChannel` fan-out — where every `nano work` process opened its own
// socket for a single identity — but that per-worker flip is deferred, so
// `createWorkChannel` is still imported and used elsewhere in this file for now.
// The ~100 KB Effect surface loads lazily on the first `createAgenticEndpoint()`
// call (which awaits `loadSupervisorRuntime()`) — not at module load and not
// deferred to `endpoint.connect()` — so a plugin invocation that never runs an
// agentic connection never pays for it.
//
// @param {object} opts see `createRawEmitConnect` in `agentic-endpoint.mjs`
//   (`url`, `token`, `credential`, optional `remoteAdvertisement`, `logger`, …)
// @returns {Promise<import('../supervisor.dist.js').AgenticEndpoint>}
export async function createAgenticEndpoint(opts) {
  const { makeAgenticEndpoint } = await loadSupervisorRuntime();
  const { createRawEmitConnect } = await import('../agentic-endpoint.mjs');
  const connect = await createRawEmitConnect(opts);
  // #543: an optional `wrapConnect` decorates the raw client (engine health on presence).
  return makeAgenticEndpoint(typeof opts?.wrapConnect === 'function' ? opts.wrapConnect(connect) : connect);
}

// Compose the monolith's real edges into the single-owner supervisor runtime's
// injected ports (issue #156) — the live-cut-over seam that turns the #154
// runtime interface into a runnable host owner. This is the ONE place the
// concrete `EngineClient`/`ReconcileReader`/`JobRunner`/`Logger` are assembled
// for the runtime, the direct analogue of `createAgenticEndpoint` for the
// ownership wire:
//
//   - engine          → `supervisor-engine.mjs` (direct `POST /v2/jobs/activation`
//                        + `PATCH /v2/jobs/{key}/timeout`), REPLACING the SDK job
//                        worker per the issue, base/auth derived from the SAME
//                        `resolveWorkerEngineBase` chain the reconcile read uses;
//   - reconcileReader → the existing `defaultC8RestReader` (a keep-alive,
//                        IPv4-first `httpC8RestReader`), whose shape already IS a
//                        `RawReconcileReader`;
//   - scan            → `demand.scanTaskDefinitions` via `scanAgentTaskLeaves`,
//                        the single agentic-leaf source of truth (no drift);
//   - logger          → `getLogger()`;
//   - runner          → the caller's raw `{ run(job): Promise<void> }` (the
//                        `runAgentJob`-owning-completion harness). REQUIRED to
//                        actually execute; a test injects a fake.
//
// Returns everything a JS caller needs to run `makeSupervisor` — the assembled
// `deps`, the seeded `registry` (so workers can be add/remove'd live), and the
// `makeSupervisor` + `Effect` handles from the bundle. NOTE (issue #172): the
// hot-path flip this seam unblocks is now DONE — `workAgent` runs
// `makeSupervisor(deps).run` as the single per-host owner, having retired the
// per-type SDK pollers, the process-wide `singleFlight`, the per-process reconcile
// crawl, and the per-job lock extender. Constructing deps stays side-effect-free
// (no socket opens, no activation) until the caller forks `supervisor.run`.
//
// @param {object} opts
// @param {{ run(job): Promise<void> }} opts.runner  raw job runner (required to run)
// @param {object} [opts.camunda]        SDK client, for base/auth derivation
// @param {{ baseUrl: string, token?: string }} [opts.restConfig]  explicit REST config (else derived)
// @param {Record<string,string>} [opts.authHeaders]  ready-made auth header map
// @param {string} [opts.worker]         worker id stamped on activations
// @param {Array<{id: string, types?: Iterable<string>, capacity?: number}>} [opts.workers]  registry seed
// @param {string} [opts.autoWorkerId]   worker whose types the reconcile loop rewrites
// @param {ReadonlyArray<string>} [opts.autoExtraTypes]  explicit `--job-type` extras unioned into every reconcile write (survive the auto rewrite). MUST be an array (the supervisor gates the union on `.length`); a bare `Iterable`/`Set` would be silently dropped.
// @param {import('../supervisor.dist.js').AgenticEndpoint} [opts.agenticEndpoint]  the ownership wire
// @param {object} [opts.agenticConfig]  reconnect backoff config
// @param {string} [opts.scope]          reconcile process-id scope narrowing
// @param {object} [opts.config]         partial SupervisorConfig overrides
// @param {{ searchProcessDefinitionKeys: Function, getProcessDefinitionXml: Function }} [opts.reconcileReader]  raw reconcile reader overriding the default keep-alive `defaultC8RestReader`
// @param {typeof fetch} [opts.fetchImpl] injected fetch (tests)
// @param {NodeJS.ProcessEnv} [opts.env]
// @returns {Promise<{ deps: object, registry: object, settle: { complete: Function, fail: Function }, makeSupervisor: Function, Effect: object, Fiber: object }>}
// Bind a settle seam to a SINGLE activation's lease token, captured from `job`
// in closure scope. A settlement is thereby fenced with the exact activation
// that ran — NOT a token re-read from a shared activeJobs map at settle time: a
// same-key reactivation can overwrite that entry while an interrupted runner is
// still unwinding, so a map lookup could fence the completion with the WRONG
// (newer) token and clobber the new activation — the very lease bypass this
// fence exists to prevent. `job.leaseToken` in the returned closures cannot drift.
// @param {{ complete: Function, fail: Function }} settle  the raw settle seam
// @param {{ jobKey: string, leaseToken?: string }} job    the activation whose lease fences the settlement
// @returns {{ complete: (variables:any)=>any, fail: (opts?:object)=>any }}
export function bindJobSettle(settle, job) {
  return {
    complete: (variables) => settle.complete(job.jobKey, variables, job.leaseToken),
    fail: (opts2) => settle.fail(job.jobKey, { ...(opts2 || {}), leaseToken: job.leaseToken }),
  };
}
// #256 review: cap the per-key `settleInFlightByKey` entry Map. A same-key
// redelivery loop whose fenced settles never resolve could otherwise append
// unboundedly many live entries WITHIN the ghost TTL window (TTL GC only drops
// AGED entries). Evicting oldest-first when a key exceeds this cap keeps the map
// constant-space per key while retaining the newest live identity that governs
// protection — a generous headroom over the 1–2 realistic concurrent same-key
// activations (an interrupted older runner still settling while a newer one runs).
export const MAX_SETTLE_IN_FLIGHT_PER_KEY = 16;

// #254 (PR #256 review): does a fenced-settle rejection mean the activation was
// DEFINITIVELY lost — the lock lapsed and the broker reclaimed the job, or the
// lease was superseded — leaving the engine still projecting the job `CREATED`
// and awaiting settlement? That is the ONLY case the settlement-pending ghost is
// meant to surface. Only the unambiguous ownership-loss signals count: a 409
// (reclaim / `JobLeaseMismatch`), a 404 (job gone), or the engine's "not
// activated" body. Everything TRANSIENT (a 5xx, a 429, a network blip, a timeout)
// or a deterministic client error (a 400 validation, a 401/403 auth failure) is
// NOT lease loss — those settles retry or fail deterministically, so marking them
// as `settlement-pending` would report a false 30-minute stuck window. Mirrors the
// supervisor runtime's `dispatch.isLeaseLostError` contract (regex on the message
// + a numeric 409/404 anywhere on the cause chain).
//
// #256 review: the STRUCTURED status is authoritative. The raw settle client stamps
// the message as `… HTTP <status> from <url><arbitrary response body>` (readErrorBody
// appends the ARBITRARY response body), so EITHER an engine-semantic phrase
// ("not activated"/lease mismatch) OR a generic ownership word ("not found",
// "reclaim") can appear in the body of a NON-loss response (e.g. a 500/400) and must
// NOT then be read as lease loss. So we parse every explicit HTTP status first: a
// 404/409 anywhere is lease loss; a message ownership phrase (strong OR weak) is
// trusted only when NO contradictory (non-404/409) status is present. A GENUINE
// engine lease loss is always stamped 404/409, so this veto only ever removes a
// phrase echoed inside some other status's body, never a real loss (#256 review).
export const LEASE_LOST_STRONG_RE = /\bnot activated\b|joblease\s*mismatch|lease\s*mismatch/i;
export const LEASE_LOST_WEAK_RE = /\bnot found\b|\breclaim/i;
// The AUTHORITATIVE transport status the raw settle client stamps: it formats the
// message as `<phase> <jobKey>: HTTP <n> from <url><arbitrary response body>`
// (supervisor-engine.mjs), so only an `HTTP <n> from` (or an SDK's `status code
// <n>`) is a real status — a bare `HTTP 409`/`status code 404` mentioned INSIDE the
// appended response body is not. The `from` anchor pins the HTTP alternative to the
// stamped transport prefix, and we read only the FIRST match (the transport status
// precedes the body) so body text can never override the real status (#256 review).
export const HTTP_STATUS_RE = /\bHTTP\s+(\d{3})\s+from\b|status\s*code\s*(\d{3})\b/i;
export function isLeaseLostSettleError(err) {
  if (err == null) return false;
  const msg = err instanceof Error ? err.message : String(err);
  // Parse the explicit status from the message (transport status only — see
  // HTTP_STATUS_RE) AND the cause chain, separating a definitive lease-loss status
  // (404/409) from a contradictory one. SDK rejections often carry the status as
  // `err.status`/`err.statusCode`/`err.response.status`/`err.response.statusCode`
  // or a NUMERIC `err.code` (a string code like `ECONNRESET` is NOT a status)
  // rather than in the message (all the nested shapes `describeSdkError` normalizes,
  // agent-instance.mjs); the cause walk is bounded so a cycle can't loop. The
  // STRUCTURED status (from the object / cause chain) is AUTHORITATIVE and is tracked
  // SEPARATELY from a status parsed out of the message text: readErrorBody appends the
  // arbitrary response body, and an SDK's own message may echo a `status code <n>`
  // that DISAGREES with its structured response, so a message-only status match must
  // stay SUBORDINATE to a contradictory structured status (#256 review).
  let msgLease = false;
  let msgOther = false;
  const m = HTTP_STATUS_RE.exec(msg);
  if (m) {
    const code = Number(m[1] ?? m[2]);
    if (code === 404 || code === 409) msgLease = true;
    else msgOther = true;
  }
  let structLease = false;
  let structOther = false;
  let e = err;
  for (let depth = 0; e != null && typeof e === 'object' && depth <= 4; depth += 1) {
    const s = e.status ?? e.statusCode ?? (e.response && (e.response.status ?? e.response.statusCode))
      ?? (typeof e.code === 'number' ? e.code : undefined);
    if (s === 409 || s === 404) structLease = true;
    else if (Number.isFinite(s)) structOther = true;
    e = e.cause;
  }
  // Structured status is AUTHORITATIVE: a definitive 404/409 on the object/cause chain
  // IS lease loss, and a contradictory (non-404/409) structured status vetoes
  // EVERYTHING below it — even a message that itself mentions `status code 404`, which
  // may merely be echoed from the arbitrary response body of a 5xx rejection (#256).
  if (structLease) return true;
  if (structOther) return false;
  // No structured status — fall back to the message-STAMPED transport status. The raw
  // settle client's authoritative status IS the `HTTP <n> from` stamp, so a 404/409
  // there is lease loss.
  if (msgLease) return true;
  // Message ownership phrases — engine-semantic (STRONG) or generic (WEAK) — are read
  // from the message, and readErrorBody appends the ARBITRARY response body to it, so
  // a NON-loss transport response (e.g. HTTP 500/400) whose body merely ECHOES
  // "not activated"/"lease mismatch"/"not found" is NOT a lease loss. A genuine engine
  // loss is always stamped 404/409 (handled above), so a contradictory (non-404/409)
  // message status vetoes EITHER phrase — removing only the false-ghost class.
  if (!msgOther && (LEASE_LOST_STRONG_RE.test(msg) || LEASE_LOST_WEAK_RE.test(msg))) return true;
  return false;
}

// #254 (PR #256 review): prune the per-key activation identity guard
// (`lastActivationByKey`) so it stays bounded no matter how settlements behave.
// A key whose fenced settle is still in flight (`settleInFlightByKey`, a Map of
// per-activation `id -> since`) is RETAINED past the soft size cap so an interrupted older
// runner's late settle can still find its identity and not resurrect a stale
// ghost. But that protection is itself TIME-BOUNDED — a settle that has hung past
// the ghost TTL (the production SDK settle path has no deadline, so a
// never-resolving `complete`/`fail` promise could otherwise pin its guard and its
// per-key counter forever) is treated as never-resolving, GC'd from
// `settleInFlightByKey`, and no longer protects its guard — AND a HARD ceiling
// (`hardMax`) evicts oldest-first REGARDLESS of protection, so even a flood of
// simultaneously-stuck settles can never grow the guard without bound. The
// `settleInFlightByKey` map is ALSO bounded on BOTH axes: per-KEY (`maxInFlightPerKey`)
// and total-KEYS (`maxKeys`, evicting oldest keys), so a stream of UNIQUE stuck keys
// can't grow it (or the per-prune scan cost) unbounded within the TTL either. The worst
// case is a bounded, self-expiring stale ghost (already capped + TTL'd elsewhere),
// never unbounded memory. Pure w.r.t. the two maps (mutated in place); `nowMs` is
// injected for deterministic tests.
export function pruneActivationGuard(lastActivationByKey, settleInFlightByKey, opts = {}) {
  const nowMs = Number.isFinite(opts.nowMs) ? opts.nowMs : Date.now();
  const ttlMs = Number.isFinite(opts.ttlMs) ? opts.ttlMs : SETTLEMENT_PENDING_GHOST_TTL_MS;
  const maxGhosts = Number.isFinite(opts.maxGhosts) ? opts.maxGhosts : 64;
  const hardMax = Number.isFinite(opts.hardMax) ? opts.hardMax : maxGhosts * 4;
  const maxInFlightPerKey = Number.isFinite(opts.maxInFlightPerKey)
    ? opts.maxInFlightPerKey
    : MAX_SETTLE_IN_FLIGHT_PER_KEY;
  // Total-KEYS ceiling on settleInFlightByKey itself. Defaults to the guard's hard
  // ceiling so the settle map is bounded by the same absolute constant.
  const maxKeys = Number.isFinite(opts.maxKeys) ? opts.maxKeys : hardMax;
  const isProtected = (key) => {
    const entries = settleInFlightByKey.get(key);
    if (!entries) return false;
    // Retained while ANY non-expired activation is still in flight: a newer same-key
    // run's fresh `since` keeps the guard even after an older run's `since` ages out.
    for (const since of entries.values()) {
      if (nowMs - (since ?? nowMs) <= ttlMs) return true;
    }
    return false;
  };
  // GC never-resolving in-flight markers so settleInFlightByKey itself stays
  // bounded (a hung settle's clear() may never run). Drop aged per-activation
  // entries individually, cap the per-key count so a same-key redelivery loop
  // cannot accumulate unbounded live entries WITHIN the TTL window, then drop a
  // key once it has no entries left.
  for (const [key, entries] of settleInFlightByKey.entries()) {
    for (const [id, since] of entries) {
      if (nowMs - (since ?? nowMs) > ttlMs) entries.delete(id);
    }
    // Per-key cap: evict oldest-first (insertion order === id order ===
    // non-decreasing `since`), retaining the newest live identity that governs
    // protection (#256 review).
    while (entries.size > maxInFlightPerKey) {
      const oldest = entries.keys().next().value;
      entries.delete(oldest);
    }
    if (entries.size === 0) settleInFlightByKey.delete(key);
  }
  // Total-keys ceiling on settleInFlightByKey itself. The per-key cap above bounds
  // each key's entry count, but a stream of UNIQUE keys each with a never-resolving
  // settle would still grow the OUTER map until each key's TTL — so a flood of
  // distinct stuck keys could enlarge the map (and make every prune scan more
  // expensive) within the TTL window. Evict oldest-first (insertion order) so the
  // settle map is ABSOLUTELY bounded like lastActivationByKey. Defined behavior for
  // an evicted identity: its marks are dropped, so its later clearSettleInFlight(mark)
  // is a harmless no-op (entries absent) and its guard loses protection here — it
  // then falls to the TTL / soft-cap / hard-ceiling eviction below, the SAME graceful
  // degradation as a TTL-expired settle. Worst case a bounded self-expiring stale
  // ghost, never unbounded memory (#256 review).
  if (settleInFlightByKey.size > maxKeys) {
    for (const key of [...settleInFlightByKey.keys()]) {
      if (settleInFlightByKey.size <= maxKeys) break;
      settleInFlightByKey.delete(key);
    }
  }
  // 1) TTL: drop aged, unprotected identity entries.
  for (const [key, v] of lastActivationByKey.entries()) {
    if (nowMs - (v.at ?? nowMs) > ttlMs && !isProtected(key)) lastActivationByKey.delete(key);
  }
  // 2) Soft size cap: evict oldest-first, retaining a live settle's guard.
  if (lastActivationByKey.size > maxGhosts) {
    for (const key of [...lastActivationByKey.keys()]) {
      if (lastActivationByKey.size <= maxGhosts) break;
      if (isProtected(key)) continue;
      lastActivationByKey.delete(key);
    }
  }
  // 3) Hard ceiling: protected keys alone can never grow past this — evict
  //    oldest-first regardless so the guard is ABSOLUTELY bounded.
  if (lastActivationByKey.size > hardMax) {
    for (const key of [...lastActivationByKey.keys()]) {
      if (lastActivationByKey.size <= hardMax) break;
      lastActivationByKey.delete(key);
    }
  }
}

// #254: wrap a job's fenced settle seam so a settle FAILURE that means the
// activation's lease was DEFINITIVELY lost (see isLeaseLostSettleError) — the
// fenced `complete`/`fail` was rejected with a 409 reclaim / 404 / "not activated"
// while the engine still projects the job `CREATED` — is recorded as
// `settlement-pending` for `supervisor status` BEFORE the error is re-thrown
// unchanged. A transient (5xx/429/network) or deterministic (validation/auth)
// settle failure is NOT recorded: those do not establish a stuck settlement, so
// marking them would surface a false stuck window. Purely observational: it never
// swallows the rejection or alters the settle outcome, so the runtime's dispatch
// handles the failed settle exactly as before. `onPending(job, phase)` is the
// recorder; `phase` is 'complete' or 'fail' (which settle call was stuck), and a
// throw from the recorder itself is swallowed so a marker write can never mask the
// real error. Retention of the activation identity guard across an interrupted
// runner's late settle is owned by the RUNNER lifecycle (markSettleInFlight from
// runner start to its finally), not this wrapper — so the guard is protected for
// the whole runner, including the awaits BEFORE the settle promise begins.
// @param {{ complete: Function, fail: Function }} settleJob  the per-activation settle seam (see bindJobSettle)
// @param {{ jobKey: string, type?: string, leaseToken?: string }} job  the activation being settled
// @param {(job: object, phase: 'complete'|'fail') => void} onPending  records the stuck settlement
// @returns {{ complete: Function, fail: Function }}
export function withSettlementPendingMarker(settleJob, job, onPending) {
  const mark = (phase) => {
    try { if (typeof onPending === 'function') onPending(job, phase); } catch { /* advisory only */ }
  };
  const around = async (phase, call) => {
    try {
      return await call();
    } catch (err) {
      // Only a definitive lease-loss rejection is a stuck settlement (#256 review).
      if (isLeaseLostSettleError(err)) mark(phase);
      throw err;
    }
  };
  return {
    complete: (variables) => around('complete', () => settleJob.complete(variables)),
    fail: (opts2) => around('fail', () => settleJob.fail(opts2)),
  };
}
