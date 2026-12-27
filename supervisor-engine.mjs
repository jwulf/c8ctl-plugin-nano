// @ts-check
/**
 * Concrete C8 v2 REST engine client — the {@link RawEngineClient} the
 * single-owner supervisor runtime consumes as its {@link EngineClient} port
 * (issue #156).
 *
 * #154's activation loop deliberately does NOT use the `@camunda8` SDK job
 * worker (`createJobWorker`): that convenience loop models one self-driving
 * poller per type with `maxJobsToActivate = maxParallel − active` and cannot
 * express "global capacity S shared across K types with per-type gating". The
 * supervisor rolls its own race over a NARROW single-shot engine surface — but
 * every call on that surface still PREFERS the injected `camunda` SDK client's
 * typed method, hand-rolling REST only as a standalone/wire-test fallback:
 *
 *   - `activate` → the SDK's typed `activateJobs` (operationId `activateJobs` →
 *     `POST <base>/jobs/activation`) for exactly ONE type, one long-poll,
 *     resolving 0..`maxJobsToActivate` jobs (0 == the long-poll expired empty).
 *     `activateJobs` is the SINGLE-SHOT primitive `createJobWorker` is built on;
 *     its input body (`JobActivationRequest`) is 1:1 with ours and its returned
 *     `CancelablePromise.cancel()` aborts the in-flight long-poll, so a losing
 *     `raceAll` fiber interrupts its poll at once. Falls back to the SAME call
 *     issued raw via `fetchImpl` when no SDK client is injected. `timeout` is the
 *     SHORT initial lock (the crash-safety net); `requestTimeout` is how long the
 *     call blocks server-side.
 *   - `extendLock` → the SDK's typed `updateJob` (operationId `updateJob`,
 *     `PATCH <base>/jobs/{jobKey}` with `{ changeset: { timeout } }`) when a
 *     `camunda` SDK client is injected, else the SAME call issued raw via
 *     `fetchImpl` (so the module stays wire-testable without a live client).
 *     The C8 contract SETs the lock to `ms` from now (a duration-from-now), which
 *     is exactly the supervisor's "extend the winner to the recovery window, then
 *     heartbeat" model — set, not accumulate. NOTE: there is no
 *     `/jobs/{jobKey}/timeout` sub-route — that was a drifted URL that 404s on the
 *     engine; the timeout is a `changeset` field on the job resource itself.
 *   - `complete` / `fail` → the SDK's typed `completeJob` / `failJob` (operationIds
 *     `completeJob` → `POST <base>/jobs/{jobKey}/completion`, `failJob` →
 *     `POST <base>/jobs/{jobKey}/failure`) when a `camunda` SDK client is injected,
 *     else the SAME calls issued raw via `fetchImpl` — the settle surface the
 *     supervisor's JobRunner uses once an agent finishes.
 *
 * The three POST-ACTIVATION commands take an optional lease token that FENCES them
 * against a superseded worker (the engine validates `updateJob` and requires it on
 * `completeJob`/`failJob`): `extendLock(jobKey, ms, leaseToken?)`,
 * `complete(jobKey, variables?, leaseToken?)`, and `fail(jobKey, { …, leaseToken? })`.
 * On every path (SDK + raw) it is sent as the TOP-LEVEL camelCase `leaseToken` wire
 * field and OMITTED when blank/absent (a non-leased job needs no fence).
 *
 * Every method on this surface (`activate`→`activateJobs`,
 * `extendLock`→`updateJob`, `complete`→`completeJob`, `fail`→`failJob`) PREFERS
 * the injected `camunda` client and only hand-rolls the REST call as a
 * standalone/wire-test fallback; there is no sanctioned raw-only method. This
 * convention is pinned by `supervisor-engine-sdk-preference.test.mjs` — a new
 * engine method that hits a raw route must either prefer an SDK method or be
 * added to that test's raw-only allowlist with a reason.
 *
 * This module is the raw-JS analogue of `agentic-endpoint.mjs`: it is Effect-free
 * (the supervisor's `makeEngineClient` lift wraps each method into the Effect
 * port + `SupervisorError` channel) and quarantines undici/`fetch` behind an
 * injectable `fetchImpl`, so it is wire-testable with a fake `fetch` and never
 * needs a live engine to cover its request shape / response mapping. A rejected
 * promise here (network error or non-2xx) surfaces through the port as a
 * `SupervisorError`, which the activation race treats as that poll losing and the
 * dispatch treats as a likely reclaim — never a crash.
 *
 * @typedef {import('./supervisor/src/ports.ts').ActivateRequest} ActivateRequest
 * @typedef {import('./supervisor/src/ports.ts').ActivatedJob} ActivatedJob
 * @typedef {import('./types/c8ctl-sdk.ts').CamundaClient} CamundaClient
 */
import { createActivationPool } from "./lib/activation-pool.mjs";

/**
 * Normalize a C8 REST base to `<origin>/v2`. The SDK's `restAddress` may or may
 * not already carry the `/v2` API prefix (CAMUNDA_REST_ADDRESS accepts either),
 * so strip a trailing `/v2` (and any trailing slashes) before re-adding exactly
 * one — mirroring the monolith's `normalizeRestBase` + `<base>/v2` convention so
 * the activation calls hit the SAME endpoint the reconcile reader reads from.
 */
export function v2Base(baseUrl) {
  const trimmed = String(baseUrl || "").replace(/\/+$/, "").replace(/\/v2$/i, "");
  return `${trimmed}/v2`;
}

/**
 * Build the request headers for an engine call. A ready-made `authHeaders` map
 * (from the activating SDK client's `getAuthHeaders()`, covering OAuth/basic/
 * none) wins over a bare bearer `token`; an empty map means unauthenticated —
 * deliberately no `Authorization` header (a local nano cluster is unauthed).
 * Matches `fetchLinkedResourceContent`'s auth precedence exactly.
 */
function buildHeaders({ token, authHeaders }) {
  const headers = { "Content-Type": "application/json", Accept: "application/json" };
  if (authHeaders && typeof authHeaders === "object") Object.assign(headers, authHeaders);
  else if (token) headers.Authorization = `Bearer ${token}`;
  return headers;
}

/**
 * True only for a plain object map (rejects `null`, arrays, and exotic objects
 * like `Date`/`Map`). The engine expects `variables`/`customHeaders` to be a
 * key/value map, so anything else is dropped rather than POSTed as a malformed
 * body or surfaced to the runner as an unexpected shape.
 */
function isPlainObjectMap(v) {
  if (v === null || typeof v !== "object" || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

/**
 * A non-blank lease token — the opaque per-activation `leaseToken` the engine
 * stamps on an agent job. When present it fences a post-activation command
 * (`updateJob`/complete/fail) so a SUPERSEDED worker's call is rejected 409
 * (`JobLeaseMismatch`) instead of silently mutating a job it no longer owns. A
 * blank/absent token is OMITTED so the unfenced operator/bulk path (the engine
 * treats a missing token as "always applies") is preserved untouched.
 */
function isNonBlankString(v) {
  return typeof v === "string" && v.trim() !== "";
}

/**
 * Map one raw v2 activated-job record to the port's {@link ActivatedJob}. Keys are
 * strings in v2. A record missing `jobKey`/`type` violates the `ActivatedJob`
 * contract (an empty key would produce `PATCH .../jobs//timeout`; an empty type
 * would dispatch a typeless job), so fail the whole activation rather than coerce
 * to `""` — a malformed engine response surfaces as a rejected activate() call.
 */
export function mapActivatedJob(raw) {
  return mapJob(raw);
}

function mapJob(raw) {
  const rawKey = raw?.jobKey ?? raw?.key;
  const jobKey = rawKey === undefined || rawKey === null ? "" : String(rawKey);
  const rawType = raw?.type;
  const type = rawType === undefined || rawType === null ? "" : String(rawType);
  if (!jobKey || !type) {
    const missing = !jobKey && !type ? "jobKey and type" : !jobKey ? "jobKey" : "type";
    // Summarise the record (keys/type/pdk) — never JSON.stringify the whole raw
    // job, which can carry `variables` (potentially sensitive payload) into
    // logs/error messages.
    const summary =
      raw && typeof raw === "object"
        ? `keys=[${Object.keys(raw).join(",")}] type=${JSON.stringify(rawType)} pdk=${JSON.stringify(
            raw.processDefinitionKey ?? raw.processDefinitionId,
          )}`
        : `type=${typeof raw}`;
    throw new Error(`activate: malformed activated job from engine (missing ${missing}): ${summary}`);
  }
  const job = { jobKey, type };
  const pdk = raw.processDefinitionKey ?? raw.processDefinitionId;
  if (pdk !== undefined && pdk !== null) job.processDefinitionKey = String(pdk);
  if (raw.variables !== undefined) job.variables = raw.variables;
  // Settle-path passthrough (issue #156): the runner needs the task headers (to
  // assemble the reserved task envelope + read the `linkName="prompt"` marker),
  // the retry count (to preserve/decrement it on a `fail`, matching the SDK job
  // object), and the process-instance key (audit/logging). These ride opaquely
  // to the runner exactly as the SDK job worker surfaces them.
  if (raw.customHeaders !== undefined && raw.customHeaders !== null && isPlainObjectMap(raw.customHeaders))
    job.customHeaders = raw.customHeaders;
  const rawRetries = raw.retries;
  if (rawRetries !== undefined && rawRetries !== null) {
    const n = Number(rawRetries);
    // Downstream treats retries as a non-negative integer (decremented on fail),
    // so normalize floats/negatives rather than pass a fractional/negative count.
    if (Number.isFinite(n)) job.retries = Math.max(0, Math.trunc(n));
  }
  const pik = raw.processInstanceKey;
  if (pik !== undefined && pik !== null) job.processInstanceKey = String(pik);
  // Engine-native AgentInstance attribution (issue #194): the element instance the
  // AgentInstance correlates on, the element id, and the opaque per-activation lease
  // token that lease-gates a `createAgentInstance` for an `external` agent job
  // (nanobpmn #1099/#1106). The Camunda v10 REST contract carries the lease on the
  // ACTIVATED JOB as `leaseToken` (jobs.yaml ActivatedJobResult) — NOT `jobLease`,
  // which is the field name only on the createAgentInstance/updateAgentInstance REQUEST
  // body (agent-instances.yaml). The harness carries ONE internal name — `leaseToken` —
  // all the way through, and translates to `jobLease` only at that SDK body (see
  // agent-instance.mjs). These ride opaquely to the runner exactly as the SDK activation
  // surfaces them; absent for ordinary (non-agent) jobs, in which case the
  // durable-transcript producer stays inert.
  const eik = raw.elementInstanceKey;
  if (eik !== undefined && eik !== null) job.elementInstanceKey = String(eik);
  const eid = raw.elementId;
  if (eid !== undefined && eid !== null) job.elementId = String(eid);
  // Camunda 8.10 names it `jobLeaseToken`; nanobpmn still emits legacy `leaseToken`
  // during its deprecation window (issue #277) — prefer the new name, fall back.
  const lease = raw.jobLeaseToken ?? raw.leaseToken;
  if (lease !== undefined && lease !== null) job.leaseToken = String(lease);
  return job;
}

async function readErrorBody(res) {
  try {
    const text = await res.text();
    return text ? ` — ${text.slice(0, 500)}` : "";
  } catch {
    return "";
  }
}

/**
 * Create the raw C8 v2 engine client.
 *
 * @param {object} opts
 * @param {string} opts.baseUrl          Engine REST base (with or without `/v2`).
 * @param {string} [opts.worker]         Worker id stamped on every activation (required by v2; defaults to `"c8ctl-supervisor"`).
 * @param {string} [opts.token]          Optional bearer token (unauthed when absent and no `authHeaders`).
 * @param {Record<string,string>|(() => (Record<string,string>|Promise<Record<string,string>>))} [opts.authHeaders] Ready-made auth header map, OR a resolver invoked per request (so rotating SDK auth — e.g. an OAuth bearer that refreshes — is re-derived each call rather than frozen). Wins over `token`.
 * @param {typeof fetch} [opts.fetchImpl] Injected `fetch` (defaults to the global; overridden in tests).
 * @param {number} [opts.requestTimeoutSlackMs] Extra ms added to a call's abort budget over its server long-poll (default 5000).
 * @param {boolean} [opts.reuseActivations] Share in-flight activations across polls (default true).
 * @param {Partial<Pick<CamundaClient, 'activateJobs' | 'updateJob' | 'completeJob' | 'failJob'>>} [opts.camunda] Optional Camunda SDK client. When present, each engine method prefers its typed SDK method over the raw fetch fallback: `activate`→`activateJobs` (`POST /v2/jobs/activation`, cancelled via the returned `CancelablePromise.cancel()`), `extendLock`→`updateJob` (`PATCH /v2/jobs/{jobKey}` `{ changeset: { timeout }, leaseToken? }`, likewise cancelled via `cancel()` when the extend's `AbortSignal` fires), `complete`→`completeJob` (`POST /v2/jobs/{jobKey}/completion`), `fail`→`failJob` (`POST /v2/jobs/{jobKey}/failure`). Each post-activation request carries the activation's top-level `leaseToken` (camelCase wire field) so the engine's lease fence accepts it.
 * @returns {{ activate(req: ActivateRequest, signal?: AbortSignal): Promise<ReadonlyArray<ActivatedJob>>, extendLock(jobKey: string, ms: number, leaseToken?: string, signal?: AbortSignal): Promise<void>, complete(jobKey: string, variables?: object, leaseToken?: string): Promise<void>, fail(jobKey: string, opts?: { retries?: number, errorMessage?: string, retryBackOff?: number, variables?: object, leaseToken?: string }): Promise<void> }} Every post-activation method takes the activation's `leaseToken` (Camunda-v10 lease fence): the engine validates it before mutating a leased job, so `extendLock`/`complete`/`fail` must each carry the token from the activation that owns the lock — omitting it is rejected once a job is leased. `extendLock` also accepts an optional `AbortSignal` so a hung extend can be cancelled (not merely abandoned) when the caller's deadline fires.
 */
export function createRawEngineClient(opts = /** @type {any} */ ({})) {
  const {
    baseUrl,
    worker = "c8ctl-supervisor",
    token,
    authHeaders,
    fetchImpl = fetch,
    requestTimeoutSlackMs = 5_000,
    camunda,
    reuseActivations = true,
  } = opts;
  if (typeof fetchImpl !== "function") {
    throw new TypeError("createRawEngineClient: `fetchImpl` must be a function (global fetch or an injected fake)");
  }
  if (typeof baseUrl !== "string" || baseUrl.trim() === "") {
    throw new TypeError("createRawEngineClient: `baseUrl` is required (the engine REST base, with or without `/v2`)");
  }
  // Trim before deriving the base: `v2Base` strips trailing `/` and `/v2` but
  // preserves interior/edge whitespace, so a base URL with leading/trailing
  // spaces (e.g. from env/config) would pass the non-empty check yet yield an
  // invalid request URL like `http://engine:8080 /v2/...`.
  const base = v2Base(baseUrl.trim());
  // Auth headers may be a static map OR a resolver function. SDK auth (e.g. an
  // OAuth bearer) rotates on token refresh, so a long-lived client must re-derive
  // headers PER CALL rather than freeze a startup snapshot that silently expires.
  // A static map (or bare token) is resolved once and reused.
  const resolveHeaders =
    typeof authHeaders === "function"
      ? async () => buildHeaders({ token, authHeaders: await authHeaders() })
      : (() => {
          const staticHeaders = buildHeaders({ token, authHeaders });
          return async () => staticHeaders;
        })();

  /**
   * Issue one call with an abort budget. `abortAfterMs <= 0` means no timer
   * (the caller relies purely on the server long-poll / connection). An optional
   * `extSignal` (e.g. the Effect fiber's interruption signal for the `activate`
   * long-poll) also aborts the in-flight fetch, so a losing `raceAll` fiber stops
   * its poll immediately instead of leaking it until the budget timer fires.
   */
  // `consume(res)`, when given, reads the body INSIDE the abort budget: a response
  // whose body stalls after the headers must still be aborted (issue #551).
  async function call(url, init, abortAfterMs, extSignal, consume) {
    const controller = new AbortController();
    const timer = abortAfterMs > 0 ? setTimeout(() => controller.abort(), abortAfterMs) : null;
    const onExtAbort = () => controller.abort();
    if (extSignal) {
      if (extSignal.aborted) controller.abort();
      else extSignal.addEventListener("abort", onExtAbort, { once: true });
    }
    try {
      const headers = await resolveHeaders();
      const res = await fetchImpl(url, { ...init, headers, signal: controller.signal });
      return consume ? await consume(res) : res;
    } finally {
      if (timer) clearTimeout(timer);
      if (extSignal) extSignal.removeEventListener("abort", onExtAbort);
    }
  }

  // Issue #551: never abort a losing race poll (that destroys its keep-alive
  // socket); detach it instead, and let the next poll of that type adopt
  // it; jobs it returns before that go to the late-jobs receiver. `reuseActivations: false` restores the old cancel.
  let pool = null;
  /** @type {(jobs: any[], lockRemainingMs: number) => void} */
  let onLate = () => {};

  const client = {
    /** Register the receiver of late activations (the supervisor hands them back to the engine). */
    onLateJobs: (handler) => { onLate = handler; },

    activationStats: () => (pool ? pool.stats() : null),

    /** Worker shutdown: abort pooled (detached) activations so none outlives teardown. */
    close: () => { if (pool) pool.close(); },

    // Arrow, not an async method: the SDK-preference scan classifies `activateOnce`, the
    // one method that reaches the wire.
    activate: (req, signal) => (pool ? pool.activate(req, signal) : client.activateOnce(req, signal)),

    /** ONE real activation request (cancelled by `signal`); `activate` goes through the pool. */
    async activateOnce(req, signal) {
        // Prefer the SDK's typed `activateJobs` (operationId `activateJobs` →
        // `POST /v2/jobs/activation`) so the ONE-type long-poll tracks the engine
        // contract instead of a hand-rolled body/URL. The SDK's `createJobWorker`
        // convenience loop can't express the supervisor's global-capacity single
        // race — but `activateJobs` is the SAME single-shot primitive that loop is
        // built on, and its input body (`JobActivationRequest`) is 1:1 with ours.
        // Its `CancelablePromise.cancel()` aborts the in-flight long-poll, so a
        // losing `raceAll` fiber (interruption → `signal.aborted`) stops its poll
        // immediately. Fall back to the SAME call issued raw via `fetchImpl` when no
        // SDK client is injected (keeps this module wire-testable and standalone).
        // `timeout` is the SHORT initial lock applied to any returned job;
        // `requestTimeout` is the server-side long-poll window.
        const input = {
          type: req.type,
          worker,
          maxJobsToActivate: req.maxJobsToActivate,
          timeout: req.lockMs,
          requestTimeout: req.requestTimeoutMs,
          // Request a per-activation lease (Camunda v10 `withLease`): the engine then
          // stamps each activated job with a distinct opaque `leaseToken`
          // (ActivatedJobResult.leaseToken) which lease-gates the external agent job's
          // `createAgentInstance` (nanobpmn #1099/#1106). Without it the token is absent
          // and the durable AgentInstance producer stays inert.
          withLease: true,
        };
        // Give the abort budget slack over the server long-poll so we don't cancel
        // a still-valid long-poll a hair before the server would answer it.
        const abortAfterMs = req.requestTimeoutMs > 0 ? req.requestTimeoutMs + requestTimeoutSlackMs : 0;
        if (camunda && typeof camunda.activateJobs === "function") {
          const p = camunda.activateJobs(input);
          // Wire BOTH cancellation sources onto the CancelablePromise: the external
          // interruption signal (fiber lost the race) and the client-side abort
          // budget (a hung connection past the server window). `cancel()` aborts the
          // SDK's own AbortController, ending the long-poll.
          // An SDK promise without `.cancel()` cannot be stopped, so the budget and the
          // signal also REJECT our wait (`stop`): the caller and the pool entry then settle
          // instead of every later poll adopting a request that may never answer.
          /** @type {(why: string) => void} */
          let stop = () => {};
          const stopped = new Promise((_r, reject) => {
            stop = (why) => reject(Object.assign(new Error(`activate ${req.type}: ${why}`), { name: "AbortError" }));
          });
          stopped.catch(() => {});
          const cancel = (why) => {
            if (typeof p?.cancel === "function") p.cancel();
            stop(why);
          };
          const timer = abortAfterMs > 0 ? setTimeout(() => cancel(`aborted after ${abortAfterMs}ms budget`), abortAfterMs) : null;
          const onExtAbort = () => cancel("aborted");
          if (signal) {
            if (signal.aborted) onExtAbort();
            else signal.addEventListener("abort", onExtAbort, { once: true });
          }
          try {
            const result = await Promise.race([p, stopped]);
            const jobs = Array.isArray(result?.jobs) ? result.jobs : Array.isArray(result) ? result : [];
            return jobs.map(mapJob);
          } catch (err) {
            const e = /** @type {Error & { status?: number }} */ (new Error(`activate ${req.type}: SDK activateJobs failed: ${err?.message ?? err}`, { cause: err }));
            const st = Number(err?.status ?? err?.statusCode ?? err?.response?.status);
            if (Number.isInteger(st)) e.status = st; // #502: structured status for auth-rejected detection
            throw e;
          } finally {
            if (timer) clearTimeout(timer);
            if (signal) signal.removeEventListener("abort", onExtAbort);
          }
        }
        const body = JSON.stringify(input);
        const json = await call(`${base}/jobs/activation`, { method: "POST", body }, abortAfterMs, signal, async (res) => {
          if (!res || !res.ok) {
            const status = res ? res.status : "?";
            const e = /** @type {Error & { status?: number }} */ (new Error(`activate ${req.type}: HTTP ${status} from ${base}/jobs/activation${res ? await readErrorBody(res) : ""}`));
            if (res) e.status = res.status; // #502: structured status for auth-rejected detection
            throw e;
          }
          return res.json();
        });
        const jobs = Array.isArray(json?.jobs) ? json.jobs : Array.isArray(json) ? json : [];
        return jobs.map(mapJob);
      },

    async extendLock(jobKey, ms, leaseToken, signal) {
      // Prefer the SDK's typed `updateJob` (operationId `updateJob` →
      // `PATCH /v2/jobs/{jobKey}` with `{ changeset: { timeout } }`) so the lock
      // extension tracks the engine contract instead of a hand-rolled URL. Fall
      // back to the SAME call issued raw when no SDK client is injected (keeps
      // this module wire-testable and usable standalone).
      //
      // `leaseToken` (when present) is a TOP-LEVEL sibling of `changeset`/`jobKey`
      // — NOT nested in the changeset — matching the Camunda v10 `JobUpdateRequest`.
      // The wire field is camelCase `leaseToken` (the engine's `JobUpdateRequest`
      // deserializes it via `#[serde(rename = "leaseToken")]` into its internal
      // `lease_token` field), so BOTH the SDK and this raw PATCH send the same
      // camelCase key. It FENCES the extend: a superseded
      // worker whose lease has been reassigned is rejected 409 (`JobLeaseMismatch`)
      // rather than renewing a lock it no longer owns, which is what let a reclaimed
      // agent job keep running and loop (empty transcript husks). Omitted when blank
      // so the unfenced operator/bulk path is unchanged.
      const fence = isNonBlankString(leaseToken) ? { jobLeaseToken: leaseToken } : {};
      if (camunda && typeof camunda.updateJob === "function") {
        // Mirror `activate`: wire the external abort `signal` (fired when the
        // dispatch-side `Effect.timeout`/interruption cancels a hung beat) onto the
        // SDK call's `CancelablePromise.cancel()` when it exposes one, so a wedged
        // `updateJob` is actually cancelled rather than left in flight to (late)
        // re-lock a job whose lease we've already treated as lost.
        const p = camunda.updateJob({ changeset: { timeout: ms }, jobKey: String(jobKey), ...fence });
        const cancel = typeof p?.cancel === "function" ? () => p.cancel() : () => {};
        const onExtAbort = () => cancel();
        if (signal) {
          if (signal.aborted) cancel();
          else signal.addEventListener("abort", onExtAbort, { once: true });
        }
        try {
          await p;
          return;
        } catch (err) {
          throw new Error(`extendLock ${jobKey}: SDK updateJob failed: ${err?.message ?? err}`, { cause: err });
        } finally {
          if (signal) signal.removeEventListener("abort", onExtAbort);
        }
      }
      const url = `${base}/jobs/${encodeURIComponent(jobKey)}`;
      const res = await call(
        url,
        { method: "PATCH", body: JSON.stringify({ changeset: { timeout: ms }, ...fence }) },
        15_000,
        signal,
      );
      if (!res || !res.ok) {
        const status = res ? res.status : "?";
        throw new Error(`extendLock ${jobKey}: HTTP ${status} from ${url}${res ? await readErrorBody(res) : ""}`);
      }
    },

    // ---- Job completion / failure ------------------------------------------
    // The narrow surface the supervisor's JobRunner needs to SETTLE a job once
    // its agent harness finishes — the analogue of the SDK job object's
    // `job.complete()` / `job.fail()` (which the per-type SDK poller path in
    // `workAgent` still uses). A plain `ActivatedJob` (jobKey/type/variables)
    // carries no settle methods, so the supervisor path settles via these calls.
    // Like `extendLock`, each PREFERS the injected `camunda` SDK client's typed
    // method (`completeJob` / `failJob`) and only hand-rolls the REST call as a
    // standalone/wire-test fallback. Effect-free and wire-testable; a non-2xx /
    // SDK rejection (e.g. a 409 when the lock lapsed and the job was reclaimed)
    // surfaces as a rejected promise for the port to map.

    async complete(jobKey, variables, leaseToken) {
      // Prefer the SDK's typed `completeJob` (operationId `completeJob` →
      // `POST /v2/jobs/{jobKey}/completion` with `{ variables }`) when a `camunda`
      // SDK client is injected, else the SAME call issued raw via `fetchImpl`. The
      // result-variable map the model produced is merged onto the process
      // instance. C8 v2 answers 204 No Content on success.
      //
      // `leaseToken` (top-level, like the extend) FENCES the completion: the engine
      // validates it with `required=true`, so for a LEASED job the matching token
      // MUST be supplied — a superseded worker (whose token rotated when the job was
      // re-activated) is rejected `JobLeaseMismatch`, never clobbering the newer
      // activation's result. A non-leased job carries no `job.leaseToken`, so the
      // field is omitted and no token is required.
      const vars = isPlainObjectMap(variables) ? { variables } : {};
      const fence = isNonBlankString(leaseToken) ? { jobLeaseToken: leaseToken } : {};
      if (camunda && typeof camunda.completeJob === "function") {
        try {
          await camunda.completeJob({ jobKey: String(jobKey), ...vars, ...fence });
          return;
        } catch (err) {
          throw new Error(`complete ${jobKey}: SDK completeJob failed: ${err?.message ?? err}`, { cause: err });
        }
      }
      const url = `${base}/jobs/${encodeURIComponent(jobKey)}/completion`;
      const res = await call(url, { method: "POST", body: JSON.stringify({ ...vars, ...fence }) }, 15_000);
      if (!res || !res.ok) {
        const status = res ? res.status : "?";
        throw new Error(`complete ${jobKey}: HTTP ${status} from ${url}${res ? await readErrorBody(res) : ""}`);
      }
    },

    async fail(jobKey, opts, signal) {
      // Tolerate a `null` opts the same as `undefined` (mirrors `complete`'s
      // null-safe `variables`), so a caller passing `null` never trips the
      // signature-destructure TypeError.
      const { retries = 0, errorMessage, retryBackOff, variables, leaseToken } = opts || {};
      // Normalize retries to a non-negative integer (mirrors `mapJob`), so a
      // string/float/negative never reaches the engine (or SDK) as an invalid
      // count. `retries > 0` re-queues for another attempt, `retries === 0`
      // raises an incident. Optional fields are omitted when absent so the engine
      // applies its own defaults.
      const nRetries = Number(retries);
      const normRetries = Number.isFinite(nRetries) ? Math.max(0, Math.trunc(nRetries)) : 0;
      const extra = {};
      if (errorMessage !== undefined && errorMessage !== null) extra.errorMessage = String(errorMessage);
      if (Number.isFinite(retryBackOff) && retryBackOff > 0) extra.retryBackOff = retryBackOff;
      if (isPlainObjectMap(variables)) extra.variables = variables;
      // Same lease fencing as `complete` (engine validates `failJob` with
      // `required=true`): a leased job's failure must carry the matching token or a
      // superseded worker's fail is rejected; omitted for a non-leased job.
      if (isNonBlankString(leaseToken)) extra.jobLeaseToken = leaseToken; // Camunda 8.10 wire name (issue #277)
      // Prefer the SDK's typed `failJob` (operationId `failJob` →
      // `POST /v2/jobs/{jobKey}/failure`) when a `camunda` SDK client is injected,
      // else the SAME call issued raw via `fetchImpl`. C8 v2 answers 204.
      if (camunda && typeof camunda.failJob === "function") {
        // Like `extendLock`: an abort `signal` (a hand-back whose lease budget ran out)
        // cancels the SDK request instead of leaving it in flight.
        const p = camunda.failJob({ jobKey: String(jobKey), retries: normRetries, ...extra });
        const cancel = typeof p?.cancel === "function" ? () => p.cancel() : () => {};
        if (signal) {
          if (signal.aborted) cancel();
          else signal.addEventListener("abort", cancel, { once: true });
        }
        try {
          await p;
          return;
        } catch (err) {
          throw new Error(`fail ${jobKey}: SDK failJob failed: ${err?.message ?? err}`, { cause: err });
        } finally {
          if (signal) signal.removeEventListener("abort", cancel);
        }
      }
      const url = `${base}/jobs/${encodeURIComponent(jobKey)}/failure`;
      const res = await call(url, { method: "POST", body: JSON.stringify({ retries: normRetries, ...extra }) }, 15_000, signal);
      if (!res || !res.ok) {
        const status = res ? res.status : "?";
        throw new Error(`fail ${jobKey}: HTTP ${status} from ${url}${res ? await readErrorBody(res) : ""}`);
      }
    },
  };
  if (reuseActivations) {
    pool = createActivationPool({
      issue: (req, signal) => client.activateOnce(req, signal),
      onLate: (jobs, lockRemainingMs) => onLate(jobs, lockRemainingMs),
    });
  }
  return client;
}
