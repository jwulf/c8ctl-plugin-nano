// Engine-native AgentInstance / AgentHistory producer (issue #194).
//
// When the harness activates a job whose element carries
// `zeebe:agentDefinition agentType="external"`, this module mints an engine-native
// `AgentInstance` (Camunda 8.10 / nanobpmn) and streams the agent's ACP turns into
// the append-only `AgentHistory` via the host-provided `@camunda8/orchestration-cluster-api`
// SDK client (`createAgentInstance` / `updateAgentInstance`). This is the DURABLE
// historical/metrics producer that replaces the fragile app-side transcript relay
// side-channel — the relay stays as a live overlay; nothing here removes it.
//
// The ACP → AgentHistory translation is a port of the canonical
// `@nanobpm/agentic/session/acp` `classifyUpdate` bridge (the same classifier the
// transcript-chunk producer uses), so a producer and the engine's read model can
// never diverge on the semantic shape of a turn.
//
// Everything at the process edge is injected (the SDK client, the classifier, the
// clock), so the producer is driven deterministically under `node --test` with an
// in-memory fake client. The producer is ENTIRELY best-effort: a failure to mint or
// append an AgentInstance must NEVER crash the harness or change `job.complete`
// behaviour — the AgentInstance lifecycle is orthogonal to job completion.

import { hostname } from 'node:os';
import { resourceBlock } from './tool-resources.mjs';

import { sessionAcp as defaultSessionAcp } from './agentic.mjs';

// The two AgentInstance surfaces we call on the host SDK client. A client missing
// either method (an older SDK) disables the producer rather than throwing.
const SDK_CREATE = 'createAgentInstance';
const SDK_UPDATE = 'updateAgentInstance';

const isNonBlank = (v) => v != null && String(v).trim() !== '';
const isPlainObject = (v) => v != null && typeof v === 'object' && !Array.isArray(v);

// #229: collapse CR/LF (and other line/para separators) to a single space so a
// multiline engine error can't split one correlation record across several
// worker-log lines — that would both dilute the status/body diagnostic and let a
// crafted error body spoof extra log lines. Used by the one-line #229 renderers.
const oneLine = (v) => String(v).replace(/[\r\n\t\f\v\u0085\u2028\u2029]+/g, ' ');

// Default create-retry backoff (issue #230). A transient createAgentInstance
// rejection at second 0 (e.g. a lease fence that has not yet settled) must NOT
// forfeit the whole run's durable transcript, so a failed/absent create is
// retried — idempotently, correlated on the elementInstanceKey — rather than
// disabling the producer. Retries are paced by exponential backoff (capped) and
// driven lazily by the ACP hot path, so a create that becomes possible mid-run
// is picked up without hammering the engine.
const DEFAULT_CREATE_RETRY_BASE_MS = 1000;
const DEFAULT_CREATE_RETRY_MAX_MS = 30000;

// Bound on the pre-mint replay buffer (issue #230). Until the create succeeds there
// is no agentInstanceKey to append against, so ACP updates that arrive while a create
// is still being retried are buffered and replayed once the instance mints — that is
// what keeps a transient create failure from silently losing the agent's actual work.
// The buffer is capped so a create that never succeeds cannot grow it without bound;
// once full, further updates are dropped (with a one-time warning) rather than
// evicting the earliest turns, so the replayed transcript stays a contiguous prefix.
// The cap is applied on BOTH a slot count and an approximate byte budget: a streamed
// response can emit many token-chunk notifications, so a raw-count cap alone would let
// a chunk storm exhaust the buffer and silently truncate the transcript — the byte
// budget bounds the actual payload, and dropped updates are COUNTED and reported on
// replay so any truncation is visible rather than silent (issue #230).
const DEFAULT_PRE_MINT_BUFFER_MAX = 1000;
const DEFAULT_PRE_MINT_BUFFER_MAX_BYTES = 8_000_000;

// On a successful job end, complete() drains pending appends and drives a final
// `status: 'IDLE'` update directly (not via the best-effort append queue) and
// RETRIES transient failures a bounded number of times. Per Camunda 8.10 and
// nanobpmn parity (#274), AgentInstanceUpdateStatusEnum is
// { IDLE, THINKING, TOOL_CALLING, TOOL_DISCOVERY } — UPDATE never accepts
// COMPLETED (that returns HTTP 422); the engine itself completes all active
// AgentInstances when the owning process instance ends.
const DEFAULT_TERMINAL_RETRY_MAX = 3;

// Bound on complete()'s last-chance create attempt (issue #230). The harness awaits
// complete() BEFORE it settles the job (c8ctl-plugin.js), and the final un-throttled
// createAgentInstance attempt awaits the SDK promise, which has no timeout of its own.
// An AgentInstance outage that hangs that request would otherwise block complete()
// indefinitely and could expire the job lease — the opposite of the "best-effort /
// job completion unaffected" contract. So the final attempt is awaited only up to this
// bound; past it we stop awaiting (the idempotent request is left to settle in the
// background) and let the job settle. `0`/non-positive disables the bound.
const DEFAULT_FINALIZE_TIMEOUT_MS = 10_000;

// Circuit-breaker cap on the number of concurrent, still-in-flight createAgentInstance
// requests (issue #230). Retiring a hung create frees the `creating` slot for a fresh
// retry, but the underlying SDK POST is NOT cancellable — it stays outstanding until it
// finally settles (maybe never, during an engine outage). Because the retry backoff
// starts at ~1s while a hung request isn't retired until finalizeTimeoutMs (~10s),
// frequent ACP updates could otherwise launch a new POST every backoff window while the
// earlier retired-but-hung POSTs are all still in flight, accumulating overlapping
// requests and hammering the engine. This bounds the outstanding POSTs: once this many
// are in flight, maybeStartCreate() pauses new attempts until one settles.
const DEFAULT_MAX_INFLIGHT_CREATES = 3;

// Backpressure cap on the post-mint append backlog (issue #230). Appends are serialized
// on `queue`, and each is individually bounded at finalizeTimeoutMs — so during a
// prolonged AgentInstance outage every append can take the full bound to settle. Without
// a cap, ingest() (the ACP hot path is non-blocking) could enqueue an unbounded backlog
// of turn closures/payloads and keep draining it for hours after complete() returns,
// retaining all of it in memory. Once this many appends are pending, the NEWEST turn is
// dropped and counted (warn-once), mirroring the pre-mint buffer's explicit drop policy
// so the truncation is visible rather than a silent unbounded backlog.
const DEFAULT_MAX_PENDING_APPENDS = 1000;

// Companion BYTE cap on the post-mint append backlog (issue #230). The count cap above
// bounds only the NUMBER of pending appends, but each retained turn closure holds the
// full `turn` payload — and a single tool result/argument can be arbitrarily large — so
// a backlog well under `maxPendingAppends` can still consume unbounded memory during an
// AgentInstance outage. Mirror the pre-mint buffer's byte cap: once the pending appends'
// approximate serialized size would exceed this, DROP the newest turn (counted, warn-once)
// like the count cap, so the memory bound holds regardless of per-turn size.
const DEFAULT_MAX_PENDING_APPEND_BYTES = 8_000_000;

// Byte cap on the streaming coalescing buffer for a SINGLE in-flight assistant message
// (issue #230). A `message` update streams as many token-chunk notifications that are
// coalesced in `pendingMessage.texts` until a boundary (role/messageId change, tool
// call/result, drain, or completion) flushes them into ONE turn. Until that flush the
// chunks are held in memory and are NOT yet subject to the post-mint append/pre-mint
// buffer byte caps — so a single very long (or never-terminated) response could grow
// the coalescing buffer without bound. Once the buffered chunks' approximate size would
// exceed this, DROP further chunks (counted, warn-once) and mark the message truncated,
// so the flushed turn carries a visible truncation marker rather than the buffer growing
// unbounded — the same explicit "bound + surface the drop" policy as the other buffers.
const DEFAULT_MAX_PENDING_MESSAGE_BYTES = 8_000_000;

// Race a best-effort promise against `timeoutMs`, reporting WHICH won, without ever
// rejecting. Used to bound every create attempt so a hung createAgentInstance can
// neither block activate() (which gates whether the harness runs at all) nor
// complete() (which gates job settlement / lease expiry) — issue #230. Resolves `true`
// when the promise settles (success OR failure — both are best-effort) within the
// window, or `false` when the timeout wins. `timeoutMs<=0` waits unbounded (always
// resolves `true` once the promise settles). The underlying attempt is not cancelled
// (the SDK call is not cancellable) but is left to settle in the background; its late
// result is neutralised by the caller's identity guard, and createAgentInstance is
// idempotent per elementInstanceKey.
function settleWithin(promise, timeoutMs, setTimer = setTimeout) {
  const settled = Promise.resolve(promise).then(
    () => true,
    () => true,
  );
  if (!(timeoutMs > 0)) return settled;
  return new Promise((resolve) => {
    // This is a REQUIRED deadline timer, not a hygiene timer: it is the guarantee
    // that lets activate()/complete() return when the SDK promise is hung, so it must
    // keep the event loop alive until it fires (or is cleared on settle). unref()'ing
    // it would let a client-side hang with no other active handle exit the worker
    // before the bound resolves, defeating the guarantee (issue #230). It is always
    // cleared the instant the promise settles, so it never outlives its purpose.
    const timer = setTimer(() => resolve(false), timeoutMs);
    settled.then((won) => {
      clearTimeout(timer);
      resolve(won);
    });
  });
}

// Await an SDK call up to `timeoutMs`, resolving to its value on success, RE-THROWING
// its rejection, or throwing a synthetic timeout error (tagged `__nanoTimeout`) when
// the deadline wins — the underlying call is left to settle in the background. Unlike
// `settleWithin` (which only reports WHO won) this preserves the call's outcome, so a
// bounded terminal update can still observe success/failure while never blocking job
// settlement on a hung request past its lease (issue #230). `timeoutMs<=0` is unbounded.
async function callWithin(promise, timeoutMs, setTimer = setTimeout) {
  if (!(timeoutMs > 0)) return promise;
  let timer;
  const deadline = new Promise((_resolve, reject) => {
    // Required deadline timer (see settleWithin) — deliberately NOT unref()'d.
    timer = setTimer(() => {
      const err = new Error(`SDK call timed out after ${timeoutMs}ms`);
      err.__nanoTimeout = true;
      reject(err);
    }, timeoutMs);
  });
  try {
    return await Promise.race([Promise.resolve(promise), deadline]);
  } finally {
    clearTimeout(timer);
  }
}

// Cap the normalized SDK error body before logging so an oversized/multiline engine
// response can't overwhelm the per-worker log (matches supervisor-engine.mjs).
const SDK_ERROR_BODY_MAX = 500;

// Fold line breaks into a visible inline marker and cap length so a diagnostic stays ONE
// correlatable, volume-bounded log line: a multiline SDK body/message would otherwise
// split the worker log across lines (breaking correlation), and an over-long message
// that embeds a large body would bypass the body cap and flood the log (issue #230).
// Cover the SAME line-separator set as `oneLine` (CR/LF plus U+0085/U+2028/U+2029) so a
// Unicode line separator in an engine body/message can't slip past the guard and split
// the correlation record.
function normalizeSdkText(value, max) {
  let s = String(value).replace(/[\r\n\u0085\u2028\u2029]+/g, ' ⏎ ');
  if (s.length > max) s = `${s.slice(0, max)}… (${s.length} chars)`;
  return s;
}

/**
 * Pull the diagnosable facts out of an SDK/transport rejection so a create/append
 * failure is LOUD and root-causable (issue #230 ask 1 / #229): the HTTP status and
 * the engine's response body distinguish a lease-fence rejection from a schema
 * error — an "SDK status 400" message alone is useless. Tolerant of the various
 * error shapes the `@camunda8/orchestration-cluster-api` client and the underlying
 * transport surface (statusCode / status / nested response / body / data).
 *
 * Walks a BOUNDED `cause` chain (issue #289 review): the SDK/transport frequently
 * wraps the real rejection in an outer error whose own `status`/`response` is unset,
 * leaving the HTTP status only on `err.cause` (this repository already treats
 * `err.cause` as a supported SDK-status shape — `isLeaseLostSettleError`,
 * c8ctl-plugin.js). Without the walk a cause-wrapped 409/404 surfaces
 * `status === null`, so it is neither ADOPTED (`parseAssociatedInstanceKey`) nor
 * classified PERMANENT (`isPermanentCreateStatus`) and continues the retry loop this
 * change exists to stop. The first non-null status / non-empty body found from the
 * outermost error inward wins (the outermost shape is the most specific surface), and
 * the walk is depth-capped so a cyclic cause can't loop.
 */
export function describeSdkError(err) {
  if (err == null) return { status: null, body: null, message: String(err) };
  let status = null;
  let body = null;
  let message = null;
  let node = err;
  for (let depth = 0; node != null && typeof node === 'object' && depth <= 4; depth += 1) {
    if (status == null) {
      status =
        node.statusCode ??
        node.status ??
        node.response?.status ??
        node.response?.statusCode ??
        (typeof node.code === 'number' ? node.code : null) ??
        null;
    }
    if (body == null) {
      body =
        node.body ??
        node.responseBody ??
        node.response?.body ??
        node.response?.data ??
        node.data ??
        null;
    }
    if (message == null && isNonBlank(node.message)) {
      message = String(node.message);
    }
    node = node.cause;
  }
  if (body != null && typeof body !== 'string') {
    try {
      body = JSON.stringify(body);
    } catch {
      body = String(body);
    }
  }
  // Normalize line breaks and cap BOTH the response body and the error message so a
  // multiline or oversized engine response/error can neither split the single
  // correlatable log line nor bypass the length cap (a message that embeds a large
  // body must not sneak past the body cap) — issue #230. Matches the raw engine
  // adapter's 500-char cap (supervisor-engine.mjs readErrorBody).
  const normalizedBody = body != null ? normalizeSdkText(body, SDK_ERROR_BODY_MAX) : null;
  const rawMessage = message != null ? message : String(err);
  const normalizedMessage = normalizeSdkText(rawMessage, SDK_ERROR_BODY_MAX);
  return { status: status ?? null, body: normalizedBody, message: normalizedMessage };
}

/**
 * True when an HTTP status marks a PERMANENT rejection of the final
 * status→IDLE update (issue #275, #274): a 4xx (a stale lease fence, an invalid
 * transition, a contract error like 422) will not succeed on a blind retry, so
 * the producer stops retrying it immediately instead of burning the remaining
 * attempts against a dying lease. 5xx / network / timeout failures are potentially
 * transient and still retry. `null`/unknown statuses are treated as transient
 * (retry) — fail-safe toward recovery, not toward giving up.
 *
 * Two 4xx statuses are the exception — NOT permanent, because a retry can still
 * succeed:
 *   - HTTP 429 (Too Many Requests): rate limiting, so a retry (after backoff) can
 *     succeed. This repository already treats 429 as non-lease-loss/transient
 *     elsewhere (supervisor.test.mjs), so classifying it as permanent here would
 *     give up after one attempt and strand the instance non-terminal.
 *   - HTTP 408 (Request Timeout): a transient server-side timeout of the request,
 *     not a durable rejection of the transition, so the terminal update can succeed
 *     when retried. Classifying it as permanent would strand the AgentInstance
 *     non-terminal after a single attempt over a temporary timeout.
 */
export function isPermanentTerminalStatus(status) {
  const n = Number(status);
  if (n === 429 || n === 408) return false;
  return Number.isFinite(n) && n >= 400 && n < 500;
}

/**
 * True when a createAgentInstance HTTP status is a PERMANENT rejection that a blind
 * retry can never turn into a mint (issue #289): the retry loop was observed burning
 * up to 79 attempts against a permanent 4xx (a 409 "already associated", a 404
 * "element instance is not active", a 400 "invalid agent history"). A 4xx will not
 * succeed on reissue, so the producer stops retrying immediately and stays inert for
 * the rest of the run. 5xx / network / timeout / unknown statuses are potentially
 * transient and still retry — fail-safe toward recovery.
 *
 * Mirrors `isPermanentTerminalStatus`'s two carve-outs (429 rate-limit, 408 request
 * timeout) since those CAN succeed on a later attempt. A 409 is permanent here but is
 * handled specially by the caller BEFORE this check: a 409 that names an existing
 * agent instance is ADOPTED (`parseAssociatedInstanceKey`), not abandoned.
 */
export function isPermanentCreateStatus(status) {
  const n = Number(status);
  if (n === 429 || n === 408) return false;
  return Number.isFinite(n) && n >= 400 && n < 500;
}

/**
 * Extract the already-associated AgentInstance key from a createAgentInstance 409
 * rejection (issue #289). When an activation's run is interrupted the producer leaves
 * the instance open so a retry can continue it; the retry then calls
 * createAgentInstance again and the engine rejects with HTTP 409 and a body/message
 * like "element instance 247794 is already associated with agent instance 247990".
 * That conflict is PERMANENT — the element instance already owns instance 247990 — so
 * the correct response is to ADOPT 247990 (resume appending to it), not to retry the
 * create 79 times. Returns the associated instance key as a string, or null when the
 * error is not a parseable "already associated" conflict.
 *
 * Reads BOTH the normalized message and body (describeSdkError surfaces either),
 * tolerant of surrounding text and casing.
 */
export function parseAssociatedInstanceKey(desc) {
  if (!isPlainObject(desc)) return null;
  const re = /already associated with agent instance\s+["']?(\d+)["']?/i;
  for (const field of [desc.message, desc.body]) {
    if (!isNonBlank(field)) continue;
    const m = re.exec(String(field));
    if (m && isNonBlank(m[1])) return String(m[1]).trim();
  }
  return null;
}

// Redact a lease token down to a presence + short tail so it can be logged for
// correlation without leaking the opaque fence value. For a short token a last-4
// tail would reveal most (or all) of the value, so emit a fixed redacted marker
// instead — `isExternalAgentJob` accepts any non-blank token, so a short/custom
// value must never be logged verbatim. The tail is only kept once the token is
// longer than 8 characters, matching the producer's `leaseNote()` threshold so both
// diagnostics disclose the same amount. The presence signal is preserved either way.
export function leaseTokenLabel(leaseToken) {
  if (!isNonBlank(leaseToken)) return 'ABSENT';
  const s = String(leaseToken);
  return s.length > 8 ? `present(…${oneLine(s.slice(-4))})` : 'present(short)';
}

/**
 * Is this activated job an `external` (job-backed) agent job — i.e. one whose
 * element carries `zeebe:agentDefinition agentType="external"`?
 *
 * The engine surfaces exactly this eligibility as the pair of fields it stamps on
 * an external agent job's activation: an opaque per-activation lease token —
 * `leaseToken` on the activated job (Camunda v10 ActivatedJobResult; distinct from
 * the job's `deadline`, nanobpmn #1106) — plus the `elementInstanceKey` the
 * AgentInstance correlates on. The engine-native `aiAgentTask`/`aiAgentSubProcess`
 * variants auto-mint their AgentInstance and never create an activatable job, so any
 * job a worker actually activates that carries a lease token IS an external agent
 * job. Absence of either field means "not an external agent job" → the producer
 * stays fully inert (no behaviour change for ordinary service jobs).
 */
export function isExternalAgentJob(job) {
  if (!isPlainObject(job)) return false;
  return isNonBlank(job.leaseToken) && isNonBlank(job.elementInstanceKey);
}

/** Best-effort provider inference from a model identifier (openai/anthropic/…). */
export function inferProvider(model) {
  const m = String(model || '').toLowerCase();
  if (!m) return 'unknown';
  if (/(gpt|o\d|davinci|openai)/.test(m)) return 'openai';
  if (/(claude|opus|sonnet|haiku|anthropic)/.test(m)) return 'anthropic';
  if (/(gemini|palm|bison|google)/.test(m)) return 'google';
  if (/(llama|meta)/.test(m)) return 'meta';
  if (/(mistral|mixtral)/.test(m)) return 'mistral';
  if (/(deepseek)/.test(m)) return 'deepseek';
  if (/(qwen)/.test(m)) return 'qwen';
  if (/(kimi|moonshot)/.test(m)) return 'moonshot';
  if (/(grok|xai)/.test(m)) return 'xai';
  return 'unknown';
}

/**
 * Seed the concrete agent `definition` (model, provider, systemPrompt) from the
 * actual worker/model that claimed the job. The static `agentDefinition` marker is
 * only the eligibility flag; the concrete definition is runtime — the model comes
 * from the worker profile, the systemPrompt from the resolved base prompt.
 */
export function deriveAgentDefinition({ profile, envelope } = {}) {
  const model = isNonBlank(profile?.model) ? String(profile.model) : 'unknown';
  const provider = isNonBlank(profile?.provider)
    ? String(profile.provider)
    : inferProvider(model);
  const systemPrompt = isNonBlank(envelope?.task?.prompt) ? String(envelope.task.prompt) : '';
  return { model, provider, systemPrompt };
}

// #243: marker discriminating the provenance blob inside a CONFIGURATION turn's
// `content[]` from an ordinary message/tool OBJECT block. Versioned so a consumer can
// evolve the shape without ambiguity.
export const PROVENANCE_KIND = 'nanobpm.provenance/v1';

/**
 * #243: build the parity-safe provenance content block for the opening CONFIGURATION
 * turn.
 *
 * Camunda's AgentInstance schema pins the CONFIGURATION `definition` to
 * model/provider/systemPrompt (no metadata/attributes field), and nanobpmn promises
 * parity — so producer-invented top-level fields are off-limits. BUT a history item's
 * `content[]` is a discriminated union that already includes an `OBJECT` variant
 * (`{ contentType: 'OBJECT', object: <arbitrary JSON> }`) — the SAME shape the producer
 * already emits for a structured tool result (`contentForResult`). Ride it to attribute
 * a run to the agent harness (`agentName`), the nano runtime (`runtimeVersion` — the
 * plugin `package.json` version, which is one and the same as the nano supervisor
 * version), and, best-effort, the underlying agent CLI (`agentCliVersion`), WITHOUT
 * diverging from the Camunda API.
 *
 * Returns `null` when no substantive identity field is present, so a bare `host`/`pid`
 * (diagnostics only) never emits a noisy content block.
 *
 * @param {object} [p]
 * @param {object} [p.profile]         Worker profile (`name` → `agentName`).
 * @param {string} [p.runtimeVersion]  Nano plugin/supervisor version (`pluginVersion`).
 * @param {string} [p.agentCliVersion] Best-effort underlying-CLI version (may be blank).
 * @param {string} [p.host]            Host name (diagnostic).
 * @param {number} [p.pid]             Worker pid (diagnostic).
 * @returns {{ contentType: 'OBJECT', object: object } | null}
 */
export function buildProvenanceContent({ profile, runtimeVersion, agentCliVersion, host, pid } = {}) {
  const object = { kind: PROVENANCE_KIND };
  if (isNonBlank(profile?.name)) object.agentName = String(profile.name);
  if (isNonBlank(runtimeVersion)) object.runtimeVersion = String(runtimeVersion);
  if (isNonBlank(agentCliVersion)) object.agentCliVersion = String(agentCliVersion);
  if (isNonBlank(host)) object.host = String(host);
  if (Number.isInteger(pid) && pid > 0) object.pid = pid;
  // Only agent/runtime identity justifies a block; host/pid alone are diagnostics.
  if (!(object.agentName || object.runtimeVersion || object.agentCliVersion)) return null;
  return { contentType: 'OBJECT', object };
}

// Marker for the plan blob an ACP `plan` update is recorded as (see `buildPlanContent`).
// agent-resume.mjs mirrors it (it must stay free of this module's dependencies); keep
// the two in lockstep.
export const PLAN_KIND = 'nanobpm.plan/v1';

// The harness's full plan (`_meta.plan`, e.g. rusty-harness's ids/notes/dependencies)
// is kept only while its JSON fits this cap; past it, the ACP entries alone are kept.
export const PLAN_OBJECT_CAP_CHARS = 32_000;

// Upper bound on the number of distinct plan content-hashes the per-activation plan
// dedup remembers (recorded + in-flight). A single activation should never emit this
// many DISTINCT plans, so the FIFO eviction is a pure safety valve against unbounded
// growth from a pathological plan stream; evicting the oldest hash only risks a very
// old plan being re-enqueued, which the engine still dedups by its stable
// content-addressed historyItemId.
export const PLAN_DEDUP_CAP = 256;

const PLAN_STATUS_MARK = { completed: '[x]', in_progress: '[>]', pending: '[ ]' };

/** Is `NANO_AGENT_PLAN=off` set (don't record ACP plans or seed them on resume)? */
export function isPlanDisabled(env = process.env) {
  return String(env?.NANO_AGENT_PLAN || '').trim().toLowerCase() === 'off';
}

/**
 * Build the content for an AgentHistory turn recording one ACP `plan` update, or `null`
 * when the update carries no plan (no entries and no `_meta.plan`).
 *
 * ACP `plan` updates have no AgentHistory counterpart, and nanobpmn promises Camunda
 * parity, so the plan rides an ordinary ASSISTANT turn:
 *   - a TEXT checklist, which is what the cockpit shows (it renders TEXT blocks only);
 *   - an OBJECT `{ kind: PLAN_KIND, entries, plan? }` holding the ACP entries and, when
 *     the agent sends one, its full `_meta.plan`. Resume reads this back (agent-resume.mjs).
 */
export function buildPlanContent(update) {
  if (!isPlainObject(update) || update.sessionUpdate !== 'plan') return null;
  const entries = (Array.isArray(update.entries) ? update.entries : [])
    .filter((e) => isPlainObject(e) && isNonBlank(e.content))
    .map((e) => ({
      content: String(e.content),
      status: PLAN_STATUS_MARK[e.status] ? e.status : 'pending',
      ...(isNonBlank(e.priority) ? { priority: String(e.priority) } : {}),
    }));
  let plan = isPlainObject(update._meta?.plan) ? update._meta.plan : undefined;
  if (plan !== undefined) {
    let size = Infinity;
    try { size = JSON.stringify(plan).length; } catch { /* unserializable → dropped */ }
    if (size > PLAN_OBJECT_CAP_CHARS) plan = undefined;
  }
  if (entries.length === 0 && plan === undefined) return null;
  // Bound the WHOLE retained/replayed plan content to PLAN_OBJECT_CAP_CHARS, not just
  // `_meta.plan`: the ACP `entries` (their agent-controlled `content` strings) are
  // otherwise unbounded, so an oversized plan could pin arbitrarily large data in the
  // pre-mint slot AND enqueue a RESERVED replay turn past the byte budget the reserved
  // append deliberately bypasses (review round 8). Shed the optional full `_meta.plan`
  // first (the least essential), then drop trailing entries, then truncate the last
  // remaining entry's content — so the bound holds even for a single huge entry.
  let entryList = entries;
  const objectSize = (list = entryList) => {
    try {
      return JSON.stringify({
        kind: PLAN_KIND,
        entries: list,
        ...(plan !== undefined ? { plan } : {}),
      }).length;
    } catch { return Infinity; }
  };
  if (plan !== undefined && objectSize() > PLAN_OBJECT_CAP_CHARS) plan = undefined;
  // Keep the largest LEADING prefix of entries that fits, found by binary search rather
  // than dropping one trailing entry and re-serializing the whole array each iteration —
  // ACP frames are accepted up to 8 MiB, so a plan with many small entries would make the
  // naive shed O(n²) on the worker's synchronous event loop, blocking ACP/lease/heartbeat
  // work. `objectSize` is monotonic in the prefix length, so binary search is exact.
  if (entryList.length > 1 && objectSize() > PLAN_OBJECT_CAP_CHARS) {
    let lo = 1, hi = entryList.length; // keep at least the first entry
    while (lo < hi) {
      const mid = (lo + hi + 1) >> 1;
      if (objectSize(entryList.slice(0, mid)) <= PLAN_OBJECT_CAP_CHARS) lo = mid;
      else hi = mid - 1;
    }
    entryList = entryList.slice(0, lo);
  }
  if (entryList.length === 1 && objectSize() > PLAN_OBJECT_CAP_CHARS) {
    // A single oversized entry. Its agent-controlled `priority` is copied verbatim and is
    // otherwise unbounded, so truncating only `content` would NOT bound the object when the
    // priority string itself is huge — drop the optional priority first, then truncate the
    // content. Removing N chars from the content shrinks the serialized object by AT LEAST N
    // (each char is >=1 serialized char), so after dropping priority this single slice
    // guarantees the fit (the residual skeleton — kind/status/empty content — is tiny).
    const only = { ...entryList[0] };
    delete only.priority;
    entryList = [only];
    if (objectSize() > PLAN_OBJECT_CAP_CHARS) {
      const over = objectSize() - PLAN_OBJECT_CAP_CHARS;
      const c = only.content;
      entryList = [{ ...only, content: c.slice(0, Math.max(0, c.length - over)) }];
    }
  }
  const done = entryList.filter((e) => e.status === 'completed').length;
  const goal = plan && isNonBlank(plan.goal) ? `Goal: ${oneLine(plan.goal)}\n` : '';
  const lines = entryList.map((e) => `${PLAN_STATUS_MARK[e.status]} ${oneLine(e.content)}`);
  const text = `${goal}Plan (${done}/${entryList.length} done):\n${lines.join('\n')}`;
  const object = { kind: PLAN_KIND, entries: entryList, ...(plan !== undefined ? { plan } : {}) };
  return [{ contentType: 'TEXT', text }, { contentType: 'OBJECT', object }];
}

// Map the ACP classifier's message role to the AgentHistory role enum. ACP has no
// distinct REASONING role, so a `reasoning` chunk folds into ASSISTANT.
function historyRole(acpRole) {
  return acpRole === 'user' ? 'USER' : 'ASSISTANT';
}

// A short, stable hash for deriving a content-addressed historyItemId when the ACP
// agent omits a messageId (so identical retried content dedups; new content appends).
function shortHash(text) {
  let h = 5381;
  const s = String(text);
  for (let i = 0; i < s.length; i++) h = ((h << 5) + h + s.charCodeAt(i)) | 0;
  return (h >>> 0).toString(36);
}

// #247: the per-ACTIVATION namespace folded into every content-derived historyItemId
// so a resumed harness (which restarts its ACP message / tool-call numbering) does not
// collide with — and get silently deduplicated against — the prior activation's turns.
// The activation identity is the lease token (a fresh token per `activate jobs`), else
// the jobKey, else the elementInstanceKey. It is HASHED — the lease token is a
// secret-ish fence token that must never be embedded raw in a persisted id — and stays
// STABLE for the life of one activation, so an at-least-once redelivery still dedups
// within the activation while a genuine resume (new lease) gets a distinct namespace.
// Returns '' when no identity is available, leaving the id un-namespaced (unchanged).
export function activationNamespace(job = {}) {
  const leaseToken = job?.leaseToken != null ? String(job.leaseToken) : '';
  const jobKey = job?.jobKey != null ? String(job.jobKey) : '';
  const elementInstanceKey = job?.elementInstanceKey != null ? String(job.elementInstanceKey) : '';
  const token = leaseToken || jobKey || elementInstanceKey || '';
  return token ? shortHash(token) : '';
}

// Extract per-call metrics from an ACP update when the agent carries them.
//
// Issue #289 — WHY instance token metrics are near-always 0: the ACP `session/update`
// stream this producer ingests does NOT carry per-turn input/output token counts. ACP's
// only usage signal is `usage_update`, which reports context-window OCCUPANCY
// (`{ used, size, cost }`), not `inputTokens`/`outputTokens` — a documented ACP fidelity
// gap (see `@nanobpm/agentic` ACP_FIDELITY_GAPS, "usage / token accounting"). The
// classifier deliberately DROPS it rather than mis-attribute occupancy as token counts,
// so an ACP-mode run records `modelCalls`/`toolCalls` (derived from the turns) but
// `metrics.inputTokens/outputTokens = 0`. That is a PROTOCOL limitation of ACP, not a
// producer bug: a native (non-ACP) transcript carries the real accounting. This reader
// therefore only records real token counts when an update ACTUALLY carries them (some
// agents attach a `usage`/`_meta.usage` block to a message) and never fabricates them
// from context-window data. Returns undefined when nothing usable is present.
function extractMetrics(update) {
  const src =
    (isPlainObject(update?.usage) && update.usage) ||
    (isPlainObject(update?.tokenUsage) && update.tokenUsage) ||
    (isPlainObject(update?._meta?.usage) && update._meta.usage) ||
    (isPlainObject(update?.metrics) && update.metrics) ||
    null;
  if (!src) return undefined;
  const num = (v) => (Number.isFinite(Number(v)) ? Number(v) : undefined);
  const out = {};
  const inputTokens = num(src.inputTokens ?? src.input_tokens ?? src.promptTokens ?? src.prompt_tokens);
  const outputTokens = num(src.outputTokens ?? src.output_tokens ?? src.completionTokens ?? src.completion_tokens);
  const reasoningTokenCount = num(src.reasoningTokenCount ?? src.reasoning_tokens ?? src.reasoningTokens);
  const cacheCreationTokenCount = num(src.cacheCreationTokenCount ?? src.cache_creation_input_tokens ?? src.cacheCreationInputTokens);
  const cacheReadTokenCount = num(src.cacheReadTokenCount ?? src.cache_read_input_tokens ?? src.cacheReadInputTokens);
  const durationMs = num(src.durationMs ?? src.duration_ms ?? src.latencyMs ?? src.latency_ms);
  if (inputTokens !== undefined) out.inputTokens = inputTokens;
  if (outputTokens !== undefined) out.outputTokens = outputTokens;
  if (reasoningTokenCount !== undefined) out.reasoningTokenCount = reasoningTokenCount;
  if (cacheCreationTokenCount !== undefined) out.cacheCreationTokenCount = cacheCreationTokenCount;
  if (cacheReadTokenCount !== undefined) out.cacheReadTokenCount = cacheReadTokenCount;
  if (durationMs !== undefined) out.durationMs = durationMs;
  return Object.keys(out).length ? out : undefined;
}

// A tool-result's `result` becomes an OBJECT content block when it is structured
// JSON, or a TEXT block when it is a plain string. Null/undefined → empty content.
function contentForResult(result) {
  if (result == null) return [];
  if (typeof result === 'string') return [{ contentType: 'TEXT', text: result }];
  return [{ contentType: 'OBJECT', object: result }];
}

/**
 * Create an AgentInstance producer bound to one activated external agent job.
 *
 * Returns a small facade the harness drives:
 *   - `activate()` — mint the AgentInstance (lease-gated on the job) with the
 *     opening CONFIGURATION turn. Idempotent: correlates on the elementInstanceKey,
 *     so a reactivation (ask-a-question loop) folds into the SAME instance and never
 *     creates a second one.
 *   - `ingest(rawUpdate)` — feed one raw ACP `session/update` (non-blocking; the SDK
 *     append is enqueued so the ACP hot path never blocks).
 *   - `complete(ok)` — drain pending appends, then (on a successful job end) update
 *     the instance status to IDLE (the engine owns COMPLETED when the process
 *     instance ends; issue #274). `job.complete` is unchanged and orthogonal.
 *
 * @param {object} opts
 * @param {object} opts.camunda   Host SDK client (createAgentInstance/updateAgentInstance).
 * @param {object} opts.job       The activated job (jobKey/leaseToken/elementInstanceKey/elementId).
 * @param {object} [opts.profile] The worker profile (model/provider seed the definition).
 * @param {object} [opts.envelope] The normalized task envelope (task.prompt → systemPrompt).
 * @param {object} [opts.logger]  Output-mode-aware logger (warn/info/debug).
 * @param {() => number} [opts.now] Injected clock (ms epoch); defaults to Date.now.
 * @param {string|null} [opts.runtimeVersion] The plugin version recorded on the instance.
 * @param {string|null} [opts.agentCliVersion] The agent CLI version recorded on the instance.
 * @param {object} [opts.sessionAcp] The ACP classifier surface (defaults to the package bridge).
 * @param {string} [opts.host] Host recorded in the provenance block (defaults to os.hostname()).
 * @param {number} [opts.pid] Pid recorded in the provenance block (defaults to process.pid).
 * @param {number} [opts.createRetryBaseMs] Create-retry backoff base.
 * @param {number} [opts.createRetryMaxMs] Create-retry backoff cap.
 * @param {number} [opts.preMintBufferMax] Max turns buffered before the instance is minted.
 * @param {number} [opts.preMintBufferMaxBytes] Max bytes buffered before the instance is minted.
 * @param {number} [opts.terminalRetryMax] Max retries of the terminal update.
 * @param {number} [opts.finalizeTimeoutMs] Bound on each create/append/finalize call.
 * @param {number} [opts.maxInFlightCreates] Max concurrent create attempts.
 * @param {number} [opts.maxPendingAppends] Max queued appends.
 * @param {number} [opts.maxPendingAppendBytes] Max queued append bytes.
 * @param {number} [opts.maxPendingMessageBytes] Max bytes of one pending message.
 * @param {boolean} [opts.recordPlans] Record ACP `plan` updates as history turns.
 * @param {(fn: () => void, ms: number) => any} [opts.setTimer] Injected deadline-timer factory.
 */
export function createAgentInstanceProducer(opts = {}) {
  const {
    camunda,
    job,
    profile = {},
    envelope = {},
    logger = console,
    now = () => Date.now(),
    sessionAcp = defaultSessionAcp,
    // #243: durable-transcript provenance for the opening CONFIGURATION turn. The nano
    // runtime version (== the supervisor version) and the agent harness name/CLI version
    // ride a parity-safe OBJECT content block (see `buildProvenanceContent`). All are
    // best-effort/optional — a blank value simply omits its field, and if none are
    // present no provenance block is emitted. `host`/`pid` default to this process.
    runtimeVersion = '',
    agentCliVersion = '',
    host = hostname(),
    pid = process.pid,
    createRetryBaseMs = DEFAULT_CREATE_RETRY_BASE_MS,
    createRetryMaxMs = DEFAULT_CREATE_RETRY_MAX_MS,
    preMintBufferMax = DEFAULT_PRE_MINT_BUFFER_MAX,
    preMintBufferMaxBytes = DEFAULT_PRE_MINT_BUFFER_MAX_BYTES,
    terminalRetryMax = DEFAULT_TERMINAL_RETRY_MAX,
    finalizeTimeoutMs = DEFAULT_FINALIZE_TIMEOUT_MS,
    maxInFlightCreates = DEFAULT_MAX_INFLIGHT_CREATES,
    maxPendingAppends = DEFAULT_MAX_PENDING_APPENDS,
    maxPendingAppendBytes = DEFAULT_MAX_PENDING_APPEND_BYTES,
    maxPendingMessageBytes = DEFAULT_MAX_PENDING_MESSAGE_BYTES,
    // Record ACP `plan` updates as history turns (see `buildPlanContent`); the
    // `NANO_AGENT_PLAN=off` kill switch turns this off.
    recordPlans = !isPlanDisabled(),
    // Injected deadline-timer factory (defaults to setTimeout) — the seam that lets a
    // test drive the create-retirement / bounded-call timers deterministically instead
    // of sleeping on wall-clock time (issue #230). Only the timer is injected; the
    // clock is `now`.
    setTimer = setTimeout,
  } = opts;

  const classify = typeof sessionAcp?.classifyUpdate === 'function' ? sessionAcp.classifyUpdate : null;

  const jobKey = job?.jobKey != null ? String(job.jobKey) : '';
  // The activation lease is carried on the job as `leaseToken` (Camunda v10
  // ActivatedJobResult). It is submitted BACK to createAgentInstance/updateAgentInstance
  // as the request-body field `jobLeaseToken` (Camunda 8.10 agent-instances.yaml; the older `jobLease` name is rejected with 400) — the same opaque token,
  // named differently on the two sides of the contract. One internal name here; the
  // translation to `jobLeaseToken` happens only at each SDK call below.
  const leaseToken = job?.leaseToken != null ? String(job.leaseToken) : '';
  const elementInstanceKey = job?.elementInstanceKey != null ? String(job.elementInstanceKey) : '';
  const elementId = job?.elementId != null ? String(job.elementId) : null;
  const processInstanceKey = job?.processInstanceKey != null ? String(job.processInstanceKey) : '';
  // #247: namespace every content-derived historyItemId per ACTIVATION. When a parked
  // process resumes, a fresh (cold-started) harness re-activates the SAME AgentInstance
  // and generally RESTARTS its ACP message / tool-call numbering (m-1, call-1, …). The
  // engine dedups appends by historyItemId, so without a per-activation namespace those
  // continuation turns collide with the PRIOR activation's ids and are silently dropped
  // as stale history — the transcript never advances, and the next reactivation replays
  // the same side effects (the failure mode #239 exists to prevent). The namespace is
  // derived from the job's ACTIVATION identity (see `activationNamespace`): stable for
  // the life of this producer, so an at-least-once redelivery of the SAME activation
  // still dedups correctly, while a genuine resume (new lease → new namespace) appends
  // instead of colliding. The CONFIGURATION turn is left keyed on the elementInstanceKey
  // ALONE (stable across activations) so its single header dedups per instance rather
  // than duplicating on every resume.
  const activationNs = activationNamespace(job);
  const nsHistoryId = (id) => (activationNs ? `${activationNs}:${id}` : id);
  // #229 cross-channel correlation, compact form. Stamps job/eik/pik so the
  // AgentInstance channel can be joined to the job / relay / git channels. This is the
  // terse rendering used by the observability lines; `correlation()` below is the
  // richer key=value rendering used by the #230 retry diagnostics.
  const corr = () =>
    `job ${jobKey || '?'} eik ${elementInstanceKey || '?'} pik ${processInstanceKey || '?'}`;
  // The lease token is a secret-ish fence token — never log it whole. Only surface a
  // tail when the token is long enough that the tail still hides most of it; otherwise
  // emit a safe digest (presence + length). Enough either way to tell "present" from
  // "absent" and to correlate the activation without exposing the token (#229).
  const leaseNote = () =>
    !leaseToken
      ? 'lease absent'
      : leaseToken.length > 8
        ? `lease …${leaseToken.slice(-4)}`
        : `lease present (len ${leaseToken.length})`;

  // The producer is a no-op unless every precondition holds: a usable SDK client,
  // an external agent job, and the ACP classifier. Any missing piece leaves the
  // harness path byte-for-byte unchanged.
  const usable =
    !!camunda &&
    typeof camunda[SDK_CREATE] === 'function' &&
    typeof camunda[SDK_UPDATE] === 'function' &&
    !!classify &&
    isExternalAgentJob(job);

  // Permanent kill-switch: the producer is inert (no behaviour change for the
  // harness path) unless every precondition holds. This is distinct from a
  // transient create failure — the latter is RETRIED, never permanently disabled
  // (issue #230).
  let disabled = !usable;
  // Set when a create attempt was made and PERMANENTLY rejected (a 4xx that will never
  // mint on a blind retry — see isPermanentCreateStatus). Distinct from a construction-
  // time unmet precondition (`!usable`): the preconditions were valid, the ENGINE
  // rejected the create. Holds the HTTP status so the caller can report "activation
  // attempted but permanently rejected (HTTP N)" rather than "unknown precondition"
  // (issue #289 review).
  let permanentCreateStatus = null;
  let agentInstanceKey = null;
  let freshlyMinted = false;
  let adopted = false;
  // Create-retry bookkeeping. `creating` dedups a concurrent in-flight attempt;
  // `createAttempts` / `lastCreateAttemptAt` pace the exponential backoff so a
  // failing create is re-attempted (idempotently, on the ACP hot path) without
  // hammering the engine. Every attempt carries a monotonic identity (`createGen`);
  // `creatingGen` is the identity of the attempt currently owning the `creating`
  // slot. A bounded await that times out RETIRES its attempt by bumping `createGen`
  // past `creatingGen`, so the hung request's eventual result is dropped by the guard
  // in `doCreate` (it cannot latch a key / replay the buffer late) and the slot is
  // freed for a fresh retry. `finalized` latches once complete() has run its terminal
  // path, hard-stopping any late create from minting an orphaned instance (issue #230).
  let creating = null;
  let creatingGen = 0;
  // True while the attempt owning the `creating` slot is complete()'s one last-chance
  // FINAL attempt. Tracked so retireCreate can emit the correct diagnostic: after the
  // final attempt complete() latches `finalized`, so NO hot-path retry can follow and
  // the timeout message must not promise one (issue #230).
  let creatingFinal = false;
  let createGen = 0;
  // Count of createAgentInstance POSTs currently in flight (started but not yet
  // settled), including RETIRED attempts whose hung request is still outstanding. Caps
  // concurrent uncancellable creates (see `maxInFlightCreates`) so retirement-driven
  // retries can't accumulate against a hung engine (issue #230).
  let createInFlight = 0;
  // Elevate the FIRST create-retirement (bounded-out hung request) to `warn` so a
  // timed-out AgentInstance create is visible even when a later retry succeeds;
  // subsequent retirements stay `debug` to avoid a warn storm during an outage.
  let createTimeoutLogged = false;
  let finalized = false;
  // Latches true while complete() is running its terminal last-chance path. A create
  // retired during that path (via awaitCreateBounded) is NOT followed by a hot-path
  // retry even when it is non-final — complete() latches `finalized` immediately after —
  // so retireCreate must not promise one (issue #230).
  let finalizing = false;
  let createAttempts = 0;
  let lastCreateAttemptAt = 0;
  let loopIteration = 0;
  let queue = Promise.resolve();
  // Coalesce streamed message chunks (same messageId + role) into one turn, flushed
  // on a role/message boundary, a tool event, or completion — the engine dedups on
  // historyItemId (it does NOT merge), so a turn must be appended exactly once, whole.
  let pendingMessage = null;
  // callId → toolName, so a TOOL_RESULT turn can reference the originating call name.
  const toolNames = new Map();
  // Count of AgentHistory turns the ENGINE actually created (via `res.createdHistory`,
  // not the attempt), for the completion diagnostic — separates "create failed" from
  // "created but nothing ingested over a long run", and a deduplicated no-op from a
  // real append (issue #230 / #229 / #232).
  let appendedTurns = 0;
  // Issue #275: latches true once the harness emits a plan update, so the empty-job
  // detector can tell a genuinely-engaged ACP run (a plan, even with 0 persisted
  // turns) from a protocol-mismatched husk.
  let sawPlan = false;
  // Elevate the FIRST per-turn append failure to `warn` (repeats stay `debug`) so a
  // 400/404 append storm is visible without flooding the log (issue #230 / #229).
  let appendFailureLogged = false;
  // Backpressure bookkeeping for the post-mint append backlog (issue #230):
  // `pendingAppends` counts appends enqueued but not yet settled; `appendsDropped`
  // counts turns dropped once the backlog hits `maxPendingAppends`; the drop is
  // elevated to `warn` exactly once so a bounded-out backlog is visible without a storm.
  let pendingAppends = 0;
  let appendsDropped = 0;
  // Streaming coalescing-buffer bookkeeping (issue #230): `messageChunksDropped` counts
  // token chunks dropped once an in-flight assistant message's coalescing buffer hits
  // `maxPendingMessageBytes`; the drop is elevated to `warn` exactly once so a truncated
  // streaming response is visible without a per-chunk storm.
  let messageChunksDropped = 0;
  let messageBufferLogged = false;
  // Approximate serialized size of the currently-pending appends, for the companion
  // byte cap (issue #230): a small number of huge turns can breach the memory bound the
  // count cap alone can't — so track bytes alongside count and drop on either.
  let pendingAppendBytes = 0;
  let appendBacklogLogged = false;
  // #229 first-failure elevation for ingest faults (classifier OR handler): the FIRST
  // per-instance ingest failure logs at `warn`, repeats stay at `debug`.
  let ingestFailureLogged = false;
  // #229 turn accounting: when the instance was minted, so `complete()` can log
  // "N turns over Xm" and separate the 0-turns husk from a healthy run.
  let activatedAt = 0;
  // Pre-mint replay buffer (issue #230): ACP updates that arrive after an activation
  // attempt but before the instance has minted are held here (bounded) and replayed
  // in arrival order once `agentInstanceKey` becomes available, so a create that
  // succeeds on a retry does not lose the turns emitted while it was still failing.
  const preMintBuffer = [];
  let preMintOverflowLogged = false;
  // Approximate byte weight of the buffered updates + a count of updates dropped on
  // overflow, so a truncated pre-mint replay is reported (not silent) at replay time.
  let preMintBufferBytes = 0;
  let preMintDropped = 0;

  const iso = () => new Date(now()).toISOString();

  // Serialize an SDK call onto the queue so appends preserve order and `complete`
  // can drain them. A rejection is swallowed (best-effort) but never breaks the chain.
  const enqueue = (fn) => {
    queue = queue.then(fn).catch((err) => {
      logger?.debug?.(`AgentInstance producer: SDK call failed — ${err?.message || err}`);
    });
    return queue;
  };

  // Append one AgentHistory turn via updateAgentInstance (one turn per call keeps the
  // dedup boundary crisp). Only ever runs once the instance is minted. `onSettled`, when
  // given, is invoked once the append has actually settled with a boolean indicating
  // whether the SDK call SUCCEEDED (did not reject/time out) — so a caller that dedups on
  // a persisted turn (e.g. `onPlan`) advances its marker only after the turn was really
  // recorded, never merely enqueued. A turn dropped for backlog / no-key never enqueues,
  // so `onSettled` is not called and the synchronous return value is falsy.
  const appendTurn = (turn, status, onSettled, opts) => {
    if (disabled || !agentInstanceKey) return;
    // Backpressure (issue #230): during an AgentInstance outage each serialized append
    // can take up to finalizeTimeoutMs to settle, so an unbounded enqueue would let the
    // backlog (and its retained turn payloads) grow without limit and drain for hours
    // past complete(). Once the backlog hits EITHER the count cap OR the byte cap, DROP
    // the newest turn — counting it and warning once — rather than retain it, mirroring
    // the pre-mint buffer's explicit drop policy so the truncation is visible, not a
    // silent runaway queue. The byte cap applies even to the first pending append: a
    // single arbitrarily large turn (e.g. a huge tool result) would otherwise be
    // retained in full during a prolonged outage, defeating the memory bound.
    const size = sizeOfUpdate(turn);
    // A `reserved` append is the latest pre-mint plan being replayed LAST (after the
    // buffered message/tool turns). Without headroom, a backlog those replayed turns
    // just filled would make the plan — the single most valuable turn, restating the
    // WHOLE plan — the first casualty of the drop-newest policy. Grant it ONE slot of
    // headroom beyond BOTH caps, mirroring the pre-mint buffer already keeping the plan
    // in its own slot outside the caps. It stays bounded: at most one extra in-flight
    // turn, itself byte-capped at PLAN_OBJECT_CAP_CHARS by buildPlanContent — which now
    // bounds the WHOLE plan content (entries included), not just `_meta.plan` (issue #230).
    const reserved = opts?.reserved === true;
    const countCap = maxPendingAppends > 0 ? maxPendingAppends + (reserved ? 1 : 0) : 0;
    if (
      (countCap > 0 && pendingAppends >= countCap) ||
      (!reserved && maxPendingAppendBytes > 0 && pendingAppendBytes + size > maxPendingAppendBytes)
    ) {
      appendsDropped += 1;
      if (!appendBacklogLogged) {
        appendBacklogLogged = true;
        logger?.warn?.(
          `AgentInstance producer: append backlog full (${pendingAppends} pending, ` +
            `~${pendingAppendBytes} bytes; caps ${maxPendingAppends} turns / ` +
            `${maxPendingAppendBytes} bytes); dropping further turns until it drains ` +
            `${correlation()}.`,
        );
      }
      return;
    }
    pendingAppends += 1;
    pendingAppendBytes += size;
    // Whether the queued SDK call actually recorded the turn (did not reject/time out).
    // Set inside the enqueued fn before it resolves, read by the `finally` below.
    let succeeded = false;
    const appended = enqueue(async () => {
      const req = {
        agentInstanceKey,
        elementInstanceKey,
        jobKey,
        jobLeaseToken: leaseToken,
        history: [turn],
      };
      if (status) req.status = status;
      try {
        // BOUND the append (finalizeTimeoutMs). Appends are serialized on `queue`, and
        // complete() awaits that queue before settling the job; an append that HANGS
        // (rather than rejects) would otherwise stall the drain and hold the lease
        // until it expires during an AgentInstance outage. A timeout is tagged
        // `__nanoTimeout` and swallowed by the catch below like any other append
        // failure — best-effort, never breaks the chain (issue #230).
        const res = await callWithin(camunda[SDK_UPDATE](req), finalizeTimeoutMs, setTimer);
        // #229/#232: the engine dedups appends by historyItemId, so a retry or a
        // reactivation can return 200 while creating ZERO new history entries. Count
        // what the engine actually CREATED (`res.createdHistory`) — not the attempt —
        // so the completion counter separates a real append from a deduplicated no-op
        // and keeps the 0-turns husk diagnosis honest. Fall back to +1 only when the
        // response omits the field (older engine), so a genuine append is never
        // under-counted.
        appendedTurns += Array.isArray(res?.createdHistory) ? res.createdHistory.length : 1;
        // The turn is persisted (the engine dedups by historyItemId, so an empty
        // `createdHistory` still means the turn is durably present) — a resolved call
        // is the success signal for `onSettled`.
        succeeded = true;
      } catch (err) {
        const d = describeSdkError(err);
        // ONE canonical append-failure diagnostic (issue #230 / #229): the shaped
        // key=value line (status/message/body) plus the correlation keys, so a 400/404
        // append storm is both root-causable and joinable to the job/relay channels.
        // The FIRST per-turn failure elevates to `warn` (with the "repeats stay debug"
        // hint); the rest stay `debug` so the log isn't flooded.
        const line =
          `AgentInstance producer: ${SDK_UPDATE} append failed — ` +
          `status=${d.status ?? 'n/a'} message=${d.message} body=${d.body ?? 'n/a'} ${correlation()}.`;
        if (!appendFailureLogged) {
          appendFailureLogged = true;
          logger?.warn?.(`${line} Further append failures for this instance stay at debug.`);
        } else {
          logger?.debug?.(line);
        }
      }
    });
    // Decrement the backlog when THIS append settles (enqueue's chain never rejects),
    // freeing a slot (and its bytes) for a later turn without affecting the serialized
    // `queue`. Then notify `onSettled` with whether the SDK call actually SUCCEEDED, so a
    // dedup marker is advanced only for a genuinely persisted turn — a swallowed
    // rejection/timeout reports `false`, keeping a later resend eligible.
    appended.finally(() => {
      pendingAppends -= 1;
      pendingAppendBytes -= size;
      if (onSettled) {
        try { onSettled(succeeded); } catch { /* dedup bookkeeping must never break the chain */ }
      }
    });
    // Signal that the turn was actually enqueued (not disabled/key-less or dropped for
    // backlog). Enqueuing is NOT success — a caller that dedups on a persisted turn must
    // wait for `onSettled(true)`; this only tells it the turn was accepted into the queue.
    return true;
  };

  const flushMessage = () => {
    if (!pendingMessage) return;
    const msg = pendingMessage;
    pendingMessage = null;
    let text = msg.texts.join('');
    if (msg.truncated) {
      // Surface the streaming-buffer truncation in the persisted turn so the dropped
      // content is visible rather than silently lost (issue #230 review).
      text += `${text ? '\n' : ''}[nano: assistant response truncated — exceeded the ` +
        `${maxPendingMessageBytes}-byte streaming buffer cap; later chunk(s) dropped]`;
    }
    const hasText = text.trim() !== '';
    const hasMetrics = msg.metrics !== undefined;
    if (!hasText && !hasMetrics) return;
    const idBasis = isNonBlank(msg.messageId) ? String(msg.messageId) : `h:${shortHash(text)}`;
    const turn = {
      historyItemId: nsHistoryId(`${msg.role.toLowerCase()}:${idBasis}`),
      loopIteration: msg.loopIteration,
      role: msg.role,
      content: hasText ? [{ contentType: 'TEXT', text }] : [],
      producedAt: msg.producedAt,
    };
    if (msg.role === 'ASSISTANT' && hasMetrics) turn.metrics = msg.metrics;
    appendTurn(turn, msg.role === 'ASSISTANT' ? 'THINKING' : undefined);
    // A completed ASSISTANT response ends one loop iteration.
    if (msg.role === 'ASSISTANT') loopIteration += 1;
  };

  const onToolCall = (c) => {
    flushMessage();
    if (isNonBlank(c.name)) toolNames.set(String(c.callId), String(c.name));
    const turn = {
      historyItemId: nsHistoryId(`toolcall:${c.callId}`),
      loopIteration,
      role: 'ASSISTANT',
      content: [],
      toolCalls: [
        {
          toolCallId: String(c.callId),
          toolName: isNonBlank(c.name) ? String(c.name) : '',
          elementId,
          arguments: isPlainObject(c.args) ? c.args : null,
        },
      ],
      producedAt: iso(),
    };
    appendTurn(turn, 'TOOL_CALLING');
  };

  // One turn per DISTINCT plan: agents often resend an unchanged plan, and may re-emit
  // an EARLIER plan (A → B → A) or resend a plan while another append is still settling,
  // so a single last/current scalar marker is not enough — it only remembers the most
  // recent hash and would let a re-emitted A enqueue a second append. Track the FULL set
  // of recorded and in-flight content hashes instead (review round 4). `recordedPlanIds`
  // holds every plan whose append actually SUCCEEDED; `inFlightPlanIds` holds every plan
  // currently being appended, so a resend that races an in-flight append does not enqueue
  // a duplicate. Advancing the recorded set only on a settled-successful append (not on
  // enqueue) keeps a rejected/timed-out plan append — whose failure the queue swallows —
  // eligible for a later resend instead of being lost (review round 3). Both sets are
  // FIFO-bounded by PLAN_DEDUP_CAP so a pathological plan stream cannot grow them without
  // limit; the engine still dedups an evicted-then-re-enqueued plan by its stable
  // content-addressed historyItemId. The id is content-addressed like other turns.
  const recordedPlanIds = new Set();
  const inFlightPlanIds = new Set();
  const rememberPlanId = (set, id) => {
    set.add(id);
    // Set preserves insertion order, so the first value is the oldest — evict it.
    while (set.size > PLAN_DEDUP_CAP) set.delete(set.values().next().value);
  };
  const onPlan = (rawUpdate, opts) => {
    const content = buildPlanContent(rawUpdate);
    if (!content) return;
    // Issue #275: note that the harness emitted a plan (real ACP engagement), so a
    // 0-turn run that still planned is not mistaken for an empty husk.
    sawPlan = true;
    const id = shortHash(JSON.stringify(content[1].object));
    // Already recorded, or an identical plan is still settling — skip either way so we
    // neither double-record nor enqueue a duplicate in-flight append.
    if (recordedPlanIds.has(id) || inFlightPlanIds.has(id)) return;
    flushMessage();
    rememberPlanId(inFlightPlanIds, id);
    const enqueued = appendTurn(
      {
        // #247: plan turns are EXEMPT from the per-activation namespace. Unlike a
        // continuation message / tool-call turn (whose ACP numbering restarts on resume,
        // so it MUST be namespaced to avoid colliding with the prior activation's ids), a
        // plan turn is content-addressed by the plan-object hash and represents idempotent
        // LATEST state, not sequential work. Namespacing it would give the SAME latest plan
        // a different historyItemId on each reactivation; since the in-memory dedup sets
        // (recordedPlanIds/inFlightPlanIds) start EMPTY on a fresh activation, nothing would
        // suppress the resend and the engine — seeing a new id — would append a DUPLICATE
        // plan turn, breaking the documented one-turn-per-distinct-plan behavior. Keying on
        // the stable `plan:${id}` (like the CONFIGURATION turn, also left un-namespaced) lets
        // the engine's history-item dedup collapse an identical re-emitted plan across
        // activations, while a genuinely new plan (new content → new id) still appends.
        historyItemId: `plan:${id}`,
        loopIteration,
        role: 'ASSISTANT',
        content,
        producedAt: iso(),
      },
      undefined,
      (ok) => {
        // Advance the dedup set only when the append genuinely persisted the turn; a
        // failed append leaves the recorded set untouched so a later resend of the SAME
        // plan is recorded rather than silently discarded.
        if (ok) rememberPlanId(recordedPlanIds, id);
        // Clear this plan's in-flight guard now that its append settled so a subsequent
        // resend is no longer blocked.
        inFlightPlanIds.delete(id);
      },
      opts,
    );
    // The turn never entered the queue (disabled / no instance key / backlog drop): clear
    // the in-flight guard now — `onSettled` will not fire — so a later resend can retry.
    if (!enqueued) inFlightPlanIds.delete(id);
  };
  const isPlanUpdate = (rawUpdate) => recordPlans && isPlainObject(rawUpdate) && rawUpdate.sessionUpdate === 'plan';

  const onToolResult = (c, rawUpdate) => {
    flushMessage();
    const turn = {
      historyItemId: nsHistoryId(`toolresult:${c.callId}`),
      loopIteration,
      role: 'TOOL_RESULT',
      content: contentForResult(c.result),
      toolCalls: [
        {
          toolCallId: String(c.callId),
          toolName: toolNames.get(String(c.callId)) || '',
          elementId,
          arguments: null,
        },
      ],
      producedAt: iso(),
    };
    if (turn.toolCalls[0].toolName === 'bash') {
      const block = resourceBlock(rawUpdate?._meta?.resources);
      if (block) turn.content.push(block);
    }
    appendTurn(turn);
  };

  const correlation = () =>
    `[jobKey=${jobKey || 'n/a'} elementInstanceKey=${elementInstanceKey || 'n/a'} ` +
    `processInstanceKey=${processInstanceKey || 'n/a'}]`;

  // #229: first-failure elevation for ingest faults (classifier OR handler). The FIRST
  // ingest failure per instance logs at `warn`; repeats stay at `debug` so a
  // persistently-faulting instance doesn't flood the log.
  const noteIngestFailure = (err) => {
    if (!ingestFailureLogged) {
      ingestFailureLogged = true;
      logger?.warn?.(
        `AgentInstance producer: ingest failed (${corr()}) — ${oneLine(err?.message || err)}; further ingest failures for this instance stay at debug.`,
      );
    } else {
      logger?.debug?.(`AgentInstance producer: ingest failed (${corr()}) — ${oneLine(err?.message || err)}`);
    }
  };

  // Build the opening CONFIGURATION turn from the concrete runtime definition.
  const buildConfigTurn = () => {
    const def = deriveAgentDefinition({ profile, envelope });
    // #243: a parity-safe provenance OBJECT (agent name, nano runtime/supervisor
    // version, best-effort agent-CLI version) rides the CONFIGURATION turn's content[]
    // — the same OBJECT content variant the producer already emits for tool results —
    // so no field is invented on the Camunda-pinned CONFIGURATION definition. Omitted
    // entirely when no substantive identity is available.
    const provenance = buildProvenanceContent({ profile, runtimeVersion, agentCliVersion, host, pid });
    const configTurn = {
      historyItemId: `configuration:${elementInstanceKey}`,
      loopIteration: 1,
      role: 'CONFIGURATION',
      content: provenance ? [provenance] : [],
      producedAt: iso(),
      model: def.model,
      provider: def.provider,
    };
    if (isNonBlank(def.systemPrompt)) {
      configTurn.systemPrompt = [{ contentType: 'TEXT', text: def.systemPrompt }];
    }
    const limits = deriveLimits(envelope);
    if (limits) configTurn.limits = limits;
    return { def, configTurn };
  };

  // Exponential backoff (capped) for the Nth create attempt (1-based).
  const backoffForAttempt = (attempt) =>
    Math.min(createRetryMaxMs, createRetryBaseMs * Math.pow(2, Math.max(0, attempt - 1)));

  // Perform ONE createAgentInstance attempt, tagged with the caller-supplied identity
  // `gen`. On success the instance key is latched (unless the attempt was retired or
  // the producer finalized — see the guard below); on failure it is logged LOUDLY
  // (status + body + lease presence + correlation) and the producer is left retryable
  // — NOT disabled (issue #230). `final` marks complete()'s one last-chance attempt,
  // after which NO further retry happens, so the diagnostic must not promise one.
  const doCreate = async ({ gen = 0, final = false } = {}) => {
    // Capture THIS attempt's number locally. `createAttempts` is a shared mutable
    // counter and timed-out attempts overlap later retries, so reading the global at
    // log time could report a late result from attempt 1 as attempt 2 (with the wrong
    // retry context). All of this attempt's diagnostics use the local `attempt`.
    const attempt = (createAttempts += 1);
    // A failure on the FINAL attempt won't be retried (the producer is about to be
    // discarded), so don't tell operators to wait for a recovery that can't happen.
    const retryClause = final
      ? `no further create will be attempted (final attempt; ` +
        `job completion unaffected).`
      : `will retry (durable transcript resumes once the create succeeds; ` +
        `job completion unaffected).`;
    const { def, configTurn } = buildConfigTurn();
    try {
      const res = await camunda[SDK_CREATE]({
        elementInstanceKey,
        jobKey,
        jobLeaseToken: leaseToken,
        history: [configTurn],
      });
      // Treat a blank/whitespace key as "no key". Updates need a usable
      // agentInstanceKey, so an empty ('' or whitespace-only) value must take the
      // keyless retry path rather than latch state, log a mint, and replay the pre-mint
      // buffer against an invalid key (issue #230).
      const rawKey = res && (res.agentInstanceKey ?? res.key);
      const key = isNonBlank(rawKey) ? String(rawKey).trim() : null;
      if (!key) {
        // A RETIRED or post-finalization attempt that resolves late without a usable
        // key must NOT emit the ordinary "will retry" warning: maybeStartCreate() won't
        // retry once a key/finalization is latched, so promising a retry (and reading
        // the mutable global attempt counter) would be a misleading diagnostic after
        // complete() already settled the job. Mirror the throw path's late guard and
        // report it as dropped instead (issue #230).
        if (finalized || gen !== createGen) {
          logger?.debug?.(
            `AgentInstance producer: createAgentInstance resolved without a usable key ` +
              `late for a retired attempt (attempt ${attempt}) ${correlation()}; result ` +
              `dropped (no retry — key/finalization already latched).`,
          );
          return false;
        }
        // createAgentInstance resolved but carried no key — updates need the
        // agentInstanceKey, so we cannot append yet. Idempotent per
        // elementInstanceKey, so keep retrying rather than forfeiting the run. Log the
        // SAME request-context fields the throw path does (with explicit status/body
        // n/a, since the call resolved) so an unexpected success shape is diagnosable
        // against the request that produced it (issue #230).
        logger?.warn?.(
          `AgentInstance producer: createAgentInstance returned no agentInstanceKey ` +
            `(attempt ${attempt}) — status=n/a body=n/a ` +
            `jobLease=${leaseTokenLabel(leaseToken)} model=${oneLine(def.model)} provider=${oneLine(def.provider)} ` +
            `${correlation()}; ${retryClause}`,
        );
        return false;
      }
      // Identity + finalization guard: a RETIRED attempt (its bounded await timed out,
      // so `createGen` was bumped past our `gen`) or a producer that has already
      // finalized (complete() returned) must NOT latch state. A late success would
      // otherwise set agentInstanceKey and replay the pre-mint buffer into an orphaned,
      // non-terminal AgentInstance AFTER the job was settled without a COMPLETED update
      // (issue #230). The mint is idempotent per elementInstanceKey, so dropping the
      // late result is safe — a live retry (or none) owns the state instead.
      if (finalized || gen !== createGen) {
        logger?.debug?.(
          `AgentInstance producer: createAgentInstance succeeded late for a retired ` +
            `attempt (attempt ${attempt}) ${correlation()}; result dropped ` +
            `(idempotent per element instance).`,
        );
        return false;
      }
      agentInstanceKey = key;
      loopIteration = 1;
      activatedAt = now();
      // Issue #642: a fresh create proves no prior instance exists for this element
      // (a prior one would have answered 409), so there is no history to resume.
      freshlyMinted = true;
      logger?.info?.(
        `AgentInstance ${agentInstanceKey} minted for element instance ${elementInstanceKey} ` +
          `(job ${jobKey}, attempt ${attempt}) ${correlation()} ` +
          `(${leaseNote()}; model ${oneLine(def.model)}/${oneLine(def.provider)}).`,
      );
      replayPreMintBuffer();
      return true;
    } catch (err) {
      // A RETIRED or post-finalization attempt that rejects late must not emit the
      // ordinary "will retry" warning: maybeStartCreate() will not retry once a key or
      // finalization is latched, so promising a retry (and reading the mutable global
      // attempt counter) would be misleading. Report it quietly instead (issue #230).
      if (finalized || gen !== createGen) {
        const d = describeSdkError(err);
        logger?.debug?.(
          `AgentInstance producer: createAgentInstance failed late for a retired ` +
            `attempt (attempt ${attempt}) — status=${d.status ?? 'n/a'} message=${d.message} ` +
            `body=${d.body ?? 'n/a'} jobLease=${leaseTokenLabel(leaseToken)} ` +
            `model=${oneLine(def.model)} provider=${oneLine(def.provider)} ` +
            `${correlation()}; result dropped (no retry — key/finalization already latched).`,
        );
        return false;
      }
      const d = describeSdkError(err);
      // Issue #289 — ADOPT, don't re-create, on a 409 "already associated" conflict.
      // When a prior activation's run was interrupted the producer left the instance
      // open for a retry to continue; the retry (same elementInstanceKey) then gets a
      // 409 naming the existing agent instance. The conflict is PERMANENT, so blindly
      // retrying the create burns dozens of attempts (observed up to 79) and the run
      // records no transcript. Instead, adopt the named instance and resume appending
      // to it — exactly the continuation the engine's open instance was left for.
      const adoptKey = (Number(d.status) === 409) ? parseAssociatedInstanceKey(d) : null;
      if (adoptKey) {
        agentInstanceKey = adoptKey;
        adopted = true;
        if (!activatedAt) activatedAt = now();
        if (loopIteration < 1) loopIteration = 1;
        logger?.info?.(
          `AgentInstance ${agentInstanceKey} ADOPTED for element instance ${elementInstanceKey} ` +
            `(job ${jobKey}, attempt ${attempt}) ${correlation()} — createAgentInstance returned ` +
            `409 (element instance already associated); resuming appends on the existing instance ` +
            `instead of retrying the create.`,
        );
        replayPreMintBuffer();
        return true;
      }
      // Issue #289 — a PERMANENT 4xx create rejection will never mint on a blind retry
      // (a 404 "element instance is not active" — the job was cancelled mid-create — or a
      // 400 "invalid agent history"). STOP retrying immediately and leave the producer
      // inert for the rest of the run rather than burning attempts against a dying lease
      // (the retry loop was observed making up to 79 futile attempts). A 409 is permanent
      // too, but is ADOPTED above when it names an instance; a 409 without a parseable key
      // falls through here and stops. The canonical shaped diagnostic below still carries
      // the status/body/lease/model/correlation — only its retry clause changes.
      const permanent = isPermanentCreateStatus(d.status);
      if (permanent) {
        disabled = true;
        permanentCreateStatus = Number(d.status);
      }
      const effectiveClause = permanent
        ? `not retried — the rejection is permanent (HTTP ${d.status}); no durable ` +
          `transcript will be recorded for this run (job completion unaffected).`
        : retryClause;
      // ONE canonical create-failure diagnostic (issue #230 / #229): the shaped
      // key=value line carrying the HTTP status + engine body (a lease fence vs a
      // schema error), the masked lease, model/provider, the correlation keys, and
      // the honest retry clause. First-per-instance elevation is inherent to the
      // retry loop (a distinct attempt number each time).
      logger?.warn?.(
        `AgentInstance producer: createAgentInstance failed (attempt ${attempt}) — ` +
          `status=${d.status ?? 'n/a'} message=${d.message} body=${d.body ?? 'n/a'} ` +
          `jobLease=${leaseTokenLabel(leaseToken)} model=${oneLine(def.model)} provider=${oneLine(def.provider)} ` +
          `${correlation()}; ${effectiveClause}`,
      );
      return false;
    } finally {
      // Anchor the backoff on when the attempt SETTLES, not when it started: a slow
      // failure (network/timeout) must pace the NEXT attempt from the moment it failed.
      // Recording at request start would let a failure that outlasts the current
      // backoff window trigger another request immediately, defeating the exponential
      // pacing and risking a retry storm during an outage (issue #230). Only record
      // while THIS generation still owns the slot: a retired attempt already had its
      // retirement time recorded (retireCreate), and a stale late settle overwriting it
      // could push the anchor forward and postpone a live attempt's next retry based on
      // the old request's completion rather than the current one (issue #230).
      if (gen === createGen) lastCreateAttemptAt = now();
    }
  };

  // Retire the create attempt that owns the slot at identity `gen`: bump `createGen`
  // past it (so its eventual late result is dropped by doCreate's guard), free the
  // `creating` slot for a fresh retry, and RECORD the retirement as the latest attempt
  // time. Recording the timestamp is essential: a hung attempt's own `finally` won't
  // run until the SDK promise finally settles (maybe never), so without this the next
  // ACP update would see the stale `lastCreateAttemptAt` and fire immediately, letting
  // repeated hung attempts pile up concurrently and defeat the backoff (issue #230).
  // No-op unless `gen` still owns the slot (it may have already settled/been retired).
  const retireCreate = (gen) => {
    if (creatingGen !== gen || creating == null) return false;
    const wasFinal = creatingFinal;
    createGen += 1; // > creatingGen ⇒ the hung attempt's late result is dropped
    creating = null;
    creatingGen = 0;
    creatingFinal = false;
    lastCreateAttemptAt = now();
    // A hung create that is bounded out and retired here would otherwise vanish
    // silently: retireCreate only updates state, and if a later retry succeeds the
    // original timeout leaves no trace — making a stuck AgentInstance request
    // indistinguishable from a run with no ACP traffic. Emit a bounded timeout
    // diagnostic (attempt + correlation) so the timeout is visible. This attempt owns
    // the slot, so `createAttempts` is its number (no newer attempt has started). First
    // retirement is `warn`; the rest are `debug` to avoid a warn storm (issue #230).
    // The FINAL last-chance attempt is followed by `finalized` in complete(), so NO
    // hot-path retry can mint the instance afterwards — its diagnostic must not promise
    // one (matching doCreate's `final` retry clause), or operators would wait for a
    // recovery that can't happen (issue #230). A NON-final attempt retired while
    // complete() is finalizing (`finalizing`) is different: no HOT-PATH retry follows
    // (maybeStartCreate gates on `finalizing`), but complete() itself may still make one
    // explicit final attempt right after (when the in-flight cap has room), so the
    // diagnostic must describe that as a possible final attempt — not promise "no
    // further create" (which would be false on that path) nor a hot-path retry.
    const retryClause = wasFinal
      ? `no further create will be attempted (final attempt; job completion unaffected).`
      : finalizing
        ? `completion is in progress and may make one final attempt to mint the instance (job completion unaffected).`
        : `a later hot-path retry will attempt to mint the instance (job completion unaffected).`;
    const line =
      `AgentInstance producer: createAgentInstance did not settle within ` +
      `${finalizeTimeoutMs}ms (attempt ${createAttempts}) — request RETIRED and left to ` +
      `settle in the background ${correlation()}; ${retryClause}`;
    if (!createTimeoutLogged) {
      createTimeoutLogged = true;
      logger?.warn?.(line);
    } else {
      logger?.debug?.(line);
    }
    return true;
  };

  // Start ONE create attempt, own the `creating` slot, and track its identity so a
  // retired (timed-out) attempt's late settle can neither clear a newer attempt's slot
  // nor latch orphaned state. EVERY attempt is self-supervised: if it hasn't settled
  // within `finalizeTimeoutMs` it is retired, so a hung createAgentInstance started off
  // the non-awaited ACP hot path (ingest → maybeStartCreate) can't leave `creating`
  // non-null forever — which would buffer every later ingest and refuse all retries
  // until complete() (issue #230). Returns the (wrapped, never-rejecting) promise.
  const startCreate = (opts = {}) => {
    const gen = (createGen += 1);
    creatingGen = gen;
    creatingFinal = opts.final === true;
    createInFlight += 1;
    const p = doCreate({ ...opts, gen })
      .catch(() => false)
      .finally(() => {
        // The POST has finally settled — free its in-flight slot in the concurrency
        // cap regardless of whether this attempt still owns the `creating` slot (a
        // retired attempt no longer owns it but was still counted while hung).
        createInFlight -= 1;
        // Only free the shared slot if THIS attempt still owns it — a retired attempt
        // that settles late must not null a newer attempt's `creating` promise.
        if (creatingGen === gen) {
          creating = null;
          creatingGen = 0;
          creatingFinal = false;
        }
      });
    creating = p;
    // Fire-and-forget retirement supervision (bounds even non-awaited hot-path
    // attempts). Never rejects; a no-op if the attempt settled or was already retired.
    void settleWithin(p, finalizeTimeoutMs, setTimer).then((settled) => {
      if (!settled) retireCreate(gen);
    });
    return p;
  };

  // Await the in-flight create up to `finalizeTimeoutMs`, reporting nothing but
  // RETIRING the attempt on timeout: a hung createAgentInstance must not block
  // activate() (which gates whether the harness runs) or complete() (which gates job
  // settlement / lease expiry). Retiring bumps the identity past the hung attempt (so
  // its late result is dropped in doCreate) and frees the slot so a later retry isn't
  // wedged behind the stuck request forever (issue #230). Callers that must observe the
  // retirement synchronously on return use this; startCreate's supervision is the
  // backstop for attempts nobody awaits.
  const awaitCreateBounded = async () => {
    const pending = creating;
    const gen = creatingGen;
    if (!pending) return;
    const settled = await settleWithin(pending, finalizeTimeoutMs, setTimer);
    // Only retire if it genuinely timed out AND still owns the slot (it may have
    // settled in the same tick the timer fired, in which case its finally already
    // freed the slot / started nothing new).
    if (!settled && creating === pending) retireCreate(gen);
  };

  // Kick off a create attempt if one is warranted and the backoff window has
  // elapsed. Non-blocking: dedups a concurrent attempt and never throws. Called
  // from the ACP hot path (`ingest`) so a create that becomes possible mid-run is
  // retried without a dedicated timer.
  const maybeStartCreate = () => {
    // `finalizing` is included so no hot-path retry can start once complete() has begun
    // its terminal last-chance path (issue #230): complete() awaits an existing create
    // (bounded) and, if still un-minted, makes ONE explicit final attempt. If a late ACP
    // frame started a fresh non-final create while complete() was suspended on that
    // await, complete() would see `creating` truthy, skip its explicit final attempt,
    // then latch `finalized` — and doCreate would drop the late result, losing the
    // terminal record during a transient create failure. Gating on `finalizing` keeps
    // complete() the sole author of the final attempt.
    if (disabled || agentInstanceKey || creating || finalized || finalizing) return;
    // Circuit-breaker: don't launch a fresh retry while `maxInFlightCreates` create
    // POSTs are still outstanding. Retiring a hung attempt frees the `creating` slot,
    // but its uncancellable SDK call stays in flight until it settles; without this
    // cap, frequent ACP updates would keep starting new retries (backoff base ~1s)
    // while earlier retired-but-hung POSTs (bounded at finalizeTimeoutMs) remain in
    // flight, accumulating overlapping requests and hammering the engine during an
    // outage. Pausing here until an in-flight create settles bounds the overlap; a
    // recovered engine settles those requests and re-opens the retry path (issue #230).
    if (maxInFlightCreates > 0 && createInFlight >= maxInFlightCreates) return;
    if (createAttempts > 0 && now() - lastCreateAttemptAt < backoffForAttempt(createAttempts)) return;
    startCreate();
  };

  // Classify one raw ACP `session/update` and append the resulting turn(s). Assumes
  // the instance is already minted (an append needs the agentInstanceKey). Malformed
  // or ignored updates are dropped. Never throws. Shared by the hot path (`ingest`)
  // and the pre-mint replay so both translate a turn identically.
  const ingestClassified = (rawUpdate, opts) => {
    if (isPlanUpdate(rawUpdate)) {
      try { onPlan(rawUpdate, opts); } catch (err) { noteIngestFailure(err); }
      return;
    }
    let classified;
    try {
      classified = classify(rawUpdate);
    } catch (err) {
      // A classifier/translation fault is an ingest failure too — route it through the
      // same first-failure elevation (#229) instead of returning silently, or the
      // ingest path can still drop every turn with no warning.
      noteIngestFailure(err);
      return;
    }
    if (!classified || typeof classified !== 'object') return;
    try {
      switch (classified.kind) {
        case 'message': {
          const role = historyRole(classified.role);
          if (
            pendingMessage &&
            (pendingMessage.messageId !== classified.messageId || pendingMessage.role !== role)
          ) {
            flushMessage();
          }
          if (!pendingMessage) {
            pendingMessage = {
              role,
              messageId: classified.messageId ?? null,
              texts: [],
              bytes: 0,
              truncated: false,
              metrics: undefined,
              loopIteration,
              producedAt: iso(),
            };
          }
          if (isNonBlank(classified.text)) {
            const chunk = String(classified.text);
            // Bound the streaming coalescing buffer (issue #230): a long/never-terminated
            // response could otherwise grow `texts` without limit before a boundary flush,
            // bypassing the post-mint append/pre-mint byte caps. Once the buffered chunks'
            // approximate size would exceed the cap, DROP further chunks (counted, warn-once)
            // and mark the message truncated so the flushed turn carries a visible marker.
            if (
              maxPendingMessageBytes > 0 &&
              pendingMessage.bytes + chunk.length > maxPendingMessageBytes
            ) {
              pendingMessage.truncated = true;
              messageChunksDropped += 1;
              if (!messageBufferLogged) {
                messageBufferLogged = true;
                logger?.warn?.(
                  `AgentInstance producer: streaming message buffer full ` +
                    `(~${pendingMessage.bytes} bytes; cap ${maxPendingMessageBytes} bytes); ` +
                    `dropping further chunks of this response until it flushes ${correlation()}.`,
                );
              }
            } else {
              pendingMessage.texts.push(chunk);
              pendingMessage.bytes += chunk.length;
            }
          }
          const m = extractMetrics(rawUpdate);
          if (m) pendingMessage.metrics = { ...(pendingMessage.metrics || {}), ...m };
          break;
        }
        case 'tool-call':
          onToolCall(classified);
          break;
        case 'tool-result':
          onToolResult(classified, rawUpdate);
          break;
        default:
          break;
      }
    } catch (err) {
      // #229: elevate the FIRST ingest failure per instance to `warn` (repeats stay
      // `debug`) so a translation/append fault that silently drops every turn is
      // visible at normal verbosity.
      noteIngestFailure(err);
    }
  };

  // Hold a pre-mint ACP update for later replay, bounded so a create that never
  // succeeds cannot grow the buffer without bound. Bounded by BOTH a slot count and an
  // approximate byte budget — a streamed response can emit many token-chunk
  // notifications, so a raw-count cap alone would let a chunk storm exhaust the buffer.
  // Once either cap is hit, drop the newest update (keeping the buffered prefix
  // contiguous) and COUNT the drop so the truncation is reported (not silent) on
  // replay. The byte cap applies even to the FIRST buffered update: a single oversized
  // update (e.g. a large tool-result) is dropped and counted rather than retained in
  // full, so the buffer stays bounded even in the worst case — an outage that only ever
  // sees oversized updates keeps NO turns but never grows the buffer.
  const sizeOfUpdate = (u) => {
    try {
      return JSON.stringify(u)?.length ?? 0;
    } catch {
      return 0;
    }
  };
  // Would this raw update classify to a persisted history turn (message/tool-call/
  // tool-result)? The replay path (ingestClassified) IGNORES everything else — e.g.
  // `plan`/status notifications — so buffering them would let a plan/status burst
  // consume the count/byte caps during a create outage and starve later message/tool
  // updates. Filter them out before buffering; arrival order is preserved because an
  // ignored update contributes no turn on replay anyway (issue #230).
  const PERSISTED_KINDS = new Set(['message', 'tool-call', 'tool-result']);
  const classifiesToPersistedTurn = (rawUpdate) => {
    if (!classify) return false;
    let classified;
    try {
      classified = classify(rawUpdate);
    } catch (err) {
      // A classifier fault on the pre-mint path would otherwise be swallowed here, so
      // the FIRST per-instance ingest failure during a create outage would never reach
      // noteIngestFailure() and the warn-once diagnostic would be absent exactly when
      // it matters (issue #230). Report it before dropping the update.
      noteIngestFailure(err);
      return false;
    }
    if (!classified || typeof classified !== 'object' || !PERSISTED_KINDS.has(classified.kind)) {
      return false;
    }
    // A `message` update only persists a turn if it carries non-blank text OR metrics —
    // mirror flushMessage()'s own predicate so a metadata-only message chunk (no text,
    // no metrics) is not buffered. Otherwise such chunks would consume the count/byte
    // caps during a create outage and starve later real message/tool turns, even though
    // they contribute NOTHING on replay (flushMessage drops them). tool-call/tool-result
    // always persist a turn, so they are buffered unconditionally (issue #230).
    if (classified.kind === 'message') {
      return isNonBlank(classified.text) || !!extractMetrics(rawUpdate);
    }
    return true;
  };
  // Pre-mint, only the LATEST plan is kept (in its own slot, outside the count/byte
  // caps): each plan update restates the whole plan, so older ones add nothing, and a
  // plan burst must not starve message/tool updates (issue #230).
  let preMintPlan = null;
  const bufferPreMint = (rawUpdate) => {
    if (isPlanUpdate(rawUpdate)) {
      const content = buildPlanContent(rawUpdate);
      // Retain a NORMALIZED update rebuilt from the recorded content, not the raw one:
      // buildPlanContent has already normalized the entries and applied the
      // PLAN_OBJECT_CAP_CHARS cap to `_meta.plan`, so this bounds the retained slot to
      // what would actually be persisted (dropping arbitrary extra fields and any
      // over-cap `_meta.plan`) instead of pinning an unbounded raw update in memory
      // for the whole pre-mint window (issue #230).
      if (content) {
        const object = content[1].object;
        preMintPlan = {
          sessionUpdate: 'plan',
          entries: object.entries,
          ...(object.plan !== undefined ? { _meta: { plan: object.plan } } : {}),
        };
      }
      return;
    }
    // Skip updates that will not persist a turn on replay so they cannot exhaust the
    // caps (issue #230). Not counted as a drop — dropping an ignored update loses no
    // transcript content.
    if (!classifiesToPersistedTurn(rawUpdate)) return;
    const size = sizeOfUpdate(rawUpdate);
    // The byte cap applies even to the FIRST buffered update: a single persisted ACP
    // update (e.g. an arbitrarily large tool-result) whose JSON alone exceeds
    // preMintBufferMaxBytes would otherwise be retained in full during a prolonged
    // create outage, defeating the memory bound. Drop (and count) it instead of
    // special-casing an empty buffer (issue #230).
    if (
      preMintBuffer.length >= preMintBufferMax ||
      preMintBufferBytes + size > preMintBufferMaxBytes
    ) {
      preMintDropped += 1;
      if (!preMintOverflowLogged) {
        preMintOverflowLogged = true;
        logger?.warn?.(
          `AgentInstance producer: pre-mint replay buffer full ` +
            `(${preMintBuffer.length} update(s), ~${preMintBufferBytes} bytes; caps ` +
            `${preMintBufferMax} updates / ${preMintBufferMaxBytes} bytes); dropping further ` +
            `updates until the create succeeds ${correlation()}.`,
        );
      }
      return;
    }
    preMintBuffer.push(rawUpdate);
    preMintBufferBytes += size;
  };

  // Replay every buffered pre-mint update against the freshly minted instance, in
  // arrival order, then clear the buffer. Called from doCreate on a successful mint.
  // If any updates were dropped on overflow, report the count so a truncated replay is
  // visible rather than silent (issue #230).
  const replayPreMintBuffer = () => {
    const dropped = preMintDropped;
    preMintDropped = 0;
    preMintBufferBytes = 0;
    if (dropped > 0) {
      logger?.warn?.(
        `AgentInstance producer: ${dropped} pre-mint update(s) were dropped before the instance ` +
          `minted (replay buffer overflow) — the replayed transcript is truncated by that many ` +
          `updates ${correlation()}.`,
      );
    }
    const plan = preMintPlan;
    preMintPlan = null;
    const buffered = preMintBuffer.splice(0, preMintBuffer.length);
    for (const raw of buffered) ingestClassified(raw);
    // Replay the latest plan LAST (it restates the whole plan, so it belongs after the
    // turns it planned), but with a RESERVED append slot: the buffered turns just above
    // may have filled the append backlog, and without headroom the drop-newest policy
    // would make this — the single most valuable turn — the first casualty (issue #230).
    if (plan) ingestClassified(plan, { reserved: true });
  };

  return {
    /** True once the AgentInstance has been minted. */
    get active() {
      return !!agentInstanceKey && !disabled;
    },
    /**
     * When the producer is PERMANENTLY unavailable (`disabled` at construction — not a
     * transient create failure), reports WHICH precondition(s) failed so the worker can
     * log a specific cause instead of merging "SDK lacks create/update" with "classifier
     * unavailable" (issue #289). Returns a short, comma-joined reason string, or null
     * when the producer is usable (or was disabled LATER by a permanent create rejection
     * rather than an unmet precondition). Deterministic — derived only from the
     * construction-time preconditions.
     */
    get unavailableReason() {
      if (usable) return null;
      const reasons = [];
      if (!camunda) reasons.push('no host SDK client');
      else {
        if (typeof camunda[SDK_CREATE] !== 'function') reasons.push(`SDK lacks ${SDK_CREATE}`);
        if (typeof camunda[SDK_UPDATE] !== 'function') reasons.push(`SDK lacks ${SDK_UPDATE}`);
      }
      if (!classify) reasons.push('ACP classifier unavailable');
      if (!isExternalAgentJob(job)) reasons.push('not an external agent job (no lease token / elementInstanceKey)');
      return reasons.length ? reasons.join('; ') : null;
    },
    /**
     * The HTTP status of a create that was ATTEMPTED and PERMANENTLY rejected by the
     * engine (a 4xx that will never mint on retry — see isPermanentCreateStatus), or
     * null when no such rejection occurred. Distinct from `unavailableReason`, which
     * reports a construction-time unmet precondition: here the preconditions were
     * valid, the producer activated, and the create was rejected. Lets the worker log
     * "activation attempted but permanently rejected (HTTP N)" instead of the
     * misleading "activation not attempted: unknown precondition" (issue #289 review).
     */
    get permanentlyRejected() {
      return permanentCreateStatus;
    },
    /**
     * True when the producer is NOT yet active but its create is still armed to retry
     * on the ACP hot path (issue #230): a create was attempted (createAttempts > 0)
     * and neither disabled nor minted. This distinguishes a TRANSIENT `active === false`
     * (a rejected/timed-out create that may still recover a durable transcript on a
     * later ingest) from the PERMANENT `disabled` state (the SDK/classifier is missing,
     * so no transcript will ever be recorded). `finalized` is treated as no longer
     * pending — complete() has run its terminal path and no further retry can follow.
     */
    get retryPending() {
      return !disabled && !agentInstanceKey && createAttempts > 0 && !finalized;
    },
    get agentInstanceKey() {
      return agentInstanceKey;
    },
    /**
     * True when THIS activation minted a new AgentInstance (no 409 adopt): no prior
     * instance exists for the element, so a resume read has nothing to find (issue #642).
     */
    get freshlyMinted() {
      return freshlyMinted;
    },
    /** True when THIS activation ADOPTED an existing instance on a 409 (issue #250). */
    get adopted() {
      return adopted;
    },
    /**
     * Count of AgentHistory turns the engine actually created for this instance
     * (issue #275): read by the worker's empty-job detector to tell a genuinely
     * engaged ACP run from a protocol-mismatched husk that appended nothing.
     */
    get appendedTurns() {
      return appendedTurns;
    },
    /**
     * True once the harness emitted an ACP `plan` update (issue #275): plan
     * engagement attests a real session even when no history turn persisted.
     */
    get sawPlan() {
      return sawPlan;
    },

    /**
     * Mint the AgentInstance (lease-gated) with an opening CONFIGURATION turn that
     * establishes model/provider/systemPrompt/limits. Idempotent per element
     * instance — safe to call once per activation; a reactivation reconciles onto
     * the same instance rather than creating a second one. Best-effort: a rejected
     * create (e.g. a stale lease fence at second 0) does NOT disable the producer —
     * it is retried on the ACP hot path (issue #230), so a transient failure never
     * forfeits the whole run's durable transcript.
     */
    async activate() {
      if (disabled || agentInstanceKey) return this.active;
      // Route through maybeStartCreate so a repeated activation (a reactivation loop)
      // respects the SAME exponential backoff the hot path does, rather than firing a
      // fresh doCreate on every call and hammering the engine (issue #230). The first
      // activation (createAttempts === 0) always attempts immediately; a reactivation
      // still inside the backoff window is throttled and simply returns the current
      // (not-yet-active) state without a new attempt.
      maybeStartCreate();
      // BOUND the wait: c8ctl-plugin.js awaits activate() before it starts
      // runAgentJob, so a hung createAgentInstance must not be able to block the
      // harness from ever running. On timeout the attempt is RETIRED (identity-guarded,
      // so a late success cannot corrupt state) and the create simply resumes on the
      // ACP hot path; activate() returns the current (not-yet-active) state (issue #230).
      await awaitCreateBounded();
      return this.active;
    },

    /**
     * Feed one raw ACP `session/update` (the `params.update`). Non-blocking: the
     * translated turn's SDK append is enqueued. Malformed/ignored updates are
     * dropped. Never throws.
     */
    ingest(rawUpdate) {
      // Treat a FINALIZED producer as inert: once complete() has drained the queue and
      // driven (or bounded out) the terminal COMPLETED update, a late ACP frame — e.g.
      // spawnCaptureAcp's timeout/abort cleanup firing onAcpUpdate after finish()
      // resolved — must not enqueue history after the terminal update or buffer updates
      // after finalization, resurrecting an orphaned instance (issue #230).
      if (disabled || finalized) return;
      // Not minted yet? A create may have failed at second 0 — re-attempt it on the
      // hot path (throttled) so the transcript resumes as soon as the create takes,
      // and BUFFER this update so it is replayed against the instance once the create
      // succeeds (issue #230 — a pre-mint update must not be silently lost). We only
      // do this AFTER an activation attempt (createAttempts > 0): an ingest before
      // activate() neither mints nor buffers, preserving the lifecycle contract.
      if (!agentInstanceKey) {
        if (createAttempts > 0) {
          bufferPreMint(rawUpdate);
          maybeStartCreate();
        }
        return;
      }
      ingestClassified(rawUpdate);
    },

    /** Drain any queued appends without transitioning status. */
    async drain() {
      flushMessage();
      await queue;
    },

    /**
     * Drain queued appends WITHOUT transitioning status, BOUNDED at `timeoutMs`
     * (defaults to finalizeTimeoutMs). Returns `true` when the queue fully drained
     * within the window, `false` when the bound won (appends are still in flight in
     * the background). Unlike `drain()` — which awaits the ENTIRE serialized append
     * queue and can therefore block for up to N×finalizeTimeoutMs on a large ACP
     * transcript or during an AgentHistory outage — this never holds its caller past
     * the bound, so an inspection step (e.g. the pre-settlement empty-job guard) can
     * sample the `appendedTurns`/`sawPlan` signals without risking the broker lease
     * (thread 4118913008). A `false` return is itself transcript evidence: turns were
     * enqueued (real agent activity) but not yet confirmed. The overrun appends keep
     * draining in the background (each is individually bounded), exactly like the
     * aggregate-drain overrun in `complete()`. Best-effort; never throws.
     */
    async drainBounded(timeoutMs = finalizeTimeoutMs) {
      flushMessage();
      return settleWithin(queue, timeoutMs, setTimer);
    },

    /**
     * Abort/discard teardown for a run ABANDONED during setup (issue #222). Unlike
     * `complete()` this does NOT drive a terminal COMPLETED update and — critically —
     * does NOT make a last-chance create attempt: the run is being yielded for retry,
     * so minting an instance for it would be an orphaned side effect. It makes the
     * producer permanently INERT so no late create can mint after the runner has
     * returned from the abort path — closing the window the suppressed advisory flags,
     * where a retry-pending producer (`active === false`) whose in-flight/armed
     * `createAgentInstance` settles late would still mint a durable instance:
     *   - `finalized = true` gates `ingest()` (drops late ACP frames), `maybeStartCreate()`
     *     (no hot-path retry), AND `doCreate()`'s latch guard (a late create success is
     *     dropped rather than latching a key + replaying the pre-mint buffer);
     *   - bumping `createGen` neutralises an already in-flight attempt via the SAME
     *     identity guard `retireCreate` uses, so its late settle is dropped even before
     *     `finalized` is read, and frees the `creating` slot;
     *   - the pre-mint buffer is released (it can never be replayed now);
     *   - queued appends against an ALREADY-minted instance are drained best-effort so
     *     they are not lost, without transitioning status.
     * Idempotent and best-effort; never throws. Safe to call for BOTH an active
     * producer and a retry-pending one (the two cases the advisory calls out).
     */
    async discard() {
      if (finalized) {
        try { await this.drain(); } catch { /* best effort */ }
        return;
      }
      finalized = true;
      // Neutralise any in-flight create: bump the identity past the owning attempt so
      // its late resolve/reject is dropped by doCreate's `gen !== createGen` guard, and
      // free the slot (a retired attempt's own finally is a no-op once we've bumped).
      createGen += 1;
      creating = null;
      creatingGen = 0;
      creatingFinal = false;
      // The pre-mint buffer can never be replayed once finalized — release it (and its
      // counters) rather than pin it for the life of a still-hung uncancellable POST.
      preMintBuffer.length = 0;
      preMintPlan = null;
      preMintBufferBytes = 0;
      preMintDropped = 0;
      // Flush appends already queued against a minted instance (best effort); no
      // terminal update — the run was abandoned, not successfully completed.
      try { await this.drain(); } catch { /* best effort */ }
    },

    /**
     * End the AgentInstance lifecycle. Flushes any pending message turn, drains the
     * append queue, then — only on a SUCCESSFUL job end (`ok`) — updates the instance
     * status to `IDLE` (a valid update-status; Camunda 8.10 and nanobpmn reject
     * `COMPLETED` on UPDATE with HTTP 422 because `COMPLETED` is engine-owned and
     * written when the owning process instance ends, #274). On a failed run the
     * instance is left at its last active status so a retry/reactivation continues
     * the same instance. Best-effort; never throws; `job.complete` is unaffected.
     */
    async complete(ok = true) {
      // Last chance: if the instance never minted (create kept failing) make one
      // final, un-throttled attempt so at least the CONFIGURATION turn + terminal
      // status survive when the create finally becomes possible (issue #230).
      // Only after an activation attempt (createAttempts > 0): if activate() was
      // never called this stays a no-op rather than minting — and potentially
      // completing — an AgentInstance for a run that never activated, preserving the
      // same lifecycle contract as ingest().
      if (!disabled && !agentInstanceKey && createAttempts > 0) {
        // From here we are on the terminal last-chance path: any create retired while
        // we finalize is not followed by a hot-path retry (retireCreate reads this to
        // emit an accurate diagnostic; issue #230).
        finalizing = true;
        // A throttled, ingest-triggered attempt may already be in flight — await it
        // first (bounded) so we don't start a duplicate. If it (or the lack of one)
        // leaves us un-minted, make one explicit, un-throttled FINAL attempt regardless
        // of the backoff window, so a transient failure right before completion doesn't
        // lose the record. Both awaits are BOUNDED (finalizeTimeoutMs): the harness
        // awaits complete() before it settles the job, so a hung createAgentInstance
        // must not block settlement / expire the lease. A timed-out attempt is RETIRED
        // (identity-guarded) so its late success can't mint+replay after we return
        // (issue #230).
        if (creating) {
          await awaitCreateBounded();
        }
        // The `maxInFlightCreates` circuit breaker (issue #230) deliberately gates
        // HOT-PATH retries so a storm of overlapping create POSTs can't pile up during
        // an engine outage. But this is complete()'s ONE terminal last-chance attempt —
        // the durability backstop that lets at least the configuration turn + terminal
        // status survive when the create finally becomes possible. It runs at most ONCE
        // per job, so it is NOT a retry storm. Skipping it because retired-but-hung
        // POSTs still saturate the cap would strand a run with NO durable record exactly
        // when the engine recovers: the cap count is stale (those POSTs are uncancellable
        // and may never settle), so "saturated" does not prove the engine is still hung —
        // a final POST against a recovered engine would SUCCEED, not hang. So this single
        // attempt intentionally BYPASSES the cap: a bounded, one-time +1 overshoot (itself
        // bounded by awaitCreateBounded and retired if it hangs), never a storm. This is
        // the fix for the "cap permanently stops recovery / complete() skips its final
        // attempt" case (issue #230): the terminal durability attempt is always made once.
        if (!agentInstanceKey && !creating) {
          startCreate({ final: true });
          await awaitCreateBounded();
        }
      }
      // Point of no return: from here the producer is finalized. Any create still in
      // flight (a retired last-chance attempt, or one that raced the bound) must NOT
      // latch a key or replay the pre-mint buffer later — doing so would resurrect an
      // orphaned, non-terminal AgentInstance after the job is settled without a
      // COMPLETED update (issue #230). doCreate's guard drops any such late success.
      finalized = true;
      if (disabled || !agentInstanceKey) {
        // Still drain any queued appends so a caller awaiting completion settles — but
        // bound the TOTAL drain at finalizeTimeoutMs (settleWithin never rejects). Each
        // append is individually bounded, yet the queue is serialized, so during an
        // AgentInstance outage N queued appends could take up to N×finalizeTimeoutMs and
        // hold the lease for that whole span; the remaining appends drain in the
        // background past the deadline (best-effort) so job settlement isn't blocked.
        await settleWithin(this.drain(), finalizeTimeoutMs, setTimer);
        // The instance never minted, and `finalized` now guarantees the pre-mint buffer
        // can NEVER be replayed. Release it (and its byte/drop counters) so an
        // uncancellable create promise still hung during a prolonged outage cannot
        // retain the full buffer (up to preMintBufferMaxBytes) for the rest of the
        // process's life — a per-job memory leak with no possible payoff (issue #230).
        preMintBuffer.length = 0;
        preMintPlan = null;
        preMintBufferBytes = 0;
        preMintDropped = 0;
        // Only warn when we actually attempted to mint (createAttempts > 0). A
        // producer that was never activated is a clean no-op — there is no missing
        // transcript to report.
        if (createAttempts > 0) {
          logger?.warn?.(
            `AgentInstance producer: no durable AgentInstance for this job after ` +
              `${createAttempts} create attempt(s) ${correlation()}; ` +
              `no engine transcript was recorded (job completion unaffected).`,
          );
        }
        return;
      }
      flushMessage();
      // Drain any queued appends first so ordering is preserved, THEN drive the
      // terminal COMPLETED update directly (not via the best-effort append queue) so
      // we can observe its outcome and RETRY it. On a successful job end the caller
      // settles the job the instant complete() returns, so there is no reactivation to
      // retry a rejected terminal transition — a single swallowed failure would strand
      // the instance non-terminal forever (issue #230). BOUND the aggregate drain at
      // finalizeTimeoutMs: each append is individually bounded, but the queue is
      // serialized, so during an outage N queued appends could take up to
      // N×finalizeTimeoutMs and hold the lease that whole span before the terminal
      // update even begins (issue #230).
      const drained = await settleWithin(queue, finalizeTimeoutMs, setTimer);
      if (ok && !drained) {
        // The aggregate drain timed out: appends are STILL in flight on `queue`.
        // Driving the terminal COMPLETED update directly here would race those pending
        // appends — a concurrent request that could terminalize the instance BEFORE a
        // delayed append lands, reordering or losing that turn (issue #230). Instead,
        // SERIALIZE the terminal transition behind the queue: enqueue it so it runs
        // only after every pending append settles (each is individually bounded, so the
        // queue keeps making progress even under an outage). We CANNOT observe or retry
        // its outcome from here, and the caller settles the job the instant complete()
        // returns (c8ctl-plugin.js) — so by the time the drain catches up this background
        // write carries a now-VOID jobLease and is expected to be FENCE-REJECTED. We
        // therefore do NOT rely on it landing: terminalization on this path is effectively
        // ABANDONED and MANUAL RECONCILIATION is REQUIRED (surfaced below). The enqueue is
        // a best-effort last try only — it wins solely in the rare case settlement is
        // delayed long enough for the drain to catch up first. Return without blocking
        // job settlement.
        enqueue(async () => {
          try {
            await callWithin(
              camunda[SDK_UPDATE]({
                agentInstanceKey,
                elementInstanceKey,
                jobKey,
                jobLeaseToken: leaseToken,
                status: 'IDLE',
              }),
              finalizeTimeoutMs,
              setTimer,
            );
          } catch (err) {
            const d = describeSdkError(err);
            logger?.warn?.(
              `AgentInstance ${agentInstanceKey}: serialized final IDLE update ` +
                `${err?.__nanoTimeout ? `timed out (bounded at ${finalizeTimeoutMs}ms)` : 'failed'} — ` +
                `status=${d.status ?? 'n/a'} body=${d.body ?? 'n/a'} message=${d.message ?? 'n/a'} ` +
                `${correlation()}.`,
            );
          }
        });
        logger?.warn?.(
          `AgentInstance ${agentInstanceKey}: history drain did not settle within ` +
            `${finalizeTimeoutMs}ms — final IDLE update SERIALIZED behind the ` +
            `pending appends (best-effort, ordered) rather than racing them; its outcome ` +
            `is not observed here and the job settles on return ${correlation()}.`,
        );
        // Emit the turn counter on this path too (issue #229/#232): the aggregate
        // append timeout is the hardest transcript failure to diagnose, so record how
        // many turns were appended SO FAR — the count is "so far / drain still pending"
        // here because the serialized appends have not been observed to settle.
        {
          const elapsedMs = activatedAt ? Math.max(0, now() - activatedAt) : 0;
          const mins = (elapsedMs / 60000).toFixed(1);
          logger?.info?.(
            `AgentInstance ${agentInstanceKey} (${corr()}): ${appendedTurns} turn(s) appended ` +
              `so far over ${mins}m (drain still pending — count unobserved)` +
              `${appendsDropped > 0 ? `, ${appendsDropped} turn(s) DROPPED (append backlog cap — transcript truncated)` : ''}, ` +
              `${messageChunksDropped > 0 ? `${messageChunksDropped} streaming chunk(s) DROPPED (message buffer cap), ` : ''}` +
              `final IDLE update serialized behind pending appends.`,
          );
        }
        return;
      }
      let completedOk = false;
      let terminalErr = null;
      let terminalTimedOut = false;
      // Issue #275: latches when the final status update was rejected with a PERMANENT
      // (4xx) status — surfaced in the diagnostics so a fence/validation rejection
      // is distinguishable from a transient 5xx/outage.
      let terminalPermanent = false;
      const terminalAttempts = Math.max(1, terminalRetryMax);
      if (ok) {
        for (let attempt = 1; attempt <= terminalAttempts; attempt += 1) {
          try {
            // BOUND each final status update (finalizeTimeoutMs). Like the create calls,
            // the harness awaits complete() before it settles the job, so a hung
            // updateAgentInstance would otherwise hold the lease until it expires and
            // stall settlement during an engine outage (issue #230).
            // Issue #274: send `IDLE` (valid AgentInstanceUpdateStatusEnum), never
            // `COMPLETED` — the engine owns `COMPLETED` on process-instance end.
            await callWithin(
              camunda[SDK_UPDATE]({
                agentInstanceKey,
                elementInstanceKey,
                jobKey,
                jobLeaseToken: leaseToken,
                status: 'IDLE',
              }),
              finalizeTimeoutMs,
              setTimer,
            );
            completedOk = true;
            terminalErr = null;
            terminalTimedOut = false;
            break;
          } catch (err) {
            terminalErr = describeSdkError(err);
            // A hung endpoint won't recover within the next attempt and each retry
            // burns another finalizeTimeoutMs against the lease, so STOP retrying on a
            // timeout (the underlying call is left to settle in the background). A
            // plain rejection is potentially transient, so those still retry — EXCEPT
            // a permanent 4xx (issue #275/#274): a 422/409/400 rejection will not
            // succeed on a blind retry, so break immediately rather than burn the
            // remaining attempts against a dying lease.
            if (err && err.__nanoTimeout) {
              terminalTimedOut = true;
              break;
            }
            if (isPermanentTerminalStatus(terminalErr?.status)) {
              terminalPermanent = true;
              break;
            }
          }
        }
      }
      const terminalOk = ok && completedOk;
      if (ok && !completedOk) {
        logger?.warn?.(
          `AgentInstance ${agentInstanceKey}: final status update to IDLE ` +
            `${terminalTimedOut
              ? `timed out (bounded at ${finalizeTimeoutMs}ms)`
              : terminalPermanent
                ? `rejected permanently (HTTP ${terminalErr?.status ?? '4xx'}) — not retried`
                : `failed after ${terminalAttempts} attempt(s)`} — ` +
            `status=${terminalErr?.status ?? 'n/a'} ` +
            `body=${terminalErr?.body ?? 'n/a'} message=${terminalErr?.message ?? 'n/a'} ` +
            `${correlation()}.`,
        );
      }
      // #229/#232/#274 turn counter — "N turn(s) appended over Xm, <transition>" —
      // render the HONEST final status transition: `status→IDLE` when confirmed
      // (the engine owns COMPLETED when the process instance ends), or report the
      // failed IDLE update if it was rejected.
      const elapsedMs = activatedAt ? Math.max(0, now() - activatedAt) : 0;
      const mins = (elapsedMs / 60000).toFixed(1);
      const transition = !ok
        ? 'left active (retry/reactivation continues it)'
        : terminalOk
          ? 'status→IDLE (engine completes on process end)'
          : 'IDLE update FAILED (engine completes on process end)';
      // Surface the aggregate append backlog DROP count (issue #230): the warn-once
      // backlog log only says drops STARTED — the operator can't quantify the loss or
      // tell it apart from an engine append failure without the final tally. Fold it
      // into the completion counter so a truncated transcript is quantified, not silent.
      const droppedNote =
        appendsDropped > 0
          ? ` (${appendsDropped} turn(s) DROPPED — append backlog cap; transcript truncated)`
          : '';
      const chunkNote =
        messageChunksDropped > 0
          ? ` (${messageChunksDropped} streaming chunk(s) DROPPED — message buffer cap; response truncated)`
          : '';
      logger?.info?.(
        `AgentInstance ${agentInstanceKey} (${corr()}): ${appendedTurns} turn(s) appended over ${mins}m${droppedNote}${chunkNote}, ${transition}.`,
      );
    },
  };
}

/**
 * Derive the agent execution `limits` from the task envelope, when present. Maps the
 * envelope's `task.maxIterations` onto `maxModelCalls`; token/tool ceilings are not
 * expressed in the envelope today, so they are left as -1 (no limit). Returns
 * undefined when nothing constrains the run (the create then defaults all to -1).
 */
export function deriveLimits(envelope) {
  const maxIterations = envelope?.task?.maxIterations;
  const n = Number(maxIterations);
  if (Number.isFinite(n) && n > 0) {
    return { maxModelCalls: Math.trunc(n), maxToolCalls: -1, maxTokens: -1 };
  }
  return undefined;
}
