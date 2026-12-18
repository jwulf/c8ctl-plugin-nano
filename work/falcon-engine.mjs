// Falcon (WebSocket push) implementation of the supervisor's raw engine client (issue #548).
//
// The supervisor's activation race (supervisor/src/activation.ts) asks the engine port for
// ONE type's jobs at a time (`activate({ type, maxJobsToActivate, requestTimeoutMs, lockMs },
// signal)`), races K such calls against one global capacity S and interrupts the losers. Over
// REST each call is one `activateJobs` long-poll. Over Falcon each call GRANTS credits on that
// type's subscription of ONE shared job stream (`camunda.openJobStream()`, SDK issue 1015)
// and waits for the push; when the call ends (a job arrived, the request timeout passed, or
// the race interrupted it) the subscription's credits are REVOKED. So credits only exist while
// the scheduler is actually asking for that type, exactly the REST race's semantics: the
// scheduler decides which types may receive, and never more than their free-slot batch.
//
// The SDK guarantees nothing is delivered after `revoke()` (a job dispatched before the server
// saw it is left to time out and re-activate). A job that arrives in the instant between the
// grant and the revoke is BUFFERED and handed out first by the next `activate` of that type,
// never dropped; the supervisor parks any job it cannot slot, as it does for REST.
//
// Leases: subscriptions use `withLease: true` (SDK issue 1014). A stream whose server does not
// advertise leased activation is not used (auto → REST, forced falcon → error), because lease
// fencing of extend/complete/fail is part of the supervisor's contract.
//
// Commands: `complete` / `fail` go through the pushed job object (over the socket where the
// frame can carry them, with the SDK's 429/503 → REST and outcome-unknown rules); an
// outcome-unknown error is surfaced, never followed by an automatic failJob. `extendLock`
// (updateJob) has no Falcon frame and uses the REST client.
import { isOutcomeUnknown } from '../lib/outcome-unknown.mjs';
import { mapActivatedJob } from '../supervisor-engine.mjs';

export const WORKER_TRANSPORTS = Object.freeze(['auto', 'rest', 'falcon']);

/**
 * Pick the worker transport mode: `--transport` > profile `transport` (or `engine.transport`)
 * > `NANO_WORKER_TRANSPORT` > `CAMUNDA_WORKER_TRANSPORT` > `auto`. An unknown value throws.
 */
export function resolveWorkerTransport({ flags, profile, env = process.env } = {}) {
  const candidates = [
    ['--transport', flags?.transport],
    ['profile transport', profile?.transport ?? profile?.engine?.transport],
    ['NANO_WORKER_TRANSPORT', env.NANO_WORKER_TRANSPORT],
    ['CAMUNDA_WORKER_TRANSPORT', env.CAMUNDA_WORKER_TRANSPORT],
  ];
  for (const [source, raw] of candidates) {
    if (raw === undefined || raw === null || String(raw).trim() === '') continue;
    const v = String(raw).trim().toLowerCase();
    if (!WORKER_TRANSPORTS.includes(v)) throw new Error(`${source}: unknown worker transport "${raw}" (use rest, auto or falcon)`);
    return v;
  }
  return 'auto';
}

/**
 * Wrap a Falcon {@link JobStream} into the raw engine surface `createRawEngineClient` exposes.
 * `rest` is the REST client used for `extendLock` and as the settle fallback for a job this
 * stream did not deliver.
 */
export function createFalconEngineClient({ stream, rest, worker, withLease = true, maxPushed = 1024 } = {}) {
  if (!stream || typeof stream.subscribe !== 'function') throw new TypeError('createFalconEngineClient: `stream` must be a job stream');
  if (!rest) throw new TypeError('createFalconEngineClient: `rest` (the REST engine client) is required');
  /** type -> { sub, buffer: rawJob[], waiters: Set<() => void>, lockMs } */
  const types = new Map();
  /** jobKey -> { raw, leaseToken } pushed SDK job (settled through it). Bounded: an activation
   * that never settles (initial extend failed, lease lost) is evicted oldest-first. */
  const pushed = new Map();
  const remember = (jobKey, raw, leaseToken) => {
    pushed.delete(jobKey);
    pushed.set(jobKey, { raw, leaseToken });
    while (pushed.size > maxPushed) pushed.delete(pushed.keys().next().value);
  };
  /** The cached SDK job for (jobKey, leaseToken), or null when absent or a different activation. */
  const entryOf = (jobKey, leaseToken) => {
    const ent = pushed.get(String(jobKey));
    if (!ent) return null;
    if (leaseToken !== undefined && leaseToken !== null && ent.leaseToken !== undefined && String(leaseToken) !== ent.leaseToken) return null;
    return ent;
  };
  const forget = (jobKey, ent) => { if (pushed.get(String(jobKey)) === ent) pushed.delete(String(jobKey)); };
  let closed = false;

  const entryFor = (type, lockMs) => {
    let e = types.get(type);
    if (e && !e.sub.closed) return e;
    const buffer = e ? e.buffer : [];
    const waiters = e ? e.waiters : new Set();
    const opts = { type, credits: 0, withLease, onJob: (job) => { buffer.push({ job, at: Date.now() }); for (const w of [...waiters]) w(); } };
    if (worker) opts.worker = worker;
    if (Number.isFinite(lockMs) && lockMs > 0) opts.timeout = lockMs;
    e = { sub: stream.subscribe(opts), buffer, waiters, lockMs: Number(lockMs) };
    types.set(type, e);
    return e;
  };

  const take = (e, max) => {
    const out = [];
    while (e.buffer.length > 0 && out.length < max) {
      const { job: raw, at } = e.buffer.shift();
      // A buffered job whose initial lock has (nearly) lapsed is dropped: the engine
      // re-activates it, and handing out the stale activation would only fail its fence.
      if (Number.isFinite(e.lockMs) && e.lockMs > 0 && Date.now() - at > e.lockMs * 0.8) continue;
      const job = mapActivatedJob(raw);
      remember(job.jobKey, raw, job.leaseToken);
      out.push(job);
    }
    return out;
  };

  const client = {
    transport: 'falcon',
    async activate(req, signal) {
      if (closed) throw new Error('activate: Falcon stream closed');
      const max = Math.max(1, Math.trunc(Number(req.maxJobsToActivate) || 1));
      const e = entryFor(req.type, req.lockMs);
      // Yield one macrotask before taking anything, so a race that another type has already
      // won interrupts this call first: its jobs then stay buffered for the next round
      // instead of being handed to a race that drops them.
      const settleTick = () => new Promise((r) => setImmediate(r));
      if (e.buffer.length > 0) {
        await settleTick();
        return signal?.aborted ? [] : take(e, max);
      }
      if (signal?.aborted) return [];
      // This request owns the type's credits until it ends. Cleanup runs synchronously and
      // once, and revokes only while it still owns them: a replacement request that reused
      // the subscription (after this one was aborted) must keep the credits it granted.
      const owner = {};
      await new Promise((resolve, reject) => {
        let timer;
        let cleaned = false;
        const cleanup = () => {
          if (cleaned) return;
          cleaned = true;
          clearTimeout(timer);
          e.waiters.delete(done);
          if (signal) signal.removeEventListener('abort', done);
          if (e.creditOwner === owner) {
            e.creditOwner = null;
            // No credit outlives the request: the scheduler re-grants on its next round.
            try { e.sub.revoke(); } catch { /* stream closing */ }
          }
        };
        const done = () => { cleanup(); resolve(); };
        e.waiters.add(done);
        if (signal) signal.addEventListener('abort', done, { once: true });
        const waitMs = Number(req.requestTimeoutMs);
        timer = setTimeout(done, Number.isFinite(waitMs) && waitMs > 0 ? waitMs : 10_000);
        e.creditOwner = owner;
        try { e.sub.grant(max); } catch (err) { cleanup(); reject(err); }
      });
      // An interrupted (losing) call returns nothing; what it received stays buffered.
      if (!signal?.aborted) await settleTick();
      return signal?.aborted ? [] : take(e, max);
    },
    /** Drain: drop every outstanding credit (jobs already pushed run to completion). */
    revokeAll() {
      for (const e of types.values()) { e.creditOwner = null; try { e.sub.revoke(); } catch { /* closed */ } }
    },
    extendLock: (jobKey, ms, leaseToken, signal) => rest.extendLock(jobKey, ms, leaseToken, signal),
    async complete(jobKey, variables, leaseToken) {
      const ent = closed ? null : entryOf(jobKey, leaseToken);
      if (!ent || typeof ent.raw.complete !== 'function') return rest.complete(jobKey, variables, leaseToken);
      try {
        await ent.raw.complete(variables);
        forget(jobKey, ent);
      } catch (err) {
        throw settleError('complete', jobKey, err);
      }
    },
    async fail(jobKey, opts = {}) {
      const { leaseToken, ...failOpts } = opts || {};
      const ent = closed ? null : entryOf(jobKey, leaseToken);
      if (!ent || typeof ent.raw.fail !== 'function') return rest.fail(jobKey, opts);
      try {
        await ent.raw.fail(failOpts);
        forget(jobKey, ent);
      } catch (err) {
        throw settleError('fail', jobKey, err);
      }
    },
    /** Drop the cached SDK job of an activation that will not be settled here. */
    releaseJob(jobKey, leaseToken) { const ent = entryOf(jobKey, leaseToken); if (ent) forget(jobKey, ent); },
    close() {
      closed = true;
      for (const e of types.values()) for (const w of [...e.waiters]) w();
      try { stream.close(); } catch { /* idempotent */ }
      try { rest.close?.(); } catch { /* best effort */ }
    },
  };
  return client;
}

export { isOutcomeUnknown };

function settleError(verb, jobKey, err) {
  const out = new Error(`${verb} ${jobKey}: Falcon ${verb} failed: ${err?.message ?? err}`, { cause: err });
  if (isOutcomeUnknown(err)) out.outcomeUnknown = true;
  return out;
}

/**
 * The first c8ctl release whose bundled SDK (@camunda8/orchestration-cluster-api
 * 11.0.0-alpha.54) exposes `openJobStream` (camunda/c8ctl#1507). From this version on,
 * `auto` uses Falcon on a Nano engine; mirrored by `c8ctl.minVersion` in package.json.
 */
export const MIN_C8CTL_FOR_FALCON = '4.8.0-alpha.104';

/**
 * Choose the engine client for `mode` (`rest` | `auto` | `falcon`), like the SDK's
 * `CAMUNDA_WORKER_TRANSPORT`. Returns `{ client, transport, reason? }`; `transport` is the one
 * actually in use (`rest` or `falcon`). `auto` falls back to REST (with a reason) when the
 * host SDK has no `openJobStream`, the engine offers no Falcon endpoint, the WebSocket cannot
 * connect, or the server does not support leased activation; `falcon` throws instead.
 */
export async function selectEngineTransport({ mode = 'auto', camunda, rest, worker, connectTimeoutMs } = {}) {
  if (mode === 'rest') return { client: rest, transport: 'rest', reason: 'transport rest requested' };
  const fallback = (reason) => {
    if (mode === 'falcon') throw new Error(`worker transport falcon unavailable: ${reason}`);
    return { client: rest, transport: 'rest', reason };
  };
  if (!camunda || typeof camunda.openJobStream !== 'function') {
    return fallback(`the host c8ctl SDK has no Falcon job stream (openJobStream); upgrade c8ctl to >= ${MIN_C8CTL_FOR_FALCON}`);
  }
  let stream;
  try {
    stream = await camunda.openJobStream(Number(connectTimeoutMs) > 0 ? { connectTimeoutMs: Number(connectTimeoutMs) } : undefined);
  } catch (err) {
    return fallback(`could not open the Falcon stream: ${err?.message ?? err}`);
  }
  if (!stream || stream.transport !== 'falcon') {
    try { stream?.close?.(); } catch { /* ignore */ }
    return fallback(stream?.unavailableReason || 'the engine offers no Falcon endpoint');
  }
  if (!stream.leaseSupported) {
    try { stream.close(); } catch { /* ignore */ }
    return fallback('the engine does not support leased activation over Falcon');
  }
  return { client: createFalconEngineClient({ stream, rest, worker }), transport: 'falcon' };
}
