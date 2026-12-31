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
// The engine can push a job just before it sees a revoke. The SDK drops such a job (it logs
// `falcon.stream.overBudget`), so it would wait for its lock; `reportUncredited` passes it to the
// late-jobs receiver instead, and a subscription or stream whose credits were revoked a moment ago
// stays open for `revokeGraceMs`, so the job can still arrive (issue #846). A job is buffered only while an `activate` of its
// type is in progress to take it. Any other one (it arrived between the grant and the revoke, or its
// `activate` was interrupted) goes to the late-jobs receiver at once (`onLateJobs`), which hands it
// back to the engine, as for REST (issue #797).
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
import { onLostDelivery } from '../lib/activation-pool.mjs';
import { probeHostSdkInfo } from '../lib/runtime.mjs';
import { mapActivatedJob } from '../supervisor-engine.mjs';

export const WORKER_TRANSPORTS = Object.freeze(['auto', 'rest', 'falcon']);

/**
 * Pick the worker transport mode: `--transport` > profile `transport` (or `engine.transport`)
 * > `NANO_WORKER_TRANSPORT` > `CAMUNDA_WORKER_TRANSPORT` > `auto`. An unknown value throws.
 * @param {Record<string, any>} [opts]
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
 * Pass a leased job that the SDK subscription would drop for want of a credit to `onUncredited`
 * (issue #846). The SDK has no public report of it
 * (https://github.com/camunda/orchestration-cluster-api-js/issues/1187), so this wraps the subscription's own push
 * handler; with an SDK that has none, the job waits for its lock as before. `onLeased` is called for every leased
 * job, credited or not. Returns whether it could.
 */
function reportUncredited(sub, onUncredited, onLeased) {
  if (typeof sub?.onPush !== 'function') return false;
  const push = sub.onPush;
  sub.onPush = (raw) => {
    const leased = Boolean(raw?.jobLeaseToken || raw?.leaseToken);
    if (leased && !sub.closed) onLeased();
    if (leased && raw.jobKey && raw.type && sub.credits === 0 && !sub.closed) onUncredited(raw);
    else push.call(sub, raw);
  };
  return true;
}

/**
 * Wrap a Falcon {@link JobStream} into the raw engine surface `createRawEngineClient` exposes.
 * `rest` is the REST client used for `extendLock` and as the settle fallback for a job this
 * stream did not deliver.
 * @param {{ stream?: any, rest?: any, worker?: string, withLease?: boolean, maxPushed?: number,
 *   typeIdleMs?: number, stallMs?: number, pingTimeoutMs?: number, reopen?: (() => any) | null,
 *   reopenBackoffMs?: number, maxReopenBackoffMs?: number, persistentStalls?: number,
 *   maxPingTimeoutMs?: number, revokeGraceMs?: number, logger?: any, now?: () => number }} [opts]
 */
export function createFalconEngineClient({
  stream, rest, worker, withLease = true, maxPushed = 1024,
  // Issue #634: drop a type's subscription + buffer once the scheduler has not asked for it this long.
  typeIdleMs = 5 * 60_000,
  // Issue #634: stream liveness. After an empty activation, a stream with no frame for
  // `stallMs` is probed (`stream.ping()` when the SDK has it); a dead or unanswering stream
  // is reported as an activation error (feeding engine-health) and reopened via `reopen()`.
  stallMs = 60_000, pingTimeoutMs = 5_000, reopen = null,
  // Issue #680: consecutive stalls back off the reopen (base * 2^(streak-1), capped) and are
  // reported as persistent from `persistentStalls` on; a ping answered after its timeout
  // raises the effective ping timeout (capped at `maxPingTimeoutMs`) so a slow but live
  // stream is not closed again.
  reopenBackoffMs = 1_000, maxReopenBackoffMs = 60_000, persistentStalls = 3, maxPingTimeoutMs = 60_000,
  // Issue #846: how long a job pushed before the engine saw a revoke may take to arrive.
  revokeGraceMs = 1_000,
  logger = null, now = Date.now,
} = {}) {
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
  const log = (msg) => { try { (logger ?? console).warn?.(msg); } catch { /* best effort */ } };
  let lastFrame = now();
  let stallStreak = 0;
  let lastReopenAt = -Infinity;
  let effPingTimeoutMs = pingTimeoutMs;
  const healthy = () => { stallStreak = 0; };
  const reopenAllowed = () => {
    if (stallStreak < 1) return true;
    const wait = Math.min(maxReopenBackoffMs, reopenBackoffMs * 2 ** (stallStreak - 1));
    return now() - lastReopenAt >= wait;
  };
  const stallError = (msg) => {
    stallStreak += 1;
    const persistent = stallStreak >= persistentStalls;
    const err = new Error(`${msg}${stallStreak > 1 ? ` [${stallStreak} stalls in a row${persistent ? '; persistent' : ''}]` : ''}`);
    err.falconStalled = true;
    err.falconStallStreak = stallStreak;
    err.falconStallPersistent = persistent;
    log(`[falcon] ${err.message}`);
    return err;
  };
  const sdkFrameAt = (s) => {
    const raw = s?.lastFrameAt;
    const t = raw instanceof Date ? raw.getTime() : Number(raw);
    return Number.isFinite(t) ? t : -Infinity;
  };
  // Newest SDK frame timestamp already accounted for; a newer one is real traffic and resets the
  // stall streak (our synthetic `lastFrame` after a reopen never counts as traffic).
  let seenSdkFrame = sdkFrameAt(stream);
  const observeFrames = () => {
    const t = sdkFrameAt(stream);
    if (t > seenSdkFrame) { seenSdkFrame = t; healthy(); }
  };
  const adopt = (next) => { stream = next; seenSdkFrame = sdkFrameAt(next); lastFrame = now(); };
  const frameAge = () => {
    observeFrames();
    const t = sdkFrameAt(stream);
    return now() - (t > lastFrame ? t : lastFrame);
  };

  /** @type {(jobs: any[], lockRemainingMs: number) => void} */
  let onLate = () => {};
  /** Pass on jobs no `activate` will take. They are not remembered: they settle over REST, lease-fenced. */
  const emitLate = (entries, lockMs) => {
    // Also after `close()`: they settle over REST.
    for (const { job, at } of entries) onLate([mapActivatedJob(job)], (lockMs > 0 ? lockMs : 0) - (Date.now() - at));
  };

  // `unmet`: credits granted for which no job has arrived. The subscription's own count is not enough: a job that
  // crossed an earlier revoke uses up a later grant's credit there, while the engine still has that one to serve.
  // What was taken back longer than the grace time ago no longer counts.
  const expireUnmet = (e) => { if (graceLeft([e]) === 0) e.unmet = e.sub.credits; };
  const grant = (e, n) => {
    expireUnmet(e);
    e.sub.grant(n);
    e.unmet += n;
    e.granted = true;
  };
  /** Take back a type's credits. */
  const revoke = (e) => {
    e.creditOwner = null;
    expireUnmet(e);
    // Only the first revoke after a grant takes something back.
    if (e.reports && e.granted && e.unmet > 0) e.revokedAt = Date.now();
    e.granted = false;
    try { e.sub.revoke(); } catch { /* stream closing */ }
  };
  /** How long a job that crossed the revoke of one of `entries` may still arrive (ms). */
  const graceLeft = (entries) => Math.max(0, ...entries.map((e) => (e.revokedAt ?? -Infinity) + revokeGraceMs - Date.now()));
  /** type -> dropped entry whose subscription is still open for its grace time. */
  const retiring = new Map();
  const unsubscribe = (type, e) => {
    if (retiring.get(type) === e) retiring.delete(type);
    clearTimeout(e.retireTimer);
    try { e.sub.unsubscribe?.(); } catch { /* closed */ }
  };
  /** Close a stream, but not before a job that crossed a revoke on it could arrive. */
  const closeStream = (s) => {
    const mine = [...types.values(), ...retiring.values()].filter((e) => e.stream === s);
    const wait = s.isOpen === false || s.closed === true ? 0 : graceLeft(mine);
    const end = () => { try { s.close(); } catch { /* idempotent */ } };
    if (wait > 0) setTimeout(end, wait);
    else end();
  };

  /** Unsubscribe a type and pass on its buffered jobs. */
  const dropType = (type, why) => {
    const e = types.get(type);
    if (!e) return [];
    types.delete(type);
    for (const w of [...e.waiters]) w();
    const dropped = e.buffer.splice(0);
    emitLate(dropped, e.lockMs);
    const keys = dropped.map(({ job }) => String(job?.jobKey ?? '?'));
    revoke(e);
    const wait = graceLeft([e]);
    if (wait > 0) {
      retiring.set(type, e);
      e.retireTimer = setTimeout(() => unsubscribe(type, e), wait);
    } else unsubscribe(type, e);
    if (keys.length > 0) log(`[falcon] handed back ${keys.length} buffered job(s) of type ${type} (${why}): ${keys.join(', ')}`);
    return keys;
  };
  const sweepIdle = (keep) => {
    if (!(typeIdleMs > 0)) return;
    const t = now();
    for (const [type, e] of types) {
      if (type === keep || e.waiters.size > 0) continue;
      if (t - (e.lastAsked ?? 0) > typeIdleMs) dropType(type, 'type no longer activated');
    }
  };

  // Sweep independently of activation: when reconciliation removes a worker's last type the
  // scheduler stops calling activate, and idle subscriptions/buffers must still expire.
  const sweepTimer = typeIdleMs > 0 ? setInterval(() => { if (!closed) sweepIdle(); }, Math.max(10, Math.min(typeIdleMs, 60_000))) : null;
  sweepTimer?.unref?.();

  /** Probe after an empty round; throws when the stream is stalled (after trying to reopen). */
  // One in-flight probe/recovery shared by every concurrent empty activation: the scheduler
  // races one activation per type, and independent recoveries would close each other's
  // healthy replacement stream.
  let inflightCheck = null;
  const checkLiveness = () => {
    if (!inflightCheck) {
      inflightCheck = probeAndRecover().finally(() => { inflightCheck = null; });
    }
    return inflightCheck;
  };
  const probeAndRecover = async () => {
    const probed = stream;
    const dead = stream.closed === true || stream.isOpen === false;
    if (!dead && !(stallMs > 0 && frameAge() > stallMs)) return;
    if (!dead && typeof stream.ping === 'function') {
      const probeStart = now();
      let timer;
      let timedOut = false;
      const ping = Promise.resolve().then(() => stream.ping());
      try {
        await Promise.race([
          ping,
          new Promise((_, rej) => { timer = setTimeout(() => { timedOut = true; rej(new Error('ping timeout')); }, effPingTimeoutMs); }),
        ]);
        lastFrame = now();
        healthy();
        return;
      } catch { /* stalled */ } finally { clearTimeout(timer); }
      if (timedOut) {
        const widen = (next, why) => {
          next = Math.min(maxPingTimeoutMs, next);
          if (next > effPingTimeoutMs) {
            effPingTimeoutMs = next;
            log(`[falcon] ${why}; ping timeout raised to ${next}ms`);
          }
        };
        // A late answer proves the stream was slow, not dead: widen the ping timeout and, when
        // it is still the current stream, record the confirmed liveness.
        ping.then(() => {
          const rtt = now() - probeStart;
          widen(Math.max(effPingTimeoutMs * 2, rtt * 2), `ping answered after ${rtt}ms (timeout was exceeded)`);
          if (stream === probed && !closed) { lastFrame = now(); healthy(); }
        }, () => {
          // Cancelled because recovery closed the probed stream before it could answer: the
          // stream may only have been slow, so widen (bounded) rather than let a replacement
          // with the same latency time out forever.
          if (stream !== probed) widen(effPingTimeoutMs * 2, 'ping cancelled by stream reopen before answering');
        });
      }
      // A frame that arrived while the ping was pending proves the stream is alive: never
      // drop every subscription for a ping that merely lost the race.
      const stillDead = stream.closed === true || stream.isOpen === false;
      if (stream !== probed || (!stillDead && frameAge() <= now() - probeStart)) return;
    } else if (!dead) {
      // No ping in this SDK (its JobStream exposes only `isOpen`): an idle stream and an
      // open-but-stalled one look the same, so refresh it once frames are older than
      // `stallMs`. A refresh is not a failure: report only when the reopen itself fails.
      // Never refresh while jobs are buffered (that would drop activations in hand).
      if ([...types.values()].some((e) => e.buffer.length > 0)) return;
      if (typeof reopen !== 'function' || closed) return;
      if (!reopenAllowed()) {
        throw stallError(`activate: Falcon stream stalled (no frame for ${Math.round(frameAge() / 1000)}s, no ping; refresh backing off)`);
      }
      let next = null;
      lastReopenAt = now();
      try { next = await reopen(); } catch { next = null; }
      if (next && typeof next.subscribe === 'function' && !closed && stream === probed) {
        for (const type of [...types.keys()]) dropType(type, 'stream refreshed');
        // Jobs still running settle over REST (lease-fenced), never via the closed stream.
        pushed.clear();
        closeStream(stream);
        adopt(next);
        log(`[falcon] stream idle for ${Math.round(stallMs / 1000)}s without ping support; refreshed`);
        return;
      }
      if (next && typeof next.close === 'function' && next !== stream) { try { next.close(); } catch { /* ignore */ } }
      if (closed || stream !== probed) return;
      throw stallError(`activate: Falcon stream stalled (no frame for ${Math.round(frameAge() / 1000)}s, no ping; refresh failed)`);
    }
    const age = Math.round(frameAge() / 1000);
    let reopened = false;
    let backingOff = false;
    if (typeof reopen === 'function' && !closed && !reopenAllowed()) backingOff = true;
    else if (typeof reopen === 'function' && !closed) {
      lastReopenAt = now();
      try {
        const next = await reopen();
        if (next && typeof next.subscribe === 'function' && (closed || stream !== probed)) {
          // Shut down (or already replaced) while reopening: never adopt the new stream.
          try { next.close(); } catch { /* ignore */ }
        } else if (next && typeof next.subscribe === 'function') {
          for (const type of [...types.keys()]) dropType(type, 'stream reopened');
          pushed.clear();
          const old = stream;
          adopt(next);
          closeStream(old);
          reopened = true;
        }
      } catch { /* report below */ }
    }
    throw stallError(`activate: Falcon stream stalled (no frame for ${age}s${dead ? ', socket closed' : ', ping unanswered'})${reopened ? '; reopened' : ''}${backingOff ? '; reopen backing off' : ''}`);
  };

  const entryFor = (type, lockMs) => {
    let e = types.get(type);
    if (e && !e.sub.closed) return e;
    // Asked for again within its grace time: a stream takes one subscription per type, so go on with it.
    const old = retiring.get(type);
    if (old) {
      retiring.delete(type);
      if (old.stream === stream && !old.sub.closed) {
        clearTimeout(old.retireTimer);
        types.set(type, old);
        return old;
      }
    }
    const buffer = e ? e.buffer : [];
    const waiters = e ? e.waiters : new Set();
    // `active`: `activate` calls of this type in progress; without one nobody takes the buffer.
    const state = e ? e.state : { active: 0 };
    const opts = { type, credits: 0, withLease, onJob: (job) => { lastFrame = now(); healthy(); const item = { job, at: Date.now() }; if (state.active === 0) return emitLate([item], Number(lockMs)); buffer.push(item); for (const w of [...waiters]) w(); } };
    if (worker) opts.worker = worker;
    if (Number.isFinite(lockMs) && lockMs > 0) opts.timeout = lockMs;
    e = { sub: stream.subscribe(opts), buffer, waiters, state, lockMs: Number(lockMs), stream, unmet: 0, granted: false };
    const entry = e;
    e.reports = reportUncredited(e.sub, (job) => { lastFrame = now(); healthy(); emitLate([{ job, at: Date.now() }], Number(lockMs)); }, () => { entry.unmet = Math.max(0, entry.unmet - 1); });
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

  /** Take up to `max` buffered jobs for a caller; what it is interrupted before receiving is passed on. */
  const deliver = (e, max, signal) => {
    const jobs = take(e, max);
    onLostDelivery(jobs, signal, () => onLate(jobs, e.lockMs));
    return jobs;
  };

  // A closed stream may reject subscribe()/grant() before the post-activation liveness
  // check runs: recover (reopen) first so retries never reuse the dead stream.
  const streamDead = () => stream.closed === true || stream.isOpen === false;

  /** One activation on the type's subscription. */
  const activateOn = async (e, max, req, signal) => {
    // Yield one macrotask before taking anything, so a race that another type has already
    // won interrupts this call first and its jobs go to the late-jobs receiver.
    const settleTick = () => new Promise((r) => setImmediate(r));
    if (e.buffer.length > 0) {
      await settleTick();
      return signal?.aborted ? [] : deliver(e, max, signal);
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
        // No credit outlives the request: the scheduler re-grants on its next round.
        if (e.creditOwner === owner) revoke(e);
      };
      const done = () => { cleanup(); resolve(); };
      e.waiters.add(done);
      if (signal) signal.addEventListener('abort', done, { once: true });
      const waitMs = Number(req.requestTimeoutMs);
      timer = setTimeout(done, Number.isFinite(waitMs) && waitMs > 0 ? waitMs : 10_000);
      e.creditOwner = owner;
      try { grant(e, max); } catch (err) { cleanup(); reject(err); }
    }).catch(async (err) => { if (!closed && streamDead()) await checkLiveness(); throw err; });
    // An interrupted (losing) call returns nothing; what it received is passed on.
    if (!signal?.aborted) await settleTick();
    if (signal?.aborted) return [];
    const jobs = deliver(e, max, signal);
    if (jobs.length === 0 && !closed) await checkLiveness();
    return jobs;
  };

  const client = {
    transport: 'falcon',
    /** Register the receiver of late activations (the supervisor hands them back to the engine). */
    onLateJobs: (handler) => { onLate = handler; },
    /** Issue #680: stream recovery state (consecutive stalls, effective ping timeout). */
    streamHealth: () => ({ stallStreak, persistent: stallStreak >= persistentStalls, pingTimeoutMs: effPingTimeoutMs }),
    async activate(req, signal) {
      if (closed) throw new Error('activate: Falcon stream closed');
      const max = Math.max(1, Math.trunc(Number(req.maxJobsToActivate) || 1));
      sweepIdle(req.type);
      if (streamDead()) await checkLiveness();
      let e;
      try { e = entryFor(req.type, req.lockMs); } catch (err) { if (!closed && streamDead()) await checkLiveness(); throw err; }
      e.lastAsked = now();
      e.state.active += 1;
      try {
        return await activateOn(e, max, req, signal);
      } finally {
        e.state.active -= 1;
        if (e.state.active === 0) emitLate(e.buffer.splice(0), e.lockMs);
      }
    },
    /** Drain: drop every outstanding credit (jobs already pushed run to completion). */
    revokeAll() {
      for (const e of types.values()) revoke(e);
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
    async fail(jobKey, opts = {}, signal) {
      const { leaseToken, ...failOpts } = opts || {};
      const ent = closed ? null : entryOf(jobKey, leaseToken);
      if (!ent || typeof ent.raw.fail !== 'function') return rest.fail(jobKey, opts, signal);
      // Forget the cached job BEFORE the socket call: a caller that gives up on a hung
      // call and retries (a job being handed back) must go over REST, lease-fenced,
      // never back onto the stuck socket.
      forget(jobKey, ent);
      try {
        await ent.raw.fail(failOpts);
      } catch (err) {
        throw settleError('fail', jobKey, err);
      }
    },
    /** Keep only these types' subscriptions; the rest are unsubscribed and their buffers dropped. */
    retainTypes(keep) {
      const set = new Set([...(keep ?? [])].map(String));
      const dropped = [];
      for (const type of [...types.keys()]) if (!set.has(type)) dropped.push(...dropType(type, 'type removed'));
      return dropped;
    },
    /** Drop the cached SDK job of an activation that will not be settled here. */
    releaseJob(jobKey, leaseToken) { const ent = entryOf(jobKey, leaseToken); if (ent) forget(jobKey, ent); },
    close() {
      if (closed) return;
      closed = true;
      if (sweepTimer) clearInterval(sweepTimer);
      for (const e of types.values()) { for (const w of [...e.waiters]) w(); revoke(e); }
      closeStream(stream);
      try { rest.close?.(); } catch { /* best effort */ }
    },
  };
  return client;
}

export { isOutcomeUnknown };

function parseVersion(v) {
  const m = /^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?/.exec(String(v ?? '').trim());
  if (!m) return null;
  return { core: [Number(m[1]), Number(m[2]), Number(m[3])], pre: m[4] ? m[4].split('.') : [] };
}

/** Semver precedence compare; null when either version is unparseable. */
export function compareVersions(a, b) {
  const x = parseVersion(a); const y = parseVersion(b);
  if (!x || !y) return null;
  for (let i = 0; i < 3; i++) if (x.core[i] !== y.core[i]) return x.core[i] < y.core[i] ? -1 : 1;
  if (!x.pre.length || !y.pre.length) return x.pre.length === y.pre.length ? 0 : (x.pre.length ? -1 : 1);
  for (let i = 0; i < Math.max(x.pre.length, y.pre.length); i++) {
    const p = x.pre[i]; const q = y.pre[i];
    if (p === undefined) return -1;
    if (q === undefined) return 1;
    if (p === q) continue;
    const pn = /^\d+$/.test(p); const qn = /^\d+$/.test(q);
    if (pn && qn) return Number(p) < Number(q) ? -1 : 1;
    if (pn !== qn) return pn ? -1 : 1;
    return p < q ? -1 : 1;
  }
  return 0;
}

/**
 * Why `auto` fell back when the stream reports no lease support (issue #696): a c8ctl older than
 * MIN_C8CTL_FOR_FALCON bundles an SDK that cannot detect leased activation on Nano, so blame
 * the host c8ctl, not the engine. An unknown version keeps the engine message.
 */
export function leaseUnsupportedReason(hostC8ctlVersion) {
  if (hostC8ctlVersion && compareVersions(hostC8ctlVersion, MIN_C8CTL_FOR_FALCON) === -1) {
    return `the host c8ctl SDK can't detect leased activation on Nano; upgrade c8ctl to >= ${MIN_C8CTL_FOR_FALCON}`;
  }
  return 'the engine does not support leased activation over Falcon';
}

function settleError(verb, jobKey, err) {
  const out = new Error(`${verb} ${jobKey}: Falcon ${verb} failed: ${err?.message ?? err}`, { cause: err });
  if (isOutcomeUnknown(err)) out.outcomeUnknown = true;
  return out;
}

/**
 * The first c8ctl release whose bundled SDK (@camunda8/orchestration-cluster-api
 * 11.0.0-alpha.60) detects leased activation on Nano from `nano.falconPath`
 * (camunda/c8ctl#1564; `openJobStream` itself arrived in alpha.104, but without lease
 * detection, issue #696). From this version on, `auto` uses Falcon on a Nano engine; mirrored by `c8ctl.minVersion` in package.json.
 */
export const MIN_C8CTL_FOR_FALCON = '4.8.0-alpha.118';

/**
 * Choose the engine client for `mode` (`rest` | `auto` | `falcon`), like the SDK's
 * `CAMUNDA_WORKER_TRANSPORT`. Returns `{ client, transport, reason? }`; `transport` is the one
 * actually in use (`rest` or `falcon`). `auto` falls back to REST (with a reason) when the
 * host SDK has no `openJobStream`, the engine offers no Falcon endpoint, the WebSocket cannot
 * connect, or the server does not support leased activation; `falcon` throws instead.
 * @param {{ mode?: string, camunda?: Partial<import('../types/c8ctl-sdk.ts').CamundaClient> | null,
 *   rest?: any, worker?: string, connectTimeoutMs?: number, hostC8ctlVersion?: string,
 *   logger?: any }} [opts]
 */
export async function selectEngineTransport({ mode = 'auto', camunda, rest, worker, connectTimeoutMs, hostC8ctlVersion, logger } = {}) {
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
    return fallback(leaseUnsupportedReason(hostC8ctlVersion === undefined ? probeHostSdkInfo().cliVersion : hostC8ctlVersion));
  }
  const reopen = async () => {
    const next = await camunda.openJobStream(Number(connectTimeoutMs) > 0 ? { connectTimeoutMs: Number(connectTimeoutMs) } : undefined);
    if (!next || next.transport !== 'falcon' || !next.leaseSupported) {
      try { next?.close?.(); } catch { /* ignore */ }
      throw new Error('reopened stream is not a leased Falcon stream');
    }
    return next;
  };
  return { client: createFalconEngineClient({ stream, rest, worker, reopen, logger }), transport: 'falcon' };
}
