/**
 * Connection-preserving activation pool (issue #551, nano-bpm#3170).
 *
 * The supervisor races one long-poll per serviceable job type (`raceAll`) and
 * interrupts the K-1 losers every round. Cancelling an in-flight undici request
 * DESTROYS its socket instead of returning it to the keep-alive pool, so every
 * round used to cost about K-1 fresh TCP connections — with `--auto` (K ≈ 30+)
 * against a sub-millisecond local gateway that drained the ephemeral port range
 * (16k sockets in TIME_WAIT, then `EADDRNOTAVAIL`).
 *
 * This pool sits between the race and the wire. An interruption (the caller's
 * `signal`) only DETACHES the caller; the underlying long-poll is never aborted.
 * It finishes normally (its socket goes back to the pool), and:
 *   - the next `activate` of the SAME type ADOPTS the still-running request
 *     instead of opening another one, so there is at most ONE request per type in
 *     flight per worker — sockets stay bounded by K, independent of round count;
 *   - a batch no caller is waiting for goes to `onLate` the moment it arrives (issue #797);
 *     the pool never keeps a job: the supervisor hands it back to the engine.
 * A hung request is still bounded by the issuer's own abort budget.
 *
 * Pure JS, no imports: `issue(req, signal)` performs one real activation and
 * resolves to the mapped job array; `signal` is the pool's own per-request abort,
 * fired only by `close()` (worker shutdown), so a detached request can never keep
 * the process alive past teardown.
 */

function abortError() {
  const err = new Error("activation interrupted");
  err.name = "AbortError";
  return err;
}

/**
 * A race resolves several callers in the same tick and then interrupts the losers. Jobs handed to a caller
 * whose signal aborts within that tick never reached it: call `onLost` for them.
 */
export function onLostDelivery(jobs, signal, onLost) {
  if (!signal || !Array.isArray(jobs) || jobs.length === 0) return;
  const onAbort = () => {
    clearTimeout(t);
    onLost();
  };
  const t = setTimeout(() => signal.removeEventListener("abort", onAbort), 0);
  signal.addEventListener("abort", onAbort, { once: true });
}

/**
 * @param {object} opts
 * @param {(req: object) => Promise<any[]>} opts.issue one real activation request
 * @param {(jobs: any[], lockRemainingMs: number) => void} [opts.onLate] receives every job no caller will get:
 *   the answer of a detached request, a surplus over the caller's `maxJobsToActivate`, a batch whose caller was
 *   interrupted before it could take it
 */
export function createActivationPool({ issue, onLate = () => {} }) {
  if (typeof issue !== "function") throw new TypeError("createActivationPool: issue must be a function");
  /** @type {Map<string, { promise: Promise<any>, waiter: null | { resolve: Function, reject: Function }, controller: AbortController }>} */
  const inflight = new Map();
  let closed = false;
  const stats = { issued: 0, adopted: 0, late: 0 };

  function emitLate(jobs, lockMs) {
    // Also after `close()`: a job that still made it here has no slot, so it goes back too.
    if (!Array.isArray(jobs) || jobs.length === 0) return;
    stats.late += jobs.length;
    onLate(jobs, Number(lockMs) || 0);
  }

  /** Hand `jobs` to a caller, never more than ITS maxJobsToActivate (an adopted request may have asked for more). */
  function handOut(jobs, signal, lockMs, resolve, max) {
    if (Array.isArray(jobs) && Number.isInteger(max) && max >= 0 && jobs.length > max) {
      emitLate(jobs.slice(max), lockMs);
      jobs = jobs.slice(0, max);
    }
    resolve(jobs);
    onLostDelivery(jobs, signal, () => emitLate(jobs, lockMs));
  }

  function start(req) {
    const entry = { promise: null, waiter: null, controller: new AbortController() };
    stats.issued += 1;
    entry.promise = Promise.resolve()
      .then(() => issue(req, entry.controller.signal))
      .then(
        (jobs) => {
          if (inflight.get(req.type) === entry) inflight.delete(req.type);
          if (entry.waiter) entry.waiter.resolve(jobs, req.lockMs);
          else emitLate(jobs, req.lockMs);
        },
        (err) => {
          if (inflight.get(req.type) === entry) inflight.delete(req.type);
          // A detached failure is dropped: the next poll issues a fresh request.
          if (entry.waiter) entry.waiter.reject(err);
        },
      );
    inflight.set(req.type, entry);
    return entry;
  }

  return {
    /** Activate one type; `signal` detaches the caller without cancelling the request. */
    activate(req, signal) {
      if (closed || signal?.aborted) return Promise.reject(abortError());
      let entry = inflight.get(req.type);
      if (entry) stats.adopted += 1;
      else entry = start(req);
      return new Promise((resolve, reject) => {
        if (entry.waiter) entry.waiter.reject(abortError()); // one waiter per type
        const onAbort = () => {
          if (entry.waiter === waiter) entry.waiter = null;
          reject(abortError());
        };
        const waiter = {
          resolve: (v, lockMs) => {
            signal?.removeEventListener("abort", onAbort);
            handOut(v, signal, lockMs, resolve, req.maxJobsToActivate);
          },
          reject: (e) => {
            signal?.removeEventListener("abort", onAbort);
            reject(e);
          },
        };
        entry.waiter = waiter;
        signal?.addEventListener("abort", onAbort, { once: true });
      });
    },
    /**
     * Worker shutdown: abort every request still on the wire (detached or not), reject
     * its waiter, so nothing the pool owns can keep the event loop alive. Idempotent; later `activate`s reject.
     */
    close() {
      closed = true;
      for (const [type, entry] of inflight) {
        inflight.delete(type);
        const w = entry.waiter;
        entry.waiter = null;
        entry.controller.abort();
        if (w) w.reject(abortError());
      }
    },
    /** Number of requests currently on the wire. */
    inFlight: () => inflight.size,
    stats: () => ({ ...stats, inFlight: inflight.size }),
  };
}
