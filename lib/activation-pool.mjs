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
 *   - a detached request that comes back with jobs STASHES them, and the next
 *     `activate` of that type gets them at once (while their initial lock still
 *     has headroom), instead of the leases lapsing.
 * A hung request is still bounded by the issuer's own abort budget.
 *
 * Pure JS, no imports: `issue(req)` performs one real activation and resolves to
 * the mapped job array.
 */

function abortError() {
  const err = new Error("activation interrupted");
  err.name = "AbortError";
  return err;
}

/**
 * @param {object} opts
 * @param {(req: object) => Promise<any[]>} opts.issue one real activation request
 * @param {() => number} [opts.now]
 * @param {number} [opts.stashHeadroom] fraction of `lockMs` a stashed batch may age before it is dropped (default 0.5)
 */
export function createActivationPool({ issue, now = () => Date.now(), stashHeadroom = 0.5 } = {}) {
  if (typeof issue !== "function") throw new TypeError("createActivationPool: issue must be a function");
  /** @type {Map<string, { promise: Promise<any>, waiter: null | { resolve: Function, reject: Function } }>} */
  const inflight = new Map();
  /** @type {Map<string, { jobs: any[], at: number, lockMs: number }>} */
  const stash = new Map();
  const stats = { issued: 0, adopted: 0, stashed: 0, fromStash: 0, droppedStale: 0 };

  function takeStash(type) {
    const s = stash.get(type);
    if (!s) return null;
    stash.delete(type);
    const maxAge = (Number(s.lockMs) > 0 ? Number(s.lockMs) : 0) * stashHeadroom;
    if (now() - s.at > maxAge) {
      stats.droppedStale += s.jobs.length;
      return null;
    }
    stats.fromStash += 1;
    return s.jobs;
  }

  function start(req) {
    const entry = { promise: null, waiter: null };
    stats.issued += 1;
    entry.promise = Promise.resolve()
      .then(() => issue(req))
      .then(
        (jobs) => {
          if (inflight.get(req.type) === entry) inflight.delete(req.type);
          if (entry.waiter) entry.waiter.resolve(jobs);
          else if (Array.isArray(jobs) && jobs.length > 0) {
            stats.stashed += 1;
            const prev = stash.get(req.type);
            stash.set(req.type, { jobs: prev ? [...prev.jobs, ...jobs] : jobs, at: now(), lockMs: req.lockMs });
          }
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
      const ready = takeStash(req.type);
      if (ready) return Promise.resolve(ready);
      if (signal?.aborted) return Promise.reject(abortError());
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
          resolve: (v) => {
            signal?.removeEventListener("abort", onAbort);
            resolve(v);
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
    /** Number of requests currently on the wire. */
    inFlight: () => inflight.size,
    stats: () => ({ ...stats, inFlight: inflight.size }),
  };
}
