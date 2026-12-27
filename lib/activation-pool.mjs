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
 * @param {object} opts
 * @param {(req: object) => Promise<any[]>} opts.issue one real activation request
 * @param {() => number} [opts.now]
 * @param {number} [opts.stashHeadroom] fraction of `lockMs` a stashed batch may age before it is dropped (default 0.5)
 * @param {(type: string, jobs: any[], lockRemainingMs: number) => void} [opts.onStale] receives a stashed batch
 *   no poll took in time, so the owner can keep or hand back its leases instead of leaving them locked until they lapse
 *   (issue #797: a capacity-gated type may not poll again for the whole run of another job)
 */
export function createActivationPool({ issue, now = () => Date.now(), stashHeadroom = 0.5, onStale } = {}) {
  if (typeof issue !== "function") throw new TypeError("createActivationPool: issue must be a function");
  /** @type {Map<string, { promise: Promise<any>, waiter: null | { resolve: Function, reject: Function } }>} */
  const inflight = new Map();
  /** @type {Map<string, { jobs: any[], at: number, lockMs: number }>} */
  const stash = new Map();
  let closed = false;
  const stats = { issued: 0, adopted: 0, stashed: 0, fromStash: 0, droppedStale: 0, restored: 0 };

  function maxAgeOf(s) {
    return (Number(s.lockMs) > 0 ? Number(s.lockMs) : 0) * stashHeadroom;
  }

  function expired(s) {
    return now() - s.at > maxAgeOf(s);
  }

  /** Drop every expired batch, whatever its type: a type no longer polled must not retain jobs. */
  function sweep() {
    for (const [type, s] of stash) {
      if (expired(s)) {
        stash.delete(type);
        if (s.timer) clearTimeout(s.timer);
        stats.droppedStale += s.jobs.length;
        if (typeof onStale === "function") {
          try {
            onStale(type, s.jobs, Number(s.lockMs) - (now() - s.at));
          } catch {
            // best-effort: the leases then lapse, as before
          }
        }
      }
    }
  }

  function putStash(type, jobs, at, lockMs, front = false) {
    const prev = stash.get(type);
    if (prev?.timer) clearTimeout(prev.timer);
    const merged = prev ? (front ? [...jobs, ...prev.jobs] : [...prev.jobs, ...jobs]) : jobs;
    const entry = { jobs: merged, at: prev ? Math.min(prev.at, at) : at, lockMs, timer: null };
    // An unref'd expiry timer evicts the batch even if its type is never polled again.
    const delay = Math.max(0, entry.at + maxAgeOf(entry) - now()) + 1;
    entry.timer = setTimeout(sweep, delay);
    entry.timer.unref?.();
    stash.set(type, entry);
  }

  function takeStash(type) {
    sweep();
    const s = stash.get(type);
    if (!s) return null;
    stash.delete(type);
    if (s.timer) clearTimeout(s.timer);
    stats.fromStash += 1;
    return s;
  }

  /**
   * Hand `jobs` to a caller. A race resolves several branches in the same tick and then
   * interrupts the losers (aborting their signal); a batch delivered to a loser that is
   * interrupted right after would be dropped, so it goes back to the stash instead.
   */
  function handOut(type, jobs, signal, at, lockMs, resolve, max) {
    // Never hand a caller more than ITS maxJobsToActivate: a batch issued for a larger
    // request (adopted, or stashed) keeps the surplus in the stash with its original age.
    const cap = Number.isInteger(max) && max >= 0 ? max : Infinity;
    if (Array.isArray(jobs) && jobs.length > cap) {
      putStash(type, jobs.slice(cap), at, lockMs, true);
      jobs = jobs.slice(0, cap);
    }
    resolve(jobs);
    if (!signal || !Array.isArray(jobs) || jobs.length === 0) return;
    const delivered = jobs;
    const onAbort = () => {
      clearTimeout(t);
      stats.restored += 1;
      putStash(type, delivered, at, lockMs, true);
    };
    const t = setTimeout(() => signal.removeEventListener("abort", onAbort), 0);
    signal.addEventListener("abort", onAbort, { once: true });
  }

  function start(req) {
    const entry = { promise: null, waiter: null, controller: new AbortController() };
    stats.issued += 1;
    entry.promise = Promise.resolve()
      .then(() => issue(req, entry.controller.signal))
      .then(
        (jobs) => {
          if (inflight.get(req.type) === entry) inflight.delete(req.type);
          if (entry.waiter) entry.waiter.resolve(jobs, now(), req.lockMs);
          else if (closed) return; // shut down: nobody will take a stash
          else if (Array.isArray(jobs) && jobs.length > 0) {
            stats.stashed += 1;
            putStash(req.type, jobs, now(), req.lockMs);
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
      // Reject an already-interrupted caller BEFORE touching the stash, so the batch stays
      // for a live poll.
      if (closed || signal?.aborted) return Promise.reject(abortError());
      const ready = takeStash(req.type);
      if (ready) return new Promise((resolve) => handOut(req.type, ready.jobs, signal, ready.at, ready.lockMs, resolve, req.maxJobsToActivate));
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
          resolve: (v, at, lockMs) => {
            signal?.removeEventListener("abort", onAbort);
            handOut(req.type, v, signal, at, lockMs, resolve, req.maxJobsToActivate);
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
     * its waiter, and drop every stashed batch with its expiry timer, so nothing the
     * pool owns can keep the event loop alive. Idempotent; later `activate`s reject.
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
      for (const [type, s] of stash) {
        stash.delete(type);
        if (s.timer) clearTimeout(s.timer);
      }
    },
    /** Number of requests currently on the wire. */
    inFlight: () => inflight.size,
    stats: () => ({ ...stats, inFlight: inflight.size }),
  };
}
