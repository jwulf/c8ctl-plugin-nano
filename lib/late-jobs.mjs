// Jobs an engine client activated but no poll took in time (issue #797): the poll was interrupted
// before its answer came, and the type had no free slot since. They go to the registered handler (the
// supervisor parks them: renewed, aged, promoted or handed back). Without one they are handed back
// here, retries preserved, so another worker can take them before the lock lapses.

/** @param {(jobKey: string, opts: Record<string, any>) => Promise<any>} fail lease-fenced job failure */
export function createLateJobs(fail) {
  /** @type {null | ((jobs: any[], lockRemainingMs: number) => void)} */
  let handler = null;
  return {
    /** @param {null | ((jobs: any[], lockRemainingMs: number) => void)} fn */
    setHandler: (fn) => { handler = typeof fn === 'function' ? fn : null; },
    /** @param {any[]} jobs @param {number} lockRemainingMs */
    emit(jobs, lockRemainingMs) {
      const live = jobs.filter((job) => job?.jobKey);
      if (live.length === 0) return;
      if (handler) {
        try {
          return handler(live, lockRemainingMs);
        } catch { /* called from a timer: never crash the worker; hand back instead */ }
      }
      for (const job of live) {
        Promise.resolve(
          fail(job.jobKey, {
            retries: Math.max(1, Number(job.retries) || 1),
            errorMessage: 'job returned to the queue, not started: no free slot for its type',
            leaseToken: job.leaseToken,
          }),
        ).catch(() => {}); // best effort: the lock then lapses
      }
    },
  };
}
