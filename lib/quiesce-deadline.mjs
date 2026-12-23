// Issue #342 review: the successor's quiesce deadline is progress-based. One
// budget covers ONE admitted worker stop, but the predecessor's admitted queue
// can hold more (a `restart all` stops busy workers one after another, and
// several mutations may be queued). The predecessor streams a progress frame
// each time an admitted worker stop or mutation completes; every such frame
// re-arms the deadline to a full budget from now, so the handoff only times
// out when the predecessor makes NO progress for a whole budget. Admission is
// latched before the wait, so the queue is finite and the wait terminates.
export function createQuiesceDeadline({ budgetMs, now = Date.now } = {}) {
  if (!Number.isFinite(budgetMs) || budgetMs < 0) throw new TypeError('budgetMs must be a non-negative number');
  let deadline = now() + budgetMs;
  return {
    progress() { deadline = Math.max(deadline, now() + budgetMs); return deadline; },
    remainingMs() { return Math.max(0, deadline - now()); },
    expired() { return now() > deadline; },
    get deadline() { return deadline; },
  };
}
