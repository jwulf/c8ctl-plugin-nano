import { readFileSync, renameSync, writeFileSync, unlinkSync } from 'node:fs';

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

// #342 review: the CLI waiter (`nano supervisor upgrade`) cannot see the
// predecessor's progress frames — only the successor holds that connection. The
// successor records each re-arm in a small marker file keyed by its pid; the CLI
// re-arms its own deadline whenever that marker advances, so a long sequence of
// admitted busy-worker stops is not reported as a failed upgrade. The successor
// also records progress of the phases after the quiesce (worker markers, watchdog
// retarget acks), which re-arm their own budgets the same way (issue #768).

export function writeQuiesceProgress(file, { successorPid, at = Date.now() } = {}) {
  try {
    const tmp = `${file}.${process.pid}.tmp`;
    writeFileSync(tmp, JSON.stringify({ successorPid, at }), { mode: 0o600 });
    renameSync(tmp, file);
    return true;
  } catch { return false; }
}

export function readQuiesceProgress(file) {
  try {
    const v = JSON.parse(readFileSync(file, 'utf8'));
    if (!v || !Number.isInteger(v.successorPid) || !Number.isFinite(v.at)) return null;
    return v;
  } catch { return null; }
}

/** Remove the marker; with `successorPid`, only when it belongs to that successor. */
export function clearQuiesceProgress(file, { successorPid = null } = {}) {
  if (successorPid != null && readQuiesceProgress(file)?.successorPid !== successorPid) return;
  try { unlinkSync(file); } catch { /* absent */ }
}

// Re-arms `deadline` when the marker for `successorPid` advanced past `lastAt`.
// Markers for another successor are ignored. Returns the new `lastAt`.
export function trackQuiesceProgress(deadline, marker, successorPid, lastAt) {
  if (!marker || marker.successorPid !== successorPid || !(marker.at > lastAt)) return lastAt;
  deadline.progress();
  return marker.at;
}

/**
 * Issue #768: the attach console's wait after Ctrl-C detached it from an upgrade.
 * The handoff goes on in the background, so this waits for its end and gives up
 * only after `budgetMs` without progress recorded by the successor. Resolves with
 * why it ended: 'retired' (the old daemon is gone), 'successor-gone' (the old
 * daemon rolls back), 'cancelled' (`cancelled()` turned true) or 'expired'.
 */
export async function awaitDetachedHandoff({
  oldPid, successorPid, progressFile, budgetMs, isAlive, cancelled = () => false, pollMs = 200,
  now = Date.now, sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
}) {
  const deadline = createQuiesceDeadline({ budgetMs, now });
  let lastAt = now();
  for (;;) {
    if (cancelled()) return 'cancelled';
    if (!isAlive(oldPid)) return 'retired';
    if (!isAlive(successorPid)) return 'successor-gone';
    lastAt = trackQuiesceProgress(deadline, readQuiesceProgress(progressFile), successorPid, lastAt);
    if (deadline.expired()) return 'expired';
    await sleep(pollMs);
  }
}
