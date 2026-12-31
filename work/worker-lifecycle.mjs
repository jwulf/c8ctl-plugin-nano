// Relay close reason, worker teardown/drain/exit timeouts and the stop lifecycle. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { PRE_ABORT_CHECKPOINT_MS, PRE_ABORT_HOOK_MS } from '../lib/paths.mjs';

// Decide the agentic/transcript relay's close reason (normal / job-killed / error)
// for a finished job. Pure + exported so the close-reason contract is unit-tested
// without spinning a full worker job. `error` must cover ANY hard finalization
// failure: a killed run (`job-killed` takes precedence), a run that did not
// complete, a failed harness result, OR a stranded-work finalize — the latter is
// keyed off `pushFailed`, NOT `pushError`, because the branch-mismatch and
// incomplete-scan paths set `pushFailed` (with `branchMismatch`/`scanError`)
// WITHOUT attempting a push, so `pushError` is absent yet the work is preserved and
// the loud error is logged (#229 relay close-reason).
export function computeRelayCloseReason(result, runCompleted, gitResult) {
  if (result?.aborted) return 'job-killed';
  if (!runCompleted || (result && result.ok === false) || gitResult?.pushFailed || gitResult?.pushError) return 'error';
  return 'normal';
}

// #305: derive the harness PROVIDER timeout from the worker idle-kill budget.
// The worker idle-kills a silent harness after `idleTimeoutMs`; if the harness's
// own provider (LLM request) stall timeout is >= that budget, a hung model request
// kills the WHOLE run instead of being retried inside the harness. We hand the
// harness `NANO_CODER_PROVIDER_TIMEOUT_SECS = floor(idleMs/1000/2)` so a stalled
// request always times out (and can retry) well inside the idle window. Returns
// null when there is no idle kill (<= 0 / non-finite) or the budget is too small
// to express a whole-second timeout strictly below it. Invariant (tested):
// `secs * 1000 < idleTimeoutMs` whenever non-null.
// Issue #328: the worker's runtime interrupt (`SupervisorFiber.interrupt`) can
// hang forever when an uninterruptible region is stuck (e.g. a fetch with no
// timeout to an unreachable ingress). Bound every teardown so a graceful drain
// (or a force abort) always exits instead of sitting in `stopping` for hours.
export const WORKER_TEARDOWN_TIMEOUT_ENV = 'NANO_WORKER_TEARDOWN_TIMEOUT_MS';
export const DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS = 30_000;
export function workerTeardownTimeoutMs(env = process.env) {
  const n = Number.parseInt(env?.[WORKER_TEARDOWN_TIMEOUT_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS;
}
// #339: bound how long a drain may wait on an in-flight count the worker itself
// no longer backs with a running job (a leaked registry counter).
export const WORKER_DRAIN_STUCK_ENV = 'NANO_WORKER_DRAIN_STUCK_MS';
export const DEFAULT_WORKER_DRAIN_STUCK_MS = 60_000;
export function workerDrainStuckMs(env = process.env) {
  const n = Number.parseInt(env?.[WORKER_DRAIN_STUCK_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_WORKER_DRAIN_STUCK_MS;
}
// #339: after the worker lifecycle has ended, a leftover handle (a socket, an
// un-cleared interval, a producer flush timer) can keep the event loop alive so
// a drained worker never exits. Arm an UNREF'D timer: a process whose loop
// empties naturally exits first and never sees it; one that is still alive
// after `ms` logs what is holding the loop open and force-exits.
export const WORKER_EXIT_BACKSTOP_ENV = 'NANO_WORKER_EXIT_BACKSTOP_MS';
export const DEFAULT_WORKER_EXIT_BACKSTOP_MS = 10_000;
export function workerExitBackstopMs(env = process.env) {
  const n = Number.parseInt(env?.[WORKER_EXIT_BACKSTOP_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_WORKER_EXIT_BACKSTOP_MS;
}
export function describeOpenHandles(proc = process) {
  try {
    if (typeof proc.getActiveResourcesInfo !== 'function') return 'unknown';
    const counts = {};
    for (const r of proc.getActiveResourcesInfo()) counts[r] = (counts[r] || 0) + 1;
    const parts = Object.entries(counts).map(([k, v]) => `${k}×${v}`);
    return parts.length ? parts.join(', ') : 'none';
  } catch { return 'unknown'; }
}
export function armWorkerExitBackstop({
  ms = DEFAULT_WORKER_EXIT_BACKSTOP_MS, logger = console,
  exitProcess = (code) => process.exit(code), describe = () => describeOpenHandles(),
  setTimer = (fn, t) => setTimeout(fn, t),
} = {}) {
  const t = setTimer(() => {
    logger.warn(`worker lifecycle ended ${ms}ms ago but the process is still alive — open handles: ${describe()}; forcing exit (issue #339; tune ${WORKER_EXIT_BACKSTOP_ENV}).`);
    exitProcess(process.exitCode ?? 0);
  }, ms);
  try { t?.unref?.(); } catch { /* best effort */ }
  return t;
}

// Race `promise` against `ms`. Resolves `{ timedOut:false, error? }` when the
// promise settles (rejections are captured, never thrown) or `{ timedOut:true }`
// at the deadline. The timer is cleared on settle so it never holds the loop.
// An optional AbortSignal cancels the deadline early (resolves
// `{ timedOut:false, cancelled:true }` and clears the timer) so an abandoned
// race never keeps the event loop alive.
export function raceTeardown(promise, ms, signal) {
  return new Promise((resolve) => {
    let done = false;
    const timer = setTimeout(() => { if (!done) { done = true; resolve({ timedOut: true }); } }, ms);
    const cancel = () => { if (!done) { done = true; clearTimeout(timer); resolve({ timedOut: false, cancelled: true }); } };
    if (signal) { if (signal.aborted) cancel(); else signal.addEventListener('abort', cancel, { once: true }); }
    Promise.resolve(promise).then(
      () => { if (!done) { done = true; clearTimeout(timer); resolve({ timedOut: false }); } },
      (error) => { if (!done) { done = true; clearTimeout(timer); resolve({ timedOut: false, error }); } },
    );
  });
}

// #814: how long a force stop waits for the engine to answer its yields. Below
// STOP_GRACE_MS, so the wait fits in the supervisor's window before SIGKILL.
export const WORKER_YIELD_TIMEOUT_MS = 5_000;

/**
 * Give every in-flight job back to the engine, all at once, and wait (bounded) for the answers.
 * At the deadline the request is cancelled through the signal passed to `fail`, so it cannot keep the
 * process alive; nothing else is stopped (a recovery checkpoint may still be running). Never throws.
 * @param {Array<{ jobKey: string }>} jobs
 * @param {(job: any, signal: AbortSignal) => Promise<unknown>} fail
 * @param {{ logger?: any, timeoutMs?: number }} [opts]
 */
export async function yieldJobs(jobs, fail, { logger = console, timeoutMs = WORKER_YIELD_TIMEOUT_MS } = {}) {
  await Promise.all(jobs.map(async (job) => {
    const cancel = new AbortController();
    const r = await raceTeardown(Promise.resolve().then(() => fail(job, cancel.signal)), timeoutMs);
    if (r.timedOut) {
      cancel.abort();
      logger.warn(`  yield of job ${job.jobKey} not confirmed (no answer from the engine within ${timeoutMs}ms); if the engine did not receive it, its lock will lapse and the broker will reclaim it.`);
    } else if (r.error) {
      logger.warn(`  could not yield job ${job.jobKey} (${r.error?.message || r.error}); its lock will lapse and the broker will reclaim it.`);
    } else logger.info(`  yielded job ${job.jobKey} for immediate retry.`);
  }));
}

export async function flushCheckpointersBeforeAbort(checkpointers, { timeoutMs = PRE_ABORT_CHECKPOINT_MS } = {}) {
  return Promise.all((Array.isArray(checkpointers) ? checkpointers : []).map(async (cp) => {
    try { return await cp.flush('pre-abort', { timeoutMs }); } catch { return null; }
  }));
}

// #328: the worker's stop-signal state machine, extracted so its escalation
// rules are testable. SIGUSR2 → gracefulDrain; SIGTERM/SIGINT → forceAbort. A
// stop signal arriving while ANY teardown (graceful OR a force abort) is stuck
// on a non-settling runtime interrupt exits immediately and arms the process
// exit backstop, instead of being ignored until the teardown timeout.
/**
 * @param {Record<string, any>} [opts]
 */
export function createWorkerStopLifecycle({
  logger = console, teardownMs = DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS, interrupt,
  inFlightCount = () => 0, onDrainStart = () => {}, onDrainIdle = () => {}, onTeardownStart = () => {},
  onCleanTeardown = () => {}, onAbortStart = () => [], yieldInflight = async () => {},
  beforeAbort = async () => {}, beforeAbortMs = PRE_ABORT_HOOK_MS, snapshotInflight = null,
  // `yieldInflight` bounds its own requests; this bounds the call itself (#814).
  yieldMs = WORKER_YIELD_TIMEOUT_MS + 1_000,
  onExit = () => {}, pollMs = 200, backstopMs = 2_000,
  exitProcess = (code) => process.exit(code),
  // #339: the worker-LOCAL in-flight count (the jobs this process is actually
  // running). `inFlightCount` reads the runtime registry; if that counter leaks
  // (never decremented for a settled job) a drain would wait forever. When the
  // registry still reports work but the local set has been EMPTY for
  // `drainStuckMs`, the drain proceeds to teardown (logged). null = no guard.
  localInFlightCount = null, drainStuckMs = DEFAULT_WORKER_DRAIN_STUCK_MS,
  now = () => Date.now(),
} = {}) {
  let quiescing = false;
  let aborting = false;
  let finished = false; // a teardown STARTED
  let exited = false;   // onExit actually ran
  let backstopArmed = false;
  // Cancels any pending teardown deadline once we exit, so an abandoned
  // interrupt's timer can't hold the event loop open.
  const raceAbort = new AbortController();
  // After a timed-out/abandoned interrupt the stuck fiber (and its sockets) can
  // keep the event loop alive. Force the process out shortly after, unref'd so a
  // loop that drains naturally wins.
  const forceProcessExitSoon = () => {
    if (backstopArmed) return;
    backstopArmed = true;
    try { setTimeout(() => exitProcess(process.exitCode ?? 0), backstopMs).unref(); } catch { /* best effort */ }
  };
  // The ONLY place that arms the forced exit, and only after `onExit`: a deadline that runs any
  // earlier can end the process before the yields and the orphan sweep are done (#814).
  let forceExit = false;
  const exitNow = () => {
    if (exited) return;
    exited = true;
    raceAbort.abort();
    try { onExit(); } finally { if (forceExit) forceProcessExitSoon(); }
  };
  const interruptRuntime = async (what) => {
    const r = await raceTeardown(Promise.resolve().then(() => interrupt()), teardownMs, raceAbort.signal);
    if (r.timedOut) {
      logger.warn(`${what}: runtime interrupt did not complete within ${teardownMs}ms (a stuck in-flight call?) — exiting anyway (issue #328; tune ${WORKER_TEARDOWN_TIMEOUT_ENV}).`);
      forceExit = true;
    }
    return r;
  };
  const teardownAndExit = async (signal) => {
    if (finished) return;
    finished = true;
    try { onTeardownStart(signal); } catch { /* best effort */ }
    const r = await interruptRuntime('graceful stop');
    if (exited) return; // a stop signal escalated the stuck teardown and already exited
    if (r.error) logger.warn(`supervisor shutdown error — runtime loop may not have shut down cleanly: ${r.error?.message || r.error}`);
    else if (!r.timedOut) logger.info('Worker stopped.');
    try { onCleanTeardown(); } catch { /* best effort */ }
    if (r.timedOut) logger.info('Worker stopped (teardown timed out).');
    exitNow();
  };
  const forceAbort = async (signal) => {
    if (exited) return;
    if (aborting || finished) {
      // A teardown is already under way but its interrupt is stuck — honour the
      // repeated signal instead of ignoring it (persistent handlers mean the
      // signal's default terminate action no longer applies).
      logger.warn(`Received ${signal} during a stuck ${aborting ? 'force abort' : 'graceful teardown'} — exiting now.`);
      forceExit = true;
      exitNow();
      return;
    }
    aborting = true;
    logger.info(`Received ${signal} — aborting in-flight work and stopping worker...`);
    let inflight = [];
    try { inflight = onAbortStart(signal) || []; } catch { /* best effort */ }
    // #351: bounded pre-abort hook (WIP checkpoint push) before the interrupt.
    try { await raceTeardown(Promise.resolve().then(() => beforeAbort(signal)), beforeAbortMs, raceAbort.signal); } catch { /* best effort */ }
    if (exited) return;
    // #351 review: re-capture the in-flight set (and lease tokens) right before
    // the interrupt — a job admitted during the pre-abort wait must be yielded too.
    if (typeof snapshotInflight === 'function') {
      try { inflight = snapshotInflight(signal) || inflight; } catch { /* keep the first snapshot */ }
    }
    const r = await interruptRuntime('force abort');
    if (exited) return;
    if (r.error) logger.warn(`supervisor abort error — runtime loop may not have shut down cleanly: ${r.error?.message || r.error}`);
    await raceTeardown(Promise.resolve().then(() => yieldInflight(inflight, signal)), yieldMs, raceAbort.signal);
    finished = true;
    if (exited) return;
    logger.info('Worker stopped.');
    exitNow();
  };
  const gracefulDrain = async (signal) => {
    if (quiescing || aborting || finished) return;
    quiescing = true;
    try { onDrainStart(signal); } catch { /* best effort */ }
    logger.info(`Received ${signal} — draining: polling stopped; waiting on ${inFlightCount()} in-flight job(s) to finish (send SIGTERM to abort).`);
    // Wait INDEFINITELY for in-flight work — a force abort is the only escape.
    let localIdleSince = null;
    const tick = async () => {
      if (aborting || finished || exited) return;
      const n = inFlightCount();
      // #339 review: republish the idle ack once the drain observes zero claims —
      // a job that ended mid-drain published BEFORE its registry slot was freed.
      if (n <= 0) { try { onDrainIdle(signal); } catch { /* best effort */ } await teardownAndExit(signal); return; }
      if (typeof localInFlightCount === 'function' && drainStuckMs > 0) {
        let local = 1;
        try { local = Number(localInFlightCount()); } catch { local = 1; }
        if (local <= 0) {
          if (localIdleSince == null) localIdleSince = now();
          else if (now() - localIdleSince >= drainStuckMs) {
            logger.warn(`drain: runtime still reports ${n} in-flight job(s) but this worker has run none for ${drainStuckMs}ms — treating the count as leaked and stopping (issue #339; tune ${WORKER_DRAIN_STUCK_ENV}).`);
            await teardownAndExit(signal);
            return;
          }
        } else localIdleSince = null;
      }
      setTimeout(tick, pollMs);
    };
    setTimeout(tick, pollMs);
  };
  return {
    forceAbort, gracefulDrain, inFlightCount,
    get state() { return { quiescing, aborting, finished, exited, backstopArmed }; },
  };
}
