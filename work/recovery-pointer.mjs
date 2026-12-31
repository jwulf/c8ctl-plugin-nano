// @ts-check
// The process-scoped `resumeFromCheckpoint` pointer write of the force-stop recovery
// path (issue #296). Moved out of work/work-command.mjs so its SDK calls are
// type-checked against the SDK's own signatures (issue #686, `npm run typecheck:worker`).

import { checkpointRef, recoveredCheckpointRef } from '../agent-checkpoint.mjs';

/** @typedef {import('../types/c8ctl-sdk.ts').CamundaClient} CamundaClient */
/** @typedef {{ jobKey?: string, processInstanceKey: string | number, elementInstanceKey?: string | number, elementId?: string | null, variables?: any }} PointerJob */

/** The recovery signal fired while the slot lookup was pending. */
class RecoveryAborted extends Error {}

const pointerRef = (v) => (typeof v === 'string' ? v : (v && typeof v === 'object' && typeof v.ref === 'string' ? v.ref : null));

/**
 * The ref in the `resumeFromCheckpoint` slot when a NEWER activation wrote it, else null.
 * Not newer: this run's own WIP and recovery refs (the abort flush writes the WIP one just
 * before the recovery one), and the ref the slot already held when this job was activated.
 * Best effort: a failed read answers null (fail open). Throws when `signal` fires.
 *
 * @param {{ camunda: Partial<Pick<CamundaClient, 'searchVariables'>>, job: PointerJob, signal: AbortSignal }} opts
 * @returns {Promise<string | null>}
 */
async function findNewerPointer({ camunda, job, signal }) {
  if (typeof camunda?.searchVariables !== 'function') return null;
  try {
    if (signal?.aborted) throw new RecoveryAborted();
    const lookup = camunda.searchVariables(
      // scopeKey: the engine key as a string (the SDK brands it; the injected client
      // takes the plain string at runtime).
      { filter: { name: 'resumeFromCheckpoint', scopeKey: /** @type {import('../types/c8ctl-sdk.ts').ProcessInstanceKey} */ (String(job.processInstanceKey)) }, truncateValues: false },
      // The SDK has no per-call `signal`; the consistency wait honours `abortSignal`.
      { consistency: { waitUpToMs: 0, abortSignal: signal } },
    );
    // Race the lookup against the signal: a pending lookup must not hold force-stop
    // cleanup past the deadline. Cancel it (CancelablePromise) on abort.
    let onLookupAbort = null;
    const found = await Promise.race([
      Promise.resolve(lookup).finally(() => { if (onLookupAbort) signal.removeEventListener('abort', onLookupAbort); }),
      new Promise((_r, rej) => {
        onLookupAbort = () => { try { /** @type {any} */ (lookup)?.cancel?.(); } catch { /* best effort */ } rej(new RecoveryAborted()); };
        if (signal.aborted) onLookupAbort(); else signal.addEventListener('abort', onLookupAbort, { once: true });
      }),
    ]);
    let slotRef = null;
    for (const it of Array.isArray(found?.items) ? found.items : []) {
      try { slotRef = pointerRef(JSON.parse(it?.value ?? 'null')) ?? slotRef; } catch { /* unparseable entry — ignore */ }
    }
    const notNewer = [checkpointRef(job.elementInstanceKey), recoveredCheckpointRef(job.elementInstanceKey), pointerRef(job.variables?.resumeFromCheckpoint)];
    return slotRef && !notNewer.includes(slotRef) ? slotRef : null;
  } catch (err) {
    if (err instanceof RecoveryAborted || signal?.aborted) throw new Error('resumeFromCheckpoint recovery write aborted');
    return null;
  }
}

/**
 * Run `write` (a pointer write to the slot) unless a newer activation already owns the
 * slot (issue #297). Returns a promise with the SDK's `cancel()`, which stops the lookup,
 * or the write once it has started. The read and the write are not atomic.
 *
 * @param {{ camunda: Partial<Pick<CamundaClient, 'searchVariables'>>, job: PointerJob, write: () => any, onSkip?: (newerRef: string) => void }} opts
 * @returns {Promise<void> & { cancel: () => void }}
 */
export function fencePointerWrite({ camunda, job, write, onSkip }) {
  const ac = new AbortController();
  let inFlight = null;
  const run = async () => {
    const newer = await findNewerPointer({ camunda, job, signal: ac.signal });
    if (newer) { onSkip?.(newer); return; }
    if (ac.signal.aborted) throw new Error('resumeFromCheckpoint write cancelled');
    inFlight = write();
    await inFlight;
  };
  return Object.assign(run(), {
    cancel: () => { ac.abort(); try { inFlight?.cancel?.(); } catch { /* best effort */ } },
  });
}

/**
 * Point the process instance's `resumeFromCheckpoint` variable at this run's
 * recovery ref, unless a newer activation already published its own. Throws on a
 * write failure, timeout or abort; the caller treats it as best effort.
 *
 * @param {{
 *   camunda: Pick<CamundaClient, 'createElementInstanceVariables'> & Partial<Pick<CamundaClient, 'searchVariables'>>,
 *   job: PointerJob,
 *   jobType: string,
 *   refInfo: { ref: string, sha: string },
 *   logger: { warn?: (msg: string) => void },
 *   signal: AbortSignal,
 * }} opts
 * @returns {Promise<void>}
 */
export async function writeResumePointer({ camunda, job, jobType, refInfo, logger, signal }) {
  // With no lookup surface, start the write at once: an abort must find it in flight.
  const newer = typeof camunda?.searchVariables === 'function' ? await findNewerPointer({ camunda, job, signal }) : null;
  if (newer) {
    logger.warn?.(`[${jobType}] job ${job.jobKey}: the process-scoped resumeFromCheckpoint slot already names a newer activation's ref ${newer} (not this run's ${refInfo.ref}) — skipping the stale overwrite so the newer pointer stays authoritative.`);
    return;
  }
  // The deadline may fire during the lookup above; the abort listener below would
  // never see that event, so refuse to START the mutation on an aborted signal.
  if (signal?.aborted) throw new Error('resumeFromCheckpoint recovery write aborted');
  const w = camunda.createElementInstanceVariables({
    elementInstanceKey: String(job.processInstanceKey),
    variables: { resumeFromCheckpoint: { ref: refInfo.ref, sha: refInfo.sha, elementInstanceKey: String(job.elementInstanceKey ?? ''), elementId: job.elementId ?? null, recovered: true, at: Date.now() } },
    local: true,
    // No `signal` here: the SDK copies every non-path input field into the request
    // body. The write is cancelled through the returned CancelablePromise below.
  });
  let wt; let onAbort = null;
  // Cancel the in-flight write when the recovery deadline fires (the SDK
  // returns a CancelablePromise), AND reject the race so the chain
  // settles — the mutation never lands late over a newer pointer.
  await Promise.race([
    Promise.resolve(w).finally(() => { clearTimeout(wt); if (onAbort) signal.removeEventListener('abort', onAbort); }),
    new Promise((_r, rej) => { wt = setTimeout(() => { try { w?.cancel?.(); } catch { /* best effort */ } rej(new Error('resumeFromCheckpoint recovery write timed out')); }, 5000); wt?.unref?.(); }),
    new Promise((_r, rej) => { onAbort = () => { try { w?.cancel?.(); } catch { /* best effort */ } rej(new Error('resumeFromCheckpoint recovery write aborted')); }; signal.addEventListener('abort', onAbort, { once: true }); }),
  ]);
}
