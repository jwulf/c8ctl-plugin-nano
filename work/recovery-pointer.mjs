// @ts-check
// The process-scoped `resumeFromCheckpoint` pointer write of the force-stop recovery
// path (issue #296). Moved out of work/work-command.mjs so its SDK calls are
// type-checked against the SDK's own signatures (issue #686, `npm run typecheck:worker`).

/** @typedef {import('@camunda8/orchestration-cluster-api').CamundaClient} CamundaClient */

/** The recovery signal fired while the slot lookup was pending. */
class RecoveryAborted extends Error {}

/**
 * Point the process instance's `resumeFromCheckpoint` variable at this run's
 * recovery ref, unless a newer activation already published its own. Throws on a
 * write failure, timeout or abort; the caller treats it as best effort.
 *
 * @param {{
 *   camunda: Pick<CamundaClient, 'createElementInstanceVariables'> & Partial<Pick<CamundaClient, 'searchVariables'>>,
 *   job: { jobKey?: string, processInstanceKey: string | number, elementInstanceKey?: string | number, elementId?: string | null },
 *   jobType: string,
 *   refInfo: { ref: string, sha: string },
 *   logger: { warn?: (msg: string) => void },
 *   signal: AbortSignal,
 * }} opts
 * @returns {Promise<void>}
 */
export async function writeResumePointer({ camunda, job, jobType, refInfo, logger, signal }) {
  if (typeof camunda?.searchVariables === 'function') {
    try {
      if (signal?.aborted) throw new Error('resumeFromCheckpoint recovery write aborted');
      const lookup = camunda.searchVariables(
        // scopeKey: the engine key as a string (the SDK brands it; the injected client
        // takes the plain string at runtime).
        { filter: { name: 'resumeFromCheckpoint', scopeKey: /** @type {import('@camunda8/orchestration-cluster-api').ProcessInstanceKey} */ (String(job.processInstanceKey)) }, truncateValues: false },
        // The SDK has no per-call `signal`; the consistency wait honours `abortSignal`.
        { consistency: { waitUpToMs: 0, abortSignal: signal } },
      );
      // Race the lookup against the recovery signal: a pending lookup must not hold
      // force-stop cleanup past the deadline. Cancel it (CancelablePromise) on abort.
      let onLookupAbort = null;
      const found = await Promise.race([
        Promise.resolve(lookup).finally(() => { if (onLookupAbort) signal.removeEventListener('abort', onLookupAbort); }),
        new Promise((_r, rej) => {
          onLookupAbort = () => { try { /** @type {any} */ (lookup)?.cancel?.(); } catch { /* best effort */ } rej(new RecoveryAborted()); };
          if (signal.aborted) onLookupAbort(); else signal.addEventListener('abort', onLookupAbort, { once: true });
        }),
      ]);
      const items = Array.isArray(found?.items) ? found.items : [];
      let slotRef = null;
      for (const it of items) {
        try { const v = JSON.parse(it?.value ?? 'null'); slotRef = (v && typeof v === 'object' ? v.ref : (typeof v === 'string' ? v : null)) ?? slotRef; } catch { /* unparseable entry — ignore */ }
      }
      if (slotRef && slotRef !== refInfo.ref) {
        logger.warn?.(`[${jobType}] job ${job.jobKey}: the process-scoped resumeFromCheckpoint slot already names a newer activation's ref ${slotRef} (not this run's ${refInfo.ref}) — skipping the stale overwrite so the newer pointer stays authoritative.`);
        return;
      }
    } catch (err) {
      if (err instanceof RecoveryAborted || signal?.aborted) throw new Error('resumeFromCheckpoint recovery write aborted');
      /* best effort — a read failure fails OPEN (write proceeds) */
    }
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
