// @ts-check
/** @typedef {import('../types/c8ctl-sdk.ts').CamundaClient} CamundaClient */
// WIP workspace checkpoint wiring. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { appendFileSync, existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { checkpointConfig, checkpointEligibility, checkpointRef, createCheckpointer, createGitRunner, createWorkspaceCheckpoint, credentialsFromUrl, deleteCheckpointRef, fetchCheckpoint, isPriorFallbackBranch, makeOrphanProbe, makeRecoveredRefProbe, normalizeSecretValues, observeRemoteRefSha, predecessorCheckpointRef, pushNamedRef, recoveredCheckpointRef, restoreCheckpoint, resumeRefIsExplicit, WORKSPACE_GONE_MESSAGE, shouldSweep, sweepStaleAgentWorkBranches, sweepStaleCheckpoints } from '../agent-checkpoint.mjs';
import { fencePointerWrite } from './recovery-pointer.mjs';
import { ghHasOpenPr } from './agent-pr.mjs';
import { oneLineLog, redactToken, writeAskpass } from './git-exec.mjs';
import { hostGitEnv } from '../lib/host-git-env.mjs';
import { guardWorkspaceGit, readOrigin } from './workspace-git-guard.mjs';

/** @param {AbortSignal | null | undefined} signal */
const isAborted = (signal) => signal?.aborted === true;

// #264: WIP checkpoint wiring for one host-provisioned job (see agent-checkpoint.mjs).
// Returns null when disabled/ineligible/unavailable, else `{ checkpointer,
// restored, flushTimeoutMs, discard(), close() }`. Never throws — best-effort.
/**
 * @param {{ liveEnv?: any, provisioned: any, envelope?: any, token?: string | null, secretValues?: string[], job: any, jobType: string, runId?: string,
 *   camunda?: Partial<CamundaClient> | null, logger: any, corr?: string, env?: NodeJS.ProcessEnv, deps?: Record<string, any>, abortSignal?: AbortSignal | null }} opts
 */
export async function setupWorkspaceCheckpoints({ liveEnv = null, provisioned, envelope = null, token = null, secretValues = [], job, jobType, runId, camunda, logger, corr = '', env = process.env, deps = {}, abortSignal = null }) {
  const cfg = checkpointConfig(env);
  const prefix = `[${jobType}] job ${job?.jobKey}`;
  // Cancellation contract: if the runner was already interrupted (lock loss /
  // stop --force) before we begin, do no git work — the Effect slot may already be
  // released and the throwaway workspace is about to be reaped.
  if (abortSignal?.aborted === true) return null;
  const eligible = checkpointEligibility({ mode: cfg.mode, provisioned, envelope, token });
  if (!eligible.enabled) {
    if (provisioned?.workspaceDir) logger.debug?.(`${prefix}: WIP checkpoints off for this job — ${eligible.reason}.`);
    return null;
  }
  const ref = checkpointRef(job?.elementInstanceKey);
  if (!ref) {
    if (cfg.mode === 'on') logger.warn?.(`${prefix}: WIP checkpoints enabled but the job has no usable elementInstanceKey — checkpoints off for this job.`);
    return null;
  }
  const {
    createGitRunner: mkGit = createGitRunner,
    fetchCheckpoint: fetchCp = fetchCheckpoint,
    restoreCheckpoint: restoreCp = restoreCheckpoint,
    deleteCheckpointRef: deleteCp = deleteCheckpointRef,
    sweep = sweepStaleCheckpoints,
    sweepAgentWork = sweepStaleAgentWorkBranches,
    hasOpenPr: openPr = ghHasOpenPr,
    now = () => Date.now(),
  } = deps;
  const log = {
    warn: (m) => logger.warn?.(`${prefix} (${corr}): ${m}`),
    debug: (m) => logger.debug?.(`${prefix} (${corr}): ${m}`),
  };
  try {
    const committer = provisioned.committer || {};
    // #431: when the caller passes `liveEnv`, the runners use THAT object (createGitRunner
    // spreads it at each spawn) so env added after setup (private C8CTL_DATA_DIR) applies.
    const gitEnv = Object.assign(liveEnv || {}, {
      ...(provisioned.gitEnv || process.env),
      ...(committer.name ? { GIT_AUTHOR_NAME: committer.name, GIT_COMMITTER_NAME: committer.name } : {}),
      ...(committer.email ? { GIT_AUTHOR_EMAIL: committer.email, GIT_COMMITTER_EMAIL: committer.email } : {}),
    });
    // #296 (F9): the checkpoint-path git runner must stay USABLE after the harness
    // abort. The force-stop RECOVERY path (flush + preserveRecovery, promoting the
    // durable recovery ref #295) runs only once `result.aborted` is observed — i.e.
    // AFTER the job's `abortSignal` has already fired. Binding this runner to
    // `abortSignal` (the round-4 F8 attempt) made `createGitRunner` fail every
    // recovery command (`[aborted]`), so the abort flush could not push its snapshot
    // and preserveRecovery could not even observe/create the recovery ref — recovery
    // was self-defeating. Instead drive it from a DEDICATED recovery-deadline
    // controller that is NEVER aborted by the harness stop, only when the recovery
    // budget (FORCE_STOP_RECOVERY_MS) expires. That still delivers F8's goal — an
    // in-flight push is torn down at the deadline so the chain settles and `close()`
    // drains inside the supervisor's SIGKILL window — without killing the recovery
    // before it can write the ref.
    const recoveryController = new AbortController();
    const agentTimeGit = mkGit({ cwd: provisioned.workspaceDir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs, signal: recoveryController.signal });
    // The STARTUP git work (origin lookup, checkpoint fetch, restore) is cancellable:
    // if the runner is interrupted (lock loss / stop --force) mid-setup, the in-flight
    // git child is killed and later ops fail fast, so setup unwinds instead of holding
    // a released Effect slot until a git timeout. The checkpointer keeps the UNBOUND
    // `git` runner above so its abort-flush can still push a final snapshot.
    const startupGit = mkGit({ cwd: provisioned.workspaceDir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs, signal: abortSignal || undefined });
    // Captured now: the ref is deleted only after the engine acks completion, by
    // which time the workspace (and its askpass helper) has been reaped.
    const origin = await readOrigin(startupGit, hostGitEnv(gitEnv));
    const originUrl = origin.fetch[0] || '';
    // Issue #719: from here on the agent can write the repository config.
    const git = guardWorkspaceGit(agentTimeGit, { workTree: provisioned.workspaceDir, env: gitEnv, origin });

    // Bound every checkpoint-path SDK call: a timed-out call rejects; a late settle is
    // swallowed so it can never surface as an unhandled rejection. Hoisted here (ahead
    // of the GC block, which reuses them) so the #295 ambiguity guard below is bounded.
    const CP_SDK_TIMEOUT_MS = cfg.sdkTimeoutMs;
    const withDeadline = (p, ms, label, signal = null) => {
      let timer;
      let onAbort = null;
      // #296 (review): a bare Promise.race REJECTS on timeout but leaves the SDK
      // mutation in flight — a timed-out `resumeFromCheckpoint` write could then
      // complete AFTER a retry already wrote a newer pointer and overwrite it with
      // the stale ref. The SDK returns a CancelablePromise (toCancelable): cancel it
      // on timeout so the underlying fetch is aborted and the late settle can never
      // land. `p.cancel?.()` is a no-op for a plain (non-cancelable) promise, and a
      // cancelled SDK call rejects with CancelSdkError, which the `.catch(() => {})`
      // below swallows.
      // #296 (review r4245146247): the SAME stale-write hazard applies to the job's
      // ABORT (lease loss), not just the per-call timeout. An optional `signal` lets a
      // setup-path side-effect write be cancelled the instant the job loses its lease,
      // so a write left pending after a replacement activation published a newer
      // pointer is torn down and its late settle can never overwrite that newer value.
      const race = new Promise((_r, reject) => {
        timer = setTimeout(() => { try { p?.cancel?.(); } catch { /* best effort */ } reject(new Error(`${label} timed out after ${ms}ms`)); }, ms);
        timer?.unref?.();
        if (signal) {
          if (signal.aborted === true) { try { p?.cancel?.(); } catch { /* best effort */ } reject(new Error(`${label} aborted`)); return; }
          onAbort = () => { try { p?.cancel?.(); } catch { /* best effort */ } reject(new Error(`${label} aborted`)); };
          signal.addEventListener('abort', onAbort, { once: true });
        }
      });
      Promise.resolve(p).catch(() => {});
      const cleanup = () => { clearTimeout(timer); if (signal && onAbort) { try { signal.removeEventListener('abort', onAbort); } catch { /* best effort */ } } };
      return Promise.race([Promise.resolve(p).finally(cleanup), race]);
    };

    let prior = null;
    let restored = null;
    let startupFetchFailed = false;
    try {
      prior = await fetchCp({ git: startupGit, ref });
    } catch (err) {
      startupFetchFailed = true;
      log.warn(`could not fetch WIP checkpoint ${ref} — ${oneLineLog(err?.message || err)}; starting without it.`);
    }
    // #295: nothing at this run's deterministic ref, but a human may have answered an
    // SLA escalation and re-entered the task as a NEW element instance. The predecessor
    // recorded its ref in a process-scoped `resumeFromCheckpoint` variable (survives
    // re-entry); adopt it under THIS run's key so the restore/ownership/discard paths
    // below operate unchanged and no GC can reclaim it between activations.
    if (!prior && !startupFetchFailed) {
      // Correlate the shared process-scoped slot to THIS task. Copilot review on #296
      // (r4244212483): a SELF-RECORDED (object) predecessor is correlated only by the
      // STATIC elementId, which is NOT unique under parallel multi-instance of one
      // agent-task element (N occurrences share the elementId AND the one process-scoped
      // resume slot). Counting ACTIVE occurrences cannot establish occurrence identity
      // (index lag can hide a live sibling; a terminal sibling drops out of the ACTIVE
      // result yet may have been the slot's last writer), so NO engine query makes a
      // self-record adoption provably safe. We therefore adopt ONLY an EXPLICIT,
      // occurrence-authoritative ref — a bare STRING the process delivers naming THIS
      // occurrence's exact predecessor (nano-workforce#891, option 2). A self-recorded
      // object is NEVER auto-adopted (fail closed to a clean start); until #891 delivers
      // the explicit ref, a resume is transcript-only rather than risking a sibling's
      // state. `predecessorCheckpointRef` still parses/locates the candidate ref; the
      // explicit check below is what authorizes adopting it.
      const predRef = predecessorCheckpointRef(job?.variables, ref, job?.elementId ?? null);
      if (predRef) {
        const adoptAllowed = resumeRefIsExplicit(job?.variables);
        if (!adoptAllowed) {
          log.warn(`not adopting predecessor WIP checkpoint ${predRef} — it is an elementId-correlated self-record, which cannot be proven to name THIS occurrence (parallel multi-instance of one agent-task element shares the elementId and the process-scoped resume slot); starting clean. Resume is transcript-only until the process delivers an explicit occurrence-authoritative ref (nano-workforce#891).`);
        }
        let predCp = null;
        if (adoptAllowed) {
          try { predCp = await fetchCp({ git: startupGit, ref: predRef }); } catch (err) { log.debug(`could not fetch predecessor WIP checkpoint ${predRef} — ${oneLineLog(err?.message || err)}.`); }
        }
        if (predCp?.sha) {
          // #296 (review): after ANY adoption the process-scoped slot still names the
          // stale PREDECESSOR ref. If this resumed activation then succeeds WITHOUT
          // taking another checkpoint (a short run before the safety timer), its adopted
          // WIP ref is deleted on ack while the slot keeps pointing at the predecessor —
          // a later activation would re-restore that old snapshot. Advance the slot to
          // THIS run's key (with the sha we actually adopted) so the pointer tracks the
          // current owner. Factored into one helper so EVERY adoption branch advances it
          // (the create-only win AND the lost-race re-read, whose race winner's own
          // best-effort advance may have failed — this makes the advance idempotent
          // across the race rather than reliant on the winner). Best-effort; a failure
          // never blocks setup.
          const advanceResumePointer = async (adoptedSha) => {
            if (!adoptedSha || typeof camunda?.createElementInstanceVariables !== 'function' || !job?.processInstanceKey) return;
            // #296 (review r4245146247): recheck the job signal before this process-scoped
            // side effect. The startup git work above (fetch/push) may have straddled a
            // lease loss; once aborted, a replacement activation owns this pointer slot and
            // may already have published a newer value, so writing our (now stale) ref here
            // would overwrite it. Skip when aborted, and bind the SDK call to abortSignal so
            // a lease loss DURING the write cancels it before its late settle can land.
            if (abortSignal?.aborted === true) return;
            try {
              await withDeadline(camunda.createElementInstanceVariables({
                elementInstanceKey: String(job.processInstanceKey),
                variables: { resumeFromCheckpoint: { ref, sha: adoptedSha, elementInstanceKey: String(job.elementInstanceKey ?? ''), elementId: job.elementId ?? null, branch: provisioned.workingBranch || null, at: Date.now(), adoptedFrom: predRef } },
                local: true,
              }), CP_SDK_TIMEOUT_MS, 'createElementInstanceVariables', abortSignal || undefined);
            } catch (err) { log.debug(`could not advance the resumeFromCheckpoint pointer to ${ref} — ${oneLineLog(err?.message || err)}.`); }
          };
          // Create-only adoption (default expectSha=''): only write our key while it
          // is ABSENT, so a concurrent same-key retry that already adopted + advanced
          // the ref is never clobbered (Copilot review on #296).
          const copied = await pushNamedRef({ git: startupGit, ref, sha: predCp.sha });
          if (copied?.ok) {
            try { prior = await fetchCp({ git: startupGit, ref }); } catch { prior = { ...predCp, ref }; }
            if (!prior) prior = { ...predCp, ref };
            logger.info?.(`${prefix} (${corr}): adopted predecessor WIP checkpoint ${predRef}@${predCp.sha.slice(0, 12)} under this run's key ${ref} (SLA-escalation resume); restoring it below.`);
            await advanceResumePointer(predCp.sha);
          } else if (copied?.staleLease) {
            // A concurrent activation populated this key first — adopt what IS there
            // rather than force over it; the ref now holds the race winner's state.
            try { prior = await fetchCp({ git: startupGit, ref }); } catch { prior = null; }
            if (prior) {
              logger.info?.(`${prefix} (${corr}): a concurrent activation already populated ${ref}; adopting its checkpoint ${prior.sha ? '@' + String(prior.sha).slice(0, 12) : ''} (SLA-escalation resume); restoring it below.`);
              // Advance the pointer to the re-read sha too: the race winner's own
              // best-effort advance may have failed, which would leave the slot naming
              // the bare predecessor and risk a later re-adoption of stale work.
              await advanceResumePointer(prior.sha);
            } else {
              log.warn(`found predecessor WIP checkpoint ${predRef}@${predCp.sha.slice(0, 12)} but ${ref} was concurrently moved and could not be re-read — the predecessor ref is retained for explicit recovery.`);
            }
          } else {
            log.warn(`found predecessor WIP checkpoint ${predRef}@${predCp.sha.slice(0, 12)} but could not copy it to ${ref} — ${copied?.error || 'unknown'}; the predecessor ref is retained for explicit recovery.`);
          }
        }
      }
    }
    let delivered = null;
    if (prior) {
      // #623: also treat the remote working branch tip (the head of any open PR
      // from it) as a delivery target; a single-branch clone may not have it.
      const deliveredShas = [];
      let remoteTip = '';
      const fetchTip = async (branchName, i) => {
        const tmpRef = `refs/nano/tmp/delivered-${String(job?.elementInstanceKey ?? 'x')}-${i}`;
        let s = '';
        try {
          const f = await startupGit(['fetch', '--quiet', '--no-tags', 'origin', `+refs/heads/${branchName}:${tmpRef}`]);
          if (f?.status === 0) s = String((await startupGit(['rev-parse', '--verify', '-q', tmpRef]))?.stdout || '').trim();
        } catch { /* best effort */ }
        try { await startupGit(['update-ref', '-d', tmpRef]); } catch { /* best effort */ }
        return s;
      };
      if (provisioned.workingBranch) {
        remoteTip = await fetchTip(provisioned.workingBranch, 0);
        if (remoteTip) deliveredShas.push(remoteTip);
      }
      // A fallback-branch retry re-cuts its branch under a new run id, so the PRIOR
      // run's pushed branch (validated fallback/run/base identity) is a delivery target too.
      if (isPriorFallbackBranch({ checkpoint: prior, expectedBranch: provisioned.workingBranch || null, expectedBranchEphemeral: provisioned.fallbackBranch === true, expectedBaseRef: provisioned.baseBranch || '' })) {
        const s = await fetchTip(prior.branch, 1);
        if (s) deliveredShas.push(s);
        // The re-cut working branch usually has no remote ref yet: use the prior
        // branch's pushed tip as the manifest baseline so already-pushed commits are
        // not reported as replayed work / remote differences.
        remoteTip = manifestBaselineTip(remoteTip, s);
      }
      const r = await restoreCp({ git: startupGit, checkpoint: prior, expectedBranch: provisioned.workingBranch || null, expectedBranchEphemeral: provisioned.fallbackBranch === true, expectedBaseRef: provisioned.baseBranch || '', deliveredShas, remoteTip });
      if (r?.alreadyDelivered) {
        delivered = r;
        logger.info?.(`${prefix} (${corr}): WIP checkpoint ${ref}@${prior.sha.slice(0, 12)} is already delivered (${r.reason}); not restoring it.`);
      } else if (r?.restored) {
        restored = r;
        logger.info?.(`${prefix} (${corr}): restored WIP checkpoint ${ref}@${prior.sha.slice(0, 12)} (${r.mode}${r.commitsRecovered ? ', local commits recovered' : ''}) as uncommitted changes.`);
      } else {
        const rb = r?.rollbackFailed
          ? ' — WARNING: the workspace could NOT be rolled back to its pristine state and may hold partially-recovered content'
          : '';
        log.warn(`found WIP checkpoint ${ref}@${prior.sha.slice(0, 12)} but did not restore it — ${r?.reason || 'unknown'}${rb}; the ref is RETAINED (not overwritten) for this activation, so its content can still be recovered explicitly.`);
      }
    }
    // Cancellation recheck: after the startup git work, bail before starting the
    // background GC or the checkpointer if the runner was interrupted — a released
    // slot must not leave a GC sweep or a live checkpointer overlapping the next
    // activation on a workspace that is about to be reaped.
    // (Re-read through a cast: the signal may abort during the awaits above.)
    if (isAborted(abortSignal)) {
      log.debug('setup interrupted after restore — not starting GC/checkpointer for this (yielded) job.');
      return null;
    }
    // The ref held a prior checkpoint we could NOT lay into the workspace (restore
    // skipped): its content lives ONLY on the ref, so discarding it on ack would be
    // the same data loss as discarding uncommitted content. Keep the ref in that case.
    const priorNotRestored = Boolean(prior) && !restored && !delivered;

    // Orphan GC for this remote, throttled per worker process, in the background.
    let gc = Promise.resolve();
    // #296: the GC sweep's abort controller, hoisted so the force-stop recovery
    // DEADLINE (abortRecovery) can tear the (up to 120s) sweep down too — otherwise
    // the single shared force-stop budget would bound only the recovery git, and a
    // still-running GC could hold close()'s drain past the supervisor's SIGKILL window.
    let gcAbort = null;
    const gcKey = provisioned.remote || provisioned.workspaceDir;
    // A single overall bound on the whole GC sweep. Individual ops are already
    // bounded (each terminal lookup CP_SDK_TIMEOUT_MS, each git op cfg.gitTimeoutMs),
    // but a sweep chains up to maxLookups + maxDeletes of them, so a slow/unreachable
    // remote could otherwise hold `close()`/`discard()` (awaited in job cleanup /
    // force-stop) for many minutes and starve worker capacity. Cap the total; on the
    // deadline we ABORT the sweep's cancellable git (below) and still AWAIT it to fully
    // settle — never abandon it to run git against a workspace the job is about to
    // reap. Any refs it did not reach are reclaimed on a future hourly sweep (thread
    // 4099558206 / 4099762442).
    const GC_OVERALL_TIMEOUT_MS = 120000;
    if (shouldSweep(gcKey, { everyMs: cfg.gcEveryMs, now: now(), registry: deps.sweepRegistry })) {
      // #295: a nano-managed ref (WIP or durable recovery) is an orphan only when its
      // element is terminal AND its PROCESS instance is finished too. An element
      // cancelled by an SLA boundary timer, inside a process that is still active (human
      // escalation pending), must NOT be reclaimed — the TTL is the final backstop.
      // `makeOrphanProbe` encodes that; it degrades to the legacy element-only check when
      // the host SDK exposes no `getProcessInstance`. That covers `refs/nano/wip/*`;
      // `refs/nano/recovered/*` has a stricter probe and no TTL (issue #297).
      // The sweep's signal cancels a lookup in flight when the sweep is aborted.
      const readers = {
        getElementInstance: typeof camunda?.getElementInstance === 'function'
          ? (key, signal) => withDeadline(
              camunda.getElementInstance({ elementInstanceKey: key }, { consistency: { waitUpToMs: 0 } }),
              CP_SDK_TIMEOUT_MS, 'getElementInstance', signal)
          : undefined,
        getProcessInstance: typeof camunda?.getProcessInstance === 'function'
          ? (pik, signal) => withDeadline(
              camunda.getProcessInstance({ processInstanceKey: String(pik) }, { consistency: { waitUpToMs: 0 } }),
              CP_SDK_TIMEOUT_MS, 'getProcessInstance', signal)
          : null,
      };
      const isTerminal = makeOrphanProbe(readers);
      const recoveredState = makeRecoveredRefProbe(readers);
      // Run the sweep in an ISOLATED throwaway scratch repo (its own `.git`), NEVER the
      // job workspace. The sweep fetches remote WIP refs, writes local throwaway refs and
      // push-deletes stale ones, while the workspace is concurrently driven by the harness
      // and later by `finalizeGit` (which fetches the base and reads FETCH_HEAD). Sharing
      // one `.git` risks ref-lock contention and FETCH_HEAD being clobbered between the
      // finalizer's fetch and read. A scratch repo with only `origin` configured fully
      // decouples them; its dir is reaped when the sweep settles. On the overall deadline
      // we abort the sweep's cancellable git so the promise unwinds instead of hanging.
      const sweepAbort = new AbortController();
      gcAbort = sweepAbort;
      let sweepDir = null;
      try {
        if (!originUrl) throw new Error('workspace had no origin URL');
        sweepDir = mkdtempSync(join(tmpdir(), 'nano-wip-gc-'));
        const sweepEnv = { ...(provisioned.gitEnv || process.env), GIT_TERMINAL_PROMPT: '0' };
        delete sweepEnv.GIT_ASKPASS;
        delete sweepEnv.GIT_TOKEN;
        const askpass = token ? writeAskpass(sweepDir, token) : null;
        if (askpass) { sweepEnv.GIT_ASKPASS = askpass; sweepEnv.GIT_TOKEN = token; }
        const sweepGit = mkGit({ cwd: sweepDir, env: sweepEnv, timeoutMs: cfg.gitTimeoutMs, signal: sweepAbort.signal });
        const init = await sweepGit(['init', '--quiet', '.']);
        if (init.status !== 0) throw new Error(`git init failed: ${oneLineLog(init.stderr || init.stdout || '')}`);
        // Configure origin through the protected `.git/config` (0700 tmpdir) rather than
        // argv, so any userinfo embedded in `originUrl` never lands on `git`'s argv/`ps`.
        const escUrl = originUrl.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
        appendFileSync(join(sweepDir, '.git', 'config'), `[remote "origin"]\n\turl = "${escUrl}"\n`);
        const deadlineTimer = setTimeout(() => sweepAbort.abort(), GC_OVERALL_TIMEOUT_MS);
        deadlineTimer.unref?.();
        // `gc` is tied to the sweep's ACTUAL completion (not a race that abandons it),
        // so `close()`/`discard()` — which await `gc` — never reap the scratch repo while
        // the sweep's git is still live. The deadline only bounds it by aborting the git.
        gc = Promise.resolve(sweep({ git: sweepGit, ownRef: ref, ttlMs: cfg.ttlMs, graceMs: cfg.gcGraceMs, isTerminal, recoveredState, recoveredUnknownTtlMs: cfg.recoveredUnknownTtlMs, now, signal: sweepAbort.signal }))
          .then((r) => {
            if (r?.deleted?.length) logger.info?.(`${prefix} (${corr}): reclaimed ${r.deleted.length} orphaned checkpoint ref(s): ${r.deleted.map((d) => `${d.ref}@${String(d.sha || '') || '?'} [${d.why}]`).join(', ')}.`);
            else if (sweepAbort.signal.aborted) log.debug(`checkpoint GC bounded at ${GC_OVERALL_TIMEOUT_MS}ms — aborted its in-flight git and drained; leftover refs reclaimed on a later sweep.`);
            else if (r?.error) log.debug(`checkpoint GC skipped — ${redactToken(oneLineLog(r.error), token)}.`);
          }, (err) => log.debug(`checkpoint GC threw — ${redactToken(oneLineLog(err?.message || err), token)}.`))
          // Reclaim orphaned `nano/agent-work/*` fallback branches in the SAME scratch repo, sharing
          // the deadline/abort (issue #231). Chained (not raced) so `close()`/`discard()` await
          // both sweeps before the scratch dir is reaped. Never loses work: open-PR heads are kept,
          // contained tips are deleted, unmerged tips are archived first. Failures stay debug-level.
          .then(() => sweepAgentWork({
            git: sweepGit, ttlMs: cfg.ttlMs, archiveTtlMs: cfg.agentWorkArchiveTtlMs, now, signal: sweepAbort.signal,
            // gh resolves the repo from the scratch repo's `origin`. Unknown (null) => branch kept.
            hasOpenPr: (branch) => openPr({ cwd: sweepDir, token, branch, provider: envelope?.repository?.provider || 'github', signal: sweepAbort.signal }),
          }))
          .then((r) => {
            if (r?.deleted?.length) logger.info?.(`${prefix} (${corr}): reclaimed ${r.deleted.length} orphaned agent-work branch(es): ${r.deleted.map((d) => `${d.ref} [${d.why}]`).join(', ')}.`);
            if (r?.purged?.length) logger.info?.(`${prefix} (${corr}): purged ${r.purged.length} expired agent-work archive ref(s): ${r.purged.map((d) => d.ref).join(', ')}.`);
            if (r?.kept?.length) log.debug(`agent-work branch GC kept ${r.kept.length} stale branch(es): ${r.kept.map((k) => `${k.ref} [${k.why}]`).join(', ')}.`);
            if (r?.deleted?.length || r?.purged?.length) return;
            if (sweepAbort.signal.aborted) log.debug(`agent-work branch GC bounded at ${GC_OVERALL_TIMEOUT_MS}ms — aborted its in-flight git and drained; leftover branches reclaimed on a later sweep.`);
            else if (r?.error) log.debug(`agent-work branch GC skipped — ${redactToken(oneLineLog(r.error), token)}.`);
          }, (err) => log.debug(`agent-work branch GC threw — ${redactToken(oneLineLog(err?.message || err), token)}.`))
          .finally(() => { clearTimeout(deadlineTimer); if (sweepDir) { try { rmSync(sweepDir, { recursive: true, force: true }); } catch { /* best effort */ } } });
      } catch (err) {
        if (sweepDir) { try { rmSync(sweepDir, { recursive: true, force: true }); } catch { /* best effort */ } }
        log.debug(`WIP checkpoint GC not started — ${redactToken(oneLineLog(err?.message || err), token)}.`);
      }
    }

    const branch = provisioned.workingBranch || null;
    // The SHA this run currently owns on the ref: the checkpoint we restored to
    // begin with, then each checkpoint we successfully push. `discard()` leases its
    // delete against it so a stale activation cannot delete a newer owner's WIP.
    let ownedSha = prior?.sha || '';
    let varWarned = false;
    let resumeVarWarned = false;
    // #296 (review): the in-flight ABORT-path metadata write (`setVar` fired
    // fire-and-forget on a force-stop flush, below). The force-stop recovery path
    // later writes the durable recovery ref to the SAME process-scoped
    // `resumeFromCheckpoint` slot. If this earlier WIP write is still in flight and
    // lands AFTER the recovery-pointer write, it overwrites the recovery pointer with
    // a stale WIP ref — and once the WIP TTL expires, auto-resume can no longer
    // discover the still-existing recovery ref. Track the promise so the recovery
    // path can AWAIT it (bounded) before writing the recovery pointer, guaranteeing
    // the recovery write lands last. The WIP write still lands on its own when
    // promotion fails (the fallback is retained); we only serialize the ordering.
    let abortMetaWrite = null;
    const setVar = typeof camunda?.createElementInstanceVariables === 'function' && job?.elementInstanceKey
      ? (res, signal = null) => {
        // #296 (review r4245278256): bind these shared process-scoped writes to the
        // job abort signal for NON-`abort` checkpoints (periodic/`failed`). A periodic
        // or failed checkpoint can be AWAITING this mutation (`await setVar(res).promise`
        // below) when heartbeat lease loss interrupts the raw runner and releases the
        // slot; a replacement activation may then publish a newer `resumeFromCheckpoint`
        // pointer before this stale call completes and overwrites it — and the later
        // post-flush signal recheck cannot undo a write that already landed. Passing
        // `abortSignal` makes `withDeadline` cancel the in-flight SDK call the instant
        // the lease is lost, so the stale write is torn down and can never land late.
        // The `abort`-reason path deliberately passes NO signal: that write is owned by
        // the dedicated `settleAbortMetaWrite` flow (recovery-deadline governed), which
        // must still fire AFTER the job abort during the force-stop recovery window.
        // #296: run the element-scope and process-scope writes CONCURRENTLY, not
        // sequentially. Each carries its own CP_SDK_TIMEOUT_MS deadline, so a
        // sequential pair could stall for 2× the timeout (20s) — enough to exhaust
        // the whole FORCE_STOP_RECOVERY_MS budget during a force-stop flush and
        // starve the recovery git promotion. Racing them caps the worst case at a
        // single timeout, and each has an independent try/catch so one failing (or
        // being absent, e.g. no processInstanceKey) never blocks the other.
        // #296 (review, r4244281967): RETAIN the underlying CancelablePromise(s) so
        // the abort path can CANCEL them when the recovery deadline fires — not just
        // stop awaiting. Otherwise a fire-and-forget abort write whose own SDK timeout
        // outlasts the recovery window stays in flight after the worker yields and can
        // land LATE over a newer activation's `resumeFromCheckpoint`. The SDK returns a
        // CancelablePromise (toCancelable); `.cancel?.()` is a no-op for a plain promise
        // (the test stubs), so capturing the raw return is enough.
        const rawWrites = [
          camunda.createElementInstanceVariables({
            elementInstanceKey: String(job.elementInstanceKey),
            variables: { agentCheckpoint: { ref, sha: res.sha, head: res.head, at: res.at, reason: res.reason, branch } },
            local: true,
          }),
        ];
        const writes = [
          withDeadline(rawWrites[0], CP_SDK_TIMEOUT_MS, 'createElementInstanceVariables', signal || undefined).catch((err) => {
            if (!varWarned) { varWarned = true; log.warn(`could not set the agentCheckpoint variable — ${oneLineLog(err?.message || err)}; checkpoints still pushed to ${ref}.`); }
          }),
        ];
        // #295: also record the ref at the PROCESS instance scope (local on the root
        // scope key = the process instance key). Unlike the local `agentCheckpoint`
        // above, this survives the element re-entry an SLA escalation triggers, so a
        // resumed run (a NEW element instance) can find and adopt its predecessor's
        // checkpoint via `resumeFromCheckpoint`. Best-effort and independent of the
        // local write; a failure never blocks the push.
        if (job?.processInstanceKey) {
          const writePointer = () => camunda.createElementInstanceVariables({
            elementInstanceKey: String(job.processInstanceKey),
            variables: { resumeFromCheckpoint: { ref, sha: res.sha, elementInstanceKey: String(job.elementInstanceKey ?? ''), elementId: job.elementId ?? null, branch, at: res.at } },
            local: true,
          });
          // An abort flush runs after the lease may be gone, so a newer activation can
          // already own the slot: look before writing (issue #297).
          const rawProcess = res.reason === 'abort'
            ? fencePointerWrite({ camunda, job, write: writePointer, onSkip: (newer) => log.warn(`the resumeFromCheckpoint slot already names a newer activation's ref ${newer}; not overwriting it with ${ref}.`) })
            : writePointer();
          rawWrites.push(rawProcess);
          writes.push(withDeadline(rawProcess, CP_SDK_TIMEOUT_MS, 'createElementInstanceVariables', signal || undefined).catch((err) => {
            if (!resumeVarWarned) { resumeVarWarned = true; log.warn(`could not set the resumeFromCheckpoint variable — ${oneLineLog(err?.message || err)}; a resumed run may not auto-find ${ref}.`); }
          }));
        }
        const promise = Promise.all(writes);
        // Cancel every in-flight underlying write (best-effort; no-op for plain
        // promises). Used by the abort path when the recovery deadline fires.
        const cancel = () => { for (const w of rawWrites) { try { w?.cancel?.(); } catch { /* best effort */ } } };
        return { promise, cancel };
      }
      : null;

    const checkpoint = createWorkspaceCheckpoint({
      git,
      ref,
      baseSha: provisioned.startSha || '',
      // The RAW base ref this run was provisioned against — recorded UNSANITIZED so a
      // later restore can prove two per-run fallbacks share a base without relying on
      // the ambiguous sanitized branch segment (see CHECKPOINT_BASEREF_TRAILER).
      baseRefName: provisioned.baseBranch || '',
      runId: String(runId || ''),
      // When a prior snapshot EXISTED but could NOT be restored (branch-mismatch /
      // detached refusal, or a diverged patch that did not apply), its content lives
      // ONLY on the ref. Do NOT hand this run ownership of it: with `expectSha`/
      // `priorRunId` set, the first checkpoint would `--force-with-lease` over the
      // ref and destroy the only copy of that un-restored snapshot. Withholding
      // ownership makes the first push a create-only that the existing ref rejects,
      // so checkpointing disables for this activation and the old ref is left intact
      // for explicit recovery (matching `priorNotRestored` retaining it on discard).
      expectSha: priorNotRestored ? '' : (prior?.sha || ''),
      priorRunId: priorNotRestored ? '' : (prior?.runId || ''),
      startupFetchFailed,
      maxFileBytes: cfg.maxFileBytes,
      // Include any credential embedded in the origin URL's userinfo: provisioning
      // preserves author-supplied userinfo (authUrl), and for such credential-bearing
      // URLs `token` is null, so the URL password would otherwise be absent from the
      // scan set and a changed file echoing it could enter the readable WIP ref.
      secretValues: normalizeSecretValues([...(secretValues || []), token, ...credentialsFromUrl(originUrl)]),
      message: `nano: WIP checkpoint for job ${job.jobKey}`,
    });
    const checkpointer = createCheckpointer({
      checkpoint,
      minIntervalMs: cfg.minIntervalMs,
      intervalMs: cfg.intervalMs,
      logger: log,
      onCheckpoint: async (res) => {
        ownedSha = res.sha;
        log.debug(`WIP checkpoint ${ref}@${res.sha.slice(0, 12)} pushed (${res.reason})${res.excluded?.length ? `; excluded ${res.excluded.map((e) => `${e.path} [${e.why}]`).join(', ')}` : ''}.`);
        if (!setVar) return;
        // #296: `ownedSha` (above) is the only state preserveRecovery() needs from
        // this callback, and it is already set. Only a FORCE-STOP (`abort`) flush
        // fires the metadata writes off the serialized flush/promote chain: that path
        // is bounded by FORCE_STOP_RECOVERY_MS and the worker returns early (no
        // settle), so awaiting a hung engine there could burn the whole recovery
        // budget before the recovery git promotion runs — and the durable recovery
        // ref, not these vars, is the durable artifact of a force-stopped run.
        // A `failed` flush is DIFFERENT: the job settles (settleJob.fail) right after
        // the flush returns, and a retry/reactivation can read variables before a
        // fire-and-forget `resumeFromCheckpoint` write is durable — worse, a delayed
        // process-scoped write could overwrite a NEWER activation's pointer. So the
        // failed path (and every normal checkpoint) AWAITS the write before
        // settlement, keeping the predecessor pointer durable before the job settles.
        // #296 (review r4245278256): and it passes `abortSignal`, so if heartbeat lease
        // loss fires DURING this awaited write the in-flight SDK call is cancelled — a
        // replacement activation then owns the slot and this run's now-stale pointer can
        // never land late over its newer value.
        // #296 (review): on the abort path, CAPTURE the fire-and-forget write (promise +
        // cancel) so the force-stop recovery path can await it before writing the
        // recovery pointer to the same slot — otherwise a slow WIP write lands after and
        // clobbers the recovery ref. `.promise.catch(() => {})` keeps it fire-and-forget
        // for the flush; the settled/rejected result is irrelevant to the caller. The
        // retained `cancel` lets settleAbortMetaWrite tear down the in-flight SDK call
        // when the recovery deadline fires (r4244281967), so it can never land late. This
        // path deliberately passes NO abortSignal to setVar: the abort write is owned by
        // settleAbortMetaWrite's recovery-deadline flow and must outlive the job abort.
        if (res.reason === 'abort') { const w = setVar(res); abortMetaWrite = { promise: w.promise.catch(() => {}), cancel: w.cancel }; return; }
        await setVar(res, abortSignal || undefined).promise;
      },
    });
    return {
      ref,
      mode: cfg.mode,
      checkpointer,
      restored,
      delivered,
      priorNotRestored,
      flushTimeoutMs: cfg.flushTimeoutMs,
      // #296 (review): the git SIGKILL grace window, surfaced so the force-stop path
      // can reserve a real drain window for close() instead of the 1ms an expired
      // shared deadline would otherwise hand it (see the force-stop block).
      gitKillGraceMs: cfg.gitKillGraceMs,
      // #296 (F9): abort the recovery-deadline controller — tears down an in-flight
      // checkpoint/recovery git push so `stop()`/`close()` settle promptly. Driven by
      // the force-stop path once the recovery budget expires (NOT by the job's
      // abortSignal, which fires BEFORE recovery runs and would fail every recovery
      // command). Also aborts the background GC sweep so the ONE shared force-stop
      // deadline bounds recovery AND cleanup together — otherwise a still-running
      // (up to 120s) sweep could hold close()'s drain past the supervisor's SIGKILL
      // window even after recovery settled. Idempotent / best-effort; a no-op once
      // already aborted.
      abortRecovery() {
        try { recoveryController.abort(); } catch { /* best effort */ }
        try { gcAbort?.abort(); } catch { /* best effort */ }
      },
      // Adopt a credential the job ROTATED after this checkpointer was created —
      // e.g. finalizeGit's push auth-failure recovery re-read a fresh gh token
      // (its `rotatedToken`). The post-ack ref deletion (`discardAfterAck`) rebuilds
      // its own askpass purely from `token`, so re-binding `token` here is enough
      // to make the cleanup push authenticate with the live credential instead of
      // the one the remote already rejected — otherwise the WIP ref lingers until a
      // later GC (Copilot review on #293). Ignored when the token is unchanged or
      // falsy; the live checkpointer has already stopped by the time this is called.
      updateCredential(nextToken) {
        if (nextToken && nextToken !== token) token = nextToken;
      },
      // #296 (review): await the in-flight ABORT-path metadata write (the WIP
      // `resumeFromCheckpoint` write fired fire-and-forget on a force-stop flush),
      // bounded, so the force-stop recovery path can guarantee ITS recovery-pointer
      // write to the same slot lands LAST (a slow WIP write must not overwrite the
      // durable recovery ref). Best-effort, never throws; resolves immediately when
      // no abort write is in flight. The caller bounds the wait inside the shared
      // force-stop budget, so a hung engine cannot stall the force-stop exit.
      // #296 (review, r4244116341): accept the recovery-deadline `signal` so this SDK
      // await is cancelled by the SAME deadline that tears down the recovery git — the
      // recover chain must SETTLE (not dangle) when the budget expires, so a stale
      // continuation can never write the old recovery pointer over a reactivated
      // worker's newer one.
      // #296 (review, r4244281967): stopping the AWAIT is not enough — the underlying
      // `createElementInstanceVariables` mutation would otherwise stay in flight past
      // the deadline and could land LATE over a newer activation's `resumeFromCheckpoint`.
      // So when `signal` aborts we also CANCEL the retained CancelablePromise(s)
      // (`abortMetaWrite.cancel()`), aborting the fetch so the late settle can never land.
      async settleAbortMetaWrite(signal = null) {
        const w = abortMetaWrite;
        if (!w) return;
        if (signal?.aborted) { try { w.cancel?.(); } catch { /* best effort */ } return; }
        if (!signal) { try { await w.promise; } catch { /* best effort */ } return; }
        let onAbort = null;
        try {
          await Promise.race([
            w.promise.catch(() => {}),
            new Promise((res) => { onAbort = () => { try { w.cancel?.(); } catch { /* best effort */ } res(); }; signal.addEventListener('abort', onAbort, { once: true }); }),
          ]);
        } catch { /* best effort */ } finally { if (onAbort) signal.removeEventListener('abort', onAbort); }
      },
      // #295: promote the latest snapshot to a durable recovery ref on an SLA
      // cancellation or a force-stop. `refs/nano/recovered/<elementInstanceKey>`
      // lives OUTSIDE the `refs/nano/wip/*` namespace, so it survives the
      // per-checkpoint WIP cleanup (`discardAfterAck`, which only deletes WIP refs)
      // and workspace reaping — long enough for the human escalation to be answered
      // and the work recovered. The orphan GC reclaims it only once the engine confirms
      // that its run is finished; its age alone never does (#297). Returns
      // `{ ref, sha }` (surfaced in the job outcome) or
      // null when there is nothing durable to preserve / the push failed. Best-effort;
      // never throws. The live WIP ref is kept too (this is an additional durable copy).
      async preserveRecovery(reason = 'recovery') {
        // Copilot review on #295: the caller invokes this right after a BOUNDED
        // `flush()`, which can RETURN while its forced checkpoint is still in flight
        // — and `ownedSha` is only updated later, by `onCheckpoint`, once that
        // checkpoint's push resolves. Reading `ownedSha` immediately could therefore
        // see `null`/the pre-flush SHA and promote an older snapshot (or nothing).
        // DRAIN the checkpoint chain first (`stop()` resolves once the in-flight
        // chain settles, letting `onCheckpoint` record the latest SHA) so the SHA
        // selected below is the newest snapshot this run actually pushed. This
        // mirrors the success path, which already `stop()`s before finalizeGit.
        try { await checkpointer.stop(); } catch { /* best effort — fall through to the last recorded ownedSha */ }
        if (!ownedSha) return null;
        const recRef = recoveredCheckpointRef(job?.elementInstanceKey);
        if (!recRef) return null;
        // Issue #743: a removed workspace would otherwise surface as `spawn git ENOENT`.
        if (provisioned.workspaceDir && !existsSync(provisioned.workspaceDir)) {
          log.warn(`could not preserve recovery checkpoint ${recRef} — ${WORKSPACE_GONE_MESSAGE} (${provisioned.workspaceDir}); the WIP ref ${ref} is still retained for recovery.`);
          return null;
        }
        try {
          // Fence the recovery promotion against the sha we OBSERVE on the ref now,
          // so a slower/stale activation that observed an older/absent value loses
          // the lease once a newer run moved it, instead of blind-forcing over
          // whatever is current (Copilot review on #296).
          const prevRecSha = await observeRemoteRefSha({ git, ref: recRef });
          // #296 (F7/F10): a bare CAS against the just-observed value is NOT ownership
          // — a superseded activation can observe the newer run's `shaB` here and
          // still overwrite it with its older `ownedShaA`. Mirror the WIP path's
          // `Nano-Checkpoint-Run` ownership check: only overwrite an EXISTING recovery
          // ref when it is POSITIVELY identified as either ours (a re-preservation by
          // this same run) or the run we explicitly superseded (`prior?.runId`). An
          // absent ref is a create-only write. FAIL CLOSED: if the owner cannot be
          // positively identified — the ownership fetch THREW/failed, or the ref
          // carries no `runId` trailer — refuse the overwrite rather than fall through
          // to the CAS, so a transient read failure can never let a stale activation
          // clobber a newer (or unknown) run's recovery point (F10). The WIP ref +
          // TTL remain the fallback in every refused case.
          if (prevRecSha) {
            let ownerRunId = '';
            let ownerKnown = false;
            try { ownerRunId = (await fetchCheckpoint({ git, ref: recRef }))?.runId || ''; ownerKnown = true; } catch { ownerKnown = false; }
            const myRun = String(runId || '');
            const supersededRun = String(prior?.runId || '');
            const mine = ownerKnown && ownerRunId && (ownerRunId === myRun || (supersededRun && ownerRunId === supersededRun));
            if (!mine) {
              const who = !ownerKnown ? 'could not be read (transient)' : (ownerRunId ? `owned by another run (${ownerRunId})` : 'carries no run identity');
              log.warn(`recovery checkpoint ${recRef} ${who} — refusing to overwrite it; the WIP ref ${ref} is still retained for recovery.`);
              return null;
            }
          }
          const r = await pushNamedRef({ git, ref: recRef, sha: ownedSha, expectSha: prevRecSha });
          if (r?.ok) {
            logger.info?.(`${prefix} (${corr}): preserved a durable recovery checkpoint ${recRef}@${ownedSha.slice(0, 12)} (${reason}) — it survives the per-checkpoint WIP cleanup and workspace reaping (the orphan GC deletes it only after its process has finished) so the SLA-cancelled/force-stopped run can be recovered and resumed.`);
            return { ref: recRef, sha: ownedSha };
          }
          if (r?.staleLease) {
            // A newer activation already preserved a recovery point on this ref;
            // keep theirs. Our WIP ref is still retained as a fallback.
            log.warn(`recovery checkpoint ${recRef} was moved by a newer activation — keeping its recovery point; the WIP ref ${ref} is still retained for recovery.`);
            return null;
          }
          log.warn(`could not preserve recovery checkpoint ${recRef} — ${redactToken(r?.error || 'unknown', token)}; the WIP ref ${ref} is still retained for recovery.`);
        } catch (err) {
          log.warn(`could not preserve recovery checkpoint ${recRef} — ${redactToken(oneLineLog(err?.message || err), token)}; the WIP ref ${ref} is still retained for recovery.`);
        }
        return null;
      },
      // #296 (review, r4244827082): re-verify, IMMEDIATELY before the process-scoped
      // `resumeFromCheckpoint` recovery-pointer write, that THIS run still owns the
      // durable recovery ref it just preserved. `preserveRecovery` fences the GIT ref
      // (CAS + `Nano-Checkpoint-Run` ownership), but the subsequent process-scoped
      // variable write is unconditional last-writer-wins: a superseded activation that
      // won its ref earlier can still land its stale pointer AFTER a newer activation
      // (which re-activated the job on lease loss) published its own. Close that
      // residual race by re-observing the recovery ref now and confirming it still
      // resolves to the sha this run preserved AND is still owned by this run (or the
      // run it explicitly superseded) — the same ownership rule the GIT fence applies.
      // FAIL CLOSED: any read failure, a moved/absent ref, or an owner that is not
      // positively this run returns false, so the caller SKIPS the variable write and
      // leaves the newer activation's pointer intact (the pushed ref stays the durable
      // fallback). `expectedSha` is the sha this run's preserveRecovery returned.
      // #296 (review, r4244916101): accept a per-call `signal` and run the git reads
      // on a DEDICATED runner bound to it (AND the recovery deadline). The caller
      // races this against a 5s timeout; without a wired signal the losing branch
      // left the verify's git process live on the 60s runner — untracked by
      // checkpointer.stop()/gc — so recover() returned and the run dir was reaped
      // under a live git. Binding the runner to the per-call signal lets the caller
      // abort+await the verify on timeout so it is SETTLED before cleanup proceeds.
      /** @param {string} expectedSha @param {{ signal?: AbortSignal }} [opts] */
      async verifyRecoveryOwnership(expectedSha, { signal } = {}) {
        try {
          const recRef = recoveredCheckpointRef(job?.elementInstanceKey);
          if (!recRef || !expectedSha) return false;
          // Combine the per-call abort with the recovery-deadline abort so EITHER
          // tears the git down (whichever fires first). AbortSignal.any is Node 20+.
          const signals = [recoveryController.signal, signal].filter(Boolean);
          const combined = signals.length > 1 ? AbortSignal.any(signals) : (signals[0] || undefined);
          const vgit = guardWorkspaceGit(mkGit({ cwd: provisioned.workspaceDir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs, signal: combined }), { workTree: provisioned.workspaceDir, env: gitEnv, origin });
          const curSha = await observeRemoteRefSha({ git: vgit, ref: recRef });
          if (!curSha || curSha !== expectedSha) return false;
          let ownerRunId = '';
          try { ownerRunId = (await fetchCheckpoint({ git: vgit, ref: recRef }))?.runId || ''; } catch { return false; }
          const myRun = String(runId || '');
          const supersededRun = String(prior?.runId || '');
          return Boolean(ownerRunId) && (ownerRunId === myRun || (supersededRun && ownerRunId === supersededRun));
        } catch { return false; }
      },
      // True when the workspace still holds checkpoint content NOT captured by a
      // commit, so the pushed branch does not represent it (an uncommitted restored
      // or working delta that lives only on the WIP ref). The discard-on-ack gate
      // uses this: `gitResult.pushed` alone is not proof the WIP is durable — the
      // agent can push an unrelated commit while restored changes stay uncommitted.
      // Best-effort; on any git error we report "dirty" so the caller KEEPS the ref.
      async hasUncommittedChanges() {
        try {
          const r = await git(['status', '--porcelain', '--untracked-files=all']);
          if (r.status !== 0) return true;
          return (r.stdout || '').trim().length > 0;
        } catch { return true; }
      },
      // Stop snapshotting and wait for in-flight git work (checkpoint + GC) so the
      // run dir can be reaped safely. `close()` is bounded by `closeTimeoutMs` so a
      // force-stopped worker is never held past the supervisor's SIGKILL backstop by
      // the (up to 120s) GC sweep: on the deadline we stop awaiting and let the
      // caller proceed (the in-flight checkpoint git AND the GC sweep are both
      // cancelled by the recovery DEADLINE — abortRecovery() — so the chain settles on
      // its own). The force-stop caller passes only the REMAINING of the one shared
      // force-stop budget, so recovery + this drain never exceed it together. Default
      // 0 = unbounded (normal/failed paths fully drain).
      async close({ timeoutMs = 0 } = {}) {
        const drain = (async () => { await checkpointer.stop(); await gc; })();
        if (!timeoutMs) return drain;
        let t;
        const cap = new Promise((resolve) => { t = setTimeout(resolve, timeoutMs); t?.unref?.(); });
        try { return await Promise.race([drain, cap]); } finally { clearTimeout(t); }
      },
      async discard() {
        await checkpointer.stop();
        try {
          const r = await deleteCp({ git, ref, expectSha: ownedSha });
          if (r?.staleLease) log.debug(`WIP checkpoint ${ref} left intact — the ref moved to a newer activation; not deleting another owner's WIP.`);
          else if (!r?.ok) log.warn(`could not delete WIP checkpoint ${ref} — ${r?.error || 'unknown'}.`);
        } catch (err) {
          log.warn(`could not delete WIP checkpoint ${ref} — ${oneLineLog(err?.message || err)}.`);
        }
      },
      // Delete the ref once the engine has acknowledged the job's completion.
      // Independent of the (by then reaped) workspace: pushes the delete from a
      // throwaway scratch repo with its own askpass helper. Never throws; a ref left
      // behind is reclaimed by the orphan GC once the element instance is terminal.
      async discardAfterAck() {
        await checkpointer.stop();
        await gc;
        if (!originUrl) { log.warn(`could not delete WIP checkpoint ${ref} — workspace had no origin URL; the orphan GC will reclaim it.`); return; }
        let dir = null;
        try {
          dir = mkdtempSync(join(tmpdir(), 'nano-wip-'));
          const gitEnv = { ...(provisioned.gitEnv || process.env), GIT_TERMINAL_PROMPT: '0' };
          delete gitEnv.GIT_ASKPASS;
          delete gitEnv.GIT_TOKEN;
          const askpass = token ? writeAskpass(dir, token) : null;
          if (askpass) { gitEnv.GIT_ASKPASS = askpass; gitEnv.GIT_TOKEN = token; }
          // A plain (non-bare) repo: `safe.bareRepository=explicit` refuses implicit bare dirs.
          const scratch = mkGit({ cwd: dir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs });
          const init = await scratch(['init', '--quiet', '.']);
          if (init.status !== 0) throw new Error(`git init failed: ${oneLineLog(init.stderr || init.stdout || '')}`);
          // Configure origin through the throwaway repo's protected `.git/config`
          // (a 0700 tmpdir) rather than passing `originUrl` positionally to
          // `git push`: `authUrl` preserves any userinfo an author embedded in
          // `repository.url`, and an argv URL would leak those credentials into the
          // push process's argv / `ps` listing. Writing the config file directly
          // keeps the URL off argv entirely (a `git remote add` would still expose
          // it); auth still flows through GIT_ASKPASS (thread 4099558181).
          const escUrl = originUrl.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
          appendFileSync(join(dir, '.git', 'config'), `[remote "origin"]\n\turl = "${escUrl}"\n`);
          const r = await deleteCp({ git: scratch, ref, expectSha: ownedSha });
          if (r?.ok) log.debug(`deleted WIP checkpoint ${ref} after the engine acknowledged completion.`);
          else if (r?.staleLease) log.debug(`WIP checkpoint ${ref} left intact — the ref moved to a newer activation; the orphan GC will reclaim it if needed.`);
          else log.warn(`could not delete WIP checkpoint ${ref} — ${redactToken(r?.error || 'unknown', token)}; the orphan GC will reclaim it.`);
        } catch (err) {
          log.warn(`could not delete WIP checkpoint ${ref} — ${redactToken(oneLineLog(err?.message || err), token)}; the orphan GC will reclaim it.`);
        } finally {
          if (dir) { try { rmSync(dir, { recursive: true, force: true }); } catch { /* best effort */ } }
        }
      },
    };
  } catch (err) {
    log.warn(`WIP checkpoint setup failed — ${oneLineLog(err?.message || err)}; continuing without checkpoints.`);
    return null;
  }
}

/** #623: the restore manifest baseline — the working branch's remote tip, else the
 * prior fallback branch's pushed tip (a re-cut fallback branch has no remote ref). */
export function manifestBaselineTip(workingTip, priorBranchTip) {
  return workingTip || priorBranchTip || '';
}
