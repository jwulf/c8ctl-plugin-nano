// The supervisor runtime dependencies for `nano work` and the fenced settle seam. Moved from c8ctl-plugin.js.

import { getLogger } from '../lib/paths.mjs';
import { createEngineAuthResolver, defaultXmlCacheRoot, resolveBrokerRestConfig, resolveWorkerEngineBase } from './engine-fetch.mjs';
import { bindJobSettle, loadSupervisorRuntime, withSettlementPendingMarker } from './job-settle.mjs';
import { filterActivationNoise, wrapRawEngineForHealth, wrapReaderForHealth } from './engine-health.mjs';
import { defaultC8RestReader, scanAgentTaskLeaves } from './auto-job-types.mjs';

// #256 review: the SINGLE composition the runner hot path uses to build a job's
// fenced, settlement-pending-aware settle seam — `withSettlementPendingMarker`
// wrapping a `bindJobSettle`-fenced settler. Extracted so the exact production
// wiring (not a test-local reconstruction of it) is exercised by a test: removing
// or mis-wiring either layer here reddens `composeFencedSettleJob`'s coverage.
// @param {{ complete: Function, fail: Function }} settle  the raw per-key engine settle seam
// @param {{ jobKey: string, type?: string, leaseToken?: string }} job  the activation being settled
// @param {(job: object, phase: 'complete'|'fail') => void} onPending  records the stuck settlement
// @returns {{ complete: Function, fail: Function }}
export function composeFencedSettleJob(settle, job, onPending) {
  return withSettlementPendingMarker(bindJobSettle(settle, job), job, onPending);
}

export async function createSupervisorDeps(opts = {}) {
  const {
    runner,
    camunda,
    restConfig,
    authHeaders,
    worker,
    workers = [],
    autoWorkerId,
    autoExtraTypes,
    autoProtocol,
    agenticEndpoint,
    agenticConfig,
    scope = '',
    config,
    fetchImpl,
    env = process.env,
    // A plain JS thunk (Effect-free, monolith-supplied) fired ONCE when the
    // activation loop begins leasing — lifted below into the runtime's
    // `onFirstActivation` Effect. Used as the rolling-reload readiness handshake
    // (#253): stamping readiness only when the runtime is actually serving.
    onFirstActivation,
    // #453: plain JS `({ failed, total }) => void`, called after every reconcile pass.
    onReconciled,
    // #467: plain JS `() => boolean` admission check run before every activation
    // poll/retry (the secret preflight); lifted into the runtime's `admitPoll`.
    admitPoll,
    // #543: optional engine-reachability tracker (`work/engine-health.mjs`) fed by
    // every activation outcome; it also collapses the per-type activation errors.
    engineHealth,
    // #548: worker transport mode (`auto` | `rest` | `falcon`); see work/falcon-engine.mjs.
    transport: transportMode = 'rest',
    falconConnectTimeoutMs,
  } = opts;
  if (!runner || typeof runner.run !== 'function') {
    throw new TypeError('createSupervisorDeps: `runner` must be a raw job runner `{ run(job): Promise<void> }`');
  }

  const rt = await loadSupervisorRuntime();
  const { demand } = await import('../agentic.mjs');
  const { createRawEngineClient } = await import('../supervisor-engine.mjs');
  // Base/auth: the single canonical worker-engine chain (explicit restConfig →
  // profile restAddress → localhost), ALWAYS run through the token same-origin
  // gate — even when a caller pins the base via `restConfig` — so token
  // derivation (env/config REST token, same-origin agentic fallback) is never
  // bypassed. An explicit `restConfig.token` still wins over the gate's derived
  // token; a caller passing only `{ baseUrl }` no longer silently skips auth.
  const gated = resolveBrokerRestConfig(env, {
    baseUrl:
      (restConfig && restConfig.baseUrl) ||
      (camunda ? resolveWorkerEngineBase(camunda, env) : undefined),
  });
  const rc = {
    baseUrl: gated.baseUrl,
    token: (restConfig && restConfig.token) || gated.token,
  };

  // Auth: single source of truth via `createEngineAuthResolver` (issue #315).
  // Precedence: explicit `authHeaders` → bare REST token (`rc.token`) → per-call
  // `camunda.getAuthHeaders()` (covering OAuth, basic auth, and rotating tokens).
  // Shared by BOTH `createRawEngineClient` AND `defaultC8RestReader` so the
  // reconcile reader never drops credentials behind basic/OAuth auth.
  const resolvedAuthHeaders = createEngineAuthResolver({ camunda, token: rc.token, authHeaders, targetUrl: rc.baseUrl });

  const rawEngine = createRawEngineClient({ baseUrl: rc.baseUrl, token: rc.token, authHeaders: resolvedAuthHeaders, worker, fetchImpl, camunda });
  // #548: Falcon push when the engine offers it (auto/falcon), REST otherwise.
  const { selectEngineTransport } = await import('./falcon-engine.mjs');
  const selected = await selectEngineTransport({ mode: transportMode, camunda, rest: rawEngine, worker, connectTimeoutMs: falconConnectTimeoutMs, logger: getLogger() });
  const activeEngine = selected.client;
  const engine = rt.makeEngineClient(engineHealth ? wrapRawEngineForHealth(activeEngine, engineHealth) : activeEngine);
  // `reconcileReader` (a raw `{ searchProcessDefinitionKeys, getProcessDefinitionXml }`)
  // may be injected to override the default keep-alive `httpC8RestReader` — the
  // caller may already hold one, and a test drives the crawl without a socket.
  const rawReader = opts.reconcileReader || (await defaultC8RestReader(rc, { camunda, authHeaders: resolvedAuthHeaders, fetchImpl, xmlCacheRoot: opts.xmlCacheRoot === undefined ? defaultXmlCacheRoot() : opts.xmlCacheRoot }));
  const reconcileReader = rt.makeReconcileReader(engineHealth ? wrapReaderForHealth(rawReader, engineHealth) : rawReader);
  const scan = (xml) => scanAgentTaskLeaves(xml, demand.scanTaskDefinitions, { protocol: autoProtocol });
  const logger = rt.asLogger(engineHealth ? filterActivationNoise(getLogger(), engineHealth) : getLogger());

  const registry = await rt.Effect.runPromise(rt.makeRegistry());
  for (const w of workers) {
    await rt.Effect.runPromise(registry.add(w.id, w.types || [], w.capacity ?? 1));
  }

  const deps = rt.makeSupervisorDeps({
    engine,
    runner: rt.makeJobRunner(runner),
    registry,
    reconcileReader,
    scan,
    logger,
    autoWorkerId,
    autoExtraTypes,
    agenticEndpoint,
    agenticConfig,
    // #797: `config.priority` may be the raw config.json `jobTypePriority` value; normalize it here.
    config: ((c) => (scope ? { ...c, scope } : c))(config && 'priority' in config ? { ...config, priority: rt.resolvePriorityConfig(config.priority) } : config),
    // Lift the plain readiness thunk into an Effect the runtime runs on its own
    // fiber the instant it starts leasing (#253). Effect-free JS in, Effect out —
    // the same "monolith supplies plain JS, TS lifts it" seam as the other ports.
    onFirstActivation:
      typeof onFirstActivation === 'function' ? rt.Effect.sync(onFirstActivation) : undefined,
    onReconciled,
    admitPoll:
      typeof admitPoll === 'function' ? rt.Effect.sync(() => { try { return admitPoll() !== false; } catch { return true; } }) : undefined,
  });

  // The `settle` seam (issue #156, escalation answer (a)): the runner settles a
  // finished job through the SAME engine client the supervisor activates/extends
  // with — one base URL, one (rotating) auth resolver — so a `complete`/`fail`
  // can never drift from the activation's credentials. A plain `ActivatedJob`
  // carries no `job.complete()`/`job.fail()` (unlike the SDK job object), so the
  // supervisor path settles via these `{ complete, fail }` calls. This is the
  // direct analogue of returning `registry` for live worker add/remove: the
  // caller wires it into `runAgentJob`'s completion, replacing the SDK job object.
  // Route through the LIFTED `engine` port (not `rawEngine`) + `Effect.runPromise`
  // so a settle rejection surfaces as the normalized `SupervisorError` the rest of
  // the runtime uses (activate/extendLock), and any future port instrumentation
  // covers the settle path too.
  const settle = {
    // Issue #742: mark the job settling BEFORE the call, so a heartbeat beat due
    // now neither extends nor reports the engine's NOT_FOUND as a lost lock.
    complete: (jobKey, variables, leaseToken) => { rt.markJobSettling?.(jobKey, leaseToken); return rt.Effect.runPromise(engine.complete(jobKey, variables, leaseToken)); },
    // `signal` (issue #814) cancels the request itself, not only the wait for it.
    fail: (jobKey, opts2, { signal } = {}) => { rt.markJobSettling?.(jobKey, opts2?.leaseToken); return rt.Effect.runPromise(engine.fail(jobKey, opts2), { signal }); },
  };

  // Issue #320: a FRESH, lease-fenced ownership check for `fence-check` — the same
  // `extendLock` the heartbeat beats with (a SET to the recovery window, so it is
  // idempotent with the heartbeat), through the same authenticated engine client.
  // Only a definitive loss (`isLeaseLostError`) is `lost`; anything else (429/5xx/
  // network/auth) is `unknown` so the agent retries rather than abandoning.
  const fenceRecoveryWindowMs = config?.dispatch?.recoveryWindowMs ?? rt.defaultDispatchConfig.recoveryWindowMs;
  const FENCE_CHECK_ENGINE_TIMEOUT_MS = Number(opts.fenceCheckTimeoutMs) > 0 ? Number(opts.fenceCheckTimeoutMs) : 20_000; // < the fence-check client's 30s
  const checkLease = (job) =>
    rt.Effect.runPromise(
      engine.extendLock(job.jobKey, fenceRecoveryWindowMs, job.leaseToken).pipe(
        // Bound the renewal so a hung SDK call can't outlive the agent's check
        // (and pile up across retries): the timeout INTERRUPTS the effect, which
        // aborts the adapter's AbortSignal and cancels the SDK request.
        rt.Effect.timeout(FENCE_CHECK_ENGINE_TIMEOUT_MS),
        // A confirmed renewal counts toward the heartbeat's lapse window too, so a
        // fence-check that extended the lock can't be followed by a false `lapsed`.
        rt.Effect.tap(() => rt.recordExternalRenewal(job.jobKey, job.leaseToken)),
        rt.Effect.match({
          onSuccess: () => ({ state: 'held' }),
          onFailure: (err) =>
            rt.isLeaseLostError(err)
              ? { state: 'lost', reason: rt.leaseLostReason(err) }
              : { state: 'unknown', error: err?.message ?? String(err) },
        }),
      ),
    ).catch((err) => ({ state: 'unknown', error: err instanceof Error ? err.message : String(err) }));

  // Issue #551: the activation pool detaches race losers instead of cancelling them; on
  // shutdown abort those detached long-polls so they cannot hold the process open.
  const closeActivations = () => { try { activeEngine.close?.(); } catch { /* best effort */ } };
  // #548: on drain, revoke every Falcon credit (jobs already pushed run to completion).
  const revokeCredits = () => { try { activeEngine.revokeAll?.(); } catch { /* best effort */ } };

  return { deps, registry, settle, checkLease, closeActivations, revokeCredits, transport: { mode: transportMode, active: selected.transport, reason: selected.reason ?? null }, makeSupervisor: rt.makeSupervisor, Effect: rt.Effect, Fiber: rt.Fiber };
}
