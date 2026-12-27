/**
 * The single-owner supervisor runtime — composes the registry, reconcile cache,
 * capacity-gated activation, dispatch/lock lifecycle, parking lot, and agentic
 * connection into one Effect program driven by `Schedule` cadences.
 *
 * This is the architectural fix for the duplicated-polling storm: **one process,
 * one event loop** owns polling, per-type capacity accounting, and dispatch, so
 * slot accounting is race-free (unlike K separate `--name` processes each with
 * their own process-wide `singleFlight`).
 *
 * Three concurrent loops run under (optionally) one agentic-connection scope:
 *  - **reconcile** — once per host on a 30s `Schedule.spaced`, rewriting the
 *    `--auto` worker's serviceable types from the cheap cached crawl;
 *  - **activation/dispatch** — compute the serviceable-with-capacity poll set,
 *    promote a parked job if one fits (after briefly asking the types preferred over
 *    it for work), otherwise race one long-poll per type,
 *    claim a slot for the winner, and fork its dispatch so the loop keeps filling
 *    other free slots while the agent runs;
 *  - **parked leases** — renew the lease of every parked job, and hand back the ones
 *    held too long (see `parking.ts`).
 */
import { Clock, Duration, Effect, Fiber, Ref, Schedule } from "effect";
import { activateWinner, defaultActivationConfig, gatherWindowFor, type ActivationConfig } from "./activation.ts";
import { defaultDispatchConfig, dispatch, type DispatchConfig } from "./dispatch.ts";
import { handBackParked, makeParkedKeeper, makeParkingLot, type ParkingLot } from "./parking.ts";
import { defaultPriorityConfig, describePriority, makePriorityTracker, type PriorityConfig } from "./priority.ts";
import { DEFAULT_RECONCILE_CONCURRENCY, describeErrorWithCause, emptyCache, isAuthError, reconcile, type ReconcileCache } from "./reconcile.ts";

export { describeErrorWithCause };
import {
  superviseAgentic,
  type AgenticConfig,
  type AgenticEndpoint,
  type AgenticHandle,
} from "./agentic.ts";
import {
  makeOwnershipContext,
  makeOwnershipRegistry,
  type OwnershipContext,
  type OwnershipRegistry,
} from "./ownership.ts";
import {
  defaultPresenceConfig,
  installSteerRoute,
  makePresenceSink,
  makeSteerRouter,
  projectPresence,
  resyncPresenceOnEstablish,
  type PresenceConfig,
  type PresenceSink,
  type SteerRouter,
} from "./presence.ts";
import type {
  EngineClient,
  JobRunner,
  Logger,
  ReconcileReader,
  ScanAgentLeaves,
  ActivatedJob,
} from "./ports.ts";
import { noopLogger } from "./ports.ts";
import type { Registry } from "./registry.ts";

export interface SupervisorConfig {
  readonly activation: ActivationConfig;
  readonly dispatch: DispatchConfig;
  /** Reconcile cadence (ms). Once per host — 30s by default. */
  readonly reconcileIntervalMs: number;
  /** How long to idle when no serviceable type has a free slot (ms). */
  readonly idleSpacingMs: number;
  /** Presence-projection cadence (register/heartbeat/deregister over the multiplexed connection). */
  readonly presence: PresenceConfig;
  /** Optional process-id scope narrowing reconcile to one app/network. */
  readonly scope: string;
  /** Max concurrent XML fetches per reconcile pass (issue #445). */
  readonly reconcileConcurrency: number;
  /** Job-type preference when a slot frees up (issue #797). */
  readonly priority: PriorityConfig;
  /** How long an activated job may wait here for a slot before it is handed back to the engine (ms). */
  readonly parkMaxHoldMs: number;
}

/**
 * How long a free slot waits for a better-ranked type's answer before a parked job
 * takes it (ms): enough for one engine round trip, short enough not to idle the slot.
 */
const PREFERRED_PROBE_MS = 250;

/** Bound on handing parked jobs back while the runtime stops (ms). */
const STOP_HAND_BACK_MS = 2_000;

export const defaultSupervisorConfig: SupervisorConfig = {
  activation: defaultActivationConfig,
  dispatch: defaultDispatchConfig,
  reconcileIntervalMs: 30_000,
  idleSpacingMs: 1_000,
  presence: defaultPresenceConfig,
  scope: "",
  reconcileConcurrency: DEFAULT_RECONCILE_CONCURRENCY,
  priority: defaultPriorityConfig,
  parkMaxHoldMs: 120_000,
};

export interface SupervisorDeps {
  readonly engine: EngineClient;
  readonly runner: JobRunner;
  readonly registry: Registry;
  readonly reconcileReader: ReconcileReader;
  readonly scan: ScanAgentLeaves;
  readonly logger?: Logger;
  /** When set, this worker's serviceable types are rewritten from each reconcile. */
  readonly autoWorkerId?: string;
  /**
   * Explicit `--job-type` extras that must ALWAYS be served in addition to the
   * engine-read auto set. Unioned into every reconcile's `setTypes` write so they
   * survive the reconcile that replaces the worker's set with the scan result
   * (otherwise an explicit subscription silently stops being served after the
   * first successful reconcile).
   */
  readonly autoExtraTypes?: ReadonlyArray<string>;
  /** When set, the whole runtime executes inside this agentic connection's scope. */
  readonly agenticEndpoint?: AgenticEndpoint;
  readonly agenticConfig?: AgenticConfig;
  readonly config?: Partial<SupervisorConfig>;
  /**
   * Fired ONCE, on the runtime fiber, the instant the activation loop is about to
   * begin leasing — after reconcile/presence are forked. Readiness is gated on
   * LEASING, NOT on the agentic connection: under agentic, `superviseAgentic`
   * forks the connect→establish cycle as a CHILD fiber and runs this loop
   * concurrently, so the agentic handle may still be connecting when this fires
   * (see the run-site comment). That is deliberate — the leasing loop does not
   * depend on the connection, so a rolling reload needs only "the replacement is
   * leasing". The plugin uses this as its readiness handshake for
   * rolling reload (#253): a bare `Effect.runFork(run)` only *schedules* this
   * fiber and may return before it has executed at all, so stamping readiness in
   * the JS caller's continuation can report a replacement ready before it is
   * serving. Firing from here runs on the fiber itself, so it cannot. It fires
   * BEFORE the first `tick` because the first activation poll can block for the
   * whole long-poll window. Best-effort — never fails the loop.
   */
  readonly onFirstActivation?: Effect.Effect<void>;
  /**
   * Issue #467: admission check run before EVERY activation poll/retry. `false`
   * ends the current activation round with an empty batch (no activateJobs). The
   * plugin wires the secret preflight's synchronous pre-activation check here.
   * The drain/quiesce latch is checked independently. Default: always admit.
   */
  readonly admitPoll?: Effect.Effect<boolean>;
}

export interface Supervisor {
  /** One activation/dispatch iteration — exposed for deterministic testing. */
  readonly tick: Effect.Effect<void>;
  /** One reconcile pass — exposed for deterministic testing. */
  readonly reconcileOnce: Effect.Effect<void>;
  /** Run both loops until interrupted. */
  readonly run: Effect.Effect<never>;
  readonly parking: ParkingLot;
  /**
   * The claim registry (issue #158) — the race-free `instance → jobKeys` source
   * of truth that drives the cockpit's `jobKeys` (replacing the fragile
   * relay-transcript correlation). Exposed so the plugin can seed worker presence
   * (`register`) and tests can assert live ownership.
   */
  readonly ownership: OwnershipRegistry;
  /**
   * The inbound steer router (issue #163). Cockpit → agent bytes ride the one
   * multiplexed connection; the plugin registers a per-instance {@link SteerSink}
   * around each dispatched job so N agents' steer streams never cross.
   */
  readonly steerRouter: SteerRouter;
  /**
   * Outbound transcript sink (issue #173). The plugin streams a running agent's
   * terminal bytes over the SAME multiplexed connection, keyed by explicit
   * `instance`/`jobKey` (never a per-process socket). Best-effort: a frame emitted
   * between a drop and the next reconnect is a harmless no-op, and an endpoint that
   * predates the transcript lane degrades to a no-op.
   */
  transcript(instance: string, jobKey: string, chunk: Uint8Array, processInstanceKey?: string): Effect.Effect<void>;
  /**
   * The presence sink (issue #173). Exposed so the plugin can emit an explicit
   * `deregister` on graceful worker shutdown (the projection otherwise only drops
   * an identity on the next cadence tick after it leaves the registry). Wire-only
   * and best-effort — the registry, seeded via {@link ownership}, stays the source
   * of truth the projection heartbeats.
   */
  readonly presence: PresenceSink;
}

export const makeSupervisor = (deps: SupervisorDeps): Effect.Effect<Supervisor> =>
  Effect.gen(function* () {
    const logger = deps.logger ?? noopLogger;
    const cfg: SupervisorConfig = {
      ...defaultSupervisorConfig,
      ...deps.config,
      activation: { ...defaultActivationConfig, ...deps.config?.activation },
      dispatch: { ...defaultDispatchConfig, ...deps.config?.dispatch },
      priority: { ...defaultPriorityConfig, ...deps.config?.priority },
      presence: { ...defaultPresenceConfig, ...deps.config?.presence },
    };
    const parking = yield* makeParkingLot();
    const priority = makePriorityTracker(cfg.priority);
    const preferenceOn = cfg.priority.order.length > 0;
    const gatherMs = preferenceOn ? gatherWindowFor(cfg.priority.gatherWindowMs, cfg.activation) : 0;
    // Short against the half lock a late activation has left (see `makeParkedKeeper`); a pass
    // with nothing due costs no engine call.
    const keepIntervalMs = Math.max(1, Math.min(1_000, Math.floor(cfg.activation.initialLockMs / 15)));
    const keepParked = makeParkedKeeper(parking, deps.engine, {
      // At least the lock dispatch sets: a renewal still in flight at promotion must never
      // shorten a running job's lease below what its heartbeats assume.
      lockMs: Math.max(cfg.activation.initialLockMs, 2 * cfg.dispatch.extendIntervalMs, cfg.dispatch.recoveryWindowMs),
      maxHoldMs: cfg.parkMaxHoldMs,
      intervalMs: keepIntervalMs,
      callTimeoutMs: Math.max(1, Math.min(5_000, Math.floor(cfg.activation.initialLockMs / 6))),
    }, logger);
    logger.info(`job-type preference: ${describePriority(cfg.priority)}`);
    const cacheRef = yield* Ref.make<ReconcileCache>(emptyCache);

    // Ownership plane (issue #158). The registry is the source of truth; the
    // context mirrors mutations onto whichever agentic handle is live now, read
    // from a stable slot that `superviseAgentic` swaps on reconnect.
    const ownership = yield* makeOwnershipRegistry();
    const handleRef = yield* Ref.make<AgenticHandle | null>(null);
    const supervised = { currentHandle: Ref.get(handleRef) };
    const ownershipContext: OwnershipContext = makeOwnershipContext(ownership, supervised, logger);

    // Presence plane (issue #163). One multiplexed connection carries every
    // supervised agent: the presence-projection fiber derives register/heartbeat/
    // deregister from the registry, and the steer router fans inbound bytes back
    // to the right agent — all keyed by explicit instance over the single socket.
    const presenceSink = makePresenceSink(supervised, logger);
    // The announced-instance set for the presence projection. Owned here (not
    // inside `projectPresence`) so `resyncPresenceOnEstablish` can reset it on
    // every (re)connect, re-`register`ing all owned instances over the fresh
    // handle — closing the connect-after-first-tick race (#192) where the initial
    // register was emitted into a still-null `currentHandle` and silently lost.
    const presenceKnownRef = yield* Ref.make<ReadonlySet<string>>(new Set());
    const steerRouter = yield* makeSteerRouter(logger);

    // Readiness handshake latch (#253). The rolling reload waits for a fresh
    // replacement to stamp `readyAt` before draining the next worker, so readiness
    // must mean "this worker can actually lease" — NOT merely "the loop fiber is
    // scheduled". It fires exactly once, the first time the activation loop has a
    // successful activation response (#340 review; empty batch counts),
    // guarded by this one-shot latch. See `fireReadinessOnce`.
    const readinessFiredRef = yield* Ref.make(false);
    // Fire the readiness handshake at most once. Best-effort: a failure — or a
    // DEFECT thrown by the injected thunk (e.g. the plugin's `writeActivity()`
    // hitting an fs error) — must only delay readiness, never terminate the
    // activation loop, so both are swallowed. `getAndSet` is the atomic one-shot
    // gate: the first caller sees `false` and fires; every later caller sees `true`
    // and no-ops.
    const admit: Effect.Effect<boolean> = deps.admitPoll ?? Effect.succeed(true);
    const mayPoll: Effect.Effect<boolean> = deps.registry.quiescing.pipe(
      Effect.flatMap((q) => (q ? Effect.succeed(false) : admit)),
      Effect.catchCause(() => Effect.succeed(true)),
    );
    const fireReadinessOnce: Effect.Effect<void> = deps.onFirstActivation
      ? Ref.getAndSet(readinessFiredRef, true).pipe(
          Effect.flatMap((already) =>
            already
              ? Effect.void
              : deps.onFirstActivation!.pipe(
                  Effect.catchDefect((defect) =>
                    Effect.sync(() =>
                      logger.warn(`readiness handshake failed (ignored) — ${String(defect)}`),
                    ),
                  ),
                  Effect.ignore,
                ),
          ),
        )
      : Effect.void;

    const dispatchDeps = {
      engine: deps.engine,
      runner: deps.runner,
      registry: deps.registry,
      logger,
      config: cfg.dispatch,
      ownership: ownershipContext,
    };

    // Reconcile against the *current* cache each pass and publish job types.
    // Issue #466: an auth failure (401/403) is not transient, so back off instead of
    // re-hitting the engine every pass (repeated 401s can get the worker's IP banned
    // by fail2ban). After k consecutive auth failures, skip the next
    // min(2^(k-1) - 1, AUTH_BACKOFF_MAX_SKIP) passes; any non-auth outcome resets.
    let authFailures = 0;
    let authSkipRemaining = 0;
    let authFailedThisPass = false;
    const AUTH_BACKOFF_MAX_SKIP = 15;
    const noteAuthFailure = (): void => {
      authFailedThisPass = true;
      authFailures += 1;
      authSkipRemaining = Math.min(2 ** Math.min(authFailures - 1, 30) - 1, AUTH_BACKOFF_MAX_SKIP);
    };
    const doReconcileOnce = Ref.get(cacheRef).pipe(
      Effect.flatMap((prev) => reconcile(deps.reconcileReader, deps.scan, prev, cfg.scope, cfg.reconcileConcurrency)),
      Effect.flatMap((res) =>
        Ref.set(cacheRef, res.cache).pipe(
          Effect.tap(() =>
            res.failedKeys.length > 0
              ? Effect.sync(() => {
                  // A partial pass whose failures include a 401/403 still counts toward
                  // the auth backoff (PR #564 review): cache/type updates are kept, but
                  // the denied XML fetches must not repeat every pass.
                  if ((res.errors ?? (res.error ? [res.error] : [])).some(isAuthError)) noteAuthFailure();
                  logger.warn(
                    `reconcile partial — ${res.failedKeys.length} definition(s) not fetched (${res.error ? describeErrorWithCause(res.error) : "unknown error"}); kept ${res.fetchedKeys.length} newly fetched, serving ${res.cache.jobTypes.length} job type(s); retrying the rest next pass`,
                  );
                })
              : Effect.void,
          ),
          Effect.flatMap(() =>
            deps.autoWorkerId
              ? deps.registry.get.pipe(
                  Effect.flatMap((state) => {
                    // An INCOMPLETE pass (some XML not fetched) only ADDS types: the
                    // worker's current set (e.g. startup discoveries) is kept until a
                    // complete pass can prove a type stale (PR #450 review).
                    const current =
                      res.failedKeys.length > 0 ? [...(state.workers.get(deps.autoWorkerId!)?.types ?? [])] : [];
                    return deps.registry.setTypes(
                      deps.autoWorkerId!,
                      Array.from(new Set([...current, ...res.cache.jobTypes, ...(deps.autoExtraTypes ?? [])])),
                    );
                  }),
                )
              : Effect.void,
          ),
        ),
      ),
      Effect.catch((err) =>
        Effect.sync(() => {
          // Issue #315: a 401/403 from reconcile is an auth-misconfiguration error,
          // not a transient network blip — surface a loud, distinct warning so an
          // `--auto` worker serving 0 job types doesn't look like a routine skip.
          if (isAuthError(err)) {
            noteAuthFailure();
            logger.warn(
              `RECONCILE AUTH FAILED (check profile credentials / NANO_REST_TOKEN) — ${describeErrorWithCause(err)}; job-type set NOT updated${deps.autoWorkerId ? " (--auto worker may be serving 0 job types)" : ""}`,
            );
          } else {
            logger.warn(`reconcile skipped — ${describeErrorWithCause(err)} (keeping current job-type set)`);
          }
        }),
      ),
    );
    const doReconcile: Effect.Effect<void> = Effect.suspend(() => {
      if (authSkipRemaining > 0) {
        authSkipRemaining -= 1;
        return Effect.void;
      }
      authFailedThisPass = false;
      return doReconcileOnce.pipe(
        Effect.tap(() => Effect.sync(() => { if (!authFailedThisPass) authFailures = 0; })),
      );
    });

    // Completes when a round polling `polled` is out of date: a type it does not poll got a
    // free slot, or a parked job can start. Without it the round could sit behind an idle
    // type's endless empty long-polls while the freed slot stays unused.
    const pollSetChanged = (polled: ReadonlySet<string>): Effect.Effect<void> =>
      Effect.gen(function* () {
        while (true) {
          yield* Effect.sleep(Duration.millis(keepIntervalMs));
          const open = (yield* deps.registry.pollBatch).map((t) => t.type);
          if (open.some((t) => !polled.has(t))) return;
          if (yield* parking.peekFor(new Set(open))) return;
        }
      });

    const tick: Effect.Effect<void> = deps.registry.pollBatch.pipe(
      Effect.flatMap((targets) => {
        if (targets.length === 0) {
          // Zero serviceable-with-capacity types → nothing to lease this tick, so
          // do NOT stamp readiness (#253). An --auto worker whose initial engine
          // read failed starts with zero types and fills them in on a later
          // reconcile; stamping readiness here would let the rolling reload drain
          // the next worker while this replacement has no pollers and cannot lease
          // anything — defeating the one-at-a-time guarantee. It becomes ready on
          // the first tick that actually has a poll set (below).
          return Effect.sleep(Duration.millis(cfg.idleSpacingMs));
        }
        const typeSet = new Set(targets.map((t) => t.type));
        // Claim a worker per returned job and fork its dispatch; a job whose slot
        // was raced away goes to the parking lot (promote-on-slot-free), never failed.
        const dispatchBatch = (jobs: ReadonlyArray<ActivatedJob>): Effect.Effect<void> =>
          Effect.gen(function* () {
            const now = yield* Clock.currentTimeMillis;
            const ordered = priority.order(jobs, (j) => j.type, now);
            // Types with parked work competed too (a round that polled past them).
            const types = [...new Set([...jobs, ...(yield* parking.entries).map((p) => p.job)].map((j) => j.type))];
            if (jobs.length > 0 && types.length > 1 && preferenceOn) {
              logger.info(`job-type preference: ${priority.explain(ordered[0]!.type, types, now)}`);
            }
            for (const j of ordered) {
              const worker = yield* deps.registry.claim(j.type);
              if (worker) {
                priority.served(j.type);
                yield* Effect.forkChild(dispatch(dispatchDeps, j, worker));
              } else {
                priority.waiting(j.type, now);
                // The gather window may already have used that much of the lock.
                yield* parking.park(j, cfg.activation.initialLockMs - gatherMs);
              }
            }
          });
        const poll = (types: typeof targets, until?: Effect.Effect<unknown>): Effect.Effect<number> =>
          activateWinner(deps.engine, types, cfg.activation, (type, err, retryInMs) =>
            logger.warn(`activation error — ${err.message} (type ${type} stays subscribed; retrying in ${retryInMs}ms)`),
            fireReadinessOnce,
            mayPoll,
            gatherMs,
            until,
          ).pipe(
            Effect.flatMap((winners) => dispatchBatch(winners).pipe(Effect.as(winners.length))),
            Effect.catch((err) =>
              Effect.sync(() => { logger.warn(`activation error — ${err.message}`); return 0; }),
            ),
          );
        const probe = Effect.sleep(Duration.millis(Math.max(gatherMs, PREFERRED_PROBE_MS)));
        const activate: Effect.Effect<void> = Effect.gen(function* () {
          const now = yield* Clock.currentTimeMillis;
          // A served type may still have parked jobs: their wait goes on.
          for (const p of yield* parking.entries) priority.waiting(p.job.type, now);
          const rank = (type: string) => priority.rank(type, now);
          const best = yield* parking.peekFor(typeSet, rank);
          // A type that waited long enough to be next must not lose the slot again just because
          // it answers a moment after the gather window: ask it alone first, briefly.
          const contenders = (best ? targets.filter((t) => rank(t.type) < rank(best.job.type)) : targets).map((t) => t.type);
          const overdue = contenders.length > 0 ? priority.overdue(contenders, now) : [];
          if (overdue.length > 0 && (yield* poll(targets.filter((t) => overdue.includes(t.type)), probe)) > 0) return;
          if (!best) {
            yield* poll(targets, pollSetChanged(typeSet));
            return;
          }
          // A parked job must not take the slot from a better type whose work arrived
          // meanwhile: ask those types first, briefly. The parked job stays in the lot
          // (its lease is renewed there) and takes the slot if none of them answers.
          const better = targets.filter((t) => rank(t.type) < rank(best.job.type));
          if (better.length > 0) yield* poll(better, probe);
          const parked = yield* parking.takeFor(typeSet, rank);
          if (!parked) return;
          const worker = yield* deps.registry.claim(parked.job.type);
          if (!worker) return yield* parking.repark(parked);
          priority.served(parked.job.type);
          yield* Effect.forkChild(dispatch(dispatchDeps, parked.job, worker));
        });
        // Readiness is LEASING-gated (#253) AND activation-proven (#340 review):
        // the one-shot handshake fires only after the engine answers an
        // activation request successfully (an empty batch counts), via
        // `activateWinner`'s onPollSuccess — NOT merely when the poll set is
        // non-empty, so a replacement whose polls all fail never reads ready.
        return activate;
      }),
    );

    const run: Effect.Effect<never> = Effect.gen(function* () {
      // Issue #323: the reconcile result is only ever applied through
      // `autoWorkerId`, so a worker with an explicit job-type list skips the loop
      // entirely (no process-definition crawl, no 30s idle polls).
      if (deps.autoWorkerId) {
        yield* Effect.forkChild(doReconcile.pipe(Effect.repeat(Schedule.spaced(Duration.millis(cfg.reconcileIntervalMs)))));
      }
      // Presence projection (issue #163): heartbeat every registered instance over
      // the one multiplexed connection on a Schedule cadence, announcing/dropping
      // identities as workers join/leave the registry. Only meaningful with a live
      // connection, so it is forked alongside the loops inside the agentic scope.
      if (deps.agenticEndpoint) {
        yield* Effect.forkChild(projectPresence(ownership, presenceSink, presenceKnownRef, cfg.presence));
      }
      // The activation loop is about to run ON this fiber — imports and the SDK
      // client were built before `runFork`, and reconcile/presence are forked.
      //
      // Readiness is stamped by `tick` on the first NON-EMPTY poll set, NOT here
      // at loop entry (#253 review). The rolling reload waits for a replacement to
      // report ready before draining the next worker, so readiness must mean "this
      // worker can actually lease" — a serviceable-with-capacity type. An --auto
      // worker whose initial engine read failed enters the loop with ZERO types;
      // stamping readiness unconditionally here would let the reload drain the next
      // worker while this replacement has no activation pollers and cannot lease
      // anything, breaking the one-at-a-time guarantee. Gating on the first
      // non-empty tick fixes that: the worker becomes ready the moment reconcile
      // fills its types and it begins leasing; if types never arrive it never
      // stamps ready and the daemon's bounded ready-timeout advances the roll.
      //
      // Readiness is also deliberately gated on LEASING, NOT on the agentic
      // connection. Under agentic, `superviseAgentic` forks the connect→establish
      // cycle as a CHILD fiber and runs this `run` concurrently, so the agentic
      // handle may still be connecting when the first tick leases. That is correct:
      // the activation/leasing loop does not depend on the agentic connection
      // (presence/steer resync themselves once the handle opens, and a job leased
      // before the connection is up degrades gracefully), so a rolling reload's
      // one-at-a-time guarantee needs only "the replacement is leasing", not "the
      // replacement's agentic socket is up". Gating readiness on `onEstablished`
      // would instead let a slow/failing connect stall the roll (only the bounded
      // ready-timeout would rescue it) for a dependency leasing does not have — so
      // we intentionally do NOT do that (#253 review).
      // A batch that answered after its round ended and that no poll took in time joins the
      // parking lot like any other job without a slot: renewed, aged, promoted or handed back.
      const runSync = Effect.runSyncWith(yield* Effect.context<never>());
      deps.engine.onLateJobs?.((jobs, lockRemainingMs) => {
        for (const j of jobs) {
          runSync(
            Clock.currentTimeMillis.pipe(
              Effect.tap((now) => Effect.sync(() => priority.waiting(j.type, now))),
              Effect.andThen(parking.park(j, lockRemainingMs)),
            ),
          );
        }
      });
      yield* Effect.forkChild(
        Effect.sleep(Duration.millis(keepIntervalMs)).pipe(
          Effect.andThen(deps.registry.quiescing),
          Effect.flatMap(keepParked),
          Effect.forever,
        ),
      );
      return yield* tick.pipe(
        Effect.forever,
        // Stopping: give parked jobs back instead of leaving them locked by a dead worker.
        Effect.ensuring(
          Effect.sync(() => deps.engine.onLateJobs?.(null)).pipe(
            Effect.andThen(parking.entries),
            Effect.flatMap((jobs) => handBackParked(parking, deps.engine, jobs, STOP_HAND_BACK_MS, "the worker is stopping", logger)),
          ),
        ),
      );
    });

    const runWithAgentic: Effect.Effect<never> = deps.agenticEndpoint
      ? (superviseAgentic(
          deps.agenticEndpoint,
          logger,
          handleRef,
          // On establish, install the inbound steer router AND re-assert presence.
          //
          // The AgenticEmitClient owns reconnect + wire-level replay (#186): on a
          // transient socket flap it re-emits presence and re-claims every active
          // job from its write-through shadow, WITHOUT surfacing here — so this
          // hook fires once per live handle, not per physical reconnect, and the
          // steer router (installed once) persists across the client's internal
          // reconnects via the shared route holder.
          //
          // But the shadow only replays what was actually written to it, and the
          // projection's initial `register` is a silent no-op (never reaching the
          // shadow) if it ticks before `currentHandle` is set on the first open
          // (#192). So re-assert presence here — reset the announced set and
          // project one step over the now-live handle — guaranteeing every owned
          // instance is `register`ed once the socket is up. `register` is an
          // idempotent presence-store upsert, so this is safe on every establish.
          (handle) =>
            installSteerRoute(handle, steerRouter, logger).pipe(
              Effect.flatMap(() =>
                resyncPresenceOnEstablish(ownership, presenceSink, presenceKnownRef),
              ),
            ),
          run,
          deps.agenticConfig,
        ) as Effect.Effect<never>)
      : run;

    return { tick, reconcileOnce: doReconcile, run: runWithAgentic, parking, ownership, steerRouter, transcript: ownershipContext.transcript, presence: presenceSink };
  });

// Re-export the surface a JS consumer (c8ctl-plugin.js) needs.
export { Clock, Duration, Effect, Fiber, Ref, Schedule };

