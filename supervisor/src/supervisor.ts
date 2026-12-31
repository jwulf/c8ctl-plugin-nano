/**
 * The single-owner supervisor runtime — composes the registry, reconcile cache,
 * capacity-gated activation, dispatch/lock lifecycle, and agentic
 * connection into one Effect program driven by `Schedule` cadences.
 *
 * This is the architectural fix for the duplicated-polling storm: **one process,
 * one event loop** owns polling, per-type capacity accounting, and dispatch, so
 * slot accounting is race-free (unlike K separate `--name` processes each with
 * their own process-wide `singleFlight`).
 *
 * Two concurrent loops run under (optionally) one agentic-connection scope:
 *  - **reconcile** — once per host on a 30s `Schedule.spaced`, rewriting the
 *    `--auto` worker's serviceable types from the cheap cached crawl;
 *  - **activation/dispatch** — compute the serviceable-with-capacity poll set,
 *    race one long-poll per type, claim a slot per collected job in preference order,
 *    and fork its dispatch so the loop keeps filling other free slots while the agent
 *    runs. A job that gets no slot goes straight back to the engine (`hand-back.ts`).
 */
import { Clock, Duration, Effect, Fiber, Ref, Schedule } from "effect";
import { activateWinner, defaultActivationConfig, gatherWindowFor, startPoll, type ActivationConfig, type RoundEnd } from "./activation.ts";
import { defaultDispatchConfig, dispatch, type DispatchConfig } from "./dispatch.ts";
import { makeHandBack } from "./hand-back.ts";
import { monotonicMillis } from "./monotonic.ts";
import { HEAD_START_SPACING_MS, makeHeadStarts, makeOpenPolls } from "./open-polls.ts";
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
}

/**
 * How long an overdue type is asked alone before every type is asked (ms): enough
 * for a slow engine round trip. Paid at most once per wait: no answer ends the wait.
 * Also the length of the longer gather for unheard types. A tick does one or the other,
 * never both (issue #800), so it holds a free slot for at most this plus the normal window.
 * When both are due the gather runs: it asks the overdue types too, for at least as long.
 * A type known to need longer than this is not probed: it is asked ahead of the free slot
 * (`open-polls.ts`, issue #822), and the tick that finds such a poll about to answer gathers.
 */
export const OVERDUE_PROBE_MS = 1_000;

export const defaultSupervisorConfig: SupervisorConfig = {
  activation: defaultActivationConfig,
  dispatch: defaultDispatchConfig,
  reconcileIntervalMs: 30_000,
  idleSpacingMs: 1_000,
  presence: defaultPresenceConfig,
  scope: "",
  reconcileConcurrency: DEFAULT_RECONCILE_CONCURRENCY,
  priority: defaultPriorityConfig,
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
  /** Issue #453: after every reconcile pass that listed the definitions; `failed` > 0 = partial. */
  readonly onReconciled?: (result: { readonly failed: number; readonly total: number }) => void;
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
    const priority = makePriorityTracker(cfg.priority);
    const preferenceOn = cfg.priority.order.length > 0;
    const gatherMs = preferenceOn ? gatherWindowFor(cfg.priority.gatherWindowMs, cfg.activation) : 0;
    /** The gather window of a round that listens for types whose polls keep being cut off. */
    const longGatherMs = gatherWindowFor(Math.max(gatherMs, OVERDUE_PROBE_MS), cfg.activation);
    /**
     * Overdue types a longer gather did not give the probe's time (capped by a small lease, or cut
     * short). Each stays owed its probe until it was asked that long or gave a job: ticks that do
     * not poll it (its worker is busy) change nothing.
     */
    const probeOwed = new Set<string>();
    // The single owner of every activated job without a slot, however it got here.
    const handBack = makeHandBack(deps.engine, logger, priority.waiting);
    const runFork = Effect.runForkWith(yield* Effect.context<never>());
    deps.engine.onLateJobs?.((jobs, lockRemainingMs) => {
      runFork(handBack(jobs, lockRemainingMs));
    });
    const headStarts = makeHeadStarts(OVERDUE_PROBE_MS);
    // Polls that did not answer within their round (issue #822). They never hold a job either.
    const openPolls = makeOpenPolls({
      mark: priority.mark,
      late: (jobs) => handBack(jobs, cfg.activation.initialLockMs),
      answered: headStarts.answered,
      empty: ({ type, asked, failed }, now) => {
        headStarts.empty(type, now, failed);
        // The engine had a whole request to answer: the work is gone. An error says nothing.
        if (!failed) priority.noAnswer(type, asked);
      },
    });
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
          // After the types are published, so "complete" is never reported ahead of them.
          Effect.tap(() =>
            Effect.sync(() => {
              const failed = res.failedKeys.length;
              try { deps.onReconciled?.({ failed, total: res.cache.leavesByKey.size + failed }); } catch { /* advisory */ }
            }),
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

    const onPollError = (type: string, err: { readonly message: string }, retryInMs: number) =>
      logger.warn(`activation error — ${err.message} (type ${type} stays subscribed; retrying in ${retryInMs}ms)`);

    /**
     * Look after the polls no round waits for: stop them when this worker may not lease or no
     * longer serves their type, and ask overdue slow types ahead of the next free slot.
     */
    const tendOpenPolls: Effect.Effect<void> = Effect.gen(function* () {
      const detached = openPolls.detached();
      if (detached.length === 0 && !headStarts.any()) return;
      const now = yield* monotonicMillis;
      const { workers } = yield* deps.registry.get;
      const served = new Set<string>();
      const wanted = new Set<string>();
      for (const w of workers.values()) {
        for (const t of w.types) served.add(t);
        for (const t of priority.overdue([...w.types], now)) if (headStarts.due(t, now)) wanted.add(t);
      }
      const gone = detached.filter((p) => !served.has(p.type));
      if (gone.length > 0) yield* openPolls.close(gone);
      for (const p of openPolls.detached()) wanted.delete(p.type);
      if (openPolls.detached().length === 0 && wanted.size === 0) return;
      if (!(yield* mayPoll)) return yield* openPolls.close(openPolls.detached());
      for (const type of wanted) {
        if (openPolls.get(type)) continue;
        yield* startPoll(deps.engine, { type, freeSlots: 1 }, cfg.activation, openPolls, null, onPollError, fireReadinessOnce, mayPoll);
      }
    });

    // Completes when a round polling `polled` is out of date: a type it does not poll got a
    // free slot. Without it the round could sit behind an idle
    // type's endless empty long-polls while the freed slot stays unused.
    const pollSetChanged = (polled: ReadonlySet<string>): Effect.Effect<void> =>
      Effect.gen(function* () {
        while (true) {
          yield* Effect.sleep(Duration.millis(cfg.idleSpacingMs));
          if ((yield* deps.registry.pollBatch).some((t) => !polled.has(t.type))) return;
          // Another worker may be busy while this round waits.
          yield* tendOpenPolls;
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
          return tendOpenPolls.pipe(Effect.andThen(Effect.suspend(() =>
            Effect.sleep(Duration.millis(headStarts.any() ? Math.min(cfg.idleSpacingMs, HEAD_START_SPACING_MS) : cfg.idleSpacingMs)))));
        }
        const typeSet = new Set(targets.map((t) => t.type));
        // Claim a worker per returned job and fork its dispatch; a job whose slot
        // went to another one is handed back at once.
        // The whole hand-off is uninterruptible: a stop arriving between claims must not leave the
        // rest of the batch neither dispatched nor handed back. Each dispatch itself stays
        // interruptible (`restore`), and a hand-back is bounded by the lease left.
        const dispatchBatch = (jobs: ReadonlyArray<ActivatedJob>, lockLeftMs: number, overdue: ReadonlyArray<string>): Effect.Effect<void> =>
          Effect.uninterruptibleMask((restore) => Effect.gen(function* () {
            const now = yield* monotonicMillis;
            const ordered = priority.order(jobs, (j) => j.type, now, overdue);
            const types = [...new Set(jobs.map((j) => j.type))];
            if (types.length > 1 && preferenceOn) {
              logger.info(`job-type preference: ${priority.explain(ordered[0]!.type, types, now)}`);
            }
            for (const j of ordered) {
              const worker = yield* deps.registry.claim(j.type);
              if (worker) {
                priority.served(j.type);
                headStarts.served(j.type);
                yield* Effect.forkChild(restore(dispatch(dispatchDeps, j, worker)));
              } else {
                yield* handBack([j], lockLeftMs);
              }
            }
          }));
        // `long`: use the longer gather, so every polled type gets a fair chance to answer.
        // `overdue`: types that win a tie on rank, as they would have won a probe.
        const poll = (types: typeof targets, long: boolean, until: Effect.Effect<unknown>, overdue: ReadonlyArray<string> = []): Effect.Effect<{ readonly jobs: ReadonlyArray<ActivatedJob>; readonly end: RoundEnd }> =>
          Effect.gen(function* () {
            let end = "closed" as RoundEnd;
            const names = types.map((t) => t.type);
            // What the round's jobs have left of their lock at worst: the window may have used some.
            const lockLeftMs = cfg.activation.initialLockMs - (long ? longGatherMs : gatherMs);
            const winners = yield* activateWinner(deps.engine, types, cfg.activation, onPollError,
              fireReadinessOnce,
              mayPoll,
              gatherMs,
              until,
              (jobs) => handBack(jobs, lockLeftMs),
              long ? longGatherMs : 0,
              (e) => { end = e; },
              openPolls,
              // Collected jobs belong to dispatchBatch from here on: no yield in between.
            ).pipe(Effect.tap((jobs) => dispatchBatch(jobs, lockLeftMs, overdue)));
            if (winners.length > 0) {
              // A silent type counts as heard only when the longer gather ran to its end.
              priority.heard(long && end === "jobs" ? names : winners.map((j) => j.type), yield* monotonicMillis);
              for (const j of winners) probeOwed.delete(j.type);
            }
            return { jobs: winners, end };
          }).pipe(
            Effect.catch((err) =>
              Effect.sync(() => { logger.warn(`activation error — ${err.message}`); return { jobs: [], end: "closed" as const }; }),
            ),
          );
        const probe = Effect.sleep(Duration.millis(OVERDUE_PROBE_MS));
        const activate: Effect.Effect<void> = Effect.gen(function* () {
          const now = yield* monotonicMillis;
          const names = targets.map((t) => t.type);
          const asked = priority.mark();
          const top = priority.overdue(names, now);
          // Asking a slow type only now cannot succeed within this tick. If its poll is
          // running and should answer in time, gather: every type is asked at once, so the tick keeps to one budget.
          const slow = top.filter(headStarts.isSlow);
          const overdue = top.filter((t) => !slow.includes(t));
          const headStarted = slow.some((t) => headStarts.ripe(openPolls.get(t), now));
          // Decided once per tick: a gather that becomes due during the probe runs next tick. A due
          // gather goes before the probe, so repeated probes can never starve an unheard type. A
          // type still owed a probe is probed first, so the two alternate.
          const long = (headStarted || priority.unheard(names, now)) && targets.length > 1 && !overdue.some((t) => probeOwed.has(t));
          // A type that waited long enough to be next must not lose the slot again just because
          // it answers a moment after the gather window: ask it alone first, briefly.
          if (overdue.length > 0 && !long) {
            const probed = yield* poll(targets.filter((t) => overdue.includes(t.type)), false, probe);
            if (probed.jobs.length > 0) return;
            // No work any more (another host took it): stop aging it, so the slot does not
            // sit through this probe again next round. Not when the admission gate cut the probe off.
            if (probed.end === "until") {
              for (const t of overdue) {
                probeOwed.delete(t);
                priority.noAnswer(t, asked);
              }
            }
          }
          // Only a gather that replaces the probe gives the overdue types its tie-break: after an
          // empty probe their wait is over.
          const { jobs, end } = yield* poll(targets, long, pollSetChanged(typeSet), long ? top : []);
          if (jobs.length > 0) {
            for (const t of slow) if (!jobs.some((j) => j.type === t)) headStarts.missed(t);
          }
          // The longer gather asked the overdue types as well: no answer ends their wait here too,
          // unless it was shorter than a probe (capped by a small lease, or cut short): then they are owed one.
          if (long && jobs.length > 0) {
            const full = end === "jobs" && longGatherMs >= OVERDUE_PROBE_MS;
            for (const t of overdue) {
              if (jobs.some((j) => j.type === t)) continue;
              if (full) priority.noAnswer(t, asked);
              else probeOwed.add(t);
            }
          }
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
      return yield* tick.pipe(Effect.forever);
    }).pipe(Effect.ensuring(openPolls.closeAll));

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

    return { tick, reconcileOnce: doReconcile, run: runWithAgentic, ownership, steerRouter, transcript: ownershipContext.transcript, presence: presenceSink };
  });

// Re-export the surface a JS consumer (c8ctl-plugin.js) needs.
export { Clock, Duration, Effect, Fiber, Ref, Schedule };

