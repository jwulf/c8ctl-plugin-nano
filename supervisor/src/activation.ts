/**
 * Capacity-gated **batched** activation loop (direct `POST /v2/jobs/activation`,
 * not the SDK).
 *
 * Activation is **per type** — there is no multiplexed poll. For every type that
 * a registered worker can service AND that has a free slot **at request time**,
 * we hold one long-poll sized to that type's own free-slot count
 * (`maxJobsToActivate = clamp(freeSlots, 1, maxBatchPerType)`), so one round can
 * saturate a hot type's idle workers instead of filling them one-per-round by
 * pipelining. We race those K polls: the first to hand back a **batch** ends the
 * round (after an optional preference gather window, issue #797), every batch that
 * arrived by then is returned, and the remaining polls are detached to finish their
 * current request (`open-polls.ts`, issue #822) or, without that registry, **interrupted**
 * (Effect fiber interruption cancels the pending long-poll).
 *
 * The over-pull bound is **per type** "at most that type's own batch"
 * (`maxBatchPerType`). Since issue #797 no batch a poll handed back is dropped:
 * the caller orders the collected jobs by the configured job-type preference
 * (`priority.ts`), dispatches what has a slot and hands the rest back to the engine
 * at once (`hand-back.ts`). A poll that resolves with jobs after it was interrupted
 * comes back through `EngineClient.onLateJobs` and is handed back the same way.
 */
import { Deferred, Duration, Effect } from "effect";
import { monotonicMillis } from "./monotonic.ts";
import { makeOpenPolls, type OpenPoll, type OpenPolls } from "./open-polls.ts";
import { SupervisorError, type ActivatedJob, type EngineClient } from "./ports.ts";

export interface ActivationConfig {
  /** Long-poll request timeout per activation call (ms). */
  readonly requestTimeoutMs: number;
  /** Short initial lock applied to any activated job (ms) — the crash-safety net. */
  readonly initialLockMs: number;
  /** Spacing before re-polling a type that returned nothing (ms). 0 relies on the server long-poll. */
  readonly emptyPollBackoffMs: number;
  /**
   * Floor on how often ONE type may be re-polled after an empty answer (ms). An
   * empty poll that returned sooner than this (the engine answered instead of
   * holding the long-poll) waits out the remainder, so a server that stops
   * honouring `requestTimeout` can't turn every type into a hot loop. A normal
   * long-poll takes longer than the floor and is re-issued immediately.
   */
  readonly minEmptyPollIntervalMs: number;
  /** First retry delay after a type's poll fails (ms); doubles per consecutive failure. */
  readonly errorBackoffInitialMs: number;
  /** Cap on the per-type retry delay after consecutive poll failures (ms). */
  readonly errorBackoffMaxMs: number;
  /**
   * Upper bound on `maxJobsToActivate` for any single type's activation, even
   * when that type has more free slots. Bounds a single hot type's extra batch
   * from starving variety and caps net over-pull per round. Clamped to ≥1.
   */
  readonly maxBatchPerType: number;
  /**
   * Jitter fraction (0..1) applied to every error-retry delay (issue #551): the
   * delay is `errorBackoffFor(n) × (1 − jitter × random)`, so it never exceeds the
   * cap and a fleet whose polls all failed at once (engine restart) doesn't retry
   * in lock-step. 0 disables jitter. Optional; absent == the default (0.5).
   */
  readonly errorBackoffJitter?: number;
}

export const defaultActivationConfig: ActivationConfig = {
  requestTimeoutMs: 10_000,
  initialLockMs: 15_000,
  emptyPollBackoffMs: 0,
  minEmptyPollIntervalMs: 1_000,
  errorBackoffInitialMs: 1_000,
  errorBackoffMaxMs: 30_000,
  maxBatchPerType: 10,
  errorBackoffJitter: 0.5,
};

/** `errorBackoffFor` with subtractive jitter: in `[base × (1 − jitter), base]`, never above the cap. */
export const jitteredErrorBackoff = (consecutiveFailures: number, cfg: ActivationConfig, random: number): number => {
  const base = errorBackoffFor(consecutiveFailures, cfg);
  const jitter = Math.min(1, Math.max(0, cfg.errorBackoffJitter ?? 0.5));
  const r = Math.min(1, Math.max(0, random));
  return Math.round(base * (1 - jitter * r));
};

/** Called each time one type's poll fails and is about to be retried. */
export type PollErrorHandler = (type: string, error: SupervisorError, retryInMs: number) => void;

/** Delay before retry N (1-based) of a failing type: initial × 2^(N-1), capped. */
export const errorBackoffFor = (consecutiveFailures: number, cfg: ActivationConfig): number =>
  Math.min(
    Math.max(0, cfg.errorBackoffMaxMs),
    Math.max(0, cfg.errorBackoffInitialMs) * 2 ** Math.max(0, Math.min(consecutiveFailures - 1, 30)),
  );

/** One serviceable type with its current free-slot count (the batch size to request). */
export interface PollTarget {
  readonly type: string;
  readonly freeSlots: number;
}

/**
 * One type's long-poll, repeating on an empty return until it yields a non-empty
 * batch. `poll.maxJobs` is the per-type batch size (already clamped by the caller). Once
 * the poll is detached (no round waits for it) it ends after its current request.
 */
const activateType = (
  engine: EngineClient,
  poll: OpenPoll,
  mark: () => number,
  cfg: ActivationConfig,
  onPollError: PollErrorHandler,
  onPollSuccess: Effect.Effect<void>,
  mayPoll: Effect.Effect<boolean>,
): Effect.Effect<ReadonlyArray<ActivatedJob>> =>
  // A poll ERROR must never end this loop. `raceAll` only fails once EVERY branch
  // has failed, so a branch that exits on error silently drops its type from the
  // round: after an engine restart the worker kept polling only the few types
  // whose poll happened to straddle the outage, until one of THEM got a job. So
  // a failed poll is reported and retried with capped exponential backoff — the
  // type stays subscribed, and a dead engine is probed at a falling rate instead
  // of hammered. Interruption (this type lost the race) is not a failure and
  // still ends the loop immediately.
  Effect.gen(function* () {
    const type = poll.type;
    let consecutiveFailures = 0;
    let admitted = true; // `activateWinner` checked the gate for the first poll.
    while (true) {
      // Issue #467: re-check the admission gate before EVERY later poll and retry, so a
      // worker that becomes blocked (drain latch, secret preflight) mid-round ends
      // the round with an empty batch instead of polling on and leasing jobs.
      if (!admitted && !(yield* mayPoll)) return [];
      admitted = false;
      const startedAt = yield* monotonicMillis;
      poll.startedAt = startedAt;
      poll.asked = mark();
      poll.onWire = true;
      const result = yield* engine
        .activate({
          type,
          maxJobsToActivate: poll.maxJobs,
          requestTimeoutMs: cfg.requestTimeoutMs,
          lockMs: cfg.initialLockMs,
        })
        // A defect is one more way to fail: the poll must not die and stay registered.
        .pipe(Effect.catchDefect((d) => Effect.fail(new SupervisorError(String(d), d))), Effect.result);
      poll.onWire = false;
      poll.failed = result._tag === "Failure";
      if (result._tag === "Failure") {
        consecutiveFailures += 1;
        const random = yield* Effect.sync(() => Math.random());
        const retryInMs = jitteredErrorBackoff(consecutiveFailures, cfg, random);
        onPollError(type, result.failure, retryInMs);
        if (poll.take === null) return [];
        yield* Effect.sleep(Duration.millis(retryInMs));
        continue;
      }
      consecutiveFailures = 0;
      const jobs = result.success;
      if (jobs.length > 0) {
        // Return a batch WITHOUT suspending (issue #551): the activation pool only keeps a
        // delivered batch recoverable until the end of the tick it resolved in, so the race
        // must record it before anything can yield. The
        // readiness hook for a non-empty batch runs in `activateWinner`, after the race.
        return jobs;
      }
      // #340 review: a SUCCESSFUL activation response (empty included) is the
      // only proof this worker can actually lease — fire the readiness hook here.
      yield* onPollSuccess;
      if (poll.take === null) return [];
      const elapsedMs = (yield* monotonicMillis) - startedAt;
      const waitMs = Math.max(cfg.emptyPollBackoffMs, cfg.minEmptyPollIntervalMs - elapsedMs);
      if (waitMs > 0) {
        yield* Effect.sleep(Duration.millis(waitMs));
      }
    }
  });

/** Start a poll of `target` for `take` (`null`: ahead of any round) and register it in `open`. */
export const startPoll = (
  engine: EngineClient,
  target: PollTarget,
  cfg: ActivationConfig,
  open: OpenPolls,
  take: OpenPoll["take"],
  onPollError: PollErrorHandler,
  onPollSuccess: Effect.Effect<void>,
  mayPoll: Effect.Effect<boolean>,
): Effect.Effect<OpenPoll> =>
  Effect.suspend(() => {
    const poll: OpenPoll = {
      type: target.type, ahead: take === null, maxJobs: batchSizeFor(target.freeSlots, cfg), onWire: false, startedAt: 0, asked: 0, failed: false, take,
    };
    return open
      .start(poll, activateType(engine, poll, open.mark, cfg, onPollError, onPollSuccess, mayPoll))
      .pipe(Effect.as(poll));
  });

/** Scheduler turns a round waits after the first batch for polls that answered in the same instant. */
const SAME_INSTANT_YIELDS = 4;

/** The batch size to request for a target: its free-slot count, clamped to `[1, cap]`. */
export const batchSizeFor = (freeSlots: number, cfg: ActivationConfig): number =>
  Math.min(Math.max(1, freeSlots), Math.max(1, cfg.maxBatchPerType));

/**
 * The gather window actually used: at most a third of the initial lock, so waiting
 * for other types never costs the jobs already collected their lease.
 */
export const gatherWindowFor = (gatherWindowMs: number, cfg: ActivationConfig): number =>
  Math.max(0, Math.min(gatherWindowMs, Math.floor(cfg.initialLockMs / 3)));

/**
 * Why a round ended: a batch arrived and the whole gather ran (`jobs`), `until` completed
 * first (`until`), or the admission gate closed (`closed`). A batch that arrives in the same
 * instant as `until` is still returned, but without a gather: a silent type was then not
 * given the time to answer.
 */
export type RoundEnd = "jobs" | "until" | "closed";

/**
 * Hold one long-poll per serviceable-with-capacity target and race them. Resolves
 * with **every batch collected** by the round: the first type to answer with jobs
 * ends the round, after an optional `gatherWindowMs` in which other types' answers
 * are still collected (issue #797: so a preferred type answering a moment later can
 * be compared). A batch is recorded the instant its poll returns, so two types
 * answering together both reach the caller: an activated job is never dropped
 * because another type won (the caller dispatches by preference and hands back
 * the rest). `targets` MUST be
 * non-empty — the caller gates on capacity and only polls when there is a slot.
 *
 * `until` bounds the wait for the FIRST batch (default: none): when it completes first,
 * the round resolves empty. The caller passes a short sleep to ask preferred types for
 * work before a slot goes elsewhere, and a capacity watch to end a round whose poll set
 * went out of date (a slot freed on a type this round does not poll).
 *
 * `minListenMs` lengthens the gather so that polling lasts at least this long from its
 * START (the first requests, after the admission check; `until` starts there too); a first
 * batch that arrives later than that only gets the `gatherWindowMs`.
 *
 * `onInterrupted` receives the jobs already collected when the round itself is
 * interrupted (the worker stops during the gather window).
 *
 * `onEnd` is told why the round ended, before it resolves.
 *
 * With `open`, a type that already has a poll running is not asked again: the round takes
 * that poll over. Requests still unanswered at the end stay open, detached, unless the
 * admission gate closed. Without it they are interrupted.
 */
export const activateWinner = (
  engine: EngineClient,
  targets: ReadonlyArray<PollTarget>,
  cfg: ActivationConfig,
  onPollError: PollErrorHandler = () => {},
  onPollSuccess: Effect.Effect<void> = Effect.void,
  mayPoll: Effect.Effect<boolean> = Effect.succeed(true),
  gatherWindowMs = 0,
  until?: Effect.Effect<unknown>,
  onInterrupted: (jobs: ReadonlyArray<ActivatedJob>) => Effect.Effect<void> = () => Effect.void,
  minListenMs = 0,
  onEnd: (end: RoundEnd) => void = () => {},
  open?: OpenPolls,
): Effect.Effect<ReadonlyArray<ActivatedJob>, SupervisorError> => {
  if (targets.length === 0) {
    return Effect.die(new Error("activateWinner: no serviceable-with-capacity types to poll"));
  }
  const windowMs = gatherWindowFor(gatherWindowMs, cfg);
  const listenMs = gatherWindowFor(minListenMs, cfg);
  const collected: ActivatedJob[] = [];
  const registry = open ?? makeOpenPolls({ mark: () => 0, late: onInterrupted, answered: () => {}, empty: () => {} });
  const polls: OpenPoll[] = [];
  return Effect.gen(function* () {
    // One admission check for the first poll of every type, before any clock starts: time spent
    // here is not time a type had to answer.
    if (!(yield* mayPoll)) {
      onEnd("closed");
      return [];
    }
    const startedAt = yield* monotonicMillis;
    const first = yield* Deferred.make<RoundEnd>();
    const take = (jobs: ReadonlyArray<ActivatedJob>) => {
      // Record synchronously, in the same step the poll returned.
      collected.push(...jobs);
      return Deferred.succeed(first, jobs.length > 0 ? "jobs" : "closed");
    };
    for (const t of targets) {
      const running = registry.get(t.type);
      if (running) {
        running.maxJobs = batchSizeFor(t.freeSlots, cfg);
        running.take = take;
        polls.push(running);
      } else {
        polls.push(yield* startPoll(engine, t, cfg, registry, take, onPollError, onPollSuccess, mayPoll));
      }
    }
    const end = yield* until === undefined
      ? Deferred.await(first)
      : Effect.raceFirst(Deferred.await(first), until.pipe(Effect.as<RoundEnd>("until")));
    const gatherMs = Math.max(windowMs, listenMs - ((yield* monotonicMillis) - startedAt));
    if (end === "jobs" && gatherMs > 0 && targets.length > 1) {
      yield* Effect.sleep(Duration.millis(gatherMs));
    } else if (targets.length > 1) {
      // Let polls that answered in the same instant record their batch before the
      // rest are interrupted, so two types answering together both reach us.
      for (let i = 0; i < SAME_INSTANT_YIELDS; i++) yield* Effect.yieldNow;
    }
    // From here on nothing is added to `collected`.
    const unanswered = polls.filter((p) => registry.get(p.type) === p);
    for (const p of unanswered) p.take = null;
    yield* registry.close(unanswered.filter((p) => open === undefined || end === "closed" || !p.onWire));
    onEnd(end);
    // Inside the interruption guard: a stop while the success hook runs still hands the
    // collected jobs back instead of dropping them.
    if (collected.length > 0) yield* onPollSuccess;
    return collected.slice();
  }).pipe(Effect.onInterrupt(() =>
    Effect.suspend(() => {
      // First, so that no job is added to `collected` after it was passed on.
      for (const p of polls) p.take = null;
      return onInterrupted(collected).pipe(Effect.andThen(registry.close(polls.filter((p) => registry.get(p.type) === p))));
    }),
  ));
};
