/**
 * Polls that outlive the round that started them (issue #822).
 *
 * A round used to cancel every poll that had not answered when it ended. A type that needs
 * longer to answer than a tick may hold a free slot was therefore never heard while other
 * types had work. Now such a poll is DETACHED instead: it keeps running while the slot is
 * busy, and the next round that asks for its type takes it over with the time it has
 * already spent.
 *
 * There is at most one poll per type. A detached poll never holds a job: what it brings
 * goes to `late` in the same step (the hand-back rule of `hand-back.ts`), and it ends after
 * its current request. It is stopped when the worker may not lease (drain, admission gate),
 * no longer serves the type, or shuts down.
 */
import { Effect, Fiber } from "effect";
import { monotonicMillis } from "./monotonic.ts";
import type { ActivatedJob } from "./ports.ts";

export interface OpenPoll {
  readonly type: string;
  /** Started ahead of a free slot (`makeHeadStarts`), not by a round. */
  readonly ahead: boolean;
  /** Batch size of the next request. */
  maxJobs: number;
  /** A request is with the engine now (not a pause between two of them). */
  onWire: boolean;
  /** When the current request started (monotonic), and the tracker's `mark` at that point. */
  startedAt: number;
  asked: number;
  /** The last request failed: its silence says nothing about waiting work. */
  failed: boolean;
  /** The round waiting for this poll's jobs; `null` = detached. */
  take: ((jobs: ReadonlyArray<ActivatedJob>) => Effect.Effect<unknown>) | null;
  fiber?: Fiber.Fiber<void>;
}

export interface OpenPollHooks {
  mark(): number;
  /** Jobs that arrived with no round waiting for them. */
  late(jobs: ReadonlyArray<ActivatedJob>): Effect.Effect<void>;
  /** A request brought jobs after `elapsedMs`. */
  answered(type: string, elapsedMs: number, now: number, ahead: boolean): void;
  /** A detached request, started at `asked` (a tracker `mark`), ended without a job. */
  empty(poll: OpenPoll, now: number): void;
}

export interface OpenPolls {
  readonly mark: () => number;
  get(type: string): OpenPoll | undefined;
  /** Every poll no round is waiting for. */
  detached(): ReadonlyArray<OpenPoll>;
  /** Start a poll; `loop` runs its requests and resolves with its jobs (empty = it gave up). */
  start(poll: OpenPoll, loop: Effect.Effect<ReadonlyArray<ActivatedJob>>): Effect.Effect<void>;
  close(polls: ReadonlyArray<OpenPoll>): Effect.Effect<void>;
  readonly closeAll: Effect.Effect<void>;
}

export const makeOpenPolls = (hooks: OpenPollHooks): OpenPolls => {
  const open = new Map<string, OpenPoll>();
  const forget = (poll: OpenPoll) => {
    if (open.get(poll.type) === poll) open.delete(poll.type);
  };
  const close = (polls: ReadonlyArray<OpenPoll>): Effect.Effect<void> =>
    Effect.suspend(() => {
      const fibers = polls.flatMap((p) => {
        p.take = null;
        forget(p);
        return p.fiber ? [p.fiber] : [];
      });
      return Fiber.interruptAll(fibers);
    });
  return {
    mark: hooks.mark,
    get: (type) => open.get(type),
    detached: () => [...open.values()].filter((p) => p.take === null),
    start: (poll, loop) =>
      // Uninterruptible: a poll that runs is always one `close` can stop.
      Effect.uninterruptible(Effect.gen(function* () {
        open.set(poll.type, poll);
        // Not a child of the round's fiber: it may outlive the round.
        poll.fiber = yield* Effect.forkDetach(
          // Only the requests can be interrupted, never the step that gives the jobs their owner.
          Effect.uninterruptibleMask((restore) => restore(loop).pipe(
            Effect.flatMap((jobs) =>
              Effect.suspend(() => {
                forget(poll);
                const detached = poll.take === null;
                const owner: Effect.Effect<unknown> = poll.take ? poll.take(jobs) : jobs.length > 0 ? hooks.late(jobs) : Effect.void;
                return owner.pipe(
                  Effect.andThen(monotonicMillis),
                  Effect.map((now) => {
                    if (jobs.length > 0) hooks.answered(poll.type, now - poll.startedAt, now, poll.ahead);
                    else if (detached) hooks.empty(poll, now);
                  }),
                );
              }),
            ),
          )),
          { startImmediately: true },
        );
      })),
    close,
    closeAll: Effect.suspend(() => close([...open.values()])),
  };
};

/** First pause between two head-start polls of a type (ms), halved for each slot it missed. */
export const HEAD_START_GAP_MS = 5_000;
export const MIN_HEAD_START_GAP_MS = 1_000;
/** While a slow type is known, how often a busy worker looks whether to ask it (ms). */
export const HEAD_START_SPACING_MS = 250;

/**
 * Which types take longer to answer than a tick may wait, and when to ask them AHEAD of a
 * free slot. Such a type can only be served by a poll that is already running when the slot
 * frees. Nobody knows when that will be, and a job that comes too early is handed back, so
 * the polls are spaced: seldom at first, closer together for each slot the type missed.
 * The spacing varies, so that it cannot stay in step with the length of the jobs.
 */
export const makeHeadStarts = (slowMs: number) => {
  /** How long each slow type took to answer last time (ms). */
  const slow = new Map<string, number>();
  const gap = new Map<string, number>();
  const nextAt = new Map<string, number>();
  let spread = 0;
  const schedule = (type: string, now: number) => {
    spread = (spread + 0.618) % 1; // evenly spread over 0..1
    nextAt.set(type, now + (gap.get(type) ?? HEAD_START_GAP_MS) * (0.5 + spread));
  };
  return {
    isSlow: (type: string): boolean => slow.has(type),
    any: (): boolean => slow.size > 0,
    /** `poll` should answer within `slowMs` from now, going by the last answer of its type. */
    ripe: (poll: OpenPoll | undefined, now: number): boolean =>
      poll !== undefined && poll.onWire && now - poll.startedAt + slowMs >= (slow.get(poll.type) ?? 0),
    due: (type: string, now: number): boolean => slow.has(type) && now >= (nextAt.get(type) ?? now),
    answered(type: string, elapsedMs: number, now: number, ahead: boolean): void {
      if (elapsedMs > slowMs) slow.set(type, elapsedMs);
      else slow.delete(type);
      // A round's own poll must not push the next head start back: with short jobs it
      // would do so every time, always past the moment the slot frees.
      if (ahead) schedule(type, now);
    },
    /** A detached poll brought nothing. After an error the pace starts over, so a dead engine is not hammered. */
    empty(type: string, now: number, failed: boolean): void {
      if (failed) gap.delete(type);
      schedule(type, now);
    },
    /** A slot the type should have had went to another one. */
    missed(type: string): void {
      gap.set(type, Math.max(MIN_HEAD_START_GAP_MS, (gap.get(type) ?? HEAD_START_GAP_MS) / 2));
    },
    served(type: string): void {
      gap.delete(type);
      nextAt.delete(type);
    },
  };
};
