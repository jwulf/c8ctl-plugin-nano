/**
 * Parking lot for promote-on-slot-free.
 *
 * A job we activated but could not immediately dispatch — because the slot we
 * meant it for was raced away by a concurrent dispatch on the same host — is
 * **parked, not failed**. Its short lock is still ours for the lock window, so
 * rather than dropping it (letting it lapse and re-fetching later) we hold it and
 * **promote** it the instant a slot frees within that window. Promotion re-extends
 * the lock first (via the normal dispatch path), so a job whose lock actually
 * lapsed while parked is caught by the winner-extend guard and dropped safely.
 *
 * Entries past their lock deadline are pruned (and thereby lapse — the honest
 * no-op release). Time is read from Effect's `Clock`, so `TestClock` drives it.
 */
import { Clock, Effect, Ref } from "effect";
import type { ActivatedJob } from "./ports.ts";

export interface ParkedJob {
  readonly job: ActivatedJob;
  /** Absolute ms deadline (now + initial lock) after which the lease has lapsed. */
  readonly lockDeadlineMs: number;
}

/** Drop entries whose lock has lapsed at `now`. Pure. */
export function prune(parked: ReadonlyArray<ParkedJob>, now: number): ReadonlyArray<ParkedJob> {
  return parked.filter((p) => p.lockDeadlineMs > now);
}

/**
 * Take the oldest still-valid parked job whose type is in `types` at `now`. Pure;
 * returns the picked job (or null) and the remaining lot (with expired entries pruned).
 */
export function takeValidFor(
  parked: ReadonlyArray<ParkedJob>,
  types: ReadonlySet<string>,
  now: number,
  rank?: (type: string) => number,
): { picked: ParkedJob | null; rest: ReadonlyArray<ParkedJob> } {
  const live = prune(parked, now);
  let idx = -1;
  for (let i = 0; i < live.length; i++) {
    if (!types.has(live[i]!.job.type)) continue;
    // Oldest first; with a `rank`, the best-ranked type wins (issue #797), oldest among equals.
    if (idx === -1 || (rank && rank(live[i]!.job.type) < rank(live[idx]!.job.type))) idx = i;
    if (!rank) break;
  }
  if (idx === -1) return { picked: null, rest: live };
  const picked = live[idx]!;
  const rest = live.filter((_, i) => i !== idx);
  return { picked, rest };
}

export interface ParkingLot {
  /** Park a job with a lock deadline `lockMs` from now. */
  park(job: ActivatedJob, lockMs: number): Effect.Effect<void>;
  /**
   * Re-park a job that was promoted but could not be claimed, **preserving its
   * original lock deadline** rather than resetting it to `now + lockMs`. Resetting
   * would inflate the deadline past the engine's real lock, so an already-lapsed
   * job keeps getting re-promoted (each promote-extend fails) until the fake
   * deadline finally prunes it. An entry already past its deadline is dropped.
   */
  repark(parked: ParkedJob): Effect.Effect<void>;
  /**
   * Promote the oldest live parked job servicing one of `types`, pruning expired.
   * Returns the whole `ParkedJob` so its `lockDeadlineMs` survives a re-park round-trip.
   */
  takeFor(types: ReadonlySet<string>, rank?: (type: string) => number): Effect.Effect<ParkedJob | null>;
  /** Current parked count after pruning lapsed entries (telemetry/tests). */
  readonly size: Effect.Effect<number>;
}

export const makeParkingLot = (): Effect.Effect<ParkingLot> =>
  Effect.gen(function* () {
    const ref = yield* Ref.make<ReadonlyArray<ParkedJob>>([]);
    return {
      park: (job, lockMs) =>
        Clock.currentTimeMillis.pipe(
          Effect.flatMap((now) =>
            Ref.update(ref, (lot) => [...prune(lot, now), { job, lockDeadlineMs: now + lockMs }]),
          ),
        ),
      repark: (parked) =>
        Clock.currentTimeMillis.pipe(
          Effect.flatMap((now) =>
            Ref.update(ref, (lot) =>
              parked.lockDeadlineMs > now ? [...prune(lot, now), parked] : prune(lot, now),
            ),
          ),
        ),
      takeFor: (types, rank) =>
        Clock.currentTimeMillis.pipe(
          Effect.flatMap((now) =>
            Ref.modify(ref, (lot) => {
              const { picked, rest } = takeValidFor(lot, types, now, rank);
              return [picked, rest];
            }),
          ),
        ),
      size: Clock.currentTimeMillis.pipe(
        Effect.flatMap((now) => Ref.updateAndGet(ref, (lot) => prune(lot, now))),
        Effect.map((lot) => lot.length),
      ),
    };
  });
