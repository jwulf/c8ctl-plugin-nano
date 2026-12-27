/**
 * Parking lot for promote-on-slot-free.
 *
 * A job we activated but could not immediately dispatch — because the slot we
 * meant it for was raced away by a concurrent dispatch on the same host — is
 * **parked, not failed**. Rather than dropping it (letting it lapse and re-fetching
 * later) we hold it and **promote** it when a slot frees. Promotion re-extends the
 * lock first (via the normal dispatch path), so a job whose lock actually lapsed
 * while parked is caught by the winner-extend guard and dropped safely.
 *
 * While parked, {@link makeParkedKeeper} renews the lease, so a job is not left to time
 * out because another type won the slot. The hold is bounded: agent jobs can run for
 * hours, and a job held that long could not be taken by an idle worker on another
 * host, so after `maxHoldMs` (or at once when draining) it is handed back to the
 * engine with its retries preserved.
 *
 * Entries past their lock deadline are pruned (and thereby lapse — the honest
 * no-op release). Time is read from Effect's `Clock`, so `TestClock` drives it.
 */
import { Clock, Duration, Effect, Ref } from "effect";
import { isTerminalRenewalError } from "./dispatch.ts";
import { SupervisorError, type ActivatedJob, type EngineClient, type Logger } from "./ports.ts";

export interface ParkedJob {
  readonly job: ActivatedJob;
  /** Absolute ms deadline (now + initial lock) after which the lease has lapsed. */
  readonly lockDeadlineMs: number;
  /** When it was first parked (ms); preserved by re-park and lease renewal. */
  readonly parkedAtMs: number;
  /** Being handed back to the engine: never promoted or renewed again, only retried until acknowledged. */
  readonly returning?: boolean;
}

const same = (a: ParkedJob, b: ParkedJob): boolean =>
  a.job.jobKey === b.job.jobKey && a.job.leaseToken === b.job.leaseToken;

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
    if (live[i]!.returning || !types.has(live[i]!.job.type)) continue;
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
  /** The entry {@link takeFor} would return, left in the lot. */
  peekFor(types: ReadonlySet<string>, rank?: (type: string) => number): Effect.Effect<ParkedJob | null>;
  /** Every live entry, oldest first. */
  readonly entries: Effect.Effect<ReadonlyArray<ParkedJob>>;
  /** Record a renewed lease. No-op when the entry has left the lot. */
  renewed(parked: ParkedJob, lockDeadlineMs: number): Effect.Effect<void>;
  /** Mark this entry as being handed back; `false` when it already left (e.g. promoted meanwhile). */
  returning(parked: ParkedJob): Effect.Effect<boolean>;
  /** Take this entry out; `false` when it already left (e.g. promoted meanwhile). */
  remove(parked: ParkedJob): Effect.Effect<boolean>;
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
            Ref.update(ref, (lot) => [...prune(lot, now), { job, lockDeadlineMs: now + lockMs, parkedAtMs: now }]),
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
      peekFor: (types, rank) =>
        Clock.currentTimeMillis.pipe(
          Effect.flatMap((now) => Ref.get(ref).pipe(Effect.map((lot) => takeValidFor(lot, types, now, rank).picked))),
        ),
      entries: Clock.currentTimeMillis.pipe(
        Effect.flatMap((now) => Ref.updateAndGet(ref, (lot) => prune(lot, now))),
      ),
      renewed: (parked, lockDeadlineMs) =>
        Ref.update(ref, (lot) => lot.map((p) => (same(p, parked) ? { ...p, lockDeadlineMs } : p))),
      returning: (parked) =>
        Ref.modify(ref, (lot) => [
          lot.some((p) => same(p, parked)),
          lot.map((p) => (same(p, parked) ? { ...p, returning: true } : p)),
        ]),
      remove: (parked) =>
        Ref.modify(ref, (lot) => {
          const rest = lot.filter((p) => !same(p, parked));
          return [rest.length < lot.length, rest];
        }),
      size: Clock.currentTimeMillis.pipe(
        Effect.flatMap((now) => Ref.updateAndGet(ref, (lot) => prune(lot, now))),
        Effect.map((lot) => lot.length),
      ),
    };
  });

export interface KeepParkedConfig {
  /**
   * The lock each renewal sets (ms). MUST outlast one dispatch heartbeat interval: a
   * renewal still in flight when its job is promoted can land after the winner extend
   * and shorten that lock, and the next heartbeat must come before it lapses.
   */
  readonly lockMs: number;
  /** Hand a job back to the engine once it has been parked this long (ms). */
  readonly maxHoldMs: number;
  /** Time between two maintenance passes (ms). */
  readonly intervalMs: number;
  /** Upper bound for one engine call (ms); a short lease lowers it. */
  readonly callTimeoutMs: number;
}

type LeaseEngine = Pick<EngineClient, "extendLock" | "fail">;

/** Bound one engine call and turn every failure (timeout and defect included) into a value. */
const attempt = (call: Effect.Effect<void, SupervisorError>, timeoutMs: number): Effect.Effect<unknown> =>
  call.pipe(
    Effect.timeout(Duration.millis(timeoutMs)),
    Effect.as(null as unknown),
    Effect.catch((err) => Effect.succeed<unknown>(err)),
    Effect.catchDefect((defect) => Effect.succeed<unknown>(defect ?? new Error("defect"))),
  );

const messageOf = (err: unknown): string => (err instanceof Error ? err.message : String(err));

/**
 * Give parked jobs back to the engine now, retries preserved, so any worker can take them.
 * An entry leaves the lot only once the engine answered for good; after a transient failure
 * it stays, marked as returning, and the next maintenance pass tries again until its lock
 * lapses. A job without a lease token is not retried: an unfenced repeat could fail a newer
 * activation of the same job.
 */
export const handBackParked = (
  lot: ParkingLot,
  engine: LeaseEngine,
  jobs: ReadonlyArray<ParkedJob>,
  callTimeoutMs: number,
  why: string,
  logger: Logger,
): Effect.Effect<void> =>
  Effect.forEach(
    jobs,
    (p) =>
      Effect.gen(function* () {
        // Mark it FIRST, so a job being handed back can never also be promoted.
        if (!(yield* lot.returning(p))) return;
        const { job } = p;
        const err = yield* attempt(
          engine.fail(job.jobKey, {
            retries: Math.max(1, job.retries ?? 1),
            retryBackOff: 0,
            errorMessage: `job returned to the queue, not started: ${why}`,
            leaseToken: job.leaseToken,
          }),
          callTimeoutMs,
        );
        const terminal = err instanceof SupervisorError && isTerminalRenewalError(err);
        const retry = err !== null && !terminal && !!job.leaseToken;
        if (!retry) yield* lot.remove(p);
        if (err === null) logger.info(`[${job.type}] job ${job.jobKey}: parked job handed back — ${why}`);
        else logger.warn(`[${job.type}] job ${job.jobKey}: could not hand back parked job (${retry ? "retrying until its lock lapses" : "its lock will lapse"}) — ${messageOf(err)}`);
      }),
    { concurrency: "unbounded", discard: true },
  );

/**
 * Build the maintenance pass over the lot: hand back what was held too long (everything
 * when `draining`), renew every other lease that is past half of its lock. A
 * transient renewal failure is retried by the next pass until the lock lapses (then
 * the entry is pruned); a definitive loss drops the entry at once.
 *
 * Entries arrive with very different leases left (a late activation has used half of its
 * lock already), so nothing is budgeted against the full lock: a pass only STARTS the
 * calls, at most one per entry, so a hung call never delays another entry or the next
 * pass; and each call may use at most half of what its own lease has left after one pass
 * interval, so there is always time for a retry.
 */
export const makeParkedKeeper = (
  lot: ParkingLot,
  engine: LeaseEngine,
  cfg: KeepParkedConfig,
  logger: Logger,
): ((draining: boolean) => Effect.Effect<void>) => {
  /** Entries with an engine call in flight. */
  const busy = new Set<string>();
  const renew = (p: ParkedJob, now: number, timeoutMs: number): Effect.Effect<void> =>
    Effect.gen(function* () {
      const err = yield* attempt(engine.extendLock(p.job.jobKey, cfg.lockMs, p.job.leaseToken), timeoutMs);
      // Deadline counted from before the call: never later than the engine's own.
      if (err === null) return yield* lot.renewed(p, now + cfg.lockMs);
      const lost = err instanceof SupervisorError && isTerminalRenewalError(err);
      // Promoted (or handed back) meanwhile: its new owner reports any real loss.
      if (lost && !(yield* lot.remove(p))) return;
      logger.warn(`[${p.job.type}] job ${p.job.jobKey}: parked lease ${lost ? "lost" : "renewal failed (retrying)"} — ${messageOf(err)}`);
    });
  return (draining) =>
    Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      for (const p of yield* lot.entries) {
        const key = `${p.job.jobKey}\u0000${p.job.leaseToken ?? ""}`;
        if (busy.has(key)) continue;
        const left = p.lockDeadlineMs - now;
        const over = draining || p.returning || now - p.parkedAtMs >= cfg.maxHoldMs;
        if (!over && left > cfg.lockMs / 2) continue;
        const timeoutMs = Math.max(1, Math.min(cfg.callTimeoutMs, Math.floor((left - cfg.intervalMs) / 2)));
        const why = draining ? "the worker is draining" : `no slot freed within ${cfg.maxHoldMs}ms`;
        busy.add(key);
        yield* Effect.forkChild(
          (over ? handBackParked(lot, engine, [p], timeoutMs, why, logger) : renew(p, now, timeoutMs)).pipe(
            Effect.ensuring(Effect.sync(() => { busy.delete(key); })),
          ),
        );
      }
    });
};
