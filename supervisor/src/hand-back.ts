/**
 * The one rule for an activated job that got no slot (issue #797): hand it back to the
 * engine at once, retries preserved, and note that its type has work waiting (so aging
 * still lifts it). Nothing holds such a job: not across another job's run, not under a
 * renewed lease. The engine is its only owner and offers it to every worker again.
 *
 * Every loser takes this path: a job a round could not slot, a round interrupted with jobs
 * in hand, and a job that arrived after its poll had ended (`EngineClient.onLateJobs`, REST
 * and Falcon).
 *
 * `fail` with the job's own retry count costs no retry and raises no incident. If the call
 * fails it is repeated only while the initial lock lasts; then the lease expires and the
 * engine offers the job again by itself.
 */
import { Clock, Duration, Effect } from "effect";
import { isTerminalRenewalError } from "./dispatch.ts";
import { monotonicMillis } from "./monotonic.ts";
import { SupervisorError, type ActivatedJob, type EngineClient, type Logger } from "./ports.ts";

/** Upper bound for one attempt (ms); a short remaining lease lowers it. */
const ATTEMPT_TIMEOUT_MS = 5_000;
/** First pause between two attempts (ms); doubles each time. */
const RETRY_INITIAL_MS = 250;

/** Hand `jobs` back, given what is left of their lock. Returns at once: the calls run detached. */
export type HandBack = (jobs: ReadonlyArray<ActivatedJob>, lockRemainingMs: number) => Effect.Effect<void>;

export const makeHandBack = (
  engine: Pick<EngineClient, "fail">,
  logger: Logger,
  /** `at` is on the monotonic clock, as every time given to the priority tracker. */
  onWaiting: (type: string, at: number) => void,
): HandBack => {
  const handBackOne = (job: ActivatedJob, deadlineMs: number): Effect.Effect<void> =>
    Effect.gen(function* () {
      const tag = `[${job.type}] job ${job.jobKey}`;
      for (let pauseMs = RETRY_INITIAL_MS; ; pauseMs *= 2) {
        const left = deadlineMs - (yield* Clock.currentTimeMillis);
        // No lease left (a late delivery with none, or a retry that woke too late): the
        // lease expires on its own; a call now could only outlive it.
        if (left <= 0) return logger.warn(`${tag}: lock already expired, not handed back; the engine offers it again`);
        const err = yield* engine
          .fail(job.jobKey, {
            retries: Math.max(1, job.retries ?? 1),
            errorMessage: "job returned to the queue, not started: no free slot for its type",
            leaseToken: job.leaseToken,
          })
          .pipe(
            // Half of what is left, so a hung call leaves time for another attempt.
            Effect.timeout(Duration.millis(Math.max(1, Math.min(ATTEMPT_TIMEOUT_MS, Math.floor(left / 2), left)))),
            Effect.as(null as unknown),
            Effect.catch((e) => Effect.succeed<unknown>(e)),
            Effect.catchDefect((d) => Effect.succeed<unknown>(d ?? new Error("defect"))),
          );
        if (err === null) return logger.info(`${tag}: no free slot, handed back to the engine`);
        // Without a lease token a repeat is unfenced: it could fail a newer activation of the job.
        const final = !job.leaseToken || (err instanceof SupervisorError && isTerminalRenewalError(err));
        const now = yield* Clock.currentTimeMillis;
        if (final || now + pauseMs >= deadlineMs) {
          return logger.warn(`${tag}: could not be handed back, its lock will expire — ${err instanceof Error ? err.message : String(err)}`);
        }
        yield* Effect.sleep(Duration.millis(pauseMs));
      }
    });
  return (jobs, lockRemainingMs) =>
    Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      const waitingAt = yield* monotonicMillis;
      for (const job of jobs) {
        onWaiting(job.type, waitingAt);
        // Detached: stopping the runtime must not cut a hand-back short.
        yield* Effect.forkDetach(handBackOne(job, now + lockRemainingMs), { startImmediately: true });
      }
    });
};
