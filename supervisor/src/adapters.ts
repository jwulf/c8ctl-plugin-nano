/**
 * Concrete port adapters — the live cut-over seam (issue #156).
 *
 * #154 landed the single-owner runtime as an interface: {@link makeSupervisor}
 * consumes narrow, injectable ports ({@link EngineClient}, {@link
 * ReconcileReader}, {@link JobRunner}, {@link Logger}) so the whole program runs
 * deterministically under `TestClock` with in-memory fakes. #156 wires those
 * ports to the monolith's REAL edges — the direct `/v2/jobs/activation` +
 * `/v2/jobs/{key}/timeout` engine calls, the deployed-definition reconcile
 * reader, the `runAgentJob` harness, and `getLogger()`.
 *
 * This module is the thin, deterministically-testable seam between the two — the
 * exact analogue of `emit.ts` for the {@link AgenticEndpoint}. The raw-JS
 * monolith cannot construct Effect values without importing Effect, and the port
 * methods live in the Effect error channel; so the monolith supplies plain,
 * Effect-free async clients ({@link RawEngineClient}, {@link RawReconcileReader},
 * {@link RawJobRunner}) built against undici/the SDK, and these lifts turn each
 * into the Effect port — mapping a promise rejection into a single tagged {@link
 * SupervisorError} so the supervisor's error channel stays closed and Node/
 * undici/the SDK never leak past the port boundary.
 *
 * Durations crossing the port are plain **milliseconds** (numbers): a raw JS
 * client never has to construct an Effect `Duration`.
 */
import { Effect } from "effect";
import type { AgenticEndpoint } from "./agentic.ts";
import type {
  ActivateRequest,
  ActivatedJob,
  EngineClient,
  JobRunner,
  LateJobsHandler,
  Logger,
  ReconcileReader,
} from "./ports.ts";
import { noopLogger, SupervisorError } from "./ports.ts";
import type { SupervisorDeps } from "./supervisor.ts";

/** Map a thrown/rejected value into the single tagged failure the ports expose. */
const toSupervisorError = (fallback: string) => (cause: unknown): SupervisorError =>
  cause instanceof SupervisorError
    ? cause
    : new SupervisorError(cause instanceof Error ? cause.message : fallback, cause);

/**
 * Plain, Effect-free engine surface the monolith implements against the C8 v2
 * REST API (`supervisor-engine.mjs`), preferring the injected `@camunda8` SDK's
 * typed methods and hand-rolling REST only as a standalone/wire-test fallback.
 * `activate` is ONE long-poll for ONE type (SDK `activateJobs` →
 * `POST /v2/jobs/activation`), resolving 0..`maxJobsToActivate` jobs; the optional
 * `signal` (aborted on fiber interruption) cancels the in-flight long-poll so a
 * losing race fiber stops at once. A rejected promise (network/5xx) becomes a
 * {@link SupervisorError} so the activation race treats it as that poll losing,
 * never a crash. `extendLock` SETs the job's lock to `ms` from now (SDK
 * `updateJob` → `PATCH /v2/jobs/{jobKey}` `{ changeset: { timeout } }`); a
 * rejection on the winner's first extend signals a likely reclaim race —
 * {@link dispatch} then declines to start the agent. `complete`/`fail` SETTLE a
 * finished job (SDK `completeJob`/`failJob` →
 * `POST /v2/jobs/{jobKey}/completion|failure`) — the analogue of the SDK job
 * object's `job.complete()`/`job.fail()` — so the runner can settle a job
 * activated over this surface (a plain {@link ActivatedJob} carries no settle
 * methods); a rejection maps to a {@link SupervisorError} for the runner to handle.
 */
export interface RawEngineClient {
  activate(req: ActivateRequest, signal?: AbortSignal): Promise<ReadonlyArray<ActivatedJob>>;
  extendLock(jobKey: string, ms: number, leaseToken?: string, signal?: AbortSignal): Promise<void>;
  /** `POST /v2/jobs/{jobKey}/completion` — settle a job successfully with result `variables`; `leaseToken` fences a leased job. */
  complete(jobKey: string, variables?: Record<string, unknown>, leaseToken?: string): Promise<void>;
  /** `POST /v2/jobs/{jobKey}/failure` — settle a job as failed (`retries > 0` re-queues, `0` incidents); `leaseToken` fences a leased job. */
  fail(
    jobKey: string,
    opts?: {
      retries?: number;
      errorMessage?: string;
      retryBackOff?: number;
      variables?: Record<string, unknown>;
      leaseToken?: string;
    },
    /** Aborts the request (a hand-back attempt that ran out of lease). */
    signal?: AbortSignal,
  ): Promise<void>;
  /** See {@link EngineClient.onLateJobs}. */
  onLateJobs?(handler: LateJobsHandler): void;
}

/** Lift a plain {@link RawEngineClient} into the Effect {@link EngineClient} port. */
export const makeEngineClient = (raw: RawEngineClient): EngineClient => ({
  activate: (req) =>
    Effect.tryPromise({
      // Effect aborts `signal` on interruption; the raw client wires it to the
      // SDK `CancelablePromise.cancel()` (or the raw fetch), so a losing `raceAll`
      // fiber ends its long-poll immediately instead of leaking it until the
      // client-side abort budget fires.
      try: (signal) => Promise.resolve(raw.activate(req, signal)),
      catch: toSupervisorError(`activate ${req.type} failed`),
    }),
  extendLock: (jobKey, ms, leaseToken) =>
    Effect.tryPromise({
      // Effect aborts `signal` on interruption (including the dispatch-side
      // `Effect.timeout` on a hung beat), and the raw client wires it to the SDK
      // `updateJob` cancel / the raw fetch — so a timed-out extend is genuinely
      // CANCELLED, not just abandoned to run on and (late) re-lock a lost job.
      try: (signal) => Promise.resolve(raw.extendLock(jobKey, ms, leaseToken, signal)).then(() => undefined),
      catch: toSupervisorError(`extendLock ${jobKey} failed`),
    }),
  complete: (jobKey, variables, leaseToken) =>
    Effect.tryPromise({
      try: () => Promise.resolve(raw.complete(jobKey, variables, leaseToken)).then(() => undefined),
      catch: toSupervisorError(`complete ${jobKey} failed`),
    }),
  fail: (jobKey, opts) =>
    Effect.tryPromise({
      // The abort signal (interruption, e.g. a hand-back attempt's timeout) cancels the request.
      try: (signal) => Promise.resolve(raw.fail(jobKey, opts, signal)).then(() => undefined),
      catch: toSupervisorError(`fail ${jobKey} failed`),
    }),
  ...(typeof raw.onLateJobs === "function"
    ? { onLateJobs: (handler: LateJobsHandler) => raw.onLateJobs!(handler) }
    : {}),
});

/**
 * Plain, Effect-free reconcile surface — exactly the shape the monolith's
 * `defaultC8RestReader` (a `@nanobpm/agentic` `httpC8RestReader`) already
 * returns: enumerate deployed process-definition keys, then fetch each one's
 * BPMN XML. The real adapter reuses a keep-alive pool + a once-resolved
 * (IPv4-first) engine host so the 1 + N crawl is paid at most once per new key.
 */
export interface RawReconcileReader {
  /** `signal` aborts the read (and its transient retries) when the fiber is interrupted. */
  searchProcessDefinitionKeys(signal?: AbortSignal): Promise<ReadonlyArray<string>>;
  getProcessDefinitionXml(key: string, signal?: AbortSignal): Promise<string>;
}

/** Lift a plain {@link RawReconcileReader} into the Effect {@link ReconcileReader} port. */
export const makeReconcileReader = (raw: RawReconcileReader): ReconcileReader => ({
  searchProcessDefinitionKeys: () =>
    Effect.tryPromise({
      try: (signal) => Promise.resolve(raw.searchProcessDefinitionKeys(signal)),
      catch: toSupervisorError("searchProcessDefinitionKeys failed"),
    }),
  getProcessDefinitionXml: (key) =>
    Effect.tryPromise({
      try: (signal) => Promise.resolve(raw.getProcessDefinitionXml(key, signal)),
      catch: toSupervisorError(`getProcessDefinitionXml ${key} failed`),
    }),
});

/**
 * Plain, Effect-free job runner — the monolith's `runAgentJob` harness, which
 * runs one activated job to completion (provision → execute → stream transcript
 * → complete/fail the job). The supervisor owns the lock lifecycle AROUND this
 * (short lock → extend-to-window → heartbeat), so the runner just executes; a
 * rejection is surfaced (and logged) by {@link dispatch}, never crashing the loop.
 */
export interface RawJobRunner {
  /**
   * Run one activated job to completion. The optional `signal` is aborted when
   * the supervisor fiber running this job is interrupted (a `stop --force` /
   * abort, issue #202): the raw runner MUST wire it to `killTree` the harness
   * process group so an interrupt CANCELS the work rather than merely abandoning
   * the awaited promise (the "interruption abandons a promise" defect class). It
   * mirrors {@link RawEngineClient.activate}'s `signal`, which cancels an
   * in-flight long-poll on the same interruption.
   */
  run(job: ActivatedJob, signal?: AbortSignal): Promise<void>;
  /** Issue #320: see {@link JobRunner.onLeaseLost}. */
  onLeaseLost?(job: ActivatedJob, reason: string): void;
}

/** Lift a plain {@link RawJobRunner} into the Effect {@link JobRunner} port. */
export const makeJobRunner = (raw: RawJobRunner): JobRunner => ({
  run: (job) =>
    Effect.tryPromise({
      // Effect aborts `signal` on interruption; forward it so the raw runner can
      // `killTree` the harness (issue #202) — an interrupt cancels the work
      // instead of orphaning the detached agent grandchild to init.
      try: (signal) => Promise.resolve(raw.run(job, signal)).then(() => undefined),
      catch: toSupervisorError(`run ${job.jobKey} failed`),
    }),
  ...(typeof raw.onLeaseLost === "function"
    ? { onLeaseLost: (job: ActivatedJob, reason: string) => raw.onLeaseLost!(job, reason) }
    : {}),
});

/**
 * Coerce any `{ info, warn, debug? }`-shaped object (the plugin's `getLogger()`
 * or bare `console`) into the {@link Logger} port, guarding `debug` so an adapter
 * that omits it is a safe no-op rather than a crash. Returns {@link noopLogger}
 * when nothing usable is supplied.
 */
export const asLogger = (raw?: Partial<Logger> | null): Logger => {
  if (!raw || typeof raw.info !== "function" || typeof raw.warn !== "function") return noopLogger;
  const info = raw.info.bind(raw);
  const warn = raw.warn.bind(raw);
  const debug = typeof raw.debug === "function" ? raw.debug.bind(raw) : () => {};
  return { info, warn, debug };
};

/**
 * The full set of already-lifted ports + collaborators a JS caller assembles to
 * run {@link makeSupervisor}. `engine`/`runner`/`reconcileReader`/`logger` are
 * the {@link makeEngineClient}/{@link makeJobRunner}/{@link makeReconcileReader}/
 * {@link asLogger} outputs; `registry` is a `Ref`-backed handle the caller built
 * (and seeded with workers) via `makeRegistry`; `scan` is
 * `demand.scanTaskDefinitions` from the plugin's single agentic import surface.
 *
 * Derived from {@link SupervisorDeps} so the deps shape has a single source of
 * truth: adding a dep to `SupervisorDeps` automatically flows here rather than
 * silently drifting from a hand-maintained duplicate.
 */
export type SupervisorDepsInput = SupervisorDeps;

/**
 * Assemble a {@link SupervisorDeps} from already-lifted ports — the single typed
 * seam the monolith calls so the deps shape stays checked in one place (a JS
 * caller can't be type-checked against `makeSupervisor`'s parameter directly).
 * Pure: it neither opens sockets nor runs Effects; the caller runs
 * `makeSupervisor(makeSupervisorDeps(...))` under `Effect.runPromise` and forks
 * `supervisor.run`. `undefined` optionals are omitted so the supervisor's own
 * defaults apply and an absent `agenticEndpoint` cleanly degrades to the
 * connectionless loop.
 */
export const makeSupervisorDeps = (input: SupervisorDepsInput): SupervisorDepsInput => {
  const deps: { -readonly [K in keyof SupervisorDepsInput]: SupervisorDepsInput[K] } = {
    engine: input.engine,
    runner: input.runner,
    registry: input.registry,
    reconcileReader: input.reconcileReader,
    scan: input.scan,
    logger: asLogger(input.logger),
  };
  if (input.autoWorkerId !== undefined) deps.autoWorkerId = input.autoWorkerId;
  if (input.autoExtraTypes !== undefined) deps.autoExtraTypes = input.autoExtraTypes;
  if (input.agenticEndpoint !== undefined) deps.agenticEndpoint = input.agenticEndpoint;
  if (input.agenticConfig !== undefined) deps.agenticConfig = input.agenticConfig;
  if (input.config !== undefined) deps.config = input.config;
  if (input.onFirstActivation !== undefined) deps.onFirstActivation = input.onFirstActivation;
  if (input.onReconciled !== undefined) deps.onReconciled = input.onReconciled;
  if (input.admitPoll !== undefined) deps.admitPoll = input.admitPoll;
  return deps;
};
