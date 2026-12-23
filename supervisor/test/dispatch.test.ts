import assert from "node:assert/strict";
import { test } from "node:test";
import { Clock, Duration, Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import { defaultDispatchConfig, dispatch, markJobSettling, isJobSettling, renewalEndKind, recordExternalRenewal, isLeaseLostError, leaseLostReason, isPermanentRenewalError, isTerminalRenewalError } from "../src/dispatch.ts";
import { makeRegistry } from "../src/registry.ts";
import { noopLogger, SupervisorError } from "../src/ports.ts";
import { failing, job, makeEngine, makeRunner } from "./fakes.ts";

const engineOk = () => makeEngine({ activate: () => Effect.succeed([]) });

test("happy path: winner is extended to the recovery window before the agent runs; slot released after", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = engineOk();
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");
      assert.equal(worker, "w1");

      const outcome = yield* dispatch(
        { engine, runner, registry: reg, logger: noopLogger, config: defaultDispatchConfig },
        job("J1", "a"),
        worker!,
      );

      assert.equal(outcome.started, true);
      assert.equal(runner.ran[0], "J1");
      // Winner was extended to the recovery window (invariant a: extend-before-start).
      assert.ok(engine.extended.some((e) => e.jobKey === "J1" && e.ms === defaultDispatchConfig.recoveryWindowMs));
      // Slot released → the type is pollable again.
      assert.deepEqual(yield* reg.pollTypes, ["a"]);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("winner extend is lease-fenced: the job's activation leaseToken is threaded to extendLock", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = engineOk();
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      yield* dispatch(
        { engine, runner, registry: reg, logger: noopLogger, config: defaultDispatchConfig },
        job("J1", "a", "lease-J1"),
        worker!,
      );

      // The winner extend (invariant a) carries the activation lease so a superseded
      // worker's extend deterministically 409s instead of silently renewing a lock it lost.
      assert.ok(
        engine.extended.some((e) => e.jobKey === "J1" && e.leaseToken === "lease-J1"),
        "winner extend must thread job.leaseToken",
      );
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("winner-extend races a reclaim: extend fails → do NOT start the agent; slot released", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => failing("409 job already reclaimed"),
      });
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const outcome = yield* dispatch(
        { engine, runner, registry: reg, logger: noopLogger, config: defaultDispatchConfig },
        job("J1", "a"),
        worker!,
      );

      assert.equal(outcome.started, false);
      assert.equal(outcome.reason, "extend-failed");
      assert.deepEqual(runner.ran, [], "agent never started on a reclaimed job");
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot given straight back");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("winner-extend HANGS: a wedged initial extend is bounded by extendTimeoutMs → do NOT start, release the slot (no permanently-stuck worker)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        // The winner extend never resolves (models a wedged SDK updateJob). Without
        // a deadline dispatch would block here forever, holding the claimed slot and
        // never handing it back — the worker would go permanently unavailable.
        extend: () => {
          extendCalls += 1;
          return Effect.never as never;
        },
      });
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000, extendTimeoutMs: 60_000 } },
          job("J1", "a"),
          worker!,
        ),
      );
      // Advance past the extend deadline; dispatch must give up rather than hang.
      yield* TestClock.adjust(Duration.millis(60_000));
      const outcome = yield* Fiber.join(fiber);

      assert.equal(extendCalls, 1);
      assert.equal(outcome.started, false);
      assert.equal(outcome.reason, "extend-failed");
      assert.deepEqual(runner.ran, [], "agent never started on a wedged extend");
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot released, worker stays available");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("heartbeat: the winner's lock is re-extended on the interval while the agent runs", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = engineOk();
      const runner = makeRunner(200_000); // agent runs 200s
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J1", "a", "lease-J1"),
          worker!,
        ),
      );

      yield* TestClock.adjust(Duration.millis(130_000)); // ~2 interval fires + first extends
      const j1Extends = engine.extended.filter((e) => e.jobKey === "J1");
      assert.ok(j1Extends.length >= 3, `expected repeated extends, got ${j1Extends.length}`);
      // Every extend — the winner AND each heartbeat beat — must carry the activation
      // lease so a superseded worker's renewal deterministically 409s; a regression
      // dropping job.leaseToken from the heartbeat path (not just the winner) fails here.
      assert.ok(
        j1Extends.every((e) => e.leaseToken === "lease-J1"),
        "every heartbeat extend must thread job.leaseToken",
      );

      yield* TestClock.adjust(Duration.millis(100_000)); // let the agent finish
      yield* Fiber.join(fiber);
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot released once the agent finished");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("heartbeat is UNKILLABLE: a defect in one beat does not stop lock renewal (retries next interval)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let beats = 0;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => {
          beats += 1;
          // The 3rd extend (2nd heartbeat beat; the 1st extend is the winner) dies
          // with a raw DEFECT — the deployed `Not a valid effect: [object Promise]`
          // class. A typed-only `Effect.catch` + fire-and-forget fork (the old code)
          // lets it escape and KILLS the heartbeat fiber → the lock lapses at the
          // window → the worker is superseded. It must instead be swallowed & retried.
          if (beats === 3) return Effect.sync(() => { throw new Error("Not a valid effect: [object Promise]"); });
          return Effect.void;
        },
      });
      const runner = makeRunner(400_000); // agent runs 400s, spanning many intervals
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J1", "a"),
          worker!,
        ),
      );

      yield* TestClock.adjust(Duration.millis(360_000)); // 6 beats fire; #3 defects
      const succeeded = engine.extended.filter((e) => e.jobKey === "J1").length;
      // Beats after the defect still landed → renewal survived the defect.
      assert.ok(succeeded >= 4, `heartbeat kept renewing after a defect; got ${succeeded} successful extends`);

      yield* TestClock.adjust(Duration.millis(100_000)); // let the agent finish
      const outcome = yield* Fiber.join(fiber);
      assert.equal(outcome.started, true);
      assert.equal(outcome.reason, undefined, "a transient defect is not a lease loss");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("lease lost mid-run: a definitive reclaim (409) on a heartbeat INTERRUPTS the agent instead of running to a doomed completion", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      let finished = false;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => {
          extendCalls += 1;
          // Winner extend (call 1) succeeds so the agent STARTS; the first heartbeat
          // beat (call 2) then reports a definitive reclaim.
          return extendCalls === 1
            ? Effect.void
            : failing("extendLock J1: HTTP 409 from http://engine/v2/jobs/J1 — Job 17818 is not activated");
        },
      });
      // A long-running agent: if the lease-loss race works it is INTERRUPTED and
      // never records `finished`.
      const runner = {
        ran: [] as string[],
        run: (j: { jobKey: string }) =>
          Effect.sync(() => runner.ran.push(j.jobKey)).pipe(
            Effect.flatMap(() => Effect.sleep(Duration.millis(10_000_000))),
            Effect.flatMap(() => Effect.sync(() => { finished = true; })),
          ),
      };
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J1", "a", "lease-J1"),
          worker!,
        ),
      );

      yield* TestClock.adjust(Duration.millis(60_000)); // first heartbeat beat → 409 lease-lost
      const outcome = yield* Fiber.join(fiber);

      assert.deepEqual(runner.ran, ["J1"], "agent started");
      assert.equal(finished, false, "agent was INTERRUPTED on lease loss, not run to completion");
      assert.equal(outcome.started, true);
      assert.equal(outcome.reason, "lock-lost");
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot released after the superseded run stopped");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("isLeaseLostError: definitive ownership-loss signals stop the heartbeat; transient blips do not", () => {
  const lost = [
    "extendLock J1: HTTP 409 from http://engine/v2/jobs/J1 — Job 5 is not activated",
    "extendLock J1: HTTP 404 from http://engine/v2/jobs/J1",
    "extendLock J1: SDK updateJob failed: JobLeaseMismatch",
    "extendLock J1: SDK updateJob failed: job not found",
    // SDK-shaped rejections that expose the status only in a generic message:
    "extendLock J1: SDK updateJob failed: Request failed with status code 409",
    "extendLock J1: SDK updateJob failed: Request failed with status code 404",
  ];
  const transient = [
    "extendLock J1: HTTP 503 from http://engine/v2/jobs/J1 — engine unavailable",
    "extendLock J1: HTTP 500 from http://engine/v2/jobs/J1",
    "extendLock J1: SDK updateJob failed: ETIMEDOUT",
    "extendLock J1: SDK updateJob failed: fetch failed",
    "extendLock J1: SDK updateJob failed: Request failed with status code 503",
  ];
  for (const m of lost) assert.equal(isLeaseLostError(new SupervisorError(m)), true, m);
  for (const m of transient) assert.equal(isLeaseLostError(new SupervisorError(m)), false, m);

  // SDK errors that carry the status NUMERICALLY (not in the message) are still
  // recognised by walking the `.cause` chain the port preserves.
  const sdk409 = new SupervisorError("extendLock J1 failed", { message: "boom", status: 409 });
  const sdkNested404 = new SupervisorError("extendLock J1 failed", {
    message: "wrapper",
    cause: { response: { status: 404 } },
  });
  const sdk500 = new SupervisorError("extendLock J1 failed", { message: "boom", statusCode: 500 });
  assert.equal(isLeaseLostError(sdk409), true, "numeric 409 on cause");
  assert.equal(isLeaseLostError(sdkNested404), true, "nested 404 via cause.response.status");
  assert.equal(isLeaseLostError(sdk500), false, "numeric 500 stays transient");
});

test("isLeaseLostError: an explicit transient HTTP status is authoritative over a lease-loss body", () => {
  // A 503 whose BODY carries a textual lease-loss signal ("upstream not found")
  // must NOT be classified as ownership loss: the explicit status wins, so the
  // fence-check returns `unknown` (exit 75) and the agent retries rather than
  // abandoning recoverable work. Regression for the fence-check 503 finding.
  const transientWithLostBody = [
    "extendLock J1: HTTP 503 from http://engine/v2/jobs/J1 — upstream not found",
    "extendLock J1: SDK updateJob failed: Request failed with status code 503: job not found",
    "extendLock J1: HTTP 429 from http://engine/v2/jobs/J1 — not activated",
  ];
  for (const m of transientWithLostBody) {
    assert.equal(isLeaseLostError(new SupervisorError(m)), false, m);
  }
  // The status may live only on the cause chain while the message carries the
  // misleading body text.
  const sdk503 = new SupervisorError("extendLock J1 failed: upstream not found", {
    message: "upstream not found",
    status: 503,
  });
  assert.equal(isLeaseLostError(sdk503), false, "numeric 503 on cause beats 'not found' body");
  // … while a definitive status with a lease-loss body is still lost.
  assert.equal(
    isLeaseLostError(new SupervisorError("extendLock J1: HTTP 404 from u — job not found")),
    true,
    "explicit 404 still lost",
  );
  // With NO status anywhere, the textual signals remain the fallback.
  assert.equal(isLeaseLostError(new SupervisorError("extendLock J1: job not found")), true, "bare body, no status");
  // leaseLostReason tracks the same authoritative status.
  assert.equal(leaseLostReason(new SupervisorError("x: HTTP 503 from u — not found")), "lease-lost: unrenewable");
});

test("#320: a STRUCTURED cause status beats a contradictory message status (lost + permanent classifiers)", () => {
  const msg503cause404 = new SupervisorError("extendLock J1: Request failed with status code 503", { status: 404 });
  assert.equal(isLeaseLostError(msg503cause404), true, "cause 404 wins over message 503");
  assert.equal(leaseLostReason(msg503cause404), "job-gone");
  const msg404cause503 = new SupervisorError("extendLock J1: HTTP 404 job not found", { response: { status: 503 } });
  assert.equal(isLeaseLostError(msg404cause503), false, "cause 503 wins over message 404");
  assert.equal(isTerminalRenewalError(msg404cause503), false);
});

test("#320: nested response.statusCode is a structured status", () => {
  const msg404nested503 = new SupervisorError("extendLock J1: HTTP 404 job not found", { cause: { response: { statusCode: 503 } } });
  assert.equal(isLeaseLostError(msg404nested503), false);
  assert.equal(isPermanentRenewalError(msg404nested503), false);
  assert.equal(isTerminalRenewalError(msg404nested503), false);
  const bareNested404 = new SupervisorError("extendLock J1: failed", { cause: { response: { statusCode: 404 } } });
  assert.equal(isLeaseLostError(bareNested404), true);
  assert.equal(leaseLostReason(bareNested404), "job-gone");
});

test("#320: explicit transient status is authoritative for the permanent-renewal classifier", () => {
  for (const m of ["extendLock J1: HTTP 503 from u — Unauthorized", "extendLock J1: HTTP 429 from u — Forbidden",
    "x: Request failed with status code 502: forbidden"]) {
    assert.equal(isPermanentRenewalError(new SupervisorError(m)), false, m);
    assert.equal(isTerminalRenewalError(new SupervisorError(m)), false, m);
  }
  assert.equal(isPermanentRenewalError(new SupervisorError("x: upstream", { status: 503, message: "Forbidden" })), false);
  assert.equal(isPermanentRenewalError(new SupervisorError("x: Forbidden", { status: 403 })), true);
  // No status anywhere: textual auth signals remain the fallback.
  assert.equal(isPermanentRenewalError(new SupervisorError("extendLock J1: unauthorized")), true);
  assert.equal(isPermanentRenewalError(new SupervisorError("extendLock J1: HTTP 401 from u")), true);
});

test("HUNG extend mid-run: a wedged extend that never resolves is bounded by extendTimeoutMs, counts toward the window, and interrupts the agent (a stall is not silent forever)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      let finished = false;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => {
          extendCalls += 1;
          // Winner extend (call 1) succeeds so the agent starts; every heartbeat
          // extend thereafter HANGS forever (models a wedged SDK `updateJob` /
          // socket with no timeout of its own). Without a per-extend deadline the
          // heartbeat fiber would block inside the first hung extend, never advance
          // its since-success clock, and never interrupt — letting the broker
          // reclaim the job while the agent runs on. With the bound, each hang is a
          // failed beat that burns toward the recovery window.
          return extendCalls === 1 ? Effect.void : (Effect.never as never);
        },
      });
      const runner = {
        ran: [] as string[],
        run: (j: { jobKey: string }) =>
          Effect.sync(() => runner.ran.push(j.jobKey)).pipe(
            Effect.flatMap(() => Effect.sleep(Duration.millis(10_000_000))),
            Effect.flatMap(() => Effect.sync(() => { finished = true; })),
          ),
      };
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          {
            engine,
            runner,
            registry: reg,
            logger: noopLogger,
            config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000, extendTimeoutMs: 60_000 },
          },
          job("J1", "a", "lease-J1"),
          worker!,
        ),
      );

      // Issue #734: each hung attempt burns its 60s timeout, retries back off
      // 5s/10s/20s, and a final attempt runs before the lapse is declared — all
      // within ~320s of start.
      yield* TestClock.adjust(Duration.millis(400_000));
      const outcome = yield* Fiber.join(fiber);

      assert.deepEqual(runner.ran, ["J1"], "agent started");
      assert.ok(extendCalls >= 2, `heartbeat kept attempting extends through the hangs, got ${extendCalls}`);
      assert.equal(finished, false, "agent was INTERRUPTED at window expiry, not left running on a hung heartbeat");
      assert.equal(outcome.started, true);
      assert.equal(outcome.reason, "lock-lost");
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot released after the lapsed run stopped");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("persistent TRANSIENT outage mid-run: retries a while, then interrupts once the recovery window elapses with no successful extend (no reclaim/duplicate run)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      let finished = false;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => {
          extendCalls += 1;
          // Winner extend (call 1) succeeds so the agent STARTS; every heartbeat
          // beat thereafter hits a TRANSIENT 503. Each is individually retryable,
          // but once the window (300s) passes with no successful extend the lock
          // has lapsed — the beat must stop retrying and interrupt the agent rather
          // than let it run on unlocked into a broker reclaim + duplicate run.
          return extendCalls === 1
            ? Effect.void
            : failing("extendLock J1: HTTP 503 from http://engine/v2/jobs/J1 — engine unavailable");
        },
      });
      const runner = {
        ran: [] as string[],
        run: (j: { jobKey: string }) =>
          Effect.sync(() => runner.ran.push(j.jobKey)).pipe(
            Effect.flatMap(() => Effect.sleep(Duration.millis(10_000_000))),
            Effect.flatMap(() => Effect.sync(() => { finished = true; })),
          ),
      };
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J1", "a", "lease-J1"),
          worker!,
        ),
      );

      // Advance a full window of continuous failure, in small steps so each
      // fast-retry backoff sleep fires at its own time.
      for (let i = 0; i < 60; i++) yield* TestClock.adjust(Duration.millis(5_000));
      const outcome = yield* Fiber.join(fiber);

      assert.deepEqual(runner.ran, ["J1"], "agent started");
      // It DID keep retrying transient blips (not give up on the first one) …
      assert.ok(extendCalls >= 4, `expected several retries before giving up, got ${extendCalls}`);
      // … but interrupted once the lock could no longer be held, never running on.
      assert.equal(finished, false, "agent was INTERRUPTED at window expiry, not run to completion");
      assert.equal(outcome.started, true);
      assert.equal(outcome.reason, "lock-lost");
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot released after the lapsed run stopped");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("renewal permanently impossible mid-run: a persistent 401/403/400 on a heartbeat INTERRUPTS the agent (never retries forever into a reclaim)", async () => {  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      let finished = false;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => {
          extendCalls += 1;
          // Winner extend (call 1) succeeds so the agent STARTS; every heartbeat
          // beat thereafter hits a permanent 403 that retrying can never fix. The
          // OLD behaviour swallowed this as "transient" and retried forever while
          // the lock lapsed → broker reclaim → duplicate run. It must now be
          // terminal and interrupt the agent.
          return extendCalls === 1
            ? Effect.void
            : failing("extendLock J1: HTTP 403 from http://engine/v2/jobs/J1 — forbidden");
        },
      });
      const runner = {
        ran: [] as string[],
        run: (j: { jobKey: string }) =>
          Effect.sync(() => runner.ran.push(j.jobKey)).pipe(
            Effect.flatMap(() => Effect.sleep(Duration.millis(10_000_000))),
            Effect.flatMap(() => Effect.sync(() => { finished = true; })),
          ),
      };
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J1", "a", "lease-J1"),
          worker!,
        ),
      );

      yield* TestClock.adjust(Duration.millis(60_000)); // first heartbeat beat → permanent 403
      const outcome = yield* Fiber.join(fiber);

      assert.deepEqual(runner.ran, ["J1"], "agent started");
      assert.equal(finished, false, "agent was INTERRUPTED once renewal became impossible, not run to completion");
      assert.ok(extendCalls <= 2, `beat must not retry a permanent error forever; got ${extendCalls} extends`);
      assert.equal(outcome.started, true);
      assert.equal(outcome.reason, "lock-lost");
      assert.deepEqual(yield* reg.pollTypes, ["a"], "slot released after the unrenewable run stopped");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("isPermanentRenewalError / isTerminalRenewalError: permanent 4xx are terminal; 429 + 5xx stay transient", () => {
  const permanent = [
    "extendLock J1: HTTP 400 from http://engine/v2/jobs/J1 — bad request",
    "extendLock J1: HTTP 401 from http://engine/v2/jobs/J1 — unauthorized",
    "extendLock J1: HTTP 403 from http://engine/v2/jobs/J1 — forbidden",
    "extendLock J1: HTTP 422 from http://engine/v2/jobs/J1",
  ];
  const transient = [
    "extendLock J1: HTTP 429 from http://engine/v2/jobs/J1 — rate limited",
    "extendLock J1: HTTP 503 from http://engine/v2/jobs/J1 — engine unavailable",
    "extendLock J1: HTTP 500 from http://engine/v2/jobs/J1",
    "extendLock J1: SDK updateJob failed: ETIMEDOUT",
  ];
  for (const m of permanent) {
    assert.equal(isPermanentRenewalError(new SupervisorError(m)), true, m);
    assert.equal(isTerminalRenewalError(new SupervisorError(m)), true, m);
  }
  for (const m of transient) {
    assert.equal(isPermanentRenewalError(new SupervisorError(m)), false, m);
    assert.equal(isTerminalRenewalError(new SupervisorError(m)), false, m);
  }
  // A definitive lease-loss (409/404) is terminal but is NOT a "permanent renewal"
  // error — it is ownership loss, classified by isLeaseLostError.
  const leaseLost = new SupervisorError("extendLock J1: HTTP 409 from http://engine/v2/jobs/J1 — not activated");
  assert.equal(isPermanentRenewalError(leaseLost), false);
  assert.equal(isTerminalRenewalError(leaseLost), true);
});

test("ownership: the job is claimed for the child's whole run and released after (issue #158)", async () => {
  const { makeOwnershipRegistry, makeOwnershipContext } = await import("../src/ownership.ts");
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = engineOk();
      const ownership = yield* makeOwnershipRegistry();
      const ctx = makeOwnershipContext(ownership, { currentHandle: Effect.succeed(null) });
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");

      // A runner that asserts, mid-run, that its job reads as claimed with zero
      // transcript output — the "green" acceptance for #158.
      let claimedDuringRun: readonly string[] = [];
      const runner = {
        ran: [] as string[],
        run: (j: { jobKey: string }) =>
          ownership.jobKeysFor("w1").pipe(
            Effect.tap((ks) => Effect.sync(() => {
              claimedDuringRun = ks;
              runner.ran.push(j.jobKey);
            })),
            Effect.asVoid,
          ),
      };

      yield* dispatch(
        { engine, runner, registry: reg, logger: noopLogger, config: defaultDispatchConfig, ownership: ctx },
        job("J1", "a"),
        worker!,
      );

      assert.deepEqual(claimedDuringRun, ["J1"], "claimed = working during the child's run");
      assert.deepEqual(yield* ownership.jobKeysFor("w1"), [], "released after the child exits");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

for (const [status, expected] of [[409, "lease-lost: 409"], [404, "job-gone"]] as const) {
  test(`#320 fence: a ${status} on a heartbeat notifies onLeaseLost ("${expected}") BEFORE the run is interrupted`, async () => {
    await Effect.runPromise(
      Effect.gen(function* () {
        let extendCalls = 0;
        const events: string[] = [];
        const engine = makeEngine({
          activate: () => Effect.succeed([]),
          extend: () => {
            extendCalls += 1;
            return extendCalls === 1 ? Effect.void : failing(`extendLock J1: HTTP ${status} from http://engine/v2/jobs/J1`);
          },
        });
        const runner = {
          run: (_j: { jobKey: string }) =>
            Effect.sleep(Duration.millis(10_000_000)).pipe(
              Effect.onInterrupt(() => Effect.sync(() => events.push("interrupted"))),
            ),
          onLeaseLost: (j: { jobKey: string }, reason: string) => events.push(`fence:${j.jobKey}:${reason}`),
        };
        const reg = yield* makeRegistry();
        yield* reg.add("w1", ["a"], 1);
        const worker = yield* reg.claim("a");
        const fiber = yield* Effect.forkChild(
          dispatch(
            { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
            job("J1", "a", "lease-J1"),
            worker!,
          ),
        );
        yield* TestClock.adjust(Duration.millis(60_000));
        const outcome = yield* Fiber.join(fiber);
        assert.equal(outcome.reason, "lock-lost");
        assert.deepEqual(events, [`fence:J1:${expected}`, "interrupted"]);
      }).pipe(Effect.provide(TestClock.layer())),
    );
  });
}

test("#320 leaseLostReason: status/permanent classification", () => {
  assert.equal(leaseLostReason(new SupervisorError("x: HTTP 409 from u")), "lease-lost: 409");
  assert.equal(leaseLostReason(new SupervisorError("x: HTTP 404 from u")), "job-gone");
  assert.equal(leaseLostReason(new SupervisorError("x failed", { status: 409 })), "lease-lost: 409");
  assert.equal(leaseLostReason(new SupervisorError("x: Job 5 is not activated")), "lease-lost: not-activated");
  assert.equal(leaseLostReason(new SupervisorError("x: HTTP 401 from u")), "lease-lost: unrenewable");
});

test("#320 fence: a confirmed out-of-band (fence-check) renewal prevents a false 'lapsed' lease-loss", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const events: string[] = [];
      let extendCalls = 0;
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        // The initial extend succeeds; every heartbeat renewal then fails transiently.
        extend: () => (++extendCalls === 1 ? Effect.void : failing("extendLock J1: HTTP 503 from u")),
      });
      const runner = {
        run: (_j: { jobKey: string }) =>
          Effect.sleep(Duration.millis(400_000)).pipe(Effect.tap(() => Effect.sync(() => events.push("done")))),
        onLeaseLost: (_j: { jobKey: string }, reason: string) => events.push(`fence:${reason}`),
      };
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");
      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger: noopLogger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J1", "a", "lease-J1"),
          worker!,
        ),
      );
      yield* TestClock.adjust(Duration.millis(200_000));
      yield* recordExternalRenewal("J1", "lease-J1");
      yield* recordExternalRenewal("J1", "other-lease"); // a different activation: ignored
      yield* TestClock.adjust(Duration.millis(200_000));
      const outcome = yield* Fiber.join(fiber);
      assert.equal(outcome.started, true);
      assert.deepEqual(events, ["done"], "no lapsed fence: the fence-check renewal kept the lock fresh");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

// ---- Issue #734: longer grace, fast retry, and the engine decides a lapse ----

type Mode = (call: number, now: number) => "ok" | "transient" | "hang" | "lost";
const runScenario = (opts: {
  mode: Mode;
  config?: { recoveryWindowMs: number; extendIntervalMs: number };
  runMs: number;
  advance: (step: (ms: number) => Effect.Effect<void>) => Effect.Effect<void>;
  finalAttemptOutcome?: "ok" | "lost" | "transient";
  // Called when the final attempt starts (e.g. to record a fence-check renewal mid-attempt).
  onFinalAttempt?: () => Effect.Effect<void>;
  // Wall-clock skew added to what the dispatcher observes, WITHOUT firing scheduled sleepers
  // (TestClock.adjust runs due sleepers at their scheduled times): simulates a frozen process waking.
  skew?: { ms: number };
}) =>
  Effect.gen(function* () {
    const logs: string[] = [];
    const okTimes: number[] = [];
    let calls = 0;
    let finalArmed = false;
    let finished = false;
    const engine = makeEngine({
      activate: () => Effect.succeed([]),
      extend: () =>
        Effect.suspend(() => {
          calls += 1;
          return Effect.flatMap(Effect.clockWith((c) => c.currentTimeMillis), (now) => {
            const isFinal = finalArmed && opts.finalAttemptOutcome;
            const m = isFinal ? opts.finalAttemptOutcome! : calls === 1 ? "ok" : opts.mode(calls, now);
            const pre = isFinal && opts.onFinalAttempt ? opts.onFinalAttempt() : Effect.void;
            finalArmed = false;
            if (m === "ok") { okTimes.push(now); return pre; }
            if (m === "hang") return Effect.never as never;
            if (m === "lost") return Effect.andThen(pre, failing("extendLock J1: HTTP 404 from u — job not found"));
            return Effect.andThen(pre, failing("extendLock J1: HTTP 503 from u — engine unavailable"));
          });
        }),
    });
    const logger = {
      info: (m: string) => { logs.push(m); },
      warn: (m: string) => { logs.push(m); if (m.includes("final attempt")) finalArmed = true; },
    };
    const runner = {
      run: (_j: { jobKey: string }) =>
        Effect.sleep(Duration.millis(opts.runMs)).pipe(Effect.tap(() => Effect.sync(() => { finished = true; }))),
    };
    const reg = yield* makeRegistry();
    yield* reg.add("w1", ["a"], 1);
    const worker = yield* reg.claim("a");
    const base = yield* Clock.Clock;
    const skew = opts.skew ?? { ms: 0 };
    const skewed: Clock.Clock = {
      currentTimeMillisUnsafe: () => base.currentTimeMillisUnsafe() + skew.ms,
      currentTimeMillis: Effect.sync(() => base.currentTimeMillisUnsafe() + skew.ms),
      currentTimeNanosUnsafe: () => base.currentTimeNanosUnsafe() + BigInt(skew.ms) * 1_000_000n,
      currentTimeNanos: Effect.sync(() => base.currentTimeNanosUnsafe() + BigInt(skew.ms) * 1_000_000n),
      monotonicTimeNanosUnsafe: () => base.monotonicTimeNanosUnsafe(),
      monotonicTimeNanos: base.monotonicTimeNanos,
      sleep: (d) => base.sleep(d),
    };
    const fiber = yield* Effect.forkChild(
      dispatch(
        { engine, runner, registry: reg, logger, config: opts.config ?? defaultDispatchConfig },
        job("J1", "a", "lease-J1"),
        worker!,
      ).pipe(Effect.provideService(Clock.Clock, skewed)),
    );
    yield* opts.advance((ms) => TestClock.adjust(Duration.millis(ms)));
    const outcome = yield* Fiber.join(fiber);
    return { outcome, finished, logs, calls, okTimes };
  }).pipe(Effect.provide(TestClock.layer()));

const stepBy = (total: number, step = 1_000) => (adj: (ms: number) => Effect.Effect<void>) =>
  Effect.gen(function* () { for (let t = 0; t < total; t += step) yield* adj(step); });

test("#734 defaults: 15-minute recovery window, 60s refresh", () => {
  assert.equal(defaultDispatchConfig.recoveryWindowMs, 900_000);
  assert.equal(defaultDispatchConfig.extendIntervalMs, 60_000);
});

for (const kind of ["transient", "hang"] as const) {
  test(`#734: an engine whose extends ${kind === "hang" ? "hang" : "fail"} for 4 minutes and then recover keeps the job`, async () => {
    const r = await Effect.runPromise(runScenario({
      // Fails from the first heartbeat (t=60s) until t=300s, then recovers.
      mode: (_c, now) => (now < 300_000 ? kind : "ok"),
      runMs: 600_000,
      advance: stepBy(620_000),
    }));
    assert.equal(r.outcome.reason, undefined, "not lock-lost");
    assert.equal(r.finished, true, "the agent ran to completion");
    assert.ok(r.logs.some((l) => /heartbeat extend recovered after \d+ms, \d+ attempts/.test(l)), r.logs.join("\n"));
  });
}

test("#734: a lease-lost 404 still aborts immediately (no retries)", async () => {
  const r = await Effect.runPromise(runScenario({
    mode: () => "lost",
    runMs: 600_000,
    advance: stepBy(61_000),
  }));
  assert.equal(r.outcome.reason, "lock-lost");
  assert.equal(r.finished, false);
  assert.equal(r.calls, 2, "winner + one heartbeat, no retry after a terminal error");
});

for (const [final, expectLost] of [["ok", false], ["lost", true], ["transient", true]] as const) {
  test(`#734: final attempt before declaring a lapse — ${final} → ${expectLost ? "abort" : "continue"}`, async () => {
    const r = await Effect.runPromise(runScenario({
      mode: () => "transient",
      config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 },
      finalAttemptOutcome: final,
      runMs: 400_000,
      advance: stepBy(420_000),
    }));
    assert.ok(r.logs.some((l) => l.includes("final attempt")), "the final attempt ran");
    assert.equal(r.outcome.reason, expectLost ? "lock-lost" : undefined);
    assert.equal(r.finished, !expectLost);
  });
}

test("#734: a fence-check renewal landing during a failed final attempt keeps the job (no lapse)", async () => {
  const r = await Effect.runPromise(runScenario({
    mode: () => "transient",
    config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 },
    finalAttemptOutcome: "transient",
    onFinalAttempt: () => recordExternalRenewal("J1", "lease-J1"),
    runMs: 400_000,
    advance: stepBy(420_000),
  }));
  assert.ok(r.logs.some((l) => l.includes("renewed out of band")), r.logs.join("\n"));
  assert.equal(r.outcome.reason, undefined, "not lock-lost");
  assert.equal(r.finished, true);
});

test("#734: a failed final attempt rescued by an out-of-band renewal is counted in the recovery log", async () => {
  let rescued = false;
  const r = await Effect.runPromise(runScenario({
    mode: () => (rescued ? "ok" : "transient"),
    config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 },
    finalAttemptOutcome: "transient",
    onFinalAttempt: () => recordExternalRenewal("J1", "lease-J1").pipe(Effect.tap(() => Effect.sync(() => { rescued = true; }))),
    runMs: 400_000,
    advance: stepBy(420_000),
  }));
  const retries = r.logs.filter((l) => l.includes("heartbeat extend failed (transient")).length;
  const finals = r.logs.filter((l) => l.includes("final attempt before declaring")).length;
  const rec = r.logs.map((l) => /recovered after \d+ms, (\d+) attempts/.exec(l)).find(Boolean);
  assert.ok(rec, r.logs.join("\n"));
  // every failed attempt (retries + the failed final, which each follow a failure) + the success
  assert.equal(Number(rec[1]), retries + 2 * finals + 1, r.logs.join("\n"));
  assert.equal(r.outcome.reason, undefined);
});

for (const [mode, expectLost] of [["ok", false], ["lost", true]] as const) {
  test(`#734: a process frozen past the window then woken — extend ${mode === "ok" ? "succeeds → continue" : "404 → abort"}`, async () => {
    const skew = { ms: 0 };
    const WAKE = 1_000_000;
    const r = await Effect.runPromise(runScenario({
      // Healthy until the wake; then the engine answers `mode`.
      mode: (_c, now) => (now >= WAKE ? mode : "ok"),
      config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 },
      runMs: 400_000,
      skew,
      // Renew normally to t=61s, then "sleep": the observed wall clock jumps past the window
      // without any heartbeat firing in between; the next scheduled beat is the first post-wake extend.
      advance: (adj) => Effect.gen(function* () {
        yield* stepBy(61_000)(adj);
        skew.ms = WAKE;
        yield* stepBy(400_000, 10_000)(adj);
      }),
    }));
    assert.equal(r.outcome.reason, expectLost ? "lock-lost" : undefined);
    assert.equal(r.finished, !expectLost);
    if (!expectLost) {
      const firstWake = r.okTimes.find((t) => t >= WAKE)!;
      const lastBefore = Math.max(...r.okTimes.filter((t) => t < WAKE));
      assert.ok(firstWake - lastBefore > 300_000, `first post-wake extend ${firstWake - lastBefore}ms after the last success`);
    }
  });
}

// ---- Issue #742: completed / engine-cancelled jobs are not "lock lost" ----
const captureLogger = () => {
  const warns: string[] = [];
  return { warns, logger: { info: () => {}, debug: () => {}, warn: (m: string) => { warns.push(m); } } };
};

test("#742: completing a job while a beat is due → no extend after settle, no lock loss, no fence", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      const fences: string[] = [];
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: () => {
          extendCalls += 1;
          return extendCalls === 1 ? Effect.void : failing("SDK updateJob failed: NOT_FOUND | Job not found — No job with key 1");
        },
      });
      const runner = {
        // The agent finishes, the runner starts settling, and the complete call is
        // still in flight when the heartbeat beat comes due.
        run: (j: { jobKey: string }) =>
          Effect.sleep(Duration.millis(59_000)).pipe(
            Effect.flatMap(() => Effect.sync(() => markJobSettling(j.jobKey, "lease"))),
            Effect.flatMap(() => Effect.sleep(Duration.millis(5_000))),
          ),
        onLeaseLost: (_j: { jobKey: string }, reason: string) => fences.push(reason),
      };
      const { warns, logger } = captureLogger();
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");
      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J742", "a", "lease"),
          worker!,
        ),
      );
      yield* TestClock.adjust(Duration.millis(70_000));
      const outcome = yield* Fiber.join(fiber);
      assert.equal(outcome.reason, undefined);
      assert.equal(extendCalls, 1, "no extend once settling started");
      assert.deepEqual(fences, []);
      assert.deepEqual(warns.filter((w) => /lock lost|cancelled/.test(w)), []);
      assert.equal(isJobSettling("J742", "lease"), false, "settling state cleared after dispatch");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("#742: an extend NOT_FOUND racing a settle is ignored", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      const fences: string[] = [];
      const engine = makeEngine({
        activate: () => Effect.succeed([]),
        extend: (jobKey: string) => {
          extendCalls += 1;
          if (extendCalls === 1) return Effect.void;
          // The complete lands while this extend is in flight.
          markJobSettling(jobKey, "lease");
          return failing("SDK updateJob failed: NOT_FOUND | Job not found");
        },
      });
      const runner = {
        run: (_j: { jobKey: string }) => Effect.sleep(Duration.millis(65_000)),
        onLeaseLost: (_j: { jobKey: string }, reason: string) => fences.push(reason),
      };
      const { warns, logger } = captureLogger();
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");
      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J742b", "a", "lease"),
          worker!,
        ),
      );
      yield* TestClock.adjust(Duration.millis(70_000));
      const outcome = yield* Fiber.join(fiber);
      assert.equal(outcome.reason, undefined);
      assert.equal(extendCalls, 2);
      assert.deepEqual(fences, []);
      assert.deepEqual(warns.filter((w) => /lock lost|cancelled/.test(w)), []);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

const runToTerminal = (extendErr: () => Effect.Effect<never, SupervisorError>, cfg = { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 }) =>
  Effect.gen(function* () {
    let extendCalls = 0;
    let interrupted = false;
    const engine = makeEngine({
      activate: () => Effect.succeed([]),
      extend: () => {
        extendCalls += 1;
        return extendCalls === 1 ? Effect.void : extendErr();
      },
    });
    const runner = {
      run: (_j: { jobKey: string }) =>
        Effect.sleep(Duration.millis(10_000_000)).pipe(Effect.onInterrupt(() => Effect.sync(() => { interrupted = true; }))),
    };
    const { warns, logger } = captureLogger();
    const reg = yield* makeRegistry();
    yield* reg.add("w1", ["a"], 1);
    const worker = yield* reg.claim("a");
    const fiber = yield* Effect.forkChild(
      dispatch({ engine, runner, registry: reg, logger, config: cfg }, job("J9", "a", "lease"), worker!),
    );
    yield* TestClock.adjust(Duration.millis(cfg.recoveryWindowMs + 120_000));
    const outcome = yield* Fiber.join(fiber);
    return { outcome, interrupted, warns };
  }).pipe(Effect.provide(TestClock.layer()));

test("#742: an extend NOT_FOUND for a running job stops the agent and logs 'job cancelled'", async () => {
  const r = await Effect.runPromise(runToTerminal(() => failing("SDK updateJob failed: NOT_FOUND | Job not found — No job with key 9")));
  assert.equal(r.interrupted, true);
  assert.equal(r.outcome.reason, "lock-lost");
  assert.ok(r.warns.some((w) => w.includes("job J9: job cancelled by the engine (no longer exists) — agent stopped")), r.warns.join("\n"));
  assert.ok(!r.warns.some((w) => /lock lost/.test(w)));
});

test("#742: an INVALID_STATE lease mismatch logs 'lock lost: superseded'", async () => {
  const r = await Effect.runPromise(runToTerminal(() =>
    Effect.fail(new SupervisorError("SDK updateJob failed: INVALID_STATE | Command requires the current lease", { status: 409 }))));
  assert.equal(r.interrupted, true);
  assert.ok(r.warns.some((w) => w.includes("job J9: lock lost: superseded")), r.warns.join("\n"));
});

test("#742: a lapse logs 'lock lost: lapsed'", async () => {
  const r = await Effect.runPromise(runToTerminal(() => failing("HTTP 503 from u")));
  assert.equal(r.interrupted, true);
  assert.ok(r.warns.some((w) => w.includes("job J9: lock lost: lapsed")), r.warns.join("\n"));
});

test("#742: renewalEndKind classification", () => {
  assert.equal(renewalEndKind(new SupervisorError("x: HTTP 404 from u")), "cancelled");
  assert.equal(renewalEndKind(new SupervisorError("SDK updateJob failed: NOT_FOUND | Job not found")), "cancelled");
  assert.equal(renewalEndKind(new SupervisorError("x: HTTP 409 from u")), "superseded");
  assert.equal(renewalEndKind(new SupervisorError("x: Job 5 is not activated")), "superseded");
  assert.equal(renewalEndKind(new SupervisorError("x: HTTP 401 from u")), "unrenewable");
  assert.equal(leaseLostReason(new SupervisorError("SDK updateJob failed: NOT_FOUND | Job not found")), "job-gone");
});

test("#742: a late settle from a stale activation does not disable the replacement's heartbeat", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      let extendCalls = 0;
      const engine = makeEngine({ activate: () => Effect.succeed([]), extend: () => { extendCalls += 1; return Effect.void; } });
      const runner = {
        run: (j: { jobKey: string }) =>
          Effect.sleep(Duration.millis(10_000)).pipe(
            // The interrupted, superseded runner (old lease) settles late.
            Effect.flatMap(() => Effect.sync(() => markJobSettling(j.jobKey, "old-lease"))),
            Effect.flatMap(() => Effect.sleep(Duration.millis(125_000))),
          ),
        onLeaseLost: () => {},
      };
      const { logger } = captureLogger();
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");
      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000 } },
          job("J742s", "a", "lease"),
          worker!,
        ),
      );
      yield* TestClock.adjust(Duration.millis(140_000));
      yield* Fiber.join(fiber);
      assert.equal(isJobSettling("J742s", "old-lease"), false);
      assert.equal(extendCalls, 3, "winner extend + two heartbeat extends still happen");
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("#742: a settle that never resolves releases the dispatch without lock loss or fence", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const fences: string[] = [];
      const engine = makeEngine({ activate: () => Effect.succeed([]), extend: () => Effect.void });
      const runner = {
        run: (j: { jobKey: string }) =>
          Effect.sync(() => markJobSettling(j.jobKey, "lease")).pipe(Effect.flatMap(() => Effect.never)),
        onLeaseLost: (_j: { jobKey: string }, reason: string) => fences.push(reason),
      };
      const { warns, logger } = captureLogger();
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["a"], 1);
      const worker = yield* reg.claim("a");
      const fiber = yield* Effect.forkChild(
        dispatch(
          { engine, runner, registry: reg, logger, config: { recoveryWindowMs: 300_000, extendIntervalMs: 60_000, settleTimeoutMs: 120_000 } },
          job("J742t", "a", "lease"),
          worker!,
        ),
      );
      yield* TestClock.adjust(Duration.millis(200_000));
      const outcome = yield* Fiber.join(fiber);
      assert.equal(outcome.reason, undefined);
      assert.deepEqual(fences, []);
      assert.ok(warns.some((w) => /settlement outcome unknown/.test(w)));
      assert.deepEqual(warns.filter((w) => /lock lost/.test(w)), []);
      assert.equal(isJobSettling("J742t", "lease"), false);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});
