import assert from "node:assert/strict";
import { test } from "node:test";
import { Duration, Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import { defaultActivationConfig } from "../src/activation.ts";
import { makeSupervisor } from "../src/supervisor.ts";
import { makeRegistry } from "../src/registry.ts";
import { SupervisorError, noopLogger } from "../src/ports.ts";
import { activateAfter, activateBatchAfter, job, makeEngine, makeReader, makeRunner } from "./fakes.ts";

const scan = (xml: string) =>
  xml.split(",").filter(Boolean).map((taskType) => ({ taskType, process: "p" }));

test("end-to-end: a job is activated, its worker claimed, winner extended, agent run — and a BUSY type generates zero further activation", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({
        activate: activateAfter({ x: { job: job("Jx", "x"), delayMs: 10 } }),
      });
      const runner = makeRunner(100_000); // agent holds the slot for 100s
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x"], 1);
      const reader = makeReader([[]], {});

      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
        config: { idleSpacingMs: 1_000, activation: { ...defaultActivationConfig, requestTimeoutMs: 10_000, initialLockMs: 15_000, emptyPollBackoffMs: 0, maxBatchPerType: 10 } },
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(10)); // winning long-poll resolves
      yield* TestClock.adjust(Duration.millis(5)); // let dispatch fork run

      assert.deepEqual(runner.ran, ["Jx"], "the winning job was dispatched to the agent runner");
      assert.ok(engine.extended.some((e) => e.jobKey === "Jx"), "winner extended to the recovery window");
      assert.deepEqual(yield* reg.pollTypes, [], "type x is busy → no free slot");

      // Advance well past the long-poll window: because x is busy, NO new activation
      // is issued for it (per-type capacity gating — the whole point of the rewrite).
      yield* TestClock.adjust(Duration.millis(30_000));
      assert.equal(
        engine.activateCalls.filter((t) => t === "x").length,
        1,
        "exactly one activation while busy — zero over-activation",
      );

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("onFirstActivation fires exactly once, only after the first SUCCESSFUL activation response (#253 / #340 review readiness handshake)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      // Readiness must be proven by the engine answering an activation request —
      // NOT by the poll set merely being non-empty, otherwise a replacement whose
      // polls all fail would read ready and the reload would drain the old worker.
      const engine = makeEngine({
        activate: activateAfter({ x: { job: job("Jx", "x"), delayMs: 50_000 } }),
      });
      const runner = makeRunner(1_000);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x"], 1);
      const reader = makeReader([[]], {});

      let fired = 0;
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
        onFirstActivation: Effect.sync(() => { fired += 1; }),
        config: { idleSpacingMs: 1_000, activation: { ...defaultActivationConfig, requestTimeoutMs: 60_000, initialLockMs: 15_000, emptyPollBackoffMs: 0, maxBatchPerType: 10 } },
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(1));
      assert.equal(fired, 0, "not ready while the first activation request is still outstanding");
      yield* TestClock.adjust(Duration.millis(50_000));
      assert.equal(fired, 1, "readiness fired once the engine answered an activation request");

      // Drive many further ticks: it is a one-shot handshake, never re-fired.
      yield* TestClock.adjust(Duration.millis(120_000));
      assert.equal(fired, 1, "onFirstActivation is a one-shot handshake");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("onFirstActivation never fires while every activation request FAILS (#340 review: readiness requires a successful response)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({
        activate: () => Effect.fail(new SupervisorError("fetch failed")),
      });
      const runner = makeRunner(1_000);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x", "y"], 1);
      const reader = makeReader([[]], {});

      let fired = 0;
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
        onFirstActivation: Effect.sync(() => { fired += 1; }),
        config: { idleSpacingMs: 1_000, activation: { ...defaultActivationConfig, requestTimeoutMs: 10_000, initialLockMs: 15_000, emptyPollBackoffMs: 0, maxBatchPerType: 10 } },
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(300_000));
      assert.ok(engine.activateCalls.length > 2, "the loop kept polling");
      assert.equal(fired, 0, "a worker whose polls all fail is never reported ready");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("onFirstActivation does NOT fire while the worker has zero serviceable types — it fires once types arrive (#253 leasing-gated readiness)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      // An --auto worker whose initial engine read failed enters the loop with
      // ZERO serviceable types (registered with no types; reconcile keeps the empty
      // set because the reader has nothing yet). Readiness must NOT be stamped while
      // it cannot lease — otherwise the rolling reload would drain the next worker
      // while this replacement has no pollers. It becomes ready only once reconcile
      // fills in a serviceable type and the loop begins leasing.
      const engine = makeEngine({
        activate: activateAfter({ x: { job: job("Jx", "x"), delayMs: 10 } }),
      });
      const runner = makeRunner(1_000);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", [], 1); // zero serviceable types at loop entry
      // Reconcile reads empty first, then discovers type "x" on a later crawl.
      const reader = makeReader([[], ["x"]], { "x": "x" });


      let fired = 0;
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
        autoWorkerId: "w1", // reconcile rewrites w1's serviceable types
        onFirstActivation: Effect.sync(() => { fired += 1; }),
        config: { idleSpacingMs: 1_000, reconcileIntervalMs: 5_000, activation: { ...defaultActivationConfig, requestTimeoutMs: 60_000, initialLockMs: 15_000, emptyPollBackoffMs: 0, maxBatchPerType: 10 } },
      });

      const fiber = yield* Effect.forkChild(sup.run);
      // First reconcile (immediate) reads [] → w1 still has zero types → idle ticks
      // only, so readiness must NOT have fired despite the loop being up.
      yield* TestClock.adjust(Duration.millis(1));
      assert.equal(fired, 0, "no readiness stamp while the worker has zero serviceable types");
      yield* TestClock.adjust(Duration.millis(3_000));
      assert.equal(fired, 0, "still not ready — idling with nothing to lease");

      // Second reconcile crawl discovers type "x"; the next non-empty tick leases
      // and stamps readiness exactly once.
      yield* TestClock.adjust(Duration.millis(5_000));
      assert.equal(fired, 1, "readiness fired once the worker gained a serviceable type and began leasing");
      yield* TestClock.adjust(Duration.millis(30_000));
      assert.equal(fired, 1, "still a one-shot handshake after it fired");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});


test("a throwing onFirstActivation is swallowed — the loop keeps activating (#253 best-effort handshake)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      // The readiness handshake is best-effort: a defect thrown by the injected
      // thunk (e.g. the plugin's writeActivity() hitting an fs error) must NOT
      // terminate run before the first activation tick.
      const engine = makeEngine({
        activate: activateAfter({ x: { job: job("Jx", "x"), delayMs: 10 } }),
      });
      const runner = makeRunner(1_000);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x"], 1);
      const reader = makeReader([[]], {});

      let fired = 0;
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
        onFirstActivation: Effect.sync(() => { fired += 1; throw new Error("marker write failed"); }),
        config: { idleSpacingMs: 1_000, activation: { ...defaultActivationConfig, requestTimeoutMs: 10_000, initialLockMs: 15_000, emptyPollBackoffMs: 0, maxBatchPerType: 10 } },
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(10)); // winning long-poll resolves
      yield* TestClock.adjust(Duration.millis(5)); // let dispatch fork run

      assert.equal(fired, 1, "the handshake did run (and threw)");
      // Despite the thrown defect, the loop reached its first activation and
      // dispatched the job — run was NOT terminated by the handshake failure.
      assert.deepEqual(runner.ran, ["Jx"], "the loop kept activating after the handshake threw");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("reconcile wiring: an --auto worker's serviceable types are published from the cached crawl", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: () => Effect.never as never });
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("auto", [], 1); // starts servicing nothing
      const reader = makeReader([["k1", "k2"]], { k1: "alpha", k2: "beta" });

      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        autoWorkerId: "auto",
        logger: noopLogger,
      });

      assert.deepEqual(yield* reg.pollTypes, []);
      yield* sup.reconcileOnce;
      assert.deepEqual([...(yield* reg.pollTypes)].sort(), ["alpha", "beta"]);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("reconcile wiring: explicit --job-type extras survive the auto reconcile rewrite", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: () => Effect.never as never });
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      // Seeded with the extra explicit type; reconcile must NOT drop it.
      yield* reg.add("auto", ["explicit:extra"], 1);
      const reader = makeReader([["k1", "k2"]], { k1: "alpha", k2: "beta" });

      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        autoWorkerId: "auto",
        autoExtraTypes: ["explicit:extra"],
        logger: noopLogger,
      });

      yield* sup.reconcileOnce;
      assert.deepEqual(
        [...(yield* reg.pollTypes)].sort(),
        ["alpha", "beta", "explicit:extra"],
        "the engine-read set is unioned with the explicit extra, not replaced",
      );
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("reconcile wiring: a PARTIAL pass keeps the worker's startup types until a complete pass (PR #450 review)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: () => Effect.never as never });
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("auto", ["agent:startup"], 1); // discovered at startup
      const base = makeReader([["k1", "k2"]], { k1: "alpha", k2: "agent:startup" });
      let failK2 = true;
      const reader = {
        ...base,
        getProcessDefinitionXml: (key: string) =>
          key === "k2" && failK2
            ? Effect.fail(new SupervisorError("boom"))
            : base.getProcessDefinitionXml(key),
      };
      const sup = yield* makeSupervisor({ engine, runner, registry: reg, reconcileReader: reader, scan, autoWorkerId: "auto", logger: noopLogger });

      yield* sup.reconcileOnce; // k2 fails: startup type must survive
      assert.deepEqual([...(yield* reg.pollTypes)].sort(), ["agent:startup", "alpha"]);
      failK2 = false;
      yield* sup.reconcileOnce;
      assert.deepEqual([...(yield* reg.pollTypes)].sort(), ["agent:startup", "alpha"]);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("reconcile wiring: a COMPLETE pass drops types no longer deployed", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: () => Effect.never as never });
      const runner = makeRunner(0);
      const reg = yield* makeRegistry();
      yield* reg.add("auto", ["agent:stale"], 1);
      const reader = makeReader([["k1"]], { k1: "alpha" });
      const sup = yield* makeSupervisor({ engine, runner, registry: reg, reconcileReader: reader, scan, autoWorkerId: "auto", logger: noopLogger });
      yield* sup.reconcileOnce;
      assert.deepEqual([...(yield* reg.pollTypes)], ["alpha"]);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("homogeneous fan-out: N idle workers on one type fill in a SINGLE activation round", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({
        activate: activateBatchAfter({
          x: { jobs: [job("J1", "x"), job("J2", "x"), job("J3", "x")], delayMs: 10 },
        }),
      });
      const runner = makeRunner(100_000); // each agent holds its slot
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x"], 1);
      yield* reg.add("w2", ["x"], 1);
      yield* reg.add("w3", ["x"], 1);
      const reader = makeReader([[]], {});

      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(10)); // the single long-poll resolves with 3 jobs
      yield* TestClock.adjust(Duration.millis(5)); // let the 3 dispatch forks run

      assert.deepEqual(runner.ran.slice().sort(), ["J1", "J2", "J3"], "all 3 slots filled from one round");
      assert.equal(
        engine.activateCalls.filter((t) => t === "x").length,
        1,
        "exactly ONE activation round filled all 3 slots (not 3 max-1 rounds)",
      );
      assert.equal(engine.activateRequests[0]!.maxJobsToActivate, 3, "batch sized to the free-slot count");
      assert.deepEqual(yield* reg.pollTypes, [], "all workers busy");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("heterogeneous mix: the winning type pulls up to its own free-slot count; each type is polled with its batch size", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({
        activate: activateBatchAfter({
          a: { jobs: [job("Ja1", "a"), job("Ja2", "a")], delayMs: 5 },
          b: { jobs: [job("Jb1", "b")], delayMs: 500 },
        }),
      });
      const runner = makeRunner(100_000);
      const reg = yield* makeRegistry();
      yield* reg.add("wa1", ["a"], 1);
      yield* reg.add("wa2", ["a"], 1);
      yield* reg.add("wb1", ["b"], 1);
      const reader = makeReader([[]], {});

      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(5)); // "a" answers first
      yield* TestClock.adjust(Duration.millis(50)); // the preference gather window (#797) closes; b is interrupted
      yield* TestClock.adjust(Duration.millis(5)); // let both "a" dispatches run

      assert.deepEqual(runner.ran.slice().sort(), ["Ja1", "Ja2"], "type a pulled BOTH its free slots in one round");
      // Each type was polled sized to its own free-slot count (a:2, b:1).
      const reqByType = new Map(engine.activateRequests.map((r) => [r.type, r.maxJobsToActivate]));
      assert.equal(reqByType.get("a"), 2);
      assert.equal(reqByType.get("b"), 1);
      // b's poll was interrupted before it leased — its lease lapses, nothing extended for b.
      assert.ok(!engine.leased.includes("Jb1"), "losing type b never leased");
      assert.ok(!engine.extended.some((e) => e.jobKey === "Jb1"), "losing type b never extended");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("unplaceable extras go to the parking lot (not failed) and are promoted when a slot frees", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      // Over-returns 2 jobs for "x" regardless of the requested batch — models a
      // slot raced away between poll and claim, so one job cannot be placed.
      const engine = makeEngine({
        activate: (req) =>
          req.type === "x"
            ? Effect.sleep(Duration.millis(10)).pipe(Effect.as([job("J1", "x"), job("J2", "x")]))
            : (Effect.never as never),
      });
      const runner = makeRunner(100_000);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x"], 1);
      yield* reg.add("w2", ["x"], 1);
      // Make w1 busy so only ONE slot is free — J2 will be unplaceable.
      const busyWorker = yield* reg.claim("x");
      assert.ok(busyWorker);
      const reader = makeReader([[]], {});

      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
      });

      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(10)); // long-poll resolves with 2 jobs
      yield* TestClock.adjust(Duration.millis(5)); // dispatch J1, park J2

      assert.deepEqual(runner.ran, ["J1"], "J1 dispatched to the one free worker");
      assert.equal(yield* sup.parking.size, 1, "J2 parked (unplaceable), NOT failed");
      assert.deepEqual(engine.extended.filter((e) => e.jobKey === "J2"), [], "parked J2 not extended while waiting");

      // Free the busy worker → a later tick promotes the parked J2 onto it.
      yield* reg.releaseWorker(busyWorker!);
      yield* TestClock.adjust(Duration.millis(1_000)); // wake the idle-spacing tick → promote J2
      yield* TestClock.adjust(Duration.millis(5)); // let the promoted dispatch fork run

      assert.deepEqual(runner.ran.slice().sort(), ["J1", "J2"], "parked J2 promoted onto the freed slot");
      assert.equal(yield* sup.parking.size, 0, "parking lot drained");

      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("reconcile 401/403 emits a distinct loud auth warning instead of the generic transient skip (#315)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const warnings: string[] = [];
      const logger = { info: () => {}, warn: (msg: string) => { warnings.push(msg); }, debug: () => {} };
      const engine = makeEngine({ activate: activateAfter({}) });
      const runner = makeRunner(100);
      const reg = yield* makeRegistry();
      yield* reg.add("auto-w", [], 1);

      // 401 on reconcile → loud auth-failed warning naming --auto 0-job-types impact.
      const reader401 = {
        searchProcessDefinitionKeys: () =>
          Effect.fail(new SupervisorError("C8 REST process-definitions/search failed: 401 Unauthorized", { status: 401 })),
        getProcessDefinitionXml: () => Effect.succeed(""),
      };
      const sup401 = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader401,
        scan,
        logger,
        autoWorkerId: "auto-w",
      });
      yield* sup401.reconcileOnce;
      assert.equal(warnings.length, 1);
      const w401 = warnings[0] ?? "";
      assert.match(w401, /RECONCILE AUTH FAILED/);
      assert.match(w401, /401 Unauthorized/);
      assert.match(w401, /--auto worker may be serving 0 job types/);
      assert.doesNotMatch(w401, /reconcile skipped/);

      // 403 on reconcile → same loud auth-failed warning.
      warnings.length = 0;
      const reader403 = {
        searchProcessDefinitionKeys: () =>
          Effect.fail(new SupervisorError("C8 REST process-definitions/search failed: 403 Forbidden", { status: 403 })),
        getProcessDefinitionXml: () => Effect.succeed(""),
      };
      const sup403 = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader403,
        scan,
        logger,
      });
      yield* sup403.reconcileOnce;
      assert.equal(warnings.length, 1);
      const w403 = warnings[0] ?? "";
      assert.match(w403, /RECONCILE AUTH FAILED/);
      assert.match(w403, /403 Forbidden/);
      assert.doesNotMatch(w403, /--auto worker/);

      // Transient 503 → still the routine transient skip warning.
      warnings.length = 0;
      const reader503 = {
        searchProcessDefinitionKeys: () =>
          Effect.fail(new SupervisorError("C8 REST process-definitions/search failed: 503 Service Unavailable")),
        getProcessDefinitionXml: () => Effect.succeed(""),
      };
      const sup503 = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: reader503,
        scan,
        logger,
      });
      yield* sup503.reconcileOnce;
      assert.equal(warnings.length, 1);
      const w503 = warnings[0] ?? "";
      assert.match(w503, /reconcile skipped — .*503/);
      assert.doesNotMatch(w503, /RECONCILE AUTH FAILED/);
    }),
  );
});

test("reconcile auth failures back off exponentially instead of re-hitting the engine every pass (#466)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: activateAfter({}) });
      const reg = yield* makeRegistry();
      yield* reg.add("auto-w", [], 1);
      let calls = 0;
      let fail = true;
      const reader = {
        searchProcessDefinitionKeys: () => {
          calls += 1;
          return fail
            ? Effect.fail(new SupervisorError("C8 REST process-definitions/search failed: 401 Unauthorized", { status: 401 }))
            : Effect.succeed([] as string[]);
        },
        getProcessDefinitionXml: () => Effect.succeed(""),
      };
      const sup = yield* makeSupervisor({
        engine,
        runner: makeRunner(100),
        registry: reg,
        reconcileReader: reader as never,
        scan,
        logger: noopLogger,
        autoWorkerId: "auto-w",
      });
      // Passes: 1 hit (fail, skip 0), 2 hit (skip 1), 3 skipped, 4 hit (skip 3), 5-7 skipped, 8 hit.
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      assert.equal(calls, 4, "auth failures skip 0,1,3 passes in turn");
      // Recovery resets the backoff: after the next hit succeeds, every pass hits.
      fail = false;
      for (let i = 0; i < 7; i++) yield* sup.reconcileOnce; // 7 skipped (skip 7 after 4th failure)
      assert.equal(calls, 4);
      yield* sup.reconcileOnce;
      assert.equal(calls, 5, "backed-off pass retries");
      yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      assert.equal(calls, 7, "a success resets the backoff");
    }),
  );
});

test("a PARTIAL reconcile with a 401/403 XML fetch still backs off (#466, PR #564 review)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: activateAfter({}) });
      const reg = yield* makeRegistry();
      yield* reg.add("auto-w", [], 1);
      let calls = 0;
      let deny = true;
      const reader = {
        searchProcessDefinitionKeys: () => {
          calls += 1;
          return Effect.succeed(["ok", "denied"]);
        },
        getProcessDefinitionXml: (key: string) =>
          key === "denied" && deny
            ? Effect.fail(new SupervisorError("C8 REST process-definitions/denied/xml failed: 403 Forbidden", { status: 403 }))
            : Effect.succeed(""),
      };
      const sup = yield* makeSupervisor({
        engine,
        runner: makeRunner(100),
        registry: reg,
        reconcileReader: reader as never,
        scan,
        logger: noopLogger,
        autoWorkerId: "auto-w",
      });
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      assert.equal(calls, 4, "partial auth failures skip 0,1,3 passes in turn");
      deny = false;
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      assert.equal(calls, 7, "a fully successful pass resets the backoff");
    }),
  );
});

test("a later 403 after a 404 in a PARTIAL pass still backs off (#466, PR #564 review)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: activateAfter({}) });
      const reg = yield* makeRegistry();
      yield* reg.add("auto-w", [], 1);
      let calls = 0;
      let deny = true;
      const reader = {
        searchProcessDefinitionKeys: () => {
          calls += 1;
          return Effect.succeed(["ok", "gone", "denied"]);
        },
        getProcessDefinitionXml: (key: string) =>
          key === "gone" && deny
            ? Effect.fail(new SupervisorError("C8 REST process-definitions/gone/xml failed: 404 Not Found"))
            : key === "denied" && deny
            ? Effect.fail(new SupervisorError("C8 REST process-definitions/denied/xml failed: 403 Forbidden", { status: 403 }))
            : Effect.succeed(""),
      };
      const sup = yield* makeSupervisor({
        engine,
        runner: makeRunner(100),
        registry: reg,
        reconcileReader: reader as never,
        scan,
        logger: noopLogger,
        autoWorkerId: "auto-w",
      });
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      assert.equal(calls, 4, "partial auth failures skip 0,1,3 passes in turn");
      deny = false;
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      assert.equal(calls, 7, "a fully successful pass resets the backoff");
    }),
  );
});

test("a 403 after a 404 when EVERY XML fetch fails still backs off (#466, PR #564 review)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: activateAfter({}) });
      const reg = yield* makeRegistry();
      yield* reg.add("auto-w", [], 1);
      let calls = 0;
      let deny = true;
      const reader = {
        searchProcessDefinitionKeys: () => {
          calls += 1;
          return Effect.succeed(["gone", "denied"]);
        },
        getProcessDefinitionXml: (key: string) =>
          key === "gone" && deny
            ? Effect.fail(new SupervisorError("C8 REST process-definitions/gone/xml failed: 404 Not Found"))
            : key === "denied" && deny
            ? Effect.fail(new SupervisorError("C8 REST process-definitions/denied/xml failed: 403 Forbidden", { status: 403 }))
            : Effect.succeed(""),
      };
      const sup = yield* makeSupervisor({
        engine,
        runner: makeRunner(100),
        registry: reg,
        reconcileReader: reader as never,
        scan,
        logger: noopLogger,
        autoWorkerId: "auto-w",
      });
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      assert.equal(calls, 4, "auth failures skip 0,1,3 passes in turn");
      deny = false;
      for (let i = 0; i < 8; i++) yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      yield* sup.reconcileOnce;
      assert.equal(calls, 7, "a fully successful pass resets the backoff");
    }),
  );
});

test("a non --auto worker never runs the reconcile loop: zero process-definition search/XML requests (#323)", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: activateAfter({}) });
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["x"], 1);
      const reader = makeReader([["k1"]], { k1: "x" });
      const sup = yield* makeSupervisor({
        engine,
        runner: makeRunner(1_000),
        registry: reg,
        reconcileReader: reader,
        scan,
        logger: noopLogger,
        config: { idleSpacingMs: 1_000, reconcileIntervalMs: 5_000, activation: { ...defaultActivationConfig, requestTimeoutMs: 1_000, initialLockMs: 15_000, emptyPollBackoffMs: 0, maxBatchPerType: 10 } },
      });
      const fiber = yield* Effect.forkChild(sup.run);
      yield* TestClock.adjust(Duration.millis(60_000));
      assert.equal(reader.keyCalls, 0, "no process-definition search");
      assert.deepEqual(reader.xmlFetches, [], "no XML fetches");
      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("reconcile warning carries the error cause code (#323)", async () => {
  const { describeErrorWithCause } = await import("../src/supervisor.ts");
  const err = new SupervisorError("fetch failed", new TypeError("fetch failed", { cause: Object.assign(new Error("socket disconnected"), { code: "ECONNRESET" }) }));
  assert.match(describeErrorWithCause(err), /fetch failed \(ECONNRESET: socket disconnected\)/);
  assert.equal(describeErrorWithCause(new Error("plain")), "plain");
});
