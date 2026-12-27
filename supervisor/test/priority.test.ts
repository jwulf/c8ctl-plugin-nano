/**
 * Job-type preference when a slot frees up (issue #797).
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { Duration, Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import type { ActivateRequest, LateJobsHandler } from "../src/ports.ts";
import { noopLogger } from "../src/ports.ts";
import {
  baseRank,
  defaultPriorityConfig,
  describePriority,
  effectiveRank,
  makePriorityTracker,
  resolvePriorityConfig,
  type PriorityConfig,
} from "../src/priority.ts";
import { makeRegistry } from "../src/registry.ts";
import { makeSupervisor } from "../src/supervisor.ts";
import { failing, job, makeEngine, makeReader, makeRunner } from "./fakes.ts";

const scan = (xml: string) => xml.split(",").filter(Boolean).map((taskType) => ({ taskType, process: "p" }));

/** An engine whose listed types ALWAYS have work: every poll answers after `delayMs` with a fresh job. */
const alwaysWork = (types: Record<string, number>) => {
  let n = 0;
  return (req: ActivateRequest) => {
    const delayMs = types[req.type];
    if (delayMs === undefined) return Effect.never as never;
    return Effect.sleep(Duration.millis(delayMs)).pipe(Effect.map(() => [job(`${req.type}#${++n}`, req.type)]));
  };
};

/** Each listed type has ONE job, handed out `delayMs` after the first poll that waits that long. */
const onceEach = (types: Record<string, number>) => {
  const left = new Map(Object.entries(types));
  return (req: ActivateRequest) => {
    const delayMs = left.get(req.type);
    if (delayMs === undefined) return Effect.never as never;
    return Effect.sleep(Duration.millis(delayMs)).pipe(
      Effect.map(() => (left.delete(req.type) ? [job(`${req.type}#1`, req.type)] : [])),
    );
  };
};

const typeOf = (key: string) => key.slice(0, key.indexOf("#"));

test("ranks: configured tiers, task-segment and prefix matches, `*` places unlisted types", () => {
  const cfg = defaultPriorityConfig;
  assert.equal(baseRank("senior:fix-ci", cfg), 0);
  assert.equal(baseRank("rebase", cfg), 0);
  assert.equal(baseRank("senior:pr-review", cfg), 1);
  assert.equal(baseRank("senior:feature", cfg), 2);
  assert.equal(baseRank("something-else", cfg), 3, "unlisted types sit in the `*` tier");
  assert.equal(baseRank("senior:analysis", cfg), 4);
  const noStar: PriorityConfig = { order: [["a"], ["b*"]], agingMs: 0, gatherWindowMs: 0 };
  assert.equal(baseRank("bee", noStar), 1);
  assert.equal(baseRank("zzz", noStar), 2, "without `*`, unlisted types come last");
  const off = resolvePriorityConfig(false);
  assert.equal(baseRank("fix-ci", off), baseRank("feature", off), "off: every type ties (first come)");
  assert.equal(effectiveRank("senior:analysis", 3 * cfg.agingMs, cfg), 1, "aging moves a waiting type up a tier per agingMs");
  assert.deepEqual(resolvePriorityConfig({ order: ["fix-ci,rebase", ["feature"]], agingMs: 10 }).order, [["fix-ci", "rebase"], ["feature"]]);
  assert.match(describePriority(defaultPriorityConfig), /rebase\|fix-ci > pr-review/);
});

test("tracker explains its choice", () => {
  const t = makePriorityTracker(defaultPriorityConfig);
  assert.match(t.explain("fix-ci", ["fix-ci", "feature"], 0), /chose fix-ci \(tier 0\) over feature \(tier 2\)/);
});

test("one free slot with fix-ci, review and feature work waiting takes them in that order", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      // feature answers FIRST; review and fix-ci a moment later (inside the gather window).
      const engine = makeEngine({ activate: onceEach({ feature: 1, "pr-review": 10, "fix-ci": 20 }) });
      const runner = makeRunner(100);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["feature", "pr-review", "fix-ci"], 1);
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: makeReader([[]], {}),
        scan,
        logger: noopLogger,
        config: { priority: { ...defaultPriorityConfig, agingMs: 0 } },
      });
      const fiber = yield* Effect.forkChild(sup.run);
      for (let i = 0; i < 400; i++) yield* TestClock.adjust(Duration.millis(10));
      yield* Fiber.interrupt(fiber);
      assert.deepEqual(runner.ran.slice(0, 3).map(typeOf), ["fix-ci", "pr-review", "feature"]);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("no idle slot when only a low type has work", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: alwaysWork({ analysis: 5 }) });
      const runner = makeRunner(100);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["fix-ci", "pr-review", "analysis"], 1);
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: makeReader([[]], {}),
        scan,
        logger: noopLogger,
      });
      const fiber = yield* Effect.forkChild(sup.run);
      for (let i = 0; i < 1_000; i++) yield* TestClock.adjust(Duration.millis(10));
      yield* Fiber.interrupt(fiber);
      // ~10s of a 100ms job (1s idle spacing) on one slot: the low type kept the slot busy.
      assert.ok(runner.ran.length >= 8, `slot stayed busy with the only available work (ran ${runner.ran.length})`);
      assert.ok(runner.ran.every((k) => typeOf(k) === "analysis"));
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("the lowest type is eventually served under constant higher load", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const engine = makeEngine({ activate: alwaysWork({ "fix-ci": 1, feature: 1, analysis: 1 }) });
      const runner = makeRunner(100);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", ["fix-ci", "feature", "analysis"], 1);
      const sup = yield* makeSupervisor({
        engine,
        runner,
        registry: reg,
        reconcileReader: makeReader([[]], {}),
        scan,
        logger: noopLogger,
        config: { priority: { ...defaultPriorityConfig, agingMs: 1_000 } },
      });
      const fiber = yield* Effect.forkChild(sup.run);
      for (let i = 0; i < 1_000; i++) yield* TestClock.adjust(Duration.millis(10));
      yield* Fiber.interrupt(fiber);
      const types = runner.ran.map(typeOf);
      assert.equal(types[0], "fix-ci", "the preferred type goes first");
      assert.ok(types.filter((t) => t === "fix-ci").length > types.filter((t) => t === "analysis").length, "fix-ci keeps the larger share");
      assert.ok(types.includes("analysis"), `analysis was served (${types.join(",")})`);
    }).pipe(Effect.provide(TestClock.layer())),
  );
});

test("empty order is first come, first served: aging never reorders arrivals", () => {
  for (const raw of [{ order: [] }, { order: [[" "]] }, false]) {
    const t = makePriorityTracker(resolvePriorityConfig(raw));
    t.waiting("a", 0);
    t.waiting("b", 120_000);
    assert.deepEqual(t.order(["b", "a"], (x) => x, 240_000), ["b", "a"], JSON.stringify(raw));
  }
});

test("only waiting work ages: a quiet hour does not lift a background type over open work", () => {
  const t = makePriorityTracker(defaultPriorityConfig);
  const hour = 3_600_000;
  t.order(["analysis", "fix-ci"], (x) => x, 0);
  t.served("analysis");
  assert.deepEqual(t.order(["analysis", "fix-ci"], (x) => x, hour), ["fix-ci", "analysis"]);
  t.waiting("analysis", hour);
  assert.deepEqual(t.order(["fix-ci", "analysis"], (x) => x, hour + 5 * 120_000), ["analysis", "fix-ci"]);
  t.served("analysis");
  assert.equal(t.rank("analysis", 2 * hour), 4, "served: the wait is over");
});

/** One worker, one slot, driven by `run` in `stepMs` steps; `body` gets a clock helper. */
const withSupervisor = (
  opts: { engine: ReturnType<typeof makeEngine>; runMs: number; types: string[]; config?: Record<string, unknown>; log?: string[] },
  body: (h: {
    advance: (ms: number, stepMs?: number) => Effect.Effect<void>;
    ran: string[];
    reg: Effect.Success<ReturnType<typeof makeRegistry>>;
    stop: Effect.Effect<unknown>;
    parked: Effect.Effect<number>;
  }) => Effect.Effect<void>,
) =>
  Effect.runPromise(
    Effect.gen(function* () {
      const runner = makeRunner(opts.runMs);
      const reg = yield* makeRegistry();
      yield* reg.add("w1", opts.types, 1);
      const sup = yield* makeSupervisor({
        engine: opts.engine,
        runner,
        registry: reg,
        reconcileReader: makeReader([[]], {}),
        scan,
        logger: opts.log ? { info: (m) => opts.log!.push(m), warn: (m) => opts.log!.push(m) } : noopLogger,
        config: opts.config,
      });
      const fiber = yield* Effect.forkChild(sup.run);
      const advance = (ms: number, stepMs = 50) =>
        Effect.gen(function* () {
          for (let t = 0; t < ms; t += stepMs) yield* TestClock.adjust(Duration.millis(stepMs));
        });
      yield* body({ advance, ran: runner.ran, reg, stop: Fiber.interrupt(fiber), parked: sup.parking.size });
      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())) as Effect.Effect<void>,
  );

test("a job parked behind a 60s run keeps its lease and is promoted, not lost", async () => {
  const lock = new Map<string, number>();
  const engine = makeEngine({
    activate: onceEach({ feature: 1, "fix-ci": 1 }),
    extend: (key, ms) => Effect.clockWith((c) => c.currentTimeMillis).pipe(Effect.map((now) => { lock.set(key, now + ms); })),
  });
  await withSupervisor({ engine, runMs: 60_000, types: ["feature", "fix-ci"] }, ({ advance, ran, parked }) =>
    Effect.gen(function* () {
      yield* advance(50_000);
      assert.deepEqual(ran, ["fix-ci#1"]);
      assert.equal(yield* parked, 1, "still parked past the 15s initial lock");
      const now = yield* Effect.clockWith((c) => c.currentTimeMillis);
      assert.ok(lock.get("feature#1")! > now, "the engine still holds the lease for us");
      yield* advance(15_000);
      assert.deepEqual(ran, ["fix-ci#1", "feature#1"]);
      assert.equal(engine.failed.length, 0);
    }));
});

test("a transient renewal failure is retried; a definitive lease loss drops the parked job", async () => {
  for (const [message, expectRan] of [["HTTP 503", true], ["HTTP 409 lease mismatch", false]] as const) {
    let calls = 0;
    const engine = makeEngine({
      activate: onceEach({ feature: 1, "fix-ci": 1 }),
      extend: (key) => (key === "feature#1" && ++calls === 1 ? failing(message) : Effect.void),
    });
    await withSupervisor({ engine, runMs: 60_000, types: ["feature", "fix-ci"] }, ({ advance, ran, parked }) =>
      Effect.gen(function* () {
        yield* advance(30_000);
        assert.equal(yield* parked, expectRan ? 1 : 0, message);
        yield* advance(35_000);
        assert.equal(ran.includes("feature#1"), expectRan, message);
      }));
  }
});

test("a parked job is handed back with its retries after the bounded hold, so another host can take it", async () => {
  const engine = makeEngine({
    activate: (req) =>
      onceEach({ feature: 1, "fix-ci": 1 })(req).pipe(Effect.map((js) => js.map((j) => ({ ...j, retries: 3, leaseToken: "L" })))),
  });
  await withSupervisor({ engine, runMs: 3_600_000, types: ["feature", "fix-ci"] }, ({ advance, parked }) =>
    Effect.gen(function* () {
      yield* advance(110_000);
      assert.equal(engine.failed.length, 0);
      yield* advance(20_000);
      assert.equal(yield* parked, 0);
      assert.equal(engine.failed.length, 1);
      const f = engine.failed[0]!;
      assert.equal(f.jobKey, "feature#1");
      assert.equal(f.opts?.retries, 3);
      assert.equal(f.opts?.leaseToken, "L");
    }));
});

test("drain and stop hand parked jobs back at once", async () => {
  for (const how of ["drain", "stop"] as const) {
    const engine = makeEngine({ activate: onceEach({ feature: 1, "fix-ci": 1 }) });
    await withSupervisor({ engine, runMs: 3_600_000, types: ["feature", "fix-ci"] }, ({ advance, reg, stop, parked }) =>
      Effect.gen(function* () {
        yield* advance(1_000);
        assert.equal(yield* parked, 1);
        if (how === "drain") {
          yield* reg.quiesce();
          yield* advance(6_000);
        } else yield* stop;
        assert.deepEqual(engine.failed.map((f) => f.jobKey), ["feature#1"], how);
      }));
  }
});

test("a better type arriving during the run takes the freed slot before parked work", async () => {
  const work: Record<string, string[]> = { feature: ["feature#1"], analysis: ["analysis#1"], "fix-ci": [] };
  const engine = makeEngine({
    activate: (req) =>
      Effect.sleep(Duration.millis(20)).pipe(
        Effect.andThen(Effect.suspend(() => {
          const key = work[req.type]!.shift();
          return key ? Effect.succeed([job(key, req.type)]) : (Effect.never as never);
        })),
      ),
  });
  const log: string[] = [];
  await withSupervisor({ engine, runMs: 5_000, types: ["feature", "analysis", "fix-ci"], log }, ({ advance, ran }) =>
    Effect.gen(function* () {
      yield* advance(2_000);
      assert.deepEqual(ran, ["feature#1"]);
      work["fix-ci"]!.push("fix-ci#1");
      yield* advance(5_000);
      assert.deepEqual(ran, ["feature#1", "fix-ci#1"]);
      assert.ok(log.some((m) => /chose fix-ci .* over analysis/.test(m)), log.join("\n"));
      // Nothing better waits now: the parked job takes the slot after the short probe.
      yield* advance(7_000);
      assert.deepEqual(ran, ["feature#1", "fix-ci#1", "analysis#1"]);
    }));
});

test("an oversized gather window cannot outlast the leases it collected", async () => {
  const engine = makeEngine({ activate: onceEach({ feature: 1 }) });
  await withSupervisor(
    { engine, runMs: 1_000, types: ["feature", "fix-ci"], config: { priority: resolvePriorityConfig({ gatherWindowMs: 30_000 }) } },
    ({ advance, ran }) =>
      Effect.gen(function* () {
        yield* advance(5_200);
        assert.deepEqual(ran, ["feature#1"], "dispatched within a third of the 15s lock");
      }),
  );
});

test("a transiently failed hand-back is retried with its lease and the job is never promoted meanwhile", async () => {
  const base = makeEngine({ activate: () => Effect.never as never });
  for (const [message, attempts] of [["HTTP 503", 3], ["HTTP 409 lease mismatch", 1]] as const) {
    const tokens: Array<string | undefined> = [];
    const engine = {
      ...base,
      activate: makeEngine({
        activate: (() => {
          const once = onceEach({ feature: 1, "fix-ci": 1 });
          return (req: ActivateRequest) => once(req).pipe(Effect.map((js) => js.map((j) => ({ ...j, retries: 3, leaseToken: "L" }))));
        })(),
      }).activate,
      fail: (_key: string, o?: { readonly leaseToken?: string }) =>
        Effect.suspend(() => {
          tokens.push(o?.leaseToken);
          return tokens.length < 3 ? failing(message) : Effect.void;
        }),
    };
    // The slot frees up between the first two hand-back attempts.
    await withSupervisor({ engine, runMs: 121_500, types: ["feature", "fix-ci"] }, ({ advance, ran, parked }) =>
      Effect.gen(function* () {
        yield* advance(150_000);
        assert.deepEqual(tokens, Array.from({ length: attempts }, () => "L"), message);
        assert.equal(yield* parked, 0);
        assert.deepEqual(ran, ["fix-ci#1"], "a job being handed back is not run");
      }));
  }
});

test("a late arrival with half its lock left survives a hung renewal, whatever the other entries do", async () => {
  // Arrival times cover every phase of the maintenance interval.
  for (const arriveMs of [2_501, 3_000, 3_499, 4_999, 7_501]) {
    let lateHandler: LateJobsHandler | null = null;
    const deadline = new Map<string, number>();
    const calls = new Map<string, number>();
    const engine = {
      ...makeEngine({ activate: onceEach({ "fix-ci": 1 }) }),
      onLateJobs: (h: LateJobsHandler | null) => { lateHandler = h; },
      extendLock: (key: string, ms: number) =>
        Effect.gen(function* () {
          const n = (calls.get(key) ?? 0) + 1;
          calls.set(key, n);
          // "stuck" never answers; the late job's first renewal hangs too.
          if (key === "stuck" || (key === "late" && n === 1)) return yield* Effect.never;
          const now = yield* Effect.clockWith((c) => c.currentTimeMillis);
          if (key === "late" && now >= deadline.get(key)!) return yield* failing("HTTP 404 lease lapsed");
          deadline.set(key, now + ms);
        }),
    };
    await withSupervisor({ engine, runMs: 60_000, types: ["feature", "fix-ci"] }, ({ advance, ran, parked }) =>
      Effect.gen(function* () {
        yield* advance(arriveMs - 1_000, 1);
        lateHandler!([job("stuck", "feature")], 7_499);
        yield* advance(1_000, 1);
        deadline.set("late", arriveMs + 7_499);
        lateHandler!([job("late", "feature")], 7_499);
        yield* advance(20_000);
        assert.equal(yield* parked, 1, `arrived at ${arriveMs}: renewed on the retry, not pruned`);
        yield* advance(40_000);
        assert.ok(ran.includes("late"), `arrived at ${arriveMs}`);
      }));
  }
});

test("a slot freed after the parked job was handed back is used although another worker's poll stays empty", async () => {
  let feature = 1;
  let ci = true;
  const engine = makeEngine({
    activate: (req) =>
      Effect.sleep(Duration.millis(1)).pipe(
        Effect.andThen(Effect.suspend(() => {
          if (req.type === "fix-ci" && ci) { ci = false; return Effect.succeed([job("fix-ci#1", "fix-ci")]); }
          if (req.type === "feature" && feature > 0) return Effect.succeed([job(`feature#${feature--}`, "feature")]);
          return Effect.never as never;
        })),
      ),
  });
  await withSupervisor({ engine, runMs: 180_000, types: ["feature", "fix-ci"] }, ({ advance, ran, reg }) =>
    Effect.gen(function* () {
      yield* reg.add("w2", ["analysis"], 1);
      yield* advance(150_000);
      assert.deepEqual(engine.failed.map((f) => f.jobKey), ["feature#1"], "handed back after the bounded hold");
      feature = 1; // the engine offers it again
      yield* advance(45_000);
      assert.deepEqual(ran, ["fix-ci#1", "feature#1"]);
    }));
});

test("overdue: only a type aged past every preferred one, never while the configured order decides", () => {
  const t = makePriorityTracker({ ...defaultPriorityConfig, agingMs: 1_000 });
  t.waiting("analysis", 0);
  assert.deepEqual(t.overdue(["fix-ci", "analysis"], 1_000), []);
  assert.deepEqual(t.overdue(["fix-ci", "analysis"], 60_000), ["analysis"]);
  t.served("analysis");
  assert.deepEqual(t.overdue(["fix-ci", "analysis"], 60_000), []);
});
