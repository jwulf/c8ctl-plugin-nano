/**
 * Job-type preference when a slot frees up (issue #797).
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { Duration, Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import type { ActivateRequest, ActivatedJob, LateJobsHandler } from "../src/ports.ts";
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
      const delays: Record<string, number> = { feature: 1, "pr-review": 10, "fix-ci": 20 };
      const left = new Set(Object.keys(delays));
      const engine = {
        ...makeEngine({
          activate: (req) =>
            Effect.gen(function* () {
              yield* Effect.sleep(Duration.millis(delays[req.type]!));
              return left.delete(req.type) ? [job(`${req.type}#1`, req.type)] : yield* Effect.never;
            }),
        }),
        // A handed-back job is offered again.
        fail: (key: string) => Effect.sync(() => { left.add(typeOf(key)); }),
      };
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
      yield* body({ advance, ran: runner.ran, reg, stop: Fiber.interrupt(fiber) });
      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())) as Effect.Effect<void>,
  );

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

test("overdue: only a type aged past every preferred one, never while the configured order decides", () => {
  const t = makePriorityTracker({ ...defaultPriorityConfig, agingMs: 1_000 });
  t.waiting("analysis", 0);
  assert.deepEqual(t.overdue(["fix-ci", "analysis"], 1_000), []);
  assert.deepEqual(t.overdue(["fix-ci", "analysis"], 60_000), ["analysis"]);
  t.served("analysis");
  assert.deepEqual(t.overdue(["fix-ci", "analysis"], 60_000), []);
});

test("overdue: a waiting type that shares the best tier with a busy one is still asked alone", () => {
  const t = makePriorityTracker({ ...defaultPriorityConfig, order: [["rebase", "fix-ci"]], agingMs: 1_000 });
  t.waiting("rebase", 0);
  assert.deepEqual(t.overdue(["fix-ci", "rebase"], 500), []);
  assert.deepEqual(t.overdue(["fix-ci", "rebase"], 1_000), ["rebase"]);
});

/** An engine that owns its jobs: a handed-back job is offered again. `offer` adds work; polls answer after 1ms. */
const queueEngine = () => {
  const queue: ActivatedJob[] = [];
  const engine = makeEngine({
    activate: (req) =>
      Effect.gen(function* () {
        while (true) {
          yield* Effect.sleep(Duration.millis(1));
          const i = queue.findIndex((j) => j.type === req.type);
          if (i >= 0) return queue.splice(i, 1);
          yield* Effect.sleep(Duration.millis(20));
        }
      }),
  });
  const offer = (key: string) => queue.push({ jobKey: key, type: typeOf(key), retries: 3, leaseToken: "L" });
  return {
    queue,
    offer,
    engine: {
      ...engine,
      fail: (key: string, opts?: Record<string, unknown>) =>
        engine.fail(key, opts).pipe(Effect.andThen(Effect.sync(() => { offer(key); }))),
    },
  };
};

test("a losing job goes back to the engine at once, never renewed, and runs when the slot frees", async () => {
  const { engine, offer, queue } = queueEngine();
  offer("feature#1");
  offer("fix-ci#1");
  await withSupervisor({ engine, runMs: 60_000, types: ["feature", "fix-ci"] }, ({ advance, ran }) =>
    Effect.gen(function* () {
      yield* advance(200);
      assert.deepEqual(ran, ["fix-ci#1"]);
      assert.deepEqual(engine.failed.map((f) => [f.jobKey, f.opts?.retries, f.opts?.leaseToken]), [["feature#1", 3, "L"]]);
      assert.deepEqual(queue.map((j) => j.jobKey), ["feature#1"], "any other host can take it during the run");
      yield* advance(50_000);
      assert.deepEqual(engine.extended.filter((e) => e.jobKey === "feature#1"), [], "not held under a renewed lease");
      yield* advance(15_000);
      assert.deepEqual(ran, ["fix-ci#1", "feature#1"]);
      assert.equal(engine.failed.length, 1);
    }));
});

test("a better type arriving during the run takes the freed slot before the job handed back earlier", async () => {
  const { engine, offer } = queueEngine();
  offer("feature#1");
  offer("analysis#1");
  await withSupervisor({ engine, runMs: 5_000, types: ["feature", "analysis", "fix-ci"] }, ({ advance, ran }) =>
    Effect.gen(function* () {
      yield* advance(2_000);
      offer("fix-ci#1");
      yield* advance(18_000);
      assert.deepEqual(ran, ["feature#1", "fix-ci#1", "analysis#1"]);
    }));
});

test("a failed hand-back is retried only within the lease that is left, and only while the lease is ours", async () => {
  for (const [message, token, lockMs, min, max] of [
    ["HTTP 503", "L", 10_000, 3, 8],
    ["HTTP 503", "L", 400, 1, 2],
    ["HTTP 409 lease mismatch", "L", 10_000, 1, 1],
    ["HTTP 503", undefined, 10_000, 1, 1],
  ] as const) {
    let late: LateJobsHandler | undefined;
    const at: number[] = [];
    const engine = {
      ...makeEngine({ activate: () => Effect.never as never }),
      onLateJobs: (h: LateJobsHandler) => { late = h; },
      fail: () => Effect.clockWith((c) => c.currentTimeMillis).pipe(Effect.andThen((now) => { at.push(now); return failing(message); })),
    };
    await withSupervisor({ engine, runMs: 1, types: ["feature"] }, ({ advance }) =>
      Effect.gen(function* () {
        yield* advance(1_000);
        late!([job("late#1", "feature", token)], lockMs);
        yield* advance(60_000);
        assert.ok(at.length >= min && at.length <= max, `${message} ${lockMs}: ${at.length} attempts`);
        assert.ok(at.every((t) => t < 1_000 + lockMs), `${message}: no attempt after the lease`);
      }));
  }
});

test("a hung hand-back call is cut off in time for another attempt", async () => {
  let late: LateJobsHandler | undefined;
  let calls = 0;
  const engine = {
    ...makeEngine({ activate: () => Effect.never as never }),
    onLateJobs: (h: LateJobsHandler) => { late = h; },
    fail: () => Effect.suspend(() => (++calls === 1 ? (Effect.never as never) : Effect.void)),
  };
  await withSupervisor({ engine, runMs: 1, types: ["feature"] }, ({ advance }) =>
    Effect.gen(function* () {
      yield* advance(100);
      late!([job("late#1", "feature", "L")], 3_000);
      yield* advance(2_900);
      assert.equal(calls, 2);
    }));
});

test("jobs collected when the worker stops during the gather window are handed back", async () => {
  const engine = makeEngine({ activate: onceEach({ feature: 1 }) });
  await withSupervisor(
    { engine, runMs: 1_000, types: ["feature", "fix-ci"], config: { priority: resolvePriorityConfig({ gatherWindowMs: 1_000 }) } },
    ({ advance, ran, stop }) =>
      Effect.gen(function* () {
        yield* advance(500);
        yield* stop;
        assert.deepEqual(ran, []);
        assert.deepEqual(engine.failed.map((f) => f.jobKey), ["feature#1"]);
      }),
  );
});

test("a slot freed while another worker's poll stays empty is used", async () => {
  const { engine, offer } = queueEngine();
  offer("feature#1");
  offer("fix-ci#1");
  await withSupervisor({ engine, runMs: 30_000, types: ["feature", "fix-ci"] }, ({ advance, ran, reg }) =>
    Effect.gen(function* () {
      yield* reg.add("w2", ["analysis"], 1);
      yield* advance(33_000);
      assert.deepEqual(ran, ["fix-ci#1", "feature#1"]);
    }));
});

test("an overdue type whose work is gone costs one probe, not one per round", async () => {
  const { engine, offer } = queueEngine();
  let late: LateJobsHandler | undefined;
  const withLate = { ...engine, onLateJobs: (h: LateJobsHandler) => { late = h; }, fail: () => Effect.void };
  await withSupervisor(
    { engine: withLate, runMs: 100, types: ["fix-ci", "analysis"], config: { idleSpacingMs: 10, priority: { ...defaultPriorityConfig, agingMs: 100 } } },
    ({ advance, ran }) =>
      Effect.gen(function* () {
        yield* advance(50);
        late!([job("analysis#1", "analysis", "L")], 5_000); // handed back, then taken by another host
        yield* advance(1_000);
        for (let i = 0; i < 40; i++) offer(`fix-ci#${i}`);
        yield* advance(5_000);
        assert.ok(ran.length >= 15, `slot kept busy (ran ${ran.length})`);
      }),
  );
});

test("a type whose slower delivery is cancelled by every gather window is still found and served", async () => {
  // analysis needs 80ms; the 50ms window interrupts its poll, which then delivers NOTHING (a revoked credit).
  const engine = makeEngine({ activate: alwaysWork({ "fix-ci": 1, analysis: 80 }) });
  await withSupervisor(
    { engine, runMs: 1_000, types: ["fix-ci", "analysis"], config: { idleSpacingMs: 10, priority: { ...defaultPriorityConfig, agingMs: 2_000 } } },
    ({ advance, ran }) =>
      Effect.gen(function* () {
        yield* advance(120_000, 10);
        const analysis = ran.filter((k) => typeOf(k) === "analysis").length;
        assert.ok(analysis >= 2, `analysis was served (${analysis} of ${ran.length})`);
        assert.ok(ran.length >= 100, `slot kept busy (ran ${ran.length})`);
        assert.ok(analysis < ran.length / 10, "fix-ci keeps the larger share");
      }),
  );
});

test("listening longer only finds waiting work: the configured order still decides that round", async () => {
  const { engine, offer } = queueEngine();
  offer("fix-ci#1");
  await withSupervisor({ engine, runMs: 600_000, types: ["fix-ci", "analysis"] }, ({ advance, ran }) =>
    Effect.gen(function* () {
      yield* advance(500_000, 1_000);
      offer("analysis#1"); // arrives after a quiet stretch, together with open work
      offer("fix-ci#2");
      yield* advance(110_000, 1_000);
      assert.deepEqual(ran, ["fix-ci#1", "fix-ci#2"]);
    }));
});

test("unheard: a type polled for a whole aging step without a fair chance to answer", () => {
  const t = makePriorityTracker({ ...defaultPriorityConfig, agingMs: 60_000 });
  assert.equal(t.unheard(["fix-ci", "analysis"], 0), false);
  t.heard(["fix-ci"], 50_000);
  assert.equal(t.unheard(["fix-ci"], 60_000), false);
  assert.equal(t.unheard(["fix-ci", "analysis"], 60_000), true);
  t.heard(["analysis"], 60_000);
  assert.equal(t.unheard(["fix-ci", "analysis"], 61_000), false);
  const tiny = makePriorityTracker({ ...defaultPriorityConfig, agingMs: 1 });
  tiny.unheard(["analysis"], 0);
  assert.equal(tiny.unheard(["analysis"], 29_999), false, "a tiny agingMs does not make every round listen long");
  const off = makePriorityTracker(resolvePriorityConfig(false));
  off.unheard(["analysis"], 0);
  assert.equal(off.unheard(["analysis"], 1e9), false);
});

/**
 * One slot that frees after a 40s job, with an aging step of 30s: by then the types handed back at
 * the start are overdue AND unheard. `delays` = how long a type takes to answer (absent = never).
 * Resolves with how long each later round took from its first poll to the dispatch.
 */
const waitsAfterFirstRun = async (types: string[], waiting: string[], delays: Record<string, number>, rounds: number) => {
  let late: LateJobsHandler | undefined;
  const polledAt: number[] = [];
  const waits: number[] = [];
  const answer = alwaysWork(delays);
  const engine = {
    ...makeEngine({
      activate: (req) =>
        Effect.clockWith((c) => c.currentTimeMillis).pipe(
          Effect.andThen((now) => { polledAt.push(now); return answer(req); }),
        ),
    }),
    onLateJobs: (h: LateJobsHandler) => { late = h; },
  };
  const priority = { ...defaultPriorityConfig, order: [types], agingMs: 30_000 };
  let picked: string[] = [];
  await withSupervisor({ engine, runMs: 40_000, types, config: { idleSpacingMs: 10, priority } }, ({ advance, ran }) =>
    Effect.gen(function* () {
      yield* advance(200, 10);
      assert.equal(ran.length, 1);
      // Handed back at once, then taken by another host: the types start to wait.
      late!(waiting.map((t) => job(`${t}#late`, t, "L")), 5_000);
      for (let round = 0; round < rounds; round++) {
        yield* advance(39_000, 100);
        polledAt.length = 0;
        const before: number = ran.length;
        let now = 0;
        for (let i = 0; i < 500 && ran.length === before; i++) {
          yield* advance(10, 10);
          now = yield* Effect.clockWith((c) => c.currentTimeMillis);
        }
        assert.equal(ran.length, before + 1, "the freed slot was used");
        waits.push(now - polledAt[0]!);
      }
      picked = ran.map(typeOf);
    }));
  return { waits, picked };
};

test("an empty overdue probe is not followed by a longer gather: one 1s budget per tick (issue #800)", async () => {
  const { waits, picked } = await waitsAfterFirstRun(["fix-ci", "analysis"], ["analysis"], { "fix-ci": 1 }, 2);
  assert.deepEqual(picked, ["fix-ci", "fix-ci", "fix-ci"]);
  assert.ok(waits[0]! >= 1_000 && waits[0]! <= 1_100, `probe plus the normal window only (waited ${waits[0]}ms)`);
  // The longer gather is postponed, not dropped: the next tick, without a probe, does it.
  assert.ok(waits[1]! >= 1_000 && waits[1]! <= 1_100, `the next round listens longer (waited ${waits[1]}ms)`);
});

test("a probe answered late gathers only for the normal window (issue #800)", async () => {
  const { waits, picked } = await waitsAfterFirstRun(
    ["fix-ci", "rebase", "analysis"], ["rebase", "analysis"], { "fix-ci": 1, analysis: 900 }, 1);
  assert.deepEqual(picked, ["fix-ci", "analysis"]);
  assert.ok(waits[0]! >= 900 && waits[0]! <= 1_000, `the answer plus the normal window (waited ${waits[0]}ms)`);
});
