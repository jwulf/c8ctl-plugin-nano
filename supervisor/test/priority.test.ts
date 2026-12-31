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
import { defaultActivationConfig } from "../src/activation.ts";
import { makeRegistry } from "../src/registry.ts";
import { makeSupervisor } from "../src/supervisor.ts";
import { failing, job, makeEngine, makeReader, makeRunner } from "./fakes.ts";

const scan = (xml: string) => xml.split(",").filter(Boolean).map((taskType) => ({ taskType, process: "p" }));

/** An engine whose listed types ALWAYS have work: every poll answers after `delayMs` with a fresh job. */
const alwaysWork = (types: Record<string, number>) => {
  let n = 0;
  return (req: ActivateRequest) => {
    const delayMs = types[req.type];
    // As the engine: a long-poll without work ends empty after its request timeout.
    if (delayMs === undefined) return Effect.sleep(Duration.millis(req.requestTimeoutMs)).pipe(Effect.as([]));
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
  opts: { engine: ReturnType<typeof makeEngine>; runMs: number; types: string[]; admitPoll?: Effect.Effect<boolean>; config?: Record<string, unknown>; log?: string[] },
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
        ...(opts.admitPoll ? { admitPoll: opts.admitPoll } : {}),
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
  // analysis needs 80ms, longer than the 50ms window; an interrupted poll delivers NOTHING (a revoked credit).
  const engine = makeEngine({ activate: alwaysWork({ "fix-ci": 1, analysis: 80 }) });
  await withSupervisor(
    { engine, runMs: 1_000, types: ["fix-ci", "analysis"], config: { idleSpacingMs: 10, priority: { ...defaultPriorityConfig, agingMs: 2_000 } } },
    ({ advance, ran }) =>
      Effect.gen(function* () {
        yield* advance(120_000, 10);
        const analysis = ran.filter((k) => typeOf(k) === "analysis").length;
        assert.ok(analysis >= 2, `analysis was served (${analysis} of ${ran.length})`);
        assert.ok(ran.length >= 100, `slot kept busy (ran ${ran.length})`);
        // Aging lifts it to the top every 4 steps (8 jobs): the share of a type that answers at once.
        assert.ok(analysis < ran.length / 8, "fix-ci keeps the larger share");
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
 * One slot, jobs of `runMs` (40s), aging step `agingMs` (30s). During each run, jobs of `waiting` types arrive late and
 * are handed back, then taken by another host. `delays` = how long a type takes to answer (absent = never).
 * `waitingRounds` limits the late jobs to the first rounds; `lateDuring` delivers one 750ms after that round's first poll.
 * `laterDelays` replaces `delays` after the first round; `order` replaces the single shared tier.
 * `onPoll` runs at every poll of a later round, before it is answered. `initialLockMs` shortens the lease.
 * `admitMs` = how long the admission check takes in later rounds. `admit` = its answer.
 * `extra` adds a second worker of a type without work;
 * `extraAt` adds it only that long after the first poll of round 0.
 * Resolves with, per later round, the types polled in order and the time from its first poll to the dispatch.
 */
const laterRounds = async (o: {
  types: string[]; waiting: string[]; delays: Record<string, number>; rounds: number; agingMs?: number; runMs?: number;
  waitingRounds?: number; lateDuring?: number; laterDelays?: Record<string, number>; order?: string[][];
  initialLockMs?: number; admitMs?: number; admit?: (round: number) => boolean; extra?: string; extraAt?: number;
  onPoll?: (p: { round: number; polls: string[]; delays: Record<string, number>; deliverLate: () => void }) => void;
}) => {
  const runMs = o.runMs ?? 40_000;
  let late: LateJobsHandler | undefined;
  let polls: { type: string; at: number }[] = [];
  const waits: number[] = [];
  const polled: string[][] = [];
  const delays = { ...o.delays };
  let current = -1;
  const deliverLate = () => late!(o.waiting.map((t) => job(`${t}#late`, t, "L")), 5_000);
  const answer = alwaysWork(delays);
  const engine = {
    ...makeEngine({
      activate: (req) =>
        Effect.clockWith((c) => c.currentTimeMillis).pipe(
          Effect.andThen((at) => { 
            polls.push({ type: req.type, at });
            if (current >= 0) o.onPoll?.({ round: current, polls: polls.map((p) => p.type), delays, deliverLate });
            // With `extraAt`, the answer comes a few scheduler turns after the new worker was noticed.
            const turns = o.extraAt === undefined ? 0 : 2;
            return answer(req).pipe(Effect.tap(() => Effect.repeat(Effect.yieldNow, { times: turns })));
          }),
        ),
    }),
    onLateJobs: (h: LateJobsHandler) => { late = h; },
  };
  const priority = { ...defaultPriorityConfig, order: o.order ?? [o.types], agingMs: o.agingMs ?? 30_000 };
  const activation = { ...defaultActivationConfig, initialLockMs: o.initialLockMs ?? defaultActivationConfig.initialLockMs };
  let picked: string[] = [];
  const admitPoll = Effect.suspend(() => (current >= 0 && o.admitMs ? Effect.sleep(Duration.millis(o.admitMs)) : Effect.void)).pipe(
    Effect.map(() => o.admit?.(current) ?? true));
  await withSupervisor({ engine, runMs, types: o.types, admitPoll, config: { idleSpacingMs: 10, priority, activation } }, ({ advance, ran, reg }) =>
    Effect.gen(function* () {
      const addExtra = reg.add("w2", [o.extra ?? "extra"], 1);
      let added = false;
      if (o.extra && o.extraAt === undefined) yield* addExtra;
      yield* advance(200, 10);
      assert.equal(ran.length, 1);
      Object.assign(delays, o.laterDelays);
      for (let round = 0; round < o.rounds; round++) {
        if (round < (o.waitingRounds ?? o.rounds)) deliverLate();
        yield* advance(runMs - 1_000, 100);
        polls = [];
        current = round;
        const before: number = ran.length;
        let now = 0;
        let sent = false;
        for (let i = 0; i < 500 && ran.length === before; i++) {
          yield* advance(10, 10);
          now = yield* Effect.clockWith((c) => c.currentTimeMillis);
          if (o.extraAt !== undefined && !added && polls.length > 0 && now - polls[0]!.at >= o.extraAt) {
            added = true;
            yield* addExtra;
          }
          if (round === o.lateDuring && !sent && polls.length > 0 && now - polls[0]!.at >= 750) {
            sent = true;
            deliverLate();
          }
        }
        assert.equal(ran.length, before + 1, "the freed slot was used");
        waits.push(now - polls[0]!.at);
        polled.push(polls.map((p) => p.type));
        yield* advance(200, 10);
      }
      picked = ran.map(typeOf);
    }));
  return { waits, picked, polled };
};

// 1ms fake answers and 10ms clock steps; well below one more 50ms gather window.
const SLACK_MS = 30;
const assertWait = (waited: number, expected: number, what: string) =>
  assert.ok(waited >= expected && waited <= expected + SLACK_MS, `${what}: waited ${waited}ms, expected ${expected}ms`);

test("a due longer gather replaces the overdue probe: one 1s budget per tick (issue #800)", async () => {
  const { waits, picked, polled } = await laterRounds({
    types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1 }, rounds: 2 });
  assert.deepEqual(picked, ["fix-ci", "fix-ci", "fix-ci"]);
  for (const i of [0, 1]) {
    assert.deepEqual(polled[i], ["fix-ci", "analysis"], "every type is asked once, no probe first");
    assertWait(waits[i]!, 1_000, `round ${i}`);
  }
});

test("a longer gather that becomes due during an empty probe waits for the next tick (issue #800)", async () => {
  // The slot frees after ~29.5s: rebase is overdue (10s) but not yet unheard (30s) until the probe has ended.
  const { waits, polled } = await laterRounds({
    types: ["fix-ci", "rebase"], waiting: ["rebase"], delays: { "fix-ci": 1 }, rounds: 2, agingMs: 10_000, runMs: 29_500 });
  assert.deepEqual(polled[0], ["rebase", "fix-ci"], "the probe, then every type; the open rebase poll is taken over");
  assertWait(waits[0]!, 1_050, "probe plus the normal window");
  assert.deepEqual(polled[1], ["fix-ci", "rebase"], "the next tick gathers instead of probing");
  assertWait(waits[1]!, 1_000, "the longer gather");
});

test("repeated overdue work taken by another host cannot starve an unheard type (issue #800)", async () => {
  // analysis answers after 80ms, longer than the normal 50ms window: only a longer gather can hear it.
  const { picked } = await laterRounds({
    types: ["fix-ci", "rebase", "analysis"], waiting: ["rebase"], delays: { "fix-ci": 1, analysis: 80 }, rounds: 5 });
  assert.ok(picked.includes("analysis"), `analysis was served (${picked.join(",")})`);
});

test("an overdue type that answers late still wins the slot when a longer gather is due", async () => {
  const { waits, picked } = await laterRounds({
    types: ["fix-ci", "rebase", "analysis"], waiting: ["rebase", "analysis"], delays: { "fix-ci": 1, analysis: 900 }, rounds: 1 });
  assert.deepEqual(picked, ["fix-ci", "analysis"]);
  assertWait(waits[0]!, 1_000, "one longer gather");
});

test("a longer gather gives a rank tie to the overdue type, as its probe would have", async () => {
  // pr-review has aged one step, into the tier of fix-ci, which answers first.
  const { waits, picked } = await laterRounds({
    types: ["fix-ci", "pr-review"], order: [["fix-ci"], ["pr-review"]],
    waiting: ["pr-review"], delays: { "fix-ci": 1, "pr-review": 900 }, rounds: 1 });
  assert.deepEqual(picked, ["fix-ci", "pr-review"]);
  assertWait(waits[0]!, 1_000, "one longer gather");
});

test("the longer gather counts from the first poll, not from a late first batch", async () => {
  for (const [delay, expected] of [[900, 1_000], [990, 1_040], [1_500, 1_550]] as const) {
    const { waits, picked } = await laterRounds({
      types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1 }, laterDelays: { "fix-ci": delay }, rounds: 1 });
    assert.deepEqual(picked, ["fix-ci", "fix-ci"]);
    assertWait(waits[0]!, expected, `first batch after ${delay}ms`);
  }
});

test("a late delivery while an overdue type is asked keeps its wait", async () => {
  const types = ["fix-ci", "rebase"];
  const base = { types, waiting: ["rebase"], delays: { "fix-ci": 1 }, agingMs: 10_000 };
  // During the probe of round 0: round 1 probes again.
  const probe = { ...base, runMs: 12_000, rounds: 2, waitingRounds: 1 };
  assert.deepEqual((await laterRounds(probe)).polled[1], types, "no answer and no late job: the wait ended");
  assert.deepEqual((await laterRounds({ ...probe, lateDuring: 0 })).polled[1], ["rebase", "fix-ci"]);
  // During the longer gather of round 1: round 2 probes.
  const gather = { ...base, runMs: 29_500, rounds: 3, waitingRounds: 2 };
  const without = await laterRounds(gather);
  assert.deepEqual(without.polled.slice(1), [types, types], "round 1 gathers, then the wait ended");
  assert.deepEqual((await laterRounds({ ...gather, lateDuring: 1 })).polled.slice(1), [types, ["rebase", "fix-ci"]]);
});

test("a late delivery in the same millisecond as the tick start keeps the type's wait", async () => {
  const types = ["fix-ci", "rebase"];
  const { polled } = await laterRounds({
    types, waiting: ["rebase"], delays: { "fix-ci": 1 }, agingMs: 10_000, runMs: 12_000, rounds: 2, waitingRounds: 1,
    onPoll: ({ round, polls, deliverLate }) => { if (round === 0 && polls.length === 1) deliverLate(); } });
  assert.deepEqual(polled[1], ["rebase", "fix-ci"], "still overdue: probed again");
});

test("after an empty probe the type no longer wins a rank tie", async () => {
  // The poll of the empty probe stays open and answers 20ms later, after fix-ci.
  const { picked, polled } = await laterRounds({
    types: ["fix-ci", "rebase"], waiting: ["rebase"], delays: { "fix-ci": 1 }, agingMs: 10_000, runMs: 12_000, rounds: 1,
    onPoll: ({ delays }) => { delays.rebase = 1_020; } });
  assert.deepEqual(polled[0], ["rebase", "fix-ci"]);
  assert.deepEqual(picked, ["fix-ci", "fix-ci"]);
});

test("a longer gather cut short by a small lease does not end an overdue type's wait", async () => {
  // A 600ms lease caps the gather at 200ms; analysis needs 500ms, which its 1s probe allows.
  const { waits, picked, polled } = await laterRounds({
    types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1, analysis: 500 }, rounds: 2, waitingRounds: 1, initialLockMs: 600 });
  assertWait(waits[0]!, 200, "the capped gather");
  assert.deepEqual(polled[1], ["analysis"], "the probe follows");
  assert.deepEqual(picked, ["fix-ci", "fix-ci", "analysis"]);
});

test("a slow admission check does not shorten the time an overdue type has to answer", async () => {
  const base = { types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1, analysis: 900 }, rounds: 1, admitMs: 200 };
  const gather = await laterRounds(base);
  assert.deepEqual(gather.polled[0], ["fix-ci", "analysis"], "the longer gather");
  assert.deepEqual(gather.picked, ["fix-ci", "analysis"]);
  const probe = await laterRounds({ ...base, agingMs: 10_000, runMs: 12_000 });
  assert.deepEqual(probe.polled[0], ["analysis"], "the probe");
  assert.deepEqual(probe.picked, ["fix-ci", "analysis"]);
});

test("a type stays owed its probe while ticks poll only other types", async () => {
  // As above with a 600ms lease, but a second worker keeps the scheduler polling while the first one is busy.
  const { picked, polled } = await laterRounds({
    types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1, analysis: 500 }, rounds: 2, waitingRounds: 1,
    initialLockMs: 600, extra: "unrelated" });
  assert.equal(polled[1]!.find((t) => t !== "unrelated"), "analysis", "the probe follows");
  assert.deepEqual(picked, ["fix-ci", "fix-ci", "analysis"]);
});

test("a longer gather cut short by a freed slot does not end a silent overdue type's wait", async () => {
  // The new worker is noticed in the instant fix-ci answers, 100ms into the round; analysis needs 500ms.
  const { waits, picked, polled } = await laterRounds({
    types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1, analysis: 500 }, laterDelays: { "fix-ci": 100 },
    rounds: 2, waitingRounds: 1, extra: "unrelated", extraAt: 90 });
  assertWait(waits[0]!, 100, "cut short, no gather");
  assert.deepEqual(polled[1]!.slice(0, 1), ["analysis"], "the probe follows");
  assert.deepEqual(picked, ["fix-ci", "fix-ci", "analysis"]);
});

test("an overdue probe refused by the admission gate does not end the type's wait", async () => {
  let refuse = 0;
  const { polled, picked } = await laterRounds({
    types: ["fix-ci", "analysis"], waiting: ["analysis"], delays: { "fix-ci": 1, analysis: 500 }, rounds: 2, waitingRounds: 1,
    agingMs: 10_000, runMs: 12_000, admit: (round) => round !== 0 || ++refuse > 1 });
  assert.deepEqual(polled[0], ["fix-ci", "analysis"], "the refused probe asked nobody");
  assert.deepEqual(polled[1], ["analysis"], "still overdue: probed");
  assert.deepEqual(picked, ["fix-ci", "fix-ci", "analysis"]);
});
