/**
 * Job-type preference when a slot frees up (issue #797).
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { Duration, Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import type { ActivateRequest } from "../src/ports.ts";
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
import { job, makeEngine, makeReader, makeRunner } from "./fakes.ts";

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
      const engine = makeEngine({ activate: alwaysWork({ feature: 1, "pr-review": 10, "fix-ci": 20 }) });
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
