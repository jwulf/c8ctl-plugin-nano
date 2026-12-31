/**
 * Polls that outlive their round, so a type slower than a tick may wait is served (issue #822).
 * Everything runs on the simulated clock with default settings unless a test says otherwise.
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { Duration, Effect, Fiber } from "effect";
import { TestClock } from "effect/testing";
import { SupervisorError, noopLogger, type ActivatedJob, type EngineClient } from "../src/ports.ts";
import { makeRegistry } from "../src/registry.ts";
import { makeSupervisor, OVERDUE_PROBE_MS } from "../src/supervisor.ts";
import { defaultPriorityConfig } from "../src/priority.ts";
import { makeReader } from "./fakes.ts";

const nowMs = Effect.clockWith((c) => c.currentTimeMillis);

/**
 * One slot, 40s jobs. A type of `delays` always has work and answers after that long; any other
 * long-poll ends empty. An interrupted poll delivers nothing (a revoked Falcon credit).
 */
const simulate = (
  o: { delays: Record<string, number>; types?: string[]; runMs?: number; /** Job lengths vary by up to this fraction. */ vary?: number; fails?: (type: string) => boolean; admit?: () => boolean },
  body: (h: {
    advance: (ms: number, step?: number) => Effect.Effect<void>;
    reg: Effect.Success<ReturnType<typeof makeRegistry>>;
    stop: Effect.Effect<unknown>;
    s: ReturnType<typeof newStats>;
  }) => Effect.Effect<void>,
) => {
  const s = newStats();
  const runMs = o.runMs ?? 40_000;
  let n = 0;
  let idleFrom: number | null = null; // the first request made while the slot is free
  let running = 0;
  const engine: EngineClient = {
    activate: (req) =>
      Effect.gen(function* () {
        s.asked.push(req.type);
        s.open.set(req.type, (s.open.get(req.type) ?? 0) + 1);
        s.maxOpen = Math.max(s.maxOpen, s.open.get(req.type)!);
        if (running === 0) idleFrom ??= yield* nowMs;
        const delay = o.delays[req.type];
        yield* Effect.sleep(Duration.millis(delay ?? req.requestTimeoutMs));
        if (o.fails?.(req.type)) return yield* Effect.fail(new SupervisorError("engine down"));
        if (delay === undefined) return [];
        const job: ActivatedJob = { jobKey: `${req.type}#${++n}`, type: req.type, retries: 3 };
        s.leased.set(job.jobKey, yield* nowMs);
        return [job];
      }).pipe(Effect.ensuring(Effect.sync(() => { s.open.set(req.type, s.open.get(req.type)! - 1); }))),
    extendLock: () => Effect.void,
    complete: () => Effect.void,
    fail: (key, opts) =>
      Effect.gen(function* () {
        assert.equal(opts?.retries, 3, "no retry is used");
        s.heldMs.push((yield* nowMs) - s.leased.get(key)!);
        s.handedBack.push(key);
      }),
  };
  const runner = {
    run: (j: ActivatedJob) =>
      Effect.gen(function* () {
        s.ran.push(j.jobKey);
        running += 1;
        if (idleFrom !== null) s.waits.push((yield* nowMs) - idleFrom);
        idleFrom = null;
        yield* Effect.sleep(Duration.millis(runMs * (1 + (o.vary ?? 0) * (((s.ran.length * 0.618) % 1) * 2 - 1))));
      }).pipe(Effect.ensuring(Effect.sync(() => { running -= 1; }))),
  };
  return Effect.runPromise(
    Effect.gen(function* () {
      const reg = yield* makeRegistry();
      yield* reg.add("w1", o.types ?? Object.keys(o.delays), 1);
      const sup = yield* makeSupervisor({
        engine, runner, registry: reg, reconcileReader: makeReader([[]], {}), scan: () => [], logger: noopLogger,
        ...(o.admit ? { admitPoll: Effect.sync(o.admit) } : {}),
      });
      const fiber = yield* Effect.forkChild(sup.run);
      const advance = (ms: number, step = 10) =>
        Effect.gen(function* () {
          for (let t = 0; t < ms; t += step) yield* TestClock.adjust(Duration.millis(step));
        });
      yield* body({ advance, reg, stop: Fiber.interrupt(fiber), s });
      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(TestClock.layer())) as Effect.Effect<void>,
  ).then(() => s);
};

const newStats = () => ({
  asked: [] as string[],
  ran: [] as string[],
  handedBack: [] as string[],
  /** Per handed-back job, how long it was leased. */
  heldMs: [] as number[],
  leased: new Map<string, number>(),
  /** Per job run, how long the slot was held free while polling. */
  waits: [] as number[],
  open: new Map<string, number>(),
  maxOpen: 0,
});
const openCount = (s: ReturnType<typeof newStats>) => [...s.open.values()].reduce((a, b) => a + b, 0);
const count = (keys: string[], type: string) => keys.filter((k) => k.startsWith(`${type}#`)).length;

/** Every activated job was either run or handed back, exactly once, and none was held. */
const assertAccounted = (s: ReturnType<typeof newStats>) => {
  const settled = [...s.ran, ...s.handedBack];
  assert.equal(new Set(settled).size, settled.length, "no job run twice, or run and handed back");
  assert.deepEqual([...settled].sort(), [...s.leased.keys()].sort(), "no job lost");
};

// The issue's table: with cancelled polls fix-ci got 0 of about 90 slots in every row.
for (const feature of [800, 200, 1]) {
  test(`one hour, fix-ci answers after 1200ms, feature after ${feature}ms: fix-ci is served`, async (t) => {
    const s = await simulate({ delays: { "fix-ci": 1_200, feature } }, ({ advance }) => advance(3_600_000));
    const fixCi = count(s.ran, "fix-ci");
    t.diagnostic(`fix-ci ${fixCi} of ${s.ran.length}, handed back ${s.handedBack.length}, longest wait ${Math.max(...s.waits)}ms`);
    assert.ok(fixCi >= 5, `fix-ci ran ${fixCi} of ${s.ran.length}`);
    assert.ok(s.ran.length >= 85, `slot kept busy (${s.ran.length})`);
    const cap = OVERDUE_PROBE_MS + defaultPriorityConfig.gatherWindowMs + 10; // one clock step
    assert.ok(Math.max(...s.waits) <= cap, `a tick held the slot ${Math.max(...s.waits)}ms`);
    assert.ok(Math.max(...s.heldMs) <= defaultPriorityConfig.gatherWindowMs + OVERDUE_PROBE_MS, "handed back within the round");
    assert.equal(s.maxOpen, 1, "one poll per type");
    assertAccounted(s);
  });
}

for (const answer of [1_200, 3_000]) {
  test(`a type that answers after ${answer}ms is served by short and long jobs alike`, async (t) => {
    for (const runMs of [300, 1_000, 1_250, 1_500, 2_000, 3_100, 5_000, 10_000, 40_000]) {
      const s = await simulate({ delays: { "fix-ci": answer, feature: 1 }, runMs, vary: 0.2 }, ({ advance }) => advance(Math.max(900_000, runMs * 60), 50));
      const fixCi = count(s.ran, "fix-ci");
      t.diagnostic(`${runMs}ms jobs: fix-ci ${fixCi} of ${s.ran.length}, handed back ${s.handedBack.length}`);
      assert.ok(fixCi >= 2, `${runMs}ms jobs: fix-ci ran ${fixCi} of ${s.ran.length}`);
      assert.ok(Math.max(...s.waits) <= OVERDUE_PROBE_MS + defaultPriorityConfig.gatherWindowMs + 50);
      assertAccounted(s);
    }
  });
}

const slow = { delays: { "fix-ci": 1_200, feature: 1 } };

test("a job of an open poll that finds the slot busy is handed back at once", async () => {
  await simulate(slow, ({ advance, s }) => Effect.gen(function* () {
    yield* advance(2_000);
    assert.equal(count(s.ran, "feature"), 1);
    assert.deepEqual(s.handedBack.map((k) => k.split("#")[0]), ["fix-ci"]);
    assert.deepEqual(s.heldMs, [0]);
    yield* advance(20_000);
    assert.equal(s.asked.filter((t) => t === "fix-ci").length, 1, "not asked again while the slot is busy and it is not overdue");
  }));
});

test("shutdown stops the open polls", async () => {
  await simulate(slow, ({ advance, stop, s }) => Effect.gen(function* () {
    yield* advance(500);
    assert.equal(openCount(s), 1, "fix-ci is still being asked");
    yield* stop;
    assert.equal(openCount(s), 0);
    yield* advance(5_000);
    assertAccountedExceptRunning(s);
  }));
});

const assertAccountedExceptRunning = (s: ReturnType<typeof newStats>) => {
  assertAccounted(s);
  assert.equal(s.ran.length, 1);
};

for (const how of ["drain", "admission gate"] as const) {
  test(`${how}: open polls stop, nothing new is asked, no job stays leased`, async () => {
    let admit = true;
    await simulate({ delays: { "fix-ci": 5_000, feature: 1 }, admit: () => admit }, ({ advance, reg, s }) => Effect.gen(function* () {
      yield* advance(500);
      assert.equal(openCount(s), 1);
      if (how === "drain") yield* reg.quiesce();
      else admit = false;
      yield* advance(1_100);
      assert.equal(openCount(s), 0);
      const asked = s.asked.length;
      yield* advance(120_000, 100);
      assert.equal(s.asked.length, asked);
      assertAccountedExceptRunning(s);
    }));
  });
}

test("an open poll of a type the worker no longer serves is stopped", async () => {
  await simulate({ delays: { "fix-ci": 5_000, feature: 1 } }, ({ advance, reg, s }) => Effect.gen(function* () {
    yield* advance(500);
    yield* reg.setTypes("w1", ["feature"]);
    yield* advance(1_100);
    assert.equal(openCount(s), 0);
    yield* advance(10_000);
    assert.equal(s.leased.size, 1);
  }));
});

test("an engine that fails is not hammered by polls ahead of the slot, and the type keeps its wait", async () => {
  let down = false;
  await simulate({ ...slow, runMs: 600_000, fails: () => down }, ({ advance, s }) => Effect.gen(function* () {
    yield* advance(200_000, 100); // fix-ci is overdue and asked ahead of the slot
    down = true;
    yield* advance(5_000, 100);
    const before = s.asked.length;
    yield* advance(100_000, 100);
    const asked = s.asked.length - before;
    assert.ok(asked >= 5 && asked <= 40, `${asked} requests in 100s`);
    down = false;
    const back = s.handedBack.length;
    yield* advance(20_000, 100);
    assert.ok(s.handedBack.length > back, "still overdue, asked again");
    assertAccounted(s);
  }));
});
