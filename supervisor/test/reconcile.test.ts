import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect } from "effect";
import { emptyCache, hashKeys, reconcile } from "../src/reconcile.ts";
import { makeReader } from "./fakes.ts";

// A trivial scan: the "xml" IS the job type list, comma-separated, process "p".
const scan = (xml: string) =>
  xml
    .split(",")
    .filter(Boolean)
    .map((taskType) => ({ taskType, process: "p" }));

test("first pass fetches every key's XML and derives distinct job types", async () => {
  const reader = makeReader([["k1", "k2"]], { k1: "a,b", k2: "b,c" });
  const res = await Effect.runPromise(reconcile(reader, scan, emptyCache));
  assert.equal(res.crawled, true);
  assert.deepEqual([...res.fetchedKeys].sort(), ["k1", "k2"]);
  assert.deepEqual(res.cache.jobTypes, ["a", "b", "c"]); // first-occurrence order, deduped
});

test("unchanged key-set short-circuits: no XML crawl, zero fetches", async () => {
  const reader = makeReader([["k1", "k2"], ["k2", "k1"]], { k1: "a", k2: "b" });
  const first = await Effect.runPromise(reconcile(reader, scan, emptyCache));
  const before = reader.xmlFetches.length;
  // Second pass returns the same keys (reordered) → hash unchanged → skip crawl.
  const second = await Effect.runPromise(reconcile(reader, scan, first.cache));
  assert.equal(second.crawled, false);
  assert.deepEqual(second.fetchedKeys, []);
  assert.equal(reader.xmlFetches.length, before, "no additional getProcessDefinitionXml calls");
  assert.strictEqual(second.cache, first.cache, "cache is returned untouched");
});

test("only NEW keys are fetched when the set grows; cached XML is reused", async () => {
  const reader = makeReader([["k1"], ["k1", "k2"]], { k1: "a", k2: "b" });
  const first = await Effect.runPromise(reconcile(reader, scan, emptyCache));
  assert.deepEqual(first.fetchedKeys, ["k1"]);
  const second = await Effect.runPromise(reconcile(reader, scan, first.cache));
  assert.equal(second.crawled, true);
  assert.deepEqual(second.fetchedKeys, ["k2"], "k1 XML reused from cache, only k2 fetched");
  assert.deepEqual(second.cache.jobTypes, ["a", "b"]);
});

test("keys that vanish are dropped from the cache and from job types", async () => {
  const reader = makeReader([["k1", "k2"], ["k1"]], { k1: "a", k2: "b" });
  const first = await Effect.runPromise(reconcile(reader, scan, emptyCache));
  const second = await Effect.runPromise(reconcile(reader, scan, first.cache));
  assert.deepEqual([...second.cache.leavesByKey.keys()], ["k1"]);
  assert.deepEqual(second.cache.jobTypes, ["a"]);
});

test("hashKeys is order-insensitive", () => {
  assert.equal(hashKeys(["a", "b", "c"]), hashKeys(["c", "a", "b"]));
  assert.notEqual(hashKeys(["a", "b"]), hashKeys(["a", "b", "c"]));
});

// ── issue #445: partial progress, bounded concurrency, lossy link ─────────────

import { SupervisorError } from "../src/ports.ts";
import { isAuthError } from "../src/reconcile.ts";
import type { ReconcileReader } from "../src/ports.ts";

/** A reader over `n` keys whose every `failEvery`-th XML request fails; tracks peak concurrency. */
const lossyReader = (n: number, failEvery: number) => {
  const keys = Array.from({ length: n }, (_, i) => `k${i}`);
  let requests = 0;
  let inFlight = 0;
  let peak = 0;
  const reader: ReconcileReader = {
    searchProcessDefinitionKeys: () => Effect.succeed(keys),
    getProcessDefinitionXml: (key) =>
      Effect.gen(function* () {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        yield* Effect.yieldNow;
        inFlight -= 1;
        requests += 1;
        if (failEvery > 0 && requests % failEvery === 0) {
          return yield* Effect.fail(new SupervisorError("ECONNRESET"));
        }
        return `t${Number(key.slice(1)) % 50}`;
      }),
  };
  return { reader, keys, stats: () => ({ requests, peak }) };
};

test("a lossy link (every 7th request fails) over 2,000 keys converges by keeping partial progress", async () => {
  const { reader, stats } = lossyReader(2000, 7);
  let cache = emptyCache;
  let passes = 0;
  let res;
  do {
    res = await Effect.runPromise(reconcile(reader, scan, cache, "", 8));
    cache = res.cache;
    passes += 1;
    assert.ok(passes < 20, "must converge");
  } while (res.failedKeys.length > 0);
  assert.equal(cache.leavesByKey.size, 2000);
  assert.equal(cache.jobTypes.length, 50);
  assert.notEqual(cache.keySetHash, "", "complete pass records the key-set hash");
  // Every key fetched successfully exactly once: total = 2000 + failures.
  const failures = stats().requests - 2000;
  assert.ok(failures < 400, `bounded refetch (failures=${failures})`);
  assert.ok(stats().peak <= 8 && stats().peak > 1, `bounded concurrency (peak=${stats().peak})`);
  const again = await Effect.runPromise(reconcile(reader, scan, cache));
  assert.equal(again.crawled, false);
});

test("a partial pass publishes the job types it could derive and reports the failure", async () => {
  const { reader } = lossyReader(10, 2);
  const res = await Effect.runPromise(reconcile(reader, scan, emptyCache, "", 1));
  assert.equal(res.failedKeys.length, 5);
  assert.equal(res.fetchedKeys.length, 5);
  assert.equal(res.cache.keySetHash, "");
  assert.equal(res.cache.jobTypes.length, 5);
  assert.ok(res.error instanceof SupervisorError);
});

test("an empty key set after a partial pass drops the stale job types (\"\" sentinel never short-circuits)", async () => {
  const { reader } = lossyReader(10, 2);
  const partial = await Effect.runPromise(reconcile(reader, scan, emptyCache, "", 1));
  assert.ok(partial.cache.jobTypes.length > 0);
  const empty: ReconcileReader = {
    searchProcessDefinitionKeys: () => Effect.succeed([]),
    getProcessDefinitionXml: () => Effect.fail(new SupervisorError("unused")),
  };
  const res = await Effect.runPromise(reconcile(empty, scan, partial.cache));
  assert.deepEqual(res.cache.jobTypes, []);
});

test("every fetch failing with nothing cached FAILS the pass (keeps running subscriptions)", async () => {
  const { reader } = lossyReader(4, 1);
  const exit = await Effect.runPromiseExit(reconcile(reader, scan, emptyCache, "", 2));
  assert.equal(exit._tag, "Failure");
});

test("every fetch failing: a WRAPPED 403 after a 404 is the failure the pass reports (PR #564 review)", async () => {
  const reader: ReconcileReader = {
    searchProcessDefinitionKeys: () => Effect.succeed(["a", "b"]),
    getProcessDefinitionXml: (key) =>
      Effect.fail(key === "a" ? new SupervisorError("HTTP 404 Not Found") : new SupervisorError("fetch failed", new Error("403 Forbidden"))),
  };
  const err = await Effect.runPromise(Effect.flip(reconcile(reader, scan, emptyCache, "", 1)));
  assert.equal(err.message, "fetch failed");
  assert.ok(isAuthError(err));
});

test("a partial pass reports a WRAPPED 403 over an earlier 404 as its representative error", async () => {
  const reader: ReconcileReader = {
    searchProcessDefinitionKeys: () => Effect.succeed(["a", "b", "c"]),
    getProcessDefinitionXml: (key) =>
      key === "c"
        ? Effect.succeed("t1")
        : Effect.fail(key === "a" ? new SupervisorError("HTTP 404 Not Found") : new SupervisorError("fetch failed", new Error("403 Forbidden"))),
  };
  const res = await Effect.runPromise(reconcile(reader, scan, emptyCache, "", 1));
  assert.ok(res.error && isAuthError(res.error));
});

test("isAuthError walks the whole cause chain, past an intermediate diagnostic (PR #564 review)", () => {
  const deep = new SupervisorError("fetch failed", new Error("request rejected", { cause: new Error("403 Forbidden") }));
  assert.ok(isAuthError(deep));
  const deeper = new Error("fetch failed", { cause: new Error("a", { cause: new Error("b", { cause: Object.assign(new Error("c"), { status: 401 }) }) }) });
  assert.ok(isAuthError(deeper));
  assert.ok(!isAuthError(new Error("fetch failed", { cause: new Error("request rejected", { cause: new Error("ECONNRESET") }) })));
});

test("isAuthError recognises a nested response status (PR #564 review)", () => {
  assert.ok(isAuthError(new SupervisorError("fetch failed", { response: { status: 403 } })));
  assert.ok(isAuthError(new SupervisorError("fetch failed", { cause: { response: { statusCode: 401 } } })));
  assert.ok(isAuthError(Object.assign(new Error("boom"), { response: { status: 401 } })));
  assert.ok(!isAuthError(new SupervisorError("fetch failed", { response: { status: 503 } })));
});

test("isAuthError: a structured status is authoritative over message text (PR #564 review)", () => {
  assert.ok(!isAuthError(Object.assign(new Error("got 401 Unauthorized earlier"), { response: { status: 503 } })));
  assert.ok(!isAuthError(new SupervisorError("failed: 401", { status: 503 })));
  assert.ok(!isAuthError(new Error("fetch failed", { cause: Object.assign(new Error("HTTP 403"), { statusCode: 500 }) })));
});

test("isAuthError: a 401/403 outside a status position is not auth (PR #564 review)", () => {
  assert.ok(!isAuthError(new SupervisorError("C8 REST process-definitions/403/xml failed: 503 Service Unavailable")));
  assert.ok(!isAuthError(new SupervisorError("C8 REST process-definitions/401/xml failed: 404 Not Found")));
  assert.ok(!isAuthError(new Error("fetch failed", { cause: new Error("key 4031 timed out") })));
  assert.ok(isAuthError(new SupervisorError("C8 REST process-definitions/403/xml failed: 403 Forbidden")));
  assert.ok(isAuthError(new SupervisorError("C8 REST x failed: 401")));
  assert.ok(isAuthError(new Error("HTTP 401")));
  assert.ok(isAuthError(new Error("request failed with status code 403")));
});
