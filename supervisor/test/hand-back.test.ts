/**
 * Hand-back stays inside the lease that is left (issue #797).
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect } from "effect";
import type { ActivatedJob } from "../src/ports.ts";
import { noopLogger } from "../src/ports.ts";
import { makeHandBack } from "../src/hand-back.ts";

const job = { jobKey: "1", type: "t", retries: 3, leaseToken: "lt", variables: {}, customHeaders: {} } as unknown as ActivatedJob;

test("a job with no lease left is not failed (the lease expires on its own), but its type still waits", async () => {
  const calls: string[] = [];
  const waits: string[] = [];
  const engine = { fail: (k: string) => Effect.sync(() => { calls.push(k); }) };
  const hb = makeHandBack(engine as never, noopLogger, (t) => waits.push(t));
  await Effect.runPromise(hb([job], 0));
  await Effect.runPromise(hb([job], -50));
  await new Promise((r) => setTimeout(r, 20));
  assert.deepEqual(calls, []);
  assert.deepEqual(waits, ["t", "t"]);
});

test("a job with lease left is failed once, retries preserved", async () => {
  const seen: unknown[] = [];
  const engine = { fail: (_k: string, o: unknown) => Effect.sync(() => { seen.push(o); }) };
  const hb = makeHandBack(engine as never, noopLogger, () => {});
  await Effect.runPromise(hb([job], 10_000));
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(seen.length, 1);
  assert.equal((seen[0] as { retries: number }).retries, 3);
});
