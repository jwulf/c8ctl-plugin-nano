// @ts-check
/**
 * Wire-level coverage for the concrete C8 v2 REST engine client (issue #156).
 *
 * No live engine: an injected fake `fetch` records every request and scripts the
 * response, so we assert the exact request shape (method, URL, auth header, body)
 * the supervisor's activation race + lock lifecycle depend on, and the response
 * mapping / error surfacing (`activate` → 0..N `ActivatedJob`; non-2xx → throw).
 * This is the raw-JS analogue of `agentic-endpoint.test.mjs` (fake transport, no
 * live hub).
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { createRawEngineClient, v2Base } from "./supervisor-engine.mjs";
import { sdkFake } from './test-support/sdk-fake.mjs';

/**
 * A scriptable fake `fetch`: records calls, replies from a queue (or a default).
 * @param {any[]} [script]
 * @returns {typeof fetch & { calls: any[] }}
 */
function makeFakeFetch(script = []) {
  const calls = [];
  const queue = [...script];
  const fake = async (url, init) => {
    calls.push({ url, init });
    const next = queue.length ? queue.shift() : { status: 200, json: { jobs: [] } };
    if (next.throw) throw next.throw;
    return {
      ok: next.status >= 200 && next.status < 300,
      status: next.status,
      json: async () => next.json ?? {},
      text: async () => next.text ?? "",
    };
  };
  return /** @type {any} */ (Object.assign(fake, { calls }));
}

test("v2Base normalizes with/without a trailing /v2 and slashes", () => {
  assert.equal(v2Base("http://localhost:8080"), "http://localhost:8080/v2");
  assert.equal(v2Base("http://localhost:8080/"), "http://localhost:8080/v2");
  assert.equal(v2Base("http://localhost:8080/v2"), "http://localhost:8080/v2");
  assert.equal(v2Base("http://localhost:8080/v2/"), "http://localhost:8080/v2");
  assert.equal(v2Base("https://cluster.example.com/V2"), "https://cluster.example.com/v2");
});

test("activate: POSTs the correct body/URL and maps the returned batch", async () => {
  const fetchImpl = makeFakeFetch([
    {
      status: 200,
      json: {
        jobs: [
          { jobKey: 111, type: "senior:plan", processDefinitionKey: 222, variables: { a: 1 } },
          { jobKey: "333", type: "senior:plan" },
        ],
      },
    },
  ]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", worker: "host-1", token: "T", fetchImpl });
  const jobs = await engine.activate({ type: "senior:plan", maxJobsToActivate: 5, requestTimeoutMs: 10_000, lockMs: 15_000 });

  assert.deepEqual(jobs, [
    { jobKey: "111", type: "senior:plan", processDefinitionKey: "222", variables: { a: 1 } },
    { jobKey: "333", type: "senior:plan" },
  ]);
  const { url, init } = fetchImpl.calls[0];
  assert.equal(url, "http://engine:8080/v2/jobs/activation");
  assert.equal(init.method, "POST");
  assert.equal(init.headers.Authorization, "Bearer T");
  assert.equal(init.headers["Content-Type"], "application/json");
  assert.deepEqual(JSON.parse(init.body), {
    type: "senior:plan",
    worker: "host-1",
    maxJobsToActivate: 5,
    timeout: 15_000, // lockMs → the short initial lock
    requestTimeout: 10_000, // requestTimeoutMs → the server long-poll window
    withLease: true, // request a per-activation lease token (parity with the SDK path)
  });
});

test("activate: maps the settle-path fields (customHeaders/retries/processInstanceKey) through for the runner", async () => {
  // Issue #156: a job activated over this surface must carry the task headers,
  // retry count, and process-instance key so the supervisor's runner can
  // assemble the task envelope and settle via complete()/fail() — the SDK job
  // object's fields, now surfaced on the plain ActivatedJob.
  const fetchImpl = makeFakeFetch([
    {
      status: 200,
      json: {
        jobs: [
          {
            jobKey: 111,
            type: "senior:feature",
            processInstanceKey: 999,
            retries: 3,
            customHeaders: { "io.nanobpm.agentTask": "{}", allowPr: "true" },
            variables: { task: { id: "t1" } },
          },
        ],
      },
    },
  ]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  const [j] = await engine.activate({ type: "senior:feature", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 });
  assert.deepEqual(j, {
    jobKey: "111",
    type: "senior:feature",
    processInstanceKey: "999",
    retries: 3,
    customHeaders: { "io.nanobpm.agentTask": "{}", allowPr: "true" },
    variables: { task: { id: "t1" } },
  });
});

test("activate: omits settle-path fields the engine did not surface", async () => {
  const fetchImpl = makeFakeFetch([{ status: 200, json: { jobs: [{ jobKey: "1", type: "t" }] } }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  const [j] = await engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 });
  assert.deepEqual(Object.keys(j).sort(), ["jobKey", "type"]);
});

test("activate: a non-numeric retries value is dropped rather than coerced to NaN", async () => {
  const fetchImpl = makeFakeFetch([{ status: 200, json: { jobs: [{ jobKey: "1", type: "t", retries: "oops" }] } }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  const [j] = await engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 });
  assert.ok(!("retries" in j), "a non-finite retries is omitted, not surfaced as NaN");
});

test("activate: an empty long-poll return maps to an empty batch (idle)", async () => {
  const fetchImpl = makeFakeFetch([{ status: 200, json: { jobs: [] } }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  const jobs = await engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 15_000 });
  assert.deepEqual(jobs, []);
});

test("activate: a non-2xx response throws with status + endpoint", async () => {
  const fetchImpl = makeFakeFetch([{ status: 503, text: "engine unavailable" }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await assert.rejects(
    () => engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 1, lockMs: 1 }),
    /HTTP 503.*jobs\/activation.*engine unavailable/s,
  );
});

test("extendLock: without a camunda client, PATCHes /v2/jobs/{key} with {changeset:{timeout}} and 204s cleanly", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080/v2", authHeaders: { Authorization: "Bearer OAUTH" }, fetchImpl });
  await engine.extendLock("job-key-9", 300_000);
  const { url, init } = fetchImpl.calls[0];
  assert.equal(url, "http://engine:8080/v2/jobs/job-key-9"); // the job resource, NOT a /timeout sub-route
  assert.equal(init.method, "PATCH");
  assert.equal(init.headers.Authorization, "Bearer OAUTH"); // authHeaders wins over token
  assert.deepEqual(JSON.parse(init.body), { changeset: { timeout: 300_000 } });
});

test("extendLock: delegates to the SDK's typed updateJob ({changeset:{timeout},jobKey}) when a camunda client is injected", async () => {
  const calls = [];
  const camunda = sdkFake({ updateJob: async (arg) => { calls.push(arg); } });
  const fetchImpl = makeFakeFetch([]); // must NOT be touched on the SDK path
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080/v2", fetchImpl, camunda });
  await engine.extendLock("job-key-9", 300_000);
  assert.deepEqual(calls, [{ changeset: { timeout: 300_000 }, jobKey: "job-key-9" }]);
  assert.equal(fetchImpl.calls.length, 0); // SDK path never issues a raw request
});

test("extendLock: threads the activation leaseToken as a TOP-LEVEL field on the SDK updateJob (fences a superseded worker)", async () => {
  const calls = [];
  const camunda = sdkFake({ updateJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080/v2", fetchImpl: makeFakeFetch([]), camunda });
  await engine.extendLock("job-key-9", 300_000, "lease-abc");
  // leaseToken is a sibling of changeset/jobKey, NOT nested in the changeset — the engine
  // reads it from the request root and 409s (JobLeaseMismatch) if it is stale.
  assert.deepEqual(calls, [{ changeset: { timeout: 300_000 }, jobKey: "job-key-9", jobLeaseToken: "lease-abc" }]);
});

test("extendLock: threads the leaseToken as a TOP-LEVEL field in the raw PATCH body", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080/v2", fetchImpl });
  await engine.extendLock("job-key-9", 300_000, "lease-xyz");
  assert.deepEqual(JSON.parse(fetchImpl.calls[0].init.body), { changeset: { timeout: 300_000 }, jobLeaseToken: "lease-xyz" });
});

test("extendLock: a blank/absent leaseToken is OMITTED (preserves the unfenced operator/bulk extend path)", async () => {
  const calls = [];
  const camunda = sdkFake({ updateJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080/v2", fetchImpl: makeFakeFetch([{ status: 204 }]), camunda });
  await engine.extendLock("j1", 1000, "   "); // whitespace-only == blank
  await engine.extendLock("j2", 1000); // omitted entirely
  assert.deepEqual(calls, [
    { changeset: { timeout: 1000 }, jobKey: "j1" },
    { changeset: { timeout: 1000 }, jobKey: "j2" },
  ]);
});

test("extendLock: a 409 (reclaim race) on the raw path throws so dispatch declines to start", async () => {
  const fetchImpl = makeFakeFetch([{ status: 409, text: "job not activated" }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await assert.rejects(() => engine.extendLock("j1", 1000), /HTTP 409.*jobs\/j1.*job not activated/s);
});

test("extendLock: an SDK updateJob rejection surfaces so dispatch declines to start", async () => {
  const camunda = sdkFake({ updateJob: async () => { throw new Error("409 job not activated"); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await assert.rejects(() => engine.extendLock("j1", 1000), /extendLock j1: SDK updateJob failed.*409/s);
});

test("complete: POSTs /v2/jobs/{key}/completion with the result variables and 204s cleanly", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", token: "T", fetchImpl });
  await engine.complete("job-7", { status: "opened", summary: "done" });
  const { url, init } = fetchImpl.calls[0];
  assert.equal(url, "http://engine:8080/v2/jobs/job-7/completion");
  assert.equal(init.method, "POST");
  assert.equal(init.headers.Authorization, "Bearer T");
  assert.deepEqual(JSON.parse(init.body), { variables: { status: "opened", summary: "done" } });
});

test("complete: nullish variables POST an empty body (never null variables); an explicit {} sends {variables:{}}", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }, { status: 204 }, { status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await engine.complete("j1");
  assert.deepEqual(JSON.parse(fetchImpl.calls[0].init.body), {});
  await engine.complete("j2", null);
  assert.deepEqual(JSON.parse(fetchImpl.calls[1].init.body), {});
  await engine.complete("j3", {});
  assert.deepEqual(JSON.parse(fetchImpl.calls[2].init.body), { variables: {} });
});

test("complete: a non-2xx (e.g. 409 lock lapsed) throws with status + endpoint", async () => {
  const fetchImpl = makeFakeFetch([{ status: 409, text: "job not activated" }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await assert.rejects(() => engine.complete("j9", { a: 1 }), /complete j9: HTTP 409.*completion.*job not activated/s);
});

test("fail: POSTs /v2/jobs/{key}/failure with retries, errorMessage, retryBackOff and variables", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", authHeaders: { Authorization: "Basic dGVzdA==" }, fetchImpl });
  await engine.fail("job-3", { retries: 2, errorMessage: "boom", retryBackOff: 15_000, variables: { io: 1 } });
  const { url, init } = fetchImpl.calls[0];
  assert.equal(url, "http://engine:8080/v2/jobs/job-3/failure");
  assert.equal(init.method, "POST");
  assert.equal(init.headers.Authorization, "Basic dGVzdA=="); // authHeaders wins over token
  assert.deepEqual(JSON.parse(init.body), { retries: 2, errorMessage: "boom", retryBackOff: 15_000, variables: { io: 1 } });
});

test("fail: omits optional fields (errorMessage/retryBackOff/variables) when absent; defaults retries to 0", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }, { status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await engine.fail("j1");
  assert.deepEqual(JSON.parse(fetchImpl.calls[0].init.body), { retries: 0 });
  // A non-positive retryBackOff is dropped (engine applies its own default), not sent as 0.
  await engine.fail("j2", { retries: 1, retryBackOff: 0 });
  assert.deepEqual(JSON.parse(fetchImpl.calls[1].init.body), { retries: 1 });
});

test("fail: normalizes retries to a non-negative integer (rejects floats/negatives/strings)", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }, { status: 204 }, { status: 204 }, { status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await engine.fail("jf", { retries: 2.9 });
  assert.deepEqual(JSON.parse(fetchImpl.calls[0].init.body), { retries: 2 });
  await engine.fail("jn", { retries: -3 });
  assert.deepEqual(JSON.parse(fetchImpl.calls[1].init.body), { retries: 0 });
  await engine.fail("js", { retries: /** @type {any} */ ("5") });
  assert.deepEqual(JSON.parse(fetchImpl.calls[2].init.body), { retries: 5 });
  await engine.fail("jx", { retries: /** @type {any} */ ("oops") });
  assert.deepEqual(JSON.parse(fetchImpl.calls[3].init.body), { retries: 0 });
});

test("fail: a non-2xx response throws with status + endpoint", async () => {
  const fetchImpl = makeFakeFetch([{ status: 500, text: "boom" }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await assert.rejects(() => engine.fail("j9", { retries: 0 }), /fail j9: HTTP 500.*failure.*boom/s);
});

test("complete: delegates to the SDK's typed completeJob ({jobKey,variables}) when a camunda client is injected", async () => {
  const calls = [];
  const camunda = sdkFake({ completeJob: async (arg) => { calls.push(arg); } });
  const fetchImpl = makeFakeFetch([]); // must NOT be touched on the SDK path
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080/v2", fetchImpl, camunda });
  await engine.complete("job-7", { status: "opened" });
  assert.deepEqual(calls, [{ jobKey: "job-7", variables: { status: "opened" } }]);
  assert.equal(fetchImpl.calls.length, 0); // SDK path never issues a raw request
});

test("complete: SDK path omits `variables` entirely when nullish (never sends variables:null)", async () => {
  const calls = [];
  const camunda = sdkFake({ completeJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.complete("j1");
  await engine.complete("j2", null);
  assert.deepEqual(calls, [{ jobKey: "j1" }, { jobKey: "j2" }]);
});

test("complete: an SDK completeJob rejection surfaces so the settle is retried/mapped", async () => {
  const camunda = sdkFake({ completeJob: async () => { throw new Error("409 job not activated"); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await assert.rejects(() => engine.complete("j9", { a: 1 }), /complete j9: SDK completeJob failed.*409/s);
});

test("fail: delegates to the SDK's typed failJob ({jobKey,retries,...}) when a camunda client is injected", async () => {
  const calls = [];
  const camunda = sdkFake({ failJob: async (arg) => { calls.push(arg); } });
  const fetchImpl = makeFakeFetch([]); // must NOT be touched on the SDK path
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl, camunda });
  await engine.fail("job-3", { retries: 2.9, errorMessage: "boom", retryBackOff: 15_000, variables: { io: 1 } });
  // retries normalized identically to the raw path; optional fields carried through.
  assert.deepEqual(calls, [{ jobKey: "job-3", retries: 2, errorMessage: "boom", retryBackOff: 15_000, variables: { io: 1 } }]);
  assert.equal(fetchImpl.calls.length, 0);
});

test("fail: SDK path omits optional fields when absent and defaults retries to 0", async () => {
  const calls = [];
  const camunda = sdkFake({ failJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.fail("j1");
  await engine.fail("j2", { retries: 1, retryBackOff: 0 }); // non-positive backOff dropped
  assert.deepEqual(calls, [{ jobKey: "j1", retries: 0 }, { jobKey: "j2", retries: 1 }]);
});

test("fail: an SDK failJob rejection surfaces so the settle is retried/mapped", async () => {
  const camunda = sdkFake({ failJob: async () => { throw new Error("500 boom"); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await assert.rejects(() => engine.fail("j9", { retries: 0 }), /fail j9: SDK failJob failed.*500/s);
});

test("complete: threads the activation leaseToken as a TOP-LEVEL field on the SDK completeJob (fences a superseded worker)", async () => {
  const calls = [];
  const camunda = sdkFake({ completeJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.complete("job-7", { status: "opened" }, "lease-abc");
  // leaseToken is a sibling of jobKey/variables — the engine validates the completion with
  // required=true, so the matching activation token must ride at the top level.
  assert.deepEqual(calls, [{ jobKey: "job-7", variables: { status: "opened" }, jobLeaseToken: "lease-abc" }]);
});

test("complete: threads the leaseToken as a TOP-LEVEL field in the raw completion body", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await engine.complete("job-7", { status: "opened" }, "lease-xyz");
  assert.deepEqual(JSON.parse(fetchImpl.calls[0].init.body), { variables: { status: "opened" }, jobLeaseToken: "lease-xyz" });
});

test("complete: a blank/absent leaseToken is OMITTED (a non-leased job needs no fence)", async () => {
  const calls = [];
  const camunda = sdkFake({ completeJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.complete("j1", { a: 1 }, "   "); // whitespace-only == blank
  await engine.complete("j2", { a: 1 }); // omitted entirely
  assert.deepEqual(calls, [{ jobKey: "j1", variables: { a: 1 } }, { jobKey: "j2", variables: { a: 1 } }]);
});

test("fail: threads the activation leaseToken as a TOP-LEVEL field on the SDK failJob (fences a superseded worker)", async () => {
  const calls = [];
  const camunda = sdkFake({ failJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.fail("job-3", { retries: 2, errorMessage: "boom", leaseToken: "lease-abc" });
  assert.deepEqual(calls, [{ jobKey: "job-3", retries: 2, errorMessage: "boom", jobLeaseToken: "lease-abc" }]);
});

test("fail: threads the leaseToken as a TOP-LEVEL field in the raw failure body", async () => {
  const fetchImpl = makeFakeFetch([{ status: 204 }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await engine.fail("job-3", { retries: 1, leaseToken: "lease-xyz" });
  assert.deepEqual(JSON.parse(fetchImpl.calls[0].init.body), { retries: 1, jobLeaseToken: "lease-xyz" });
});

test("fail: a blank/absent leaseToken is OMITTED (a non-leased job needs no fence)", async () => {
  const calls = [];
  const camunda = sdkFake({ failJob: async (arg) => { calls.push(arg); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.fail("j1", { retries: 1, leaseToken: "   " }); // whitespace-only == blank
  await engine.fail("j2", { retries: 1 }); // omitted entirely
  assert.deepEqual(calls, [{ jobKey: "j1", retries: 1 }, { jobKey: "j2", retries: 1 }]);
});

test("activate: delegates to the SDK's typed activateJobs (1:1 body) and maps the batch", async () => {
  const calls = [];
  const camunda = sdkFake({
    activateJobs: async (input) => {
      calls.push(input);
      return {
        jobs: [
          { jobKey: 111, type: "senior:plan", processDefinitionKey: 222, variables: { a: 1 } },
          { jobKey: "333", type: "senior:plan" },
        ],
      };
    },
  });
  const fetchImpl = makeFakeFetch([]); // must NOT be touched on the SDK path
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", worker: "host-1", fetchImpl, camunda });
  const jobs = await engine.activate({ type: "senior:plan", maxJobsToActivate: 5, requestTimeoutMs: 10_000, lockMs: 15_000 });
  assert.deepEqual(jobs, [
    { jobKey: "111", type: "senior:plan", processDefinitionKey: "222", variables: { a: 1 } },
    { jobKey: "333", type: "senior:plan" },
  ]);
  // The SDK input body is byte-identical to the raw POST body (JobActivationRequest).
  // `withLease: true` is REQUIRED so the engine stamps a per-activation lease token on
  // each job (returned as ActivatedJobResult.leaseToken) — the token that lease-gates a
  // `createAgentInstance` for an external agent job (nanobpmn #1099/#1106).
  assert.deepEqual(calls, [
    { type: "senior:plan", worker: "host-1", maxJobsToActivate: 5, timeout: 15_000, requestTimeout: 10_000, withLease: true },
  ]);
  assert.equal(fetchImpl.calls.length, 0); // SDK path never issues a raw request
});

test("activate: maps the Camunda-v10 activation lease field `leaseToken` onto the job's `leaseToken`", async () => {
  // The v10 REST contract carries the per-activation lease on the activated job as
  // `leaseToken` (jobs.yaml ActivatedJobResult), NOT `jobLease` — the latter is the
  // field name only on the createAgentInstance REQUEST body (agent-instances.yaml). The
  // harness carries ONE internal name — `leaseToken` — all the way through, and
  // translates to `jobLease` only at the createAgentInstance/updateAgentInstance body.
  const camunda = sdkFake({
    activateJobs: async () => ({
      jobs: [
        {
          jobKey: 13954,
          type: "senior:feature",
          leaseToken: "LEASE-abc",
          elementInstanceKey: "EIK-7",
          elementId: "agent-task",
        },
      ],
    }),
  });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  const [job] = await engine.activate({ type: "senior:feature", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 });
  assert.equal(job.leaseToken, "LEASE-abc");
  assert.equal(job.elementInstanceKey, "EIK-7");
  assert.equal(job.elementId, "agent-task");
  assert.equal(/** @type {any} */ (job).jobLease, undefined); // the harness no longer reads/emits the activation lease under `jobLease`
});

test("activate: SDK path maps an absent/empty jobs array to an empty batch (idle)", async () => {
  const engine = createRawEngineClient({
    baseUrl: "http://engine:8080",
    fetchImpl: makeFakeFetch([]),
    camunda: sdkFake({ activateJobs: async () => ({}) }), // long-poll expired with no jobs
  });
  assert.deepEqual(await engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 }), []);
});

test("activate: an SDK activateJobs rejection surfaces for the port to map", async () => {
  const camunda = sdkFake({ activateJobs: async () => { throw new Error("503 unavailable"); } });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await assert.rejects(
    () => engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 1, lockMs: 1 }),
    /activate t: SDK activateJobs failed.*503/s,
  );
});

test("activate: the interruption signal cancels the SDK long-poll via CancelablePromise.cancel()", async () => {
  let cancelled = false;
  const camunda = sdkFake({
    activateJobs: () => {
      let rejectFn;
      const p = new Promise((_resolve, reject) => { rejectFn = reject; }); // pending long-poll
      return Object.assign(p, { cancel: () => { cancelled = true; rejectFn(new Error("canceled")); } });
    },
  });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda, reuseActivations: false });
  const ac = new AbortController();
  const pending = engine.activate(
    { type: "t", maxJobsToActivate: 1, requestTimeoutMs: 30_000, lockMs: 1 },
    ac.signal,
  );
  ac.abort(); // fiber lost the race → Effect aborts the signal
  await assert.rejects(pending, /activate t: SDK activateJobs failed.*canceled/s);
  assert.equal(cancelled, true); // .cancel() ended the in-flight long-poll
});

test("activate: an already-aborted signal cancels the SDK long-poll immediately", async () => {
  let cancelled = false;
  const camunda = sdkFake({
    activateJobs: () => {
      let rejectFn;
      const p = new Promise((_resolve, reject) => { rejectFn = reject; });
      return Object.assign(p, { cancel: () => { cancelled = true; rejectFn(new Error("canceled")); } });
    },
  });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda, reuseActivations: false });
  const ac = new AbortController();
  ac.abort();
  await assert.rejects(
    engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 30_000, lockMs: 1 }, ac.signal),
    /canceled/s,
  );
  assert.equal(cancelled, true);
});

test("unauthenticated: no Authorization header when neither token nor authHeaders given", async () => {
  const fetchImpl = makeFakeFetch([{ status: 200, json: { jobs: [] } }]);
  const engine = createRawEngineClient({ baseUrl: "http://localhost:8080", fetchImpl });
  await engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 });
  assert.equal(fetchImpl.calls[0].init.headers.Authorization, undefined);
  assert.equal(JSON.parse(fetchImpl.calls[0].init.body).worker, "c8ctl-supervisor"); // default worker id
});

test("a rejected fetch (network error) propagates for the port to map", async () => {
  const fetchImpl = makeFakeFetch([{ throw: new Error("ECONNREFUSED") }]);
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl });
  await assert.rejects(() => engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 1, lockMs: 1 }), /ECONNREFUSED/);
});

test("createRawEngineClient rejects a non-function fetchImpl", () => {
  assert.throws(() => createRawEngineClient({ baseUrl: "http://x", fetchImpl: null }), /fetchImpl/);
});

test("createRawEngineClient rejects a missing/empty baseUrl (required)", () => {
  const fetchImpl = makeFakeFetch();
  assert.throws(() => createRawEngineClient(/** @type {any} */ ({ fetchImpl })), /baseUrl/);
  assert.throws(() => createRawEngineClient({ baseUrl: "", fetchImpl }), /baseUrl/);
  assert.throws(() => createRawEngineClient({ baseUrl: "   ", fetchImpl }), /baseUrl/);
});

test("activate: a whitespace-padded baseUrl is trimmed into a clean request URL", async () => {
  const fetchImpl = makeFakeFetch([{ status: 200, json: { jobs: [] } }]);
  const engine = createRawEngineClient({ baseUrl: "  http://engine:8080  ", fetchImpl });
  await engine.activate({ type: "senior:plan", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 });
  assert.equal(fetchImpl.calls[0].url, "http://engine:8080/v2/jobs/activation");
});

test("activate: a malformed job (missing jobKey/type) throws instead of coercing to empty strings", async () => {
  const missingKey = makeFakeFetch([{ status: 200, json: { jobs: [{ type: "senior:plan" }] } }]);
  const eng1 = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: missingKey });
  await assert.rejects(
    () => eng1.activate({ type: "senior:plan", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 }),
    /malformed activated job.*jobKey/s,
  );

  const missingType = makeFakeFetch([{ status: 200, json: { jobs: [{ jobKey: "42" }] } }]);
  const eng2 = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: missingType });
  await assert.rejects(
    () => eng2.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 }),
    /malformed activated job.*type/s,
  );
});

test("activate: reads the Camunda 8.10 activation lease field `jobLeaseToken` (issue #277)", async () => {
  const mk = (job) => createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda: sdkFake({ activateJobs: async () => ({ jobs: [job] }) }) });
  const req = { type: "senior:feature", maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 };
  let [job] = await mk({ jobKey: 1, type: "senior:feature", jobLeaseToken: "LEASE-new" }).activate(req);
  assert.equal(job.leaseToken, "LEASE-new");
  // jobLeaseToken wins over the legacy name when both are present.
  [job] = await mk({ jobKey: 1, type: "senior:feature", jobLeaseToken: "LEASE-new", leaseToken: "LEASE-old" }).activate(req);
  assert.equal(job.leaseToken, "LEASE-new");
});

test("complete/fail/extendLock: never send the legacy `leaseToken` wire field (issue #277)", async () => {
  const bodies = [];
  const camunda = sdkFake({
    updateJob: async (r) => bodies.push(r),
    completeJob: async (r) => bodies.push(r),
    failJob: async (r) => bodies.push(r),
  });
  const engine = createRawEngineClient({ baseUrl: "http://engine:8080", fetchImpl: makeFakeFetch([]), camunda });
  await engine.extendLock("k", 1000, "L");
  await engine.complete("k", {}, "L");
  await engine.fail("k", { leaseToken: "L" });
  for (const b of bodies) {
    assert.equal(b.jobLeaseToken, "L");
    assert.equal("leaseToken" in b, false);
  }
});

test('every settle call stays abortable while a stalled error body is read (issue #797)', async () => {
  for (const [name, call] of /** @type {const} */ ([
    ['fail', (c, signal) => c.fail('1', { retries: 1 }, signal)],
    ['extendLock', (c, signal) => c.extendLock('1', 1_000, 'lease', signal)],
    ['activate', (c, signal) => c.activateOnce({ type: 't', maxJobsToActivate: 1, requestTimeoutMs: 0, lockMs: 1 }, signal)],
  ])) {
    let bodyAborted = false;
    // Headers arrive at once; the 503 body never does, until the request is aborted.
    const fetchImpl = async (_url, init) => new Response(new ReadableStream({
      start(controller) {
        init.signal.addEventListener('abort', () => { bodyAborted = true; controller.error(init.signal.reason); });
      },
    }), { status: 503 });
    const client = createRawEngineClient({ baseUrl: 'http://engine.example.com', fetchImpl: /** @type {any} */ (fetchImpl) });
    const abort = new AbortController();
    const settled = assert.rejects(call(client, abort.signal), /HTTP 503|abort/i);
    await new Promise((r) => setTimeout(r, 20));
    abort.abort();
    await settled;
    assert.equal(bodyAborted, true, `${name}: the response is aborted with the request`);
  }
});
