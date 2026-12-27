// Issue #551 (nano-bpm#3170): the supervisor's per-round race of K long-polls must
// not open ~K-1 fresh TCP connections every round. A counting HTTP server holds
// long-polls like Nano does; we drive the same race the supervisor runs (one poll
// per type, first batch wins, losers interrupted via their signal) over real
// `fetch` (undici keep-alive) and count distinct client sockets.
import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { createRawEngineClient } from "./supervisor-engine.mjs";
import { createActivationPool } from "./lib/activation-pool.mjs";

const K = 30;
const TYPES = Array.from({ length: K }, (_, i) => `agent:type-${i}`);

function startGateway({ mode = "jobs" } = {}) {
  let sockets = 0;
  let nextKey = 1;
  const waiting = new Map(); // type -> [{res, timer}]
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      if (mode === "error") {
        res.writeHead(503, { "content-type": "application/json" });
        res.end('{"title":"unavailable"}');
        return;
      }
      const { type, requestTimeout } = JSON.parse(body);
      const entry = { res, timer: null };
      entry.timer = setTimeout(() => answer(type, entry, []), requestTimeout);
      res.on("close", () => {
        clearTimeout(entry.timer);
        const list = waiting.get(type) ?? [];
        waiting.set(type, list.filter((e) => e !== entry));
      });
      if (!waiting.has(type)) waiting.set(type, []);
      waiting.get(type).push(entry);
    });
  });
  function answer(type, entry, jobs) {
    clearTimeout(entry.timer);
    waiting.set(type, (waiting.get(type) ?? []).filter((e) => e !== entry));
    if (entry.res.writableEnded || entry.res.destroyed) return;
    entry.res.writeHead(200, { "content-type": "application/json" });
    entry.res.end(JSON.stringify({ jobs }));
  }
  server.on("connection", () => (sockets += 1));
  server.keepAliveTimeout = 75_000;
  // Frequent job arrivals on a random type with a waiting long-poll.
  const arrivals =
    mode === "jobs"
      ? setInterval(() => {
          const ready = [...waiting.entries()].filter(([, l]) => l.length > 0);
          if (ready.length === 0) return;
          const [type, list] = ready[Math.floor(Math.random() * ready.length)];
          answer(type, list[0], [{ jobKey: String(nextKey++), type, retries: 3, variables: {}, customHeaders: {} }]);
        }, 5)
      : null;
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () =>
      resolve({
        url: `http://127.0.0.1:${server.address().port}`,
        sockets: () => sockets,
        close: () =>
          new Promise((r) => {
            if (arrivals) clearInterval(arrivals);
            server.closeAllConnections();
            server.close(r);
          }),
      }),
    ),
  );
}

/**
 * One supervisor-style round: race every type, first non-empty batch wins, losers interrupted.
 * Each type has its own controller and only the LOSERS are aborted: aborting the winner would
 * make the pool restore its already-counted batch, so later rounds would replay it instead of
 * exercising fresh activations.
 */
async function round(engine, requestTimeoutMs) {
  const controllers = new Map(TYPES.map((t) => [t, new AbortController()]));
  let winner = null;
  try {
    return await new Promise((resolve, reject) => {
      let pending = TYPES.length;
      const aborted = () => [...controllers.values()].some((c) => c.signal.aborted);
      for (const type of TYPES) {
        engine
          .activate({ type, maxJobsToActivate: 1, requestTimeoutMs, lockMs: 15_000 }, controllers.get(type).signal)
          .then(
            (jobs) => {
              if (jobs.length > 0 && winner === null) {
                winner = type;
                for (const [t, c] of controllers) if (t !== type) c.abort();
                resolve(jobs);
              } else if (--pending === 0) resolve([]);
            },
            (err) => (--pending === 0 ? (aborted() ? resolve([]) : reject(err)) : undefined),
          );
      }
    });
  } finally {
    for (const [t, c] of controllers) if (t !== winner) c.abort();
  }
}

async function measure({ reuseActivations, rounds = 40 }) {
  const gw = await startGateway();
  const engine = createRawEngineClient({ baseUrl: gw.url, reuseActivations, requestTimeoutSlackMs: 1_000 });
  const started = Date.now();
  let jobs = 0;
  const keys = new Set();
  for (let i = 0; i < rounds; i++) {
    const got = await round(engine, 2_000);
    jobs += got.length;
    for (const j of got) {
      assert.ok(!keys.has(j.jobKey), `job ${j.jobKey} replayed: a winning batch was restored`);
      keys.add(j.jobKey);
    }
  }
  const seconds = (Date.now() - started) / 1000;
  const sockets = gw.sockets();
  await gw.close();
  return { sockets, rounds, jobs, perSecond: sockets / seconds, perRound: sockets / rounds };
}

test("#551 red→green: cancelling losers churns ~K sockets per round; the pool keeps them bounded by K", async () => {
  const before = await measure({ reuseActivations: false });
  const after = await measure({ reuseActivations: true });
  console.log(
    `[#551] K=${K} rounds=${before.rounds}: abort-losers ${before.sockets} sockets (${before.perRound.toFixed(1)}/round, ${before.perSecond.toFixed(0)}/s)` +
      ` → pooled ${after.sockets} sockets (${after.perRound.toFixed(2)}/round, ${after.perSecond.toFixed(0)}/s)`,
  );
  // The old behaviour really destroys sockets (proves the hypothesis).
  assert.ok(before.sockets > K * 5, `abort-losers should churn sockets, got ${before.sockets}`);
  // The fix: at most one socket per concurrent long-poll (K), plus small slack.
  assert.ok(after.sockets <= K + 2, `pooled activation must reuse sockets, got ${after.sockets} for K=${K}`);
  assert.ok(after.jobs >= after.rounds, "every round still activates a job");
});

test("#551 guard: sockets stay ~constant with no jobs (empty long-polls) — independent of round count", async () => {
  const gw = await startGateway({ mode: "empty" });
  const engine = createRawEngineClient({ baseUrl: gw.url, requestTimeoutSlackMs: 1_000 });
  // Warm-up: undici returns a socket to its idle pool only a tick after the
  // response body is consumed, so a round issued right after the previous one
  // resolves can find sockets not yet released and open new ones. That saturates
  // at ~2*K (one releasing + one new per slot) within a few rounds; plain `fetch`
  // with no pool behaves the same, so it is not a leak. Measure growth only after
  // that saturation.
  for (let i = 0; i < 15; i++) assert.deepEqual(await round(engine, 50), []);
  const warm = gw.sockets();
  for (let i = 0; i < 15; i++) assert.deepEqual(await round(engine, 50), []);
  const sockets = gw.sockets();
  await gw.close();
  console.log(`[#551] empty: ${warm} sockets after 15 rounds, ${sockets} after 30`);
  // Bounded by the concurrent polls (at most ~2 per slot, see above), NOT by the
  // round count: churning would open ~K per round (~900 over 30 rounds). The
  // warm-up curve is timing-dependent, so only the saturated total is asserted.
  assert.ok(sockets <= 2 * K + 4, `empty polls must reuse sockets, got ${sockets} (after 15 rounds: ${warm})`);
});

test("#551 guard: gateway errors do not open new sockets per retry", async () => {
  const gw = await startGateway({ mode: "error" });
  const engine = createRawEngineClient({ baseUrl: gw.url });
  for (let i = 0; i < 20; i++) {
    await assert.rejects(engine.activate({ type: TYPES[0], maxJobsToActivate: 1, requestTimeoutMs: 100, lockMs: 1 }), /HTTP 503/);
  }
  const sockets = gw.sockets();
  await gw.close();
  assert.ok(sockets <= 2, `error responses must keep the connection alive, got ${sockets}`);
});

test("activation pool: an interrupted caller detaches; the next poll adopts the request and gets its batch", async () => {
  let issued = 0;
  let release;
  const pool = createActivationPool({
    issue: () => {
      issued += 1;
      return new Promise((r) => (release = r));
    },
  });
  const ac = new AbortController();
  const first = pool.activate({ type: "t", lockMs: 10_000 }, ac.signal);
  ac.abort();
  await assert.rejects(first, { name: "AbortError" });
  const second = pool.activate({ type: "t", lockMs: 10_000 });
  assert.equal(issued, 1, "adopted, not re-issued");
  release([{ jobKey: "1" }]);
  assert.deepEqual(await second, [{ jobKey: "1" }]);
});

test("activation pool: a detached batch is stashed for the next poll, and dropped once its lock is too old", async () => {
  let t = 0;
  let release;
  const pool = createActivationPool({ now: () => t, issue: () => new Promise((r) => (release = r)) });
  const ac = new AbortController();
  const p = pool.activate({ type: "t", lockMs: 1_000 }, ac.signal);
  ac.abort();
  await assert.rejects(p);
  release([{ jobKey: "1" }]);
  await new Promise((r) => setImmediate(r));
  assert.equal(pool.inFlight(), 0);
  assert.deepEqual(await pool.activate({ type: "t", lockMs: 1_000 }), [{ jobKey: "1" }]);

  const ac2 = new AbortController();
  const p2 = pool.activate({ type: "t", lockMs: 1_000 }, ac2.signal);
  ac2.abort();
  await assert.rejects(p2);
  release([{ jobKey: "2" }]);
  await new Promise((r) => setImmediate(r));
  t = 600; // past half the 1s lock
  const next = pool.activate({ type: "t", lockMs: 1_000 });
  assert.equal(pool.stats().droppedStale, 1);
  await new Promise((r) => setImmediate(r));
  release([]);
  assert.deepEqual(await next, []);
});

test("activation pool: a stale stashed batch is handed to onStale, not silently dropped (issue #797)", async () => {
  let t = 0;
  let release;
  const stale = [];
  const pool = createActivationPool({
    now: () => t,
    issue: () => new Promise((r) => (release = r)),
    onStale: (type, jobs, lockRemainingMs) => stale.push([type, jobs.map((j) => j.jobKey), lockRemainingMs]),
  });
  const ac = new AbortController();
  const p = pool.activate({ type: "feature", lockMs: 1_000 }, ac.signal);
  ac.abort();
  await assert.rejects(p);
  release([{ jobKey: "9" }]);
  await new Promise((r) => setImmediate(r));
  t = 600; // past half the lock, and the type never polled again
  const other = pool.activate({ type: "fix-ci", lockMs: 1_000 });
  assert.deepEqual(stale, [["feature", ["9"], 400]]);
  await new Promise((r) => setImmediate(r)); // the request is issued a microtask later
  release([]);
  await other;
  pool.close();
});

test("activation pool: an adopted or stashed batch is capped at the caller's maxJobsToActivate", async () => {
  let issued = 0;
  let release;
  const pool = createActivationPool({
    issue: () => {
      issued += 1;
      return new Promise((r) => (release = r));
    },
  });
  const jobs = [{ jobKey: "1" }, { jobKey: "2" }, { jobKey: "3" }];
  // Adopted path: issued for 3, adopted by a caller that wants 1.
  const ac = new AbortController();
  const first = pool.activate({ type: "t", lockMs: 10_000, maxJobsToActivate: 3 }, ac.signal);
  ac.abort();
  await assert.rejects(first);
  const second = pool.activate({ type: "t", lockMs: 10_000, maxJobsToActivate: 1 });
  release(jobs);
  assert.deepEqual(await second, [{ jobKey: "1" }]);
  // Stash path: the surplus stays, in order, and is again capped.
  assert.deepEqual(await pool.activate({ type: "t", lockMs: 10_000, maxJobsToActivate: 1 }), [{ jobKey: "2" }]);
  // A race loser that is interrupted gives back only what it was handed.
  const ac2 = new AbortController();
  const third = pool.activate({ type: "t", lockMs: 10_000, maxJobsToActivate: 5 }, ac2.signal);
  assert.deepEqual(await third, [{ jobKey: "3" }]);
  ac2.abort();
  assert.deepEqual(await pool.activate({ type: "t", lockMs: 10_000, maxJobsToActivate: 0 }), []);
  assert.deepEqual(await pool.activate({ type: "t", lockMs: 10_000, maxJobsToActivate: 2 }), [{ jobKey: "3" }]);
  assert.equal(issued, 1);
});

test("activation pool: an already-aborted caller is rejected and leaves the stash for a live poll", async () => {
  let release;
  const pool = createActivationPool({ issue: () => new Promise((r) => (release = r)) });
  const ac = new AbortController();
  const p = pool.activate({ type: "t", lockMs: 10_000 }, ac.signal);
  ac.abort();
  await assert.rejects(p);
  release([{ jobKey: "1" }]);
  await new Promise((r) => setImmediate(r));
  await assert.rejects(pool.activate({ type: "t", lockMs: 10_000 }, AbortSignal.abort()), { name: "AbortError" });
  assert.deepEqual(await pool.activate({ type: "t", lockMs: 10_000 }), [{ jobKey: "1" }]);
});

test("activation pool: race losers that took a stashed batch give it back when interrupted", async () => {
  const releases = {};
  const pool = createActivationPool({ issue: (req) => new Promise((r) => (releases[req.type] = r)) });
  for (const type of ["a", "b"]) {
    const ac = new AbortController();
    const p = pool.activate({ type, lockMs: 10_000 }, ac.signal);
    ac.abort();
    await assert.rejects(p);
    releases[type]([{ jobKey: type }]);
  }
  await new Promise((r) => setImmediate(r));
  // One round: both types resolve from the stash; the race keeps "a" and interrupts "b".
  const acA = new AbortController();
  const acB = new AbortController();
  const [a, b] = await Promise.all([pool.activate({ type: "a", lockMs: 10_000 }, acA.signal), pool.activate({ type: "b", lockMs: 10_000 }, acB.signal)]);
  assert.deepEqual(a, [{ jobKey: "a" }]);
  assert.deepEqual(b, [{ jobKey: "b" }]);
  acB.abort();
  assert.equal(pool.stats().restored, 1);
  assert.deepEqual(await pool.activate({ type: "b", lockMs: 10_000 }), [{ jobKey: "b" }]);
});

test("activation pool: an expired batch is evicted even if its type is never polled again", async () => {
  let t = 0;
  let release;
  const pool = createActivationPool({ now: () => t, issue: () => new Promise((r) => (release = r)) });
  const ac = new AbortController();
  const p = pool.activate({ type: "gone", lockMs: 20 }, ac.signal);
  ac.abort();
  await assert.rejects(p);
  release([{ jobKey: "1" }]);
  await new Promise((r) => setImmediate(r));
  t = 50;
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(pool.stats().droppedStale, 1);
});

test("raw activation: a response body that stalls after the headers is aborted by the budget", async () => {
  const { createRawEngineClient: createSupervisorEngineClient } = await import("./supervisor-engine.mjs");
  const fetchImpl = async (_url, init) => ({
    ok: true,
    status: 200,
    json: () =>
      new Promise((_r, reject) => init.signal.addEventListener("abort", () => reject(Object.assign(new Error("aborted"), { name: "AbortError" })))),
  });
  const engine = createSupervisorEngineClient({ baseUrl: "http://x/v2", fetchImpl, requestTimeoutSlackMs: 10, reuseActivations: false });
  await assert.rejects(engine.activate({ type: "t", maxJobsToActivate: 1, requestTimeoutMs: 10, lockMs: 1000 }), /abort/i);
});

// Answer to the round-3 review: on worker shutdown a DETACHED activation (a race
// loser the pool keeps running) must not keep the process alive. The child holds a
// real long-poll on a gateway that never answers within the deadline, detaches it,
// then closes the client; it must exit on its own well within the 60s abort budget.
test("close() aborts detached pooled activations so the process exits within the deadline", async () => {
  const { spawn } = await import("node:child_process");
  const engineUrl = new URL("./supervisor-engine.mjs", import.meta.url).href;
  const script = `
    import http from "node:http";
    import { createRawEngineClient } from ${JSON.stringify(engineUrl)};
    const held = [];
    const server = http.createServer((req, res) => { held.push(res); req.resume(); });
    server.listen(0, "127.0.0.1", async () => {
      const client = createRawEngineClient({ baseUrl: "http://127.0.0.1:" + server.address().port, worker: "w" });
      const ac = new AbortController();
      const p = client.activate({ type: "t", maxJobsToActivate: 1, lockMs: 1000, requestTimeoutMs: 60000 }, ac.signal).catch(() => {});
      await new Promise((r) => setTimeout(r, 200));
      ac.abort(); // detach: the pooled request keeps running with its 65s budget timer
      await p;
      if (client.activationStats().inFlight !== 1) { console.error("expected a detached in-flight request"); process.exit(3); }
      client.close();
      // Stop accepting connections but leave the held one OPEN: only the client's
      // own cancellation can end it, so the exit deadline verifies close() really aborts.
      server.close();
    });
  `;
  const started = Date.now();
  const child = spawn(process.execPath, ["--input-type=module", "-e", script], { stdio: ["ignore", "ignore", "pipe"] });
  let stderr = "";
  child.stderr.on("data", (c) => (stderr += c));
  const deadlineMs = 10_000;
  const code = await new Promise((resolve) => {
    const t = setTimeout(() => { child.kill("SIGKILL"); resolve("timeout"); }, deadlineMs);
    child.on("exit", (c) => { clearTimeout(t); resolve(c); });
  });
  assert.equal(code, 0, `child did not exit cleanly within ${deadlineMs}ms (code ${code}): ${stderr}`);
  assert.ok(Date.now() - started < deadlineMs);
});

test("pool.close() rejects waiters, aborts issued requests, clears the stash, refuses new activations", async () => {
  const signals = [];
  const pool = createActivationPool({
    issue: (_req, signal) => new Promise((_resolve, reject) => {
      signals.push(signal);
      signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
    }),
  });
  const live = pool.activate({ type: "a", maxJobsToActivate: 1, lockMs: 1000 });
  const ac = new AbortController();
  const detached = pool.activate({ type: "b", maxJobsToActivate: 1, lockMs: 1000 }, ac.signal);
  ac.abort();
  await assert.rejects(detached, { name: "AbortError" });
  await new Promise((r) => setImmediate(r));
  assert.equal(pool.inFlight(), 2);
  pool.close();
  await assert.rejects(live, { name: "AbortError" });
  assert.equal(pool.inFlight(), 0);
  assert.ok(signals.length === 2 && signals.every((s) => s.aborted));
  await assert.rejects(pool.activate({ type: "a", maxJobsToActivate: 1, lockMs: 1000 }), { name: "AbortError" });
});
