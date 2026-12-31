// Issue #814: on a force stop the real `workAgent` gives its job back, waits (bounded) for the engine's
// answer and reports what the engine said.
import '../test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createServer } from 'node:http';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { STOP_GRACE_MS } from '../lib/paths.mjs';
import { WORKER_YIELD_TIMEOUT_MS, yieldJobs } from './worker-lifecycle.mjs';

const pluginUrl = new URL('../c8ctl-plugin.js', import.meta.url).href;
const skip = process.platform === 'win32' && 'POSIX SIGTERM cannot be delivered gracefully on Windows';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function until(fn, what, ms = 30_000) {
  for (const end = Date.now() + ms; Date.now() < end;) { const v = fn(); if (v) return v; await sleep(25); }
  assert.fail(what());
}

/**
 * Run a real worker until its one job's harness is up, SIGTERM it, and wait for its exit.
 * `answer(res)` is the engine's reaction to the yield. `exitAtOnce`: the host process exits as soon as
 * `workAgent` returns, so a request that was not awaited is cut off.
 */
async function forceStop(t, { answer, exitAtOnce = false }) {
  const home = mkdtempSync(join(tmpdir(), 'nano-yield-'));
  const seen = { out: '', yields: [], exit: null };
  let offered = false;
  const server = createServer((req, res) => {
    let sent = '';
    req.on('data', (d) => { sent += d; });
    req.on('end', () => {
      if (req.url.endsWith('/jobs/activation')) {
        const jobs = offered ? [] : [{
          jobKey: '9001', type: JSON.parse(sent).type, processInstanceKey: '1', elementInstanceKey: '2', elementId: 'task', processDefinitionKey: '3',
          bpmnProcessId: 'p', processDefinitionVersion: 1, retries: 3, deadline: Date.now() + 600_000, worker: 'w', tenantId: '<default>',
          customHeaders: {}, variables: { prompt: 'hello' },
        }];
        offered = true;
        setTimeout(() => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ jobs })); }, jobs.length ? 0 : 200);
        return;
      }
      if (req.url.endsWith('/jobs/9001/failure')) {
        const call = { body: JSON.parse(sent), at: Date.now(), answered: false, closedAt: 0 };
        seen.yields.push(call);
        res.on('finish', () => { call.answered = true; });
        res.on('close', () => { call.closedAt = Date.now(); });
        answer(res);
        return;
      }
      res.writeHead(204); res.end();
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', () => r()));

  const ready = join(home, 'ready');
  writeFileSync(join(home, 'harness.sh'), `#!/bin/sh\ncat >/dev/null\n: > "${ready}"\nexec sleep 60\n`, { mode: 0o755 });
  writeFileSync(join(home, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: join(home, 'harness.sh'), model: '', capabilities: [] } },
  }));
  writeFileSync(join(home, 'driver.mjs'), `
const log = (...a) => console.log(...a);
const noAuth = async () => ({});
globalThis.c8ctl = {
  createClient: () => ({ getConfig: () => ({ restAddress: 'http://127.0.0.1:${server.address().port}/v2' }), getAuthHeaders: noAuth }),
  getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
};
const mod = await import(${JSON.stringify(pluginUrl)});
await mod.workAgent({ positional: ['faker'] }, {});
if (${exitAtOnce}) process.exit(0);
`);
  // Nothing inherited from a worker this test may itself run under.
  const inherited = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(NANO_|AGENT_|NODE_OPTIONS$|NODE_TEST_CONTEXT$|CAMUNDA_|ZEEBE_)/.test(k)));
  const child = spawn(process.execPath, [join(home, 'driver.mjs')], {
    env: { ...inherited, C8CTL_NANO_HOME: home, NANO_AGENTIC: 'off', NANO_SECRET_PREFLIGHT: 'off', NANO_MIN_FREE_MB: '0' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const exited = new Promise((r) => child.on('close', (code, signal) => { seen.exit = { code, signal, at: Date.now() }; r(); }));
  child.stdout.on('data', (d) => { seen.out += d; });
  child.stderr.on('data', (d) => { seen.out += d; });
  t.after(async () => {
    child.kill('SIGKILL'); await exited;
    server.closeAllConnections(); server.close();
    spawnSync('chmod', ['-R', 'u+rwx', home]); // the engine-guard copies are read-only
    rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  });

  await until(() => existsSync(ready) || seen.exit, () => `the harness never started:\n${seen.out}`, 70_000);
  assert.equal(seen.exit, null, seen.out);
  child.kill('SIGTERM');
  await until(() => seen.exit, () => `the worker never exited:\n${seen.out}`);
  assert.equal(seen.exit.code, 0, seen.out);
  assert.equal(seen.yields.length, 1, `the job is given back once:\n${seen.out}`);
  assert.equal(seen.yields[0].body.retries, 3, 'without using a retry');
  assert.doesNotMatch(seen.out, /Not a valid effect/);
  return seen;
}

test('a force-stopped worker waits for the engine to accept the yield (#814)', { skip, timeout: 115_000 }, async (t) => {
  const seen = await forceStop(t, { exitAtOnce: true, answer: (res) => setTimeout(() => { res.writeHead(204); res.end(); }, 1_000) });
  assert.equal(seen.yields[0].answered, true, `the worker exited before the answer:\n${seen.out}`);
  assert.ok(seen.exit.at - seen.yields[0].at >= 900, 'the worker outlived the slow answer');
  assert.match(seen.out, /yielded job 9001 for immediate retry/);
  assert.doesNotMatch(seen.out, /could not yield|not confirmed/);
});

test('a yield the engine refuses is reported (#814)', { skip, timeout: 115_000 }, async (t) => {
  const seen = await forceStop(t, { exitAtOnce: true, answer: (res) => { res.writeHead(409, { 'content-type': 'application/json' }); res.end('{"title":"CONFLICT"}'); } });
  assert.match(seen.out, /could not yield job 9001 \(.*409/);
  assert.doesNotMatch(seen.out, /yielded job 9001/);
});

test('an engine that never answers the yield cannot hold up the exit (#814)', { skip, timeout: 115_000 }, async (t) => {
  const seen = await forceStop(t, { answer: () => {} });
  const [call] = seen.yields;
  assert.match(seen.out, new RegExp(`yield of job 9001 not confirmed \\(no answer from the engine within ${WORKER_YIELD_TIMEOUT_MS}ms\\)`));
  assert.doesNotMatch(seen.out, /yielded job 9001/);
  // Cancelled at the bound, well before the request's own 15s timeout, and the process ends by itself.
  assert.ok(call.closedAt && call.closedAt - call.at < 12_000, `the request was cancelled after ${call.closedAt - call.at}ms`);
  assert.ok(seen.exit.at - call.at < 14_000, `the worker exited ${seen.exit.at - call.at}ms after the yield`);
});

test('yieldJobs shares one deadline between jobs and one bad yield does not affect the others (#814)', async () => {
  const lines = [];
  const log = (m) => lines.push(m);
  const signals = {};
  const t0 = Date.now();
  await yieldJobs([{ jobKey: 'a' }, { jobKey: 'b' }, { jobKey: 'c' }, { jobKey: 'd' }], (job, signal) => {
    signals[job.jobKey] = signal;
    if (job.jobKey === 'c') throw new Error('boom');
    return job.jobKey === 'd' ? Promise.resolve() : new Promise(() => {});
  }, { logger: { info: log, warn: log }, timeoutMs: 300 });
  assert.ok(Date.now() - t0 < 590, 'the waits run in parallel');
  assert.deepEqual(Object.fromEntries(Object.entries(signals).map(([k, s]) => [k, s.aborted])), { a: true, b: true, c: false, d: false });
  assert.match(lines.join('\n'), /could not yield job c \(boom\)/);
  assert.match(lines.join('\n'), /yielded job d for immediate retry/);
  assert.equal(lines.filter((l) => /not confirmed/.test(l)).length, 2);
  assert.ok(WORKER_YIELD_TIMEOUT_MS < STOP_GRACE_MS, 'the wait fits before the supervisor\'s SIGKILL');
});
