// Issue #637: a forced worker exit against a REAL PTY harness. The real `workAgent` runs in its own
// process, takes one job from a fake engine and starts the harness through node-pty. The harness has a
// descendant in its own process group and one in a session of its own (cwd in the run dir), which only
// the orphan sweep reaches (/proc on Linux, lsof on macOS). All of them ignore SIGTERM and SIGHUP, so
// only the SIGKILLs of the worker's exit path can end them.
//
// The runtime has no known way left to hang its own interrupt (#328), so the stuck cases inject that one
// fault: the real interrupt runs (and aborts the job), but never reports that it completed.
//
// Every signal the worker sends goes through a recorder that lets it reach the fixtures only: a signal
// for any other process is recorded and refused, so a bug here fails the test instead of hitting the host.
//
// Opt-in: NANO_PTY_IT=1 (CI sets it on Linux and macOS). Then nothing skips: no usable PTY is a failure.
import '../test-support/hermetic-service.mjs';
import { alive, waitDead } from '../test-support/wait-dead.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createServer } from 'node:http';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const skip = process.env.NANO_PTY_IT === '1' ? false : 'set NANO_PTY_IT=1 to run against a real PTY';
const pluginUrl = new URL('../c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const read = (file) => { try { return readFileSync(file, 'utf8'); } catch { return ''; } };
const readLines = (file) => read(file).split('\n').filter(Boolean);

async function until(fn, what, ms = 30_000) {
  for (const end = Date.now() + ms; Date.now() < end;) { const v = fn(); if (v) return v; await sleep(50); }
  assert.fail(what());
}

// Ignores (and records) every signal it can catch. It ends by itself once the test's home is removed,
// or after a hard lifetime far beyond the test's timeout, so no cleanup has to signal a recorded pid.
const idleSource = (home) => `
const fs = require('node:fs');
const [name] = process.argv.slice(2);
for (const s of ['SIGTERM', 'SIGHUP', 'SIGINT', 'SIGQUIT', 'SIGUSR1', 'SIGUSR2']) {
  process.on(s, () => { try { fs.appendFileSync(${JSON.stringify(home)} + '/signals-' + name, s + '\\n'); } catch {} });
}
setInterval(() => { if (!fs.existsSync(${JSON.stringify(home)})) process.exit(0); }, 200);
setTimeout(() => process.exit(0), 180000);
`;

const harnessSource = (home) => `${idleSource(home)}
const { spawn } = require('node:child_process');
const start = (name, detached) => new Promise((resolve) => {
  const c = spawn(process.execPath, [${JSON.stringify(join(home, 'descendant.cjs'))}, name], { detached, stdio: ['ignore', 'pipe', 'ignore'] });
  c.stdout.once('data', () => resolve(c.pid)); // its signal handlers are installed
});
process.stdin.resume();
(async () => {
  const pids = { harness: process.pid, inGroup: await start('inGroup', false), ownSession: await start('ownSession', true) };
  // The PTY child leads the group. Linux may put several wrappers between it and this process, so read the
  // group id there; elsewhere it is this process or the shell that started it.
  const leader = process.platform === 'linux'
    ? Number(fs.readFileSync('/proc/self/stat', 'utf8').split(') ').pop().split(' ')[2])
    : [process.pid, process.ppid].find((p) => { try { process.kill(-p, 0); return true; } catch { return false; } });
  const info = { pids, leader, cwd: process.cwd(), tty: Boolean(process.stdin.isTTY && process.stdout.isTTY) };
  fs.writeFileSync(${JSON.stringify(join(home, 'ready.tmp'))}, JSON.stringify(info));
  fs.renameSync(${JSON.stringify(join(home, 'ready.tmp'))}, ${JSON.stringify(join(home, 'ready.json'))});
})();
`;

// Module hook: the supervisor runtime, except that Fiber.interrupt never completes.
const stuckInterruptHook = `
export async function load(url, context, next) {
  if (!url.endsWith('/supervisor.dist.js')) return next(url, context);
  const real = JSON.stringify(url + '?real');
  return { format: 'module', shortCircuit: true, source:
    'export * from ' + real + '; import { Effect, Fiber as RealFiber } from ' + real + ';' +
    'export const Fiber = { ...RealFiber, interrupt: (fiber) => Effect.andThen(RealFiber.interrupt(fiber), Effect.never) };' };
}
`;

// `pauseSweep`: the worker stops inside the exit sweep, just before the SIGKILL of the descendant only that
// sweep reaches, until the test releases it (or a deadline passes, so an aborted test cannot wedge it).
const driverSource = (home, port, { stuck, pauseSweep }) => `
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { register } from 'node:module';
if (${stuck}) register(${JSON.stringify(`data:text/javascript,${encodeURIComponent(stuckInterruptHook)}`)});
const realKill = process.kill.bind(process);
process.kill = (pid, sig) => {
  if (sig === 0) return realKill(pid, 0);
  let ours = [], swept;
  try { const { pids, leader } = JSON.parse(readFileSync(${JSON.stringify(join(home, 'ready.json'))}, 'utf8')); ours = [...Object.values(pids), leader, -leader]; swept = pids.ownSession; } catch { /* no fixture yet */ }
  const allowed = ours.includes(pid);
  appendFileSync(${JSON.stringify(join(home, 'kills'))}, JSON.stringify({ pid, sig: sig ?? 'SIGTERM', allowed }) + '\\n');
  if (!allowed) throw Object.assign(new Error('refused: not a fixture'), { code: 'ESRCH' });
  if (${pauseSweep} && pid === swept && sig === 'SIGKILL' && !existsSync(${JSON.stringify(join(home, 'sweeping'))})) {
    writeFileSync(${JSON.stringify(join(home, 'sweeping'))}, '');
    const cell = new Int32Array(new SharedArrayBuffer(4));
    for (const end = Date.now() + 30_000; Date.now() < end && !existsSync(${JSON.stringify(join(home, 'release'))});) Atomics.wait(cell, 0, 0, 20);
  }
  return realKill(pid, sig);
};
const log = (...a) => console.log(...a);
globalThis.c8ctl = {
  createClient: () => ({ getConfig: () => ({ restAddress: 'http://127.0.0.1:${port}/v2' }), getAuthHeaders: async () => ({}) }),
  getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
};
const mod = await import(${JSON.stringify(pluginUrl)});
await mod.workAgent({ positional: ['faker'] }, {});
`;

/** The worker's environment without anything inherited from a worker this test may itself run under. */
function workerEnv(home, extra) {
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(NANO_|AGENT_|NODE_OPTIONS$|NODE_TEST_CONTEXT$|CAMUNDA_|ZEEBE_)/.test(k)));
  return { ...env, C8CTL_NANO_HOME: home, NANO_AGENTIC: 'off', NANO_SECRET_PREFLIGHT: 'off', NANO_MIN_FREE_MB: '0', ...extra };
}

/**
 * A real worker whose one job is running on a PTY, plus a bystander the worker must leave alone.
 * `stuck`: the runtime interrupt never completes, so a force abort cannot finish.
 * `pauseSweep`: the exit sweep waits for `releaseSweep()` once it is under way (`sweeping()`).
 */
async function startJob(t, { stuck = false, pauseSweep = false, env = {} } = {}) {
  const home = realpathSync(mkdtempSync(join(tmpdir(), 'nano-pty-it-')));
  const seen = { out: '', failures: [], offered: false };
  const children = [];
  const server = createServer((req, res) => {
    let sent = '';
    req.on('data', (d) => { sent += d; });
    req.on('end', () => {
      if (req.url.endsWith('/jobs/activation')) {
        const jobs = seen.offered ? [] : [{
          jobKey: '9001', type: JSON.parse(sent).type, processInstanceKey: '1', elementInstanceKey: '2', elementId: 'task', processDefinitionKey: '3',
          bpmnProcessId: 'p', processDefinitionVersion: 1, retries: 3, deadline: Date.now() + 600_000, worker: 'w', tenantId: '<default>',
          customHeaders: {}, variables: { prompt: 'hello' },
        }];
        seen.offered = true;
        setTimeout(() => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ jobs })); }, jobs.length ? 0 : 200);
        return;
      }
      if (req.url.endsWith('/jobs/9001/failure')) seen.failures.push(JSON.parse(sent));
      res.writeHead(204); res.end();
    });
  });
  const run = (args, opts) => {
    const child = spawn(process.execPath, args, opts);
    const exited = new Promise((r) => child.on('exit', (code, signal) => r({ code, signal })));
    children.push({ child, exited });
    return { child, exited };
  };
  t.after(async () => {
    for (const { child, exited } of children) { child.kill('SIGKILL'); await exited; } // our own children only
    server.closeAllConnections(); server.close();
    spawnSync('chmod', ['-R', 'u+rwx', home]); // the engine-guard copies are read-only
    rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); // ends any surviving fixture
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', () => r()));

  writeFileSync(join(home, 'descendant.cjs'), `${idleSource(home)}\nprocess.stdout.write('armed');\n`);
  writeFileSync(join(home, 'harness.cjs'), harnessSource(home));
  writeFileSync(join(home, 'harness.sh'), `#!/bin/sh\nexec "${process.execPath}" "${join(home, 'harness.cjs')}" harness\n`, { mode: 0o755 });
  writeFileSync(join(home, 'driver.mjs'), driverSource(home, server.address().port, { stuck, pauseSweep }));
  writeFileSync(join(home, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: join(home, 'harness.sh'), model: '', capabilities: [], terminal: 'pty' } },
  }));

  const worker = run([join(home, 'driver.mjs')], { env: workerEnv(home, env), stdio: ['ignore', 'pipe', 'pipe'] });
  worker.child.stdout.on('data', (d) => { seen.out += d; });
  worker.child.stderr.on('data', (d) => { seen.out += d; });
  await until(() => existsSync(join(home, 'ready.json')) || seen.failures.length, () => `the harness never started:\n${seen.out}`);
  assert.ok(existsSync(join(home, 'ready.json')), `the job failed before its harness ran: ${JSON.stringify(seen.failures)}\n${seen.out}`);
  const job = JSON.parse(read(join(home, 'ready.json')));
  assert.equal(job.tty, true, 'the harness runs on a real terminal, not the pipe fallback');
  assert.ok(job.leader, 'the harness is in the PTY child\'s process group');
  for (const [name, pid] of Object.entries(job.pids)) assert.ok(alive(pid), `${name} runs`);

  // Same user, own session, and a cwd that only shares the run dir's name as a prefix.
  const beside = `${job.cwd}-beside`;
  mkdirSync(beside);
  const bystander = run([join(home, 'descendant.cjs'), 'bystander'], { cwd: beside, detached: true, stdio: ['ignore', 'pipe', 'ignore'] });
  await new Promise((r) => bystander.child.stdout.once('data', r));

  return {
    seen, job, worker,
    sweeping: () => existsSync(join(home, 'sweeping')),
    releaseSweep: () => writeFileSync(join(home, 'release'), ''),
    async assertNothingLeft() {
      const context = () => `\nsignals sent: ${read(join(home, 'kills'))}\nworker output:\n${seen.out}`;
      let timer;
      const exit = await Promise.race([worker.exited, new Promise((r) => { timer = setTimeout(r, 30_000); })]);
      clearTimeout(timer);
      assert.ok(exit, `the worker never exited${context()}`);
      assert.deepEqual(exit, { code: 0, signal: null }, context());
      for (const [name, pid] of Object.entries(job.pids)) assert.ok(await waitDead(pid), `${name} (${pid}) outlived the worker${context()}`);

      // The exit path ended them: the group kill for the PTY group, the cwd sweep for the other session.
      assert.match(seen.out, new RegExp(`killed 1 harness process group\\(s\\) still running at exit: ${job.leader}\\b`));
      assert.match(seen.out, new RegExp(`killed orphan pid ${job.pids.ownSession} left in run dir at exit`));
      const kills = readLines(join(home, 'kills')).map((l) => JSON.parse(l));
      assert.ok(kills.some((k) => k.pid === -job.leader && k.sig === 'SIGKILL'), context());
      assert.ok(kills.some((k) => k.pid === job.pids.ownSession && k.sig === 'SIGKILL'), context());

      assert.deepEqual(kills.filter((k) => !k.allowed), [], `the worker signalled a process it does not own${context()}`);
      assert.ok(alive(bystander.child.pid), 'the bystander is still running');
      assert.deepEqual(readLines(join(home, 'signals-bystander')), [], 'the bystander got no signal');
    },
  };
}

test('a second SIGTERM during a stuck force abort leaves no PTY descendant and signals nothing else (#637)', { skip, timeout: 90_000 }, async (t) => {
  const { seen, worker, assertNothingLeft } = await startJob(t, { stuck: true });
  worker.child.kill('SIGTERM');
  await until(() => /Received SIGTERM — aborting/.test(seen.out), () => `the abort never started:\n${seen.out}`);
  worker.child.kill('SIGTERM');
  await assertNothingLeft();
  assert.match(seen.out, /Received SIGTERM during a stuck force abort — exiting now/);
});

test('a stuck force abort that hits its teardown deadline leaves no PTY descendant and signals nothing else (#637)', { skip, timeout: 90_000 }, async (t) => {
  const { seen, worker, assertNothingLeft } = await startJob(t, { stuck: true, env: { NANO_WORKER_TEARDOWN_TIMEOUT_MS: '500' } });
  worker.child.kill('SIGTERM');
  await assertNothingLeft();
  assert.match(seen.out, /force abort: runtime interrupt did not complete within 500ms/);
  assert.equal(seen.failures.length, 1, 'the job is given back once');
  assert.equal(seen.failures[0].retries, 3, 'without using a retry');
  assert.match(seen.out, /yielded job 9001 for immediate retry/);
});

test('a SIGTERM that lands during the exit sweep does not cut it short (#637)', { skip, timeout: 90_000 }, async (t) => {
  const { seen, worker, sweeping, releaseSweep, assertNothingLeft } = await startJob(t, { pauseSweep: true });
  worker.child.kill('SIGTERM');
  await until(sweeping, () => `the exit sweep never reached the descendant in its own session:\n${seen.out}`);
  assert.equal(worker.child.exitCode ?? worker.child.signalCode, null, 'the worker is still in its sweep');
  assert.ok(worker.child.kill('SIGTERM'), 'the second signal is sent while the sweep is paused');
  await sleep(200); // without a handler the signal ends the worker here, before the paused SIGKILL
  releaseSweep();
  await assertNothingLeft();
});
