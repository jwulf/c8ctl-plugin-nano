import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { createSleepGuard } from './sleep-guard.mjs';

function fakeSpawn() {
  const calls = [];
  const spawn = (cmd, args) => {
    const c = new EventEmitter();
    c.pid = 1000 + calls.length; c.killed = false;
    c.kill = () => { c.killed = true; c.emit('exit', null, 'SIGTERM'); };
    c.unref = () => {};
    calls.push({ cmd, args, child: c });
    return c;
  };
  return { spawn, calls };
}

test('takes the assertion on the first job and releases on the last', () => {
  const { spawn, calls } = fakeSpawn();
  const logs = [];
  const g = createSleepGuard({ platform: 'darwin', env: {}, pid: 42, spawn, log: (m) => logs.push(m) });
  g.sync(1);
  assert.deepEqual(calls.map((c) => [c.cmd, c.args]), [['/usr/bin/caffeinate', ['-i', '-w', '42']]]);
  g.sync(2); g.sync(1);
  assert.equal(calls.length, 1);
  assert.equal(g.held, true);
  g.sync(0);
  assert.equal(calls[0].child.killed, true);
  assert.equal(g.held, false);
  assert.ok(logs.some((l) => /taken/.test(l)) && logs.some((l) => /released/.test(l)));
  g.release();
});

test('released on shutdown and after an aborted job', () => {
  const { spawn, calls } = fakeSpawn();
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn });
  g.sync(1);
  g.release('shutdown');
  assert.equal(calls[0].child.killed, true);
  g.sync(1); // a job aborted mid-run still ends through sync(0)
  g.sync(0);
  assert.equal(calls[1].child.killed, true);
  assert.equal(g.held, false);
});

function fakeTimers() {
  const timers = [];
  return {
    timers,
    setTimer: (fn, ms) => { const t = { fn, ms, cleared: false }; timers.push(t); return t; },
    clearTimer: (t) => { t.cleared = true; },
  };
}

test('a caffeinate that exits mid-job is retried with backoff', () => {
  const { spawn, calls } = fakeSpawn();
  const ft = fakeTimers();
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn, ...ft, retryBaseMs: 10 });
  g.sync(1);
  calls[0].child.emit('exit', 0);
  assert.equal(g.held, false);
  assert.equal(ft.timers.length, 1);
  assert.equal(ft.timers[0].ms, 10);
  ft.timers[0].fn();
  assert.equal(calls.length, 2);
  assert.equal(g.held, true);
  calls[1].child.emit('exit', 0);
  assert.equal(ft.timers[1].ms, 20);
  g.sync(0); // idle cancels the pending retry
  assert.equal(ft.timers[1].cleared, true);
  assert.equal(g.retryPending, false);
  g.release();
});

test('shutdown cancels a pending retry', () => {
  const { spawn, calls } = fakeSpawn();
  const ft = fakeTimers();
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn, ...ft });
  g.sync(1);
  calls[0].child.emit('exit', 0);
  g.release();
  assert.equal(ft.timers[0].cleared, true);
});

test('a child with no pid (failed to start) is not logged as taken and is retried', () => {
  const ft = fakeTimers();
  const logs = [];
  let n = 0;
  const spawn = () => { n += 1; const c = new EventEmitter(); c.pid = undefined; c.kill = () => {}; return c; };
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn, ...ft, log: (m) => logs.push(m) });
  g.sync(1);
  assert.equal(g.held, false);
  assert.ok(!logs.some((l) => /taken/.test(l)));
  assert.equal(ft.timers.length, 1);
  g.sync(1); // no duplicate spawn while a retry is pending
  assert.equal(n, 1);
  g.release();
});

test('no-op on Linux and when disabled', () => {
  const { spawn, calls } = fakeSpawn();
  createSleepGuard({ platform: 'linux', env: {}, spawn }).sync(3);
  createSleepGuard({ platform: 'darwin', env: { NANO_SLEEP_GUARD: 'off' }, spawn }).sync(3);
  assert.equal(calls.length, 0);
});

test('NANO_SLEEP_GUARD reaches the LaunchAgent plist (#735)', async () => {
  const { supervisorServiceEnv } = await import('../supervisor/js/lifecycle.mjs');
  const { buildLaunchAgentPlist } = await import('../supervisor/js/service.mjs');
  const env = supervisorServiceEnv({ PATH: '/bin', NANO_SLEEP_GUARD: 'off' });
  assert.equal(env.NANO_SLEEP_GUARD, 'off');
  assert.match(buildLaunchAgentPlist({ label: 'l', exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' }), /<key>NANO_SLEEP_GUARD<\/key>\s*<string>off<\/string>/);
});

test('dispose releases, cancels the retry and blocks re-arming by later sync()', () => {
  const { spawn, calls } = fakeSpawn();
  const timers = [];
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn, setTimer: (fn) => { const t = { fn }; timers.push(t); return t; }, clearTimer: (t) => { t.cleared = true; } });
  g.sync(1);
  calls[0].child.emit('exit', 0, null); // lost mid-job: retry scheduled
  assert.equal(g.retryPending, true);
  g.dispose();
  assert.equal(g.retryPending, false);
  assert.equal(timers[0].cleared, true);
  g.sync(3);
  timers[0].fn();
  assert.equal(calls.length, 1);
  assert.equal(g.held, false);
});

test('dispose kills a held assertion and removes the exit listener', () => {
  const { spawn, calls } = fakeSpawn();
  const before = process.listenerCount('exit');
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn });
  g.sync(1);
  assert.equal(process.listenerCount('exit'), before + 1);
  g.dispose();
  assert.equal(calls[0].child.killed, true);
  assert.equal(process.listenerCount('exit'), before);
  g.sync(1);
  assert.equal(calls.length, 1);
});

// #736 review: the count follows the WHOLE runner activation (retries inside it
// never drop it) and is released exactly once on settle or abort.
test('trackActivation holds until the runner promise settles, passing rejections through', async () => {
  const { trackActivation } = await import('./sleep-guard.mjs');
  let n = 0; let rej;
  const p = trackActivation(new Promise((_, r) => { rej = r; }), new AbortController().signal, (d) => { n += d; });
  assert.equal(n, 1);
  await new Promise((r) => setTimeout(r, 5));
  assert.equal(n, 1);
  const boom = new Error('boom'); rej(boom);
  await assert.rejects(p, (e) => e === boom);
  assert.equal(n, 0);
});

test('trackActivation releases on abort, exactly once', async () => {
  const { trackActivation } = await import('./sleep-guard.mjs');
  let n = 0; let res; const ac = new AbortController();
  const p = trackActivation(new Promise((r) => { res = r; }), ac.signal, (d) => { n += d; });
  assert.equal(n, 1);
  ac.abort();
  assert.equal(n, 0);
  res('late');
  assert.equal(await p, 'late');
  assert.equal(n, 0);
  const pre = new AbortController(); pre.abort();
  await trackActivation(Promise.resolve(1), pre.signal, (d) => { n += d; });
  assert.equal(n, 0);
});

test('work-command tracks the whole runner activation', async () => {
  const { readFile } = await import('node:fs/promises');
  const src = await readFile(new URL('./work-command.mjs', import.meta.url), 'utf8');
  assert.match(src, /run: \(job, abortSignal\) => holdActivation\(\(\) => runActivation\(job, abortSignal\), abortSignal\)/);
});

test('trackActivation takes the count before a callback runner starts, and releases on a sync throw', async () => {
  const { trackActivation } = await import('./sleep-guard.mjs');
  let n = 0; let seen = -1;
  const v = await trackActivation(() => { seen = n; return Promise.resolve(7); }, new AbortController().signal, (d) => { n += d; });
  assert.equal(seen, 1); assert.equal(v, 7); assert.equal(n, 0);
  const boom = new Error('sync');
  await assert.rejects(trackActivation(() => { throw boom; }, null, (d) => { n += d; }), (e) => e === boom);
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(n, 0);
});

test('#739: the assertion lingers after the last job, is reused by the next, and shutdown releases at once', () => {
  const { spawn, calls } = fakeSpawn();
  const timers = [];
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn, lingerMs: 30_000,
    setTimer: (fn, ms) => { const t = { fn, ms, cleared: false }; timers.push(t); return t; },
    clearTimer: (t) => { t.cleared = true; } });
  g.sync(1); g.sync(0);
  assert.equal(g.held, true); assert.equal(g.lingering, true); assert.equal(timers[0].ms, 30_000);
  g.sync(1); // next job reuses the same caffeinate
  assert.equal(calls.length, 1); assert.equal(timers[0].cleared, true); assert.equal(g.lingering, false);
  g.sync(0);
  timers[1].fn();
  assert.equal(g.held, false); assert.equal(calls[0].child.killed, true);
  g.sync(1); g.sync(0);
  g.release('shutdown');
  assert.equal(g.held, false); assert.equal(g.lingering, false);
});

// #737: the assertion stays held while the job's settlement (completeJob) is still
// pending, and is released only once settlement resolves. Mirrors the work-command
// wiring: holdActivation(() => runActivation(...)) where runActivation awaits settleJob.
test('#737: the guard is held until job settlement finishes', async () => {
  const { trackActivation } = await import('./sleep-guard.mjs');
  const { spawn, calls } = fakeSpawn();
  const g = createSleepGuard({ platform: 'darwin', env: {}, pid: 42, spawn, lingerMs: 0 });
  let held = 0;
  const holdActivation = (p, signal) => trackActivation(p, signal, (d) => { held += d; g.sync(held); });
  let resolveSettle; let settleCalled = false; let ended = false;
  const settleJob = { complete: () => { settleCalled = true; return new Promise((r) => { resolveSettle = r; }); } };
  const runActivation = async () => {
    try { return await settleJob.complete(); } finally { ended = true; }
  };
  const p = holdActivation(() => runActivation(), new AbortController().signal);
  await new Promise((r) => setTimeout(r, 5));
  assert.equal(settleCalled, true);
  assert.equal(ended, false);
  assert.equal(g.held, true, 'held while settlement is pending');
  assert.equal(calls[0].child.killed, false);
  resolveSettle('ok');
  assert.equal(await p, 'ok');
  assert.equal(ended, true);
  assert.equal(g.held, false, 'released once settlement resolves');
  assert.equal(calls[0].child.killed, true);
  g.dispose?.('test');
});

test('#737: work-command awaits settlement inside the tracked activation', async () => {
  const { readFile } = await import('node:fs/promises');
  const src = await readFile(new URL('./work-command.mjs', import.meta.url), 'utf8');
  const start = src.indexOf('async function runActivation(job, abortSignal)');
  assert.ok(start > 0);
  const end = src.indexOf('recordJobEnd(job);', start);
  assert.ok(end > start, 'recordJobEnd runs at the end of runActivation');
  const body = src.slice(start, end);
  // Every settlement call in the activation is awaited or returned, so the runner
  // promise (which holdActivation tracks) adopts it; a fire-and-forget settle would
  // let the activation, and with it the guard, end before settlement.
  const settles = body.match(/[^\n]*\bsettle(?:Job\.(?:complete|fail)|RunError)\(/g) ?? [];
  assert.ok(settles.length > 0);
  for (const line of settles) assert.match(line, /\b(await|return)\s+settle|=>|function /, line);
});
