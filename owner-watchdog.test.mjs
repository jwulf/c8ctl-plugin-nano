// Owner watchdog (issue https://github.com/jwulf/c8ctl-plugin-nano/issues/292).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { platform } from 'node:os';
import {
  isZombie, OWNER_PID_ENV, armOwnerWatchdog, parseOwnerPid, probeProcess, runOwnerWatch, ownerWatchdogSupported,
} from './lib/owner-watchdog.mjs';

const supported = ownerWatchdogSupported();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// A zombie (exited, not yet reaped by a non-reaping PID 1) counts as exited, as in probeProcess.
const alive = (pid) => { try { process.kill(pid, 0); } catch (e) { if (e.code !== 'EPERM') return false; } return !isZombie(pid); };

test('parseOwnerPid accepts pids only', () => {
  assert.equal(parseOwnerPid('1234'), 1234);
  assert.equal(parseOwnerPid(undefined), null);
  assert.equal(parseOwnerPid(''), null);
  assert.equal(parseOwnerPid('abc'), null);
  assert.equal(parseOwnerPid('-5'), null);
  assert.equal(parseOwnerPid('1'), null);
});

test('arm is a no-op without the variable or on unsupported platforms', () => {
  let spawned = 0;
  const spawnFn = () => { spawned++; return { pid: 1, unref() {}, on() {} }; };
  assert.equal(armOwnerWatchdog({ env: {}, spawnFn, readToken: () => 'lx:1' }), null);
  assert.equal(armOwnerWatchdog({ env: { [OWNER_PID_ENV]: '999' }, platform: 'win32', spawnFn, readToken: () => 'lx:1' }), null);
  assert.equal(spawned, 0);
});

test('arm spawns a detached watcher in its own process group', () => {
  let opts = null;
  const spawnFn = (_e, _a, o) => { opts = o; return { pid: 42, unref() {}, on() {} }; };
  const pid = armOwnerWatchdog({ env: { [OWNER_PID_ENV]: '999' }, targetPid: 1000, platform: 'linux', spawnFn, kill: () => true, pause: () => {}, readToken: (p) => `lx:${p}` });
  assert.equal(pid, 42);
  assert.equal(opts.detached, true);
});

test('probe is three-way: gone, changed, unreadable', () => {
  const esrch = () => { const e = new Error('x'); e.code = 'ESRCH'; throw e; };
  assert.equal(probeProcess(5, 'lx:1', { kill: esrch }), 'gone');
  assert.equal(probeProcess(5, 'lx:1', { kill: () => {}, zombie: () => false, readToken: () => 'lx:2' }), 'changed');
  assert.equal(probeProcess(5, 'lx:1', { kill: () => {}, zombie: () => false, readToken: () => null }), 'unreadable');
  assert.equal(probeProcess(5, 'lx:1', { kill: () => {}, zombie: () => false, readToken: () => { throw new Error('io'); } }), 'unreadable');
  assert.equal(probeProcess(5, 'lx:1', { kill: () => {}, zombie: () => true }), 'gone');
  assert.equal(probeProcess(5, 'lx:1', { kill: () => {}, zombie: () => false, readToken: () => 'lx:1' }), 'alive');
});

test('watch: unreadable self re-check retries instead of failing open', async () => {
  const seq = { owner: ['alive', 'gone'], target: ['alive', 'alive', 'unreadable', 'unreadable', 'alive'] };
  const kills = [];
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2, probe: (pid) => (pid === 1 ? seq.owner : seq.target).shift() ?? 'alive',
    kill: (pid, sig) => kills.push([pid, sig]), sleep: async () => {}, maxIterations: 50, graceMs: 0, secondGraceMs: 0,
  });
  assert.equal(r, 'reaped');
  assert.deepEqual(kills, [[2, 'SIGTERM'], [2, 'SIGTERM'], [2, 'SIGKILL']]);
});

test('watch: unreadable owner keeps monitoring; recycled target is never signalled', async () => {
  const kills = [];
  let n = 0;
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2,
    probe: (pid) => (pid === 1 ? 'unreadable' : (++n > 5 ? 'changed' : 'alive')),
    kill: (pid) => kills.push(pid), sleep: async () => {}, maxIterations: 50,
  });
  assert.equal(r, 'target-exited');
  assert.deepEqual(kills, []);
});

test('watch: owner recycled → target reaped; target gone first → no signal', async () => {
  const kills = [];
  assert.equal(await runOwnerWatch({ ownerPid: 1, targetPid: 2, probe: (p) => (p === 1 ? 'changed' : 'alive'), kill: (p) => kills.push(p), sleep: async () => {}, graceMs: 0, secondGraceMs: 0 }), 'reaped');
  assert.equal(await runOwnerWatch({ ownerPid: 1, targetPid: 2, probe: (p) => (p === 1 ? 'gone' : 'gone'), kill: (p) => kills.push(p), sleep: async () => {} }), 'target-exited');
  assert.deepEqual(kills, [2, 2, 2]);
});

test('daemon and worker entrypoints arm the owner watchdog', () => {
  assert.match(readFileSync(new URL('./supervisor/js/daemon.mjs', import.meta.url), 'utf8'), /armOwnerWatchdog\(\)/);
  assert.match(readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8'), /armOwnerWatchdog\(\)/);
});

// Real processes: an owner, and a target (stand-in for the daemon) that arms the
// SAME watchdog with the owner's pid in its env. SIGKILL the owner (no unwind);
// the target must die. Gated to the platforms where the watcher is real.
test('SIGKILLed owner → target reaped within the same run', { skip: !supported, timeout: 30_000 }, async (t) => {
  const owner = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1e6)'], { stdio: 'ignore' });
  await sleep(200);
  const mod = new URL('./lib/owner-watchdog.mjs', import.meta.url).href;
  const target = spawn(process.execPath, ['--input-type=module', '-e',
    `import { armOwnerWatchdog } from ${JSON.stringify(mod)}; armOwnerWatchdog({ intervalMs: 100 }); setInterval(() => {}, 1e6);`],
  { stdio: 'ignore', env: { ...process.env, [OWNER_PID_ENV]: String(owner.pid) } });
  t.after(() => { for (const c of [owner, target]) { try { c.kill('SIGKILL'); } catch { /* gone */ } } });
  const exited = new Promise((r) => target.once('exit', (code, sig) => r(sig)));
  await sleep(1500);
  assert.ok(alive(target.pid), 'target stays up while its owner lives');
  owner.kill('SIGKILL');
  const sig = await Promise.race([exited, sleep(15_000).then(() => 'timeout')]);
  if (sig === 'timeout') target.kill('SIGKILL');
  assert.equal(sig, 'SIGTERM', 'graceful SIGTERM first');
});

test('target exits normally → watcher exits too', { skip: !supported || platform() === 'win32', timeout: 30_000 }, async () => {
  const mod = new URL('./lib/owner-watchdog.mjs', import.meta.url).href;
  const target = spawn(process.execPath, ['--input-type=module', '-e',
    `import { armOwnerWatchdog } from ${JSON.stringify(mod)}; console.log(armOwnerWatchdog({ intervalMs: 100 })); setTimeout(() => process.exit(0), 500);`],
  { stdio: ['ignore', 'pipe', 'ignore'], env: { ...process.env, [OWNER_PID_ENV]: String(process.pid) } });
  let out = '';
  target.stdout.on('data', (d) => { out += d; });
  await new Promise((r) => target.once('exit', r));
  const watcher = Number(out.trim());
  assert.ok(watcher > 0);
  for (let i = 0; i < 50 && alive(watcher); i++) await sleep(100);
  assert.equal(alive(watcher), false);
});

test('arm: owner already gone before arming → verified target SIGKILLed, no watcher', () => {
  const kills = [];
  const kill = (pid, sig) => { if (sig === 0 || sig === undefined) { if (pid === 7) { const e = new Error('x'); e.code = 'ESRCH'; throw e; } return true; } kills.push([pid, sig]); return true; };
  const r = armOwnerWatchdog({ env: { [OWNER_PID_ENV]: '7' }, targetPid: 9, platform: 'linux', readToken: (p) => (p === 9 ? 'T9' : null), kill, pause: () => {} });
  assert.equal(r, null);
  assert.deepEqual(kills, [[9, 'SIGKILL']]);
});

test('arm: transient owner identity failure retries instead of disabling protection', () => {
  let reads = 0;
  const spawned = [];
  const r = armOwnerWatchdog({
    env: { [OWNER_PID_ENV]: '7', PATH: '' }, targetPid: 9, platform: 'linux', kill: () => true, pause: () => {},
    readToken: (p) => (p === 9 ? 'T9' : (++reads < 3 ? null : 'T7')),
    spawnFn: (...a) => { spawned.push(a); return { pid: 4242, on() {}, unref() {} }; },
  });
  assert.equal(r, 4242);
  assert.equal(reads, 3);
  assert.equal(spawned.length, 1);
});

test('watch: owner gone → SIGTERM first; a target that exits within the grace is never SIGKILLed', async () => {
  const kills = [];
  let termed = false;
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2, graceMs: 60_000,
    probe: (p) => (p === 1 ? 'gone' : (termed ? 'gone' : 'alive')),
    kill: (p, sig) => { kills.push(sig); if (sig === 'SIGTERM') termed = true; }, sleep: async () => {},
  });
  assert.equal(r, 'reaped');
  assert.deepEqual(kills, ['SIGTERM']);
});

test('watch: after the grace a recycled target pid is never SIGKILLed', async () => {
  const kills = [];
  let n = 0;
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2, graceMs: 0,
    probe: (p) => (p === 1 ? 'gone' : (n++ < 2 ? 'alive' : 'changed')),
    kill: (_p, sig) => kills.push(sig), sleep: async () => {},
  });
  assert.equal(r, 'reaped');
  assert.deepEqual(kills, ['SIGTERM']);
});

test('watch: default first grace outlasts the worker teardown budget', async () => {
  const { DEFAULT_OWNER_GRACE_MS } = await import('./lib/owner-watchdog.mjs');
  const { DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS } = await import('./work/worker-lifecycle.mjs');
  assert.ok(DEFAULT_OWNER_GRACE_MS > DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS);
});

test('watch: stuck teardown gets a second SIGTERM (exit-hook path) before SIGKILL', async () => {
  const kills = [];
  let terms = 0;
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2, graceMs: 0, secondGraceMs: 0,
    probe: (p) => (p === 1 ? 'gone' : (terms >= 2 ? 'gone' : 'alive')),
    kill: (_p, sig) => { kills.push(sig); if (sig === 'SIGTERM') terms++; }, sleep: async () => {},
  });
  assert.equal(r, 'reaped');
  assert.deepEqual(kills, ['SIGTERM', 'SIGTERM'], 'a worker exiting on the second SIGTERM is never SIGKILLed');
});

test('watch: target recycled during the second grace is never SIGKILLed', async () => {
  const kills = [];
  let terms = 0;
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2, graceMs: 0, secondGraceMs: 0,
    probe: (p) => (p === 1 ? 'gone' : (terms >= 2 ? 'changed' : 'alive')),
    kill: (_p, sig) => { kills.push(sig); if (sig === 'SIGTERM') terms++; }, sleep: async () => {},
  });
  assert.equal(r, 'reaped');
  assert.deepEqual(kills, ['SIGTERM', 'SIGTERM']);
});

test('sweep: a socket replaced while its staleness probe ran is not unlinked', async () => {
  const { mkdtempSync, rmSync: rm } = await import('node:fs');
  const { createServer } = await import('node:net');
  const { join } = await import('node:path');
  const { tmpdir } = await import('node:os');
  const { sweepTestArtefacts } = await import('./test-support/hermetic-service.mjs');
  if (platform() === 'win32') return;
  const dir = mkdtempSync(join(tmpdir(), 'sw-'));
  const p = join(dir, 'c8ctl-nano-sup-abc.sock');
  try {
    const { writeFileSync } = await import('node:fs');
    writeFileSync(p, ''); // stand-in for a dead socket left at the path
    // replace with a live listener right before the probe resolves
    let live = null;
    const removed = await sweepTestArtefacts(new Set(), { dir, isStale: async () => {
      rm(p, { force: true }); live = createServer(); await new Promise((r) => live.listen(p, r)); return true;
    } });
    assert.deepEqual(removed, []);
    assert.equal(existsSync(p), true);
    await new Promise((r) => live.close(r));
  } finally { rm(dir, { recursive: true, force: true }); }
});

test('watch: unreadable target past the grace deadline keeps the poll interval (no zero-delay spin)', async () => {
  const sleeps = [];
  let n = 0;
  const r = await runOwnerWatch({
    ownerPid: 1, targetPid: 2, intervalMs: 500, graceMs: 0, secondGraceMs: 0,
    probe: (p) => {
      if (p === 1) return 'gone';
      n++;
      if (n <= 2) return 'alive';
      return n < 8 ? 'unreadable' : 'gone';
    },
    kill: () => {}, sleep: async (ms) => { sleeps.push(ms); },
  });
  assert.equal(r, 'reaped');
  assert.ok(sleeps.length > 0);
  for (const ms of sleeps) assert.equal(ms, 500, `slept ${ms}ms past the deadline`);
});
