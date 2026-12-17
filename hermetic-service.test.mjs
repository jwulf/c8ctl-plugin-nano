// Issues #417 / #465: the hermetic-service leak guard flagged a supervisor
// daemon that a teardown had just stopped but that was still exiting.
import { HERMETIC_RUN_ID, HERMETIC_RUN_ENV, awaitLeakedDaemons, listOrphanTempDaemons, pidAlive, psEnvValue, scanDaemons } from './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir, platform } from 'node:os';
import { join } from 'node:path';

const skip = platform() === 'win32';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// A process that looks like a test daemon: `supervisor __daemon` in argv, a
// temp C8CTL_NANO_HOME that is already deleted. Exits after `lifeMs`.
async function fakeDaemon(t, { lifeMs, runId = HERMETIC_RUN_ID, keepHome = false }) {
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-hermetic-'));
  if (keepHome) t.after(() => rmSync(home, { recursive: true, force: true }));
  else rmSync(home, { recursive: true, force: true });
  const child = spawn(process.execPath, ['-e', `setTimeout(() => {}, ${lifeMs})`, 'nano', 'supervisor', '__daemon'], {
    env: (() => { const e = { ...process.env, C8CTL_NANO_HOME: home, [HERMETIC_RUN_ENV]: runId }; if (runId == null) delete e[HERMETIC_RUN_ENV]; return e; })(),
    stdio: 'ignore',
  });
  // `close` fires on both a normal exit and a failed spawn (which emits
  // `error` + `close` but never `exit`), so teardown can never hang.
  let spawnError = null;
  child.once('error', (e) => { spawnError = e; });
  const exited = new Promise((r) => child.once('close', r));
  t.after(async () => { try { child.kill('SIGKILL'); } catch { /* ignore */ } await exited; });
  await sleep(0);
  if (spawnError) throw spawnError;
  const scan = () => listOrphanTempDaemons({ runId: runId ?? undefined });
  for (let i = 0; i < 50 && !(keepHome ? scan() : listOrphanTempDaemons()).some((d) => d.pid === String(child.pid)); i++) await sleep(50);
  assert.ok((keepHome ? scan() : listOrphanTempDaemons()).some((d) => d.pid === String(child.pid)), 'fake daemon visible to ps');
  return { pid: String(child.pid), exited };
}

test('a daemon that is still exiting is not a leak (red: snapshot, green: grace)', async () => {
  // Deterministic: the injected scan sees the daemon on the first poll only,
  // and the pid is dead from the second poll on.
  const hit = { pid: '424242', home: '/tmp/gone' };
  let polls = 0;
  const list = () => (polls++ === 0 ? [hit] : []);
  let checks = 0;
  const isAlive = () => checks++ === 0;
  const snapshot = await awaitLeakedDaemons(new Set(), { graceMs: 0, list: () => [hit], isAlive: () => true });
  assert.deepEqual(snapshot, [hit], 'red: a single snapshot flags it');
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 5_000, pollMs: 1, list, isAlive });
  assert.deepEqual(leaked, [], 'green: it exits within the grace period');
  assert.ok(polls >= 2, 'the grace check scanned again');
});

test('a daemon that recreates its home is still tracked until it exits', async () => {
  const hit = { pid: '424243', home: '/tmp/gone' };
  let polls = 0;
  const list = () => (polls++ === 0 ? [hit] : []); // home reappears after the first scan
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 30, pollMs: 1, list, isAlive: () => true });
  assert.deepEqual(leaked, [hit]);
});

test('a daemon still alive after the grace period is a leak', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 60_000 });
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 300, pollMs: 50 });
  assert.ok(leaked.some((x) => x.pid === d.pid));
});

test('a tagged daemon whose home already exists on the first scan is a leak', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 60_000, keepHome: true });
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 300, pollMs: 50 });
  assert.ok(leaked.some((x) => x.pid === d.pid));
});

test('another test process\'s daemon is not attributed to this file', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 60_000, runId: 'someoneelse' });
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 0 });
  assert.ok(!leaked.some((x) => x.pid === d.pid));
});

test('an untagged daemon is not attributed to this file', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 60_000, runId: null });
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 0 });
  assert.ok(!leaked.some((x) => x.pid === d.pid));
});

test('a zombie (exited, unreaped) pid is not alive', () => {
  assert.equal(pidAlive(process.pid, { stateOf: () => 'Z+' }), false);
  assert.equal(pidAlive(process.pid, { stateOf: () => 'S' }), true);
  assert.equal(pidAlive(process.pid, { stateOf: () => null }), true);
});

test('the env read uses a per-pid environment flag, not -e (all processes)', () => {
  const calls = [];
  const ps = (args) => { calls.push(args); return args[0] === '-axww' ? { status: 0, stdout: '  9 S node supervisor __daemon\n' } : { status: 0, stdout: '' }; };
  scanDaemons({ ps, readEnviron: () => null });
  if (platform() === 'win32') return;
  assert.equal(calls[1][0], platform() === 'darwin' ? '-Eww' : 'eww');
});

test('unrelated processes with huge environments do not hide a daemon', { skip }, async (t) => {
  const big = 'x'.repeat(100_000);
  const kids = [];
  t.after(async () => { for (const k of kids) { try { k.c.kill('SIGKILL'); } catch { /* ignore */ } await k.closed; } });
  for (let i = 0; i < 12; i++) {
    const c = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 60000)'], { env: { ...process.env, NANO_BIG: big }, stdio: 'ignore' });
    const closed = new Promise((r) => c.once('close', r));
    const spawned = new Promise((res, rej) => { c.once('spawn', res); c.once('error', rej); });
    c.on('error', () => { /* surfaced via spawned */ });
    kids.push({ c, closed: Promise.race([closed, spawned.then(() => closed, () => undefined)]) });
    await spawned;
  }
  const d = await fakeDaemon(t, { lifeMs: 60_000 });
  assert.ok(listOrphanTempDaemons().some((x) => x.pid === d.pid));
});

test('the scan reads environments only for live daemon pids', () => {
  const calls = [];
  const ps = (args) => {
    calls.push(args);
    if (args[0] === '-axww') return { status: 0, stdout: '  1 S other\n  7 Z node x supervisor __daemon\n  9 S node x supervisor __daemon\n' };
    return { status: 0, stdout: `  9 S node x supervisor __daemon C8CTL_NANO_HOME=/tmp/h C8CTL_NANO_TEST_RUN_ID=r1\n` };
  };
  const got = scanDaemons({ ps, readEnviron: () => null });
  if (platform() === 'win32') return;
  assert.deepEqual(got, [{ pid: '9', home: '/tmp/h', runId: 'r1' }]);
  assert.deepEqual(calls[1].slice(-2), ['-p', '9'], 'env read is limited to the daemon pid; the zombie is skipped');
});

test('a daemon home containing spaces is read whole (proc and ps paths)', () => {
  if (platform() === 'win32') return;
  const ps = (args) => args[0] === '-axww'
    ? { status: 0, stdout: '  9 S node x supervisor __daemon\n  11 S node x supervisor __daemon\n' }
    : { status: 0, stdout: '  11 S node x supervisor __daemon C8CTL_NANO_HOME=/tmp/nano tests/h2 C8CTL_NANO_TEST_RUN_ID=r2\n' };
  const readEnviron = (pid) => (pid === '9' ? { C8CTL_NANO_HOME: '/tmp/nano tests/h1', C8CTL_NANO_TEST_RUN_ID: 'r1' } : null);
  assert.deepEqual(scanDaemons({ ps, readEnviron }), [
    { pid: '9', home: '/tmp/nano tests/h1', runId: 'r1' },
    { pid: '11', home: '/tmp/nano tests/h2', runId: 'r2' },
  ]);
  assert.equal(psEnvValue('x C8CTL_NANO_HOME=/a b/c', 'C8CTL_NANO_HOME'), '/a b/c');
  assert.equal(psEnvValue('x C8CTL_NANO_HOME=', 'C8CTL_NANO_HOME'), null);
});
