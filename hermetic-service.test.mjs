// Issues #417 / #465: the hermetic-service leak guard flagged a supervisor
// daemon that a teardown had just stopped but that was still exiting.
import { HERMETIC_RUN_ID, HERMETIC_RUN_ENV, awaitLeakedDaemons, listOrphanTempDaemons } from './test-support/hermetic-service.mjs';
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
async function fakeDaemon(t, { lifeMs, runId = HERMETIC_RUN_ID }) {
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-hermetic-'));
  rmSync(home, { recursive: true, force: true });
  const child = spawn(process.execPath, ['-e', `setTimeout(() => {}, ${lifeMs})`, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, C8CTL_NANO_HOME: home, [HERMETIC_RUN_ENV]: runId },
    stdio: 'ignore',
  });
  const exited = new Promise((r) => child.once('exit', r));
  t.after(async () => { child.kill('SIGKILL'); await exited; });
  for (let i = 0; i < 50 && !listOrphanTempDaemons().some((d) => d.pid === String(child.pid)); i++) await sleep(50);
  assert.ok(listOrphanTempDaemons().some((d) => d.pid === String(child.pid)), 'fake daemon visible to ps');
  return { pid: String(child.pid), exited };
}

test('a daemon that is still exiting is not a leak (red: snapshot, green: grace)', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 1500 });
  // The old guard took one snapshot: it reports the exiting daemon.
  const snapshot = await awaitLeakedDaemons(new Set(), { graceMs: 0 });
  assert.ok(snapshot.some((x) => x.pid === d.pid), 'red: a single snapshot flags it');
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 10_000, pollMs: 100 });
  assert.ok(!leaked.some((x) => x.pid === d.pid), 'green: it exits within the grace period');
});

test('a daemon still alive after the grace period is a leak', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 60_000 });
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 300, pollMs: 50 });
  assert.ok(leaked.some((x) => x.pid === d.pid));
});

test('another test process\'s daemon is not attributed to this file', { skip }, async (t) => {
  const d = await fakeDaemon(t, { lifeMs: 60_000, runId: 'someoneelse' });
  const leaked = await awaitLeakedDaemons(new Set(), { graceMs: 0 });
  assert.ok(!leaked.some((x) => x.pid === d.pid));
});
