// Issue #351: the supervised fleet survives a reboot / crash restart. A
// SIGTERM (host shutdown) keeps the desired-fleet record (fleet.json) and the
// next plain daemon start restores it; an explicit `stop` erases it.
import { pidAlive } from './test-support/hermetic-service.mjs';
import { pidStartToken, compareStartTokens } from './lib/process-identity.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, existsSync, readFileSync, mkdirSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

process.env.NANO_TEST_RUNNER_PID = String(process.pid);

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// #465: every process the shim starts (daemon and workers) records its pid
// under the fixture home, so teardown kills exactly those, never by `ps` scan.
function writeShim(path, pidDir) {
  writeFileSync(path, `
import { writeFileSync as __w, existsSync as __e } from 'node:fs';
import { pidStartToken as __tok } from ${JSON.stringify(new URL('./lib/process-identity.mjs', import.meta.url).href)};
__w(${JSON.stringify(pidDir)} + '/' + process.pid, __tok(process.pid) ?? '');
// Watchdog for EVERY shim (daemon and workers): exit when the test runner dies or
// the fixture's pid dir is removed, so a worker that recorded itself after
// teardown's last scan cannot outlive the fixture.
// A shim that registers after teardown wrote the marker stops at once.
if (__e(${JSON.stringify(pidDir + '.shutdown')})) process.exit(0);
{
  const rp = Number.parseInt(process.env.NANO_TEST_RUNNER_PID ?? '', 10);
  const t = setInterval(() => {
    // Fixture-private shutdown marker: teardown never signals a recorded pid (it
    // could be reused); each shim stops ITSELF when the marker appears.
    if (__e(${JSON.stringify(pidDir + '.shutdown')})) process.exit(0);
    let gone = !__e(${JSON.stringify(pidDir)});
    if (!gone && Number.isInteger(rp) && rp > 0) { try { process.kill(rp, 0); } catch { gone = true; } }
    if (gone) { process.kill(process.pid, 'SIGTERM'); setTimeout(() => process.exit(1), 15000).unref(); }
  }, 100);
  t.unref();
}
const argv = process.argv.slice(2);
if (argv[0] === 'nano' && argv[1] === 'supervisor' && argv[2] === '__daemon') {
  const mod = await import(${JSON.stringify(pluginUrl)});
  await mod.runSupervisorDaemon();
} else {
  process.on('SIGTERM', () => process.exit(0));
  process.on('SIGUSR2', () => process.exit(0));
  setInterval(() => {}, 1000);
}
`);
}

async function waitFor(fn, tries = 60) {
  for (let i = 0; i < tries; i++) { const v = await fn(); if (v) return v; await sleep(100); }
  return null;
}

function setup(t) {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-fleet-'));
  const prev = { home: process.env.C8CTL_NANO_HOME, entry: process.env.C8CTL_NANO_ENTRY };
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  const pidDir = join(HOME, 'pids');
  mkdirSync(pidDir);
  writeShim(shim, pidDir);
  process.env.C8CTL_NANO_ENTRY = shim;
  t.after(async () => {
    const mod = await import(pluginUrl);
    try { await mod.supervisorRequest({ op: 'stop', force: true }); } catch { /* ignore */ }
    // Each marker holds the shim's start token: a PID is ours only while the token
    // still matches ('different' = it exited and the PID was reused). Teardown sends
    // NO signal to a recorded pid or group (a pid can be reused between any check and
    // the signal): it writes a fixture-private shutdown marker that every shim
    // watches and exits on by itself, then waits. 'unknown' is not proven gone, so it
    // keeps HOME (fail closed).
    const tracked = () => {
      try {
        return readdirSync(pidDir).map((f) => {
          let token = null;
          try { token = readFileSync(join(pidDir, f), 'utf-8').trim() || null; } catch { /* raced */ }
          return { pid: Number(f), token };
        }).filter((r) => Number.isInteger(r.pid) && r.pid > 0);
      } catch { return []; }
    };
    // An exited-but-unreaped (zombie) process runs nothing: count it as gone.
    const zombie = (pid) => {
      try { const st = readFileSync(`/proc/${pid}/stat`, 'utf-8'); return st.slice(st.lastIndexOf(')') + 2, st.lastIndexOf(')') + 3) === 'Z'; } catch { return false; }
    };
    const identity = ({ pid, token }) => (pidAlive(pid) && !zombie(pid) ? compareStartTokens(token, pidStartToken(pid)) : 'gone');
    const live = (r) => { const id = identity(r); return id === 'same' || id === 'unknown'; };
    writeFileSync(`${pidDir}.shutdown`, '');
    // #626: a worker can register late (spawned by the daemon just before it saw
    // the stop). Remove fixture dirs only once no tracked process is live AND the
    // set of registered pids has been stable for a quiet window, so a late
    // registrant is seen and waited for, never deleted out from under.
    const QUIET_MS = 1000;
    let lastSet = '';
    let stableSince = Date.now();
    const settled = () => {
      const rs = tracked();
      const set = rs.map((r) => r.pid).sort((a, b) => a - b).join(',');
      if (set !== lastSet) { lastSet = set; stableSince = Date.now(); }
      return !rs.some(live) && Date.now() - stableSince >= QUIET_MS;
    };
    const quietOk = Boolean(await waitFor(settled, 200));
    const survivors = tracked().filter(live).map((r) => r.pid);
    // A timed-out wait (no full quiet window) keeps everything too: a late
    // registrant may still be starting, so deleting now would race it.
    const safe = quietOk && survivors.length === 0;
    // Restore the env either way, but keep socket/state/HOME while a fixture
    // process survives: deleting them under it recreates the deleted-home race
    // and destroys what is needed to diagnose or stop it.
    if (safe) {
      try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
      mod.clearSupervisorState();
    }
    if (prev.home === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev.home;
    if (prev.entry === undefined) delete process.env.C8CTL_NANO_ENTRY; else process.env.C8CTL_NANO_ENTRY = prev.entry;
    if (safe) { try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ } }
    assert.deepEqual(survivors, [], `no fixture daemon or shim worker survives teardown (HOME kept: ${HOME})`);
    assert.ok(quietOk, `fixture registrations settle for a ${QUIET_MS}ms quiet window before teardown (HOME kept: ${HOME})`);
  });
  return HOME;
}

async function runningIds(mod) {
  const s = await mod.supervisorRequest({ op: 'status' });
  return (s.workers || []).filter((w) => w.state === 'running' && w.pid).map((w) => w.id).sort();
}

test('normalizeFleetRecords keeps only well-formed unique records', async () => {
  const mod = await import(pluginUrl);
  assert.deepEqual(mod.normalizeFleetRecords([
    { id: 'a', profile: 'p', args: ['--auto', '--profile', 'engine-host', 3] },
    { id: 'a', profile: 'p' },
    { id: 'bad id', profile: 'p' },
    { id: 'b' },
    null,
  ]), [{ id: 'a', profile: 'p', args: ['--auto', '--profile', 'engine-host'] }]);
  assert.deepEqual(mod.normalizeFleetRecords('nope'), []);
});

test('#351: SIGTERM keeps the fleet; a fresh daemon start restores the same workers', async (t) => {
  setup(t);
  const mod = await import(pluginUrl);
  const st = await mod.startSupervisorDaemon();
  for (const name of ['w1', 'w2']) {
    const r = await mod.supervisorRequest({ op: 'add', profile: 'faker', name, args: ['--auto', '--profile', 'engine-host'] });
    assert.equal(r.ok, true, r.error);
  }
  assert.deepEqual(await waitFor(async () => { const ids = await runningIds(mod); return ids.length === 2 ? ids : null; }), ['w1', 'w2']);
  const fleet = mod.readFleetState();
  assert.deepEqual(fleet.map((w) => w.id).sort(), ['w1', 'w2']);

  process.kill(st.pid, 'SIGTERM');
  assert.ok(await waitFor(() => { try { process.kill(st.pid, 0); return false; } catch { return true; } }, 400), 'daemon exits on SIGTERM');
  assert.ok(existsSync(mod.getSupervisorFleetFile()), 'fleet.json survives SIGTERM');

  await mod.startSupervisorDaemon();
  const ids = await waitFor(async () => { const v = await runningIds(mod); return v.length === 2 ? v : null; });
  assert.deepEqual(ids, ['w1', 'w2'], 'the fleet is restored');
  const s = await mod.supervisorRequest({ op: 'status' });
  for (const w of s.workers) {
    assert.equal(w.profile, 'faker');
  }
  const restored = mod.readFleetState();
  for (const w of restored) assert.deepEqual(w.args, ['--auto', '--profile', 'engine-host']);
  assert.match(readFileSync(mod.supervisorDaemonLogFile(), 'utf8'), /restoring 2 worker\(s\) from fleet\.json/);
});

test('#351: an explicit stop clears the fleet; the next start is empty', async (t) => {
  setup(t);
  const mod = await import(pluginUrl);
  const st = await mod.startSupervisorDaemon();
  await mod.supervisorRequest({ op: 'add', profile: 'faker', name: 'w1' });
  await waitFor(async () => (await runningIds(mod)).length === 1);
  await mod.supervisorRequest({ op: 'stop', force: true });
  assert.ok(await waitFor(() => { try { process.kill(st.pid, 0); return false; } catch { return true; } }, 400));
  assert.equal(existsSync(mod.getSupervisorFleetFile()), false);
  await mod.startSupervisorDaemon();
  await sleep(300);
  const s = await mod.supervisorRequest({ op: 'status' });
  assert.equal(s.workers.length, 0);
});

test('#351: stop with keepFleet keeps the record for the next start', async (t) => {
  setup(t);
  const mod = await import(pluginUrl);
  const st = await mod.startSupervisorDaemon();
  await mod.supervisorRequest({ op: 'add', profile: 'faker', name: 'w1' });
  await waitFor(async () => (await runningIds(mod)).length === 1);
  await mod.supervisorRequest({ op: 'stop', force: true, keepFleet: true });
  assert.ok(await waitFor(() => { try { process.kill(st.pid, 0); return false; } catch { return true; } }, 400));
  assert.deepEqual(mod.readFleetState().map((w) => w.id), ['w1']);
  await mod.startSupervisorDaemon();
  assert.deepEqual(await waitFor(async () => { const v = await runningIds(mod); return v.length === 1 ? v : null; }), ['w1']);
});

test('#351: the service stop timeout exceeds the daemon force-stop grace', async () => {
  const mod = await import(pluginUrl);
  assert.ok(mod.SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS * 1000 > mod.FORCE_STOP_DAEMON_GRACE_MS);
  // The pre-abort checkpoint hook runs before the #295 recovery budget is armed,
  // so the worker SIGKILL backstop (and the daemon grace above it) must count it.
  assert.equal(mod.WORKER_FORCE_STOP_BACKSTOP_MS,
    mod.STOP_GRACE_MS + mod.PRE_ABORT_HOOK_MS + mod.FORCE_STOP_RECOVERY_MS);
  assert.ok(mod.PRE_ABORT_HOOK_MS > mod.PRE_ABORT_CHECKPOINT_MS);
  assert.ok(mod.FORCE_STOP_DAEMON_GRACE_MS > mod.WORKER_FORCE_STOP_BACKSTOP_MS);
});

test('#351: a force abort flushes WIP checkpoints BEFORE interrupting the runtime', async () => {
  const mod = await import(pluginUrl);
  const order = [];
  const cp = { flush: async (reason) => { order.push(`flush:${reason}`); return {}; } };
  const quiet = { info() {}, warn() {}, error() {} };
  let done;
  const exited = new Promise((r) => { done = r; });
  const lc = mod.createWorkerStopLifecycle({
    logger: quiet, teardownMs: 500,
    interrupt: async () => { order.push('interrupt'); },
    beforeAbort: () => mod.flushCheckpointersBeforeAbort([cp, { flush: async () => { throw new Error('x'); } }]),
    onExit: () => done(),
    exitProcess: () => {},
  });
  lc.forceAbort('SIGTERM');
  await exited;
  assert.deepEqual(order, ['flush:pre-abort', 'interrupt']);
});

test('#351: a hung pre-abort flush is bounded', async () => {
  const mod = await import(pluginUrl);
  let interrupted = false;
  let done;
  const exited = new Promise((r) => { done = r; });
  const lc = mod.createWorkerStopLifecycle({
    logger: { info() {}, warn() {}, error() {} }, teardownMs: 500, beforeAbortMs: 50,
    interrupt: async () => { interrupted = true; },
    beforeAbort: () => new Promise(() => {}),
    onExit: () => done(),
    exitProcess: () => {},
  });
  lc.forceAbort('SIGTERM');
  await exited;
  assert.equal(interrupted, true);
});

test('#351 review: the yield snapshot is re-captured after the pre-abort wait', async () => {
  const mod = await import(pluginUrl);
  let yielded = null;
  let done;
  const exited = new Promise((r) => { done = r; });
  const lc = mod.createWorkerStopLifecycle({
    logger: { info() {}, warn() {}, error() {} }, teardownMs: 500,
    interrupt: async () => {},
    onAbortStart: () => [{ jobKey: 'old' }],
    snapshotInflight: () => [{ jobKey: 'late', leaseToken: 't2' }],
    yieldInflight: async (inflight) => { yielded = inflight; },
    onExit: () => done(),
    exitProcess: () => {},
  });
  lc.forceAbort('SIGTERM');
  await exited;
  assert.deepEqual(yielded, [{ jobKey: 'late', leaseToken: 't2' }]);
});

test('#351 review: install seeds fleet.json from a legacy daemon descriptor', async (t) => {
  setup(t);
  const mod = await import(pluginUrl);
  assert.equal(mod.seedFleetFromLegacyDaemon({ workers: [
    { id: 'w1', profile: 'faker', args: ['--auto'] },
    { id: 'w2', profile: 'faker', removeOnExit: true },
  ] }), true);
  assert.deepEqual(mod.readFleetState(), [{ id: 'w1', profile: 'faker', args: ['--auto'] }]);
  // An existing record is never overwritten.
  assert.equal(mod.seedFleetFromLegacyDaemon({ workers: [{ id: 'x', profile: 'faker' }] }), false);
  assert.deepEqual(mod.readFleetState().map((w) => w.id), ['w1']);
});

test('#351 review: an unreadable config keeps the saved fleet on restore', async (t) => {
  const HOME = setup(t);
  const mod = await import(pluginUrl);
  mod.clearFleetState?.();
  const { writeFileSync: wf } = await import('node:fs');
  wf(mod.getSupervisorFleetFile(), JSON.stringify({ version: 1, workers: [{ id: 'w1', profile: 'faker', args: [] }, { id: 'w2', profile: 'faker', args: [] }] }));
  wf(join(HOME, 'config.json'), '{ torn');
  await mod.startSupervisorDaemon();
  await sleep(500);
  assert.deepEqual(mod.readFleetState().map((w) => w.id).sort(), ['w1', 'w2']);
});

test('#351 review: a drain-remove leaves fleet.json immediately', async (t) => {
  setup(t);
  const mod = await import(pluginUrl);
  await mod.startSupervisorDaemon();
  for (const name of ['w1', 'w2']) await mod.supervisorRequest({ op: 'add', profile: 'faker', name });
  await waitFor(async () => (await runningIds(mod)).length === 2);
  const r = await mod.supervisorRequest({ op: 'remove', target: 'w1', force: false });
  assert.ok(await waitFor(() => { const ids = mod.readFleetState().map((w) => w.id); return ids.length === 1 && ids[0] === 'w2'; }), JSON.stringify(r));
});

// #351 review: uninstall must re-clear fleet.json after the daemon exits — a
// daemon still mid-SIGTERM can persist() once more after the first clear.
function fakeDaemon(mod, { exitAfterPolls }) {
  let polls = 0; let t = 0;
  return {
    isAlive: () => polls < exitAfterPolls,
    sleep: async () => { polls++; t += 100; if (polls === 1) mod.writeFleetState([{ id: 'late', profile: 'faker', args: [] }]); },
    now: () => t,
  };
}
const quietLogger = () => { const warns = []; return { warns, info() {}, warn: (m) => warns.push(m), error() {} }; };

for (const [name, fn] of [['darwin', 'uninstallSupervisorServiceDarwin'], ['linux', 'uninstallSupervisorServiceLinux']]) {
  test(`${name} uninstall clears fleet.json again once a late-persisting daemon exits`, async (t) => {
    const HOME = setup(t);
    const mod = await import(pluginUrl);
    writeFileSync(mod.getSupervisorStateFile(), JSON.stringify({ pid: 999999 }));
    mod.writeFleetState([{ id: 'w', profile: 'faker', args: [] }]);
    const log = quietLogger();
    await mod[fn](log, { stopService: () => ({ code: 0 }), ...fakeDaemon(mod, { exitAfterPolls: 3 }), timeoutMs: 30_000, pollMs: 1 });
    assert.equal(existsSync(mod.getSupervisorFleetFile()), false);
    assert.equal(log.warns.length, 0);
    assert.ok(HOME);
  });

  test(`${name} uninstall warns when the daemon is still alive at the deadline`, async (t) => {
    setup(t);
    const mod = await import(pluginUrl);
    writeFileSync(mod.getSupervisorStateFile(), JSON.stringify({ pid: 999999 }));
    const log = quietLogger();
    await mod[fn](log, { stopService: () => ({ code: 0 }), ...fakeDaemon(mod, { exitAfterPolls: Infinity }), timeoutMs: 1_000, pollMs: 1 });
    assert.equal(log.warns.length, 1);
    assert.match(log.warns[0], /supervisor stop/);
  });
}
