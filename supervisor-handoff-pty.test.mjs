// Ctrl-C during the daemon handoff (`supervisor upgrade`) in a REAL terminal, issue #410.
//
// supervisor-daemon.test.mjs drives the attach console through pipes. Here node-pty gives the client
// a controlling terminal, so Ctrl-C takes its real path: SIGINT to the foreground process group for
// the plain CLI, and a raw-mode byte that readline turns into 'SIGINT' for the attach console. Each
// case checks that the client detaches and exits 0, that the fleet is untouched and the swap still
// completes, and that the terminal is left as it was (same termios, cursor visible).
//
// The handoff is held open, not raced: the stand-in worker withholds its watchdog-retarget ack until
// the test writes a release file, and the successor keeps the old daemon until that ack.
//
// Skipped where node-pty is not built or no PTY can be opened. With NANO_PTY_TEST_REQUIRED=1 (CI) the
// first test fails instead.
import {
  HERMETIC_SERVICE_DIR, // also the side-effect import: no real LaunchAgents/units
  daemonPidsForHome,
} from './test-support/hermetic-service.mjs';
import { alive, waitDead } from './test-support/wait-dead.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { closeSync, constants, existsSync, mkdtempSync, openSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { stripVTControlCharacters } from 'node:util';

// When this suite itself runs under a supervised worker, these variables name the HOST's supervisor
// (daemon and anchor pids, activity file). Drop them before the plugin loads, so nothing here can
// reach it.
for (const k of Object.keys(process.env)) if (k.startsWith('NANO_SUPERVISOR_')) delete process.env[k];

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function until(what, fn, { timeoutMs = 30_000, everyMs = 50, detail = () => '' } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) assert.fail(`timed out waiting for ${what}\n${detail()}`);
    await sleep(everyMs);
  }
}

/** node-pty when it can really open a PTY here, else why not. */
function probePty() {
  if (process.platform === 'win32') return { reason: 'the daemon upgrade is Unix-only' };
  try {
    const pty = createRequire(import.meta.url)('node-pty');
    pty.spawn('/bin/sh', ['-c', 'exit 0'], {});
    return { pty };
  } catch (err) {
    return { reason: `no usable node-pty: ${String(err?.message || err).split('\n')[0]}` };
  }
}
const { pty, reason } = probePty();
const required = process.env.NANO_PTY_TEST_REQUIRED === '1';
const skip = pty ? false : reason;

// The stand-in for the c8ctl entry: `nano work` is an idle worker reporting one job; everything else
// goes through the plugin's real `nano` command handler.
function writeEntry(home) {
  const entry = join(home, 'fake-entry.mjs');
  writeFileSync(entry, `
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
const [, sub, ...rest] = process.argv.slice(2);
const mod = await import(${JSON.stringify(pluginUrl)});
if (sub === 'work') {
  const file = process.env.NANO_SUPERVISOR_ACTIVITY_FILE;
  const mark = (extra) => writeFileSync(file, JSON.stringify({
    pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [{ key: 'J1', type: 'faker:senior', since: Date.now() }], ...extra,
  }));
  const watchdog = mod.installParentDeathWatchdog({ intervalMs: 100, parentPid: Number(process.env.NANO_SUPERVISOR_DAEMON_PID) });
  process.on('SIGUSR2', () => {
    const successor = Number(readFileSync(file + '.upgrade', 'utf8').trim());
    const t = setInterval(() => {
      if (!existsSync(${JSON.stringify(join(home, 'release'))})) return;
      clearInterval(t);
      if (watchdog.retarget(successor)) mark({ watchdogPid: watchdog.watchedPid() });
    }, 50);
  });
  mkdirSync(dirname(file), { recursive: true });
  mark({});
  setInterval(() => {}, 1 << 30);
} else {
  await mod.commands.nano.handler([sub, ...rest], {}, {});
}
`);
  return entry;
}

// Runs the client as the shell's foreground job and records the terminal settings around it. The
// trap keeps the shell alive through the Ctrl-C it shares with the client; it is not inherited.
const WRAPPER = `
trap : INT
tty > "$OUT/tty"
stty -g > "$OUT/before"
"$@"
echo $? > "$OUT/rc"
stty -g > "$OUT/after"
stty -a > "$OUT/after-all"
`;

/** Start `nano supervisor …` on a PTY. */
function runInTerminal(t, home, entry, args) {
  const env = { ...process.env, OUT: home, TERM: 'xterm-256color' };
  const term = pty.spawn('/bin/sh', ['-c', WRAPPER, 'sh', process.execPath, entry, 'nano', 'supervisor', ...args], { cols: 200, rows: 50, cwd: home, env });
  let raw = '';
  let exited = false;
  term.onData((d) => { raw += d; });
  term.onExit(() => { exited = true; });
  t.after(() => { if (!exited) { try { term.kill('SIGKILL'); } catch { /* gone */ } } });
  const text = () => stripVTControlCharacters(raw);
  const read = (name) => readFileSync(join(home, name), 'utf8').trim();
  return {
    type: (s) => term.write(s),
    raw: () => raw,
    text,
    waitFor: (re, what) => until(what, () => re.test(text()), { detail: () => `terminal output:\n${text()}` }),
    /** The live settings (`stty -a`) of the terminal, read from outside it. */
    settings: () => {
      const fd = openSync(read('tty'), constants.O_RDWR | constants.O_NOCTTY);
      try { return spawnSync('stty', ['-a'], { stdio: [fd, 'pipe', 'pipe'], encoding: 'utf8' }).stdout; } finally { closeSync(fd); }
    },
    exit: async () => {
      await until('the client to exit', () => exited, { timeoutMs: 15_000, detail: () => `terminal output:\n${text()}` });
      return { rc: read('rc'), before: read('before'), after: read('after'), afterAll: read('after-all') };
    },
  };
}

const isRaw = (stty) => /(^|\s)-icanon\b/.test(stty);

function assertTerminalRestored(term, exit) {
  assert.equal(exit.after, exit.before, `the terminal settings are as before the client ran:\n${exit.afterAll}`);
  for (const flag of ['icanon', 'echo', 'isig']) {
    assert.match(exit.afterAll, new RegExp(`(^|\\s)${flag}\\b`), `${flag} is on (no raw mode left behind):\n${exit.afterAll}`);
  }
  // DECTCEM: the last cursor command decides; none at all means it was never hidden.
  const last = [...term.raw().matchAll(/\x1b\[\?25([hl])/g)].at(-1)?.[1];
  assert.notEqual(last, 'l', 'the cursor is visible');
}

/** An isolated daemon with one busy worker, and helpers to hold and finish its handoff. */
async function bootFleet(t) {
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-sup-pty-'));
  const vars = {
    C8CTL_NANO_HOME: home,
    C8CTL_NANO_ENTRY: join(home, 'fake-entry.mjs'),
    NANO_SUPERVISOR_MONITOR_MS: '80',
    NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS: '60000', // the test, not this deadline, ends the handoff
  };
  const saved = Object.keys(vars).map((k) => [k, process.env[k]]);
  Object.assign(process.env, vars);
  writeFileSync(join(home, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const entry = writeEntry(home);
  const mod = await import(pluginUrl);
  let workerPid = null;
  t.after(async () => {
    try { writeFileSync(join(home, 'release'), ''); } catch { /* ignore */ }
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    for (const pid of [...daemonPidsForHome(home), workerPid]) if (pid) { try { process.kill(Number(pid), 'SIGKILL'); } catch { /* gone */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
    for (const [k, v] of saved) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  });

  // Never a real supervisor: the state and the service files live in temp dirs, with no daemon yet.
  assert.ok(mod.getSupervisorStateFile().startsWith(home), 'the state home is isolated');
  assert.equal(process.env.C8CTL_NANO_SERVICE_DIR, HERMETIC_SERVICE_DIR);
  assert.equal(mod.runningSupervisor(), null, 'no supervisor runs in the fresh state home');

  const status = () => mod.supervisorRequest({ op: 'status' }, { timeoutMs: 500, responseTimeoutMs: 2000 }).catch(() => null);
  const logs = () => {
    const dir = join(home, 'logs', 'supervisor');
    try { return readdirSync(dir).map((f) => `--- ${f}\n${readFileSync(join(dir, f), 'utf8')}`).join('\n'); } catch { return '(no logs)'; }
  };
  const { pid: oldPid } = await mod.startSupervisorDaemon();
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true, JSON.stringify(added));
  const worker = (s) => s?.workers?.find((w) => w.id === added.worker.id && w.state === 'running' && w.pid);
  workerPid = await until('the worker to run', async () => worker(await status())?.pid, { detail: logs });
  assert.ok(alive(oldPid));

  return {
    home, entry, oldPid, workerPid,
    /** The successor serves the socket and the old daemon still waits for the worker's ack. */
    handoffOpen: async () => {
      const s = await until('the handoff to be in flight', async () => {
        const st = await status();
        return st?.daemon?.pid !== oldPid && st?.upgrade?.state === 'adopting' && st;
      }, { detail: logs });
      return s.daemon.pid;
    },
    assertStillInHandoff: (successorPid) => {
      assert.ok(!existsSync(join(home, 'release')) && alive(oldPid), 'the old daemon is still waiting: the client left mid-handoff');
      assert.ok(alive(successorPid), 'the successor survives the Ctrl-C');
      assert.ok(alive(workerPid), 'the worker survives the Ctrl-C');
    },
    release: () => writeFileSync(join(home, 'release'), ''),
    /** The swap finished in the background and the same worker process still runs. */
    assertUpgraded: async (successorPid) => {
      assert.ok(await waitDead(oldPid, 20_000), `the old daemon exits once the worker acks\n${logs()}`);
      const s = await until('the upgrade to settle', async () => {
        const st = await status();
        return st && !st.upgrade && st;
      }, { detail: logs });
      assert.equal(s.daemon.pid, successorPid, 'the successor owns the fleet');
      assert.equal(worker(s)?.pid, workerPid, 'the worker was not restarted');
      assert.ok(alive(workerPid));
    },
  };
}

const DETACHED = /Detached — the daemon upgrade completes in the background/;

test('a usable PTY is available when the PTY tests are required', { skip: !required && 'NANO_PTY_TEST_REQUIRED is not 1' }, () => {
  assert.ok(pty, reason);
});

test('supervisor upgrade in a terminal: Ctrl-C during the handoff detaches, keeps the fleet and restores the terminal (#410)', { skip }, async (t) => {
  const fleet = await bootFleet(t);
  const term = runInTerminal(t, fleet.home, fleet.entry, ['upgrade']);
  await term.waitFor(/Press Ctrl-C to detach/, 'the upgrade to start');
  const successorPid = await fleet.handoffOpen();

  term.type('\x03');
  const exit = await term.exit();
  assert.match(term.text(), DETACHED);
  assert.equal(exit.rc, '0', `a detach is not a failure:\n${term.text()}`);
  assertTerminalRestored(term, exit);
  fleet.assertStillInHandoff(successorPid);

  fleet.release();
  await fleet.assertUpgraded(successorPid);
});

// Ctrl-C in the console stops the wait, not the session: the operator then leaves at once, or stays
// and is reattached when the swap lands.
for (const stay of [false, true]) {
  test(`attach console in a terminal: Ctrl-C during the handoff, then ${stay ? 'stay until it reattaches' : 'leave mid-handoff'} (#410)`, { skip }, async (t) => {
    const fleet = await bootFleet(t);
    const term = runInTerminal(t, fleet.home, fleet.entry, ['attach']);
    await term.waitFor(/supervisor> /, 'the console prompt');
    assert.ok(isRaw(term.settings()), 'the console runs in raw mode, so there is something to restore');
    term.type('upgrade\r');
    await term.waitFor(/Press Ctrl-C to detach/, 'the upgrade to start');
    const successorPid = await fleet.handoffOpen();

    term.type('\x03');
    await term.waitFor(DETACHED, 'the console to stop waiting');
    fleet.assertStillInHandoff(successorPid);
    if (stay) {
      fleet.release();
      await term.waitFor(new RegExp(`Attached to supervisor pid ${successorPid}\\b`), 'the console to reattach');
    }

    term.type('\x04'); // Ctrl-D
    const exit = await term.exit();
    assert.match(term.text(), /Detaching — supervisor keeps running/);
    assert.doesNotMatch(term.text(), /Supervisor connection closed|Could not reattach/, 'the swap is not reported as a lost connection');
    assert.equal(exit.rc, '0', term.text());
    assertTerminalRestored(term, exit);
    if (!stay) {
      fleet.assertStillInHandoff(successorPid);
      fleet.release();
    }
    await fleet.assertUpgraded(successorPid);
  });
}
