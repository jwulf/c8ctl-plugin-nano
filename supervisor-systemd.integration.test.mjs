// Real-systemd integration test for the daemon handover (issue #371, follow-up
// to #361/#367). The handover changes stop ordering, watchdog ownership and the
// service's restart behaviour; `supervisor-service.test.mjs` / the daemon tests
// cover them against a MODEL of systemd. This test runs the real thing: it
// installs the `systemd --user` unit (`supervisor install`, the anchor running
// `__daemon` as its child), then drives
//
//   1. upgrade-then-stop        — `supervisor upgrade` hands over in-service,
//                                 then `supervisor stop`;
//   2. stop-during-upgrade      — `supervisor stop` lands while the upgrade
//                                 handover is in flight;
//   3. systemctl stop mid-upgrade — the service manager itself stops the unit
//                                 while the handover is in flight;
//
// and asserts the unit ends `inactive` (Result=success) with NRestarts=0 and
// never enters `activating (auto-restart)`.
//
// Deterministic by construction: no sleeps decide the outcome. Every wait is a
// bounded poll on an observable state (unit ActiveState, the anchor's persisted
// child pid, the daemon socket), and "no restart" is read from systemd's own
// counters (NRestarts / ActiveState), which systemd updates synchronously when
// the main process exits — a scheduled restart is visible as
// `activating`/`auto-restart` the moment the unit leaves `active`, so no
// RestartSec wall-clock wait is needed to observe it. Stop-during-upgrade is
// pinned by holding the handover open: the idle stand-in worker withholds its
// watchdog-retarget ack until the test releases it, so the successor keeps the
// handoff open while the stop is issued.
//
// Opt-in: runs only when NANO_SYSTEMD_IT=1 on Linux with a reachable
// `systemctl --user` (the CI `systemd-it` job). Everywhere else it is skipped,
// so `npm test` never touches the developer's real user units.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, writeFileSync, readFileSync, rmSync, existsSync } from 'node:fs';
import { tmpdir, platform as osPlatform } from 'node:os';
import { join } from 'node:path';
import { createConnection } from 'node:net';
import { createHash } from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;

function systemdUserAvailable() {
  if (osPlatform() !== 'linux') return 'not Linux';
  if (process.env.NANO_SYSTEMD_IT !== '1') return 'set NANO_SYSTEMD_IT=1 to run against the real systemd --user manager';
  const r = spawnSync('systemctl', ['--user', 'is-system-running'], { encoding: 'utf8', timeout: 10_000 });
  const s = (r.stdout || '').trim();
  if (!['running', 'degraded', 'starting'].includes(s)) return `systemctl --user unavailable (${s || r.error?.message || r.stderr})`;
  return null;
}
const SKIP = systemdUserAvailable();

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

async function until(what, fn, { timeoutMs = 30_000, everyMs = 100 } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(everyMs);
  }
}

// The fake "c8ctl entry": the real plugin for every `nano supervisor …` verb
// (install / __service / __daemon / upgrade / stop / uninstall), and an idle
// worker stand-in for `nano work` that arms the real parent-death watchdog and
// withholds its watchdog-retarget ack until released — so an upgrade handover stays
// open until the test releases it, giving the
// stop-during-upgrade scenarios a deterministic window.
function writeEntry(path, releaseAckPath) {
  writeFileSync(path, [
    `const argv = process.argv.slice(2);`,
    `if (argv[0] === 'nano' && argv[1] === 'work') {`,
    `  const { installParentDeathWatchdog } = await import(${JSON.stringify(pluginUrl)});`,
    `  const dp = Number.parseInt(process.env.NANO_SUPERVISOR_DAEMON_PID ?? '', 10);`,
    `  const wd = installParentDeathWatchdog({ intervalMs: 200, parentPid: Number.isInteger(dp) ? dp : undefined });`,
    // SIGUSR2 is either a watchdog RETARGET (an upgrade: the successor pid rides
    // the '<activity>.upgrade' sidecar) or a graceful DRAIN (a stop: idle, so
    // exit at once). A retarget is GATED: the stand-in acks it (re-arms the real
    // watchdog at the successor and stamps 'watchdogPid', as the real worker
    // does) only once the test creates the release-ack file — so the handover is
    // held open for exactly as long as the test needs to land a stop inside it.
    `  process.on('SIGUSR2', async () => {`,
    `    const fs = await import('node:fs'); const f = process.env.NANO_SUPERVISOR_ACTIVITY_FILE;`,
    `    let up = 0; try { up = Number.parseInt(fs.readFileSync(f + '.upgrade', 'utf8').trim(), 10); } catch {}`,
    `    if (!(up > 0)) process.exit(0);`,
    `    while (!fs.existsSync(${JSON.stringify(releaseAckPath)})) await new Promise((r) => setTimeout(r, 50));`,
    `    if (wd && wd.retarget(up)) { try { fs.rmSync(f + '.upgrade', { force: true }); fs.writeFileSync(f, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [], watchdogPid: wd.watchedPid() })); } catch {} }`,
    `  });`,
    `  try { const fs = await import('node:fs'); const p = await import('node:path'); const f = process.env.NANO_SUPERVISOR_ACTIVITY_FILE; if (f) { fs.mkdirSync(p.dirname(f), { recursive: true }); fs.writeFileSync(f, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [] })); } } catch {}`,
    `  setInterval(() => {}, 1 << 30);`,
    `} else {`,
    `  const { commands } = await import(${JSON.stringify(pluginUrl)});`,
    `  const flags = {}; const pos = [];`,
    `  for (const a of argv.slice(1)) { if (a.startsWith('--')) flags[a.slice(2)] = true; else pos.push(a); }`,
    `  await commands.nano.handler(pos, flags);`,
    `}`,
  ].join('\n'));
}

async function setup(t) {
  const W = mkdtempSync(join(tmpdir(), 'c8ctl-sysd-it-'));
  const entry = join(W, 'entry.mjs');
  // Baked into the entry, not passed via env: the installed unit forwards only a
  // curated env (supervisorServiceEnv), so test-only variables never reach the
  // daemon or its workers.
  writeEntry(entry, join(W, 'release-ack'));
  const env = {
    ...process.env,
    C8CTL_NANO_HOME: join(W, 'home'),
    C8CTL_NANO_ENTRY: entry,
  };
  delete env.C8CTL_NANO_SERVICE_DIR; // the real ~/.config/systemd/user, which systemd reads
  delete env.NANO_TEST_RUNNER_PID;
  const cli = (...args) => spawnSync(process.execPath, [entry, 'nano', 'supervisor', ...args], { env, encoding: 'utf8', timeout: 120_000 });
  const cliAsync = (...args) => spawn(process.execPath, [entry, 'nano', 'supervisor', ...args], { env, stdio: 'pipe' });
  // Resolve the unit name the plugin derives for this state home.
  const mod = await import(pluginUrl);
  const prevHome = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = env.C8CTL_NANO_HOME;
  const unit = mod.systemdUnitName();
  if (prevHome === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prevHome;
  assert.match(unit, /^c8ctl-nano-supervisor-[0-9a-f]{8}\.service$/);
  t.after(() => {
    // CI diagnostics: the daemon's own logs live in the state home, not the journal.
    if (process.env.NANO_SYSTEMD_IT_DUMP === '1') {
      const r = spawnSync('sh', ['-c', 'for f in $(find "$1" -name "*.log" -o -name "*.json" | sort); do echo "=== $f"; tail -n 200 "$f"; done', 'sh', env.C8CTL_NANO_HOME], { encoding: 'utf8' });
      console.log(r.stdout);
    }
    cli('uninstall');
    spawnSync('systemctl', ['--user', 'reset-failed', unit]);
    rmSync(W, { recursive: true, force: true });
  });
  const props = () => {
    const r = spawnSync('systemctl', ['--user', 'show', unit, '-p', 'ActiveState,SubState,Result,NRestarts,MainPID'], { encoding: 'utf8' });
    return Object.fromEntries(r.stdout.trim().split('\n').map((l) => { const i = l.indexOf('='); return [l.slice(0, i), l.slice(i + 1)]; }));
  };
  const anchorFile = join(env.C8CTL_NANO_HOME, 'supervisor-service-anchor.json');
  const anchor = () => { try { return JSON.parse(readFileSync(anchorFile, 'utf8')); } catch { return null; } };
  const releaseAck = (on) => { if (on) writeFileSync(join(W, 'release-ack'), '1'); else rmSync(join(W, 'release-ack'), { force: true }); };
  // Ask the control socket directly: `supervisor status` exits 0 even when it
  // only prints "not running" or a persisted-state fallback, so it cannot prove
  // that a live daemon is serving. Resolves the status frame, or null.
  const socketPath = () => {
    try { const s = JSON.parse(readFileSync(join(env.C8CTL_NANO_HOME, 'supervisor.json'), 'utf8')); if (s?.socket) return s.socket; } catch { /* fall back */ }
    return join(tmpdir(), `c8ctl-nano-sup-${createHash('sha1').update(env.C8CTL_NANO_HOME).digest('hex').slice(0, 8)}.sock`);
  };
  const status = () => new Promise((resolve) => {
    let buf = '';
    const sock = createConnection(socketPath());
    const done = (v) => { clearTimeout(timer); sock.destroy(); resolve(v); };
    const timer = setTimeout(() => done(null), 2000);
    sock.on('error', () => done(null));
    sock.on('connect', () => sock.write(JSON.stringify({ op: 'status' }) + '\n'));
    sock.on('data', (d) => {
      buf += d;
      for (const line of buf.split('\n').slice(0, -1)) {
        try { const f = JSON.parse(line); if (f && f.type === 'status') return done(f.ok ? f : null); } catch { /* partial */ }
      }
    });
  });
  return { releaseAck, W, env, cli, cliAsync, unit, props, anchor, status };
}

const ok = (r) => assert.equal(r.status, 0, `exit ${r.status}\nstdout:\n${r.stdout}\nstderr:\n${r.stderr}`);

/** Start the unit (fresh), wait for the anchor's daemon to serve, add one idle worker. */
async function bringUp(h, { install = false } = {}) {
  if (install) ok(h.cli('install'));
  else spawnSync('systemctl', ['--user', 'start', h.unit]);
  await until('unit active', () => h.props().ActiveState === 'active');
  await until('anchor child', () => h.anchor()?.child);
  // The service-owned daemon (the anchor's child) must be serving on the socket
  // before `add`, or `add` could spawn a competing detached daemon.
  await until('anchor child serving', async () => { const st = await h.status(); return st && st.daemon?.pid === h.anchor()?.child; });
  ok(h.cli('add', 'it-worker'));
  // Worker readiness: poll (bounded by until's timeout) until the daemon reports
  // the worker, so a later handover never races a still-starting worker.
  await until('worker ready', async () => { const st = await h.status(); return !!st && (st.workers || []).some((w) => w.profile === 'it-worker'); });
  return { mainPid: h.props().MainPID, restarts: Number(h.props().NRestarts) };
}

/**
 * Require the successor (the anchor's new child) to be SERVING in `adopting`
 * state with the worker adopted and its ack still gated, so a following stop
 * provably exercises adoption instead of killing a not-yet-serving successor.
 */
async function untilAdopting(h, oldChild) {
  await until('successor serving in adopting state', async () => {
    const a = h.anchor();
    if (!a || a.child === oldChild) return false;
    const st = await h.status();
    return !!st && st.daemon?.pid === a.child && st.upgrade?.state === 'adopting'
      && (st.workers || []).some((w) => w.profile === 'it-worker')
      // Two children (ack gate still open) is part of the polled readiness
      // condition, not an immediate assert racing worker readiness.
      && (h.anchor()?.children || []).length >= 2;
  });
}

/**
 * Wait for the unit to leave `active` and assert it is STOPPED — not failed,
 * not activating/auto-restart — with no restart counted.
 */
async function assertStoppedNoRestart(h, before) {
  const p = await until('unit to leave active', () => { const s = h.props(); return s.ActiveState !== 'active' && s.ActiveState !== 'deactivating' ? s : null; }, { timeoutMs: 60_000 });
  assert.equal(p.ActiveState, 'inactive', `unit should be stopped, got ${JSON.stringify(p)}`);
  assert.equal(p.SubState, 'dead', JSON.stringify(p));
  assert.equal(p.Result, 'success', JSON.stringify(p));
  assert.equal(Number(p.NRestarts), before.restarts, `systemd restarted the unit: ${JSON.stringify(p)}`);
}

test('systemd: upgrade-then-stop, stop-during-upgrade, systemctl stop mid-upgrade — unit ends stopped, never restarted', { skip: SKIP || false, timeout: 300_000 }, async (t) => {
  const h = await setup(t);
  // `supervisor add` validates against the hires map in config.json.
  mkdirSync(h.env.C8CTL_NANO_HOME, { recursive: true });
  writeFileSync(join(h.env.C8CTL_NANO_HOME, 'config.json'), JSON.stringify({
    hires: { 'it-worker': { name: 'it-worker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  await t.test('upgrade-then-stop', async () => {
    const before = await bringUp(h, { install: true });
    const oldChild = h.anchor().child;
    h.releaseAck(true); // acks flow freely: the handover completes
    const up = h.cli('upgrade');
    console.log('[upgrade]', up.status, up.stdout, up.stderr);
    ok(up);
    await until('old daemon retired', () => { const a = h.anchor(); return a && a.child !== oldChild && (a.children || []).length === 1; });
    const mid = h.props();
    assert.equal(mid.ActiveState, 'active', `unit must survive the handover: ${JSON.stringify(mid)}`);
    assert.equal(mid.MainPID, before.mainPid, 'the anchor (main pid) must not change across a handover');
    assert.equal(Number(mid.NRestarts), before.restarts);
    ok(h.cli('stop'));
    await assertStoppedNoRestart(h, before);
    assert.equal(existsSync(join(h.env.C8CTL_NANO_HOME, 'supervisor.json')), false, 'stop clears supervisor.json');
  });

  await t.test('stop-during-upgrade (supervisor stop)', async () => {
    const before = await bringUp(h);
    const oldChild = h.anchor().child;
    h.releaseAck(false); // hold the handover open: the worker withholds its ack
    const up = h.cliAsync('upgrade');
    const upDone = new Promise((r) => up.on('exit', r));
    // The handover is open once the anchor has spawned the successor.
    await until('successor spawned', () => { const a = h.anchor(); return a && a.child !== oldChild && (a.children || []).length >= 2; });
    await untilAdopting(h, oldChild);
    const stop = h.cliAsync('stop');
    let stopOut = '';
    stop.stdout.on('data', (d) => { stopOut += d; });
    stop.stderr.on('data', (d) => { stopOut += d; });
    const stopDone = new Promise((r) => stop.on('exit', r));
    // Only release the ack once the daemon has ANSWERED the stop with its draining
    // frame, so the stop provably lands inside the still-gated handover.
    await until('stop draining response', () => /No jobs in flight — stopping|Draining —/.test(stopOut));
    assert.ok((h.anchor()?.children || []).length >= 2, 'handover must still be open when the stop is accepted');
    h.releaseAck(true);
    assert.equal(await stopDone, 0, 'supervisor stop exits 0');
    await assertStoppedNoRestart(h, before);
    await upDone;
  });

  await t.test('stop-during-upgrade (systemctl --user stop)', async () => {
    const before = await bringUp(h);
    const oldChild = h.anchor().child;
    h.releaseAck(false); // hold the handover open: the worker withholds its ack
    const up = h.cliAsync('upgrade');
    const upDone = new Promise((r) => up.on('exit', r));
    await until('successor spawned', () => { const a = h.anchor(); return a && a.child !== oldChild && (a.children || []).length >= 2; });
    await untilAdopting(h, oldChild);
    const stop = spawn('systemctl', ['--user', 'stop', h.unit]);
    const stopDone = new Promise((r) => stop.on('exit', r));
    // Release the ack only once systemd has begun the stop, so it provably lands mid-handover.
    await until('unit deactivating', () => ['deactivating', 'inactive'].includes(h.props().ActiveState));
    h.releaseAck(true);
    assert.equal(await stopDone, 0, 'systemctl --user stop exits 0');
    await assertStoppedNoRestart(h, before);
    await upDone;
  });
});
