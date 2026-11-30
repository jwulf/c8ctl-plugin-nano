// Real legacy-predecessor handover under real systemd (issue #380, follow-up to
// https://github.com/jwulf/c8ctl-plugin-nano/pull/377 and
// https://github.com/jwulf/c8ctl-plugin-nano/pull/379).
//
// `supervisor-systemd.integration.test.mjs` (issue #371) hands over between two
// daemons running the SAME code. Cross-process lock recovery, service-anchor
// signalling and mixed-version handoffs were otherwise covered only through
// helpers. This test installs the `systemd --user` unit with a supervisor from
// a PREVIOUS RELEASE (the published npm tarball, default 1.82.4 — the last
// release before the on-disk stop-intent files of #373, i.e. a predecessor that
// reads only the legacy `supervisor-stop-pending.json`), then hands over to
// THIS checkout via `supervisor upgrade`, and checks:
//
//   1. mixed-version upgrade-then-stop — the anchor (unit MainPID) survives the
//      handover, the successor really runs the new code, and the stop ends the
//      unit `inactive`/`success` with NRestarts unchanged;
//   2. stop durability across a crashed successor — a `supervisor stop` the NEW
//      successor accepted mid-handover is mirrored into the legacy record; the
//      successor is then SIGKILLed before the predecessor retires, and the
//      LEGACY predecessor's rollback must perform that stop (unit stopped, the
//      fleet not recreated) instead of reviving the fleet;
//   3. lock recovery after a crash — a real process crashes (SIGKILL) while
//      holding the pending-stop lock; a stop through a mixed-version handover
//      must still complete and the dead holder's lock must be recovered;
//
// and, for every scenario, that there is no shutdown-signal loop: the daemons'
// logs show a bounded number of stop receipts / forwards, and the unit never
// enters `activating (auto-restart)`.
//
// Deterministic by construction: no sleep decides an outcome. Every wait is a
// bounded poll on observable state (unit properties, the anchor's persisted
// children, the control socket, files). The handover is held open by the idle
// worker stand-in withholding its watchdog-retarget ack until the test creates
// a release file. Lock staleness is made explicit with `utimes` instead of
// waiting out the stale bound on the wall clock.
//
// Opt-in: runs only when NANO_SYSTEMD_IT=1 on Linux with a reachable
// `systemctl --user` (the CI `systemd-it` job). NANO_LEGACY_VERSION picks the
// predecessor release; NANO_LEGACY_DIR points at an already-unpacked legacy
// package (offline runs). Everywhere else it is skipped.
//
// macOS/launchd has no CI runner with a usable per-user launchd domain; the
// equivalent manual check is documented in docs/launchd-legacy-handover.md.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, writeFileSync, readFileSync, rmSync, existsSync, readdirSync, symlinkSync, utimesSync } from 'node:fs';
import { tmpdir, platform as osPlatform } from 'node:os';
import { join, dirname } from 'node:path';
import { createConnection } from 'node:net';
import { createHash } from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';

const repoDir = dirname(fileURLToPath(import.meta.url));
const newPluginPath = join(repoDir, 'c8ctl-plugin.js');
const NEW_VERSION = JSON.parse(readFileSync(join(repoDir, 'package.json'), 'utf8')).version;
const LEGACY_VERSION = process.env.NANO_LEGACY_VERSION || '1.82.4';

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

const ok = (r) => assert.equal(r.status, 0, `exit ${r.status}\nstdout:\n${r.stdout}\nstderr:\n${r.stderr}`);

/** Unpack the previous release next to the test home; reuse this checkout's node_modules. */
function materializeLegacy(W) {
  if (process.env.NANO_LEGACY_DIR) return join(process.env.NANO_LEGACY_DIR, 'c8ctl-plugin.js');
  const dir = join(W, 'legacy');
  mkdirSync(dir, { recursive: true });
  const pack = spawnSync('npm', ['pack', '--silent', `c8ctl-plugin-nano@${LEGACY_VERSION}`], { cwd: dir, encoding: 'utf8', timeout: 120_000 });
  ok(pack);
  const tgz = pack.stdout.trim().split('\n').pop();
  ok(spawnSync('tar', ['xzf', tgz], { cwd: dir, encoding: 'utf8' }));
  const pkg = join(dir, 'package');
  symlinkSync(join(repoDir, 'node_modules'), join(pkg, 'node_modules'), 'dir');
  const v = JSON.parse(readFileSync(join(pkg, 'package.json'), 'utf8')).version;
  assert.equal(v, LEGACY_VERSION);
  assert.notEqual(v, NEW_VERSION, 'the legacy predecessor must report a different version than this checkout');
  return join(pkg, 'c8ctl-plugin.js');
}

// The fake "c8ctl entry". Every `nano supervisor …` verb runs the plugin named
// by the `which` selector file (re-read on every process start), so switching
// the selector between `install` and `upgrade` makes the anchor + first daemon
// the LEGACY release and the upgrade successor THIS checkout — exactly what an
// operator gets by updating the plugin and running `supervisor upgrade`.
// `nano work` is an idle stand-in (as in the #371 test) that arms the real
// parent-death watchdog and withholds its watchdog-retarget ack until released.
function writeEntry(path, selectorPath, releaseAckPath, markerDir) {
  writeFileSync(path, [
    `import { readFileSync } from 'node:fs';`,
    `import { pathToFileURL } from 'node:url';`,
    `const plugin = pathToFileURL(readFileSync(${JSON.stringify(selectorPath)}, 'utf8').trim()).href;`,
    `const argv = process.argv.slice(2);`,
    `if (argv[0] === 'nano' && argv[1] === 'work') {`,
    `  const { installParentDeathWatchdog } = await import(plugin);`,
    `  const dp = Number.parseInt(process.env.NANO_SUPERVISOR_DAEMON_PID ?? '', 10);`,
    `  const wd = installParentDeathWatchdog({ intervalMs: 200, parentPid: Number.isInteger(dp) ? dp : undefined });`,
    `  process.on('SIGUSR2', async () => {`,
    `    const fs = await import('node:fs'); const f = process.env.NANO_SUPERVISOR_ACTIVITY_FILE;`,
    `    let up = 0; try { up = Number.parseInt(fs.readFileSync(f + '.upgrade', 'utf8').trim(), 10); } catch {}`,
    `    if (!(up > 0)) process.exit(0);`,
    `    try { fs.writeFileSync(${JSON.stringify(markerDir)} + '/ack-barrier-' + process.pid, String(up)); } catch {}`,
    `    while (!fs.existsSync(${JSON.stringify(releaseAckPath)})) await new Promise((r) => setTimeout(r, 50));`,
    `    if (wd && wd.retarget(up)) { try { fs.rmSync(f + '.upgrade', { force: true }); fs.writeFileSync(f, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [], watchdogPid: wd.watchedPid() })); } catch {} }`,
    `    else process.exit(0);`,
    `  });`,
    `  try { const fs = await import('node:fs'); const p = await import('node:path'); const f = process.env.NANO_SUPERVISOR_ACTIVITY_FILE; if (f) { fs.mkdirSync(p.dirname(f), { recursive: true }); fs.writeFileSync(f, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [] })); } } catch {}`,
    `  try { (await import('node:fs')).writeFileSync(${JSON.stringify(markerDir)} + '/worker-ready-' + process.pid, '1'); } catch {}`,
    `  setInterval(() => {}, 1 << 30);`,
    `} else {`,
    `  const { commands } = await import(plugin);`,
    `  const flags = {}; const pos = [];`,
    `  for (const a of argv.slice(1)) { if (a.startsWith('--')) flags[a.slice(2)] = true; else pos.push(a); }`,
    `  await commands.nano.handler(pos, flags);`,
    `}`,
  ].join('\n'));
}

async function setup(t) {
  const W = mkdtempSync(join(tmpdir(), 'c8ctl-legacy-it-'));
  const legacyPluginPath = materializeLegacy(W);
  const entry = join(W, 'entry.mjs');
  const selector = join(W, 'which');
  mkdirSync(join(W, 'markers'), { recursive: true });
  writeEntry(entry, selector, join(W, 'release-ack'), join(W, 'markers'));
  const use = (which) => writeFileSync(selector, which === 'legacy' ? legacyPluginPath : newPluginPath);
  const home = join(W, 'home');
  const env = { ...process.env, C8CTL_NANO_HOME: home, C8CTL_NANO_ENTRY: entry };
  delete env.C8CTL_NANO_SERVICE_DIR; // the real ~/.config/systemd/user, which systemd reads
  delete env.NANO_TEST_RUNNER_PID;
  const cli = (...args) => spawnSync(process.execPath, [entry, 'nano', 'supervisor', ...args], { env, encoding: 'utf8', timeout: 120_000 });
  const cliAsync = (...args) => spawn(process.execPath, [entry, 'nano', 'supervisor', ...args], { env, stdio: 'pipe' });
  // Both releases must derive the same unit name for this state home, or the
  // new CLI could not manage the legacy-installed unit.
  const unitOf = async (path) => {
    const mod = await import(`${pathToFileURL(path).href}?unit-probe`);
    const prev = process.env.C8CTL_NANO_HOME;
    process.env.C8CTL_NANO_HOME = home;
    try { return mod.systemdUnitName(); } finally { if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev; }
  };
  const unit = await unitOf(newPluginPath);
  assert.match(unit, /^c8ctl-nano-supervisor-[0-9a-f]{8}\.service$/);
  assert.equal(await unitOf(legacyPluginPath), unit, 'legacy and new releases must agree on the unit name');
  t.after(() => {
    if (process.env.NANO_SYSTEMD_IT_DUMP === '1') {
      const r = spawnSync('sh', ['-c', 'for f in $(find "$1" -name "*.log" -o -name "*.json" | sort); do echo "=== $f"; tail -n 200 "$f"; done', 'sh', home], { encoding: 'utf8' });
      console.log(r.stdout);
    }
    use('new');
    cli('uninstall');
    spawnSync('systemctl', ['--user', 'reset-failed', unit]);
    rmSync(W, { recursive: true, force: true });
  });
  const props = () => {
    const r = spawnSync('systemctl', ['--user', 'show', unit, '-p', 'ActiveState,SubState,Result,NRestarts,MainPID'], { encoding: 'utf8' });
    return Object.fromEntries(r.stdout.trim().split('\n').map((l) => { const i = l.indexOf('='); return [l.slice(0, i), l.slice(i + 1)]; }));
  };
  const anchor = () => { try { return JSON.parse(readFileSync(join(home, 'supervisor-service-anchor.json'), 'utf8')); } catch { return null; } };
  const releaseAck = (on) => { if (on) writeFileSync(join(W, 'release-ack'), '1'); else rmSync(join(W, 'release-ack'), { force: true }); };
  const socketPath = () => {
    try { const s = JSON.parse(readFileSync(join(home, 'supervisor.json'), 'utf8')); if (s?.socket) return s.socket; } catch { /* fall back */ }
    return join(tmpdir(), `c8ctl-nano-sup-${createHash('sha1').update(home).digest('hex').slice(0, 8)}.sock`);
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
  // Every *.log file in the state home as a Map(path -> text). Keyed per file so
  // a scenario baseline is independent of readdir order (hash order on ext4).
  const logFiles = () => {
    const out = new Map();
    const walk = (d) => { let es = []; try { es = readdirSync(d, { withFileTypes: true }); } catch { return; } for (const e of es) { const p = join(d, e.name); if (e.isDirectory()) walk(p); else if (e.name.endsWith('.log')) { try { out.set(p, readFileSync(p)); } catch { /* raced */ } } } };
    walk(home);
    return out;
  };
  // Per-file byte-length baseline for logsSince().
  const logMark = () => new Map([...logFiles()].map(([p, b]) => [p, b.length]));
  // Log text appended since `mark`: each file's bytes past its own baseline;
  // a file absent from the mark is new and counted whole. A file that shrank
  // (rotated/truncated) is counted whole too.
  const logsSince = (mark) => [...logFiles()].map(([p, b]) => {
    const base = mark.get(p) ?? 0;
    return (base <= b.length ? b.subarray(base) : b).toString('utf8');
  }).join('\n');
  // PID-matched markers the worker stand-in publishes: `worker-ready-<pid>`
  // once it has imported its plugin and installed its SIGUSR2 handler, and
  // `ack-barrier-<pid>` once it is parked at the retarget-ack gate.
  const marker = (kind, pid) => Number.isInteger(pid) && pid > 0 && existsSync(join(W, 'markers', `${kind}-${pid}`));
  return { W, marker, home, env, cli, cliAsync, use, unit, props, anchor, status, releaseAck, logMark, logsSince };
}

/** Install/start the unit on the LEGACY release and add one idle worker. */
async function bringUpLegacy(h, { install = false } = {}) {
  h.use('legacy');
  if (install) ok(h.cli('install'));
  else spawnSync('systemctl', ['--user', 'start', h.unit]);
  await until('unit active', () => h.props().ActiveState === 'active');
  await until('anchor child', () => h.anchor()?.child);
  const st = await until('legacy daemon serving', async () => { const s = await h.status(); return s && s.daemon?.pid === h.anchor()?.child ? s : null; });
  assert.equal(st.daemon.version, LEGACY_VERSION, 'the predecessor must run the previous release');
  ok(h.cli('add', 'it-worker'));
  // Wait for the PID-matched ready marker (plugin imported, handler installed),
  // not just registration: switching the selector before the import would load
  // the checkout's watchdog instead of the legacy one.
  await until('worker ready (plugin imported)', async () => { const s = await h.status(); return !!s && (s.workers || []).some((w) => w.profile === 'it-worker' && h.marker('worker-ready', Number(w.pid))); });
  return { mainPid: h.props().MainPID, restarts: Number(h.props().NRestarts), logMark: h.logMark() };
}

/** Switch the plugin on disk to this checkout and start the upgrade handover. */
async function startMixedUpgrade(h, { hold }) {
  const oldChild = h.anchor().child;
  h.use('new');
  h.releaseAck(!hold);
  const up = h.cliAsync('upgrade');
  let out = '';
  up.stdout.on('data', (d) => { out += d; });
  up.stderr.on('data', (d) => { out += d; });
  const done = new Promise((r) => up.on('exit', (code) => r({ code, out })));
  await until('successor spawned', () => { const a = h.anchor(); return a && a.child !== oldChild; });
  return { oldChild, done };
}

/** The successor (new code) is serving in `adopting` state and the worker is parked at its PID-matched ack barrier. */
async function untilAdopting(h, oldChild) {
  return until('new successor serving in adopting state', async () => {
    const a = h.anchor();
    if (!a || a.child === oldChild) return false;
    const st = await h.status();
    return !!st && st.daemon?.pid === a.child && st.daemon?.version === NEW_VERSION && st.upgrade?.state === 'adopting'
      && (st.workers || []).some((w) => w.profile === 'it-worker' && h.marker('ack-barrier', Number(w.pid)))
      && (a.children || []).length >= 2 ? st : false;
  });
}

async function assertStoppedNoRestart(h, before) {
  const p = await until('unit to leave active', () => { const s = h.props(); return s.ActiveState !== 'active' && s.ActiveState !== 'deactivating' ? s : null; }, { timeoutMs: 60_000 });
  assert.equal(p.ActiveState, 'inactive', `unit should be stopped, got ${JSON.stringify(p)}`);
  assert.equal(p.SubState, 'dead', JSON.stringify(p));
  assert.equal(Number(p.NRestarts), before.restarts, `systemd restarted the unit: ${JSON.stringify(p)}`);
  return p;
}

/**
 * No shutdown-signal loop: within one scenario, each of the (at most two)
 * daemons receives the stop and forwards it at most a bounded number of times.
 * A loop (predecessor ⇄ successor re-signalling, or the anchor re-forwarding)
 * produces an unbounded stream of these lines.
 */
function assertNoSignalLoop(h, before) {
  const text = h.logsSince(before.logMark);
  const count = (re) => (text.match(re) || []).length;
  const received = count(/received (SIGTERM|SIGINT|SIGHUP|stop) —/g);
  // Includes the abort path's `sent SIG… to service anchor/predecessor` sends:
  // repeated shutdown calls bypass the initial `received …` line, so a
  // successor ⇄ anchor feedback loop would otherwise escape every bound.
  const forwarded = count(/forwarded SIG\w+ to predecessor|forwarding the SIG\w+ stop received during the handover|sent SIG\w+ to (service anchor|predecessor) pid/g);
  const deferred = count(/deferring SIG\w+/g);
  assert.ok(received <= 4, `stop received ${received}x — signal loop?\n${text}`);
  assert.ok(forwarded <= 2, `stop forwarded ${forwarded}x — signal loop?\n${text}`);
  assert.ok(deferred <= 2, `stop deferred ${deferred}x — signal loop?\n${text}`);
}

function fleetWorkers(h) {
  try { const f = JSON.parse(readFileSync(join(h.home, 'fleet.json'), 'utf8')); return Array.isArray(f?.workers) ? f.workers : (Array.isArray(f) ? f : []); } catch { return []; }
}

test(`systemd: legacy ${LEGACY_VERSION} → this checkout handover — lock recovery, stop durability, no signal loop`, { skip: SKIP || false, timeout: 600_000 }, async (t) => {
  const h = await setup(t);
  mkdirSync(h.home, { recursive: true });
  writeFileSync(join(h.home, 'config.json'), JSON.stringify({
    hires: { 'it-worker': { name: 'it-worker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  await t.test('mixed-version upgrade-then-stop', async () => {
    const before = await bringUpLegacy(h, { install: true });
    const { oldChild, done } = await startMixedUpgrade(h, { hold: false });
    const up = await done;
    assert.equal(up.code, 0, `upgrade failed:\n${up.out}`);
    await until('legacy daemon retired', () => { const a = h.anchor(); return a && a.child !== oldChild && (a.children || []).length === 1; });
    const st = await until('new daemon serving', async () => { const s = await h.status(); return s && s.daemon?.pid === h.anchor()?.child ? s : null; });
    assert.equal(st.daemon.version, NEW_VERSION, 'the successor must run this checkout');
    const mid = h.props();
    assert.equal(mid.ActiveState, 'active', `unit must survive the handover: ${JSON.stringify(mid)}`);
    assert.equal(mid.MainPID, before.mainPid, 'the (legacy) anchor must not change across a handover');
    assert.equal(Number(mid.NRestarts), before.restarts);
    ok(h.cli('stop'));
    const p = await assertStoppedNoRestart(h, before);
    assert.equal(p.Result, 'success', JSON.stringify(p));
    assertNoSignalLoop(h, before);
  });

  await t.test('stop durability: a stop the new successor accepted survives its crash (legacy rollback stops)', async () => {
    const before = await bringUpLegacy(h);
    const { oldChild, done } = await startMixedUpgrade(h, { hold: true });
    await untilAdopting(h, oldChild);
    const successor = h.anchor().child;
    const stop = h.cliAsync('stop');
    let stopOut = '';
    stop.stdout.on('data', (d) => { stopOut += d; });
    stop.stderr.on('data', (d) => { stopOut += d; });
    const stopDone = new Promise((r) => stop.on('exit', r));
    await until('stop accepted by the successor', () => /No jobs in flight — stopping|Draining —/.test(stopOut));
    // The accepted stop must be durable where the LEGACY predecessor reads it.
    const rec = await until('legacy stop record', () => { try { return JSON.parse(readFileSync(join(h.home, 'supervisor-stop-pending.json'), 'utf8')); } catch { return null; } });
    assert.equal(rec.successorPid, successor);
    assert.equal(rec.predecessorPid, oldChild);
    assert.equal(rec.clearFleet, true, 'an explicit stop clears the fleet');
    // Crash the successor before the predecessor retires: the predecessor rolls back.
    process.kill(successor, 'SIGKILL');
    h.releaseAck(true);
    await stopDone;
    await assertStoppedNoRestart(h, before);
    assert.deepEqual(fleetWorkers(h), [], 'rollback must not recreate the fleet the stop cleared');
    assertNoSignalLoop(h, before);
    await done;
  });

  await t.test('lock recovery: a crashed holder\'s pending-stop lock does not block a mixed-version stop', async () => {
    const before = await bringUpLegacy(h);
    // A real process crashes (SIGKILL) while it holds the pending-stop lock.
    const crash = spawnSync(process.execPath, ['--input-type=module', '-e',
      `const m = await import(${JSON.stringify(pathToFileURL(newPluginPath).href)}); m.withPendingStopLock(() => process.kill(process.pid, 'SIGKILL'));`],
    { env: h.env, encoding: 'utf8', timeout: 60_000 });
    assert.equal(crash.signal, 'SIGKILL', `lock holder must crash: ${crash.stderr}`);
    const lock = join(h.home, 'supervisor-stop-pending.json.lock');
    assert.ok(existsSync(lock), 'the crashed holder leaves its lock behind');
    // Keep the lock FRESH (mtime in the future): it must not be broken by the
    // age bound, only by the mirror's dead-owner recovery, which the daemon
    // logs on that path alone (asserted below).
    const fut = new Date(Date.now() + 3600_000);
    utimesSync(lock, fut, fut);
    const { oldChild, done } = await startMixedUpgrade(h, { hold: true });
    await untilAdopting(h, oldChild);
    const stop = h.cliAsync('stop');
    let stopOut = '';
    stop.stdout.on('data', (d) => { stopOut += d; });
    stop.stderr.on('data', (d) => { stopOut += d; });
    const stopDone = new Promise((r) => stop.on('exit', r));
    await until('stop accepted by the successor', () => /No jobs in flight — stopping|Draining —/.test(stopOut));
    // The stale lock must not prevent publishing the LEGACY record: a legacy
    // rollback can only recover the accepted stop from it.
    const rec = await until('legacy stop record despite the crashed holder lock', () => { try { const r = JSON.parse(readFileSync(join(h.home, 'supervisor-stop-pending.json'), 'utf8')); return r && r.successorPid === h.anchor()?.child ? r : null; } catch { return null; } });
    assert.equal(rec.predecessorPid, oldChild);
    assert.equal(rec.clearFleet, true, 'an explicit stop clears the fleet');
    h.releaseAck(true);
    assert.equal(await stopDone, 0, `supervisor stop exits 0:\n${stopOut}`);
    const p = await assertStoppedNoRestart(h, before);
    assert.equal(p.Result, 'success', JSON.stringify(p));
    assert.match(h.logsSince(before.logMark), /legacy pending-stop mirror recovered a crashed holder's lock/, 'the legacy-mirror lock recovery path must have run');
    assert.ok(!existsSync(lock), 'the crashed holder\'s lock was recovered');
    assert.deepEqual(fleetWorkers(h), [], 'the stop cleared the fleet');
    assertNoSignalLoop(h, before);
    await done;
  });

  await t.test('signal stop through the service anchor during adoption, with a live mirror-lock holder', async () => {
    const before = await bringUpLegacy(h);
    // A LIVE process holds the pending-stop lock (parked until released), so
    // the successor's mirror write contends with it while the stop signal is
    // being forwarded. The holder never refreshes the lock, so it pushes the
    // lock's mtime past the test's deadline: the age-based stale check must not
    // let the mirror break a LIVE holder's lock and skip the contended path.
    const lockRelease = join(h.W, 'lock-release');
    const lockHeld = join(h.W, 'lock-held');
    const holder = spawn(process.execPath, ['--input-type=module', '-e',
      `import { existsSync, writeFileSync, utimesSync } from 'node:fs'; const m = await import(${JSON.stringify(pathToFileURL(newPluginPath).href)}); const s = new Int32Array(new SharedArrayBuffer(4)); m.withPendingStopLock(() => { const fut = Date.now() / 1000 + 3600; utimesSync(${JSON.stringify(join(h.home, 'supervisor-stop-pending.json.lock'))}, fut, fut); writeFileSync(${JSON.stringify(lockHeld)}, String(process.pid)); while (!existsSync(${JSON.stringify(lockRelease)})) Atomics.wait(s, 0, 0, 50); });`],
    { env: h.env, stdio: 'ignore' });
    const holderExit = new Promise((r) => holder.on('exit', r));
    t.after(() => { try { writeFileSync(lockRelease, '1'); } catch { /* reaped */ } try { holder.kill('SIGKILL'); } catch { /* gone */ } });
    await until('live lock holder', () => existsSync(lockHeld));
    const { oldChild, done } = await startMixedUpgrade(h, { hold: true });
    await untilAdopting(h, oldChild);
    // Stop via the service manager: systemd signals the anchor (MainPID),
    // which must forward to the daemons without re-signalling itself.
    const stop = spawn('systemctl', ['--user', 'stop', h.unit], { stdio: 'ignore' });
    const stopDone = new Promise((r) => stop.on('exit', r));
    await until('stop signal forwarded during the handover', () => /forwarded SIG\w+|forwarding the SIG\w+ stop received during the handover|deferring SIG\w+/.test(h.logsSince(before.logMark)));
    // Contention must actually have been observed: this line is logged ONLY on
    // the mirror's live-holder path. The holder acked (lockHeld) before the
    // stop was sent and is released only after this line appears, so the
    // test cannot pass on the uncontended path.
    await until('mirror write contended with the live lock holder', () => /legacy pending-stop mirror contended: lock held by a live holder/.test(h.logsSince(before.logMark)));
    assert.ok(existsSync(lockHeld) && !existsSync(lockRelease), 'the holder still held the lock when contention was observed');
    writeFileSync(lockRelease, '1');
    await holderExit;
    h.releaseAck(true);
    await stopDone;
    await assertStoppedNoRestart(h, before);
    const text = h.logsSince(before.logMark);
    assert.match(text, /received (SIGTERM|SIGINT|SIGHUP) —/, 'the signal path must have been exercised');
    assertNoSignalLoop(h, before);
    await done;
  });
});
