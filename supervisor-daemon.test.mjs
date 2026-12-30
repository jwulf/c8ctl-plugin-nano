// Integration test for the supervisor daemon lifecycle: it spawns the real
// detached daemon, drives it over the control socket, and verifies add /
// status / remove / stop end-to-end — without a broker. A fake "c8ctl entry"
// shim stands in for the CLI: for `nano supervisor __daemon` it runs the real
// exported daemon; for `nano work <profile>` it is an idle worker stand-in
// (so no createClient/broker is needed).
import { supervisorSource } from './test-support/supervisor-source.mjs';
import './test-support/hermetic-service.mjs'; // issue #325: no real LaunchAgents/units
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, readdirSync, rmSync, statSync, existsSync } from 'node:fs';
import { tmpdir, platform as osPlatform } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createConnection } from 'node:net';
import { spawnSync } from 'node:child_process';

process.env.NANO_TEST_RUNNER_PID = String(process.pid); // #338: shim daemons self-reap

const here = dirname(fileURLToPath(import.meta.url));
const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

// Extract the `--name <id>` value from a recorded argv array (null if absent).
function argvName(argv) {
  if (!Array.isArray(argv)) return null;
  const i = argv.indexOf('--name');
  return i !== -1 && i + 1 < argv.length ? argv[i + 1] : null;
}

// Read the argv a shim child recorded for a given pid. The file is written on
// the child's first tick after spawn (atomically — temp + rename), so a present
// file is always complete; we poll until it appears.
//
// Under full-suite concurrency several children spawn at once and their argv
// files land staggered, so a pid-keyed read can miss and a naive "scan the dir"
// fallback could return a *different* worker's argv (tripping the `--name`
// assertion). To stay race-free we key on the worker's stable identity: pass
// `expectedId` and we only ever return a record whose `--name` matches it — the
// exact-pid file is preferred, but a scan fallback also validates identity so a
// slow/pid-drifted child is never confused with a sibling. `expectedId` is
// optional; without it (single-child callers) we keep the single-file fallback.
async function readChildArgv(dir, pid, expectedId = null) {
  for (let i = 0; i < 60; i++) {
    // Preferred: the child's own pid-keyed record. Accept it only if it matches
    // the expected identity (guards against stale/pid-reused files).
    try {
      const rec = JSON.parse(readFileSync(join(dir, `${pid}.json`), 'utf8'));
      if (expectedId == null || argvName(rec) === expectedId) return rec;
    } catch { /* not yet */ }
    // Fallback: scan the dir. With an expected id, return the record whose
    // `--name` matches it (never a sibling's argv). Without one, fall back to
    // the sole recorded child only (the single-worker callers).
    try {
      const files = readdirSync(dir);
      if (expectedId != null) {
        for (const f of files) {
          try {
            const rec = JSON.parse(readFileSync(join(dir, f), 'utf8'));
            if (argvName(rec) === expectedId) return rec;
          } catch { /* partial/absent — skip */ }
        }
      } else if (files.length === 1) {
        return JSON.parse(readFileSync(join(dir, files[0]), 'utf8'));
      }
    } catch { /* dir not created yet */ }
    await sleep(50);
  }
  return null;
}

// Restore an env var to its prior value (or unset it if it was unset), so a
// test never clobbers a variable the runner/developer set before it ran.
// #378: deterministic lock timing — a virtual clock whose sleep() advances
// time instantly, so contention/deadline tests never depend on the scheduler.
function installVirtualLockClock(mod) {
  let t = Date.now();
  const clock = { now: () => t, sleep: (ms) => { t += Math.max(1, ms); }, restore: null };
  clock.restore = mod.setPendingStopLockClock(clock);
  return clock;
}
function restoreEnv(key, prev) {
  if (prev === undefined) delete process.env[key];
  else process.env[key] = prev;
}

// Build a fake "c8ctl entry" shim: routes `nano supervisor __daemon` to the
// real exported daemon and `nano work` to a dependency-free stand-in. Every
// idle stand-in arms the *real* exported parent-death watchdog (the same one
// workAgent installs for a supervised worker), watching the daemon pid the
// spawn recorded in NANO_SUPERVISOR_DAEMON_PID. On Unix this is what keeps
// these integration tests from leaking workers: if the daemon — or the whole
// test runner — dies ungracefully (SIGKILL / crash / a killed `node --test`, so
// `t.after` never runs), the stand-in self-reaps instead of orphaning to init.
// (The watchdog is a no-op on win32, where these tests do not run the detached
// daemon path.) A fast intervalMs keeps the reap prompt. Options: `recordArgv`
// also records the child's own argv to `<workArgvDir>/<pid>.json` (so tests can
// assert on spawn flags); `ignoreSigterm` traps SIGTERM to force the daemon's
// SIGKILL path on restart; `crash` exits immediately (code 1) with no watchdog;
// `crashCode` exits immediately with a SPECIFIC code (e.g. 78 = EX_CONFIG) so a
// test can model a non-restartable configuration failure.
function writeShim(shimPath, { recordArgv = false, workArgvDir = null, ignoreSigterm = false, crash = false, crashCode = null, busy = null, fakeJob = false } = {}) {
  if (recordArgv && typeof workArgvDir !== 'string') {
    throw new Error('writeShim: recordArgv requires a string workArgvDir path');
  }
  const lines = [];
  if (recordArgv) {
    lines.push(
      `import { writeFileSync, mkdirSync, renameSync } from 'node:fs';`,
      `import { join } from 'node:path';`,
    );
  }
  lines.push(
    `const argv = process.argv.slice(2);`,
    `if (argv[0] === 'nano' && argv[1] === 'supervisor' && argv[2] === '__daemon') {`,
    // #338 hygiene: a test daemon must not outlive the test runner (a killed
    // `node --test` skips t.after). SIGTERM runs the daemon's graceful
    // shutdown, which also removes its control socket from tmpdir.
    `  const rp = Number.parseInt(process.env.NANO_TEST_RUNNER_PID ?? '', 10);`,
    // SIGTERM is ignored mid-upgrade, so keep a bounded hard-exit fallback
    // (removing the socket only if this daemon still owns its inode).
    `  let mod = null; let sockId = null;`,
    `  if (Number.isInteger(rp) && rp > 0) { const t = setInterval(() => { try { process.kill(rp, 0); } catch { clearInterval(t); setTimeout(async () => { try { const fs = await import('node:fs'); const p = mod && mod.getSupervisorSocketPath(); if (p && sockId) { const st = fs.lstatSync(p); if (st.ino === sockId) fs.rmSync(p, { force: true }); } } catch {} process.exit(1); }, 15000).unref(); process.kill(process.pid, 'SIGTERM'); } }, 1000); t.unref(); }`,
    `  mod = await import(${JSON.stringify(pluginUrl)});`,
    `  setTimeout(async () => { try { const fs = await import('node:fs'); sockId = fs.lstatSync(mod.getSupervisorSocketPath()).ino; } catch {} }, 2000).unref();`,
    `  await mod.runSupervisorDaemon();`,
    `} else if (argv[0] === 'nano' && argv[1] === 'work') {`,
  );
  if (recordArgv) {
    lines.push(
      `  try { mkdirSync(${JSON.stringify(workArgvDir)}, { recursive: true }); ` +
      `const dst = join(${JSON.stringify(workArgvDir)}, process.pid + '.json'); ` +
      `const tmp = dst + '.' + process.pid + '.tmp'; ` +
      `writeFileSync(tmp, JSON.stringify(argv)); renameSync(tmp, dst); } catch {}`,
    );
  }
  if (crash) {
    lines.push(`  process.exit(1); // crash immediately`);
  } else if (crashCode != null) {
    // Exit immediately with a SPECIFIC code (e.g. 78 = EX_CONFIG) to model a
    // non-restartable configuration failure the daemon must NOT restart.
    lines.push(`  process.exit(${Number(crashCode)}); // config-failure exit`);
  } else if (busy) {
    // A "busy" stand-in reports one in-flight job in its activity file (so
    // `supervisor status` counts it), then models the #202 stop contract:
    //   - SIGUSR2 (graceful drain): after `drainMs`, clear the marker and exit 0.
    //   - SIGTERM (force abort): record and exit at once.
    // It records which signal it received to `sigFile`, so a test can prove a
    // drain finished the job vs a force cut it short.
    const { drainMs = 300, sigFile, notReady = false, crashOnRespawn = false } = busy;
    // A `notReady` stand-in stamps NO `readyAt`, modelling a replacement whose
    // activation loop never comes up — the supervisor's rolling-reload readiness
    // gate must then advance on its bounded timeout rather than wedge the roll.
    // #331 review: `notReady` omits only LEASING readiness; the SIGUSR2 handler
    // is still armed, so `signalReadyAt` is always published.
    const marker = notReady
      ? `{ pid: process.pid, signalReadyAt: Date.now(), jobs: [{ key: 'J1', type: 'faker:senior', since: Date.now() }] }`
      : `{ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [{ key: 'J1', type: 'faker:senior', since: Date.now() }] }`;
    lines.push(
      `  const { writeFileSync: wf, rmSync: rm, mkdirSync: mk, existsSync: ex, appendFileSync } = await import('node:fs');`,
      `  const { dirname } = await import('node:path');`,
      `  const actFile = process.env.NANO_SUPERVISOR_ACTIVITY_FILE;`,
      `  try { mk(dirname(actFile), { recursive: true }); } catch {}`,
    );
    if (crashOnRespawn) {
      // Model a replacement that FAILS to come up: the first incarnation runs
      // normally, but a per-worker sentinel (keyed on the stable activity-file
      // path) makes every *respawn* exit(1) at once — as if the reloaded child
      // crashed on boot. `reloadWorker` then returns false and `runReload` must
      // abort the rest of the roll (Copilot review on #253). The activity dir is
      // created ABOVE first so the very first worker's sentinel write can't fail
      // with ENOENT (which would let its respawn run healthy instead of crashing).
      lines.push(
        // #340: a surged replacement gets its own per-spawn activity file, so
        // key the sentinel on the stable worker name (\`--name <id>\`) instead.
        `  const nameIdx = argv.indexOf('--name');`,
        `  const sentinel = dirname(actFile) + '/' + (nameIdx >= 0 ? argv[nameIdx + 1] : 'w') + '.spawned';`,
        `  if (ex(sentinel)) { process.exit(1); }`,
        `  try { wf(sentinel, '1'); } catch {}`,
      );
    }
    lines.push(
      `  let ending = false;`,
      `  const endWith = (how, delay) => {`,
      `    if (ending && how !== 'forced') return; ending = true;`,
      `    try { wf(${JSON.stringify(sigFile)}, how); } catch {}`,
      `    setTimeout(() => { try { rm(actFile, { force: true }); } catch {} try { wf(${JSON.stringify(sigFile + '.done')}, how); } catch {} process.exit(0); }, delay);`,
      `  };`,
      // #322: mirror the real worker's ONE-SHOT drain handler (`process.once`) so
      // a second SIGUSR2 would take the default action (terminate) and kill the
      // job — and count drain signals so a test can prove the daemon sent one.
      `  process.once('SIGUSR2', () => { try { appendFileSync(${JSON.stringify(sigFile + '.usr2')}, 'x'); appendFileSync(${JSON.stringify(sigFile + '.usr2.')} + process.pid, 'x'); } catch {} endWith('drained', ${Number(drainMs)}); });`,
      `  process.on('SIGTERM', () => endWith('forced', 0));`,
      // #331 review: publish the marker (signalReadyAt) only AFTER the handler is armed.
      `  try { wf(actFile, JSON.stringify(${marker})); } catch {}`,
      `  const { installParentDeathWatchdog } = await import(${JSON.stringify(pluginUrl)});`,
      `  const dp = Number.parseInt(process.env.NANO_SUPERVISOR_DAEMON_PID ?? '', 10);`,
      `  installParentDeathWatchdog({ intervalMs: 100, parentPid: Number.isInteger(dp) ? dp : undefined });`,
      `  setInterval(() => {}, 1 << 30);`,
    );
  } else {
    if (ignoreSigterm) {
      lines.push(
        `  process.on('SIGTERM', () => {}); // force the SIGKILL path on restart`,
        // #810: tell the test the trap is armed (pid-stamped).
        `  { const { writeFileSync: twf } = await import('node:fs'); twf(${JSON.stringify(join(dirname(shimPath), 'sigterm-trapped'))}, String(process.pid)); }`,
      );
    }
    lines.push(
      `  const { installParentDeathWatchdog } = await import(${JSON.stringify(pluginUrl)});`,
      `  const dp = Number.parseInt(process.env.NANO_SUPERVISOR_DAEMON_PID ?? '', 10);`,
      `  const wd = installParentDeathWatchdog({ intervalMs: 100, parentPid: Number.isInteger(dp) ? dp : undefined });`,
      // #309: mirror the real worker's SIGUSR2 branch — with
      // NANO_SUPERVISOR_UPGRADE_PID set this is a watchdog RETARGET (not a
      // drain): re-arm at the successor and ack by stamping `watchdogPid` on
      // the activity marker (what the old daemon's handoff waits for).
      // #331: install the handler BEFORE stamping the activity marker, and stamp
      // `signalReadyAt` (the dedicated "handler armed" field the handoff gates
      // on) — mirroring the real worker, which arms the handler then stamps
      // `signalReadyAt`. Stamping `readyAt` first let the successor's retarget
      // gate fire before this handler existed, so SIGUSR2 hit Node's default
      // action and killed the stand-in mid-handoff.
      // #340: `fakeJob` makes the idle stand-in report an in-flight job, so a
      // daemon upgrade is proven to adopt a BUSY worker without touching it.
      `  const JOBS = ${JSON.stringify(fakeJob ? '"jobs":[{"key":"J1","type":"faker:senior","since":1}]' : '"jobs":[]')};`,
      `  process.on('SIGUSR2', () => {`,
      `    (async () => {`,
      `    let up = Number.parseInt(process.env.NANO_SUPERVISOR_UPGRADE_PID ?? '', 10);`,
      `    try { const fs = await import('node:fs'); const aaf = process.env.NANO_SUPERVISOR_ACTIVITY_FILE; if (aaf) { const f = Number.parseInt(fs.readFileSync(aaf + '.upgrade', 'utf8').trim(), 10); if (Number.isInteger(f) && f > 0) up = f; } } catch {}`,
      `    if (Number.isInteger(up) && up > 0 && wd && typeof wd.retarget === 'function' && wd.retarget(up)) {`,
      `      try { const { writeFileSync: awf } = await import('node:fs'); const aaf = process.env.NANO_SUPERVISOR_ACTIVITY_FILE; if (aaf) awf(aaf, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [], watchdogPid: wd.watchedPid() }).replace('"jobs":[]', JOBS)); } catch {}`,
      `    } else {`,
      // No upgrade in flight → SIGUSR2 is a graceful DRAIN (the #202 contract):
      // the stand-in has no in-flight job, so it exits at once, exactly like the
      // real worker's gracefulDrain does when its in-flight count is zero.
      `      process.exit(0);`,
      `    }`,
      `    })().catch(() => {});`,
      `  });`,
      // Stamp the activity marker only AFTER the SIGUSR2 handler is armed, and
      // carry `signalReadyAt` so the supervisor's rolling-reload readiness gate
      // (`waitForWorkerReady`) and the upgrade handoff's retarget gate both
      // resolve for this idle stand-in. The real worker stamps `readyAt` once its
      // activation loop is up and `signalReadyAt` once the handler is armed.
      `  try { const { writeFileSync: rwf, mkdirSync: rmk } = await import('node:fs'); const { dirname: rdn } = await import('node:path'); const raf = process.env.NANO_SUPERVISOR_ACTIVITY_FILE; if (raf) { rmk(rdn(raf), { recursive: true }); rwf(raf, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [] }).replace('"jobs":[]', JOBS)); } } catch {}`,
      `  setInterval(() => {}, 1 << 30); // idle keep-alive until the watchdog fires`,
    );
  }
  lines.push(`}`);
  writeFileSync(shimPath, lines.join('\n'));
}

test('supervisor daemon: start → add → status → remove → stop', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-it-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;

  // A profile must exist for `add` to be accepted (the daemon validates against
  // the hires map in config.json).
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  // Fake c8ctl entry: routes the daemon to the real code and `work` to an idle
  // stand-in. The `work` branch records its own argv to `work-argv/<pid>.json`
  // so the test can prove the daemon spawns the child with `--name <w.id>`.
  // Kept dependency-free so it works under `node <shim>`.
  const workArgvDir = join(HOME, 'work-argv');
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { recordArgv: true, workArgvDir });
  process.env.C8CTL_NANO_ENTRY = shim;

  const mod = await import(pluginUrl);

  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  // Start the detached daemon and confirm it answers on the control socket.
  const state = await mod.startSupervisorDaemon();
  assert.ok(state && state.pid, 'daemon should report a pid');
  const st0 = await mod.supervisorRequest({ op: 'status' });
  assert.equal(st0.ok, true);
  assert.equal(st0.workers.length, 0);

  // The control socket must be owner-only (0600) so other local users can't
  // drive the supervisor. (Named pipes on Windows use ACLs, not mode bits.)
  if (osPlatform() !== 'win32') {
    const mode = statSync(mod.getSupervisorSocketPath()).mode & 0o777;
    assert.equal(mode, 0o600, `control socket should be 0600, got ${mode.toString(8)}`);
  }

  // Add a worker and confirm it comes up running. With no explicit name the
  // daemon auto-assigns ‹short-host›-‹profile›-‹random›; the profile is still
  // `faker` (that's the hire it runs).
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker', args: ['--job-timeout', '600000'] });
  assert.equal(added.ok, true);
  assert.match(added.worker.id, /^[a-z0-9._-]+-faker-[0-9a-f]+$/);
  assert.equal(added.worker.profile, 'faker');
  const autoId = added.worker.id;

  // Poll briefly for the child to be observed running.
  let running = false;
  for (let i = 0; i < 20 && !running; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    running = s.workers.length === 1 && s.workers[0].state === 'running' && s.workers[0].pid;
    if (!running) await sleep(100);
  }
  assert.ok(running, 'the added worker should be running');

  // The daemon must spawn the child with `--name <w.id>` so the child's broker
  // workerName matches its supervisor id (the core same-profile-distinctness
  // mechanism). The shim recorded its own argv keyed by pid.
  const childArgv = await readChildArgv(workArgvDir, added.worker.pid, added.worker.id);
  assert.ok(childArgv, 'the child should have recorded its argv');
  const nameIdx = childArgv.indexOf('--name');
  assert.ok(nameIdx !== -1, `child argv should carry --name: ${JSON.stringify(childArgv)}`);
  assert.equal(childArgv[nameIdx + 1], autoId, 'child --name should equal the supervisor id');
  assert.deepEqual(childArgv.slice(0, 3), ['nano', 'work', 'faker'], 'child runs the positional profile');

  // Adding an unknown profile is rejected.
  const bad = await mod.supervisorRequest({ op: 'add', profile: 'nope' });
  assert.equal(bad.ok, false);
  assert.match(bad.error, /no hire/);

  // A top-level `name` names the worker (it runs the positional profile). Add a
  // second same-profile instance under an explicit name to prove co-existence.
  const named = await mod.supervisorRequest({ op: 'add', profile: 'faker', name: 'faker-two' });
  assert.equal(named.ok, true);
  assert.equal(named.worker.id, 'faker-two');
  assert.equal(named.worker.profile, 'faker');

  // Re-using an existing worker name is rejected.
  const dup = await mod.supervisorRequest({ op: 'add', profile: 'faker', name: 'faker-two' });
  assert.equal(dup.ok, false);
  assert.match(dup.error, /already exists/);

  // An explicit name with unsafe chars (here `:`, which would both corrupt the
  // broker `‹name›:‹jobType›` form and collide onto a sanitized log filename) is
  // rejected up-front rather than silently mangled.
  const badName = await mod.supervisorRequest({ op: 'add', profile: 'faker', name: 'faker:1' });
  assert.equal(badName.ok, false);
  assert.match(badName.error, /invalid worker name/);

  // `--name` inside the forwarded work args is rejected: it would fight the
  // supervisor-assigned id. Operators must use the dedicated top-level flag.
  const badArgName = await mod.supervisorRequest({ op: 'add', profile: 'faker', args: ['--name', 'someone-else'] });
  assert.equal(badArgName.ok, false);
  assert.match(badArgName.error, /not inside its work flags/);
  const badArgShort = await mod.supervisorRequest({ op: 'add', profile: 'faker', args: ['-n', 'someone-else'] });
  assert.equal(badArgShort.ok, false);
  assert.match(badArgShort.error, /not inside its work flags/);

  // The persisted state file records worker argv — it must be owner-only.
  if (process.platform !== 'win32') {
    const stMode = statSync(mod.getSupervisorStateFile()).mode & 0o777;
    assert.equal(stMode, 0o600, `supervisor state file should be 0600, got ${stMode.toString(8)}`);
  }

  // Removing by profile resolves to every same-profile worker (both instances).
  const removed = await mod.supervisorRequest({ op: 'remove', target: 'faker' });
  assert.equal(removed.ok, true);
  assert.deepEqual([...removed.removed].sort(), [autoId, 'faker-two'].sort());
  const st1 = await mod.supervisorRequest({ op: 'status' });
  assert.equal(st1.workers.length, 0);

  // Stop the daemon; the state file should be cleared and the pid gone.
  await mod.supervisorRequest({ op: 'stop' });
  let stopped = false;
  for (let i = 0; i < 40 && !stopped; i++) {
    if (!mod.runningSupervisor()) { stopped = true; break; }
    await sleep(100);
  }
  assert.ok(stopped, 'daemon should stop and clear its state');
});

test('supervisor start forwards c8ctl --profile <conn> to spawned workers', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-prof-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  const prevC8ctl = globalThis.c8ctl;
  process.env.C8CTL_NANO_HOME = HOME;

  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  // The `work` stand-in records its own argv so we can prove `supervisor start`
  // threads the ctx `--profile` override all the way into the spawned child.
  const workArgvDir = join(HOME, 'work-argv');
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { recordArgv: true, workArgvDir });
  process.env.C8CTL_NANO_ENTRY = shim;

  // Drive the REAL `supervisor start` handler (not just `withConnectionProfileArg`
  // in isolation): it must thread the handler ctx's global `--profile <conn>`
  // override (distinct from the active session profile) through
  // `reconstructWorkArgs`/`withConnectionProfileArg` into the child argv the
  // daemon spawns (jwulf/c8ctl-plugin-nano#189). A quiet logger keeps the suite
  // output clean; the active profile is set to something the override DIFFERS
  // from, so the forward is the explicit override — not the active profile that
  // #351 pins when no override is given.
  const quiet = { info() {}, warn() {}, error() {}, debug() {}, output() {} };
  globalThis.c8ctl = { activeProfile: 'local', getLogger: () => quiet };

  const mod = await import(pluginUrl);

  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    if (prevC8ctl === undefined) delete globalThis.c8ctl; else globalThis.c8ctl = prevC8ctl;
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  // Pre-start the daemon so the handler's service policy adopts it (Linux path).
  const state = await mod.startSupervisorDaemon();
  assert.ok(state && state.pid, 'daemon should report a pid');

  // `req` is unused by supervisorStartCmd; `flags` carry the worker spec + name,
  // `ctx` carries the global connection-profile override.
  await mod.supervisorStartCmd(
    {},
    { worker: 'faker', name: 'faker-pin' },
    { profile: 'nano-validate' },
  );

  // The named worker should come up running.
  let worker = null;
  for (let i = 0; i < 30 && !worker; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    worker = (s.workers || []).find((w) => w.id === 'faker-pin' && w.state === 'running' && w.pid) || null;
    if (!worker) await sleep(100);
  }
  assert.ok(worker, 'supervisor start should launch the named worker');

  // The child the daemon spawned must carry the forwarded `--profile <conn>`.
  const childArgv = await readChildArgv(workArgvDir, worker.pid, 'faker-pin');
  assert.ok(childArgv, 'the child should have recorded its argv');
  assert.deepEqual(childArgv.slice(0, 3), ['nano', 'work', 'faker'], 'child runs the positional profile');
  const pIdx = childArgv.indexOf('--profile');
  assert.ok(pIdx !== -1, `child argv should forward --profile: ${JSON.stringify(childArgv)}`);
  assert.equal(childArgv[pIdx + 1], 'nano-validate', 'the forwarded --profile must be the ctx override');
});

test('supervisor add forwards c8ctl --profile <conn> to spawned workers', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-addprof-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  const prevC8ctl = globalThis.c8ctl;
  process.env.C8CTL_NANO_HOME = HOME;

  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  // The `work` stand-in records its own argv so we can prove `supervisor add`
  // threads the ctx `--profile` override all the way into the spawned child.
  const workArgvDir = join(HOME, 'work-argv');
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { recordArgv: true, workArgvDir });
  process.env.C8CTL_NANO_ENTRY = shim;

  // Drive the REAL `supervisor add` handler (not just `withConnectionProfileArg`
  // in isolation): `supervisorAddCmd` is a SEPARATE public path from
  // `supervisorStartCmd`, so it must independently thread the handler ctx's
  // global `--profile <conn>` override (distinct from the active session
  // profile) through `reconstructWorkArgs`/`withConnectionProfileArg` into the
  // child argv the daemon spawns (jwulf/c8ctl-plugin-nano#189). The active
  // profile is set to something the override DIFFERS from, so the forward is a
  // genuine per-invocation pin — not a spurious echo.
  const quiet = { info() {}, warn() {}, error() {}, debug() {}, output() {} };
  globalThis.c8ctl = { activeProfile: 'local', getLogger: () => quiet };

  const mod = await import(pluginUrl);

  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    if (prevC8ctl === undefined) delete globalThis.c8ctl; else globalThis.c8ctl = prevC8ctl;
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  // Pre-start the daemon so the handler's service policy adopts it (Linux path).
  const state = await mod.startSupervisorDaemon();
  assert.ok(state && state.pid, 'daemon should report a pid');

  // `req.positional[1]` is the profile that runs; `flags.name` names this
  // worker; `ctx.profile` carries the global connection-profile override.
  await mod.supervisorAddCmd(
    { subcommand: 'supervisor', positional: ['add', 'faker'] },
    { name: 'faker-pin' },
    { profile: 'nano-validate' },
  );

  // The named worker should come up running.
  let worker = null;
  for (let i = 0; i < 30 && !worker; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    worker = (s.workers || []).find((w) => w.id === 'faker-pin' && w.state === 'running' && w.pid) || null;
    if (!worker) await sleep(100);
  }
  assert.ok(worker, 'supervisor add should launch the named worker');

  // The child the daemon spawned must carry the forwarded `--profile <conn>`.
  const childArgv = await readChildArgv(workArgvDir, worker.pid, 'faker-pin');
  assert.ok(childArgv, 'the child should have recorded its argv');
  assert.deepEqual(childArgv.slice(0, 3), ['nano', 'work', 'faker'], 'child runs the positional profile');
  const pIdx = childArgv.indexOf('--profile');
  assert.ok(pIdx !== -1, `child argv should forward --profile: ${JSON.stringify(childArgv)}`);
  assert.equal(childArgv[pIdx + 1], 'nano-validate', 'the forwarded --profile must be the ctx override');
});

test('supervisor daemon: restarts a crashing worker', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-rt-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { flaky: { name: 'flaky', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  // The `work` stand-in exits immediately (code 1) → the daemon must restart it.
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { crash: true });
  process.env.C8CTL_NANO_ENTRY = shim;

  const mod = await import(pluginUrl);
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  await mod.startSupervisorDaemon();
  await mod.supervisorRequest({ op: 'add', profile: 'flaky' });

  // Backoff starts at 1s, so within a few seconds we should see >=1 restart.
  let restarts = 0;
  for (let i = 0; i < 40; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers.length === 1) restarts = s.workers[0].restarts;
    if (restarts >= 1) break;
    await sleep(150);
  }
  assert.ok(restarts >= 1, `crashing worker should be restarted (saw ${restarts})`);

  await mod.supervisorRequest({ op: 'stop' });
});

test('supervisor daemon: does NOT restart a worker that exits on a config failure (thread 4118560521)', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-cfg-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { misconfigured: { name: 'misconfigured', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  // The `work` stand-in exits with NANO_EXIT_CONFIG (78 = EX_CONFIG): a
  // NON-RESTARTABLE configuration failure. The daemon must surface ONE actionable
  // failure and leave the worker down, not restart-loop the identical refusal.
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { crashCode: 78 });
  process.env.C8CTL_NANO_ENTRY = shim;

  const mod = await import(pluginUrl);
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  await mod.startSupervisorDaemon();
  await mod.supervisorRequest({ op: 'add', profile: 'misconfigured' });

  // Give the daemon ample time to (wrongly) restart: a crash-looping worker would
  // bump `restarts` within ~1s (the initial backoff). A config-failed worker must
  // stay at restarts 0, state down, with the configFailed latch set.
  let saw = null;
  for (let i = 0; i < 30; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers.length === 1) saw = s.workers[0];
    // Wait past the first backoff window so a restart WOULD have happened.
    if (i >= 12 && saw) break;
    await sleep(150);
  }
  assert.ok(saw, 'worker present in status');
  assert.equal(saw.restarts, 0, `config-failed worker must NOT be restarted (saw restarts=${saw.restarts})`);
  assert.equal(saw.state, 'down', 'config-failed worker is left down');
  assert.equal(saw.configFailed, true, 'configFailed latch is surfaced in status');

  await mod.supervisorRequest({ op: 'stop' });
});

test('supervisor daemon: restart swaps the child without a spurious restart bump', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-rs-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { steady: { name: 'steady', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  // Idle worker stand-in that ignores SIGTERM, so `restart` must SIGKILL it and
  // the (late) old-child exit must NOT be misattributed to the new child.
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { ignoreSigterm: true });
  process.env.C8CTL_NANO_ENTRY = shim;

  const mod = await import(pluginUrl);
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  await mod.startSupervisorDaemon();
  await mod.supervisorRequest({ op: 'add', profile: 'steady' });
  let first = null;
  for (let i = 0; i < 20; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers[0]?.state === 'running') { first = s.workers[0].pid; break; }
    await sleep(100);
  }
  assert.ok(first, 'worker should be running before restart');

  // #810: `running` only means "spawned". Wait until the stand-in has armed its
  // SIGTERM trap, otherwise SIGTERM's default action kills it at once and the
  // SIGKILL backstop (longer than a plain request deadline) is never exercised.
  let trapped = false;
  for (let i = 0; i < 200 && !trapped; i++) {
    try { trapped = Number(readFileSync(join(HOME, 'sigterm-trapped'), 'utf8')) === first; } catch { /* not yet */ }
    if (!trapped) await sleep(50);
  }
  assert.ok(trapped, 'worker should be ignoring SIGTERM before restart');

  await mod.supervisorRequest({ op: 'restart', target: 'steady' });

  // Give the killed old child's exit event time to (wrongly) fire.
  await sleep(500);
  const s2 = await mod.supervisorRequest({ op: 'status' });
  assert.equal(s2.workers.length, 1, 'exactly one worker after restart (no leaked duplicate)');
  assert.equal(s2.workers[0].state, 'running');
  assert.notEqual(s2.workers[0].pid, first, 'restart should swap in a new child pid');
  assert.equal(s2.workers[0].restarts, 0, 'restart must not be counted as a crash-restart');

  await mod.supervisorRequest({ op: 'stop' });
});

test('supervisor daemon: adopts a live daemon when the state file is missing', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-ad-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, {});
  process.env.C8CTL_NANO_ENTRY = shim;

  const mod = await import(pluginUrl);
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  const first = await mod.startSupervisorDaemon();
  assert.ok(first && first.pid, 'daemon should be up with a pid');

  // Simulate the state file being deleted/cleaned while the daemon still
  // listens on the deterministic socket.
  mod.clearSupervisorState();
  assert.equal(mod.readSupervisorState(), null, 'state file should be gone');

  // A second start must adopt the live daemon over the socket, not spawn another.
  const second = await mod.startSupervisorDaemon();
  assert.equal(second.pid, first.pid, 'should adopt the existing daemon, not spawn a second');

  await mod.supervisorRequest({ op: 'stop' });
});

test('supervisor add --instances N: spawns N distinct auto-named workers, forwarding work flags (not --instances)', async (t) => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-inst-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));

  // Idle `work` stand-in that records its own argv (keyed by pid) so we can prove
  // each spawned child got the forwarded work flag and NOT `--instances`.
  const workArgvDir = join(HOME, 'work-argv');
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { recordArgv: true, workArgvDir });
  process.env.C8CTL_NANO_ENTRY = shim;

  const mod = await import(pluginUrl);
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop' }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  await mod.startSupervisorDaemon();

  // Drive the real CLI handler path: `supervisor add faker --instances 3 --job-timeout 600000`.
  const req = { subcommand: 'supervisor', positional: ['add', 'faker'] };
  await mod.supervisorAddCmd(req, { instances: '3', 'job-timeout': '600000' });

  // Three distinct workers, all running the `faker` profile, each auto-named.
  let workers = [];
  for (let i = 0; i < 30; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    workers = s.workers;
    if (workers.length === 3 && workers.every((w) => w.state === 'running' && w.pid)) break;
    await sleep(100);
  }
  assert.equal(workers.length, 3, 'should have spawned exactly 3 workers');
  const ids = workers.map((w) => w.id);
  assert.equal(new Set(ids).size, 3, `worker ids must be distinct: ${JSON.stringify(ids)}`);
  for (const w of workers) {
    assert.equal(w.profile, 'faker');
    assert.match(w.id, /^[a-z0-9._-]+-faker-[0-9a-f]+$/, `auto-named id expected, got ${w.id}`);
  }

  // Every child got the forwarded `--job-timeout 600000` and its `--name <id>`, but
  // never the `--instances` flag (that is consumed by the CLI, not `nano work`).
  for (const w of workers) {
    const childArgv = await readChildArgv(workArgvDir, w.pid, w.id);
    assert.ok(childArgv, `child argv for ${w.id} should be recorded`);
    assert.deepEqual(childArgv.slice(0, 3), ['nano', 'work', 'faker']);
    assert.ok(!childArgv.includes('--instances'), `child must not receive --instances: ${JSON.stringify(childArgv)}`);
    const jt = childArgv.indexOf('--job-timeout');
    assert.ok(jt !== -1 && childArgv[jt + 1] === '600000', `child should carry --job-timeout 600000: ${JSON.stringify(childArgv)}`);
    const nameIdx = childArgv.indexOf('--name');
    assert.ok(nameIdx !== -1 && childArgv[nameIdx + 1] === w.id, 'child --name should equal its supervisor id');
  }

  await mod.supervisorRequest({ op: 'stop' });
});

// A tiny streaming stop client: opens the control socket, sends `{op:'stop'}`
// (optionally forced), and collects every decoded frame until the terminal
// `stopped` frame (or the socket closes). Returns the frames so a test can
// assert on the drain progress + terminal frame the daemon streamed.
async function stopStream(mod, { force = false, sendAfter = null } = {}) {
  const socketPath = mod.getSupervisorSocketPath();
  const { encodeFrame, decodeFrames } = mod;
  return await new Promise((resolve, reject) => {
    const sock = createConnection(socketPath);
    const frames = [];
    let buf = '';
    let done = false;
    const finish = () => { if (done) return; done = true; try { sock.end(); } catch {} resolve(frames); };
    sock.setEncoding('utf8');
    sock.on('connect', () => {
      sock.write(encodeFrame({ op: 'stop', force }));
      if (sendAfter) setTimeout(() => { try { sock.write(encodeFrame(sendAfter)); } catch {} }, 150);
    });
    sock.on('data', (chunk) => {
      buf += chunk;
      const { frames: fr, rest } = decodeFrames(buf);
      buf = rest;
      for (const f of fr) { frames.push(f); if (f && (f.type === 'stopped' || f.final)) finish(); }
    });
    sock.on('close', () => finish());
    sock.on('error', (err) => { if (!done) { done = true; reject(err); } });
  });
}

function killDaemonsForHome(home) {
  if (osPlatform() === 'win32') return;
  const r = spawnSync('ps', ['-axeww', '-o', 'pid=,command='], { encoding: 'utf8' });
  if (r.status !== 0 || !r.stdout) return;
  for (const line of r.stdout.split('\n')) {
    if (!line.includes('supervisor __daemon')) continue;
    const m = line.match(/C8CTL_NANO_HOME=(\S+)/);
    if (!m || m[1] !== home) continue;
    const pid = Number(line.trim().split(/\s+/)[0]);
    if (pid && pid !== process.pid) { try { process.kill(pid, 'SIGKILL'); } catch {} }
  }
}

async function bootBusyDaemon(t, { drainMs = 300, notReady = false, readyTimeoutMs = null, crashOnRespawn = false } = {}) {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-drain-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  const prevMon = process.env.NANO_SUPERVISOR_MONITOR_MS;
  const prevReadyTimeout = process.env.NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS;
  process.env.C8CTL_NANO_HOME = HOME;
  process.env.NANO_SUPERVISOR_MONITOR_MS = '80'; // keep status broadcasts prompt
  // The reload readiness timeout is read at plugin load in the spawned daemon,
  // which inherits this env — set it BEFORE startSupervisorDaemon so a never-ready
  // replacement's bounded wait is short in the test.
  if (readyTimeoutMs != null) process.env.NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS = String(readyTimeoutMs);
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const sigFile = join(HOME, 'worker-signal.txt');
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { busy: { drainMs, sigFile, notReady, crashOnRespawn } });
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  t.after(async () => {
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch {} }
    // The state file only names the CURRENT daemon: a stop/handoff may have
    // cleared or rewritten it while a daemon for this HOME is still alive, so
    // also reap every daemon whose environment carries this HOME (issue #325).
    killDaemonsForHome(HOME);
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    restoreEnv('NANO_SUPERVISOR_MONITOR_MS', prevMon);
    restoreEnv('NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS', prevReadyTimeout);
    try { rmSync(HOME, { recursive: true, force: true }); } catch {}
  });
  const state = await mod.startSupervisorDaemon();
  assert.ok(state && state.pid, 'daemon should report a pid');
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  // Wait until the busy worker reports its in-flight job.
  let inFlight = 0;
  for (let i = 0; i < 40 && inFlight === 0; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    inFlight = (s.workers || []).reduce((n, w) => n + (w.activity?.jobs?.length || 0), 0);
    if (inFlight === 0) await sleep(50);
  }
  assert.equal(inFlight, 1, 'the busy worker should report one in-flight job');
  return { mod, sigFile };
}

test('supervisor stop (default): drains in-flight work, then stops (issue #202)', async (t) => {
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 250 });
  const frames = await stopStream(mod, { force: false });
  // The daemon announced a DRAIN (not a hard stop) and ended with `stopped`.
  assert.ok(frames.some((f) => f && f.type === 'draining'), `expected a draining frame: ${JSON.stringify(frames)}`);
  assert.ok(frames.some((f) => f && f.type === 'stopped' && f.final), 'expected a terminal stopped frame');
  // The worker finished its job via the graceful drain signal — NOT a force kill.
  assert.ok(existsSync(sigFile), 'the worker should have recorded its stop signal');
  assert.equal(readFileSync(sigFile, 'utf8'), 'drained', 'the worker drained (SIGUSR2), not force-killed');
  // The daemon exited and cleared its state.
  let stopped = false;
  for (let i = 0; i < 40 && !stopped; i++) { if (!mod.runningSupervisor()) { stopped = true; break; } await sleep(50); }
  assert.ok(stopped, 'daemon should stop and clear its state after draining');
});

test('supervisor stop --force: aborts in-flight work immediately (issue #202)', async (t) => {
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 10_000 });
  const frames = await stopStream(mod, { force: true });
  assert.ok(frames.some((f) => f && f.type === 'stopping' && f.force), `expected a forced stopping frame: ${JSON.stringify(frames)}`);
  assert.ok(frames.some((f) => f && f.type === 'stopped' && f.final), 'expected a terminal stopped frame');
  assert.equal(readFileSync(sigFile, 'utf8'), 'forced', 'the worker was force-aborted (SIGTERM)');
});

test('supervisor stop: a force request escalates an in-progress drain (issue #202)', async (t) => {
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 10_000 });
  // Start a drain (which would otherwise wait ~10s), then escalate with force.
  const frames = await stopStream(mod, { force: false, sendAfter: { op: 'stop', force: true } });
  assert.ok(frames.some((f) => f && f.type === 'draining'), 'drain started first');
  assert.ok(frames.some((f) => f && f.type === 'stopped' && f.final), 'the escalated stop completed');
  assert.equal(readFileSync(sigFile, 'utf8'), 'forced', 'the escalation force-aborted the draining worker');
});

test('supervisor remove (force:false): drains a worker without killing it (issue #202)', async (t) => {
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 200 });
  const before = await mod.supervisorRequest({ op: 'status' });
  const id = before.workers[0].id;
  // Drain-remove: the daemon acks immediately; the worker finishes its job and
  // then disappears from status once it exits.
  const res = await mod.supervisorRequest({ op: 'remove', target: id, force: false });
  assert.equal(res.ok, true);
  assert.equal(res.draining, true, 'a force:false remove is a drain');
  let gone = false;
  for (let i = 0; i < 60 && !gone; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    gone = !(s.workers || []).some((w) => w.id === id);
    if (!gone) await sleep(50);
  }
  assert.ok(gone, 'the drained worker should be removed from status');
  assert.equal(readFileSync(sigFile, 'utf8'), 'drained', 'the worker drained (SIGUSR2), not force-killed');
  // The daemon itself stays up (only the worker was removed).
  assert.ok(mod.runningSupervisor(), 'the daemon should keep running after a drain-remove');
  await mod.supervisorRequest({ op: 'stop', force: true });
});

// A tiny streaming reload client: opens the control socket, sends `{op:'reload'}`
// (with a target token or targets array), and collects every decoded frame
// until the terminal `reloaded` frame (or the socket closes). Returns the frames
// so a test can assert on the rolling progress + terminal frame.
async function reloadStream(mod, { target = 'all', targets = null } = {}) {
  const socketPath = mod.getSupervisorSocketPath();
  const { encodeFrame, decodeFrames } = mod;
  return await new Promise((resolve, reject) => {
    const sock = createConnection(socketPath);
    const frames = [];
    let buf = '';
    let done = false;
    const finish = () => { if (done) return; done = true; try { sock.end(); } catch {} resolve(frames); };
    sock.setEncoding('utf8');
    sock.on('connect', () => {
      sock.write(encodeFrame(targets ? { op: 'reload', targets } : { op: 'reload', target }));
    });
    sock.on('data', (chunk) => {
      buf += chunk;
      const { frames: fr, rest } = decodeFrames(buf);
      buf = rest;
      for (const f of fr) { frames.push(f); if (f && (f.type === 'reloaded' || f.final)) finish(); }
    });
    sock.on('close', () => finish());
    sock.on('error', (err) => { if (!done) { done = true; reject(err); } });
  });
}

test('supervisor reload: gracefully drains and respawns a worker to adopt new code', async (t) => {
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 150 });
  const before = await mod.supervisorRequest({ op: 'status' });
  assert.equal(before.workers.length, 1);
  const id = before.workers[0].id;
  const oldPid = before.workers[0].pid;

  const frames = await reloadStream(mod, { target: 'all' });
  // The daemon announced a rolling reload and ended with a terminal frame that
  // lists the reloaded worker.
  assert.ok(frames.some((f) => f && f.type === 'reloading'), `expected a reloading frame: ${JSON.stringify(frames)}`);
  const term = frames.find((f) => f && f.type === 'reloaded' && f.final);
  assert.ok(term, 'expected a terminal reloaded frame');
  assert.deepEqual(term.reloaded, [id], 'the terminal frame should list the reloaded worker');

  // A successful reload broadcasts the per-worker `worker-reload` progress event
  // (gated on the final success gate, #253 review) so the streaming client can
  // print `reloaded "…" (adopted new code)` for a genuinely-adopted worker.
  assert.ok(
    frames.some((f) => f && f.event === 'worker-reload' && f.id === id),
    'a successful reload should broadcast a per-worker worker-reload progress event',
  );

  // The worker adopted new code by DRAINING (SIGUSR2 — finished its job), never
  // a force kill.
  assert.equal(readFileSync(sigFile, 'utf8'), 'drained', 'the worker drained (SIGUSR2), not force-killed');

  // Exactly one worker remains (no leaked duplicate), with a NEW pid (respawned
  // → re-read the plugin from disk) and restarts still 0 (a reload is not a
  // crash-restart).
  let after = null;
  for (let i = 0; i < 40; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers.length === 1 && s.workers[0].state === 'running' && s.workers[0].pid && s.workers[0].pid !== oldPid) { after = s.workers[0]; break; }
    await sleep(50);
  }
  assert.ok(after, 'the worker should be running again under a new pid after reload');
  assert.equal(after.id, id, 'the worker keeps its id across a reload');
  assert.equal(after.restarts, 0, 'a reload must not be counted as a crash-restart');

  // The daemon itself stays up and its state file is intact — a reload is not a
  // stop.
  assert.ok(mod.runningSupervisor(), 'the daemon should keep running after a reload');
  await mod.supervisorRequest({ op: 'stop', force: true });
});

test('supervisor stop during an in-progress reload drain does not kill the in-flight job (issue #322)', async (t) => {
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 1500 });
  const before = await mod.supervisorRequest({ op: 'status' });
  const oldPid = before.workers[0].pid;
  // Start a reload (drains the busy worker), then a graceful stop mid-drain.
  const reloadP = reloadStream(mod, { target: 'all' }).catch(() => []);
  for (let i = 0; i < 400 && !existsSync(sigFile); i++) await sleep(25);
  assert.ok(existsSync(sigFile), 'the reload should have started draining the worker');
  const frames = await stopStream(mod, { force: false });
  await reloadP;
  assert.ok(frames.some((f) => f && f.type === 'stopped' && f.final), 'the stop completed');
  // The daemon joined the reload's drain: exactly ONE drain signal reached the
  // worker (a second SIGUSR2 would terminate it mid-job), and it finished its job.
  // #340: the reload surges a replacement first, so the stop drains BOTH the
  // old child (joined the reload's drain) and the replacement — but each
  // process must receive exactly ONE drain signal.
  assert.equal(readFileSync(`${sigFile}.usr2.${oldPid}`, 'utf8'), 'x', 'exactly one drain signal must reach the old worker');
  assert.equal(readFileSync(sigFile, 'utf8'), 'drained', 'the worker drained, not force-killed');
  assert.ok(existsSync(`${sigFile}.done`), 'the worker must finish its in-flight job (not be terminated mid-drain)');
  assert.equal(readFileSync(`${sigFile}.done`, 'utf8'), 'drained');
  let dead = false;
  for (let i = 0; i < 40 && !dead; i++) { try { process.kill(oldPid, 0); await sleep(50); } catch { dead = true; } }
  assert.ok(dead, 'the drained worker exited');
});

test('supervisor reload: rolls the whole fleet, giving every worker a fresh pid', async (t) => {
  const { mod } = await bootBusyDaemon(t, { drainMs: 120 });
  // Add a second busy worker so the reload is a genuine rolling pass.
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  // Wait for both to be running.
  let before = [];
  for (let i = 0; i < 40; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers.length === 2 && s.workers.every((w) => w.state === 'running' && w.pid)) { before = s.workers; break; }
    await sleep(50);
  }
  assert.equal(before.length, 2, 'two workers should be running before reload');
  const oldPids = new Map(before.map((w) => [w.id, w.pid]));

  const frames = await reloadStream(mod, { target: 'all' });
  const term = frames.find((f) => f && f.type === 'reloaded' && f.final);
  assert.ok(term, 'expected a terminal reloaded frame');
  assert.equal(term.reloaded.length, 2, 'both workers should have been reloaded');

  // Both workers survive (count unchanged) with fresh pids.
  let after = [];
  for (let i = 0; i < 60; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers.length === 2 && s.workers.every((w) => w.state === 'running' && w.pid && w.pid !== oldPids.get(w.id))) { after = s.workers; break; }
    await sleep(50);
  }
  assert.equal(after.length, 2, 'exactly two workers after a fleet reload (no leaks)');
  for (const w of after) {
    assert.notEqual(w.pid, oldPids.get(w.id), `worker ${w.id} should have a new pid after reload`);
    assert.equal(w.restarts, 0, 'reload is not a crash-restart');
  }
  await mod.supervisorRequest({ op: 'stop', force: true });
});

test('supervisor reload: a never-ready replacement keeps the old worker and fails the roll (#340)', async (t) => {
  // The replacement never stamps `readyAt`, so the readiness gate times out
  // (short here). Surge-then-drain must NOT drain the old worker: it stays the
  // live, serving child (same pid), the replacement is killed, and the terminal
  // frame reports the failure instead of advancing anyway.
  const { mod, sigFile } = await bootBusyDaemon(t, { drainMs: 100, notReady: true, readyTimeoutMs: 300 });
  const before = await mod.supervisorRequest({ op: 'status' });
  assert.equal(before.workers.length, 1);
  const id = before.workers[0].id;
  const oldPid = before.workers[0].pid;

  const started = Date.now();
  const frames = await reloadStream(mod, { target: 'all' });
  const elapsed = Date.now() - started;
  const term = frames.find((f) => f && f.type === 'reloaded' && f.final);
  assert.ok(term, 'expected a terminal reloaded frame even when the replacement never reports ready');
  assert.equal(term.ok, false, 'a never-ready replacement fails the roll');
  assert.deepEqual(term.reloaded, [], 'the never-ready worker is not counted as reloaded');
  assert.deepEqual(term.skipped, [id]);
  assert.ok(Array.isArray(term.failed) && term.failed.some((f) => f.id === id && /never became ready/.test(f.reason)), `failure reported: ${JSON.stringify(term.failed)}`);
  assert.ok(elapsed < 15000, `reload should fail on the bounded timeout, took ${elapsed}ms`);
  // (sigFile may say 'forced' — that is the abandoned REPLACEMENT being killed.)
  assert.ok(!existsSync(`${sigFile}.usr2.${oldPid}`), 'the old worker must NOT have been drained');

  const after = await mod.supervisorRequest({ op: 'status' });
  assert.equal(after.workers.length, 1);
  assert.equal(after.workers[0].pid, oldPid, 'the old worker keeps serving under its original pid');
  assert.equal(after.workers[0].state, 'running');
  assert.ok(mod.runningSupervisor(), 'the daemon should keep running after a failed reload');
  // #347: the rollback must have detached the retirement watcher and re-armed
  // the restored child's exit handler — killing it must trigger an auto-restart
  // under a NEW pid (a leaked retirement listener would swallow the exit).
  process.kill(oldPid, 'SIGKILL');
  let restarted = null;
  for (let i = 0; i < 200 && !restarted; i++) {
    await sleep(50);
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = s.workers.find((x) => x.id === id);
    if (w && w.pid && w.pid !== oldPid && w.state === 'running') restarted = w;
  }
  assert.ok(restarted, 'the restored child must auto-restart after it dies');
  assert.equal((await mod.supervisorRequest({ op: 'status' })).workers.length, 1, 'no leaked replacement/retiree entry');
  await mod.supervisorRequest({ op: 'stop', force: true });
});

test('supervisor reload: a failed replacement aborts the roll (canary) and is reported as a partial failure', async (t) => {
  // Both workers crash on RESPAWN (a per-worker sentinel makes the reloaded child
  // exit 1 on boot). When the first worker's replacement fails, `reloadWorker`
  // returns false and `runReload` must ABORT the rest of the pass rather than
  // drain the next worker on top of the gap — so the second worker is left
  // untouched (original pid) and the terminal frame reports a partial failure
  // (`ok:false`, remaining ids skipped). #253 review (suppressed advisories).
  // A large readiness timeout does NOT slow this test: `waitForWorkerReady`
  // returns EARLY the moment the replacement exits, so the crash resolves the
  // gate at once. The generous bound only guarantees the (slow, cold) node boot
  // reaches the sentinel-crash BEFORE the timeout — otherwise a still-booting
  // child would be counted as a best-effort timeout-success and the failure path
  // wouldn't be exercised deterministically.
  const { mod } = await bootBusyDaemon(t, { drainMs: 60, crashOnRespawn: true, readyTimeoutMs: 10_000 });
  await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  // Wait until BOTH workers are up with pids.
  let before = null;
  for (let i = 0; i < 60; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (s.workers.length === 2 && s.workers.every((w) => w.pid)) { before = s; break; }
    await sleep(50);
  }
  assert.ok(before, 'both workers should be up before the reload');
  const pidById = new Map(before.workers.map((w) => [w.id, w.pid]));

  const frames = await reloadStream(mod, { target: 'all' });
  const term = frames.find((f) => f && f.type === 'reloaded' && f.final);
  assert.ok(term, 'expected a terminal reloaded frame');
  assert.equal(term.ok, false, 'a failed reload must make the terminal frame a partial failure (ok:false)');
  assert.equal(term.reloaded.length, 0, 'the crashing replacement is not counted as reloaded');
  assert.equal(term.skipped.length, 2, 'the failed worker AND the not-yet-rolled worker are both skipped (roll aborted)');
  assert.deepEqual([...term.skipped].sort(), [...pidById.keys()].sort(), 'both worker ids appear in skipped');

  // The per-worker `worker-reload` progress event is gated on the final success
  // gate, so a reload that FAILS (crash/spawn-fail) must NOT broadcast it — a
  // spawn-time broadcast would let the streaming client print `reloaded "…"
  // (adopted new code)` for a worker that actually ended up skipped (#253 review).
  assert.ok(
    !frames.some((f) => f && f.event === 'worker-reload'),
    'a failed reload must not broadcast a per-worker worker-reload progress event',
  );

  // #340: surge-then-drain never drains a worker whose replacement failed, so
  // no worker was drained at all.
  // (Legacy note) Exactly one worker was drained (the first, which then crashed on respawn);
  // the other must be UNTOUCHED — still on its original pid — proving the roll
  // aborted instead of draining it too.
  const after = await mod.supervisorRequest({ op: 'status' });
  const untouched = after.workers.filter((w) => w.pid && w.pid === pidById.get(w.id));
  assert.equal(untouched.length >= 1, true, 'at least one worker must be left untouched (roll aborted before draining it)');
  assert.ok(mod.runningSupervisor(), 'the daemon should keep running after an aborted reload');
  await mod.supervisorRequest({ op: 'stop', force: true });
});

test('supervisor status: surfaces the on-disk plugin version', async (t) => {
  const { mod } = await bootBusyDaemon(t, { drainMs: 120 });
  const s = await mod.supervisorRequest({ op: 'status' });
  assert.ok(s.ok, 'status should succeed');
  assert.ok(typeof s.pluginVersion === 'string' && s.pluginVersion.length > 0, 'status frame carries the on-disk plugin version');
  assert.equal(s.pluginVersion, s.daemon.version, 'with no update on disk the running daemon and on-disk versions match');
  await mod.supervisorRequest({ op: 'stop', force: true });
});

test('formatSupervisorStatus: renders the update-available reload hint when the on-disk version differs', async () => {
  const mod = await import(pluginUrl);
  // On-disk plugin has advanced past the running daemon → the mismatch branch
  // must render the operator-visible "update available … run `… supervisor reload`"
  // hint. Pass pluginVersion explicitly so the render is deterministic (no
  // dependency on the repo's actual package version).
  const stale = mod.formatSupervisorStatus({
    daemon: { pid: 999999999, version: '1.0.0', socket: '/tmp/sock' },
    pluginVersion: '1.1.0',
    workers: [],
  });
  assert.match(stale, /on disk:\s+1\.1\.0/, 'the on-disk version is shown');
  assert.match(stale, /update available/, 'the update-available warning is rendered');
  assert.match(stale, /supervisor reload/, 'the reload hint names the reload command');

  // Matching versions → NO warning line at all (guards against a regression that
  // inverts or drops the `!==` check and warns on every status).
  const current = mod.formatSupervisorStatus({
    daemon: { pid: 999999999, version: '1.1.0', socket: '/tmp/sock' },
    pluginVersion: '1.1.0',
    workers: [],
  });
  assert.doesNotMatch(current, /on disk:/, 'no on-disk line when versions match');
  assert.doesNotMatch(current, /update available/, 'no update-available warning when versions match');
});

test('formatSupervisorStatus: renders a rolling-reload progress line while a reload is in progress', async () => {
  const mod = await import(pluginUrl);
  const rolling = mod.formatSupervisorStatus({
    daemon: { pid: 999999999, version: '1.0.0', socket: '/tmp/sock' },
    pluginVersion: '1.1.0',
    reload: {
      inProgress: true,
      current: 'worker-a-nano-coder-00ea3c71',
      targets: ['a', 'b', 'c'],
      reloaded: ['a'],
      total: 3,
    },
    workers: [],
  });
  assert.match(rolling, /reload:\s+rolling 1\/3 adopted/, 'N/M adopted is visible');
  assert.match(rolling, /surging worker-a-nano-coder-00ea3c71/, 'the worker currently being surged is named');
  assert.match(rolling, /1\.0\.0 → 1\.1\.0/, 'the version hop is shown when disk and daemon differ');
  assert.match(rolling, /do not restart the daemon/, 'operators are told not to bounce the daemon mid-roll');

  const idle = mod.formatSupervisorStatus({
    daemon: { pid: 999999999, version: '1.1.0', socket: '/tmp/sock' },
    pluginVersion: '1.1.0',
    reload: { inProgress: false, current: null, targets: [], reloaded: [], total: 0 },
    workers: [],
  });
  assert.doesNotMatch(idle, /reload:/, 'no reload line when nothing is rolling');
});

test('formatSupervisorStatus: renders the daemon-upgrade roll line while an upgrade is in flight (issue #309)', async () => {
  const mod = await import(pluginUrl);
  // A mid-roll status frame carries the `upgrade` block — the operator-visible
  // `rolling <from> → <to>` line mirroring the worker-roll visibility.
  const rolling = mod.formatSupervisorStatus({
    daemon: { pid: 999999999, version: '1.70.3', socket: '/tmp/sock' },
    pluginVersion: '1.70.3',
    upgrade: { state: 'quiesced', fromVersion: '1.70.3', toVersion: '1.71.0', successorPid: 4242, sinceEpochMs: Date.now() - 1500 },
    workers: [],
  });
  assert.match(rolling, /upgrade:\s+quiesced — daemon 1\.70\.3 → 1\.71\.0/, `the roll line is rendered: ${rolling}`);

  // No upgrade block → no upgrade line (the quiet-fleet render is unchanged).
  const quiet = mod.formatSupervisorStatus({
    daemon: { pid: 999999999, version: '1.71.0', socket: '/tmp/sock' },
    pluginVersion: '1.71.0',
    workers: [],
  });
  assert.doesNotMatch(quiet, /upgrade:/, 'no upgrade line when no upgrade is in flight');

  // The persisted-state fallback (socket briefly unreachable mid-handoff) must
  // carry the block too — statusFromState passes it through.
  const fromState = mod.statusFromState({
    pid: 999999999, version: '1.70.3', socket: '/tmp/sock', logFile: null, startedAt: new Date().toISOString(),
    upgrade: { state: 'rolling', fromVersion: '1.70.3', toVersion: '1.71.0' },
    workers: [],
  });
  assert.ok(fromState.upgrade && fromState.upgrade.state === 'rolling', 'statusFromState carries the persisted upgrade block');
});

test('supervisor upgrade: successor adopts the fleet and the old daemon hands over (issue #309)', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only (SIGUSR2 watchdog retarget)'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-upg-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  const prevAck = process.env.NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS;
  process.env.C8CTL_NANO_HOME = HOME;
  // Short ack deadline: the shim worker predates #309 (no watchdog retarget), so
  // the old daemon's ack wait always runs to the deadline — keep it brief.
  process.env.NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS = '800';
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  // #340: the worker is BUSY (reports an in-flight job) — an upgrade must still
  // succeed and must never drain/interrupt it.
  writeShim(shim, { fakeJob: true });
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');

  let successorPid = null;
  t.after(async () => {
    // Best-effort teardown: stop whichever daemon currently answers, then hard-
    // kill anything left. The stand-in workers self-reap via their watchdog.
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    if (successorPid) { try { process.kill(successorPid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    restoreEnv('NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS', prevAck);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  // Boot the old daemon with one worker.
  const state = await mod.startSupervisorDaemon();
  const oldPid = state.pid;
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  const workerId = added.worker.id;
  let workerPid = null;
  for (let i = 0; i < 40 && !workerPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === workerId);
    if (w && w.state === 'running' && w.pid) workerPid = w.pid;
    else await sleep(50);
  }
  assert.ok(workerPid, 'the worker should be running before the upgrade');

  // Spawn the successor. It quiesces the old daemon, binds the socket, and
  // adopts the worker — all before any `upgrade` op arrives.
  const successor = spawn(process.execPath, [shim, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1' },
    detached: true,
    stdio: ['ignore', 'ignore', 'ignore'],
  });
  successor.unref();
  successorPid = successor.pid;
  assert.ok(typeof successorPid === 'number', 'successor spawned');

  // The socket's answer flips to the successor once it has bound + adopted.
  let adopted = null;
  for (let i = 0; i < 120 && !adopted; i++) {
    try {
      const s = await mod.supervisorRequest({ op: 'status' }, { timeoutMs: 400, responseTimeoutMs: 1000 });
      if (s && s.ok && s.daemon && s.daemon.pid === successorPid) {
        const w = (s.workers || []).find((x) => x.id === workerId);
        if (w && w.pid === workerPid && w.state === 'running') adopted = s;
      }
    } catch { /* mid-handoff */ }
    if (!adopted) await sleep(100);
  }
  if (!adopted) {
    const { readdirSync, readFileSync } = await import('node:fs');
    const { getSupervisorLogDir } = await import('./lib/supervisor-state.mjs');
    const dir = getSupervisorLogDir();
    let logs = '';
    try { for (const f of readdirSync(dir)) logs += `--- ${f}\n${readFileSync(join(dir, f), 'utf8')}\n`; } catch (e) { logs = String(e); }
    process.stderr.write(`DIAG successor=${successorPid} alive=${isAlive(successorPid)}\n${logs}\n`);
  }
  assert.ok(adopted, `the successor should serve status with the adopted worker (same pid ${workerPid})`);
  assert.equal(adopted.upgrade?.state, 'adopting', 'the successor reports the roll in flight');

  // The worker must be UNTOUCHED: same pid, never signaled to drain/exit.
  assert.ok(isAlive(workerPid), 'the worker survives the socket handoff');

  // The old daemon is quiesced but alive: mutations now land on the SUCCESSOR
  // (the socket flipped at the bind), so the fleet is fully manageable through
  // the handoff — the core zero-downtime guarantee.
  const viaSuccessor = await mod.supervisorRequest({ op: 'status' }, { timeoutMs: 400, responseTimeoutMs: 1500 });
  assert.equal(viaSuccessor.daemon.pid, successorPid, 'the socket serves the successor');

  // The state file must name the SUCCESSOR once it has persisted its own
  // descriptor (it persists on bind, a beat after the socket flips) — so a
  // crash mid-window never reads as a stale dead daemon. Poll briefly: the
  // socket flip (observed above) and the state-file persist are not atomic.
  let persisted = null;
  for (let i = 0; i < 40; i++) {
    persisted = mod.readSupervisorState();
    if (persisted && persisted.pid === successorPid) break;
    await sleep(50);
  }
  assert.equal(persisted && persisted.pid, successorPid, 'the state file names the successor after the socket flip');
  assert.ok((persisted.workers || []).some((w) => w.id === workerId && w.pid === workerPid), 'the adopted worker is persisted');

  // The successor DRIVES the handoff itself: it writes the worker's `.upgrade`
  // sidecar, SIGUSR2s the worker (which retargets its watchdog and acks via
  // `watchdogPid`), then SIGUSR1s the old daemon to exit. Wait for the worker's
  // ack and then the old daemon's exit — no manual intervention.
  const actFile = join(HOME, 'supervisor-activity', `${workerId}.json`);
  let acked = false;
  for (let i = 0; i < 60 && !acked; i++) {
    try {
      const act = JSON.parse(readFileSync(actFile, 'utf8'));
      if (act && act.watchdogPid === successorPid) acked = true;
    } catch { /* not yet */ }
    if (!acked) await sleep(50);
  }
  assert.ok(acked, 'the worker acked the watchdog retarget (watchdogPid = successor)');

  // The old daemon exits on the successor's SIGUSR1 — WITHOUT touching the
  // worker (no drain, no kill).
  let oldGone = false;
  for (let i = 0; i < 60 && !oldGone; i++) {
    if (!isAlive(oldPid)) oldGone = true;
    else await sleep(100);
  }
  assert.ok(oldGone, 'the old daemon exited after the handoff');
  await sleep(300);
  assert.ok(isAlive(workerPid), 'the worker survives the old daemon\'s exit (watchdog retargeted to the successor)');

  const after = await mod.supervisorRequest({ op: 'status' });
  assert.equal(after.daemon.pid, successorPid, 'the successor still serves');
  const wAfter = (after.workers || []).find((x) => x.id === workerId);
  assert.ok(wAfter && wAfter.pid === workerPid && wAfter.state === 'running', 'the adopted worker is still running under the successor');
  // The roll is complete: the successor's status block clears once the
  // predecessor is gone.
  let cleared = false;
  for (let i = 0; i < 40 && !cleared; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    if (!s.upgrade) cleared = true;
    else await sleep(100);
  }
  assert.ok(cleared, 'the upgrade status block clears once the predecessor has exited');

  // #476: the adopted worker keeps the predecessor's code/env, so the fleet's
  // credential isolation is unknown and names it...
  const staleIds = (s) => s?.credentialIsolation?.staleWorkers || [];
  const beforeCrash = await mod.supervisorRequest({ op: 'status' });
  assert.ok(staleIds(beforeCrash).includes(workerId), 'the adopted worker is reported as stale');
  // ...and once it crashes and the successor recovers it with a fresh spawn,
  // the replacement runs THIS daemon's code and is no longer stale.
  process.kill(workerPid, 'SIGKILL');
  let recovered = null;
  for (let i = 0; i < 150 && !recovered; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === workerId);
    if (w && w.state === 'running' && w.pid && w.pid !== workerPid) recovered = s;
    else await sleep(100);
  }
  assert.ok(recovered, 'the successor respawns the crashed adopted worker');
  assert.ok(!staleIds(recovered).includes(workerId), 'the recovered worker is not reported as stale (#476)');
  assert.notEqual(recovered.credentialIsolation?.unknown, true, 'fleet credential isolation is known again after recovery');

  function isAlive(pid) { try { process.kill(pid, 0); return true; } catch { return false; } }
});

test('supervisor upgrade: a successor with no live predecessor starts as a plain daemon (issue #309)', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-upg-empty-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({ hires: {} }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  let successorPid = null;
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    if (successorPid) { try { process.kill(successorPid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });
  // No daemon running at all: the successor must boot as a plain daemon (an
  // upgrade with nothing to hand over degrades to a start).
  const successor = spawn(process.execPath, [shim, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1' },
    detached: true,
    stdio: ['ignore', 'ignore', 'ignore'],
  });
  successor.unref();
  successorPid = successor.pid;
  let up = null;
  for (let i = 0; i < 80 && !up; i++) {
    try {
      const s = await mod.supervisorRequest({ op: 'status' }, { timeoutMs: 400, responseTimeoutMs: 1000 });
      if (s && s.ok && s.daemon && s.daemon.pid === successorPid) up = s;
    } catch { /* not yet */ }
    if (!up) await sleep(100);
  }
  assert.ok(up, 'the successor serves status as a plain daemon');
  assert.equal(up.workers.length, 0, 'no workers adopted (there were none)');
  assert.ok(!up.upgrade, 'no upgrade block once there is nothing to hand over');
});

// --- #309 review regression tests -------------------------------------------

test('installParentDeathWatchdog: retarget re-arms at a new daemon pid and reports it via watchedPid (issue #309)', async () => {
  if (process.platform === 'win32') return; // watchdog is a no-op on win32
  const mod = await import(pluginUrl);
  // Watch a guaranteed-live pid (init, pid 1) and report our ppid AS that pid so
  // the arm-time orphan check passes (otherwise the default onOrphan would
  // process.exit the test runner). onOrphan is a no-op — we assert on the
  // retarget/watchedPid surface, not on the reap.
  const wd = mod.installParentDeathWatchdog({ intervalMs: 50, parentPid: 1, onOrphan: () => {}, readPpid: () => 1 });
  assert.equal(typeof wd.retarget, 'function', 'the watchdog exposes a retarget()');
  assert.equal(typeof wd.watchedPid, 'function', 'the watchdog exposes a watchedPid()');
  assert.equal(wd.watchedPid(), 1, 'initially watches the given parent pid');
  // Retarget at our own (live) pid and confirm the watch moved.
  assert.equal(wd.retarget(process.pid), true, 'retarget to a valid pid lands');
  assert.equal(wd.watchedPid(), process.pid, 'watchedPid now names the retargeted pid');
  // An invalid retarget is refused and leaves the watch unchanged.
  assert.equal(wd.retarget(-5), false, 'retarget to an invalid pid is refused');
  assert.equal(wd.watchedPid(), process.pid, 'a refused retarget leaves the watch unchanged');
  wd(); // cancel
});

test('installParentDeathWatchdog: after a retarget the ppid leg no longer orphans (issue #309)', async () => {
  if (process.platform === 'win32') return;
  const mod = await import(pluginUrl);
  // Simulate the upgrade: we start as a child of the watched daemon (ppid ===
  // watched), then the daemon hands over and we are reparented to init — our
  // ppid reader starts reporting init. BEFORE a retarget that reparent would be
  // an orphan event; AFTER a retarget it is the EXPECTED handoff end state and
  // must NOT fire the orphan (only the successor's own death should).
  let currentPpid = 1; // initially a child of the watched daemon (pid 1 here)
  let orphanCalled = false;
  const wd = mod.installParentDeathWatchdog({
    intervalMs: 50,
    parentPid: 1,
    onOrphan: () => { orphanCalled = true; },
    readPpid: () => currentPpid,
  });
  // Retarget at init (the "successor"), THEN reparent away — the ppid leg is now
  // skipped, so no orphan fires while the watched pid (init) lives.
  wd.retarget(1);
  currentPpid = 999999; // simulate the post-handoff reparent to init
  await sleep(200); // several ticks
  assert.equal(orphanCalled, false, 'after a retarget the ppid leg is skipped (reparent-to-init is expected), so no orphan fires while the watched pid lives');
  wd();
});

test('#309 review: a retargeted watchdog falls back to the still-alive predecessor when the successor dies', async (t) => {
  if (process.platform === 'win32') return;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  let orphanCount = 0;
  // Predecessor = this process (alive); the ppid seam matches it so the ppid leg holds.
  const wd = mod.installParentDeathWatchdog({ intervalMs: 20, parentPid: process.pid, readPpid: () => process.pid, onOrphan: () => { orphanCount += 1; } });
  t.after(() => wd());
  const dead = spawn(process.execPath, ['-e', ''], { stdio: 'ignore' });
  await new Promise((r) => dead.once('exit', r));
  assert.equal(wd.retarget(dead.pid), true); // successor that has since died
  await new Promise((r) => setTimeout(r, 150));
  assert.equal(orphanCount, 0, 'must not self-reap while the predecessor is alive');
  assert.equal(wd.watchedPid(), process.pid, 'falls back to guarding the predecessor');
});

test('#309 review: a retargeted watchdog orphans when BOTH successor and predecessor are gone', async (t) => {
  if (process.platform === 'win32') return;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  const pred = spawn(process.execPath, ['-e', 'setTimeout(()=>{},60000)'], { stdio: 'ignore' });
  t.after(() => { try { pred.kill('SIGKILL'); } catch {} });
  let orphanCount = 0;
  const wd = mod.installParentDeathWatchdog({ intervalMs: 20, parentPid: pred.pid, readPpid: () => pred.pid, onOrphan: () => { orphanCount += 1; } });
  t.after(() => wd());
  const dead = spawn(process.execPath, ['-e', ''], { stdio: 'ignore' });
  await new Promise((r) => dead.once('exit', r));
  wd.retarget(dead.pid);
  pred.kill('SIGKILL');
  await new Promise((r) => pred.once('exit', r));
  await new Promise((r) => setTimeout(r, 150));
  assert.equal(orphanCount, 1);
});

// --- #309 round-4 review regression tests (handoff races) --------------------

test('#309 review: prepare-upgrade binds to one successor and rejects a concurrent handoff', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-upg-bind-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({ hires: {} }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { encodeFrame, decodeFrames } = mod;
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  const state = await mod.startSupervisorDaemon();
  const oldPid = state.pid;
  const socketPath = mod.getSupervisorSocketPath();
  // A fake successor pid that is guaranteed alive for the whole test (so the
  // predecessor's successor-watch never fires a rollback): this process.
  const fakeSuccessor = process.pid;

  // Drive the whole sequence over ONE held connection: the predecessor's
  // per-connection queue serializes the frames, and the connection stays open
  // across the quiesce (only the ACCEPT loop closes) — exactly how the real
  // successor's single prepare-upgrade connection survives the quiesce.
  const frames = await new Promise((resolve, reject) => {
    const sock = createConnection(socketPath);
    const out = [];
    let buf = '';
    let done = false;
    const finish = () => { if (done) return; done = true; try { sock.end(); } catch {} resolve(out); };
    sock.setEncoding('utf8');
    sock.on('connect', () => {
      // 1: the first successor's prepare (accepted, binds the handoff).
      sock.write(encodeFrame({ op: 'prepare-upgrade', pid: fakeSuccessor, version: '9.9.9' }));
      // 2: a rival successor with a DIFFERENT pid (must be refused — bound).
      setTimeout(() => { try { sock.write(encodeFrame({ op: 'prepare-upgrade', pid: fakeSuccessor === 1 ? 2 : 1, version: '9.9.10' })); } catch {} }, 100);
      // 3: the bound successor's own retry (same pid — idempotent accept).
      setTimeout(() => { try { sock.write(encodeFrame({ op: 'prepare-upgrade', pid: fakeSuccessor, version: '9.9.9' })); } catch {} }, 200);
      // 4: a pid-less prepare (never earns the binding — refused).
      setTimeout(() => { try { sock.write(encodeFrame({ op: 'prepare-upgrade', pid: null })); } catch {} }, 300);
      // Close after all four answers have had time to stream back.
      setTimeout(finish, 1500);
    });
    sock.on('data', (chunk) => {
      buf += chunk;
      const { frames: fr, rest } = decodeFrames(buf);
      buf = rest;
      for (const f of fr) out.push(f);
    });
    sock.on('close', finish);
    sock.on('error', () => finish());
  });

  const answers = frames.filter((f) => f && (f.type === 'prepare-upgrade' || f.ok === false));
  assert.ok(answers.length >= 4, `expected 4 prepare-upgrade answers, got ${answers.length}: ${JSON.stringify(frames)}`);
  assert.equal(answers[0].ok, true, `the first successor's prepare-upgrade is accepted: ${JSON.stringify(answers[0])}`);
  assert.equal(answers[1].ok, false, 'a concurrent successor is rejected');
  assert.match(String(answers[1].error || ''), /already bound to successor pid/, `the rejection names the binding: ${answers[1].error}`);
  assert.equal(answers[2].ok, true, `the bound successor's retry is idempotent: ${JSON.stringify(answers[2])}`);
  assert.equal(answers[3].ok, false, 'a pid-less prepare-upgrade is refused');

  // Cleanup: hand over (SIGUSR1) so the quiesced predecessor exits cleanly.
  try { process.kill(oldPid, 'SIGUSR1'); } catch { /* ignore */ }
});

test('#309 review: a stop accepted before/during quiesce cannot overtake the handoff', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-upg-stop-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { encodeFrame, decodeFrames } = mod;
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  const state = await mod.startSupervisorDaemon();
  const oldPid = state.pid;
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  const workerId = added.worker.id;
  let workerPid = null;
  for (let i = 0; i < 40 && !workerPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === workerId);
    if (w && w.state === 'running' && w.pid) workerPid = w.pid;
    else await sleep(50);
  }
  assert.ok(workerPid, 'worker running before the upgrade');

  // Quiesce for a fake successor (this process — alive for the whole test), then
  // send a `stop` over the SAME held connection (the accept loop is closed after
  // the quiesce, so a fresh connection could not reach the daemon). The stop must
  // be REFUSED (ok:false) and the worker left untouched.
  const socketPath = mod.getSupervisorSocketPath();
  // #367: a stand-in successor process (a deferred stop that cannot be forwarded
  // over the socket is delivered to the successor pid as SIGTERM).
  const { spawn: spawnChild } = await import('node:child_process');
  const fakeSucc = spawnChild(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  t.after(() => { try { process.kill(fakeSucc.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const frames = await new Promise((resolve, reject) => {
    const sock = createConnection(socketPath);
    const out = [];
    let buf = '';
    let done = false;
    const finish = () => { if (done) return; done = true; try { sock.end(); } catch {} resolve(out); };
    sock.setEncoding('utf8');
    sock.on('connect', () => {
      sock.write(encodeFrame({ op: 'prepare-upgrade', pid: fakeSucc.pid, version: '9.9.9' }));
      // Once the quiesce ack lands, fire the stop over the same connection.
      setTimeout(() => { try { sock.write(encodeFrame({ op: 'stop', force: true })); } catch {} }, 300);
      setTimeout(finish, 1500);
    });
    sock.on('data', (chunk) => {
      buf += chunk;
      const { frames: fr, rest } = decodeFrames(buf);
      buf = rest;
      for (const f of fr) out.push(f);
    });
    sock.on('close', finish);
    sock.on('error', () => finish());
  });

  const prepAck = frames.find((f) => f && f.type === 'prepare-upgrade');
  assert.ok(prepAck && prepAck.ok === true, `the quiesce was accepted: ${JSON.stringify(frames)}`);
  const stopAnswer = frames.find((f) => f && f.ok === false);
  assert.ok(stopAnswer, `the stop was answered: ${JSON.stringify(frames)}`);
  assert.match(String(stopAnswer.error || ''), /upgrade in progress/, `the refusal names the upgrade: ${stopAnswer.error}`);

  await sleep(300);
  assert.ok(isAlive(workerPid), 'the worker survives the refused stop (the successor owns it now)');
  assert.ok(isAlive(oldPid), 'the quiesced predecessor stays alive (waiting on the handoff)');

  // A SIGTERM to the quiesced predecessor must be IGNORED (logged) — it must not
  // run shutdown() and signal the adopted workers or delete the successor's state.
  try { process.kill(oldPid, 'SIGTERM'); } catch { /* ignore */ }
  await sleep(400);
  assert.ok(isAlive(oldPid), 'SIGTERM on a quiesced predecessor is ignored (the upgrade owns it)');
  assert.ok(isAlive(workerPid), 'the adopted worker is untouched by the predecessor\'s SIGTERM');

  // Hand over (SIGUSR1) so the quiesced predecessor exits cleanly.
  try { process.kill(oldPid, 'SIGUSR1'); } catch { /* ignore */ }
  let gone = false;
  for (let i = 0; i < 40 && !gone; i++) { if (!isAlive(oldPid)) gone = true; else await sleep(50); }
  assert.ok(gone, 'the predecessor exits on the SIGUSR1 handover');

  function isAlive(pid) { try { process.kill(pid, 0); return true; } catch { return false; } }
});

async function setupQuiescedPredecessor(t, label) {
  const HOME = mkdtempSync(join(tmpdir(), `c8ctl-sup-upg-${label}-`));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const ctx = { mod, HOME, cleanup: [] };
  t.after(async () => {
    for (const fn of ctx.cleanup) { try { await fn(); } catch { /* ignore */ } }
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    if (ctx.workerPid) { try { process.kill(ctx.workerPid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });
  const state = await mod.startSupervisorDaemon();
  ctx.oldPid = state.pid;
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  for (let i = 0; i < 40 && !ctx.workerPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === added.worker.id);
    if (w && w.state === 'running' && w.pid) ctx.workerPid = w.pid;
    else await sleep(50);
  }
  assert.ok(ctx.workerPid, 'worker running before the upgrade');
  return ctx;
}

function pidAlive(pid) { try { process.kill(pid, 0); return true; } catch { return false; } }
async function waitGone(pid, ms = 8000) {
  for (let i = 0; i < ms / 50; i++) { if (!pidAlive(pid)) return true; await sleep(50); }
  return false;
}

test('#361 review: a stop received during the handover is performed after a rollback', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 'stop-rb');
  const { mod, oldPid, workerPid } = ctx;
  const { spawn } = await import('node:child_process');
  const fake = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(fake.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: fake.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true, `the quiesce was accepted: ${JSON.stringify(prep)}`);

  // The service stops mid-handover: the predecessor must defer, not drop, it.
  process.kill(oldPid, 'SIGTERM');
  await sleep(300);
  assert.ok(pidAlive(oldPid), 'the quiesced predecessor defers the stop while the handover is open');
  assert.ok(pidAlive(workerPid), 'the worker is untouched while the handover is open');

  // The successor dies (e.g. killed by the same stop) → rollback → pending stop runs.
  process.kill(fake.pid, 'SIGKILL');
  assert.ok(await waitGone(oldPid), 'the predecessor performs the deferred stop after rolling back');
  assert.ok(await waitGone(workerPid), 'the deferred stop drains the fleet instead of orphaning it');
});

test('#361 review: a stop received during the handover is forwarded to the successor on success', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 'stop-fw');
  const { mod, oldPid } = ctx;
  const { createServer } = await import('node:net');
  const socketPath = mod.getSupervisorSocketPath();
  // This test process plays the successor (alive for the whole test).
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: process.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true, `the quiesce was accepted: ${JSON.stringify(prep)}`);

  // The stop arrives mid-handover and is deferred.
  process.kill(oldPid, 'SIGTERM');
  await sleep(300);
  assert.ok(pidAlive(oldPid), 'the quiesced predecessor defers the stop');

  // The successor binds the control socket, then confirms the handover.
  const received = [];
  rmSync(socketPath, { force: true });
  const server = createServer((sock) => {
    let buf = '';
    sock.setEncoding('utf8');
    sock.on('data', (chunk) => {
      buf += chunk;
      const { frames, rest } = mod.decodeFrames(buf);
      buf = rest;
      for (const f of frames) { received.push(f); sock.write(mod.encodeFrame({ ok: true, type: 'stopping', force: true })); }
    });
    sock.on('error', () => {});
  });
  await new Promise((r) => server.listen(socketPath, r));
  ctx.cleanup.push(() => new Promise((r) => server.close(() => r())));
  process.kill(oldPid, 'SIGUSR1');
  assert.ok(await waitGone(oldPid), 'the predecessor retires on the handover');
  const stop = received.find((f) => f && f.op === 'stop');
  assert.ok(stop, `the deferred stop was forwarded to the successor: ${JSON.stringify(received)}`);
  assert.equal(stop.keepFleet, true, 'a signal stop keeps the desired fleet');
  assert.equal(stop.force, true);
});

test('#309 review: rollback after a failed handoff does not resurrect a worker removed through the successor', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-upg-rb-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  let fakeSuccessor = null;
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    if (fakeSuccessor) { try { process.kill(fakeSuccessor.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* #338: no stray sockets in tmpdir */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  const state = await mod.startSupervisorDaemon();
  const oldPid = state.pid;
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  const workerId = added.worker.id;
  // A second, UNCHANGED worker that the rollback must retain.
  const kept = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(kept.ok, true);
  const keptId = kept.worker.id;
  let workerPid = null;
  for (let i = 0; i < 40 && !workerPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === workerId);
    if (w && w.state === 'running' && w.pid) workerPid = w.pid;
    else await sleep(50);
  }
  assert.ok(workerPid, 'worker running before the upgrade');

  // A CONTROLLABLE fake successor: a live process whose death we trigger to force
  // the rollback exactly when we want (a real successor's handoff completes in a
  // tight race, so it can't be killed reliably "mid-handoff"). Quiesce against it.
  fakeSuccessor = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: fakeSuccessor.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true, `the quiesce was accepted: ${JSON.stringify(prep)}`);

  // While quiesced, the predecessor refuses mutations/respawns. Model the worker
  // being removed THROUGH the successor by deleting it from the persisted
  // inventory (what the successor owns + writes during the handoff): after the
  // removal the state file no longer lists the worker. The predecessor's in-memory
  // map still holds it (it can only be mutated over its own socket, which is
  // quiesced) — exactly the divergence the rollback must reconcile.
  const stBefore = mod.readSupervisorState();
  assert.ok((stBefore.workers || []).some((w) => w.id === workerId), 'the quiesce snapshot lists the worker');
  // The successor persisted its inventory (pid = successor) without the removed worker.
  writeFileSync(join(HOME, 'supervisor.json'), JSON.stringify({
    ...stBefore, pid: fakeSuccessor.pid, workers: (stBefore.workers || []).filter((w) => w.id !== workerId),
  }));
  // Kill the worker (the successor force-removed it) so it is down at rollback.
  try { process.kill(workerPid, 'SIGKILL'); } catch { /* ignore */ }

  // The fake successor "dies" before handing over → the predecessor's
  // successor-watch fires a rollback. The removed worker must NOT be resurrected.
  try { process.kill(fakeSuccessor.pid, 'SIGKILL'); } catch { /* ignore */ }
  await new Promise((r) => fakeSuccessor.once('exit', r));
  fakeSuccessor = null;

  // Wait for the predecessor to roll back and re-open its accept loop.
  let rolledBack = null;
  for (let i = 0; i < 120 && !rolledBack; i++) {
    try {
      const s = await mod.supervisorRequest({ op: 'status' }, { timeoutMs: 400, responseTimeoutMs: 1000 });
      if (s && s.ok && s.daemon && s.daemon.pid === oldPid) rolledBack = s;
    } catch { /* still quiesced */ }
    if (!rolledBack) await sleep(100);
  }
  assert.ok(rolledBack, 'the predecessor rolled back and re-opened its accept loop');
  const resurrected = (rolledBack.workers || []).find((x) => x.id === workerId);
  assert.ok(!resurrected, `the worker removed through the successor stays removed after rollback (got ${JSON.stringify(resurrected)})`);
  assert.ok((rolledBack.workers || []).some((x) => x.id === keptId), 'an unchanged worker is retained across the rollback');

  function isAlive(pid) { try { process.kill(pid, 0); return true; } catch { return false; } }
});

test('#309 review: stateFromStatus carries the upgrade block so a stop client sees the handoff', async () => {
  const mod = await import(pluginUrl);
  const res = {
    ok: true,
    type: 'status',
    daemon: { pid: 4242, startedAt: new Date().toISOString(), version: '1.71.0', socket: '/tmp/x.sock', logFile: '/tmp/x.log' },
    upgrade: { state: 'quiesced', fromVersion: '1.70.3', toVersion: '1.71.0', successorPid: 4343, sinceEpochMs: Date.now() - 100 },
    workers: [],
    final: true,
  };
  const mapped = mod.stateFromStatus(res, '/tmp/x.sock');
  assert.ok(mapped.upgrade && mapped.upgrade.successorPid === 4343, 'stateFromStatus preserves the upgrade block');
  assert.equal(mapped.pid, 4242, 'the daemon pid still maps through');
  // No upgrade block → no `upgrade` key (the quiet-fleet shape is unchanged).
  const quiet = mod.stateFromStatus({ ...res, upgrade: undefined }, '/tmp/x.sock');
  assert.ok(!('upgrade' in quiet), 'no upgrade key when the daemon is not mid-upgrade');
});

test('#322 review: every daemon drain SIGUSR2 delivery goes through the per-pid dedup helper', async () => {
  const { readFileSync } = await import('node:fs');
  const src = supervisorSource();
  const start = src.indexOf('async function runSupervisorDaemon(');
  assert.ok(start > 0);
  const body = src.slice(start);
  const kills = [...body.matchAll(/process\.kill\(([^,]+), SUPERVISOR_DRAIN_SIGNAL\)/g)].map((m) => m[1].trim());
  // Only the dedup helper (pid) and the upgrade watchdog-RETARGET (p.pid, guarded by p.signalled) may signal directly;
  // deferred drain deliveries (retarget-ack, drainOnly, handoff cleanup) must use deliverDrainOnce.
  assert.deepEqual(kills.sort(), ['p.pid', 'pid']);
  assert.match(body, /if \(w\.drainSignalledPid === pid\) return;/);
  assert.equal((body.match(/deliverDrainOnce\(/g) || []).length >= 4, true);
});

// #338 class guard: when the upgrade successor fails mid-handoff, the
// predecessor's control socket PATH must still exist and answer status/reload.
async function bootDaemon338(t, label, extraEnv = {}) {
  const HOME = mkdtempSync(join(tmpdir(), `c8ctl-sup-338-${label}-`));
  const prev = { C8CTL_NANO_HOME: process.env.C8CTL_NANO_HOME, C8CTL_NANO_ENTRY: process.env.C8CTL_NANO_ENTRY };
  for (const k of Object.keys(extraEnv)) prev[k] = process.env[k];
  process.env.C8CTL_NANO_HOME = HOME;
  Object.assign(process.env, extraEnv);
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({ hires: {} }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const cleanup = [];
  t.after(async () => {
    for (const fn of cleanup) { try { fn(); } catch { /* ignore */ } }
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.readSupervisorState();
    if (st && st.pid) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
    mod.clearSupervisorState();
    for (const [k, v] of Object.entries(prev)) restoreEnv(k, v);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });
  const state = await mod.startSupervisorDaemon();
  return { mod, state, sockPath: mod.getSupervisorSocketPath(), cleanup };
}

async function assertManageable338(mod, sockPath, pid) {
  let s = null;
  for (let i = 0; i < 60; i++) {
    try {
      if (existsSync(sockPath)) {
        s = await mod.supervisorRequest({ op: 'status' }, { timeoutMs: 400, responseTimeoutMs: 1500 });
        if (s && s.ok) break;
      }
    } catch { /* not yet */ }
    await sleep(100);
  }
  assert.ok(existsSync(sockPath), 'the predecessor control socket path still exists');
  assert.equal(s && s.ok, true, 'status answers');
  assert.equal(s.daemon.pid, pid, 'the predecessor still serves');
  const r = await mod.supervisorRequest({ op: 'reload', target: 'all' }, { timeoutMs: 500, responseTimeoutMs: 3000 });
  assert.ok(r && r.ok !== undefined, 'reload is reachable');
  assert.doesNotMatch(String(r.error || ''), /upgrade in progress|unreachable/);
}

test('supervisor upgrade: a successor that dies mid-handoff leaves the predecessor socket reachable (issue #338)', async (t) => {
  if (process.platform === 'win32') { t.skip('Unix-only'); return; }
  const { mod, state, sockPath, cleanup } = await bootDaemon338(t, 'die', { NANO_SUPERVISOR_ADOPT_POLL_MS: '200' });
  const { spawn } = await import('node:child_process');
  // A stand-in successor: quiesce the predecessor (holding the prepare-upgrade
  // connection open, as a real successor does), then die before handover.
  const fake = spawn(process.execPath, ['-e', 'setTimeout(()=>{}, 60000)'], { stdio: 'ignore' });
  cleanup.push(() => fake.kill('SIGKILL'));
  const raw = createConnection(sockPath);
  cleanup.push(() => raw.destroy());
  raw.on('error', () => {});
  await new Promise((r) => raw.once('connect', r));
  raw.write(JSON.stringify({ op: 'prepare-upgrade', pid: fake.pid }) + '\n');
  await sleep(400);
  fake.kill('SIGKILL');
  await sleep(300);
  raw.destroy();
  await assertManageable338(mod, sockPath, state.pid);
});

test('supervisor daemon: re-binds its control socket when the path vanishes (issue #338)', async (t) => {
  if (process.platform === 'win32') { t.skip('Unix-only'); return; }
  const { mod, state, sockPath } = await bootDaemon338(t, 'vanish', { NANO_SUPERVISOR_SOCKET_CHECK_MS: '200' });
  // Model a failed successor that unlinked the canonical path while the old
  // daemon still listens on the orphaned inode.
  rmSync(sockPath, { force: true });
  assert.equal(existsSync(sockPath), false);
  await assertManageable338(mod, sockPath, state.pid);
  const mode = statSync(sockPath).mode & 0o777;
  assert.equal(mode, 0o600, 're-bound socket stays owner-only');
});

test('supervisor upgrade: a successor that times out quiescing leaves the predecessor reachable (issue #338)', async (t) => {
  if (process.platform === 'win32') { t.skip('Unix-only'); return; }
  const { mod, state, sockPath } = await bootDaemon338(t, 'timeout', { NANO_SUPERVISOR_ADOPT_POLL_MS: '200' });
  const { spawn } = await import('node:child_process');
  // A successor pointed at a state file naming the live predecessor but with a
  // 1ms quiesce budget: it must give up and exit without stealing the socket.
  const succ = spawn(process.execPath, [process.env.C8CTL_NANO_ENTRY, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1', NANO_SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS: '1' },
    stdio: 'ignore',
  });
  const exited = new Promise((r) => { if (succ.exitCode !== null) r(); else succ.once('exit', r); });
  t.after(() => { try { succ.kill('SIGKILL'); } catch { /* ignore */ } });
  const timedOut = await Promise.race([exited.then(() => false), new Promise((r) => setTimeout(r, 20000, true).unref())]);
  assert.equal(timedOut, false, 'the successor exits within its (tiny) quiesce budget');
  await assertManageable338(mod, sockPath, state.pid);
});

test('#338 review: socket reclaim only on definitive death and revalidates after the close wait', async () => {
  const { readFileSync } = await import('node:fs');
  const src = supervisorSource();
  const body = src.slice(src.indexOf('async function runSupervisorDaemon('));
  const probe = body.slice(body.indexOf('const probeSocketAlive'), body.indexOf('const checkSocketOwnership'));
  // Only ENOENT/ECONNREFUSED map to 'dead'; other errors and timeouts are 'unknown'.
  assert.match(probe, /err\.code === 'ENOENT' \|\| err\.code === 'ECONNREFUSED'\) \? 'dead' : 'unknown'/);
  assert.match(probe, /setTimeout\(\(\) => finish\('unknown'\)/);
  assert.doesNotMatch(probe, /finish\(false\)/);
  // After the close wait, a present path is unlinked only if the probe proves it dead.
  const relisten = body.slice(body.indexOf('const relistenControlSocket'), body.indexOf('const probeSocketAlive'));
  assert.match(relisten, /await reclaimDeadSocketPath\(socketPath, probeSocketAlive,/);
  const helper = src.slice(src.indexOf('export async function reclaimDeadSocketPath'), src.indexOf('// --- Daemon ---'));
  const recheck = helper.indexOf("(await probe()) !== 'dead'");
  assert.ok(recheck > 0 && recheck < helper.indexOf('rmSync(socketPath'));
});

test('#338 review: orphaned handle is never closed under a replacement listener bound during the probe', async () => {
  const { readFileSync } = await import('node:fs');
  const src = supervisorSource();
  const body = src.slice(src.indexOf('async function runSupervisorDaemon('));
  const relisten = body.slice(body.indexOf('const relistenControlSocket'), body.indexOf('const probeSocketAlive'));
  const guard = relisten.indexOf('!closeIsSafe(expected)');
  assert.ok(guard > 0 && guard < relisten.indexOf('server.close('), 'sync guard precedes close()');
  const safe = body.slice(body.indexOf('const closeIsSafe'), body.indexOf('const relistenControlSocket'));
  assert.match(safe, /lstatSync\(socketPath, \{ bigint: true \}\)/);
  assert.match(safe, /sameSocketPathIdentity/);
  assert.doesNotMatch(safe, /await/, 'guard is synchronous (same tick as close)');
  assert.match(body, /relistenControlSocket\('socket ownership check', st\)/);
  // The daemon doc block stays attached to runSupervisorDaemon.
  assert.match(src, /untouched\.\n \*\/\n(?:export )?async function runSupervisorDaemon\(/);
});

test('#338 review: a live listener bound while the dead-probe is pending is never unlinked', async (t) => {
  if (process.platform === 'win32') { t.skip('Unix-only'); return; }
  const { reclaimDeadSocketPath } = await import(pluginUrl);
  const { createServer } = await import('node:net');
  const dir = mkdtempSync(join(tmpdir(), 'nano-338-race-'));
  const sock = join(dir, 's.sock');
  // A stale (dead) file at the socket path.
  writeFileSync(sock, '');
  let live = null;
  t.after(() => { try { live?.close(); } catch { /* ignore */ } rmSync(dir, { recursive: true, force: true }); });
  // Probe resolves 'dead' — but while it is pending a successor unlinks the
  // dead file and binds a fresh live listener on the same path.
  const probe = async () => {
    rmSync(sock, { force: true });
    live = createServer((c) => c.end());
    await new Promise((r) => live.listen(sock, r));
    return 'dead';
  };
  const verdict = await reclaimDeadSocketPath(sock, probe);
  assert.equal(verdict, 'replaced');
  assert.ok(existsSync(sock), 'the new listener path still exists');
  assert.ok(statSync(sock).isSocket(), 'path is the new live socket');
  await new Promise((resolve, reject) => {
    const c = createConnection(sock);
    c.once('connect', () => { c.destroy(); resolve(); });
    c.once('error', reject);
  });
  // Unchanged dead inode is still reclaimed; an absent path is left absent.
  live.close(); live = null;
  writeFileSync(sock, '');
  assert.equal(await reclaimDeadSocketPath(sock, async () => 'dead'), 'unlinked');
  assert.equal(existsSync(sock), false);
  assert.equal(await reclaimDeadSocketPath(sock, async () => 'dead'), 'absent');
});

test('#338 review: socket identity distinguishes a re-created file even on inode reuse', async () => {
  const { sameSocketPathIdentity } = await import(pluginUrl);
  const a = { dev: 1n, ino: 7n, ctimeNs: '100', birthtimeNs: '100', sock: false };
  assert.ok(sameSocketPathIdentity(a, { ...a }));
  assert.equal(sameSocketPathIdentity(a, { ...a, sock: true }), false, 'stale file vs socket on reused ino');
  assert.equal(sameSocketPathIdentity(a, { ...a, ctimeNs: '101' }), false, 'reused ino, newer ctime');
  assert.equal(sameSocketPathIdentity(a, { ...a, birthtimeNs: '101' }), false, 'reused ino, newer birthtime');
  assert.equal(sameSocketPathIdentity(a, null), false);
  assert.equal(sameSocketPathIdentity(null, null), false);
});

// ---- issue #367: a stop at each handover phase stops the fleet exactly once ----

function daemonLog(mod) {
  try { return readFileSync(mod.supervisorDaemonLogFile(), 'utf8'); } catch { return ''; }
}

test('#367: a stop before adoption — a booting successor exits 0 and leaves the socket and state untouched', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s367-pre-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  // A "predecessor" that is alive but never answers prepare-upgrade keeps the
  // successor in its boot window (no socket, no real handlers yet).
  const pred = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  const predExited = new Promise((r) => pred.once('exit', (code, signal) => r({ code, signal })));
  t.after(() => {
    try { process.kill(pred.pid, 'SIGKILL'); } catch { /* ignore */ }
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });
  const stateFile = mod.getSupervisorStateFile();
  mkdirSync(dirname(stateFile), { recursive: true });
  const stateBody = JSON.stringify({ pid: pred.pid, socket: mod.getSupervisorSocketPath(), workers: [], repeatStopSafe: true });
  writeFileSync(stateFile, stateBody);
  const succ = spawn(process.execPath, [shim, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1' },
    stdio: 'ignore',
  });
  t.after(() => { try { succ.kill('SIGKILL'); } catch { /* ignore */ } });
  const exited = new Promise((r) => succ.once('exit', (code, signal) => r({ code, signal })));
  let booting = false;
  for (let i = 0; i < 200 && !booting; i++) {
    booting = /upgrade mode: waiting for the current daemon to quiesce/.test(daemonLog(mod));
    if (!booting) await sleep(50);
  }
  assert.ok(booting, 'the successor is in its boot window');
  succ.kill('SIGTERM'); // the service anchor forwards a stop
  const res = await exited;
  assert.deepEqual(res, { code: 0, signal: null }, 'exits 0 — the anchor never reads a crash');
  assert.ok(!existsSync(mod.getSupervisorSocketPath()), 'never bound or removed the control socket');
  assert.equal(readFileSync(stateFile, 'utf8'), stateBody, 'the predecessor state file is untouched');
  assert.match(daemonLog(mod), /before adoption — exiting untouched/);
  // A successor-only signal must not be lost: it is forwarded to the predecessor.
  assert.deepEqual(await predExited, { code: null, signal: 'SIGTERM' }, 'the stop was forwarded to the predecessor');
  assert.match(daemonLog(mod), new RegExp(`forwarded SIGTERM to predecessor pid ${pred.pid}`));
});

test('#367 review: a legacy predecessor (no repeatStopSafe, process.once handlers) is never sent a duplicate stop', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s367-legacy-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  process.env.C8CTL_NANO_HOME = HOME;
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  // A "predecessor" that is alive but never answers prepare-upgrade keeps the
  // successor in its boot window (no socket, no real handlers yet).
  const pred = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  const predExited = new Promise((r) => pred.once('exit', (code, signal) => r({ code, signal })));
  t.after(() => {
    try { process.kill(pred.pid, 'SIGKILL'); } catch { /* ignore */ }
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });
  const stateFile = mod.getSupervisorStateFile();
  mkdirSync(dirname(stateFile), { recursive: true });
  const stateBody = JSON.stringify({ pid: pred.pid, socket: mod.getSupervisorSocketPath(), workers: [] });
  writeFileSync(stateFile, stateBody);
  const succ = spawn(process.execPath, [shim, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1' },
    stdio: 'ignore',
  });
  t.after(() => { try { succ.kill('SIGKILL'); } catch { /* ignore */ } });
  const exited = new Promise((r) => succ.once('exit', (code, signal) => r({ code, signal })));
  let booting = false;
  for (let i = 0; i < 200 && !booting; i++) {
    booting = /upgrade mode: waiting for the current daemon to quiesce/.test(daemonLog(mod));
    if (!booting) await sleep(50);
  }
  assert.ok(booting, 'the successor is in its boot window');
  succ.kill('SIGTERM'); // the service anchor forwards a stop
  const res = await exited;
  assert.deepEqual(res, { code: 0, signal: null }, 'exits 0 — the anchor never reads a crash');
  assert.ok(!existsSync(mod.getSupervisorSocketPath()), 'never bound or removed the control socket');
  assert.equal(readFileSync(stateFile, 'utf8'), stateBody, 'the predecessor state file is untouched');
  assert.match(daemonLog(mod), /before adoption — exiting untouched/);
  // A legacy predecessor registered `process.once`: a forwarded duplicate would
  // kill it with no rollback, so the successor must NOT forward.
  await sleep(300);
  assert.equal(pred.exitCode === null && pred.signalCode === null, true, 'the legacy predecessor was not signalled');
  assert.match(daemonLog(mod), /does not advertise repeat-safe stop handlers — not forwarding SIGTERM/);
});

test('#367: a stop during the handover with a worker down — rollback stops the fleet without respawning it', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's367-rb');
  const { mod, oldPid, workerPid } = ctx;
  const { spawn } = await import('node:child_process');
  const fake = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(fake.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: fake.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  process.kill(oldPid, 'SIGTERM');
  process.kill(workerPid, 'SIGKILL'); // a worker dies while respawns are suppressed
  await sleep(300);
  process.kill(fake.pid, 'SIGKILL');
  assert.ok(await waitGone(oldPid), 'the predecessor stops after the rollback');
  const log = daemonLog(mod);
  assert.match(log, /performing the SIGTERM stop received during the handover/);
  assert.doesNotMatch(log, /was down while quiesced — rescheduling/, 'the down worker was not respawned just to be stopped');
});

test('#367: a stop during the handover that cannot be forwarded over the socket reaches the successor as a signal', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's367-fb');
  const { mod, oldPid, HOME } = ctx;
  const { spawn } = await import('node:child_process');
  const marker = join(HOME, 'succ-got-sigterm');
  const succ = spawn(process.execPath, ['-e', `process.on('SIGTERM',()=>{require('fs').writeFileSync(${JSON.stringify(marker)},'1');process.exit(0)});setInterval(()=>{},1<<30)`], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(succ.pid, 'SIGKILL'); } catch { /* ignore */ } });
  await sleep(200);
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: succ.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  process.kill(oldPid, 'SIGTERM');
  await sleep(300);
  // Handover confirmed, but nothing answers on the control socket.
  rmSync(mod.getSupervisorSocketPath(), { force: true });
  process.kill(oldPid, 'SIGUSR1');
  assert.ok(await waitGone(oldPid), 'the predecessor retires');
  for (let i = 0; i < 100 && !existsSync(marker); i++) await sleep(50);
  assert.ok(existsSync(marker), 'the deferred stop reached the successor');
});

test('#367: a stop after a rollback stops the fleet once, and a repeated signal cannot kill the daemon mid-cleanup', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's367-after');
  const { mod, oldPid, workerPid } = ctx;
  const { spawn } = await import('node:child_process');
  const fake = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(fake.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: fake.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  process.kill(fake.pid, 'SIGKILL');
  let back = false;
  for (let i = 0; i < 100 && !back; i++) {
    back = /control socket re-opened/.test(daemonLog(mod));
    if (!back) await sleep(50);
  }
  assert.ok(back, 'the predecessor rolled back and serves again');
  assert.ok(pidAlive(workerPid), 'the worker kept running through the rollback');
  process.kill(oldPid, 'SIGTERM');
  await sleep(20);
  try { process.kill(oldPid, 'SIGTERM'); } catch { /* already gone */ }
  assert.ok(await waitGone(oldPid), 'the daemon stops');
  assert.ok(await waitGone(workerPid), 'the fleet is stopped');
  assert.equal((daemonLog(mod).match(/received SIGTERM — stopping/g) || []).length, 1, 'the stop ran exactly once');
  assert.ok(!existsSync(mod.getSupervisorSocketPath()), 'cleanup removed the control socket');
  assert.equal(mod.readSupervisorState(), null, 'cleanup removed the state file');
});

test('#367: handoverExitCode is the dedicated status only under the service anchor', async () => {
  const { handoverExitCode, SUPERVISOR_HANDOVER_EXIT_CODE, SUPERVISOR_ANCHOR_PID_ENV } = await import(pluginUrl);
  assert.equal(handoverExitCode({ env: { [SUPERVISOR_ANCHOR_PID_ENV]: '42' }, ppid: 42 }), SUPERVISOR_HANDOVER_EXIT_CODE);
  // Detached / legacy unit: a non-zero status would look like a crash to systemd.
  assert.equal(handoverExitCode({ env: {}, ppid: 42 }), 0);
  assert.equal(handoverExitCode({ env: { [SUPERVISOR_ANCHOR_PID_ENV]: '42' }, ppid: 1 }), 0);
});

test('#367: a successor stopped mid-handoff releases its predecessor instead of letting it roll back and respawn', async () => {
  const src = supervisorSource();
  const body = src.slice(src.indexOf('async function runSupervisorDaemon('));
  const shutdown = body.slice(body.indexOf('const shutdown = async'), body.indexOf('const quiesceForUpgrade'));
  // After stopping the fleet and cleaning up, the successor SIGUSR1s a live predecessor.
  assert.match(shutdown, /clearSupervisorState\(\);[\s\S]*predecessorPid != null[\s\S]*process\.kill\(predecessorPid, 'SIGUSR1'\)[\s\S]*process\.exit\(0\)/);
  // The async handoff loop never releases the predecessor once a shutdown began,
  // but (#367 review) it keeps POLLING during shutdown so a deferred drain is
  // still delivered — the only early return is after the pending loop drains.
  const handoff = body.slice(body.indexOf('const pending = retargetPending;'), body.indexOf('dlog(`upgrade: handoff complete'));
  assert.equal((handoff.match(/if \(shutdownStarted\) return;/g) || []).length, 1);
  const loop = handoff.slice(handoff.indexOf('while (pending.size > 0)'), handoff.indexOf('pending.clear();'));
  assert.doesNotMatch(loop, /shutdownStarted\) return/);
  assert.match(loop, /drainDeferred && drainSignalReadyFor[\s\S]*deliverDrainOnce/);
  // The real handlers are idempotent (`on`), replacing the boot-window handler.
  assert.match(body, /removeListener\(sig, bootStopHandler\)/);
  assert.doesNotMatch(body, /process\.once\('SIG(TERM|INT|HUP)'/);
});

test('#367 review: forwardStopToSuccessor reports delivery only for an accepted stop', { skip: osPlatform() === 'win32' }, async () => {
  const { forwardStopToSuccessor } = await import(pluginUrl);
  const { createServer } = await import('node:net');
  const dir = mkdtempSync(join(tmpdir(), 'fwd-stop-'));
  const run = async (reply) => {
    const path = join(dir, `s${Math.random().toString(36).slice(2, 8)}.sock`);
    const srv = createServer((c) => c.once('data', () => reply(c)));
    await new Promise((r) => srv.listen(path, r));
    try { return await forwardStopToSuccessor(path, { timeoutMs: 1000 }); } finally { srv.close(); }
  };
  try {
    assert.equal(await run((c) => c.write(JSON.stringify({ ok: true, type: 'stopping', force: true }) + '\n')), true);
    // Split frame still decodes.
    assert.equal(await run((c) => { c.write('{"ok":true,"ty'); setTimeout(() => c.write('pe":"draining"}\n'), 20); }), true);
    // Refusal (quiesced for another upgrade) is a FAILED delivery.
    assert.equal(await run((c) => c.end(JSON.stringify({ ok: false, error: 'upgrade in progress', final: true }) + '\n')), false);
    // Garbage bytes then close are not a delivery.
    assert.equal(await run((c) => c.end('garbage\n')), false);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

// #367 review: a successor stopped mid-handoff must not exit before its released
// predecessor retires (else the predecessor's successor-watch rolls back and
// respawns the stopped fleet).
test('#367 review: awaitPidExit waits for a slow-to-retire predecessor', async () => {
  const { awaitPidExit } = await import('./c8ctl-plugin.js');
  const { spawn } = await import('node:child_process');
  // A "predecessor" whose event loop is busy for ~400ms before it exits.
  const child = spawn(process.execPath, ['-e', 'const t=Date.now();while(Date.now()-t<400){}process.exit(0)'], { stdio: 'ignore' });
  const started = Date.now();
  const gone = await awaitPidExit(child.pid, { timeoutMs: 5000, pollMs: 20, isAlive: () => child.exitCode === null && child.signalCode === null });
  assert.equal(gone, true, 'resolves once the predecessor is gone');
  assert.ok(Date.now() - started >= 300, 'did not return before the predecessor retired');
});

test('#367 review: awaitPidExit is bounded when the predecessor never retires', async () => {
  const { awaitPidExit } = await import('./c8ctl-plugin.js');
  let t = 0;
  const gone = await awaitPidExit(1234, { timeoutMs: 100, pollMs: 10, isAlive: () => true, now: () => t, sleep: async (ms) => { t += ms; } });
  assert.equal(gone, false);
  assert.ok(t >= 100 && t <= 120);
});

test('#367 review: awaitPidExit returns immediately for an already-dead pid', async () => {
  const { awaitPidExit } = await import('./c8ctl-plugin.js');
  let slept = false;
  assert.equal(await awaitPidExit(1, { isAlive: () => false, sleep: async () => { slept = true; } }), true);
  assert.equal(slept, false);
});

// #367 escalation: a stop must never be undone by a handover rollback. A stop
// lands on the successor after it started but before the predecessor retired;
// the successor records it and dies (e.g. its retire-wait timed out / it was
// killed). The predecessor's rollback must perform the recorded stop — the
// fleet ends stopped and is never revived.
test('#367 escalation: a stop recorded by a successor that dies before the predecessor retires is performed by the rollback, never revived', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's367-rec');
  const { mod, oldPid, workerPid } = ctx;
  const { spawn } = await import('node:child_process');
  const succ = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(succ.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: succ.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  // The successor is stopped: it records the stop, stops the fleet, then dies
  // before the predecessor retired.
  assert.equal(mod.recordSupervisorPendingStop({ successorPid: succ.pid, signal: 'SIGTERM', predecessorPid: oldPid }), true);
  process.kill(workerPid, 'SIGKILL');
  await sleep(200);
  process.kill(succ.pid, 'SIGKILL');
  assert.ok(await waitGone(oldPid), 'the predecessor performs the stop and exits');
  const log = daemonLog(mod);
  assert.match(log, new RegExp(`successor pid ${succ.pid} recorded a SIGTERM stop — performing it instead of reviving the fleet`));
  assert.doesNotMatch(log, /was down while quiesced — rescheduling/, 'the fleet is never revived');
  assert.ok(!pidAlive(workerPid), 'the fleet ends stopped');
  assert.equal(mod.readSupervisorPendingStop(succ.pid), null, 'the record is consumed');
});

// #367 review: an explicit `stop` (no --keep-fleet) on the successor erased
// fleet.json; a rollback that performs the recorded stop must keep it erased.
test('#367 review: a recorded clear-fleet stop keeps fleet.json erased through the rollback', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's367-clr');
  const { mod, oldPid, workerPid, HOME } = ctx;
  const { spawn } = await import('node:child_process');
  const succ = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(succ.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: succ.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  assert.equal(mod.recordSupervisorPendingStop({ successorPid: succ.pid, signal: 'SIGTERM', predecessorPid: oldPid, clearFleet: true }), true);
  rmSync(join(HOME, 'fleet.json'), { force: true }); // the successor's explicit stop erased it
  process.kill(workerPid, 'SIGKILL');
  await sleep(200);
  process.kill(succ.pid, 'SIGKILL');
  assert.ok(await waitGone(oldPid), 'the predecessor performs the stop and exits');
  assert.match(daemonLog(mod), /the recorded stop cleared the desired fleet/);
  assert.ok(!existsSync(join(HOME, 'fleet.json')), 'fleet.json is not recreated');
});

test('#367 escalation: a pending-stop record is keyed to its successor pid', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s367-recpid-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 4242, signal: 'SIGINT', force: false }), true);
    assert.deepEqual(mod.readSupervisorPendingStop(4242), { signal: 'SIGINT', force: false, clearFleet: false });
    assert.equal(mod.readSupervisorPendingStop(4243), null, 'another successor never inherits it');
    mod.clearSupervisorPendingStop();
    assert.equal(mod.readSupervisorPendingStop(4242), null);
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#367 escalation: a stale pending-stop record never matches a later handover (pid reuse)', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s367-stale-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100 }), true);
    assert.equal(mod.readSupervisorPendingStop(4242, { predecessorPid: 200 }), null, 'a different predecessor ignores the stale record');
    assert.deepEqual(mod.readSupervisorPendingStop(4242, { predecessorPid: 100 }), { signal: 'SIGTERM', force: true, clearFleet: false });
    mod.clearSupervisorPendingStop({ successorPid: 9999 });
    assert.notEqual(mod.readSupervisorPendingStop(4242), null, 'a scoped clear leaves another successor\'s record');
    mod.clearSupervisorPendingStop({ successorPid: 4242 });
    assert.equal(mod.readSupervisorPendingStop(4242), null, 'a scoped clear drops its own record');
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

// #373: stop intent is persisted on disk BEFORE any further handover step and
// is monotonic (a later record never weakens an earlier one).
test('#373: pending-stop records for one handover merge — clear-fleet and force are sticky', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s373-merge-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, signal: 'SIGINT', force: false, clearFleet: true });
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, signal: 'SIGTERM', force: true, clearFleet: false });
    assert.deepEqual(mod.readSupervisorPendingStop(4242, { predecessorPid: 100 }), { signal: 'SIGINT', force: true, clearFleet: true });
    // A record for a DIFFERENT handover replaces, never inherits.
    mod.recordSupervisorPendingStop({ successorPid: 5555, predecessorPid: 100 });
    assert.deepEqual(mod.readSupervisorPendingStop(5555, { predecessorPid: 100 }), { signal: 'SIGTERM', force: true, clearFleet: false });
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#373: a stop deferred by the quiesced predecessor is on disk before the handover proceeds; rollback ends stopped', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's373-disk');
  const { mod, oldPid, workerPid, HOME } = ctx;
  const { spawn } = await import('node:child_process');
  const fake = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(fake.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: fake.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  process.kill(oldPid, 'SIGTERM');
  let rec = null;
  for (let i = 0; i < 60 && !rec; i++) { rec = mod.readSupervisorPendingStop(fake.pid, { predecessorPid: oldPid }); if (!rec) await sleep(50); }
  assert.deepEqual(rec, { signal: 'SIGTERM', force: true, clearFleet: false }, 'the deferred stop is persisted on disk');
  assert.ok(pidAlive(oldPid) && pidAlive(workerPid), 'nothing is stopped while the handover is open');
  process.kill(fake.pid, 'SIGKILL');
  assert.ok(await waitGone(oldPid), 'rollback performs the persisted stop');
  assert.ok(await waitGone(workerPid), 'the fleet ends stopped');
  assert.doesNotMatch(daemonLog(mod), /was down while quiesced — rescheduling/);
  assert.equal(mod.readSupervisorPendingStop(fake.pid), null, 'the record is consumed');
  assert.equal(mod.readSupervisorState(), null, 'no supervisor state is left behind');
  assert.ok(existsSync(join(HOME, 'fleet.json')), 'a signal stop keeps the desired fleet record (never erased, never invented)');
});

test('#373: a stop recorded during rollback-phase with clear-fleet never recreates fleet.json even when the predecessor also deferred a signal stop', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const ctx = await setupQuiescedPredecessor(t, 's373-both');
  const { mod, oldPid, workerPid, HOME } = ctx;
  const { spawn } = await import('node:child_process');
  const succ = spawn(process.execPath, ['-e', 'setInterval(()=>{},1<<30)'], { stdio: 'ignore' });
  ctx.cleanup.push(() => { try { process.kill(succ.pid, 'SIGKILL'); } catch { /* ignore */ } });
  const prep = await mod.supervisorRequest({ op: 'prepare-upgrade', pid: succ.pid, version: '9.9.9' }, { timeoutMs: 500, responseTimeoutMs: 5000 });
  assert.equal(prep.ok, true);
  // The successor accepted an explicit `stop` (clear-fleet) and recorded it …
  assert.equal(mod.recordSupervisorPendingStop({ successorPid: succ.pid, predecessorPid: oldPid, clearFleet: true }), true);
  rmSync(join(HOME, 'fleet.json'), { force: true });
  // … then the service also SIGTERMs the predecessor (keep-fleet signal stop).
  process.kill(oldPid, 'SIGTERM');
  await sleep(300);
  assert.equal(mod.readSupervisorPendingStop(succ.pid, { predecessorPid: oldPid })?.clearFleet, true, 'the later signal stop did not weaken the clear-fleet intent');
  process.kill(succ.pid, 'SIGKILL');
  assert.ok(await waitGone(oldPid), 'the predecessor stops');
  assert.ok(await waitGone(workerPid), 'the fleet ends stopped');
  assert.ok(!existsSync(join(HOME, 'fleet.json')), 'fleet.json is never recreated');
});

test('#373: a stop recorded for a successor is performed once the predecessor retires (forward lost after successor start)', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only'); return; }
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s373-after-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEntry = process.env.C8CTL_NANO_ENTRY;
  const prevAck = process.env.NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS;
  process.env.C8CTL_NANO_HOME = HOME;
  process.env.NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS = '1500';
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim);
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  const { spawn } = await import('node:child_process');
  let successorPid = null;
  let workerPid = null;
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    for (const p of [successorPid, workerPid]) if (p) { try { process.kill(p, 'SIGKILL'); } catch { /* ignore */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
    mod.clearSupervisorState();
    restoreEnv('C8CTL_NANO_ENTRY', prevEntry);
    restoreEnv('C8CTL_NANO_HOME', prevHome);
    restoreEnv('NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS', prevAck);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });
  const state = await mod.startSupervisorDaemon();
  const oldPid = state.pid;
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  for (let i = 0; i < 40 && !workerPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === added.worker.id);
    if (w && w.state === 'running' && w.pid) workerPid = w.pid; else await sleep(50);
  }
  assert.ok(workerPid);
  const successor = spawn(process.execPath, [shim, 'nano', 'supervisor', '__daemon'], {
    env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1' }, detached: true, stdio: ['ignore', 'ignore', 'ignore'],
  });
  successor.unref();
  successorPid = successor.pid;
  // The predecessor deferred a stop whose forward was lost: only the on-disk
  // record carries it. Written BEFORE adoption (review on #379): the successor
  // reads it only once the predecessor has exited, and the predecessor cannot
  // retire before the successor adopts, so the record is always in place for the
  // successor's one-shot retirement read — no scheduling race.
  assert.equal(mod.recordSupervisorPendingStop({ successorPid, predecessorPid: oldPid }), true);
  // Adoption is asserted from the durable daemon log after exit, not a live
  // status probe (review on #379): with the record pre-written the successor may
  // adopt, retire the predecessor and exit before any status response lands.
  assert.ok(await waitGone(oldPid, 15000), 'the predecessor retires');
  assert.ok(await waitGone(successorPid, 15000), 'the successor performs the recorded stop');
  assert.ok(await waitGone(workerPid), 'the fleet ends stopped');
  assert.match(daemonLog(mod), new RegExp(`upgrade: adopted \\d+ worker\\(s\\) from predecessor pid ${oldPid}`), 'the successor adopted the fleet');
  assert.match(daemonLog(mod), /retired with a recorded SIGTERM stop — performing it/);
  assert.equal(mod.readSupervisorPendingStop(successorPid), null, 'the record is consumed');
});

// #373 review: the read/merge/write is serialized across processes, so a
// concurrent keep-fleet writer can never overwrite a clear-fleet record.
test('#373 review: concurrent pending-stop writers never lose a clear-fleet record', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s373-conc-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const { spawn: spawnChild } = await import('node:child_process');
    const run = (clearFleet) => new Promise((res, rej) => {
      const code = `const m = await import(${JSON.stringify(pluginUrl.toString())});
        for (let i = 0; i < 40; i++) m.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, force: false, clearFleet: ${clearFleet} });`;
      const c = spawnChild(process.execPath, ['--input-type=module', '-e', code], { env: { ...process.env, C8CTL_NANO_HOME: HOME }, stdio: 'ignore' });
      c.on('exit', (rc) => (rc === 0 ? res() : rej(new Error(`writer exit ${rc}`))));
    });
    await Promise.all([run(true), run(false), run(false), run(false)]);
    const mod = await import(pluginUrl);
    assert.equal(mod.readSupervisorPendingStop(4242, { predecessorPid: 100 })?.clearFleet, true);
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#373 adversarial: stale-lock break is atomic and never deletes a fresh lock', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s373-break-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const lock = join(HOME, 'lk');
    // fresh lock: not broken
    fs.writeFileSync(lock, 'A');
    assert.equal(mod.breakStalePendingStopLock(lock, 5000), false);
    assert.equal(fs.existsSync(lock), true);
    // stale lock: broken exactly once
    const old = new Date(Date.now() - 60_000); fs.utimesSync(lock, old, old);
    assert.equal(mod.breakStalePendingStopLock(lock, 5000), true);
    assert.equal(fs.existsSync(lock), false);
    // second breaker (its stat raced) finds nothing to break
    assert.throws(() => mod.breakStalePendingStopLock(lock, 5000));
    // a waiter whose stat saw a stale lock but a fresh one was swapped in keeps it
    fs.writeFileSync(lock, 'fresh');
    assert.equal(mod.breakStalePendingStopLock(lock, 5000), false);
    assert.equal(fs.readFileSync(lock, 'utf8'), 'fresh');
    // #373 review: a live owner's lock swapped in between our stat and the break is never displaced
    fs.rmSync(lock); fs.writeFileSync(lock, 'dead'); fs.utimesSync(lock, old, old);
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { afterStat: () => { fs.rmSync(lock); fs.writeFileSync(lock, 'live'); } }), false);
    assert.equal(fs.readFileSync(lock, 'utf8'), 'live', 'live owner lock left in place');
    assert.throws(() => fs.openSync(lock, 'wx'), /EEXIST/, 'no second writer can acquire');
    // even a swapped-in lock that is itself old (same token-less timing) is only broken if it is the observed file
    fs.rmSync(lock); fs.writeFileSync(lock, 'dead2'); fs.utimesSync(lock, old, old);
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { afterStat: () => { fs.rmSync(lock); fs.writeFileSync(lock, 'other'); fs.utimesSync(lock, old, old); } }), false);
    assert.equal(fs.readFileSync(lock, 'utf8'), 'other');
    // a concurrent breaker holding the guard blocks this break
    fs.writeFileSync(`${lock}.break`, '');
    assert.equal(mod.breakStalePendingStopLock(lock, 5000), false);
    assert.equal(fs.existsSync(lock), true);
    fs.rmSync(`${lock}.break`);
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#380 review: legacy mirror recovers a stale lock but never waits on a live one', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s380-mirror-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const target = join(HOME, 'supervisor-stop-pending.json');
    const lock = `${target}.lock`;
    // Virtual clock (no wall-clock timing): `sleep` advances `now` and is
    // recorded, so "nonblocking" is asserted on virtual time, and staleness is
    // set relative to the fixed virtual now, never to Date.now().
    const T0 = 1_700_000_000_000;
    let vnow = T0;
    const sleeps = [];
    const restoreClock = mod.setPendingStopLockClock({ now: () => vnow, sleep: (ms) => { sleeps.push(ms); vnow += ms; } });
    const setMtime = (ms) => { const d = new Date(ms); fs.utimesSync(lock, d, d); };
    try {
      // live lock: skipped within the mirror's bounded wait, lock untouched
      fs.writeFileSync(lock, 'live');
      setMtime(T0);
      const seen = [];
      mod.setLegacyPendingStopMirrorContendedHook((pid) => seen.push(pid));
      const c0 = mod.legacyPendingStopMirrorContentions();
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 4242, predecessorPid: 7, clearFleet: true }, { waitMs: 250 }), false);
      assert.equal(mod.legacyPendingStopMirrorContentions(), c0 + 1, 'live-holder path counted as contended');
      assert.deepEqual(seen, [4242], 'contended hook fired once');
      assert.ok(vnow - T0 <= 250 + 10, `bounded wait on a live lock (virtual ${vnow - T0}ms)`);
      assert.ok(sleeps.length > 0 && sleeps.every((ms) => ms <= 10), 'only short virtual retry pauses');
      assert.equal(fs.readFileSync(lock, 'utf8'), 'live');
      assert.equal(fs.existsSync(target), false);
      // stale lock (crashed holder): broken, record published, lock released
      setMtime(vnow - 10 * 60_000);
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 4242, predecessorPid: 7, clearFleet: true }), true);
      const rec = JSON.parse(fs.readFileSync(target, 'utf8'));
      assert.equal(rec.successorPid, 4242); assert.equal(rec.predecessorPid, 7); assert.equal(rec.clearFleet, true);
      assert.equal(fs.existsSync(lock), false);
      assert.equal(mod.legacyPendingStopMirrorContentions(), c0 + 1, 'stale-lock recovery is not contention');
      assert.deepEqual(seen, [4242]);
      // FRESH lock whose owner pid is dead: recovered by the mirror itself (not
      // by age), and only this path fires the recovery hook/counter.
      const rec0 = mod.legacyPendingStopMirrorRecoveries();
      const recSeen = [];
      mod.setLegacyPendingStopMirrorRecoveredHook((pid) => recSeen.push(pid));
      fs.writeFileSync(lock, '999999.0.dead');
      setMtime(vnow); // fresh by the virtual clock: only dead-owner recovery can break it
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 4243, predecessorPid: 7 }, { isOwnerAlive: () => false }), true);
      assert.equal(mod.legacyPendingStopMirrorRecoveries(), rec0 + 1, 'dead-holder recovery counted');
      assert.deepEqual(recSeen, [4243]);
      assert.equal(fs.existsSync(lock), false);
      // an uncontended write does not count as recovery
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 4243, predecessorPid: 7 }), true);
      assert.equal(mod.legacyPendingStopMirrorRecoveries(), rec0 + 1);
    } finally {
      restoreClock();
      mod.setLegacyPendingStopMirrorRecoveredHook(null);
      mod.setLegacyPendingStopMirrorContendedHook(null);
    }
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#373 review: a held pending-stop lock serializes the writer; a stale lock is broken', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s373-lock-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const order = [];
    mod.withPendingStopLock(() => {
      // #373 review: nested acquisition cannot get the lock; fn must NOT run unowned.
      assert.throws(() => mod.withPendingStopLock(() => order.push('inner'), { waitMs: 50 }), /could not acquire/);
      assert.equal(mod.withPendingStopLock(() => order.push('inner'), { waitMs: 50, onTimeout: () => 'timed-out' }), 'timed-out');
      // A stop recorded while the lock is held elsewhere is preserved as an independent intent, not dropped.
      // #376: the lock is HELD (by us) so the legacy mirror cannot be written:
      // the record reports not-persisted, but the lossless intent still lands.
      assert.equal(mod.recordSupervisorPendingStop({ successorPid: 9, predecessorPid: 2, clearFleet: true }), false);
      order.push('outer');
    });
    assert.deepEqual(order, ['outer']);
    assert.deepEqual(mod.readSupervisorPendingStop(9, { predecessorPid: 2 }), { signal: 'SIGTERM', force: true, clearFleet: true });
    // keep-fleet main record + clear-fleet intent merge monotonically
    mod.recordSupervisorPendingStop({ successorPid: 9, predecessorPid: 2, clearFleet: false });
    assert.equal(mod.readSupervisorPendingStop(9, { predecessorPid: 2 }).clearFleet, true);
    mod.clearSupervisorPendingStop({ successorPid: 9 });
    assert.equal(mod.readSupervisorPendingStop(9), null);
    const { writeFileSync: wf, utimesSync: ut, existsSync: ex } = await import('node:fs');
    const lock = join(HOME, 'supervisor-stop-pending.json.lock');
    wf(lock, '');
    const old = new Date(Date.now() - 60_000); ut(lock, old, old);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 7, predecessorPid: 1, clearFleet: true }), true);
    assert.equal(mod.readSupervisorPendingStop(7)?.clearFleet, true);
    assert.equal(ex(lock), false, '#376: a STALE mirror lock is broken so the legacy record is written');
    // A LIVE (fresh) lock never delays or blocks a record, and two writers'
    // records both survive — no shared read/modify/write exists to lose one.
    wf(lock, 'live-owner');
    const t0 = clock.now();
    // #376: a HELD live lock blocks the legacy mirror → not persisted (false);
    // the wait on it is short and bounded, and the intents still survive.
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 11, predecessorPid: 3, force: false, clearFleet: true }), false);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 11, predecessorPid: 3, signal: 'SIGINT', force: true, clearFleet: false }), false);
    assert.ok(clock.now() - t0 <= 2 * 300, 'record waits on a held lock only for a short bound');
    assert.equal((await import('node:fs')).readFileSync(lock, 'utf8'), 'live-owner', 'a live owner lock is never touched');
    assert.deepEqual(mod.readSupervisorPendingStop(11, { predecessorPid: 3 }), { signal: 'SIGTERM', force: true, clearFleet: true });
  } finally {
    clock?.restore(); restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#373 review: a failed stop-intent write during a handoff refuses the stop (never acknowledged)', async () => {
  const { mkdtempSync, writeFileSync: wf } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const dir = mkdtempSync(join(tmpdir(), 's373-fail-'));
  const prev = process.env.C8CTL_NANO_HOME;
  const mod = await import('./c8ctl-plugin.js');
  try {
    const alive = () => true;
    // Injected failing writer (returns false) and a throwing writer are both refusals.
    let r = mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: alive, record: () => false, force: false, clearFleet: true });
    assert.equal(r.ok, false); assert.match(r.error, /could not persist the stop intent/);
    r = mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: alive, record: () => { throw new Error('EIO'); }, force: true, clearFleet: false });
    assert.equal(r.ok, false);
    // The real writer failing on disk (state home is a regular file) is also refused.
    const blocker = join(dir, 'blocker'); wf(blocker, 'x');
    process.env.C8CTL_NANO_HOME = join(blocker, 'sub');
    r = mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: alive, record: mod.recordSupervisorPendingStop, force: false, clearFleet: true });
    assert.equal(r.ok, false, 'a real failing persistence write refuses the stop');
    // No open handoff → nothing to persist, stop proceeds; successful write → ok.
    assert.equal(mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: () => false, record: () => false }).ok, true);
    assert.equal(mod.guardHandoffStop({ predecessorPid: null, selfPid: 200, isAlive: alive, record: () => false }).ok, true);
    assert.equal(mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: alive, record: () => true }).persisted, true);
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(dir, { recursive: true, force: true });
  }
});

test('#376: mixed-version rollback — a STALE mirror lock (dead owner or aged) is broken and the legacy stop persists', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-stale-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  const legacyFile = join(HOME, 'supervisor-stop-pending.json');
  const legacyRead = (succ, pred) => {
    try { const r = JSON.parse(readFileSync(legacyFile, 'utf8')); return r.successorPid === succ && r.predecessorPid === pred ? r : null; } catch { return null; }
  };
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const lock = `${legacyFile}.lock`;
    // FRESH lock whose owner pid is gone (crashed writer) → broken immediately.
    fs.writeFileSync(lock, '999999.1.x');
    const t0 = clock.now();
    assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 31, predecessorPid: 5, clearFleet: true }, { isOwnerAlive: () => false }), true);
    assert.equal(clock.now() - t0, 0, 'dead-owner lock broken without waiting');
    assert.equal(legacyRead(31, 5)?.clearFleet, true, 'legacy predecessor sees the stop');
    assert.equal(fs.existsSync(lock), false);
    // AGED lock with no parseable owner (legacy/foreign) → broken past the bound.
    // (#382: an aged lock with a LIVE owner is never broken — see the #382 tests.)
    fs.writeFileSync(lock, 'legacy-no-owner');
    const old = new Date(Date.now() - 60_000); fs.utimesSync(lock, old, old);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 32, predecessorPid: 6, force: false }), true);
    assert.ok(legacyRead(32, 6));
    assert.equal(mod.pendingStopLockOwnerPid('123.4.z'), 123);
    assert.equal(mod.pendingStopLockOwnerPid('garbage'), null);
  } finally {
    clock?.restore(); restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376: mixed-version rollback — a HELD mirror lock means the stop is never acknowledged across handover', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-held-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const legacyFile = join(HOME, 'supervisor-stop-pending.json');
    fs.writeFileSync(`${legacyFile}.lock`, `${process.ppid}.${Date.now()}.held`);
    // Socket stop: guardHandoffStop refuses (fails the request).
    const r = mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: () => true, record: mod.recordSupervisorPendingStop, force: false, clearFleet: true });
    assert.equal(r.ok, false, 'stop refused — never acknowledged while the legacy record is unwritten');
    assert.equal(fs.existsSync(legacyFile), false, 'nothing a legacy predecessor could misread');
    assert.equal(fs.readFileSync(`${legacyFile}.lock`, 'utf8').endsWith('.held'), true, 'a live held lock is never broken');
    // Signal path: the handover is aborted by delivering the stop to the predecessor.
    const sent = [];
    assert.equal(mod.abortHandoverWithStop({ predecessorPid: 100, signal: 'SIGTERM', kill: (p, s) => sent.push([p, s]) }), true);
    assert.deepEqual(sent, [[100, 'SIGTERM']]);
    assert.equal(mod.abortHandoverWithStop({ predecessorPid: 100, kill: () => { throw new Error('ESRCH'); } }), false);
    assert.equal(mod.abortHandoverWithStop({ predecessorPid: process.pid, kill: () => sent.push('x') }), false);
  } finally {
    clock?.restore(); restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#367 review: later stop requests merge into the record without weakening force/clearFleet', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s367-merge-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, signal: 'SIGINT', force: false, clearFleet: true });
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, signal: 'SIGTERM', force: false, clearFleet: false });
    assert.deepEqual(mod.readSupervisorPendingStop(4242, { predecessorPid: 100 }), { signal: 'SIGINT', force: false, clearFleet: true }, 'clearFleet stays sticky');
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, force: true });
    assert.deepEqual(mod.readSupervisorPendingStop(4242, { predecessorPid: 100 }), { signal: 'SIGINT', force: true, clearFleet: true }, 'force escalation is recorded');
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 100, force: false });
    assert.equal(mod.readSupervisorPendingStop(4242, { predecessorPid: 100 }).force, true, 'a later graceful stop never weakens force');
    mod.recordSupervisorPendingStop({ successorPid: 4242, predecessorPid: 200, force: false });
    assert.deepEqual(mod.readSupervisorPendingStop(4242, { predecessorPid: 200 }), { signal: 'SIGTERM', force: false, clearFleet: false }, 'a different handoff does not inherit');
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#373 review: a stop is mirrored into the legacy record a pre-#373 predecessor reads (mixed-version handover)', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s373-legacy-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  // The pre-#373 reader: ONLY supervisor-stop-pending.json, keyed by both pids.
  const legacyRead = (succ, pred) => {
    try {
      const rec = JSON.parse(readFileSync(join(HOME, 'supervisor-stop-pending.json'), 'utf8'));
      if (!rec || rec.successorPid !== succ || rec.predecessorPid !== pred) return null;
      return { signal: rec.signal, force: rec.force !== false, clearFleet: rec.clearFleet === true };
    } catch { return null; }
  };
  try {
    const mod = await import(pluginUrl);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 21, predecessorPid: 4, clearFleet: true }), true);
    assert.deepEqual(legacyRead(21, 4), { signal: 'SIGTERM', force: true, clearFleet: true }, 'an old predecessor sees the accepted clear-fleet stop');
    // a later keep-fleet record never weakens the legacy copy either
    mod.recordSupervisorPendingStop({ successorPid: 21, predecessorPid: 4, signal: 'SIGINT', force: false, clearFleet: false });
    assert.equal(legacyRead(21, 4).clearFleet, true);
    assert.ok(!existsSync(join(HOME, 'supervisor-stop-pending.json.lock')), 'the mirror releases its lock');
    mod.clearSupervisorPendingStop({ successorPid: 21 });
    assert.equal(legacyRead(21, 4), null, 'clear drops the legacy copy too');
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: lock acquisition/break/publish are guard-serialized and every retry is bounded', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-guard-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const target = join(HOME, 'supervisor-stop-pending.json');
    const lock = `${target}.lock`;
    // acquisition honours the break guard: no fresh lock is created while a breaker holds it
    fs.writeFileSync(`${lock}.break`, '');
    assert.equal(mod.acquirePendingStopLock(lock, 'tok', { waitMs: 50, staleMs: 5000 }), false);
    assert.equal(fs.existsSync(lock), false, 'no lock created under a held guard');
    fs.rmSync(`${lock}.break`);
    // a directory squatting the lock path (persistent non-ENOENT break error) honours the deadline
    fs.mkdirSync(lock); const old = new Date(Date.now() - 60_000); fs.utimesSync(lock, old, old);
    let t0 = clock.now();
    assert.equal(mod.acquirePendingStopLock(lock, 'tok', { waitMs: 100, staleMs: 5000 }), false);
    assert.ok(clock.now() - t0 <= 100 + 10, 'bounded');
    t0 = clock.now();
    assert.equal(mod.withPendingStopLock(() => 'ran', { waitMs: 100, onTimeout: () => 'timeout' }), 'timeout');
    assert.ok(clock.now() - t0 <= 100 + 10, 'cleanup loop bounded');
    assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 7, predecessorPid: 5 }, { waitMs: 100 }), false);
    fs.rmdirSync(lock);
    // a displaced writer (its aged lock was broken and re-taken by another) never publishes
    fs.writeFileSync(target, JSON.stringify({ successorPid: 9, predecessorPid: 5, clearFleet: true }));
    const r = mod.mirrorLegacyPendingStop({ successorPid: 9, predecessorPid: 6 }, { waitMs: 100, beforePublish: () => fs.writeFileSync(lock, 'other.owner') });
    assert.equal(r, false, 'displaced writer refuses');
    assert.equal(JSON.parse(fs.readFileSync(target, 'utf8')).clearFleet, true, 'newer record untouched');
    assert.equal(fs.readFileSync(lock, 'utf8'), 'other.owner', 'new owner lock untouched');
  } finally {
    clock?.restore();
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#379 review: legacy record CLEAR is fenced — ownership check + rm run under the guard', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s379-clr-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const target = join(HOME, 'supervisor-stop-pending.json');
    const lock = `${target}.lock`;
    // owned clear removes the matching record
    fs.writeFileSync(target, JSON.stringify({ successorPid: 9, predecessorPid: 5 }));
    assert.equal(mod.clearLegacyPendingStopFenced({ successorPid: 9 }), true);
    assert.equal(fs.existsSync(target), false);
    // another successor's record is kept
    fs.writeFileSync(target, JSON.stringify({ successorPid: 8, predecessorPid: 5 }));
    assert.equal(mod.clearLegacyPendingStopFenced({ successorPid: 9 }), false);
    assert.equal(fs.existsSync(target), true);
    // a breaker between the successor check and the rm is locked out by the guard
    fs.writeFileSync(target, JSON.stringify({ successorPid: 9, predecessorPid: 5 }));
    let broke = null;
    assert.equal(mod.clearLegacyPendingStopFenced({ successorPid: 9 }, { staleMs: 0, afterCheck: () => {
      const aged = new Date(clock.now() - 60_000); fs.utimesSync(lock, aged, aged); // stale vs virtual now, so only the guard can refuse
      broke = mod.breakStalePendingStopLock(lock, 0, { isOwnerAlive: () => false });
    } }), true);
    assert.equal(broke, false, 'breaker cannot act while the clear holds the guard');
    // a displaced clearer (lock replaced by a newer writer) never deletes the newer record
    fs.writeFileSync(target, JSON.stringify({ successorPid: 9, predecessorPid: 6, clearFleet: true }));
    assert.equal(mod.clearLegacyPendingStopFenced({ successorPid: 9 }, { afterCheck: () => fs.writeFileSync(lock, 'other.owner') }), false);
    assert.equal(JSON.parse(fs.readFileSync(target, 'utf8')).clearFleet, true, 'newer record untouched');
    assert.equal(fs.readFileSync(lock, 'utf8'), 'other.owner', 'new owner lock untouched');
  } finally {
    clock?.restore();
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#376 review: lock RELEASE is guard-serialized — a break+reacquire cannot slip between check and rm', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-rel-'));
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const lock = join(HOME, 'x.lock');
    // a breaker/acquirer injected between token check and rm is locked out by the guard
    fs.writeFileSync(lock, 'mine');
    let broke = null, acquired = null;
    const ok = mod.releasePendingStopLock(lock, 'mine', { staleMs: 0, afterCheck: () => {
      const aged = new Date(clock.now() - 60_000); fs.utimesSync(lock, aged, aged); // stale vs virtual now, so only the guard can refuse
      broke = mod.breakStalePendingStopLock(lock, 0, { isOwnerAlive: () => false });
      acquired = mod.acquirePendingStopLock(lock, 'fresh', { waitMs: 0, staleMs: 60_000 });
    } });
    assert.equal(ok, true);
    assert.equal(broke, false, 'breaker refused while release holds the guard');
    assert.equal(acquired, false, 'no fresh lock created mid-release');
    assert.equal(fs.existsSync(lock), false);
    // a fresh lock owned by someone else is never deleted
    fs.writeFileSync(lock, 'fresh');
    assert.equal(mod.releasePendingStopLock(lock, 'mine'), false);
    assert.equal(fs.readFileSync(lock, 'utf8'), 'fresh');
    // guard busy -> bounded, lock left for stale-break
    fs.writeFileSync(lock, 'mine'); fs.writeFileSync(`${lock}.break`, '');
    const t0 = clock.now();
    assert.equal(mod.releasePendingStopLock(lock, 'mine', { waitMs: 50, staleMs: 60_000 }), false);
    assert.ok(clock.now() - t0 <= 50 + 5);
    assert.equal(fs.existsSync(lock), true);
  } finally {
    clock?.restore(); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: a refused socket stop retracts its own intent but keeps earlier accepted ones', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-retract-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    // an earlier accepted keep-fleet stop
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 200, predecessorPid: 100, clearFleet: false, force: false }), true);
    // hold the legacy lock with a live owner so the mirror times out
    fs.writeFileSync(join(HOME, 'supervisor-stop-pending.json.lock'), `${process.pid}.1.y`);
    const r = mod.guardHandoffStop({ predecessorPid: 100, selfPid: 200, isAlive: () => true, record: mod.recordSupervisorPendingStop, force: true, clearFleet: true });
    assert.equal(r.ok, false);
    const rec = mod.readSupervisorPendingStop(200, { predecessorPid: 100 });
    assert.equal(rec?.clearFleet, false, 'refused clear-fleet stop is not actionable');
    assert.ok(rec, 'earlier accepted stop preserved');
    // signal-path (no retract) keeps its recovery intent
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 200, predecessorPid: 100, clearFleet: true }), false);
    assert.equal(mod.readSupervisorPendingStop(200, { predecessorPid: 100 })?.clearFleet, true);
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#376 review: a live owner\'s .break guard is never reclaimed on age alone', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-guard-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const guard = join(HOME, 'lk.break');
    const old = new Date(Date.now() - 60_000);
    // suspended LIVE owner, aged past the bound: kept
    fs.writeFileSync(guard, '4242.1.x'); fs.utimesSync(guard, old, old);
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => true), false);
    assert.equal(fs.existsSync(guard), true);
    // acquire/break both refuse while that guard is held
    const lock = join(HOME, 'lk');
    assert.equal(mod.acquirePendingStopLock(lock, 'T', { waitMs: 30, staleMs: 5000, isOwnerAlive: () => true }), false);
    assert.equal(fs.existsSync(guard), true, 'acquire never reclaims a live owner\'s guard');
    // dead owner (even fresh): reclaimed
    fs.writeFileSync(guard, '4242.1.x');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), true);
    // ownerless guard: only past the age bound
    fs.writeFileSync(guard, '');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), false);
    fs.utimesSync(guard, old, old);
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), true);
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: a failed intent write never publishes the legacy mirror', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-intent-'));
  const prev = process.env.C8CTL_NANO_HOME;
  // state home is a FILE: the intent write fails
  const homeFile = join(HOME, 'not-a-dir');
  const fs = await import('node:fs');
  fs.writeFileSync(homeFile, 'x');
  process.env.C8CTL_NANO_HOME = homeFile;
  try {
    const mod = await import(pluginUrl);
    assert.equal(mod.recordSupervisorPendingStop({ successorPid: 31, predecessorPid: 5 }), false);
    assert.equal(fs.readFileSync(homeFile, 'utf8'), 'x');
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: abortHandoverWithStop notifies the owning service anchor first', async () => {
  const mod = await import(pluginUrl);
  const sent = [];
  const env = { NANO_SUPERVISOR_ANCHOR_PID: '77' };
  assert.equal(mod.abortHandoverWithStop({ predecessorPid: 100, signal: 'SIGTERM', env, ppid: 77, kill: (p, s) => sent.push([p, s]) }), true);
  assert.deepEqual(sent, [[77, 'SIGTERM']], 'anchor latches stopping and forwards — predecessor not killed behind its back');
  sent.length = 0;
  // anchor env but not our parent: direct predecessor signal
  assert.equal(mod.abortHandoverWithStop({ predecessorPid: 100, env, ppid: 1, kill: (p, s) => sent.push([p, s]) }), true);
  assert.deepEqual(sent, [[100, 'SIGTERM']]);
  sent.length = 0;
  // anchor gone: falls back to the predecessor
  assert.equal(mod.abortHandoverWithStop({ predecessorPid: 100, env, ppid: 77, kill: (p, s) => { if (p === 77) throw new Error('ESRCH'); sent.push([p, s]); } }), true);
  assert.deepEqual(sent, [[100, 'SIGTERM']]);
});

test('#376 review: concurrent dead-guard reclaimers are serialized (a live replacement is never deleted)', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-reclaim-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const guard = join(HOME, 'lk.break');
    fs.writeFileSync(guard, '4242.1.dead');
    let inner = null;
    // While reclaimer A holds the reclaim mutex (after its final identity
    // check), reclaimer B must refuse, so it cannot remove the dead guard and
    // let a live replacement appear under A.
    const r = mod.reclaimDeadLockGuard(guard, 5000, () => false, {
      afterCheck: () => { inner = mod.reclaimDeadLockGuard(guard, 5000, () => false); },
    });
    assert.equal(r, true);
    assert.equal(inner, false, 'second reclaimer refuses while the reclaim mutex is held');
    assert.equal(fs.existsSync(`${guard}.reclaim`), false, 'mutex released');
    // a stale mutex left by a DEAD reclaimer is cleared, a live one kept
    const old = new Date(Date.now() - 60_000);
    fs.writeFileSync(`${guard}.reclaim`, '4343.1.x'); fs.utimesSync(`${guard}.reclaim`, old, old);
    fs.writeFileSync(guard, '4242.1.dead');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, (p) => p !== 4242 && p !== 4343 ? true : p === 4343), false);
    assert.equal(fs.existsSync(`${guard}.reclaim`), true, 'live reclaimer mutex kept');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), false);
    assert.equal(fs.existsSync(`${guard}.reclaim`), false, 'dead stale mutex cleared');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), true);
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: stale reclaim-mutex takeover is fenced (a live replacement mutex is never moved aside)', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-mtx-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const guard = join(HOME, 'lk.break');
    const mutex = `${guard}.reclaim`;
    fs.writeFileSync(guard, '4242.1.dead');
    const old = new Date(Date.now() - 60_000);
    fs.writeFileSync(mutex, '4343.1.x'); fs.utimesSync(mutex, old, old);
    const live = `${process.pid}.9.live`;
    // Between A's dead-check and its rename, B takes the stale mutex over and
    // C creates a fresh live one: A must not displace C's mutex.
    const r = mod.reclaimDeadLockGuard(guard, 5000, () => false, {
      beforeTakeover: () => { fs.rmSync(mutex); fs.writeFileSync(mutex, live); },
    });
    assert.equal(r, false);
    assert.equal(fs.readFileSync(mutex, 'utf8'), live, 'live mutex never displaced');
    assert.deepEqual(fs.readdirSync(HOME).filter((n) => n.startsWith('lk.break.reclaim.')), [], 'no aside leftovers');
    // a reclaimer never releases a mutex that is not its own token
    fs.rmSync(mutex);
    const r2 = mod.reclaimDeadLockGuard(guard, 5000, () => false, {
      afterCheck: () => { fs.writeFileSync(mutex, live); },
    });
    assert.equal(r2, true);
    assert.equal(fs.readFileSync(mutex, 'utf8'), live, 'foreign mutex not released');
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: a persisted graceful handoff stop is not escalated by a failed redundant write', async () => {
  const mod = await import(pluginUrl);
  assert.equal(mod.handoffStopPersistedCovers(null, false), false);
  assert.equal(mod.handoffStopPersistedCovers({ force: false }, false), true);
  assert.equal(mod.handoffStopPersistedCovers({ force: false }, true), false, 'a force upgrade not persisted still aborts');
  assert.equal(mod.handoffStopPersistedCovers({ force: true }, true), true);
});

test('#376 review: stale reclaim-mutex takeover never vacates the mutex path; empty stale mutex is recovered', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s376-mtx2-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const guard = join(HOME, 'lk.break');
    const mutex = `${guard}.reclaim`;
    fs.writeFileSync(guard, '4242.1.dead');
    const old = new Date(Date.now() - 60_000);
    fs.writeFileSync(mutex, '4343.1.x'); fs.utimesSync(mutex, old, old);
    // During the takeover window the path stays occupied: a concurrent
    // acquirer fails O_EXCL and a concurrent takeover loses the claim.
    let acquireCode = null; let inner = null;
    const r = mod.reclaimDeadLockGuard(guard, 5000, () => false, {
      beforeTakeover: () => {
        try { fs.closeSync(fs.openSync(mutex, 'wx')); } catch (e) { acquireCode = e.code; }
        inner = mod.reclaimDeadLockGuard(guard, 5000, () => false);
      },
    });
    assert.equal(r, false);
    assert.equal(acquireCode, 'EEXIST', 'mutex never vacant during takeover');
    assert.equal(inner, false, 'second takeover of the same stale instance loses the claim');
    assert.equal(fs.existsSync(guard), true, 'dead guard untouched while contended');
    assert.equal(fs.existsSync(mutex), false, 'stale mutex taken over and released');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), true);
    // Empty (ownerless) stale mutex: recovered on the age bound.
    fs.writeFileSync(guard, '4242.1.dead');
    fs.writeFileSync(mutex, ''); fs.utimesSync(mutex, old, old);
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), false);
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), true);
    // A fresh empty mutex is NOT taken over before the age bound.
    fs.writeFileSync(guard, '4242.1.dead'); fs.writeFileSync(mutex, '');
    assert.equal(mod.reclaimDeadLockGuard(guard, 5000, () => false), false);
    assert.equal(fs.existsSync(mutex), true);
    assert.deepEqual(fs.readdirSync(HOME).filter((n) => /\.(claim|tmp)\./.test(n)), [], 'no claim/tmp leftovers');
  } finally { restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: a takeover claim abandoned by a crashed takeover is recovered; a live one is not', async () => {
  const fs = await import('node:fs');
  const mod = await import('./c8ctl-plugin.js');
  const HOME = mkdtempSync(join(tmpdir(), 'nano-claim-'));
  try {
    const claim = join(HOME, 'm.claim.1-2-3');
    // Crash before mutex replacement: claim left behind by a dead pid.
    fs.writeFileSync(claim, '4444.1.dead');
    assert.equal(mod.acquireTakeoverClaim(claim, `${process.pid}.2.me`, 5000, () => false), true);
    assert.equal(fs.readFileSync(claim, 'utf8'), `${process.pid}.2.me`);
    // Live owner: never touched.
    fs.writeFileSync(claim, '4545.1.live');
    assert.equal(mod.acquireTakeoverClaim(claim, `${process.pid}.3.me`, 5000, () => true), false);
    assert.equal(fs.readFileSync(claim, 'utf8'), '4545.1.live');
    // Ownerless claim: only after the age bound.
    fs.writeFileSync(claim, '');
    assert.equal(mod.acquireTakeoverClaim(claim, `${process.pid}.4.me`, 5000, () => false), false);
    const old = new Date(Date.now() - 60_000); fs.utimesSync(claim, old, old);
    assert.equal(mod.acquireTakeoverClaim(claim, `${process.pid}.5.me`, 5000, () => false), true);
    assert.deepEqual(fs.readdirSync(HOME).filter((n) => /\.tmp\./.test(n)), []);
  } finally { rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 review: recovery never vacates the claim path — a third acquirer can never co-own', async () => {
  const fs = await import('node:fs');
  const mod = await import('./c8ctl-plugin.js');
  const HOME = mkdtempSync(join(tmpdir(), 'nano-claim-third-'));
  try {
    const claim = join(HOME, 'm.claim.1-2-3');
    fs.writeFileSync(claim, '4444.1.dead');
    let bWon = null; let cWon = null; let cMid = null;
    const aWon = mod.acquireTakeoverClaim(claim, `${process.pid}.1.A`, 5000, () => false, () => {
      bWon = mod.acquireTakeoverClaim(claim, `${process.pid}.1.B`, 5000, () => false, undefined, 0, () => {
        // Third acquirer while B is mid-recovery: path must stay occupied.
        cMid = mod.acquireTakeoverClaim(claim, `${process.pid}.1.C`, 5000, () => false);
      });
      // Third acquirer after B wins (B's claim is live).
      cWon = mod.acquireTakeoverClaim(claim, `${process.pid}.2.C`, 5000, (pid) => pid === process.pid);
    });
    assert.equal(bWon, true);
    assert.equal(cMid, false);
    assert.equal(cWon, false);
    assert.equal(aWon, false);
    assert.equal(fs.readFileSync(claim, 'utf8'), `${process.pid}.1.B`);
    assert.deepEqual(fs.readdirSync(HOME).filter((n) => n !== 'm.claim.1-2-3'), [], 'no leftovers');
  } finally { rmSync(HOME, { recursive: true, force: true }); }
});

test('#376 adversarial: two recoverers racing on one dead claim — exactly one wins', async () => {
  const fs = await import('node:fs');
  const mod = await import('./c8ctl-plugin.js');
  const HOME = mkdtempSync(join(tmpdir(), 'nano-claim-race-'));
  try {
    for (const dead of ['4444.1.dead', '']) {
      const claim = join(HOME, 'm.claim.1-2-3');
      fs.rmSync(claim, { force: true });
      fs.writeFileSync(claim, dead);
      if (dead === '') { const old = new Date(Date.now() - 60_000); fs.utimesSync(claim, old, old); }
      let bWon = null;
      // A has observed the dead owner; B recovers in between A's check and A's move.
      const aWon = mod.acquireTakeoverClaim(claim, `${process.pid}.1.A`, 5000, () => false, () => {
        bWon = mod.acquireTakeoverClaim(claim, `${process.pid}.1.B`, 5000, () => false);
      });
      assert.equal(bWon, true);
      assert.equal(aWon, false, 'A must not also win');
      assert.equal(fs.readFileSync(claim, 'utf8'), `${process.pid}.1.B`);
      assert.deepEqual(fs.readdirSync(HOME).filter((n) => /\.(tmp|dead|recover)\./.test(n)), []);
    }
  } finally { rmSync(HOME, { recursive: true, force: true }); }
});

test('#377 answer: an accepted (persisted) graceful drain stays covered across a failed redundant re-write', async () => {
  const mod = await import(pluginUrl);
  // socket stop path persisted a graceful stop before acknowledging it
  let st = mod.noteHandoffStopPersisted(null, false);
  assert.equal(mod.handoffStopPersistedCovers(st, false), true, 'shutdown must not abort the accepted drain');
  // a later force persisted is sticky; a graceful note never weakens it
  st = mod.noteHandoffStopPersisted(st, true);
  st = mod.noteHandoffStopPersisted(st, false);
  assert.equal(mod.handoffStopPersistedCovers(st, true), true);
});

test('#377 answer: two contenders on the .break guard — ownership is token check-and-take', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s377-guard-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const lock = join(HOME, 'lk');
    const guard = `${lock}.break`;
    // contender A holds the guard (live); contender B cannot acquire or release under it
    fs.writeFileSync(guard, '4242.1.a');
    assert.equal(mod.acquirePendingStopLock(lock, 'B', { waitMs: 30, staleMs: 5000, isOwnerAlive: () => true }), false);
    assert.equal(fs.readFileSync(guard, 'utf8'), '4242.1.a', 'B never takes or removes A\'s guard');
    // A dies: B reclaims by token-compare take, then acquires
    assert.equal(mod.acquirePendingStopLock(lock, 'B', { waitMs: 200, staleMs: 5000, isOwnerAlive: () => false }), true);
    assert.equal(fs.readFileSync(lock, 'utf8'), 'B');
    assert.equal(fs.existsSync(guard), false, 'B released its own guard');
    assert.equal(mod.releasePendingStopLock(lock, 'B', { waitMs: 50 }), true);
  } finally {
    clock?.restore(); restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

test('#378: shutdown signalling is idempotent under a contended mirror lock (no anchor feedback loop)', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s378-loop-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const legacyFile = join(HOME, 'supervisor-stop-pending.json');
    // a LIVE owner holds the mirror lock for the whole test (contended)
    writeFileSync(`${legacyFile}.lock`, `${process.ppid}.${clock.now()}.held`);
    const sent = [];
    // the service anchor forwards whatever it receives back to every daemon child
    // (this successor included), which re-enters shutdown → recordHandoffStop.
    const env = { NANO_SUPERVISOR_ANCHOR_PID: '' };
    let state = { persisted: null, abortSent: false };
    const step = (force) => {
      state = mod.applyHandoffStopRecord(state, {
        force,
        record: () => mod.recordSupervisorPendingStop({ successorPid: 200, signal: 'SIGTERM', force, predecessorPid: 100 }),
        abort: () => mod.abortHandoverWithStop({ predecessorPid: 100, signal: 'SIGTERM', env, kill: (p, s) => sent.push([p, s]) }),
      });
    };
    step(false); // the original stop: lock contended → abort once
    for (let i = 0; i < 5; i++) step(i % 2 === 0); // redelivered signals, including a force escalation
    assert.deepEqual(sent, [[100, 'SIGTERM']], 'the abort is signalled exactly once');
    assert.equal(state.abortSent, true);
    assert.equal(state.persisted, null, 'nothing persisted while the lock is held');
    assert.equal(readFileSync(`${legacyFile}.lock`, 'utf8').endsWith('.held'), true, 'live lock untouched');
    // once the stop does persist, it is recorded (no further abort either)
    rmSync(`${legacyFile}.lock`);
    step(true);
    assert.deepEqual(state.persisted, { force: true });
    assert.equal(sent.length, 1);
    // a stop already persisted at same-or-stronger force never aborts
    const covered = mod.applyHandoffStopRecord({ persisted: { force: true }, abortSent: false }, { force: true, record: () => false, abort: () => sent.push('x') });
    assert.equal(covered.abortSent, false);
    assert.equal(sent.length, 1);
  } finally { clock?.restore(); restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

// #382: stale-lock breaking checks holder LIVENESS (pid + start time) before age.
test('#382: dead holder → lock broken; live but stalled holder → kept (both lock helpers)', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s382-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const legacyFile = join(HOME, 'supervisor-stop-pending.json');
    const lock = `${legacyFile}.lock`;
    const old = new Date(Date.now() - 10 * 60_000);
    const start = Buffer.from('lx:777', 'utf8').toString('base64url');
    // Token carries pid AND start time.
    const tok = mod.pendingStopLockToken();
    assert.equal(mod.pendingStopLockOwnerPid(tok), process.pid);
    assert.equal(mod.pendingStopLockOwnerStart(`4242.1.z.${start}`), 'lx:777');

    // LIVE holder stalled far past the age bound: never broken, by either helper.
    const alive = (pid, st) => mod.isLockHolderAlive(pid, st, { isAlive: () => true, startOf: () => 'lx:777' });
    fs.writeFileSync(lock, `4242.1.live.${start}`); fs.utimesSync(lock, old, old);
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { isOwnerAlive: alive }), false);
    assert.equal(mod.acquirePendingStopLock(lock, 'X', { waitMs: 50, staleMs: 5000, isOwnerAlive: alive }), false);
    assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 41, predecessorPid: 7 }, { waitMs: 50, isOwnerAlive: alive }), false);
    assert.equal(fs.readFileSync(lock, 'utf8'), `4242.1.live.${start}`, 'a live holder\'s lock is kept');

    // Same pid alive but a DIFFERENT start time (PID reuse) → holder is dead → broken.
    const reused = (pid, st) => mod.isLockHolderAlive(pid, st, { isAlive: () => true, startOf: () => 'lx:999' });
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { isOwnerAlive: reused }), true);
    assert.equal(fs.existsSync(lock), false);

    // DEAD holder, fresh lock → broken at once, by either helper.
    const dead = (pid, st) => mod.isLockHolderAlive(pid, st, { isAlive: () => false });
    fs.writeFileSync(lock, `4242.1.dead.${start}`);
    assert.equal(mod.acquirePendingStopLock(lock, 'Y', { waitMs: 50, staleMs: 5000, isOwnerAlive: dead }), true);
    assert.equal(mod.releasePendingStopLock(lock, 'Y'), true);
    fs.writeFileSync(lock, `4242.1.dead.${start}`);
    assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 42, predecessorPid: 8 }, { waitMs: 50, isOwnerAlive: dead }), true);
    assert.equal(fs.existsSync(lock), false);

    // STARTLESS token (pre-#382 writer / no start probe) with a LIVE pid: an
    // unknown fingerprint does not prove reuse, so it is kept regardless of age.
    const liveNoStart = (pid, st) => mod.isLockHolderAlive(pid, st, { isAlive: () => true, startOf: () => 'lx:1' });
    fs.writeFileSync(lock, '4242.1.legacy');
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { isOwnerAlive: liveNoStart }), false, 'young startless live lock kept');
    fs.utimesSync(lock, old, old);
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { isOwnerAlive: liveNoStart }), false, 'aged startless live lock kept');
    assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 43, predecessorPid: 9 }, { waitMs: 50, isOwnerAlive: liveNoStart }), false);
    assert.equal(fs.readFileSync(lock, 'utf8'), '4242.1.legacy');
    // Same for a startless token naming our own (live) pid: kept.
    fs.writeFileSync(lock, `${process.pid}.1.legacy`); fs.utimesSync(lock, old, old);
    assert.equal(mod.breakStalePendingStopLock(lock, 5000, { isOwnerAlive: liveNoStart }), false);

    // Only ENOENT means the lock dir is gone; other stat errors retain the token.
    const errOf = (code) => () => { throw Object.assign(new Error(code), { code }); };
    assert.equal(mod.lockDirMissing('/x', errOf('ENOENT')), true);
    assert.equal(mod.lockDirMissing('/x', errOf('EACCES')), false);
    assert.equal(mod.lockDirMissing('/x', errOf('EIO')), false);
    assert.equal(mod.lockDirMissing('/x', () => ({})), false);
    // Release timing out on guard contention must not wedge our own lock:
    // the leaked token is retried (token-fenced) once the guard clears.
    mod.retryLeakedPendingStopLocks(); mod.leakedPendingStopTokens.clear();
    const ltok = mod.pendingStopLockToken();
    rmSync(lock, { force: true });
    assert.equal(mod.acquirePendingStopLock(lock, ltok, { waitMs: 50, staleMs: 5000 }), true);
    fs.writeFileSync(`${lock}.break`, `${process.pid}.1.g`);
    assert.equal(mod.releasePendingStopLock(lock, ltok, { waitMs: 20 }), false);
    assert.equal(fs.existsSync(lock), true);
    rmSync(`${lock}.break`, { force: true });
    assert.equal(mod.retryLeakedPendingStopLocks(), true);
    assert.equal(fs.existsSync(lock), false, 'leaked release cleaned up after contention');
    // ...and a fresh acquirer also reclaims a leaked token directly.
    assert.equal(mod.acquirePendingStopLock(lock, ltok, { waitMs: 50, staleMs: 5000 }), true);
    fs.writeFileSync(`${lock}.break`, `${process.pid}.1.g`);
    assert.equal(mod.releasePendingStopLock(lock, ltok, { waitMs: 20 }), false);
    rmSync(`${lock}.break`, { force: true });
    const tok2 = mod.pendingStopLockToken();
    assert.equal(mod.acquirePendingStopLock(lock, tok2, { waitMs: 50, staleMs: 5000 }), true);
    assert.equal(mod.releasePendingStopLock(lock, tok2), true);
    assert.equal(mod.leakedPendingStopTokens.size, 0);

    // withPendingStopLock (default probe): our own live process's aged lock is kept.
    fs.writeFileSync(lock, mod.pendingStopLockToken()); fs.utimesSync(lock, old, old);
    assert.equal(mod.withPendingStopLock(() => 'ran', { waitMs: 50, onTimeout: () => 'timeout' }), 'timeout');
    rmSync(lock, { force: true });
  } finally {
    clock?.restore(); restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true }); }
});

// #382 review: start fingerprints of different schemes (legacy zone-dependent
// `ps:` vs normalized `psu:`) are incomparable, never "reuse"; and a release whose
// guarded section THROWS still queues token-fenced cleanup.
test('#382: incomparable start tokens never prove reuse; throwing release queues cleanup', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s382b-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    assert.equal(mod.compareStartTokens('lx:1', 'lx:1'), 'same');
    assert.equal(mod.compareStartTokens('lx:1', 'lx:2'), 'different');
    assert.equal(mod.compareStartTokens('psu:Mon', 'psu:Tue'), 'different');
    assert.equal(mod.compareStartTokens('ps:Mon 10:00', 'psu:Mon 09:00'), 'unknown');
    assert.equal(mod.compareStartTokens('ps:Mon 10:00', 'ps:Mon 09:00'), 'unknown');
    assert.equal(mod.compareStartTokens('lx:1', 'psu:x'), 'unknown');
    assert.equal(mod.compareStartTokens(null, 'lx:1'), 'unknown');
    const alive = () => true;
    assert.equal(mod.isLockHolderAlive(1, 'ps:Mon 10:00', { isAlive: alive, startOf: () => 'psu:Mon 09:00' }), true);
    assert.equal(mod.isLockHolderAlive(1, 'psu:a', { isAlive: alive, startOf: () => 'psu:b' }), false);

    const lock = join(HOME, 'supervisor-stop-pending.json.lock');
    const tok = mod.pendingStopLockToken();
    writeFileSync(lock, tok);
    const ok = mod.releasePendingStopLock(lock, tok, { afterCheck: () => { throw Object.assign(new Error('nospc'), { code: 'ENOSPC' }); } });
    assert.equal(ok, false);
    assert.equal(mod.leakedPendingStopTokens.get(tok), lock);
    assert.equal(mod.retryLeakedPendingStopLocks(), true);
    assert.equal(existsSync(lock), false);
  } finally {
    restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true });
  }
});

// #382 escalation: a PARTIAL lock write must never strand a lock that a live
// pid "holds" — the next mirror takes it at once (no wait-bound timeout), and
// acquisition itself publishes atomically (never an empty/torn lock file).
test('#382: a torn/partial lock write is stale whatever the holder liveness', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s382p-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const legacyFile = join(HOME, 'supervisor-stop-pending.json');
    const lock = `${legacyFile}.lock`;
    const alive = () => true; // the (partial) holder pid is LIVE
    const full = mod.pendingStopLockToken();
    const torn = ['', `${process.pid + 1}`, `${process.pid + 1}.`, `${process.pid + 1}.17`, `${process.pid + 1}.17.`,
      `${process.pid + 1}.17.abc.${Buffer.from('l', 'utf8').toString('base64url')}`];
    for (const [i, t] of torn.entries()) {
      assert.equal(mod.isTornPendingStopLockToken(t), true, `torn: ${JSON.stringify(t)}`);
      fs.writeFileSync(lock, t); // fresh mtime: the age bound would NOT break it
      const t0 = clock.now();
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 60 + i, predecessorPid: 7 }, { waitMs: 250, isOwnerAlive: alive }), true, `mirror takes torn lock ${JSON.stringify(t)}`);
      assert.ok(clock.now() - t0 < 250, 'taken without waiting out the bound');
      assert.equal(existsSync(lock), false);
    }
    // Well-formed tokens (and foreign/ownerless ones) are not torn.
    assert.equal(mod.isTornPendingStopLockToken(full), false);
    assert.equal(mod.isTornPendingStopLockToken('4242.1.live'), false);
    assert.equal(mod.isTornPendingStopLockToken(`4242.1.z.${Buffer.from('psu:Mon', 'utf8').toString('base64url')}`), false);
    assert.equal(mod.isTornPendingStopLockToken('other.owner'), false);
    // Acquisition publishes the complete token atomically, leaving no temp file.
    assert.equal(mod.acquirePendingStopLock(lock, full, { waitMs: 0, staleMs: 5000 }), true);
    assert.equal(fs.readFileSync(lock, 'utf8'), full);
    assert.deepEqual(fs.readdirSync(HOME).filter((n) => n.includes('.tmp')), []);
    assert.equal(mod.releasePendingStopLock(lock, full), true);
  } finally {
    clock?.restore?.();
    restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true });
  }
});

// #384: a transient failure to read the lock token during leaked-release
// cleanup must keep the token queued and retry with bounded backoff — never
// drop the cleanup for the rest of the daemon's life. Fake clock + scheduler.
test('#384: leaked pending-stop cleanup survives a transient lock-token read failure', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s384-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  const mod = await import(pluginUrl);
  let t = 1_000_000;
  const timers = [];
  const clock = {
    now: () => t,
    sleep: (ms) => { t += Math.max(1, ms); },
    schedule: (fn, ms) => { const h = { at: t + ms, ms, fn }; timers.push(h); return h; },
  };
  const restoreClock = mod.setPendingStopLockClock(clock);
  let failures = 0;
  const restoreReader = mod.setLeakedLockTokenReader((p) => {
    if (failures > 0) { failures--; throw Object.assign(new Error('transient'), { code: 'EIO' }); }
    return readFileSync(p, 'utf8');
  });
  const runNext = () => { timers.sort((a, b) => a.at - b.at); const h = timers.shift(); t = Math.max(t, h.at); h.fn(); return h; };
  try {
    mod.leakedPendingStopTokens.clear();
    mod.cancelLeakedRetryTimer();
    assert.equal(mod.leakedRetryDelayMs(0), mod.LEAKED_RETRY_BASE_MS);
    assert.equal(mod.leakedRetryDelayMs(1), mod.LEAKED_RETRY_BASE_MS * 2);
    assert.equal(mod.leakedRetryDelayMs(1000), mod.LEAKED_RETRY_MAX_MS, 'backoff is bounded');

    const lock = join(HOME, 'supervisor-stop-pending.json.lock');
    const tok = mod.pendingStopLockToken();
    writeFileSync(lock, tok);
    // Release fails (guarded section throws) ⇒ token queued, retry timer armed.
    assert.equal(mod.releasePendingStopLock(lock, tok, { afterCheck: () => { throw Object.assign(new Error('nospc'), { code: 'ENOSPC' }); } }), false);
    assert.equal(mod.leakedPendingStopTokens.get(tok), lock);
    assert.equal(timers.length, 1);
    failures = 1;

    // Pass 1: the token read fails transiently ⇒ still queued, re-armed with a LONGER delay.
    const first = runNext();
    assert.equal(first.ms, mod.leakedRetryDelayMs(0));
    assert.equal(mod.leakedPendingStopTokens.get(tok), lock, 'cleanup not dropped after a transient read failure');
    assert.equal(existsSync(lock), true);
    assert.equal(timers.length, 1, 'retry re-queued');
    assert.equal(timers[0].ms, mod.leakedRetryDelayMs(1), 'with backoff');

    // Pass 2: read succeeds ⇒ cleanup completes and no further timer is armed.
    runNext();
    assert.equal(existsSync(lock), false, 'cleanup completes on a later pass');
    assert.equal(mod.leakedPendingStopTokens.size, 0);
    assert.equal(timers.length, 0);
  } finally {
    restoreReader(); mod.cancelLeakedRetryTimer(); restoreClock(); mod.leakedPendingStopTokens.clear();
    restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true });
  }
});


test('#384: releasePendingStopLock queues cleanup when its own token read fails transiently', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s384-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  const mod = await import(pluginUrl);
  let t = 1_000_000;
  const timers = [];
  const clock = {
    now: () => t,
    sleep: (ms) => { t += Math.max(1, ms); },
    schedule: (fn, ms) => { const h = { at: t + ms, ms, fn }; timers.push(h); return h; },
  };
  const restoreClock = mod.setPendingStopLockClock(clock);
  let failures = 0;
  const restoreReader = mod.setLeakedLockTokenReader((p) => {
    if (failures > 0) { failures--; throw Object.assign(new Error('transient'), { code: 'EIO' }); }
    return readFileSync(p, 'utf8');
  });
  const runNext = () => { timers.sort((a, b) => a.at - b.at); const h = timers.shift(); t = Math.max(t, h.at); h.fn(); return h; };
  try {
    mod.leakedPendingStopTokens.clear();
    mod.cancelLeakedRetryTimer();
    assert.equal(mod.leakedRetryDelayMs(0), mod.LEAKED_RETRY_BASE_MS);
    assert.equal(mod.leakedRetryDelayMs(1), mod.LEAKED_RETRY_BASE_MS * 2);
    assert.equal(mod.leakedRetryDelayMs(1000), mod.LEAKED_RETRY_MAX_MS, 'backoff is bounded');

    const lock = join(HOME, 'supervisor-stop-pending.json.lock');
    const tok = mod.pendingStopLockToken();
    writeFileSync(lock, tok);
    failures = 1;
    // Main release path: EIO on the token read must NOT read as 'not ours'.
    assert.equal(mod.releasePendingStopLock(lock, tok), false);
    assert.equal(existsSync(lock), true);
    assert.equal(mod.leakedPendingStopTokens.get(tok), lock);
    assert.equal(timers.length, 1);

    // Retry pass: read succeeds ⇒ cleanup completes and no further timer is armed.
    runNext();
    assert.equal(existsSync(lock), false, 'cleanup completes on a later pass');
    assert.equal(mod.leakedPendingStopTokens.size, 0);
    assert.equal(timers.length, 0);
  } finally {
    restoreReader(); mod.cancelLeakedRetryTimer(); restoreClock(); mod.leakedPendingStopTokens.clear();
    restoreEnv('C8CTL_NANO_HOME', prev); rmSync(HOME, { recursive: true, force: true });
  }
});

// #386: lock contention diagnosis must tell a LIVE holder apart from a
// filesystem error (EACCES/ENOENT/EIO/EISDIR) — an fs error is an error, never
// reported as contention.
test('#386: contention is diagnosed as a live holder specifically', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-live-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const lock = `${join(HOME, 'supervisor-stop-pending.json')}.lock`;
    const start = Buffer.from('lx:777', 'utf8').toString('base64url');
    const alive = (pid, st) => mod.isLockHolderAlive(pid, st, { isAlive: () => true, startOf: () => 'lx:777' });
    fs.writeFileSync(lock, `4242.1.live.${start}`);
    const d = mod.acquirePendingStopLockDiagnosed(lock, 'X', { waitMs: 50, staleMs: 5000, isOwnerAlive: alive });
    assert.equal(d.held, false);
    assert.equal(d.diagnosis, 'live-holder');
    assert.equal(d.holder.pid, 4242);
    assert.equal(d.error, undefined);
    assert.match(mod.describePendingStopLockFailure(lock, d), /held by live pid 4242/);
    // A real live holder (this process, fresh token) via withPendingStopLock.
    const own = mod.pendingStopLockToken();
    fs.writeFileSync(lock, own);
    let seen = null;
    assert.equal(mod.withPendingStopLock(() => 'ran', { waitMs: 50, onTimeout: (x) => { seen = x; return 'timeout'; }, onError: () => 'error' }), 'timeout');
    assert.equal(seen.diagnosis, 'live-holder');
    assert.equal(seen.holder.pid, process.pid);
    assert.throws(() => mod.withPendingStopLock(() => 'ran', { waitMs: 50 }), (e) => e.code === 'ELOCKHELD' && /live pid/.test(e.message));
  } finally {
    clock?.restore();
    restoreEnv('C8CTL_NANO_HOME', prev);
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#386: injected filesystem errors are reported as errors, not contention', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-fs-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    // ENOENT: the lock directory does not exist (publish fails, not EEXIST).
    const missing = join(HOME, 'no-such-dir', 'x.lock');
    let d = mod.acquirePendingStopLockDiagnosed(missing, 'T', { waitMs: 50, staleMs: 5000 });
    assert.equal(d.held, false);
    assert.equal(d.diagnosis, 'fs-error');
    assert.equal(d.error.code, 'ENOENT');
    assert.notEqual(d.diagnosis, 'live-holder');
    // EISDIR: a directory squatting the lock path.
    const lock = `${join(HOME, 'supervisor-stop-pending.json')}.lock`;
    fs.mkdirSync(lock);
    d = mod.acquirePendingStopLockDiagnosed(lock, 'T', { waitMs: 50, staleMs: 5000, isOwnerAlive: () => true });
    assert.equal(d.diagnosis, 'fs-error');
    assert.equal(d.error.code, 'EISDIR');
    assert.match(mod.describePendingStopLockFailure(lock, d), /filesystem error EISDIR/);
    let errSeen = null;
    assert.equal(mod.withPendingStopLock(() => 'ran', { waitMs: 50, onTimeout: () => 'timeout', onError: (x) => { errSeen = x; return 'error'; } }), 'error');
    assert.equal(errSeen.diagnosis, 'fs-error');
    assert.throws(() => mod.withPendingStopLock(() => 'ran', { waitMs: 50 }), (e) => e.code === 'ELOCKFS' && !/live pid/.test(e.message));
    fs.rmdirSync(lock);
    // A directory squatting the break-guard path is a filesystem error, not contention.
    fs.mkdirSync(`${lock}.break`);
    d = mod.acquirePendingStopLockDiagnosed(lock, 'T', { waitMs: 50, staleMs: 5000 });
    assert.equal(d.diagnosis, 'fs-error');
    assert.equal(d.error.code, 'EISDIR');
    assert.equal(d.error.path, `${lock}.break`);
    // The boolean wrapper (production callers) still warns on a diagnosed fs error.
    const warned = [];
    const prevC8 = globalThis.c8ctl;
    globalThis.c8ctl = { ...(prevC8 ?? {}), getLogger: () => ({ warn: (m) => warned.push(m), info() {}, error() {}, debug() {} }) };
    try {
      assert.equal(mod.acquirePendingStopLock(lock, 'T', { waitMs: 50, staleMs: 5000 }), false);
    } finally { globalThis.c8ctl = prevC8; }
    assert.ok(warned.some((m) => /filesystem error EISDIR/.test(m)), String(warned));
    fs.rmdirSync(`${lock}.break`);
    // EACCES: an unwritable lock directory (skip when running as root).
    if (process.platform !== 'win32' && process.getuid?.() !== 0) {
      const ro = join(HOME, 'ro');
      fs.mkdirSync(ro); fs.chmodSync(ro, 0o500);
      try {
        d = mod.acquirePendingStopLockDiagnosed(join(ro, 'x.lock'), 'T', { waitMs: 50, staleMs: 5000 });
        assert.equal(d.diagnosis, 'fs-error');
        assert.equal(d.error.code, 'EACCES');
      } finally { fs.chmodSync(ro, 0o700); }
    }
  } finally {
    clock?.restore();
    restoreEnv('C8CTL_NANO_HOME', prev);
    rmSync(HOME, { recursive: true, force: true });
  }
});

// #386 review: unreadable token/guard reads are filesystem errors — an aged
// unreadable lock is never broken, and an unreadable guard is not contention.
test('#386: unreadable aged lock is preserved and unreadable guard is fs-error', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-eio-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  let clock = null;
  let restoreReader = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const lock = `${join(HOME, 'supervisor-stop-pending.json')}.lock`;
    let failPath = lock;
    restoreReader = mod.setLeakedLockTokenReader((p) => {
      if (p === failPath) throw Object.assign(new Error('io'), { code: 'EIO' });
      return fs.readFileSync(p, 'utf8');
    });
    // Aged, ownerless-looking lock whose token read fails with EIO.
    fs.writeFileSync(lock, 'foreign');
    const old = new Date(0); fs.utimesSync(lock, old, old);
    assert.throws(() => mod.breakStalePendingStopLock(lock, 1), (e) => e.code === 'EIO');
    let d = mod.acquirePendingStopLockDiagnosed(lock, 'T', { waitMs: 50, staleMs: 1 });
    assert.equal(d.held, false);
    assert.equal(d.diagnosis, 'fs-error');
    assert.equal(d.error.code, 'EIO');
    assert.equal(fs.readFileSync(lock, 'utf8'), 'foreign', 'unreadable aged lock preserved');
    fs.rmSync(lock);
    // Fresh regular guard whose read fails with EIO ⇒ fs-error, not held.
    failPath = `${lock}.break`;
    fs.writeFileSync(failPath, `${process.pid}.1.g`);
    d = mod.acquirePendingStopLockDiagnosed(lock, 'T', { waitMs: 50, staleMs: 5000 });
    assert.equal(d.diagnosis, 'fs-error');
    assert.equal(d.error.code, 'EIO');
    assert.equal(d.error.path, failPath);
  } finally {
    restoreReader?.();
    clock?.restore();
    restoreEnv('C8CTL_NANO_HOME', prev);
    rmSync(HOME, { recursive: true, force: true });
  }
});

// #386 adversarial: an aged guard / reclaim mutex / takeover claim whose token
// read fails (EIO) is NOT ownerless — it must never be reclaimed or replaced.
test('#386: aged unreadable guard, reclaim mutex and takeover claim are never reclaimed', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-geio-'));
  let restoreReader = null;
  let clock = null;
  try {
    const mod = await import(pluginUrl);
    clock = installVirtualLockClock(mod);
    const fs = await import('node:fs');
    const fail = new Set();
    restoreReader = mod.setLeakedLockTokenReader((p) => {
      if (fail.has(p)) throw Object.assign(new Error('io'), { code: 'EIO' });
      return fs.readFileSync(p, 'utf8');
    });
    const old = new Date(0);
    // Guard.
    const guard = join(HOME, 'x.lock.break');
    fs.writeFileSync(guard, 'live-breaker'); fs.utimesSync(guard, old, old);
    fail.add(guard);
    assert.equal(mod.reclaimDeadLockGuard(guard, 1, () => false), false);
    assert.equal(fs.readFileSync(guard, 'utf8'), 'live-breaker', 'unreadable aged guard preserved');
    // Reclaim mutex held by an unreadable (aged) owner: not taken over.
    const g2 = join(HOME, 'y.lock.break');
    fs.writeFileSync(`${g2}.reclaim`, 'live-mutex'); fs.utimesSync(`${g2}.reclaim`, old, old);
    fail.add(`${g2}.reclaim`);
    assert.equal(mod.reclaimDeadLockGuard(g2, 1, () => false), false);
    assert.equal(fs.readFileSync(`${g2}.reclaim`, 'utf8'), 'live-mutex', 'unreadable aged mutex preserved');
    // #386 review: the reclaim error reaches the caller and the acquisition diagnosis.
    const errs = [];
    mod.reclaimDeadLockGuard(g2, 1, () => false, { onFsError: (e, p) => errs.push([e.code, p]) });
    assert.deepEqual(errs, [['EIO', `${g2}.reclaim`]]);
    const lock3 = join(HOME, 'z.lock');
    fs.writeFileSync(`${lock3}.break`, 'pid=999999 dead-breaker');
    fs.writeFileSync(`${lock3}.break.reclaim`, 'live-mutex3'); fs.utimesSync(`${lock3}.break.reclaim`, old, old);
    fail.add(`${lock3}.break.reclaim`);
    const d = mod.acquirePendingStopLockDiagnosed(lock3, 'X', { waitMs: 30, staleMs: 1, isOwnerAlive: () => false });
    assert.equal(d.held, false);
    assert.equal(d.diagnosis, 'fs-error');
    assert.equal(d.error.code, 'EIO');
    assert.equal(d.error.op, 'reclaim');
    // Takeover claim.
    const claim = join(HOME, 'm.claim');
    fs.writeFileSync(claim, 'live-claim'); fs.utimesSync(claim, old, old);
    fail.add(claim);
    assert.equal(mod.acquireTakeoverClaim(claim, 'mine', 1, () => false), false);
    assert.equal(fs.readFileSync(claim, 'utf8'), 'live-claim', 'unreadable aged claim preserved');
    // #386 adversarial: an fs error on the TAKEOVER CLAIM of a dead mutex is reported, not contention.
    const claimErrs = [];
    assert.equal(mod.acquireTakeoverClaim(claim, 'mine', 1, () => false, undefined, 0, undefined, (e, p) => claimErrs.push([e.code, p])), false);
    assert.deepEqual(claimErrs, [['EIO', claim]]);
    const g4 = join(HOME, 'w.lock.break');
    const m4 = `${g4}.reclaim`;
    fs.writeFileSync(m4, 'pid=999999 dead-mutex'); fs.utimesSync(m4, old, old);
    const st4 = fs.statSync(m4);
    const c4 = `${m4}.claim.${st4.dev}-${st4.ino}-${Math.trunc(st4.mtimeMs)}`;
    fs.writeFileSync(c4, 'live-claim4'); fs.utimesSync(c4, old, old);
    fail.add(c4);
    const errs4 = [];
    assert.equal(mod.reclaimDeadLockGuard(g4, 1, () => false, { onFsError: (e, p) => errs4.push([e.code, p]) }), false);
    assert.deepEqual(errs4, [['EIO', c4]]);
    assert.equal(fs.readFileSync(m4, 'utf8'), 'pid=999999 dead-mutex', 'mutex untouched');
  } finally {
    restoreReader?.();
    clock?.restore();
    rmSync(HOME, { recursive: true, force: true });
  }
});

// #386 review: a failed rename of our token OVER a dead `.break` guard is an
// fs error reported to the diagnosis, never silently treated as contention.
test('#386: guard replacement rename failure is reported via onFsError', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-ren-'));
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const guard = join(HOME, 'r.lock.break');
    fs.writeFileSync(guard, 'pid=999999 dead-guard');
    const old = new Date(0); fs.utimesSync(guard, old, old);
    const errs = [];
    const ok = mod.reclaimDeadLockGuard(guard, 1, () => false, {
      // Swap the guard for a non-empty directory so renameSync(tmp, guard) fails.
      afterCheck: () => { fs.rmSync(guard); fs.mkdirSync(guard); fs.writeFileSync(join(guard, 'x'), 'x'); },
      onFsError: (e, p) => errs.push([e.code, p]),
    });
    assert.equal(ok, false);
    assert.equal(errs.length, 1);
    assert.equal(errs[0][1], guard);
    assert.ok(errs[0][0] && errs[0][0] !== 'ENOENT');
    assert.deepEqual(fs.readdirSync(HOME).filter((n) => n.includes('.tmp.')), [], 'tmp cleaned up');
  } finally { rmSync(HOME, { recursive: true, force: true }); }
});

// #386 escalation: every OWNED guard (break guard, reclaim mutex, takeover
// claim) is released on every path, including filesystem errors, and those
// errors are reported as errors — the next acquire then succeeds.
for (const code of ['EACCES', 'EIO', 'ENOENT']) {
  test(`#386: owned guard released + next acquire succeeds after injected ${code}`, async () => {
    const HOME = mkdtempSync(join(tmpdir(), `c8ctl-sup-s386-rel-${code}-`));
    let restoreReader;
    try {
      const mod = await import(pluginUrl);
      const fs = await import('node:fs');
      const old = new Date(0);
      const inject = (target) => {
        let armed = true;
        restoreReader = mod.setLeakedLockTokenReader((p) => {
          if (armed && p === target && fs.existsSync(p) && /^(?:pid=)?(\d+)[. ]/.exec(fs.readFileSync(p, 'utf8'))?.[1] === String(process.pid)) {
            armed = false;
            throw Object.assign(new Error(`injected ${code}`), { code });
          }
          return fs.readFileSync(p, 'utf8');
        });
      };
      // (1) The verify read of the guard WE just renamed over a dead one fails.
      const guard = join(HOME, 'a.lock.break');
      fs.writeFileSync(guard, 'pid=999999 dead-guard'); fs.utimesSync(guard, old, old);
      inject(guard);
      const errs = [];
      const ok = mod.reclaimDeadLockGuard(guard, 1, () => false, { onFsError: (e, p) => errs.push([e.code, p]) });
      restoreReader(); restoreReader = undefined;
      assert.equal(fs.existsSync(guard), false, 'owned guard released');
      assert.equal(fs.existsSync(`${guard}.reclaim`), false, 'reclaim mutex released');
      if (code === 'ENOENT') assert.deepEqual(errs, []);
      else { assert.equal(ok, false); assert.deepEqual(errs[0], [code, guard]); }
      const lock = join(HOME, 'a.lock');
      const d = mod.acquirePendingStopLockDiagnosed(lock, 'T1', { waitMs: 50, staleMs: 1, isOwnerAlive: () => false });
      assert.equal(d.held, true, 'next acquire succeeds');
      assert.equal(mod.releasePendingStopLock(lock, 'T1'), true);

      // (2) The release of our own reclaim mutex fails to read its token.
      const g2 = join(HOME, 'b.lock.break');
      fs.writeFileSync(g2, 'pid=999999 dead-guard'); fs.utimesSync(g2, old, old);
      inject(`${g2}.reclaim`);
      const errs2 = [];
      mod.reclaimDeadLockGuard(g2, 1, () => false, { onFsError: (e, p) => errs2.push([e.code, p]) });
      restoreReader(); restoreReader = undefined;
      assert.equal(fs.existsSync(`${g2}.reclaim`), false, 'reclaim mutex released despite read error');
      assert.equal(fs.existsSync(g2), false);
      if (code !== 'ENOENT') assert.ok(errs2.some(([c]) => c === code));
      const d2 = mod.acquirePendingStopLockDiagnosed(join(HOME, 'b.lock'), 'T2', { waitMs: 50, staleMs: 1, isOwnerAlive: () => false });
      assert.equal(d2.held, true);

      // (3) The takeover claim's verify read fails after we renamed over it.
      const claim = join(HOME, 'c.claim');
      fs.writeFileSync(claim, 'pid=999999 dead-claim'); fs.utimesSync(claim, old, old);
      inject(claim);
      const errs3 = [];
      const mine = `pid=${process.pid} claim-x`;
      const got = mod.acquireTakeoverClaim(claim, mine, 1, () => false, undefined, 0, undefined, (e, p) => errs3.push([e.code, p]));
      restoreReader(); restoreReader = undefined;
      if (code === 'ENOENT') assert.deepEqual(errs3, []);
      else {
        assert.equal(got, false);
        assert.deepEqual(errs3[0], [code, claim]);
        assert.equal(fs.existsSync(claim), false, 'owned claim released');
      }
      assert.deepEqual(fs.readdirSync(HOME).filter((n) => n.includes('.recover.') || n.includes('.tmp.')), [], 'no leaked recover locks / tmp files');
      if (fs.existsSync(claim)) fs.rmSync(claim);
      assert.equal(mod.acquireTakeoverClaim(claim, mine, 1, () => false), true, 'next claim acquire succeeds');
    } finally {
      restoreReader?.();
      rmSync(HOME, { recursive: true, force: true });
    }
  });
}

// #386 escalation: a break-guard publish failure while breaking a stale lock is
// reported as a filesystem error, not as contention / lock state.
test('#386: break-guard publish fs error surfaces as fs-error, not held', {
  // chmod-based EACCES injection: root bypasses it and Windows ignores POSIX modes.
  skip: process.platform === 'win32' || process.getuid?.() === 0,
}, async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-pub-'));
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const lock = join(HOME, 'p.lock');
    fs.writeFileSync(lock, 'pid=999999 dead');
    const old = new Date(0); fs.utimesSync(lock, old, old);
    assert.throws(() => mod.breakStalePendingStopLock(lock, 1, {
      isOwnerAlive: () => false,
      afterStat: () => { fs.mkdirSync(`${lock}.break.tmp.x`, { recursive: true }); fs.chmodSync(HOME, 0o500); },
    }), (e) => e.code && e.code !== 'EEXIST');
  } finally {
    try { (await import('node:fs')).chmodSync(HOME, 0o700); } catch {}
    rmSync(HOME, { recursive: true, force: true });
  }
});

// #386 review: release stays token-fenced when the read PERSISTENTLY fails —
// an unreadable path may be a replacement owner's guard, so it is not deleted.
test('#386: persistent read failure on release never deletes the path', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-fence-'));
  let restore;
  try {
    const mod = await import(pluginUrl);
    const fs = await import('node:fs');
    const old = new Date(0);
    const g = join(HOME, 'x.lock.break');
    fs.writeFileSync(g, 'pid=999999 dead-guard'); fs.utimesSync(g, old, old);
    const target = `${g}.reclaim`;
    restore = mod.setLeakedLockTokenReader((p) => {
      const txt = fs.readFileSync(p, 'utf8');
      if (p === target && /^(?:pid=)?(\d+)[. ]/.exec(txt)?.[1] === String(process.pid)) throw Object.assign(new Error('io'), { code: 'EIO' });
      return txt;
    });
    const errs = [];
    mod.reclaimDeadLockGuard(g, 1, () => false, { onFsError: (e, p) => errs.push([e.code, p]) });
    restore(); restore = undefined;
    assert.equal(fs.existsSync(target), true, 'unreadable path preserved (fenced)');
    assert.ok(errs.filter(([c, p]) => c === 'EIO' && p === target).length >= 2, 'both reads reported');
  } finally { restore?.(); rmSync(HOME, { recursive: true, force: true }); }
});

test('#386 review: a temp-file EEXIST during token publish is an fs error, not contention', async () => {
  const { acquireTakeoverClaim } = await import(pluginUrl);
  const dir = mkdtempSync(join(tmpdir(), 'nano-tmpexist-'));
  try {
    const claim = join(dir, 'claim');
    const token = `${process.pid}:tmpexist`;
    writeFileSync(`${claim}.tmp.${token}`, 'leftover');
    const reported = [];
    const ok = acquireTakeoverClaim(claim, token, 60_000, () => true, undefined, 0, undefined, (e) => reported.push(e?.code));
    assert.equal(ok, false);
    assert.deepEqual(reported, ['ETMPEXIST']);
    assert.equal(existsSync(claim), false);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#386 review: ENOENT during token publication is reported, not dropped as a vanished entry', async () => {
  const { reclaimDeadLockGuard } = await import(pluginUrl);
  const dir = mkdtempSync(join(tmpdir(), 'nano-pubnoent-'));
  try {
    const guard = join(dir, 'missing-dir', 'x.lock.break');
    const errs = [];
    const ok = reclaimDeadLockGuard(guard, 1, () => false, { onFsError: (e, p) => errs.push([e?.code, p]) });
    assert.equal(ok, false);
    assert.deepEqual(errs, [['ENOENT', `${guard}.reclaim`]]);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#386 review: a dangling symlink at the lock or guard path is an fs error, not contention', { skip: process.platform === 'win32' }, async () => {
  const { acquirePendingStopLockDiagnosed } = await import(pluginUrl);
  const fs = await import('node:fs');
  for (const which of ['lock', 'guard']) {
    const dir = mkdtempSync(join(tmpdir(), `nano-dangle-${which}-`));
    try {
      const lock = join(dir, 'x.lock');
      fs.symlinkSync(join(dir, 'nowhere'), which === 'lock' ? lock : `${lock}.break`);
      if (which === 'guard') fs.writeFileSync(lock, 'pid=999999 dead');
      const d = acquirePendingStopLockDiagnosed(lock, `${process.pid}:dangle`, { waitMs: 50, staleMs: 1, isOwnerAlive: () => false });
      assert.equal(d.held, false, which);
      assert.equal(d.diagnosis, 'fs-error', which);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  }
});

test('#380 review: a filesystem acquisition failure is reported as an error, never as contention', async () => {
  const ROOT = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s380-fserr-'));
  const HOME = join(ROOT, 'not-a-dir');
  writeFileSync(HOME, 'file'); // a FILE where the state dir should be: every lock write fails ENOTDIR
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  try {
    const mod = await import(pluginUrl);
    const reasons = [];
    assert.equal(mod.acquirePendingStopLock(join(HOME, 'x.lock'), 'tok', { waitMs: 50, staleMs: 5000, onFail: (r) => reasons.push(r) }), false);
    assert.deepEqual(reasons, ['error']);
    const contended = []; const errored = [];
    mod.setLegacyPendingStopMirrorContendedHook((pid) => contended.push(pid));
    mod.setLegacyPendingStopMirrorErrorHook((pid, err) => errored.push([pid, err?.code]));
    const c0 = mod.legacyPendingStopMirrorContentions(); const e0 = mod.legacyPendingStopMirrorErrors();
    try {
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 31, predecessorPid: 7 }, { waitMs: 50 }), false);
    } finally {
      mod.setLegacyPendingStopMirrorContendedHook(null); mod.setLegacyPendingStopMirrorErrorHook(null);
    }
    assert.equal(mod.legacyPendingStopMirrorContentions(), c0, 'a filesystem error is not contention');
    assert.deepEqual(contended, []);
    assert.equal(mod.legacyPendingStopMirrorErrors(), e0 + 1);
    assert.equal(errored.length, 1); assert.equal(errored[0][0], 31); assert.ok(errored[0][1], 'error code preserved');
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(ROOT, { recursive: true, force: true });
  }
});

test('#386: a lock-held PUBLICATION failure (write/rename) warns as a filesystem error, never contention', async () => {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s386-pub-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = HOME;
  const prevC8 = globalThis.c8ctl;
  const warns = [];
  globalThis.c8ctl = { ...(prevC8 ?? {}), getLogger: () => ({ info() {}, debug() {}, error() {}, warn: (m) => warns.push(String(m)) }) };
  try {
    const mod = await import(pluginUrl);
    mkdirSync(HOME, { recursive: true });
    const target = join(HOME, 'supervisor-stop-pending.json');
    const contended = []; const errored = [];
    mod.setLegacyPendingStopMirrorContendedHook((pid) => contended.push(pid));
    mod.setLegacyPendingStopMirrorErrorHook((pid, err) => errored.push([pid, err?.code]));
    const c0 = mod.legacyPendingStopMirrorContentions(); const e0 = mod.legacyPendingStopMirrorErrors();
    try {
      // Inject a rename failure: a non-empty directory squats the record path.
      mkdirSync(join(target, 'squat'), { recursive: true });
      assert.equal(mod.mirrorLegacyPendingStop({ successorPid: 41, predecessorPid: 7 }, { waitMs: 50 }), false);
    } finally {
      mod.setLegacyPendingStopMirrorContendedHook(null); mod.setLegacyPendingStopMirrorErrorHook(null);
    }
    assert.equal(mod.legacyPendingStopMirrorContentions(), c0, 'publication failure is not contention');
    assert.deepEqual(contended, []);
    assert.equal(mod.legacyPendingStopMirrorErrors(), e0 + 1);
    assert.equal(errored.length, 1); assert.equal(errored[0][0], 41); assert.ok(errored[0][1], 'error code preserved');
    assert.ok(warns.some((w) => /filesystem error/.test(w) && /publish/.test(w)), `warning emitted: ${warns.join(' | ')}`);
    assert.ok(!warns.some((w) => /held by live pid|lock held/.test(w)), 'no contention reported');
  } finally {
    globalThis.c8ctl = prevC8;
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(HOME, { recursive: true, force: true });
  }
});

test('#380 adversarial: a stale-break filesystem failure (directory at the lock path) is an error, not contention', async () => {
  const ROOT = mkdtempSync(join(tmpdir(), 'c8ctl-sup-s380-dirlock-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = ROOT;
  try {
    const mod = await import(pluginUrl);
    const lock = join(ROOT, 'squat.lock');
    mkdirSync(lock); // a directory squatting the lock path: breaking it can never succeed
    const reasons = [];
    assert.equal(mod.acquirePendingStopLock(lock, 'tok', { waitMs: 50, staleMs: 1, isOwnerAlive: () => false, onFail: (r) => reasons.push(r) }), false);
    assert.deepEqual(reasons, ['error']);
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(ROOT, { recursive: true, force: true });
  }
});

test('attach console: daemon commands are blocked during an upgrade handoff, local ones are not (PR #409)', async () => {
  const mod = await import(pluginUrl);
  const p = mod.parseSupervisorConsoleCommand;
  const needs = mod.consoleCommandNeedsDaemon;
  for (const l of ['status', 'reload-credentials', 'add someprofile', 'remove w1', 'restart w1', 'reload', 'upgrade', 'stop']) {
    const a = p(l);
    assert.ok(!a.error, `${l} parses: ${JSON.stringify(a)}`);
    assert.equal(needs(a.cmd), true, `${l} needs the daemon`);
  }
  for (const l of ['help', 'logs', 'detach', '']) assert.equal(needs(p(l).cmd), false, `${l} is local`);
});

test('attach console grammar: reload and upgrade (hot reload from the console)', async () => {
  const mod = await import(pluginUrl);
  const p = mod.parseSupervisorConsoleCommand;
  assert.deepEqual(p('reload'), { cmd: 'reload', target: 'all', surge: null });
  assert.deepEqual(p('reload web --surge 2'), { cmd: 'reload', target: 'web', surge: '2' });
  assert.deepEqual(p('Reload --surge=3 all'), { cmd: 'reload', target: 'all', surge: '3' });
  assert.deepEqual(p('upgrade'), { cmd: 'upgrade' });
  assert.deepEqual(p('reload --daemon'), { cmd: 'upgrade' }, 'the CLI alias works in the console too');
  assert.ok(p('reload --daemon web').error, '--daemon takes no target');
  assert.ok(p('reload --surge').error, '--surge needs a value');
  assert.ok(p('reload a b').error, 'one target at most');
  assert.ok(p('reload --bogus').error);
  assert.ok(p('reload --surge --daemon').error, '--surge must not swallow a flag');
  assert.ok(p('reload --surge abc').error, 'non-numeric surge is refused, not defaulted');
  assert.ok(p('reload --surge=-1').error);
  assert.deepEqual(p('reload --surge all'), { cmd: 'reload', target: 'all', surge: 'all' });
  assert.ok(p('upgrade now').error);
  // The existing commands keep their grammar.
  assert.deepEqual(p(''), { cmd: '' });
  assert.deepEqual(p('rm web --force'), { cmd: 'remove', target: 'web', force: true });
  assert.ok(p('remove').error);
  assert.deepEqual(p('reload-credentials'), { cmd: 'reload-credentials', target: 'all' });
  assert.deepEqual(p('exit'), { cmd: 'detach' });
  assert.deepEqual(p('frobnicate'), { cmd: 'unknown', name: 'frobnicate' });
  assert.ok(mod.SUPERVISOR_CONSOLE_HELP.some((l) => /\breload \[id\|profile\|all\]/.test(l)), 'help lists reload');
  assert.ok(mod.SUPERVISOR_CONSOLE_HELP.some((l) => /\bupgrade\b/.test(l)), 'help lists upgrade');
});

test('attach console: reload rolls workers, upgrade swaps the daemon and the console reattaches to the successor', async (t) => {
  if (process.platform === 'win32') { t.skip('daemon upgrade is Unix-only (SIGUSR2 watchdog retarget)'); return; }
  const { PassThrough } = await import('node:stream');
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-sup-console-'));
  const saved = ['C8CTL_NANO_HOME', 'C8CTL_NANO_ENTRY', 'NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS', 'NANO_SUPERVISOR_MONITOR_MS']
    .map((k) => [k, process.env[k]]);
  process.env.C8CTL_NANO_HOME = HOME;
  process.env.NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS = '800';
  process.env.NANO_SUPERVISOR_MONITOR_MS = '80';
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  const shim = join(HOME, 'fake-entry.mjs');
  writeShim(shim, { fakeJob: true });
  process.env.C8CTL_NANO_ENTRY = shim;
  const mod = await import(pluginUrl);
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 2000 }); } catch { /* ignore */ }
    const st = mod.runningSupervisor();
    if (st) { try { process.kill(st.pid, 'SIGKILL'); } catch { /* ignore */ } }
    killDaemonsForHome(HOME);
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
    mod.clearSupervisorState();
    for (const [k, v] of saved) restoreEnv(k, v);
    try { rmSync(HOME, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  const state = await mod.startSupervisorDaemon();
  const oldPid = state.pid;
  const added = await mod.supervisorRequest({ op: 'add', profile: 'faker' });
  assert.equal(added.ok, true);
  let workerPid = null;
  for (let i = 0; i < 60 && !workerPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || []).find((x) => x.id === added.worker.id);
    if (w && w.state === 'running' && w.pid) workerPid = w.pid; else await sleep(50);
  }
  assert.ok(workerPid, 'the worker is running before the console drives it');

  // Drive the real console over pipes (a non-TTY, so it appends lines).
  const input = new PassThrough();
  const output = new PassThrough();
  let text = '';
  output.on('data', (c) => { text += c; });
  const consoleDone = mod.attachSupervisorConsole(state, { input, output });
  const waitFor = async (re, what, ms = 20_000) => {
    const until = Date.now() + ms;
    while (!re.test(text)) {
      if (Date.now() > until) assert.fail(`timed out waiting for ${what}; console output:\n${text}`);
      await sleep(50);
    }
  };

  input.write('help\n');
  await waitFor(/upgrade \(swap the supervisor daemon/, 'the help text');

  // reload: the console streams the roll and the worker gets a new pid.
  input.write('reload\n');
  await waitFor(/Reloaded 1 worker\(s\)|No workers were reloaded|reload failed/, 'the reload result');
  assert.match(text, /Reloaded 1 worker\(s\): /, `the console reports the rolled worker:\n${text}`);
  let reloadedPid = null;
  for (let i = 0; i < 60 && !reloadedPid; i++) {
    const s = await mod.supervisorRequest({ op: 'status' });
    const w = (s.workers || [])[0];
    if (w && w.state === 'running' && w.pid && w.pid !== workerPid) reloadedPid = w.pid; else await sleep(50);
  }
  assert.ok(reloadedPid, 'the worker was respawned onto new code');

  // upgrade: the daemon is swapped and the console follows the successor
  // instead of ending when the old daemon's socket closes.
  input.write('upgrade\n');
  await waitFor(/Reattached to the upgraded supervisor \(pid \d+\)|Could not reattach|Attached to supervisor pid/, 'the upgrade result', 30_000);
  const m = /Reattached to the upgraded supervisor \(pid (\d+)\)/.exec(text);
  assert.ok(m, `the console reattached after a successful upgrade:\n${text}`);
  const newPid = Number(m[1]);
  assert.notEqual(newPid, oldPid, 'a new daemon serves the fleet');
  assert.doesNotMatch(text, /Supervisor connection closed/, 'the swap is not reported as a lost connection');
  const after = await mod.supervisorRequest({ op: 'status' });
  assert.equal(after.daemon.pid, newPid);
  assert.equal((after.workers || [])[0]?.pid, reloadedPid, 'the upgrade did not touch the worker');

  // The reattached console still works: a status request gets an answer and
  // a mutation lands on the successor.
  const mark = text.length;
  input.write('status\n');
  input.write('frobnicate\n');
  await waitFor(/unknown command "frobnicate"/, 'the console to keep reading commands');
  input.write('detach\n');
  await consoleDone;
  assert.match(text.slice(mark), /Detaching — supervisor keeps running/);
  assert.ok(mod.runningSupervisor(), 'detaching leaves the upgraded daemon running');

  // Detach / EOF racing a long operation must END the console: no reload
  // waiter left behind while its connect is pending, and no reattach after the
  // session closed during an upgrade (the CLI must not stay alive).
  const runDetached = async (script, what) => {
    const inp = new PassThrough();
    const outp = new PassThrough();
    let txt = '';
    outp.on('data', (c) => { txt += c; });
    const st = mod.runningSupervisor();
    const done = mod.attachSupervisorConsole(st, { input: inp, output: outp });
    inp.end(script);
    let timer;
    await Promise.race([done, new Promise((_, rej) => { timer = setTimeout(() => rej(new Error(`${what}: console did not end:\n${txt}`)), 10_000); })]);
    clearTimeout(timer);
    await sleep(1500);
    assert.doesNotMatch(txt, /Reattached to the upgraded supervisor|Attached to supervisor pid|Could not reattach/, `${what}: no reattach after the session ended:\n${txt}`);
    return txt;
  };
  await runDetached('reload\ndetach\n', 'reload then detach');
  await runDetached('upgrade\n', 'upgrade then EOF');
  // Let the background swap settle before teardown.
  for (let i = 0; i < 100; i++) {
    const s = mod.runningSupervisor();
    if (s && s.pid !== newPid) break;
    await sleep(100);
  }
});
