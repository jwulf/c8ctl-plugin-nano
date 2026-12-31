// Unit tests for the session-independent supervisor service helpers (issue
// #196): the SSH-session detection, the macOS LaunchAgent plist / Linux
// systemd --user unit builders, the deterministic per-state-home service
// label / paths / targets, and the SSH-logout-teardown warning predicate.
// These are the deterministic, side-effect-free pieces; the launchctl /
// systemctl IO itself is best-effort and exercised only on the target platform,
// but the *decisions* around it (which verbs run, in what order, and when we
// give up) are covered here through an injected runner.
import { supervisorSource } from './test-support/supervisor-source.mjs';
import { HERMETIC_SERVICE_DIR } from './test-support/hermetic-service.mjs'; // issue #325: no real LaunchAgents/units
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

import {
  isSshSession,
  stateHomeOverridden,
  sshAutoInstallPolicy,
  serviceDirOverride,
  defaultStateHome,
  xmlEscape,
  supervisorServiceLabel,
  launchAgentPlistPath,
  systemdUnitName,
  systemdUserUnitPath,
  launchdDomainTarget,
  launchdServiceTarget,
  supervisorServiceEnv,
  buildLaunchAgentPlist,
  buildSystemdUserUnit,
  shouldWarnSshTeardown,
  ensureLaunchAgentStarted,
  chooseUpgradeHandover,
  upgradeRefusalMessage,
  runSupervisorServiceAnchor,
} from './c8ctl-plugin.js';

const HERE = dirname(fileURLToPath(import.meta.url));

/** A scripted `runLaunchctl` stand-in: records every argv, replies per verb. */
function fakeLaunchctl(script = {}) {
  const calls = [];
  const ok = { code: 0, stdout: '', stderr: '' };
  const run = (args) => {
    calls.push(args);
    const next = script[args[0]];
    if (Array.isArray(next)) return next.length > 1 ? next.shift() : (next[0] ?? ok);
    return next ?? ok;
  };
  return { run, calls };
}

function fakeLogger() {
  const warns = [];
  return { warns, logger: { info() {}, warn(m) { warns.push(m); }, error() {} } };
}

test('isSshSession: true only when an SSH_* marker is present', () => {
  assert.equal(isSshSession({}), false);
  assert.equal(isSshSession({ TERM: 'xterm' }), false);
  assert.equal(isSshSession({ SSH_CONNECTION: '1.2.3.4 5 6.7.8.9 22' }), true);
  assert.equal(isSshSession({ SSH_CLIENT: '1.2.3.4 5 22' }), true);
  assert.equal(isSshSession({ SSH_TTY: '/dev/ttys000' }), true);
});

test('xmlEscape: escapes the five XML metacharacters', () => {
  assert.equal(xmlEscape(`a&b<c>d"e'f`), 'a&amp;b&lt;c&gt;d&quot;e&apos;f');
  assert.equal(xmlEscape('/usr/local/bin/node'), '/usr/local/bin/node');
});

test('service label / paths are deterministic and hash-suffixed', () => {
  const label = supervisorServiceLabel();
  assert.match(label, /^io\.nanobpm\.c8ctl-nano\.supervisor\.[0-9a-f]{8}$/);
  // Stable across calls for the same state home.
  assert.equal(supervisorServiceLabel(), label);
  // The hermetic helper points C8CTL_NANO_SERVICE_DIR at a temp dir (issue #325).
  assert.equal(launchAgentPlistPath(), join(HERMETIC_SERVICE_DIR, `${label}.plist`));
  assert.match(systemdUnitName(), /^c8ctl-nano-supervisor-[0-9a-f]{8}\.service$/);
  assert.equal(systemdUserUnitPath(), join(HERMETIC_SERVICE_DIR, systemdUnitName()));
  const prev = process.env.C8CTL_NANO_SERVICE_DIR;
  delete process.env.C8CTL_NANO_SERVICE_DIR;
  try {
    assert.ok(launchAgentPlistPath().endsWith(`Library/LaunchAgents/${label}.plist`));
    assert.ok(systemdUserUnitPath().endsWith(`systemd/user/${systemdUnitName()}`));
  } finally {
    process.env.C8CTL_NANO_SERVICE_DIR = prev;
  }
});

test('hermetic helper clears SSH_* and opts out of launchd (issue #325)', () => {
  assert.equal(isSshSession(process.env), false);
  assert.equal(process.env.C8CTL_NANO_NO_LAUNCHD, '1');
  assert.ok(process.env.C8CTL_NANO_SERVICE_DIR);
});

test('stateHomeOverridden: only a non-default C8CTL_NANO_HOME counts (issue #325)', () => {
  assert.equal(stateHomeOverridden({}), false);
  assert.equal(stateHomeOverridden({ C8CTL_NANO_HOME: '/tmp/some-test-home' }), true);
  const prev = process.env.C8CTL_NANO_HOME;
  delete process.env.C8CTL_NANO_HOME;
  try {
    // getStateHome() with no override IS the default; naming it explicitly isn't an override.
    assert.equal(stateHomeOverridden({ C8CTL_NANO_HOME: defaultStateHome() }), false);
  } finally {
    if (prev !== undefined) process.env.C8CTL_NANO_HOME = prev;
  }
});

test('launchd targets compose gui/$UID[/label]', () => {
  assert.equal(launchdDomainTarget(501), 'gui/501');
  assert.equal(launchdServiceTarget(501, 'io.x.y'), 'gui/501/io.x.y');
});

test('supervisorServiceEnv: curated allowlist, never the whole environment', () => {
  const env = supervisorServiceEnv({
    PATH: '/usr/bin', HOME: '/home/me', C8CTL_NANO_HOME: '/state',
    AWS_SECRET_ACCESS_KEY: 'shh', GITHUB_TOKEN: 'ghp_x', SSH_AUTH_SOCK: '/tmp/agent',
  });
  // #467: the gh install dir may be appended (host-dependent), never replacing PATH.
  assert.equal(env.PATH.split(':')[0], '/usr/bin');
  assert.equal(env.HOME, '/home/me');
  assert.equal(env.C8CTL_NANO_HOME, '/state');
  // Secrets / short-lived session vars must NOT be persisted into the service.
  assert.equal('AWS_SECRET_ACCESS_KEY' in env, false);
  assert.equal('GITHUB_TOKEN' in env, false);
  assert.equal('SSH_AUTH_SOCK' in env, false);
});

test('buildLaunchAgentPlist: runs __daemon, RunAtLoad, crash-only KeepAlive', () => {
  const plist = buildLaunchAgentPlist({
    label: 'io.test.sup',
    exec: '/usr/local/bin/node',
    entry: '/opt/c8ctl/index.js',
    env: { PATH: '/usr/bin', C8CTL_NANO_HOME: '/state & more' },
    stdoutPath: '/logs/daemon.log',
    stderrPath: '/logs/daemon.log',
  });
  assert.match(plist, /<key>Label<\/key>\s*<string>io\.test\.sup<\/string>/);
  // ProgramArguments carries the full argv to `nano supervisor __daemon`.
  for (const a of ['/usr/local/bin/node', '/opt/c8ctl/index.js', 'nano', 'supervisor', '__service']) {
    assert.ok(plist.includes(`<string>${a}</string>`), `expected arg ${a}`);
  }
  assert.match(plist, /<key>RunAtLoad<\/key>\s*<true\/>/);
  // #351: launchd waits long enough for the orderly worker shutdown.
  assert.match(plist, /<key>ExitTimeOut<\/key>\s*<integer>60<\/integer>/);
  // KeepAlive must be crash-only ({SuccessfulExit:false}) so a clean stop stays down.
  assert.match(plist, /<key>KeepAlive<\/key>\s*<dict>\s*<key>SuccessfulExit<\/key>\s*<false\/>/);
  // Env values are XML-escaped.
  assert.ok(plist.includes('<string>/state &amp; more</string>'));
  assert.match(plist, /<key>StandardOutPath<\/key>\s*<string>\/logs\/daemon\.log<\/string>/);
});

test('buildSystemdUserUnit: __daemon ExecStart, crash-only restart, default.target', () => {
  const unit = buildSystemdUserUnit({
    exec: '/usr/bin/node',
    entry: '/opt/c8ctl/index.js',
    env: { PATH: '/usr/bin', C8CTL_NANO_HOME: '/state' },
  });
  assert.match(unit, /ExecStart=\/usr\/bin\/node \/opt\/c8ctl\/index\.js nano supervisor __service/);
  assert.match(unit, /Restart=on-failure/);
  assert.match(unit, /WantedBy=default\.target/);
  // #351: only the daemon gets SIGTERM (it stops its workers in order) and
  // systemd waits longer than the daemon's force-stop grace before SIGKILL.
  assert.match(unit, /^KillMode=mixed$/m);
  assert.match(unit, /^TimeoutStopSec=60$/m);
  assert.match(unit, /Environment=PATH=\/usr\/bin/);
  assert.match(unit, /Environment=C8CTL_NANO_HOME=\/state/);
});

test('buildSystemdUserUnit: quotes/escapes paths and env values with whitespace or specials', () => {
  const unit = buildSystemdUserUnit({
    exec: '/opt/node runtime/bin/node',
    entry: '/opt/c8 ctl/index.js',
    env: { WS: '/home/a b/state', PCT: 'a%b', PATH: '/usr/bin' },
  });
  // ExecStart args with whitespace are double-quoted; the trailing fixed args stay bare.
  assert.match(unit, /ExecStart="\/opt\/node runtime\/bin\/node" "\/opt\/c8 ctl\/index\.js" nano supervisor __service/);
  // A value with whitespace quotes the whole KEY=VALUE assignment.
  assert.match(unit, /Environment="WS=\/home\/a b\/state"/);
  // A literal % is doubled so systemd never treats it as a specifier.
  assert.match(unit, /Environment=PCT=a%%b/);
  // Simple values stay unquoted.
  assert.match(unit, /Environment=PATH=\/usr\/bin/);
});

test('shouldWarnSshTeardown: only macOS + SSH + not installed', () => {
  const ssh = { SSH_CONNECTION: 'x' };
  const local = {};
  // Exposed: macOS over SSH with no service.
  assert.equal(shouldWarnSshTeardown({ platform: 'darwin', env: ssh, installed: false }), true);
  // Not exposed: service installed.
  assert.equal(shouldWarnSshTeardown({ platform: 'darwin', env: ssh, installed: true }), false);
  // Not exposed: local login (no SSH teardown).
  assert.equal(shouldWarnSshTeardown({ platform: 'darwin', env: local, installed: false }), false);
  // Not exposed: Linux survives logout under systemd-logind.
  assert.equal(shouldWarnSshTeardown({ platform: 'linux', env: ssh, installed: false }), false);
  assert.equal(shouldWarnSshTeardown({ platform: 'win32', env: ssh, installed: false }), false);
});

test('ensureLaunchAgentStarted: a plain kickstart is enough when launchd has the service', () => {
  const { logger } = fakeLogger();
  const { run, calls } = fakeLaunchctl({ kickstart: { code: 0 } });
  assert.equal(ensureLaunchAgentStarted(logger, { run, uid: 501, label: 'io.test.sup', plistPath: '/p.plist' }), true);
  assert.deepEqual(calls, [['kickstart', 'gui/501/io.test.sup']]);
});

test('ensureLaunchAgentStarted: never passes -k, so a live fleet is not bounced', () => {
  const { logger } = fakeLogger();
  const { run, calls } = fakeLaunchctl({ kickstart: [{ code: 5, stderr: 'Bootstrap failed: 5' }, { code: 0 }] });
  assert.equal(ensureLaunchAgentStarted(logger, { run, uid: 501, label: 'io.test.sup', plistPath: '/p.plist' }), true);
  assert.ok(calls.length > 0);
  for (const argv of calls) assert.ok(!argv.includes('-k'), `must not kill/restart: ${argv.join(' ')}`);
});

test('ensureLaunchAgentStarted: re-bootstraps a service launchd no longer has loaded', () => {
  const { logger, warns } = fakeLogger();
  const { run, calls } = fakeLaunchctl({
    kickstart: [{ code: 113, stderr: 'Could not find service "io.test.sup" in domain for gui/501' }, { code: 0 }],
    bootstrap: { code: 0 },
  });
  assert.equal(ensureLaunchAgentStarted(logger, { run, uid: 501, label: 'io.test.sup', plistPath: '/p.plist' }), true);
  assert.deepEqual(calls, [
    ['kickstart', 'gui/501/io.test.sup'],
    ['bootstrap', 'gui/501', '/p.plist'],
    ['enable', 'gui/501/io.test.sup'],
    ['kickstart', 'gui/501/io.test.sup'],
  ]);
  assert.deepEqual(warns, []);
});

test('ensureLaunchAgentStarted: a failed bootstrap is not the verdict — the retry kickstart is', () => {
  const { logger, warns } = fakeLogger();
  // launchctl reports a non-zero "Input/output error" when the service is already
  // loaded, so gating on bootstrap's status would refuse to start a healthy agent.
  const { run, calls } = fakeLaunchctl({
    kickstart: [{ code: 5, stderr: 'Bootstrap failed: 5: Input/output error' }, { code: 0 }],
    bootstrap: { code: 37, stderr: 'Bootstrap failed: 37: Operation already in progress' },
  });
  assert.equal(ensureLaunchAgentStarted(logger, { run, uid: 501, label: 'io.test.sup', plistPath: '/p.plist' }), true);
  assert.deepEqual(warns, []);
  assert.equal(calls.filter((argv) => argv[0] === 'kickstart').length, 2);
});

test('ensureLaunchAgentStarted: gives up (false + warn) when launchd will not start it', () => {
  const { logger, warns } = fakeLogger();
  const { run, calls } = fakeLaunchctl({
    kickstart: { code: 113, stderr: 'Could not find service "io.test.sup" in domain for gui/501' },
    bootstrap: { code: 125, stderr: 'Bootstrap failed: 125: Domain does not support specified action' },
  });
  assert.equal(ensureLaunchAgentStarted(logger, { run, uid: 501, label: 'io.test.sup', plistPath: '/p.plist' }), false);
  assert.match(warns.join('\n'), /kickstart failed/);
  // It tried the plist reload path too, then reported the kickstart verdict.
  assert.deepEqual(calls, [
    ['kickstart', 'gui/501/io.test.sup'],
    ['bootstrap', 'gui/501', '/p.plist'],
    ['enable', 'gui/501/io.test.sup'],
    ['kickstart', 'gui/501/io.test.sup'],
  ]);
});

test('every daemon-starting command path goes through the service-policy seam', () => {
  // WHY a source scan: the wedge this PR fixes came from command paths calling
  // `startSupervisorDaemon()` directly (a bare `supervisor`/`attach`, `supervisor
  // add`, `workforce up`), so each spawned a session-bound daemon an SSH logout
  // tore down — or raced the launchd-owned one for the socket. The cure is the
  // single `startSupervisorWithServicePolicy` seam (reparent/kickstart → adopt).
  // This repo has no ESLint, so this test IS the lint: a new direct caller fails it.
  const src = supervisorSource();
  const count = (re) => (src.match(re) || []).length;

  // 1 definition + exactly 1 caller (the seam itself).
  assert.equal(count(/startSupervisorDaemon\(/g), 2, 'start the daemon only via startSupervisorWithServicePolicy');
  // 1 definition + 4 callers: `supervisor start`, `supervisor add`, the
  // default/`attach` path, and the workforce reconcile.
  assert.equal(count(/startSupervisorWithServicePolicy\(/g), 5, 'every daemon-starting path must use the seam');

  const seam = src.match(/async function startSupervisorWithServicePolicy\(.*?\)\s*\{([\s\S]*?)\n\}/);
  assert.ok(seam, 'startSupervisorWithServicePolicy must exist');
  assert.match(seam[1], /maybeReparentOrWarnOnStart\(logger\)/);
  assert.match(seam[1], /startSupervisorDaemon\(\{ adoptOnly: serviceOwned \}\)/);
});

test('sshAutoInstallPolicy: custom home skips auto-install, default home installs (issue #325)', () => {
  assert.equal(sshAutoInstallPolicy({}), 'install');
  assert.equal(sshAutoInstallPolicy({ C8CTL_NANO_HOME: defaultStateHome() }), 'install');
  assert.equal(sshAutoInstallPolicy({ C8CTL_NANO_HOME: '/tmp/custom-home' }), 'custom-home');
  assert.equal(sshAutoInstallPolicy({ C8CTL_NANO_NO_LAUNCHD: '1', C8CTL_NANO_HOME: '/tmp/x' }), 'opt-out');
});

test('serviceDirOverride resolves a relative override to an absolute path (issue #325)', () => {
  const p = serviceDirOverride({ C8CTL_NANO_SERVICE_DIR: './services' });
  assert.ok(p.startsWith('/') || /^[A-Za-z]:\\/.test(p), p);
  assert.equal(serviceDirOverride({}), null);
});

// ---- issue #361: upgrade handover under an installed service ---------------

test('chooseUpgradeHandover: no service installed keeps the detached upgrade', () => {
  assert.equal(chooseUpgradeHandover({ installed: false, usesAnchor: false, anchor: null, runningPid: 10 }), 'detached');
});

test('chooseUpgradeHandover: installed anchor that owns the daemon hands over via the service', () => {
  const alive = () => true;
  assert.equal(chooseUpgradeHandover({ installed: true, usesAnchor: true, anchor: { pid: 5, child: 10 }, runningPid: 10, isAlive: alive }), 'service');
});

test('chooseUpgradeHandover: installed service refuses when the daemon is not under its anchor', () => {
  const alive = () => true;
  // Legacy unit (runs __daemon directly).
  assert.equal(chooseUpgradeHandover({ installed: true, usesAnchor: false, anchor: null, runningPid: 10, isAlive: alive }), 'refuse');
  // No / dead anchor (daemon was started outside the service).
  assert.equal(chooseUpgradeHandover({ installed: true, usesAnchor: true, anchor: null, runningPid: 10, isAlive: alive }), 'refuse');
  assert.equal(chooseUpgradeHandover({ installed: true, usesAnchor: true, anchor: { pid: 5, child: 10 }, runningPid: 10, isAlive: () => false }), 'refuse');
  // Anchor alive but its child is a different daemon (e.g. an earlier detached upgrade).
  assert.equal(chooseUpgradeHandover({ installed: true, usesAnchor: true, anchor: { pid: 5, child: 11 }, runningPid: 10, isAlive: alive }), 'refuse');
});

test('upgradeRefusalMessage: explains the problem and the fix', () => {
  const linux = upgradeRefusalMessage({ usesAnchor: false, platform: 'linux' });
  assert.match(linux, /supervisor install/);
  // A legacy unit restarts as `__daemon` again, so stop/start is not offered.
  assert.doesNotMatch(linux, /systemctl --user start/);
  assert.doesNotMatch(upgradeRefusalMessage({ usesAnchor: false, platform: 'darwin' }), /launchctl kickstart/);
  assert.match(upgradeRefusalMessage({ usesAnchor: true, platform: 'linux' }), /systemctl --user start/);
  const mac = upgradeRefusalMessage({ usesAnchor: true, platform: 'darwin' });
  assert.match(mac, /launchctl kickstart/);
});

function fakeChildFactory() {
  const spawned = [];
  let next = 100;
  let failNext = false;
  const spawnFn = (exec, args, opts) => {
    const handlers = {};
    const c = {
      pid: failNext ? undefined : next++, args, env: opts.env, killed: [], handlers,
      on(ev, fn) { handlers[ev] = fn; return c; },
      kill(sig) { c.killed.push(sig); },
      emitExit(code, signal = null) { handlers.exit?.(code, signal); },
    };
    spawned.push(c);
    return c;
  };
  return { spawned, spawnFn, failNextSpawn() { failNext = true; } };
}

function fakeProc() {
  const handlers = {};
  return { pid: 42, on(sig, fn) { handlers[sig] = fn; }, emit(sig) { handlers[sig]?.(); } };
}

test('runSupervisorServiceAnchor: upgrade successor keeps the service alive; last child exit code propagates', async () => {
  const { mkdtempSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const anchorFile = join(mkdtempSync(join(tmpdir(), 'anchor-')), 'a.json');
  const { spawned, spawnFn } = fakeChildFactory();
  const proc = fakeProc();
  const exits = [];
  await runSupervisorServiceAnchor({ invocation: { exec: 'node', entry: 'e.js' }, spawn: spawnFn, anchorFile, exit: (c) => exits.push(c), process: proc });
  assert.equal(spawned.length, 1);
  assert.deepEqual(spawned[0].args.slice(-3), ['nano', 'supervisor', '__daemon']);
  let a = JSON.parse(readFileSync(anchorFile, 'utf8'));
  assert.equal(a.pid, 42); assert.equal(a.child, spawned[0].pid);

  // Upgrade: SIGUSR2 spawns a successor in upgrade mode, under the anchor.
  proc.emit('SIGUSR2');
  assert.equal(spawned.length, 2);
  assert.equal(spawned[1].env.NANO_SUPERVISOR_UPGRADE, '1');
  a = JSON.parse(readFileSync(anchorFile, 'utf8'));
  assert.equal(a.child, spawned[1].pid);

  // Old daemon hands over and exits 0 — the anchor (service main process) stays up.
  spawned[0].emitExit(0);
  assert.deepEqual(exits, []);

  // A stop forwards SIGTERM to the live daemon; a crash code reaches the service.
  proc.emit('SIGTERM');
  assert.deepEqual(spawned[1].killed, ['SIGTERM']);
  spawned[1].emitExit(3);
  assert.deepEqual(exits, [3]);
});

test('runSupervisorServiceAnchor: a failed successor falls back to tracking the predecessor', async () => {
  const { mkdtempSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const anchorFile = join(mkdtempSync(join(tmpdir(), 'anchor-')), 'a.json');
  const { spawned, spawnFn } = fakeChildFactory();
  const proc = fakeProc();
  const exits = [];
  await runSupervisorServiceAnchor({ invocation: { exec: 'node', entry: 'e.js' }, spawn: spawnFn, anchorFile, exit: (c) => exits.push(c), process: proc });
  proc.emit('SIGUSR2');
  spawned[1].emitExit(1);
  assert.deepEqual(exits, []);
  assert.equal(JSON.parse(readFileSync(anchorFile, 'utf8')).child, spawned[0].pid);
});

async function startAnchor(extra = {}) {
  const { mkdtempSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const anchorFile = join(mkdtempSync(join(tmpdir(), 'anchor-')), 'a.json');
  const f = fakeChildFactory();
  const proc = fakeProc();
  const exits = [];
  await runSupervisorServiceAnchor({ invocation: { exec: 'node', entry: 'e.js' }, spawn: f.spawnFn, anchorFile, exit: (c) => exits.push(c), process: proc, ...extra });
  return { ...f, proc, exits, anchorFile };
}

test('runSupervisorServiceAnchor: a successor that fails to spawn is handled and the predecessor keeps serving', async () => {
  const { spawned, failNextSpawn, proc, exits, anchorFile } = await startAnchor();
  failNextSpawn();
  proc.emit('SIGUSR2');
  assert.equal(spawned.length, 2);
  assert.equal(typeof spawned[1].handlers.error, 'function', 'error listener registered before the PID guard');
  assert.doesNotThrow(() => spawned[1].handlers.error(new Error('ENOENT')));
  assert.deepEqual(exits, []);
  assert.equal(JSON.parse(readFileSync(anchorFile, 'utf8')).child, spawned[0].pid);
});

test('runSupervisorServiceAnchor: a retiring predecessor cannot mask a crashed successor', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  spawned[1].emitExit(2);   // successor crashes mid-handover
  spawned[0].emitExit(86);  // predecessor retires on the handover (SUPERVISOR_HANDOVER_EXIT_CODE)
  assert.deepEqual(exits, [2]);
});

test('runSupervisorServiceAnchor: a normal handover retirement is not reported as a failure', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  spawned[0].emitExit(86);  // predecessor retires; successor keeps serving
  assert.deepEqual(exits, []);
  spawned[1].emitExit(0);   // later operator stop of the successor
  assert.deepEqual(exits, [0]);
});

test('runSupervisorServiceAnchor: a socket-based stop after a rolled-back upgrade exits cleanly, whatever the timing', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  spawned[1].emitExit(1);   // failed upgrade; predecessor rolls back and keeps serving
  spawned[0].emitExit(0);   // immediately after, `supervisor stop` via the control socket (anchor not signalled)
  assert.deepEqual(exits, [0]);
});

test('runSupervisorServiceAnchor: an operator stop after a failed successor still exits cleanly', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  spawned[1].emitExit(1);
  proc.emit('SIGTERM');
  spawned[0].emitExit(0);
  assert.deepEqual(exits, [0]);
});

test('runSupervisorServiceAnchor: a later clean exit of a re-adopted predecessor is not reported as a crash', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  spawned[1].emitExit(1);   // failed upgrade; predecessor keeps serving
  spawned[0].emitExit(0);   // long after, operator stops the daemon PID directly
  assert.deepEqual(exits, [0]);
});

// ---- issue #367: stops and restarts across a handover ----------------------

test('#367 runSupervisorServiceAnchor: a successor killed by the forwarded stop does not turn the stop into a failure', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  proc.emit('SIGTERM');                     // service stop mid-handover
  assert.deepEqual(spawned[0].killed, ['SIGTERM']);
  assert.deepEqual(spawned[1].killed, ['SIGTERM']);
  spawned[0].emitExit(0);                   // predecessor rolls back and stops the fleet
  spawned[1].emitExit(null, 'SIGTERM');     // successor still booting, killed by the signal
  assert.deepEqual(exits, [0], 'a stopped service exits 0, so launchd KeepAlive does not restart it');
});

test('#367 runSupervisorServiceAnchor: a stop that lands while the successor is the last daemon also exits cleanly', async () => {
  const { spawned, proc, exits } = await startAnchor();
  proc.emit('SIGUSR2');
  spawned[0].emitExit(86);                  // handover done
  proc.emit('SIGTERM');
  spawned[1].emitExit(null, 'SIGTERM');
  assert.deepEqual(exits, [0]);
});

test('#367 runSupervisorServiceAnchor: daemon children learn the anchor pid (handover exit code is anchor-only)', async () => {
  const { SUPERVISOR_ANCHOR_PID_ENV } = await import('./c8ctl-plugin.js');
  const { spawned, proc } = await startAnchor();
  proc.emit('SIGUSR2');
  for (const c of spawned) assert.equal(c.env[SUPERVISOR_ANCHOR_PID_ENV], String(proc.pid));
});

test('#367: a handover under systemd leaves the unit active with no restart', async () => {
  // The unit's main process is the anchor; KillMode=mixed signals only it, and
  // Restart=on-failure restarts only when the main process exits non-zero.
  const unit = buildSystemdUserUnit({ exec: '/usr/bin/node', entry: '/opt/c8ctl/index.js', env: {} });
  assert.match(unit, /ExecStart=.* nano supervisor __service$/m);
  assert.match(unit, /^Type=simple$/m);
  assert.match(unit, /^KillMode=mixed$/m);
  assert.match(unit, /^Restart=on-failure$/m);
  // A minimal model of systemd for this unit.
  const systemd = { active: true, restarts: 0 };
  const { spawned, proc, exits } = await startAnchor({
    exit: (code) => { systemd.active = false; if (code !== 0) systemd.restarts++; },
  });
  proc.emit('SIGUSR2');                     // `supervisor upgrade`
  spawned[0].emitExit(86);                  // predecessor retires on the handover
  assert.equal(systemd.active, true, 'the unit stays active: its main process (the anchor) is still running');
  assert.equal(systemd.restarts, 0, 'no restart');
  assert.deepEqual(exits, []);
  // A second upgrade, then a service stop: one clean exit, still no restart.
  proc.emit('SIGUSR2');
  spawned[1].emitExit(86);
  assert.equal(systemd.active, true);
  proc.emit('SIGTERM');
  spawned[2].emitExit(0);
  assert.equal(systemd.active, false);
  assert.equal(systemd.restarts, 0);
});

test('supervisorServiceEnv: forwards NANO_AGENT_RECOVERED_UNKNOWN_TTL_MS (issue #297)', () => {
  assert.equal(supervisorServiceEnv({ NANO_AGENT_RECOVERED_UNKNOWN_TTL_MS: '5' }).NANO_AGENT_RECOVERED_UNKNOWN_TTL_MS, '5');
});

test('supervisorServiceEnv: forwards NANO_AGENT_RESUME_TERMINAL (issue #250)', () => {
  assert.equal(supervisorServiceEnv({ NANO_AGENT_RESUME_TERMINAL: 'rerun' }).NANO_AGENT_RESUME_TERMINAL, 'rerun');
});
