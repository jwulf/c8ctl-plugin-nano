// Supervisor service install/uninstall, the service anchor and process stop. Moved from c8ctl-plugin.js.

import { spawn, spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { platform as osPlatform } from 'node:os';
import { dirname } from 'node:path';
import { FORCE_STOP_DAEMON_GRACE_MS, getLogger } from '../../lib/paths.mjs';
import { getSupervisorLogDir } from '../../lib/supervisor-state.mjs';
import { CPU_CONTROL_ENV_KEYS } from '../../lib/cpu-affinity.mjs';
import { MEMORY_CONTROL_ENV_KEYS } from '../../lib/memory-limits.mjs';
import { HOST_MEMORY_ENV_KEYS } from './host-memory.mjs';
import { isPidAlive } from '../../lib/process.mjs';
import { liveSupervisor, readSupervisorState, supervisorRequest } from '../../lib/supervisor-client.mjs';
import { plistProcessType, SUPERVISOR_SERVICE_ENV_KEYS, SUPERVISOR_SERVICE_PREFLIGHT_KEYS, buildLaunchAgentPlist, buildSystemdUserUnit, ensureLaunchAgentStarted, ghPathNotice, isSshSession, launchAgentPlistPath, launchdDomainTarget, launchdServiceTarget, runLaunchctl, runSystemctlUser, serviceDirOverride, sshAutoInstallPolicy, supervisorServiceInstalled, supervisorServiceLabel, systemdUnitName, systemdUserAvailable, systemdUserUnitPath, warnSshTeardown, withGhOnPath } from './service.mjs';
import { SUPERVISOR_ANCHOR_PID_ENV, SUPERVISOR_HANDOVER_EXIT_CODE, getSupervisorServiceAnchorFile } from './service-anchor.mjs';
import { c8ctlInvocation, clearFleetAfterDaemonExit, clearFleetState, clearSupervisorState, seedFleetFromLegacyDaemon, supervisorDaemonLogFile } from './state.mjs';

export function supervisorServiceEnv(env = process.env) {
  const out = {};
  for (const k of [...SUPERVISOR_SERVICE_ENV_KEYS, ...CPU_CONTROL_ENV_KEYS, ...MEMORY_CONTROL_ENV_KEYS, ...HOST_MEMORY_ENV_KEYS]) { // #720 host memory telemetry; // #511/#565: keep CPU- and memory-control settings
    if (env[k] != null && env[k] !== '') out[k] = String(env[k]);
  }
  // #467: non-secret preflight controls. REQUIRE keeps an explicitly EMPTY value
  // (empty = only secrets a job reported missing), so the serializers keep it too.
  for (const k of SUPERVISOR_SERVICE_PREFLIGHT_KEYS) {
    if (env[k] != null) out[k] = String(env[k]);
  }
  // Pin the entry point so the daemon can spawn `work` children even if argv[1]
  // differs under launchd/systemd.
  const { entry } = c8ctlInvocation();
  if (entry) out.C8CTL_NANO_ENTRY = entry;
  // #467: make sure the service PATH can find `gh`.
  return withGhOnPath(out).env;
}

/**
 * Run the service anchor. Spawns `__daemon` as a child (inheriting stdio, so
 * output still lands in the service log), forwards SIGTERM/SIGINT/SIGHUP to the
 * live daemon children, spawns an upgrade successor on SIGUSR2, and exits with
 * the last daemon child's status once none remain. `deps` are injectable.
 */
export async function runSupervisorServiceAnchor(deps = {}) {
  const { exec, entry } = deps.invocation || c8ctlInvocation();
  const spawnFn = deps.spawn || spawn;
  const file = deps.anchorFile || getSupervisorServiceAnchorFile();
  const exit = deps.exit || ((c) => process.exit(c));
  const proc = deps.process || process;
  const children = new Map(); // pid -> ChildProcess
  let current = null;          // pid of the newest daemon child
  let lastCode = 0;
  let pendingFailure = null;   // status of a daemon that failed while another survived
  let stopping = false;
  const forwarded = new Set(); // signals forwarded to the daemon children

  const persist = () => {
    try {
      mkdirSync(dirname(file), { recursive: true });
      writeFileSync(file, JSON.stringify({ pid: proc.pid, child: current, children: [...children.keys()], updatedAt: new Date().toISOString() }));
    } catch { /* best effort */ }
  };

  const launch = (extraEnv = {}) => {
    const child = spawnFn(exec, [entry, 'nano', 'supervisor', '__daemon'], {
      env: { ...process.env, [SUPERVISOR_ANCHOR_PID_ENV]: String(proc.pid), ...extraEnv },
      stdio: 'inherit',
    });
    // A failed spawn yields a ChildProcess without a PID that later emits
    // 'error'; listen first so it cannot crash the anchor (and with it the
    // predecessor that is still serving).
    child.on('error', (err) => {
      try { process.stderr.write(`[nano supervisor service] daemon spawn failed: ${err && err.message ? err.message : err}\n`); } catch { /* ignore */ }
    });
    if (typeof child.pid !== 'number') return null;
    if (extraEnv.NANO_SUPERVISOR_UPGRADE) pendingFailure = null; // fresh upgrade attempt
    children.set(child.pid, child);
    current = child.pid;
    persist();
    child.on('exit', (code, signal) => {
      children.delete(child.pid);
      // #367: a child killed by the stop signal WE forwarded (e.g. a successor
      // still booting, before its handlers exist) was stopped, not crashed —
      // never let it turn a service stop into a failure (launchd would restart).
      const killedByStop = typeof code !== 'number' && signal && stopping && forwarded.has(signal);
      const raw = typeof code === 'number' ? code : (signal && !killedByStop ? 1 : 0);
      // The daemon tells us explicitly WHY it exited cleanly: a handover
      // retirement (SIGUSR1 from its successor) exits with
      // SUPERVISOR_HANDOVER_EXIT_CODE; any other clean exit (an operator stop,
      // whether via our signal, the control socket, or a direct kill) exits 0.
      const retired = raw === SUPERVISOR_HANDOVER_EXIT_CODE;
      const status = retired ? 0 : raw;
      lastCode = status;
      // A daemon that fails while another is still alive (e.g. a successor that
      // crashed mid-handover) must not be masked when the survivor then retires
      // on that handover: unless the operator stopped the service, report the
      // failure so a crash-only restart policy brings the fleet back. A plain
      // clean exit (not a retirement) is intentional and never promoted — e.g.
      // `supervisor stop` over the socket after a rolled-back upgrade.
      if (status !== 0 && children.size > 0) pendingFailure = status;
      else if (retired && children.size === 0 && pendingFailure != null && !stopping) lastCode = pendingFailure;
      else if (status === 0 && !retired) pendingFailure = null;
      if (current === child.pid) {
        // The newest daemon went away. If an older one is still alive (a failed
        // successor while the predecessor keeps serving), track it again.
        current = children.size ? [...children.keys()].pop() : null;
      }
      persist();
      if (children.size === 0) {
        try { rmSync(file, { force: true }); } catch { /* ignore */ }
        exit(lastCode);
      }
    });
    return child.pid;
  };

  for (const sig of ['SIGTERM', 'SIGINT', 'SIGHUP']) {
    proc.on(sig, () => {
      stopping = true;
      forwarded.add(sig);
      for (const c of children.values()) { try { c.kill(sig); } catch { /* gone */ } }
    });
  }
  proc.on('SIGUSR2', () => {
    if (stopping) return;
    launch({ NANO_SUPERVISOR_UPGRADE: '1' });
  });

  if (launch() == null) exit(1);
  return { children, persist, launch };
}

/**
 * Stop a running daemon (socket `stop` → SIGTERM → SIGKILL the group), used
 * before installing a service so the launchd/systemd-owned daemon takes over
 * the deterministic control socket without a second instance fighting for it.
 */
export async function stopSupervisorProcess(running, { keepFleet = false } = {}) {
  // #351: `keepFleet` (used by `supervisor install`) hands the desired fleet to
  // the service-managed daemon that starts next; otherwise the stop erases it.
  if (!keepFleet) clearFleetState();
  else seedFleetFromLegacyDaemon(running);
  try { await supervisorRequest({ op: 'stop', ...(keepFleet ? { keepFleet: true } : {}) }); }
  catch { try { process.kill(running.pid, 'SIGTERM'); } catch { /* already gone */ } }
  // #296: cover the daemon's own worker force-stop grace so the group SIGKILL below
  // does not reap a worker mid-recovery (promoting its durable recovery ref, #295).
  const deadline = Date.now() + FORCE_STOP_DAEMON_GRACE_MS;
  while (Date.now() < deadline) {
    if (!isPidAlive(running.pid)) break;
    await new Promise((r) => setTimeout(r, 150));
  }
  if (isPidAlive(running.pid)) {
    if (osPlatform() !== 'win32') {
      try { process.kill(-running.pid, 'SIGKILL'); }
      catch { try { process.kill(running.pid, 'SIGKILL'); } catch { /* ignore */ } }
    } else {
      try { process.kill(running.pid, 'SIGKILL'); } catch { /* ignore */ }
    }
  }
  clearSupervisorState();
}

export async function installSupervisorServiceDarwin(logger) {
  const uid = process.getuid();
  const label = supervisorServiceLabel();
  const plistPath = launchAgentPlistPath();
  const { exec, entry } = c8ctlInvocation();
  if (!entry) { logger.error('Cannot resolve the c8ctl entry point to install the service.'); return false; }

  // Hand the socket to the launchd-owned daemon: stop any session-bound one.
  const running = await liveSupervisor();
  if (running) {
    logger.info('Stopping the current session-bound supervisor before installing the service…');
    await stopSupervisorProcess(running, { keepFleet: true });
  }

  // #688: install always rewrites the plist with ProcessType Standard (migrating a
  // Background one) and re-bootstraps below, so the new QoS applies at once.
  try { if (plistProcessType(readFileSync(plistPath, 'utf8')) === 'Background') logger.info('Migrating the LaunchAgent ProcessType Background → Standard (issue #688).'); } catch { /* no prior plist */ }
  mkdirSync(dirname(plistPath), { recursive: true });
  mkdirSync(getSupervisorLogDir(), { recursive: true });
  const daemonLog = supervisorDaemonLogFile();
  writeFileSync(plistPath, buildLaunchAgentPlist({
    label, exec, entry, env: supervisorServiceEnv(), stdoutPath: daemonLog, stderrPath: daemonLog,
  }));

  runLaunchctl(['bootout', launchdServiceTarget(uid, label)]); // best effort: clear any prior instance
  const boot = runLaunchctl(['bootstrap', launchdDomainTarget(uid), plistPath]);
  if (boot.code !== 0 && !/already (loaded|bootstrapped)/i.test(boot.stderr)) {
    logger.error(`launchctl bootstrap failed: ${boot.stderr || boot.error?.message || 'unknown error'}`);
    return false;
  }
  runLaunchctl(['enable', launchdServiceTarget(uid, label)]);
  runLaunchctl(['kickstart', '-k', launchdServiceTarget(uid, label)]);
  logger.info(`Installed LaunchAgent ${label} into ${launchdDomainTarget(uid)}.`);
  logger.info(`  plist: ${plistPath}`);
  logger.info('The supervisor now survives SSH logout and restarts at login/reboot.');
  logger.info('Manage it with: c8ctl nano supervisor status | add | stop | uninstall');
  const ghNote = ghPathNotice(withGhOnPath(process.env));
  if (ghNote) logger[ghNote.level](ghNote.text);
  return true;
}

export async function uninstallSupervisorServiceDarwin(logger, deps = {}) {
  const uid = process.getuid();
  const label = supervisorServiceLabel();
  const plistPath = launchAgentPlistPath();
  const existed = existsSync(plistPath);
  const daemonPid = readSupervisorState()?.pid; // #351 review: capture BEFORE bootout
  (deps.stopService || ((a) => runLaunchctl(a)))(['bootout', launchdServiceTarget(uid, label)]); // stops + unloads
  try { if (existed) rmSync(plistPath, { force: true }); } catch { /* best effort */ }
  clearFleetState(); // #351: uninstall is an explicit stop — bootout SIGTERMs, which keeps it
  // A still-exiting daemon can persist() once more; clear again after it is gone.
  await clearFleetAfterDaemonExit(daemonPid, { ...deps, logger });
  clearSupervisorState();
  if (existed) logger.info(`Removed LaunchAgent ${label}.`);
  else logger.info('No LaunchAgent was installed for this state home.');
  return true;
}

export async function installSupervisorServiceLinux(logger) {
  if (!systemdUserAvailable()) {
    logger.info('systemd --user is not available on this host.');
    logger.info('No service is required: the supervisor already detaches with setsid, and under');
    logger.info('systemd-logind with the default KillUserProcesses=no it survives SSH logout.');
    return true;
  }
  const { exec, entry } = c8ctlInvocation();
  if (!entry) { logger.error('Cannot resolve the c8ctl entry point to install the service.'); return false; }

  const running = await liveSupervisor();
  if (running) {
    logger.info('Stopping the current supervisor before installing the service…');
    await stopSupervisorProcess(running, { keepFleet: true });
  }

  const unitPath = systemdUserUnitPath();
  mkdirSync(dirname(unitPath), { recursive: true });
  writeFileSync(unitPath, buildSystemdUserUnit({ exec, entry, env: supervisorServiceEnv() }));

  // Enable lingering so the user manager (and the daemon) survive logout even
  // where KillUserProcesses=yes.
  const user = process.env.USER || process.env.LOGNAME;
  try { spawnSync('loginctl', user ? ['enable-linger', user] : ['enable-linger'], { timeout: 10_000 }); }
  catch { /* best effort */ }

  runSystemctlUser(['daemon-reload']);
  // A unit written to an overridden C8CTL_NANO_SERVICE_DIR is outside systemd's
  // unit search path, so enable it by absolute path (systemd links it in);
  // `disable <name>` on uninstall removes that link again.
  const enableTarget = serviceDirOverride() ? unitPath : systemdUnitName();
  const en = runSystemctlUser(['enable', '--now', enableTarget]);
  if (en.code !== 0) { logger.error(`systemctl --user enable failed: ${en.stderr || en.error?.message || 'unknown error'}`); return false; }
  logger.info(`Installed systemd --user unit ${systemdUnitName()} (enabled + started).`);
  logger.info(`  unit: ${unitPath}`);
  logger.info('Lingering is enabled so the fleet survives logout and starts at boot.');
  logger.info('Manage it with: c8ctl nano supervisor status | add | stop | uninstall');
  const ghNote = ghPathNotice(withGhOnPath(process.env));
  if (ghNote) logger[ghNote.level](ghNote.text);
  return true;
}

export async function uninstallSupervisorServiceLinux(logger, deps = {}) {
  const unitPath = systemdUserUnitPath();
  const existed = existsSync(unitPath);
  const daemonPid = readSupervisorState()?.pid; // #351 review: capture BEFORE disable --now
  const systemctl = deps.stopService || ((a) => runSystemctlUser(a));
  const available = deps.stopService ? true : systemdUserAvailable();
  if (available) systemctl(['disable', '--now', systemdUnitName()]);
  try { if (existed) rmSync(unitPath, { force: true }); } catch { /* best effort */ }
  if (available) systemctl(['daemon-reload']);
  clearFleetState(); // #351: uninstall is an explicit stop — `disable --now` SIGTERMs, which keeps it
  await clearFleetAfterDaemonExit(daemonPid, { ...deps, logger });
  clearSupervisorState();
  if (existed) logger.info(`Removed systemd --user unit ${systemdUnitName()}.`);
  else logger.info('No systemd --user unit was installed for this state home.');
  return true;
}

export async function supervisorInstallCmd() {
  const logger = getLogger();
  const plat = osPlatform();
  if (plat === 'darwin') { await installSupervisorServiceDarwin(logger); return; }
  if (plat === 'linux') { await installSupervisorServiceLinux(logger); return; }
  logger.error(`supervisor install is not supported on ${plat}.`);
}

export async function supervisorUninstallCmd() {
  const logger = getLogger();
  const plat = osPlatform();
  if (plat === 'darwin') { await uninstallSupervisorServiceDarwin(logger); return; }
  if (plat === 'linux') { await uninstallSupervisorServiceLinux(logger); return; }
  logger.error(`supervisor uninstall is not supported on ${plat}.`);
}

/**
 * On a macOS `supervisor start`/`attach` over SSH, re-parent the daemon into the
 * persistent `gui/$UID` launchd domain (via an installed LaunchAgent) so it
 * survives logout instead of dying with the SSH session. If we cannot (or the
 * operator opts out with C8CTL_NANO_NO_LAUNCHD), warn loudly and fall through to
 * the ordinary detached spawn. Returns `true` when a service owns the daemon
 * (already installed, or just reparented) so the caller adopts it instead of
 * spawning a competing session-bound daemon; `false` on every non-exposed path
 * (Linux, a local login, opt-out/failure, or a service that would not start).
 */
export async function maybeReparentOrWarnOnStart(logger) {
  if (osPlatform() !== 'darwin') return false;     // Linux already survives logout
  if (supervisorServiceInstalled()) {
    // An installed service owns the daemon — but make sure it is actually up
    // first, or adopt-only would time out on the empty socket a clean stop left.
    if (await liveSupervisor()) return true;
    if (ensureLaunchAgentStarted(logger)) return true;
    logger.warn('The installed supervisor service would not start; falling back to a detached (session-bound) daemon.');
    return false;
  }
  if (!isSshSession()) return false;               // a local login session isn't torn down like SSH
  if (await liveSupervisor()) return false;        // adopting an existing daemon — nothing to re-parent
  const policy = sshAutoInstallPolicy();
  if (policy === 'opt-out') { warnSshTeardown(logger); return false; }
  if (policy === 'custom-home') {
    // Issue #325: never auto-register a login item for a non-default state home
    // (e.g. a test's temp C8CTL_NANO_HOME) — launchd would respawn it forever.
    logger.warn('C8CTL_NANO_HOME is overridden to a non-default state home — not auto-installing a LaunchAgent. Run `c8ctl nano supervisor install` explicitly if you want one.');
    warnSshTeardown(logger);
    return false;
  }
  logger.info('macOS + SSH detected — re-parenting the supervisor into the gui launchd domain so it survives logout…');
  const ok = await installSupervisorServiceDarwin(logger);
  if (!ok) { warnSshTeardown(logger); return false; }
  return true; // the launchd service now owns the daemon — adopt it, don't spawn
}
