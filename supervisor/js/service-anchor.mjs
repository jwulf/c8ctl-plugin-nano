// Service anchor (issue #361): anchor file, handover exit code, upgrade handover policy. Moved from c8ctl-plugin.js.

import { readFileSync } from 'node:fs';
import { platform as osPlatform } from 'node:os';
import { join } from 'node:path';
import { getStateHome } from '../../lib/paths.mjs';
import { isPidAlive } from '../../lib/process.mjs';
import { SUPERVISOR_SERVICE_VERB, launchAgentPlistPath, supervisorServiceLabel, systemdUnitName, systemdUserUnitPath } from './service.mjs';

// ---------------------------------------------------------------------------
// Service anchor (issue #361). An installed launchd/systemd service runs
// `nano supervisor __service` — a tiny, long-lived anchor whose only job is to
// run the real `__daemon` as its CHILD. Because the anchor (not the daemon) is
// the service's main process, `supervisor upgrade` can swap the daemon without
// the service noticing: the anchor spawns the successor (so it lands in the
// unit's cgroup / the LaunchAgent's process group), the old daemon exits 0 after
// the handover, and the anchor keeps running with the successor as its child.
// The anchor exits only when its LAST daemon child exits, with that child's
// exit status — so a crash still triggers Restart=on-failure / KeepAlive, and a
// clean `supervisor stop` still stays down.
// ---------------------------------------------------------------------------

export const SUPERVISOR_SERVICE_ANCHOR_FILE = 'supervisor-service-anchor.json';
/** How long `supervisor upgrade` waits for the anchor to report the successor pid. */
export const SUPERVISOR_ANCHOR_SPAWN_TIMEOUT_MS = 10_000;

export function getSupervisorServiceAnchorFile() {
  return join(getStateHome(), SUPERVISOR_SERVICE_ANCHOR_FILE);
}

export function readSupervisorServiceAnchor(file = getSupervisorServiceAnchorFile()) {
  try {
    const v = JSON.parse(readFileSync(file, 'utf8'));
    return v && typeof v === 'object' ? v : null;
  } catch { return null; }
}

/** Whether an installed service file uses the anchor (vs. a legacy `__daemon` unit). */
export function installedServiceUsesAnchor(platform = osPlatform()) {
  let file = null;
  if (platform === 'darwin') file = launchAgentPlistPath();
  else if (platform === 'linux') file = systemdUserUnitPath();
  if (!file) return false;
  try { return readFileSync(file, 'utf8').includes(SUPERVISOR_SERVICE_VERB); } catch { return false; }
}

/**
 * Exit status of a daemon that retires because its upgrade successor took over
 * (SIGUSR1). Distinct from 0 so the service anchor can tell a handover
 * retirement from an intentional stop without guessing from timing (#361).
 */
export const SUPERVISOR_HANDOVER_EXIT_CODE = 86;
/** Env var the service anchor sets on its daemon children (its own pid). */
export const SUPERVISOR_ANCHOR_PID_ENV = 'NANO_SUPERVISOR_ANCHOR_PID';

/**
 * #367: the exit status of a handover retirement. Only a daemon whose PARENT is
 * the service anchor uses SUPERVISOR_HANDOVER_EXIT_CODE; anywhere else (detached,
 * or a legacy unit running `__daemon` as the service main process) a non-zero
 * status would read as a failure and make Restart=on-failure/KeepAlive restart
 * the service, so the retirement exits 0.
 */
export function handoverExitCode({ env = process.env, ppid = process.ppid } = {}) {
  const anchor = Number(env[SUPERVISOR_ANCHOR_PID_ENV]);
  return Number.isInteger(anchor) && anchor > 0 && anchor === ppid ? SUPERVISOR_HANDOVER_EXIT_CODE : 0;
}

/**
 * Pure policy for `supervisor upgrade` (issue #361): how the successor daemon is
 * started.
 *  - 'detached' — no service installed: the CLI spawns a detached successor
 *    (the original #309 behaviour).
 *  - 'service'  — a service is installed AND the running daemon is the child of
 *    a live anchor: ask the anchor to spawn the successor, keeping it under the
 *    service.
 *  - 'refuse'   — a service is installed but the running daemon is not under
 *    its anchor (a legacy `__daemon` unit, or a daemon already detached from the
 *    service): a detached upgrade would take the daemon out of the service, so
 *    refuse and explain how to fix it.
 */
export function chooseUpgradeHandover({ installed, usesAnchor, anchor, runningPid, isAlive = isPidAlive }) {
  if (!installed) return 'detached';
  if (!usesAnchor) return 'refuse';
  if (!anchor || typeof anchor.pid !== 'number' || !isAlive(anchor.pid)) return 'refuse';
  if (anchor.child !== runningPid) return 'refuse';
  return 'service';
}

/** Operator guidance printed when the upgrade refuses a service-managed daemon. */
export function upgradeRefusalMessage({ usesAnchor, platform = osPlatform() }) {
  const restart = platform === 'darwin'
    ? `launchctl kickstart gui/$(id -u)/${supervisorServiceLabel()}`
    : `systemctl --user start ${systemdUnitName()}`;
  const why = usesAnchor
    ? 'the running daemon is not under the installed service (it was started outside the service, e.g. by an earlier detached upgrade)'
    : 'the installed service predates upgrade handover (its unit runs `__daemon` directly, so a successor can only run detached from it)';
  return [
    `Refusing to upgrade: a supervisor service is installed, but ${why}. A detached upgrade would leave the daemon outside launchd/systemd supervision (issue #361).`,
    'To bring the daemon back under an upgrade-capable service (this restarts the workers — do it while they are idle):',
    '  c8ctl nano supervisor install      # rewrites the service and starts the daemon under it',
    // A legacy unit still runs `__daemon` directly, so restarting it would just
    // refuse again: only an anchor-based service can be fixed by a restart.
    ...(usesAnchor ? [`  # or: c8ctl nano supervisor stop --keep-fleet && ${restart}`] : []),
    'Afterwards, `c8ctl nano supervisor upgrade` hands over in place, under the service, with no worker restart.',
  ].join('\n');
}
