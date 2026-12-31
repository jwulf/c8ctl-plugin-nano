// CLI side that talks to a running supervisor (start/status/add/remove/reload/upgrade/stop/logs) and the attached console. Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync } from 'node:fs';
import { platform as osPlatform } from 'node:os';
import { createInterface as createReadline } from 'node:readline';
import { FORCE_STOP_DAEMON_GRACE_MS, getLogger } from '../../lib/paths.mjs';
import { getSupervisorLogDir, getSupervisorSocketPath, getSupervisorUpgradeProgressFile, parseReloadSurge, supervisorUpgradeCliWaitBudgetMs } from '../../lib/supervisor-state.mjs';
import { awaitDetachedHandoff, clearQuiesceProgress, createQuiesceDeadline, readQuiesceProgress, trackQuiesceProgress } from '../../lib/quiesce-deadline.mjs';
import { pluginPackage } from '../../lib/config.mjs';
import { isPidAlive } from '../../lib/process.mjs';
import { formatDuration } from '../../lib/format.mjs';
import { coerceBool, normalizeArgList } from '../../lib/hires.mjs';
import { SUPERVISOR_MUTATION_TIMEOUT_MS, SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS, decodeFrames, encodeFrame, fetchSupervisorWorkers, liveSupervisor, mutationResponseTimeoutMs, readSupervisorState, runningSupervisor, stateFromStatus, supervisorConnect, supervisorRequest, writeSupervisorState } from '../../lib/supervisor-client.mjs';
import { LAUNCHD_QOS_RESTART_HINT, launchdQosStatusLines, migrateLaunchAgentProcessType, supervisorServiceInstalled } from './service.mjs';
import { SUPERVISOR_ANCHOR_SPAWN_TIMEOUT_MS, chooseUpgradeHandover, installedServiceUsesAnchor, readSupervisorServiceAnchor, upgradeRefusalMessage } from './service-anchor.mjs';
import { SUPERVISOR_LIVE_TICK_MS, createSupervisorLiveView, extractInstancesFlag, extractNameFlag, parseInstancesCount, printSupervisorStatus, reconstructWorkArgs, withConnectionProfileArg } from './status.mjs';
import { c8ctlInvocation, clearFleetAfterDaemonExit, clearFleetState, clearSupervisorState, statusFromState, supervisorDaemonLogFile, supervisorWorkerLogFile } from './state.mjs';
import { maybeReparentOrWarnOnStart } from './lifecycle.mjs';
import { startSupervisorDaemon } from './daemon.mjs';

/**
 * Bring the daemon up under the session-independence policy: re-parent into the
 * persistent launchd domain when macOS-over-SSH is exposed (or a service is
 * already installed), then adopt the service-owned daemon instead of spawning a
 * competing session-bound one. Every command that starts the daemon goes through
 * here, so no path can silently bypass the policy and recreate the logout wedge.
 */
export async function startSupervisorWithServicePolicy(logger = getLogger()) {
  const serviceOwned = await maybeReparentOrWarnOnStart(logger);
  return startSupervisorDaemon({ adoptOnly: serviceOwned });
}

/** #333: lines explaining an empty fleet after `supervisor start`, or null. */
export function noWorkersRestoredNote(snap) {
  if (!snap || !snap.reachable || (Array.isArray(snap.workers) && snap.workers.length > 0)) return null;
  return [
    'No workers were restored: the saved fleet is cleared by an explicit `supervisor stop` (or was never saved).',
    'Re-add workers with `c8ctl nano supervisor add <profile> --auto [--instances N]`, or compose a reusable fleet with `c8ctl nano workforce`.',
  ];
}

export async function supervisorStartCmd(req, flags, ctx) {
  const logger = getLogger();
  const state = await startSupervisorWithServicePolicy(logger);
  logger.info(`Supervisor daemon running (pid ${state.pid}).`);

  const specs = normalizeArgList(flags?.worker);
  // Forward c8ctl's global `--profile <conn>` (when it overrides the active
  // session profile) to every spawned worker, so `supervisor start --worker <p>
  // --profile <conn>` pins the fleet to <conn> instead of silently connecting to
  // the active session engine (jwulf/c8ctl-plugin-nano#189).
  const workArgs = withConnectionProfileArg(reconstructWorkArgs(flags), ctx);
  // `--name` names a single launched worker. With several `--worker` specs a lone
  // name can't apply to all of them, so honour it only for a single spec and let
  // the rest auto-name; warn so the intent isn't silently dropped.
  const explicitName = flags?.name ? String(flags.name).trim() : undefined;
  if (explicitName && specs.length > 1) {
    logger.warn('--name is ignored when starting multiple --worker specs; each is auto-named.');
  }
  const nameFor = (i) => (explicitName && specs.length === 1 ? explicitName : undefined);
  for (let i = 0; i < specs.length; i++) {
    const profile = specs[i];
    const res = await supervisorRequest({ op: 'add', profile, name: nameFor(i), args: workArgs });
    if (res.ok) logger.info(`  + worker "${res.worker.id}" (profile ${profile})`);
    else logger.error(`  ! could not add "${profile}": ${res.error}`);
  }

  if (coerceBool(flags?.attach, false)) {
    await attachSupervisorConsole(runningSupervisor() || state);
    return;
  }
  await supervisorStatusCmd();
  if (specs.length === 0) {
    try {
      const snap = await fetchSupervisorWorkers();
      const note = noWorkersRestoredNote(snap);
      if (note) { logger.info(''); for (const l of note) logger.warn(l); }
    } catch { /* advisory */ }
  }
  logger.info('');
  logger.info('Attach an interactive console with: c8ctl nano supervisor');
  logger.info('Manage without it:                  c8ctl nano supervisor add|remove|restart|reload|status|stop');
}

export async function supervisorStatusCmd() {
  const logger = getLogger();
  const running = runningSupervisor();
  if (!running) {
    // The state file may be missing (deleted/cleaned) while a daemon is still
    // listening on the deterministic socket — same case startSupervisorDaemon
    // adopts. Probe it before declaring the supervisor down, and re-persist so
    // the state file is healed for later pid-based checks.
    try {
      const res = await supervisorRequest({ op: 'status' }, { socketPath: getSupervisorSocketPath(), timeoutMs: 500, responseTimeoutMs: SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS });
      if (res && res.ok) {
        try { writeSupervisorState(stateFromStatus(res, getSupervisorSocketPath())); } catch { /* best effort */ }
        printSupervisorStatus(logger, res);
        printLaunchdQos(logger, res.daemon?.pid ?? res.pid);
        return;
      }
    } catch { /* no live daemon on the socket — genuinely down */ }
    const stale = readSupervisorState();
    if (stale) {
      logger.info('Supervisor: not running (stale state — daemon pid is dead).');
      logger.info('  Start it with: c8ctl nano supervisor start');
    } else {
      logger.info('Supervisor: not running.');
      logger.info('  Start it with: c8ctl nano supervisor start   (or attach: c8ctl nano supervisor)');
    }
    return;
  }
  try {
    const res = await supervisorRequest({ op: 'status' });
    if (res.ok) { printSupervisorStatus(logger, res); printLaunchdQos(logger, res.daemon?.pid ?? res.pid ?? running.pid); return; }
  } catch { /* fall back to state file below */ }
  // Socket unreachable but pid alive — render from the last persisted state.
  printSupervisorStatus(logger, statusFromState(running));
  printLaunchdQos(logger, running.pid);
}

/** #688: show the launchd QoS of a launchd-owned daemon on macOS (and how to fix Background). */
function printLaunchdQos(logger, pid) {
  if (osPlatform() !== 'darwin') return;
  let lines = [];
  try { if (supervisorServiceInstalled('darwin')) lines = launchdQosStatusLines({ platform: 'darwin', pid }); } catch { /* best effort */ }
  for (const l of lines) logger.info(l);
}

export { SUPERVISOR_MUTATION_TIMEOUT_MS };

/** #333: how many live workers a remove/restart `target` (id | profile | all) matches. */
export function countRemoveTargets(target, workers) {
  const list = Array.isArray(workers) ? workers.filter(Boolean) : [];
  const t = String(target || '').trim();
  if (t === 'all' || t === '*') return list.length;
  const byId = list.filter((w) => w.id === t);
  if (byId.length) return byId.length;
  return list.filter((w) => w.profile === t).length;
}

/** #333: last `--instances N` / `--instances=N` in a raw argv, or undefined. */
export function instancesFromArgv(argv) {
  // Return the RAW last value so the caller's parseInstancesCount rejects an
  // invalid count (e.g. 0 or 65) instead of silently defaulting to one.
  const list = Array.isArray(argv) ? argv.filter((a) => typeof a === 'string') : [];
  let raw;
  for (let i = 0; i < list.length; i++) {
    const a = list[i];
    if (a === '--instances') { raw = i + 1 < list.length && !list[i + 1].startsWith('--') ? list[i + 1] : ''; if (raw !== '') i++; }
    else if (a.startsWith('--instances=')) raw = a.slice('--instances='.length);
  }
  return raw;
}

/**
 * #333: issue `count` add requests (each a distinct auto-named worker) and
 * report each. Every add has its own long response budget, so a slow spawn is
 * not mistaken for a failure that stops the rest. `request` is injectable for tests.
 */
export async function addSupervisorInstances({ profile, name, count, args, logger, request = supervisorRequest }) {
  let added = 0;
  let failed = 0;
  const ids = [];
  for (let i = 0; i < count; i++) {
    let res;
    try { res = await request({ op: 'add', profile, name, args }, { responseTimeoutMs: SUPERVISOR_MUTATION_TIMEOUT_MS }); } catch (err) { res = { ok: false, error: err?.message || String(err) }; }
    if (res && res.ok) { added++; ids.push(res.worker?.id); logger.info(`Added worker "${res.worker?.id}" (profile ${profile}); pid ${res.worker?.pid ?? 'starting'}.`); }
    else { failed++; logger.error(`Could not add "${profile}": ${res?.error}`); }
  }
  if (count > 1) logger.info(`Added ${added}/${count} instance(s) of "${profile}".`);
  return { added, failed, ids };
}

export async function supervisorAddCmd(req, flags, ctx) {
  const logger = getLogger();
  // The positional profile is what runs; `--name` names this worker instance
  // (forwarded to the child as `nano work … --name`, and used as its supervisor
  // id). Omit `--name` to auto-generate ‹host›-‹profile›-‹random›. `--instances N`
  // spawns N distinct auto-named workers of the profile in one call.
  const profile = req.positional[1];
  if (!profile) { logger.error('Usage: c8ctl nano supervisor add <profile> [--name <worker>] [--instances <n>] [work flags]'); process.exit(1); }
  // #333: a host c8ctl whose parser dropped `--instances` would silently start
  // ONE worker; recover the value from the raw argv when the flag is missing.
  const { count, error } = parseInstancesCount(flags?.instances ?? instancesFromArgv(process.argv));
  if (error) { logger.error(error); process.exit(1); }
  const name = flags?.name ? String(flags.name).trim() : undefined;
  // A single `--name` can't apply to several distinct workers (each needs its
  // own broker workerName / supervisor id), so reject the combination and steer
  // the operator to auto-naming.
  if (name && count > 1) {
    logger.error('--name cannot be combined with --instances > 1 (each instance needs a distinct name); omit --name to auto-name them.');
    process.exit(1);
  }
  await startSupervisorWithServicePolicy(logger);
  // Forward the global `--profile <conn>` override to the spawned worker(s) so
  // `supervisor add … --profile <conn>` connects them to <conn>, matching
  // `supervisor start` (jwulf/c8ctl-plugin-nano#189).
  const workArgs = withConnectionProfileArg(reconstructWorkArgs(flags), ctx);
  const { failed } = await addSupervisorInstances({ profile, name, count, args: workArgs, logger });
  if (failed > 0) process.exit(1);
}

/**
 * #216: build the daemon `remove` request for a CLI/console removal. Drain is
 * the default (finish in-flight jobs, then exit — matching `supervisor stop`,
 * #202); `--force` opts into the fast abort (in-flight jobs yield → retryable).
 * The daemon's own default stays force for back-compat with older clients and
 * the reconcile path, so the CLI always sends `force` explicitly.
 */
export function buildRemoveRequest(target, flags, expect) {
  const req = { op: 'remove', target, force: coerceBool(flags?.force, false) };
  if (expect && expect.exact) {
    req.exact = true;
    if (expect.profile != null) req.expectProfile = expect.profile;
  }
  return req;
}


/** #216: parse interactive-console `remove <target> [--force|-f]` tokens. */
export function parseConsoleRemoveArgs(parts) {
  let force = false;
  let target = null;
  for (const t of parts || []) {
    if (t === '--force' || t === '-f') force = true;
    else if (target == null && t) target = t;
  }
  return { target, force };
}

/**
 * #216: wait (indefinitely — `--force` is the escape hatch) until every worker
 * in `ids` has left the supervisor's status, streaming the shrinking in-flight
 * count. Returns true when drained, false when the daemon vanished/unreachable.
 */
export async function waitForWorkersDrained(ids, logger, { label, fetchWorkers = fetchSupervisorWorkers, sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  const set = new Set(ids);
  let last = null;
  for (;;) {
    const snap = await fetchWorkers();
    if (!snap.running || !snap.reachable) return false;
    const remaining = (snap.workers || []).filter((w) => w && set.has(w.id));
    if (remaining.length === 0) {
      if (last !== null) logger.info(`${label} drained.`);
      return true;
    }
    const inFlight = countSupervisorInFlight(remaining);
    const key = `${remaining.length}/${inFlight}`;
    if (key !== last) {
      last = key;
      logger.info(`Draining ${label} — ${remaining.length} worker(s) still finishing ${inFlight} in-flight job(s). Rerun with --force to abort.`);
    }
    await sleep(300);
  }
}

export async function supervisorRemoveCmd(req, flags) {
  const logger = getLogger();
  const target = req.positional[1];
  if (!target) { logger.error('Usage: c8ctl nano supervisor remove <id|profile|all> [--force] [--no-wait]'); process.exit(1); }
  if (!await liveSupervisor()) { logger.error('Supervisor is not running.'); process.exit(1); }
  const request = buildRemoveRequest(target, flags);
  let res;
  // #333: each target worker can take the whole stop backstop, sequentially.
  let targets = 1;
  try { const snap = await fetchSupervisorWorkers(); targets = countRemoveTargets(target, snap?.workers); } catch { /* fall back to one */ }
  try {
    res = await supervisorRequest(request, { responseTimeoutMs: mutationResponseTimeoutMs(targets) });
  } catch (err) {
    logger.warn(`No reply from the supervisor yet (${err?.message || err}); the removal may still complete — check \`c8ctl nano supervisor status\`.`);
    process.exit(1);
  }
  if (!res.ok) { logger.error(res.error); process.exit(1); }
  if (res.removed.length === 0) { logger.warn(`No worker matched "${target}".`); return; }
  if (request.force) { logger.info(`Removed worker(s): ${res.removed.join(', ')} (aborted in-flight work).`); return; }
  logger.info(`Draining worker(s): ${res.removed.join(', ')} — finishing in-flight jobs before exit.`);
  if (flags?.wait === false || coerceBool(flags?.['no-wait'], false)) return;
  const ok = await waitForWorkersDrained(res.removed, logger, { label: `worker(s) ${res.removed.join(', ')}` });
  if (!ok) { logger.error('Supervisor became unreachable while draining — check `nano supervisor status`.'); process.exit(1); }
}

export async function supervisorRestartCmd(req) {
  const logger = getLogger();
  const target = req.positional[1];
  if (!target) { logger.error('Usage: c8ctl nano supervisor restart <id|profile|all>'); process.exit(1); }
  if (!await liveSupervisor()) { logger.error('Supervisor is not running.'); process.exit(1); }
  // #810: like remove, each target worker can take the whole stop backstop, sequentially.
  let targets = 1;
  try { const snap = await fetchSupervisorWorkers(); targets = countRemoveTargets(target, snap?.workers); } catch { /* fall back to one */ }
  let res;
  try {
    res = await supervisorRequest({ op: 'restart', target }, { responseTimeoutMs: mutationResponseTimeoutMs(targets) });
  } catch (err) {
    logger.warn(`No reply from the supervisor yet (${err?.message || err}); the restart may still complete — check \`c8ctl nano supervisor status\`.`);
    process.exit(1);
  }
  if (res.ok && res.restarted.length > 0) logger.info(`Restarted worker(s): ${res.restarted.join(', ')}.`);
  else if (res.ok) { logger.warn(`No worker matched "${target}".`); }
  else { logger.error(res.error); process.exit(1); }
}

/**
 * Stream a rolling hot reload of the fleet and log its progress. Shared by
 * `supervisor reload` and `workforce reload`. Sends `req` (a `reload` op with a
 * `target` token or a `targets` array) and resolves with the outcome that ended
 * the stream ('reloaded' | 'detached' | 'closed' | 'unreachable'). Ctrl-C
 * DETACHES the client — the daemon keeps reloading in the background.
 */
// `onDetach(fn)`, when given, replaces the process SIGINT hook: the caller (the
// attach console, whose readline owns Ctrl-C) calls `fn` to stop waiting.
export async function streamSupervisorReload(socketPath, req, logger, { label = 'fleet', onDetach = null } = {}) {
  return await new Promise((resolve) => {
    let sock = null;
    let buf = '';
    let done = false;
    let onSigint = null;
    const cleanup = () => {
      if (onSigint) { try { process.removeListener('SIGINT', onSigint); } catch { /* ignore */ } }
      try { if (sock) sock.end(); } catch { /* ignore */ }
    };
    const finish = (result) => { if (done) return; done = true; cleanup(); resolve(result); };
    // Detach is honored from the start: a detach that lands while the connect is
    // still pending is remembered and applied once the request has been written,
    // so the roll still starts and continues in the background.
    let sent = false;
    let detachPending = false;
    const detach = () => {
      if (done) return;
      if (!sent) { detachPending = true; return; }
      logger.info('Detached — supervisor keeps reloading in the background. Rerun `nano supervisor status` to check progress.');
      finish('detached');
    };
    if (onDetach) onDetach(detach);
    else { onSigint = detach; process.on('SIGINT', onSigint); }

    supervisorConnect(socketPath).then((s) => {
      if (done) { try { s.end(); } catch { /* ignore */ } return; }
      sock = s;
      sock.setEncoding('utf8');

      sock.on('data', (chunk) => {
        buf += chunk;
        const { frames, rest } = decodeFrames(buf);
        buf = rest;
        for (const frame of frames) {
          if (!frame) continue;
          // Handle the terminal `reloaded` frame BEFORE the generic `ok:false`
          // request-error guard: `runReload` emits a partial failure as a
          // terminal `{ type:'reloaded', final:true, ok:false, reloaded, skipped }`
          // frame, so the bare `ok === false` guard would swallow it as a generic
          // "reload failed" and hide which workers reloaded/skipped (#253 review).
          // We still exit non-zero for `ok:false` so automation sees the partial.
          // Match ONLY `type:'reloaded'`, never a bare `frame.final`: generic
          // terminal error frames (e.g. `{ok:false, error:'a reload is already in
          // progress', final:true}`) are also `final` but carry no reloaded/skipped
          // lists, so this branch would print "No workers were reloaded" and hide
          // `frame.error` — they must fall through to the `ok === false` guard below.
          if (frame.type === 'reloaded') {
            const reloaded = Array.isArray(frame.reloaded) ? frame.reloaded : [];
            const skipped = Array.isArray(frame.skipped) ? frame.skipped : [];
            if (reloaded.length > 0) logger.info(`Reloaded ${reloaded.length} worker(s): ${reloaded.join(', ')}.`);
            else logger.warn('No workers were reloaded.');
            if (skipped.length > 0) logger.warn(`Skipped (gone/changed, or roll aborted after a failed reload): ${skipped.join(', ')}.`);
            for (const f of Array.isArray(frame.failed) ? frame.failed : []) { if (f && f.id) logger.warn(`  ${f.id}: ${f.reason || 'reload failed'} — its old worker was kept serving.`); }
            finish(frame.ok === false ? 'error' : 'reloaded');
            return;
          }
          if (frame.ok === false) { logger.error(frame.error || 'reload failed'); finish('error'); return; }
          if (frame.type === 'reloading') {
            const n = Array.isArray(frame.targets) ? frame.targets.length : 0;
            logger.info(`Reloading ${n} worker(s) in ${label}: surge-then-drain — each new-code replacement must be polling before its old worker drains; idle workers swap at once, busy ones drain in parallel. Press Ctrl-C to detach.`);
          } else if (frame.event === 'worker-reload' && frame.id) {
            logger.info(`  reloaded "${frame.id}" (adopted new code).`);
          }
        }
      });
      sock.on('error', () => finish('closed'));
      sock.on('close', () => finish('closed'));
      sock.write(encodeFrame(req), () => {
        sent = true;
        if (detachPending) detach();
      });
    }).catch(() => finish('unreachable'));
  });
}

/**
 * Hot-adopt new plugin code into the running fleet with zero downtime: roll
 * through the target workers, gracefully draining (finish in-flight jobs) and
 * respawning each so the new child re-reads the updated `c8ctl-plugin.js` from
 * disk. Defaults to the whole fleet. Note this adopts new WORKER code only;
 * the supervisor daemon itself is rolled separately, without stopping the
 * fleet, by `supervisor upgrade` (issue #309).
 */
export async function supervisorReloadCmd(req, flags) {
  const logger = getLogger();
  // Default to the whole fleet: "adopt new code" naturally means every worker.
  const target = req.positional[1] || 'all';
  const running = await liveSupervisor();
  if (!running) { logger.error('Supervisor is not running.'); process.exit(1); }
  const socketPath = running.socket || getSupervisorSocketPath();
  const outcome = await streamSupervisorReload(socketPath, { op: 'reload', target, ...(flags?.surge != null && flags.surge !== '' ? { surge: String(flags.surge) } : {}) }, logger, { label: 'the fleet' });
  if (outcome === 'unreachable') { logger.error('Could not reach the supervisor control socket to reload it.'); process.exit(1); }
  if (outcome === 'closed') { logger.error('The supervisor closed the connection before the reload finished (daemon crash or concurrent stop?) — the roll may be incomplete. Rerun `nano supervisor status` to check the fleet.'); process.exit(1); }
  if (outcome === 'error') process.exit(1);
}

/**
 * Rolling hot-upgrade of the supervisor DAEMON process (issue #309) — the
 * daemon-level counterpart of `supervisor reload` (which rolls only workers).
 * The daemon keeps the module graph it imported at start, so adopting new
 * SUPERVISOR-side code used to require `supervisor stop && start` — a fleet
 * outage (or, with --force, killed in-flight jobs). This command swaps the
 * parent process instead:
 *
 *   1. spawn a SUCCESSOR daemon (NANO_SUPERVISOR_UPGRADE=1) running — detached
 *      when no service is installed; via the service anchor when one is, so
 *      the successor stays under launchd/systemd (issue #361) —
 *      the on-disk — post-`nano update` — plugin code;
 *   2. the successor asks the old daemon to QUIESCE (`prepare-upgrade`: accept
 *      loop closed, mutations refused), then binds the canonical control
 *      socket and ADOPTS the old daemon's workers from the persisted state
 *      (pid-polled; the workers are never signaled, so in-flight jobs run
 *      undisturbed);
 *   3. the successor then finishes the swap itself: it writes each worker's
 *      `<activityFile>.upgrade` sidecar, SIGUSR2s the workers to retarget their
 *      parent-death watchdogs at it, waits (bounded) for the `watchdogPid`
 *      acks, and SIGUSR1s the old daemon — which persists a final snapshot and
 *      exits 0 WITHOUT touching the workers.
 *
 * Workers never die mid-job; only the parent is swapped. A successor that
 * cannot reach a quiesced old daemon exits 1 and leaves the fleet untouched.
 * This client just spawns the successor and waits for the swap to land; Ctrl-C
 * detaches — the handoff completes in the background.
 */
export async function supervisorUpgradeCmd() {
  const outcome = await runSupervisorUpgrade({ logger: getLogger() });
  if (outcome === 'error') process.exit(1);
}

/**
 * The daemon upgrade behind `supervisor upgrade` and the attach console's
 * `upgrade` command. Logs through `logger` and returns an outcome instead of
 * exiting, so the console can keep running (and reattach to the successor):
 * 'upgraded' (the successor serves the socket and the old daemon is gone),
 * 'detached' (`detached()` turned true; the handoff completes in the
 * background) or 'error' (already logged). Without `detached`, Ctrl-C (SIGINT)
 * detaches, as the CLI always did. `onSuccessor(pid)` reports the successor's
 * pid, for a caller that keeps following the handoff after a detach.
 */
export async function runSupervisorUpgrade({ logger, detached: isDetached = null, onSuccessor = () => {} }) {
  if (osPlatform() === 'win32') {
    logger.error('supervisor upgrade is not supported on Windows (its worker watchdog retarget relies on SIGUSR2, which Windows cannot deliver) — use `supervisor stop` + `start` to adopt new supervisor code.');
    return 'error';
  }
  const running = await liveSupervisor();
  if (!running) { logger.error('Supervisor is not running.'); return 'error'; }
  const socketPath = running.socket || getSupervisorSocketPath();
  const oldPid = running.pid;
  const fromVersion = running.version || null;
  const toVersion = (() => { try { return pluginPackage().version; } catch { return null; } })();

  // 1. Spawn the successor. NANO_SUPERVISOR_UPGRADE=1 puts its boot into
  //    upgrade mode (quiesce handshake → bind → adopt → drive the handoff). We
  //    deliberately do NOT clear the state file first — the successor reads the
  //    old daemon's worker list from it. Ctrl-C detaches the waiter below; the
  //    successor is detached and completes the swap regardless.
  // #361: with a service installed, the successor must start UNDER it (the
  // service anchor spawns it), or the daemon would leave launchd/systemd
  // supervision. Decide before spawning anything.
  const plat = osPlatform();
  const installed = (() => { try { return supervisorServiceInstalled(plat); } catch { return false; } })();
  // #688: migrate a ProcessType=Background plist to Standard (applies on the next re-bootstrap).
  if (installed && plat === 'darwin') {
    try {
      if (migrateLaunchAgentProcessType().migrated) logger.info(`Rewrote the LaunchAgent plist ProcessType Background → Standard; the running job keeps background QoS until re-bootstrapped: ${LAUNCHD_QOS_RESTART_HINT}.`);
    } catch (err) { logger.warn(`Could not migrate the LaunchAgent ProcessType: ${err?.message || err}`); }
  }
  const usesAnchor = installed && installedServiceUsesAnchor(plat);
  const anchor = installed ? readSupervisorServiceAnchor() : null;
  const handover = chooseUpgradeHandover({ installed, usesAnchor, anchor, runningPid: oldPid });
  if (handover === 'refuse') {
    logger.error(upgradeRefusalMessage({ usesAnchor, platform: plat }));
    return 'error';
  }
  const logFile = supervisorDaemonLogFile();
  let successorPid;
  if (handover === 'service') {
    try { process.kill(anchor.pid, 'SIGUSR2'); }
    catch (err) { logger.error(`Could not signal the supervisor service anchor (pid ${anchor.pid}): ${err?.message || err}`); return 'error'; }
    const until = Date.now() + SUPERVISOR_ANCHOR_SPAWN_TIMEOUT_MS;
    while (Date.now() < until) {
      const a = readSupervisorServiceAnchor();
      if (a && typeof a.child === 'number' && a.child !== oldPid && isPidAlive(a.child)) { successorPid = a.child; break; }
      await new Promise((r) => setTimeout(r, 100));
    }
    if (!successorPid) { logger.error(`The supervisor service did not start a successor daemon in time — the old daemon (pid ${oldPid}) still owns the fleet. See ${logFile}.`); return 'error'; }
    logger.info(`Upgrading the supervisor daemon (pid ${oldPid}${fromVersion ? `, v${fromVersion}` : ''}) → successor pid ${successorPid}${toVersion ? ` (v${toVersion})` : ''}, started under the installed service. Workers keep serving; only the daemon process is swapped. Press Ctrl-C to detach.`);
  } else {
    const { exec, entry } = c8ctlInvocation();
    mkdirSync(getSupervisorLogDir(), { recursive: true });
    let fd;
    try { fd = openSync(logFile, 'a'); } catch { fd = 'ignore'; }
    let child;
    try {
      child = spawn(exec, [entry, 'nano', 'supervisor', '__daemon'], {
        env: { ...process.env, NANO_SUPERVISOR_UPGRADE: '1' },
        detached: true,
        stdio: ['ignore', fd, fd],
      });
    } catch (err) {
      if (typeof fd === 'number') { try { closeSync(fd); } catch { /* ignore */ } }
      logger.error(`Failed to spawn the successor supervisor daemon: ${err?.message || err}`);
      return 'error';
    }
    // A spawn failure (ENOENT/EACCES) is emitted asynchronously as 'error'; without a
    // listener it would crash the attached console/CLI. The missing pid below reports it.
    child.on('error', () => {});
    child.unref();
    if (typeof fd === 'number') { try { closeSync(fd); } catch { /* ignore */ } }
    if (typeof child.pid !== 'number') { logger.error('Failed to spawn the successor supervisor daemon.'); return 'error'; }
    successorPid = child.pid;
    logger.info(`Upgrading the supervisor daemon (pid ${oldPid}${fromVersion ? `, v${fromVersion}` : ''}) → successor pid ${successorPid}${toVersion ? ` (v${toVersion})` : ''}. Workers keep serving; only the parent process is swapped. Press Ctrl-C to detach.`);
  }

  onSuccessor(successorPid);

  // 2. Wait for the swap to land: the successor takes the socket (status names
  //    its pid) and the old daemon exits (released by the successor's SIGUSR1
  //    once the workers' watchdogs are retargeted). Ctrl-C detaches — the
  //    handoff completes in the background.
  let sigint = false;
  const onSigint = () => { sigint = true; };
  if (!isDetached) process.on('SIGINT', onSigint);
  const detachedNow = () => sigint || (isDetached ? !!isDetached() : false);
  // #342 review: re-arm on the successor's recorded quiesce progress, so a
  // sequence of admitted busy-worker stops longer than one budget still waits.
  const progressFile = getSupervisorUpgradeProgressFile();
  const deadline = createQuiesceDeadline({ budgetMs: supervisorUpgradeCliWaitBudgetMs() });
  let lastProgressAt = Date.now();
  let leftRunning = false;
  try {
    for (;;) {
      lastProgressAt = trackQuiesceProgress(deadline, readQuiesceProgress(progressFile), successorPid, lastProgressAt);
      if (detachedNow()) {
        leftRunning = true;
        logger.info('Detached — the daemon upgrade completes in the background. Rerun `nano supervisor status` to confirm.');
        return 'detached';
      }
      if (!isPidAlive(successorPid)) {
        logger.error(`The successor daemon (pid ${successorPid}) died during the upgrade — the old daemon (pid ${oldPid}) may still be in place. See ${logFile}.`);
        return 'error';
      }
      let successorServing = false;
      try {
        const res = await supervisorRequest({ op: 'status' }, { socketPath, timeoutMs: 500, responseTimeoutMs: SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS });
        successorServing = !!(res && res.ok && res.daemon && res.daemon.pid === successorPid);
      } catch { /* socket mid-handoff — retry */ }
      const oldGone = !isPidAlive(oldPid);
      if (successorServing && oldGone) {
        logger.info(`Supervisor daemon upgraded${fromVersion || toVersion ? ` (${fromVersion ?? '?'} → ${toVersion ?? '?'})` : ''} — successor pid ${successorPid} owns the fleet; no worker was stopped.`);
        return 'upgraded';
      }
      if (deadline.expired()) {
        if (!successorServing) logger.warn(`The successor daemon (pid ${successorPid}) did not take the control socket in time — the old daemon (pid ${oldPid}) may still own the fleet. Check \`nano supervisor status\` and ${logFile}.`);
        else logger.warn(`The old daemon (pid ${oldPid}) has not exited yet — the watchdog handoff is still completing. Check \`nano supervisor status\` in a moment.`);
        return 'error';
      }
      await new Promise((r) => setTimeout(r, 150));
    }
  } finally {
    try { process.removeListener('SIGINT', onSigint); } catch { /* ignore */ }
    // After a detach the handoff still records progress; the successor removes the marker.
    if (!leftRunning) clearQuiesceProgress(progressFile);
  }
}

/**
 * Re-read every supervised worker's cached gh auth token WITHOUT draining
 * in-flight jobs (issue #293). The daemon signals each worker (SIGUSR1); the
 * worker re-reads `gh auth token` NON-DESTRUCTIVELY (a forced async re-read that
 * swaps the cache atomically when the new value lands — the still-valid old
 * token is served meanwhile, never dropped), and logs the new fingerprint/
 * scopes. Use after a `gh auth login`/`refresh` so the fleet picks up the fresh
 * credential immediately instead of waiting for the TTL refresh or a restart.
 */
export async function supervisorReloadCredentialsCmd(req) {
  const logger = getLogger();
  const target = req.positional[1] || 'all';
  const running = await liveSupervisor();
  if (!running) { logger.error('Supervisor is not running.'); process.exit(1); }
  const socketPath = running.socket || getSupervisorSocketPath();
  let res;
  try {
    res = await supervisorRequest({ op: 'reload-credentials', target }, { socketPath });
  } catch (err) {
    logger.error(`Could not reach the supervisor control socket to reload credentials: ${err?.message || err}`);
    process.exit(1);
  }
  // A structured credentials-reloaded result carries `signaled`/`failed` arrays
  // even on a PARTIAL failure (daemon returns `ok:false` with no `error` when
  // some workers were down). Report those lists BEFORE the generic failure guard
  // — exactly as the rolling-reload client does — so an operator can see which
  // workers picked up the new token and which are down, instead of a bare
  // "reload-credentials failed". The generic guard then only catches a truly
  // unstructured failure (unreachable socket, the Windows refusal with `error`).
  if (!res) { logger.error('reload-credentials failed'); process.exit(1); }
  const hasStructured = Array.isArray(res.signaled) || Array.isArray(res.failed);
  if (res.ok === false && !hasStructured) { logger.error(res.error || 'reload-credentials failed'); process.exit(1); }
  const signaled = Array.isArray(res.signaled) ? res.signaled : [];
  const failed = Array.isArray(res.failed) ? res.failed : [];
  if (signaled.length > 0) logger.info(`Told ${signaled.length} worker(s) to re-read their gh auth token: ${signaled.join(', ')}. Each re-reads \`gh auth token\` (non-destructively — the still-valid old token is served until the new one lands) and logs the new fingerprint/scopes.`);
  else logger.warn('No running workers matched — nothing to reload.');
  if (failed.length > 0) { logger.error(`Could not signal: ${failed.join(', ')} (down or gone).`); process.exit(1); }
}

/**
 * Count the in-flight jobs across a fleet snapshot (array of
 * `summarizeSupervisorWorker` results) — the number an operator is waiting on
 * when draining.
 */
export function countSupervisorInFlight(workers) {
  let n = 0;
  for (const w of workers || []) {
    // #254: a settlement-pending ghost is no longer running here (its worker
    // released it), so it must not inflate the in-flight count an operator drains.
    if (w && w.activity && Array.isArray(w.activity.jobs)) n += w.activity.jobs.filter((j) => !j.settlementPending).length;
    // #347: jobs still running on retiring (old-code) children after a surge
    // reload are in flight too (their keys are already settlement-filtered).
    if (w && Array.isArray(w.retiring)) {
      for (const r of w.retiring) if (r && Array.isArray(r.jobs)) n += r.jobs.length;
    }
  }
  return n;
}

/**
 * Stop the supervisor. By default (issue #202) this GRACEFULLY DRAINS: the
 * daemon quiesces its workers (they stop leasing new jobs, finish the ones in
 * flight, and exit), streaming the shrinking in-flight count to this client the
 * whole time. Ctrl-C DETACHES — the daemon keeps draining in the background.
 * `force` hard-aborts instead: each worker's harness is killed and its job is
 * yielded for immediate retry. A `force` request also escalates a drain that is
 * already in progress.
 */
export async function supervisorStopCmd(force = false, { keepFleet = false } = {}) {
  const logger = getLogger();
  const running = await liveSupervisor();
  if (!running) {
    // #351: an explicit stop clears the desired fleet even when the daemon is
    // already down (e.g. it crashed), so the next start comes up empty.
    if (!keepFleet) clearFleetState();
    if (readSupervisorState()) { clearSupervisorState(); logger.info('Cleared stale supervisor state.'); }
    else logger.warn('Supervisor is not running — nothing to stop.');
    return;
  }
  const socketPath = running.socket || getSupervisorSocketPath();
  const daemonPid = running.pid;

  // Stream drain/stop progress. Resolves with the outcome that ended the stream.
  const outcome = await new Promise((resolve) => {
    let sock = null;
    let buf = '';
    let done = false;
    let lastCount = null;
    let onSigint = null;
    const cleanup = () => {
      if (onSigint) { try { process.removeListener('SIGINT', onSigint); } catch { /* ignore */ } }
      try { if (sock) sock.end(); } catch { /* ignore */ }
    };
    const finish = (result) => { if (done) return; done = true; cleanup(); resolve(result); };

    supervisorConnect(socketPath).then((s) => {
      sock = s;
      sock.setEncoding('utf8');
      // Ctrl-C detaches the client only — the daemon keeps draining. (Force
      // stops don't wait on the operator, so a Ctrl-C there just stops watching.)
      onSigint = () => {
        if (force) {
          logger.info('Detached — supervisor is aborting in the background.');
        } else {
          logger.info('Detached — supervisor keeps draining in the background. Rerun `nano supervisor stop` to watch again, or `nano supervisor stop --force` to abort in-flight work.');
        }
        finish('detached');
      };
      process.on('SIGINT', onSigint);

      sock.on('data', (chunk) => {
        buf += chunk;
        const { frames, rest } = decodeFrames(buf);
        buf = rest;
        for (const frame of frames) {
          // #309 review: an ok:false terminal frame is a REFUSAL, not a stop —
          // the daemon rejected the op (a daemon upgrade owns the fleet; the
          // successor holds the socket now). Treating it as a successful stop
          // would wait indefinitely for the wrong pid and, with --force,
          // SIGKILL the quiesced predecessor's process group — including the
          // workers the successor adopted — then erase the successor's state.
          if (frame && frame.ok === false) {
            finish({ error: String(frame.error || 'the supervisor refused the stop request') });
          } else if (frame && frame.type === 'stopping') {
            logger.info('Aborting in-flight work — killing harnesses and yielding jobs for retry...');
          } else if (frame && frame.event === 'draining-escalated') {
            logger.info('Escalating to --force — aborting in-flight work...');
          } else if (frame && (frame.type === 'status' || frame.event === 'draining')) {
            const n = countSupervisorInFlight(frame.workers);
            if (!force && n !== lastCount) {
              lastCount = n;
              if (n > 0) logger.info(`Draining — waiting on ${n} in-flight job(s) to finish. Press Ctrl-C to detach, or rerun with --force to abort.`);
              else logger.info('No jobs in flight — stopping.');
            }
          } else if (frame && frame.event === 'daemon-stop') {
            finish('stopped');
          } else if (frame && (frame.type === 'stopped' || frame.final)) {
            finish('stopped');
          }
        }
      });
      sock.on('error', () => finish('closed'));
      sock.on('close', () => finish('closed'));
      sock.write(encodeFrame({ op: 'stop', force: !!force, ...(keepFleet ? { keepFleet: true } : {}) }));
    }).catch(() => finish('unreachable'));
  });

  if (outcome === 'detached') return;

  // A refused stop (ok:false) is an ERROR outcome: surface it and exit before
  // any pid wait, force escalation, or state cleanup — the daemon that refused
  // (e.g. a quiesced predecessor mid-upgrade) is not ours to reap, and the
  // state file now names the successor that owns the fleet.
  if (outcome && typeof outcome === 'object' && outcome.error) {
    logger.error(`Supervisor stop refused: ${outcome.error}`);
    process.exit(1);
  }

  if (outcome === 'unreachable') {
    if (force) {
      // Socket unreachable — fall back to signalling the daemon pid directly.
      // A SIGTERM keeps fleet.json (#351), so clear it here for the explicit stop.
      if (!keepFleet) clearFleetState();
      try { process.kill(daemonPid, 'SIGTERM'); } catch { /* already gone */ }
    } else {
      logger.warn('Could not reach the supervisor control socket to drain it. Rerun with --force to abort, or stop it manually.');
      return;
    }
  }

  // Wait for the daemon process itself to exit. A drain waits INDEFINITELY (the
  // operator opted to wait); a force stop applies the grace window + a SIGKILL
  // backstop so a wedged daemon/worker group can't linger. The window must cover
  // the daemon's own worker force-stop grace (#296), or the SIGKILL below reaps the
  // group while a worker is still promoting its durable recovery ref (#295).
  // #309 review: if the daemon we asked is mid-upgrade (quiesced), the pid we
  // captured is the PREDECESSOR's — it exits on the successor's handover, not on
  // our refused/naive stop. Say so, and never SIGKILL its process group (the
  // successor's adopted workers share it) or clear the successor's state.
  if (running.upgrade && typeof running.upgrade === 'object') {
    const successorPid = Number(running.upgrade.successorPid);
    logger.warn(`The supervisor is mid-upgrade (handing the fleet to successor pid ${Number.isInteger(successorPid) && successorPid > 0 ? successorPid : 'unknown'}) — stop the successor instead; this daemon exits when the handoff completes.`);
    return;
  }
  if (force) {
    const deadline = Date.now() + FORCE_STOP_DAEMON_GRACE_MS;
    while (Date.now() < deadline) {
      if (!isPidAlive(daemonPid)) break;
      await new Promise((r) => setTimeout(r, 150));
    }
    if (isPidAlive(daemonPid)) {
      logger.warn(`Supervisor (pid ${daemonPid}) did not stop gracefully — sending SIGKILL.`);
      let killedGroup = false;
      if (osPlatform() !== 'win32') {
        try { process.kill(-daemonPid, 'SIGKILL'); killedGroup = true; } catch { /* fall back below */ }
      }
      if (!killedGroup) { try { process.kill(daemonPid, 'SIGKILL'); } catch { /* ignore */ } }
      clearSupervisorState();
    }
    // #351: the SIGTERM fallback lets the daemon's shutdown() re-snapshot the
    // fleet; once it is gone, clear again so an explicit stop stays explicit.
    if (outcome === 'unreachable' && !keepFleet && !isPidAlive(daemonPid)) await clearFleetAfterDaemonExit(daemonPid, { timeoutMs: 0 });
  } else {
    while (isPidAlive(daemonPid)) {
      await new Promise((r) => setTimeout(r, 150));
    }
  }
  logger.info('Supervisor stopped.');
}

export function supervisorLogsCmd(req) {
  const logger = getLogger();
  const id = req.positional[1];
  const file = id ? supervisorWorkerLogFile(id) : supervisorDaemonLogFile();
  if (!existsSync(file)) {
    logger.error(`No log file at ${file}.${id ? ` (unknown worker "${id}"?)` : ''}`);
    process.exit(1);
  }
  const follow = Boolean(req.follow);
  const tailArgs = follow ? ['-n', '200', '-F', file] : ['-n', '200', file];
  const proc = spawn('tail', tailArgs, { stdio: ['ignore', 'inherit', 'inherit'] });
  proc.on('error', () => {
    // tail unavailable (e.g. Windows): print the tail ourselves, no follow.
    if (follow) logger.warn('`--follow` is not supported without `tail` on this platform; printing the current tail only.');
    try {
      const lines = readFileSync(file, 'utf-8').split('\n');
      logger.output(lines.slice(-200).join('\n'));
    } catch (err) { logger.error(`Could not read ${file}: ${err.message}`); }
  });
}

/** The attach console's `help` text, one line per entry. */
export const SUPERVISOR_CONSOLE_HELP = [
  'Commands: status | add <profile> [--name <worker>] [--instances <n>] [work flags] |',
  '          remove <id|profile|all> [--force] (drains by default) | restart <id|profile|all> |',
  '          reload [id|profile|all] [--surge <n>] (roll workers onto new code) |',
  '          upgrade (swap the supervisor daemon onto new code; workers keep running; alias: reload --daemon) |',
  '          reload-credentials [id|profile|all] | logs [id] | detach | stop | help',
  'Ctrl-C detaches from a running reload or upgrade (it completes in the background).',
];

/**
 * Parse one attach-console line into an action (pure, so the console's grammar
 * is testable without a daemon). Returns `{ cmd: '' }` for a blank line,
 * `{ error }` for a usage error, `{ cmd: 'unknown', name }` for an unknown
 * command, else `{ cmd, ... }` with the command's arguments.
 */
export function parseSupervisorConsoleCommand(line) {
  const parts = String(line).trim().split(/\s+/).filter(Boolean);
  const cmd = (parts.shift() || '').toLowerCase();
  switch (cmd) {
    case '': return { cmd: '' };
    case 'help': case '?': return { cmd: 'help' };
    case 'status': return { cmd: 'status' };
    case 'reload-credentials': return { cmd: 'reload-credentials', target: parts.shift() || 'all' };
    case 'add': {
      const profile = parts.shift();
      if (!profile) return { error: 'usage: add <profile> [--name <worker>] [--instances <n>] [work flags]' };
      const { name, rest } = extractNameFlag(parts);
      const { count, rest: workArgs, error } = extractInstancesFlag(rest);
      if (error) return { error };
      if (name && count > 1) return { error: '--name cannot be combined with --instances > 1; omit --name to auto-name them.' };
      return { cmd: 'add', profile, name, count, workArgs };
    }
    case 'remove': case 'rm': {
      const { target, force } = parseConsoleRemoveArgs(parts);
      if (!target) return { error: 'usage: remove <id|profile|all> [--force]  (drains by default)' };
      return { cmd: 'remove', target, force };
    }
    case 'restart': {
      const target = parts.shift();
      if (!target) return { error: 'usage: restart <id|profile|all>' };
      return { cmd: 'restart', target };
    }
    case 'reload': {
      let target = null;
      let surge = null;
      let daemon = false;
      for (let i = 0; i < parts.length; i++) {
        const a = parts[i];
        if (a === '--daemon') daemon = true;
        else if (a === '--surge' || a.startsWith('--surge=')) {
          const v = a === '--surge' ? parts[++i] : a.slice('--surge='.length);
          // Validate here: a bad value (or a swallowed flag like `--surge --daemon`)
          // must never silently fall back to the default surge and roll workers.
          if (v == null || v === '' || v.startsWith('--') || parseReloadSurge(v, null) == null) return { error: 'reload: --surge needs a positive integer, 0 or all — usage: reload [id|profile|all] [--surge <n>]' };
          surge = v;
        } else if (a.startsWith('--')) return { error: `reload: unknown flag ${a} — usage: reload [id|profile|all] [--surge <n>] | reload --daemon` };
        else if (target == null) target = a;
        else return { error: 'usage: reload [id|profile|all] [--surge <n>]' };
      }
      if (daemon) {
        if (target != null || surge != null) return { error: 'reload --daemon swaps the whole daemon; it takes no target or --surge' };
        return { cmd: 'upgrade' };
      }
      return { cmd: 'reload', target: target || 'all', surge };
    }
    case 'upgrade':
      if (parts.length) return { error: 'usage: upgrade  (no arguments: swaps the supervisor daemon onto the on-disk code)' };
      return { cmd: 'upgrade' };
    case 'logs': case 'log': return { cmd: 'logs', id: parts[0] || null };
    case 'detach': case 'quit': case 'exit': return { cmd: 'detach' };
    case 'stop': return { cmd: 'stop' };
    default: return { cmd: 'unknown', name: cmd };
  }
}

/**
 * Interactive attach console. Streams live events from the daemon and accepts
 * line commands (see SUPERVISOR_CONSOLE_HELP). `detach` (or Ctrl-D)
 * disconnects but leaves the daemon running; `stop` tears the fleet down.
 * `reload` rolls workers onto new code and `upgrade` swaps the daemon itself,
 * after which the console reattaches to the successor. `io` replaces
 * stdin/stdout (tests).
 */
/**
 * Console commands that talk to the daemon over the control socket. These are
 * refused while an upgrade handoff has the socket down (PR #409 review).
 */
export const SUPERVISOR_CONSOLE_DAEMON_CMDS = new Set(['status', 'reload-credentials', 'add', 'remove', 'restart', 'reload', 'upgrade', 'stop']);
export function consoleCommandNeedsDaemon(cmd) {
  return SUPERVISOR_CONSOLE_DAEMON_CMDS.has(cmd);
}

export async function attachSupervisorConsole(state, io = {}) {
  const logger = getLogger();
  const input = io.input || process.stdin;
  const outStream = io.output || process.stdout;
  const socketPathOf = (st) => st?.socket || getSupervisorSocketPath();
  let socketPath = socketPathOf(state);
  let sock;
  try {
    sock = await supervisorConnect(socketPath);
  } catch (err) {
    logger.error(`Could not attach to supervisor: ${err.message}`);
    process.exit(1);
  }

  // The pinned in-place block needs cursor addressing; on a non-TTY / dumb
  // terminal we fall back to the classic append-and-scroll behavior.
  const isTty = !!outStream.isTTY && process.env.TERM !== 'dumb';

  let rl = null;
  const termCols = () => (Number.isFinite(outStream.columns) ? outStream.columns : 80);
  const view = createSupervisorLiveView({
    stream: outStream,
    isTty,
    columns: termCols,
    refreshPrompt: () => { if (rl) { try { rl.prompt(true); } catch { /* ignore */ } } },
    promptText: () => { try { return rl ? rl.getPrompt() : ''; } catch { return ''; } },
  });
  // All scrolling output (intro, events, command replies) goes ABOVE the block.
  const out = (s) => view.write(s);
  // Long operations (reload, upgrade) log through this, into the console.
  const consoleLogger = {
    info: (s) => out(`• ${s}`),
    warn: (s) => out(`⚠ ${s}`),
    error: (s) => out(`! ${s}`),
    output: (s) => out(s),
  };

  out('Attached to nano worker supervisor. Type "help" for commands.');
  out('Detach (leave it running) with "detach" or Ctrl-D; tear it down with "stop".');

  // Set when the session ends; also lets a socket close end it.
  let finish = () => {};
  let stopping = false;
  // The running reload/upgrade (one at a time) and its Ctrl-C detach hook.
  let busy = null;
  let detachBusy = null;
  // While the daemon is being swapped its old socket closes by design: the
  // console reattaches to the successor instead of ending.
  let upgrading = false;
  // Set once the console session has ended (detach / EOF / stop / lost
  // connection): background upgrade work must not reconnect after that.
  let sessionOver = false;

  const onFrames = (frames) => {
    for (const frame of frames) {
      if (frame.type === 'status') {
        // Mutate the pinned block in place (TTY) or append (non-TTY) — never a
        // reprinted table stacking up in the scrollback.
        view.status(frame);
      } else if (frame.type === 'event') {
        const w = frame.worker;
        if (frame.event === 'worker-start') out(`• worker ${w.id} started (pid ${w.pid}).`);
        else if (frame.event === 'worker-exit') out(`• worker ${w.id} exited (${w.lastExit}); restarting in ${formatDuration(frame.restartInMs)}.`);
        else if (frame.event === 'worker-remove') out(`• worker ${frame.id} removed.`);
        else if (frame.event === 'daemon-stop' && !upgrading) out('• supervisor stopping.');
      } else if (frame.type === 'added') {
        out(`• added worker ${frame.worker.id}.`);
      } else if (frame.type === 'removed') {
        out(`• removed: ${frame.removed.join(', ') || '(none matched)'}.`);
      } else if (frame.type === 'restarted') {
        out(`• restarted: ${frame.restarted.join(', ') || '(none matched)'}.`);
      } else if (frame.type === 'credentials-reloaded') {
        const sig = Array.isArray(frame.signaled) ? frame.signaled : [];
        const fail = Array.isArray(frame.failed) ? frame.failed : [];
        out(`• credentials reload signaled: ${sig.join(', ') || '(none matched)'}${fail.length ? ` — could not signal: ${fail.join(', ')}` : ''}.`);
      } else if (frame.ok === false) {
        out(`! ${frame.error}`);
      }
    }
    // Every frame above routes through view.status() or view.write(), each of
    // which already erases+redraws the pinned block and refreshes the prompt in
    // TTY mode — so an extra repaint here would just duplicate that work (and
    // flicker at the ~1s monitor cadence). On a non-TTY there is no block to
    // redraw, so only nudge the prompt so an async push doesn't leave the input
    // line half-rendered.
    if (!isTty && rl) { try { rl.prompt(true); } catch { /* ignore */ } }
  };

  // Wire a (re)connected control socket into the console and subscribe.
  const wire = (s) => {
    let buf = '';
    s.on('data', (chunk) => {
      buf += chunk;
      const { frames, rest } = decodeFrames(buf);
      buf = rest;
      if (frames.length) onFrames(frames);
    });
    s.on('error', () => { /* 'close' follows */ });
    s.on('close', () => {
      if (s !== sock || upgrading) return; // replaced, or reattached after the swap
      if (!stopping && !sessionOver) out('\nSupervisor connection closed.');
      finish();
    });
    s.write(encodeFrame({ op: 'attach' }));
  };
  wire(sock);

  // After an upgrade: attach to whichever daemon now owns the socket (the
  // successor, or the old one after a rollback). Bounded retries ride out the
  // socket handoff. A fixed bound is enough: the quiesce is over by now, and a
  // rollback re-opens the socket within one successor poll.
  const reattach = async () => {
    const deadline = Date.now() + 10_000;
    for (;;) {
      const st = runningSupervisor();
      socketPath = socketPathOf(st);
      if (sessionOver) return null;
      try {
        const s = await supervisorConnect(socketPath);
        if (sessionOver) { try { s.end(); } catch { /* ignore */ } return null; }
        const old = sock;
        sock = s;
        wire(s);
        try { old.end(); } catch { /* ignore */ }
        return st?.pid ?? null;
      } catch {
        if (sessionOver || Date.now() >= deadline) return null;
        await new Promise((r) => setTimeout(r, 200));
      }
    }
  };

  const runBusy = (label, fn) => {
    if (busy) { out(`! ${busy} is still running — wait for it, or press Ctrl-C to stop waiting.`); return; }
    busy = label;
    fn().catch((err) => out(`! ${label} failed: ${err?.message || err}`))
      .finally(() => { busy = null; detachBusy = null; if (rl) { try { rl.prompt(); } catch { /* ignore */ } } });
  };

  const runReload = (target, surge) => runBusy('reload', async () => {
    const req = { op: 'reload', target, ...(surge != null ? { surge: String(surge) } : {}) };
    const outcome = await streamSupervisorReload(socketPath, req, consoleLogger, {
      label: target === 'all' ? 'the fleet' : `"${target}"`,
      onDetach: (fn) => { detachBusy = fn; },
    });
    if (outcome === 'unreachable') out('! Could not reach the supervisor control socket to reload it.');
    else if (outcome === 'closed') out('! The supervisor closed the connection before the reload finished — the roll may be incomplete; type "status" to check the fleet.');
  });

  const runUpgrade = () => runBusy('upgrade', async () => {
    let detachRequested = false;
    detachBusy = () => { detachRequested = true; };
    upgrading = true;
    const oldPid = runningSupervisor()?.pid ?? null;
    let successorPid = null;
    let outcome = 'error';
    // Reattach to the daemon that now serves (successor, or the old one on a
    // failure/rollback) — unless the console session already ended.
    const settle = async () => {
      if (sessionOver) { upgrading = false; return; }
      const pid = await reattach();
      upgrading = false;
      if (sessionOver) return;
      if (pid == null) {
        out('! Could not reattach to the supervisor after the upgrade — run `c8ctl nano supervisor` to attach again.');
        finish();
      } else if (outcome === 'upgraded') out(`• Reattached to the upgraded supervisor (pid ${pid}).`);
      else out(`• Attached to supervisor pid ${pid}.`);
    };
    try {
      outcome = await runSupervisorUpgrade({ logger: consoleLogger, detached: () => detachRequested, onSuccessor: (pid) => { successorPid = pid; } });
    } finally {
      if (outcome === 'detached' && !sessionOver && oldPid != null) {
        // The user stopped waiting but the swap may still be in flight: stay
        // handoff-aware (the old socket closing is expected) until the old
        // daemon exits, the successor dies (rollback) or the handoff makes no
        // progress for a whole budget (#768), then reattach.
        void (async () => {
          await awaitDetachedHandoff({
            oldPid, successorPid, progressFile: getSupervisorUpgradeProgressFile(),
            budgetMs: supervisorUpgradeCliWaitBudgetMs(), isAlive: isPidAlive, cancelled: () => sessionOver,
          });
          await settle();
        })().catch((err) => { upgrading = false; out(`! upgrade reattach failed: ${err?.message || err}`); });
      } else {
        await settle();
      }
    }
  });

  rl = createReadline({ input, output: outStream, prompt: 'supervisor> ' });

  // Local ~5s tick: re-age the block so UPTIME / job-age advance even when the
  // fleet is quiet (the daemon's change-gated push stays silent). And reflow the
  // block on terminal resize so a narrower window re-clamps cleanly.
  let tickTimer = null;
  let onResize = null;
  if (isTty) {
    tickTimer = setInterval(() => view.repaint(), SUPERVISOR_LIVE_TICK_MS);
    if (typeof tickTimer.unref === 'function') tickTimer.unref();
    onResize = () => view.repaint();
    outStream.on('resize', onResize);
  }
  rl.prompt();

  await new Promise((resolve) => {
    let finished = false;
    finish = () => {
      if (finished) return;
      finished = true;
      sessionOver = true;
      if (tickTimer) { try { clearInterval(tickTimer); } catch { /* ignore */ } tickTimer = null; }
      if (onResize) { try { outStream.off('resize', onResize); } catch { /* ignore */ } onResize = null; }
      if (detachBusy) { try { detachBusy(); } catch { /* ignore */ } }
      try { rl.close(); } catch { /* ignore */ } try { sock.end(); } catch { /* ignore */ } resolve();
    };

    // Ctrl-C: stop waiting on a running reload/upgrade (it completes in the
    // background); otherwise say how to leave.
    rl.on('SIGINT', () => {
      if (detachBusy) { const d = detachBusy; detachBusy = null; d(); }
      else out('(type "detach" or press Ctrl-D to leave; "stop" tears the fleet down)');
      rl.prompt();
    });

    rl.on('line', (line) => {
      if (!rl) return; // the rest of a paste after "detach"
      view.inputEntered(line); // #839: Enter moved the cursor below the block
      const a = parseSupervisorConsoleCommand(line);
      if (a.error) { out(a.error); rl.prompt(); return; }
      // An upgrade handoff (even one detached with Ctrl-C) closes the attached
      // socket: refuse daemon commands until the replacement connection is wired,
      // or they are silently lost (and `stop` would close the console only).
      if (upgrading && consoleCommandNeedsDaemon(a.cmd)) {
        out(`! the supervisor upgrade handoff is still in progress — "${a.cmd}" is unavailable until the console reattaches.`);
        rl.prompt();
        return;
      }
      switch (a.cmd) {
        case '': break;
        case 'help': for (const l of SUPERVISOR_CONSOLE_HELP) out(l); break;
        case 'status': sock.write(encodeFrame({ op: 'status' })); break;
        case 'reload-credentials': sock.write(encodeFrame({ op: 'reload-credentials', target: a.target })); break;
        case 'add':
          for (let i = 0; i < a.count; i++) {
            sock.write(encodeFrame({ op: 'add', profile: a.profile, name: a.name, args: withConnectionProfileArg(a.workArgs) }));
          }
          break;
        case 'remove': sock.write(encodeFrame({ op: 'remove', target: a.target, force: a.force })); break;
        case 'restart': sock.write(encodeFrame({ op: 'restart', target: a.target })); break;
        case 'reload': runReload(a.target, a.surge); break;
        case 'upgrade': runUpgrade(); break;
        case 'logs': {
          const file = a.id ? supervisorWorkerLogFile(a.id) : supervisorDaemonLogFile();
          try {
            const lines = readFileSync(file, 'utf-8').split('\n');
            out(lines.slice(-30).join('\n'));
          } catch { out(`no log at ${file}`); }
          break;
        }
        case 'detach':
          out('Detaching — supervisor keeps running. Reattach with: c8ctl nano supervisor');
          finish();
          return;
        case 'stop':
          if (busy) { out(`! ${busy} is running — wait for it (or Ctrl-C to stop waiting) before stopping the fleet.`); break; }
          stopping = true;
          out('Stopping supervisor…');
          sock.write(encodeFrame({ op: 'stop' }));
          setTimeout(finish, 500);
          return;
        default:
          out(`unknown command "${a.name}" — type "help"`);
      }
      rl.prompt();
    });

    // Ctrl-D (EOF) detaches, leaving the daemon running — after a running
    // reload/upgrade's console wait, which detaches too.
    rl.on('close', () => {
      // Every later prompt is guarded by `if (rl)`: prompting a closed readline
      // resumes stdin on Node 22, so the detached client would never exit (#410).
      rl = null;
      if (stopping || finished) return;
      out('\nDetaching — supervisor keeps running. Reattach with: c8ctl nano supervisor');
      finish();
    });
  });
}
