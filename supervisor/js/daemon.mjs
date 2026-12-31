// The supervisor daemon process and its startup. Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { appendFileSync, chmodSync, closeSync, lstatSync, mkdirSync, openSync, rmSync } from 'node:fs';
import { createConnection, createServer } from 'node:net';
import { platform as osPlatform } from 'node:os';
import { dirname, join } from 'node:path';
import { createLogRing, resolveLogMaxBytes } from '../../supervisor-log-ring.mjs';
import { WORKER_LOG_FILE_ENV } from '../../worker-stdio.mjs';
import { createCpuAffinityBalancer, pinnedSpawnCommand } from '../../lib/cpu-affinity.mjs';
import { credentialIsolationStatus, fleetCredentialIsolation, staleAdoptedWorkerIds } from '../../gh-broker.mjs';
import { clearQuiesceProgress, createQuiesceDeadline, writeQuiesceProgress } from '../../lib/quiesce-deadline.mjs';
import { STOP_GRACE_MS, SUPERVISOR_ADOPT_POLL_MS, SUPERVISOR_DRAIN_SIGNAL, SUPERVISOR_FLEET_FILE, SUPERVISOR_RELOAD_READY_POLL_MS, SUPERVISOR_SOCKET_CHECK_MS, SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS, SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS, WORKER_FORCE_STOP_BACKSTOP_MS, advanceRetargetSignal, agentRunsWhitespaceWarning, getLogger, reloadReadyTimeoutMsFor, writeRetargetSidecar } from '../../lib/paths.mjs';
import { SUPERVISOR_RELOAD_SURGE_ENV, SUPERVISOR_UPGRADE_MARKER_WAIT_MS, activityMarkerReadyFor, awaitSnapshotCompat, drainSignalReadyFor, getSupervisorActivityDir, getSupervisorLogDir, getSupervisorSocketPath, getSupervisorStateFile, getSupervisorUpgradeProgressFile, parseReloadSurge, readWorkerActivity, reloadCredentialsReady, runSurgeRoll, stoppingWorkerEscalation, supervisorStoppingIdleMs, supervisorWorkerActivityFile, workerPredatesSignalReady } from '../../lib/supervisor-state.mjs';
import { pluginPackage, readConfig } from '../../lib/config.mjs';
import { SUPERVISOR_SECRET_FILES_ENV, encodeSecretFiles, supervisorSecretFiles } from '../../lib/supervisor-secret-files.mjs';
import { createHostMemoryReporter, reconcileHostMemoryReporter, resolveHostMemoryConfig, stripHostKeyEnv } from './host-memory.mjs';
import { SUPERVISOR_HANDOFF_RETIRE_WAIT_MS, awaitPidExit, isPidAlive } from '../../lib/process.mjs';
import { readHires, readHiresStrict } from '../../lib/hires.mjs';
import { SUPERVISOR_CONNECT_TIMEOUT_MS, SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS, decodeFrames, encodeFrame, readSupervisorState, runningSupervisor, stateFromStatus, supervisorRequest, writeSupervisorState } from '../../lib/supervisor-client.mjs';
import { NANO_EXIT_CONFIG, autoWorkerName, isValidWorkerName } from '../../lib/worker-names.mjs';
import { ghPathNotice, withGhOnPath } from './service.mjs';
import { handoverExitCode } from './service-anchor.mjs';
import { armOwnerWatchdog } from '../../lib/owner-watchdog.mjs';
import { SUPERVISOR_HEALTHY_UPTIME_MS, SUPERVISOR_MAX_FRAME_BYTES, SUPERVISOR_MONITOR_INTERVAL_MS, redactWorkArgs, summarizeSupervisorWorker, supervisorBackoffMs, supervisorStatusSignature, upgradeStatusSignature } from './status.mjs';
import { abortHandoverWithStop, applyHandoffStopRecord, c8ctlInvocation, clearFleetState, clearSupervisorPendingStop, clearSupervisorState, deliverHandoffFallbackOnce, guardHandoffStop, noteHandoffStopPersisted, readFleetState, readSupervisorPendingStop, reclaimDeadSocketPath, recordSupervisorPendingStop, sameSocketPathIdentity, setLegacyPendingStopMirrorContendedHook, setLegacyPendingStopMirrorErrorHook, setLegacyPendingStopMirrorRecoveredHook, socketPathIdentity, supervisorDaemonDescriptor, supervisorDaemonLogFile, supervisorWorkerLogFile, waitForChildExit, writeFleetState } from './state.mjs';

// --- Daemon ----------------------------------------------------------------

/**
 * The supervisor daemon body. Runs under `c8ctl nano supervisor __daemon`,
 * spawned detached by `startSupervisorDaemon`. Never returns — it runs until a
 * stop request or SIGTERM, then drains children and exits.
 *
 * Issue #309 (rolling daemon hot-upgrade): when spawned with
 * NANO_SUPERVISOR_UPGRADE=1 this process is a SUCCESSOR — the CLI launched it
 * to take over the fleet from an old daemon running stale plugin code. Before
 * binding the control socket it waits for the old daemon to quiesce (its
 * `prepare-upgrade` op stops the accept loop), then adopts the old daemon's
 * workers from the persisted state (pid-polled synthetic child handles — the
 * workers themselves are never signaled, so in-flight jobs run undisturbed)
 * and finally asks the old daemon to hand over (its `upgrade` op retargets
 * every worker's parent-death watchdog here and exits). A successor that
 * cannot reach a quiesced old daemon in time exits 1 and leaves the old fleet
 * untouched.
 */
export async function runSupervisorDaemon() {
  const startedAt = new Date().toISOString();
  // #292: a test harness that owns this daemon (C8CTL_NANO_TEST_OWNER_PID) gets
  // it reaped even if the harness is SIGKILLed. No-op without the variable.
  armOwnerWatchdog();
  // The plugin version of THIS daemon process (read from its own pluginDir), so
  // `supervisor status` reports the version actually running — which may lag the
  // querying CLI after an upgrade-without-restart. Surfaced for version-based
  // debugging.
  const daemonVersion = pluginPackage().version;
  const { exec, entry } = c8ctlInvocation();
  const socketPath = getSupervisorSocketPath();
  const daemonLogFile = supervisorDaemonLogFile();
  mkdirSync(getSupervisorLogDir(), { recursive: true });

  // Boot-time log line, available before the closure-scoped `dlog` exists (the
  // upgrade-mode quiesce handshake below runs before the workers map and its
  // helpers are initialized). Identical format.
  const dlogBoot = (msg) => {
    try { appendFileSync(daemonLogFile, `[${new Date().toISOString()}] ${msg}\n`); } catch { /* best effort */ }
  };
  { const w = agentRunsWhitespaceWarning(); if (w) dlogBoot(`warning: ${w}`); }
  setLegacyPendingStopMirrorContendedHook((succ) => dlogBoot(`legacy pending-stop mirror contended: lock held by a live holder — skipped for successor pid ${succ} (intent file stays authoritative)`));
  setLegacyPendingStopMirrorErrorHook((succ, err) => dlogBoot(`legacy pending-stop mirror failed: could not acquire the lock (${err?.code || err?.message || 'filesystem error'}) — skipped for successor pid ${succ} (intent file stays authoritative)`));
  setLegacyPendingStopMirrorRecoveredHook((succ) => dlogBoot(`legacy pending-stop mirror recovered a crashed holder's lock for successor pid ${succ}`));

  // #309: successor boot. `upgradeMode` latches once the old daemon has been
  // asked to quiesce; `predecessorPid`/`upgradeFromVersion` feed the status
  // frame's `upgrade` block so `supervisor status` shows the roll in flight
  // (`rolling <from> → <to>`), mirroring the worker-roll visibility.
  const upgradeMode = process.env.NANO_SUPERVISOR_UPGRADE === '1';
  let predecessorPid = null;
  let predecessorRepeatStopSafe = false;
  let upgradeFromVersion = null;
  let upgradeStartedMs = null;
  // #331 review: the final quiesce snapshot the successor VALIDATED before
  // binding (awaitSnapshotCompat). The adoption below reuses this inventory
  // instead of re-reading the state file unchecked.
  let validatedUpgradeSnapshot = null;
  // #367: until this successor binds the socket and installs its real signal
  // handlers, a stop (e.g. the service anchor forwarding SIGTERM to every
  // daemon child) must not kill it by signal (the anchor would read a crash)
  // nor touch the socket/state. Exit 0 untouched: the quiesced predecessor sees
  // the successor gone, rolls back and performs the stop it deferred.
  // A signal sent ONLY to this successor (e.g. directly to its pid) would never
  // reach the predecessor, which then rolls back with no deferred stop and keeps
  // the fleet running — so forward it to the live predecessor first, but ONLY
  // when the predecessor advertised `repeatStopSafe` (persistent, idempotent
  // `process.on` stop handlers), so a duplicate from the service anchor is
  // harmless. A legacy predecessor used `process.once`: a forwarded duplicate
  // would hit the default action and kill it without rollback or cleanup, so
  // it is never forwarded to (the pre-forwarding behaviour is kept).
  let bootFallbackDelivered = null;
  const bootStopHandler = (sig) => {
    const persisted = !(predecessorPid && predecessorPid !== process.pid) || recordSupervisorPendingStop({ successorPid: process.pid, signal: sig, predecessorPid });
    // #376: the intent (or its legacy mirror) could not be persisted, so a
    // rollback might not see it. Abort the handover instead of trusting it:
    // deliver the stop to the predecessor directly (see abortHandoverWithStop).
    if (!persisted && isPidAlive(predecessorPid)) {
      bootFallbackDelivered = deliverHandoffFallbackOnce(bootFallbackDelivered, false, () => abortHandoverWithStop({ predecessorPid, signal: sig, log: dlogBoot }));
    } else if (predecessorPid && predecessorPid !== process.pid && !predecessorRepeatStopSafe) {
      dlogBoot(`upgrade mode: predecessor pid ${predecessorPid} does not advertise repeat-safe stop handlers — not forwarding ${sig}`);
    } else if (predecessorPid && predecessorPid !== process.pid && isPidAlive(predecessorPid)) {
      try {
        process.kill(predecessorPid, sig);
        dlogBoot(`upgrade mode: forwarded ${sig} to predecessor pid ${predecessorPid}`);
      } catch (err) {
        dlogBoot(`upgrade mode: could not forward ${sig} to predecessor pid ${predecessorPid}: ${err?.message || err}`);
      }
    }
    dlogBoot(`upgrade mode: ${sig} before adoption — exiting untouched; the predecessor rolls back and performs the stop`);
    process.exit(0);
  };
  if (upgradeMode) {
    for (const sig of ['SIGTERM', 'SIGINT', 'SIGHUP']) process.on(sig, bootStopHandler);
  }
  // Recorded for the waiting client: the CLI, or a console detached with Ctrl-C (#768).
  const recordHandoffProgress = () => writeQuiesceProgress(getSupervisorUpgradeProgressFile(), { successorPid: process.pid });
  if (upgradeMode) {
    // #342 review: progress-based — every admitted stop the predecessor
    // finishes re-arms a full budget (see lib/quiesce-deadline.mjs).
    const quiesceDeadline = createQuiesceDeadline({ budgetMs: SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS });
    dlogBoot(`upgrade mode: waiting for the current daemon to quiesce (pid from ${getSupervisorStateFile()})`);
    for (;;) {
      const st = readSupervisorState();
      if (!st || !isPidAlive(st.pid)) {
        // No live old daemon — nothing to hand over. Serve the fleet normally
        // (there is nothing to adopt; the state file, if any, is stale).
        dlogBoot('upgrade mode: no live predecessor daemon — starting as a plain daemon');
        break;
      }
      predecessorPid = st.pid;
      predecessorRepeatStopSafe = st.repeatStopSafe === true;
      upgradeFromVersion = typeof st.version === 'string' ? st.version : null;
      // Ask the old daemon to stop accepting new control connections. An old
      // daemon that predates #309 answers `unknown op` — refuse to upgrade from
      // it rather than racing its accept loop for the socket.
      let prep = null;
      try {
        // #309 review: quiescence awaits admitted opQueue mutations (a restart
        // can take ~28s to stop its worker), and the predecessor closes its
        // listener as soon as it latches — so a retry could never reach it.
        // Keep THIS connection open for the remaining quiesce budget.
        const remainingMs = quiesceDeadline.remainingMs();
        const onFrame = (frame) => {
          if (!frame || frame.type !== 'quiesce-progress') return undefined;
          quiesceDeadline.progress();
          recordHandoffProgress();
          dlogBoot(`upgrade mode: predecessor pid ${st.pid} finished admitted work (${frame.pendingOps ?? '?'} mutation(s) still queued) — deadline re-armed`);
          return Math.max(SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS, quiesceDeadline.remainingMs());
        };
        prep = await supervisorRequest({ op: 'prepare-upgrade', pid: process.pid }, { socketPath, timeoutMs: 750, responseTimeoutMs: Math.max(SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS, remainingMs), onFrame });
      } catch { /* socket briefly unreachable — retry until the deadline */ }
      if (prep && prep.ok) {
        // #338 review: honour the quiesce budget even when the ack arrives
        // late — exiting here (before binding) makes the predecessor roll back.
        if (quiesceDeadline.expired()) {
          dlogBoot(`upgrade mode: predecessor pid ${st.pid} quiesced only after the ${SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS}ms no-progress budget — exiting so it rolls back`);
          process.exit(1);
        }
        break; // quiesced — the accept loop is closed
      }
      if (prep && prep.ok === false && /unknown op/.test(String(prep.error || ''))) {
        dlogBoot(`upgrade mode: predecessor pid ${st.pid} does not understand prepare-upgrade (too old) — refusing to upgrade`);
        process.exit(1);
      }
      // #309 review: the predecessor bound its handoff to a DIFFERENT successor
      // (a concurrent upgrade won the race). Never keep retrying — the binding
      // will never accept this pid, and two successors must not both wait to
      // adopt the same fleet. Exit and leave the bound successor to finish.
      if (prep && prep.ok === false && (prep.code === 'UPGRADE_INCOMPATIBLE_WORKERS' || prep.code === 'UPGRADE_SNAPSHOT_FAILED' || prep.code === 'UPGRADE_RETIRING_BUSY')) {
        dlogBoot(`upgrade mode: predecessor pid ${st.pid} refused the handoff: ${prep.error}`);
        process.exit(1);
      }
      if (prep && prep.ok === false && /already bound to successor pid/.test(String(prep.error || ''))) {
        dlogBoot(`upgrade mode: predecessor pid ${st.pid} is bound to a different successor — exiting so the bound successor completes the handoff`);
        process.exit(1);
      }
      if (quiesceDeadline.expired()) {
        dlogBoot(`upgrade mode: predecessor pid ${st.pid} made no quiesce progress within ${SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS}ms — leaving it in place`);
        process.exit(1);
      }
      await new Promise((r) => setTimeout(r, 150));
    }
    if (predecessorPid != null) {
      // #331 review: validate the final snapshot with THIS (successor) code —
      // the predecessor's own check may be absent (older daemon). Exiting here,
      // before binding, makes the quiesced predecessor roll back.
      // Wait BOUNDEDLY for each live worker's marker: a missing/unreadable one
      // means compatibility is unknown, and adopting on unknown could wedge the
      // retarget gate forever if the late marker turns out legacy (fail closed).
      const compat = await awaitSnapshotCompat(readSupervisorState, { onProgress: recordHandoffProgress });
      if (!compat.state) {
        // The snapshot itself never became readable — an absent/torn state file
        // is NOT an empty fleet. Refuse the handoff rather than adopt zero (or
        // unvalidated) workers and strand them when the predecessor exits.
        dlogBoot(`upgrade mode: the predecessor's final snapshot stayed unavailable for ${SUPERVISOR_UPGRADE_MARKER_WAIT_MS}ms — exiting so predecessor pid ${predecessorPid} rolls back; retry the daemon upgrade`);
        process.exit(1);
      }
      if (compat.incompatible.length > 0) {
        dlogBoot(`upgrade mode: worker(s) ${compat.incompatible.join(', ')} predate the signal-readiness handshake and cannot be handed over — exiting so predecessor pid ${predecessorPid} rolls back; run \`supervisor reload\` first, then retry the daemon upgrade`);
        process.exit(1);
      }
      if (compat.unknown.length > 0) {
        dlogBoot(`upgrade mode: worker(s) ${compat.unknown.join(', ')} published no activity marker (none appeared for ${SUPERVISOR_UPGRADE_MARKER_WAIT_MS}ms), so their signal-readiness compatibility is unknown — exiting so predecessor pid ${predecessorPid} rolls back; retry the daemon upgrade once workers are up`);
        process.exit(1);
      }
      // Reuse THIS validated snapshot for the adoption below — never re-read it
      // unchecked (a torn re-read would adopt an empty fleet and strand the
      // workers the predecessor is about to stop supervising).
      validatedUpgradeSnapshot = compat.state;
      upgradeStartedMs = Date.now();
    }
  }

  const workers = new Map();
  const attachClients = new Set();
  // #202: sockets that issued a `stop`/drain and are waiting for the daemon to
  // finish. They get a terminal `stopped` (final) frame when shutdown completes,
  // so the streaming `stop` client (which waits indefinitely) sees a clean
  // end-of-response instead of a bare socket close. A one-shot `supervisorRequest`
  // has a fixed 15s `SUPERVISOR_RESPONSE_TIMEOUT_MS` deadline, so it only observes
  // that frame when the drain completes within it; a longer drain times out
  // client-side while the daemon keeps draining in the background.
  const stopClients = new Set();
  let shuttingDown = false;
  // #202: a graceful-drain shutdown is in progress (SIGUSR2 sent to workers,
  // awaiting them to finish in-flight jobs and exit). `forcing` records that a
  // `stop --force` has escalated that drain to a hard abort. Both gate the
  // restart-on-exit path and let a second `stop --force` escalate a live drain.
  let draining = false;
  let forcing = false;
  // #309 review: `shuttingDown` is latched EARLY (in the `stop` op, before the
  // deferred shutdown() runs) to reserve shutdown ownership against a racing
  // prepare-upgrade. `shutdownStarted` is the separate "shutdown()'s body has
  // begun" guard: the deferred shutdown() must still run its body even though
  // `shuttingDown` is already true, while a SECOND stop/signal must escalate
  // (force) or return instead of re-running the body.
  let shutdownStarted = false;
  // #309: a rolling daemon upgrade owns this daemon. `upgrading` is the
  // OLD-daemon latch: set by `prepare-upgrade` (accept loop closed; mutations
  // refused) and held through the `upgrade` handoff until this process exits.
  // `quiesced` flips when the accept loop has actually closed — the successor
  // polls for it before binding the socket. `upgradeInfo` carries the roll's
  // identity ({ state, fromVersion, toVersion, successorPid, sinceEpochMs })
  // for the status frame's `upgrade` block.
  let upgrading = false;
  let quiesced = false;
  let upgradeInfo = null;
  // Hot code reload (rolling drain+respawn). A `reload` op adopts new on-disk
  // plugin code into the worker children by gracefully draining and respawning
  // them one at a time (so the fleet keeps serving). This flag rejects a second
  // concurrent reload — a single rolling pass owns the fleet until it finishes.
  let reloading = false;
  // Progress for `status.reload` while `reloading` is true. Reset when the
  // roll starts; `reloadCurrent` is the id in `reloadWorker` right now.
  let reloadTargets = [];
  let reloadDone = [];
  let reloadCurrent = null;
  // Live-view monitor: tracks the last-broadcast fleet signature so we push a
  // refreshed status to attached consoles only on real change (see below).
  let monitorTimer = null;
  let lastMonitorSig = null;
  // #309: while quiesced for an upgrade the predecessor's accept loop is closed
  // and — on a second upgrade — every worker is an ADOPTED handle whose liveness
  // poll (`adoptTimer`) is unref'd, as is `monitorTimer`. With no referenced
  // handle left, Node would let the predecessor EXIT before the successor's
  // watchdog-retarget acks arrive / before SIGUSR1 lands — and the never-
  // resolving handoff Promise does NOT keep the event loop alive. This
  // referenced keepalive holds the predecessor up for exactly the quiesce→
  // handover window; it is cleared on the SIGUSR1 handover (and on shutdown).
  let quiesceKeepalive = null;
  // #309: polls the successor pid while quiesced so a successor that dies
  // mid-handoff (before SIGUSR1) triggers a rollback instead of leaving this
  // daemon permanently quiesced + unreachable. Cleared on handover/rollback.
  let successorWatchTimer = null;

  // Daemon-wide mutation serialization: `add`/`remove`/`restart` must not
  // interleave, or two clients racing the same worker could each spawn an
  // untracked child. Every mutation runs to completion before the next starts.
  let opQueue = Promise.resolve();
  // #342 review: admitted work still queued, and the listeners a quiescing
  // prepare-upgrade streams progress to (each finished stop/mutation re-arms
  // the successor's deadline, so a multi-worker restart is not cut off).
  let pendingOps = 0;
  const quiesceProgressListeners = new Set();
  const noteAdmittedProgress = () => {
    if (!upgrading) return;
    for (const fn of quiesceProgressListeners) { try { fn(); } catch { /* best effort */ } }
  };
  const serializeOp = (fn) => {
    pendingOps++;
    const run = opQueue.then(fn, fn);
    opQueue = run.then(() => {}, () => {}).then(() => { pendingOps--; noteAdmittedProgress(); });
    return run;
  };

  const dlog = (msg) => {
    try { appendFileSync(daemonLogFile, `[${new Date().toISOString()}] ${msg}\n`); } catch { /* best effort */ }
  };

  const workerPublic = (w) => summarizeSupervisorWorker(w);

  // #309: the daemon descriptor gains an `upgrade` block while a rolling daemon
  // upgrade is in flight — on the OLD daemon (state 'rolling', naming the
  // successor it is handing to) and on the SUCCESSOR (state 'adopting' until
  // the predecessor exits). `supervisor status` renders it as
  // `upgrade: rolling <from> → <to>` — the same visibility the worker roll has.
  const currentUpgradeBlock = () => {
    if (upgradeInfo) return upgradeInfo;
    if (upgradeMode && predecessorPid != null) {
      return { state: 'adopting', fromVersion: upgradeFromVersion, toVersion: daemonVersion, predecessorPid, sinceEpochMs: upgradeStartedMs };
    }
    return null;
  };

  // #309: once the successor has confirmed ownership (SIGUSR1 → handedOver) the
  // predecessor must make its final snapshot its LAST canonical write. More
  // broadly, once QUIESCED (`upgrading` latched) the successor has already read
  // the quiesce snapshot and adopted the inventory, so any later automatic
  // persist (a straggler worker-death handler firing between quiesce and exit)
  // would overwrite the successor's pid + inventory with the dead/dying daemon's
  // — corrupting discovery/recovery until the successor happens to persist
  // again. So persist() is suppressed while quiesced UNLESS forced (the quiesce
  // snapshot and the final handed-over snapshot are the two deliberate writes).
  let handedOver = false;
  // #361 review: a stop (signal) received while quiesced for an upgrade. Kept
  // until the handoff resolves: rollback runs it, handover forwards it.
  let pendingUpgradeStop = null;
  // #351 review: suppress desired-fleet writes while the inventory is being
  // reconstructed (restore / upgrade adoption) so a crash mid-loop can't leave a
  // partial fleet.json; an explicit stop sets `fleetCleared` so the final
  // shutdown snapshot never recreates a record the operator erased.
  let fleetRestoring = false;
  let fleetCleared = false;
  const writeDesiredFleet = () => {
    try {
      writeFleetState([...workers.values()]
        .filter((w) => !w.removeOnExit)
        .map((w) => ({ id: w.id, profile: w.profile, args: w.args })));
    } catch (err) { dlog(`fleet record write failed: ${err?.message || err}`); }
  };
  const persist = (force = false) => {
    if (handedOver) return; // the successor owns the state file now
    if (upgrading && !force) return; // quiesced — the successor owns the inventory
    try {
      writeSupervisorState({
        ...supervisorDaemonDescriptor({
          pid: process.pid, startedAt, version: daemonVersion, socket: socketPath, logFile: daemonLogFile, repeatStopSafe: true,
        }),
        ...(currentUpgradeBlock() ? { upgrade: currentUpgradeBlock() } : {}),
        workers: [...workers.values()].map((w) => ({
          id: w.id, profile: w.profile, args: w.args, pid: isPidAlive(w.pid) ? w.pid : null,
          startedAt: w.startedAt || null, restarts: w.restarts, lastExit: w.lastExit ?? null,
          stopping: !!w.stopping, logFile: w.logFile, configFailed: w.configFailed === true,
          // #309: persist drain-remove intent so an adopted worker that exits
          // mid-drain is still REMOVED by the successor (not retained forever,
          // which would block name reuse and hang `workforce stop`).
          removeOnExit: w.removeOnExit === true,
          // #340: the per-spawn activity marker (a surged replacement's differs
          // from the default) so a successor daemon reads the right file.
          activityFile: w.activityFile || null,
        })),
      });
      // #351: mirror the desired fleet, except while shutting down — the stop
      // path removes workers one by one, and a SIGTERM (host shutdown) must
      // leave the record intact so the next daemon start restores it. An
      // explicit `stop` erases it itself (control-socket `stop` op).
      if (!shuttingDown && !fleetRestoring && !fleetCleared) writeDesiredFleet();
      return true;
    } catch (err) {
      // Best effort for routine writes, but REPORTED: the forced quiesce
      // snapshot must fail closed (#331 review) — a successor adopting a stale
      // state file would leave a live replacement worker untracked.
      if (force) dlog(`supervisor state write failed: ${err?.message || err}`);
      return false;
    }
  };

  const broadcast = (frame) => {
    const data = encodeFrame(frame);
    for (const sock of attachClients) {
      try { sock.write(data); } catch { /* client gone */ }
    }
  };

  // Per-worker log cap (#183). A supervised worker is long-lived and chatty, so
  // an unbounded append fd could grow `worker-<id>.log` to multiple GB and fill
  // the disk. When capped (the default), the daemon OWNS the bytes: it pipes the
  // child's stdout/stderr through a rotating ring (see `supervisor-log-ring.mjs`)
  // that keeps the newest output and bounds on-disk usage to ~2x the cap. Set
  // `NANO_SUPERVISOR_LOG_MAX_BYTES=0` disables rotation (still piped + masked, #509).
  const workerLogMaxBytes = resolveLogMaxBytes(process.env.NANO_SUPERVISOR_LOG_MAX_BYTES);
  // #340 review: ONE daemon-owned, ref-counted log ring per log path. A surge
  // reload runs two incarnations of a worker at once against the same
  // `w.logFile`; independent rings would each keep their own fd + byte count,
  // so one's rotation would strand (or later unlink) the other's open file.
  const logRings = new Map();
  const acquireLogRing = (file) => {
    let e = logRings.get(file);
    if (!e) { e = { ring: createLogRing(file, workerLogMaxBytes), refs: 0 }; logRings.set(file, e); }
    e.refs += 1;
    let released = false;
    return {
      write: (chunk) => e.ring.write(chunk),
      close: () => {
        if (released) return;
        released = true;
        e.refs -= 1;
        if (e.refs <= 0 && logRings.get(file) === e) { logRings.delete(file); try { e.ring.close(); } catch { /* best effort */ } }
      },
    };
  };

  let surgeIncarnationSeq = 0; const cpuBalancer = createCpuAffinityBalancer({ workers: () => [...workers.values()], log: dlog }); // #511 split CPUs among workers
  const startWorker = (w, { fresh = false } = {}) => {
    // A fresh (re)start attempts the profile again, so clear any prior
    // non-restartable config-failure latch — the operator may have fixed the
    // profile since (thread 4118560521).
    w.configFailed = false;
    // With a cap we pipe stdout/stderr through the daemon so the ring can bound
    // them; unbounded (opt-out) keeps the legacy direct-fd append. `fd` is only
    // used on the direct-fd path.
    const ringed = true; // #509: always ringed so the masker sees every line (cap 0 = no rotation)
    let fd = 'ignore';
    if (!ringed) { try { fd = openSync(w.logFile, 'a'); } catch { fd = 'ignore'; } }
    // Clear any stale activity marker from a previous incarnation so a freshly
    // (re)started worker never briefly shows a dead job as in-flight.
    // #340: a SURGED replacement (`fresh`) gets its own per-spawn marker so it
    // never clobbers the draining predecessor's; otherwise reuse the current one.
    const activityFile = fresh
      ? join(getSupervisorActivityDir(), `${w.id}.${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}.json`)
      : (w.activityFile || supervisorWorkerActivityFile(w.id));
    w.activityFile = activityFile;
    try { rmSync(activityFile, { force: true }); } catch { /* best effort */ }
    // #309 review: also clear a stale `.upgrade` retarget sidecar. A worker
    // force-restarted mid-handoff before consuming it would otherwise inherit
    // the same path and treat its next genuine drain SIGUSR2 as a retarget.
    // (A handoff in progress re-writes the sidecar before it SIGUSR2s.)
    try { rmSync(`${activityFile}.upgrade`, { force: true }); } catch { /* best effort */ }
    // `--name w.id` makes the child's broker workerName match this worker's
    // supervisor id, so the same profile launched twice is distinct end-to-end.
    // NANO_SUPERVISOR_ACTIVITY_FILE tells the child where to report per-job
    // activity for `supervisor status` (idle vs the job key it is servicing).
    // NANO_SUPERVISOR_DAEMON_PID hands the child our pid so its parent-death
    // watchdog can self-reap if we die ungracefully (SIGKILL/crash) and can't
    // run the child-draining shutdown — even if we die mid-startup, before the
    // child reparents to init.
    // NANO_SUPERVISOR_UPGRADE_PID (#309): when a daemon upgrade is in flight,
    // the successor's pid rides the child's env so the worker's SIGUSR2 handler
    // can tell a watchdog RETARGET (upgrade — keep serving) apart from a
    // graceful DRAIN (no upgrade pid — quiesce and exit). The daemon learns the
    // successor pid only at handoff time (the `upgrade` op), AFTER most workers
    // were spawned — so env alone can't reach them. The daemon therefore also
    // writes `<activityFile>.upgrade` (the successor pid) before it SIGUSR2s,
    // and the worker reads THAT as the authoritative retarget target; this env
    // forwarding covers only a worker spawned mid-upgrade.
    // Do NOT snapshot operator-managed durable secrets
    // (`<stateHome>/secrets.env`, issue #266) into the child env: the worker's
    // host resolver checks `process.env` FIRST, so an inherited copy would
    // freeze the value for the worker's whole lifetime — after a rotation or
    // unset, existing headless workers would keep serving the stale credential
    // on every subsequent job. The worker's per-job host resolver already falls
    // back to the secrets file and re-reads it on every resolve, so leaving
    // file-backed secrets OUT of the env keeps rotation live while explicit
    // process.env values (plist/launchd/systemd) still take precedence.
    // #729: resolve the secret-file inventory from the daemon's own env (the key-file override lives
    // only here; it is stripped from childEnv) and hand it to the worker on a worker-only variable it
    // deletes at start.
    let secretFilesInventory = null;
    try { secretFilesInventory = encodeSecretFiles(supervisorSecretFiles({ config: readConfig(), env: process.env })); } catch { /* advisory only */ }
    const childEnv = { ...process.env, NANO_SUPERVISOR_ACTIVITY_FILE: activityFile, NANO_SUPERVISOR_DAEMON_PID: String(process.pid) };
    // #726: the host-memory key (and its file path) belongs to the daemon only — never to workers/agents.
    stripHostKeyEnv(childEnv);
    if (secretFilesInventory) childEnv[SUPERVISOR_SECRET_FILES_ENV] = secretFilesInventory;
    const upgradeSuccessorPid = Number(process.env.NANO_SUPERVISOR_UPGRADE_PID ?? '', 10);
    if (Number.isInteger(upgradeSuccessorPid) && upgradeSuccessorPid > 0) childEnv.NANO_SUPERVISOR_UPGRADE_PID = String(upgradeSuccessorPid);
    // #459: on the ringed path the child's stdout/stderr are pipes whose read
    // ends live in THIS daemon; a successor that adopts the worker cannot take
    // them over. Name the log file so the worker can switch to appending it
    // directly at the upgrade retarget (or on EPIPE) instead of dying.
    if (ringed) childEnv[WORKER_LOG_FILE_ENV] = w.logFile; else delete childEnv[WORKER_LOG_FILE_ENV];
    // #340 review: a child spawned while an older child of this worker is still
    // draining (surge, or a replacement restart during the drain) gets a distinct
    // agentic incarnation so the old child's teardown can't deregister it.
    delete childEnv.NANO_WORKER_INCARNATION;
    if (Array.isArray(w.retiring) && w.retiring.length > 0) {
      childEnv.NANO_WORKER_INCARNATION = `r${Date.now().toString(36)}${(++surgeIncarnationSeq).toString(36)}`;
    }
    const launch = pinnedSpawnCommand(exec, [entry, 'nano', 'work', w.profile, '--name', w.id, ...w.args], cpuBalancer.initialCpus(w.id)); // #511 start pinned
    const child = spawn(launch.command, launch.args, {
      env: childEnv,
      stdio: ['ignore', ringed ? 'pipe' : fd, ringed ? 'pipe' : fd],
    });
    if (typeof fd === 'number') { try { closeSync(fd); } catch { /* dup'd into child */ } }
    // On the ringed path, relay every stdout/stderr chunk into a bounded,
    // rotating writer the daemon owns. Sync writes mean received bytes are on
    // disk before the child can die, and the ring is closed in the death handler
    // (and before a restart re-opens it) so fds never leak.
    if (ringed) {
      let ring = null;
      try {
        ring = acquireLogRing(w.logFile);
        const feed = (chunk) => { try { ring.write(chunk); } catch { /* never crash the daemon */ } };
        if (child.stdout) { child.stdout.on('data', feed); child.stdout.on('error', () => {}); }
        if (child.stderr) { child.stderr.on('data', feed); child.stderr.on('error', () => {}); }
      } catch { ring = null; /* fall back to dropping output rather than crashing */ }
      // If ring setup threw, the child was still spawned with piped stdio, so we
      // MUST still drain stdout/stderr — an undrained pipe applies backpressure
      // and can deadlock the worker once its buffers fill. `resume()` discards
      // the bytes harmlessly (better than a wedged worker).
      if (!ring) {
        if (child.stdout) { child.stdout.on('error', () => {}); child.stdout.resume(); }
        if (child.stderr) { child.stderr.on('error', () => {}); child.stderr.resume(); }
      }
      // Close THIS child's ring once its stdio streams end ('close' fires after
      // stdout/stderr have flushed) AND on a spawn 'error' — an ENOENT/EMFILE
      // spawn failure emits only 'error' with no 'close', so without this the
      // ring fd would leak. Bound to the local `ring` (kept as worker-local
      // closure state, never on `w`) so a stale child's late event never shuts
      // a restarted worker's live ring;
      // `ring.close()` is idempotent, so the close+error double-fire is safe.
      const closeRing = () => { if (ring) { try { ring.close(); } catch { /* best effort */ } } };
      child.once('close', closeRing);
      child.once('error', closeRing);
    }
    w.child = child;
    w.pid = child.pid || null;
    // #476: a child this daemon spawned runs THIS daemon's code and env, so a
    // replacement for an adopted worker (restart, recovery, rescheduled at
    // handoff) is no longer stale.
    w.adopted = false;
    w.startedAt = new Date().toISOString();
    w.spawnedAt = Date.now(); try { cpuBalancer.rebalance(); } catch { /* #511 best effort */ }
    dlog(`worker '${w.id}' (profile ${w.profile}) started pid ${w.pid}: work ${[w.profile, ...redactWorkArgs(w.args)].join(' ')}`);
    broadcast({ type: 'event', event: 'worker-start', worker: workerPublic(w) });

    // A spawn failure (ENOENT/EMFILE/…) emits only 'error' with no 'exit', so
    // both paths funnel through one death handler that schedules a restart.
    // `settled` guards the error+exit double-fire; the `w.child !== child` check
    // ignores a stale child's late exit after `restart` swapped in a new one
    // (which would otherwise clobber the live pid and leak a duplicate worker).
    let settled = false;
    const handleDeath = (reason) => {
      if (w.child !== child || settled) return;
      settled = true;
      w.pid = null;
      w.lastExit = reason; try { cpuBalancer.rebalance(); } catch { /* #511 best effort */ }
      // Drop the activity marker — a dead worker services no job.
      try { rmSync(w.activityFile || supervisorWorkerActivityFile(w.id), { force: true }); } catch { /* best effort */ }
      const ranMs = Date.now() - (w.spawnedAt || Date.now());
      if (ranMs >= SUPERVISOR_HEALTHY_UPTIME_MS) w.restarts = 0;
      if (w.stopping || shuttingDown || !workers.has(w.id)) {
        // #202 drain-remove: a worker flagged for removal has now drained and
        // exited — delete it and announce its removal (mirrors the synchronous
        // force-remove path). Do this before persist() so the state reflects it.
        if (w.removeOnExit && workers.get(w.id) === w) finishDrainRemove(w);
        persist();
        // #202: during a graceful drain, push a fresh status so an attached
        // `stop` client sees the in-flight count shrink as each worker finishes
        // and exits — even when the periodic monitor is disabled.
        if (draining) { try { broadcast(statusFrame(false)); } catch { /* best effort */ } }
        return;
      }
      const delay = supervisorBackoffMs(w.restarts);
      // A worker that exited with NANO_EXIT_CONFIG refused to start on a
      // NON-RESTARTABLE configuration failure (bad/mismatched profile, bad --env).
      // Restarting re-hits the identical refusal forever, so surface ONE actionable
      // failure and leave the worker down instead of scheduling a restart
      // (thread 4118560521). The operator fixes the profile and re-adds/restarts.
      const exitCode = /^code (\d+)$/.exec(reason)?.[1];
      if (exitCode === String(NANO_EXIT_CONFIG)) {
        w.configFailed = true;
        dlog(`worker '${w.id}' refused to start (configuration failure, exit ${NANO_EXIT_CONFIG}); NOT restarting — fix the profile and restart it`);
        broadcast({ type: 'event', event: 'worker-config-error', worker: workerPublic(w) });
        persist();
        return;
      }
      // #340 review: a surged replacement that dies before it is adopted must
      // NOT arm an automatic restart — the roll's rollback (abandonSurge) owns
      // its fate and restores the old child; a stray timer could later clobber
      // the restored child/pid and leave the original untracked.
      if (w.surgeChild === child) {
        dlog(`worker '${w.id}' surged replacement down (${reason}) before readiness; not restarting (the reload rolls back)`);
        persist();
        return;
      }
      w.restarts += 1;
      dlog(`worker '${w.id}' down (${reason}); restarting in ${delay}ms (restart #${w.restarts})`);
      broadcast({ type: 'event', event: 'worker-exit', worker: workerPublic(w), restartInMs: delay });
      w.restartTimer = setTimeout(() => {
        w.restartTimer = null;
        // #309: a quiesced old daemon (mid-upgrade) never respawns — the
        // successor owns the fleet and would double-spawn the worker.
        if (!w.stopping && !shuttingDown && !upgrading && workers.has(w.id)) startWorker(w);
      }, delay);
      if (typeof w.restartTimer.unref === 'function') w.restartTimer.unref();
      persist();
    };
    child.on('error', (err) => handleDeath(`spawn error: ${err.message}`));
    child.on('exit', (code, signal) => handleDeath(signal ? `signal ${signal}` : `code ${code}`));
    persist();
  };

  // #309: a synthetic ChildProcess-shaped handle for an ADOPTED worker — one
  // the old daemon spawned and the successor inherits by pid. The successor
  // never spawned it, so there is no real 'exit' event: a poll timer is the
  // death detector, feeding the same `handleDeath` path a real child's exit
  // would (restart backoff included). The handle provides the surface the
  // daemon touches: `pid`, `exitCode`/`signalCode` (null while alive — the
  // readiness gate and reload checks read them), `kill` (force-stop),
  // `unref`/`ref`, null stdio (the log ring stays with the OLD daemon process),
  // and — critically — REAL `exit` listener semantics (`once`/`on`/
  // `removeListener` + `markExited`), because `waitForChildExit()` resolves only
  // when `exit` fires.
  const makeAdoptedChild = (pid) => {
    const exitWaiters = new Set();
    const handle = {
      pid,
      exitCode: null,
      signalCode: null,
      killed: false,
      stdout: null,
      stderr: null,
      stdin: null,
      kill(signal) { try { return process.kill(pid, signal); } catch { return false; } },
      once(event, fn) { if (event === 'exit' && typeof fn === 'function') { if (handle.exitCode !== null || handle.signalCode !== null) fn(handle.exitCode, handle.signalCode); else exitWaiters.add(fn); } return handle; },
      on(event, fn) { if (event === 'exit' && typeof fn === 'function') { if (handle.exitCode !== null || handle.signalCode !== null) fn(handle.exitCode, handle.signalCode); else exitWaiters.add(fn); } return handle; },
      removeListener(event, fn) { if (event === 'exit') exitWaiters.delete(fn); return handle; },
      unref() { return handle; },
      ref() { return handle; },
      // Invoked by the adopt liveness poll when the pid is gone: record the exit
      // and flush every waiter so graceful-stop/reload promises resolve.
      markExited(code, signal) {
        if (handle.exitCode !== null || handle.signalCode !== null) return;
        handle.exitCode = code;
        handle.signalCode = signal ?? null;
        for (const fn of [...exitWaiters]) { exitWaiters.delete(fn); try { fn(code, signal ?? null); } catch { /* ignore */ } }
      },
    };
    return handle;
  };

  // Adopt one worker record from the predecessor's persisted state. Returns the
  // live worker entry, or null when the pid is already gone (nothing to adopt —
  // the fleet is exactly what survives the swap). The poll timer is unref'd so
  // it never keeps the daemon alive on its own.
  const adoptWorker = (rec) => {
    if (!rec || typeof rec.id !== 'string' || !rec.id) return null;
    if (!isPidAlive(rec.pid)) return null;
    const w = {
      id: rec.id,
      profile: typeof rec.profile === 'string' ? rec.profile : '',
      args: Array.isArray(rec.args) ? rec.args.map(String) : [],
      restarts: Number(rec.restarts) || 0,
      stopping: rec.stopping === true,
      // #309: restore drain-remove intent persisted by the predecessor, so a
      // worker draining for removal that exits after the swap is REMOVED here
      // (its record deleted) rather than retained — which would block name reuse
      // and hang a `workforce stop` waiting for the record to disappear.
      removeOnExit: rec.removeOnExit === true,
      lastExit: rec.lastExit ?? null,
      logFile: typeof rec.logFile === 'string' ? rec.logFile : supervisorWorkerLogFile(rec.id),
      configFailed: rec.configFailed === true,
      adopted: true,
    };
    // #340: honour a persisted per-spawn marker, but only inside the activity dir.
    w.activityFile = (typeof rec.activityFile === 'string' && dirname(rec.activityFile) === getSupervisorActivityDir())
      ? rec.activityFile
      : supervisorWorkerActivityFile(w.id);
    // Clear any stale `.upgrade` sidecar the handoff left: the worker consumed
    // it to retarget its watchdog here, and a leftover would make a LATER
    // SIGUSR2 (a genuine drain) misread as another upgrade retarget.
    try { rmSync(`${w.activityFile}.upgrade`, { force: true }); } catch { /* best effort */ }
    const child = makeAdoptedChild(rec.pid);
    w.child = child;
    w.pid = rec.pid;
    w.startedAt = rec.startedAt || null;
    w.spawnedAt = rec.startedAt ? new Date(rec.startedAt).getTime() : Date.now();
    let settled = false;
    const handleDeath = (reason) => {
      if (w.child !== child || settled) return;
      settled = true;
      if (w.adoptTimer) { try { clearInterval(w.adoptTimer); } catch { /* ignore */ } w.adoptTimer = null; }
      // Mark the synthetic handle exited BEFORE running the death path so any
      // `waitForChildExit` waiter (graceful stop / reload) resolves — the poll
      // below is the only death detector for an adopted worker.
      if (typeof child.markExited === 'function') child.markExited(1, null);
      w.pid = null;
      w.adopted = false; // #476: the predecessor's process is gone; nothing stale is left running
      w.lastExit = reason;
      try { rmSync(w.activityFile || supervisorWorkerActivityFile(w.id), { force: true }); } catch { /* best effort */ }
      const ranMs = Date.now() - (w.spawnedAt || Date.now());
      if (ranMs >= SUPERVISOR_HEALTHY_UPTIME_MS) w.restarts = 0;
      if (w.stopping || shuttingDown || !workers.has(w.id)) {
        if (w.removeOnExit && workers.get(w.id) === w) {
          workers.delete(w.id);
          try { rmSync(w.activityFile || supervisorWorkerActivityFile(w.id), { force: true }); } catch { /* best effort */ }
          dlog(`worker '${w.id}' removed (drained)`);
          broadcast({ type: 'event', event: 'worker-remove', id: w.id });
        }
        persist();
        if (draining) { try { broadcast(statusFrame(false)); } catch { /* best effort */ } }
        return;
      }
      if (upgrading) { persist(); return; } // quiesced for the handoff — the successor owns respawns
      const delay = supervisorBackoffMs(w.restarts);
      w.restarts += 1;
      dlog(`adopted worker '${w.id}' down (${reason}); restarting in ${delay}ms (restart #${w.restarts})`);
      broadcast({ type: 'event', event: 'worker-exit', worker: workerPublic(w), restartInMs: delay });
      w.restartTimer = setTimeout(() => {
        w.restartTimer = null;
        if (!w.stopping && !shuttingDown && !upgrading && workers.has(w.id)) startWorker(w);
      }, delay);
      if (typeof w.restartTimer.unref === 'function') w.restartTimer.unref();
      persist();
    };
    w.adoptTimer = setInterval(() => { if (!isPidAlive(rec.pid)) handleDeath('adopted worker exited (exit status unknown: not a child of this daemon; see its log)'); }, SUPERVISOR_ADOPT_POLL_MS);
    if (typeof w.adoptTimer.unref === 'function') w.adoptTimer.unref();
    workers.set(w.id, w);
    dlog(`worker '${w.id}' (profile ${w.profile}) adopted from predecessor daemon (pid ${w.pid})`);
    broadcast({ type: 'event', event: 'worker-adopted', worker: workerPublic(w) });
    return w;
  };

  const addWorker = (profile, args, name) => {
    const taken = new Set(workers.keys());
    let id;
    if (name != null && String(name).trim() !== '') {
      id = String(name).trim();
      if (!isValidWorkerName(id)) throw new Error(`invalid worker name "${id}": use only letters, digits, and . _ -`);
      if (taken.has(id)) throw new Error(`a worker named "${id}" already exists`);
    } else {
      // No explicit name → auto ‹host›-‹profile›-‹random›. The random suffix is
      // collision-resistant, but never hand back a duplicate id.
      id = autoWorkerName(profile);
      while (taken.has(id)) id = autoWorkerName(profile);
    }
    const w = {
      id, profile: String(profile), args: Array.isArray(args) ? args.map(String) : [],
      restarts: 0, stopping: false, lastExit: null, logFile: supervisorWorkerLogFile(id),
    };
    workers.set(id, w);
    startWorker(w);
    return w;
  };

  // #309 review: workers whose upgrade watchdog-retarget is still outstanding
  // (id -> { pid, signalled, drainOnly?, drainDeferred? }), owned by the
  // successor's handoff loop. A graceful drain (stop/remove/reload) also uses
  // SIGUSR2, so it must not race a pending retarget: a drain signal consumed as
  // the retarget leaves the drain unfulfilled, and a second SIGUSR2 after the
  // one-shot handler fired would kill in-flight work. sendDrainSignal
  // coordinates the two so both are delivered, in order.
  const retargetPending = new Map();
  const sendDrainSignal = (w, pid) => {
    const p = retargetPending.get(w.id);
    if (p && p.pid === pid) {
      if (!p.signalled) {
        // Retarget not sent yet: cancel it (drop the sidecar) and drain
        // instead — the handoff loop delivers the drain once the handler is
        // installed and keeps the predecessor alive until the worker exits.
        try { rmSync(`${w.activityFile || supervisorWorkerActivityFile(w.id)}.upgrade`, { force: true }); } catch { /* best effort */ }
        p.signalled = true; p.drainOnly = true; p.drainDeferred = true;
      } else if (!p.drainOnly) {
        // Retarget in flight: deliver the drain right after its ack.
        p.drainDeferred = true;
      }
      // drainOnly without drainDeferred: already draining — nothing to send.
      return;
    }
    // #322: a drain is idempotent per child. A second lifecycle op (stop/remove/
    // restart) racing an in-progress drain (e.g. a reload) must JOIN that drain,
    // never re-signal: a worker whose one-shot drain handler already fired would
    // otherwise take SIGUSR2's default action (terminate) and lose its job.
    deliverDrainOnce(w, pid);
  };
  // #322: the ONE place a drain SIGUSR2 is delivered (direct and deferred
  // paths alike), deduplicated per worker PROCESS. Keyed on pid, not the
  // ChildProcess handle, because an adopted worker (post-upgrade) has no
  // handle — keying on w.child would let a later stop re-signal it.
  const deliverDrainOnce = (w, pid) => {
    if (!w || !pid) return;
    if (w.drainSignalledPid === pid) return;
    w.drainSignalledPid = pid;
    w.drainSignalledAt = Date.now();
    w.stoppingIdle = null;
    try { process.kill(pid, SUPERVISOR_DRAIN_SIGNAL); } catch { /* already gone */ }
  };

  // #339: escalate a drained worker that is wedged in `stopping` with NO job.
  const stoppingIdleMs = supervisorStoppingIdleMs();
  const wedgeTimer = setInterval(() => {
    for (const w of workers.values()) {
      if (!w.stopping || !w.pid || w.drainSignalledPid !== w.pid || !isPidAlive(w.pid)) continue;
      let act = null;
      try { act = readWorkerActivity(w.id, w.activityFile); } catch { act = null; }
      const step = stoppingWorkerEscalation({ worker: w, activity: act, now: Date.now(), idleMs: stoppingIdleMs, killGraceMs: STOP_GRACE_MS });
      w.stoppingIdle = step.state;
      if (step.action === 'term') {
        dlog(`worker '${w.id}' (pid ${w.pid}) has been stopping with no in-flight job for ${stoppingIdleMs}ms — sending SIGTERM (issue #339)`);
        try { process.kill(w.pid, 'SIGTERM'); } catch { /* gone */ }
      } else if (step.action === 'kill') {
        dlog(`worker '${w.id}' (pid ${w.pid}) still alive ${STOP_GRACE_MS}ms after the wedge SIGTERM — sending SIGKILL (issue #339)`);
        try { process.kill(w.pid, 'SIGKILL'); } catch { /* gone */ }
      }
    }
    // #340: the same escalation covers old-code children retiring after a surge.
    for (const w of workers.values()) {
      for (const old of Array.isArray(w.retiring) ? w.retiring : []) {
        if (old.exited || !old.drainSignalledAt || !isPidAlive(old.pid)) continue;
        let act = null;
        try { act = readWorkerActivity(w.id, old.activityFile); } catch { act = null; }
        const step = stoppingWorkerEscalation({ worker: { pid: old.pid, drainSignalledAt: old.drainSignalledAt, stoppingIdle: old.stoppingIdle }, activity: act, now: Date.now(), idleMs: stoppingIdleMs, killGraceMs: STOP_GRACE_MS });
        old.stoppingIdle = step.state;
        if (step.action === 'term') {
          dlog(`worker '${w.id}' old-code child pid ${old.pid} has been stopping with no in-flight job for ${stoppingIdleMs}ms — sending SIGTERM (issue #340)`);
          try { process.kill(old.pid, 'SIGTERM'); } catch { /* gone */ }
        } else if (step.action === 'kill') {
          try { process.kill(old.pid, 'SIGKILL'); } catch { /* gone */ }
        }
      }
    }
  }, Math.min(15_000, Math.max(1_000, Math.floor(stoppingIdleMs / 4))));
  try { wedgeTimer.unref(); } catch { /* best effort */ }

  // #720: host memory telemetry (advisory, opt-in by an explicit ingest URL): one sample per host per
  // tick, same-tick RSS of every distinct supervised worker tree. Never affects the workers.
  let hostMemory = null; let hostMemoryConf = null;
  const createHostMemory = (hmConf) => createHostMemoryReporter({
    config: hmConf,
    logger: { warn: dlog, debug: () => {} },
    listWorkerPids: () => [...workers.values()].flatMap((w) => [...(w.pid && isPidAlive(w.pid) ? [w.pid] : []),
      ...(Array.isArray(w.retiring) ? w.retiring : []).filter((r) => r && !r.exited && r.pid && isPidAlive(r.pid)).map((r) => r.pid)])
      .filter((p, i, a) => a.indexOf(p) === i), // live workers only (dead/config-failed records excluded)
  });
  try {
    const hmConf = resolveHostMemoryConfig(readConfig().hostMemory);
    if (hmConf.enabled) {
      hostMemory = createHostMemory(hmConf); hostMemoryConf = hmConf;
      hostMemory.start();
      dlog(`host memory telemetry: sampling every ${Math.round(hmConf.intervalMs / 1000)}s as host '${hmConf.host}'`);
    } else if (hmConf.reason !== 'no ingest URL configured') dlog(`host memory telemetry off: ${hmConf.reason}`);
  } catch (err) { dlog(`host memory telemetry not started: ${err?.message || err}`); hostMemory = null; }
  // #725: `supervisor reload` adopts a changed hostMemory config (enable, disable, new URL/host/cadence, key).
  // #725 review: serialized through the mutation queue so two concurrent reloads can never both
  // replace the same reporter and leave an untracked one sampling.
  const reloadHostMemory = () => serializeOp(async () => {
    if (handedOver || shuttingDown) return;
    let conf;
    try { conf = resolveHostMemoryConfig(readConfig().hostMemory); } catch (err) { dlog(`host memory telemetry reload: ${err?.message || err}`); return; }
    const next = await reconcileHostMemoryReporter({ current: hostMemory ? { reporter: hostMemory, conf: hostMemoryConf } : null, conf, create: createHostMemory, logger: { warn: dlog } });
    hostMemory = next?.reporter ?? null; hostMemoryConf = next?.conf ?? null;
  });
  const stopHostMemory = async () => { const h = hostMemory; hostMemory = null; hostMemoryConf = null; if (h) { try { await h.stop({ deadlineMs: 3_000 }); } catch { /* best effort */ } } };

  // #340 review: live old-code children of a worker (surge reload).
  const liveRetiring = (w) => (Array.isArray(w.retiring) ? w.retiring : []).filter((r) => r && !r.exited && isPidAlive(r.pid));
  // Complete a drain-remove ONLY once the current child AND every retiring
  // child have exited — otherwise a still-draining old child would vanish from
  // status/shutdown accounting. Called from the death handler and when a
  // retiring child exits.
  const finishDrainRemove = (w) => {
    if (!w.removeOnExit || workers.get(w.id) !== w) return;
    if (w.pid && isPidAlive(w.pid)) return;
    if (liveRetiring(w).length > 0) return;
    workers.delete(w.id);
    try { rmSync(w.activityFile || supervisorWorkerActivityFile(w.id), { force: true }); } catch { /* best effort */ }
    dlog(`worker '${w.id}' removed (drained)`);
    broadcast({ type: 'event', event: 'worker-remove', id: w.id });
    persist();
  };
  // Stop a worker's retiring (old-code) children: graceful → drain + wait;
  // force → SIGTERM, bounded wait, SIGKILL. Shared by stop/remove/shutdown.
  const stopRetiringOf = (w, force) => liveRetiring(w).map((old) => (force
    ? (async () => {
      try { process.kill(old.pid, 'SIGTERM'); } catch { /* gone */ }
      await Promise.race([old.exitPromise, new Promise((r) => { const t = setTimeout(r, WORKER_FORCE_STOP_BACKSTOP_MS); t.unref?.(); })]);
      if (isPidAlive(old.pid)) { try { process.kill(old.pid, 'SIGKILL'); } catch { /* gone */ } }
    })()
    : drainRetiring(w, old)));

  const forceStopWorker = async (w) => {
    const pid = w.pid;
    if (w.child && pid) {
      try { process.kill(pid, 'SIGTERM'); } catch { /* already gone */ }
      // #296: wait STOP_GRACE_MS for a routine exit PLUS the bounded recovery budget,
      // so a worker that is flushing + promoting a durable recovery ref (#295) for an
      // interrupted agent job can finish before the SIGKILL backstop. A worker that
      // exits sooner is reaped at once — this only lengthens the ceiling for one that
      // is actively preserving recovery.
      await waitForChildExit(w.child, WORKER_FORCE_STOP_BACKSTOP_MS);
      if (isPidAlive(pid)) { try { process.kill(pid, 'SIGKILL'); } catch { /* ignore */ } }
    }
  };

  const stopWorker = async (id, { force = true } = {}) => {
    const w = workers.get(id);
    if (!w) return false;
    w.stopping = true;
    if (w.restartTimer) { clearTimeout(w.restartTimer); w.restartTimer = null; }
    const pid = w.pid;
    if (!force) {
      // #202 graceful drain: send SIGUSR2 so the child quiesces its activation
      // loop, lets in-flight jobs finish, and exits on its own. Wait INDEFINITELY
      // — a `stop --force` escalation (forceStopWorker) is the only way to cut a
      // stuck drain short, and it resolves this same wait when the child dies.
      await Promise.all([
        (w.child && pid) ? (sendDrainSignal(w, pid), waitForChildExit(w.child, null)) : null,
        ...stopRetiringOf(w, false),
      ]);
      return true;
    }
    await Promise.all([forceStopWorker(w), ...stopRetiringOf(w, true)]);
    return true;
  };

  const removeWorker = async (id, { force = true } = {}) => {
    const w = workers.get(id);
    if (!w) return false;
    if (!force) {
      // #202 drain-remove (used by `workforce stop`): quiesce this worker and let
      // it finish its in-flight jobs, then let the death handler delete it once
      // it exits. Return immediately so the control loop keeps serving (the
      // client polls status to watch the worker disappear) rather than blocking
      // the request queue for the whole — possibly long — drain.
      w.stopping = true;
      w.removeOnExit = true;
      if (w.restartTimer) { clearTimeout(w.restartTimer); w.restartTimer = null; }
      const pid = w.pid;
      if (w.child && pid) { sendDrainSignal(w, pid); }
      // #340 review: drain every retiring old-code child too; the record is
      // kept until ALL of them have exited (finishDrainRemove).
      for (const p of stopRetiringOf(w, false)) p.catch(() => {});
      finishDrainRemove(w);
      // #351 review: persist the removal intent now (the record stays for drain
      // tracking but leaves fleet.json) so a crash mid-drain doesn't restore it.
      if (workers.get(id) === w) persist();
      dlog(`worker '${id}' draining for removal`);
      return true;
    }
    await stopWorker(id, { force: true });
    workers.delete(id);
    try { rmSync(w.activityFile || supervisorWorkerActivityFile(id), { force: true }); } catch { /* best effort */ }
    dlog(`worker '${id}' removed`);
    broadcast({ type: 'event', event: 'worker-remove', id });
    persist();
    return true;
  };

  const restartWorker = async (id) => {
    const w = workers.get(id);
    if (!w) return false;
    await stopWorker(id);
    w.stopping = false;
    w.restarts = 0;
    startWorker(w);
    dlog(`worker '${id}' restarted`);
    return true;
  };

  // Hot code reload of a single worker: GRACEFULLY drain it (SIGUSR2 — finish
  // in-flight jobs, then exit) and respawn it, so the new child re-reads the
  // updated plugin from disk. Unlike `restartWorker` (a force SIGTERM/SIGKILL
  // swap), this waits INDEFINITELY for the drain so no in-flight job is lost —
  // adopting new code is never worth killing running work.
  //
  // CAPACITY CAVEAT: this drains the worker BEFORE spawning its replacement, so
  // for the drain+boot window that worker serves no jobs. The fleet's "zero
  // downtime" guarantee is therefore a FLEET-level one — with >1 worker the rest
  // keep serving while one drains. A single-worker fleet (or a job type served by
  // only this one worker) does lose that type's serving capacity until the drain
  // finishes, `startWorker` runs, AND the replacement reports ready. Preserving an
  // overlapping serving replacement would need a two-child handoff; that is
  // intentionally out of scope here (documented in README/AGENTS).
  //
  // ONE-AT-A-TIME: after respawning, this waits (bounded) for the replacement to
  // stamp `readyAt` on its activity marker — it is up and leasing — before it
  // returns, so `runReload` never drains the NEXT worker while this one is still
  // booting. A bare spawn/PID is not readiness (Copilot review on #253).
  //
  // The drain runs OUTSIDE the op lock (it can be arbitrarily long) so a
  // `stop --force` or a `remove`/`restart` for this same worker isn't blocked
  // and can escalate/interrupt it. Because of that, the respawn is guarded by
  // the child-identity check (`w.child === child`): if a concurrent
  // force-stop/restart/remove already swapped or deleted this worker while we
  // drained, we must NOT respawn (that would leak a duplicate child or revive a
  // removed worker). We also skip the respawn when the daemon is shutting down.
  // Poll a freshly (re)spawned worker's activity marker until it stamps `readyAt`
  // (its activation loop is up and leasing), the child is swapped/exits, the
  // daemon starts shutting down, or the bounded deadline passes. Returns whether
  // it became ready; the caller advances regardless — readiness is a best-effort
  // gate, never a hard block. Used by the rolling reload so it does not drain the
  // next worker while this replacement is still booting (Copilot review on #253).
  const waitForWorkerReady = async (w, child, timeoutMs) => {
    const deadline = Date.now() + Math.max(0, timeoutMs);
    for (;;) {
      // Stop waiting if a concurrent restart/force-stop swapped this child, or it
      // already exited — it is no longer a booting replacement to gate on.
      if (w.child !== child) return false;
      if (child.exitCode !== null || child.signalCode !== null) return false;
      // Abort at once on a spawn failure (ENOENT/EMFILE/…): it emits only 'error'
      // with NO 'exit', so `exitCode`/`signalCode` stay null and the two checks
      // above never fire — without this the loop would poll the full ready-timeout
      // (~30s) before the final live-PID gate rejects a worker that never started
      // (#253 review). `handleDeath` nulls `w.pid` on that 'error' (and a failed
      // spawn has no `child.pid` to begin with), so a null `w.pid` for THIS still
      // -current child means the replacement is dead — stop waiting immediately.
      if (w.pid == null) return false;
      const act = readWorkerActivity(w.id, w.activityFile);
      // Require the marker to be from THIS replacement child (`act.pid === child.pid`)
      // AND carry a finite `readyAt` (#253): a stale marker left by a previous
      // incarnation must not pass this gate before the freshly spawned child has
      // reported ready — see activityMarkerReadyFor.
      if (activityMarkerReadyFor(act, child.pid)) return true;
      if (shuttingDown || Date.now() >= deadline) {
        dlog(`worker '${w.id}' replacement not ready (polling ≥1 job type) within ${timeoutMs}ms`);
        return false;
      }
      // waitForChildExit doubles as a poll sleep: it resolves early if the child
      // exits (the loop-top guard then returns) so we never busy-spin on a dead child.
      await waitForChildExit(child, SUPERVISOR_RELOAD_READY_POLL_MS);
    }
  };

  // #340: zero-capacity-loss rolling reload — SURGE, then DRAIN. For each target
  // the daemon first starts a new-code replacement ALONGSIDE the current child
  // (same worker id, its own per-spawn activity marker), waits until that
  // replacement is genuinely polling (readyAt + ≥1 job type), and only THEN
  // drains the old child. The old child is tracked in `w.retiring` until it
  // exits (its jobs finish), so serving capacity never drops below the target.
  // Idle workers swap at once; busy workers drain in PARALLEL (the roll ends when
  // the longest in-flight job does). A replacement that never becomes ready is
  // killed, its old worker is KEPT serving (never drained), and the roll stops
  // and reports the failure. See `runSurgeRoll` for the pure orchestration.
  const retiringExited = (w, old) => {
    if (!Array.isArray(w.retiring) || !w.retiring.includes(old)) return;
    w.retiring = w.retiring.filter((r) => r !== old);
    if (old.activityFile && old.activityFile !== w.activityFile) {
      try { rmSync(old.activityFile, { force: true }); } catch { /* best effort */ }
    }
    dlog(`worker '${w.id}' old-code child pid ${old.pid} exited (drained)`);
    finishDrainRemove(w); try { cpuBalancer.rebalance(); } catch { /* #511 best effort */ }
    persist();
    if (!shuttingDown) { try { broadcast(statusFrame(false)); } catch { /* best effort */ } }
  };
  const surgeWorker = (id) => serializeOp(async () => {
    const w = workers.get(id);
    if (!w || w.stopping || shuttingDown || upgrading) return null;
    // #340 review: refuse to surge a worker whose upgrade watchdog-retarget is
    // still outstanding. Surging swaps `w.pid`, so the successor's handoff loop
    // would drop the still-live original from `retargetPending` and could
    // release the predecessor (its watchdog target) mid-job → self-reap.
    if (retargetPending.has(id)) return null;
    let old = null;
    if (w.child && w.pid && isPidAlive(w.pid)) {
      const oldChild = w.child;
      const oldPid = w.pid;
      old = { child: oldChild, pid: oldPid, activityFile: w.activityFile || supervisorWorkerActivityFile(w.id), sinceMs: Date.now(), exited: false, drainSignalledAt: null, stoppingIdle: null, adoptTimer: w.adoptTimer || null, adopted: !!w.adopted };
      old.exitPromise = new Promise((resolve) => {
        const done = () => {
          if (old.exited) return;
          old.exited = true;
          if (old.poll) { try { clearInterval(old.poll); } catch { /* ignore */ } old.poll = null; }
          if (old.adoptTimer) { try { clearInterval(old.adoptTimer); } catch { /* ignore */ } }
          if (typeof oldChild.markExited === 'function') { try { oldChild.markExited(1, null); } catch { /* ignore */ } }
          retiringExited(w, old);
          resolve();
        };
        // #347: keep the exit listener + poll handle on the record so a surge
        // rollback (abandonSurge) can detach them instead of leaking the interval.
        old.onExit = done;
        try { oldChild.once('exit', done); } catch { /* adopted handle */ }
        // An ADOPTED child has no real exit event once it is no longer current
        // (its liveness poll feeds the now-stale death handler) — poll the pid.
        old.poll = setInterval(() => { if (!isPidAlive(oldPid)) done(); }, SUPERVISOR_ADOPT_POLL_MS);
        if (typeof old.poll.unref === 'function') old.poll.unref();
      });
      if (old.adoptTimer) w.adoptTimer = null;
      w.retiring = [...(Array.isArray(w.retiring) ? w.retiring : []), old];
    }
    if (w.restartTimer) { clearTimeout(w.restartTimer); w.restartTimer = null; }
    w.restarts = 0;
    w.adopted = false;
    startWorker(w, { fresh: true });
    w.surgeChild = w.child; // suppress auto-restart until adopted (see handleDeath)
    dlog(`worker '${id}' surged: new-code replacement pid ${w.pid}${old ? ` alongside old pid ${old.pid}` : ''} (awaiting readiness before draining the old child)`);
    return { w, child: w.child, old };
  });
  const waitSurgeReady = async (id, h) => {
    const { w, child } = h;
    await waitForWorkerReady(w, child, reloadReadyTimeoutMsFor(w.args));
    // Ready only when the replacement is STILL this worker's live current child,
    // nobody is stopping it, and its marker proves it polls ≥1 job type.
    const ready = workers.get(id) === w && w.child === child && !w.stopping && !shuttingDown
      && w.pid != null && w.pid === child.pid && child.exitCode === null && child.signalCode === null
      && activityMarkerReadyFor(readWorkerActivity(w.id, w.activityFile), child.pid);
    // Adopted: normal restart-on-death applies from here on.
    if (ready && w.surgeChild === child) w.surgeChild = null;
    return ready;
  };
  const abandonSurge = (id, h, why) => serializeOp(async () => {
    const { w, child, old } = h;
    dlog(`worker '${id}' replacement pid ${child.pid ?? '?'} ${why} within ${reloadReadyTimeoutMsFor(w.args)}ms — keeping the old child serving and aborting the roll`);
    if (w.surgeChild === child) w.surgeChild = null;
    // #340 review: cancel any pending replacement retry BEFORE restoring, so a
    // stale timer can never overwrite the restored child/pid.
    if (w.restartTimer) { clearTimeout(w.restartTimer); w.restartTimer = null; }
    // If a stop/remove/shutdown already owns this worker, do NOT roll back:
    // that operation awaits the old child's retirement (exitPromise) and
    // bookkeeping, which a rollback would detach and hang.
    if (w.stopping || w.removeOnExit || shuttingDown || upgrading || workers.get(id) !== w) return;
    if (!old || old.exited || !isPidAlive(old.pid) || w.child !== child) {
      // No old child to restore: if the replacement is dead and still current,
      // fall back to the ordinary restart so the worker is not left down.
      if (w.child === child && !(w.pid && isPidAlive(w.pid))) startWorker(w);
      return;
    }
    // Revert: the old child becomes current again (its own death handler is
    // live again because `w.child === oldChild`), then kill the replacement —
    // its death handler is now stale and ignores the exit.
    const newFile = w.activityFile;
    w.retiring = (w.retiring || []).filter((r) => r !== old);
    w.child = old.child;
    w.pid = old.pid;
    w.activityFile = old.activityFile;
    if (old.adoptTimer) { w.adoptTimer = old.adoptTimer; old.adoptTimer = null; }
    // #470 review: the restored child is still the predecessor's adopted process.
    w.adopted = !!old.adopted;
    old.exited = true; // detach the retiring watcher
    // #347: clear the retirement pid poll and drop the retiring exit listener —
    // `done` would early-return forever, leaking one interval per failed reload.
    if (old.poll) { try { clearInterval(old.poll); } catch { /* ignore */ } old.poll = null; }
    if (old.onExit && old.child && typeof old.child.removeListener === 'function') {
      try { old.child.removeListener('exit', old.onExit); } catch { /* adopted handle */ }
    }
    old.onExit = null;
    const pid = child.pid;
    if (pid) {
      try { process.kill(pid, 'SIGTERM'); } catch { /* gone */ }
      await waitForChildExit(child, STOP_GRACE_MS);
      if (isPidAlive(pid)) { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
    }
    try { rmSync(newFile, { force: true }); } catch { /* best effort */ }
    persist();
  });
  const drainRetiring = async (w, old) => {
    if (!old || old.exited) return;
    if (!old.drainSignalledAt) {
      old.drainSignalledAt = Date.now();
      dlog(`worker '${w.id}' draining old-code child pid ${old.pid} (replacement pid ${w.pid} is serving)`);
      sendDrainSignal(w, old.pid);
    }
    await old.exitPromise;
  };
  const workerIsIdle = (id) => {
    const w = workers.get(id);
    if (!w || !w.pid || !isPidAlive(w.pid)) return true;
    const act = readWorkerActivity(w.id, w.activityFile);
    if (!act || act.pid !== w.pid) return false; // unknown → treat as busy (bounded surge)
    return !(Array.isArray(act.jobs) && act.jobs.some((j) => j && !j.settlementPending));
  };
  // #340 review: ids of workers with a live old-code child still draining.
  const liveRetiringIds = () => [...workers.values()]
    .filter((w) => (Array.isArray(w.retiring) ? w.retiring : []).some((r) => r && !r.exited && isPidAlive(r.pid)))
    .map((w) => w.id);
  // Stop every retiring (old-code) child — used by shutdown. Graceful: make sure
  // each has been asked to drain and wait for it; force: SIGTERM → SIGKILL.
  const stopRetiring = async (force) => {
    await Promise.all([...workers.values()].flatMap((w) => stopRetiringOf(w, force)));
  };

  // Rolling hot reload across a set of worker ids (#340 surge-then-drain).
  // Streams progress to `sock` (registered as an attach consumer for the
  // interleaved worker events) and ends with a terminal `reloaded` frame.
  // Never clears `supervisor.json` — a reload is not a stop.
  const runReload = async (ids, sock, { surge = 1 } = {}) => {
    reloading = true;
    reloadTargets = [...ids];
    reloadDone = [];
    reloadCurrent = null;
    let res = { adopted: [], failed: [], skipped: [], interrupted: false };
    let crashed = false;
    try {
      if (!shuttingDown) { try { broadcast(statusFrame(false)); } catch { /* best effort */ } }
      res = await runSurgeRoll(ids, {
        isIdle: workerIsIdle,
        surge: async (id) => { reloadCurrent = id; return surgeWorker(id); },
        waitReady: waitSurgeReady,
        abandon: abandonSurge,
        drainOld: (id, h) => drainRetiring(h.w, h.old),
        // A pending upgrade retarget (#340 review) also aborts: the worker is
        // reported SKIPPED (retry the reload once the handoff completes).
        shouldAbort: (id) => shuttingDown || upgrading || retargetPending.has(id) || !workers.has(id) || workers.get(id).stopping === true,
        onAdopted: (id) => {
          reloadDone.push(id);
          if (reloadCurrent === id) reloadCurrent = null;
          broadcast({ type: 'event', event: 'worker-reload', id });
          try { broadcast(statusFrame(false)); } catch { /* best effort */ }
        },
      }, { surge });
    } catch (err) {
      crashed = true;
      dlog(`reload error: ${err?.message || err}`);
    } finally {
      reloading = false;
      reloadCurrent = null;
      reloadTargets = [];
      reloadDone = [];
      if (!shuttingDown && attachClients.size > 0) {
        try { broadcast(statusFrame(false)); } catch { /* best effort */ }
      }
      const failedIds = res.failed.map((f) => f.id);
      const skipped = [...failedIds, ...res.skipped];
      const reloaded = res.adopted;
      // Anything neither adopted nor reported (a crash mid-roll) is skipped too.
      for (const id of ids) if (!reloaded.includes(id) && !skipped.includes(id)) skipped.push(id);
      const interrupted = crashed || res.interrupted || shuttingDown;
      const ok = !interrupted && skipped.length === 0;
      try { sock.write(encodeFrame({ ok, type: 'reloaded', reloaded, skipped, failed: res.failed, interrupted, final: true })); } catch { /* client gone */ }
    }
  };

  // Resolve a target token to worker ids: exact id, else all with that profile.
  const resolveTargets = (target) => {
    const t = String(target || '').trim();
    if (!t) return [];
    if (t === 'all' || t === '*') return [...workers.keys()];
    if (workers.has(t)) return [t];
    return [...workers.values()].filter((w) => w.profile === t).map((w) => w.id);
  };

  // `pub` lets a caller that has already sampled the fleet (e.g. the monitor
  // tick, which needs the snapshot to compute its change signature) reuse that
  // exact snapshot for the frame — so the broadcast payload is guaranteed to
  // match the signature that decided to send it, with no second re-sample.
  const statusFrame = (final, pub) => ({
    ok: true,
    type: 'status',
    daemon: supervisorDaemonDescriptor({ pid: process.pid, startedAt, version: daemonVersion, socket: socketPath, logFile: daemonLogFile, repeatStopSafe: true }),
    // The plugin version currently ON DISK (re-read each call), so `status` can
    // flag when a `nano update` has advanced the code past the running daemon —
    // i.e. a `supervisor reload` would adopt new worker code (and a daemon
    // restart new supervisor code). Best-effort; falls back to the daemon's own.
    pluginVersion: (() => { try { return pluginPackage().version; } catch { return daemonVersion; } })(),
    // #470: credential isolation as the WORKERS see it — computed from the
    // daemon env they inherit, not the env of the CLI rendering the status.
    // Workers adopted across `supervisor upgrade` keep the predecessor's code/env,
    // so the fleet status is unknown until they are reloaded (incl. retiring ones).
    credentialIsolation: fleetCredentialIsolation(credentialIsolationStatus(),
      staleAdoptedWorkerIds(workers.values())),
    // Live rolling-reload progress so `supervisor status` (and the attach
    // view) show a roll that was detached or started by someone else.
    // `inProgress` is the latch; `current` is the worker being drained
    // right now (null between respawn and the next drain); `reloaded` /
    // `targets` / `total` let the renderer print N/M.
    reload: {
      inProgress: reloading,
      current: reloadCurrent,
      targets: reloadTargets,
      reloaded: [...reloadDone],
      total: reloadTargets.length,
    },
    // #309: present only while a rolling daemon upgrade is in flight
    // (`{ state, fromVersion, toVersion, … }`) — the successor polls the old
    // daemon's `upgrade.state === 'quiesced'` through this field before binding
    // the socket, and `supervisor status` renders it as the daemon-roll line.
    ...(currentUpgradeBlock() ? { upgrade: currentUpgradeBlock() } : {}),
    workers: pub || [...workers.values()].map(workerPublic),
    ...(final ? { final: true } : {}),
  });

  let handoffStopState = { persisted: null, abortSent: false };
  const shutdown = async (signal, { force = true } = {}) => {
    // #309 review: a quiesced (mid-upgrade) daemon must NEVER run the shutdown
    // path — it would SIGTERM/SIGKILL the very workers the successor has
    // adopted, and its cleanup would delete the successor's socket and state
    // file. The upgrade's SIGUSR1 handover is this daemon's only exit while
    // quiesced; a signal (SIGTERM/SIGINT/SIGHUP) is logged and ignored so the
    // handoff can finish. The socket `stop` op refuses earlier (the `upgrading`
    // check in handleRequest) and never reaches here.
    if (upgrading) {
      // #361 review: do not LOSE the stop. A service stop that lands mid-handover
      // (the anchor SIGTERMs every daemon child) may kill a successor that has
      // not installed its handlers yet, and our `once` signal handler is already
      // consumed — so record it: a rollback performs it, a handover forwards it.
      if (!pendingUpgradeStop && !handedOver) pendingUpgradeStop = { signal: signal || 'SIGTERM', force };
      // #373: persist the intent ON DISK before any further handover step, keyed
      // to (successor, this predecessor). A rollback reads it back, and if the
      // handover completes but the forward is lost, the successor finds it once
      // this daemon has retired and performs the stop itself.
      if (!handedOver) {
        const succPid = upgradeInfo?.successorPid;
        if (Number.isInteger(succPid) && succPid > 0) {
          const pend = pendingUpgradeStop || { signal: signal || 'SIGTERM', force };
          recordSupervisorPendingStop({ successorPid: succPid, signal: pend.signal, force: pend.force, predecessorPid: process.pid, clearFleet: fleetCleared });
        }
      }
      dlog(`deferring ${signal || 'shutdown request'} — a daemon upgrade owns this daemon (successor pid ${upgradeInfo?.successorPid ?? 'unknown'}); the stop is performed after a rollback or forwarded to the successor on handover`);
      return;
    }
    // #367 review: persist (merge) the stop intent for EVERY request while a
    // handoff predecessor is alive — including a repeat/escalation that lands
    // after the shutdown already started — so the record never goes stale.
    const recordHandoffStop = () => {
      if (predecessorPid != null && predecessorPid !== process.pid && isPidAlive(predecessorPid)) {
        const sig = signal === 'stop' || !signal ? 'SIGTERM' : signal;
        // #376: never count on a rollback honoring a stop we could not persist —
        // stop locally (this shutdown) AND abort the handover by delivering the
        // stop to the predecessor itself.
        // #376 review: a redundant re-write that fails must not escalate a stop
        // already persisted at the same-or-stronger force (the anchor fallback
        // would SIGTERM us back and abort in-flight drains). Only a genuinely
        // unpersisted stop (or a force upgrade we could not record) aborts.
        // #378: idempotent — the abort is signalled at most ONCE per daemon. Under
        // a service anchor the abort goes to the anchor, which forwards the
        // signal back to every child (us included); with the mirror lock still
        // contended the re-entered shutdown would otherwise signal again: a loop.
        handoffStopState = applyHandoffStopRecord(handoffStopState, {
          force,
          record: () => recordSupervisorPendingStop({ successorPid: process.pid, signal: sig, force, predecessorPid, clearFleet: fleetCleared }),
          abort: () => abortHandoverWithStop({ predecessorPid, signal: sig, log: dlog }),
          log: dlog,
        });
      }
    };
    if (shutdownStarted) {
      recordHandoffStop();
      // A shutdown is already running. A `stop --force` arriving mid-DRAIN
      // escalates it: hard-stop every worker still finishing its jobs so the
      // operator isn't stuck waiting. Idempotent — only the first force escalates.
      if (force && draining && !forcing) {
        forcing = true;
        dlog('stop --force received during drain — escalating to hard abort');
        broadcast({ type: 'event', event: 'draining-escalated' });
        await Promise.all([...[...workers.values()].map((w) => forceStopWorker(w)), stopRetiring(true)]);
      }
      return;
    }
    shuttingDown = true;
    shutdownStarted = true;
    draining = !force;
    // #367 escalation: a successor stopped while its predecessor is still alive
    // (handoff not yet retired) RECORDS the stop first, so if this process dies
    // before the predecessor retires, the predecessor's rollback performs the
    // stop instead of reviving the fleet.
    recordHandoffStop();
    // Let any in-flight mutation finish before we snapshot the worker set, so
    // an add/restart racing the shutdown can't leave an orphaned child behind.
    try { await opQueue; } catch { /* mutation already logged */ }
    // #351 review: save the final desired inventory (queued add/remove included)
    // before the stop loop starts removing workers — unless an explicit stop
    // erased it, or an upgrade successor owns the state.
    if (!fleetCleared && !upgrading && !handedOver) writeDesiredFleet();
    dlog(`received ${signal || 'stop'} — ${force ? 'stopping' : 'draining'} ${workers.size} worker(s)`);
    if (!force) broadcast({ type: 'event', event: 'draining', workers: [...workers.values()].map(workerPublic) });
    await Promise.all([...[...workers.keys()].map((id) => stopWorker(id, { force })), stopRetiring(force)]);
    await stopHostMemory();
    if (monitorTimer) { try { clearInterval(monitorTimer); } catch { /* ignore */ } monitorTimer = null; }
    if (quiesceKeepalive) { try { clearInterval(quiesceKeepalive); } catch { /* ignore */ } quiesceKeepalive = null; }
    broadcast({ type: 'event', event: 'daemon-stop' });
    // Terminal frame for every waiting `stop` client (streaming or one-shot).
    // We must FLUSH these before exiting: `process.exit()` does NOT drain pending
    // socket I/O, so an immediate exit can drop the final frame and turn the
    // clean end-of-response the streaming stop client waits for into a bare
    // socket close. `end(frame, cb)` writes the frame then sends FIN, and its
    // callback fires once the bytes are handed off; await them all (with a short
    // timeout guard so a wedged/slow client can't block the exit indefinitely).
    await Promise.all([...stopClients].map((s) => new Promise((resolve) => {
      let done = false;
      const finish = () => { if (!done) { done = true; resolve(); } };
      try {
        const timer = setTimeout(finish, 2000);
        if (typeof timer.unref === 'function') timer.unref();
        s.end(encodeFrame({ ok: true, type: 'stopped', final: true }), () => { clearTimeout(timer); finish(); });
      } catch { finish(); /* client gone */ }
    })));
    try { server.close(); } catch { /* ignore */ }
    if (osPlatform() !== 'win32') { try { rmSync(socketPath, { force: true }); } catch { /* ignore */ } }
    clearSupervisorState();
    // #367: a successor stopped while its handoff is still open (predecessor
    // quiesced, not yet released). The stop already stopped the fleet here, so
    // release the predecessor (SIGUSR1: retire without touching workers) —
    // otherwise it would see this daemon gone, roll back and RESPAWN the fleet
    // the operator just stopped.
    if (predecessorPid != null && predecessorPid !== process.pid && isPidAlive(predecessorPid)) {
      dlog(`stopped during the upgrade handoff — releasing predecessor pid ${predecessorPid} so it retires instead of rolling back`);
      let signalled = false;
      try { process.kill(predecessorPid, 'SIGUSR1'); signalled = true; } catch { /* already gone */ }
      // #367 review: do NOT exit until the predecessor has retired. Its
      // successor-watch polls our pid; if we vanish before its event loop runs
      // the SIGUSR1 handler, it sees a dead successor first, rolls back and
      // respawns the fleet we just stopped. Staying alive keeps that watch quiet
      // until the handover is processed (bounded so a wedged predecessor can't
      // pin this exit forever).
      if (signalled) {
        const gone = await awaitPidExit(predecessorPid, { timeoutMs: SUPERVISOR_HANDOFF_RETIRE_WAIT_MS });
        if (!gone) dlog(`predecessor pid ${predecessorPid} did not retire within ${SUPERVISOR_HANDOFF_RETIRE_WAIT_MS}ms — exiting anyway`);
      }
      // #367 review: a timer (e.g. clearTimer observing the predecessor exit)
      // may have re-persisted supervisor.json during the wait — clear it again.
      clearSupervisorState();
    }
    // #367 escalation: drop the record only once the predecessor is gone; a
    // still-live predecessor needs it to perform the stop on rollback.
    // Cleared on EVERY exit path once the predecessor is gone (not only when this
    // shutdown wrote it), so a record from an earlier boot-window stop can't outlive
    // its handover.
    if (!(predecessorPid != null && isPidAlive(predecessorPid))) clearSupervisorPendingStop({ successorPid: process.pid });
    process.exit(0);
  };

  // #309: quiesce this daemon for an upgrade WITHOUT exiting: stop accepting
  // new control connections (the successor binds the socket the moment our
  // accept loop closes) and latch `upgrading` so mutations and worker respawns
  // are refused. Idempotent — the successor polls until it observes the
  // quiesced state. Attached consoles are destroyed (their daemon is going
  // away). The handoff is then driven by the SUCCESSOR (it retargets the
  // workers' watchdogs and SIGUSR1s this daemon to exit) — this daemon's
  // accept loop is already closed, so it cannot be asked over the socket.
  //
  // Snapshot AFTER the mutation queue drains (#309 review): latching
  // `upgrading` rejects NEW mutations, but one may already be admitted to
  // `opQueue` (e.g. a restart that is mid-respawn). Persisting before that
  // settles would snapshot a half-swapped worker set the successor then adopts
  // — missing the replacement the in-flight restart is about to spawn. So we
  // latch admission synchronously, then AWAIT `opQueue` (exactly as
  // `shutdown()` does) before persisting and reporting `quiesced`.
  let quiescePromise = null;
  // #309 review: the worker-id set captured in the quiesce snapshot. Rollback
  // reconciles the live map against it — the successor owns add/remove while
  // this daemon is quiesced, so a worker the successor removed mid-handoff must
  // stay removed if the handoff rolls back (never resurrected).
  let quiesceSnapshotIds = null;
  const quiesceForUpgrade = (successorPid, successorVersion) => {
    // #309 review: bind the handoff to ONE successor. `doQuiesce` latches
    // `upgrading` only inside its async body, so two prepare-upgrade requests
    // that arrive before the first body's first await both observe
    // `upgrading === false` and would share one quiesce promise — two
    // successors, each believing it owns the bind+adopt, racing for the same
    // socket and fleet. Validate and bind preparation to the FIRST successor
    // pid synchronously (before any await), and reject every other pid until
    // this handoff finishes (handover) or rolls back. The bound successor's
    // own retries (same pid) stay idempotent — they share the promise.
    if (!Number.isInteger(successorPid) || successorPid <= 0) {
      // An unidentifiable caller never earns the binding — without a pid the
      // successor watch cannot run and no retry could ever match the binding.
      const err = new Error('prepare-upgrade requires a valid successor pid');
      err.code = 'UPGRADE_BOUND';
      throw err;
    }
    if (upgrading) {
      const boundTo = upgradeInfo && upgradeInfo.successorPid;
      if (boundTo !== successorPid) {
        const err = new Error(`a daemon upgrade is already bound to successor pid ${boundTo} — refusing a concurrent handoff`);
        err.code = 'UPGRADE_BOUND';
        throw err;
      }
    }
    if (!upgrading || !quiescePromise) quiescePromise = doQuiesce(successorPid, successorVersion);
    return quiescePromise;
  };
  const doQuiesce = async (successorPid, successorVersion) => {
    if (!upgrading) {
      upgrading = true; // latch admission FIRST — rejects new mutations/respawns
      upgradeInfo = { state: 'quiescing', fromVersion: daemonVersion, toVersion: successorVersion ?? null, successorPid, sinceEpochMs: Date.now() };
      dlog(`daemon upgrade: quiescing for successor pid ${successorPid} — control socket accept loop closing, mutations refused`);
      try { server.close(); } catch { /* ignore */ }
      for (const s of [...attachClients]) { try { s.destroy(); } catch { /* ignore */ } }
      // Hold the event loop open until the successor's SIGUSR1 handover (see the
      // quiesceKeepalive declaration) — a no-op tick on a REFERENCED timer.
      if (!quiesceKeepalive) quiesceKeepalive = setInterval(() => {}, SUPERVISOR_ADOPT_POLL_MS);
      // #309 review (no-rollback): watch the successor. If it dies AFTER we
      // quiesced but BEFORE handing over (SIGUSR1), this daemon is left quiesced
      // and unreachable — respawns disabled, accept loop closed, no way for even
      // a later upgrade to reach it. Roll back: re-open the accept loop and
      // unlatch `upgrading` so normal operation (and a retry) resumes.
      armSuccessorWatch(successorPid);
      // Wait for any ALREADY-ADMITTED mutation (e.g. a restart mid-respawn) to
      // settle before snapshotting, so the successor adopts its replacement.
      // #342: log what the quiesce actually waited on, so a handoff that misses
      // the successor's budget names its blocker in the daemon log.
      const tq = Date.now();
      try { await opQueue; } catch { /* mutation already logged */ }
      const tOps = Date.now();
      try { await cpuBalancer.suspend(); } catch { /* #511: drain CPU affinity work before quiescing */ }
      dlog(`daemon upgrade: quiesce waited ${tOps - tq}ms for admitted mutations and ${Date.now() - tOps}ms for the CPU affinity pass`);
      if (!upgrading) { try { cpuBalancer.resume(); } catch { /* ignore */ } return; } // rolled back while draining
      if (liveRetiringIds().length > 0) {
        rollbackFromUpgrade(successorPid, 'old-code children are still draining after a reload');
        const err = new Error(`worker(s) ${liveRetiringIds().join(', ')} still have old-code children draining after a reload — retry the daemon upgrade once they exit`);
        err.code = 'UPGRADE_RETIRING_BUSY';
        throw err;
      }
      upgradeInfo = { ...upgradeInfo, state: 'quiesced' };
      quiesceSnapshotIds = [...workers.keys()];
      // the deliberate quiesce snapshot the successor adopts from. #331 review:
      // fail CLOSED when it cannot be written — never ack `quiesced` over a
      // stale state file; roll back and refuse the handoff instead.
      if (!persist(true)) {
        rollbackFromUpgrade(successorPid, 'the quiesce snapshot could not be written');
        const err = new Error('failed to write the quiesce snapshot — refusing the daemon upgrade (predecessor resumed normal operation)');
        err.code = 'UPGRADE_SNAPSHOT_FAILED';
        throw err;
      }
    }
    quiesced = true;
  };

  // #309 review (no-rollback): while quiesced, poll the successor pid. If it
  // dies before handing over (SIGUSR1), this daemon would otherwise stay
  // quiesced + unreachable forever (accept loop closed, respawns disabled, no
  // listener for even a later upgrade). On detecting a dead successor, roll
  // back: re-open the accept loop and unlatch `upgrading`.
  const armSuccessorWatch = (successorPid) => {
    if (!Number.isInteger(successorPid) || successorPid <= 0) return;
    if (successorWatchTimer) { try { clearInterval(successorWatchTimer); } catch { /* ignore */ } successorWatchTimer = null; }
    successorWatchTimer = setInterval(() => {
      if (!upgrading || handedOver) { try { clearInterval(successorWatchTimer); } catch { /* ignore */ } successorWatchTimer = null; return; }
      if (!isPidAlive(successorPid)) {
        try { clearInterval(successorWatchTimer); } catch { /* ignore */ }
        successorWatchTimer = null;
        rollbackFromUpgrade(successorPid);
      }
    }, SUPERVISOR_ADOPT_POLL_MS);
    if (typeof successorWatchTimer.unref === 'function') successorWatchTimer.unref();
  };

  // Restore normal operation after a successor died mid-handoff: re-listen on
  // the control socket (the successor never bound it, or died holding it) and
  // unlatch `upgrading` so mutations/respawns resume. Best-effort — if the
  // re-listen fails the daemon stays quiesced and logs, but the common case
  // (successor crashed before binding) recovers cleanly.
  const rollbackFromUpgrade = (deadSuccessorPid, reason = null) => {
    if (!upgrading || handedOver) return;
    quiescePromise = null;
    dlog(`daemon upgrade: ${reason ? `${reason} (successor pid ${deadSuccessorPid})` : `successor pid ${deadSuccessorPid} died before handover`} — rolling back: re-opening the control socket and resuming normal operation`);
    upgrading = false;
    quiesced = false;
    upgradeInfo = null; try { cpuBalancer.resume(); } catch { /* #511 */ }
    // Capture the snapshot BEFORE clearing it — the membership reconcile below
    // reads this copy (clearing first made every rollback drop the whole fleet).
    // A null snapshot (quiesce never reached the snapshot point) means there is
    // nothing to reconcile against, so membership is left untouched.
    const rollbackSnapshotIds = quiesceSnapshotIds;
    quiesceSnapshotIds = null;
    if (quiesceKeepalive) { try { clearInterval(quiesceKeepalive); } catch { /* ignore */ } quiesceKeepalive = null; }
    // Re-open the accept loop. The socket path may still be held by the dead
    // successor's listen socket; remove it first (same takeover the successor
    // itself performs), then re-bind.
    if (osPlatform() !== 'win32') { try { rmSync(socketPath, { force: true }); } catch { /* ignore */ } }
    // Same owner-only umask as the initial bind, so the socket is private from
    // creation (no listen()→chmod window for another local user to connect).
    // #338: bind through the shared helper so the re-opened socket's inode is
    // recorded for the ownership check and a bind error is logged, not thrown
    // as an unhandled 'error' event.
    relistenControlSocket('daemon upgrade rollback').then((ok) => {
      if (ok) dlog('daemon upgrade rollback: control socket re-opened — fleet serving normally');
    });
    // #309 review: reconcile the inventory. Respawns were suppressed while
    // quiesced (expired restart timers and death handlers bailed), so reschedule
    // every eligible down worker now — preserving stop/config-failure/removal
    // intent and skipping any with a live process or a pending restart timer.
    // Membership is reconciled against the quiesce snapshot: a worker ABSENT
    // from it was removed through the SUCCESSOR while this daemon was quiesced
    // (the successor owns add/remove during the handoff), so re-adding it here
    // would resurrect a deliberately removed worker.
    // The authoritative handoff inventory is what the SUCCESSOR persisted (it
    // owns add/remove during the handoff): if the state file was last written
    // by the dead successor, its worker list wins; otherwise fall back to our
    // quiesce snapshot (the successor never wrote — nothing was removed).
    let snapshotIds = rollbackSnapshotIds ? new Set(rollbackSnapshotIds) : null;
    try {
      const succState = readSupervisorState();
      if (succState && succState.pid === deadSuccessorPid && Array.isArray(succState.workers)) {
        snapshotIds = new Set(succState.workers.map((x) => x && x.id).filter(Boolean));
      }
    } catch { /* unreadable — keep the snapshot */ }
    for (const id of snapshotIds ? [...workers.keys()] : []) {
      if (!snapshotIds.has(id)) {
        dlog(`daemon upgrade rollback: worker '${id}' is not in the quiesce snapshot (removed through the successor mid-handoff?) — leaving it removed`);
        workers.delete(id);
      }
    }
    // #367 escalation: a stop the dead successor RECORDED (it was stopped and may
    // have stopped the fleet before dying) is this daemon's stop now — perform
    // it, never revive the fleet.
    const recordedStop = readSupervisorPendingStop(deadSuccessorPid, { predecessorPid: process.pid });
    if (recordedStop) {
      dlog(`daemon upgrade rollback: successor pid ${deadSuccessorPid} recorded a ${recordedStop.signal} stop — performing it instead of reviving the fleet`);
      if (!pendingUpgradeStop) pendingUpgradeStop = { signal: recordedStop.signal, force: recordedStop.force };
      // #367 review: an explicit `stop` (no --keep-fleet) on the successor erased
      // the desired fleet; keep that intent so neither the rollback persist() nor
      // the shutdown below recreates fleet.json.
      if (recordedStop.clearFleet) { fleetCleared = true; clearFleetState(); dlog('daemon upgrade rollback: the recorded stop cleared the desired fleet — keeping it cleared'); }
      clearSupervisorPendingStop();
    }
    // #367: a stop deferred during the handover is performed below — never
    // respawn a worker just to stop it again (the fleet is stopped exactly once).
    const stopAfterRollback = !!pendingUpgradeStop;
    for (const w of [...workers.values()]) {
      if (w.restartTimer || (w.pid && isPidAlive(w.pid))) continue;
      if (w.removeOnExit) {
        workers.delete(w.id);
        try { rmSync(w.activityFile || supervisorWorkerActivityFile(w.id), { force: true }); } catch { /* best effort */ }
        dlog(`worker '${w.id}' removed (drained during the aborted upgrade)`);
        continue;
      }
      if (w.stopping || w.configFailed || stopAfterRollback) continue;
      if (w.adoptTimer) { try { clearInterval(w.adoptTimer); } catch { /* ignore */ } w.adoptTimer = null; }
      dlog(`daemon upgrade rollback: worker '${w.id}' was down while quiesced — rescheduling`);
      startWorker(w);
    }
    persist();
    if (pendingUpgradeStop) {
      const { signal, force } = pendingUpgradeStop;
      pendingUpgradeStop = null;
      dlog(`daemon upgrade rollback: performing the ${signal} stop received during the handover`);
      shutdown(signal, { force });
    }
  };

  const handleRequest = async (req, sock) => {
    const op = req && req.op;
    try {
      switch (op) {
        case 'status':
          sock.write(encodeFrame(statusFrame(true)));
          break;
        case 'prepare-upgrade': {
          // #309: a successor daemon (spawned with NANO_SUPERVISOR_UPGRADE=1)
          // asks us to quiesce so it can bind the control socket. Refuse while
          // a worker reload roll or a shutdown owns the fleet — an upgrade on
          // top of either would strand its bookkeeping. Idempotent: the
          // successor polls until it observes the quiesced state. Bound to ONE
          // successor pid (quiesceForUpgrade throws UPGRADE_BOUND for any
          // other) so two racing successors can never both win the fleet.
          if (shuttingDown) { sock.write(encodeFrame({ ok: false, error: 'supervisor is shutting down', final: true })); break; }
          if (reloading) { sock.write(encodeFrame({ ok: false, error: 'a worker reload is in progress — retry the daemon upgrade once it finishes', final: true })); break; }
          // #340 review: old-code children still draining after a surge are not
          // part of the persisted inventory, so a successor could neither adopt
          // nor stop them. Refuse the handoff until every retiring child exits.
          if (!upgrading && liveRetiringIds().length > 0) {
            sock.write(encodeFrame({ ok: false, code: 'UPGRADE_RETIRING_BUSY', error: `worker(s) ${liveRetiringIds().join(', ')} still have old-code children draining after a reload — retry the daemon upgrade once they exit`, final: true }));
            break;
          }
          // #331 review: reject BEFORE quiescing when a live worker predates the
          // `signalReadyAt` stamp — the successor's retarget gate could never
          // signal it, leaving the handoff (and stop/remove) blocked forever.
          if (!upgrading) {
            const incompatible = [...workers.values()]
              .filter((w) => w && w.pid && isPidAlive(w.pid) && workerPredatesSignalReady(readWorkerActivity(w.id, w.activityFile), w.pid))
              .map((w) => w.id);
            if (incompatible.length > 0) {
              sock.write(encodeFrame({ ok: false, code: 'UPGRADE_INCOMPATIBLE_WORKERS', error: `worker(s) ${incompatible.join(', ')} predate the signal-readiness handshake and cannot be handed over — run \`supervisor reload\` first, then retry the daemon upgrade`, final: true }));
              break;
            }
          }
          const onProgress = () => { try { sock.write(encodeFrame({ ok: true, type: 'quiesce-progress', pendingOps, final: false })); } catch { /* ignore */ } };
          quiesceProgressListeners.add(onProgress);
          try {
            await quiesceForUpgrade(Number(req.pid) || null, typeof req.version === 'string' ? req.version : null);
          } catch (err) {
            quiesceProgressListeners.delete(onProgress);
            if (err && err.code === 'UPGRADE_BOUND') { sock.write(encodeFrame({ ok: false, error: err.message, final: true })); break; }
            if (err && err.code === 'UPGRADE_RETIRING_BUSY') { sock.write(encodeFrame({ ok: false, code: err.code, error: err.message, final: true })); break; }
            if (err && err.code === 'UPGRADE_SNAPSHOT_FAILED') { sock.write(encodeFrame({ ok: false, code: err.code, error: err.message, final: true })); break; }
            throw err;
          }
          quiesceProgressListeners.delete(onProgress);
          // Report quiesced only AFTER the mutation queue has drained and the
          // snapshot persisted — the successor binds+adopts off this ack.
          sock.write(encodeFrame({ ok: true, type: 'prepare-upgrade', quiesced: true, final: true }));
          break;
        }
        case 'add': {
          if (shuttingDown) { sock.write(encodeFrame({ ok: false, error: 'supervisor is shutting down', final: true })); break; }
          if (upgrading) { sock.write(encodeFrame({ ok: false, error: 'supervisor daemon upgrade in progress — retry against the successor in a moment', final: true })); break; }
          if (!req.profile) { sock.write(encodeFrame({ ok: false, error: 'add requires a profile', final: true })); break; }
          // A supervised worker's name is supplied out-of-band as `req.name`
          // (which the daemon forwards to the child as `nano work … --name`).
          // A bare `--name` inside the forwarded work args is therefore ambiguous
          // — it would fight the supervisor-assigned id — so reject it here and
          // steer the operator to the dedicated flag.
          // `req.args` comes from untrusted JSON and may be non-array (e.g. a
          // string or object). Coerce to an array of string tokens before
          // scanning/forwarding so a malformed payload yields a clean rejection
          // instead of throwing a generic request error.
          const args = Array.isArray(req.args) ? req.args.filter((a) => typeof a === 'string') : [];
          const badName = args.find((a) => a === '--name' || a === '-n' || /^--name=/.test(a) || /^-n=/.test(a));
          if (badName) { sock.write(encodeFrame({ ok: false, error: 'name a supervised worker with `--name` on `supervisor add`, not inside its work flags', final: true })); break; }
          const stored = readHires()[String(req.profile)];
          if (!stored) { sock.write(encodeFrame({ ok: false, error: `no hire named "${req.profile}"`, final: true })); break; }
          const name = typeof req.name === 'string' ? req.name.trim() : '';
          const w = await serializeOp(() => addWorker(req.profile, args, name));
          sock.write(encodeFrame({ ok: true, type: 'added', worker: workerPublic(w), final: true }));
          break;
        }
        case 'remove': {
          if (shuttingDown) { sock.write(encodeFrame({ ok: false, error: 'supervisor is shutting down', final: true })); break; }
          if (upgrading) { sock.write(encodeFrame({ ok: false, error: 'supervisor daemon upgrade in progress — retry against the successor in a moment', final: true })); break; }
          // #202: `req.force === false` drains each worker (finish in-flight jobs
          // then exit); the default remains a fast force-stop (used by reconcile
          // and interactive remove). A drain-remove returns immediately and the
          // worker disappears from status once it has drained.
          const removeForce = req.force !== false;
          const removed = await serializeOp(async () => {
            // #216: an exact-id request (workforce remove --stop) is validated
            // INSIDE the serialized op against the expected profile and never
            // falls back to profile matching, so a stale ownership snapshot
            // can't hit a re-added different-profile worker or unrelated ones.
            const r = resolveRemoveTargets(req, workers, resolveTargets);
            if (r.error) return r;
            for (const id of r.ids) { await removeWorker(id, { force: removeForce }); noteAdmittedProgress(); }
            return r;
          });
          if (removed.error) { sock.write(encodeFrame({ ok: false, error: removed.error, final: true })); break; }
          sock.write(encodeFrame({ ok: true, type: 'removed', removed: removed.ids, draining: !removeForce, final: true }));
          break;
        }
        case 'restart': {
          if (shuttingDown) { sock.write(encodeFrame({ ok: false, error: 'supervisor is shutting down', final: true })); break; }
          if (upgrading) { sock.write(encodeFrame({ ok: false, error: 'supervisor daemon upgrade in progress — retry against the successor in a moment', final: true })); break; }
          const restarted = await serializeOp(async () => {
            const ids = resolveTargets(req.target);
            for (const id of ids) { await restartWorker(id); noteAdmittedProgress(); }
            return ids;
          });
          sock.write(encodeFrame({ ok: true, type: 'restarted', restarted, final: true }));
          break;
        }
        case 'reload': {
          try { await reloadHostMemory(); } catch { /* best effort (#725/#726: adopt a changed hostMemory config or rotated key) */ }
          // Hot code adoption: rolling graceful drain+respawn so worker children
          // re-read the updated plugin from disk with zero fleet downtime.
          // Accepts a single `target` token (id|profile|all) or a `targets`
          // array (workforce passes its exact owned id list). Streams progress
          // and ends with a terminal `reloaded` frame — draining can take a long
          // time, so this MUST be a streaming op, not a one-shot request.
          if (shuttingDown) { sock.write(encodeFrame({ ok: false, error: 'supervisor is shutting down', final: true })); break; }
          if (upgrading) { sock.write(encodeFrame({ ok: false, error: 'supervisor daemon upgrade in progress — retry against the successor in a moment', final: true })); break; }
          if (reloading) { sock.write(encodeFrame({ ok: false, error: 'a reload is already in progress', final: true })); break; }
          // Reject reload explicitly on Windows BEFORE draining anything. The
          // rolling reload's graceful drain relies on SIGUSR2 (SUPERVISOR_DRAIN_SIGNAL)
          // to quiesce each worker child; Windows cannot deliver SIGUSR2 (Node maps
          // a non-zero signal there to a forceful, SIGKILL-like termination, and the
          // child's `process.once('SIGUSR2')` drain handler never fires), so a
          // "graceful" drain either hard-kills in-flight work or leaves `reloadWorker`
          // waiting forever for a child that was never asked to exit. Fail fast with
          // an actionable message instead of hanging the roll on the first worker
          // (#253 review). `restart`/`stop`+`start` remain the Windows path to adopt
          // new code.
          if (osPlatform() === 'win32') {
            sock.write(encodeFrame({ ok: false, error: 'hot reload is not supported on Windows (its graceful drain relies on SIGUSR2, which Windows cannot deliver) — use `supervisor restart <target>`, or `supervisor stop` + `start`, to adopt new code', final: true }));
            break;
          }
          const raw = Array.isArray(req.targets)
            ? req.targets.flatMap((t) => resolveTargets(t))
            : resolveTargets(req.target);
          const ids = [...new Set(raw)];
          if (ids.length === 0) { sock.write(encodeFrame({ ok: true, type: 'reloaded', reloaded: [], skipped: [], final: true })); break; }
          // Register as an attach consumer so the client also sees the
          // interleaved worker-reload/start events, then send an opening frame
          // and kick the rolling reload asynchronously (don't block the control
          // loop — a `stop`/`status` must still be serviceable meanwhile). Latch
          // `reloading` HERE, before scheduling: `runReload` only sets it once it
          // actually runs on a later tick, so a second `reload` socket arriving
          // in that window would otherwise still see `false` and start a duplicate
          // rolling pass over the same workers. The flag is reset in runReload's
          // `finally`.
          reloading = true;
          reloadTargets = [...ids];
          reloadDone = [];
          reloadCurrent = null;
          attachClients.add(sock);
          sock.write(encodeFrame({ ok: true, type: 'reloading', targets: ids }));
          sock.write(encodeFrame(statusFrame(false)));
          // #340: surge size — request field (`--surge N|all`), else env, else 1.
          const surge = parseReloadSurge(req.surge, parseReloadSurge(process.env[SUPERVISOR_RELOAD_SURGE_ENV], 1));
          setTimeout(() => { runReload(ids, sock, { surge }); }, 0);
          break;
        }
        case 'attach':
          attachClients.add(sock);
          sock.write(encodeFrame(statusFrame(false)));
          break;
        case 'reload-credentials': {
          // #293: tell every worker to re-read its gh auth token (SIGUSR1,
          // async — the still-valid old token is served until the new one
          // atomically lands) WITHOUT draining in-flight jobs — the operator
          // re-logged in and wants
          // the fleet to pick up the fresh credential now, not after a restart.
          // Windows cannot deliver SIGUSR1 (Node terminates the process), so
          // refuse there; the TTL refresh still adopts a rotated token.
          if (osPlatform() === 'win32') {
            sock.write(encodeFrame({ ok: false, error: 'reload-credentials is not supported on Windows (it relies on SIGUSR1, which Windows cannot deliver) — the workers\' TTL refresh still picks up a new token, or use `supervisor restart`', final: true }));
            break;
          }
          const rawCreds = Array.isArray(req.targets)
            ? req.targets.flatMap((t) => resolveTargets(t))
            : resolveTargets(req.target);
          const credIds = [...new Set(rawCreds)];
          const signaled = [];
          const failed = [];
          for (const id of credIds) {
            const w = workers.get(id);
            const alive = !!(w && isPidAlive(w.pid));
            // #293: only signal a worker whose SIGUSR1 (reload) listener is
            // PROVEN installed (reloadCredentialsReady) — otherwise the signal
            // hits Node's default action (start the inspector) and the daemon
            // would wrongly record "reloaded". Skipped workers land in `failed`
            // so `ok` stays honest; they pick up the fresh token at their own
            // startup prime.
            if (!reloadCredentialsReady(w, alive ? readWorkerActivity(id, w.activityFile) : null, alive)) { failed.push(id); continue; }
            try { process.kill(w.pid, 'SIGUSR1'); signaled.push(id); }
            catch { failed.push(id); }
          }
          sock.write(encodeFrame({ ok: failed.length === 0, type: 'credentials-reloaded', signaled, failed, final: true }));
          break;
        }
        case 'stop': {
          // #202: default is a GRACEFUL DRAIN — quiesce workers, let in-flight
          // jobs finish, exit when idle. `req.force` hard-aborts (kill harness,
          // yield jobs) and can also ESCALATE a drain already in progress.
          // #309: a quiesced (mid-upgrade) daemon must never run the stop path —
          // it would SIGTERM/SIGUSR2 the very workers the successor has adopted.
          // The upgrade's own exit path replaces this op for the old daemon.
          if (upgrading) { sock.write(encodeFrame({ ok: false, error: 'supervisor daemon upgrade in progress — the successor owns the fleet now; stop it instead (its pid is in `supervisor status`)', final: true })); break; }
          const force = !!req.force;
          // #309 review: reserve shutdown ownership HERE, synchronously with the
          // acceptance — not 20ms later when the deferred shutdown() runs. An
          // unreserved accept lets a prepare-upgrade squeeze into the defer
          // window and latch `upgrading` first; the shutdown then overtakes the
          // quiesce and SIGTERMs the very workers the successor is adopting.
          // Latching now makes the race impossible in either order: a stop
          // accepted first refuses the upgrade (prepare-upgrade checks
          // `shuttingDown`), and an upgrade quiesced first refuses the stop
          // (the `upgrading` check above).
          //
          // A SECOND stop while one is already reserved is not a fresh shutdown:
          // it only ESCALATES a drain (force) or is a no-op. Never re-latch
          // `draining` here — a force stop arriving during a graceful drain must
          // leave `draining === true` so shutdown()'s escalation branch fires,
          // and a graceful stop during a force stop must not flip it back.
          // #373 review: persist the handoff stop intent FIRST and refuse the
          // stop when that write fails — acknowledging a stop we could not make
          // durable would let a predecessor rollback recreate the fleet.
          const handoffGuard = guardHandoffStop({ predecessorPid, selfPid: process.pid, isAlive: isPidAlive, record: recordSupervisorPendingStop, force, clearFleet: req.keepFleet !== true });
          if (!handoffGuard.ok) { dlog(handoffGuard.error); sock.write(encodeFrame({ ok: false, error: handoffGuard.error, final: true })); break; }
          // Answer on #377: record the accepted (persisted) stop BEFORE it is
          // acknowledged, so shutdown()'s redundant re-write cannot force-abort it.
          if (handoffGuard.persisted) handoffStopState = { ...handoffStopState, persisted: noteHandoffStopPersisted(handoffStopState.persisted, force) };
          if (!shutdownStarted && !shuttingDown) {
            shuttingDown = true;
            draining = !force;
          }
          // #351: an explicit stop stops the FLEET — erase the desired-fleet
          // record so the next start comes up empty — unless the caller asked to
          // keep it (`supervisor stop --keep-fleet`, `supervisor install`). A
          // SIGTERM/SIGINT/SIGHUP never reaches here, so it keeps the record.
          // #373: during an open handoff (this is the successor and the
          // predecessor is still alive) persist the stop intent — clear-fleet
          // included — BEFORE erasing anything, so if this daemon dies in the
          // window before shutdown() runs, the predecessor's rollback performs
          // the stop and keeps the fleet erased instead of recreating it.
          // (Persisted above by guardHandoffStop, before anything was latched.)
          if (req.keepFleet !== true) { fleetCleared = true; clearFleetState(); dlog('explicit stop — desired fleet cleared'); }
          else dlog('explicit stop (--keep-fleet) — desired fleet kept for the next start');
          // #367 review: persist the stop intent BEFORE acknowledging it, so a
          // successor that dies inside the 250ms defer (handoff still open)
          // cannot let the predecessor's rollback revive the fleet.
          if (predecessorPid != null && predecessorPid !== process.pid && isPidAlive(predecessorPid)) recordSupervisorPendingStop({ successorPid: process.pid, signal: 'SIGTERM', force, predecessorPid, clearFleet: fleetCleared });
          attachClients.add(sock);
          stopClients.add(sock);
          sock.write(encodeFrame(force
            ? { ok: true, type: 'stopping', force: true }
            : { ok: true, type: 'draining' }));
          sock.write(encodeFrame(statusFrame(false)));
          // Kick the shutdown asynchronously; don't await it here so the control
          // loop keeps serving (streaming status, accepting a force escalation).
          // The 250ms defer lets a `stop --force` escalation (sent right behind
          // a graceful `stop`, as `stopStream`'s sendAfter does) land and run
          // shutdown's escalation branch BEFORE the drain's body force-stops on
          // its own — preserving the pre-#309 escalation contract now that
          // `shuttingDown` is latched early (see below).
          setTimeout(() => { shutdown('stop', { force }); }, 250);
          break;
        }
        default:
          sock.write(encodeFrame({ ok: false, error: `unknown op "${op}"`, final: true }));
      }
    } catch (err) {
      try { sock.write(encodeFrame({ ok: false, error: String(err && err.message || err), final: true })); } catch { /* ignore */ }
    }
  };

  // Bind the control socket. A stale unix socket file from a crashed daemon
  // would make listen() fail with EADDRINUSE even though nobody is listening;
  // remove it first. In upgrade mode the old daemon has QUIESCED (its accept
  // loop is closed) but its listen socket still holds the path until it exits,
  // so we must unlink + rebind to take over — the same operation, deliberately
  // ordered AFTER the quiesce handshake so we can never steal the socket from a
  // daemon that is still accepting (#309).
  if (osPlatform() !== 'win32') { try { rmSync(socketPath, { force: true }); } catch { /* ignore */ } }

  const server = createServer((sock) => {
    sock.setEncoding('utf8');
    let buf = '';
    // Serialize requests per connection: handleRequest is async and mutates the
    // shared workers map, so a second 'data' event arriving mid-await must not
    // interleave add/remove/restart. Chain each frame onto a per-socket queue.
    let queue = Promise.resolve();
    sock.on('data', (chunk) => {
      buf += chunk;
      // Cap by UTF-8 byte length, not string length: buf is a decoded string
      // whose .length counts UTF-16 code units, so multibyte input could hold
      // far more than SUPERVISOR_MAX_FRAME_BYTES in memory before being dropped.
      if (Buffer.byteLength(buf, 'utf8') > SUPERVISOR_MAX_FRAME_BYTES) {
        dlog(`control connection exceeded ${SUPERVISOR_MAX_FRAME_BYTES} bytes without a complete frame — dropping`);
        try { sock.destroy(); } catch { /* ignore */ }
        buf = '';
        return;
      }
      const { frames, rest } = decodeFrames(buf);
      buf = rest;
      for (const req of frames) {
        queue = queue.then(() => handleRequest(req, sock)).catch((err) => dlog(`request error: ${err?.message || err}`));
      }
    });
    sock.on('close', () => { attachClients.delete(sock); stopClients.delete(sock); });
    sock.on('error', () => { attachClients.delete(sock); stopClients.delete(sock); });
  });

  // #338: control-socket ownership. `socketIdentity` is the file identity (socketPathIdentity) of the path
  // as THIS daemon bound it. A unix listener whose path is unlinked keeps
  // LISTENing on the orphaned inode while every client gets ENOENT — the fleet
  // keeps running but can no longer be reloaded, drained or stopped. A timer
  // (outside an upgrade handoff / shutdown) re-binds a VANISHED path. A path
  // that now names a DIFFERENT live socket belongs to someone else (never
  // stolen); one that names a dead socket is reclaimed.
  let socketIdentity = null;
  let socketCheckTimer = null;
  let relistening = null;
  const recordSocketIdentity = () => {
    if (osPlatform() === 'win32') return;
    try { socketIdentity = socketPathIdentity(lstatSync(socketPath, { bigint: true })); } catch { socketIdentity = null; }
  };
  // `expected` is the dev/ino the caller proved dead (null = expected absent).
  const closeIsSafe = (expected) => {
    if (osPlatform() === 'win32') return true;
    let st;
    try { st = socketPathIdentity(lstatSync(socketPath, { bigint: true })); } catch (err) { return !!(err && err.code === 'ENOENT'); }
    return sameSocketPathIdentity(st, expected) || sameSocketPathIdentity(st, socketIdentity);
  };
  const relistenControlSocket = (why, expected = null) => {
    if (relistening) return relistening;
    relistening = (async () => {
      const win = osPlatform() === 'win32';
      // Close the old (orphaned) handle first. libuv unlinks the bound path
      // NAME on close, so only do it while the path is absent (or already ours
      // and about to be replaced) — never under someone else's socket.
      // #338 review: a replacement listener may have bound the path while the
      // caller's probe was pending, so re-check SYNCHRONOUSLY in the same tick
      // as close(): the path must be absent, ours, or the exact inode the
      // caller proved dead. Otherwise leave the orphaned handle open.
      if (server.listening && !closeIsSafe(expected)) {
        dlog(`${why}: control socket path changed while probing — not closing the old handle under it`);
        return false;
      }
      if (server.listening) {
        await new Promise((resolve) => { try { server.close(() => resolve()); } catch { resolve(); } setTimeout(resolve, 200).unref?.(); });
      }
      // #338 review: an in-flight control connection can complete
      // prepare-upgrade (or a stop) while we awaited close(); the successor
      // may now own the canonical path. Never unlink/rebind after that.
      if (upgrading || handedOver || shuttingDown || shutdownStarted) {
        dlog(`${why}: upgrade/shutdown began while re-binding — leaving the control socket path alone`);
        return false;
      }
      // #338 review: another listener may have bound the path during the
      // close wait. Revalidate: only unlink an ABSENT path or one that is
      // DEFINITIVELY dead; a live or uncertain replacement is left untouched.
      if (!win) {
        // #338 review: capture the probed inode and re-check it SYNCHRONOUSLY
        // in the same tick as rmSync — a successor may unlink the dead file
        // and bind a fresh live listener while the probe is pending.
        const verdict = await reclaimDeadSocketPath(socketPath, probeSocketAlive, () => (upgrading || handedOver || shuttingDown || shutdownStarted));
        if (verdict === 'alive') dlog(`${why}: control socket path was re-bound by another listener during the close wait — leaving it alone`);
        else if (verdict === 'replaced') dlog(`${why}: control socket path was replaced while probing — not unlinking the new socket`);
        if (verdict !== 'absent' && verdict !== 'unlinked') return false;
      }
      const prev = win ? null : process.umask(0o177);
      try {
        await new Promise((resolve, reject) => {
          const onErr = (err) => reject(err);
          server.once('error', onErr);
          server.listen(socketPath, () => { server.removeListener('error', onErr); resolve(); });
        });
        if (!win) { try { chmodSync(socketPath, 0o600); } catch { /* ignore */ } }
        recordSocketIdentity();
        return true;
      } catch (err) {
        dlog(`${why}: failed to re-bind the control socket ${socketPath}: ${err?.message || err}`);
        return false;
      } finally {
        if (!win) { try { process.umask(prev); } catch { /* ignore */ } }
      }
    })().finally(() => { relistening = null; });
    return relistening;
  };
  // Tri-state probe (#338 review): only ENOENT/ECONNREFUSED prove the path is
  // dead. Any other error (e.g. EAGAIN on a full accept queue) or a timeout is
  // 'unknown' — never grounds for unlinking someone else's socket.
  const probeSocketAlive = () => new Promise((resolve) => {
    let done = false;
    const finish = (v) => { if (!done) { done = true; try { c.destroy(); } catch { /* ignore */ } resolve(v); } };
    const c = createConnection(socketPath);
    c.once('connect', () => finish('alive'));
    c.once('error', (err) => finish(err && (err.code === 'ENOENT' || err.code === 'ECONNREFUSED') ? 'dead' : 'unknown'));
    setTimeout(() => finish('unknown'), 1000).unref?.();
  });
  const checkSocketOwnership = async () => {
    if (osPlatform() === 'win32') return;
    if (upgrading || handedOver || shuttingDown || shutdownStarted || relistening) return;
    let st = null;
    try { st = socketPathIdentity(lstatSync(socketPath, { bigint: true })); } catch (err) { if (err && err.code !== 'ENOENT') return; }
    if (sameSocketPathIdentity(st, socketIdentity)) return; // still ours
    if (st) {
      // Someone replaced the path. A LIVE listener there is another owner —
      // leave it. A dead/stale file is reclaimed.
      const probe = await probeSocketAlive();
      if (probe !== 'dead') {
        if (probe === 'unknown') return; // uncertain — retry next tick
        if (!checkSocketOwnership.warned) { checkSocketOwnership.warned = true; dlog(`control socket ${socketPath} is now owned by another listener — not reclaiming it`); }
        return;
      }
    }
    if (upgrading || handedOver || shuttingDown || shutdownStarted) return; // state changed while probing
    dlog(`control socket ${socketPath} ${st ? 'was replaced by a dead socket' : 'vanished from disk'} — re-binding so the daemon stays manageable (#338)`);
    const ok = await relistenControlSocket('socket ownership check', st);
    if (ok) { checkSocketOwnership.warned = false; dlog(`control socket re-bound at ${socketPath}`); }
  };
  const armSocketOwnershipCheck = () => {
    if (osPlatform() === 'win32' || SUPERVISOR_SOCKET_CHECK_MS <= 0 || socketCheckTimer) return;
    socketCheckTimer = setInterval(() => { checkSocketOwnership().catch(() => {}); }, SUPERVISOR_SOCKET_CHECK_MS);
    if (typeof socketCheckTimer.unref === 'function') socketCheckTimer.unref();
  };

  // Create the control socket owner-only from the start. The socket file lives
  // in shared tmpdir(); libuv binds it synchronously inside listen(), so a
  // restrictive umask around that call closes the TOCTOU window where another
  // local user could connect before the chmod below lands. Restore the previous
  // umask immediately after — the listen() bind is synchronous, so no unrelated
  // file creation can interleave. Unix only; on Windows umask/mode are no-ops.
  const isWin = osPlatform() === 'win32';
  const prevUmask = isWin ? null : process.umask(0o177);
  try {
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(socketPath, resolve);
    });
  } catch (err) {
    dlog(`failed to bind control socket ${socketPath}: ${err.message}`);
    process.exit(1);
  } finally {
    if (!isWin) { try { process.umask(prevUmask); } catch { /* ignore */ } }
  }

  // Lock the control socket to the owner so another local user can't drive the
  // supervisor (stop/add/remove). Unix only — Windows named pipes are secured
  // by their own ACLs, not filesystem mode bits. This chmod is now a backstop
  // for the owner-only umask applied around listen() above.
  if (!isWin) {
    try { chmodSync(socketPath, 0o600); } catch (err) { dlog(`could not chmod control socket: ${err.message}`); }
  }
  recordSocketIdentity();
  armSocketOwnershipCheck();

  // #367: `on`, not `once` — shutdown() is idempotent, so a repeated stop (a
  // deferred stop forwarded by a retiring predecessor, a second service stop)
  // can never hit Node's default action and kill the daemon mid-cleanup.
  for (const sig of ['SIGTERM', 'SIGINT', 'SIGHUP']) process.removeListener(sig, bootStopHandler);
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
  // SIGHUP (controlling terminal/session gone) must also drain children rather
  // than let Node's default terminate the daemon and orphan the fleet. SIGKILL
  // and hard crashes still can't run this — the per-worker parent-death
  // watchdog is the backstop for those.
  process.on('SIGHUP', () => shutdown('SIGHUP'));
  // #309: SIGUSR1 is the upgrade handoff's "the successor owns the fleet — exit
  // WITHOUT touching the workers" signal. It is ONLY meaningful after a
  // `prepare-upgrade` quiesce (the successor sends it once it has adopted the
  // workers and retargeted their watchdogs). A SIGUSR1 outside an upgrade must
  // NOT exit (that would strand the fleet with no daemon), so it is ignored
  // unless `upgrading` is latched. Unlike `shutdown`, this path never signals
  // the workers and never clears the state file — the successor owns both now.
  process.on('SIGUSR1', () => {
    // #725 review: a repeated SIGUSR1 after the handover must not cut the bounded telemetry flush short.
    if (!upgrading || handedOver) return;
    dlog(`daemon upgrade: successor confirmed ownership — old daemon (pid ${process.pid}) exiting; workers keep serving`);
    upgradeInfo = upgradeInfo ? { ...upgradeInfo, state: 'handed-over' } : upgradeInfo;
    // #309 review: NO persist here. The quiesce snapshot was this daemon's last
    // canonical write — the successor has since written its own pid + inventory,
    // and any write now would clobber it with the exiting predecessor's state.
    handedOver = true;
    quiesceSnapshotIds = null;
    // #725 review: keep the bounded (3s) telemetry stop's promise and exit only after it settles,
    // so the final flush / discard-count log is not cut off by process.exit().
    const hostMemoryStopped = stopHostMemory().catch(() => {}); // #720: the successor samples now
    if (monitorTimer) { try { clearInterval(monitorTimer); } catch { /* ignore */ } monitorTimer = null; }
    if (quiesceKeepalive) { try { clearInterval(quiesceKeepalive); } catch { /* ignore */ } quiesceKeepalive = null; }
    if (successorWatchTimer) { try { clearInterval(successorWatchTimer); } catch { /* ignore */ } successorWatchTimer = null; }
    // #361: a dedicated status tells the service anchor this exit is a handover
    // retirement, not an operator stop (see runSupervisorServiceAnchor).
    // #361 review: a stop that arrived during the handover belongs to the
    // successor now. Forward it over the control socket (it owns it by now) —
    // never as a signal: if the stop already reached it, its `once` handler is
    // consumed and a second SIGTERM would kill it without draining the fleet.
    // A signal stop keeps the desired fleet, hence keepFleet.
    if (pendingUpgradeStop) {
      const { signal, force } = pendingUpgradeStop;
      pendingUpgradeStop = null;
      dlog(`daemon upgrade: forwarding the ${signal} stop received during the handover to the successor`);
      const successorPid = upgradeInfo?.successorPid;
      forwardStopToSuccessor(socketPath, { force }).then((delivered) => {
        // #367: never lose it. The successor's signal handlers are idempotent
        // (`on`), so a SIGTERM fallback is safe even if it already got one.
        if (!delivered && Number.isInteger(successorPid) && successorPid > 0) {
          dlog(`daemon upgrade: the stop could not be forwarded over the socket — signalling successor pid ${successorPid}`);
          try { process.kill(successorPid, 'SIGTERM'); } catch { /* already gone */ }
        }
      }).finally(() => hostMemoryStopped.finally(() => process.exit(handoverExitCode())));
      return;
    }
    hostMemoryStopped.finally(() => process.exit(handoverExitCode()));
  });
  dlog(`supervisor daemon up (pid ${process.pid}) — control ${socketPath}`);

  // #309: adopt the predecessor's workers. The old daemon quiesced (above) and
  // its last persist() — run when it latched the upgrade — names every worker
  // it owned. Each live pid becomes an adopted worker (polled for liveness;
  // never signaled, so in-flight jobs run undisturbed). Dead pids are dropped
  // with a log line — the fleet after the swap is exactly what survived it.
  if (upgradeMode && predecessorPid != null) {
    // #331 review: adopt from the snapshot the compatibility gate VALIDATED
    // (awaitSnapshotCompat) — never a fresh unchecked read. The gate already
    // refused the handoff when no readable snapshot was available, so
    // `validatedUpgradeSnapshot` is non-null whenever `predecessorPid` is set;
    // the `|| readSupervisorState()` fallback is unreachable defensive cover.
    const prior = validatedUpgradeSnapshot || readSupervisorState();
    const adopted = [];
    fleetRestoring = true;
    for (const rec of (prior && Array.isArray(prior.workers) ? prior.workers : [])) {
      const w = adoptWorker(rec);
      if (w) { adopted.push(w.id); continue; }
      // #309 review: transfer the FULL inventory, not only live pids. A worker
      // the predecessor recorded but that is not alive right now falls into one
      // of three kept categories — dropping it would permanently shrink the
      // fleet (the predecessor refuses respawns once quiesced):
      if (!rec || typeof rec.id !== 'string' || !rec.id) { dlog('upgrade: skipping a worker record with no id'); continue; }
      if (rec.configFailed === true) {
        // Configuration-failed: retained (NOT restarted) so the operator's
        // `configFailed` signal survives the swap and a later fix+restart still
        // targets the same record.
        workers.set(rec.id, {
          id: rec.id, profile: typeof rec.profile === 'string' ? rec.profile : '',
          args: Array.isArray(rec.args) ? rec.args.map(String) : [],
          restarts: Number(rec.restarts) || 0, stopping: rec.stopping === true,
          removeOnExit: rec.removeOnExit === true, lastExit: rec.lastExit ?? null,
          logFile: typeof rec.logFile === 'string' ? rec.logFile : supervisorWorkerLogFile(rec.id),
          configFailed: true, adopted: true, pid: null, child: null,
          startedAt: rec.startedAt || null, spawnedAt: rec.startedAt ? new Date(rec.startedAt).getTime() : Date.now(),
        });
        dlog(`upgrade: retained configuration-failed worker '${rec.id}' (not restarted)`);
        continue;
      }
      if (rec.stopping === true || rec.removeOnExit === true) {
        // Draining for stop/remove: the process is already gone, so the removal
        // completes here — delete the record rather than resurrect it.
        dlog(`upgrade: worker '${rec.id}' was draining for removal and is gone — record dropped`);
        try { rmSync((typeof rec.activityFile === 'string' && dirname(rec.activityFile) === getSupervisorActivityDir()) ? rec.activityFile : supervisorWorkerActivityFile(rec.id), { force: true }); } catch { /* best effort */ }
        continue;
      }
      // Down but eligible (a crash/backoff the predecessor had not yet
      // respawned when it quiesced): reschedule it here so fleet capacity is
      // preserved across the swap.
      dlog(`upgrade: worker '${rec.id}' was down at handoff — rescheduling to preserve fleet capacity`);
      const rw = {
        id: rec.id, profile: typeof rec.profile === 'string' ? rec.profile : '',
        args: Array.isArray(rec.args) ? rec.args.map(String) : [],
        restarts: Number(rec.restarts) || 0, stopping: false, removeOnExit: false,
        lastExit: rec.lastExit ?? null,
        logFile: typeof rec.logFile === 'string' ? rec.logFile : supervisorWorkerLogFile(rec.id),
        configFailed: false, adopted: true,
      };
      workers.set(rw.id, rw);
      startWorker(rw);
      rw.spawnedBySuccessor = true; // its watchdog already guards this daemon
      adopted.push(rw.id);
    }
    fleetRestoring = false; try { cpuBalancer.rebalance(); } catch { /* #511: apply the split to the adopted fleet (starts the timer) */ }
    dlog(`upgrade: adopted ${adopted.length} worker(s) from predecessor pid ${predecessorPid}: ${adopted.join(', ') || '(none)'}`);
    broadcast({ type: 'event', event: 'daemon-adopted', predecessorPid, workers: adopted });

    // Drive the handoff to completion. The old daemon's accept loop is closed
    // (quiesce), so it can no longer be asked over the socket — instead the
    // SUCCESSOR finishes the swap: write each live worker's `.upgrade` sidecar
    // (the successor pid the worker's SIGUSR2 handler reads), SIGUSR2 the
    // workers to retarget their watchdogs here, wait (bounded) for their
    // `watchdogPid` acks, then SIGUSR1 the old daemon so it persists and exits
    // WITHOUT touching the workers. Runs async so the control loop serves
    // immediately; the `upgrade` status block stays 'adopting' until the old
    // daemon is gone.
    (async () => {
      const myPid = process.pid;
      // Every live PREDECESSOR-owned worker stays pending until it has either
      // acked the retarget (`watchdogPid === myPid`) or exited (#309 review).
      // A worker still booting has Node's DEFAULT SIGUSR2 action (terminate)
      // until its handler is up, so it is signalled only once its activity
      // marker proves readiness (finite `readyAt` + matching pid) — but it is
      // NEVER dropped from the wait set, so the predecessor (its watchdog
      // target) is not released under it. Workers this successor spawned
      // itself already guard it and need no retarget.
      const pending = retargetPending;
      for (const id of adopted) {
        const w = workers.get(id);
        if (!w || w.spawnedBySuccessor || !w.pid || !isPidAlive(w.pid)) continue;
        if (w.stopping) {
          // #309 review: already draining (stop/remove) under the predecessor.
          // Its one-shot SIGUSR2 handler was consumed by that drain, so another
          // SIGUSR2 would hit Node's default action and kill its in-flight work.
          // Never write a sidecar or signal it — just keep it pending (its
          // watchdog still guards the predecessor) until it exits.
          pending.set(id, { pid: w.pid, signalled: true, drainOnly: true });
          // #339 review: restore the delivered-drain identity (WITHOUT re-signalling)
          // so the wedge escalation also covers an adopted, already-draining worker.
          // drainSignalledAt stays unset: the worker's drainIdleAt ack alone gates it.
          w.drainSignalledPid = w.pid;
          continue;
        }
        const actFile = w.activityFile || supervisorWorkerActivityFile(w.id);
        // #331: create the activity dir BEFORE writing the sidecar. Under load a
        // still-booting worker may not have written its first activity marker
        // yet, so `supervisor-activity/` can be absent here — and `writeFileSync`
        // does NOT create parent directories. The write then failed with ENOENT
        // (silently swallowed), the sidecar was never written, and the worker's
        // SIGUSR2 handler read a missing sidecar and treated the retarget as a
        // graceful DRAIN — exiting mid-handoff instead of retargeting its
        // watchdog. mkdir first so the retarget instruction actually lands.
        // #331 review: fail CLOSED when the sidecar cannot be written. Without
        // it the worker's SIGUSR2 handler reads no successor pid and DRAINS
        // instead of retargeting, so never signal it: keep it pending (its
        // watchdog still guards the predecessor, which is therefore retained)
        // and report the handoff incomplete via the normal ack deadline.
        const sidecarErr = writeRetargetSidecar(actFile, myPid);
        if (sidecarErr) {
          dlog(`upgrade: could not write retarget sidecar for worker '${id}' (${sidecarErr}) — NOT signalling it yet (a SIGUSR2 without the sidecar would drain it); retrying each poll, predecessor retained`);
          pending.set(id, { pid: w.pid, signalled: false, sidecarPending: true, sidecarLogged: true, actFile });
          continue;
        }
        pending.set(id, { pid: w.pid, signalled: false });
      }
      // Bounded wait first; past the deadline report INCOMPLETE but KEEP
      // monitoring (#309 review) so a late ack / drain still releases the
      // predecessor and its keepalive — a retried upgrade would target this
      // successor, never the retained predecessor.
      // #768: re-armed each time a worker is signalled, acks or exits — at most
      // twice per worker — so workers that ack one after another are not reported
      // as an incomplete handoff.
      const ackDeadline = createQuiesceDeadline({ budgetMs: SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS });
      const outstanding = () => [...pending.values()].reduce((n, p) => n + (p.signalled ? 1 : 2), 0);
      let fewestOutstanding = outstanding();
      recordHandoffProgress(); // adopted: a new phase for the waiting client
      let reportedIncomplete = false;
      while (pending.size > 0) {
        // #367 review: do NOT stop this loop when a graceful shutdown starts —
        // it is the only path that delivers a drain deferred behind a pending
        // retarget/readiness, and shutdown() waits for that worker to exit.
        // Only the final predecessor release below is skipped (shutdown() does it).
        if (!isPidAlive(predecessorPid)) break; // predecessor gone — nothing left to release
        for (const [id, p] of [...pending]) {
          const w = workers.get(id);
          if (!w || w.pid !== p.pid || !isPidAlive(p.pid)) { pending.delete(id); continue; }
          const act = readWorkerActivity(id, w.activityFile);
          if (p.drainOnly) {
            // Draining, not retargeting: a deferred drain request (below) is
            // delivered once the handler is provably installed; then just wait
            // for the exit.
            if (p.drainDeferred && drainSignalReadyFor(act, p.pid)) {
              p.drainDeferred = false;
              deliverDrainOnce(w, p.pid);
            }
            continue;
          }
          if (act && act.pid === p.pid && act.watchdogPid === myPid) {
            pending.delete(id);
            // Retarget landed and the handler re-armed — now deliver any drain
            // that was requested while the retarget was outstanding.
            if (p.drainDeferred) deliverDrainOnce(w, p.pid);
            continue;
          }
          advanceRetargetSignal(p, {
            ready: drainSignalReadyFor(act, p.pid),
            writeSidecar: () => writeRetargetSidecar(p.actFile, myPid),
            signal: () => { try { process.kill(p.pid, SUPERVISOR_DRAIN_SIGNAL); } catch { /* already gone */ } },
            log: (err) => dlog(`upgrade: retarget sidecar retry for worker '${id}' failed (${err})`),
          });
        }
        const left = outstanding();
        if (left < fewestOutstanding) { fewestOutstanding = left; ackDeadline.progress(); recordHandoffProgress(); }
        if (pending.size === 0) break;
        if (!reportedIncomplete && !shutdownStarted && ackDeadline.remainingMs() <= 0) {
          reportedIncomplete = true;
          dlog(`upgrade: ${pending.size} worker(s) have not acked the watchdog retarget and none did for ${SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS}ms (${[...pending.keys()].join(', ')}) — NOT releasing the predecessor yet; handoff INCOMPLETE, still monitoring until they ack or exit`);
          upgradeInfo = { state: 'incomplete', fromVersion: upgradeFromVersion, toVersion: daemonVersion, predecessorPid, unacked: [...pending.keys()], sinceEpochMs: upgradeStartedMs };
          persist();
        }
        await new Promise((r) => setTimeout(r, reportedIncomplete ? SUPERVISOR_ADOPT_POLL_MS : 100));
      }
      // Predecessor gone with entries still pending: deliver deferred drains
      // that are safe now (handler installed and no retarget signal in flight
      // that the drain could be mistaken for). A drain deferred behind an
      // un-acked retarget is logged — signalling now could hit a consumed
      // one-shot handler and kill in-flight work.
      for (const [id, p] of pending) {
        if (!p.drainDeferred || !isPidAlive(p.pid)) continue;
        if (p.drainOnly && drainSignalReadyFor(readWorkerActivity(id, workers.get(id)?.activityFile), p.pid)) {
          deliverDrainOnce(workers.get(id), p.pid);
        } else {
          dlog(`upgrade: deferred drain for worker '${id}' not delivered (retarget unacknowledged or handler not ready) — re-issue stop/remove once it settles`);
        }
      }
      pending.clear();
      if (shutdownStarted) return; // #367: shutdown() releases the predecessor itself
      // Release the old daemon: it persists a final snapshot and exits 0 without
      // touching the workers. If it is already gone (crashed mid-handoff), the
      // workers are still adopted here — nothing more to do.
      if (isPidAlive(predecessorPid)) {
        try { process.kill(predecessorPid, 'SIGUSR1'); } catch { /* already gone */ }
      }
      dlog(`upgrade: handoff complete — successor pid ${myPid} owns the fleet (${daemonVersion})`);
    })().catch((err) => dlog(`upgrade handoff error: ${err?.message || err}`));

    // Clear the status `upgrade` block once the predecessor has actually exited
    // — the roll is complete from then on, and a quiet fleet's status should
    // not carry a stale 'adopting' line forever. Unref'd: it never keeps the
    // daemon alive.
    const clearTimer = setInterval(() => {
      if (!isPidAlive(predecessorPid)) {
        try { clearInterval(clearTimer); } catch { /* ignore */ }
        // #373: a stop the predecessor deferred during the handover (or that
        // reached this daemon mid-handoff) is persisted on disk. If its forward
        // was lost, perform it now that the handover is final — never keep
        // serving a fleet the operator stopped.
        const retiredPid = predecessorPid;
        const recorded = readSupervisorPendingStop(process.pid, { predecessorPid: retiredPid });
        predecessorPid = null;
        if (recorded) {
          clearSupervisorPendingStop({ successorPid: process.pid });
          // #373 review: apply it even when a shutdown is already running — a
          // recorded force stop must escalate an in-progress drain (shutdown()'s
          // escalation branch is idempotent) and a clear-fleet must stick.
          dlog(`upgrade: predecessor pid ${retiredPid} retired with a recorded ${recorded.signal} stop — performing it`);
          if (recorded.clearFleet) { fleetCleared = true; clearFleetState(); }
          shutdown(recorded.signal, { force: recorded.force });
          return;
        }
        // The roll is complete — drop the validated adoption inventory too, so
        // no stale upgrade state outlives the handoff it belonged to.
        validatedUpgradeSnapshot = null;
        clearQuiesceProgress(getSupervisorUpgradeProgressFile(), { successorPid: process.pid }); // a detached client leaves it to us
        // #309 review: a handoff reported INCOMPLETE that later completed (late
        // acks/drains released the predecessor) must not keep reporting
        // 'incomplete' forever — currentUpgradeBlock() returns upgradeInfo first.
        if (upgradeInfo && upgradeInfo.state === 'incomplete') upgradeInfo = null;
        persist();
      }
    }, SUPERVISOR_ADOPT_POLL_MS);
    if (typeof clearTimer.unref === 'function') clearTimer.unref();
  } else {
    // #351: a plain (non-upgrade) start — boot, crash restart, or a service
    // manager restart after SIGTERM — restores the desired fleet. Only an
    // explicit `supervisor stop`/`uninstall` erases fleet.json, so this brings
    // back exactly the workers the operator added (fresh processes; in-flight
    // jobs were yielded on shutdown and resume from their WIP checkpoints).
    const desired = readFleetState();
    if (desired.length > 0) {
      dlog(`restoring ${desired.length} worker(s) from ${SUPERVISOR_FLEET_FILE}`);
      // #351 review: an unreadable/malformed config is NOT proof the hires were
      // deleted — restore every record (a missing hire then surfaces as a
      // configuration failure) instead of erasing the saved fleet.
      let hires = null;
      try { hires = readHiresStrict(); } catch (err) { dlog(`fleet restore: config unreadable (${err?.message || err}) — keeping every saved worker`); }
      fleetRestoring = true;
      for (const rec of desired) {
        if (workers.has(rec.id)) continue;
        if (hires && !hires[rec.profile]) { dlog(`fleet restore: skipping worker '${rec.id}' — no hire named "${rec.profile}"`); continue; }
        const w = {
          id: rec.id, profile: rec.profile, args: rec.args,
          restarts: 0, stopping: false, lastExit: null, logFile: supervisorWorkerLogFile(rec.id),
        };
        workers.set(rec.id, w);
        try { startWorker(w); } catch (err) { dlog(`fleet restore: worker '${rec.id}' failed to start: ${err?.message || err}`); }
      }
      fleetRestoring = false;
    }
  }

  persist();

  // Live-view refresh: periodically re-sample worker activity and push a fresh
  // status to attached consoles, but only when the fleet's observable state
  // actually changed since the last push (idle↔busy, a new/finished job, a
  // restart/exit). This keeps an attached `supervisor` console current without
  // spamming a quiet fleet. The signature always tracks the latest state (even
  // with no clients attached) so an idle-fleet attach — whose snapshot already
  // matches the tracked signature — won't provoke a redundant reprint for
  // everyone on the next tick. (A change that lands in the sub-tick window
  // *between* a tick and a fresh attach can still yield one extra identical
  // frame to the newcomer; that reprint is required to inform the already-
  // attached clients of the change, and is harmless — same content, re-rendered.)
  // Env-gated: NANO_SUPERVISOR_MONITOR_MS=0 disables; otherwise it's the cadence.
  const monitorMs = (() => {
    const raw = process.env.NANO_SUPERVISOR_MONITOR_MS;
    if (raw == null || raw === '') return SUPERVISOR_MONITOR_INTERVAL_MS;
    const n = Number(raw);
    return Number.isFinite(n) && n >= 0 ? Math.floor(n) : SUPERVISOR_MONITOR_INTERVAL_MS;
  })();
  if (monitorMs > 0) {
    // Fold the on-disk plugin version into the monitor signature so a `nano update`
    // that changes ONLY the on-disk package (no worker transition) still repaints
    // attached consoles with the new version + `supervisor reload` hint (#253
    // review). The worker-field signature alone never changes on a version-only
    // bump, so an idle fleet would otherwise hide an available reload until an
    // unrelated worker transition or a manual `status`.
    const monitorSignature = (pub) =>
      `${supervisorStatusSignature(pub)}\u0000${(() => { try { return pluginPackage().version; } catch { return daemonVersion; } })()}\u0000${upgradeStatusSignature(currentUpgradeBlock())}`;
    lastMonitorSig = monitorSignature([...workers.values()].map(workerPublic));
    monitorTimer = setInterval(() => {
      if (shuttingDown) return;
      const pub = [...workers.values()].map(workerPublic);
      const sig = monitorSignature(pub);
      const changed = sig !== lastMonitorSig;
      lastMonitorSig = sig;
      if (changed && attachClients.size > 0) broadcast(statusFrame(false, pub));
    }, monitorMs);
    if (typeof monitorTimer.unref === 'function') monitorTimer.unref();
  }

  // Keep the event loop alive indefinitely; the server holds it, but add an
  // explicit never-resolving guard so a transient server close can't exit us.
  await new Promise(() => {});
}

/**
 * #361 review: hand a stop received mid-handover to the successor over its
 * control socket. Resolves (never rejects) once the successor answers with its
 * first frame, the connection fails, or `timeoutMs` passes — the predecessor
 * only needs the request delivered, not the (streamed) stop to finish.
 */
export function forwardStopToSuccessor(socketPath, { force = true, timeoutMs = 3000 } = {}) {
  return new Promise((resolve) => {
    let done = false;
    let sock = null;
    const finish = (ok) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { sock && sock.destroy(); } catch { /* ignore */ }
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    try {
      sock = createConnection(socketPath);
      sock.on('connect', () => { try { sock.write(encodeFrame({ op: 'stop', force, keepFleet: true })); } catch { finish(false); } });
      // #367 review: success only when a decoded frame CONFIRMS the stop was
      // accepted (ok:true). A refusal (e.g. the successor quiesced for another
      // upgrade answers ok:false) is a failed delivery, so the caller's SIGTERM
      // fallback still runs.
      let buf = '';
      sock.setEncoding('utf8');
      sock.on('data', (chunk) => {
        buf += chunk;
        let frames;
        try { ({ frames, rest: buf } = decodeFrames(buf)); } catch { finish(false); return; }
        for (const f of frames) {
          if (f && f.ok === true && (f.type === 'stopping' || f.type === 'draining' || f.type === 'stopped')) { finish(true); return; }
          if (!f || f.ok === false || f.final === true) { finish(false); return; }
        }
      });
      sock.on('error', () => finish(false));
      sock.on('close', () => finish(false));
    } catch { finish(false); }
  });
}

/**
 * Ensure a daemon is running, spawning it detached if not, and return its
 * running state. Polls the control socket until it answers a status request.
 */
export async function startSupervisorDaemon({ adoptOnly = false } = {}) {
  const existing = runningSupervisor();
  if (existing) return existing;

  const socketPath = getSupervisorSocketPath();
  // The state file may be missing (deleted, cleaned up, or not yet written)
  // while a daemon is still listening on the deterministic socket. Adopt that
  // live daemon instead of spawning a second one that would orphan the
  // original and its workers. When a service was just installed/reparented
  // (adoptOnly), the launchd/systemd-owned daemon may still be booting, so poll
  // the socket up to the connect timeout rather than racing to spawn a second,
  // session-bound daemon that would fight it over the same socket/state.
  const adoptDeadline = adoptOnly ? Date.now() + SUPERVISOR_CONNECT_TIMEOUT_MS : 0;
  for (;;) {
    try {
      const res = await supervisorRequest({ op: 'status' }, { socketPath, timeoutMs: 500, responseTimeoutMs: SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS });
      if (res && res.ok) {
        // Re-persist the adopted daemon's state so subsequent pid-based checks
        // (runningSupervisor()) work immediately, instead of staying broken until
        // some later command happens to heal supervisor.json.
        const adopted = runningSupervisor() || stateFromStatus(res, socketPath);
        try { writeSupervisorState(adopted); } catch { /* best effort */ }
        return adopted;
      }
    } catch { /* no live daemon on the socket yet */ }
    if (Date.now() >= adoptDeadline) break;
    await new Promise((r) => setTimeout(r, 150));
  }

  if (adoptOnly) {
    // A service owns the daemon; never spawn a competing session-bound one —
    // that is exactly the wedge reparenting exists to avoid.
    throw new Error(`supervisor service was installed but its daemon did not become ready (see ${supervisorDaemonLogFile()})`);
  }

  clearSupervisorState(); // clear any stale marker from a dead daemon

  const { exec, entry } = c8ctlInvocation();
  mkdirSync(getSupervisorLogDir(), { recursive: true });
  const logFile = supervisorDaemonLogFile();
  let fd;
  try { fd = openSync(logFile, 'a'); } catch { fd = 'ignore'; }
  // #467: resolve `gh` so the daemon (and its workers) can run gh auth token.
  const ghResolved = withGhOnPath(process.env);
  const ghNote = ghPathNotice(ghResolved);
  if (ghNote) { try { getLogger()[ghNote.level](ghNote.text); } catch { /* best effort */ } }
  const child = spawn(exec, [entry, 'nano', 'supervisor', '__daemon'], {
    env: ghResolved.env,
    detached: true,
    stdio: ['ignore', fd, fd],
  });
  child.unref();
  if (typeof fd === 'number') { try { closeSync(fd); } catch { /* ignore */ } }
  if (typeof child.pid !== 'number') throw new Error('failed to spawn supervisor daemon');


  const deadline = Date.now() + SUPERVISOR_CONNECT_TIMEOUT_MS;
  while (Date.now() < deadline) {
    try {
      const res = await supervisorRequest({ op: 'status' }, { socketPath, timeoutMs: 750, responseTimeoutMs: SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS });
      if (res && res.ok) {
        // The daemon can answer `status` on the socket a beat before it has
        // written supervisor.json. Fall back to the live status response so
        // callers always get a state object with a usable pid.
        return runningSupervisor() || readSupervisorState() || stateFromStatus(res, socketPath);
      }
    } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`supervisor daemon did not become ready (see ${logFile})`);
}

/**
 * #216: daemon-side remove target resolution. `exact` requests must name a
 * live worker id (no profile fallback) whose profile matches `expectProfile`
 * when given; otherwise the legacy id-or-profile resolution applies.
 */
export function resolveRemoveTargets(req, workers, resolveTargets) {
  if (!req || !req.exact) return { ids: resolveTargets(req && req.target) };
  const id = String(req.target || '').trim();
  const w = id ? workers.get(id) : undefined;
  if (!w) return { error: `worker "${id}" is no longer running` };
  if (req.expectProfile != null && w.profile !== req.expectProfile) {
    return { error: `worker "${id}" now runs profile "${w.profile}", expected "${req.expectProfile}" — refusing to remove` };
  }
  return { ids: [id] };
}
