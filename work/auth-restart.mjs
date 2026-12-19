// #502: supervised auth recovery handoff. While the engine rejects the worker's
// credential, a c8ctl profile change drains the worker (the supervisor respawns
// it with a client built from the updated profile). A marker beside the activity
// file tells the respawned worker to log the recovery once its first activation
// succeeds. Raw JS, no imports from the entry.
import { existsSync, rmSync, writeFileSync } from 'node:fs';

export function authRestartMarkerPath(activityFile) {
  return activityFile ? `${activityFile}.auth-restart` : null;
}

export function createAuthRestartHandoff({ activityFile, logger, workerEngine = null, profileChanged, isStopped = () => false }) {
  const marker = authRestartMarkerPath(activityFile);
  let requestRestart = null;
  let requested = false;
  const clearMarker = () => { try { if (marker) rmSync(marker, { force: true }); } catch { /* best effort */ } };
  return {
    marker,
    pendingAuthRecovery: !!marker && existsSync(marker),
    onAuthRecovered: (info) => {
      if (!info?.reportedByTransition) logger.info(`engine auth ok again${workerEngine ? ` (${workerEngine})` : ''} — activations succeeding with the updated profile`);
      clearMarker();
    },
    setRequestRestart(fn) { requestRestart = fn; },
    // Called on every health tick after engineHealth.check().
    tick(engineHealth) {
      if (requested || isStopped() || !engineHealth.isAuthRejected() || !profileChanged()) return;
      requested = true;
      // Standalone `nano work` (no supervisor activity file): nothing would respawn
      // us, so draining would stop the worker for good. Ask the operator to restart.
      if (!activityFile) {
        logger.warn('c8ctl profile changed while the engine rejected its credential — restart this `nano work` process to use the updated profile');
        return;
      }
      if (typeof requestRestart !== 'function') { requested = false; return; }
      try { writeFileSync(marker, String(Date.now()), { mode: 0o600 }); } catch { /* best effort */ }
      logger.info('c8ctl profile changed while the engine rejected its credential — draining this worker so the supervisor restarts it with the updated profile');
      try { requestRestart(); } catch (err) { requested = false; clearMarker(); logger.warn(`auth restart drain failed: ${err?.message || err}`); }
    },
  };
}
