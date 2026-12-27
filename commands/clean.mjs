// `nano clean`. Moved from c8ctl-plugin.js.

import { existsSync, rmSync } from 'node:fs';
import { getDataDir, getLogDir, getLogger } from '../lib/paths.mjs';
import { getWorkspaceDir } from '../lib/config.mjs';
import { clearState, liveNodeCount, readState } from '../lib/process.mjs';
import { getTopologyFile, removeTopology } from '../lib/cluster-topology.mjs';
import { purgeXmlCache } from './cluster.mjs';

// ---------------------------------------------------------------------------
// clean — wipe engine data (journal/snapshots/spill) + logs from disk. The
// persistent workspace (models/workers) is deliberately preserved.
// ---------------------------------------------------------------------------

export function cleanCluster(req) {
  const logger = getLogger();
  const state = readState();

  if (state && liveNodeCount(state) > 0) {
    logger.error(
      `Refusing to clean while ${liveNodeCount(state)} node(s) are running. ` +
        `Stop the cluster first: c8ctl nano stop`,
    );
    process.exit(1);
  }

  // Stopped cluster with leftover state — clear the stale marker too.
  if (state) clearState();

  const dataDir = getDataDir();
  const logDir = getLogDir();
  let removed = 0;

  if (existsSync(dataDir)) {
    rmSync(dataDir, { recursive: true, force: true });
    logger.info(`Removed engine data: ${dataDir}`);
    removed++;
  }
  purgeXmlCache();
  if (existsSync(logDir)) {
    rmSync(logDir, { recursive: true, force: true });
    logger.info(`Removed logs: ${logDir}`);
    removed++;
  }

  // The multi-host topology outlives the data: a wiped node rejoins its peers with a plain start.
  if (req.topology) {
    if (removeTopology()) logger.info('Forgot the stored multi-host topology.');
  } else if (existsSync(getTopologyFile())) {
    logger.info('Multi-host topology kept: a plain "c8ctl nano start" starts the same node again, empty (--topology forgets it).');
  }

  if (removed === 0) {
    logger.info('Nothing to clean — no engine data or logs on disk.');
  } else {
    logger.info(`Workspace preserved: ${getWorkspaceDir()} (models/, workers/)`);
  }

  if (req.workspace) {
    const ws = getWorkspaceDir();
    if (existsSync(ws)) {
      rmSync(ws, { recursive: true, force: true });
      logger.warn(`Removed workspace (models + workers): ${ws}`);
    }
  }
}
