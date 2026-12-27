// `nano pause` / `nano resume`. Moved from c8ctl-plugin.js.

import { getLogger } from '../lib/paths.mjs';
import { isPidAlive, readState, writeState } from '../lib/process.mjs';

// ---------------------------------------------------------------------------
// pause / resume — freeze or resume a node to simulate a node failing and
// coming back online. SIGSTOP halts the process (uncatchable, like a hang or
// network partition); SIGCONT resumes it. The node keeps its PID and on-disk
// state, so this exercises Raft failover/recovery without a real restart.
// ---------------------------------------------------------------------------

export function controlNode(req, { signal, verb, paused }) {
  const logger = getLogger();

  // pause/resume rely on SIGSTOP/SIGCONT, which are POSIX-only. On Windows
  // Node throws "Unknown signal: SIGSTOP" from process.kill, so fail fast with
  // a clear message instead of a raw crash (see nano-bpm#390).
  if (process.platform === 'win32') {
    logger.error(
      `"c8ctl nano ${verb}" isn't supported on Windows yet — it relies on ` +
        `SIGSTOP/SIGCONT, which Windows doesn't have. To simulate a node ` +
        `failing and recovering, use "c8ctl nano stop <id>" then ` +
        `"c8ctl nano start" instead.`,
    );
    process.exit(1);
  }

  const state = readState();

  if (!state || !Array.isArray(state.nodes) || state.nodes.length === 0) {
    logger.error('No c8ctl-managed cluster is running. Start one with "c8ctl nano start <nodes>".');
    process.exit(1);
  }

  const nodeIds = state.nodes.map((n) => n.id).join(', ');
  const exampleId = state.nodes[0].id;
  // A multi-host cluster has exactly one node on this host.
  const idArg = req.positional[0] ?? (state.multiHost ? String(exampleId) : undefined);
  if (idArg === undefined) {
    logger.error(`Specify a node id, e.g. "c8ctl nano ${verb} ${exampleId}". Running nodes: [${nodeIds}]`);
    process.exit(1);
  }

  const id = Number.parseInt(idArg, 10);
  const node = Number.isFinite(id) ? state.nodes.find((n) => n.id === id) : undefined;
  if (!node) {
    logger.error(`No node "${idArg}" in the running cluster. Running nodes: [${nodeIds}]`);
    process.exit(1);
  }

  if (!isPidAlive(node.pid)) {
    logger.error(`Node ${id} (pid ${node.pid}) is not running — cannot ${verb} it.`);
    process.exit(1);
  }

  if (paused && node.paused) {
    logger.warn(`Node ${id} is already paused.`);
    return;
  }
  if (!paused && !node.paused) {
    logger.warn(`Node ${id} is not paused — nothing to resume.`);
    return;
  }

  try {
    process.kill(node.pid, signal);
  } catch (err) {
    logger.error(`Failed to ${verb} node ${id} (pid ${node.pid}): ${err.message}`);
    process.exit(1);
  }

  node.paused = paused;
  writeState(state);

  if (paused) {
    logger.info(
      `Paused node ${id} (pid ${node.pid}, ${node.url}) — sent SIGSTOP. ` +
        `The process is frozen; resume it with "c8ctl nano resume ${id}".`,
    );
  } else {
    logger.info(`Resumed node ${id} (pid ${node.pid}, ${node.url}) — sent SIGCONT.`);
  }
}
