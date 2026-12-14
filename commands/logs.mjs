// `nano logs`. Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { getLogDir, getLogger } from '../lib/paths.mjs';
import { readState } from '../lib/process.mjs';

// ---------------------------------------------------------------------------
// logs
// ---------------------------------------------------------------------------

export function logsCluster(req) {
  const logger = getLogger();
  const state = readState();

  let files;
  const idArg = req.positional[0];
  if (idArg !== undefined) {
    const id = Number.parseInt(idArg, 10);
    const file = join(getLogDir(), `node-${id}.log`);
    if (!existsSync(file)) {
      logger.error(`No log file for node ${id} at ${file}`);
      process.exit(1);
    }
    files = [file];
  } else if (state && Array.isArray(state.nodes) && state.nodes.length > 0) {
    files = state.nodes.map((n) => n.logFile).filter((f) => existsSync(f));
  } else if (existsSync(getLogDir())) {
    files = readdirSync(getLogDir())
      .filter((f) => f.endsWith('.log'))
      .map((f) => join(getLogDir(), f));
  } else {
    files = [];
  }

  if (files.length === 0) {
    logger.warn('No nano log files found.');
    return;
  }

  const tailArgs = req.follow ? ['-n', '+1', '-F', ...files] : ['-n', '200', ...files];
  const proc = spawn('tail', tailArgs, { stdio: ['ignore', 'inherit', 'inherit'] });
  proc.on('error', (err) => {
    logger.error(`Failed to read logs: ${err.message}`);
    logger.output(`Log files:\n  ${files.join('\n  ')}`);
  });
}
