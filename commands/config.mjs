// `nano set` / `nano unset` / `nano config`. Moved from c8ctl-plugin.js.

import { existsSync } from 'node:fs';
import { isAbsolute, resolve as resolvePath } from 'node:path';
import { readBundledBinaryInfo } from '../lib/runtime.mjs';
import { expandHome, getDataDir, getLogDir, getLogger, getStateHome } from '../lib/paths.mjs';
import { binaryOverride, ensureWorkspace, getConfigFile, getWorkspaceDir, readConfig, resolveBinary, writeConfig } from '../lib/config.mjs';
import { liveNodeCount, readState } from '../lib/process.mjs';

// ---------------------------------------------------------------------------
// set / config — persistent user settings (binary path, workspace location)
// ---------------------------------------------------------------------------

export const SETTING_ALIASES = {
  bin: 'binary',
  binary: 'binary',
  'model-dir': 'workspaceDir',
  'models-dir': 'workspaceDir',
  workspace: 'workspaceDir',
  'workspace-dir': 'workspaceDir',
};

export function setConfig(req) {
  const logger = getLogger();
  const key = req.positional[0];
  const value = req.positional[1];

  if (!key || !Object.hasOwn(SETTING_ALIASES, key)) {
    logger.error('Usage: c8ctl nano set <bin|model-dir> <path>');
    logger.info('Settings:');
    logger.info('  bin <path>        Path to the nanobpmn server binary');
    logger.info('  model-dir <path>  Workspace root holding models/ and workers/');
    process.exit(1);
  }
  if (!value) {
    logger.error(`Please provide a value: c8ctl nano set ${key} <path>`);
    process.exit(1);
  }

  const field = SETTING_ALIASES[key];
  const expanded = expandHome(value);
  const abs = isAbsolute(expanded) ? expanded : resolvePath(process.cwd(), expanded);

  if (field === 'binary' && !existsSync(abs)) {
    logger.error(`Binary not found at ${abs}`);
    process.exit(1);
  }

  const cfg = readConfig();
  cfg[field] = abs;
  writeConfig(cfg);

  logger.info(`Set ${field} = ${abs}`);
  if (field === 'workspaceDir') {
    ensureWorkspace();
    logger.info('Created models/ and workers/ subdirectories.');
    const running = readState();
    if (running && liveNodeCount(running) > 0) {
      logger.warn('A cluster is running — restart it for the new workspace to take effect.');
    }
  }
}

/**
 * Clear a configured setting so resolution falls back to the default. The
 * headline use is `unset bin`: after `set bin <path>` pins a self-managed
 * binary (source 'configured', which disables self-update), clearing it lets
 * the plugin fall back to the managed npm platform package — i.e. back on the
 * release train. `unset model-dir` returns the workspace to its default.
 */
export function unsetConfig(req) {
  const logger = getLogger();
  const key = req.positional[0];

  if (!key || !Object.hasOwn(SETTING_ALIASES, key)) {
    logger.error('Usage: c8ctl nano unset <bin|model-dir>');
    logger.info('Settings:');
    logger.info('  bin        Clear the custom server binary (back to the managed/release binary)');
    logger.info('  model-dir  Clear the custom workspace dir (back to the default)');
    process.exit(1);
  }

  const field = SETTING_ALIASES[key];
  const cfg = readConfig();
  const prev = cfg[field];
  const wasSet = prev !== undefined && prev !== null && prev !== '';
  const label = field === 'binary' ? 'custom binary override' : 'custom workspace override';

  if (!wasSet) {
    logger.info(`No ${label} is configured — nothing to clear.`);
  } else {
    delete cfg[field];
    writeConfig(cfg);
    logger.info(`Cleared ${label} (was ${prev}).`);
  }

  if (field === 'binary') {
    // Report what resolves now, so the operator can see they are back on the
    // managed release train (or what still overrides it).
    try {
      const r = resolveBinary({});
      logger.info(`Now using: ${r.path} (${r.from}).`);
      if (r.source === 'managed-npm') {
        logger.info('Back on the managed release train — "c8ctl nano update" now tracks the published release.');
      } else if (r.source === 'configured') {
        logger.warn('Still pinned by NANOBPMN_BINARY in your environment; unset that to use the managed binary.');
      }
    } catch (err) {
      logger.warn(`No binary resolves now: ${err instanceof Error ? err.message : err}`);
      // Still overridden by a missing NANOBPMN_BINARY: a reinstall would not help.
      const override = binaryOverride({});
      if (override) logger.info(override.remedy);
      else logger.info('Reinstall the plugin to fetch the managed platform binary, or set one again with "c8ctl nano set bin <path>".');
    }
  } else if (field === 'workspaceDir') {
    logger.info(`Workspace is now the default: ${getWorkspaceDir()}.`);
    const running = readState();
    if (running && liveNodeCount(running) > 0) {
      logger.warn('A cluster is running — restart it for the new workspace to take effect.');
    }
  }
}

export function showConfig() {
  const cfg = readConfig();
  console.log('Nano plugin configuration:');
  console.log('');
  console.log(`  state home   ${getStateHome()}`);
  console.log(`  binary       ${cfg.binary || '(auto-detect: $NANOBPMN_BINARY, managed platform package, or repo build)'}`);
  const override = binaryOverride({});
  if (override && !override.exists) {
    console.log(`               MISSING: no file at ${override.path} (from ${override.from})`);
    console.log(`               ${override.remedy}`);
  }
  const bundled = readBundledBinaryInfo();
  if (bundled) {
    const at = bundled.commit && bundled.commit !== 'unknown' ? ` (${bundled.commit})` : '';
    console.log(`  bundled nano ${bundled.version}${at}`);
  }
  console.log(`  workspace    ${getWorkspaceDir()}${cfg.workspaceDir ? '' : '  (default)'}`);
  console.log(`  data dir     ${getDataDir()}`);
  console.log(`  log dir      ${getLogDir()}`);
  console.log('');
  console.log(`  config file  ${getConfigFile()}`);
  console.log('');
  console.log('  Change with: c8ctl nano set bin <path> | c8ctl nano set model-dir <path>');
  console.log('  Clear with:  c8ctl nano unset bin | c8ctl nano unset model-dir');
}
