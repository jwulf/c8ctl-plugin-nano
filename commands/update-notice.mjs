// Passive "update available" notice. Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { UPDATE_CACHE_FILE, UPDATE_CHECK_TTL_MS, UPDATE_NOTIFY_TTL_MS, getStateHome } from '../lib/paths.mjs';
import { pluginPackage } from '../lib/config.mjs';
import { buildNpmInvocation, compareSemver, manualUpdateCommand, pluginInstallInfo } from './update.mjs';

// ---------------------------------------------------------------------------
// Passive "update available" notice. Modelled on npm's update-notifier: the
// actual registry lookup runs in a detached background process (so a command is
// never slowed), and we only print a notice — at most once per day — from a
// cached result. The explicit `c8ctl nano update[ --check]` path is unchanged.
// ---------------------------------------------------------------------------

export function getUpdateCacheFile() {
  return join(getStateHome(), UPDATE_CACHE_FILE);
}

export function readUpdateCache() {
  try {
    return JSON.parse(readFileSync(getUpdateCacheFile(), 'utf8'));
  } catch {
    return {};
  }
}

export function writeUpdateCache(obj) {
  try {
    mkdirSync(getStateHome(), { recursive: true });
    writeFileSync(getUpdateCacheFile(), JSON.stringify(obj));
  } catch {
    /* a best-effort cache; ignore write failures */
  }
}

/**
 * True when the notifier should stay silent: an explicit opt-out, CI, or a
 * non-interactive stdout (piped/scripted), so we never pollute machine-read
 * output or nag in automation.
 */
export function updateNotifierDisabled() {
  if (process.env.NANO_NO_UPDATE_NOTIFIER || process.env.NO_UPDATE_NOTIFIER) return true;
  if (process.env.CI) return true;
  if (!process.stdout.isTTY) return true;
  return false;
}

/**
 * Refresh the cached latest version in the background. Spawns a detached Node
 * process that runs `npm view <name> version` and writes the result to the
 * cache file, then exits — the current command does not wait on it, so the
 * fresh result is used on the *next* invocation.
 */
export function spawnUpdateRefresh(name, cacheFile) {
  // The refresh runs in a detached bare-node child that has no host runtime, so
  // it cannot use c8ctl.npm. Resolve the portable npm invocation here (single
  // source of truth) and bake the decided command into a generic runner in the
  // child — the child makes no platform decision of its own.
  let inv;
  try {
    inv = buildNpmInvocation(['view', name, 'version']);
  } catch {
    return; /* unsafe argument for cmd.exe; skip this cycle */
  }
  const script =
    'const{execFileSync,execSync}=require("child_process");' +
    'const{readFileSync,writeFileSync}=require("fs");' +
    `const cmd=${JSON.stringify(inv.command)},args=${JSON.stringify(inv.args)},shell=${JSON.stringify(inv.shell)};` +
    `let prev={};try{prev=JSON.parse(readFileSync(${JSON.stringify(cacheFile)},"utf8"))}catch{}` +
    'const out=Object.assign({},prev,{lastCheck:Date.now()});' +
    'try{' +
    'const o=shell' +
    '?execSync([cmd,...args].join(" "),{stdio:["ignore","pipe","pipe"],encoding:"utf8"})' +
    ':execFileSync(cmd,args,{stdio:["ignore","pipe","pipe"],encoding:"utf8",shell:false});' +
    'out.latest=String(o||"").trim()' +
    '}catch{}' +
    `try{writeFileSync(${JSON.stringify(cacheFile)},JSON.stringify(out))}catch{}`;
  try {
    const child = spawn(process.execPath, ['-e', script], { detached: true, stdio: 'ignore' });
    child.unref();
  } catch {
    /* if we can't spawn, just skip this cycle */
  }
}

export function printUpdateNotice(name, current, latest) {
  const manual = manualUpdateCommand(name, pluginInstallInfo()).trim();
  const lines = [
    '',
    `╭─ Update available: ${name} v${current} → v${latest}`,
    '│  A newer nano release (plugin + bundled server) is published on npm.',
    '│  Install it:  c8ctl nano update',
    `│  Or manually: ${manual}`,
    '╰─ Then restart any running cluster: c8ctl nano restart',
    '',
  ];
  // stderr so it never corrupts parseable stdout.
  for (const l of lines) console.error(l);
}

/**
 * Best-effort, non-blocking update check run at the end of a command. Triggers
 * a background registry refresh when the cache is stale, and prints a notice
 * (at most once per day) when the cached latest version is newer than installed.
 */
export function maybeNotifyUpdate(subcommand) {
  try {
    if (updateNotifierDisabled()) return;
    if (subcommand === 'update') return; // the explicit command reports its own state
    const { name, version: current } = pluginPackage();
    if (!current || current === '0.0.0-dev') return;

    const cacheFile = getUpdateCacheFile();
    const cache = readUpdateCache();
    const now = Date.now();

    if (!cache.lastCheck || now - cache.lastCheck > UPDATE_CHECK_TTL_MS) {
      try {
        mkdirSync(getStateHome(), { recursive: true });
      } catch {
        /* ignore */
      }
      spawnUpdateRefresh(name, cacheFile);
    }

    const latest = cache.latest;
    if (!latest || compareSemver(current, latest) >= 0) return;
    if (cache.lastNotified && now - cache.lastNotified <= UPDATE_NOTIFY_TTL_MS) return;

    printUpdateNotice(name, current, latest);
    writeUpdateCache({ ...cache, lastNotified: now });
  } catch {
    /* the notifier must never break a command */
  }
}
