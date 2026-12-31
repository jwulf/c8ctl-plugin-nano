// How a process is recognised as part of one job: the env tags every host harness is started with, and a
// cwd inside the job's workspace. Shared by the process sweeps (work/job-sweep.mjs) and the memory watchdog
// (lib/memory-limits.mjs).

import { realpathSync } from 'node:fs';
import { resolve as resolvePath, sep } from 'node:path';

export const JOB_RUN_ENV = 'NANO_JOB_RUN';
export const JOB_OWNER_ENV = 'NANO_JOB_OWNER';

/** Parse `ps -Aww -o pid=,command=` lines into pid → command (arguments only). */
export function parsePsCommands(text) {
  const map = new Map();
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/^\s*(\d+) (.*)$/) || line.match(/^\s*(\d+)\s+(.*)$/);
    if (m) map.set(Number(m[1]), m[2]);
  }
  return map;
}

/**
 * The environment part of a process's `ps -AEww` command (`full`): what follows its plain command (`cmd`, from
 * `ps -Aww`). Null when the two cannot be told apart: no plain command, or one that is not a whole-word prefix
 * of `full` because the command line changed between the two listings.
 */
export function psEnvPart(full, cmd) {
  if (typeof full !== 'string' || typeof cmd !== 'string' || !cmd || !full.startsWith(cmd)) return null;
  const env = full.slice(cmd.length);
  return !env || /^\s/.test(env) ? env : null;
}

/**
 * Parse `ps -AEww -o pid=,command=` lines (BSD: the environment is appended to
 * the command). Tags are read ONLY from the environment part, which is what
 * follows the same pid's plain command (`commands`, from `ps -Aww` without -E):
 * a process that merely MENTIONS `NANO_JOB_RUN=` in its arguments is never
 * tagged. When the plain command is unknown or is not a prefix of the -E line,
 * the environment cannot be separated and the process is left untagged (fail
 * closed: it can still match by cwd, never by a tag it may not carry).
 */
export function parsePsEnvTags(text, commands) {
  const map = new Map();
  const runRe = new RegExp(`(?:^|\\s)${JOB_RUN_ENV}=(\\S+)(?=\\s|$)`);
  const ownerRe = new RegExp(`(?:^|\\s)${JOB_OWNER_ENV}=(\\d+)(?=\\s|$)`);
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/^\s*(\d+) (.*)$/);
    if (!m) continue;
    const pid = Number(m[1]);
    const envPart = psEnvPart(m[2], commands instanceof Map ? commands.get(pid) : undefined);
    if (envPart === null) continue;
    const run = envPart.match(runRe);
    if (!run) continue;
    const owner = envPart.match(ownerRe);
    map.set(pid, { runTag: run[1], owner: owner ? owner[1] : null });
  }
  return map;
}

/** Parse `lsof -d cwd -Fpn` records into pid → cwd. */
export function parseLsofCwd(text) {
  const map = new Map();
  let cur = null;
  for (const line of String(text || '').split('\n')) {
    if (line[0] === 'p') cur = Number(line.slice(1));
    else if (line[0] === 'n' && cur != null) { map.set(cur, line.slice(1)); cur = null; }
  }
  return map;
}

export function workspaceRoots(workspaceDir, realpath = realpathSync) {
  if (typeof workspaceDir !== 'string' || !workspaceDir) return [];
  const lexical = resolvePath(workspaceDir);
  let physical = lexical;
  try { physical = realpath(lexical); } catch { /* missing dir → lexical only */ }
  return physical === lexical ? [lexical] : [physical, lexical];
}

export function cwdInRoots(cwd, roots) {
  if (typeof cwd !== 'string' || !cwd) return false;
  return roots.some((root) => cwd === root || cwd.startsWith(root.endsWith(sep) ? root : root + sep));
}
