// supervisor-secret-files: the one list of supervisor secret files a host-mode
// agent must not read (issue #729).
//
// Host-mode harnesses run as the same OS user as the supervisor, so file mode
// 0600 does not keep these files from an agent. Only a harness with read
// confinement can enforce the list; see docs/supervisor-secret-files.md.

import { homedir } from 'node:os';
import { delimiter, join, resolve } from 'node:path';
import { getConfigFile } from './config.mjs';
import { getStateHome } from './paths.mjs';

function expand(p) {
  const s = String(p);
  if (s === '~') return homedir();
  if (s.startsWith('~/')) return join(homedir(), s.slice(2));
  return resolve(s);
}

/**
 * Resolve the supervisor secret files from the live config and env. Returns
 * `[{ path, kind }]`, deduplicated by path. Files are listed whether or not
 * they exist yet (a file created later must still be covered).
 *  - `secrets-file`: `<stateHome>/secrets.env` plus any configured secrets file
 *  - `host-memory-key`: the host-memory key file (`NANO_HOST_MEMORY_KEY_FILE` >
 *    config `hostMemory.keyFile` > `<stateHome>/host-memory.key`)
 *  - `config`: `config.json`, when it holds an inline `hostMemory.key`
 */
export function supervisorSecretFiles({ config = {}, env = process.env, stateHome = null, configFile = null, secretsFiles = [] } = {}) {
  const home = stateHome || getStateHome();
  const cfg = config && typeof config === 'object' ? config : {};
  const hm = cfg.hostMemory && typeof cfg.hostMemory === 'object' ? cfg.hostMemory : {};
  const out = [];
  const seen = new Set();
  const add = (p, kind) => {
    if (typeof p !== 'string' || !p.trim()) return;
    const path = expand(p.trim());
    if (seen.has(path)) return;
    seen.add(path);
    out.push({ path, kind });
  };
  add(join(home, 'secrets.env'), 'secrets-file');
  for (const f of Array.isArray(secretsFiles) ? secretsFiles : [secretsFiles]) add(f, 'secrets-file');
  add(env.NANO_HOST_MEMORY_KEY_FILE || hm.keyFile || join(home, 'host-memory.key'), 'host-memory-key');
  if (typeof hm.key === 'string' && hm.key) add(configFile || getConfigFile(), 'config');
  return out;
}

/**
 * Worker-only channel for the daemon's inventory (issue #729 review): the daemon
 * strips `NANO_HOST_MEMORY_KEY_FILE` from worker envs, so it resolves the list
 * itself and passes it here. The worker removes it from `process.env` at start
 * (`takeInheritedSecretFiles`), so harness children never inherit it.
 */
export const SUPERVISOR_SECRET_FILES_ENV = 'NANO_SUPERVISOR_SECRET_FILES';

/** Encode an inventory for `SUPERVISOR_SECRET_FILES_ENV`. */
export function encodeSecretFiles(files) {
  return JSON.stringify((Array.isArray(files) ? files : []).map(({ path, kind }) => ({ path, kind })));
}

/**
 * Read AND delete `SUPERVISOR_SECRET_FILES_ENV` from `env` (in place). Returns
 * the valid `{ path, kind }` entries; malformed input yields `[]`.
 */
export function takeInheritedSecretFiles(env = process.env) {
  const raw = env[SUPERVISOR_SECRET_FILES_ENV];
  delete env[SUPERVISOR_SECRET_FILES_ENV];
  if (typeof raw !== 'string' || !raw) return [];
  let list;
  try { list = JSON.parse(raw); } catch { return []; }
  if (!Array.isArray(list)) return [];
  return list.filter((f) => f && typeof f.path === 'string' && f.path && typeof f.kind === 'string')
    .map(({ path, kind }) => ({ path, kind }));
}

/** Merge inventories, deduplicated by path (first wins). */
export function mergeSecretFiles(...lists) {
  const seen = new Set();
  const out = [];
  for (const l of lists) for (const f of Array.isArray(l) ? l : []) {
    if (!f || seen.has(f.path)) continue;
    seen.add(f.path);
    out.push(f);
  }
  return out;
}

/**
 * nano-coder's launch-time read-deny list (nanobpm/nano-coder#626, >= 1.74.0): paths separated like
 * `PATH`, ADDED to its `[sandbox] deny_read`. Other harnesses and older releases ignore it.
 */
export const DENY_READ_ENV = 'NANO_CODER_SANDBOX_DENY_READ';

/** The files that variable cannot carry: it has no escape for the separator. */
export function undeniableSecretFiles(files) {
  return files.filter((f) => f.path.includes(delimiter));
}

/**
 * Add `files` to `env[DENY_READ_ENV]` (in place). Apply it to the FINAL harness env: paths set by the
 * operator or the job are kept, but none of those layers can drop ours.
 */
export function withLaunchDenyRead(env, files = []) {
  const skip = new Set(undeniableSecretFiles(files));
  const ours = files.filter((f) => !skip.has(f)).map((f) => f.path);
  const theirs = String(env[DENY_READ_ENV] || '').split(delimiter).filter(Boolean);
  const all = [...new Set([...ours, ...theirs])];
  if (all.length) env[DENY_READ_ENV] = all.join(delimiter);
  return env;
}

/**
 * Harnesses that can confine reads at launch. Being listed is not enough: the installed version and its
 * sandbox settings decide (`assessReadConfinement`, work/read-confinement.mjs).
 */
export const READ_CONFINED_HARNESSES = Object.freeze(['nano-coder']);

/**
 * The warning for a host-mode harness that can read supervisor secret files, or null (container sandbox,
 * or a harness checked to be `confined`). `reason` says why a harness that could confine reads does not.
 * @param {{ harness?: string, sandbox?: string, files?: Array<{ path: string, kind: string }>, confined?: boolean, reason?: string | null }} [opts]
 */
export function secretFilesExposureWarning({ harness = '', sandbox = 'none', files = [], confined = false, reason = null } = {}) {
  if (sandbox && sandbox !== 'none') return null;
  let readable = files;
  if (confined && READ_CONFINED_HARNESSES.includes(harness)) {
    readable = undeniableSecretFiles(files);
    reason = `a path containing "${delimiter}" cannot be passed`;
  }
  if (!readable.length) return null;
  return `host-mode harness "${harness}" cannot be told to deny reads of supervisor secret files${reason ? ` (${reason})` : ''}; it runs as this OS user and can read: ${readable.map((f) => f.path).join(', ')} (issue #729; see docs/supervisor-secret-files.md)`;
}
