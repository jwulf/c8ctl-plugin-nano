// supervisor-secret-files: the one list of supervisor secret files a host-mode
// agent must not read (issue #729).
//
// Host-mode harnesses run as the same OS user as the supervisor, so file mode
// 0600 does not keep these files from an agent. Only a harness with read
// confinement can enforce the list; see docs/supervisor-secret-files.md.

import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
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

/** Harnesses that confine reads at launch. None yet: see nanobpm/nano-coder#620. */
export const READ_CONFINED_HARNESSES = Object.freeze([]);

/**
 * The once-per-worker warning for a host-mode harness that cannot be told to
 * deny reads of the supervisor secret files, or null (container sandbox, or a
 * confined harness).
 */
export function secretFilesExposureWarning({ harness, sandbox = 'none', files = [] } = {}) {
  if (sandbox && sandbox !== 'none') return null;
  if (READ_CONFINED_HARNESSES.includes(String(harness || ''))) return null;
  if (!files.length) return null;
  return `host-mode harness "${harness}" cannot be told to deny reads of supervisor secret files; it runs as this OS user and can read: ${files.map((f) => f.path).join(', ')} (issue #729; see docs/supervisor-secret-files.md)`;
}
