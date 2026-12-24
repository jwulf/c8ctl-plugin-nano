// Issue #779: the engine-guard files a job loads from INSIDE its sandbox.
//
// The plugin is installed under the c8ctl config directory, which also holds
// connection profiles, so operators deny agents read access to it. A preload
// referenced there makes every Node process of the job (the harness's tools, the
// gh/git shims) exit with EACCES before running any code. So before a harness
// starts, the preload, its import and the netguard script are copied to a
// content-addressed directory under the state home (readable by agents, outside
// every job workspace) with read-only files in a read-only directory. The
// directory name is a hash of the installed files, so the copies always match
// the installed plugin version; a mismatching or modified copy is replaced.
//
// The guard is never dropped to make a job work: when the copies cannot be made,
// or Node cannot start with the job's NODE_OPTIONS, the job fails with a
// worker-configuration error and the agent is not run (preflightNodeOptions).

import { createHash, randomUUID } from 'node:crypto';
import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { getStateHome } from './paths.mjs';

/** Installed files copied for in-sandbox use (the preload imports the policy module). */
export const ENGINE_GUARD_ASSET_FILES = ['engine-guard-preload.mjs', 'engine-guard-policy.mjs', 'engine-netguard.py'];

const sourceOf = (name) => fileURLToPath(new URL(`./${name}`, import.meta.url));

/** Default parent directory of the copies. */
export function engineGuardAssetsRoot() { return join(getStateHome(), 'engine-guard'); }

function readSources(sources) {
  const files = ENGINE_GUARD_ASSET_FILES.map((name) => ({ name, data: readFileSync(sources[name] || sourceOf(name)) }));
  const h = createHash('sha256');
  for (const f of files) h.update(f.name).update('\0').update(f.data).update('\0');
  return { files, hash: h.digest('hex').slice(0, 16) };
}

function copyMatches(dir, files) {
  try { return files.every((f) => readFileSync(join(dir, f.name)).equals(f.data)); } catch { return false; }
}

function forceRemove(dir) {
  try { chmodSync(dir, 0o700); } catch { /* gone */ }
  rmSync(dir, { recursive: true, force: true });
}

/**
 * Copy the guard files to `<root>/<hash>/` (files 0444, directory 0555) and return
 * `{ dir, preload, preloadUrl, netguardScript }`. Idempotent; throws when the copy
 * cannot be made (the caller turns that into a worker-configuration error).
 */
export function installEngineGuardAssets({ root = engineGuardAssetsRoot(), sources = {} } = {}) {
  const { files, hash } = readSources(sources);
  const dir = join(root, hash);
  const result = () => {
    const preload = join(dir, 'engine-guard-preload.mjs');
    return { dir, preload, preloadUrl: pathToFileURL(preload).href, netguardScript: join(dir, 'engine-netguard.py') };
  };
  if (existsSync(dir) && copyMatches(dir, files)) return result();
  mkdirSync(root, { recursive: true, mode: 0o755 });
  const stage = join(root, `.stage-${process.pid}-${randomUUID().slice(0, 8)}`);
  mkdirSync(stage, { mode: 0o755 });
  try {
    for (const f of files) {
      writeFileSync(join(stage, f.name), f.data, { mode: 0o444 });
      chmodSync(join(stage, f.name), 0o444);
    }
    chmodSync(stage, 0o555);
    if (existsSync(dir)) {
      if (copyMatches(dir, files)) { forceRemove(stage); return result(); } // a concurrent install won
      forceRemove(dir); // tampered or partial copy
    }
    try { renameSync(stage, dir); }
    catch (e) {
      if (copyMatches(dir, files)) { forceRemove(stage); return result(); }
      throw e;
    }
  }
  catch (e) { forceRemove(stage); throw e; }
  return result();
}

/** Error text for a job whose guard cannot be set up (never an agent failure). */
export function engineGuardConfigError(detail) {
  return `worker configuration error (issue #779): the engine guard cannot load in the job (${String(detail).trim().split('\n').slice(-3).join(' ').slice(0, 600)}); the agent was not run. Check that the agents can read ${engineGuardAssetsRoot()} (the guard is never dropped to let a job run)`;
}

/**
 * The probe's NODE_OPTIONS: `--import=<preloadUrl>` built from the TRUSTED preload URL
 * returned by installEngineGuardAssets, never parsed out of the job's NODE_OPTIONS. A
 * job-controlled entry (setup.env/profile `--import`/`--require`, even one whose file is
 * also named engine-guard-preload.mjs) must never run on the host outside the harness
 * sandbox (PR #780 review). Empty when the job's NODE_OPTIONS does not load that exact
 * preload (no guard to check) or no trusted URL is given.
 */
export function guardOnlyNodeOptions(nodeOptions, preloadUrl) {
  if (typeof preloadUrl !== 'string' || !preloadUrl) return '';
  const tokens = String(nodeOptions || '').match(/(?:[^\s"']+|"[^"]*"|'[^']*')+/g) || [];
  const want = `--import=${preloadUrl}`;
  const unq = (t) => t.replace(/^(--import=)(["'])(.*)\2$/, '$1$3');
  return tokens.some((t) => unq(t) === want) ? want : '';
}

/**
 * Check that Node starts with the guard preload of the job's NODE_OPTIONS before the
 * harness runs. The probe loads only the trusted `preloadUrl` (guardOnlyNodeOptions), so no
 * job-controlled startup module executes on the host. `wrap(line)` puts the check under
 * the kernel guard; with the identity wrap Node is spawned directly (no shell, so
 * Windows cmd.exe quoting never applies). Returns null when fine, else an error string.
 */
export function preflightNodeOptions(env, { preloadUrl, nodePath = process.execPath, wrap, cwd, timeoutMs = 20_000, spawn = spawnSync } = {}) {
  const guardOpts = guardOnlyNodeOptions(env?.NODE_OPTIONS, preloadUrl);
  if (!guardOpts) return null;
  const probeEnv = { ...env, NODE_OPTIONS: guardOpts };
  const opts = { env: probeEnv, cwd, encoding: 'utf8', stdio: ['ignore', 'ignore', 'pipe'], timeout: timeoutMs };
  const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
  const direct = `${q(nodePath)} -e 0`;
  const line = wrap ? wrap(direct) : direct;
  const r = (!wrap || line === direct)
    ? spawn(nodePath, ['-e', '0'], opts)
    : spawn(line, { ...opts, shell: true });
  if (r.error) return engineGuardConfigError(`node preflight: ${r.error.code || r.error.message}`);
  if (r.status !== 0) return engineGuardConfigError(`node -e 0 exited ${r.status ?? r.signal}: ${r.stderr || ''}`);
  return null;
}
