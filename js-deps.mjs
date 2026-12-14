// JS dependency pre-install (issue #507).
//
// A provisioned workspace with a lockfile but no node_modules reaches the agent
// unable to run its tests or linters (ERR_MODULE_NOT_FOUND until it notices and
// runs `npm ci`). Before the harness starts, the worker installs the locked
// dependencies with the lockfile's package manager, ALWAYS with
// `--ignore-scripts` unless the HOST opts in (config `jsDeps.scripts: true` or
// NANO_JS_DEPS_SCRIPTS=on): with scripts off no repository code runs, so the
// install only writes the workspace's node_modules and the package manager's
// cache (the job's shared, capped build-env cache). A repository can never opt
// itself in, because the worker runs the install outside the agent sandbox.
//
// Installs are cached by a hash of the lockfile + package.json + manager under
// `<stateHome>/js-deps/<hash>/node_modules`; a hit copies the cached tree and
// skips the install. Fail-open: any failure is logged and the agent starts anyway.
//
// Config (`config.json` `jsDeps`): { enabled?, scripts?, dirs?: [relative dirs],
// timeoutMs?, cacheEntries? }. Env: NANO_JS_DEPS=off, NANO_JS_DEPS_SCRIPTS=on,
// NANO_JS_DEPS_DIRS=a,b (extra workspace dirs relative to the workspace root).

import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, utimesSync } from 'node:fs';
import { isAbsolute, join, normalize, sep } from 'node:path';

// Ordered: the first lockfile present picks the manager.
export const JS_LOCKFILES = Object.freeze([
  { file: 'package-lock.json', manager: 'npm' },
  { file: 'npm-shrinkwrap.json', manager: 'npm' },
  { file: 'pnpm-lock.yaml', manager: 'pnpm' },
  { file: 'yarn.lock', manager: 'yarn' },
]);

export const BIOME_DIR_KEYS = Object.freeze(['BIOME_HOME', 'BIOME_LOG_PATH']);
const OFF = /^(0|false|off|no)$/i;
const ON = /^(1|true|on|yes)$/i;

export function resolveJsDepsConfig(cfg = {}, { env = process.env } = {}) {
  const c = cfg && typeof cfg === 'object' ? cfg : {};
  const enabled = env.NANO_JS_DEPS != null && String(env.NANO_JS_DEPS).trim() !== '' ? !OFF.test(String(env.NANO_JS_DEPS).trim()) : c.enabled !== false;
  const scripts = env.NANO_JS_DEPS_SCRIPTS != null && String(env.NANO_JS_DEPS_SCRIPTS).trim() !== '' ? ON.test(String(env.NANO_JS_DEPS_SCRIPTS).trim()) : c.scripts === true;
  const extra = [
    ...(Array.isArray(c.dirs) ? c.dirs : []),
    ...String(env.NANO_JS_DEPS_DIRS || '').split(','),
  ].map((d) => String(d).trim()).filter(Boolean);
  const dirs = ['.', ...extra.filter(safeRelDir)];
  const timeoutMs = Number(c.timeoutMs) > 0 ? Number(c.timeoutMs) : 10 * 60_000;
  const cacheEntries = Number.isInteger(c.cacheEntries) && c.cacheEntries >= 0 ? c.cacheEntries : 8;
  return { enabled, scripts, dirs: [...new Set(dirs.map((d) => normalize(d)))], timeoutMs, cacheEntries };
}

// A configured dir must stay inside the workspace.
function safeRelDir(d) {
  if (isAbsolute(d)) return false;
  const n = normalize(d);
  return n !== '..' && !n.startsWith('..' + sep);
}

// The install a dir needs, or null (no lockfile, or node_modules already present).
export function detectJsInstall(dir) {
  try { if (!statSync(join(dir, 'package.json')).isFile()) return null; } catch { return null; }
  if (existsSync(join(dir, 'node_modules'))) return null;
  for (const l of JS_LOCKFILES) {
    if (existsSync(join(dir, l.file))) return { dir, manager: l.manager, lockfile: l.file };
  }
  return null;
}

// Pure: argv for a locked install.
export function jsInstallArgv(manager, { scripts = false } = {}) {
  const ig = scripts ? [] : ['--ignore-scripts'];
  if (manager === 'pnpm') return ['pnpm', ['install', '--frozen-lockfile', ...ig]];
  if (manager === 'yarn') return ['yarn', ['install', '--frozen-lockfile', ...ig]];
  return ['npm', ['ci', '--no-audit', '--no-fund', ...ig]];
}

export function jsInstallHash({ dir, manager, lockfile }, { scripts = false } = {}) {
  const h = createHash('sha256');
  h.update(`${manager}\0${lockfile}\0${scripts ? 1 : 0}\0`);
  h.update(readFileSync(join(dir, lockfile)));
  h.update('\0');
  h.update(readFileSync(join(dir, 'package.json')));
  return h.digest('hex').slice(0, 32);
}

function runInstall(cmd, args, { cwd, env, timeoutMs, signal, spawnFn = spawn }) {
  return new Promise((resolve) => {
    let child;
    try { child = spawnFn(cmd, args, { cwd, env, stdio: ['ignore', 'ignore', 'pipe'], detached: process.platform !== 'win32' }); } catch (e) { resolve({ ok: false, error: e?.message || String(e) }); return; }
    let stderr = '';
    let done = false;
    const kill = () => { try { process.kill(-child.pid, 'SIGKILL'); } catch { try { child.kill('SIGKILL'); } catch { /* gone */ } } };
    const t = setTimeout(() => { kill(); finish({ ok: false, error: `timed out after ${timeoutMs}ms` }); }, timeoutMs);
    const onAbort = () => { kill(); finish({ ok: false, error: 'aborted' }); };
    if (signal) { if (signal.aborted) onAbort(); else signal.addEventListener('abort', onAbort, { once: true }); }
    function finish(r) { if (done) return; done = true; clearTimeout(t); signal?.removeEventListener?.('abort', onAbort); resolve(r); }
    child.stderr?.on('data', (d) => { stderr = (stderr + d).slice(-2000); });
    child.on('error', (e) => finish({ ok: false, error: e?.code === 'ENOENT' ? `${cmd} not found on PATH` : (e?.message || String(e)) }));
    child.on('close', (code) => finish(code === 0 ? { ok: true } : { ok: false, error: `exit ${code}: ${stderr.trim().split('\n').slice(-3).join(' | ')}` }));
  });
}

function pruneCache(root, keep) {
  let entries;
  try { entries = readdirSync(root).filter((n) => !n.startsWith('.')).map((n) => { const p = join(root, n); return { p, m: statSync(p).mtimeMs }; }); } catch { return; }
  entries.sort((a, b) => b.m - a.m);
  for (const e of entries.slice(keep)) { try { rmSync(e.p, { recursive: true, force: true }); } catch { /* best effort */ } }
}

// Install the dependencies of every configured dir of `workspaceDir` that needs it.
// Returns one row per dir acted on: { dir, manager, source: 'cache'|'install', ok, ms, error? }.
export async function ensureJsDeps(workspaceDir, { conf, cacheRoot, env = process.env, signal = null, logger = null, prefix = '[nano work]', spawnFn, now = Date.now } = {}) {
  const out = [];
  // Biome's home/log dirs (build-env perRun) must exist before the agent's first `biome` run.
  for (const k of BIOME_DIR_KEYS) if (env?.[k]) { try { mkdirSync(env[k], { recursive: true, mode: 0o700 }); } catch { /* best effort */ } }
  if (!conf?.enabled || !workspaceDir) return out;
  for (const rel of conf.dirs) {
    if (signal?.aborted) break;
    const need = detectJsInstall(join(workspaceDir, rel));
    if (!need) continue;
    const t0 = now();
    let hash = null;
    try { hash = jsInstallHash(need, conf); } catch { /* no cache */ }
    const cached = hash && cacheRoot ? join(cacheRoot, hash, 'node_modules') : null;
    if (cached && existsSync(cached)) {
      try {
        cpSync(cached, join(need.dir, 'node_modules'), { recursive: true, verbatimSymlinks: true });
        try { const d = new Date(); utimesSync(join(cacheRoot, hash), d, d); } catch { /* lru hint */ }
        const ms = now() - t0;
        logger?.info?.(`${prefix} JS deps (${rel}): node_modules restored from cache ${hash.slice(0, 12)} in ${ms}ms`);
        out.push({ dir: rel, manager: need.manager, source: 'cache', ok: true, ms });
        continue;
      } catch (e) {
        try { rmSync(join(need.dir, 'node_modules'), { recursive: true, force: true }); } catch { /* fall through */ }
        logger?.warn?.(`${prefix} JS deps (${rel}): cache restore failed (${e?.code || e?.message}); installing`);
      }
    }
    const [cmd, args] = jsInstallArgv(need.manager, conf);
    const r = await runInstall(cmd, args, { cwd: need.dir, env, timeoutMs: conf.timeoutMs, signal, spawnFn });
    const ms = now() - t0;
    if (r.ok) {
      // A lockfile with no dependencies installs nothing; keep the result cacheable.
      try { mkdirSync(join(need.dir, 'node_modules'), { recursive: true }); } catch { /* best effort */ }
      logger?.info?.(`${prefix} JS deps (${rel}): ${cmd} ${args.join(' ')} took ${ms}ms`);
      if (cached) {
        const tmp = join(cacheRoot, `.tmp-${hash}-${process.pid}-${t0}`);
        try {
          mkdirSync(tmp, { recursive: true });
          cpSync(join(need.dir, 'node_modules'), join(tmp, 'node_modules'), { recursive: true, verbatimSymlinks: true });
          renameSync(tmp, join(cacheRoot, hash));
          pruneCache(cacheRoot, conf.cacheEntries);
        } catch { try { rmSync(tmp, { recursive: true, force: true }); } catch { /* best effort */ } }
      }
    } else {
      logger?.warn?.(`${prefix} JS deps (${rel}): ${cmd} ${args.join(' ')} failed after ${ms}ms (${r.error}); the agent starts without node_modules`);
    }
    out.push({ dir: rel, manager: need.manager, source: 'install', ok: !!r.ok, ms, ...(r.ok ? {} : { error: r.error }) });
  }
  return out;
}
