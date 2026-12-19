// Per-job build environment (issue #413).
//
// Extends the per-job TMPDIR mechanism (#336) to build output and build caches.
// The mechanism is generic; only BUILD_ENV_TOOLCHAINS (plain data) is per-toolchain.
// Every cache falls into one of three classes:
//
//   1. per-run build output — env vars pointing under `<run>/build/...`, deleted
//      with the job on every exit path (like TMPDIR);
//   2. shared, content-addressed, daemon-free caches — stable shared paths so runs
//      stay warm, size-capped by an LRU sweep (`sweepSharedCaches`) the worker
//      runs on its reaper interval;
//   3. daemon-backed caches / build servers — a daemon is NEVER shared across
//      runs: either disabled by env, or (sccache) a per-run server on a per-run
//      UDS that the job's own first compile starts inside its sandbox and the
//      worker stops at job end.
//
// Security rationale: a daemon started by one sandboxed run inherits that run's
// sandbox (Landlock) rules, so other runs' compiles fail against it; a daemon
// started outside every sandbox runs compilers / proc macros unsandboxed and
// writes wherever a client asks. A per-run daemon has neither problem.

import { spawn, spawnSync } from 'node:child_process';
import { promises as fsp } from 'node:fs';
import { accessSync, constants as fsConstants, existsSync, realpathSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { delimiter, isAbsolute, join, resolve as resolvePath, sep } from 'node:path';
import { createHash } from 'node:crypto';

const GiB = 1024 ** 3;

// toolchain → { perRun: {ENV: relative-dir under <run>/build}, shared: {name: {env, path, capBytes}},
//               daemonEnv: {ENV: value}, sccache?: true }
// `unitDepth` is the EVICTION UNIT: package caches (cargo src/<crate>, .m2 artifact
// versions, nuget/<id>/<ver>, …) trust a marker and never re-extract, so evicting
// one file inside a package corrupts it for every later build. The LRU sweep
// therefore deletes whole units: the entry `unitDepth` levels below the cache root
// (0 = single files — ONLY for truly content-addressed caches), or 'leafDir' = the
// directory that directly holds the files (variable-depth layouts like Maven), or
// 'moduleVersion' = the nearest directory whose name holds '@' (Go's extracted
// `<module>@<version>` dirs), so each module version ages out on its own; files
// outside such a dir (e.g. cache/download/…/@v/*) are single-file units.
// Unknown / unset → 1 (coarse but never corrupting).
// `shared[*].path` is relative to $HOME unless absolute; `env` (optional) is the
// variable that points the tool at it (unset = the tool's default already is that
// path, we only cap + grant it). A host overrides path/cap per cache via config.
export const BUILD_ENV_TOOLCHAINS = Object.freeze({
  rust: {
    perRun: { CARGO_TARGET_DIR: 'cargo-target' },
    shared: {
      'cargo-registry': { redirect: [{ key: 'CARGO_HOME', sub: 'registry' }], path: '.cargo/registry', capBytes: 10 * GiB, unitDepth: 3 },
      'cargo-git': { redirect: [{ key: 'CARGO_HOME', sub: 'git' }], path: '.cargo/git', capBytes: 5 * GiB, unitDepth: 2 },
      sccache: { env: 'SCCACHE_DIR', path: '.cache/sccache', capBytes: 20 * GiB, unitDepth: 0 },
    },
    daemonEnv: {},
    sccache: true,
  },
  node: {
    // #507: Biome otherwise mkdirs ~/.biome (EACCES in the sandbox); keep it per-run.
    perRun: { BIOME_HOME: 'biome', BIOME_LOG_PATH: 'biome/logs' },
    shared: {
      npm: { env: 'npm_config_cache', path: '.npm', capBytes: 5 * GiB, unitDepth: 1 },
      pnpm: { env: 'npm_config_store_dir', path: '.local/share/pnpm/store', capBytes: 10 * GiB, unitDepth: 1 },
    },
    daemonEnv: {},
  },
  go: {
    perRun: {},
    shared: {
      gocache: { env: 'GOCACHE', path: '.cache/go-build', capBytes: 10 * GiB, unitDepth: 0 },
      gomodcache: { env: 'GOMODCACHE', path: 'go/pkg/mod', capBytes: 10 * GiB, unitDepth: 'moduleVersion' },
    },
    daemonEnv: {},
  },
  java: {
    perRun: {},
    shared: {
      maven: { path: '.m2/repository', capBytes: 20 * GiB, unitDepth: 'leafDir' },
      gradle: { redirect: [{ key: 'GRADLE_USER_HOME', sub: 'caches' }], path: '.gradle/caches', capBytes: 10 * GiB, unitDepth: 1 },
    },
    // Kotlin's execution strategy is a Gradle PROJECT property: a bare JVM -D does not
    // set it, the `org.gradle.project.` system-property prefix does.
    daemonEnv: { GRADLE_OPTS: '-Dorg.gradle.daemon=false -Dorg.gradle.project.kotlin.compiler.execution.strategy=in-process' },
  },
  dotnet: {
    perRun: {},
    // No NUGET_PACKAGES: exporting it suppresses nano-coder's sandbox-writable NuGet
    // fallback; we only cap the tool's default location.
    shared: { nuget: { redirect: [{ key: 'NUGET_PACKAGES', sub: '' }], path: '.nuget/packages', capBytes: 10 * GiB, unitDepth: 2 } },
    daemonEnv: { MSBUILDDISABLENODEREUSE: '1', DOTNET_CLI_USE_MSBUILD_SERVER: '0', UseSharedCompilation: 'false' },
  },
  ada: {
    perRun: {},
    shared: {
      'alire-share': { path: '.local/share/alire', capBytes: 10 * GiB, unitDepth: 2 },
      'alire-cache': { path: '.cache/alire', capBytes: 5 * GiB, unitDepth: 2 },
    },
    daemonEnv: {},
  },
  d: {
    perRun: {},
    // Only DUB's package/cache subtrees are evictable: DUB_HOME also holds persistent
    // user config (settings.json) that a sweep must never delete.
    shared: { dub: { env: 'DUB_HOME', path: '.dub', capBytes: 5 * GiB, unitDepth: 2, include: ['packages', 'cache'] } },
    daemonEnv: {},
  },
  python: {
    perRun: {},
    shared: {
      uv: { env: 'UV_CACHE_DIR', path: '.cache/uv', capBytes: 10 * GiB, unitDepth: 2 },
      pip: { env: 'PIP_CACHE_DIR', path: '.cache/pip', capBytes: 5 * GiB, unitDepth: 0 },
    },
    daemonEnv: {},
  },
});

// Merge the table with host config (`config.json` `buildEnv`, then NANO_BUILD_* env):
//   { enabled?, sccache?: 'auto'|'on'|'off', caches?: { <name>: { path?, capBytes?|capGiB? } }, toolchains?: {...extra/override} }
// NANO_BUILD_ENV=off disables the whole feature; NANO_BUILD_SCCACHE=on|off;
// NANO_BUILD_CACHE_CAP_<NAME>=<GiB> overrides one cap (NAME upper-cased, - → _).
export function resolveBuildEnvConfig(cfg = {}, { env = process.env, home = homedir() } = {}) {
  const c = cfg && typeof cfg === 'object' ? cfg : {};
  const enabled = env.NANO_BUILD_ENV != null ? !/^(0|false|off|no)$/i.test(String(env.NANO_BUILD_ENV).trim()) : c.enabled !== false;
  const sccacheMode = String(env.NANO_BUILD_SCCACHE ?? c.sccache ?? 'off').trim().toLowerCase();
  const toolchains = { ...BUILD_ENV_TOOLCHAINS, ...(c.toolchains || {}) };
  const caches = [];
  const perRun = {};
  const daemonEnv = {};
  let wantSccache = false;
  const warnings = [];
  for (const [tc, def] of Object.entries(toolchains)) {
    if (!def || typeof def !== 'object') continue;
    Object.assign(perRun, def.perRun || {});
    Object.assign(daemonEnv, def.daemonEnv || {});
    if (def.sccache) wantSccache = true;
    for (const [name, sd] of Object.entries(def.shared || {})) {
      const o = (c.caches && c.caches[name]) || {};
      // A path override only means something when an env var redirects the tool;
      // without one the tool keeps using its default, so sweeping the override would
      // cap an unused dir and leave the real cache uncapped. Reject it loudly.
      let raw = sd.path;
      if (o.path != null) {
        if (sd.env) raw = o.path;
        else warnings.push(`buildEnv.caches.${name}.path ignored: ${name} has no redirecting env var, so the tool would keep using ${sd.path}`);
      }
      const path = isAbsolute(raw) ? raw : join(home, raw);
      let capBytes = o.capBytes ?? (o.capGiB != null ? Number(o.capGiB) * GiB : sd.capBytes);
      const envCap = env[`NANO_BUILD_CACHE_CAP_${name.toUpperCase().replace(/[^A-Z0-9]/g, '_')}`];
      if (envCap != null && envCap !== '' && Number.isFinite(Number(envCap))) capBytes = Number(envCap) * GiB;
      caches.push({ name, toolchain: tc, env: sd.env ?? null, path, capBytes: Number(capBytes) || 0, unitDepth: normalizeUnitDepth(o.unitDepth ?? sd.unitDepth), include: Array.isArray(sd.include) ? [...sd.include] : null, redirect: Array.isArray(sd.redirect) ? sd.redirect.map((r) => ({ ...r })) : [] });
    }
  }
  const rootRaw = c.cacheRoot != null && String(c.cacheRoot).trim() ? String(c.cacheRoot).trim() : home;
  const cacheRoot = resolvePath(isAbsolute(rootRaw) ? rootRaw : join(home, rootRaw));
  // Only an EXPLICITLY configured cacheRoot is a host-approved home for env-redirected caches;
  // the $HOME fallback approves just the table/configured cache paths themselves.
  const redirectRootApproved = c.cacheRoot != null && String(c.cacheRoot).trim() !== '';
  return { enabled, sccache: wantSccache ? sccacheMode : 'off', perRun, daemonEnv, caches, warnings, cacheRoot, redirectRootApproved };
}

function within(p, root) {
  return p === root || p.startsWith(root.endsWith(sep) ? root : root + sep);
}

// The cache dirs a job ACTUALLY uses, resolved from its FINAL environment (inherited
// process env + build env + profile/setup env). A tool redirected by an env var
// (CARGO_HOME, GRADLE_USER_HOME, NUGET_PACKAGES, npm_config_cache, SCCACHE_DIR, ...)
// writes there, not at the table default, so the sweep must cap THAT dir. A dir
// outside the plugin-managed cache root (`buildEnv.cacheRoot`, default $HOME) is
// marked `managed: false`: it is never swept (we don't delete in someone else's
// tree) and is reported as unmanaged instead of silently escaping its cap.
// A redirected dir is managed only when both the env value and the resolved dir are
// STRICTLY below the root (never the root itself or an ancestor, e.g.
// NUGET_PACKAGES=$HOME or GRADLE_USER_HOME=$HOME) and outside every excluded root
// (the plugin state / agent-runs dirs): a broad redirect must never turn the LRU
// cap sweep into deletion of arbitrary user files.
function strictlyBelow(p, root) { return !!root && p !== root && within(p, root); }
// Canonical form: realpath of the nearest existing ancestor + the not-yet-created
// remainder, so a symlinked alias (GOCACHE=$HOME/link -> /elsewhere) is judged by
// where it actually points. Unresolvable -> null (fail closed).
export function canonicalPath(p) {
  let cur = resolvePath(p);
  const rest = [];
  for (;;) {
    try { return join(realpathSync(cur), ...rest.reverse()); } catch (e) {
      if (e?.code !== 'ENOENT' && e?.code !== 'ENOTDIR') return null;
    }
    const parent = resolvePath(cur, '..');
    if (parent === cur) return null;
    rest.push(cur.slice(parent.length).replace(/^[\\/]+/, ''));
    cur = parent;
  }
}
function lexicalManaged(p, root, excludeRoots) {
  if (!strictlyBelow(p, root)) return false;
  return !excludeRoots.some((x) => x && (within(p, resolvePath(x)) || within(resolvePath(x), p)));
}
function safeManaged(p, root, excludeRoots = []) {
  if (!lexicalManaged(p, root, excludeRoots)) return false;
  const cp = canonicalPath(p);
  const cr = root && canonicalPath(root);
  if (!cp || !cr) return false;
  const cx = excludeRoots.filter(Boolean).map((x) => canonicalPath(x) ?? resolvePath(x));
  return lexicalManaged(cp, cr, cx);
}
// Built-in/configured cache paths: one lexically inside the managed root must stay
// inside it canonically (a symlinked ~/.cache/go-build can't redirect the sweep);
// an explicitly configured EXTERNAL path is authorized as-is, but no target may
// canonically be (or contain/sit in) an excluded root such as the state dir.
function safeBuiltin(p, root, excludeRoots = []) {
  if (root && strictlyBelow(p, root)) return safeManaged(p, root, excludeRoots);
  const cp = canonicalPath(p);
  if (!cp) return false;
  for (const x of excludeRoots.filter(Boolean)) {
    for (const cx of new Set([resolvePath(x), canonicalPath(x) ?? resolvePath(x)])) {
      if (cp === cx || strictlyBelow(cp, cx) || strictlyBelow(cx, cp)) return false;
    }
  }
  return true;
}
export function effectiveCacheDirs(conf, finalEnv = {}, { ephemeralRoots = [], excludeRoots = [] } = {}) {
  const root = conf?.cacheRoot ? resolvePath(conf.cacheRoot) : null;
  // A redirect (task/profile/inherited env) is managed only beneath a host-approved root:
  // being under $HOME does not make a dir disposable (NUGET_PACKAGES=$HOME/Documents).
  const redirectRoot = conf?.redirectRootApproved === true ? root : null;
  const out = [];
  for (const c of conf?.caches || []) {
    let path = c.path;
    let source = 'default';
    let base = null;
    const redirects = [...(c.redirect || [])];
    if (c.env) redirects.push({ key: c.env, sub: '' });
    for (const r of redirects) {
      const v = finalEnv?.[r.key];
      if (typeof v === 'string' && v.trim() && isAbsolute(v.trim())) { path = join(v.trim(), r.sub || ''); source = r.key; base = resolvePath(v.trim()); }
    }
    path = resolvePath(path);
    // A per-run dir (e.g. SCCACHE_DIR in the run's build dir) is reaped with the run.
    if (ephemeralRoots.some((r) => r && within(path, resolvePath(r)))) continue;
    // sccache's dir is per-run (inside the build dir) when the per-run server is on.
    // The operator-configured path itself is always managed.
    out.push({ ...c, path, source, managed: path === resolvePath(c.path) ? safeBuiltin(path, root, excludeRoots) : (safeManaged(path, redirectRoot, excludeRoots) && (base == null || safeManaged(base, redirectRoot, excludeRoots))) });
  }
  return out;
}

// Stable registry of effective cache dirs observed by jobs (shared across workers),
// so the sweep caps exactly the dirs jobs use. One file per (name, path).
function cacheRecordName(c) {
  return createHash('sha256').update(`${c.name}\0${c.path}`).digest('hex').slice(0, 24) + '.json';
}
export function recordEffectiveCaches(dir, caches, { now = Date.now() } = {}) {
  const fresh = { managed: [], unmanaged: [] };
  if (!dir) return fresh;
  for (const c of caches || []) {
    const sub = join(dir, c.managed ? 'managed' : 'unmanaged');
    const f = join(sub, cacheRecordName(c));
    const isNew = !existsSync(f);
    try {
      mkdirSync(sub, { recursive: true });
      writeFileSync(f, JSON.stringify({ name: c.name, toolchain: c.toolchain, path: c.path, source: c.source, capBytes: c.capBytes, unitDepth: c.unitDepth, include: c.include ?? null, seenAt: now }));
    } catch { continue; }
    if (isNew) (c.managed ? fresh.managed : fresh.unmanaged).push(c);
  }
  return fresh;
}
export function readRecordedCaches(dir, kind = 'managed') {
  const out = [];
  let ents = [];
  try { ents = readdirSync(join(dir, kind)); } catch { return out; }
  for (const n of ents) {
    try {
      const j = JSON.parse(readFileSync(join(dir, kind, n), 'utf8'));
      if (j && typeof j.path === 'string' && isAbsolute(j.path) && typeof j.name === 'string') out.push({ ...j, managed: kind === 'managed' });
    } catch { /* torn/foreign file */ }
  }
  return out;
}
// The sweep set: dirs jobs were observed using (managed only) — keyed by path so a
// dir is swept once — plus the configured defaults (jobs that inherit nothing use
// them). A recorded dir that is no longer inside the managed root is dropped.
// Recorded entries expire after `ttlMs` since last seen (seenAt), so a one-off redirect
// is not swept forever after no job uses it.
export const RECORDED_CACHE_TTL_MS = 7 * 24 * 3600 * 1000;
export function sweepTargets(conf, recorded = [], { now = Date.now(), ttlMs = RECORDED_CACHE_TTL_MS, excludeRoots = [] } = {}) {
  const root = conf?.cacheRoot ? resolvePath(conf.cacheRoot) : null;
  const byPath = new Map();
  for (const c of conf?.caches || []) {
    if (!c?.path) continue;
    const p = resolvePath(c.path);
    if (!safeBuiltin(p, root, excludeRoots)) continue;
    byPath.set(p, { ...c, path: p });
  }
  for (const c of recorded) {
    if (!c?.path) continue;
    const p = resolvePath(c.path);
    // Recorded redirects need a host-approved root (an older record may predate that rule).
    if (!safeManaged(p, conf?.redirectRootApproved === true ? root : null, excludeRoots)) continue;
    if (!Number.isFinite(c.seenAt) || now - c.seenAt > ttlMs) continue;
    // Only the observed PATH comes from the record; the cap and eviction policy are
    // the CURRENT config's for that cache name (a config/env cap change applies at once).
    const cur = (conf?.caches || []).find((x) => x?.name === c.name);
    if (!cur) continue;
    if (!byPath.has(p)) byPath.set(p, { ...cur, path: p, source: c.source ?? null, seenAt: c.seenAt });
  }
  return [...byPath.values()];
}

// Class-1 dir beside the per-job TMPDIR: `<clone>/.git/nano-build`, else
// `<cwd>/.nano-build`, else `<resultDir>/build` (mirrors jobTmpDirFor).
export function jobBuildDirFor({ cwd = null, resultDir = null } = {}) {
  if (cwd) {
    try { if (statSync(join(cwd, '.git')).isDirectory()) return join(cwd, '.git', 'nano-build'); } catch { /* not a clone */ }
    return join(cwd, '.nano-build');
  }
  if (resultDir) return join(resultDir, 'build');
  return null;
}

export function findOnPath(cmd, env = process.env) {
  for (const d of String(env.PATH || '').split(delimiter)) {
    if (!d || !isAbsolute(d)) continue;
    const p = join(d, cmd);
    try { accessSync(p, fsConstants.X_OK); return p; } catch { /* next */ }
  }
  return null;
}

// Pure: the env a job gets. `sccacheSocket` (short path) enables the per-run server.
// Keys that bind the per-run sccache server to the socket cleanup tracks; they
// are re-applied over profile/setup env so an override can't orphan a server or
// point two per-run servers at one shared SCCACHE_DIR (unsupported upstream).
export const SCCACHE_IDLE_TIMEOUT_SECS = '600';
export const SCCACHE_LIFECYCLE_KEYS = Object.freeze(['SCCACHE_SERVER_UDS', 'SCCACHE_IDLE_TIMEOUT', 'SCCACHE_DIR']);
export function sccacheLifecycleEnv(jobEnv) {
  const out = {};
  if (!jobEnv?.SCCACHE_SERVER_UDS) return out;
  for (const k of SCCACHE_LIFECYCLE_KEYS) if (jobEnv[k] != null) out[k] = jobEnv[k];
  return out;
}
const INHERITED_WRAPPER_KEYS = ['RUSTC_WRAPPER', 'CARGO_BUILD_RUSTC_WRAPPER', 'RUSTC_WORKSPACE_WRAPPER', 'CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER'];
function isSccacheWrapper(v) {
  return typeof v === 'string' && /(^|[\\/])sccache(\.exe)?$/i.test(v.trim());
}
// Option-list vars a user may already set (truststore, proxy, heap): EXTEND them
// (inherited first, plugin flags appended so the daemon-off flag wins), never clobber.
// Other daemonEnv keys are single-valued isolation switches and are overridden on
// purpose (documented in README "Per-job build environment").
export const APPEND_DAEMON_ENV_KEYS = Object.freeze(['GRADLE_OPTS', 'JAVA_TOOL_OPTIONS', 'MAVEN_OPTS']);
export function mergeDaemonEnvValue(key, value, inherited) {
  if (!APPEND_DAEMON_ENV_KEYS.includes(key)) return value;
  const prev = typeof inherited === 'string' ? inherited.trim() : '';
  return prev ? `${prev} ${value}` : value;
}
/**
 * @param {any} conf
 * @param {Record<string, any>} [opts1]
 */
export function buildJobEnv(conf, { buildDir, sccacheSocket = null, sccacheBin = null, inheritedEnv = process.env } = {}) {
  if (!conf?.enabled || !buildDir) return {};
  const env = {};
  for (const [k, rel] of Object.entries(conf.perRun || {})) env[k] = join(buildDir, rel);
  for (const c of conf.caches || []) if (c.env) env[c.env] = c.path;
  for (const [k, v] of Object.entries(conf.daemonEnv || {})) env[k] = mergeDaemonEnvValue(k, v, inheritedEnv?.[k]);
  if (sccacheSocket && sccacheBin) {
    env.RUSTC_WRAPPER = sccacheBin;
    env.SCCACHE_SERVER_UDS = sccacheSocket;
    // Finite idle timeout = crash-safe lifetime bound: if the worker is SIGKILLed/
    // OOM-killed its finally never stops this detached server, so it must exit on
    // its own once idle. Idle-only, so it never interrupts a build; a later rustc
    // call simply auto-restarts the server.
    env.SCCACHE_IDLE_TIMEOUT = SCCACHE_IDLE_TIMEOUT_SECS;
    // sccache's local backend supports only ONE server per cache dir; concurrent
    // per-run servers sharing SCCACHE_DIR race and fail builds. Each run's server
    // gets its own local cache under the per-run build dir (reaped with it).
    env.SCCACHE_DIR = join(buildDir, 'sccache');
  } else {
    // No isolated per-run server: an inherited sccache wrapper (via any of cargo's
    // wrapper env keys) would use the shared/default server, defeating daemon
    // isolation. Disable it (fail closed); explicit profile/setup env layers on top.
    for (const k of INHERITED_WRAPPER_KEYS) if (isSccacheWrapper(inheritedEnv?.[k])) env[k] = '';
  }
  return env;
}

// Decide whether sccache is used for this host: 'on' requires it, 'auto' uses it
// when installed, 'off' never. A host without sccache is unaffected either way.
// Per-run servers need a working owned-process cleanup path (/proc); on hosts
// without one (macOS, Windows) the per-run server is disabled (fail closed).
export function sccacheCleanupSupported({ procDir = '/proc' } = {}) {
  try { return existsSync(join(procDir, 'self', 'environ')); } catch { return false; }
}
export function sccacheBinary(conf, env = process.env, { procDir = '/proc' } = {}) {
  if (!conf?.enabled || conf.sccache === 'off' || !conf.sccache) return null;
  if (!sccacheCleanupSupported({ procDir })) return null;
  return findOnPath('sccache', env);
}

// Ensure the shared dirs exist and are writable; returns the problems (a missing
// grant is LOGGED by the caller, never fatal).
export function checkSharedDirs(conf) {
  const problems = [];
  for (const c of conf?.caches || []) {
    try {
      mkdirSync(c.path, { recursive: true });
      accessSync(c.path, fsConstants.W_OK);
    } catch (e) { problems.push({ name: c.name, path: c.path, error: e?.code || String(e?.message || e) }); }
  }
  return problems;
}

// Bound the stop wait by a shared absolute deadline (force-stop recovery), so a
// hung stop client can't consume the window the PID fallback needs. 0 = no deadline.
export function sccacheStopTimeoutMs(deadline, { now = Date.now(), cap = 10_000, floor = 250, reserve = 1_000 } = {}) {
  if (!deadline) return cap;
  return Math.max(floor, Math.min(cap, deadline - now - reserve));
}

// Stop this job's sccache server (talks only to its own UDS). Async, bounded.
/**
 * @param {Record<string, any>} [opts]
 */
export function stopJobSccache({ bin, socket, env = process.env, timeoutMs = 10_000, spawnFn = spawn } = {}) {
  if (!bin || !socket) return Promise.resolve({ stopped: false });
  return new Promise((resolve) => {
    let done = false;
    let t = null; // declared before spawn: a synchronous spawn throw calls finish()
    const finish = (r) => { if (!done) { done = true; if (t) clearTimeout(t); resolve(r); } };
    let child;
    try {
      child = spawnFn(bin, ['--stop-server'], { env: { ...env, SCCACHE_SERVER_UDS: socket }, stdio: 'ignore' });
    } catch (e) { finish({ stopped: false, error: String(e?.message || e) }); return; }
    t = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } finish({ stopped: false, error: 'timeout' }); }, timeoutMs);
    child.on('error', (e) => finish({ stopped: false, error: String(e?.message || e) }));
    child.on('exit', (code) => finish({ stopped: code === 0 }));
  });
}

// Fallback when --stop-server fails/times out: the per-run server runs with
// an idle timeout (only bounded, not prompt), so once its socket dir is reaped nothing would ever stop
// it. Find the server(s) owned by THIS socket (Linux: /proc/<pid>/environ carries
// SCCACHE_SERVER_UDS=<socket>, same uid only) and SIGKILL them. Bounded, best effort.
export function findSccacheServersFor(socket, { procDir = '/proc' } = {}) {
  const found = [];
  if (!socket) return found;
  const needleBuf = Buffer.from(`SCCACHE_SERVER_UDS=${socket}`, 'utf8');
  let pids = [];
  try { pids = readdirSync(procDir).filter((n) => /^\d+$/.test(n)); } catch { return found; }
  for (const n of pids) {
    const pid = Number(n);
    if (pid === process.pid) continue;
    let environ, comm;
    // environ is raw bytes (UTF-8 paths): compare bytes, never a lossy decode.
    try { environ = readFileSync(join(procDir, n, 'environ')); comm = readFileSync(join(procDir, n, 'comm'), 'latin1').trim(); } catch { continue; }
    if (!/sccache/.test(comm)) continue;
    if (environHasEntry(environ, needleBuf)) found.push(pid);
  }
  return found;
}

function environHasEntry(buf, needle) {
  let start = 0;
  while (start <= buf.length) {
    let end = buf.indexOf(0, start);
    if (end === -1) end = buf.length;
    if (end - start === needle.length && buf.subarray(start, end).equals(needle)) return true;
    start = end + 1;
  }
  return false;
}

// A successful --stop-server only ACKNOWLEDGES shutdown; the server may still drain
// in-flight requests (upstream: up to 10s). Poll until no server owned by this socket
// remains, bounded by timeoutMs; returns the pids still alive (caller kills them).
export async function waitSccacheServersExit(socket, { timeoutMs = 10_000, intervalMs = 100, find = findSccacheServersFor, now = Date.now } = {}) {
  const end = now() + Math.max(0, timeoutMs);
  let left = find(socket);
  while (left.length && now() < end) {
    await new Promise((r) => setTimeout(r, intervalMs));
    left = find(socket);
  }
  return left;
}

// Kills the server(s) bound to this socket AND their descendants (compilers /
// linkers it spawned): a SIGKILLed server can't run its kill-on-drop cleanup, so
// orphaned children would otherwise keep writing into dirs we are about to reap.
// Descendants are killed deepest-first, then the server. Linux /proc only.
function readPpid(procDir, n) {
  try {
    const stat = readFileSync(join(procDir, n, 'stat'), 'latin1');
    const rest = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
    const ppid = Number(rest[1]);
    return Number.isInteger(ppid) ? ppid : null;
  } catch { return null; }
}
export function killSccacheServersFor(socket, { procDir = '/proc', kill = (pid) => process.kill(pid, 'SIGKILL') } = {}) {
  const killed = [];
  if (!socket) return killed;
  const servers = findSccacheServersFor(socket, { procDir });
  if (!servers.length) return killed;
  const children = new Map();
  let pids = [];
  try { pids = readdirSync(procDir).filter((n) => /^\d+$/.test(n)); } catch { /* servers only */ }
  for (const n of pids) {
    const pp = readPpid(procDir, n);
    if (pp == null) continue;
    if (!children.has(pp)) children.set(pp, []);
    children.get(pp).push(Number(n));
  }
  for (const server of servers) {
    const order = [];
    const seen = new Set([server]);
    const walk = (pid) => {
      for (const c of children.get(pid) || []) {
        if (seen.has(c) || c === process.pid) continue;
        seen.add(c); walk(c); order.push(c);
      }
    };
    walk(server);
    order.push(server);
    for (const pid of order) { try { kill(pid); killed.push(pid); } catch { /* gone */ } }
  }
  return killed;
}

// --- LRU size cap ---------------------------------------------------------

export function normalizeUnitDepth(v) {
  if (v === 'leafDir' || v === 'moduleVersion') return v;
  const n = Number(v);
  return Number.isInteger(n) && n >= 0 ? n : 1;
}

// Go keeps reusable git repositories under GOMODCACHE/cache/vcs/<hash> (no '@' in
// the path): each <hash> dir is one unit, so a packfile is never evicted apart
// from its index and repository metadata.
function isGoVcsRepo(root, dir) {
  return dir === join(root, 'cache', 'vcs');
}

function isLockFile(name) {
  return name.endsWith('.lock') || name === 'lock' || name.endsWith('.lck');
}

// Async, yielding walk (never blocks the worker's event loop for the whole tree):
// groups files into eviction units keyed by the unit path.
async function collectUnits(root, unitDepth, include = null) {
  const units = new Map();
  const add = (key, size, used, extra = null) => {
    let u = units.get(key);
    if (u) { u.size += size; u.used = Math.max(u.used, used); }
    else units.set(key, (u = { path: key, size, used, extras: [] }));
    if (extra) u.extras.push(extra);
  };
  const stack = [{ dir: root, depth: 0, unit: null }];
  let n = 0;
  while (stack.length) {
    const { dir, depth, unit } = stack.pop();
    let ents;
    try { ents = await fsp.readdir(dir, { withFileTypes: true }); } catch { continue; }
    // `include`: only these top-level entries are evictable (the rest, e.g. config, is never a unit).
    if (include && dir === root) ents = ents.filter((e) => include.includes(e.name));
    // leafDir units must be disjoint: only a dir WITHOUT subdirs groups its files; a file
    // beside subdirs (e.g. Maven artifact-level metadata) is its own unit, so deleting
    // it can never take a protected child version dir with it.
    const hasSubdir = ents.some((e) => e.isDirectory());
    for (const e of ents) {
      const p = join(dir, e.name);
      const childDepth = depth + 1;
      const myUnit = unit ?? (typeof unitDepth === 'number' && childDepth >= unitDepth && unitDepth > 0 ? p
        : unitDepth === 'moduleVersion' && e.isDirectory() && (isGoVcsRepo(root, dir) || (e.name.includes('@') && e.name !== '@v')) ? p : null);
      if (e.isDirectory()) { stack.push({ dir: p, depth: childDepth, unit: myUnit }); continue; }
      // Coordination lock files (Go's cache/vcs/<hash>.lock, cache/download/.../@v/*.lock,
      // any tool's *.lock) are never evicted on their own: taking a lock does not refresh
      // its timestamps, and deleting a held lock lets another process recreate the path
      // and take a separate lock, so two writers could share one repository/module.
      if (!myUnit && unitDepth !== 'leafDir' && isLockFile(e.name)) continue;
      if (unitDepth === 'leafDir' && (dir === root || hasSubdir) && isLockFile(e.name)) continue;
      let st;
      try { st = await fsp.lstat(p); } catch { continue; }
      const used = Math.max(st.atimeMs, st.mtimeMs);
      // unitDepth 0: each file is its own unit; leafDir: the containing dir (or the
      // file itself at the root); a file shallower than unitDepth is its own unit.
      // Go's cache/vcs/<hash>.info belongs to the <hash> repo dir: evicting it alone
      // makes Go discard and re-clone the (kept) repo, so both share one unit.
      const vcsRepo = !myUnit && unitDepth === 'moduleVersion' && isGoVcsRepo(root, dir) && e.name.endsWith('.info')
        && ents.some((d) => d.isDirectory() && d.name === e.name.slice(0, -5)) ? join(dir, e.name.slice(0, -5)) : null;
      const key = vcsRepo ?? (unitDepth === 'leafDir' ? (dir === root || hasSubdir ? p : dir) : (myUnit ?? p));
      add(key, st.size, used, vcsRepo ? p : null);
      if (++n % 512 === 0) await new Promise((r) => setImmediate(r));
    }
  }
  return [...units.values()];
}

// Size-cap each shared cache by evicting least-recently-used UNITS (see unitDepth)
// until it is under its cap — never a single file inside a package unit. In-use
// protection: no unit with any file used at or after `protectSince` (the start of
// the oldest live job, across every worker — see liveJobsSince) is ever deleted,
// and a unit overlapping a path in `inUse` is skipped entirely. Async: callers must
// not run overlapping sweeps (the worker guards with an in-flight flag).
/**
 * @param {any} caches
 * @param {Record<string, any>} [opts1]
 */
export async function sweepSharedCaches(caches, { protectSince = Infinity, inUse = [], rm = removeUnit } = {}) {
  const report = [];
  // protectSince may be a function: it is RE-SAMPLED before every deletion so a job
  // that registered after the walk began still protects what it uses.
  const cutoff = typeof protectSince === 'function' ? protectSince : () => protectSince;
  for (const c of caches || []) {
    if (!c?.path || !(c.capBytes > 0) || !existsSync(c.path)) continue;
    let rootReal;
    try { rootReal = await fsp.realpath(c.path); } catch { continue; }
    const units = await collectUnits(c.path, normalizeUnitDepth(c.unitDepth), Array.isArray(c.include) ? c.include : null);
    let total = units.reduce((a, f) => a + f.size, 0);
    const before = total;
    let removed = 0;
    let failed = 0;
    if (total > c.capBytes) {
      units.sort((a, b) => a.used - b.used);
      for (const u of units) {
        if (total <= c.capBytes) break;
        if (u.used >= cutoff()) break; // sorted: everything after is newer
        if (inUse.some((x) => u.path === x || u.path.startsWith(x + '/') || x.startsWith(u.path + '/'))) continue;
        // Re-validate right before deleting: the unit must still resolve inside the
        // cache root (a parent swapped for a symlink would redirect the delete), and
        // for a single-file unit, must not have been used since the walk.
        // Sibling workers sweep the same caches: a unit already deleted by another
        // sweeper no longer counts toward the cap, so drop it from our snapshot total
        // instead of evicting extra units against a stale over-cap figure.
        try { await fsp.lstat(u.path); } catch (e) { if (e?.code === 'ENOENT') total -= u.size; continue; }
        try {
          const real = await fsp.realpath(u.path);
          if (real !== rootReal && !real.startsWith(rootReal + sep)) { failed++; continue; }
          // Every descendant of a directory unit too: a package file read after the
          // walk must not be deleted on its stale timestamp.
          let last = await unitLastUsed(u.path);
          for (const x of u.extras || []) last = Math.max(last, await unitLastUsed(x));
          if (last > u.used) continue;
          if (u.used >= cutoff()) continue;
        } catch { continue; }
        try {
          await rm(u.path);
          for (const x of u.extras || []) await rm(x);
          total -= u.size; removed++;
        } catch { failed++; }
      }
    }
    report.push({ name: c.name, path: c.path, before, after: total, removed, failed, capBytes: c.capBytes });
  }
  return report;
}

// Newest atime/mtime of a unit (a file, or every file under a directory; lstat,
// never following symlinks). Infinity on an unreadable dir, so the caller skips it.
export async function unitLastUsed(p) {
  let newest = -Infinity;
  const stack = [p];
  while (stack.length) {
    const cur = stack.pop();
    let st;
    try { st = await fsp.lstat(cur); } catch (e) { if (e?.code === 'ENOENT') continue; return Infinity; }
    if (!st.isDirectory()) { newest = Math.max(newest, st.atimeMs, st.mtimeMs); continue; }
    let ents;
    try { ents = await fsp.readdir(cur); } catch (e) { if (e?.code === 'ENOENT') continue; return Infinity; }
    for (const n of ents) stack.push(join(cur, n));
  }
  return newest;
}

// Delete one eviction unit. Go (and others) extract module trees read-only, so an
// unprivileged rm fails with EACCES/EPERM: on that, make the unit's DIRECTORIES
// owner-writable (lstat-walk, never following symlinks) and retry once. Throws on
// final failure so the sweep reports it instead of silently staying over cap.
export async function removeUnit(p) {
  try { await fsp.rm(p, { recursive: true, force: true }); return; } catch (e) {
    if (e?.code !== 'EACCES' && e?.code !== 'EPERM') throw e;
  }
  const stack = [p];
  while (stack.length) {
    const d = stack.pop();
    let st;
    try { st = await fsp.lstat(d); } catch { continue; }
    if (!st.isDirectory()) continue;
    try { await fsp.chmod(d, st.mode | 0o700); } catch { /* not ours */ }
    let ents = [];
    try { ents = await fsp.readdir(d, { withFileTypes: true }); } catch { continue; }
    for (const e of ents) if (e.isDirectory()) stack.push(join(d, e.name));
  }
  await fsp.rm(p, { recursive: true, force: true });
}

// Cross-worker live-job registry: each live job drops `<dir>/<pid>-<key>` (mtime
// = job start; content optionally JSON `{harnessPids:[...]}`). An entry is dropped
// only when its worker pid AND every recorded (detached) harness pid are dead.
export function liveJobsSince(dir, { isAlive = (pid) => { try { process.kill(pid, 0); return true; } catch (e) { return e?.code === 'EPERM'; } } } = {}) {
  let oldest = Infinity;
  let ents = [];
  // Fail closed: an unreadable registry (anything but "no registry yet") protects
  // EVERYTHING (-Infinity) rather than looking like "no live jobs".
  try { ents = readdirSync(dir); } catch (e) { return e?.code === 'ENOENT' ? oldest : -Infinity; }
  for (const n of ents) {
    const pid = Number(n.split('-')[0]);
    const p = join(dir, n);
    let harness = [];
    try { const j = JSON.parse(readFileSync(p, 'utf8') || '{}'); if (Array.isArray(j?.harnessPids)) harness = j.harnessPids; } catch { /* legacy/empty */ }
    const anyHarness = harness.some((h) => { try { return Number.isInteger(h) && h > 0 && isAlive(h); } catch { return true; } });
    if (!Number.isInteger(pid) || pid <= 0 || (!isAlive(pid) && !anyHarness)) { try { rmSync(p, { force: true }); } catch { /* */ } continue; }
    try { oldest = Math.min(oldest, statSync(p).mtimeMs); } catch (e) { if (e?.code !== 'ENOENT') return -Infinity; }
  }
  return oldest;
}

// Record a spawned harness pid in a live marker (keeps the marker's mtime = job start).
export function recordLiveHarnessPid(marker, pid) {
  if (!marker || !Number.isInteger(pid) || pid <= 0) return;
  try {
    const st = statSync(marker);
    let j = {};
    try { j = JSON.parse(readFileSync(marker, 'utf8') || '{}') || {}; } catch { j = {}; }
    const pids = Array.isArray(j.harnessPids) ? j.harnessPids : [];
    if (!pids.includes(pid)) pids.push(pid);
    writeFileSync(marker, JSON.stringify({ harnessPids: pids }));
    utimesSync(marker, st.atime, st.mtime);
  } catch { /* best effort */ }
}

// Drop an exited PID (a finished JS deps installer, #507) from a live marker; keeps mtime.
export function unrecordLiveHarnessPid(marker, pid) {
  if (!marker || !Number.isInteger(pid) || pid <= 0) return;
  try {
    const st = statSync(marker);
    const j = JSON.parse(readFileSync(marker, 'utf8') || '{}') || {};
    if (!Array.isArray(j.harnessPids) || !j.harnessPids.includes(pid)) return;
    writeFileSync(marker, JSON.stringify({ harnessPids: j.harnessPids.filter((x) => x !== pid) }));
    utimesSync(marker, st.atime, st.mtime);
  } catch { /* best effort */ }
}

export function sccacheInstalled(env = process.env) {
  const bin = findOnPath('sccache', env);
  if (!bin) return null;
  const r = spawnSync(bin, ['--version'], { encoding: 'utf8', timeout: 5000 });
  return r.status === 0 ? bin : null;
}

