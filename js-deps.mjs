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
// GitHub credentials are stripped from the installer env, and with scripts off
// pnpm's pnpmfile / Yarn Classic's .yarnrc are ignored and Yarn 2+ is skipped.
// A repository .npmrc that sets a program-running key (git, script-shell, …) skips the install.
// Installs are cached by a hash of the lockfile + package.json + manager +
// install config (.npmrc etc., npm_config_*/NODE_ENV) + Node ABI/platform under
// `<stateHome>/js-deps/<hash>/node_modules`; a hit copies the cached tree and
// skips the install. Fail-open: any failure is logged and the agent starts anyway.
//
// By DEFAULT (#515) nothing runs on the host: the worker restores a cache hit (a file
// copy) or hands the agent the install command, which it runs inside its sandbox with
// scripts off and credentials unset. `jsDeps.host: true` / NANO_JS_DEPS_HOST=on opts in
// to the host-side install described above (and only then can scripts be enabled).
//
// Config (`config.json` `jsDeps`): { enabled?, host?, scripts?, dirs?: [relative dirs],
// timeoutMs?, cacheEntries? }. Env: NANO_JS_DEPS=off, NANO_JS_DEPS_SCRIPTS=on,
// NANO_JS_DEPS_DIRS=a,b (extra workspace dirs relative to the workspace root).

import { spawn, spawnSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { existsSync, linkSync, mkdirSync, readdirSync, readFileSync, realpathSync, renameSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { cp, rename, rm } from 'node:fs/promises';
import { delimiter, dirname, isAbsolute, join, normalize, relative, sep } from 'node:path';

// Ordered: the first lockfile present picks the manager.
export const JS_LOCKFILES = Object.freeze([
  // npm ci prefers npm-shrinkwrap.json over package-lock.json: detect (and hash) the one it reads.
  { file: 'npm-shrinkwrap.json', manager: 'npm' },
  { file: 'package-lock.json', manager: 'npm' },
  { file: 'pnpm-lock.yaml', manager: 'pnpm' },
  { file: 'yarn.lock', manager: 'yarn' },
]);

export const BIOME_DIR_KEYS = Object.freeze(['BIOME_HOME', 'BIOME_LOG_PATH']);
const OFF = /^(0|false|off|no)$/i;
const ON = /^(1|true|on|yes)$/i;

export function resolveJsDepsConfig(cfg = {}, { env = process.env } = {}) {
  const c = cfg && typeof cfg === 'object' ? cfg : {};
  const enabled = env.NANO_JS_DEPS != null && String(env.NANO_JS_DEPS).trim() !== '' ? !OFF.test(String(env.NANO_JS_DEPS).trim()) : c.enabled !== false;
  // Default: the install runs INSIDE the agent sandbox (the agent runs the command we
  // hand it, scripts off, credentials unset). Host-side install is an explicit opt-in.
  const host = env.NANO_JS_DEPS_HOST != null && String(env.NANO_JS_DEPS_HOST).trim() !== '' ? ON.test(String(env.NANO_JS_DEPS_HOST).trim()) : c.host === true;
  // Lifecycle scripts are only ever enabled for an opted-in host install.
  const scripts = host && (env.NANO_JS_DEPS_SCRIPTS != null && String(env.NANO_JS_DEPS_SCRIPTS).trim() !== '' ? ON.test(String(env.NANO_JS_DEPS_SCRIPTS).trim()) : c.scripts === true);
  const extra = [
    ...(Array.isArray(c.dirs) ? c.dirs : []),
    ...String(env.NANO_JS_DEPS_DIRS || '').split(','),
  ].map((d) => String(d).trim()).filter(Boolean);
  const dirs = ['.', ...extra.filter(safeRelDir)];
  const timeoutMs = Number(c.timeoutMs) > 0 ? Number(c.timeoutMs) : 10 * 60_000;
  const cacheEntries = Number.isInteger(c.cacheEntries) && c.cacheEntries >= 0 ? c.cacheEntries : 8;
  return { enabled, host, scripts, dirs: [...new Set(dirs.map((d) => normalize(d)))], timeoutMs, cacheEntries };
}

// A configured dir must stay inside the workspace.
function safeRelDir(d) {
  if (isAbsolute(d)) return false;
  const n = normalize(d);
  return n !== '..' && !n.startsWith('..' + sep);
}

// The real path of `rel` under `workspaceDir`, or null when a symlink takes it
// outside the workspace (or it does not exist).
export function resolveInsideWorkspace(workspaceDir, rel) {
  try {
    const root = realpathSync(workspaceDir);
    const real = realpathSync(join(root, rel));
    const r = relative(root, real);
    if (r === '' || (!isAbsolute(r) && r !== '..' && !r.startsWith('..' + sep))) return real;
  } catch { /* missing */ }
  return null;
}

// Yarn 2+ (berry): a .yarnrc.yml or a `__metadata:` lockfile.
// Repository files are read only when they are regular files of bounded size: a
// committed symlink to /dev/zero or a FIFO must never reach a synchronous read.
export const JS_REPO_FILE_MAX_BYTES = 64 * 1024 * 1024;
export function readRepoFile(path, encoding) {
  const st = statSync(path);
  if (!st.isFile()) { const e = new Error(`not a regular file: ${path}`); e.code = 'ENOTREG'; throw e; }
  if (st.size > JS_REPO_FILE_MAX_BYTES) { const e = new Error(`file too large: ${path}`); e.code = 'EFBIG'; throw e; }
  return encoding ? readFileSync(path, encoding) : readFileSync(path);
}
export function isRegularRepoFile(path) {
  try { const st = statSync(path); return st.isFile() && st.size <= JS_REPO_FILE_MAX_BYTES; } catch { return false; }
}

export function isModernYarn(dir) {
  if (existsSync(join(dir, '.yarnrc.yml'))) return true;
  try { return /^__metadata:/m.test(readRepoFile(join(dir, 'yarn.lock'), 'utf8').slice(0, 4096)); } catch { return false; }
}

// Crash recovery (#529): while the worker installs or restores a dir's node_modules a
// pending marker exists; a node_modules left beside a marker is a crashed, partial tree
// that the next run removes and redoes. The marker lives in the git dir when the
// workspace has one (never in the worktree), else beside node_modules.
export function jsDepsPendingMarker(dir, workspaceDir = dir) {
  const gitDir = join(workspaceDir, '.git');
  let inGit = false;
  try { inGit = statSync(gitDir).isDirectory(); } catch { /* no git dir */ }
  if (!inGit) return join(dir, '.nano-js-deps-pending');
  return join(gitDir, 'nano-js-deps', `pending-${createHash('sha256').update(relative(workspaceDir, dir) || '.').digest('hex').slice(0, 16)}`);
}
function setPending(marker, installer = null, nonce = null) {
  mkdirSync(dirname(marker), { recursive: true });
  // The installer's identity (pid + start token, so a reused pid is never mistaken for it)
  // lets the next run tell a surviving detached installer from a dead one (#529). A launch
  // nonce marks a launcher handshake; a fresh marker (rename) invalidates a stale launcher.
  const body = `${JSON.stringify({ worker: process.pid, workerStart: selfStartToken(), ...(nonce ? { nonce } : {}), ...(installer ? { installer: installer.pid, start: installer.start } : {}) })}\n`;
  const tmp = `${marker}.${process.pid}.tmp`;
  writeFileSync(tmp, body);
  try { renameSync(tmp, marker); } catch (e) { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } throw e; }
}
// A stable per-process start token: /proc stat starttime on Linux, else `ps -o lstart`; null if unknown.
// `ps lstart` renders in the caller's timezone and locale: both are pinned so a worker with
// different TZ/LANG settings derives the same token for the same process (#529).
export const START_TOKEN_PS_ENV = Object.freeze({ TZ: 'UTC', LC_ALL: 'C', LANG: 'C' });
export function processStartToken(pid) {
  try { const st = readFileSync(`/proc/${pid}/stat`, 'utf8'); return `proc:${st.slice(st.lastIndexOf(')') + 2).split(' ')[19]}`; } catch { /* no /proc */ }
  try { const r = spawnSync('ps', ['-o', 'lstart=', '-p', String(pid)], { encoding: 'utf8', timeout: 2000, env: { ...process.env, ...START_TOKEN_PS_ENV } }); const t = r.status === 0 ? r.stdout.trim() : ''; return t ? `ps:${t}` : null; } catch { return null; }
}
let selfStart;
function selfStartToken() { if (selfStart === undefined) selfStart = processStartToken(process.pid); return selfStart; }
// The launcher's exclusive claim on its launch (#529): created with O_EXCL by EITHER the launcher
// (before it publishes itself and starts the package manager) OR a recovery revoking that launch.
// Whoever creates it first wins, so a launcher paused between its nonce check and its publication
// can never start an installer after a recovery has invalidated the launch.
export function jsDepsLaunchClaim(marker, nonce) { return `${marker}.claim-${String(nonce).replace(/[^0-9a-zA-Z]/g, '')}`; }
// Atomic exclusive publish: write a private temp file, then hard-link it into place (EEXIST when
// taken). A reader never sees a partially written claim.
function publishExclusive(path, body) {
  const tmp = `${path}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmp, body, { flag: 'wx' });
  try { linkSync(tmp, path); } finally { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } }
}
function readClaim(claim) { try { return JSON.parse(readFileSync(claim, 'utf8')); } catch (e) { return e?.code === 'ENOENT' ? null : {}; } }
// The launcher runs detached (a process-group leader), so the package manager it starts shares
// its pgid. A launcher SIGKILLed while that child survives leaves the group alive: the install is
// live until the whole group is gone. A pgid is never reused as a pid while the group exists, so a
// dead launcher pid with a live group is still our installer; a live pid with a mismatched start
// token is a reused pid (its group, if any, is not ours) (#529).
function launcherLive(pid, start, alive, startToken, groupAlive) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  if (alive(pid)) {
    const cur = startToken(pid);
    return !(start && cur && cur !== start);
  }
  return groupAlive(pid);
}
function claimLive(c, alive, startToken, groupAlive) {
  return launcherLive(Number(c?.launcher), c?.start, alive, startToken, groupAlive);
}
// Revoke a nonce launch (recovery): true when no launcher holds or can still take the claim.
export function revokeLaunch(marker, { alive = pidAlive, startToken = processStartToken, groupAlive = pgidAlive } = {}) {
  let m; try { m = JSON.parse(readFileSync(marker, 'utf8')); } catch { return true; }
  // Every nonce launch goes through its claim, even when the marker already names an installer:
  // a launcher that publishes between the liveness check and this reread holds a live claim (#529).
  if (!m?.nonce) return true;
  const claim = jsDepsLaunchClaim(marker, m.nonce);
  try { publishExclusive(claim, `${JSON.stringify({ revoked: true, worker: process.pid })}\n`); return true; } catch (e) {
    if (e?.code !== 'EEXIST') return false;
    const c = readClaim(claim);
    if (!c) return false;
    if (c.revoked === true) return true;
    if (c.launcher) return !claimLive(c, alive, startToken, groupAlive);
    // Claims are published atomically (written then hard-linked), so an unreadable one was not
    // written by a known launcher: unconfirmed, never assumed dead from its age.
    return false;
  }
}
// A launch handshake (#529) that has not recorded its installer yet is treated as live for
// this long: the launcher records itself before it starts the package manager, so a
// worker-only marker past the grace has no installer that could still be writing.
export const LAUNCH_GRACE_MS = 30_000;
// True when the marker names an installer that may still be running (alive with a matching
// start token, or alive with an unknown token: conservative), or a launch whose launcher may
// not have recorded itself yet. Legacy pid-only markers: false.
export function pendingInstallerAlive(marker, { alive = pidAlive, startToken = processStartToken, groupAlive = pgidAlive, now = Date.now() } = {}) {
  let m; try { m = JSON.parse(readFileSync(marker, 'utf8')); } catch { return false; }
  const pid = Number(m?.installer);
  if (!Number.isInteger(pid) || pid <= 0) {
    if (!m?.nonce) return false;
    // A launcher that claimed the launch is the installer's parent: live while it is.
    const c = readClaim(jsDepsLaunchClaim(marker, m.nonce));
    if (c && !c.revoked && c.launcher) return claimLive(c, alive, startToken, groupAlive);
    // The worker extends the grace only while it is verifiably the same process (start token
    // recorded and matching): a reused or unverifiable pid falls back to the grace limit.
    if (Number.isInteger(m.worker) && m.worker > 0 && m.worker !== process.pid && alive(m.worker)) {
      const cur = m.workerStart ? startToken(m.worker) : null;
      if (cur && cur === m.workerStart) return true;
    }
    let age = Infinity; try { age = now - statSync(marker).mtimeMs; } catch { /* gone */ }
    return age < LAUNCH_GRACE_MS;
  }
  return launcherLive(pid, m.start, alive, startToken, groupAlive);
}
// The launcher (#529): records its own pid + start token in the marker (only while the marker
// still carries its nonce, so a recovery that replaced it wins) BEFORE it starts the package
// manager, then runs it in its process group and mirrors its exit. A worker killed between the
// spawn and its own bookkeeping can therefore never leave an unrecorded installer writing.
const LAUNCHER_SRC = `'use strict';
const fs = require('fs'); const cp = require('child_process');
const [marker, nonce, cmd, ...args] = process.argv.slice(1);
let m; try { m = JSON.parse(fs.readFileSync(marker, 'utf8')); } catch { process.exit(75); }
if (!m || m.nonce !== nonce) process.exit(75);
let start = null;
try { const st = fs.readFileSync('/proc/' + process.pid + '/stat', 'utf8'); start = 'proc:' + st.slice(st.lastIndexOf(')') + 2).split(' ')[19]; } catch {
  try { const r = cp.spawnSync('ps', ['-o', 'lstart=', '-p', String(process.pid)], { encoding: 'utf8', timeout: 2000, env: Object.assign({}, process.env, ${JSON.stringify(START_TOKEN_PS_ENV)}) }); const t = r.status === 0 ? r.stdout.trim() : ''; if (t) start = 'ps:' + t; } catch {}
}
const claim = marker + '.claim-' + String(nonce).replace(/[^0-9a-zA-Z]/g, '');
const ctmp = claim + '.' + process.pid + '.' + Date.now() + '.tmp';
try { fs.writeFileSync(ctmp, JSON.stringify({ launcher: process.pid, start }) + '\\n', { flag: 'wx' }); fs.linkSync(ctmp, claim); } catch { try { fs.rmSync(ctmp, { force: true }); } catch {} process.exit(75); }
try { fs.rmSync(ctmp, { force: true }); } catch {}
const tmp = marker + '.' + process.pid + '.tmp';
try { fs.writeFileSync(tmp, JSON.stringify(Object.assign({}, m, { installer: process.pid, start })) + '\\n'); fs.renameSync(tmp, marker); } catch { try { fs.rmSync(tmp, { force: true }); } catch {} process.exit(75); }
const c = cp.spawn(cmd, args, { stdio: 'inherit' });
for (const s of ['SIGTERM', 'SIGINT', 'SIGHUP']) process.on(s, () => { try { c.kill(s); } catch {} });
c.on('error', (e) => { process.stderr.write(String(e && e.code === 'ENOENT' ? cmd + ' not found on PATH' : (e && e.message) || e) + '\\n'); process.exit(127); });
c.on('exit', (code, sig) => { if (sig) { try { process.kill(process.pid, sig); } catch {} } process.exit(code == null ? 1 : code); });
`;
/** Pure: the launcher argv wrapping `cmd args` for `marker`/`nonce` (#529). */
export function jsInstallLauncherArgv(marker, nonce, cmd, args) {
  return [process.execPath, ['-e', LAUNCHER_SRC, marker, nonce, cmd, ...args]];
}
// Test hook: runs after a cache restore marks the dir pending, before the copy (#529).
let restoreHook = null;
export function setJsDepsRestoreHook(fn) { restoreHook = fn; }
function clearPending(marker) {
  // The launch claim of the cleared marker goes with it; revoked claims of older nonces stay so
  // a paused stale launcher can never take them later.
  try { const m = JSON.parse(readFileSync(marker, 'utf8')); const c = m?.nonce ? jsDepsLaunchClaim(marker, m.nonce) : null; if (c && readClaim(c)?.launcher) rmSync(c, { force: true }); } catch { /* none */ }
  try { rmSync(marker, { force: true }); } catch { /* best effort */ }
}

// The install a dir needs, or null (no lockfile, or node_modules already present).
// `marker` (see jsDepsPendingMarker): a node_modules under a pending marker counts as absent.
export function detectJsInstall(dir, { marker = null } = {}) {
  if (!isRegularRepoFile(join(dir, 'package.json'))) return null;
  if (existsSync(join(dir, 'node_modules')) && !(marker && existsSync(marker))) return null;
  for (const l of JS_LOCKFILES) {
    if (!existsSync(join(dir, l.file))) continue;
    if (!isRegularRepoFile(join(dir, l.file))) return null; // nonregular/oversized lockfile: never read it
    const modernYarn = l.manager === 'yarn' && isModernYarn(dir);
    return { dir, manager: l.manager, lockfile: l.file, ...(modernYarn ? { modernYarn: true } : {}) };
  }
  return null;
}

// Pure: argv for a locked install.
// With scripts off, repository-controlled package-manager startup code is disabled
// too: pnpm's .pnpmfile.cjs (--ignore-pnpmfile) and Yarn Classic's .yarnrc
// (`yarn-path` runs a repo file; --no-default-rc). Modern Yarn runs the repo's
// yarnPath release and plugins, so it returns null (not installed) with scripts off.
export function jsInstallArgv(manager, { scripts = false, modernYarn = false } = {}) {
  const ig = scripts ? [] : ['--ignore-scripts'];
  if (manager === 'pnpm') return ['pnpm', ['install', '--frozen-lockfile', ...ig, ...(scripts ? [] : ['--ignore-pnpmfile'])]];
  if (manager === 'yarn' && modernYarn) return scripts ? ['yarn', ['install', '--immutable']] : null;
  if (manager === 'yarn') return ['yarn', ['install', '--frozen-lockfile', ...ig, ...(scripts ? [] : ['--no-default-rc'])]];
  return ['npm', ['ci', '--no-audit', '--no-fund', ...ig]];
}

// With scripts off, a repository .npmrc must not configure anything that runs a
// program (npm/pnpm/Yarn Classic all read it): refuse the install when it does.
const NPMRC_EXEC_KEYS = /^(git|script-shell|shell|node-options|onload-script|userconfig|globalconfig|init-module|editor|browser|viewer|prefix|globalignorefile|node-gyp|npm-path|pnpmfile|global-pnpmfile|package-manager-strict|manage-package-manager-versions|use-node-version|node-version|yarn-path)$/i;
export function unsafeNpmrcKeys(text) {
  const bad = [];
  for (const raw of String(text || '').split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line[0] === '#' || line[0] === ';' || line[0] === '[') continue;
    const eq = line.indexOf('=');
    const key = (eq < 0 ? line : line.slice(0, eq)).trim().replace(/^["']|["']$/g, '').replace(/\[\]$/, '');
    if (NPMRC_EXEC_KEYS.test(key) && !bad.includes(key.toLowerCase())) bad.push(key.toLowerCase());
  }
  return bad;
}
export function repoNpmrcRisk(dir, workspaceDir = dir) {
  // Every ancestor from the install dir up to the checkout root: npm reads the
  // .npmrc of an intermediate workspace root too (nested workspaces).
  const dirs = [dir];
  if (workspaceDir && workspaceDir !== dir) {
    const rel = relative(workspaceDir, dir);
    if (rel && !rel.startsWith('..') && !isAbsolute(rel)) {
      for (let d = dirname(dir); d !== workspaceDir && relative(workspaceDir, d) && !relative(workspaceDir, d).startsWith('..'); d = dirname(d)) dirs.push(d);
    }
    dirs.push(workspaceDir);
  }
  for (const d of dirs) {
    let text;
    try { text = readRepoFile(join(d, '.npmrc'), 'utf8'); } catch (e) { if (e?.code === 'ENOENT') continue; return `unreadable .npmrc (${e?.code || 'error'})`; }
    const bad = unsafeNpmrcKeys(text);
    if (bad.length) return `.npmrc sets ${bad.join(', ')}`;
  }
  return null;
}

// Files and env that change the installed tree besides the lockfile.
export const JS_INSTALL_CONFIG_FILES = Object.freeze(['.npmrc', '.yarnrc', '.yarnrc.yml', 'pnpm-workspace.yaml']);
const INSTALL_ENV_RE = /^(NODE_ENV|npm_config_.*|NPM_CONFIG_.*|YARN_.*|PNPM_.*)$/;

// Workspaces put node_modules under member packages too; only the root is cached.
export function hasJsWorkspaces(dir) {
  if (existsSync(join(dir, 'pnpm-workspace.yaml'))) return true;
  try { return JSON.parse(readRepoFile(join(dir, 'package.json'), 'utf8'))?.workspaces != null; } catch { return true; }
}

// Install config that interpolates the environment (`${VAR}` in .npmrc etc.) resolves to values
// the cache key does not see, so such trees are never cached.
export function usesConfigInterpolation(dir) {
  return JS_INSTALL_CONFIG_FILES.some((f) => { try { return readRepoFile(join(dir, f), 'utf8').includes('${'); } catch (e) { return e?.code !== 'ENOENT'; } });
}

// Local-path dependency specs (file:/link:/portal: or a relative/absolute path):
// their contents are not in the cache key, so such manifests are never cached.
const LOCAL_DEP_RE = /^(file:|link:|portal:|\.{1,2}\/|\/|~\/)/;
export function hasLocalJsDeps(dir) {
  try {
    const pkg = JSON.parse(readRepoFile(join(dir, 'package.json'), 'utf8'));
    for (const f of ['dependencies', 'devDependencies', 'optionalDependencies', 'peerDependencies', 'overrides', 'resolutions']) {
      const stack = [pkg?.[f]];
      while (stack.length) { const o = stack.pop(); if (!o || typeof o !== 'object') continue; for (const v of Object.values(o)) { if (typeof v === 'string' ? LOCAL_DEP_RE.test(v.trim()) : (stack.push(v), false)) return true; } }
    }
    return false;
  } catch { return true; }
}

// Yarn Classic Plug'n'Play writes .pnp.js beside node_modules (installConfig.pnp, or a
// .yarnrc/--pnp setting); a node_modules-only cache entry would restore a broken tree.
export function usesYarnPnp(dir) {
  try { if (/(^|\s)(--install\.)?-?-?pnp\b/m.test(readRepoFile(join(dir, '.yarnrc'), 'utf8'))) return true; } catch { /* none */ }
  try { const pkg = JSON.parse(readRepoFile(join(dir, 'package.json'), 'utf8')); return !!(pkg?.installConfig && pkg.installConfig.pnp); } catch { return true; }
}

// A pnpm virtual store / modules dir (or Yarn modules-folder) configured away from
// node_modules puts packages outside the cached tree: restoring only node_modules would
// leave dangling links (#515). Fail closed: any such key disables caching.
const OUTSIDE_STORE_NPMRC = /^\s*(virtual-store-dir|modules-dir|store-dir|node-linker)\s*=/im;
const OUTSIDE_STORE_YAML = /^\s*(virtualStoreDir|modulesDir|storeDir|nodeLinker)\s*:/m;
const OUTSIDE_STORE_YARNRC = /(^|\s)-?-?modules-folder\b/m;
export function installsOutsideNodeModules(dir) {
  const probe = (f, re) => { try { return re.test(readRepoFile(join(dir, f), 'utf8')); } catch (e) { return e?.code !== 'ENOENT'; } };
  return probe('.npmrc', OUTSIDE_STORE_NPMRC) || probe('pnpm-workspace.yaml', OUTSIDE_STORE_YAML) || probe('.yarnrc', OUTSIDE_STORE_YARNRC);
}
const PNP_ARTIFACTS = ['.pnp.js', '.pnp.cjs', '.pnp.loader.mjs', '.pnp.data.json'];
export function hasPnpArtifacts(dir) { return PNP_ARTIFACTS.some((f) => existsSync(join(dir, f))); }

export function jsInstallHash({ dir, manager, lockfile }, { scripts = false } = {}, { env = process.env, runtime = process } = {}) {
  const h = createHash('sha256');
  h.update(`${manager}\0${lockfile}\0${scripts ? 1 : 0}\0`);
  h.update(`${runtime.versions?.modules}\0${runtime.platform}\0${runtime.arch}\0`);
  for (const k of Object.keys(env || {}).filter((k) => INSTALL_ENV_RE.test(k)).sort()) h.update(`${k}=${env[k]}\0`);
  h.update(readRepoFile(join(dir, lockfile)));
  h.update('\0');
  h.update(readRepoFile(join(dir, 'package.json')));
  for (const f of JS_INSTALL_CONFIG_FILES) { h.update(`\0${f}\0`); let buf; try { buf = readRepoFile(join(dir, f)); } catch (e) { if (e?.code !== 'ENOENT') throw e; } h.update(buf ?? '-'); }
  return h.digest('hex').slice(0, 32);
}

// GitHub credentials never reach the installer: it runs outside the sandbox.
export const JS_INSTALL_STRIP_ENV = Object.freeze(['GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'GH_PAT', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN', 'GIT_ASKPASS', 'SSH_AUTH_SOCK']);
// `stripNames` adds the job's own credential names (e.g. a custom repository.authRef)
// and `secretValues` its known credential values (repo token, resolved secrets).
export const JS_INSTALL_FS_ENV = new Set(['PATH', 'HOME', 'PWD', 'OLDPWD', 'TMPDIR', 'TMP', 'TEMP', 'SHELL', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA', 'XDG_CACHE_HOME', 'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'NODE', 'COMSPEC', 'SYSTEMROOT']);
// With scripts off, repository-controlled Corepack config (.corepack.env, custom URLs,
// package.json#packageManager) must not pick the installer that runs on the host.
export const JS_INSTALL_COREPACK_LOCK = Object.freeze({ COREPACK_ENV_FILE: '0', COREPACK_ENABLE_PROJECT_SPEC: '0', COREPACK_ENABLE_UNSAFE_CUSTOM_URLS: '0', COREPACK_ENABLE_AUTO_PIN: '0', COREPACK_ENABLE_DOWNLOAD_PROMPT: '0' });
// True when the env has at least one absolute PATH entry (an empty PATH searches cwd on POSIX).
export function jsInstallPathUsable(env = {}) {
  const k = ['PATH', 'Path', 'path'].find((n) => typeof env[n] === 'string');
  return !!k && env[k].split(delimiter).some((e) => e !== '' && isAbsolute(e));
}
export function jsInstallEnv(env = {}, { stripNames = [], secretValues = [], scripts = false } = {}) {
  const out = { ...env };
  const names = [...new Set([...JS_INSTALL_STRIP_ENV, ...(stripNames || []).filter((k) => typeof k === 'string' && k)])];
  const values = [...names.map((k) => out[k]), ...(secretValues || [])].filter((v) => typeof v === 'string' && v.length >= 8);
  for (const k of names) delete out[k];
  // Slash-containing secrets are matched too; only known filesystem variables are exempt
  // (by NAME), so a credential alias can never survive because its value has a '/'.
  for (const [k, v] of Object.entries(out)) if (!JS_INSTALL_FS_ENV.has(k.toUpperCase()) && typeof v === 'string' && values.some((s) => v.includes(s))) delete out[k];
  // A relative/empty PATH entry resolves against the checkout, so a repo-provided
  // npm/pnpm/yarn could run outside the sandbox: drop cwd-dependent entries.
  for (const pk of ['PATH', 'Path', 'path']) {
    if (typeof out[pk] === 'string') out[pk] = out[pk].split(delimiter).filter((e) => e !== '' && isAbsolute(e)).join(delimiter);
  }
  if (!scripts) {
    Object.assign(out, JS_INSTALL_COREPACK_LOCK);
    // NODE_OPTIONS (--require/--import/--loader ./x) can preload checkout code into the
    // installer's Node process before --ignore-scripts applies: drop it (any case).
    for (const k of Object.keys(out)) if (k.toUpperCase() === 'NODE_OPTIONS') delete out[k];
  }
  return out;
}

/** Names (never values) of variables jsInstallEnv would strip from `env`: credential names plus aliases carrying a credential value. */
export function credentialAliasNames(env = {}, { stripNames = [], secretValues = [] } = {}) {
  const kept = jsInstallEnv(env, { stripNames, secretValues, scripts: true });
  return Object.keys(env || {}).filter((k) => !(k in kept) && /^[A-Za-z_][A-Za-z0-9_]*$/.test(k)).sort();
}

export function runInstall(cmd, args, { cwd, env, timeoutMs, signal, spawnFn = spawn, onSpawn = null, onExit = null, groupAlive = spawnFn === spawn ? pgidAlive : null }) {
  return new Promise((resolve) => {
    let child;
    try { child = spawnFn(cmd, args, { cwd, env, stdio: ['ignore', 'ignore', 'pipe'], detached: process.platform !== 'win32' }); } catch (e) { resolve({ ok: false, error: e?.message || String(e) }); return; }
    if (onSpawn && child?.pid) { try { onSpawn(child.pid); } catch { /* best effort */ } }
    let stderr = '';
    let done = false;
    const kill = () => { try { process.kill(-child.pid, 'SIGKILL'); } catch { try { child.kill('SIGKILL'); } catch { /* gone */ } } };
    // On timeout/abort, resolve only once the killed installer has exited (bounded), so the
    // caller never starts the harness or reaps the workspace while it is still writing (#515).
    let killing = false;
    const killAndWait = (error) => {
      if (done || killing) return; killing = true; kill();
      const gone = () => child?.exitCode != null || child?.signalCode != null || !child?.pid;
      if (gone() || typeof child?.once !== 'function') { finish({ ok: false, error }); return; }
      const w = setTimeout(() => finish({ ok: false, error: `${error}; installer exit not confirmed`, unconfirmed: true }), KILL_DRAIN_MS);
      child.once('exit', () => { clearTimeout(w); finish({ ok: false, error }); });
    };
    const t = setTimeout(() => killAndWait(`timed out after ${timeoutMs}ms`), timeoutMs);
    const onAbort = () => killAndWait('aborted');
    // The installer runs detached as a process-group leader: its exit alone does not prove the
    // install stopped (a SIGKILLed launcher can leave the package manager running in its group).
    // Before reporting, kill whatever is left of the group and wait (bounded) for it to be gone;
    // a group that outlives the drain is reported `unconfirmed`, never cleaned up under (#529).
    let settling = false;
    function finish(r) {
      if (done || settling) return;
      const pg = child?.pid;
      if (groupAlive && pg && (() => { try { return groupAlive(pg); } catch { return true; } })()) {
        settling = true;
        try { process.kill(-pg, 'SIGKILL'); } catch { /* gone or not ours */ }
        const until = Date.now() + KILL_DRAIN_MS;
        const poll = () => {
          let live = true; try { live = groupAlive(pg); } catch { /* assume live */ }
          if (!live) { settling = false; complete(r); return; }
          if (Date.now() >= until) { settling = false; complete({ ok: false, error: `${r.error || 'installer exited'}; installer process group still alive`, unconfirmed: true }, true); return; }
          setTimeout(poll, 25);
        };
        poll();
        return;
      }
      complete(r);
    }
    function complete(r, keepRecorded = false) {
      if (done) return; done = true; clearTimeout(t); signal?.removeEventListener?.('abort', onAbort);
      // Unrecord the installer PID only once it is gone (a kill may still be in flight on
      // timeout/abort), so a later spawn never sits behind a stale dead PID (#507).
      const unrecord = () => { if (onExit && child?.pid) { try { onExit(child.pid); } catch { /* best effort */ } } };
      if (keepRecorded) {
        // Keep watching the surviving group after reporting `unconfirmed`, and unrecord only
        // once it is confirmed gone, so the caller's release (onExit) is never lost (#529).
        const pg = child.pid;
        const watch = () => {
          let live = true; try { live = groupAlive(pg); } catch { /* assume live */ }
          if (!live) { unrecord(); return; }
          const w = setTimeout(watch, UNCONFIRMED_POLL_MS); w.unref?.();
        };
        const w0 = setTimeout(watch, UNCONFIRMED_POLL_MS); w0.unref?.();
        resolve(r); return;
      }
      if (child?.pid && child.exitCode == null && child.signalCode == null && typeof child.once === 'function') child.once('exit', unrecord); else unrecord();
      resolve(r);
    }
    child.stderr?.on('data', (d) => { stderr = (stderr + d).slice(-2000); });
    child.on('error', (e) => { if (!killing) finish({ ok: false, error: e?.code === 'ENOENT' ? `${cmd} not found on PATH` : (e?.message || String(e)) }); });
    child.on('close', (code) => { if (!killing) finish(code === 0 ? { ok: true } : { ok: false, error: `exit ${code}: ${stderr.trim().split('\n').slice(-3).join(' | ')}` }); });
    // Wire the abort only once every handler and `settling` exist: an already-aborted signal
    // finishes synchronously, and a failed spawn's 'error' must still be handled (#529).
    if (signal) { if (signal.aborted) onAbort(); else signal.addEventListener('abort', onAbort, { once: true }); }
  });
}
export const KILL_DRAIN_MS = 5000;
export const UNCONFIRMED_POLL_MS = 1000;

// Shell-quote one word (POSIX single quotes).
function shq(s) { return /^[\w@%+=:,./-]+$/.test(s) ? s : `'${String(s).replace(/'/g, `'\\''`)}'`; }

// The command the agent runs in its sandbox (#515): credential variables unset and
// NODE_OPTIONS dropped via `env -u`, Corepack project config locked, scripts off.
export function sandboxInstallCommand(rel, argv, stripNames = []) {
  const names = [...new Set([...JS_INSTALL_STRIP_ENV, 'NODE_OPTIONS', ...(stripNames || []).filter((k) => typeof k === 'string' && /^[A-Za-z_][A-Za-z0-9_]*$/.test(k))])];
  const [cmd, args] = argv;
  const words = ['env', ...names.flatMap((n) => ['-u', n]), ...Object.entries(JS_INSTALL_COREPACK_LOCK).map(([k, v]) => `${k}=${v}`), cmd, ...args];
  const run = words.map(shq).join(' ');
  // `CDPATH=` so an inherited CDPATH cannot redirect the cd; `--` and a `./` prefix so a
  // directory name beginning with '-' is never parsed as an option (#539).
  const dir = rel.startsWith('/') || rel.startsWith('./') ? rel : `./${rel}`;
  return rel === '.' ? run : `(CDPATH= cd -- ${shq(dir)} && ${run})`;
}

export const JS_DEPS_NOTE_HEADING = '## JavaScript dependencies';
/** Append the sandboxed install commands to the task prompt (idempotent, never mutates). */
export function withJsDepsNote(envelope, rows = []) {
  const cmds = (rows || []).filter((r) => r?.source === 'sandbox' && r.command).map((r) => r.command);
  if (!cmds.length || !envelope || typeof envelope !== 'object' || !envelope.task || typeof envelope.task.prompt !== 'string') return envelope;
  if (envelope.task.prompt.includes(JS_DEPS_NOTE_HEADING)) return envelope;
  const note = [JS_DEPS_NOTE_HEADING, 'The workspace has a lockfile but no `node_modules`. Before you run tests, linters or builds, install the locked dependencies from the workspace root with exactly:', '', ...cmds.map((c) => `    ${c}`), '', 'Keep `--ignore-scripts`; do not add credentials to this command.'].join('\n');
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n\n${note}` } };
}

const STAGING_MAX_AGE_MS = 24 * 60 * 60 * 1000;
function pidAlive(pid) {
  try { process.kill(pid, 0); return true; } catch (e) { return e?.code === 'EPERM'; }
}
// True while any process of the group `pgid` exists (never on Windows: no process groups).
function pgidAlive(pgid) {
  if (process.platform === 'win32') return false;
  try { process.kill(-pgid, 0); return true; } catch (e) { return e?.code === 'EPERM'; }
}
// Owner pid of a `.tmp-<hash>-<pid>-<t0>` / `.evict-<pid>-…` staging dir, else null.
export function stagingOwnerPid(name) {
  const m = /^\.tmp-[0-9a-f]+-(\d+)-\d+$/.exec(name) || /^\.evict-(\d+)-/.exec(name);
  return m ? Number(m[1]) : null;
}
// Reclaim staging dirs abandoned by a killed worker (#507): owner pid dead, or older
// than a day (pid reuse). Our own pid's dirs may belong to a concurrent job: age only.
export async function reclaimStaging(root, { now = Date.now(), alive = pidAlive } = {}) {
  let names;
  try { names = readdirSync(root); } catch { return; }
  for (const n of names) {
    const pid = stagingOwnerPid(n);
    if (pid == null) continue;
    const p = join(root, n);
    let age;
    try { age = now - statSync(p).mtimeMs; } catch { continue; }
    if (age <= STAGING_MAX_AGE_MS && (pid === process.pid || alive(pid))) continue;
    try { await rm(p, { recursive: true, force: true }); } catch { /* best effort */ }
  }
}

export async function pruneCache(root, keep) {
  await reclaimStaging(root);
  let entries;
  try { entries = readdirSync(root).filter((n) => !n.startsWith('.')).map((n) => { const p = join(root, n); return { p, m: statSync(p).mtimeMs }; }); } catch { return; }
  entries.sort((a, b) => b.m - a.m);
  // Unpublish atomically (rename out of the hash path) before the recursive delete, so a
  // concurrent restore never copies a half-deleted tree (#507).
  for (const e of entries.slice(keep)) {
    const dead = join(root, `.evict-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`);
    try { await rename(e.p, dead); } catch { continue; }
    try { await rm(dead, { recursive: true, force: true }); } catch { /* best effort */ }
  }
}

// Async (never blocks heartbeats) and abort-aware: an abort between steps throws.
async function copyTree(from, to, signal) {
  if (signal?.aborted) throw new Error('aborted');
  await cp(from, to, { recursive: true, verbatimSymlinks: true });
  if (signal?.aborted) throw new Error('aborted');
}

// Install the dependencies of every configured dir of `workspaceDir` that needs it.
// Returns one row per dir acted on: { dir, manager, source: 'cache'|'install', ok, ms, error? }.
/**
 * @param {any} workspaceDir
 * @param {Record<string, any>} [opts1]
 */
export async function ensureJsDeps(workspaceDir, { conf, cacheRoot, env = process.env, signal = null, logger = null, prefix = '[nano work]', spawnFn, onSpawn = null, onExit = null, now = Date.now, stripNames = [], secretValues = [], harnessEnv = null, platform = process.platform } = {}) {
  const out = [];
  // A worker killed mid-publish leaves `.tmp-*` staging behind: reclaim before any restore (#529).
  if (cacheRoot && conf?.enabled && conf.host === true) await reclaimStaging(cacheRoot);
  // Biome's home/log dirs (build-env perRun) must exist before the agent's first `biome` run.
  for (const k of BIOME_DIR_KEYS) if (env?.[k]) { try { mkdirSync(env[k], { recursive: true, mode: 0o700 }); } catch { /* best effort */ } }
  if (!conf?.enabled || !workspaceDir) return out;
  // Windows launchers are .cmd files that spawn() cannot run without a shell, and a
  // shell would reintroduce command lookup from the checkout: skip, fail-open (#507).
  if (platform === 'win32') { logger?.info?.(`${prefix} JS deps: not installed on Windows (package-manager .cmd launchers need a shell)`); return out; }
  const host = conf.host === true;
  const scriptsOn = host && !!conf.scripts;
  const installEnv = jsInstallEnv(env || {}, { stripNames, secretValues, scripts: scriptsOn });
  if (host && !jsInstallPathUsable(installEnv)) {
    logger?.warn?.(`${prefix} JS deps: PATH has no absolute entries (a repository installer could run from the checkout); not installed`);
    return out;
  }
  for (const rel of conf.dirs) {
    if (signal?.aborted) break;
    const real = resolveInsideWorkspace(workspaceDir, rel);
    if (!real) { if (rel !== '.') logger?.warn?.(`${prefix} JS deps (${rel}): skipped, not a directory inside the workspace`); continue; }
    let wsReal = workspaceDir; try { wsReal = realpathSync(workspaceDir); } catch { /* keep */ }
    const marker = jsDepsPendingMarker(real, wsReal);
    const need = detectJsInstall(real, { marker });
    if (!need) continue;
    if (existsSync(marker)) {
      // A previous run crashed mid-install/restore: drop the partial tree and redo it (#529).
      // A detached installer of the crashed worker may still be writing: defer, never race it.
      // Revoke the crashed run's launch first (exclusive claim): a launcher paused after its nonce
      // check can then never publish itself or start an installer behind this recovery.
      if (pendingInstallerAlive(marker) || !revokeLaunch(marker)) {
        // The tree is still changing: the caller must not start the harness against it nor reap
        // the workspace under it (`unconfirmed`), and no further dir is processed.
        logger?.warn?.(`${prefix} JS deps (${rel}): an installer from an interrupted run is still running; not installed`);
        out.push({ dir: rel, manager: need.manager, source: 'skipped', ok: false, ms: 0, error: 'previous installer still running', unconfirmed: true });
        break;
      }
      logger?.warn?.(`${prefix} JS deps (${rel}): removing a partial node_modules left by an interrupted install`);
      try { await rm(join(need.dir, 'node_modules'), { recursive: true, force: true }); } catch (e) {
        // Restoring/installing over a partial tree would leave stale files: keep the marker, skip.
        logger?.warn?.(`${prefix} JS deps (${rel}): could not remove the partial node_modules (${e?.code || e?.message}); not installed`);
        out.push({ dir: rel, manager: need.manager, source: 'skipped', ok: false, ms: 0, error: 'partial node_modules could not be removed' });
        continue;
      }
      if (!host) clearPending(marker);
    }
    const argv = jsInstallArgv(need.manager, { scripts: scriptsOn, modernYarn: !!need.modernYarn });
    if (!argv) { logger?.info?.(`${prefix} JS deps (${rel}): Yarn 2+ runs repository code (yarnPath/plugins); not installed while scripts are off`); out.push({ dir: rel, manager: need.manager, source: 'skipped', ok: false, ms: 0, error: 'modern yarn needs jsDeps.scripts' }); continue; }
    if (!scriptsOn) {
      let realWs = workspaceDir; try { realWs = realpathSync(workspaceDir); } catch { /* keep */ }
      const risk = repoNpmrcRisk(need.dir, realWs);
      if (risk) { logger?.warn?.(`${prefix} JS deps (${rel}): ${risk} (can run repository code on the host); not installed while scripts are off`); out.push({ dir: rel, manager: need.manager, source: 'skipped', ok: false, ms: 0, error: `repository ${risk}` }); continue; }
    }
    const t0 = now();
    let hash = null;
    // Not cached: workspaces (nested node_modules), local-path deps (contents not
    // keyed), Yarn PnP (.pnp.js lives outside node_modules) and enabled lifecycle scripts (their outputs live outside node_modules).
    // Only the checkout root is cached: a configured subdirectory can belong to an enclosing
    // workspace (npm then installs into the ancestor), even without a `workspaces` field of its own.
    try { if (!scriptsOn && rel === '.' && !usesConfigInterpolation(need.dir) && !hasJsWorkspaces(need.dir) && !hasLocalJsDeps(need.dir) && !usesYarnPnp(need.dir) && !installsOutsideNodeModules(need.dir)) hash = jsInstallHash(need, conf, { env: host ? installEnv : { ...installEnv, ...(harnessEnv || {}) } }); } catch { /* no cache */ }
    const cached = hash && cacheRoot ? join(cacheRoot, hash, 'node_modules') : null;
    if (cached && existsSync(cached)) {
      try {
        const entry = join(cacheRoot, hash);
        const before = statSync(entry);
        setPending(marker);
        if (restoreHook) await restoreHook({ dir: need.dir, marker });
        await copyTree(cached, join(need.dir, 'node_modules'), signal);
        // An eviction (rename-then-delete) or re-publish during the copy changes the entry's
        // identity: the copy may be incomplete, so fall back to installing.
        const after = statSync(entry);
        if (after.ino !== before.ino || after.dev !== before.dev) throw Object.assign(new Error('cache entry changed during restore'), { code: 'ECHANGED' });
        clearPending(marker);
        try { const d = new Date(); utimesSync(join(cacheRoot, hash), d, d); } catch { /* lru hint */ }
        const ms = now() - t0;
        logger?.info?.(`${prefix} JS deps (${rel}): node_modules restored from cache ${hash.slice(0, 12)} in ${ms}ms`);
        out.push({ dir: rel, manager: need.manager, source: 'cache', ok: true, ms });
        continue;
      } catch (e) {
        try { await rm(join(need.dir, 'node_modules'), { recursive: true, force: true }); clearPending(marker); } catch { /* fall through; marker kept */ }
        if (signal?.aborted) break;
        logger?.warn?.(`${prefix} JS deps (${rel}): cache restore failed (${e?.code || e?.message}); installing`);
      }
    }
    const [cmd, args] = argv;
    if (!host) {
      // Sandboxed (default): the worker never runs the installer; the agent runs this
      // command inside its sandbox before its first turn (scripts off, no credentials).
      // Credential ALIASES (any variable whose value carries a credential) are unset by
      // NAME too, derived from the effective harness env (profile/setup layers included).
      const command = sandboxInstallCommand(rel, argv, [...stripNames, ...credentialAliasNames({ ...(env || {}), ...(harnessEnv || {}) }, { stripNames, secretValues })]);
      logger?.info?.(`${prefix} JS deps (${rel}): install deferred to the agent sandbox: ${command}`);
      out.push({ dir: rel, manager: need.manager, source: 'sandbox', ok: true, ms: 0, command });
      continue;
    }
    // The real spawn goes through the launcher handshake (the launcher records itself before the
    // package manager starts); an injected spawnFn (tests) gets the bare argv.
    const launch = !spawnFn;
    const nonce = launch ? randomBytes(12).toString('hex') : null;
    try { setPending(marker, null, nonce); } catch { /* best effort */ }
    const onInstallerSpawn = (pid) => {
      if (!launch) { try { setPending(marker, { pid, start: processStartToken(pid) }); } catch { /* best effort */ } }
      if (onSpawn) onSpawn(pid);
    };
    const [runCmd, runArgs] = launch ? jsInstallLauncherArgv(marker, nonce, cmd, args) : [cmd, args];
    const r = await runInstall(runCmd, runArgs, { cwd: need.dir, env: installEnv, timeoutMs: conf.timeoutMs, signal, spawnFn, onSpawn: onInstallerSpawn, onExit });
    const ms = now() - t0;
    if (r.ok) {
      // A lockfile with no dependencies installs nothing; keep the result cacheable.
      try { mkdirSync(join(need.dir, 'node_modules'), { recursive: true }); } catch { /* best effort */ }
      clearPending(marker);
      logger?.info?.(`${prefix} JS deps (${rel}): ${cmd} ${args.join(' ')} took ${ms}ms`);
      if (cached && !hasPnpArtifacts(need.dir)) {
        const tmp = join(cacheRoot, `.tmp-${hash}-${process.pid}-${t0}`);
        try {
          mkdirSync(tmp, { recursive: true });
          await copyTree(join(need.dir, 'node_modules'), join(tmp, 'node_modules'), signal);
          await rename(tmp, join(cacheRoot, hash));
          await pruneCache(cacheRoot, conf.cacheEntries);
        } catch { try { await rm(tmp, { recursive: true, force: true }); } catch { /* best effort */ } }
      }
    } else {
      // A failed/killed install leaves a partial tree: remove it unless the installer may
      // still be writing (unconfirmed exit), in which case the marker makes the next run redo it.
      if (!r.unconfirmed) { try { await rm(join(need.dir, 'node_modules'), { recursive: true, force: true }); clearPending(marker); } catch { /* marker kept */ } }
      logger?.warn?.(`${prefix} JS deps (${rel}): ${cmd} ${args.join(' ')} failed after ${ms}ms (${r.error}); the agent starts without node_modules`);
    }
    out.push({ dir: rel, manager: need.manager, source: 'install', ok: !!r.ok, ms, ...(r.ok ? {} : { error: r.error }), ...(r.unconfirmed ? { unconfirmed: true } : {}) });
    // #515: an installer that may still be alive blocks every further spawn.
    if (r.unconfirmed) break;
  }
  return out;
}
