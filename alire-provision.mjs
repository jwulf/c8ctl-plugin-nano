// Alire (Ada/SPARK) provisioning outside the sandbox (issue #545).
//
// In the agent sandbox `alr` cannot write `XDG_RUNTIME_DIR` (/run/user/<uid>) nor the shared
// release store under `~/.local/share/alire`, so `alr build` / `gnatprove` fail. Same model as
// the Rust pin provisioning (#504): for a workspace with an `alire.toml`, the worker runs on the
// HOST, before the harness starts,
//   alr -n settings --global --set dependencies.shared false
//   alr -n toolchain --select          (only when no toolchain is selected yet)
//   alr -n update                      (only with NANO_ALIRE_ACTIONS=on: it runs the post-fetch
//   alr -n build --stop-after=post-fetch actions of the crate AND every dependency on the host)
// all with a PER-JOB settings dir (`ALIRE_SETTINGS_DIR`, seeded from the host settings so the
// host toolchain selection carries over) whose dependencies are local to the workspace
// (`./alire/cache`), so the sandboxed agent only writes inside its workspace and job TMPDIR.
// The job env gets ALIRE_SETTINGS_DIR + XDG_RUNTIME_DIR pointing at those private dirs.
// Never blocks the job: a failure becomes a prompt note + NANO_ALIRE_UNAVAILABLE.

import { readFileSync, readdirSync, copyFileSync, existsSync, lstatSync, mkdirSync, accessSync, constants as fsConstants } from 'node:fs';
import { homedir } from 'node:os';
import { join, delimiter, posix as pathPosix, win32 as pathWin32 } from 'node:path';
import { runCommand } from './toolchain-provision.mjs';

/** Does `dir` hold an Alire crate (a regular, non-symlink `alire.toml`)? */
export function detectAlireCrate(dir) {
  if (!dir) return false;
  try { const st = lstatSync(join(dir, 'alire.toml')); return st.isFile() && !st.isSymbolicLink(); } catch { return false; }
}

/** Directory names never searched for nested crates (#618). */
export const ALIRE_SKIP_DIRS = new Set(['node_modules', '.git', 'target', 'obj', 'alire']);

/**
 * Find Alire crates in `root` and its subdirectories up to `maxDepth` levels (#618): returns the
 * relative dirs ('' = root) holding a regular, non-symlink `alire.toml`. Skips ALIRE_SKIP_DIRS,
 * hidden dirs and symlinked dirs. Sorted, root first.
 */
export function findAlireCrates(root, { maxDepth = 3 } = {}) {
  const out = [];
  if (!root) return out;
  const walk = (rel, depth) => {
    const abs = rel ? join(root, rel) : root;
    if (detectAlireCrate(abs)) out.push(rel);
    if (depth >= maxDepth) return;
    let entries; try { entries = readdirSync(abs, { withFileTypes: true }); } catch { return; }
    for (const e of entries.sort((a, b) => a.name.localeCompare(b.name))) {
      if (!e.isDirectory() || e.isSymbolicLink() || ALIRE_SKIP_DIRS.has(e.name) || e.name.startsWith('.')) continue;
      walk(rel ? join(rel, e.name) : e.name, depth + 1);
    }
  };
  walk('', 0);
  return out;
}

/** Is `alr` on PATH (an executable file in some PATH dir)? */
export function alrOnPath(env = process.env) {
  const exts = process.platform === 'win32' ? ['.exe', '.cmd', ''] : [''];
  for (const d of String(env.PATH || '').split(delimiter)) {
    if (!d) continue;
    for (const x of exts) { try { accessSync(join(d, `alr${x}`), fsConstants.X_OK); return true; } catch { /* next */ } }
  }
  return false;
}

/** Path join for the target platform (win32 → backslashes regardless of the worker OS). */
function joinFor(platform) { return platform === 'win32' ? pathWin32.join : pathPosix.join; }

/**
 * The host's Alire settings dir (ALIRE_SETTINGS_DIR, else the OS default): off Windows
 * `$XDG_CONFIG_HOME/alire` (else ~/.config/alire); on Windows %LOCALAPPDATA%\alire\settings
 * (else <home>\AppData\Local\alire\settings), as alire-platforms-folders__windows.adb does.
 */
export function hostAlireSettingsDir(env = process.env, home = homedir(), platform = process.platform) {
  const v = typeof env.ALIRE_SETTINGS_DIR === 'string' ? env.ALIRE_SETTINGS_DIR.trim() : '';
  if (v) return v;
  const j = joinFor(platform);
  if (platform === 'win32') return j(windowsLocalAppData(env, home), 'alire', 'settings');
  return j(env.XDG_CONFIG_HOME?.trim() || j(home, '.config'), 'alire');
}

function windowsLocalAppData(env, home) {
  return env.LOCALAPPDATA?.trim() || pathWin32.join(home, 'AppData', 'Local');
}

/**
 * Parse a TOML key (`a.b`, `"a.b".c`, `'x-y' . z`, escapes in basic strings) into its segments
 * (pure). Returns null when the text is not exactly one key.
 */
export function parseTomlKey(src) {
  const s = String(src ?? '');
  const segs = [];
  let i = 0;
  const ws = () => { while (i < s.length && (s[i] === ' ' || s[i] === '\t')) i++; };
  for (;;) {
    ws();
    if (s[i] === '"') {
      let out = ''; i++;
      for (;;) {
        if (i >= s.length) return null;
        const c = s[i++];
        if (c === '"') break;
        if (c !== '\\') { out += c; continue; }
        const e = s[i++];
        const simple = { b: '\b', t: '\t', n: '\n', f: '\f', r: '\r', '"': '"', '\\': '\\' };
        if (e in simple) out += simple[e];
        else if (e === 'u' || e === 'U') {
          const n = e === 'u' ? 4 : 8; const hex = s.slice(i, i + n);
          if (!/^[0-9A-Fa-f]+$/.test(hex) || hex.length !== n) return null;
          try { out += String.fromCodePoint(parseInt(hex, 16)); } catch { return null; }
          i += n;
        } else return null;
      }
      segs.push(out);
    } else if (s[i] === "'") {
      const end = s.indexOf("'", i + 1);
      if (end < 0) return null;
      segs.push(s.slice(i + 1, end)); i = end + 1;
    } else {
      const m = /^[A-Za-z0-9_-]+/.exec(s.slice(i));
      if (!m) return null;
      segs.push(m[0]); i += m[0].length;
    }
    ws();
    if (i >= s.length) return segs;
    if (s[i] !== '.') return null;
    i++;
  }
}

/** Split a line at the first `=` outside quotes; null when there is none. */
function splitAssignment(line) {
  let q = null;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (q) { if (c === '\\' && q === '"') i++; else if (c === q) q = null; continue; }
    if (c === '"' || c === "'") q = c;
    else if (c === '=') return line.slice(0, i);
    else if (c === '#') return null;
  }
  return null;
}

/** Strip a trailing `# comment` (outside quotes) from a header line. */
function headerKey(line) {
  const m = /^\s*(\[\[?)(.*)$/.exec(line);
  if (!m) return null;
  const close = m[1] === '[[' ? ']]' : ']';
  let q = null; const body = m[2];
  for (let i = 0; i < body.length; i++) {
    const c = body[i];
    if (q) { if (c === '\\' && q === '"') i++; else if (c === q) q = null; continue; }
    if (c === '"' || c === "'") q = c;
    else if (body.startsWith(close, i)) return parseTomlKey(body.slice(0, i));
  }
  return null;
}

/**
 * Every key path a TOML text defines (pure): `{ path, header }` per table header and per
 * assignment (table prefix + key), with quoted/escaped segments decoded. Values (incl. inline
 * tables) are not descended into.
 */
export function tomlKeyPaths(text) {
  const out = [];
  if (typeof text !== 'string') return out;
  let table = [];
  let inMulti = null; // the open multiline delimiter (""" or ''')
  for (const raw of text.split(/\r?\n/)) {
    if (inMulti) {
      if (multilineCloses(raw, inMulti)) inMulti = null;
      continue;
    }
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    if (line.startsWith('[')) {
      const k = headerKey(line);
      if (k) { table = k; out.push({ path: k, header: true }); }
      continue;
    }
    const lhs = splitAssignment(line);
    const k = lhs == null ? null : parseTomlKey(lhs.trim());
    if (k) out.push({ path: [...table, ...k], header: false });
    if (lhs != null) inMulti = opensMultiline(line.slice(line.indexOf('=', lhs.length) + 1));
  }
  return out;
}

/** Does a value start a multiline string left open on this line? Returns its delimiter or null. */
function opensMultiline(value) {
  const v = value.trimStart();
  for (const d of ['"""', "'''"]) {
    if (v.startsWith(d)) return multilineCloses(v.slice(3), d) ? null : d;
  }
  return null;
}

/** Does `text` contain the closing delimiter of a multiline string (unescaped for basic)? */
function multilineCloses(text, d) {
  for (let i = 0; i < text.length; i++) {
    if (d === '"""' && text[i] === '\\') { i++; continue; }
    if (text.startsWith(d, i)) return true;
  }
  return false;
}

/**
 * The host's default toolchain store, to pin in the per-job settings (pure). ALIRE_SETTINGS_DIR
 * relocates the cache (and with it `<cache>/toolchains`) unless `cache.dir` / `toolchain.dir` are
 * set, so a copied selection would otherwise point at an empty disposable store. Returns null
 * when the host settings already set either key (the copy carries it over). Windows keeps the
 * store under %LOCALAPPDATA%\alire\cache (else <home>\AppData\Local\alire\cache).
 */
export function hostToolchainDir(settingsText, env = process.env, home = homedir(), platform = process.platform) {
  const t = typeof settingsText === 'string' ? settingsText : '';
  if (settingsSetKey(t, 'cache.dir') || settingsSetKey(t, 'toolchain.dir')) return null;
  const j = joinFor(platform);
  // Alire puts the cache under a NON-default settings dir (alire-cache.adb), else the default store.
  const settings = hostAlireSettingsDir(env, home, platform);
  const defaultSettings = hostAlireSettingsDir({ ...env, ALIRE_SETTINGS_DIR: '' }, home, platform);
  if (settings !== defaultSettings) return j(settings, 'cache', 'toolchains');
  if (platform === 'win32') return j(windowsLocalAppData(env, home), 'alire', 'cache', 'toolchains');
  return j(env.XDG_DATA_HOME?.trim() || j(home, '.local', 'share'), 'alire', 'toolchains');
}

/** Does an Alire settings text set `key` in any TOML spelling (dotted, quoted, table)? (pure) */
export function settingsSetKey(text, key) {
  if (typeof text !== 'string') return false;
  // Alire (CLIC) joins decoded segments with dots, so `"cache.dir"` names `cache.dir`.
  const want = String(key);
  return tomlKeyPaths(text).some((k) => {
    if (k.header) return false;
    const flat = k.path.join('.');
    // Intentionally conservative: a key nested under `want` (`cache.dir.x`) counts as setting it, so
    // the caller fails closed (hostToolchainDir pins no host store). A sibling (`cache.dirx`) does not.
    return flat === want || flat.startsWith(`${want}.`);
  });
}

/**
 * Fail-closed check for local files (pure): does any key or table header START with the
 * top-level name `top` in any TOML spelling (bare, quoted, spaced dots, inline table,
 * sub-table)? Any such line counts as an override.
 */
export function mentionsTopLevel(text, top) {
  if (typeof text !== 'string') return false;
  const re = new RegExp(`^\\s*\\[{0,2}\\s*(["']?)${top}\\1\\s*(\\.|=|\\])`, 'm');
  return re.test(text);
}

/** Settings a workspace-local Alire config may not override (local beats --global). */
export const LOCAL_ALIRE_FORBIDDEN = ['dependencies.shared', 'cache.dir', 'toolchain.dir'];

/**
 * Workspace-local Alire settings that would override the job's global pins (Alire gives local
 * definitions precedence): returns `[{ file, key }]`. A symlinked/unreadable local settings file
 * counts as an override (fail closed).
 */
export function localAlireOverrides(workspaceDir) {
  const out = [];
  if (!workspaceDir) return out;
  for (const f of ['settings.toml', 'config.toml']) {
    const p = join(workspaceDir, 'alire', f);
    let st; try { st = lstatSync(p); } catch { continue; }
    if (!st.isFile() || st.isSymbolicLink()) { out.push({ file: `alire/${f}`, key: '(not a regular file)' }); continue; }
    let text; try { text = readFileSync(p, 'utf8'); } catch { out.push({ file: `alire/${f}`, key: '(unreadable)' }); continue; }
    for (const key of LOCAL_ALIRE_FORBIDDEN) if (settingsSetKey(text, key) || mentionsTopLevel(text, key.split('.')[0])) out.push({ file: `alire/${f}`, key });
  }
  return out;
}

/** Per-job dirs, under the job TMPDIR (reaped with it). */
export function alireJobDirs(jobTmpDir) {
  if (!jobTmpDir) return null;
  return { settingsDir: join(jobTmpDir, 'alire-settings'), runtimeDir: join(jobTmpDir, 'xdg-runtime') };
}

/** The env the harness (and provisioning) gets: writable private settings + runtime dir. */
export function alireJobEnv(dirs) {
  if (!dirs) return {};
  return { ALIRE_SETTINGS_DIR: dirs.settingsDir, XDG_RUNTIME_DIR: dirs.runtimeDir };
}

/**
 * The provisioning plan (pure): the `alr` invocations to run on the host, in order.
 * `toolchainSelected` false → add `toolchain --select` (non-interactive picks the defaults).
 */
export function planAlireProvision({ toolchainSelected = false, dependencies = true, toolchainDir = null } = {}) {
  const steps = [{ name: 'settings', args: ['-n', 'settings', '--global', '--set', 'dependencies.shared', 'false'] }];
  // Keep the HOST toolchain store: the per-job settings dir would otherwise relocate it.
  if (toolchainDir) steps.push({ name: 'toolchain-dir', args: ['-n', 'settings', '--global', '--set', 'toolchain.dir', toolchainDir] });
  if (!toolchainSelected) steps.push({ name: 'toolchain', args: ['-n', 'toolchain', '--select'] });
  // `update` / `build --stop-after=post-fetch` run post-fetch actions of EVERY release in the
  // solution (dependencies included), so they are host steps only with the host opt-in.
  if (!dependencies) return steps;
  steps.push({ name: 'update', args: ['-n', 'update'] });
  steps.push({ name: 'fetch', args: ['-n', 'build', '--stop-after=post-fetch'] });
  return steps;
}

/**
 * Is a private /dev/shm usable on this host? null = not applicable (non-Linux). nano-coder
 * mounts its per-command /dev/shm in a user namespace, so an AppArmor userns restriction
 * (`kernel.apparmor_restrict_unprivileged_userns=1`, Ubuntu 24.04) also makes it unavailable
 * unless the nano-coder AppArmor profile is installed (#618) — we cannot see the profile, so
 * the restriction is reported as `usernsRestricted` alongside.
 */
export function devShmAvailable({ platform = process.platform, exists = existsSync, canWrite = defaultCanWrite } = {}) {
  if (platform !== 'linux') return null;
  return exists('/dev/shm') && canWrite('/dev/shm');
}

/** Is unprivileged userns restricted by AppArmor? null when unknown / not Linux. (#618) */
export function usernsRestricted({ platform = process.platform, read = (p) => readFileSync(p, 'utf8') } = {}) {
  if (platform !== 'linux') return null;
  try { return read('/proc/sys/kernel/apparmor_restrict_unprivileged_userns').trim() === '1'; } catch { return null; }
}

let devShmLogged = false;
/** Test hook: re-arm the one-time devShmAvailable log line. */
export function resetDevShmLog() { devShmLogged = false; }

function defaultCanWrite(p) { try { accessSync(p, fsConstants.W_OK); return true; } catch { return false; } }

/**
 * The env `alr` runs with on the host: an ALLOWLIST of the worker env (fail closed), so no
 * credential (GITHUB_TOKEN, LLM keys, agentic secret, ...) ever reaches crate actions or pins.
 */
const ALR_ENV_ALLOW = /^(PATH|HOME|USER|LOGNAME|SHELL|TERM|TZ|LANG|LANGUAGE|LC_[A-Z_]+|XDG_(CONFIG|CACHE|DATA|STATE)_HOME|(HTTP|HTTPS|NO|ALL)_PROXY|(http|https|no|all)_proxy|SystemRoot|SYSTEMROOT|ComSpec|COMSPEC|PATHEXT|WINDIR|windir|USERPROFILE|APPDATA|LOCALAPPDATA)$/;
export function alrHostEnv(env = {}) {
  const out = {};
  for (const [k, v] of Object.entries(env || {})) if (typeof v === 'string' && ALR_ENV_ALLOW.test(k)) out[k] = v;
  return out;
}

/**
 * Repo-controlled host code execution risk in an alire.toml (pure): `[[actions]]` (run by alr
 * on the HOST at post-fetch/pre-build) and `[[pins]]` / `[pins]` / inline pins with a `path` or
 * `url` (fetches an arbitrary repo or host path, whose own actions then run). Returns the
 * reasons, empty when none. Quoted keys are normalised; escaped keys and unparseable shapes count as risky.
 */
export function alireTomlRisk(text) {
  if (typeof text !== 'string') return ['unreadable alire.toml'];
  // Normalise quoted keys (`"actions"`, `'pins'`, `"pins".x`) to bare ones; a quoted key with
  // an escape (`"\u0061ctions"`) cannot be checked cheaply, so it fails closed.
  const reasons = [];
  if (/(^\s*|[\[.,{]\s*)"[^"\n]*\\[^"\n]*"\s*(?=[.=\]])/m.test(text)) reasons.push('uses an escaped quoted key');
  const src = text.replace(/#[^\n"']*$/gm, '').replace(/(["'])([A-Za-z0-9_-]*)\1(?=\s*[.=\]])/g, '$2');
  if (/^\s*\[\[\s*actions\b/m.test(src) || /^\s*actions\s*=/m.test(src) || /^\s*\[\s*actions\b/m.test(src)) reasons.push('declares [[actions]]');
  if (/^\s*\[\[?\s*pins\b/m.test(src) || /^\s*pins\s*=/m.test(src) || /\bpins\s*\.[^=\n]*=/m.test(src) || /[{,]\s*(actions|pins)\s*[.=]/m.test(src)) reasons.push('declares [[pins]]');
  return reasons;
}

/** Host opt-in to run repo-declared actions/pins anyway: NANO_ALIRE_ACTIONS=on. */
export function alireActionsAllowed(env = process.env) {
  return String(env.NANO_ALIRE_ACTIONS ?? '').toLowerCase() === 'on';
}

/** Does an Alire settings.toml select a toolchain (`toolchain.use.<tool>` in any TOML spelling, incl. quoted tool names with dots/dashes)? */
export function settingsSelectToolchain(text) {
  // CLIC flattens decoded segments with dots, so `"toolchain.use".gnat` == `toolchain.use.gnat`.
  return tomlKeyPaths(text).some((k) => {
    const flat = k.path.join('.');
    return k.header ? (flat === 'toolchain.use' || flat.startsWith('toolchain.use.')) : flat.startsWith('toolchain.use.');
  });
}

/** Off switch: NANO_ALIRE_PROVISION=off. */
export function alireProvisionEnabled(env = process.env) {
  return String(env.NANO_ALIRE_PROVISION ?? '').toLowerCase() !== 'off';
}

/**
 * Provision the Alire crates in `workspaceDir` (root and subdirectories, #618). Never throws.
 * With no crate but `alr` on PATH, only the private settings/runtime env is prepared.
 * Returns { status: 'none'|'provisioned'|'failed', env, error?, devShm, crates }.
 * @param {any} workspaceDir
 * @param {Record<string, any>} [opts1]
 */
export async function provisionAlire(workspaceDir, { jobTmpDir, signal, run = runCommand, logger = console, env = process.env, hostSettingsDir = hostAlireSettingsDir(env), shm = devShmAvailable, userns = usernsRestricted, onPath = alrOnPath, maxDepth = 3 } = {}) {
  const crates = findAlireCrates(workspaceDir, { maxDepth });
  if (!crates.length && !(workspaceDir && onPath(env))) return { status: 'none', env: {} };
  const devShm = shm();
  if (!devShmLogged) {
    devShmLogged = true;
    const restricted = userns();
    logger.info?.(`[alire] devShmAvailable=${devShm} usernsRestricted=${restricted}${restricted ? ' (nano-coder needs its AppArmor profile for the private /dev/shm; see nano-coder docs/permissions-sandbox.md)' : ''}`);
  }
  if (devShm === false) logger.warn?.('[alire] /dev/shm is not available on this host: gnatprove may fail with "failed to create semaphore: Permission denied" inside the sandbox (no private /dev/shm)');
  const dirs = alireJobDirs(jobTmpDir);
  if (!dirs) return { status: 'failed', env: {}, devShm, crates, error: 'no job TMPDIR for the Alire settings/runtime dirs' };
  const label = (rel) => (rel ? `${rel}/alire.toml` : 'alire.toml');
  // Fetching dependencies runs crate actions (root AND every dependency) on the host, so it
  // needs the host opt-in; otherwise only the private settings/runtime env is prepared and the
  // agent runs `alr update` inside its sandbox (dependencies stay in ./alire/cache).
  const dependencies = alireActionsAllowed(env) && crates.length > 0;
  let deferred;
  if (!alireActionsAllowed(env) && crates.length) {
    const risks = [];
    for (const rel of crates) {
      let manifest;
      try { manifest = readFileSync(join(workspaceDir, rel, 'alire.toml'), 'utf8'); } catch { manifest = null; }
      const risk = alireTomlRisk(manifest);
      if (risk.length) risks.push(`${label(rel)} ${risk.join(' and ')}`);
    }
    deferred = `dependencies were not fetched on the host (\`alr update\` runs crate and dependency actions outside the sandbox${risks.length ? `; ${risks.join('; ')}` : ''}); the host can opt in with NANO_ALIRE_ACTIONS=on`;
    logger.info?.(`[alire] ${deferred}`);
  }
  const jobEnv = alireJobEnv(dirs);
  // Local settings outrank the global pins below, so a workspace override of the dependency
  // sharing or the cache/toolchain store would silently defeat them: refuse to provision.
  const overrides = crates.flatMap((rel) => localAlireOverrides(rel ? join(workspaceDir, rel) : workspaceDir).map((o) => ({ ...o, file: rel ? `${rel}/${o.file}` : o.file })));
  if (overrides.length) {
    const error = `workspace-local Alire settings override the job settings (${overrides.map((o) => `${o.file}: ${o.key}`).join(', ')}); remove them so dependencies stay in ./alire/cache and the host toolchain store is used`;
    logger.warn?.(`[alire] ${error}`);
    return { status: 'failed', env: jobEnv, devShm, crates, error };
  }
  try {
    mkdirSync(dirs.settingsDir, { recursive: true, mode: 0o700 });
    mkdirSync(dirs.runtimeDir, { recursive: true, mode: 0o700 });
    const hostSettings = join(hostSettingsDir, 'settings.toml');
    let toolchainSelected = false; let text = '';
    if (existsSync(hostSettings)) {
      copyFileSync(hostSettings, join(dirs.settingsDir, 'settings.toml'));
      try { text = readFileSync(hostSettings, 'utf8'); } catch { /* unreadable → select */ }
      toolchainSelected = settingsSelectToolchain(text); // only a real host selection skips `toolchain --select`
    }
    const toolchainDir = hostToolchainDir(text, env);
    const runEnv = { ...alrHostEnv(env), ...jobEnv, TMPDIR: dirs.runtimeDir };
    // No crate (alr-on-PATH fallback): never select a toolchain before an unrelated job (#618).
    const plan = planAlireProvision({ toolchainSelected: toolchainSelected || !crates.length, dependencies: false, toolchainDir });
    // Global steps once (workspace root), then the per-crate dependency steps in each crate dir.
    const steps = plan.map((step) => ({ step, cwd: workspaceDir }));
    if (dependencies) {
      const depSteps = planAlireProvision({ toolchainSelected: true, dependencies: true }).slice(1);
      for (const rel of crates) for (const step of depSteps) steps.push({ step, cwd: rel ? join(workspaceDir, rel) : workspaceDir, rel });
    }
    // A shared (global) step failing stops everything; a crate step failing skips only the rest
    // of that crate, so independent crates are still provisioned (#618).
    const crateErrors = [];
    const failedCrates = new Set();
    for (const { step, cwd, rel } of steps) {
      if (signal?.aborted) return { status: 'failed', env: jobEnv, devShm, crates, error: 'aborted' };
      if (rel !== undefined && failedCrates.has(rel)) continue;
      const r = await run('alr', step.args, { env: runEnv, signal, cwd });
      if (signal?.aborted) return { status: 'failed', env: jobEnv, devShm, crates, error: 'aborted' };
      if (r.code !== 0) {
        const where = rel ? ` (in ${rel})` : '';
        const error = `alr ${step.args.join(' ')}${where} failed: ${(r.stderr || r.stdout || `exit ${r.code}`).trim().split('\n').slice(-3).join(' ').slice(0, 300)}`;
        logger.warn?.(`[alire] ${error}`);
        if (rel === undefined) return { status: 'failed', env: jobEnv, devShm, crates, error };
        failedCrates.add(rel);
        crateErrors.push(error);
      }
    }
    if (crateErrors.length) return { status: 'failed', env: jobEnv, devShm, crates, error: crateErrors.join('; ') };
    if (!crates.length) {
      logger.info?.('[alire] alr is on PATH: prepared private Alire settings and runtime dirs');
      return { status: 'provisioned', env: jobEnv, devShm, crates };
    }
    if (deferred) return { status: 'provisioned', env: jobEnv, devShm, crates, deferred };
    logger.info?.(`[alire] crate dependencies provisioned outside the sandbox (${crates.map(label).join(', ')})`);
    return { status: 'provisioned', env: jobEnv, devShm, crates };
  } catch (e) {
    const error = e?.message || String(e);
    logger.warn?.(`[alire] provisioning failed: ${error}`);
    return { status: 'failed', env: jobEnv, devShm, crates, error };
  }
}

/** Harness env: the job dirs, plus NANO_ALIRE_UNAVAILABLE on failure. */
export function alireEnv(result) {
  if (!result || result.status === 'none') return {};
  return result.status === 'failed' ? { ...result.env, NANO_ALIRE_UNAVAILABLE: result.error } : { ...result.env };
}

/** Append a note to the prompt on failure / missing /dev/shm (idempotent, never mutates). */
export function withAlireNote(envelope, result) {
  if (!result || result.status === 'none' || !envelope?.task || typeof envelope.task.prompt !== 'string') return envelope;
  const lines = [];
  if (result.status === 'failed') lines.push(`- Alire dependency provisioning failed on the host: ${result.error}. Report it in your result (\`friction\`, \`summary\`).`);
  if (result.deferred) lines.push(`- Alire ${result.deferred}. Run \`alr -n update\` in ${(result.crates || []).some(Boolean) ? `each crate dir (${result.crates.map((c) => c || '.').join(', ')})` : 'the workspace'} yourself (settings and runtime dirs are private and writable; dependencies stay in ./alire/cache).`);
  if (result.devShm === false) lines.push('- This host has no private /dev/shm: a gnatprove "failed to create semaphore" error is an environment limit, report it rather than working around it.');
  if (!lines.length || envelope.task.prompt.includes('## Alire environment')) return envelope;
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n\n## Alire environment\n${lines.join('\n')}` } };
}
