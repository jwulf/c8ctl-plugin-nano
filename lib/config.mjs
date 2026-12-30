// The persistent plugin config (config.json), binary discovery and the plugin's own package
// identity. Moved from c8ctl-plugin.js.

import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { isAbsolute, join, resolve as resolvePath } from 'node:path';
import { platformForHost } from './platforms.mjs';
import { CONFIG_FILE, expandHome, getStateHome } from './paths.mjs';
import { findPlatformPackageBinary, pluginDir } from './runtime.mjs';

// ---------------------------------------------------------------------------
// Persistent plugin config (config.json) — user settings that survive across
// clusters: the binary path and the workspace (models/workers) location.
// ---------------------------------------------------------------------------

export function getConfigFile() {
  return join(getStateHome(), CONFIG_FILE);
}

export function readConfigStrict() {
  const file = getConfigFile();
  if (!existsSync(file)) return {};
  const cfg = JSON.parse(readFileSync(file, 'utf-8'));
  return cfg && typeof cfg === 'object' ? cfg : {};
}

export function readConfig() {
  try {
    return readConfigStrict();
  } catch {
    // A malformed/torn config.json is swallowed here so ordinary callers get an
    // empty map; callers that must tell "absent" from "unreadable" apart use
    // readConfigStrict() directly and handle the throw.
    return {};
  }
}

export function writeConfig(cfg) {
  mkdirSync(getStateHome(), { recursive: true });
  // Atomic write: serialize to a temp file in the same dir, then rename over the
  // target. A rename is atomic on a POSIX filesystem, so a concurrent reader
  // (e.g. `work`'s profile watcher, or another `assign`) never observes a
  // half-written config.json and JSON.parse never sees a torn file.
  const target = getConfigFile();
  const tmp = `${target}.${process.pid}.${Date.now()}.tmp`;
  // config.json may hold secrets (e.g. an inline hostMemory.key), so it is
  // always written owner-only (0600) regardless of umask, and an existing
  // looser file is tightened by the rename.
  writeFileSync(tmp, JSON.stringify(cfg, null, 2), { mode: 0o600 });
  try {
    if (process.platform !== 'win32') chmodSync(tmp, 0o600);
    renameSync(tmp, target);
  } catch (err) {
    try { rmSync(tmp, { force: true }); } catch { /* best effort */ }
    throw err;
  }
}

/**
 * The workspace root (NANOBPMN_WORKSPACE_DIR): the persistent authoring source
 * of truth holding `models/` and `workers/`. Deliberately separate from the
 * per-node engine data dir so "nano clean" never touches it.
 *
 * Resolution: configured `workspaceDir` → `<stateHome>/workspace` default.
 */
export function getWorkspaceDir() {
  const cfg = readConfig();
  if (cfg.workspaceDir) {
    const p = expandHome(String(cfg.workspaceDir));
    return isAbsolute(p) ? p : resolvePath(process.cwd(), p);
  }
  return join(getStateHome(), 'workspace');
}

/** Ensure the workspace and its models/ and workers/ subdirectories exist. */
export function ensureWorkspace() {
  const root = getWorkspaceDir();
  mkdirSync(join(root, 'models'), { recursive: true });
  mkdirSync(join(root, 'workers'), { recursive: true });
  return root;
}

/** The nanobpmn source/checkout root used to locate a built binary. */
export function getRepoRoot() {
  return expandHome(process.env.NANOBPMN_REPO || join(homedir(), 'workspace', 'nanobpmn'));
}

/**
 * The explicitly chosen server binary that takes precedence over the platform package, or null when
 * none is set: `{ path, source, from, exists, remedy }`. `path` is absolute; `remedy` says how to
 * repair the override when the file is missing (a reinstall cannot: the override still wins).
 */
export function binaryOverride(flags) {
  const cfg = readConfig();
  const sources = [
    {
      val: flags?.binary && String(flags.binary),
      from: '--binary',
      source: 'flag',
      remedy: 'Correct or drop --binary.',
    },
    {
      val: cfg.binary && String(cfg.binary),
      from: 'configured bin ("nano set bin")',
      source: 'configured',
      remedy: 'Clear the setting with: c8ctl nano unset bin',
    },
    {
      val: process.env.NANOBPMN_BINARY,
      from: 'NANOBPMN_BINARY',
      source: 'configured',
      remedy: 'Unset or correct the NANOBPMN_BINARY environment variable.',
    },
  ];
  const chosen = sources.find(({ val }) => val);
  if (!chosen) return null;
  const { val, from, source, remedy } = chosen;
  const p = expandHome(val);
  const path = isAbsolute(p) ? p : resolvePath(process.cwd(), p);
  return { path, source, from, exists: existsSync(path), remedy };
}

/**
 * Locate the nanobpmn server binary AND report its provenance. Resolution order:
 *   1. --binary flag                         -> source 'flag'        (self-managed)
 *   2. configured binary path ("nano set bin") -> source 'configured' (self-managed)
 *   3. NANOBPMN_BINARY env var               -> source 'configured'  (self-managed)
 *   4. matching platform package (npm)       -> source 'managed-npm' (managed)
 *   5. release build under the nanobpmn repo -> source 'repo-release'(self-managed)
 *   6. debug build under the nanobpmn repo   -> source 'repo-debug'  (self-managed)
 *
 * Returns `{ path, source, from, channel?, updatePkg? }`. Only the npm platform
 * package (source 4) is a plugin-owned "managed" binary the plugin may update in
 * place; for it we also report `channel:'npm'` and `updatePkg` (the plugin
 * package the console/server should `npm view` for the latest version — the
 * update unit, since the platform binary ships pinned to the plugin release).
 * Every other source is a user-configured or dev/repo build: self-managed, so
 * the console must disable self-update and suppress "update available" nags.
 *
 * Throws (with actionable guidance) when no binary can be found.
 */
export function resolveBinary(flags) {
  const override = binaryOverride(flags);
  if (override) {
    const { path, source, from, exists } = override;
    if (!exists) throw new Error(`Binary not found at ${path} (from ${from})`);
    return { path, source, from };
  }

  const fromPackage = findPlatformPackageBinary();
  if (fromPackage) {
    return {
      path: fromPackage,
      source: 'managed-npm',
      from: 'platform package (npm)',
      channel: 'npm',
      // The update unit is the plugin meta-package: the platform binary ships
      // pinned to it, so `npm view <plugin> version` is the server's "latest".
      updatePkg: pluginPackage().name,
    };
  }

  const repo = getRepoRoot();
  const name = 'nanobpm-gateway-rest-server';
  const candidates = [
    { path: join(repo, 'server', 'target', 'release', name), source: 'repo-release' },
    { path: join(repo, 'server', 'target', 'debug', name), source: 'repo-debug' },
  ];
  for (const c of candidates) {
    if (existsSync(c.path)) return { path: c.path, source: c.source, from: `repo build (${c.source})` };
  }
  const host = `${process.platform}/${process.arch}`;
  const expectedPkg = platformForHost()?.pkg;
  throw new Error(
    `Could not find the nanobpmn server binary.\n` +
      (expectedPkg
        ? `No platform package installed for ${host} (expected "${expectedPkg}").\n` +
          `Reinstall the plugin so npm can fetch it, or build from source below.\n`
        : `No prebuilt binary is published for this platform (${host}).\n`) +
      `Looked for a local build in:\n  ${candidates.map((c) => c.path).join('\n  ')}\n` +
      `Build it with: (cd ${repo} && make release-gateway)\n` +
      `Or set one with "c8ctl nano set bin <path>", --binary <path>, or NANOBPMN_BINARY=<path>.`,
  );
}

/**
 * Locate the nanobpmn server binary (absolute path). Thin wrapper over
 * [`resolveBinary`] for the many call sites that only need the path.
 */
export function findBinary(flags) {
  return resolveBinary(flags).path;
}

/**
 * Launcher-identity + binary-provenance env markers stamped onto every server
 * process this plugin spawns, so the running server (and its console UI) can
 * tell it was launched by us and whether its binary is plugin-managed
 * (self-updatable) vs. self-managed/dev (update disabled, nags suppressed).
 *
 * `resolved` is a [`resolveBinary`] descriptor. Safe to call with `undefined`
 * (e.g. when the binary could not be resolved) — it still stamps the launcher
 * identity, and the server treats an absent source as self-managed/unknown.
 */
export function launcherEnvMarkers(resolved) {
  const markers = { NANOBPMN_LAUNCHER: 'c8ctl-plugin-nano' };

  // This launcher IS a Node runtime, so hand the server a known-good Node path
  // for its worker fallback (Deno-preferred, Node >= 22.6). Avoid pinning an
  // older Node runtime (the plugin supports Node >=18) so the server can still
  // fall back to a newer Node on PATH when available.
  const [nodeMajor, nodeMinor, nodePatch] = process.versions.node
    .split('.')
    .map((n) => Number.parseInt(n, 10));
  const nodeOk =
    nodeMajor > 22 ||
    (nodeMajor === 22 && (nodeMinor > 6 || (nodeMinor === 6 && nodePatch >= 0)));
  if (nodeOk) markers.NANOBPMN_NODE_BIN = process.execPath;
  const { version } = pluginPackage();
  // The plugin version is the update unit's "current" in the npm channel's
  // version space (same space as `npm view <plugin> version` -> latest), so the
  // server compares like-for-like instead of against its own git-describe build.
  if (version) markers.NANOBPMN_LAUNCHER_VERSION = version;
  if (resolved?.source) markers.NANOBPMN_BINARY_SOURCE = resolved.source;
  if (resolved?.channel) markers.NANOBPMN_UPDATE_CHANNEL = resolved.channel;
  if (resolved?.updatePkg) markers.NANOBPMN_UPDATE_PKG = resolved.updatePkg;
  return markers;
}

/** This plugin package's identity, read from its own package.json. */
export function pluginPackage() {
  try {
    const pkg = JSON.parse(readFileSync(join(pluginDir, 'package.json'), 'utf8'));
    return { name: pkg.name || 'c8ctl-plugin-nano', version: pkg.version || null };
  } catch {
    return { name: 'c8ctl-plugin-nano', version: null };
  }
}
