// `nano update` and the update changelog. Moved from c8ctl-plugin.js.

import { execFileSync, execSync } from 'node:child_process';
import { readFileSync, realpathSync } from 'node:fs';
import { platform as osPlatform } from 'node:os';
import { join, sep } from 'node:path';
import { binaryVersion, pluginDir, readBundledBinaryInfo } from '../lib/runtime.mjs';
import { getLogger } from '../lib/paths.mjs';
import { binaryOverride, findBinary, pluginPackage } from '../lib/config.mjs';

// ---------------------------------------------------------------------------
// update — pull a new nanobpmn release onto a machine with an existing install.
// The plugin (and the bundled server binary, shipped via the matching platform
// package) is distributed on npm as c8ctl-plugin-nano, so a release is pulled by
// reinstalling the package globally. We only ever drive npm here — never touch
// the private upstream source — so this works for any npm-installed user.
// ---------------------------------------------------------------------------


/**
 * Numeric semver comparison (major.minor.patch), ignoring any pre-release/build
 * suffix. Returns -1 if a<b, 0 if equal, 1 if a>b.
 */
export function compareSemver(a, b) {
  const norm = (v) =>
    String(v)
      .replace(/^v/, '')
      .split(/[-+]/)[0]
      .split('.')
      .map((n) => Number.parseInt(n, 10) || 0);
  const av = norm(a);
  const bv = norm(b);
  for (let i = 0; i < 3; i++) {
    const x = av[i] || 0;
    const y = bv[i] || 0;
    if (x !== y) return x < y ? -1 : 1;
  }
  return 0;
}

// ---------------------------------------------------------------------------
// Update changelog. `update --check` (and the pre-pull path of a real update)
// shows what changed between the installed release and latest. The authoritative
// source is this plugin's PUBLIC GitHub Releases — semantic-release records the
// generated notes there (@semantic-release/github). The committed CHANGELOG.md
// is deliberately NOT maintained (the release config dropped the changelog/git
// plugins so it never pushes to the protected `main`) and isn't even in the npm
// `files`, so it can't be the source. Every lookup here is best-effort and
// non-blocking: any failure (offline, rate-limited, private) degrades to a link,
// never to a failed `update`.
// ---------------------------------------------------------------------------

/** `owner/repo` parsed from the plugin package's `repository` field (null if absent). */
export function githubRepoSlug() {
  try {
    const pkg = JSON.parse(readFileSync(join(pluginDir, 'package.json'), 'utf8'));
    const raw = pkg?.repository?.url ?? (typeof pkg?.repository === 'string' ? pkg.repository : '');
    const m = String(raw).match(/github\.com[/:]([^/\s]+\/[^/\s]+?)(?:\.git)?(?:[/#?].*)?$/i);
    return m ? m[1] : null;
  } catch {
    return null;
  }
}

/**
 * Keep only the releases strictly newer than `currentVersion` and no newer than
 * `latestVersion` (when known), newest-first. Pure over its `releases` input (an
 * array of GitHub release objects) so it is unit-testable without a network call.
 */
export function filterReleasesSince(releases, currentVersion, latestVersion) {
  if (!Array.isArray(releases)) return [];
  const items = [];
  for (const r of releases) {
    if (!r || r.draft || r.prerelease) continue;
    const tag = r.tag_name || r.name || '';
    const norm = String(tag).replace(/^v/, '');
    // Require a plain vX.Y.Z tag: a prerelease/build suffix (e.g. -rc.1, +meta)
    // must exclude the release rather than be normalised away into the window.
    if (!/^\d+\.\d+\.\d+$/.test(norm)) continue;
    const ver = norm;
    if (!currentVersion || compareSemver(ver, currentVersion) <= 0) continue;
    if (latestVersion && compareSemver(ver, latestVersion) > 0) continue;
    items.push({ version: ver, tag, body: r.body || '', url: r.html_url || '' });
  }
  items.sort((a, b) => compareSemver(b.version, a.version));
  return items;
}

/**
 * Render one semantic-release release body to tight terminal lines: drop the
 * redundant `# [x.y.z](…)` header, turn `### Features` into a `Features:` label,
 * flatten `* **scope:** subject ([abc](url))` bullets to `• scope: subject`
 * (stripping any `([label](url))` commit/PR link groups and inlining any
 * remaining `[text](url)` as its text). Returns an array of already-indented lines.
 */
export function renderReleaseBody(body) {
  const out = [];
  for (const line of String(body).split(/\r?\n/)) {
    if (/^#{1,2}\s+\[?\d+\.\d+\.\d+/.test(line)) continue; // redundant version header
    const heading = line.match(/^#{2,3}\s+(.*\S)\s*$/);
    if (heading) {
      out.push(`    ${heading[1]}:`);
      continue;
    }
    const bullet = line.match(/^\s*[*-]\s+(.*)$/);
    if (bullet) {
      let text = bullet[1]
        .replace(/\s*\(\[[^\]]*\]\([^)]*\)\)/g, '') // ([label](url)) commit/PR link groups
        .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1') // inline [text](url) -> text
        .replace(/\*\*(.*?)\*\*/g, '$1') // **scope** -> scope
        .replace(/\s+/g, ' ')
        .trim();
      if (text) out.push(`      \u2022 ${text}`);
    }
  }
  return out;
}

/** Cap on release pages walked, so a repo with a huge history can never hang the walk. */
export const RELEASE_PAGE_LIMIT = 20;

/**
 * True once a page contains a published (non-draft/non-prerelease) vX.Y.Z release
 * at or below `current`. Because the releases API returns newest-first, everything
 * after that point is older than the installed version, so the walk can stop.
 */
export function reachedInstalledRelease(page, current) {
  if (!current || !Array.isArray(page)) return false;
  for (const r of page) {
    if (!r || r.draft || r.prerelease) continue;
    const norm = String(r.tag_name || r.name || '').replace(/^v/, '');
    if (!/^\d+\.\d+\.\d+$/.test(norm)) continue;
    if (compareSemver(norm, current) <= 0) return true;
  }
  return false;
}

/**
 * Fetch this plugin's GitHub releases newer than `current` (best-effort; null on
 * any failure). Paginates newest-first, stopping as soon as it reaches the
 * installed release (or a bounded page cap), so the window stays accurate even
 * when the installed version is far behind and there are >100 releases since.
 */
export async function fetchReleaseNotesSince(slug, current, latest, timeoutMs = 5000) {
  if (!slug) return null;
  try {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    const headers = {
      accept: 'application/vnd.github+json',
      'user-agent': 'c8ctl-plugin-nano',
      'x-github-api-version': '2022-11-28',
    };
    const token = process.env.GH_TOKEN || process.env.GITHUB_TOKEN;
    if (token) headers.authorization = `Bearer ${token}`;
    try {
      const all = [];
      for (let page = 1; page <= RELEASE_PAGE_LIMIT; page++) {
        const res = await fetch(
          `https://api.github.com/repos/${slug}/releases?per_page=100&page=${page}`,
          { headers, redirect: 'follow', signal: ctrl.signal },
        );
        if (!res.ok) return null;
        const arr = await res.json();
        if (!Array.isArray(arr) || arr.length === 0) break;
        all.push(...arr);
        // Newest-first: once we hit the installed release (or a short final
        // page), everything remaining is older than `current` — stop early.
        if (arr.length < 100 || reachedInstalledRelease(arr, current)) break;
      }
      return filterReleasesSince(all, current, latest);
    } finally {
      clearTimeout(timer);
    }
  } catch {
    return null;
  }
}

/**
 * Print the changelog between the installed release and `latest`. Best-effort:
 * on any fetch failure it prints a single line pointing at the releases page and
 * returns, so it can never block or fail an `update`.
 */
export async function printChangelogSince(_name, current, latest) {
  const logger = getLogger();
  const slug = githubRepoSlug();
  const releasesUrl = slug ? `https://github.com/${slug}/releases` : null;
  const releases = await fetchReleaseNotesSince(slug, current, latest);

  if (releases === null) {
    if (releasesUrl) logger.info(`See what changed: ${releasesUrl}`);
    logger.info('');
    return;
  }
  if (releases.length === 0) {
    // Nothing resolved between the two (only a build-metadata bump, or a
    // degraded resolution: current is null / tags don't match vX.Y.Z). Point
    // at the releases page so the best-effort feature still leaves a trail.
    if (releasesUrl) logger.info(`See what changed: ${releasesUrl}`);
    logger.info('');
    return;
  }

  logger.info(`What's changed since v${current ?? '?'}:`);
  logger.info('');
  for (const rel of releases) {
    logger.info(`  v${rel.version}`);
    const lines = renderReleaseBody(rel.body);
    if (lines.length === 0) logger.info('      (no notes)');
    else for (const l of lines) logger.info(l);
    logger.info('');
  }
  if (releasesUrl) logger.info(`Full release notes: ${releasesUrl}`);
  logger.info('');
}

/**
 * Resolve how npm must be spawned on the given platform. Spawning `npm`
 * directly is not portable: on Windows npm is a `npm.cmd` shim, so bare
 * `"npm"` fails with ENOENT and `"npm.cmd"` fails with EINVAL under the
 * CVE-2024-27980 hardening. On Windows the shim is therefore run through
 * cmd.exe (`shell: true`) with every argument double-quoted, and the two
 * constructs that survive double quotes — an embedded `"` and a `%VAR%`
 * reference — are rejected rather than escaped.
 *
 * This mirrors the host CLI's own `buildNpmInvocation`; it is the local
 * fallback for `runNpm` when the host runner (`c8ctl.npm`) is unavailable.
 * `platform` is a parameter so the Windows branch is unit-testable on POSIX.
 */
export function buildNpmInvocation(args, platform = process.platform) {
  if (platform !== 'win32') {
    return { command: 'npm', args: [...args], shell: false };
  }
  for (const arg of args) {
    if (/["\r\n\0]/.test(arg)) {
      throw new Error(
        `Refusing to run npm: argument contains a quote or line break that cannot be passed safely to cmd.exe: ${JSON.stringify(arg)}`,
      );
    }
    if (/%[A-Z_][^%]*?%/i.test(arg)) {
      throw new Error(
        `Refusing to run npm: argument contains a cmd.exe environment variable reference: ${JSON.stringify(arg)}`,
      );
    }
  }
  return {
    command: 'npm.cmd',
    args: args.map((arg) => `"${arg.replace(/(\\+)$/, '$1$1')}"`),
    shell: true,
  };
}

/** Local, platform-aware npm runner used when the host `c8ctl.npm` is absent. */
export function runNpmLocal(args, { stdout = false, stdio } = {}) {
  const { command, args: resolved, shell } = buildNpmInvocation(args);
  if (shell) {
    const cmdLine = [command, ...resolved].join(' ');
    if (stdout) {
      return { stdout: execSync(cmdLine, { stdio: ['ignore', 'pipe', 'pipe'], encoding: 'utf8' }) };
    }
    execSync(cmdLine, { stdio });
    return undefined;
  }
  if (stdout) {
    return {
      stdout: execFileSync(command, resolved, { stdio: ['ignore', 'pipe', 'pipe'], encoding: 'utf8', shell: false }),
    };
  }
  execFileSync(command, resolved, { stdio, shell: false });
  return undefined;
}

/**
 * Run npm portably. Prefers the host CLI's cross-platform runner
 * (`globalThis.c8ctl.npm`, added in c8ctl's plugin runtime); falls back to the
 * local platform-aware invocation for older hosts and for the detached update
 * refresh, which runs without the host runtime. Throws on a nonzero exit.
 */
export function runNpm(args, { stdout = false, stdio } = {}) {
  const host = globalThis.c8ctl;
  if (host && typeof host.npm === 'function') {
    return stdout ? host.npm({ args, stdout: true }) : host.npm({ args, stdio });
  }
  return runNpmLocal(args, { stdout, stdio });
}

/** Latest published version of `name` per the npm registry (throws on failure). */
export function npmLatestVersion(name) {
  const { stdout } = runNpm(['view', name, 'version'], { stdout: true });
  return stdout.trim();
}

/** True when this plugin lives under npm's global node_modules (so `-g` updates it). */
export function isGlobalInstall() {
  let root;
  try {
    root = runNpm(['root', '-g'], { stdout: true }).stdout.trim();
  } catch {
    return false;
  }
  return Boolean(root) && pluginDir.startsWith(root);
}

/**
 * How this plugin is installed, which decides how `nano update` self-updates:
 *   - 'managed': under c8ctl's own plugin store (…/c8ctl/plugins/node_modules),
 *       where `c8ctl load plugin` installed it. Self-update in place by
 *       reinstalling into that same npm --prefix. This is the norm for the
 *       integrated c8ctl plugin architecture, so it takes precedence over a
 *       coincidental global install of the same name.
 *   - 'global': under `npm root -g` (a plain `npm install -g`).
 *   - 'local':  a checkout / `npm link` — self-update isn't safe; tell the user.
 */
export function pluginInstallInfo() {
  const rt = globalThis.c8ctl;
  if (rt && typeof rt.getUserDataDir === 'function') {
    try {
      // Node resolves symlinks when computing this module's path, so realpath
      // both sides before comparing (e.g. macOS /var → /private/var, or a
      // C8CTL_DATA_DIR that isn't canonicalized) to avoid a false 'local'.
      const real = (p) => {
        try {
          return realpathSync(p);
        } catch {
          return p;
        }
      };
      const pluginsDir = join(rt.getUserDataDir(), 'plugins');
      const nm = real(join(pluginsDir, 'node_modules'));
      const self = real(pluginDir);
      if (self === nm || self.startsWith(nm + sep)) {
        return { mode: 'managed', prefix: real(pluginsDir) };
      }
    } catch {
      /* fall through to the global/local probes */
    }
  }
  if (isGlobalInstall()) return { mode: 'global' };
  return { mode: 'local' };
}

/** The copy-pasteable command that matches how this plugin is installed. */
export function manualUpdateCommand(name, info) {
  if (info.mode === 'managed') return `  c8ctl load plugin ${name}@latest`;
  if (info.mode === 'local') return '  git pull   # in your checkout, then reload the plugin';
  return `  npm install -g ${name}@latest`;
}

export async function updatePlugin(req) {
  const logger = getLogger();
  const { name, version: current } = pluginPackage();

  // The nano server binary ships with the plugin as its platform package
  // (an optionalDependency pinned to the plugin version), so a plugin update is
  // what delivers a new server. Surface the resolved binary's version, and flag
  // it when the platform package isn't installed for this host. An override
  // ("nano set bin" / NANOBPMN_BINARY) pointing at a missing file is a different
  // fault: it wins over the platform package, so no reinstall or update fixes it.
  const override = binaryOverride({});
  const missingOverride = override && !override.exists ? override : null;
  let nanoBin = null;
  try {
    nanoBin = findBinary({});
  } catch {
    nanoBin = null;
  }
  const bundled = readBundledBinaryInfo();
  const nanoVer = nanoBin ? binaryVersion(nanoBin) : null;
  const nanoNote = nanoBin
    ? `  (nano server ${nanoVer ?? bundled?.version ?? 'present'})`
    : missingOverride
      ? '  (nano server: configured binary not found)'
      : '  (nano server: not installed for this platform)';
  const info = pluginInstallInfo();
  const manual = manualUpdateCommand(name, info);

  logger.info(`Installed: ${name} v${current ?? '?'}${nanoNote}`);
  if (missingOverride) {
    // Before the npm lookup, so it is reported whatever the lookup's outcome.
    logger.warn(`Binary not found at ${missingOverride.path} (from ${missingOverride.from})`);
    logger.warn(missingOverride.remedy);
  }

  let latest;
  try {
    latest = npmLatestVersion(name);
  } catch (err) {
    logger.info(`Could not check npm for updates: ${err.message}`);
    logger.info('Pull the latest release manually with:');
    logger.info(manual);
    return;
  }
  logger.info(`Latest:    ${name} v${latest}  (npm)`);
  logger.info('');

  if (current && compareSemver(current, latest) >= 0) {
    if (missingOverride) {
      logger.info('Plugin is current, but the configured nano server binary is missing (see above).');
      return;
    }
    if (!nanoBin) {
      // Plugin is current but npm never fetched the matching server binary.
      logger.info('Plugin is current, but the nano server binary is not installed for this platform.');
      logger.info('Provision it by reinstalling the plugin so npm fetches the platform package:');
      logger.info('  c8ctl sync plugin');
      return;
    }
    logger.info('Already on the latest release — nothing to do.');
    return;
  }

  logger.info(`Update available: v${current ?? '?'} -> v${latest}`);
  logger.info('');

  await printChangelogSince(name, current, latest);

  if (req.check) {
    logger.info('Run `c8ctl nano update` to pull it (or manually):');
    logger.info(manual);
    return;
  }

  if (info.mode === 'local') {
    logger.info('This plugin runs from a local checkout, so it cannot self-update in place.');
    logger.info('Update it with:');
    logger.info(manual);
    return;
  }

  const installArgs =
    info.mode === 'managed'
      ? ['install', `${name}@${latest}`, '--prefix', info.prefix]
      : ['install', '-g', `${name}@${latest}`];
  const where = info.mode === 'managed' ? 'the c8ctl plugin store' : "npm's global prefix";
  logger.info(`Pulling ${name}@${latest} into ${where}...`);
  logger.info('');
  try {
    runNpm(installArgs, { stdio: 'inherit' });
  } catch (err) {
    let hint;
    if (info.mode === 'managed') {
      hint = `You can also run:\n${manual}`;
    } else if (osPlatform() === 'win32') {
      hint = `You may need to run this command in an elevated terminal (Administrator): ${manual.trim()}`;
    } else {
      hint = `You may need elevated permissions: sudo ${manual.trim()}`;
    }
    const code = typeof err?.status === 'number' ? ` (exit ${err.status})` : '';
    throw new Error(
      `npm ${installArgs.join(' ')} failed${code}. ${hint}`,
    );
  }
  logger.info('');
  if (info.mode === 'managed') {
    logger.info(`Updated to v${latest}. The new plugin and bundled nano server load on your next c8ctl command.`);
  } else {
    logger.info(`Updated to v${latest}.`);
  }
  if (missingOverride) {
    logger.warn(`The configured nano server binary is still missing: ${missingOverride.path}`);
    logger.warn(missingOverride.remedy);
    logger.info('Then restart any running cluster:');
    logger.info('  c8ctl nano restart');
    return;
  }
  logger.info('Restart any running cluster to use the new server binary:');
  logger.info('  c8ctl nano restart');
}
