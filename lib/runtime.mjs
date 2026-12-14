// Where the plugin runs from: its package directory, a require rooted at the plugin entry, and
// resolution of the c8ctl CLI and the bundled nanobpmn platform packages. Moved from c8ctl-plugin.js.

import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync, realpathSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { platformForHost } from './platforms.mjs';

export // Rooted at the plugin entry (the package root), as before this moved into lib/.
const requireFromHere = createRequire(new URL('../c8ctl-plugin.js', import.meta.url));
export const pluginDir = dirname(fileURLToPath(new URL('../c8ctl-plugin.js', import.meta.url)));

/**
 * Build the ordered list of `require` resolvers used to read the HOST c8ctl / Camunda
 * SDK package manifests (issue #289 review). The host SDK lives in the host **c8ctl
 * CLI's** dependency graph, NOT this plugin's. In the managed layout the plugin loads
 * from `<data>/plugins/node_modules`, a SIBLING of `@camunda8/cli`; in the global
 * layout the SDK is nested BENEATH the CLI package. Node resolution never searches a
 * sibling package's `node_modules`, so a probe rooted only at this module commonly
 * reads `null` for both versions — exactly when it needs to name the old host SDK.
 * Resolve from the host graph instead:
 *   1. a `require` rooted at the real c8ctl entry (`C8CTL_NANO_ENTRY` / `process.argv[1]`),
 *      canonicalized through symlinks — the CLI and its nested SDK live in THIS graph;
 *   2. a `require` rooted at the resolved `@camunda8/cli` package itself, so an SDK
 *      nested beneath the CLI (not hoisted to the entry root) still resolves;
 *   3. this module's own graph as a last-resort fallback (works in a hoisted/global
 *      layout where the SDK is visible from here).
 * Every step is guarded: an unresolvable root is skipped, never thrown.
 *
 * The entry is `realpathSync`'d first because a globally installed CLI is launched
 * through a launcher symlink (e.g. `/usr/local/bin/c8ctl` → `.../lib/node_modules/@camunda8/cli/bin/...`),
 * which Node preserves verbatim in `process.argv[1]`. Rooting `createRequire` at the
 * raw symlink would search `/usr/local/bin/node_modules` and miss the nested host SDK
 * entirely — exactly the global layout this probe exists to diagnose.
 */
export function buildHostSdkResolvers(entryArg) {
  const resolvers = [];
  const seen = new Set();
  const push = (rq) => {
    if (typeof rq === 'function' && !seen.has(rq)) {
      seen.add(rq);
      resolvers.push(rq);
    }
  };
  const rawEntry = entryArg !== undefined ? entryArg : (process.env.C8CTL_NANO_ENTRY || process.argv[1]);
  let entry = rawEntry;
  if (entry) {
    try {
      entry = realpathSync(entry);
    } catch {
      /* not a real path yet (or already canonical) — fall back to the raw entry */
    }
  }
  let entryRequire = null;
  if (entry) {
    try {
      entryRequire = createRequire(entry);
      push(entryRequire);
    } catch {
      /* unresolvable entry — skip */
    }
  }
  for (const rq of [entryRequire, requireFromHere]) {
    if (!rq) continue;
    try {
      const cliPkg = rq.resolve('@camunda8/cli/package.json');
      push(createRequire(cliPkg));
    } catch {
      /* CLI not resolvable from this root — skip */
    }
  }
  push(requireFromHere);
  return resolvers;
}

/**
 * Best-effort host c8ctl / Camunda SDK versions (issue #289). The host SDK lives in the
 * host c8ctl CLI's dependency graph, which this plugin's (sibling) `node_modules` cannot
 * reach, so the probe walks an ordered chain of resolvers rooted at the host CLI entry /
 * package first and this module only as a fallback (see `buildHostSdkResolvers`) — the
 * first resolver to yield a version wins. Every read is guarded: an unresolvable package
 * (hoisting layout, bundling) simply yields null rather than throwing. Tests may inject a
 * single `requireFn` (used as the sole resolver) or an explicit `resolvers` array.
 */
export function probeHostSdkInfo(requireFn, resolvers) {
  const chain = Array.isArray(resolvers) && resolvers.length > 0
    ? resolvers
    : requireFn
      ? [requireFn]
      : buildHostSdkResolvers();
  const read = (spec) => {
    for (const rq of chain) {
      try {
        const v = rq(`${spec}/package.json`)?.version;
        if (typeof v === 'string' && v.trim() !== '') return String(v);
      } catch {
        /* try the next resolver in the chain */
      }
    }
    return null;
  };
  return {
    cliVersion: read('@camunda8/cli'),
    sdkVersion: read('@camunda8/orchestration-cluster-api'),
  };
}

/** Render host SDK versions for a log line (issue #289). Never throws. */
export function formatHostSdkInfo(info) {
  const cli = info?.cliVersion ? `@camunda8/cli ${info.cliVersion}` : '@camunda8/cli (version unknown)';
  const sdk = info?.sdkVersion
    ? `@camunda8/orchestration-cluster-api ${info.sdkVersion}`
    : '@camunda8/orchestration-cluster-api (version unknown)';
  return `${cli}, ${sdk}`;
}

/**
 * Read the bundled-binary marker (nanobpmn-binary.json) written by the upstream
 * release pipeline. Records which nanobpmn build the shipped binaries came from.
 * Best-effort: returns undefined when absent or unset (e.g. local dev checkout).
 */
export function readBundledBinaryInfo() {
  try {
    const p = join(pluginDir, 'nanobpmn-binary.json');
    if (!existsSync(p)) return undefined;
    const info = JSON.parse(readFileSync(p, 'utf8'));
    if (!info || !info.version || info.version === '0.0.0-dev') return undefined;
    return info;
  } catch {
    return undefined;
  }
}

/** Run `<binary> --version` and extract a semver-ish token. Null on failure. */
export function binaryVersion(binary) {
  if (!binary) return null;
  try {
    const res = spawnSync(binary, ['--version'], { encoding: 'utf8', timeout: 3000 });
    if (res.status === 0) {
      const m = String(res.stdout || res.stderr || '').match(/(\d+\.\d+\.\d+[^\s]*)/);
      if (m) return m[1];
    }
  } catch {
    /* ignore */
  }
  return null;
}

/**
 * Locate the nanobpmn binary shipped by the matching platform package
 * (an optionalDependency such as @nanobpm/c8ctl-plugin-nano-darwin-arm64).
 * Returns the absolute path, or undefined if the package isn't installed for
 * this host.
 */
export function findPlatformPackageBinary() {
  const p = platformForHost();
  if (!p) return undefined;
  try {
    const manifest = requireFromHere.resolve(`${p.pkg}/package.json`);
    const bin = join(dirname(manifest), p.bin);
    return existsSync(bin) ? bin : undefined;
  } catch {
    return undefined;
  }
}
