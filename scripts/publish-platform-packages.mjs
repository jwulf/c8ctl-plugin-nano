#!/usr/bin/env node
/**
 * Publish the staged per-platform packages to npm.
 *
 *   node scripts/publish-platform-packages.mjs <version>
 *
 *   node scripts/publish-platform-packages.mjs <version> --with-root
 *
 * Run after build-platform-packages.mjs. With --with-root the root meta-package
 * (repo root) is published last through the same idempotent, retrying path; its
 * platform optionalDependencies must already be pinned to <version> (run
 * scripts/stamp-optional-deps.mjs <version> first) or nothing is uploaded. Publishes each npm-platforms/<pkg> at
 * <version>. Idempotent: if a package@version is already on the registry it is
 * skipped (so a re-run after a partial failure is safe).
 *
 * Auth:
 *   - OIDC / Trusted Publishing when run in GitHub Actions with id-token (each
 *     platform package must be registered as a trusted publisher on npmjs.com).
 *   - Otherwise falls back to whatever npm auth is configured (e.g. an
 *     NPM_TOKEN-backed ~/.npmrc) for the initial bootstrap publish.
 *
 * Provenance is enabled via NPM_CONFIG_PROVENANCE in the workflow (requires a
 * public repo).
 */

import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join, dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { PLATFORMS, ROOT_PKG } from '../lib/platforms.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const repoRoot = resolve(__dirname, '..');
const outRoot = join(repoRoot, 'npm-platforms');
const OFFICIAL_REGISTRY = 'https://registry.npmjs.org/';

// Trusted publishing (OIDC): npm's built-in auto-OIDC does not fire for these
// plain `npm publish` subprocesses (they exit ENEEDAUTH even with no token and a
// recent npm), so — exactly like @semantic-release/npm does for the root package
// — perform the OIDC token exchange explicitly per platform package: fetch a
// GitHub Actions OIDC JWT for the npm audience, exchange it at the npm registry
// for a short-lived package-scoped publish token, and hand that to `npm publish`.
// Requires `id-token: write` (sets ACTIONS_ID_TOKEN_REQUEST_*) and a Trusted
// Publisher configured for each package on npmjs.com. Returns undefined outside a
// GitHub OIDC context (e.g. local runs), so publishing falls back to ambient auth.
async function githubIdToken(audience) {
  const url = process.env.ACTIONS_ID_TOKEN_REQUEST_URL;
  const requestToken = process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN;
  if (!url || !requestToken) return undefined;
  const res = await fetch(`${url}&audience=${encodeURIComponent(audience)}`, {
    headers: { Authorization: `Bearer ${requestToken}` },
  });
  if (!res.ok) {
    console.warn(`::warning::GitHub OIDC id-token request failed: ${res.status}`);
    return undefined;
  }
  const body = await res.json();
  return body.value;
}

async function npmOidcToken(pkgName) {
  const idToken = await githubIdToken('npm:registry.npmjs.org');
  if (!idToken) return { mode: 'ambient' };
  const res = await fetch(
    `${OFFICIAL_REGISTRY}-/npm/v1/oidc/token/exchange/package/${encodeURIComponent(pkgName)}`,
    { method: 'POST', headers: { Authorization: `Bearer ${idToken}` } },
  );
  const body = await res.json().catch(() => ({}));
  if (res.ok && body.token) return { mode: 'oidc', token: body.token };
  console.warn(
    `::warning::OIDC token exchange failed for ${pkgName}: ${res.status} ${body.message || ''}. ` +
      `Ensure a Trusted Publisher is configured for ${pkgName} on npmjs.com (repo + release.yml).`,
  );
  return { mode: 'missing', status: res.status };
}

function npmrcPath() {
  return process.env.NPM_CONFIG_USERCONFIG || join(homedir(), '.npmrc');
}

// Write exactly one `_authToken` line (dropping any prior one) so the next
// `npm publish` authenticates with this package's freshly exchanged OIDC token.
function setAuthToken(token) {
  const npmrc = npmrcPath();
  const lines = existsSync(npmrc)
    ? readFileSync(npmrc, 'utf8').split('\n').filter((l) => !/_authToken/.test(l))
    : [];
  lines.push(`//registry.npmjs.org/:_authToken=${token}`);
  writeFileSync(npmrc, lines.filter((l) => l !== '').join('\n') + '\n');
}

// Sigstore / Rekor (transparency log) outages surface from `npm publish` as
// TLOG_CREATE_ENTRY_ERROR or a 5xx from the signing services (issue #437). They
// are transient failures of an EXTERNAL service, so retry the publish call with
// backoff instead of failing the whole release half-way through.
export function isTransientPublishError(output) {
  const s = String(output || '');
  return (
    /TLOG_CREATE_ENTRY_ERROR/i.test(s) ||
    /(sigstore|rekor|fulcio|tlog)[^\n]*\b5\d\d\b/i.test(s) ||
    /\b5\d\d\b[^\n]*(sigstore|rekor|fulcio|tlog)/i.test(s) ||
    /\bE(500|502|503|504)\b/.test(s)
  );
}

function defaultNpm(args, opts = {}) {
  return execFileSync('npm', args, {
    cwd: opts.cwd,
    encoding: 'utf8',
    stdio: ['inherit', 'pipe', 'pipe'],
  });
}

const defaultSleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Publish every package in `packages` ({ pkg, dir }) at `version`, in order.
 * Idempotent: a pkg@version already on the registry is skipped, so a re-run
 * after a mid-publish failure resumes where it left off. Seams (`npm`,
 * `getAuth`, `sleep`, `log`) are injectable for tests.
 */
export async function publishPackages({
  version,
  packages,
  npm = defaultNpm,
  getAuth = npmOidcToken,
  applyAuth = setAuthToken,
  sleep = defaultSleep,
  attempts = 5,
  distTag = 'latest',
  holdLast = false,
  baseDelayMs = 5000,
  log = console,
}) {
  const alreadyPublished = (pkg) => {
    try {
      npm(['view', `${pkg}@${version}`, 'version']);
      return true;
    } catch {
      return false;
    }
  };
  const published = [];
  const skipped = [];
  const deferred = [];
  const missingTrustedPublisher = [];
  for (const [i, p] of packages.entries()) {
    // `holdLast`: the last package is the root meta-package; never publish it
    // while a platform dependency lacks a Trusted Publisher (it would ship
    // with missing optional deps).
    if (holdLast && i === packages.length - 1 && missingTrustedPublisher.length) {
      log.warn(`::warning::not publishing ${p.pkg}@${version}: platform package(s) unpublished (no Trusted Publisher)`);
      deferred.push(p.pkg);
      continue;
    }
    if (!existsSync(p.dir)) {
      throw new Error(`staged package missing: ${p.dir} (run build-platform-packages.mjs first)`);
    }
    if (alreadyPublished(p.pkg)) {
      log.log(`skip ${p.pkg}@${version} (already published)`);
      skipped.push(p.pkg);
      continue;
    }
    for (let attempt = 1; ; attempt++) {
      const auth = await getAuth(p.pkg);
      if (auth.mode === 'missing') {
        // No Trusted Publisher for this package yet: record it and keep going
        // so a single run surfaces every package that still needs configuring.
        missingTrustedPublisher.push(p.pkg);
        break;
      }
      log.log(`publishing ${p.pkg}@${version} ...`);
      if (auth.mode === 'oidc') applyAuth(auth.token);
      try {
        const out = npm(['publish', '--access', 'public', '--tag', distTag], { cwd: p.dir });
        if (out) log.log(String(out).trimEnd());
        published.push(p.pkg);
        break;
      } catch (err) {
        const combined = `${err.stdout || ''}${err.stderr || ''}${err.message || ''}`;
        if (combined) log.log(combined.trimEnd());
        // npm's spam-detection heuristic (E403) blocks a brand-new name pending
        // manual review: defer it rather than fail the release (a re-run at the
        // same version publishes it once cleared).
        // Never for the root package: a rejected root must fail the release so
        // no GitHub release is cut for an uninstallable version.
        const isRoot = holdLast && i === packages.length - 1;
        if (!isRoot && /triggered spam detection/i.test(combined)) {
          log.warn(
            `::warning::deferring ${p.pkg}@${version}: npm rejected the package name (E403 spam detection). ` +
              `Re-run this workflow after npm support clears the name to publish it at the same version.`,
          );
          deferred.push(p.pkg);
          break;
        }
        // A transient failure may still have landed on the registry: check on
        // EVERY transient failure (including the last attempt); the attempt
        // limit only bounds retrying.
        // Also after a NON-transient failure on a retry: an earlier 5xx'd attempt
        // may have landed, and the retry then fails with npm's duplicate-version error.
        if ((isTransientPublishError(combined) || attempt > 1) && alreadyPublished(p.pkg)) {
          published.push(p.pkg);
          break;
        }
        if (isTransientPublishError(combined) && attempt < attempts) {
          const delay = Math.min(baseDelayMs * 2 ** (attempt - 1), 60000);
          log.warn(
            `::warning::transient Sigstore/registry failure publishing ${p.pkg}@${version} ` +
              `(attempt ${attempt}/${attempts}); retrying in ${delay}ms`,
          );
          await sleep(delay);
          continue;
        }
        throw err;
      }
    }
  }
  return { published, skipped, deferred, missingTrustedPublisher };
}

/**
 * Why the staged manifest in `dir` can't be published as `name@version` (npm
 * publishes whatever its package.json says, while the skip check queries the
 * requested version), or null when its name and version match.
 */
export function manifestMismatch(dir, name, version) {
  let pkg;
  try { pkg = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8')); } catch (e) {
    return `cannot read ${name} package.json in ${dir}: ${e.message}`;
  }
  if (pkg.name !== name) return `${dir}/package.json name is ${pkg.name}, expected ${name}`;
  if (pkg.version !== version) {
    return `${name} package.json version is ${pkg.version}, expected ${version}; restage/stamp it first`;
  }
  return null;
}

export function rootManifestMismatch(dir, version) {
  return manifestMismatch(dir, ROOT_PKG, version);
}

/**
 * Every platform optionalDependencies pin in the root manifest at `dir` that is
 * missing or not exactly `version` (the root would otherwise install without its
 * matching platform binaries).
 */
export function rootPinMismatches(dir, version, platforms = PLATFORMS) {
  let pkg;
  try { pkg = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8')); } catch (e) {
    return [`cannot read ${ROOT_PKG} package.json in ${dir}: ${e.message}`];
  }
  const deps = (pkg && typeof pkg.optionalDependencies === 'object' && pkg.optionalDependencies) || {};
  return platforms
    .filter((p) => deps[p.pkg] !== version)
    .map((p) =>
      `${ROOT_PKG} optionalDependencies["${p.pkg}"] is ${deps[p.pkg] === undefined ? 'missing' : JSON.stringify(deps[p.pkg])}, ` +
      `expected ${version}; run scripts/stamp-optional-deps.mjs ${version} first`);
}

/** Every mismatch across `packages` (validated before ANY upload starts). */
export function stagedMismatches(packages, version) {
  return packages.map((p) => manifestMismatch(p.dir, p.pkg, version)).filter(Boolean);
}

async function main() {
  const args = process.argv.slice(2);
  const withRoot = args.includes('--with-root');
  const tagIdx = args.indexOf('--tag');
  const distTag = tagIdx >= 0 ? args[tagIdx + 1] : 'latest';
  if (!distTag || distTag.startsWith('--')) {
    console.error('--tag requires a dist-tag value');
    process.exit(1);
  }
  const version = args.find((a, i) => !a.startsWith('--') && !(tagIdx >= 0 && i === tagIdx + 1));
  if (!version) {
    console.error('usage: publish-platform-packages.mjs <version> [--with-root] [--tag <dist-tag>]');
    process.exit(1);
  }
  const packages = PLATFORMS.map((p) => ({ pkg: p.pkg, dir: join(outRoot, p.pkg) }));
  // The root meta-package is published LAST (after every platform package), and
  // through the same idempotent skip-if-exists + retry path, so a re-run or a
  // `publish_tag` dispatch can finish a partial release (issue #437).
  if (withRoot) packages.push({ pkg: ROOT_PKG, dir: repoRoot });
  // Validate EVERY staged manifest before the first upload: a stale build would
  // otherwise publish a different version than the one checked on the registry,
  // and the root would ship exact-version deps that are missing from npm.
  const mismatches = stagedMismatches(packages, version);
  if (withRoot) mismatches.push(...rootPinMismatches(repoRoot, version));
  if (mismatches.length) {
    for (const m of mismatches) console.error(`::error::${m}`);
    process.exit(1);
  }
  const r = await publishPackages({ version, packages, distTag, holdLast: withRoot });
  if (r.missingTrustedPublisher.length) {
    console.error(
      `::error::No npm Trusted Publisher configured for ${r.missingTrustedPublisher.length} package(s): ` +
        `${r.missingTrustedPublisher.join(', ')}. Configure each on npmjs.com ` +
        `(repo jwulf/c8ctl-plugin-nano, workflow release.yml) and re-run this release. ` +
        `Packages that were ready have already been published at ${version}.`,
    );
    process.exitCode = 1;
    return;
  }
  if (r.deferred.length) {
    console.warn(`packages published with ${r.deferred.length} deferred: ${r.deferred.join(', ')}.`);
  } else {
    console.log('packages published.');
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await main();
}
