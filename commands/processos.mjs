// `nano processos`: manage a local ProcessOS instance. Moved from c8ctl-plugin.js.

import { spawn, spawnSync } from 'node:child_process';
import { chmodSync, copyFileSync, existsSync, mkdirSync, openSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import { dirname, isAbsolute, join, resolve as resolvePath } from 'node:path';
import { binaryVersion } from '../lib/runtime.mjs';
import { DEFAULT_NANO_URL, PROCESSOS_BINARY_META_FILE, PROCESSOS_DEFAULT_PORT, PROCESSOS_STATE_FILE, PROCESSOS_UPDATE_CACHE_FILE, PROCESSOS_VERSION_META, READINESS_POLL_MS, READINESS_TIMEOUT_MS, STOP_GRACE_MS, UPDATE_CHECK_TTL_MS, UPDATE_NOTIFY_TTL_MS, expandHome, getDataDir, getLogDir, getLogger, getStateHome } from '../lib/paths.mjs';
import { findBinary, getRepoRoot, launcherEnvMarkers, readConfig, resolveBinary, writeConfig } from '../lib/config.mjs';
import { formatElapsed, resolveStartTimeoutMs, stillStartingLines, waitForStartup } from '../lib/startup-wait.mjs';
import { isPidAlive, probeHealthy, probePath } from '../lib/process.mjs';
import { compareSemver } from './update.mjs';
import { updateNotifierDisabled } from './update-notice.mjs';

// ---------------------------------------------------------------------------
// processos — manage a single local ProcessOS instance (the optimization-plane
// server that analyses a running Nano BPM engine). Unlike nano, the ProcessOS
// binary is not distributed via npm: the user downloads it and points the
// plugin at it with "c8ctl processos set bin <path>".
// ---------------------------------------------------------------------------

export const PROCESSOS_VALID_SUBCOMMANDS = ['start', 'stop', 'status', 'logs', 'log', 'restart', 'set', 'config'];

export function getProcessosStateFile() {
  return join(getStateHome(), PROCESSOS_STATE_FILE);
}

export function getProcessosLogFile() {
  return join(getLogDir(), 'processos.log');
}

export function readProcessosConfig() {
  const cfg = readConfig();
  return cfg.processos && typeof cfg.processos === 'object' ? cfg.processos : {};
}

export function writeProcessosConfig(pcfg) {
  const cfg = readConfig();
  cfg.processos = pcfg;
  writeConfig(cfg);
}

/** Resolve a user-supplied path to an absolute path, expanding a leading `~`. */
export function toAbsPath(p) {
  const expanded = expandHome(String(p));
  return isAbsolute(expanded) ? expanded : resolvePath(process.cwd(), expanded);
}

/** Engine data dir for ProcessOS (PROCESSOS_DATA_DIR). */
export function getProcessosDataDir() {
  const cfg = readProcessosConfig();
  if (cfg.dataDir) return toAbsPath(cfg.dataDir);
  return join(getStateHome(), 'processos-data');
}

/** The target Nano BPM URL ProcessOS analyses (NANO_BASE_URL). */
export function getProcessosNanoUrl() {
  const cfg = readProcessosConfig();
  return cfg.nanoUrl || process.env.NANO_BASE_URL || DEFAULT_NANO_URL;
}

/**
 * The closed-beta download URL: env var (PROCESSOS_DOWNLOAD_URL) wins, then the
 * persisted `processos set download-url` config value. Null when neither is set.
 */
export function getProcessosDownloadUrl() {
  const fromEnv = process.env.PROCESSOS_DOWNLOAD_URL;
  if (fromEnv && String(fromEnv).trim()) return String(fromEnv).trim();
  const cfg = readProcessosConfig();
  if (cfg.downloadUrl && String(cfg.downloadUrl).trim()) return String(cfg.downloadUrl).trim();
  return null;
}

/** The listen port (flag overrides configured value, which overrides default). */
export function getProcessosPort(req) {
  const cfg = readProcessosConfig();
  if (Number.isFinite(req?.port)) return req.port;
  if (Number.isFinite(cfg.port)) return cfg.port;
  return PROCESSOS_DEFAULT_PORT;
}

export function readProcessosState() {
  const file = getProcessosStateFile();
  if (!existsSync(file)) return null;
  try {
    return JSON.parse(readFileSync(file, 'utf-8'));
  } catch {
    return null;
  }
}

export function writeProcessosState(state) {
  mkdirSync(getStateHome(), { recursive: true });
  writeFileSync(getProcessosStateFile(), JSON.stringify(state, null, 2));
}

export function clearProcessosState() {
  const file = getProcessosStateFile();
  if (existsSync(file)) rmSync(file);
}

/**
 * Locate a ProcessOS binary the user already has, WITHOUT downloading. Order:
 *   1. --binary flag
 *   2. configured path ("processos set bin <path>")
 *   3. PROCESSOS_BINARY env var
 *   4. a previously auto-downloaded binary cached under the state home
 *   5. release / debug build under the nanobpmn repo (local dev)
 * Returns an absolute path, or null when nothing is configured/present. Throws
 * only when an *explicitly* configured source points at a missing file (so the
 * user gets an actionable error rather than a silent fallthrough).
 */
export function findConfiguredProcessosBinary(req, { includeCached = true } = {}) {
  const cfg = readProcessosConfig();
  const sources = [
    { val: req?.binary && String(req.binary), from: '--binary' },
    { val: cfg.binary && String(cfg.binary), from: 'configured bin ("processos set bin")' },
    { val: process.env.PROCESSOS_BINARY, from: 'PROCESSOS_BINARY' },
  ];
  for (const { val, from } of sources) {
    if (!val) continue;
    const abs = toAbsPath(val);
    if (!existsSync(abs)) {
      throw new Error(`ProcessOS binary not found at ${abs} (from ${from})`);
    }
    return abs;
  }

  // A local source build wins over a downloaded copy for developers in the repo.
  let repo = null;
  try {
    repo = getRepoRoot();
  } catch {
    repo = null;
  }
  if (repo) {
    const candidates = [
      join(repo, 'processos', 'target', 'release', 'processos'),
      join(repo, 'processos', 'target', 'debug', 'processos'),
    ];
    for (const c of candidates) {
      if (existsSync(c)) return c;
    }
  }

  // The auto-downloaded copy. The resolver skips it (includeCached:false) so it
  // can manage that copy with a version check and re-fetch newer published
  // builds; all other callers still see it as the installed binary.
  if (includeCached) {
    const cached = getProcessosCachedBinaryPath();
    if (existsSync(cached)) return cached;
  }
  return null;
}

/** The state-home directory that holds an auto-downloaded ProcessOS binary. */
export function getProcessosBinDir() {
  return join(getStateHome(), 'bin');
}

export function getProcessosCachedBinaryPath() {
  const name = process.platform === 'win32' ? 'processos.exe' : 'processos';
  return join(getProcessosBinDir(), name);
}

/** Sidecar recording the version of the auto-downloaded binary (for update checks). */
export function getProcessosBinaryMetaPath() {
  return join(getProcessosBinDir(), PROCESSOS_BINARY_META_FILE);
}

export function readProcessosBinaryMeta() {
  try {
    return JSON.parse(readFileSync(getProcessosBinaryMetaPath(), 'utf8'));
  } catch {
    return {};
  }
}

/**
 * The S3 asset name for the host platform, matching the names the nanobpmn CI
 * uploads (`processos-<os>-<arch>`, `.exe` on Windows). Null on an unsupported
 * platform.
 */
export function processosAssetName(platform = process.platform, arch = process.arch) {
  const map = {
    'darwin:arm64': 'processos-darwin-arm64',
    'darwin:x64': 'processos-darwin-x64',
    'linux:x64': 'processos-linux-x64',
    'linux:arm64': 'processos-linux-arm64',
    'win32:x64': 'processos-win32-x64.exe',
  };
  return map[`${platform}:${arch}`] || null;
}

/**
 * Join a PROCESSOS_DOWNLOAD_URL base with a leaf (`processos-<arch>` or
 * `version.json`). The base is normally a directory/prefix (e.g. the S3
 * `.../processos/latest/` URL); if it already points straight at a binary
 * asset, we treat its parent directory as the base so siblings resolve too.
 */
export function processosDownloadBase(rawUrl) {
  const t = String(rawUrl || '').trim();
  if (!t) return '';
  if (t.endsWith('/')) return t.slice(0, -1);
  const lastSeg = t.split('/').pop();
  // A direct link to a binary asset -> use its parent as the base.
  if (lastSeg.startsWith('processos-') || lastSeg === 'processos' || lastSeg.endsWith('.exe')) {
    return t.slice(0, t.length - lastSeg.length - 1);
  }
  return t;
}

export function processosBinaryUrl(rawUrl) {
  const asset = processosAssetName();
  if (!asset) {
    throw new Error(
      `No prebuilt ProcessOS binary is published for this platform (${process.platform}/${process.arch}).`,
    );
  }
  return `${processosDownloadBase(rawUrl)}/${asset}`;
}

/**
 * The immutable per-release base for a download. The rolling `.../latest/`
 * objects are uploaded and cached separately, so a binary and SHA256SUMS
 * fetched from `latest/` may belong to different releases mid-rollout. When
 * the base ends in `/latest` and version.json names a safe `tag`, fetch both
 * from the sibling `.../<tag>/` directory instead. Otherwise the base is used
 * as-is (verification stays fail-closed either way).
 */
export function processosReleaseBase(rawUrl, meta) {
  const base = processosDownloadBase(rawUrl);
  const tag = safeProcessosTag(meta?.tag);
  if (!tag) return base;
  const m = /^(.*)\/latest$/.exec(base);
  return m ? `${m[1]}/${encodeURIComponent(tag)}` : base;
}

export function processosVersionMetaUrl(rawUrl) {
  return `${processosDownloadBase(rawUrl)}/${PROCESSOS_VERSION_META}`;
}

/** Fetch and parse the remote version.json (best-effort; null on any failure). */
export async function fetchProcessosVersionMeta(rawUrl, timeoutMs = 4000) {
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), timeoutMs);
    const res = await fetch(processosVersionMetaUrl(rawUrl), { redirect: 'follow', signal: ctrl.signal });
    clearTimeout(t);
    if (!res.ok) return null;
    const j = await res.json();
    return j && typeof j === 'object' ? j : null;
  } catch {
    return null;
  }
}

/** Download a binary to `dest` (atomic via temp + rename; +x on unix). */
/** Repository whose CI publishes the ProcessOS binaries + provenance attestations. */
export const PROCESSOS_ATTESTATION_REPO = 'nanobpm/nano-bpm';
/** The only workflow allowed to sign ProcessOS provenance (publisher's verification contract). */
export const PROCESSOS_SIGNER_WORKFLOW = 'nanobpm/nano-bpm/.github/workflows/publish-processos-binaries.yml';

/** A version.json `tag` that is safe to use in a URL path / git ref, else ''. */
export function safeProcessosTag(tag) {
  const t = typeof tag === 'string' ? tag.trim() : '';
  return /^v[0-9A-Za-z][0-9A-Za-z._+-]{0,63}$/.test(t) && !t.includes('..') ? t : '';
}

/**
 * Parse a `sha256sum`-format SHA256SUMS file into a Map of file name -> lowercase
 * hex digest. Accepts both text (`<hex>  <name>`) and binary (`<hex> *<name>`)
 * modes; blank/comment/malformed lines are ignored.
 */
export function parseSha256Sums(text) {
  const out = new Map();
  for (const raw of String(text ?? '').split(/\r?\n/)) {
    const m = /^([0-9a-fA-F]{64})\s+\*?(.+?)\s*$/.exec(raw.trim());
    if (m) out.set(m[2].replace(/^\.\//, ''), m[1].toLowerCase());
  }
  return out;
}

/**
 * Verify `buf` (the downloaded `asset`) against a SHA256SUMS text. Fails closed:
 * throws when the asset has no entry or its digest does not match.
 */
export function verifyProcessosChecksum(buf, asset, sumsText, sumsUrl = 'SHA256SUMS') {
  const sums = parseSha256Sums(sumsText);
  const expected = sums.get(asset);
  if (!expected) {
    throw new Error(
      `ProcessOS download refused: ${sumsUrl} has no entry for ${asset} (cannot verify integrity).`,
    );
  }
  const actual = createHash('sha256').update(buf).digest('hex');
  if (actual !== expected) {
    throw new Error(
      `ProcessOS download refused: SHA-256 mismatch for ${asset} (expected ${expected}, got ${actual}).`,
    );
  }
  return actual;
}

/**
 * Optional build-provenance check: when `gh` is on PATH, run
 * `gh attestation verify <file> --repo nanobpm/nano-bpm --signer-workflow <publisher>`
 * plus `--source-ref refs/tags/<tag>` when the selected release tag is known, so
 * an older (legitimately attested) binary swapped into a newer release fails.
 * Returns 'skipped'
 * when gh is unavailable (or PROCESSOS_SKIP_ATTESTATION=1), 'verified' on
 * success, and throws (fail closed) when gh reports a failed verification.
 */
export function verifyProcessosAttestation(file, { run = spawnSync, env = process.env, tag } = {}) {
  if (env.PROCESSOS_SKIP_ATTESTATION === '1') return 'skipped';
  const probe = run('gh', ['--version'], { encoding: 'utf8', timeout: 5000 });
  // Skip ONLY when gh is confirmed absent (ENOENT). Any other probe failure
  // (timeout, non-zero exit, unexpected shape) fails closed.
  if (probe?.error?.code === 'ENOENT') return 'skipped';
  if (!probe || probe.error || probe.status !== 0) {
    const why = probe?.error ? String(probe.error.code || probe.error.message) : `exit ${probe?.status}`;
    throw new Error(
      `ProcessOS download refused: gh is installed but \`gh --version\` failed (${why}); cannot verify build provenance.` +
        `\nSet PROCESSOS_SKIP_ATTESTATION=1 to skip this optional check (SHA256SUMS is still enforced).`,
    );
  }
  const safeTag = safeProcessosTag(tag);
  if (tag != null && tag !== '' && !safeTag) {
    throw new Error(`ProcessOS download refused: unsafe release tag ${JSON.stringify(String(tag))}; cannot verify build provenance.`);
  }
  const args = ['attestation', 'verify', file, '--repo', PROCESSOS_ATTESTATION_REPO,
    '--signer-workflow', PROCESSOS_SIGNER_WORKFLOW];
  if (safeTag) args.push('--source-ref', `refs/tags/${safeTag}`);
  const res = run('gh', args, {
    encoding: 'utf8',
    timeout: 120_000,
  });
  if (!res || res.error || res.status !== 0) {
    const detail = String(res?.stderr || res?.stdout || res?.error?.message || '').trim();
    throw new Error(
      `ProcessOS download refused: build-provenance attestation failed ` +
        `(gh ${args.slice(0, 2).join(' ')} ${args.slice(3).join(' ')})` +
        (detail ? `: ${detail}` : '.') +
        `\nSet PROCESSOS_SKIP_ATTESTATION=1 to skip this optional check (SHA256SUMS is still enforced).`,
    );
  }
  return 'verified';
}

/**
 * Download the ProcessOS binary at `url` to `dest`, verified against the
 * `SHA256SUMS` published next to it (fail closed on a missing file, missing
 * entry or mismatch) and, when `gh` is available, its Sigstore attestation.
 * Nothing is written to `dest` unless every check passes.
 */
export async function downloadProcessosBinary(
  url,
  dest,
  { fetchImpl = fetch, attest = verifyProcessosAttestation, tag } = {},
) {
  const logger = getLogger();
  logger.info(`Downloading ProcessOS for ${process.platform}/${process.arch} from ${url} ...`);
  const res = await fetchImpl(url, { redirect: 'follow' });
  if (!res.ok) {
    throw new Error(`ProcessOS download failed: HTTP ${res.status} ${res.statusText} for ${url}`);
  }
  const buf = Buffer.from(await res.arrayBuffer());

  const cut = url.lastIndexOf('/');
  const asset = decodeURIComponent(url.slice(cut + 1).split(/[?#]/)[0]);
  const sumsUrl = `${url.slice(0, cut)}/SHA256SUMS`;
  const sumsRes = await fetchImpl(sumsUrl, { redirect: 'follow' });
  if (!sumsRes.ok) {
    throw new Error(
      `ProcessOS download refused: could not fetch ${sumsUrl} (HTTP ${sumsRes.status} ${sumsRes.statusText}); ` +
        `cannot verify integrity.`,
    );
  }
  verifyProcessosChecksum(buf, asset, await sumsRes.text(), sumsUrl);
  logger.info(`Verified ${asset} against SHA256SUMS.`);

  mkdirSync(dirname(dest), { recursive: true });
  // Unique per-download temp path: concurrent invocations must never share the
  // file that is verified and then renamed into the cache.
  const tmp = `${dest}.${process.pid}-${randomBytes(6).toString('hex')}.download`;
  writeFileSync(tmp, buf, { flag: 'wx' });
  try {
    if (attest(tmp, { tag }) === 'verified') logger.info('Verified ProcessOS build provenance (gh attestation).');
  } catch (err) {
    rmSync(tmp, { force: true });
    throw err;
  }
  if (process.platform !== 'win32') chmodSync(tmp, 0o755);
  renameSync(tmp, dest);
  logger.info(`Saved ProcessOS to ${dest} (${(buf.length / 1_000_000).toFixed(1)} MB).`);
  return dest;
}

// --- Pre-upgrade read-model backup -----------------------------------------
// A schema-changing gateway release can reproject the SQLite read model and
// silently drop completed process-instance history (see nano-bpm#831). Until
// the engine ships non-destructive migrations, the launcher is the last line of
// defence: before we swap the binary for a different version, snapshot each
// per-node read model so the pre-upgrade state is always recoverable.

/** How many prior pre-upgrade backups to keep per node (bounds disk use). */
export const READ_MODEL_BACKUP_RING = 5;

/** Filesystem-safe tag for the version being replaced (for the backup name). */
export function sanitizeVersionTag(v) {
  const s = String(v ?? '').trim() || 'unknown';
  return s.replace(/[^A-Za-z0-9._-]+/g, '-');
}

/**
 * Copy `src` to `dest` when it exists; best-effort (sidecars may be absent).
 * A genuinely absent sidecar is fine and stays silent, but a sidecar that
 * exists yet cannot be copied (permissions/lock) is logged as a warning so an
 * incomplete backup never passes unnoticed — a missing/locked sidecar must
 * still never fail the backup itself.
 */
export function copyIfExists(src, dest, logger) {
  if (!existsSync(src)) return false;
  try {
    copyFileSync(src, dest);
    return true;
  } catch (err) {
    logger?.warn?.(
      `Read-model backup: could not copy ${src} (continuing): ${err?.message ?? err}`,
    );
  }
  return false;
}

/**
 * Snapshot every per-node read model before an upgrade swaps the gateway
 * binary. For each `<dataDir>/node-*` that has a `read-model.sqlite`, copy it —
 * plus its `-wal` sidecar (WAL mode keeps uncheckpointed pages there) and the
 * `-shm` shared-memory index — to a timestamped file under a
 * `read-model-backups/` subdir. We also grab the coherent point-in-time set
 * (`snapshot.*.bin` + `journal.head`) when present, and prune to a bounded ring
 * of prior backups. Best-effort: any failure is logged and swallowed so it can
 * never block the upgrade itself.
 *
 * @param {string|null} oldVersion  version being replaced (used in the filename)
 * @param {number} ring             prior backups to keep per node
 * @returns {string[]} paths of the primary `.sqlite` copies written
 */
export function backupReadModelsBeforeUpgrade(oldVersion, ring = READ_MODEL_BACKUP_RING) {
  const logger = getLogger();
  const dataDir = getDataDir();
  const written = [];

  let nodeDirs;
  try {
    nodeDirs = readdirSync(dataDir, { withFileTypes: true })
      .filter((d) => d.isDirectory() && d.name.startsWith('node-'))
      .map((d) => d.name);
  } catch {
    return written; // no data dir yet — nothing to back up
  }

  const ts = new Date().toISOString().replace(/[:.]/g, '-');
  // Append a short random token so two backup runs landing in the same
  // millisecond (parallel starts, or a retry loop) can't derive an identical
  // stem and clobber each other's pre-upgrade set.
  const uniq = randomBytes(3).toString('hex');
  const verTag = sanitizeVersionTag(oldVersion);

  for (const node of nodeDirs) {
    const nodeDir = join(dataDir, node);
    const readModel = join(nodeDir, 'read-model.sqlite');
    if (!existsSync(readModel)) continue; // in-memory node, or never projected

    const backupDir = join(nodeDir, 'read-model-backups');
    const stem = `read-model.pre-upgrade-${verTag}-${ts}-${uniq}`;
    try {
      mkdirSync(backupDir, { recursive: true });

      // Primary DB + its WAL/SHM sidecars (uncheckpointed pages live in -wal).
      const destSqlite = join(backupDir, `${stem}.sqlite`);
      copyFileSync(readModel, destSqlite);
      written.push(destSqlite);
      copyIfExists(join(nodeDir, 'read-model.sqlite-wal'), join(backupDir, `${stem}.sqlite-wal`), logger);
      copyIfExists(join(nodeDir, 'read-model.sqlite-shm'), join(backupDir, `${stem}.sqlite-shm`), logger);

      // Coherent point-in-time set: journal head + all snapshot bins.
      copyIfExists(join(nodeDir, 'journal.head'), join(backupDir, `${stem}.journal.head`), logger);
      for (const f of readdirSync(nodeDir)) {
        if (/^snapshot\..*\.bin$/.test(f)) {
          copyIfExists(join(nodeDir, f), join(backupDir, `${stem}.${f}`), logger);
        }
      }

      logger.info(`Backed up read model before upgrade: ${destSqlite}`);
      pruneReadModelBackups(backupDir, ring, logger);
    } catch (err) {
      logger.warn(
        `Read-model backup for ${node} failed (continuing upgrade): ${err?.message ?? err}`,
      );
    }
  }
  return written;
}

/**
 * Keep only the newest `ring` pre-upgrade backup sets in `backupDir`, deleting
 * the oldest. A "set" is all files sharing a `read-model.pre-upgrade-*` stem
 * (the `.sqlite` plus its `-wal`/`-shm`/`journal.head`/`snapshot.*` siblings),
 * identified by the primary `.sqlite` file and ordered by its mtime.
 */
export function pruneReadModelBackups(backupDir, ring = READ_MODEL_BACKUP_RING, logger = getLogger()) {
  if (!(ring > 0)) return;
  let entries;
  try {
    entries = readdirSync(backupDir);
  } catch {
    return;
  }

  const stems = entries
    .filter((f) => f.startsWith('read-model.pre-upgrade-') && f.endsWith('.sqlite'))
    .map((f) => f.slice(0, -'.sqlite'.length));
  if (stems.length <= ring) return;

  const withTime = stems.map((stem) => {
    let mtime = 0;
    try {
      mtime = statSync(join(backupDir, `${stem}.sqlite`)).mtimeMs;
    } catch {
      /* fall back to 0 so an unreadable set sorts oldest and is dropped first */
    }
    return { stem, mtime };
  });
  withTime.sort((a, b) => a.mtime - b.mtime);

  for (const { stem } of withTime.slice(0, withTime.length - ring)) {
    for (const f of entries) {
      if (f === `${stem}.sqlite` || f.startsWith(`${stem}.`)) {
        try {
          rmSync(join(backupDir, f), { force: true });
        } catch {
          /* best-effort prune */
        }
      }
    }
    logger.info(`Pruned old read-model backup set: ${join(backupDir, stem)}.*`);
  }
}

/**
 * Resolve the ProcessOS binary to run, downloading it on demand when the user
 * has a PROCESSOS_DOWNLOAD_URL but no local copy yet. Resolution:
 *   configured/local binary -> cached download -> fresh download -> error.
 */
export async function resolveProcessosBinary(req) {
  // An explicitly configured or local source build wins and is used as-is (no
  // auto-update). The auto-downloaded copy is handled below with a version
  // check so `start` can pull a newer published build.
  const configured = findConfiguredProcessosBinary(req, { includeCached: false });
  if (configured) return configured;

  const dlUrl = getProcessosDownloadUrl();
  const cached = getProcessosCachedBinaryPath();

  if (dlUrl) {
    const meta = await fetchProcessosVersionMeta(dlUrl);
    const have = readProcessosBinaryMeta();
    const remoteVer = meta?.version ?? null;
    const haveVer = have?.version ?? null;
    const haveCached = existsSync(cached);

    // Download when there is no cached copy, or when the published version.json
    // reports a version different from the one recorded for the cached copy.
    // This also covers binaries cached before version tracking (no haveVer).
    const needDownload = !haveCached || (remoteVer && remoteVer !== haveVer);
    if (needDownload) {
      const logger = getLogger();
      if (haveCached && remoteVer) {
        logger.info(`Updating ProcessOS ${haveVer ?? '?'} -> ${remoteVer} ...`);
      }
      // Before swapping the binary for a different version, snapshot each
      // node's read model so a schema-changing release can never silently
      // destroy completed-instance history (issue #85). First download of a
      // fresh install (no cached copy) is not an upgrade, so it is skipped.
      if (haveCached) {
        try {
          backupReadModelsBeforeUpgrade(haveVer);
        } catch (err) {
          logger.warn(
            `Pre-upgrade read-model backup failed (continuing upgrade): ${err?.message ?? err}`,
          );
        }
      }
      // Binary + SHA256SUMS from ONE immutable release dir (see processosReleaseBase).
      await downloadProcessosBinary(processosBinaryUrl(`${processosReleaseBase(dlUrl, meta)}/`), cached, {
        // Pass the RAW tag: the verifier rejects a malformed one (fail closed)
        // rather than silently dropping --source-ref.
        tag: meta?.tag,
      });
      // Record what we fetched so the update notifier/status can compare later.
      try {
        mkdirSync(getProcessosBinDir(), { recursive: true });
        writeFileSync(
          getProcessosBinaryMetaPath(),
          JSON.stringify({
            version: meta?.version ?? null,
            commit: meta?.commit ?? null,
            updated: meta?.updated ?? null,
            source: processosDownloadBase(dlUrl),
            downloaded: new Date().toISOString(),
          }),
        );
      } catch {
        /* sidecar is best-effort */
      }
    }
    if (existsSync(cached)) return cached;
  }

  // A previously downloaded copy still runs even if the URL is now unset.
  if (existsSync(cached)) return cached;

  throw new Error(
    `Could not find or download the ProcessOS binary.\n` +
      `Set the download URL you were given (PROCESSOS_DOWNLOAD_URL), point the plugin at a\n` +
      `local binary ("c8ctl processos set bin <path>" / --binary / PROCESSOS_BINARY), or build\n` +
      `from source under the nanobpmn repo.`,
  );
}

/**
 * Whether ProcessOS is enabled for this user. It is a closed beta, so the
 * operational commands stay locked until the user either has the binary on
 * their system (configured path / cached download / local build) or has been
 * given a PROCESSOS_DOWNLOAD_URL to fetch it from.
 */
export function processosEnabled(req) {
  if (getProcessosDownloadUrl()) return true;
  try {
    if (findConfiguredProcessosBinary(req)) return true;
  } catch {
    // A configured-but-missing path still means the user opted in; let the real
    // not-found error surface from the command rather than the closed-beta gate.
    return true;
  }
  return false;
}

export function printProcessosClosedBeta() {
  const logger = getLogger();
  logger.error(
    'ProcessOS is in closed beta and is not available yet.\n' +
      '\n' +
      'To enable it, set the download URL you were given by the Nano BPM team:\n' +
      '  c8ctl processos set download-url <url>   # persists it for this machine\n' +
      '  c8ctl processos start                    # downloads + runs the matching binary\n' +
      '\n' +
      '(or set PROCESSOS_DOWNLOAD_URL in your environment for the same effect)\n' +
      '\n' +
      'or, if you already have the binary, point the plugin at it:\n' +
      '  c8ctl processos set bin <path>',
  );
}

// --- ProcessOS update notifier ---------------------------------------------
// Mirrors the nano plugin notifier, but the "latest version" comes from the
// version.json the nanobpmn CI publishes next to the S3 binaries rather than
// from npm. Throttled to one background fetch + one notice per day.

export function getProcessosUpdateCacheFile() {
  return join(getStateHome(), PROCESSOS_UPDATE_CACHE_FILE);
}

export function readProcessosUpdateCache() {
  try {
    return JSON.parse(readFileSync(getProcessosUpdateCacheFile(), 'utf8'));
  } catch {
    return {};
  }
}

export function writeProcessosUpdateCache(obj) {
  try {
    mkdirSync(getStateHome(), { recursive: true });
    writeFileSync(getProcessosUpdateCacheFile(), JSON.stringify(obj));
  } catch {
    /* best-effort */
  }
}

/**
 * The installed ProcessOS version: the recorded version of an auto-downloaded
 * binary, else `processos --version` against the resolved binary. Null when no
 * binary is present or it can't report a version.
 */
export function getInstalledProcessosVersion(req) {
  const meta = readProcessosBinaryMeta();
  if (meta.version) return String(meta.version);
  let binary = null;
  try {
    binary = findConfiguredProcessosBinary(req);
  } catch {
    binary = null;
  }
  return binaryVersion(binary);
}

/**
 * Refresh the cached latest ProcessOS version in a detached background process
 * (fetches version.json), so the current command never waits on the network.
 */
export function spawnProcessosVersionRefresh(metaUrl, cacheFile) {
  const script =
    'const{readFileSync,writeFileSync}=require("fs");' +
    `let prev={};try{prev=JSON.parse(readFileSync(${JSON.stringify(cacheFile)},"utf8"))}catch{}` +
    'const out=Object.assign({},prev,{lastCheck:Date.now()});' +
    'const ac=new AbortController();const t=setTimeout(()=>ac.abort(),5000);' +
    `fetch(${JSON.stringify(metaUrl)},{redirect:"follow",signal:ac.signal})` +
    '.then(r=>r.ok?r.json():null).then(j=>{clearTimeout(t);' +
    'if(j&&j.version){out.latest=String(j.version);out.commit=j.commit||null}' +
    `try{writeFileSync(${JSON.stringify(cacheFile)},JSON.stringify(out))}catch{}})` +
    `.catch(()=>{try{writeFileSync(${JSON.stringify(cacheFile)},JSON.stringify(out))}catch{}});`;
  try {
    const child = spawn(process.execPath, ['-e', script], { detached: true, stdio: 'ignore' });
    child.unref();
  } catch {
    /* skip this cycle */
  }
}

export function printProcessosUpdateNotice(current, latest) {
  const lines = [
    '',
    `╭─ ProcessOS update available: v${current ?? '?'} → v${latest}`,
    '│  A newer ProcessOS build is published.',
    '│  Get it:  c8ctl processos stop && c8ctl processos start',
    '│           (a configured binary updates itself; a downloaded one re-fetches)',
    '╰─ Pin a specific build instead with: c8ctl processos set bin <path>',
    '',
  ];
  for (const l of lines) console.error(l);
}

/**
 * Best-effort, non-blocking ProcessOS update check. Triggers a background
 * version.json fetch when the cache is stale and prints a notice (at most once
 * per day) when the published version is newer than the installed one. Only
 * meaningful when a download URL is configured (the closed-beta channel).
 */
export function maybeNotifyProcessosUpdate(req) {
  try {
    if (updateNotifierDisabled()) return;
    const dlUrl = getProcessosDownloadUrl();
    if (!dlUrl) return; // no published channel to compare against
    const current = getInstalledProcessosVersion(req);
    if (!current) return;

    const cacheFile = getProcessosUpdateCacheFile();
    const cache = readProcessosUpdateCache();
    const now = Date.now();

    if (!cache.lastCheck || now - cache.lastCheck > UPDATE_CHECK_TTL_MS) {
      try {
        mkdirSync(getStateHome(), { recursive: true });
      } catch {
        /* ignore */
      }
      spawnProcessosVersionRefresh(processosVersionMetaUrl(dlUrl), cacheFile);
    }

    const latest = cache.latest;
    if (!latest || compareSemver(current, latest) >= 0) return;
    if (cache.lastNotified && now - cache.lastNotified <= UPDATE_NOTIFY_TTL_MS) return;

    printProcessosUpdateNotice(current, latest);
    writeProcessosUpdateCache({ ...cache, lastNotified: now });
  } catch {
    /* never break a command over the notifier */
  }
}

/** Probe ProcessOS's GET /health endpoint for reachability. */
export async function probeProcessosHealthy(url) {
  return probePath(url, '/health');
}

export async function waitForProcessosHealthy(url, timeoutMs = READINESS_TIMEOUT_MS) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await probeProcessosHealthy(url)) return true;
    await new Promise((r) => setTimeout(r, READINESS_POLL_MS));
  }
  return false;
}

export async function startProcessos(req) {
  const logger = getLogger();

  const existing = readProcessosState();
  if (existing && isPidAlive(existing.pid)) {
    if (!req.force) {
      logger.error(
        `ProcessOS is already running (pid ${existing.pid}) at ${existing.url}. ` +
          `Use --force to restart, or "c8ctl processos stop".`,
      );
      process.exit(1);
    }
    await stopProcessos({});
  }

  const binary = await resolveProcessosBinary(req);
  const port = getProcessosPort(req);
  const url = `http://127.0.0.1:${port}`;
  const nanoUrl = req.nanoUrl || getProcessosNanoUrl();
  const dataDir = getProcessosDataDir();

  // Pre-flight: refuse if something is already serving this port.
  if (await probeProcessosHealthy(url)) {
    logger.error(`Port ${port} is already serving a ProcessOS health endpoint. Choose another --port.`);
    process.exit(1);
  }

  mkdirSync(dataDir, { recursive: true });
  mkdirSync(getLogDir(), { recursive: true });

  if (!(await probeHealthy(nanoUrl))) {
    logger.warn(
      `Target Nano BPM at ${nanoUrl} is not reachable — ProcessOS will start but cannot analyse ` +
        `an engine until one is up (set with "c8ctl processos set nano-url <url>").`,
    );
  }

  const cfg = readProcessosConfig();
  const env = {
    ...process.env,
    // Generic passthrough first so typed settings below always win.
    ...(cfg.env && typeof cfg.env === 'object' ? cfg.env : {}),
    PROCESSOS_PORT: String(port),
    NANO_BASE_URL: nanoUrl,
    PROCESSOS_DATA_DIR: dataDir,
  };

  // ProcessOS runs its own internal "pilot" Nano engine, which it spawns as a
  // child process from a console-enabled gateway binary in PROCESSOS_NANO_BIN.
  // The plugin already knows where the nano binary lives, so auto-wire it.
  // Spawning the pilot engine is the DEFAULT; resolve the binary best-effort.
  let nanoBin;
  let resolvedPilot;
  try {
    resolvedPilot = resolveBinary({});
    nanoBin = resolvedPilot.path;
  } catch {
    nanoBin = undefined;
  }
  if (nanoBin && !env.PROCESSOS_NANO_BIN) {
    env.PROCESSOS_NANO_BIN = nanoBin;
  }
  // Stamp launcher-identity + provenance markers so the pilot nano gateway
  // (spawned by ProcessOS from this env) can offer/suppress console self-update
  // the same way a directly-launched `nano start` node does.
  Object.assign(env, launcherEnvMarkers(resolvedPilot));

  // Decide whether to spawn the pilot engine. Precedence:
  //   --no-spawn-nano flag            -> off (explicit)
  //   --spawn-nano flag               -> on  (explicit; hard-fail if no binary)
  //   PROCESSOS_SPAWN_NANO env/config -> honor it (explicit)
  //   otherwise                       -> on by default (soft; fall back to URL
  //                                      mode with a warning if no binary)
  let spawnNano;
  if (req.noSpawnNano) {
    spawnNano = false;
  } else if (req.spawnNano) {
    if (!env.PROCESSOS_NANO_BIN) findBinary({}); // surface the resolver's guidance
    spawnNano = true;
  } else if (env.PROCESSOS_SPAWN_NANO !== undefined && env.PROCESSOS_SPAWN_NANO !== '') {
    spawnNano = ['1', 'true', 'yes', 'on'].includes(String(env.PROCESSOS_SPAWN_NANO).toLowerCase());
    if (spawnNano && !env.PROCESSOS_NANO_BIN) findBinary({});
  } else if (env.PROCESSOS_NANO_BIN) {
    spawnNano = true; // default
  } else {
    spawnNano = false; // default intent, but no nano binary available
    logger.warn(
      'No nano binary found, so ProcessOS will not spawn its own pilot engine; it will use the ' +
        `target engine (${nanoUrl}) for its pilot instead. Point the plugin at a nano binary ` +
        '("c8ctl nano set bin <path>") to enable a dedicated pilot engine.',
    );
  }
  env.PROCESSOS_SPAWN_NANO = spawnNano ? 'true' : 'false';

  logger.info('Starting ProcessOS...');
  logger.info(`Binary:   ${binary}`);
  logger.info(`Target:   ${nanoUrl}`);
  if (spawnNano) {
    logger.info(`Own Nano: spawning pilot engine from ${env.PROCESSOS_NANO_BIN}`);
  }

  const logFile = getProcessosLogFile();
  const out = openSync(logFile, 'a');
  const child = spawn(binary, [], { env, stdio: ['ignore', out, out], detached: true });
  child.unref();

  if (typeof child.pid !== 'number') {
    logger.error('Failed to spawn ProcessOS.');
    process.exit(1);
  }

  const state = {
    pid: child.pid,
    port,
    url,
    binary,
    dataDir,
    logFile,
    nanoUrl,
    spawnNano,
    nanoBin: spawnNano ? env.PROCESSOS_NANO_BIN : undefined,
    startedAt: new Date().toISOString(),
  };
  writeProcessosState(state);

  logger.info(`  pid ${child.pid} — waiting for ${url}/health ...`);
  const r = await waitForStartup({
    probe: () => probeProcessosHealthy(url),
    isAlive: () => isPidAlive(child.pid),
    timeoutMs: resolveStartTimeoutMs(req?.startTimeout),
    pollMs: READINESS_POLL_MS,
    onProgress: (ms) => logger.info(`  still starting (${formatElapsed(ms)} elapsed — log: ${logFile})`),
  });
  if (r.status === 'exited') {
    logger.error(`ProcessOS (pid ${child.pid}) exited during startup. Inspect logs with "c8ctl processos logs".`);
    process.exit(1);
  }
  if (r.status === 'timeout') {
    for (const line of stillStartingLines({ what: 'ProcessOS', pid: child.pid, logFile, elapsedMs: r.elapsedMs, statusCmd: 'c8ctl processos status' })) logger.warn(line);
    process.exit(1);
  }

  printProcessosSummary(state);
}

export async function stopProcessos(req) {
  const logger = getLogger();
  const state = readProcessosState();

  if (!state) {
    logger.warn('No ProcessOS instance state found — nothing to stop.');
    return;
  }
  if (!isPidAlive(state.pid)) {
    logger.warn('ProcessOS is not running (stale state). Cleaning up.');
    clearProcessosState();
    return;
  }

  logger.info(`Stopping ProcessOS (pid ${state.pid})...`);
  try {
    process.kill(state.pid, 'SIGTERM');
  } catch {
    /* already gone */
  }

  const deadline = Date.now() + STOP_GRACE_MS;
  while (Date.now() < deadline) {
    if (!isPidAlive(state.pid)) break;
    await new Promise((r) => setTimeout(r, 200));
  }

  if (isPidAlive(state.pid)) {
    logger.warn(`  ProcessOS (pid ${state.pid}) did not exit gracefully — sending SIGKILL.`);
    try {
      process.kill(state.pid, 'SIGKILL');
    } catch {
      /* ignore */
    }
  }

  clearProcessosState();
  logger.info('ProcessOS stopped.');
}

export async function statusProcessos() {
  const state = readProcessosState();
  if (!state) {
    console.log('ProcessOS: not running (no managed instance).');
    console.log('  Start one with: c8ctl processos start');
    return;
  }

  const alive = isPidAlive(state.pid);
  const healthy = alive ? await probeProcessosHealthy(state.url) : false;
  // Prefer the actual running binary's reported version; fall back to the
  // recorded download metadata if the binary can't be probed.
  const version = binaryVersion(state.binary) ?? getInstalledProcessosVersion() ?? 'unknown';

  console.log('ProcessOS status:');
  console.log('');
  console.log(`  pid:       ${state.pid} ${alive ? '(alive)' : '(dead — stale state)'}`);
  console.log(`  version:   ${version}`);
  console.log(`  url:       ${state.url}`);
  console.log(`  health:    ${healthy ? 'ok' : 'unreachable'}  (${state.url}/health)`);
  console.log(`  target:    ${state.nanoUrl}`);
  console.log(`  data dir:  ${state.dataDir}`);
  console.log(`  binary:    ${state.binary}`);
  if (state.spawnNano) {
    console.log(`  own nano:  spawned from ${state.nanoBin}`);
  }
  console.log(`  started:   ${state.startedAt}`);
  if (!alive) {
    console.log('');
    console.log('  The recorded process is gone. Run "c8ctl processos start" to start a fresh instance.');
  }
}

export function logsProcessos(req) {
  const logger = getLogger();
  const file = getProcessosLogFile();
  if (!existsSync(file)) {
    logger.warn(`No ProcessOS log file found at ${file}`);
    return;
  }
  const tailArgs = req.follow ? ['-n', '+1', '-F', file] : ['-n', '200', file];
  const proc = spawn('tail', tailArgs, { stdio: ['ignore', 'inherit', 'inherit'] });
  proc.on('error', (err) => {
    logger.error(`Failed to read logs: ${err.message}`);
    logger.info(`Log file: ${file}`);
  });
}

export function printProcessosSummary(state) {
  console.log('');
  console.log(`ProcessOS is up (pid ${state.pid}).`);
  console.log('');
  console.log(`  Start here   ${state.url}/          (landing)`);
  console.log(`  Cockpit      ${state.url}/cockpit`);
  console.log(`  Health       ${state.url}/health`);
  console.log(`  Target Nano  ${state.nanoUrl}`);
  console.log('');
  console.log('  Inspect with: c8ctl processos status');
  console.log('  Stop with:    c8ctl processos stop');
  console.log('');
}

export const PROCESSOS_SET_FIELDS = {
  bin: 'binary',
  binary: 'binary',
  port: 'port',
  'nano-url': 'nanoUrl',
  nanourl: 'nanoUrl',
  'download-url': 'downloadUrl',
  downloadurl: 'downloadUrl',
  'data-dir': 'dataDir',
  datadir: 'dataDir',
  env: 'env',
};

export function printProcessosSetUsage() {
  const logger = getLogger();
  logger.info('Usage: c8ctl processos set <field> <value>');
  logger.info('  bin <path>          Path to the downloaded ProcessOS binary');
  logger.info('  download-url <url>  Closed-beta binary download URL (enables ProcessOS)');
  logger.info('  port <n>            Listen port (default 8090)');
  logger.info('  nano-url <url>      Target Nano BPM engine URL (default http://localhost:8080)');
  logger.info('  data-dir <path>     ProcessOS data directory');
  logger.info('  env KEY=VALUE       Set a passthrough env var (e.g. PROCESSOS_LLM_MODEL); KEY= unsets it');
}

export function setProcessosConfig(req) {
  const logger = getLogger();
  const rawField = req.positional[0];
  if (!rawField) {
    printProcessosSetUsage();
    process.exit(1);
  }
  const field = PROCESSOS_SET_FIELDS[String(rawField).toLowerCase()];
  if (!field) {
    logger.error(`Unknown ProcessOS setting "${rawField}".`);
    printProcessosSetUsage();
    process.exit(1);
  }

  const cfg = readProcessosConfig();

  if (field === 'env') {
    const arg = req.positional[1];
    if (!arg || !arg.includes('=')) {
      logger.error('Usage: c8ctl processos set env KEY=VALUE  (use "KEY=" to unset)');
      process.exit(1);
    }
    const idx = arg.indexOf('=');
    const key = arg.slice(0, idx);
    const val = arg.slice(idx + 1);
    if (!key) {
      logger.error('Missing env var name. Usage: c8ctl processos set env KEY=VALUE');
      process.exit(1);
    }
    cfg.env = cfg.env && typeof cfg.env === 'object' ? cfg.env : {};
    if (val === '') {
      delete cfg.env[key];
      logger.info(`Unset env ${key}`);
    } else {
      cfg.env[key] = val;
      logger.info(`Set env ${key}=${val}`);
    }
  } else if (field === 'binary') {
    const val = req.positional[1];
    if (!val) {
      logger.error('Usage: c8ctl processos set bin <path>');
      process.exit(1);
    }
    const abs = toAbsPath(val);
    if (!existsSync(abs)) {
      logger.error(`Binary not found at ${abs}`);
      process.exit(1);
    }
    cfg.binary = abs;
    logger.info(`Set binary = ${abs}`);
  } else if (field === 'port') {
    const n = Number.parseInt(String(req.positional[1]), 10);
    if (!Number.isFinite(n) || n <= 0) {
      logger.error('Usage: c8ctl processos set port <n>');
      process.exit(1);
    }
    cfg.port = n;
    logger.info(`Set port = ${n}`);
  } else if (field === 'nanoUrl') {
    const val = req.positional[1];
    if (!val) {
      logger.error('Usage: c8ctl processos set nano-url <url>');
      process.exit(1);
    }
    cfg.nanoUrl = val;
    logger.info(`Set nano-url = ${val}`);
  } else if (field === 'downloadUrl') {
    const val = req.positional[1];
    if (val === undefined || val === '') {
      // Allow clearing with an empty value: c8ctl processos set download-url ""
      delete cfg.downloadUrl;
      logger.info('Cleared download-url');
    } else {
      cfg.downloadUrl = String(val).trim();
      logger.info(`Set download-url = ${cfg.downloadUrl}`);
    }
  } else if (field === 'dataDir') {
    const val = req.positional[1];
    if (!val) {
      logger.error('Usage: c8ctl processos set data-dir <path>');
      process.exit(1);
    }
    cfg.dataDir = toAbsPath(val);
    logger.info(`Set data-dir = ${cfg.dataDir}`);
  }

  writeProcessosConfig(cfg);
}

export function showProcessosConfig() {
  const cfg = readProcessosConfig();
  const nanoUrl = cfg.nanoUrl || process.env.NANO_BASE_URL || DEFAULT_NANO_URL;
  console.log('ProcessOS configuration:');
  console.log('');
  console.log(`  binary     ${cfg.binary || '(not set — "processos set bin <path>", $PROCESSOS_BINARY, or repo build)'}`);
  console.log(`  port       ${Number.isFinite(cfg.port) ? cfg.port : PROCESSOS_DEFAULT_PORT}${Number.isFinite(cfg.port) ? '' : '  (default)'}`);
  console.log(`  nano-url   ${nanoUrl}${cfg.nanoUrl ? '' : '  (default)'}`);
  console.log(`  data dir   ${getProcessosDataDir()}${cfg.dataDir ? '' : '  (default)'}`);
  const env = cfg.env && typeof cfg.env === 'object' ? cfg.env : {};
  const keys = Object.keys(env);
  if (keys.length > 0) {
    console.log('');
    console.log('  env (passthrough):');
    for (const k of keys.sort()) {
      console.log(`    ${k}=${env[k]}`);
    }
  }
  console.log('');
  console.log('  closed-beta channel:');
  const dlUrl = getProcessosDownloadUrl();
  const dlSource = process.env.PROCESSOS_DOWNLOAD_URL && String(process.env.PROCESSOS_DOWNLOAD_URL).trim()
    ? '  (from $PROCESSOS_DOWNLOAD_URL)'
    : cfg.downloadUrl
      ? '  (from "processos set download-url")'
      : '';
  console.log(`    download url   ${dlUrl ? dlUrl + dlSource : '(not set — ProcessOS is a closed beta; "c8ctl processos set download-url <url>" to enable)'}`);
  const cached = getProcessosCachedBinaryPath();
  const meta = readProcessosBinaryMeta();
  console.log(`    cached binary  ${existsSync(cached) ? cached : '(none — downloaded on first "processos start")'}`);
  if (meta.version || meta.commit) {
    console.log(`    version        ${meta.version || '?'}${meta.commit ? ` (${String(meta.commit).slice(0, 8)})` : ''}${meta.downloaded ? `  downloaded ${meta.downloaded}` : ''}`);
  }
  console.log('');
  console.log(`  state file ${getProcessosStateFile()}`);
  console.log(`  log file   ${getProcessosLogFile()}`);
  console.log('');
  console.log('  Change with: c8ctl processos set bin <path> | set download-url <url> | set port <n> | set nano-url <url> | set data-dir <path> | set env KEY=VALUE');
}

export function printProcessosUsage() {
  console.log('Manage a local ProcessOS instance (optimization-plane server for Nano BPM).');
  console.log('');
  console.log('Usage:');
  console.log('  c8ctl processos start [--port <n>] [--nano-url <url>] [--binary <path>] [--no-spawn-nano] [--force]');
  console.log('  c8ctl processos status');
  console.log('  c8ctl processos stop');
  console.log('  c8ctl processos restart [...]');
  console.log('  c8ctl processos logs [--follow]');
  console.log('  c8ctl processos set bin <path> | download-url <url> | port <n> | nano-url <url> | data-dir <path> | env KEY=VALUE');
  console.log('  c8ctl processos config');
  console.log('');
  console.log('ProcessOS is a closed beta. Enable it with the download URL you were given:');
  console.log('  c8ctl processos set download-url <url>   # plugin downloads + runs the matching binary');
  console.log('or point the plugin at a binary you already have: "c8ctl processos set bin <path>".');
  console.log('By default ProcessOS spawns its own internal pilot Nano engine (the plugin auto-wires the nano');
  console.log('binary into PROCESSOS_NANO_BIN). Use --no-spawn-nano to instead use the --nano-url engine for');
  console.log('the pilot too. If no nano binary is available, it falls back to --no-spawn-nano automatically.');
}

export function parseProcessosRequest(args, flags) {
  const subcommand = args[0];
  const positional = args.slice(1).filter((a) => !String(a).startsWith('-'));
  const portRaw = flags?.port;
  const port =
    portRaw === undefined || portRaw === null || portRaw === ''
      ? undefined
      : Number.parseInt(String(portRaw), 10);
  return {
    subcommand,
    positional,
    port: Number.isFinite(port) ? port : undefined,
    nanoUrl: flags?.['nano-url'] || flags?.nanoUrl,
    binary: flags?.binary,
    spawnNano: Boolean(flags?.['spawn-nano'] || flags?.spawnNano),
    noSpawnNano: Boolean(flags?.['no-spawn-nano'] || flags?.noSpawnNano),
    follow: Boolean(flags?.follow),
    force: Boolean(flags?.force),
    startTimeout: flags?.['start-timeout'] ?? flags?.startTimeout,
  };
}
