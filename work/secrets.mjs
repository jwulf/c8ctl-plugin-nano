// Secret resolvers, missing-secret messages and provisioning-failure reporting. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { existsSync, readFileSync } from 'node:fs';
import { expandHome, getLogger } from '../lib/paths.mjs';
import { defaultSecretsFilePath, parseSecretsFileContent, readSecretsFile } from '../lib/secrets-file.mjs';
import { isOutcomeUnknown } from '../lib/outcome-unknown.mjs';
import { GH_AUTH_TOKEN_UNSET, ghAuthLastReadFailure, ghAuthTokenCache } from './gh-auth.mjs';

// Memoize a resolver for ONE job activation: every name is read at most once,
// so all consumers within the job see one consistent credential snapshot.
// A fresh wrapper per job keeps rotation effective between jobs.
export function snapshotSecretResolver(resolver) {
  if (!resolver || typeof resolver.resolve !== 'function') return resolver;
  const cache = new Map();
  const snap = Object.create(resolver);
  // #470 review: capture the secrets files AT activation, so a credential rotated or
  // removed before spawn is still collected for value-scrubbing an alias of it.
  snap.fileSnapshot = readSecretsFileMaps(resolver.filePath);
  snap.resolve = (name) => {
    if (!cache.has(name)) cache.set(name, resolver.resolve(name));
    return cache.get(name);
  };
  return snap;
}

// File-based secret resolver (issue #266): reads secrets from a `chmod 600`
// dotenv or JSON file on disk (freshly read per resolve so rotated secrets are
// picked up immediately without restarting workers).
export function createFileSecretResolver(filePath, { logger = null } = {}) {
  const resolvedPath = expandHome(filePath || defaultSecretsFilePath());
  let warnedInsecure = false;
  let warnedParse = false;
  return {
    kind: `file:${resolvedPath}`,
    filePath: resolvedPath,
    resolve(name) {
      const { secrets, error, insecureMode } = readSecretsFile(resolvedPath);
      if (insecureMode && !warnedInsecure) {
        warnedInsecure = true;
        logger?.warn?.(`Secrets file ${resolvedPath} is readable by group/other — run \`chmod 600 "${resolvedPath}"\`.`);
      }
      if (error && !warnedParse) {
        warnedParse = true;
        logger?.warn?.(`Failed to read secrets file ${resolvedPath}: ${error}`);
      }
      const v = secrets[name];
      return v == null || v === '' ? undefined : v;
    },
  };
}

// Host secret resolver: checks `process.env[name]` first, then falls back to
// the durable operator secrets file (`<stateHome>/secrets.env`, issue #266)
// when present — so headless launchd/systemd workers resolve secrets without
// hand-editing the plist or relying on the macOS gh keyring. The fallback goes
// through the FILE resolver so a group/world-readable secrets file (or an
// unreadable one) surfaces the same once-only warning instead of being
// silently consumed; an explicit process.env value still wins and never
// touches the file.
export function createHostSecretResolver({ logger = null } = {}) {
  const fileFallback = createFileSecretResolver(defaultSecretsFilePath(), { logger });
  return {
    kind: 'host',
    filePath: fileFallback.filePath,
    resolve(name) {
      const v = process.env[name];
      if (v != null && v !== '') return v;
      return fileFallback.resolve(name);
    },
  };
}

export function makeSecretResolver(kind, { logger = null } = {}) {
  const raw = (kind || 'host').trim();
  const lower = raw.toLowerCase();
  if (lower === 'host' || lower === '') return createHostSecretResolver({ logger });
  if (lower === 'file') return createFileSecretResolver(defaultSecretsFilePath(), { logger });
  if (lower.startsWith('file:')) {
    const target = raw.slice(5).trim();
    if (!target) return null;
    return createFileSecretResolver(target, { logger });
  }
  return null; // unknown → caller reports a clear error
}

// Build an actionable missing-secret diagnostic message (issue #266). When
// GITHUB_TOKEN is missing, explains why (env empty, secrets file absent/missing
// key, and gh CLI keyring unavailable/expired) and gives a one-line fix.
export function formatMissingSecretsMessage(missing, resolver, { ghAuthReason = null } = {}) {
  const base = `missing secret(s): ${missing.join(', ')} (resolver: ${resolver.kind})`;
  if (!missing.includes('GITHUB_TOKEN')) return base;
  const secretsPath = resolver.filePath || defaultSecretsFilePath();
  const fileExists = existsSync(secretsPath);
  const envEmpty = !process.env.GITHUB_TOKEN;
  const causes = [];
  if (resolver.kind === 'host' && envEmpty) causes.push('GITHUB_TOKEN env unset');
  causes.push(fileExists ? `${secretsPath} has no GITHUB_TOKEN` : `${secretsPath} not found`);
  causes.push(ghAuthReason || ghAuthLastReadFailure || 'gh auth token returned no token');
  // Issue #475: the fix comes before the causes (which may carry a PATH summary)
  // so downstream truncation never hides the remediation.
  return sanitizeJobErrorMessage(`${base}. Fix: run gh auth login as the worker's user (and make sure gh is on the supervisor's PATH: re-run c8ctl nano supervisor install from a login shell), or c8ctl nano supervisor secret set GITHUB_TOKEN, or put GITHUB_TOKEN=YOUR_PAT in ${secretsPath} (chmod 600). Causes: ${causes.join('; ')}.`);
}

// Issue #467: the synchronous pre-activation counterpart of checkWorkerSecrets —
// resolver (env/secrets file) plus the CACHED gh token only (never a gh spawn on
// the activation path). Returns the missing names.
export function quickCheckWorkerSecrets(resolver, names, { cachedGhToken = () => (ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache?.token || null), strict = new Set() } = {}) {
  const missing = [];
  for (const name of names) {
    if (resolver.resolve(name) !== undefined) continue;
    if (name === 'GITHUB_TOKEN' && !strict.has(name) && cachedGhToken()) continue;
    missing.push(name);
  }
  return missing;
}

// Issue #467: engine errorMessages must be short plain text — no angle brackets
// (a `<pat>` placeholder was observed alongside a rejected failJob) and bounded.
export const JOB_ERROR_MESSAGE_MAX = 500;
export function sanitizeJobErrorMessage(msg, max = JOB_ERROR_MESSAGE_MAX) {
  let s = String(msg ?? '').replace(/[<>]/g, '').replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, ' ');
  if (s.length > max) s = `${s.slice(0, Math.max(0, max - 1))}…`;
  return s;
}

// Issue #467: settle a provisioning failure so it is never silent. Sends a
// sanitized/bounded message; if the engine REJECTS that failJob, logs an error
// and retries once with a minimal fallback message (same retries — a yield), and
// if that is rejected too, logs an error naming the job as stuck until timeout.
/**
 * @param {any} settleJob
 * @param {Record<string, any>} [opts1]
 * @param {Record<string, any>} [opts2]
 */
export async function failProvisioningJob(settleJob, { errorMessage, retries, retryBackOff } = {}, { logger = getLogger(), label = 'job', signal } = {}) {
  const opts = { errorMessage: sanitizeJobErrorMessage(errorMessage), retries };
  if (retryBackOff != null) opts.retryBackOff = retryBackOff;
  try {
    return await settleJob.fail(opts);
  } catch (err) {
    // An activation aborted (stop --force) while the first failJob was pending
    // must NOT submit the fallback: its decremented retries could incident a
    // last-retry job instead of leaving it for the stop path's yield.
    if (signal?.aborted) {
      logger.error(`${label}: failJob rejected (${sanitizeJobErrorMessage(err?.message || err, 300)}) after the activation was aborted — not retrying`);
      return undefined;
    }
    // #548: an outcome-unknown rejection may already have applied — a second fail could
    // double-decrement retries; the engine re-delivers if it did not apply.
    if (isOutcomeUnknown(err)) {
      logger.error(`${label}: failJob outcome unknown (${sanitizeJobErrorMessage(err?.message || err, 300)}) — not retrying (the engine re-delivers if it did not apply)`);
      return undefined;
    }
    logger.error(`${label}: failJob rejected (${sanitizeJobErrorMessage(err?.message || err, 300)}) — retrying with a minimal message`);
    try {
      const fb = { errorMessage: 'provisioning failed (see worker log)', retries };
      if (retryBackOff != null) fb.retryBackOff = retryBackOff;
      return await settleJob.fail(fb);
    } catch (err2) {
      logger.error(`${label}: fallback failJob rejected too (${sanitizeJobErrorMessage(err2?.message || err2, 300)}) — the job stays activated until its timeout`);
      return undefined;
    }
  }
}

// Resolve the names a job needs (setup.secretRefs, plus the repo/PR credential
// when allowPr). Returns resolved values + a list of names that were missing so
// the caller can fail the job with a clear provisioning error. ASYNC: the
// gh-cache-miss force-refresh awaits a spawned (non-blocking) gh read, so the
// caller must `await` this (the workAgent job runner already is async).
// #470: every value a stripped credential name can carry into a harness — the
// worker env, the job's resolved secrets, the repo token and the durable
// secrets file — so the harness env can be scrubbed and sentinel-checked by VALUE.
// `secretsFile` may be a string or a list: the default file is ALWAYS read, plus the
// active resolver's custom `file:<path>` (#470 review), so an alias in either is caught.
export function readSecretsFileMaps(secretsFile = null) {
  const files = [...new Set([defaultSecretsFilePath(), ...(Array.isArray(secretsFile) ? secretsFile : [secretsFile])].filter((f) => typeof f === 'string' && f))];
  return files.map((f) => { try { return existsSync(f) ? parseSecretsFileContent(readFileSync(f, 'utf8')) : {}; } catch { return {}; } });
}
