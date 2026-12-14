// Worker and per-job secret resolution (issues #266, #467). Moved from c8ctl-plugin.js.

import { readSecretsFileMaps } from './secrets.mjs';
import { ghAuthLastReadFailure, primedGhAuthTokenValue } from './gh-auth.mjs';
import { ghCredentialEnvName, normalizeAuthRef } from './git-identity.mjs';
import { ghAuthTokenFromCli, githubCloneTokenWithSource, refreshGhAuthTokenAsync } from './gh-token.mjs';

// Issue #467: resolve the secrets a worker needs BEFORE leasing. GITHUB_TOKEN
// falls back to `gh auth token` (a forced async read — off the job path) like
// resolveJobSecrets. Returns { missing, reason } with a plain-words reason.
// `strict` (a Set) names secrets a job needs from env/secrets file ONLY (an
// explicit secretRef / authRef): they never take the gh fallback (#467 review).
export async function checkWorkerSecrets(resolver, names, { refreshGh = () => refreshGhAuthTokenAsync({ force: true }), strict = new Set() } = {}) {
  const missing = [];
  let reason = '';
  for (const name of names) {
    if (resolver.resolve(name) !== undefined) continue;
    if (name === 'GITHUB_TOKEN' && !strict.has(name)) {
      let tok = null;
      try { tok = (await refreshGh())?.token || null; } catch { tok = null; }
      if (tok) continue;
      reason = ghAuthLastReadFailure || 'gh auth token returned no token';
    }
    missing.push(name);
  }
  return { missing, reason };
}


// Force a fresh `gh auth token` read, bypassing the TTL cache, and
// return the token (or null). Injectable into resolveJobSecrets so a default
// github gh-cache MISS re-reads at job-resolve time — catching a `gh auth login`
// the worker-lifetime refresh timer has not re-primed yet — instead of trusting
// provisionRepo's (non-universal) auth-failure recovery (Copilot review on #294).
// ASYNC (spawn, never spawnSync): resolveJobSecrets runs on the activated-job
// path after recordJobStart, so a SYNCHRONOUS `gh auth token` + scopes probe
// here would block the shared event loop (and the lock-extension heartbeat) for
// up to ~15s — the very hot-path stall the async refresh exists to prevent
// (Copilot review on #294). refreshGhAuthTokenAsync also defers to any refresh
// already in flight instead of starting a second concurrent read.
export async function defaultForceRefreshGhAuthToken() {
  const r = await refreshGhAuthTokenAsync({ force: true });
  return (r && r.token) || null;
}


// `fileSnapshot` (#470 review): file maps captured at activation (snapshotSecretResolver),
// unioned with a fresh read so a rotation between activation and spawn can't drop a value.
export function credentialValuesFor(names, { resolved = {}, repoToken = null, env = process.env, secretsFile = null, fileSnapshot = [], extraValues = [] } = {}) {
  const out = new Set();
  // #470 review: activation-time values (pre-rotation cache/resolved/repo token) are
  // unioned in so a mid-setup rotation A→B can't drop A from scrubbing.
  for (const v of Array.isArray(extraValues) ? extraValues : []) if (typeof v === 'string' && v) out.add(v);
  const fileMaps = [...(Array.isArray(fileSnapshot) ? fileSnapshot : []), ...readSecretsFileMaps(secretsFile)];
  for (const n of names) for (const src of [env, resolved, ...fileMaps]) { const v = src?.[n]; if (typeof v === 'string' && v) out.add(v); }
  if (typeof repoToken === 'string' && repoToken) out.add(repoToken);
  // #470 review: the worker already knows the primed `gh auth token` cache value even
  // when this job has no repo token (repo-less / decide jobs) — include it, read-only
  // (never triggers a refresh), so an alias carrying it is still scrubbed.
  const cached = primedGhAuthTokenValue();
  if (cached) out.add(cached);
  return [...out];
}

export async function resolveJobSecrets(resolver, envelope, { ghAuthToken = ghAuthTokenFromCli, forceRefreshGhAuthToken = defaultForceRefreshGhAuthToken } = {}) {
  const names = new Set();
  for (const n of envelope.setup?.secretRefs || []) if (n) names.add(n);
  const resolved = {};
  const missing = [];
  // #467 review: names that were given the gh-CLI fallback (a DEFAULT github
  // credential). Every other missing name is STRICT (env/secrets file only).
  const ghFallback = [];
  for (const name of names) {
    const v = resolver.resolve(name);
    if (v === undefined) missing.push(name);
    else resolved[name] = v;
  }
  // The github clone/push credential is resolved with a gh-CLI fallback so a
  // default GITHUB_TOKEN isn't reported "missing" merely because it isn't in the
  // env when `gh auth login` provides it. A default github credential whose gh
  // cache is a MISS is force-re-read here (bypassing the TTL cache); it is
  // reported missing only when that forced read ALSO finds no token. A custom
  // authRef stays strict.
  if (envelope.task?.allowPr) {
    const provider = envelope.repository?.provider || 'github';
    const authRef = envelope.repository?.authRef;
    const ref = normalizeAuthRef(authRef);
    if (ref.kind === 'invalid') {
      // A present-but-blank authRef is a misconfiguration: surface it as missing
      // so provisioning sheds rather than silently borrowing the default/gh token.
      if (!missing.includes('repository.authRef')) missing.push('repository.authRef');
    } else {
      const ghAuthRef = ghCredentialEnvName({ provider, authRef });
      if (ghAuthRef) {
        names.add(ghAuthRef);
        const { token, source } = githubCloneTokenWithSource({ provider, authRef, secretResolver: resolver, ghAuthToken });
        const missingIdx = missing.indexOf(ghAuthRef);
        if (token) {
          resolved[ghAuthRef] = token;
          if (missingIdx !== -1) missing.splice(missingIdx, 1);
        } else if (source === 'gh-cache') {
          // A DEFAULT github credential whose gh-CLI cache is a MISS (null).
          // provisionRepo's null → fresh auth-failure recovery is NOT universal:
          // container jobs never call provisionRepo, and an anonymous clone of a
          // PUBLIC repo SUCCEEDS (no auth failure → no forced re-read), so the
          // harness would otherwise reach an `allowPr` job with GITHUB_TOKEN
          // ABSENT instead of failing early. FORCE a fresh `gh auth token` read
          // HERE (catching a `gh auth login` the worker-lifetime refresh timer
          // has not re-primed yet): populate + drop from `missing` only if a
          // token now exists; otherwise KEEP it missing so the job fails with a
          // clear provisioning error rather than silently handing the harness no
          // credential (Copilot review on #294). Priming the cache here also
          // feeds provisioning's own re-resolve the same fresh token. A
          // custom/invalid authRef reports source 'none' and still fails strict.
          ghFallback.push(ghAuthRef);
          const fresh = await forceRefreshGhAuthToken();
          if (fresh) {
            resolved[ghAuthRef] = fresh;
            if (missingIdx !== -1) missing.splice(missingIdx, 1);
          } else if (missingIdx === -1) {
            missing.push(ghAuthRef);
          }
        } else if (missingIdx === -1) {
          missing.push(ghAuthRef);
        }
      }
    }
  }
  return { resolved, missing, names: [...names], ghFallback };
}
