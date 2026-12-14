// Git auth-failure detection, committer identity and rotated GitHub credentials. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { spawnSync } from 'node:child_process';
import { brokerTokenStripNames } from '../gh-broker.mjs';

// Classify a git/gh failure as an AUTH (or auth-scope) failure — the cases where
// the cached credential, not the request, is the problem: a 401/403, git's
// credential prompts on an anonymous/rejected clone, or GitHub's OAuth-scope
// refusal ("refusing to allow an OAuth App to create or update workflow …
// without `workflow` scope" — the exact escalation from issue #293). Matched on
// the ALREADY-REDACTED detail string (gitErrorDetail/describeGitFailure output),
// so the token value is never inspected here. Deliberately conservative: a
// non-fast-forward reject, a missing repo (404) or a network timeout are NOT
// auth failures and must not trigger a token drop + retry.
export function isGitAuthFailure(detail) {
  const s = String(detail ?? '');
  if (!s) return false;
  return /HTTP\s*40[13]\b|\b40[13]\s*\((Unauthorized|Forbidden)\)|returned error:\s*40[13]\b|could not read (Username|Password)|Authentication failed|authentication required|Permission to .+ denied|refusing to allow an OAuth App|without .?workflow.? scope|Bad credentials|Resource not accessible by (integration|personal access token)/i.test(s);
}

// Read the operator's own git identity from their GLOBAL config, using the real
// host environment (process.env) rather than a job's sanitized gitEnv — so it
// resolves even on the anonymous clone path, where gitEnv points
// GIT_CONFIG_GLOBAL at /dev/null. Returns { name, email }, each possibly ''.
export function hostGitIdentity() {
  const read = (key) => {
    try {
      const r = spawnSync('git', ['config', '--global', '--get', key], { encoding: 'utf8', timeout: 5_000 });
      return r.status === 0 ? (r.stdout || '').trim() : '';
    } catch {
      return '';
    }
  };
  return { name: read('user.name'), email: read('user.email') };
}

// Fall back to the gh-authenticated GitHub user for a committer identity. Uses
// the account's public email, or the id+login noreply address when the email is
// private/unset. Returns { name, email }, each possibly ''.
export function ghUserIdentity() {
  try {
    const r = spawnSync('gh', ['api', 'user', '--jq', '[.name // "", .login // "", .email // "", (.id // "" | tostring)] | @tsv'],
      { encoding: 'utf8', timeout: 10_000,
        env: { ...process.env, GH_PROMPT_DISABLED: '1', GH_NO_UPDATE_NOTIFIER: '1' } });
    if (r.status !== 0) return { name: '', email: '' };
    const [name = '', login = '', email = '', id = ''] = (r.stdout || '').trim().split('\t');
    const resolvedName = name || login || '';
    const resolvedEmail = email || (id && login ? `${id}+${login}@users.noreply.github.com` : '');
    return { name: resolvedName, email: resolvedEmail };
  } catch {
    return { name: '', email: '' };
  }
}

// Reject a commit-author email that can't be attributed to a real account and
// can't receive mail — a `*@nano.local` (or other non-routable) placeholder
// injected by the launch environment. Such an address produces UNVERIFIED
// commits that look like a person but map to no GitHub user, so the harness must
// never stamp it onto a commit; it falls through to the next identity source
// instead. An EMPTY email is NOT a placeholder — it is an absent field handled
// by ordinary per-field fallthrough, so it does not invalidate its source.
// Matching is trim + case-insensitive.
export function isPlaceholderEmail(email) {
  const e = String(email || '').trim().toLowerCase();
  if (!e) return false; // absent — handled by per-field fallthrough, not a placeholder
  const at = e.lastIndexOf('@');
  if (at < 0) return true; // no domain at all — not a routable address
  const local = e.slice(0, at);
  const domain = e.slice(at + 1);
  // Malformed addresses missing a local part (`@example.com`) or a domain
  // (`user@`) can't be routed or attributed either — reject them too.
  if (!local || !domain) return true;
  // Non-routable mDNS/host-local TLDs and the loopback host: unattributable and
  // undeliverable, so never a legitimate commit author.
  return domain === 'localhost'
    || domain.endsWith('.local')
    || domain.endsWith('.internal');
}

// Coerce one identity source into a usable { name, email }. When the source's
// email is a non-routable placeholder we discard the WHOLE candidate (both
// fields) rather than just the email — otherwise a placeholder-derived name
// (e.g. `trial-merge`) would be stitched onto a borrowed email from a lower
// source, forging a Frankenstein author. An empty email is preserved as-is so
// ordinary per-field fill still works (e.g. git supplies a name, gh the email).
// Fields are trimmed so a whitespace-only/space-padded name or email behaves
// like "absent" (empty) rather than a truthy value that would block per-field
// fallthrough and get stamped as an invalid commit identity — this matches
// isPlaceholderEmail, which already normalizes via trim().
export function sanitizeIdentity(id) {
  const name = String((id && id.name) || '').trim();
  const email = String((id && id.email) || '').trim();
  if (isPlaceholderEmail(email)) return { name: '', email: '' };
  return { name, email };
}

// Resolve the committer identity the harness stamps onto the cloned workspace.
// Source precedence: explicit GIT_AUTHOR_* env → the operator's global git
// config → the gh-authenticated GitHub user → the `nano-agent` fallback.
// Precedence is per-field only for ABSENT fields (an empty name/email falls
// through to the next source); a source whose email is a non-routable
// placeholder is discarded WHOLE by sanitizeIdentity (name included), so in that
// case its name does not participate in per-field fill (see sanitizeIdentity).
// Preferring the operator's real identity means autonomous commits are authored
// by the human running the fleet (who has signed any CLA) rather than an
// anonymous bot that hasn't; the agent's own authorship is recorded as a PR
// comment (see postAgentAttribution) instead of forged onto the commit. Both the
// git-config and gh lookups are lazy and performed at most once each, and only
// when a higher-precedence source didn't already supply the field — so explicit
// GIT_AUTHOR_* env fully short-circuits them (no `git config`/`gh` spawns, hence
// no added latency or failure modes when the override is present).
// Every candidate source is passed through sanitizeIdentity, so a non-routable
// `*@nano.local` placeholder from ANY source (env, git-global) is discarded and
// falls through to the gh identity / marked bot fallback — never stamped onto a
// commit. `gitIdentity`/`ghIdentity` are injectable for testing.
export function resolveCommitterIdentity({ gitIdentity = hostGitIdentity, ghIdentity = ghUserIdentity } = {}) {
  const env = sanitizeIdentity({ name: process.env.GIT_AUTHOR_NAME || '', email: process.env.GIT_AUTHOR_EMAIL || '' });
  let g = null;
  const gitOnce = () => (g ??= sanitizeIdentity(gitIdentity() || {}));
  let gh = null;
  const ghOnce = () => (gh ??= sanitizeIdentity(ghIdentity() || {}));

  const name = env.name || gitOnce().name || ghOnce().name || 'nano-agent';
  const email = env.email || gitOnce().email || ghOnce().email || 'nano-agent@users.noreply.github.com';

  const source =
    (env.name || env.email) ? 'env'
      : (g && (g.name || g.email)) ? 'git-global'
        : (gh && (gh.name || gh.email)) ? 'gh'
          : 'fallback';
  return { name, email, source };
}

// Normalize a repository authRef into one of three intents. Trimming matters so
// a present-but-blank authRef ('' or whitespace) is treated as a misconfiguration
// rather than "absent": absence enables the default/gh fallback, but a blank
// custom ref must NOT silently borrow the operator's gh login.
//   { kind: 'default' }        no custom authRef configured (undefined/null)
//   { kind: 'custom', name }   a non-empty custom authRef (strict)
//   { kind: 'invalid' }        authRef present but blank (config error)
export function normalizeAuthRef(authRef) {
  if (authRef === undefined || authRef === null) return { kind: 'default' };
  const trimmed = String(authRef).trim();
  if (trimmed === '') return { kind: 'invalid' };
  return { kind: 'custom', name: trimmed };
}

export function activationSecretCredValues(resolved, envelope) {
  const names = brokerTokenStripNames({ brokerActive: true, authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }), env: {} });
  const out = [];
  for (const n of names) { const v = resolved?.[n]; if (typeof v === 'string' && v) out.push(v); }
  return out;
}

export function ghCredentialEnvName({ provider, authRef }) {
  const prov = provider || 'github';
  const ref = normalizeAuthRef(authRef);
  if (ref.kind === 'invalid') return null;
  if (ref.kind === 'custom') return ref.name;
  return prov === 'github' ? 'GITHUB_TOKEN' : null;
}

// When clone recovery ROTATES the cache-derived credential during provisioning
// (a stale gh token re-read after an auth failure), the `resolved` secret map —
// built BEFORE provisioning and later forwarded to the harness as `secretEnv` —
// still holds the STALE token, so an allowPr harness's own `gh`/`git` runs would
// use a credential the clone already proved dead (Copilot review on #293). Sync
// the map so it hands the harness the SAME credential provisioning just adopted.
// Guard rails: only a 'gh-cache'-sourced credential may be swapped (an explicit
// `env`/`custom` identity is deliberate and never silently replaced), only when
// a token actually exists, and ONLY when that key was already forwarded (never
// inject a brand-new secret the job did not request). Pure: mutates and returns
// `resolved`.
export function applyRotatedGhCredential({ resolved, provider, authRef, source, token }) {
  if (!resolved || source !== 'gh-cache' || !token) return resolved;
  const key = ghCredentialEnvName({ provider, authRef });
  if (key && Object.prototype.hasOwnProperty.call(resolved, key)) resolved[key] = token;
  return resolved;
}

// Clone repo into <runDir>/workspace and check out / create the working branch.
// Returns { workspaceDir, gitEnv, startSha, workingBranch, remote }. Throws a
// ProvisionError (token-redacted) on any git failure so the caller can shed.
//
// Conventional default-branch names. provisionRepo resolves the remote's ACTUAL default
// (origin/HEAD / ls-remote --symref) where it can, but when that resolution fails it
// conservatively treats these names as base-like so a checked-out branch that is very
// likely the shared base is fallback-branched rather than pushed onto directly. Kept in
// lockstep with agent-resume.mjs's CONVENTIONAL_BASE_BRANCHES so the provisioning and
// resume sides agree on which no-create push targets are recoverable (#270).
export const CONVENTIONAL_BASE_BRANCHES = new Set(['main', 'master']);
