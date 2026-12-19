// Host-side git in an agent-writable workspace (issue #684).
//
// The worker runs git (provisioning, finalizeGit's fetch / ls-remote / push / secret scan) in a
// workspace whose `.git/config` the agent controls, with the worker's credential-bearing env. Repo
// config that runs a program (`core.fsmonitor`, hooks, `core.sshCommand`, `diff.external`, …) would
// then run OUTSIDE the sandbox with those credentials. `hostGitEnv` pins such keys through
// `GIT_CONFIG_COUNT`/`GIT_CONFIG_KEY_n`/`GIT_CONFIG_VALUE_n`: env-injected config has command-line
// precedence, so the repository config cannot override it. Pins are APPENDED, so an existing env
// entry earlier in the list loses, and a caller that appends after us (the coverage guard's
// `core.hooksPath`) still wins on purpose.
//
// Not pinnable through env config: `remote.<name>.uploadpack`/`receivepack` (git uses the FIRST
// value, i.e. the repo's), so host fetch/ls-remote/push pass HOST_UPLOAD_PACK_ARG / HOST_RECEIVE_PACK_ARG,
// whose command-line value beats config.
// Also not pinnable by key: `filter.<driver>.*` / `diff.<driver>.textconv` (driver names are arbitrary).
// Host-side git therefore never touches the worktree in an agent workspace, and the secret scan
// runs `log -p` with `--no-textconv --no-ext-diff`; the regression test plants filters too.

export const HOST_GIT_SAFE_CONFIG = Object.freeze([
  ['core.hooksPath', '/dev/null'],
  ['core.fsmonitor', 'false'],
  ['core.sshCommand', 'ssh'],
  ['core.askPass', ''],
  ['core.gitProxy', 'none'],
  ['core.alternateRefsCommand', 'true'],
  ['core.alternateRefsPrefixes', ''],
  ['core.pager', 'cat'],
  ['diff.external', ''],
  // Transport allowlist (issue #684): enforced on the EFFECTIVE URL, i.e. after repo
  // `url.*.insteadOf`/`pushInsteadOf` rewrites, so a rewrite (or `remote.<n>.vcs`) to a
  // `<helper>::` / unknown scheme cannot start a git-remote-<helper> with worker credentials.
  ['protocol.allow', 'never'],
  ['protocol.https.allow', 'always'],
  ['protocol.http.allow', 'always'],
  ['protocol.ssh.allow', 'always'],
  ['protocol.git.allow', 'always'],
  ['protocol.file.allow', 'always'],
  ['protocol.ext.allow', 'never'],
  ['submodule.recurse', 'false'],
  ['fetch.recurseSubmodules', 'false'],
  ['push.recurseSubmodules', 'no'],
  ['push.gpgSign', 'false'],
  ['commit.gpgSign', 'false'],
  ['tag.gpgSign', 'false'],
  ['gc.auto', '0'],
  ['maintenance.auto', 'false'],
  ['fetch.writeCommitGraph', 'false'],
  ['log.showSignature', 'false'],
]);

/** Append `pairs` to the env's GIT_CONFIG_COUNT list (returns a new env). */
export function appendGitConfigEnv(env, pairs) {
  const out = { ...(env || {}) };
  let n = Number.parseInt(out.GIT_CONFIG_COUNT || '0', 10);
  if (!Number.isFinite(n) || n < 0) n = 0;
  for (const [k, v] of pairs) {
    out[`GIT_CONFIG_KEY_${n}`] = k;
    out[`GIT_CONFIG_VALUE_${n}`] = v;
    n += 1;
  }
  out.GIT_CONFIG_COUNT = String(n);
  return out;
}

/** Insert `pairs` BEFORE the env's existing GIT_CONFIG_COUNT entries, so existing entries win. */
export function prependGitConfigEnv(env, pairs) {
  const src = env || {};
  let n = Number.parseInt(src.GIT_CONFIG_COUNT || '0', 10);
  if (!Number.isFinite(n) || n < 0) n = 0;
  const existing = [];
  const out = { ...src };
  for (let i = 0; i < n; i += 1) {
    existing.push([src[`GIT_CONFIG_KEY_${i}`], src[`GIT_CONFIG_VALUE_${i}`]]);
    delete out[`GIT_CONFIG_KEY_${i}`];
    delete out[`GIT_CONFIG_VALUE_${i}`];
  }
  delete out.GIT_CONFIG_COUNT;
  return appendGitConfigEnv(out, [...pairs, ...existing.filter(([k]) => typeof k === 'string')]);
}

/**
 * The env for host-side git in an agent workspace. Idempotent (marked by NANO_HOST_GIT_SAFE).
 * `{ underExisting: true }` places the pins BEFORE the env's own GIT_CONFIG entries, so a
 * caller's deliberate pins (the push broker's SSH gate / pre-push guard hooksPath) keep winning.
 */
export function hostGitEnv(env = process.env, { underExisting = false } = {}) {
  if (env && env.NANO_HOST_GIT_SAFE === '1') return env;
  const out = underExisting ? prependGitConfigEnv(env, HOST_GIT_SAFE_CONFIG) : appendGitConfigEnv(env, HOST_GIT_SAFE_CONFIG);
  // Repo-planted program paths in the environment never come from the repo, but an inherited
  // GIT_EXTERNAL_DIFF would bypass diff.external; drop it for host git.
  delete out.GIT_EXTERNAL_DIFF;
  // A local read in a promisor (partial) clone must fail, never start an unprotected lazy fetch.
  out.GIT_NO_LAZY_FETCH = '1';
  out.NANO_HOST_GIT_SAFE = '1';
  return out;
}

/** Command-line overrides of the remote-side program a local/ssh transport runs (repo config loses). */
export const HOST_UPLOAD_PACK_ARG = '--upload-pack=git-upload-pack';
export const HOST_RECEIVE_PACK_ARG = '--receive-pack=git-receive-pack';

/** Host fetch args: pack-program override + no submodule recursion (per-submodule config beats fetch.recurseSubmodules). */
export const HOST_FETCH_ARGS = Object.freeze([HOST_UPLOAD_PACK_ARG, '--recurse-submodules=no']);

const SAFE_URL = /^(?:https?:\/\/|ssh:\/\/|git:\/\/|file:\/\/|\/|[A-Za-z0-9._-]+@[A-Za-z0-9.-]+:(?!\/\/))/;

/** The `git config --get-regexp` args whose output `remoteRefusalFromConfig` parses. */
export function remoteConfigArgs(remote = 'origin') {
  return ['config', '-z', '--get-regexp', `^remote\\.${remote.replace(/[^A-Za-z0-9_-]/g, '\\$&')}\\.(vcs|url|pushurl)$`];
}

/**
 * Why host git must not contact `remote` in this workspace, or null, from a runGit-shaped result
 * of `remoteConfigArgs`. A remote helper (`remote.<name>.vcs`, a `<helper>::` URL, an unknown
 * scheme) runs a `git-remote-<helper>` program the pack-program overrides cannot stop, so host
 * git refuses it. An unreadable config fails closed.
 */
export function remoteRefusalFromConfig(r, remote = 'origin') {
  if (!r || (r.status !== 0 && r.status !== 1)) return `could not read remote.${remote} config`;
  // `-z` output: records end with NUL, key and value split by the FIRST newline (values may hold
  // newlines). A malformed record fails closed rather than being skipped.
  const out = String(r.stdout || '');
  if (out && !out.endsWith('\0')) return `could not parse remote.${remote} config`;
  for (const rec of out.split('\0').slice(0, -1)) {
    const nl = rec.indexOf('\n');
    if (nl <= 0) return `could not parse remote.${remote} config`;
    const name = rec.slice(0, nl);
    const value = rec.slice(nl + 1);
    const key = name.slice(name.lastIndexOf('.') + 1).toLowerCase();
    if (key === 'vcs') return `remote '${remote}' selects a remote helper (remote.${remote}.vcs)`;
    if (/[\0-\x1f\x7f]/.test(value) || value.includes('::') || !SAFE_URL.test(value)) return `remote '${remote}' ${key} uses a remote helper or unsupported transport`;
  }
  return null;
}

/** `remoteRefusalFromConfig` with a runGit-shaped local `run(args)`. */
export function hostRemoteRefusal(run, remote = 'origin') {
  return remoteRefusalFromConfig(run(remoteConfigArgs(remote)), remote);
}
