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
  // push.negotiate spawns a nested `fetch --negotiate-only <url>` without our upload-pack override.
  ['push.negotiate', 'false'],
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
  // `protocol.allow=never` above is only git's FALLBACK: a repo `protocol.<helper>.allow=always`
  // beats it. GIT_ALLOW_PROTOCOL replaces every protocol.* setting, so the allowlist holds whatever
  // the repo config says. A stricter caller allowlist is kept (intersection, never widened).
  out.GIT_ALLOW_PROTOCOL = hostAllowedProtocols(out.GIT_ALLOW_PROTOCOL, callerProtocolPins(env));
  // core.gitProxy is first-match-wins, so the appended `none` loses to an earlier repo entry. A set
  // (even empty) GIT_PROXY_COMMAND makes git skip core.gitProxy entirely; empty means no proxy.
  out.GIT_PROXY_COMMAND = '';
  out.NANO_HOST_GIT_SAFE = '1';
  return out;
}

/** Transports host git may use (GIT_ALLOW_PROTOCOL syntax). */
export const HOST_ALLOWED_PROTOCOLS = Object.freeze(['https', 'http', 'ssh', 'git', 'file']);

/**
 * The transports a caller's own GIT_CONFIG_* pins allow, or null when it pins none. A caller that
 * pins `protocol.allow=never` (the push broker pins it plus the validated URL's scheme) restricts
 * host git to the `protocol.<x>.allow=always` entries it pinned. GIT_ALLOW_PROTOCOL overrides every
 * protocol.* config, so those pins must be carried into it or they would be silently widened.
 */
export function callerProtocolPins(env) {
  const src = env || {};
  const n = Number.parseInt(src.GIT_CONFIG_COUNT || '0', 10);
  if (!Number.isFinite(n) || n <= 0) return null;
  let restricted = false;
  const allowed = new Set();
  for (let i = 0; i < n; i += 1) {
    const k = String(src[`GIT_CONFIG_KEY_${i}`] ?? '').toLowerCase();
    const v = String(src[`GIT_CONFIG_VALUE_${i}`] ?? '').toLowerCase();
    if (k === 'protocol.allow') restricted = v === 'never' || restricted;
    const m = /^protocol\.(.+)\.allow$/.exec(k);
    if (m) { if (v === 'always') allowed.add(m[1]); else allowed.delete(m[1]); }
  }
  return restricted ? [...allowed] : null;
}

/** The host allowlist intersected with an existing GIT_ALLOW_PROTOCOL value and caller pins (never widened). */
export function hostAllowedProtocols(existing, pinned = null) {
  let kept = [...HOST_ALLOWED_PROTOCOLS];
  if (typeof existing === 'string') {
    const prior = new Set(existing.split(':').map((s) => s.trim()).filter(Boolean));
    kept = kept.filter((p) => prior.has(p));
  }
  if (Array.isArray(pinned)) kept = kept.filter((p) => pinned.includes(p));
  return kept.length ? kept.join(':') : 'none';
}

/** Command-line overrides of the remote-side program a local/ssh transport runs (repo config loses). */
export const HOST_UPLOAD_PACK_ARG = '--upload-pack=git-upload-pack';
export const HOST_RECEIVE_PACK_ARG = '--receive-pack=git-receive-pack';

// A LOCAL push (path / file://) runs receive-pack on the host, and git clears GIT_CONFIG_* for it,
// so the destination repo's own hooks/config would run with worker credentials. For a local
// destination the receive-pack command itself pins the hooks off (command-line config beats the
// destination repo's config). A remote (ssh) receive-pack must stay the plain program name.
// Every destination-side program receive-pack could start is pinned: hooks, fsmonitor,
// proc-receive, `core.alternateRefsCommand` (run for a destination with objects/info/alternates)
// and `receive.denyCurrentBranch=updateInstead` (updates a non-bare worktree, running its
// smudge filters / push-to-checkout hook) — forced to `refuse`.
export const HOST_LOCAL_RECEIVE_PACK_CONFIG = Object.freeze([
  ['core.hooksPath', '/dev/null'],
  ['core.fsmonitor', 'false'],
  ['receive.procReceiveRefs', ''],
  ['core.alternateRefsCommand', 'true'],
  ['core.alternateRefsPrefixes', ''],
  ['receive.denyCurrentBranch', 'refuse'],
  // Automatic GC/maintenance after the push could run `gc.recentObjectsHook` (and other gc
  // programs) from the destination's config: receive-pack never starts it.
  ['receive.autogc', 'false'],
  ['gc.auto', '0'],
  ['maintenance.auto', 'false'],
]);
export const HOST_LOCAL_RECEIVE_PACK_ARG = `--receive-pack=git ${HOST_LOCAL_RECEIVE_PACK_CONFIG.map(([k, v]) => `-c ${k}=${v}`).join(' ')} receive-pack`;

const NETWORK_URL = /^(?:https?:\/\/|ssh:\/\/|git:\/\/|[A-Za-z0-9._-]+@[A-Za-z0-9.-]+:(?!\/\/))/;

// `git push` options that take their value as the NEXT argument (so it is not the destination).
const PUSH_LONG_OPTS_WITH_VALUE = ['--push-option', '--repo', '--receive-pack', '--exec'];
// Every `git push` long option, so an abbreviation (git accepts unique prefixes) resolves like git.
const PUSH_LONG_OPTS = [...PUSH_LONG_OPTS_WITH_VALUE, '--all', '--branches', '--mirror', '--delete', '--tags',
  '--dry-run', '--porcelain', '--force', '--force-with-lease', '--force-if-includes', '--recurse-submodules',
  '--thin', '--no-thin', '--quiet', '--verbose', '--progress', '--prune', '--no-verify', '--verify',
  '--follow-tags', '--signed', '--no-signed', '--atomic', '--no-atomic', '--set-upstream', '--ipv4', '--ipv6',
  '--no-force-with-lease', '--no-recurse-submodules', '--no-progress', '--no-follow-tags', '--no-force-if-includes'];
/** The full long option an (possibly abbreviated) `--name` resolves to, or null when unknown/ambiguous. */
function resolvePushLongOpt(name) {
  if (PUSH_LONG_OPTS.includes(name)) return name;
  const hits = PUSH_LONG_OPTS.filter((o) => o.startsWith(name));
  return hits.length === 1 ? hits[0] : null;
}

/** The destination a `git push <pushArgs>` names (a remote or URL), or undefined for the default. */
export function pushDestinationOf(pushArgs = []) {
  let repo;
  for (let i = 0; i < pushArgs.length; i += 1) {
    const a = pushArgs[i];
    if (typeof a !== 'string') continue;
    if (a === '--') return pushArgs[i + 1] ?? repo;
    if (a === '-o') { i += 1; continue; }
    if (a.startsWith('--') && a.length > 2) {
      const eq = a.indexOf('=');
      const opt = resolvePushLongOpt(eq < 0 ? a : a.slice(0, eq));
      if (opt === '--repo') { if (eq < 0) { repo = pushArgs[i + 1]; i += 1; } else repo = a.slice(eq + 1); continue; }
      if (eq < 0 && PUSH_LONG_OPTS_WITH_VALUE.includes(opt)) { i += 1; continue; }
      if (eq < 0 && opt === null && pushArgs[i + 1] !== undefined) return undefined; // unknown/ambiguous: fail closed (inspect every remote)
      continue;
    }
    if (a.startsWith('-')) continue;
    return a;
  }
  return repo;
}

/**
 * Steps (yielding `{ args, opts }`, receiving runGit-shaped results) that pick the receive-pack
 * override for a host push in `cwd`: the hook-pinning local form unless every URL the push's
 * destination could reach is a network URL. A named configured remote inspects only that remote's
 * effective push URLs; no destination inspects every remote (the default remote resolution is
 * git's); a URL positional is used only when no rewrite rules exist. Any doubt — an unreadable
 * config, a rewrite rule we would have to emulate — picks the local form (fail closed).
 * `stepTimeoutMs()` bounds each step (the caller's shared remaining budget).
 */
export function* hostReceivePackArgSteps({ cwd, env, pushArgs = [], stepTimeoutMs = () => 10_000 }) {
  const opts = () => ({ cwd, env, scan: true, timeoutMs: Math.max(1, Math.min(10_000, stepTimeoutMs())) });
  try {
    const remotesR = yield { args: ['remote'], opts: opts() };
    if (!remotesR || remotesR.status !== 0) return HOST_LOCAL_RECEIVE_PACK_ARG;
    const remotes = String(remotesR.stdout || '').split('\n').map((s) => s.trim()).filter(Boolean);
    const dest = pushDestinationOf(pushArgs);
    const inspect = dest === undefined ? remotes : remotes.includes(dest) ? [dest] : [];
    const urls = [];
    for (const name of inspect) {
      const r = yield { args: ['remote', 'get-url', '--push', '--all', name], opts: opts() };
      if (!r || r.status !== 0) return HOST_LOCAL_RECEIVE_PACK_ARG;
      urls.push(...String(r.stdout || '').split('\n').map((s) => s.trim()).filter(Boolean));
    }
    if (dest !== undefined && !remotes.includes(dest)) {
      const rw = yield { args: ['config', '--get-regexp', '^url\\..*\\.(insteadof|pushinsteadof)$'], opts: opts() };
      if (!rw || rw.status !== 1) return HOST_LOCAL_RECEIVE_PACK_ARG;
      urls.push(dest);
    }
    if (!urls.length) return HOST_LOCAL_RECEIVE_PACK_ARG;
    return urls.every((u) => NETWORK_URL.test(u)) ? HOST_RECEIVE_PACK_ARG : HOST_LOCAL_RECEIVE_PACK_ARG;
  } catch {
    return HOST_LOCAL_RECEIVE_PACK_ARG;
  }
}

/**
 * The push env for a chosen receive-pack arg: when the plain (unpinned) receive-pack was picked,
 * the file transport is removed from GIT_ALLOW_PROTOCOL, so a destination rewritten to a local
 * path between discovery and the push (or its retry) is refused instead of running its hooks.
 */
export function pushEnvForReceivePack(env, receivePackArg) {
  if (receivePackArg !== HOST_RECEIVE_PACK_ARG) return env;
  const cur = typeof env?.GIT_ALLOW_PROTOCOL === 'string' ? env.GIT_ALLOW_PROTOCOL : HOST_ALLOWED_PROTOCOLS.join(':');
  const kept = cur.split(':').map((s) => s.trim()).filter((p) => p && p !== 'file' && p !== 'none');
  return { ...env, GIT_ALLOW_PROTOCOL: kept.length ? kept.join(':') : 'none' };
}

/** `hostReceivePackArgSteps` driven by a synchronous `run(args, opts)`. */
export function hostReceivePackArg({ cwd, env, pushArgs = [], run }) {
  const it = hostReceivePackArgSteps({ cwd, env, pushArgs });
  let step = it.next();
  while (!step.done) {
    let r;
    try { r = run(step.value.args, step.value.opts); } catch { return HOST_LOCAL_RECEIVE_PACK_ARG; }
    step = it.next(r);
  }
  return step.value;
}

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
