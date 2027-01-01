// Credentialed host git in a workspace whose `.git/config` the agent controls (issue #719).
//
// `hostGitEnv` keeps host git from running the agent's programs. It leaves the agent the ROUTE of the connection:
// `http.proxy` plus `http.sslVerify=false` would show the token to a server of the agent's choice, and a plain
// `http.proxy` makes every push fail. `routePins` puts the host's own HTTP settings back, for finalization and for
// WIP checkpoints. `guardWorkspaceGit` is the whole protection for the checkpoint runner, which also works on the
// worktree while the agent is still running.

import { GH_TOKEN_ENV_NAMES, MIN_SECRET_MATCH_LEN } from '../gh-broker.mjs';
import { objectStoreRefusal } from '../lib/fetch-head-isolation.mjs';
import { hostGitHttp } from '../lib/host-git-http.mjs';
import { appendGitConfigEnv, hostGitEnv, HOST_FETCH_ARGS, HOST_UPLOAD_PACK_ARG, hostReceivePackArgSteps, pushEnvForReceivePack } from '../lib/host-git-env.mjs';
import { createPrivateGitDir, INERT_CONFIG_ARGS, MAX_METADATA_BYTES, privateSettings } from './private-git-dir.mjs';

const lines = (s) => String(s || '').split('\n').map((l) => l.trim()).filter(Boolean);

/**
 * Config pins that give connections to `urls` the host's proxy, CA and certificate checks. Each setting is pinned for
 * the exact URL too: git prefers the most specific `http.<url>.*` entry, whichever file it is in.
 */
export function routePins(urls, env, { remote = 'origin', _hostHttp = hostGitHttp } = {}) {
  const pins = [];
  for (const url of new Set(urls)) {
    if (!/^https:\/\//i.test(url)) continue;
    const host = _hostHttp(url, env);
    const values = [
      ['proxy', host.hostProxy || ''], ['sslVerify', host.hostSslVerify === false ? 'false' : 'true'], ['curloptResolve', ''],
      ['cookieFile', ''], ['saveCookies', 'false'], ['proxySSLCert', ''], ['proxySSLKey', ''], ['proxySSLCAInfo', ''],
      ...(host.hostCaInfo ? [['sslCAInfo', host.hostCaInfo]] : []), ...(host.hostCaPath ? [['sslCAPath', host.hostCaPath]] : []),
    ];
    for (const [k, v] of values) pins.push([`http.${k}`, v], [`http.${url}.${k}`, v]);
    pins.push([`remote.${remote}.proxy`, host.hostProxy || '']);
  }
  return pins;
}

/** `git remote get-url` arguments for every URL `origin` fetches from and pushes to, rewrites applied. */
export const ORIGIN_URL_ARGS = Object.freeze([['remote', 'get-url', '--all', 'origin'], ['remote', 'get-url', '--push', '--all', 'origin']]);
export const originUrls = (results) => results.flatMap((r) => (r?.status === 0 ? lines(r.stdout) : []));

/** What `origin` fetches from and pushes to now: `{ fetch, push }`. An operator's `pushInsteadOf` makes the two differ. */
export async function readOrigin(git, env) {
  const [fetch, push] = [await git(ORIGIN_URL_ARGS[0], { env }), await git(ORIGIN_URL_ARGS[1], { env })].map((r) => originUrls([r]));
  return { fetch, push };
}
const sameUrls = (now, before) => now.length > 0 && now.length === before.length && now.every((u, i) => u === before[i]);

const FILTER_KEYS = '^filter\\..*\\.(clean|smudge|process|required)$';

const refused = (why) => ({ status: 1, stdout: '', stderr: `refused — ${why}` });

const TOKEN_NAMES = ['GIT_TOKEN', ...GH_TOKEN_ENV_NAMES];

/** Whether `text` holds one of `secrets`, also inside base64 (`Authorization: Basic …`) or percent-encoding. */
function holdsSecret(text, secrets) {
  const decoded = (text.match(/[A-Za-z0-9+/_-]{8,}/g) || []).map((run) => Buffer.from(run, 'base64').toString());
  return secrets.some((s) => text.includes(s) || text.includes(encodeURIComponent(s)) || decoded.some((d) => d.includes(s)));
}

const QUOTED = String.raw`'[^']*'(?:\\['!]'[^']*')*`; // how git quotes: `'` as `'\''` and `!` as `'\!'`
const PARAMETER = new RegExp(String.raw`(${QUOTED})(?:(=)(${QUOTED})?)?(?:\s+|$)`, 'y');
const unquote = (q) => (q || '').slice(1, -1).replace(/'\\(['!])'/g, '$1');
const REWRITE = /^url\..*\.(?:push)?insteadof(?:=|$)/is;

/**
 * GIT_CONFIG_PARAMETERS (`git -c`) without the entries `drop(name, text)` picks; `name` is the setting, in the older
 * `'key=value'` form with its value. The other entries stay byte for byte. Of a list git cannot read nothing is kept but
 * the error: git must still refuse it, and not run without settings that decide which files it sees.
 */
function scrubParameters(list, drop) {
  const kept = [];
  PARAMETER.lastIndex = 0;
  while (PARAMETER.lastIndex < list.length) {
    const m = PARAMETER.exec(list);
    if (!m) return "'";
    const name = unquote(m[1]);
    if (!drop(name, m[2] ? `${name}=${unquote(m[3])}` : name)) kept.push(m[0].trimEnd());
  }
  return kept.length ? kept.join(' ') : undefined;
}

/**
 * `env` for a command that contacts no remote: without the SSH agent and without any variable that holds the job's
 * repository token, under any name and inside any text. An environment config entry that holds it becomes an empty one,
 * because git refuses a numbered list with a gap; GIT_CONFIG_PARAMETERS loses only the entries that hold it. `keepRewrites` leaves `url.*.insteadOf` entries alone: `readOrigin`
 * must see the same URLs as before the agent started, and the command it runs starts no program.
 */
function withoutCredentials(env, { keepRewrites = false } = {}) {
  const out = { ...env };
  const secrets = TOKEN_NAMES.map((k) => String(env[k] ?? '').trim()).filter((v) => v.length >= MIN_SECRET_MATCH_LEN);
  // `undefined`, not deleted: the runner lays this over the job's environment.
  for (const k of [...TOKEN_NAMES, 'GIT_ASKPASS', 'SSH_ASKPASS', 'SSH_AUTH_SOCK', 'GIT_EXTERNAL_DIFF']) out[k] = undefined;
  for (const [k, v] of Object.entries(env)) {
    if (k === 'GIT_CONFIG_PARAMETERS' && v) {
      out[k] = scrubParameters(v, (name, text) => holdsSecret(text, secrets) && !(keepRewrites && REWRITE.test(name)));
      continue;
    }
    if (typeof v !== 'string' || !(holdsSecret(v, secrets) || holdsSecret(k, secrets) || (v && v === env.GIT_TOKEN))) continue;
    const n = /^GIT_CONFIG_(?:KEY|VALUE)_(\d+)$/.exec(k)?.[1];
    if (keepRewrites && n && REWRITE.test(env[`GIT_CONFIG_KEY_${n}`] || '')) continue;
    if (n) Object.assign(out, { [`GIT_CONFIG_KEY_${n}`]: 'nano.removed', [`GIT_CONFIG_VALUE_${n}`]: '' });
    else out[k] = undefined;
  }
  return out;
}

/** Commands that only look up refs, objects or index entries. They start no program, whatever the repository config says. */
const isLookup = (verb, args) => verb === 'rev-parse' || verb === 'symbolic-ref'
  || (verb === 'cat-file' && !args.some((a) => a.startsWith('--'))); // `--filters` and `--textconv` do

/**
 * Wrap a checkpoint git runner. `env` is read at every call (the job adds to it after setup); `origin` is what
 * `readOrigin` returned before the agent started. A remote command is refused when `origin` now fetches from or pushes to
 * anywhere else, or when the object store, refs or reflogs of `workTree` lead outside it. A fetch never writes FETCH_HEAD or enters a submodule.
 * Every other command runs without credentials and, unless it is a mere lookup, with a private git directory
 * (`private-git-dir.mjs`): what the agent writes to the repository config while it runs has no effect (issue #840).
 */
export function guardWorkspaceGit(git, { workTree, env, origin, _hostHttp = hostGitHttp }) {
  let route = null;
  return async (args, opts = {}) => {
    const verb = args.find((a) => !a.startsWith('-'));
    // `core.worktree` in the repository would make `add` read any directory the worker can; the variable beats it.
    const full = { ...hostGitEnv({ ...env, ...(opts.env || {}) }), GIT_WORK_TREE: workTree };
    const bare = withoutCredentials(full);
    const local = (a, more) => git(a, { ...opts, ...more, input: undefined, env: bare });
    if (verb === 'push' || verb === 'fetch' || verb === 'ls-remote') {
      const now = await readOrigin(git, withoutCredentials(full, { keepRewrites: true }));
      if (!sameUrls(now.fetch, origin.fetch) || !sameUrls(now.push, origin.push)) return refused("the agent changed the URL of remote 'origin'");
      const bad = objectStoreRefusal(workTree);
      if (bad) return refused(bad);
      route ??= routePins([...origin.fetch, ...origin.push], env, { _hostHttp });
      let safe = appendGitConfigEnv(full, route);
      // The pack programs need options: `remote.origin.uploadpack` and `receivepack` in the repository beat any pin.
      // The pins already keep fetch and push out of submodules; the option says so again, as for all other host git.
      const at = args.indexOf(verb) + 1;
      let extra = [HOST_UPLOAD_PACK_ARG];
      // Git would write FETCH_HEAD through a link the agent put there. No checkpoint code reads it.
      if (verb === 'fetch') extra = [...HOST_FETCH_ARGS, '--no-write-fetch-head'];
      if (verb === 'push') {
        const steps = hostReceivePackArgSteps({ pushArgs: args.slice(at) });
        let step = steps.next();
        while (!step.done) step = steps.next(await local(step.value.args));
        extra = [step.value, '--recurse-submodules=no'];
        safe = pushEnvForReceivePack(safe, step.value);
      }
      return git(args.toSpliced(at, 0, ...extra), { ...opts, env: safe });
    }
    if (isLookup(verb, args)) return git(args, { ...opts, env: bare });
    // The submodules are read from the index before `add` runs, so the index must not be the agent's own.
    if (verb === 'add' && !opts.env?.GIT_INDEX_FILE) return refused('`git add` needs an index of its own');

    const head = await local(['rev-parse', '--verify', '-q', 'HEAD']);
    if (head.status !== 0 && head.status !== 1) return head; // 1: no commit yet
    const settings = await local(INERT_CONFIG_ARGS, { maxStdoutBytes: MAX_METADATA_BYTES });
    if (settings.status !== 0 && settings.status !== 1) return settings;
    const { config, parameters } = privateSettings(settings.stdout, bare.GIT_CONFIG_PARAMETERS);
    let priv;
    try {
      priv = createPrivateGitDir({ workTree, head: String(head.stdout || '').trim(), config });
    } catch (err) { return refused(`could not create a private git directory (${err?.message || err})`); }
    try {
      return await runPrivate(git, verb, args, opts, { ...bare, GIT_CONFIG_PARAMETERS: parameters, ...priv.env, ...(opts.env?.GIT_INDEX_FILE ? { GIT_INDEX_FILE: opts.env.GIT_INDEX_FILE } : {}) });
    } finally { priv.remove(); }
  };
}

async function runPrivate(git, verb, args, opts, privateEnv) {
  // Never rewrite the agent's index for a mere refresh, and never leave half of a split index in the private directory.
  let safe = appendGitConfigEnv({ ...privateEnv, GIT_OPTIONAL_LOCKS: '0' }, [['core.splitIndex', 'false']]);
  const local = (a) => git(a, { ...opts, input: undefined, env: safe });
  // The host's own filter drivers still apply, and their command may name a file of the workspace (`./filter.sh`), so they
  // are switched off by name. The agent cannot write the host's config. For every command: even `write-tree` compares
  // racily clean files through their filter.
  const r = await local(['config', '-z', '--name-only', '--get-regexp', FILTER_KEYS]);
  if (r.status !== 0 && r.status !== 1) return refused('could not read the configured filter drivers');
  const keys = new Set(String(r.stdout || '').split('\0').filter(Boolean));
  safe = appendGitConfigEnv(safe, [...keys].map((k) => [k, k.endsWith('.required') ? 'false' : '']));
  // Git looks for changes inside a submodule by running itself there, WITHOUT the pins above, so it must not look.
  if (verb === 'status' || verb === 'diff') {
    const end = args.includes('--') ? args.indexOf('--') : args.length;
    // Diff drivers have arbitrary names too; `diff.<driver>.command` runs even under `--quiet`, and may decide the result.
    const own = verb === 'diff' ? ['--no-ext-diff', '--no-textconv'] : [];
    return git([...args.slice(0, end), '--ignore-submodules=dirty', ...own, ...args.slice(end)], { ...opts, env: safe });
  }
  if (verb === 'add') {
    // `git add` has no such option: leave the submodules out, then record the commit each one is at. A repository the
    // agent creates in between is not in this index, and git runs nothing in a repository it adds for the first time.
    const ls = await local(['ls-files', '-s', '-z']);
    if (ls.status !== 0) return ls;
    const links = String(ls.stdout || '').split('\0').filter((l) => l.startsWith('160000 ')).map((l) => l.slice(l.indexOf('\t') + 1));
    if (links.length) {
      const a = await git([...args, '--', '.', ...links.map((p) => `:(exclude,literal)${p}`)], { ...opts, env: safe });
      return a.status === 0 ? git(['update-index', '--add', '--remove', '-z', '--stdin'], { ...opts, env: safe, input: links.join('\0') + '\0' }) : a;
    }
  }
  return git(args, { ...opts, env: safe });
}
