// Credentialed host git in a workspace whose `.git/config` the agent controls (issue #719).
//
// `hostGitEnv` keeps host git from running the agent's programs. It leaves the agent the ROUTE of the connection:
// `http.proxy` plus `http.sslVerify=false` would show the token to a server of the agent's choice, and a plain
// `http.proxy` makes every push fail. `routePins` puts the host's own HTTP settings back, for finalization and for
// WIP checkpoints. `guardWorkspaceGit` is the whole protection for the checkpoint runner, which also works on the
// worktree while the agent is still running.

import { objectStoreRefusal } from '../lib/fetch-head-isolation.mjs';
import { hostGitHttp } from '../lib/host-git-http.mjs';
import { appendGitConfigEnv, hostGitEnv, HOST_FETCH_ARGS, HOST_UPLOAD_PACK_ARG, hostReceivePackArgSteps, pushEnvForReceivePack } from '../lib/host-git-env.mjs';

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

/**
 * Wrap a checkpoint git runner. `env` is read at every call (the job adds to it after setup); `origin` is what
 * `readOrigin` returned before the agent started. A remote command is refused when `origin` now fetches from or pushes to
 * anywhere else, or when the object store, refs or reflogs of `workTree` lead outside it. A fetch never writes FETCH_HEAD or enters a submodule.
 */
export function guardWorkspaceGit(git, { workTree, env, origin, _hostHttp = hostGitHttp }) {
  let route = null;
  return async (args, opts = {}) => {
    const verb = args.find((a) => !a.startsWith('-'));
    // `core.worktree` in the repository would make `add` read any directory the worker can; the variable beats it.
    let safe = { ...hostGitEnv({ ...env, ...(opts.env || {}) }), GIT_WORK_TREE: workTree };
    const local = (a) => git(a, { ...opts, input: undefined, env: safe });
    if (verb === 'push' || verb === 'fetch' || verb === 'ls-remote') {
      const now = await readOrigin(git, safe);
      if (!sameUrls(now.fetch, origin.fetch) || !sameUrls(now.push, origin.push)) return { status: 1, stdout: '', stderr: "refused — the agent changed the URL of remote 'origin'" };
      const bad = objectStoreRefusal(workTree);
      if (bad) return { status: 1, stdout: '', stderr: `refused — ${bad}` };
      route ??= routePins([...origin.fetch, ...origin.push], env, { _hostHttp });
      safe = appendGitConfigEnv(safe, route);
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
      args = args.toSpliced(at, 0, ...extra);
    } else {
      // Filter drivers have arbitrary names, so every one git knows here is switched off by name. The host's own too:
      // the agent selects them with attributes, and their command may name a file of the workspace (`./filter.sh`). For
      // every command: even `write-tree` compares racily clean files through their filter.
      const r = await local(['config', '-z', '--name-only', '--get-regexp', FILTER_KEYS]);
      if (r.status !== 0 && r.status !== 1) return { status: 1, stdout: '', stderr: 'refused — could not read the configured filter drivers' };
      const keys = new Set(String(r.stdout || '').split('\0').filter(Boolean));
      safe = appendGitConfigEnv(safe, [...keys].map((k) => [k, k.endsWith('.required') ? 'false' : '']));
    }
    // Git looks for changes inside a submodule by running itself there, WITHOUT the pins above, so it must not look.
    if (verb === 'status' || verb === 'diff') {
      const end = args.includes('--') ? args.indexOf('--') : args.length;
      // Diff drivers have arbitrary names too; `diff.<driver>.command` runs even under `--quiet`, and may decide the result.
      const own = verb === 'diff' ? ['--no-ext-diff', '--no-textconv'] : [];
      return git([...args.slice(0, end), '--ignore-submodules=dirty', ...own, ...args.slice(end)], { ...opts, env: safe });
    }
    if (verb === 'add') {
      // `git add` has no such option: leave the submodules out, then record the commit each one is at.
      const ls = await local(['ls-files', '-s', '-z']);
      if (ls.status !== 0) return ls;
      const links = String(ls.stdout || '').split('\0').filter((l) => l.startsWith('160000 ')).map((l) => l.slice(l.indexOf('\t') + 1));
      if (links.length) {
        const r = await git([...args, '--', '.', ...links.map((p) => `:(exclude,literal)${p}`)], { ...opts, env: safe });
        return r.status === 0 ? git(['update-index', '--add', '--remove', '-z', '--stdin'], { ...opts, env: safe, input: links.join('\0') + '\0' }) : r;
      }
    }
    return git(args, { ...opts, env: safe });
  };
}
