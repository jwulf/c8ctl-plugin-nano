#!/usr/bin/env node
// nano git push/fetch broker shim client (issues #438, #505). Holds NO credential: the sh wrapper
// sends only `git push` and `git fetch` here; argv + cwd go over the per-job broker socket, and the
// supervisor runs the policy-checked push on the host, relaying stdout/stderr/exit.
import { spawnSync } from 'node:child_process';
import { realpathSync } from 'node:fs';
import { shimGitArgv, gitDestinationIsLocal, gitLocalPathExists, withLocalPassthroughPins, ghBrokerRequest, GIT_PUSH_REQUEST, GIT_FETCH_REQUEST, GH_BROKER_SOCKET_ENV } from './gh-broker.mjs';

const realGit = process.env.NANO_REAL_GIT;
{
  // Issue #617: a push/fetch between LOCAL repositories needs no credentials or network, so it
  // runs the real git directly (still inside the agent's sandbox), whatever the cwd.
  // GIT_NO_LAZY_FETCH: a partial clone's missing promisor objects must never trigger an
  // unbrokered fetch from the (network) promisor remote, neither in the probes nor the push/fetch.
  const env = { ...process.env, GIT_NO_LAZY_FETCH: '1' };
  // -C is resolved with filesystem semantics (symlinks, as git's chdir does) and the direct run
  // uses exactly the probed cwd + normalized argv, so classification and execution cannot diverge.
  let n = null;
  try { n = shimGitArgv(process.argv.slice(2), realpathSync.native(process.cwd()), (p) => realpathSync.native(p)); } catch { n = null; }
  const run = (args) => { const r = spawnSync(realGit, args, { cwd: n.cwd, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }); return r.status === 0 ? r.stdout : null; };
  let local = false;
  try { local = !!n && !!realGit && gitDestinationIsLocal(n.argv, run, (p) => gitLocalPathExists(n.cwd, p)); } catch { local = false; }
  if (local) {
    const r = spawnSync(realGit, withLocalPassthroughPins(n.argv), { cwd: n.cwd, stdio: 'inherit', env });
    process.exit(r.status ?? 1);
  }
}
const sock = process.env[GH_BROKER_SOCKET_ENV];
if (!sock) { process.stderr.write('git (nano broker): the broker socket is unset; git push is brokered by the nano supervisor\n'); process.exit(1); }
const { argv, cwd } = shimGitArgv(process.argv.slice(2), process.cwd());
// The wrapper already found the subcommand; a second parser here would disagree about global options that
// take the next word (`--shallow-file <file> fetch`, issue #630). Only the wrapper of an older worker, still
// draining after an update, does not pass it: then look for it here, as the client of that version did.
const sub = process.env.NANO_GIT_SUBCOMMAND || argv.find((a, i) => !a.startsWith('-') && !(i > 0 && argv[i - 1] === '-c'));
ghBrokerRequest(sock, { kind: sub === 'fetch' ? GIT_FETCH_REQUEST : GIT_PUSH_REQUEST, argv, cwd }, { onOut: (d) => process.stdout.write(d), onErr: (d) => process.stderr.write(d) })
  // exitCode (not exit()) lets Node drain BOTH stdout and stderr before exiting.
  .then((code) => { process.exitCode = code; })
  .catch((e) => { process.stderr.write(`git (nano broker): cannot reach the supervisor broker (${e.message})\n`); process.exitCode = 1; });
