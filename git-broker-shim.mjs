#!/usr/bin/env node
// nano git push/fetch broker shim client (issues #438, #505). Holds NO credential: the sh wrapper
// sends only `git push` and `git fetch` here; argv + cwd go over the per-job broker socket, and the
// supervisor runs the policy-checked push on the host, relaying stdout/stderr/exit.
import { shimGitArgv, ghBrokerRequest, GIT_PUSH_REQUEST, GIT_FETCH_REQUEST, GH_BROKER_SOCKET_ENV } from './gh-broker.mjs';

const sock = process.env[GH_BROKER_SOCKET_ENV];
if (!sock) { process.stderr.write('git (nano broker): the broker socket is unset; git push is brokered by the nano supervisor\n'); process.exit(1); }
const { argv, cwd } = shimGitArgv(process.argv.slice(2), process.cwd());
const sub = argv.find((a, i) => !a.startsWith('-') && !(i > 0 && argv[i - 1] === '-c'));
ghBrokerRequest(sock, { kind: sub === 'fetch' ? GIT_FETCH_REQUEST : GIT_PUSH_REQUEST, argv, cwd }, { onOut: (d) => process.stdout.write(d), onErr: (d) => process.stderr.write(d) })
  // exitCode (not exit()) lets Node drain BOTH stdout and stderr before exiting.
  .then((code) => { process.exitCode = code; })
  .catch((e) => { process.stderr.write(`git (nano broker): cannot reach the supervisor broker (${e.message})\n`); process.exitCode = 1; });
