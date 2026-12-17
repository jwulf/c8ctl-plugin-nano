#!/usr/bin/env node
// nano gh broker shim client (issue #433). Holds NO credential: forwards argv,
// stdin and cwd to the supervisor's per-job broker socket and relays
// stdout/stderr/exit code. Files named by --body-file/-F (issue/pr), `api --input`
// and `api -F k=@file` are read HERE, inside the sandbox, and sent inline, so the
// supervisor never reads a host path on the agent's behalf. `--jq`/`--template`
// are stripped and applied locally to the returned stdout, and a missing `-R` is
// inferred from the cwd's git remote (still scope-checked by the broker) — #443.
import { connect } from 'node:net';
import { readFileSync } from 'node:fs';
import { shimPrepare, cwdGitRepo, applyShimFilter, lineReader, viewCommentsNote } from './gh-broker.mjs';

const sock = process.env.NANO_GH_BROKER_SOCK;
const fail = (msg) => { process.stderr.write(`gh (nano broker): ${msg}\n`); process.exit(1); };
const rw = shimPrepare(process.argv.slice(2), {
  env: { GH_REPO: process.env.GH_REPO },
  cwdRepo: () => cwdGitRepo(process.cwd()),
  readFile: (p) => readFileSync(p, 'utf8'),
});
if (rw.local) { process.stderr.write(rw.local.stderr); process.exit(rw.local.code); }
if (rw.error) fail(rw.error);
if (!sock) fail('NANO_GH_BROKER_SOCK is unset; GitHub access is brokered by the nano supervisor');
let stdinData = null;
if (rw.file !== null) {
  try { stdinData = readFileSync(rw.file); } catch (e) { fail(`cannot read ${rw.file}: ${e.message}`); }
}
const out = rw.argv;
if (rw.stdin && !process.stdin.isTTY) { try { stdinData = readFileSync(0); } catch { stdinData = Buffer.alloc(0); } }

const s = connect(sock);
const lines = lineReader();
let exitCode = 1;
const held = [];
let streamedBytes = 0;
s.on('connect', () => s.write(`${JSON.stringify({ argv: out, cwd: process.cwd(), env: { GH_REPO: process.env.GH_REPO, GH_HOST: process.env.GH_HOST }, stdin: stdinData ? stdinData.toString('base64') : null })}\n`));
s.on('error', (e) => fail(`cannot reach the supervisor broker (${e.message})`));
s.on('data', (d) => {
  for (const line of lines(d)) {
    let m; try { m = JSON.parse(line); } catch { continue; }
    if (m.t === 'out') { const b = Buffer.from(m.d, 'base64'); if (rw.filter) held.push(b); else { streamedBytes += b.length; process.stdout.write(b); } }
    else if (m.t === 'err') process.stderr.write(Buffer.from(m.d, 'base64'));
    else if (m.t === 'exit') exitCode = Number.isInteger(m.code) ? m.code : 1;
  }
});
s.on('close', () => {
  let body = Buffer.concat(held);
  if (rw.filter && exitCode === 0) {
    try { body = applyShimFilter(body, rw.filter); } catch (e) { process.stderr.write(`gh (nano broker): ${e.message}\n`); exitCode = 1; body = Buffer.alloc(0); }
  }
  const note = viewCommentsNote(process.argv.slice(2), { exitCode, stdoutBytes: streamedBytes + body.length });
  if (note) process.stderr.write(note);
  // #435: flush BOTH streams (a pipe write is async) before exiting, so a large stderr
  // written right before the exit frame is never truncated.
  process.stdout.write(body, () => process.stderr.write('', () => process.exit(exitCode)));
});
