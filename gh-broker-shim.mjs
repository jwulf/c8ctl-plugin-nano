#!/usr/bin/env node
// nano gh broker shim client (issue #433). Holds NO credential: forwards argv,
// stdin and cwd to the supervisor's per-job broker socket and relays
// stdout/stderr/exit code. Files named by --body-file/-F (issue/pr) and
// `api --input` are read HERE, inside the sandbox, and sent as stdin, so the
// supervisor never reads a host path on the agent's behalf.
import { connect } from 'node:net';
import { readFileSync } from 'node:fs';
import { shimRewriteFiles } from './gh-broker.mjs';

const sock = process.env.NANO_GH_BROKER_SOCK;
const argv = process.argv.slice(2);
if (!sock) { process.stderr.write('gh (nano broker): NANO_GH_BROKER_SOCK is unset; GitHub access is brokered by the nano supervisor\n'); process.exit(1); }

const rw = shimRewriteFiles(argv);
if (rw.error) { process.stderr.write(`gh (nano broker): ${rw.error}\n`); process.exit(1); }
let stdinData = null;
if (rw.file !== null) {
  try { stdinData = readFileSync(rw.file); } catch (e) { process.stderr.write(`gh (nano broker): cannot read ${rw.file}: ${e.message}\n`); process.exit(1); }
}
const out = rw.argv;
const wantsStdin = stdinData === null && out.some((a, i) => (a === '-' && i > 0) || /=@-$/.test(a));
if (wantsStdin) { try { stdinData = readFileSync(0); } catch { stdinData = Buffer.alloc(0); } }

const s = connect(sock);
let buf = '';
let exitCode = 1;
s.on('connect', () => s.write(`${JSON.stringify({ argv: out, cwd: process.cwd(), env: { GH_REPO: process.env.GH_REPO, GH_HOST: process.env.GH_HOST }, stdin: stdinData ? stdinData.toString('base64') : null })}\n`));
s.on('error', (e) => { process.stderr.write(`gh (nano broker): cannot reach the supervisor broker (${e.message})\n`); process.exit(1); });
s.on('data', (d) => {
  buf += d.toString('utf8');
  let i;
  while ((i = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, i); buf = buf.slice(i + 1);
    let m; try { m = JSON.parse(line); } catch { continue; }
    if (m.t === 'out') process.stdout.write(Buffer.from(m.d, 'base64'));
    else if (m.t === 'err') process.stderr.write(Buffer.from(m.d, 'base64'));
    else if (m.t === 'exit') exitCode = Number.isInteger(m.code) ? m.code : 1;
  }
});
s.on('close', () => { process.stdout.write('', () => process.exit(exitCode)); });
