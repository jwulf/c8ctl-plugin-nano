#!/usr/bin/env node
// nano gh broker shim client (issue #433). Holds NO credential: forwards argv,
// stdin and cwd to the supervisor's per-job broker socket and relays
// stdout/stderr/exit code. Files named by --body-file/-F (issue/pr) and
// `api --input` are read HERE, inside the sandbox, and sent as stdin, so the
// supervisor never reads a host path on the agent's behalf.
import { connect } from 'node:net';
import { readFileSync } from 'node:fs';

const sock = process.env.NANO_GH_BROKER_SOCK;
const argv = process.argv.slice(2);
if (!sock) { process.stderr.write('gh (nano broker): NANO_GH_BROKER_SOCK is unset; GitHub access is brokered by the nano supervisor\n'); process.exit(1); }

const fileFlags = argv[0] === 'api' ? ['--input'] : (argv[0] === 'issue' || argv[0] === 'pr') ? ['-F', '--body-file'] : [];
let stdinData = null;
const out = [];
for (let i = 0; i < argv.length; i++) {
  const t = argv[i];
  const eq = t.startsWith('--') ? t.indexOf('=') : -1;
  const name = eq > 0 ? t.slice(0, eq) : t;
  if (fileFlags.includes(name)) {
    const val = eq > 0 ? t.slice(eq + 1) : argv[i + 1];
    if (eq < 0) i++;
    if (val !== undefined && val !== '-') {
      if (stdinData !== null) { process.stderr.write('gh (nano broker): only one file/stdin argument is supported\n'); process.exit(1); }
      try { stdinData = readFileSync(val); } catch (e) { process.stderr.write(`gh (nano broker): cannot read ${val}: ${e.message}\n`); process.exit(1); }
    }
    out.push(name, '-');
    continue;
  }
  out.push(t);
}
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
