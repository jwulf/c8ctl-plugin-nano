// #459: a busy supervised worker whose stdout/stderr are pipes into the daemon
// that spawned it must survive that daemon exiting after a rolling upgrade
// handoff. Real processes: a "predecessor daemon" spawns a chatty worker with
// piped stdio, SIGUSR2s it (the upgrade retarget), then exits. Without the
// detach the worker's next write hits EPIPE and it dies silently (the control
// case reproduces the field failure); with it the worker keeps serving and its
// output lands in its own log file.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, existsSync, writeFileSync, rmSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { installDaemonStdioDetach } from './worker-stdio.mjs';

const moduleUrl = pathToFileURL(join(import.meta.dirname, 'worker-stdio.mjs')).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const alive = (pid) => { try { process.kill(pid, 0); return true; } catch { return false; } };

function runScenario({ withFix }) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-459-'));
  const logFile = join(dir, 'worker.log');
  const pidFile = join(dir, 'worker.pid');
  const worker = join(dir, 'worker.mjs');
  writeFileSync(worker, `
    import { writeFileSync } from 'node:fs';
    ${withFix ? `import { installDaemonStdioDetach } from ${JSON.stringify(moduleUrl)};
    const s = installDaemonStdioDetach({ logFile: ${JSON.stringify(logFile)}, maxBytes: 1 << 20 });` : 'const s = null;'}
    process.on('SIGUSR2', () => { s?.detach('daemon upgrade'); });
    writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
    let n = 0;
    setInterval(() => { process.stdout.write('tick ' + (n++) + '\\n'); process.stderr.write('err ' + n + '\\n'); }, 20);
    setTimeout(() => process.exit(0), 4000);
  `);
  const daemon = join(dir, 'daemon.mjs');
  writeFileSync(daemon, `
    import { spawn } from 'node:child_process';
    import { existsSync } from 'node:fs';
    const c = spawn(process.execPath, [${JSON.stringify(worker)}], { stdio: ['ignore', 'pipe', 'pipe'], detached: true });
    c.stdout.resume(); c.stderr.resume(); c.unref();
    const wait = setInterval(() => {
      if (!existsSync(${JSON.stringify(pidFile)})) return;
      clearInterval(wait);
      setTimeout(() => { process.kill(c.pid, 'SIGUSR2'); setTimeout(() => process.exit(0), 100); }, 200);
    }, 10);
  `);
  return { dir, logFile, pidFile, daemon };
}

async function scenario(withFix) {
  const sc = runScenario({ withFix });
  const d = spawn(process.execPath, [sc.daemon], { stdio: 'ignore' });
  await new Promise((r) => d.on('exit', r));
  const pid = Number(readFileSync(sc.pidFile, 'utf8'));
  await sleep(1000);
  const survived = alive(pid);
  if (survived) { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
  const log = existsSync(sc.logFile) ? readFileSync(sc.logFile, 'utf8') : '';
  rmSync(sc.dir, { recursive: true, force: true });
  return { survived, log };
}

test('#459 control: a chatty worker on daemon pipes dies once the predecessor exits', { skip: process.platform === 'win32' }, async () => {
  const { survived } = await scenario(false);
  assert.equal(survived, false, 'reproduces the field failure (EPIPE kills the worker)');
});

test('#459: a busy worker survives the predecessor daemon exiting and keeps logging', { skip: process.platform === 'win32' }, async () => {
  const { survived, log } = await scenario(true);
  assert.equal(survived, true, 'worker must survive the predecessor exiting');
  assert.match(log, /output detached from the spawning daemon's pipes/);
  assert.match(log, /tick \d+/);
  assert.match(log, /err \d+/);
});

test('#459: EPIPE on stdout detaches instead of crashing (no retarget seen)', () => {
  const { EventEmitter } = { EventEmitter: class { constructor() { this.l = {}; } on(e, f) { (this.l[e] ||= []).push(f); } emit(e, a) { (this.l[e] || []).forEach((f) => f(a)); } } };
  const out = new EventEmitter(); out.write = () => true;
  const written = [];
  const h = installDaemonStdioDetach({ logFile: '/x.log', maxBytes: 10, streams: [out], createRing: () => ({ write: (b) => written.push(String(b)), close() {} }) });
  out.emit('error', Object.assign(new Error('write EPIPE'), { code: 'EPIPE' }));
  assert.equal(h.detached(), true);
  assert.match(h.reason(), /EPIPE/);
  out.write('after\n');
  assert.ok(written.some((x) => x === 'after\n'));
  assert.equal(h.detach(), false, 'idempotent');
});

test('#459: no ringed log path (direct-file stdio) — upgrade detach keeps the original writes', () => {
  const orig = () => true;
  const out = { write: orig, on() {} };
  const s = installDaemonStdioDetach({ logFile: null, streams: [out] });
  assert.equal(s.detach('daemon upgrade'), false);
  assert.equal(out.write, orig);
  assert.equal(s.detached(), false);
});

test('#459: two rings sharing a log path follow each other\'s rotation (no writes into a dead inode)', async () => {
  const { createLogRing } = await import('./supervisor-log-ring.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'nano-459r-'));
  const f = join(dir, 'w.log');
  try {
    const a = createLogRing(f, 64);
    const b = createLogRing(f, 64);
    for (let i = 0; i < 20; i++) { a.write(`a${i}-xxxxxxxx\n`); b.write(`b${i}-xxxxxxxx\n`); }
    a.write('A-LAST\n'); b.write('B-LAST\n');
    // Both last lines must be in the live pair (primary + .1), never in a
    // renamed-away inode that a later rotation deleted.
    const live = readFileSync(f, 'utf8') + (existsSync(`${f}.1`) ? readFileSync(`${f}.1`, 'utf8') : '');
    assert.match(live, /A-LAST/);
    assert.match(live, /B-LAST/);
    assert.match(readFileSync(f, 'utf8'), /B-LAST/);
    a.close(); b.close();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
