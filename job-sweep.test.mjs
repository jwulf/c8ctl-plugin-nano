// Issue #560: graceful cancel + end-of-job and startup process sweeps.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync, existsSync, rmSync, realpathSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { killTree, killGraceFor, resolveKillGraceMs, DEFAULT_KILL_GRACE_MS, ABORT_KILL_GRACE_MAX_MS } from './work/liveness.mjs';
import {
  JOB_RUN_ENV, jobRunEnv, parsePsEnvTags, selectJobProcesses, selectStaleProcesses,
  sweepJobProcesses, sweepStaleJobProcesses, terminateProcesses, sweepSupported, describeSweep, listProcesses, listProcessesPs,
} from './work/job-sweep.mjs';

// Skip the live tests where process listing is not permitted (e.g. a sandbox that blocks `ps`).
const listed = sweepSupported() ? await listProcesses() : null;
const supported = Array.isArray(listed) && listed.length > 1;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// killTree unrefs its timers; with a fake child nothing else keeps the event loop alive,
// so hold a referenced timer until the promise settles (#560 review).
const keepAlive = async (p) => { const t = setInterval(() => {}, 1000); try { return await p; } finally { clearInterval(t); } };
const alive = (pid) => {
  try { process.kill(pid, 0); } catch (e) { return e.code === 'EPERM'; }
  // A zombie (killed, not yet reaped by its parent) is gone for our purposes.
  try { return !/\)\s+Z\s/.test(readFileSync(`/proc/${pid}/stat`, 'utf8')); } catch { return true; }
};
async function waitFor(fn, ms = 5000) {
  const end = Date.now() + ms;
  while (Date.now() < end) { if (fn()) return true; await sleep(50); }
  return fn();
}
const tmp = () => realpathSync(mkdtempSync(join(tmpdir(), 'nano-sweep-')));

// A harness that ignores SIGTERM, starts a setsid (detached) grandchild that
// sleeps, and a nohup background sleep; writes all pids to pids.json. Each
// descendant pid is also appended to pids.log the moment it is spawned, so
// teardown finds it even when startup fails or stalls before pids.json.
// Every fixture has a hard lifetime (issue #732): it exits after FIXTURE_LIFETIME_MS
// or as soon as the test process (NANO_SWEEP_TEST_PID) is gone, so a failed or
// timed-out test can never leave it running.
const FIXTURE_LIFETIME_MS = 60_000;
const FIXTURE_SLEEP_S = 60;
const LIFETIME = `setTimeout(()=>process.exit(0),${FIXTURE_LIFETIME_MS});setInterval(()=>{try{process.kill(Number(process.env.NANO_SWEEP_TEST_PID),0)}catch(e){if(e.code==="ESRCH")process.exit(0)}},1000);`;
const HARNESS = `
const { spawn, execSync } = require('node:child_process');
const fs = require('node:fs');
process.on('SIGTERM', () => {});
${LIFETIME}
const g = spawn(process.execPath, ['-e', 'process.on("SIGTERM",()=>{});' + ${JSON.stringify(LIFETIME)}], { detached: true, stdio: 'ignore' });
g.unref();
fs.appendFileSync('pids.log', g.pid + '\\n');
const n = execSync('nohup sleep ${FIXTURE_SLEEP_S} >/dev/null 2>&1 & echo $! | tee -a pids.log', { shell: '/bin/sh' }).toString().trim();
fs.writeFileSync('pids.json', JSON.stringify({ harness: process.pid, setsid: g.pid, nohup: Number(n) }));
`;
const fixtureEnv = (extra = {}) => ({ ...process.env, NANO_SWEEP_TEST_PID: String(process.pid), ...extra });

// Cleanup on every outcome (issue #732): SIGKILL every fixture pid (and those
// listed in <ws>/pids.json, <ws>/pids.log and <root>/orphan.pid), then remove the temp root.
function cleanupOnExit(t, root, ws) {
  const pids = new Set();
  t.after(() => {
    const files = [ws && join(ws, 'pids.json'), ws && join(ws, 'pids.log'), join(root, 'orphan.pid')].filter(Boolean);
    for (const file of files) {
      try {
        const txt = readFileSync(file, 'utf8');
        const vals = file.endsWith('.json') ? Object.values(JSON.parse(txt)) : txt.split(/\s+/);
        for (const v of vals) if (Number(v) > 0) pids.add(Number(v));
      } catch { /* not written */ }
    }
    for (const pid of pids) {
      try { process.kill(pid, 'SIGKILL'); } catch (e) { if (e.code !== 'ESRCH' && e.code !== 'EPERM') throw e; }
    }
    rmSync(root, { recursive: true, force: true });
  });
  return (child) => { if (child?.pid) pids.add(child.pid); return child; };
}

function startHarness(dir, runId) {
  const child = spawn(process.execPath, ['-e', HARNESS], { cwd: dir, detached: true, stdio: 'ignore', env: fixtureEnv(jobRunEnv(runId)) });
  return child;
}

test('resolveKillGraceMs: default, override, invalid', () => {
  assert.equal(resolveKillGraceMs({}), DEFAULT_KILL_GRACE_MS);
  assert.equal(resolveKillGraceMs({ NANO_KILL_GRACE_MS: '2500' }), 2500);
  assert.equal(resolveKillGraceMs({ NANO_KILL_GRACE_MS: '0' }), 0);
  assert.equal(resolveKillGraceMs({ NANO_KILL_GRACE_MS: 'x' }), DEFAULT_KILL_GRACE_MS);
});

test('killTree sends SIGTERM to the group first, SIGKILL only after the grace', async () => {
  const calls = [];
  const child = { pid: 4242, exitCode: null, signalCode: null, kill: () => {} };
  killTree(child, { graceMs: 50, kill: (pid, sig) => { if (sig !== 0) calls.push([pid, sig]); }, platform: 'linux' });
  assert.deepEqual(calls, [[-4242, 'SIGTERM']]);
  await sleep(100);
  assert.deepEqual(calls, [[-4242, 'SIGTERM'], [-4242, 'SIGKILL']]);
});

test('killTree never sends SIGKILL to a harness that exited on SIGTERM', { skip: !supported }, async () => {
  const dir = tmp();
  const child = spawn('/bin/sh', ['-c', 'trap "echo TERM > got-term; exit 0" TERM; while :; do sleep 0.05; done'], { cwd: dir, detached: true, stdio: 'ignore' });
  await sleep(300);
  const sigs = [];
  killTree(child, { graceMs: 300, kill: (pid, sig) => { sigs.push(sig); process.kill(pid, sig); } });
  await waitFor(() => child.exitCode != null || child.signalCode != null);
  await sleep(500);
  assert.equal(readFileSync(join(dir, 'got-term'), 'utf8').trim(), 'TERM');
  assert.equal(child.signalCode, null, 'exited by itself, not killed');
  // The final group SIGKILL finds no process (ESRCH): nothing received it.
  assert.equal(sigs[0], 'SIGTERM');
  rmSync(dir, { recursive: true, force: true });
});

test('end-of-job sweep kills setsid, nohup and SIGTERM-ignoring processes; outsiders untouched', { skip: !supported, timeout: 30000 }, async (t) => {
  const root = tmp();
  const ws = join(root, 'run-abc');
  const track = cleanupOnExit(t, root, ws);
  const sibling = join(root, 'run-abc-sibling');
  mkdirSync(ws); mkdirSync(sibling);
  const runId = 'run-1234';
  const harness = track(startHarness(ws, runId));
  assert.ok(await waitFor(() => existsSync(join(ws, 'pids.json'))), 'harness started');
  await sleep(200);
  const pids = JSON.parse(readFileSync(join(ws, 'pids.json'), 'utf8'));
  // Outsiders: a similar tag, and a cwd sharing the workspace path prefix (orphaned, untagged).
  const outTag = track(spawn('sleep', [String(FIXTURE_SLEEP_S)], { detached: true, stdio: 'ignore', env: { ...process.env, [JOB_RUN_ENV]: `${runId}0` } }));
  const outCwd = track(spawn('sleep', [String(FIXTURE_SLEEP_S)], { cwd: sibling, detached: true, stdio: 'ignore' }));
  // An untagged orphan working INSIDE the workspace: matched by cwd.
  track(spawn('/bin/sh', ['-c', `(sleep ${FIXTURE_SLEEP_S} & echo $! > ../orphan.pid) ; exit 0`], { cwd: ws, detached: true, stdio: 'ignore', env: { ...process.env, [JOB_RUN_ENV]: '' } }));
  await sleep(300);

  const started = Date.now();
  const sweep = await sweepJobProcesses({ runId, workspaceDirs: [ws], graceMs: 500 });
  for (const pid of [pids.harness, pids.setsid, pids.nohup]) {
    assert.ok(await waitFor(() => !alive(pid), 2000), `pid ${pid} gone`);
  }
  assert.ok(Date.now() - started < 500 * 3 + 3000, 'within the grace period plus a margin');
  const killed = sweep.killed.map((k) => k.pid);
  assert.ok(killed.includes(pids.setsid), 'setsid grandchild reported');
  assert.ok(killed.includes(pids.nohup), 'nohup process reported');
  assert.ok(killed.includes(pids.harness), 'SIGTERM-ignoring harness reported');
  assert.ok(sweep.killed.length >= 4, 'cwd-matched orphan reported too');
  assert.ok(sweep.forced >= 1, 'the SIGTERM-ignoring grandchild needed SIGKILL');
  assert.match(describeSweep(sweep, 'job 1:'), /process sweep killed/);
  assert.ok(alive(outTag.pid), 'similar tag untouched');
  assert.ok(alive(outCwd.pid), 'prefix-sharing cwd untouched');
  assert.ok(alive(process.pid));
});

test('cancel (killTree) + sweep kill setsid, nohup and SIGTERM-ignoring processes; outsiders untouched', { skip: !supported, timeout: 30000 }, async (t) => {
  const root = tmp();
  const ws = join(root, 'run-abc');
  const track = cleanupOnExit(t, root, ws);
  const sibling = join(root, 'run-abc-sibling');
  mkdirSync(ws); mkdirSync(sibling);
  const runId = 'run-1234';
  const harness = track(startHarness(ws, runId));
  assert.ok(await waitFor(() => existsSync(join(ws, 'pids.json'))), 'harness started');
  await sleep(200);
  const pids = JSON.parse(readFileSync(join(ws, 'pids.json'), 'utf8'));
  // Outsiders: a similar tag, and a cwd sharing the workspace path prefix (orphaned, untagged).
  const outTag = track(spawn('sleep', [String(FIXTURE_SLEEP_S)], { detached: true, stdio: 'ignore', env: { ...process.env, [JOB_RUN_ENV]: `${runId}0` } }));
  const outCwd = track(spawn('sleep', [String(FIXTURE_SLEEP_S)], { cwd: sibling, detached: true, stdio: 'ignore' }));
  // An untagged orphan working INSIDE the workspace: matched by cwd.
  track(spawn('/bin/sh', ['-c', `(sleep ${FIXTURE_SLEEP_S} & echo $! > ../orphan.pid) ; exit 0`], { cwd: ws, detached: true, stdio: 'ignore', env: { ...process.env, [JOB_RUN_ENV]: '' } }));
  await sleep(300);

  const started = Date.now();
  killTree(harness, { graceMs: 500 });
  const sweep = await sweepJobProcesses({ runId, workspaceDirs: [ws], graceMs: 500 });
  for (const pid of [pids.harness, pids.setsid, pids.nohup]) {
    assert.ok(await waitFor(() => !alive(pid), 2000), `pid ${pid} gone`);
  }
  assert.ok(Date.now() - started < 500 * 3 + 3000, 'within the grace period plus a margin');
  const killed = sweep.killed.map((k) => k.pid);
  assert.ok(killed.includes(pids.setsid), 'setsid grandchild reported');
  assert.ok(sweep.forced >= 1, 'the SIGTERM-ignoring grandchild needed SIGKILL');
  assert.match(describeSweep(sweep, 'job 1:'), /process sweep killed/);
  assert.ok(alive(outTag.pid), 'similar tag untouched');
  assert.ok(alive(outCwd.pid), 'prefix-sharing cwd untouched');
  assert.ok(alive(process.pid));
});

test('startup sweep kills a tagged leftover whose worker is gone', { skip: !supported, timeout: 30000 }, async (t) => {
  const dead = spawn(process.execPath, ['-e', '0']);
  await new Promise((r) => dead.on('exit', r));
  const root = tmp();
  const track = cleanupOnExit(t, root);
  // An existing run dir under root: on macOS (flattened ps -E env) the tag
  // needs a cwd inside the run workspaces to corroborate it.
  const runDir = join(root, 'w', 'run-old');
  mkdirSync(runDir, { recursive: true });
  const left = track(spawn('sleep', [String(FIXTURE_SLEEP_S)], { cwd: runDir, detached: true, stdio: 'ignore', env: { ...process.env, ...jobRunEnv('old-run', dead.pid) } }));
  const keep = track(spawn('sleep', [String(FIXTURE_SLEEP_S)], { detached: true, stdio: 'ignore', env: { ...process.env, ...jobRunEnv('other-live-run', process.pid) } }));
  await sleep(300);
  const r = await sweepStaleJobProcesses({ runsRoot: root, activeRunIds: new Set(['other-live-run']), graceMs: 500 });
  assert.ok(await waitFor(() => !alive(left.pid), 3000), 'leftover killed');
  assert.ok(r.killed.some((k) => k.pid === left.pid));
  assert.ok(alive(keep.pid), 'an active run is kept');
});

test('selection is exact: tag and path-prefix collisions do not match', () => {
  const procs = [
    { pid: 10, ppid: 1, comm: 'a', cwd: '/r/run-1', runTag: null },
    { pid: 11, ppid: 1, comm: 'b', cwd: '/r/run-10', runTag: null },
    { pid: 12, ppid: 1, comm: 'c', cwd: '/x', runTag: 'id' },
    { pid: 13, ppid: 1, comm: 'd', cwd: '/x', runTag: 'id2' },
    { pid: 14, ppid: 1, comm: 'e', cwd: '/r/run-1/sub', runTag: null },
    { pid: 99, ppid: 1, comm: 'worker', cwd: '/r/run-1', runTag: null },
    { pid: 100, ppid: 99, comm: 'git', cwd: '/r/run-1', runTag: null },
  ];
  const got = selectJobProcesses(procs, { runId: 'id', workspaceDirs: ['/r/run-1'], selfPid: 99, realpath: (p) => p }).map((p) => p.pid);
  assert.deepEqual(got.sort(), [10, 12, 14]);
  // A flattened (ambiguous) tag needs a cwd inside the workspace.
  const amb = [
    { pid: 20, ppid: 1, comm: 'x', cwd: '/elsewhere', runTag: 'id', tagExact: false },
    { pid: 21, ppid: 1, comm: 'y', cwd: '/r/run-1/s', runTag: 'id', tagExact: false },
  ];
  assert.deepEqual(selectJobProcesses(amb, { runId: 'id', workspaceDirs: ['/r/run-1'], selfPid: 99, realpath: (p) => p }).map((p) => p.pid), [21]);
  assert.deepEqual(selectJobProcesses(amb, { runId: 'id', workspaceDirs: [], selfPid: 99, realpath: (p) => p }).map((p) => p.pid), []);
  const stale = selectStaleProcesses([
    { pid: 20, ppid: 1, cwd: '/root/w/run-gone/ws', runTag: null },
    { pid: 21, ppid: 1, cwd: '/root/w/run-here', runTag: null },
    { pid: 22, ppid: 1, cwd: '/rootx/w/run-gone', runTag: null },
  ], { runsRoot: '/root', selfPid: 5, exists: (p) => p === '/root/w/run-here' }).map((p) => p.pid);
  assert.deepEqual(stale, [20]);
});

test('parsePsEnvTags reads exact values only', () => {
  const cmds = new Map([[1, 'sleep 300'], [2, 'sleep']]);
  const m = parsePsEnvTags(`  1 sleep 300 FOO=1 ${JOB_RUN_ENV}=abc NANO_JOB_OWNER=7\n  2 sleep X${JOB_RUN_ENV}=abc\n`, cmds);
  assert.deepEqual(m.get(1), { runTag: 'abc', owner: '7' });
  assert.equal(m.has(2), false);
});

test('sweep is a no-op on unsupported platforms', async () => {
  const r = await sweepJobProcesses({ runId: 'x', platform: 'win32' });
  assert.deepEqual(r.killed, []);
  assert.equal(r.supported, false);
});

test('stale sweep: a deleted cwd inside a still-existing run dir is NOT stale (#560 review)', () => {
  const stale = selectStaleProcesses([
    { pid: 30, ppid: 1, cwd: '/root/w/run-live/tmp/x', cwdDeleted: true, runTag: null },
    { pid: 31, ppid: 1, cwd: '/root/w/run-gone/tmp', cwdDeleted: true, runTag: null },
  ], { runsRoot: '/root', selfPid: 5, exists: (p) => p === '/root/w/run-live' }).map((p) => p.pid);
  assert.deepEqual(stale, [31]);
});

test('macOS listing asks ps for the environment with -E (not -e, which only selects all)', async () => {
  const calls = [];
  const run = async (cmd, args) => {
    calls.push([cmd, args]);
    if (cmd === 'ps' && args.includes('pid=,ppid=,lstart=,comm=')) return '  7 1 Wed Dec 17 06:17:12 2026 sleep\n';
    if (cmd === 'ps' && args.includes('-AEww')) return `  7 sleep 300 ${JOB_RUN_ENV}=r1 NANO_JOB_OWNER=3\n`;
    if (cmd === 'ps') return '  7 sleep 300\n';
    return '';
  };
  const out = await listProcessesPs({ run });
  assert.equal(out[0].start, 'Wed Dec 17 06:17:12 2026');
  const envCall = calls.find(([c, a]) => c === 'ps' && a.includes('-AEww'));
  assert.ok(envCall[1].some((a) => /^-[A-Za-z]*E/.test(a)), `ps env call must pass -E: ${envCall[1]}`);
  assert.equal(out[0].runTag, 'r1');
});

test('sweepJobProcesses uses ONE deadline across rounds', async () => {
  let n = 0;
  const list = () => [{ pid: 1000 + (n++), ppid: 1, comm: 'f', cwd: '/x', runTag: 'id' }];
  const alive = new Set();
  const kill = (pid, sig) => { if (sig === 'SIGTERM') alive.add(pid); if (sig === 0 && !alive.has(pid)) { const e = new Error('x'); e.code = 'ESRCH'; throw e; } if (sig === 'SIGKILL') alive.delete(pid); };
  const t0 = Date.now();
  const r = await sweepJobProcesses({ runId: 'id', list, kill, selfPid: 5, platform: 'linux', graceMs: 150, rounds: 3 });
  assert.ok(r.killed.length >= 1, "first round always runs");
  assert.ok(Date.now() - t0 < 300, `took ${Date.now() - t0}ms; rounds must share one 150ms deadline`);
});

test('killTree returns a promise that settles once the child exits', async () => {
  const { EventEmitter } = await import('node:events');
  const child = Object.assign(new EventEmitter(), { pid: 4343, exitCode: null, signalCode: null, kill: () => {} });
  let done = false;
  let groupAlive = true;
  const esrch = () => { const e = new Error('ESRCH'); e.code = 'ESRCH'; return e; };
  const p = killTree(child, { graceMs: 10_000, pollMs: 5, kill: (pid, sig) => { if (sig === 0 && !groupAlive) throw esrch(); }, platform: 'linux' }).then(() => { done = true; });
  await sleep(20);
  assert.equal(done, false);
  child.exitCode = 0; child.emit('exit', 0, null);
  await sleep(20);
  assert.equal(done, false, 'the shell exiting is not enough while its group lives');
  groupAlive = false;
  await keepAlive(p);
  assert.equal(done, true);
});

const esrchErr = () => { const e = new Error('ESRCH'); e.code = 'ESRCH'; return e; };

test('parsePsEnvTags: a tag mentioned only in the ARGUMENTS is not a tag (#560 review)', () => {
  const argv = `node -e /* ${JOB_RUN_ENV}=sample */`;
  const cmds = new Map([[9, argv], [10, 'sleep 1']]);
  const m = parsePsEnvTags(`  9 ${argv} HOME=/x\n 10 sleep 1 ${JOB_RUN_ENV}=real NANO_JOB_OWNER=4\n`, cmds);
  assert.equal(m.has(9), false);
  assert.deepEqual(m.get(10), { runTag: 'real', owner: '4' });
});

test('parsePsEnvTags fails closed when the environment cannot be separated', () => {
  // No plain command, or one that is not a prefix of the -E line: untagged.
  assert.equal(parsePsEnvTags(`  9 sleep 1 ${JOB_RUN_ENV}=a NANO_JOB_OWNER=1\n`).has(9), false);
  assert.equal(parsePsEnvTags(`  9 sleep 1 ${JOB_RUN_ENV}=a NANO_JOB_OWNER=1\n`, new Map([[9, 'sleep 2']])).has(9), false);
  assert.equal(parsePsEnvTags(`  9 sleepy ${JOB_RUN_ENV}=a\n`, new Map([[9, 'sleep']])).has(9), false);
});

test('stale sweep: a tag without a valid owner never marks a process stale (fail closed)', () => {
  const stale = selectStaleProcesses([
    { pid: 40, ppid: 1, cwd: '/elsewhere', runTag: 'x', owner: null },
    { pid: 41, ppid: 1, cwd: '/elsewhere', runTag: 'x', owner: 'abc' },
  ], { runsRoot: '/root', selfPid: 5, exists: () => true });
  assert.deepEqual(stale, []);
});

test('macOS listing runs async and shares one bounded timeout', async () => {
  const seen = [];
  const run = async (cmd, args, t) => { seen.push(t); return ''; };
  const p = listProcessesPs({ run, timeoutMs: 0 });
  assert.ok(p instanceof Promise);
  await p;
  assert.equal(seen.length, 4);
  for (const t of seen) assert.ok(t >= 500 && t <= 10_000, String(t));
});

test('sweepJobProcesses counts listing time against the deadline', async () => {
  let calls = 0;
  const list = async ({ timeoutMs }) => { calls += 1; assert.ok(timeoutMs <= 100); await sleep(120); return [{ pid: 2000 + calls, ppid: 1, comm: 'f', cwd: '/x', runTag: 'id' }]; };
  const kill = (pid, sig) => { if (sig === 0) throw esrchErr(); };
  const r = await sweepJobProcesses({ runId: 'id', list, kill, selfPid: 5, platform: 'linux', graceMs: 100, rounds: 3 });
  assert.equal(calls, 1, 'no second listing after the deadline passed');
  assert.equal(r.killed.length, 1);
});

test('terminateProcesses never signals a reused pid (start identity revalidated)', async () => {
  const sigs = [];
  let ident = 'A';
  const kill = (pid, sig) => { if (sig !== 0) sigs.push([pid, sig]); };
  // Target ignores SIGTERM; before SIGKILL its pid is reused (identity changes).
  const p = terminateProcesses([{ pid: 77, comm: 'x', start: 'A' }], { graceMs: 60, pollMs: 10, kill, identify: async () => ident });
  await sleep(20);
  ident = 'B';
  const r = await p;
  assert.deepEqual(sigs, [[77, 'SIGTERM']]);
  assert.equal(r.forced, 0);
});

test('terminateProcesses skips a target whose identity is unknown or already changed', async () => {
  const sigs = [];
  const kill = (pid, sig) => { if (sig !== 0) sigs.push([pid, sig]); else throw esrchErr(); };
  await terminateProcesses([{ pid: 78, start: null }, { pid: 79, start: 'A' }, { pid: 80, start: 'C' }], { graceMs: 0, kill, identify: async (pid) => (pid === 80 ? 'C' : 'Z') });
  assert.deepEqual(sigs, [[80, 'SIGTERM']]);
});

test('killTree retires escalation once the group is gone (no SIGKILL to a reused group id)', async () => {
  const sigs = [];
  let alive = true;
  const child = { pid: 5151, exitCode: null, signalCode: null, kill: () => {} };
  const p = killTree(child, { graceMs: 80, pollMs: 5, platform: 'linux', kill: (pid, sig) => { if (sig === 0) { if (!alive) throw esrchErr(); return; } sigs.push(sig); } });
  await sleep(20);
  alive = false; // group gone; a later group could reuse the id
  await keepAlive(p);
  await sleep(120);
  assert.deepEqual(sigs, ['SIGTERM']);
});

test('killTree wait is bounded by grace + settle even if the group never dies', async () => {
  const child = { pid: 5252, exitCode: null, signalCode: null, kill: () => {} };
  const t0 = Date.now();
  await keepAlive(killTree(child, { graceMs: 30, settleMs: 30, pollMs: 5, platform: 'linux', kill: () => {} }));
  assert.ok(Date.now() - t0 < 500);
});

test('killGraceFor caps the grace once the abort signal fired', () => {
  const ac = new AbortController();
  assert.equal(killGraceFor(ac.signal, { NANO_KILL_GRACE_MS: '60000' }), 60000);
  ac.abort();
  assert.equal(killGraceFor(ac.signal, { NANO_KILL_GRACE_MS: '60000' }), ABORT_KILL_GRACE_MAX_MS);
  assert.equal(killGraceFor(ac.signal, { NANO_KILL_GRACE_MS: '100' }), 100);
});

// --- #560 review round 4: cancellation stays live through reaping and sweeping ---

const immortal = () => {
  const alive = new Set();
  const kill = (pid, sig) => {
    if (sig === 0) { if (!alive.has(pid)) throw esrchErr(); return; }
    if (sig === 'SIGTERM') alive.add(pid); // ignores SIGTERM
    if (sig === 'SIGKILL') alive.delete(pid);
  };
  return { alive, kill };
};

test('killTree: an abort DURING a long grace shortens it to the abort cap', async () => {
  const sigs = [];
  const ac = new AbortController();
  const child = { pid: 5353, exitCode: null, signalCode: null, kill: () => {} };
  const p = killTree(child, { graceMs: 60_000, settleMs: 10, pollMs: 5, platform: 'linux', abortSignal: ac.signal, kill: (pid, sig) => { if (sig !== 0) sigs.push(sig); } });
  const t0 = Date.now();
  ac.abort();
  await keepAlive(p);
  const took = Date.now() - t0;
  assert.deepEqual(sigs, ['SIGTERM', 'SIGKILL']);
  assert.ok(took <= ABORT_KILL_GRACE_MAX_MS + 1_000, `took ${took}ms; the abort must cap the remaining grace`);
});

test('sweepJobProcesses: an abort DURING the sweep shortens its deadline', async () => {
  const { kill } = immortal();
  const ac = new AbortController();
  const list = () => [{ pid: 4242, ppid: 1, comm: 'x', cwd: '/x', runTag: 'id' }];
  const t0 = Date.now();
  const p = sweepJobProcesses({ runId: 'id', list, kill, selfPid: 5, platform: 'linux', graceMs: 60_000, abortSignal: ac.signal, abortDeadline: () => Date.now() + 100 });
  await sleep(30);
  ac.abort();
  const r = await p;
  assert.ok(Date.now() - t0 < 2_000, `took ${Date.now() - t0}ms`);
  assert.equal(r.forced, 1, 'the SIGTERM-ignoring target is SIGKILLed inside the shortened deadline');
});

test('sweepJobProcesses: a child forked during the grace is caught by the reserved final scan', async () => {
  const { alive, kill: k0 } = immortal();
  const kill = (pid, sig) => { if (pid === 6001 && sig === 'SIGTERM') forked = true; return k0(pid, sig); };
  // The parent ignores SIGTERM and forks a tagged child while the grace runs;
  // the only listings after that are the final scan.
  let calls = 0;
  let forked = false;
  const list = () => {
    calls += 1;
    const procs = [{ pid: 6001, ppid: 1, comm: 'p', cwd: '/x', runTag: 'id' }];
    if (forked) procs.push({ pid: 6002, ppid: 6001, comm: 'c', cwd: '/x', runTag: 'id' });
    return procs;
  };
  const r = await sweepJobProcesses({ runId: 'id', list, kill, selfPid: 5, platform: 'linux', graceMs: 200, rounds: 1 });
  assert.ok(calls >= 2, 'a final scan ran after the termination round');
  assert.deepEqual(r.killed.map((k) => k.pid).sort(), [6001, 6002]);
  assert.equal(alive.size, 0, 'nothing survives');
  void forked;
});

test('terminateProcesses bounds identity probes by the remaining deadline and runs them in parallel', async () => {
  const { kill } = immortal();
  const seen = [];
  const identify = async (pid, { timeoutMs }) => { seen.push(timeoutMs); await sleep(50); return 'S'; };
  const targets = Array.from({ length: 20 }, (_, i) => ({ pid: 7000 + i, start: 'S' }));
  const t0 = Date.now();
  const r = await terminateProcesses(targets, { graceMs: 100, pollMs: 10, kill, identify });
  const took = Date.now() - t0;
  assert.equal(r.forced, 20);
  assert.ok(took < 600, `took ${took}ms; 40 serial 50ms probes would take 2s`);
  assert.ok(seen.every((t) => t <= 100), 'each probe gets at most the remaining deadline');
});

test('startup sweep accepts a live active-run getter', async () => {
  const { kill } = immortal();
  const list = () => [{ pid: 8001, ppid: 1, comm: 'x', cwd: '/x', runTag: 'run-live', owner: String(process.pid) }];
  const r = await sweepStaleJobProcesses({ runsRoot: '/nope', activeRunIds: () => new Set(['run-live']), list, kill, platform: 'linux', graceMs: 0 });
  assert.equal(r.killed.length, 0);
});

test('sweepStaleJobProcesses: a child forked during the grace is caught by a re-scan (#560 review)', async () => {
  const { alive, kill: k0 } = immortal();
  let forked = false;
  // Owner pid 999999 is gone (k0 throws for unknown pids), so both are stale.
  const kill = (pid, sig) => { if (pid === 6101 && sig === 'SIGTERM') forked = true; return k0(pid, sig); };
  const list = () => {
    const procs = [];
    if (alive.has(6101)) procs.push({ pid: 6101, ppid: 1, comm: 'p', cwd: '/x', runTag: 'run-old', owner: '999999' });
    if (forked && alive.has(6102)) procs.push({ pid: 6102, ppid: 6101, comm: 'c', cwd: '/x', runTag: 'run-old', owner: '999999' });
    return procs;
  };
  alive.add(6101); alive.add(6102);
  const r = await sweepStaleJobProcesses({ runsRoot: '/nope', list, kill, platform: 'linux', graceMs: 200 });
  assert.deepEqual(r.killed.map((k) => k.pid).sort(), [6101, 6102]);
  assert.ok(!alive.has(6102), 'the forked child is killed');
});

test('host harness: a secretRef named NANO_JOB_RUN/NANO_JOB_OWNER cannot override the job tags (#560 review)', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  // secretEnv is spread AFTER lockedEnv into the harness env, so the tags must be reapplied last in it.
  assert.match(src, /secretEnv: \{ \.\.\.resolved, \.\.\.jobC8ctlEnv, \.\.\.\(isContainer \? \{\} : jobRunEnv\(runId\)\) \}/);
});

test('selectStaleProcesses: a flattened-env (ps -E) tag alone never marks a process stale (#560 review)', () => {
  const cmds = new Map([[9, 'sleep 1']]);
  const tags = parsePsEnvTags(`  9 sleep 1 NOTE=example ${JOB_RUN_ENV}=old-run NANO_JOB_OWNER=999999\n`, cmds);
  const t = tags.get(9);
  const base = { pid: 9, ppid: 1, runTag: t.runTag, owner: t.owner, tagExact: false };
  const kill = () => { const e = new Error('x'); e.code = 'ESRCH'; throw e; };
  assert.deepEqual(selectStaleProcesses([{ ...base, cwd: '/home/u' }], { runsRoot: '/r', selfPid: 5, kill }), []);
  assert.equal(selectStaleProcesses([{ ...base, cwd: '/r/ns/run-x' }], { runsRoot: '/r', selfPid: 5, kill, exists: () => true }).length, 1);
  assert.equal(selectStaleProcesses([{ ...base, tagExact: undefined, cwd: '/home/u' }], { runsRoot: '/r', selfPid: 5, kill }).length, 1);
});

test('spawnCaptureOneShot settles after the leader exits even when an escaped child holds the pipes (#560 review)', { skip: process.platform === 'win32' }, async () => {
  const { spawnCaptureOneShot } = await import('./work/capture/pipe.mjs');
  const prev = process.env.NANO_EXIT_CLOSE_GRACE_MS;
  process.env.NANO_EXIT_CLOSE_GRACE_MS = '200';
  try {
    const started = Date.now();
    const r = await spawnCaptureOneShot({
      command: 'sh', args: ['-c', 'sleep 30 & echo done; exit 0'], detached: true,
      onTimeout: (child) => killTree(child, { graceMs: 200 }),
    });
    assert.equal(r.ok, true);
    assert.equal(r.exitCode, 0);
    assert.equal(r.leftoverPipeHolders, true);
    assert.match(r.stdout, /done/);
    assert.ok(Date.now() - started < 10_000);
  } finally {
    if (prev === undefined) delete process.env.NANO_EXIT_CLOSE_GRACE_MS; else process.env.NANO_EXIT_CLOSE_GRACE_MS = prev;
  }
});

test('terminateProcesses counts a SIGTERMed zombie as terminated, not forced', async () => {
  const sent = [];
  const kill = (pid, sig) => { if (sig) sent.push(sig); };
  const r = await terminateProcesses([{ pid: 91, comm: 'z' }], { graceMs: 200, pollMs: 10, kill, zombie: async () => true });
  assert.equal(r.forced, 0);
  assert.equal(r.terminated, 1);
  assert.ok(!sent.includes('SIGKILL'));
});

test('terminateProcesses signals each target right after its own identity check', async () => {
  const order = [];
  let releaseSlow;
  const slow = new Promise((r) => { releaseSlow = r; });
  const identify = async (pid) => { if (pid === 2002) await slow; order.push(`id:${pid}`); return 'S'; };
  const kill = (pid, sig) => { if (sig === 'SIGTERM') { order.push(`term:${pid}`); if (pid === 1001) releaseSlow(); } else if (sig === 0) throw Object.assign(new Error('gone'), { code: 'ESRCH' }); };
  await terminateProcesses([{ pid: 1001, start: 'S' }, { pid: 2002, start: 'S' }], { graceMs: 100, pollMs: 10, kill, identify, zombie: async () => false });
  assert.deepEqual(order, ['id:1001', 'term:1001', 'id:2002', 'term:2002']);
});

test('killTree keeps the event loop alive until the group is reaped (no other handles)', async () => {
  const { spawnSync } = await import('node:child_process');
  const url = new URL('./work/liveness.mjs', import.meta.url).href;
  const script = `import { killTree } from ${JSON.stringify(url)};
const child = { pid: 424242, exitCode: null, signalCode: null, kill() {} };
await killTree(child, { graceMs: 50, settleMs: 50, pollMs: 10, kill: () => {} });
console.log('settled');`;
  const r = spawnSync(process.execPath, ['--input-type=module', '-e', script], { encoding: 'utf8', timeout: 10_000 });
  assert.match(r.stdout, /settled/);
});

test('selectStaleProcesses matches the PHYSICAL cwd of a symlinked runs root', async () => {
  const { selectStaleProcesses } = await import('./work/job-sweep.mjs');
  const realpath = (p) => (p === '/home/link/agent-runs' ? '/data/real/agent-runs' : p);
  const stale = selectStaleProcesses([
    { pid: 4242, ppid: 1, cwd: '/data/real/agent-runs/ns/run-gone/sub' },
  ], { runsRoot: '/home/link/agent-runs', selfPid: 99, exists: () => false, realpath });
  assert.deepEqual(stale.map((p) => [p.pid, p.reason]), [[4242, 'deleted-workspace']]);
});

test('groupHasLiveMember: zombie-only group is not live; unknown elsewhere', async () => {
  const { groupHasLiveMember } = await import('./work/liveness.mjs');
  const root = mkdtempSync(join(tmpdir(), 'proc-'));
  try {
    const mk = (pid, state, pgrp) => { mkdirSync(join(root, String(pid))); writeFileSync(join(root, String(pid), 'stat'), `${pid} (a b) ${state} 1 ${pgrp} ${pgrp} 0`); };
    mk(10, 'Z', 7); mk(11, 'Z', 7); mk(12, 'S', 9);
    assert.equal(groupHasLiveMember(7, { platform: 'linux', procRoot: root }), false);
    assert.equal(groupHasLiveMember(9, { platform: 'linux', procRoot: root }), true);
    assert.equal(groupHasLiveMember(5, { platform: 'linux', procRoot: root }), null);
    assert.equal(groupHasLiveMember(7, { platform: 'darwin', procRoot: root }), null);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('killTree settles a zombie-only group without waiting for the grace', async () => {
  const sent = [];
  const kill = (pid, sig) => { sent.push(sig); };
  const child = { pid: 777, exitCode: null, signalCode: null, once() {}, kill() {} };
  const t0 = Date.now();
  await killTree(child, { graceMs: 5000, settleMs: 5000, pollMs: 10, kill, platform: 'linux', groupHasLive: () => false });
  assert.ok(Date.now() - t0 < 1000);
  assert.ok(!sent.includes('SIGKILL'));
});
