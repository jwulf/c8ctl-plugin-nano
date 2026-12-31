// A daemon upgrade detached with Ctrl-C while the old daemon still has several busy workers to stop
// (issue #768). Real daemons and the real CLI; only `nano work` is a stand-in. Every phase of the
// handoff takes longer in total than its budget, but no single step does, so the upgrade has to
// complete in the background.
import { daemonPidsForHome } from './test-support/hermetic-service.mjs'; // also: no real LaunchAgents/units
import { alive, waitDead } from './test-support/wait-dead.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { getSupervisorUpgradeProgressFile, readWorkerActivity } from './lib/supervisor-state.mjs';

// Under a supervised worker these name the HOST's supervisor; drop them before the plugin loads.
for (const k of Object.keys(process.env)) if (k.startsWith('NANO_SUPERVISOR_')) delete process.env[k];

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const WORKERS = ['w1', 'w2', 'w3'];
const STOP_MS = 2_500; // one admitted stop
const QUIESCE_BUDGET_MS = 5_000; // covers one stop, not three
const ACK_STEP_MS = 1_800; // worker n acks after n steps
const ACK_BUDGET_MS = 3_600; // covers one step, not three

async function until(what, fn, { timeoutMs = 40_000, detail = () => '' } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) assert.fail(`timed out waiting for ${what}\n${detail()}`);
    await sleep(50);
  }
}

test('an upgrade detached with Ctrl-C completes across several long admitted stops and slow acks (#768)', { skip: process.platform === 'win32' && 'the daemon upgrade is Unix-only' }, async (t) => {
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-sup-768-'));
  const entry = join(home, 'fake-entry.mjs');
  const vars = {
    C8CTL_NANO_HOME: home,
    C8CTL_NANO_ENTRY: entry,
    NANO_SUPERVISOR_MONITOR_MS: '80',
    NANO_SUPERVISOR_ADOPT_POLL_MS: '200',
    NANO_SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS: String(QUIESCE_BUDGET_MS),
    NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS: String(ACK_BUDGET_MS),
  };
  const saved = Object.keys(vars).map((k) => [k, process.env[k]]);
  Object.assign(process.env, vars);
  writeFileSync(join(home, 'config.json'), JSON.stringify({
    hires: { faker: { name: 'faker', rank: 'senior', command: 'true', model: '', capabilities: [] } },
  }));
  writeFileSync(entry, `
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
const [, sub, ...rest] = process.argv.slice(2);
const mod = await import(${JSON.stringify(pluginUrl)});
if (sub === 'work') {
  const file = process.env.NANO_SUPERVISOR_ACTIVITY_FILE;
  const n = Number(rest[rest.indexOf('--name') + 1].slice(1));
  const mark = (extra) => writeFileSync(file, JSON.stringify({ pid: process.pid, readyAt: Date.now(), signalReadyAt: Date.now(), jobs: [{ key: 'J' + n, type: 'faker:senior', since: Date.now() }], ...extra }));
  const watchdog = mod.installParentDeathWatchdog({ intervalMs: 100, parentPid: Number(process.env.NANO_SUPERVISOR_DAEMON_PID) });
  process.on('SIGTERM', () => setTimeout(() => process.exit(0), ${STOP_MS}));
  process.on('SIGUSR2', () => setTimeout(() => {
    if (watchdog.retarget(Number(readFileSync(file + '.upgrade', 'utf8').trim()))) mark({ watchdogPid: watchdog.watchedPid() });
  }, n * ${ACK_STEP_MS}));
  mkdirSync(dirname(file), { recursive: true });
  mark({});
  setInterval(() => {}, 1 << 30);
} else {
  await mod.commands.nano.handler([sub, ...rest], {}, {});
}
`);
  const mod = await import(pluginUrl);
  const workerPids = new Set();
  let cli = null;
  t.after(async () => {
    try { await mod.supervisorRequest({ op: 'stop', force: true }, { timeoutMs: 500, responseTimeoutMs: 6000 }); } catch { /* ignore */ }
    for (const pid of [...daemonPidsForHome(home), ...workerPids, cli?.pid]) if (pid) { try { process.kill(Number(pid), 'SIGKILL'); } catch { /* gone */ } }
    try { rmSync(mod.getSupervisorSocketPath(), { force: true }); } catch { /* ignore */ }
    for (const [k, v] of saved) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  });
  assert.ok(mod.getSupervisorStateFile().startsWith(home), 'the state home is isolated');

  const status = () => mod.supervisorRequest({ op: 'status' }, { timeoutMs: 500, responseTimeoutMs: 2000 }).catch(() => null);
  const logs = () => {
    const dir = join(home, 'logs', 'supervisor');
    try { return readdirSync(dir).map((f) => `--- ${f}\n${readFileSync(join(dir, f), 'utf8')}`).join('\n'); } catch { return '(no logs)'; }
  };
  const running = (s) => (s?.workers ?? []).filter((w) => w.state === 'running' && w.pid);

  const { pid: oldPid } = await mod.startSupervisorDaemon();
  for (const name of WORKERS) {
    const r = await mod.supervisorRequest({ op: 'add', profile: 'faker', name });
    assert.equal(r.ok, true, JSON.stringify(r));
  }
  const markerOf = (w) => readWorkerActivity(w.id);
  const before = await until('the workers to run', async () => {
    const r = running(await status());
    return r.length === WORKERS.length && r.every((w) => markerOf(w)?.pid === w.pid) && r;
  }, { detail: logs });
  for (const w of before) workerPids.add(w.pid);

  // Admitted before the upgrade: three stops, one after another.
  mod.supervisorRequest({ op: 'restart', target: 'all' }, { timeoutMs: 500, responseTimeoutMs: 60_000 }).catch(() => {});
  await sleep(200);

  let out = '';
  cli = spawn(process.execPath, [entry, 'nano', 'supervisor', 'upgrade'], { env: process.env, stdio: ['ignore', 'pipe', 'pipe'] });
  cli.stdout.on('data', (d) => { out += d; });
  cli.stderr.on('data', (d) => { out += d; });
  const cliExit = new Promise((r) => cli.once('exit', r));
  await until('the old daemon to quiesce', () => /quiescing for successor/.test(logs()), { detail: () => out + logs() });
  const quiescedAt = Date.now();
  cli.kill('SIGINT');
  assert.equal(await cliExit, 0, out);
  assert.match(out, /Detached — the daemon upgrade completes in the background/);
  assert.ok(alive(oldPid) && alive(before.at(-1).pid), 'detached while admitted stops are still pending');

  let sawIncomplete = false;
  let successorSince = null;
  const after = await until('the upgrade to settle on the successor', async () => {
    const s = await status();
    for (const w of running(s)) workerPids.add(w.pid);
    if (s?.upgrade?.state === 'incomplete') sawIncomplete = true;
    if (s?.daemon?.pid && s.daemon.pid !== oldPid) successorSince ??= Date.now();
    return successorSince && s && !s.upgrade && !alive(oldPid) && s;
  }, { detail: logs });
  const doneAt = Date.now();

  assert.ok(successorSince - quiescedAt > QUIESCE_BUDGET_MS, `the stops took longer than one quiesce budget (${successorSince - quiescedAt}ms)`);
  assert.ok(doneAt - successorSince > ACK_BUDGET_MS, `the acks took longer than one ack budget (${doneAt - successorSince}ms)`);
  assert.equal(sawIncomplete, false, 'the handoff is never reported incomplete');
  assert.doesNotMatch(logs(), /handoff INCOMPLETE|rolling back/);
  assert.ok(await waitDead(oldPid), 'the old daemon retired');
  assert.deepEqual(running(after).map((w) => w.id).sort(), WORKERS, 'the whole fleet is adopted');
  assert.ok(running(after).every((w) => alive(w.pid) && !before.some((b) => b.pid === w.pid)), 'every admitted restart finished');
  await until('the successor to remove the progress marker', () => !existsSync(getSupervisorUpgradeProgressFile()));
});
