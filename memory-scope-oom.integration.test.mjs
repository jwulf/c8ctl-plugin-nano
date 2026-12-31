// Whole-run OOM kill in a REAL systemd user scope (issue
// https://github.com/jwulf/c8ctl-plugin-nano/issues/677). memory-limits.test.mjs covers the logic with a
// fake launcher and fake cgroup files; this proves, against the kernel and a real `systemd --user`
// manager, that the scope wrapper's own shell can write memory.oom.group on its delegated scope before
// the harness starts, and that an OOM in one child then kills every process of the run.
//
// Opt-in: runs only with NANO_SYSTEMD_IT=1 on Linux with a `systemd-run --user` that enforces MemoryMax
// (the CI `systemd-it` job). With NANO_SYSTEMD_IT_REQUIRED=1 (CI) a missing facility fails instead of skipping.
//
// Safe beside a live fleet: its scopes live in a slice of this process only, never in the fleet's
// nano-agents.slice (allocating there could reach the fleet's shared limit and OOM-kill a real agent), and
// it signals only its own processes. It uses its own probe because the real one (probeSystemdScope) sets
// properties on the fleet's slice.
import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import {
  createMemoryLimiter, resolveLauncherBins, resolveMemoryLimitsConfig, systemdScopeArgs, wrapCommandLineInScope,
} from './lib/memory-limits.mjs';

const MiB = 1024 ** 2;
const CEILING = 256 * MiB;
// No dash in the name: `nano-x.slice` would nest under `nano.slice`, the parent of the fleet's slice.
const TEST_SLICE = `nanooomit${process.pid}.slice`;
const REQUIRED = process.env.NANO_SYSTEMD_IT_REQUIRED === '1';

/** Why the test cannot run here, or null. Never checks that memory.oom.group is writable: that is under test. */
function unavailable() {
  if (process.platform !== 'linux') return 'not Linux';
  if (process.env.NANO_SYSTEMD_IT !== '1') return 'set NANO_SYSTEMD_IT=1 to run against the real systemd --user manager';
  const script = 'while IFS= read -r l; do case "$l" in 0::*) cat "/sys/fs/cgroup${l#0::}/memory.max";; esac; done < /proc/self/cgroup';
  const r = spawnSync('systemd-run', [...systemdScopeArgs({ ceilingBytes: CEILING, slice: TEST_SLICE }), 'sh', '-c', script], { encoding: 'utf8', timeout: 20_000 });
  if (r.error || r.status !== 0) return `systemd-run --user --scope does not work here (${r.error?.message || r.stderr.trim() || `exit ${r.status}`})`;
  if (r.stdout.trim() !== String(CEILING)) return `no memory delegation: memory.max of the scope is ${r.stdout.trim() || 'absent'}, expected ${CEILING}`;
  return null;
}
const why = unavailable();
// REQUIRED never overrides the opt-in: it only makes the first test below fail when the others skip.
const skip = why || false;
// The slice is this process's own and holds only this test's scopes.
after(() => { if (process.platform === 'linux' && process.env.NANO_SYSTEMD_IT === '1') spawnSync('systemctl', ['--user', 'stop', TEST_SLICE], { timeout: 20_000, stdio: 'ignore' }); });

// The run: `harness` reports its own cgroup as its first action, starts `sleeper` in its own session, and
// `hog`, which waits for the go file and then allocates past the ceiling. A harness that outlives its hog
// writes `survived`. SIGTERM is ignored throughout, so systemd's own stop-on-OOM policy (which sends SIGTERM
// first) cannot pass for the kernel's group kill.
const HARNESS = `
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
const [mode, dir] = process.argv.slice(2);
process.on('SIGTERM', () => {});
setTimeout(() => process.exit(3), 60_000); // never outlive a broken test
if (mode === 'harness') {
  const cgroup = readFileSync('/proc/self/cgroup', 'utf8').split('\\n').find((l) => l.startsWith('0::')).slice(3);
  const read = (f) => readFileSync(join('/sys/fs/cgroup', cgroup, f), 'utf8').trim();
  const report = { cgroup, oomGroup: read('memory.oom.group'), memoryMax: read('memory.max') };
  const child = (m, detached) => spawn(process.execPath, [process.argv[1], m, dir], { stdio: 'ignore', detached });
  const sleeper = child('sleeper', true);
  const hog = child('hog', false);
  hog.on('exit', (code, signal) => { writeFileSync(join(dir, 'survived'), JSON.stringify({ code, signal })); process.exit(0); });
  writeFileSync(join(dir, 'report.tmp'), JSON.stringify({ ...report, pids: { harness: process.pid, sleeper: sleeper.pid, hog: hog.pid } }));
  renameSync(join(dir, 'report.tmp'), join(dir, 'report.json'));
} else if (mode === 'hog') {
  const held = [];
  // Slow enough for the worker's 200ms poll to see the scope close to its ceiling before the kill.
  setInterval(() => {
    if (!existsSync(join(dir, 'go'))) return;
    if (held.length * 4 >= ${(2 * CEILING) / MiB}) process.exit(0); // the ceiling was not enforced
    held.push(Buffer.alloc(4 * 1024 * 1024, 1));
  }, 50);
}
`;

async function until(what, fn, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

/** Alive and not a zombie. */
function running(pid) {
  try { return !/^State:\s+Z/m.test(readFileSync(`/proc/${pid}/status`, 'utf8')); } catch { return false; }
}

/** Run the harness through runAgentJob with a cgroup-mode limiter; `armed: false` drops the in-scope arming. */
async function startRun(t, { armed }) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-oom-it-'));
  const script = join(dir, 'harness.mjs');
  writeFileSync(script, HARNESS);
  const writes = [];
  const limiter = createMemoryLimiter({
    conf: resolveMemoryLimitsConfig({ mode: 'cgroup', reserve: '0', runCeiling: `${CEILING / MiB}M`, intervalMs: 200 }, {}),
    registryDir: join(dir, 'runs'),
    probe: () => ({ ok: true }), // unavailable() already probed, without touching the fleet's slice
    slice: TEST_SLICE,
    // The worker also sets memory.oom.group once it has found the scope. Refuse that write (and any
    // cgroup.kill), so what the test observes can only come from the in-scope arming and the kernel.
    writeFile: (path, ...rest) => {
      if (String(path).startsWith('/sys/fs/cgroup/')) { writes.push(path); throw Object.assign(new Error('refused by the test'), { code: 'EACCES' }); }
      return writeFileSync(path, ...rest);
    },
  });
  assert.equal(limiter.mode, 'cgroup');
  assert.equal(limiter.budget.ceilingBytes, CEILING);
  const memoryLimiter = armed ? limiter : {
    ...limiter,
    wrapHost: (line) => wrapCommandLineInScope(line, {
      ceilingBytes: CEILING, slice: TEST_SLICE, unit: `nano-run-unarmed-${process.pid}-${Date.now().toString(36)}`, oomArm: ':;',
      bins: resolveLauncherBins(), launcherXdg: process.env.XDG_RUNTIME_DIR ?? null,
    }),
  };
  let report = null;
  const abort = new AbortController();
  const { runAgentJob } = await import('./work/run-agent-job.mjs');
  const done = runAgentJob(
    { name: 'oom-it', command: `'${process.execPath}' '${script}' harness '${dir}'` },
    { jobKey: '1', type: 'oom-it', variables: {} },
    { memoryLimiter, cwd: dir, timeoutMs: 90_000, abortSignal: abort.signal, engineGuardRoot: join(dir, 'engine-guard') },
  );
  t.after(async () => {
    abort.abort();
    for (const pid of Object.values(report?.pids ?? {})) {
      // Only a process still running this test's own script.
      try { if (readFileSync(`/proc/${pid}/cmdline`, 'utf8').includes(script)) process.kill(pid, 'SIGKILL'); } catch { /* gone */ }
    }
    await done.catch(() => {});
    limiter.stop();
    spawnSync('chmod', ['-R', 'u+w', dir]); // the engine guard copy is a read-only directory
    rmSync(dir, { recursive: true, force: true });
  });
  const early = done.then((r) => { throw new Error(`the run ended before its harness reported: ${JSON.stringify(r)}`); });
  early.catch(() => {});
  await Promise.race([early, until('the harness report', () => existsSync(join(dir, 'report.json')))]);
  report = JSON.parse(readFileSync(join(dir, 'report.json'), 'utf8'));
  // Before anything is allocated: the run is in the test's own top-level slice, outside the fleet's.
  assert.match(report.cgroup, new RegExp(`/${TEST_SLICE.replace('.', '\\.')}/nano-run-[^/]+\\.scope$`));
  assert.doesNotMatch(report.cgroup, /\/nano(-agents)?\.slice\//);
  assert.equal(report.memoryMax, String(CEILING), 'the scope carries the run ceiling');
  return { dir, report, done, writes, scopeDir: join('/sys/fs/cgroup', report.cgroup), go: () => writeFileSync(join(dir, 'go'), '') };
}

test('a systemd user scope with memory delegation is available when it is required', { skip: !REQUIRED && 'NANO_SYSTEMD_IT_REQUIRED is not 1' }, () => {
  assert.equal(why, null);
});

test('issue #677: memory.oom.group is armed before the harness starts, and an OOM in a child kills the whole run', { skip, timeout: 120_000 }, async (t) => {
  const run = await startRun(t, { armed: true });
  assert.equal(run.report.oomGroup, '1', 'memory.oom.group=1 is the first thing the harness sees');
  for (const [name, pid] of Object.entries(run.report.pids)) assert.ok(running(pid), `${name} runs before the OOM`);
  // The worker must have found the scope (its refused write shows that), or it could not report the OOM.
  await until('the worker to resolve the scope', () => run.writes.length > 0);

  run.go();
  const result = await run.done;
  assert.ok(!existsSync(join(run.dir, 'survived')), 'the harness did not outlive its OOM-killed child');
  await until('every process of the run to be gone', () => !Object.values(run.report.pids).some(running), 15_000);
  await until('the scope to be collected', () => !existsSync(run.scopeDir), 15_000);
  assert.equal(result.ok, false);
  assert.match(result.error, /^out-of-memory: run used .* limit 0\.3 GB \(run ceiling\)/);
  assert.doesNotMatch(result.stderr, /could not arm memory\.oom\.group/);
  assert.deepEqual(run.writes, [join(run.scopeDir, 'memory.oom.group')], 'the kernel killed the run, not the worker (no cgroup.kill)');
});

test('control: without the in-scope arming the same OOM kills only the child', { skip, timeout: 120_000 }, async (t) => {
  const run = await startRun(t, { armed: false });
  assert.equal(run.report.oomGroup, '0');
  run.go();
  await run.done;
  assert.deepEqual(JSON.parse(readFileSync(join(run.dir, 'survived'), 'utf8')), { code: null, signal: 'SIGKILL' });
});
