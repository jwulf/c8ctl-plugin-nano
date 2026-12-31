// Issue #678: the memory watchdog against the REAL macOS process table. A real `runAgentJob` harness leaves
// behind a grandchild whose parent has already exited, in a process group (and, in one case, a session) of its
// own, before the watchdog takes its first sample. Only the inherited job tag and the cwd link it to the run.
//
// Opt-in: NANO_MACOS_MEMORY_IT=1, set by the macOS CI job. Then nothing skips: another platform is a failure.
// It signals only processes it started: the limiter runs with a kill recorder that refuses anything else.
import './test-support/hermetic-service.mjs';
import { alive, waitDead } from './test-support/wait-dead.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createMemoryLimiter, parsePsTable, resolveMemoryLimitsConfig, tagOrphans, treeRssBytes } from './lib/memory-limits.mjs';
import { jobRunEnv } from './work/job-sweep.mjs';
import { runAgentJob } from './work/run-agent-job.mjs';

const skip = process.env.NANO_MACOS_MEMORY_IT === '1' ? false : 'set NANO_MACOS_MEMORY_IT=1 to run against the real macOS process table';
const MiB = 1024 ** 2;
const CEILING_MB = 300;
const HOG_MB = 500;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const psTable = () => parsePsTable(execFileSync('ps', ['-A', '-o', 'pid=,ppid=,pgid=,rss=,etime='], { encoding: 'utf8' }));

// Fork, leave the group, touch HOG_MB, report the pid, then wait. The parent exits at once. It ends by itself
// when the test's home is gone, or after three minutes, so cleanup never has to signal a recorded pid.
const hogSource = (home) => `
use POSIX ();
my ($name, $own) = @ARGV;
exit 0 if fork();
$own eq 'session' ? POSIX::setsid() : POSIX::setpgid(0, 0);
my $hog = 'x' x (${HOG_MB} * 1024 * 1024);
open(my $f, '>', "${home}/$name.tmp") or die; print $f $$; close $f; rename "${home}/$name.tmp", "${home}/$name.pid";
for (1 .. 900) { exit 0 unless -d "${home}"; select(undef, undef, undef, 0.2); }
`;

async function until(fn, what, ms = 30_000) {
  for (const end = Date.now() + ms; Date.now() < end;) { const v = fn(); if (v) return v; await sleep(50); }
  assert.fail(what());
}

/** A real harness run that leaves the hog behind, a same-shaped bystander, and a watchdog that has not sampled yet. */
async function start(t, { own, harnessStays }) {
  assert.equal(process.platform, 'darwin', 'NANO_MACOS_MEMORY_IT=1 needs macOS');
  const home = realpathSync(mkdtempSync(join(tmpdir(), 'nano-mem-it-')));
  t.after(() => rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 })); // ends every fixture
  const cwd = join(home, 'run-1');
  const outside = join(home, 'run-1-beside');
  mkdirSync(cwd); mkdirSync(outside);
  writeFileSync(join(home, 'hog.pl'), hogSource(home));
  writeFileSync(join(home, 'harness.sh'), `#!/bin/sh\nperl "${join(home, 'hog.pl')}" hog ${own}\n${harnessStays ? `while [ -d "${home}" ]; do sleep 0.2; done` : ''}\n`, { mode: 0o755 });
  const pidOf = (name) => (existsSync(join(home, `${name}.pid`)) ? Number(readFileSync(join(home, `${name}.pid`), 'utf8')) : 0);

  const ours = new Set();
  const refused = [];
  const limiter = createMemoryLimiter({
    // No timer tick: each test samples explicitly, after the hog's parent is gone.
    conf: { ...resolveMemoryLimitsConfig({ mode: 'watchdog' }, {}), reserve: '0', runCeiling: `${CEILING_MB}M`, intervalMs: 600_000 },
    registryDir: join(home, 'runs'),
    kill: (pid) => { if (!ours.has(pid)) { refused.push(pid); return; } try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } },
  });
  t.after(() => limiter.stop());

  const tag = `mem-it-${process.pid}-${own}`;
  // Same tag, same shape, over the ceiling, but outside the workspace: it must survive.
  spawn('perl', [join(home, 'hog.pl'), 'bystander', own], { cwd: outside, detached: true, stdio: 'ignore', env: { ...process.env, ...jobRunEnv(tag) } });
  let root = 0;
  const releases = [];
  const run = runAgentJob({ name: 'w', command: join(home, 'harness.sh') }, { jobKey: '1', variables: {} }, {
    runId: tag, cwd, lockedEnv: jobRunEnv(tag), memoryLimiter: limiter, deferMemoryRelease: releases, onSpawn: (pid) => { root = pid; }, timeoutMs: 120_000,
  });
  const failed = run.then((r) => `the harness ended: ${JSON.stringify(r)}`);
  let ended = '';
  failed.then((m) => { ended = m; });
  const hog = await until(() => pidOf('hog'), () => `the hog never started; ${ended}`);
  const bystander = await until(() => pidOf('bystander'), () => 'the bystander never started');

  const table = await until(() => { const now = psTable(); return now.find((p) => p.pid === hog)?.ppid === 1 && now; }, () => 'the hog was never reparented');
  const row = table.find((p) => p.pid === hog);
  assert.equal(row.pgid, hog, 'the hog leads a process group of its own');
  assert.ok(row.rssBytes > CEILING_MB * MiB, `the hog is over the ceiling (${row.rssBytes})`);
  assert.ok(!treeRssBytes(root, table).pids.includes(hog), 'neither parentage nor the process group links the hog to the run');
  ours.add(hog); ours.add(root);
  for (const p of treeRssBytes(root, table).pids) ours.add(p);
  return { limiter, run, releases, hog, bystander, refused };
}

async function assertEnforced({ limiter, hog, bystander, refused }) {
  const kills = await limiter.tick();
  assert.equal(kills.length, 1, 'exactly one run is over the ceiling');
  assert.equal(kills[0].reason, 'run ceiling');
  assert.ok(kills[0].bytes >= HOG_MB * MiB && kills[0].bytes < 2 * HOG_MB * MiB, `the hog is counted once (${kills[0].bytes})`);
  assert.ok(await waitDead(hog), 'the hog is dead');
  assert.deepEqual(refused, [], 'nothing outside the run was targeted');
  assert.ok(alive(bystander), 'a tagged process outside the workspace is untouched');
}

for (const own of ['group', 'session']) {
  test(`macOS: an unsampled grandchild in its own ${own} is counted and killed with its run (#678)`, { skip, timeout: 120_000 }, async (t) => {
    const s = await start(t, { own, harnessStays: true });
    await assertEnforced(s);
    const r = await s.run;
    assert.equal(r.ok, false);
    assert.match(r.error, /out-of-memory: run used .* \(run ceiling\)/);
    for (const release of s.releases) release();
  });
}

test('macOS: an unsampled grandchild is still enforced after the harness itself has exited (#678)', { skip, timeout: 120_000 }, async (t) => {
  const s = await start(t, { own: 'group', harnessStays: false });
  assert.equal((await s.run).ok, true);
  await assertEnforced(s);
  assert.match(s.releases[0].verdict(), /out-of-memory/);
  for (const release of s.releases) release();
});

test('macOS: no orphan of the host stays unreadable, so finished runs are still reclaimed (#678)', { skip, timeout: 60_000 }, async () => {
  assert.equal(process.platform, 'darwin', 'NANO_MACOS_MEMORY_IT=1 needs macOS');
  // One sample may race an exec; only an orphan unreadable in every sample would keep registrations for good.
  let stuck = null;
  for (let i = 0; i < 5 && (stuck === null || stuck.length); i++) {
    const table = await tagOrphans(psTable());
    const orphans = table.filter((p) => p.ppid === 1);
    assert.ok(orphans.length > 0, 'the host has orphans to read');
    const now = orphans.filter((p) => p.untraced).map((p) => p.pid);
    stuck = stuck === null ? now : stuck.filter((pid) => now.includes(pid));
    await sleep(200);
  }
  assert.deepEqual(stuck, []);
});
