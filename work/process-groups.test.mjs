// Issue #393: harness process groups are killed when the worker exits.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { procStartTime } from '../lib/cpu-affinity.mjs';
import { killAllProcessGroupsSync, liveProcessGroups, trackProcessGroup } from './liveness.mjs';
import { spawnZombie } from '../test-support/spawn-zombie.mjs';
import { alive, waitDead, zombie } from '../test-support/wait-dead.mjs';

const skip = process.platform === 'win32';

test('killAllProcessGroupsSync SIGKILLs every tracked group, descendants included', { skip }, async () => {
  const child = spawn('sh', ['-c', 'sleep 30 & echo $!; wait'], { detached: true, stdio: ['ignore', 'pipe', 'ignore'] });
  trackProcessGroup(child);
  const grandchild = await new Promise((r) => child.stdout.once('data', (d) => r(Number(String(d).trim()))));
  assert.ok(liveProcessGroups().includes(child.pid));
  const killed = killAllProcessGroupsSync();
  assert.deepEqual(killed, [child.pid]);
  assert.ok(await waitDead(grandchild), 'descendant must not outlive the worker');
  assert.equal(liveProcessGroups().length, 0);
});

test('a group whose processes all exited is forgotten (no recycled-pid kill)', { skip }, async () => {
  const child = spawn('sh', ['-c', 'exit 0'], { detached: true, stdio: 'ignore' });
  trackProcessGroup(child);
  await new Promise((r) => child.once('exit', r));
  await new Promise((r) => setImmediate(r));
  assert.ok(!liveProcessGroups().includes(child.pid));
});

test('process exit (e.g. a stuck force abort) kills the harness tree', { skip }, async () => {
  const mod = fileURLToPath(new URL('./liveness.mjs', import.meta.url));
  const script = `import(${JSON.stringify(mod)}).then(({ trackProcessGroup }) => {
    const { spawn } = require('node:child_process');
    const c = spawn('sh', ['-c', 'sleep 30 & echo $!; wait'], { detached: true, stdio: ['ignore', 'pipe', 'ignore'] });
    trackProcessGroup(c);
    c.stdout.once('data', (d) => { process.stdout.write(String(d)); process.exit(0); });
  });`;
  const r = spawnSync(process.execPath, ['-e', script], { encoding: 'utf8', timeout: 10_000 });
  const grandchild = Number(r.stdout.trim());
  assert.ok(grandchild > 0, r.stderr);
  assert.ok(await waitDead(grandchild), 'descendant survived the worker exit');
});

// PTY sessions: node-pty setsid()s the child, so pid == pgid. A fake factory that
// spawns a detached shell reproduces that; the grandchild must die on timeout and
// when the leader exits on its own.
function fakePty(script) {
  return {
    spawn: () => {
      const child = spawn('sh', ['-c', script], { detached: true, stdio: ['ignore', 'pipe', 'ignore'] });
      return {
        pid: child.pid,
        onData: (fn) => child.stdout.on('data', fn),
        onExit: (fn) => child.once('exit', (code, signal) => fn({ exitCode: code, signal })),
        write: () => {},
        kill: () => { try { child.kill('SIGHUP'); } catch { /* gone */ } },
      };
    },
  };
}

test('spawnCapturePty kills the PTY process group (grandchild) on timeout', { skip }, async () => {
  const { spawnCapturePty } = await import('./capture/pipe.mjs');
  const res = await spawnCapturePty({ command: 'sh', ptyFactory: fakePty('trap "" HUP; sleep 30 & echo $!; wait'), timeoutMs: 800 });
  assert.equal(res.timedOut, true);
  const grandchild = Number(String(res.stdout).trim());
  assert.ok(grandchild > 1);
  assert.ok(await waitDead(grandchild), 'PTY grandchild must not survive a timeout');
});

test('spawnCapturePty reaps a PTY grandchild left behind when the leader exits', { skip }, async () => {
  const { spawnCapturePty } = await import('./capture/pipe.mjs');
  const res = await spawnCapturePty({ command: 'sh', ptyFactory: fakePty('sleep 30 & echo $!'), timeoutMs: 10_000 });
  const grandchild = Number(String(res.stdout).trim());
  assert.ok(grandchild > 1);
  assert.ok(await waitDead(grandchild), 'PTY grandchild must not outlive its session leader');
});

test('spawnCapturePty with a pre-aborted signal still observes the leader exit (tracker releases the pgid)', { skip }, async () => {
  const { spawnCapturePty } = await import('./capture/pipe.mjs');
  const ac = new AbortController();
  ac.abort();
  let pid = 0;
  const res = await spawnCapturePty({ command: 'sh', ptyFactory: fakePty('sleep 30'), abortSignal: ac.signal, onSpawn: (p) => { pid = p; } });
  assert.equal(res.aborted, true);
  assert.ok(await waitDead(pid));
  const end = Date.now() + 3000;
  while (liveProcessGroups().includes(pid) && Date.now() < end) await new Promise((r) => setTimeout(r, 50));
  assert.ok(!liveProcessGroups().includes(pid), 'a pre-aborted PTY group must not stay tracked');
});

test('spawnCapturePty timeout SIGTERMs the group first and waits for its cleanup (NANO_KILL_GRACE_MS)', { skip }, async () => {
  const { mkdtempSync, readFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'pg-'));
  const marker = join(dir, 'cleaned');
  try {
    const res = await spawnCapturePtyGrace(`trap 'sleep 0.3; echo ok > ${marker}; exit 0' TERM; sleep 30 & wait`);
    assert.equal(res.timedOut, true);
    // The run settles only after the graceful cleanup ran, so the marker exists now.
    assert.equal(readFileSync(marker, 'utf8').trim(), 'ok');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('spawnCapturePty: output written during the SIGTERM grace reaches the timeout result', { skip }, async () => {
  const res = await spawnCapturePtyGrace(`trap 'echo final-sentinel; exit 0' TERM; sleep 30 & wait`);
  assert.equal(res.timedOut, true);
  assert.match(res.stdout, /final-sentinel/);
});

async function spawnCapturePtyGrace(script) {
  const { spawnCapturePty } = await import('./capture/pipe.mjs');
  return spawnCapturePty({ command: 'sh', ptyFactory: fakePty(script), timeoutMs: 500 });
}

// An abort that lands while a timed-out run is still shutting down (inside the
// SIGTERM grace) must settle as aborted, not as a retry-consuming timeout.
test('spawnCapturePty: an abort during timeout shutdown settles as aborted', { skip }, async () => {
  const { spawnCapturePty } = await import('./capture/pipe.mjs');
  const ac = new AbortController();
  const p = spawnCapturePty({ command: 'sh', ptyFactory: fakePty('trap "" TERM HUP; echo up; while :; do sleep 0.1; done'), timeoutMs: 300, abortSignal: ac.signal });
  setTimeout(() => ac.abort(), 700); // after the timeout fired, inside the 3s grace
  const res = await p;
  assert.equal(res.aborted, true);
  assert.equal(res.error, 'aborted');
  assert.equal(res.ok, false);
});

test('spawnCaptureOneShot: an abort during timeout shutdown settles as aborted', { skip }, async () => {
  const { spawnCaptureOneShot } = await import('./capture/pipe.mjs');
  const { killTree } = await import('./liveness.mjs');
  const ac = new AbortController();
  const p = spawnCaptureOneShot({ command: 'sh', args: ['-c', 'trap "" TERM; while :; do sleep 0.1; done'], detached: true, timeoutMs: 300, onTimeout: (c) => { killTree(c); }, abortSignal: ac.signal });
  setTimeout(() => ac.abort(), 700);
  const res = await p;
  assert.equal(res.aborted, true);
  assert.equal(res.error, 'aborted');
});

test('reflectAbort leaves a clean success and an un-aborted failure alone', async () => {
  const { reflectAbort } = await import('./liveness.mjs');
  const ac = new AbortController();
  const fail = { ok: false, timedOut: true, error: 'timed out' };
  assert.equal(reflectAbort(fail, ac.signal), fail);
  ac.abort();
  const ok = { ok: true, exitCode: 0 };
  assert.equal(reflectAbort(ok, ac.signal), ok);
  assert.equal(reflectAbort(fail, ac.signal).aborted, true);
});

test('reflectAbort settles a force-reaped success as aborted when the abort landed (#632)', async () => {
  const { reflectAbort } = await import('./liveness.mjs');
  const ac = new AbortController();
  const reaped = { ok: true, exitCode: null, signal: 'SIGKILL', forcedReap: true };
  assert.equal(reflectAbort(reaped, ac.signal), reaped, 'no abort: the reaped turn stays a success');
  ac.abort();
  const r = reflectAbort(reaped, ac.signal);
  assert.equal(r.ok, false);
  assert.equal(r.aborted, true);
  assert.equal(r.error, 'aborted');
  assert.equal(r.forcedReap, true);
});

// The second case delays the shell after it starts the child: a running shell reaps a child that exits, so
// the fixture must not depend on how fast the shell gets anywhere (issue #771).
// In the third, the hooks print a number (pid 1, never a zombie) that must not be taken for the child's pid (issue #834).
for (const [name, hooks] of [
  ['alive() treats a zombie as dead (Linux)', {}],
  ['alive() treats a zombie as dead when the shell is slow (Linux)', { delay: 'sleep 0.3' }],
  ['spawnZombie() ignores what its hooks print (Linux)', { before: 'echo 1', delay: 'echo 1' }],
]) {
  test(name, { skip: process.platform !== 'linux' }, async () => {
    const { pid, release } = await spawnZombie(hooks);
    let exit;
    let started;
    try {
      const end = Date.now() + 3000;
      while (!zombie(pid) && Date.now() < end) await new Promise((r) => setTimeout(r, 20));
      assert.ok(zombie(pid), 'child should be a zombie');
      assert.equal(alive(pid), false);
      started = procStartTime(pid);
      assert.ok(started, 'the zombie should have a start time');
    } finally { exit = await release(); }
    // A killed parent would leave the zombie to PID 1, which in a container may never reap it.
    assert.deepEqual(exit, { code: 0, signal: null }, 'the shell should reap its child and exit by itself');
    // The pid may already belong to a new process, so check that it is no longer that zombie, not that it is free.
    assert.notEqual(procStartTime(pid), started, 'the zombie should be reaped');
  });
}

// The child's pid can be recycled once the shell has reaped it, so a signal sent to that pid could hit an
// unrelated process: the fixture must end the child without one.
test('spawnZombie() never signals the child by pid (Linux)', { skip: process.platform !== 'linux' }, async (t) => {
  const kill = t.mock.method(process, 'kill');
  const { release } = await spawnZombie();
  await release();
  assert.deepEqual(kill.mock.calls.map((c) => c.arguments), []);
});

test('spawnZombie() gives up when the shell stalls before it prints the child pid (Linux)', { skip: process.platform !== 'linux' }, async () => {
  // `exec`: the stalled process is the one the fixture kills and reaps. A `sleep` run by the shell would outlive the kill.
  await assert.rejects(spawnZombie({ before: 'exec sleep 2', timeoutMs: 200 }), /did not print the child pid/);
});
