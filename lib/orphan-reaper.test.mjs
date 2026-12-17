import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { findProcessesUnder, isPathInside, killProcessesUnder, parseLsofCwd } from './orphan-reaper.mjs';
import { killTree } from '../work/liveness.mjs';

test('isPathInside matches the dir and children only', () => {
  assert.ok(isPathInside('/a/run-1', '/a/run-1'));
  assert.ok(isPathInside('/a/run-1/x (deleted)', '/a/run-1'));
  assert.ok(!isPathInside('/a/run-10', '/a/run-1'));
});

test('parseLsofCwd', () => {
  assert.deepEqual(parseLsofCwd('p12\nfcwd\nn/x/y\np13\nn/z\n'), [{ pid: 12, cwd: '/x/y' }, { pid: 13, cwd: '/z' }]);
});

test('killProcessesUnder kills and logs only processes inside the dir', () => {
  const killed = []; const logs = [];
  const res = killProcessesUnder('/runs/run-1', {
    _listCwds: () => [{ pid: 100, cwd: '/runs/run-1/sub' }, { pid: 101, cwd: '/runs/run-2' }, { pid: process.pid, cwd: '/runs/run-1' }],
    includeCommand: true, _kill: (pid, sig) => killed.push([pid, sig]), _command: () => 'dub test', _cwdOf: () => '/runs/run-1/sub', _startTimeOf: () => '7', logger: { warn: (m) => logs.push(m) },
  });
  assert.deepEqual(res, [100]);
  assert.deepEqual(killed, [[100, 'SIGKILL']]);
  assert.match(logs[0], /killed orphan pid 100 .*dub test/);
});

test('killProcessesUnder skips candidates whose identity or cwd changed since discovery', () => {
  const killed = [];
  const starts = new Map([[100, ['1', '1']], [101, ['1', '2']], [102, ['1', '1']], [103, ['1', '1']]]);
  const res = killProcessesUnder('/runs/run-1', {
    _listCwds: () => [100, 101, 102, 103].map((pid) => ({ pid, cwd: '/runs/run-1' })),
    _startTimeOf: (pid) => starts.get(pid).shift(),
    _cwdOf: (pid) => ({ 100: '/runs/run-1/a', 101: '/runs/run-1', 102: '/elsewhere', 103: null })[pid],
    _kill: (pid) => killed.push(pid), _command: () => '', logger: null,
  });
  assert.deepEqual(res, [100]); // 101 reused pid, 102 moved out, 103 unverifiable
  assert.deepEqual(killed, [100]);
});

test('killTree sends SIGTERM then SIGKILL after the grace', async () => {
  const sent = [];
  killTree({ pid: 42 }, { graceMs: 10, settleMs: 10, _kill: (pid, sig) => { if (sig !== 0) sent.push([pid, sig]); } });
  if (process.platform === 'win32') return;
  assert.deepEqual(sent, [[-42, 'SIGTERM']]);
  await new Promise((r) => setTimeout(r, 30));
  assert.deepEqual(sent, [[-42, 'SIGTERM'], [-42, 'SIGKILL']]);
});

test('real orphan in a run dir is found and killed', { skip: process.platform !== 'linux' }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'orph-'));
  const child = spawn('sleep', ['30'], { cwd: dir, detached: true, stdio: 'ignore' });
  try {
    await new Promise((r) => setTimeout(r, 100));
    assert.ok(findProcessesUnder(dir).some((p) => p.pid === child.pid));
    const exited = new Promise((r) => child.on('exit', r));
    assert.ok(killProcessesUnder(dir, { logger: { warn() {} } }).includes(child.pid));
    await exited;
  } finally { try { child.kill('SIGKILL'); } catch {} rmSync(dir, { recursive: true, force: true }); }
});

test('killTree resolves only after the child exits, not right after SIGTERM', { skip: process.platform === 'win32' }, async () => {
  const { EventEmitter } = await import('node:events');
  const child = Object.assign(new EventEmitter(), { pid: 77, exitCode: null, signalCode: null });
  let done = false;
  const sent = [];
  let groupGone = false;
  const esrch = () => Object.assign(new Error('ESRCH'), { code: 'ESRCH' });
  const keepAlive = setInterval(() => {}, 1000); // the fake child owns no handles
  const p = killTree(child, { graceMs: 1000, _kill: (pid, sig) => { if (sig === 0) { if (groupGone) throw esrch(); return; } sent.push(sig); } }).then(() => { done = true; });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(done, false);
  child.emit('exit', 0, 'SIGTERM');
  // The shell exited but a group member is still cleaning up: keep waiting.
  await new Promise((r) => setTimeout(r, 120));
  assert.equal(done, false);
  groupGone = true;
  await p;
  clearInterval(keepAlive);
  assert.deepEqual(sent, ['SIGTERM']); // group gone within the grace: no SIGKILL
  const { awaitKill } = await import('../work/liveness.mjs');
  await awaitKill(child);
});

test('killTree escalates to SIGKILL and settles when the child ignores SIGTERM', { skip: process.platform === 'win32' }, async () => {
  const sent = [];
  const keepAlive = setInterval(() => {}, 1000); // the fake child owns no handles; keep the loop alive
  try {
    await killTree({ pid: 43, exitCode: null, signalCode: null }, { graceMs: 10, settleMs: 10, _kill: (pid, sig) => { if (sig !== 0) sent.push(sig); } });
  } finally { clearInterval(keepAlive); }
  assert.deepEqual(sent, ['SIGTERM', 'SIGKILL']);
});

test('killTree keeps SIGKILL escalation when the shell exits on SIGTERM but the group survives', { skip: process.platform === 'win32' }, async () => {
  const { EventEmitter } = await import('node:events');
  const child = Object.assign(new EventEmitter(), { pid: 78, exitCode: null, signalCode: null });
  const sent = [];
  let groupGone = false;
  const keepAlive = setInterval(() => {}, 1000);
  try {
    const p = killTree(child, { graceMs: 80, settleMs: 500, _kill: (pid, sig) => {
      if (sig === 0) { if (groupGone) throw Object.assign(new Error('ESRCH'), { code: 'ESRCH' }); return; }
      sent.push(sig); if (sig === 'SIGKILL') groupGone = true;
    } });
    child.exitCode = 143; child.emit('exit', null, 'SIGTERM');
    await p;
  } finally { clearInterval(keepAlive); }
  assert.deepEqual(sent, ['SIGTERM', 'SIGKILL']);
});

test('removeRunTree does not reap processes through a symlinked target or ancestor', { skip: process.platform === 'win32' }, async () => {
  const { mkdirSync, symlinkSync, existsSync } = await import('node:fs');
  const { removeRunTree } = await import('./worker-namespace.mjs');
  const root = mkdtempSync(join(tmpdir(), 'orph-sym-'));
  const outside = join(root, 'outside'); mkdirSync(outside);
  const run = join(root, 'run'); mkdirSync(run);
  symlinkSync(outside, join(run, '.git'));
  const child = spawn('sleep', ['30'], { cwd: outside, detached: true, stdio: 'ignore' });
  try {
    await new Promise((r) => setTimeout(r, 150));
    const logs = [];
    const logger = { warn: (m) => logs.push(m) };
    removeRunTree(join(run, '.git', 'nano-tmp'), { root: join(run, '.git', 'nano-tmp'), killOrphans: true, logger });
    const link = join(root, 'link'); symlinkSync(outside, link);
    removeRunTree(link, { root: link, killOrphans: true, logger });
    assert.equal(child.exitCode, null);
    assert.equal(child.signalCode, null);
    assert.ok(!logs.some((m) => /killed orphan/.test(m)));
    assert.ok(existsSync(outside));
  } finally { try { child.kill('SIGKILL'); } catch {} rmSync(root, { recursive: true, force: true }); }
});

test('killProcessesUnder omits argv from the log when includeCommand is false', () => {
  const logs = [];
  killProcessesUnder('/runs/run-1', {
    includeCommand: false,
    _listCwds: () => [{ pid: 100, cwd: '/runs/run-1' }],
    _kill: () => {}, _command: () => 'tool --token s3cret', _cwdOf: () => '/runs/run-1', _startTimeOf: () => '7', logger: { warn: (m) => logs.push(m) },
  });
  assert.equal(logs.length, 1);
  assert.doesNotMatch(logs[0], /s3cret/);
});

test('killContainedOrphans refuses a symlinked target or ancestor (#393 review)', { skip: process.platform !== 'linux' }, async () => {
  const { symlinkSync, mkdirSync } = await import('node:fs');
  const { killContainedOrphans } = await import('./worker-namespace.mjs');
  const home = mkdtempSync(join(tmpdir(), 'orph-'));
  const prevHome = process.env.C8CTL_NANO_HOME; process.env.C8CTL_NANO_HOME = home;
  const base = join(home, 'agent-runs'); mkdirSync(base);
  const external = join(home, 'external'); mkdirSync(join(external, 'run-1'), { recursive: true });
  const child = spawn('sleep', ['30'], { cwd: join(external, 'run-1'), detached: true, stdio: 'ignore' });
  try {
    await new Promise((r) => setTimeout(r, 100));
    symlinkSync(join(external, 'run-1'), join(base, 'run-link'));
    symlinkSync(external, join(base, 'ns-link'));
    const log = { warn() {} };
    assert.deepEqual(killContainedOrphans(join(base, 'run-link'), { logger: log }), []);
    assert.deepEqual(killContainedOrphans(join(base, 'ns-link', 'run-1'), { logger: log }), []);
    assert.equal(child.exitCode, null);
    const exited = new Promise((r) => child.on('exit', r));
    assert.ok(killContainedOrphans(join(external, 'run-1'), { logger: log }).includes(child.pid));
    await exited;
  } finally {
    try { child.kill('SIGKILL'); } catch {}
    if (prevHome === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prevHome;
    rmSync(home, { recursive: true, force: true });
  }
});

test('displayCommand masks before truncating: a secret straddling the cut never leaks a prefix', async () => {
  const { displayCommand, COMMAND_DISPLAY_MAX } = await import('./orphan-reaper.mjs');
  const { createSecretMasker } = await import('./secret-mask.mjs');
  const secret = 'Zq9xK2mVr7Lp4Tn8Wc3Hy6Bd1Fg5Js0A';
  const masker = createSecretMasker({ values: [secret] });
  for (const offset of [10, 20, 30]) {
    const cmd = `${'x'.repeat(COMMAND_DISPLAY_MAX - offset)} --key ${secret} tail`;
    const out = displayCommand(cmd, { masker });
    assert.ok(out.length <= COMMAND_DISPLAY_MAX);
    for (let n = 6; n <= secret.length; n++) assert.ok(!out.includes(secret.slice(0, n)), `prefix of length ${n} leaked at offset ${offset}`);
  }
  // A GitHub-token shape (no known value) near the cut is masked too.
  const ghp = `ghp_${'a1B2c3D4e5'.repeat(4).slice(0, 36)}`;
  const out = displayCommand(`${'y'.repeat(COMMAND_DISPLAY_MAX - 15)} ${ghp}`, { masker: createSecretMasker() });
  assert.ok(!out.includes('ghp_a1B2'));
});

test('killProcessesUnder omits argv by default (truncation precedes job masking)', () => {
  const logs = [];
  killProcessesUnder('/runs/run-1', {
    _listCwds: () => [{ pid: 100, cwd: '/runs/run-1' }],
    _kill: () => {}, _command: () => 'tool --token s3cret', _cwdOf: () => '/runs/run-1', _startTimeOf: () => '7', logger: { warn: (m) => logs.push(m) },
  });
  assert.equal(logs.length, 1);
  assert.doesNotMatch(logs[0], /s3cret|tool/);
});

test('#393 review: macOS revalidation is ONE batched lsof call bounded by the remaining sweep budget', async () => {
  const { cwdsOf } = await import('./orphan-reaper.mjs');
  const calls = [];
  const m = cwdsOf([10, 11, 12], { platform: 'darwin', timeoutMs: 1234, _exec: (cmd, args, opts) => { calls.push([args, opts.timeout]); return 'p10\nn/runs/a\np12\nn/runs/b\np99\nn/x\n'; } });
  assert.equal(calls.length, 1);
  assert.equal(calls[0][0].at(-1), '10,11,12');
  assert.equal(calls[0][1], 1234);
  assert.deepEqual([...m], [[10, '/runs/a'], [12, '/runs/b']]);
  // Budget spent: no probe runs and nothing is revalidated (so nothing is killed).
  assert.equal(cwdsOf([10], { platform: 'darwin', timeoutMs: 0, _exec: () => { throw new Error('must not run'); } }).size, 0);
});

test('#393 review: killProcessesUnder revalidates through the batched probe with the remaining budget', () => {
  const killed = []; let budget = null; let t = 0;
  killProcessesUnder('/runs/run-1', {
    _listCwds: () => [{ pid: 100, cwd: '/runs/run-1' }, { pid: 101, cwd: '/runs/run-1' }],
    _cwdsOf: (pids, { timeoutMs }) => { budget = timeoutMs; return new Map([[100, '/runs/run-1']]); },
    _startTimeOf: () => null, _kill: (pid) => killed.push(pid), _now: () => (t += 1000), budgetMs: 4000, logger: { warn() {} },
  });
  assert.deepEqual(killed, [100]);
  assert.ok(budget < 4000, `remaining budget passed, got ${budget}`);
});
