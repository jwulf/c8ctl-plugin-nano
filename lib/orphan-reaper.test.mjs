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
    _kill: (pid, sig) => killed.push([pid, sig]), _command: () => 'dub test', logger: { warn: (m) => logs.push(m) },
  });
  assert.deepEqual(res, [100]);
  assert.deepEqual(killed, [[100, 'SIGKILL']]);
  assert.match(logs[0], /killed orphan pid 100 .*dub test/);
});

test('killTree sends SIGTERM then SIGKILL after the grace', async () => {
  const sent = [];
  killTree({ pid: 42 }, { graceMs: 10, _kill: (pid, sig) => sent.push([pid, sig]) });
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
