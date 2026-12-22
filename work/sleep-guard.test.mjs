import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { createSleepGuard } from './sleep-guard.mjs';

function fakeSpawn() {
  const calls = [];
  const spawn = (cmd, args) => {
    const c = new EventEmitter();
    c.pid = 1000 + calls.length; c.killed = false;
    c.kill = () => { c.killed = true; c.emit('exit', null, 'SIGTERM'); };
    c.unref = () => {};
    calls.push({ cmd, args, child: c });
    return c;
  };
  return { spawn, calls };
}

test('takes the assertion on the first job and releases on the last', () => {
  const { spawn, calls } = fakeSpawn();
  const logs = [];
  const g = createSleepGuard({ platform: 'darwin', env: {}, pid: 42, spawn, log: (m) => logs.push(m) });
  g.sync(1);
  assert.deepEqual(calls.map((c) => [c.cmd, c.args]), [['caffeinate', ['-i', '-w', '42']]]);
  g.sync(2); g.sync(1);
  assert.equal(calls.length, 1);
  assert.equal(g.held, true);
  g.sync(0);
  assert.equal(calls[0].child.killed, true);
  assert.equal(g.held, false);
  assert.ok(logs.some((l) => /taken/.test(l)) && logs.some((l) => /released/.test(l)));
  g.release();
});

test('released on shutdown and after an aborted job', () => {
  const { spawn, calls } = fakeSpawn();
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn });
  g.sync(1);
  g.release('shutdown');
  assert.equal(calls[0].child.killed, true);
  g.sync(1); // a job aborted mid-run still ends through sync(0)
  g.sync(0);
  assert.equal(calls[1].child.killed, true);
  assert.equal(g.held, false);
});

test('a caffeinate that exits on its own is re-taken next time', () => {
  const { spawn, calls } = fakeSpawn();
  const g = createSleepGuard({ platform: 'darwin', env: {}, spawn });
  g.sync(1);
  calls[0].child.emit('exit', 0);
  g.sync(1);
  assert.equal(calls.length, 2);
  g.release();
});

test('no-op on Linux and when disabled', () => {
  const { spawn, calls } = fakeSpawn();
  createSleepGuard({ platform: 'linux', env: {}, spawn }).sync(3);
  createSleepGuard({ platform: 'darwin', env: { NANO_SLEEP_GUARD: 'off' }, spawn }).sync(3);
  assert.equal(calls.length, 0);
});
