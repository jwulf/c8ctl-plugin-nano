// Issue #482: a `.reclaiming` lock left by a reclaimer killed mid-removal must
// not block reclamation forever, while a live/uncertain holder stays respected.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, existsSync, utimesSync, rmSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { acquireReclaimLock, RECLAIM_LOCK } from './lib/worker-namespace.mjs';

const HOUR = 3_600_000;
function staleLock(holder) {
  const ns = mkdtempSync(join(tmpdir(), 'nano-482-lock-'));
  const lock = join(ns, RECLAIM_LOCK);
  mkdirSync(lock);
  if (holder !== undefined) writeFileSync(join(lock, 'holder.json'), typeof holder === 'string' ? holder : JSON.stringify(holder));
  const t = (Date.now() - 2 * HOUR) / 1000; utimesSync(lock, t, t);
  return { ns, lock, done: () => rmSync(ns, { recursive: true, force: true }) };
}
const opts = (o = {}) => ({ minAgeMs: HOUR, isAlive: () => false, startToken: () => 'T', ...o });

test('fresh lock is acquired and records its holder', () => {
  const ns = mkdtempSync(join(tmpdir(), 'nano-482-lock-'));
  assert.equal(acquireReclaimLock(ns, opts()), true);
  assert.equal(JSON.parse(readFileSync(join(ns, RECLAIM_LOCK, 'holder.json'), 'utf8')).pid, process.pid);
  assert.equal(acquireReclaimLock(ns, opts({ minAgeMs: 0 })), false);
  rmSync(ns, { recursive: true, force: true });
});

test('stale lock of a dead holder is broken', () => {
  const s = staleLock({ pid: 999999, start: 'A' });
  assert.equal(acquireReclaimLock(s.ns, opts()), true);
  assert.equal(JSON.parse(readFileSync(join(s.lock, 'holder.json'), 'utf8')).pid, process.pid);
  s.done();
});

test('stale lock of a reused pid (start token differs) is broken', () => {
  const s = staleLock({ pid: 999999, start: 'A' });
  assert.equal(acquireReclaimLock(s.ns, opts({ isAlive: () => true, startToken: () => 'B' })), true);
  s.done();
});

for (const [label, holder, o] of [
  ['live holder', { pid: 999999, start: 'T' }, { isAlive: () => true }],
  ['unknown start token', { pid: 999999, start: 'A' }, { isAlive: () => true, startToken: () => null }],
  ['missing holder record', undefined, {}],
  ['malformed holder record', '{nope', {}],
]) {
  test(`stale lock is preserved: ${label}`, () => {
    const s = staleLock(holder);
    assert.equal(acquireReclaimLock(s.ns, opts(o)), false);
    assert.ok(existsSync(s.lock));
    s.done();
  });
}

test('young lock of a dead holder is preserved', () => {
  const s = staleLock({ pid: 999999, start: 'A' });
  assert.equal(acquireReclaimLock(s.ns, opts({ now: Date.now() - 2 * HOUR + 1000 })), false);
  s.done();
});

test('break-stale race: a lock re-claimed by another sweep after our holder read is put back, not stolen', () => {
  const { ns, lock, done } = staleLock({ pid: 999999, start: 'old', at: 1 });
  const live = { pid: 4242, start: 'L', at: 2 };
  // While we judge the dead holder, another sweep breaks the stale lock and re-claims it.
  const isAlive = () => { rmSync(lock, { recursive: true, force: true }); mkdirSync(lock); writeFileSync(join(lock, 'holder.json'), JSON.stringify(live)); return false; };
  assert.equal(acquireReclaimLock(ns, opts({ isAlive })), false);
  assert.deepEqual(JSON.parse(readFileSync(join(lock, 'holder.json'), 'utf8')), live);
  done();
});
