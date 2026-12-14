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
const opts = (o = {}) => ({ minAgeMs: HOUR, isAlive: () => false, startToken: () => 'lx:T', ...o });

test('fresh lock is acquired and records its holder', () => {
  const ns = mkdtempSync(join(tmpdir(), 'nano-482-lock-'));
  assert.equal(acquireReclaimLock(ns, opts()), true);
  assert.equal(JSON.parse(readFileSync(join(ns, RECLAIM_LOCK, 'holder.json'), 'utf8')).pid, process.pid);
  assert.equal(acquireReclaimLock(ns, opts({ minAgeMs: 0 })), false);
  rmSync(ns, { recursive: true, force: true });
});

test('stale lock of a dead holder is broken', () => {
  const s = staleLock({ pid: 999999, start: 'lx:A' });
  assert.equal(acquireReclaimLock(s.ns, opts()), true);
  assert.equal(JSON.parse(readFileSync(join(s.lock, 'holder.json'), 'utf8')).pid, process.pid);
  s.done();
});

test('stale lock of a reused pid (start token differs) is broken', () => {
  const s = staleLock({ pid: 999999, start: 'lx:A' });
  assert.equal(acquireReclaimLock(s.ns, opts({ isAlive: () => true, startToken: () => 'lx:B' })), true);
  s.done();
});

for (const [label, holder, o] of [
  ['live holder', { pid: 999999, start: 'lx:T' }, { isAlive: () => true }],
  ['unknown start token', { pid: 999999, start: 'lx:A' }, { isAlive: () => true, startToken: () => null }],
  ['incomparable token schemes (lx vs psu)', { pid: 999999, start: 'lx:A' }, { isAlive: () => true, startToken: () => 'psu:Mon' }],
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
  const s = staleLock({ pid: 999999, start: 'lx:A' });
  assert.equal(acquireReclaimLock(s.ns, opts({ now: Date.now() - 2 * HOUR + 1000 })), false);
  s.done();
});

test('break-stale race: three sweeps on one dead holder yield exactly one owner and no vacancy', () => {
  const { ns, lock, done } = staleLock({ pid: 999999, start: 'lx:old', at: 1 });
  let inner = null;
  // A judges the holder dead; meanwhile B takes it over, then C tries too.
  const isAlive = (pid) => {
    if (pid === 999999 && inner === null) {
      inner = acquireReclaimLock(ns, opts({ isAlive: () => false }));
      assert.ok(existsSync(lock), 'lock never vacated');
      inner = [inner, acquireReclaimLock(ns, opts({ isAlive: () => false }))];
    }
    return false;
  };
  assert.equal(acquireReclaimLock(ns, opts({ isAlive })), false);
  assert.deepEqual(inner, [true, false]);
  done();
});

test('a stale lock of a previous incarnation with our reused pid is broken', () => {
  const s = staleLock({ pid: process.pid, start: 'lx:prev' });
  assert.equal(acquireReclaimLock(s.ns, opts({ isAlive: () => true, startToken: () => 'lx:now' })), true);
  s.done();
});

import { createHash } from 'node:crypto';
import { readdirSync } from 'node:fs';
function leftoverTakeover(takeover, ageMs = 2 * HOUR) {
  const raw = JSON.stringify({ pid: 999999, start: 'lx:A' });
  const s = staleLock(raw);
  const id = createHash('sha256').update(raw).digest('hex').slice(0, 16);
  const p = join(s.lock, `takeover-${id}`);
  writeFileSync(p, JSON.stringify(takeover));
  const t = (Date.now() - ageMs) / 1000; utimesSync(p, t, t);
  const lt = (Date.now() - 2 * HOUR) / 1000; utimesSync(s.lock, lt, lt);
  return { ...s, p };
}

test('a stale takeover marker of a dead sweep does not wedge the lock', () => {
  const s = leftoverTakeover({ pid: 888888, start: 'lx:X' });
  assert.equal(acquireReclaimLock(s.ns, opts({ isAlive: (pid) => pid === process.pid })), true);
  assert.equal(JSON.parse(readFileSync(join(s.lock, 'holder.json'), 'utf8')).pid, process.pid);
  s.done();
});

test('a takeover marker of a live sweep, or a young one, is respected', () => {
  const live = leftoverTakeover({ pid: 888888, start: 'lx:T' });
  assert.equal(acquireReclaimLock(live.ns, opts({ isAlive: (pid) => pid === 888888 })), false);
  live.done();
  const young = leftoverTakeover({ pid: 888888, start: 'lx:X' }, 0);
  assert.equal(acquireReclaimLock(young.ns, opts()), false);
  young.done();
});

test('a failed takeover removes its marker so a later sweep can retry', () => {
  const s = staleLock({ pid: 999999, start: 'lx:A' });
  let calls = 0;
  // the 2nd startToken call is the holder.json rewrite after the marker claim: fail it.
  const failing = opts({ startToken: () => { if (++calls === 2) throw new Error('ENOSPC'); return 'lx:T'; } });
  assert.equal(acquireReclaimLock(s.ns, failing), false);
  assert.deepEqual(readdirSync(s.lock).filter((e) => e.startsWith('takeover-')), []);
  // the failed attempt must not refresh the lock's age (no manual reset here).
  assert.equal(acquireReclaimLock(s.ns, opts()), true);
  s.done();
});

test('two sweeps recovering the same dead takeover marker: exactly one acquires (no claim removed)', () => {
  const s = leftoverTakeover({ pid: 888888, start: 'lx:X' });
  const dead = readFileSync(s.p, 'utf8');
  const alive = (p) => p === process.pid;
  let calls = 0, a = null;
  // B's 1st me() = failed link-1 attempt, 2nd = its link-2 claim, 3rd = holder rewrite: before B rewrites holder.json, A runs a whole sweep.
  const bToken = () => { if (++calls === 3) a = acquireReclaimLock(s.ns, opts({ isAlive: alive })); return 'lx:T'; };
  const b = acquireReclaimLock(s.ns, opts({ isAlive: alive, startToken: bToken }));
  assert.equal(b, true);
  assert.equal(a, false, 'A must not remove B\'s live claim and also acquire');
  assert.equal(readFileSync(s.p, 'utf8'), dead, 'a marker is never deleted/recreated by another sweep');
  s.done();
});

// Review answer on #483: an empty/truncated takeover marker (a write that failed or
// crashed under the old non-atomic writer) must not wedge reclamation for good.
for (const [label, body] of [['empty', ''], ['truncated JSON', '{"pid":8888']]) {
  test(`an ${label} stale takeover marker is treated as stale (one warning) and does not wedge the lock`, () => {
    const s = leftoverTakeover({ pid: 888888, start: 'lx:X' });
    writeFileSync(s.p, body);
    const t = (Date.now() - 2 * HOUR) / 1000; utimesSync(s.p, t, t);
    const warnings = [];
    const logger = { warn: (m) => warnings.push(m), info() {} };
    assert.equal(acquireReclaimLock(s.ns, opts({ isAlive: (pid) => pid === process.pid, logger })), true);
    assert.equal(JSON.parse(readFileSync(join(s.lock, 'holder.json'), 'utf8')).pid, process.pid);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0], /unparsable takeover marker/);
    assert.equal(readFileSync(s.p, 'utf8'), body, 'the marker is moved past, never deleted');
    s.done();
  });
}

test('a young unparsable takeover marker is still respected', () => {
  const s = leftoverTakeover({ pid: 888888, start: 'lx:X' }, 0);
  writeFileSync(s.p, '');
  assert.equal(acquireReclaimLock(s.ns, opts({ logger: { warn() {} } })), false);
  s.done();
});

test('a crash between temp write and publish leaves no marker: the next sweep acquires', () => {
  const s = staleLock({ pid: 999999, start: 'lx:A' });
  // Simulate the crash: a complete temp file whose link() to the marker never ran.
  const raw = readFileSync(join(s.lock, 'holder.json'), 'utf8');
  const id = createHash('sha256').update(raw).digest('hex').slice(0, 16);
  writeFileSync(join(s.lock, `takeover-${id}.deadbeef.tmp`), JSON.stringify({ pid: 777777, start: 'lx:Z' }));
  const lt = (Date.now() - 2 * HOUR) / 1000; utimesSync(s.lock, lt, lt);
  assert.equal(acquireReclaimLock(s.ns, opts()), true);
  assert.equal(JSON.parse(readFileSync(join(s.lock, 'holder.json'), 'utf8')).pid, process.pid);
  s.done();
});

test('markers and holder records are published complete (no temp files left behind)', () => {
  const s = staleLock({ pid: 999999, start: 'lx:A' });
  assert.equal(acquireReclaimLock(s.ns, opts()), true);
  const entries = readdirSync(s.lock);
  assert.deepEqual(entries.filter((e) => e.endsWith('.tmp')), []);
  for (const e of entries) JSON.parse(readFileSync(join(s.lock, e), 'utf8'));
  s.done();
});

for (const [label, count, want] of [['more than', (m) => m * 2 + 5, 3], ['exactly', (m) => m, 1], ['exactly twice', (m) => m * 2, 2]]) {
test(`a chain of ${label} TAKEOVER_MAX_HOPS dead takeover links is recovered across sweeps`, async () => {
  const { TAKEOVER_MAX_HOPS } = await import('./lib/worker-namespace.mjs');
  const raw = JSON.stringify({ pid: 999999, start: 'lx:A' });
  const s = staleLock(raw);
  let id = createHash('sha256').update(raw).digest('hex').slice(0, 16);
  const t = (Date.now() - 2 * HOUR) / 1000;
  for (let i = 0; i < count(TAKEOVER_MAX_HOPS); i++) {
    const traw = JSON.stringify({ pid: 888000 + i, start: 'lx:X' });
    const p = join(s.lock, `takeover-${id}`);
    writeFileSync(p, traw); utimesSync(p, t, t);
    id = createHash('sha256').update(`${id}\n${traw}`).digest('hex').slice(0, 16);
  }
  utimesSync(s.lock, t, t);
  const o = opts({ isAlive: (pid) => pid === process.pid });
  let got = false, sweeps = 0;
  while (!got && sweeps < 10) { got = acquireReclaimLock(s.ns, o); sweeps++; }
  assert.equal(got, true);
  assert.equal(sweeps, want);
  assert.equal(JSON.parse(readFileSync(join(s.lock, 'holder.json'), 'utf8')).pid, process.pid);
  s.done();
});
}

test('a takeover cursor whose link is missing is ignored (walk restarts from the chain head)', () => {
  const s = leftoverTakeover({ pid: 888888, start: 'lx:X' });
  writeFileSync(join(s.lock, 'cursor.json'), JSON.stringify({ base: 'x', id: '0123456789abcdef' }));
  const lt = (Date.now() - 2 * HOUR) / 1000; utimesSync(s.lock, lt, lt);
  assert.equal(acquireReclaimLock(s.ns, opts({ isAlive: (pid) => pid === process.pid })), true);
  s.done();
});
