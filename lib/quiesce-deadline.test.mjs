import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createQuiesceDeadline } from './quiesce-deadline.mjs';

const clock = () => { let t = 1_000; const f = () => t; f.advance = (ms) => { t += ms; }; return f; };
const STOP_MS = 34_000;
const BUDGET = 49_000;

test('a multi-worker restart that keeps making progress never expires (issue #342)', () => {
  const now = clock();
  const d = createQuiesceDeadline({ budgetMs: BUDGET, now });
  for (let i = 0; i < 2; i++) { now.advance(STOP_MS); assert.equal(d.expired(), false); d.progress(); }
  assert.equal(d.expired(), false); // 68s of admitted stops, within budget throughout
});

test('several queued mutations each re-arm the deadline', () => {
  const now = clock();
  const d = createQuiesceDeadline({ budgetMs: BUDGET, now });
  for (let i = 0; i < 5; i++) { now.advance(STOP_MS); d.progress(); }
  assert.equal(d.expired(), false);
  assert.equal(d.remainingMs(), BUDGET);
});

test('no progress for a whole budget expires', () => {
  const now = clock();
  const d = createQuiesceDeadline({ budgetMs: BUDGET, now });
  now.advance(STOP_MS); d.progress();
  now.advance(BUDGET + 1);
  assert.equal(d.expired(), true);
  assert.equal(d.remainingMs(), 0);
});

test('progress never shortens the deadline and bad budgets are refused', () => {
  const now = clock();
  const d = createQuiesceDeadline({ budgetMs: BUDGET, now });
  const first = d.deadline;
  d.progress();
  assert.equal(d.deadline, first);
  assert.throws(() => createQuiesceDeadline({ budgetMs: -1 }), TypeError);
  assert.throws(() => createQuiesceDeadline({ budgetMs: NaN }), TypeError);
});

test('supervisorRequest re-arms its response deadline on progress frames (issue #342)', { skip: process.platform === 'win32' ? 'Unix-domain socket path; not a Windows named pipe' : false }, async () => {
  const net = await import('node:net');
  const os = await import('node:os');
  const path = await import('node:path');
  const fs = await import('node:fs');
  const { supervisorRequest } = await import('./supervisor-client.mjs');
  const { encodeFrame } = await import('./supervisor-client.mjs');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'qd-'));
  const sockPath = path.join(dir, 's.sock');
  const enc = encodeFrame;
  // Two "stops" of 150ms each against a 200ms budget: only progress re-arming lets it finish.
  const server = net.createServer((s) => {
    s.on('data', () => {
      setTimeout(() => s.write(enc({ type: 'quiesce-progress', final: false })), 150);
      setTimeout(() => s.write(enc({ ok: true, final: true })), 300);
    });
  });
  await new Promise((r) => server.listen(sockPath, r));
  try {
    const frames = [];
    const res = await supervisorRequest({ op: 'x' }, { socketPath: sockPath, timeoutMs: 500, responseTimeoutMs: 200, onFrame: (f) => { frames.push(f); return 200; } });
    assert.equal(res.ok, true);
    assert.equal(frames.length, 1);
    await assert.rejects(supervisorRequest({ op: 'x' }, { socketPath: sockPath, timeoutMs: 500, responseTimeoutMs: 200 }), /timed out/);
  } finally { server.close(); fs.rmSync(dir, { recursive: true, force: true }); }
});

import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readQuiesceProgress, trackQuiesceProgress, writeQuiesceProgress, clearQuiesceProgress } from './quiesce-deadline.mjs';

test('CLI waiter re-arms on successor progress across three sequential busy-worker stops (issue #342)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'qp-'));
  try {
    const file = join(dir, 'p.json');
    const now = clock();
    const CLI_BUDGET = 89_000;
    const d = createQuiesceDeadline({ budgetMs: CLI_BUDGET, now });
    let last = now();
    for (let i = 0; i < 3; i++) {
      now.advance(STOP_MS);
      writeQuiesceProgress(file, { successorPid: 4242, at: now() });
      last = trackQuiesceProgress(d, readQuiesceProgress(file), 4242, last);
      assert.equal(d.expired(), false);
    }
    now.advance(STOP_MS); // 136s total: a fixed 89s deadline would have expired
    assert.equal(d.expired(), false);
    clearQuiesceProgress(file);
    assert.equal(readQuiesceProgress(file), null);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('CLI waiter ignores another successor, stale and malformed progress markers', () => {
  const now = clock();
  const d = createQuiesceDeadline({ budgetMs: 1_000, now });
  const before = d.deadline;
  now.advance(500);
  assert.equal(trackQuiesceProgress(d, { successorPid: 1, at: now() }, 2, 0), 0);
  assert.equal(trackQuiesceProgress(d, { successorPid: 2, at: 10 }, 2, 10), 10);
  assert.equal(trackQuiesceProgress(d, null, 2, 0), 0);
  assert.equal(d.deadline, before);
  now.advance(600);
  assert.equal(d.expired(), true);
});
