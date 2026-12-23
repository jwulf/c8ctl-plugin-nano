// Issue #683: a dead verdict from the liveness probe is final. The probe can flip dead -> alive once
// (zombie seen, then the stat read races the reap), which made a re-probe after the loop fail the
// killAllProcessGroupsSync test.
import test from 'node:test';
import assert from 'node:assert/strict';
import { waitDead } from './wait-dead.mjs';

test('waitDead trusts the first dead verdict even if a later probe flips to alive', async () => {
  const verdicts = [false, true];
  let calls = 0;
  const probe = () => verdicts[Math.min(calls++, verdicts.length - 1)];
  assert.equal(await waitDead(1, 3000, { probe, intervalMs: 1 }), true);
  assert.equal(calls, 1);
});

test('waitDead returns false when the process stays alive past the deadline', async () => {
  assert.equal(await waitDead(1, 20, { probe: () => true, intervalMs: 5 }), false);
});
