import { test } from 'node:test';
import assert from 'node:assert/strict';
import { checkoutProblem, provisioningFailureMessage, resolveCloneTimeoutMs, capCloneTimeoutToLease } from './provision-failure.mjs';

test('#706: clone timeout resolution — envelope > flag > scoped default', () => {
  assert.equal(resolveCloneTimeoutMs({ cloneTimeoutMs: 5000, filter: 'blob:none' }, 9000), 5000);
  assert.equal(resolveCloneTimeoutMs({ filter: 'blob:none' }, 9000), 9000);
  assert.equal(resolveCloneTimeoutMs({ filter: 'blob:none' }, 0), 300_000);
  assert.equal(resolveCloneTimeoutMs({ singleBranch: true }, 0), 300_000);
  assert.equal(resolveCloneTimeoutMs({}, 0), 120_000);
});

test('#706: failure message names workspace provisioning and the cause', () => {
  assert.equal(provisioningFailureMessage(new Error('git clone timed out after 120000ms')), 'workspace provisioning failed: git clone timed out after 120000ms');
  assert.equal(provisioningFailureMessage('workspace provisioning failed: x'), 'workspace provisioning failed: x');
});

test('#706: a missing or non-git workspace is a provisioning failure', () => {
  const has = (set) => ({ exists: (p) => set.includes(p) });
  assert.match(checkoutProblem(null, has([])), /no workspace/);
  assert.match(checkoutProblem('/w', has([])), /does not exist/);
  assert.match(checkoutProblem('/w', has(['/w'])), /not a git checkout/);
  assert.equal(checkoutProblem('/w', has(['/w', '/w/.git'])), null);
});

test('clone timeout is capped below the job lease (sync clone blocks heartbeats)', () => {
  assert.equal(capCloneTimeoutToLease(300_000, 300_000), 120_000);
  assert.equal(capCloneTimeoutToLease(300_000, 15 * 60_000), 300_000);
  assert.equal(capCloneTimeoutToLease(300_000, 1_000), 5_000);
  assert.equal(capCloneTimeoutToLease(300_000, undefined), 300_000);
  assert.ok(2 * capCloneTimeoutToLease(300_000, 300_000) < 300_000);
});
