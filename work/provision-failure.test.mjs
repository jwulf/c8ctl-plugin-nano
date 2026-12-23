import { test } from 'node:test';
import assert from 'node:assert/strict';
import { checkoutProblem, provisioningFailureMessage, resolveCloneTimeoutMs, capCloneTimeoutToLease, leaseCappedClone, guaranteedLeaseMs } from './provision-failure.mjs';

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
  assert.equal(capCloneTimeoutToLease(300_000, 1_000), 400);
  assert.ok(capCloneTimeoutToLease(300_000, 1_000) < 1_000);
  assert.equal(capCloneTimeoutToLease(300_000, 2), 1);
  assert.equal(capCloneTimeoutToLease(300_000, undefined), 300_000);
  assert.ok(2 * capCloneTimeoutToLease(300_000, 300_000) < 300_000);
});

test('lease cap binds the timeout git gets: envelope override and the shortest lease (#751)', () => {
  // explicit 600s envelope override, 300s worker lease → both supplied values capped
  const env = { repository: { url: 'u', cloneTimeoutMs: 600_000, filter: 'blob:none' }, task: {} };
  const a = leaseCappedClone(env, undefined, 300_000, 300_000);
  assert.equal(a.timeoutMs, 120_000);
  assert.equal(a.envelope.repository.cloneTimeoutMs, 120_000); // provisionRepo prefers this
  assert.equal(env.repository.cloneTimeoutMs, 600_000); // caller's envelope untouched
  // a longer per-task recovery override does not lift the worker-level cap
  const b = leaseCappedClone({ repository: { url: 'u' } }, 600_000, 300_000, 900_000);
  assert.equal(b.timeoutMs, 120_000);
  assert.equal(b.envelope.repository.cloneTimeoutMs, undefined);
  // a shorter per-task window wins too
  assert.equal(leaseCappedClone({ repository: { url: 'u' } }, 600_000, 900_000, 100_000).timeoutMs, 40_000);
});

test('#751: clone cap budgets the lease remaining after the last heartbeat', () => {
  // 5s window, beats every 3750ms: only 1250ms is guaranteed left at any point.
  assert.equal(guaranteedLeaseMs(5000, 3750), 1250);
  const t = leaseCappedClone({ repository: { url: 'u' } }, 600_000, guaranteedLeaseMs(5000, 3750)).timeoutMs;
  assert.equal(t, 500);
  // setup reached provisioning at 3500ms: two clone attempts still end before 5000ms
  assert.ok(3500 + 2 * t < 5000);
  assert.equal(guaranteedLeaseMs(1000, 5000), 1); // stays positive
  assert.equal(guaranteedLeaseMs(5000, 0), 5000);
  assert.equal(guaranteedLeaseMs(undefined, 3750), undefined);
});

import { test as t706 } from 'node:test';
import assert706 from 'node:assert/strict';
import { leaseCappedClone as lcc, guaranteedLeaseMs as glm } from './provision-failure.mjs';
t706('a short per-task window is not reduced by the worker heartbeat interval', () => {
  const r = lcc({ repository: { cloneTimeoutMs: 600000 } }, 0, glm(900000, 60000), 30000);
  assert706.equal(r.timeoutMs, 12000);
});
