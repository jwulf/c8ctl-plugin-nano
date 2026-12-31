// @ts-check
// Issue #296 / #686: the occurrence-fenced, abort-cancellable resumeFromCheckpoint write.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fencePointerWrite, writeResumePointer } from './recovery-pointer.mjs';
import { sdkFake, pendingCancelable } from '../test-support/sdk-fake.mjs';

const job = { jobKey: '7', processInstanceKey: 42, elementInstanceKey: 9, elementId: 'impl' };
const refInfo = { ref: 'refs/nano/recovered/9', sha: 'abc' };
const logger = { warn() {} };

test('reads the slot at the process scope with nested consistency options, then writes', async () => {
  const calls = [];
  const camunda = sdkFake({
    searchVariables: (q, opts) => { calls.push(['search', q, opts]); return Promise.resolve({ items: [] }); },
    createElementInstanceVariables: (input) => { calls.push(['write', input]); return Promise.resolve(); },
  });
  const ac = new AbortController();
  await writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: ac.signal });
  const [, q, opts] = calls[0];
  assert.deepEqual(q.filter, { name: 'resumeFromCheckpoint', scopeKey: '42' });
  assert.equal(opts.consistency.waitUpToMs, 0, 'consistency options are nested (the SDK throws on the flat shape)');
  const [kind, input] = calls[1];
  assert.equal(kind, 'write');
  assert.equal(input.elementInstanceKey, '42');
  assert.equal(input.variables.resumeFromCheckpoint.ref, refInfo.ref);
  assert.ok(!('signal' in input), 'no signal in the input: the SDK would send it in the request body');
});

test('skips the write when the slot names a newer activation', async () => {
  let wrote = false;
  const camunda = sdkFake({
    searchVariables: () => Promise.resolve({ items: [{ value: JSON.stringify({ ref: 'refs/nano/recovered/10' }) }] }),
    createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); },
  });
  await writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: new AbortController().signal });
  assert.equal(wrote, false);
});

test('#297 this run\'s own WIP pointer and the pointer it was activated with are not "newer"', async () => {
  for (const [slot, variables] of [
    ['refs/nano/wip/9', undefined],
    ['refs/nano/wip/5', { resumeFromCheckpoint: { ref: 'refs/nano/wip/5' } }],
    ['refs/nano/wip/5', { resumeFromCheckpoint: 'refs/nano/wip/5' }],
  ]) {
    let wrote = false;
    const camunda = sdkFake({
      searchVariables: () => Promise.resolve({ items: [{ value: JSON.stringify({ ref: slot }) }] }),
      createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); },
    });
    await writeResumePointer({ camunda, job: { ...job, variables }, jobType: 't', refInfo, logger, signal: new AbortController().signal });
    assert.equal(wrote, true, String(slot));
  }
});

test('#297 fencePointerWrite: skips for a newer pointer; cancel stops the lookup or the write', async () => {
  let wrote = 0; let skipped = '';
  const camunda = sdkFake({ searchVariables: () => Promise.resolve({ items: [{ value: '{"ref":"refs/nano/wip/10"}' }] }) });
  await fencePointerWrite({ camunda, job, write: () => { wrote++; }, onSkip: (r) => { skipped = r; } });
  assert.deepEqual([wrote, skipped], [0, 'refs/nano/wip/10']);

  let lookupCancelled = false;
  const hung = pendingCancelable(() => { lookupCancelled = true; });
  const p = fencePointerWrite({ camunda: sdkFake({ searchVariables: () => hung }), job, write: () => { wrote++; } });
  p.cancel();
  await assert.rejects(p, /aborted/);
  assert.deepEqual([wrote, lookupCancelled], [0, true]);

  let writeCancelled = false;
  const w = fencePointerWrite({ camunda: {}, job, write: () => pendingCancelable(() => { writeCancelled = true; }) });
  await new Promise((r) => setImmediate(r));
  w.cancel();
  assert.equal(writeCancelled, true);
});

test('a read failure fails open', async () => {
  let wrote = false;
  const camunda = sdkFake({
    searchVariables: () => Promise.reject(new Error('boom')),
    createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); },
  });
  await writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: new AbortController().signal });
  assert.equal(wrote, true);
});

test('the recovery signal cancels the in-flight write', async () => {
  let cancelled = false;
  const p = pendingCancelable(() => { cancelled = true; });
  const camunda = sdkFake({ createElementInstanceVariables: () => p });
  const ac = new AbortController();
  const run = writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: ac.signal });
  ac.abort();
  await assert.rejects(run, /aborted/);
  assert.equal(cancelled, true);
});

test('a deadline that fires during the slot lookup never starts the write', async () => {
  let wrote = false;
  const ac = new AbortController();
  const camunda = sdkFake({
    searchVariables: () => { ac.abort(); return Promise.resolve({ items: [] }); },
    createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); },
  });
  await assert.rejects(writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: ac.signal }), /aborted/);
  assert.equal(wrote, false);
});

test('an already-aborted signal never starts the write (no lookup surface)', async () => {
  let wrote = false;
  const ac = new AbortController(); ac.abort();
  const camunda = sdkFake({ createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); } });
  await assert.rejects(writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: ac.signal }), /aborted/);
  assert.equal(wrote, false);
});

test('a lookup that never settles is cancelled by the recovery signal and never starts the write', async () => {
  let wrote = false; let cancelled = false;
  const p = pendingCancelable(() => { cancelled = true; });
  const ac = new AbortController();
  const camunda = sdkFake({
    searchVariables: () => p,
    createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); },
  });
  const run = writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: ac.signal });
  setTimeout(() => ac.abort(), 10);
  await assert.rejects(run, /aborted/);
  assert.equal(cancelled, true);
  assert.equal(wrote, false);
});

test('a failed lookup (not aborted) still fails open to the write', async () => {
  let wrote = false;
  const camunda = sdkFake({
    searchVariables: () => Promise.reject(new Error('boom')),
    createElementInstanceVariables: () => { wrote = true; return Promise.resolve(); },
  });
  await writeResumePointer({ camunda, job, jobType: 't', refInfo, logger, signal: new AbortController().signal });
  assert.equal(wrote, true);
});
