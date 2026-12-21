import test from 'node:test';
import assert from 'node:assert/strict';
import { resourceBlock, memorySample } from './tool-resources.mjs';

const counters = { version: 1, wallUs: 2_500_000, userUs: 10, systemUs: 5, maxRssBytes: 4096 };
// Fixture from nanobpm/nano-coder#601.
const sample = { version: 1, rssMiBMs: 51200, coveredMs: 2400, sampleCount: 24, intervalMs: 100, scope: 'process-tree', partial: false };

test('a valid memorySample is preserved with exact fields', () => {
  const b = resourceBlock({ ...counters, memorySample: { ...sample, pid: 42, argv: ['x'], samples: [1, 2] } });
  assert.deepEqual(b.object.memorySample, sample);
  assert.deepEqual(resourceBlock({ ...counters, memorySample: { ...sample, partial: true } }).object.memorySample.partial, true);
});

test('invalid samples are dropped, legacy counters kept', () => {
  const bad = [null, [], 'x', 5, { ...sample, version: 2 }, { ...sample, scope: 'process' }, { ...sample, partial: 'no' },
    { ...sample, rssMiBMs: -1 }, { ...sample, coveredMs: 1.5 }, { ...sample, sampleCount: 0 }, { ...sample, intervalMs: 0 },
    { ...sample, coveredMs: 0 }, { ...sample, coveredMs: 999_999 }, { ...sample, rssMiBMs: 2 ** 60 }, { ...sample, sampleCount: '3' }];
  for (const s of bad) {
    const b = resourceBlock({ ...counters, memorySample: s });
    assert.equal(b.object.memorySample, undefined, JSON.stringify(s));
    assert.equal(b.object.maxRssBytes, 4096);
  }
  assert.equal(memorySample(undefined), null);
});

test('legacy records are unchanged', () => {
  assert.deepEqual(Object.keys(resourceBlock(counters).object), ['kind', 'wallUs', 'userUs', 'systemUs', 'maxRssBytes']);
  assert.equal(resourceBlock({ ...counters, wallUs: -1, memorySample: sample }), null);
});
