import test from 'node:test';
import assert from 'node:assert/strict';
import { resolveTestConcurrency, testConcurrencyEnv } from './test-concurrency.mjs';

test('defaults to 2', () => assert.deepEqual(testConcurrencyEnv(undefined, {}), { TEST_CONCURRENCY: '2' }));
test('config value', () => assert.equal(resolveTestConcurrency(4, {}), 4));
test('env overrides config', () => assert.equal(resolveTestConcurrency(4, { NANO_TEST_CONCURRENCY: '6' }), 6));
test('off disables', () => {
  assert.deepEqual(testConcurrencyEnv('off', {}), {});
  assert.deepEqual(testConcurrencyEnv(4, { NANO_TEST_CONCURRENCY: '0' }), {});
});
test('invalid falls back', () => assert.equal(resolveTestConcurrency('abc', { NANO_TEST_CONCURRENCY: '-1' }), 2));
