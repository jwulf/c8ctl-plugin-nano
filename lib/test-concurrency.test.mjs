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

test('supervisorServiceEnv forwards NANO_TEST_CONCURRENCY to the generated service (#681)', async () => {
  const { supervisorServiceEnv } = await import('../supervisor/js/lifecycle.mjs');
  const { buildLaunchAgentPlist, buildSystemdUserUnit } = await import('../supervisor/js/service.mjs');
  for (const v of ['off', '0', '4']) {
    const env = supervisorServiceEnv({ PATH: '/bin', NANO_TEST_CONCURRENCY: v });
    assert.equal(env.NANO_TEST_CONCURRENCY, v);
    assert.match(buildLaunchAgentPlist({ label: 'l', exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' }), new RegExp(`<key>NANO_TEST_CONCURRENCY</key>\\s*<string>${v}</string>`));
    assert.match(buildSystemdUserUnit({ exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' }), new RegExp(`NANO_TEST_CONCURRENCY=${v}`));
  }
});
