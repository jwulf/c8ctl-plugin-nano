import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as I from './c8ctl-plugin.js';

test('#467: service env keeps preflight controls, including an empty REQUIRE', () => {
  const env = I.supervisorServiceEnv({ PATH: '/usr/bin', NANO_SECRET_PREFLIGHT: 'off', NANO_SECRET_PREFLIGHT_REQUIRE: '' });
  assert.equal(env.NANO_SECRET_PREFLIGHT, 'off');
  assert.equal(env.NANO_SECRET_PREFLIGHT_REQUIRE, '');
  const plist = I.buildLaunchAgentPlist({ label: 'l', exec: '/n', entry: '/e', env, stdoutPath: '/o', stderrPath: '/e' });
  assert.match(plist, /<key>NANO_SECRET_PREFLIGHT_REQUIRE<\/key>\s*<string><\/string>/);
  assert.match(plist, /<key>NANO_SECRET_PREFLIGHT<\/key>\s*<string>off<\/string>/);
  const unit = I.buildSystemdUserUnit({ exec: '/n', entry: '/e', env });
  assert.match(unit, /Environment="?NANO_SECRET_PREFLIGHT_REQUIRE="?\n/);
  assert.match(unit, /Environment="?NANO_SECRET_PREFLIGHT=off/);
  // other empty values are still dropped
  assert.doesNotMatch(I.buildSystemdUserUnit({ exec: '/n', entry: '/e', env: { HOME: '' } }), /HOME=/);
});

test('#467: failProvisioningJob skips the fallback when the activation was aborted', async () => {
  const calls = [];
  const ac = new AbortController();
  const settle = { fail: async (o) => { calls.push(o); ac.abort(); throw new Error('rejected'); } };
  const logger = { error() {}, warn() {}, info() {} };
  const r = await I.failProvisioningJob(settle, { errorMessage: 'x', retries: 0 }, { logger, signal: ac.signal });
  assert.equal(r, undefined);
  assert.equal(calls.length, 1);
});
