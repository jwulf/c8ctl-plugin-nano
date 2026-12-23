import { test } from 'node:test';
import assert from 'node:assert/strict';
import { agentEngineEnv, resolveAgentEngine, BLOCKED_ENGINE_URL } from './engine-isolation.mjs';

test('default blocks the host engine and blanks credentials', () => {
  const e = agentEngineEnv(undefined, {});
  assert.equal(e.CAMUNDA_BASE_URL, BLOCKED_ENGINE_URL);
  assert.equal(e.ZEEBE_REST_ADDRESS, BLOCKED_ENGINE_URL);
  assert.equal(e.CAMUNDA_CLIENT_SECRET, '');
});

test('disposable engine url from config or env (env wins)', () => {
  assert.equal(agentEngineEnv({ url: 'http://localhost:9600' }, {}).CAMUNDA_BASE_URL, 'http://localhost:9600');
  assert.equal(agentEngineEnv({ url: 'http://localhost:9600' }, { NANO_AGENT_ENGINE_URL: 'http://localhost:9700' }).CAMUNDA_REST_ADDRESS, 'http://localhost:9700');
  assert.equal(resolveAgentEngine({ url: 'not a url' }, {}).mode, 'blocked');
});

test('opt out to the host engine', () => {
  assert.deepEqual(agentEngineEnv('host', {}), {});
  assert.deepEqual(agentEngineEnv(undefined, { NANO_AGENT_ENGINE: 'host' }), {});
  assert.equal(resolveAgentEngine('host', { NANO_AGENT_ENGINE: 'blocked' }).mode, 'blocked');
  assert.deepEqual(resolveAgentEngine('host', { NANO_AGENT_ENGINE_URL: 'http://localhost:9700' }), { mode: 'disposable', url: 'http://localhost:9700' });
  assert.deepEqual(resolveAgentEngine({ mode: 'host' }, { NANO_AGENT_ENGINE_URL: 'http://localhost:9700' }), { mode: 'disposable', url: 'http://localhost:9700' });
  assert.deepEqual(agentEngineEnv('host', { NANO_AGENT_ENGINE_URL: 'not a url' }), {});
});

test('Nano REST address aliases and tokens are redirected/blanked too', () => {
  const e = agentEngineEnv(undefined, {});
  assert.equal(e.NANO_REST_URL, BLOCKED_ENGINE_URL);
  assert.equal(e.NANO_BASE_URL, BLOCKED_ENGINE_URL);
  assert.equal(e.NANO_REST_TOKEN, '');
  assert.equal(e.NANOBPM_API_TOKEN, '');
});

test('supervisorServiceEnv forwards the agent engine settings to the generated service', async () => {
  const { supervisorServiceEnv } = await import('../supervisor/js/lifecycle.mjs');
  const { buildLaunchAgentPlist, buildSystemdUserUnit } = await import('../supervisor/js/service.mjs');
  const env = supervisorServiceEnv({ PATH: '/bin', NANO_AGENT_ENGINE: 'host', NANO_AGENT_ENGINE_URL: 'http://localhost:9600', NANO_AGENT_ENGINE_BLOCK_PORTS: '9000' });
  assert.equal(env.NANO_AGENT_ENGINE, 'host');
  assert.equal(env.NANO_AGENT_ENGINE_BLOCK_PORTS, '9000'); // #749
  assert.equal(env.NANO_AGENT_ENGINE_URL, 'http://localhost:9600');
  const plist = buildLaunchAgentPlist({ label: 'l', exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' });
  assert.match(plist, /<key>NANO_AGENT_ENGINE_URL<\/key>\s*<string>http:\/\/localhost:9600<\/string>/);
  const unit = buildSystemdUserUnit({ exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' });
  assert.match(unit, /NANO_AGENT_ENGINE=host/);
});
