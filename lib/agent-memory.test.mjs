import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { agentMemoryEnv, agentMemoryMode } from './agent-memory.mjs';

test('isolated: sets only NANO_CODER_MEMORY_DIR to an owner-only dir under the state home', () => {
  const state = mkdtempSync(join(tmpdir(), 'am-'));
  const env = agentMemoryEnv({ stateHome: state, env: {} });
  assert.deepEqual(Object.keys(env), ['NANO_CODER_MEMORY_DIR']);
  assert.equal(env.NANO_CODER_MEMORY_DIR, join(state, 'agent-memory', 'memory'));
  if (process.platform !== 'win32') {
    assert.equal(statSync(env.NANO_CODER_MEMORY_DIR).mode & 0o777, 0o700);
    assert.equal(statSync(join(state, 'agent-memory')).mode & 0o777, 0o700);
  }
});

test('an existing, too-open dir is tightened to owner-only', { skip: process.platform === 'win32' }, () => {
  const state = mkdtempSync(join(tmpdir(), 'am-'));
  mkdirSync(join(state, 'agent-memory', 'memory'), { recursive: true, mode: 0o755 });
  const env = agentMemoryEnv({ stateHome: state, env: {} });
  assert.equal(statSync(env.NANO_CODER_MEMORY_DIR).mode & 0o777, 0o700);
});

test('shared opt-out: config or env (env wins)', () => {
  assert.equal(agentMemoryMode('shared', {}), 'shared');
  assert.equal(agentMemoryMode('shared', { NANO_AGENT_MEMORY: 'isolated' }), 'isolated');
  assert.equal(agentMemoryMode(undefined, {}), 'isolated');
  assert.equal(agentMemoryMode(undefined, { NANO_AGENT_MEMORY: 'shared' }), 'shared');
  assert.deepEqual(agentMemoryEnv({ stateHome: '/x', configValue: 'shared', env: {} }), {});
  assert.deepEqual(agentMemoryEnv({ env: {} }), {});
});

test('relative stateHome yields an absolute memory dir', () => {
  const dir = mkdtempSync(join(tmpdir(), 'am-'));
  const prev = process.cwd();
  process.chdir(dir);
  try {
    assert.ok(isAbsolute(agentMemoryEnv({ stateHome: 'rel-state', env: {} }).NANO_CODER_MEMORY_DIR));
  } finally { process.chdir(prev); }
});

test('fails open with onError when the dir cannot be created', () => {
  const dir = mkdtempSync(join(tmpdir(), 'am-'));
  const file = join(dir, 'file');
  writeFileSync(file, 'x');
  let err = null;
  assert.deepEqual(agentMemoryEnv({ stateHome: file, env: {}, onError: (e) => { err = e; } }), {});
  assert.ok(err);
});

test('supervisorServiceEnv forwards NANO_AGENT_MEMORY to the generated service (#717)', async () => {
  const { supervisorServiceEnv } = await import('../supervisor/js/lifecycle.mjs');
  const { buildLaunchAgentPlist, buildSystemdUserUnit } = await import('../supervisor/js/service.mjs');
  const env = supervisorServiceEnv({ PATH: '/bin', NANO_AGENT_MEMORY: 'shared' });
  assert.equal(env.NANO_AGENT_MEMORY, 'shared');
  assert.match(buildLaunchAgentPlist({ label: 'l', exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' }), /<key>NANO_AGENT_MEMORY<\/key>\s*<string>shared<\/string>/);
  assert.match(buildSystemdUserUnit({ exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' }), /NANO_AGENT_MEMORY=shared/);
});

test('memory isolation never re-introduces a declared secret var into the worker child env (#717)', async () => {
  const { brokerTokenStripNames, scrubCredentialEnv, credentialSentinel } = await import('../gh-broker.mjs');
  const state = mkdtempSync(join(tmpdir(), 'am-'));
  const declared = brokerTokenStripNames({ brokerActive: true, authRefName: 'MY_REPO_TOKEN', env: {} });
  assert.ok(declared.length > 1);
  const workerEnv = Object.fromEntries(declared.map((k, i) => [k, `ghp_secretvalue${i}abcdefghijklmnopqrstuvwx`]));
  workerEnv.NANO_CODER_CONFIG = '/operator/config.toml';
  const patch = agentMemoryEnv({ stateHome: state, env: workerEnv });
  // The patch touches only the memory dir: never the config (and its secret-strip declarations) nor a secret var.
  assert.deepEqual(Object.keys(patch), ['NANO_CODER_MEMORY_DIR']);
  const child = { ...workerEnv, ...patch };
  scrubCredentialEnv(child, { stripNames: declared, secretValues: Object.values(workerEnv).filter((v) => v.startsWith('ghp_')) });
  for (const k of declared) assert.equal(Object.hasOwn(child, k), false, `${k} leaked into the child env`);
  assert.equal(credentialSentinel(child, declared.map((k) => workerEnv[k])), null);
  assert.equal(child.NANO_CODER_CONFIG, '/operator/config.toml');
  assert.equal(child.NANO_CODER_MEMORY_DIR, patch.NANO_CODER_MEMORY_DIR);
});
