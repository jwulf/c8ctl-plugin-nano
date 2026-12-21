import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { agentMemoryEnv, agentMemoryMode, withMemoryDir } from './agent-memory.mjs';

const memoryDirOf = (toml) => toml.split('\n').filter((l) => /^\s*memory_dir\s*=/.test(l));

test('worker nano-coder never resolves the default user memory_dir', () => {
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  mkdirSync(join(home, '.config', 'nano-coder'), { recursive: true });
  writeFileSync(join(home, '.config', 'nano-coder', 'config.toml'),
    'model = "x/y"\nmemory_dir = "/operator/memory"\n[web]\nmemory_dir = "keep-in-table"\n');
  const env = agentMemoryEnv({ stateHome: state, env: {}, home });
  const cfg = readFileSync(env.NANO_CODER_CONFIG, 'utf8');
  const top = memoryDirOf(cfg.split('[web]')[0]);
  assert.deepEqual(top, [`memory_dir = ${JSON.stringify(join(state, 'agent-memory', 'memory'))}`]);
  assert.ok(!cfg.includes('/operator/memory'));
  assert.ok(!cfg.includes('.local/share/nano-coder'));
  assert.match(cfg, /model = "x\/y"/);
  assert.match(cfg, /\[web\]\nmemory_dir = "keep-in-table"/);
});

test('works without an operator config and honours NANO_CODER_CONFIG as the base', () => {
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const env1 = agentMemoryEnv({ stateHome: state, env: {}, home });
  assert.equal(memoryDirOf(readFileSync(env1.NANO_CODER_CONFIG, 'utf8')).length, 1);
  const base = join(home, 'custom.toml');
  writeFileSync(base, 'model = "a/b"\n');
  const env2 = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: base }, home });
  assert.match(readFileSync(env2.NANO_CODER_CONFIG, 'utf8'), /model = "a\/b"/);
  // idempotent when the base is the derived file itself
  const again = withMemoryDir(readFileSync(env2.NANO_CODER_CONFIG, 'utf8'), '/m');
  assert.equal(memoryDirOf(again).length, 1);
  assert.equal(again.split('# Generated').length, 2);
});

test('shared opt-out: config or env (env wins)', () => {
  assert.equal(agentMemoryMode('shared', {}), 'shared');
  assert.equal(agentMemoryMode('shared', { NANO_AGENT_MEMORY: 'isolated' }), 'isolated');
  assert.equal(agentMemoryMode(undefined, {}), 'isolated');
  assert.deepEqual(agentMemoryEnv({ stateHome: '/x', configValue: 'shared', env: {} }), {});
});
