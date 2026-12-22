// Issue #717: worker-launched nano-coder must not share the operator's
// interactive user memory store. Every HOST job (and decide run) gets
// NANO_CODER_MEMORY_DIR=<stateHome>/agent-memory/memory (nano-coder overrides
// `memory_dir` with it; https://github.com/nanobpm/nano-coder/issues/609).
// Older nano-coder releases ignore the variable and keep using the operator
// store. Layered under profile/setup env, so an explicit value there wins.
// Opt out (share the operator store) with config.json `agentMemory: "shared"`
// or NANO_AGENT_MEMORY=shared (env wins).
import { chmodSync, mkdirSync } from 'node:fs';
import { join, resolve } from 'node:path';

export const AGENT_MEMORY_SUBDIR = 'agent-memory';

export function agentMemoryMode(configValue, env = process.env) {
  const v = String(env?.NANO_AGENT_MEMORY ?? configValue ?? '').trim().toLowerCase();
  return v === 'shared' || v === 'off' ? 'shared' : 'isolated';
}

/**
 * Create the isolated store (owner-only) and return the env patch ({} when
 * shared). Fail-open: on error returns {} and calls onError.
 * @param {{ stateHome?: string, configValue?: unknown, env?: NodeJS.ProcessEnv, onError?: (err: any) => void }} [opts]
 * @returns {Record<string, string>}
 */
export function agentMemoryEnv({ stateHome, configValue, env = process.env, onError } = {}) {
  if (!stateHome || agentMemoryMode(configValue, env) === 'shared') return {};
  try {
    // Absolute: harnesses run from job directories.
    const root = resolve(stateHome, AGENT_MEMORY_SUBDIR);
    const memoryDir = join(root, 'memory');
    mkdirSync(memoryDir, { recursive: true, mode: 0o700 });
    // mkdir's mode only applies to new dirs (and is umask-filtered): enforce it.
    if (process.platform !== 'win32') { chmodSync(root, 0o700); chmodSync(memoryDir, 0o700); }
    return { NANO_CODER_MEMORY_DIR: memoryDir };
  } catch (err) {
    onError?.(err);
    return {};
  }
}
