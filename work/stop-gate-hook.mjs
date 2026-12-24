#!/usr/bin/env node
// nwf stop gate (issue #778): a nano-coder / Claude Code `Stop` hook installed per job by the
// worker (work/stop-gate.mjs). Self-contained (no imports outside Node built-ins): it is copied
// into the job's result dir, outside the workspace. Usage: node stop-gate-hook.mjs <config.json>
//
// The gate: the repo's `scripts/check.sh` / `.nwf/check.sh`, else the envelope `command`, else
// no gate. Pass → exit 0. Fail → exit 2 with the output tail on stderr (the agent keeps going).
// After `maxAttempts` failures → exit 0 and record `exhausted`. An infra error (missing command,
// timeout) → exit 0 and record friction. State lives in `statePath` (outside the workspace).
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, realpathSync, writeFileSync, renameSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';

export const REPO_CHECK_SCRIPTS = ['scripts/check.sh', '.nwf/check.sh'];

export function tailOutput(text, lines = 80, bytes = 8192) {
  let s = String(text ?? '');
  const parts = s.split('\n');
  if (parts.length && parts[parts.length - 1] === '') parts.pop();
  s = parts.slice(-Math.max(1, lines)).join('\n');
  const buf = Buffer.from(s, 'utf8');
  if (buf.length > bytes) s = buf.subarray(buf.length - bytes).toString('utf8').replace(/^\uFFFD+/, '');
  return s;
}

export function pickGateCommand(workspaceDir, command) {
  for (const rel of REPO_CHECK_SCRIPTS) {
    if (workspaceDir && existsSync(join(workspaceDir, rel))) return { kind: 'repo', label: rel, argv: ['bash', rel] };
  }
  if (typeof command === 'string' && command.trim()) return { kind: 'command', label: command.trim(), argv: ['bash', '-c', command.trim()] };
  return null;
}

function readJson(path, dflt) { try { return JSON.parse(readFileSync(path, 'utf8')); } catch { return dflt; } }
function writeJson(path, obj) { const tmp = `${path}.tmp`; writeFileSync(tmp, JSON.stringify(obj)); renameSync(tmp, path); }

function runGate(argv, { cwd, timeoutMs }) {
  return new Promise((resolve) => {
    let out = '';
    let timedOut = false;
    let child;
    try {
      child = spawn(argv[0], argv.slice(1), { cwd, stdio: ['ignore', 'pipe', 'pipe'], detached: process.platform !== 'win32' });
    } catch (e) { resolve({ spawnError: e?.message || String(e) }); return; }
    const onData = (d) => { out += d; if (out.length > 4 * 1024 * 1024) out = out.slice(-1024 * 1024); };
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);
    const kill = (sig) => { try { process.kill(-child.pid, sig); } catch { try { child.kill(sig); } catch { /* gone */ } } };
    const timer = setTimeout(() => { timedOut = true; kill('SIGTERM'); setTimeout(() => kill('SIGKILL'), 2000).unref(); }, timeoutMs);
    child.on('error', (e) => { clearTimeout(timer); resolve({ spawnError: e?.message || String(e), output: out }); });
    child.on('close', (code, signal) => { clearTimeout(timer); resolve({ code, signal, timedOut, output: out }); });
  });
}

// Pure decision core (tested directly): returns { exit, stderr, state }.
export async function evaluateStopGate(config, state, { run = runGate } = {}) {
  const st = { attempts: 0, ...state };
  const maxAttempts = Math.max(1, Number(config.maxAttempts) || 3);
  const gate = pickGateCommand(config.workspaceDir, config.command);
  if (!gate) { st.stopGate = 'none'; return { exit: 0, stderr: '', state: st }; }
  if (st.stopGate === 'exhausted') return { exit: 0, stderr: '', state: st };
  const r = await run(gate.argv, { cwd: config.workspaceDir, timeoutMs: Math.max(1000, Number(config.timeoutMs) || 540_000) });
  const infra = r.spawnError ? `could not run ${gate.label}: ${r.spawnError}`
    : r.timedOut ? `${gate.label} timed out after ${Math.round((Number(config.timeoutMs) || 540_000) / 1000)}s`
      : r.code === 127 ? `${gate.label}: command not found` : null;
  if (infra) {
    st.stopGate = 'error';
    st.friction = [...(Array.isArray(st.friction) ? st.friction : []), { what: `stop gate infra error: ${infra}`, surface: 'worker-config' }].slice(-5);
    return { exit: 0, stderr: '', state: st };
  }
  if (r.code === 0) { st.stopGate = 'passed'; return { exit: 0, stderr: '', state: st }; }
  st.attempts += 1;
  const tail = tailOutput(r.output, Number(config.tailLines) || 80, Number(config.tailBytes) || 8192);
  if (st.attempts >= maxAttempts) {
    st.stopGate = 'exhausted';
    st.summary = `${gate.label} still failing after ${st.attempts} attempt(s):\n${tail}`;
    return { exit: 0, stderr: '', state: st };
  }
  st.stopGate = 'failed';
  st.summary = `${gate.label} failed (attempt ${st.attempts}/${maxAttempts}):\n${tail}`;
  return { exit: 2, stderr: `The stop gate \`${gate.label}\` failed (attempt ${st.attempts} of ${maxAttempts}). Fix the failures below, commit, and finish again.\n\n${tail}\n`, state: st };
}

async function main() {
  const configPath = process.argv[2];
  const config = readJson(configPath, null);
  if (!config) process.exit(0);
  try { readFileSync(0); } catch { /* the hook payload is not needed */ }
  const state = readJson(config.statePath, {});
  let res;
  try { res = await evaluateStopGate(config, state); } catch (e) {
    res = { exit: 0, stderr: '', state: { ...state, stopGate: 'error', friction: [{ what: `stop gate crashed: ${e?.message || e}`, surface: 'worker-config' }] } };
  }
  try { writeJson(config.statePath, res.state); } catch { /* best effort */ }
  if (res.stderr) process.stderr.write(res.stderr);
  process.exit(res.exit);
}

const isMain = () => { try { return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url)); } catch { return false; } };
if (process.argv[1] && isMain()) main();
