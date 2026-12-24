// nwf stop gate (issue #778): nano-workforce emits `io.nanobpm.agentTask.stopGate`
// (`{ enabled, maxAttempts, tailLines, tailBytes, jobTypes, command? }`) on branch-writing
// envelopes. For a HOST job whose type's task segment is in `jobTypes`, the worker installs a
// per-job `Stop` hook in the workspace's `.claude/settings.local.json` (git-excluded, removed
// after the run) that runs `stop-gate-hook.mjs`. Attempt state lives in the job's result dir
// (outside the workspace) and is merged into the job result (`stopGate`, `stopGateAttempts`,
// `stopGateSummary` when exhausted, `friction` on infra errors).
import { chmodSync, copyFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync, appendFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { coerceBool, isPlainObject } from '../lib/hires.mjs';

export const STOP_GATE_DEFAULT_JOB_TYPES = ['feature', 'review-round', 'fix-ci', 'rebase'];
export const STOP_GATE_HOOK_SOURCE = join(dirname(fileURLToPath(import.meta.url)), 'stop-gate-hook.mjs');
const SETTINGS_REL = '.claude/settings.local.json';
const HOOK_MARKER = 'nano-stop-gate';

const posInt = (v, d) => { const n = Number(v); return Number.isFinite(n) && n > 0 ? Math.floor(n) : d; };

// Normalize the raw envelope value; null when absent or disabled.
export function normalizeStopGate(raw) {
  let v = raw;
  if (typeof v === 'string') { try { v = JSON.parse(v); } catch { return null; } }
  if (!isPlainObject(v) || !coerceBool(v.enabled, false)) return null;
  let jobTypes = v.jobTypes;
  if (typeof jobTypes === 'string') jobTypes = jobTypes.split(',');
  jobTypes = Array.isArray(jobTypes) ? jobTypes.map((t) => String(t).trim()).filter(Boolean) : STOP_GATE_DEFAULT_JOB_TYPES;
  return {
    enabled: true,
    maxAttempts: posInt(v.maxAttempts, 3),
    tailLines: posInt(v.tailLines, 80),
    tailBytes: posInt(v.tailBytes, 8192),
    jobTypes,
    command: typeof v.command === 'string' && v.command.trim() ? v.command.trim() : undefined,
  };
}

// The task segment of a job type: `senior:feature` → `feature`.
export function jobTaskSegment(jobType) {
  const s = String(jobType ?? '');
  return s.slice(s.lastIndexOf(':') + 1);
}

export function stopGateApplies(stopGate, jobType) {
  return !!(stopGate?.enabled && stopGate.jobTypes.includes(jobTaskSegment(jobType)));
}

function isTracked(workspaceDir, rel) {
  const r = spawnSync('git', ['ls-files', '--error-unmatch', rel], { cwd: workspaceDir, stdio: 'ignore' });
  return r.status === 0;
}

// Install the per-job hook. Returns null when not installed, else { statePath, settingsPath, cleanup }.
export function installStopGate({ workspaceDir, resultDir, stopGate, timeoutMs = 540_000, nodePath = process.execPath, logger = null }) {
  if (!workspaceDir || !resultDir || !stopGate?.enabled) return null;
  const settingsPath = join(workspaceDir, SETTINGS_REL);
  if (isTracked(workspaceDir, SETTINGS_REL)) { logger?.warn?.(`[stop-gate] ${SETTINGS_REL} is tracked in the repository; not installing the stop gate`); return null; }
  const dir = join(resultDir, 'stop-gate');
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const hookPath = join(dir, 'stop-gate-hook.mjs');
  copyFileSync(STOP_GATE_HOOK_SOURCE, hookPath);
  chmodSync(hookPath, 0o444);
  const statePath = join(dir, 'state.json');
  const configPath = join(dir, 'config.json');
  writeFileSync(statePath, JSON.stringify({ attempts: 0 }));
  writeFileSync(configPath, JSON.stringify({ ...stopGate, workspaceDir, statePath, timeoutMs }));
  const previous = existsSync(settingsPath) ? readFileSync(settingsPath, 'utf8') : null;
  let settings = {};
  if (previous != null) { try { settings = JSON.parse(previous); } catch { settings = {}; } }
  if (!isPlainObject(settings)) settings = {};
  const hooks = isPlainObject(settings.hooks) ? settings.hooks : {};
  const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
  const entry = { hooks: [{ type: 'command', command: `${q(nodePath)} ${q(hookPath)} ${q(configPath)} # ${HOOK_MARKER}`, timeout: Math.ceil(timeoutMs / 1000) + 30 }] };
  settings = { ...settings, hooks: { ...hooks, Stop: [...(Array.isArray(hooks.Stop) ? hooks.Stop : []), entry] } };
  mkdirSync(dirname(settingsPath), { recursive: true });
  writeFileSync(settingsPath, `${JSON.stringify(settings, null, 2)}\n`);
  // Keep the per-job file out of every commit.
  try {
    const exclude = join(workspaceDir, '.git', 'info', 'exclude');
    const cur = existsSync(exclude) ? readFileSync(exclude, 'utf8') : '';
    if (!cur.split('\n').includes(`/${SETTINGS_REL}`)) { mkdirSync(dirname(exclude), { recursive: true }); appendFileSync(exclude, `${cur && !cur.endsWith('\n') ? '\n' : ''}/${SETTINGS_REL}\n`); }
  } catch { /* .git may be a file (worktree); the hook still works */ }
  const cleanup = () => {
    try { if (previous != null) writeFileSync(settingsPath, previous); else rmSync(settingsPath, { force: true }); } catch { /* best effort */ }
  };
  return { statePath, settingsPath, cleanup };
}

// The result fields for the job (always `stopGate`/`stopGateAttempts` when installed).
export function readStopGateResult(statePath) {
  if (!statePath) return null;
  let st = {};
  try { st = JSON.parse(readFileSync(statePath, 'utf8')); } catch { st = {}; }
  const out = { stopGate: typeof st.stopGate === 'string' ? st.stopGate : 'not-run', stopGateAttempts: Number(st.attempts) || 0 };
  if (st.stopGate === 'exhausted' && st.summary) out.stopGateSummary = String(st.summary);
  if (Array.isArray(st.friction) && st.friction.length) out.friction = st.friction;
  return out;
}

// Merge the gate fields into the agent's raw result (friction is appended, not replaced).
export function mergeStopGateResult(rawResult, gate) {
  if (!gate) return rawResult;
  const base = isPlainObject(rawResult) ? rawResult : {};
  const { friction, ...rest } = gate;
  const merged = { ...base, ...rest };
  if (friction) merged.friction = [...(Array.isArray(base.friction) ? base.friction : []), ...friction];
  return merged;
}
