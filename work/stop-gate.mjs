// nwf stop gate (issue #778): nano-workforce emits `io.nanobpm.agentTask.stopGate`
// (`{ enabled, maxAttempts, tailLines, tailBytes, jobTypes, command? }`) on branch-writing
// envelopes. For a HOST job whose type's task segment is in `jobTypes`, the worker installs a
// per-job `Stop` hook in the workspace's `.claude/settings.local.json` (git-excluded, removed
// after the run) that runs `stop-gate-hook.mjs`. Attempt state is held by the worker
// (stop-gate-state.mjs) and is merged into the job result (`stopGate`, `stopGateAttempts`,
// `stopGateSummary` when exhausted, `friction` on infra errors).
import { chmodSync, copyFileSync, mkdirSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { coerceBool, isPlainObject } from '../lib/hires.mjs';
import { dirIdentity, withConfinedDir } from './confined-file.mjs';
import { startStopGateState } from './stop-gate-state.mjs';

export const STOP_GATE_DEFAULT_JOB_TYPES = ['feature', 'review-round', 'fix-ci', 'rebase'];
export const STOP_GATE_HOOK_SOURCE = join(dirname(fileURLToPath(import.meta.url)), 'stop-gate-hook.mjs');
const SETTINGS_DIR = '.claude';
const SETTINGS_NAME = 'settings.local.json';
const SETTINGS_REL = `${SETTINGS_DIR}/${SETTINGS_NAME}`;
const HOOK_MARKER = 'nano-stop-gate';

const posInt = (v, d, max = Number.MAX_SAFE_INTEGER) => { const n = Math.floor(Number(v)); return Number.isFinite(n) && n > 0 ? Math.min(n, max) : d; };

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
    tailBytes: posInt(v.tailBytes, 8192, 65_536),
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

// Install the per-job hook. Resolves to null when not installed, else
// { settingsPath, configPath, result(), cleanup() }. Throws when it cannot be installed safely
// (e.g. `.claude` is a symlink): nothing is left behind and the caller runs the job ungated.
export async function installStopGate({ workspaceDir, resultDir, stopGate, socketDir = null, timeoutMs = 540_000, nodePath = process.execPath, logger = null }) {
  if (!workspaceDir || !resultDir || !stopGate?.enabled) return null;
  if (isTracked(workspaceDir, SETTINGS_REL)) { logger?.warn?.(`[stop-gate] ${SETTINGS_REL} is tracked in the repository; not installing the stop gate`); return null; }
  const rootId = dirIdentity(workspaceDir);
  const state = await startStopGateState({ socketDir, maxAttempts: stopGate.maxAttempts, logger });
  try {
    const dir = join(resultDir, 'stop-gate');
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const hookPath = join(dir, 'stop-gate-hook.mjs');
    copyFileSync(STOP_GATE_HOOK_SOURCE, hookPath);
    chmodSync(hookPath, 0o444);
    const configPath = join(dir, 'config.json');
    writeFileSync(configPath, JSON.stringify({ ...stopGate, workspaceDir, timeoutMs, socketPath: state.socketPath, token: state.token }), { mode: 0o600 });
    const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
    const entry = { hooks: [{ type: 'command', command: `${q(nodePath)} ${q(hookPath)} ${q(configPath)} # ${HOOK_MARKER}`, timeout: Math.ceil(timeoutMs / 1000) + 30 }] };
    // Keep the per-job file out of every commit (before it exists).
    try {
      withConfinedDir(workspaceDir, ['.git', 'info'], { create: true, rootId }, (info) => {
        const cur = info.read('exclude');
        const text = cur?.text ?? '';
        if (!text.split('\n').includes(`/${SETTINGS_REL}`)) info.write('exclude', `${text}${text && !text.endsWith('\n') ? '\n' : ''}/${SETTINGS_REL}\n`, cur?.mode ?? 0o644);
      });
    } catch (e) { logger?.warn?.(`[stop-gate] could not git-exclude ${SETTINGS_REL}: ${e?.message}`); /* .git may be a file (worktree); the hook still works */ }
    let previous = null;
    withConfinedDir(workspaceDir, [SETTINGS_DIR], { create: true, rootId }, (claude) => {
      previous = claude.read(SETTINGS_NAME);
      let settings = {};
      if (previous) { try { settings = JSON.parse(previous.text); } catch { settings = {}; } }
      if (!isPlainObject(settings)) settings = {};
      const hooks = isPlainObject(settings.hooks) ? settings.hooks : {};
      settings = { ...settings, hooks: { ...hooks, Stop: [...(Array.isArray(hooks.Stop) ? hooks.Stop : []), entry] } };
      claude.write(SETTINGS_NAME, `${JSON.stringify(settings, null, 2)}\n`, previous?.mode);
    });
    let done = false;
    const cleanup = () => {
      if (done) return;
      done = true;
      state.close();
      // The agent had the workspace: the directory chain is validated again before touching it.
      try {
        withConfinedDir(workspaceDir, [SETTINGS_DIR], { rootId }, (claude) => {
          if (previous) claude.write(SETTINGS_NAME, previous.text, previous.mode); else claude.remove(SETTINGS_NAME);
        });
      } catch (e) { if (e?.code !== 'ENOENT') logger?.warn?.(`[stop-gate] left ${SETTINGS_REL} alone: ${e?.message}`); }
    };
    return { settingsPath: join(workspaceDir, SETTINGS_REL), configPath, result: state.result, cleanup };
  } catch (e) { state.close(); throw e; }
}

// Merge the gate fields into a result object (friction is appended, not replaced). Used for the
// settled variables and the audit envelope only, AFTER the agent's own variables were judged:
// telemetry must not make an empty run look like it returned a result.
export function mergeStopGateResult(rawResult, gate) {
  if (!gate) return rawResult;
  const { stopGateSummary: _agentValue, ...base } = isPlainObject(rawResult) ? rawResult : {};
  const { friction, ...rest } = gate;
  const merged = { ...base, ...rest };
  if (friction) merged.friction = [...(Array.isArray(base.friction) ? base.friction : []), ...friction];
  return merged;
}
