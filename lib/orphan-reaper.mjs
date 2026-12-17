// Orphaned-command backstop (issue #407). nano-coder's bash tool runs each command
// in a session of its own (setsid), so killing the harness's process group leaves a
// still-running command alive, reparented to init/launchd, in a run dir the worker
// is about to delete. Before a run dir is removed we find every process whose cwd
// is inside it and kill it, logging each one (which also tells whether the
// nano-coder fix, https://github.com/nanobpm/nano-coder/issues/436, is working).

import { execFileSync } from 'node:child_process';
import { readFileSync, readdirSync, readlinkSync, realpathSync } from 'node:fs';
import { resolve as resolvePath, sep } from 'node:path';
import { processSecretMasker } from './secret-mask.mjs';

function realOrResolved(p) {
  try { return realpathSync(p); } catch { return resolvePath(p); }
}

export function isPathInside(path, dir) {
  if (typeof path !== 'string' || !path) return false;
  const p = path.replace(/ \(deleted\)$/, '');
  return p === dir || p.startsWith(dir.endsWith(sep) ? dir : dir + sep);
}

// Parse `lsof -a -d cwd -Fpn` output: `p<pid>` then `n<path>` lines.
export function parseLsofCwd(text) {
  const out = [];
  let pid = null;
  for (const line of String(text || '').split('\n')) {
    if (line.startsWith('p')) pid = Number(line.slice(1));
    else if (line.startsWith('n') && Number.isInteger(pid)) out.push({ pid, cwd: line.slice(1) });
  }
  return out;
}

// Shared wall-clock budget for the synchronous macOS lsof probes of ONE sweep
// (discovery + batched revalidation), so a slow lsof cannot stall the worker's
// event loop for longer than this in total (issue #393 review).
export const LSOF_SWEEP_BUDGET_MS = 4_000;

function listCwds({ platform = process.platform, timeoutMs = LSOF_SWEEP_BUDGET_MS } = {}) {
  if (platform === 'linux') {
    let names;
    try { names = readdirSync('/proc'); } catch { return []; }
    const out = [];
    for (const name of names) {
      if (!/^\d+$/.test(name)) continue;
      try { out.push({ pid: Number(name), cwd: readlinkSync(`/proc/${name}/cwd`) }); } catch { /* gone or not ours */ }
    }
    return out;
  }
  if (platform === 'win32') return [];
  try {
    const text = execFileSync('lsof', ['-w', '-a', '-d', 'cwd', '-Fpn', '-u', String(process.getuid?.() ?? '')], { encoding: 'utf8', timeout: Math.max(1, timeoutMs), stdio: ['ignore', 'pipe', 'ignore'] });
    return parseLsofCwd(text);
  } catch (err) {
    return parseLsofCwd(err?.stdout || ''); // lsof exits 1 on partial results
  }
}

export const COMMAND_DISPLAY_MAX = 200;

// Mask the FULL command first, then truncate: truncating first could cut a secret
// so that its remaining prefix no longer matches any detector and leaks.
export function displayCommand(raw, { masker = processSecretMasker(), max = COMMAND_DISPLAY_MAX } = {}) {
  let masked;
  try { masked = masker.mask(String(raw ?? '')); } catch { return ''; }
  return masked.length > max ? masked.slice(0, max) : masked;
}

function rawCommandOf(pid) {
  try { return readFileSyncSafe(`/proc/${pid}/cmdline`).split('\0').filter(Boolean).join(' '); } catch { /* */ }
  try { return execFileSync('ps', ['-o', 'command=', '-p', String(pid)], { encoding: 'utf8', timeout: 2000, stdio: ['ignore', 'pipe', 'ignore'] }).trim(); } catch { return ''; }
}

function commandOf(pid) { return displayCommand(rawCommandOf(pid)); }

// Linux process start time (field 22 of /proc/<pid>/stat) — a PID-reuse guard.
function startTimeOf(pid) {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
    const tail = stat.slice(stat.lastIndexOf(')') + 1).trim().split(/\s+/);
    return tail[19] ?? null;
  } catch { return null; }
}

// Current cwds of `pids` (Map pid -> cwd; absent when it cannot be established).
// macOS revalidates every candidate in ONE bounded lsof call, never one per pid.
export function cwdsOf(pids, { platform = process.platform, timeoutMs = LSOF_SWEEP_BUDGET_MS, _exec = execFileSync } = {}) {
  const out = new Map();
  if (!pids.length || platform === 'win32') return out;
  if (platform === 'linux') {
    for (const pid of pids) { try { out.set(pid, readlinkSync(`/proc/${pid}/cwd`)); } catch { /* gone */ } }
    return out;
  }
  if (timeoutMs <= 0) return out; // budget spent: nothing revalidated, so nothing is killed
  let text = '';
  try { text = _exec('lsof', ['-w', '-a', '-d', 'cwd', '-Fpn', '-p', pids.join(',')], { encoding: 'utf8', timeout: timeoutMs, stdio: ['ignore', 'pipe', 'ignore'] }); } catch (err) { text = err?.stdout || ''; }
  for (const { pid, cwd } of parseLsofCwd(text)) if (pids.includes(pid)) out.set(pid, cwd);
  return out;
}

function readFileSyncSafe(p) { return readFileSync(p, 'utf8'); }

// Processes (other than this one) whose working directory is under `dir`.
export function findProcessesUnder(dir, { _listCwds = listCwds, timeoutMs } = {}) {
  if (!dir) return [];
  const roots = [...new Set([resolvePath(dir), realOrResolved(dir)])];
  return _listCwds(timeoutMs === undefined ? {} : { timeoutMs }).filter(({ pid, cwd }) => pid !== process.pid && pid > 1 && roots.some((r) => isPathInside(cwd, r)));
}

function rootsOf(dir) { return [...new Set([resolvePath(dir), realOrResolved(dir)])]; }

// Kill (SIGKILL) every process whose cwd is under `dir`; logs each. Never throws.
// The PIDs come from an earlier whole-host snapshot, so each candidate is
// revalidated right before it is signalled: its cwd must still be inside `dir`
// and (Linux) its start time must match the one recorded at discovery, else the
// PID may have been reused by an unrelated process and it is skipped.
// argv is OMITTED by default (`includeCommand: true` opts in): it is truncated before any
// job masker runs, so a secret crossing the cutoff could leave an unrecognisable prefix.
export function killProcessesUnder(dir, { logger = console, what = 'run dir', includeCommand = false, _listCwds, _kill = (pid, sig) => process.kill(pid, sig), _command = commandOf, _cwdOf, _cwdsOf = cwdsOf, _startTimeOf = startTimeOf, budgetMs = LSOF_SWEEP_BUDGET_MS, _now = Date.now } = {}) {
  if (process.env.NANO_ORPHAN_REAP === 'off') return [];
  const deadline = _now() + budgetMs;
  let found = [];
  try { found = findProcessesUnder(dir, { ...(_listCwds ? { _listCwds } : {}), timeoutMs: budgetMs }).map((e) => ({ ...e, start: _startTimeOf(e.pid) })); } catch { return []; }
  const roots = rootsOf(dir);
  const killed = [];
  let current = new Map();
  if (!_cwdOf && found.length) { try { current = _cwdsOf(found.map((e) => e.pid), { timeoutMs: deadline - _now() }); } catch { current = new Map(); } }
  for (const { pid, cwd, start } of found) {
    const cmd = includeCommand ? _command(pid) : '';
    const nowCwd = _cwdOf ? _cwdOf(pid) : current.get(pid);
    if (!nowCwd || !roots.some((r) => isPathInside(nowCwd, r))) continue;
    if (start !== null && _startTimeOf(pid) !== start) continue;
    try { _kill(pid, 'SIGKILL'); killed.push(pid); } catch { continue; }
    try { logger?.warn?.(`[cleanup] killed orphan pid ${pid} left in ${what} ${dir} (cwd ${cwd})${cmd ? `: ${cmd}` : ''}`); } catch { /* */ }
  }
  return killed;
}
