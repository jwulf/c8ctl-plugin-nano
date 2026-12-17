// Orphaned-command backstop (issue #407). nano-coder's bash tool runs each command
// in a session of its own (setsid), so killing the harness's process group leaves a
// still-running command alive, reparented to init/launchd, in a run dir the worker
// is about to delete. Before a run dir is removed we find every process whose cwd
// is inside it and kill it, logging each one (which also tells whether the
// nano-coder fix, https://github.com/nanobpm/nano-coder/issues/436, is working).

import { execFileSync } from 'node:child_process';
import { readFileSync, readdirSync, readlinkSync, realpathSync } from 'node:fs';
import { resolve as resolvePath, sep } from 'node:path';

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

function listCwds({ platform = process.platform } = {}) {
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
    const text = execFileSync('lsof', ['-w', '-a', '-d', 'cwd', '-Fpn', '-u', String(process.getuid?.() ?? '')], { encoding: 'utf8', timeout: 10_000, stdio: ['ignore', 'pipe', 'ignore'] });
    return parseLsofCwd(text);
  } catch (err) {
    return parseLsofCwd(err?.stdout || ''); // lsof exits 1 on partial results
  }
}

function commandOf(pid) {
  try { return readFileSyncSafe(`/proc/${pid}/cmdline`).split('\0').filter(Boolean).join(' ').slice(0, 200); } catch { /* */ }
  try { return execFileSync('ps', ['-o', 'command=', '-p', String(pid)], { encoding: 'utf8', timeout: 2000, stdio: ['ignore', 'pipe', 'ignore'] }).trim().slice(0, 200); } catch { return ''; }
}

function readFileSyncSafe(p) { return readFileSync(p, 'utf8'); }

// Processes (other than this one) whose working directory is under `dir`.
export function findProcessesUnder(dir, { _listCwds = listCwds } = {}) {
  if (!dir) return [];
  const roots = [...new Set([resolvePath(dir), realOrResolved(dir)])];
  return _listCwds().filter(({ pid, cwd }) => pid !== process.pid && pid > 1 && roots.some((r) => isPathInside(cwd, r)));
}

// Kill (SIGKILL) every process whose cwd is under `dir`; logs each. Never throws.
export function killProcessesUnder(dir, { logger = console, what = 'run dir', _listCwds, _kill = (pid, sig) => process.kill(pid, sig), _command = commandOf } = {}) {
  if (process.env.NANO_ORPHAN_REAP === 'off') return [];
  let found = [];
  try { found = findProcessesUnder(dir, _listCwds ? { _listCwds } : {}); } catch { return []; }
  const killed = [];
  for (const { pid, cwd } of found) {
    const cmd = _command(pid);
    try { _kill(pid, 'SIGKILL'); killed.push(pid); } catch { continue; }
    try { logger?.warn?.(`[cleanup] killed orphan pid ${pid} left in ${what} ${dir} (cwd ${cwd})${cmd ? `: ${cmd}` : ''}`); } catch { /* */ }
  }
  return killed;
}
