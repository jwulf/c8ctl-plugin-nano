// End-of-job and startup process sweeps (issue #560).
//
// A harness commonly puts its tool commands in their own session/process group
// (setsid, nohup, daemonizing tools), so a process-group kill misses them and
// they can outlive the job forever. Every host harness is spawned with
// NANO_JOB_RUN=<run id> and NANO_JOB_OWNER=<worker pid>; every descendant
// inherits them, through setsid and nohup too. When a job ends the worker kills
// every process that carries its run id, or whose working directory is inside
// the job's run workspace: SIGTERM, a bounded grace period, then SIGKILL.
//
// Matching is EXACT: a tag must equal the run id (never a prefix), and a cwd
// must equal a root or sit below it with a path separator. The worker itself and
// its untagged helper processes (checkpoint git, the JS deps installer) are never
// touched. Windows: unsupported, every function degrades to a no-op.

import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync, readdirSync, readlinkSync } from 'node:fs';
import { sep } from 'node:path';
import { cwdInRoots, resolveKillGraceMs, workspaceRoots } from './liveness.mjs';

export const JOB_RUN_ENV = 'NANO_JOB_RUN';
export const JOB_OWNER_ENV = 'NANO_JOB_OWNER';

/** The env the worker adds to every host harness so the sweep can find its processes. */
export function jobRunEnv(runId, ownerPid = process.pid) {
  if (typeof runId !== 'string' || !runId) return {};
  return { [JOB_RUN_ENV]: runId, [JOB_OWNER_ENV]: String(ownerPid) };
}

export function sweepSupported(platform = process.platform) {
  return platform === 'linux' || platform === 'darwin';
}

const DELETED_SUFFIX = ' (deleted)';

function envValue(entries, name) {
  const prefix = `${name}=`;
  for (const e of entries) if (e.startsWith(prefix)) return e.slice(prefix.length);
  return null;
}

/** Linux: every visible process with ppid, comm, cwd and the job tags (from /proc). */
export function listProcessesProc({ procRoot = '/proc' } = {}) {
  let names;
  try { names = readdirSync(procRoot); } catch { return null; }
  const out = [];
  for (const name of names) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    let stat;
    try { stat = readFileSync(`${procRoot}/${name}/stat`, 'utf8'); } catch { continue; }
    const lp = stat.indexOf('(');
    const rp = stat.lastIndexOf(')');
    if (lp < 0 || rp < 0) continue;
    const comm = stat.slice(lp + 1, rp);
    const tail = stat.slice(rp + 1).trim().split(/\s+/);
    if (tail[0] === 'Z') continue; // zombie: nothing left to kill
    const ppid = Number(tail[1]);
    let cwd = null;
    let cwdDeleted = false;
    try {
      cwd = readlinkSync(`${procRoot}/${name}/cwd`);
      if (cwd.endsWith(DELETED_SUFFIX)) { cwd = cwd.slice(0, -DELETED_SUFFIX.length); cwdDeleted = true; }
    } catch { /* other user / gone */ }
    let runTag = null;
    let owner = null;
    try {
      const entries = readFileSync(`${procRoot}/${name}/environ`, 'utf8').split('\0');
      runTag = envValue(entries, JOB_RUN_ENV);
      owner = envValue(entries, JOB_OWNER_ENV);
    } catch { /* other user / gone */ }
    out.push({ pid, ppid, comm, cwd, cwdDeleted, runTag, owner });
  }
  return out;
}

/** Parse `ps -Aww -o pid=,ppid=,comm=` lines. */
export function parsePsComm(text) {
  const map = new Map();
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/^\s*(\d+)\s+(\d+)\s+(.*)$/);
    if (!m) continue;
    map.set(Number(m[1]), { ppid: Number(m[2]), comm: m[3].trim().split('/').pop() });
  }
  return map;
}

/** Parse `ps -Aeww -o pid=,command=` lines (BSD: env is appended to the command). */
export function parsePsEnvTags(text) {
  const map = new Map();
  const runRe = new RegExp(`(?:^|\\s)${JOB_RUN_ENV}=(\\S+)(?=\\s|$)`, 'g');
  const ownerRe = new RegExp(`(?:^|\\s)${JOB_OWNER_ENV}=(\\d+)(?=\\s|$)`, 'g');
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/^\s*(\d+)\s+(.*)$/);
    if (!m) continue;
    // The env block follows the arguments, so the LAST occurrence is the real one.
    const runs = [...m[2].matchAll(runRe)];
    if (!runs.length) continue;
    const owners = [...m[2].matchAll(ownerRe)];
    map.set(Number(m[1]), { runTag: runs[runs.length - 1][1], owner: owners.length ? owners[owners.length - 1][1] : null });
  }
  return map;
}

/** Parse `lsof -d cwd -Fpn` records into pid → cwd. */
export function parseLsofCwd(text) {
  const map = new Map();
  let cur = null;
  for (const line of String(text || '').split('\n')) {
    if (line[0] === 'p') cur = Number(line.slice(1));
    else if (line[0] === 'n' && cur != null) { map.set(cur, line.slice(1)); cur = null; }
  }
  return map;
}

/** macOS: processes via `ps` (tags from `ps -E`, which appends each process's environment) and `lsof` (cwd). */
export function listProcessesPs({ run = defaultRun } = {}) {
  const comm = run('ps', ['-Aww', '-o', 'pid=,ppid=,comm=']);
  if (typeof comm !== 'string') return null;
  const base = parsePsComm(comm);
  const tags = parsePsEnvTags(run('ps', ['-AEww', '-o', 'pid=,command=']) || '');
  const cwds = parseLsofCwd(run('lsof', ['-n', '-P', '-w', '-d', 'cwd', '-Fpn']) || '');
  const out = [];
  for (const [pid, info] of base) {
    const cwd = cwds.get(pid) ?? null;
    const tag = tags.get(pid);
    out.push({ pid, ppid: info.ppid, comm: info.comm, cwd, cwdDeleted: false, runTag: tag?.runTag ?? null, owner: tag?.owner ?? null });
  }
  return out;
}

function defaultRun(cmd, args) {
  try {
    const r = spawnSync(cmd, args, { encoding: 'utf8', timeout: 10_000, maxBuffer: 64 * 1024 * 1024 });
    if (r.error && !r.stdout) return null;
    return typeof r.stdout === 'string' ? r.stdout : null;
  } catch { return null; }
}

export function listProcesses({ platform = process.platform } = {}) {
  if (platform === 'linux') return listProcessesProc();
  if (platform === 'darwin') return listProcessesPs();
  return null;
}

/** Pids of `rootPid`'s descendants (not including itself). */
export function descendantsOf(procs, rootPid) {
  const kids = new Map();
  for (const p of procs) {
    if (!kids.has(p.ppid)) kids.set(p.ppid, []);
    kids.get(p.ppid).push(p.pid);
  }
  const seen = new Set();
  const stack = [...(kids.get(rootPid) || [])];
  while (stack.length) {
    const pid = stack.pop();
    if (seen.has(pid) || pid === rootPid) continue;
    seen.add(pid);
    for (const k of kids.get(pid) || []) stack.push(k);
  }
  return seen;
}

/**
 * The processes that belong to one job: tagged with exactly `runId`, or whose
 * cwd is inside one of `workspaceDirs`. Never the worker itself, its ancestors,
 * or an UNTAGGED descendant of the worker (its own helpers).
 */
export function selectJobProcesses(procs, { runId = null, workspaceDirs = [], selfPid = process.pid, realpath } = {}) {
  if (!Array.isArray(procs)) return [];
  const roots = [];
  for (const d of workspaceDirs) if (d) roots.push(...workspaceRoots(d, realpath));
  const mine = descendantsOf(procs, selfPid);
  const ancestors = ancestorsOf(procs, selfPid);
  const out = [];
  for (const p of procs) {
    if (p.pid === selfPid || p.pid <= 1 || ancestors.has(p.pid)) continue;
    const tagged = Boolean(runId) && p.runTag === runId;
    if (tagged) { out.push(p); continue; }
    if (roots.length && cwdInRoots(p.cwd, roots) && !mine.has(p.pid)) out.push(p);
  }
  return out;
}

function ancestorsOf(procs, pid) {
  const byPid = new Map(procs.map((p) => [p.pid, p]));
  const out = new Set();
  let cur = byPid.get(pid);
  while (cur && cur.ppid > 1 && !out.has(cur.ppid)) { out.add(cur.ppid); cur = byPid.get(cur.ppid); }
  return out;
}

function pidAlive(pid, kill) {
  try { kill(pid, 0); return true; } catch (err) { return err?.code === 'EPERM'; }
}

/**
 * Leftovers from earlier runs, for the startup sweep: tagged processes whose
 * owning worker is dead (or is this process, under a run id that is not active),
 * and processes whose cwd is a run workspace under `runsRoot` that no longer exists.
 */
export function selectStaleProcesses(procs, { runsRoot, activeRunIds = new Set(), selfPid = process.pid, kill = (p, s) => process.kill(p, s), exists = existsSync } = {}) {
  if (!Array.isArray(procs)) return [];
  const mine = descendantsOf(procs, selfPid);
  const ancestors = ancestorsOf(procs, selfPid);
  const rootPrefix = runsRoot ? (runsRoot.endsWith(sep) ? runsRoot : runsRoot + sep) : null;
  const out = [];
  for (const p of procs) {
    if (p.pid === selfPid || p.pid <= 1 || ancestors.has(p.pid)) continue;
    if (p.runTag) {
      if (activeRunIds.has(p.runTag)) continue;
      const owner = Number(p.owner);
      // Our own pid with an inactive run id is a leftover of an earlier process that had this pid.
      const ownerGone = !(owner > 0) || owner === selfPid || !pidAlive(owner, kill);
      if (ownerGone) { out.push({ ...p, reason: 'stale-run' }); continue; }
    }
    if (rootPrefix && typeof p.cwd === 'string' && p.cwd.startsWith(rootPrefix) && !mine.has(p.pid)) {
      // agent-runs/<worker-ns>/run-*/… : stale when the run dir itself is gone.
      const rel = p.cwd.slice(rootPrefix.length).split(sep);
      const runIdx = rel.findIndex((seg) => seg.startsWith('run-'));
      if (runIdx < 0) continue;
      const runDir = rootPrefix + rel.slice(0, runIdx + 1).join(sep);
      // Only the run dir's absence marks it stale: a deleted cwd alone may be a
      // temp subdir of a live job whose workspace still exists.
      if (!exists(runDir)) out.push({ ...p, reason: 'deleted-workspace' });
    }
  }
  return out;
}

const sleep = (ms) => new Promise((r) => { setTimeout(r, ms); });

/**
 * SIGTERM every target, wait up to `graceMs` for them to exit, SIGKILL the rest.
 * Returns `{ killed: [{pid, comm}], terminated, forced }` (terminated = exited on
 * SIGTERM, forced = needed SIGKILL).
 */
export async function terminateProcesses(targets, { graceMs = resolveKillGraceMs(), kill = (p, s) => process.kill(p, s), pollMs = 100 } = {}) {
  const list = (targets || []).filter((p) => Number.isInteger(p.pid) && p.pid > 1);
  const signalled = [];
  for (const p of list) {
    try { kill(p.pid, 'SIGTERM'); signalled.push(p); } catch { /* already gone / not ours */ }
  }
  if (!signalled.length) return { killed: [], terminated: 0, forced: 0 };
  const deadline = Date.now() + Math.max(0, graceMs);
  let alive = signalled.filter((p) => pidAlive(p.pid, kill));
  while (alive.length && Date.now() < deadline) {
    await sleep(Math.min(pollMs, Math.max(1, deadline - Date.now())));
    alive = alive.filter((p) => pidAlive(p.pid, kill));
  }
  let forced = 0;
  for (const p of alive) {
    try { kill(p.pid, 'SIGKILL'); forced += 1; } catch { /* gone */ }
  }
  return {
    killed: signalled.map((p) => ({ pid: p.pid, comm: p.comm || null })),
    terminated: signalled.length - forced,
    forced,
  };
}

/**
 * End-of-job sweep. Run it after the harness has ended and BEFORE the workspace
 * is deleted (so the cwd match still works). Repeats while new matches appear
 * (a dying parent may fork), bounded to a few rounds. Never throws.
 */
export async function sweepJobProcesses({ runId, workspaceDirs = [], graceMs = resolveKillGraceMs(), list = listProcesses, kill, selfPid = process.pid, platform = process.platform, rounds = 3 } = {}) {
  const result = { killed: [], terminated: 0, forced: 0, supported: sweepSupported(platform) };
  if (!result.supported) return result;
  // One deadline for every round: a process forking during shutdown must not
  // stretch the sweep to `rounds × graceMs` past the caller's budget.
  const deadline = Date.now() + Math.max(0, graceMs);
  try {
    for (let i = 0; i < rounds; i += 1) {
      const procs = list({ platform });
      const targets = selectJobProcesses(procs, { runId, workspaceDirs, selfPid })
        .filter((p) => !result.killed.some((k) => k.pid === p.pid));
      if (!targets.length) break;
      const r = await terminateProcesses(targets, { graceMs: Math.max(0, deadline - Date.now()), ...(kill ? { kill } : {}) });
      result.killed.push(...r.killed);
      result.terminated += r.terminated;
      result.forced += r.forced;
    }
  } catch (err) { result.error = err?.message || String(err); }
  return result;
}

/** Startup sweep: kill leftovers of earlier runs (see selectStaleProcesses). Never throws. */
export async function sweepStaleJobProcesses({ runsRoot, activeRunIds = new Set(), graceMs = resolveKillGraceMs(), list = listProcesses, kill, selfPid = process.pid, platform = process.platform } = {}) {
  const result = { killed: [], terminated: 0, forced: 0, supported: sweepSupported(platform) };
  if (!result.supported) return result;
  try {
    const targets = selectStaleProcesses(list({ platform }), { runsRoot, activeRunIds, selfPid, ...(kill ? { kill } : {}) });
    if (targets.length) Object.assign(result, await terminateProcesses(targets, { graceMs, ...(kill ? { kill } : {}) }));
  } catch (err) { result.error = err?.message || String(err); }
  return result;
}

/** One log line naming what a sweep killed, or null when nothing was. */
export function describeSweep(result, what = 'job') {
  if (!result || !result.killed || !result.killed.length) return null;
  const items = result.killed.slice(0, 20).map((k) => `${k.pid}${k.comm ? ` (${k.comm})` : ''}`).join(', ');
  const more = result.killed.length > 20 ? `, +${result.killed.length - 20} more` : '';
  return `${what} process sweep killed ${result.killed.length} leftover process(es) (${result.forced} needed SIGKILL): ${items}${more}`;
}
