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

import { execFile } from 'node:child_process';
import { existsSync, readFileSync, readdirSync, readlinkSync } from 'node:fs';
import { sep } from 'node:path';
import { ABORT_KILL_GRACE_MAX_MS, cwdInRoots, resolveKillGraceMs, workspaceRoots } from './liveness.mjs';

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
    // starttime (field 22): with the pid it identifies one process across pid reuse.
    const start = tail[19] && /^\d+$/.test(tail[19]) ? tail[19] : null;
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
    out.push({ pid, ppid, comm, cwd, cwdDeleted, runTag, owner, start });
  }
  return out;
}

// `lstart` under LC_ALL=C: "Wed Dec 17 06:17:12 2026" (fixed five fields).
const LSTART_RE = '[A-Z][a-z]{2}\\s+[A-Z][a-z]{2}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2}\\s+\\d{4}';

/** Parse `ps -Aww -o pid=,ppid=,lstart=,comm=` lines (lstart optional for old callers). */
export function parsePsComm(text) {
  const map = new Map();
  const withStart = new RegExp(`^\\s*(\\d+)\\s+(\\d+)\\s+(${LSTART_RE})\\s+(.*)$`);
  for (const line of String(text || '').split('\n')) {
    let m = line.match(withStart);
    if (m) { map.set(Number(m[1]), { ppid: Number(m[2]), start: m[3].replace(/\s+/g, ' '), comm: m[4].trim().split('/').pop() }); continue; }
    m = line.match(/^\s*(\d+)\s+(\d+)\s+(.*)$/);
    if (!m) continue;
    map.set(Number(m[1]), { ppid: Number(m[2]), start: null, comm: m[3].trim().split('/').pop() });
  }
  return map;
}

/** Parse `ps -Aww -o pid=,command=` lines into pid → command (arguments only). */
export function parsePsCommands(text) {
  const map = new Map();
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/^\s*(\d+) (.*)$/) || line.match(/^\s*(\d+)\s+(.*)$/);
    if (m) map.set(Number(m[1]), m[2]);
  }
  return map;
}

/**
 * Parse `ps -AEww -o pid=,command=` lines (BSD: the environment is appended to
 * the command). Tags are read ONLY from the environment part, which is what
 * follows the same pid's plain command (`commands`, from `ps -Aww` without -E):
 * a process that merely MENTIONS `NANO_JOB_RUN=` in its arguments is never
 * tagged. When the plain command is unknown or is not a prefix of the -E line,
 * the environment cannot be separated and the process is left untagged (fail
 * closed: it can still match by cwd, never by a tag it may not carry).
 */
export function parsePsEnvTags(text, commands) {
  const map = new Map();
  const runRe = new RegExp(`(?:^|\\s)${JOB_RUN_ENV}=(\\S+)(?=\\s|$)`);
  const ownerRe = new RegExp(`(?:^|\\s)${JOB_OWNER_ENV}=(\\d+)(?=\\s|$)`);
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/^\s*(\d+) (.*)$/);
    if (!m) continue;
    const pid = Number(m[1]);
    const cmd = commands instanceof Map ? commands.get(pid) : undefined;
    if (typeof cmd !== 'string' || !cmd || !m[2].startsWith(cmd)) continue;
    const envPart = m[2].slice(cmd.length);
    if (envPart && !/^\s/.test(envPart)) continue;
    const run = envPart.match(runRe);
    if (!run) continue;
    const owner = envPart.match(ownerRe);
    map.set(pid, { runTag: run[1], owner: owner ? owner[1] : null });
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

export const LIST_TIMEOUT_MAX_MS = 10_000;
export const LIST_TIMEOUT_MIN_MS = 500;

/**
 * macOS: processes via `ps` (tags from `ps -E`, which appends each process's
 * environment; the plain command separates it) and `lsof` (cwd). The commands
 * run ASYNCHRONOUSLY and in parallel, sharing one `timeoutMs`, so a listing
 * never blocks the worker's event loop (heartbeats, cancellation handlers).
 */
export async function listProcessesPs({ run = defaultRun, timeoutMs = LIST_TIMEOUT_MAX_MS } = {}) {
  const t = Math.max(LIST_TIMEOUT_MIN_MS, Math.min(LIST_TIMEOUT_MAX_MS, Number(timeoutMs) || 0));
  const [comm, plain, withEnv, lsof] = await Promise.all([
    run('ps', ['-Aww', '-o', 'pid=,ppid=,lstart=,comm='], t),
    run('ps', ['-Aww', '-o', 'pid=,command='], t),
    run('ps', ['-AEww', '-o', 'pid=,command='], t),
    run('lsof', ['-n', '-P', '-w', '-d', 'cwd', '-Fpn'], t),
  ]);
  if (typeof comm !== 'string') return null;
  const base = parsePsComm(comm);
  const tags = parsePsEnvTags(withEnv || '', parsePsCommands(plain || ''));
  const cwds = parseLsofCwd(lsof || '');
  const out = [];
  for (const [pid, info] of base) {
    const cwd = cwds.get(pid) ?? null;
    const tag = tags.get(pid);
    out.push({ pid, ppid: info.ppid, comm: info.comm, cwd, cwdDeleted: false, runTag: tag?.runTag ?? null, owner: tag?.owner ?? null, tagExact: false, start: info.start ?? null });
  }
  return out;
}

const C_LOCALE_ENV = () => ({ ...process.env, LC_ALL: 'C', LANG: 'C' });

function defaultRun(cmd, args, timeoutMs = LIST_TIMEOUT_MAX_MS) {
  return new Promise((resolve) => {
    try {
      execFile(cmd, args, { encoding: 'utf8', timeout: timeoutMs, killSignal: 'SIGKILL', maxBuffer: 64 * 1024 * 1024, env: C_LOCALE_ENV() }, (err, stdout) => {
        // lsof/ps exit non-zero on partial permission errors / vanished pids: keep usable output.
        if (typeof stdout === 'string' && stdout) resolve(stdout);
        else resolve(err ? null : '');
      });
    } catch { resolve(null); }
  });
}

export async function listProcesses({ platform = process.platform, timeoutMs } = {}) {
  if (platform === 'linux') return listProcessesProc();
  if (platform === 'darwin') return listProcessesPs({ timeoutMs });
  return null;
}

// Identity probes (macOS spawns one `ps` per pid) are bounded by the caller's
// remaining deadline, with a small floor so a probe can still answer at all.
export const IDENTITY_TIMEOUT_MAX_MS = 2_000;
export const IDENTITY_TIMEOUT_MIN_MS = 200;

/**
 * The start identity of a live pid, in the format the listing recorded (Linux
 * starttime ticks, macOS lstart), or null when it cannot be read. Used to make
 * sure a signal never reaches a process that reused a target's pid.
 */
export async function processStartIdentity(pid, { platform = process.platform, procRoot = '/proc', run = defaultRun, timeoutMs = IDENTITY_TIMEOUT_MAX_MS } = {}) {
  if (platform === 'linux') {
    try {
      const stat = readFileSync(`${procRoot}/${pid}/stat`, 'utf8');
      const tail = stat.slice(stat.lastIndexOf(')') + 1).trim().split(/\s+/);
      return tail[19] && /^\d+$/.test(tail[19]) ? tail[19] : null;
    } catch { return null; }
  }
  if (platform === 'darwin') {
    const t = Math.max(IDENTITY_TIMEOUT_MIN_MS, Math.min(IDENTITY_TIMEOUT_MAX_MS, Number(timeoutMs) || 0));
    const out = await run('ps', ['-o', 'lstart=', '-p', String(pid)], t);
    const v = typeof out === 'string' ? out.trim().replace(/\s+/g, ' ') : '';
    return new RegExp(`^${LSTART_RE}$`).test(v) ? v : null;
  }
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
    const inRoots = roots.length > 0 && cwdInRoots(p.cwd, roots);
    // A tag read from a FLATTENED environment (macOS `ps -E`, tagExact false)
    // may be tag-like text inside another variable's value, so it only counts
    // with independent membership evidence: a cwd inside the job workspace.
    const tagged = Boolean(runId) && p.runTag === runId && (p.tagExact !== false || inRoots);
    if (tagged) { out.push(p); continue; }
    if (inRoots && !mine.has(p.pid)) out.push(p);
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
export function selectStaleProcesses(procs, { runsRoot, activeRunIds = new Set(), selfPid = process.pid, kill = (p, s) => process.kill(p, s), exists = existsSync, realpath } = {}) {
  if (!Array.isArray(procs)) return [];
  const mine = descendantsOf(procs, selfPid);
  const ancestors = ancestorsOf(procs, selfPid);
  // Both the configured and the physical runs root: /proc and lsof report the
  // PHYSICAL cwd, so a symlinked C8CTL_NANO_HOME must still match.
  const rootPrefixes = (runsRoot ? workspaceRoots(runsRoot, realpath) : []).map((r) => (r.endsWith(sep) ? r : r + sep));
  const prefixOf = (cwd) => (typeof cwd === 'string' ? rootPrefixes.find((r) => cwd.startsWith(r)) ?? null : null);
  const out = [];
  for (const p of procs) {
    if (p.pid === selfPid || p.pid <= 1 || ancestors.has(p.pid)) continue;
    if (p.runTag) {
      if (activeRunIds.has(p.runTag)) continue;
      const owner = Number(p.owner);
      // Fail closed: a tag without a valid owner pid is not a job tag we set
      // (jobRunEnv always sets both), so it never marks a process stale.
      if (Number.isInteger(owner) && owner > 0) {
        // Our own pid with an inactive run id is a leftover of an earlier process that had this pid.
        const ownerGone = owner === selfPid || !pidAlive(owner, kill);
        // A tag read from a FLATTENED environment (macOS `ps -E`, tagExact
        // false) may be tag-like text inside another variable's value, so on
        // its own it never marks a process stale: it also needs a cwd inside
        // the run workspaces (independent membership evidence).
        const corroborated = p.tagExact !== false || prefixOf(p.cwd) !== null;
        if (ownerGone && corroborated) { out.push({ ...p, reason: 'stale-run' }); continue; }
      }
    }
    const rootPrefix = prefixOf(p.cwd);
    if (rootPrefix && !mine.has(p.pid)) {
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
 * A shutdown deadline that an abort can SHORTEN while it is running: `at()` is
 * the current absolute deadline; when `abortSignal` fires (or has fired) it is
 * clamped to `abortDeadline()`. `dispose()` removes the listener.
 */
export function abortableDeadline(deadlineMs, { abortSignal = null, abortDeadline = () => Date.now() + ABORT_KILL_GRACE_MAX_MS } = {}) {
  let at = deadlineMs;
  const clamp = () => { try { at = Math.min(at, Number(abortDeadline()) || Date.now()); } catch { at = Math.min(at, Date.now()); } };
  let listening = false;
  if (abortSignal?.aborted) clamp();
  else if (abortSignal?.addEventListener) { abortSignal.addEventListener('abort', clamp, { once: true }); listening = true; }
  return {
    at: () => at,
    remaining: () => Math.max(0, at - Date.now()),
    dispose: () => { if (listening) { try { abortSignal.removeEventListener('abort', clamp); } catch { /* best effort */ } listening = false; } },
  };
}

/**
 * SIGTERM every target, wait up to `graceMs` for them to exit, SIGKILL the rest.
 * Returns `{ killed: [{pid, comm}], terminated, forced }` (terminated = exited on
 * SIGTERM, forced = needed SIGKILL). `deadline` (an abortableDeadline) replaces
 * `graceMs` when given, so an abort mid-grace shortens the wait. Identity probes
 * run in parallel, each bounded by the remaining deadline, so their aggregate
 * cost stays inside the budget.
 */
export async function processIsZombie(pid, { platform = process.platform, procRoot = '/proc', run = defaultRun, timeoutMs = IDENTITY_TIMEOUT_MAX_MS } = {}) {
  if (platform === 'linux') {
    try {
      const stat = readFileSync(`${procRoot}/${pid}/stat`, 'utf8');
      return stat.slice(stat.lastIndexOf(')') + 1).trim()[0] === 'Z';
    } catch { return false; }
  }
  if (platform === 'darwin') {
    const t = Math.max(IDENTITY_TIMEOUT_MIN_MS, Math.min(IDENTITY_TIMEOUT_MAX_MS, Number(timeoutMs) || 0));
    try { const out = await run('ps', ['-o', 'stat=', '-p', String(pid)], t); return typeof out === 'string' && out.trim().startsWith('Z'); } catch { return false; }
  }
  return false;
}

export async function terminateProcesses(targets, { graceMs = resolveKillGraceMs(), deadline = null, kill = (p, s) => process.kill(p, s), pollMs = 100, identify = (pid, opts) => processStartIdentity(pid, opts), zombie = (pid, opts) => processIsZombie(pid, opts) } = {}) {
  // A target listed with a `start` identity is revalidated right before each
  // signal: a pid that exited and was reused by an unrelated process (the grace
  // can be minutes) is dropped, never signalled. A target listed WITHOUT an
  // identity (`start: null`: the listing could not read it) is never signalled
  // (fail closed). Targets with no `start` key at all carry no identity contract.
  const dl = deadline || abortableDeadline(Date.now() + Math.max(0, graceMs));
  const sameProcess = async (p) => {
    if (!('start' in p)) return true;
    if (p.start == null) return false;
    try { return (await identify(p.pid, { timeoutMs: dl.remaining() })) === p.start; } catch { return false; }
  };
  // Each target's identity check and its signal run in the SAME task, so a
  // slow probe for one target never widens another's check-to-signal window.
  const signalVerified = async (procs, sig) => {
    const sent = await Promise.all(procs.map(async (p) => {
      if (!(await sameProcess(p))) return false;
      try { kill(p.pid, sig); return true; } catch { return false; /* gone / not ours */ }
    }));
    return procs.filter((_, i) => sent[i]);
  };
  // A zombie (exited, not yet reaped) answers kill(pid, 0) but has terminated.
  const survivors = async (procs) => {
    const live = procs.filter((p) => pidAlive(p.pid, kill));
    const z = await Promise.all(live.map(async (p) => { try { return await zombie(p.pid, { timeoutMs: dl.remaining() }); } catch { return false; } }));
    return live.filter((_, i) => !z[i]);
  };
  const list = (targets || []).filter((p) => Number.isInteger(p.pid) && p.pid > 1);
  const signalled = await signalVerified(list, 'SIGTERM');
  if (!signalled.length) return { killed: [], terminated: 0, forced: 0 };
  let alive = await survivors(signalled);
  while (alive.length && Date.now() < dl.at()) {
    await sleep(Math.min(pollMs, Math.max(1, dl.at() - Date.now())));
    alive = await survivors(alive);
  }
  // exited ones whose pid now names another process fail sameProcess()
  const forced = (await signalVerified(alive, 'SIGKILL')).length;
  return {
    killed: signalled.map((p) => ({ pid: p.pid, comm: p.comm || null })),
    terminated: signalled.length - forced,
    forced,
  };
}

// Time held back from the termination rounds for one last listing + immediate
// SIGKILL, so a process forked during the grace by a SIGTERM-ignoring target is
// still caught inside the deadline.
export const FINAL_SCAN_RESERVE_MAX_MS = 2_000;

/**
 * End-of-job sweep. Run it after the harness has ended and BEFORE the workspace
 * is deleted (so the cwd match still works). Repeats while new matches appear
 * (a dying parent may fork), bounded to a few rounds, then does one final scan
 * (reserved inside the deadline) that SIGKILLs anything new at once. While it
 * runs, `abortSignal` firing shortens the deadline to `abortDeadline()`. Never throws.
 * @param {Record<string, any>} [opts]
 */
export async function sweepJobProcesses({ runId, workspaceDirs = [], selfPid = process.pid, ...rest } = {}) {
  return sweepRounds({ ...rest, select: (procs) => selectJobProcesses(procs, { runId, workspaceDirs, selfPid }) });
}

/**
 * The shared multi-round sweep: list, select, terminate; repeat while new matches
 * appear (a dying parent may fork) within ONE deadline, then a reserved final
 * scan SIGKILLs anything new at once. Never throws.
 */
async function sweepRounds({ select, graceMs = resolveKillGraceMs(), abortSignal = null, abortDeadline, list = listProcesses, kill, identify, platform = process.platform, rounds = 3 } = {}) {
  const result = { killed: [], terminated: 0, forced: 0, supported: sweepSupported(platform) };
  if (!result.supported) return result;
  // One deadline for every round: a process forking during shutdown must not
  // stretch the sweep to `rounds × graceMs` past the caller's budget.
  const dl = abortableDeadline(Date.now() + Math.max(0, graceMs), { abortSignal, ...(abortDeadline ? { abortDeadline } : {}) });
  const reserveFor = () => Math.min(FINAL_SCAN_RESERVE_MAX_MS, Math.floor(Math.max(0, dl.at() - Date.now()) / 4));
  const opts = { ...(kill ? { kill } : {}), ...(identify ? { identify } : {}) };
  const absorb = (r) => { result.killed.push(...r.killed); result.terminated += r.terminated; result.forced += r.forced; };
  const fresh = async (procs) => (await select(procs)).filter((p) => !result.killed.some((k) => k.pid === p.pid));
  try {
    // The final scan's reserve is fixed when the sweep starts (an abort can only shrink it).
    const reserve = reserveFor();
    const termDeadline = { at: () => dl.at() - reserve, remaining: () => Math.max(0, dl.at() - reserve - Date.now()) };
    let clean = false;
    // Listing time counts against the same deadline (the first round always lists).
    for (let i = 0; i < rounds; i += 1) {
      if (i > 0 && Date.now() >= termDeadline.at()) break;
      const targets = await fresh(await list({ platform, timeoutMs: dl.remaining() }));
      if (!targets.length) { clean = true; break; }
      absorb(await terminateProcesses(targets, { deadline: termDeadline, ...opts }));
    }
    if (!clean && result.killed.length && dl.remaining() > 0) {
      // Final scan: anything forked during the grace gets no further grace.
      const targets = await fresh(await list({ platform, timeoutMs: dl.remaining() }));
      if (targets.length) absorb(await terminateProcesses(targets, { graceMs: 0, ...opts }));
    }
  } catch (err) { result.error = err?.message || String(err); }
  finally { dl.dispose(); }
  return result;
}

/**
 * Startup sweep: kill leftovers of earlier runs (see selectStaleProcesses), with
 * the same re-scan + reserved final round as the end-of-job sweep, so a stale
 * process forking during the grace does not leave its child behind. Never throws.
 * @param {Record<string, any>} [opts]
 */
export async function sweepStaleJobProcesses({ runsRoot, activeRunIds = new Set(), selfPid = process.pid, kill, ...rest } = {}) {
  return sweepRounds({
    ...rest,
    ...(kill ? { kill } : {}),
    // Re-read the live run ids every round: a job started mid-sweep must not be swept.
    select: (procs) => selectStaleProcesses(procs, { runsRoot, activeRunIds: typeof activeRunIds === 'function' ? activeRunIds() : activeRunIds, selfPid, ...(kill ? { kill } : {}) }),
  });
}

/** One log line naming what a sweep killed, or null when nothing was. */
export function describeSweep(result, what = 'job') {
  if (!result || !result.killed || !result.killed.length) return null;
  const items = result.killed.slice(0, 20).map((k) => `${k.pid}${k.comm ? ` (${k.comm})` : ''}`).join(', ');
  const more = result.killed.length > 20 ? `, +${result.killed.length - 20} more` : '';
  return `${what} process sweep killed ${result.killed.length} leftover process(es) (${result.forced} needed SIGKILL): ${items}${more}`;
}
