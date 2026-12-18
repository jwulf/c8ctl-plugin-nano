// Process-tree and workspace CPU sampling for idle liveness. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync, readlinkSync, realpathSync } from 'node:fs';
import { resolve as resolvePath, sep } from 'node:path';
import { isPlainObject } from '../lib/hires.mjs';
import { MAX_TASK_HARD_CAP_MS, MAX_TASK_IDLE_TIMEOUT_MS, MAX_TASK_RECOVERY_WINDOW_MS } from './task-envelope.mjs';

export function joinCapped(chunks) {
  if (!chunks.length) return '';
  let buf = Buffer.concat(chunks);
  let i = buf.length - 1;
  let cont = 0;
  while (i >= 0 && (buf[i] & 0xc0) === 0x80 && cont < 3) { i -= 1; cont += 1; }
  if (i >= 0) {
    const lead = buf[i];
    let needed;
    if ((lead & 0x80) === 0x00) needed = 0;
    else if ((lead & 0xe0) === 0xc0) needed = 1;
    else if ((lead & 0xf0) === 0xe0) needed = 2;
    else if ((lead & 0xf8) === 0xf0) needed = 3;
    else needed = -1;
    if (needed > 0 && cont < needed) buf = buf.subarray(0, i);
  }
  return buf.toString('utf8');
}

// Issue #560: graceful cancel. The harness gets SIGTERM first (so it can run its
// own cleanup, e.g. nano-coder's procreap), then SIGKILL after a bounded grace
// period to whatever is left of its process group. A harness that exits on
// SIGTERM is never sent SIGKILL (the group signal finds no leader; ESRCH).
export const DEFAULT_KILL_GRACE_MS = 10_000;
export const MAX_KILL_GRACE_MS = 300_000;

export function resolveKillGraceMs(env = process.env) {
  const raw = env?.NANO_KILL_GRACE_MS;
  if (raw === undefined || raw === null || String(raw).trim() === '') return DEFAULT_KILL_GRACE_MS;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 0) return DEFAULT_KILL_GRACE_MS;
  return Math.min(Math.floor(n), MAX_KILL_GRACE_MS);
}

// On an abort (worker force-stop / lease loss) the harness grace is capped so
// harness termination fits inside the force-stop window: the supervisor SIGKILLs
// the worker after WORKER_FORCE_STOP_BACKSTOP_MS, and a worker killed before its
// harness's SIGKILL timer fires would leave the harness alive.
export const ABORT_KILL_GRACE_MAX_MS = 5_000;

/** killTree with the abort-aware grace: capped if aborted now, shortened if aborted later. */
export function killTreeFor(child, abortSignal, opts = {}) {
  return killTree(child, { graceMs: killGraceFor(abortSignal), abortSignal, ...opts });
}

/** The kill grace for a harness, capped while `abortSignal` has fired. */
export function killGraceFor(abortSignal, env = process.env) {
  const grace = resolveKillGraceMs(env);
  return abortSignal?.aborted ? Math.min(grace, ABORT_KILL_GRACE_MAX_MS) : grace;
}

// Pending shutdowns per child: capture paths await these (awaitKill) before
// resolving the run, so workspace removal never SIGKILLs a harness that is still
// inside its SIGTERM grace period (issue #407).
const pendingKills = new WeakMap();

export function killGraceMs(env = process.env) { return resolveKillGraceMs(env); }

export function killTree(child, opts = {}) {
  if (!child) return Promise.resolve();
  const existing = pendingKills.get(child);
  if (existing) return existing;
  const done = killTreeOnce(child, opts);
  pendingKills.set(child, done);
  done.then(() => { try { process.kill(-child.pid, 0); } catch (err) { if (err?.code !== 'EPERM') untrackProcessGroup(child); } });
  return done;
}

function killTreeOnce(child, { graceMs = resolveKillGraceMs(), abortSignal = null, _kill = (pid, sig) => process.kill(pid, sig), kill = _kill, platform = process.platform, settleMs = 2_000, pollMs = 100, groupHasLive = (g) => groupHasLiveMember(g, { platform }) } = {}) {
  // Returns a promise that settles once the harness's whole process GROUP is
  // gone (a `shell: true` runner's shell can exit on SIGTERM while the harness
  // it started keeps running), or — as a backstop — `settleMs` after the final
  // SIGKILL, so the wait is bounded by graceMs + settleMs. Never rejects.
  // The group is polled; once it is empty the escalation timer is retired, so a
  // later SIGKILL can never hit an unrelated group that reused the id.
  const pid = child?.pid;
  const exited = () => child?.exitCode != null || child?.signalCode != null;
  let resolveDone;
  const done = new Promise((r) => { resolveDone = r; });
  let backstop = null;
  let timer = null;
  let poller = null;
  let settled = false;
  const settle = () => {
    if (settled) return;
    settled = true;
    if (backstop) clearTimeout(backstop);
    if (timer) clearTimeout(timer);
    if (poller) clearInterval(poller);
    resolveDone();
  };
  const armBackstop = () => {
    if (backstop || settled) return;
    backstop = setTimeout(settle, Math.max(0, settleMs));
    backstop.unref?.();
  };
  if (!child) { settle(); return done; }
  if (platform === 'win32' || typeof pid !== 'number') {
    // Windows has no process groups or SIGTERM delivery: kill the child directly.
    if (exited()) { settle(); return done; }
    if (typeof child.once === 'function') child.once('exit', settle);
    try { child.kill('SIGKILL'); } catch { /* already gone */ }
    armBackstop();
    return done;
  }
  const groupGone = () => {
    try { kill(-pid, 0); } catch (err) { return err?.code !== 'EPERM'; }
    // kill(-pgid, 0) also succeeds for a ZOMBIE-only group (unreaped members,
    // e.g. under a non-reaping PID 1): nothing is left to kill, so it is gone.
    let live = null;
    try { live = groupHasLive(pid); } catch { live = null; }
    return live === false;
  };
  let group = true;
  try { kill(-pid, 'SIGTERM'); } catch {
    group = false;
    try { if (!exited()) child.kill('SIGTERM'); } catch { /* already gone */ }
  }
  if (group) {
    poller = setInterval(() => { if (groupGone()) settle(); }, Math.max(1, pollMs));
    // Deliberately REFERENCED: once pipe cleanup drops the last handles, this
    // poller is what keeps Node alive until the group is reaped (the timers
    // below are unref'd); settle() clears it, and the backstop bounds it.
  } else if (exited()) {
    settle();
    return done;
  } else if (typeof child.once === 'function') {
    child.once('exit', settle);
  }
  const final = () => {
    if (settled) return;
    armBackstop();
    if (group) {
      if (groupGone()) { settle(); return; }
      try { kill(-pid, 'SIGKILL'); return; } catch { /* group empty */ }
    }
    try { if (!exited()) child.kill('SIGKILL'); } catch { /* already gone */ }
  };
  if (!(graceMs > 0)) { final(); return done; }
  const startedAt = Date.now();
  timer = setTimeout(final, graceMs);
  timer.unref?.();
  // An abort (force-stop) that lands DURING the grace shortens what is left of
  // it to ABORT_KILL_GRACE_MAX_MS, so a long configured grace cannot outlive the
  // worker's force-stop window.
  if (abortSignal && !abortSignal.aborted && typeof abortSignal.addEventListener === 'function') {
    const onAbort = () => {
      if (settled || !timer) return;
      const left = graceMs - (Date.now() - startedAt);
      if (left <= ABORT_KILL_GRACE_MAX_MS) return;
      clearTimeout(timer);
      timer = setTimeout(final, ABORT_KILL_GRACE_MAX_MS);
      timer.unref?.();
    };
    abortSignal.addEventListener('abort', onAbort, { once: true });
    done.then(() => { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } });
  }
  return done;
}

/**
 * Whether process group `pgid` has a member that is not a zombie: true/false
 * on Linux (from /proc), null (unknown) elsewhere or when /proc is unreadable.
 */
export function groupHasLiveMember(pgid, { platform = process.platform, procRoot = '/proc' } = {}) {
  if (platform !== 'linux') return null;
  let entries;
  try { entries = readdirSync(procRoot); } catch { return null; }
  let sawMember = false;
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    let stat;
    try { stat = readFileSync(`${procRoot}/${name}/stat`, 'utf8'); } catch { continue; }
    const close = stat.lastIndexOf(')');
    if (close < 0) continue;
    const f = stat.slice(close + 2).split(' ');
    if (Number(f[2]) !== pgid) continue;
    sawMember = true;
    if (f[0] !== 'Z' && f[0] !== 'X') return true;
  }
  // No member listed at all: leave it to kill(-pgid, 0) (e.g. a hidden pid namespace).
  return sawMember ? false : null;
}

// #393: an abort that lands while a timed-out/idle/failed run is still shutting
// down (inside the SIGTERM grace) must still settle as aborted, so aborted-run
// recovery and cleanup deadlines apply and no retry is consumed. A clean success
// is left alone. #632: a force-reaped turn (`forcedReap`: the harness did not
// exit on its own and was still being reaped) is NOT a clean exit — an abort that
// lands during that grace/reap must settle as aborted too, so the worker promotes
// the aborted-run checkpoint and arms the recovery deadline.
export function reflectAbort(result, abortSignal) {
  if (!abortSignal || !abortSignal.aborted || !result || result.aborted) return result;
  if (result.ok && !result.forcedReap) return result;
  return { ...result, ok: false, error: 'aborted', aborted: true };
}

export function awaitKill(child) {
  return (child && pendingKills.get(child)) || Promise.resolve();
}

// Issue #393: every harness started in its own process group is tracked here
// until it exits, so a worker that exits before a (stuck) force abort completes
// can still SIGKILL each whole group synchronously on the way out.
const liveGroups = new Map(); // pgid -> child
let exitHookInstalled = false;

export function trackProcessGroup(child, { detached = true } = {}) {
  if (!detached || process.platform === 'win32' || !child || typeof child.pid !== 'number') return;
  const pid = child.pid;
  liveGroups.set(pid, child);
  // The group may outlive its leader, so forget it only once the leader has exited
  // AND the group is gone, so a recycled pid is never signalled later.
  // A zombie-only group still answers signal 0 on Linux; groupHasLiveMember
  // (false = only zombies) lets it be forgotten instead of polled forever.
  const groupGone = () => {
    try { process.kill(-pid, 0); } catch (err) { return err?.code !== 'EPERM'; }
    try { return groupHasLiveMember(pid) === false; } catch { return false; }
  };
  const forget = () => { if (liveGroups.get(pid) === child) liveGroups.delete(pid); };
  try {
    child.once?.('exit', () => {
      if (groupGone()) { forget(); return; }
      const t = setInterval(() => { if (groupGone() || liveGroups.get(pid) !== child) { clearInterval(t); forget(); } }, 1000);
      t.unref?.();
    });
  } catch { /* best effort */ }
  if (!exitHookInstalled) {
    exitHookInstalled = true;
    try { process.once('exit', () => { killAllProcessGroupsSync(); }); } catch { /* best effort */ }
  }
}

export function liveProcessGroups() { return [...liveGroups.keys()]; }

// SIGKILL every tracked process group (synchronous; safe in an exit handler).
// Returns the pgids that were signalled. Groups that are already gone are dropped.
export function killAllProcessGroupsSync({ _kill = (pid, sig) => process.kill(pid, sig) } = {}) {
  const killed = [];
  for (const [pgid, child] of liveGroups) {
    try { _kill(-pgid, 'SIGKILL'); killed.push(pgid); } catch {
      try { if (child && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL'); } catch { /* gone */ }
    }
    liveGroups.delete(pgid);
  }
  return killed;
}

export function untrackProcessGroup(child) {
  if (child && typeof child.pid === 'number') liveGroups.delete(child.pid);
}

export function parsePsTime(token) {
  if (typeof token !== 'string') return 0;
  let s = token.trim();
  let days = 0;
  const dash = s.indexOf('-');
  if (dash !== -1) { days = Number(s.slice(0, dash)) || 0; s = s.slice(dash + 1); }
  const parts = s.split(':').map((p) => Number.parseFloat(p));
  if (parts.length === 0 || parts.some((n) => !Number.isFinite(n))) return 0;
  let secs = 0;
  for (const p of parts) secs = secs * 60 + p;
  return Math.floor(days * 86_400 + secs);
}

export function sampleSubtreeCpuProc(rootPid) {
  let entries;
  try { entries = readdirSync('/proc'); } catch { return null; }
  const children = new Map(); // ppid -> [pid]
  const cpu = new Map();      // pid  -> aggregate ticks (utime+stime)
  for (const name of entries) {
    if (name.charCodeAt(0) < 48 || name.charCodeAt(0) > 57) continue; // fast /^\d/ gate
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    let stat;
    try { stat = readFileSync(`/proc/${name}/stat`, 'utf8'); } catch { continue; }
    // `comm` (field #2) is parenthesised and may itself contain spaces or
    // parentheses, so split on the LAST ')' — everything after it is the
    // space-separated tail starting at field #3 (state).
    const rparen = stat.lastIndexOf(')');
    if (rparen < 0) continue;
    // Split the post-`comm` tail on RUNS of whitespace (not a single space): a
    // stray double space would otherwise yield empty tokens and shift the
    // ppid/utime/stime field indexes, mis-sampling the subtree.
    const tail = stat.slice(rparen + 1).trim().split(/\s+/);
    // tail[0]=state(#3), tail[1]=ppid(#4) … utime(#14)=tail[11], stime(#15)=tail[12].
    const ppid = Number(tail[1]);
    if (!Number.isFinite(ppid)) continue;
    const utime = Number(tail[11]);
    const stime = Number(tail[12]);
    if (!children.has(ppid)) children.set(ppid, []);
    children.get(ppid).push(pid);
    cpu.set(pid, (Number.isFinite(utime) ? utime : 0) + (Number.isFinite(stime) ? stime : 0));
  }
  if (!cpu.has(rootPid) && !children.has(rootPid)) return null; // root already gone
  let descendants = 0;
  let totalCpu = cpu.get(rootPid) || 0;
  const descendantPids = [];
  const seen = new Set([rootPid]);
  const stack = [...(children.get(rootPid) || [])];
  while (stack.length) {
    const pid = stack.pop();
    if (seen.has(pid)) continue;
    seen.add(pid);
    descendants += 1;
    descendantPids.push(pid);
    totalCpu += cpu.get(pid) || 0;
    const kids = children.get(pid);
    if (kids) for (const k of kids) if (!seen.has(k)) stack.push(k);
  }
  descendantPids.sort((a, b) => a - b);
  return { descendants, cpu: totalCpu, pids: descendantPids };
}

export function sampleSubtreeCpuPs(rootPid, { runPs } = {}) {
  let out;
  try {
    if (typeof runPs === 'function') {
      out = runPs();
    } else {
      const r = spawnSync('ps', ['-A', '-o', 'pid=,ppid=,time='], { encoding: 'utf8', timeout: 5_000 });
      if (r.status !== 0 || !r.stdout) return null;
      out = r.stdout;
    }
    if (typeof out !== 'string' || !out) return null;
  } catch { return null; }
  const children = new Map();
  const cpu = new Map();
  for (const line of out.split('\n')) {
    const m = line.trim().match(/^(\d+)\s+(\d+)\s+(\S+)$/);
    if (!m) continue;
    const pid = Number(m[1]);
    const ppid = Number(m[2]);
    if (!children.has(ppid)) children.set(ppid, []);
    children.get(ppid).push(pid);
    cpu.set(pid, parsePsTime(m[3]));
  }
  if (!cpu.has(rootPid) && !children.has(rootPid)) return null;
  let descendants = 0;
  let totalCpu = cpu.get(rootPid) || 0;
  const descendantPids = [];
  const seen = new Set([rootPid]);
  const stack = [...(children.get(rootPid) || [])];
  while (stack.length) {
    const pid = stack.pop();
    if (seen.has(pid)) continue;
    seen.add(pid);
    descendants += 1;
    descendantPids.push(pid);
    totalCpu += cpu.get(pid) || 0;
    const kids = children.get(pid);
    if (kids) for (const k of kids) if (!seen.has(k)) stack.push(k);
  }
  descendantPids.sort((a, b) => a - b);
  return { descendants, cpu: totalCpu, pids: descendantPids, resolutionMs: 1000 };
}

export function sampleSubtreeCpu(rootPid) {
  if (typeof rootPid !== 'number' || !(rootPid > 0)) return null;
  if (process.platform === 'win32') return null;
  if (process.platform === 'linux') return sampleSubtreeCpuProc(rootPid);
  return sampleSubtreeCpuPs(rootPid);
}

export const WORKSPACE_CPU_SCAN_LIMIT = 4096;

export function workspaceRoots(workspaceDir, realpath = realpathSync) {
  if (typeof workspaceDir !== 'string' || !workspaceDir) return [];
  const lexical = resolvePath(workspaceDir);
  let physical = lexical;
  try { physical = realpath(lexical); } catch { /* missing dir → lexical only */ }
  return physical === lexical ? [lexical] : [physical, lexical];
}

export function cwdInRoots(cwd, roots) {
  if (typeof cwd !== 'string' || !cwd) return false;
  return roots.some((root) => cwd === root || cwd.startsWith(root.endsWith(sep) ? root : root + sep));
}

export function sampleWorkspaceCpuProc(workspaceDir, { readCwd, listPids, realpath, excludePids = [], scanLimit = WORKSPACE_CPU_SCAN_LIMIT } = {}) {
  const roots = workspaceRoots(workspaceDir, realpath);
  if (roots.length === 0) return null;
  const read = typeof readCwd === 'function' ? readCwd : (pid) => {
    try { return readlinkSync(`/proc/${pid}/cwd`); } catch { return null; }
  };
  let entries;
  if (typeof listPids === 'function') entries = listPids();
  else {
    try { entries = readdirSync('/proc'); } catch { return null; }
  }
  let processes = 0;
  let totalCpu = 0;
  const matchedPids = [];
  let scanned = 0;
  for (const name of entries) {
    if (scanned >= scanLimit) break;
    if (!/^\d+$/.test(name)) continue;
    scanned += 1;
    const pid = Number(name);
    if (pid === process.pid || excludePids.includes(pid)) continue;
    const cwd = read(pid);
    if (typeof cwd !== 'string' || !cwd) continue;
    if (!cwdInRoots(cwd, roots)) continue;
    let stat;
    try { stat = readFileSync(`/proc/${pid}/stat`, 'utf8'); } catch { continue; }
    const rparen = stat.lastIndexOf(')');
    if (rparen < 0) continue;
    const tail = stat.slice(rparen + 1).trim().split(/\s+/);
    const utime = Number(tail[11]);
    const stime = Number(tail[12]);
    totalCpu += (Number.isFinite(utime) ? utime : 0) + (Number.isFinite(stime) ? stime : 0);
    processes += 1;
    matchedPids.push(pid);
  }
  matchedPids.sort((a, b) => a - b);
  return { processes, cpu: totalCpu, pids: matchedPids };
}

export function sampleWorkspaceCpuLsof(workspaceDir, { runLsof, runPs, realpath, excludePids = [], scanLimit = WORKSPACE_CPU_SCAN_LIMIT } = {}) {
  const roots = workspaceRoots(workspaceDir, realpath);
  if (roots.length === 0) return null;
  const lsof = typeof runLsof === 'function' ? runLsof : () => {
    // `lsof -d cwd -Fpn` lists the cwd of EVERY process as machine-readable
    // `p<pid>` / `n<path>` records. A path filter (`-- <root>`) would only match
    // processes whose cwd is EXACTLY the root, missing a compiler working in a
    // nested crate dir, so we collect all cwd records and apply the
    // root-or-descendant check ourselves. Bounded by timeout + maxBuffer; lsof
    // exits 1 on partial permission errors, which still yields usable stdout.
    const r = spawnSync('lsof', ['-n', '-P', '-w', '-d', 'cwd', '-Fpn'], { encoding: 'utf8', timeout: 5_000, maxBuffer: 16 * 1024 * 1024 });
    if (r.error && r.error.code === 'ENOENT') return null; // lsof missing → degrade
    if (r.error && !r.stdout) return null; // timeout / overflow with nothing usable
    return typeof r.stdout === 'string' ? r.stdout : '';
  };
  let lsofOut;
  try { lsofOut = lsof(); } catch { return null; }
  if (typeof lsofOut !== 'string') return null;
  const pids = [];
  let curPid = null;
  for (const line of lsofOut.split('\n')) {
    const tag = line.charCodeAt(0);
    if (tag === 112 /* 'p' */) {
      const pid = Number(line.slice(1));
      curPid = Number.isFinite(pid) && pid > 0 && pid !== process.pid && !excludePids.includes(pid) ? pid : null;
    } else if (tag === 110 /* 'n' */ && curPid != null) {
      if (cwdInRoots(line.slice(1), roots) && !pids.includes(curPid)) pids.push(curPid);
      curPid = null;
      if (pids.length >= scanLimit) break;
    }
  }
  if (pids.length === 0) return { processes: 0, cpu: 0, pids: [], resolutionMs: 1000 };
  const ps = typeof runPs === 'function' ? runPs : (list) => {
    const r = spawnSync('ps', ['-p', list.join(','), '-o', 'pid=,time='], { encoding: 'utf8', timeout: 5_000 });
    // ps exits 1 when some pids vanished between scans; partial stdout is valid.
    return typeof r.stdout === 'string' ? r.stdout : null;
  };
  let psOut;
  try { psOut = ps(pids); } catch { return null; }
  if (typeof psOut !== 'string') return null;
  let processes = 0;
  let totalCpu = 0;
  const matchedPids = [];
  for (const line of psOut.split('\n')) {
    const m = line.trim().match(/^(\d+)\s+(\S+)$/);
    if (!m) continue;
    matchedPids.push(Number(m[1]));
    totalCpu += parsePsTime(m[2]);
    processes += 1;
  }
  matchedPids.sort((a, b) => a - b);
  return { processes, cpu: totalCpu, pids: matchedPids, resolutionMs: 1000 };
}

export function sampleWorkspaceCpu(workspaceDir, { excludePids } = {}) {
  // The agent itself runs with cwd == workspace; its own CPU (an idle harness
  // ticking timers) is NOT out-of-tree work and must never defer its idle-kill.
  const exclude = Array.isArray(excludePids) ? excludePids.filter((p) => Number.isFinite(p) && p > 0) : [];
  if (process.platform === 'linux') return sampleWorkspaceCpuProc(workspaceDir, { excludePids: exclude });
  if (process.platform === 'darwin') return sampleWorkspaceCpuLsof(workspaceDir, { excludePids: exclude });
  return null; // win32 et al: unsupported → degrade, never mis-kill
}

export function pidSetChanged(prevPids, nextPids) {
  if (!Array.isArray(prevPids) || !Array.isArray(nextPids)) return false;
  if (prevPids.length !== nextPids.length) return true;
  for (let i = 0; i < prevPids.length; i += 1) {
    if (prevPids[i] !== nextPids[i]) return true;
  }
  return false;
}

export function resolveLivenessOverrides(envelopeTask, { idleTimeoutMs, recoveryWindowMs, hardCapMs } = {}) {
  const task = isPlainObject(envelopeTask) ? envelopeTask : {};
  const clampPos = (v, max) => (Number.isFinite(v) && v > 0 ? Math.min(v, max) : undefined);
  return {
    idleTimeoutMs: clampPos(task.idleTimeoutMs, MAX_TASK_IDLE_TIMEOUT_MS) ?? idleTimeoutMs,
    recoveryWindowMs: clampPos(task.recoveryWindowMs, MAX_TASK_RECOVERY_WINDOW_MS) ?? recoveryWindowMs,
    hardCapMs: clampPos(task.timeoutMs, MAX_TASK_HARD_CAP_MS) ?? hardCapMs,
  };
}
