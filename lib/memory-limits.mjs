// Per-run agent memory limits (issue #565): a shared pool plus a runaway ceiling.
//
// All agent runs together get `pool = total − reserve`; any run may grow into
// whatever the pool has free (nothing is reserved per agent). A single run may
// never exceed `runCeiling` (a share of the pool, independent of the number of
// agents). When the pool is exhausted the LARGEST run is killed as a whole.
//
// Enforcement, best first:
//   - cgroup (Linux host): each run is started in its own systemd user scope
//     under `nano-agents.slice` (`MemoryMax = pool`, `MemorySwapMax=0`) with
//     `MemoryMax = ceiling`, and `memory.oom.group=1` on the scope so the kernel
//     kills the whole run.
//   - watchdog (macOS, or Linux without systemd delegation): every ~1s the
//     process tree of every run (descendants by parent PID plus the process
//     group, because agents start detached children) is summed; a run over its
//     ceiling is killed, and when the pool is over budget the largest run is.
//     A descendant whose parent exited before any sample is still found by its
//     session id (Linux) or its job tag plus cwd (macOS, see tagOrphans).
//     Runs are registered in a shared directory, so the pool spans every worker.
//   - container sandboxes: `--memory=<ceiling> --memory-swap=<ceiling>`.
// RLIMIT_AS / `ulimit -v` is deliberately NOT used: Node reserves far more
// virtual memory than it touches.

import { execFile, spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, watch, writeFileSync } from 'node:fs';
import { totalmem, freemem } from 'node:os';
import { join } from 'node:path';
import { containerEndpoint } from './cpu-affinity.mjs';
import { cwdInRoots, parseLsofCwd, parsePsCommands, parsePsEnvTags, psEnvPart, workspaceRoots } from './job-tags.mjs';

export const AGENT_SLICE = 'nano-agents.slice';
const GiB = 1024 ** 3;
const MiB = 1024 ** 2;
const CONTAINER_STALE_MS = 60_000;

/** Parse `4G`, `512M`, `1.5GB`, `2048` (MB), or `25%` (of `base`). Returns bytes or null. */
export function parseMemorySize(value, base = 0) {
  if (value == null || value === '') return null;
  if (typeof value === 'number') return Number.isFinite(value) && value >= 0 ? Math.floor(value * MiB) : null;
  const m = /^\s*(\d+(?:\.\d+)?)\s*(%|[kKmMgGtT]i?[bB]?|[bB])?\s*$/.exec(String(value));
  if (!m) return null;
  const n = Number(m[1]);
  if (m[2] === '%') return n > 100 ? null : Math.floor((base * n) / 100);
  const unit = (m[2] || 'M').toUpperCase().replace(/B$/, '').replace(/I$/, '') || 'B';
  const mult = { B: 1, K: 1024, M: MiB, G: GiB, T: 1024 * GiB }[unit];
  return mult ? Math.floor(n * mult) : null;
}

export function formatGb(bytes) {
  return `${(bytes / GiB).toFixed(1)} GB`;
}

/** Memory-control env a supervisor service must keep (launchd/systemd env is curated). */
export const MEMORY_CONTROL_ENV_KEYS = ['NANO_MEMORY_LIMITS', 'NANO_MEMORY_RESERVE', 'NANO_MEMORY_RUN_CEILING', 'NANO_MEMORY_ADMISSION_FREE', 'NANO_MEMORY_NODE_HEAP', 'NANO_MEMORY_WATCHDOG_MS'];

const MODES = new Set(['auto', 'cgroup', 'watchdog', 'off']);

/**
 * Merge config.json `memoryLimits` with `NANO_MEMORY_*` env (env wins).
 * Defaults: mode off (enforcement is opt-in: `mode`/`enabled: true` or NANO_MEMORY_LIMITS=on|auto|cgroup|watchdog), reserve 15%, runCeiling 60%, no admission floor, no Node heap cap.
 */
export function resolveMemoryLimitsConfig(conf = {}, env = process.env) {
  const c = conf && typeof conf === 'object' ? conf : {};
  let mode = String(env.NANO_MEMORY_LIMITS ?? c.mode ?? (c.enabled === true ? 'auto' : 'off')).toLowerCase();
  if (mode === 'on' || mode === 'true' || mode === '1') mode = 'auto';
  if (mode === 'false' || mode === '0') mode = 'off';
  if (!MODES.has(mode)) mode = 'off';
  return {
    mode,
    reserve: env.NANO_MEMORY_RESERVE ?? c.reserve ?? '15%',
    runCeiling: env.NANO_MEMORY_RUN_CEILING ?? c.runCeiling ?? '60%',
    admissionFree: env.NANO_MEMORY_ADMISSION_FREE ?? c.admissionFree ?? null,
    nodeHeap: env.NANO_MEMORY_NODE_HEAP ?? c.nodeHeap ?? null,
    intervalMs: Math.max(200, Number(env.NANO_MEMORY_WATCHDOG_MS ?? c.intervalMs ?? 1000) || 1000),
  };
}

/** Pool / ceiling / admission / Node heap in bytes for a host with `totalBytes`. */
export function computeMemoryBudget(conf, totalBytes = totalmem()) {
  const reserve = Math.min(totalBytes, parseMemorySize(conf.reserve, totalBytes) ?? Math.floor(totalBytes * 0.15));
  const poolBytes = Math.max(0, totalBytes - reserve);
  const ceilingBytes = Math.min(poolBytes, parseMemorySize(conf.runCeiling, poolBytes) ?? Math.floor(poolBytes * 0.6));
  const admissionFreeBytes = parseMemorySize(conf.admissionFree, poolBytes) ?? 0;
  let nodeHeapMb = null;
  if (conf.nodeHeap === 'auto') nodeHeapMb = Math.max(256, Math.floor((ceilingBytes * 0.5) / MiB));
  else if (conf.nodeHeap != null && conf.nodeHeap !== '' && conf.nodeHeap !== 'off') {
    const b = parseMemorySize(conf.nodeHeap, ceilingBytes);
    if (b) nodeHeapMb = Math.max(64, Math.floor(b / MiB));
  }
  return { totalBytes, reserveBytes: reserve, poolBytes, ceilingBytes, admissionFreeBytes, nodeHeapMb };
}

/** Limits configured on (independent of whether HOST enforcement is available, e.g. Windows). */
function limitsEnabled(limiter) {
  if (!limiter) return false;
  return typeof limiter.enabled === 'boolean' ? limiter.enabled : limiter.mode !== 'off';
}

/** Parse `docker|podman stats` MemUsage (`123.4MiB / 2GiB`) into bytes of the used side, or null. */
export function parseContainerMemUsage(text) {
  const m = /^\s*([\d.]+)\s*([KMGT]?i?B)/i.exec(String(text || ''));
  if (!m) return null;
  const unit = m[2].toUpperCase();
  const pow = { B: 0, KB: 1, KIB: 1, MB: 2, MIB: 2, GB: 3, GIB: 3, TB: 4, TIB: 4 }[unit];
  if (pow == null) return null;
  const base = unit.includes('I') || unit === 'B' ? 1024 : 1000;
  const n = Number(m[1]);
  return Number.isFinite(n) ? Math.round(n * base ** pow) : null;
}

/** Async memory usage of a running container (bytes), or null when it is gone / unreadable. */
/** Env keys that select which container daemon `docker|podman` talks to. */
export const CONTAINER_DAEMON_ENV_KEYS = ['DOCKER_HOST', 'DOCKER_CONTEXT', 'DOCKER_TLS_VERIFY', 'DOCKER_CERT_PATH', 'DOCKER_CONFIG', 'CONTAINER_HOST', 'CONTAINER_CONNECTION', 'CONTAINER_SSHKEY', 'CONTAINERS_CONF'];

/**
 * Env keys that locate the docker/podman client config (and so its default daemon/context). They are
 * kept with the registration so stats/kill use the launch HOME; when absent the worker's value stays.
 */
export const CONTAINER_CONFIG_HOME_KEYS = ['HOME', 'XDG_CONFIG_HOME'];

/** The daemon-selection subset of a container launch env (so stats/kill reach the same daemon). */
export function containerDaemonEnv(env = {}) {
  const out = {};
  for (const k of [...CONTAINER_DAEMON_ENV_KEYS, ...CONTAINER_CONFIG_HOME_KEYS]) if (typeof env?.[k] === 'string' && env[k]) out[k] = env[k];
  return out;
}

/** Env for a stats/kill call: the worker env with the launch daemon selection applied (unset keys cleared). */
export function containerCommandEnv(daemonEnv, base = process.env) {
  const env = { ...base };
  for (const k of CONTAINER_DAEMON_ENV_KEYS) delete env[k];
  return { ...env, ...containerDaemonEnv(daemonEnv || base) };
}

export function containerUsageBytes(engine, name, { run = execFile, daemonEnv = null, signal = undefined } = {}) {
  return new Promise((resolve) => {
    if (signal?.aborted) { resolve(null); return; }
    run(engine, ['stats', '--no-stream', '--format', '{{.MemUsage}}', name], { timeout: 10_000, env: containerCommandEnv(daemonEnv), ...(signal ? { signal } : {}) }, (err, stdout) => resolve(err ? null : parseContainerMemUsage(stdout)));
  });
}

/** `docker|podman run` args capping a container at the run ceiling (no swap beyond it). */
export function containerMemoryArgs(limiter) {
  if (!limitsEnabled(limiter) || !limiter.budget?.ceilingBytes) return [];
  const mb = `${Math.max(6, Math.floor(limiter.budget.ceilingBytes / MiB))}m`;
  return ['--memory', mb, '--memory-swap', mb];
}

/** Merge `--max-old-space-size` into NODE_OPTIONS unless one is already set. */
export function withNodeHeapLimit(env, heapMb) {
  if (!heapMb) return env;
  const cur = env.NODE_OPTIONS || '';
  if (/--max[-_]old[-_]space[-_]size(=|\s|$)/.test(cur)) return env;
  env.NODE_OPTIONS = `${cur ? `${cur} ` : ''}--max-old-space-size=${heapMb}`;
  return env;
}

/**
 * Resolve the scope launcher's utilities (`env`, `systemd-run`, `sh`) to absolute paths
 * against the WORKER's PATH, so a job whose profile/setup env narrows PATH still gets
 * wrapped (the job's PATH applies only to the enclosed harness). Unresolvable names stay
 * bare (the previous behaviour).
 */
export function resolveLauncherBins(pathVar = process.env.PATH, { exists = existsSync } = {}) {
  const dirs = String(pathVar || '').split(':').filter((d) => d.startsWith('/'));
  const find = (name) => { for (const d of dirs) { const f = join(d, name); try { if (exists(f)) return f; } catch { /* skip */ } } return name; };
  return { env: find('env'), systemdRun: find('systemd-run'), sh: find('sh') };
}

/**
 * Pool level at which the cgroup-mode monitor picks the largest run: below the slice's
 * hard `MemoryMax` (the kernel backstop) by 5% (at least 64 MiB, capped at 1 GiB), so
 * arbitration acts before the kernel OOM-kills an arbitrary, possibly smaller, run. The
 * slice's `MemoryHigh` is set to this level too, throttling the runs while the victim
 * is chosen.
 */
export function cgroupArbitrationBytes(poolBytes) {
  const pool = Math.max(0, Number(poolBytes) || 0);
  const headroom = Math.min(1024 ** 3, Math.max(64 * 1024 ** 2, Math.floor(pool * 0.05)));
  return Math.max(1, pool - Math.min(headroom, Math.floor(pool / 2)));
}

const shq = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
// A launcher utility: an absolute (resolved) path is quoted, a bare name stays as-is.
const binq = (b) => (String(b).includes('/') ? shq(b) : b);

/**
 * The systemd-run argv prefix that starts a run in its own memory-capped scope. `slice` is only
 * for tests, which must not share the live fleet's slice (and its memory limit).
 */
export function systemdScopeArgs({ ceilingBytes, unit, slice = AGENT_SLICE }) {
  return ['--user', '--scope', '--quiet', '--collect', `--slice=${slice}`,
    ...(unit ? [`--unit=${unit}`] : []),
    '-p', `MemoryMax=${ceilingBytes}`, '-p', 'MemorySwapMax=0', '--'];
}

/**
 * Shell prologue run inside the scope: arm memory.oom.group on a nano-run scope, report failure.
 * Shell builtins only (`read`, `case`, `echo`, redirection): the job's PATH may be narrowed, and
 * arming must not depend on any external utility. The paths are parameters for tests only.
 */
export function oomGroupArm(procCgroup = '/proc/self/cgroup', cgroupRoot = '/sys/fs/cgroup') {
  return `__nano_cg=; if [ -r '${procCgroup}' ]; then while IFS= read -r __nano_l || [ -n "$__nano_l" ]; do case "$__nano_l" in 0::*) __nano_cg=\${__nano_l#0::};; esac; done < '${procCgroup}'; fi; case "$__nano_cg" in */nano-run-*.scope) if ! (echo 1 > "${cgroupRoot}$__nano_cg/memory.oom.group") 2>/dev/null; then echo "nano: memory limits: could not arm memory.oom.group on $__nano_cg; an OOM may kill one process instead of the whole run" >&2; fi;; esac; unset __nano_cg __nano_l;`;
}
export const OOM_GROUP_ARM = oomGroupArm();

/** Wrap a shell command line so it runs inside a memory-capped systemd scope. */
export function wrapCommandLineInScope(commandLine, opts) {
  // The launcher must reach the WORKER's systemd user manager, but the harness may carry a
  // private XDG_RUNTIME_DIR (Alire jobs): run systemd-run with the worker's value and restore
  // the harness's own value (or its absence) inside the scope.
  const keepXdg = opts && Object.prototype.hasOwnProperty.call(opts, 'launcherXdg');
  // Arm whole-run OOM protection SYNCHRONOUSLY, before the harness starts (issue #639):
  // the scope's own sh writes memory.oom.group=1 on its scope, so an early spike kills the
  // whole run, never one child while the harness continues. A failed write is surfaced on
  // stderr (and again by the worker's async check). Only a generated nano-run scope is touched.
  const arm = opts && opts.unit ? `${opts.oomArm || OOM_GROUP_ARM} ` : '';
  const inner = keepXdg
    ? `${arm}if [ -n "$__NANO_HXS" ]; then XDG_RUNTIME_DIR="$__NANO_HX"; export XDG_RUNTIME_DIR; else unset XDG_RUNTIME_DIR; fi; unset __NANO_HX __NANO_HXS; ${commandLine}`
    : `${arm}${commandLine}`;
  // Exec form: systemd-run never sees a `$` (or any shell metachar) in the command it
  // runs, so no systemd expansion difference can alter it. The command line travels
  // octal-escaped through printf and is evaluated by the scope's own sh.
  const enc = String(inner).replace(/[\\'$`%\n]/g, (c) => (c === '%' ? '%%' : `\\${c.charCodeAt(0).toString(8).padStart(3, '0')}`));
  const bins = (opts && opts.bins) || {};
  const line = [bins.systemdRun || 'systemd-run', ...systemdScopeArgs(opts), bins.sh || 'sh', '-c', `eval "\`printf '${enc}'\`"`].map((a, i) => (i === 0 ? binq(a) : shq(a))).join(' ');
  if (!keepXdg) return line;
  const w = opts.launcherXdg;
  // `env` options (`-u`) must precede every NAME=VALUE assignment: after one, `env` takes
  // the next word as the program to run.
  const unset = typeof w === 'string' && w ? '' : '-u XDG_RUNTIME_DIR ';
  const set = typeof w === 'string' && w ? ` XDG_RUNTIME_DIR=${shq(w)}` : '';
  return `${binq(bins.env || 'env')} ${unset}__NANO_HX="\${XDG_RUNTIME_DIR-}" __NANO_HXS="\${XDG_RUNTIME_DIR+1}"${set} ${line}`;
}

/**
 * Sum the resident memory of a run: descendants of `rootPid` by PPID plus its
 * process group, plus every process already seen as a member in an earlier
 * sample (`members`: pid -> start token) that still has the same start token —
 * so a detached grandchild reparented to PID 1 stays accounted (and killable).
 * Returns the bytes, the member pids and the updated `members` map.
 */
/**
 * Members of a DEAD root's process group (pgid === rootPid) that provably belong to it:
 * the kernel never hands out a pid still used as a pgid, so while the group has a
 * member no new process can take the root's pid. Refused (empty) when a live process
 * holds the root's pid (reuse), when a member started before the root, or when no
 * previously verified member (`members`: pid -> start token) is still in the group.
 */
export function orphanGroupMembers(rootPid, rootStart, table, members = null) {
  if (!Number.isInteger(rootPid) || rootPid <= 1 || rootStart == null) return [];
  if ((table || []).some((p) => p.pid === rootPid)) return [];
  // The run is its root's process group AND (where sampled) its session: a child that
  // left the group but not the session (a detached grandchild, reparented once its
  // parent exited before any sample saw it) still belongs to the run (issue #639).
  const inRun = (p) => p.pgid === rootPid || p.sid === rootPid;
  // Corroboration: the root's pid may have been reused by a new group leader that also
  // exited, leaving unrelated children with the same pgid. Adopt the group only while a
  // previously verified member (same pid AND start token) is still in it: a pgid stays
  // reserved while any member lives, so that group cannot have been recycled.
  const corroborated = members && (table || []).some((p) => inRun(p) && members.has(p.pid)
    && sameStart(p.start ?? null, members.get(p.pid)));
  if (!corroborated) return [];
  return (table || []).filter((p) => inRun(p) && p.start != null
    && (typeof p.start !== 'number' || typeof rootStart !== 'number' || p.start >= rootStart - START_TOKEN_SLACK_S));
}

export function treeRssBytes(rootPid, table, members = null, { rootAlive = true, rootStart = null, held = null } = {}) {
  const kids = new Map();
  for (const p of table) {
    if (!kids.has(p.ppid)) kids.set(p.ppid, []);
    kids.get(p.ppid).push(p);
  }
  const byPid = new Map(table.map((p) => [p.pid, p]));
  const seen = new Set();
  // A dead root's pid / process group may already name an unrelated process:
  // then only identity-checked retained members are accounted.
  const stack = rootAlive ? [rootPid] : [];
  if (rootAlive) {
    for (const p of table) if (p.pgid === rootPid || p.sid === rootPid) stack.push(p.pid);
  } else {
    for (const p of orphanGroupMembers(rootPid, rootStart, table, members)) stack.push(p.pid);
  }
  if (members) {
    for (const [pid, start] of members) {
      const p = byPid.get(pid);
      if (p && sameStart(p.start ?? null, start)) stack.push(pid);
    }
  }
  let total = 0;
  while (stack.length) {
    const pid = stack.pop();
    if (seen.has(pid) || held?.(pid)) continue;
    seen.add(pid);
    const p = byPid.get(pid);
    if (p) total += p.rssBytes;
    for (const k of kids.get(pid) || []) stack.push(k.pid);
  }
  const pids = [...seen].filter((pid) => byPid.has(pid));
  const next = new Map(pids.map((pid) => [pid, byPid.get(pid).start ?? null]));
  return { bytes: total, pids, members: next };
}

/**
 * `treeRssBytes` of several runs ([{ id, pid, start, rootAlive, tag, members }]): Map id -> tree. Runs that share a
 * tag (a job and its result nudge) never both count a process: an orphan one of them adopted may be the parent of a
 * process the other one holds (issue #678). A run holds its root, then the members it already had, then its process
 * group; a walk stops at what another run of the same tag holds, so everything below that is the other run's too.
 */
export function accountRuns(table, list) {
  const starts = new Map(table.map((p) => [p.pid, p.start ?? null]));
  const byTag = new Map();
  for (const r of list) if (r.tag) byTag.set(r.tag, [...(byTag.get(r.tag) || []), r]);
  const holders = new Map(); // tag -> Map pid -> run id
  for (const [tag, peers] of byTag) {
    if (peers.length < 2) continue;
    const holder = new Map();
    const hold = (pid, id) => { if (!holder.has(pid)) holder.set(pid, id); };
    for (const r of peers) if (r.rootAlive !== false) hold(r.pid, r.id);
    for (const r of peers) for (const [pid, start] of r.members || []) if (sameStart(starts.get(pid), start)) hold(pid, r.id);
    for (const r of peers) {
      const group = r.rootAlive !== false ? table.filter((p) => p.pgid === r.pid || p.sid === r.pid) : orphanGroupMembers(r.pid, r.start, table, r.members);
      for (const p of group) hold(p.pid, r.id);
    }
    holders.set(tag, holder);
  }
  return new Map(list.map((r) => {
    const holder = holders.get(r.tag);
    const held = holder && ((pid) => holder.has(pid) && holder.get(pid) !== r.id);
    return [r.id, treeRssBytes(r.pid, table, r.members, { rootAlive: r.rootAlive !== false, rootStart: r.start, held })];
  }));
}

/**
 * Parse `ps -o etime=` ([[dd-]hh:]mm:ss elapsed since start) into seconds, or null.
 * Numeric and timezone-free (unlike `lstart`, which is rendered in the local zone).
 */
export function parseEtime(text) {
  const m = /^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)$/.exec(String(text ?? '').trim());
  if (!m) return null;
  return (Number(m[1] || 0) * 86400) + (Number(m[2] || 0) * 3600) + (Number(m[3]) * 60) + Number(m[4]);
}

/** Seconds of tolerance when comparing start tokens derived from `now - etime`. */
export const START_TOKEN_SLACK_S = 2;

/**
 * Same process start? Numeric tokens (epoch seconds = now - etime) match within
 * START_TOKEN_SLACK_S (sampling jitter); any other token form must be equal.
 */
export function sameStart(a, b) {
  if (a == null || b == null) return false;
  if (typeof a === 'number' && typeof b === 'number') return Math.abs(a - b) <= START_TOKEN_SLACK_S;
  return a === b;
}

/**
 * Parse `ps -A -o pid=,ppid=,pgid=,rss=,etime=[,sid=]` (rss in KiB; the optional session id
 * is sampled where `ps` supports it, Linux). The start token is the
 * process start in epoch seconds (`nowMs/1000 - etime`): numeric, timezone-independent.
 */
export function parsePsTable(text, nowMs = Date.now()) {
  const out = [];
  for (const line of String(text).split('\n')) {
    const parts = line.trim().split(/\s+/);
    const f = parts.slice(0, 4).map(Number);
    if (f.length === 4 && f.every(Number.isFinite) && parts[3] !== '') {
      const el = parts.length > 4 ? parseEtime(parts[4]) : null;
      const start = el == null ? null : Math.floor(nowMs / 1000) - el;
      const row = { pid: f[0], ppid: f[1], pgid: f[2], rssBytes: f[3] * 1024, start };
      const sid = parts.length > 5 ? Number(parts[5]) : NaN;
      if (Number.isInteger(sid) && sid > 0) row.sid = sid;
      out.push(row);
    }
  }
  return out;
}

/** A process-start identity token for `pid` (same form as the sampled one), or null when gone. */
export function processStartToken(pid, spawn = spawnSync, nowMs = Date.now) {
  try {
    const r = spawn('ps', ['-o', 'etime=', '-p', String(pid)], { encoding: 'utf8', timeout: 5000 });
    const el = r.status === 0 ? parseEtime(r.stdout) : null;
    return el == null ? null : Math.floor(nowMs() / 1000) - el;
  } catch { return null; }
}

/**
 * stdout of a command, or null when it failed. `lsof` exits 1 when one pid is gone, so its output is kept on a
 * plain non-zero exit; output cut short by the timeout or the buffer limit is never used.
 */
export function capture(cmd, args, { timeout = 5000 } = {}) {
  return new Promise((resolve) => {
    execFile(cmd, args, { timeout, maxBuffer: 64 * MiB }, (err, stdout) => {
      const usable = !err || (cmd === 'lsof' && typeof err.code === 'number');
      resolve(usable && stdout ? stdout : null);
    });
  });
}

/**
 * macOS (issue #678): `ps` reports no session id there, so a descendant that left the process group and was
 * reparented before any sample has no link to its run left except the job tag it inherited. Adds `runTag` and
 * `cwd` to the tagged orphans (children of pid 1) in `table`. Only orphans: a tagged process with a living
 * parent is reached through that parent, or its run is only just being registered.
 * An orphan whose environment could not be read gets `untraced`, a tagged one without a readable cwd `cwd: null`:
 * neither is attributed, but neither proves its run is gone (`orphanMayBelongTo`).
 */
export async function tagOrphans(table, { run = capture } = {}) {
  const orphans = table.filter((p) => p.ppid === 1);
  if (!orphans.length) return table;
  const [plain, withEnv] = await Promise.all([
    run('ps', ['-Aww', '-o', 'pid=,command=']),
    run('ps', ['-AEww', '-o', 'pid=,command=']),
  ]);
  if (!plain || !withEnv) { for (const p of orphans) p.untraced = true; return table; }
  const commands = parsePsCommands(plain);
  const tags = parsePsEnvTags(withEnv, commands);
  // Its environment cannot be told apart: the command line changed between the two listings (exec, a new title), or
  // the orphan exited after the snapshot, which may still list a live child under it.
  const full = parsePsCommands(withEnv);
  for (const p of orphans) if (psEnvPart(full.get(p.pid), commands.get(p.pid)) === null) p.untraced = true;
  const tagged = orphans.filter((p) => tags.has(p.pid));
  if (!tagged.length) return table;
  // `-a`: the pid list AND the cwd descriptor.
  const cwds = parseLsofCwd(await run('lsof', ['-n', '-P', '-w', '-a', '-d', 'cwd', '-p', tagged.map((p) => p.pid).join(','), '-Fpn']) || '');
  for (const p of tagged) { p.runTag = tags.get(p.pid).runTag; p.cwd = cwds.get(p.pid) ?? null; }
  return table;
}

/**
 * Does a tagged orphan (`tagOrphans`) belong to `run` ({ tag, roots, start })? The environment is read
 * flattened, so tag-like text inside another variable cannot be told from the tag: like the end-of-job sweep,
 * require a cwd inside the run's workspace as well. It must also have started after the run's root.
 */
export function orphanBelongsTo(p, run) {
  return !!p.runTag && p.runTag === run.tag && cwdInRoots(p.cwd, run.roots || []) && startedAfterRoot(p, run);
}

/** Could this orphan belong to `run`, although this sample could not read enough of it to tell? */
export function orphanMayBelongTo(p, run) {
  return !!run.tag && !!run.roots?.length && startedAfterRoot(p, run)
    && (!!p.untraced || (p.runTag === run.tag && p.cwd == null));
}

// Order of the runs this worker tracked. Runs that share a tag come from one worker, and their start tokens have
// a one-second resolution, so only this order (persisted in the registry) says which of them is the later one.
let trackSeq = 0;

/** Was run `a` ([id, { seq }]) tracked after `b`? Total and independent of the order runs are visited in. */
function trackedAfter([idA, a], [idB, b]) {
  const d = (a.seq || 0) - (b.seq || 0);
  return d ? d > 0 : String(idA) > String(idB);
}

function startedAfterRoot(p, run) {
  return typeof p.start === 'number' && typeof run.start === 'number' && p.start >= run.start - START_TOKEN_SLACK_S;
}

async function samplePs() {
  // Linux procps reports the session id (`sid`); BSD/macOS `ps` has no usable one (`sess` prints 0).
  const cols = process.platform === 'linux' ? 'pid=,ppid=,pgid=,rss=,etime=,sid=' : 'pid=,ppid=,pgid=,rss=,etime=';
  const table = await new Promise((resolve) => {
    execFile('ps', ['-A', '-o', cols], { timeout: 5000, maxBuffer: 16 * MiB }, (err, stdout) => resolve(err ? null : parsePsTable(stdout)));
  });
  return table && process.platform === 'darwin' ? tagOrphans(table) : table;
}

/**
 * Pick what to kill. `runs`: [{ runId, bytes }]. A run over the ceiling is killed;
 * when the total is over the pool the largest remaining run is killed. Pure.
 */
export function planMemoryKills(runs, { poolBytes, ceilingBytes }) {
  const kills = [];
  for (const r of runs) {
    if (ceilingBytes && r.bytes > ceilingBytes) kills.push({ runId: r.runId, bytes: r.bytes, limitBytes: ceilingBytes, reason: 'run ceiling' });
  }
  const killed = new Set(kills.map((k) => k.runId));
  const rest = runs.filter((r) => !killed.has(r.runId));
  const total = rest.reduce((s, r) => s + r.bytes, 0);
  if (poolBytes && total > poolBytes && rest.length) {
    const largest = rest.reduce((a, b) => (b.bytes > a.bytes ? b : a));
    kills.push({ runId: largest.runId, bytes: largest.bytes, limitBytes: poolBytes, reason: 'pool exhausted' });
  }
  return kills;
}

export function oomMessage({ bytes, limitBytes, reason }) {
  return `out-of-memory: run used ${formatGb(bytes)}, limit ${formatGb(limitBytes)}${reason ? ` (${reason})` : ''}`;
}

/** Available memory: MemAvailable on Linux, os.freemem() elsewhere. */
export function hostAvailableBytes(readFile = readFileSync) {
  try {
    const m = /MemAvailable:\s+(\d+)\s*kB/.exec(readFile('/proc/meminfo', 'utf8'));
    if (m) return Number(m[1]) * 1024;
  } catch { /* not Linux */ }
  return freemem();
}

/** Probe once whether a systemd user scope with memory limits can be started here. */
export function probeSystemdScope({ platform = process.platform, spawn = spawnSync, budget } = {}) {
  if (platform !== 'linux') return { ok: false, why: 'not Linux' };
  try {
    const r = spawn('systemd-run', [...systemdScopeArgs({ ceilingBytes: budget.ceilingBytes }), 'true'], { timeout: 10_000, stdio: 'ignore' });
    if (r.error || r.status !== 0) return { ok: false, why: r.error ? r.error.message : `systemd-run exited ${r.status}` };
    const s = spawn('systemctl', ['--user', 'set-property', '--runtime', AGENT_SLICE, `MemoryMax=${budget.poolBytes}`, `MemoryHigh=${cgroupArbitrationBytes(budget.poolBytes)}`, 'MemorySwapMax=0'], { timeout: 10_000, stdio: 'ignore' });
    if (s.error || s.status !== 0) return { ok: false, why: 'cannot set the agent slice limit' };
    return { ok: true };
  } catch (e) { return { ok: false, why: e.message }; }
}

/** Read a scope's `oom_kill` count from `memory.events`, or null. */
/**
 * Fleet-wide pool-kill claim WITHOUT ever unlinking another worker's lock (an
 * unlink-then-create reclaim lets two workers that read the same expired lock both
 * succeed). Time is cut into `holdMs` slots; a claim exclusively creates its slot's
 * file (`wx`, so one winner per slot) and then declines if a neighbouring slot is
 * live-claimed (rejected claims do not count). Both neighbours create before they check, so of two racing claims in
 * adjacent slots at least one sees the other: kills are >= one hold window apart.
 * Only slot files at least two slots old are pruned; nobody contends on those.
 */
export function claimPoolKillSlot({ dir, at, holdMs, payload = {} }) {
  const slot = Math.floor(at / holdMs);
  const file = (n) => join(dir, `_pool-kill.${n}.lock`);
  try { mkdirSync(dir, { recursive: true }); } catch { /* best effort */ }
  try { writeFileSync(file(slot), JSON.stringify({ ...payload, at }), { flag: 'wx' }); } catch { return false; }
  // A neighbour blocks unless it is marked rejected. An unreadable/partial file counts
  // as live (conservative). A file is marked rejected only by its owner AFTER that owner
  // saw our side occupied, so two adjacent claims can never both win; and a rejected
  // claim no longer blocks the next window, so sustained pressure keeps getting kills.
  const live = (n) => {
    if (!existsSync(file(n))) return false;
    try { return JSON.parse(readFileSync(file(n), 'utf8')).rejected !== true; } catch { return true; }
  };
  if (live(slot - 1) || live(slot + 1)) {
    // Keep our file (never remove one another worker may be checking), marked rejected.
    try { writeFileSync(file(slot), JSON.stringify({ ...payload, at, rejected: true })); } catch { /* stays live: conservative */ }
    return false;
  }
  try {
    for (const n of readdirSync(dir)) {
      const m = /^_pool-kill\.(-?\d+)\.lock$/.exec(n);
      if (m && Number(m[1]) < slot - 2) rmSync(join(dir, n), { force: true });
    }
  } catch { /* best effort */ }
  return true;
}

export function readOomKills(cgroupDir, readFile = readFileSync) {
  try {
    const ev = /oom_kill (\d+)/.exec(readFile(join(cgroupDir, 'memory.events'), 'utf8'));
    return ev ? Number(ev[1]) : 0;
  } catch { return null; }
}

/** The exact cgroup directory of a systemd user unit (`ControlGroup`), or null. */
export function unitCgroupDir(unit, { run = execFile } = {}) {
  return new Promise((resolve) => {
    run('systemctl', ['--user', 'show', '-p', 'ControlGroup', '--value', unit], { timeout: 5000 }, (err, stdout) => {
      const cg = err ? '' : String(stdout || '').trim();
      resolve(cg && cg.endsWith(`/${unit}`) ? join('/sys/fs/cgroup', cg) : null);
    });
  });
}

/**
 * The worker's memory limiter. `mode` resolves to cgroup | watchdog | off.
 * `wrapHost(commandLine, runId)` returns the (possibly scope-wrapped) line;
 * `track(runId, pid)` starts accounting a spawned run and returns a handle
 * whose `verdict(result)` names an out-of-memory kill, then `release()`.
 *
 * Every registry entry carries the process-start token of its pid; an entry
 * whose pid now names a different process (PID reuse after a worker crash) is
 * discarded, never counted or signalled. In cgroup mode the same pool monitor
 * runs over each scope's `memory.current` and kills the LARGEST run's whole
 * scope (`cgroup.kill`); the slice's MemoryMax stays as the kernel backstop.
 */
export function createMemoryLimiter({
  conf = resolveMemoryLimitsConfig(),
  totalBytes = totalmem(),
  platform = process.platform,
  registryDir = null,
  probe = probeSystemdScope,
  slice = AGENT_SLICE, // tests only; the default probe sets the pool limit on AGENT_SLICE
  sample = samplePs,
  containerUsage = containerUsageBytes,
  containerKill = (engine, name, { daemonEnv = null } = {}) => { try { execFile(engine, ['kill', name], { timeout: 15_000, env: containerCommandEnv(daemonEnv) }, () => {}); } catch { /* gone */ } },
  now = Date.now,
  startToken = processStartToken,
  resolveUnitCgroup = unitCgroupDir,
  readFile = readFileSync,
  writeFile = writeFileSync,
  kill = (pid) => { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } },
  log = null,
  launcherEnv = process.env,
  isLocalEngine = (engine, env) => containerEndpoint({ engine, env: env || process.env }) !== 'unknown',
  workerAlive = (pid) => { if (!Number.isInteger(pid) || pid <= 0) return false; try { process.kill(pid, 0); return true; } catch (e) { return e?.code === 'EPERM'; } },
  statsDeadlineMs = 3_000,
  statsConcurrency = 4,
} = {}) {
  const budget = computeMemoryBudget(conf, totalBytes);
  let mode = conf.mode;
  let why = '';
  // Configured on: container ceilings + pool accounting stay active even where
  // HOST enforcement is unavailable (Windows).
  const enabled = conf.mode !== 'off' && !!budget.poolBytes;
  if (platform === 'win32' || !budget.poolBytes) mode = 'off';
  if (mode === 'auto' || mode === 'cgroup') {
    const p = mode === 'off' ? { ok: false } : probe({ platform, budget });
    if (p.ok) mode = 'cgroup';
    else { why = p.why || ''; mode = 'watchdog'; }
  }
  const launcherBins = mode === 'cgroup' ? resolveLauncherBins(launcherEnv.PATH || '') : null;
  const runs = new Map(); // runId -> { pid, start, verdict, cgroup, peak, members }
  const units = new Map(); // runId -> generated scope unit name (cgroup mode)
  const foreignMembers = new Map(); // runId -> members map for other workers' runs
  let timer = null;
  const regFile = (runId) => (registryDir ? join(registryDir, `${runId}.json`) : null);
  const oomFile = (runId) => (registryDir ? join(registryDir, `${runId}.oom`) : null);
  const writeReg = (runId, entry) => {
    if (!registryDir) return;
    try { mkdirSync(registryDir, { recursive: true }); writeFile(regFile(runId), JSON.stringify({ pid: entry.pid, start: entry.start, cgroup: entry.cgroup, container: entry.container || null, gen: entry.gen || null, engine: entry.engine || null, daemonEnv: entry.daemonEnv || null, tag: entry.tag || null, roots: entry.roots || null, seq: entry.seq || null, at: entry.at ?? now(), worker: process.pid })); } catch { /* best effort */ }
  };
  // A retained member (pid -> start token) still alive with the same identity.
  const liveMembers = (members, byPid) => {
    if (!members) return false;
    for (const [pid, start] of members) {
      const p = byPid.get(pid);
      if (p && sameStart(p.start ?? null, start)) return true;
    }
    return false;
  };

  const hasOrphan = (run, table) => (table || []).some((p) => orphanBelongsTo(p, run));

  // runId -> { pid, start, cgroup }; entries whose identity no longer matches are dropped.
  // `sampleFailed`: the ps sample failed, so `table` proves nothing about PID-based runs.
  // Keep their registrations and retained member identities untouched (and leave them
  // out of this tick) until a successful sample, so a live detached child is never dropped.
  function registered(table, sampleFailed = false) {
    const byPid = new Map((table || []).map((p) => [p.pid, p]));
    const sameProcess = (pid, start) => {
      const p = byPid.get(pid);
      return !!p && sameStart(p.start, start);
    };
    const all = new Map();
    for (const [id, r] of runs) {
      if (r.container) { all.set(id, { container: r.container, gen: r.gen, engine: r.engine, daemonEnv: r.daemonEnv }); continue; }
      if (sampleFailed && !r.cgroup) continue;
      const rootAlive = sameProcess(r.pid, r.start);
      if (r.cgroup || rootAlive || liveMembers(r.members, byPid) || orphanGroupMembers(r.pid, r.start, table, r.members).length || hasOrphan(r, table)) all.set(id, { pid: r.pid, start: r.start, cgroup: r.cgroup, rootAlive: !!rootAlive, tag: r.tag, roots: r.roots, seq: r.seq });
    }
    if (!registryDir) return all;
    let names = [];
    try { names = readdirSync(registryDir); } catch { return all; }
    for (const n of names) {
      if (!n.endsWith('.json')) continue;
      const id = n.slice(0, -5);
      if (runs.has(id)) continue;
      try {
        const { pid, start, cgroup, container, gen, engine, daemonEnv, at, worker, tag, seq, roots: savedRoots } = JSON.parse(readFile(join(registryDir, n), 'utf8'));
        if (typeof container === 'string' && container) { all.set(id, { container, gen: gen || null, engine, daemonEnv: daemonEnv && typeof daemonEnv === 'object' ? daemonEnv : null, at, worker }); continue; }
        // Never drop a LIVE run's registration: only one proven completed (identity gone)
        // or whose owning worker is dead is swept (the owner removes its own on completion).
        const ownerGone = !(Number.isInteger(worker) && workerAlive(worker));
        if (typeof cgroup === 'string' && cgroup) {
          if (existsSync(cgroup)) all.set(id, { pid, start, cgroup });
          // A missing scope dir may just not be created yet: keep it while its worker lives (bounded by a grace).
          else if (!ownerGone && now() - (Number(at) || 0) <= CONTAINER_STALE_MS) continue;
          else { rmSync(join(registryDir, n), { force: true }); foreignMembers.delete(id); }
          continue;
        }
        if (sampleFailed) continue;
        const roots = Array.isArray(savedRoots) ? savedRoots : [];
        const rootAlive = Number.isInteger(pid) && sameProcess(pid, start);
        if (rootAlive || liveMembers(foreignMembers.get(id), byPid) || orphanGroupMembers(pid, start, table, foreignMembers.get(id)).length || hasOrphan({ tag, roots, start }, table)) { all.set(id, { pid, start, cgroup: null, rootAlive, tag, roots, seq }); continue; }
        // An orphan this sample could not identify may be the run's last process: decide on a later sample.
        if ((table || []).some((p) => orphanMayBelongTo(p, { tag, roots, start }))) continue;
        // Absent from this snapshot: the run may have registered after it was
        // taken. Revalidate against the CURRENT process identity before deleting.
        if (Number.isInteger(pid) && sameStart(startToken(pid), start)) continue;
        // No identity to prove the run is gone: keep it while its worker lives.
        if ((!Number.isInteger(pid) || start == null) && !ownerGone) continue;
        rmSync(join(registryDir, n), { force: true }); foreignMembers.delete(id);
      } catch { /* racing writer */ }
    }
    // Completed runs leave no per-run data behind (bounded over days of uptime):
    // drop retained member maps of foreign runs no longer registered.
    if (!sampleFailed) for (const id of [...foreignMembers.keys()]) if (!all.has(id)) foreignMembers.delete(id);
    return all;
  }

  function killCgroup(dir) {
    try { writeFile(join(dir, 'cgroup.kill'), '1'); return; } catch { /* older kernel */ }
    try {
      for (const pid of String(readFile(join(dir, 'cgroup.procs'), 'utf8')).split('\n').map(Number).filter((n) => n > 0)) kill(pid);
    } catch { /* gone */ }
  }

  async function tick() {
    // PID-based runs are sampled in EVERY mode: a cgroup-mode monitor in a mixed fleet
    // must still account (and limit) watchdog registrations. A failed sample only
    // stops a watchdog monitor; cgroup scopes are enforced from memory.current anyway.
    const sampled = await sample();
    if (!sampled && mode === 'watchdog') return [];
    const table = sampled || [];
    const reg = registered(table, !sampled);
    if (![...reg.values()].some((r) => r.container)) {
      // No container runs left: forget their queued work and cached samples.
      for (const j of statsQueue.splice(0)) statsPending.delete(j.key);
      for (const key of [...statsCache.keys()]) if (!statsPending.has(key)) statsCache.delete(key);
    }
    // Container stats calls above can take seconds: a run may have been released and
    // its pids reused since the snapshot. Revalidate before signalling anything.
    // A cgroup run is identified by its unique scope path (it has no pid start token).
    const stillRegistered = (runId, r) => {
      const own = runs.get(runId);
      if (own) return r.container ? (own.container === r.container && (own.gen || null) === (r.gen || null)) : own.pid === r.pid;
      const f = regFile(runId);
      if (!f) return false;
      try {
        const cur = JSON.parse(readFile(f, 'utf8'));
        return r.container ? (cur.container === r.container && (cur.gen || null) === (r.gen || null)) : (r.cgroup ? (cur.cgroup === r.cgroup && cur.pid === r.pid) : (cur.pid === r.pid && !cur.cgroup && sameStart(cur.start, r.start)));
      } catch { return false; }
    };
    const startOf = new Map((table || []).map((p) => [p.pid, p.start]));
    function enforce(k) {
      if (!stillRegistered(k.runId, reg.get(k.runId))) return;
      const msg = oomMessage(k);
      const own = runs.get(k.runId);
      if (own) own.verdict = msg;
      else if (oomFile(k.runId)) { try { writeFile(oomFile(k.runId), msg); } catch { /* best effort */ } }
      log?.warn?.(`[memory] killing run ${k.runId} — ${msg}`);
      const r = reg.get(k.runId);
      if (r.container) { containerKill(r.engine || 'docker', r.container, { daemonEnv: r.daemonEnv }); return; }
      if (r.cgroup) { killCgroup(r.cgroup); return; }
      // Every pid here was matched against this sample's start tokens; a dead
      // root's process group may be reused, so it is only signalled while alive.
      // Each identity is re-read NOW (not from the possibly stale snapshot).
      if (platform !== 'win32' && r.rootAlive !== false && sameStart(startToken(r.pid), r.start)) { try { process.kill(-r.pid, 'SIGKILL'); } catch { /* not a group leader */ } }
      for (const pid of pidsOf.get(k.runId) || []) {
        const st = startOf.get(pid);
        if (sameStart(startToken(pid), st)) kill(pid);
      }
    }
    const usage = [];
    const pidsOf = new Map();
    const containers = [];
    const pidRunsOf = (membersOf) => [...reg].filter(([, r]) => !r.container && !r.cgroup).map(([id, r]) => ({ id, pid: r.pid, start: r.start, rootAlive: r.rootAlive, tag: r.tag, members: membersOf(id) }));
    const knownMembers = (runId) => (runs.has(runId) ? runs.get(runId).members : foreignMembers.get(runId));
    let trees = accountRuns(table, pidRunsOf(knownMembers));
    // Issue #678: hand each tagged orphan no run accounts for yet to ONE run. A result nudge shares the job's
    // tag and workspace with the run before it: the orphan belongs to the latest one started before it,
    // the same one in every worker.
    const claimed = new Set([...trees.values()].flatMap((t) => t.pids));
    const adopted = new Map();
    for (const p of table) {
      if (!p.runTag || claimed.has(p.pid) || p.pid === process.pid) continue;
      let to = null;
      for (const runId of trees.keys()) {
        const r = reg.get(runId);
        if (orphanBelongsTo(p, r) && (to === null || trackedAfter([runId, r], [to, reg.get(to)]))) to = runId;
      }
      if (to !== null) adopted.set(to, [...(adopted.get(to) || []), [p.pid, p.start]]);
    }
    // Adopted orphans are members from now on, so their own children count too.
    if (adopted.size) trees = accountRuns(table, pidRunsOf((id) => new Map([...trees.get(id).members, ...(adopted.get(id) || [])])));
    for (const [runId, r] of reg) {
      const own = runs.get(runId);
      let bytes = 0;
      if (r.container) { containers.push([runId, r]); continue; }
      if (r.cgroup) {
        try { bytes = Number(readFile(join(r.cgroup, 'memory.current'), 'utf8')) || 0; } catch { continue; }
      } else {
        const t = trees.get(runId);
        if (own) own.members = t.members; else foreignMembers.set(runId, t.members);
        bytes = t.bytes;
        pidsOf.set(runId, t.pids);
      }
      usage.push({ runId, bytes });
      if (own) own.peak = Math.max(own.peak, bytes);
    }
    // Host run ceilings are enforced BEFORE any container stats call, so slow or
    // unreachable container daemons can never delay a host kill.
    const handled = new Set();
    const early = [];
    if (mode === 'watchdog' && containers.length) {
      for (const k of planMemoryKills(usage, { poolBytes: 0, ceilingBytes: budget.ceilingBytes })) { enforce(k); handled.add(k.runId); early.push(k); }
    }
    // cgroup mode: the kernel enforces the ceiling only for scopes; a PID-based
    // (watchdog) run from a mixed fleet gets its ceiling here.
    if (mode === 'cgroup') {
      const pidRuns = usage.filter((u) => { const r = reg.get(u.runId); return r && !r.cgroup && !r.container; });
      for (const k of planMemoryKills(pidRuns, { poolBytes: 0, ceilingBytes: budget.ceilingBytes })) { enforce(k); handled.add(k.runId); early.push(k); }
    }
    // Container usage: ONE persistent collector per watchdog, bounded globally by
    // `statsConcurrency` (never per tick). Each tick queues the containers not already
    // queued/in flight and waits up to `statsDeadlineMs`; a result that lands later is
    // kept (keyed by container + registration generation) and used by the next tick, so
    // every container is eventually sampled however slow the daemon is.
    if (containers.length) {
      const results = new Map();
      const keys = containers.map(([runId, r]) => [runId, r, statsKey(r)]);
      const want = new Set(keys.map(([, , key]) => key));
      // Drop queued (not yet started) samples of registrations that are gone.
      for (let i = statsQueue.length - 1; i >= 0; i--) {
        if (!want.has(statsQueue[i].key)) { statsPending.delete(statsQueue[i].key); statsQueue.splice(i, 1); }
      }
      for (const [, r, key] of keys) {
        if (stopped || statsPending.has(key)) continue;
        statsPending.add(key);
        statsQueue.push({ key, engine: r.engine || 'docker', container: r.container, daemonEnv: r.daemonEnv });
      }
      pumpStats();
      const tickStart = now();
      // A cancelled sample (released registration or stopped limiter) is no longer
      // pending and never lands: count it as finished so the deadline is cleared now.
      const fresh = () => stopped || keys.every(([, , key]) => (statsCache.get(key)?.at ?? -Infinity) >= tickStart || !statsPending.has(key));
      if (!fresh()) {
        let deadline;
        let waiter;
        await new Promise((res) => {
          waiter = () => { if (fresh()) res(); };
          statsWaiters.add(waiter);
          deadline = setTimeout(res, statsDeadlineMs); // ref'd: tick() awaits it and clears it right after, so it must keep the loop alive (bounded by statsDeadlineMs)
        });
        clearTimeout(deadline);
        statsWaiters.delete(waiter);
      }
      for (const [runId, , key] of keys) if (statsCache.has(key)) results.set(runId, statsCache.get(key).bytes);
      // Forget samples for registrations that no longer exist.
      for (const key of statsCache.keys()) if (!want.has(key) && !statsPending.has(key)) statsCache.delete(key);
      for (const [runId, r] of containers) {
        if (!results.has(runId)) continue;
        const own = runs.get(runId);
        // The sample belongs to THIS registration generation only.
        if (!stillRegistered(runId, r)) continue;
        const b = results.get(runId);
        if (b == null) {
          // Unreadable stats are not proof the run is gone: a foreign entry is only
          // reclaimed once its owning worker is dead (and past a grace period).
          if (!own && registryDir && now() - (Number(r.at) || 0) > CONTAINER_STALE_MS && !workerAlive(r.worker)) { try { rmSync(regFile(runId), { force: true }); } catch { /* gone */ } }
          continue;
        }
        usage.push({ runId, bytes: b });
        if (own) own.peak = Math.max(own.peak, b);
      }
    }
    // cgroup mode: the kernel enforces the ceiling per scope; only arbitrate the pool.
    // A pool kill is arbitrated FLEET-wide: every worker sees the same overage, so only
    // the one that claims the pool-kill lock acts, and nobody picks another victim while
    // a claimed one is still releasing its memory (the hold window).
    // Every sample must still belong to a live registration: a host run released
    // while container stats were awaited must not inflate pool pressure.
    for (let i = usage.length - 1; i >= 0; i--) if (!stillRegistered(usage[i].runId, reg.get(usage[i].runId))) usage.splice(i, 1);
    // A PID-based run may also have EXITED during the await while its handle stays
    // registered (deferred release through cleanup): re-sample the process table and
    // refresh every PID-based run's usage so a gone run no longer counts.
    if (containers.length) {
      const again = await sample();
      if (again) {
        const alive = (r) => r.rootAlive !== false && again.some((p) => p.pid === r.pid && sameStart(p.start ?? null, r.start));
        const fresh = accountRuns(again, pidRunsOf(knownMembers).filter((r) => stillRegistered(r.id, reg.get(r.id))).map((r) => ({ ...r, rootAlive: alive(r) })));
        for (const u of usage) {
          const r = reg.get(u.runId);
          if (!r || r.container) continue;
          if (r.cgroup) {
            // A scope that emptied/vanished during the await must not keep its old usage.
            try { u.bytes = Number(readFile(join(r.cgroup, 'memory.current'), 'utf8')) || 0; } catch { u.bytes = 0; }
            continue;
          }
          const own = runs.get(u.runId);
          const t = fresh.get(u.runId);
          if (!t) { u.bytes = 0; continue; } // released during the await
          if (own) own.members = t.members; else foreignMembers.set(u.runId, t.members);
          u.bytes = t.bytes;
          pidsOf.set(u.runId, t.pids);
          for (const p of again) if (t.members.has(p.pid)) startOf.set(p.pid, p.start);
        }
      }
    }
    const kills = planMemoryKills(usage, mode === 'cgroup' ? { poolBytes: cgroupArbitrationBytes(budget.poolBytes), ceilingBytes: 0 } : budget)
      .filter((k) => !handled.has(k.runId))
      .filter((k) => k.reason !== 'pool exhausted' || claimPoolKill(k));
    for (const k of kills) enforce(k);
    return [...early, ...kills];
  }

  const poolHoldMs = Math.max(5000, 3 * (Number(conf.intervalMs) || 1000));
  let localPoolKillAt = -Infinity;
  /** Claim the fleet-wide pool-kill slot; false while another (or our own) victim is pending. */
  function claimPoolKill(k) {
    if (now() - localPoolKillAt < poolHoldMs) return false;
    if (registryDir && !claimPoolKillSlot({ dir: registryDir, at: now(), holdMs: poolHoldMs, payload: { runId: k.runId, pid: process.pid } })) return false;
    localPoolKillAt = now();
    return true;
  }

  // Persistent container stats collector (see the tick): global concurrency bound,
  // results keyed by container + registration generation.
  const statsQueue = [];
  const statsPending = new Set();
  const statsCache = new Map();
  const statsWaiters = new Set();
  let statsActive = 0;
  // In-flight stats calls: cancelled on release (that key) and stop (all), so a
  // late result never repopulates the cache and no child outlives shutdown.
  const statsInFlight = new Set();
  let stopped = false;
  function cancelStats(match) {
    for (let i = statsQueue.length - 1; i >= 0; i--) {
      if (match(statsQueue[i].key)) { statsPending.delete(statsQueue[i].key); statsQueue.splice(i, 1); }
    }
    for (const job of statsInFlight) {
      if (!match(job.key)) continue;
      job.cancelled = true;
      statsPending.delete(job.key);
      try { job.ac.abort(); } catch { /* aborted */ }
    }
    for (const key of [...statsCache.keys()]) if (match(key) && !statsPending.has(key)) statsCache.delete(key);
    for (const w of [...statsWaiters]) w();
  }
  const statsKey = (r) => `${r.engine || 'docker'}\u0000${r.container}\u0000${r.gen || ''}`;
  function pumpStats() {
    while (statsActive < Math.max(1, statsConcurrency) && statsQueue.length) {
      const job = statsQueue.shift();
      job.ac = new AbortController();
      statsInFlight.add(job);
      statsActive++;
      Promise.resolve()
        .then(() => containerUsage(job.engine, job.container, { daemonEnv: job.daemonEnv, signal: job.ac.signal }))
        .catch(() => null)
        .then((bytes) => {
          statsActive--;
          statsInFlight.delete(job);
          if (job.cancelled || stopped) { pumpStats(); return; }
          statsPending.delete(job.key);
          statsCache.set(job.key, { bytes, at: now() });
          for (const w of [...statsWaiters]) w();
          pumpStats();
        });
    }
  }

  function ensureTimer() {
    // Shutdown is latched: a registration after stop() must not restart stats work.
    if (timer || !enabled || stopped) return;
    let busy = false;
    timer = setInterval(() => {
      if (busy) return;
      busy = true;
      tick().catch(() => {}).finally(() => { busy = false; });
    }, conf.intervalMs);
    timer.unref?.();
  }

  function stopTimerIfIdle() {
    if (timer && runs.size === 0) { clearInterval(timer); timer = null; }
  }

  return {
    mode,
    enabled,
    budget,
    why,
    describe() {
      if (mode === 'off') return enabled ? `memory limits: containers only (host enforcement unavailable) — pool ${formatGb(budget.poolBytes)}, run ceiling ${formatGb(budget.ceilingBytes)}` : 'memory limits: off';
      return `memory limits: ${mode}${why ? ` (cgroup unavailable: ${why})` : ''} — pool ${formatGb(budget.poolBytes)} (reserve ${formatGb(budget.reserveBytes)}), run ceiling ${formatGb(budget.ceilingBytes)}${budget.nodeHeapMb ? `, Node heap ${budget.nodeHeapMb} MB` : ''}`;
    },
    /** Admission control: refuse a new job while available memory is under the floor. */
    admit({ available = hostAvailableBytes() } = {}) {
      if (mode === 'off' || !budget.admissionFreeBytes) return { ok: true };
      const free = Math.max(0, available - budget.reserveBytes);
      return free >= budget.admissionFreeBytes ? { ok: true, free } : { ok: false, free, floor: budget.admissionFreeBytes };
    },
    env(env) { return mode === 'off' ? env : withNodeHeapLimit(env, budget.nodeHeapMb); },
    wrapHost(commandLine, runId) {
      if (mode !== 'cgroup') return commandLine;
      const unit = `nano-run-${String(runId ?? 'job').replace(/[^A-Za-z0-9_-]/g, '_')}-${process.pid}-${Date.now().toString(36)}`;
      units.set(String(runId ?? 'job'), `${unit}.scope`);
      return wrapCommandLineInScope(commandLine, { ceilingBytes: budget.ceilingBytes, unit, slice, bins: launcherBins, launcherXdg: launcherEnv.XDG_RUNTIME_DIR ?? null });
    },
    /** `tag` / `cwd`: the job tag (NANO_JOB_RUN) and workspace of the run, to find its orphans on macOS. */
    track(runId, pid, { tag = null, cwd = null } = {}) {
      const entry = { pid, start: null, verdict: null, peak: 0, cgroup: null, members: null, oomSeen: 0, tag, roots: workspaceRoots(cwd), seq: ++trackSeq };
      if (mode === 'off' || !Number.isInteger(pid)) return { verdict: () => null, release() {} };
      runs.set(runId, entry);
      if (mode === 'watchdog') {
        entry.start = startToken(pid);
        writeReg(runId, entry);
        ensureTimer();
      } else {
        // cgroup: resolve the EXACT generated scope (the tracked pid may be an
        // outer shell left in the worker's cgroup), then keep its OOM state.
        const unit = units.get(String(runId));
        units.delete(String(runId));
        const checkOom = () => {
          if (!entry.cgroup) return;
          try {
            const cur = Number(readFile(join(entry.cgroup, 'memory.current'), 'utf8'));
            if (Number.isFinite(cur)) entry.peak = Math.max(entry.peak, cur);
          } catch { /* scope gone */ }
          const n = readOomKills(entry.cgroup, readFile);
          if (n && n > 0 && !entry.verdict) entry.verdict = oomMessage({ bytes: Math.max(entry.peak, budget.ceilingBytes), limitBytes: budget.ceilingBytes, reason: 'run ceiling' });
        };
        entry.checkOom = checkOom;
        let tries = 0;
        const resolveScope = async () => {
          if (!unit || runs.get(runId) !== entry) return;
          const dir = await resolveUnitCgroup(unit);
          // The run may have been released while the lookup was pending.
          if (runs.get(runId) !== entry) return;
          if (dir) {
            entry.cgroup = dir;
            // Normally already armed in-scope before the harness started; re-assert and
            // SURFACE a failure (an early OOM would otherwise kill only one child).
            try { writeFile(join(dir, 'memory.oom.group'), '1'); entry.oomGroupArmed = true; } catch (e) {
              entry.oomGroupArmed = false;
              log?.warn?.(`[memory] run ${runId}: could not set memory.oom.group on ${dir} (${e?.code || e?.message || e}); an OOM may kill one process instead of the whole run`);
            }
            // An OOM can land between polls and `--collect` removes the scope at exit:
            // watch memory.events so the kill is recorded the moment it happens.
            try { entry.watcher = watch(join(dir, 'memory.events'), checkOom); entry.watcher.on?.('error', () => {}); entry.watcher.unref?.(); } catch { /* no inotify */ }
            writeReg(runId, entry);
            checkOom();
            return;
          }
          if (++tries < 20) setTimeout(() => { resolveScope().catch(() => {}); }, 100).unref?.();
        };
        resolveScope().catch(() => {});
        entry.poll = setInterval(checkOom, Math.min(conf.intervalMs, 250));
        entry.poll.unref?.();
        ensureTimer();
      }
      return {
        verdict(result) {
          entry.checkOom?.();
          if (entry.verdict) return entry.verdict;
          const of = oomFile(runId);
          if (of) { try { return readFile(of, 'utf8'); } catch { /* none */ } }
          const killed = result && !intentionalTermination(result) && (result.signal === 'SIGKILL' || result.exitCode === 137);
          if (mode === 'cgroup' && killed && entry.peak >= budget.ceilingBytes * 0.9) {
            return oomMessage({ bytes: entry.peak, limitBytes: budget.ceilingBytes, reason: 'run ceiling' });
          }
          return null;
        },
        release() {
          if (runs.get(runId) === entry) runs.delete(runId);
          units.delete(String(runId));
          foreignMembers.delete(String(runId));
          entry.members = null;
          if (entry.poll) clearInterval(entry.poll);
          try { entry.watcher?.close(); } catch { /* closed */ }
          for (const f of [regFile(runId), oomFile(runId)]) if (f) { try { rmSync(f, { force: true }); } catch { /* gone */ } }
          stopTimerIfIdle();
        },
      };
    },
    /** Account a container run in the shared pool (its own ceiling is the engine's `--memory`). */
    trackContainer(runId, { engine = 'docker', name, env = null } = {}) {
      if (!enabled || !name) return { verdict: () => null, release() {} };
      // The pool is THIS host's RAM: a remote daemon's container is not accounted here.
      if (!isLocalEngine(engine, env)) return { verdict: () => null, release() {} };
      // A per-spawn generation fences stats and kills: a reused name (the result
      // nudge reuses the run id) never inherits an older spawn's sample or verdict.
      const gen = `${process.pid}-${now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
      const entry = { container: name, gen, engine, daemonEnv: env ? containerDaemonEnv(env) : null, at: now(), peak: 0, verdict: null };
      runs.set(runId, entry);
      writeReg(runId, entry);
      ensureTimer();
      return {
        verdict() {
          if (entry.verdict) return entry.verdict;
          const of = oomFile(runId);
          if (of) { try { return readFile(of, 'utf8'); } catch { /* none */ } }
          return null;
        },
        release() {
          if (runs.get(runId) === entry) runs.delete(runId);
          foreignMembers.delete(String(runId));
          const key = statsKey(entry);
          cancelStats((k) => k === key);
          for (const f of [regFile(runId), oomFile(runId)]) if (f) { try { rmSync(f, { force: true }); } catch { /* gone */ } }
          stopTimerIfIdle();
        },
      };
    },
    tick,
    /** Sizes of the per-run maps (tests: completed runs must leave no entries). */
    retained() { return { runs: runs.size, units: units.size, foreignMembers: foreignMembers.size, statsCache: statsCache.size, statsPending: statsPending.size, statsQueue: statsQueue.length, statsInFlight: statsInFlight.size }; },
    stop() {
      if (timer) clearInterval(timer);
      timer = null;
      stopped = true;
      cancelStats(() => true);
      statsCache.clear();
    },
  };
}

/**
 * A container exit that the engine reports as an OOM kill: exit 137 (SIGKILL)
 * of a memory-capped container that was not timed out / aborted by us.
 */
/**
 * A kill the WORKER caused (successful turn force-reaped after its grace, timeout,
 * idle kill, abort) is never evidence of an OOM: inferring one would fail (and
 * retry) work that was already delivered.
 */
export function intentionalTermination(result) {
  return !!(result && (result.ok === true || result.forcedReap || result.aborted || result.timedOut || result.idleTimedOut || result.idle));
}

export function containerOomVerdict(result, limiter) {
  if (!limitsEnabled(limiter) || !limiter.budget?.ceilingBytes || !result) return null;
  if (intentionalTermination(result)) return null;
  if (result.exitCode !== 137) return null;
  const limit = Math.max(6 * MiB, Math.floor(limiter.budget.ceilingBytes / MiB) * MiB);
  return oomMessage({ bytes: limit, limitBytes: limit, reason: 'container memory limit, exit 137' });
}

/** Apply a limiter's verdict to a harness result: an OOM kill becomes a clear failure. */
export function applyMemoryVerdict(result, handle) {
  const v = handle?.verdict(result);
  if (!v || !result || result.aborted) return result;
  return { ...result, ok: false, error: v };
}
