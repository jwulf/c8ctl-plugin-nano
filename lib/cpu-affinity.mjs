// Split the host's CPUs among the supervisor's local workers by CPU affinity
// (jwulf/c8ctl-plugin-nano#511).
//
// Node's test runner, cargo and nextest all size their parallelism from the
// CPUs the process may run on (`sched_getaffinity`), so N concurrent jobs each
// asking for "every core" oversubscribe the host N times. The supervisor daemon
// therefore pins every live worker (all its threads AND its descendants — the
// harness and the job's test runs, which also inherit it on spawn) to a
// disjoint share of the CPUs, and re-splits whenever a worker starts, dies or is
// removed. Linux only (`taskset`); elsewhere it is a no-op.
//
// Config:
// - `NANO_SUPERVISOR_CPU_AFFINITY=off` disables it.
// - `NANO_SUPERVISOR_CPU_RESERVE=<n>` (or config.json `supervisor.cpuReserve`)
//   keeps the first n CPUs out of the split, for the engine and the agents.
// - config.json `supervisor.workerCpus: { "<worker id>": "0-3" }` pins a
//   worker to an explicit CPU list; those CPUs leave the shared pool.

import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { accessSync, constants as fsConstants, readdirSync, readFileSync } from 'node:fs';
import { delimiter, join } from 'node:path';
import { cpus as osCpus } from 'node:os';
import { readConfig } from './config.mjs';
import { getLogger } from './paths.mjs';

/** Parse a CPU list like "0-3,6" into sorted unique ids; null when invalid. */
export function parseCpuList(text) {
  if (typeof text !== 'string' || text.trim() === '') return null;
  const out = new Set();
  for (const part of text.split(',')) {
    const m = /^\s*(\d+)\s*(?:-\s*(\d+)\s*)?$/.exec(part);
    if (!m) return null;
    const a = Number(m[1]);
    const b = m[2] != null ? Number(m[2]) : a;
    if (!Number.isSafeInteger(a) || !Number.isSafeInteger(b) || b < a || b - a > 4096) return null;
    for (let i = a; i <= b; i += 1) out.add(i);
  }
  return [...out].sort((x, y) => x - y);
}

/** Format CPU ids as a compact list ("0-3,6"). */
export function formatCpuList(ids) {
  const s = [...new Set(ids)].sort((a, b) => a - b);
  const parts = [];
  for (let i = 0; i < s.length; ) {
    let j = i;
    while (j + 1 < s.length && s[j + 1] === s[j] + 1) j += 1;
    parts.push(i === j ? String(s[i]) : `${s[i]}-${s[j]}`);
    i = j + 1;
  }
  return parts.join(',');
}

/**
 * Plan each worker's CPU set. Pure.
 * @param {{ ids: string[], cpuIds: number[], reserve?: number, overrides?: Record<string,string> }} p
 * @returns {Map<string, number[]>}
 */
export function planCpuAffinity({ ids, cpuIds, reserve = 0, overrides = {} }) {
  const plan = new Map();
  const all = [...new Set(cpuIds)].sort((a, b) => a - b);
  const pinned = new Set();
  const shared = [];
  for (const id of ids) {
    const o = overrides && Object.prototype.hasOwnProperty.call(overrides, id) ? parseCpuList(String(overrides[id])) : null;
    const valid = o ? o.filter((c) => all.includes(c)) : [];
    if (valid.length > 0) { plan.set(id, valid); valid.forEach((c) => pinned.add(c)); } else shared.push(id);
  }
  if (shared.length === 0) return plan;
  let pool = all.filter((c) => !pinned.has(c));
  const r = Math.max(0, Math.floor(Number(reserve) || 0));
  // Never reserve the whole pool: keep at least one CPU.
  pool = pool.slice(Math.min(r, Math.max(0, pool.length - 1)));
  if (pool.length === 0) pool = all; // everything pinned: share the host
  const k = shared.length;
  if (k >= pool.length) {
    // More workers than CPUs: one CPU each, round-robin (sharing is unavoidable).
    shared.forEach((id, i) => plan.set(id, [pool[i % pool.length]]));
    return plan;
  }
  const base = Math.floor(pool.length / k);
  const extra = pool.length % k;
  let at = 0;
  shared.forEach((id, i) => {
    const n = base + (i < extra ? 1 : 0);
    plan.set(id, pool.slice(at, at + n));
    at += n;
  });
  return plan;
}

/** Linux: the pid plus every descendant pid (via /proc children). */
export function processTree(pid, { readDir = readdirSync, readFile = readFileSync } = {}) {
  const seen = new Set();
  const stack = [pid];
  while (stack.length) {
    const p = stack.pop();
    if (seen.has(p)) continue;
    seen.add(p);
    let tids = [];
    try { tids = readDir(`/proc/${p}/task`); } catch { continue; }
    for (const t of tids) {
      let kids = '';
      try { kids = String(readFile(`/proc/${p}/task/${t}/children`, 'utf8')); } catch { continue; }
      for (const k of kids.split(/\s+/)) { const n = Number(k); if (Number.isInteger(n) && n > 0) stack.push(n); }
    }
  }
  return [...seen];
}

/** Linux: a process's start time (field 22 of /proc/<pid>/stat); null when unknown. */
export function procStartTime(pid, { readFile = readFileSync } = {}) {
  try {
    const s = String(readFile(`/proc/${pid}/stat`, 'utf8'));
    const f = s.slice(s.lastIndexOf(')') + 2).split(' ');
    return f[19] || null;
  } catch { return null; }
}

/** Linux: a process's current CPU mask (`Cpus_allowed_list`, normalized); null when unknown. */
export function procCpuList(pid, { readFile = readFileSync } = {}) {
  try {
    const m = /^Cpus_allowed_list:\s*(\S+)\s*$/m.exec(String(readFile(`/proc/${pid}/status`, 'utf8')));
    if (!m) return null;
    const ids = parseCpuList(m[1]);
    return ids && ids.length ? formatCpuList(ids) : null;
  } catch { return null; }
}

/**
 * Linux: the CPU mask of EVERY thread of a process (#541). `taskset -a` pins all
 * threads, but a thread can later widen its own mask (or be created by a launcher
 * with a wider one), so checking only the main thread's mask misses it. Returns
 * the common normalized list when all readable threads agree, a `mixed:` marker
 * (never equal to a real list, so the pid is re-pinned) when they differ, and
 * falls back to the process mask when the task dir is unreadable.
 */
export function procThreadsCpuList(pid, { readDir = readdirSync, readFile = readFileSync } = {}) {
  let tids;
  try { tids = readDir(`/proc/${pid}/task`); } catch { return procCpuList(pid, { readFile }); }
  const seen = new Set();
  for (const t of tids) {
    const l = procCpuList(`${pid}/task/${t}`, { readFile });
    if (l != null) seen.add(l);
  }
  if (seen.size === 0) return procCpuList(pid, { readFile });
  if (seen.size === 1) return [...seen][0];
  return `mixed:${[...seen].sort().join('|')}`;
}

/** Run `taskset` asynchronously; resolves true on exit 0 (never rejects). */
export function tasksetAsync(pid, list, { timeoutMs = 5000 } = {}) {
  return new Promise((resolve) => {
    let child;
    try { child = spawn('taskset', ['-a', '-p', '-c', list, String(pid)], { stdio: 'ignore' }); } catch { resolve(false); return; }
    const t = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } }, timeoutMs);
    if (typeof t.unref === 'function') t.unref();
    child.once('error', () => { clearTimeout(t); resolve(false); });
    child.once('close', (code) => { clearTimeout(t); resolve(code === 0); });
  });
}

/** Run `fn` over `items` with at most `limit` in flight. */
export async function mapBounded(items, limit, fn) {
  const out = new Array(items.length);
  let next = 0;
  const run = async () => { while (next < items.length) { const i = next++; out[i] = await fn(items[i]); } };
  await Promise.all(Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, run));
  return out;
}

/**
 * Async, bounded affinity setter. Only pids whose list changed (or that are new
 * descendants) get a `taskset`, so an unchanged tree costs no processes.
 * `pidLists` (pid -> list) is the per-balancer memory of what was applied.
 */
export function makeSetAffinity({ tree = processTree, run = tasksetAsync, concurrency = 4, roots = new Map(), startTime = procStartTime, actual = procThreadsCpuList } = {}) {
  // Cache entries are keyed by pid AND process start time, so a reused pid (a
  // new process) never matches a stale entry; an unknown start time never caches.
  // The cache is only a hint: a pid whose live mask is readable and differs from
  // `list` (e.g. a launcher's `taskset -c` applied a stale mask after the balancer)
  // is re-pinned even when the cache says it was already applied (#511 review).
  // The live check covers every thread's mask, not only the main thread's (#541).
  const norm = (l) => { const ids = parseCpuList(l); return ids && ids.length ? formatCpuList(ids) : l; };
  const live = (p, list) => { const a = actual(p); return a == null || a === norm(list); };
  const ident = (p) => { const st = startTime(p); return st == null ? null : `${p}@${st}`; };
  // `aborted()` (issue #342): checked before each taskset, so a daemon-upgrade
  // quiesce (`suspend`) never waits for a whole large busy tree to be re-pinned.
  const set = async (pid, list, { aborted = () => false } = {}) => {
    const rootId = ident(pid);
    const prev = (rootId && roots.get(rootId)) || new Map();
    const next = new Map(); // only the current tree is remembered: no growth from exited pids
    const pids = tree(pid);
    const todo = [];
    for (const p of pids) {
      const id = ident(p);
      if (id && prev.get(id) === list && live(p, list)) next.set(id, list); else todo.push([p, id]);
    }
    const results = await mapBounded(todo, concurrency, async ([p, id]) => [p, id, aborted() ? false : await run(p, list)]);
    let ok = true;
    for (const [p, id, r] of results) { if (r) { if (id) next.set(id, list); } else if (p === pid) ok = false; }
    if (rootId) roots.set(rootId, next);
    if (roots.size > 256) for (const k of [...roots.keys()].slice(0, roots.size - 256)) roots.delete(k);
    return ok;
  };
  // Forget what was applied, so the next call re-runs taskset for every pid
  // (another daemon — an upgrade successor — may have changed the masks).
  set.reset = () => { roots.clear(); };
  return set;
}

/** Linux: the CPU ids this process may run on (`Cpus_allowed_list`); null when unknown. */
export function allowedCpuIds({ readFile = readFileSync } = {}) {
  try {
    const m = /^Cpus_allowed_list:\s*(\S+)\s*$/m.exec(String(readFile('/proc/self/status', 'utf8')));
    return m ? parseCpuList(m[1]) : null;
  } catch { return null; }
}

/**
 * Expand logical workers into affinity units: the current child plus every live
 * retiring (old-code) child after a surge reload. Retiring units keep the
 * logical worker's id for override lookup.
 */
export function affinityUnits(workers) {
  const units = [];
  for (const w of workers) {
    if (!w) continue;
    if (Number.isInteger(w.pid) && w.pid > 0) units.push({ key: w.id, id: w.id, pid: w.pid, rec: w });
    for (const r of Array.isArray(w.retiring) ? w.retiring : []) {
      if (r && !r.exited && Number.isInteger(r.pid) && r.pid > 0) units.push({ key: `${w.id}#retiring:${r.pid}`, id: w.id, pid: r.pid, rec: r });
    }
  }
  return units;
}

function defaultSettings() {
  let sup = {};
  try { sup = readConfig()?.supervisor || {}; } catch { sup = {}; }
  const envReserve = process.env.NANO_SUPERVISOR_CPU_RESERVE;
  return {
    reserve: envReserve != null && envReserve !== '' ? Number(envReserve) : Number(sup.cpuReserve) || 0,
    overrides: sup.workerCpus && typeof sup.workerCpus === 'object' ? sup.workerCpus : {},
  };
}

/** Is CPU affinity splitting enabled on this host? */
export function cpuAffinityEnabled({ platform = process.platform, env = process.env } = {}) {
  return platform === 'linux' && String(env.NANO_SUPERVISOR_CPU_AFFINITY ?? '').toLowerCase() !== 'off';
}

/**
 * The daemon-side balancer. `rebalance()` re-plans over the live workers
 * (`workers()` returning objects with `id`, `pid` and optional `retiring`
 * children), applies the sets asynchronously (passes never overlap; a request
 * during a pass schedules one follow-up) and records each set on `.cpus`
 * (shown by `supervisor status`). A timer re-applies periodically so adopted
 * workers and jobs started mid-change follow. Returns the pass's promise.
 */
export function createCpuAffinityBalancer({
  workers,
  log = () => {},
  enabled = cpuAffinityEnabled(),
  cpuIds = allowedCpuIds,
  settings = defaultSettings,
  setAffinity = makeSetAffinity(),
  intervalMs = 15_000,
} = {}) {
  const applied = new Map(); // key -> "pid:list"
  let timer = null;
  let running = null;
  let again = false;
  let suspended = false;
  const pass = async () => {
    if (suspended) return;
    const all = workers();
    const units = affinityUnits(all);
    for (const w of all) if (w && !(Number.isInteger(w.pid) && w.pid > 0)) { w.cpus = null; applied.delete(w.id); }
    const live = new Set(units.map((u) => u.key));
    for (const k of [...applied.keys()]) if (!live.has(k)) applied.delete(k);
    const ids = cpuIds();
    if (!Array.isArray(ids) || ids.length < 2) return;
    const { reserve, overrides } = settings();
    const ov = {};
    for (const u of units) if (overrides && Object.prototype.hasOwnProperty.call(overrides, u.id)) ov[u.key] = overrides[u.id];
    const plan = planCpuAffinity({ ids: units.map((u) => u.key), cpuIds: ids, reserve, overrides: ov });
    // Units whose assignment is not yet applied (a just-started worker) go first,
    // so a new worker is pinned before an existing large tree is re-walked.
    const order = [...units].sort((a, b) => {
      const pa = applied.get(a.key) === `${a.pid}:${formatCpuList(plan.get(a.key) || [])}` ? 1 : 0;
      const pb = applied.get(b.key) === `${b.pid}:${formatCpuList(plan.get(b.key) || [])}` ? 1 : 0;
      return pa - pb;
    });
    for (const u of order) {
      if (suspended) return; // quiesced mid-pass: never apply a stale plan
      const list = formatCpuList(plan.get(u.key) || []);
      if (!list) continue;
      const sig = `${u.pid}:${list}`;
      let ok = false;
      try { ok = await setAffinity(u.pid, list, { aborted: () => suspended }); } catch { ok = false; }
      if (suspended) return; // aborted mid-tree: record nothing
      if (ok) {
        if (applied.get(u.key) !== sig) log(`worker '${u.id}' pid ${u.pid} pinned to CPUs ${list}`);
        applied.set(u.key, sig);
        u.rec.cpus = list;
      } else if (applied.get(u.key) !== `fail:${sig}`) {
        log(`worker '${u.id}' pid ${u.pid}: could not set CPU affinity ${list} (is taskset installed?)`);
        applied.set(u.key, `fail:${sig}`);
      }
    }
  };
  const rebalance = () => {
    if (!enabled || suspended) return Promise.resolve();
    if (!timer && intervalMs > 0) {
      timer = setInterval(() => { rebalance().catch(() => {}); }, intervalMs);
      if (typeof timer.unref === 'function') timer.unref();
    }
    if (running) { again = true; return running; }
    running = (async () => {
      try {
        do { again = false; try { await pass(); } catch { /* never crash the daemon */ } } while (again);
      } finally { running = null; }
    })();
    return running;
  };
  // #511: the CPU list a worker about to be spawned should start with, so it never
  // runs (even briefly) with the daemon's full mask. Plans over the live units plus
  // the new worker; null when disabled or nothing applies.
  const initialCpus = (id) => {
    if (!enabled || suspended) return null;
    try {
      const ids = cpuIds();
      if (!Array.isArray(ids) || ids.length < 2) return null;
      // Keep the rebalance order (workers() order, a worker before its retiring
      // children): the spawning worker takes its own registered slot, so its initial
      // share equals what rebalance() will give it. Append only when unregistered.
      const all = workers();
      const units = [];
      const keys = [];
      let placed = false;
      for (const w of all) {
        if (!w) continue;
        if (w.id === id) { keys.push(id); placed = true; }
        for (const u of affinityUnits([w])) {
          if (u.key === id) continue;
          units.push(u); keys.push(u.key);
        }
      }
      if (!placed) keys.push(id);
      const { reserve, overrides } = settings();
      const ov = {};
      const idOf = new Map(units.map((u) => [u.key, u.id])); idOf.set(id, id);
      for (const k of keys) if (overrides && Object.prototype.hasOwnProperty.call(overrides, idOf.get(k))) ov[k] = overrides[idOf.get(k)];
      const list = formatCpuList(planCpuAffinity({ ids: keys, cpuIds: ids, reserve, overrides: ov }).get(id) || []);
      return list || null;
    } catch { return null; }
  };
  const stop = () => { if (timer) { clearInterval(timer); timer = null; } };
  // Daemon upgrade: stop the timer, refuse new passes and wait for an in-flight
  // pass to finish, so a quiesced predecessor never overwrites the successor's split.
  const suspend = async () => {
    suspended = true; again = false; stop();
    try { await running; } catch { /* ignore */ }
  };
  // Upgrade rollback: forget what was applied (the successor may have changed it) and re-apply.
  const resume = () => { suspended = false; applied.clear(); if (typeof setAffinity.reset === 'function') setAffinity.reset(); return rebalance(); };
  return { rebalance, stop, suspend, resume, initialCpus };
}

const warned = new Set();
/** Default warning sink for containerCpusetArgs: each distinct message once per process. */
function warnOnce(msg) {
  if (warned.has(msg)) return;
  warned.add(msg);
  try { getLogger().warn(`[cpu-affinity] warning: ${msg}`); } catch { /* ignore */ }
}

/**
 * `--cpuset-cpus` args for a container job (#511): container harnesses run under
 * the Docker daemon, not as descendants of the worker, so they do not inherit its
 * affinity. Mirror the worker's own allowed CPUs at container start (Linux, balancer
 * enabled, and only when narrower than the host). A later rebalance does not move a
 * running container; the next job picks up the new set.
 */
export function containerCpusetArgs({ enabled = cpuAffinityEnabled(), readFile = readFileSync, hostCpuIds = () => { try { return osCpus().length; } catch { return 0; } }, engine = 'docker', env = process.env, uid = (typeof process.getuid === 'function' ? process.getuid() : 0), warn = warnOnce } = {}) {
  if (!enabled) return [];
  if (String(env.NANO_CONTAINER_CPUSET ?? '').trim().toLowerCase() === 'off') return [];
  // Rootless runtimes (podman as non-root, or rootless docker via a per-user socket)
  // need the cpuset cgroup controller delegated to the user's slice; without it the
  // container fails to start. Only pass --cpuset-cpus when it is delegated.
  // Fail closed on the endpoint: CPU ids come from THIS host's /proc, so only a
  // confirmed-local daemon may receive them (a remote one may not have them), and a
  // non-default CLI context may be rootless or remote, so it is skipped.
  const endpoint = containerEndpoint({ engine, env, readFile });
  if (endpoint === 'unknown') return [];
  const rootless = uid !== 0 && (engine === 'podman' || endpoint === 'rootless');
  if (rootless && !cpusetDelegated({ readFile, uid })) {
    // #541: degrade gracefully — run the container unpinned, but say so.
    warn(`${engine}: rootless daemon without a delegated cpuset cgroup controller (cgroup v2); container jobs run without --cpuset-cpus. Delegate cpuset to user@${uid}.service to enable CPU pinning, or set NANO_CONTAINER_CPUSET=off to silence this.`);
    return [];
  }
  const ids = allowedCpuIds({ readFile });
  if (!Array.isArray(ids) || ids.length === 0) return [];
  if (ids.length >= hostCpuIds()) return [];
  const list = formatCpuList(ids);
  return list ? ['--cpuset-cpus', list] : [];
}

/**
 * Classify the container daemon endpoint for --cpuset-cpus (#511): 'local' (the
 * system socket), 'rootless' (a per-user local socket) or 'unknown' (remote
 * tcp/ssh, a non-default Docker CLI context, or anything unrecognised).
 */
export function containerEndpoint({ engine = 'docker', env = process.env, readFile = readFileSync } = {}) {
  const sock = (h) => {
    const m = /^unix:\/\/(\/.+)$/.exec(h);
    if (!m) return 'unknown';
    if (/^\/(var\/)?run\/(docker|podman\/podman)\.sock$/.test(m[1])) return 'local';
    if (/^\/run\/user\/\d+\/|\/\.docker\/run\//.test(m[1])) return 'rootless';
    return 'unknown';
  };
  if (engine === 'podman') {
    const host = String((env.CONTAINER_HOST ?? env.DOCKER_HOST) ?? '').trim();
    if (host) return sock(host);
    return env.CONTAINER_CONNECTION ? 'unknown' : podmanDefaultConnection({ env, readFile });
  }
  // Docker (#541): resolve the endpoint the way the CLI does. The CLI code gives
  // DOCKER_HOST precedence over DOCKER_CONTEXT, while its env-var docs say
  // DOCKER_CONTEXT overrides DOCKER_HOST. CPU ids are only valid on THIS host, so
  // when both are set the endpoint counts as local only if BOTH readings are on
  // this host (and agree); otherwise it is 'unknown' (no cpuset).
  const dir = env.DOCKER_CONFIG || (env.HOME ? join(env.HOME, '.docker') : null);
  const host = String(env.DOCKER_HOST ?? '').trim();
  const ctx = String(env.DOCKER_CONTEXT ?? '').trim();
  if (host && ctx) {
    const a = sock(host);
    const b = dockerContextEndpoint(ctx, { dir, readFile, sock });
    return a === b ? a : 'unknown';
  }
  if (host) return sock(host);
  if (ctx) return dockerContextEndpoint(ctx, { dir, readFile, sock });
  // The CLI's current context (the rootless installer selects `rootless` here).
  if (!dir) return 'unknown';
  let cfg;
  try { cfg = JSON.parse(String(readFile(join(dir, 'config.json'), 'utf8'))); } catch (e) { return e && e.code === 'ENOENT' ? 'local' : 'unknown'; }
  const cur = cfg && typeof cfg === 'object' ? cfg.currentContext : undefined;
  if (cur === undefined || cur === '' || cur === 'default') return 'local';
  return typeof cur === 'string' ? dockerContextEndpoint(cur, { dir, readFile, sock }) : 'unknown';
}

/**
 * The endpoint of a named Docker CLI context (#541): the `default` context is the
 * system socket; any other is read from `<config>/contexts/meta/<sha256(name)>/meta.json`
 * (`Endpoints.docker.Host`) and classified. Missing/unreadable → 'unknown'.
 */
export function dockerContextEndpoint(name, { dir, readFile = readFileSync, sock }) {
  if (name === 'default') return 'local';
  if (!dir) return 'unknown';
  let meta;
  try {
    const hash = createHash('sha256').update(name).digest('hex');
    meta = JSON.parse(String(readFile(join(dir, 'contexts', 'meta', hash, 'meta.json'), 'utf8')));
  } catch { return 'unknown'; }
  const h = meta && meta.Endpoints && meta.Endpoints.docker && meta.Endpoints.docker.Host;
  return typeof h === 'string' && h ? sock(h.trim()) : 'unknown';
}

/**
 * Podman's counterpart of a Docker CLI context: a default system connection
 * (`podman system connection default`, podman-connections.json `Connection.Default`)
 * or containers.conf `[engine] active_service` routes to a remote/VM service.
 * Missing files → 'local'; a default set or an unreadable/unparsable file → 'unknown'.
 */
function podmanDefaultConnection({ env, readFile }) {
  const cfgHome = env.XDG_CONFIG_HOME || (env.HOME ? join(env.HOME, '.config') : null);
  const read = (p) => { try { return String(readFile(p, 'utf8')); } catch (e) { return e && e.code === 'ENOENT' ? null : undefined; } };
  const conn = cfgHome ? read(join(cfgHome, 'containers', 'podman-connections.json')) : null;
  if (conn === undefined) return 'unknown';
  if (conn !== null) {
    let j;
    try { j = JSON.parse(conn); } catch { return 'unknown'; }
    const def = j && typeof j === 'object' && j.Connection && typeof j.Connection === 'object' ? j.Connection.Default : undefined;
    if (def !== undefined && def !== '') return 'unknown';
  }
  const confs = [env.CONTAINERS_CONF, cfgHome && join(cfgHome, 'containers', 'containers.conf'), '/etc/containers/containers.conf'].filter(Boolean);
  for (const p of confs) {
    const txt = read(p);
    if (txt === undefined) return 'unknown';
    if (txt !== null && /^\s*active_service\s*=\s*["']?[^"'\s#]/m.test(txt)) return 'unknown';
  }
  return 'local';
}

/** Whether the cpuset controller is delegated to the user's systemd slice (cgroup v2). Unknown → false. */
export function cpusetDelegated({ readFile = readFileSync, uid } = {}) {
  try {
    const c = String(readFile(`/sys/fs/cgroup/user.slice/user-${uid}.slice/user@${uid}.service/cgroup.controllers`, 'utf8'));
    return c.split(/\s+/).includes('cpuset');
  } catch { return false; }
}

/** Absolute path of `taskset` on PATH, or null. */
export function findTaskset(env = process.env, access = accessSync) {
  for (const d of String(env.PATH || '').split(delimiter).filter(Boolean)) {
    const f = join(d, 'taskset');
    try { access(f, fsConstants.X_OK); return f; } catch { /* next */ }
  }
  return null;
}

/**
 * #511: wrap a worker spawn so the child starts already pinned to `list`
 * (`taskset -c <list> <exec> ...args`; taskset execs, so the pid is the worker's).
 * Falls back to the plain command when there is no list or no taskset.
 */
export function pinnedSpawnCommand(exec, args, list, { taskset = findTaskset() } = {}) {
  if (!list || !taskset || !parseCpuList(list)) return { command: exec, args };
  return { command: taskset, args: ['-c', list, exec, ...args] };
}

/** Env keys that control CPU affinity; `supervisor install` writes them into the service. */
export const CPU_CONTROL_ENV_KEYS = ['NANO_SUPERVISOR_CPU_AFFINITY', 'NANO_SUPERVISOR_CPU_RESERVE', 'NANO_CONTAINER_CPUSET'];
