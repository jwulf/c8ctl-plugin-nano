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

import { spawnSync } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { cpus as osCpus } from 'node:os';
import { readConfig } from './config.mjs';

/** Parse a CPU list like "0-3,6" into sorted unique ids; null when invalid. */
export function parseCpuList(text) {
  if (typeof text !== 'string' || text.trim() === '') return null;
  const out = new Set();
  for (const part of text.split(',')) {
    const m = /^\s*(\d+)\s*(?:-\s*(\d+)\s*)?$/.exec(part);
    if (!m) return null;
    const a = Number(m[1]);
    const b = m[2] != null ? Number(m[2]) : a;
    if (b < a || b - a > 4096) return null;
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

function defaultSetAffinity(pid, list) {
  let ok = true;
  for (const p of processTree(pid)) {
    const r = spawnSync('taskset', ['-a', '-p', '-c', list, String(p)], { stdio: 'ignore', timeout: 5000 });
    if (p === pid && r.status !== 0) ok = false;
  }
  return ok;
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
 * (`workers()` returning objects with `id` and `pid`), applies changed sets and
 * records each worker's set on `w.cpus` (shown by `supervisor status`). A timer
 * re-applies periodically so adopted workers and jobs started mid-change follow.
 */
export function createCpuAffinityBalancer({
  workers,
  log = () => {},
  enabled = cpuAffinityEnabled(),
  cpuIds = () => osCpus().map((_, i) => i),
  settings = defaultSettings,
  setAffinity = defaultSetAffinity,
  intervalMs = 15_000,
} = {}) {
  const applied = new Map(); // id -> "pid:list"
  let timer = null;
  const rebalance = () => {
    if (!enabled) return;
    if (!timer && intervalMs > 0) {
      timer = setInterval(() => { try { rebalance(); } catch { /* never crash the daemon */ } }, intervalMs);
      if (typeof timer.unref === 'function') timer.unref();
    }
    const live = workers().filter((w) => w && Number.isInteger(w.pid) && w.pid > 0);
    for (const w of workers()) if (w && !(Number.isInteger(w.pid) && w.pid > 0)) { w.cpus = null; applied.delete(w.id); }
    const ids = cpuIds();
    if (ids.length < 2) return;
    const { reserve, overrides } = settings();
    const plan = planCpuAffinity({ ids: live.map((w) => w.id), cpuIds: ids, reserve, overrides });
    for (const w of live) {
      const list = formatCpuList(plan.get(w.id) || []);
      if (!list) continue;
      const sig = `${w.pid}:${list}`;
      // Re-apply each round to cover jobs spawned since; log only changes.
      const ok = setAffinity(w.pid, list);
      if (ok) {
        if (applied.get(w.id) !== sig) log(`worker '${w.id}' pid ${w.pid} pinned to CPUs ${list}`);
        applied.set(w.id, sig);
        w.cpus = list;
      } else if (applied.get(w.id) !== `fail:${sig}`) {
        log(`worker '${w.id}' pid ${w.pid}: could not set CPU affinity ${list} (is taskset installed?)`);
        applied.set(w.id, `fail:${sig}`);
      }
    }
  };
  const stop = () => { if (timer) { clearInterval(timer); timer = null; } };
  return { rebalance, stop };
}
