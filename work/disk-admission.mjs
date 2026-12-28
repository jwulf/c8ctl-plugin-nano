// Disk admission for `nano work` (issue #801): don't take a job the disk has no room for.
//
//   - Floor: by default it scales with the filesystem and stays above the free space at which a Nano
//     server on the same disk starts rejecting new process instances. `--min-free-mb` overrides it.
//   - Reservations: every running job publishes `<stateHome>/disk-reservations/<id>.json` with the
//     space it is expected to use and what its workspace uses so far. All workers sharing the
//     directory subtract the difference from the free space. A dead worker's file does not count.
//   - Gate: while a new job would not fit, the worker stops asking for work and re-checks.
//   - Backstop: `reserve()` repeats the check after a job was claimed, under a host-wide lock, so two
//     workers cannot both take the last free space.
//
// Anything that cannot be read fails OPEN. Nothing here stops a job or deletes a workspace.
import { execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, statfsSync, writeFileSync } from 'node:fs';
import { hostname } from 'node:os';
import { dirname, join } from 'node:path';
import { containerCommandEnv } from '../lib/memory-limits.mjs';
import { pidStartToken } from '../lib/process-identity.mjs';
import { incarnationLiveness } from '../lib/worker-namespace.mjs';
import { withHostLock } from '../toolchain-provision.mjs';

const MIB = 1_048_576;
const GIB = 1024 * MIB;

export const DISK_RECHECK_MS = 30_000;
export const DISK_USAGE_INTERVAL_MS = 60_000;
/** Expected size of one job's workspace, unless configured; on a small disk 10% of it. */
export const DEFAULT_JOB_RESERVE_BYTES = 10 * GIB;
// The default floor plus one default job never asks for more than this share of the disk, so an idle disk can satisfy it.
const MAX_REQUIRED_SHARE = 0.9;

/** The free space below which a Nano server rejects new instances: 10% of the volume, at least 2 GiB, at most half. */
export function serverDiskReserveBytes(totalBytes) {
  return Math.min(Math.max(totalBytes * 0.1, 2 * GIB), totalBytes / 2);
}

/** Default floor: the server's threshold plus 5% of the disk (1-10 GiB, and at most 10% of a small disk). */
export function defaultDiskFloorBytes(totalBytes) {
  const margin = Math.min(Math.max(totalBytes * 0.05, GIB), 10 * GIB, totalBytes * 0.1);
  return Math.round(serverDiskReserveBytes(totalBytes) + margin);
}

function parseMb(v) {
  if (v == null || String(v).trim() === '') return undefined;
  const s = String(v).trim().toLowerCase();
  if (s === 'off' || s === 'false') return 0;
  const n = Number(s);
  return Number.isFinite(n) && n >= 0 ? n * MIB : undefined;
}

/** config.json `jobDiskReserveMb` / NANO_JOB_DISK_RESERVE_MB (env wins; 0 or `off` = none); null = default. */
export function resolveJobReserveBytes(configValue, env = process.env) {
  return parseMb(env?.NANO_JOB_DISK_RESERVE_MB) ?? parseMb(configValue) ?? null;
}

function nearestExisting(path) {
  let p = path;
  while (!existsSync(p) && dirname(p) !== p) p = dirname(p);
  return p;
}

const deviceOf = (path) => statSync(path).dev;
const gib = (bytes) => `${(bytes / GIB).toFixed(1)} GiB`;

/** One line with the path, the free space and the floor. */
export function describeDiskShortage(b) {
  const extra = [
    b.reserved > 0 ? `${gib(b.reserved)} reserved for running jobs` : '',
    b.expected > 0 ? `${gib(b.expected)} for a new job` : '',
  ].filter(Boolean);
  return `low disk on ${b.path}: ${gib(b.free)} free, floor ${gib(b.floor)}${extra.length ? ` plus ${extra.join(' and ')}` : ''}`;
}

/**
 * Whether one more job fits. Each path's filesystem must keep its floor free after the outstanding
 * reservations on it; the filesystem of `jobPath` must also hold the new job. Returns the first
 * path that is short, and `job` = the reservation the new job would make (null when unreadable).
 * @param {Record<string, any>} [opts] `floorBytes` null = default per disk, 0 = no check
 */
export function evaluateDisk({ paths = [], jobPath = null, floorBytes = null, jobReserveBytes = null, reservations = [], statfs = statfsSync, devOf = deviceOf } = {}) {
  const read = (path) => {
    try {
      const probe = nearestExisting(path);
      const st = statfs(probe);
      const free = Number(st.bavail) * Number(st.bsize);
      const total = Number(st.blocks) * Number(st.bsize);
      if (!Number.isFinite(free)) return null;
      const floor = floorBytes ?? (total > 0 ? defaultDiskFloorBytes(total) : GIB);
      return { path, dev: devOf(probe), free, total, floor };
    } catch { return null; } // unreadable: never block work on it
  };
  const jobFs = jobPath ? read(jobPath) : null;
  let job = null;
  if (jobFs) {
    // Only the default is fitted to a small disk; a configured size is what the operator's jobs need.
    const fitted = jobFs.total > 0
      ? Math.min(DEFAULT_JOB_RESERVE_BYTES, jobFs.total * 0.1, Math.max(0, jobFs.total * MAX_REQUIRED_SHARE - jobFs.floor))
      : DEFAULT_JOB_RESERVE_BYTES;
    job = { dev: jobFs.dev, expectedBytes: Math.round(jobReserveBytes ?? fitted) };
  }
  if (floorBytes === 0) return { ok: true, job };
  const seen = new Set();
  for (const fs of [jobFs, ...paths.filter((p) => p && p !== jobPath).map(read)]) {
    if (!fs || seen.has(fs.dev)) continue;
    seen.add(fs.dev);
    const reserved = reservations.filter((r) => r.dev === fs.dev).reduce((n, r) => n + Math.max(0, r.expectedBytes - r.usedBytes), 0);
    const expected = job && fs.dev === job.dev ? job.expectedBytes : 0;
    if (fs.free < fs.floor + reserved + expected) return { ok: false, job, path: fs.path, free: fs.free, floor: fs.floor, reserved, expected };
  }
  return { ok: true, job };
}

/** Live reservations of every worker on this host. Files of dead workers are removed. */
export function readReservations(dir, { liveness = incarnationLiveness } = {}) {
  let names;
  try { names = readdirSync(dir); } catch { return []; }
  const out = [];
  for (const name of names) {
    if (!name.endsWith('.json')) continue;
    const file = join(dir, name);
    try {
      const r = JSON.parse(readFileSync(file, 'utf8'));
      if (r.host !== hostname()) continue; // a shared state home: that pid means nothing here
      if (liveness(r) === 'dead') { rmSync(file, { force: true }); continue; }
      if (Number.isFinite(r.expectedBytes) && Number.isFinite(r.usedBytes)) out.push(r);
    } catch { /* released meanwhile, or damaged */ }
  }
  return out;
}

// Neither child is unref'ed: when a tool closes its output before it exits, the event loop could end
// with the promise pending. `release()` aborts a running measurement, so none outlives its job.

/** Bytes the directories use on their own filesystem (`du`), or null when unknown. */
export function measureDirs(dirs, { signal } = {}) {
  return new Promise((resolve) => {
    if (!dirs.length || process.platform === 'win32') { resolve(null); return; }
    let out = '';
    const child = spawn('du', ['-skx', '--', ...dirs], { stdio: ['ignore', 'pipe', 'ignore'], signal });
    child.on('error', () => resolve(null));
    child.stdout.on('data', (d) => { out += d; });
    // A busy workspace makes `du` exit 1 (files vanish under it); its totals are still good.
    child.on('close', () => {
      const sizes = out.split('\n').map((l) => /^(\d+)\s/.exec(l)).filter(Boolean).map((m) => Number(m[1]) * 1024);
      resolve(sizes.length ? sizes.reduce((a, b) => a + b, 0) : null);
    });
  });
}

/**
 * Bytes a container wrote to its writable layer (on the engine's data root), or null when unknown.
 * `daemonEnv` = the launch's daemon selection: profile or setup env can pick another daemon.
 * @param {{ daemonEnv?: Record<string, string> | null, signal?: AbortSignal }} [opts]
 */
export function measureContainer(engine, name, { daemonEnv = null, signal } = {}) {
  return new Promise((resolve) => {
    // The engine walks the layer to size it, which can take a while.
    execFile(engine, ['container', 'inspect', '--size', '--format', '{{.SizeRw}}', name], { encoding: 'utf8', timeout: 120_000, env: containerCommandEnv(daemonEnv), signal }, (err, stdout) => {
      const size = String(stdout ?? '').trim();
      resolve(!err && /^\d+$/.test(size) ? Number(size) : null);
    });
  });
}

/**
 * The checks of one worker process.
 * @param {Record<string, any>} opts `dir` = shared reservation directory; `paths()` / `jobPath()` are
 *   read on every check; a null `jobPath()` = unknown, not checked
 */
export function createDiskAdmission({ dir, paths, jobPath, floorBytes = null, jobReserveBytes = null, logger = console, pid = process.pid, pidStart = pidStartToken(pid), liveness = incarnationLiveness, statfs = statfsSync, devOf = deviceOf, measure = measureDirs, measureLayer = measureContainer, usageIntervalMs = DISK_USAGE_INTERVAL_MS }) {
  let warned = false;
  const warnOnce = (msg) => { if (!warned) { warned = true; logger.warn?.(msg); } };
  const check = (path = jobPath()) => evaluateDisk({
    paths: paths(), jobPath: path, floorBytes, jobReserveBytes, statfs, devOf,
    reservations: floorBytes === 0 ? [] : readReservations(dir, { liveness }),
  });

  // Only what sits on the reserved filesystem fills the reservation.
  const usedOn = async (dev, runDirs, container, signal) => {
    const dirs = runDirs().filter((d) => { try { return devOf(d) === dev; } catch { return false; } });
    const target = container();
    const [inDirs, inLayer] = await Promise.all([measure(dirs, { signal }), target ? measureLayer(target.engine, target.name, { daemonEnv: target.daemonEnv, signal }) : null]);
    if (target && inLayer == null) return null; // keep the last figure
    return inDirs == null && inLayer == null ? null : (inDirs ?? 0) + (inLayer ?? 0);
  };

  const publish = (job, runDirs, container) => {
    const file = join(dir, `${pid}-${randomBytes(6).toString('hex')}.json`);
    const record = { pid, pidStart, host: hostname(), dev: job.dev, expectedBytes: job.expectedBytes, usedBytes: 0 };
    const write = () => {
      const tmp = `${file}.tmp`;
      writeFileSync(tmp, JSON.stringify(record), { mode: 0o600 });
      renameSync(tmp, file);
    };
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    write();
    const stop = new AbortController();
    let measuring = false;
    const refresh = async () => {
      if (measuring || stop.signal.aborted) return;
      measuring = true;
      try {
        const used = await usedOn(job.dev, runDirs, container, stop.signal);
        // Checked in the same step as the write: a released file must not come back.
        if (used != null && !stop.signal.aborted) { record.usedBytes = used; write(); }
      } catch { /* keep the last figure */ } finally { measuring = false; }
    };
    const timer = setInterval(refresh, usageIntervalMs);
    timer.unref?.();
    return {
      refresh,
      release() {
        if (stop.signal.aborted) return;
        stop.abort();
        clearInterval(timer);
        try { rmSync(file, { force: true }); } catch { /* ignored once this process exits */ }
      },
    };
  };

  return {
    check,
    /**
     * @param {{ jobPath?: string | null, runDirs?: () => string[], container?: () => ({ engine: string, name: string, daemonEnv?: Record<string, string> } | null), signal?: AbortSignal }} [opts]
     * Check again and reserve in one step. `ok: false` = the job does not fit (nothing reserved);
     * otherwise call `release()` when the job ends. `runDirs()` lists the job's directories and
     * `container()` names its container once there is one. `jobPath` = where this job writes, when
     * that can differ from the worker's default (null = unknown, not checked).
     */
    async reserve({ jobPath: path, runDirs = () => [], container = () => null, signal } = {}) {
      const attempt = () => {
        const res = check(path);
        if (!res.ok || !res.job || res.job.expectedBytes <= 0) return { ...res, release() {}, async refresh() {} };
        try { return { ...res, ...publish(res.job, runDirs, container) }; } catch (err) {
          warnOnce(`could not record a disk reservation in ${dir}: ${err?.message || err}; other workers will not count this worker's jobs`);
          return { ...res, release() {}, async refresh() {} };
        }
      };
      let result = null;
      try {
        await withHostLock(join(dir, '.lock'), () => { result = attempt(); }, { signal, timeoutMs: 20_000, staleMs: 10_000, pollMs: 25 });
      } catch (err) {
        if (!result && !signal?.aborted) warnOnce(`disk reservation lock unavailable: ${err?.message || err}; checking without it`);
      }
      return result ?? attempt();
    },
  };
}

/**
 * Pauses leasing while a new job does not fit; re-checks every `recheckMs` and resumes.
 * `setPaused(on)` toggles leasing, `onChange()` republishes the status.
 * @param {Record<string, any>} opts
 */
export function createDiskGate({ check, setPaused, onChange = () => {}, logger = console, recheckMs = DISK_RECHECK_MS, setTimer = setTimeout, clearTimer = clearTimeout, now = Date.now }) {
  let paused = null; // { reason, sinceMs }
  let timer = null;
  let stopped = false;

  const recheck = () => {
    if (stopped) return true;
    let res;
    try { res = check(); } catch { res = { ok: true }; }
    if (timer) { clearTimer(timer); timer = null; }
    const was = paused;
    if (res.ok) {
      paused = null;
      if (was) {
        setPaused(false);
        logger.info?.('disk space is back: taking work again');
        onChange();
      }
      return true;
    }
    paused = { reason: describeDiskShortage(res), sinceMs: was ? was.sinceMs : now() };
    if (!was) {
      setPaused(true);
      logger.warn?.(`paused for disk: ${paused.reason}; not taking work, re-checking every ${Math.round(recheckMs / 1000)}s`);
    }
    if (was?.reason !== paused.reason) onChange();
    timer = setTimer(recheck, recheckMs);
    timer?.unref?.();
    return false;
  };

  return {
    recheck,
    /** Before every poll: checks the disk, unless already paused (the timer re-checks then). */
    admit: () => (stopped ? true : paused ? false : recheck()),
    state: () => (paused ? { blocked: true, kind: 'disk', ...paused } : { blocked: false }),
    stop() { stopped = true; if (timer) clearTimer(timer); timer = null; },
  };
}
