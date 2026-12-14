// Agent run-dir reaping and cross-process worker namespaces. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { existsSync, linkSync, lstatSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { hostname } from 'node:os';
import { basename, join } from 'node:path';
import { agentRunsRoot } from '../lib/paths.mjs';
import { isPidAlive } from '../lib/process.mjs';
import { compareStartTokens, pidStartToken } from '../lib/process-identity.mjs';

// LEGACY flat reaper (pre-issue-#205). Reaps `run-*`/`res-*` directly under the
// runs ROOT — the shared-namespace design that caused the cross-worker data-loss
// incident. It is NO LONGER CALLED by the worker (which now allocates a private
// `worker-<incarnation>/` namespace and uses `reapOwnedNamespace` +
// `reclaimOrphanNamespaces`), and is retained ONLY so that (a) a mixed-version
// host with an OLD worker still running this code stays interoperable, and (b)
// the mixed-version regression test can assert this flat sweep never descends
// into a new `worker-*` namespace (it only matches the `run-`/`res-` prefixes at
// the root, so `worker-*` dirs are invisible to it). Do not reintroduce it into
// the worker cleanup path.
export function reapAgentRunDirs({ maxAgeMs = 0, liveRunDirs = new Set() } = {}) {
  let reaped = 0;
  const root = agentRunsRoot();
  try {
    if (!existsSync(root)) return { reaped };
    const now = Date.now();
    for (const name of readdirSync(root)) {
      // Only reap the throwaway dirs this worker creates under agent-runs: the
      // `run-*` job workspaces and the `res-*` structured-result dirs (see the
      // `mkdtempSync(...)` calls in workAgent). Never touch unrelated files/dirs
      // an operator may have placed under agent-runs.
      if (!name.startsWith('run-') && !name.startsWith('res-')) continue;
      const p = join(root, name);
      if (liveRunDirs.has(p)) continue;
      try {
        const st = lstatSync(p);
        if (!st.isDirectory()) continue; // lstat: a symlink is not a dir ⇒ skipped, never followed
        if (maxAgeMs > 0 && now - st.mtimeMs < maxAgeMs) continue;
        rmSync(p, { recursive: true, force: true });
        reaped++;
      } catch { /* skip */ }
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}

export const WORKER_NS_PREFIX = 'worker-';
export const OWNER_RECORD = 'owner.json';
export const RECLAIM_LOCK = '.reclaiming';
export const LIVE_MARKER_DIR = 'live';

// A fresh, unique-per-process incarnation id. NOT the reusable configured worker
// name: two processes running the same profile must land in distinct namespaces.
export function newIncarnationId() {
  return `${process.pid}-${Date.now().toString(36)}-${randomBytes(6).toString('hex')}`;
}

// Sanitise an incarnation id for safe use as a single path segment.
export function workerNamespaceDir(incarnation, root = agentRunsRoot()) {
  return join(root, `${WORKER_NS_PREFIX}${String(incarnation).replace(/[^\w.#-]/g, '_')}`);
}

export function readOwnerRecord(nsDir) {
  try {
    const rec = JSON.parse(readFileSync(join(nsDir, OWNER_RECORD), 'utf-8'));
    if (!rec || typeof rec !== 'object' || typeof rec.incarnation !== 'string') return null;
    return rec;
  } catch { return null; }
}

// Allocate (idempotently) this incarnation's namespace and publish its immutable
// ownership record ATOMICALLY *before* any reapable child dir can exist inside
// it. A concurrent reclaimer that catches the dir mid-creation sees no owner
// record and RETAINS it (never reclaims an incompletely-registered namespace).
export function allocateWorkerNamespace({ incarnation, worker = null, pid = process.pid, pidStart = null, version = null, root = agentRunsRoot() } = {}) {
  const nsDir = workerNamespaceDir(incarnation, root);
  mkdirSync(nsDir, { recursive: true });
  const ownerFile = join(nsDir, OWNER_RECORD);
  if (!existsSync(ownerFile)) {
    const owner = { schema: 1, incarnation, worker, pid, pidStart, host: hostname(), createdAt: new Date().toISOString(), version };
    const tmp = `${ownerFile}.${process.pid}.${Date.now()}.tmp`;
    writeFileSync(tmp, JSON.stringify(owner, null, 2));
    // Publish EXCLUSIVELY: linkSync is an atomic create-if-absent on POSIX and
    // Windows, so a racing allocator can never overwrite an already-published
    // owner record (the immutability guarantee). EEXIST ⇒ a peer won the race,
    // which is success — the record is immutable, so whoever wrote it is fine.
    try {
      linkSync(tmp, ownerFile);
    } catch (err) {
      if (err?.code !== 'EEXIST') { try { rmSync(tmp, { force: true }); } catch { /* */ } throw err; }
    } finally {
      try { rmSync(tmp, { force: true }); } catch { /* */ }
    }
  }
  mkdirSync(join(nsDir, LIVE_MARKER_DIR), { recursive: true });
  return { nsDir, owner: readOwnerRecord(nsDir) };
}

// Classify a recorded owner's incarnation as 'alive' | 'dead' | 'unknown'.
// PID-reuse-safe: a live PID whose start token no longer matches the record is a
// DIFFERENT process ⇒ the recorded incarnation is 'dead'. A missing pid, or a
// live pid we cannot re-fingerprint (null token on either side), is 'unknown' —
// never 'dead' — so reclamation errs toward preservation.
export function incarnationLiveness(owner, { isAlive = isPidAlive, startToken = pidStartToken } = {}) {
  if (!owner || !Number.isInteger(owner.pid) || owner.pid <= 0) return 'unknown';
  let alive;
  try { alive = isAlive(owner.pid); } catch { return 'unknown'; }
  if (!alive) return 'dead';
  if (owner.pidStart == null) return 'unknown'; // never recorded ⇒ can't disprove reuse
  let current;
  try { current = startToken(owner.pid); } catch { current = null; }
  if (current == null) return 'unknown'; // can't re-fingerprint ⇒ conservative
  const cmp = compareStartTokens(owner.pidStart, current);
  return cmp === 'same' ? 'alive' : cmp === 'different' ? 'dead' : 'unknown';
}

export function jobMarkerPath(nsDir, jobKey) {
  return join(nsDir, LIVE_MARKER_DIR, `${String(jobKey).replace(/[^\w.#-]/g, '_')}.json`);
}

// Record that a job is in-flight in this namespace (a harness may be spawned).
// Written BEFORE the harness starts so a crash mid-spawn still leaves evidence
// that a harness could be orphaned (an empty `harnessPids` ⇒ retain conservatively).
export function writeJobMarker(nsDir, { jobKey, workerPid = process.pid, incarnation = null }) {
  try {
    mkdirSync(join(nsDir, LIVE_MARKER_DIR), { recursive: true });
    const p = jobMarkerPath(nsDir, jobKey);
    writeFileSync(p, JSON.stringify({ jobKey: String(jobKey), workerPid, incarnation, harnessPids: [], startedAt: new Date().toISOString() }));
    return p;
  } catch { return null; }
}

// Append the spawned harness's PID (its process-group leader) to the in-flight
// job marker, so orphan reclamation can probe whether it survived the worker.
export function recordHarnessPid(nsDir, jobKey, pid) {
  if (!nsDir || !Number.isInteger(pid) || pid <= 0) return;
  try {
    const p = jobMarkerPath(nsDir, jobKey);
    const rec = JSON.parse(readFileSync(p, 'utf-8'));
    if (!Array.isArray(rec.harnessPids)) rec.harnessPids = [];
    if (!rec.harnessPids.includes(pid)) {
      rec.harnessPids.push(pid);
      const tmp = `${p}.${process.pid}.tmp`;
      writeFileSync(tmp, JSON.stringify(rec));
      renameSync(tmp, p);
    }
  } catch { /* best effort */ }
}

// Drop a PID that has exited (e.g. a finished JS deps installer, #507), so a later spawn
// is not hidden behind a dead PID: an empty list means conservative retention.
export function unrecordHarnessPid(nsDir, jobKey, pid) {
  if (!nsDir || !Number.isInteger(pid) || pid <= 0) return;
  try {
    const p = jobMarkerPath(nsDir, jobKey);
    const rec = JSON.parse(readFileSync(p, 'utf-8'));
    if (!Array.isArray(rec.harnessPids) || !rec.harnessPids.includes(pid)) return;
    rec.harnessPids = rec.harnessPids.filter((x) => x !== pid);
    const tmp = `${p}.${process.pid}.tmp`;
    writeFileSync(tmp, JSON.stringify(rec));
    renameSync(tmp, p);
  } catch { /* best effort */ }
}

export function removeJobMarker(nsDir, jobKey) {
  try { rmSync(jobMarkerPath(nsDir, jobKey), { force: true }); } catch { /* best effort */ }
}

export function readJobMarkers(nsDir) {
  let names;
  try { names = readdirSync(join(nsDir, LIVE_MARKER_DIR)); }
  catch (err) {
    // ENOENT ⇒ the live/ dir never existed: genuinely no in-flight markers.
    // Any other error (EACCES, transient FS) means marker liveness is UNKNOWN,
    // so return a synthetic malformed marker to force a conservative retain
    // (never reclaim a namespace whose harness state we couldn't determine).
    if (err && err.code === 'ENOENT') return [];
    return [{ jobKey: '(unreadable)', harnessPids: [], malformed: true }];
  }
  const out = [];
  for (const n of names) {
    if (!n.endsWith('.json')) continue;
    try { out.push(JSON.parse(readFileSync(join(nsDir, LIVE_MARKER_DIR, n), 'utf-8'))); }
    catch { out.push({ jobKey: n, harnessPids: [], malformed: true }); }
  }
  return out;
}

// Does a (presumed-dead-owner) namespace still have a possibly-live harness? An
// in-flight marker that is malformed or records no harness pid (a registration
// race — the job started but the harness pid was not yet recorded) is treated as
// possibly-live (conservative). Otherwise probe each recorded pid.
export function namespaceHasLiveHarness(nsDir, { isAlive = isPidAlive } = {}) {
  for (const m of readJobMarkers(nsDir)) {
    const pids = Array.isArray(m.harnessPids) ? m.harnessPids : [];
    if (m.malformed || pids.length === 0) return true;
    for (const pid of pids) { try { if (isAlive(pid)) return true; } catch { return true; } }
  }
  return false;
}

// Shared eligibility used by BOTH the startup and periodic owner-scoped sweeps
// (so they can never drift): reap the `run-*`/`res-*` children of `dir` that are
// (a) not in `liveRunDirs`, (b) older than `maxAgeMs`, (c) a real directory (an
// lstat rejects a symlink — never followed). `onReap(path)` fires per removal for
// evidence logging. Confined to `dir`; unrelated entries (owner.json, live/,
// .reclaiming, operator files) are ignored.
export function reapChildRunDirs(dir, { maxAgeMs = 0, liveRunDirs = new Set(), now = Date.now(), onReap } = {}) {
  let reaped = 0;
  try {
    if (!existsSync(dir)) return { reaped };
    for (const name of readdirSync(dir)) {
      if (!name.startsWith('run-') && !name.startsWith('res-')) continue;
      const p = join(dir, name);
      if (liveRunDirs.has(p)) continue;
      try {
        const st = lstatSync(p);
        if (!st.isDirectory()) continue;
        if (maxAgeMs > 0 && now - st.mtimeMs < maxAgeMs) continue;
        rmSync(p, { recursive: true, force: true });
        reaped++;
        if (onReap) { try { onReap(p); } catch { /* */ } }
      } catch { /* skip */ }
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}

// OWNER-SCOPED ordinary cleanup: reap aged, not-in-flight job/result dirs inside THIS
// worker's own namespace only. Safe by construction — no sibling shares this
// namespace, and `liveRunDirs` authoritatively excludes in-flight dirs.
export function reapOwnedNamespace(nsDir, { maxAgeMs = 0, liveRunDirs = new Set(), now = Date.now(), logger, incarnation } = {}) {
  return reapChildRunDirs(nsDir, {
    maxAgeMs,
    liveRunDirs,
    now,
    onReap: (p) => { if (logger) logger.info(`[reaper] ${new Date(now).toISOString()} incarnation=${incarnation ?? '?'} removed own aged, not-in-flight ${basename(p)} (owner-scoped)`); },
  });
}
