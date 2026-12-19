// Worker run-dir namespaces: allocation, job markers, owner-scoped reaping and orphan reclamation (issues #205, #482). Moved from c8ctl-plugin.js.

import { execFileSync } from 'node:child_process';
import { chmodSync, closeSync, existsSync, fsyncSync, openSync, writeSync, linkSync, lstatSync, mkdirSync, readFileSync, readdirSync, readlinkSync, realpathSync, renameSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import { hostname } from 'node:os';
import { basename, dirname, join, resolve as resolvePath, sep } from 'node:path';
import { agentRunsRoot, getLogger } from './paths.mjs';
import { isPidAlive } from './process.mjs';
import { killProcessesUnder } from './orphan-reaper.mjs';
import { compareStartTokens, pidStartToken } from './process-identity.mjs';
export { compareStartTokens, pidStartToken } from './process-identity.mjs';

export const WORKER_NS_PREFIX = 'worker-';
export const OWNER_RECORD = 'owner.json';
export const RECLAIM_LOCK = '.reclaiming';
// #482: durable recovery deadline. Written (mtime = now) when a run dir is preserved
// for stranded-commit recovery; the orphan reclaimer retains the namespace until
// this marker is older than minAgeMs, independent of the stable name-encoded age.
export const RECOVERY_HOLD = '.recovery-hold';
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
/**
 * @param {Record<string, any>} [opts]
 */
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
export function writeJobMarker(nsDir, { jobKey, workerPid = process.pid, incarnation = null, owner = null }) {
  try {
    mkdirSync(join(nsDir, LIVE_MARKER_DIR), { recursive: true });
    const p = jobMarkerPath(nsDir, jobKey);
    // #515 review: a retry of the same job may start while an earlier activation's
    // installer is still alive; carry its recorded pids over so it stays protected.
    let harnessPids = []; let harnessStarts;
    try {
      const prev = JSON.parse(readFileSync(p, 'utf-8'));
      if (Array.isArray(prev.harnessPids)) harnessPids = prev.harnessPids.filter((x) => Number.isInteger(x) && x > 0);
      if (harnessPids.length && prev.harnessStarts && typeof prev.harnessStarts === 'object') harnessStarts = prev.harnessStarts;
    } catch { /* no previous marker */ }
    writeFileSync(p, JSON.stringify({ jobKey: String(jobKey), workerPid, incarnation, owner, harnessPids, ...(harnessStarts ? { harnessStarts } : {}), startedAt: new Date().toISOString() }));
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
      // #482: record the harness start token so a reused pid can't pin a dead namespace.
      try {
        const tok = pidStartToken(pid);
        if (tok) rec.harnessStarts = { ...(rec.harnessStarts || {}), [pid]: tok };
      } catch { /* best effort */ }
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

// With `owner`, remove only a marker this activation wrote (#515 review): a stale
// deferred cleanup must not delete a retry's marker. Without it, remove unconditionally.
// An owned removal also keeps the marker while any recorded pid (e.g. an earlier
// activation's carried-over installer) is still alive, pruning only the dead ones.
export function removeJobMarker(nsDir, jobKey, { owner = null, isAlive = isPidAlive } = {}) {
  try {
    const p = jobMarkerPath(nsDir, jobKey);
    if (owner != null) {
      let rec;
      try { rec = JSON.parse(readFileSync(p, 'utf-8')); } catch { return; }
      if (rec?.owner !== owner) return;
      const pids = Array.isArray(rec.harnessPids) ? rec.harnessPids : [];
      const live = pids.filter((pid) => { try { return isAlive(pid); } catch { return true; } });
      if (live.length) {
        rec.harnessPids = live;
        if (rec.harnessStarts) rec.harnessStarts = Object.fromEntries(Object.entries(rec.harnessStarts).filter(([k]) => live.includes(Number(k))));
        const tmp = `${p}.${process.pid}.tmp`;
        writeFileSync(tmp, JSON.stringify(rec));
        renameSync(tmp, p);
        return;
      }
    }
    rmSync(p, { force: true });
  } catch { /* best effort */ }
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
//
// Issue #482: a marker with NO harness pid that is older than `minAgeMs` (the
// worker died between writing the marker and recording the spawn) no longer pins
// the namespace forever, and an alive pid whose recorded start token differs from
// the current one is a REUSED pid (common after a reboot) ⇒ not our harness.
// A marker whose recorded pids are all dead/reused also needs `dirInUse` === false.
// An aged-out empty marker is only expired with INDEPENDENT proof that no
// process still runs inside the namespace (`dirInUse` === false): a worker
// killed between spawn() and PID registration leaves a detached harness that
// the marker cannot name. An unknown answer (probe failed) keeps it pinned.
export function namespaceHasLiveHarness(nsDir, { isAlive = isPidAlive, startToken = pidStartToken, now = Date.now(), minAgeMs = 0, dirInUse = processCwdInsideDir } = {}) {
  let inUse;
  const probeDir = () => { if (inUse === undefined) { try { inUse = dirInUse(nsDir); } catch { inUse = null; } } return inUse; };
  for (const m of readJobMarkers(nsDir)) {
    const pids = Array.isArray(m.harnessPids) ? m.harnessPids : [];
    if (m.malformed) return true;
    if (pids.length === 0) {
      const started = Date.parse(m.startedAt || '');
      if (minAgeMs > 0 && Number.isFinite(started) && now - started >= minAgeMs && probeDir() === false) continue;
      return true;
    }
    for (const pid of pids) {
      let alive;
      try { alive = isAlive(pid); } catch { return true; }
      if (!alive) continue;
      const recorded = m.harnessStarts && m.harnessStarts[pid];
      if (recorded != null) {
        let cur = null;
        try { cur = startToken(pid); } catch { cur = null; }
        if (compareStartTokens(recorded, cur) === 'different') continue;
      }
      return true;
    }
    // #515 review: every recorded pid is dead or reused, but a worker killed between
    // spawning a later child (e.g. a retry's) and recording it leaves a live process
    // the marker cannot name. Expire only with proof nothing runs inside; unknown ⇒ live.
    if (probeDir() !== false) return true;
  }
  return false;
}

// Does any process have its cwd inside `dir`? true/false, or null when it can't
// be determined (callers must then treat the dir as in use).
// A cwd we cannot read (EACCES/EPERM — e.g. a non-dumpable child of our own uid)
// is UNKNOWN, not "outside": an unreadable process of our uid makes the answer
// null. A vanished process (ENOENT/ESRCH) is skipped; another uid's unreadable
// process is skipped (it cannot run in our 0700 agent-runs tree).
export function processCwdInsideDir(dir, opts = {}) {
  return cwdSnapshotHasDir(snapshotProcessCwds(opts), dir);
}

// One enumeration of every process cwd: { cwds: string[], complete: boolean } or
// null when enumeration failed. `complete` false means a match still proves
// "in use" but its absence proves nothing. Issue #482: the reclaim sweep takes
// ONE snapshot per sweep (`reclaimOrphanNamespaces`) so the host-wide probe (a
// synchronous `lsof` on macOS) runs at most once per sweep, not per namespace.
export function snapshotProcessCwds({ readCwd = (pid) => readlinkSync(`/proc/${pid}/cwd`), ownerUid = (pid) => statSync(`/proc/${pid}`).uid, myUid = typeof process.getuid === 'function' ? process.getuid() : null, listPids = () => readdirSync('/proc'), runLsof = () => execFileSync('lsof', ['-a', '-d', 'cwd', '-Fn', '-w'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 10000, maxBuffer: 64 * 1024 * 1024 }), platform = process.platform } = {}) {
  if (platform === 'linux') {
    let ents;
    try { ents = listPids(); } catch { return null; }
    let unknown = false;
    const cwds = [];
    for (const e of ents) {
      if (!/^\d+$/.test(e)) continue;
      try { cwds.push(readCwd(e)); } catch (err) {
        if (err?.code === 'ENOENT' || err?.code === 'ESRCH') continue;
        let uid;
        try { uid = ownerUid(e); } catch (e2) { if (e2?.code === 'ENOENT' || e2?.code === 'ESRCH') continue; unknown = true; continue; }
        if (myUid == null || uid === myUid) unknown = true;
      }
    }
    return { cwds, complete: !unknown };
  }
  if (platform === 'darwin') {
    // lsof exits 1 when it cannot inspect some (other-uid) processes; that output
    // is complete for what we can see. A timeout/kill/maxBuffer overflow truncates it.
    let out;
    let partial = false;
    try { out = runLsof(); }
    catch (err) {
      if (typeof err?.stdout !== 'string' || err.stdout.length === 0) return null;
      out = err.stdout;
      partial = err.signal != null || err.code === 'ETIMEDOUT' || err.code === 'ENOBUFS' || err.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || err.status !== 1;
    }
    const cwds = [];
    for (const line of out.split('\n')) if (line.startsWith('n')) cwds.push(line.slice(1));
    return { cwds, complete: !partial };
  }
  return null;
}

// true/false/null (unknown) for "does any process in `snap` have its cwd inside `dir`".
export function cwdSnapshotHasDir(snap, dir) {
  let real;
  try { real = realpathSync(dir); } catch { return null; }
  if (!snap) return null;
  for (const cwd of snap.cwds) if (cwd === real || cwd.startsWith(real + sep)) return true;
  return snap.complete ? false : null;
}

// Issue #482: parse a namespace dir name `worker-<pid>-<base36 ms>-<hex>` (see
// `newIncarnationId`). Returns { pid, createdMs } or null.
export function parseNamespaceName(name) {
  const m = /^worker-(\d+)-([0-9a-z]+)-[0-9a-f]+$/.exec(String(name));
  if (!m) return null;
  const pid = Number(m[1]);
  const createdMs = parseInt(m[2], 36);
  if (!Number.isInteger(pid) || pid <= 0 || !Number.isFinite(createdMs) || createdMs <= 0) return null;
  return { pid, createdMs };
}

// Parse POSIX `ps -o etime` elapsed time `[[dd-]hh:]mm:ss` to seconds. Null if malformed.
export function parsePsEtime(text) {
  const m = /^(?:(?:(\d+)-)?(\d{1,2}):)?(\d{1,2}):(\d{2})$/.exec(String(text ?? '').trim());
  if (!m) return null;
  const [, d, h, mi, se] = m;
  if (d != null && h == null) return null;
  return (Number(d || 0) * 86400) + (Number(h || 0) * 3600) + Number(mi) * 60 + Number(se);
}

// Wall-clock start time (ms) of `pid`, via POSIX `ps -o etime=` (stock macOS has
// no `etimes`). Null if unknown.
export function pidStartEpochMs(pid, now = Date.now()) {
  try {
    const out = execFileSync('ps', ['-o', 'etime=', '-p', String(pid)], { encoding: 'utf-8', timeout: 5_000, env: { ...process.env, LC_ALL: 'C' } }).trim();
    const secs = parsePsEtime(out);
    if (secs != null) return now - secs * 1000;
  } catch { /* */ }
  return null;
}

// Liveness of an OWNERLESS namespace (its owner.json was lost, e.g. to a partial
// pre-#482 reclamation) from the pid + creation time encoded in its name: 'dead'
// when the pid is gone or a process with that pid started well AFTER the
// namespace was created (pid reuse); otherwise 'unknown' (retain).
export function ownerlessNamespaceLiveness(parsed, { isAlive = isPidAlive, startMs = pidStartEpochMs, slackMs = 120_000 } = {}) {
  if (!parsed) return 'unknown';
  let alive;
  try { alive = isAlive(parsed.pid); } catch { return 'unknown'; }
  if (!alive) return 'dead';
  let st = null;
  try { st = startMs(parsed.pid); } catch { st = null; }
  if (st != null && Number.isFinite(st) && st > parsed.createdMs + slackMs) return 'dead';
  return 'unknown';
}

// Issue #482: remove a reclaimed namespace children-first, then owner.json, then
// the dir itself, so a partial failure leaves a namespace that still carries its
// owner record (and is therefore reclaimable on the next sweep).
export function removeNamespaceOwnerLast(nsDir, { root, removeTree = forceRemoveTree } = {}) {
  let names = [];
  try { names = readdirSync(nsDir); } catch (err) { if (err?.code !== 'ENOENT') throw err; return; }
  let firstErr = null;
  for (const n of names) {
    if (n === OWNER_RECORD || n === RECLAIM_LOCK || n.startsWith(`${RECLAIM_LOCK}.stale-`)) continue;
    const child = join(nsDir, n);
    // A partial removal refreshes the surviving child's mtime; restore it so the
    // workspace-age gate (youngestWorkspaceAgeMs) does not restart the reclaim delay.
    let st = null;
    try { st = lstatSync(child); } catch { st = null; }
    try { removeTree(child, { root }); } catch (err) {
      firstErr = firstErr || err;
      if (st && !st.isSymbolicLink()) { try { utimesSync(child, st.atime, st.mtime); } catch { /* best effort */ } }
    }
  }
  if (firstErr) throw firstErr;
  rmSync(join(nsDir, OWNER_RECORD), { force: true });
  forceRemoveTree(nsDir, { root });
}

// Shared eligibility used by BOTH the startup and periodic owner-scoped sweeps
// (so they can never drift): reap the `run-*`/`res-*` children of `dir` that are
// (a) not in `liveRunDirs`, (b) older than `maxAgeMs`, (c) a real directory (an
// lstat rejects a symlink — never followed). `onReap(path)` fires per removal for
// evidence logging. Confined to `dir`; unrelated entries (owner.json, live/,
// .reclaiming, operator files) are ignored.
// Issue #482: remove a tree even when it holds non-writable directories (Go's
// 0555 module cache, other tools' read-only dirs). rmSync throws EACCES/EPERM
// part-way; on that error walk the tree (lstat — symlinks are never followed),
// `chmod u+w` (+x) every directory that stays under `root`, and retry. Throws
// the final error so callers can log it instead of swallowing it.
// Before ANY removal, every ancestor between the trusted anchor (`trust`, default
// the agent-runs root when `path` is under it, else `path`'s parent) and `path`
// must be a real directory: a harness that swaps e.g. `.git` for a symlink must
// not redirect removal/chmod into an external tree (lexical containment alone
// cannot see that). `path` itself may be a symlink (rm unlinks it, never follows).
export function assertNoSymlinkAncestors(path, trust = null) {
  const target = resolvePath(path);
  let anchor = trust ? resolvePath(trust) : null;
  if (!anchor) {
    let runs = null;
    try { runs = resolvePath(agentRunsRoot()); } catch { runs = null; }
    anchor = runs && target.startsWith(runs + sep) ? runs : dirname(target);
  }
  if (target !== anchor && !target.startsWith(anchor.endsWith(sep) ? anchor : anchor + sep)) {
    const e = new Error(`refusing to remove ${target}: outside trusted root ${anchor}`); e.code = 'ESYMLINKESCAPE'; throw e;
  }
  const rel = target.slice(anchor.length).split(sep).filter(Boolean);
  let cur = anchor;
  for (let i = 0; i < rel.length - 1; i++) {
    cur = join(cur, rel[i]);
    let st;
    try { st = lstatSync(cur); } catch (err) { if (err?.code === 'ENOENT') return; throw err; }
    if (st.isSymbolicLink() || !st.isDirectory()) {
      const e = new Error(`refusing to remove ${target}: ancestor ${cur} is not a real directory`); e.code = 'ESYMLINKESCAPE'; throw e;
    }
  }
}

export function forceRemoveTree(path, { root = null, trust = null, rm = rmSync } = {}) {
  assertNoSymlinkAncestors(path, trust);
  try { rm(path, { recursive: true, force: true }); return; } catch (err) {
    if (!err || (err.code !== 'EACCES' && err.code !== 'EPERM' && err.code !== 'ENOTEMPTY')) throw err;
  }
  const base = resolvePath(root || path);
  assertNoSymlinkAncestors(path, trust);
  let realBase;
  try { realBase = realpathSync(base); } catch { realBase = base; }
  const inside = (p) => { const r = resolvePath(p); return r === base || r.startsWith(base.endsWith(sep) ? base : base + sep); };
  const stack = [path];
  while (stack.length) {
    const d = stack.pop();
    if (!inside(d)) continue;
    let st;
    try { st = lstatSync(d); } catch { continue; }
    if (!st.isDirectory()) continue;
    try { const rd = realpathSync(d); if (rd !== realBase && !rd.startsWith(realBase + sep)) continue; } catch { continue; }
    try { chmodSync(d, (st.mode & 0o7777) | 0o700); } catch { /* best effort */ }
    let names = [];
    try { names = readdirSync(d); } catch { continue; }
    for (const n of names) stack.push(join(d, n));
  }
  rm(path, { recursive: true, force: true });
}

// forceRemoveTree that logs (warn) instead of throwing. Returns true on success.
// `killOrphans` (issue #407): first kill processes still running with a cwd inside it.
// Kill the separate-session orphans under a run dir WITHOUT deleting it, but only
// when the dir is contained: never follow a replaced `.git`/ancestor symlink, nor
// a symlink AT the target, into an external tree whose processes are not ours to
// kill (review of #407 / #393). Shared by removeRunTree and the non-deleting sweeps.
export function killContainedOrphans(path, { logger = null, what = 'run dir', includeCommand = false } = {}) {
  const log = logger || (typeof getLogger === 'function' ? getLogger() : console);
  let safe = false;
  try { assertNoSymlinkAncestors(path); safe = !lstatSync(path).isSymbolicLink(); } catch { safe = false; }
  if (!safe) return [];
  try { return killProcessesUnder(path, { logger: log, what, includeCommand }); } catch { return []; }
}

export function removeRunTree(path, { root = null, logger = null, what = 'run dir', killOrphans = false } = {}) {
  if (killOrphans) killContainedOrphans(path, { logger, what });
  try { forceRemoveTree(path, { root }); return true; } catch (err) {
    const log = logger || (typeof getLogger === 'function' ? getLogger() : console);
    try { log.warn?.(`[cleanup] could not remove ${what} ${path}: ${err?.code || ''} ${err?.message || err}`); } catch { /* */ }
    return false;
  }
}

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
        forceRemoveTree(p, { root: dir });
        reaped++;
        if (onReap) { try { onReap(p); } catch { /* */ } }
      } catch (err) {
        try { (typeof getLogger === 'function' ? getLogger() : console).warn?.(`[reaper] could not remove ${p}: ${err?.code || ''} ${err?.message || err}`); } catch { /* */ }
      }
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}

// OWNER-SCOPED ordinary cleanup: reap aged, not-in-flight job/result dirs inside THIS
// worker's own namespace only. Safe by construction — no sibling shares this
// namespace, and `liveRunDirs` authoritatively excludes in-flight dirs.
/**
 * @param {any} nsDir
 * @param {Record<string, any>} [opts1]
 */
export function reapOwnedNamespace(nsDir, { maxAgeMs = 0, liveRunDirs = new Set(), now = Date.now(), logger, incarnation } = {}) {
  return reapChildRunDirs(nsDir, {
    maxAgeMs,
    liveRunDirs,
    now,
    onReap: (p) => { if (logger) logger.info(`[reaper] ${new Date(now).toISOString()} incarnation=${incarnation ?? '?'} removed own aged, not-in-flight ${basename(p)} (owner-scoped)`); },
  });
}

// ORPHAN RECLAMATION (cross-process-safe). Sweep sibling `worker-*` namespaces
// and reclaim ONLY those whose owner incarnation is provably dead and which have
// no surviving harness, under an exclusive per-namespace lock with a final
// recheck. Everything uncertain — a missing/malformed owner record, a live or
// unknown owner, a possibly-live harness, a lock held by another reclaimer, a
// namespace younger than `minAgeMs`, a symlink, or a path escaping `root` — is
// RETAINED with a diagnostic. Legacy flat `run-*`/`res-*` (no `worker-` prefix)
// are never considered. Injectable probes (`liveness`, `harnessAlive`, `now`)
// make every branch deterministically testable.
// Age (ms) of the youngest workspace/result dir directly under a namespace, by its
// own mtime; bookkeeping entries are ignored. null when there is none. An unstat-able
// entry counts as age 0 (fail closed: retain).
export function youngestWorkspaceAgeMs(nsDir, now = Date.now()) {
  let entries;
  try { entries = readdirSync(nsDir); } catch { return 0; }
  let youngest = null;
  for (const e of entries) {
    if (e === OWNER_RECORD || e === RECLAIM_LOCK || e.startsWith(`${RECLAIM_LOCK}.stale-`) || e === RECOVERY_HOLD || e === LIVE_MARKER_DIR) continue; // live markers: namespaceHasLiveHarness
    let a;
    try { a = Math.max(0, now - lstatSync(join(nsDir, e)).mtimeMs); } catch { a = 0; }
    if (youngest === null || a < youngest) youngest = a;
  }
  return youngest;
}

const RECLAIM_LOCK_HOLDER = 'holder.json';
const TAKEOVER_CURSOR = 'cursor.json';
export const TAKEOVER_MAX_HOPS = 32;

// Write `data` to `target` atomically: a temp file in the same directory is written,
// fsynced and then published with link() (exclusive: EEXIST when `target` exists) or
// rename() (replace). Readers never see an empty or partial file; a crash before the
// publish leaves only a `*.tmp` sibling, which no reader looks at.
function atomicPublish(target, data, { exclusive }) {
  const tmp = `${target}.${randomBytes(4).toString('hex')}.tmp`;
  let fd;
  try {
    fd = openSync(tmp, 'wx', 0o600);
    // writeSync may write only part of the buffer without throwing: loop until the
    // whole record is on disk, so a truncated record is never published.
    const buf = Buffer.from(data);
    for (let off = 0; off < buf.length;) {
      const n = writeSync(fd, buf, off, buf.length - off);
      if (!(n > 0)) throw new Error(`short write publishing ${target}`);
      off += n;
    }
    fsyncSync(fd);
    closeSync(fd); fd = undefined;
    if (exclusive) linkSync(tmp, target); else renameSync(tmp, target);
  } finally {
    if (fd !== undefined) { try { closeSync(fd); } catch { /* */ } }
    try { rmSync(tmp, { force: true }); } catch { /* */ }
  }
}

// #482: acquire the `.reclaiming` lock and record its holder (pid + start token).
// A lock left by a reclaimer that died mid-removal is broken only when the holder
// is PROVEN dead (pid gone, or pid reused: start tokens of the same scheme differ,
// see compareStartTokens) and the lock is older than minAgeMs; a live or uncertain
// holder (unreadable record, no/incomparable token) is preserved. A stale lock is
// taken over IN PLACE — the lock dir is never vacated, so no third sweep can mkdir
// it meanwhile — and the takeover is serialized by an exclusive `takeover-<id>`
// file keyed on the dead holder's identity: of all sweeps that judged the same
// holder dead, exactly one creates it; the winner then rewrites holder.json.
export function acquireReclaimLock(nsDir, { now = Date.now(), minAgeMs = 0, isAlive = isPidAlive, startToken = pidStartToken, logger = getLogger() } = {}) {
  const lock = join(nsDir, RECLAIM_LOCK);
  const holderPath = join(lock, RECLAIM_LOCK_HOLDER);
  const me = () => JSON.stringify({ pid: process.pid, start: startToken(process.pid) ?? null, at: now, nonce: randomBytes(6).toString('hex') });
  try {
    mkdirSync(lock);
    try { atomicPublish(holderPath, me(), { exclusive: false }); } catch { /* holder unknown → others treat the lock as uncertain (held) */ }
    return true;
  } catch { /* held: inspect the holder */ }
  if (minAgeMs <= 0) return false;
  let st;
  try { st = lstatSync(lock); } catch { return false; }
  if (!st.isDirectory() || now - st.mtimeMs < minAgeMs) return false;
  let raw, holder;
  try { raw = readFileSync(holderPath, 'utf8'); holder = JSON.parse(raw); } catch { return false; }
  const pid = Number(holder?.pid);
  if (!Number.isInteger(pid) || pid <= 0) return false;
  let dead = false;
  try {
    if (!isAlive(pid)) dead = true;
    else dead = compareStartTokens(holder.start ?? null, startToken(pid) ?? null) === 'different';
  } catch { return false; }
  if (!dead) return false;
  // Takeover markers form a chain and are NEVER deleted by another sweep: the first
  // is keyed on the dead holder record; when its writer is itself PROVEN dead (failed
  // or crashed before rewriting holder.json) and the marker is older than minAgeMs,
  // the next is keyed on that dead marker's identity, and so on. Every link is created
  // exclusively (`wx`), so exactly one sweep owns each link and no sweep can remove a
  // live claim (a delete-and-recreate recovery would let two sweeps both acquire).
  const baseId = createHash('sha256').update(raw).digest('hex').slice(0, 16);
  let id = baseId;
  // Each sweep walks at most TAKEOVER_MAX_HOPS links; when it runs out it records how
  // far it PROVED the chain dead in a cursor (a hint, keyed on this holder record), so
  // the next sweep resumes there and a long chain of abandoned links is still reached
  // in a bounded number of sweeps. The cursor is honoured only when its link still
  // exists (a missing link would be re-created off the real chain); death is permanent,
  // so links before it need no re-check.
  const cursorPath = join(lock, TAKEOVER_CURSOR);
  try {
    const c = JSON.parse(readFileSync(cursorPath, 'utf8'));
    if (c?.base === baseId && typeof c.id === 'string' && /^[0-9a-f]{16}$/.test(c.id) && lstatSync(join(lock, `takeover-${c.id}`)).isFile()) id = c.id;
  } catch { /* no/invalid cursor: walk from the start */ }
  let takeover;
  for (let hop = 0; ; hop++) {
    takeover = join(lock, `takeover-${id}`);
    try { atomicPublish(takeover, me(), { exclusive: true }); break; } catch { /* link exists (or write failed): is its writer dead? */ }
    // The cap is checked only AFTER the create at `id` failed, so the cursor always
    // names an EXISTING link (a chain of exactly N*MAX links is still claimed).
    if (hop >= TAKEOVER_MAX_HOPS) {
      try { atomicPublish(cursorPath, JSON.stringify({ base: baseId, id }), { exclusive: false }); } catch { /* best effort */ }
      // Publishing refreshes the lock dir's mtime; restore it so the age gate above
      // does not postpone the next sweep's resume.
      try { utimesSync(lock, st.atime, st.mtime); } catch { /* best effort */ }
      return false;
    }
    let tk, tst, traw;
    try { tst = lstatSync(takeover); traw = readFileSync(takeover, 'utf8'); } catch { return false; }
    if (!tst.isFile() || now - tst.mtimeMs < minAgeMs) return false;
    try { tk = JSON.parse(traw); } catch { tk = undefined; }
    if (!tk || typeof tk !== 'object') {
      // Markers are published atomically, so an empty/partial one is a legacy or
      // corrupted write that no live sweep can still be completing: treat it as a
      // dead link and move past it (never deleted — the chain stays exclusive).
      try { logger?.warn?.(`[reclaim] unparsable takeover marker ${takeover} (${traw.length} bytes, older than ${minAgeMs}ms) treated as stale`); } catch { /* */ }
    } else {
      const tpid = Number(tk.pid);
      if (!Number.isInteger(tpid) || tpid <= 0) return false;
      let tdead = false;
      try {
        if (!isAlive(tpid)) tdead = true;
        else tdead = compareStartTokens(tk.start ?? null, startToken(tpid) ?? null) === 'different';
      } catch { return false; }
      if (!tdead) return false;
    }
    try { if (readFileSync(holderPath, 'utf8') !== raw) return false; } catch { return false; }
    id = createHash('sha256').update(`${id}\n${traw}`).digest('hex').slice(0, 16);
  }
  // Failure after claiming: drop OUR link (holder.json is unchanged, so the next
  // sweep can recreate this link; no later link can exist while we were alive).
  // Creating/removing the link refreshes the lock dir's mtime; when holder.json is
  // still the dead record, restore the pre-attempt timestamps so the age gate does
  // not postpone the next sweep for another reclaim-age window.
  const release = () => {
    try { rmSync(takeover, { force: true }); } catch { /* */ }
    try { if (readFileSync(holderPath, 'utf8') === raw) utimesSync(lock, st.atime, st.mtime); } catch { /* best effort */ }
    return false;
  };
  // We own the takeover of exactly this dead holder. Confirm the record is still it
  // (a racing sweep can only have changed it via its own takeover, which we beat).
  try { if (readFileSync(holderPath, 'utf8') !== raw) return false; } catch { return release(); }
  try { atomicPublish(holderPath, me(), { exclusive: false }); } catch { return release(); }
  try { const t = new Date(now); utimesSync(lock, t, t); } catch { /* best effort */ }
  return true;
}

/**
 * @param {Record<string, any>} [opts]
 */
export function reclaimOrphanNamespaces({
  root = agentRunsRoot(),
  selfIncarnation = null,
  now = Date.now(),
  minAgeMs = 0,
  liveness = incarnationLiveness,
  harnessAlive = isPidAlive,
  harnessStartToken = pidStartToken,
  dirInUse,
  snapshotCwds = snapshotProcessCwds,
  ownerlessLiveness = ownerlessNamespaceLiveness,
  removeTree = forceRemoveTree,
  logger,
} = {}) {
  const reclaimed = [];
  const retained = [];
  // One host-wide cwd snapshot per sweep, taken lazily (only an aged empty marker
  // needs it). Safe to share: an orphan namespace's owner is dead, so no new
  // process can start inside it during the sweep (a live one is in the snapshot).
  let sweepSnap;
  const probeDirInUse = dirInUse || ((d) => {
    if (sweepSnap === undefined) { try { sweepSnap = snapshotCwds(); } catch { sweepSnap = null; } }
    return cwdSnapshotHasDir(sweepSnap, d);
  });
  const stamp = () => new Date(now).toISOString();
  const note = (name, reason, owner) => {
    retained.push({ name, reason });
    if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} target=${name} owner=${owner?.incarnation ?? 'unknown'}(pid ${owner?.pid ?? '?'}) RETAINED — ${reason}`);
  };
  let rootReal;
  try { rootReal = realpathSync(root); } catch (err) {
    if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} RETAINED all — could not resolve runs root ${root} (${err.code || err.message})`);
    return { reclaimed, retained };
  }
  let names;
  try { names = readdirSync(root); } catch (err) {
    if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} RETAINED all — could not scan runs root ${root} (${err.code || err.message})`);
    return { reclaimed, retained };
  }
  for (const name of names) {
    if (!name.startsWith(WORKER_NS_PREFIX)) continue;
    const nsDir = join(root, name);
    let st;
    try { st = lstatSync(nsDir); } catch (err) { note(name, `could not lstat (${err.code || err.message}) — retained`, null); continue; }
    if (!st.isDirectory()) { note(name, 'not a directory (symlink?) — skipped', null); continue; }
    // Age gate on a STABLE timestamp: the name-encoded creation time when present
    // (reclamation attempts, lock mkdir/rmdir and child deletions refresh the dir
    // mtime, which would postpone a retry after a transient failure), else mtime.
    const parsedAge = parseNamespaceName(name);
    const bornMs = parsedAge ? Math.min(parsedAge.createdMs, st.mtimeMs) : st.mtimeMs;
    if (minAgeMs > 0 && now - bornMs < minAgeMs) { note(name, 'younger than min reclaim age', null); continue; }
    if (minAgeMs > 0) {
      let hold = null;
      try { hold = lstatSync(join(nsDir, RECOVERY_HOLD)); } catch { /* no hold */ }
      if (hold && now - hold.mtimeMs < minAgeMs) { note(name, 'stranded-commit recovery hold still active', null); continue; }
      // #482: each workspace keeps its OWN age-based window (--keep-runs inspection,
      // --reap-age): an old worker exiting must not take a fresh workspace with it.
      const young = youngestWorkspaceAgeMs(nsDir, now);
      if (young !== null && young < minAgeMs) { note(name, 'holds a workspace younger than min reclaim age', null); continue; }
    }
    // Containment: the resolved namespace must sit directly under the resolved root.
    let nsReal;
    try { nsReal = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path (${err.code || err.message}) — retained`, null); continue; }
    if (dirname(nsReal) !== rootReal) { note(name, 'path escapes runs root — skipped', null); continue; }
    const owner = readOwnerRecord(nsDir);
    const harnessOpts = { isAlive: harnessAlive, startToken: harnessStartToken, now, minAgeMs, dirInUse: probeDirInUse };
    const lockOpts = { ...harnessOpts, removeTree };
    if (!owner) {
      // #482: recover a namespace whose owner.json was lost (pre-fix partial
      // reclamation). Only with positive proof from the name-encoded pid/time.
      const parsed = parseNamespaceName(name);
      if (!parsed || minAgeMs <= 0) { note(name, 'missing/malformed owner record — not garbage', null); continue; }
      const pseudo = { incarnation: name.slice(WORKER_NS_PREFIX.length), pid: parsed.pid };
      if (selfIncarnation && pseudo.incarnation === String(selfIncarnation).replace(/[^\w.#-]/g, '_')) continue;
      const ostate = ownerlessLiveness(parsed);
      if (ostate !== 'dead') { note(name, `missing owner record, owner ${ostate}`, pseudo); continue; }
      if (namespaceHasLiveHarness(nsDir, harnessOpts)) { note(name, 'a spawned harness may still be alive', pseudo); continue; }
      const olock = join(nsDir, RECLAIM_LOCK);
      if (!acquireReclaimLock(nsDir, lockOpts)) { note(name, 'another reclaimer holds the lock', pseudo); continue; }
      try {
        if (readOwnerRecord(nsDir)) { note(name, 'owner record appeared under lock', pseudo); continue; }
        let r2;
        try { r2 = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path under lock (${err.code || err.message}) — retained`, pseudo); continue; }
        if (dirname(r2) !== rootReal) { note(name, 'path escaped runs root under lock', pseudo); continue; }
        try { removeNamespaceOwnerLast(nsDir, { root: nsDir, removeTree }); } catch (err) {
          note(name, `removal failed (${err?.code || err?.message || err}) — will retry next sweep`, pseudo);
          if (logger) logger.warn?.(`[reclaim] could not fully remove ${nsDir}: ${err?.code || ''} ${err?.message || err}`);
          continue;
        }
        reclaimed.push({ name, owner: pseudo });
        if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} target=${name} owner=${pseudo.incarnation}(pid ${pseudo.pid}) RECLAIMED — ownerless namespace, owner proven dead from its name`);
      } finally {
        try { if (existsSync(nsDir)) rmSync(olock, { recursive: true, force: true }); } catch { /* best effort */ }
      }
      continue;
    }
    if (selfIncarnation && owner.incarnation === selfIncarnation) continue; // never our own
    const state = liveness(owner);
    if (state !== 'dead') { note(name, `owner ${state}`, owner); continue; }
    if (namespaceHasLiveHarness(nsDir, harnessOpts)) { note(name, 'a spawned harness may still be alive', owner); continue; }
    // Exclusive reclamation ownership: an atomic mkdir lock. A loser retains.
    const lock = join(nsDir, RECLAIM_LOCK);
    if (!acquireReclaimLock(nsDir, lockOpts)) { note(name, 'another reclaimer holds the lock', owner); continue; }
    try {
      // FINAL recheck under the lock: identity + liveness + harness must all hold.
      const owner2 = readOwnerRecord(nsDir);
      if (!owner2 || owner2.incarnation !== owner.incarnation) { note(name, 'ownership changed under lock', owner2 || owner); continue; }
      if (liveness(owner2) !== 'dead') { note(name, 'owner became alive under lock', owner2); continue; }
      if (namespaceHasLiveHarness(nsDir, harnessOpts)) { note(name, 'harness became live under lock', owner2); continue; }
      let real2;
      try { real2 = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path under lock (${err.code || err.message}) — retained`, owner2); continue; }
      if (dirname(real2) !== rootReal) { note(name, 'path escaped runs root under lock', owner2); continue; }
      try { removeNamespaceOwnerLast(nsDir, { root: nsDir, removeTree }); } catch (err) {
        note(name, `removal failed (${err?.code || err?.message || err}) — will retry next sweep`, owner2);
        if (logger) logger.warn?.(`[reclaim] could not fully remove ${nsDir}: ${err?.code || ''} ${err?.message || err}`);
        continue;
      }
      reclaimed.push({ name, owner: owner2 });
      if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} target=${name} owner=${owner2.incarnation}(pid ${owner2.pid}) RECLAIMED — owner proven dead, no surviving harness`);
    } finally {
      // Drop the lock unless the whole namespace was reclaimed (lock gone with it).
      try { if (existsSync(nsDir)) rmSync(lock, { recursive: true, force: true }); } catch { /* best effort */ }
    }
  }
  return { reclaimed, retained };
}
