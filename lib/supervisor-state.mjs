// The worker supervisor's files: state, fleet, socket and log paths, per-worker activity
// markers, and the snapshot-compatibility and reload-readiness checks over them. Moved from
// c8ctl-plugin.js.

import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { platform as osPlatform, tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { createQuiesceDeadline } from './quiesce-deadline.mjs';
import { SUPERVISOR_FLEET_FILE, SUPERVISOR_STATE_FILE, SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS, SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS, getLogDir, getStateHome } from './paths.mjs';
import { isPidAlive, readState } from './process.mjs';

// ---------------------------------------------------------------------------
// Worker supervisor paths (see the `supervisor` command). The supervisor is a
// detached daemon that manages a fleet of `nano work` child processes; it keeps
// its own state file, a control socket, and per-worker + daemon log files.
// ---------------------------------------------------------------------------

export function getSupervisorStateFile() {
  return join(getStateHome(), SUPERVISOR_STATE_FILE);
}

export function getSupervisorFleetFile() {
  return join(getStateHome(), SUPERVISOR_FLEET_FILE);
}

export function getSupervisorLogDir() {
  return join(getLogDir(), 'supervisor');
}

/**
 * Per-worker activity directory + file. A supervised `nano work` child writes a
 * small JSON marker here reporting which job(s) it is currently servicing (or
 * that it is idle); the daemon reads it for `supervisor status`. Worker ids are
 * validated (`isValidWorkerName`: letters, digits, . _ -) so they are safe as a
 * filename with no traversal risk.
 */
export function getSupervisorUpgradeProgressFile() {
  return join(getStateHome(), 'supervisor-upgrade-progress.json');
}

export function getSupervisorActivityDir() {
  return join(getStateHome(), 'supervisor-activity');
}

export function supervisorWorkerActivityFile(id) {
  return join(getSupervisorActivityDir(), `${id}.json`);
}

// #339: how long a drained (SIGUSR2'd) worker may sit in `stopping` with NO
// in-flight job before the daemon escalates SIGTERM → SIGKILL. Longer than the
// worker's own guards (drain-stuck + teardown + exit backstop) so it only fires
// when those failed too.
export const SUPERVISOR_STOPPING_IDLE_ENV = 'NANO_SUPERVISOR_STOPPING_IDLE_MS';
export const DEFAULT_SUPERVISOR_STOPPING_IDLE_MS = 180_000;
export function supervisorStoppingIdleMs(env = process.env) {
  const n = Number.parseInt(env?.[SUPERVISOR_STOPPING_IDLE_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_SUPERVISOR_STOPPING_IDLE_MS;
}
/**
 * #339: pure escalation step for a draining worker. `worker.stoppingIdle` is the
 * previous state `{ since, termAt }` (or null). FAIL CLOSED: time only counts as
 * idle when the marker is TRUSTED — it belongs to this pid AND was written at or
 * after the drain signal (`worker.drainSignalledAt`; the worker republishes its
 * marker on receipt). A missing/unreadable, foreign-pid or stale marker (e.g. a
 * best-effort write that failed on a full disk) resets the clock, as does a
 * trusted marker listing a running (non-settlementPending) job — a draining worker
 * that may be mid-job is never force-aborted. Returns `{ action, state }`.
 */
export function stoppingWorkerEscalation({ worker, activity, now, idleMs, killGraceMs }) {
  const prev = worker?.stoppingIdle || null;
  const own = !!activity && worker?.pid != null && activity.pid === worker.pid;
  const signalledAt = worker?.drainSignalledAt;
  // Review on #341: activity writes are best-effort, so a merely fresh own-pid
  // marker with no jobs is NOT proof of idleness (a failed publish during a job
  // leaves an old empty marker). Require the worker's explicit post-quiesce idle
  // acknowledgement (`drainIdleAt`, stamped only while draining with no local
  // job), at or after the drain signal. Missing/foreign/malformed/pre-drain → none.
  const idleAt = own ? activity.drainIdleAt : undefined;
  const fresh = own && Number.isFinite(activity.updatedAt) && Number.isFinite(idleAt)
    && (!Number.isFinite(signalledAt) || (activity.updatedAt >= signalledAt && idleAt >= signalledAt));
  if (!fresh) return { action: 'none', state: null };
  const busy = Array.isArray(activity.jobs) && activity.jobs.some((j) => j && !j.settlementPending);
  if (busy) return { action: 'none', state: null };
  const since = prev?.since ?? now;
  if (prev?.termAt != null) {
    if (now - prev.termAt >= killGraceMs && !prev.killed) return { action: 'kill', state: { ...prev, killed: true } };
    return { action: 'none', state: prev };
  }
  if (now - since >= idleMs) return { action: 'term', state: { since, termAt: now } };
  return { action: 'none', state: { since } };
}

/**
 * #340: surge size for a rolling `supervisor reload` — how many BUSY workers may
 * have a not-yet-ready replacement booting at once. `all` (or 0) = unbounded.
 * Idle workers are never limited (they swap at once). Default 1.
 */
export const SUPERVISOR_RELOAD_SURGE_ENV = 'NANO_SUPERVISOR_RELOAD_SURGE';
export function parseReloadSurge(value, fallback = 1) {
  if (value == null || value === '') return fallback;
  const s = String(value).trim().toLowerCase();
  if (s === 'all' || s === '0') return Infinity;
  const n = Number.parseInt(s, 10);
  return Number.isFinite(n) && n > 0 && String(n) === s ? n : fallback;
}

/**
 * #340: zero-capacity-loss rolling reload — surge, then drain. Pure orchestration
 * over injected seams so the capacity invariant is unit-testable:
 *
 *   ops.isIdle(id)            → boolean: no job in flight on the CURRENT child
 *   ops.surge(id)             → Promise<handle|null>: start the new-code replacement
 *                               ALONGSIDE the current child (null = could not start)
 *   ops.waitReady(id, h)      → Promise<boolean>: replacement is polling ≥1 job type
 *   ops.abandon(id, h, why)   → Promise: kill a replacement that never became ready
 *                               (the old child stays the live, serving worker)
 *   ops.drainOld(id, h)       → Promise: drain the OLD child; resolves when it exited
 *   ops.shouldAbort(id)       → boolean (daemon shutting down / target vanished)
 *   ops.onAdopted(id)         → called once the replacement is ready + old drain sent
 *
 * The old child is drained ONLY after its replacement is ready, so serving
 * capacity never drops below the target. Idle workers are processed first and
 * without a concurrency cap; busy workers are surged at most `surge` at a time.
 * Drains are NOT awaited serially — they run in parallel and the roll finishes
 * when the longest in-flight job does. A replacement that never becomes ready is
 * a canary failure: its old worker is kept (never drained), no NEW surge starts,
 * and the result reports it as failed (already-started drains still complete).
 */
export async function runSurgeRoll(ids, ops, { surge = 1 } = {}) {
  const limit = Number.isFinite(surge) && surge > 0 ? Math.floor(surge) : Infinity;
  const idle = [];
  const busy = [];
  for (const id of ids) {
    let isIdle = false;
    try { isIdle = !!ops.isIdle(id); } catch { isIdle = false; }
    (isIdle ? idle : busy).push(id);
  }
  const adopted = [];
  const failed = [];
  const skipped = [];
  const drains = [];
  let stop = false;
  const one = async (id) => {
    if (stop || (ops.shouldAbort && ops.shouldAbort(id))) { stop = true; skipped.push(id); return; }
    let h = null;
    try { h = await ops.surge(id); } catch { h = null; }
    if (!h) {
      stop = true;
      // A worker that started stopping (or an upgrade/shutdown that raced the
      // roll) is not a canary failure — report it skipped, not "failed to boot".
      let aborted = false;
      try { aborted = !!(ops.shouldAbort && ops.shouldAbort(id)); } catch { aborted = false; }
      if (aborted) skipped.push(id); else failed.push({ id, reason: 'replacement could not be started' });
      return;
    }
    let ready = false;
    try { ready = await ops.waitReady(id, h); } catch { ready = false; }
    if (!ready) {
      stop = true;
      failed.push({ id, reason: 'replacement never became ready (polling at least one job type)' });
      try { await ops.abandon(id, h, 'not ready'); } catch { /* best effort */ }
      return;
    }
    // Replacement serving → now (and only now) drain the old child, in parallel.
    drains.push(Promise.resolve().then(() => ops.drainOld(id, h)).catch(() => {}));
    adopted.push(id);
    try { if (ops.onAdopted) ops.onAdopted(id); } catch { /* best effort */ }
  };
  const pool = async (list, n) => {
    let i = 0;
    const lane = async () => { while (i < list.length) { const id = list[i++]; await one(id); } };
    const lanes = [];
    for (let k = 0; k < Math.min(n, list.length); k++) lanes.push(lane());
    await Promise.all(lanes);
  };
  await pool(idle, Infinity);
  await pool(busy, limit);
  await Promise.all(drains);
  return { adopted, failed, skipped, interrupted: stop };
}

/**
 * Read a worker's activity marker. Returns the parsed object, or `null` when the
 * file is absent (worker not reporting yet, or a standalone/older worker) or
 * unreadable. Pure enough for status rendering (best-effort IO).
 * #340: `file` overrides the default path — a surged replacement reports to a
 * per-spawn marker (`w.activityFile`) while its draining predecessor keeps its own.
 */
export function readWorkerActivity(id, file) {
  try {
    return JSON.parse(readFileSync(file || supervisorWorkerActivityFile(id), 'utf-8'));
  } catch {
    return null;
  }
}

/**
 * Whether an activity marker proves a specific child (`pid`) is up and leasing.
 * Both conditions are required (#253): a finite `readyAt` (the runtime's
 * first-activation handshake fired) AND `act.pid === pid` (the marker belongs to
 * THIS child, not a stale one a failed best-effort delete left behind from a
 * previous incarnation — which would otherwise let the rolling reload advance
 * before the fresh replacement has actually reported ready). Pure so it can be
 * unit-tested directly.
 */
export function activityMarkerReadyFor(act, pid) {
  // #340: "ready" means really polling — a marker that reports its poll-set size
  // must report at least one job type (a worker leasing 0 types serves nothing).
  // Older markers without the field fall back to `readyAt` alone.
  if (!(act && act.pid === pid && Number.isFinite(act.readyAt))) return false;
  if (Object.prototype.hasOwnProperty.call(act, 'jobTypeCount') && !(Number(act.jobTypeCount) > 0)) return false;
  return true;
}

/**
 * Whether a worker's SIGUSR2 (drain/retarget) handler is provably installed
 * (#309 review): its marker belongs to `pid` AND carries a finite
 * `signalReadyAt` (stamped right after the handler is armed, independent of
 * leasing).
 *
 * #331: this MUST NOT fall back to `readyAt`. A worker stamps `readyAt` when its
 * activation loop begins leasing — which is NOT the same moment its SIGUSR2
 * handler is armed, and for a stand-in / older worker the `readyAt` write can
 * precede the handler install. Signalling on `readyAt` alone can therefore
 * deliver SIGUSR2 to a worker whose handler is not yet installed; Node's DEFAULT
 * SIGUSR2 action then TERMINATES it mid-handoff (observed under CPU load: the
 * successor read a stale `readyAt`, signalled, and killed the adopted worker,
 * which was then respawned under a NEW pid — breaking the zero-downtime
 * handover). Gate strictly on `signalReadyAt`, the dedicated "handler armed"
 * stamp. Pure for unit tests.
 */
export function drainSignalReadyFor(act, pid) {
  if (!act || act.pid !== pid) return false;
  return Number.isFinite(act.signalReadyAt);
}

/**
 * #331 review: whether a live worker's activity marker proves it PREDATES the
 * `signalReadyAt` stamp — a marker for this `pid` that carries no
 * `signalReadyAt` key at all. A current worker always emits the key (null until
 * its handler is armed), so a missing key identifies an older worker that can
 * never satisfy drainSignalReadyFor; adopting it would wedge the daemon-upgrade
 * handoff (and any stop/remove behind it) indefinitely. A booting worker with no
 * marker yet is NOT incompatible (it will stamp the field). Pure for unit tests.
 */
export function workerPredatesSignalReady(act, pid) {
  return !!(act && typeof act === 'object' && act.pid === pid && !Object.prototype.hasOwnProperty.call(act, 'signalReadyAt'));
}

/**
 * #331 review: successor-side compatibility gate over the predecessor's FINAL
 * quiesce snapshot. An older predecessor that supports `prepare-upgrade` but
 * predates its own pre-quiesce check would hand over workers lacking
 * `signalReadyAt`; the successor validates with ITS code before binding, so a
 * mixed-version handoff fails closed (successor exits → predecessor rolls back).
 * Returns the ids of live snapshot workers that predate the handshake.
 *
 * Each worker's activity marker is read ONCE per call and shared across the
 * classification: a caller that also runs `unknownSnapshotWorkers` must pass
 * both classifiers the SAME per-worker reads (see `classifySnapshotCompat`) —
 * two independent read passes can disagree when a marker lands between them
 * (the first pass sees `null`, the second a legacy marker, and the worker is
 * adopted even though it can never pass the retarget gate).
 */
export function incompatibleSnapshotWorkers(state, { isAlive = isPidAlive, readActivity = readWorkerActivity, activityById } = {}) {
  const out = [];
  for (const rec of liveSnapshotWorkerRecords(state, isAlive)) {
    const act = readSnapshotActivity(rec, activityById, readActivity);
    if (workerPredatesSignalReady(act, Number(rec.pid))) out.push(rec.id);
  }
  return out;
}

/**
 * #331 review: live snapshot workers whose signal-readiness compatibility is
 * still UNKNOWN — no readable marker for their CURRENT pid (missing, unreadable,
 * or a stale marker from a previous pid). Such a worker may be a legacy one that
 * has not written its first marker yet, so adopting it would risk the same
 * indefinite retarget wedge. Pure for unit tests.
 */
export function unknownSnapshotWorkers(state, { isAlive = isPidAlive, readActivity = readWorkerActivity, activityById } = {}) {
  const out = [];
  for (const rec of liveSnapshotWorkerRecords(state, isAlive)) {
    const act = readSnapshotActivity(rec, activityById, readActivity);
    if (!act || typeof act !== 'object' || act.pid !== Number(rec.pid)) out.push(rec.id);
  }
  return out;
}

/** Live worker records of a snapshot, in order. Shared by both classifiers. */
export function liveSnapshotWorkerRecords(state, isAlive) {
  const out = [];
  for (const rec of (state && Array.isArray(state.workers) ? state.workers : [])) {
    if (!rec || typeof rec.id !== 'string' || !rec.id) continue;
    const pid = Number(rec.pid);
    if (!Number.isInteger(pid) || pid <= 0 || !isAlive(pid)) continue;
    out.push(rec);
  }
  return out;
}

/**
 * #340 review: the marker path a snapshot record reports to — its persisted
 * per-spawn `activityFile` when that lies directly in the activity dir (never an
 * arbitrary path from the state file), else the default per-id marker.
 */
export function snapshotRecActivityFile(rec, dir = getSupervisorActivityDir()) {
  const f = rec && rec.activityFile;
  return (typeof f === 'string' && f && dirname(f) === dir) ? f : supervisorWorkerActivityFile(rec.id);
}

/** One worker's marker: the caller-supplied read when given, else `readActivity`. */
export function readSnapshotActivity(rec, activityById, readActivity) {
  const id = rec.id;
  if (activityById && typeof activityById.get === 'function') return activityById.get(id) ?? null;
  try { return readActivity(id, snapshotRecActivityFile(rec)); } catch { return null; }
}

/**
 * #331 review: classify a snapshot's live workers with each marker read exactly
 * ONCE. Returns null when the snapshot itself is unavailable (a missing or
 * unparsable state file is NOT an empty fleet — the caller must retry or fail
 * closed rather than adopt nothing). Otherwise `{ incompatible, unknown, state }`,
 * where `state` is the validated snapshot so the caller never re-reads it
 * unchecked. Pure for unit tests.
 */
export function classifySnapshotCompat(state, { isAlive = isPidAlive, readActivity = readWorkerActivity } = {}) {
  if (!state || typeof state !== 'object') return null;
  const activityById = new Map();
  for (const rec of liveSnapshotWorkerRecords(state, isAlive)) {
    let act = null;
    // #340 review: a reloaded worker reports to its PERSISTED per-spawn marker
    // (`rec.activityFile`), not the default path — read that (validated to the
    // activity dir, exactly as adoptWorker does) or the handoff times out.
    try { act = readActivity(rec.id, snapshotRecActivityFile(rec)); } catch { act = null; }
    activityById.set(rec.id, act);
  }
  const deps = { isAlive, activityById };
  return {
    incompatible: incompatibleSnapshotWorkers(state, deps),
    unknown: unknownSnapshotWorkers(state, deps),
    state,
  };
}

/** How long a successor waits for live workers' first markers WITHOUT a new one appearing (#768). */
export const SUPERVISOR_UPGRADE_MARKER_WAIT_MS = 15_000;

/**
 * Total budget the `supervisor upgrade` CLI waits for the handoff: the
 * successor's quiesce window, PLUS the bounded post-quiesce marker wait
 * (`awaitSnapshotCompat`), PLUS the retarget-ack window, plus slack. Omitting
 * any phase lets the CLI report a timeout while a normal handoff is still in
 * progress.
 */
export function supervisorUpgradeCliWaitBudgetMs() {
  return SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS + SUPERVISOR_UPGRADE_MARKER_WAIT_MS
    + SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS + 10_000;
}

/**
 * #331 review: successor-side compatibility gate that waits BOUNDEDLY for every
 * live snapshot worker to publish a marker for its current pid, then classifies
 * it. Fails closed: any worker whose compatibility is still unknown at the
 * deadline is reported in `unknown`, and the caller must refuse the handoff
 * (never adopt on unknown). Returns `{ incompatible, unknown, state }`.
 *
 * An UNAVAILABLE snapshot (the state file is missing or unparsable) is never
 * treated as an empty, compatible fleet: the read is retried until the
 * deadline, and if it is still unavailable the gate reports `state: null` so
 * the caller refuses the handoff instead of adopting zero (or unvalidated)
 * workers. Each poll iteration reads every live worker's marker exactly ONCE
 * (`classifySnapshotCompat`) and shares that read across both classifiers, so a
 * marker landing mid-iteration can never split the verdict (a legacy marker
 * seen by `unknown` but missed by `incompatible` would adopt a worker that can
 * never pass the retarget gate). `state` is the validated snapshot, returned so
 * the adoption path reuses THIS inventory instead of re-reading it unchecked.
 *
 * #768: the deadline re-arms each time the number of unknown workers reaches a
 * new low (`onProgress` is called too), so several workers restarted just before
 * the quiesce may publish one after another. At most one re-arm per worker.
 */
export async function awaitSnapshotCompat(readState, {
  timeoutMs = SUPERVISOR_UPGRADE_MARKER_WAIT_MS, pollMs = 150, isAlive = isPidAlive,
  readActivity = readWorkerActivity, now = Date.now, sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  onProgress = () => {},
} = {}) {
  const deadline = createQuiesceDeadline({ budgetMs: Math.max(0, Number(timeoutMs) || 0), now });
  let fewestUnknown = null;
  for (;;) {
    let raw = null;
    try { raw = readState(); } catch { raw = null; }
    const c = classifySnapshotCompat(raw, { isAlive, readActivity });
    if (c && (c.incompatible.length > 0 || c.unknown.length === 0)) return c;
    if (c && (fewestUnknown == null || c.unknown.length < fewestUnknown)) {
      if (fewestUnknown != null) { deadline.progress(); onProgress(); }
      fewestUnknown = c.unknown.length;
    }
    if (deadline.remainingMs() <= 0) return c || { incompatible: [], unknown: [], state: null };
    await sleep(pollMs);
  }
}

/**
 * Whether a worker should receive a `reload-credentials` SIGUSR1 this round.
 * All three must hold (#293): the worker exists, its PID is alive, AND its
 * activity marker proves its SIGUSR1 reload listener is installed (a finite
 * `readyAt` + matching pid, via activityMarkerReadyFor). workAgent installs that
 * listener only once its activation loop is up, which is the same handshake that
 * stamps `readyAt`. Signalling a freshly spawned worker BEFORE it installs the
 * handler delivers SIGUSR1 to Node's DEFAULT action — starting the inspector
 * instead of reloading — so a not-yet-ready worker is skipped (it re-reads the
 * fresh token at its own startup prime anyway). Pure so it can be unit-tested.
 */
export function reloadCredentialsReady(worker, activity, pidAlive) {
  if (!worker || !pidAlive) return false;
  return activityMarkerReadyFor(activity, worker.pid);
}

/**
 * Deterministic control-socket path shared by the daemon and every client.
 * Derived from a hash of the (possibly overridden) state home so distinct
 * C8CTL_NANO_HOME instances get distinct sockets, and kept SHORT to stay under
 * the ~104-byte AF_UNIX `sun_path` limit on macOS regardless of username. On
 * Windows a named pipe is used instead. The chosen path is also recorded in the
 * state file so clients can prefer the daemon's own reported path.
 */
export function getSupervisorSocketPath() {
  const hash = createHash('sha1').update(getStateHome()).digest('hex').slice(0, 8);
  if (osPlatform() === 'win32') return `\\\\.\\pipe\\c8ctl-nano-sup-${hash}`;
  return join(tmpdir(), `c8ctl-nano-sup-${hash}.sock`);
}
