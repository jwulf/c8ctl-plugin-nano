// Supervisor pending-stop records and locks, fleet state and daemon descriptors. Moved from c8ctl-plugin.js.

import { existsSync, linkSync, lstatSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { getLogger, getStateHome } from '../../lib/paths.mjs';
import { getSupervisorFleetFile, getSupervisorLogDir, getSupervisorStateFile } from '../../lib/supervisor-state.mjs';
import { isPidAlive } from '../../lib/process.mjs';
import { compareStartTokens, pidStartToken } from '../../lib/process-identity.mjs';
import { isValidWorkerName } from '../../lib/worker-names.mjs';
import { SUPERVISOR_ANCHOR_PID_ENV } from './service-anchor.mjs';
import { summarizeSupervisorWorker } from './status.mjs';

// #367 escalation: a stop that lands on a SUCCESSOR mid-handoff is RECORDED
// durably before the successor acts on it, keyed by the successor's pid. If the
// successor then dies before its predecessor retires, the predecessor's rollback
// reads this record and performs the stop instead of reviving the fleet — so a
// stop can never be undone by a handover rollback.
export const SUPERVISOR_PENDING_STOP_FILE = 'supervisor-stop-pending.json';
export function getSupervisorPendingStopFile() {
  return join(getStateHome(), SUPERVISOR_PENDING_STOP_FILE);
}
// #373 review: the predecessor and successor can both record a stop for the
// same handover concurrently. The read/merge/write is serialized across
// processes by an O_EXCL lock file so a keep-fleet write can never overwrite a
// concurrent clear-fleet record (lost update). A lock whose holder (pid +
// start time) is dead is broken; a LIVE holder's lock is never broken (#382);
// only an ownerless lock falls back to the stale age bound; failing to acquire within the
// wait bound still writes (best effort) rather than dropping the stop.
export const PENDING_STOP_LOCK_WAIT_MS = 2000;
export const PENDING_STOP_LOCK_STALE_MS = 5000;
// #373 adversarial/review: breaking a stale lock must never displace a LIVE
// owner's lock. Every breaker first takes a tiny O_EXCL guard (`<lock>.break`);
// under the guard it re-reads the lock and removes it only if it is still the
// very file it observed as stale (same dev/ino AND same owner token, still past
// the stale bound). Only breakers remove another process's lock, and they are
// serialized by the guard, so a fresh lock created after our stat is never
// touched — no rename-aside / restore window exists in which a second writer
// could acquire. Owners release only a lock still carrying their own token.
export function readLockToken(path) { try { return readFileSync(path, 'utf8'); } catch { return null; } }
// #376: a lock is ALSO stale when its owner pid (the token's first segment) is
// gone — a crashed writer's lock must not block the legacy mirror for the whole
// age bound. `isOwnerAlive` defaults to the real liveness probe.
export function pendingStopLockOwnerPid(token) {
  const pid = Number.parseInt(String(token ?? '').split('.')[0], 10);
  return Number.isInteger(pid) && pid > 0 ? pid : null;
}
// #378: every pending-stop lock deadline, staleness check and retry pause goes
// through this clock, so tests inject a virtual clock (sleep advances `now`)
// and exercise contention/timeouts deterministically, with no real sleeps.
export const realLockClock = Object.freeze({
  now: () => Date.now(),
  sleep: (ms) => { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms); },
});
export let lockClock = realLockClock;
/** Test seam: install a `{ now(), sleep(ms) }` clock; returns a restore function. */
export function setPendingStopLockClock(clock) {
  const prev = lockClock;
  lockClock = clock ? { now: clock.now, sleep: clock.sleep, schedule: clock.schedule } : realLockClock;
  return () => { lockClock = prev; };
}
// #382: a lock records its holder's PID AND process start fingerprint (4th
// token segment, base64url of `pidStartToken`). Staleness is decided by holder
// LIVENESS first: a lock whose holder is alive (same PID, same start time) is
// NEVER broken, however long the holder stalls. A dead holder — or a reused PID
// whose start fingerprint no longer matches — makes the lock stale at once. The
// age bound applies only to a lock with no parseable owner (legacy/foreign).
export function pendingStopLockOwnerStart(token) {
  const seg = String(token ?? '').split('.')[3];
  if (!seg) return null;
  try { const v = Buffer.from(seg, 'base64url').toString('utf8'); return v || null; } catch { return null; }
}
export let ownStartTokenMemo;
export function ownPidStartToken() {
  if (ownStartTokenMemo === undefined) ownStartTokenMemo = pidStartToken(process.pid);
  return ownStartTokenMemo;
}
/** A fresh pending-stop lock owner token: `<pid>.<now>.<rand>[.<b64url start>]`. */
export function pendingStopLockToken() {
  const start = ownPidStartToken();
  const base = `${process.pid}.${lockClock.now()}.${Math.random().toString(36).slice(2)}`;
  return start ? `${base}.${Buffer.from(start, 'utf8').toString('base64url')}` : base;
}
/** Default holder-liveness probe: PID alive AND (when recorded) same start time. */
export function isLockHolderAlive(pid, startToken, { isAlive = isPidAlive, startOf = pidStartToken } = {}) {
  if (!isAlive(pid)) return false;
  if (!startToken) return true;
  const current = startOf(pid);
  // Unknown current start ⇒ cannot prove reuse ⇒ treat as alive (never break).
  return compareStartTokens(startToken, current) !== 'different';
}
// #382: a LIVE owner's lock is never broken on age alone — an unknown start
// fingerprint (pre-#382 writer, or no procfs/ps) does not prove PID reuse.
// Age-based takeover is reserved for ownerless tokens. Tokens whose release we gave up on (guard contention) are tracked in
// `leakedPendingStopTokens` and are stale by construction (critical section done).
export const leakedPendingStopTokens = new Map(); // token -> lock path
// #382 escalation: a PARTIAL write (writer crashed / ENOSPC mid-write, or a
// pre-atomic-publish writer) must never leave a lock a live pid "holds" that
// nobody can recover. New locks are published atomically (temp + link), so a
// well-formed token is always complete; an EMPTY file, or a token that parses
// an owner pid but is not a complete `<pid>.<ms>.<rand>[.<b64url start>]`
// (with a recognised start scheme), is a torn write and stale regardless of
// the pid's liveness.
export const PENDING_STOP_TOKEN_RE = /^[1-9]\d*\.\d+\.[a-z0-9]+(?:\.[A-Za-z0-9_-]+)?$/;
export function isTornPendingStopLockToken(token) {
  if (token == null) return false; // unreadable ≠ torn (handled by the caller)
  const t = String(token);
  if (t.trim() === '') return true;
  if (pendingStopLockOwnerPid(t) == null) return false; // foreign/ownerless: age bound
  if (!PENDING_STOP_TOKEN_RE.test(t)) return true;
  if (t.split('.').length === 4) {
    const start = pendingStopLockOwnerStart(t);
    if (!start || !/^(?:lx:\d+|psu?:\S.*)$/.test(start)) return true;
  }
  return false;
}
export function pendingStopLockIsStale(st, token, staleMs, isOwnerAlive) {
  if (leakedPendingStopTokens.has(token)) return true;
  if (isTornPendingStopLockToken(token)) return true;
  const owner = pendingStopLockOwnerPid(token);
  if (owner != null) {
    const start = pendingStopLockOwnerStart(token);
    if (owner === process.pid) {
      const mine = ownPidStartToken();
      return start != null && mine != null && start !== mine;
    }
    return !isOwnerAlive(owner, start);
  }
  return lockClock.now() - st.mtimeMs > staleMs;
}
export function breakStalePendingStopLock(lock, staleMs, { afterStat, isOwnerAlive = isLockHolderAlive } = {}) {
  const seen = statSync(lock);
  // #386 review: an unreadable token (EIO/EACCES…) is NOT an ownerless lock —
  // propagate it (fs-error) instead of letting the age bound remove a live
  // owner's lock. Only ENOENT reads as null.
  const seenToken = readOwnLockTokenStrict(lock);
  if (!pendingStopLockIsStale(seen, seenToken, staleMs, isOwnerAlive)) return false;
  if (typeof afterStat === 'function') afterStat();
  const guard = `${lock}.break`;
  const gtoken = guardOwnerToken();
  let gheld = false;
  // #386: a guard publish failure (EACCES/EIO…) is a filesystem error — throw
  // it so the acquisition diagnosis reports 'fs-error', never contention.
  gheld = publishTokenFile(guard, gtoken);
  if (!gheld) {
    // A guard whose breaker died mid-break (it holds it for microseconds) is
    // reclaimed once its owner is dead; this attempt still does not break.
    let fsErr = null;
    reclaimDeadLockGuard(guard, staleMs, isOwnerAlive, { onFsError: (err) => { fsErr ??= err; } });
    if (fsErr) throw fsErr;
    return false;
  }
  try {
    let now;
    try { now = statSync(lock); } catch (err) { if (err?.code === 'ENOENT') return false; throw err; }
    if (now.ino !== seen.ino || now.dev !== seen.dev) return false;
    const nowToken = readOwnLockTokenStrict(lock);
    if (nowToken !== seenToken || !pendingStopLockIsStale(now, nowToken, staleMs, isOwnerAlive)) return false;
    rmSync(lock, { force: true });
    return true;
  } finally {
    // #386: always released; a release fs error is logged as an error (not
    // thrown, so it can't mask the break outcome).
    releaseGuardToken(guard, gtoken);
  }
}
// Answer on #377: guard ownership is check-and-take by OWNER TOKEN. A guard is
// published atomically with its token (publishTokenFile) and released only
// while it still carries that token, so a holder whose guard was reclaimed can
// never delete a newer contender's guard.
export function releaseGuardToken(guard, token, report) {
  releaseOwnedToken(guard, token, report ?? ((err, path) => getLogger().warn?.(`lock guard ${path}: filesystem error ${err?.code} during release: ${err?.message ?? err}`)));
}
// #386 escalation: release a lock file WE published (guard / reclaim mutex /
// takeover claim / recover lock) on EVERY path, including filesystem errors.
// Our token carries our (live) pid, so no other contender can take it over
// while we run. Cleanup stays TOKEN-FENCED even on read errors (#386 review):
// an older reclaimer may have replaced our guard after treating an unreadable
// token as ownerless, so an unreadable path is NOT assumed ours — the read is
// retried once (transient EIO), and if it still fails the file is left in
// place (reclaimable once our pid is dead) rather than deleting a possible
// replacement owner's guard. ENOENT = already gone. A failure is REPORTED
// (never reduced to contention) and never thrown.
export function releaseOwnedToken(path, token, report = () => {}) {
  let cur;
  try { cur = readOwnLockTokenStrict(path); } catch (err) {
    report(err, path);
    try { cur = readOwnLockTokenStrict(path); } catch (err2) { report(err2, path); return; }
  }
  // A spurious ENOENT (e.g. a flaky network fs) is confirmed by one re-read
  // before we conclude the file is gone; a recreated foreign file is kept.
  if (cur === null) { try { cur = readOwnLockTokenStrict(path); } catch (err) { report(err, path); return; } }
  if (cur !== token) return;
  try { rmSync(path, { force: true }); } catch (err) { if (err?.code !== 'ENOENT') report(err, path); }
}
// #376 review: lock ACQUISITION, stale-lock BREAKING and a writer's PUBLISH
// all serialize on the same O_EXCL `<lock>.break` guard. So a breaker holding
// the guard can never delete a lock created after its final token check (no
// acquirer can create one while the guard is held), and a writer whose lock was
// broken (displaced aged owner) re-verifies ownership under the guard before
// publishing and refuses instead of overwriting a newer writer's record.
export function guardOwnerToken() { return `${process.pid}.${lockClock.now()}.${Math.random().toString(36).slice(2)}`; }
// #376 review: a `.break` guard is reclaimed ONLY when its recorded owner pid
// is dead — never on age alone (a live owner paused after its token check must
// keep mutual exclusion). A guard with no readable owner (its creator died
// between O_EXCL create and the token write) falls back to the age bound. The
// removal is fenced on the same dev/ino + token we observed.
// #378: one handoff-stop persistence step, idempotent under lock contention.
// Persist the stop; when that fails and no earlier persisted stop covers this
// force, abort the handover — but at most ONCE (`abortSent` latches). The abort
// is redelivered to this daemon by the service anchor, and a repeat that still
// finds the mirror lock contended must not signal back (shutdown-signal loop).
export function applyHandoffStopRecord(state, { force, record, abort, log = () => {} }) {
  const prev = state || { persisted: null, abortSent: false };
  let ok = false;
  try { ok = record() === true; } catch { ok = false; }
  if (ok) return { ...prev, persisted: noteHandoffStopPersisted(prev.persisted, force) };
  if (handoffStopPersistedCovers(prev.persisted, force)) return prev;
  if (prev.abortSent) {
    log('upgrade handoff: stop intent still not persisted — handover abort already signalled, not signalling again');
    return prev;
  }
  abort();
  return { ...prev, abortSent: true };
}
export function handoffStopPersistedCovers(persisted, force) {
  return persisted != null && (!force || persisted.force === true);
}
// Answer on #377: the persisted-stop state is updated monotonically (force is
// sticky) by EVERY party that persists a handoff stop — including the socket
// stop path, BEFORE it acknowledges an accepted drain — so a later failed
// redundant re-write in shutdown() cannot escalate that drain into a force abort.
export function noteHandoffStopPersisted(prev, force) {
  return { force: Boolean(force) || prev?.force === true };
}
// #377 review: latch the abort-handover FALLBACK delivery. The anchor forwards
// SIGTERM back to this successor, re-entering the stop path; if the mirror stays
// unwritable each echo would re-broadcast, a signal loop. Deliver at most once
// per force level (a later force escalation still goes through); the latch is
// only set when delivery succeeded, so a failed delivery is retried.
export function deliverHandoffFallbackOnce(latch, force, deliver) {
  if (handoffStopPersistedCovers(latch, force)) return latch;
  return deliver() ? noteHandoffStopPersisted(latch, force) : latch;
}
// #376 review: reclaimers are SERIALIZED on a second O_EXCL `<guard>.reclaim`
// mutex. Only reclaimers remove another process's guard, so with one reclaimer
// at a time nobody can remove the dead guard and let a live replacement appear
// between our identity check and rm. A reclaim mutex left by a dead reclaimer
// (held for microseconds) is renamed aside atomically once stale, never rm'd
// in place.
// The stale-mutex takeover is FENCED like the guard: the dev/ino + token judged
// dead are captured, and after the atomic rename-aside the aside file is
// re-verified; if it is not the file judged dead (a concurrent takeover + fresh
// acquire replaced it), it is linked back (no-clobber) and we refuse. The
// owner's release is token-fenced too, so it never removes another's mutex.
export function reclaimDeadLockGuard(guard, staleMs, isOwnerAlive = isPidAlive, { afterCheck, beforeTakeover, onFsError } = {}) {
  const mutex = `${guard}.reclaim`;
  const myToken = guardOwnerToken();
  // #386 review: a filesystem error (anything but ENOENT) anywhere on the
  // reclaim/takeover path is reported via `onFsError(err, path)` so the
  // acquisition diagnosis can surface it instead of reporting contention.
  const report = (err, path) => { if ((err?.code !== 'ENOENT' || err?.publishFault) && typeof onFsError === 'function') onFsError(err, path); };
  let held = false;
  try { held = publishTokenFile(mutex, myToken); } catch (err) { report(err, mutex); return false; }
  if (!held) {
    takeOverStaleReclaimMutex(mutex, staleMs, isOwnerAlive, beforeTakeover, report);
    return false;
  }
  try { return reclaimDeadLockGuardHeld(guard, staleMs, isOwnerAlive, afterCheck, report); }
  finally { releaseOwnedToken(mutex, myToken, report); }
}
// #376 review: ownership is published ATOMICALLY — the token is written to a
// private temp file which is then hard-linked into place (link fails EEXIST
// when held). So the mutex path never exists without its owner token, and a
// crash can never leave an empty, ownerless mutex. Returns false on EEXIST.
// #386 review: ENOENT during PUBLICATION (temp source vanished, lock dir
// missing) is a filesystem fault, not "entry disappeared during inspection";
// rewrap it so the ENOENT-tolerant reporters surface it instead of dropping it.
export function publishFault(err, tmp) {
  if (err?.code === 'ENOENT' && err && typeof err === 'object') err.publishFault = tmp;
  return err;
}
export function publishTokenFile(path, token) {
  const tmp = `${path}.tmp.${token}`;
  // #386 review: an EEXIST from the PRIVATE temp file is a filesystem fault
  // (token collision / leftover), never lock contention — rewrap it so no
  // caller can misread it as "held" and keep a stale live-holder diagnosis.
  try { writeFileSync(tmp, token, { mode: 0o600, flag: 'wx' }); }
  catch (err) {
    if (err?.code === 'EEXIST') throw Object.assign(new Error(`lock temp file already exists: ${tmp}`), { code: 'ETMPEXIST', cause: err });
    throw publishFault(err, tmp);
  }
  try { linkSync(tmp, path); return true; }
  catch (err) { if (err?.code === 'EEXIST') return false; throw publishFault(err, tmp); }
  finally { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } }
}
// #376 review: the stale-mutex takeover NEVER vacates the mutex path. A
// takeover first wins an O_EXCL claim keyed on the exact stale instance
// (dev/ino/mtime), so at most one takeover acts on it; acquirers keep failing
// EEXIST because the path stays occupied. The winner re-verifies identity and
// then atomically renames its own freshly-published token file OVER the stale
// mutex (rename replaces in place — no vacant window), immediately releasing it
// (token-fenced) so normal O_EXCL acquisition resumes. A mutex with no readable
// owner (legacy / pre-atomic-publish crash) is taken over on the age bound.
export function takeOverStaleReclaimMutex(mutex, staleMs, isOwnerAlive, beforeTakeover, report = () => {}) {
  let claim = null;
  try {
    const st = statSync(mutex);
    const token = readOwnLockTokenStrict(mutex);
    const owner = pendingStopLockOwnerPid(token);
    const dead = owner != null ? owner !== process.pid && !isOwnerAlive(owner) : true;
    if (!dead || lockClock.now() - st.mtimeMs <= staleMs) return false;
    const c = `${mutex}.claim.${st.dev}-${st.ino}-${Math.trunc(st.mtimeMs)}`;
    const claimToken = guardOwnerToken();
    if (!acquireTakeoverClaim(c, claimToken, staleMs, isOwnerAlive, undefined, 0, undefined, report)) return false;
    claim = { path: c, token: claimToken };
    if (typeof beforeTakeover === 'function') beforeTakeover();
    const now = statSync(mutex);
    if (now.ino !== st.ino || now.dev !== st.dev || readOwnLockTokenStrict(mutex) !== token) return false;
    const mine = guardOwnerToken();
    const tmp = `${mutex}.tmp.${mine}`;
    try { writeFileSync(tmp, mine, { mode: 0o600, flag: 'wx' }); } catch (err) { throw publishFault(err, tmp); }
    try { renameSync(tmp, mutex); } catch (err) { report(publishFault(err, tmp), mutex); try { rmSync(tmp, { force: true }); } catch { /* best effort */ } return false; }
    releaseOwnedToken(mutex, mine, report);
    return true;
  } catch (err) { report(err, mutex); return false; }
  finally { if (claim) releaseOwnedToken(claim.path, claim.token, report); }
}
// #376 review: the takeover claim carries its owner token (atomic publish), so
// a claim abandoned by a takeover that died before replacing the mutex is
// recoverable: when its owner pid is dead (or it has no readable owner and is
// past the age bound) a fresh token file is renamed OVER it (never a vacant
// window) and ownership is re-verified; a live takeover's claim is never touched.
export function acquireTakeoverClaim(claimPath, token, staleMs, isOwnerAlive = isPidAlive, beforeRecover, depth = 0, beforeReplace, report = () => {}) {
  // #386: fs errors on the claim/recover-lock path are reported (non-ENOENT is
  // filtered by the caller's report) so they surface as 'fs-error', not contention.
  try { if (publishTokenFile(claimPath, token)) return true; } catch (err) { report(err, claimPath); return false; }
  try {
    const st = statSync(claimPath);
    const seen = readOwnLockTokenStrict(claimPath);
    const owner = pendingStopLockOwnerPid(seen);
    if (owner != null) {
      if (owner === process.pid || isOwnerAlive(owner)) return false;
    } else if (lockClock.now() - st.mtimeMs <= staleMs) return false;
    if (typeof beforeRecover === 'function') beforeRecover();
    // #376 review: recovery NEVER vacates the claim path (a vacated path lets a
    // third acquirer O_EXCL-publish and co-own). Recoverers of one dead claim
    // INSTANCE (dev/ino/mtime) are serialized on an O_EXCL recover lock (itself
    // recoverable the same way if its holder dies, depth-bounded); the winner
    // re-verifies the exact instance and atomically renames its token OVER it.
    // A live claim that replaced the dead one has a new identity, so it fails
    // re-verification and is never displaced.
    if (depth >= 4) return false;
    const rlock = `${claimPath}.recover.${st.dev}-${st.ino}-${Math.trunc(st.mtimeMs)}`;
    const rtoken = guardOwnerToken();
    if (!acquireTakeoverClaim(rlock, rtoken, staleMs, isOwnerAlive, undefined, depth + 1, undefined, report)) return false;
    try {
      const now = statSync(claimPath);
      if (now.ino !== st.ino || now.dev !== st.dev || readOwnLockTokenStrict(claimPath) !== seen) return false;
      if (typeof beforeReplace === 'function') beforeReplace();
      const tmp = `${claimPath}.tmp.${token}`;
      try { writeFileSync(tmp, token, { mode: 0o600, flag: 'wx' }); } catch (err) { throw publishFault(err, tmp); }
      try { renameSync(tmp, claimPath); } catch (err) { report(publishFault(err, tmp), claimPath); try { rmSync(tmp, { force: true }); } catch { /* best effort */ } return false; }
      // #386: the claim is ours after the rename; an unreadable verify must
      // not leak it — release it and report the error.
      let cur;
      try { cur = readOwnLockTokenStrict(claimPath); } catch (err) { report(err, claimPath); releaseOwnedToken(claimPath, token, report); return false; }
      if (cur === token) return true;
      releaseOwnedToken(claimPath, token, report);
      return false;
    } finally { releaseOwnedToken(rlock, rtoken, report); }
  } catch (err) { report(err, claimPath); return false; }
}
export function reclaimDeadLockGuardHeld(guard, staleMs, isOwnerAlive, afterCheck, report = () => {}) {
  try {
    const seen = statSync(guard);
    const token = readOwnLockTokenStrict(guard);
    const owner = pendingStopLockOwnerPid(token);
    if (owner != null) {
      if (owner === process.pid || isOwnerAlive(owner)) return false;
    } else if (lockClock.now() - seen.mtimeMs <= staleMs) return false;
    const now = statSync(guard);
    if (now.ino !== seen.ino || now.dev !== seen.dev || readOwnLockTokenStrict(guard) !== token) return false;
    if (typeof afterCheck === 'function') afterCheck();
    // Answer on #377: TAKE the dead guard by atomically renaming our own token
    // OVER it (the path never goes vacant, so no contender can O_EXCL-create a
    // guard in between), confirm by token compare that we own it, then release
    // token-fenced. Only reclaimers replace a guard and they are serialized on
    // the reclaim mutex, so the re-verified dead instance is the one replaced.
    const mine = guardOwnerToken();
    const tmp = `${guard}.tmp.${mine}`;
    try { writeFileSync(tmp, mine, { mode: 0o600, flag: 'wx' }); } catch (err) { throw publishFault(err, tmp); }
    try { renameSync(tmp, guard); } catch (err) { report(publishFault(err, tmp), guard); try { rmSync(tmp, { force: true }); } catch { /* best effort */ } return false; }
    // #386: after the rename the guard is OURS — release it on every path,
    // including an unreadable verify (reported, never leaked).
    let cur;
    try { cur = readOwnLockTokenStrict(guard); } catch (err) { report(err, guard); releaseOwnedToken(guard, mine, report); return false; }
    // A verify miss (incl. ENOENT) still re-checks + releases by token, so a
    // guard that is in fact ours is never left behind.
    if (cur !== mine) { releaseOwnedToken(guard, mine, report); return false; }
    releaseOwnedToken(guard, mine, report);
    return true;
  } catch (err) { report(err, guard); return false; }
}
export function withLockGuard(lock, staleMs, fn, isOwnerAlive = isPidAlive) {
  const guard = `${lock}.break`;
  const gtoken = guardOwnerToken();
  if (!publishTokenFile(guard, gtoken)) {
    let fsError = null;
    reclaimDeadLockGuard(guard, staleMs, isOwnerAlive, { onFsError: (err, path) => { fsError ??= { err, path }; } });
    return fsError ? { busy: true, fsError } : { busy: true };
  }
  try { return { busy: false, value: fn() }; } finally { releaseGuardToken(guard, gtoken); }
}
// #376 review: RELEASE also runs under the `.break` guard, so a breaker +
// re-acquirer can never slip between our token check and the rm (which would
// delete a FRESH lock). Bounded retry while the guard is busy; on timeout the
// lock is left for the stale-break path. `afterCheck` is a test seam.
export function releasePendingStopLock(lock, token, { staleMs = PENDING_STOP_LOCK_STALE_MS, waitMs = 250, afterCheck } = {}) {
  const deadline = lockClock.now() + Math.max(0, waitMs);
  for (;;) {
    let r;
    try {
      r = withLockGuard(lock, staleMs, () => {
        if (readOwnLockTokenStrict(lock) !== token) return false;
        if (typeof afterCheck === 'function') afterCheck();
        rmSync(lock, { force: true });
        return true;
      });
    } catch {
      // #382 review: guard publication/rm threw (e.g. ENOSPC) — we still own the
      // lock, so queue token-fenced cleanup instead of stranding it.
      noteLeakedPendingStopLock(lock, token, staleMs);
      return false;
    }
    if (!r.busy) { leakedPendingStopTokens.delete(token); return r.value === true; }
    if (lockClock.now() >= deadline) { noteLeakedPendingStopLock(lock, token, staleMs); return false; }
    lockClock.sleep(5);
  }
}
// #382 review: a release that timed out on guard contention must not leave a
// live owner's lock wedged. Remember it (making it stale to our own acquirers)
// and keep retrying the token-fenced cleanup off the critical path until done.
// #384: a TRANSIENT failure to read the lock token (EIO/EMFILE/EACCES…) must
// never be mistaken for "the lock is no longer ours" — that used to drop the
// token from the queue and abandon cleanup for the rest of the daemon's life.
// Only ENOENT means "gone"; any other read error keeps the token queued and the
// timer re-arms with bounded exponential backoff (never dropped permanently).
export const LEAKED_RETRY_BASE_MS = 50;
export const LEAKED_RETRY_MAX_MS = 5_000;
/** Backoff before retry pass `n` (0-based): base·2^n, capped. */
export function leakedRetryDelayMs(n) {
  return Math.min(LEAKED_RETRY_MAX_MS, LEAKED_RETRY_BASE_MS * 2 ** Math.min(Math.max(0, n), 20));
}
export const rawReadLockFile = (path) => readFileSync(path, 'utf8');
export let leakedLockFileRead = rawReadLockFile;
/** Test seam: replace the raw lock-file read used by leaked cleanup; returns a restore function. */
export function setLeakedLockTokenReader(fn) {
  const prev = leakedLockFileRead;
  leakedLockFileRead = typeof fn === 'function' ? fn : rawReadLockFile;
  return () => { leakedLockFileRead = prev; };
}
export function readOwnLockTokenStrict(path) {
  try { return leakedLockFileRead(path); } catch (err) { if (err?.code === 'ENOENT') return null; throw err; }
}
export let leakedRetryTimer = null;
export let leakedRetryFailures = 0;
export function scheduleLeakedRetry(fn, ms) {
  if (typeof lockClock.schedule === 'function') return lockClock.schedule(fn, ms);
  const t = setTimeout(fn, ms);
  t.unref?.();
  return t;
}
/** Test seam: cancel any armed leaked-cleanup retry timer (the queue is kept). */
export function cancelLeakedRetryTimer() {
  if (leakedRetryTimer && typeof lockClock.schedule !== 'function') clearTimeout(leakedRetryTimer);
  leakedRetryTimer = null;
}
export function noteLeakedPendingStopLock(lock, token, staleMs) {
  leakedPendingStopTokens.set(token, lock);
  if (leakedRetryTimer) return;
  leakedRetryFailures = 0;
  const tick = () => {
    leakedRetryTimer = null;
    const before = leakedPendingStopTokens.size;
    retryLeakedPendingStopLocks(staleMs);
    if (!leakedPendingStopTokens.size) { leakedRetryFailures = 0; return; }
    // Progress resets the backoff; a pass that cleaned nothing backs off further.
    leakedRetryFailures = leakedPendingStopTokens.size < before ? 0 : leakedRetryFailures + 1;
    leakedRetryTimer = scheduleLeakedRetry(tick, leakedRetryDelayMs(leakedRetryFailures));
  };
  leakedRetryTimer = scheduleLeakedRetry(tick, leakedRetryDelayMs(0));
}
/** True only when stat reports ENOENT; EACCES/EIO etc. ⇒ false (retain). Exported for tests. */
export function lockDirMissing(dir, stat = statSync) {
  try { stat(dir); return false; } catch (e) { return e?.code === 'ENOENT'; }
}
/** Retry every leaked own release (token-fenced, under the guard). Exported for tests. */
export function retryLeakedPendingStopLocks(staleMs = PENDING_STOP_LOCK_STALE_MS) {
  for (const [token, lock] of [...leakedPendingStopTokens]) {
    let r;
    try {
      r = withLockGuard(lock, staleMs, () => {
        // Throws on a transient read error ⇒ caught below ⇒ token stays queued.
        if (readOwnLockTokenStrict(lock) === token) rmSync(lock, { force: true });
        return true;
      });
    } catch {
      // Lock dir gone (home torn down) ⇒ nothing left to release. Only an
      // explicit ENOENT drops the token; any other stat error keeps it queued.
      if (lockDirMissing(dirname(lock))) leakedPendingStopTokens.delete(token);
      continue;
    }
    if (!r.busy) leakedPendingStopTokens.delete(token);
  }
  return leakedPendingStopTokens.size === 0;
}
// One bounded acquisition loop for every pending-stop lock user. Returns true
// when held. Only ENOENT (the lock vanished between EEXIST and our stat) is
// retried immediately; any other stat/removal error is treated as "not broken"
// and every retry honours the deadline, so a persistent EACCES or a directory
// squatting the lock path can never spin past `waitMs`.
// `onFail(reason, err)` (optional) reports WHY it returned false: 'contended'
// (a holder kept the lock past the deadline) or 'error' (a filesystem failure),
// so callers never misreport one as the other. `onBroke()` fires when this
// caller actually removed a stale lock (not when it vanished on its own).
export function acquirePendingStopLock(lock, token, opts = {}) {
  const { onFail, ...rest } = opts;
  const d = acquirePendingStopLockDiagnosed(lock, token, rest);
  if (!d.held && typeof onFail === 'function') {
    try { onFail(d.diagnosis === 'fs-error' ? 'error' : 'contended', d.diagnosis === 'fs-error' ? d.error : undefined); } catch { /* best effort */ }
  }
  // #386 review: the production callers use this boolean API — never let a
  // diagnosed filesystem error be silently reduced to `false`.
  if (!d.held && d.diagnosis === 'fs-error') getLogger().warn?.(describePendingStopLockFailure(lock, d));
  return d.held;
}
// #386: a failed acquisition is DIAGNOSED, so a filesystem error (EACCES,
// ENOENT on the lock dir, EIO, a directory squatting the lock path…) is never
// misreported as contention with a live holder. Returns
// `{ held, diagnosis, holder?, error? }` where diagnosis is one of:
//   'acquired'    — we hold the lock;
//   'live-holder' — a well-formed lock whose holder (pid + start) is alive;
//   'held'        — the lock exists and was not breakable (ownerless/aged-bound
//                   or a busy break guard) but its holder is not proven live;
//   'fs-error'    — a filesystem error prevented acquiring or inspecting the
//                   lock; `error` carries `{ code, op, message }`.
// The LAST observation before the deadline wins (a transient error that
// resolves into plain contention reports contention, and vice versa).
export function lockFsError(err, op, path) {
  return { code: err?.code ?? 'EUNKNOWN', op, path, message: String(err?.message ?? err) };
}
// #386 review: a busy break guard is contention only when the guard is a
// regular file; a directory (or an unstattable guard) is a filesystem error.
export function inspectLockGuardPath(guard) {
  let st;
  try { st = lstatSync(guard); } catch (err) {
    if (err?.code === 'ENOENT') return null;
    return { diagnosis: 'fs-error', error: lockFsError(err, 'stat', guard) };
  }
  if (!st.isFile()) return { diagnosis: 'fs-error', error: { code: 'EISDIR', op: 'stat', path: guard, message: `lock guard path is not a regular file: ${guard}` } };
  // #386 review: an unreadable regular guard is a filesystem error, not contention.
  try { readOwnLockTokenStrict(guard); } catch (err) { return { diagnosis: 'fs-error', error: lockFsError(err, 'read', guard) }; }
  return null;
}
export function inspectPendingStopLockHolder(lock, isOwnerAlive) {
  let st;
  try { st = lstatSync(lock); } catch (err) {
    if (err?.code === 'ENOENT') return null; // vanished: nobody holds it
    return { diagnosis: 'fs-error', error: lockFsError(err, 'stat', lock) };
  }
  if (!st.isFile()) {
    return { diagnosis: 'fs-error', error: { code: 'EISDIR', op: 'stat', path: lock, message: `lock path is not a regular file: ${lock}` } };
  }
  let token;
  try { token = readFileSync(lock, 'utf8'); } catch (err) {
    if (err?.code === 'ENOENT') return null;
    return { diagnosis: 'fs-error', error: lockFsError(err, 'read', lock) };
  }
  const pid = pendingStopLockOwnerPid(token);
  const start = pendingStopLockOwnerStart(token);
  const holder = { pid, token };
  if (pid != null && !isTornPendingStopLockToken(token) && !leakedPendingStopTokens.has(token)) {
    let alive = false;
    if (pid === process.pid) {
      const mine = ownPidStartToken();
      alive = !(start != null && mine != null && start !== mine);
    } else {
      try { alive = isOwnerAlive(pid, start) === true; } catch { alive = false; }
    }
    if (alive) return { diagnosis: 'live-holder', holder };
  }
  return { diagnosis: 'held', holder };
}
export function acquirePendingStopLockDiagnosed(lock, token, { waitMs, staleMs, isOwnerAlive = isLockHolderAlive, onBroke } = {}) {
  if (leakedPendingStopTokens.size) retryLeakedPendingStopLocks(staleMs);
  const deadline = lockClock.now() + Math.max(0, waitMs);
  let last = { diagnosis: 'held' };
  for (;;) {
    let r;
    try {
      r = withLockGuard(lock, staleMs, () => {
        // #382: publish atomically (temp + link) so the lock is never observed
        // empty or torn — a failed write leaves only our temp file, removed.
        if (publishTokenFile(lock, token)) return true;
        throw Object.assign(new Error('pending-stop lock held'), { code: 'EEXIST' });
      }, isOwnerAlive);
    } catch (err) {
      if (err?.code !== 'EEXIST') {
        // Publishing the guard or the lock failed for a filesystem reason —
        // an error, never contention.
        return { held: false, diagnosis: 'fs-error', error: lockFsError(err, 'publish', lock) };
      }
      r = { busy: false, value: false };
    }
    if (r.value === true) return { held: true, diagnosis: 'acquired' };
    if (r.busy) {
      // #386 review: a filesystem error on the reclaim/takeover path is an
      // error, never contention.
      last = r.fsError
        ? { diagnosis: 'fs-error', error: lockFsError(r.fsError.err, 'reclaim', r.fsError.path) }
        : inspectLockGuardPath(`${lock}.break`) ?? { diagnosis: 'held', holder: null, guardBusy: true };
    } else {
      let broke = false;
      let vanished = false;
      let breakErr = null;
      try { broke = breakStalePendingStopLock(lock, staleMs, { isOwnerAlive }) === true; } catch (err) {
        vanished = err?.code === 'ENOENT';
        if (!vanished) breakErr = err;
      }
      if (broke && typeof onBroke === 'function') { try { onBroke(); } catch { /* best effort */ } }
      broke = broke || vanished;
      if (broke && lockClock.now() < deadline) continue;
      // #386 review: a stale-lock removal error takes precedence over holder
      // inspection for this attempt (a later acquisition can still supersede it).
      if (breakErr) last = { diagnosis: 'fs-error', error: lockFsError(breakErr, 'break', lock) };
      else {
        const seen = inspectPendingStopLockHolder(lock, isOwnerAlive);
        if (seen) last = seen;
      }
    }
    if (lockClock.now() >= deadline) return { held: false, ...last };
    lockClock.sleep(10);
  }
}
/** Human-readable one-liner for an acquisition diagnosis (#386). */
export function describePendingStopLockFailure(lock, d) {
  if (d?.diagnosis === 'fs-error') return `pending-stop lock ${lock}: filesystem error ${d.error?.code} during ${d.error?.op}: ${d.error?.message}`;
  if (d?.diagnosis === 'live-holder') return `could not acquire the pending-stop lock ${lock}: held by live pid ${d.holder?.pid}`;
  return `could not acquire the pending-stop lock ${lock}: lock held${d?.guardBusy ? ' (break guard busy)' : ''}`;
}
// Runs `fn` ONLY while holding the lock. If the lock cannot be acquired within
// `waitMs`, `fn` is NOT run (no unowned mutation of the shared record); instead
// `onTimeout(diagnosis)` runs (default: throw) so callers can preserve their
// intent without touching the shared file. #386: a FILESYSTEM error is reported
// as an error, not contention — `onError(diagnosis)` runs when given (else
// `onTimeout`, so intent preservation still happens), and the default throw
// carries `code: 'ELOCKFS'` + the underlying `cause` code instead of the
// contention message.
export function withPendingStopLock(fn, { waitMs = PENDING_STOP_LOCK_WAIT_MS, staleMs = PENDING_STOP_LOCK_STALE_MS, onTimeout, onError } = {}) {
  const lock = `${getSupervisorPendingStopFile()}.lock`;
  try { mkdirSync(dirname(lock), { recursive: true }); } catch { /* surfaced below */ }
  const token = pendingStopLockToken();
  const d = acquirePendingStopLockDiagnosed(lock, token, { waitMs, staleMs });
  if (!d.held) {
    if (d.diagnosis === 'fs-error') {
      getLogger().warn?.(describePendingStopLockFailure(lock, d));
      if (typeof onError === 'function') return onError(d);
      if (typeof onTimeout === 'function') return onTimeout(d);
      throw Object.assign(new Error(describePendingStopLockFailure(lock, d)), { code: 'ELOCKFS', diagnosis: d });
    }
    if (typeof onTimeout === 'function') return onTimeout(d);
    throw Object.assign(new Error(describePendingStopLockFailure(lock, d)), { code: 'ELOCKHELD', diagnosis: d });
  }
  try { return fn(); } finally {
    releasePendingStopLock(lock, token, { staleMs });
  }
}
// Independent intent records: when the lock cannot be acquired, a stop is
// preserved in its own uniquely-named file (never a shared read/modify/write).
// Readers merge them monotonically with the main record, so no stop is lost.
export const PENDING_STOP_INTENT_PREFIX = `${SUPERVISOR_PENDING_STOP_FILE}.intent.`;
export function listPendingStopIntents() {
  // Sorted by name: names lead with a zero-padded timestamp, so the EARLIEST
  // recorded signal is merged first (first signal wins, as with the old record).
  try { return readdirSync(getStateHome()).filter((f) => f.startsWith(PENDING_STOP_INTENT_PREFIX) && f.endsWith('.json')).sort().map((f) => join(getStateHome(), f)); } catch { return []; }
}
export let pendingStopIntentSeq = 0;
export function writePendingStopIntent({ successorPid, signal = 'SIGTERM', force = true, predecessorPid = null, clearFleet = false } = {}) {
  const target = join(getStateHome(), `${PENDING_STOP_INTENT_PREFIX}${String(lockClock.now()).padStart(15, '0')}.${String(++pendingStopIntentSeq).padStart(6, '0')}.${process.pid}.${Math.random().toString(36).slice(2)}.json`);
  const tmp = `${target}.tmp`;
  try {
    mkdirSync(getStateHome(), { recursive: true });
    writeFileSync(tmp, JSON.stringify({ successorPid, predecessorPid, signal, force: force !== false, clearFleet: clearFleet === true, at: new Date().toISOString() }), { mode: 0o600 });
    renameSync(tmp, target);
    return target;
  } catch (err) {
    // #386: an intent publication failure is a filesystem error — warn, never silent.
    try { getLogger().warn?.(`pending-stop intent ${target}: filesystem error ${err?.code ?? 'EUNKNOWN'} during publish: ${err?.message ?? err}`); } catch { /* best effort */ }
    try { rmSync(tmp, { force: true }); } catch { /* best effort */ }
    return null;
  }
}
export function recordSupervisorPendingStop(opts = {}) {
  if (!Number.isInteger(opts.successorPid) || opts.successorPid <= 0) return false;
  // #373 review: EVERY writer records its stop as an independent, uniquely
  // named intent file — there is no shared read/modify/write at all, so no
  // lock race (stale-lock break, release, re-acquire) can ever lose a
  // clear-fleet or force record. Readers merge intents monotonically.
  const intent = writePendingStopIntent(opts);
  const ok = !!intent;
  // #376 review: never publish an actionable legacy mirror for a stop whose
  // intent could not be written — the caller reports it NOT persisted (a
  // socket stop is refused), so the mirror must not act on it either.
  if (!ok) return false;
  // #373 review (mixed-version handover): a predecessor still running the
  // pre-#373 code reads ONLY the legacy `supervisor-stop-pending.json`, never
  // the intent files. Mirror the stop into that legacy record too (merged
  // monotonically, same shape the old reader parses) so its rollback still
  // sees a stop this successor accepted.
  // #376: the mirror is no longer fire-and-forget. A STALE lock (owner pid gone
  // or older than the stale bound) is broken; a HELD lock is waited on only for
  // a short bound. If the legacy record still cannot be written the stop is
  // reported as NOT persisted (false), so the caller never acknowledges it
  // across the handover: a socket stop is refused (guardHandoffStop) and a
  // signal-path stop proceeds locally without counting on the rollback.
  const mirrored = mirrorLegacyPendingStop(opts);
  // #376 review: a REFUSED socket stop (retractOnMirrorFailure) must not stay
  // actionable — retract only the intent this call wrote, so earlier accepted
  // stops and signal-path recovery intents are preserved.
  if (ok && !mirrored && opts.retractOnMirrorFailure === true) { try { rmSync(intent, { force: true }); } catch { /* best effort */ } }
  return ok && mirrored;
}
export const LEGACY_MIRROR_LOCK_WAIT_MS = 250;
// Observability for the contended (live-holder) mirror path: a counter plus an
// optional hook the daemon points at its log, so tests can prove contention
// was really exercised rather than passing on the uncontended path.
export let legacyMirrorContendedCount = 0;
export let legacyMirrorContendedHook = null;
export function legacyPendingStopMirrorContentions() { return legacyMirrorContendedCount; }
export function setLegacyPendingStopMirrorContendedHook(fn) { legacyMirrorContendedHook = typeof fn === 'function' ? fn : null; }
// Same for the RECOVERY path: fires only when the mirror itself broke a stale
// (dead-owner or aged) lock, so a test can prove legacy-mirror lock recovery
// ran rather than some other actor having cleaned the lock up first.
export let legacyMirrorErrorCount = 0;
export let legacyMirrorErrorHook = null;
export function legacyPendingStopMirrorErrors() { return legacyMirrorErrorCount; }
export function setLegacyPendingStopMirrorErrorHook(fn) { legacyMirrorErrorHook = typeof fn === 'function' ? fn : null; }
export let legacyMirrorRecoveredCount = 0;
export let legacyMirrorRecoveredHook = null;
export function legacyPendingStopMirrorRecoveries() { return legacyMirrorRecoveredCount; }
export function setLegacyPendingStopMirrorRecoveredHook(fn) { legacyMirrorRecoveredHook = typeof fn === 'function' ? fn : null; }
export function mirrorLegacyPendingStop({ successorPid, signal = 'SIGTERM', force = true, predecessorPid = null, clearFleet = false } = {}, { waitMs = LEGACY_MIRROR_LOCK_WAIT_MS, staleMs = PENDING_STOP_LOCK_STALE_MS, isOwnerAlive = isLockHolderAlive, beforePublish } = {}) {
  if (!Number.isInteger(successorPid) || successorPid <= 0) return false;
  const target = getSupervisorPendingStopFile();
  const lock = `${target}.lock`;
  const token = pendingStopLockToken();
  try { mkdirSync(dirname(lock), { recursive: true }); } catch { /* surfaced by open */ }
  const onBroke = () => { legacyMirrorRecoveredCount++; try { legacyMirrorRecoveredHook?.(successorPid); } catch { /* best effort */ } };
  let failReason = null;
  let failErr = null;
  const onFail = (reason, err) => { failReason = reason; failErr = err ?? null; };
  if (!acquirePendingStopLock(lock, token, { waitMs, staleMs, isOwnerAlive, onBroke, onFail })) {
    // Only CONFIRMED contention (a live holder outlasted the wait) counts as
    // contention; a filesystem failure is reported separately.
    if (failReason === 'contended') {
      legacyMirrorContendedCount++;
      try { legacyMirrorContendedHook?.(successorPid); } catch { /* best effort */ }
    } else {
      legacyMirrorErrorCount++;
      try { legacyMirrorErrorHook?.(successorPid, failErr); } catch { /* best effort */ }
    }
    return false;
  }
  const tmp = `${target}.${process.pid}.${lockClock.now()}.tmp`;
  try {
    let prev = null;
    try { prev = JSON.parse(readFileSync(target, 'utf8')); } catch { /* absent/unreadable */ }
    const same = !!prev && prev.successorPid === successorPid && prev.predecessorPid === predecessorPid;
    const rec = {
      successorPid,
      predecessorPid,
      signal: same && typeof prev.signal === 'string' ? prev.signal : signal,
      force: force !== false || (same && prev.force !== false),
      clearFleet: clearFleet === true || (same && prev.clearFleet === true),
      at: new Date().toISOString(),
    };
    writeFileSync(tmp, JSON.stringify(rec), { mode: 0o600 });
    if (typeof beforePublish === 'function') beforePublish();
    // Fenced publish: only while our lock is still ours (checked under the
    // guard that breakers/acquirers also take). A displaced writer refuses.
    const pubDeadline = lockClock.now() + Math.max(0, waitMs);
    for (;;) {
      const r = withLockGuard(lock, staleMs, () => {
        if (readLockToken(lock) !== token) return false;
        renameSync(tmp, target);
        return true;
      });
      if (!r.busy) { if (r.value !== true) { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } } return r.value === true; }
      if (lockClock.now() >= pubDeadline) { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } return false; }
      lockClock.sleep(5);
    }
  } catch (err) {
    // #386: a failure to PUBLISH the record (write/rename of the temp file, or
    // the guard publish) while we hold the lock is a filesystem error — warn
    // and count it as an error, never as contention.
    legacyMirrorErrorCount++;
    try { getLogger().warn?.(`pending-stop legacy mirror ${target}: filesystem error ${err?.code ?? 'EUNKNOWN'} during publish: ${err?.message ?? err}`); } catch { /* best effort */ }
    try { legacyMirrorErrorHook?.(successorPid, err); } catch { /* best effort */ }
    try { rmSync(tmp, { force: true }); } catch { /* best effort */ }
    return false;
  } finally {
    releasePendingStopLock(lock, token, { staleMs });
  }
}
/**
 * #376: a stop whose handoff intent could not be persisted (e.g. the legacy
 * mirror lock is held) must not rely on the predecessor's rollback reading it.
 * Abort the handover by signalling the predecessor directly: a repeat-safe
 * (post-#367) predecessor performs the stop; a legacy one either runs its
 * unconsumed `once` handler or takes the default action and exits — either way
 * it cannot roll back and recreate the fleet. Returns true when delivered.
 */
// #376 review: under a service anchor the stop goes to the ANCHOR, not the
// predecessor directly: the anchor latches `stopping`, forwards the signal to
// every daemon child and treats a child killed by it as stopped (not crashed),
// so the service's crash-restart policy cannot bring the fleet back.
export function abortHandoverWithStop({ predecessorPid, signal = 'SIGTERM', log = () => {}, kill = (pid, sig) => process.kill(pid, sig), env = process.env, ppid = process.ppid } = {}) {
  if (!Number.isInteger(predecessorPid) || predecessorPid <= 0 || predecessorPid === process.pid) return false;
  const anchorPid = Number(env?.[SUPERVISOR_ANCHOR_PID_ENV]);
  if (Number.isInteger(anchorPid) && anchorPid > 0 && anchorPid === ppid && anchorPid !== process.pid) {
    try {
      kill(anchorPid, signal);
      log(`upgrade handoff: could not persist the stop intent — aborting the handover, sent ${signal} to service anchor pid ${anchorPid} (forwards to predecessor pid ${predecessorPid})`);
      return true;
    } catch (err) {
      log(`upgrade handoff: could not signal service anchor pid ${anchorPid}: ${err?.message || err} — signalling predecessor directly`);
    }
  }
  try {
    kill(predecessorPid, signal);
    log(`upgrade handoff: could not persist the stop intent — aborting the handover, sent ${signal} to predecessor pid ${predecessorPid}`);
    return true;
  } catch (err) {
    log(`upgrade handoff: could not persist the stop intent and could not signal predecessor pid ${predecessorPid}: ${err?.message || err}`);
    return false;
  }
}
/**
 * #373 review: during an open handoff (this daemon is the successor and its
 * predecessor is alive) a socket `stop` is only safe to acknowledge once its
 * intent is durable on disk; otherwise a rollback could recreate the fleet.
 * Returns `{ ok: true }` when no handoff is open or the intent persisted, and
 * `{ ok: false, error }` when the write failed — the caller must then refuse
 * the stop without latching shutdown or erasing the fleet.
 */
export function guardHandoffStop({ predecessorPid, selfPid, isAlive, record, force, clearFleet }) {
  if (predecessorPid == null || predecessorPid === selfPid || !isAlive(predecessorPid)) return { ok: true, persisted: false };
  let ok = false;
  try { ok = record({ successorPid: selfPid, signal: 'SIGTERM', force, predecessorPid, clearFleet, retractOnMirrorFailure: true }) === true; } catch { ok = false; }
  if (ok) return { ok: true, persisted: true };
  return { ok: false, error: `could not persist the stop intent during the daemon upgrade handoff (predecessor pid ${predecessorPid} still alive) — stop refused so a rollback cannot recreate the fleet; retry once the handoff completes` };
}
/** The recorded stop for `successorPid` (null when none / another pid's / unreadable). */
// When `predecessorPid` is given the record must also name it: a stale record
// (left by an earlier handover that never reached its clear) cannot match a
// later handover just because the OS reused the successor's pid.
export function readSupervisorPendingStop(successorPid, { predecessorPid } = {}) {
  const SIGS = ['SIGTERM', 'SIGINT', 'SIGHUP'];
  let out = null;
  for (const file of [getSupervisorPendingStopFile(), ...listPendingStopIntents()]) {
    let rec;
    try { rec = JSON.parse(readFileSync(file, 'utf8')); } catch { continue; }
    if (!rec || rec.successorPid !== successorPid) continue;
    if (predecessorPid !== undefined && rec.predecessorPid !== predecessorPid) continue;
    const r = { signal: SIGS.includes(rec.signal) ? rec.signal : 'SIGTERM', force: rec.force !== false, clearFleet: rec.clearFleet === true };
    // Monotonic merge: main record's signal first, force/clearFleet sticky.
    out = out ? { signal: out.signal, force: out.force || r.force, clearFleet: out.clearFleet || r.clearFleet } : r;
  }
  return out;
}
/** Remove the record; with `successorPid`, only when it is that successor's. */
export function clearSupervisorPendingStop(opts = {}) {
  // Intent files are uniquely named (no shared RMW), so they are safe to clear
  // without the lock; the shared main record is only removed while owned.
  clearPendingStopIntents(opts);
  return clearLegacyPendingStopFenced(opts);
}
// #379 review: the shared-record clear is FENCED exactly like the mirror
// publish — the ownership check and the rm run together under the `.break`
// guard (bounded retry while busy), so a clearer whose lock aged past stale
// and was replaced can never delete a NEWER writer's legacy stop record.
// `afterCheck` is a test seam (runs between the successor check and the rm).
export function clearLegacyPendingStopFenced({ successorPid } = {}, { waitMs = PENDING_STOP_LOCK_WAIT_MS, staleMs = PENDING_STOP_LOCK_STALE_MS, isOwnerAlive = isLockHolderAlive, afterCheck } = {}) {
  const target = getSupervisorPendingStopFile();
  const lock = `${target}.lock`;
  try { mkdirSync(dirname(lock), { recursive: true }); } catch { /* surfaced by open */ }
  const token = pendingStopLockToken();
  if (!acquirePendingStopLock(lock, token, { waitMs, staleMs, isOwnerAlive })) return false;
  try {
    const deadline = lockClock.now() + Math.max(0, waitMs);
    for (;;) {
      let r;
      try {
        r = withLockGuard(lock, staleMs, () => {
          if (readLockToken(lock) !== token) return false;
          if (successorPid !== undefined) {
            let rec = null;
            try { rec = JSON.parse(readFileSync(target, 'utf8')); } catch { /* unreadable/absent */ }
            if (rec && rec.successorPid !== successorPid) return false;
          }
          if (typeof afterCheck === 'function') afterCheck();
          if (readLockToken(lock) !== token) return false;
          rmSync(target, { force: true });
          return true;
        }, isOwnerAlive);
      } catch { return false; }
      if (!r.busy) return r.value === true;
      if (lockClock.now() >= deadline) return false;
      lockClock.sleep(5);
    }
  } finally {
    releasePendingStopLock(lock, token, { staleMs });
  }
}
export function clearPendingStopIntents({ successorPid } = {}) {
  for (const file of listPendingStopIntents()) {
    if (successorPid !== undefined) {
      let rec = null;
      try { rec = JSON.parse(readFileSync(file, 'utf8')); } catch { /* unreadable */ }
      if (rec && rec.successorPid !== successorPid) continue;
    }
    try { rmSync(file, { force: true }); } catch { /* best effort */ }
  }
}
export function clearSupervisorState() {
  const file = getSupervisorStateFile();
  try { if (existsSync(file)) rmSync(file); } catch { /* best effort */ }
}

/**
 * Normalize a desired-fleet record list (#351): keep only well-formed
 * `{id, profile, args}` entries with a valid, unique id. Pure.
 */
export function normalizeFleetRecords(list) {
  const out = [];
  const seen = new Set();
  for (const r of Array.isArray(list) ? list : []) {
    if (!r || typeof r.id !== 'string' || !isValidWorkerName(r.id) || seen.has(r.id)) continue;
    if (typeof r.profile !== 'string' || !r.profile) continue;
    seen.add(r.id);
    out.push({ id: r.id, profile: r.profile, args: Array.isArray(r.args) ? r.args.filter((a) => typeof a === 'string') : [] });
  }
  return out;
}

/** The persisted desired fleet (#351) — [] when absent/unreadable. */
export function readFleetState() {
  const file = getSupervisorFleetFile();
  if (!existsSync(file)) return [];
  try {
    const doc = JSON.parse(readFileSync(file, 'utf-8'));
    return normalizeFleetRecords(doc && doc.workers);
  } catch {
    return [];
  }
}

/** Atomically write the desired fleet (#351), owner-only like supervisor.json. */
export function writeFleetState(workers) {
  mkdirSync(getStateHome(), { recursive: true });
  const target = getSupervisorFleetFile();
  const tmp = `${target}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmp, JSON.stringify({ version: 1, workers: normalizeFleetRecords(workers) }, null, 2), { mode: 0o600 });
  try { renameSync(tmp, target); }
  catch (err) { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } throw err; }
}

/**
 * #351 review: a daemon started before fleet.json existed never writes it and
 * ignores `keepFleet`, so seed the desired fleet from its live descriptor
 * before stopping it. No-op when a fleet record already exists.
 */
export function seedFleetFromLegacyDaemon(running) {
  try {
    if (existsSync(getSupervisorFleetFile())) return false;
    const list = (running && Array.isArray(running.workers) ? running.workers : [])
      .filter((w) => w && w.removeOnExit !== true && w.stopping !== true);
    const recs = normalizeFleetRecords(list);
    if (recs.length === 0) return false;
    writeFleetState(recs);
    return true;
  } catch { return false; }
}

/** Erase the desired fleet — ONLY on an explicit stop/uninstall (#351). */
export function clearFleetState() {
  try { rmSync(getSupervisorFleetFile(), { force: true }); } catch { /* best effort */ }
}

/**
 * #351 review: a SIGTERMed daemon may still run one routine persist() (or its
 * shutdown snapshot) AFTER an explicit stop/uninstall cleared fleet.json. Wait
 * (bounded) for the daemon pid to exit, then clear again. Returns true when the
 * daemon is gone (fleet cleared), false when it is still alive at the deadline.
 * Shared by the forced-stop fallback and both service uninstall paths.
 */
export async function clearFleetAfterDaemonExit(daemonPid, opts = {}) {
  const isAlive = opts.isAlive || isPidAlive;
  const sleep = opts.sleep || ((ms) => new Promise((r) => setTimeout(r, ms)));
  const now = opts.now || Date.now;
  const timeoutMs = opts.timeoutMs ?? 30_000;
  const pollMs = opts.pollMs ?? 150;
  const pid = Number(daemonPid);
  if (Number.isInteger(pid) && pid > 0) {
    const deadline = now() + timeoutMs;
    while (isAlive(pid) && now() < deadline) await sleep(pollMs);
    if (isAlive(pid)) {
      clearFleetState();
      if (opts.logger) opts.logger.warn(`Supervisor daemon (pid ${pid}) is still running; it may rewrite the desired fleet (fleet.json). Run \`c8ctl nano supervisor stop\` to stop it and clear the fleet again.`);
      return false;
    }
  }
  clearFleetState();
  return true;
}

/**
 * The canonical daemon-descriptor field set — the single source of truth for the
 * daemon object embedded in the persisted state (`persist()`), the socket
 * `status` frame (`statusFrame()`), and the socket-unreachable fallback
 * (`statusFromState()`). Routing all three through here guarantees no field
 * (e.g. `version`, `logFile`) can be added to one builder but silently dropped by
 * another, which is exactly how earlier rounds lost `version` and then `logFile`.
 */
export function supervisorDaemonDescriptor({ pid, startedAt, version, socket, logFile, repeatStopSafe }) {
  // #367 review: `repeatStopSafe` advertises that this daemon's stop handlers
  // are persistent (`process.on`) and idempotent, so a duplicate stop signal is
  // harmless. A booting successor forwards a stop to its predecessor ONLY when
  // the predecessor advertised it: a legacy daemon registered `process.once`,
  // so a second signal would hit the default action and kill it mid-handover.
  // Passed through (never defaulted) so a legacy state file synthesized via
  // `statusFromState` cannot be mis-stamped as repeat-safe.
  return { pid, startedAt, version, socket, logFile, ...(repeatStopSafe === true ? { repeatStopSafe: true } : {}) };
}

/**
 * Synthesize a `status`-shaped object from a persisted state file — the inverse
 * of `stateFromStatus`. Used by `supervisor status` when the daemon pid is alive
 * but its control socket is temporarily unreachable, so the fallback render must
 * carry every persisted daemon field (including `version`) to meet the feature's
 * visibility guarantee.
 */
export function statusFromState(running) {
  return {
    daemon: supervisorDaemonDescriptor(running),
    // #309: the persisted `upgrade` block rides the fallback render too — a
    // mid-handoff daemon whose socket is briefly unreachable must still show
    // the roll (same visibility guarantee as `version`/`logFile` above).
    ...(running && running.upgrade && typeof running.upgrade === 'object' ? { upgrade: running.upgrade } : {}),
    workers: (running.workers || []).map((w) => summarizeSupervisorWorker(w)),
  };
}

/** How to re-invoke the c8ctl CLI to spawn the daemon + `work` children. */
export function c8ctlInvocation() {
  const entry = process.env.C8CTL_NANO_ENTRY || process.argv[1];
  return { exec: process.execPath, entry };
}

export function supervisorDaemonLogFile() {
  return join(getSupervisorLogDir(), 'daemon.log');
}

export function supervisorWorkerLogFile(id) {
  return join(getSupervisorLogDir(), `worker-${String(id).replace(/[^\w.#-]/g, '_')}.log`);
}

export function waitForChildExit(child, timeoutMs) {
  return new Promise((resolve) => {
    if (!child || child.exitCode !== null || child.signalCode !== null) return resolve();
    let done = false;
    // #202: a null/undefined timeout means WAIT INDEFINITELY (graceful drain) —
    // no timer is armed, so we only resolve when the child actually exits.
    const t = timeoutMs == null ? null : setTimeout(() => finish(), timeoutMs);
    // `finish` ALWAYS removes the `exit` listener, including the timeout path:
    // `child.once` only self-removes when the event fires, so a timed-out wait
    // would otherwise leave its listener attached. The readiness poll calls this
    // ~every 100ms for up to 30s, so a leaked listener per poll accumulates
    // hundreds on a long-lived child — a `MaxListenersExceededWarning` plus
    // retained closures (#253 review).
    function finish() {
      if (done) return;
      done = true;
      if (t) clearTimeout(t);
      child.removeListener('exit', finish);
      resolve();
    }
    child.once('exit', finish);
  });
}

/**
 * #338 review: unlink `socketPath` only if it is absent or DEFINITIVELY dead,
 * and only if — re-checked synchronously in the same tick as the unlink — it
 * still names the exact file identity (dev/ino + ctime/birthtime + type) that was probed. A successor that unlinks the
 * dead file and binds a fresh live listener while `probe()` is pending is
 * never deleted. Returns 'absent' | 'unlinked' | 'alive' | 'replaced' |
 * 'aborted' | 'error'.
 */
// #338 review: a path identity that a RE-CREATED file cannot share. dev/ino
// alone is defeated by inode reuse (the successor unlinks the dead file and
// binds; ext4/tmpfs often hand back the just-freed ino), so also compare the
// change/birth times (nanosecond precision) and the file type.
export function socketPathIdentity(st) {
  return { dev: st.dev, ino: st.ino, ctimeNs: String(st.ctimeNs), birthtimeNs: String(st.birthtimeNs), sock: st.isSocket() };
}
export function sameSocketPathIdentity(a, b) {
  return !!(a && b && a.dev === b.dev && a.ino === b.ino && a.ctimeNs === b.ctimeNs && a.birthtimeNs === b.birthtimeNs && a.sock === b.sock);
}
export async function reclaimDeadSocketPath(socketPath, probe, aborted = () => false) {
  let probed = null;
  try { const st0 = lstatSync(socketPath, { bigint: true }); probed = socketPathIdentity(st0); } catch (err) { if (err && err.code !== 'ENOENT') return 'error'; }
  if (probed && (await probe()) !== 'dead') return 'alive';
  if (aborted()) return 'aborted';
  let now = null;
  try { const st1 = lstatSync(socketPath, { bigint: true }); now = socketPathIdentity(st1); } catch (err) { if (err && err.code !== 'ENOENT') return 'error'; }
  if (!now) return 'absent';
  if (!sameSocketPathIdentity(now, probed)) return 'replaced';
  try { rmSync(socketPath, { force: true }); } catch { /* ignore */ }
  return 'unlinked';
}
