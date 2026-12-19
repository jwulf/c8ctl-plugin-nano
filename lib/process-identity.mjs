// process-identity: helpers shared by the work harness, supervisor and workforce. Moved from c8ctl-plugin.js.

import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { platform as osPlatform } from 'node:os';

// A process-start fingerprint for `pid`, used to defeat PID reuse: a recorded
// owner is only "the same process" if the PID is alive AND its start token still
// matches. Best-effort + cross-platform: Linux reads field 22 (starttime) from
// `/proc/<pid>/stat`; elsewhere (macOS/BSD) it shells out to `ps -o lstart=`.
// Returns null when neither source is available — callers treat a null/absent
// token conservatively (cannot prove reuse ⇒ never reclaim).
export function pidStartToken(pid = process.pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf-8');
    // comm (field 2) is parenthesised and may itself contain spaces/parens, so
    // split AFTER the last ')'. starttime is overall field 22 ⇒ index 19 of the
    // remaining whitespace-separated fields.
    const rparen = stat.lastIndexOf(')');
    if (rparen !== -1) {
      const rest = stat.slice(rparen + 2).trim().split(/\s+/);
      const starttime = rest[19];
      if (starttime && /^\d+$/.test(starttime)) return `lx:${starttime}`;
    }
  } catch { /* not Linux / no procfs */ }
  try {
    // #382 review: `lstart` is rendered in the caller's timezone/locale, so pin
    // both (UTC, C locale) and tag the normalized format `psu:` so it is never
    // compared against a legacy, zone-dependent `ps:` token.
    const out = execFileSync('ps', ['-o', 'lstart=', '-p', String(pid)], {
      encoding: 'utf-8', timeout: 5_000, env: { ...process.env, TZ: 'UTC', LC_ALL: 'C', LANG: 'C' },
    }).trim();
    if (out) return `psu:${out}`;
  } catch { /* best effort */ }
  return null;
}

// Compare a recorded start token with a fresh one: 'same' | 'different' |
// 'unknown'. Tokens of different schemes (e.g. a legacy zone-dependent `ps:`
// vs normalized `psu:`, or `lx:` vs `ps*`) are INCOMPARABLE ⇒ 'unknown', so a
// format change can never masquerade as PID reuse.
export function compareStartTokens(recorded, current) {
  if (recorded == null || current == null) return 'unknown';
  const scheme = (t) => { const i = String(t).indexOf(':'); return i === -1 ? '' : String(t).slice(0, i); };
  if (scheme(recorded) !== scheme(current) || scheme(recorded) === 'ps') return 'unknown';
  return recorded === current ? 'same' : 'different';
}


/**
 * Self-terminate a supervised worker if its parent daemon dies *ungracefully*.
 *
 * The daemon reaps its `nano work` children on a clean stop/SIGTERM/SIGINT (see
 * `shutdown`). But a `SIGKILL`, a crash, or the daemon's host process being
 * force-killed cannot run that path, and the children — spawned attached, with
 * no controlling TTY — would otherwise survive forever as orphans reparented to
 * init (ppid 1). That is exactly how a test/agent run that force-kills its
 * supervisor leaks a whole idle worker fleet.
 *
 * The watchdog closes that gap from the child's side. The parent to watch is the
 * daemon pid the spawn recorded (`parentPid`, forwarded via
 * NANO_SUPERVISOR_DAEMON_PID) rather than a late `process.ppid` sample: a worker
 * whose ~async startup (an 8k-line dynamic import) is outrun by the daemon's
 * death is *already* reparented to init by the time it arms, so a bare
 * `process.ppid` read would miss the very race that leaks. Given the known pid,
 * the worker self-reaps whenever it is reparented away from it OR that pid is
 * gone — and does so *immediately* if it was orphaned during its own startup.
 *
 * The poll timer is unref'd so it never keeps an otherwise-idle worker alive;
 * the real work loop (or, in tests, an explicit keep-alive) holds the event loop
 * open while the worker is meant to run.
 *
 * Unix-only: reparent-to-init is a POSIX semantic; Windows job objects are the
 * equivalent lifecycle tie and are out of scope here (matching the daemon's
 * other `win32` guards). Returns a canceller so callers/tests can stop it.
 *
 * Rolling daemon hot-upgrade (issue #309): `retargetToPid` re-arms the SAME
 * watchdog installation at a NEW daemon pid — the successor daemon the old one
 * is handing the fleet to. Without it the swap is impossible: the old daemon
 * exits once the successor owns the socket, the worker reparents to init, and
 * an un-retargeted watchdog would read exactly that as "daemon died
 * ungracefully" and self-reap — killing every in-flight job mid-upgrade, the
 * precise outcome the rolling replace exists to avoid. The retarget is safe
 * against a stale signal because the watched pid is only ever advanced to the
 * successor the CURRENT daemon named (via NANO_SUPERVISOR_UPGRADE_PID, set by
 * the CLI that spawned it); a SIGUSR2 with no upgrade in flight keeps the
 * legacy graceful-drain semantics (the caller branches on the env var, not
 * here). No-op on win32 / when the pid is invalid; returns whether the
 * retarget landed.
 * @param {Record<string, any>} [opts]
 * @returns {any} a stop function carrying `watchedPid` and `retarget(pid)`
 */
export function installParentDeathWatchdog({ intervalMs = 2000, parentPid, onOrphan, readPpid } = {}) {
  if (osPlatform() === 'win32') return () => {};
  // `readPpid` is an injectable seam (defaults to the live value) so the pid-1
  // container case — which a normal test process can't reproduce, since its own
  // ppid is never 1 — is unit-testable.
  const ppid = typeof readPpid === 'function' ? readPpid : () => process.ppid;
  // Prefer the daemon pid the spawn recorded (`explicit`); fall back to the
  // current parent. An explicit pid is authoritative even if it is 1 — the
  // daemon may legitimately run as PID 1 (a container entrypoint) — so we must
  // NOT treat that as "orphaned". A *fallback* ppid of 1, by contrast, means we
  // were already reparented to init with no daemon left to watch.
  const explicit = Number.isInteger(parentPid) && parentPid > 0;
  // `watched` is deliberately MUTABLE: a rolling daemon upgrade (#309) retargets
  // it at the successor daemon's pid the moment the old daemon hands over, so
  // the watchdog keeps guarding the worker across the swap instead of reading
  // the (expected) reparent-to-init as an orphan event and self-reaping.
  let watched = explicit ? parentPid : ppid();
  // #309: after a retarget, the ppid leg changes meaning. The old daemon exits
  // on purpose once the successor owns the socket, so this worker reparents to
  // init — and that is the EXPECTED end state, not an orphan event. From the
  // retarget on, only the SUCCESSOR's death orphans the worker (the ppid leg
  // would fire immediately and forever on the already-reparented worker).
  let retargeted = false;
  // #309 review (rollback): the guard state BEFORE the latest retarget. If the
  // successor dies mid-handoff while the predecessor is still alive (it rolls
  // back and keeps the fleet), the worker must fall back to guarding the
  // predecessor instead of self-reaping an in-flight job. Once the predecessor
  // has exited too, both are gone and the worker is genuinely orphaned.
  let fallback = null;
  const orphaned = typeof onOrphan === 'function' ? onOrphan : () => process.exit(0);
  const isOrphan = () => {
    // Reparented away from the daemon (typically to init, pid 1) → orphaned.
    // Skipped after an upgrade retarget: the reparent to init IS the handoff.
    if (!retargeted && ppid() !== watched) return true;
    // The watched daemon is gone (ESRCH ⇒ gone; EPERM ⇒ alive but not ours to
    // signal). After an upgrade retarget this is the ONLY orphan signal — the
    // ppid leg above is skipped (the reparent to init is expected), so the
    // worker self-reaps exactly when the SUCCESSOR daemon dies.
    const alive = (pid) => { try { process.kill(pid, 0); return true; } catch (err) { return err.code === 'EPERM'; } };
    if (alive(watched)) return false;
    if (fallback && alive(fallback.watched) && (fallback.retargeted || ppid() === fallback.watched)) {
      ({ watched, retargeted } = fallback);
      fallback = null;
      return false;
    }
    return true;
  };
  // Orphaned already — self-reap now rather than idle forever. Either we fell
  // back to ppid and it is already init (no known parent), or the recorded
  // daemon is verifiably gone/reparented (e.g. it died before we armed).
  if ((!explicit && watched === 1) || isOrphan()) { orphaned(); return () => {}; }
  const timer = setInterval(() => { if (isOrphan()) { clearInterval(timer); orphaned(); } }, intervalMs);
  if (typeof timer.unref === 'function') timer.unref();
  const cancel = () => { try { clearInterval(timer); } catch { /* ignore */ } };
  // #309: re-arm at the successor daemon's pid. The ppid leg of isOrphan() then
  // reads "reparented to init" as expected (the old daemon exited on purpose),
  // and only the SUCCESSOR's death orphans the worker from here on.
  cancel.retarget = (newPid) => {
    if (!Number.isInteger(newPid) || newPid <= 0) return false;
    if (newPid !== watched) fallback = { watched, retargeted };
    watched = newPid;
    retargeted = true;
    return true;
  };
  // The pid this installation currently guards — the daemon stamps it on the
  // worker's activity marker as the upgrade ack (the old daemon waits, bounded,
  // for it to name the successor before exiting).
  cancel.watchedPid = () => watched;
  return cancel;
}
