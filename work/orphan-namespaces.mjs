// Cross-process-safe worker run/result namespaces and orphan reclamation (issue #205). Moved from c8ctl-plugin.js.

import { existsSync, lstatSync, mkdirSync, readdirSync, realpathSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { agentRunsRoot } from '../lib/paths.mjs';
import { isPidAlive } from '../lib/process.mjs';
import { RECLAIM_LOCK, WORKER_NS_PREFIX, incarnationLiveness, namespaceHasLiveHarness, readOwnerRecord } from './run-dirs.mjs';

// ---- Cross-process-safe worker run/result namespaces (issue #205) ----------
// The old shared flat `agent-runs/{run,res}-*` layout let ANY worker process's
// age-gated reaper delete another live worker's active checkout or result
// channel: `reapAgentRunDirs` excludes only ITS OWN caller's in-flight dirs, so
// a sibling process (empty `liveRunDirs`) treated an aged-but-active dir as
// garbage and removed it (data loss — see the incident in issue #205). Age is
// not evidence of completion; editing files inside a checkout does not refresh
// the enclosing dir's mtime.
//
// The fix isolates each worker PROCESS INCARNATION under its own
// `agent-runs/worker-<incarnation>/` namespace and splits cleanup in two:
//
//   * OWNER-SCOPED ordinary cleanup — a worker's startup/periodic reaper only
//     ever traverses its OWN namespace, where its `liveRunDirs` set is the sole
//     authority. It can never see, let alone delete, a sibling's dir.
//   * ORPHAN RECLAMATION — a separate, cross-process-safe sweep that may reclaim
//     ANOTHER incarnation's namespace ONLY on positive proof the owner process
//     is dead (PID-reuse-safe) and no harness it spawned survives, under an
//     exclusive lock with a final recheck. Unknown ownership/liveness always
//     RETAINS and logs an actionable diagnostic, never deletes.
//
// The `worker-` namespace prefix is deliberately invisible to the legacy flat
// `run-*`/`res-*` sweep, so an OLD worker still running the pre-fix code cannot
// enter a new namespace, and the new reaper never touches unowned legacy flat
// dirs. See issue #205 and the mixed-version rollout note in the README.


// ORPHAN RECLAMATION (cross-process-safe). Sweep sibling `worker-*` namespaces
// and reclaim ONLY those whose owner incarnation is provably dead and which have
// no surviving harness, under an exclusive per-namespace lock with a final
// recheck. Everything uncertain — a missing/malformed owner record, a live or
// unknown owner, a possibly-live harness, a lock held by another reclaimer, a
// namespace younger than `minAgeMs`, a symlink, or a path escaping `root` — is
// RETAINED with a diagnostic. Legacy flat `run-*`/`res-*` (no `worker-` prefix)
// are never considered. Injectable probes (`liveness`, `harnessAlive`, `now`)
// make every branch deterministically testable.
export function reclaimOrphanNamespaces({
  root = agentRunsRoot(),
  selfIncarnation = null,
  now = Date.now(),
  minAgeMs = 0,
  liveness = incarnationLiveness,
  harnessAlive = isPidAlive,
  logger,
} = {}) {
  const reclaimed = [];
  const retained = [];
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
    if (minAgeMs > 0 && now - st.mtimeMs < minAgeMs) { note(name, 'younger than min reclaim age', null); continue; }
    // Containment: the resolved namespace must sit directly under the resolved root.
    let nsReal;
    try { nsReal = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path (${err.code || err.message}) — retained`, null); continue; }
    if (dirname(nsReal) !== rootReal) { note(name, 'path escapes runs root — skipped', null); continue; }
    const owner = readOwnerRecord(nsDir);
    if (!owner) { note(name, 'missing/malformed owner record — not garbage', null); continue; }
    if (selfIncarnation && owner.incarnation === selfIncarnation) continue; // never our own
    const state = liveness(owner);
    if (state !== 'dead') { note(name, `owner ${state}`, owner); continue; }
    if (namespaceHasLiveHarness(nsDir, { isAlive: harnessAlive })) { note(name, 'a spawned harness may still be alive', owner); continue; }
    // Exclusive reclamation ownership: an atomic mkdir lock. A loser retains.
    const lock = join(nsDir, RECLAIM_LOCK);
    try { mkdirSync(lock); } catch { note(name, 'another reclaimer holds the lock', owner); continue; }
    try {
      // FINAL recheck under the lock: identity + liveness + harness must all hold.
      const owner2 = readOwnerRecord(nsDir);
      if (!owner2 || owner2.incarnation !== owner.incarnation) { note(name, 'ownership changed under lock', owner2 || owner); continue; }
      if (liveness(owner2) !== 'dead') { note(name, 'owner became alive under lock', owner2); continue; }
      if (namespaceHasLiveHarness(nsDir, { isAlive: harnessAlive })) { note(name, 'harness became live under lock', owner2); continue; }
      let real2;
      try { real2 = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path under lock (${err.code || err.message}) — retained`, owner2); continue; }
      if (dirname(real2) !== rootReal) { note(name, 'path escaped runs root under lock', owner2); continue; }
      rmSync(nsDir, { recursive: true, force: true });
      reclaimed.push({ name, owner: owner2 });
      if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} target=${name} owner=${owner2.incarnation}(pid ${owner2.pid}) RECLAIMED — owner proven dead, no surviving harness`);
    } finally {
      // Drop the lock unless the whole namespace was reclaimed (lock gone with it).
      try { if (existsSync(nsDir)) rmSync(lock, { recursive: true, force: true }); } catch { /* best effort */ }
    }
  }
  return { reclaimed, retained };
}
