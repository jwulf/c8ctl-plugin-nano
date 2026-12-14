// Agent run-dir reaping and cross-process worker namespaces. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { existsSync, lstatSync, readdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { agentRunsRoot } from '../lib/paths.mjs';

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


// Cross-process worker namespaces live in lib/worker-namespace.mjs (issue #482); re-exported for importers of this module.
export { LIVE_MARKER_DIR, OWNER_RECORD, RECLAIM_LOCK, WORKER_NS_PREFIX, allocateWorkerNamespace, incarnationLiveness, jobMarkerPath, namespaceHasLiveHarness, newIncarnationId, readJobMarkers, readOwnerRecord, reapChildRunDirs, reapOwnedNamespace, recordHarnessPid, removeJobMarker, unrecordHarnessPid, workerNamespaceDir, writeJobMarker } from '../lib/worker-namespace.mjs';
