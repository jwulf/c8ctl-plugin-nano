// Shared "is this pid dead yet?" wait for process-tree tests (issue #683).
import { readFileSync } from 'node:fs';

// A zombie (killed but not yet reaped, e.g. reparented to a non-reaping PID 1) or a task being torn
// down (state X) counts as dead.
export const zombie = (pid) => { try { const st = readFileSync(`/proc/${pid}/stat`, 'utf8'); return 'ZX'.includes(st.slice(st.lastIndexOf(')') + 1).trim()[0]); } catch { return false; } };
export const alive = (pid) => { try { process.kill(pid, 0); } catch (e) { return e.code === 'EPERM'; } return !(process.platform === 'linux' && zombie(pid)); };

// Probe once per iteration and treat a dead verdict as final. Probing again after the loop can see a
// transient flip: kill(pid, 0) still succeeds on a zombie, then the reap removes /proc/<pid> before the
// stat read, so `zombie` returns false and the dead process is reported alive (issue #683).
export const waitDead = async (pid, ms = 3000, { probe = alive, intervalMs = 50 } = {}) => {
  const end = Date.now() + ms;
  for (;;) {
    if (!probe(pid)) return true;
    if (Date.now() >= end) return false;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
};
