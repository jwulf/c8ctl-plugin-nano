// A real zombie for liveness tests (Linux, issue #771).
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';

const state = (pid) => { try { const st = readFileSync(`/proc/${pid}/stat`, 'utf8'); return st.slice(st.lastIndexOf(')') + 1).trim()[0]; } catch { return null; } };

// A running shell reaps a child that exits (dash does so on SIGCHLD, even without `wait`), so the shell is
// stopped before its child is killed: the child stays a zombie until `release()`. Release continues the
// shell, which reaps the child and exits. Killing the shell instead would hand the zombie to PID 1, which in
// a container may never reap it. `delay` is shell code run between starting the child and waiting for it.
export async function spawnZombie({ delay = ':', timeoutMs = 10_000 } = {}) {
  const parent = spawn('sh', ['-c', `sleep 60 & echo $!; ${delay}; wait`], { stdio: ['ignore', 'pipe', 'ignore'] });
  const exited = new Promise((resolve) => {
    parent.once('error', () => resolve({ code: null, signal: null }));
    parent.once('exit', (code, signal) => resolve({ code, signal }));
  });
  let pid = 0;
  // Resolves with the shell's exit; the SIGKILL is only a bound, for a shell that does not exit by itself.
  const release = async () => {
    // Still the shell's unreaped child while the shell lives, so the pid cannot have been recycled.
    if (pid && parent.exitCode === null && parent.signalCode === null) { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
    parent.kill('SIGCONT');
    const bound = setTimeout(() => parent.kill('SIGKILL'), timeoutMs);
    try { return await exited; } finally { clearTimeout(bound); }
  };
  try {
    pid = Number(await new Promise((resolve, reject) => {
      parent.once('error', reject);
      parent.once('exit', () => reject(new Error('the shell exited before it printed the child pid')));
      parent.stdout.once('data', (d) => resolve(String(d).trim()));
    }));
    parent.kill('SIGSTOP');
    const end = Date.now() + timeoutMs;
    while (state(parent.pid) !== 'T') {
      if (Date.now() >= end) throw new Error(`the shell did not stop (state: ${state(parent.pid)})`);
      await new Promise((r) => setTimeout(r, 10));
    }
    process.kill(pid, 'SIGKILL');
    return { pid, release };
  } catch (err) { await release(); throw err; }
}
