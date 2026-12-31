// A real zombie for liveness tests (Linux, issue #771).
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';

const state = (pid) => { try { const st = readFileSync(`/proc/${pid}/stat`, 'utf8'); return st.slice(st.lastIndexOf(')') + 1).trim()[0]; } catch { return null; } };

// A running shell reaps a child that exits (dash does so on SIGCHLD, even without `wait`), so the shell is
// stopped before its child ends: the child stays a zombie until `release()`. Release continues the shell,
// which reaps the child and exits. Killing the shell instead would hand the zombie to PID 1, which in a
// container may never reap it. The child reads a private pipe (fd 3) and ends when that closes; it is never
// signalled by pid, because a pid the shell has already reaped may belong to another process.
// `before` and `delay` are shell code run before the child starts and between starting it and waiting for it.
// They may print: the child pid comes over its own pipe (fd 4), and the shell's stdout is discarded.
// `timeoutMs` bounds the whole setup, and separately the shell's exit on release.
export async function spawnZombie({ before = ':', delay = ':', timeoutMs = 10_000 } = {}) {
  const parent = spawn('sh', ['-c', `${before}; cat <&3 >/dev/null 4>&- & echo $! >&4; ${delay}; wait`], { stdio: ['ignore', 'ignore', 'ignore', 'pipe', 'pipe'] });
  const exited = new Promise((resolve) => {
    parent.once('error', () => resolve({ code: null, signal: null }));
    parent.once('exit', (code, signal) => resolve({ code, signal }));
  });
  const endChild = () => parent.stdio[3]?.destroy();
  // Resolves with the shell's exit; the SIGKILL is only a bound, for a shell that does not exit by itself.
  const release = async () => {
    endChild();
    parent.kill('SIGCONT');
    const bound = setTimeout(() => parent.kill('SIGKILL'), timeoutMs);
    try { return await exited; } finally { clearTimeout(bound); }
  };
  const end = Date.now() + timeoutMs;
  let printBound;
  try {
    const pid = Number(await new Promise((resolve, reject) => {
      printBound = setTimeout(() => reject(new Error('the shell did not print the child pid in time')), timeoutMs);
      parent.once('error', reject);
      parent.once('exit', () => reject(new Error('the shell exited before it printed the child pid')));
      parent.stdio[4].once('data', (d) => resolve(String(d).trim()));
    }));
    parent.kill('SIGSTOP');
    while (state(parent.pid) !== 'T') {
      if (Date.now() >= end) throw new Error(`the shell did not stop (state: ${state(parent.pid)})`);
      await new Promise((r) => setTimeout(r, 10));
    }
    endChild();
    return { pid, release };
  } catch (err) { await release(); throw err; } finally { clearTimeout(printBound); }
}
