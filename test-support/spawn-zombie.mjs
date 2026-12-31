// A real zombie for liveness tests (Linux, issue #771).
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';

const comm = (pid) => { try { return readFileSync(`/proc/${pid}/comm`, 'utf8').trim(); } catch { return null; } };

// sh backgrounds a child, then execs `sleep`, which never waits: a child that dies after the exec stays a
// zombie until `release()`. A child that dies BEFORE the exec is reaped by the shell (dash collects it with
// wait4(-1, WNOHANG) on SIGCHLD) and never becomes a zombie, so the child is long-lived and is killed only
// once the parent runs `sleep`. `beforeExec` is shell code that widens that window in tests.
export async function spawnZombie({ beforeExec = ':', timeoutMs = 10_000 } = {}) {
  const parent = spawn('sh', ['-c', `sleep 60 & echo $!; ${beforeExec}; exec sleep 60`], { stdio: ['ignore', 'pipe', 'ignore'] });
  let pid = 0;
  const release = () => {
    // Still our unreaped child while the parent lives, so the pid cannot have been recycled.
    if (pid && parent.exitCode === null && parent.signalCode === null) { try { process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
    parent.kill('SIGKILL');
  };
  try {
    pid = Number(await new Promise((resolve, reject) => {
      parent.once('error', reject);
      parent.once('exit', () => reject(new Error('the shell exited before it printed the child pid')));
      parent.stdout.once('data', (d) => resolve(String(d).trim()));
    }));
    const end = Date.now() + timeoutMs;
    while (comm(parent.pid) !== 'sleep') {
      if (Date.now() >= end) throw new Error(`the shell did not exec sleep (running: ${comm(parent.pid)})`);
      await new Promise((r) => setTimeout(r, 10));
    }
    process.kill(pid, 'SIGKILL');
    return { pid, release };
  } catch (err) { release(); throw err; }
}
