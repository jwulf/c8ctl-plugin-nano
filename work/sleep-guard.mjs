// Issue #735: on macOS, hold a `caffeinate -i -w <worker pid>` power assertion
// while this worker has at least one job in flight, so idle sleep cannot stop
// the worker from renewing its job locks. Released when the worker goes idle or
// shuts down; `-w` makes caffeinate exit with the worker if it dies first.
// `-i` prevents idle sleep only: closing the lid (clamshell sleep) still sleeps.
// No-op on every other platform. `NANO_SLEEP_GUARD=off` disables it.
import { spawn as nodeSpawn } from 'node:child_process';

export function createSleepGuard({
  platform = process.platform,
  env = process.env,
  pid = process.pid,
  spawn = nodeSpawn,
  log = () => {},
} = {}) {
  const enabled = platform === 'darwin' && String(env.NANO_SLEEP_GUARD ?? '').toLowerCase() !== 'off';
  let child = null;
  let exitHook = null;
  const take = () => {
    try {
      const c = spawn('caffeinate', ['-i', '-w', String(pid)], { stdio: 'ignore', detached: false });
      c.on?.('error', (e) => { log(`[sleep-guard] caffeinate failed: ${e?.message ?? e}`); if (child === c) child = null; });
      c.on?.('exit', () => { if (child === c) child = null; });
      c.unref?.();
      child = c;
      if (!exitHook) { exitHook = () => release('worker exit'); process.once('exit', exitHook); }
      log(`[sleep-guard] idle-sleep assertion taken (caffeinate pid ${c.pid ?? '?'})`);
    } catch (e) {
      log(`[sleep-guard] could not start caffeinate: ${e?.message ?? e}`);
    }
  };
  const release = (reason = 'idle') => {
    if (!child) return;
    const c = child;
    child = null;
    try { c.kill('SIGTERM'); } catch { /* already gone */ }
    log(`[sleep-guard] idle-sleep assertion released (${reason})`);
  };
  return {
    enabled,
    /** Reconcile with the number of jobs currently in flight. */
    sync(activeCount) {
      if (!enabled) return;
      if (activeCount > 0 && !child) take();
      else if (activeCount <= 0 && child) release('idle');
    },
    release(reason = 'shutdown') {
      release(reason);
      if (exitHook) { process.removeListener('exit', exitHook); exitHook = null; }
    },
    get held() { return child !== null; },
  };
}
