// Owner watchdog (issue https://github.com/jwulf/c8ctl-plugin-nano/issues/292).
//
// When a caller (the hermetic test harness) stamps C8CTL_NANO_TEST_OWNER_PID
// into the environment of a supervisor daemon or worker, that process arms a
// watcher that SIGKILLs it once the owner pid is gone. A test run killed with
// SIGKILL (no unwinding) then cannot leave a live daemon behind. Without the
// variable this is a no-op, so production behaviour is unchanged.
//
// Design (parity with the Rust port, nanobpm/nano-supervisor PR 56):
//   - the watcher is a SEPARATE, detached process (own process group), so a
//     terminal Ctrl-C fanned out to the daemon's group cannot kill it first;
//   - it reaps the supervised process by its own pid (never by group), after
//     re-verifying that pid's start identity;
//   - every probe is three-way plus liveness: `alive`, `gone`, `changed`
//     (recycled pid) or `unreadable` (transient failure). Only `gone`/`changed`
//     end monitoring; `unreadable` retries while the pid is live.
// Supported on Linux and macOS only (like the Rust watchdog); a no-op elsewhere.

import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { platform as osPlatform } from 'node:os';
import { fileURLToPath } from 'node:url';
import { pidStartToken, compareStartTokens } from './process-identity.mjs';

export const OWNER_PID_ENV = 'C8CTL_NANO_TEST_OWNER_PID';
// First grace: longer than the worker's default 30s teardown budget.
export const DEFAULT_OWNER_GRACE_MS = 40_000;
export const DEFAULT_OWNER_SECOND_GRACE_MS = 5_000;
export const OWNER_WATCHDOG_PLATFORMS = Object.freeze(['linux', 'darwin']);

export function ownerWatchdogSupported(platform = osPlatform()) {
  return OWNER_WATCHDOG_PLATFORMS.includes(platform);
}

/** The owner pid from the environment, or null when absent/unparseable. */
export function parseOwnerPid(value) {
  if (typeof value !== 'string' || !/^\s*\d+\s*$/.test(value)) return null;
  const pid = Number.parseInt(value, 10);
  return Number.isSafeInteger(pid) && pid > 1 ? pid : null;
}

export function isZombie(pid) {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf-8');
    const rparen = stat.lastIndexOf(')');
    return rparen !== -1 && stat.slice(rparen + 2, rparen + 3) === 'Z';
  } catch { return false; }
}

/**
 * Probe `pid` against a recorded start token: 'alive' | 'gone' | 'changed' |
 * 'unreadable'. `gone` = no such process (or a zombie); `changed` = the pid is
 * live but its start token positively differs (recycled); `unreadable` = live
 * but its identity could not be read or compared (transient) — never a mismatch.
 */
export function probeProcess(pid, token, { kill = process.kill.bind(process), readToken = pidStartToken, zombie = isZombie } = {}) {
  try { kill(pid, 0); } catch (err) { if (err?.code === 'ESRCH') return 'gone'; if (err?.code !== 'EPERM') return 'unreadable'; }
  if (zombie(pid)) return 'gone';
  let current = null;
  try { current = readToken(pid); } catch { current = null; }
  const cmp = compareStartTokens(token, current);
  if (cmp === 'same') return 'alive';
  if (cmp === 'different') return 'changed';
  return 'unreadable';
}

/**
 * The watcher loop. Resolves with the reason it stopped:
 * 'target-exited' (supervised process gone/recycled — nothing to do),
 * 'reaped' (owner gone, target SIGKILLed), 'owner-gone-target-gone'.
 */
export async function runOwnerWatch({
  ownerPid, ownerToken, targetPid, targetToken,
  intervalMs = 500, probe = probeProcess, kill = process.kill.bind(process),
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), maxIterations = Infinity,
  graceMs = DEFAULT_OWNER_GRACE_MS, secondGraceMs = DEFAULT_OWNER_SECOND_GRACE_MS,
}) {
  // Graceful first: SIGTERM lets a worker run its teardown/exit hooks (which
  // kill its detached harness process groups). The first grace outlasts the
  // worker's own teardown budget (NANO_WORKER_TEARDOWN_TIMEOUT_MS, default
  // 30s). If the SAME verified process is still alive, a SECOND SIGTERM hits
  // the worker's "stop signal during a stuck teardown — exiting now" path,
  // which runs onExit (killing harness groups) immediately; only after a short
  // second grace do we SIGKILL. Every signal is sent only to a pid whose
  // identity was positively re-verified just before.
  const waitGone = async (ms) => {
    const deadline = Date.now() + ms;
    for (;;) {
      // Before the deadline, sleep no further than it; past it (only reached
      // while the identity stays unreadable) keep the normal poll interval.
      const left = deadline - Date.now();
      await sleep(left > 0 ? Math.min(intervalMs, left) : intervalMs);
      const v = probe(targetPid, targetToken);
      if (v === 'gone' || v === 'changed') return 'gone';
      if (Date.now() >= deadline && v === 'alive') return 'alive';
      // 'unreadable' past the deadline: keep retrying, never signal blind.
    }
  };
  const terminateVerified = async () => {
    try { kill(targetPid, 'SIGTERM'); } catch { return 'reaped'; }
    if (await waitGone(graceMs) === 'gone') return 'reaped';
    try { kill(targetPid, 'SIGTERM'); } catch { return 'reaped'; }
    if (await waitGone(secondGraceMs) === 'gone') return 'reaped';
    try { kill(targetPid, 'SIGKILL'); } catch { /* already gone */ }
    return 'reaped';
  };
  for (let i = 0; i < maxIterations; i++) {
    const t = probe(targetPid, targetToken);
    if (t === 'gone' || t === 'changed') return 'target-exited';
    const o = probe(ownerPid, ownerToken);
    if (o === 'gone' || o === 'changed') {
      // Re-verify the target's identity right before signalling; an unreadable
      // re-check retries (never fail-open while the target is live).
      for (; i < maxIterations; i++) {
        const v = probe(targetPid, targetToken);
        if (v === 'gone' || v === 'changed') return 'owner-gone-target-gone';
        if (v === 'alive') return terminateVerified();
        await sleep(intervalMs);
      }
      return 'gave-up';
    }
    await sleep(intervalMs);
  }
  return 'gave-up';
}

const WATCHER = fileURLToPath(new URL('./owner-watchdog-watcher.mjs', import.meta.url));

/**
 * Arm the owner watchdog for this process. No-op (returns null) when the owner
 * variable is absent/invalid, on an unsupported platform, or when an identity
 * cannot be read. Returns the spawned watcher's pid otherwise.
 */
export function armOwnerWatchdog({
  env = process.env, targetPid = process.pid, platform = osPlatform(),
  readToken = pidStartToken, spawnFn = spawn, execPath = process.execPath, intervalMs,
  kill: killFn = null, armAttempts = 5, armRetryMs = 100,
  pause = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms),
} = {}) {
  const ownerPid = parseOwnerPid(env[OWNER_PID_ENV]);
  if (ownerPid == null || !ownerWatchdogSupported(platform) || ownerPid === targetPid) return null;
  // Identity reads can fail transiently: retry briefly instead of silently
  // disabling protection. If the owner is confirmed gone before we could arm
  // (it died and was reaped first), terminate the verified target now.
  const kill = killFn ?? process.kill.bind(process);
  let ownerToken = null;
  let targetToken = null;
  for (let attempt = 0; attempt < armAttempts; attempt++) {
    if (attempt > 0) pause(armRetryMs);
    if (!targetToken) { try { targetToken = readToken(targetPid); } catch { targetToken = null; } }
    if (!ownerToken) {
      let ownerGone = false;
      try { kill(ownerPid, 0); } catch (err) { ownerGone = err?.code === 'ESRCH'; }
      if (ownerGone) {
        if (!targetToken) continue; // never signal an unverified target; retry its read
        const v = probeProcess(targetPid, targetToken, { kill, readToken });
        if (v === 'alive') { try { kill(targetPid, 'SIGKILL'); } catch { /* already gone */ } }
        return null;
      }
      try { ownerToken = readToken(ownerPid); } catch { ownerToken = null; }
    }
    if (ownerToken && targetToken) break;
  }
  if (!ownerToken || !targetToken) return null;
  const args = [WATCHER, String(ownerPid), ownerToken, String(targetPid), targetToken];
  if (intervalMs) args.push(String(intervalMs));
  try {
    const child = spawnFn(execPath, args, { detached: true, stdio: 'ignore', env: { PATH: env.PATH ?? '' } });
    child.on?.('error', () => {});
    child.unref?.();
    return child.pid ?? null;
  } catch { return null; }
}
