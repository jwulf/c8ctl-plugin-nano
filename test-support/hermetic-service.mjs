// Hermetic service environment for tests that start a supervisor daemon
// (issue https://github.com/jwulf/c8ctl-plugin-nano/issues/325).
//
// Import this FIRST (side-effect import) in every test file that may start a
// supervisor/workforce daemon. At import time it:
//   - clears SSH_CONNECTION / SSH_CLIENT / SSH_TTY, so an inherited SSH session
//     can never trigger the macOS launchd re-parent path;
//   - sets C8CTL_NANO_NO_LAUNCHD=1 as a second belt;
//   - points C8CTL_NANO_SERVICE_DIR at a temp dir, so even an explicit
//     install/uninstall writes its plist / systemd unit there, never into the
//     real ~/Library/LaunchAgents or ~/.config/systemd/user.
// It also registers a file-level leak guard (node:test `after`) that FAILS when
// the run left a new supervisor plist / systemd unit in the real user dirs, or
// a live `supervisor __daemon` whose temp state home is gone.
import { after } from 'node:test';
import { mkdtempSync, readdirSync, existsSync, rmSync } from 'node:fs';
import { homedir, tmpdir, platform } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';

for (const k of ['SSH_CONNECTION', 'SSH_CLIENT', 'SSH_TTY']) delete process.env[k];
process.env.C8CTL_NANO_NO_LAUNCHD = '1';
const serviceDir = mkdtempSync(join(tmpdir(), 'c8ctl-nano-svc-'));
process.env.C8CTL_NANO_SERVICE_DIR = serviceDir;

export const HERMETIC_SERVICE_DIR = serviceDir;

// Tag every daemon this test process spawns (the env is inherited), so the
// leak guard of one test file never blames a sibling file's daemon that `node
// --test` runs in parallel (issues #417, #465).
export const HERMETIC_RUN_ENV = 'C8CTL_NANO_TEST_RUN_ID';
const runId = randomBytes(6).toString('hex');
process.env[HERMETIC_RUN_ENV] = runId;
export const HERMETIC_RUN_ID = runId;

/** Real per-user service dirs that a leaky test would pollute. */
export function realServiceDirs() {
  return [
    join(homedir(), 'Library', 'LaunchAgents'),
    join(process.env.XDG_CONFIG_HOME || join(homedir(), '.config'), 'systemd', 'user'),
  ];
}

/** Supervisor service files currently present in the real user dirs. */
export function listRealServiceFiles() {
  const out = [];
  for (const d of realServiceDirs()) {
    let names = [];
    try { names = readdirSync(d); } catch { continue; }
    for (const n of names) {
      if (/^io\.nanobpm\.c8ctl-nano\.supervisor\..+\.plist$/.test(n) || /^c8ctl-nano-supervisor-.+\.service$/.test(n)) {
        out.push(join(d, n));
      }
    }
  }
  return out.sort();
}

/**
 * Live `supervisor __daemon` processes whose C8CTL_NANO_HOME is under the temp
 * dir but no longer exists — the "launchd respawns a torn-down test daemon"
 * signature. Returns only `{ pid, home }` (never the raw ps line, which
 * includes the process environment and thus credentials). Best-effort: returns [] where `ps` cannot show environments.
 */
export function listOrphanTempDaemons({ runId = null } = {}) {
  if (platform() === 'win32') return [];
  const r = spawnSync('ps', ['-axeww', '-o', 'pid=,command='], { encoding: 'utf8' });
  if (r.status !== 0 || !r.stdout) return [];
  const tmp = tmpdir();
  const hits = [];
  for (const line of r.stdout.split('\n')) {
    if (!line.includes('supervisor __daemon')) continue;
    const m = line.match(/C8CTL_NANO_HOME=(\S+)/);
    if (!m) continue;
    const home = m[1];
    if (runId) {
      // Positive ownership only: an untagged daemon (e.g. one a launchd/systemd
      // service started, which does not forward the run id) may belong to a
      // sibling test file, so it is never attributed to this run.
      const r2 = line.match(new RegExp(`${HERMETIC_RUN_ENV}=(\\S+)`));
      if (!r2 || r2[1] !== runId) continue;
    }
    if ((home.startsWith(tmp) || home.startsWith('/tmp') || home.startsWith('/private/var/folders')) && !existsSync(home)) {
      // Never keep the raw `ps -e` line: it carries the daemon's whole
      // environment (GITHUB_TOKEN, …) and would leak it into test/CI logs.
      const pid = line.trim().split(/\s+/)[0];
      hits.push({ pid, home });
    }
  }
  return hits;
}

/**
 * The leaked daemons after a grace period. A daemon whose temp home a test
 * teardown just removed is usually still mid-exit (a `stop` request returns
 * before the process is gone, and the SIGTERM path persists state on the way
 * out), so a single `ps` snapshot reported it as a leak although it exited a
 * moment later (issues #417, #465). Only a daemon still alive after `graceMs`
 * is a leak.
 */
export async function awaitLeakedDaemons(baselinePids, { graceMs = 20_000, pollMs = 250, runId = HERMETIC_RUN_ID, list = listOrphanTempDaemons, isAlive = pidAlive } = {}) {
  const deadline = Date.now() + graceMs;
  // A missing home only DISCOVERS candidates: a surviving daemon can recreate
  // its home while persisting state and drop out of the scan while still
  // running. Once seen, a candidate is tracked by pid until it exits.
  const candidates = new Map();
  for (;;) {
    for (const d of list({ runId })) if (!baselinePids.has(d.pid) && !candidates.has(d.pid)) candidates.set(d.pid, d);
    for (const pid of [...candidates.keys()]) if (!isAlive(pid)) candidates.delete(pid);
    const leaked = [...candidates.values()];
    if (!leaked.length || Date.now() >= deadline) return leaked;
    await new Promise((r) => setTimeout(r, pollMs));
  }
}

/** Whether a pid is still alive (EPERM counts as alive). */
export function pidAlive(pid) {
  try { process.kill(Number(pid), 0); return true; } catch (e) { return e?.code === 'EPERM'; }
}

const baselineFiles = new Set(listRealServiceFiles());
const baselineDaemons = new Set(listOrphanTempDaemons().map((d) => d.pid));

after(async () => {
  try { rmSync(serviceDir, { recursive: true, force: true }); } catch {}
  const leakedFiles = listRealServiceFiles().filter((f) => !baselineFiles.has(f));
  const leakedDaemons = await awaitLeakedDaemons(baselineDaemons);
  if (leakedFiles.length || leakedDaemons.length) {
    throw new Error(
      `Test run leaked supervisor services (issue #325):\n` +
      leakedFiles.map((f) => `  service file: ${f}`).join('\n') +
      (leakedFiles.length && leakedDaemons.length ? '\n' : '') +
      leakedDaemons.map((d) => `  daemon: pid ${d.pid} (C8CTL_NANO_HOME=${d.home}, home gone, still running after the grace period)`).join('\n'),
    );
  }
});
