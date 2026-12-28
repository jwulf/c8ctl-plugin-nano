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
import { mkdtempSync, readdirSync, existsSync, rmSync, readFileSync, lstatSync } from 'node:fs';
import { homedir, tmpdir, platform } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { createConnection } from 'node:net';
import { statSync } from 'node:fs';
import { randomBytes } from 'node:crypto';

for (const k of ['SSH_CONNECTION', 'SSH_CLIENT', 'SSH_TTY']) delete process.env[k];
process.env.C8CTL_NANO_NO_LAUNCHD = '1';
// Issue #801: a worker under test must take jobs however full the test machine's disk is.
process.env.NANO_MIN_FREE_MB = '0';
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

// Issue #292: every daemon/worker this test process spawns arms an owner
// watchdog on this pid, so a SIGKILLed test run (no `after` hooks) still
// leaves no live supervisor behind.
process.env.C8CTL_NANO_TEST_OWNER_PID = String(process.pid);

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
 * dir and (untagged scan) no longer exists, or (with `runId`) any that carry
 * this run's tag — the "launchd respawns a torn-down test daemon"
 * signature. Returns only `{ pid, home }` (never the raw ps line, which
 * includes the process environment and thus credentials). Best-effort: returns [] where `ps` cannot show environments.
 */
export function listOrphanTempDaemons({ runId = null } = {}) {
  const tmp = tmpdir();
  const hits = [];
  for (const d of scanDaemons()) {
    if (runId) {
      // Positive ownership only: an untagged daemon (e.g. one a launchd/systemd
      // service started, which does not forward the run id) may belong to a
      // sibling test file, so it is never attributed to this run.
      if (d.runId !== runId) continue;
    }
    const home = d.home;
    // A daemon tagged with this run is a candidate whether or not its home still
    // exists: it may recreate the home before the first scan. Untagged scans
    // (the baseline) still require the "home gone" signature.
    if ((home.startsWith(tmp) || home.startsWith('/tmp') || home.startsWith('/private/var/folders')) && (runId || !existsSync(home))) {
      hits.push({ pid: d.pid, home });
    }
  }
  return hits;
}

/** Live (non-zombie) `supervisor __daemon` pids whose C8CTL_NANO_HOME is `home`. */
export function daemonPidsForHome(home) {
  return scanDaemons().filter((d) => d.home === home).map((d) => d.pid);
}

const PS_MAX_BUFFER = 64 * 1024 * 1024;
const runPs = (args) => spawnSync('ps', args, { encoding: 'utf8', maxBuffer: PS_MAX_BUFFER });

/**
 * Two-phase scan: list pid/state/command WITHOUT environments (small output,
 * so unrelated processes with huge environments cannot overflow the buffer),
 * keep only live (non-zombie) `supervisor __daemon` pids, then read the
 * environment of just those pids. Never returns the raw ps line (it carries
 * the daemon's environment, i.e. credentials).
 */
export function scanDaemons({ ps = runPs, readEnviron = procEnviron } = {}) {
  if (platform() === 'win32') return [];
  const r = ps(['-axww', '-o', 'pid=,stat=,command=']);
  if (r.status !== 0 || !r.stdout) return [];
  const pids = [];
  for (const line of r.stdout.split('\n')) {
    const m = line.match(/^\s*(\d+)\s+(\S+)\s+(.*)$/);
    if (!m || m[2].startsWith('Z') || !m[3].includes('supervisor __daemon')) continue;
    pids.push(m[1]);
  }
  if (!pids.length) return [];
  // `-e` on Linux procps selects ALL processes and shows no environment; the
  // BSD-style `e` (Linux) / `-E` (macOS) prints environments for just `-p`.
  // Linux: /proc/<pid>/environ keeps value boundaries (NUL-separated), so a
  // home containing spaces is read whole. Elsewhere fall back to `ps`.
  const out = [];
  const viaPs = [];
  for (const pid of pids) {
    const env = readEnviron(pid);
    if (env == null) { viaPs.push(pid); continue; }
    if (!env.C8CTL_NANO_HOME) continue;
    out.push({ pid, home: env.C8CTL_NANO_HOME, runId: env[HERMETIC_RUN_ENV] ?? null });
  }
  if (!viaPs.length) return out;
  const envFlag = platform() === 'darwin' ? '-Eww' : 'eww';
  const e = ps([envFlag, '-o', 'pid=,stat=,command=', '-p', viaPs.join(',')]);
  if (!e.stdout) return out;
  for (const line of e.stdout.split('\n')) {
    const m = line.match(/^\s*(\d+)\s+(\S+)\s+(.*)$/);
    if (!m || m[2].startsWith('Z') || !m[3].includes('supervisor __daemon')) continue;
    const home = psEnvValue(m[3], 'C8CTL_NANO_HOME');
    if (!home) continue;
    out.push({ pid: m[1], home, runId: psEnvValue(m[3], HERMETIC_RUN_ENV) });
  }
  return out;
}

/**
 * A variable's value from a `ps` environment listing, which separates entries
 * with spaces and prints values verbatim: the value runs up to the next
 * ` NAME=` entry (or the end), so a value containing spaces is kept whole.
 */
export function psEnvValue(line, name) {
  const m = line.match(new RegExp(`(?:^|\\s)${name}=(.*?)(?=\\s[A-Za-z_][A-Za-z0-9_]*=|$)`));
  return m && m[1] ? m[1] : null;
}

/** A pid's environment from /proc (NUL-separated, exact), or null when unavailable. */
export function procEnviron(pid) {
  let raw;
  try { raw = readFileSync(`/proc/${pid}/environ`, 'utf8'); } catch { return null; }
  const env = {};
  for (const kv of raw.split('\0')) { const i = kv.indexOf('='); if (i > 0) env[kv.slice(0, i)] = kv.slice(i + 1); }
  return env;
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

/**
 * Whether a pid is still alive (EPERM counts as alive). An exited but unreaped
 * (zombie, state `Z`) process still answers `kill(pid, 0)`, so it is dead here.
 */
export function pidAlive(pid, { stateOf = processState } = {}) {
  try { process.kill(Number(pid), 0); } catch (e) { if (e?.code !== 'EPERM') return false; }
  return !String(stateOf(pid) ?? '').startsWith('Z');
}

/** The ps state (`S`, `R`, `Z`, …) of a pid, or null when unknown. */
export function processState(pid) {
  if (platform() === 'win32') return null;
  const r = spawnSync('ps', ['-o', 'stat=', '-p', String(pid)], { encoding: 'utf8' });
  return r.status === 0 ? r.stdout.trim() || null : null;
}

/** Supervisor control sockets currently in the temp dir. */
export function listSupervisorSockets(dir = tmpdir()) {
  let names = [];
  try { names = readdirSync(dir); } catch { return []; }
  return names.filter((n) => /^c8ctl-nano-sup-[0-9a-f]+\.sock$/.test(n)).map((n) => join(dir, n));
}

/** Whether nothing listens on a unix socket path (connection refused / missing). */
export function socketIsStale(path, { timeoutMs = 1000 } = {}) {
  return new Promise((resolve) => {
    const s = createConnection(path);
    const done = (v) => { clearTimeout(t); s.destroy(); resolve(v); };
    const t = setTimeout(() => done(false), timeoutMs);
    s.once('connect', () => done(false));
    s.once('error', (e) => done(e?.code === 'ECONNREFUSED' || e?.code === 'ENOENT'));
  });
}

/**
 * Issue #292: remove control sockets this run left without a listener (new
 * since the baseline), and test temp dirs older than `maxAgeMs` that an earlier
 * killed run never removed. Returns what was removed.
 */
// File identity of a socket path; a re-created socket cannot share it (dev/ino
// can be reused, so also the nanosecond change/birth times), as
// reclaimDeadSocketPath in supervisor/js/state.mjs.
function socketFileIdentity(p) {
  try {
    const st = lstatSync(p, { bigint: true });
    return `${st.dev}:${st.ino}:${st.ctimeNs}:${st.birthtimeNs}:${st.isSocket()}`;
  } catch { return null; }
}

export async function sweepTestArtefacts(baselineSockets, { dir = tmpdir(), maxAgeMs = 24 * 3600_000, now = Date.now(), isStale = socketIsStale } = {}) {
  const removed = [];
  if (platform() !== 'win32') {
    for (const p of listSupervisorSockets(dir)) {
      if (baselineSockets.has(p)) continue;
      const before = socketFileIdentity(p);
      if (!before || !(await isStale(p))) continue;
      // Recheck: a live listener may have replaced the path while the probe ran.
      if (socketFileIdentity(p) !== before) continue;
      try { rmSync(p, { force: true }); removed.push(p); } catch {}
    }
  }
  let names = [];
  try { names = readdirSync(dir); } catch {}
  for (const n of names) {
    if (!/^(c8ctl-sup-|c8ctl-wf-it-|c8ctl-nano-svc-)/.test(n)) continue;
    const p = join(dir, n);
    try {
      if (now - statSync(p).mtimeMs < maxAgeMs) continue;
      rmSync(p, { recursive: true, force: true });
      removed.push(p);
    } catch {}
  }
  return removed;
}

const baselineFiles = new Set(listRealServiceFiles());
const baselineSockets = new Set(listSupervisorSockets());
const baselineDaemons = new Set(listOrphanTempDaemons().map((d) => d.pid));

after(async () => {
  try { rmSync(serviceDir, { recursive: true, force: true }); } catch {}
  const leakedFiles = listRealServiceFiles().filter((f) => !baselineFiles.has(f));
  const leakedDaemons = await awaitLeakedDaemons(baselineDaemons);
  try { await sweepTestArtefacts(baselineSockets); } catch {}
  if (leakedFiles.length || leakedDaemons.length) {
    throw new Error(
      `Test run leaked supervisor services (issue #325):\n` +
      leakedFiles.map((f) => `  service file: ${f}`).join('\n') +
      (leakedFiles.length && leakedDaemons.length ? '\n' : '') +
      leakedDaemons.map((d) => `  daemon: pid ${d.pid} (temp C8CTL_NANO_HOME, still running after the grace period)`).join('\n'),
    );
  }
});
