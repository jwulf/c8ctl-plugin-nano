// Configuration constants (ports, timeouts, file names), the state and log directories, and
// the output-mode-aware logger. Moved from c8ctl-plugin.js.

import { existsSync, mkdirSync, realpathSync, writeFileSync } from 'node:fs';
import { homedir, platform as osPlatform } from 'node:os';
import { dirname, join } from 'node:path';
import { derivePollTimeoutMs } from './args.mjs';

// ---------------------------------------------------------------------------
// Configuration & paths
// ---------------------------------------------------------------------------

export const STATE_FILE = 'cluster.json';
export const CONFIG_FILE = 'config.json';
export const DEFAULT_BASE_PORT = 8080;
export const READINESS_TIMEOUT_MS = 60_000;
export const READINESS_POLL_MS = 500;
export const HEALTH_TIMEOUT_MS = 1_500;
export const STOP_GRACE_MS = 8_000;
// #296: a `stop --force` SIGTERMs a `nano work` child, which (on an interrupted
// agent job) flushes a last WIP checkpoint and promotes it to a durable recovery
// ref (#295) before exiting. That flush+promote must fit inside the window the
// supervisor allows before its SIGKILL backstop, or the recovery ref is never
// written. This is the bounded budget the worker gives that force-stop recovery,
// and the EXTRA grace `forceStopWorker` waits beyond STOP_GRACE_MS before SIGKILL
// (a child that exits sooner is reaped immediately — this only lengthens the
// SIGKILL backstop for a worker that is actively preserving recovery).
export const FORCE_STOP_RECOVERY_MS = 20_000;
// #351: bounded budget for the pre-abort WIP checkpoint push on a force abort.
// It runs BEFORE the interrupt (and so before the #295 recovery deadline is
// armed), so every SIGKILL backstop must add PRE_ABORT_HOOK_MS on top of
// STOP_GRACE_MS + FORCE_STOP_RECOVERY_MS (see WORKER_FORCE_STOP_BACKSTOP_MS).
export const PRE_ABORT_CHECKPOINT_MS = 5_000;
// The outer race bound on the pre-abort hook (`beforeAbortMs` default).
export const PRE_ABORT_HOOK_MS = PRE_ABORT_CHECKPOINT_MS + 1_000;
// #351: how long the daemon waits for a force-stopped worker before SIGKILL:
// the stop grace + the pre-abort checkpoint hook + the #295 recovery budget.
export const WORKER_FORCE_STOP_BACKSTOP_MS = STOP_GRACE_MS + PRE_ABORT_HOOK_MS + FORCE_STOP_RECOVERY_MS;
// #296: the backstop deadline an OUTER daemon-stop path (the socket-unreachable
// `stop --force` fallback and `stopSupervisorProcess`) waits for the DAEMON — and
// its whole process group, which includes the workers — to exit before SIGKILLing
// the group. It must exceed what the daemon itself allows a worker before ITS
// SIGKILL backstop (`forceStopWorker` waits WORKER_FORCE_STOP_BACKSTOP_MS),
// plus a small margin for the daemon to observe the worker's exit and shut down.
// Otherwise the outer path SIGKILLs the group ~18s early and kills a worker that is
// still flushing + promoting its durable recovery ref (#295).
export const FORCE_STOP_DAEMON_GRACE_MS = WORKER_FORCE_STOP_BACKSTOP_MS + 2_000;
// #351: how long systemd (`TimeoutStopSec`) / launchd (`ExitTimeOut`) wait for
// the daemon's orderly worker shutdown before SIGKILL. Must exceed
// FORCE_STOP_DAEMON_GRACE_MS so the recovery-ref flush finishes first.
export const SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS = 60;
// #202: the signal a graceful `supervisor stop`/`workforce stop` sends each
// `nano work` child to quiesce it — stop leasing new jobs, finish in-flight work,
// then exit. SIGTERM/SIGINT remain the FORCE abort (kill harness, yield jobs).
export const SUPERVISOR_DRAIN_SIGNAL = 'SIGUSR2';

/**
 * Write a worker's `<activityFile>.upgrade` retarget sidecar (the successor
 * pid its SIGUSR2 handler reads). Creates the parent dir first (#331). Returns
 * `null` on success or the error message on failure — the caller must NOT
 * SIGUSR2 the worker on failure, since a missing sidecar turns the retarget
 * into a graceful drain (#331 review).
 */
export function writeRetargetSidecar(activityFile, successorPid, fs = { mkdirSync, writeFileSync }) {
  try {
    fs.mkdirSync(dirname(activityFile), { recursive: true });
    fs.writeFileSync(`${activityFile}.upgrade`, String(successorPid), { mode: 0o600 });
    return null;
  } catch (err) {
    return String(err?.message || err);
  }
}
/**
 * Advance one un-acked retarget entry by a poll step (#331 review). A worker
 * whose sidecar write previously failed is kept `sidecarPending` (never
 * signalled) and the write is RETRIED here every poll, so a transient
 * EMFILE/ENOSPC/EACCES doesn't wedge the handoff forever. The worker is
 * SIGUSR2'd only once the sidecar is on disk AND its handler is ready.
 * Mutates `p`; returns true when it was signalled this step.
 */
export function advanceRetargetSignal(p, { ready, writeSidecar, signal, log = () => {} }) {
  if (p.signalled) return false;
  if (p.sidecarPending) {
    const err = writeSidecar();
    if (err) {
      if (!p.sidecarLogged) { p.sidecarLogged = true; log(err); }
      return false;
    }
    p.sidecarPending = false;
  }
  if (!ready) return false;
  p.signalled = true;
  signal();
  return true;
}
// Hot-reload readiness gate: after a rolling `supervisor reload` respawns a
// worker, the daemon waits (bounded) for the replacement to STAMP `readyAt` on
// its activity marker — i.e. its activation loop is up and leasing jobs — before
// draining the NEXT worker, so at most one worker is ever unavailable at a time.
// A bare spawn/PID is not readiness: the child still has to import the plugin,
// build its SDK client and start its activation loop. The wait is bounded so a
// slow/never-ready replacement (e.g. a wedged engine) can't stall the roll — on
// timeout the daemon advances anyway (degrading to the old spawn-and-advance).
export const SUPERVISOR_RELOAD_READY_POLL_MS = 100;
export const SUPERVISOR_RELOAD_READY_TIMEOUT_MS = Math.max(
  0,
  Number.parseInt(process.env.NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS ?? '', 10) || 120_000,
);
/**
 * #340 review: the readiness deadline for one replacement. Readiness requires a
 * SUCCESSFUL activation response, which on a quiet queue only returns after the
 * worker's full long-poll window — so the deadline must cover that window plus
 * startup time, or a healthy `--poll-timeout 180000` worker is killed. Pure.
 */
export const SUPERVISOR_RELOAD_READY_STARTUP_SLACK_MS = 60_000;
export const SUPERVISOR_RELOAD_READY_TIMEOUT_EXPLICIT = Number.parseInt(process.env.NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS ?? '', 10) > 0;
export function reloadReadyTimeoutMsFor(args, base = SUPERVISOR_RELOAD_READY_TIMEOUT_MS, explicit = SUPERVISOR_RELOAD_READY_TIMEOUT_EXPLICIT) {
  // An explicit operator override (NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS) is honoured verbatim.
  if (explicit) return base;
  const list = Array.isArray(args) ? args.map(String) : [];
  let flag;
  for (let i = 0; i < list.length; i++) {
    if (list[i] === '--poll-timeout') flag = list[i + 1];
    else if (list[i].startsWith('--poll-timeout=')) flag = list[i].slice('--poll-timeout='.length);
  }
  const poll = derivePollTimeoutMs(flag);
  return Math.max(base, (poll > 0 ? poll : 0) + SUPERVISOR_RELOAD_READY_STARTUP_SLACK_MS);
}
// Rolling daemon hot-upgrade (issue #309). A `supervisor upgrade` hands the
// fleet to a SUCCESSOR daemon process running the on-disk (new) plugin code:
// the old daemon quiesces (stops accepting control connections + stops
// restarting workers), asks each worker to re-arm its parent-death watchdog at
// the successor's pid (SIGUSR2 + NANO_SUPERVISOR_UPGRADE_PID — a retarget, NOT
// a drain), persists a final state snapshot, and exits WITHOUT touching the
// workers. The successor binds the canonical control socket and adopts the
// still-running worker pids. Workers never die mid-job; only the parent swaps.
//
// How long the successor waits for workers to acknowledge the watchdog retarget
// (by stamping `watchdogPid` on their activity marker) WITHOUT progress: the
// budget re-arms when a worker is signalled, acks or exits (#768). On expiry the
// handoff is only reported incomplete; the successor serves the adopted fleet and
// keeps the old daemon until the last worker acks or exits.
export const SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS = Math.max(
  0,
  Number.parseInt(process.env.NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS ?? '', 10) || 15_000,
);
// How long a freshly spawned successor waits for the old daemon to quiesce
// before giving up (it must never bind the socket while the old daemon still
// accepts on it). Quiesce latches admission at once, but it then AWAITS any
// already-admitted mutation (issue #342): with busy workers that is typically a
// `restart` force-stopping a worker mid agent job, which may legitimately take
// the full WORKER_FORCE_STOP_BACKSTOP_MS (stop grace + pre-abort checkpoint +
// recovery flush, ~34s) — longer than the old flat 30s, so the hot upgrade only
// ever succeeded on an idle fleet. The default therefore covers one admitted
// force-stop plus slack for a loaded machine's socket loop.
export const SUPERVISOR_UPGRADE_QUIESCE_SLACK_MS = 15_000;
export const SUPERVISOR_UPGRADE_QUIESCE_DEFAULT_MS = Math.max(30_000, WORKER_FORCE_STOP_BACKSTOP_MS + SUPERVISOR_UPGRADE_QUIESCE_SLACK_MS);
export const SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS = Math.max(
  0,
  Number.parseInt(process.env.NANO_SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS ?? '', 10) || SUPERVISOR_UPGRADE_QUIESCE_DEFAULT_MS,
);
// Issue #338: how often a serving daemon verifies it still owns its control
// socket PATH. A unix listen socket whose path was unlinked keeps LISTENing on
// the orphaned inode, but no client can reach it — the daemon becomes
// unmanageable (no reload/drain/stop). The check re-binds a vanished path.
// 0 disables it.
export const SUPERVISOR_SOCKET_CHECK_MS = (() => {
  const raw = process.env.NANO_SUPERVISOR_SOCKET_CHECK_MS;
  if (raw == null || raw === '') return 5_000;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) && n >= 0 ? n : 5_000;
})();
// How often the successor polls an adopted worker's pid for liveness. An
// adopted worker has no ChildProcess handle (the successor never spawned it),
// so there is no 'exit' event — this poll is the death detector that feeds the
// same restart-backoff path a spawned child's exit would.
export const SUPERVISOR_ADOPT_POLL_MS = Math.max(
  100,
  Number.parseInt(process.env.NANO_SUPERVISOR_ADOPT_POLL_MS ?? '', 10) || 2_000,
);
// Upper bound on one `--auto` engine-read reconcile (enumerate deployed
// definitions + fetch each BPMN). A read that stalls past this is treated as a
// transient failure so the running poller set is KEPT and, crucially, shutdown
// — which awaits the in-flight reconcile — can never hang on a wedged engine.
export const AUTO_ENGINE_READ_TIMEOUT_MS = Math.max(0, Number.parseInt(process.env.NANO_AUTO_ENGINE_READ_TIMEOUT_MS ?? '', 10) || 0) || 15_000;
export const PROCESSOS_STATE_FILE = 'processos.json';
export const SUPERVISOR_STATE_FILE = 'supervisor.json';
// #351: the DESIRED fleet ({id, profile, args} per worker). Unlike
// supervisor.json (the live daemon descriptor, cleared on every exit) it is
// erased only by an explicit `supervisor stop`/`uninstall`, so a SIGTERM at host
// shutdown or a crash restart brings the same fleet back on the next start.
export const SUPERVISOR_FLEET_FILE = 'fleet.json';
export const PROCESSOS_DEFAULT_PORT = 8090;
export const DEFAULT_NANO_URL = 'http://localhost:8080';

// The well-known identity token used for LOCAL agentic visibility (security opt-in). Nano is
// local-first: a `nano work` worker joins the visibility channel with zero configuration, so it
// presents this constant, well-known LOCAL token — NOT a secret. The worker does not enforce any
// loopback restriction itself (it presents this token to whatever NANO_AGENTIC_URL is configured);
// the hub honours this well-known token from any origin (matching the open trusted-LAN posture of
// the engine itself). Kept in lock-step with the hub constant in nanobpm/nano-workforce
// (`app/agentic/channel.ts` LOCAL_AGENTIC_TOKEN). In secure mode (a real NANO_AGENTIC_SECRET) this
// is never used.
export const LOCAL_AGENTIC_TOKEN = 'nano-local';

// Passive update notifier (npm-style): refresh the latest published version
// from the registry in a detached background process at most once per day, and
// surface a one-line "update available" notice at most once per day. Never
// blocks a command and never fails one.
export const UPDATE_CACHE_FILE = 'update-check.json';
export const UPDATE_CHECK_TTL_MS = 24 * 60 * 60 * 1000;
export const UPDATE_NOTIFY_TTL_MS = 24 * 60 * 60 * 1000;

// ProcessOS is a closed beta distributed out-of-band: the binary lives in an
// S3 bucket whose base URL is handed to enabled users via PROCESSOS_DOWNLOAD_URL.
// `<base>/processos-<os>-<arch>[.exe]` is the per-platform binary and
// `<base>/version.json` is the {version,commit,updated} metadata the CI writes
// next to it (the analogue of npm's latest-version lookup for the nano plugin).
export const PROCESSOS_VERSION_META = 'version.json';
export const PROCESSOS_BINARY_META_FILE = 'processos-binary.json';
export const PROCESSOS_UPDATE_CACHE_FILE = 'processos-update-check.json';

// Issue #323: worker log lines (`nano work`) carry an ISO-8601 prefix so an
// intermittent failure rate can be read from the supervisor log files. Enabled
// by `workAgent` (text output only — never in JSON output mode).
export let workerLogTimestamps = false;
export function enableWorkerLogTimestamps(on = true) { workerLogTimestamps = !!on; }
/** Derive the flag from the CURRENT output mode (set on every `work` call, so a
 *  JSON-mode invocation after a text-mode one in the same process is reset). */
export function syncWorkerLogTimestamps() {
  enableWorkerLogTimestamps(!hostOutputIsJson());
  return workerLogTimestamps;
}

export function withLogTimestamps(logger, now = () => new Date().toISOString()) {
  if (!logger || logger.__nanoTimestamped) return logger;
  const wrapped = Object.create(logger);
  for (const level of ['info', 'warn', 'error', 'debug']) {
    if (typeof logger[level] !== 'function') continue;
    const fn = logger[level].bind(logger);
    wrapped[level] = (msg, ...rest) => (typeof msg === 'string' ? fn(`${now()} ${msg}`, ...rest) : fn(msg, ...rest));
  }
  Object.defineProperty(wrapped, '__nanoTimestamped', { value: true });
  return wrapped;
}

export function getLogger() {
  const base = getBaseLogger();
  // Re-check the CURRENT output mode on every call: a stale flag from an earlier
  // text-mode `work` must never timestamp a later JSON-mode command's logs.
  return workerLogTimestamps && !hostOutputIsJson() ? withLogTimestamps(base) : base;
}

export function getBaseLogger() {
  if (globalThis.c8ctl) {
    return globalThis.c8ctl.getLogger();
  }
  return {
    info: console.log,
    warn: console.warn,
    error: console.error,
    debug: () => {},
    // Primary command output, written to stdout as-is (mirrors the c8ctl host
    // logger's `output()`). Used for preformatted, non-structured content such
    // as the supervisor status table, whose newlines must survive verbatim.
    // Uses `process.stdout.write` (not `console.log`) so the content is emitted
    // literally — `console.log` applies `util.format` (mangling stray `%`
    // sequences) and would append its own newline; here we add exactly one
    // trailing newline when the text lacks one.
    output: (msg) => {
      const s = typeof msg === 'string' ? msg : String(msg);
      process.stdout.write(s.endsWith('\n') ? s : s + '\n');
    },
  };
}

/**
 * True when c8ctl's effective output mode is JSON.
 *
 * The plugin used to declare its own `--json` flag, but it collided with
 * c8ctl's new global `--json` and was dropped (see #122). As a result the
 * global `--json` (and persisted `output json` / `C8CTL_OUTPUT_MODE`) is no
 * longer delivered to the plugin as `flags.json`. Read the host's effective
 * output mode directly — the same signal c8ctl's own bundled plugins use — so
 * `workforce list/status` still emit machine-readable JSON on stdout.
 */
export function hostOutputIsJson() {
  const c = globalThis.c8ctl;
  if (!c) return false;
  try {
    if (c.outputMode === 'json') return true;
    const l = typeof c.getLogger === 'function' ? c.getLogger() : null;
    return !!l && l.mode === 'json';
  } catch {
    return false;
  }
}

/** Expand a leading `~` to the user's home directory. */
export function expandHome(p) {
  if (!p) return p;
  if (p === '~') return homedir();
  if (p.startsWith('~/')) return join(homedir(), p.slice(2));
  return p;
}

/**
 * Per-user home for this plugin: holds the cluster state file, per-node data
 * directories, and log files. Override with C8CTL_NANO_HOME.
 */
export function getStateHome() {
  const env = process.env.C8CTL_NANO_HOME;
  if (env) return expandHome(env);
  return defaultStateHome();
}

/**
 * The space-free XDG-style home (`~/.local/share/c8ctl-nano`). Since issue #388
 * this is the macOS default too: the old `~/Library/Application Support` path
 * has a space, which breaks many builds agents run in their workspaces.
 */
export function xdgStateHome(env = process.env, home = homedir()) {
  return join(env.XDG_DATA_HOME || join(home, '.local', 'share'), 'c8ctl-nano');
}

/** The pre-#388 macOS state home (path contains a space). */
export function legacyDarwinStateHome(home = homedir()) {
  return join(home, 'Library', 'Application Support', 'c8ctl-nano');
}

export function sameDir(a, b, realpath = realpathSync) {
  try { return realpath(a) === realpath(b); } catch { return false; }
}

/**
 * Resolve the macOS default layout (issue #388). Returns `{ stateHome, runsRoot, legacy }`:
 * - legacy path is a symlink to the new home → the legacy path literally (keeps
 *   the supervisor service label stable) with agent-runs under the new home;
 * - new home exists → the new home;
 * - only the legacy home exists → keep state/config/fleet there (existing hires
 *   and fleet survive the upgrade) but put agent workspaces in a space-free
 *   sibling `<xdg>/c8ctl-nano-agent-runs` (NOT inside the new home, so creating
 *   it never flips the next resolution away from the legacy state);
 * - neither exists → the new home.
 * Injectable fs seams make every case unit-testable on any OS.
 */
export function resolveDarwinStateLayout({ env = process.env, home = homedir(), exists = existsSync, realpath = realpathSync } = {}) {
  const fresh = xdgStateHome(env, home);
  const legacy = legacyDarwinStateHome(home);
  // Symlinked legacy → new home: same directory, but keep the LITERAL legacy path
  // as the state home so supervisorServiceHash() (which hashes the path) still
  // finds the existing LaunchAgent; agent workspaces use the space-free path.
  if (exists(legacy) && sameDir(legacy, fresh, realpath)) {
    return { stateHome: legacy, runsRoot: join(fresh, 'agent-runs'), legacy: true };
  }
  if (exists(fresh) || !exists(legacy)) {
    return { stateHome: fresh, runsRoot: join(fresh, 'agent-runs'), legacy: false };
  }
  return { stateHome: legacy, runsRoot: join(dirname(fresh), 'c8ctl-nano-agent-runs'), legacy: true };
}

/** The platform-default state home, ignoring any C8CTL_NANO_HOME override. */
export function defaultStateHome() {
  const home = homedir();
  switch (osPlatform()) {
    case 'darwin':
      return resolveDarwinStateLayout({ home }).stateHome;
    case 'win32':
      return join(
        process.env.LOCALAPPDATA || join(home, 'AppData', 'Local'),
        'c8ctl-nano',
      );
    default:
      return xdgStateHome(process.env, home);
  }
}

/**
 * Warning text when the agent-runs dir contains whitespace (issue #388), else
 * null. Logged at worker and supervisor start.
 */
export function agentRunsWhitespaceWarning(runsRoot = agentRunsRoot()) {
  if (!/\s/.test(runsRoot)) return null;
  return `agent workspaces dir "${runsRoot}" contains whitespace, which breaks many builds agents run there (configure scripts, make, MAVEN_OPTS, %20 in file URLs). Set C8CTL_NANO_HOME to a path without spaces (e.g. ~/.local/share/c8ctl-nano).`;
}

export function getStateFile() {
  return join(getStateHome(), STATE_FILE);
}

export function getDataDir() {
  return join(getStateHome(), 'data');
}

export function getLogDir() {
  return join(getStateHome(), 'logs');
}

export function agentRunsRoot() {
  if (!process.env.C8CTL_NANO_HOME && osPlatform() === 'darwin') return resolveDarwinStateLayout().runsRoot;
  return join(getStateHome(), 'agent-runs');
}
