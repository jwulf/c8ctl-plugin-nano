// Supervisor constants, `nano work` argument forwarding and status rendering. Moved from c8ctl-plugin.js.

import { clearScreenDown as rlClearScreenDown, cursorTo as rlCursorTo, moveCursor as rlMoveCursor } from 'node:readline';
import { readWorkerActivity } from '../../lib/supervisor-state.mjs';
import { pluginPackage } from '../../lib/config.mjs';
import { isPidAlive } from '../../lib/process.mjs';
import { formatDuration } from '../../lib/format.mjs';
import { coerceBool } from '../../lib/hires.mjs';
import { SETTLEMENT_PENDING_GHOST_TTL_MS, supervisorBlockedLines } from '../../lib/supervisor-client.mjs';
import { resolveConnectionProfile } from '../../lib/worker-names.mjs';
import { coerceEngineHealth } from '../../lib/engine-health-state.mjs';

// ---------------------------------------------------------------------------
// supervisor — run & manage a fleet of `nano work` children from one terminal.
//
// `nano work` needs the c8ctl host runtime (createClient), so worker loops
// cannot run inside a bare detached process. The supervisor is therefore a
// process *manager*: a detached daemon spawns one `c8ctl nano work <profile>`
// child per worker, restarts crashed children with capped backoff, and serves a
// control socket (newline-delimited JSON) used by both the management
// subcommands (status/add/remove/restart/stop/logs — no interactive surface
// needed) and the interactive `attach` console, which can be detached from
// (leaving the daemon running) or used to `stop` the whole fleet.
// ---------------------------------------------------------------------------

export const SUPERVISOR_BACKOFF_BASE_MS = 1_000;
export const SUPERVISOR_BACKOFF_MAX_MS = 30_000;
// A child that stayed up at least this long before exiting is not crash-looping,
// so its restart backoff is reset to zero.
export const SUPERVISOR_HEALTHY_UPTIME_MS = 60_000;
// Hard cap on a single connection's inbound buffer, so a misbehaving client
// can't grow the daemon's memory without bound with a newline-free frame.
export const SUPERVISOR_MAX_FRAME_BYTES = 1 << 20; // 1 MiB
// How often the daemon re-samples worker activity to push a refreshed status to
// attached consoles. The push is change-gated (see supervisorStatusSignature),
// so a quiet fleet stays silent; only real transitions (idle↔busy, a new job,
// restart/exit) reprint the table. `NANO_SUPERVISOR_MONITOR_MS=0` disables the
// live refresh (falling back to the attach-time snapshot + lifecycle events).
export const SUPERVISOR_MONITOR_INTERVAL_MS = 1_000;

// How often an *attached* console re-ages and repaints its pinned status block
// locally, so UPTIME / job-age advance even while the fleet is quiet and the
// daemon's change-gated push stays silent (issue #83). Pure client-side; no
// extra daemon traffic.
export const SUPERVISOR_LIVE_TICK_MS = 5_000;

// The `nano work` flags forwarded to each spawned child (reconstructed and
// normalized by `reconstructWorkArgs`, not passed through byte-for-byte).
// kind: 'value' → `--flag v`; 'boolean' → `--flag`; 'list' → repeated `--flag v`.
export const WORK_FORWARD_FLAGS = {
  'job-timeout': 'value',
  'recovery-window': 'value',
  'idle-timeout': 'value',
  'lock-grace': 'value',
  'poll-timeout': 'value',
  sandbox: 'value',
  image: 'value',
  'secret-resolver': 'value',
  'reap-age': 'value',
  'reap-interval': 'value',
  'min-free-mb': 'value',
  'clone-timeout': 'value',
  'on-engine-unreachable': 'value',
  transport: 'value',
  'keep-runs': 'boolean',
  stream: 'boolean',
  auto: 'boolean',
  'auto-scope': 'value',
  arg: 'list',
  env: 'list',
  'job-type': 'list',
};

/**
 * Reconstruct the `work` argv tail from a parsed flags object, so `supervisor
 * add <profile> [work flags]` forwards those flags to the spawned child. Pure.
 */
export function reconstructWorkArgs(flags) {
  const out = [];
  if (!flags || typeof flags !== 'object') return out;
  // `--auto-scope` is meaningless without `--auto` — `workAgent` exits fast with
  // "--auto-scope requires --auto". Forwarding the orphan flag to a supervised
  // worker would guarantee an immediate crash/restart loop, so drop it here at
  // the forwarding boundary when `--auto` is not truthy (mirrors that guard).
  // Parse booleans through `coerceBool()` so forwarding matches `workAgent`'s
  // parsing semantics — c8ctl may pass boolean flags as strings like `'1'`,
  // `'yes'` or `'on'`, and treating only `true`/`'true'` as enabled would
  // silently drop `--auto`/`--keep-runs`/`--stream` for supervised workers.
  const autoOn = coerceBool(flags.auto, false);
  for (const [name, kind] of Object.entries(WORK_FORWARD_FLAGS)) {
    if (name === 'auto-scope' && !autoOn) continue;
    const v = flags[name];
    if (v === undefined || v === null) continue;
    if (kind === 'boolean') {
      if (coerceBool(v, false)) out.push(`--${name}`);
    } else if (kind === 'list') {
      const items = Array.isArray(v) ? v : [v];
      for (const item of items) {
        if (item === undefined || item === null) continue;
        out.push(`--${name}`, String(item));
      }
    } else if (v !== '') {
      out.push(`--${name}`, String(v));
    }
  }
  return out;
}

// c8ctl strips the global `--profile` before the plugin parser sees it, so it
// never lands in `flags`; we recover it from `ctx.profile` and re-emit it as a
// `--profile` token in each supervised `nano work` child's argv (c8ctl core
// parses it position-independently as a global).
// Append a c8ctl global `--profile <conn>` token to a reconstructed `work` argv
// tail: the explicit `--profile` override (jwulf/c8ctl-plugin-nano#189) or,
// absent one, the profile active at add time (#351) — so a supervised worker is
// always pinned. Returns the argv unchanged only when no profile is known.
export function withConnectionProfileArg(workArgs, ctx) {
  // #351: pin the connection profile the worker was added for — the explicit
  // `--profile` or, absent one, the profile active at add time — so a later
  // `c8ctl use profile X` cannot silently retarget the fleet on its next restart.
  const active = globalThis.c8ctl && typeof globalThis.c8ctl.activeProfile === 'string' && globalThis.c8ctl.activeProfile.trim()
    ? globalThis.c8ctl.activeProfile.trim()
    : undefined;
  const conn = resolveConnectionProfile(ctx) || active;
  const base = Array.isArray(workArgs) ? workArgs : [];
  // Idempotent: an explicit `--profile`/`--profile=` already in the argv wins.
  if (base.some((t) => t === '--profile' || (typeof t === 'string' && t.startsWith('--profile=')))) return base;
  return conn ? [...base, '--profile', conn] : base;
}

/**
 * Split a supervised-worker name (`--name X`, `--name=X`, `-n X`) out of a raw
 * token list, returning `{ name, rest }` where `rest` is the remaining work
 * flags. Used by the interactive console's `add`, whose tokens aren't parsed by
 * the CLI flag layer. Last occurrence wins; a trailing `--name` with no value
 * yields `name: undefined`. Pure.
 */
export function extractNameFlag(parts) {
  const rest = [];
  let name;
  const list = Array.isArray(parts) ? parts : [];
  for (let i = 0; i < list.length; i++) {
    const tok = String(list[i]);
    const eq = /^(?:--name|-n)=(.*)$/.exec(tok);
    if (eq) { name = eq[1]; continue; }
    if (tok === '--name' || tok === '-n') {
      if (i + 1 < list.length) { name = String(list[i + 1]); i++; }
      continue;
    }
    rest.push(tok);
  }
  return { name: name != null && name.trim() !== '' ? name.trim() : undefined, rest };
}

/**
 * Upper bound on how many workers a single `supervisor add --instances N` may
 * spawn. Not a fleet cap (add again to grow further) — a typo guard, so a
 * fat-fingered `--instances 100000` can't fork-bomb the host in one keystroke.
 */
export const MAX_ADD_INSTANCES = 64;

/**
 * Parse the `--instances N` count for `supervisor add` / `workforce add`
 * (the caller passes its own `cmdLabel`, which appears in the over-cap error).
 * Accepts undefined/blank (defaults to 1), and a whole number in
 * `[1, MAX_ADD_INSTANCES]`. Rejects non-integers, zero/negatives, and anything
 * over the cap with a clear message. When a flag is repeated the last
 * occurrence wins (arrays are tolerated). Returns `{ count }` on success or
 * `{ error }` on rejection. Pure.
 */
export function parseInstancesCount(raw, cmdLabel = 'supervisor add') {
  const v = Array.isArray(raw) ? raw[raw.length - 1] : raw;
  if (v === undefined || v === null || (typeof v === 'string' && v.trim() === '')) {
    return { count: 1 };
  }
  const s = String(v).trim();
  if (!/^\d+$/.test(s)) return { error: `Invalid --instances "${v}": use a whole number between 1 and ${MAX_ADD_INSTANCES}.` };
  const n = Number.parseInt(s, 10);
  if (n < 1) return { error: `Invalid --instances "${v}": use a whole number between 1 and ${MAX_ADD_INSTANCES}.` };
  if (n > MAX_ADD_INSTANCES) {
    // `supervisor add` accumulates workers, so exceeding the cap can be worked
    // around by re-running the command. Workforce entries are updated in place,
    // so the cap is a hard per-entry maximum — the rerun hint would mislead.
    return {
      error: cmdLabel === 'supervisor add'
        ? `--instances ${n} exceeds the ${MAX_ADD_INSTANCES}-per-command cap; run "${cmdLabel}" again to add more.`
        : `--instances ${n} exceeds the ${MAX_ADD_INSTANCES}-per-entry maximum.`,
    };
  }
  return { count: n };
}

/**
 * Split `--instances N` / `--instances=N` out of a raw token list, returning
 * `{ count, rest, error }` where `rest` is the remaining work flags (with the
 * flag removed so it is never forwarded to `nano work`). Used by the interactive
 * console's `add`, whose tokens aren't parsed by the CLI flag layer. Last
 * occurrence wins; a trailing `--instances` with no value is treated as absent
 * (count 1), mirroring `extractNameFlag`. Pure.
 */
export function extractInstancesFlag(parts) {
  const rest = [];
  let raw;
  const list = Array.isArray(parts) ? parts : [];
  for (let i = 0; i < list.length; i++) {
    const tok = String(list[i]);
    const eq = /^--instances=(.*)$/.exec(tok);
    if (eq) { raw = eq[1]; continue; }
    if (tok === '--instances') {
      if (i + 1 < list.length) { raw = String(list[i + 1]); i++; }
      continue;
    }
    rest.push(tok);
  }
  return { ...parseInstancesCount(raw), rest };
}

/** Assign a unique, stable worker id from a profile name (pure). */
export function supervisorWorkerId(profile, taken) {
  const base = String(profile || '').trim() || 'worker';
  const set = taken instanceof Set ? taken : new Set(taken || []);
  if (!set.has(base)) return base;
  for (let i = 2; ; i++) {
    const candidate = `${base}#${i}`;
    if (!set.has(candidate)) return candidate;
  }
}

/**
 * Redact sensitive values from a reconstructed `work` argv before logging, so
 * supervisor logs never capture secrets. Both `--env NAME=VALUE` and the
 * inline `--env=NAME=VALUE` form become `NAME=***` (the value passed to
 * `nano work` is untouched). Pure.
 */
export function redactWorkArgs(args) {
  const out = [];
  const list = Array.isArray(args) ? args : [];
  const redactPair = (pair) => {
    const eq = pair.indexOf('=');
    return eq === -1 ? '***' : `${pair.slice(0, eq)}=***`;
  };
  for (let i = 0; i < list.length; i++) {
    const tok = String(list[i]);
    if (tok === '--env' && i + 1 < list.length) {
      out.push(tok, redactPair(String(list[i + 1])));
      i++;
    } else if (tok.startsWith('--env=')) {
      out.push(`--env=${redactPair(tok.slice('--env='.length))}`);
    } else {
      out.push(tok);
    }
  }
  return out;
}

/** Capped exponential restart backoff for a crash-looping child (pure). */
export function supervisorBackoffMs(restarts, base = SUPERVISOR_BACKOFF_BASE_MS, max = SUPERVISOR_BACKOFF_MAX_MS) {
  const n = Math.max(0, Number(restarts) || 0);
  return Math.min(max, base * 2 ** Math.min(n, 20));
}

/** Project a live/stored worker record to a status row (pure w.r.t. `now`).
 * `readActivity` is an injectable seam over readWorkerActivity (testing). */
export function summarizeSupervisorWorker(w, now = Date.now(), { readActivity = readWorkerActivity } = {}) {
  const alive = isPidAlive(w.pid);
  // Absolute base epoch (ms) the worker started, so an attached console can
  // re-age `uptimeMs` locally on each tick (see reageSupervisorStatus) without
  // the daemon re-broadcasting. `uptimeMs` is the value at snapshot time; it and
  // `startedAtMs` are kept in lock-step here so a consumer can use either.
  const startedAtEpoch = alive && w.startedAt ? new Date(w.startedAt).getTime() : null;
  const startedAtMs = Number.isFinite(startedAtEpoch) ? startedAtEpoch : null;
  const uptimeMs = startedAtMs != null ? Math.max(0, now - startedAtMs) : 0;
  // Per-job activity (supervised workers only). Guard on pid so a stale marker
  // left by a previous incarnation can't show a dead job as in-flight.
  let activity = null; // { state: 'busy'|'idle', jobs: [{ key, type, sinceMs, sinceEpochMs }] }
  let engine = null; // job-polling engine base URL this worker reported (#99)
  let agentic = null; // { status, mode, url, discovered } agentic-channel state (#99)
  let version = null; // #340: plugin code version this worker process loaded
  let drainStartedAtMs = null; // #340: when the worker began draining
  let ghAuth = null; // #293: { present, fingerprint, scopes, since, ageMs, lastCheckAgoMs } — never the token
  let engineHealth = null; // #543: { state: 'reachable'|'unreachable', sinceMs, consecutiveFailures, lastSuccessAt, lastError }
  let transport = null; // #548: 'falcon' | 'rest' job transport the worker reported
  let blocked = null; // #467: { reason, sinceMs } while the worker's secret preflight blocks leasing
  let servingNothing = null; // #333: { jobTypes, deployed } when no polled type is a deployed agent job type
  let discovery = null; // #453: { state, read, total } while `--auto` discovery is not complete
  if (alive) {
    const act = readActivity(w.id, w.activityFile);
    if (act && act.pid === w.pid) {
      const jobs = Array.isArray(act.jobs)
        ? act.jobs
            .map((j) => ({
            key: String(j.key),
            type: j.type ?? null,
            // Both the snapshot-time duration and its absolute base, so the
            // console can re-age the job cell locally (mirrors uptimeMs above).
            sinceMs: Number.isFinite(j.since) ? Math.max(0, now - j.since) : null,
            sinceEpochMs: Number.isFinite(j.since) ? j.since : null,
            // #254: carry the settlement-pending flag (+ which settle call was
            // stuck) so the JOB cell can surface the stuck window; a plain running
            // job leaves both absent/false.
            settlementPending: Boolean(j.settlementPending),
            settlePhase: j.settlementPending ? (j.settlePhase ?? null) : null,
          }))
            // #254: enforce the ghost TTL at READ time too. writeActivity prunes
            // expired ghosts only when it runs, but an idle worker stops writing
            // activity, so a persisted ghost would otherwise linger in the JOB cell
            // past its TTL. Drop a settlement-pending entry once it is older than
            // SETTLEMENT_PENDING_GHOST_TTL_MS so it self-expires as documented even
            // on a quiet worker. A running job (no epoch, or not pending) is kept.
            .filter((j) => !(j.settlementPending && j.sinceEpochMs != null && now - j.sinceEpochMs > SETTLEMENT_PENDING_GHOST_TTL_MS))
        : [];
      // A worker with ONLY settlement-pending ghosts is idle (it no longer runs
      // them) — derive busy from the actively-running jobs, never a ghost (#254).
      activity = { state: jobs.some((j) => !j.settlementPending) ? 'busy' : 'idle', jobs };
      // Engine + agentic-channel status ride the same pid-guarded marker, so a
      // stale incarnation can't show a dead worker as connected to a hub.
      engine = typeof act.engine === 'string' && act.engine ? act.engine : null;
      version = typeof act.version === 'string' && act.version ? act.version : null;
      drainStartedAtMs = Number.isFinite(act.drainStartedAt) ? act.drainStartedAt : null;
      // #467: secret-preflight block (untrusted marker → coerce).
      blocked = act.blocked && typeof act.blocked === 'object' && typeof act.blocked.reason === 'string'
        ? { reason: act.blocked.reason.replace(/[<>]/g, '').slice(0, 300), sinceMs: Number.isFinite(act.blocked.sinceMs) ? act.blocked.sinceMs : null, ...(act.blocked.kind === 'disk' ? { kind: 'disk' } : {}) }
        : null;
      agentic = act.agentic && typeof act.agentic === 'object' ? act.agentic : null;
      // #333 (untrusted marker → coerce to string arrays).
      servingNothing = act.servingNothing && typeof act.servingNothing === 'object' && Array.isArray(act.servingNothing.jobTypes)
        ? { jobTypes: act.servingNothing.jobTypes.filter((t) => typeof t === 'string').slice(0, 64), deployed: (Array.isArray(act.servingNothing.deployed) ? act.servingNothing.deployed : []).filter((t) => typeof t === 'string').slice(0, 256) }
        : null;
      // #453 (untrusted marker → coerce).
      const d = act.discovery;
      const count = (n) => (Number.isInteger(n) && n >= 0 ? n : null);
      discovery = d && (d.state === 'partial' || d.state === 'failed') ? { state: d.state, read: count(d.read), total: count(d.total) } : null;
      engineHealth = coerceEngineHealth(act.engineHealth);
      transport = act.transport === 'falcon' || act.transport === 'rest' ? act.transport : null; // #548
      // #293: the gh token identity rides the same marker. Re-age the ticking
      // durations from the stamped `since`/marker `updatedAt` so a console that
      // re-ages locally (and a status snapshot read seconds later) shows a
      // current age, not the write-time one. Never carries the token value.
      if (act.ghAuth && typeof act.ghAuth === 'object') {
        const g = act.ghAuth;
        const ageMs = Number.isFinite(g.since) ? Math.max(0, now - g.since) : (Number.isFinite(g.ageMs) ? g.ageMs : null);
        const lastCheckAgoMs = Number.isFinite(act.updatedAt) && Number.isFinite(g.lastCheckAgoMs)
          ? Math.max(0, now - act.updatedAt + g.lastCheckAgoMs)
          : (Number.isFinite(g.lastCheckAgoMs) ? g.lastCheckAgoMs : null);
        // Coerce the identity strings at the (untrusted) marker boundary: a
        // malformed/tampered/older marker could carry a non-string `scopes` or
        // `fingerprint` (a number, array, object), and a downstream string op
        // (e.g. `scopes.split(',')` in supervisorGhAuthCell) would THROW and
        // crash `supervisor status` (Copilot review on #294). Keep only real
        // strings; anything else degrades to null (rendered as `?`/unknown).
        ghAuth = { present: g.present === true, fingerprint: typeof g.fingerprint === 'string' ? g.fingerprint : null, scopes: typeof g.scopes === 'string' ? g.scopes : null, since: Number.isFinite(g.since) ? g.since : null, ageMs, lastCheckAgoMs };
      }
    }
    // No marker (or a stale-pid one): leave activity null → rendered as unknown.
  }
  return {
    id: w.id,
    profile: w.profile,
    pid: alive ? w.pid : null,
    state: w.stopping ? 'stopping' : alive ? 'running' : 'down', cpus: alive && typeof w.cpus === 'string' ? w.cpus : null,
    restarts: Number(w.restarts) || 0,
    // True when the worker last exited with NANO_EXIT_CONFIG (a NON-RESTARTABLE
    // configuration failure) — the daemon left it down rather than restart-looping
    // (thread 4118560521). Surfaced so `supervisor status` shows WHY it is down.
    configFailed: w.configFailed === true,
    uptimeMs,
    startedAtMs,
    lastExit: w.lastExit ?? null,
    args: Array.isArray(w.args) ? w.args : [],
    // The per-worker log path (logs/supervisor/worker-<id>.log). Carried through
    // so `supervisor status` can surface it (see formatSupervisorLogsLines);
    // null when the source record predates it (e.g. an older persisted state).
    logFile: w.logFile ?? null,
    activity,
    engine,
    agentic,
    ghAuth,
    blocked,
    servingNothing,
    discovery,
    engineHealth,
    // #502: engine credential health, derived from engineHealth (JSON consumers).
    engineAuth: engineAuthOf(engineHealth),
    transport,
    // #340: code version + drain visibility. `drainingMs` is how long this
    // worker has been draining; `stoppingIdleMs` how long it has sat in
    // `stopping` with NO job (the #339 wedge clock) — flagged by the renderer.
    version,
    // `*SinceMs` are the ABSOLUTE epochs behind the two clocks (#340 review), so
    // an attached console can re-age them locally (reageSupervisorStatus).
    ...(() => {
      const since = drainStartedAtMs ?? (w.stopping && Number.isFinite(w.drainSignalledAt) ? w.drainSignalledAt : null);
      const drainingSinceMs = alive && Number.isFinite(since) ? since : null;
      const stoppingIdleSinceMs = alive && w.stoppingIdle && Number.isFinite(w.stoppingIdle.since) ? w.stoppingIdle.since : null;
      return {
        drainingSinceMs,
        drainingMs: drainingSinceMs != null ? Math.max(0, now - drainingSinceMs) : null,
        stoppingIdleSinceMs,
        stoppingIdleMs: stoppingIdleSinceMs != null ? Math.max(0, now - stoppingIdleSinceMs) : null,
      };
    })(),
    // #340: old-code children still draining after a surge-then-drain reload.
    retiring: (Array.isArray(w.retiring) ? w.retiring : []).filter((r) => r && !r.exited && isPidAlive(r.pid)).map((r) => {
      const ract = readActivity(w.id, r.activityFile);
      const own = ract && ract.pid === r.pid;
      const jobs = own && Array.isArray(ract.jobs) ? ract.jobs.filter((j) => j && !j.settlementPending).map((j) => String(j.key)) : [];
      return {
        pid: r.pid,
        version: own && typeof ract.version === 'string' ? ract.version : null,
        drainingSinceMs: Number.isFinite(r.drainSignalledAt) ? r.drainSignalledAt : null,
        drainingMs: Number.isFinite(r.drainSignalledAt) ? Math.max(0, now - r.drainSignalledAt) : null,
        stoppingIdleSinceMs: r.stoppingIdle && Number.isFinite(r.stoppingIdle.since) ? r.stoppingIdle.since : null,
        stoppingIdleMs: r.stoppingIdle && Number.isFinite(r.stoppingIdle.since) ? Math.max(0, now - r.stoppingIdle.since) : null,
        jobs,
      };
    }),
  };
}

/**
 * A stable fingerprint of the fleet's *observable* state for change detection.
 * Deliberately excludes ticking durations (uptimeMs, per-job sinceMs) so that a
 * merely-elapsing clock doesn't count as a change — only real transitions (a
 * worker going up/down, idle↔busy, picking up/finishing a job, a restart) alter
 * the signature. For a settlement-pending ghost it also folds in the STABLE
 * pending-instance identity (sinceEpochMs + settlePhase, not the ticking sinceMs)
 * so a same-key job that fails settlement again between ticks — yielding a fresh
 * ghost with a new sinceEpochMs — is detected as a change and repaints, rather
 * than being masked by the previous ghost's identical [key,type,sp] tuple.
 * The daemon uses this to push a refreshed status to attached consoles only when something actually changed, keeping a quiet fleet silent.
 * `workers` is an array of `summarizeSupervisorWorker` results.
 */
export function supervisorStatusSignature(workers) {
  const list = Array.isArray(workers) ? workers : [];
  return JSON.stringify(
    list.map((w) => [
      w.id,
      w.profile ?? '',
      w.state,
      w.pid ?? 0,
      Number(w.restarts) || 0,
      w.lastExit ?? '', w.cpus ?? '', // #511: a CPU-only rebalance must repaint attached consoles
      w.activity ? w.activity.state : null,
      w.activity
        ? w.activity.jobs.map((j) => `${j.key}\u0000${j.type ?? ''}\u0000${j.settlementPending ? `sp\u0000${j.sinceEpochMs ?? ''}\u0000${j.settlePhase ?? ''}` : ''}`).sort()
        : null,
      // Engine + agentic-channel status: a connect/disconnect or an engine
      // change is a real transition that must repaint attached consoles (#99).
      w.engine ?? '',
      w.agentic ? (w.agentic.status ?? '') : null,
      // #467: the secret-preflight block (stable reason + sinceMs) — a block or
      // recovery on an otherwise-idle worker must repaint attached consoles.
      w.blocked ? `${w.blocked.reason ?? ''}\u0000${w.blocked.sinceMs ?? ''}` : null,
      // #543: an engine-reachability transition repaints attached consoles.
      w.engineHealth ? `${w.engineHealth.state}\u0000${w.engineHealth.sinceMs ?? ''}` : null,
      // #333: a serving-nothing flip (and the types it shows) repaints attached consoles.
      w.discovery ? `${w.discovery.state} ${w.discovery.read}/${w.discovery.total}` : '',
      w.servingNothing
        ? `${(w.servingNothing.jobTypes || []).join(',')}\u0000${(w.servingNothing.deployed || []).join(',')}`
        : null,
      // #293: the gh credential IDENTITY — presence, fingerprint, scopes, and the
      // token's `since` epoch. A token rotation / scope change / logout on an
      // otherwise-idle worker is a real transition the attached console must
      // repaint for (the GH AUTH cell changes), so fold it into the signature.
      // Deliberately EXCLUDES the ticking durations (ageMs, lastCheckAgoMs) —
      // those merely elapse and are re-aged locally (see reageSupervisorStatus),
      // so including them would make every clock tick a spurious "change".
      w.ghAuth
        ? `${w.ghAuth.present ? 1 : 0}\u0000${w.ghAuth.fingerprint ?? ''}\u0000${w.ghAuth.scopes ?? ''}\u0000${w.ghAuth.since ?? ''}`
        : null,
      // #340 review: drain/wedge TRANSITIONS (stable epochs, never the ticking
      // durations) for the worker and each retiring old-code child, so a drain
      // starting/ending, a child going idle (wedge clock arming) or exiting
      // repaints an otherwise-quiet console. Durations re-age locally.
      w.version ?? '',
      `${w.drainingSinceMs ?? ''}\u0000${w.stoppingIdleSinceMs ?? ''}`,
      (Array.isArray(w.retiring) ? w.retiring : []).map((r) =>
        `${r.pid}\u0000${r.version ?? ''}\u0000${r.drainingSinceMs ?? ''}\u0000${r.stoppingIdleSinceMs ?? ''}\u0000${(Array.isArray(r.jobs) ? [...r.jobs].sort() : []).join(',')}`),
    ]),
  );
}

/** One-line JOB cell for a status row: the serviced job key, `idle`, or `-`. */
export function supervisorJobCell(w) {
  if (w.state !== 'running') return '-';
  // #467: a worker whose secret preflight holds leasing shut is not idle.
  if (w.blocked && typeof w.blocked === 'object' && w.blocked.reason) {
    const running = Array.isArray(w.activity?.jobs) ? w.activity.jobs.filter((j) => j && !j.settlementPending) : [];
    if (running.length === 0) return `${w.blocked.kind === 'disk' ? 'paused' : 'blocked'}: ${w.blocked.reason}`;
  }
  const a = w.activity;
  if (!a) return '?'; // alive but not reporting (older worker / marker not yet written)
  const jobs = Array.isArray(a.jobs) ? a.jobs : [];
  const running = jobs.filter((j) => !j.settlementPending);
  const pending = jobs.filter((j) => j.settlementPending);
  // #254: a worker with no running job but a stuck settlement shows the
  // settlement-pending window (job key + how long it's been stuck) rather than a
  // bare `idle`, so an operator can see (and act on) a job caught between an
  // agent's side effect and broker settlement instead of inferring it.
  if (running.length === 0) {
    // #333: an idle worker that polls no deployed agent job type is NOT a healthy idle.
    if (pending.length === 0 && w.servingNothing && typeof w.servingNothing === 'object') {
      return `serving-nothing (polls ${(w.servingNothing.jobTypes || []).join(',') || 'none'}; not deployed — re-add with --auto)`;
    }
    // #453: `--auto` types may be missing until a pass has read every definition.
    if (pending.length === 0 && w.discovery) {
      return w.discovery.state === 'failed' ? 'idle (discovery failed, retrying)' : `idle (discovery partial: ${w.discovery.read ?? '?'}/${w.discovery.total ?? '?'} definitions)`;
    }
    if (pending.length === 0) return 'idle';
    const [first] = pending;
    const dur = first.sinceMs != null ? ` (${formatDuration(first.sinceMs)})` : '';
    const more = pending.length > 1 ? ` +${pending.length - 1}` : '';
    return `${first.key} settlement-pending${more}${dur}`;
  }
  const [first, ...rest] = running;
  const dur = first.sinceMs != null ? ` (${formatDuration(first.sinceMs)})` : '';
  // Fold any additional running jobs AND settlement-pending ghosts into the +N.
  const extra = rest.length + pending.length;
  const more = extra > 0 ? ` +${extra}` : '';
  return `${first.key}${more}${dur}`;
}

/**
 * ENGINE cell: the authority (host:port) of the engine this worker polls jobs
 * from, so an operator can see cross-machine fleets at a glance. `-` for a
 * down/stopping worker, `?` for a live worker not (yet) reporting or on an
 * older build whose marker predates this field. A non-URL engine string falls
 * back to the raw value.
 */
// #548: the job transport rides the ENGINE cell, e.g. `localhost:8080 [falcon]`.
const withTransport = (cell, w) => (w.transport === 'falcon' || w.transport === 'rest' ? `${cell} [${w.transport}]` : cell);

export function supervisorEngineCell(w) {
  if (w.state !== 'running') return '-';
  if (!w.activity) return '?'; // alive but not reporting
  if (!w.engine) return '?'; // reporting, but marker predates the engine field
  try {
    const host = new URL(w.engine).host || String(w.engine); // a scheme-less string parses host-empty
    return withTransport(w.engineHealth?.state === 'unreachable' ? `${host} (unreachable)` : host, w);
  } catch { return withTransport(w.engineHealth?.state === 'unreachable' ? `${w.engine} (unreachable)` : String(w.engine), w); }
}

/**
 * AGENTIC cell: the visibility-channel status word
 * (`connected`/`connecting`/`disconnected`/`advisory`/`off`/`starting`), so an
 * operator can tell whether presence actually reached the Workforce hub. `-`
 * for a down/stopping worker, `?` for a live worker not (yet) reporting or on an
 * older build whose marker predates this field.
 */
export function supervisorAgenticCell(w) {
  if (w.state !== 'running') return '-';
  if (!w.activity) return '?'; // alive but not reporting
  if (!w.agentic || !w.agentic.status) return '?'; // marker predates the agentic field
  return String(w.agentic.status);
}

/**
 * #502: engine credential health derived from a coerced `engineHealth`:
 * `{ state: 'ok'|'rejected'|'unknown', status, sinceMs }`, or null when the worker
 * does not report engine health. `unknown` while the engine is unreachable (no
 * answer, so no verdict on the credential). Never carries a credential.
 */
export function engineAuthOf(h) {
  if (!h || typeof h !== 'object') return null;
  if (h.state === 'auth-rejected') return { state: 'rejected', status: h.authStatus ?? null, sinceMs: Number.isFinite(h.sinceMs) ? h.sinceMs : null };
  if (h.state === 'unreachable') return { state: 'unknown', status: null, sinceMs: null };
  return { state: 'ok', status: null, sinceMs: null };
}

/**
 * ENGINE AUTH cell (#502): `ok`, `REJECTED 401 since 03:33Z`, `?` (unreachable
 * or not reported by an older worker), `-` for a worker that is not running.
 */
export function supervisorEngineAuthCell(w) {
  if (w.state !== 'running') return '-';
  const a = engineAuthOf(w.engineHealth);
  if (!a || a.state === 'unknown') return '?';
  if (a.state === 'ok') return 'ok';
  const since = Number.isFinite(a.sinceMs) ? ` since ${new Date(a.sinceMs).toISOString().slice(11, 16)}Z` : '';
  return `REJECTED ${a.status ?? '401/403'}${since}`;
}

/**
 * GH AUTH cell (#293): the cached gh token's age + scopes, so "this worker is
 * holding a stale token" is a one-line check instead of a manual
 * /proc/<pid>/environ vs `gh auth token` comparison. `-` for a down/stopping
 * worker, `?` for a live worker not (yet) reporting or on an older build whose
 * marker predates the field, `none` when gh is missing/not logged in. The
 * fingerprint is available in the status JSON (and the worker log) when two
 * workers need to be told apart; the table keeps the cell narrow (age + scopes).
 */
export function supervisorGhAuthCell(w) {
  if (w.state !== 'running') return '-';
  if (!w.activity) return '?'; // alive but not reporting
  const g = w.ghAuth;
  if (!g) return '?'; // marker predates the ghAuth field
  if (!g.present) return 'none';
  const age = g.ageMs != null ? formatDuration(g.ageMs) : '?';
  // Defensive against a malformed activity marker (untrusted JSON): only call
  // string ops on a real string, so a non-string `scopes` (a corrupt/older/
  // tampered marker) renders `?` instead of throwing and crashing the whole
  // status table (Copilot review on #294). statusFromActivity already coerces at
  // the marker boundary; this is the belt-and-braces at the render edge, which
  // also runs on frames built elsewhere (e.g. reageSupervisorStatus passthrough).
  const scopes = typeof g.scopes === 'string' && g.scopes ? g.scopes.split(',').map((s) => s.trim()).filter(Boolean).join(',') : '?';
  return `${age} [${scopes}]`;
}

/**
 * Re-age a supervisor status snapshot to `now`, recomputing the ticking
 * durations (`uptimeMs`, per-job `sinceMs`) from the absolute base epochs the
 * daemon includes (`startedAtMs`, `sinceEpochMs`). This lets an attached
 * console tick UPTIME / job-age locally on its own timer — no re-broadcast —
 * so a quiet-but-busy fleet's clocks still advance. Pure: returns a new object,
 * never mutates its input. Workers whose base epoch is absent (an older daemon,
 * or a down worker with no start) keep their snapshot-time value. Non-array /
 * non-object shapes pass through untouched, so it is safe on any frame.
 */
export function reageSupervisorStatus(status, now = Date.now()) {
  if (!status || typeof status !== 'object') return status;
  const workers = Array.isArray(status.workers) ? status.workers : null;
  if (!workers) return status;
  return {
    ...status,
    workers: workers.map((w) => {
      if (!w || typeof w !== 'object') return w;
      const uptimeMs =
        Number.isFinite(w.startedAtMs) ? Math.max(0, now - w.startedAtMs) : w.uptimeMs;
      let activity = w.activity;
      if (activity && Array.isArray(activity.jobs)) {
        const jobs = activity.jobs
          .map((j) =>
            j && typeof j === 'object' && Number.isFinite(j.sinceEpochMs)
              ? { ...j, sinceMs: Math.max(0, now - j.sinceEpochMs) }
              : j,
          )
          // #254 (#256 review): apply the same read-time ghost TTL while re-aging.
          // An attached console re-ages the cached snapshot on every tick (it never
          // rebuilds it via summarizeSupervisorWorker), so with NANO_SUPERVISOR_MONITOR_MS=0
          // — or simply between status frames — a settlement-pending ghost past its
          // TTL would otherwise render indefinitely. Drop it here too so it
          // self-expires as documented on the live view. A running job (no epoch, or
          // not pending) is kept.
          .filter((j) => !(j && typeof j === 'object' && j.settlementPending && Number.isFinite(j.sinceEpochMs) && now - j.sinceEpochMs > SETTLEMENT_PENDING_GHOST_TTL_MS));
        // Re-derive busy/idle from the surviving actively-running jobs (a pure ghost
        // is idle), mirroring summarizeSupervisorWorker — so expiring the last ghost
        // flips the worker to idle instead of leaving a stale 'busy'.
        const state = jobs.some((j) => j && typeof j === 'object' && !j.settlementPending) ? 'busy' : 'idle';
        activity = { ...activity, jobs, state };
      }
      // #293: re-age the gh credential's AGE from its absolute `since` epoch, the
      // same way uptime/job-age tick locally — otherwise an attached console that
      // re-ages the cached snapshot on every tick (never rebuilding it via
      // summarizeSupervisorWorker) would freeze the GH AUTH cell's age at its
      // snapshot-time value. `lastCheckAgoMs` is RELATIVE (no absolute base rides
      // the frame), so it cannot be re-aged here and is left as-is.
      let ghAuth = w.ghAuth;
      if (ghAuth && typeof ghAuth === 'object' && Number.isFinite(ghAuth.since)) {
        ghAuth = { ...ghAuth, ageMs: Math.max(0, now - ghAuth.since) };
      }
      // #340 review: re-age the drain / stopping-idle (wedge) clocks of the worker
      // and of each retiring old-code child from their absolute epochs, so a
      // quiet console's drain durations advance and the wedge warning appears.
      const reage = (o) => {
        if (!o || typeof o !== 'object') return o;
        const out = { ...o };
        if (Number.isFinite(o.drainingSinceMs)) out.drainingMs = Math.max(0, now - o.drainingSinceMs);
        if (Number.isFinite(o.stoppingIdleSinceMs)) out.stoppingIdleMs = Math.max(0, now - o.stoppingIdleSinceMs);
        return out;
      };
      const drain = reage(w);
      const retiring = Array.isArray(w.retiring) ? w.retiring.map(reage) : w.retiring;
      return { ...w, uptimeMs, activity, ghAuth, drainingMs: drain.drainingMs, stoppingIdleMs: drain.stoppingIdleMs, retiring };
    }),
  };
}

/**
 * Clamp a line to `width` display columns, appending `…` when it is truncated,
 * so a pinned in-place status block keeps one logical line per terminal row —
 * the invariant the console's redraw cursor-math depends on (a wrapped row
 * would desync the up-count). `width < 1` or a non-finite width is treated as
 * "no clamp". Pure.
 */
export function clampToWidth(line, width) {
  const s = String(line ?? '');
  if (!Number.isFinite(width) || width < 1 || s.length <= width) return s;
  if (width === 1) return '…';
  return s.slice(0, width - 1) + '…';
}

/**
 * Issue #839: make readline echo a paste as it echoes typing. Inside a pasted
 * chunk it turns `isCompletionEnabled` off and then writes characters without
 * its wrap handling: a line that exactly fills the width takes one row fewer
 * than when typed, and `prevRows` stays stale. The console has no completer, so
 * the flag does nothing else here; keep it on and both row counts are exact.
 */
export function uniformReadlineEcho(rl) {
  Object.defineProperty(rl, 'isCompletionEnabled', { get: () => true, set() {}, configurable: true });
  return rl;
}

/**
 * Issue #839: terminal rows the echo of a submitted `line` (prompt included)
 * took before Enter moved to the next row. `rl` is the readline interface that
 * echoed it, and its own `getCursorPos()` gives the answer, so wide, combining
 * and tab characters count as readline drew them, and a line that exactly fills
 * the width counts the extra row readline allocates (`rl` must have been through
 * `uniformReadlineEcho`, or a pasted line does not get that row). Asked of a derived object:
 * by the 'line' event readline has already cleared its own line.
 */
export function inputEchoRows(rl, line) {
  const text = String(line ?? '');
  const at = Object.create(rl, { line: { value: text }, cursor: { value: text.length } });
  return at.getCursorPos().rows + 1;
}

/**
 * Issue #839: the part of the status `upgrade` block that changes what the
 * attach view shows, without its elapsed time, so the daemon monitor pushes a
 * frame when an upgrade starts, changes state or settles, but a quiet fleet
 * causes no pushes.
 */
export function upgradeStatusSignature(block) {
  if (!block || typeof block !== 'object') return '';
  const { sinceEpochMs, ...rest } = block; // eslint-disable-line no-unused-vars
  return JSON.stringify(rest, Object.keys(rest).sort());
}

/**
 * A pinned in-place status "block" for the attached `supervisor>` console
 * (issue #83). Instead of appending a fresh table on every change, it keeps a
 * single block just above the readline prompt and *mutates it in place*:
 * `status()` / `repaint()` erase the previously-painted rows (cursor up N +
 * clear-to-end) and redraw, so the table updates without scrolling a new copy
 * into the backlog. `write()` emits scrolling history (events, command replies)
 * above the block. Durations are re-aged to `now()` on every paint (see
 * reageSupervisorStatus) so a ~5s tick advances UPTIME / job-age with no
 * re-broadcast. On a non-TTY (`isTty === false`) there is no cursor addressing:
 * `status()` appends the table and `write()` is a plain line — the classic
 * behavior. Each block line is clamped to the terminal width so one logical
 * line is exactly one terminal row, keeping the erase cursor-math exact.
 *
 * Dependencies are injected (stream, columns getter, prompt refresh, the console's
 * readline interface once it exists, clock) so
 * the render orchestration is unit-testable against a fake capturing stream.
 */
export function createSupervisorLiveView({
  stream,
  isTty,
  columns = () => 80,
  refreshPrompt = () => {},
  getReadline = () => null,
  now = () => Date.now(),
}) {
  let lastStatus = null;
  let blockLines = 0; // terminal rows the block currently occupies
  // Issue #839: rows the terminal's own echo of submitted input (prompt + line +
  // Enter) pushed the cursor below the block since the last erase. Erase must
  // climb over them too, or the block's first rows stay in the scrollback.
  let inputRows = 0;

  const blockText = () => {
    if (!lastStatus) return '';
    const cols = columns();
    return formatSupervisorStatus(reageSupervisorStatus(lastStatus, now()))
      .split('\n')
      .map((l) => clampToWidth(l, cols))
      .join('\n');
  };

  // Erase the painted block (if any) + the prompt line, leaving the cursor at
  // column 0 on the row where the block should restart.
  const erase = () => {
    rlCursorTo(stream, 0);
    // Unsubmitted input may wrap too: readline keeps the cursor's row within it
    // in `prevRows` (0 right after Enter). The rows are erased here, so reset it,
    // or the next prompt refresh climbs them again, into the new block.
    const rl = getReadline();
    const up = blockLines + inputRows + (rl?.prevRows || 0);
    if (up > 0) rlMoveCursor(stream, 0, -up);
    rlClearScreenDown(stream);
    inputRows = 0;
    if (rl) rl.prevRows = 0;
  };

  // Draw the (re-aged) block, then re-render the prompt below it.
  const draw = () => {
    const text = blockText();
    if (text) { stream.write(text + '\n'); blockLines = text.split('\n').length; }
    else blockLines = 0;
    refreshPrompt();
  };

  return {
    /** New snapshot → mutate the block in place (TTY) or append it (non-TTY). */
    status(frame) {
      lastStatus = frame;
      if (isTty) { erase(); draw(); }
      else { stream.write('\n'); stream.write(formatSupervisorStatus(reageSupervisorStatus(frame, now())) + '\n'); }
    },
    /** Repaint the current snapshot re-aged to now (the ~5s tick / resize). */
    repaint() { if (isTty && lastStatus) { erase(); draw(); } },
    /** Scrolling history above the block; a plain append on a non-TTY. */
    write(text) {
      const s = String(text);
      if (!isTty) { stream.write(s + '\n'); return; }
      erase();
      stream.write(s + '\n');
      draw();
    },
    /**
     * Issue #839: the user pressed Enter on `line`. The terminal echoed the
     * prompt + line (wrapping at the width) and moved the cursor to the next
     * row, so the next erase must climb those rows as well. Call once per
     * submitted line (a multi-line paste calls it per line).
     */
    inputEntered(line) {
      if (!isTty) return;
      const rl = getReadline();
      inputRows += rl ? inputEchoRows(rl, line) : 1;
    },
    /** Rows the block currently occupies (test/inspection). */
    blockRows() { return blockLines; },
    /** Whether a snapshot has been received (test/inspection). */
    hasStatus() { return lastStatus != null; },
  };
}

/**
 * The `Logs:` block for `supervisor status`, derived purely from the status
 * payload so it renders identically for a live daemon status and a synthesized
 * one. Lists the daemon log and each worker's log file, plus a hint at the
 * existing tailer. Returns an empty array (no section) when no log path is
 * known — an older persisted state, or a dead daemon whose frame carried none.
 */
/**
 * #340: per-worker code version + drain visibility under the status table:
 * each worker's version (when known), how long a draining worker — or an
 * old-code child retiring after a surge reload — has been draining, and a
 * warning for one stuck in `stopping` with no job (pure).
 */
export function formatSupervisorDrainLines(workers, { wedgeWarnMs = 60_000 } = {}) {
  const out = [];
  for (const w of Array.isArray(workers) ? workers : []) {
    const id = String(w.id);
    if (w.state === 'stopping' && Number.isFinite(w.drainingMs)) {
      const busy = w.activity && w.activity.state === 'busy';
      let line = `  draining:   ${id}${w.version ? ` (code ${w.version})` : ''} for ${formatDuration(w.drainingMs)}${busy ? ' — finishing its job' : ''}`;
      if (Number.isFinite(w.stoppingIdleMs) && w.stoppingIdleMs >= wedgeWarnMs) line += ` — ⚠ stopping with no job for ${formatDuration(w.stoppingIdleMs)}`;
      out.push(line);
    }
    for (const r of Array.isArray(w.retiring) ? w.retiring : []) {
      let line = `  retiring:   ${id} old pid ${r.pid}${r.version ? ` (code ${r.version})` : ''}${w.version ? ` → new ${w.version}` : ''}`;
      line += Number.isFinite(r.drainingMs) ? ` draining for ${formatDuration(r.drainingMs)}` : ' (replacement booting)';
      if (Array.isArray(r.jobs) && r.jobs.length) line += ` — finishing job ${r.jobs.join(', ')}`;
      if (Number.isFinite(r.stoppingIdleMs) && r.stoppingIdleMs >= wedgeWarnMs) line += ` — ⚠ stopping with no job for ${formatDuration(r.stoppingIdleMs)}`;
      out.push(line);
    }
  }
  const versions = new Set((Array.isArray(workers) ? workers : []).map((w) => w.version).filter(Boolean));
  if (versions.size > 1) {
    out.push(`  versions:   ${(Array.isArray(workers) ? workers : []).filter((w) => w.version).map((w) => `${w.id}=${w.version}`).join('  ')}`);
  }
  return out.length ? ['', ...out] : [];
}

export function formatSupervisorLogsLines(status) {
  const daemonLog = status?.daemon?.logFile || null;
  const workers = Array.isArray(status?.workers) ? status.workers : [];
  const workerLogs = workers
    .filter((w) => w && w.logFile)
    .map((w) => ({ label: String(w.id), path: String(w.logFile) }));
  const entries = [];
  if (daemonLog) entries.push({ label: 'daemon', path: String(daemonLog) });
  for (const w of workerLogs) entries.push(w);
  if (entries.length === 0) return [];
  const labelWidth = Math.max(...entries.map((e) => e.label.length));
  const out = ['', 'Logs:'];
  for (const e of entries) out.push(`  ${e.label.padEnd(labelWidth)}  ${e.path}`);
  out.push('  View: c8ctl nano supervisor logs [<id>] [--follow]');
  return out;
}

/** Render a supervisor status object as an aligned text table. */
export function formatSupervisorStatus(status) {
  const lines = [];
  const d = status.daemon || {};
  const alive = d.pid ? isPidAlive(d.pid) : false;
  lines.push('Supervisor:');
  lines.push(`  daemon pid: ${d.pid ?? '-'} ${alive ? '(alive)' : '(dead — stale state)'}`);
  if (d.version) lines.push(`  version:    ${d.version}`);
  // Flag a code update the running daemon hasn't adopted yet: the plugin on disk
  // has advanced past the daemon's version (e.g. after `nano update`). A rolling
  // `supervisor reload` adopts the new WORKER code with zero downtime; a daemon
  // restart is needed for new SUPERVISOR code. `status.pluginVersion` is only
  // present on a live socket `status` frame; the socket-unreachable fallback
  // (`statusFromState()`) has no such field, so read the on-disk package version
  // locally as a fallback — otherwise the warning silently disappears exactly
  // when the daemon is alive but its control socket is briefly unreachable.
  const onDiskVersion = status.pluginVersion
    ?? (() => { try { return pluginPackage().version; } catch { return null; } })();
  if (onDiskVersion && d.version && onDiskVersion !== d.version) {
    lines.push(`  on disk:    ${onDiskVersion} (update available — run \`c8ctl nano supervisor reload\` to adopt new worker code, and \`c8ctl nano supervisor upgrade\` to roll the daemon itself onto the new code)`);
  }
  // #309: while a rolling daemon upgrade is in flight the status frame (and the
  // persisted-state fallback) carries an `upgrade` block — render it as the
  // daemon-roll line, mirroring the worker-roll visibility (`rolling <from> →
  // <to>`). Absent on a quiet daemon.
  const up = status.upgrade;
  if (up && typeof up === 'object' && typeof up.state === 'string') {
    const from = up.fromVersion ?? '?';
    const to = up.toVersion ?? '?';
    const age = Number.isFinite(up.sinceEpochMs) ? ` (${formatDuration(Math.max(0, Date.now() - up.sinceEpochMs))})` : '';
    lines.push(`  upgrade:    ${up.state} — daemon ${from} → ${to}${age}`);
  }
  // A rolling reload can run for a long time (each worker drains in-flight
  // work). Surface it on every `status` so a detached operator — or someone
  // who only ever polls status — can see the roll is live and must not
  // `restart` the daemon. `reload` is the progress object from the live
  // socket frame; absent on the socket-unreachable fallback.
  const roll = status.reload;
  if (roll && roll.inProgress) {
    const done = Array.isArray(roll.reloaded) ? roll.reloaded.length : 0;
    const total = Number(roll.total) || 0;
    const current = roll.current ? String(roll.current) : null;
    const parts = [`rolling ${done}/${total} adopted`];
    if (current) parts.push(`surging ${current}`);
    if (onDiskVersion && d.version && onDiskVersion !== d.version) {
      parts.push(`${d.version} → ${onDiskVersion}`);
    }
    parts.push('do not restart the daemon');
    lines.push(`  reload:     ${parts.join(' — ')}`);
  }
  if (d.startedAt) lines.push(`  started:    ${d.startedAt}`);
  if (d.socket) lines.push(`  control:    ${d.socket}`);
  const workers = Array.isArray(status.workers) ? status.workers : [];
  lines.push('');
  if (workers.length === 0) {
    lines.push('  No workers. Add one with: c8ctl nano supervisor add <profile>');
    lines.push(...formatSupervisorLogsLines(status));
    return lines.join('\n');
  }
  const rows = workers.map((w) => ({
    id: String(w.id),
    profile: String(w.profile),
    // A worker the daemon left DOWN because it exited with NANO_EXIT_CONFIG (a
    // non-restartable configuration failure) is rendered `down (config)` so it is
    // visibly distinguishable from an ordinary down/crashed worker the daemon is
    // still restart-backing-off — thread 4118745101. The latch is cleared on any
    // fresh (re)start, so this only shows while the worker is genuinely down.
    state: String(w.state) === 'down' && w.configFailed === true ? 'down (config)' : String(w.state) === 'running' && w.blocked && w.blocked.reason ? (w.blocked.kind === 'disk' ? 'paused (disk)' : 'blocked') : String(w.state) === 'running' && w.engineHealth?.state === 'unreachable' ? 'engine-unreachable' : String(w.state) === 'running' && w.engineHealth?.state === 'auth-rejected' ? 'auth-rejected' : String(w.state),
    engine: supervisorEngineCell(w),
    engineAuth: supervisorEngineAuthCell(w),
    agentic: supervisorAgenticCell(w),
    ghAuth: supervisorGhAuthCell(w),
    job: supervisorJobCell(w),
    pid: w.pid ? String(w.pid) : '-', cpus: w.cpus ? String(w.cpus) : '-',
    restarts: String(w.restarts),
    uptime: w.state === 'running' ? formatDuration(w.uptimeMs) : '-',
    last: w.lastExit ? String(w.lastExit) : '-',
  }));
  // ENGINE + AGENTIC sit early (just after STATE) so the pinned live view's
  // width clamp (which trims from the right) drops the least-critical columns
  // (LAST EXIT, UPTIME) first and keeps the visibility diagnostics visible.
  const head = { id: 'ID', profile: 'PROFILE', state: 'STATE', engine: 'ENGINE', engineAuth: 'ENGINE AUTH', agentic: 'AGENTIC', ghAuth: 'GH AUTH', job: 'JOB', pid: 'PID', cpus: 'CPUS', restarts: 'RESTARTS', uptime: 'UPTIME', last: 'LAST EXIT' };
  const cols = ['id', 'profile', 'state', 'engine', 'engineAuth', 'agentic', 'ghAuth', 'job', 'pid', 'cpus', 'restarts', 'uptime', 'last'];
  const width = {};
  for (const c of cols) width[c] = Math.max(head[c].length, ...rows.map((r) => r[c].length));
  const fmt = (r) => '  ' + cols.map((c) => r[c].padEnd(width[c])).join('  ');
  lines.push(fmt(head));
  for (const r of rows) lines.push(fmt(r));
  lines.push(...supervisorBlockedLines(workers));
  lines.push(...formatSupervisorDrainLines(workers));
  lines.push(...formatSupervisorLogsLines(status));
  // #470: is the host GitHub credential kept out of agent harness env?
  // Computed in the daemon (the env workers inherit); an older daemon that
  // doesn't report it is shown as unknown rather than guessed from this shell.
  const iso = status?.credentialIsolation;
  if (iso && iso.unknown) lines.push(`Credential isolation: unknown — ${String(iso.reason ?? '')}`);
  else if (iso && typeof iso.effective === 'boolean') lines.push(`Credential isolation: ${iso.effective ? 'effective' : 'NOT effective'} — ${String(iso.reason ?? '')}`);
  else lines.push('Credential isolation: unknown — supervisor daemon did not report it (restart it on this version)');
  return lines.join('\n');
}

/**
 * Print a preformatted supervisor status table as primary command output.
 *
 * Preformatted, multi-line text MUST go through the logger's `output()`
 * channel, never `info()`. In `--output json` mode the c8ctl host logger wraps
 * an `info()` message in a JSON envelope (`{"status":"info","message":"…"}`),
 * which escapes every newline to a literal `\n` and collapses the aligned table
 * onto a single line — the exact breakage this guards against. `output()` writes
 * the content to stdout verbatim in every output mode (like `raw` command
 * output), so the table renders correctly regardless of mode. Falls back to
 * `info()` for a logger without `output()`, and to `console.log` if `logger`
 * is null/undefined or lacks `info()` (defensive; both the c8ctl host logger
 * and this plugin's fallback logger provide `output()`).
 */
export function printSupervisorStatus(logger, status) {
  const text = formatSupervisorStatus(status);
  if (logger && typeof logger.output === 'function') logger.output(text);
  else if (logger && typeof logger.info === 'function') logger.info(text);
  else console.log(text);
}
