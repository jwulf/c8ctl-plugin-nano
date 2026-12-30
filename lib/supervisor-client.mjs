// supervisor-client: helpers shared by the work harness, supervisor and workforce. Moved from c8ctl-plugin.js.

import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { WORKER_FORCE_STOP_BACKSTOP_MS, getStateHome } from './paths.mjs';
import { getSupervisorSocketPath, getSupervisorStateFile } from './supervisor-state.mjs';
import { isPidAlive } from './process.mjs';
import { formatDuration } from './format.mjs';

// #254: how long a settlement-pending ghost may linger before it self-expires.
// A ghost is process-local (see settlementPendingJobs), so a same-key
// reactivation on ANOTHER worker can never clear this worker's in-memory entry;
// the TTL bounds the stale-observation window without shared cross-worker state.
// Module-scoped so BOTH the producer (writeActivity prunes on write) and the
// reader (summarizeSupervisorWorker drops on read) enforce the same bound — an
// idle worker stops writing activity, so read-time enforcement is what actually
// expires a ghost on an otherwise-quiet worker.
export const SETTLEMENT_PENDING_GHOST_TTL_MS = 30 * 60 * 1000;


// The reverse-DNS label prefix of the session-independent supervisor LaunchAgent
// (macOS). A daemon/worker spawned by that service inherits `XPC_SERVICE_NAME`
// set to `<prefix><stateHomeHash>`, so its presence is a reliable "am I running
// under the launchd `gui/$UID` service (not an interactive SSH/Terminal
// session)?" signal — the axis that decides whether macOS Local Network Privacy
// applies. `supervisorServiceLabel()` composes the full label from this prefix.
export const SUPERVISOR_SERVICE_LABEL_PREFIX = 'io.nanobpm.c8ctl-nano.supervisor.';

export const SUPERVISOR_CONNECT_TIMEOUT_MS = 6_000;
// End-to-end deadline for a single request: once connected, a wedged/incompatible
// daemon that accepts but never sends a `final` frame must not hang the client.
export const SUPERVISOR_RESPONSE_TIMEOUT_MS = 15_000;
/**
 * #333: response budget for `count` sequential worker mutations. Force-stopping
 * one worker can take the whole stop backstop (grace + recovery), which outlasts
 * the plain deadline, and the daemon stops matching workers one after another.
 */
export function mutationResponseTimeoutMs(count) {
  const n = Number.isInteger(count) && count > 1 ? count : 1;
  return Math.max(SUPERVISOR_RESPONSE_TIMEOUT_MS, n * WORKER_FORCE_STOP_BACKSTOP_MS + 30_000);
}
export const SUPERVISOR_MUTATION_TIMEOUT_MS = mutationResponseTimeoutMs(1);
const WORKER_MUTATION_OPS = new Set(['add', 'remove', 'restart']);
/**
 * #810: the default deadline follows the op, so no caller can forget that a
 * worker mutation outlasts the plain one. Multi-worker targets pass their own.
 */
export function defaultResponseTimeoutMs(req) {
  return WORKER_MUTATION_OPS.has(req?.op) ? SUPERVISOR_MUTATION_TIMEOUT_MS : SUPERVISOR_RESPONSE_TIMEOUT_MS;
}
// Tighter end-to-end deadline for quick liveness probes (status checks used by
// liveSupervisor/ensureSupervisor). Without this, a daemon that accepts the
// connection but never returns a `final` frame would still block the "fast"
// probe for the full SUPERVISOR_RESPONSE_TIMEOUT_MS, hanging stop/remove/restart.
export const SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS = 2_000;


/** Newline-delimited JSON framing for the control socket (pure). */
export function encodeFrame(obj) {
  return JSON.stringify(obj) + '\n';
}

/** Split a buffered string into complete JSON frames + a remainder (pure). */
export function decodeFrames(buffer) {
  const frames = [];
  let rest = String(buffer ?? '');
  let idx;
  while ((idx = rest.indexOf('\n')) >= 0) {
    const line = rest.slice(0, idx).trim();
    rest = rest.slice(idx + 1);
    if (!line) continue;
    try { frames.push(JSON.parse(line)); } catch { /* skip malformed frame */ }
  }
  return { frames, rest };
}


/**
 * #467: one line per running worker whose secret preflight blocks leasing, with
 * the full reason (the JOB cell may be clamped in the live view). Pure.
 */
// `nano status`: best-effort probe of a running supervisor for blocked workers.
export async function supervisorBlockedStatusLines() {
  try {
    const res = await supervisorRequest({ op: 'status' }, { socketPath: getSupervisorSocketPath(), timeoutMs: 500, responseTimeoutMs: SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS });
    if (!res || !res.ok) return [];
    return supervisorBlockedLines(res.workers);
  } catch { return []; }
}

/** The c8ctl connection profile pinned in a worker's forwarded work args (`--profile X` / `--profile=X`), else null. */
export function connectionProfileOf(args) {
  if (!Array.isArray(args)) return null;
  for (let i = 0; i < args.length; i += 1) {
    const t = String(args[i]);
    if (t === '--profile') { const v = args[i + 1]; return typeof v === 'string' && v && !v.startsWith('-') ? v : null; }
    if (t.startsWith('--profile=')) return t.slice('--profile='.length) || null;
  }
  return null;
}

export function supervisorBlockedLines(workers) {
  const out = [];
  for (const w of Array.isArray(workers) ? workers : []) {
    if (!w || w.state !== 'running' || !w.blocked || !w.blocked.reason) continue;
    const since = Number.isFinite(w.blocked.sinceMs) ? ` for ${formatDuration(Math.max(0, Date.now() - w.blocked.sinceMs))}` : '';
    if (w.blocked.kind === 'disk') { out.push(`  ⚠ worker ${w.id} paused for disk${since}: ${w.blocked.reason} — not taking jobs; it resumes on its own once space is free`); continue; }
    out.push(`  ⚠ worker ${w.id} blocked${since}: ${w.blocked.reason} — not leasing jobs; it resumes on its own once the secret resolves`);
  }
  // #543: workers that cannot reach their engine look `running … idle` otherwise.
  for (const w of Array.isArray(workers) ? workers : []) {
    if (!w || w.state !== 'running' || w.engineHealth?.state !== 'unreachable') continue;
    const since = Number.isFinite(w.engineHealth.sinceMs) ? ` for ${formatDuration(Math.max(0, Date.now() - w.engineHealth.sinceMs))}` : '';
    out.push(`  ⚠ worker ${w.id} engine-unreachable${since}${w.engine ? ` (${w.engine})` : ''}: ${w.engineHealth.lastError ?? 'activations failing'} — not receiving jobs`);
  }
  // #502: workers whose engine credential is rejected (401/403), with the fix.
  for (const w of Array.isArray(workers) ? workers : []) {
    if (!w || w.state !== 'running' || w.engineHealth?.state !== 'auth-rejected') continue;
    const since = Number.isFinite(w.engineHealth.sinceMs) ? ` for ${formatDuration(Math.max(0, Date.now() - w.engineHealth.sinceMs))}` : '';
    const code = w.engineHealth.authStatus ?? '401/403';
    const conn = connectionProfileOf(w.args) ?? '<profile>';
    out.push(`  ⚠ worker ${w.id} auth-rejected${since}${w.engine ? ` (${w.engine})` : ''}: engine rejected the credential for connection profile ${conn} (HTTP ${code}) — update it with \`c8ctl add profile ${conn} …\`; the worker restarts itself when the profile changes`);
  }
  return out;
}


export function readSupervisorState() {
  const file = getSupervisorStateFile();
  if (!existsSync(file)) return null;
  try {
    return JSON.parse(readFileSync(file, 'utf-8'));
  } catch {
    return null;
  }
}

export function writeSupervisorState(state) {
  mkdirSync(getStateHome(), { recursive: true });
  // Atomic + owner-only: write to a same-dir temp file (mode 0600) then rename
  // over the target, so a concurrent reader never sees a torn file and the
  // state (which records worker argv) isn't world-readable.
  const target = getSupervisorStateFile();
  const tmp = `${target}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmp, JSON.stringify(state, null, 2), { mode: 0o600 });
  try { renameSync(tmp, target); }
  catch (err) { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } throw err; }
}


/** Running daemon state (pid alive) or null. */
export function runningSupervisor() {
  const state = readSupervisorState();
  return state && isPidAlive(state.pid) ? state : null;
}


/** Synthesize a state-file-shaped object from a live `status` response. */
export function stateFromStatus(res, socketPath) {
  return {
    pid: res.daemon?.pid,
    startedAt: res.daemon?.startedAt,
    version: res.daemon?.version,
    socket: res.daemon?.socket || socketPath,
    logFile: res.daemon?.logFile,
    ...(res.daemon?.repeatStopSafe === true ? { repeatStopSafe: true } : {}),
    // #309 review: carry the daemon's in-flight upgrade block so a stop client
    // can see the handoff (and the successor's pid) even when it connected to
    // the PREDECESSOR just before the socket flipped.
    ...(res.upgrade && typeof res.upgrade === 'object' ? { upgrade: res.upgrade } : {}),
    workers: res.workers || [],
  };
}


/**
 * Resolve a live supervisor, healing a missing/stale state file. Returns the
 * running state (pid alive) if present; otherwise probes the deterministic
 * control socket and, if a daemon answers, re-persists and returns its state so
 * management commands still work when supervisor.json was deleted/cleaned.
 * Returns null when nothing is listening.
 */
export async function liveSupervisor() {
  const running = runningSupervisor();
  if (running) return running;
  try {
    const socketPath = getSupervisorSocketPath();
    const res = await supervisorRequest({ op: 'status' }, { socketPath, timeoutMs: 500, responseTimeoutMs: SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS });
    if (res && res.ok) {
      const state = stateFromStatus(res, socketPath);
      try { writeSupervisorState(state); } catch { /* best effort */ }
      return state;
    }
  } catch { /* no live daemon on the socket */ }
  return null;
}


// --- Client (management subcommands + attach) ------------------------------

/** Connect to the control socket, resolving with the socket once connected. */
export function supervisorConnect(socketPath, { timeoutMs = SUPERVISOR_CONNECT_TIMEOUT_MS } = {}) {
  return new Promise((resolve, reject) => {
    const sock = createConnection(socketPath);
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      sock.destroy();
      reject(new Error(`timed out connecting to supervisor at ${socketPath}`));
    }, timeoutMs);
    sock.once('connect', () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.setEncoding('utf8');
      resolve(sock);
    });
    sock.once('error', (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(err);
    });
  });
}


/**
 * Send one request and collect frames until a `final:true` frame arrives.
 * `onFrame(frame)` sees every non-final frame; when it returns a positive
 * number, the response deadline is re-armed to that many ms from now (a
 * progress-based wait, issue #342).
 */
export function supervisorRequest(req, { socketPath, timeoutMs, responseTimeoutMs = defaultResponseTimeoutMs(req), onFrame } = {}) {
  const path = socketPath || (readSupervisorState()?.socket) || getSupervisorSocketPath();
  return new Promise((resolve, reject) => {
    supervisorConnect(path, { timeoutMs }).then((sock) => {
      let buf = '';
      let settled = false;
      const finish = (fn, arg) => { if (settled) return; settled = true; clearTimeout(timer); try { sock.end(); } catch { /* ignore */ } fn(arg); };
      const done = (result) => finish(resolve, result);
      const fail = (err) => finish(reject, err);
      // End-to-end response deadline: a daemon that accepts the connection but
      // never sends a `final` frame must not hang the caller forever.
      const onTimeout = () => {
        if (settled) return;
        settled = true;
        try { sock.destroy(); } catch { /* ignore */ }
        reject(new Error(`timed out waiting for supervisor response from ${path}`));
      };
      let timer = setTimeout(onTimeout, responseTimeoutMs);
      sock.on('data', (chunk) => {
        buf += chunk;
        const { frames, rest } = decodeFrames(buf);
        buf = rest;
        for (const frame of frames) {
          if (frame.final) return done(frame);
          if (typeof onFrame === 'function') {
            let extendMs;
            try { extendMs = onFrame(frame); } catch { extendMs = undefined; }
            if (!settled && Number.isFinite(extendMs) && extendMs > 0) { clearTimeout(timer); timer = setTimeout(onTimeout, extendMs); }
          }
        }
      });
      sock.on('error', fail);
      sock.on('close', () => done({ ok: false, error: 'connection closed before response' }));
      sock.write(encodeFrame(req));
    }).catch(reject);
  });
}


/** Fetch the live supervisor worker set, or `[]` when no daemon is running. */
export async function fetchSupervisorWorkers() {
  const running = await liveSupervisor();
  if (!running) return { running: false, reachable: false, workers: [] };
  try {
    const res = await supervisorRequest({ op: 'status' });
    if (res && res.ok) return { running: true, reachable: true, workers: Array.isArray(res.workers) ? res.workers : [] };
  } catch { /* socket unreachable */ }
  return { running: true, reachable: false, workers: [] };
}
