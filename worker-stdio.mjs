// Detach a supervised worker's stdout/stderr from its spawning daemon
// (jwulf/c8ctl-plugin-nano#459).
//
// The daemon spawns each `nano work` child with PIPED stdout/stderr so its
// bounded log ring (#183) owns the bytes. Those pipes' read ends live in the
// daemon that SPAWNED the worker. After a rolling daemon upgrade (#309) the
// successor merely ADOPTS the worker — it cannot take over the predecessor's
// pipe ends — so once the predecessor exits, the next write from a busy worker
// hits EPIPE, the stream emits an unhandled 'error' and the worker dies silently
// mid-job (an idle, quiet worker survives because it never writes).
//
// `installDaemonStdioDetach` removes that dependency: on the upgrade retarget
// (`detach()`, called BEFORE the predecessor exits) — and, as a safety net, on
// any EPIPE/ERR_STREAM_DESTROYED on stdout/stderr — the worker stops writing to
// the daemon pipes and appends its output to its own log file through a
// worker-owned bounded ring instead. Nothing it writes afterwards depends on the
// predecessor process.

import { createLogRing, resolveLogMaxBytes } from './supervisor-log-ring.mjs';

/** Env var naming the worker's log file (set by the supervisor daemon). */
export const WORKER_LOG_FILE_ENV = 'NANO_SUPERVISOR_WORKER_LOG';

const PIPE_GONE_CODES = new Set(['EPIPE', 'ERR_STREAM_DESTROYED', 'ECONNRESET', 'EBADF']);

/**
 * @param {object} [opts]
 * @param {string|null} [opts.logFile] the worker's log file (default: env)
 * @param {number} [opts.maxBytes] ring cap (default: NANO_SUPERVISOR_LOG_MAX_BYTES)
 * @param {NodeJS.WriteStream[]} [opts.streams] default [process.stdout, process.stderr]
 * @param {(file: string, max: number) => {write: Function, close: Function}} [opts.createRing]
 * @returns {{ detach: (reason?: string) => boolean, detached: () => boolean, reason: () => string|null }}
 */
export function installDaemonStdioDetach(opts = {}) {
  const logFile = opts.logFile !== undefined ? opts.logFile : (process.env[WORKER_LOG_FILE_ENV] || null);
  const maxBytes = opts.maxBytes !== undefined ? opts.maxBytes : resolveLogMaxBytes(process.env.NANO_SUPERVISOR_LOG_MAX_BYTES);
  const streams = opts.streams || [process.stdout, process.stderr];
  const createRing = opts.createRing || createLogRing;
  let ring = null;
  let detachedReason = null;

  const sink = (chunk, encoding, cb) => {
    if (typeof encoding === 'function') { cb = encoding; encoding = undefined; }
    if (ring) {
      try { ring.write(typeof chunk === 'string' ? Buffer.from(chunk, encoding || 'utf8') : chunk); } catch { /* never crash the worker */ }
    }
    if (typeof cb === 'function') { try { process.nextTick(cb); } catch { /* ignore */ } }
    return true;
  };

  const detach = (reason = 'daemon upgrade', { pipeGone = false } = {}) => {
    if (detachedReason) return false;
    // No ringed log path (e.g. NANO_SUPERVISOR_LOG_MAX_BYTES<=0): the daemon gave
    // this worker direct append-file stdio, which already survives the handoff.
    // Replacing it with a ring-less sink would silently drop every later line, so
    // only a genuinely dead pipe (EPIPE safety net) may swap in the discard sink.
    if (!logFile && !pipeGone) return false;
    detachedReason = reason;
    if (logFile) {
      try { ring = createRing(logFile, maxBytes); } catch { ring = null; /* drop output rather than die */ }
    }
    for (const s of streams) {
      if (!s) continue;
      try { s.write = sink; } catch { /* ignore */ }
    }
    if (ring) sink(`${new Date().toISOString()} [worker-stdio] output detached from the spawning daemon's pipes (${reason}); now appending directly to ${logFile}\n`);
    return true;
  };

  for (const s of streams) {
    if (!s || typeof s.on !== 'function') continue;
    // Safety net: a pipe whose reader died must never take the worker down.
    s.on('error', (err) => {
      const code = err && err.code;
      if (PIPE_GONE_CODES.has(code)) detach(`stdio pipe closed (${code})`, { pipeGone: true });
    });
  }

  return { detach, detached: () => detachedReason !== null, reason: () => detachedReason };
}
