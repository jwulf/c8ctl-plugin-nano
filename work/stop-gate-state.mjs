// The worker-owned attempt state of a job's stop gate (issue #778). The hook runs inside the
// harness sandbox, which cannot write outside the workspace, so the state is held here, in the
// worker's memory, and the hook reports over a per-job Unix socket (like the lease fence and the
// gh broker). The worker, not the hook, decides whether a failure may still block the agent.
import { createServer } from 'node:net';
import { randomBytes } from 'node:crypto';
import { rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const MAX_REQUEST_CHARS = 1_048_576;
const MAX_SOCKET_PATH_BYTES = 100; // sun_path is 104 bytes on macOS, 108 on Linux
const MAX_FRICTION = 5;
const OUTCOMES = new Set(['none', 'passed', 'failed', 'error']);

const addFriction = (state, what) => { state.friction = [...state.friction, { what: String(what).slice(0, 2000), surface: 'worker-config' }].slice(-MAX_FRICTION); };

export function newStopGateState() {
  // attempts = checks started (telemetry); failures = failed checks (what `maxAttempts` bounds).
  return { stopGate: 'not-run', attempts: 0, failures: 0, pending: false, summary: null, friction: [] };
}

/** Apply one hook request to `state`; returns the reply. Pure apart from mutating `state`. */
export function applyStopGateRequest(state, req, maxAttempts) {
  if (req?.op === 'begin') {
    if (state.stopGate === 'exhausted') return { ok: true, run: false };
    state.attempts += 1;
    state.pending = true;
    return { ok: true, run: true };
  }
  if (req?.op !== 'record' || !OUTCOMES.has(req.outcome)) return { ok: false, error: 'bad request' };
  // Validate every client field before mutating state: the hook side is untrusted input.
  if (req.detail !== undefined && req.detail !== null && typeof req.detail !== 'string') return { ok: false, error: 'bad request' };
  if (state.stopGate === 'exhausted') return { ok: true, block: false };
  if (req.outcome !== 'none' && !state.pending) return { ok: false, error: 'no check in progress' };
  state.pending = false;
  state.stopGate = req.outcome;
  if (req.outcome === 'error') addFriction(state, `stop gate infra error: ${req.detail || 'unknown'}`);
  if (req.outcome !== 'failed') return { ok: true, block: false };
  state.failures += 1;
  state.summary = String(req.detail || '');
  if (state.failures >= maxAttempts) { state.stopGate = 'exhausted'; return { ok: true, block: false }; }
  return { ok: true, block: true, failures: state.failures };
}

/** The last hook run ended without evaluating the gate (e.g. an unreadable script or config). */
export function recordStopGateHookFailure(state, detail) {
  if (state.stopGate === 'exhausted') return;
  state.pending = false;
  state.stopGate = 'error';
  addFriction(state, `stop gate infra error: ${detail}`);
}

/** The result fields of a job whose gate was installed. */
export function stopGateResultFields(state) {
  // A check that started but never reported (hook killed, socket lost) did not block: record why.
  const lost = state.pending && state.stopGate !== 'exhausted';
  const st = { ...state };
  if (lost) { st.stopGate = 'error'; addFriction(st, 'stop gate infra error: a check started but its result was never recorded'); }
  return {
    stopGate: st.stopGate,
    stopGateAttempts: st.attempts,
    ...(st.stopGate === 'exhausted' && st.summary ? { stopGateSummary: st.summary } : {}),
    ...(st.friction.length ? { friction: st.friction } : {}),
  };
}

export function stopGateSocketPath(dir = null) {
  const name = `sg-${randomBytes(6).toString('hex')}`;
  if (process.platform === 'win32') return `\\\\.\\pipe\\nano-${name}`;
  for (const base of [dir, tmpdir()]) {
    if (base && Buffer.byteLength(join(base, `${name}.sock`)) <= MAX_SOCKET_PATH_BYTES) return join(base, `${name}.sock`);
  }
  return join('/tmp', `${name}.sock`);
}

/** Start the per-job endpoint: `{ socketPath, token, result(), hookFailed(detail), close() }`. Rejects when it cannot listen. */
export async function startStopGateState({ socketDir = null, maxAttempts = 3, logger = null } = {}) {
  const state = newStopGateState();
  const token = randomBytes(16).toString('hex');
  const socketPath = stopGateSocketPath(socketDir);
  const sockets = new Set();
  const server = createServer((sock) => {
    sockets.add(sock);
    sock.unref();
    sock.setEncoding('utf8');
    sock.setTimeout(30_000, () => sock.destroy());
    sock.on('error', () => {});
    sock.on('close', () => sockets.delete(sock));
    let buf = '';
    const onData = (chunk) => {
      buf += chunk;
      const nl = buf.indexOf('\n');
      if (nl < 0) { if (buf.length > MAX_REQUEST_CHARS) sock.destroy(); return; }
      sock.off('data', onData);
      let req = null;
      try { req = JSON.parse(buf.slice(0, nl)); } catch { /* rejected below */ }
      let res;
      try {
        res = req?.token === token ? applyStopGateRequest(state, req, maxAttempts) : { ok: false, error: 'bad request' };
      } catch { res = { ok: false, error: 'bad request' }; }
      sock.end(`${JSON.stringify(res)}\n`);
    };
    sock.on('data', onData);
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(socketPath, () => { server.off('error', reject); resolve(undefined); });
  });
  server.on('error', (e) => logger?.warn?.(`[stop-gate] state socket error: ${e?.message}`));
  server.unref();
  return {
    socketPath,
    token,
    result: () => stopGateResultFields(state),
    hookFailed: (detail) => recordStopGateHookFailure(state, detail),
    close() {
      try { server.close(); } catch { /* already closed */ }
      for (const s of sockets) s.destroy();
      if (process.platform !== 'win32') { try { rmSync(socketPath, { force: true }); } catch { /* best effort */ } }
    },
  };
}
