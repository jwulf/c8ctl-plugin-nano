// First-token / connection deadline for agent harness runs (issue #155).
//
// The idle-liveness monitor (`idle-liveness.mjs`) bounds SILENCE, but it defers
// its kill while the tree looks busy, and handshake/stderr traffic re-arms it. A
// forked agent that connects to its model provider and then never gets a first
// token back (a hung ESTAB blocked in epoll_wait, zero turns) can therefore hold
// a job for a long time with zero progress. This deadline is independent of
// those signals: if the harness has produced no real agent progress (ACP: a
// `session/update`; pipe: a stdout byte) within `deadlineMs` of the spawn, the
// run is treated as stalled, its tree is killed and the job fails (retryable).
// Once the first token arrives the deadline is disarmed for the rest of the run.

export const FIRST_TOKEN_TIMEOUT_ENV = 'NANO_FIRST_TOKEN_TIMEOUT_MS';
export const DEFAULT_FIRST_TOKEN_TIMEOUT_MS = 10 * 60_000;

/**
 * Resolve the deadline: an explicit option wins, then `NANO_FIRST_TOKEN_TIMEOUT_MS`
 * from `env`, then the default (10 min). `0` (or `off`) disables it. Invalid
 * values fall back to the default.
 */
export function resolveFirstTokenTimeoutMs(explicit, env = process.env) {
  const parse = (v) => {
    if (v == null || v === '') return undefined;
    if (typeof v === 'string' && /^(off|false|no)$/i.test(v.trim())) return 0;
    const n = Number(v);
    return Number.isFinite(n) && n >= 0 ? Math.floor(n) : undefined;
  };
  const e = parse(explicit);
  if (e !== undefined) return e;
  const fromEnv = parse(env?.[FIRST_TOKEN_TIMEOUT_ENV]);
  return fromEnv !== undefined ? fromEnv : DEFAULT_FIRST_TOKEN_TIMEOUT_MS;
}

/**
 * Create a one-shot deadline. `start()` arms it (at spawn), `satisfy()` marks
 * the first token as received and disarms it for good, `stop()` clears it when
 * the run settles. `onExpire()` fires at most once, never after satisfy/settle.
 */
export function createFirstTokenDeadline({ deadlineMs, onExpire, isSettled, setTimer = setTimeout, clearTimer = clearTimeout }) {
  const enabled = Number.isFinite(deadlineMs) && deadlineMs > 0;
  let timer = null;
  let satisfied = false;
  const clear = () => { if (timer) { clearTimer(timer); timer = null; } };
  return {
    enabled,
    get satisfied() { return satisfied; },
    start() {
      if (!enabled || satisfied || timer) return;
      timer = setTimer(() => {
        timer = null;
        if (satisfied) return;
        if (typeof isSettled === 'function' && isSettled()) return;
        onExpire();
      }, deadlineMs);
      if (timer && typeof timer.unref === 'function') timer.unref();
    },
    satisfy() { satisfied = true; clear(); },
    stop() { clear(); },
  };
}

// Only substantive agent progress disarms the deadline. Setup metadata a harness
// may send before its first provider request (`available_commands_update`,
// `current_mode_update`, …) and any unknown kind do NOT: fail closed, so a stall
// after metadata is still bounded.
export const FIRST_TOKEN_PROGRESS_KINDS = Object.freeze(new Set([
  'agent_message_chunk', 'agent_thought_chunk', 'tool_call', 'tool_call_update', 'plan',
]));
export function isFirstTokenProgress(update) {
  const kind = update && typeof update === 'object' ? update.sessionUpdate : undefined;
  return typeof kind === 'string' && FIRST_TOKEN_PROGRESS_KINDS.has(kind);
}
