// Reader-side coercion of the worker activity marker's `engineHealth` field (issue #543).
// Lives in lib/ so supervisor status can read it without importing work/.

/**
 * Coerce an (untrusted) marker field into the status shape, or null.
 */
// Version-tolerant: accepts the current `{ state, … }` object and older/other
// shapes seen during a mixed-version rollout — a bare state string, `status`
// instead of `state`, `engine-unreachable`/`ok` spellings, a boolean
// `unreachable`/`reachable`, and the field nested one level (`{ engineHealth }`).
const STATE_ALIASES = { reachable: 'reachable', ok: 'reachable', up: 'reachable', healthy: 'reachable', unreachable: 'unreachable', 'engine-unreachable': 'unreachable', down: 'unreachable', 'auth-rejected': 'auth-rejected', auth_rejected: 'auth-rejected', rejected: 'auth-rejected' };
const stateOf = (x) => (typeof x === 'string' ? STATE_ALIASES[x.trim().toLowerCase()] ?? null : null);

export function coerceEngineHealth(v) {
  if (typeof v === 'string') v = { state: v };
  if (!v || typeof v !== 'object' || Array.isArray(v)) return null;
  if (v.engineHealth && typeof v.engineHealth === 'object' && v.state === undefined && v.status === undefined) v = v.engineHealth;
  let state = stateOf(v.state) ?? stateOf(v.status);
  if (!state && typeof v.unreachable === 'boolean') state = v.unreachable ? 'unreachable' : 'reachable';
  if (!state && typeof v.reachable === 'boolean') state = v.reachable ? 'reachable' : 'unreachable';
  if (!state) return null;
  v = { ...v, state, sinceMs: v.sinceMs ?? v.since, consecutiveFailures: v.consecutiveFailures ?? v.failures, lastError: v.lastError ?? v.error };
  const num = (x) => (Number.isFinite(x) ? x : null);
  return {
    state: v.state,
    sinceMs: num(v.sinceMs),
    consecutiveFailures: Number.isInteger(v.consecutiveFailures) && v.consecutiveFailures >= 0 ? v.consecutiveFailures : 0,
    lastSuccessAt: num(v.lastSuccessAt),
    authStatus: v.authStatus === 401 || v.authStatus === 403 ? v.authStatus : null,
    consecutiveAuthFailures: Number.isInteger(v.consecutiveAuthFailures) && v.consecutiveAuthFailures >= 0 ? v.consecutiveAuthFailures : 0,
    lastError: typeof v.lastError === 'string' ? v.lastError.replace(/[<>]/g, '').slice(0, 300) : null,
  };
}

