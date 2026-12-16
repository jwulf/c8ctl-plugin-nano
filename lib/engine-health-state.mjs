// Reader-side coercion of the worker activity marker's `engineHealth` field (issue #543).
// Lives in lib/ so supervisor status can read it without importing work/.

/**
 * Coerce an (untrusted) marker field into the status shape, or null.
 */
export function coerceEngineHealth(v) {
  if (!v || typeof v !== 'object') return null;
  if (v.state !== 'reachable' && v.state !== 'unreachable') return null;
  const num = (x) => (Number.isFinite(x) ? x : null);
  return {
    state: v.state,
    sinceMs: num(v.sinceMs),
    consecutiveFailures: Number.isInteger(v.consecutiveFailures) && v.consecutiveFailures >= 0 ? v.consecutiveFailures : 0,
    lastSuccessAt: num(v.lastSuccessAt),
    lastError: typeof v.lastError === 'string' ? v.lastError.replace(/[<>]/g, '').slice(0, 300) : null,
  };
}

