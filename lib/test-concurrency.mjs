// Issue #681: cap test-runner parallelism in host job harnesses. Node rejects
// --test-concurrency in NODE_OPTIONS, so repos read a TEST_CONCURRENCY knob.
// Default 2; per host via config.json `testConcurrency` or NANO_TEST_CONCURRENCY
// (env wins; `off`/`0` disables). Layered under profile/setup env (operator wins).
export const TEST_CONCURRENCY_ENV = 'TEST_CONCURRENCY';
export const DEFAULT_TEST_CONCURRENCY = 2;

function parse(v) {
  if (v == null || v === '') return undefined;
  const s = String(v).trim().toLowerCase();
  if (s === 'off' || s === '0' || s === 'false') return null;
  const n = Number(s);
  return Number.isInteger(n) && n > 0 ? n : undefined;
}

/** Resolved concurrency (positive int) or null when disabled. */
export function resolveTestConcurrency(configValue, env = process.env) {
  const fromEnv = parse(env?.NANO_TEST_CONCURRENCY);
  if (fromEnv !== undefined) return fromEnv;
  const fromConf = parse(configValue);
  if (fromConf !== undefined) return fromConf;
  return DEFAULT_TEST_CONCURRENCY;
}

/** Env patch for a host job harness ({} when disabled). */
export function testConcurrencyEnv(configValue, env = process.env) {
  const n = resolveTestConcurrency(configValue, env);
  return n == null ? {} : { [TEST_CONCURRENCY_ENV]: String(n) };
}
