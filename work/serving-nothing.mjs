// Issue #333: a worker started WITHOUT `--auto` polls its rank×capability matrix
// (∪ --job-type extras). When none of those job types is deployed as an agent job
// type on the engine, the worker idles forever while the real jobs queue — and
// `supervisor status` showed it as a healthy `idle`. This module detects that
// state (pure helpers + a best-effort periodic checker) so the worker logs it at
// start and publishes it on its activity marker for `supervisor status`.

/**
 * Pure: compare the job types a worker polls against the agent job types
 * deployed on the engine. Returns null when the worker serves at least one
 * deployed type (or when the deployed set is unknown), else
 * `{ jobTypes, deployed }` describing the serving-nothing state.
 */
export function servingNothingState(jobTypes, deployed) {
  if (!Array.isArray(deployed)) return null; // engine read failed — unknown, never alarm
  const polled = [...new Set((Array.isArray(jobTypes) ? jobTypes : []).map(String))];
  const dep = new Set(deployed.map(String));
  if (polled.some((t) => dep.has(t))) return null;
  return { jobTypes: polled, deployed: [...dep].sort() };
}

/** Pure: the operator-facing warning for a serving-nothing state. */
export function servingNothingWarning(state, { profile } = {}) {
  if (!state) return null;
  const polled = state.jobTypes.length ? state.jobTypes.join(', ') : '(none)';
  const dep = state.deployed.length
    ? `${state.deployed.slice(0, 8).join(', ')}${state.deployed.length > 8 ? `, +${state.deployed.length - 8} more` : ''}`
    : '(none deployed)';
  const p = profile ? ` ${profile}` : ' <profile>';
  return `SERVING NOTHING: none of the job type(s) this worker polls (${polled}) is a deployed agent job type on the engine (deployed: ${dep}). `
    + `Jobs for other types will queue unserved. Use --auto (e.g. \`c8ctl nano supervisor add${p} --auto\`) or --job-type to match the deployed types.`;
}

/**
 * Best-effort checker. `readDeployed()` resolves the deployed agent job types
 * (throws on failure). `getJobTypes()` returns the polled set. Calls
 * `onChange(state|null)` when the state flips or its details change and logs the warning once per
 * flip into serving-nothing. Returns `{ check, state, stop }`.
 * @param {{ readDeployed: () => Promise<string[]>, getJobTypes: () => string[], onChange?: (s: any) => void, logger?: any, profile?: string, intervalMs?: number, setIntervalFn?: any, clearIntervalFn?: any }} opts
 */
export function createServingNothingChecker({ readDeployed, getJobTypes, onChange = () => {}, logger = console, profile, intervalMs = 5 * 60_000, setIntervalFn = setInterval, clearIntervalFn = clearInterval }) {
  let current = null;
  let running = false;
  let stopped = false;
  const check = async () => {
    if (running || stopped) return current;
    running = true;
    try {
      let deployed = null;
      try { deployed = await readDeployed(); } catch { deployed = null; }
      if (stopped || deployed == null) return current;
      const next = servingNothingState(getJobTypes(), deployed);
      const was = current;
      current = next;
      if (Boolean(was) !== Boolean(next)) {
        if (next) logger.warn(`  ${servingNothingWarning(next, { profile })}`);
        else if (was) logger.info('  serving check: this worker now polls a deployed agent job type.');
        try { onChange(next); } catch { /* advisory */ }
      } else if (next && JSON.stringify(was) !== JSON.stringify(next)) {
        // Details changed (e.g. `nano assign` swapped one unmatched type for
        // another): republish without re-logging the boolean transition.
        try { onChange(next); } catch { /* advisory */ }
      }
      return current;
    } finally { running = false; }
  };
  const timer = intervalMs > 0 ? setIntervalFn(() => { check(); }, intervalMs) : null;
  timer?.unref?.();
  return {
    check,
    state: () => current,
    stop: () => { stopped = true; if (timer) clearIntervalFn(timer); },
  };
}
