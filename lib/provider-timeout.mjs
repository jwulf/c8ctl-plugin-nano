// #305: harness provider timeout derived from the worker idle-kill budget.
export const PROVIDER_TIMEOUT_ENV = 'NANO_CODER_PROVIDER_TIMEOUT_SECS';
export function deriveProviderTimeoutSecs(idleTimeoutMs) {
  const ms = Number(idleTimeoutMs);
  if (!Number.isFinite(ms) || ms <= 0) return null;
  const secs = Math.floor(ms / 1000 / 2);
  return secs >= 1 ? secs : null;
}
export function providerTimeoutEnv(idleTimeoutMs) {
  const secs = deriveProviderTimeoutSecs(idleTimeoutMs);
  return secs == null ? {} : { [PROVIDER_TIMEOUT_ENV]: String(secs) };
}
// #305: startup guard — a profile-configured harness provider timeout that is
// >= the idle budget means a hung request idle-kills the run. Returns a warning
// string (or null).
export function providerTimeoutWarning(env, idleTimeoutMs) {
  const raw = env && typeof env === 'object' ? env[PROVIDER_TIMEOUT_ENV] : undefined;
  const ms = Number(idleTimeoutMs);
  if (raw == null || String(raw).trim() === '' || !Number.isFinite(ms) || ms <= 0) return null;
  const secs = Number(String(raw).trim());
  if (!Number.isFinite(secs)) return null;
  if (secs * 1000 < ms) return null;
  return `configured harness provider timeout ${PROVIDER_TIMEOUT_ENV}=${raw}s is >= the worker idle budget (${ms}ms) — a hung model request will idle-kill the whole run instead of being retried inside the harness; lower it below ${Math.floor(ms / 1000)}s (derived default: ${deriveProviderTimeoutSecs(ms) ?? 'unset'}s)`;
}
