// Issue #444: agent jobs on a host that also runs the production engine could
// deploy into it (integration tests default to http://localhost:8080 and the
// worker env carries the engine address/credentials). Every HOST job harness
// gets its engine target pointed at a disposable engine (config.json
// `agentEngine.url` / NANO_AGENT_ENGINE_URL) or, by default, at a closed
// address so a test that would have reached the real engine fails fast.
// Engine credentials inherited from the worker are blanked. Layered under
// profile/setup env, so a job meant to reach an engine sets it explicitly.
// Opt out with `agentEngine: "host"` or NANO_AGENT_ENGINE=host (env wins).

import { DEFAULT_BASE_PORT } from './paths.mjs';
import { isLocalAddress, hostLocalAddresses } from './engine-guard-policy.mjs';

/** Closed target: TCP discard port on loopback (nothing listens there). */
export const BLOCKED_ENGINE_URL = 'http://127.0.0.1:9';

export const ENGINE_ADDRESS_VARS = [
  'CAMUNDA_BASE_URL',
  'CAMUNDA_REST_ADDRESS',
  'ZEEBE_REST_ADDRESS',
  'CAMUNDA_CLUSTER_URL',
  'NANO_REST_URL',
  'NANO_BASE_URL',
];

export const ENGINE_CREDENTIAL_VARS = [
  'CAMUNDA_CLIENT_ID',
  'CAMUNDA_CLIENT_SECRET',
  'CAMUNDA_OAUTH_URL',
  'CAMUNDA_BASIC_AUTH_USERNAME',
  'CAMUNDA_BASIC_AUTH_PASSWORD',
  'CAMUNDA_AUTH_STRATEGY',
  'ZEEBE_CLIENT_ID',
  'ZEEBE_CLIENT_SECRET',
  'NANO_REST_TOKEN',
  'NANOBPM_API_TOKEN',
];

function normUrl(v) {
  if (typeof v !== 'string' || !v.trim()) return undefined;
  try {
    const u = new URL(v.trim());
    return u.protocol === 'http:' || u.protocol === 'https:' ? v.trim() : undefined;
  } catch { return undefined; }
}

/** { mode: 'host' } | { mode: 'disposable', url } | { mode: 'blocked', url } */
export function resolveAgentEngine(configValue, env = process.env) {
  const envMode = String(env?.NANO_AGENT_ENGINE ?? '').trim().toLowerCase();
  if (envMode === 'host' || envMode === 'off') return { mode: 'host' };
  const conf = configValue && typeof configValue === 'object' ? configValue : { mode: configValue };
  const envUrl = normUrl(env?.NANO_AGENT_ENGINE_URL);
  // Any env setting (mode or a valid URL) wins over the config-level host opt-out.
  if (!envMode && !envUrl && String(conf.mode ?? '').trim().toLowerCase() === 'host') return { mode: 'host' };
  const url = envUrl ?? normUrl(conf.url);
  return url ? { mode: 'disposable', url } : { mode: 'blocked', url: BLOCKED_ENGINE_URL };
}

function hostOf(u) {
  try { return new URL(u).hostname; } catch { return undefined; }
}

function portOf(u) {
  try { const x = new URL(u); return Number(x.port || (x.protocol === 'https:' ? 443 : 80)); } catch { return undefined; }
}

/**
 * Issue #749: the host engine ports agent jobs must not reach on a local address —
 * the default engine port, every port in the worker's own engine address vars, and
 * config `agentEngine.blockPorts` / NANO_AGENT_ENGINE_BLOCK_PORTS (comma list). The
 * disposable engine's own port is exempt only when that engine itself runs on a
 * local address (a remote disposable engine needs no exemption: the guard only
 * refuses local addresses). `engineUrls` adds engines resolved elsewhere (e.g.
 * the worker's polling engine from its c8ctl profile).
 */
export function hostEnginePorts(configValue, env = process.env, allowUrl, engineUrls = [], locals = hostLocalAddresses()) {
  const ports = new Set([DEFAULT_BASE_PORT]);
  for (const u of [...ENGINE_ADDRESS_VARS.map((k) => env?.[k]), ...(Array.isArray(engineUrls) ? engineUrls : [engineUrls])]) {
    const p = normUrl(u) && portOf(u); if (p) ports.add(p);
  }
  const conf = configValue && typeof configValue === 'object' ? configValue : {};
  const extra = [...(Array.isArray(conf.blockPorts) ? conf.blockPorts : []), ...String(env?.NANO_AGENT_ENGINE_BLOCK_PORTS ?? '').split(',')];
  for (const v of extra) { const p = Number(String(v).trim()); if (Number.isInteger(p) && p > 0 && p < 65536) ports.add(p); }
  const allow = allowUrl && isLocalAddress(hostOf(allowUrl), locals) && portOf(allowUrl);
  if (allow) ports.delete(allow);
  return [...ports].sort((a, b) => a - b);
}

export const ENGINE_GUARD_PRELOAD = new URL('./engine-guard-preload.mjs', import.meta.url).href;

/**
 * Issue #749: add the engine-guard preload to NODE_OPTIONS when the env carries a
 * NANO_ENGINE_GUARD policy (a job env that blanks it opts out). Mutates and returns env.
 */
// Remove every standalone occurrence of `token` (literal match, bounded by the
// string ends or whitespace) together with one adjacent separator; every other
// character (e.g. repeated spaces inside quoted values) is left unchanged.
export function removeStandaloneToken(value, token) {
  let s = value;
  let from = 0;
  for (;;) {
    const i = s.indexOf(token, from);
    if (i < 0) return s;
    const end = i + token.length;
    const before = i === 0 || /\s/.test(s[i - 1]);
    const after = end === s.length || /\s/.test(s[end]);
    if (!before || !after) { from = i + 1; continue; }
    if (end < s.length) s = s.slice(0, i) + s.slice(end + 1);
    else if (i > 0) s = s.slice(0, i - 1);
    else s = '';
    from = Math.max(0, i - 1);
  }
}

export function withEngineGuardNodeOptions(env, { preload = ENGINE_GUARD_PRELOAD } = {}) {
  if (!env || typeof env.NANO_ENGINE_GUARD !== 'string' || !env.NANO_ENGINE_GUARD.trim()) return env;
  // Issue #779: `preload` is the sandbox-readable copy; drop a reference to the
  // installed file (agents may be denied the plugin directory).
  let cur = env.NODE_OPTIONS || '';
  if (preload !== ENGINE_GUARD_PRELOAD) cur = removeStandaloneToken(cur, `--import=${ENGINE_GUARD_PRELOAD}`);
  if (cur.includes(preload)) { env.NODE_OPTIONS = cur; return env; }
  env.NODE_OPTIONS = `${cur ? `${cur} ` : ''}--import=${preload}`;
  return env;
}

/** Env patch for a host job harness ({} when the job may reach the host engine). */
export function agentEngineEnv(configValue, env = process.env, { engineUrls = [] } = {}) {
  const r = resolveAgentEngine(configValue, env);
  if (r.mode === 'host') return {};
  const out = { NANO_ENGINE_GUARD: JSON.stringify({ ports: hostEnginePorts(configValue, env, r.mode === 'disposable' ? r.url : undefined, engineUrls) }) };
  for (const k of ENGINE_ADDRESS_VARS) out[k] = r.url;
  for (const k of ENGINE_CREDENTIAL_VARS) out[k] = '';
  return out;
}
