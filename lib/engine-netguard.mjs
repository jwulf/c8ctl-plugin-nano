// Issue #765: kernel-level engine isolation for non-Node clients. The #749
// preload only covers Node processes; this wraps a HOST harness command line in
// lib/engine-netguard.py, which applies a Landlock TCP-connect policy (Linux,
// kernel ABI >= 4, i.e. 6.7+) refusing the NANO_ENGINE_GUARD ports before it
// execs the harness. Every descendant inherits it (curl, Java, Go test runs).
// Fail-open: without python3 or Landlock TCP support the line is unchanged and
// the Node preload remains. Opt out with NANO_ENGINE_NETGUARD=off.

import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const ENGINE_NETGUARD_SCRIPT = fileURLToPath(new URL('./engine-netguard.py', import.meta.url));

const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;

/**
 * Kernel rules are port-wide (every address), so shared web ports are never
 * kernel-blocked: an HTTPS engine on 443 would otherwise cut model-provider and
 * other HTTPS traffic. Those stay guarded by the address-aware Node preload only.
 */
export const SHARED_PORTS = new Set([80, 443]);

let probeCache;
/** { ok, reason } — whether the kernel guard can run on this host (cached). */
export function engineNetguardSupport({ platform = process.platform, probe } = {}) {
  if (platform !== 'linux') return { ok: false, reason: 'not Linux' };
  if (probe) return probe();
  if (probeCache) return probeCache;
  const r = spawnSync('python3', ['-I', ENGINE_NETGUARD_SCRIPT, '--probe'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 10_000 });
  // Cache the interpreter's absolute path: the job's PATH may be narrowed by profile/setup env.
  const python = String(r.stdout || '').trim();
  probeCache = r.error ? { ok: false, reason: `python3 unavailable (${r.error.code || r.error.message})` }
    : r.status !== 0 ? { ok: false, reason: 'kernel lacks Landlock TCP rules (needs Linux 6.7+)' }
      : python.startsWith('/') ? { ok: true, python } : { ok: false, reason: 'python3 path unresolved' };
  return probeCache;
}

/** Test hook: forget the cached probe. */
export function resetEngineNetguardProbe() { probeCache = undefined; }

function guardActive(env) {
  const v = env?.NANO_ENGINE_GUARD;
  if (typeof v !== 'string' || !v.trim()) return false;
  try { const p = JSON.parse(v); return Array.isArray(p?.ports) && p.ports.some((x) => Number.isInteger(x) && x > 0 && x < 65536 && !SHARED_PORTS.has(x)); } catch { return false; }
}

/**
 * Wrap a shell command line so it runs under the kernel engine guard. Returns
 * { line, applied, reason }. Unchanged when the env carries no guard policy, the
 * operator opted out, or the host lacks support.
 */
export function wrapWithEngineNetguard(line, env, opts = {}) {
  if (!guardActive(env)) return { line, applied: false, reason: 'no kernel-guardable engine port', optOut: true };
  const mode = String(env?.NANO_ENGINE_NETGUARD ?? process.env.NANO_ENGINE_NETGUARD ?? '').trim().toLowerCase();
  if (mode === 'off' || mode === '0' || mode === 'false') return { line, applied: false, reason: 'NANO_ENGINE_NETGUARD=off', optOut: true };
  const s = engineNetguardSupport(opts);
  if (!s.ok) return { line, applied: false, reason: s.reason };
  return { line: `${q(s.python || 'python3')} -I ${q(opts.script || ENGINE_NETGUARD_SCRIPT)} /bin/sh -c ${q(line)}`, applied: true };
}
