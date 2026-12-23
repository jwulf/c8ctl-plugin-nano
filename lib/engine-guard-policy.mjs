// Issue #749: pure helpers shared by the engine-guard preload and its tests.
import { isIP } from 'node:net';
import os from 'node:os';

/** This host's local names: localhost, the hostname and every interface address (fail-open). */
export function hostLocalAddresses() {
  const locals = new Set(['localhost']);
  try { locals.add(os.hostname().toLowerCase()); } catch { /* fail-open */ }
  try {
    for (const list of Object.values(os.networkInterfaces())) for (const a of list || []) locals.add(canonicalHost(a.address));
  } catch { /* fail-open on interface enumeration; loopback is still covered */ }
  return locals;
}

/** Parse NANO_ENGINE_GUARD ({ ports }) → { ports } | null (blank/invalid disables). */
export function parseEngineGuard(raw) {
  if (typeof raw !== 'string' || !raw.trim()) return null;
  try {
    const v = JSON.parse(raw);
    const ports = (Array.isArray(v?.ports) ? v.ports : []).map(Number).filter((p) => Number.isInteger(p) && p > 0 && p < 65536);
    return ports.length ? { ports } : null;
  } catch { return null; }
}

/**
 * Canonical spelling of an IP literal (else the lowercased name): IPv6 via the
 * WHATWG URL parser (compressed, hex), IPv4-mapped/compatible IPv6 to dotted IPv4,
 * so every spelling of one address compares equal.
 */
export function canonicalHost(host) {
  let h = String(host ?? '').trim().toLowerCase().replace(/^\[|\]$/g, '').replace(/%.*$/, '');
  if (isIP(h) === 6) {
    try { h = new URL(`http://[${h}]/`).hostname.replace(/^\[|\]$/g, ''); } catch { return h; }
    const m = h.match(/^::(?:ffff:)?([0-9a-f]{1,4}):([0-9a-f]{1,4})$/);
    if (m) {
      const hi = parseInt(m[1], 16); const lo = parseInt(m[2], 16);
      h = `${hi >> 8}.${hi & 255}.${lo >> 8}.${lo & 255}`;
    }
  }
  return h;
}

/** True when `host` names this machine: loopback, unspecified, or one of `locals` (compared canonically). */
export function isLocalAddress(host, locals = new Set()) {
  const h = canonicalHost(host);
  if (!h || h === 'localhost' || h.endsWith('.localhost')) return true;
  for (const l of locals) if (canonicalHost(l) === h) return true;
  if (isIP(h) === 4) return h.startsWith('127.') || h === '0.0.0.0';
  if (isIP(h) === 6) return h === '::1' || h === '::';
  return false;
}
