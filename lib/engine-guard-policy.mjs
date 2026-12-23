// Issue #749: pure helpers shared by the engine-guard preload and its tests.
import { isIP } from 'node:net';

/** Parse NANO_ENGINE_GUARD ({ ports }) → { ports } | null (blank/invalid disables). */
export function parseEngineGuard(raw) {
  if (typeof raw !== 'string' || !raw.trim()) return null;
  try {
    const v = JSON.parse(raw);
    const ports = (Array.isArray(v?.ports) ? v.ports : []).map(Number).filter((p) => Number.isInteger(p) && p > 0 && p < 65536);
    return ports.length ? { ports } : null;
  } catch { return null; }
}

/** True when `host` names this machine: loopback, unspecified, or one of `locals`. */
export function isLocalAddress(host, locals = new Set()) {
  let h = String(host ?? '').toLowerCase().replace(/^\[|\]$/g, '').replace(/%.*$/, '');
  if (!h || h === 'localhost' || h.endsWith('.localhost') || locals.has(h)) return true;
  const mapped = h.match(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/);
  if (mapped) h = mapped[1];
  if (isIP(h) === 4) return h.startsWith('127.') || h === '0.0.0.0';
  if (isIP(h) === 6) return ['::1', '::', '0:0:0:0:0:0:0:1', '0:0:0:0:0:0:0:0'].includes(h);
  return false;
}
