// Issue #749: loaded into every Node process of a HOST agent job via
// NODE_OPTIONS=--import (see withEngineGuardNodeOptions). It refuses TCP
// connections to the host engine's ports on any local address (loopback,
// unspecified, this host's interface addresses or hostname), so a job that
// passes an explicit URL (e.g. `--baseUrl=http://localhost:8080`) cannot reach
// the host's engine. The policy comes from NANO_ENGINE_GUARD (JSON:
// { ports: number[] }); unset/blank disables the guard. Raw JS, no imports
// beyond Node built-ins: it runs before the job's own code.
import net from 'node:net';
import os from 'node:os';
import { parseEngineGuard, isLocalAddress, canonicalHost } from './engine-guard-policy.mjs';

const policy = parseEngineGuard(process.env.NANO_ENGINE_GUARD);
if (policy) {
  const locals = new Set(['localhost', os.hostname().toLowerCase()]);
  try {
    for (const list of Object.values(os.networkInterfaces())) for (const a of list || []) locals.add(canonicalHost(a.address));
  } catch { /* fail-open on interface enumeration; loopback is still covered */ }
  const blocked = (host, port) => policy.ports.includes(Number(port)) && isLocalAddress(host, locals);
  const refuse = (sock, host, port) => {
    const err = Object.assign(new Error(`connect ECONNREFUSED ${host}:${port} (nano: the host engine is not reachable from agent jobs, issue #749; configure agentEngine to allow it)`), { code: 'ECONNREFUSED', errno: -111, syscall: 'connect', address: host, port: Number(port) });
    process.nextTick(() => sock.destroy(err));
    return sock;
  };
  const orig = net.Socket.prototype.connect;
  net.Socket.prototype.connect = function guardedConnect(...args) {
    let opts = args[0];
    if (Array.isArray(opts)) opts = opts[0]; // internal normalized form
    if (opts === null || typeof opts !== 'object') opts = { port: args[0], host: typeof args[1] === 'string' ? args[1] : undefined };
    if (opts.path == null && opts.port != null) {
      const host = opts.host ?? 'localhost';
      const port = opts.port;
      if (blocked(String(host).toLowerCase(), port)) return refuse(this, host, port);
      if (policy.ports.includes(Number(port)) && net.isIP(String(host)) === 0) {
        // Hostname: check what it resolves to before the connect goes out.
        const lookup = opts.lookup || ((h, o, cb) => import('node:dns').then((d) => d.lookup(h, o, cb)));
        const guarded = { ...opts, lookup: (h, o, cb) => lookup(h, o, (err, addr, fam) => {
          if (err) return cb(err, addr, fam);
          const addrs = Array.isArray(addr) ? addr.map((x) => x.address) : [addr];
          if (addrs.some((a) => blocked(String(a).toLowerCase(), port))) return cb(Object.assign(new Error(`connect ECONNREFUSED ${h}:${port} (nano: the host engine is not reachable from agent jobs, issue #749)`), { code: 'ECONNREFUSED' }));
          return cb(err, addr, fam);
        }) };
        // Forward as plain (options, callback): a spread copy of net's internal
        // normalized array loses its marker symbol and connect() then throws ERR_MISSING_ARGS.
        const flat = Array.isArray(args[0]) ? args[0] : args;
        const cb = [...flat].reverse().find((x) => typeof x === 'function');
        return cb ? orig.call(this, guarded, cb) : orig.call(this, guarded);
      }
    }
    return orig.apply(this, args);
  };
}
