// `nano proxy`: run, inspect and install the loopback failover proxy (issue #791, commands/proxy-core.mjs).
import { mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import http from 'node:http';
import { join } from 'node:path';
import { getLogger, getStateHome, hostOutputIsJson } from '../lib/paths.mjs';
import { isPidAlive } from '../lib/process.mjs';
import { PROXY_STATUS_PATH, createProxy, parseNodeList } from './proxy-core.mjs';
import { installProxyService, proxyServicePorts, uninstallProxyService } from './proxy-service.mjs';

export const DEFAULT_PROXY_PORT = 8070;
const isLoopbackBind = (h) => !h || h === 'localhost' || h === '::1' || /^127\./.test(h);

export function parseProxyPort(value) {
  if (value === undefined || value === null || value === '') return DEFAULT_PROXY_PORT;
  const n = Number(value);
  if (!Number.isInteger(n) || n < 1 || n > 65535) throw new Error(`invalid --port "${value}"`);
  return n;
}

const stateDir = () => join(getStateHome(), 'proxies');
const stateFile = (port) => join(stateDir(), `${port}.json`);

/** Proxies recorded on this machine whose process is alive. */
export function readRunningProxies() {
  let names = [];
  try { names = readdirSync(stateDir()).filter((n) => /^\d+\.json$/.test(n)); } catch { return []; }
  return names.flatMap((n) => {
    try {
      const s = JSON.parse(readFileSync(join(stateDir(), n), 'utf8'));
      return isPidAlive(s.pid) ? [s] : [];
    } catch { return []; }
  }).sort((a, b) => a.port - b.port);
}

/** Ask a proxy for its live status; null when nothing (or something else) answers. */
export function fetchProxyStatus(port, { host = '127.0.0.1', timeoutMs = 1500 } = {}) {
  return new Promise((resolve) => {
    const req = http.get({ host, port, path: PROXY_STATUS_PATH, agent: false, signal: AbortSignal.timeout(timeoutMs) }, (res) => {
      let body = '';
      res.setEncoding('utf8');
      res.on('data', (d) => { body += d; });
      res.on('error', () => resolve(null));
      res.on('end', () => { try { const s = JSON.parse(body); resolve(s?.proxy === 'nano' ? s : null); } catch { resolve(null); } });
    });
    req.on('error', () => resolve(null));
  });
}

export function formatProxyStatus(port, s) {
  if (!s) return [`Nano proxy on port ${port}: not responding`];
  const lines = [`Nano proxy: http://localhost:${port} -> ${s.current ?? 'NO HEALTHY NODE'}   (pid ${s.pid}, failovers: ${s.failovers})`];
  for (const n of s.nodes) lines.push(`  ${n.current ? '*' : ' '} ${n.url}  ${n.state}  connections: ${n.connections}${n.lastError ? `  last error: ${n.lastError}` : ''}`);
  return lines;
}

async function collectStatus(port) {
  const running = readRunningProxies();
  const ports = port ? [port] : [...new Set([...running.map((p) => p.port), ...proxyServicePorts()])];
  return Promise.all(ports.map(async (p) => ({ port: p, status: await fetchProxyStatus(p, { host: running.find((r) => r.port === p)?.host }) })));
}

/** Lines `nano status` prints about the proxies on this machine (none when there are none). */
export async function proxyStatusLines() {
  return (await collectStatus()).flatMap(({ port, status }) => formatProxyStatus(port, status));
}

export async function runProxy({ nodes, port, host }, { logger = getLogger(), signals = process } = {}) {
  if (!isLoopbackBind(host)) logger.warn(`Binding to ${host}: other machines can reach the engine through this proxy, which adds no authentication.`);
  // This machine's own error lines go to the log; `log` never sees request data.
  const proxy = createProxy({ nodes, port, host, log: (level, msg) => logger[level](`[nano proxy] ${msg}`) });
  const { address } = await proxy.start();
  mkdirSync(stateDir(), { recursive: true });
  // The address actually bound: a name such as `localhost` may resolve to either family.
  const statusHost = address === '0.0.0.0' ? '127.0.0.1' : address === '::' ? '::1' : address;
  writeFileSync(stateFile(port), JSON.stringify({ pid: process.pid, port, host: statusHost, nodes: nodes.map((n) => n.url) }));
  logger.info(`Nano proxy listening on http://${host ?? 'localhost'}:${port} for ${nodes.length} node(s). Press Ctrl-C to stop.`);
  await new Promise((resolve) => { for (const s of ['SIGINT', 'SIGTERM', 'SIGHUP']) signals.once(s, resolve); });
  rmSync(stateFile(port), { force: true });
  await proxy.close();
  logger.info('Nano proxy stopped.');
}

export async function proxyCommand(req, flags = {}) {
  const logger = getLogger();
  const verb = req.positional[0] ?? 'run';
  if (verb === 'status') {
    const rows = await collectStatus(flags.port ? parseProxyPort(flags.port) : undefined);
    if (hostOutputIsJson()) console.log(JSON.stringify(rows));
    else if (!rows.length) console.log('No nano proxy is running on this machine.');
    else for (const { port, status } of rows) for (const line of formatProxyStatus(port, status)) console.log(line);
    return;
  }
  const port = parseProxyPort(flags.port);
  if (verb === 'uninstall') return uninstallProxyService(port, logger);
  if (verb !== 'run' && verb !== 'install') throw new Error(`unknown proxy command "${verb}" (run | status | install | uninstall)`);
  const nodes = parseNodeList(flags.nodes);
  const host = flags.host ? String(flags.host) : undefined;
  if (verb === 'install') return installProxyService({ nodes, port, host }, logger);
  return runProxy({ nodes, port, host }, { logger });
}
