// Loopback failover proxy for an RF>1 cluster (issue #791): the server behind `nano proxy`.
//
// One proxy runs per client machine. Clients keep one address (http://localhost:<port>) and the proxy
// forwards REST, long polls, streamed responses and WebSocket upgrades to one healthy node.
//
// Rules this file must keep:
//   - A request is sent to at most ONE node. The upstream connection is opened first (TCP, and the TLS
//     handshake for https); not one byte of the request is written before it is ready. Only a failure
//     before that point tries another node. After it, a failure is a 502 and the client's own retry
//     policy decides: the node may have acted on a create or a complete.
//   - Whatever a node answers is an answer. 4xx and 503 (backpressure) pass through and say nothing
//     about the node's health. One exception, for probes only: 502 and 504 are how a reverse proxy in
//     front of a node says that the node itself is gone, so they count as a failed probe.
//   - Routing is sticky. Traffic moves only when the current node is declared down; a node that comes
//     back is a candidate for the next failover, it never takes the traffic back.
//   - Declaring a node down closes every connection to it, so that clients reconnect at once.
//   - Requests, headers and node response bodies are never logged.
import http from 'node:http';
import https from 'node:https';

export const PROXY_STATUS_PATH = '/__nano_proxy/status';
export const PROXY_PROBE_PATH = '/v2/topology';
export const PROXY_DEFAULTS = Object.freeze({
  probeIntervalMs: 1000, // between two probes of one node
  probeTimeoutMs: 2000, // a node that accepts but does not answer fails its probe after this
  failThreshold: 3, // failed probes in a row before a node is down (a refused connection: one)
  riseThreshold: 3, // successful probes in a row before a node that was down is `up` again
  connectTimeoutMs: 2000, // TCP + TLS, per node
  idleSocketMs: 4000, // unused upstream keep-alive sockets are closed after this
  closeGraceMs: 2000, // stop: how long running requests may finish
});

const MAX_HEADER_BYTES = 64 * 1024;
// Failures of this machine, not of the node: they must not trigger a failover.
const LOCAL_ERRORS = new Set(['EMFILE', 'ENFILE', 'ENOBUFS', 'ENOMEM', 'EADDRNOTAVAIL', 'EAGAIN']);
const HOP_BY_HOP = new Set(['connection', 'keep-alive', 'proxy-connection', 'te', 'trailer', 'transfer-encoding', 'upgrade']);

const fail = (code, message) => Object.assign(new Error(message), { code });
const errorLabel = (err) => String(err?.code || err?.message || 'error');

/** Parse one node base URL. Errors never echo a URL that carries credentials. */
export function parseNodeUrl(raw) {
  const text = String(raw ?? '').trim();
  let u;
  try { u = new URL(text); } catch { throw new Error('invalid node URL: expected http(s)://host[:port]'); }
  if (u.username || u.password) throw new Error(`node URL for ${u.host} must not contain credentials: clients send their own`);
  if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error(`node URL for "${u.host}" must be http or https`);
  if (u.search || u.hash) throw new Error(`node URL for ${u.host} must not have a query or fragment`);
  const base = u.pathname.replace(/\/+$/, '');
  return {
    url: `${u.origin}${base}`,
    tls: u.protocol === 'https:',
    host: u.host,
    hostname: u.hostname.replace(/^\[|\]$/g, ''),
    port: Number(u.port) || (u.protocol === 'https:' ? 443 : 80),
    base,
  };
}

/** Parse a comma-separated node list (or an array of them). */
export function parseNodeList(value) {
  const parts = (Array.isArray(value) ? value : [value]).flatMap((v) => String(v ?? '').split(',')).map((s) => s.trim()).filter(Boolean);
  if (!parts.length) throw new Error('no nodes given: pass --nodes <url,url,url>');
  const nodes = parts.map(parseNodeUrl);
  const seen = new Set();
  for (const n of nodes) {
    if (seen.has(n.url)) throw new Error(`node ${n.url} is listed twice`);
    seen.add(n.url);
  }
  return nodes;
}

/** `rawHeaders` without the hop-by-hop headers, the ones `Connection` names, and `drop`. */
export function endToEndHeaders(raw, drop = []) {
  const skip = new Set([...HOP_BY_HOP, ...drop]);
  for (let i = 0; i < raw.length; i += 2) {
    if (raw[i].toLowerCase() === 'connection') for (const t of raw[i + 1].split(',')) skip.add(t.trim().toLowerCase());
  }
  // These frame or address the message: a client must not be able to have them removed.
  for (const keep of ['content-length', 'host']) if (!drop.includes(keep)) skip.delete(keep);
  const out = [];
  for (let i = 0; i < raw.length; i += 2) if (!skip.has(raw[i].toLowerCase())) out.push(raw[i], raw[i + 1]);
  return out;
}

const isWebSocket = (req) => String(req.headers.upgrade ?? '').trim().toLowerCase() === 'websocket';

/** Headers for the node: end-to-end headers, the node's Host, and explicit body framing. */
function upstreamHeaders(req, node, { upgrade = false } = {}) {
  // `Expect: 100-continue` is dropped: Node has already answered it for the client.
  const headers = ['Host', node.host, ...endToEndHeaders(req.rawHeaders, ['host', 'expect'])];
  if (upgrade) headers.push('Connection', 'Upgrade', 'Upgrade', req.headers.upgrade);
  else if (req.headers['transfer-encoding'] !== undefined) headers.push('Transfer-Encoding', 'chunked');
  else if (req.headers['content-length'] === undefined && ['POST', 'PUT', 'PATCH'].includes(req.method)) headers.push('Content-Length', '0');
  return headers;
}

const problem = (status, detail) => JSON.stringify({ type: 'about:blank', title: http.STATUS_CODES[status], status, detail });
const NO_NODE = 'nano proxy: no healthy node; the request was not sent';
const maybeSent = (err) => `nano proxy: lost the connection to the node (${errorLabel(err)}); the request may have reached it and was not retried`;

/**
 * Whether a connection comes from this machine: over loopback, or to the address it came from (what a
 * local client gets when the listener is bound to one of the machine's own addresses).
 */
export const isLocalPeer = ({ remoteAddress, localAddress }) => !!remoteAddress && (/^(::1$|(::ffff:)?127\.)/.test(remoteAddress) || remoteAddress === localAddress);

/** Close a socket once what is already queued on it has been written. */
const finishSocket = (s) => { if (typeof s.destroySoon === 'function') s.destroySoon(); else s.end(); };

/**
 * Create the proxy. `log(level, message)` receives node state changes only.
 * `start()` probes every node once and then listens; `close()` stops.
 */
export function createProxy({ nodes: nodeSpecs, port = 0, host, log = () => {}, ...options }) {
  const cfg = { ...PROXY_DEFAULTS };
  for (const k of Object.keys(cfg)) if (options[k] !== undefined) cfg[k] = options[k];

  const nodes = nodeSpecs.map((spec) => {
    const lib = spec.tls ? https : http;
    return {
      ...spec, lib,
      agent: new lib.Agent({ keepAlive: true, timeout: cfg.idleSocketMs, maxCachedSessions: 10 }),
      state: 'unknown', oks: 0, fails: 0, lastOkAt: null, lastError: null,
      flights: new Set(), // open requests and tunnels; each has abort(err)
      probing: false, timer: null,
    };
  });
  let current = null;
  let failovers = 0;
  let closing = false;
  let startedAt = null;
  const servers = [];
  const tunnels = new Set();

  // --- health and routing -----------------------------------------------------------------------

  // An `up` node first; with none, any node whose last probe succeeded beats serving nothing.
  const choose = () => nodes.find((n) => n.state === 'up') ?? nodes.find((n) => n.oks > 0) ?? null;

  function route(next, why) {
    if (next === current) return;
    const from = current;
    current = next;
    if (from) failovers++;
    if (!next) log('error', `no healthy node (${why}); answering 503 until one responds`);
    else if (from) log('warn', `failover: ${from.url} -> ${next.url} (${why})`);
    else log('info', `routing to ${next.url}`);
  }

  function markDown(node, err) {
    if (node.state !== 'down') log('warn', `node ${node.url} is down (${errorLabel(err)})`);
    node.state = 'down';
    node.oks = 0;
    // Move first: a request aborted before it was sent must find the new node.
    if (node === current) route(choose(), errorLabel(err));
    for (const f of [...node.flights]) f.abort(fail('ENODEDOWN', `node is down: ${errorLabel(err)}`));
    node.agent.destroy();
  }

  function noteOk(node) {
    node.oks++;
    node.fails = 0;
    node.lastOkAt = Date.now();
    if (node.state === 'unknown' || (node.state === 'down' && node.oks >= cfg.riseThreshold)) {
      if (node.state === 'down') log('info', `node ${node.url} is up again`);
      node.state = 'up';
      node.lastError = null;
    }
    if (!current && !closing && startedAt) route(choose(), 'node answered');
  }

  function noteFailure(node, err) {
    if (LOCAL_ERRORS.has(err?.code)) { log('warn', `cannot open a connection from this machine (${err.code})`); return; }
    node.oks = 0;
    node.fails++;
    node.lastError = errorLabel(err);
    if (err?.code === 'ECONNREFUSED' || node.fails >= cfg.failThreshold) markDown(node, err);
  }

  /**
   * One probe: any HTTP answer means alive, except 502/504. A node behind a TLS-terminating reverse proxy
   * never refuses a connection when it dies; these answers are then the only sign that it is gone.
   */
  function probeOnce(node) {
    return new Promise((resolve) => {
      let done = false;
      const finish = (err) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        req.destroy();
        resolve(err ?? null);
      };
      const req = node.lib.request({
        hostname: node.hostname, port: node.port, path: `${node.base}${PROXY_PROBE_PATH}`, method: 'GET',
        agent: false, maxHeaderSize: MAX_HEADER_BYTES, headers: { Host: node.host, Accept: 'application/json' },
      });
      const timer = setTimeout(() => finish(fail('EPROBETIMEOUT', 'probe timed out')), cfg.probeTimeoutMs);
      req.on('error', (err) => finish(err));
      req.on('response', (res) => {
        res.on('error', () => {});
        finish(res.statusCode === 502 || res.statusCode === 504 ? fail(`HTTP_${res.statusCode}`, 'gateway error') : null);
      });
      req.end();
    });
  }

  async function probe(node) {
    if (node.probing || closing) return;
    node.probing = true;
    clearTimeout(node.timer);
    const err = await probeOnce(node);
    node.probing = false;
    if (closing) return;
    if (err) noteFailure(node, err); else noteOk(node);
    node.timer = setTimeout(() => probe(node), cfg.probeIntervalMs);
  }

  // --- upstream connections ---------------------------------------------------------------------

  /**
   * Open a connection for one request WITHOUT sending it. Node writes a request's headers with its
   * first write/end, so until the caller calls `req.end()` or pipes a body the node has seen nothing.
   */
  function dialNode(node, req, upgrade) {
    return new Promise((resolve, reject) => {
      const up = node.lib.request({
        hostname: node.hostname, port: node.port, path: `${node.base}${req.url}`, method: req.method,
        headers: upstreamHeaders(req, node, { upgrade }), agent: upgrade ? false : node.agent, maxHeaderSize: MAX_HEADER_BYTES,
      });
      const flight = { node, up, err: null, onError: null, abort: (err) => up.destroy(err) };
      node.flights.add(flight);
      let ready = false;
      const timer = setTimeout(() => up.destroy(fail('ECONNECTTIMEOUT', 'connect timed out')), cfg.connectTimeoutMs);
      const onReady = () => { ready = true; clearTimeout(timer); resolve(flight); };
      up.on('error', (err) => {
        clearTimeout(timer);
        flight.err ??= err;
        if (!ready) { node.flights.delete(flight); reject(err); } else flight.onError?.(err);
      });
      up.on('close', () => { if (!flight.tunnel) node.flights.delete(flight); });
      up.on('socket', (s) => {
        if (up.reusedSocket) onReady();
        else s.once(node.tls ? 'secureConnect' : 'connect', onReady); // secureConnect = certificate verified
      });
    });
  }

  /** The first node that accepts a connection for `req`, or null. Nothing has been sent yet. */
  async function dial(req, upgrade, gone) {
    const tried = new Set();
    while (!gone() && !closing) {
      const node = current && !tried.has(current) ? current : nodes.find((n) => n.state === 'up' && !tried.has(n));
      if (!node) return null;
      tried.add(node);
      try {
        const flight = await dialNode(node, req, upgrade);
        if (!flight.err) return flight;
      } catch (err) {
        if (err?.code !== 'ENODEDOWN') noteFailure(node, err);
      }
    }
    return null;
  }

  // A connection that broke after the request was sent says nothing certain; ask the node now.
  const suspect = (node) => { probe(node); };

  // --- requests ---------------------------------------------------------------------------------

  function status() {
    return {
      proxy: 'nano', pid: process.pid, startedAt: startedAt && new Date(startedAt).toISOString(),
      listen: servers.map((s) => s.address()).filter(Boolean).map((a) => (a.family === 'IPv6' ? `[${a.address}]:${a.port}` : `${a.address}:${a.port}`)),
      current: current?.url ?? null, failovers,
      nodes: nodes.map((n) => ({
        url: n.url, state: n.state === 'down' && n.oks > 0 ? 'recovering' : n.state, current: n === current,
        connections: n.flights.size, lastOkAt: n.lastOkAt && new Date(n.lastOkAt).toISOString(), lastError: n.state === 'up' && !n.fails ? null : n.lastError,
      })),
    };
  }

  function reply(req, res, code, body, type = 'application/problem+json') {
    if (res.destroyed) return;
    req.resume();
    res.writeHead(code, { 'Content-Type': type, 'Content-Length': Buffer.byteLength(body), ...(code >= 500 ? { 'X-Nano-Proxy': 'error' } : {}) });
    res.end(body);
  }

  async function onRequest(req, res) {
    req.on('error', () => {});
    res.on('error', () => {});
    if (req.url === PROXY_STATUS_PATH && isLocalPeer(req.socket)) {
      return reply(req, res, 200, JSON.stringify(status()), 'application/json');
    }
    if (!req.url.startsWith('/')) return reply(req, res, 400, problem(400, 'nano proxy: not a forward proxy'));

    const flight = await dial(req, false, () => res.destroyed);
    if (!flight) return reply(req, res, 503, problem(503, NO_NODE));
    const { node, up } = flight;
    if (res.destroyed) return up.destroy();
    let answered = false;

    res.on('close', () => { if (!res.writableFinished) up.destroy(); });
    flight.onError = (err) => {
      if (answered || res.destroyed) return; // the response stream reports its own failure
      req.unpipe(up);
      suspect(node);
      reply(req, res, 502, problem(502, maybeSent(err)));
    };
    up.on('response', (upRes) => {
      answered = true;
      res.sendDate = false;
      res.writeHead(upRes.statusCode, upRes.statusMessage, endToEndHeaders(upRes.rawHeaders));
      res.flushHeaders(); // a stream's headers must not wait for its first event
      // A cut response cannot be repaired: closing is how the client learns it is incomplete.
      upRes.on('error', () => { suspect(node); res.destroy(); });
      upRes.pipe(res);
    });
    // From here on the node may have seen the request: it is never sent again.
    req.pipe(up);
  }

  async function onUpgrade(req, socket, head) {
    socket.on('error', () => {});
    if (!isWebSocket(req)) return replayAsPlainRequest(req, socket, head);
    tunnels.add(socket);
    socket.on('close', () => tunnels.delete(socket));
    const refuse = (code, detail) => {
      const body = problem(code, detail);
      socket.end(`HTTP/1.1 ${code} ${http.STATUS_CODES[code]}\r\nContent-Type: application/problem+json\r\nX-Nano-Proxy: error\r\nContent-Length: ${Buffer.byteLength(body)}\r\nConnection: close\r\n\r\n${body}`);
    };
    if (!req.url.startsWith('/')) return refuse(400, 'nano proxy: not a forward proxy');

    const flight = await dial(req, true, () => socket.destroyed);
    if (!flight) return refuse(503, NO_NODE);
    const { node, up } = flight;
    if (socket.destroyed) return up.destroy();
    let answered = false;
    const onEarlyClose = () => up.destroy();
    socket.on('close', onEarlyClose);
    flight.onError = (err) => {
      if (answered || socket.destroyed) return;
      suspect(node);
      refuse(502, maybeSent(err));
    };
    const writeHead = (res, headers) => {
      let text = `HTTP/1.1 ${res.statusCode} ${res.statusMessage}\r\n`;
      for (let i = 0; i < headers.length; i += 2) text += `${headers[i]}: ${headers[i + 1]}\r\n`;
      socket.write(`${text}\r\n`, 'latin1');
    };
    up.on('upgrade', (upRes, upSocket, upHead) => {
      answered = true;
      flight.tunnel = true;
      node.flights.add(flight);
      flight.abort = () => { upSocket.destroy(); socket.destroy(); };
      socket.off('close', onEarlyClose);
      socket.setNoDelay(true);
      upSocket.setNoDelay(true);
      upSocket.on('error', () => suspect(node));
      // WebSocket has no half-close: when either side ends, flush what is queued and close both.
      const finish = () => { finishSocket(socket); finishSocket(upSocket); };
      for (const s of [socket, upSocket]) { s.on('end', finish); s.on('close', finish); }
      upSocket.on('close', () => node.flights.delete(flight));
      writeHead(upRes, upRes.rawHeaders);
      if (upHead.length) socket.write(upHead);
      if (head.length) upSocket.write(head);
      upSocket.pipe(socket);
      socket.pipe(upSocket);
    });
    // The node declined the upgrade (401, 404, 503 …): its answer is the client's answer.
    up.on('response', (upRes) => {
      answered = true;
      writeHead(upRes, [...endToEndHeaders(upRes.rawHeaders), 'Connection', 'close']);
      upRes.on('error', () => { suspect(node); socket.destroy(); });
      upRes.pipe(socket);
    });
    up.end();
  }

  /**
   * Some clients (Java's HttpClient) offer `Upgrade: h2c` on ordinary requests, with a body. That offer
   * may be ignored. Node versions without `shouldUpgradeCallback` report such a request as an upgrade:
   * put it back on the socket without the offer and let the HTTP parser read it as a plain request.
   */
  function replayAsPlainRequest(req, socket, head) {
    let text = `${req.method} ${req.url} HTTP/${req.httpVersion}\r\n`;
    const headers = endToEndHeaders(req.rawHeaders);
    if (req.headers['transfer-encoding'] !== undefined) headers.push('Transfer-Encoding', req.headers['transfer-encoding']);
    for (let i = 0; i < headers.length; i += 2) text += `${headers[i]}: ${headers[i + 1]}\r\n`;
    socket.unshift(Buffer.concat([Buffer.from(`${text}\r\n`, 'latin1'), head]));
    servers[0].emit('connection', socket);
  }

  // --- lifecycle --------------------------------------------------------------------------------

  function listen(address, listenPort) {
    return new Promise((resolve, reject) => {
      const server = http.createServer({
        maxHeaderSize: MAX_HEADER_BYTES,
        requestTimeout: 0, // a slow upload is the client's business
        keepAliveTimeout: 120_000, // let clients close idle connections, not us under their next request
        shouldUpgradeCallback: isWebSocket,
      });
      server.on('request', (req, res) => { onRequest(req, res).catch(() => res.destroy()); });
      server.on('upgrade', (req, socket, head) => { onUpgrade(req, socket, head).catch(() => socket.destroy()); });
      server.once('error', reject);
      server.listen({ port: listenPort, host: address }, () => {
        server.off('error', reject);
        server.on('error', (err) => log('error', `listener: ${errorLabel(err)}`));
        servers.push(server);
        resolve(server.address().port);
      });
    });
  }

  async function start() {
    let bound;
    try {
      if (host) bound = await listen(host, port);
      else {
        // `localhost` may resolve to either loopback address, so listen on both where IPv6 exists.
        bound = await listen('127.0.0.1', port);
        try { await listen('::1', bound); } catch (err) {
          if (err?.code !== 'EADDRNOTAVAIL' && err?.code !== 'EAFNOSUPPORT') throw err;
        }
      }
      for (const n of nodes) {
        if (n.port === bound && /^(localhost|127\.\d+\.\d+\.\d+|::1)$/i.test(n.hostname)) throw new Error(`node ${n.url} is the proxy's own address`);
      }
    } catch (err) {
      await close();
      throw err;
    }
    // Requests that arrive during the first probes get a 503 like any other time without a node.
    await Promise.all(nodes.map((n) => probe(n)));
    startedAt = Date.now();
    route(choose(), 'started');
    if (!current) log('error', 'no node answered; answering 503 until one responds');
    return { port: bound, address: servers[0].address().address };
  }

  async function close() {
    if (closing) return;
    closing = true;
    for (const n of nodes) clearTimeout(n.timer);
    const closed = Promise.all(servers.map((s) => new Promise((r) => { s.close(() => r()); s.closeIdleConnections(); })));
    for (const s of tunnels) s.destroy();
    let timer;
    await Promise.race([closed, new Promise((r) => { timer = setTimeout(r, cfg.closeGraceMs); })]);
    clearTimeout(timer);
    for (const s of servers) s.closeAllConnections();
    for (const n of nodes) { for (const f of [...n.flights]) f.abort(fail('ECLOSED', 'proxy stopped')); n.agent.destroy(); }
    await closed;
  }

  return { start, close, status };
}
