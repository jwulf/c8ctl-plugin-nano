// Unit tests for the failover proxy (issue #791): real sockets, fake nodes.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { networkInterfaces, tmpdir } from 'node:os';
import { join } from 'node:path';
import { PROXY_STATUS_PATH, createProxy, endToEndHeaders, isLocalPeer, parseNodeList, parseNodeUrl } from './proxy-core.mjs';

const FAST = { probeIntervalMs: 30, probeTimeoutMs: 150, connectTimeoutMs: 300, closeGraceMs: 100 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(what, fn, ms = 5000) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`);
    await sleep(10);
  }
}

/** A fake node. `handler` answers everything but probes; `seen` lists the requests that arrived. */
async function fakeNode(t, name, handler, { tls } = {}) {
  const node = { name, seen: [], probe: 200, hang: false, sockets: new Set() };
  const onRequest = (req, res) => {
    if (node.hang) return; // accepts, stays silent
    if (req.url === '/v2/topology') { res.writeHead(node.probe); return res.end('{}'); }
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    const entry = { method: req.method, url: req.url, headers: req.headers };
    node.seen.push(entry);
    req.on('end', () => { entry.body = Buffer.concat(chunks).toString(); if (!handler) res.end(name); });
    handler?.(req, res, entry);
  };
  const start = (port = 0) => new Promise((resolve, reject) => {
    const s = tls ? https.createServer(tls, onRequest) : http.createServer(onRequest);
    node.server = s;
    s.on('connection', (c) => { node.sockets.add(c); c.on('close', () => node.sockets.delete(c)); c.on('error', () => {}); });
    if (node.onUpgrade) s.on('upgrade', node.onUpgrade);
    s.once('error', reject);
    s.listen(port, '127.0.0.1', () => { node.port = s.address().port; node.url = `${tls ? 'https' : 'http'}://127.0.0.1:${node.port}`; resolve(); });
  });
  node.kill = () => new Promise((r) => { node.server.close(r); for (const c of node.sockets) c.resetAndDestroy(); });
  node.start = () => start(node.port);
  node.listen = start;
  t.after(() => (node.server?.listening ? node.kill() : undefined));
  return node;
}

async function startProxy(t, nodes, opts = {}) {
  const logs = [];
  const proxy = createProxy({ nodes: parseNodeList(nodes.map((n) => n.url ?? n)), log: (level, m) => logs.push(`${level} ${m}`), ...FAST, ...opts });
  t.after(() => proxy.close());
  const { port } = await proxy.start();
  return { proxy, port, logs, currentUrl: () => proxy.status().current };
}

/** One request on its own connection. Resolves with the outcome, never rejects. */
function send(port, { method = 'GET', path = '/v2/x', headers = {}, body, onResponse } = {}) {
  return new Promise((resolve) => {
    const req = http.request({ host: '127.0.0.1', port, method, path, headers, agent: false }, (res) => {
      onResponse?.(res);
      let text = '';
      res.on('data', (d) => { text += d; });
      res.on('error', (err) => resolve({ status: res.statusCode, text, error: err.code }));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, text }));
    });
    req.on('error', (err) => resolve({ error: err.code }));
    req.end(body);
  });
}

async function pair(t, handlerA, handlerB) {
  const a = await fakeNode(t, 'a', handlerA);
  const b = await fakeNode(t, 'b', handlerB);
  await a.listen(); await b.listen();
  return [a, b];
}

test('node URLs: validated, and credentials are refused without being echoed', () => {
  assert.equal(parseNodeUrl('https://n.example.com/engine/').url, 'https://n.example.com/engine');
  assert.equal(parseNodeUrl('http://[::1]:9000').hostname, '::1');
  assert.throws(() => parseNodeUrl('http://user:hunter2@n.example.com'), (e) => /credentials/.test(e.message) && !/hunter2/.test(e.message));
  assert.throws(() => parseNodeUrl('ftp://n.example.com'), /http or https/);
  assert.throws(() => parseNodeUrl('nonsense'), /invalid node URL/);
  assert.throws(() => parseNodeList(''), /no nodes/);
  assert.throws(() => parseNodeList('http://n:1,http://n:1/'), /listed twice/);
});

test('hop-by-hop headers are dropped, including the ones Connection names, but never the framing', () => {
  assert.deepEqual(
    endToEndHeaders(['Connection', 'X-A, content-length', 'X-A', '1', 'Content-Length', '3', 'Authorization', 'Bearer x', 'Transfer-Encoding', 'chunked']),
    ['Content-Length', '3', 'Authorization', 'Bearer x'],
  );
});

test('forwards method, path, body and credentials unchanged, rewrites Host, and logs no request data', async (t) => {
  const [a, b] = await pair(t);
  const { port, logs } = await startProxy(t, [a, b]);
  const r = await send(port, { method: 'POST', path: '/v2/jobs?q=1', body: '{"k":1}', headers: { authorization: 'Bearer s3cret', 'content-type': 'application/json' } });
  assert.deepEqual([r.status, r.text], [200, 'a']);
  const [got] = a.seen;
  assert.deepEqual([got.method, got.url, got.body, got.headers.authorization, got.headers.host], ['POST', '/v2/jobs?q=1', '{"k":1}', 'Bearer s3cret', `127.0.0.1:${a.port}`]);
  await send(port, { method: 'DELETE', headers: { 'transfer-encoding': 'chunked' }, body: 'del' });
  assert.equal(a.seen[1].body, 'del', 'a chunked DELETE body arrives');
  await send(port, { method: 'POST', headers: { expect: '100-continue' }, body: 'later' });
  assert.equal(a.seen[2].body, 'later');
  assert.equal(b.seen.length, 0);
  assert.doesNotMatch(logs.join('\n'), /s3cret|jobs/);
});

test('a refused connection is retried on another node, with the body intact', async (t) => {
  const [a, b] = await pair(t);
  const { port, currentUrl } = await startProxy(t, [a, b], { probeIntervalMs: 60_000 }); // only the request finds out
  await a.kill();
  const r = await send(port, { method: 'POST', body: 'create' });
  assert.deepEqual([r.status, r.text], [200, 'b']);
  assert.deepEqual(b.seen.map((s) => s.body), ['create']);
  assert.equal(currentUrl(), b.url);
});

for (const [when, handler] of [
  ['before answering', (req) => { req.on('data', () => {}); req.on('end', () => req.socket.resetAndDestroy()); }],
  ['on the first byte of the request', (req) => req.socket.destroy()],
]) {
  test(`no replay: the node drops the connection ${when} -> 502, sent exactly once`, async (t) => {
    const [a, b] = await pair(t, handler);
    const { port } = await startProxy(t, [a, b]);
    for (let i = 1; i <= 3; i++) {
      const r = await send(port, { method: 'POST', path: '/v2/process-instances', body: 'create' });
      assert.equal(r.status, 502);
      assert.match(r.text, /may have reached/);
      assert.equal(a.seen.length, i);
    }
    assert.equal(b.seen.length, 0, 'never sent to the other node');
  });
}

test('no replay on a reused keep-alive connection either', async (t) => {
  let n = 0;
  const [a, b] = await pair(t, (req, res) => { if (++n === 1) res.end('ok'); else req.socket.destroy(); });
  const { port } = await startProxy(t, [a, b]);
  assert.equal((await send(port, { method: 'POST', body: '1' })).status, 200);
  assert.equal((await send(port, { method: 'POST', body: '2' })).status, 502);
  assert.deepEqual([a.seen.length, b.seen.length], [2, 0]);
});

test('4xx, 500 and backpressure 503 are answers: passed through, no failover', async (t) => {
  const [a, b] = await pair(t, (req, res) => { res.writeHead(Number(req.url.slice(1)), { 'retry-after': '1' }); res.end('RESOURCE_EXHAUSTED'); });
  const { port, proxy, currentUrl } = await startProxy(t, [a, b]);
  a.probe = 503; // a node under pressure may even refuse its probe
  for (const code of [404, 409, 500, 503, 503, 503, 503]) {
    const r = await send(port, { method: 'POST', path: `/${code}`, body: 'x' });
    assert.deepEqual([r.status, r.text, r.headers['retry-after'], r.headers['x-nano-proxy']], [code, 'RESOURCE_EXHAUSTED', '1', undefined]);
  }
  await sleep(200);
  assert.equal(currentUrl(), a.url);
  assert.equal(proxy.status().failovers, 0);
  assert.equal(b.seen.length, 0);
});

test('a hung node (accepts, silent) is left: its open requests end with a 502 and are not replayed', async (t) => {
  const [a, b] = await pair(t);
  const { port, currentUrl } = await startProxy(t, [a, b]);
  a.hang = true;
  const pending = await send(port, { method: 'POST', body: 'complete' });
  assert.equal(pending.status, 502);
  assert.equal(currentUrl(), b.url);
  assert.equal(b.seen.length, 0);
  assert.equal((await send(port)).text, 'b');
});

for (const code of [502, 504]) {
  test(`a node whose reverse proxy answers probes with ${code} is left; the same answer to a request is not a failure`, async (t) => {
    const [a, b] = await pair(t, (req, res) => { res.writeHead(code); res.end('gateway'); });
    const { port, proxy, currentUrl } = await startProxy(t, [a, b]);
    for (let i = 0; i < 4; i++) assert.equal((await send(port)).text, 'gateway');
    await sleep(150);
    assert.equal(proxy.status().failovers, 0);
    a.probe = code;
    await until('failover', () => currentUrl() === b.url);
    assert.equal(proxy.status().nodes[0].lastError, `HTTP_${code}`);
  });
}

test('one slow probe is not a failure', async (t) => {
  const [a, b] = await pair(t);
  const { proxy } = await startProxy(t, [a, b], { failThreshold: 4 });
  a.hang = true;
  await until('a failed probe', () => proxy.status().nodes[0].lastError);
  a.hang = false;
  await sleep(300);
  assert.equal(proxy.status().failovers, 0);
});

test('flapping: a node that returns does not take the traffic back', async (t) => {
  const [a, b] = await pair(t);
  const { proxy, currentUrl } = await startProxy(t, [a, b]);
  for (let i = 0; i < 3; i++) {
    await a.kill();
    await until('a down', () => proxy.status().nodes[0].state === 'down');
    await a.start();
    await until('a up', () => proxy.status().nodes[0].state === 'up');
    assert.equal(currentUrl(), b.url);
  }
  assert.equal(proxy.status().failovers, 1);
  await b.kill(); // but it is a candidate for the next failover
  await until('back on a', () => currentUrl() === a.url);
});

test('no healthy node: 503 without sending; the first node to answer is used', async (t) => {
  const [a, b] = await pair(t);
  await a.kill(); await b.kill();
  const { port, currentUrl } = await startProxy(t, [a, b]);
  const r = await send(port, { method: 'POST', body: 'x' });
  assert.equal(r.status, 503);
  assert.equal(r.headers['x-nano-proxy'], 'error');
  assert.match(r.text, /not sent/);
  await b.start();
  await until('b in use', () => currentUrl() === b.url);
  assert.equal((await send(port)).text, 'b');
});

test('streamed responses arrive as they are produced; failover closes them promptly', async (t) => {
  let stream;
  const [a, b] = await pair(t, (req, res) => { stream = res; res.writeHead(200, { 'content-type': 'text/event-stream' }); res.flushHeaders(); });
  const { port, currentUrl } = await startProxy(t, [a, b]);
  let gotHeaders = false; let got = '';
  const done = send(port, { onResponse: (res) => { gotHeaders = true; res.on('data', (d) => { got += d; }); } });
  await until('headers before any event', () => gotHeaders);
  stream.write('data: 1\n\n');
  await until('first event', () => got === 'data: 1\n\n');
  a.hang = true; // new requests and probes are ignored; the stream's connection stays open
  const r = await done;
  assert.equal(r.error, 'ECONNRESET', 'a cut stream must not look complete');
  assert.equal(currentUrl(), b.url);
});

test('a client that goes away cancels its request at the node', async (t) => {
  let closed = false;
  const [a, b] = await pair(t, (req, res) => { res.on('close', () => { closed = true; }); });
  const { port } = await startProxy(t, [a, b]);
  const req = http.get({ host: '127.0.0.1', port, path: '/poll', agent: false });
  req.on('error', () => {});
  await until('request at the node', () => a.seen.length === 1);
  req.destroy();
  await until('node saw the close', () => closed);
});

const accept = (key) => createHash('sha1').update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest('base64');
function openSocket(port, extra = '') {
  const s = net.connect(port, '127.0.0.1');
  const c = { s, text: '', closed: false };
  s.setEncoding('latin1');
  s.on('data', (d) => { c.text += d; });
  s.on('error', () => {});
  s.on('close', () => { c.closed = true; });
  s.write(`GET /falcon HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nAuthorization: Bearer w\r\n\r\n${extra}`);
  return c;
}

test('WebSocket upgrades are tunnelled both ways and closed when their node is lost', async (t) => {
  const a = await fakeNode(t, 'a'); const b = await fakeNode(t, 'b');
  for (const n of [a, b]) {
    n.onUpgrade = (req, socket, head) => {
      n.auth = req.headers.authorization;
      socket.on('error', () => {});
      socket.write(`HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: ${accept(req.headers['sec-websocket-key'])}\r\n\r\n${n.name}:hello;`);
      if (head.length) socket.write(`echo ${head};`);
      socket.on('data', (d) => socket.write(`echo ${d};`));
    };
    await n.listen();
  }
  const { port, proxy, currentUrl } = await startProxy(t, [a, b]);
  const c = openSocket(port, 'early');
  await until('handshake', () => c.text.includes('echo early;'));
  assert.match(c.text, /^HTTP\/1\.1 101 [\s\S]*Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK\+xOo=[\s\S]*a:hello;/);
  assert.equal(a.auth, 'Bearer w');
  c.s.write('ping');
  await until('echo', () => c.text.includes('echo ping;'));
  assert.equal(proxy.status().nodes[0].connections, 1);

  a.hang = true; // silent but still connected: only the proxy can end this tunnel
  await until('tunnel closed', () => c.closed);
  assert.equal(currentUrl(), b.url);
  const again = openSocket(port);
  await until('reconnected to b', () => again.text.includes('b:hello;'));
  again.s.destroy();
  await until('tunnel released', () => proxy.status().nodes[1].connections === 0);
});

test('a declined upgrade is passed through', async (t) => {
  const a = await fakeNode(t, 'a');
  a.onUpgrade = (req, socket) => socket.end('HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nno\r\n0\r\n\r\n');
  await a.listen();
  const { port } = await startProxy(t, [a]);
  const c = openSocket(port);
  await until('closed', () => c.closed);
  assert.match(c.text, /^HTTP\/1\.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nConnection: close\r\n\r\nno$/);
});

test('an h2c upgrade offer (Java HttpClient) is an ordinary request, body included', async (t) => {
  const [a] = await pair(t);
  const { port } = await startProxy(t, [a]);
  const r = await send(port, { method: 'POST', body: 'job', headers: { connection: 'Upgrade, HTTP2-Settings', upgrade: 'h2c', 'http2-settings': 'AAE' } });
  assert.deepEqual([r.status, r.text], [200, 'a']);
  assert.equal(a.seen[0].body, 'job');
  assert.equal(a.seen[0].headers['http2-settings'], undefined);
});

test('https nodes are verified before anything is sent', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-proxy-tls-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const [keyFile, certFile] = [join(dir, 'k.pem'), join(dir, 'c.pem')];
  try {
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=localhost', '-keyout', keyFile, '-out', certFile], { stdio: 'ignore' });
  } catch { return t.skip('no openssl'); }
  const a = await fakeNode(t, 'a', null, { tls: { key: readFileSync(keyFile), cert: readFileSync(certFile) } });
  await a.listen();
  const { port, proxy } = await startProxy(t, [a]);
  await until('certificate refused', () => /SELF_SIGNED|CERT/.test(proxy.status().nodes[0].lastError ?? ''));
  assert.equal((await send(port, { headers: { authorization: 'Bearer x' } })).status, 503);
  assert.equal(a.seen.length, 0);
});

test('listens on loopback only; status names the node in use and has no request data', async (t) => {
  const [a, b] = await pair(t);
  const { port, proxy } = await startProxy(t, [a, b]);
  for (const l of proxy.status().listen) assert.match(l, /^(127\.0\.0\.1|\[::1\]):\d+$/);
  const s = JSON.parse((await send(port, { path: PROXY_STATUS_PATH })).text);
  assert.equal(s.current, a.url);
  assert.deepEqual(s.nodes.map((n) => [n.url, n.state, n.current]), [[a.url, 'up', true], [b.url, 'up', false]]);
  assert.equal(a.seen.length, 0);
});

test('status is for this machine only, on whichever address it connects to', () => {
  for (const [remoteAddress, localAddress, local] of [
    ['127.0.0.1', '127.0.0.1', true], ['::1', '::1', true], ['::ffff:127.0.0.1', '::ffff:127.0.0.1', true],
    ['192.0.2.1', '192.0.2.1', true], ['::ffff:192.0.2.1', '::ffff:192.0.2.1', true],
    ['192.0.2.9', '192.0.2.1', false], ['2001:db8::9', '2001:db8::1', false], ['::1234', '2001:db8::1', false], [undefined, undefined, false],
  ]) assert.equal(isLocalPeer({ remoteAddress, localAddress }), local, `${remoteAddress} -> ${localAddress}`);
});

test('bound to a non-loopback address, the proxy still answers its own status query', async (t) => {
  const own = Object.values(networkInterfaces()).flat().find((i) => !i.internal && i.family === 'IPv4')?.address;
  if (!own) return t.skip('no non-loopback address');
  const [a] = await pair(t);
  const { port } = await startProxy(t, [a], { host: own });
  const text = await new Promise((resolve, reject) => {
    http.get({ host: own, port, path: PROXY_STATUS_PATH, agent: false }, (res) => { let s = ''; res.on('data', (d) => { s += d; }); res.on('end', () => resolve(s)); }).on('error', reject);
  });
  assert.equal(JSON.parse(text).proxy, 'nano');
  assert.equal(a.seen.length, 0);
});

test('start fails when the port is taken', async (t) => {
  const [a] = await pair(t);
  const proxy = createProxy({ nodes: parseNodeList(a.url), port: a.port, ...FAST });
  await assert.rejects(proxy.start(), { code: 'EADDRINUSE' });
});
