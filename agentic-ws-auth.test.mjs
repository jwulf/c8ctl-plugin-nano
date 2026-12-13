// Issue #365: the agentic WebSocket legs (discovery probe + real channel
// connect) must carry the engine auth (profile Basic / OAuth) from the SAME
// resolver as the REST path, same-origin gated. A real stub server 401s a WS
// upgrade without `Authorization` and completes it (101) with the header.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import {
  writeConfig,
  probeAgenticChannel,
  discoverAgenticHubs,
  resolveAgenticTarget,
  resolveAgenticWsAuthHeaders,
  createAgenticAuthAliasRegistry,
} from './c8ctl-plugin.js';
import { createAuthedWebsocketTransport } from './agentic-endpoint.mjs';

globalThis.c8ctl ??= { getLogger: () => ({ info() {}, warn() {}, error() {}, debug() {} }) };

const BASIC = `Basic ${Buffer.from('demo:secret').toString('base64')}`;
const PROJECTS = { Workforce: { appUi: { enabled: true, port: 3999, path: '/', label: 'Workforce' } } };

// Stub "authed engine": REST + WS upgrade both require the Basic header.
async function startStub() {
  const seen = [];
  const sockets = new Set();
  const server = http.createServer((req, res) => {
    if (req.headers.authorization !== BASIC) { res.statusCode = 401; res.end(); return; }
    if (req.url.startsWith('/console/api/projects')) {
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(PROJECTS));
      return;
    }
    res.statusCode = 426; res.end();
  });
  server.on('upgrade', (req, sock) => {
    sockets.add(sock);
    sock.on('close', () => sockets.delete(sock));
    seen.push({ url: req.url, authorization: req.headers.authorization });
    if (req.headers.authorization !== BASIC) {
      sock.end('HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n');
      return;
    }
    const accept = createHash('sha1')
      .update(`${req.headers['sec-websocket-key']}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest('base64');
    sock.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  return {
    port,
    origin: `http://127.0.0.1:${port}`,
    seen,
    close: () => new Promise((r) => { for (const s of sockets) s.destroy(); server.close(r); }),
  };
}

const camundaFor = (origin) => ({
  getConfig: () => ({ restAddress: `${origin}/v2` }),
  getAuthHeaders: async () => ({ Authorization: BASIC }),
});

async function withHome(env, cfg, fn) {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-wsauth-'));
  const keys = ['C8CTL_NANO_HOME', 'NANO_AGENTIC', 'NANO_AGENTIC_URL', 'NANO_AGENTIC_TOKEN', 'NANO_AGENTIC_SECRET',
    'NANO_BASE_URL', 'NANO_REST_URL', 'NANO_REST_TOKEN', 'NANOBPM_API_TOKEN'];
  const saved = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  for (const k of keys) delete process.env[k];
  process.env.C8CTL_NANO_HOME = HOME;
  Object.assign(process.env, env);
  try {
    if (cfg) writeConfig(cfg);
    return await fn();
  } finally {
    for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    rmSync(HOME, { recursive: true, force: true });
  }
}

test('#365 probeAgenticChannel: 401 without Authorization, opens with the header', async () => {
  const stub = await startStub();
  try {
    const pathPrefix = '/console/app-view/Workforce';
    assert.equal(await probeAgenticChannel(stub.port, { pathPrefix, timeoutMs: 3000 }), false);
    assert.equal(await probeAgenticChannel(stub.port, { pathPrefix, timeoutMs: 3000, headers: { Authorization: BASIC } }), true);
  } finally { await stub.close(); }
});

test('#365 discovery carries the profile auth on the tunnel probe (same resolver as REST)', async () => {
  const stub = await startStub();
  try {
    await withHome({}, null, async () => {
      const hubs = await discoverAgenticHubs(stub.origin, { camunda: camundaFor(stub.origin), probeTimeoutMs: 3000 });
      assert.equal(hubs.length, 1);
      assert.equal(hubs[0].via, 'tunnel');
      assert.ok(stub.seen.some((s) => s.authorization === BASIC && s.url.startsWith('/console/app-view/Workforce/agentic')));
    });
  } finally { await stub.close(); }
});

test('#365 a 401 tunnel upgrade is reported as an auth rejection, not "not discoverable"', async () => {
  const stub = await startStub();
  try {
    await withHome({}, { nanoUrl: stub.origin }, async () => {
      // Projects read succeeds (auth injected), but the WS legs get no creds.
      const res = await resolveAgenticTarget({
        authHeaders: { Authorization: BASIC },
        wsProbe: async () => false,
        probeTimeoutMs: 3000,
        fetchImpl: (u, init = {}) => globalThis.fetch(u, u.includes('/agentic') ? { ...init, headers: {} } : init),
      });
      assert.equal(res.status, 'advisory');
      assert.equal(res.authRejected, 401);
      assert.match(res.message, /HTTP 401/);
      assert.doesNotMatch(res.message, /not discoverable/);
    });
  } finally { await stub.close(); }
});

test('#365 same-origin gate: no credentials to a foreign WS host', async () => {
  await withHome({}, null, async () => {
    const camunda = camundaFor('http://engine.example:8080');
    assert.deepEqual(await resolveAgenticWsAuthHeaders('ws://engine.example:8080/console/app-view/W/agentic', { camunda }),
      { Authorization: BASIC });
    assert.deepEqual(await resolveAgenticWsAuthHeaders('wss://engine.example:8080/x', { camunda }), undefined, 'scheme differs');
    assert.equal(await resolveAgenticWsAuthHeaders('ws://evil.example:8080/agentic', { camunda }), undefined);
    assert.equal(await resolveAgenticWsAuthHeaders('ws://engine.example:3000/agentic', { camunda }), undefined, 'other port');
  });
});

test('#365 remote profile does not trust the localhost default for credential forwarding', async () => {
  await withHome({}, null, async () => {
    const camunda = camundaFor('http://engine.example:8080');
    const env = { NANO_REST_TOKEN: 'secret' };
    assert.equal(await resolveAgenticWsAuthHeaders('ws://localhost:8080/agentic', { camunda, env }), undefined);
    assert.equal(await resolveAgenticWsAuthHeaders('ws://127.0.0.1:8080/agentic', { camunda, env }), undefined);
  });
});

function connectOnce(factory, url) {
  return new Promise((resolve) => {
    let t;
    const done = (v) => { try { t?.close(); } catch {} resolve(v); };
    t = factory(url, {
      onOpen: () => done('open'),
      onFrame: () => {},
      onError: () => {},
      onClose: () => done('closed'),
    });
  });
}

test('#365 channel connect transport sends the auth header, re-resolved on every (re)connect', async () => {
  const stub = await startStub();
  try {
    await withHome({}, null, async () => {
      const camunda = camundaFor(stub.origin);
      let calls = 0;
      const getHeaders = (u) => { calls++; return resolveAgenticWsAuthHeaders(u, { camunda }); };
      const url = `ws://127.0.0.1:${stub.port}/console/app-view/Workforce/agentic?token=x`;
      const authed = createAuthedWebsocketTransport(getHeaders);
      assert.equal(await connectOnce(authed, url), 'open');
      assert.equal(await connectOnce(authed, url), 'open');
      assert.equal(calls, 2, 'headers resolved per connect (OAuth refresh)');
      const bare = createAuthedWebsocketTransport(() => undefined);
      assert.equal(await connectOnce(bare, url), 'closed');
      // Foreign host through the gate: no creds are attached.
      const foreign = await resolveAgenticWsAuthHeaders(`ws://localhost:${stub.port}/agentic`, { camunda });
      assert.equal(foreign, undefined);
    });
  } finally { await stub.close(); }
});

test('#365 close() before headers resolve fires onClose once (local) and never opens a socket', async () => {
  let constructed = 0;
  class FakeWS { constructor() { constructed++; } addEventListener() {} close() {} }
  let release;
  const pending = new Promise((r) => { release = r; });
  const factory = createAuthedWebsocketTransport(() => pending, { WebSocketImpl: FakeWS });
  const closes = [];
  const t = factory('ws://127.0.0.1:1/agentic', {
    onOpen: () => {}, onFrame: () => {}, onError: () => {},
    onClose: (ev) => closes.push(ev),
  });
  t.close(1000, 'bye');
  t.close(1000, 'again');
  release({ authorization: 'Bearer x' });
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(closes, [{ code: 1000, reason: 'bye', local: true }]);
  assert.equal(constructed, 0);
});

test('#365 hostname engine: tunnel config keeps an authUrl so the IP-routed channel still gets creds', async () => {
  const stub = await startStub();
  try {
    const host = `localhost:${stub.port}`;
    await withHome({}, { nanoUrl: `http://${host}` }, async () => {
      const camunda = camundaFor(`http://${host}`);
      const res = await resolveAgenticTarget({
        camunda,
        probeTimeoutMs: 3000,
        lookupImpl: async () => [{ address: '127.0.0.1', family: 4 }],
      });
      assert.equal(res.status, 'connect');
      assert.match(res.config.url, /127\.0\.0\.1/);
      assert.equal(res.config.authUrl, `http://${host}/console/app-view/Workforce`);
      // Without the alias the IP origin fails the gate; with it, creds flow.
      assert.equal(await resolveAgenticWsAuthHeaders(`ws://127.0.0.1:${stub.port}/console/app-view/Workforce/agentic`, { camunda }), undefined);
      assert.deepEqual(await resolveAgenticWsAuthHeaders(`ws://127.0.0.1:${stub.port}/console/app-view/Workforce/agentic`,
        { camunda, authUrl: res.config.authUrl, routedUrl: res.config.url }), { Authorization: BASIC });
      // The alias can only relabel the host: a different port is not trusted.
      assert.equal(await resolveAgenticWsAuthHeaders('ws://127.0.0.1:1/agentic', { camunda, authUrl: res.config.authUrl, routedUrl: res.config.url }), undefined);
      assert.equal(await resolveAgenticWsAuthHeaders(`ws://127.0.0.2:${stub.port}/agentic`, { camunda, authUrl: res.config.authUrl, routedUrl: res.config.url }), undefined, 'other host');
    });
  } finally { await stub.close(); }
});

test('#365 background rediscovery cannot strip a live client alias: reconnect still sends Authorization', async () => {
  const stub = await startStub();
  try {
    const host = `localhost:${stub.port}`;
    await withHome({}, { nanoUrl: `http://${host}` }, async () => {
      const camunda = camundaFor(`http://${host}`);
      const res = await resolveAgenticTarget({ camunda, probeTimeoutMs: 3000, lookupImpl: async () => [{ address: '127.0.0.1', family: 4 }] });
      assert.equal(res.status, 'connect');
      const aliases = createAgenticAuthAliasRegistry();
      aliases.record(res.config);
      const transport = createAuthedWebsocketTransport((u) => resolveAgenticWsAuthHeaders(u, { camunda, ...(aliases.lookup(u) || {}) }));
      const url = res.config.url.replace(/^http/, 'ws') + '/agentic?token=x';
      assert.equal(await connectOnce(transport, url), 'open');
      // Background rediscovery while live: a miss/no-alias config and a moved hub.
      aliases.record({ url: res.config.url });
      aliases.record(null);
      aliases.record({ url: `http://127.0.0.2:${stub.port}/x`, authUrl: `http://${host}/x` });
      assert.equal(await connectOnce(transport, url), 'open', 'reconnect after rediscovery still authed (no 401 loop)');
    });
  } finally { await stub.close(); }
});

test('#365 a stalled auth-header lookup cannot block discovery past probeTimeoutMs', async () => {
  const stub = await startStub();
  try {
    await withHome({}, null, async () => {
      const camunda = {
        getConfig: () => ({ restAddress: `${stub.origin}/v2` }),
        getAuthHeaders: async () => ({ Authorization: BASIC }),
      };
      let calls = 0;
      const stalling = { ...camunda, getAuthHeaders: () => { calls += 1; return new Promise(() => {}); } };
      const t0 = Date.now();
      const hubs = await discoverAgenticHubs(stub.origin, { camunda: stalling, probeTimeoutMs: 300, wsProbe: async () => false, fetchImpl: async () => ({ ok: true, json: async () => PROJECTS, status: 200 }) });
      assert.ok(calls >= 1, 'header lookup was attempted');
      assert.ok(Date.now() - t0 < 5000);
      assert.deepEqual(hubs, []);
    });
  } finally { await stub.close(); }
});

test('#463 bearer (OAuth) profile: the WS handshake carries the refreshed token on every (re)connect', async () => {
  await withHome({}, null, async () => {
    let n = 0;
    const camunda = {
      getConfig: () => ({ restAddress: 'http://engine.example:8080/v2' }),
      getAuthHeaders: async () => ({ Authorization: `Bearer tok-${++n}` }),
    };
    const u = 'ws://engine.example:8080/console/app-view/W/agentic?token=x';
    assert.deepEqual(await resolveAgenticWsAuthHeaders(u, { camunda }), { Authorization: 'Bearer tok-1' });
    assert.deepEqual(await resolveAgenticWsAuthHeaders(u, { camunda }), { Authorization: 'Bearer tok-2' }, 'reconnect uses the refreshed token');
    assert.equal(await resolveAgenticWsAuthHeaders('ws://other.example:8080/agentic', { camunda }), undefined, 'never cross-origin');
    assert.equal(n, 2, 'the profile token is not even fetched for a foreign origin');
  });
});

test('#463 NANOBPM_API_TOKEN is the bearer when the profile supplies no Authorization, same-origin only', async () => {
  await withHome({}, null, async () => {
    const camunda = { getConfig: () => ({ restAddress: 'http://engine.example:8080/v2' }), getAuthHeaders: async () => ({}) };
    const env = { NANOBPM_API_TOKEN: 'api-tok' };
    assert.deepEqual(await resolveAgenticWsAuthHeaders('ws://engine.example:8080/agentic', { camunda, env }),
      { Authorization: 'Bearer api-tok' });
    assert.equal(await resolveAgenticWsAuthHeaders('ws://evil.example:8080/agentic', { camunda, env }), undefined);
    // A profile credential wins over the API token.
    assert.deepEqual(await resolveAgenticWsAuthHeaders('ws://engine.example:8080/agentic', { camunda: camundaFor('http://engine.example:8080'), env }),
      { Authorization: BASIC });
  });
});

test('#463 API token outranks the implicit same-origin channel secret; channel secret is last resort', async () => {
  const origin = 'http://engine.example:8080';
  const camunda = { getConfig: () => ({ restAddress: `${origin}/v2` }) };
  const ws = `ws://engine.example:8080/console/app-view/W/agentic`;
  await withHome({}, { nanoUrl: origin }, async () => {
    const both = { NANO_AGENTIC_SECRET: 'chan', NANOBPM_API_TOKEN: 'api', NANO_BASE_URL: origin };
    assert.deepEqual(await resolveAgenticWsAuthHeaders(ws, { camunda, env: both }), { Authorization: 'Bearer api' });
    const chanOnly = { NANO_AGENTIC_SECRET: 'chan', NANO_BASE_URL: origin };
    assert.deepEqual(await resolveAgenticWsAuthHeaders(ws, { camunda, env: chanOnly }), { Authorization: 'Bearer chan' });
    const explicit = { NANO_REST_TOKEN: 'rest', NANOBPM_API_TOKEN: 'api', NANO_BASE_URL: origin };
    assert.deepEqual(await resolveAgenticWsAuthHeaders(ws, { camunda, env: explicit }), { Authorization: 'Bearer rest' });
    const profile = { ...camundaFor(origin) };
    assert.deepEqual(await resolveAgenticWsAuthHeaders(ws, { camunda: profile, env: both }), { Authorization: BASIC });
  });
});

test('#463 automatic discovery sends NANOBPM_API_TOKEN on the projects fetch', async () => {
  const seen = [];
  const fetchImpl = async (u, init = {}) => {
    const h = new Headers(init.headers || {});
    seen.push({ u: String(u), auth: h.get('authorization') });
    if (h.get('authorization') !== 'Bearer api') return new Response('', { status: 401 });
    return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
  };
  await withHome({ NANOBPMN_X: '1', NANOBPM_API_TOKEN: 'api' }, null, async () => {
    await discoverAgenticHubs('http://127.0.0.1:1', { fetchImpl, probeTimeoutMs: 200, fetchTimeoutMs: 1000 });
  });
  const p = seen.find((s) => s.u.includes('/console/api/projects'));
  assert.ok(p, 'projects fetched');
  assert.equal(p.auth, 'Bearer api');
});

test('#463 NANOBPM_API_TOKEN is NOT sent to an override origin foreign to the profile', async () => {
  const camunda = { getConfig: () => ({ restAddress: 'https://engine.example/v2' }) };
  const other = 'https://other.example';
  const ws = 'wss://other.example/console/app-view/W/agentic';
  await withHome({}, { nanoUrl: other }, async () => {
    const env = { NANOBPM_API_TOKEN: 'api', NANO_REST_URL: other };
    const h = await resolveAgenticWsAuthHeaders(ws, { camunda, env });
    assert.ok(!h || !JSON.stringify(h).includes('api'), `leaked: ${JSON.stringify(h)}`);
    // same-origin still gets it
    const same = await resolveAgenticWsAuthHeaders('wss://engine.example/console/app-view/W/agentic',
      { camunda, env: { NANOBPM_API_TOKEN: 'api', NANO_REST_URL: 'https://engine.example' } });
    assert.deepEqual(same, { Authorization: 'Bearer api' });
  });
});
