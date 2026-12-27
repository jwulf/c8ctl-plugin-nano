// Issue #791: the failover proxy against a REAL three-node, RF=3 cluster, both started with their real
// commands (`nano start 3 --rf 3 --raft`, `nano proxy`). A Falcon worker streams jobs through the proxy
// while instances are created; the node in use is killed (SIGKILL). The same worker must receive work
// again from another node, and no create or complete may reach the cluster twice.
//
// "Twice" is measured on the wire: a byte tap sits between the proxy and each node and every create and
// complete carries its own marker. The test sends each with one plain fetch and never repeats it.
//
// Needs a nanobpmn binary and an SDK with openJobStream, like falcon-live.integration.test.mjs; it SKIPS
// (with the reason) without them. NANO_LIVE_TEST=off skips it explicitly.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { resolveBinary } from '../lib/config.mjs';
import { isPortBindable } from '../lib/process.mjs';
import { PROXY_STATUS_PATH } from './proxy-core.mjs';

const ENTRY = new URL('../c8ctl-plugin.js', import.meta.url).href;
const RUN = `const { commands } = await import(${JSON.stringify(ENTRY)}); await commands.nano.handler(...JSON.parse(process.argv[1]));`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(what, fn, ms = 60_000) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`);
    await sleep(100);
  }
}

/** Three adjacent client ports whose internal cluster ports (+1000) are free too. */
async function freeBasePort() {
  for (let i = 0; i < 50; i++) {
    const base = 20_000 + Math.floor(Math.random() * 25_000);
    const ports = [0, 1, 2].flatMap((n) => [base + n, base + n + 1000]);
    if ((await Promise.all(ports.map((p) => isPortBindable(p)))).every(Boolean)) return base;
  }
  throw new Error('no free ports');
}
const freePort = () => new Promise((resolve) => {
  const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); });
});

/** Records every byte the proxy sends to a node. */
async function tap(target) {
  const t = { sent: [], sockets: new Set() };
  t.server = net.createServer((c) => {
    const rec = { text: '' };
    t.sent.push(rec);
    const up = net.connect(target, '127.0.0.1');
    for (const [s, o] of [[c, up], [up, c]]) { t.sockets.add(s); s.on('error', () => {}); s.on('close', () => { t.sockets.delete(s); o.destroy(); }); }
    c.on('data', (d) => { rec.text += d.toString('latin1'); });
    c.pipe(up); up.pipe(c);
  });
  await new Promise((r) => t.server.listen(0, '127.0.0.1', r));
  t.url = `http://127.0.0.1:${t.server.address().port}`;
  t.stop = () => { t.server.close(); for (const s of t.sockets) s.destroy(); };
  t.count = (marker) => t.sent.reduce((n, r) => n + r.text.split(`"${marker}"`).length - 1, 0);
  return t;
}

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="proxyLive" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
    <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="proxy-live" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>`;

test('RF=3: killing the node in use moves a streaming worker to another node, with no duplicate command', { timeout: 180_000 }, async (t) => {
  if (/^(off|0|false)$/i.test(process.env.NANO_LIVE_TEST ?? '')) return t.skip('NANO_LIVE_TEST=off');
  let binary;
  try { binary = resolveBinary({}).path; } catch (err) { return t.skip(`no nanobpmn binary (${String(err?.message ?? err).split('\n')[0]})`); }
  const sdk = await import('@camunda8/orchestration-cluster-api').catch(() => null);
  if (!sdk?.createCamundaClient) return t.skip('no @camunda8/orchestration-cluster-api');

  const home = mkdtempSync(join(tmpdir(), 'nano-proxy-live-'));
  const env = { ...process.env, C8CTL_NANO_HOME: home, NANOBPMN_BINARY: binary };
  for (const k of ['NANOBPMN_INTERNAL_ADDR', 'NANOBPMN_NODES', 'NANOBPM_LISTEN', 'NODE_TEST_CONTEXT']) delete env[k];
  const nano = (args, flags) => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', RUN, JSON.stringify([args, flags])], { env, stdio: ['ignore', 'pipe', 'pipe'] });
    child.log = '';
    for (const s of [child.stdout, child.stderr]) s.on('data', (d) => { child.log += d; });
    child.done = new Promise((r) => child.on('close', r));
    return child;
  };
  const taps = [];
  let nodes = [];
  let proxy;
  t.after(async () => {
    proxy?.kill('SIGKILL');
    for (const n of nodes) { try { process.kill(n.pid, 'SIGKILL'); } catch { /* gone */ } }
    for (const x of taps) x.stop();
    await sleep(200);
    rmSync(home, { recursive: true, force: true, maxRetries: 5 });
  });

  const base = await freeBasePort();
  const start = nano(['start', '3'], { rf: '3', partitions: '3', raft: true, port: String(base) });
  const code = await start.done;
  try { nodes = JSON.parse(readFileSync(join(home, 'cluster.json'), 'utf8')).nodes; } catch { /* reported below */ }
  assert.equal(code, 0, start.log);
  assert.equal(nodes.length, 3, start.log);
  for (const n of nodes) taps.push(await tap(n.port));

  const port = await freePort();
  const address = `http://127.0.0.1:${port}`;
  proxy = nano(['proxy'], { nodes: taps.map((x) => x.url).join(','), port: String(port) });
  const status = () => fetch(`${address}${PROXY_STATUS_PATH}`).then((r) => r.json(), () => null);
  await until('the proxy', async () => proxy.exitCode !== null ? assert.fail(proxy.log) : (await status())?.current, 15_000);

  // Every client from here on only knows the proxy's address.
  const camunda = sdk.createCamundaClient({ config: { CAMUNDA_REST_ADDRESS: address, CAMUNDA_AUTH_STRATEGY: 'NONE' } });
  if (typeof camunda.openJobStream !== 'function') return t.skip('the SDK has no openJobStream');
  await until('deployment', async () => {
    const form = new FormData();
    form.append('resources', new Blob([BPMN]), 'p.bpmn');
    return (await fetch(`${address}/v2/deployments`, { method: 'POST', body: form })).ok;
  });
  const stream = await camunda.openJobStream({ connectTimeoutMs: 10_000 });
  t.after(() => stream.close());
  assert.equal(stream.transport, 'falcon', stream.unavailableReason);

  const markers = [];
  const post = async (path, marker, body) => {
    markers.push(marker);
    try { return (await fetch(`${address}/v2${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) })).status; } catch { return 0; }
  };
  let processed = 0;
  const history = {}; // create marker -> status of each complete, for the failure message
  let killedAt = Infinity;
  let deliveredAfterKill = 0;
  let sends = 0;
  const sub = stream.subscribe({
    type: 'proxy-live', timeout: 5000, credits: 4,
    onJob: async (job) => {
      if (Date.now() > killedAt) deliveredAfterKill++;
      const m = `complete-${++sends}`;
      const s = await post(`/jobs/${job.jobKey}/completion`, m, { variables: { done: m } });
      (history[job.variables.marker] ??= []).push(s);
      if (s >= 200 && s < 300) processed++;
      sub.grant(1);
    },
  });

  const outcomes = {};
  const accepted = [];
  let creating = true;
  let createN = 0;
  const creator = (async () => {
    while (creating) {
      const m = `create-${++createN}`;
      const s = await post('/process-instances', m, { processDefinitionId: 'proxyLive', variables: { marker: m } });
      outcomes[s] = (outcomes[s] ?? 0) + 1;
      if (s === 200) accepted.push(m);
      await sleep(20);
    }
  })();
  await until('jobs before the kill', () => processed >= 20);

  const before = (await status()).current;
  const i = taps.findIndex((x) => x.url === before);
  killedAt = Date.now();
  process.kill(nodes[i].pid, 'SIGKILL');
  taps[i].stop();
  const after = await until('another node', async () => { const s = await status(); return s?.current && s.current !== before && s; }, 10_000);
  t.diagnostic(`failed over in ${Date.now() - killedAt} ms`);

  // The same subscription on the same stream object, never restarted.
  await until('jobs streamed after the kill', () => deliveredAfterKill >= 20);
  t.diagnostic(`20 jobs streamed ${Date.now() - killedAt} ms after the kill`);
  creating = false;
  await creator;
  // A complete that was cut off (502) may have been applied: its job then never comes back, and the read
  // model of the killed node is gone, so nobody can tell. Any other instance must have been completed.
  const settled = (m) => history[m]?.some((c) => (c >= 200 && c < 300) || c === 502);
  const deadline = Date.now() + 60_000;
  while (!accepted.every(settled) && Date.now() < deadline) await sleep(100);
  assert.deepEqual(accepted.filter((m) => !settled(m)).map((m) => [m, history[m]]), [], 'every accepted instance is worked');
  assert.equal(after.failovers, 1);
  assert.ok(taps.some((x, n) => n !== i && x.count(accepted.at(-1)) === 1), 'later creates went to another node');
  const total = (m) => taps.reduce((n, x) => n + x.count(m), 0);
  assert.deepEqual(markers.filter((m) => total(m) > 1), [], 'a command was sent to the cluster twice');
  for (const m of accepted) assert.equal(total(m), 1); // the tap does see them
  t.diagnostic(`${createN} creates by status: ${JSON.stringify(outcomes)}; ${sends} completes`);

  proxy.kill('SIGTERM');
  assert.equal(await proxy.done, 0, proxy.log);
});
