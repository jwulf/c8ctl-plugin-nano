// #790 end to end: three state homes stand in for three hosts and form one RF=3 cluster with the
// REAL server. Runs when a server binary is available (NANO_E2E_BINARY, or the installed platform
// package); the "Multi-host cluster" CI job sets NANO_E2E_REQUIRED=1 so it cannot skip there.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { platformForHost } from './lib/platforms.mjs';

function findServer() {
  if (process.env.NANO_E2E_BINARY) return process.env.NANO_E2E_BINARY;
  const host = platformForHost();
  const bin = host && fileURLToPath(new URL(`./node_modules/${host.pkg}/${host.bin}`, import.meta.url));
  return bin && existsSync(bin) ? bin : null;
}

const server = findServer();
const skip = process.platform === 'win32' ? 'POSIX only' : server ? false : 'no nanobpmn server binary';
if (process.env.NANO_E2E_REQUIRED) test('a server binary is available', () => assert.ok(server, 'NANO_E2E_REQUIRED is set, but no server binary was found'));

const DRIVER = "const { commands } = await import(process.argv[1]); await commands.nano.handler(JSON.parse(process.argv[2]), JSON.parse(process.argv[3]));";
const PLUGIN = new URL('./c8ctl-plugin.js', import.meta.url).href;

/** Run `nano <args>` against one state home. Nothing but the given env configures the cluster. */
function nano(home, args, flags = {}, env = {}) {
  const base = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^NANOBPMN?_/.test(k)));
  return new Promise((resolve) => {
    execFile(process.execPath, ['--input-type=module', '-e', DRIVER, PLUGIN, JSON.stringify(args), JSON.stringify({ binary: server, console: 'off', ...flags })],
      { env: { ...base, C8CTL_NANO_HOME: home, ...env }, timeout: 90_000 },
      (err, stdout, stderr) => resolve({ code: err ? err.code ?? 1 : 0, out: stdout + stderr }));
  });
}

const bindable = (port) => new Promise((r) => { const s = createServer(); s.once('error', () => r(false)); s.listen(port, '127.0.0.1', () => s.close(() => r(true))); });
async function freePorts(n) {
  const ports = [];
  while (ports.length < n) {
    const p = 20000 + Math.floor(Math.random() * 10000);
    if (ports.some((q) => Math.abs(q - p) % 1000 === 0)) continue;
    if (await bindable(p) && await bindable(p + 1000)) ports.push(p);
  }
  return ports;
}

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" targetNamespace="t" id="d">
  <bpmn:process id="multihost" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="work"/>
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="mh-work"/></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="e"/>
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>`;

async function api(port, path, body) {
  const init = body instanceof FormData ? { body } : { body: JSON.stringify(body), headers: { 'content-type': 'application/json' } };
  const res = await fetch(`http://127.0.0.1:${port}/v2${path}`, { method: 'POST', signal: AbortSignal.timeout(10_000), ...init });
  const text = await res.text();
  if (!res.ok) throw new Error(`${path} on ${port}: HTTP ${res.status} ${text.slice(0, 300)}`);
  return text ? JSON.parse(text) : {};
}

/** Retry while leaders are elected; fails with the last error. */
async function eventually(what, fn, ms = 60_000) {
  const end = Date.now() + ms;
  for (;;) {
    try { return await fn(); } catch (err) {
      if (Date.now() > end) throw new Error(`${what}: ${err.message}`);
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}

const create = (port) => eventually('create an instance', async () => String((await api(port, '/process-instances', { processDefinitionId: 'multihost', variables: {} })).processInstanceKey));

/** Complete jobs through `port` until every instance in `keys` has had its job done. */
async function completeAll(port, keys) {
  const left = new Set(keys);
  await eventually(`complete ${keys.length} instance(s) via ${port}`, async () => {
    const { jobs = [] } = await api(port, '/jobs/activation', { type: 'mh-work', timeout: 5000, maxJobsToActivate: 20, worker: 'e2e', requestTimeout: 1000 });
    for (const j of jobs) {
      await api(port, `/jobs/${j.jobKey}/completion`, { variables: {} });
      left.delete(String(j.processInstanceKey));
    }
    if (left.size) throw new Error(`${left.size} instance(s) still open`);
  });
}

for (const mode of ['auto', 'files']) {
  test(`three state homes form one RF=3 cluster that survives losing a node (TLS ${mode})`, { skip, timeout: 420_000 }, async () => {
    const homes = [0, 1, 2].map((i) => mkdtempSync(join(tmpdir(), `nano-mh${i}-`)));
    try {
      const ports = await freePorts(3);
      const nodes = ports.map((p) => `http://127.0.0.1:${p}`).join(',');
      const secret = randomBytes(32).toString('hex');
      const run = async (i, args, flags) => {
        const r = await nano(homes[i], args, flags);
        assert.ok(!r.out.includes(secret), 'the secret is never printed');
        return r;
      };
      // The operator puts the same secret file on every host.
      for (const h of homes) writeFileSync(join(h, 'cluster-secret'), `${secret}\n`, { mode: 0o600 });
      if (mode === 'files') {
        // CA and certificates are made on one host; each other host gets the CA certificate and its own node's files.
        for (const [args, flags] of [[['tls', 'init'], {}], ...[0, 1, 2].map((i) => [['tls', 'issue'], { node: `node-${i}`, san: '127.0.0.1' }])]) {
          const r = await run(0, args, flags);
          assert.equal(r.code, 0, r.out);
        }
        for (const i of [1, 2]) {
          for (const f of ['ca/ca.pem', `nodes/node-${i}`]) cpSync(join(homes[0], 'cluster-tls', f), join(homes[i], 'cluster-tls', f), { recursive: true });
        }
      }

      for (const i of [0, 1, 2]) {
        const r = await run(i, ['start'], { 'node-id': String(i), nodes, rf: '3' });
        assert.equal(r.code, 0, r.out);
        assert.match(r.out, new RegExp(`Cluster TLS: ${mode}`));
      }

      await eventually('deploy', () => {
        const form = new FormData();
        form.append('resources', new Blob([BPMN], { type: 'application/xml' }), 'multihost.bpmn');
        return api(ports[0], '/deployments', form);
      });
      // Several instances, so that every partition holds one while a node is down.
      const before = [];
      for (let i = 0; i < 6; i++) before.push(await create(ports[i % 3]));

      let r = await run(0, ['status']);
      assert.equal((r.out.match(/reachable +reachable +http/g) ?? []).length, 2, r.out);

      const dataDir = join(homes[1], 'data', 'node-1');
      assert.ok(existsSync(dataDir));
      assert.equal((await run(1, ['stop'])).code, 0);
      r = await run(0, ['status']);
      assert.match(r.out, new RegExp(`^  1 +unreachable +unreachable +http://127.0.0.1:${ports[1]}$`, 'm'));
      assert.match(r.out, new RegExp(`^  2 +reachable +reachable +http://127.0.0.1:${ports[2]}$`, 'm'));

      // Work goes on without node 1: instances from before the loss and new ones both complete.
      const during = [];
      for (let i = 0; i < 6; i++) during.push(await create(ports[i % 2 ? 2 : 0]));
      await completeAll(ports[0], [...before, ...during]);

      // A plain start brings the same node back, and it serves cluster work again.
      r = await run(1, ['start']);
      assert.equal(r.code, 0, r.out);
      const state = JSON.parse(readFileSync(join(homes[1], 'cluster.json'), 'utf-8'));
      assert.deepEqual([state.nodes.length, state.nodes[0].id, state.nodes[0].port, state.nodes[0].dataDir, state.rf, state.partitions], [1, 1, ports[1], dataDir, 3, 3]);
      const after = [];
      for (let i = 0; i < 3; i++) after.push(await create(ports[1]));
      await completeAll(ports[1], after);

      // With another node gone, a majority exists only if node 1 really rejoined.
      assert.equal((await run(2, ['stop'])).code, 0);
      const last = [];
      for (let i = 0; i < 3; i++) last.push(await create(ports[1]));
      await completeAll(ports[1], last);
    } finally {
      for (const h of homes) await nano(h, ['stop']);
      for (const h of homes) rmSync(h, { recursive: true, force: true });
    }
  });
}
