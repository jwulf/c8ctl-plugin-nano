// Issue #749: network-level isolation of agent jobs from the host engine.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { join, dirname } from 'node:path';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { agentEngineEnv, hostEnginePorts, withEngineGuardNodeOptions, ENGINE_GUARD_PRELOAD } from './engine-isolation.mjs';
import { parseEngineGuard, isLocalAddress, canonicalHost } from './engine-guard-policy.mjs';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');

test('policy parsing and local address detection', () => {
  assert.equal(parseEngineGuard(''), null);
  assert.equal(parseEngineGuard('nope'), null);
  assert.deepEqual(parseEngineGuard('{"ports":[8080,"x"]}'), { ports: [8080] });
  for (const h of ['localhost', '127.0.0.1', '127.1.2.3', '::1', '[::1]', '0.0.0.0', '::', '::ffff:127.0.0.1', 'a.localhost']) assert.ok(isLocalAddress(h), h);
  assert.ok(isLocalAddress('192.0.2.5', new Set(['192.0.2.5'])));
  assert.ok(!isLocalAddress('example.com'));
  assert.ok(!isLocalAddress('192.0.2.5'));
  // Every IPv6 spelling of a local address is local (canonicalized), incl. mapped/compat hex forms.
  for (const h of ['::ffff:7f00:1', '::FFFF:7F00:0001', '0:0:0:0:0:ffff:127.0.0.1', '0:0:0:0:0:0:0:1', '0::1', '::7f00:1', '::ffff:0:0']) assert.ok(isLocalAddress(h), h);
  // Interface addresses compare canonically on both sides.
  assert.ok(isLocalAddress('::ffff:c000:205', new Set(['192.0.2.5'])));
  assert.ok(isLocalAddress('::ffff:192.0.2.5', new Set(['192.0.2.5'])));
  assert.ok(isLocalAddress('2001:db8::1', new Set(['2001:DB8:0:0:0:0:0:1'])));
  assert.ok(!isLocalAddress('::ffff:c000:206', new Set(['192.0.2.5'])));
  assert.equal(canonicalHost('::ffff:7f00:1'), '127.0.0.1');
});

test('ports: default, worker engine vars, extra, disposable exempt', () => {
  assert.deepEqual(hostEnginePorts(undefined, {}), [8080]);
  assert.deepEqual(hostEnginePorts({ blockPorts: [9000] }, { CAMUNDA_BASE_URL: 'http://localhost:8088/v2', NANO_AGENT_ENGINE_BLOCK_PORTS: '26500' }), [8080, 8088, 9000, 26500]);
  assert.deepEqual(hostEnginePorts(undefined, {}, 'http://localhost:8080'), []);
  // A REMOTE disposable engine on the same port does not unblock the local engine.
  assert.deepEqual(hostEnginePorts(undefined, {}, 'http://engine.example.com:8080'), [8080]);
  // The disposable engine addressed by this host's hostname / an interface address is local too.
  const locals = new Set(['localhost', 'myhost', '10.1.2.3']);
  assert.deepEqual(hostEnginePorts(undefined, {}, 'http://myhost:8080', [], locals), []);
  assert.deepEqual(hostEnginePorts(undefined, {}, 'http://10.1.2.3:8080', [], locals), []);
  assert.deepEqual(hostEnginePorts(undefined, {}, 'http://10.9.9.9:8080', [], locals), [8080]);
  assert.deepEqual(JSON.parse(agentEngineEnv({ url: 'http://engine.example.com:8080' }, {}).NANO_ENGINE_GUARD), { ports: [8080] });
  // The worker's profile-resolved polling engine is guarded too.
  assert.deepEqual(hostEnginePorts(undefined, {}, undefined, ['http://localhost:9123/v2']), [8080, 9123]);
  assert.deepEqual(JSON.parse(agentEngineEnv(undefined, {}, { engineUrls: ['http://localhost:9123'] }).NANO_ENGINE_GUARD), { ports: [8080, 9123] });
  assert.deepEqual(JSON.parse(agentEngineEnv(undefined, {}).NANO_ENGINE_GUARD), { ports: [8080] });
  assert.equal(agentEngineEnv('host', {}).NANO_ENGINE_GUARD, undefined);
});

test('NODE_OPTIONS gains the preload once, only with a policy', () => {
  assert.equal(withEngineGuardNodeOptions({ NODE_OPTIONS: '-x' }).NODE_OPTIONS, '-x');
  const e = withEngineGuardNodeOptions({ NANO_ENGINE_GUARD: '{"ports":[1]}', NODE_OPTIONS: '--dns-result-order=ipv4first' });
  withEngineGuardNodeOptions(e);
  assert.equal(e.NODE_OPTIONS, `--dns-result-order=ipv4first --import=${ENGINE_GUARD_PRELOAD}`);
});

function listen() {
  return new Promise((resolve) => {
    const hits = [];
    const srv = createServer((req, res) => { hits.push(req.url); res.setHeader('content-type', 'application/json'); res.end('{}'); });
    srv.listen(0, '127.0.0.1', () => resolve({ srv, hits, port: srv.address().port }));
  });
}

function run(cmd, args, env) {
  return new Promise((resolve) => {
    const p = spawn(cmd, args, { env, cwd: ROOT });
    let out = '';
    p.stdout.on('data', (d) => { out += d; });
    p.stderr.on('data', (d) => { out += d; });
    p.on('close', (code) => resolve({ code, out }));
  });
}

function jobEnv(port, extra = {}) {
  const base = { ...process.env };
  delete base.NODE_OPTIONS;
  const patch = agentEngineEnv(undefined, { CAMUNDA_BASE_URL: `http://localhost:${port}` });
  return withEngineGuardNodeOptions({ ...base, ...patch, C8CTL_DATA_DIR: mkdtempSync(join(tmpdir(), 'c8d-')), ...extra });
}

const probe = (port) => `fetch('http://localhost:${port}/v2/topology').then(()=>console.log('REACHED'),(e)=>{console.log('BLOCKED',e.cause?.code??e.code);process.exitCode=3})`;

test('a job process cannot reach the host engine by explicit URL', async () => {
  const { srv, hits, port } = await listen();
  try {
    const r = await run(process.execPath, ['-e', probe(port)], jobEnv(port));
    assert.match(r.out, /BLOCKED ECONNREFUSED/);
    const r2 = await run(process.execPath, ['-e', probe(port).replace('localhost', '127.0.0.1')], jobEnv(port));
    assert.match(r2.out, /BLOCKED/);
    assert.equal(hits.length, 0);
    // Opt-out: a job meant to reach the host engine blanks the policy.
    const r3 = await run(process.execPath, ['-e', probe(port)], jobEnv(port, { NANO_ENGINE_GUARD: '', NODE_OPTIONS: '' }));
    assert.match(r3.out, /REACHED/);
  } finally { srv.close(); }
});

test('e2e: a real c8ctl call from a job cannot reach the host engine', async () => {
  const { srv, hits, port } = await listen();
  try {
    const c8ctl = join(ROOT, 'node_modules', '.bin', 'c8ctl');
    const r = await run(c8ctl, ['get', 'topology', `--baseUrl=http://localhost:${port}`], jobEnv(port));
    assert.notEqual(r.code, 0, r.out);
    assert.equal(hits.length, 0, r.out);
    // Control: the same call without the guard does reach the server.
    const ctl = { ...process.env, CAMUNDA_BASE_URL: `http://localhost:${port}`, C8CTL_DATA_DIR: mkdtempSync(join(tmpdir(), 'c8d-')) };
    delete ctl.NODE_OPTIONS;
    await run(c8ctl, ['get', 'topology', `--baseUrl=http://localhost:${port}`], ctl);
    assert.ok(hits.length > 0, 'control call reached the fake engine');
  } finally { srv.close(); }
});

test('hostname connections on a guarded port are forwarded intact (no ERR_MISSING_ARGS)', async () => {
  // Custom lookup: a loopback answer is refused by the guard; a remote answer (TEST-NET) must be
  // forwarded to the real connect with options + callback intact, so it reaches the network layer.
  const code = (addr) => `const net=require('node:net');let looked=0;const lookup=(h,o,cb)=>{looked++;return o&&o.all?cb(null,[{address:'${addr}',family:4}]):cb(null,'${addr}',4);};
    const s=net.connect({host:'engine.example.com',port:8080,lookup},()=>{});s.setTimeout(300,()=>{console.log('TIMEOUT',looked);s.destroy();});s.on('error',e=>console.log('ERR',/nano:/.test(e.message)?'GUARD':e.code,looked));`;
  const env = { ...process.env, NODE_OPTIONS: `--import=${ENGINE_GUARD_PRELOAD}`, NANO_ENGINE_GUARD: JSON.stringify({ ports: [8080] }) };
  const local = await run(process.execPath, ['-e', code('127.0.0.1')], env);
  assert.match(local.out, /ERR GUARD 1/, local.out);
  const remote = await run(process.execPath, ['-e', code('192.0.2.1')], env);
  assert.doesNotMatch(remote.out, /ERR_MISSING_ARGS|GUARD/, remote.out);
  assert.match(remote.out, /(TIMEOUT|ERR \S+) 1/, remote.out);
});
