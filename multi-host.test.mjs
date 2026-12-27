// #790: `nano start --node-id --nodes` runs one node of a cluster whose peers run on other hosts.
import { HERMETIC_STATE_HOME as HOME } from './test-support/hermetic-state-home.mjs';
import { afterEach, test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { networkInterfaces } from 'node:os';
import { join } from 'node:path';
import { parseRequest } from './lib/args.mjs';
import { canonicalIp, certHostError, isLoopbackHost, listenError, parseNodeList, readTopology, resolveTopology, tlsFilesError, writeTopology } from './lib/cluster-topology.mjs';
import { readConfigClusterTlsMode } from './lib/process.mjs';
import { checkBindable, checkReplacementAuth, heldBindings, prepareMultiHost, probePeers } from './commands/multi-host.mjs';

const HOSTS = 'http://a.example.com:8080,http://b.example.com:8080,http://c.example.com:8080';
const LOCAL = 'http://127.0.0.1:18080,http://127.0.0.1:18081,http://127.0.0.1:18082';
const SECRET = 'test-only-value';
const TOKEN = 't'.repeat(32);
const ENV = { NANOBPMN_CLUSTER_SECRET: SECRET, NANOBPM_API_TOKEN: TOKEN };
const req = (flags = {}, positional = []) => parseRequest(['start', ...positional], flags);
const FLAGS = { 'node-id': '1', nodes: HOSTS, rf: '3' };
const resolve = (r, stored = null) => resolveTopology({ raw: r.raw, positional: r.positional, raft: r.raft, stored });

afterEach(() => { for (const e of readdirSync(HOME)) rmSync(join(HOME, e), { recursive: true, force: true }); });

test('a node count still means a local cluster', () => {
  for (const r of [req(), req({}, ['3']), req({ nodes: '3', rf: '3', port: '9000' })]) assert.equal(resolve(r), null);
  assert.equal(req({ nodes: '3' }).nodes, 3);
  assert.equal(prepareMultiHost(req({}, ['3']), { env: {} }), null);
});

test('--node-id and --nodes describe one node of a multi-host cluster', () => {
  const t = resolve(req(FLAGS));
  assert.deepEqual([t.nodeId, t.partitions, t.rf, t.raft], [1, 3, 3, true]);
  assert.deepEqual(t.nodes[1], { url: 'http://b.example.com:8080', host: 'b.example.com', port: 8080 });
});

test('incomplete or malformed flags are refused', () => {
  const bad = [
    [{ 'node-id': '1' }, /needs --nodes/],
    [{ nodes: HOSTS }, /needs --node-id/],
    [{ ...FLAGS, 'node-id': '3' }, /--node-id must be a whole number from 0 to 2/],
    [{ ...FLAGS, 'node-id': '1x' }, /--node-id must be/],
    [{ ...FLAGS, rf: '4' }, /--rf must be a whole number from 1 to 3/],
    [{ ...FLAGS, port: '9000' }, /--port 9000 differs/],
    [{ 'node-id': '0', nodes: '3' }, /cannot be combined/],
    [{ listen: '0.0.0.0' }, /--listen needs --node-id/],
  ];
  for (const [flags, re] of bad) assert.throws(() => resolve(req(flags)), re, JSON.stringify(flags));
  assert.throws(() => resolve(req(FLAGS, ['3'])), /cannot be combined/);
});

test('peer lists that cannot work are refused', () => {
  const bad = [
    ['http://a.example.com:8080', /at least 2/],
    ['http://a.example.com:8080,', /empty entry/],
    ['a.example.com:8080,b.example.com:8080', /not a peer URL/],
    ['http://a.example.com/x,http://b.example.com', /no path/],
    ['http://a.example.com,http://A.example.com:80', /used twice/],
    ['http://a.example.com:8080,http://a.example.com:9080', /used twice/],
    ['http://a.example.com:65000,http://b.example.com', /out of range/],
    ['http://0.0.0.0:8080,http://b.example.com', /wildcard/],
    ['http://127.0.0.1:8080,http://b.example.com:8080', /mixes loopback/],
  ];
  for (const [raw, re] of bad) assert.throws(() => parseNodeList(raw), re, raw);
  assert.throws(() => parseNodeList('http://u:hunter2@a.example.com,http://b.example.com'), (e) => /credentials/.test(e.message) && !e.message.includes('hunter2'));
  // A malformed entry is never echoed either: the parser cannot tell where its credentials are.
  const user = 'user:hunter2@';
  for (const entry of [`http://${user}a.example.com:65536`, `http://${user}`, `${user}a.example.com:8080`, `http:/${user}a b:1`, 'http://a.example.com/?token=hunter2', 'http://a.example.com/hunter2']) {
    assert.throws(() => parseNodeList(`http://b.example.com,${entry}`), (e) => /--nodes: entry 1/.test(e.message) && !e.message.includes('hunter2'), entry);
  }
  assert.deepEqual(parseNodeList('http://a.example.com,https://b.example.com').map((n) => n.port), [80, 443]);
});

test('a stored topology comes back with a plain start and accepts matching flags', () => {
  const stored = resolve(req(FLAGS));
  writeTopology(stored);
  assert.deepEqual(readTopology(), stored);
  assert.deepEqual(resolve(req(), readTopology()), stored);
  assert.deepEqual(resolve(req({ ...FLAGS, partitions: '3', port: '8080' }), stored), stored);
});

test('flags that conflict with the stored topology are refused, all of them named', () => {
  const stored = resolve(req(FLAGS));
  const cases = [
    [req({ 'node-id': '2' }), /--node-id: stored 1, given 2/],
    [req({ nodes: HOSTS.replace('c.', 'd.') }), /--nodes: stored/],
    [req({ rf: '1' }), /--rf: stored 3, given 1/],
    [req({ partitions: '6' }), /--partitions: stored 3, given 6/],
    [req({ raft: false }), /--raft: stored true, given false/],
    [req({ port: '9000' }), /--port: stored 8080, given 9000/],
    [req({}, ['3']), /local cluster of 3/],
    [req({ nodes: '3' }), /local cluster of 3/],
    [req({ 'node-id': '0', rf: '2' }), /--node-id[^]*--rf/],
  ];
  for (const [r, re] of cases) assert.throws(() => resolve(r, stored), re);
});

test('a damaged topology file is an error, never "no topology"', () => {
  for (const text of ['{', '{"version":1}', JSON.stringify({ ...resolve(req(FLAGS)), nodeId: 7 })]) {
    writeFileSync(join(HOME, 'cluster-topology.json'), text);
    assert.throws(() => prepareMultiHost(req(), { env: ENV }), /cannot read the stored cluster topology/);
  }
});

test('a missing cluster secret is refused and none is generated', () => {
  const file = join(HOME, 'cluster-secret');
  const local = { 'node-id': '0', nodes: LOCAL };
  assert.throws(() => prepareMultiHost(req(local), { env: {} }), /needs the cluster secret/);
  writeFileSync(file, '\n');
  assert.throws(() => prepareMultiHost(req(local), { env: {} }), /needs the cluster secret/);
  assert.equal(readFileSync(file, 'utf-8'), '\n');
  writeFileSync(file, `${SECRET}\n`);
  const plan = prepareMultiHost(req(local), { env: {} });
  assert.ok(!JSON.stringify(plan).includes(SECRET));
});

test('a loopback listen address is refused when the peers are on other hosts', () => {
  const start = (flags, env = ENV) => prepareMultiHost(req({ ...FLAGS, ...flags }), { env });
  assert.throws(() => start({}), /b\.example\.com.*loopback.*--listen/s);
  assert.throws(() => start({ listen: '127.0.0.1' }), /loopback/);
  assert.throws(() => start({ listen: 'b.example.com' }), /not an IP address/);
  assert.equal(start({ listen: '0.0.0.0' }).listen, '0.0.0.0');
  assert.equal(start({}, { ...ENV, NANOBPM_LISTEN: '0.0.0.0' }).listen, '0.0.0.0');
  assert.throws(() => start({ listen: '0.0.0.0' }, { NANOBPMN_CLUSTER_SECRET: SECRET }), /NANOBPM_API_TOKEN/);
  // Long enough, but not what the server accepts as a bearer token.
  assert.throws(() => start({ listen: '0.0.0.0' }, { ...ENV, NANOBPM_API_TOKEN: `${TOKEN} x` }), /NANOBPM_API_TOKEN is not one the server accepts/);
  // The server refuses a bad token on loopback too.
  assert.throws(() => prepareMultiHost(req({ 'node-id': '1', nodes: LOCAL }), { env: { ...ENV, NANOBPM_API_TOKEN: 'short' } }), /not one the server accepts/);
  assert.throws(() => start({ listen: 'fe80::1%eth0' }), /not an IP address/);
  assert.equal(start({ listen: '0:0:0:0:0:0:0:0' }).listen, '::');
  assert.equal(canonicalIp('0:0:0:0:0:0:0:1'), '::1');
  assert.equal(listenError('localhost', '127.0.0.1'), null);
  assert.ok(['127.0.1.1', '[::1]', '[::ffff:127.0.0.1]', '::ffff:7f00:1', 'LOCALHOST'].every(isLoopbackHost));
  assert.ok(!['a.example.com', '192.0.2.1', '127.example.com'].some(isLoopbackHost));
});

test('a server config file counts as remote authentication only when it has security settings', () => {
  const toml = join(HOME, 'server.toml');
  const start = (text, env = {}, listen = '0.0.0.0') => {
    writeFileSync(toml, text);
    return prepareMultiHost(req({ ...FLAGS, listen }), { env: { NANOBPMN_CLUSTER_SECRET: SECRET, NANOBPM_CONFIG: toml, ...env } });
  };
  const token = { NANOBPM_API_TOKEN: TOKEN };
  const mtls = '# security\n[cluster.mtls]\nmode = "auto"\n';
  assert.throws(() => start(mtls), /NANOBPM_API_TOKEN[^]*no \[security\] settings/);
  assert.equal(start(mtls, token).unverifiedAuth, null);
  const users = join(HOME, 'users.toml');
  writeFileSync(users, 'alice = "x"\n');
  for (const text of ['[security]\nproviders = ["loopback"]\n', `security.basic.file = "${users}"\n`, `security = { basic = { file = "${users}" } }\n`, '[[security.oidc]]\nname = "x"\n', `["security".basic]\nfile = "${users}"\n`]) {
    const plan = start(text);
    assert.equal(plan.warnings.length, 1, text);
    assert.equal(start(text, token).warnings.length, 0);
    const running = (authDigest, pid = process.pid) => ({ multiHost: { authDigest }, nodes: [{ pid }] });
    assert.throws(() => checkReplacementAuth(plan, running(undefined)), /cannot verify[^]*left running/);
    // The running node is proof only for the same settings, and the same kind of token.
    assert.throws(() => checkReplacementAuth(plan, running(start(text, token).unverifiedAuth.digest)), /cannot verify/);
    assert.throws(() => checkReplacementAuth(plan, running(start(`${text}# edited\n`).unverifiedAuth.digest)), /cannot verify/);
    checkReplacementAuth(plan, running(plan.unverifiedAuth.digest));
    checkReplacementAuth(plan, running(undefined, 0)); // nothing runs, so nothing is lost
    checkReplacementAuth(plan, null);
  }
  // A referenced authentication file is part of the proof: changed means unproven, missing is refused.
  const basic = `[security.basic]\nfile = "${users}"\n`;
  const before = start(basic);
  writeFileSync(users, 'bob = "y"\n');
  assert.notEqual(start(basic).unverifiedAuth.digest, before.unverifiedAuth.digest);
  rmSync(users);
  assert.throws(() => start(basic), /cannot read the authentication file/);
  // A malformed token is refused unless a static-tokens file replaces it; the table alone does not.
  assert.throws(() => start('[security]\nproviders = ["basic"]\n', { NANOBPM_API_TOKEN: 'short' }), /not one the server accepts/);
  const short = { NANOBPM_API_TOKEN: 'short' };
  for (const text of ['[security.static-tokens]\n', '[security.static-tokens]\nenabled = true\n', '[security.static-tokens]\nfile = ""\n', '[security]\nstatic-tokens = {}\n']) {
    assert.throws(() => start(text, short), /not one the server accepts/, text);
  }
  writeFileSync(users, 'x');
  for (const text of [`[security.static-tokens]\nfile = "${users}"\n`, `[security]\nstatic-tokens = { file = '''${users}''' }\n`]) {
    assert.equal(start(text, short).warnings.length, 1, text);
  }
});

test('a multi-line authentication file path names the file the server reads', () => {
  const toml = join(HOME, 'server.toml');
  const users = join(HOME, 'users.toml');
  writeFileSync(users, 'alice = "x"\n');
  const files = (value) => {
    writeFileSync(toml, `[security.basic]\nfile = ${value}\n[cluster.mtls]\nmode = "auto"\n`);
    const { securityFiles, mode } = readConfigClusterTlsMode({ env: { NANOBPM_CONFIG: toml } });
    assert.equal(mode, 'auto', value);
    return securityFiles;
  };
  const start = () => prepareMultiHost(req({ ...FLAGS, listen: '0.0.0.0' }), { env: { ...ENV, NANOBPM_CONFIG: toml } });
  for (const value of [`"""${users}"""`, `'''${users}'''`, `"""\n${users}"""`, `'''\r\n${users}'''`, `"""\\\n  ${users}\\  \r\n\n  """`]) {
    assert.deepEqual(files(value), [users], value);
    const { digest } = start().unverifiedAuth;
    writeFileSync(users, `edited ${value}`); // the real file is part of the proof
    assert.notEqual(start().unverifiedAuth.digest, digest, value);
  }
  assert.deepEqual(files(`"""${users}\\u0041"""""`), [`${users}A""`]);
  // The server does not trim: a newline before the closing delimiter is part of the name.
  assert.deepEqual(files(`"""${users}\n"""`), [`${users}\n`]);
  assert.throws(start, /cannot read the authentication file/);
  files(`'''${users}.missing'''`);
  assert.throws(start, (e) => e.message.includes(`${users}.missing`));
});

test('the listen address and TLS mode are stored, and flags or env still change them', () => {
  const first = prepareMultiHost(req({ ...FLAGS, listen: '0.0.0.0', 'cluster-tls': 'off' }), { env: ENV });
  writeTopology(first.topology);
  const again = prepareMultiHost(req(), { env: ENV });
  assert.deepEqual([again.listen, again.clusterTls.mode], ['0.0.0.0', 'off']);
  assert.equal(prepareMultiHost(req({ 'cluster-tls': 'auto' }), { env: ENV }).clusterTls.mode, 'auto');
  assert.equal(prepareMultiHost(req(), { env: { ...ENV, NANOBPMN_CLUSTER_TLS: 'auto' } }).clusterTls.mode, 'auto');
});

test('existing engine data is refused, points to the engine issue, and stays untouched', () => {
  const file = join(HOME, 'data', 'node-0', 'journal.jsonl');
  mkdirSync(join(HOME, 'data', 'node-0'), { recursive: true });
  const local = req({ 'node-id': '1', nodes: LOCAL });
  prepareMultiHost(local, { env: ENV }); // an empty directory holds nothing to lose
  writeFileSync(file, 'x');
  assert.throws(() => prepareMultiHost(local, { env: ENV }), /nano-bpm\/issues\/4337/);
  assert.equal(readFileSync(file, 'utf-8'), 'x');
  assert.throws(() => prepareMultiHost(req({ 'node-id': '1', nodes: LOCAL, 'in-memory': true }), { env: ENV }), /--in-memory/);
});

const openssl = spawnSync('openssl', ['version']).status === 0;
test('files mode needs only this node\'s certificate, and it must name the node\'s host', { skip: !openssl && 'no openssl' }, () => {
  const tls = join(HOME, 'cluster-tls');
  const nodeDir = join(tls, 'nodes', 'node-1');
  mkdirSync(nodeDir, { recursive: true });
  mkdirSync(join(tls, 'ca'));
  const issue = (san) => execFileSync('openssl', ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-subj', '/CN=b.example.com',
    '-addext', `subjectAltName=${san}`, '-keyout', join(nodeDir, 'node-1-key.pem'), '-out', join(nodeDir, 'node-1.pem')], { stdio: 'ignore' });
  issue('DNS:b.example.com,IP:192.0.2.7');
  const goodCert = readFileSync(join(nodeDir, 'node-1.pem'));
  // An unrelated CA bundle is refused: peers that trust it could not verify this node.
  issue('DNS:b.example.com,IP:192.0.2.7');
  writeFileSync(join(tls, 'ca', 'ca.pem'), readFileSync(join(nodeDir, 'node-1.pem')));
  const goodKeyAfter = readFileSync(join(nodeDir, 'node-1-key.pem'));
  writeFileSync(join(nodeDir, 'node-1.pem'), goodCert);
  writeFileSync(join(nodeDir, 'node-1-key.pem'), goodKeyAfter); // key no longer matters: the chain fails first
  assert.throws(() => prepareMultiHost(req({ ...FLAGS, listen: '0.0.0.0' }), { env: ENV }), /not issued by the CA bundle/);
  // A bundle holding several CAs is fine as long as one issued the certificate.
  writeFileSync(join(tls, 'ca', 'ca.pem'), Buffer.concat([readFileSync(join(tls, 'ca', 'ca.pem')), goodCert]));
  issue('DNS:b.example.com,IP:192.0.2.7');
  writeFileSync(join(tls, 'ca', 'ca.pem'), Buffer.concat([goodCert, readFileSync(join(nodeDir, 'node-1.pem'))]));
  const start = () => prepareMultiHost(req({ ...FLAGS, listen: '0.0.0.0' }), { env: ENV });
  const plan = start();
  assert.equal(plan.clusterTls.mode, 'files');
  assert.equal(plan.nodesEnv, HOSTS.replaceAll('http:', 'https:'));
  assert.equal(certHostError(join(nodeDir, 'node-1.pem'), '192.0.2.7'), null);
  // Exported paths: every one of the three files must be usable, not only the certificate.
  const files = { cert: join(nodeDir, 'node-1.pem'), key: join(nodeDir, 'node-1-key.pem'), ca: join(tls, 'ca', 'ca.pem') };
  const withFiles = (patch, env = {}) => {
    const f = { ...files, ...patch };
    return prepareMultiHost(req({ ...FLAGS, listen: '0.0.0.0' }), { env: { ...ENV, NANOBPMN_CLUSTER_TLS_CERT: f.cert, NANOBPMN_CLUSTER_TLS_KEY: f.key, NANOBPMN_CLUSTER_TLS_CA: f.ca, ...env } });
  };
  assert.equal(withFiles({}).clusterTls.source, 'env-files');
  const missing = join(HOME, 'missing.pem');
  const junk = join(HOME, 'junk.pem');
  writeFileSync(junk, 'junk');
  for (const path of [missing, junk]) {
    assert.throws(() => withFiles({ cert: path }), /cannot read the certificate/);
    assert.throws(() => withFiles({ key: path }), /cannot read the private key/);
    assert.throws(() => withFiles({ ca: path }), /cannot read the CA certificate/);
  }
  const toml = join(HOME, 'server.toml');
  assert.throws(() => withFiles({}, { NANOBPM_CONFIG: toml }), /cannot read the server config/);
  writeFileSync(toml, `[cluster.mtls]\nmode = "files"\ncert = "${files.cert}"\n`);
  assert.throws(() => withFiles({}, { NANOBPM_CONFIG: toml }), /needs a private key/);
  assert.match(tlsFilesError(files, Date.now() + 90 * 86_400_000), /expired or not yet valid/);
  const oldKey = join(HOME, 'old-key.pem');
  writeFileSync(oldKey, readFileSync(files.key), { mode: 0o600 });
  issue('DNS:b.example.com');
  writeFileSync(files.ca, readFileSync(files.cert));
  assert.throws(() => withFiles({ key: oldKey }), /does not belong to the certificate/);
  issue('DNS:other.example.com');
  writeFileSync(files.ca, readFileSync(files.cert)); // the subject still names b.example.com, which peers ignore
  assert.throws(start, /not valid for "b\.example\.com"[^]*tls issue --node node-1 --san b\.example\.com/);
});

test('both the client port and the internal port must be bindable', async () => {
  const srv = createServer().unref(); // a failed assertion must not keep the test process alive
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const { port } = srv.address();
  const free = createServer();
  await new Promise((r) => free.listen(0, '127.0.0.1', r));
  const other = free.address().port;
  await new Promise((r) => free.close(r));
  await assert.rejects(checkBindable({ listen: '127.0.0.1', port, clusterPort: other }), /client port \d+ on 127.0.0.1: it is already in use/);
  await assert.rejects(checkBindable({ listen: '127.0.0.1', port: other, clusterPort: port }), /internal cluster port.*already in use/);
  await assert.rejects(checkBindable({ listen: '192.0.2.1', port: other, clusterPort: other + 1 }), /does not belong to this host/);
  // The server also needs 127.0.0.1 when it listens on any other single address.
  if (process.platform === 'linux') await assert.rejects(checkBindable({ listen: '127.0.0.2', port, clusterPort: other }), /client port \d+ on 127.0.0.1: it is already in use/);
  if (Object.values(networkInterfaces()).flat().some((a) => a.address === '::1')) {
    await assert.rejects(checkBindable({ listen: '::1', port, clusterPort: other }), /client port \d+ on 127.0.0.1: it is already in use/);
  }
  await new Promise((r) => srv.close(r));
});

test('ports the running node gives back do not count as taken, but those of others do', { skip: process.platform !== 'linux' && 'needs 127.0.0.2 and Linux bind rules' }, async () => {
  const listenOn = async (host, port = 0) => { const s = createServer().unref(); await new Promise((r, no) => { s.once('error', no); s.listen(port, host, r); }); return s; };
  const close = (s) => new Promise((r) => s.close(r));
  const own = await listenOn('127.0.0.1');
  const { port } = own.address();
  const state = (listen, pid = process.pid) => ({ ...(listen ? { multiHost: { listen } } : {}), nodes: [{ pid, port, clusterPort: null }] });
  const check = (listen, st, p = port) => checkBindable({ listen, port: p, clusterPort: null }, heldBindings(st));
  try {
    for (const listen of ['127.0.0.1', '0.0.0.0', '127.0.0.2']) await check(listen, state('127.0.0.1'));
    await check('127.0.0.1', state(null)); // a local cluster: its listen address is unknown
    await check('127.0.0.1', state('0.0.0.0'));
    await assert.rejects(check('192.0.2.1', state('0.0.0.0')), /does not belong to this host/);
    await assert.rejects(check('127.0.0.1', state('127.0.0.1', 0)), /already in use/); // that node is gone
    const other = await listenOn('127.0.0.2', port);
    await assert.rejects(check('127.0.0.2', state('127.0.0.1')), /on 127.0.0.2: it is already in use/);
    // 127.0.0.2 is on no interface, yet it blocks a wildcard; an unrelated ::1 does not.
    for (const listen of ['0.0.0.0', '::']) await assert.rejects(check(listen, state('127.0.0.1')), /already in use/, listen);
    await assert.rejects(check('0.0.0.0', { ...state(null), listen: '127.0.0.1' }), /already in use/);
    await close(other);
    const mapped = await listenOn('::ffff:127.0.0.3', port).catch(() => null);
    if (mapped) { await assert.rejects(check('0.0.0.0', state('127.0.0.1')), /already in use/); await close(mapped); }
    const v6 = await listenOn('::1', port).catch(() => null);
    if (v6) {
      await check('0.0.0.0', state('127.0.0.1'));
      await assert.rejects(check('::', state('127.0.0.1')), /already in use/);
      await close(v6);
    }
  } finally { await close(own); }
  // Our node holds one address and somebody else 127.0.0.1: a wildcard would not fit after a stop.
  const foreign = await listenOn('127.0.0.1');
  const mine = { multiHost: { listen: '127.0.0.2' }, nodes: [{ pid: process.pid, port: 1, clusterPort: foreign.address().port }] };
  await assert.rejects(checkBindable({ listen: '0.0.0.0', port: foreign.address().port, clusterPort: null }, heldBindings(mine)), /already in use/);
  await close(foreign);
});

// The real start/restart/status/stop/clean code against a stub server that logs its environment.
const STUB = `#!${process.execPath}
const http = require('node:http');
const e = process.env;
if (process.argv.includes('--version')) { console.log('stub 0.0.0'); process.exit(0); }
require('node:fs').writeFileSync(e.NANOBPMN_DATA_DIR + '/env.json', JSON.stringify({ id: e.NANOBPMN_NODE_ID, nodes: e.NANOBPMN_NODES, partitions: e.NANOBPMN_PARTITIONS, rf: e.NANOBPMN_RF, raft: e.NANOBPMN_RAFT, listen: e.NANOBPM_LISTEN, port: e.PORT, starts: 1 }));
const topo = JSON.stringify({ brokers: [], nano: { engine: 'nanobpmn' } });
http.createServer((q, r) => { r.statusCode = q.url === '/v2/topology' ? 200 : 404; r.end(topo); }).listen(Number(e.PORT), '127.0.0.1');
process.on('SIGTERM', () => process.exit(0));
`;
const DRIVER = "const { commands } = await import(process.argv[1]); await commands.nano.handler(JSON.parse(process.argv[2]), JSON.parse(process.argv[3]));";

test('start, restart, status, pause, logs, stop and clean act on the local node only', { skip: process.platform === 'win32' && 'POSIX signals', timeout: 90_000 }, async () => {
  const bin = join(HOME, 'stub-server.cjs');
  writeFileSync(bin, STUB);
  chmodSync(bin, 0o755);
  // Below the ephemeral range, so no outgoing connection of a parallel test can take the ports.
  let base;
  do base = 20000 + Math.floor(Math.random() * 10000);
  while (await checkBindable({ listen: '127.0.0.1', port: base + 1, clusterPort: base + 1001 }).then(() => false, () => true));
  const nodes = [0, 1, 2].map((i) => `http://127.0.0.1:${base + i}`).join(',');
  const nano = (args, flags = {}, env = { NANOBPMN_CLUSTER_SECRET: SECRET }) => {
    const clean = { ...process.env, NANOBPMN_BINARY: bin };
    for (const k of ['NANOBPM_LISTEN', 'NANOBPM_CONFIG', 'NANOBPMN_CLUSTER_TLS']) delete clean[k];
    Object.assign(clean, env);
    if (!env.NANOBPMN_CLUSTER_SECRET) delete clean.NANOBPMN_CLUSTER_SECRET;
    const r = spawnSync(process.execPath, ['--input-type=module', '-e', DRIVER, new URL('./c8ctl-plugin.js', import.meta.url).href, JSON.stringify(args), JSON.stringify(flags)], { env: clean, encoding: 'utf-8', timeout: 60_000 });
    const out = r.stdout + r.stderr;
    assert.ok(!out.includes(SECRET), 'the secret is never printed');
    return { code: r.status, out };
  };
  const state = () => JSON.parse(readFileSync(join(HOME, 'cluster.json'), 'utf-8'));
  const seen = () => JSON.parse(readFileSync(join(HOME, 'data', 'node-1', 'env.json'), 'utf-8'));
  const want = { id: '1', nodes, partitions: '6', rf: '3', raft: '1', listen: '127.0.0.1', port: String(base + 1), starts: 1 };
  try {
    let r = nano(['start'], { 'node-id': '1', nodes, rf: '3', partitions: '6', binary: bin });
    assert.equal(r.code, 0, r.out); // ready although no peer is up
    assert.deepEqual(state().nodes.map((n) => n.id), [1]);
    assert.deepEqual(seen(), want);
    assert.deepEqual(readdirSync(join(HOME, 'data')), ['node-1']);

    r = nano(['status']);
    assert.match(r.out, /runs node 1 of 3/);
    assert.match(r.out, new RegExp(`^  0 +unreachable +unreachable +http://127.0.0.1:${base}$`, 'm'));
    assert.match(r.out, /cluster TLS: auto/);

    // A refused restart leaves the running node alone.
    const { pid } = state().nodes[0];
    r = nano(['restart'], { rf: '1', binary: bin });
    assert.equal(r.code, 1);
    assert.match(r.out, /--rf: stored 3, given 1/);
    r = nano(['restart'], { binary: bin }, {});
    assert.equal(r.code, 1);
    assert.match(r.out, /needs the cluster secret/);
    // The same for `start --force`, and for what is only found out by binding or reading files.
    const [plain, broken] = ['not-executable', 'wrong-format'].map((f) => join(HOME, f));
    writeFileSync(plain, STUB);
    writeFileSync(broken, '\x7fELF broken');
    chmodSync(broken, 0o755);
    const toml = (name, text) => { writeFileSync(`${name}.toml`, text); return `${name}.toml`; };
    const refused = [
      [{ listen: '192.0.2.1' }, /does not belong to this host/, { NANOBPM_API_TOKEN: TOKEN }],
      [{ console: 'nope' }, /invalid console profile/],
      [{ binary: join(HOME, 'no-such-binary') }, /Binary not found/],
      [{ binary: HOME }, /cannot run the server binary.*EACCES/],
      [{ binary: plain }, /cannot run the server binary.*EACCES/],
      [{ binary: broken }, /cannot run the server binary/],
      [{ listen: '0.0.0.0' }, /NANOBPM_API_TOKEN/, { NANOBPM_CONFIG: toml(plain, '[cluster.mtls]\nmode = "auto"\n') }],
      [{ listen: '0.0.0.0' }, /cannot verify that the \[security\] settings/, { NANOBPM_CONFIG: toml(broken, '[security]\nproviders = ["loopback"]\n'), NANOBPM_API_TOKEN: TOKEN }],
      [{}, /NANOBPM_API_TOKEN is not one the server accepts/, { NANOBPM_CONFIG: toml(join(HOME, 'empty-table'), '[security.static-tokens]\n'), NANOBPM_API_TOKEN: 'short' }],
      [{ 'cluster-tls': 'files' }, /cannot read the certificate/, Object.fromEntries(['CERT', 'KEY', 'CA'].map((k) => [`NANOBPMN_CLUSTER_TLS_${k}`, join(HOME, 'missing.pem')]))],
    ];
    for (const [flags, re, env] of refused) {
      for (const [args, extra] of [[['restart'], {}], [['start'], { force: true }]]) {
        r = nano(args, { binary: bin, ...flags, ...extra }, { NANOBPMN_CLUSTER_SECRET: SECRET, ...env });
        assert.equal(r.code, 1, r.out);
        assert.match(r.out, re);
        assert.doesNotMatch(r.out, /Stopping/);
      }
    }
    assert.equal(state().nodes[0].pid, pid);
    process.kill(pid, 0);

    assert.equal(nano(['pause']).code, 0);
    assert.equal(state().nodes[0].paused, true);
    assert.equal(nano(['resume', '1']).code, 0);
    assert.equal(nano(['pause', '0']).code, 1);
    assert.equal(nano(['logs', '1']).code, 0);

    r = nano(['restart'], { binary: bin });
    assert.equal(r.code, 0, r.out);
    assert.notEqual(state().nodes[0].pid, pid);
    assert.deepEqual(seen(), want);

    assert.equal(nano(['stop']).code, 0);
    assert.match(nano(['status']).out, /Node 1 of a multi-host cluster is set up[^]*Peers on other hosts/);
    r = nano(['start', '3'], { binary: bin });
    assert.equal(r.code, 1);
    assert.match(r.out, /local cluster of 3/);
    r = nano(['start'], { binary: bin });
    assert.equal(r.code, 0, r.out);
    assert.deepEqual(seen(), want);

    assert.equal(nano(['clean']).code, 1); // refused while running
    nano(['stop']);
    nano(['clean']);
    assert.ok(!existsSync(join(HOME, 'data')) && readTopology().nodeId === 1);
    nano(['clean'], { topology: true });
    assert.equal(readTopology(), null);
    assert.ok(!existsSync(join(HOME, 'cluster-secret')), 'no secret was generated');
  } finally {
    nano(['stop']);
  }
});

test('peers are probed directly: up, asking for a token, and down', async () => {
  const { createServer: http } = await import('node:http');
  const up = http((q, r) => { r.statusCode = 401; r.end(); });
  await new Promise((r) => up.listen(0, '127.0.0.1', r));
  const { port } = up.address();
  const nodes = [{ url: 'http://a.invalid:80', host: 'a.invalid', port: 80 }, { url: `http://127.0.0.1:${port}`, host: '127.0.0.1', port }, { url: 'http://127.0.0.1:1', host: '127.0.0.1', port: 1 }];
  const peers = await probePeers({ nodeId: 0, nodes });
  up.closeAllConnections();
  await new Promise((r) => up.close(r));
  assert.deepEqual(peers.map((p) => [p.id, p.client]), [[1, 'reachable'], [2, 'unreachable']]);
});

test('a node certificate chains to the CA bundle through intermediates in its own file', { skip: !openssl && 'no openssl' }, () => {
  const d = join(HOME, 'chain');
  mkdirSync(d);
  const f = (n) => join(d, n);
  const run = (...a) => execFileSync('openssl', a, { stdio: 'ignore' });
  const ext = f('ext.cnf');
  writeFileSync(ext, 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n');
  run('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-subj', '/CN=root', '-keyout', f('root.key'), '-out', f('root.pem'));
  run('req', '-new', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-subj', '/CN=inter', '-keyout', f('inter.key'), '-out', f('inter.csr'));
  run('x509', '-req', '-in', f('inter.csr'), '-CA', f('root.pem'), '-CAkey', f('root.key'), '-CAcreateserial', '-extfile', ext, '-days', '30', '-out', f('inter.pem'));
  run('req', '-new', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-subj', '/CN=leaf', '-keyout', f('leaf.key'), '-out', f('leaf.csr'));
  run('x509', '-req', '-in', f('leaf.csr'), '-CA', f('inter.pem'), '-CAkey', f('inter.key'), '-CAcreateserial', '-days', '30', '-out', f('leaf.pem'));
  writeFileSync(f('chain.pem'), Buffer.concat([readFileSync(f('leaf.pem')), readFileSync(f('inter.pem'))]));
  assert.equal(tlsFilesError({ cert: f('chain.pem'), key: f('leaf.key'), ca: f('root.pem') }), null);
  assert.match(tlsFilesError({ cert: f('leaf.pem'), key: f('leaf.key'), ca: f('root.pem') }), /not issued by the CA bundle/);
});

test('a certificate chain is followed through every intermediate and every cross-signed path', { skip: !openssl && 'no openssl' }, () => {
  const d = join(HOME, 'long-chain');
  mkdirSync(d);
  const f = (n) => join(d, n);
  const run = (...a) => execFileSync('openssl', a, { stdio: 'ignore' });
  writeFileSync(f('ext.cnf'), 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n');
  const keyed = (name, ...out) => run('req', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-subj', `/CN=${name}`, '-keyout', f(`${name}.key`), ...out);
  const root = (name) => keyed(name, '-x509', '-out', f(`${name}.pem`));
  const sign = (name, issuer, out = name) => run('x509', '-req', '-in', f(`${name}.csr`), '-CA', f(`${issuer}.pem`), '-CAkey', f(`${issuer}.key`), '-CAcreateserial', '-extfile', f('ext.cnf'), '-days', '30', '-out', f(`${out}.pem`));
  root('root');
  root('other');
  let issuer = 'root';
  for (const name of ['i4', 'i3', 'i2', 'i1', 'leaf']) {
    keyed(name, '-new', '-out', f(`${name}.csr`));
    sign(name, issuer);
    issuer = name;
  }
  const check = (ca, ...names) => {
    writeFileSync(f('chain.pem'), Buffer.concat(['leaf', ...names].map((n) => readFileSync(f(`${n}.pem`)))));
    return tlsFilesError({ cert: f('chain.pem'), key: f('leaf.key'), ca: f(`${ca}.pem`) });
  };
  assert.equal(check('i2', 'i1'), null);
  assert.equal(check('i3', 'i1', 'i2'), null, 'two intermediates');
  assert.equal(check('root', 'i1', 'i2', 'i3', 'i4'), null, 'four intermediates');
  assert.equal(check('root', 'i4', 'i2', 'i3', 'i1'), null, 'in any order');
  assert.match(check('root', 'i1', 'i2', 'i4'), /not issued by the CA bundle/, 'a missing link');
  assert.match(check('other', 'i1', 'i2', 'i3', 'i4'), /not issued by the CA bundle/, 'an unrelated root');
  // i1 again, same name and key, issued by the other root: both paths must be tried.
  sign('i1', 'other', 'i1-cross');
  assert.equal(check('i3', 'i1-cross', 'i1', 'i2'), null, 'the cross-signed twin first');
  assert.equal(check('other', 'i1', 'i1-cross', 'i2'), null, 'the cross-signed twin last');
});
