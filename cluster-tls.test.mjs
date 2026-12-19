// #426: `nano tls init|issue`, `--cluster-tls auto|files|off` start wiring and
// the `nano status` cluster TLS line.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, statSync, existsSync, readFileSync, rmSync, symlinkSync, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve, dirname } from 'node:path';
import { spawnSync } from 'node:child_process';
import {
  readConfigClusterTlsMode, clusterTlsConfigConflict, effectiveClusterTlsPaths,
  resolveClusterTls, applyEnvPatch, buildClusterTlsArgs, clusterTlsPaths, clusterTlsNodeName,
  parseClusterTlsMode, readCertExpiry, formatCertExpiry, clusterTlsStatusLines, tlsCommand,
  buildNodeEnv, CLUSTER_TLS_ENV, CLUSTER_TLS_CERT_ENV, CLUSTER_TLS_KEY_ENV, CLUSTER_TLS_CA_ENV,
} from './c8ctl-plugin.js';

const tmp = () => mkdtempSync(join(tmpdir(), 'nano-tls-'));
const hasOpenssl = spawnSync('openssl', ['version']).status === 0;

/** Lay down plugin TLS files for nodes 0..n-1 (content irrelevant to resolve). */
function seedFiles(dir, n) {
  const ca = clusterTlsPaths(dir);
  mkdirSync(ca.caDir, { recursive: true });
  writeFileSync(ca.ca, 'ca');
  for (let i = 0; i < n; i++) {
    const p = clusterTlsPaths(dir, clusterTlsNodeName(i));
    mkdirSync(p.nodeDir, { recursive: true });
    writeFileSync(p.cert, 'c');
    writeFileSync(p.key, 'k');
  }
}

test('parseClusterTlsMode accepts auto|files|off and rejects others', () => {
  assert.equal(parseClusterTlsMode(undefined), undefined);
  assert.equal(parseClusterTlsMode('OFF'), 'off');
  assert.equal(parseClusterTlsMode('files'), 'files');
  assert.throws(() => parseClusterTlsMode('on'), /auto\|files\|off/);
});

test('single node: no cluster channel, nothing set', () => {
  const r = resolveClusterTls({ flag: 'files', nodeCount: 1, env: {}, dir: tmp() });
  assert.equal(r.mode, null);
  assert.equal(r.error, null);
  assert.deepEqual(r.nodeEnv(0), {});
});

test('multi-node default is auto and sets nothing beyond the secret', () => {
  const r = resolveClusterTls({ nodeCount: 3, env: {}, dir: tmp() });
  assert.equal(r.mode, 'auto');
  assert.equal(r.source, 'default');
  assert.equal(r.scheme, 'http');
  assert.deepEqual(r.nodeEnv(1), {});
});

test('--cluster-tls off sets NANOBPMN_CLUSTER_TLS=off and strips file vars', () => {
  const r = resolveClusterTls({ flag: 'off', nodeCount: 2, env: {}, dir: tmp() });
  assert.equal(r.mode, 'off');
  const env = applyEnvPatch({ [CLUSTER_TLS_CERT_ENV]: '/x', [CLUSTER_TLS_KEY_ENV]: '/y', [CLUSTER_TLS_CA_ENV]: '/z' }, r.nodeEnv(0));
  assert.deepEqual(env, { [CLUSTER_TLS_ENV]: 'off' });
});

test('--cluster-tls auto overrides certificates found in the tls dir', () => {
  const dir = tmp();
  seedFiles(dir, 2);
  const r = resolveClusterTls({ flag: 'auto', nodeCount: 2, env: {}, dir });
  assert.equal(r.mode, 'auto');
  assert.equal(r.nodeEnv(0)[CLUSTER_TLS_ENV], 'auto');
  assert.equal(r.scheme, 'http');
});

test('files from `nano tls issue` for every node select files mode with per-node paths', () => {
  const dir = tmp();
  seedFiles(dir, 3);
  const r = resolveClusterTls({ nodeCount: 3, env: {}, dir });
  assert.equal(r.mode, 'files');
  assert.equal(r.source, 'tls-dir');
  assert.equal(r.scheme, 'https');
  const e1 = r.nodeEnv(1);
  assert.equal(e1[CLUSTER_TLS_ENV], 'files');
  assert.equal(e1[CLUSTER_TLS_CERT_ENV], join(dir, 'nodes', 'node-1', 'node-1.pem'));
  assert.equal(e1[CLUSTER_TLS_KEY_ENV], join(dir, 'nodes', 'node-1', 'node-1-key.pem'));
  assert.equal(e1[CLUSTER_TLS_CA_ENV], join(dir, 'ca', 'ca.pem'));
});

test('partial files fall back to auto by default but --cluster-tls files refuses, naming what is missing', () => {
  const dir = tmp();
  seedFiles(dir, 2);
  assert.equal(resolveClusterTls({ nodeCount: 3, env: {}, dir }).mode, 'auto');
  const r = resolveClusterTls({ flag: 'files', nodeCount: 3, env: {}, dir });
  assert.match(r.error, /node-2\.pem/);
  assert.match(r.error, /tls issue --node node-<i>/);
  const empty = resolveClusterTls({ flag: 'files', nodeCount: 2, env: {}, dir: tmp() });
  assert.match(empty.error, /tls init/);
});

test('exported NANOBPMN_CLUSTER_TLS is honoured; an unknown value is an error', () => {
  assert.equal(resolveClusterTls({ nodeCount: 2, env: { [CLUSTER_TLS_ENV]: 'off' }, dir: tmp() }).source, 'env');
  assert.match(resolveClusterTls({ nodeCount: 2, env: { [CLUSTER_TLS_ENV]: 'bogus' }, dir: tmp() }).error, /bogus/);
  // flag wins over env
  assert.equal(resolveClusterTls({ flag: 'auto', nodeCount: 2, env: { [CLUSTER_TLS_ENV]: 'off' }, dir: tmp() }).mode, 'auto');
});

test('exported cert vars are passed through as files mode with https peers', () => {
  const r = resolveClusterTls({ nodeCount: 2, env: { [CLUSTER_TLS_CERT_ENV]: '/c', [CLUSTER_TLS_KEY_ENV]: '/k', [CLUSTER_TLS_CA_ENV]: '/ca' }, dir: tmp() });
  assert.equal(r.mode, 'files');
  assert.equal(r.source, 'env-files');
  assert.equal(r.scheme, 'https');
  assert.deepEqual(r.nodeEnv(0), {});
});

test('start wiring: patch applied on top of buildNodeEnv keeps the secret and sets the files', () => {
  const dir = tmp();
  seedFiles(dir, 2);
  const r = resolveClusterTls({ nodeCount: 2, env: {}, dir });
  const env = applyEnvPatch(buildNodeEnv({
    baseEnv: {}, id: 1, port: 8081, nodesEnv: 'https://127.0.0.1:8080,https://127.0.0.1:8081', partitions: 2, rf: 1,
    workspaceDir: '/ws', consoleProfile: 'studio', clusterSecret: 's',
  }), r.nodeEnv(1));
  assert.equal(env.NANOBPMN_CLUSTER_SECRET, 's');
  assert.equal(env[CLUSTER_TLS_CERT_ENV], clusterTlsPaths(dir, 'node-1').cert);
});

test('buildClusterTlsArgs maps init/issue onto the server cluster-tls CLI', () => {
  const dir = '/d';
  assert.deepEqual(buildClusterTlsArgs('init', { dir }).args, ['cluster-tls', 'init', '--out', join(dir, 'ca')]);
  const { args } = buildClusterTlsArgs('issue', { dir, node: 'node-0', san: 'a, 10.0.0.1', days: '30' });
  assert.deepEqual(args, ['cluster-tls', 'issue', '--ca', join(dir, 'ca'), '--node', 'node-0', '--san', 'a,10.0.0.1', '--days', '30', '--out', join(dir, 'nodes', 'node-0')]);
  assert.ok(buildClusterTlsArgs('issue', { dir, node: 'node-1' }).args.includes('127.0.0.1,localhost'));
  assert.throws(() => buildClusterTlsArgs('issue', { dir }), /--node/);
  assert.throws(() => buildClusterTlsArgs('issue', { dir, node: '../x' }), /invalid --node/);
  assert.throws(() => buildClusterTlsArgs('issue', { dir, node: 'n', days: '0' }), /--days/);
});

/** A fake server binary implementing `cluster-tls init|issue` well enough for the wrapper. */
function fakeRun(calls) {
  return (bin, args) => {
    calls.push([...args]);
    const out = args[args.indexOf('--out') + 1];
    mkdirSync(out, { recursive: true });
    if (args[1] === 'init') {
      writeFileSync(join(out, 'ca.pem'), 'ca');
      writeFileSync(join(out, 'ca-key.pem'), 'cakey', { mode: 0o644 });
    } else {
      const node = args[args.indexOf('--node') + 1];
      writeFileSync(join(out, `${node}.pem`), `cert-${calls.length}`, { mode: 0o644 });
      writeFileSync(join(out, `${node}-key.pem`), 'key', { mode: 0o644 });
    }
    return { status: 0, stdout: '', stderr: '' };
  };
}

test('tls init/issue run the binary and store material 0600 under --dir; re-issue replaces', async () => {
  const dir = join(tmp(), 'tls');
  const calls = [];
  const written = [];
  await tlsCommand({ positional: ['init'] }, { dir }, { run: fakeRun(calls), binary: '/bin/fake', cfgWrite: (p) => written.push(p) });
  assert.deepEqual(written, [{ clusterTlsDir: dir }]);
  await tlsCommand({ positional: ['issue'] }, { dir, node: 'node-0' }, { run: fakeRun(calls), binary: '/bin/fake' });
  const p = clusterTlsPaths(dir, 'node-0');
  assert.ok(existsSync(p.cert));
  if (process.platform !== 'win32') {
    for (const f of [p.ca, p.caKey, p.cert, p.key]) assert.equal(statSync(f).mode & 0o777, 0o600, f);
    assert.equal(statSync(dir).mode & 0o777, 0o700);
  }
  // Renewal: the server refuses to overwrite, so the wrapper stages and swaps.
  await tlsCommand({ positional: ['issue'] }, { dir, node: 'node-0' }, { run: fakeRun(calls), binary: '/bin/fake' });
  assert.equal(readFileSync(p.cert, 'utf-8'), 'cert-3');
  const staged = calls[2].at(-1);
  assert.notEqual(staged, `${p.nodeDir}.staging-${process.pid}`, 'staging must not be a predictable path');
  assert.ok(!existsSync(staged));
  assert.ok(!existsSync(dirname(staged)), 'private staging dir is removed');
});

test('tls issue without a CA fails with a hint; a failing binary keeps the old cert', async () => {
  const dir = tmp();
  await assert.rejects(tlsCommand({ positional: ['issue'] }, { dir, node: 'node-0' }, { run: fakeRun([]), binary: '/bin/f' }), /tls init/);
  seedFiles(dir, 1);
  const fail = () => ({ status: 2, stdout: '', stderr: 'error: boom' });
  await assert.rejects(tlsCommand({ positional: ['issue'] }, { dir, node: 'node-0' }, { run: fail, binary: '/bin/f' }), /boom/);
  assert.equal(readFileSync(clusterTlsPaths(dir, 'node-0').cert, 'utf-8'), 'c');
});

test('certificate expiry is read from the PEM and rendered in status', { skip: !hasOpenssl && 'openssl not available' }, () => {
  const dir = tmp();
  seedFiles(dir, 2);
  const mk = (file, days) => {
    const r = spawnSync('openssl', ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-384', '-nodes',
      '-keyout', `${file}.k`, '-out', file, '-days', String(days), '-subj', '/CN=t'], { encoding: 'utf-8' });
    assert.equal(r.status, 0, r.stderr);
  };
  mk(clusterTlsPaths(dir).ca, 3650);
  mk(clusterTlsPaths(dir, 'node-0').cert, 10);
  const exp = readCertExpiry(clusterTlsPaths(dir, 'node-0').cert);
  assert.ok(exp.daysLeft >= 9 && exp.daysLeft <= 10, JSON.stringify(exp));
  assert.match(formatCertExpiry(exp), /re-issue soon/);
  const lines = clusterTlsStatusLines({ clusterTls: { mode: 'files', source: 'tls-dir', dir }, nodes: [{ id: 0 }, { id: 1 }] });
  assert.match(lines[0], /cluster TLS: files/);
  assert.match(lines[1], /CA .*day\(s\) left/);
  assert.match(lines[2], /node-0 .*re-issue soon/);
  assert.match(lines[3], /node-1 .*unknown/); // seeded with junk
});

test('status lines for auto/off/single-node/legacy state', () => {
  const nodes = [{ id: 0 }, { id: 1 }];
  assert.deepEqual(clusterTlsStatusLines({ nodes: [{ id: 0 }] }), []);
  assert.match(clusterTlsStatusLines({ clusterTls: { mode: 'auto' }, nodes })[0], /auto .*7-day/);
  assert.match(clusterTlsStatusLines({ clusterTls: { mode: 'off' }, nodes })[0], /off/);
  assert.match(clusterTlsStatusLines({ nodes })[0], /unknown/);
  assert.equal(formatCertExpiry({ validTo: new Date(0), daysLeft: -1 }), '1970-01-01T00:00:00.000Z (EXPIRED)');
  assert.match(readCertExpiry('/nonexistent/x.pem').error, /missing/);
});

test('files mode (flag or env) prefers exported cert vars over plugin files and sets the mode', () => {
  const ex = { [CLUSTER_TLS_CERT_ENV]: '/c', [CLUSTER_TLS_KEY_ENV]: '/k', [CLUSTER_TLS_CA_ENV]: '/ca' };
  // flag files, no plugin files: exported material is used (no failure)
  const a = resolveClusterTls({ flag: 'files', nodeCount: 2, env: { ...ex, [CLUSTER_TLS_ENV]: 'off' }, dir: tmp() });
  assert.equal(a.error, null);
  assert.equal(a.source, 'env-files');
  assert.deepEqual(a.nodeEnv(0), { [CLUSTER_TLS_ENV]: 'files' });
  assert.deepEqual(a.exported, { cert: '/c', key: '/k', ca: '/ca' });
  // env files + plugin files present: exported identity is NOT substituted
  const dir = tmp();
  seedFiles(dir, 2);
  const b = resolveClusterTls({ nodeCount: 2, env: { ...ex, [CLUSTER_TLS_ENV]: 'files' }, dir });
  assert.equal(b.source, 'env-files');
  assert.equal(b.nodeEnv(1)[CLUSTER_TLS_CERT_ENV], undefined);
});

test('status reports expiry for exported cert/CA paths persisted in state', () => {
  const lines = clusterTlsStatusLines({ clusterTls: { mode: 'files', source: 'env-files', dir: null, exported: { cert: '/nope/c.pem', ca: '/nope/ca.pem' } }, nodes: [{ id: 0 }, { id: 1 }] });
  assert.match(lines[0], /exported/);
  assert.match(lines[1], /CA .*expires unknown \(missing\)/);
  assert.match(lines[2], /cert .*expires unknown \(missing\)/);
});

test('partial export of cert vars fails closed naming the missing vars (flag, env and unrequested)', () => {
  const dir = tmp();
  seedFiles(dir, 2);
  for (const extra of [{ flag: 'files' }, { env: { [CLUSTER_TLS_ENV]: 'files' } }, {}]) {
    const env = { [CLUSTER_TLS_CA_ENV]: '/ca', ...(extra.env || {}) };
    const r = resolveClusterTls({ flag: extra.flag, nodeCount: 2, env, dir });
    assert.match(r.error, new RegExp(`${CLUSTER_TLS_CERT_ENV}, ${CLUSTER_TLS_KEY_ENV} not`));
  }
  // off/auto clear the file vars, so a partial export is irrelevant there
  assert.equal(resolveClusterTls({ flag: 'off', nodeCount: 2, env: { [CLUSTER_TLS_CA_ENV]: '/ca' }, dir }).error, null);
});

test('exported relative cert paths are persisted absolute (resolved against startup cwd)', () => {
  const r = resolveClusterTls({ flag: 'files', nodeCount: 2, env: { NANOBPMN_CLUSTER_TLS_CERT: './c.pem', NANOBPMN_CLUSTER_TLS_KEY: 'k.pem', NANOBPMN_CLUSTER_TLS_CA: '/abs/ca.pem' }, dir: '/none', exists: () => false, cwd: '/work/start' });
  assert.deepEqual(r.exported, { cert: '/work/start/c.pem', key: '/work/start/k.pem', ca: '/abs/ca.pem' });
});

test('lockDownTlsDir only touches managed ca/ and nodes/ subtrees', { skip: process.platform === 'win32' }, async () => {
  const { lockDownTlsDir } = await import('./c8ctl-plugin.js');
  const { mkdtempSync, mkdirSync, writeFileSync, chmodSync, statSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'tls-lock-'));
  try {
    chmodSync(dir, 0o755);
    writeFileSync(join(dir, 'script.sh'), ''); chmodSync(join(dir, 'script.sh'), 0o755);
    mkdirSync(join(dir, 'other')); chmodSync(join(dir, 'other'), 0o755);
    mkdirSync(join(dir, 'ca')); writeFileSync(join(dir, 'ca', 'ca.pem'), ''); chmodSync(join(dir, 'ca', 'ca.pem'), 0o644);
    lockDownTlsDir(dir);
    assert.equal(statSync(join(dir, 'script.sh')).mode & 0o777, 0o755);
    assert.equal(statSync(join(dir, 'other')).mode & 0o777, 0o755);
    assert.equal(statSync(dir).mode & 0o777, 0o755);
    assert.equal(statSync(join(dir, 'ca', 'ca.pem')).mode & 0o777, 0o600);
    assert.equal(statSync(join(dir, 'ca')).mode & 0o777, 0o700);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});


const cfg = (text, env = { NANOBPM_CONFIG: '/c.toml' }) => readConfigClusterTlsMode({ env, read: () => text, cwd: '/' });
test('toml mtls: reads the mode from a [cluster.mtls] table', () => {
    assert.equal(cfg('[cluster.mtls]\nmode = "off" # x\n').mode, 'off');
  });
test('toml mtls: reads dotted and inline-table forms', () => {
    assert.equal(cfg('[cluster]\nmtls.mode = "files"\n').mode, 'files');
    assert.equal(cfg('[cluster]\nmtls = { mode = "off" }\n').mode, 'off');
  });
test('toml mtls: ignores other tables and no config', () => {
    assert.equal(cfg('[other]\nmode = "off"\n').mode, null);
    assert.equal(readConfigClusterTlsMode({ env: {} }).mode, null);
  });
test('toml mtls: NANOBPMN_CONFIG (YAML runtime config) is not read as TOML', () => {
    const r = cfg('server:\n  port: 8080\n', { NANOBPMN_CONFIG: 'c.yaml' });
    assert.equal(r.file, null);
    assert.equal(r.mode, null);
    assert.equal(clusterTlsConfigConflict('auto', r), null);
  });
test('toml mtls: rejects a conflicting mode, accepts a matching one', () => {
    assert.match(clusterTlsConfigConflict('auto', cfg('[cluster.mtls]\nmode = "off"')), /prefers/);
    assert.equal(clusterTlsConfigConflict('off', cfg('[cluster.mtls]\nmode = "off"')), null);
    assert.equal(clusterTlsConfigConflict(null, cfg('[cluster.mtls]\nmode = "off"')), null);
  });

test('toml mtls: equivalent syntaxes are all detected (round 4)', () => {
  for (const t of [
    'cluster = { mtls = { mode = "off" } }',
    "['cluster'.'mtls']\nmode = 'off'",
    '[ "cluster" . mtls ]\nmode="off"#c',
    '[cluster]\nmtls.mode = "off"',
    '[cluster]\nmtls = { mode = "OFF" }',
    'cluster.mtls = {mode="off"}',
  ]) assert.equal(cfg(t).mode, 'off', t);
});
test('toml mtls: comments without whitespace and # inside strings', () => {
  assert.equal(cfg('[cluster.mtls]\nmode = "off"#x').mode, 'off');
  assert.equal(cfg('[other]\nname = "a#b"\n[cluster.mtls]\nmode = "auto"').mode, 'auto');
  assert.equal(cfg('[x]\nlist = [1, "]", [2]] # c\n[cluster.mtls]\nmode="off"').mode, 'off');
});
test('toml mtls: unparseable config fails closed', () => {
  const c = cfg('[cluster.mtls]\nmode = """off"""');
  assert.ok(c.ambiguous);
  assert.match(clusterTlsConfigConflict('auto', c), /cannot verify/);
  assert.ok(cfg('[[cluster.mtls]]\nmode="off"').ambiguous);
  assert.equal(cfg('[server]\nport = 8080\n').mode, null);
});

test('toml mtls: unrelated multi-line strings and a BOM do not make the config ambiguous', () => {
  for (const t of [
    '[server]\nbanner = """\nhello "x" \'y\'\n[cluster.mtls]\nmode = "auto"\n"""\n[cluster.mtls]\nmode = "off"\n',
    "[server]\nbanner = '''\nraw ''\n'''\n[cluster.mtls]\nmode = 'off'\n",
    'x = ["""a\nb""", 1]\n[cluster.mtls]\nmode = "off"\n',
    '\uFEFF[cluster.mtls]\nmode = "off"\n',
  ]) { const r = cfg(t); assert.equal(r.ambiguous, undefined, t); assert.equal(r.mode, 'off', t); }
  assert.ok(cfg('[cluster.mtls]\nmode = """off"""\n').ambiguous);
  assert.ok(cfg('[server]\nb = """never closed\n').ambiguous);
});

test('toml mtls: basic-string escapes in table names and keys are decoded', () => {
  assert.equal(cfg('["cl\\u0075ster".mtls]\nmode = "off"').mode, 'off');
  assert.equal(cfg('[cluster."\\U0000006dtls"]\n"mo\\u0064e" = "off"').mode, 'off');
  assert.equal(cfg('[cluster.mtls]\nmode = "o\\u0066f"').mode, 'off');
  assert.ok(cfg('["cl\\q"]\nx = 1').ambiguous);
});

test('toml mtls: enabled = true means files mode', () => {
  assert.equal(cfg('[cluster.mtls]\nenabled = true\ncert="a"\nkey="b"\nca="c"').mode, 'files');
  assert.equal(cfg('cluster.mtls.enabled = true').mode, 'files');
  assert.equal(cfg('[cluster]\nmtls = { enabled = true }').mode, 'files');
  assert.equal(cfg('[cluster.mtls]\nenabled = false').mode, null);
  assert.equal(cfg('[cluster.mtls]\nenabled = true\nmode = "files"').mode, 'files');
  assert.ok(cfg('[cluster.mtls]\nenabled = true\nmode = "off"').ambiguous);
  assert.ok(cfg('[cluster.mtls]\nenabled = "yes"').ambiguous);
  assert.ok(cfg('[cluster.mtls]\nenabled = "true"').ambiguous);
  assert.ok(cfg("[cluster.mtls]\nenabled = 'false'").ambiguous);
  assert.ok(cfg('[cluster]\nmtls = { enabled = "true" }').ambiguous);
  assert.ok(cfg('[cluster.mtls]\nmode = files').ambiguous);
  assert.match(clusterTlsConfigConflict('auto', cfg('[cluster.mtls]\nenabled = true')), /prefers/);
  assert.equal(clusterTlsConfigConflict('files', cfg('[cluster.mtls]\nenabled = true')), null);
});

test('status reports the TOML [cluster.mtls] certificate the server uses, not the plugin files', { skip: !hasOpenssl && 'openssl not available' }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'tls-toml-'));
  try {
    const mk = (file, days) => {
      mkdirSync(join(file, '..'), { recursive: true });
      const r = spawnSync('openssl', ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
        '-keyout', `${file}.k`, '-out', file, '-days', String(days), '-subj', '/CN=t'], { encoding: 'utf-8' });
      assert.equal(r.status, 0, r.stderr);
    };
    mk(clusterTlsPaths(dir, 'node-0').cert, 3000);
    mk(join(dir, 'other', 'node.pem'), 5);
    const toml = '[cluster.mtls]\nmode = "files "\ncert = " other/node.pem\\n"\nkey = "other/node.pem.k"\nca = "other/node.pem"\n';
    const c = readConfigClusterTlsMode({ env: { NANOBPM_CONFIG: ' /c.toml\n' }, read: () => toml, cwd: dir });
    assert.equal(c.mode, 'files');
    assert.equal(c.paths.cert, join(dir, 'other', 'node.pem'));
    const tls = { mode: 'files', source: 'tls-dir', dir, toml: { file: c.file, paths: c.paths } };
    assert.equal(effectiveClusterTlsPaths(tls, 0).cert, join(dir, 'other', 'node.pem'));
    assert.equal(effectiveClusterTlsPaths({ ...tls, toml: undefined }, 0).cert, clusterTlsPaths(dir, 'node-0').cert);
    const lines = clusterTlsStatusLines({ clusterTls: tls, nodes: [{ id: 0 }, { id: 1 }] });
    assert.match(lines[0], /\[cluster\.mtls\]/);
    assert.match(lines.join('\n'), /cert .*re-issue soon/);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('toml paths are ignored unless the section selects files mode', () => {
  assert.equal(cfg('[cluster.mtls]\ncert = "a.pem"\n').paths, undefined);
  assert.equal(cfg('[cluster.mtls]\nenabled = true\ncert = "/a.pem"\nkey = "/k"\nca = "/c"\n').paths.cert, '/a.pem');
  assert.throws(() => { const r = cfg('[cluster.mtls]\nmode = "files"\ncert = 1\n'); if (r.ambiguous) throw new Error(r.ambiguous); });
});

test('surrounding whitespace never rejects a valid value', () => {
  assert.equal(cfg('[cluster.mtls]\nmode = " Off\\t"\n').mode, 'off');
  assert.equal(buildClusterTlsArgs('issue', { dir: '/d', node: ' node-1\n' }).outDir, join('/d', 'nodes', 'node-1'));
  assert.equal(resolveClusterTls({ nodeCount: 2, env: { NANOBPMN_CLUSTER_TLS: ' off\n' }, dir: '/x', exists: () => false }).mode, 'off');
});

// #552: `nano tls issue-client` wraps the server's `cluster-tls issue-client`.
test('buildClusterTlsClientArgs maps issue-client onto the server CLI', async () => {
  const { buildClusterTlsClientArgs } = await import('./lib/process.mjs');
  const dir = '/d';
  assert.deepEqual(buildClusterTlsClientArgs({ dir, name: 'worker-1' }).args,
    ['cluster-tls', 'issue-client', '--ca', join(dir, 'ca'), '--name', 'worker-1', '--out', join(dir, 'clients', 'worker-1')]);
  assert.deepEqual(buildClusterTlsClientArgs({ dir, name: 'w', san: 'a, b', days: '7', alg: 'ecdsa-p384', out: '/o' }).args,
    ['cluster-tls', 'issue-client', '--ca', join(dir, 'ca'), '--name', 'w', '--san', 'a,b', '--days', '7', '--alg', 'ecdsa-p384', '--out', resolve('/o')]);
  assert.throws(() => buildClusterTlsClientArgs({ dir }), /--name/);
  assert.throws(() => buildClusterTlsClientArgs({ dir, name: '../x' }), /invalid --name/);
  assert.throws(() => buildClusterTlsClientArgs({ dir, name: 'w', days: '9999' }), /--days/);
  assert.throws(() => buildClusterTlsClientArgs({ dir, name: 'w', alg: 'a b' }), /--alg/);
});

test('tls issue-client runs the binary, stores the client cert 0600 and needs a CA', async () => {
  const dir = join(tmp(), 'tls');
  const run = (calls) => (bin, args) => {
    calls.push([...args]);
    const out = args[args.indexOf('--out') + 1];
    mkdirSync(out, { recursive: true });
    if (args[1] === 'init') { writeFileSync(join(out, 'ca.pem'), 'ca'); writeFileSync(join(out, 'ca-key.pem'), 'k'); }
    else { const n = args[args.indexOf('--name') + 1]; writeFileSync(join(out, `${n}.pem`), 'c', { mode: 0o644 }); writeFileSync(join(out, `${n}-key.pem`), 'k', { mode: 0o644 }); }
    return { status: 0, stdout: '', stderr: '' };
  };
  await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w1' }, { run: run([]), binary: '/bin/f' }), /tls init/);
  const calls = [];
  await tlsCommand({ positional: ['init'] }, { dir }, { run: run(calls), binary: '/bin/f', cfgWrite: () => {} });
  await tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w1' }, { run: run(calls), binary: '/bin/f' });
  assert.equal(calls[1][1], 'issue-client');
  const key = join(dir, 'clients', 'w1', 'w1-key.pem');
  assert.ok(existsSync(key));
  if (process.platform !== 'win32') assert.equal(statSync(key).mode & 0o777, 0o600);
});

test('tls issue-client --out replaces only the issued files and refuses CA/node dirs', async () => {
  const dir = join(tmp(), 'tls');
  const run = (bin, args) => {
    const out = args[args.indexOf('--out') + 1];
    mkdirSync(out, { recursive: true });
    if (args[1] === 'init') { writeFileSync(join(out, 'ca.pem'), 'ca'); writeFileSync(join(out, 'ca-key.pem'), 'k'); }
    else { const n = args[args.indexOf('--name') + 1]; writeFileSync(join(out, `${n}.pem`), 'new'); writeFileSync(join(out, `${n}-key.pem`), 'k'); }
    return { status: 0, stdout: '', stderr: '' };
  };
  await tlsCommand({ positional: ['init'] }, { dir }, { run, binary: '/bin/f', cfgWrite: () => {} });
  const out = join(tmp(), 'shared');
  mkdirSync(out, { recursive: true });
  writeFileSync(join(out, 'unrelated.txt'), 'keep');
  writeFileSync(join(out, 'w1.pem'), 'old');
  await tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w1', out }, { run, binary: '/bin/f' });
  assert.equal(readFileSync(join(out, 'unrelated.txt'), 'utf-8'), 'keep');
  assert.equal(readFileSync(join(out, 'w1.pem'), 'utf-8'), 'new');
  await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'ca', out: join(dir, 'ca') }, { run, binary: '/bin/f' }), /CA directory/);
  await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w', out: join(dir, 'nodes', 'n') }, { run, binary: '/bin/f' }), /node certificate/);
  assert.equal(readFileSync(join(dir, 'ca', 'ca.pem'), 'utf-8'), 'ca');
  // Symlinked --out (direct and via an ancestor) aliasing the CA/node dirs is refused.
  const links = tmp();
  symlinkSync(join(dir, 'ca'), join(links, 'ca-link'));
  symlinkSync(dir, join(links, 'tls-link'));
  await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'ca', out: join(links, 'ca-link') }, { run, binary: '/bin/f' }), /CA directory/);
  await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w', out: join(links, 'tls-link', 'nodes', 'x') }, { run, binary: '/bin/f' }), /node certificate/);
  assert.equal(readFileSync(join(dir, 'ca', 'ca.pem'), 'utf-8'), 'ca');
  // Default destination: <tls dir>/clients symlinked to <tls dir> must not alias ca/ or nodes/.
  if (process.platform !== 'win32') {
    rmSync(join(dir, 'clients'), { recursive: true, force: true });
    symlinkSync(dir, join(dir, 'clients'));
    await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'ca' }, { run, binary: '/bin/f' }), /CA directory/);
    await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'nodes' }, { run, binary: '/bin/f' }), /node certificate/);
    assert.equal(readFileSync(join(dir, 'ca', 'ca.pem'), 'utf-8'), 'ca');
    rmSync(join(dir, 'clients'));
    // clients/ symlinked to the TLS root's PARENT: --name <tls dir name> would swap the whole root.
    symlinkSync(join(dir, '..'), join(dir, 'clients'));
    await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'tls' }, { run, binary: '/bin/f' }), /must not contain/);
    assert.equal(readFileSync(join(dir, 'ca', 'ca.pem'), 'utf-8'), 'ca');
    rmSync(join(dir, 'clients'));
  }
  // Cross-client filename collisions in a shared --out are refused (worker-key.pem is w's key).
  {
    const shared = join(tmp(), 'shared2');
    await tlsCommand({ positional: ['issue-client'] }, { dir, name: 'worker', out: shared }, { run, binary: '/bin/f' });
    await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'worker-key', out: shared }, { run, binary: '/bin/f' }), /private key of client "worker"/);
    const shared3 = join(tmp(), 'shared3');
    await tlsCommand({ positional: ['issue-client'] }, { dir, name: 'a-key', out: shared3 }, { run, binary: '/bin/f' });
    await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'a', out: shared3 }, { run, binary: '/bin/f' }), /certificate of client "a-key"/);
    // Renewal of the same client still works.
    await tlsCommand({ positional: ['issue-client'] }, { dir, name: 'worker', out: shared }, { run, binary: '/bin/f' });
  }
  // Unrelated descendants keep their modes; issued files are 0600.
  if (process.platform !== 'win32') {
    mkdirSync(join(out, 'sub'));
    writeFileSync(join(out, 'sub', 'run.sh'), '#!/bin/sh'); chmodSync(join(out, 'sub', 'run.sh'), 0o755);
    chmodSync(join(out, 'unrelated.txt'), 0o644);
    await tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w1', out }, { run, binary: '/bin/f' });
    assert.equal(statSync(join(out, 'sub', 'run.sh')).mode & 0o777, 0o755);
    assert.equal(statSync(join(out, 'unrelated.txt')).mode & 0o777, 0o644);
    assert.equal(statSync(join(out, 'w1-key.pem')).mode & 0o777, 0o600);
  }
});

// #552 review: concurrent issuances into one --out are serialized by a cross-process lock
// held from validation through installation.
test('acquireTlsOutLock serializes issuance, breaks dead-pid locks and is released', async () => {
  const { acquireTlsOutLock } = await import('./lib/process.mjs');
  const base = mkdtempSync(join(tmpdir(), 'tlslock-'));
  const out = join(base, 'shared');
  const lockFile = join(base, '.shared.nano-issue.lock');
  const release = acquireTlsOutLock(out);
  assert.ok(existsSync(lockFile));
  // A live holder blocks a second acquirer until timeout.
  assert.throws(() => acquireTlsOutLock(out, { timeoutMs: 100, pollMs: 10 }), /another certificate issuance/);
  release();
  assert.ok(!existsSync(lockFile));
  // A lock left by a dead process is broken.
  const dead = spawnSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], { encoding: 'utf-8' });
  writeFileSync(lockFile, dead.stdout);
  acquireTlsOutLock(out, { timeoutMs: 100, pollMs: 10 })();
  // tlsCommand holds the lock while the server runs and releases it after (also on failure).
  const dir = join(base, 'tls');
  mkdirSync(join(dir, 'ca'), { recursive: true });
  writeFileSync(join(dir, 'ca', 'ca.pem'), 'ca');
  const { tlsCommand } = await import('./lib/process.mjs');
  let heldDuringRun = false;
  const run = (_b, args) => { heldDuringRun = existsSync(lockFile); return { status: 1, stderr: 'boom' }; };
  await assert.rejects(tlsCommand({ positional: ['issue-client'] }, { dir, name: 'w', out }, { run, binary: '/bin/f' }), /boom/);
  assert.ok(heldDuringRun);
  assert.ok(!existsSync(lockFile));
});

// #552 review: a second waiter that saw the same dead owner must not unlink the
// live replacement lock; a release must not unlink a successor's lock.
test('stale-lock takeover and release are ownership-checked', async () => {
  const { acquireTlsOutLock, breakStaleTlsLock } = await import('./lib/process.mjs');
  const base = mkdtempSync(join(tmpdir(), 'tlslock2-'));
  const out = join(base, 'shared');
  const lockFile = join(base, '.shared.nano-issue.lock');
  const dead = spawnSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], { encoding: 'utf-8' }).stdout;
  writeFileSync(lockFile, dead);
  // Waiter A breaks the stale lock and acquires; waiter B still holds the stale view.
  const releaseA = acquireTlsOutLock(out, { timeoutMs: 100, pollMs: 10 });
  const live = readFileSync(lockFile, 'utf-8');
  assert.equal(breakStaleTlsLock(lockFile, dead), true);
  assert.equal(readFileSync(lockFile, 'utf-8'), live, 'live replacement lock survives');
  // A busy breaker makes the other waiter back off.
  writeFileSync(`${lockFile}.break`, '');
  assert.equal(breakStaleTlsLock(lockFile, live), false);
  assert.equal(readFileSync(lockFile, 'utf-8'), live);
  rmSync(`${lockFile}.break`);
  // A release after the lock was taken over does not unlink the successor's lock.
  writeFileSync(lockFile, 'other');
  releaseA();
  assert.equal(readFileSync(lockFile, 'utf-8'), 'other');
});

test('issue-client --out key/cert collision check is case-insensitive', async () => {
  const { buildClusterTlsClientArgs } = await import('./lib/process.mjs');
  const base = mkdtempSync(join(tmpdir(), 'tlscase-'));
  const dir = join(base, 'tls');
  const out = join(base, 'shared');
  mkdirSync(out, { recursive: true });
  writeFileSync(join(out, 'WORKER.pem'), 'c');
  assert.throws(() => buildClusterTlsClientArgs({ dir, name: 'WORKER-KEY', out }), /private key of client "WORKER"/);
  assert.throws(() => buildClusterTlsClientArgs({ dir, name: 'worker-Key', out }), /private key of client "worker"/);
  writeFileSync(join(out, 'A-KEY-KEY.pem'), 'c');
  assert.throws(() => buildClusterTlsClientArgs({ dir, name: 'a', out }), /certificate of client "a-key"/);
});

test('acquireTlsOutLock removes its new lock when writing the token fails', async () => {
  const { acquireTlsOutLock } = await import('./lib/process.mjs');
  const out = join(tmp(), 'out');
  const enospc = () => { const e = new Error('ENOSPC'); e.code = 'ENOSPC'; throw e; };
  assert.throws(() => acquireTlsOutLock(out, { write: enospc }), /ENOSPC/);
  // A retry after the failure acquires at once instead of timing out.
  acquireTlsOutLock(out, { timeoutMs: 100, pollMs: 10 })();
});
