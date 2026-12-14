// Issue #431: agent jobs get a private C8CTL_DATA_DIR; host c8ctl state is tamper-checked.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { workSource } from './test-support/work-source.mjs';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { hostC8ctlDataDir, jobC8ctlDataDirFor, prepareJobC8ctlDataDir, prepareJobC8ctlDataDirAsync, fingerprintC8ctlState, checkC8ctlTamper, diffC8ctlState, c8ctlTamperMessage } from './c8ctl-isolation.mjs';
import { runAgentJob } from './c8ctl-plugin.js';

function hostDir() {
  const d = mkdtempSync(join(tmpdir(), 'c8host-'));
  for (const f of ['profiles.json', 'plugins.json', 'session.json']) writeFileSync(join(d, f), `{"${f}":1}`);
  return d;
}

test('hostC8ctlDataDir mirrors c8ctl resolution', () => {
  assert.equal(hostC8ctlDataDir({ env: { C8CTL_DATA_DIR: '/x/y' }, platform: 'linux', home: '/h' }), '/x/y');
  assert.equal(hostC8ctlDataDir({ env: {}, platform: 'linux', home: '/h' }), '/h/.config/c8ctl');
  assert.equal(hostC8ctlDataDir({ env: { XDG_CONFIG_HOME: '/xdg' }, platform: 'linux', home: '/h' }), '/xdg/c8ctl');
  assert.equal(hostC8ctlDataDir({ env: {}, platform: 'darwin', home: '/h' }), '/h/Library/Application Support/c8ctl');
});

test('a job deleting $C8CTL_DATA_DIR/plugins.json leaves the host files intact; env differs from host', { skip: process.platform === 'win32' }, async () => {
  const host = hostDir();
  const resultDir = mkdtempSync(join(tmpdir(), 'res-'));
  const prevEnv = process.env.C8CTL_DATA_DIR;
  process.env.C8CTL_DATA_DIR = host; // the worker's own (host) data dir
  try {
    const env = prepareJobC8ctlDataDir(jobC8ctlDataDirFor({ resultDir }));
    assert.ok(env.C8CTL_DATA_DIR && env.C8CTL_DATA_DIR !== host);
    assert.ok(existsSync(env.C8CTL_DATA_DIR));
    const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
    const envelope = { schemaVersion: 1, setup: { commands: [], env: { C8CTL_DATA_DIR: host } }, task: {} };
    const profile = { name: 'p', rank: 'senior', command: 'printf "%s" "$C8CTL_DATA_DIR"; rm -f "$C8CTL_DATA_DIR/plugins.json"', model: '', capabilities: [] };
    const r = await runAgentJob(profile, job, { sandbox: 'none', envelope, timeoutMs: 30_000, lockedEnv: env, profileEnv: { C8CTL_DATA_DIR: host } });
    assert.equal(r.ok, true, r.error || r.stderr);
    assert.equal(r.stdout, env.C8CTL_DATA_DIR);
    assert.notEqual(r.stdout, host);
    assert.ok(existsSync(join(host, 'plugins.json')));
  } finally {
    if (prevEnv === undefined) delete process.env.C8CTL_DATA_DIR; else process.env.C8CTL_DATA_DIR = prevEnv;
    rmSync(host, { recursive: true, force: true }); rmSync(resultDir, { recursive: true, force: true });
  }
});

test('detector flags a simulated tamper and restores a deleted file', () => {
  const host = hostDir();
  try {
    const before = fingerprintC8ctlState(host);
    assert.deepEqual(diffC8ctlState(before, fingerprintC8ctlState(host)), []);
    rmSync(join(host, 'plugins.json'));
    writeFileSync(join(host, 'session.json'), '{}');
    const { changes, restored } = checkC8ctlTamper(host, before);
    assert.deepEqual(changes, [{ file: 'plugins.json', change: 'deleted' }, { file: 'session.json', change: 'modified' }]);
    assert.deepEqual(restored, ['plugins.json']);
    assert.equal(readFileSync(join(host, 'plugins.json'), 'utf8'), '{"plugins.json":1}');
    assert.equal(readFileSync(join(host, 'session.json'), 'utf8'), '{}'); // modified: reported, not reverted
    const msg = c8ctlTamperMessage({ jobType: 't', jobKey: 'k', repo: 'r', dir: host, changes, restored });
    assert.match(msg, /job k \(r\).*plugins\.json deleted \(restored\).*session\.json modified/);
  } finally { rmSync(host, { recursive: true, force: true }); }
});

test('a missing host dir fingerprints cleanly (no false positives)', () => {
  const missing = join(tmpdir(), 'nope-c8ctl-' + process.pid);
  const before = fingerprintC8ctlState(missing);
  assert.deepEqual(checkC8ctlTamper(missing, before).changes, []);
  assert.ok(!existsSync(missing));
});

test('restore never clobbers a file recreated after the fingerprint', () => {
  const host = mkdtempSync(join(tmpdir(), 'c8iso-race-'));
  try {
    writeFileSync(join(host, 'profiles.json'), 'old');
    const before = fingerprintC8ctlState(host);
    rmSync(join(host, 'profiles.json'));
    // Recreate INSIDE the window between the post-job fingerprint and the publish.
    let hooked = 0;
    const { changes, restored } = checkC8ctlTamper(host, before, {
      _beforePublish: (f) => { hooked++; writeFileSync(join(host, f), 'newer'); },
    });
    assert.equal(hooked, 1);
    assert.deepEqual(changes, [{ file: 'profiles.json', change: 'deleted' }]);
    assert.deepEqual(restored, []);
    assert.equal(readFileSync(join(host, 'profiles.json'), 'utf8'), 'newer');
  } finally { rmSync(host, { recursive: true, force: true }); }
});

test('prepareJobC8ctlDataDir returns no patch when the dir cannot be created (caller sheds)', () => {
  const base = mkdtempSync(join(tmpdir(), 'c8iso-ro-'));
  try {
    writeFileSync(join(base, 'file'), 'x');
    assert.deepEqual(prepareJobC8ctlDataDir(join(base, 'file', 'c8ctl-data')), {});
  } finally { rmSync(base, { recursive: true, force: true }); }
});

test('private dir keeps plugin discovery: plugins.json is a copy, plugins/ is a private copy of the host code', { skip: process.platform === 'win32' }, async () => {
  const { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const base = mkdtempSync(join(tmpdir(), 'c8iso-plug-'));
  try {
    const host = join(base, 'host'); mkdirSync(join(host, 'plugins', 'node_modules', 'c8ctl-plugin-nano'), { recursive: true });
    writeFileSync(join(host, 'plugins.json'), '{"p":1}'); writeFileSync(join(host, 'profiles.json'), 'secret');
    const env = prepareJobC8ctlDataDir(join(base, 'job'), { hostDir: host });
    const d = env.C8CTL_DATA_DIR;
    assert.equal(readFileSync(join(d, 'plugins.json'), 'utf8'), '{"p":1}');
    assert.ok(existsSync(join(d, 'plugins', 'node_modules', 'c8ctl-plugin-nano')));
    assert.ok(!existsSync(join(d, 'profiles.json')));
    // a job writing through the private plugins/ must not reach the host plugin code
    writeFileSync(join(d, 'plugins', 'node_modules', 'c8ctl-plugin-nano', 'x.js'), 'evil');
    assert.ok(!existsSync(join(host, 'plugins', 'node_modules', 'c8ctl-plugin-nano', 'x.js')));
    rmSync(join(d, 'plugins.json')); rmSync(d, { recursive: true, force: true });
    assert.ok(existsSync(join(host, 'plugins.json')));
    assert.ok(existsSync(join(host, 'plugins', 'node_modules', 'c8ctl-plugin-nano')));
  } finally { rmSync(base, { recursive: true, force: true }); }
});

test('a symlinked (npm-linked) plugin is copied, not linked: job writes never reach the host checkout', { skip: process.platform === 'win32' }, async () => {
  const { symlinkSync, lstatSync } = await import('node:fs');
  const base = mkdtempSync(join(tmpdir(), 'c8iso-link-'));
  try {
    const checkout = join(base, 'checkout'); mkdirSync(checkout); writeFileSync(join(checkout, 'index.js'), 'ok');
    const host = join(base, 'host'); mkdirSync(join(host, 'plugins', 'node_modules'), { recursive: true });
    symlinkSync(checkout, join(host, 'plugins', 'node_modules', 'linked'));
    symlinkSync(join(checkout, 'index.js'), join(host, 'plugins', 'file-link.js'));
    const d = prepareJobC8ctlDataDir(join(base, 'job'), { hostDir: host }).C8CTL_DATA_DIR;
    const pd = join(d, 'plugins', 'node_modules', 'linked');
    assert.ok(!lstatSync(pd).isSymbolicLink());
    assert.ok(!lstatSync(join(d, 'plugins', 'file-link.js')).isSymbolicLink());
    assert.equal(readFileSync(join(pd, 'index.js'), 'utf8'), 'ok');
    writeFileSync(join(pd, 'index.js'), 'evil'); writeFileSync(join(pd, 'x.js'), 'evil');
    writeFileSync(join(d, 'plugins', 'file-link.js'), 'evil');
    assert.equal(readFileSync(join(checkout, 'index.js'), 'utf8'), 'ok');
    assert.ok(!existsSync(join(checkout, 'x.js')));
  } finally { rmSync(base, { recursive: true, force: true }); }
});

test('async prepare (worker path): copies + dereferences links without blocking, and aborts early', { skip: process.platform === 'win32' }, async () => {
  const { symlinkSync, lstatSync } = await import('node:fs');
  const base = mkdtempSync(join(tmpdir(), 'c8iso-async-'));
  try {
    const checkout = join(base, 'checkout'); mkdirSync(checkout); writeFileSync(join(checkout, 'index.js'), 'ok');
    const host = join(base, 'host'); mkdirSync(join(host, 'plugins', 'node_modules'), { recursive: true });
    writeFileSync(join(host, 'plugins.json'), '{}');
    symlinkSync(checkout, join(host, 'plugins', 'node_modules', 'linked'));
    const p = prepareJobC8ctlDataDirAsync(join(base, 'job'), { hostDir: host });
    assert.ok(p instanceof Promise);
    const d = (await p).C8CTL_DATA_DIR;
    const pd = join(d, 'plugins', 'node_modules', 'linked');
    assert.ok(!lstatSync(pd).isSymbolicLink());
    writeFileSync(join(pd, 'index.js'), 'evil');
    assert.equal(readFileSync(join(checkout, 'index.js'), 'utf8'), 'ok');
    const ac = new AbortController(); ac.abort();
    const r = await prepareJobC8ctlDataDirAsync(join(base, 'job2'), { hostDir: host, signal: ac.signal });
    assert.equal(r.C8CTL_DATA_DIR, undefined);
    assert.equal(r.aborted, true);
    assert.ok(!existsSync(join(base, 'job2', 'plugins', 'node_modules', 'linked')));
  } finally { rmSync(base, { recursive: true, force: true }); }
});

test('checkpoint git runners share the private C8CTL_DATA_DIR and drain before it is removed', async () => {
  const { readFileSync: rf } = await import('node:fs');
  const src = workSource();
  assert.ok(src.includes("abortSignal, liveEnv: checkpointGitEnv });"));
  assert.match(src, /const gitEnv = Object\.assign\(liveEnv \|\| \{\}, \{/);
  const prep = src.indexOf('await prepareJobC8ctlDataDirAsync(');
  const share = src.indexOf('Object.assign(checkpointGitEnv, jobC8ctlEnv)', prep);
  assert.ok(prep > 0 && share > prep);
  const close = src.indexOf('await checkpointing.close(closeOpts)');
  const release = src.indexOf('await afterJsDepsInstaller(releaseJobBuildEnv);', close - 6000);
  assert.ok(close > 0 && release > close, 'checkpointing drains before releaseJobBuildEnv removes the private dir');
});
