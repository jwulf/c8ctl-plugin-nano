// Issue #470: no host GitHub credential may reach an agent harness env.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runAgentJob, normalizeTaskEnvelope, formatSupervisorStatus, credentialValuesFor, readSecretsFileMaps, activationSecretCredValues } from './c8ctl-plugin.js';
import { brokerTokenStripNames, scrubCredentialEnv, credentialSentinel, findSecretLeaks, credentialIsolationStatus, collectCredentialValues, fleetCredentialIsolation, staleAdoptedWorkerIds } from './gh-broker.mjs';

const FAKE = 'gho_FAKEtoken470abcdefghijklmnop';
const DUMP = `node -e "require('fs').writeFileSync(process.env.AGENT_RESULT_FILE, JSON.stringify({ env: process.env }))"`;

test('runAgentJob (host): a fake token in every secret source never reaches the harness env', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'cred-iso-'));
  const saved = { GITHUB_TOKEN: process.env.GITHUB_TOKEN, GH_TOKEN: process.env.GH_TOKEN };
  process.env.GITHUB_TOKEN = FAKE; process.env.GH_TOKEN = FAKE; // inherited worker env
  try {
    const resultFile = join(dir, 'r.json');
    const names = brokerTokenStripNames({ brokerActive: true, authRefName: 'MY_REPO_TOKEN', env: {} });
    const result = await runAgentJob({ name: 'p', rank: 'senior', command: DUMP, model: '', capabilities: [] }, { jobKey: 'k', variables: {}, customHeaders: {} }, {
      sandbox: 'none',
      envelope: normalizeTaskEnvelope({}, {}),
      timeoutMs: 20_000,
      resultFile,
      secretEnv: { MY_REPO_TOKEN: FAKE, GITHUB_PAT: FAKE }, // resolved secrets
      profileEnv: { SOME_ALIAS: `prefix-${FAKE}` }, // a profile re-export under another name
      lockedEnv: { GH_ENTERPRISE_TOKEN: FAKE },
      stripEnv: names,
      credentialValues: [FAKE],
    });
    assert.equal(result.ok, true, result.error || result.stderr);
    const env = JSON.parse(readFileSync(resultFile, 'utf8')).env;
    const leaked = Object.entries(env).filter(([k, v]) => k.includes(FAKE) || String(v).includes(FAKE)).map(([k]) => k);
    assert.deepEqual(leaked, []);
  } finally {
    for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    rmSync(dir, { recursive: true, force: true });
  }
});

test('scrub/sentinel: strips by name and value; sentinel names offenders without values', () => {
  const env = { GITHUB_TOKEN: FAKE, X: `a${FAKE}b`, OK: 'fine', SHORT: 'abc' };
  scrubCredentialEnv(env, { stripNames: ['GITHUB_TOKEN'], secretValues: [FAKE, 'abc'] });
  assert.deepEqual(env, { OK: 'fine', SHORT: 'abc' }); // short values never value-matched
  const msg = credentialSentinel({ LEAK: FAKE }, [FAKE]);
  assert.match(msg, /LEAK/);
  assert.ok(!msg.includes(FAKE));
  assert.equal(credentialSentinel({ OK: 'x' }, [FAKE]), null);
  assert.deepEqual(findSecretLeaks({ A: FAKE }, []), []);
});

test('strip names cover GITHUB_PAT/GH_PAT', () => {
  const n = brokerTokenStripNames({ brokerActive: true, env: {} });
  for (const k of ['GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'GH_PAT']) assert.ok(n.includes(k), k);
});

test('credentialIsolationStatus + supervisor status line', () => {
  assert.equal(credentialIsolationStatus({}, 'linux').effective, true);
  assert.equal(credentialIsolationStatus({ NANO_GH_BROKER: 'off' }, 'linux').effective, false);
  assert.equal(credentialIsolationStatus({ NANO_GH_BROKER_KEEP_TOKEN: '1' }, 'linux').effective, false);
  assert.equal(credentialIsolationStatus({}, 'win32').effective, false);
  const text = formatSupervisorStatus({ daemon: { pid: 1 }, workers: [{ id: 'a', state: 'running', startedAtMs: Date.now(), uptimeMs: 0, activity: null, restarts: 0 }], credentialIsolation: { effective: false, reason: 'r' } });
  assert.match(text, /Credential isolation: NOT effective — r/);
  // No daemon-reported value: never guess from the CLI's own env.
  const old = formatSupervisorStatus({ daemon: { pid: 1 }, workers: [{ id: 'a', state: 'running', startedAtMs: Date.now(), uptimeMs: 0, activity: null, restarts: 0 }] });
  assert.match(old, /Credential isolation: unknown/);
});

test('runAgentJob (host): stripped-name values from profile/setup env are collected, even when overridden (#470 review)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'cred-iso-'));
  try {
    const resultFile = join(dir, 'r.json');
    const P = 'ghp_profileonly4701111111', S = 'ghp_setuponly4702222222';
    const result = await runAgentJob({ name: 'p', rank: 'senior', command: DUMP, model: '', capabilities: [] }, { jobKey: 'k', variables: {}, customHeaders: {} }, {
      sandbox: 'none',
      envelope: normalizeTaskEnvelope({ setup: { env: { GITHUB_PAT: S, COPY2: S } } }, {}),
      timeoutMs: 20_000,
      resultFile,
      profileEnv: { GITHUB_PAT: P, COPY: P },
      stripEnv: brokerTokenStripNames({ brokerActive: true, env: {} }),
      credentialValues: [],
    });
    assert.equal(result.ok, true, result.error || result.stderr);
    const env = JSON.parse(readFileSync(resultFile, 'utf8')).env;
    assert.deepEqual(Object.entries(env).filter(([, v]) => String(v).includes(P) || String(v).includes(S)).map(([k]) => k), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('collectCredentialValues + fleetCredentialIsolation (#470 review)', () => {
  assert.deepEqual(collectCredentialValues(['A'], [{ A: 'x' }, { A: 'y', B: 'z' }, null], ['w']).sort(), ['w', 'x', 'y']);
  const ok = credentialIsolationStatus({}, 'linux');
  assert.equal(fleetCredentialIsolation(ok, []), ok);
  const f = fleetCredentialIsolation(ok, ['w1', 'w1']);
  assert.equal(f.unknown, true); assert.deepEqual(f.staleWorkers, ['w1']);
  assert.match(formatSupervisorStatus({ daemon: { pid: 1 }, workers: [{ id: 'w1', state: 'running', startedAtMs: Date.now(), uptimeMs: 0, activity: null, restarts: 0 }], credentialIsolation: f }), /Credential isolation: unknown — worker\(s\) w1/);
  const off = { effective: false, reason: 'off' };
  assert.equal(fleetCredentialIsolation(off, ['w1']), off);
});

test('credentialValuesFor reads the active custom secrets file (file:<path>), not only the default', () => {
  const dir = mkdtempSync(join(tmpdir(), 'cred-file-'));
  try {
    const f = join(dir, 'custom.env');
    writeFileSync(f, `GITHUB_TOKEN=${FAKE}\nCOPY=${FAKE}\n`, { mode: 0o600 });
    assert.ok(!credentialValuesFor(['GITHUB_TOKEN'], { env: {} }).includes(FAKE));
    assert.ok(credentialValuesFor(['GITHUB_TOKEN'], { env: {}, secretsFile: f }).includes(FAKE));
    assert.ok(credentialValuesFor(['GITHUB_TOKEN'], { env: {}, secretsFile: [f, null] }).includes(FAKE));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('findSecretLeaks/scrub check the variable NAME even when its value is empty (#470 review)', () => {
  const env = { [`COPY_${FAKE}`]: '', [`N_${FAKE}`]: undefined, OK: '' };
  assert.deepEqual(findSecretLeaks(env, [FAKE]).sort(), [`COPY_${FAKE}`, `N_${FAKE}`].sort());
  assert.ok(credentialSentinel({ [`COPY_${FAKE}`]: '' }, [FAKE]));
  scrubCredentialEnv(env, { secretValues: [FAKE] });
  assert.deepEqual(Object.keys(env), ['OK']);
});

test('credentialValuesFor keeps values from the activation-time file snapshot after rotation (#470 review)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'cred-snap-'));
  try {
    const f = join(dir, 'secrets.env');
    writeFileSync(f, `GITHUB_TOKEN=${FAKE}\n`);
    const fileSnapshot = readSecretsFileMaps(f);
    writeFileSync(f, 'GITHUB_TOKEN=rotated-value-xyz\n');
    const vals = credentialValuesFor(['GITHUB_TOKEN'], { env: {}, secretsFile: f, fileSnapshot });
    assert.ok(vals.includes(FAKE));
    assert.ok(vals.includes('rotated-value-xyz'));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#470 review: harness --version probe env is credential-scrubbed', async () => {
  const { agentCliProbeEnv } = await import('./c8ctl-plugin.js');
  const tok = 'ghp_' + 'x'.repeat(36);
  const env = agentCliProbeEnv({ PATH: '/bin', GITHUB_TOKEN: tok, GH_TOKEN: tok }, { ALIAS: tok, FOO: 'bar', GITHUB_PAT: 'other-secret-value-123' }, { brokerActive: true });
  assert.equal(env.PATH, '/bin');
  assert.equal(env.FOO, 'bar');
  for (const k of ['GITHUB_TOKEN', 'GH_TOKEN', 'ALIAS', 'GITHUB_PAT']) assert.equal(env[k], undefined, k);
  const off = agentCliProbeEnv({ GITHUB_TOKEN: tok }, {}, { brokerActive: false });
  assert.equal(off.GITHUB_TOKEN, tok);
});

test('credentialValuesFor retains activation-time values across token rotation (#470 review)', () => {
  const A = 'ghp_' + 'A'.repeat(36), B = 'ghp_' + 'B'.repeat(36);
  const vals = credentialValuesFor(['GITHUB_TOKEN'], { env: {}, resolved: { GITHUB_TOKEN: B }, repoToken: B, extraValues: [A] });
  assert.ok(vals.includes(A) && vals.includes(B));
  assert.ok(!credentialValuesFor(['GITHUB_TOKEN'], { env: {}, resolved: { GITHUB_TOKEN: B }, repoToken: B }).includes(A));
});

test('activationSecretCredValues snapshots only GitHub credential secrets, not model keys (#470)', () => {
  const resolved = { GITHUB_TOKEN: 'ghp_x', OPENAI_API_KEY: 'sk-model', MY_REPO_PAT: 'pat-y' };
  assert.deepEqual(activationSecretCredValues(resolved, { repository: { provider: 'github' } }), ['ghp_x']);
  const withRef = activationSecretCredValues(resolved, { repository: { provider: 'github', authRef: 'MY_REPO_PAT' } });
  assert.ok(withRef.includes('pat-y'));
  assert.ok(!withRef.includes('sk-model'));
  const env = { OPENAI_API_KEY: 'sk-model', GITHUB_TOKEN: 'ghp_x' };
  const stripNames = brokerTokenStripNames({ brokerActive: true, env: {} });
  scrubCredentialEnv(env, { stripNames, secretValues: credentialValuesFor(stripNames, { env: {}, extraValues: activationSecretCredValues(resolved, {}) }) });
  assert.equal(env.OPENAI_API_KEY, 'sk-model');
  assert.equal(env.GITHUB_TOKEN, undefined);
});

test('staleAdoptedWorkerIds: worker-state transitions on restart, recovery and replacement (#476)', () => {
  const liveH = () => ({ exitCode: null, signalCode: null });
  const deadH = () => ({ exitCode: 1, signalCode: null });
  // Adopted across upgrade and still running: stale.
  const w = { id: 'w1', adopted: true, pid: 10, child: liveH() };
  assert.deepEqual(staleAdoptedWorkerIds([w]), ['w1']);
  // Adopted process died (restart backoff): handle exited, pid cleared → not stale,
  // even if a stale adopted flag survived.
  assert.deepEqual(staleAdoptedWorkerIds([{ ...w, pid: null, child: deadH() }]), []);
  assert.deepEqual(staleAdoptedWorkerIds([{ ...w, child: deadH() }]), []);
  // Restarted / recovered by this daemon (startWorker clears adopted).
  assert.deepEqual(staleAdoptedWorkerIds([{ id: 'w1', adopted: false, pid: 11, child: liveH() }]), []);
  // Rescheduled at handoff with a fresh child: no pid until spawned and adopted cleared after.
  assert.deepEqual(staleAdoptedWorkerIds([{ id: 'w2', adopted: true, pid: null, child: null }]), []);
  // Replacement (surge) running beside a retiring adopted process: stale until it exits.
  const old = { adopted: true, pid: 10, exited: false, child: liveH() };
  const s = { id: 'w1', adopted: false, pid: 12, child: liveH(), retiring: [old] };
  assert.deepEqual(staleAdoptedWorkerIds([s]), ['w1']);
  old.exited = true;
  assert.deepEqual(staleAdoptedWorkerIds([s]), []);
  // Fleet status follows: effective once every replacement runs this daemon's code.
  const ok = credentialIsolationStatus({}, 'linux');
  assert.equal(fleetCredentialIsolation(ok, staleAdoptedWorkerIds([s])), ok);
  assert.equal(fleetCredentialIsolation(ok, staleAdoptedWorkerIds([w])).unknown, true);
});
