// Issue #502: workers whose engine credential is rejected (401/403) are
// detected, shown in `supervisor status`, and recover when the profile changes.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { mkdtempSync, writeFileSync, rmSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  c8ctlProfileFingerprint,
  createEngineHealth,
  createProfileChangeWatch,
  engineAuthStatus,
  engineHealthPayload,
  engineHealthTransitionLine,
  filterActivationNoise,
  resolveEngineHealthConfig,
  wrapRawEngineForHealth,
} from './work/engine-health.mjs';
import { coerceEngineHealth } from './lib/engine-health-state.mjs';
import { supervisorBlockedLines } from './lib/supervisor-client.mjs';
import { engineAuthOf, formatSupervisorStatus, supervisorEngineAuthCell } from './supervisor/js/status.mjs';
import { fingerprintC8ctlState } from './c8ctl-isolation.mjs';
import { createRawEngineClient } from './supervisor-engine.mjs';

const OLD = 'old-secret-value-1';
const NEW = 'new-secret-value-2';
const basic = (pw) => `Basic ${Buffer.from(`demo:${pw}`).toString('base64')}`;

// A stub engine that accepts only the CURRENT password.
async function stubEngine() {
  const state = { valid: NEW };
  const srv = createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.headers.authorization !== basic(state.valid)) { res.writeHead(401, { 'content-type': 'text/plain' }); res.end('Unauthorized'); return; }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ jobs: [] }));
    });
  });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${srv.address().port}`, state, close: () => new Promise((r) => { srv.closeAllConnections?.(); srv.close(r); }) };
}

const clientFor = (url, pw) => createRawEngineClient({ baseUrl: url, worker: 'w', authHeaders: { authorization: basic(pw) }, reuseActivations: false });
const req = { type: 't', maxJobsToActivate: 1, lockMs: 1000, requestTimeoutMs: 0 };

test('engineAuthStatus reads structured statuses only (incl. the cause chain)', () => {
  assert.equal(engineAuthStatus(Object.assign(new Error('x'), { status: 401 })), 401);
  assert.equal(engineAuthStatus(new Error('wrap', { cause: { statusCode: 403 } })), 403);
  assert.equal(engineAuthStatus({ response: { status: 401 } }), 401);
  assert.equal(engineAuthStatus(new Error('HTTP 401 mentioned in text only')), null);
  assert.equal(engineAuthStatus(Object.assign(new Error('x'), { status: 500 })), null);
  assert.equal(engineAuthStatus(null), null);
});

test('a stubbed 401 engine flips the worker to auth-rejected within the threshold, one transition line, and recovers on a new credential', async () => {
  const eng = await stubEngine();
  try {
    const lines = [];
    const health = createEngineHealth({
      failures: 5, afterMs: 600_000, authFailures: 3, authAfterMs: 60_000,
      onTransition: (cur, prev) => lines.push(engineHealthTransitionLine(cur, { engine: eng.url, previous: prev, profile: 'prod' })),
    });
    const engine = wrapRawEngineForHealth(clientFor(eng.url, OLD), health);
    for (let i = 0; i < 2; i++) await assert.rejects(engine.activate(req));
    assert.equal(health.state().state, 'reachable', 'below threshold');
    for (let i = 0; i < 3; i++) await assert.rejects(engine.activate(req));
    const s = health.state();
    assert.equal(s.state, 'auth-rejected');
    assert.equal(s.authStatus, 401);
    assert.equal(s.consecutiveFailures, 0, 'a 401 is not an unreachable engine');
    assert.equal(lines.length, 1, 'exactly one transition line');
    assert.match(lines[0], /ENGINE AUTH REJECTED .*HTTP 401.*profile prod.*c8ctl add profile prod/);

    // The profile is updated (the supervisor restarts the worker, which builds a
    // new client from it): the next activation succeeds and the state is ok again.
    const fresh = wrapRawEngineForHealth(clientFor(eng.url, NEW), health);
    await fresh.activate(req);
    assert.equal(health.state().state, 'reachable');
    assert.equal(lines.length, 2);
    assert.match(lines[1], /engine auth ok again/);
    for (const l of lines) { assert.ok(!l.includes(OLD) && !l.includes(NEW)); assert.ok(!l.includes(basic(OLD))); }
    assert.ok(!JSON.stringify(engineHealthPayload(health)).includes(OLD));
  } finally { await eng.close(); }
});

test('time threshold: rejections lasting authAfterMs flag it below the count', () => {
  let t = 1_000;
  const health = createEngineHealth({ authFailures: 100, authAfterMs: 60_000, now: () => t });
  const e401 = Object.assign(new Error('HTTP 401'), { status: 401 });
  health.recordFailure(e401);
  t += 30_000; health.check();
  assert.equal(health.state().state, 'reachable');
  t += 31_000; health.check();
  assert.equal(health.state().state, 'auth-rejected');
});

test('an unreachable engine that starts answering 401 goes straight to auth-rejected; a network error resets the auth streak', () => {
  const health = createEngineHealth({ failures: 1, authFailures: 3 });
  health.recordFailure(new Error('ECONNREFUSED'));
  assert.equal(health.state().state, 'unreachable');
  health.recordFailure(Object.assign(new Error('x'), { status: 403 }));
  assert.equal(health.state().state, 'auth-rejected');
  assert.equal(health.state().authStatus, 403);
  const h2 = createEngineHealth({ failures: 10, authFailures: 3 });
  const e = Object.assign(new Error('x'), { status: 401 });
  h2.recordFailure(e); h2.recordFailure(e);
  h2.recordFailure(new Error('ECONNRESET'));
  h2.recordFailure(e);
  assert.equal(h2.state().state, 'reachable');
});

test('activation noise collapses while auth-rejected', () => {
  const out = [];
  const health = createEngineHealth({ authFailures: 1 });
  health.recordFailure(Object.assign(new Error('x'), { status: 401 }));
  const log = filterActivationNoise({ warn: (m) => out.push(m), info() {} }, health, { cycleMs: 60_000 });
  log.warn('activation error a'); log.warn('activation error b');
  assert.equal(out.length, 1);
  assert.match(out[0], /engine auth rejected \(HTTP 401\)/);
});

test('config: auth thresholds from env > profile > defaults', () => {
  assert.equal(resolveEngineHealthConfig({ env: {} }).authFailures, 3);
  assert.equal(resolveEngineHealthConfig({ env: {} }).authAfterMs, 60_000);
  assert.equal(resolveEngineHealthConfig({ env: { NANO_ENGINE_AUTH_REJECTED_FAILURES: '7' }, profile: { engine: { authRejectedFailures: 4 } } }).authFailures, 7);
  assert.equal(resolveEngineHealthConfig({ env: {}, profile: { engine: { authRejectedAfterMs: 5000 } } }).authAfterMs, 5000);
});

test('supervisor status: STATE auth-rejected, ENGINE AUTH column, JSON field, fix hint, no credential', () => {
  const health = createEngineHealth({ authFailures: 1 });
  health.recordFailure(Object.assign(new Error('activate t: HTTP 401 from http://127.0.0.1:1/v2/jobs/activation'), { status: 401 }));
  const coerced = coerceEngineHealth(JSON.parse(JSON.stringify(engineHealthPayload(health))));
  assert.equal(coerced.state, 'auth-rejected');
  assert.equal(coerced.authStatus, 401);
  assert.deepEqual(engineAuthOf(coerced), { state: 'rejected', status: 401, sinceMs: coerced.sinceMs });
  const w = { id: 'w1', profile: 'coder', args: ['--profile', 'prod'], state: 'running', restarts: 0, uptimeMs: 1, activity: { state: 'idle', jobs: [] }, engine: 'http://127.0.0.1:1', engineHealth: coerced };
  assert.match(supervisorEngineAuthCell(w), /^REJECTED 401 since \d\d:\d\dZ$/);
  const text = formatSupervisorStatus({ running: true, daemon: {}, workers: [w] });
  assert.match(text, /ENGINE AUTH/);
  assert.match(text, /auth-rejected/);
  assert.match(supervisorBlockedLines([w]).join('\n'), /w1 auth-rejected.*c8ctl add profile prod/);
  assert.doesNotMatch(supervisorBlockedLines([w]).join('\n'), /add profile coder/);
  assert.match(supervisorBlockedLines([{ ...w, args: ['--profile=prod'] }]).join('\n'), /c8ctl add profile prod/);
  assert.match(supervisorBlockedLines([{ ...w, args: [] }]).join('\n'), /c8ctl add profile <profile>/);
  const ok = { ...w, engineHealth: coerceEngineHealth({ state: 'reachable' }) };
  assert.equal(supervisorEngineAuthCell(ok), 'ok');
  assert.equal(supervisorEngineAuthCell({ ...w, engineHealth: coerceEngineHealth({ state: 'unreachable' }) }), '?');
  assert.equal(supervisorEngineAuthCell({ ...w, state: 'down' }), '-');
  assert.equal(engineAuthOf(null), null);
});

test('profile change watch: fingerprint of profiles.json/session.json, hashes only', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-auth-'));
  try {
    writeFileSync(join(dir, 'profiles.json'), JSON.stringify({ prod: { password: OLD } }));
    const read = () => c8ctlProfileFingerprint(fingerprintC8ctlState, dir);
    assert.ok(!read().includes(OLD));
    const watch = createProfileChangeWatch({ read });
    assert.equal(watch.changed(), false);
    writeFileSync(join(dir, 'profiles.json'), JSON.stringify({ prod: { password: NEW } }));
    assert.equal(watch.changed(), true);
    assert.equal(createProfileChangeWatch({ read: () => { throw new Error('EACCES'); } }).changed(), false);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('profile change watch: an unreadable profile file is unknown (null), never a change', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-auth-'));
  try {
    writeFileSync(join(dir, 'profiles.json'), '{}');
    const read = () => c8ctlProfileFingerprint(fingerprintC8ctlState, dir);
    const watch = createProfileChangeWatch({ read });
    rmSync(join(dir, 'profiles.json'));
    mkdirSync(join(dir, 'profiles.json')); // exists but readFileSync throws (EISDIR), like EACCES
    assert.equal(read(), null);
    assert.equal(watch.changed(), false);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('auth-rejected worker still becomes unreachable on a non-auth outage (failure count and time)', () => {
  let t = 0;
  const h = createEngineHealth({ authFailures: 1, failures: 3, afterMs: 1000, now: () => t });
  h.recordFailure(Object.assign(new Error('x'), { status: 401 }));
  assert.equal(h.check().state, 'auth-rejected');
  const refused = Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
  for (let i = 0; i < 3; i += 1) h.recordFailure(refused);
  assert.equal(h.check().state, 'unreachable');
  const h2 = createEngineHealth({ authFailures: 1, failures: 100, afterMs: 1000, now: () => t });
  h2.recordFailure(Object.assign(new Error('x'), { status: 403 }));
  h2.recordFailure(refused);
  t = 2000;
  assert.equal(h2.check().state, 'unreachable');
});

test('a discovery success does not clear an activation auth rejection; an activation success does', () => {
  const h = createEngineHealth({ authFailures: 1 });
  h.recordFailure(Object.assign(new Error('x'), { status: 401 }));
  assert.equal(h.check().state, 'auth-rejected');
  h.recordSuccess({ source: 'discovery' });
  assert.equal(h.check().state, 'auth-rejected');
  assert.equal(h.check().authStatus, 401);
  h.recordSuccess();
  assert.equal(h.check().state, 'reachable');
  // Below the threshold: a discovery success must not reset the activation streak either.
  const h2 = createEngineHealth({ authFailures: 2 });
  h2.recordFailure(Object.assign(new Error('x'), { status: 401 }));
  h2.recordSuccess({ source: 'discovery' });
  h2.recordFailure(Object.assign(new Error('x'), { status: 401 }));
  assert.equal(h2.check().state, 'auth-rejected');
});

test('standalone nano work never drains itself on a profile change (no supervisor to respawn it)', async () => {
  const { createAuthRestartHandoff } = await import('./work/auth-restart.mjs');
  const warns = [];
  let drains = 0;
  const h = createAuthRestartHandoff({ activityFile: null, logger: { info() {}, warn: (l) => warns.push(l) }, profileChanged: () => true });
  h.setRequestRestart(() => { drains += 1; });
  h.tick({ isAuthRejected: () => true });
  h.tick({ isAuthRejected: () => true });
  assert.equal(drains, 0);
  assert.equal(warns.length, 1);
  assert.match(warns[0], /restart this `nano work` process/);
});

test('#502 supervised recovery: profile edit drains the rejected worker, respawn activates and logs recovery once', async () => {
  const { createAuthRestartHandoff } = await import('./work/auth-restart.mjs');
  const { existsSync } = await import('node:fs');
  const eng = await stubEngine();
  const dir = mkdtempSync(join(tmpdir(), 'nano-auth-int-'));
  const dataDir = join(dir, 'c8ctl');
  mkdirSync(dataDir);
  const activityFile = join(dir, 'worker.activity');
  const writeProfile = (pw) => writeFileSync(join(dataDir, 'profiles.json'), JSON.stringify({ prod: { password: pw } }));
  const readPassword = () => JSON.parse(readFileSync(join(dataDir, 'profiles.json'), 'utf8')).prod.password;
  const { readFileSync } = await import('node:fs');
  // One "worker process" as built by work-command: client from the profile at
  // creation, health + handoff wired the same way, a drain the supervisor answers.
  const spawnWorker = (log, onDrain) => {
    const profileWatch = createProfileChangeWatch({ read: () => c8ctlProfileFingerprint(fingerprintC8ctlState, dataDir) });
    const logger = { info: (l) => log.push(l), warn: (l) => log.push(l) };
    const handoff = createAuthRestartHandoff({ activityFile, logger, workerEngine: eng.url, profileChanged: () => profileWatch.changed() });
    const health = createEngineHealth({
      authFailures: 2, authAfterMs: 600_000,
      pendingAuthRecovery: handoff.pendingAuthRecovery, onAuthRecovered: handoff.onAuthRecovered,
      onTransition: (cur, prev) => log.push(engineHealthTransitionLine(cur, { engine: eng.url, previous: prev, profile: 'prod' })),
    });
    handoff.setRequestRestart(onDrain);
    const engine = wrapRawEngineForHealth(clientFor(eng.url, readPassword()), health);
    return { engine, health, tick: () => { health.check(); handoff.tick(health); } };
  };
  try {
    writeProfile(OLD);
    const logA = [];
    let drains = 0;
    const a = spawnWorker(logA, () => { drains += 1; });
    for (let i = 0; i < 2; i++) await assert.rejects(a.engine.activate(req));
    a.tick();
    assert.equal(a.health.state().state, 'auth-rejected');
    assert.equal(drains, 0, 'no drain before the profile changes');
    writeProfile(NEW); // operator fixes the credential
    a.tick();
    a.tick();
    assert.equal(drains, 1, 'exactly one drain');
    assert.ok(existsSync(activityFile + '.auth-restart'), 'handoff marker left for the respawn');
    // The supervisor respawns the worker: it builds its client from the edited profile.
    const logB = [];
    const b = spawnWorker(logB, () => assert.fail('the recovered worker must not drain'));
    await b.engine.activate(req);
    await b.engine.activate(req);
    b.tick();
    assert.equal(b.health.state().state, 'reachable');
    assert.equal(logB.filter((l) => /engine auth ok again/.test(l)).length, 1, 'exactly one recovery line');
    assert.ok(!existsSync(activityFile + '.auth-restart'), 'marker consumed');
    for (const l of [...logA, ...logB]) assert.ok(!l.includes(OLD) && !l.includes(NEW));
  } finally { await eng.close(); rmSync(dir, { recursive: true, force: true }); }
});

test('#502 review: shared status parser + respawn recovery', async (t) => {
  await t.test('engineAuthStatus follows the first structured status (findHttpStatus)', async () => {
    const { engineAuthStatus } = await import('./work/engine-health.mjs');
    assert.equal(engineAuthStatus({ status: 503, cause: { status: 401 } }), null);
    assert.equal(engineAuthStatus({ response: { statusCode: 401 } }), 401);
    assert.equal(engineAuthStatus({ status: '403' }), 403);
    assert.equal(engineAuthStatus({ message: 'got 401' }), null);
  });
  await t.test('pendingAuthRecovery fires once on the first successful activation only', async () => {
    const { createEngineHealth } = await import('./work/engine-health.mjs');
    let n = 0;
    const h = createEngineHealth({ pendingAuthRecovery: true, onAuthRecovered: () => { n += 1; } });
    h.recordSuccess({ source: 'discovery' });
    assert.equal(n, 0);
    h.recordSuccess();
    h.recordSuccess();
    assert.equal(n, 1);
    h.dispose();
  });
});

test('#502 respawned worker that is auth-rejected reports recovery only via the transition', async () => {
  const { createEngineHealth } = await import('./work/engine-health.mjs');
  const calls = [];
  const h = createEngineHealth({ authFailures: 1, pendingAuthRecovery: true, onAuthRecovered: (i) => calls.push(i) });
  h.recordFailure({ status: 401 });
  h.recordSuccess();
  assert.deepEqual(calls, [{ reportedByTransition: true }]);
  const calls2 = [];
  const h2 = createEngineHealth({ pendingAuthRecovery: true, onAuthRecovered: (i) => calls2.push(i) });
  h2.recordSuccess();
  assert.deepEqual(calls2, [{ reportedByTransition: false }]);
});
