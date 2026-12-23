// @ts-check
// Issue #467: workers with a missing required secret must not lease jobs.
import './test-support/hermetic-service.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';

import { createSecretPreflight, formatBlockedReason, secretPreflightEnabled, watchableSecretNames, requiredPreflightSecrets } from './secret-preflight.mjs';
import {
  sanitizeJobErrorMessage,
  failProvisioningJob,
  checkWorkerSecrets,
  quickCheckWorkerSecrets,
  readGhAuthTokenAsync,
  ghAuthLastReadFailureReason,
  supervisorStatusSignature,
  describeGhAuthReadOutcome,
  withGhOnPath,
  ghPathNotice,
  supervisorBlockedLines,
  supervisorJobCell,
  buildActivityPayload,
  formatSupervisorStatus,
  loadSupervisorRuntime,
} from './c8ctl-plugin.js';

const quietLogger = { info() {}, warn() {}, error() {} };

function manualTimers() {
  const pending = [];
  return {
    setTimer: (fn, ms) => { const t = { fn, ms }; pending.push(t); return t; },
    clearTimer: (t) => { const i = pending.indexOf(t); if (i >= 0) pending.splice(i, 1); },
    async fire() { const t = pending.shift(); if (t) await t.fn(); },
    pending,
  };
}

test('a worker with an unresolvable secret never activates; recovers without a restart', async () => {
  const rt = await loadSupervisorRuntime();
  const registry = await rt.Effect.runPromise(rt.makeRegistry());
  await rt.Effect.runPromise(registry.add('w1', ['senior:feature'], 1));
  let secret = null;
  const timers = manualTimers();
  const states = [];
  const pf = createSecretPreflight({
    names: ['GITHUB_TOKEN'],
    check: async (names) => ({ missing: secret ? [] : names, reason: 'gh not found on PATH (PATH=/usr/bin)' }),
    setPaused: (on) => rt.Effect.runSync(registry.quiesce(on)),
    onChange: (s) => states.push(s),
    logger: quietLogger,
    setTimer: timers.setTimer,
    clearTimer: timers.clearTimer,
  });
  const st = await pf.start();
  assert.equal(st.blocked, true);
  assert.match(st.reason, /missing secret GITHUB_TOKEN \(gh not found on PATH/);
  // The activation loop polls only `pollTypes`: empty → no activateJobs call.
  assert.deepEqual([...rt.Effect.runSync(registry.pollTypes)], []);
  // Still missing on the backoff re-check → stays blocked.
  await timers.fire();
  assert.equal(pf.state().blocked, true);
  assert.deepEqual([...rt.Effect.runSync(registry.pollTypes)], []);
  // Secret appears → next re-check resumes leasing.
  secret = 'tok';
  await timers.fire();
  assert.equal(pf.state().blocked, false);
  assert.deepEqual([...rt.Effect.runSync(registry.pollTypes)], ['senior:feature']);
  assert.equal(states.at(-1).blocked, false);
  pf.stop();
});

test('backoff grows and a drain keeps the gate shut on recovery', async () => {
  const timers = manualTimers();
  let paused = null;
  let ok = false;
  const pf = createSecretPreflight({
    names: ['X'],
    check: async (n) => ({ missing: ok ? [] : n, reason: '' }),
    setPaused: (on) => { paused = on; },
    isDraining: () => true,
    logger: quietLogger,
    setTimer: timers.setTimer,
    clearTimer: timers.clearTimer,
    minBackoffMs: 10,
    maxBackoffMs: 40,
  });
  await pf.start();
  assert.equal(timers.pending[0].ms, 10);
  await timers.fire();
  assert.equal(timers.pending[0].ms, 20);
  await timers.fire();
  await timers.fire();
  assert.equal(timers.pending[0].ms, 40);
  ok = true;
  await timers.fire();
  assert.equal(pf.state().blocked, false);
  assert.equal(paused, true, 'a draining worker is never un-quiesced');
  pf.stop();
});

test('reportMissing blocks immediately (job-time detection)', async () => {
  const timers = manualTimers();
  let paused = false;
  const pf = createSecretPreflight({ check: async () => ({ missing: [] }), setPaused: (on) => { paused = on; }, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer });
  pf.reportMissing(['API_KEY'], 'not set');
  assert.equal(paused, true);
  assert.equal(pf.state().reason, 'missing secret API_KEY (not set)');
  pf.stop();
});

test('formatBlockedReason and env kill switch', () => {
  assert.equal(formatBlockedReason(['A'], 'x <y>'), 'missing secret A (x y)');
  assert.equal(secretPreflightEnabled({ NANO_SECRET_PREFLIGHT: 'off' }), false);
  assert.equal(secretPreflightEnabled({}), true);
});

test('checkWorkerSecrets falls back to gh and names the failure', async () => {
  const resolver = { resolve: (n) => (n === 'HAVE' ? 'v' : undefined) };
  assert.deepEqual((await checkWorkerSecrets(resolver, ['HAVE', 'GITHUB_TOKEN'], /** @type {any} */ ({ refreshGh: async () => ({ token: 't' }) }))).missing, []);
  const r = await checkWorkerSecrets(resolver, ['GITHUB_TOKEN', 'OTHER'], /** @type {any} */ ({ refreshGh: async () => ({ token: null }) }));
  assert.deepEqual(r.missing, ['GITHUB_TOKEN', 'OTHER']);
});

test('describeGhAuthReadOutcome distinguishes not-found from a failed read', () => {
  assert.equal(describeGhAuthReadOutcome({ error: Object.assign(new Error('spawn gh ENOENT'), { code: 'ENOENT' }), path: '/usr/bin:/bin' }), 'gh not found on PATH (PATH=/usr/bin:/bin)');
  assert.equal(describeGhAuthReadOutcome({ status: 1, stderr: 'error connecting to keyring\n' }), 'gh auth token failed: error connecting to keyring');
  assert.equal(describeGhAuthReadOutcome({ status: 0, stdout: 'gho_x' }), null);
});

test('provisioning errorMessage has no angle brackets and is bounded', () => {
  const m = sanitizeJobErrorMessage(`put GITHUB_TOKEN=<pat> here ${'x'.repeat(2000)}`);
  assert.doesNotMatch(m, /[<>]/);
  assert.ok(m.length <= 500);
});

test('a rejected failJob falls back to a minimal message and logs an error', async () => {
  const calls = [];
  const errors = [];
  const logger = { ...quietLogger, error: (m) => errors.push(m) };
  const settleJob = { fail: async (o) => { calls.push(o); if (calls.length === 1) throw new Error('400 <bad>'); return 'ok'; } };
  const r = await failProvisioningJob(settleJob, { errorMessage: 'missing <x>', retries: 2 }, { logger, label: 'job 1' });
  assert.equal(r, 'ok');
  assert.equal(calls.length, 2);
  assert.equal(calls[0].errorMessage, 'missing x');
  assert.equal(calls[1].retries, 2);
  assert.match(errors[0], /failJob rejected/);
  // Both rejected → still logged as an error, never silent.
  const errs2 = [];
  await failProvisioningJob({ fail: async () => { throw new Error('nope'); } }, { errorMessage: 'm', retries: 0 }, { logger: { ...quietLogger, error: (m) => errs2.push(m) } });
  assert.equal(errs2.length, 2);
  assert.match(errs2[1], /stays activated until its timeout/);
});

test('status shows a blocked worker and its reason', () => {
  const payload = buildActivityPayload(/** @type {any} */ ({ pid: 1, updatedAt: 1, jobs: [], blocked: { blocked: true, reason: 'missing secret GITHUB_TOKEN (gh not found on PATH)', sinceMs: 5 } }));
  assert.equal(payload.blocked.reason, 'missing secret GITHUB_TOKEN (gh not found on PATH)');
  assert.equal(buildActivityPayload(/** @type {any} */ ({ pid: 1, updatedAt: 1, jobs: [], blocked: { blocked: false } })).blocked, null);
  const w = { id: 'w1', profile: 'p', state: 'running', pid: 1, restarts: 0, uptimeMs: 1, activity: { state: 'idle', jobs: [] }, blocked: { reason: 'missing secret GITHUB_TOKEN', sinceMs: Date.now() } };
  assert.equal(supervisorJobCell(w), 'blocked: missing secret GITHUB_TOKEN');
  assert.match(supervisorBlockedLines([w])[0], /worker w1 blocked.*missing secret GITHUB_TOKEN/);
  const out = formatSupervisorStatus({ ok: true, pid: 2, workers: [w] });
  assert.match(out, /\bblocked\b/);
  assert.doesNotMatch(out.split('\n').find((l) => l.includes('w1 ')) || '', /\bidle\b/);
});

test('withGhOnPath adds the gh directory to a headless PATH', () => {
  const r = withGhOnPath({ PATH: '/usr/bin:/bin' }, { exists: (f) => f === '/opt/homebrew/bin/gh', home: '/h' });
  assert.equal(r.ghPath, '/opt/homebrew/bin/gh');
  assert.equal(r.env.PATH, '/usr/bin:/bin:/opt/homebrew/bin');
  assert.match(ghPathNotice(r).text, /added \/opt\/homebrew\/bin/);
  const miss = withGhOnPath({ PATH: '/usr/bin' }, { exists: () => false, home: '/h' });
  assert.equal(miss.ghPath, null);
  assert.equal(ghPathNotice(miss, { PATH: '/usr/bin' }).level, 'warn');
  assert.equal(withGhOnPath({ PATH: '/x' }, { exists: (f) => f === '/x/gh' }).addedDir, null);
});

test('#467 review: an invalid secret name (blank authRef sentinel) is never watched or blocking', async () => {
  assert.deepEqual(watchableSecretNames(['repository.authRef', 'API_KEY', '', null, 'API_KEY']), ['API_KEY']);
  const timers = manualTimers();
  let paused = null;
  const checked = [];
  const pf = createSecretPreflight({
    names: [], check: async (n) => { checked.push([...n]); return { missing: [] }; },
    setPaused: (on) => { paused = on; }, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer,
  });
  pf.reportMissing(['repository.authRef'], 'blank');
  assert.equal(pf.state().blocked, false);
  assert.equal(paused, null);
  await pf.recheck();
  assert.deepEqual(checked.at(-1), []);
  pf.stop();
});

test('#467 review: required secrets are configurable (empty = nothing up front)', () => {
  assert.deepEqual(requiredPreflightSecrets({}), ['GITHUB_TOKEN']);
  assert.deepEqual(requiredPreflightSecrets({ NANO_SECRET_PREFLIGHT_REQUIRE: '' }), []);
  assert.deepEqual(requiredPreflightSecrets({ NANO_SECRET_PREFLIGHT_REQUIRE: 'A, B ,bad.name' }), ['A', 'B']);
});

test('#467 review: an in-flight check superseded by reportMissing never reopens admission', async () => {
  const timers = manualTimers();
  /** @type {any} */ let release;
  let paused = null;
  let n = 0;
  const pf = createSecretPreflight({
    names: ['GITHUB_TOKEN'],
    check: (names) => { n += 1; if (n === 1) return new Promise((r) => { release = () => r({ missing: [] }); }); return Promise.resolve({ missing: names.includes('API_KEY') ? ['API_KEY'] : [] }); },
    setPaused: (on) => { paused = on; }, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer, minBackoffMs: 5,
  });
  const p = pf.start();
  pf.reportMissing(['API_KEY'], 'job said so');
  release();
  await p;
  assert.equal(pf.state().blocked, true, 'stale OK result must not unblock');
  assert.equal(paused, true);
  await timers.fire();
  assert.equal(pf.state().blocked, true, 'fresh check covers API_KEY');
  assert.deepEqual(pf.state().missing, ['API_KEY']);
  pf.stop();
});

test('#467 review: admit() checks secrets before every activation', async () => {
  const timers = manualTimers();
  let present = true;
  let paused = null;
  const pf = createSecretPreflight({
    names: ['GITHUB_TOKEN'], check: async (n) => ({ missing: present ? [] : n }),
    quickCheck: (n) => (present ? [] : n),
    setPaused: (on) => { paused = on; }, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer,
  });
  await pf.start();
  assert.equal(pf.admit(), true);
  present = false;
  assert.equal(pf.admit(), false, 'secret vanished between timer checks');
  assert.equal(paused, true);
  assert.equal(pf.state().blocked, true);
  present = true;
  assert.equal(pf.admit(), false, 'stays shut until the async re-check');
  await timers.fire();
  assert.equal(pf.admit(), true);
  pf.stop();
});

test('#467 review: quickCheckWorkerSecrets uses resolver + cached gh token, never spawns', () => {
  const resolver = { resolve: (n) => (n === 'A' ? 'v' : undefined) };
  assert.deepEqual(quickCheckWorkerSecrets(resolver, ['A', 'B', 'GITHUB_TOKEN'], { cachedGhToken: () => 'tok' }), ['B']);
  assert.deepEqual(quickCheckWorkerSecrets(resolver, ['GITHUB_TOKEN'], { cachedGhToken: () => null }), ['GITHUB_TOKEN']);
});

test('#467 review: a close after a spawn error keeps the missing-executable diagnostic', async () => {
  const { EventEmitter } = await import('node:events');
  const child = /** @type {any} */ (new EventEmitter());
  child.stdout = /** @type {any} */ (new EventEmitter()); child.stderr = /** @type {any} */ (new EventEmitter()); child.kill = () => {};
  const p = readGhAuthTokenAsync({ _spawn: () => child });
  const e = Object.assign(new Error('spawn gh ENOENT'), { code: 'ENOENT' });
  child.emit('error', e);
  child.emit('close', -2);
  await p;
  assert.match(ghAuthLastReadFailureReason(), /gh not found on PATH/);
});

test('#467 review: supervisorStatusSignature changes when a worker blocks/unblocks', () => {
  const w = { id: 'w', state: 'running', pid: 1, activity: null };
  const a = supervisorStatusSignature([w]);
  const b = supervisorStatusSignature([{ ...w, blocked: { reason: 'missing secret X', sinceMs: 5 } }]);
  assert.notEqual(a, b);
});

test('#467 review: a strict GITHUB_TOKEN (explicit secretRef/authRef) never takes the gh fallback', async () => {
  const resolver = { resolve: () => undefined };
  const strict = new Set(['GITHUB_TOKEN']);
  assert.deepEqual(quickCheckWorkerSecrets(resolver, ['GITHUB_TOKEN'], { cachedGhToken: () => 'tok', strict }), ['GITHUB_TOKEN']);
  let spawned = false;
  const r = await checkWorkerSecrets(resolver, ['GITHUB_TOKEN'], /** @type {any} */ ({ refreshGh: async () => { spawned = true; return { token: 't' }; }, strict }));
  assert.deepEqual(r.missing, ['GITHUB_TOKEN']);
  assert.equal(spawned, false);
});

test('#467 review: reportMissing passes strict names to both checks', async () => {
  const timers = manualTimers();
  const seen = [];
  const pf = createSecretPreflight({
    check: async (names, strict) => { seen.push(['check', [...strict]]); return { missing: strict.has('GITHUB_TOKEN') ? ['GITHUB_TOKEN'] : [] }; },
    quickCheck: (names, strict) => { seen.push(['quick', [...strict]]); return []; },
    setPaused: () => {}, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer,
  });
  pf.reportMissing(['GITHUB_TOKEN', 'API_KEY'], '', { strict: ['GITHUB_TOKEN'] });
  assert.equal(pf.state().reason, 'missing secret GITHUB_TOKEN, API_KEY');
  await pf.recheck();
  assert.deepEqual(seen.at(-1), ['check', ['GITHUB_TOKEN']]);
  assert.equal(pf.state().blocked, true, 'gh auth does not reopen a strict requirement');
  pf.stop();
});

test('#467 review: strictness persists while the strict secret is missing and clears once env supplies it', async () => {
  const timers = manualTimers();
  let envHas = false;
  const pf = createSecretPreflight({
    check: async (names, strict) => ({ missing: strict.has('GITHUB_TOKEN') && !envHas ? ['GITHUB_TOKEN'] : [] }),
    quickCheck: (names, strict) => (strict.has('GITHUB_TOKEN') && !envHas ? ['GITHUB_TOKEN'] : []),
    setPaused: () => {}, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer,
  });
  pf.reportMissing(['GITHUB_TOKEN'], '', { strict: ['GITHUB_TOKEN'] });
  await pf.recheck();
  assert.equal(pf.state().blocked, true, 'the reported failure\'s re-check is strict');
  await pf.recheck();
  assert.equal(pf.state().blocked, true, 'gh fallback never reopens a still-missing strict secret');
  envHas = true;
  await pf.recheck();
  assert.equal(pf.state().blocked, false, 'env supplies it: resumes');
  envHas = false;
  assert.equal(pf.admit(), true, 'strictness cleared once resolved; later checks may use gh again');
  pf.stop();
});

test('withGhOnPath finds gh.exe on Windows in PATH and fallback dirs', () => {
  const inPath = withGhOnPath({ PATH: '/w' }, { exists: (f) => f === join('/w', 'gh.exe'), platform: 'win32', home: '/h' });
  assert.equal(inPath.ghPath, join('/w', 'gh.exe'));
  assert.equal(inPath.addedDir, null);
  const fb = withGhOnPath({ PATH: '/x' }, { exists: (f) => f === join('/fb', 'gh.exe'), extraDirs: ['/fb'], platform: 'win32', home: null });
  assert.equal(fb.addedDir, '/fb');
  assert.equal(withGhOnPath({ PATH: '/w' }, { exists: (f) => f === join('/w', 'gh.exe'), platform: 'linux', home: null, extraDirs: [] }).ghPath, null);
});

test('#467 review: a throwing recheck keeps a blocked worker paused and retries on backoff', async () => {
  const timers = manualTimers();
  let paused = false;
  let mode = 'throw';
  const pf = createSecretPreflight({
    check: async () => { if (mode === 'throw') throw new Error('boom'); return { missing: [] }; },
    setPaused: (on) => { paused = on; }, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer,
  });
  pf.reportMissing(['API_KEY'], 'not set');
  await pf.recheck();
  assert.equal(paused, true);
  assert.equal(pf.state().blocked, true);
  assert.equal(timers.pending.length, 1);
  mode = 'ok';
  await timers.fire();
  assert.equal(paused, false);
  assert.equal(pf.state().blocked, false);
  pf.stop();
});

test('#467 review: a throwing startup check does not block an unblocked worker', async () => {
  const timers = manualTimers();
  let paused = false;
  const pf = createSecretPreflight({ check: async () => { throw new Error('boom'); }, setPaused: (on) => { paused = on; }, logger: quietLogger, setTimer: timers.setTimer, clearTimer: timers.clearTimer });
  await pf.start();
  assert.equal(paused, false);
  assert.equal(pf.state().blocked, false);
  pf.stop();
});
