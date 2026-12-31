// Unit tests for the worker-supervisor pure helpers (see the `supervisor`
// command). These cover the deterministic, side-effect-free pieces: work-flag
// reconstruction, unique worker-id assignment, restart backoff, the control
// socket's newline-delimited JSON framing, the status summariser, and the
// status table renderer. The daemon/socket/attach lifecycle is I/O-bound and is
// exercised separately.
import './test-support/hermetic-service.mjs'; // issue #325: no real LaunchAgents/units
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { createInterface } from 'node:readline';
import { PassThrough } from 'node:stream';

import {
  reconstructWorkArgs,
  writeRetargetSidecar,
  advanceRetargetSignal,
  resolveConnectionProfile,
  withConnectionProfileArg,
  supervisorWorkerId,
  autoWorkerName,
  sanitizeNameToken,
  isValidWorkerName,
  randomNameSuffix,
  extractNameFlag,
  parseInstancesCount,
  extractInstancesFlag,
  redactWorkArgs,
  supervisorBackoffMs,
  encodeFrame,
  decodeFrames,
  formatDuration,
  summarizeSupervisorWorker,
  formatSupervisorStatus,
  statusFromState,
  supervisorDaemonDescriptor,
  formatSupervisorLogsLines,
  reageSupervisorStatus,
  clampToWidth,
  createSupervisorLiveView,
  printSupervisorStatus,
  supervisorStatusSignature,
  supervisorJobCell,
  supervisorEngineCell,
  supervisorAgenticCell,
  agenticStateForTarget,
  normalizeAgenticMessage,
  buildActivityPayload,
  withSettlementPendingMarker,
  composeFencedSettleJob,
  isLeaseLostSettleError,
  pruneActivationGuard,
  bindJobSettle,
  countSupervisorInFlight,
  activityMarkerReadyFor,
  drainSignalReadyFor,
  workerPredatesSignalReady,
  incompatibleSnapshotWorkers,
  unknownSnapshotWorkers,
  classifySnapshotCompat,
  snapshotRecActivityFile,
  reloadReadyTimeoutMsFor,
  awaitSnapshotCompat,
  reloadCredentialsReady,
  waitForChildExit,
  supervisorWorkerActivityFile,
  SETTLEMENT_PENDING_GHOST_TTL_MS,
  WORK_FORWARD_FLAGS,
} from './c8ctl-plugin.js';
import { inputEchoRows, uniformReadlineEcho, upgradeStatusSignature } from './supervisor/js/status.mjs';

// --- reconstructWorkArgs ---------------------------------------------------

test('reconstructWorkArgs emits value flags as --flag value', () => {
  assert.deepEqual(
    reconstructWorkArgs({ 'recovery-window': '300000', 'job-timeout': '600000' }),
    ['--job-timeout', '600000', '--recovery-window', '300000'],
  );
});

test('reconstructWorkArgs emits boolean flags only when true, with no value', () => {
  assert.deepEqual(reconstructWorkArgs({ stream: true, 'keep-runs': false }), ['--stream']);
  assert.deepEqual(reconstructWorkArgs({ stream: 'true' }), ['--stream']);
});

test('reconstructWorkArgs parses booleans via coerceBool (string spellings)', () => {
  // c8ctl may pass boolean flags as strings; forwarding must match workAgent's
  // coerceBool semantics so `'1'`/`'yes'`/`'on'` still enable the flag and
  // `'0'`/`'no'`/`'off'` still drop it.
  assert.deepEqual(reconstructWorkArgs({ stream: '1', 'keep-runs': 'yes' }), ['--keep-runs', '--stream']);
  assert.deepEqual(reconstructWorkArgs({ stream: 'on' }), ['--stream']);
  assert.deepEqual(reconstructWorkArgs({ stream: '0', 'keep-runs': 'off' }), []);
  // A truthy string spelling of --auto also gates --auto-scope forwarding.
  assert.deepEqual(
    reconstructWorkArgs({ auto: 'on', 'auto-scope': 'my-app' }),
    ['--auto', '--auto-scope', 'my-app'],
  );
});

test('reconstructWorkArgs repeats list flags once per item', () => {
  assert.deepEqual(
    reconstructWorkArgs({ 'job-type': ['a:b', 'c:d'], env: 'X=1' }),
    ['--env', 'X=1', '--job-type', 'a:b', '--job-type', 'c:d'],
  );
});

test('reconstructWorkArgs forwards --auto and --auto-scope to supervised workers', () => {
  assert.deepEqual(reconstructWorkArgs({ auto: true }), ['--auto']);
  // --auto-scope without --auto is dropped: forwarding the orphan flag would
  // make the supervised worker exit fast ("--auto-scope requires --auto") and
  // wedge the supervisor into a crash/restart loop.
  assert.deepEqual(reconstructWorkArgs({ auto: false, 'auto-scope': 'my-app' }), []);
  assert.deepEqual(reconstructWorkArgs({ 'auto-scope': 'my-app' }), []);
  assert.deepEqual(
    reconstructWorkArgs({ auto: true, 'auto-scope': 'my-app' }),
    ['--auto', '--auto-scope', 'my-app'],
  );
});

test('reconstructWorkArgs ignores unknown flags and empty strings', () => {
  assert.deepEqual(reconstructWorkArgs({ nope: 'x', sandbox: '' }), []);
  assert.deepEqual(reconstructWorkArgs(null), []);
  assert.deepEqual(reconstructWorkArgs('not an object'), []);
});

test('reconstructWorkArgs forwards the container sandbox pair', () => {
  assert.deepEqual(
    reconstructWorkArgs({ sandbox: 'docker', image: 'ghcr.io/acme/agent:1' }),
    ['--sandbox', 'docker', '--image', 'ghcr.io/acme/agent:1'],
  );
});

test('WORK_FORWARD_FLAGS never includes non-work flags like port or worker', () => {
  assert.ok(!('port' in WORK_FORWARD_FLAGS));
  assert.ok(!('worker' in WORK_FORWARD_FLAGS));
  assert.ok(!('attach' in WORK_FORWARD_FLAGS));
});

// --- connection profile (--profile) resolution & forwarding ----------------
// jwulf/c8ctl-plugin-nano#189: `work`/`supervisor` must honour c8ctl's global
// `--profile <name>` (delivered on the handler ctx as `ctx.profile`) instead of
// always connecting to the active session profile.

test('resolveConnectionProfile returns the ctx profile, trimmed', () => {
  assert.equal(resolveConnectionProfile({ profile: 'nano-validate' }), 'nano-validate');
  assert.equal(resolveConnectionProfile({ profile: '  spaced  ' }), 'spaced');
});

test('resolveConnectionProfile is undefined when ctx carries no profile', () => {
  // undefined → createClient(undefined) resolves the active profile itself,
  // byte-identical to the old no-arg call.
  assert.equal(resolveConnectionProfile(undefined), undefined);
  assert.equal(resolveConnectionProfile(null), undefined);
  assert.equal(resolveConnectionProfile({}), undefined);
  assert.equal(resolveConnectionProfile({ profile: '' }), undefined);
  assert.equal(resolveConnectionProfile({ profile: '   ' }), undefined);
  assert.equal(resolveConnectionProfile({ profile: 42 }), undefined);
});

test('withConnectionProfileArg pins the explicit or active connection profile (#351)', () => {
  const prev = globalThis.c8ctl;
  try {
    globalThis.c8ctl = { activeProfile: 'local' };
    // Override differing from active → forwarded as a c8ctl global --profile
    // token appended to the reconstructed work argv.
    assert.deepEqual(
      withConnectionProfileArg(['--auto'], { profile: 'nano-validate' }),
      ['--auto', '--profile', 'nano-validate'],
    );
    // #351: an override equal to the active profile, or no override at all,
    // still PINS the profile active at add time — a later `c8ctl use profile X`
    // must not retarget the fleet on its next restart.
    assert.deepEqual(withConnectionProfileArg(['--auto'], { profile: 'local' }), ['--auto', '--profile', 'local']);
    assert.deepEqual(withConnectionProfileArg(['--auto'], undefined), ['--auto', '--profile', 'local']);
    globalThis.c8ctl = {};
    // No active profile known and no override → argv untouched.
    assert.deepEqual(withConnectionProfileArg(['--auto'], undefined), ['--auto']);
    assert.deepEqual(withConnectionProfileArg(undefined, { profile: 'nano-validate' }), ['--profile', 'nano-validate']);
  } finally {
    if (prev === undefined) delete globalThis.c8ctl; else globalThis.c8ctl = prev;
  }
});

// --- supervisorWorkerId ----------------------------------------------------

test('supervisorWorkerId returns the bare profile when free', () => {
  assert.equal(supervisorWorkerId('reviewer', new Set()), 'reviewer');
});

test('supervisorWorkerId disambiguates duplicates with #N', () => {
  assert.equal(supervisorWorkerId('reviewer', new Set(['reviewer'])), 'reviewer#2');
  assert.equal(supervisorWorkerId('reviewer', new Set(['reviewer', 'reviewer#2'])), 'reviewer#3');
});

test('supervisorWorkerId accepts an array of taken ids and falls back on blanks', () => {
  assert.equal(supervisorWorkerId('coder', ['coder']), 'coder#2');
  assert.equal(supervisorWorkerId('', new Set()), 'worker');
});

// --- sanitizeNameToken -----------------------------------------------------

test('sanitizeNameToken lowercases nothing but strips unsafe chars and trims separators', () => {
  assert.equal(sanitizeNameToken('reviewer', 'x'), 'reviewer');
  assert.equal(sanitizeNameToken('My Worker!', 'x'), 'My-Worker');
  assert.equal(sanitizeNameToken('  --weird__name--  ', 'x'), 'weird__name');
});

test('sanitizeNameToken falls back when the result would be empty', () => {
  assert.equal(sanitizeNameToken('', 'fallback'), 'fallback');
  assert.equal(sanitizeNameToken('***', 'fallback'), 'fallback');
  assert.equal(sanitizeNameToken(null, 'fallback'), 'fallback');
});

// --- isValidWorkerName -----------------------------------------------------

test('isValidWorkerName accepts safe id tokens (trimmed)', () => {
  assert.equal(isValidWorkerName('reviewer'), true);
  assert.equal(isValidWorkerName('reviewer-eu.2_beta'), true);
  assert.equal(isValidWorkerName('  reviewer  '), true); // trimmed first
});

test('isValidWorkerName rejects blanks, non-strings, and unsafe chars', () => {
  assert.equal(isValidWorkerName(''), false);
  assert.equal(isValidWorkerName('   '), false);
  assert.equal(isValidWorkerName(null), false);
  assert.equal(isValidWorkerName(123), false);
  // `:` would corrupt the broker `‹name›:‹jobType›` form:
  assert.equal(isValidWorkerName('faker:1'), false);
  // path separators / traversal must never reach a log filename:
  assert.equal(isValidWorkerName('a/b'), false);
  assert.equal(isValidWorkerName('../etc'), false);
  assert.equal(isValidWorkerName('has space'), false);
});

test('isValidWorkerName rejects names that would collide on the sanitized log file', () => {
  // `faker:1` and `faker_1` both sanitize to worker-faker_1.log; rejecting the
  // former (`:` unsafe) prevents two distinct workers sharing one log file.
  assert.equal(isValidWorkerName('faker:1'), false);
  assert.equal(isValidWorkerName('faker_1'), true);
});

// --- randomNameSuffix ------------------------------------------------------

test('randomNameSuffix is a lowercase hex string of the requested byte length', () => {
  assert.match(randomNameSuffix(4), /^[0-9a-f]{8}$/);
  assert.match(randomNameSuffix(2), /^[0-9a-f]{4}$/);
});

// --- autoWorkerName --------------------------------------------------------

test('autoWorkerName builds ‹short-host›-‹profile›-‹random› with injected parts', () => {
  assert.equal(
    autoWorkerName('reviewer', { host: 'MBP.local', rand: () => 'abcd' }),
    'mbp-reviewer-abcd',
  );
});

test('autoWorkerName uses the first dot-label of the host, lowercased', () => {
  assert.equal(
    autoWorkerName('coder', { host: 'Build-Box.eu.example.com', rand: () => '01ff' }),
    'build-box-coder-01ff',
  );
});

test('autoWorkerName sanitizes each segment and applies fallbacks', () => {
  assert.equal(autoWorkerName('', { host: '', rand: () => '' }), 'host-worker-0');
});

test('autoWorkerName varies with the random suffix (distinct rand → distinct name)', () => {
  // Deterministic: inject a rand that yields two distinct suffixes and assert the
  // suffix drives the name apart — the property that keeps two same-profile
  // workers distinct — without relying on probability.
  const seq = ['aaaa', 'bbbb'];
  let i = 0;
  const rand = () => seq[i++];
  const a = autoWorkerName('reviewer', { host: 'h', rand });
  const b = autoWorkerName('reviewer', { host: 'h', rand });
  assert.equal(a, 'h-reviewer-aaaa');
  assert.equal(b, 'h-reviewer-bbbb');
  assert.notEqual(a, b);
});

// --- extractNameFlag -------------------------------------------------------

test('extractNameFlag pulls --name <val> out of the token list', () => {
  assert.deepEqual(
    extractNameFlag(['--name', 'alice', '--job-timeout', '600000']),
    { name: 'alice', rest: ['--job-timeout', '600000'] },
  );
});

test('extractNameFlag supports --name=val and -n forms', () => {
  assert.deepEqual(extractNameFlag(['--name=bob', '--stream']), { name: 'bob', rest: ['--stream'] });
  assert.deepEqual(extractNameFlag(['-n', 'carol']), { name: 'carol', rest: [] });
  assert.deepEqual(extractNameFlag(['-n=dave']), { name: 'dave', rest: [] });
});

test('extractNameFlag last occurrence wins and blanks yield undefined', () => {
  assert.deepEqual(extractNameFlag(['--name', 'a', '--name', 'b']), { name: 'b', rest: [] });
  assert.deepEqual(extractNameFlag(['--name']), { name: undefined, rest: [] });
  assert.deepEqual(extractNameFlag([]), { name: undefined, rest: [] });
  assert.deepEqual(extractNameFlag(null), { name: undefined, rest: [] });
});

// --- parseInstancesCount ---------------------------------------------------

test('parseInstancesCount defaults to 1 for absent/blank input', () => {
  assert.deepEqual(parseInstancesCount(undefined), { count: 1 });
  assert.deepEqual(parseInstancesCount(null), { count: 1 });
  assert.deepEqual(parseInstancesCount(''), { count: 1 });
  assert.deepEqual(parseInstancesCount('  '), { count: 1 });
});

test('parseInstancesCount accepts a positive whole number (string or number)', () => {
  assert.deepEqual(parseInstancesCount('3'), { count: 3 });
  assert.deepEqual(parseInstancesCount(5), { count: 5 });
  assert.deepEqual(parseInstancesCount(' 2 '), { count: 2 });
});

test('parseInstancesCount takes the last occurrence when repeated (array)', () => {
  assert.deepEqual(parseInstancesCount(['2', '4']), { count: 4 });
});

test('parseInstancesCount rejects non-integers, zero and negatives', () => {
  assert.ok(parseInstancesCount('0').error);
  assert.ok(parseInstancesCount('-1').error);
  assert.ok(parseInstancesCount('1.5').error);
  assert.ok(parseInstancesCount('abc').error);
  assert.ok(parseInstancesCount(true).error); // bare `--instances` with no value
});

test('parseInstancesCount rejects counts over the per-command cap', () => {
  assert.deepEqual(parseInstancesCount('64'), { count: 64 });
  assert.ok(parseInstancesCount('65').error);
});

test('parseInstancesCount over-cap error names the command label', () => {
  // Default label preserves the supervisor-add rerun hint: `supervisor add`
  // accumulates workers, so re-running really does let you add more.
  assert.match(parseInstancesCount('65').error, /run "supervisor add" again/);
  // Workforce entries are updated in place, so the cap is a hard per-entry
  // maximum — the rerun hint would be misleading and is intentionally omitted.
  const wf = parseInstancesCount('65', 'workforce add').error;
  assert.doesNotMatch(wf, /again/);
  assert.match(wf, /per-entry maximum/);
});

// --- extractInstancesFlag --------------------------------------------------

test('extractInstancesFlag pulls --instances <val> out of the token list', () => {
  assert.deepEqual(
    extractInstancesFlag(['--instances', '3', '--job-timeout', '600000']),
    { count: 3, rest: ['--job-timeout', '600000'] },
  );
});

test('extractInstancesFlag supports --instances=val and leaves other flags intact', () => {
  assert.deepEqual(extractInstancesFlag(['--instances=4', '--stream']), { count: 4, rest: ['--stream'] });
});

test('extractInstancesFlag defaults to 1 when absent and forwards a trailing bare flag as absent', () => {
  assert.deepEqual(extractInstancesFlag(['--stream']), { count: 1, rest: ['--stream'] });
  assert.deepEqual(extractInstancesFlag(['--stream', '--instances']), { count: 1, rest: ['--stream'] });
  assert.deepEqual(extractInstancesFlag([]), { count: 1, rest: [] });
  assert.deepEqual(extractInstancesFlag(null), { count: 1, rest: [] });
});

test('extractInstancesFlag surfaces a validation error while still stripping the flag', () => {
  const r = extractInstancesFlag(['--instances', '0', '--stream']);
  assert.ok(r.error);
  assert.deepEqual(r.rest, ['--stream']);
});

// --- redactWorkArgs --------------------------------------------------------

test('redactWorkArgs masks --env values but preserves the name and other flags', () => {
  assert.deepEqual(
    redactWorkArgs(['--job-timeout', '600000', '--env', 'TOKEN=s3cr3t', '--stream']),
    ['--job-timeout', '600000', '--env', 'TOKEN=***', '--stream'],
  );
});

test('redactWorkArgs masks multiple --env values and a bare (=-less) value', () => {
  assert.deepEqual(
    redactWorkArgs(['--env', 'A=1', '--env', 'B=2', '--env', 'JUSTNAME']),
    ['--env', 'A=***', '--env', 'B=***', '--env', '***'],
  );
});

test('redactWorkArgs masks the inline --env=NAME=VALUE form', () => {
  assert.deepEqual(
    redactWorkArgs(['--env=TOKEN=s3cr3t', '--stream']),
    ['--env=TOKEN=***', '--stream'],
  );
  assert.deepEqual(redactWorkArgs(['--env=JUSTNAME']), ['--env=***']);
});

test('redactWorkArgs leaves argv without --env untouched and tolerates non-arrays', () => {
  assert.deepEqual(redactWorkArgs(['--sandbox', 'docker']), ['--sandbox', 'docker']);
  assert.deepEqual(redactWorkArgs(undefined), []);
  assert.deepEqual(redactWorkArgs(['--env']), ['--env']); // trailing flag, no value
});

// --- supervisorBackoffMs ---------------------------------------------------

test('supervisorBackoffMs grows exponentially and caps', () => {
  assert.equal(supervisorBackoffMs(0), 1000);
  assert.equal(supervisorBackoffMs(1), 2000);
  assert.equal(supervisorBackoffMs(2), 4000);
  assert.equal(supervisorBackoffMs(5), 30000); // 32000 capped to 30000
  assert.equal(supervisorBackoffMs(100), 30000);
  assert.equal(supervisorBackoffMs(-3), 1000);
});

// --- framing ---------------------------------------------------------------

test('encodeFrame terminates each frame with a single newline', () => {
  const s = encodeFrame({ op: 'status' });
  assert.equal(s, '{"op":"status"}\n');
});

test('decodeFrames parses complete frames and keeps the remainder', () => {
  const { frames, rest } = decodeFrames('{"a":1}\n{"b":2}\n{"c":3');
  assert.deepEqual(frames, [{ a: 1 }, { b: 2 }]);
  assert.equal(rest, '{"c":3');
});

test('decodeFrames skips blank and malformed lines without throwing', () => {
  const { frames, rest } = decodeFrames('\n{"ok":true}\nnot-json\n');
  assert.deepEqual(frames, [{ ok: true }]);
  assert.equal(rest, '');
});

test('encode → decode round-trips an object', () => {
  const obj = { op: 'add', profile: 'reviewer', args: ['--job-timeout', '600000'] };
  const { frames } = decodeFrames(encodeFrame(obj));
  assert.deepEqual(frames[0], obj);
});

// --- formatDuration --------------------------------------------------------

test('formatDuration humanises compactly', () => {
  assert.equal(formatDuration(0), '0s');
  assert.equal(formatDuration(45_000), '45s');
  assert.equal(formatDuration(90_000), '1m30s');
  assert.equal(formatDuration(3_660_000), '1h1m');
  assert.equal(formatDuration(90_000_000), '1d1h');
});

// --- summarizeSupervisorWorker --------------------------------------------

test('summarizeSupervisorWorker marks a dead pid as down with no uptime', () => {
  // pid 1 is init/launchd — alive but not us; use a pid that cannot exist.
  const row = summarizeSupervisorWorker(
    { id: 'reviewer', profile: 'reviewer', pid: 2 ** 30, startedAt: new Date().toISOString(), restarts: 3, lastExit: 'code 1' },
  );
  assert.equal(row.state, 'down');
  assert.equal(row.pid, null);
  assert.equal(row.uptimeMs, 0);
  assert.equal(row.restarts, 3);
  assert.equal(row.lastExit, 'code 1');
});

test('summarizeSupervisorWorker reports a live pid as running with uptime', () => {
  const now = Date.now();
  const row = summarizeSupervisorWorker(
    { id: 'self', profile: 'p', pid: process.pid, startedAt: new Date(now - 5000).toISOString(), restarts: 0 },
    now,
  );
  assert.equal(row.state, 'running');
  assert.equal(row.pid, process.pid);
  assert.ok(row.uptimeMs >= 5000 && row.uptimeMs < 6000);
});

test('summarizeSupervisorWorker reports a stopping worker distinctly', () => {
  const row = summarizeSupervisorWorker({ id: 'x', profile: 'p', pid: process.pid, stopping: true });
  assert.equal(row.state, 'stopping');
});

test('summarizeSupervisorWorker carries the per-worker logFile through', () => {
  const row = summarizeSupervisorWorker({
    id: 'reviewer', profile: 'reviewer', pid: process.pid,
    logFile: '/state/logs/supervisor/worker-reviewer.log',
  });
  assert.equal(row.logFile, '/state/logs/supervisor/worker-reviewer.log');
});

test('summarizeSupervisorWorker logFile is null when the source record has none', () => {
  const row = summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid });
  assert.equal(row.logFile, null);
});

// --- formatSupervisorLogsLines / log discoverability -----------------------

test('formatSupervisorLogsLines lists the daemon log, each worker log, and a tail hint', () => {
  const now = Date.now();
  const lines = formatSupervisorLogsLines({
    daemon: { pid: process.pid, logFile: '/state/logs/supervisor/daemon.log' },
    workers: [
      summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid, logFile: '/state/logs/supervisor/worker-reviewer.log' }, now),
      summarizeSupervisorWorker({ id: 'coder', profile: 'coder', pid: 2 ** 30, logFile: '/state/logs/supervisor/worker-coder.log' }, now),
    ],
  });
  const text = lines.join('\n');
  assert.match(text, /Logs:/);
  assert.match(text, /daemon\s+\/state\/logs\/supervisor\/daemon\.log/);
  assert.match(text, /reviewer\s+\/state\/logs\/supervisor\/worker-reviewer\.log/);
  assert.match(text, /coder\s+\/state\/logs\/supervisor\/worker-coder\.log/);
  assert.match(text, /c8ctl nano supervisor logs/);
});

test('formatSupervisorLogsLines omits the section when no log path is known', () => {
  const lines = formatSupervisorLogsLines({ daemon: { pid: process.pid }, workers: [] });
  assert.deepEqual(lines, []);
});

test('formatSupervisorStatus surfaces log locations in the populated table', () => {
  const now = Date.now();
  const text = formatSupervisorStatus({
    daemon: { pid: process.pid, logFile: '/state/logs/supervisor/daemon.log' },
    workers: [
      summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid, startedAt: new Date(now - 1000).toISOString(), logFile: '/state/logs/supervisor/worker-reviewer.log' }, now),
    ],
  });
  assert.match(text, /Logs:/);
  assert.match(text, /daemon\s+\/state\/logs\/supervisor\/daemon\.log/);
  assert.match(text, /reviewer\s+\/state\/logs\/supervisor\/worker-reviewer\.log/);
});

test('formatSupervisorStatus surfaces the daemon log even with no workers', () => {
  const text = formatSupervisorStatus({
    daemon: { pid: process.pid, logFile: '/state/logs/supervisor/daemon.log' },
    workers: [],
  });
  assert.match(text, /No workers/);
  assert.match(text, /Logs:/);
  assert.match(text, /daemon\s+\/state\/logs\/supervisor\/daemon\.log/);
});

// --- formatSupervisorStatus ------------------------------------------------

test('formatSupervisorStatus renders a header and a row per worker', () => {
  const now = Date.now();
  const text = formatSupervisorStatus({
    daemon: { pid: process.pid, startedAt: new Date(now).toISOString(), socket: '/tmp/x.sock' },
    workers: [
      summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid, startedAt: new Date(now - 1000).toISOString(), restarts: 0 }, now),
      summarizeSupervisorWorker({ id: 'coder', profile: 'coder', pid: 2 ** 30, restarts: 2, lastExit: 'code 1' }, now),
    ],
  });
  assert.match(text, /daemon pid:/);
  assert.match(text, /PROFILE/);
  assert.match(text, /reviewer/);
  assert.match(text, /coder/);
  assert.match(text, /code 1/);
});

test('formatSupervisorStatus guides the operator when there are no workers', () => {
  const text = formatSupervisorStatus({ daemon: { pid: process.pid }, workers: [] });
  assert.match(text, /No workers/);
  assert.match(text, /supervisor add/);
});

test('formatSupervisorStatus surfaces the daemon version for version-based debugging', () => {
  const text = formatSupervisorStatus({
    daemon: { pid: process.pid, version: '9.9.9-test', socket: '/tmp/x.sock' },
    workers: [],
  });
  assert.match(text, /version:\s+9\.9\.9-test/);
});

// Regression for the socket-unreachable fallback in `supervisor status`: when
// the daemon pid is alive but its control socket is temporarily down, status is
// rendered from the persisted state via `statusFromState`. That object must
// carry the persisted `version` (and other daemon fields) through, or the
// fallback silently drops the version and misses the feature's visibility
// guarantee. See PR #228.
test('statusFromState threads the persisted daemon version through the socket-unreachable fallback', () => {
  const running = {
    pid: process.pid,
    startedAt: '2026-09-11T00:00:00.000Z',
    version: '7.7.7-fallback',
    socket: '/tmp/y.sock',
    logFile: '/tmp/supervisor-daemon.log',
    workers: [],
  };
  const status = statusFromState(running);
  assert.equal(status.daemon.version, '7.7.7-fallback');
  assert.equal(status.daemon.pid, running.pid);
  assert.equal(status.daemon.startedAt, running.startedAt);
  assert.equal(status.daemon.socket, running.socket);
  // The fallback must also carry the daemon log location, or `supervisor logs`
  // loses it during a control-socket outage. See PR #228.
  assert.equal(status.daemon.logFile, running.logFile);
  // And the rendered table must actually show the version to the operator.
  assert.match(formatSupervisorStatus(status), /version:\s+7\.7\.7-fallback/);
});

// Regression (thread 4118745101): the non-restartable config-failure latch
// (`configFailed`) is only on the daemon's in-memory worker. `persist()` must
// carry it into the worker records, or the socket-unreachable fallback
// (`statusFromState()` over `supervisor.json`) reconstructs the worker with
// configFailed=false and a stopped config-failed worker becomes visually
// indistinguishable from an ordinary down worker. This pins both the round-trip
// (a persisted record's configFailed survives) AND the render (`down (config)`).
test('statusFromState carries the persisted configFailed latch and renders it distinctly', () => {
  const running = {
    pid: process.pid,
    startedAt: '2026-09-11T00:00:00.000Z',
    version: '7.7.7-fallback',
    socket: '/tmp/y.sock',
    logFile: '/tmp/supervisor-daemon.log',
    // A persisted worker record as written by persist(): down (pid null) with
    // the config-failure latch set.
    workers: [
      { id: 'bad', profile: 'misconfigured', args: [], pid: null, startedAt: null, restarts: 0, lastExit: 'code 78', stopping: false, logFile: null, configFailed: true },
      { id: 'crashed', profile: 'coder', args: [], pid: null, startedAt: null, restarts: 3, lastExit: 'code 1', stopping: false, logFile: null, configFailed: false },
    ],
  };
  const status = statusFromState(running);
  const bad = status.workers.find((w) => w.id === 'bad');
  const crashed = status.workers.find((w) => w.id === 'crashed');
  assert.equal(bad.configFailed, true, 'persisted configFailed survives the fallback reconstruction');
  assert.equal(bad.state, 'down', 'a config-failed worker is down');
  assert.equal(crashed.configFailed, false, 'an ordinary crashed worker is not config-failed');
  const text = formatSupervisorStatus(status);
  assert.match(text, /down \(config\)/, 'the config-failed worker renders down (config)');
  // The ordinary crashed worker stays a plain `down`, not `down (config)`.
  const crashedRow = text.split('\n').find((l) => l.includes('crashed'));
  assert.ok(crashedRow && !crashedRow.includes('(config)'), 'an ordinary down worker is NOT flagged config');
});


// `status` frame (`statusFrame()`), and the socket-unreachable fallback
// (`statusFromState()`) all build their `daemon` descriptor from the SAME
// `supervisorDaemonDescriptor` helper, so a field added to one path (e.g.
// `version`, then `logFile`) can never be silently dropped by another. This
// pins the descriptor's field set — a regression that drops `version` or
// `logFile` from the daemon build path reddens here instead of leaving the
// fabricated-status tests green. See PR #228.
test('supervisorDaemonDescriptor carries every persisted daemon field (single source of truth)', () => {
  const d = supervisorDaemonDescriptor({
    pid: 4321,
    startedAt: '2026-09-11T01:02:03.000Z',
    version: '8.8.8-daemon',
    socket: '/tmp/z.sock',
    logFile: '/tmp/z-daemon.log',
  });
  assert.deepEqual(d, {
    pid: 4321,
    startedAt: '2026-09-11T01:02:03.000Z',
    version: '8.8.8-daemon',
    socket: '/tmp/z.sock',
    logFile: '/tmp/z-daemon.log',
  });
  // #367 review: the repeat-safe capability is passed through, never defaulted.
  assert.equal(supervisorDaemonDescriptor({ pid: 1, repeatStopSafe: true }).repeatStopSafe, true);
  assert.equal('repeatStopSafe' in supervisorDaemonDescriptor({ pid: 1 }), false);
});

// --- printSupervisorStatus (output-channel regression guard) ----------------
//
// Regression guard for the "literal \n, no line-wrapping" defect: the aligned
// status table was printed via logger.info(), and in `--output json` mode the
// c8ctl host logger JSON-wraps an info message, escaping every real newline to a
// two-character `\n` and collapsing the table onto one line. The fix routes the
// table through logger.output() (verbatim in every mode). These tests fake the
// host logger's real json-mode semantics so a revert to info() fails here.

/** Faithful stand-in for the c8ctl host logger in `--output json` mode. */
function fakeJsonModeLogger() {
  const stdout = [];
  return {
    stdout,
    // info(): host wraps + JSON.stringifies (escapes newlines) — the buggy path.
    info(message) { stdout.push(JSON.stringify({ status: 'info', message })); },
    warn() {},
    error() {},
    debug() {},
    // output(): host writes primary content to stdout as-is in every mode.
    output(content) { stdout.push(String(content)); },
  };
}

const SAMPLE_STATUS = {
  daemon: { pid: process.pid, startedAt: new Date().toISOString(), socket: '/tmp/x.sock' },
  workers: [
    summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid, restarts: 0 }, Date.now()),
    summarizeSupervisorWorker({ id: 'coder', profile: 'coder', pid: 2 ** 30, restarts: 1 }, Date.now()),
  ],
};

test('printSupervisorStatus renders real newlines in json mode (not escaped literals)', () => {
  const logger = fakeJsonModeLogger();
  printSupervisorStatus(logger, SAMPLE_STATUS);

  const emitted = logger.stdout.join('');
  // The table must survive verbatim: multiple real lines...
  assert.ok(emitted.split('\n').length > 2, 'status table should span multiple real lines');
  assert.match(emitted, /reviewer/);
  assert.match(emitted, /coder/);
  // ...and must NOT be JSON-wrapped nor contain a literal backslash-n sequence.
  assert.doesNotMatch(emitted, /\\n/, 'newlines must not be escaped to literal \\n');
  assert.doesNotMatch(emitted, /"status":"info"/, 'table must not be wrapped in a json info envelope');
});

test('printSupervisorStatus routes preformatted output through logger.output()', () => {
  let outputCalls = 0;
  let infoCalls = 0;
  const logger = {
    info() { infoCalls++; },
    warn() {}, error() {}, debug() {},
    output() { outputCalls++; },
  };
  printSupervisorStatus(logger, SAMPLE_STATUS);
  assert.equal(outputCalls, 1, 'should use output() for preformatted table');
  assert.equal(infoCalls, 0, 'must not use info() for preformatted table');
});

test('printSupervisorStatus falls back to info() for a logger without output()', () => {
  let captured = null;
  const logger = { info(m) { captured = m; }, warn() {}, error() {}, debug() {} };
  printSupervisorStatus(logger, SAMPLE_STATUS);
  assert.match(captured, /reviewer/);
});

// --- supervisorJobCell (per-job activity rendering) ------------------------

test('supervisorJobCell shows the job key a worker is servicing', () => {
  const row = { state: 'running', activity: { state: 'busy', jobs: [{ key: '2251799813685249', type: 'senior:pr-review', sinceMs: 5000 }] } };
  const cell = supervisorJobCell(row);
  assert.match(cell, /2251799813685249/);
  assert.match(cell, /\(5s\)/); // includes how long it has been on the job
});

test('supervisorJobCell shows idle for a live worker with no in-flight job', () => {
  assert.equal(supervisorJobCell({ state: 'running', activity: { state: 'idle', jobs: [] } }), 'idle');
});

test('supervisorJobCell counts extra concurrent jobs beyond the first', () => {
  const row = { state: 'running', activity: { state: 'busy', jobs: [
    { key: 'A', type: 't', sinceMs: 1000 },
    { key: 'B', type: 't', sinceMs: 2000 },
    { key: 'C', type: 't', sinceMs: 3000 },
  ] } };
  assert.match(supervisorJobCell(row), /^A \+2 \(1s\)$/);
});

test('supervisorJobCell is - for a down worker and ? for an alive non-reporter', () => {
  assert.equal(supervisorJobCell({ state: 'down', activity: null }), '-');
  assert.equal(supervisorJobCell({ state: 'stopping', activity: null }), '-');
  assert.equal(supervisorJobCell({ state: 'running', activity: null }), '?');
});

// #254: a job whose fenced settle failed rides the marker as a settlement-pending
// ghost — the JOB cell surfaces the stuck window instead of a bare `idle`.
test('supervisorJobCell surfaces a settlement-pending job on an otherwise idle worker', () => {
  const row = { state: 'running', activity: { state: 'idle', jobs: [
    { key: '77', type: 'senior:feature', sinceMs: 4000, settlementPending: true, settlePhase: 'complete' },
  ] } };
  const cell = supervisorJobCell(row);
  assert.match(cell, /^77 settlement-pending \(4s\)$/);
});

test('supervisorJobCell counts extra settlement-pending ghosts and folds them into a running job', () => {
  // Only ghosts: first shown, rest counted.
  const onlyGhosts = { state: 'running', activity: { state: 'idle', jobs: [
    { key: 'G1', type: 't', sinceMs: 1000, settlementPending: true },
    { key: 'G2', type: 't', sinceMs: 2000, settlementPending: true },
  ] } };
  assert.match(supervisorJobCell(onlyGhosts), /^G1 settlement-pending \+1 \(1s\)$/);
  // A running job + a ghost: the running job leads, the ghost is folded into +N.
  const mixed = { state: 'running', activity: { state: 'busy', jobs: [
    { key: 'R1', type: 't', sinceMs: 3000 },
    { key: 'G1', type: 't', sinceMs: 5000, settlementPending: true },
  ] } };
  assert.match(supervisorJobCell(mixed), /^R1 \+1 \(3s\)$/);
});

// --- summarizeSupervisorWorker reads the on-disk activity marker -----------

test('summarizeSupervisorWorker surfaces a live worker\'s serviced job from its marker', async (t) => {
  const { mkdtempSync, mkdirSync, writeFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join, dirname } = await import('node:path');
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-activity-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  t.after(() => {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    try { rmSync(home, { recursive: true, force: true }); } catch { /* best effort */ }
  });

  // A marker whose pid matches the (live) worker pid → busy on that job.
  const file = supervisorWorkerActivityFile('reviewer');
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify({ pid: process.pid, busy: true, jobs: [{ key: 'JOB-1', type: 'senior:pr-review', since: Date.now() - 2000 }] }));
  const busy = summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid });
  assert.equal(busy.activity.state, 'busy');
  assert.equal(busy.activity.jobs[0].key, 'JOB-1');

  // A stale marker from a previous incarnation (different pid) is ignored.
  writeFileSync(file, JSON.stringify({ pid: 999999999, busy: true, jobs: [{ key: 'STALE', since: Date.now() }] }));
  const guarded = summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid });
  assert.equal(guarded.activity, null);

  // No marker at all → idle-with-no-report (null), rendered as '?'.
  const other = summarizeSupervisorWorker({ id: 'never-reported', profile: 'x', pid: process.pid });
  assert.equal(other.activity, null);
});

// #254: a marker carrying ONLY a settlement-pending ghost reads as idle-state
// (the worker no longer runs it) but the ghost + its flag ride through so the
// JOB cell can surface the stuck settlement window.
test('summarizeSupervisorWorker reads a settlement-pending ghost as idle-state but keeps the flag', async (t) => {
  const { mkdtempSync, mkdirSync, writeFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join, dirname } = await import('node:path');
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-activity-sp-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  t.after(() => {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    try { rmSync(home, { recursive: true, force: true }); } catch { /* best effort */ }
  });

  const file = supervisorWorkerActivityFile('stuck');
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify({
    pid: process.pid, busy: false,
    jobs: [{ key: 'JOB-SP', type: 'senior:feature', since: Date.now() - 3000, settlementPending: true, settlePhase: 'complete' }],
  }));
  const row = summarizeSupervisorWorker({ id: 'stuck', profile: 'stuck', pid: process.pid });
  // A pure ghost does NOT mark the worker busy.
  assert.equal(row.activity.state, 'idle');
  assert.equal(row.activity.jobs[0].settlementPending, true);
  assert.equal(row.activity.jobs[0].settlePhase, 'complete');
  // and the JOB cell surfaces the stuck window rather than a bare `idle`.
  assert.match(supervisorJobCell(row), /^JOB-SP settlement-pending/);
});

// #254: the read-time TTL filter is the ONLY expiry path once an idle worker
// stops calling writeActivity, so a ghost older than SETTLEMENT_PENDING_GHOST_TTL_MS
// must be dropped when the marker is read — otherwise the prior indefinite-ghost
// behavior silently returns. A 3s-old ghost (above) exercises the keep path; this
// exercises the expire path.
test('summarizeSupervisorWorker drops a settlement-pending ghost older than the TTL at read time', async (t) => {
  const { mkdtempSync, mkdirSync, writeFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join, dirname } = await import('node:path');
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-activity-sp-exp-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  t.after(() => {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    try { rmSync(home, { recursive: true, force: true }); } catch { /* best effort */ }
  });

  const file = supervisorWorkerActivityFile('stale');
  mkdirSync(dirname(file), { recursive: true });
  // A ghost whose settle failed just over the TTL ago, on a worker that has since
  // gone quiet (so writeActivity never pruned it).
  writeFileSync(file, JSON.stringify({
    pid: process.pid, busy: false,
    jobs: [{ key: 'JOB-STALE', type: 'senior:feature', since: Date.now() - (SETTLEMENT_PENDING_GHOST_TTL_MS + 60_000), settlementPending: true, settlePhase: 'complete' }],
  }));
  const row = summarizeSupervisorWorker({ id: 'stale', profile: 'stale', pid: process.pid });
  // The expired ghost is filtered out entirely: no jobs, idle state, idle cell.
  assert.deepEqual(row.activity.jobs, []);
  assert.equal(row.activity.state, 'idle');
  assert.equal(supervisorJobCell(row), 'idle');
});

// --- supervisorStatusSignature (live-view change detection) ----------------

// Build a public worker view the way the daemon does, but without touching the
// on-disk activity marker: pass activity inline via a fake summarize input by
// constructing the shape summarizeSupervisorWorker returns.
const pub = ({ id = 'w', profile = id, state = 'running', pid = 1, restarts = 0, lastExit = null, activity = null, engine = null, agentic = null }) =>
  ({ id, profile, pid, state, restarts, uptimeMs: 0, lastExit, args: [], activity, engine, agentic });

test('supervisorStatusSignature is stable across ticking durations', () => {
  const a = pub({ activity: { state: 'busy', jobs: [{ key: 'pr.review', type: 'senior', sinceMs: 1000 }] } });
  const b = pub({ activity: { state: 'busy', jobs: [{ key: 'pr.review', type: 'senior', sinceMs: 99999 }] } });
  // Different uptime / job age must NOT change the signature.
  a.uptimeMs = 5; b.uptimeMs = 500000;
  assert.equal(supervisorStatusSignature([a]), supervisorStatusSignature([b]));
});

test('supervisorStatusSignature changes when a worker goes idle -> busy', () => {
  const idle = pub({ activity: { state: 'idle', jobs: [] } });
  const busy = pub({ activity: { state: 'busy', jobs: [{ key: 'pr.finalize', type: null, sinceMs: 1 }] } });
  assert.notEqual(supervisorStatusSignature([idle]), supervisorStatusSignature([busy]));
});

test('supervisorStatusSignature changes when the serviced job key changes', () => {
  const one = pub({ activity: { state: 'busy', jobs: [{ key: 'pr.review', type: 's', sinceMs: 1 }] } });
  const two = pub({ activity: { state: 'busy', jobs: [{ key: 'pr.persist', type: 's', sinceMs: 1 }] } });
  assert.notEqual(supervisorStatusSignature([one]), supervisorStatusSignature([two]));
});

test('supervisorStatusSignature is order-insensitive for concurrent jobs', () => {
  const j = (keys) => pub({ activity: { state: 'busy', jobs: keys.map((k, i) => ({ key: k, type: null, sinceMs: i })) } });
  assert.equal(
    supervisorStatusSignature([j(['a', 'b'])]),
    supervisorStatusSignature([j(['b', 'a'])]),
  );
});

test('supervisorStatusSignature reflects state, restarts, pid and lastExit changes', () => {
  const base = pub({ pid: 10, restarts: 0, lastExit: null });
  assert.notEqual(supervisorStatusSignature([base]), supervisorStatusSignature([pub({ pid: 11, restarts: 0, lastExit: null })]));
  assert.notEqual(supervisorStatusSignature([base]), supervisorStatusSignature([pub({ pid: 10, restarts: 1, lastExit: null })]));
  assert.notEqual(supervisorStatusSignature([base]), supervisorStatusSignature([pub({ pid: 10, restarts: 0, lastExit: 'code 1' })]));
  assert.notEqual(supervisorStatusSignature([base]), supervisorStatusSignature([pub({ state: 'down', pid: 10 })]));
});

test('supervisorStatusSignature tracks the worker set (add/remove)', () => {
  const a = pub({ id: 'a' });
  const b = pub({ id: 'b' });
  assert.notEqual(supervisorStatusSignature([a]), supervisorStatusSignature([a, b]));
  assert.equal(supervisorStatusSignature([]), supervisorStatusSignature([]));
});

test('supervisorStatusSignature tracks a profile change on the same worker id', () => {
  const before = pub({ id: 'a', profile: 'reviewer' });
  const after = pub({ id: 'a', profile: 'coder' });
  assert.notEqual(supervisorStatusSignature([before]), supervisorStatusSignature([after]));
});

test('supervisorStatusSignature tolerates a non-array input', () => {
  assert.equal(supervisorStatusSignature(null), '[]');
  assert.equal(supervisorStatusSignature(undefined), '[]');
});

// --- summarizeSupervisorWorker carries absolute base epochs -----------------
// The pinned in-place console re-ages durations locally on its own tick, so the
// snapshot must expose the absolute base times (not just the snapshot-time
// durations) for uptime and each in-flight job. (issue #83)

test('summarizeSupervisorWorker exposes startedAtMs for a live worker', () => {
  const now = Date.now();
  const startedAt = new Date(now - 5000).toISOString();
  const w = summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid, startedAt, restarts: 0 }, now);
  assert.equal(w.startedAtMs, new Date(startedAt).getTime());
  assert.equal(w.uptimeMs, 5000);
});

test('summarizeSupervisorWorker leaves startedAtMs null for a down worker', () => {
  const w = summarizeSupervisorWorker({ id: 'coder', profile: 'coder', pid: 2 ** 30, restarts: 1 }, Date.now());
  assert.equal(w.startedAtMs, null);
  assert.equal(w.uptimeMs, 0);
});

// --- engine + agentic channel visibility (issue #99) -----------------------
// A supervised worker reports which engine it polls and its agentic-visibility
// channel status in its activity marker, so `supervisor status` (and the
// interactive live view, which shares formatSupervisorStatus) show whether
// presence actually reached the Workforce hub — the signal missing behind
// "workers are connected to the engine but the Cockpit is empty".

test('summarizeSupervisorWorker surfaces engine + agentic status from the marker', async (t) => {
  const { mkdtempSync, mkdirSync, writeFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join, dirname } = await import('node:path');
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-agentic-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  t.after(() => {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    try { rmSync(home, { recursive: true, force: true }); } catch { /* best effort */ }
  });

  const file = supervisorWorkerActivityFile('reviewer');
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify({
    pid: process.pid,
    busy: false,
    jobs: [],
    engine: 'http://engine.local:8080',
    agentic: { status: 'connected', mode: 'local', url: 'ws://engine.local:3000/agentic', discovered: { project: 'Workforce', port: 3000, host: 'engine.local' } },
  }));
  const row = summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid });
  assert.equal(row.engine, 'http://engine.local:8080');
  assert.equal(row.agentic.status, 'connected');
  assert.equal(row.agentic.mode, 'local');
  assert.equal(row.agentic.discovered.host, 'engine.local');

  // A stale-pid marker is ignored for engine/agentic too (not just jobs).
  writeFileSync(file, JSON.stringify({ pid: 999999999, engine: 'http://stale:8080', agentic: { status: 'connected' } }));
  const guarded = summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid });
  assert.equal(guarded.engine, null);
  assert.equal(guarded.agentic, null);
});

test('summarizeSupervisorWorker leaves engine/agentic null for a down worker', () => {
  const row = summarizeSupervisorWorker({ id: 'coder', profile: 'coder', pid: 2 ** 30, restarts: 1 });
  assert.equal(row.engine, null);
  assert.equal(row.agentic, null);
});

test('supervisorEngineCell shows the engine authority (host:port), — when down, ? when not reporting', () => {
  assert.equal(supervisorEngineCell({ state: 'running', activity: { state: 'idle', jobs: [] }, engine: 'http://engine.local:8080' }), 'engine.local:8080');
  assert.equal(supervisorEngineCell({ state: 'down', activity: null, engine: null }), '-');
  assert.equal(supervisorEngineCell({ state: 'running', activity: null, engine: null }), '?');
  // A reporting worker on an older build (marker without engine) → ?
  assert.equal(supervisorEngineCell({ state: 'running', activity: { state: 'idle', jobs: [] }, engine: null }), '?');
  // A non-URL engine string falls back to the raw value.
  assert.equal(supervisorEngineCell({ state: 'running', activity: { state: 'idle', jobs: [] }, engine: 'localhost:8080' }), 'localhost:8080');
});

test('supervisorAgenticCell shows the channel status word, — when down, ? when not reporting', () => {
  const cell = (agentic, extra = {}) => supervisorAgenticCell({ state: 'running', activity: { state: 'idle', jobs: [] }, agentic, ...extra });
  assert.equal(cell({ status: 'connected' }), 'connected');
  assert.equal(cell({ status: 'connecting' }), 'connecting');
  assert.equal(cell({ status: 'disconnected' }), 'disconnected');
  assert.equal(cell({ status: 'advisory' }), 'advisory');
  assert.equal(cell({ status: 'off' }), 'off');
  assert.equal(supervisorAgenticCell({ state: 'down', activity: null, agentic: null }), '-');
  assert.equal(supervisorAgenticCell({ state: 'running', activity: null, agentic: null }), '?');
  // Reporting worker on an older build (marker without agentic) → ?
  assert.equal(cell(null), '?');
});

test('formatSupervisorStatus renders ENGINE and AGENTIC columns with values', () => {
  const now = Date.now();
  const worker = {
    id: 'rev', profile: 'rev', pid: process.pid, state: 'running', restarts: 0,
    uptimeMs: 1000, lastExit: null, args: [],
    activity: { state: 'idle', jobs: [] },
    engine: 'http://engine.local:8080',
    agentic: { status: 'connected', mode: 'local' },
  };
  const text = formatSupervisorStatus({ daemon: { pid: process.pid }, workers: [worker] });
  assert.match(text, /ENGINE/);
  assert.match(text, /AGENTIC/);
  assert.match(text, /engine\.local:8080/);
  assert.match(text, /connected/);
});

test('supervisorStatusSignature changes on an agentic status transition', () => {
  const connecting = pub({ activity: { state: 'idle', jobs: [] }, agentic: { status: 'connecting' } });
  const connected = pub({ activity: { state: 'idle', jobs: [] }, agentic: { status: 'connected' } });
  assert.notEqual(supervisorStatusSignature([connecting]), supervisorStatusSignature([connected]));
});

// --- agenticStateForTarget: the activity-marker PRODUCER (issue #99) --------
// The reader/renderer tests above prove a well-formed marker renders; these
// cover the seam that WRITES it, so a regression that leaves supervised workers
// stuck at `?`/`starting` is caught even though the readers pass.
test('agenticStateForTarget maps off/advisory/connect the way the marker producer writes them', () => {
  // off — the off-switch is set.
  assert.deepEqual(agenticStateForTarget({ status: 'off' }), { status: 'off' });

  // advisory — retains the discovery diagnostic message (missing API / timeout /
  // non-Nano endpoint) so the supervisor can tell them apart, not just `advisory`.
  assert.deepEqual(
    agenticStateForTarget({ status: 'advisory', message: 'projects API absent' }),
    { status: 'advisory', message: 'projects API absent' },
  );
  // advisory with no message still records the key (null), never undefined.
  assert.deepEqual(agenticStateForTarget({ status: 'advisory' }), { status: 'advisory', message: null });

  // connect — 'connecting' until the socket opens, carrying mode/url/discovery.
  const secure = agenticStateForTarget(
    { status: 'connect', config: { secure: true, url: 'wss://hub/agentic', discovered: { project: 'WF', port: 3000, host: 'h' } } },
    (u) => `redacted:${u}`,
  );
  assert.deepEqual(secure, {
    status: 'connecting',
    mode: 'secure',
    url: 'redacted:wss://hub/agentic',
    discovered: { project: 'WF', port: 3000, host: 'h' },
  });
  const local = agenticStateForTarget({ status: 'connect', config: { secure: false, url: 'ws://h/agentic' } });
  assert.equal(local.status, 'connecting');
  assert.equal(local.mode, 'local');
  assert.equal(local.discovered, null);

  // ambiguous is a caller hard-stop that never reaches the marker → degrades to off.
  assert.deepEqual(agenticStateForTarget({ status: 'ambiguous', message: 'x' }), { status: 'off' });
});

test('agenticStateForTarget connect state layers into connect/disconnect transitions', () => {
  // The channel lifecycle merges a status word onto the base state
  // (`{ ...state, status }`); assert connect→disconnect preserves the carried
  // target fields and that a failure message can ride alongside under the
  // contract `agentic.message` field (#99).
  const base = agenticStateForTarget({ status: 'connect', config: { secure: false, url: 'ws://h/agentic', discovered: { project: 'WF' } } });
  const connected = { ...base, status: 'connected' };
  assert.equal(connected.status, 'connected');
  assert.equal(connected.mode, 'local');
  assert.deepEqual(connected.discovered, { project: 'WF' });

  const disconnected = { ...base, status: 'disconnected', message: 'ECONNREFUSED' };
  assert.equal(disconnected.status, 'disconnected');
  assert.equal(disconnected.message, 'ECONNREFUSED');
  // The carried target fields survive the transition so the cell can still show WHERE.
  assert.deepEqual(disconnected.discovered, { project: 'WF' });
  // The renderer still reduces either transition to the status word.
  assert.equal(supervisorAgenticCell({ state: 'running', activity: { state: 'idle', jobs: [] }, agentic: connected }), 'connected');
  assert.equal(supervisorAgenticCell({ state: 'running', activity: { state: 'idle', jobs: [] }, agentic: disconnected }), 'disconnected');
});

test('normalizeAgenticMessage collapses close-info / errors into the contract message field', () => {
  // The marker's diagnostic field is `agentic.message` (#99) on BOTH the live
  // onDisconnect path (close `info`) and the create-failure catch path (Error),
  // so a hub drop explains WHY. Nothing useful → null (a clean status word).
  assert.equal(normalizeAgenticMessage(null), null);
  assert.equal(normalizeAgenticMessage(undefined), null);
  assert.equal(normalizeAgenticMessage(''), null);
  assert.equal(normalizeAgenticMessage('  boom  '), 'boom');
  assert.equal(normalizeAgenticMessage(new Error('ECONNREFUSED')), 'ECONNREFUSED');
  // Close-info shapes the transport passes to onDisconnect.
  assert.equal(normalizeAgenticMessage({ code: 1006, reason: 'abnormal' }), 'abnormal (code 1006)');
  assert.equal(normalizeAgenticMessage({ reason: 'going away' }), 'going away');
  assert.equal(normalizeAgenticMessage({ code: 1011 }), 'close code 1011');
  assert.equal(normalizeAgenticMessage({ local: true }), 'closed locally');
  assert.equal(normalizeAgenticMessage({ local: false }), 'connection dropped');
  // An info object with nothing to say → null, so the marker just shows the status.
  assert.equal(normalizeAgenticMessage({}), null);
});

// --- buildActivityPayload: the marker payload the producer WRITES ------------
// agenticStateForTarget above covers the agentic-status field; this covers the
// whole marker object writeActivity() serializes, so a regression that dropped
// `engine` or `agentic` (leaving the Engine/Agentic columns stuck at `?`) or
// desynced `busy` from `jobs` is caught even though the reader/renderer tests
// pass on a hand-written marker.
test('buildActivityPayload carries engine + agentic and derives busy from jobs', () => {
  // Idle: no jobs → busy:false, engine + agentic present verbatim.
  const idle = buildActivityPayload({
    pid: 4242,
    updatedAt: 1000,
    jobs: [],
    engine: 'http://localhost:8080',
    agentic: { status: 'connected', mode: 'local' },
  });
  assert.deepEqual(idle, {
    pid: 4242,
    updatedAt: 1000,
    busy: false,
    jobs: [],
    engine: 'http://localhost:8080',
    agentic: { status: 'connected', mode: 'local' },
    readyAt: null,
    signalReadyAt: null,
    drainIdleAt: null,
    // #293: the cached gh token's identity (fingerprint/scopes/age — never the
    // value) rides the marker so `supervisor status` can show it; null when the
    // producer did not stamp it (an un-primed cache / older worker).
    ghAuth: null,
    // #309: the daemon pid this worker's parent-death watchdog guards; null
    // until the producer stamps it (a standalone `nano work` has no watchdog).
    // The daemon-upgrade handoff reads it as the retarget ack.
    watchdogPid: null,
    // #340: code version + drain start (null when not stamped). `jobTypeCount`
    // is omitted entirely when unknown so older readers fall back to readyAt.
    version: null,
    drainStartedAt: null,
    // #467: the secret-preflight block (reason + sinceMs); null when not blocked.
    blocked: null,
    engineHealth: null,
    transport: null, // #548
  });

  // Busy: jobs present → busy:true; the live job list rides through untouched.
  const jobs = [{ key: '99', type: 'senior:pr-review', since: 500 }];
  const busy = buildActivityPayload({
    pid: 7, updatedAt: 2000, jobs, engine: null, agentic: { status: 'starting' },
  });
  assert.equal(busy.busy, true);
  assert.deepEqual(busy.jobs, jobs);
  // engine is always recorded (null, never undefined) so the reader sees the key.
  assert.equal(busy.engine, null);
  assert.ok('engine' in busy);
  assert.deepEqual(busy.agentic, { status: 'starting' });

  // A missing/non-array jobs list degrades to empty + idle, never throws.
  const noJobs = buildActivityPayload({ pid: 1, updatedAt: 3, jobs: undefined, engine: 'e', agentic: { status: 'off' } });
  assert.deepEqual(noJobs.jobs, []);
  assert.equal(noJobs.busy, false);
  // readyAt: null until the worker's activation loop is up; passes through verbatim
  // once stamped (the supervisor's rolling reload gates on it, so it must survive).
  assert.equal(noJobs.readyAt, null, 'readyAt defaults to null (not-yet-ready)');
  const ready = buildActivityPayload({ pid: 1, updatedAt: 3, jobs: [], engine: 'e', agentic: { status: 'off' }, readyAt: 4242 });
  assert.equal(ready.readyAt, 4242, 'a stamped readyAt rides through untouched');
});

test('activityMarkerReadyFor: a marker is ready only with a finite readyAt AND a matching pid (#253)', () => {
  // Happy path: this child's marker, stamped ready.
  assert.equal(activityMarkerReadyFor({ pid: 4242, readyAt: 100 }, 4242), true);
  // Not-yet-ready: no readyAt (activation loop hasn't reported in).
  assert.equal(activityMarkerReadyFor({ pid: 4242, readyAt: null }, 4242), false);
  assert.equal(activityMarkerReadyFor({ pid: 4242 }, 4242), false);
  // Stale marker: a readyAt from a PREVIOUS incarnation (foreign pid) must NOT
  // satisfy the gate for the freshly spawned replacement — the core of the fix.
  assert.equal(activityMarkerReadyFor({ pid: 999999, readyAt: 100 }, 4242), false);
  // A non-finite readyAt is never ready; a missing marker is never ready.
  assert.equal(activityMarkerReadyFor({ pid: 4242, readyAt: NaN }, 4242), false);
  assert.equal(activityMarkerReadyFor(null, 4242), false);
});

test('drainSignalReadyFor: retarget gate uses the handler-installed stamp, not leasing readiness (#309 review, #331)', () => {
  // A healthy --auto worker with no deployed types never stamps readyAt, but its
  // SIGUSR2 handler is installed — it must be retargetable.
  assert.equal(drainSignalReadyFor({ pid: 7, readyAt: null, signalReadyAt: 50 }, 7), true);
  // #331: NO readyAt fallback. `readyAt` marks leasing readiness, which is NOT
  // the same moment the SIGUSR2 handler is armed — a stand-in / older worker can
  // stamp `readyAt` before installing its handler. Signalling on `readyAt` alone
  // delivered SIGUSR2 to a worker with no handler, so Node's DEFAULT action
  // terminated it mid-handoff (observed under CPU load). The gate is strictly
  // `signalReadyAt`, the dedicated "handler armed" stamp.
  assert.equal(drainSignalReadyFor({ pid: 7, readyAt: 50 }, 7), false);
  assert.equal(drainSignalReadyFor({ pid: 7, readyAt: 50, signalReadyAt: null }, 7), false);
  // Neither stamp: handler may not be installed (default SIGUSR2 = terminate).
  assert.equal(drainSignalReadyFor({ pid: 7, readyAt: null, signalReadyAt: null }, 7), false);
  // Foreign/stale marker or none at all never passes.
  assert.equal(drainSignalReadyFor({ pid: 8, signalReadyAt: 50 }, 7), false);
  assert.equal(drainSignalReadyFor(null, 7), false);
  // The producer publishes the stamp (null until set).
  assert.equal(buildActivityPayload({ pid: 7, updatedAt: 1, jobs: [], agentic: {}, signalReadyAt: 9 }).signalReadyAt, 9);
  assert.equal(buildActivityPayload({ pid: 7, updatedAt: 1, jobs: [], agentic: {} }).signalReadyAt, null);
});

test('reloadCredentialsReady: only signal a worker whose reload listener is proven installed (#293)', () => {
  // Happy path: worker exists, pid alive, marker ready for THIS pid.
  assert.equal(reloadCredentialsReady({ pid: 4242 }, { pid: 4242, readyAt: 100 }, true), true);
  // A freshly spawned worker that has NOT yet installed its SIGUSR1 handler
  // (no readyAt) must be SKIPPED — signalling it would start the inspector
  // instead of reloading. This is the core of the fix.
  assert.equal(reloadCredentialsReady({ pid: 4242 }, { pid: 4242, readyAt: null }, true), false);
  assert.equal(reloadCredentialsReady({ pid: 4242 }, null, true), false);
  // A stale marker from a previous incarnation (foreign pid) must not satisfy
  // the gate for the current child.
  assert.equal(reloadCredentialsReady({ pid: 4242 }, { pid: 111, readyAt: 100 }, true), false);
  // A dead or absent worker is never signalled regardless of a ready marker.
  assert.equal(reloadCredentialsReady({ pid: 4242 }, { pid: 4242, readyAt: 100 }, false), false);
  assert.equal(reloadCredentialsReady(null, { pid: 4242, readyAt: 100 }, true), false);
});

test('waitForChildExit removes its exit listener on timeout — no listener accumulation across polls (#253)', async () => {
  // A fake long-lived child: never exits, so every poll resolves via timeout.
  const child = new EventEmitter();
  child.exitCode = null;
  child.signalCode = null;
  // The readiness poll calls waitForChildExit ~every 100ms for up to 30s. Simulate
  // many poll cycles: if the timeout path leaked its `exit` listener (the pre-fix
  // bug), the count would climb with each call and eventually warn.
  for (let i = 0; i < 50; i++) {
    await waitForChildExit(child, 1);
  }
  assert.equal(child.listenerCount('exit'), 0, 'no exit listeners retained after timed-out polls');

  // The child eventually exits: an armed wait still resolves and cleans up.
  const p = waitForChildExit(child, 10_000);
  child.exitCode = 0;
  child.emit('exit', 0, null);
  await p;
  assert.equal(child.listenerCount('exit'), 0, 'exit path also removes its listener');
});

// #254: a settlement-pending ghost must not make an idle worker look busy.
test('buildActivityPayload derives busy from running jobs, not settlement-pending ghosts', () => {
  const onlyGhost = buildActivityPayload({
    pid: 1, updatedAt: 1,
    jobs: [{ key: '5', type: 't', since: 10, settlementPending: true }],
    engine: null, agentic: { status: 'off' },
  });
  assert.equal(onlyGhost.busy, false);
  // the ghost still rides the marker so status can render it
  assert.equal(onlyGhost.jobs.length, 1);

  const mixed = buildActivityPayload({
    pid: 1, updatedAt: 1,
    jobs: [
      { key: '5', type: 't', since: 10, settlementPending: true },
      { key: '6', type: 't', since: 20 },
    ],
    engine: null, agentic: { status: 'off' },
  });
  assert.equal(mixed.busy, true);
});

// #254: withSettlementPendingMarker records a failed fenced settle then re-throws.
test('withSettlementPendingMarker marks a stuck settle and re-throws unchanged', async () => {
  const calls = [];
  const boom = new Error('lease lost (409 JobLeaseMismatch)');
  const inner = {
    complete: async () => { throw boom; },
    fail: async () => { throw boom; },
  };
  const job = { jobKey: '900', type: 'senior:feature', leaseToken: 'tok' };
  const wrapped = withSettlementPendingMarker(inner, job, (j, phase) => calls.push([j.jobKey, phase]));
  await assert.rejects(() => wrapped.complete({ ok: 1 }), /lease lost/);
  await assert.rejects(() => wrapped.fail({ retries: 0 }), /lease lost/);
  assert.deepEqual(calls, [['900', 'complete'], ['900', 'fail']]);
});

test('withSettlementPendingMarker is a pass-through on a successful settle', async () => {
  let marked = 0;
  const inner = { complete: async (v) => ({ done: v }), fail: async () => 'failed' };
  const wrapped = withSettlementPendingMarker(inner, { jobKey: '1' }, () => { marked++; });
  assert.deepEqual(await wrapped.complete({ a: 1 }), { done: { a: 1 } });
  assert.equal(await wrapped.fail({}), 'failed');
  assert.equal(marked, 0);
});

test('withSettlementPendingMarker never lets a recorder throw mask the settle error', async () => {
  // A definitive lease-loss rejection so the (throwing) recorder IS invoked — its
  // throw must be swallowed and the original settle error propagate unchanged.
  const boom = new Error('HTTP 409 reclaim');
  const inner = { complete: async () => { throw boom; }, fail: async () => 'ok' };
  const wrapped = withSettlementPendingMarker(inner, { jobKey: '1' }, () => { throw new Error('recorder blew up'); });
  await assert.rejects(() => wrapped.complete({}), /HTTP 409/);
});

// #256 review: only a DEFINITIVE lease-loss rejection is a stuck settlement. A
// transient/validation failure re-throws WITHOUT recording a false ghost.
test('withSettlementPendingMarker does not mark a non-lease-loss settle failure', async () => {
  const calls = [];
  const inner = {
    complete: async () => { throw new Error('HTTP 500 internal server error'); },
    fail: async () => { const e = new Error('bad request'); e.status = 400; throw e; },
  };
  const job = { jobKey: '901', type: 'senior:feature', leaseToken: 'tok' };
  const wrapped = withSettlementPendingMarker(inner, job, (j, phase) => calls.push([j.jobKey, phase]));
  await assert.rejects(() => wrapped.complete({}), /HTTP 500/);
  await assert.rejects(() => wrapped.fail({}), /bad request/);
  assert.deepEqual(calls, []); // neither transient 5xx nor a 400 validation is a stuck settlement
});

// #256 review: the lease-loss classifier recognises the definitive ownership-loss
// signals (409/404 in the message OR numerically on the cause chain, "not
// activated", JobLeaseMismatch, reclaim) and rejects everything transient.
test('isLeaseLostSettleError classifies definitive lease loss vs transient failures', () => {
  assert.equal(isLeaseLostSettleError(new Error('HTTP 409 JobLeaseMismatch')), true);
  assert.equal(isLeaseLostSettleError(new Error('Request failed with status code 404')), true);
  assert.equal(isLeaseLostSettleError(new Error('job not activated')), true);
  assert.equal(isLeaseLostSettleError(new Error('reclaim in progress')), true);
  const wrapped = new Error('settle failed'); wrapped.cause = { status: 409 };
  assert.equal(isLeaseLostSettleError(wrapped), true); // numeric status on the cause chain
  assert.equal(isLeaseLostSettleError(new Error('HTTP 500 internal')), false);
  assert.equal(isLeaseLostSettleError(new Error('ECONNRESET')), false);
  const four29 = new Error('rate limited'); four29.statusCode = 429;
  assert.equal(isLeaseLostSettleError(four29), false);
  // A NUMERIC `err.code` (the shape `describeSdkError` treats as a status,
  // agent-instance.mjs) is read from the cause-chain walk (#256 review); a string
  // code like `ECONNRESET` is NOT a status and must stay a non-loss transient.
  const codeLoss = new Error('completeJob failed'); codeLoss.code = 409;
  assert.equal(isLeaseLostSettleError(codeLoss), true);
  const codeLoss404 = new Error('failJob failed'); codeLoss404.code = 404;
  assert.equal(isLeaseLostSettleError(codeLoss404), true);
  const codeOther = new Error('server error'); codeOther.code = 500;
  assert.equal(isLeaseLostSettleError(codeOther), false);
  const strCode = new Error('socket hang up'); strCode.code = 'ECONNRESET';
  assert.equal(isLeaseLostSettleError(strCode), false);
  const wrappedCode = new Error('settle failed'); wrappedCode.cause = { code: 409 };
  assert.equal(isLeaseLostSettleError(wrappedCode), true); // numeric code on the cause chain
  assert.equal(isLeaseLostSettleError(null), false);
});

// #256 review: the STRUCTURED status vetoes the generic textual ownership words.
// The raw settle client stamps arbitrary response-body text after "HTTP <status>
// from …", so a 500/400 whose body merely CONTAINS "not found"/"reclaim" must NOT
// be read as a lease loss (it would raise a false 30-minute settlement-pending
// ghost); only an explicit 404/409 (or an unambiguous engine signal) is lease loss.
test('isLeaseLostSettleError does not treat a non-404/409 status whose body contains "not found" as lease loss', () => {
  // A contradictory non-loss status vetoes the generic words in the body.
  assert.equal(isLeaseLostSettleError(new Error('complete 5: HTTP 500 from http://x/jobs/5/completion — job not found')), false);
  assert.equal(isLeaseLostSettleError(new Error('fail 5: HTTP 400 from http://x — reclaim window expired')), false);
  const e500 = new Error('completeJob failed: not found'); e500.status = 502;
  assert.equal(isLeaseLostSettleError(e500), false); // numeric non-loss status on the object vetoes the body word
  // But a genuine 404/409 with the SAME generic body IS lease loss.
  assert.equal(isLeaseLostSettleError(new Error('fail 5: HTTP 404 from http://x/jobs/5/failure — job not found')), true);
  assert.equal(isLeaseLostSettleError(new Error('complete 5: HTTP 409 from http://x — reclaim: job leased elsewhere')), true);
  // A strong engine phrase with NO status still counts (a genuine loss the engine
  // reported only in words).
  assert.equal(isLeaseLostSettleError(new Error('job not activated')), true);
  // #256 review (thread 4035004220): readErrorBody appends the ARBITRARY response
  // body, so a strong engine PHRASE echoed inside a NON-loss transport response's body
  // is vetoed by that contradictory status — a genuine loss is always stamped 404/409.
  assert.equal(isLeaseLostSettleError(new Error('complete 5: HTTP 500 from http://x/jobs/5/completion — upstream: JobLeaseMismatch')), false);
  assert.equal(isLeaseLostSettleError(new Error('fail 5: HTTP 400 from http://x/jobs/5/failure — job not activated')), false);
  const strongOn502 = new Error('completeJob failed: lease mismatch'); strongOn502.status = 502;
  assert.equal(isLeaseLostSettleError(strongOn502), false); // numeric non-loss status vetoes the strong body phrase
});

// #256 review (follow-up): the status parse reads only the STAMPED transport status
// (`HTTP <n> from …`), not a status code that merely appears inside the appended
// response BODY. A genuine HTTP 500 whose body text happens to mention "HTTP 409"
// or "status code 404" must therefore NOT be classified as lease loss.
test('isLeaseLostSettleError ignores a status code that only appears in the response body', () => {
  assert.equal(
    isLeaseLostSettleError(new Error('complete 5: HTTP 500 from http://x/jobs/5/completion — upstream returned HTTP 409 earlier')),
    false,
    'a 409 inside the body of a 500 transport response is not lease loss',
  );
  assert.equal(
    isLeaseLostSettleError(new Error('fail 5: HTTP 500 from http://x/jobs/5/failure — gateway note: status code 404')),
    false,
    'a "status code 404" inside a 500 body is not lease loss',
  );
  // The stamped transport status still wins when it IS a loss, body noise notwithstanding.
  assert.equal(
    isLeaseLostSettleError(new Error('fail 5: HTTP 409 from http://x/jobs/5/failure — see also HTTP 500 upstream')),
    true,
    'the stamped 409 transport status is lease loss regardless of a 500 mentioned in the body',
  );
});

// #256 review (follow-up, c8ctl-plugin.js:3556): a status code parsed out of the
// MESSAGE is SUBORDINATE to a contradictory STRUCTURED status. An SDK rejection can
// carry `... status code 404` in its message (e.g. echoed from the response body)
// while its structured response/cause is a non-loss 5xx — that must NOT be read as a
// lease loss, or it raises a false 30-minute settlement-pending ghost. The structured
// status is authoritative.
test('isLeaseLostSettleError keeps a message-only status code subordinate to a contradictory structured status', () => {
  // Message says 404 but the structured status is a non-loss 500 -> not lease loss.
  const sdk404on500 = new Error('Request failed with status code 404'); sdk404on500.status = 500;
  assert.equal(isLeaseLostSettleError(sdk404on500), false, 'message 404 is vetoed by structured 500');
  const sdk409on502 = new Error('completeJob: request failed with status code 409'); sdk409on502.statusCode = 502;
  assert.equal(isLeaseLostSettleError(sdk409on502), false, 'message 409 is vetoed by structured 502');
  // Same shape one hop down the cause chain.
  const outer = new Error('Request failed with status code 404'); outer.cause = { response: { statusCode: 500 } };
  assert.equal(isLeaseLostSettleError(outer), false, 'message 404 is vetoed by a structured 500 on the cause chain');
  // But a message-only status code with NO structured status still classifies (the raw
  // settle client path), and a structured 404/409 agreeing with the message is loss.
  assert.equal(isLeaseLostSettleError(new Error('Request failed with status code 404')), true, 'message-only 404 with no structured status is lease loss');
  const sdk404on404 = new Error('Request failed with status code 404'); sdk404on404.status = 404;
  assert.equal(isLeaseLostSettleError(sdk404on404), true, 'structured 404 agreeing with the message is lease loss');
});

// #256 review: the cause-chain status extraction must read the NESTED
// `response.statusCode` shape too, not only `response.status`. The repository's
// own SDK-error normalizer (describeSdkError, agent-instance.mjs) supports
// `err.response.statusCode`, so a 404/409 shaped that way must classify as lease
// loss (else the settle path never records the fenced settlement-pending marker).
test('isLeaseLostSettleError reads a 404/409 from a nested response.statusCode', () => {
  const e404 = new Error('settle failed'); e404.response = { statusCode: 404 };
  assert.equal(isLeaseLostSettleError(e404), true, 'nested response.statusCode 404 is lease loss');
  const e409 = new Error('settle failed'); e409.response = { statusCode: 409 };
  assert.equal(isLeaseLostSettleError(e409), true, 'nested response.statusCode 409 is lease loss');
  // A non-loss nested status is a contradictory signal, not a lease loss, and it
  // vetoes a body ownership word.
  const e500 = new Error('settle failed: job not found'); e500.response = { statusCode: 500 };
  assert.equal(isLeaseLostSettleError(e500), false, 'nested response.statusCode 500 is not lease loss');
  // The loss status is found even one hop down the cause chain.
  const wrapped = new Error('outer'); wrapped.cause = e409;
  assert.equal(isLeaseLostSettleError(wrapped), true, 'nested response.statusCode 409 on the cause chain is lease loss');
});

// #256 review: INTEGRATION test for the runner hot-path settle wiring
// #256 review: the runner hot path composes its fenced, settlement-pending-aware
// settle seam through the SHARED `composeFencedSettleJob` helper (the exact call
// the runner makes: `composeFencedSettleJob(settle, job, recordSettlementPending)`).
// Driving that PRODUCTION helper — not a test-local reconstruction of the wrapper
// chain — means a future refactor that drops or mis-wires either layer inside it
// reddens this test. Asserts (a) each settle was fenced with THIS activation's
// leaseToken, and (b) a settlement-pending ghost was recorded for the right phase.
test('composeFencedSettleJob records a settlement-pending ghost on a lease-loss fenced settle', async () => {
  const fenced = [];
  const ghosts = new Map(); // stands in for settlementPendingJobs
  // Raw engine settle seam (bindJobSettle's target): capture the fencing leaseToken,
  // then reject exactly as the broker does when the lease was reclaimed / the job gone.
  const rawSettle = {
    complete: async (jobKey, _variables, leaseToken) => {
      fenced.push(['complete', jobKey, leaseToken]);
      throw new Error(`complete ${jobKey}: HTTP 409 from http://x/jobs/${jobKey}/completion JobLeaseMismatch`);
    },
    fail: async (jobKey, opts) => {
      fenced.push(['fail', jobKey, opts.leaseToken]);
      throw new Error(`fail ${jobKey}: HTTP 404 from http://x/jobs/${jobKey}/failure — job not found`);
    },
  };
  const job = { jobKey: '7007', type: 'senior:feature', leaseToken: 'lease-abc' };
  const recordSettlementPending = (j, phase) => ghosts.set(String(j.jobKey), { phase, type: j.type });
  const settleJob = composeFencedSettleJob(rawSettle, job, recordSettlementPending);

  await assert.rejects(() => settleJob.complete({ ok: 1 }), /HTTP 409/);
  assert.deepEqual(fenced.at(-1), ['complete', '7007', 'lease-abc'], 'complete fenced with the activation leaseToken');
  assert.deepEqual(ghosts.get('7007'), { phase: 'complete', type: 'senior:feature' }, 'lease-loss complete records a ghost');

  ghosts.clear();
  await assert.rejects(() => settleJob.fail({ retries: 0 }), /HTTP 404/);
  assert.deepEqual(fenced.at(-1), ['fail', '7007', 'lease-abc'], 'fail fenced with the activation leaseToken');
  assert.deepEqual(ghosts.get('7007'), { phase: 'fail', type: 'senior:feature' }, 'lease-loss fail records a ghost');
});

// #256 review: the activation identity guard stays ABSOLUTELY bounded. A key with
// a live (recent) settle in flight is retained past the soft cap, but a stuck
// settle past the TTL no longer pins it, and a hard ceiling caps the map even if
// every key were protected — so a never-resolving settle can't grow it unbounded.
test('pruneActivationGuard bounds the guard map (soft cap retains live settles, hard ceiling + TTL cap the rest)', () => {
  const now = 1_000_000;
  const ttlMs = 30 * 60 * 1000;
  // 1) Soft cap retains a key whose settle is currently in flight.
  const guard = new Map();
  const inflight = new Map();
  for (let i = 0; i < 70; i += 1) guard.set(`k${i}`, { token: `t${i}`, at: now - i });
  inflight.set('k69', new Map([[1, now]])); // freshest key, live settle
  pruneActivationGuard(guard, inflight, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.ok(guard.size <= 64, `soft cap enforced: ${guard.size}`);
  assert.ok(guard.has('k69'), 'a key with a live in-flight settle is retained past the soft cap');

  // 2) A settle in flight PAST the TTL is treated as never-resolving: GC'd from the
  //    in-flight map and no longer protects its guard.
  const guard2 = new Map();
  const inflight2 = new Map();
  for (let i = 0; i < 70; i += 1) guard2.set(`k${i}`, { token: `t${i}`, at: now - i });
  inflight2.set('k69', new Map([[1, now - (ttlMs + 60_000)]])); // hung settle
  pruneActivationGuard(guard2, inflight2, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.ok(guard2.size <= 64, 'soft cap still enforced');
  assert.equal(inflight2.has('k69'), false, 'a settle hung past the TTL is GC\'d from the in-flight map');

  // 3) Hard ceiling: even if EVERY key has a live in-flight settle, the map can
  //    never exceed hardMax — a never-resolving-settle flood is still bounded.
  const guard3 = new Map();
  const inflight3 = new Map();
  for (let i = 0; i < 300; i += 1) {
    guard3.set(`k${i}`, { token: `t${i}`, at: now - i });
    inflight3.set(`k${i}`, new Map([[i + 1, now]]));
  }
  pruneActivationGuard(guard3, inflight3, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.ok(guard3.size <= 256, `hard ceiling enforced even when all keys are protected: ${guard3.size}`);
});

// #256 review: concurrent same-key activations each carry their OWN start time, so
// protection is retained while ANY of them is still non-expired. An older runner's
// settle whose `since` has aged out no longer protects the guard, BUT a newer
// same-key activation's fresh `since` keeps it — and GC drops only the aged entry,
// never the newer one. This is what a single per-key `{ count, since }` (first
// runner's timestamp) could not express.
test('pruneActivationGuard retains a guard while a newer same-key activation is live', () => {
  const now = 1_000_000;
  const ttlMs = 30 * 60 * 1000;
  const guard = new Map();
  guard.set('k0', { token: 't-old', at: now - (ttlMs + 60_000) }); // guard itself is old
  const inflight = new Map();
  // One key, TWO in-flight activations: an aged older settle + a fresh newer one.
  inflight.set('k0', new Map([
    [1, now - (ttlMs + 60_000)], // older runner, hung past TTL
    [2, now],                    // newer runner, live
  ]));
  pruneActivationGuard(guard, inflight, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.ok(guard.has('k0'), 'guard retained because a newer same-key activation is still live');
  assert.equal(inflight.get('k0').has(1), false, 'the aged older activation entry is GC\'d');
  assert.equal(inflight.get('k0').has(2), true, 'the live newer activation entry is kept');

  // Once the newer activation also ages out, nothing protects the guard.
  const later = now + ttlMs + 120_000;
  pruneActivationGuard(guard, inflight, { nowMs: later, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.equal(guard.has('k0'), false, 'guard TTL-pruned once no activation remains live');
  assert.equal(inflight.has('k0'), false, 'in-flight key dropped once it has no entries left');
});

// #256 review (suppressed advisory, c8ctl-plugin.js:9670): at the soft-cap boundary
// the runner must protect an activation (markSettleInFlight) BEFORE recordJobStart's
// own pruneLastActivation, not after. This test documents WHY: pruneActivationGuard
// evicts the newest UNPROTECTED key when every older key is protected by a live
// settle, so a just-inserted guard not yet in settleInFlightByKey would be dropped —
// leaving the subsequent fenced settle with no identity guard (an interrupted run
// whose settle rejects after recordJobEnd would then silently drop its ghost).
test('pruneActivationGuard evicts a just-inserted UNPROTECTED guard at the soft cap when all others are protected (protect-before-prune invariant)', () => {
  const now = 1_000_000;
  const ttlMs = 30 * 60 * 1000;

  // 64 older keys, each protected by a live in-flight settle, + one FRESH key (k64)
  // just inserted by recordJobStart but NOT yet marked in settleInFlightByKey.
  const guardUnprotected = new Map();
  const inflight = new Map();
  for (let i = 0; i < 64; i += 1) {
    guardUnprotected.set(`k${i}`, { token: `t${i}`, at: now - (64 - i) });
    inflight.set(`k${i}`, new Map([[i + 1, now]])); // all older keys protected
  }
  guardUnprotected.set('k64', { token: 't64', at: now }); // newest, NOT protected
  pruneActivationGuard(guardUnprotected, inflight, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.equal(guardUnprotected.has('k64'), false,
    'an unprotected just-inserted guard is evicted at the soft cap when every other key is protected');

  // Same layout, but the fresh key IS protected first (markSettleInFlight BEFORE the
  // prune, as the runner now does): its guard survives.
  const guardProtected = new Map();
  const inflight2 = new Map();
  for (let i = 0; i < 64; i += 1) {
    guardProtected.set(`k${i}`, { token: `t${i}`, at: now - (64 - i) });
    inflight2.set(`k${i}`, new Map([[i + 1, now]]));
  }
  guardProtected.set('k64', { token: 't64', at: now });
  inflight2.set('k64', new Map([[65, now]])); // protected BEFORE the prune
  pruneActivationGuard(guardProtected, inflight2, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256 });
  assert.equal(guardProtected.has('k64'), true,
    'a protected activation survives the same prune — proving mark-before-recordJobStart keeps the identity guard');
});

// #256 review: settleInFlightByKey keeps a per-key entry Map, and TTL GC only drops
// AGED entries — so a same-key redelivery loop whose settles never resolve could
// accumulate unbounded LIVE entries within the TTL window. pruneActivationGuard caps
// the per-key count, evicting oldest-first so the map is constant-space per key while
// retaining the newest live identity that governs protection.
test('pruneActivationGuard caps the per-key in-flight entry Map (oldest-first, newest retained)', () => {
  const now = 1_000_000;
  const ttlMs = 30 * 60 * 1000;
  const guard = new Map();
  guard.set('kFlood', { token: 't', at: now });
  const inflight = new Map();
  // 50 live (recent) same-key activations — a never-resolving redelivery loop.
  const entries = new Map();
  for (let i = 1; i <= 50; i += 1) entries.set(i, now - (50 - i)); // id 1 oldest … id 50 newest
  inflight.set('kFlood', entries);
  pruneActivationGuard(guard, inflight, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256, maxInFlightPerKey: 16 });
  const kept = inflight.get('kFlood');
  assert.equal(kept.size, 16, 'per-key entries bounded to the cap');
  assert.equal(kept.has(50), true, 'the newest activation entry is retained');
  assert.equal(kept.has(35), true, 'the newest 16 (ids 35..50) are retained');
  assert.equal(kept.has(34), false, 'older entries beyond the cap are evicted oldest-first');
  assert.equal(kept.has(1), false, 'the oldest activation entry is evicted');
  // The guard stays protected: a live newest entry remains in flight.
  assert.ok(guard.has('kFlood'), 'guard retained — the newest live activation still protects it');
});

// #256 review: the per-key cap bounds each key's entries, but a stream of UNIQUE
// never-resolving keys could still grow the OUTER settleInFlightByKey map until each
// key's TTL. pruneActivationGuard also caps the total KEY count (oldest-first), so
// the settle map is absolutely bounded, and an evicted key's guard loses protection
// and falls to the normal TTL/size/hard-cap eviction.
test('pruneActivationGuard caps the total settleInFlight key count (oldest-first)', () => {
  const now = 1_000_000;
  const ttlMs = 30 * 60 * 1000;
  const guard = new Map();
  const inflight = new Map();
  // 40 distinct keys, each with one LIVE (recent) never-resolving settle.
  for (let i = 1; i <= 40; i += 1) {
    guard.set(`k${i}`, { token: `t${i}`, at: now - (40 - i) });
    inflight.set(`k${i}`, new Map([[i, now - (40 - i)]])); // k1 oldest … k40 newest
  }
  pruneActivationGuard(guard, inflight, { nowMs: now, ttlMs, maxGhosts: 64, hardMax: 256, maxKeys: 16 });
  assert.equal(inflight.size, 16, 'total settleInFlight keys bounded to maxKeys');
  assert.equal(inflight.has('k40'), true, 'the newest key is retained');
  assert.equal(inflight.has('k25'), true, 'the newest 16 keys (k25..k40) are retained');
  assert.equal(inflight.has('k24'), false, 'older keys beyond the cap are evicted oldest-first');
  assert.equal(inflight.has('k1'), false, 'the oldest key is evicted');
  // An evicted key's guard loses protection: k1 (aged past nothing here but unprotected
  // once its settle entry is gone) is now governed only by the guard's own caps.
  assert.equal(guard.has('k40'), true, 'a retained-key guard is still protected by its live settle');
});

// #254: settlement-pending ghosts are not drained/counted as in-flight work.
test('countSupervisorInFlight excludes settlement-pending ghosts', () => {
  const workers = [
    { activity: { jobs: [{ key: 'a' }, { key: 'b', settlementPending: true }] } },
    { activity: { jobs: [{ key: 'c', settlementPending: true }] } },
    { activity: { jobs: [{ key: 'd' }] } },
  ];
  assert.equal(countSupervisorInFlight(workers), 2); // a + d only
});

test('supervisorStatusSignature changes when the polled engine changes', () => {
  const a = pub({ engine: 'http://engine.local:8080' });
  const b = pub({ engine: 'http://worker-a.local:8080' });
  assert.notEqual(supervisorStatusSignature([a]), supervisorStatusSignature([b]));
});



test('reageSupervisorStatus recomputes uptimeMs from startedAtMs at the new now', () => {
  const startedAtMs = 1_000_000;
  const status = { daemon: { pid: 1 }, workers: [{ id: 'a', state: 'running', startedAtMs, uptimeMs: 0, activity: null }] };
  const reaged = reageSupervisorStatus(status, startedAtMs + 42_000);
  assert.equal(reaged.workers[0].uptimeMs, 42_000);
  // Pure: input is untouched.
  assert.equal(status.workers[0].uptimeMs, 0);
});

test('reageSupervisorStatus re-ages each in-flight job from its sinceEpochMs', () => {
  const now0 = 5_000_000;
  const status = {
    workers: [{
      id: 'a', state: 'running', startedAtMs: now0 - 1000, uptimeMs: 1000,
      activity: { state: 'busy', jobs: [{ key: 'job:1', type: 't', sinceMs: 0, sinceEpochMs: now0 }] },
    }],
  };
  const reaged = reageSupervisorStatus(status, now0 + 12_000);
  assert.equal(reaged.workers[0].activity.jobs[0].sinceMs, 12_000);
  assert.equal(status.workers[0].activity.jobs[0].sinceMs, 0); // unmutated
});

test('reageSupervisorStatus keeps the snapshot value when no absolute base is present', () => {
  const status = { workers: [{ id: 'a', state: 'running', uptimeMs: 7777, activity: { state: 'busy', jobs: [{ key: 'j', sinceMs: 42 }] } }] };
  const reaged = reageSupervisorStatus(status, Date.now());
  assert.equal(reaged.workers[0].uptimeMs, 7777);
  assert.equal(reaged.workers[0].activity.jobs[0].sinceMs, 42);
});

// #256 review: reageSupervisorStatus (the attached-console per-tick re-age, which
// never rebuilds the snapshot) must apply the same ghost TTL, so a stale
// settlement-pending ghost self-expires on the live view rather than lingering
// with NANO_SUPERVISOR_MONITOR_MS=0 / between status frames.
test('reageSupervisorStatus drops an expired settlement-pending ghost and flips the worker to idle', () => {
  const now0 = 5_000_000;
  const ttl = SETTLEMENT_PENDING_GHOST_TTL_MS;
  const status = {
    workers: [{
      id: 'a', state: 'running', startedAtMs: now0 - 1000, uptimeMs: 1000,
      // A pure ghost: worker reported idle-state with one settlement-pending entry.
      activity: { state: 'idle', jobs: [{ key: 'g', type: 't', sinceMs: 0, sinceEpochMs: now0, settlementPending: true }] },
    }],
  };
  // Before TTL: the ghost survives (re-aged) and the worker stays idle (a ghost is
  // never busy).
  const fresh = reageSupervisorStatus(status, now0 + 1000);
  assert.equal(fresh.workers[0].activity.jobs.length, 1);
  assert.equal(fresh.workers[0].activity.state, 'idle');
  // Past TTL: the ghost is dropped entirely and the worker reads idle-with-no-jobs.
  const reaged = reageSupervisorStatus(status, now0 + ttl + 60_000);
  assert.deepEqual(reaged.workers[0].activity.jobs, []);
  assert.equal(reaged.workers[0].activity.state, 'idle');
  // Pure: input untouched.
  assert.equal(status.workers[0].activity.jobs.length, 1);
});

// A live running job alongside a ghost keeps the worker busy; expiring the ghost
// does not disturb the running job or its re-aged age.
test('reageSupervisorStatus keeps a running job busy while expiring a co-resident ghost', () => {
  const now0 = 6_000_000;
  const ttl = SETTLEMENT_PENDING_GHOST_TTL_MS;
  const status = {
    workers: [{
      id: 'a', state: 'running', startedAtMs: now0 - 1000, uptimeMs: 1000,
      activity: { state: 'busy', jobs: [
        { key: 'run', type: 't', sinceMs: 0, sinceEpochMs: now0 },
        { key: 'ghost', type: 't', sinceMs: 0, sinceEpochMs: now0, settlementPending: true },
      ] },
    }],
  };
  const reaged = reageSupervisorStatus(status, now0 + ttl + 60_000);
  assert.equal(reaged.workers[0].activity.jobs.length, 1);
  assert.equal(reaged.workers[0].activity.jobs[0].key, 'run');
  assert.equal(reaged.workers[0].activity.jobs[0].sinceMs, ttl + 60_000);
  assert.equal(reaged.workers[0].activity.state, 'busy');
});
test('reageSupervisorStatus passes non-object / no-workers frames through untouched', () => {
  assert.equal(reageSupervisorStatus(null, 1), null);
  const noWorkers = { daemon: { pid: 1 } };
  assert.equal(reageSupervisorStatus(noWorkers, 1), noWorkers);
});

test('reageSupervisorStatus output still renders through formatSupervisorStatus', () => {
  const now0 = 9_000_000;
  const status = {
    daemon: { pid: process.pid },
    workers: [summarizeSupervisorWorker({ id: 'reviewer', profile: 'reviewer', pid: process.pid, startedAt: new Date(now0).toISOString(), restarts: 0 }, now0)],
  };
  const text = formatSupervisorStatus(reageSupervisorStatus(status, now0 + 3661_000));
  assert.match(text, /reviewer/);
  assert.match(text, /1h1m/); // 3661s ≈ 1h1m — proof the re-aged uptime rendered
});

// --- clampToWidth (keeps one logical line per terminal row) ------------------

test('clampToWidth truncates with an ellipsis past the width', () => {
  assert.equal(clampToWidth('abcdefgh', 5), 'abcd…');
});

test('clampToWidth leaves a line within the width untouched', () => {
  assert.equal(clampToWidth('abc', 5), 'abc');
  assert.equal(clampToWidth('abcde', 5), 'abcde');
});

test('clampToWidth treats a non-positive / non-finite width as no clamp', () => {
  assert.equal(clampToWidth('abcdef', 0), 'abcdef');
  assert.equal(clampToWidth('abcdef', NaN), 'abcdef');
  assert.equal(clampToWidth('abcdef', Infinity), 'abcdef');
});

test('clampToWidth collapses to a lone ellipsis at width 1', () => {
  assert.equal(clampToWidth('abc', 1), '…');
});

// --- createSupervisorLiveView (pinned in-place block, issue #83) -------------
// A fake stream captures every write so we can assert the render orchestration
// without a real terminal. readline's cursor helpers emit ANSI escapes to the
// stream (they don't require an actual TTY), so the erase sequence is visible.

function fakeStream(cols = 200) {
  const chunks = [];
  return {
    columns: cols,
    write: (s) => { chunks.push(String(s)); return true; },
    all: () => chunks.join(''),
    clear: () => { chunks.length = 0; },
  };
}

function statusFixture(now, { uptimeBaseMs = 1000 } = {}) {
  return {
    daemon: { pid: process.pid, startedAt: new Date(now).toISOString() },
    workers: [
      summarizeSupervisorWorker(
        { id: 'reviewer', profile: 'reviewer', pid: process.pid, startedAt: new Date(now - uptimeBaseMs).toISOString(), restarts: 0 },
        now,
      ),
    ],
  };
}

test('live view: a second status MUTATES in place (erase codes), not a reprinted table', () => {
  const stream = fakeStream();
  const view = createSupervisorLiveView({ stream, isTty: true, columns: () => stream.columns, now: () => 1_000_000 });

  view.status(statusFixture(1_000_000));
  const firstRows = view.blockRows();
  assert.ok(firstRows > 0, 'the block occupies at least one row after the first status');

  stream.clear();
  view.status(statusFixture(1_000_000));
  const second = stream.all();
  // In-place repaint issues a cursor-up (moveCursor) + clear-to-end before the
  // redraw — the proof it erased the old block rather than appending a new one.
  assert.match(second, /\x1b\[\d+A/, 'moves the cursor up over the previous block');
  assert.match(second, /\x1b\[0?J/, 'clears from the cursor to the end of screen');
  assert.equal(view.blockRows(), firstRows, 'the block keeps the same height');
});

test('live view: repaint re-ages UPTIME so a quiet fleet still ticks', () => {
  const stream = fakeStream();
  let clock = 5_000_000;
  const view = createSupervisorLiveView({ stream, isTty: true, columns: () => stream.columns, now: () => clock });

  // Worker started 1s before the first snapshot → UPTIME shows 1s.
  view.status(statusFixture(5_000_000, { uptimeBaseMs: 1000 }));
  stream.clear();

  // 1 hour later, a bare repaint (no new frame) must advance UPTIME locally.
  clock += 3_600_000;
  view.repaint();
  assert.match(stream.all(), /1h/, 'UPTIME advanced on a local repaint with no new status');
});

test('live view: write() scrolls history above the block and repaints it', () => {
  const stream = fakeStream();
  const view = createSupervisorLiveView({ stream, isTty: true, columns: () => stream.columns, now: () => 1 });
  view.status(statusFixture(1_000_000));
  stream.clear();

  view.write('• worker reviewer started (pid 42).');
  const out = stream.all();
  assert.match(out, /worker reviewer started/, 'the history line is emitted');
  assert.match(out, /reviewer/, 'the block is redrawn beneath the history line');
  // The history line precedes the redrawn block (block stays pinned at bottom).
  assert.ok(out.indexOf('started (pid 42)') < out.lastIndexOf('PROFILE'), 'history scrolls above the pinned block');
});

test('live view: non-TTY appends the table and never emits cursor escapes', () => {
  const stream = fakeStream();
  const view = createSupervisorLiveView({ stream, isTty: false, columns: () => stream.columns, now: () => 1_000_000 });
  view.status(statusFixture(1_000_000));
  view.status(statusFixture(1_000_000));
  const out = stream.all();
  assert.doesNotMatch(out, /\x1b\[/, 'no ANSI cursor addressing on a non-TTY');
  // Two snapshots → the table rendered twice (classic append behavior).
  assert.equal(out.match(/PROFILE/g).length, 2, 'each non-TTY status appends a fresh table');
});

test('live view: repaint before any status is a no-op', () => {
  const stream = fakeStream();
  const view = createSupervisorLiveView({ stream, isTty: true, columns: () => stream.columns });
  view.repaint();
  assert.equal(stream.all(), '', 'nothing painted before the first snapshot');
  assert.equal(view.hasStatus(), false);
});

test('live view: block lines are clamped to the terminal width', () => {
  const stream = fakeStream(24); // narrow terminal
  const view = createSupervisorLiveView({ stream, isTty: true, columns: () => stream.columns, now: () => 1_000_000 });
  view.status(statusFixture(1_000_000));
  // Every emitted block line (ignoring bare-escape/newline writes) fits the width.
  for (const line of stream.all().split('\n')) {
    const visible = line.replace(/\x1b\[[0-9;]*[A-Za-z]/g, '');
    assert.ok(visible.length <= 24, `line within width: ${JSON.stringify(visible)}`);
  }
});

// --- issue #839: typed commands leave no block rows in the scrollback --------
// A minimal terminal model: a growing buffer of rows (scrollback included), a
// cursor, autowrap at the width, wide (2 cells) and combining (0 cells)
// characters, and the escapes readline's cursor helpers emit (CUU/CUD/CHA/ED).
// A real readline interface echoes the typed input into it.
function terminalModel(cols) {
  const rows = [[]];
  let r = 0; let c = 0;
  const down = () => { r++; while (r >= rows.length) rows.push([]); };
  const put = (ch) => {
    if (/\p{M}/u.test(ch)) { rows[r][Math.max(0, c - 1)] += ch; return; }
    const w = /\p{Script=Han}/u.test(ch) ? 2 : 1;
    if (c + w > cols) { down(); c = 0; }
    while (rows[r].length < c) rows[r].push(' ');
    rows[r][c] = ch;
    if (w === 2) rows[r][c + 1] = '';
    c += w;
  };
  const term = new EventEmitter();
  return Object.assign(term, {
    isTTY: true,
    columns: cols,
    write(s) {
      const re = /\x1b\[([0-9;]*)([A-Za-z])|[^]/gu;
      for (const [ch, arg, op] of String(s).matchAll(re)) {
        const n = arg ? Number(arg) : null;
        if (op === 'A') r = Math.max(0, r - (n ?? 1));
        else if (op === 'B') { for (let i = 0; i < (n ?? 1); i++) down(); }
        else if (op === 'G') c = (n ?? 1) - 1;
        else if (op === 'C') c = Math.min(cols - 1, c + (n ?? 1));
        else if (op === 'D') c = Math.max(0, c - (n ?? 1));
        else if (op === 'J') { rows[r].length = Math.min(rows[r].length, c); rows.length = r + 1; }
        else if (op) throw new Error(`terminalModel: unhandled escape ${JSON.stringify(ch)}`);
        else if (ch === '\n') { down(); c = 0; } // the tty's ONLCR
        else if (ch === '\r') c = 0;
        else put(ch);
      }
      return true;
    },
    screen: () => rows.map((row) => row.join('')).join('\n'),
  });
}

// The live view wired to a real readline, as attachSupervisorConsole does it.
function liveConsole(t, cols, onLine) {
  const term = terminalModel(cols);
  const input = new PassThrough();
  let rl = null;
  const view = createSupervisorLiveView({
    stream: term, isTty: true, columns: () => cols, now: () => 1_000_000,
    refreshPrompt: () => rl?.prompt(true), getReadline: () => rl,
  });
  view.write('history row');
  view.status(statusFixture(1_000_000));
  rl = uniformReadlineEcho(createInterface({ input, output: term, prompt: 'supervisor> ' }));
  t.after(() => rl.close());
  rl.prompt();
  rl.on('line', (line) => { view.inputEntered(line); onLine(view, line); rl.prompt(); });
  // PassThrough delivers a write to a flowing reader on a later tick.
  const paste = async (s) => { input.write(s); await new Promise((res) => { setImmediate(res); }); };
  const type = async (s) => { for (const ch of s) await paste(ch); };
  const assertClean = () => {
    const screen = term.screen();
    assert.equal(screen.match(/Supervisor:/g)?.length, 1, `exactly one block header:\n${screen}`);
    assert.match(screen, /^history row$/m, `history above the block survives:\n${screen}`);
    return screen;
  };
  return { view, type, paste, assertClean };
}

// The prompt is 12 columns, so 48 more fill a 60-column row exactly.
const ECHO_CASES = [
  ['a short command', 'zzz', 1],
  ['an empty line', '', 1],
  ['one column short of the width', 'x'.repeat(47), 1],
  ['exactly the width', 'x'.repeat(48), 2],
  ['one column over the width', 'x'.repeat(49), 2],
  ['exactly two rows', 'x'.repeat(108), 3],
  ['a command that wraps twice', 'x'.repeat(130), 3],
  ['combining characters', 'e\u0301'.repeat(30), 1],
  ['wide characters', '\u754c'.repeat(30), 2],
  ['a wide character that does not fit the last column', `${'x'.repeat(47)}\u754c`, 2],
];
for (const [label, cmd, rows] of ECHO_CASES) {
  for (const how of ['type', 'paste']) {
    test(`live view (#839): ${how} ${label}: leaves no block rows and erases no history`, async (t) => {
      let n = 0;
      const con = liveConsole(t, 60, (view) => view.write(`reply ${n++}`));
      for (let i = 0; i < 3; i++) {
        await con[how](`${cmd}\r`);
        const screen = con.assertClean();
        for (let j = 0; j <= i; j++) assert.match(screen, new RegExp(`^reply ${j}$`, 'm'));
      }
      con.view.status(statusFixture(1_000_000));
      con.assertClean();
    });

    test(`live view (#839): a repaint before Enter, ${how} ${label}`, async (t) => {
      const con = liveConsole(t, 60, (view) => view.write('reply'));
      await con[how](cmd);
      for (let i = 0; i < 3; i++) { con.view.repaint(); con.assertClean(); }
      await con.type('\r');
      assert.match(con.assertClean(), /^reply$/m);
    });
  }

  test(`inputEchoRows (#839): ${label}`, () => {
    const rl = createInterface({ input: new PassThrough(), output: terminalModel(60), prompt: 'supervisor> ' });
    try {
      assert.equal(inputEchoRows(rl, cmd), rows);
      assert.equal(rl.line, '', 'the live input line is untouched');
    } finally { rl.close(); }
  });
}

test('live view (#839): a multi-line paste counts every echoed line', async (t) => {
  // Only the last line replies, so the rows of the earlier ones accumulate.
  const con = liveConsole(t, 60, (view, line) => { if (line === 'last') view.write('reply'); });
  await con.paste(`a\r${'x'.repeat(48)}\rlast\r`);
  assert.match(con.assertClean(), /^reply$/m);
});

test('upgradeStatusSignature (#839): changes when the upgrade settles, not with elapsed time', () => {
  const adopting = { state: 'adopting', fromVersion: '1', toVersion: '2', predecessorPid: 9, sinceEpochMs: 1 };
  assert.equal(upgradeStatusSignature(adopting), upgradeStatusSignature({ ...adopting, sinceEpochMs: 99_999 }));
  assert.notEqual(upgradeStatusSignature(adopting), upgradeStatusSignature(null));
  assert.notEqual(upgradeStatusSignature(adopting), upgradeStatusSignature({ ...adopting, state: 'incomplete' }));
  assert.equal(upgradeStatusSignature(null), upgradeStatusSignature(undefined));
});

test('summarizeSupervisorWorker: an invalid startedAt yields null (not NaN) startedAtMs', () => {
  const row = summarizeSupervisorWorker(
    { id: 'w', profile: 'p', pid: process.pid, startedAt: 'not-a-date', restarts: 0 },
    1_000_000,
  );
  assert.equal(row.startedAtMs, null, 'a non-parseable startedAt normalizes to null');
  assert.equal(row.uptimeMs, 0, 'uptime is 0, never NaN');
});

test('reageSupervisorStatus: a NaN base epoch does not poison uptime', () => {
  const status = { workers: [{ id: 'w', state: 'running', startedAtMs: NaN, uptimeMs: 42 }] };
  const out = reageSupervisorStatus(status, 9_999);
  assert.equal(out.workers[0].uptimeMs, 42, 'falls back to the snapshot uptime when the base is not finite');
});

test('workerPredatesSignalReady: only a marker for this pid WITHOUT the signalReadyAt key is incompatible (#331 review)', () => {
  assert.equal(workerPredatesSignalReady({ pid: 7, readyAt: 1, jobs: [] }, 7), true);
  assert.equal(workerPredatesSignalReady({ pid: 7, readyAt: 1, signalReadyAt: null }, 7), false);
  assert.equal(workerPredatesSignalReady({ pid: 7, signalReadyAt: 5 }, 7), false);
  assert.equal(workerPredatesSignalReady({ pid: 8, readyAt: 1 }, 7), false);
  assert.equal(workerPredatesSignalReady(null, 7), false);
});

test('incompatibleSnapshotWorkers: successor gates a mixed-version snapshot on live pre-handshake workers (#331 review)', () => {
  const acts = { old: { pid: 11, jobs: [] }, cur: { pid: 12, signalReadyAt: null }, booting: null, dead: { pid: 14 } };
  const state = { workers: [{ id: 'old', pid: 11 }, { id: 'cur', pid: 12 }, { id: 'booting', pid: 13 }, { id: 'dead', pid: 14 }, { id: 'nopid' }, null] };
  const deps = { isAlive: (p) => p !== 14, readActivity: (id) => acts[id] };
  assert.deepEqual(incompatibleSnapshotWorkers(state, deps), ['old']);
  assert.deepEqual(incompatibleSnapshotWorkers(null, deps), []);
  assert.deepEqual(incompatibleSnapshotWorkers({ workers: [{ id: 'x', pid: 5 }] }, { isAlive: () => true, readActivity: () => { throw new Error('io'); } }), []);
});

test('unknownSnapshotWorkers: live workers with no marker for their current pid are unknown (#331 review)', () => {
  const acts = { cur: { pid: 12, signalReadyAt: null }, stale: { pid: 99 }, none: null };
  const state = { workers: [{ id: 'cur', pid: 12 }, { id: 'stale', pid: 13 }, { id: 'none', pid: 14 }, { id: 'dead', pid: 15 }, { id: 'io', pid: 16 }] };
  const deps = { isAlive: (p) => p !== 15, readActivity: (id) => { if (id === 'io') throw new Error('io'); return acts[id]; } };
  assert.deepEqual(unknownSnapshotWorkers(state, deps), ['stale', 'none', 'io']);
});

test('awaitSnapshotCompat: a DELAYED legacy marker is detected, not adopted (#331 review)', async () => {
  let t = 0; let polls = 0;
  const state = { workers: [{ id: 'w', pid: 7 }] };
  const readActivity = () => (polls >= 2 ? { pid: 7, readyAt: 1, jobs: [] } : null);
  const r = await awaitSnapshotCompat(() => state, { isAlive: () => true, readActivity, now: () => t, sleep: async (ms) => { polls++; t += ms; }, timeoutMs: 10_000, pollMs: 100 });
  assert.deepEqual(r, { incompatible: ['w'], unknown: [], state });
});

test('awaitSnapshotCompat: a marker that never appears stays unknown at the deadline (fail closed, #331 review)', async () => {
  let t = 0;
  const state = { workers: [{ id: 'w', pid: 7 }] };
  const r = await awaitSnapshotCompat(() => state, { isAlive: () => true, readActivity: () => null, now: () => t, sleep: async (ms) => { t += ms; }, timeoutMs: 1000, pollMs: 100 });
  assert.deepEqual(r, { incompatible: [], unknown: ['w'], state });
});

test('awaitSnapshotCompat: a delayed CURRENT marker is accepted (#331 review)', async () => {
  let t = 0; let polls = 0;
  const state = { workers: [{ id: 'w', pid: 7 }] };
  const r = await awaitSnapshotCompat(() => state, { isAlive: () => true, readActivity: () => (polls >= 1 ? { pid: 7, signalReadyAt: null } : null), now: () => t, sleep: async (ms) => { polls++; t += ms; }, timeoutMs: 1000, pollMs: 100 });
  assert.deepEqual(r, { incompatible: [], unknown: [], state });
});

test('awaitSnapshotCompat: markers that appear one after another re-arm the deadline, a stall still fails closed (#768)', async () => {
  const state = { workers: [1, 2, 3].map((pid) => ({ id: `w${pid}`, pid })) };
  const run = async (appearsAt) => {
    let t = 0; let progress = 0;
    const readActivity = (file) => { const pid = Number(/w(\d)/.exec(file)[1]); return t >= appearsAt[pid] ? { pid, signalReadyAt: 1 } : null; };
    const r = await awaitSnapshotCompat(() => state, { isAlive: () => true, readActivity, now: () => t, sleep: async (ms) => { t += ms; }, timeoutMs: 1000, pollMs: 100, onProgress: () => { progress++; } });
    return { unknown: r.unknown, t, progress };
  };
  assert.deepEqual(await run({ 1: 800, 2: 1600, 3: 2400 }), { unknown: [], t: 2400, progress: 2 });
  assert.deepEqual(await run({ 1: 800, 2: Infinity, 3: Infinity }), { unknown: ['w2', 'w3'], t: 1800, progress: 1 });
});

test('classifySnapshotCompat: an unavailable snapshot is NOT an empty fleet (#331 review)', () => {
  const deps = { isAlive: () => true, readActivity: () => null };
  assert.equal(classifySnapshotCompat(null, deps), null);
  assert.equal(classifySnapshotCompat(undefined, deps), null);
  assert.equal(classifySnapshotCompat(42, deps), null);
  // A readable-but-workerless snapshot IS a valid empty fleet.
  assert.deepEqual(classifySnapshotCompat({}, deps), { incompatible: [], unknown: [], state: {} });
  assert.deepEqual(classifySnapshotCompat({ workers: [] }, deps), { incompatible: [], unknown: [], state: { workers: [] } });
});

test('classifySnapshotCompat: both classifiers share ONE marker read per worker (#331 review)', async () => {
  // Regression for the split-read race: a legacy marker landing BETWEEN the
  // incompatible pass and the unknown pass must still be classified
  // incompatible — never adopted. With one shared read the verdict is atomic.
  let reads = 0;
  const state = { workers: [{ id: 'w', pid: 7 }] };
  const readActivity = () => { reads += 1; return { pid: 7, readyAt: 1, jobs: [] }; }; // legacy marker (no signalReadyAt key)
  const c = classifySnapshotCompat(state, { isAlive: () => true, readActivity });
  assert.equal(reads, 1);
  assert.deepEqual(c.incompatible, ['w']);
  assert.deepEqual(c.unknown, []);
  assert.equal(c.state, state);
});

test('awaitSnapshotCompat: an UNAVAILABLE snapshot is retried, then fails closed — never adopted as empty (#331 review)', async () => {
  let t = 0;
  // Unavailable for the whole window: reports state:null so the caller refuses
  // the handoff instead of adopting zero workers.
  const gone = await awaitSnapshotCompat(() => null, { isAlive: () => true, readActivity: () => null, now: () => t, sleep: async (ms) => { t += ms; }, timeoutMs: 1000, pollMs: 100 });
  assert.deepEqual(gone, { incompatible: [], unknown: [], state: null });
  // A throwing read is the same unavailable signal, and a LATER readable
  // snapshot is adopted from (the retry recovers).
  t = 0; let calls = 0;
  const state = { workers: [{ id: 'w', pid: 7 }] };
  const recovered = await awaitSnapshotCompat(() => { calls += 1; if (calls < 3) throw new Error('torn read'); return state; }, { isAlive: () => true, readActivity: () => ({ pid: 7, signalReadyAt: null }), now: () => t, sleep: async (ms) => { t += ms; }, timeoutMs: 1000, pollMs: 100 });
  assert.deepEqual(recovered, { incompatible: [], unknown: [], state });
});

test('#331 upgrade CLI wait budget covers quiesce + marker wait + ack phases', async () => {
  const m = await import('./c8ctl-plugin.js');
  // defaults: 30s quiesce + 15s marker wait + 15s ack + 10s slack
  assert.ok(m.supervisorUpgradeCliWaitBudgetMs() >= 30_000 + 15_000 + 15_000);
});

test('writeRetargetSidecar: creates the dir, writes the pid, reports failure so the caller does not SIGUSR2 (#331 review)', async () => {
  const { mkdtempSync, readFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-sidecar-'));
  try {
    const act = join(home, 'missing-dir', 'w1.json');
    assert.equal(writeRetargetSidecar(act, 4242), null);
    assert.equal(readFileSync(`${act}.upgrade`, 'utf8'), '4242');
    const failing = { mkdirSync() {}, writeFileSync() { throw new Error('EACCES'); } };
    assert.match(writeRetargetSidecar(act, 1, failing), /EACCES/);
    const failingDir = { mkdirSync() { throw new Error('ENOSPC'); }, writeFileSync() { throw new Error('unreached'); } };
    assert.match(writeRetargetSidecar(act, 1, failingDir), /ENOSPC/);
  } finally { rmSync(home, { recursive: true, force: true }); }
});

test('advanceRetargetSignal: retries a failed sidecar write each poll and signals only after it lands (#331 review)', () => {
  const p = { pid: 1, signalled: false, sidecarPending: true };
  let writes = 0; let signals = 0;
  const writeSidecar = () => (++writes === 1 ? 'EMFILE' : null);
  const signal = () => { signals++; };
  assert.equal(advanceRetargetSignal(p, { ready: true, writeSidecar, signal }), false);
  assert.equal(signals, 0); assert.equal(p.sidecarPending, true);
  assert.equal(advanceRetargetSignal(p, { ready: true, writeSidecar, signal }), true);
  assert.equal(signals, 1); assert.equal(p.sidecarPending, false); assert.equal(p.signalled, true);
  assert.equal(advanceRetargetSignal(p, { ready: true, writeSidecar, signal }), false);
  assert.equal(writes, 2); assert.equal(signals, 1);
  // written but handler not ready: no signal, no rewrite next time
  const q = { pid: 2, signalled: false, sidecarPending: true };
  assert.equal(advanceRetargetSignal(q, { ready: false, writeSidecar: () => null, signal }), false);
  assert.equal(q.sidecarPending, false); assert.equal(signals, 1);
});

test('classifySnapshotCompat reads a reloaded worker\'s persisted per-spawn marker (#340 review)', () => {
  const dir = '/tmp/acts';
  const per = supervisorWorkerActivityFile('w1').replace(/[^/]+$/, 'w1-abc.json');
  const state = { workers: [{ id: 'w1', pid: 4242, activityFile: per }] };
  const seen = [];
  const readActivity = (id, file) => { seen.push(file); return file === per ? { pid: 4242, signalReady: true, readyAt: 1 } : null; };
  const c = classifySnapshotCompat(state, { isAlive: () => true, readActivity });
  assert.deepEqual(seen, [per]);
  assert.deepEqual(c.unknown, []);
  // An out-of-dir path is never trusted: falls back to the default marker.
  assert.equal(snapshotRecActivityFile({ id: 'w1', activityFile: `${dir}/evil.json` }), supervisorWorkerActivityFile('w1'));
  assert.equal(snapshotRecActivityFile({ id: 'w1' }), supervisorWorkerActivityFile('w1'));
});

test('reloadReadyTimeoutMsFor covers a poll window longer than the default deadline (#340 review)', () => {
  assert.ok(reloadReadyTimeoutMsFor(['--poll-timeout', '180000'], 120000) > 180000);
  assert.ok(reloadReadyTimeoutMsFor(['--poll-timeout=180000'], 120000) > 180000);
  assert.equal(reloadReadyTimeoutMsFor([], 120000), 120000);
  assert.equal(reloadReadyTimeoutMsFor(['--poll-timeout', '-1'], 120000), 120000);
  assert.equal(reloadReadyTimeoutMsFor(['--poll-timeout', '180000'], 300, true), 300, 'explicit override wins');
});

test('workforce start threads ctx so an explicit --profile override is pinned (#351 review)', async () => {
  const { readFileSync } = await import('node:fs');
  const src = ['./c8ctl-plugin.js', './commands/workforce.mjs']
    .map((f) => readFileSync(new URL(f, import.meta.url), 'utf8')).join('\n');
  assert.match(src, /await workforceCommand\(req, flags, ctx\)/);
  assert.match(src, /await workforceStartCmd\(req, flags, manifestName, ctx\)/);
  assert.match(src, /args: withConnectionProfileArg\(d\.args, ctx\)/);
});

test('#342 default quiesce budget covers one admitted worker force-stop plus slack', async () => {
  const p = await import('./lib/paths.mjs');
  if (process.env.NANO_SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS) return;
  assert.ok(p.SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS >= p.WORKER_FORCE_STOP_BACKSTOP_MS + p.SUPERVISOR_UPGRADE_QUIESCE_SLACK_MS);
  assert.ok(p.SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS >= 30_000);
});
