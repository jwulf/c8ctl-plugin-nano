// Issue #765: kernel-level engine guard (Landlock) for non-Node clients.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync, spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { supervisorServiceEnv } from '../supervisor/js/lifecycle.mjs';
import { enableWorkerLogTimestamps, workerLogTimestamps } from './paths.mjs';
import { ENGINE_NETGUARD_SCRIPT, engineNetguardSupport, wrapWithEngineNetguard } from './engine-netguard.mjs';

const GUARD = (ports) => ({ NANO_ENGINE_GUARD: JSON.stringify({ ports }), NANO_ENGINE_NETGUARD: 'on' });
const yes = { probe: () => ({ ok: true }), platform: 'linux' };

test('no policy, blank policy or opt-out leaves the line unchanged', () => {
  assert.equal(wrapWithEngineNetguard('x', {}, yes).applied, false);
  assert.equal(wrapWithEngineNetguard('x', { NANO_ENGINE_GUARD: '' }, yes).line, 'x');
  assert.equal(wrapWithEngineNetguard('x', { ...GUARD([8080]), NANO_ENGINE_NETGUARD: 'off' }, yes).line, 'x');
});

test('intentional opt-outs are flagged optOut; an unsupported host is not', async () => {
  for (const env of [{}, { NANO_ENGINE_GUARD: '' }, { NANO_ENGINE_GUARD: '   ' }, { ...GUARD([8080]), NANO_ENGINE_NETGUARD: 'off' }]) {
    assert.equal(wrapWithEngineNetguard('x', env, yes).optOut, true, JSON.stringify(env));
  }
  assert.notEqual(wrapWithEngineNetguard('x', GUARD([8080]), { platform: 'darwin' }).optOut, true);
  const { netguardLine } = await import('../work/run-agent-job.mjs');
  const warns = [];
  const logger = { warn: (m) => warns.push(m) };
  for (const env of [{}, { NANO_ENGINE_GUARD: '' }, { ...GUARD([8080]), NANO_ENGINE_NETGUARD: 'off' }]) netguardLine('x', env, logger);
  assert.deepEqual(warns, [], 'an opt-out must not warn or consume the once-only latch');
});

test('the unsupported-host warning uses the c8ctl logger when no logger is passed (#770)', async (t) => {
  const platform = Object.getOwnPropertyDescriptor(process, 'platform');
  const c8ctl = Object.getOwnPropertyDescriptor(globalThis, 'c8ctl');
  // Fresh module instances: the once-only latch is per process.
  const { netguardLine } = await import('../work/run-agent-job.mjs?netguard-default-logger');
  const { netguardLine: withOwnLogger } = await import('../work/run-agent-job.mjs?netguard-own-logger');
  const hostWarns = [];
  const ownWarns = [];
  const consoleWarn = t.mock.method(console, 'warn', () => {});
  const timestamps = workerLogTimestamps;
  try {
    Object.defineProperty(process, 'platform', { ...platform, value: 'darwin' });
    globalThis.c8ctl = { outputMode: 'text', getLogger: () => ({ warn: (m) => hostWarns.push(m) }) };
    enableWorkerLogTimestamps(true);
    assert.equal(netguardLine('x', GUARD([8080]), undefined, '[job 1]'), 'x');
    netguardLine('x', GUARD([8080]), null, '[job 2]');
    assert.equal(hostWarns.length, 1, 'warns once per process');
    assert.match(hostWarns[0], /^\d{4}-\d\d-\d\dT\S+Z \[job 1\] kernel engine guard not applied \(not Linux\)/);
    withOwnLogger('x', GUARD([8080]), { warn: (m) => ownWarns.push(m) }, '[job 3]');
    assert.equal(ownWarns.length, 1, 'a passed logger still wins');
    assert.equal(hostWarns.length, 1);
    assert.equal(consoleWarn.mock.callCount(), 0);
  } finally {
    enableWorkerLogTimestamps(timestamps);
    Object.defineProperty(process, 'platform', platform);
    if (c8ctl) Object.defineProperty(globalThis, 'c8ctl', c8ctl); else delete globalThis.c8ctl;
  }
});

test('unsupported host fails open with a reason', () => {
  const r = wrapWithEngineNetguard('x', GUARD([8080]), { platform: 'darwin' });
  assert.deepEqual([r.line, r.applied, r.reason], ['x', false, 'not Linux']);
  assert.equal(engineNetguardSupport({ platform: 'win32' }).ok, false);
});

test('wraps the line as one quoted sh -c argument', { skip: process.platform === 'win32' && 'needs a POSIX sh' }, () => {
  const r = wrapWithEngineNetguard("echo 'a b'", GUARD([8080]), yes);
  assert.equal(r.applied, true);
  // Strip the whole wrapper prefix (python, -I, script) so the test never runs python;
  // assert it matched so a prefix change fails loudly instead of silently executing python.
  const prefix = /^\S+ -I '[^']*'/;
  assert.match(r.line, prefix);
  const out = spawnSync('sh', ['-c', r.line.replace(prefix, 'exec')], { encoding: 'utf8' });
  assert.equal(out.stdout, 'a b\n');
});

const supported = process.platform === 'linux' && engineNetguardSupport().ok;

test('a non-Node client cannot reach a guarded port; other ports work', { skip: !supported && 'no Landlock TCP support' }, async () => {
  const srv = createServer((s) => { s.on('error', () => {}); s.end('ok'); }); await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const other = createServer((s) => { s.on('error', () => {}); s.end('ok'); }); await new Promise((r) => other.listen(0, '127.0.0.1', r));
  const port = srv.address().port; const otherPort = other.address().port;
  const probe = (p) => new Promise((resolve) => {
    // Python's socket is a non-Node client, like curl/Java/Go.
    const code = `import socket\ntry:\n socket.create_connection(("127.0.0.1", ${p}), 3).close(); print("open")\nexcept OSError: print("refused")`;
    const line = wrapWithEngineNetguard(`python3 -c '${code}'`, GUARD([port])).line;
    const c = spawn('sh', ['-c', line], { env: { ...process.env, ...GUARD([port]) } });
    let out = ''; c.stdout.on('data', (d) => { out += d; }); c.on('close', () => resolve(out.trim()));
  });
  try {
    assert.equal(await probe(port), 'refused');
    assert.equal(await probe(otherPort), 'open');
  } finally { srv.close(); other.close(); }
});

const hasPython = !spawnSync('python3', ['-c', ''], { stdio: 'ignore' }).error;

test('the script probes and execs', { skip: (process.platform !== 'linux' || !hasPython) && 'needs Linux + python3' }, () => {
  const r = spawnSync('python3', [ENGINE_NETGUARD_SCRIPT, 'sh', '-c', 'echo hi'], { encoding: 'utf8', env: { ...process.env, NANO_ENGINE_GUARD: '' } });
  assert.equal(r.stdout, 'hi\n');
});

test('shared web ports are never kernel-blocked (port-wide rule would cut HTTPS)', () => {
  assert.equal(wrapWithEngineNetguard('x', GUARD([443]), yes).applied, false);
  assert.equal(wrapWithEngineNetguard('x', GUARD([80, 443]), yes).applied, false);
  assert.equal(wrapWithEngineNetguard('x', GUARD([443, 8080]), yes).applied, true);
});

test('the probed absolute interpreter path is reused, not re-resolved via the job PATH', () => {
  const r = wrapWithEngineNetguard('x', GUARD([8080]), { platform: 'linux', probe: () => ({ ok: true, python: '/opt/py/bin/python3' }) });
  assert.match(r.line, /^'\/opt\/py\/bin\/python3' /);
});

test('the opt-out survives service installation', () => {
  assert.equal(supervisorServiceEnv({ PATH: '/bin', NANO_ENGINE_NETGUARD: 'off' }).NANO_ENGINE_NETGUARD, 'off');
});

test('the wrapper runs python isolated (-I) so a job PYTHONHOME/PYTHONPATH cannot break it', () => {
  const r = wrapWithEngineNetguard('x', GUARD([8080]), { platform: 'linux', probe: () => ({ ok: true, python: '/usr/bin/python3' }) });
  assert.match(r.line, /^'\/usr\/bin\/python3' -I /);
});

test('a bogus PYTHONHOME does not stop the isolated wrapper', { skip: (process.platform !== 'linux' || !hasPython) && 'needs Linux + python3' }, () => {
  const r = spawnSync('python3', ['-I', ENGINE_NETGUARD_SCRIPT, 'sh', '-c', 'echo hi'], { encoding: 'utf8', env: { ...process.env, NANO_ENGINE_GUARD: '', PYTHONHOME: '/nonexistent' } });
  assert.equal(r.stdout.trim(), 'hi');
});

// Issue #785: the guard plus a second (harness-like) Landlock filesystem layer
// that handles and allows writes incl. REFER must still allow a cross-directory
// rename; the guarded port stays refused and other ports connect.
const FS_LAYER = `
import ctypes, os, sys
libc = ctypes.CDLL(None, use_errno=True); libc.syscall.restype = ctypes.c_long
class R(ctypes.Structure): _fields_ = [("fs", ctypes.c_uint64)]
class P(ctypes.Structure):
    _fields_ = [("allowed", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]
acc = (1 << 14) - 1  # every fs right of ABI <= 2, REFER (1<<13) included
fd = libc.syscall(444, ctypes.byref(R(acc)), ctypes.c_size_t(8), ctypes.c_uint32(0))
assert fd >= 0, "create"
root = os.open("/", os.O_PATH | os.O_CLOEXEC)
assert libc.syscall(445, fd, 1, ctypes.byref(P(acc, root)), 0) == 0, "add_rule"
libc.prctl(38, 1, 0, 0, 0)
assert libc.syscall(446, fd, 0) == 0, "restrict"
os.execvp(sys.argv[1], sys.argv[1:])
`;

test('guard + a filesystem Landlock layer: cross-directory rename works, guarded port refused', { skip: (!supported || !hasPython) && 'no Landlock TCP support' }, async () => {
  const { mkdtempSync, writeFileSync, mkdirSync, existsSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'ng785-'));
  mkdirSync(join(dir, 'a')); mkdirSync(join(dir, 'b')); writeFileSync(join(dir, 'a', 'f'), 'x');
  writeFileSync(join(dir, 'fs.py'), FS_LAYER);
  const srv = createServer((s) => { s.on('error', () => {}); s.end('ok'); }); await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const other = createServer((s) => { s.on('error', () => {}); s.end('ok'); }); await new Promise((r) => other.listen(0, '127.0.0.1', r));
  const port = srv.address().port; const otherPort = other.address().port;
  const run = (code) => new Promise((resolve) => {
    const inner = `python3 ${join(dir, 'fs.py')} python3 -c '${code}'`;
    const line = wrapWithEngineNetguard(inner, GUARD([port])).line;
    const c = spawn('sh', ['-c', line], { env: { ...process.env, ...GUARD([port]) } });
    let out = ''; c.stdout.on('data', (d) => { out += d; }); c.stderr.on('data', (d) => { out += d; }); c.on('close', () => resolve(out.trim()));
  });
  const probe = (p) => run(`import socket\ntry:\n socket.create_connection(("127.0.0.1", ${p}), 3).close(); print("open")\nexcept OSError: print("refused")`);
  try {
    const r = await run(`import os\ntry:\n os.rename("${join(dir, 'a', 'f')}", "${join(dir, 'b', 'f')}"); print("renamed")\nexcept OSError as e: print("failed", e)`);
    assert.equal(r, 'renamed');
    assert.ok(existsSync(join(dir, 'b', 'f')));
    assert.equal(await probe(port), 'refused');
    assert.equal(await probe(otherPort), 'open');
  } finally { srv.close(); other.close(); rmSync(dir, { recursive: true, force: true }); }
});
