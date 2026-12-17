import { existsSync as existsSyncTc } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, existsSync, symlinkSync, rmSync, mkdirSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { tryReclaimMutex, ownerWriteRetryable,
  parseRustToolchain, validRustChannel, provisionPinnedToolchains, withHostLock,
  toolchainFailureNote, withToolchainNote, toolchainEnv, toolchainProvisionEnabled, TOOLCHAIN_PROVIDERS, readPinFile, runCommand,
} from './toolchain-provision.mjs';

const tmp = () => mkdtempSync(join(tmpdir(), 'tcp-'));

test('parses rust-toolchain.toml with components and targets (clippy+rustfmt always added)', () => {
  const r = parseRustToolchain('# pin\n[toolchain]\nchannel = "1.100.1"\ncomponents = [\n "rust-src", # x\n "clippy"\n]\ntargets = ["wasm32-unknown-unknown"]\n');
  assert.deepEqual(r, { channel: '1.100.1', components: ['rust-src', 'clippy', 'rustfmt'], targets: ['wasm32-unknown-unknown'] });
});

test('parses the legacy rust-toolchain file', () => {
  assert.deepEqual(parseRustToolchain('nightly-2026-01-02\n', { legacy: true }), { channel: 'nightly-2026-01-02', components: ['clippy', 'rustfmt'], targets: [] });
  assert.equal(parseRustToolchain('[toolchain]\nchannel = "beta"\n', { legacy: true }).channel, 'beta');
});

test('channel validation rejects anything that is not a version/channel', () => {
  for (const ok of ['1.100.1', '1.80', 'stable', 'beta', 'nightly', 'nightly-2026-12-14']) assert.ok(validRustChannel(ok), ok);
  for (const bad of ['--help', '1.100.1 --force', 'stable;rm', 'nightly-26-1-1', '../x', '', 'foo', '2.0.0x']) assert.ok(!validRustChannel(bad), bad);
  assert.match(parseRustToolchain('[toolchain]\nchannel = "--force"\n').error, /invalid toolchain channel/);
  assert.match(parseRustToolchain('[toolchain]\nchannel = "stable"\ncomponents = ["--x"]\n').error, /invalid component/);
  assert.match(parseRustToolchain('[toolchain]\nchannel = "stable"\ntargets = ["-t"]\n').error, /invalid target/);
  assert.match(parseRustToolchain('[toolchain]\n').error, /no toolchain channel/);
});

function fakeRustup({ installed = false, installCode = 0, extraComponents = '' } = {}) {
  const calls = [];
  let have = installed;
  const run = async (cmd, args) => {
    calls.push([cmd, ...args]);
    if (args[0] === 'toolchain' && args[1] === 'list') return { code: 0, stdout: have ? '1.100.1-x86_64-unknown-linux-gnu\n' : 'stable-x86_64-unknown-linux-gnu (default)\n', stderr: '' };
    if (args[0] === 'component') return { code: 0, stdout: 'clippy-x86_64-unknown-linux-gnu\nrustfmt-x86_64-unknown-linux-gnu\nrustc-x86_64-unknown-linux-gnu\n' + extraComponents, stderr: '' };
    if (args[0] === 'toolchain' && args[1] === 'install') { if (installCode === 0) have = true; return { code: installCode, stdout: '', stderr: installCode ? 'error: could not download\n' : '' }; }
    return { code: 1, stdout: '', stderr: '' };
  };
  return { run, calls };
}
const quiet = { info() {}, warn() {} };

test('already installed: no install, no lock', async () => {
  const d = tmp(); writeFileSync(join(d, 'rust-toolchain.toml'), '[toolchain]\nchannel = "1.100.1"\n');
  const { run, calls } = fakeRustup({ installed: true });
  let locked = 0;
  const r = await provisionPinnedToolchains(d, { run, lockDir: tmp(), lock: async (_p, fn) => { locked++; return fn(); }, logger: quiet });
  assert.equal(r[0].status, 'present');
  assert.equal(locked, 0);
  assert.ok(!calls.some((c) => c[2] === 'install'));
});

test('missing: installs under the lock with validated argv', async () => {
  const d = tmp(); writeFileSync(join(d, 'rust-toolchain.toml'), '[toolchain]\nchannel = "1.100.1"\ntargets = ["wasm32-wasip1"]\n');
  const { run, calls } = fakeRustup();
  const lockPaths = [];
  const r = await provisionPinnedToolchains(d, { run, lockDir: '/L', lock: async (p, fn) => { lockPaths.push(p); return fn(); }, logger: quiet });
  assert.equal(r[0].status, 'installed');
  assert.deepEqual(lockPaths, ['/L/rust.lock']);
  assert.deepEqual(calls.find((c) => c[2] === 'install'), ['rustup', 'toolchain', 'install', '1.100.1', '--profile', 'minimal', '--no-self-update', '--component', 'clippy', '--component', 'rustfmt', '--target', 'wasm32-wasip1']);
  assert.deepEqual(toolchainEnv(r), {});
});

test('install failure yields the note and env; invalid pin never runs rustup', async () => {
  const d = tmp(); writeFileSync(join(d, 'rust-toolchain'), '1.100.1\n');
  const { run } = fakeRustup({ installCode: 1 });
  const r = await provisionPinnedToolchains(d, { run, logger: quiet });
  assert.equal(r[0].status, 'failed');
  assert.match(toolchainFailureNote(r), /pinned toolchain rust 1\.100\.1 \(rust-toolchain\) unavailable: error: could not download/);
  assert.match(toolchainEnv(r).NANO_TOOLCHAIN_UNAVAILABLE, /rust 1\.100\.1/);
  const env = { task: { prompt: 'do it' } };
  const once = withToolchainNote(env, r);
  assert.match(once.task.prompt, /tell the operator|Tell the operator/);
  assert.equal(withToolchainNote(once, r), once);
  assert.equal(env.task.prompt, 'do it');

  const d2 = tmp(); writeFileSync(join(d2, 'rust-toolchain.toml'), '[toolchain]\nchannel = "x --force"\n');
  const f = fakeRustup();
  const r2 = await provisionPinnedToolchains(d2, { run: f.run, logger: quiet });
  assert.equal(r2[0].status, 'invalid');
  assert.equal(f.calls.length, 0);
  assert.deepEqual(await provisionPinnedToolchains(tmp(), { run: f.run, logger: quiet }), []);
});

test('host lock serialises concurrent holders and is released', async () => {
  const lock = join(tmp(), 'sub', 'rust.lock');
  let active = 0; let max = 0;
  const job = () => withHostLock(lock, async () => { active++; max = Math.max(max, active); await new Promise((r) => setTimeout(r, 20)); active--; }, { pollMs: 5 });
  await Promise.all([job(), job(), job()]);
  assert.equal(max, 1);
  assert.ok(!existsSync(lock));
});

test('NANO_TOOLCHAIN_PROVISION=off disables it', () => {
  assert.equal(toolchainProvisionEnabled({ NANO_TOOLCHAIN_PROVISION: 'off' }), false);
  assert.equal(toolchainProvisionEnabled({}), true);
});

// Review round 1 (PR 514): legacy trailing args, rustup precedence, safe reads, cancellation.
test('legacy pin with trailing arguments is invalid', () => {
  assert.match(parseRustToolchain('1.100.1 --force\n', { legacy: true }).error, /invalid toolchain channel/);
  assert.equal(parseRustToolchain('1.100.1\n', { legacy: true }).channel, '1.100.1');
});

test('legacy rust-toolchain wins over rust-toolchain.toml (rustup precedence)', () => {
  const d = mkdtempSync(join(tmpdir(), 'tc-prec-'));
  writeFileSync(join(d, 'rust-toolchain'), '1.80.0\n');
  writeFileSync(join(d, 'rust-toolchain.toml'), '[toolchain]\nchannel = "1.90.0"\n');
  const r = TOOLCHAIN_PROVIDERS[0].detect(d);
  assert.equal(r.file, 'rust-toolchain'); assert.equal(r.channel, '1.80.0');
});

test('pin symlinks, non-regular and oversized files are refused', () => {
  const d = mkdtempSync(join(tmpdir(), 'tc-safe-'));
  writeFileSync(join(d, 'secret'), 'ghp_SECRETVALUE\n');
  symlinkSync(join(d, 'secret'), join(d, 'rust-toolchain'));
  const r = TOOLCHAIN_PROVIDERS[0].detect(d);
  assert.match(r.error, /symlink/); assert.ok(!JSON.stringify(r).includes('SECRET'));
  assert.match(readPinFile(d).error, /not a regular file/);
  const big = join(d, 'big'); writeFileSync(big, 'x'.repeat(70 * 1024));
  assert.match(readPinFile(big).error, /larger than/);
  assert.equal(readPinFile(join(d, 'nope')), null);
});

test('an aborted signal stops lock waits, installs and kills a running command', async () => {
  const ac = new AbortController(); ac.abort();
  await assert.rejects(withHostLock(join(tmpdir(), `tc-ab-${process.pid}`), async () => 1, { signal: ac.signal }), /aborted/);
  const d = mkdtempSync(join(tmpdir(), 'tc-ab-'));
  writeFileSync(join(d, 'rust-toolchain'), '1.80.0\n');
  let installs = 0;
  const res = await provisionPinnedToolchains(d, { signal: ac.signal, providers: [{ ...TOOLCHAIN_PROVIDERS[0], installed: async () => false, install: async () => { installs++; return { code: 0 }; } }], logger: {} });
  assert.equal(installs, 0); assert.equal(res.length, 0);
  const ac2 = new AbortController();
  const p = runCommand(process.execPath, ['-e', 'setTimeout(()=>{},60000)'], { signal: ac2.signal });
  setTimeout(() => ac2.abort(), 50);
  const r = await p; assert.equal(r.aborted, true);
});

// Review round 2 (PR 514): strict arrays, quoted keys, owned stale-lock reclamation.
test('non-string or malformed components/targets entries are rejected', () => {
  for (const v of ['[123, "rust-src"]', '["rust-src", foo]', '["a" "b"]', '"rust-src"', '[true]']) {
    assert.match(parseRustToolchain(`[toolchain]\nchannel = "stable"\ncomponents = ${v}\n`).error || '', /malformed|must be an array/, v);
    assert.match(parseRustToolchain(`[toolchain]\nchannel = "stable"\ntargets = ${v}\n`).error || '', /malformed|must be an array/, v);
  }
  assert.deepEqual(parseRustToolchain('[toolchain]\nchannel = "stable"\ncomponents = ["rust-src",]\n').components, ['rust-src', 'clippy', 'rustfmt']);
  assert.deepEqual(parseRustToolchain('[toolchain]\nchannel = "stable"\ncomponents = []\n').components, ['clippy', 'rustfmt']);
});

test('quoted TOML keys are recognised', () => {
  const r = parseRustToolchain('[toolchain]\n"channel" = "1.80.0"\n"components" = ["rust-src"]\n\'targets\' = ["wasm32-unknown-unknown"]\n');
  assert.equal(r.channel, '1.80.0');
  assert.ok(r.components.includes('rust-src'));
  assert.deepEqual(r.targets, ['wasm32-unknown-unknown']);
});

test('stale-lock reclaim never deletes a fresh lock acquired by another worker', async () => {
  const lock = join(tmp(), 'rust.lock');
  // Worker A holds a fresh lock; B sees an mtime that looks stale only in its stale-check, then re-checks under the mutex.
  let inA = false; let releaseA;
  const a = withHostLock(lock, async () => { inA = true; await new Promise((r) => { releaseA = r; }); });
  while (!inA) await new Promise((r) => setTimeout(r, 2));
  let calls = 0;
  const fakeNow = () => (++calls === 2 ? Date.now() + 60 * 60_000 : Date.now()); // the first stale check looks stale, re-check does not
  let bRan = false;
  const b = withHostLock(lock, async () => { bRan = true; }, { now: fakeNow, pollMs: 5, timeoutMs: 60 * 60_000 });
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(bRan, false, 'B must not take over a fresh lock');
  assert.ok(existsSync(lock));
  releaseA(); await a; await b;
  assert.equal(bRan, true);
  assert.ok(!existsSync(lock));
});

test('release does not remove a lock now owned by someone else', async () => {
  const lock = join(tmp(), 'rust.lock');
  await withHostLock(lock, async () => {
    rmSync(lock, { recursive: true, force: true });
    mkdirSync(lock); writeFileSync(join(lock, 'owner'), 'other');
  });
  assert.ok(existsSync(lock));
});

test('a stale lock whose reclaim mutex is held sleeps and honours the timeout (no busy spin)', async () => {
  const lock = join(tmp(), 'rust.lock');
  mkdirSync(lock); writeFileSync(join(lock, 'owner'), 'dead');
  mkdirSync(`${lock}.reclaim`); // a fresh reclaim mutex held by someone else
  let t = Date.now() + 60 * 60_000; // the lock looks stale
  const now = () => t;
  utimesSync(`${lock}.reclaim`, t / 1000, t / 1000); // mutex is fresh relative to the fake clock
  let sleeps = 0;
  const sleep = async () => { sleeps++; t += 1000; };
  await assert.rejects(withHostLock(lock, async () => 1, { now, sleep, pollMs: 1, timeoutMs: 3500, staleMs: 1000 }), /timed out/);
  assert.ok(sleeps >= 1 && sleeps < 10, `slept ${sleeps}`);
});

test('release is serialised with stale reclamation: it waits for the reclaim mutex before checking ownership', async () => {
  const lock = join(tmp(), 'rust.lock');
  const mutex = `${lock}.reclaim`;
  let fnDone = false;
  const p = withHostLock(lock, async () => { mkdirSync(mutex); fnDone = true; }, { pollMs: 5 });
  while (!fnDone) await new Promise((r) => setTimeout(r, 2));
  await new Promise((r) => setTimeout(r, 30));
  // A reclaimer holds the mutex: release must not have checked/renamed the lock yet.
  assert.ok(existsSync(lock), 'release ran while the reclaim mutex was held');
  // Simulate the reclaim + re-acquire by another job while we wait (after our token would have been read).
  rmSync(lock, { recursive: true, force: true }); mkdirSync(lock); writeFileSync(join(lock, 'owner'), 'other-job');
  rmSync(mutex, { recursive: true, force: true });
  await p;
  assert.ok(existsSync(join(lock, 'owner')), "release deleted another job's lock");
  assert.ok(!existsSync(mutex), 'release left the mutex behind');
});

test('#504: an existing reclaim mutex, even an old one, is never removed by a waiter', () => {
  const d = mkdtempSync(join(tmpdir(), 'tp-mutex-'));
  try {
    const mutex = join(d, 'l.reclaim');
    mkdirSync(mutex);
    writeFileSync(join(mutex, 'marker'), 'live'); // a replacement holder after any staleness check
    const old = new Date(Date.now() - 60_000);
    utimesSync(mutex, old, old);
    assert.equal(tryReclaimMutex(mutex), false);
    assert.ok(existsSync(join(mutex, 'marker')), 'mutex untouched (a fresh holder is never displaced)');
    rmSync(mutex, { recursive: true });
    assert.equal(tryReclaimMutex(mutex), true);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('#504: an abandoned reclaim mutex bounds waiters by the timeout and the error names it', async () => {
  const d = mkdtempSync(join(tmpdir(), 'tp-mutex-'));
  try {
    const lock = join(d, 'l');
    const old = new Date(Date.now() - 60 * 60_000);
    for (const p of [lock, `${lock}.reclaim`]) { mkdirSync(p); utimesSync(p, old, old); }
    await assert.rejects(withHostLock(lock, async () => {}, { timeoutMs: 100, pollMs: 5 }), (e) => e.message.includes(`${lock}.reclaim behind`));
    assert.ok(existsSync(`${lock}.reclaim`), 'mutex left for the operator');
    rmSync(`${lock}.reclaim`, { recursive: true });
    let ran = false;
    await withHostLock(lock, async () => { ran = true; }, { timeoutMs: 2000, pollMs: 5 });
    assert.ok(ran, 'recovers once the mutex is removed');
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('#504: an EEXIST/ENOENT owner-token write is a hand-over (retry), never a cleanup', () => {
  assert.equal(ownerWriteRetryable({ code: 'EEXIST' }), true, 'another worker re-acquired: its lock must not be deleted');
  assert.equal(ownerWriteRetryable({ code: 'ENOENT' }), true);
  assert.equal(ownerWriteRetryable({ code: 'ENOSPC' }), false);
});

// #504 follow-up: pin the sandbox to the provisioning rustup store.
import { toolchainStoreLock, resolveRustupHome, toolchainEnv as tcEnv2, toolchainFailureNote as tcNote2 } from './toolchain-provision.mjs';

const showHome = (home, code = 0) => async (cmd, args) => (cmd === 'rustup' && args.join(' ') === 'show home' ? { code, stdout: `${home}\n`, stderr: '' } : { code: 1, stdout: '', stderr: 'unexpected' });
const quietStore = { warn() {}, info() {} };
const okRust = [{ provider: 'rust', file: 'rust-toolchain.toml', label: 'rust 1.80.0', status: 'present' }];

test('store lock: RUSTUP_HOME equals the provisioning store', async () => {
  const r = await toolchainStoreLock(okRust, { run: showHome('/home/w/.rustup'), logger: quietStore, canRead: () => true });
  assert.deepEqual(r.lockedEnv, { RUSTUP_HOME: '/home/w/.rustup' });
  assert.deepEqual(r.results, []);
});

test('store lock: a profile/setup RUSTUP_HOME that differs is warned and overridden', async () => {
  const warns = [];
  const r = await toolchainStoreLock(okRust, { profileEnv: { RUSTUP_HOME: '/other' }, setupEnv: { RUSTUP_HOME: '/home/w/.rustup' }, run: showHome('/home/w/.rustup'), logger: { warn: (m) => warns.push(m), info() {} }, canRead: () => true });
  assert.equal(r.lockedEnv.RUSTUP_HOME, '/home/w/.rustup');
  assert.equal(r.results.length, 1);
  assert.equal(r.results[0].status, 'store-mismatch');
  assert.match(warns.join('\n'), /RUSTUP_HOME=\/other/);
  assert.match(tcEnv2(r.results).NANO_TOOLCHAIN_UNAVAILABLE, /\/other/);
  assert.match(tcNote2(r.results), /differs from the provisioning store/);
  // lockedEnv layers over profile/setup env in the harness, so the store wins.
  assert.equal({ RUSTUP_HOME: '/other', ...r.lockedEnv }.RUSTUP_HOME, '/home/w/.rustup');
});

test('store lock: unreadable store is reported', async () => {
  const r = await toolchainStoreLock(okRust, { run: showHome('/home/w/.rustup'), logger: quietStore, canRead: () => false });
  assert.equal(r.results[0].status, 'store-unreadable');
});

test('store lock: no change without a pin, with a failed pin, or when rustup home cannot be resolved', async () => {
  let called = false;
  const run = async () => { called = true; return { code: 0, stdout: '/x\n', stderr: '' }; };
  assert.deepEqual(await toolchainStoreLock([], { run, logger: quietStore }), { lockedEnv: {}, results: [] });
  assert.deepEqual(await toolchainStoreLock([{ ...okRust[0], status: 'failed', error: 'x' }], { run, logger: quietStore }), { lockedEnv: {}, results: [] });
  assert.equal(called, false);
  assert.deepEqual(await toolchainStoreLock(okRust, { run: showHome('/x', 1), logger: quietStore }), { lockedEnv: {}, results: [] });
  assert.equal(await resolveRustupHome({ run: showHome('relative/path') }), null);
});

test('rustupNameMatches: exact or name-<triple> only, never another component/dated channel', async () => {
  const { rustupNameMatches } = await import('./toolchain-provision.mjs');
  const ok = [['rust-docs', 'rust-docs'], ['rust-docs-x86_64-unknown-linux-gnu', 'rust-docs'], ['rust-std-wasm32-unknown-unknown', 'rust-std'], ['stable-aarch64-apple-darwin', 'stable'], ['clippy-x86_64-pc-windows-msvc', 'clippy']];
  const bad = [['rust-docs-json-x86_64-unknown-linux-gnu', 'rust-docs'], ['nightly-2024-01-01-x86_64-unknown-linux-gnu', 'nightly'], ['rust-src-extra', 'rust-src'], ['rustfmt', 'rust']];
  for (const [i, n] of ok) assert.equal(rustupNameMatches(i, n), true, `${i} ~ ${n}`);
  for (const [i, n] of bad) assert.equal(rustupNameMatches(i, n), false, `${i} !~ ${n}`);
});

test('store lock: the validated channel is locked as RUSTUP_TOOLCHAIN; overrides from worker/profile/setup env are warned', async () => {
  const pinned = [{ ...okRust[0], channel: '1.80.0' }];
  const warns = [];
  const r = await toolchainStoreLock(pinned, { env: { RUSTUP_TOOLCHAIN: 'stable' }, profileEnv: { RUSTUP_TOOLCHAIN: 'nightly' }, setupEnv: { RUSTUP_TOOLCHAIN: '1.80.0' }, run: showHome('/home/w/.rustup'), logger: { warn: (m) => warns.push(m), info() {} }, canRead: () => true });
  assert.deepEqual(r.lockedEnv, { RUSTUP_HOME: '/home/w/.rustup', RUSTUP_TOOLCHAIN: '1.80.0' });
  assert.deepEqual(r.results.map((x) => x.status), ['toolchain-override', 'toolchain-override']);
  assert.equal(warns.length, 2);
  assert.equal(tcEnv2(r.results).NANO_TOOLCHAIN_UNAVAILABLE, undefined);
});

test('provision: rust results carry the pinned channel', async () => {
  const { mkdtempSync, writeFileSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join: j } = await import('node:path');
  const d = mkdtempSync(j(tmpdir(), 'tcch-'));
  writeFileSync(j(d, 'rust-toolchain'), '1.80.0\n');
  const { provisionPinnedToolchains: prov } = await import('./toolchain-provision.mjs');
  const run = async (cmd, args) => (args[0] === 'toolchain' && args[1] === 'list' ? { code: 0, stdout: '1.80.0-x86_64-unknown-linux-gnu\n', stderr: '' } : { code: 0, stdout: '', stderr: '' });
  const res = await prov(d, { run, logger: quietStore });
  assert.equal(res[0].channel, '1.80.0');
});

test('#514: a -preview component pin matches rustup\'s renamed listing (skip install)', async () => {
  for (const [pinned, listed] of [['llvm-tools-preview', 'llvm-tools'], ['rust-analyzer-preview', 'rust-analyzer'], ['llvm-tools', 'llvm-tools-preview']]) {
    const d = tmp(); writeFileSync(join(d, 'rust-toolchain.toml'), `[toolchain]\nchannel = "1.100.1"\ncomponents = ["${pinned}"]\n`);
    const { run, calls } = fakeRustup({ installed: true, extraComponents: `${listed}-x86_64-unknown-linux-gnu\n` });
    let locked = 0;
    const r = await provisionPinnedToolchains(d, { run, lockDir: tmp(), lock: async (_p, fn) => { locked++; return fn(); }, logger: quiet });
    assert.equal(r[0].status, 'present', pinned);
    assert.equal(locked, 0);
    assert.ok(!calls.some((c) => c[2] === 'install'));
  }
  const d = tmp(); writeFileSync(join(d, 'rust-toolchain.toml'), '[toolchain]\nchannel = "1.100.1"\ncomponents = ["llvm-tools-preview"]\n');
  const { run } = fakeRustup({ installed: true });
  const r = await provisionPinnedToolchains(d, { run, lockDir: tmp(), lock: async (_p, fn) => fn(), logger: quiet });
  assert.notEqual(r[0].status, 'present');
});

// #506: a shared, already-installed toolchain is never updated; only missing parts are added.
import { rustInstall } from './toolchain-provision.mjs';
test('#506 rustInstall adds only missing components/targets to an installed toolchain', async () => {
  const calls = [];
  const run = async (cmd, args) => {
    calls.push(args.join(' '));
    if (args[0] === 'toolchain' && args[1] === 'list') return { code: 0, stdout: 'stable-x86_64-unknown-linux-gnu (default)\n', stderr: '' };
    if (args[0] === 'component' && args[1] === 'list') return { code: 0, stdout: 'rustc-x86_64-unknown-linux-gnu\nclippy-x86_64-unknown-linux-gnu\n', stderr: '' };
    if (args[0] === 'target' && args[1] === 'list') return { code: 0, stdout: 'x86_64-unknown-linux-gnu\n', stderr: '' };
    return { code: 0, stdout: '', stderr: '' };
  };
  const r = await rustInstall({ channel: 'stable', components: ['clippy', 'rustfmt'], targets: ['wasm32-unknown-unknown'] }, run);
  assert.equal(r.code, 0);
  assert.ok(!calls.some((c) => c.startsWith('toolchain install')), calls.join('|'));
  assert.ok(calls.includes('component add --toolchain stable rustfmt'));
  assert.ok(calls.includes('target add --toolchain stable wasm32-unknown-unknown'));
});
test('#506 rustInstall installs a missing toolchain', async () => {
  const calls = [];
  const run = async (cmd, args) => { calls.push(args.join(' ')); return args[1] === 'list' ? { code: 0, stdout: 'stable-x\n', stderr: '' } : { code: 0, stdout: '', stderr: '' }; };
  await rustInstall({ channel: '1.80.0', components: ['clippy'], targets: [] }, run);
  assert.ok(calls.some((c) => c.startsWith('toolchain install 1.80.0')));
});

test('#506: a foreign-host-only toolchain is missing on this host and gets installed, not inspected', async () => {
  for (const listed of ['1.80.0-aarch64-unknown-linux-gnu\n', 'stable-x86_64-unknown-linux-gnu\n1.80.0-aarch64-apple-darwin\n']) {
    const calls = [];
    const run = async (cmd, args) => {
      calls.push(args.join(' '));
      if (args[0] === 'show') return { code: 0, stdout: 'Default host: x86_64-unknown-linux-gnu\nrustup home:  /h\n', stderr: '' };
      if (args[0] === 'toolchain' && args[1] === 'list') return { code: 0, stdout: listed, stderr: '' };
      if (args[0] === 'component') return { code: 1, stdout: '', stderr: 'toolchain not installed' };
      return { code: 0, stdout: '', stderr: '' };
    };
    const r = await rustInstall({ channel: '1.80.0', components: ['clippy'], targets: [] }, run);
    assert.equal(r.code, 0);
    assert.ok(calls.some((c) => c.startsWith('toolchain install 1.80.0')), calls.join('|'));
    assert.ok(!calls.some((c) => c.startsWith('component')), calls.join('|'));
  }
});
test('#506: the default-host toolchain is present (no install) when a foreign build also exists', async () => {
  const calls = [];
  const run = async (cmd, args) => {
    calls.push(args.join(' '));
    if (args[0] === 'show') return { code: 0, stdout: 'Default host: x86_64-unknown-linux-gnu\n', stderr: '' };
    if (args[0] === 'toolchain' && args[1] === 'list') return { code: 0, stdout: '1.80.0-aarch64-unknown-linux-gnu\n1.80.0-x86_64-unknown-linux-gnu\n', stderr: '' };
    if (args[0] === 'component') return { code: 0, stdout: 'clippy-x86_64-unknown-linux-gnu\n', stderr: '' };
    return { code: 0, stdout: '', stderr: '' };
  };
  const r = await rustInstall({ channel: '1.80.0', components: ['clippy'], targets: [] }, run);
  assert.equal(r.code, 0);
  assert.ok(!calls.some((c) => c.startsWith('toolchain install')), calls.join('|'));
});

test('runCommand settles on abort when the direct child exited but a detached descendant holds the pipes (#545 review)', { skip: process.platform === 'win32' || !existsSyncTc('/usr/bin/setsid') && !existsSyncTc('/bin/setsid') }, async () => {
  const ac = new AbortController();
  // The descendant escapes the process group (setsid) and keeps stdout/stderr open; sh exits at once.
  const p = runCommand('sh', ['-c', 'setsid sleep 30 & exit 0'], { signal: ac.signal, timeoutMs: 60_000 });
  await new Promise((r) => setTimeout(r, 300));
  ac.abort();
  const r = await Promise.race([p, new Promise((r2) => setTimeout(() => r2('hung'), 3000))]);
  assert.notEqual(r, 'hung');
  assert.equal(r.aborted, true);
});

test('runCommand settles on timeout when the direct child exited but a detached descendant holds the pipes (#545 review)', { skip: process.platform === 'win32' || !existsSyncTc('/usr/bin/setsid') && !existsSyncTc('/bin/setsid') }, async () => {
  const p = runCommand('sh', ['-c', 'setsid sleep 30 & exit 0'], { timeoutMs: 400 });
  const r = await Promise.race([p, new Promise((r2) => setTimeout(() => r2('hung'), 3000))]);
  assert.notEqual(r, 'hung');
});

test('runCommand returns a failure code when a timeout drains pipes after the child exited 0 (#545 review)', { skip: process.platform === 'win32' }, async () => {
  const r = await runCommand('sh', ['-c', 'sleep 2 & exit 0'], { timeoutMs: 150 });
  assert.notEqual(r.code, 0);
  assert.equal(r.killed, true);
});

// ---- issue #536: atomic lock metadata + HOME-independent toolchain root ----
import { writeOwnerAtomic, toolchainHostEnv } from './toolchain-provision.mjs';
import { readdirSync as readdir536, readFileSync as read536, writeFileSync as wfs536 } from 'node:fs';

test('writeOwnerAtomic: a partial write never leaves an owner file, and the lock is retaken', async () => {
  const d = tmp(); const lock = join(d, 'rust.lock'); mkdirSync(lock);
  const partial = (p, data, o) => { wfs536(p, String(data).slice(0, 3), o); throw Object.assign(new Error('no space'), { code: 'ENOSPC' }); };
  assert.throws(() => writeOwnerAtomic(lock, 'tok-123', { write: partial }), /no space/);
  assert.deepEqual(readdir536(lock), [], 'no partial owner or temp file left');
  rmSync(lock, { recursive: true });
  let ran = false;
  await withHostLock(lock, async () => { ran = true; assert.match(read536(join(lock, 'owner'), 'utf8'), /^\d+-[0-9a-f]{16}$/); assert.deepEqual(readdir536(lock), ['owner']); }, { timeoutMs: 1000, pollMs: 5 });
  assert.ok(ran);
  assert.equal(existsSync(lock), false);
});

test('writeOwnerAtomic: never overwrites a foreign owner token (EEXIST)', () => {
  const d = tmp(); const lock = join(d, 'l'); mkdirSync(lock);
  wfs536(join(lock, 'owner'), 'foreign');
  assert.throws(() => writeOwnerAtomic(lock, 'mine'), (e) => e.code === 'EEXIST');
  assert.equal(read536(join(lock, 'owner'), 'utf8'), 'foreign');
  assert.deepEqual(readdir536(lock), ['owner']);
});

test('toolchainHostEnv resolves RUSTUP_HOME/CARGO_HOME from the account, not HOME', () => {
  const e = toolchainHostEnv({ HOME: '/tmp/overridden', PATH: '/bin' }, '/home/real');
  assert.equal(e.RUSTUP_HOME, '/home/real/.rustup');
  assert.equal(e.CARGO_HOME, '/home/real/.cargo');
  assert.equal(e.HOME, '/tmp/overridden');
  assert.deepEqual(toolchainHostEnv({ RUSTUP_HOME: '/r', CARGO_HOME: '/c' }, '/home/real'), { RUSTUP_HOME: '/r', CARGO_HOME: '/c' });
  assert.equal(toolchainHostEnv({ RUSTUP_HOME: '/r' }, '/home/real').CARGO_HOME, '/home/real/.cargo');
  assert.deepEqual(toolchainHostEnv({ HOME: '/x' }, null), { HOME: '/x' });
  assert.deepEqual(toolchainHostEnv({ HOME: '/x' }, 'rel'), { HOME: '/x' });
});

test('provisioning and the store lookup run with the HOME-independent env', async () => {
  const seen = [];
  const run = async (cmd, args, o) => { seen.push(o?.env?.RUSTUP_HOME); return { code: 0, stdout: '/acct/.rustup\n', stderr: '' }; };
  await resolveRustupHome({ run, env: toolchainHostEnv({ HOME: '/tmp/h' }, '/acct') });
  assert.equal(seen.at(-1), '/acct/.rustup');
  const d = tmp(); writeFileSync(join(d, 'rust-toolchain'), 'stable\n');
  seen.length = 0;
  await provisionPinnedToolchains(d, { run, logger: { info() {}, warn() {} } });
  assert.ok(seen.length > 0 && seen.every((v) => v === toolchainHostEnv(process.env).RUSTUP_HOME), String(seen));
  const r = await toolchainStoreLock([{ provider: 'rust', file: 'f', label: 'rust', status: 'present' }], { env: { RUSTUP_HOME: '/pinned' }, run: async (c, a, o) => ({ code: 0, stdout: `${o.env.RUSTUP_HOME}\n` }), logger: { warn() {} }, canRead: () => true });
  assert.equal(r.lockedEnv.RUSTUP_HOME, '/pinned');
});
