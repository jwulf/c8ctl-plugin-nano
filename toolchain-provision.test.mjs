import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, existsSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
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

function fakeRustup({ installed = false, installCode = 0 } = {}) {
  const calls = [];
  let have = installed;
  const run = async (cmd, args) => {
    calls.push([cmd, ...args]);
    if (args[0] === 'toolchain' && args[1] === 'list') return { code: 0, stdout: have ? '1.100.1-x86_64-unknown-linux-gnu\n' : 'stable-x86_64-unknown-linux-gnu (default)\n', stderr: '' };
    if (args[0] === 'component') return { code: 0, stdout: 'clippy-x86_64\nrustfmt-x86_64\nrustc-x86_64\n', stderr: '' };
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
