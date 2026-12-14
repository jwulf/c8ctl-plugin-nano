import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  parseRustToolchain, validRustChannel, provisionPinnedToolchains, withHostLock,
  toolchainFailureNote, withToolchainNote, toolchainEnv, toolchainProvisionEnabled,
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
