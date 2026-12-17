import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, symlinkSync, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseProvisionManifest, readProvisionManifest, provisionManifestTools, installCargoTool, toolOnPath, CARGO_TOOLS } from './provision-manifest.mjs';
import { toolchainEnv, withToolchainNote } from './toolchain-provision.mjs';

const tmp = () => mkdtempSync(join(tmpdir(), 'pm-'));
const quiet = { info() {}, warn() {} };
const MANIFEST = '# extra tools\n[rust]\ntoolchains = [\n  { channel = "nightly-2026-06-26", components = ["rustfmt"] }, # fmt\n]\ncargo-tools = ["cargo-nextest"]\n\n[future]\nx = "y"\n';
const ws = (text) => { const d = tmp(); mkdirSync(join(d, '.nano')); writeFileSync(join(d, '.nano', 'provision.toml'), text); return d; };

test('parses toolchains and cargo tools; ignores unknown sections', () => {
  assert.deepEqual(parseProvisionManifest(MANIFEST), {
    toolchains: [{ channel: 'nightly-2026-06-26', components: ['rustfmt'], targets: [] }],
    cargoTools: ['cargo-nextest'],
  });
  assert.deepEqual(parseProvisionManifest(''), { toolchains: [], cargoTools: [] });
});

test('validation: channel, components, allowlist, malformed input', () => {
  assert.match(parseProvisionManifest('[rust]\ntoolchains = [{ channel = "--force" }]\n').error, /invalid toolchain channel/);
  assert.match(parseProvisionManifest('[rust]\ntoolchains = [{ channel = "nightly", components = ["-x"] }]\n').error, /invalid components/);
  assert.match(parseProvisionManifest('[rust]\ncargo-tools = ["cargo-evil"]\n').error, /not allowlisted/);
  assert.match(parseProvisionManifest('[rust]\ncargo-tools = ["__proto__"]\n').error, /not allowlisted/);
  assert.match(parseProvisionManifest('[rust]\ncargo-tools = "cargo-nextest"\n').error, /array of strings/);
  assert.match(parseProvisionManifest('[rust]\ntoolchains = [{ channel = "nightly"\n').error, /malformed/);
  assert.match(parseProvisionManifest('[[rust.toolchains]]\nchannel = "nightly"\n').error, /arrays of tables/);
});

test('readProvisionManifest: absent → null, symlinked .nano refused', () => {
  assert.equal(readProvisionManifest(tmp()), null);
  const d = tmp(); const target = ws(MANIFEST); symlinkSync(join(target, '.nano'), join(d, '.nano'));
  assert.match(readProvisionManifest(d).error, /not a directory/);
});

function fakeRustup({ have = [] } = {}) {
  const calls = []; const installed = new Set(have);
  const run = async (cmd, args) => {
    calls.push([cmd, ...args]);
    if (args[0] === 'show') return { code: 0, stdout: 'Default host: x86_64-unknown-linux-gnu\n' };
    if (args[0] === 'toolchain' && args[1] === 'list') return { code: 0, stdout: [...installed].map((c) => `${c}-x86_64-unknown-linux-gnu\n`).join('') };
    if (args[0] === 'component') return { code: 0, stdout: 'rustfmt-x86_64-unknown-linux-gnu\n' };
    if (args[0] === 'toolchain' && args[1] === 'install') { installed.add(args[2]); return { code: 0, stdout: '', stderr: '' }; }
    return { code: 1, stdout: '', stderr: 'unexpected' };
  };
  return { run, calls };
}

test('installs a missing toolchain and cargo tool under the host locks', async () => {
  const d = ws(MANIFEST); const { run, calls } = fakeRustup();
  const locks = []; const installs = [];
  const r = await provisionManifestTools(d, { run, lockDir: '/L', lock: async (p, fn) => { locks.push(p); return fn(); }, logger: quiet, onPath: () => false, installTool: async (n) => { installs.push(n); return { code: 0 }; } });
  assert.deepEqual(r.map((x) => [x.provider, x.status]), [['rust-extra', 'installed'], ['cargo-tool', 'installed']]);
  assert.deepEqual(locks, ['/L/rust.lock', '/L/cargo-tools.lock']);
  assert.deepEqual(installs, ['cargo-nextest']);
  assert.deepEqual(calls.find((c) => c[2] === 'install'), ['rustup', 'toolchain', 'install', 'nightly-2026-06-26', '--profile', 'minimal', '--no-self-update', '--component', 'rustfmt']);
});

test('skips what is already installed / on PATH (no lock taken)', async () => {
  const d = ws(MANIFEST); const { run, calls } = fakeRustup({ have: ['nightly-2026-06-26'] });
  let locked = 0;
  const r = await provisionManifestTools(d, { run, lockDir: '/L', lock: async (_p, fn) => { locked++; return fn(); }, logger: quiet, onPath: () => true, installTool: async () => { throw new Error('no'); } });
  assert.deepEqual(r.map((x) => x.status), ['present', 'present']);
  assert.equal(locked, 0);
  assert.ok(!calls.some((c) => c[2] === 'install'));
});

test('failure and invalid manifests become the prompt note + env, never throw', async () => {
  const d = ws('[rust]\ncargo-tools = ["cargo-nextest"]\n');
  const r = await provisionManifestTools(d, { run: fakeRustup().run, logger: quiet, onPath: () => false, installTool: async () => ({ code: 1, stderr: 'boom' }) });
  assert.equal(r[0].status, 'failed'); assert.match(r[0].error, /boom/);
  assert.match(toolchainEnv(r).NANO_TOOLCHAIN_UNAVAILABLE, /cargo tool cargo-nextest: boom/);
  assert.match(withToolchainNote({ task: { prompt: 'x' } }, r).task.prompt, /Pinned toolchain unavailable/);
  const bad = await provisionManifestTools(ws('[rust]\ncargo-tools = ["rm"]\n'), { logger: quiet });
  assert.equal(bad[0].status, 'invalid');
  assert.deepEqual(await provisionManifestTools(tmp(), { logger: quiet }), []);
});

test('installCargoTool: prebuilt via curl+tar into cargo bin, cargo install --locked fallback', async () => {
  const home = tmp(); const env = { CARGO_HOME: home };
  const calls = [];
  const ok = await installCargoTool('cargo-nextest', async (c, a) => { calls.push([c, ...a]); return { code: 0 }; }, { env, platform: 'linux', arch: 'x64' });
  assert.equal(ok.via, 'prebuilt');
  assert.ok(calls[0].includes('https://get.nexte.st/latest/linux'));
  assert.deepEqual(calls[1].slice(0, 2), ['tar', 'xzf']); assert.equal(calls[1].at(-1), join(home, 'bin'));
  const calls2 = [];
  const fb = await installCargoTool('cargo-nextest', async (c, a) => { calls2.push([c, ...a]); return c === 'cargo' ? { code: 0 } : { code: 22, stderr: '404' }; }, { env, platform: 'linux', arch: 'x64' });
  assert.equal(fb.via, 'cargo-install');
  assert.deepEqual(calls2.at(-1), ['cargo', 'install', '--locked', 'cargo-nextest']);
  const none = await installCargoTool('cargo-nextest', async () => ({ code: 1, stderr: 'no cargo' }), { env, platform: 'freebsd', arch: 'x64' });
  assert.match(none.stderr, /cargo install --locked cargo-nextest failed/);
  assert.equal(CARGO_TOOLS['cargo-nextest'].prebuilt('linux', 'arm64'), 'https://get.nexte.st/latest/linux-arm');
});

test('toolOnPath finds executables on PATH or in the cargo bin dir', { skip: process.platform === 'win32' }, () => {
  const d = tmp(); writeFileSync(join(d, 'cargo-nextest'), ''); chmodSync(join(d, 'cargo-nextest'), 0o755);
  assert.ok(toolOnPath('cargo-nextest', { PATH: d, CARGO_HOME: tmp() }));
  const h = tmp(); mkdirSync(join(h, 'bin')); writeFileSync(join(h, 'bin', 'cargo-nextest'), ''); chmodSync(join(h, 'bin', 'cargo-nextest'), 0o755);
  assert.ok(toolOnPath('cargo-nextest', { PATH: '', CARGO_HOME: h }));
  assert.ok(!toolOnPath('cargo-nextest', { PATH: tmp(), CARGO_HOME: tmp() }));
});
