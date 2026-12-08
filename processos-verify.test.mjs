// ProcessOS download integrity (nanobpm/nano-bpm#2398): the auto-download must
// verify the binary against the SHA256SUMS published next to it and fail closed,
// and run `gh attestation verify` when gh is available.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, existsSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import {
  processosReleaseBase,
  parseSha256Sums,
  verifyProcessosChecksum,
  verifyProcessosAttestation,
  downloadProcessosBinary,
} from './c8ctl-plugin.js';

const prevC8ctl = globalThis.c8ctl;
globalThis.c8ctl = { getLogger: () => ({ info() {}, warn() {}, error() {}, debug() {} }) };
process.on('exit', () => {
  if (prevC8ctl === undefined) delete globalThis.c8ctl;
  else globalThis.c8ctl = prevC8ctl;
});

const BIN = Buffer.from('fake processos binary');
const SHA = createHash('sha256').update(BIN).digest('hex');
const BASE = 'https://example.test/processos/latest';
const ASSET = 'processos-linux-x64';

function fakeFetch(routes) {
  const calls = [];
  const fn = async (url) => {
    calls.push(url);
    const body = routes[url];
    if (body === undefined) return { ok: false, status: 404, statusText: 'Not Found' };
    return {
      ok: true,
      status: 200,
      arrayBuffer: async () => Buffer.from(body),
      text: async () => String(body),
    };
  };
  fn.calls = calls;
  return fn;
}

function tmpDest() {
  const dir = mkdtempSync(join(tmpdir(), 'pos-verify-'));
  return { dir, dest: join(dir, 'bin', 'processos') };
}

test('parseSha256Sums handles text and binary mode lines', () => {
  const m = parseSha256Sums(`${SHA}  ${ASSET}\n${'A'.repeat(64)} *other.exe\n\n# junk\nnot a line\n`);
  assert.equal(m.get(ASSET), SHA);
  assert.equal(m.get('other.exe'), 'a'.repeat(64));
  assert.equal(m.size, 2);
});

test('verifyProcessosChecksum: match passes, mismatch and missing entry fail closed', () => {
  assert.equal(verifyProcessosChecksum(BIN, ASSET, `${SHA}  ${ASSET}\n`), SHA);
  assert.throws(() => verifyProcessosChecksum(BIN, ASSET, `${'0'.repeat(64)}  ${ASSET}\n`), /mismatch/);
  assert.throws(() => verifyProcessosChecksum(BIN, ASSET, `${SHA}  processos-darwin-arm64\n`), /no entry/);
});

test('downloadProcessosBinary installs only a verified binary', async () => {
  const { dir, dest } = tmpDest();
  try {
    const f = fakeFetch({ [`${BASE}/${ASSET}`]: BIN, [`${BASE}/SHA256SUMS`]: `${SHA}  ${ASSET}\n` });
    await downloadProcessosBinary(`${BASE}/${ASSET}`, dest, { fetchImpl: f, attest: () => 'skipped' });
    assert.deepEqual(readFileSync(dest), BIN);
    assert.ok(f.calls.includes(`${BASE}/SHA256SUMS`));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

for (const [name, sums] of [
  ['mismatch', `${'1'.repeat(64)}  ${ASSET}\n`],
  ['missing entry', `${SHA}  something-else\n`],
  ['missing SHA256SUMS', undefined],
]) {
  test(`downloadProcessosBinary refuses to install on ${name}`, async () => {
    const { dir, dest } = tmpDest();
    try {
      const routes = { [`${BASE}/${ASSET}`]: BIN };
      if (sums !== undefined) routes[`${BASE}/SHA256SUMS`] = sums;
      await assert.rejects(
        downloadProcessosBinary(`${BASE}/${ASSET}`, dest, { fetchImpl: fakeFetch(routes), attest: () => 'skipped' }),
        /refused/,
      );
      assert.equal(existsSync(dest), false);
      assert.equal(existsSync(`${dest}.download`), false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
}

test('downloadProcessosBinary refuses when the attestation check fails', async () => {
  const { dir, dest } = tmpDest();
  try {
    const f = fakeFetch({ [`${BASE}/${ASSET}`]: BIN, [`${BASE}/SHA256SUMS`]: `${SHA}  ${ASSET}\n` });
    await assert.rejects(
      downloadProcessosBinary(`${BASE}/${ASSET}`, dest, {
        fetchImpl: f,
        attest: () => { throw new Error('ProcessOS download refused: attestation'); },
      }),
      /attestation/,
    );
    assert.equal(existsSync(dest), false);
    assert.equal(existsSync(`${dest}.download`), false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('verifyProcessosAttestation: skips without gh, verifies with gh, fails closed on failure', () => {
  const noGh = () => ({ error: new Error('ENOENT'), status: null });
  assert.equal(verifyProcessosAttestation('/f', { run: noGh, env: {} }), 'skipped');

  const calls = [];
  const okGh = (cmd, args) => { calls.push([cmd, ...args]); return { status: 0, stdout: '' }; };
  assert.equal(verifyProcessosAttestation('/f', { run: okGh, env: {} }), 'verified');
  assert.deepEqual(calls[1], ['gh', 'attestation', 'verify', '/f', '--repo', 'nanobpm/nano-bpm']);

  const badGh = (cmd, args) => (args[0] === '--version' ? { status: 0 } : { status: 1, stderr: 'no attestations' });
  assert.throws(() => verifyProcessosAttestation('/f', { run: badGh, env: {} }), /no attestations/);
  assert.equal(verifyProcessosAttestation('/f', { run: badGh, env: { PROCESSOS_SKIP_ATTESTATION: '1' } }), 'skipped');
});

test('processosReleaseBase pins latest/ to the immutable tag dir from version.json', () => {
  const latest = 'https://b.example/processos/latest/';
  assert.equal(processosReleaseBase(latest, { tag: 'v0.18.0' }), 'https://b.example/processos/v0.18.0');
  assert.equal(processosReleaseBase('https://b.example/processos/latest/processos-linux-x64', { tag: 'v1.2.3' }), 'https://b.example/processos/v1.2.3');
  // no / unsafe tag -> unchanged base (still fail-closed verification)
  assert.equal(processosReleaseBase(latest, null), 'https://b.example/processos/latest');
  assert.equal(processosReleaseBase(latest, { tag: '../evil' }), 'https://b.example/processos/latest');
  assert.equal(processosReleaseBase(latest, { tag: 'v1/../x' }), 'https://b.example/processos/latest');
  assert.equal(processosReleaseBase(latest, { tag: 'v1..2' }), 'https://b.example/processos/latest');
  // a non-latest (already pinned) base is never rewritten
  assert.equal(processosReleaseBase('https://b.example/processos/v0.17.0/', { tag: 'v0.18.0' }), 'https://b.example/processos/v0.17.0');
});
