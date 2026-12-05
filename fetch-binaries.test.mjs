// Guard (nanobpm/nano-bpm#2288): the release only packs binaries it verified.
// scripts/fetch-binaries.sh downloads the immutable release named by
// nanobpmn-binary.json and fails closed on a SHA256SUMS mismatch, an unlisted
// file, or a failed build-provenance check. A fake `gh` on PATH stands in for
// GitHub so the test is hermetic.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, mkdtempSync, mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const SCRIPT = join(dirname(fileURLToPath(import.meta.url)), 'scripts', 'fetch-binaries.sh');
const sha = (s) => createHash('sha256').update(s).digest('hex');

/** Run the script against a fake release; returns { status, out, log }. */
function run({ marker, assets, sums, attestFails = [] }) {
  const dir = mkdtempSync(join(tmpdir(), 'fetch-binaries-'));
  const rel = join(dir, 'release');
  mkdirSync(rel);
  for (const [name, body] of Object.entries(assets)) writeFileSync(join(rel, name), body);
  if (sums !== undefined) writeFileSync(join(rel, 'SHA256SUMS'), sums);
  const bin = join(dir, 'bin');
  mkdirSync(bin);
  const log = join(dir, 'gh.log');
  // Fake gh: `release download <tag> ... --dir <d>` copies the fake release;
  // `attestation verify <file>` fails for names listed in ATTEST_FAIL.
  writeFileSync(
    join(bin, 'gh'),
    `#!/usr/bin/env bash
echo "$*" >> "${log}"
if [ "$1 $2" = "release download" ]; then
  while [ $# -gt 0 ]; do [ "$1" = --dir ] && d="$2"; shift; done
  cp "${rel}"/* "$d"/
elif [ "$1 $2" = "attestation verify" ]; then
  for n in $ATTEST_FAIL; do [ "$(basename "$3")" = "$n" ] && exit 1; done
  exit 0
fi
`,
  );
  chmodSync(join(bin, 'gh'), 0o755);
  const markerFile = join(dir, 'nanobpmn-binary.json');
  writeFileSync(markerFile, JSON.stringify(marker));
  const out = join(dir, 'out');
  const r = spawnSync('bash', [SCRIPT, 'o/r', markerFile, out], {
    encoding: 'utf8',
    env: {
      ...process.env,
      PATH: `${bin}:${process.env.PATH}`,
      ATTEST_FAIL: attestFails.join(' '),
      HOST_BINARY: 'nanobpm-gateway-rest-server-linux-x64',
    },
  });
  let calls = '';
  try {
    calls = spawnSync('cat', [log], { encoding: 'utf8' }).stdout;
  } catch {}
  return { status: r.status, stderr: r.stderr, out, calls };
}

/** A fake server binary that reports `version` like the real one does. */
const fakeServer = (version) => `#!/bin/sh\necho "nanobpm-gateway-rest-server ${version}"\n`;
const sumsFor = (a) =>
  Object.entries(a)
    .map(([n, b]) => `${sha(b)}  ${n}\n`)
    .join('');
const assets = { 'nanobpm-gateway-rest-server-linux-x64': fakeServer('1.0.0'), 'nanobpm-gateway-rest-server-darwin-arm64': 'B' };
const goodSums = sumsFor(assets);
const marker = { version: '1.0.0', commit: 'abc1234', release: 'nanobpmn-v1.0.0' };

// The script needs bash and jq, plus sha256sum or shasum (stock Windows has no bash).
const hasTools = ['bash', 'jq'].every((t) => spawnSync(t, ['--version']).status === 0) &&
  (spawnSync('sha256sum', ['--version']).status === 0 || spawnSync('shasum', ['--version']).status === 0);
const opts = { skip: !hasTools && 'needs bash, jq and sha256sum/shasum' };

test('a release that matches SHA256SUMS, attests and reports the marker version is accepted', opts, () => {
  const r = run({ marker, assets, sums: goodSums });
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.calls, /release download nanobpmn-v1\.0\.0 /);
  assert.equal((r.calls.match(/attestation verify/g) || []).length, 2);
  assert.deepEqual(readdirSync(r.out).sort(), ['SHA256SUMS', ...Object.keys(assets)].sort());
});

test('provenance is pinned to the upstream publishing workflow and the release tag', opts, () => {
  const r = run({ marker, assets, sums: goodSums });
  assert.equal(r.status, 0, r.stderr);
  for (const line of r.calls.split('\n').filter((l) => l.startsWith('attestation verify'))) {
    assert.match(line, /--repo nanobpm\/nano-bpm /);
    assert.match(line, /--signer-workflow nanobpm\/nano-bpm\/\.github\/workflows\/publish-c8ctl-binaries\.yml /);
    assert.match(line, /--source-ref refs\/tags\/v1\.0\.0$/);
  }
});

// nanobpm/nano-bpm#2535: 1.85.0 shipped a 0.15.0 server under a 0.16.0 marker.
test('a binary that reports a different version than the marker is rejected', opts, () => {
  const stale = { ...assets, 'nanobpm-gateway-rest-server-linux-x64': fakeServer('0.15.0') };
  const r = run({ marker, assets: stale, sums: sumsFor(stale) });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /reports 'nanobpm-gateway-rest-server 0\.15\.0', but the marker says 1\.0\.0/);
});

test('a release without a runnable binary for the runner is rejected', opts, () => {
  const only = { 'nanobpm-gateway-rest-server-darwin-arm64': 'B' };
  assert.notEqual(run({ marker, assets: only, sums: sumsFor(only) }).status, 0);
});

test('a replaced binary (checksum mismatch) is rejected', opts, () => {
  const r = run({ marker, assets: { ...assets, 'nanobpm-gateway-rest-server-darwin-arm64': 'EVIL' }, sums: goodSums });
  assert.notEqual(r.status, 0);
});

test('a release without SHA256SUMS is rejected', opts, () => {
  assert.notEqual(run({ marker, assets }).status, 0);
});

test('a file not listed in SHA256SUMS is rejected', opts, () => {
  const r = run({ marker, assets: { ...assets, extra: 'X' }, sums: goodSums });
  assert.notEqual(r.status, 0);
});

test('a binary whose build provenance does not verify is rejected', opts, () => {
  const r = run({ marker, assets, sums: goodSums, attestFails: ['nanobpm-gateway-rest-server-darwin-arm64'] });
  assert.notEqual(r.status, 0);
});

test('a marker without a release is rejected: no unverified fallback', opts, () => {
  const r = run({ marker: { version: '0.15.0', commit: '2b0c541' }, assets, sums: goodSums });
  assert.notEqual(r.status, 0);
  assert.doesNotMatch(r.calls, /release download binaries /);
});
