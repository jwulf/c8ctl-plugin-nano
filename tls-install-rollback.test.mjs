import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, readdirSync, renameSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { installStagedTlsFiles, installStagedTlsDir } from './lib/process.mjs';

function setup() {
  const root = mkdtempSync(join(tmpdir(), 'tls-rb-'));
  const staging = join(root, 'staging'); const out = join(root, 'out');
  mkdirSync(staging); mkdirSync(out);
  writeFileSync(join(staging, 'worker-key.pem'), 'NEWKEY');
  writeFileSync(join(staging, 'worker.pem'), 'NEWCERT');
  return { root, staging, out };
}

test('a destination directory is refused before any file is replaced', () => {
  const { root, staging, out } = setup();
  writeFileSync(join(out, 'worker-key.pem'), 'OLDKEY');
  mkdirSync(join(out, 'worker.pem'));
  assert.throws(() => installStagedTlsFiles(staging, out), /not a regular file/);
  assert.equal(readFileSync(join(out, 'worker-key.pem'), 'utf-8'), 'OLDKEY');
  rmSync(root, { recursive: true, force: true });
});

test('a later rename failure restores earlier replacements', () => {
  const { root, staging, out } = setup();
  writeFileSync(join(out, 'worker-key.pem'), 'OLDKEY');
  writeFileSync(join(out, 'worker.pem'), 'OLDCERT');
  let n = 0;
  const rename = (a, b) => { if (a.startsWith(staging) && ++n === 2) throw new Error('boom'); renameSync(a, b); };
  assert.throws(() => installStagedTlsFiles(staging, out, { rename }), /boom/);
  assert.equal(readFileSync(join(out, 'worker-key.pem'), 'utf-8'), 'OLDKEY');
  assert.equal(readFileSync(join(out, 'worker.pem'), 'utf-8'), 'OLDCERT');
  assert.deepEqual(readdirSync(out).sort(), ['worker-key.pem', 'worker.pem']);
  rmSync(root, { recursive: true, force: true });
});

test('a successful install replaces files and leaves no backups', () => {
  const { root, staging, out } = setup();
  writeFileSync(join(out, 'worker-key.pem'), 'OLDKEY');
  installStagedTlsFiles(staging, out);
  assert.equal(readFileSync(join(out, 'worker-key.pem'), 'utf-8'), 'NEWKEY');
  assert.deepEqual(readdirSync(out).sort(), ['worker-key.pem', 'worker.pem']);
  rmSync(root, { recursive: true, force: true });
});

test('a failed directory swap restores the old directory', () => {
  const { root, staging, out } = setup();
  writeFileSync(join(out, 'old.pem'), 'OLD');
  const rename = (a, b) => { if (a === staging) throw new Error('boom'); renameSync(a, b); };
  assert.throws(() => installStagedTlsDir(staging, out, { rename }), /boom/);
  assert.equal(readFileSync(join(out, 'old.pem'), 'utf-8'), 'OLD');
  rmSync(root, { recursive: true, force: true });
});

test('file backups never touch predictable sibling paths owned by others', () => {
  const { root, staging, out } = setup();
  writeFileSync(join(out, 'worker.pem'), 'OLDCERT');
  const foreign = join(out, `worker.pem.bak-${process.pid}`);
  writeFileSync(foreign, 'FOREIGN');
  installStagedTlsFiles(staging, out);
  assert.equal(readFileSync(foreign, 'utf-8'), 'FOREIGN');
  assert.equal(readFileSync(join(out, 'worker.pem'), 'utf-8'), 'NEWCERT');
  assert.deepEqual(readdirSync(out).sort(), [`worker.pem.bak-${process.pid}`, 'worker-key.pem', 'worker.pem'].sort());
  rmSync(root, { recursive: true, force: true });
});

test('directory backup never deletes a predictable sibling owned by others', () => {
  const { root, staging, out } = setup();
  const foreign = `${out}.bak-${process.pid}`;
  mkdirSync(foreign); writeFileSync(join(foreign, 'x.pem'), 'FOREIGN');
  installStagedTlsDir(staging, out);
  assert.equal(readFileSync(join(foreign, 'x.pem'), 'utf-8'), 'FOREIGN');
  assert.equal(readFileSync(join(out, 'worker.pem'), 'utf-8'), 'NEWCERT');
  assert.deepEqual(readdirSync(root).sort(), ['out', `out.bak-${process.pid}`].sort());
  rmSync(root, { recursive: true, force: true });
});
