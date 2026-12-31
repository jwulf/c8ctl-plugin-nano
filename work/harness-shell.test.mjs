import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ensurePtyHelperExecutable } from './harness-shell.mjs';

const mode = (f) => statSync(f).mode & 0o777;

test('ensurePtyHelperExecutable sets the execute bit on the macOS spawn-helper node-pty will use (#637)', { skip: process.platform === 'win32' }, (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'pty-helper-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const add = (sub, helper = true) => {
    mkdirSync(join(dir, sub), { recursive: true });
    writeFileSync(join(dir, sub, 'pty.node'), '');
    if (helper) writeFileSync(join(dir, sub, 'spawn-helper'), '', { mode: 0o644 });
    return join(dir, sub, 'spawn-helper');
  };
  const mac = { platform: 'darwin', arch: 'arm64' };
  assert.equal(ensurePtyHelperExecutable(dir, mac), true, 'an unknown layout is left to node-pty');

  const prebuilt = add('prebuilds/darwin-arm64');
  assert.equal(ensurePtyHelperExecutable(dir, { platform: 'linux', arch: 'x64' }), true);
  assert.equal(mode(prebuilt), 0o644, 'only macOS uses the helper');
  assert.equal(ensurePtyHelperExecutable(dir, mac), true);
  assert.equal(mode(prebuilt), 0o755);

  const built = add('build/Release'); // a local build wins over the prebuild
  assert.equal(ensurePtyHelperExecutable(dir, mac), true);
  assert.equal(mode(built), 0o755);

  rmSync(built);
  assert.equal(ensurePtyHelperExecutable(dir, mac), false, 'no usable helper: the caller falls back to a pipe');
});
