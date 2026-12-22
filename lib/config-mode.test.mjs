import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, statSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

test('writeConfig keeps config.json owner-only even under umask 022 and over a 0644 file', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'cfgmode-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = dir;
  const old = process.umask(0o022);
  try {
    const { writeConfig, getConfigFile } = await import('./config.mjs');
    writeFileSync(getConfigFile(), '{}', { mode: 0o644 });
    writeConfig({ hostMemory: { key: 'k' } });
    assert.equal(statSync(getConfigFile()).mode & 0o777, 0o600);
  } finally {
    process.umask(old);
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(dir, { recursive: true, force: true });
  }
});
