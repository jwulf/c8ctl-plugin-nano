// Issue #396: an inherited credential.interactive=never must not block the token-backed askpass.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { credArgs } from './work/git-exec.mjs';

test('credArgs overrides inherited credential.interactive=never so askpass runs', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cred-int-'));
  const askpass = path.join(dir, 'askpass.sh');
  fs.writeFileSync(askpass, '#!/bin/sh\necho s3cret\n', { mode: 0o755 });
  const env = {
    ...process.env, GIT_ASKPASS: askpass, GIT_TERMINAL_PROMPT: '0',
    GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'credential.interactive', GIT_CONFIG_VALUE_0: 'never',
    GIT_CONFIG_NOSYSTEM: '1', HOME: dir,
  };
  const input = 'protocol=https\nhost=example.invalid\nusername=x-access-token\n\n';
  const fill = (args) => spawnSync('git', [...args, 'credential', 'fill'], { env, input, encoding: 'utf8', cwd: dir });
  // No negative control: older git ignores credential.interactive and always runs askpass.
  assert.ok(credArgs().join(' ').includes('credential.interactive='), 'credArgs supplies the override');
  const r = fill(credArgs());
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /password=s3cret/);
  fs.rmSync(dir, { recursive: true, force: true });
});

test('credArgs keeps the helper reset and skips overrides for a scoped broker push', () => {
  assert.deepEqual(credArgs().slice(0, 2), ['-c', 'credential.helper=']);
  assert.deepEqual(credArgs({ NANO_CRED_SCOPE: '1' }), []);
});
