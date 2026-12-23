import { test } from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { supervisorSecretFiles, secretFilesExposureWarning } from './supervisor-secret-files.mjs';

const home = '/state';

test('default list: secrets.env and the default host key file', () => {
  const files = supervisorSecretFiles({ stateHome: home, env: {} });
  assert.deepEqual(files, [
    { path: join(home, 'secrets.env'), kind: 'secrets-file' },
    { path: join(home, 'host-memory.key'), kind: 'host-memory-key' },
  ]);
});

test('configured paths, env key file wins, inline key adds config.json, dedup', () => {
  const files = supervisorSecretFiles({
    stateHome: home,
    env: { NANO_HOST_MEMORY_KEY_FILE: '/k/env.key' },
    config: { hostMemory: { keyFile: '/k/cfg.key', key: 'inline' } },
    configFile: '/state/config.json',
    secretsFiles: ['/s/other.env', join(home, 'secrets.env')],
  });
  assert.deepEqual(files.map((f) => f.path), [join(home, 'secrets.env'), '/s/other.env', '/k/env.key', '/state/config.json']);
  assert.equal(files.at(-1).kind, 'config');
});

test('warning: host mode warns, container sandbox does not', () => {
  const files = supervisorSecretFiles({ stateHome: home, env: {} });
  assert.match(secretFilesExposureWarning({ harness: 'nano-coder', sandbox: 'none', files }), /secrets\.env/);
  assert.equal(secretFilesExposureWarning({ harness: 'nano-coder', sandbox: 'docker', files }), null);
});
