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

import { SUPERVISOR_SECRET_FILES_ENV, encodeSecretFiles, mergeSecretFiles, takeInheritedSecretFiles } from './supervisor-secret-files.mjs';

test('daemon key-file override survives the env strip via the worker-only channel, then is removed', () => {
  const daemonFiles = supervisorSecretFiles({ stateHome: home, env: { NANO_HOST_MEMORY_KEY_FILE: '/custom/hm.key' } });
  const workerEnv = { [SUPERVISOR_SECRET_FILES_ENV]: encodeSecretFiles(daemonFiles) };
  const inherited = takeInheritedSecretFiles(workerEnv);
  assert.equal(SUPERVISOR_SECRET_FILES_ENV in workerEnv, false);
  const merged = mergeSecretFiles(inherited, supervisorSecretFiles({ stateHome: home, env: {} }));
  assert.ok(merged.some((f) => f.path === '/custom/hm.key' && f.kind === 'host-memory-key'));
  assert.equal(new Set(merged.map((f) => f.path)).size, merged.length);
});

test('takeInheritedSecretFiles: malformed or absent input yields [] and is still removed', () => {
  for (const raw of [undefined, '', 'not json', '{}', '[1,{"path":""},{"kind":"x"}]']) {
    const env = raw === undefined ? {} : { [SUPERVISOR_SECRET_FILES_ENV]: raw };
    assert.deepEqual(takeInheritedSecretFiles(env), []);
    assert.equal(SUPERVISOR_SECRET_FILES_ENV in env, false);
  }
});
