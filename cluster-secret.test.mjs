// #394: nanobpmn >= 0.16.0 needs NANOBPMN_CLUSTER_SECRET on every node of a
// multi-node cluster. The launcher generates and persists one (0600) unless exported.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, statSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { resolveClusterSecret, buildNodeEnv, CLUSTER_SECRET_ENV } from './c8ctl-plugin.js';

const tmpFile = () => join(mkdtempSync(join(tmpdir(), 'nano-secret-')), 'state', 'cluster-secret');

test('multi-node start passes the same generated secret to all nodes', () => {
  const file = tmpFile();
  const { secret, source } = resolveClusterSecret({ nodeCount: 3, env: {}, file });
  assert.equal(source, 'generated');
  assert.match(secret, /^[0-9a-f]{64}$/);
  if (process.platform !== 'win32') assert.equal(statSync(file).mode & 0o777, 0o600);
  const envs = [0, 1, 2].map((id) => buildNodeEnv({
    baseEnv: {}, id, port: 8080 + id, nodesEnv: 'a,b,c', partitions: 3, rf: 1,
    workspaceDir: '/ws', consoleProfile: 'studio', clusterSecret: secret,
  }));
  for (const env of envs) assert.equal(env[CLUSTER_SECRET_ENV], secret);
  assert.deepEqual(envs.map((e) => e.NANOBPMN_NODE_ID), ['0', '1', '2']);
});

test('persisted secret is reused across starts', () => {
  const file = tmpFile();
  const first = resolveClusterSecret({ nodeCount: 2, env: {}, file });
  const second = resolveClusterSecret({ nodeCount: 2, env: {}, file });
  assert.equal(second.source, 'persisted');
  assert.equal(second.secret, first.secret);
  assert.equal(readFileSync(file, 'utf-8').trim(), first.secret);
});

test('a user-exported secret wins and is not persisted', () => {
  const file = tmpFile();
  const r = resolveClusterSecret({ nodeCount: 3, env: { [CLUSTER_SECRET_ENV]: 'mine' }, file });
  assert.deepEqual(r, { secret: 'mine', source: 'env' });
  assert.throws(() => statSync(file));
});

test('single-node start does not generate a secret', () => {
  const file = tmpFile();
  assert.deepEqual(resolveClusterSecret({ nodeCount: 1, env: {}, file }), { secret: null, source: 'none' });
  const env = buildNodeEnv({ baseEnv: {}, id: 0, port: 8080, nodesEnv: 'a', partitions: 1, rf: 1, workspaceDir: '/ws', consoleProfile: 'studio' });
  assert.equal(env[CLUSTER_SECRET_ENV], undefined);
});
