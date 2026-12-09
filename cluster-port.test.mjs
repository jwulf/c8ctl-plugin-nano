import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { planClusterPorts, isPortBindable, buildNodeEnv, CLUSTER_PORT_OFFSET } from './c8ctl-plugin.js';

test('single node reserves no cluster port', () => {
  const p = planClusterPorts(8080, 1);
  assert.deepEqual(p.clusterPorts, []);
  assert.equal(p.error, null);
});

test('multi-node reserves port + 1000 per node', () => {
  const p = planClusterPorts(8080, 3);
  assert.deepEqual(p.clientPorts, [8080, 8081, 8082]);
  assert.deepEqual(p.clusterPorts, [9080, 9081, 9082]);
  assert.equal(p.error, null);
  assert.equal(CLUSTER_PORT_OFFSET, 1000);
});

test('rejects out-of-range cluster ports and collisions', () => {
  assert.match(planClusterPorts(65000, 2).error, /out of range/);
  assert.match(planClusterPorts(1000, 1001).error, /collides/);
});

test('isPortBindable detects an occupied port', async () => {
  const srv = createServer();
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const { port } = srv.address();
  assert.equal(await isPortBindable(port), false);
  await new Promise((r) => srv.close(r));
  assert.equal(await isPortBindable(port), true);
});

test('buildNodeEnv drops an inherited NANOBPMN_INTERNAL_ADDR', () => {
  const env = buildNodeEnv({ baseEnv: { NANOBPMN_INTERNAL_ADDR: '10.0.0.1:9080' }, id: 0, port: 8080, nodesEnv: 'x', partitions: 1, rf: 1, workspaceDir: '/w', consoleProfile: 'off' });
  assert.equal(env.NANOBPMN_INTERNAL_ADDR, undefined);
});
