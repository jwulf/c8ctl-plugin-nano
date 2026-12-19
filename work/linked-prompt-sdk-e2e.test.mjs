// Issue #679: the linked prompt resolves through the REAL host SDK's typed
// getResourceContentBinary (c8ctl's bundled @camunda8/orchestration-cluster-api)
// against an HTTP endpoint speaking the engine's /v2/resources/{key}/content/binary.
// Skipped when no c8ctl install with the SDK can be found on this machine.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { resolveLinkedPrompt } from './linked-prompt.mjs';

function loadHostSdk() {
  const roots = [];
  if (process.env.C8CTL_SDK_ROOT) roots.push(process.env.C8CTL_SDK_ROOT);
  try { roots.push(path.join(execFileSync('npm', ['root', '-g'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim(), '@camunda8', 'cli')); } catch { /* no npm */ }
  for (const root of roots) {
    try { return createRequire(path.join(root, 'package.json'))('@camunda8/orchestration-cluster-api'); } catch { /* next */ }
  }
  return null;
}

const sdk = loadHostSdk();

test('real host SDK: linked prompt resolves via typed getResourceContentBinary', { skip: !sdk && 'host c8ctl SDK not installed' }, async (t) => {
  const seen = [];
  const srv = http.createServer((req, res) => {
    seen.push(`${req.method} ${req.url}`);
    res.writeHead(200, { 'content-type': 'application/octet-stream' });
    res.end('# héllo prompt');
  });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  t.after(() => srv.close());
  const client = sdk.createCamundaClient({ config: { CAMUNDA_REST_ADDRESS: `http://127.0.0.1:${srv.address().port}`, CAMUNDA_AUTH_STRATEGY: 'NONE' } });
  assert.equal(typeof client.getResourceContentBinary, 'function');
  const headers = { linkedResources: JSON.stringify([{ resourceKey: '42', resourceType: 'GenericScript', linkName: 'prompt' }]) };
  const r = await resolveLinkedPrompt(headers, { client, fetchImpl: async () => { throw new Error('raw fetch must not run'); } });
  assert.equal(r.basePrompt, '# héllo prompt');
  assert.deepEqual(seen, ['GET /v2/resources/42/content/binary']);
});
