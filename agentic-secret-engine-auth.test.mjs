// Issue #466: the agentic channel secret is never used as engine REST auth, even
// when agenticUrl is same-origin with the engine; the profile's auth is sent.
import { beforeEach, test } from 'node:test';
import { clearDefinitionSearchCache } from './work/auto-job-types.mjs';

// Issue #642: the definition search is cached per engine URL; isolate each test.
beforeEach(() => clearDefinitionSearchCache());
import assert from 'node:assert/strict';
import { resolveAutoRestConfig } from './work/engine-fetch.mjs';
import { defaultC8RestReader } from './work/auto-job-types.mjs';

const ENGINE = 'https://engine.example.com';

function camundaWith(headers) {
  return {
    getConfig: () => ({ restAddress: ENGINE }),
    getAuthHeaders: async () => headers,
  };
}

async function captureAuth(camunda, env) {
  const restConfig = resolveAutoRestConfig(camunda, env);
  const seen = [];
  const fetchImpl = async (input, init = {}) => {
    const h = new Headers(init.headers || {});
    seen.push({ url: String(input), authorization: h.get('authorization') });
    return new Response(JSON.stringify({ items: [], page: { totalItems: 0 } }), { status: 200, headers: { 'content-type': 'application/json' } });
  };
  const reader = await defaultC8RestReader(restConfig, { camunda, fetchImpl, xmlCacheRoot: null });
  await reader.searchProcessDefinitionKeys();
  assert.ok(seen.length > 0, 'the engine read was issued');
  return seen;
}

const sameOriginAgentic = {
  NANO_REST_URL: ENGINE,
  NANO_AGENTIC_URL: `${ENGINE}/console/app-view/Workforce`,
  NANO_AGENTIC_SECRET: 'app-channel-secret',
};

test('--auto engine read carries the profile Basic auth, not the same-origin agentic secret', async () => {
  const seen = await captureAuth(camundaWith({ Authorization: 'Basic dXNlcjpwYXNz' }), { ...sameOriginAgentic });
  for (const s of seen) assert.equal(s.authorization, 'Basic dXNlcjpwYXNz');
});

test('--auto engine read carries the profile OAuth bearer, not the same-origin agentic secret', async () => {
  const seen = await captureAuth(camundaWith({ Authorization: 'Bearer oauth-access-token' }), { ...sameOriginAgentic });
  for (const s of seen) assert.equal(s.authorization, 'Bearer oauth-access-token');
});

test('--auto engine read: NANO_REST_TOKEN still wins when set', async () => {
  const seen = await captureAuth(camundaWith({ Authorization: 'Basic dXNlcjpwYXNz' }), { ...sameOriginAgentic, NANO_REST_TOKEN: 'explicit-rest-token' });
  for (const s of seen) assert.equal(s.authorization, 'Bearer explicit-rest-token');
});

test('the C8 REST reader attaches the HTTP status to its rejection so auth is classified structurally (issue #466)', async () => {
  for (const status of [401, 403, 404]) {
    const fetchImpl = async () => new Response('no', { status });
    const reader = await defaultC8RestReader({ baseUrl: ENGINE }, { fetchImpl, xmlCacheRoot: null });
    const e1 = await reader.searchProcessDefinitionKeys().then(() => null, (e) => e);
    assert.equal(e1?.status, status, 'search');
    const e2 = await reader.getProcessDefinitionXml('k').then(() => null, (e) => e);
    assert.equal(e2?.status, status, 'xml');
  }
});
