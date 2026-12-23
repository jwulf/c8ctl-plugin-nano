// @ts-check
// Issues #79 / #679: typed getResourceContentBinary only when a client is passed; raw fetch only without one.
import test from 'node:test';
import assert from 'node:assert/strict';
import { fetchLinkedResourceContent, resolveLinkedPrompt, hasTypedResourceContent } from './linked-prompt.mjs';
import { ProvisionError } from './git-exec.mjs';
import { sdkFake, pendingCancelable } from '../test-support/sdk-fake.mjs';

const headers = { linkedResources: JSON.stringify([{ resourceKey: '42', resourceType: 'GenericScript', linkName: 'prompt' }]) };

test('typed getResourceContentBinary is preferred when the client has it', async () => {
  const calls = [];
  const client = sdkFake({ getResourceContentBinary: async (input, opts) => { calls.push([input, opts]); return new Blob(['# héllo']); } });
  const fetchImpl = async () => { throw new Error('raw fetch must not run'); };
  const r = await resolveLinkedPrompt(headers, { client, fetchImpl, baseUrl: 'http://localhost:8080/v2' });
  assert.equal(r.basePrompt, '# héllo');
  assert.deepEqual(calls, [[{ resourceKey: '42' }, { consistency: { waitUpToMs: 0 } }]]);
});

// The SDK (11.0.0-alpha.54+) rejects an eventually consistent read without a
// consistency option. This fake does the same, so the prompt fetch can't
// regress to the call that failed every prompt-linked job on the fleet.
test('typed path passes the consistency option a strict SDK client requires', async () => {
  const client = sdkFake({
    getResourceContentBinary: async (input, opts) => {
      if (!opts || !opts.consistency) throw new Error('Missing consistencyManagement parameter for eventually consistent endpoint');
      return `prompt ${input.resourceKey}`;
    },
  });
  assert.equal(await fetchLinkedResourceContent('3770433', { client }), 'prompt 3770433');
});

test('typed path decodes strings and byte arrays', async () => {
  assert.equal(await fetchLinkedResourceContent('1', { client: sdkFake({ getResourceContentBinary: async () => 'x' }) }), 'x');
  assert.equal(await fetchLinkedResourceContent('1', { client: sdkFake({ getResourceContentBinary: async () => new TextEncoder().encode('ab') }) }), 'ab');
});

test('typed path failure surfaces a ProvisionError', async () => {
  const client = sdkFake({ getResourceContentBinary: async () => { throw new Error('boom'); } });
  await assert.rejects(fetchLinkedResourceContent('7', { client }), (/** @type {any} */ e) => e.name === 'ProvisionError' || /prompt resource 7 fetch failed/.test(e.message));
});

test('issue #679: a client without the typed method fails with an upgrade hint (no raw fallback)', async () => {
  assert.equal(hasTypedResourceContent(sdkFake({ getResourceContent: () => undefined })), false);
  const urls = [];
  const fetchImpl = async (url) => { urls.push(url); return new Response('raw prompt', { status: 200 }); };
  await assert.rejects(
    resolveLinkedPrompt(headers, { client: sdkFake({ getResourceContent: () => undefined }), fetchImpl, baseUrl: 'http://localhost:8080/v2' }),
    (e) => e instanceof ProvisionError && /getResourceContentBinary/.test(e.message) && /NANO_REST_URL/.test(e.message),
  );
  assert.equal(urls.length, 0);
});

test('issue #679: without a client (NANO_REST_URL override) the raw /content/binary fetch is used', async () => {
  const urls = [];
  const fetchImpl = async (url) => { urls.push(url); return new Response('raw prompt', { status: 200 }); };
  const r = await resolveLinkedPrompt(headers, { fetchImpl, baseUrl: 'http://localhost:8080/v2' });
  assert.equal(r.basePrompt, 'raw prompt');
  assert.match(String(urls[0]), /\/resources\/42\/content\/binary$/);
});

test('typed path honours timeoutMs and cancels the request', async () => {
  let cancelled = false;
  const pending = pendingCancelable(() => { cancelled = true; });
  const client = sdkFake({ getResourceContentBinary: () => pending });
  await assert.rejects(fetchLinkedResourceContent('9', { client, timeoutMs: 20 }), /prompt resource 9 fetch failed: .*timed out/);
  assert.equal(cancelled, true);
});
