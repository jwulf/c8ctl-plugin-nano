// Issue #79: typed getResourceContentBinary preferred, raw fetch fallback.
import test from 'node:test';
import assert from 'node:assert/strict';
import { fetchLinkedResourceContent, resolveLinkedPrompt, hasTypedResourceContent } from './linked-prompt.mjs';

const headers = { linkedResources: JSON.stringify([{ resourceKey: '42', resourceType: 'GenericScript', linkName: 'prompt' }]) };

test('typed getResourceContentBinary is preferred when the client has it', async () => {
  const calls = [];
  const client = { getResourceContentBinary: async (input) => { calls.push(input); return new Blob(['# héllo']); } };
  const fetchImpl = async () => { throw new Error('raw fetch must not run'); };
  const r = await resolveLinkedPrompt(headers, { client, fetchImpl, baseUrl: 'http://localhost:8080/v2' });
  assert.equal(r.basePrompt, '# héllo');
  assert.deepEqual(calls, [{ resourceKey: '42' }]);
});

test('typed path decodes strings and byte arrays', async () => {
  assert.equal(await fetchLinkedResourceContent('1', { client: { getResourceContentBinary: async () => 'x' } }), 'x');
  assert.equal(await fetchLinkedResourceContent('1', { client: { getResourceContentBinary: async () => new TextEncoder().encode('ab') } }), 'ab');
});

test('typed path failure surfaces a ProvisionError', async () => {
  const client = { getResourceContentBinary: async () => { throw new Error('boom'); } };
  await assert.rejects(fetchLinkedResourceContent('7', { client }), (e) => e.name === 'ProvisionError' || /prompt resource 7 fetch failed/.test(e.message));
});

test('falls back to the raw /content/binary fetch without the typed method', async () => {
  assert.equal(hasTypedResourceContent({ getResourceContent: () => {} }), false);
  const urls = [];
  const fetchImpl = async (url) => { urls.push(url); return new Response('raw prompt', { status: 200 }); };
  const r = await resolveLinkedPrompt(headers, { client: { getResourceContent: () => {} }, fetchImpl, baseUrl: 'http://localhost:8080/v2' });
  assert.equal(r.basePrompt, 'raw prompt');
  assert.equal(urls.length, 1);
  assert.match(String(urls[0]), /\/resources\/42\/content\/binary$/);
});

test('typed path honours timeoutMs and cancels the request', async () => {
  let cancelled = false;
  const pending = new Promise(() => {});
  pending.cancel = () => { cancelled = true; };
  const client = { getResourceContentBinary: () => pending };
  await assert.rejects(fetchLinkedResourceContent('9', { client, timeoutMs: 20 }), /prompt resource 9 fetch failed: .*timed out/);
  assert.equal(cancelled, true);
});
