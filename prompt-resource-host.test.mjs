import test from 'node:test';
import assert from 'node:assert/strict';
import { stripTrailingDotHost, resourceContentUrl, normalizeRestBase, describeTlsFetchFailure } from './work/engine-fetch.mjs';
import { fetchLinkedResourceContent } from './work/linked-prompt.mjs';

test('stripTrailingDotHost: strips an FQDN trailing dot, keeps port/path/userinfo', () => {
  assert.equal(stripTrailingDotHost('https://engine.example.com./v2'), 'https://engine.example.com/v2');
  assert.equal(stripTrailingDotHost('https://engine.example.com.:8443/x'), 'https://engine.example.com:8443/x');
  assert.equal(stripTrailingDotHost('https://u:p@engine.example.com.'), 'https://u:p@engine.example.com');
  assert.equal(stripTrailingDotHost('http://localhost:8080'), 'http://localhost:8080');
  assert.equal(stripTrailingDotHost('http://10.0.0.1:8080/a.b.'), 'http://10.0.0.1:8080/a.b.');
  assert.equal(stripTrailingDotHost(''), '');
});

test('resourceContentUrl / normalizeRestBase drop the trailing dot', () => {
  assert.equal(resourceContentUrl('https://engine.example.com./', '44'), 'https://engine.example.com/v2/resources/44/content/binary');
  assert.equal(normalizeRestBase('https://engine.example.com./v2'), 'https://engine.example.com');
});

test('a TLS altname failure message names the host and the resolved address', async () => {
  const cause = Object.assign(new Error("Hostname/IP does not match certificate's altnames: Host: engine.example.com. is not in the cert's altnames: DNS:portal.gw"), { code: 'ERR_TLS_CERT_ALTNAME_INVALID' });
  const fetchImpl = async () => { throw new TypeError('fetch failed', { cause }); };
  const lookup = async () => [{ address: '192.168.1.1', family: 4 }];
  await assert.rejects(
    () => fetchLinkedResourceContent('44', { baseUrl: 'https://engine.example.com', fetchImpl, lookup, retry: { sleep: async () => {} } }),
    (e) => /host engine\.example\.com \(resolved to 192\.168\.1\.1\)/.test(e.message) && /ERR_TLS_CERT_ALTNAME_INVALID/.test(e.message),
  );
});

test('describeTlsFetchFailure: null for non-TLS errors; reports lookup failure', async () => {
  assert.equal(await describeTlsFetchFailure(new Error('ECONNREFUSED'), 'https://h'), null);
  const err = Object.assign(new Error('x'), { code: 'CERT_HAS_EXPIRED' });
  const m = await describeTlsFetchFailure(err, 'https://h.example', { lookup: async () => { throw Object.assign(new Error('nf'), { code: 'ENOTFOUND' }); } });
  assert.match(m, /host h\.example \(resolved to lookup failed: ENOTFOUND\)/);
});

test('sameOrigin / SDK credentials: a dotted profile keeps credentials for its undotted fetch URL', async () => {
  const { sameOrigin, sdkCredentialsAllowedFor } = await import('./work/engine-fetch.mjs');
  assert.equal(sameOrigin('https://engine.example.com/v2/x', 'https://engine.example.com./v2'), true);
  assert.equal(sameOrigin('https://evil.example.com/x', 'https://engine.example.com./v2'), false);
  const camunda = { getConfig: () => ({ restAddress: 'https://engine.example.com./v2' }), getAuthHeaders: async () => ({ Authorization: 'Basic x' }) };
  const url = resourceContentUrl(normalizeRestBase('https://engine.example.com./v2'), '44');
  assert.equal(sdkCredentialsAllowedFor(camunda, url), true);
  assert.equal(sdkCredentialsAllowedFor(camunda, 'https://other.example.com/v2/resources/44/content/binary'), false);
});

test('describeTlsFetchFailure: the diagnostic lookup honours the abort signal', async () => {
  const err = Object.assign(new Error('x'), { code: 'CERT_HAS_EXPIRED' });
  const ac = new AbortController();
  const p = describeTlsFetchFailure(err, 'https://h.example', { lookup: () => new Promise(() => {}), signal: ac.signal });
  ac.abort();
  assert.match(await p, /lookup failed: ETIMEOUT/);
  const pre = new AbortController(); pre.abort();
  assert.match(await describeTlsFetchFailure(err, 'https://h.example', { lookup: () => new Promise(() => {}), signal: pre.signal }), /ETIMEOUT/);
});
