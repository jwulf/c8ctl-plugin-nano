// Issue #642: the `--auto` / reconcile definition search is cached per engine with a
// TTL, and definition XML is fetched only for keys not seen before.
import { beforeEach, test } from 'node:test';
import assert from 'node:assert/strict';
import { clearDefinitionSearchCache, definitionSearchTtlMs, withDefinitionSearchCache, DEFINITION_SEARCH_TTL_MS } from './work/auto-job-types.mjs';
import { engineReadStats, formatEngineReadStats, resetEngineReadStats } from './lib/engine-read-stats.mjs';

beforeEach(() => { clearDefinitionSearchCache(); resetEngineReadStats(); });

function fakeReader(keys) {
  const calls = { search: 0, xml: [] };
  return {
    calls,
    keys,
    searchProcessDefinitionKeys: async () => { calls.search += 1; return [...keys]; },
    getProcessDefinitionXml: async (k) => { calls.xml.push(k); return `<xml ${k}/>`; },
  };
}

test('many reconciles within one TTL issue one search; XML only for new keys', async () => {
  let now = 0;
  const raw = fakeReader(['1', '2']);
  // Several readers (workers) on one host share the cache through the engine URL.
  const readers = [0, 1, 2].map(() => withDefinitionSearchCache(raw, 'http://localhost/v2', { ttlMs: 300_000, now: () => now }));
  for (let i = 0; i < 20; i++) {
    const r = readers[i % readers.length];
    for (const k of await r.searchProcessDefinitionKeys()) await r.getProcessDefinitionXml(k);
    now += 30_000 / 2; // 20 reconciles across 150 s
  }
  assert.equal(raw.calls.search, 1);
  assert.deepEqual(raw.calls.xml, ['1', '2']);
  assert.equal(engineReadStats()['POST /v2/process-definitions/search'], 1);
  assert.equal(engineReadStats()['process-definitions/search:cached'], 19);
});

test('a deployment is picked up within the TTL and only its XML is fetched', async () => {
  let now = 0;
  const raw = fakeReader(['1', '2']);
  const r = withDefinitionSearchCache(raw, 'http://localhost/v2', { ttlMs: 300_000, now: () => now });
  for (const k of await r.searchProcessDefinitionKeys()) await r.getProcessDefinitionXml(k);
  raw.keys.push('3'); // deploy
  now += 299_999;
  assert.deepEqual(await r.searchProcessDefinitionKeys(), ['1', '2'], 'still cached inside the TTL');
  now += 1;
  const keys = await r.searchProcessDefinitionKeys();
  assert.deepEqual(keys, ['1', '2', '3'], 'picked up once the TTL elapses');
  for (const k of keys) await r.getProcessDefinitionXml(k);
  assert.equal(raw.calls.search, 2);
  assert.deepEqual(raw.calls.xml, ['1', '2', '3']);
});

test('concurrent callers share one in-flight search; a failure is not cached', async () => {
  const raw = fakeReader(['1']);
  let fail = true;
  raw.searchProcessDefinitionKeys = async () => { raw.calls.search += 1; if (fail) throw new Error('boom'); return ['1']; };
  const r = withDefinitionSearchCache(raw, 'k', { ttlMs: 1000, now: () => 0 });
  const both = await Promise.allSettled([r.searchProcessDefinitionKeys(), r.searchProcessDefinitionKeys()]);
  assert.equal(raw.calls.search, 1);
  assert.ok(both.every((x) => x.status === 'rejected'));
  fail = false;
  assert.deepEqual(await r.searchProcessDefinitionKeys(), ['1']);
  assert.equal(raw.calls.search, 2);
});

test('TTL 0 disables the cache; NANO_DEFINITION_SEARCH_TTL_MS configures it', async () => {
  const raw = fakeReader(['1']);
  const r = withDefinitionSearchCache(raw, 'k0', { ttlMs: 0 });
  await r.searchProcessDefinitionKeys();
  await r.searchProcessDefinitionKeys();
  assert.equal(raw.calls.search, 2);
  assert.equal(definitionSearchTtlMs({}), DEFINITION_SEARCH_TTL_MS);
  assert.equal(definitionSearchTtlMs({ NANO_DEFINITION_SEARCH_TTL_MS: '0' }), 0);
  assert.equal(definitionSearchTtlMs({ NANO_DEFINITION_SEARCH_TTL_MS: '60000' }), 60000);
  assert.equal(definitionSearchTtlMs({ NANO_DEFINITION_SEARCH_TTL_MS: 'junk' }), DEFINITION_SEARCH_TTL_MS);
});

test('formatEngineReadStats reports per-route deltas and rates', () => {
  const line = formatEngineReadStats({ a: 1 }, 60_000, { a: 4, b: 2 });
  assert.equal(line, '[engine-reads] a=3 (3.0/min), b=2 (2.0/min)');
  assert.equal(formatEngineReadStats({ a: 1 }, 60_000, { a: 1 }), '');
});

test('separate processes share the key list through the disk cache (PR #644 review)', async () => {
  const { mkdtempSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const root = mkdtempSync(join(tmpdir(), 'defkeys-'));
  try {
    let now = 1_000;
    const raw = fakeReader(['1', '2']);
    const a = withDefinitionSearchCache(raw, 'http://localhost/v2', { ttlMs: 300_000, now: () => now, diskRoot: root });
    assert.deepEqual(await a.searchProcessDefinitionKeys(), ['1', '2']);
    clearDefinitionSearchCache({ disk: false }); // a fresh process: no in-memory state
    const b = withDefinitionSearchCache(raw, 'http://localhost/v2', { ttlMs: 300_000, now: () => now, diskRoot: root });
    assert.deepEqual(await b.searchProcessDefinitionKeys(), ['1', '2']);
    assert.equal(raw.calls.search, 1);
    clearDefinitionSearchCache({ disk: false });
    now += 300_000; // stale on disk too
    const c = withDefinitionSearchCache(raw, 'http://localhost/v2', { ttlMs: 300_000, now: () => now, diskRoot: root });
    await c.searchProcessDefinitionKeys();
    assert.equal(raw.calls.search, 2);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('engine read stats label each outgoing request (pages and retries counted per fetch)', async () => {
  const { engineReadRouteOf } = await import('./work/auto-job-types.mjs');
  assert.equal(engineReadRouteOf('http://h/x/v2/process-definitions/search', { method: 'post' }), 'POST /v2/process-definitions/search');
  assert.equal(engineReadRouteOf('http://h/v2/process-definitions/2251799813685249/xml'), 'GET /v2/process-definitions/{key}/xml');
});

test('countRequests=false leaves request counting to the fetch layer', async () => {
  const raw = fakeReader(['1']);
  const r = withDefinitionSearchCache(raw, 'http://localhost/v2', { ttlMs: 0, countRequests: false });
  await r.searchProcessDefinitionKeys();
  assert.equal(engineReadStats()['POST /v2/process-definitions/search'], undefined);
});
