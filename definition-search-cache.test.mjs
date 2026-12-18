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

test('overlapping worker processes share one definition search per TTL (PR #644 review)', async () => {
  const { mkdtempSync, readFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { spawn } = await import('node:child_process');
  const { pathToFileURL } = await import('node:url');
  const dir = mkdtempSync(join(tmpdir(), 'defkeys-'));
  try {
    const counter = join(dir, 'searches.log');
    const mod = pathToFileURL(join(process.cwd(), 'work/auto-job-types.mjs')).href;
    const script = `
      import { appendFileSync } from 'node:fs';
      const { withDefinitionSearchCache } = await import(${JSON.stringify(mod)});
      const raw = {
        searchProcessDefinitionKeys: async () => { appendFileSync(${JSON.stringify(counter)}, 'x'); await new Promise((r) => setTimeout(r, 300)); return ['1', '2']; },
        getProcessDefinitionXml: async () => '<x/>',
      };
      const r = withDefinitionSearchCache(raw, 'http://overlap/v2', { ttlMs: 300000, diskRoot: ${JSON.stringify(dir)}, lockPollMs: 20 });
      const keys = await r.searchProcessDefinitionKeys();
      process.stdout.write(JSON.stringify(keys));
    `;
    const outs = await Promise.all([0, 1, 2, 3].map(() => new Promise((resolve, reject) => {
      const c = spawn(process.execPath, ['--input-type=module', '-e', script], { stdio: ['ignore', 'pipe', 'inherit'] });
      let out = '';
      c.stdout.on('data', (d) => { out += d; });
      c.on('exit', (code) => (code === 0 ? resolve(out) : reject(new Error(`exit ${code}`))));
    })));
    for (const o of outs) assert.deepEqual(JSON.parse(o), ['1', '2']);
    assert.equal(readFileSync(counter, 'utf8').length, 1, 'one search across the processes');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('a stale lock from a crashed holder is broken', async () => {
  const { mkdtempSync, writeFileSync, utimesSync, readdirSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'defkeys-'));
  try {
    const raw = fakeReader(['1']);
    const r0 = withDefinitionSearchCache(raw, 'http://stale/v2', { ttlMs: 300_000, diskRoot: dir });
    await r0.searchProcessDefinitionKeys();
    const keyFile = readdirSync(dir).find((f) => f.startsWith('definition-keys-'));
    rmSync(join(dir, keyFile));
    clearDefinitionSearchCache({ disk: false });
    const lock = join(dir, `${keyFile}.lock`);
    writeFileSync(lock, '');
    const old = (Date.now() - 600_000) / 1000;
    utimesSync(lock, old, old);
    const r = withDefinitionSearchCache(raw, 'http://stale/v2', { ttlMs: 300_000, diskRoot: dir, lockWaitMs: 5_000 });
    assert.deepEqual(await r.searchProcessDefinitionKeys(), ['1']);
    assert.equal(raw.calls.search, 2);
    assert.ok(!readdirSync(dir).some((f) => f.endsWith('.lock')), 'lock released');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('memory XML is dropped when the cache root is reset and evicted for undeployed keys (PR #644 review)', async () => {
  const { mkdtempSync, rmSync, mkdirSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const base = mkdtempSync(join(tmpdir(), 'defroot-'));
  const root = join(base, 'xml-cache');
  mkdirSync(root);
  try {
    let now = 0;
    let gen = 'a';
    const raw = fakeReader(['1', '2']);
    raw.getProcessDefinitionXml = async (k) => { raw.calls.xml.push(k); return `<xml ${k} ${gen}/>`; };
    const r = withDefinitionSearchCache(raw, 'http://reset/v2', { ttlMs: 1000, now: () => now, diskRoot: root });
    for (const k of await r.searchProcessDefinitionKeys()) await r.getProcessDefinitionXml(k);
    // Variant 1: a key that disappears is evicted, so a later re-mint is re-fetched.
    raw.keys.splice(1, 1);
    now += 1000;
    assert.deepEqual(await r.searchProcessDefinitionKeys(), ['1']);
    raw.keys.push('2'); gen = 'b';
    now += 1000;
    await r.searchProcessDefinitionKeys();
    assert.equal(await r.getProcessDefinitionXml('2'), '<xml 2 b/>');
    // Variant 2: `nano clean` removes the cache root (other process); same keys re-minted.
    rmSync(root, { recursive: true, force: true }); gen = 'c';
    assert.equal(await r.getProcessDefinitionXml('1'), '<xml 1 c/>', 'reset detected on XML read');
    now += 1000;
    await r.searchProcessDefinitionKeys();
    assert.equal(await r.getProcessDefinitionXml('2'), '<xml 2 c/>', 'reset detected on key refresh');
  } finally { rmSync(base, { recursive: true, force: true }); }
});
