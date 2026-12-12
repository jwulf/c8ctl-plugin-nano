// Issue #445: --auto job-type discovery over a slow/lossy link with many definitions.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createDiskXmlCache, withDiskXmlCache, xmlCacheDirFor, mapSettledBounded } from './xml-cache.mjs';
import { readDeployedAgentJobTypes, resolveAutoJobTypes, defaultXmlCacheRoot } from './c8ctl-plugin.js';

const model = (pid, type) => `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="x">
  <bpmn:process id="${pid}" isExecutable="true">
    <bpmn:serviceTask id="t">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="${type}" />
        <zeebe:agentDefinition agentType="external" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
  </bpmn:process>
</bpmn:definitions>`;

// 2,000 definitions, 20 distinct agent job types; every `failEvery`-th XML request fails.
function lossyEngine(n, failEvery = 0) {
  const keys = Array.from({ length: n }, (_, i) => String(2251799813685248 + i));
  const stats = { xmlRequests: 0, inFlight: 0, peak: 0 };
  return {
    stats,
    reader: {
      async searchProcessDefinitionKeys() { return keys; },
      async getProcessDefinitionXml(key) {
        stats.xmlRequests += 1;
        stats.inFlight += 1;
        stats.peak = Math.max(stats.peak, stats.inFlight);
        try {
          await new Promise((r) => setImmediate(r));
          if (failEvery > 0 && stats.xmlRequests % failEvery === 0) throw new Error('read ECONNRESET');
          return model(`p${key}`, `senior:t${Number(key) % 20}`);
        } finally {
          stats.inFlight -= 1;
        }
      },
    },
  };
}

const tmp = () => mkdtempSync(join(tmpdir(), 'nano-xml-cache-'));

test('mapSettledBounded settles every item in order with bounded concurrency', async () => {
  let inFlight = 0, peak = 0;
  const out = await mapSettledBounded([1, 2, 3, 4, 5, 6], 2, async (x) => {
    inFlight++; peak = Math.max(peak, inFlight);
    await new Promise((r) => setImmediate(r));
    inFlight--;
    if (x === 3) throw new Error('boom');
    return x * 2;
  });
  assert.equal(peak, 2);
  assert.deepEqual(out.map((r) => r.status), ['fulfilled', 'fulfilled', 'rejected', 'fulfilled', 'fulfilled', 'fulfilled']);
  assert.equal(out[5].value, 12);
});

test('disk cache dir is per engine URL; odd keys are hashed into safe names', async () => {
  const root = tmp();
  try {
    assert.notEqual(xmlCacheDirFor(root, 'http://a/v2'), xmlCacheDirFor(root, 'http://b/v2'));
    assert.equal(xmlCacheDirFor(root, 'http://a/v2/'), xmlCacheDirFor(root, 'http://A/v2'));
    const c = createDiskXmlCache(join(root, 'x'));
    await c.put('../../evil', '<x/>');
    assert.equal(await c.get('../../evil'), '<x/>');
    assert.ok(readdirSync(join(root, 'x')).every((f) => f.startsWith('h-')));
    assert.equal(await c.get('missing'), undefined);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a lossy link over 2,000 keys keeps partial progress and converges; a warm replacement is ready on its first pass', async () => {
  const root = tmp();
  try {
    const dir = xmlCacheDirFor(root, 'http://engine/v2');
    const engine = lossyEngine(2000, 9);
    const partials = [];
    let types;
    for (let pass = 0; pass < 10; pass++) {
      const reader = withDiskXmlCache(engine.reader, createDiskXmlCache(dir));
      const before = partials.length;
      types = await readDeployedAgentJobTypes(reader, { concurrency: 8, onPartial: (p) => partials.push(p) });
      if (partials.length === before) break;
    }
    assert.equal(types.length, 20);
    assert.ok(partials.length >= 1, 'the first pass was partial');
    assert.ok(engine.stats.peak <= 8, `bounded concurrency (peak ${engine.stats.peak})`);
    // Each key is fetched successfully once; retries only cover failures.
    assert.ok(engine.stats.xmlRequests < 2000 * 1.2, `no full re-crawl (${engine.stats.xmlRequests} requests)`);

    // A replacement worker on the same host: warm disk cache → zero XML requests,
    // ready on its first pass even though the link is still lossy.
    const replacement = lossyEngine(2000, 2);
    const warm = withDiskXmlCache(replacement.reader, createDiskXmlCache(dir));
    const t2 = await readDeployedAgentJobTypes(warm, { concurrency: 8, onPartial: () => assert.fail('no partial with a warm cache') });
    assert.equal(t2.length, 20);
    assert.equal(replacement.stats.xmlRequests, 0);
    assert.equal(warm.stats.hits, 2000);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('readDeployedAgentJobTypes still throws when every fetch fails (auth/outage surfaces)', async () => {
  const reader = {
    async searchProcessDefinitionKeys() { return ['1', '2']; },
    async getProcessDefinitionXml() { throw new Error('HTTP 401'); },
  };
  await assert.rejects(readDeployedAgentJobTypes(reader), /401/);
});

test('resolveAutoJobTypes reports a partial read via onPartial and returns what it found', async () => {
  const engine = lossyEngine(10, 3);
  let partial;
  const types = await resolveAutoJobTypes({ readerFactory: () => engine.reader, onPartial: (p) => { partial = p; } });
  assert.ok(types.length > 0);
  assert.equal(partial.total, 10);
  assert.ok(partial.failed > 0);
});

test('NANO_XML_CACHE=off disables the disk cache', () => {
  assert.equal(defaultXmlCacheRoot({ NANO_XML_CACHE: 'off' }), null);
  assert.match(defaultXmlCacheRoot({}), /xml-cache$/);
});

test('cache dir keeps URL path case (only scheme/host fold)', () => {
  assert.notEqual(xmlCacheDirFor('/r', 'https://h/Engine/v2'), xmlCacheDirFor('/r', 'https://h/engine/v2'));
  assert.equal(xmlCacheDirFor('/r', 'HTTPS://H/engine/v2/'), xmlCacheDirFor('/r', 'https://h/engine/v2'));
});

test('resolveAutoJobTypes keeps completed discoveries when the startup deadline expires', async () => {
  let n = 0;
  const reader = {
    async searchProcessDefinitionKeys() { return ['1', '2', '3']; },
    getProcessDefinitionXml(key, signal) {
      n += 1;
      if (key === '1') return Promise.resolve(model('p1', 'senior:fast'));
      return new Promise(() => {}); // stalls past the deadline
    },
  };
  let partial;
  const types = await resolveAutoJobTypes({ readerFactory: () => reader, timeoutMs: 50, onPartial: (p) => { partial = p; } });
  assert.deepEqual(types, ['senior:fast']);
  assert.equal(partial.total, 3);
  assert.equal(partial.failed, 2);
});

test('a live cache repopulates after its directory is purged (PR #450 review)', async () => {
  const root = mkdtempSync(join(tmpdir(), 'xmlc-purge-'));
  try {
    const dir = join(root, 'eng');
    const cache = createDiskXmlCache(dir);
    await cache.put('1', '<a/>');
    rmSync(dir, { recursive: true, force: true });
    await cache.put('2', '<b/>');
    assert.equal(await cache.get('2'), '<b/>');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
