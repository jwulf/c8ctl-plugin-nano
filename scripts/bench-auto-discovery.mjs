#!/usr/bin/env node
// Measure a cold-cache `nano work --auto` startup read against its deadline (issue #453).
//
//   node scripts/bench-auto-discovery.mjs [--definitions 500,2000] [--latency 10,50,200,500] [--budget 15000]
//
// Runs the real `resolveAutoJobTypes` over HTTP against a fake engine in this process, on a
// loopback port the OS picks. It never contacts a real engine. `--latency` is added to every
// response; each run gets an empty cache directory.
import { createServer } from 'node:http';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { clearDefinitionSearchCache, resolveAutoJobTypes } from '../work/auto-job-types.mjs';
import { AUTO_ENGINE_READ_TIMEOUT_MS } from '../lib/paths.mjs';

const { values } = parseArgs({ options: {
  definitions: { type: 'string', default: '500,2000' },
  latency: { type: 'string', default: '10,50,200,500' },
  budget: { type: 'string', default: String(AUTO_ENGINE_READ_TIMEOUT_MS) },
} });
const numbers = (s) => s.split(',').map(Number);
const JOB_TYPES = 20;
// About 20 KB per model, most of it diagram data.
const DIAGRAM = '<bpmndi:BPMNShape id="s" bpmnElement="t"><dc:Bounds x="1" y="1" width="100" height="80"/></bpmndi:BPMNShape>'.repeat(180);

const model = (key) => `<?xml version="1.0"?><bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
<bpmn:process id="p${key}" isExecutable="true"><bpmn:serviceTask id="t"><bpmn:extensionElements>
<zeebe:taskDefinition type="senior:type-${key % JOB_TYPES}"/>
<zeebe:agentDefinition agentType="external"/>
</bpmn:extensionElements></bpmn:serviceTask></bpmn:process>${DIAGRAM}</bpmn:definitions>`;

async function fakeEngine(count, latencyMs) {
  const stats = { pages: 0, xml: 0, keysDoneAt: 0 };
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    await new Promise((r) => { setTimeout(r, latencyMs); });
    if (req.method === 'POST') {
      stats.pages += 1;
      const { from = 0, limit = 100 } = JSON.parse(body).page ?? {};
      const items = [];
      for (let i = from; i < Math.min(count, from + limit); i++) items.push({ processDefinitionKey: String(i + 1) });
      stats.keysDoneAt = performance.now();
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ items, page: { totalItems: count, hasMoreTotalItems: false } }));
    } else {
      stats.xml += 1;
      res.end(model(Number(req.url.split('/').at(-2))));
    }
  });
  await new Promise((r) => { server.listen(0, '127.0.0.1', r); });
  return { stats, url: `http://127.0.0.1:${server.address().port}`, close: () => { server.closeAllConnections(); server.close(); } };
}

console.log('| definitions | latency (ms) | search pages | keys listed (s) | total (s) | XML read | job types | result |');
console.log('|---|---|---|---|---|---|---|---|');
for (const count of numbers(values.definitions)) {
  for (const latency of numbers(values.latency)) {
    const engine = await fakeEngine(count, latency);
    const xmlCacheRoot = mkdtempSync(join(tmpdir(), 'bench-auto-'));
    clearDefinitionSearchCache();
    let partial = null;
    let result;
    let types = [];
    const start = performance.now();
    try {
      types = await resolveAutoJobTypes({
        restConfig: { baseUrl: engine.url }, authHeaders: {}, xmlCacheRoot,
        timeoutMs: Number(values.budget), onPartial: (p) => { partial = p; },
      });
      result = partial ? 'partial' : 'complete';
    } catch (err) { result = `failed: ${err.message}`; }
    const seconds = (ms) => (ms / 1000).toFixed(1);
    const elapsed = performance.now() - start;
    const read = partial ? partial.total - partial.failed : (result === 'complete' ? count : 0);
    const { pages, keysDoneAt } = engine.stats;
    const listed = result.startsWith('failed') ? 'not finished' : seconds(keysDoneAt - start);
    console.log(`| ${count} | ${latency} | ${pages} | ${listed} | ${seconds(elapsed)} | ${read}/${count} | ${types.length}/${JOB_TYPES} | ${result} |`);
    engine.close();
    rmSync(xmlCacheRoot, { recursive: true, force: true });
  }
}
process.exit(0);
