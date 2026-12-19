// Guard for a whole class of defect: a typed SDK read of an eventually
// consistent endpoint without a consistency option. From
// @camunda8/orchestration-cluster-api 11.0.0-alpha.54 the SDK throws "Missing
// consistencyManagement parameter for eventually consistent endpoint" for such
// a call, and the unit tests' permissive fake clients never noticed (the prompt
// fetch shipped that way and failed every prompt-linked job). This test scans
// the plugin's sources so the next such call fails CI, not the fleet.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(fileURLToPath(new URL('.', import.meta.url)), '..');

// Typed reads of engine state served from the eventually consistent read model:
// every `search*` and these `get*` methods, called on some receiver.
const READ = /(\w+)\??\.(search[A-Z]\w*|get(?:Resource|ResourceContent|ResourceContentBinary|ProcessInstance|ProcessInstanceCallHierarchy|ProcessInstanceSequenceFlows|ElementInstance|AgentInstance|AgentDefinition|Variable|Incident|UserTask|UserTaskForm|ProcessDefinition|ProcessDefinitionXml|DecisionDefinition|DecisionDefinitionXml|DecisionInstance|BatchOperation|Document)\s*)\(/g;

// Receivers that are the plugin's own C8RestReader seam (work/auto-job-types.mjs,
// xml-cache.mjs): raw REST under the hood, not the typed SDK, so no
// consistency option applies.
const NOT_SDK = new Set(['reader', 'inner']);

// The text of the call's argument list, from the `(` at `open` to its match.
export function callArgs(src, open) {
  let depth = 0;
  for (let i = open; i < src.length; i++) {
    const c = src[i];
    if (c === '(') depth++;
    else if (c === ')' && --depth === 0) return src.slice(open + 1, i);
  }
  return src.slice(open + 1);
}

// Calls in `src` matching READ whose arguments name no consistency option.
export function readsWithoutConsistency(src) {
  const out = [];
  for (const m of src.matchAll(READ)) {
    if (NOT_SDK.has(m[1])) continue;
    const args = callArgs(src, m.index + m[0].length - 1);
    if (!/consistency|CONSISTENCY/.test(args)) out.push({ method: m[2].trim(), line: src.slice(0, m.index).split('\n').length });
  }
  return out;
}

function sources(dir, acc = []) {
  for (const name of readdirSync(dir)) {
    if (name === 'node_modules' || name === 'dist' || name.startsWith('.')) continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) sources(p, acc);
    // Generated bundles (supervisor.dist.js, *.bundle.*) repeat their sources.
    else if (/\.(mjs|js)$/.test(name) && !/\.test\.mjs$/.test(name) && !/\.dist\.|\.bundle\.|\.min\./.test(name)) acc.push(p);
  }
  return acc;
}

test('readsWithoutConsistency flags a bare read and accepts one with a consistency option', () => {
  assert.deepEqual(readsWithoutConsistency('await client.getResourceContentBinary({ resourceKey: k });'), [{ method: 'getResourceContentBinary', line: 1 }]);
  assert.deepEqual(readsWithoutConsistency('c.searchJobs(\n  { filter: f },\n  { consistency: { waitUpToMs: 0 } });'), []);
  assert.deepEqual(readsWithoutConsistency('c.getProcessInstance({ k }, READ_CONSISTENCY)'), []);
  assert.deepEqual(readsWithoutConsistency('logger.getLogger(); map.get(k); c.getTopology()'), []);
  assert.deepEqual(readsWithoutConsistency('reader.searchProcessDefinitionKeys(signal); inner.getProcessDefinitionXml(k)'), []);
});

test('every typed eventually consistent SDK read in the plugin passes a consistency option', () => {
  const bad = [];
  for (const file of sources(root)) {
    for (const r of readsWithoutConsistency(readFileSync(file, 'utf8'))) bad.push(`${relative(root, file)}:${r.line} ${r.method}`);
  }
  assert.deepEqual(bad, [], `typed SDK reads without { consistency: … } (the SDK throws "Missing consistencyManagement parameter"):\n${bad.join('\n')}`);
});
