// Guards for the module split of the `c8ctl-plugin.js` monolith (see AGENTS.md, "Module layout").
//
// The entry file is being split into raw-JS ES modules one area at a time. These checks keep the
// split from sliding back:
//   1. the entry has a line budget that only goes down (new code goes into a module);
//   2. no module imports the entry (dependencies point from the entry to modules, never back);
//   3. no import cycles between local modules;
//   4. `lib/` is the bottom layer: a `lib/` module imports only other `lib/` modules.
//
// The graph is the RUNTIME graph: local relative imports reachable from `package.json` `main` and
// the published modules, the same crawl `packaging.test.mjs` does. Tests may import anything.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, existsSync, statSync, readdirSync } from 'node:fs';
import { dirname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const pkg = JSON.parse(readFileSync(join(here, 'package.json'), 'utf8'));
const ENTRY = pkg.main.replace(/^\.\//, '');

// The entry file's line budget. It only goes down: a move PR lowers it to the entry's new length.
// If this fails because you ADDED code to the entry, put that code in a module instead (see
// AGENTS.md, "Module layout") — do not raise the budget.
const ENTRY_MAX_LINES = 15816;

// The bundled TypeScript supervisor is a build artifact (minified); its imports are not ours to police.
const OPAQUE = new Set(['supervisor.dist.js']);

const IMPORT_RE = /(?:from|import)\s*\(?\s*["'](\.[^"']+)["']/g;

function isCode(rel) {
  return /\.(mjs|js)$/.test(rel) && !/\.test\.mjs$/.test(rel);
}

// Expand a `files` entry: a file stays as is; a directory becomes every code file under it.
function expandFilesEntry(entry) {
  const rel = entry.replace(/^\.\//, '').replace(/\/$/, '');
  const abs = join(here, rel);
  if (!existsSync(abs)) return [];
  if (!statSync(abs).isDirectory()) return [rel];
  const out = [];
  for (const name of readdirSync(abs, { recursive: true })) {
    const child = `${rel}/${String(name).replace(/\\/g, '/')}`;
    if (isCode(child) && !statSync(join(here, child)).isDirectory()) out.push(child);
  }
  return out;
}

function localImports(rel) {
  const src = readFileSync(join(here, rel), 'utf8');
  const out = [];
  for (const m of src.matchAll(IMPORT_RE)) {
    const target = normalize(join(dirname(rel), m[1])).replace(/\\/g, '/').replace(/^\.\//, '');
    if (isCode(target)) out.push(target);
  }
  return out;
}

/** The runtime import graph: module -> its local imports. */
function runtimeGraph() {
  const seeds = [ENTRY, ...pkg.files.flatMap(expandFilesEntry)].filter(isCode);
  const graph = new Map();
  const queue = [...new Set(seeds)];
  while (queue.length) {
    const rel = queue.shift();
    if (graph.has(rel)) continue;
    if (OPAQUE.has(rel) || !existsSync(join(here, rel))) {
      graph.set(rel, []);
      continue;
    }
    const deps = localImports(rel);
    graph.set(rel, deps);
    queue.push(...deps);
  }
  return graph;
}

/** Every cycle in `graph`, each as a path that starts and ends at the same module. */
function findCycles(graph) {
  const cycles = [];
  const state = new Map(); // undefined = unvisited, 1 = on the stack, 2 = done
  const stack = [];
  const visit = (node) => {
    state.set(node, 1);
    stack.push(node);
    for (const dep of graph.get(node) ?? []) {
      if (state.get(dep) === 1) cycles.push([...stack.slice(stack.indexOf(dep)), dep]);
      else if (state.get(dep) === undefined) visit(dep);
    }
    stack.pop();
    state.set(node, 2);
  };
  for (const node of [...graph.keys()].sort()) if (state.get(node) === undefined) visit(node);
  return cycles;
}

test('findCycles reports a cycle and ignores a diamond', () => {
  const diamond = new Map([['a', ['b', 'c']], ['b', ['d']], ['c', ['d']], ['d', []]]);
  assert.deepEqual(findCycles(diamond), []);
  const cyclic = new Map([['a', ['b']], ['b', ['c']], ['c', ['a']]]);
  assert.deepEqual(findCycles(cyclic), [['a', 'b', 'c', 'a']]);
});

test(`the entry file stays within its line budget (${ENTRY_MAX_LINES} lines, only goes down)`, () => {
  const lines = readFileSync(join(here, ENTRY), 'utf8').split('\n').length - 1;
  assert.ok(
    lines <= ENTRY_MAX_LINES,
    `${ENTRY} has ${lines} lines, over its budget of ${ENTRY_MAX_LINES}. New code goes into a module ` +
      `(lib/, commands/, work/, supervisor/ — see AGENTS.md "Module layout"), not into the entry. ` +
      `Move the code you added, or the area it belongs to, into a module and import it.`,
  );
});

test('no module imports the entry file', () => {
  const offenders = [...runtimeGraph()]
    .filter(([rel, deps]) => rel !== ENTRY && deps.includes(ENTRY))
    .map(([rel]) => rel);
  assert.deepEqual(
    offenders,
    [],
    `These modules import ${ENTRY}; dependencies must point from the entry to modules, never back. ` +
      `Move what they need into a module both can import:\n  ${offenders.join('\n  ')}`,
  );
});

test('no import cycles between local modules', () => {
  const cycles = findCycles(runtimeGraph());
  assert.deepEqual(
    cycles,
    [],
    `Import cycle(s) between local modules:\n${cycles.map((c) => `  ${c.join(' -> ')}`).join('\n')}`,
  );
});

test('lib/ is the bottom layer: a lib/ module imports only lib/ modules', () => {
  const offenders = [];
  for (const [rel, deps] of runtimeGraph()) {
    if (!rel.startsWith('lib/')) continue;
    for (const dep of deps) if (!dep.startsWith('lib/')) offenders.push(`${rel} -> ${dep}`);
  }
  assert.deepEqual(offenders, [], `lib/ modules may only import lib/ modules:\n  ${offenders.join('\n  ')}`);
});
