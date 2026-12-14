// scripts/split-entry.mjs moves line ranges of the entry into modules (see AGENTS.md, "Module
// layout"). These tests run it on a small fixture entry in a temp dir.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const script = join(dirname(fileURLToPath(import.meta.url)), 'scripts', 'split-entry.mjs');

const ENTRY = [
  "import { join } from 'node:path';",
  "import { helper } from './side.mjs';",
  '',
  '// paths',
  "const BASE = '/base';",
  'export function pathOf(name) {',
  '  return join(BASE, helper(name));',
  '}',
  '',
  '// counter',
  'let count = 0;',
  'export function bump() {',
  '  count += 1;',
  '  return pathOf(String(count));',
  '}',
  'function internal() {',
  '  return pathOf("x");',
  '}',
  '',
  'export function usesBoth() {',
  '  return [bump(), internal()];',
  '}',
  '',
].join('\n');

function fixture() {
  const dir = mkdtempSync(join(tmpdir(), 'split-entry-'));
  writeFileSync(join(dir, 'c8ctl-plugin.js'), ENTRY);
  writeFileSync(join(dir, 'side.mjs'), 'export const helper = (s) => `h-${s}`;\n');
  return dir;
}

function run(dir, ...args) {
  return spawnSync(process.execPath, [script, ...args], { encoding: 'utf8', env: { ...process.env, SPLIT_ENTRY_ROOT: dir } });
}

test('deps reports what a range needs from the entry, what uses it, and lets assigned elsewhere', () => {
  const dir = fixture();
  const r = run(dir, 'deps', '10:18');
  assert.equal(r.status, 0, r.stderr);
  const out = JSON.parse(r.stdout);
  assert.deepEqual(Object.keys(out.needsFromEntry), ['pathOf']);
  assert.deepEqual(out.usedByEntry, ['bump', 'internal']);
  assert.deepEqual(out.lets, ['11: count']);
  assert.deepEqual(out.letsAssignedOutside, []);
  assert.deepEqual(out.cutStatements, []);
});

test('move refuses moved code that needs something staying in the entry, and writes nothing', () => {
  const dir = fixture();
  writeFileSync(join(dir, 'spec.json'), JSON.stringify({ modules: [{ file: 'lib/counter.mjs', ranges: [[10, 18]], header: '// counter' }] }));
  const r = run(dir, 'move', join(dir, 'spec.json'));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /needs pathOf \(line 6\), which stays in the entry/);
  assert.equal(existsSync(join(dir, 'lib', 'counter.mjs')), false);
  assert.equal(readFileSync(join(dir, 'c8ctl-plugin.js'), 'utf8'), ENTRY);
});

test('move refuses a range that cuts a statement', () => {
  const dir = fixture();
  writeFileSync(join(dir, 'spec.json'), JSON.stringify({ modules: [{ file: 'lib/p.mjs', ranges: [[4, 7]], header: '// p' }] }));
  const r = run(dir, 'move', join(dir, 'spec.json'));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /statement 6-8 is cut/);
});

test('move splits ranges into modules that import each other, and the entry keeps its exports', async () => {
  const dir = fixture();
  const spec = {
    modules: [
      { file: 'lib/paths.mjs', ranges: [[4, 9]], header: '// paths' },
      { file: 'lib/counter.mjs', ranges: [[10, 19]], header: '// counter' },
    ],
  };
  writeFileSync(join(dir, 'spec.json'), JSON.stringify(spec));
  const r = run(dir, 'move', join(dir, 'spec.json'));
  assert.equal(r.status, 0, r.stderr);

  const paths = readFileSync(join(dir, 'lib', 'paths.mjs'), 'utf8');
  assert.match(paths, /^import \{ join \} from 'node:path';$/m);
  assert.match(paths, /^import \{ helper \} from '\.\.\/side\.mjs';$/m);
  assert.match(paths, /^export const BASE = '\/base';$/m);
  const counter = readFileSync(join(dir, 'lib', 'counter.mjs'), 'utf8');
  assert.match(counter, /^import \{ pathOf \} from '\.\/paths\.mjs';$/m);
  assert.match(counter, /^export let count = 0;$/m);
  assert.match(counter, /^export function internal\(\)/m);

  const entry = readFileSync(join(dir, 'c8ctl-plugin.js'), 'utf8');
  assert.match(entry, /^export \{ pathOf \} from '\.\/lib\/paths\.mjs';$/m);
  assert.match(entry, /^import \{ bump, internal \} from '\.\/lib\/counter\.mjs';$/m);
  assert.match(entry, /^export \{ bump \} from '\.\/lib\/counter\.mjs';$/m);

  const mod = await import(pathToFileURL(join(dir, 'c8ctl-plugin.js')).href);
  assert.deepEqual(Object.keys(mod).sort(), ['bump', 'pathOf', 'usesBoth']);
  assert.deepEqual(mod.usesBoth(), ['/base/h-1', '/base/h-x']);
});

test('move refuses to move a let that code staying behind assigns', () => {
  const dir = fixture();
  // Move only the `let count` line; bump() (staying in the entry) assigns it.
  const spec = { modules: [{ file: 'lib/count.mjs', ranges: [[10, 11]], header: '// count' }] };
  writeFileSync(join(dir, 'spec.json'), JSON.stringify(spec));
  const r = run(dir, 'move', join(dir, 'spec.json'));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /line 12 assigns count, which would move to lib\/count\.mjs; export a setter/);
});

test('move refuses to overwrite an existing module', () => {
  const dir = fixture();
  const spec = { modules: [{ file: 'side.mjs', ranges: [[4, 9]], header: '// p' }] };
  writeFileSync(join(dir, 'spec.json'), JSON.stringify(spec));
  const r = run(dir, 'move', join(dir, 'spec.json'));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /side\.mjs already exists/);
});
