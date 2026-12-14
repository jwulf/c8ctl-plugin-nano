#!/usr/bin/env node
// Tooling for splitting c8ctl-plugin.js into modules (see AGENTS.md, "Module layout").
//
//   node scripts/split-entry.mjs deps <start:end> [<start:end> ...]
//       What the given line ranges of the entry need from the rest of it, and what the rest needs
//       from them. A range can move into a module when `needsFromEntry` is empty (or lists only
//       code you move along with it) and `letsAssignedOutside` is empty.
//
//   node scripts/split-entry.mjs move <spec.json>
//       Move line ranges of the entry into new modules. Code moves unchanged, except that every
//       moved top-level declaration gets `export`. Each module gets the imports its code uses;
//       the entry imports what it still uses and re-exports everything it exported before.
//
// spec.json:
//   {
//     "modules": [
//       { "file": "commands/start.mjs", "ranges": [[122, 451]],
//         "header": "// `nano start`: …. Moved from c8ctl-plugin.js.",
//         "replace": [["old text", "new text"]] }          // optional, for location-bound code
//     ]
//   }
//
// Ranges are 1-based inclusive line numbers of the CURRENT entry; take whole statements with their
// comments. `move` refuses a range that cuts a statement, an import inside a range, a module that
// already exists, and moved code that needs something staying in the entry. Code that uses
// `import.meta.url` resolves relative to its new location: fix it with `replace`.
//
// After a move: `npm test` (the module-structure and packaging guards included), lower
// ENTRY_MAX_LINES in module-structure.test.mjs to the entry's new length, add a new directory
// to package.json `files`, and review with `git diff --color-moved`.
import { createRequire } from 'node:module';
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { join, dirname, posix } from 'node:path';
import { fileURLToPath } from 'node:url';

const repo = join(dirname(fileURLToPath(import.meta.url)), '..');
const ts = createRequire(join(repo, 'package.json'))('typescript');
// The tree to operate on; tests point this at a fixture.
const root = process.env.SPLIT_ENTRY_ROOT || repo;
const ENTRY = 'c8ctl-plugin.js';
const entryPath = join(root, ENTRY);
const src = readFileSync(entryPath, 'utf8');
const sf = ts.createSourceFile(ENTRY, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS);
const lineOf = (pos) => sf.getLineAndCharacterOfPosition(pos).line + 1;
const lineStarts = sf.getLineStarts();
const lineStartOff = (line) => lineStarts[line - 1];
const lineEndOff = (line) => (line < lineStarts.length ? lineStarts[line] : src.length);
const inRanges = (ranges, line) => ranges.some(([a, b]) => line >= a && line <= b);

// --- top-level statements ---------------------------------------------------------------------
const stmts = sf.statements.map((s) => {
  const declared = [];
  const importSpecs = [];
  if (ts.isImportDeclaration(s)) {
    const mod = s.moduleSpecifier.text;
    const c = s.importClause;
    if (c?.name) importSpecs.push({ name: c.name.text, kind: 'default', text: c.name.text, mod });
    if (c?.namedBindings) {
      if (ts.isNamespaceImport(c.namedBindings))
        importSpecs.push({ name: c.namedBindings.name.text, kind: 'ns', text: `* as ${c.namedBindings.name.text}`, mod });
      else for (const e of c.namedBindings.elements) importSpecs.push({ name: e.name.text, kind: 'named', text: e.getText(sf), mod });
    }
    declared.push(...importSpecs.map((i) => i.name));
  } else if (ts.isFunctionDeclaration(s) || ts.isClassDeclaration(s)) {
    if (s.name) declared.push(s.name.text);
  } else if (ts.isVariableStatement(s)) {
    const collect = (n) => {
      if (ts.isIdentifier(n)) declared.push(n.text);
      else if (ts.isObjectBindingPattern(n) || ts.isArrayBindingPattern(n))
        for (const el of n.elements) if (!ts.isOmittedExpression(el)) collect(el.name);
    };
    for (const d of s.declarationList.declarations) collect(d.name);
  }
  return {
    s,
    start: lineOf(s.getStart(sf)),
    end: lineOf(s.getEnd()),
    declared,
    importSpecs,
    exported: !!s.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword),
    isImport: ts.isImportDeclaration(s),
    isLet: ts.isVariableStatement(s) && !(s.declarationList.flags & ts.NodeFlags.Const),
  };
});
const owner = new Map();
for (const st of stmts) for (const n of st.declared) owner.set(n, st);

const ASSIGN_FIRST = ts.SyntaxKind.FirstAssignment;
const ASSIGN_LAST = ts.SyntaxKind.LastAssignment;
/** Top-level names a node references (approximate: skips property names and keys), and the ones it assigns. */
function refs(node) {
  const out = new Set();
  const assigned = new Set();
  const visit = (n) => {
    if (ts.isIdentifier(n) && owner.has(n.text)) {
      const p = n.parent;
      const isName =
        (ts.isPropertyAccessExpression(p) && p.name === n) ||
        (ts.isPropertyAssignment(p) && p.name === n) ||
        (ts.isMethodDeclaration(p) && p.name === n) ||
        (ts.isPropertyDeclaration(p) && p.name === n) ||
        (ts.isBindingElement(p) && p.propertyName === n) ||
        ts.isImportSpecifier(p) ||
        ts.isExportSpecifier(p) ||
        ts.isLabeledStatement(p) ||
        ts.isBreakStatement(p) ||
        ts.isContinueStatement(p);
      if (!isName) {
        out.add(n.text);
        if (ts.isBinaryExpression(p) && p.left === n && p.operatorToken.kind >= ASSIGN_FIRST && p.operatorToken.kind <= ASSIGN_LAST)
          assigned.add(n.text);
        if ((ts.isPrefixUnaryExpression(p) || ts.isPostfixUnaryExpression(p)) && (p.operator === ts.SyntaxKind.PlusPlusToken || p.operator === ts.SyntaxKind.MinusMinusToken))
          assigned.add(n.text);
      }
    }
    ts.forEachChild(n, visit);
  };
  visit(node);
  return { out, assigned };
}

function parseRanges(args) {
  return args.map((r) => {
    const [a, b] = r.split(':').map(Number);
    if (!Number.isInteger(a) || !Number.isInteger(b) || a > b) throw new Error(`bad range ${r} (want start:end)`);
    return [a, b];
  });
}

// --- deps -------------------------------------------------------------------------------------
function deps(ranges) {
  const inside = stmts.filter((st) => inRanges(ranges, st.start) && !st.isImport);
  const outside = stmts.filter((st) => !inRanges(ranges, st.start));
  const names = new Set(inside.flatMap((st) => st.declared));
  const needs = new Map();
  for (const st of inside)
    for (const n of refs(st.s).out) {
      if (names.has(n) || owner.get(n).isImport) continue;
      (needs.get(n) ?? needs.set(n, []).get(n)).push(st.start);
    }
  const usedOutside = new Set();
  const assignedOutside = new Set();
  for (const st of outside) {
    const { out, assigned } = refs(st.s);
    for (const n of out) if (names.has(n)) usedOutside.add(n);
    for (const n of assigned) if (names.has(n)) assignedOutside.add(n);
  }
  return {
    ranges,
    statements: inside.length,
    cutStatements: stmts.filter((st) => inRanges(ranges, st.start) !== inRanges(ranges, st.end)).map((st) => `${st.start}-${st.end}`),
    importsInRanges: stmts.filter((st) => st.isImport && inRanges(ranges, st.start)).map((st) => st.start),
    needsFromEntry: Object.fromEntries([...needs].map(([n, at]) => [n, { declaredAt: owner.get(n).start, usedAt: at.slice(0, 5) }])),
    usedByEntry: [...usedOutside].sort(),
    lets: inside.filter((st) => st.isLet).map((st) => `${st.start}: ${st.declared.join(', ')}`),
    letsAssignedOutside: [...assignedOutside].sort(),
    importMetaInRanges: src
      .split('\n')
      .map((l, i) => [i + 1, l])
      .filter(([i, l]) => inRanges(ranges, i) && l.includes('import.meta'))
      .map(([i]) => i),
  };
}

// --- move -------------------------------------------------------------------------------------
function relSpec(fromFile, spec) {
  if (!spec.startsWith('.')) return spec; // node: built-ins and npm packages
  const target = posix.normalize(posix.join(posix.dirname(ENTRY), spec));
  const r = posix.relative(posix.dirname(fromFile), target);
  return r.startsWith('.') ? r : `./${r}`;
}

function move(spec) {
  const exportListed = new Set();
  for (const s of sf.statements)
    if (ts.isExportDeclaration(s) && !s.moduleSpecifier && s.exportClause && ts.isNamedExports(s.exportClause))
      for (const e of s.exportClause.elements) exportListed.add((e.propertyName ?? e.name).text);

  const modules = spec.modules.map((m) => ({ ...m, stmts: [], names: new Set() }));
  for (const m of modules) {
    if (existsSync(join(root, m.file))) throw new Error(`${m.file} already exists; move into new modules only`);
    for (const st of stmts) {
      if (!inRanges(m.ranges, st.start)) continue;
      if (st.isImport) throw new Error(`import at line ${st.start} is inside a range of ${m.file}`);
      if (!inRanges(m.ranges, st.end)) throw new Error(`statement ${st.start}-${st.end} is cut by a range end of ${m.file}`);
      m.stmts.push(st);
      for (const n of st.declared) m.names.add(n);
    }
  }
  const moduleOf = new Map();
  for (const m of modules) for (const n of m.names) moduleOf.set(n, m);
  // An importer cannot assign to an imported binding: a moved `let` the entry (or another module)
  // assigns would throw at run time. The owning module must export a setter instead.
  for (const st of stmts) {
    const mine = modules.find((m) => m.stmts.includes(st));
    for (const n of refs(st.s).assigned) {
      const owning = moduleOf.get(n);
      if (owning && owning !== mine)
        throw new Error(`line ${st.start} assigns ${n}, which would move to ${owning.file}; export a setter from the module and call it instead`);
    }
  }

  const importBlock = (fromFile, used) => {
    const byMod = new Map();
    const fromModules = new Map();
    for (const n of [...used].sort()) {
      const o = owner.get(n);
      if (o.isImport) {
        const is = o.importSpecs.find((i) => i.name === n);
        const key = relSpec(fromFile, is.mod);
        const e = byMod.get(key) ?? byMod.set(key, { order: o.start, named: [] }).get(key);
        if (is.kind === 'default') e.default = is.text;
        else if (is.kind === 'ns') e.ns = is.text;
        else e.named.push(is.text);
      } else {
        const m = moduleOf.get(n);
        if (!m) throw new Error(`${fromFile} needs ${n} (line ${o.start}), which stays in the entry; move it too or move less`);
        if (m.file !== fromFile) (fromModules.get(m.file) ?? fromModules.set(m.file, []).get(m.file)).push(n);
      }
    }
    const lines = [];
    for (const [mod, e] of [...byMod].sort((a, b) => a[1].order - b[1].order)) {
      if (e.ns) lines.push(`import ${e.ns} from '${mod}';`);
      const parts = [];
      if (e.default) parts.push(e.default);
      if (e.named.length) parts.push(`{ ${e.named.join(', ')} }`);
      if (parts.length) lines.push(`import ${parts.join(', ')} from '${mod}';`);
    }
    for (const [file, names] of fromModules) lines.push(`import { ${names.join(', ')} } from '${relSpec(fromFile, `./${file}`)}';`);
    return lines;
  };

  const insertions = [];
  for (const m of modules) for (const st of m.stmts) if (!st.exported && st.declared.length) insertions.push([st.s.getStart(sf), 'export ']);
  const slice = (from, to) => {
    let out = '';
    let cur = from;
    for (const [off, text] of insertions.filter(([o]) => o >= from && o < to).sort((a, b) => a[0] - b[0])) {
      out += src.slice(cur, off) + text;
      cur = off;
    }
    return out + src.slice(cur, to);
  };

  for (const m of modules) {
    const used = new Set();
    for (const st of m.stmts) for (const n of refs(st.s).out) if (!m.names.has(n)) used.add(n);
    const body = m.ranges.map(([a, b]) => slice(lineStartOff(a), lineEndOff(b)).replace(/\n+$/, '\n')).join('\n');
    let text = `${m.header.trim()}\n\n${importBlock(m.file, used).join('\n')}\n\n${body.replace(/^\n+/, '')}`;
    for (const [from, to] of m.replace ?? []) {
      if (!text.includes(from)) throw new Error(`${m.file}: replace source not found: ${from}`);
      text = text.replace(from, to);
    }
    mkdirSync(dirname(join(root, m.file)), { recursive: true });
    writeFileSync(join(root, m.file), text);
  }

  // The entry: drop the ranges, then import what it still uses and re-export what it exported.
  const remaining = stmts.filter((st) => !st.isImport && !modules.some((m) => m.stmts.includes(st)));
  const entryUses = new Set();
  for (const st of remaining) for (const n of refs(st.s).out) if (moduleOf.has(n)) entryUses.add(n);
  const entryLines = [];
  for (const m of modules) {
    const uses = [...m.names].filter((n) => entryUses.has(n) || exportListed.has(n)).sort();
    const reexports = [...new Set(m.stmts.filter((st) => st.exported).flatMap((st) => st.declared))].filter((n) => !exportListed.has(n)).sort();
    if (uses.length) entryLines.push(`import { ${uses.join(', ')} } from './${m.file}';`);
    if (reexports.length) entryLines.push(`export { ${reexports.join(', ')} } from './${m.file}';`);
  }
  // Insert after the leading block of imports and `export … from` re-exports.
  let anchor = 0;
  for (const s of sf.statements) {
    if (ts.isImportDeclaration(s) || (ts.isExportDeclaration(s) && s.moduleSpecifier)) anchor = lineOf(s.getEnd());
    else break;
  }
  const removed = modules.flatMap((m) => m.ranges);
  const out = [];
  const lines = src.split('\n');
  for (let i = 1; i <= lines.length; i++) {
    if (!inRanges(removed, i)) out.push(lines[i - 1]);
    if (i === anchor) out.push(...entryLines);
  }
  writeFileSync(entryPath, out.join('\n'));
  const length = out.length - 1;
  return modules.map((m) => ({ file: m.file, statements: m.stmts.length })).concat([{ entryLines: length }]);
}

const [cmd, ...args] = process.argv.slice(2);
try {
  if (cmd === 'deps' && args.length) console.log(JSON.stringify(deps(parseRanges(args)), null, 2));
  else if (cmd === 'move' && args.length === 1) console.log(JSON.stringify(move(JSON.parse(readFileSync(args[0], 'utf8'))), null, 2));
  else {
    console.error('usage: node scripts/split-entry.mjs deps <start:end> ... | move <spec.json>');
    process.exit(2);
  }
} catch (err) {
  console.error(`split-entry: ${err.message}`);
  process.exit(1);
}
