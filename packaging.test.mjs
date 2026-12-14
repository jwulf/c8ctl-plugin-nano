// Guard against the packaging footgun that shipped a broken plugin (v1.54.0): a sidecar the
// monolith imports (`supervisor-log-ring.mjs`, #185) was omitted from `package.json` `files`, so
// npm never published it and the plugin died at load with ERR_MODULE_NOT_FOUND — c8ctl then silently
// drops the plugin and `c8ctl nano` reports "Unknown command: nano". Every local module reachable
// from a published entry MUST itself be published. This walks the local relative-import graph from
// the entry points and asserts each hop is in `files` and exists on disk.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, existsSync, statSync, readdirSync } from 'node:fs';
import { dirname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const pkg = JSON.parse(readFileSync(join(here, 'package.json'), 'utf8'));
// `files` may list files or directories (npm publishes a directory recursively). The module split
// publishes whole module directories (`lib/`, …), so a file counts as published when it is listed
// itself or sits under a listed directory.
const fileEntries = pkg.files.map((f) => f.replace(/^\.\//, ''));
const dirEntries = fileEntries
  .filter((f) => existsSync(join(here, f)) && statSync(join(here, f)).isDirectory())
  .map((f) => (f.endsWith('/') ? f : `${f}/`));
const isPublished = (rel) => fileEntries.includes(rel) || dirEntries.some((d) => rel.startsWith(d));
// Code files a listed directory contributes, so their imports are crawled too.
const dirCode = dirEntries.flatMap((d) =>
  readdirSync(join(here, d), { recursive: true })
    .map((name) => `${d}${String(name).replace(/\\/g, '/')}`)
    .filter((rel) => /\.(mjs|js)$/.test(rel) && !/\.test\.mjs$/.test(rel)),
);

// Every `from './x'`, bare `import './x'`, and dynamic `import('./x')` of a LOCAL relative module.
const IMPORT_RE = /(?:from|import)\s*\(?\s*["'](\.[^"']+)["']/g;

function localImports(src) {
  const out = [];
  for (const m of src.matchAll(IMPORT_RE)) out.push(m[1]);
  return out;
}

test('every local module reachable from a published entry is itself published', () => {
  // Seed the crawl with the runtime entry plus any published sidecar (so a sidecar-to-sidecar
  // import is covered too). Only `.js`/`.mjs`/`.json` files are code we must publish.
  const seeds = [pkg.main, ...pkg.files, ...dirCode].filter((f) => /\.(mjs|js)$/.test(f));
  const seen = new Set();
  const queue = [...new Set(seeds)];
  const missingFromFiles = [];
  const missingOnDisk = [];

  while (queue.length) {
    const rel = queue.shift();
    if (seen.has(rel)) continue;
    seen.add(rel);
    const abs = join(here, rel);
    // a missing declared entry is asserted below; a missing import was already recorded
    // in missingOnDisk when its importer pushed it, so nothing slips through here
    if (!existsSync(abs)) continue;
    for (const spec of localImports(readFileSync(abs, 'utf8'))) {
      // package.json#files paths are POSIX, but join/normalize emit backslashes on
      // Windows — fold them so the whitelist match doesn't false-fail there
      const target = normalize(join(dirname(rel), spec))
        .replace(/\\/g, '/')
        .replace(/^\.\//, '');
      if (!/\.(mjs|js|json)$/.test(target)) continue; // skip dir/extensionless (none today)
      if (!isPublished(target)) missingFromFiles.push({ importedBy: rel, target });
      if (!existsSync(join(here, target))) missingOnDisk.push({ importedBy: rel, target });
      if (/\.(mjs|js)$/.test(target)) queue.push(target);
    }
  }

  // npm silently drops absent `files` entries, so a stale whitelist ships a broken
  // package even when nothing imports the missing file — assert every declared entry exists
  const declaredMissingOnDisk = [...new Set([pkg.main, ...pkg.files])].filter(
    (f) => !existsSync(join(here, f)),
  );

  assert.deepEqual(
    declaredMissingOnDisk,
    [],
    `Declared package.json entry/ies missing on disk (npm would silently drop them from the tarball):\n${declaredMissingOnDisk
      .map((x) => `  ${x}`)
      .join('\n')}`,
  );
  // The entry point itself must be in the `files` allowlist, or npm omits it from the tarball —
  // the same footgun as above, but for `main`: a future `main` change that forgets `files` would
  // ship a package with no entry point, yet nothing above catches it (crawl seeds ⊇ main).
  const mainRel = pkg.main.replace(/^\.\//, '');
  assert.ok(
    isPublished(mainRel),
    `package.json "main" (${pkg.main}) is missing from the "files" allowlist — npm would omit the plugin entry point from the published tarball`,
  );
  assert.deepEqual(
    missingFromFiles,
    [],
    `Imported local module(s) missing from package.json "files" (npm would drop them, breaking plugin load):\n${missingFromFiles
      .map((x) => `  ${x.target} (imported by ${x.importedBy})`)
      .join('\n')}`,
  );
  assert.deepEqual(
    missingOnDisk,
    [],
    `Imported local module(s) not found on disk:\n${missingOnDisk
      .map((x) => `  ${x.target} (imported by ${x.importedBy})`)
      .join('\n')}`,
  );
});
