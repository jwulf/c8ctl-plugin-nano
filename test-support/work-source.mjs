// Source of the work harness for source-scan tests: the entry plus every work/ module
// (split step 7 moved the harness base layer out of c8ctl-plugin.js).
import { readFileSync, readdirSync } from 'node:fs';

const root = new URL('../', import.meta.url);

export function workSource() {
  const mods = readdirSync(new URL('work/', root)).filter((f) => f.endsWith('.mjs') && !f.endsWith('.test.mjs')).sort();
  return ['c8ctl-plugin.js', ...mods.map((f) => `work/${f}`)]
    .map((f) => readFileSync(new URL(f, root), 'utf8'))
    .join('\n');
}
