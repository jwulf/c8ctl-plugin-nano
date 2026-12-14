// Source of the supervisor area for source-scan tests: the entry plus every supervisor/js module
// (split step 5 moved the daemon, client and command out of c8ctl-plugin.js).
import { readFileSync, readdirSync } from 'node:fs';

const root = new URL('../', import.meta.url);

export function supervisorSource() {
  // Original order in the entry, then any module added later.
  const order = ['status.mjs', 'state.mjs', 'daemon.mjs', 'client.mjs', 'lifecycle.mjs', 'command.mjs', 'service.mjs', 'service-anchor.mjs'];
  const rest = readdirSync(new URL('supervisor/js/', root)).filter((f) => f.endsWith('.mjs') && !order.includes(f)).sort();
  const mods = [...order, ...rest];
  // Split step 6 moved the workforce command (a daemon-starting path) to commands/.
  return ['c8ctl-plugin.js', ...mods.map((f) => `supervisor/js/${f}`), 'commands/workforce.mjs']
    .map((f) => readFileSync(new URL(f, root), 'utf8'))
    .join('\n');
}
