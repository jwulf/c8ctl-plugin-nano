// Issue #455: keep the broker's built-in gh command table in sync with the installed gh.
// The broker fails closed on any command path missing from its table (correct for aliases and
// extensions), so a gh release that adds a built-in would silently deny valid agent commands.
// `ghCommandDrift` reads `gh help` / `gh <group> --help` and reports every built-in the table lacks.
import { execFileSync } from 'node:child_process';
import { GH_COMMAND_TABLE } from './gh-broker.mjs';

/** Help sections that list operator aliases, extensions or topics, not built-in commands. */
const NON_BUILTIN_SECTIONS = /^(EXTENSION COMMANDS|ALIAS COMMANDS|HELP TOPICS)$/;

/** Command names listed in a gh help text (`  name:  description` under a `... COMMANDS` heading). */
export function parseGhHelpCommands(text) {
  const names = [];
  let inCommands = false;
  for (const line of String(text).split(/\r?\n/)) {
    if (/^[A-Z][A-Z -]*$/.test(line.trim()) && !line.startsWith(' ')) {
      const h = line.trim();
      inCommands = /COMMANDS$/.test(h) && !NON_BUILTIN_SECTIONS.test(h);
      continue;
    }
    const m = inCommands && /^ {2}([a-z][a-z0-9-]*):/.exec(line);
    if (m) names.push(m[1]);
  }
  return names;
}

/** Run the installed gh's help for a command path; null when gh is missing or fails. */
export function ghHelp(path, { ghBin = 'gh', run = execFileSync } = {}) {
  try {
    return run(ghBin, path.length ? [...path, '--help'] : ['help'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 15000, env: { ...process.env, GH_PROMPT_DISABLED: '1', NO_COLOR: '1' } });
  } catch { return null; }
}

/**
 * Compare the table with the installed gh. Returns `{ available, missing }`: `missing` lists every
 * built-in command path gh offers that the broker table lacks (top level, group subcommands and
 * nested leaves). Paths the table knows but this gh lacks (older gh) are not drift.
 */
export function ghCommandDrift({ help = (p) => ghHelp(p), table = GH_COMMAND_TABLE } = {}) {
  const top = help([]);
  if (top == null) return { available: false, missing: [] };
  const missing = [];
  for (const cmd of parseGhHelpCommands(top)) {
    if (cmd === 'help' || cmd === 'version') continue;
    if (table.denied?.has(cmd)) continue; // denied whole (alias, extension, copilot): no table entry needed
    if (!table.builtins.has(cmd)) { missing.push(cmd); continue; }
    const subs = table.subcommands[cmd];
    if (table.leaves.has(cmd) || !subs) continue; // wholly denied groups (codespace, skill) need no list
    const groupHelp = help([cmd]);
    if (groupHelp == null) return { available: false, missing }; // a partial inspection must never pass
    for (const sub of parseGhHelpCommands(groupHelp)) {
      if (!subs.includes(sub)) { missing.push(`${cmd} ${sub}`); continue; }
      const subHelp = help([cmd, sub]);
      if (subHelp == null) return { available: false, missing };
      // A subcommand exposing children with no nested entry is drift too (compare against []).
      const leaves = table.nested[`${cmd} ${sub}`] || [];
      for (const leaf of parseGhHelpCommands(subHelp)) if (!leaves.includes(leaf)) missing.push(`${cmd} ${sub} ${leaf}`);
    }
  }
  return { available: true, missing };
}
