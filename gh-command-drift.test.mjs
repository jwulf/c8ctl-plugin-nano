// Issue #455: the broker's built-in gh command table must match the installed gh.
import test from 'node:test';
import assert from 'node:assert/strict';
import { parseGhHelpCommands, ghCommandDrift, ghHelp } from './gh-command-drift.mjs';
import { evaluateGhPolicy, buildGhScope, GH_COMMAND_TABLE } from './gh-broker.mjs';

const TOP = `Work seamlessly with GitHub from the command line.

USAGE
  gh <command> <subcommand> [flags]

CORE COMMANDS
  issue:         Manage issues
  pr:            Manage pull requests

EXTENSION COMMANDS
  aw:            Extension aw

ALIAS COMMANDS
  co:            Alias for "pr checkout"

ADDITIONAL COMMANDS
  alias:         Create command shortcuts
  api:           Make an authenticated GitHub API request
  newthing:      Something gh added

HELP TOPICS
  environment:   Environment variables that can be used with gh

FLAGS
  --version   Show gh version
`;

test('#455 parseGhHelpCommands reads built-in sections only', () => {
  assert.deepEqual(parseGhHelpCommands(TOP), ['issue', 'pr', 'alias', 'api', 'newthing']);
  assert.deepEqual(parseGhHelpCommands('GENERAL COMMANDS\n  create:  x\nTARGETED COMMANDS\n  view:    y\n\nFLAGS\n  -R, --repo x\n'), ['create', 'view']);
});

test('#455 ghCommandDrift reports commands, subcommands and nested leaves the table lacks', () => {
  const pages = {
    '': TOP,
    issue: 'GENERAL COMMANDS\n  create: x\n  brandnew: y\n',
    pr: 'TARGETED COMMANDS\n  view: x\n',
  };
  const d = ghCommandDrift({ help: (p) => pages[p.join(' ')] ?? '' });
  assert.equal(d.available, true);
  assert.deepEqual(d.missing, ['issue brandnew', 'newthing']);
  const nested = ghCommandDrift({ help: (p) => ({ '': 'CORE COMMANDS\n  repo: x\n', repo: 'GENERAL COMMANDS\n  autolink: x\n', 'repo autolink': 'AVAILABLE COMMANDS\n  list: x\n  frob: y\n' })[p.join(' ')] ?? '' });
  assert.deepEqual(nested.missing, ['repo autolink frob']);
  assert.deepEqual(ghCommandDrift({ help: () => null }), { available: false, missing: [] });
});

test('#455 every table command path is ALLOWed or denied with a reason other than "not a built-in"', () => {
  const scope = buildGhScope({ primaryUrl: 'https://github.com/acme/app' });
  const paths = [];
  for (const cmd of GH_COMMAND_TABLE.builtins) {
    const subs = GH_COMMAND_TABLE.subcommands[cmd];
    if (!subs || GH_COMMAND_TABLE.leaves.has(cmd)) { paths.push([cmd]); continue; }
    for (const sub of subs) {
      const leaves = GH_COMMAND_TABLE.nested[`${cmd} ${sub}`];
      if (leaves) for (const l of leaves) paths.push([cmd, sub, l]); else paths.push([cmd, sub]);
    }
  }
  for (const p of paths) {
    const d = evaluateGhPolicy([...p, '-R', 'acme/app'], scope, {});
    assert.doesNotMatch(String(d.reason), /not a built-in/, p.join(' '));
  }
});

// Runs against the real gh when one is installed; CI sets NANO_GH_DRIFT_REQUIRED=1 so a missing
// gh fails instead of skipping. A failure here means a gh release added built-ins: add them to
// GH_BUILTINS / GH_SUBCOMMANDS / GH_NESTED in gh-broker.mjs (and DENIED when they touch host files).
const required = process.env.NANO_GH_DRIFT_REQUIRED === '1';
// Outside CI an unreadable help page (no gh, or a gh broker refusing a group) skips; CI fails instead.
const drift = ghHelp([]) == null ? { available: false, missing: [] } : ghCommandDrift();
test('#455 built-in command table matches the installed gh', { skip: !required && !drift.available ? 'gh not installed or its help is not fully readable' : false }, () => {
  const d = drift;
  assert.equal(d.available, true, 'gh is not installed or `gh help` failed');
  assert.deepEqual(d.missing, [], `gh built-ins missing from the broker table: ${d.missing.join(', ')}`);
});

test('#455 review: failed group/subcommand help is unavailable; unlisted nested children are drift', () => {
  const top = 'CORE COMMANDS\n  repo: x\n';
  assert.equal(ghCommandDrift({ help: (p) => (p.length === 0 ? top : null) }).available, false);
  assert.equal(ghCommandDrift({ help: (p) => (p.length <= 1 ? (p.length ? 'GENERAL COMMANDS\n  view: x\n' : top) : null) }).available, false);
  const d = ghCommandDrift({ help: (p) => ({ '': top, repo: 'GENERAL COMMANDS\n  view: x\n', 'repo view': 'AVAILABLE COMMANDS\n  child: y\n' })[p.join(' ')] ?? '' });
  assert.deepEqual(d.missing, ['repo view child']);
});
