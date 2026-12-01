// Issue #388: macOS state home / agent-runs must not contain whitespace.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, symlinkSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { resolveDarwinStateLayout, agentRunsWhitespaceWarning } from './c8ctl-plugin.js';

function fakeHome(t) {
  const home = mkdtempSync(join(tmpdir(), 'nano-388-'));
  t.after(() => rmSync(home, { recursive: true, force: true }));
  return home;
}
const legacyOf = (h) => join(h, 'Library', 'Application Support', 'c8ctl-nano');
const freshOf = (h) => join(h, '.local', 'share', 'c8ctl-nano');

test('#388 fresh macOS install: state home and agent-runs are space-free', (t) => {
  const home = fakeHome(t);
  const l = resolveDarwinStateLayout({ env: {}, home });
  assert.equal(l.stateHome, freshOf(home));
  assert.equal(l.runsRoot, join(freshOf(home), 'agent-runs'));
  assert.equal(l.legacy, false);
  assert.doesNotMatch(l.runsRoot.slice(home.length), /\s/);
});

test('#388 XDG_DATA_HOME is honoured on macOS', (t) => {
  const home = fakeHome(t);
  const l = resolveDarwinStateLayout({ env: { XDG_DATA_HOME: join(home, 'xdg') }, home });
  assert.equal(l.stateHome, join(home, 'xdg', 'c8ctl-nano'));
});

test('#388 legacy-only install keeps its state but runs agents in a space-free dir', (t) => {
  const home = fakeHome(t);
  mkdirSync(legacyOf(home), { recursive: true });
  const l = resolveDarwinStateLayout({ env: {}, home });
  assert.equal(l.legacy, true);
  assert.equal(l.stateHome, legacyOf(home), 'hires/fleet/config stay where they are');
  assert.equal(l.runsRoot, join(home, '.local', 'share', 'c8ctl-nano-agent-runs'));
  assert.doesNotMatch(l.runsRoot.slice(home.length), /\s/);
  // Creating the runs dir must not flip the next resolution away from legacy state.
  mkdirSync(l.runsRoot, { recursive: true });
  assert.equal(resolveDarwinStateLayout({ env: {}, home }).stateHome, legacyOf(home));
  assert.equal(existsSync(freshOf(home)), false);
});

test('#388 legacy path symlinked to the new home is treated as the same dir', (t) => {
  const home = fakeHome(t);
  mkdirSync(freshOf(home), { recursive: true });
  mkdirSync(join(home, 'Library', 'Application Support'), { recursive: true });
  symlinkSync(freshOf(home), legacyOf(home));
  const l = resolveDarwinStateLayout({ env: {}, home });
  assert.equal(l.stateHome, legacyOf(home), 'literal legacy path keeps the service label hash stable');
  assert.equal(l.runsRoot, join(freshOf(home), 'agent-runs'));
  assert.doesNotMatch(l.runsRoot.slice(home.length), /\s/);
});

test('#388 symlink check works even if the new home is only reachable via the link', () => {
  const home = join(tmpdir(), 'h');
  const l = resolveDarwinStateLayout({
    env: {}, home,
    exists: (p) => p === legacyOf(home),
    realpath: () => '/same',
  });
  assert.equal(l.stateHome, legacyOf(home));
  assert.equal(l.runsRoot, join(freshOf(home), 'agent-runs'));
});

test('#388 LaunchAgent env forwards XDG_DATA_HOME so service and CLI agree', async () => {
  const mod = await import('./c8ctl-plugin.js');
  assert.equal(mod.supervisorServiceEnv({ XDG_DATA_HOME: '/x/data' }).XDG_DATA_HOME, '/x/data');
});

test('#388 whitespace warning names the path and C8CTL_NANO_HOME', () => {
  assert.equal(agentRunsWhitespaceWarning('/Users/x/.local/share/c8ctl-nano/agent-runs'), null);
  const w = agentRunsWhitespaceWarning('/Users/x/Library/Application Support/c8ctl-nano/agent-runs');
  assert.match(w, /Application Support\/c8ctl-nano\/agent-runs/);
  assert.match(w, /C8CTL_NANO_HOME/);
});

test('#388 C8CTL_NANO_HOME override drives agent-runs (and the warning)', async () => {
  const mod = await import('./c8ctl-plugin.js');
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = '/tmp/with space/home';
  try {
    assert.equal(mod.agentRunsRoot(), join('/tmp/with space/home', 'agent-runs'));
    assert.match(mod.agentRunsWhitespaceWarning(), /with space/);
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
  }
});
