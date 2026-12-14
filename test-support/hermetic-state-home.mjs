// Hermetic plugin state home for tests that reach readConfig() or other state
// under the state home (issue https://github.com/jwulf/c8ctl-plugin-nano/issues/499).
//
// Import this (side-effect import) before the code under test runs. It points
// C8CTL_NANO_HOME at a fresh, empty temp directory for the whole test file, so
// a real config.json on the machine (any nwf worker host) can never leak a token
// or URL into a test, and restores the previous value and removes the directory
// when the file's tests finish.
import { after } from 'node:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const prev = process.env.C8CTL_NANO_HOME;
const home = mkdtempSync(join(tmpdir(), 'c8ctl-nano-home-'));
process.env.C8CTL_NANO_HOME = home;

export const HERMETIC_STATE_HOME = home;

after(() => {
  if (prev === undefined) delete process.env.C8CTL_NANO_HOME;
  else process.env.C8CTL_NANO_HOME = prev;
  rmSync(home, { recursive: true, force: true });
});
