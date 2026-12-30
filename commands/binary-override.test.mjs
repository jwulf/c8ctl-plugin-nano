// Issue #807: a server binary override ("nano set bin" / NANOBPMN_BINARY) whose file is gone must be
// reported as such, not as a missing platform package. Drives the real `nano` command in a child
// process: NODE_PATH supplies a fake installed platform package, and only npm is stubbed.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { platformForHost } from '../lib/platforms.mjs';

const ENTRY = new URL('../c8ctl-plugin.js', import.meta.url).href;
const NOT_INSTALLED = /not installed for this platform/;
const REINSTALL = /sync plugin|reinstall/i;

const DRIVER = `
const print = (m) => console.log(m);
globalThis.c8ctl = {
  getLogger: () => ({ info: print, warn: print, error: print, debug() {} }),
  npm: ({ args }) => {
    if (args[0] === 'view') {
      if (process.env.TEST_LATEST === 'offline') throw new Error('offline');
      return { stdout: process.env.TEST_LATEST };
    }
    if (args[0] === 'root') return { stdout: process.env.TEST_NPM_ROOT };
    console.log('npm ' + args.join(' '));
  },
};
globalThis.fetch = async () => { throw new Error('no network in tests'); };
const { commands } = await import(${JSON.stringify(ENTRY)});
const nano = commands.nano.handler ?? commands.nano;
const args = JSON.parse(process.env.TEST_ARGS);
await nano(args, args.includes('--check') ? { check: true } : {});
`;

function run(t, args, { bin, envBin, installed = true, latest = '0.0.0', npmRoot = '/nonexistent' } = {}) {
  const home = mkdtempSync(join(tmpdir(), 'nano-override-'));
  t.after(() => rmSync(home, { recursive: true, force: true }));
  const modules = join(home, 'modules');
  if (installed) {
    const p = platformForHost();
    const dir = join(modules, p.pkg);
    mkdirSync(dir, { recursive: true });
    writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: p.pkg, version: '1.0.0' }));
    writeFileSync(join(dir, p.bin), '#!/bin/sh\necho 1.0.0\n', { mode: 0o755 });
  }
  if (bin) writeFileSync(join(home, 'config.json'), JSON.stringify({ binary: bin }));
  const env = {
    ...process.env,
    C8CTL_NANO_HOME: home,
    NANOBPMN_REPO: join(home, 'no-repo'),
    NODE_PATH: modules,
    NO_UPDATE_NOTIFIER: '1',
    TEST_ARGS: JSON.stringify(args),
    TEST_LATEST: latest,
    TEST_NPM_ROOT: npmRoot,
  };
  delete env.NANOBPMN_BINARY;
  if (envBin) env.NANOBPMN_BINARY = envBin;
  const res = spawnSync(process.execPath, ['--input-type=module', '-e', DRIVER], { env, encoding: 'utf8', timeout: 60000 });
  assert.equal(res.status, 0, res.stderr);
  return res.stdout;
}

const GONE = join(tmpdir(), 'nano-807-deleted', 'server');
const OVERRIDES = [
  { name: 'configured bin', opts: { bin: GONE }, from: /nano set bin/, remedy: /c8ctl nano unset bin/ },
  { name: 'NANOBPMN_BINARY', opts: { envBin: GONE }, from: /from NANOBPMN_BINARY/, remedy: /Unset or correct the NANOBPMN_BINARY/ },
];

function assertOverrideReported(out, { from, remedy }) {
  assert.ok(out.includes(`Binary not found at ${GONE}`), out);
  assert.match(out, from);
  assert.match(out, remedy);
  assert.doesNotMatch(out, NOT_INSTALLED);
  assert.doesNotMatch(out, REINSTALL);
}

for (const o of OVERRIDES) {
  for (const args of [['update'], ['update', '--check']]) {
    for (const latest of ['0.0.0', '999.0.0', 'offline']) {
      test(`${args.join(' ')} names a missing ${o.name} (npm latest: ${latest})`, (t) => {
        assertOverrideReported(run(t, args, { ...o.opts, latest }), o);
      });
    }
  }

  test(`update that installs a release still reports a missing ${o.name} afterwards`, (t) => {
    const npmRoot = dirname(dirname(fileURLToPath(import.meta.url)));
    const out = run(t, ['update'], { ...o.opts, latest: '999.0.0', npmRoot });
    assert.match(out, /npm install -g/);
    const after = out.slice(out.indexOf('Updated to v999.0.0'));
    assert.ok(after.includes(GONE), out);
    assert.match(after, o.remedy);
    assert.doesNotMatch(after, /use the new server binary/);
  });

  test(`config marks a missing ${o.name}`, (t) => {
    const out = run(t, ['config'], o.opts);
    assert.ok(out.includes(`MISSING: no file at ${GONE}`), out);
    assert.match(out, o.remedy);
  });
}

test('update keeps the reinstall advice when no override is set and no binary is found', (t) => {
  const out = run(t, ['update', '--check'], { installed: false });
  assert.match(out, /nano server: not installed for this platform/);
  assert.match(out, /Plugin is current, but the nano server binary is not installed for this platform\./);
  assert.match(out, /c8ctl sync plugin/);
});

test('with the platform package installed and no override, nothing is reported missing', (t) => {
  assert.match(run(t, ['update', '--check']), /Already on the latest release/);
  assert.doesNotMatch(run(t, ['config']), /MISSING/);
});

test('config does not mark a configured binary that exists', (t) => {
  const out = run(t, ['config'], { bin: process.execPath });
  assert.ok(out.includes(process.execPath));
  assert.doesNotMatch(out, /MISSING/);
});

test('unset bin does not advise a reinstall while NANOBPMN_BINARY points to a missing file', (t) => {
  const out = run(t, ['unset', 'bin'], { bin: GONE, envBin: GONE });
  assert.match(out, /Cleared custom binary override/);
  assert.match(out, /Unset or correct the NANOBPMN_BINARY/);
  assert.doesNotMatch(out, REINSTALL);
});
