// Issue #505: partial-clone workspaces must support rebase / diff against origin/<base> without
// any lazy (credentialed) blob download inside the sandbox.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawnSync } from 'node:child_process';
import { hydratePartialClone, runHydrateSync, describeHydrate } from './lib/partial-clone.mjs';

const BASE_ENV = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0' };
const run = (cwd, args, env = BASE_ENV) => spawnSync('git', args, { cwd, env, encoding: 'utf8' });
const git = (cwd, ...args) => {
  const r = run(cwd, args);
  if (r.status !== 0) throw new Error(`git ${args.join(' ')}: ${r.stderr}`);
  return r.stdout.trim();
};
const commit = (cwd, file, body, msg) => { writeFileSync(join(cwd, file), body); git(cwd, 'add', '.'); git(cwd, 'commit', '-q', '-m', msg); };

/** Upstream with history; a blob:none single-branch clone of feat; then main advances upstream. */
export function partialFixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'npc-')));
  const up = join(root, 'up');
  git(root, 'init', '-q', '-b', 'main', up);
  git(up, 'config', 'user.email', 'a@b'); git(up, 'config', 'user.name', 'a');
  git(up, 'config', 'uploadpack.allowFilter', 'true'); git(up, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
  commit(up, 'shared.txt', 'line1\nline2\nline3\n', 'c1');
  commit(up, 'big.txt', 'x'.repeat(4000), 'c2');
  git(up, 'checkout', '-q', '-b', 'feat');
  commit(up, 'feat.txt', 'feature\n', 'feat work');
  git(up, 'checkout', '-q', 'main');
  commit(up, 'shared.txt', 'line1 changed\nline2\nline3\n', 'main advances');
  commit(up, 'new-on-main.txt', 'only on main\n', 'main adds a file');
  const ws = join(root, 'ws');
  git(root, 'clone', '-q', '--no-tags', '--filter=blob:none', '--single-branch', '--branch', 'feat', `file://${up}`, ws);
  git(ws, 'config', 'user.email', 'a@b'); git(ws, 'config', 'user.name', 'a');
  return { root, up, ws };
}

const hostRunners = (ws) => ({
  local: (args) => run(ws, args, { ...BASE_ENV, GIT_NO_LAZY_FETCH: '1' }),
  fetch: (args) => run(ws, ['fetch', ...args]),
});
// The sandbox: the promisor remote is unreachable, so ANY lazy fetch (or credential prompt) fails.
const sandbox = (f) => (args) => run(f.ws, ['-c', `url.file:///nonexistent-${process.pid}/.insteadOf=file://${f.up}`, ...args]);

test('hydratePartialClone fetches the base branch and every blob rebase/diff needs', { skip: process.platform === 'win32' }, () => {
  const f = partialFixture();
  try {
    // Without hydration, the sandbox cannot even see origin/main (single-branch clone).
    assert.notEqual(sandbox(f)(['diff', 'origin/main...HEAD']).status, 0);
    // With the base ref but not its blobs, the sandbox diff needs a lazy fetch and fails.
    git(f.ws, 'fetch', '-q', '--no-tags', 'origin', '+refs/heads/main:refs/remotes/origin/main');
    const lazy = sandbox(f)(['diff', 'HEAD', 'origin/main']);
    assert.notEqual(lazy.status, 0, 'the sandbox must not be able to lazy-fetch');
    const r = runHydrateSync(hydratePartialClone({ base: 'main', fetchBase: true }), hostRunners(f.ws));
    assert.deepEqual(r.errors, [], describeHydrate(r));
    assert.ok(r.missing > 0 && r.fetched === r.missing, describeHydrate(r));
    assert.equal(r.tips.length, 3); // HEAD, origin/main, merge base
    const sb = sandbox(f);
    const diff = sb(['diff', '--stat', 'origin/main...HEAD']);
    assert.equal(diff.status, 0, diff.stderr);
    assert.match(diff.stdout, /feat\.txt/);
    const both = sb(['diff', 'HEAD', 'origin/main']);
    assert.equal(both.status, 0, both.stderr);
    assert.match(both.stdout, /line1 changed/);
    const rebase = sb(['rebase', 'origin/main']);
    assert.equal(rebase.status, 0, rebase.stderr);
    assert.equal(git(f.ws, 'show', 'HEAD:shared.txt'), 'line1 changed\nline2\nline3');
    // Idempotent: nothing is missing any more.
    const again = runHydrateSync(hydratePartialClone({ base: 'main', fetchBase: true }), hostRunners(f.ws));
    assert.equal(again.missing, 0);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('hydratePartialClone skips a full clone and reports fetch failures', () => {
  const steps = [];
  const full = runHydrateSync(hydratePartialClone({ base: 'main' }), { local: (a) => { steps.push(a); return { status: 1, stdout: '' }; }, fetch: () => assert.fail('no fetch') });
  assert.equal(full.skipped, 'not a partial clone');
  assert.equal(steps.length, 1);
  const answers = new Map([
    ['config', { status: 0, stdout: 'true\n' }],
    ['rev-parse', { status: 0, stdout: 'a'.repeat(40) + '\n' }],
    ['merge-base', { status: 0, stdout: 'a'.repeat(40) + '\n' }],
    ['rev-list', { status: 0, stdout: `?${'b'.repeat(40)}\n${'c'.repeat(40)}\n?${'d'.repeat(40)}\n` }],
  ]);
  const fetched = [];
  const r = runHydrateSync(hydratePartialClone({ base: 'main', chunk: 1 }), {
    local: (a) => answers.get(a[0]),
    fetch: (a) => { fetched.push(a); return fetched.length === 1 ? { status: 0 } : { status: 128, stderr: 'fatal: boom\n' }; },
  });
  assert.equal(r.missing, 2);
  assert.equal(r.fetched, 1);
  assert.deepEqual(fetched.map((a) => a[a.length - 1]), ['b'.repeat(40), 'd'.repeat(40)]);
  assert.match(describeHydrate(r), /1\/2 missing blob\(s\).*fatal: boom/);
  // A base that could be read as an option is never used.
  const opt = runHydrateSync(hydratePartialClone({ base: '--upload-pack=x', fetchBase: true }), { local: (a) => (a[0] === 'config' ? { status: 0, stdout: 'true' } : { status: 1 }), fetch: () => assert.fail('no fetch') });
  assert.deepEqual(opt.tips, []);
});
