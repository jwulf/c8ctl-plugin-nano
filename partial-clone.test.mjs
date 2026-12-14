// Issue #505: partial-clone workspaces must support rebase / diff against origin/<base> without
// any lazy (credentialed) blob download inside the sandbox.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawnSync } from 'node:child_process';
import { hydratePartialClone, runHydrateSync, describeHydrate, redactUrlUserinfo, brokeredFetchAndHydrate } from './lib/partial-clone.mjs';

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

test('#505 review: multi-commit rebase hydrates intermediate blob versions of the branch commits', { skip: process.platform === 'win32' }, () => {
  const f = partialFixture();
  try {
    // Two feature commits on the same file: the first version lives in neither HEAD nor the base.
    commit(f.up, 'x.txt', 'v0\n', 'x on main base'); // main has x.txt too (conflict-free: feat edits it later)
    git(f.up, 'checkout', '-q', 'feat');
    commit(f.up, 'multi.txt', 'v1\n', 'f1'); commit(f.up, 'multi.txt', 'v2\n', 'f2');
    git(f.up, 'checkout', '-q', 'main');
    rmSync(f.ws, { recursive: true, force: true });
    git(f.root, 'clone', '-q', '--no-tags', '--filter=blob:none', '--single-branch', '--branch', 'feat', `file://${f.up}`, f.ws);
    git(f.ws, 'config', 'user.email', 'a@b'); git(f.ws, 'config', 'user.name', 'a');
    const r = runHydrateSync(hydratePartialClone({ base: 'main', fetchBase: true }), hostRunners(f.ws));
    assert.deepEqual(r.errors, [], describeHydrate(r));
    const v1 = git(f.ws, 'rev-parse', 'HEAD~1:multi.txt');
    assert.equal(run(f.ws, ['cat-file', '-e', v1], { ...BASE_ENV, GIT_NO_LAZY_FETCH: '1' }).status, 0, 'intermediate blob hydrated');
    const rebase = sandbox(f)(['rebase', 'origin/main']);
    assert.equal(rebase.status, 0, rebase.stderr);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#505 review: blobs are fetched from the given remote; the base only from origin; extra refs are hydrated', () => {
  const sha = (c) => c.repeat(40);
  const local = (a) => {
    if (a[0] === 'config') return { status: 0, stdout: 'true' };
    if (a[0] === 'rev-parse') return { status: 0, stdout: a[3].startsWith('HEAD') ? sha('a') : a[3].startsWith('refs/remotes') ? sha('e') : sha('f') };
    if (a[0] === 'merge-base') return { status: 0, stdout: sha('a') };
    if (a[0] === 'rev-list') return { status: 0, stdout: `?${sha('b')}\n` };
    return { status: 1 };
  };
  const fetched = [];
  const r = runHydrateSync(hydratePartialClone({ base: 'main', fetchBase: true, remote: 'fork', refs: [sha('f')] }), { local, fetch: (a) => { fetched.push(a); return { status: 0 }; } });
  assert.ok(r.tips.includes(sha('f')));
  assert.equal(fetched.length, 1);
  assert.ok(fetched[0].includes('fork') && !fetched[0].includes('origin'));
});

test('#505 review: fetchRefspecDestinations / fetchedTips read refspec destinations and FETCH_HEAD', async () => {
  const { fetchRefspecDestinations, fetchedTips } = await import('./lib/partial-clone.mjs');
  assert.deepEqual(fetchRefspecDestinations(['--no-tags', 'origin', '+refs/pull/1/head:refs/remotes/origin/pr1', 'main']), ['refs/remotes/origin/pr1']);
  const dir = mkdtempSync(join(tmpdir(), 'nfh-'));
  try {
    const fh = join(dir, 'FETCH_HEAD');
    writeFileSync(fh, `${'1'.repeat(40)}\t\tbranch 'x' of github.com:a/b\n${'2'.repeat(40)}\tnot-for-merge\tref\n`);
    const tips = await fetchedTips(['origin', 'refs/pull/1/head'], async () => ({ status: 0, stdout: fh }));
    assert.deepEqual(tips, ['1'.repeat(40), '2'.repeat(40)]);
    assert.deepEqual(await fetchedTips(['--no-write-fetch-head', 'origin'], async () => assert.fail('no read')), []);
    // last option wins (#505 review r11): re-enabled FETCH_HEAD is read; through the broker too
    assert.deepEqual(await fetchedTips(['--no-write-fetch-head', '--write-fetch-head', 'origin'], async () => ({ status: 0, stdout: fh })), ['1'.repeat(40), '2'.repeat(40)]);
    assert.deepEqual(await fetchedTips(['--write-fetch-head', '--no-write-fetch-head', 'origin'], async () => assert.fail('no read')), []);
    let readFh = false;
    await brokeredFetchAndHydrate({ fetchArgs: ['--no-write-fetch-head', '--write-fetch-head', 'origin'], fetch: async () => ({ status: 0, stdout: '', stderr: '' }),
      local: async (a) => { if (a.includes('--git-path')) { readFh = true; return { status: 0, stdout: fh }; } return a[0] === 'config' ? { status: 0, stdout: 'true' } : a[0] === 'rev-parse' ? { status: 0, stdout: 'a'.repeat(40) } : { status: 0, stdout: '' }; } });
    assert.ok(readFh, 'FETCH_HEAD read after --no-write-fetch-head --write-fetch-head');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#505 review r2: an upstream file edited twice keeps its intermediate blob for rebase patch detection', { skip: process.platform === 'win32' }, () => {
  const f = partialFixture();
  try {
    commit(f.up, 'twice.txt', 'u1\n', 'u1'); commit(f.up, 'twice.txt', 'u2\n', 'u2');
    const r = runHydrateSync(hydratePartialClone({ base: 'main', fetchBase: true }), hostRunners(f.ws));
    assert.deepEqual(r.errors, [], describeHydrate(r));
    const u1 = git(f.ws, 'rev-parse', 'origin/main~1:twice.txt');
    assert.equal(run(f.ws, ['cat-file', '-e', u1], { ...BASE_ENV, GIT_NO_LAZY_FETCH: '1' }).status, 0, 'upstream intermediate blob hydrated');
    const rebase = sandbox(f)(['rebase', 'origin/main']);
    assert.equal(rebase.status, 0, rebase.stderr);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#505 review r2: hydration diagnostics strip URL userinfo (every scheme)', () => {
  assert.equal(redactUrlUserinfo('fatal: https://x:SECRET@github.com/o/r and ssh://u:P@h/x'), 'fatal: https://***@github.com/o/r and ssh://***@h/x');
  const local = (a) => (a[0] === 'config' ? { status: 0, stdout: 'true' } : a[0] === 'rev-parse' ? { status: 0, stdout: 'a'.repeat(40) } : { status: 0, stdout: `?${'b'.repeat(40)}\n` });
  const r = runHydrateSync(hydratePartialClone({}), { local, fetch: () => ({ status: 1, stderr: "fatal: unable to access 'https://tok:SECRET@github.com/o/r/'\n" }) });
  assert.ok(!describeHydrate(r).includes('SECRET'), describeHydrate(r));
});

test('#505 review r2: `git fetch -n` (--no-tags) is a real fetch and is hydrated; --dry-run is not', async () => {
  for (const [args, want] of [[['-n', 'origin'], true], [['--dry-run', 'origin'], false], [['--dry-run', '--no-dry-run', 'origin'], true], [['--no-dry-run', '--dry-run', 'origin'], false]]) {
    let listed = false;
    const local = async (a) => { if (a[0] === 'rev-list') listed = true; return a[0] === 'config' ? { status: 0, stdout: 'true' } : a[0] === 'rev-parse' ? { status: 0, stdout: 'a'.repeat(40) } : { status: 0, stdout: '' }; };
    await brokeredFetchAndHydrate({ fetchArgs: args, fetch: async () => ({ status: 0, stdout: '', stderr: '' }), local });
    assert.equal(listed, want, args.join(' '));
  }
});

test('#505 review r3: brokered fetch + FETCH_HEAD read + hydration are serialized per workspace', async () => {
  const events = [];
  let release;
  const gate = new Promise((r) => { release = r; });
  const mk = (id, wait) => brokeredFetchAndHydrate({
    fetchArgs: ['origin'], serialKey: '/ws',
    fetch: async () => { events.push(`fetch-${id}`); if (wait) await gate; return { status: 0, stdout: '', stderr: '' }; },
    local: async (a) => { events.push(`local-${id}`); return a[0] === 'config' ? { status: 0, stdout: 'true' } : { status: 1, stdout: '' }; },
  });
  const a = mk('a', true);
  const b = mk('b', false);
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(events, ['fetch-a'], 'b waits for a');
  release();
  await Promise.all([a, b]);
  const firstB = events.indexOf('fetch-b');
  assert.ok(events.slice(0, firstB).every((e) => e.endsWith('-a')) && events.slice(firstB).every((e) => e.endsWith('-b')), events.join(','));
});

test('#505 review r3: a failed serialized fetch does not wedge the next one', async () => {
  const bad = brokeredFetchAndHydrate({ fetchArgs: ['origin'], serialKey: '/ws2', fetch: async () => { throw new Error('boom'); }, local: async () => ({ status: 1 }) });
  await assert.rejects(bad, /boom/);
  const ok = await brokeredFetchAndHydrate({ fetchArgs: ['origin'], serialKey: '/ws2', fetch: async () => ({ status: 3 }), local: async () => ({ status: 1 }) });
  assert.equal(ok.status, 3);
});
