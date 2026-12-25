// Issue #787: a leftover git stash must not count as stranded commits.
import '../test-support/hermetic-service.mjs';
import '../test-support/hermetic-state-home.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { provisionRepo } from './provision.mjs';
import { finalizeGit } from './finalize.mjs';
import { shouldPreserveRunDir } from './agent-pr.mjs';
import { listStashEntries, uncoveredStashes } from './stash-strays.mjs';

const gitOk = spawnSync('git', ['--version']).status === 0;
const g = (args, cwd) => {
  const r = spawnSync('git', [...ID, ...args], { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')} failed: ${r.stderr || r.stdout}`);
  return (r.stdout || '').trim();
};
const ID = ['-c', 'user.name=nano', '-c', 'user.email=nano@example.com'];
const commit = (dir, file, text, msg) => { writeFileSync(join(dir, file), text); g(['add', '-A'], dir); g(['commit', '-q', '-m', msg], dir); return g(['rev-parse', 'HEAD'], dir); };

function setup() {
  const root = mkdtempSync(join(tmpdir(), 'nano-stash-'));
  const src = join(root, 'src'); mkdirSync(src);
  g(['init', '-q', src]); g(['checkout', '-q', '-B', 'main'], src);
  commit(src, 'README.md', '# seed\n', 'seed');
  const origin = join(root, 'origin.git');
  g(['clone', '-q', '--bare', src, origin]);
  const envelope = {
    schemaVersion: 1,
    repository: { provider: 'github', url: origin, submodules: false },
    branch: { base: 'main', create: 'feat/work', push: true },
    setup: { commands: [], env: {}, secretRefs: [] },
    task: { allowPr: false },
  };
  const prov = provisionRepo({ envelope, token: null, runDir: mkdtempSync(join(root, 'run-')) });
  return { root, origin, envelope, prov, ws: prov.workspaceDir };
}

test('stash, apply, commit → pushed, nothing stranded, workspace not kept', { skip: !gitOk }, () => {
  const { root, origin, envelope, prov, ws } = setup();
  try {
    writeFileSync(join(ws, 'README.md'), '# fixed\n');
    g(['stash', '-q'], ws); g(['stash', 'apply', '-q'], ws);
    g(['commit', '-q', '-am', 'fix'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, undefined, JSON.stringify(out));
    assert.equal(out.pushed, true);
    assert.equal(out.leftoverStashes, undefined);
    assert.equal(shouldPreserveRunDir(out), false);
    assert.equal(g(['rev-parse', 'refs/heads/feat/work'], origin), g(['rev-parse', 'HEAD'], ws));
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('stash with untracked files, applied and committed → pushed', { skip: !gitOk }, () => {
  const { root, envelope, prov, ws } = setup();
  try {
    writeFileSync(join(ws, 'README.md'), '# fixed\n');
    writeFileSync(join(ws, 'new.txt'), 'new\n');
    g(['stash', '-q', '-u'], ws); g(['stash', 'apply', '-q'], ws);
    g(['add', '-A'], ws); g(['commit', '-q', '-m', 'fix'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, undefined, JSON.stringify(out));
    assert.equal(out.pushed, true);
    assert.equal(out.leftoverStashes, undefined);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('stash whose changes are not committed → pushed but reported and workspace kept', { skip: !gitOk }, () => {
  const { root, envelope, prov, ws } = setup();
  try {
    commit(ws, 'work.txt', 'work\n', 'work');
    writeFileSync(join(ws, 'extra.txt'), 'lost?\n');
    g(['stash', '-q', '-u'], ws);
    const stash = g(['rev-parse', 'refs/stash'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, JSON.stringify(out));
    assert.deepEqual(out.leftoverStashes, [stash]);
    assert.equal(shouldPreserveRunDir(out), true);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('stash made on a real stranded detached commit → still refused', { skip: !gitOk }, () => {
  const { root, envelope, prov, ws } = setup();
  try {
    commit(ws, 'work.txt', 'work\n', 'work');
    g(['checkout', '-q', '--detach'], ws);
    const stray = commit(ws, 'stray.txt', 'stray\n', 'stray');
    writeFileSync(join(ws, 'stray.txt'), 'more\n');
    g(['stash', '-q'], ws);
    g(['checkout', '-q', 'feat/work'], ws);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true, JSON.stringify(out));
    assert.ok(out.strandedCommits.includes(stray));
    assert.ok(!out.strandedCommits.includes(g(['rev-parse', 'refs/stash'], ws)));
  } finally { rmSync(root, { recursive: true, force: true }); }
});

// Direct checks of what counts as "covered" by the pushed branch (no push involved).
function stashed(prepare) {
  const ws = mkdtempSync(join(tmpdir(), 'nano-stash-unit-'));
  try {
    g(['init', '-q', ws]); g(['checkout', '-q', '-B', 'main'], ws);
    commit(ws, 'work.txt', 'work\n', 'seed');
    prepare(ws);
    const git = (args) => spawnSync('git', args, { cwd: ws, encoding: 'utf8' });
    const { ok, entries } = listStashEntries(git);
    assert.equal(ok, true);
    assert.equal(entries.length, 1);
    return uncoveredStashes(git, entries, 'refs/heads/main').length;
  } finally { rmSync(ws, { recursive: true, force: true }); }
}

// Names git C-quotes, or would read as pathspec magic, must not look "covered".
for (const name of ['café.txt', ':(top)odd.txt', 'tab\there.txt']) {
  for (const tracked of [false, true]) {
    test(`${tracked ? 'tracked' : 'untracked'} ${JSON.stringify(name)}: stash kept until committed`, { skip: !gitOk || process.platform === 'win32' }, () => {
      const stash = (ws) => {
        if (tracked) commit(ws, name, 'old\n', 'add');
        writeFileSync(join(ws, name), 'lost?\n');
        g(['stash', '-q', '-u'], ws);
      };
      assert.equal(stashed(stash), 1);
      assert.equal(stashed((ws) => { stash(ws); commit(ws, name, 'lost?\n', 'apply'); }), 0);
    });
  }
}

test('a change only in the index is kept; a staged version the worktree replaced is not', { skip: !gitOk }, () => {
  const stash = (ws, worktree) => {
    writeFileSync(join(ws, 'work.txt'), 'staged\n'); g(['add', 'work.txt'], ws);
    writeFileSync(join(ws, 'work.txt'), worktree);
    g(['stash', '-q'], ws);
  };
  assert.equal(stashed((ws) => stash(ws, 'work\n')), 1);
  assert.equal(stashed((ws) => { stash(ws, 'final\n'); commit(ws, 'work.txt', 'final\n', 'final'); }), 0);
});

test('stash scan: only a clean missing-ref exit means "no stash"; other failures are not ok', () => {
  assert.deepEqual(listStashEntries(() => ({ status: 1, stdout: '' })), { ok: true, entries: [] });
  for (const r of [{ status: 128, signal: 'SIGTERM' }, { status: null }, { status: 1, timedOut: true }, { status: 128 }]) {
    assert.equal(listStashEntries(() => ({ stdout: '', ...r })).ok, false, JSON.stringify(r));
  }
});

test('stash coverage compares bounded literal pathspec batches with --quiet, never a whole-tree list', () => {
  const calls = [];
  const names = Array.from({ length: 450 }, (_, i) => `f${i}`);
  const git = (args) => {
    calls.push(args);
    if (args.includes('ls-tree')) return { status: 0, stdout: names.join('\0') };
    if (args.includes('diff-tree') && args.includes('--name-only')) return { status: 0, stdout: '' };
    return { status: 0, stdout: '' };
  };
  assert.deepEqual(uncoveredStashes(git, [{ sha: 's', parents: ['b', 'i', 'u'] }], 'refs/heads/w'), []);
  const quiet = calls.filter((a) => a.includes('--quiet'));
  assert.equal(quiet.length, 3);
  for (const a of quiet) assert.ok(a.slice(a.indexOf('--') + 1).every((p) => p.startsWith(':(literal)')) && a.length < 220);
  assert.ok(!calls.some((a) => a.includes('diff-tree') && a.includes('--name-only') && a[a.length - 1] === 'refs/heads/w'));
});

test('a failed or differing --quiet batch is "not covered"', () => {
  const mk = (st) => (args) => (args.includes('ls-tree') ? { status: 0, stdout: 'a' } : args.includes('--quiet') ? st : { status: 0, stdout: '' });
  assert.deepEqual(uncoveredStashes(mk({ status: 1 }), [{ sha: 's', parents: ['b', 'i', 'u'] }], 'r'), ['s']);
  assert.deepEqual(uncoveredStashes(mk({ status: 128 }), [{ sha: 's', parents: ['b', 'i', 'u'] }], 'r'), ['s']);
});

test('every coverage git call disables literal pathspecs; every diff is config-independent plumbing', () => {
  const calls = [];
  const git = (args) => { calls.push(args); return args.includes('ls-tree') ? { status: 0, stdout: 'a' } : { status: 0, stdout: 'a' }; };
  uncoveredStashes(git, [{ sha: 's', parents: ['b', 'i', 'u'] }], 'r');
  assert.ok(calls.some((a) => a.includes('diff-tree')));
  for (const a of calls) {
    assert.equal(a[0], '--no-literal-pathspecs');
    assert.ok(['diff-tree', 'ls-tree'].includes(a[1]), a.join(' '));
    if (a[1] === 'diff-tree') for (const f of ['-r', '--no-textconv', '--no-ext-diff', '--ignore-submodules=none']) assert.ok(a.includes(f), a.join(' '));
  }
});

test('a lossily decoded (non-UTF-8) path name is "not covered"', () => {
  const git = (args) => ({ status: 0, stdout: args.includes('ls-tree') ? 'bad\uFFFD.txt' : '' });
  assert.deepEqual(uncoveredStashes(git, [{ sha: 's', parents: ['b', 'i', 'u'] }], 'r'), ['s']);
});

test('inherited GIT_LITERAL_PATHSPECS=1 and a planted textconv driver: uncommitted stash still kept, driver never runs', { skip: !gitOk || process.platform === 'win32' }, () => {
  const ws = mkdtempSync(join(tmpdir(), 'nano-stash-drv-'));
  try {
    g(['init', '-q', ws]); g(['checkout', '-q', '-B', 'main'], ws);
    commit(ws, 'work.txt', 'work\n', 'seed');
    const marker = join(ws, '.git', 'pwned');
    writeFileSync(join(ws, '.git', 'info', 'attributes'), '* diff=evil\n');
    g(['config', 'diff.evil.textconv', `sh -c 'touch ${marker}; cat "$1"' -`], ws);
    writeFileSync(join(ws, 'extra.txt'), 'lost?\n');
    g(['stash', '-q', '-u'], ws);
    const git = (args) => spawnSync('git', args, { cwd: ws, encoding: 'utf8', env: { ...process.env, GIT_LITERAL_PATHSPECS: '1' } });
    const { entries } = listStashEntries(git);
    assert.equal(uncoveredStashes(git, entries, 'refs/heads/main').length, 1);
    assert.equal(spawnSync('test', ['-e', marker]).status, 1, 'textconv driver ran on the host');
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

// Every place git reads a submodule "ignore" setting from; none may hide a stashed pointer update.
const gitmodules = (ws, extra = '') => writeFileSync(join(ws, '.gitmodules'), `[submodule "sub"]\n\tpath = sub\n\turl = ./sub\n${extra}`);
const IGNORE_SUBMODULES = {
  'diff.ignoreSubmodules': (ws) => g(['config', 'diff.ignoreSubmodules', 'all'], ws),
  'submodule.<name>.ignore': (ws) => { gitmodules(ws); g(['config', 'submodule.sub.ignore', 'all'], ws); },
  '.gitmodules ignore': (ws) => gitmodules(ws, '\tignore = all\n'),
};
for (const [name, ignore] of Object.entries(IGNORE_SUBMODULES)) {
  test(`staged submodule-pointer update with ${name}=all: stash kept until committed`, { skip: !gitOk }, () => {
    const point = (ws, digit) => g(['update-index', '--add', '--cacheinfo', `160000,${digit.repeat(40)},sub`], ws);
    const stash = (ws) => {
      mkdirSync(join(ws, 'sub'));
      point(ws, '1'); g(['commit', '-q', '-m', 'add sub'], ws);
      // git makes no stash entry for a pointer-only change, so pair it with a file change (committed below).
      writeFileSync(join(ws, 'work.txt'), 'final\n');
      point(ws, '2'); g(['stash', '-q'], ws);
      writeFileSync(join(ws, 'work.txt'), 'final\n');
      g(['commit', '-q', '-m', 'final', 'work.txt'], ws);
    };
    assert.equal(stashed((ws) => { stash(ws); ignore(ws); }), 1);
    assert.equal(stashed((ws) => { stash(ws); point(ws, '2'); g(['commit', '-q', '-m', 'bump sub'], ws); ignore(ws); }), 0);
  });
}

test('leftoverStashes is forwarded into io.nanobpm.agentResult', async () => {
  const { buildResultEnvelope } = await import('./agent-payload.mjs');
  assert.deepEqual(buildResultEnvelope({ ok: true }, { sandbox: 'none', git: { leftoverStashes: ['abc'] } }).leftoverStashes, ['abc']);
  assert.equal(buildResultEnvelope({ ok: true }, { sandbox: 'none', git: {} }).leftoverStashes, undefined);
});
