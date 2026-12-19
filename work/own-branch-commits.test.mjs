// Issue #481: a recovered PR's title/body come only from the branch's own commits.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { commitMessagesOf, ownBranchCommitsOf } from './agent-pr.mjs';
import { buildRecoveredPrContent } from '../recovered-pr.mjs';

const env = { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com', GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' };

test('a branch that merged main: only its own commits feed the recovered PR', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  const startSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: own work\n\nCloses #9');
  git('checkout', '-q', 'main');
  commit('c', 'feat: upstream change\n\nCloses #1');
  git('update-ref', 'refs/remotes/origin/main', 'HEAD');
  git('checkout', '-q', 'feat/x');
  git('merge', '-q', '--no-edit', 'main');
  commit('d', 'fix: own follow-up');

  // startSha..HEAD (the old source) includes the upstream commit and the merge.
  const naive = git('rev-list', `${startSha}..HEAD`).split('\n');
  assert.equal(naive.length, 4);

  const own = ownBranchCommitsOf(dir, env, { base: 'main', startSha });
  const msgs = commitMessagesOf(dir, env, own);
  assert.deepEqual(msgs.map((m) => m.subject), ['feat: own work', 'fix: own follow-up']);
  const content = buildRecoveredPrContent({ commits: msgs, succeeded: true });
  assert.equal(content.title, 'feat: own work');
  assert.doesNotMatch(content.body, /upstream|#1\b|Merge/);
  assert.match(content.body, /Closes #9/);
});

test('falls back to the given list when nothing can be excluded', () => {
  assert.deepEqual(ownBranchCommitsOf('/nonexistent', process.env, { fallback: ['a'] }), ['a']);
});

test('walks the pushed tip, not HEAD, when HEAD was left on the base', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  const startSha = git('rev-parse', 'HEAD');
  git('update-ref', 'refs/remotes/origin/main', 'HEAD');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: own work');
  const tip = git('rev-parse', 'HEAD');
  git('checkout', '-q', 'main');
  assert.deepEqual(ownBranchCommitsOf(dir, env, { base: 'main', startSha }), []);
  const own = ownBranchCommitsOf(dir, env, { base: 'main', startSha, tip });
  assert.deepEqual(commitMessagesOf(dir, env, own).map((m) => m.subject), ['feat: own work']);
});

test('an expired deadline returns the fallback without running git', () => {
  assert.deepEqual(ownBranchCommitsOf(process.cwd(), process.env, { base: 'main', startSha: 'x', fallback: ['f'], deadline: Date.now() - 1 }), ['f']);
});

test('single-branch clone without a base ref: the fetched base sha excludes upstream merged via FETCH_HEAD', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-sb-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: prior work');
  const startSha = git('rev-parse', 'HEAD');
  commit('c', 'feat: own work\n\nCloses #9');
  git('checkout', '-q', 'main');
  commit('u1', 'feat: upstream one\n\nCloses #1');
  commit('u2', 'feat: upstream two');
  const baseSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', 'feat/x');
  git('merge', '-q', '--no-edit', baseSha);
  git('branch', '-q', '-D', 'main'); // no refs/heads/main nor refs/remotes/origin/main
  // #698: without baseSha nothing resolves, so only the first-parent chain is walked.
  const noBase = ownBranchCommitsOf(dir, env, { base: 'main', startSha });
  assert.deepEqual(commitMessagesOf(dir, env, noBase).map((m) => m.subject), ['feat: own work']);
  const own = ownBranchCommitsOf(dir, env, { base: 'main', baseSha, startSha });
  assert.deepEqual(commitMessagesOf(dir, env, own).map((m) => m.subject), ['feat: own work']);
  // A malformed baseSha is ignored, never passed to git as an option.
  assert.equal(ownBranchCommitsOf(dir, env, { base: 'main', baseSha: '--all', startSha }).length, 1);
});

test('base equal to the pushed work branch still yields the branch own commits', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  const startSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: own work');
  commit('c', 'fix: follow-up');
  const tip = git('rev-parse', 'HEAD');
  git('update-ref', 'refs/remotes/origin/feat/x', tip);
  const fallback = git('rev-list', '--reverse', `${startSha}..HEAD`).split('\n');
  const own = ownBranchCommitsOf(dir, env, { base: 'feat/x', workBranch: 'feat/x', startSha, tip, fallback });
  assert.deepEqual(commitMessagesOf(dir, env, own).map((m) => m.subject), ['feat: own work', 'fix: follow-up']);
});

test('no origin/main and no baseSha still yields non-empty commits (merges dropped)', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'trunk');
  commit('a', 'chore: initial');
  const startSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: own work');
  git('checkout', '-q', 'trunk');
  commit('c', 'chore: side');
  git('checkout', '-q', 'feat/x');
  git('merge', '-q', '--no-edit', 'trunk');
  const tip = git('rev-parse', 'HEAD');
  git('update-ref', 'refs/remotes/origin/feat/x', tip);
  const fallback = git('rev-list', '--reverse', 'HEAD~1..HEAD', 'HEAD~2..HEAD').split('\n').filter(Boolean);
  const own = ownBranchCommitsOf(dir, env, { base: 'main', workBranch: 'feat/x', startSha, tip, fallback });
  assert.ok(own.length > 0);
  assert.deepEqual(commitMessagesOf(dir, env, own).map((m) => m.subject).filter((s) => /^Merge/.test(s)), []);
});

test('a run that only merged the base keeps the empty scan (no upstream commits leak back)', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: earlier own work');
  const startSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', 'main');
  commit('c', 'feat: upstream closes #1');
  git('update-ref', 'refs/remotes/origin/main', git('rev-parse', 'HEAD'));
  git('checkout', '-q', 'feat/x');
  git('merge', '-q', '--no-edit', 'main');
  const tip = git('rev-parse', 'HEAD');
  const fallback = git('rev-list', '--reverse', `${startSha}..HEAD`).split('\n').filter(Boolean);
  assert.ok(fallback.length >= 2);
  assert.deepEqual(ownBranchCommitsOf(dir, env, { base: 'main', startSha, tip, fallback }), []);
});

test('a branch that only fast-forwarded to an advanced main keeps the empty scan', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  const startSha = git('rev-parse', 'HEAD');
  commit('u', 'feat: upstream\n\nCloses #1');
  git('update-ref', 'refs/remotes/origin/main', git('rev-parse', 'HEAD'));
  git('checkout', '-q', '-b', 'feat/x');
  const tip = git('rev-parse', 'HEAD');
  git('update-ref', 'refs/remotes/origin/feat/x', tip);
  const fallback = git('rev-list', '--reverse', `${startSha}..HEAD`).split('\n').filter(Boolean);
  assert.equal(fallback.length, 1);
  assert.deepEqual(ownBranchCommitsOf(dir, env, { base: 'main', workBranch: 'feat/x', startSha, tip, fallback }), []);
  assert.deepEqual(ownBranchCommitsOf(dir, env, { base: 'main', baseSha: git('rev-parse', 'origin/main'), workBranch: 'feat/x', startSha, tip, fallback }), []);
});

test('isolatedHostFetch never writes through a planted .git/FETCH_HEAD symlink', async (t) => {
  const { isolatedHostFetch } = await import('./finalize.mjs');
  const { runGit } = await import('./git-exec.mjs');
  const { symlinkSync, readFileSync } = await import('node:fs');
  const root = mkdtempSync(join(tmpdir(), 'iso-fetch-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const up = join(root, 'up'); const dir = join(root, 'ws');
  const g = (cwd, ...a) => execFileSync('git', a, { cwd, env, encoding: 'utf8' }).trim();
  execFileSync('git', ['init', '-q', '-b', 'main', up], { env });
  writeFileSync(join(up, 'a'), 'a'); g(up, 'add', 'a'); g(up, 'commit', '-q', '-m', 'a');
  const upSha = g(up, 'rev-parse', 'HEAD');
  execFileSync('git', ['clone', '-q', up, dir], { env });
  const victim = join(root, 'victim'); writeFileSync(victim, 'keep');
  rmSync(join(dir, '.git', 'FETCH_HEAD'), { force: true });
  symlinkSync(victim, join(dir, '.git', 'FETCH_HEAD'));
  const r = isolatedHostFetch(runGit, ['fetch', '--no-tags', '--end-of-options', 'origin', 'refs/heads/main'], { cwd: dir, env, timeoutMs: 20000 });
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.sha, upSha);
  assert.equal(readFileSync(victim, 'utf8'), 'keep');
});

test('isolatedHostFetch shares one deadline across its probes and the fetch', async () => {
  const { isolatedHostFetch } = await import('./finalize.mjs');
  const seen = [];
  let now = 1_000_000; const realNow = Date.now; Date.now = () => now;
  try {
    // Each probe "takes" 400ms of a 1000ms budget: later calls must get less, then none.
    const fake = (args, { timeoutMs }) => { seen.push({ args, timeoutMs }); now += 400; return { status: 0, stdout: '/nonexistent\n', stderr: '' }; };
    const r = isolatedHostFetch(fake, ['fetch', 'origin'], { cwd: undefined, env: {}, timeoutMs: 1000 });
    assert.equal(seen[0].timeoutMs, 1000);
    for (let i = 1; i < seen.length; i++) assert.ok(seen[i].timeoutMs < seen[i - 1].timeoutMs, JSON.stringify(seen));
    assert.ok(!seen.some((c) => c.args[0] === 'fetch'), 'the fetch must not run once the deadline has passed');
    assert.equal(r.status, 1);
  } finally { Date.now = realNow; }
});

test('no origin/main, local main moved to the feature tip: a valid baseSha still yields own commits', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'own-commits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
  const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
  git('init', '-q', '-b', 'main');
  commit('a', 'chore: initial');
  const baseSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', '-b', 'feat/x');
  commit('b', 'feat: own work');
  commit('c', 'fix: own follow-up');
  git('update-ref', 'refs/heads/main', 'HEAD'); // agent fast-forwarded local main to the tip
  const own = ownBranchCommitsOf(dir, env, { base: 'main', baseSha, workBranch: 'feat/x' });
  assert.deepEqual(commitMessagesOf(dir, env, own).map((m) => m.subject), ['feat: own work', 'fix: own follow-up']);
});

test('recovery base fetch: only origin/<base> suppresses it, never a local base branch', async () => {
  const { hasRemoteBaseRef } = await import('./finalize.mjs');
  const seen = [];
  const fake = (refs) => (args) => { seen.push(args.at(-1)); return { status: refs.some((r) => args.at(-1) === `${r}^{commit}`) ? 0 : 1 }; };
  assert.equal(hasRemoteBaseRef(fake(['refs/heads/main']), 'main', {}), false);
  assert.equal(hasRemoteBaseRef(fake(['refs/remotes/origin/main']), 'main', {}), true);
  assert.ok(seen.every((r) => !r.startsWith('refs/heads/')));
});

// #698: a tag checkout with no resolvable base that merged main.
for (const originHead of ['absent', 'present', 'stale']) {
  const withOriginHead = originHead !== 'absent';
  test(`tag checkout that merged main, no base (origin/HEAD ${originHead}): upstream excluded`, (t) => {
    const dir = mkdtempSync(join(tmpdir(), 'own-commits-tag-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8' }).trim();
    const commit = (f, msg) => { writeFileSync(join(dir, f), msg); git('add', f); git('commit', '-q', '-m', msg); };
    git('init', '-q', '-b', 'main');
    commit('a', 'chore: initial');
    git('tag', 'v1');
    commit('c', 'feat: upstream change\n\nCloses #1');
    if (withOriginHead) {
      git('update-ref', 'refs/remotes/origin/main', 'HEAD');
      git('symbolic-ref', 'refs/remotes/origin/HEAD', 'refs/remotes/origin/main');
    }
    // Stale: upstream moved on after the clone-time origin/HEAD and is merged via FETCH_HEAD.
    if (originHead === 'stale') commit('e', 'feat: newer upstream\n\nCloses #2');
    git('checkout', '-q', '-b', 'feat/x', 'v1');
    const startSha = git('rev-parse', 'HEAD');
    commit('b', 'feat: own work\n\nCloses #9');
    git('merge', '-q', '--no-edit', 'main');
    commit('d', 'fix: own follow-up');
    const own = ownBranchCommitsOf(dir, env, { startSha });
    assert.deepEqual(commitMessagesOf(dir, env, own).map((m) => m.subject), ['feat: own work', 'fix: own follow-up']);
  });
}
