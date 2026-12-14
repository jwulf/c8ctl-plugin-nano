// Issue #437: a failed publish must leave the release re-runnable.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { publishPackages, isTransientPublishError } from './scripts/publish-platform-packages.mjs';
import { cleanupOrphanTags, pushRepoOf } from './scripts/release-cleanup-tag.mjs';

const quiet = { log() {}, warn() {} };
const TLOG = 'npm error code TLOG_CREATE_ENTRY_ERROR\nnpm error error creating tlog entry - (500) internal error';

function fakeRegistry(packages, failFor = () => null) {
  const registry = new Set();
  const calls = [];
  const npm = (args, opts = {}) => {
    if (args[0] === 'view') {
      if (registry.has(args[1])) return '1.0.0';
      throw new Error('E404');
    }
    const pkg = packages.find((p) => p.dir === opts.cwd).pkg;
    calls.push(pkg);
    const fail = failFor(pkg, calls.filter((c) => c === pkg).length);
    if (fail) throw Object.assign(new Error('publish failed'), { stderr: fail });
    registry.add(`${pkg}@1.0.0`);
    return '';
  };
  return { registry, calls, npm };
}

function pkgs() {
  const root = mkdtempSync(join(tmpdir(), 'rel-'));
  return ['a', 'b', 'c', 'root'].map((n) => {
    const dir = join(root, n);
    mkdirSync(dir);
    return { pkg: n, dir };
  });
}

const base = { version: '1.0.0', getAuth: async () => ({ mode: 'ambient' }), sleep: async () => {}, log: quiet };

test('classifies Sigstore/Rekor 5xx as transient', () => {
  assert.ok(isTransientPublishError(TLOG));
  assert.ok(!isTransientPublishError('npm error code E403 forbidden'));
});

test('retries a transient Sigstore failure then succeeds', async () => {
  const packages = pkgs();
  const reg = fakeRegistry(packages, (pkg, n) => (pkg === 'b' && n < 3 ? TLOG : null));
  const r = await publishPackages({ ...base, packages, npm: reg.npm });
  assert.deepEqual(r.published, ['a', 'b', 'c', 'root']);
  assert.equal(reg.calls.filter((c) => c === 'b').length, 3);
});

test('mid-publish failure is resumable: re-run publishes only the missing packages', async () => {
  const packages = pkgs();
  let outage = true;
  const reg = fakeRegistry(packages, (pkg) => (outage && pkg === 'c' ? TLOG : null));
  await assert.rejects(publishPackages({ ...base, packages, npm: reg.npm, attempts: 2 }));
  assert.deepEqual([...reg.registry].sort(), ['a@1.0.0', 'b@1.0.0']);
  outage = false;
  reg.calls.length = 0;
  const r = await publishPackages({ ...base, packages, npm: reg.npm });
  assert.deepEqual(r.skipped, ['a', 'b']);
  assert.deepEqual(r.published, ['c', 'root']);
  assert.deepEqual(reg.calls, ['c', 'root']);
});

test('failed publish: orphan tag is deleted so HEAD is re-releasable; released tags are kept', () => {
  const dir = mkdtempSync(join(tmpdir(), 'reltag-'));
  const g = (cwd, ...a) => execFileSync('git', a, { cwd, encoding: 'utf8', stdio: 'pipe' }).trim();
  const remote = join(dir, 'remote.git');
  const work = join(dir, 'work');
  g(dir, 'init', '-q', '--bare', remote);
  g(dir, 'init', '-q', work);
  g(work, 'config', 'user.email', 't@t');
  g(work, 'config', 'user.name', 't');
  writeFileSync(join(work, 'f'), '1');
  g(work, 'add', '.');
  g(work, 'commit', '-qm', 'one');
  g(work, 'tag', 'v1.0.0');
  writeFileSync(join(work, 'f'), '2');
  g(work, 'commit', '-qam', 'two');
  g(work, 'tag', 'v1.1.0'); // pushed by semantic-release before the failed publish
  g(work, 'remote', 'add', 'origin', remote);
  g(work, 'push', '-q', 'origin', 'HEAD:refs/heads/main', '--tags');

  const deleted = cleanupOrphanTags({ cwd: work, hasRelease: () => false, created: ['v1.1.0'], log: quiet });
  assert.deepEqual(deleted, ['v1.1.0']);
  assert.equal(g(work, 'tag', '--points-at', 'HEAD'), '');
  assert.equal(execFileSync('git', ['--git-dir', remote, 'tag', '--list'], { encoding: 'utf8' }).trim(), 'v1.0.0');
});

test('a tag with a GitHub release at HEAD is never deleted', () => {
  const dir = mkdtempSync(join(tmpdir(), 'reltag2-'));
  const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', stdio: 'pipe' }).trim();
  g('init', '-q');
  g('config', 'user.email', 't@t');
  g('config', 'user.name', 't');
  g('commit', '-q', '--allow-empty', '-m', 'x');
  g('tag', 'v2.0.0');
  assert.deepEqual(cleanupOrphanTags({ cwd: dir, hasRelease: () => true, created: ['v2.0.0'], log: quiet }), []);
  assert.equal(g('tag', '--points-at', 'HEAD'), 'v2.0.0');
});

test('root is held back when a platform package lacks a Trusted Publisher', async () => {
  const packages = pkgs();
  const reg = fakeRegistry(packages);
  const getAuth = async (pkg) => (pkg === 'b' ? { mode: 'missing' } : { mode: 'ambient' });
  const r = await publishPackages({ ...base, packages, npm: reg.npm, getAuth, holdLast: true });
  assert.deepEqual(r.missingTrustedPublisher, ['b']);
  assert.deepEqual(reg.calls, ['a', 'c']);
  assert.ok(!reg.registry.has('root@1.0.0'));
});

test('publish forwards the dist-tag (stable channels must not move latest)', async () => {
  const packages = pkgs().slice(0, 1);
  const seen = [];
  const npm = (args) => {
    if (args[0] === 'view') throw new Error('E404');
    seen.push(args);
    return '';
  };
  await publishPackages({ ...base, packages, npm, distTag: '1-stable' });
  assert.deepEqual(seen, [['publish', '--access', 'public', '--tag', '1-stable']]);
});

test('final-attempt transient failure that actually landed counts as published', async () => {
  const packages = pkgs();
  const reg = fakeRegistry(packages);
  const npm = (args, opts) => {
    if (args[0] === 'publish' && opts.cwd === packages[1].dir) {
      reg.registry.add('b@1.0.0'); // landed, but the response was a 5xx
      throw Object.assign(new Error('publish failed'), { stderr: TLOG });
    }
    return reg.npm(args, opts);
  };
  const r = await publishPackages({ ...base, packages, npm, attempts: 1 });
  assert.deepEqual(r.published, ['a', 'b', 'c', 'root']);
});

test('a v* tag that pointed at HEAD before this run is never deleted', () => {
  const dir = mkdtempSync(join(tmpdir(), 'reltag3-'));
  const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', stdio: 'pipe' }).trim();
  g('init', '-q');
  g('config', 'user.email', 't@t');
  g('config', 'user.name', 't');
  g('commit', '-q', '--allow-empty', '-m', 'x');
  g('tag', 'v3.0.0');
  assert.deepEqual(cleanupOrphanTags({ cwd: dir, hasRelease: () => false, created: ['v3.0.0'], preexisting: ['v3.0.0'], log: quiet }), []);
  assert.equal(g('tag', '--points-at', 'HEAD'), 'v3.0.0');
});

test('root spam-detection rejection fails the release (platform ones are deferred)', async () => {
  const packages = pkgs();
  const spam = 'npm error 403 Package name triggered spam detection';
  const { npm } = fakeRegistry(packages, (pkg) => (pkg === 'root' || pkg === 'b' ? spam : null));
  await assert.rejects(publishPackages({ ...base, packages, npm, holdLast: true }));
  const p2 = pkgs();
  const r2 = fakeRegistry(p2, (pkg) => (pkg === 'b' ? spam : null));
  const r = await publishPackages({ ...base, packages: p2, npm: r2.npm });
  assert.deepEqual(r.deferred, ['b']);
});

test('a non-transient retry failure after a landed 5xx counts as published', async () => {
  const packages = pkgs();
  const reg = fakeRegistry(packages);
  let n = 0;
  const npm = (args, opts) => {
    if (args[0] === 'publish' && opts.cwd === packages[1].dir) {
      n++;
      if (n === 1) throw Object.assign(new Error('x'), { stderr: TLOG }); // not visible yet
      reg.registry.add('b@1.0.0');
      throw Object.assign(new Error('x'), { stderr: 'npm error code E403 cannot publish over the previously published versions' });
    }
    return reg.npm(args, opts);
  };
  const r = await publishPackages({ ...base, packages, npm });
  assert.deepEqual(r.published, ['a', 'b', 'c', 'root']);
});

test('hasRelease queries the push destination; only a 404 means no release', async () => {
  const { makeHasRelease, githubRepoOf } = await import('./scripts/release-cleanup-tag.mjs');
  assert.equal(githubRepoOf('https://github.com/o/r.git'), 'o/r');
  assert.equal(githubRepoOf('git@github.com:o/r.git'), 'o/r');
  assert.equal(githubRepoOf('https://example.com/o/r.git'), null);
  const seen = [];
  const page = (rows) => JSON.stringify(rows);
  assert.equal(makeHasRelease('o/r', (a) => { seen.push(a); return page([{ tag_name: 'v1.0.0', draft: true }]); })('v1.0.0'), true);
  assert.deepEqual(seen, [['api', '--hostname', 'github.com', 'repos/o/r/releases?per_page=100&page=1']]);
  assert.equal(makeHasRelease('o/r', () => page([{ tag_name: 'v0.9.0' }]))('v1'), false);
  const full = Array.from({ length: 100 }, (_, i) => ({ tag_name: `x${i}` }));
  assert.equal(makeHasRelease('o/r', (a) => page(a[3].endsWith('page=1') ? full : [{ tag_name: 'v1', draft: true }]))('v1'), true);
  assert.equal(makeHasRelease('o/r', () => { throw new Error('HTTP 404'); })('v1'), true);
  assert.equal(makeHasRelease('o/r', () => 'not json')('v1'), true);
  assert.equal(makeHasRelease('o/r', () => page({ message: 'x' }))('v1'), true);
  assert.equal(makeHasRelease(null, () => '')('v1'), true);
});

test('pushRepoOf uses the push URL, not the fetch URL, and fails safe on several', () => {
  const dir = mkdtempSync(join(tmpdir(), 'push-repo-'));
  execFileSync('git', ['init', '-q'], { cwd: dir });
  execFileSync('git', ['remote', 'add', 'origin', 'https://github.com/a/fetch.git'], { cwd: dir });
  assert.equal(pushRepoOf('origin', dir), 'a/fetch');
  execFileSync('git', ['remote', 'set-url', '--push', 'origin', 'git@github.com:b/push.git'], { cwd: dir });
  assert.equal(pushRepoOf('origin', dir), 'b/push');
  execFileSync('git', ['remote', 'set-url', '--add', '--push', 'origin', 'https://github.com/c/other.git'], { cwd: dir });
  assert.equal(pushRepoOf('origin', dir), null);
  assert.equal(pushRepoOf('nope', dir), null);
});

test('only the tag this run created is deleted, with a lease on its object', async () => {
  const { createdTagsFromLog } = await import('./scripts/release-cleanup-tag.mjs');
  const L = (m) => `[1:02:03 PM] [semantic-release] › ${m}`;
  assert.deepEqual(createdTagsFromLog(`${L('✔  Created tag v1.2.3')}\nother`), ['v1.2.3']);
  // Commit-message text (analyzer scope / raw continuation lines) never nominates a tag.
  assert.deepEqual(createdTagsFromLog('[1:02:03 PM] [semantic-release] [@semantic-release/commit-analyzer] › ℹ  Analyzing commit: Created tag v9.9.9\nThe next release version is 9.9.8\n  Created tag v9.9.7'), []);
  assert.deepEqual(createdTagsFromLog('nothing'), []);
  // Tag pushed but git-notes push failed: no `Created tag`, the pre-push plan still records it.
  assert.deepEqual(createdTagsFromLog(`${L('ℹ  The next release version is 1.2.4')}\n${L('✘  push notes failed')}`), ['v1.2.4']);
  assert.deepEqual(createdTagsFromLog(`${L('ℹ  The next release version is 2.0.0-alpha.1')}\n${L('✔  Created tag v2.0.0-alpha.1')}`), ['v2.0.0-alpha.1']);
  const dir = mkdtempSync(join(tmpdir(), 'reltag4-'));
  const g = (cwd, ...a) => execFileSync('git', a, { cwd, encoding: 'utf8', stdio: 'pipe' }).trim();
  const remote = join(dir, 'remote.git');
  const work = join(dir, 'work');
  g(dir, 'init', '-q', '--bare', remote);
  g(dir, 'init', '-q', work);
  g(work, 'config', 'user.email', 't@t');
  g(work, 'config', 'user.name', 't');
  g(work, 'commit', '-q', '--allow-empty', '-m', 'x');
  g(work, 'tag', 'v5.0.0');
  g(work, 'tag', 'v5.0.0,other'); // someone else's tag at the same commit, with a comma
  g(work, 'remote', 'add', 'origin', remote);
  g(work, 'push', '-q', 'origin', 'HEAD:refs/heads/main', '--tags');
  assert.deepEqual(cleanupOrphanTags({ cwd: work, hasRelease: () => false, created: [], log: quiet }), []);
  // remote tag moved by someone else: the lease refuses the delete
  g(work, 'commit', '-q', '--allow-empty', '-m', 'y');
  g(work, 'push', '-q', '-f', 'origin', 'HEAD:refs/tags/v5.0.0');
  g(work, 'reset', '-q', '--hard', 'HEAD~1');
  assert.deepEqual(cleanupOrphanTags({ cwd: work, hasRelease: () => false, created: ['v5.0.0'], log: quiet }), []);
  g(work, 'push', '-q', '-f', 'origin', 'refs/tags/v5.0.0:refs/tags/v5.0.0');
  assert.deepEqual(cleanupOrphanTags({ cwd: work, hasRelease: () => false, created: ['v5.0.0'], log: quiet }), ['v5.0.0']);
  assert.equal(execFileSync('git', ['--git-dir', remote, 'tag', '--list'], { encoding: 'utf8' }).trim(), 'v5.0.0,other');
});

test('the cleanup CLI infers no tags from HEAD and needs a snapshot', async () => {
  const mod = await import('./scripts/release-cleanup-tag.mjs');
  assert.equal(mod.newLocalTagsAtHead, undefined);
});

test('every staged manifest is validated before any upload', async () => {
  const { stagedMismatches } = await import('./scripts/publish-platform-packages.mjs');
  const { writeFileSync, mkdirSync } = await import('node:fs');
  const root = mkdtempSync(join(tmpdir(), 'relstage-'));
  const mk = (n, name, version) => { const d = join(root, n); mkdirSync(d); writeFileSync(join(d, 'package.json'), JSON.stringify({ name, version })); return d; };
  const ok = mk('a', 'pkg-a', '1.2.3');
  const stale = mk('b', 'pkg-b', '1.2.2');
  const wrong = mk('c', 'other', '1.2.3');
  assert.deepEqual(stagedMismatches([{ pkg: 'pkg-a', dir: ok }], '1.2.3'), []);
  const errs = stagedMismatches([{ pkg: 'pkg-a', dir: ok }, { pkg: 'pkg-b', dir: stale }, { pkg: 'pkg-c', dir: wrong }, { pkg: 'pkg-d', dir: join(root, 'none') }], '1.2.3');
  assert.equal(errs.length, 3);
  assert.match(errs[0], /version is 1\.2\.2/);
  assert.match(errs[1], /name is other/);
  assert.match(errs[2], /cannot read/);
});

test('--with-root refuses a root manifest that is not the requested version', async () => {
  const { rootManifestMismatch } = await import('./scripts/publish-platform-packages.mjs');
  const { ROOT_PKG } = await import('./lib/platforms.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'relroot-'));
  const { writeFileSync } = await import('node:fs');
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: ROOT_PKG, version: '0.1.0' }));
  assert.match(rootManifestMismatch(dir, '1.2.3'), /stamp it first/);
  assert.equal(rootManifestMismatch(dir, '0.1.0'), null);
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: 'other', version: '1.2.3' }));
  assert.match(rootManifestMismatch(dir, '1.2.3'), /name is other/);
  assert.match(rootManifestMismatch(join(dir, 'missing'), '1.2.3'), /cannot read/);
});

test('cleanup CLI: an existing but unreadable snapshot disables deletion', async () => {
  const { mkdtempSync, rmSync } = await import('node:fs');
  const { join } = await import('node:path');
  const { tmpdir } = await import('node:os');
  const dir = mkdtempSync(join(tmpdir(), 'snap-'));
  try {
    // A directory exists but cannot be read as a file (EISDIR).
    const { spawnSync } = await import('node:child_process');
    const r = spawnSync(process.execPath, ['scripts/release-cleanup-tag.mjs', '--preexisting-file', dir], { encoding: 'utf8' });
    assert.equal(r.status, 0);
    assert.match(r.stderr, /no readable pre-run tag snapshot; keeping every tag/);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

// The recovery resolve step must refuse a tag whose commit is off main/stable/*.
test('release.yml resolve: refuses a tag not reachable from a release branch', async () => {
  const { readFileSync } = await import('node:fs');
  const yml = readFileSync(new URL('./.github/workflows/release.yml', import.meta.url), 'utf8');
  const m = yml.match(/      - id: r\n[\s\S]*?        run: \|\n([\s\S]*?)\n\n  test:/);
  assert.ok(m, 'resolve run block not found');
  const script = m[1].replace(/^ {10}/gm, '');
  const root = mkdtempSync(join(tmpdir(), 'rel-resolve-'));
  const g = (cwd, ...a) => execFileSync('git', a, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
  const src = join(root, 'src'); mkdirSync(src);
  g(src, 'init', '-q', '-b', 'main');
  g(src, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'a');
  g(src, 'tag', 'v1.0.0');
  g(src, 'tag', '1.0.0');
  g(src, 'tag', 'v1.0');
  g(src, 'checkout', '-q', '-b', 'evil');
  g(src, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'b');
  g(src, 'tag', 'v6.6.6');
  g(src, 'checkout', '-q', '-b', 'stable/x/y');
  g(src, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'c');
  g(src, 'tag', 'v7.7.7');
  g(src, 'checkout', '-q', '-b', 'stable/2', 'v1.0.0');
  g(src, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'd');
  g(src, 'tag', 'v2.0.1');
  g(src, 'checkout', '-q', '-b', 'stable/foo', 'v1.0.0');
  g(src, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'e');
  g(src, 'tag', 'v8.8.8');
  g(src, 'checkout', '-q', '-b', 'stable/1.2', 'v1.0.0');
  g(src, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'f');
  g(src, 'tag', 'v1.2.1');
  g(src, 'checkout', '-q', 'main');
  const run = (tag) => {
    const work = mkdtempSync(join(root, 'w-'));
    const out = join(work, 'out');
    writeFileSync(out, '');
    try {
      execFileSync('bash', ['-c', script], { cwd: work, stdio: 'pipe', env: { ...process.env, TAG: tag, REPO_URL: `file://${src}`, GH_SHA: 'x', GITHUB_OUTPUT: out } });
      return readFileSync(out, 'utf8');
    } catch { return null; }
  };
  assert.match(run('v1.0.0'), /^sha=[0-9a-f]{40}$/m);
  assert.equal(run('v6.6.6'), null);
  // nested stable/x/y is not a semantic-release branch: refused
  assert.equal(run('v7.7.7'), null);
  // single-level stable/2 is: accepted
  assert.match(run('v2.0.1'), /^sha=[0-9a-f]{40}$/m);
  // stable/foo is not a valid maintenance range (foo.x): refused
  assert.equal(run('v8.8.8'), null);
  // stable/1.2 (range 1.2.x) is valid: accepted
  assert.match(run('v1.2.1'), /^sha=[0-9a-f]{40}$/m);
  // not semantic-release's tag format (v<semver>), even on main: refused
  assert.equal(run('1.0.0'), null);
  assert.equal(run('v1.0'), null);
});

test('rootPinMismatches: --with-root refuses missing or stale platform optionalDependencies pins', async () => {
  const { rootPinMismatches } = await import('./scripts/publish-platform-packages.mjs');
  const plats = [{ pkg: 'plat-a' }, { pkg: 'plat-b' }];
  const mk = (pkg) => { const d = mkdtempSync(join(tmpdir(), 'pins-')); writeFileSync(join(d, 'package.json'), JSON.stringify(pkg)); return d; };
  assert.deepEqual(rootPinMismatches(mk({ optionalDependencies: { 'plat-a': '1.0.0', 'plat-b': '1.0.0' } }), '1.0.0', plats), []);
  const stale = rootPinMismatches(mk({ optionalDependencies: { 'plat-a': '0.9.0' } }), '1.0.0', plats);
  assert.equal(stale.length, 2);
  assert.match(stale[0], /plat-a.*"0\.9\.0".*stamp-optional-deps/);
  assert.match(stale[1], /plat-b.*missing/);
  assert.equal(rootPinMismatches(mk({}), '1.0.0', plats).length, 2);
  assert.match(rootPinMismatches(join(tmpdir(), 'nope-pins-xyz'), '1.0.0', plats)[0], /cannot read/);
});
