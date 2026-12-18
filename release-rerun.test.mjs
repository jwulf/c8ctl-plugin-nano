// Issue #457: end-to-end dry run of a release RERUN after a partial release.
// Drives the real release scripts (scripts/release-cleanup-tag.mjs and
// scripts/publish-platform-packages.mjs) against a local bare git remote and a
// fake npm registry. semantic-release is replaced by a stand-in with its
// relevant behaviour: when HEAD already carries a v* tag it releases nothing;
// otherwise it computes the version, creates + pushes `v<version>` and then
// publishes. Asserts: the tag is recreated when missing, never duplicated when
// present, and a rerun publishes only the packages missing from npm, at the
// same version.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { publishPackages } from './scripts/publish-platform-packages.mjs';
import { cleanupOrphanTags, createdTagsFromLog } from './scripts/release-cleanup-tag.mjs';

const quiet = { log() {}, warn() {} };
const VERSION = '1.1.0';
const TAG = `v${VERSION}`;
const TLOG = 'npm error code TLOG_CREATE_ENTRY_ERROR\nnpm error error creating tlog entry - (500) internal error';
const git = (cwd, ...a) => execFileSync('git', a, { cwd, encoding: 'utf8', stdio: 'pipe' }).trim();

function setup() {
  const dir = mkdtempSync(join(tmpdir(), 'rerun-'));
  const remote = join(dir, 'remote.git');
  const work = join(dir, 'work');
  git(dir, 'init', '-q', '--bare', remote);
  git(dir, 'init', '-q', work);
  git(work, 'config', 'user.email', 't@t');
  git(work, 'config', 'user.name', 't');
  git(work, 'commit', '-q', '--allow-empty', '-m', 'chore: one');
  git(work, 'tag', 'v1.0.0');
  git(work, 'commit', '-q', '--allow-empty', '-m', 'feat: two');
  git(work, 'remote', 'add', 'origin', remote);
  git(work, 'push', '-q', 'origin', 'HEAD:refs/heads/main', '--tags');
  const packages = ['a', 'b', 'c', 'root'].map((pkg) => {
    const d = join(dir, 'pkgs', pkg);
    mkdirSync(d, { recursive: true });
    writeFileSync(join(d, 'package.json'), JSON.stringify({ name: pkg, version: VERSION }));
    return { pkg, dir: d };
  });
  const registry = new Map(); // pkg@version -> number of uploads
  const uploads = [];
  let failing = () => null;
  const npm = (args, opts = {}) => {
    if (args[0] === 'view') {
      if (registry.has(args[1])) return VERSION;
      throw new Error('E404');
    }
    const pkg = packages.find((p) => p.dir === opts.cwd).pkg;
    const fail = failing(pkg);
    if (fail) throw Object.assign(new Error('publish failed'), { stderr: fail });
    const key = `${pkg}@${VERSION}`;
    if (registry.has(key)) throw Object.assign(new Error('EPUBLISHCONFLICT'), { stderr: 'cannot publish over previously published version' });
    registry.set(key, 1);
    uploads.push(key);
    return '';
  };
  const remoteTags = () => git(dir, '--git-dir', remote, 'tag', '--list').split('\n').filter(Boolean);
  return { dir, remote, work, packages, registry, uploads, npm, remoteTags, setFailing: (f) => { failing = f; } };
}

// One Release workflow run: snapshot tags at HEAD, semantic-release stand-in,
// cleanup on failure (exactly what release.yml's `publish` job does).
async function releaseRun(env) {
  const { work, packages, npm } = env;
  git(work, 'fetch', '-q', '--tags', 'origin');
  const preexisting = git(work, 'tag', '--points-at', 'HEAD', '--list', 'v*').split('\n').filter(Boolean);
  const L = (m) => `[1:02:03 PM] [semantic-release] › ${m}`;
  const log = [];
  if (preexisting.length) {
    log.push(L('ℹ  There are no relevant changes, so no new version is released.'));
    return { released: false, log: log.join('\n'), deleted: [] };
  }
  log.push(L(`ℹ  The next release version is ${VERSION}`));
  git(work, 'tag', TAG);
  git(work, 'push', '-q', 'origin', `refs/tags/${TAG}`);
  log.push(L(`✔  Created tag ${TAG}`));
  try {
    const r = await publishPackages({
      version: VERSION, packages, npm, holdLast: true, attempts: 2,
      getAuth: async () => ({ mode: 'ambient' }), sleep: async () => {}, log: quiet,
    });
    return { released: true, log: log.join('\n'), result: r, deleted: [] };
  } catch (err) {
    const deleted = cleanupOrphanTags({
      cwd: work, hasRelease: () => false, created: createdTagsFromLog(log.join('\n')), preexisting, log: quiet,
    });
    return { released: false, failed: err, log: log.join('\n'), deleted };
  }
}

test('rerun after a partial release: tag recreated once, only missing packages published at the same version', async () => {
  const env = setup();
  env.setFailing((pkg) => (pkg === 'c' ? TLOG : null));
  const first = await releaseRun(env);
  assert.ok(first.failed, 'first run fails mid-publish');
  assert.deepEqual(env.uploads, ['a@1.1.0', 'b@1.1.0']);
  assert.deepEqual(first.deleted, [TAG], 'orphan tag removed so HEAD is re-releasable');
  assert.deepEqual(env.remoteTags(), ['v1.0.0']);

  env.setFailing(() => null);
  env.uploads.length = 0;
  const second = await releaseRun(env);
  assert.ok(second.released);
  assert.deepEqual(env.remoteTags(), ['v1.0.0', TAG], 'missing tag recreated exactly once');
  assert.equal(git(env.work, 'rev-parse', `${TAG}^{commit}`), git(env.work, 'rev-parse', 'HEAD'));
  assert.deepEqual(second.result.skipped, ['a', 'b']);
  assert.deepEqual(second.result.published, ['c', 'root']);
  assert.deepEqual(env.uploads, ['c@1.1.0', 'root@1.1.0'], 'only missing packages, same version');
  assert.deepEqual([...env.registry.values()], [1, 1, 1, 1], 'no package uploaded twice');
});

test('rerun when the tag is still present: tag not duplicated, recovery publishes only missing packages', async () => {
  const env = setup();
  // Partial release whose orphan tag survived (e.g. the cleanup could not delete it).
  git(env.work, 'tag', TAG);
  git(env.work, 'push', '-q', 'origin', `refs/tags/${TAG}`);
  env.registry.set('a@1.1.0', 1);
  const before = git(env.remote, 'rev-parse', `refs/tags/${TAG}`);

  const rerun = await releaseRun(env);
  assert.equal(rerun.released, false, 'semantic-release sees HEAD as released');
  assert.deepEqual(rerun.deleted, []);
  assert.deepEqual(env.remoteTags(), ['v1.0.0', TAG], 'no duplicate / extra tag');
  assert.equal(git(env.remote, 'rev-parse', `refs/tags/${TAG}`), before, 'existing tag untouched');
  assert.deepEqual(env.uploads, []);

  // publish_tag recovery path (release.yml `publish-tag`): idempotent publish at the tag's version.
  const r = await publishPackages({
    version: VERSION, packages: env.packages, npm: env.npm, holdLast: true,
    getAuth: async () => ({ mode: 'ambient' }), sleep: async () => {}, log: quiet,
  });
  assert.deepEqual(r.skipped, ['a']);
  assert.deepEqual(env.uploads, ['b@1.1.0', 'c@1.1.0', 'root@1.1.0']);
  assert.deepEqual(env.remoteTags(), ['v1.0.0', TAG]);
  // A second recovery is a no-op.
  env.uploads.length = 0;
  const again = await publishPackages({
    version: VERSION, packages: env.packages, npm: env.npm, holdLast: true,
    getAuth: async () => ({ mode: 'ambient' }), sleep: async () => {}, log: quiet,
  });
  assert.deepEqual(again.published, []);
  assert.deepEqual(env.uploads, []);
});
