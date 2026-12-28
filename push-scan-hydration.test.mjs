// Issue #803: the pre-push secret scan hydrates a blob:none clone that merged a newer base, against a
// server that answers from reachability bitmaps (as GitHub does), with no action by the agent.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { brokeredAgentPush } from './work/finalize.mjs';
import { brokeredFetchAndHydrate, gitStderrText } from './lib/partial-clone.mjs';
import { hydrateFetchArgs, pushDestRefs, scanPushForSecrets } from './work/push-secret-scan.mjs';
import { brokerPushEnv } from './gh-broker.mjs';

const skip = process.platform === 'win32';
const ENV = {
  ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0',
  GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@t', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@t',
};
const OFFLINE = { ...ENV, GIT_NO_LAZY_FETCH: '1' };
const run = (cwd, args, env = ENV) => spawnSync('git', args, { cwd, env, encoding: 'utf8' });
const git = (cwd, ...args) => {
  const r = run(cwd, args, OFFLINE);
  assert.equal(r.status, 0, `git ${args.join(' ')}: ${r.stderr}`);
  return r.stdout.trim();
};
const commitAll = (cwd, tag) => {
  for (let i = 0; i < 5; i++) writeFileSync(join(cwd, `f${i}.txt`), `${i} ${tag}\n`);
  git(cwd, 'add', '.'); git(cwd, 'commit', '-q', '-m', tag);
};

/** A blob:none clone on feat/x with one commit; upstream main then advances and is packed with a bitmap. */
function fixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'nano-psh-')));
  const up = join(root, 'up');
  const ws = join(root, 'ws');
  git(root, 'init', '-q', '-b', 'main', up);
  git(up, 'config', 'uploadpack.allowFilter', 'true');
  git(up, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
  commitAll(up, 'v1');
  assert.equal(run(root, ['clone', '-q', '--no-tags', '--filter=blob:none', '--single-branch', '-b', 'main', `file://${up}`, ws]).status, 0);
  const start = git(ws, 'rev-parse', 'HEAD');
  git(ws, 'checkout', '-q', '-b', 'feat/x');
  writeFileSync(join(ws, 'feat.txt'), 'feature\n'); git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'feat');
  commitAll(up, 'v2'); commitAll(up, 'v3');
  git(up, 'repack', '-adbq');
  return { root, up, ws, start };
}

const missingBlobs = (ws) => git(ws, 'rev-list', '--objects', '--missing=print', 'HEAD').split('\n').filter((l) => l.startsWith('?'));

/** Merge a base whose blobs were never downloaded (no checkout, so nothing is lazily fetched). */
function mergeUnhydratedBase(f) {
  git(f.ws, 'fetch', '-q', '--no-tags', 'origin', '+refs/heads/main:refs/remotes/origin/main');
  const tree = git(f.ws, 'merge-tree', '--write-tree', 'HEAD', 'origin/main').split('\n')[0];
  git(f.ws, 'update-ref', 'refs/heads/feat/x', git(f.ws, 'commit-tree', tree, '-p', 'HEAD', '-p', 'origin/main', '-m', 'merge main'));
  assert.ok(missingBlobs(f.ws).length > 0, 'precondition: merged blobs are missing');
}

const push = (f, extra = {}) => brokeredAgentPush({
  pushArgs: ['origin', 'feat/x'], workspaceDir: f.ws, _remoteUrl: `file://${f.up}`, _hostCa: {}, gitEnv: ENV,
  token: null, credentialSource: null, trustedTips: [f.start], baseBranch: 'main', ...extra,
});
const isFetch = (args) => args.includes('fetch');
/** A runner that fails every fetch of blob ids, and records the fallback fetches. */
const failingHydration = (fallbacks, stderr) => async (args, opts) => {
  if (isFetch(args) && !args.includes('--refetch')) return { status: 1, stdout: '', stderr };
  if (isFetch(args)) fallbacks.push(args);
  return run(opts.cwd, args, opts.env);
};

test('#803: a blob:none clone that merged a newer base pushes; hydration needs no fallback', { skip }, async () => {
  const f = fixture();
  try {
    mergeUnhydratedBase(f);
    // The cause: a negotiated fetch of these ids gets nothing from a bitmap-serving remote.
    const ids = missingBlobs(f.ws).map((l) => l.slice(1));
    const old = run(f.ws, ['fetch', '--no-tags', '--no-write-fetch-head', 'origin', ...ids], OFFLINE);
    assert.match(old.stderr, /did not send all necessary objects/, 'precondition: the server omits the blobs');
    const fetches = [];
    const r = await push(f, { _runner: async (args, opts) => { if (isFetch(args)) fetches.push(args); return run(opts.cwd, args, opts.env); } });
    assert.equal(r.status, 0, r.stderr);
    assert.equal(git(f.up, 'rev-parse', 'feat/x'), git(f.ws, 'rev-parse', 'HEAD'));
    assert.equal(fetches.length, 1);
    assert.ok(!fetches[0].includes('--refetch'));
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#803: the brokered agent fetch hydrates the new base, so the agent can merge it offline', { skip }, async () => {
  const f = fixture();
  try {
    const opts = { workspaceDir: f.ws, _remoteUrl: `file://${f.up}`, _hostCa: {}, gitEnv: ENV, token: null, credentialSource: null, verb: 'fetch' };
    const r = await brokeredFetchAndHydrate({
      fetchArgs: ['origin'], base: 'main',
      local: (args) => run(f.ws, args, { ...brokerPushEnv(ENV), GIT_NO_LAZY_FETCH: '1' }),
      fetch: (args) => brokeredAgentPush({ ...opts, pushArgs: args }),
      hydrate: (args, { noHaves }) => brokeredAgentPush({ ...opts, noHaves, pushArgs: args }),
    });
    assert.equal(r.status, 0, r.stderr);
    assert.doesNotMatch(r.stderr, /could not download/);
    git(f.ws, 'merge', '-q', '--no-edit', 'origin/main');
    assert.equal((await push(f)).status, 0);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#803: failed hydration falls back to an unfiltered fetch (base alone when the branch is new), without moving tracking refs', { skip }, async () => {
  const f = fixture();
  try {
    mergeUnhydratedBase(f);
    const tracking = git(f.ws, 'rev-parse', 'origin/main');
    commitAll(f.up, 'v4'); // the remote moves on before the push
    const fallbacks = []; const logs = [];
    const _runner = failingHydration(fallbacks, "fatal: first cause\nerror: https://u:pw@example.com/o/r did not send all necessary objects\n");
    const r = await push(f, { _runner, logger: { info() {}, warn: (m) => logs.push(m) } });
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(fallbacks.map((a) => a.slice(a.indexOf('origin') + 1)), [['refs/heads/main', 'refs/heads/feat/x'], ['refs/heads/main']]);
    assert.equal(git(f.ws, 'rev-parse', 'origin/main'), tracking);
    const line = logs.find((l) => /hydrating \d+ missing blob/.test(l));
    assert.match(line, /first cause \| error: https:\/\/example\.com\/o\/r did not send all necessary objects/);
    assert.doesNotMatch(logs.join('\n'), /pw@/);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#803: the fallback scan still refuses a secret; a failed fallback refuses with both full errors', { skip }, async () => {
  const f = fixture();
  try {
    mergeUnhydratedBase(f);
    const calls = [];
    const down = await push(f, { _runner: async (args, opts) => {
      if (!isFetch(args)) return run(opts.cwd, args, opts.env);
      calls.push(args);
      return { status: 128, stdout: '', stderr: args.includes('--refetch') ? 'fatal: remote down\n' : `fatal: cause\nerror: ${'x'.repeat(400)} end\n` };
    } });
    assert.equal(down.status, 1);
    assert.match(down.stderr, /hydrating missing blobs failed: fatal: cause \| error: x{400} end; the unfiltered fetch failed too: fatal: remote down/);
    assert.equal(calls.filter((a) => a.includes('--refetch')).length, 1);
    const r = await push(f, { secretValues: ['3 v2'], _runner: failingHydration([], 'fatal: nope\n') });
    assert.equal(r.status, 1);
    assert.match(r.stderr, /adds a secret value given to this job/);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#803: pure helpers', () => {
  assert.deepEqual(hydrateFetchArgs({ oids: ['a1'] }, 'fork').slice(-2), ['fork', 'a1']);
  assert.equal(gitStderrText({ status: 3, stderr: '' }), 'exit 3');
  assert.equal(gitStderrText({ timedOut: true }), 'timed out');
});

/** feat/x merges remote branch `shared` (blobs never downloaded), which main does not contain. */
function sharedFixture() {
  const f = fixture();
  git(f.up, 'checkout', '-q', '-b', 'shared');
  writeFileSync(join(f.up, 'shared.txt'), 'only on shared\n'); git(f.up, 'add', '.'); git(f.up, 'commit', '-q', '-m', 'shared');
  git(f.up, 'checkout', '-q', 'main');
  git(f.ws, 'fetch', '-q', '--no-tags', 'origin', '+refs/heads/shared:refs/remotes/origin/shared');
  const tree = git(f.ws, 'merge-tree', '--write-tree', 'HEAD', 'origin/shared').split('\n')[0];
  git(f.ws, 'update-ref', 'refs/heads/feat/x', git(f.ws, 'commit-tree', tree, '-p', 'HEAD', '-p', 'origin/shared', '-m', 'merge shared'));
  assert.ok(missingBlobs(f.ws).length > 0, 'precondition: merged blobs are missing');
  return f;
}
const fallbackRefs = (fallbacks) => fallbacks.map((a) => a.slice(a.indexOf('origin') + 1));

test('#803: the fallback drops only the destination branch the remote lacks', { skip }, async () => {
  const f = sharedFixture();
  try {
    const fallbacks = [];
    const r = await push(f, { pushArgs: ['origin', 'feat/x:new1', 'feat/x:shared', 'feat/x:new2'], baseBranch: 'main', _runner: failingHydration(fallbacks, 'fatal: nope\n') });
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(fallbackRefs(fallbacks).at(-1), ['refs/heads/main', 'refs/heads/shared']);
    assert.equal(git(f.up, 'rev-parse', 'shared'), git(f.ws, 'rev-parse', 'HEAD'));
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

for (const [name, config] of [
  ['push.default=upstream', [['push.default', 'upstream'], ['branch.feat/x.remote', 'origin'], ['branch.feat/x.merge', 'refs/heads/shared']]],
  ['remote.<r>.push', [['remote.origin.push', 'refs/heads/feat/x:refs/heads/shared']]],
]) {
  test(`#803: the fallback of a refspec-less push fetches the destination of ${name}`, { skip }, async () => {
    const f = sharedFixture();
    try {
      for (const [k, v] of config) git(f.ws, 'config', k, v);
      const fallbacks = [];
      const r = await push(f, { pushArgs: [], baseBranch: 'main', _runner: failingHydration(fallbacks, 'fatal: nope\n') });
      assert.equal(r.status, 0, r.stderr);
      assert.deepEqual(fallbackRefs(fallbacks), [['refs/heads/main', 'refs/heads/shared']]);
      assert.equal(git(f.up, 'rev-parse', 'shared'), git(f.ws, 'rev-parse', 'HEAD'));
    } finally { rmSync(f.root, { recursive: true, force: true }); }
  });
}

test('#803: the fallback finds the configured upstream when a tag has the branch name', { skip }, () => {
  const f = fixture();
  try {
    mergeUnhydratedBase(f);
    git(f.ws, 'tag', 'feat/x', f.start);
    git(f.ws, 'config', 'push.default', 'upstream');
    git(f.ws, 'config', 'branch.feat/x.merge', 'refs/heads/shared');
    const fallbacks = [];
    const _runGit = (args, opts) => {
      if (!isFetch(args)) return run(opts.cwd, args, opts.env);
      if (args.includes('--refetch')) fallbacks.push(args);
      return { status: 1, stdout: '', stderr: 'fatal: nope\n' };
    };
    assert.match(scanPushForSecrets({ workspaceDir: f.ws, gitEnv: ENV, env: {}, pushArgs: [], trustedTips: [f.start], baseBranch: 'main', _runGit }), /could not complete/);
    assert.deepEqual(fallbackRefs(fallbacks), [['refs/heads/main', 'refs/heads/shared']]);
  } finally { rmSync(f.root, { recursive: true, force: true }); }
});

test('#803: push destinations are resolved as git does', () => {
  const ctx = { current: 'x', branches: ['x', 'y'] };
  const up = [['push.default', 'upstream'], ['branch.x.merge', 'refs/heads/up']];
  const cases = [
    [['-u', 'origin', 'HEAD:refs/heads/a', '+b', 'x:refs/tags/t', ':gone'], [], ['a', 'b']],
    [['origin', 'HEAD'], [], ['x']],
    [['origin', '@'], up, ['x']],
    [[], [], ['x']],
    [['origin'], [['branch.x.merge', 'refs/heads/up']], ['x']],
    [[], up, ['up']],
    [['origin', 'x', 'y'], up, ['up', 'y']],
    [[], [['push.default', 'matching']], ['x', 'y']],
    [['origin', ':'], [], ['x', 'y']],
    [['--all'], [], ['x', 'y']],
    [['origin', '--delete', 'x'], [], []],
    [['origin'], [['remote.origin.push', '+refs/heads/*:refs/heads/me/*']], ['me/x', 'me/y']],
    [['origin', 'y'], [['remote.origin.push', 'refs/heads/*:refs/heads/me/*']], ['me/y']],
    [['origin'], [['remote.origin.push', 'HEAD'], ['remote.fork.push', 'x:no']], ['x']],
    [['origin', 'refs/tags/v1'], [], []],
    [['origin', 'heads/x'], up, ['up']], // the short form git prints when a tag is also named x
    [['origin', 'y:heads/x', 'refs/heads/heads/z'], [], ['x', 'heads/z']],
  ];
  for (const [args, config, want] of cases) assert.deepEqual(pushDestRefs(args, { ...ctx, config }), want.map((b) => `refs/heads/${b}`), JSON.stringify([args, config]));
  assert.deepEqual(pushDestRefs(['fork'], { ...ctx, remote: 'fork', config: [['remote.fork.push', 'x:z']] }), ['refs/heads/z']);
  assert.deepEqual(pushDestRefs([], { current: null }), []);
});
