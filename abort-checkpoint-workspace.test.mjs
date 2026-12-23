// Issue #743: the abort checkpoint must not fail with `spawn git ENOENT`.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, isAbsolute } from 'node:path';
import { spawnSync } from 'node:child_process';
import {
  createGitRunner, createWorkspaceCheckpoint, createCheckpointer, pushNamedRef, observeRemoteRefSha,
  recoveredCheckpointRef, checkpointRef, resolveWorkerGit, WORKSPACE_GONE_MESSAGE,
} from './agent-checkpoint.mjs';

const ENV = {
  ...process.env,
  GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com',
  GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com',
  GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
};
const sh = (cwd, ...args) => {
  const r = spawnSync('git', args, { cwd, env: ENV, encoding: 'utf8' });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')}: ${r.stderr}`);
  return r.stdout.trim();
};
function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'abort-ckpt-'));
  const remote = join(root, 'remote.git');
  sh(root, 'init', '-q', '--bare', '-b', 'main', remote);
  const dir = join(root, 'ws');
  sh(root, 'clone', '-q', remote, dir);
  writeFileSync(join(dir, 'a.txt'), 'one\n');
  sh(dir, 'add', '-A'); sh(dir, 'commit', '-q', '-m', 'init'); sh(dir, 'push', '-q', 'origin', 'HEAD:main');
  return { root, remote, dir, cleanup: () => rmSync(root, { recursive: true, force: true }) };
}
const capture = () => { const lines = []; return { lines, warn: (m) => lines.push(m), info: () => {}, debug: () => {} }; };

test('abort with a live workspace writes the WIP and recovered refs through the worker-resolved git', async () => {
  const f = fixture();
  try {
    // A job env whose PATH has no git must still use the worker's resolved git.
    const git = createGitRunner({ cwd: f.dir, env: { ...ENV, PATH: '/nonexistent' } });
    const base = sh(f.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(f.dir, 'a.txt'), 'uncommitted work\n');
    const ref = checkpointRef('8687045');
    let shaSeen = null;
    const logger = capture();
    const checkpointer = createCheckpointer({ checkpoint: createWorkspaceCheckpoint({ git, ref, baseSha: base }), intervalMs: 0, logger, onCheckpoint: (r) => { shaSeen = r.sha; } });
    const recover = (async () => {
      await checkpointer.flush('abort', { timeoutMs: 30_000 });
      return pushNamedRef({ git, ref: recoveredCheckpointRef('8687045'), sha: shaSeen });
    })();
    const r = await recover;
    assert.ok(shaSeen, `checkpoint taken: ${logger.lines.join('; ')}`);
    assert.ok(r.ok, r.error);
    assert.equal(logger.lines.filter((l) => /ENOENT/.test(l)).length, 0);
  } finally { f.cleanup(); }
});

test('the refs land on the remote before the workspace is reaped', async () => {
  const f = fixture();
  try {
    const git = createGitRunner({ cwd: f.dir, env: ENV });
    const base = sh(f.dir, 'rev-parse', 'HEAD');
    writeFileSync(join(f.dir, 'b.txt'), 'new\n');
    const ref = checkpointRef('42');
    const res = await createWorkspaceCheckpoint({ git, ref, baseSha: base })('abort');
    assert.ok(res.sha);
    const rec = recoveredCheckpointRef('42');
    assert.ok((await pushNamedRef({ git, ref: rec, sha: res.sha })).ok);
    assert.equal(await observeRemoteRefSha({ git, ref: rec }), res.sha);
    assert.equal(sh(f.remote, 'rev-parse', ref), res.sha);
  } finally { f.cleanup(); }
});

test('abort with a removed workspace logs the clear message and does not throw', async () => {
  const f = fixture();
  const logger = capture();
  try {
    const git = createGitRunner({ cwd: f.dir, env: ENV });
    const base = sh(f.dir, 'rev-parse', 'HEAD');
    rmSync(f.dir, { recursive: true, force: true });
    const r = await git(['status']);
    assert.equal(r.workspaceGone, true);
    assert.match(r.stderr, new RegExp(WORKSPACE_GONE_MESSAGE));
    const checkpointer = createCheckpointer({ checkpoint: createWorkspaceCheckpoint({ git, ref: checkpointRef('7'), baseSha: base }), intervalMs: 0, logger });
    const res = await checkpointer.flush('abort', { timeoutMs: 10_000 });
    assert.equal(res.workspaceGone, true);
    assert.ok(logger.lines.some((l) => l.includes(`WIP checkpoint (abort): ${WORKSPACE_GONE_MESSAGE}`)), logger.lines.join('\n'));
    assert.ok(!logger.lines.some((l) => /ENOENT/.test(l)));
  } finally { f.cleanup(); }
});

test('resolveWorkerGit returns an absolute git from PATH, else bare git', () => {
  const g = resolveWorkerGit(process.env.PATH);
  assert.ok(g === 'git' || isAbsolute(g));
  assert.equal(resolveWorkerGit('/nonexistent-dir'), 'git');
});

test('production checkpointing: close() (the reap drain) waits for an in-flight abort push, and recovery lands both refs', async () => {
  const { setupWorkspaceCheckpoints } = await import('./work/workspace-checkpoints.mjs');
  const f = fixture();
  try {
    sh(f.dir, 'checkout', '-q', '-b', 'nano/agent-work/main-x');
    const provisioned = { workspaceDir: f.dir, gitEnv: ENV, committer: { name: 'bot', email: 'bot@example.com' }, startSha: sh(f.dir, 'rev-parse', 'HEAD'), workingBranch: 'nano/agent-work/main-x' };
    // Hold the first checkpoint push in flight until released.
    let release; const gate = new Promise((r) => { release = r; });
    let pushStarted; const started = new Promise((r) => { pushStarted = r; });
    let held = false;
    const mkGit = (opts) => {
      const real = createGitRunner(opts);
      return async (args, o) => {
        if (!held && args.includes('push')) { held = true; pushStarted(); await gate; }
        return real(args, o);
      };
    };
    const s = await setupWorkspaceCheckpoints({ provisioned, job: { jobKey: '1', elementInstanceKey: '743' }, jobType: 't', runId: 'r', logger: capture(), env: { NANO_AGENT_CHECKPOINT: 'on', NANO_AGENT_CHECKPOINT_INTERVAL_MS: '0' }, deps: { sweepRegistry: new Map(), createGitRunner: mkGit } });
    assert.ok(s, 'checkpointing enabled');
    writeFileSync(join(f.dir, 'a.txt'), 'uncommitted work\n');
    const recover = (async () => { await s.checkpointer.flush('abort', { timeoutMs: 30_000 }); return s.preserveRecovery('force-stop'); })();
    await started;
    let closed = false;
    const close = s.close().then(() => { closed = true; });
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(closed, false, 'close() must not resolve while the abort checkpoint push is in flight');
    release();
    const rec = await recover;
    await close;
    assert.ok(rec?.sha, `recovery preserved: ${JSON.stringify(rec)}`);
    assert.equal(sh(f.remote, 'rev-parse', checkpointRef('743')), rec.sha);
    assert.equal(sh(f.remote, 'rev-parse', recoveredCheckpointRef('743')), rec.sha);
  } finally { f.cleanup(); }
});
