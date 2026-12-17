// Issue #439: pre-push secret scan on the shared push path.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { findSecretInLog, scanPushForSecrets, pushSecretScanEnabled } from './work/push-secret-scan.mjs';
import { pushWithAuthRecovery } from './work/finalize.mjs';
import { runPushSync } from './work/git-exec.mjs';

const GH = 'ghp_' + 'A'.repeat(36);
const git = (ws, ...a) => execFileSync('git', ['-C', ws, '-c', 'user.name=t', '-c', 'user.email=t@t', ...a], { encoding: 'utf8' });

function repo() {
  const ws = mkdtempSync(join(tmpdir(), 'nano-pss-'));
  execFileSync('git', ['init', '-q', '-b', 'main', ws]);
  writeFileSync(join(ws, 'a.txt'), 'hello\n');
  git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'base');
  // Mark the base as already on the remote.
  git(ws, 'update-ref', 'refs/remotes/origin/main', 'HEAD');
  return ws;
}

test('findSecretInLog: added lines and messages count, removals and context do not', () => {
  const log = (body) => `\x1enano-commit ${'a'.repeat(40)}\nmsg\n\ndiff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -1 +1 @@\n${body}\n`;
  assert.equal(findSecretInLog(log(`-${GH}`)), null);
  assert.equal(findSecretInLog(log(` ${GH}`)), null);
  assert.equal(findSecretInLog(log(`+${GH}`)).kind, 'GitHub token');
  assert.equal(findSecretInLog(log('+value s3cr3t-v4lue'), ['s3cr3t-v4lue']).kind, 'a secret value given to this job');
  assert.equal(findSecretInLog(`\x1enano-commit ${'b'.repeat(40)}\n- leaked ${GH}\n`).commit, 'b'.repeat(40));
  assert.equal(findSecretInLog(log('+nothing here')), null);
});

test('scanPushForSecrets refuses unpushed commits carrying a secret; clean / already-remote ones pass', () => {
  const ws = repo();
  try {
    assert.equal(scanPushForSecrets({ workspaceDir: ws }), null, 'nothing unpushed');
    writeFileSync(join(ws, 'b.txt'), 'token=my-job-secret-123\n');
    git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'work');
    assert.equal(scanPushForSecrets({ workspaceDir: ws }), null);
    const why = scanPushForSecrets({ workspaceDir: ws, secretValues: ['my-job-secret-123'] });
    assert.match(why, /pre-push secret scan: commit [0-9a-f]{12} adds a secret value/);
    assert.doesNotMatch(why, /my-job-secret-123/);
    assert.equal(scanPushForSecrets({ workspaceDir: ws, secretValues: ['my-job-secret-123'], env: { NANO_PUSH_SECRET_SCAN: 'off' } }), null);
    // A side branch counts too.
    git(ws, 'reset', '-q', '--hard', 'origin/main');
    git(ws, 'checkout', '-q', '-b', 'side');
    writeFileSync(join(ws, 'k.pem'), '-----BEGIN RSA PRIVATE KEY-----\n');
    git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'key');
    git(ws, 'checkout', '-q', 'main');
    assert.match(scanPushForSecrets({ workspaceDir: ws }), /private key/);
    // A failing scan fails closed.
    assert.match(scanPushForSecrets({ workspaceDir: ws, _runGit: () => ({ status: 128, stdout: '', stderr: 'boom' }) }), /could not complete/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('pushWithAuthRecovery: a prePushCheck refusal stops the push before any git runs (push verb only)', () => {
  const seen = [];
  const runner = (args) => { seen.push(args); return { status: 0, stdout: '', stderr: '' }; };
  const out = runPushSync(pushWithAuthRecovery({ pushArgs: ['origin', 'x'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, prePushCheck: () => 'nope' }), runner);
  assert.equal(out.push.status, 1);
  assert.match(out.push.stderr, /push refused — nope/);
  assert.equal(seen.length, 0);
  runPushSync(pushWithAuthRecovery({ verb: 'fetch', pushArgs: ['origin'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, prePushCheck: () => 'nope' }), runner);
  assert.equal(seen.length, 1);
  assert.equal(pushSecretScanEnabled({}), true);
});
