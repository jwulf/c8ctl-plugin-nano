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

test('#439 pushSources: deletions and ref patterns add no sources; SHA/tag sources are kept', async () => {
  const { pushSources } = await import('./work/push-secret-scan.mjs');
  const assert = (await import('node:assert/strict')).default;
  assert.deepEqual(pushSources(['--delete', 'origin', 'tmp']), []);
  assert.deepEqual(pushSources(['origin', 'refs/heads/*:refs/heads/*']), []);
  assert.deepEqual(pushSources(['-o', 'x', 'origin', '+abc123:refs/heads/a', 'v1', ':gone']), ['abc123', 'v1']);
});

test('#439 review: framed parsing, forged remote refs, tags/SHAs, merges, binaries, replace refs', () => {
  const n = 'f'.repeat(24);
  const framed = (msg, patch) => `\x1enano-commit-${n} ${'a'.repeat(40)}\n${msg}\n\x1enano-patch-${n}\ndiff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -0,0 +1 @@\n${patch}\n`;
  // A `diff --git` line inside a message does not hide a later message secret.
  assert.ok(findSecretInLog(framed(`diff --git a/x b/x\n${GH}`, '+ok'), [], n));
  // Added content starting `++ ` is still an added line.
  assert.ok(findSecretInLog(framed('m', `+++ ${GH}`), [], n));
  const S = 'my-job-secret-xyz';
  const add = (ws, f, body, m = 'w') => { writeFileSync(join(ws, f), body); git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', m); };
  const base = (ws) => git(ws, 'rev-parse', 'HEAD').trim();
  // Forged tracking ref: trusted tips win over agent-writable refs/remotes.
  let ws = repo();
  try {
    const b = base(ws); add(ws, 'b.txt', `${S}\n`);
    git(ws, 'update-ref', 'refs/remotes/origin/main', 'HEAD');
    assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [S], trustedTips: [b] }), /secret value/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
  // Tag-only and SHA-refspec sources.
  ws = repo();
  try {
    const b = base(ws); add(ws, 'b.txt', `${S}\n`); const sha = base(ws);
    git(ws, 'tag', 'v1'); git(ws, 'reset', '-q', '--hard', b);
    assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [S], trustedTips: [b] }), /secret value/, 'tag');
    git(ws, 'tag', '-d', 'v1');
    assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [S], trustedTips: [b], pushArgs: ['origin', `${sha}:refs/heads/x`] }), /secret value/, 'sha');
    assert.equal(scanPushForSecrets({ workspaceDir: ws, trustedTips: [b], pushArgs: ['origin', 'nope:refs/heads/x'] }), null, 'no such object: git push rejects it');
    const blob = git(ws, 'rev-parse', 'HEAD:a.txt').trim();
    assert.match(scanPushForSecrets({ workspaceDir: ws, trustedTips: [b], pushArgs: ['origin', `${blob}:refs/heads/x`] }), /could not resolve/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
  // Binary-attributed file content.
  ws = repo();
  try {
    const b = base(ws); add(ws, '.gitattributes', '*.bin -diff\n'); add(ws, 'k.bin', `${S}\n`);
    assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [S], trustedTips: [b] }), /secret value/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
  // A secret introduced only in a merge resolution.
  ws = repo();
  try {
    const b = base(ws); git(ws, 'checkout', '-q', '-b', 'side'); add(ws, 's.txt', 's\n');
    git(ws, 'checkout', '-q', 'main'); add(ws, 'm.txt', 'm\n');
    git(ws, 'merge', '-q', '--no-commit', 'side'); writeFileSync(join(ws, 'a.txt'), `${S}\n`); git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'merge');
    assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [S], trustedTips: [b] }), /secret value/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
  // A replace ref cannot hide the real commit.
  ws = repo();
  try {
    const b = base(ws); add(ws, 'b.txt', `${S}\n`); const bad = base(ws);
    git(ws, 'replace', bad, b);
    assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [S], trustedTips: [b] }), /secret value/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('#439 review: scan steps are bounded by the shared deadline', async () => {
  const { scanPushForSecretsSteps } = await import('./work/push-secret-scan.mjs');
  const g = scanPushForSecretsSteps({ workspaceDir: '/nonexistent', timeoutMs: () => 7 });
  const s = g.next();
  assert.equal(s.value.opts.timeoutMs, 7);
  assert.equal(s.value.opts.scan, true);
  assert.ok(s.value.args.includes('log.showSignature=false') && s.value.args.includes('--no-replace-objects'));
});
