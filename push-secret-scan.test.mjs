// Issue #439: pre-push secret scan on the shared push path.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { scanCoverageViolation, installProtectedRefGuard } from './gh-broker.mjs';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { findSecretInLog, scanPushForSecrets, pushSecretScanEnabled, pushRemoteOf } from './work/push-secret-scan.mjs';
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
    // Repository config cannot switch merge patches off.
    git(ws, 'config', 'log.diffMerges', 'off');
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

test('#439 r2: multi-line secret values match whole messages and contiguous added blocks, not removals', () => {
  const sec = 'line-one-SECRET\nline-two-SECRET';
  const c = 'c'.repeat(40);
  const n = 'nn';
  const frame = (msg, patch) => `\x1enano-commit-${n} ${c}\n${msg}\n\x1enano-patch-${n}\ndiff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -1,2 +1,2 @@\n${patch}\n`;
  assert.equal(findSecretInLog(frame('m', '+line-one-SECRET\n+line-two-SECRET'), [sec], n)?.kind, 'a secret value given to this job');
  assert.equal(findSecretInLog(frame('subject\nline-one-SECRET\nline-two-SECRET', '+x'), [sec], n)?.commit, c);
  assert.equal(findSecretInLog(frame('m', '-line-one-SECRET\n-line-two-SECRET'), [sec], n), null, 'removal');
  assert.equal(findSecretInLog(frame('m', '+line-one-SECRET\n ctx\n+line-two-SECRET'), [sec], n), null, 'not contiguous');
});

test('#439 r2: log.showRoot=false cannot hide a root commit; coverage lists the inspected commits', () => {
  const ws = mkdtempSync(join(tmpdir(), 'nano-pss-'));
  try {
    execFileSync('git', ['init', '-q', '-b', 'main', ws]);
    git(ws, 'config', 'log.showRoot', 'false');
    writeFileSync(join(ws, 'a.txt'), `${GH}\n`);
    git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'root');
    assert.match(scanPushForSecrets({ workspaceDir: ws }) || '', /GitHub token/);
    writeFileSync(join(ws, 'a.txt'), 'clean\n');
    git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'scrub');
    git(ws, 'update-ref', 'refs/remotes/origin/main', 'HEAD~1');
    let cov = null;
    assert.equal(scanPushForSecrets({ workspaceDir: ws, onCoverage: (c) => { cov = c; } }), null);
    assert.deepEqual(cov.commits, [git(ws, 'rev-parse', 'HEAD').trim()]);
    assert.deepEqual(cov.exclude, [git(ws, 'rev-parse', 'HEAD~1').trim()]);
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('#439 r2: scanCoverageViolation binds the verdict to the commits git sends', () => {
  const A = 'a'.repeat(40); const B = 'b'.repeat(40); const Z = '0'.repeat(40);
  const cov = { commits: [A], exclude: [] };
  const commit = () => 'commit';
  assert.equal(scanCoverageViolation([`refs/heads/x ${A} refs/heads/x ${Z}`], cov, () => [A], commit), null);
  assert.match(scanCoverageViolation([`refs/heads/x ${B} refs/heads/x ${Z}`], cov, () => [B, A], commit), /did not inspect/);
  assert.match(scanCoverageViolation([`refs/remotes/origin/y ${B} refs/heads/y ${Z}`], cov, () => [B], commit), /did not inspect/);
  assert.equal(scanCoverageViolation([`(delete) ${Z} refs/heads/x ${A}`], cov, () => null, commit), null);
  assert.match(scanCoverageViolation([`refs/tags/t ${A} refs/tags/t ${Z}`], cov, () => [], () => 'tag'), /not a commit/);
  assert.match(scanCoverageViolation([`refs/heads/x ${A} refs/heads/x ${Z}`], cov, () => null, commit), /could not list/);
  assert.match(scanCoverageViolation([], null, () => [], commit), /unreadable/);
});

test('#439 r2: the installed pre-push hook refuses a branch advanced after the scan', () => {
  const ws = repo(); const hooks = mkdtempSync(join(tmpdir(), 'nano-pss-h-'));
  try {
    writeFileSync(join(ws, 'b.txt'), 'ok\n'); git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'work');
    const covFile = join(hooks, 'cov.json');
    assert.equal(scanPushForSecrets({ workspaceDir: ws, onCoverage: (c) => writeFileSync(covFile, JSON.stringify(c)) }), null);
    const g = installProtectedRefGuard(hooks, [], process.execPath, { coverageFile: covFile });
    const hook = (sha) => spawnSync(join(hooks, 'pre-push'), ['origin', 'x'], { cwd: ws, input: `refs/heads/main ${sha} refs/heads/main ${'0'.repeat(40)}\n`, env: { ...process.env, ...g.env }, encoding: 'utf8' });
    assert.equal(hook(git(ws, 'rev-parse', 'HEAD').trim()).status, 0);
    writeFileSync(join(ws, 'c.txt'), `${GH}\n`); git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'late');
    const r = hook(git(ws, 'rev-parse', 'HEAD').trim());
    assert.equal(r.status, 1); assert.match(r.stderr, /did not inspect/);
  } finally { rmSync(ws, { recursive: true, force: true }); rmSync(hooks, { recursive: true, force: true }); }
});

test('#439 r3: a multi-line value completed by an added line next to unchanged context is caught', () => {
  const sec = 'line-one-SECRET\nline-two-SECRET';
  const c = 'c'.repeat(40); const n = 'nn';
  const frame = (patch) => `\x1enano-commit-${n} ${c}\nm\n\x1enano-patch-${n}\ndiff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -1,2 +1,2 @@\n${patch}\n`;
  assert.ok(findSecretInLog(frame(' line-one-SECRET\n+line-two-SECRET'), [sec], n), 'context then added');
  assert.ok(findSecretInLog(frame('+line-one-SECRET\n line-two-SECRET'), [sec], n), 'added then context');
  assert.ok(findSecretInLog(frame(' line-one-SECRET\n-old\n+line-two-SECRET'), [sec], n), 'removal between');
  assert.equal(findSecretInLog(frame(' line-one-SECRET\n line-two-SECRET\n+x'), [sec], n), null, 'untouched value');
  assert.equal(findSecretInLog(frame(' line-one-SECRET\n-line-two-SECRET'), [sec], n), null, 'removal');
});

test('#439 r3: real git — context-completed multi-line value and custom diff indicators', () => {
  const sec = 'line-one-SECRET\nline-two-SECRET';
  for (const variant of ['multiline', 'indicator']) {
    const ws = mkdtempSync(join(tmpdir(), 'nano-pss-'));
    try {
      execFileSync('git', ['init', '-q', '-b', 'main', ws]);
      writeFileSync(join(ws, 'a.txt'), 'a\nb\nc\nd\nline-one-SECRET\n');
      git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'base');
      git(ws, 'update-ref', 'refs/remotes/origin/main', 'HEAD');
      if (variant === 'indicator') {
        for (const [k, v] of [['diff.outputIndicatorNew', '!'], ['diff.outputIndicatorContext', '+'], ['diff.outputIndicatorOld', '+']]) git(ws, 'config', k, v);
        writeFileSync(join(ws, 'b.txt'), `${GH}\n`);
        git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'leak');
        assert.match(scanPushForSecrets({ workspaceDir: ws }) || '', /GitHub token/);
      } else {
        writeFileSync(join(ws, 'a.txt'), 'a\nb\nc\nd\nline-one-SECRET\nline-two-SECRET\n');
        git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'leak');
        assert.match(scanPushForSecrets({ workspaceDir: ws, secretValues: [sec] }) || '', /secret value/);
      }
    } finally { rmSync(ws, { recursive: true, force: true }); }
  }
});

test('#439 r5: a git log failure is refused even when stderr says "unknown revision"', () => {
  const runGit = (args) => {
    if (args.includes('rev-parse') && args.includes('--verify')) return { status: 0, stdout: 'a'.repeat(40) + '\n', stderr: '' };
    if (args.includes('rev-parse')) return { status: 0, stdout: '', stderr: '' };
    if (args.includes('log')) return { status: 128, stdout: '', stderr: "fatal: ambiguous argument 'HEAD': unknown revision" };
    return { status: 0, stdout: '', stderr: '' };
  };
  const reason = scanPushForSecrets({ workspaceDir: '/x', secretValues: ['s3cr3tVALUE99'], _runGit: runGit });
  assert.match(String(reason), /could not complete/);
});

test('#439 r5: an empty repository (no HEAD, no local refs) is clean without running git log', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pss-empty-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    assert.equal(scanPushForSecrets({ workspaceDir: dir, secretValues: ['s3cr3tVALUE99'] }), null);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#439 r5: async git runner decodes UTF-8 split across chunks', async () => {
  const { runGitAsyncForPush } = await import('./work/git-exec.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'pss-utf8-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    const val = 'é'.repeat(100000);
    // Written to the config file directly: a 200 KB argv entry exceeds Linux's per-argument limit.
    writeFileSync(join(dir, '.git', 'config'), `[core]\n\trepositoryformatversion = 0\n[x]\n\ty = ${val}\n`);
    const r = await runGitAsyncForPush(['config', 'x.y'], { cwd: dir });
    assert.equal(r.stdout.trim(), val);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#439 r6: a repository i18n.logOutputEncoding cannot corrupt a non-ASCII message secret', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pss-enc-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    git(dir, 'config', 'i18n.logOutputEncoding', 'ISO-8859-1');
    writeFileSync(join(dir, 'a.txt'), 'x\n');
    git(dir, 'add', 'a.txt');
    git(dir, 'commit', '-q', '-m', 'note pässwörd-Ünïcödé-42');
    assert.match(String(scanPushForSecrets({ workspaceDir: dir, secretValues: ['pässwörd-Ünïcödé-42'] })), /secret|refus/i);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#439 r7: a misleading commit encoding header cannot hide a message secret (raw bytes are scanned too)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pss-enc2-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    writeFileSync(join(dir, 'a.txt'), 'x\n');
    git(dir, 'add', 'a.txt');
    // UTF-8 bytes stored verbatim, but the commit declares ISO-8859-1, so %B recodes them.
    git(dir, '-c', 'i18n.commitEncoding=ISO-8859-1', 'commit', '-q', '-m', 'note pässwörd-42');
    assert.match(git(dir, 'cat-file', 'commit', 'HEAD'), /^encoding ISO-8859-1$/m);
    assert.match(String(scanPushForSecrets({ workspaceDir: dir, secretValues: ['pässwörd-42'] })), /secret|refus/i);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#439 r8: the encoding check uses the first walk\'s commit ids, so moving a ref between walks hides nothing', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pss-enc3-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    writeFileSync(join(dir, 'a.txt'), 'x\n');
    git(dir, 'add', 'a.txt');
    git(dir, 'commit', '-q', '-m', 'base');
    const base = git(dir, 'rev-parse', 'HEAD').trim();
    git(dir, '-c', 'i18n.commitEncoding=ISO-8859-1', 'commit', '-q', '--allow-empty', '-m', 'note pässwörd-43');
    const bad = git(dir, 'rev-parse', 'HEAD').trim();
    let moved = false;
    const res = scanPushForSecrets({ workspaceDir: dir, secretValues: ['pässwörd-43'], _runGit: (args, opts) => {
      // After the first (patch) walk, the agent rewinds the branch to its base.
      if (!moved && args.includes('--format=%H %e')) { moved = true; git(dir, 'update-ref', 'HEAD', base); }
      if (args.includes('--format=%H %e')) assert.ok(args.includes(bad), 'encoding walk names the recorded id');
      return spawnSync('git', args, { ...opts, encoding: 'utf8' });
    } });
    assert.match(String(res), /secret|refus/i);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#439 r8: a coverage write failure refuses the push instead of throwing out of finalization', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pss-cov-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    writeFileSync(join(dir, 'a.txt'), 'x\n');
    git(dir, 'add', 'a.txt');
    git(dir, 'commit', '-q', '-m', 'clean');
    const res = scanPushForSecrets({ workspaceDir: dir, onCoverage: () => { const e = new Error('no space'); e.code = 'ENOSPC'; throw e; } });
    assert.match(String(res), /could not record its coverage \(ENOSPC\); refusing/);
    // The empty-repo path records coverage too.
    const empty = mkdtempSync(join(tmpdir(), 'pss-cov0-'));
    try {
      execFileSync('git', ['init', '-q', empty]);
      assert.match(String(scanPushForSecrets({ workspaceDir: empty, onCoverage: () => { throw new Error('boom'); } })), /refusing/);
    } finally { rmSync(empty, { recursive: true, force: true }); }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#439 findSecretInLog strips the + marker: a clean added line starting with + passes, a secret on an added line is refused', () => {
  const log = (body) => `\x1enano-commit ${'a'.repeat(40)}\n\ndiff --git a/f b/f\n--- a/f\n+++ b/f\n@@ -0,0 +1 @@\n${body}\n`;
  // the secret value is "+x": only the marker would complete it, so a clean added "x" line passes
  assert.equal(findSecretInLog(log('+x = 1'), ['+x']), null);
  assert.equal(findSecretInLog(log('++x = 1'), ['+x']).kind, 'a secret value given to this job');
  assert.equal(findSecretInLog(log('+token s3cr3t-v4lue'), ['s3cr3t-v4lue']).kind, 'a secret value given to this job');
});

test('#439 pushScanEnv: credentials are removed by name and by value, config pairs stay consistent', async () => {
  const { pushScanEnv } = await import('./work/push-secret-scan.mjs');
  const tok = 'ghp_' + 'a'.repeat(36);
  const env = pushScanEnv({ PATH: '/bin', GITHUB_PAT: 'x1', GH_ENTERPRISE_TOKEN: 'x2', GH_PAT: 'x3', GITHUB_ENTERPRISE_TOKEN: 'x4', MY_AUTH: tok, GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'http.extraHeader', GIT_CONFIG_VALUE_0: `Authorization: ${tok}` }, [tok]);
  for (const k of ['GITHUB_PAT', 'GH_ENTERPRISE_TOKEN', 'GH_PAT', 'GITHUB_ENTERPRISE_TOKEN', 'MY_AUTH']) assert.equal(env[k], undefined, k);
  assert.ok(!Object.values(env).some((v) => String(v).includes(tok)));
  const n = Number(env.GIT_CONFIG_COUNT);
  for (let i = 0; i < n; i++) { assert.ok(env[`GIT_CONFIG_KEY_${i}`]); assert.ok(`GIT_CONFIG_VALUE_${i}` in env); }
  assert.equal(env.PATH, '/bin');
});

test('#439 r7: an inherited GIT_DIFF_OPTS=--unified=0 cannot drop the context a multi-line match needs', () => {
  const sec = 'line-one-SECRET\nline-two-SECRET';
  const ws = mkdtempSync(join(tmpdir(), 'nano-pss-'));
  try {
    execFileSync('git', ['init', '-q', '-b', 'main', ws]);
    writeFileSync(join(ws, 'a.txt'), 'a\nline-one-SECRET\n');
    git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'base');
    git(ws, 'update-ref', 'refs/remotes/origin/main', 'HEAD');
    writeFileSync(join(ws, 'a.txt'), 'a\nline-one-SECRET\nline-two-SECRET\n');
    git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'leak');
    const gitEnv = { ...process.env, GIT_DIFF_OPTS: '--unified=0', GIT_EXTERNAL_DIFF: 'false' };
    assert.match(scanPushForSecrets({ workspaceDir: ws, gitEnv, secretValues: [sec] }) || '', /secret value/);
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('#439 r7: pushScanEnv strips diff-shaping env', async () => {
  const { pushScanEnv } = await import('./work/push-secret-scan.mjs');
  const env = pushScanEnv({ PATH: '/bin', GIT_DIFF_OPTS: '-u0', GIT_EXTERNAL_DIFF: 'x', GIT_DIFF_PATH_COUNTER: '1', GIT_PAGER: 'x', PAGER: 'x' });
  for (const k of ['GIT_DIFF_OPTS', 'GIT_EXTERNAL_DIFF', 'GIT_DIFF_PATH_COUNTER', 'GIT_PAGER', 'PAGER']) assert.equal(env[k], undefined, k);
});

test('#439 r7: withCoverageGuard appends the hook pin after existing config pairs', async () => {
  const { withCoverageGuard } = await import('./work/finalize.mjs');
  const env = withCoverageGuard({ GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'a.b', GIT_CONFIG_VALUE_0: 'c' }, { pins: [['core.hooksPath', '/g']], env: { NANO_SCAN_COVERAGE: '/g/c.json' } });
  assert.equal(env.GIT_CONFIG_COUNT, '2');
  assert.equal(env.GIT_CONFIG_KEY_1, 'core.hooksPath');
  assert.equal(env.NANO_SCAN_COVERAGE, '/g/c.json');
  assert.equal(withCoverageGuard({ X: '1' }, null).X, '1');
});

test('#439 r8: withoutCoverageGuard keeps the auth-retry env and drops only the guard keys', async () => {
  const { withCoverageGuard, withoutCoverageGuard } = await import('./work/finalize.mjs');
  const base = { GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'a.b', GIT_CONFIG_VALUE_0: 'c', PATH: '/bin' };
  const guarded = withCoverageGuard(base, { pins: [['core.hooksPath', '/g']], env: { NANO_SCAN_COVERAGE: '/g/c.json' } });
  const retry = { ...guarded, GIT_TOKEN: 'fresh', GIT_ASKPASS: '/a/askpass' };
  delete retry.GIT_CONFIG_GLOBAL;
  const out = withoutCoverageGuard(retry, base, guarded);
  assert.equal(out.GIT_TOKEN, 'fresh');
  assert.equal(out.GIT_ASKPASS, '/a/askpass');
  assert.equal('GIT_CONFIG_GLOBAL' in out, false);
  assert.equal(out.GIT_CONFIG_COUNT, '1');
  assert.equal('GIT_CONFIG_KEY_1' in out, false);
  assert.equal('GIT_CONFIG_VALUE_1' in out, false);
  assert.equal('NANO_SCAN_COVERAGE' in out, false);
  assert.equal(out.GIT_CONFIG_KEY_0, 'a.b');
  assert.equal(out.PATH, '/bin');
});

test('issue #715: a blob:none clone rebased onto a newer base hydrates missing blobs and passes the scan (lazy fetch stays off)', () => {
  const up = mkdtempSync(join(tmpdir(), 'nano-pss-up-'));
  const ws = mkdtempSync(join(tmpdir(), 'nano-pss-pc-'));
  try {
    execFileSync('git', ['init', '-q', '-b', 'main', up]);
    git(up, 'config', 'uploadpack.allowFilter', 'true');
    git(up, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
    writeFileSync(join(up, 'f.txt'), 'v1\n'); git(up, 'add', '.'); git(up, 'commit', '-q', '-m', 'c1');
    rmSync(ws, { recursive: true, force: true });
    execFileSync('git', ['clone', '-q', '--filter=blob:none', '--single-branch', '-b', 'main', `file://${up}`, ws]);
    const start = git(ws, 'rev-parse', 'HEAD').trim();
    // Upstream moves on (two blob versions; the intermediate one never reaches the clone's checkout).
    writeFileSync(join(up, 'f.txt'), 'v2\n'); git(up, 'commit', '-q', '-am', 'c2');
    writeFileSync(join(up, 'f.txt'), 'v3\n'); git(up, 'commit', '-q', '-am', 'c3');
    git(ws, 'fetch', '-q', '--filter=blob:none', 'origin', 'main');
    git(ws, 'update-ref', 'refs/remotes/origin/main', 'FETCH_HEAD');
    // The agent's branch, rebased onto the new base: built without checking out the missing blobs.
    const tree = git(ws, 'rev-parse', 'FETCH_HEAD^{tree}').trim();
    const c = git(ws, 'commit-tree', tree, '-p', 'FETCH_HEAD', '-m', 'agent work').trim();
    git(ws, 'update-ref', 'refs/heads/main', c);
    const missing = spawnSync('git', ['-C', ws, 'rev-list', '--objects', '--missing=print', c, '--not', start], { encoding: 'utf8', env: { ...process.env, GIT_NO_LAZY_FETCH: '1' } }).stdout;
    assert.match(missing, /^\?[0-9a-f]{40}/m, 'precondition: the walk reaches missing blobs');
    assert.equal(scanPushForSecrets({ workspaceDir: ws, trustedTips: [start], pushArgs: ['origin', 'main'] }), null);
    // Without hydration (fetch steps fail), the refusal names git's stderr cause.
    const why = scanPushForSecrets({ workspaceDir: ws, trustedTips: [start], _runGit: (args, opts) => opts.hydrate ? { status: 1, stdout: '', stderr: 'nope' } : spawnSync('git', ['-C', ws, ...args], { encoding: 'utf8', env: { ...opts.env, GIT_NO_LAZY_FETCH: '1' } }) });
    assert.equal(why, null, 'already hydrated by the first scan');
  } finally { rmSync(up, { recursive: true, force: true }); rmSync(ws, { recursive: true, force: true }); }
});

test('issue #715: a git log failure includes git\'s stderr in the refusal', () => {
  const why = scanPushForSecrets({ workspaceDir: '/x', _runGit: (args) => args.includes('log') ? { status: 128, stdout: '', stderr: 'fatal: missing blob object \'abc\'\n' } : { status: 0, stdout: '' } });
  assert.match(why, /exited 128: fatal: missing blob object/);
});

test('issue #715: pushWithAuthRecovery runs a scan hydrate step as a credentialed fetch with the push env', () => {
  const seen = [];
  const runner = (args, opts) => { seen.push({ args, opts }); return { status: 0, stdout: '', stderr: '' }; };
  function* check() { const r = yield { args: ['fetch', 'origin', 'abc'], opts: { hydrate: { remote: 'origin', oids: ['abc'] } } }; assert.equal(r.status, 0); return 'stop'; }
  const out = runPushSync(pushWithAuthRecovery({ pushArgs: ['origin', 'x'], workspaceDir: '/nonexistent', gitEnv: { MARK: '1' }, token: null, prePushCheck: () => check() }), runner);
  assert.equal(out.push.refused, 'stop');
  const f = seen.find((s) => s.args.includes('fetch'));
  assert.ok(f && f.args.includes('abc') && f.opts.env.MARK === '1' && !f.opts.hydrate);
});

test('issue #715 r2: a hydrate step runs the fetch audits first; a refusal skips the fetch and fails the scan closed', () => {
  const seen = [];
  const runner = (args, opts) => { seen.push({ args, opts }); return { status: 0, stdout: '', stderr: '' }; };
  let got = null;
  function* check() { got = yield { args: ['fetch'], opts: { hydrate: { remote: 'origin', oids: ['abc'] } } }; return 'stop'; }
  runPushSync(pushWithAuthRecovery({ pushArgs: ['origin', 'x'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, prePushCheck: () => check(), hydrateRefusal: () => 'repository config sets fetch.bundleURI; remove it' }), runner);
  assert.equal(got.status, 1);
  assert.match(got.stderr, /fetch\.bundleURI/);
  assert.ok(!seen.some((s) => s.args.includes('fetch')));
});

test('issue #715 r2: a hydrate fetch uses the broker-resolved remote and the upload-pack SSH gate; the push keeps receive-pack', () => {
  const seen = [];
  const runner = (args, opts) => { seen.push({ args, opts }); return { status: 0, stdout: '', stderr: '' }; };
  function* check() { yield { args: ['fetch'], opts: { hydrate: { remote: 'origin', oids: ['abc'] } } }; return null; }
  const env = { NANO_SSH_ONLY_REPO: 'o/r', NANO_SSH_GATE_SERVICE: 'git-receive-pack' };
  runPushSync(pushWithAuthRecovery({ pushArgs: ['--repo=fork', 'x'], workspaceDir: '/nonexistent', gitEnv: env, token: null, prePushCheck: () => check(), hydrateRemote: 'fork', hydrateRefusal: () => null }), runner);
  const f = seen.find((s) => s.args.includes('abc'));
  assert.ok(f.args.includes('fork') && !f.args.includes('origin'));
  assert.equal(f.opts.env.NANO_SSH_GATE_SERVICE, 'git-upload-pack');
  const p = seen.find((s) => s.args.includes('push'));
  assert.equal(p.opts.env.NANO_SSH_GATE_SERVICE, 'git-receive-pack');
});

test('issue #715 r2: pushRemoteOf honours --repo', () => {
  assert.equal(pushRemoteOf(['--repo=fork', 'main']), 'fork');
  assert.equal(pushRemoteOf(['--repo', 'fork']), 'fork');
  assert.equal(pushRemoteOf(['up', 'main']), 'up');
  assert.equal(pushRemoteOf([]), 'origin');
});

test('issue #715 r3: hydrateStoreRefusal refuses a planted metadata symlink and a redirected store', async () => {
  const { hydrateStoreRefusal } = await import('./lib/fetch-head-isolation.mjs');
  const { mkdirSync, symlinkSync } = await import('node:fs');
  const dir = mkdtempSync(join(tmpdir(), 'nano-hyd-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    assert.equal(hydrateStoreRefusal(dir), null);
    const out = mkdtempSync(join(tmpdir(), 'nano-hyd-out-'));
    rmSync(join(dir, '.git', 'objects', 'pack'), { recursive: true, force: true });
    symlinkSync(out, join(dir, '.git', 'objects', 'pack'));
    assert.match(hydrateStoreRefusal(dir), /symlink/);
    rmSync(join(dir, '.git', 'objects', 'pack'));
    mkdirSync(join(dir, '.git', 'objects', 'pack'));
    writeFileSync(join(dir, '.git', 'commondir'), '/elsewhere\n');
    assert.match(hydrateStoreRefusal(dir), /redirects the repository store/);
    rmSync(out, { recursive: true, force: true });
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('issue #715 r3: a failed hydration is named when the scan then fails', () => {
  const runGit = (args, opts) => {
    if (opts?.hydrate) return { status: 1, stdout: '', stderr: 'git (nano): hydration refused — repository config sets fetch.bundleURI; remove it\n' };
    if (args.includes('rev-parse') && args.includes('--verify')) return { status: 0, stdout: 'a'.repeat(40) + '\n', stderr: '' };
    if (args.includes('--remotes')) return { status: 0, stdout: '', stderr: '' };
    if (args.includes('remote.origin.promisor')) return { status: 0, stdout: 'true\n', stderr: '' };
    if (args.includes('--missing=print')) return { status: 0, stdout: '?' + 'b'.repeat(40) + '\n', stderr: '' };
    if (args.includes('log')) return { status: 128, stdout: '', stderr: 'fatal: missing blob object\n' };
    return { status: 0, stdout: '', stderr: '' };
  };
  const why = scanPushForSecrets({ workspaceDir: '/nonexistent', gitEnv: {}, pushArgs: ['origin', 'x'], secretValues: [], _runGit: runGit });
  assert.match(why, /missing blob object/);
  assert.match(why, /hydrating missing blobs failed: .*fetch\.bundleURI/);
});

test('issue #715 r7: a missing boundary-parent blob of a modified file is hydrated (else refused with git\'s stderr); a failed hydrate is retried by the next scan', () => {
  const up = mkdtempSync(join(tmpdir(), 'nano-pss-bup-'));
  const ws = mkdtempSync(join(tmpdir(), 'nano-pss-bpc-'));
  try {
    execFileSync('git', ['init', '-q', '-b', 'main', up]);
    git(up, 'config', 'uploadpack.allowFilter', 'true');
    git(up, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
    writeFileSync(join(up, 'f.txt'), 'v1\n'); git(up, 'add', '.'); git(up, 'commit', '-q', '-m', 'c1');
    rmSync(ws, { recursive: true, force: true });
    execFileSync('git', ['clone', '-q', '--filter=blob:none', '--single-branch', '-b', 'main', `file://${up}`, ws]);
    writeFileSync(join(up, 'f.txt'), 'v2\n'); git(up, 'commit', '-q', '-am', 'c2');
    git(ws, 'fetch', '-q', '--filter=blob:none', 'origin', 'main');
    const base = git(ws, 'rev-parse', 'FETCH_HEAD').trim();
    git(ws, 'update-ref', 'refs/remotes/origin/main', base);
    const oldBlob = git(ws, 'rev-parse', `${base}:f.txt`).trim();
    const lazyOff = { ...process.env, GIT_NO_LAZY_FETCH: '1' };
    assert.notEqual(spawnSync('git', ['-C', ws, 'cat-file', '-e', oldBlob], { env: lazyOff }).status, 0, 'precondition: the boundary blob is missing');
    // The agent's commit on the new base modifies f.txt (its new blob is local).
    const blob = execFileSync('git', ['-C', ws, 'hash-object', '-w', '--stdin'], { input: 'v3\n', encoding: 'utf8' }).trim();
    const tree = execFileSync('git', ['-C', ws, 'mktree'], { input: `100644 blob ${blob}\tf.txt\n`, encoding: 'utf8' }).trim();
    const c = git(ws, 'commit-tree', tree, '-p', base, '-m', 'agent work').trim();
    git(ws, 'update-ref', 'refs/heads/main', c);
    const ml = spawnSync('git', ['-C', ws, 'rev-list', '--objects', '--missing=print', c, '--not', base], { encoding: 'utf8', env: lazyOff }).stdout;
    assert.doesNotMatch(ml, /^\?/m, 'precondition: the walk itself lists nothing missing');
    const real = (args, opts) => spawnSync('git', ['-C', ws, ...args], { encoding: 'utf8', env: opts.hydrate ? opts.env : { ...opts.env, GIT_NO_LAZY_FETCH: '1' } });
    const fetched = [];
    // A transient hydrate failure: the boundary blob was requested, and the scan refuses naming git's stderr.
    const why = scanPushForSecrets({ workspaceDir: ws, trustedTips: [base], pushArgs: ['origin', 'main'], _runGit: (args, opts) => { if (opts.hydrate) { fetched.push(...opts.hydrate.oids); return { status: 128, stdout: '', stderr: 'fatal: transient network error\n' }; } return real(args, opts); } });
    assert.ok(fetched.includes(oldBlob), 'the boundary-parent blob is hydrated');
    assert.match(why, /could not complete \(git log exited/);
    assert.match(why, /hydrating missing blobs failed: fatal: transient network error/);
    // The next scan (a push retry) tries the hydrate again — nothing was cached — and passes.
    fetched.length = 0;
    assert.equal(scanPushForSecrets({ workspaceDir: ws, trustedTips: [base], pushArgs: ['origin', 'main'], _runGit: (args, opts) => { if (opts.hydrate) fetched.push(...opts.hydrate.oids); return real(args, opts); } }), null);
    assert.ok(fetched.includes(oldBlob), 'the retry fetches again');
    assert.equal(spawnSync('git', ['-C', ws, 'cat-file', '-e', oldBlob], { env: lazyOff }).status, 0);
  } finally { rmSync(up, { recursive: true, force: true }); rmSync(ws, { recursive: true, force: true }); }
});

test('issue #715 r10: an inherited blob modified by a LATER walked commit (unrelated first commit) is hydrated, with batched presence checks', () => {
  const up = mkdtempSync(join(tmpdir(), 'nano-pss-iup-'));
  const ws = mkdtempSync(join(tmpdir(), 'nano-pss-ipc-'));
  try {
    execFileSync('git', ['init', '-q', '-b', 'main', up]);
    git(up, 'config', 'uploadpack.allowFilter', 'true');
    git(up, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
    writeFileSync(join(up, 'f.txt'), 'v1\n'); git(up, 'add', '.'); git(up, 'commit', '-q', '-m', 'c1');
    rmSync(ws, { recursive: true, force: true });
    execFileSync('git', ['clone', '-q', '--filter=blob:none', '--single-branch', '-b', 'main', `file://${up}`, ws]);
    writeFileSync(join(up, 'f.txt'), 'v2\n'); git(up, 'commit', '-q', '-am', 'c2');
    git(ws, 'fetch', '-q', '--filter=blob:none', 'origin', 'main');
    const base = git(ws, 'rev-parse', 'FETCH_HEAD').trim();
    git(ws, 'update-ref', 'refs/remotes/origin/main', base);
    const oldBlob = git(ws, 'rev-parse', `${base}:f.txt`).trim();
    const lazyOff = { ...process.env, GIT_NO_LAZY_FETCH: '1' };
    assert.notEqual(spawnSync('git', ['-C', ws, 'cat-file', '-e', oldBlob], { env: lazyOff }).status, 0, 'precondition: the inherited blob is missing');
    const mk = (entries, parent, msg) => {
      const tree = execFileSync('git', ['-C', ws, 'mktree'], { input: entries.map(([n, v]) => `100644 blob ${execFileSync('git', ['-C', ws, 'hash-object', '-w', '--stdin'], { input: v, encoding: 'utf8' }).trim()}\t${n}\n`).join(''), encoding: 'utf8' }).trim();
      return git(ws, 'commit-tree', tree, '-p', parent, '-m', msg).trim();
    };
    // First walked commit touches only an unrelated file; f.txt keeps the base's (missing) blob.
    const t1 = execFileSync('git', ['-C', ws, 'mktree', '--missing'], { input: `100644 blob ${oldBlob}\tf.txt\n100644 blob ${execFileSync('git', ['-C', ws, 'hash-object', '-w', '--stdin'], { input: 'g\n', encoding: 'utf8' }).trim()}\tg.txt\n`, encoding: 'utf8' }).trim();
    const c1 = git(ws, 'commit-tree', t1, '-p', base, '-m', 'unrelated').trim();
    const c2 = mk([['f.txt', 'v3\n'], ['g.txt', 'g\n']], c1, 'modify f');
    git(ws, 'update-ref', 'refs/heads/main', c2);
    const real = (args, opts) => spawnSync('git', ['-C', ws, ...args], { encoding: 'utf8', env: opts.hydrate ? opts.env : { ...opts.env, GIT_NO_LAZY_FETCH: '1' } });
    const fetched = []; const calls = [];
    assert.equal(scanPushForSecrets({ workspaceDir: ws, trustedTips: [base], pushArgs: ['origin', 'main'], _runGit: (args, opts) => { calls.push(args); if (opts.hydrate) fetched.push(...opts.hydrate.oids); return real(args, opts); } }), null);
    assert.ok(fetched.includes(oldBlob), 'the inherited blob is hydrated');
    assert.ok(!calls.some((a) => a.includes('cat-file') || a.includes('diff-tree')), 'no per-blob / per-parent subprocess');
    // #715 r11: git < 2.45 dies on a missing --no-walk tip; every presence check must pass --ignore-missing.
    assert.ok(calls.filter((a) => a.includes('--no-walk') && a.includes('rev-list')).every((a) => a.includes('--ignore-missing')));
  } finally { rmSync(up, { recursive: true, force: true }); rmSync(ws, { recursive: true, force: true }); }
});

test('issue #715 r7: a refused hydrate audit is not cached — the next hydrate step and the next push re-audit', () => {
  const calls = [];
  const runner = (args) => { calls.push(args); return { status: 0, stdout: '', stderr: '' }; };
  let audits = 0;
  const refusal = () => (++audits === 1 ? 'probe timed out' : null);
  const results = [];
  function* check() {
    results.push(yield { args: ['fetch'], opts: { hydrate: { remote: 'origin', oids: ['a1'] } } });
    results.push(yield { args: ['fetch'], opts: { hydrate: { remote: 'origin', oids: ['a2'] } } });
    return 'stop';
  }
  runPushSync(pushWithAuthRecovery({ pushArgs: ['origin', 'x'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, prePushCheck: () => check(), hydrateRefusal: refusal }), runner);
  assert.equal(results[0].status, 1);
  assert.equal(results[1].status, 0, 'the second step re-audits after a refusal');
  assert.ok(calls.some((a) => a.includes('a2')) && !calls.some((a) => a.includes('a1')));
  // A second push (retry) re-audits from scratch.
  audits = 0; calls.length = 0; results.length = 0;
  runPushSync(pushWithAuthRecovery({ pushArgs: ['origin', 'x'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, prePushCheck: () => check(), hydrateRefusal: refusal }), runner);
  assert.equal(audits, 2);
});

test('issue #715 r11: a passed hydrate audit is never cached — every fetch attempt (incl. the auth retry) re-audits', () => {
  const calls = [];
  const runner = (args) => { calls.push(args); return { status: 0, stdout: '', stderr: '' }; };
  let audits = 0;
  const refusal = () => (++audits === 2 ? 'store swapped' : null);
  const results = [];
  function* check() {
    results.push(yield { args: ['fetch'], opts: { hydrate: { remote: 'origin', oids: ['a1'] } } });
    results.push(yield { args: ['fetch'], opts: { hydrate: { remote: 'origin', oids: ['a2'] } } });
    return 'stop';
  }
  runPushSync(pushWithAuthRecovery({ pushArgs: ['origin', 'x'], workspaceDir: '/nonexistent', gitEnv: {}, token: null, prePushCheck: () => check(), hydrateRefusal: refusal }), runner);
  assert.equal(results[0].status, 0);
  assert.equal(results[1].status, 1, 'the audit after a pass is run again and its refusal honoured');
  assert.ok(calls.some((a) => a.includes('a1')) && !calls.some((a) => a.includes('a2')));
});
