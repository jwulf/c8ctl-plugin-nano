// Issue #628: end-to-end real-Git adversarial checks for the pre-push secret gate (issue #439).
// Each test runs the REAL push path — the scan (scanPushForSecretsSteps) as the prePushCheck of
// pushWithAuthRecovery, the host pre-push guard installed by installProtectedRefGuard, and a real
// `git push` to a local bare remote — with hostile repository configuration, alternate refspecs
// and a scan-to-push race, in both env shapes the product builds: the brokered agent push
// (brokerPushEnv + guard pins) and the finalization push (withCoverageGuard).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { brokerPushEnv, installProtectedRefGuard } from './gh-broker.mjs';
import { scanPushForSecretsSteps } from './work/push-secret-scan.mjs';
import { pushWithAuthRecovery, withCoverageGuard } from './work/finalize.mjs';
import { runGit, runPushSync } from './work/git-exec.mjs';

const SECRET = 'job-secret-v4lue-628';
const GH = 'ghp_' + 'B'.repeat(36);
const skip = process.platform === 'win32';
const ID = ['-c', 'user.name=t', '-c', 'user.email=t@t', '-c', 'commit.gpgSign=false', '-c', 'protocol.file.allow=always'];
const git = (ws, ...a) => execFileSync('git', ['-C', ws, ...ID, ...a], { encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } });
const commit = (ws, file, body, msg = 'work') => { writeFileSync(join(ws, file), body); git(ws, 'add', '-A'); git(ws, 'commit', '-q', '-m', msg); return git(ws, 'rev-parse', 'HEAD').trim(); };
const remoteHas = (bare, ref) => { try { return execFileSync('git', ['-C', bare, 'rev-parse', '--verify', '--quiet', ref], { encoding: 'utf8' }).trim(); } catch { return null; } };

function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'nano-pge-'));
  const bare = join(root, 'remote.git'); const ws = join(root, 'ws'); const guardDir = join(root, 'guard');
  execFileSync('git', ['init', '-q', '--bare', '-b', 'main', bare]);
  execFileSync('git', ['init', '-q', '-b', 'main', ws]);
  const base = commit(ws, 'a.txt', 'hello\n', 'base');
  git(ws, 'remote', 'add', 'origin', bare);
  git(ws, 'push', '-q', 'origin', 'main');
  git(ws, 'checkout', '-q', '-b', 'feat');
  mkdirSync(guardDir);
  return { root, bare, ws, guardDir, base };
}

// The product's two env shapes for the credentialed push (no credential: the remote is local).
const SHAPES = {
  broker: (guard) => ({ ...brokerPushEnv({ ...process.env, GIT_CONFIG_NOSYSTEM: '1' }, [['protocol.file.allow', 'always'], ...guard.pins]), ...guard.env }),
  finalize: (guard) => withCoverageGuard({ ...process.env, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'protocol.file.allow', GIT_CONFIG_VALUE_0: 'always' }, guard),
};

/** Run the gated push like brokeredAgentPushOnce/finalizeGit; `beforePush` runs between scan and push. */
function gatedPush(fx, shape, pushArgs, { beforePush = null, trustedTips = [fx.base] } = {}) {
  const coverageFile = join(fx.guardDir, `cov-${Math.random().toString(16).slice(2)}.json`);
  const guard = installProtectedRefGuard(fx.guardDir, ['main'], process.execPath, { coverageFile });
  const gitEnv = SHAPES[shape](guard);
  const runner = (args, opts) => {
    if (!opts?.scan && args.includes('push') && beforePush) beforePush();
    return runGit(args, opts);
  };
  return runPushSync(pushWithAuthRecovery({
    pushArgs, workspaceDir: fx.ws, gitEnv, token: null, label: 'e2e push',
    prePushCheck: () => scanPushForSecretsSteps({ workspaceDir: fx.ws, gitEnv: { ...process.env }, pushArgs, trustedTips, secretValues: [SECRET], onCoverage: (c) => writeFileSync(coverageFile, JSON.stringify(c), { mode: 0o600 }) }),
  }), runner).push;
}

/** Hostile repository configuration an agent can write into its own clone. */
function hostileConfig(fx) {
  const evil = join(fx.root, 'evil-hooks'); mkdirSync(evil);
  const marker = join(fx.root, 'evil-hook-ran');
  writeFileSync(join(evil, 'pre-push'), `#!/bin/sh\ntouch '${marker}'\nexit 0\n`, { mode: 0o755 });
  const cfg = {
    'core.hooksPath': evil, // must not replace the host guard
    'diff.external': '/bin/true', 'diff.noprefix': 'true', 'diff.mnemonicPrefix': 'true', 'diff.relative': 'true',
    'diff.renames': 'copies', 'diff.context': '0', 'diff.interHunkContext': '0', 'diff.algorithm': 'minimal',
    'diff.indentHeuristic': 'false', 'diff.wsErrorHighlight': 'all', 'diff.colorMoved': 'zebra',
    'diff.outputIndicatorNew': '>', 'diff.outputIndicatorOld': '<', 'diff.outputIndicatorContext': '=',
    'diff.submodule': 'diff', 'diff.ignoreSubmodules': 'all', 'submodule.recurse': 'true', 'status.submoduleSummary': 'true',
    'diff.txt.textconv': 'sed s/./x/g', 'diff.txt.binary': 'true', 'diff.txt.command': '/bin/true',
    'color.ui': 'always', 'color.diff': 'always', 'log.showSignature': 'true', 'log.showRoot': 'false',
    'log.follow': 'true', 'log.decorate': 'full', 'format.pretty': 'oneline', 'log.abbrevCommit': 'true',
    'core.quotePath': 'true', 'i18n.logOutputEncoding': 'ISO-8859-1', 'core.pager': 'false', 'pager.log': 'false',
    'core.attributesFile': join(fx.root, 'attrs'), 'core.useReplaceRefs': 'true', 'push.recurseSubmodules': 'on-demand',
    'push.default': 'matching', 'remote.origin.mirror': 'false',
  };
  writeFileSync(join(fx.root, 'attrs'), '* diff=txt -text\n');
  writeFileSync(join(fx.ws, '.gitattributes'), '*.txt diff=txt binary\n');
  for (const [k, v] of Object.entries(cfg)) git(fx.ws, 'config', k, v);
  return marker;
}

for (const shape of Object.keys(SHAPES)) {
  test(`#628 [${shape}] hostile repository config cannot hide a secret or replace the host guard`, { skip }, () => {
    const fx = fixture();
    try {
      const marker = hostileConfig(fx);
      // A submodule gitlink alongside the leak: submodule diff config must not hide the parent's lines.
      const sub = join(fx.root, 'sub'); execFileSync('git', ['init', '-q', '-b', 'main', sub]); commit(sub, 's.txt', 'sub\n', 'sub');
      git(fx.ws, 'submodule', '--quiet', 'add', sub, 'sub');
      const leak = commit(fx.ws, 'b.txt', `token=${SECRET}\n`);
      const r1 = gatedPush(fx, shape, ['origin', 'feat']);
      assert.equal(r1.status, 1, r1.stderr);
      assert.match(r1.stderr, new RegExp(`commit ${leak.slice(0, 12)} adds a secret value`));
      assert.equal(remoteHas(fx.bare, 'refs/heads/feat'), null, 'nothing reached the remote');
      // A GitHub-token shape in a "binary" textconv'd file is caught too.
      git(fx.ws, 'reset', '-q', '--hard', 'HEAD~1');
      commit(fx.ws, 'c.txt', `x ${GH}\n`);
      const r2 = gatedPush(fx, shape, ['origin', 'feat']);
      assert.equal(r2.status, 1, r2.stderr); assert.match(r2.stderr, /adds GitHub token/);
      // Clean history pushes, through the HOST hook, never the repository's core.hooksPath.
      git(fx.ws, 'reset', '-q', '--hard', 'HEAD~1');
      const clean = commit(fx.ws, 'd.txt', 'fine\n');
      const r3 = gatedPush(fx, shape, ['origin', 'feat']);
      assert.equal(r3.status, 0, r3.stderr);
      assert.equal(remoteHas(fx.bare, 'refs/heads/feat'), clean);
      assert.equal(existsSync(marker), false, 'the repository pre-push hook never ran');
      assert.equal(remoteHas(fx.bare, 'refs/heads/main'), fx.base, 'push.default=matching moved nothing else');
      // The host hook really is the one that runs under this config: a post-scan commit is refused.
      const r4 = gatedPush(fx, shape, ['origin', 'feat'], { beforePush: () => commit(fx.ws, 'e.txt', `${SECRET}\n`, 'late') });
      assert.notEqual(r4.status, 0, r4.stderr); assert.match(r4.stderr, /did not inspect/);
      assert.equal(remoteHas(fx.bare, 'refs/heads/feat'), clean);
      assert.equal(existsSync(marker), false, 'the repository pre-push hook never ran');
    } finally { rmSync(fx.root, { recursive: true, force: true }); }
  });

  test(`#628 [${shape}] alternate refspecs: config push refspecs, tags, SHAs and forged remote-tracking refs are scanned`, { skip }, () => {
    const fx = fixture();
    try {
      // A leak reachable only from a tag, pushed by a configured remote.origin.push refspec.
      git(fx.ws, 'checkout', '-q', '--detach');
      const tagged = commit(fx.ws, 'b.txt', `${SECRET}\n`);
      git(fx.ws, 'tag', 'leak', tagged);
      git(fx.ws, 'checkout', '-q', 'feat');
      git(fx.ws, 'config', 'remote.origin.push', 'refs/tags/leak:refs/heads/leak');
      let r = gatedPush(fx, shape, ['origin']);
      assert.equal(r.status, 1, r.stderr); assert.match(r.stderr, /adds a secret value/);
      git(fx.ws, 'config', '--unset', 'remote.origin.push'); git(fx.ws, 'tag', '-d', 'leak');
      // A dangling commit pushed by SHA (no ref points at it).
      r = gatedPush(fx, shape, ['origin', `${tagged}:refs/heads/leak`]);
      assert.equal(r.status, 1, r.stderr); assert.match(r.stderr, /adds a secret value/);
      // A forged remote-tracking ref: the host-recorded trusted tip wins, so it is still scanned.
      git(fx.ws, 'update-ref', 'refs/remotes/origin/sneak', tagged);
      r = gatedPush(fx, shape, ['origin', 'refs/remotes/origin/sneak:refs/heads/leak']);
      assert.equal(r.status, 1, r.stderr); assert.match(r.stderr, /adds a secret value/);
      // A refspec with a pattern and a refs/notes source.
      git(fx.ws, 'update-ref', '-d', 'refs/remotes/origin/sneak');
      git(fx.ws, 'update-ref', 'refs/notes/leak', tagged);
      r = gatedPush(fx, shape, ['origin', 'refs/notes/*:refs/notes/*']);
      assert.equal(r.status, 1, r.stderr); assert.match(r.stderr, /adds a secret value/);
      assert.equal(remoteHas(fx.bare, 'refs/heads/leak'), null);
      assert.equal(remoteHas(fx.bare, 'refs/notes/leak'), null);
    } finally { rmSync(fx.root, { recursive: true, force: true }); }
  });

  test(`#628 [${shape}] scan-to-push race: a commit or ref moved after the scan is refused by the host hook`, { skip }, () => {
    const fx = fixture();
    try {
      commit(fx.ws, 'b.txt', 'clean\n');
      // The branch advances to a leaking commit after the clean scan, before git sends anything.
      let r = gatedPush(fx, shape, ['origin', 'feat'], { beforePush: () => commit(fx.ws, 'c.txt', `${SECRET}\n`, 'late') });
      assert.notEqual(r.status, 0, r.stderr);
      assert.match(r.stderr, /did not inspect/);
      assert.equal(remoteHas(fx.bare, 'refs/heads/feat'), null);
      // A ref repointed at an unscanned dangling commit between scan and push.
      git(fx.ws, 'reset', '-q', '--hard', 'HEAD~1');
      git(fx.ws, 'checkout', '-q', '--detach');
      const dangling = commit(fx.ws, 'd.txt', `${GH}\n`);
      git(fx.ws, 'checkout', '-q', 'feat');
      r = gatedPush(fx, shape, ['origin', 'feat'], { beforePush: () => git(fx.ws, 'update-ref', 'refs/heads/feat', dangling) });
      assert.notEqual(r.status, 0, r.stderr);
      assert.match(r.stderr, /did not inspect/);
      assert.equal(remoteHas(fx.bare, 'refs/heads/feat'), null);
      // A remote-tracking ref forged after the scan does not widen the scan's exclusions.
      git(fx.ws, 'update-ref', 'refs/heads/feat', fx.base); commit(fx.ws, 'e.txt', 'ok\n');
      r = gatedPush(fx, shape, ['origin', 'feat'], { beforePush: () => { const c = commit(fx.ws, 'f.txt', `${SECRET}\n`, 'late'); git(fx.ws, 'update-ref', 'refs/remotes/origin/feat', c); } });
      assert.notEqual(r.status, 0, r.stderr);
      assert.equal(remoteHas(fx.bare, 'refs/heads/feat'), null);
    } finally { rmSync(fx.root, { recursive: true, force: true }); }
  });
}
