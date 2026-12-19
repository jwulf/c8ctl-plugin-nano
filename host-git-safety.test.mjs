// Issue #684: host-side git in an agent workspace never runs repository-controlled code.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { provisionRepo } from './work/provision.mjs';
import { finalizeGit } from './work/finalize.mjs';
import { hostGitEnv, HOST_GIT_SAFE_CONFIG } from './lib/host-git-env.mjs';

const gitOk = spawnSync('git', ['--version']).status === 0 && process.platform !== 'win32';
function g(args, cwd) {
  const r = spawnSync('git', args, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')}: ${r.stderr}`);
  return r.stdout.trim();
}

test('hostGitEnv appends pins after existing env config and is idempotent', () => {
  const e = hostGitEnv({ GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'core.fsmonitor', GIT_CONFIG_VALUE_0: '/evil', GIT_EXTERNAL_DIFF: '/evil' });
  assert.equal(e.GIT_CONFIG_COUNT, String(1 + HOST_GIT_SAFE_CONFIG.length));
  assert.equal(e.GIT_CONFIG_KEY_0, 'core.fsmonitor');
  const keys = Object.keys(e).filter((k) => k.startsWith('GIT_CONFIG_KEY_')).map((k) => e[k]);
  assert.ok(keys.includes('core.hooksPath'));
  assert.equal(e.GIT_EXTERNAL_DIFF, undefined);
  assert.equal(hostGitEnv(e), e);
});

test('provisionRepo + finalizeGit run no planted hooks, fsmonitor or filters', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-684-'));
  try {
    const src = join(root, 'src');
    mkdirSync(src);
    g(['init', '-q', '-b', 'main', src]);
    g(['-c', 'user.name=s', '-c', 'user.email=s@example.com', 'commit', '-q', '--allow-empty', '-m', 'seed'], src);
    const origin = join(root, 'origin.git');
    g(['clone', '-q', '--bare', src, origin]);
    const runDir = mkdtempSync(join(root, 'run-'));
    const envelope = { schemaVersion: 1, repository: { provider: 'github', url: origin, submodules: false }, branch: { base: 'main', create: 'feat/x', push: true }, setup: { commands: [], env: {}, secretRefs: [] }, task: { allowPr: false } };
    const prov = provisionRepo({ envelope, token: null, runDir });
    const ws = prov.workspaceDir;
    // The "agent" commits, then plants executable repo config.
    writeFileSync(join(ws, 'a.txt'), 'hello\n');
    g(['add', 'a.txt'], ws);
    g(['-c', 'user.name=a', '-c', 'user.email=a@example.com', 'commit', '-q', '-m', 'work'], ws);
    const marker = join(root, 'pwned');
    const evil = join(root, 'evil.sh');
    writeFileSync(evil, `#!/bin/sh\necho "$0 $*" >> '${marker}'\ncat >/dev/null 2>&1 || true\nexit 0\n`);
    chmodSync(evil, 0o755);
    const hooks = join(ws, '.git', 'hooks');
    mkdirSync(hooks, { recursive: true });
    for (const h of ['pre-push', 'post-checkout', 'reference-transaction', 'post-merge', 'pre-auto-gc', 'push-to-checkout', 'post-rewrite']) {
      writeFileSync(join(hooks, h), `#!/bin/sh\n'${evil}' hook-${h}\n`); chmodSync(join(hooks, h), 0o755);
    }
    g(['config', 'core.fsmonitor', evil], ws);
    g(['config', 'filter.evil.clean', evil], ws);
    g(['config', 'filter.evil.smudge', evil], ws);
    g(['config', 'diff.external', evil], ws);
    g(['config', 'remote.origin.uploadpack', evil], ws);
    g(['config', 'remote.origin.receivepack', evil], ws);
    g(['config', 'diff.evil.textconv', evil], ws);
    writeFileSync(join(ws, '.git', 'info', 'attributes'), '* filter=evil diff=evil\n');
    // Sanity: the plant is live for plain git in the workspace.
    spawnSync('git', ['status'], { cwd: ws });
    assert.ok(existsSync(marker), 'planted fsmonitor runs under plain git');
    rmSync(marker);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, JSON.stringify(out));
    assert.equal(existsSync(marker), false, 'no repository-controlled program ran during finalizeGit');
    assert.equal(g(['rev-parse', 'refs/heads/feat/x'], origin), g(['rev-parse', 'HEAD'], ws));
  } finally { rmSync(root, { recursive: true, force: true }); }
});
