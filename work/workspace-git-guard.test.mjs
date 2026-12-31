import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createGitRunner } from '../agent-checkpoint.mjs';
import { appendGitConfigEnv } from '../lib/host-git-env.mjs';
import { writeAskpass } from './git-exec.mjs';
import { guardWorkspaceGit, routePins } from './workspace-git-guard.mjs';

const posix = { skip: process.platform === 'win32' && 'POSIX shell scripts' };
const U = 'https://x-access-token@github.com/acme/app.git';
const host = () => ({ hostProxy: 'http://proxy.example.com:3128', hostCaInfo: '/host/ca.pem', hostCaPath: null, hostSslVerify: true });

function repo(t) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-guard-git-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const env = { PATH: process.env.PATH, HOME: dir, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null' };
  const git = (...a) => execFileSync('git', a, { cwd: dir, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
  git('init', '-q', '-b', 'main');
  git('remote', 'add', 'origin', U);
  return { dir, env, git };
}

test('routePins wins over every http setting the repository gives the URL', posix, (t) => {
  const { dir, env, git } = repo(t);
  for (const p of ['http', `http.${U}`, 'http.https://github.com/']) { git('config', `${p}.proxy`, 'http://agent.example.com'); git('config', `${p}.sslVerify`, 'false'); git('config', `${p}.sslCAInfo`, '/agent/ca'); }
  git('config', 'remote.origin.proxy', 'http://agent.example.com');
  const pinned = appendGitConfigEnv(env, routePins([U, U], env, { _hostHttp: host }));
  const get = (...a) => execFileSync('git', ['config', ...a], { cwd: dir, env: pinned, encoding: 'utf8' }).trim();
  assert.equal(get('--get-urlmatch', 'http.proxy', U), 'http://proxy.example.com:3128');
  assert.equal(get('--get-urlmatch', 'http.sslVerify', U), 'true');
  assert.equal(get('--get-urlmatch', 'http.sslCAInfo', U), '/host/ca.pem');
  assert.equal(get('--get', 'remote.origin.proxy'), 'http://proxy.example.com:3128');
  assert.deepEqual(routePins(['git@github.com:acme/app.git'], env, { _hostHttp: host }), []);
});

test('an operator who switched certificate checks off keeps them off', () => {
  const pins = Object.fromEntries(routePins([U], {}, { _hostHttp: () => ({ hostSslVerify: false }) }));
  assert.equal(pins[`http.${U}.sslVerify`], 'false');
});

test('the guarded checkpoint runner stages the worktree without running a program of the repository', posix, async (t) => {
  const { dir, env, git } = repo(t);
  const ran = join(dir, '.git', 'ran');
  const plant = join(dir, '.git', 'plant.sh');
  writeFileSync(plant, `#!/bin/sh\necho "$0" >> '${ran}'\nexit 1\n`, { mode: 0o755 });
  git('config', 'core.fsmonitor', plant);
  git('config', 'filter.x.clean', plant); git('config', 'filter.x.required', 'true');
  git('config', 'extensions.worktreeConfig', 'true');
  git('config', '--worktree', 'filter.y.process', plant);
  writeFileSync(join(dir, '.git', 'info', 'attributes'), '*.txt filter=x\n*.md filter=y\n');
  writeFileSync(join(dir, 'a.txt'), 'a\n'); writeFileSync(join(dir, 'b.md'), 'b\n');
  rmSync(ran, { force: true });
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { env, originUrl: U, _hostHttp: host });
  const add = await run(['add', '-A'], { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } });
  assert.equal(add.status, 0, add.stderr);
  assert.equal((await run(['status', '--porcelain'])).status, 0);
  assert.equal((await run(['cat-file', 'blob', ':a.txt'], { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } })).stdout, 'a\n');
  assert.equal(existsSync(ran), false);
});

test('the guarded checkpoint runner records a submodule without running a program of its config', posix, async (t) => {
  const { dir, env, git } = repo(t);
  const id = ['-c', 'user.name=t', '-c', 'user.email=t@example.com'];
  const ran = join(dir, '.git', 'ran');
  const plant = join(dir, '.git', 'plant.sh');
  writeFileSync(plant, `#!/bin/sh\necho x >> '${ran}'\nexit 1\n`, { mode: 0o755 });
  git('init', '-q', 'sub'); writeFileSync(join(dir, 'sub', 'f'), 'a\n');
  git('-C', 'sub', 'add', 'f'); git(...id, '-C', 'sub', 'commit', '-qm', 'one');
  git('add', 'sub'); git(...id, 'commit', '-qm', 'one');
  git(...id, '-C', 'sub', 'commit', '-q', '--allow-empty', '-m', 'two');
  git('-C', 'sub', 'config', 'core.fsmonitor', plant); git('-C', 'sub', 'config', 'filter.z.clean', plant);
  writeFileSync(join(dir, 'sub', '.git', 'info', 'attributes'), '* filter=z\n');
  writeFileSync(join(dir, 'sub', 'f'), 'b\n'); writeFileSync(join(dir, 'new.txt'), 'new\n');
  git('status', '--porcelain');
  assert.equal(existsSync(ran), true, 'control: plain git runs it');
  rmSync(ran);
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { env, originUrl: U, _hostHttp: host });
  assert.match((await run(['status', '--porcelain'])).stdout, /^ M sub$/m, 'a moved submodule still shows');
  assert.equal((await run(['diff', '--name-only', '--ignore-submodules=none', 'HEAD'])).stdout.trim(), 'sub');
  const add = await run(['add', '-A']);
  assert.equal(add.status, 0, add.stderr);
  assert.equal(existsSync(ran), false);
  assert.equal(git('rev-parse', ':sub'), git('-C', 'sub', 'rev-parse', 'HEAD'));
  assert.equal(git('ls-files', 'new.txt'), 'new.txt');
});

test('the guarded checkpoint runner refuses a remote command once origin leads elsewhere', posix, async (t) => {
  for (const change of [
    ['remote.origin.url', 'https://agent.example.com/acme/app.git'], ['remote.origin.pushurl', 'https://agent.example.com/a.git'],
    ['url.https://agent.example.com/.insteadOf', 'https://x-access-token@github.com/'],
  ]) {
    const { dir, env, git } = repo(t);
    git('config', ...change);
    const seen = [];
    const real = createGitRunner({ cwd: dir, env });
    const run = guardWorkspaceGit((a, o) => { seen.push(a[0]); return real(a, o); }, { env, originUrl: U, _hostHttp: host });
    assert.match((await run(['push', '--quiet', 'origin', 'HEAD:x'])).stderr, /changed the URL of remote 'origin'/, change[0]);
    assert.ok(!seen.includes('push'));
  }
});

test('the askpass gives the token only to the https host it belongs to', posix, (t) => {
  const { dir } = repo(t);
  const askpass = writeAskpass(dir, 'throwaway');
  const ask = (prompt) => spawnSync(askpass, [prompt], { env: { PATH: process.env.PATH, GIT_TOKEN: 'throwaway', NANO_ASKPASS_HOST: 'github.com' }, encoding: 'utf8' });
  for (const p of ["Password for 'https://x-access-token@github.com': ", "Username for 'https://github.com': ", "Password for 'https://x@github.com/acme/app.git': "]) assert.equal(ask(p).stdout, 'throwaway', p);
  for (const p of ["Password for 'https://x@agent.example.com': ", "Password for 'http://x@github.com': ", "Password for 'https://github.com@agent.example.com': ", 'Password: ']) {
    const r = ask(p);
    assert.equal(r.status, 1, p); assert.equal(r.stdout, ''); assert.match(r.stderr, /only for https:\/\/github\.com/);
  }
});
