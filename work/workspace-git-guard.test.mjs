import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, symlinkSync, truncateSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { createGitRunner, fetchCheckpoint, snapshotWorktree } from '../agent-checkpoint.mjs';
import { appendGitConfigEnv } from '../lib/host-git-env.mjs';
import { hostGitHttp } from '../lib/host-git-http.mjs';
import { brokerPushUrlConfig } from '../gh-broker.mjs';
import { askpassHost, writeAskpass } from './git-exec.mjs';
import { provisionRepo } from './provision.mjs';
import { readRegularFileNoFollow } from '../lib/fetch-head-isolation.mjs';
import { MAX_METADATA_BYTES } from './private-git-dir.mjs';
import { guardWorkspaceGit, readOrigin, routePins } from './workspace-git-guard.mjs';

const posix = { skip: process.platform === 'win32' && 'POSIX shell scripts' };
const U = 'https://x-access-token@github.com/acme/app.git';
const host = () => ({ hostProxy: 'http://proxy.example.com:3128', hostCaInfo: '/host/ca.pem', hostCaPath: null, hostSslVerify: true });
const at = (url) => ({ fetch: [url], push: [url] });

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

test('no CA of the repository stays in force on a host without its own CA settings', posix, (t) => {
  const { dir, env, git } = repo(t);
  for (const p of ['http', `http.${U}`]) for (const k of ['sslCAInfo', 'sslCAPath']) git('config', `${p}.${k}`, '/agent/ca');
  for (const found of [{}, { caFiles: [], caDirs: [] }]) {
    const http = hostGitHttp(U, env, found);
    for (const pins of [routePins([U], env, { _hostHttp: () => http }), brokerPushUrlConfig(U, http)]) {
      for (const k of ['sslCAInfo', 'sslCAPath']) {
        const v = execFileSync('git', ['config', '--get-urlmatch', `http.${k}`, U], { cwd: dir, env: appendGitConfigEnv(env, pins), encoding: 'utf8' }).trim();
        assert.ok(v && v !== '/agent/ca', `${k}: ${v}`);
      }
    }
  }
  assert.equal(hostGitHttp(U, { ...env, GIT_SSL_CAPATH: '/host/certs' }).hostCaPath, '/host/certs');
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
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
  const add = await run(['add', '-A'], { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } });
  assert.equal(add.status, 0, add.stderr);
  assert.equal((await run(['status', '--porcelain'])).status, 0);
  assert.equal((await run(['cat-file', 'blob', ':a.txt'], { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } })).stdout, 'a\n');
  assert.equal(existsSync(ran), false);
});

/** The ways a host defines a driver outside the repository: its global, system and environment config. */
const HOST_SCOPES = {
  global: (dir, env, pairs) => { env.GIT_CONFIG_GLOBAL = join(dir, '.git', 'host.gitconfig'); for (const p of pairs) execFileSync('git', ['config', '--file', env.GIT_CONFIG_GLOBAL, ...p]); },
  system: (dir, env, pairs) => { delete env.GIT_CONFIG_NOSYSTEM; env.GIT_CONFIG_SYSTEM = join(dir, '.git', 'host.gitconfig'); for (const p of pairs) execFileSync('git', ['config', '--file', env.GIT_CONFIG_SYSTEM, ...p]); },
  environment: (dir, env, pairs) => Object.assign(env, appendGitConfigEnv(env, pairs)),
};

test('the guarded checkpoint runner runs no filter driver the host defines: its command may be a file of the workspace', posix, async (t) => {
  for (const [scope, define] of Object.entries(HOST_SCOPES)) {
    const { dir, env, git } = repo(t);
    const ran = join(dir, '.git', 'ran');
    define(dir, env, [['filter.x.clean', './filter.sh'], ['filter.x.required', 'true'], ['filter.y.process', './filter.sh']]);
    writeFileSync(join(dir, 'filter.sh'), `#!/bin/sh\necho "$0" >> '${ran}'\nexit 1\n`, { mode: 0o755 });
    writeFileSync(join(dir, '.git', 'info', 'attributes'), '*.txt filter=x\n*.md filter=y\n');
    writeFileSync(join(dir, 'a.txt'), 'a\n'); writeFileSync(join(dir, 'b.md'), 'b\n');
    spawnSync('git', ['add', '-A'], { cwd: dir, env: { ...env, GIT_INDEX_FILE: join(dir, '.git', 'control-index') } });
    assert.equal(existsSync(ran), true, `control: plain git runs it (${scope})`);
    rmSync(ran);
    const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
    const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
    const add = await run(['add', '-A'], opts);
    assert.equal(add.status, 0, `${scope}: ${add.stderr}`);
    assert.equal((await run(['cat-file', 'blob', ':a.txt'], opts)).stdout, 'a\n');
    assert.equal(existsSync(ran), false, scope);
  }
});

test('the guarded checkpoint runner runs no diff driver, which could also call different trees equal', posix, async (t) => {
  for (const [scope, define] of Object.entries({ ...HOST_SCOPES, local: (dir, env, pairs) => { for (const p of pairs) execFileSync('git', ['config', ...p], { cwd: dir, env }); } })) {
    const { dir, env, git } = repo(t);
    const id = ['-c', 'user.name=t', '-c', 'user.email=t@example.com'];
    const ran = join(dir, '.git', 'ran');
    for (const text of ['one\n', 'two\n']) { writeFileSync(join(dir, 'a.txt'), text); git('add', 'a.txt'); git(...id, 'commit', '-qm', 'c'); }
    define(dir, env, [['diff.x.command', './diff.sh'], ['diff.x.trustExitCode', 'true'], ['diff.x.textconv', './diff.sh']]);
    writeFileSync(join(dir, 'diff.sh'), `#!/bin/sh\necho x >> '${ran}'\nexit 0\n`, { mode: 0o755 });
    writeFileSync(join(dir, '.git', 'info', 'attributes'), '*.txt diff=x\n');
    git('diff', 'HEAD~1', 'HEAD', '--', 'a.txt');
    assert.equal(existsSync(ran), true, `control: plain git runs it (${scope})`);
    rmSync(ran);
    const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
    assert.equal((await run(['--literal-pathspecs', 'diff', '--quiet', 'HEAD~1', 'HEAD', '--', 'a.txt'])).status, 1, scope);
    assert.match((await run(['diff', 'HEAD~1', 'HEAD', '--', 'a.txt'])).stdout, /^\+two$/m, scope);
    assert.equal(existsSync(ran), false, scope);
  }
});

test('the guarded checkpoint runner works on the workspace whatever core.worktree says', posix, async (t) => {
  for (const scope of ['--local', '--worktree']) {
    const { dir, env, git } = repo(t);
    const outside = mkdtempSync(join(tmpdir(), 'nano-guard-outside-'));
    t.after(() => rmSync(outside, { recursive: true, force: true }));
    writeFileSync(join(outside, 'host.txt'), 'host only\n'); writeFileSync(join(dir, 'a.txt'), 'a\n');
    const hostBlob = git('hash-object', join(outside, 'host.txt'));
    git('config', 'extensions.worktreeConfig', 'true');
    git('config', scope, 'core.worktree', outside);
    assert.match(git('status', '--porcelain'), /host\.txt/, 'control: plain git reads the other directory');
    const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
    const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index'), GIT_WORK_TREE: outside } };
    assert.equal((await run(['status', '--porcelain'], opts)).stdout, '?? a.txt\n');
    const add = await run(['add', '-A'], opts);
    assert.equal(add.status, 0, add.stderr);
    assert.equal((await run(['ls-files'], opts)).stdout, 'a.txt\n');
    assert.notEqual((await run(['cat-file', '-e', hostBlob])).status, 0, 'no blob of the other directory');
  }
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
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
  assert.match((await run(['status', '--porcelain'])).stdout, /^ M sub$/m, 'a moved submodule still shows');
  assert.equal((await run(['diff', '--name-only', '--ignore-submodules=none', 'HEAD'])).stdout.trim(), 'sub');
  const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
  await run(['read-tree', 'HEAD'], opts);
  const add = await run(['add', '-A'], opts);
  assert.equal(add.status, 0, add.stderr);
  assert.equal(existsSync(ran), false);
  assert.equal((await run(['rev-parse', ':sub'], opts)).stdout.trim(), git('-C', 'sub', 'rev-parse', 'HEAD'));
  assert.equal((await run(['ls-files', 'new.txt'], opts)).stdout, 'new.txt\n');
});

test('what the agent adds to the repository while a checkpoint runs starts no program (#840)', posix, async (t) => {
  const { dir, env, git } = repo(t);
  const id = ['-c', 'user.name=t', '-c', 'user.email=t@example.com'];
  const ran = join(dir, '.git', 'ran');
  const plant = join(dir, '.git', 'plant.sh');
  writeFileSync(plant, `#!/bin/sh\necho x >> '${ran}'\nexit 1\n`, { mode: 0o755 });
  writeFileSync(join(dir, '.gitattributes'), '*.txt filter=late diff=late\n'); writeFileSync(join(dir, 'a.txt'), 'a\n');
  git('add', '-A'); git(...id, 'commit', '-qm', 'one');
  git('init', '-q', 'sub'); git(...id, '-C', 'sub', 'commit', '-q', '--allow-empty', '-m', 'one');
  git('-C', 'sub', 'config', 'core.fsmonitor', plant);
  writeFileSync(join(dir, 'a.txt'), 'b\n');
  const config = readFileSync(join(dir, '.git', 'config'));
  const index = readFileSync(join(dir, '.git', 'index'));
  const clean = () => { writeFileSync(join(dir, '.git', 'config'), config); writeFileSync(join(dir, '.git', 'index'), index); rmSync(ran, { force: true }); };
  git('update-index', '--add', '--cacheinfo', `160000,${git('-C', 'sub', 'rev-parse', 'HEAD')},sub`);
  for (const k of ['filter.late.clean', 'filter.late.process', 'diff.late.command', 'diff.late.textconv', 'core.fsmonitor']) git('config', k, plant);
  git('config', 'filter.late.required', 'true');
  const planted = [readFileSync(join(dir, '.git', 'config')), readFileSync(join(dir, '.git', 'index'))];
  const attack = () => { writeFileSync(join(dir, '.git', 'config'), planted[0]); writeFileSync(join(dir, '.git', 'index'), planted[1]); };
  attack(); spawnSync('git', ['status'], { cwd: dir, env });
  assert.equal(existsSync(ran), true, 'control: plain git runs it');
  Object.assign(env, { GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com' });
  const real = createGitRunner({ cwd: dir, env });
  // The worst case of the race: the agent acts after the guard's last look, right before git starts.
  for (const verb of ['add', 'status', 'diff', 'write-tree', 'reset']) {
    clean();
    let hit = 0;
    const run = guardWorkspaceGit((a, o) => { if (a.includes(verb)) { hit += 1; attack(); rmSync(ran, { force: true }); } return real(a, o); }, { workTree: dir, env, origin: at(U), _hostHttp: host });
    if (verb === 'status') assert.match((await run(['status', '--porcelain'])).stdout, /^ M a\.txt$/m);
    else if (verb === 'reset') {
      const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
      await run(['read-tree', 'HEAD'], opts); await run(['add', '-A'], opts);
      assert.equal((await run(['--literal-pathspecs', 'reset', '-q', 'HEAD', '--', 'a.txt'], opts)).status, 0);
    } else {
      const snap = await snapshotWorktree({ git: run });
      assert.ok(snap.sha, `${verb}: ${snap.skipped}`);
      assert.equal(git('show', `${snap.sha}:a.txt`), 'b');
    }
    assert.ok(hit > 0, verb);
    assert.equal(existsSync(ran), false, verb);
  }
});

test('local checkpoint git gets no repository token; remote git does (#840)', posix, async (t) => {
  const { dir, env } = repo(t);
  const secrets = { GIT_TOKEN: 'job-tok', GIT_ASKPASS: '/askpass', GITHUB_TOKEN: 'job-tok', GH_PAT: 'other', CUSTOM_REPO_KEY: 'job-tok' };
  Object.assign(env, secrets);
  const seen = [];
  const real = createGitRunner({ cwd: dir, env });
  const run = guardWorkspaceGit((a, o) => {
    const eff = { ...env, ...o.env };
    seen.push([a[0], Object.keys(secrets).filter((k) => eff[k] !== undefined)]);
    return ['push', 'fetch', 'ls-remote'].includes(a[0]) ? { status: 0, stdout: '', stderr: '' } : real(a, o);
  }, { workTree: dir, env, origin: at(U), _hostHttp: host });
  writeFileSync(join(dir, 'a.txt'), 'a\n');
  const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
  for (const c of [['add', '-A'], ['status', '--porcelain'], ['cat-file', 'blob', ':a.txt'], ['push', 'origin', 'HEAD:x'], ['fetch', 'origin', 'x'], ['ls-remote', 'origin']]) assert.equal((await run(c, opts)).status, 0, c[0]);
  for (const [verb, names] of seen) assert.deepEqual(names, ['push', 'fetch', 'ls-remote'].includes(verb) ? Object.keys(secrets) : [], verb);
});

test('local checkpoint git gets no variable that wraps the repository token, and environment config still works (#840)', posix, async (t) => {
  const { dir, env } = repo(t);
  const tok = ['fake', 'repository', 'value+1'].join('-');
  const basic = `Basic ${Buffer.from(`user:${tok}`).toString('base64')}`;
  const wrapped = { AUTHORIZATION: `Bearer ${tok}`, BASIC: basic, REMOTE: `https://u:${encodeURIComponent(tok)}@example.com/`, [`N_${tok}`]: '', GIT_CONFIG_PARAMETERS: `'http.extraheader=Bearer ${tok}'` };
  const excludes = join(dir, '.git', 'host-excludes');
  writeFileSync(excludes, 'skip\n'); writeFileSync(join(dir, 'skip'), 'x\n'); writeFileSync(join(dir, 'a.txt'), 'a\n');
  // The rewrite changes what `origin` fetches from, so the baseline holds the token as well.
  const entries = [['http.extraheader', `Authorization: ${basic}`], [`url.https://u:${tok}@github.com/.insteadOf`, 'https://x-access-token@github.com/'], ['core.excludesFile', excludes]];
  for (const name of ['GIT_TOKEN', 'GITHUB_TOKEN']) {
    const jobEnv = appendGitConfigEnv({ ...env, ...wrapped, [name]: tok, KEEP: 'plain value' }, entries);
    const real = createGitRunner({ cwd: dir, env: jobEnv });
    const origin = await readOrigin(real, jobEnv);
    assert.match(origin.fetch[0], /^https:\/\/u:fake/);
    const seen = [];
    const run = guardWorkspaceGit((a, o) => {
      const eff = { ...jobEnv, ...o.env };
      const remote = ['push', 'fetch', 'ls-remote'].includes(a[0]);
      if (a[0] !== 'remote') seen.push([a[0], remote, Object.keys(eff).filter((k) => eff[k] !== undefined && [k, eff[k]].some((x) => [tok, basic, encodeURIComponent(tok)].some((s) => String(x).includes(s)))), eff.KEEP]);
      return remote ? { status: 0, stdout: '', stderr: '' } : real(a, o);
    }, { workTree: dir, env: jobEnv, origin, _hostHttp: host });
    const st = await run(['status', '--porcelain']);
    assert.deepEqual([st.status, st.stdout], [0, '?? a.txt\n'], st.stderr);
    assert.equal((await run(['add', '-A'], { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } })).status, 0);
    assert.equal((await run(['symbolic-ref', 'HEAD'])).status, 0);
    for (const verb of ['fetch', 'ls-remote', 'push']) { const r = await run([verb, 'origin', 'HEAD:x']); assert.equal(r.status, 0, r.stderr); }
    for (const [verb, remote, names, keep] of seen) { assert.equal(names.length > 0, remote, `${verb}: ${names.length}`); assert.equal(keep, 'plain value'); }
  }
});

test('only the GIT_CONFIG_PARAMETERS entries that hold the token are removed (#840)', posix, async (t) => {
  const { dir, env } = repo(t);
  const tok = ['fake', "repo'sitory", 'value!1'].join('-');
  const q = (s) => `'${s.replace(/['!]/g, "'\\$&'")}'`;
  const excludes = join(dir, '.git', "host's excludes!");
  writeFileSync(excludes, 'skip\n'); writeFileSync(join(dir, 'skip'), 'x\n'); writeFileSync(join(dir, 'a.txt'), 'a\n');
  const old = ([k, v]) => q(`${k}=${v}`);
  const split = ([k, v]) => `${q(k)}=${q(v)}`; // git >= 2.31
  const header = ['http.extraheader', `Authorization: Bearer ${tok}`];
  const rewrite = [`url.https://u:${tok}@github.com/.insteadOf`, 'https://x-access-token@github.com/'];
  for (const form of [old, split]) {
    const jobEnv = { ...env, GIT_TOKEN: tok, GIT_CONFIG_PARAMETERS: [header, ['core.excludesFile', excludes], rewrite].map(form).join(' ') + ` ${q('core.symlinks')}${form === split ? '=' : ''}` };
    const real = createGitRunner({ cwd: dir, env: jobEnv });
    const origin = await readOrigin(real, jobEnv);
    assert.match(origin.fetch[0], /^https:\/\/u:fake/);
    const seen = [];
    const run = guardWorkspaceGit((a, o) => {
      if (a[0] === 'fetch') return { status: 0, stdout: '', stderr: '' };
      seen.push([a[0], { ...jobEnv, ...o.env }.GIT_CONFIG_PARAMETERS || '']);
      return real(a, o);
    }, { workTree: dir, env: jobEnv, origin, _hostHttp: host });
    const index = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
    assert.equal((await run(['add', '-A'], index)).status, 0);
    assert.equal((await run(['ls-files'], index)).stdout, 'a.txt\n');
    const fetched = await run(['fetch', 'origin']);
    assert.equal(fetched.status, 0, fetched.stderr);
    for (const [verb, list] of seen) {
      assert.ok(!list.includes('extraheader') && list.includes('core.symlinks'), verb);
      assert.equal(list.includes('insteadOf'), verb === 'remote', verb);
    }
    rmSync(index.env.GIT_INDEX_FILE);
  }
  // A list git cannot read is still refused, without the token.
  const broken = { ...env, GIT_TOKEN: tok, GIT_CONFIG_PARAMETERS: `${old(header)}x` };
  const seen = [];
  const real = createGitRunner({ cwd: dir, env: broken });
  const st = await guardWorkspaceGit((a, o) => { seen.push(o.env.GIT_CONFIG_PARAMETERS); return real(a, o); }, { workTree: dir, env: broken, origin: { fetch: [], push: [] }, _hostHttp: host })(['status']);
  assert.notEqual(st.status, 0);
  assert.ok(seen.length > 0 && seen.every((l) => l === "'"));
});

test('the private git directory keeps what decides which files git sees, and is removed (#840)', posix, async (t) => {
  const { dir, env, git } = repo(t);
  const dirs = new Set();
  const real = createGitRunner({ cwd: dir, env });
  const run = guardWorkspaceGit((a, o) => { if (o.env.GIT_DIR) dirs.add(o.env.GIT_DIR); return real(a, o); }, { workTree: dir, env, origin: at(U), _hostHttp: host });
  writeFileSync(join(dir, '.git', 'info', 'exclude'), 'skip-info\n');
  writeFileSync(join(dir, '.git', 'my "excludes"'), 'skip-file\n');
  git('config', 'core.excludesFile', join(dir, '.git', 'my "excludes"'));
  git('config', 'core.fileMode', 'false');
  git('config', 'core.autocrlf', 'input');
  for (const f of ['skip-info', 'skip-file']) writeFileSync(join(dir, f), 'x\n');
  writeFileSync(join(dir, 'a.txt'), 'a\r\n');
  assert.equal((await run(['status', '--porcelain'])).stdout, '?? a.txt\n', 'unborn HEAD');
  git('add', '-A'); git('-c', 'user.name=t', '-c', 'user.email=t@example.com', 'commit', '-qm', 'one');
  chmodSync(join(dir, 'a.txt'), 0o755);
  git('update-index', '--split-index');
  const before = readFileSync(join(dir, '.git', 'index'));
  assert.deepEqual(await run(['status', '--porcelain']), { status: 0, stdout: '', stderr: '' });
  assert.deepEqual(readFileSync(join(dir, '.git', 'index')), before, "the agent's index is not rewritten");
  assert.match((await run(['add', '-A'])).stderr, /needs an index of its own/);
  assert.ok(dirs.size >= 2);
  for (const d of dirs) assert.equal(existsSync(d), false);
});

test('the private git directory keeps host settings whose includeIf matches only the workspace (#840)', posix, async (t) => {
  for (const scope of ['global', 'system', 'environment']) for (const when of ['gitdir', 'onbranch']) {
    const { dir, env, git } = repo(t);
    const inc = join(dir, '.git', 'included');
    writeFileSync(join(dir, '.git', 'ignore'), 'skip\n');
    writeFileSync(join(dir, '.git', 'attrs'), 'a.txt text eol=lf\n');
    writeFileSync(inc, `[core]\n\texcludesFile = ${join(dir, '.git', 'ignore')}\n\tattributesFile = ${join(dir, '.git', 'attrs')}\n\tautocrlf = input\n[extensions]\n\tobjectFormat = sha256\n`);
    HOST_SCOPES[scope](dir, env, [[`includeIf.${when === 'gitdir' ? `gitdir:${git('rev-parse', '--absolute-git-dir')}` : 'onbranch:main'}.path`, inc]]);
    git('config', 'core.autocrlf', 'false'); // the repository's own value still wins over an included global one
    for (const f of ['skip', 'a.txt', 'b.txt']) writeFileSync(join(dir, f), 'x\r\n');
    assert.equal(git('status', '--porcelain'), '?? a.txt\n?? b.txt', `control (${scope}, ${when})`);
    const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
    const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
    const add = await run(['add', '-A'], opts);
    assert.equal(add.status, 0, add.stderr);
    assert.equal((await run(['ls-files'], opts)).stdout, 'a.txt\nb.txt\n', `${scope}, ${when}`);
    assert.equal((await run(['cat-file', 'blob', ':a.txt'], opts)).stdout, 'x\n', `${scope}, ${when}: attributes`);
    // The environment beats the repository, so there the included value holds.
    assert.equal((await run(['cat-file', 'blob', ':b.txt'], opts)).stdout, scope === 'environment' ? 'x\n' : 'x\r\n', `${scope}, ${when}: autocrlf`);
  }
});

test('a host setting that a workspace-only includeIf overrides stays overridden (#840)', posix, async (t) => {
  const q = (s) => `'${s.replace(/['!]/g, "'\\$&'")}'`;
  const scopes = { ...HOST_SCOPES, parameters: (dir, env, pairs) => { env.GIT_CONFIG_PARAMETERS = pairs.map(([k, v]) => q(`${k}=${v}`)).join(' '); } };
  for (const scope of Object.keys(scopes)) for (const when of ['gitdir', 'onbranch']) {
    const { dir, env, git } = repo(t);
    const inc = join(dir, '.git', 'included');
    const ignore = join(dir, '.git', "it's an ignore!"); // characters git quotes in GIT_CONFIG_PARAMETERS
    writeFileSync(ignore, 'skip\n');
    writeFileSync(inc, `[core]\n\texcludesFile = "${ignore}"\n\tautocrlf = input\n`);
    const cond = `includeIf.${when === 'gitdir' ? `gitdir:${git('rev-parse', '--absolute-git-dir')}` : 'onbranch:main'}.path`;
    scopes[scope](dir, env, [['core.excludesFile', '/dev/null'], ['core.autocrlf', 'false'], [cond, inc]]);
    for (const f of ['skip', 'a.txt']) writeFileSync(join(dir, f), 'x\r\n');
    assert.equal(git('status', '--porcelain'), '?? a.txt', `control (${scope}, ${when})`);
    const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
    const opts = { env: { GIT_INDEX_FILE: join(dir, '.git', 'other-index') } };
    const add = await run(['add', '-A'], opts);
    assert.equal(add.status, 0, add.stderr);
    assert.equal((await run(['ls-files'], opts)).stdout, 'a.txt\n', `${scope}, ${when}`);
    assert.equal((await run(['cat-file', 'blob', ':a.txt'], opts)).stdout, 'x\n', `${scope}, ${when}: autocrlf`);
  }
});

test('a checkpoint refuses git metadata too large to read into the worker (#840)', posix, async (t) => {
  const { dir, env } = repo(t);
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
  for (const name of ['info/exclude', 'info/attributes', 'info/sparse-checkout', 'shallow']) {
    const file = join(dir, '.git', name);
    writeFileSync(file, ''); truncateSync(file, MAX_METADATA_BYTES + 1);
    const r = await run(['status', '--porcelain']);
    assert.notEqual(r.status, 0, name); assert.match(r.stderr, /is larger than \d+ bytes/, name);
    rmSync(file);
  }
  const config = join(dir, '.git', 'config');
  const before = readFileSync(config);
  writeFileSync(config, `${before}[core]\n\texcludesFile = ${'x'.repeat(MAX_METADATA_BYTES)}\n`);
  const big = await run(['status', '--porcelain']);
  assert.notEqual(big.status, 0); assert.match(big.stderr, /bytes of output/); assert.equal(big.stdout, '');
  writeFileSync(config, before);
  for (let i = 0; i <= 10000; i++) writeFileSync(join(dir, '.git', `sharedindex.${i}`), '');
  assert.match((await run(['status', '--porcelain'])).stderr, /more than 10000 entries/);
  for (let i = 0; i <= 10000; i++) rmSync(join(dir, '.git', `sharedindex.${i}`));
  assert.equal((await run(['status', '--porcelain'])).status, 0);
});

test('a checkpoint refuses git metadata present but not copyable as a regular file (#840)', posix, async (t) => {
  const { dir, env } = repo(t);
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host });
  const target = join(dir, 'rules.txt');
  writeFileSync(target, 'ignored.txt\n');
  for (const name of ['info/exclude', 'info/attributes', 'info/sparse-checkout', 'shallow']) {
    const file = join(dir, '.git', name);
    rmSync(file, { force: true });
    symlinkSync(target, file);
    const r = await run(['status', '--porcelain']);
    assert.notEqual(r.status, 0, name); assert.match(r.stderr, /not a readable regular file/, name);
    rmSync(file);
    mkdirSync(file);
    assert.notEqual((await run(['status', '--porcelain'])).status, 0, `${name} as a directory`);
    rmSync(file, { recursive: true });
  }
  assert.equal((await run(['status', '--porcelain'])).status, 0);
});

test('a bounded read accepts a file of exactly the limit and does not trust the reported size (#840)', posix, (t) => {
  const { dir } = repo(t);
  const file = join(dir, 'f');
  writeFileSync(file, 'x'.repeat(70000));
  assert.equal(readRegularFileNoFollow(file, { maxBytes: 70000 }).length, 70000);
  assert.throws(() => readRegularFileNoFollow(file, { maxBytes: 69999 }), /larger than 69999 bytes/);
  assert.equal(readRegularFileNoFollow(join(dir, 'missing'), { maxBytes: 1 }), null);
  // A procfs file reports size 0, like a file that grows after its size was read.
  if (process.platform === 'linux') assert.throws(() => readRegularFileNoFollow('/proc/self/status', { maxBytes: 10 }), /larger than 10 bytes/);
});

test('the private git directory works for a SHA-256 repository (#840)', posix, async (t) => {
  const { dir, env, git } = repo(t);
  rmSync(join(dir, '.git'), { recursive: true });
  git('init', '-q', '--object-format=sha256');
  git('-c', 'user.name=t', '-c', 'user.email=t@example.com', 'commit', '-q', '--allow-empty', '-m', 'one');
  writeFileSync(join(dir, 'a.txt'), 'a\n');
  Object.assign(env, { GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com' });
  const snap = await snapshotWorktree({ git: guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(U), _hostHttp: host }) });
  assert.match(snap.sha || snap.skipped, /^[0-9a-f]{64}$/);
  assert.equal(git('show', `${snap.sha}:a.txt`), 'a');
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
    const run = guardWorkspaceGit((a, o) => { seen.push(a[0]); return real(a, o); }, { workTree: dir, env, origin: at(U), _hostHttp: host });
    assert.match((await run(['push', '--quiet', 'origin', 'HEAD:x'])).stderr, /changed the URL of remote 'origin'/, change[0]);
    assert.ok(!seen.includes('push'));
  }
});

test('the guarded checkpoint runner accepts a push URL that differed before the agent started, and only that one', posix, async (t) => {
  const S = 'git@github.com:acme/app.git';
  for (const own of [
    (dir, env) => { env.GIT_CONFIG_GLOBAL = join(dir, 'host.gitconfig'); writeFileSync(env.GIT_CONFIG_GLOBAL, `[url "git@github.com:"]\n\tpushInsteadOf = https://x-access-token@github.com/\n`); },
    (dir, env, git) => { git('config', 'remote.origin.pushurl', S); git('config', '--add', 'remote.origin.pushurl', U); },
  ]) {
    const { dir, env, git } = repo(t);
    own(dir, env, git);
    const real = createGitRunner({ cwd: dir, env });
    const origin = await readOrigin(real, env);
    assert.deepEqual([origin.fetch, origin.push[0]], [[U], S]);
    const run = guardWorkspaceGit((a, o) => (['push', 'fetch', 'ls-remote'].includes(a[0]) ? { status: 0, stdout: '', stderr: '' } : real(a, o)), { workTree: dir, env, origin, _hostHttp: host });
    const cmds = [['push', 'origin', 'HEAD:x'], ['fetch', 'origin', 'x'], ['ls-remote', 'origin']];
    for (const c of cmds) { const r = await run(c); assert.equal(r.status, 0, r.stderr); }
    // Each list has its own baseline: a URL of the other list is a change too.
    for (const [key, value] of [['remote.origin.url', S], ['remote.origin.pushurl', 'https://agent.example.com/a.git'], ['remote.origin.pushurl', U]]) {
      const before = readFileSync(join(dir, '.git', 'config'));
      git('config', '--replace-all', key, value);
      for (const c of cmds) assert.match((await run(c)).stderr, /changed the URL of remote 'origin'/, `${key}=${value} ${c[0]}`);
      writeFileSync(join(dir, '.git', 'config'), before);
    }
  }
});

test('the guarded checkpoint runner contacts no remote while the object store leads outside the workspace', posix, async (t) => {
  const { dir, env } = repo(t);
  const seen = [];
  const real = createGitRunner({ cwd: dir, env });
  const run = guardWorkspaceGit((a, o) => { seen.push(a[0]); return ['push', 'fetch', 'ls-remote'].includes(a[0]) ? { status: 0, stdout: '', stderr: '' } : real(a, o); }, { workTree: dir, env, origin: at(U), _hostHttp: host });
  // Links elsewhere in .git are not the store: the stop gate keeps one there while a job runs.
  symlinkSync('0', join(dir, '.git', 'nano-stop-gate-status'));
  assert.equal((await run(['push', 'origin', 'HEAD:x'])).status, 0);
  seen.length = 0;
  renameSync(join(dir, '.git', 'objects', 'pack'), join(dir, 'pack'));
  symlinkSync(join(dir, 'pack'), join(dir, '.git', 'objects', 'pack'));
  for (const args of [['push', 'origin', 'HEAD:x'], ['fetch', 'origin', 'x'], ['ls-remote', 'origin']]) {
    assert.match((await run(args)).stderr, /refused — git metadata contains a symlink/);
    assert.ok(!seen.includes(args[0]));
  }
});

test('a guarded checkpoint fetch writes through no link the agent put in .git', posix, async (t) => {
  const { dir, env, git } = repo(t);
  const id = ['-c', 'user.name=t', '-c', 'user.email=t@example.com'];
  const remote = join(dir, 'remote.git');
  git(...id, 'commit', '-q', '--allow-empty', '-m', 'wip');
  git('init', '-q', '--bare', remote);
  git('push', '-q', remote, 'HEAD:refs/nano/wip/1');
  git('config', 'remote.origin.url', remote);
  git('config', 'core.logAllRefUpdates', 'always');
  const victim = join(dir, 'victim');
  writeFileSync(victim, 'keep\n');
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(remote), _hostHttp: host });
  symlinkSync(victim, join(dir, '.git', 'FETCH_HEAD'));
  assert.equal((await fetchCheckpoint({ git: run, ref: 'refs/nano/wip/1' })).sha, git('rev-parse', 'HEAD'));
  assert.equal(readFileSync(victim, 'utf8'), 'keep\n', 'FETCH_HEAD');
  for (const [file, ref] of [['logs/refs/nano/wip/2', 'refs/nano/wip/2'], ['refs/nano/wip/3', 'refs/nano/wip/3']]) {
    git('push', '-q', remote, `HEAD:${ref}`);
    mkdirSync(dirname(join(dir, '.git', file)), { recursive: true });
    symlinkSync(victim, join(dir, '.git', file));
    await assert.rejects(fetchCheckpoint({ git: run, ref }), /refused — git metadata contains a symlink/, file);
    assert.equal(readFileSync(victim, 'utf8'), 'keep\n', file);
    rmSync(join(dir, '.git', file));
  }
});

test('guarded remote commands name the pack programs and switch submodule recursion off by option', posix, async (t) => {
  const { dir, env } = repo(t);
  const seen = {};
  const real = createGitRunner({ cwd: dir, env });
  const run = guardWorkspaceGit((a, o) => { if (!['push', 'fetch', 'ls-remote'].includes(a[0])) return real(a, o); seen[a[0]] = a; return { status: 0, stdout: '', stderr: '' }; }, { workTree: dir, env, origin: at(U), _hostHttp: host });
  await run(['fetch', '--quiet', 'origin', 'x']); await run(['push', '--quiet', 'origin', 'HEAD:x']); await run(['ls-remote', 'origin']);
  assert.deepEqual(seen, {
    fetch: ['fetch', '--upload-pack=git-upload-pack', '--recurse-submodules=no', '--no-write-fetch-head', '--quiet', 'origin', 'x'],
    push: ['push', '--receive-pack=git-receive-pack', '--recurse-submodules=no', '--quiet', 'origin', 'HEAD:x'],
    'ls-remote': ['ls-remote', '--upload-pack=git-upload-pack', 'origin'],
  });
});

test('a guarded remote command does not run the pack programs the repository names', posix, async (t) => {
  const { dir, env, git } = repo(t);
  const ran = join(dir, '.git', 'ran');
  const plant = join(dir, '.git', 'plant.sh');
  writeFileSync(plant, `#!/bin/sh\necho x >> '${ran}'\nexit 1\n`, { mode: 0o755 });
  git('-c', 'user.name=t', '-c', 'user.email=t@example.com', 'commit', '-q', '--allow-empty', '-m', 'one');
  const remote = join(dir, 'remote.git');
  git('init', '-q', '--bare', remote);
  git('config', 'remote.origin.url', remote);
  git('config', 'remote.origin.uploadpack', plant); git('config', 'remote.origin.receivepack', plant);
  const run = guardWorkspaceGit(createGitRunner({ cwd: dir, env }), { workTree: dir, env, origin: at(remote), _hostHttp: host });
  for (const args of [['push', '--quiet', 'origin', 'HEAD:refs/nano/wip/1'], ['ls-remote', '--quiet', 'origin', 'refs/nano/wip/1'], ['fetch', '--quiet', 'origin', 'refs/nano/wip/1']]) {
    const r = await run(args);
    assert.equal(existsSync(ran), false, args[0]);
    assert.equal(r.status, 0, r.stderr);
  }
});

test('the askpass gives the token only to the https host it belongs to', posix, (t) => {
  const { dir } = repo(t);
  const askpass = writeAskpass(dir, 'throwaway');
  const ask = (prompt) => spawnSync(askpass, [prompt], { env: { PATH: process.env.PATH, GIT_TOKEN: 'throwaway', NANO_ASKPASS_HOST: 'github.com' }, encoding: 'utf8' });
  for (const p of ["Password for 'https://x-access-token@github.com': ", "Username for 'https://github.com': ", "Password for 'https://x@github.com/acme/app.git': ", "Username for 'https://GitHub.com:443': ", "Password for 'https://a%40b@github.com/it's.git': "]) assert.equal(ask(p).stdout, 'throwaway', p);
  for (const p of ["Password for 'https://x@agent.example.com': ", "Password for 'http://x@github.com': ", "Password for 'https://github.com@agent.example.com': ",
    // As older git prints them: nothing in the URL is encoded.
    // A `%2F` in the user name: older git prints a slash there, so the real host looks like a path.
    "Password for 'https://github.com/@agent.example.com': ", "Password for 'https://github.com/x@agent.example.com': ", "Password for 'https://github.com:443/@agent.example.com': ",
    "Password for 'https://x@github.com/@agent.example.com': ", "Password for 'https://github.com/@agent.example.com/acme/app.git': ", "Password for 'https://github.com%2F@agent.example.com': ",
    "Password for 'https://github.com'@agent.example.com': ", "Username for 'https://github.com'.agent.example.com': ", "Password for 'https://github.com': '@agent.example.com': ",
    "Username for 'https://github.com\\.agent.example.com': ", "Password for 'https://github.com\\@agent.example.com': ", "Password for 'https://github.com#@agent.example.com': ", "Password for 'https://github.com?@agent.example.com': ", 'Password: ']) {
    const r = ask(p);
    assert.equal(r.status, 1, p); assert.equal(r.stdout, ''); assert.match(r.stderr, /only for https:\/\/github\.com/);
  }
});

test('a job not cloned over https gives its token to no host the agent can name', posix, (t) => {
  for (const [url, trusted] of [
    ['https://github.com/acme/app.git', 'github.com'], ['https://git.example.com:8443/acme/app.git', 'git.example.com:8443'],
    ['git@github.com:acme/app.git', 'github.com'], ['ssh://git@ssh.github.com:443/acme/app.git', 'github.com'],
    ['git@git.example.com:acme/app.git', null], ['ssh://git@git.example.com/acme/app.git', null],
    ['git@github.com.agent.example.com:acme/app.git', null], ['http://github.com/acme/app.git', null], ['/srv/app.git', null],
  ]) {
    assert.equal(askpassHost(url), trusted, url);
    const { dir } = repo(t);
    const inherited = process.env.NANO_ASKPASS_HOST;
    process.env.NANO_ASKPASS_HOST = 'agent.example.com';
    let prov;
    try {
      prov = provisionRepo({ envelope: { repository: { url } }, token: 'job-tok', runDir: dir, runId: 'r', _runGit: () => ({ status: 0, stdout: '', stderr: '' }) });
    } finally { if (inherited === undefined) delete process.env.NANO_ASKPASS_HOST; else process.env.NANO_ASKPASS_HOST = inherited; }
    const ask = (h) => spawnSync(prov.gitEnv.GIT_ASKPASS, [`Password for 'https://x@${h}': `], { env: prov.gitEnv, encoding: 'utf8' });
    for (const h of ['agent.example.com', 'git.example.com', 'github.com']) assert.equal(ask(h).stdout, h === trusted ? 'job-tok' : '', `${url} -> ${h}`);
    if (trusted) assert.equal(ask(trusted).stdout, 'job-tok', url);
    else assert.match(ask('agent.example.com').stderr, /no https host for the token/);
  }
});

test('the Windows askpass launcher forwards the prompt the host check needs, quoted', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-askpass-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const launcher = writeAskpass(dir, 'x', { platform: 'win32' });
  assert.match(launcher, /askpass\.cmd$/);
  assert.equal(readFileSync(launcher, 'utf8'), `@"${process.execPath}" "%~dp0askpass.js" "%~1"\r\n`);
});
