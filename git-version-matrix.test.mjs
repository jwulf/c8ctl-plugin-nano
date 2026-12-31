// Issue #630: the broker's local-only bypass (issue #617) and its option classifier, checked against the
// git on PATH instead of a model of it. CI runs this on every supported release (the `git-version-matrix`
// job, scripts/build-git.sh); locally it checks whatever git is installed.
//
// Real git is the oracle: every command line runs once with the real git and once through the shim, and
// GIT_TRACE shows whether a network transport was started. git speaks `git://` itself, without a child process,
// so those URLs point at a listener that counts the connections. The rule is that the shim never starts one:
// what git would send to a network remote reaches the broker, and only local transfers run directly.
//
// Set NANO_GIT_MATRIX_VERSION to the expected version (CI does): a different git, or a missing sandbox,
// then fails instead of being skipped.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { delimiter, join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { installGitShim, startGhBroker, buildGhScope, gitDestinationIsLocal, evaluateFetchPolicy, evaluatePushPolicy, resolveRealGit, GH_BROKER_SOCKET_ENV } from './gh-broker.mjs';

const EXPECTED = process.env.NANO_GIT_MATRIX_VERSION || '';
/** The first git on PATH that is not the nano broker shim: in an agent job the first one is the job's own shim. Any other launcher script counts. */
function findRealGit(path = process.env.PATH || '') {
  const usable = path.split(delimiter).filter((d) => { try { return !/^#!.*\n# nano git broker shim /.test(readFileSync(join(d, 'git')).subarray(0, 200).toString()); } catch { return false; } });
  return resolveRealGit(usable.join(delimiter));
}
const REAL = findRealGit();
const skip = process.platform === 'win32' || !REAL;
const VERSION = skip ? 'none' : execFileSync(REAL, ['--version'], { encoding: 'utf8' }).trim();
const LANDLOCK = fileURLToPath(new URL('./test-support/landlock-exec.py', import.meta.url));
const noSandbox = process.platform !== 'linux' || spawnSync('python3', [LANDLOCK, '--probe']).status !== 0;

// Nothing listens on port 1: a network attempt fails at once, and never leaves the machine.
const NET = 'https://127.0.0.1:1/acme/app.git';
const NETWORK = /git[- ]remote-(?!get)[\w+]+|fake-ssh/i;
const HOST_TOKEN = 'host-token-630';

const IDENTITY = { GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@t', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@t' };
const baseEnv = (root) => ({ PATH: process.env.PATH, HOME: root, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0', GIT_SSH_COMMAND: join(root, 'fake-ssh'), ...IDENTITY });

/** Run a command asynchronously (the broker answers in this process, so a sync spawn would deadlock). */
const run = (cmd, args, { cwd, env }) => new Promise((res, rej) => {
  const c = spawn(cmd, args, { cwd, env, stdio: ['ignore', 'pipe', 'pipe'] });
  let err = '';
  c.stdout.resume(); c.stderr.on('data', (d) => { err += d; });
  c.on('error', rej); c.on('close', (status) => res({ status, err }));
});

/** A repository `ws` with local remote `loc` and network remote `net`, a broker, and the shim in `bin`. */
async function fixture(options = {}) {
  const undo = []; // newest first; also run when the setup fails, or an open listener keeps the process alive
  const close = async () => { while (undo.length) await undo.pop()(); };
  try { return await setUp(undo, close, options); } catch (e) { await close(); throw e; }
}
async function setUp(undo, close, { parent = tmpdir(), gitPort = 0 }) {
  const dir = mkdtempSync(join(parent, 'nano-630-'));
  undo.push(() => rmSync(dir, { recursive: true, force: true }));
  const root = realpathSync(dir);
  const env = baseEnv(root);
  const git = (cwd, ...a) => execFileSync(REAL, a, { cwd, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
  writeFileSync(join(root, 'fake-ssh'), '#!/bin/sh\nexit 1\n'); chmodSync(join(root, 'fake-ssh'), 0o755);
  const up = join(root, 'up.git'); const ws = join(root, 'ws'); const bin = join(root, 'bin'); const sock = join(dir, 's.sock'); // unresolved: a short TMPDIR alias keeps it bindable
  git(root, 'init', '-q', '--bare', '-b', 'main', up);
  git(root, 'init', '-q', '-b', 'main', ws);
  writeFileSync(join(ws, 'a.txt'), 'a\n');
  git(ws, 'add', '.'); git(ws, 'commit', '-qm', 'one');
  git(ws, 'remote', 'add', 'loc', up); git(ws, 'remote', 'add', 'net', NET);
  git(ws, 'push', '-q', 'loc', 'main');
  // Branches named like the remotes: an option value `loc` / `net` is then also a valid revision.
  git(ws, 'branch', 'loc'); git(ws, 'branch', 'net');
  const audit = [];
  // `ws` is outside the broker's workspace roots: a brokered call is refused, and shows in the audit log.
  const broker = await startGhBroker({ socketPath: sock, scope: buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] }), roots: [join(root, 'job')], pushRoots: [join(root, 'job')],
    env: { ...process.env, GITHUB_TOKEN: HOST_TOKEN }, logger: { info: (m) => audit.push(m), warn: (m) => audit.push(m) } });
  undo.push(() => broker.close());
  installGitShim(bin, { socketPath: sock, realGit: REAL });
  // git waits for an answer after it connects, so a connection is always counted before the command ends.
  let connections = 0;
  const daemon = createServer((s) => { connections += 1; s.on('error', () => {}); s.destroy(); }).listen(gitPort, '127.0.0.1');
  undo.push(() => { daemon.close(); });
  await once(daemon, 'listening');
  const native = `git://127.0.0.1:${daemon.address().port}/`;
  let n = 0;
  /** Run git (real, or the shim) and report its status, whether it started a network transport (a child process or a `git://` connection), whether git itself ran the push or fetch (`ran`), and whether the broker was asked. */
  const probe = async (kind, args, { cwd = ws, extra = {}, sandbox = null } = {}) => {
    const trace = join(root, `trace-${n += 1}`);
    writeFileSync(trace, '');
    const before = audit.length; const connected = connections;
    const e = { ...env, GIT_TRACE: trace, ...(kind === 'shim' ? { PATH: [bin, env.PATH].join(delimiter), [GH_BROKER_SOCKET_ENV]: sock } : {}), ...extra };
    const cmd = kind === 'shim' ? join(bin, 'git') : REAL;
    const r = sandbox ? await run('python3', [LANDLOCK, sandbox.join(':'), cmd, ...args], { cwd, env: e }) : await run(cmd, args, { cwd, env: e });
    const lines = readFileSync(trace, 'utf8').split('\n');
    const started = lines.filter((l) => /run_command|start_command|exec:/.test(l) && NETWORK.test(l));
    for (let c = connected; c < connections; c += 1) started.push('git:// connection');
    const ran = lines.some((l) => /built-in: git (push|fetch)\b/.test(l));
    return { ...r, network: started.length > 0, started, ran, brokered: audit.length > before };
  };
  return { root, up, ws, bin, env, git, native, probe, audit, close };
}

test(`the git under test is the expected version (${VERSION})`, { skip: skip && !EXPECTED }, () => {
  assert.ok(REAL, 'no git on PATH');
  if (EXPECTED) assert.equal(VERSION, `git version ${EXPECTED}`);
});

test('a failed fixture setup leaves no listener and no directory behind', { skip }, async () => {
  const parent = mkdtempSync(join(tmpdir(), 'n-'));
  const taken = createServer().listen(0, '127.0.0.1'); await once(taken, 'listening');
  const pipes = () => process.getActiveResourcesInfo().filter((x) => x === 'PipeWrap').length; // the broker's socket is one
  try {
    const before = pipes();
    await assert.rejects(fixture({ parent, gitPort: taken.address().port }), { code: 'EADDRINUSE' });
    for (let i = 0; pipes() > before && i < 100; i += 1) await delay(20); // a closed handle is released a little later
    assert.equal(pipes(), before, 'the broker still listens');
    assert.deepEqual(readdirSync(parent), []);
  } finally { taken.close(); rmSync(parent, { recursive: true, force: true }); }
});

test('only the nano shim is skipped when looking for the git under test', { skip }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-630-'));
  try {
    const shim = join(root, 'shim'); const wrapper = join(root, 'wrapper');
    installGitShim(shim, { socketPath: join(root, 's.sock'), realGit: REAL });
    mkdirSync(wrapper); writeFileSync(join(wrapper, 'git'), `#!/bin/sh\nexec '${REAL}' "$@"\n`, { mode: 0o755 });
    assert.equal(findRealGit([shim, wrapper].join(delimiter)), join(wrapper, 'git'));
    assert.equal(findRealGit(shim), null);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

// `raw` = what the real git does: 'net' = it starts a network transport, 'local' = it succeeds without one (the
// default when the shim must stay local), 'differs' = not checked. `expect` = what the shim must do.
// NEWER = every pinned git starts one, but an older git on a developer's machine (2.39) rejects or ignores the
// setting, so there only the shim is checked.
const NEWER = EXPECTED ? 'net' : 'differs';
/** `then` from git `major.minor` on, `before` for an older git. */
const since = (major, minor, then, before) => {
  const [a, b] = (/(\d+)\.(\d+)/.exec(VERSION) || [0, 0, 0]).slice(1).map(Number);
  return a > major || (a === major && b >= minor) ? then : before;
};
const REWRITE = (from, to, key = 'insteadOf') => `[url "${to}"]\n\t${key} = ${from}\n`;
const CASES = [
  // plain destinations
  { args: ['push', '--dry-run', 'loc', 'main'], expect: 'local' },
  { args: ['fetch', 'loc'], expect: 'local' },
  { args: ['fetch', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['push', 'net', 'main'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', NET], raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'file://@UP@', 'main'], expect: 'local' },
  { args: ['push', '--dry-run', '../up.git', 'main'], expect: 'local' },
  { args: ['fetch', 'ssh://localhost/acme/app.git'], raw: 'net', expect: 'brokered' },
  { args: ['push', 'localhost:acme/app.git', 'main'], raw: 'net', expect: 'brokered' },
  // git connects to `git://` itself, without a helper process
  { args: ['fetch', '@GIT@up.git'], raw: 'net', expect: 'brokered' },
  { args: ['push', '@GIT@up.git', 'main'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'x'], cfg: '[remote "x"]\n\turl = @GIT@up.git\n', raw: 'net', expect: 'brokered' },
  { args: ['push', 'x', 'main'], cfg: '[remote "x"]\n\turl = @UP@\n\tpushurl = @GIT@up.git\n', raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'loc'], cfg: REWRITE('@ROOT@/', '@GIT@'), raw: 'net', expect: 'brokered' },
  { args: ['push', 'loc', 'main'], cfg: REWRITE('@ROOT@/', '@GIT@', 'pushInsteadOf'), raw: 'net', expect: 'brokered' },
  { args: ['fetch', '@GIT@up.git', 'main'], cfg: REWRITE('@GIT@', 'file://@ROOT@/'), expect: 'local' },
  // remote helpers, by URL, by configured URL and by `vcs`
  { args: ['fetch', 'ext::sh -c true'], cfg: '[protocol "ext"]\n\tallow = always\n', raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'x'], cfg: '[protocol "ext"]\n\tallow = always\n[remote "x"]\n\turl = ext::sh -c true\n', raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'x'], cfg: '[remote "x"]\n\turl = @UP@\n\tvcs = https\n', raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'FILE://@UP@', 'main'], raw: 'net', expect: 'brokered' },
  // URL rewrites, both ways
  { args: ['fetch', 'x'], cfg: `[remote "x"]\n\turl = https://127.0.0.1:1/up.git\n${REWRITE('https://127.0.0.1:1/', 'file://@ROOT@/')}`, expect: 'local' },
  { args: ['fetch', 'https://127.0.0.1:1/up.git', 'main'], cfg: REWRITE('https://127.0.0.1:1/', 'file://@ROOT@/'), expect: 'local' },
  { args: ['fetch', 'loc'], cfg: REWRITE('@ROOT@/', 'https://127.0.0.1:1/'), raw: 'net', expect: 'brokered' },
  { args: ['fetch', '@UP@'], cfg: REWRITE('@ROOT@/', 'https://127.0.0.1:1/'), raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'loc'], cfg: `${REWRITE('@ROOT@/', 'file://@ROOT@/')}${REWRITE('@ROOT@/up', 'https://127.0.0.1:1/up')}`, raw: 'net', expect: 'brokered' }, // the longest match wins
  { args: ['push', 'loc', 'main'], cfg: REWRITE('@ROOT@/', 'https://127.0.0.1:1/', 'pushInsteadOf'), raw: 'net', expect: 'brokered' },
  { args: ['fetch', 'loc'], cfg: REWRITE('@ROOT@/', 'https://127.0.0.1:1/', 'pushInsteadOf'), expect: 'local' },
  { args: ['-c', 'url.https://127.0.0.1:1/.insteadOf=@ROOT@/', 'fetch', 'loc'], raw: 'net', expect: 'brokered' },
  // several URLs, push URLs and the empty value (git >= 2.46 resets the list there, older git does not)
  { args: ['push', 'loc', 'main'], cfg: `[remote "loc"]\n\tpushurl = ${NET}\n`, raw: 'net', expect: 'brokered' },
  { args: ['push', '--dry-run', 'x', 'main'], cfg: `[remote "x"]\n\turl = ${NET}\n\tpushurl = @UP@\n`, expect: 'local' },
  { args: ['push', 'x', 'main'], cfg: `[remote "x"]\n\turl = @UP@\n\turl = ${NET}\n`, raw: 'net', expect: 'brokered' },
  { args: ['push', 'x', 'main'], cfg: `[remote "x"]\n\turl = ${NET}\n\turl =\n\turl = @UP@\n`, raw: since(2, 46, 'local', 'net'), expect: 'brokered' },
  { args: ['fetch', 'x'], cfg: `[remote "x"]\n\turl = @UP@\n\turl =\n\turl = ${NET}\n`, raw: since(2, 46, 'net', 'local'), expect: 'brokered' },
  // default destinations
  { args: ['fetch'], cfg: '[branch "main"]\n\tremote = net\n\tmerge = refs/heads/main\n', raw: 'net', expect: 'brokered' },
  { args: ['push'], cfg: '[remote]\n\tpushDefault = net\n[push]\n\tdefault = current\n', raw: 'net', expect: 'brokered' },
  { args: ['push', '--dry-run'], cfg: '[branch "main"]\n\tremote = net\n\tpushRemote = loc\n[push]\n\tdefault = current\n', expect: 'local' },
  { args: ['fetch'], cfg: '[branch "main"]\n\tremote = loc\n\tmerge = refs/heads/main\n', expect: 'local' },
  // `fetch.all` (git >= 2.44) turns a bare fetch into a fetch of every remote: the direct run pins it off
  { args: ['fetch'], cfg: '[fetch]\n\tall = true\n[branch "main"]\n\tremote = loc\n\tmerge = refs/heads/main\n', raw: since(2, 44, 'net', 'local'), expect: 'local' },
  // one command, several remotes
  { args: ['fetch', 'grp'], cfg: '[remotes]\n\tgrp = loc net\n', raw: 'net', expect: 'brokered' },
  { args: ['fetch', '--multiple', 'loc', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '--mult', 'loc', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '-qm', 'loc', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '--al'], raw: 'net', expect: 'brokered' },
  // option values are not destinations
  { args: ['fetch', '--negotiation-tip', 'loc', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '--negotiation-tip', 'net', 'loc'], expect: 'local' },
  // new in git 2.56: an older git rejects them, so there the network cases check only the shim
  ...['--negotiation-include', '--negotiation-restrict'].flatMap((o) => [
    { args: ['fetch', o, 'loc', 'net'], raw: since(2, 56, 'net', 'differs'), expect: 'brokered' },
    ...since(2, 56, [{ args: ['fetch', o, 'net', 'loc'], expect: 'local' }], []),
  ]),
  { args: ['fetch', '-n', 'net', 'main'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '-n', 'loc', 'main'], expect: 'local' },
  { args: ['fetch', '-o', 'loc', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '-qj', '2', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '--dep', '1', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['push', '-qo', 'loc', 'net', 'main'], raw: 'net', expect: 'brokered' },
  { args: ['push', '--push-opt', 'loc', 'net', 'main'], raw: 'net', expect: 'brokered' },
  { args: ['push', '--repo', 'net'], cfg: '[push]\n\tdefault = current\n', raw: 'net', expect: 'brokered' },
  { args: ['push', '--rep=net'], cfg: '[push]\n\tdefault = current\n', raw: 'net', expect: 'brokered' },
  { args: ['fetch', '--no-tags', '-q', 'loc'], expect: 'local' },
  { args: ['fetch', '--jobs', '2', '--progr', 'loc'], expect: 'local' },
  { args: ['push', '--porcelain', '--dry-run', '-u', 'loc', 'main'], expect: 'local' },
  // `--end-of-options` ends the options like `--`
  { args: ['fetch', '--end-of-options', 'loc'], expect: 'local' },
  { args: ['fetch', '--end-of-options', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['fetch', '-o', '--end-of-options', 'net'], raw: 'net', expect: 'brokered' }, // here it is a value
  { args: ['push', '--dry-run', '--end-of-options', 'loc', 'main'], expect: 'local' },
  { args: ['push', '--end-of-options', 'net', 'main'], raw: 'net', expect: 'brokered' },
  // a bundle URI is downloaded even when the remote is local
  { args: ['fetch', 'loc'], cfg: '[fetch]\n\tbundleURI = https://127.0.0.1:1/b.bundle\n', raw: NEWER, expect: 'brokered' },
  // global options that take the next word do not hide the subcommand from the shim
  { args: ['--attr-source', 'HEAD', 'push', 'net', 'main'], raw: NEWER, expect: 'brokered' },
  { args: ['--shallow-file', '', 'fetch', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['--namespace', 'n', 'fetch', 'net'], raw: 'net', expect: 'brokered' },
  { args: ['--git-dir', '.git', 'push', 'net', 'main'], raw: 'net', expect: 'brokered' },
];

test(`shim vs real git: network destinations reach the broker, local ones do not (${VERSION})`, { skip }, async (t) => {
  const f = await fixture();
  const subst = (s) => s.replaceAll('@GIT@', f.native).replaceAll('@UP@', f.up).replaceAll('@ROOT@', f.root);
  const config = join(f.ws, '.git', 'config');
  const original = readFileSync(config, 'utf8');
  try {
    for (const c of CASES) {
      const args = c.args.map(subst);
      await t.test(`git ${c.args.join(' ')}${c.cfg ? ` [${c.cfg.replace(/\s+/g, ' ').trim()}]` : ''}`, async () => {
        writeFileSync(config, original + subst(c.cfg || ''));
        const raw = await f.probe('real', args);
        const want = c.raw ?? c.expect;
        assert.ok(['net', 'local', 'differs'].includes(want), 'a brokered case states what the real git does');
        if (want === 'net') assert.equal(raw.network, true, `the real git starts a network transport: ${raw.err}`);
        if (want === 'local') assert.deepEqual([raw.status, raw.network], [0, false], raw.err);
        writeFileSync(config, original + subst(c.cfg || '')); // `push -u` writes it
        const shim = await f.probe('shim', args);
        assert.deepEqual(shim.started, [], 'the shim itself never starts a network transport');
        assert.equal(shim.brokered, c.expect === 'brokered', shim.err);
        assert.equal(shim.ran, c.expect === 'local', 'git runs a local transfer, and only that');
        if (c.expect === 'local') assert.equal(shim.status, 0, shim.err);
        else {
          assert.notEqual(shim.status, 0);
          // The request kind: this broker has neither a push nor a fetch transport, and its refusal names the one asked for.
          assert.match(shim.err, new RegExp(`git ${args.includes('fetch') ? 'fetch' : 'push'} is not brokered`));
        }
      });
    }
  } finally { await f.close(); }
});

/** The options of `git <sub>`, long and short, from its own usage (older git prints it only inside a repository): [{ name, value }], `value` = takes the next word. */
function realOptions(sub, cwd, env) {
  const r = spawnSync(REAL, [sub, '--help-all'], { cwd, env, encoding: 'utf8' });
  const out = [];
  for (const line of `${r.stdout}${r.stderr}`.split('\n')) {
    if (!/^ {4}-/.test(line)) continue;
    // `-q, --[no-]quiet`, `--depth <depth>`, or a short option without a long name (`-n`).
    const m = /^ {4}(?:(-\w)(?:, (?=--)|(?= |$)))?(?:--(\[no-\])?([a-z][a-z0-9-]*))?(\[=| [<(]| |$)/.exec(line);
    assert.ok(m && (m[1] || m[3]), `git ${sub}: could not read the option line '${line}'`);
    const value = / [<(]/.test(m[4]);
    if (m[3]) out.push({ name: `--${m[3]}`, value, negatable: !!m[2] });
    if (m[1]) out.push({ name: m[1], value, negatable: false });
  }
  const kinds = new Set(out.map((o) => `${o.name.startsWith('--') ? 'long' : 'short'} ${o.value}`));
  assert.ok(out.length > 20 && kinds.size === 4, `could not read the options of git ${sub}`);
  return out;
}

// Options that keep a transfer brokered even when its destination is local, because they can reach another repository
// (`fetch -u` is a harmless flag, but is often meant as --upload-pack).
const NEVER_LOCAL = {
  fetch: new Set(['--all', '--multiple', '-m', '--stdin', '--recurse-submodules', '-u']),
  push: new Set(['--repo', '--recurse-submodules']),
};
// Options the broker refuses: they run a program, reach other repositories or read stdin. Every other option of this git
// must be allowed (`fetch -u` is refused for the same reason as above).
const REFUSED = {
  fetch: new Set(['--all', '--multiple', '-m', '--stdin', '--upload-pack', '-u', '--recurse-submodules', '--recurse-submodules-default']),
  push: new Set(['--receive-pack', '--exec', '--recurse-submodules', '--signed']),
};

test(`the help probe ignores the caller's git config (${VERSION})`, { skip }, async () => {
  const f = await fixture();
  const saved = process.env.GIT_CONFIG_GLOBAL;
  try {
    const config = join(f.root, 'caller.gitconfig');
    writeFileSync(config, '[fetch]\n\trecurseSubmodules = bogus\n[push]\n\tdefault = bogus\n');
    process.env.GIT_CONFIG_GLOBAL = config;
    for (const [sub, name] of [['fetch', '--depth'], ['push', '--force-with-lease']]) assert.ok(realOptions(sub, f.ws, f.env).some((o) => o.name === name), `git ${sub} has no ${name}`);
  } finally {
    if (saved === undefined) delete process.env.GIT_CONFIG_GLOBAL; else process.env.GIT_CONFIG_GLOBAL = saved;
    await f.close();
  }
});

test(`the option tables match the options of this git (${VERSION})`, { skip }, async () => {
  const f = await fixture();
  try {
    const memo = new Map();
    const git = (a) => {
      const k = a.join('\0');
      if (!memo.has(k)) { const r = spawnSync(REAL, a, { cwd: f.ws, env: f.env, encoding: 'utf8' }); memo.set(k, r.status === 0 ? r.stdout : null); }
      return memo.get(k);
    };
    const local = (...a) => gitDestinationIsLocal(a, git);
    assert.equal(local('fetch', 'loc'), true); assert.equal(local('fetch', 'net'), false);
    // Both remotes are github.com for the policies, so only the option arity decides which one is audited.
    const ctx = { cwd: f.ws, cwdBranch: 'main', remoteRepos: { loc: 'acme/loc', net: 'acme/net' } };
    const policy = { fetch: evaluateFetchPolicy, push: evaluatePushPolicy };
    for (const sub of ['fetch', 'push']) {
      const options = realOptions(sub, f.ws, f.env);
      for (const { name, value, negatable } of options) {
        // The destination is the word after the option's value, or directly after a flag.
        const argv = value ? [sub, name, 'loc', 'net'] : [sub, name, 'net', 'loc'];
        assert.equal(local(...argv), false, `git ${argv.join(' ')} goes to net, so it is not local`);
        // With a local destination the same option runs directly, unless it can reach another repository.
        const toLoc = value ? [sub, name, '1', 'loc'] : [sub, name, 'loc'];
        assert.equal(local(...toLoc), !NEVER_LOCAL[sub].has(name), `git ${toLoc.join(' ')}`);
        const inline = name.startsWith('--') ? `${name}=1` : `${name}1`;
        if (value) assert.equal(local(sub, inline, 'loc'), !NEVER_LOCAL[sub].has(name), `git ${sub} ${inline} loc`);
        if (negatable) assert.equal(local(sub, `--no-${name.slice(2)}`, 'loc'), true, `git ${sub} --no-${name.slice(2)} loc`);
        const d = policy[sub](argv, { pushAllowed: true }, ctx);
        assert.equal(d.allow, !REFUSED[sub].has(name), `git ${argv.join(' ')}: ${d.reason}`);
        if (d.allow) {
          assert.equal(d.remote, 'net', `git ${argv.join(' ')}: the broker audited '${d.remote}', git uses 'net'`);
          assert.deepEqual(d.fetchArgs ?? d.pushArgs, argv.slice(1), `git ${argv.join(' ')} is forwarded unchanged`);
        }
        assert.doesNotMatch(d.reason, /unknown/, `git ${sub} ${name} is missing from the broker's option table`);
        // Every abbreviation git would accept for a value option.
        for (let n = 3; value && n < name.length; n += 1) {
          const abbr = name.slice(0, n);
          if (options.some((o) => o.name === abbr || (o.name !== name && o.name.startsWith(abbr)))) continue;
          assert.equal(local(sub, abbr, 'loc', 'net'), false, `git ${sub} ${abbr} loc net goes to net`);
          const a = policy[sub]([sub, abbr, 'loc', 'net'], { pushAllowed: true }, ctx);
          // The push policy expands an abbreviation; the fetch policy wants a value option spelled out.
          assert.equal(a.allow, sub === 'push' && !REFUSED.push.has(name), `git ${sub} ${abbr} loc net: ${a.reason}`);
          if (a.allow) assert.deepEqual([a.remote, a.pushArgs], ['net', [abbr, 'loc', 'net']], `git ${sub} ${abbr} loc net is forwarded unchanged`);
        }
      }
      for (const name of [...NEVER_LOCAL[sub], ...REFUSED[sub], ...(sub === 'fetch' ? since(2, 56, ['--negotiation-include', '--negotiation-restrict'], []) : [])]) assert.ok(options.some((o) => o.name === name), `git ${sub} has no ${name}`);
      // An option of a future git may take a value or reach another repository: never local, in any form.
      for (const o of ['--not-an-option-yet', '--not-an-option-yet=x', '--no-such-option-yet', '--no-such-option-yet=x']) {
        assert.equal(local(sub, o, 'loc'), false, `git ${sub} ${o} loc`);
        assert.equal(local(sub, o, 'loc', 'net'), false, `git ${sub} ${o} loc net`);
      }
      assert.equal(local(sub, '-Z', 'loc', 'net'), false);
    }
  } finally { await f.close(); }
});

test(`a local transfer never follows a submodule or a missing object to the network (${VERSION})`, { skip }, async () => {
  const f = await fixture();
  try {
    // A populated submodule whose own remote is a network one, with recursion switched on in the config.
    const sub = join(f.ws, 'sub');
    f.git(f.ws, 'init', '-q', '-b', 'main', sub); f.git(sub, 'commit', '-q', '--allow-empty', '-m', 's');
    f.git(sub, 'remote', 'add', 'origin', NET); f.git(sub, 'remote', 'add', 'loc', NET); // a recursive push uses the parent's remote name
    // git pushes a submodule only when it has a remote-tracking ref and commits beyond it.
    f.git(sub, 'update-ref', 'refs/remotes/origin/main', 'HEAD'); f.git(sub, 'commit', '-q', '--allow-empty', '-m', 's2');
    writeFileSync(join(f.ws, '.gitmodules'), `[submodule "sub"]\n\tpath = sub\n\turl = ${NET}\n\tfetchRecurseSubmodules = true\n`);
    f.git(f.ws, 'add', '.gitmodules', 'sub'); f.git(f.ws, 'commit', '-qm', 'sub');
    f.git(f.ws, 'config', 'submodule.sub.url', NET); f.git(f.ws, 'config', 'submodule.recurse', 'true'); f.git(f.ws, 'config', 'push.recurseSubmodules', 'on-demand');
    for (const args of [['fetch', 'loc'], ['push', '--dry-run', 'loc', 'main']]) {
      const raw = await f.probe('real', args);
      assert.equal(raw.network, true, `git ${args.join(' ')} recurses: ${raw.err}`);
      const shim = await f.probe('shim', args);
      assert.equal(shim.status, 0, shim.err);
      assert.deepEqual([shim.started, shim.brokered, shim.ran], [[], false, true]);
    }
    // A partial clone whose promisor is a network remote: git would lazily fetch the blobs a push needs.
    f.git(f.up, 'config', 'uploadpack.allowFilter', 'true');
    const partial = join(f.root, 'partial');
    f.git(f.root, 'clone', '-q', '--no-checkout', '--filter=blob:none', `file://${f.up}`, partial);
    f.git(partial, 'remote', 'set-url', 'origin', NET);
    f.git(f.root, 'init', '-q', '--bare', join(f.root, 'empty.git'));
    const args = ['push', '../empty.git', 'main'];
    const raw = await f.probe('real', args, { cwd: partial });
    assert.equal(raw.network, true, `the real git fetches the missing blob: ${raw.err}`);
    const shim = await f.probe('shim', args, { cwd: partial });
    assert.notEqual(shim.status, 0);
    assert.deepEqual([shim.started, shim.brokered, shim.ran], [[], false, true]);
  } finally { await f.close(); }
});

test('the sandbox probe fails when the rules cannot be applied, not only when the kernel lacks them', { skip: noSandbox }, () => {
  // The kernel allows 16 nested rulesets. At the deepest level that still works, the ABI query succeeds
  // but one more ruleset is refused.
  const nested = (depth, ...cmd) => {
    const argv = [...Array.from({ length: depth }, () => ['python3', LANDLOCK, '/']).flat(), ...cmd];
    return spawnSync(argv[0], argv.slice(1), { encoding: 'utf8' });
  };
  let depth = 16;
  while (depth > 0 && nested(depth, 'true').status !== 0) depth -= 1;
  assert.ok(depth > 0);
  const r = nested(depth, 'python3', LANDLOCK, '--probe');
  assert.equal(r.status, 1, r.stderr); assert.match(r.stderr, /not usable: .*landlock_restrict_self/);
});

test(`the bypass stays inside the agent sandbox and carries no host credential (${VERSION})`, { skip: skip || (noSandbox && !EXPECTED) }, async () => {
  assert.equal(noSandbox, false, 'Landlock with TCP rules (Linux >= 6.7) and python3 are required');
  const f = await fixture();
  const box = join(f.root, 'box'); const outside = join(f.root, 'outside.git'); const escaped = join(f.root, 'escaped');
  try {
    mkdirSync(box);
    const ws = join(box, 'ws'); const inside = join(box, 'inside.git');
    f.git(f.root, 'clone', '-q', '-o', 'loc', f.up, ws);
    f.git(ws, 'commit', '-q', '--allow-empty', '-m', 'two');
    f.git(ws, 'remote', 'add', 'net', NET);
    for (const d of [inside, outside]) f.git(f.root, 'init', '-q', '--bare', '-b', 'main', d);
    const sandbox = [box]; // the only writable directory
    // The sandbox refuses TCP: the same connect to a live listener works outside it.
    const server = createServer((s) => s.end()).listen(0, '127.0.0.1');
    await once(server, 'listening');
    try {
      const dial = [process.execPath, '-e', `require('net').connect(${server.address().port}, '127.0.0.1').on('connect', () => process.exit(0)).on('error', (e) => { console.error(e.code); process.exit(3); })`];
      const open = await run(dial[0], dial.slice(1), { cwd: ws, env: f.env });
      assert.equal(open.status, 0, open.err);
      const refused = await run('python3', [LANDLOCK, sandbox.join(':'), ...dial], { cwd: ws, env: f.env });
      assert.deepEqual([refused.status, refused.err.trim()], [3, 'EACCES']);
    } finally { server.close(); }
    const extra = { GIT_TRACE: '0' };
    const shim = (args) => f.probe('shim', args, { cwd: ws, sandbox, extra });
    // A hook of the destination runs in the sandbox too: it cannot write outside or see a host credential.
    writeFileSync(join(inside, 'hooks', 'post-receive'), `#!/bin/sh\nenv > '${join(box, 'hook-env')}'\n(echo x > '${escaped}') 2>/dev/null\nexit 0\n`, { mode: 0o755 });
    // A planted credential helper is never asked by a local transfer.
    f.git(ws, 'config', 'credential.helper', `!f() { echo ran >> '${join(box, 'helper-ran')}'; }; f`);
    const ok = await shim(['push', '-q', inside, 'main']);
    assert.equal(ok.status, 0, ok.err); assert.equal(ok.brokered, false);
    assert.equal(f.git(inside, 'rev-parse', 'main'), f.git(ws, 'rev-parse', 'HEAD'));
    const hookEnv = readFileSync(join(box, 'hook-env'), 'utf8');
    assert.match(hookEnv, /^GIT_NO_LAZY_FETCH=1$/m); assert.doesNotMatch(hookEnv, new RegExp(HOST_TOKEN));
    assert.equal(existsSync(escaped), false, 'the hook could not write outside the sandbox');
    assert.equal(existsSync(join(box, 'helper-ran')), false);
    // Reading a repository outside the sandbox is allowed; writing to one is not, and the host does not do it instead.
    // The commit is newer than the clone, so only a real fetch can create the ref.
    f.git(f.ws, 'commit', '-q', '--allow-empty', '-m', 'three'); f.git(f.ws, 'push', '-q', 'loc', 'main');
    const tip = f.git(f.up, 'rev-parse', 'main');
    assert.throws(() => f.git(ws, 'cat-file', '-e', tip), 'the clone does not have the commit yet');
    const read = await shim(['fetch', '-q', f.up, 'main:refs/heads/fresh']);
    assert.equal(read.status, 0, read.err); assert.equal(read.brokered, false);
    assert.equal(f.git(ws, 'rev-parse', 'refs/heads/fresh'), tip);
    const write = await shim(['push', '-q', outside, 'main']);
    assert.notEqual(write.status, 0); assert.equal(write.brokered, false);
    assert.equal(f.git(outside, 'for-each-ref'), '');
    // The same push works without the sandbox: the sandbox is what stopped it.
    assert.equal((await f.probe('real', ['push', '-q', outside, 'main'], { cwd: ws })).status, 0);
    // A network remote still goes to the broker over its socket, from inside the sandbox.
    const net = await shim(['push', 'net', 'main']);
    assert.notEqual(net.status, 0); assert.equal(net.brokered, true, net.err);
  } finally { await f.close(); }
});
