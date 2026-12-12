// Issue #433: gh broker — policy kernel table tests + end-to-end shim/socket tests.
import { connect } from 'node:net';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, readFileSync, chmodSync, realpathSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn, execFileSync } from 'node:child_process';
import { evaluateGhPolicy, verifyPrHead, shimRewriteFiles, buildGhScope, normalizeRepo, startGhBroker, installGhShim, ghBrokerEnabled, GH_BROKER_SOCKET_ENV, brokerExecEnv, BROKER_EXEC_CWD, ghBrokerRequest, redactArgv, lineReader } from './gh-broker.mjs';
import { EventEmitter } from 'node:events';

const scope = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', repoUrls: ['acme/lib'], branches: ['feat/x'] });
const ctx = { cwdRepos: ['acme/app'], cwdBranch: 'feat/x', env: {} };
const pol = (argv, c = ctx) => evaluateGhPolicy(argv, scope, c);

test('normalizeRepo', () => {
  assert.equal(normalizeRepo('https://github.com/Acme/App.git'), 'acme/app');
  assert.equal(normalizeRepo('git@github.com:acme/app.git'), 'acme/app');
  assert.equal(normalizeRepo('github.com/acme/app'), 'acme/app');
  assert.equal(normalizeRepo('ghe.corp.com/acme/app'), null);
  assert.equal(normalizeRepo('https://evil.com/acme/app'), null);
  assert.equal(normalizeRepo('acme/../x'), null);
});

const ALLOW = [
  [['issue', 'view', '433', '--comments']],
  [['issue', 'view', '1', '-R', 'acme/lib']],
  [['issue', 'list', '--state', 'open']],
  [['issue', 'comment', '5', '--body-file', '-']],
  [['pr', 'view']],
  [['pr', 'diff', '12']],
  [['pr', 'checks', '12']],
  [['pr', 'list', '--head', 'feat/x']],
  [['pr', 'comment', '12', '-b', 'hi']],
  [['pr', 'review', '12', '--comment', '-b', 'nit']],
  [['pr', 'create', '--base', 'main', '--title', 't', '--body', 'b']],
  [['pr', 'create', '--head', 'feat/x', '-t', 't', '-b', 'b']],
  [['pr', 'edit', 'feat/x', '--title', 't']],
  [['run', 'view', '99', '--log-failed']],
  [['run', 'list', '-b', 'feat/x']],
  [['run', 'list', '-w', 'ci.yml']],
  [['run', 'list', '-e', 'push']],
  [['issue', 'view', 'https://github.com/acme/app/issues/3']],
  [['pr', 'edit', 'https://github.com/acme/app/pull/3', '-t', 'x']],
  [['api', 'repos/acme/app/issues/433/comments', '--paginate']],
  [['api', '/repos/{owner}/{repo}/pulls/1']],
  [['api', 'https://api.github.com/repos/acme/app/pulls']],
  [['api', '-X', 'POST', 'repos/acme/app/issues/3/comments', '-f', 'body=x']],
  [['api', 'repos/acme/app/pulls/3/comments/77/replies', '-f', 'body=x']],
  [['api', 'repos/acme/app/pulls/3/reviews', '-f', 'event=COMMENT', '-f', 'body=x']],
  [['api', 'graphql', '-f', 'query=query { viewer { login } }']],
  [['search', 'issues', 'flaky', '--repo', 'acme/app']],
  [['--version']],
];
for (const [argv] of ALLOW) {
  test(`allow: gh ${argv.join(' ')}`, () => { const d = pol(argv); assert.equal(d.allow, true, d.reason); });
}

const DENY = [
  [['auth', 'token'], /supervisor owns/],
  [['auth', 'status', '--show-token'], /supervisor owns/],
  [['secret', 'list'], /supervisor owns/],
  [['variable', 'set', 'X'], /supervisor owns/],
  [['ssh-key', 'list'], /supervisor owns/],
  [['gpg-key', 'list'], /supervisor owns/],
  [['repo', 'delete', 'acme/app'], /supervisor owns/],
  [['repo', 'edit'], /supervisor owns/],
  [['release', 'create', 'v1'], /supervisor owns/],
  [['workflow', 'run', 'ci.yml'], /supervisor owns/],
  [['pr', 'merge', '12'], /PR gate/],
  [['pr', 'checkout', '12'], /allowlist/],
  [['pr', 'close', '12'], /allowlist/],
  [['pr', 'review', '12', '--approve'], /comment/],
  [['pr', 'review', '12', '-a'], /comment/],
  [['pr', 'create', '--head', 'main', '-t', 't', '-b', 'b'], /not this job's branch/],
  [['pr', 'create', '--head', 'acme:other', '-t', 't', '-b', 'b'], /owner-qualified/],
  [['pr', 'create', '--head', 'other-user:feat/x', '-t', 't', '-b', 'b'], /owner-qualified/],
  [['pr', 'create', '--head', 'feat/x', '--fill'], /--fill/],
  [['pr', 'create', '--head', 'feat/x', '-f'], /--fill/],
  [['pr', 'create', '--head', 'feat/x', '--fill-first'], /--fill/],
  [['pr', 'create', '--head', 'feat/x', '--fill-verbose', '-t', 't', '-b', 'b'], /--fill/],
  [['pr', 'create', '--head', 'feat/x', '-t', 't'], /--title and --body/],
  [['pr', 'create', '--head', 'feat/x', '-b', 'b'], /--title and --body/],
  // review round 1 (#434): value-taking shorts inside clusters
  [['api', 'repos/acme/app/issues/1/comments', '-iFbody=@/etc/passwd'], /@file/],
  [['api', 'repos/acme/app/issues/1/comments', '-iF', 'body=@/etc/passwd'], /@file/],
  [['issue', 'comment', '1', '-xF/etc/passwd'], /stdin/],
  // URL selectors carry their own repo
  [['issue', 'comment', 'https://github.com/other/repo/issues/1', '-b', 'x'], /outside the checked/],
  [['pr', 'view', 'https://github.com/other/repo/pull/1'], /outside the checked/],
  [['pr', 'edit', 'https://github.com/other/repo/pull/1', '-t', 'x'], /outside the checked/],
  [['pr', 'view', 'https://evil.com/acme/app/pull/1'], /only github.com/],
  [['pr', 'view', 'https://github.com/acme/app/commit/abc'], /only \.\.\./],
  // GraphQL keyword hidden behind '#' in a string / CR-terminated comment
  [['api', 'graphql', '-f', 'query=query { a(x:"#") } mutation M { deleteRepository(input:{}) { clientMutationId } }'], /mutation/],
  [['api', 'graphql', '-f', 'query=# c\rmutation M { x }'], /mutation/],
  // --input body could carry APPROVE
  [['api', 'repos/acme/app/pulls/3/reviews', '-f', 'event=COMMENT', '--input', '-'], /--input/],
  [['api', 'repos/acme/app/pulls/3/reviews', '-f', 'event=COMMENT', '-f', 'event=APPROVE'], /COMMENT/],
  [['pr', 'view', '1', '-w'], /web/],
  [['pr', 'edit', 'other-branch', '-t', 'x'], /not this job's/],
  [['issue', 'view', '1', '-R', 'other/repo'], /outside this job's scope/],
  [['issue', 'view', '1', '--repo=other/repo'], /outside this job's scope/],
  [['issue', 'view', '1', '-Rother/repo'], /outside this job's scope/],
  [['issue', 'view', '1', '-R', 'ghe.corp/acme/app'], /outside/],
  [['issue', 'view', '1', '--hostname', 'evil.com'], /only github.com/],
  [['issue', 'comment', '1', '--body-file', '/Users/x/.config/gh/hosts.yml'], /stdin/],
  [['issue', 'comment', '1', '-F', '/etc/passwd'], /stdin/],
  [['issue', 'view', '1', '--web'], /web/],
  [['api', '-X', 'POST', 'repos/acme/app/issues'], /supervisor owns/],
  [['api', '--method=DELETE', 'repos/acme/app/git/refs/heads/main'], /supervisor owns/],
  [['api', 'repos/acme/app/pulls/1/merge', '-X', 'PUT'], /supervisor owns/],
  [['api', 'repos/acme/app/labels', '-f', 'name=x'], /supervisor owns/],
  [['api', 'repos/other/repo/issues'], /outside this job's scope/],
  [['api', '/repos/other/repo/contents/x'], /outside this job's scope/],
  [['api', 'repos/acme/app/../../other/repo/issues'], /traversal|outside/],
  [['api', 'repos/acme/app/%2e%2e/x'], /traversal/],
  [['api', 'user'], /only repos/],
  [['api', 'https://evil.com/repos/acme/app'], /not brokered/],
  [['api', '-H', 'X-HTTP-Method-Override: DELETE', 'repos/acme/app'], /Override/],
  [['api', 'repos/acme/app/issues/1/comments', '-F', 'body=@/etc/passwd'], /@file/],
  [['api', 'repos/acme/app/issues/1/comments', '--input', '/etc/passwd'], /--input/],
  [['api', 'repos/acme/app/pulls/3/reviews', '-f', 'event=APPROVE'], /COMMENT/],
  [['api', 'graphql', '-f', 'query=mutation { deleteRepository(input:{}) { clientMutationId } }'], /mutation/],
  [['api', 'graphql', '-f', 'query=  MUTATION X { a }'], /mutation/],
  [['api', 'graphql', '-F', 'query=@q.graphql'], /inline/],
  [['api', 'graphql', '--input', '-'], /query=|--input/],
  [['search', 'issues', 'x'], /--repo/],
  [['search', 'issues', 'x', '--repo', 'other/repo'], /outside/],
  [['search', 'code', 'repo:other/x', '--repo', 'acme/app'], /qualifiers/],
  [['pr', 'list', '-R', 'acme/app', '-S', 'repo:victim/private'], /qualifiers/],
  [['pr', 'list', '-R', 'acme/app', '--search', 'x) OR (repo:victim/private'], /grouping/],
  [['issue', 'list', '-R', 'acme/app', '-S', 'org:victim'], /qualifiers/],
  [['issue', 'list', '-R', 'acme/app', '--search=x (user:victim)'], /grouping/],
  [['pr', 'list', '-R', 'acme/app', '-S', '-repo:acme/app'], /qualifiers/],
  [['co', '12'], /allowlist/], // an alias
  [['my-ext'], /allowlist/],
  [['extension', 'install', 'x/y'], /supervisor owns/],
  [['-R', 'acme/app', 'issue', 'view', '1'], /global flag/],
];
for (const [argv, re] of DENY) {
  test(`deny: gh ${argv.join(' ')}`, () => { const d = pol(argv); assert.equal(d.allow, false, `allowed: ${JSON.stringify(d)}`); assert.match(d.reason, re); });
}

test('GH_REPO env is checked like -R; GH_HOST foreign is refused', () => {
  assert.equal(pol(['issue', 'view', '1'], { ...ctx, env: { GH_REPO: 'other/repo' } }).allow, false);
  assert.equal(pol(['issue', 'view', '1'], { ...ctx, env: { GH_REPO: 'acme/lib' } }).repo, 'acme/lib');
  assert.match(pol(['issue', 'view', '1'], { ...ctx, env: { GH_HOST: 'ghe.corp' } }).reason, /GH_HOST/);
  assert.equal(pol(['api', 'repos/{owner}/{repo}/issues'], { ...ctx, env: { GH_REPO: 'other/x' } }).allow, false);
});

test('cwd remote outside scope requires explicit -R; no cwd repo denies', () => {
  assert.equal(pol(['issue', 'view', '1'], { cwdRepos: ['acme/app', 'evil/fork'] }).allow, false);
  assert.equal(pol(['issue', 'view', '1'], { cwdRepos: [] }).allow, false);
  assert.equal(pol(['issue', 'view', '1', '-R', 'acme/app'], { cwdRepos: ['evil/fork'] }).allow, true);
});

test('executed argv always pins -R to the checked repo and the selector', () => {
  assert.deepEqual(pol(['issue', 'view', '7', '--repo', 'acme/lib']).argv, ['issue', 'view', '7', '-R', 'acme/lib']);
  assert.deepEqual(pol(['pr', 'view', '--json', 'url']).argv, ['pr', 'view', 'feat/x', '--json', 'url', '-R', 'acme/app']);
  assert.deepEqual(pol(['pr', 'create', '-t', 't', '-b', 'b']).argv, ['pr', 'create', '-t', 't', '-b', 'b', '-R', 'acme/app', '--head', 'feat/x']);
});

test('pr edit by number needs a broker head check', () => {
  const d = pol(['pr', 'edit', '12', '-t', 'x']);
  assert.equal(d.allow, true);
  assert.deepEqual(d.needsPrHeadCheck, { number: '12', branches: ['feat/x'], selIndex: 2 });
});

test('value-aware repo stripping keeps body values verbatim', () => {
  const d = pol(['issue', 'comment', '1', '--body', '--repo=notes', '-R', 'acme/app']);
  assert.equal(d.allow, true, d.reason);
  assert.deepEqual(d.argv, ['issue', 'comment', '1', '--body', '--repo=notes', '-R', 'acme/app']);
  const c = pol(['issue', 'comment', '1', '-b', '-R']);
  assert.deepEqual(c.argv, ['issue', 'comment', '1', '-b', '-R', '-R', 'acme/app']);
});

test('URL selectors are rewritten to numbers; pr edit by URL needs a head check', () => {
  const d = pol(['issue', 'view', 'https://github.com/acme/app/issues/3']);
  assert.deepEqual(d.argv, ['issue', 'view', '3', '-R', 'acme/app']);
  const e = pol(['pr', 'edit', 'https://github.com/acme/app/pull/3', '-t', 'x']);
  assert.equal(e.needsPrHeadCheck?.number, '3');
  assert.deepEqual(e.argv, ['pr', 'edit', '3', '-t', 'x', '-R', 'acme/app']);
});

test('pr create with no known job branch is refused', () => {
  const s = buildGhScope({ repoUrls: ['acme/app'] });
  assert.equal(evaluateGhPolicy(['pr', 'create', '-t', 't', '-b', 'b'], s, ctx).allow, false);
});

test('ghBrokerEnabled honours NANO_GH_BROKER=off', () => {
  assert.equal(ghBrokerEnabled({}, 'darwin'), true);
  assert.equal(ghBrokerEnabled({ NANO_GH_BROKER: 'off' }, 'linux'), false);
  assert.equal(ghBrokerEnabled({}, 'win32'), false);
});

// ── end to end: real shim → socket → fake gh ───────────────────────────────
const posix = process.platform !== 'win32';
test('e2e: shim forwards argv/stdin, streams output + exit code, refuses denied verbs, holds no token', { skip: !posix }, async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'ghb-')));
  try {
    // A fake "real gh" that echoes argv/stdin and proves it got the HOST token.
    const fake = join(root, 'fake-gh');
    writeFileSync(fake, '#!/bin/sh\nif [ "$2" = "repos/acme/app/pulls" ]; then echo \'[{"number":7,"title":"a"},{"number":8,"title":"b"}]\'; exit 0; fi\necho "argv:$*"\necho "token:${GH_TOKEN:-none}"\nif [ "$3" = "boom" ]; then echo bad >&2; exit 3; fi\ncat\n');
    chmodSync(fake, 0o755);
    const ws = join(root, 'ws');
    execFileSync('git', ['init', '-q', '-b', 'feat/x', ws]);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', 'https://github.com/acme/app.git']);
    // AF_UNIX paths are short-capped; production uses the aliased short job TMPDIR.
    const sockDir = mkdtempSync(join(root.length > 60 && process.platform !== 'win32' ? '/tmp' : root, 'gb-'));
    const sock = join(sockDir, 's.sock');
    const lines = [];
    const logger = { info: (l) => lines.push(l), warn: (l) => lines.push(l) };
    const broker = await startGhBroker({ socketPath: sock, scope, roots: [ws], defaultCwd: ws, ghBin: fake, env: { ...process.env, GH_TOKEN: 'host-secret' }, logger, audit: { jobKey: 'J1', elementInstanceKey: 'E1' } });
    const envPatch = installGhShim(join(root, 'bin'), { socketPath: sock, basePath: process.env.PATH });
    assert.equal(envPatch[GH_BROKER_SOCKET_ENV], sock);
    // Job env: no GH_TOKEN, shim first on PATH.
    const jobEnv = { ...process.env, ...envPatch };
    delete jobEnv.GH_TOKEN; delete jobEnv.GITHUB_TOKEN;
    // Async: the broker lives in this process, so a sync spawn would deadlock.
    const run = (args, input) => new Promise((res) => {
      const c = spawn('gh', args, { cwd: ws, env: jobEnv });
      let stdout = ''; let stderr = '';
      c.stdout.on('data', (d) => { stdout += d; }); c.stderr.on('data', (d) => { stderr += d; });
      c.on('close', (status) => res({ status, stdout, stderr }));
      c.stdin.end(input ?? '');
    });

    const ok = await run(['issue', 'view', '433', '--comments']);
    assert.equal(ok.status, 0, ok.stderr);
    assert.match(ok.stdout, /argv:issue view 433 --comments -R acme\/app/);
    assert.match(ok.stdout, /token:host-secret/); // the REAL gh (worker side) has the credential

    const body = join(ws, 'body.md'); writeFileSync(body, 'hello from file');
    const c = await run(['issue', 'comment', '1', '--body-file', body]);
    assert.equal(c.status, 0, c.stderr);
    assert.match(c.stdout, /--body-file -/);
    assert.match(c.stdout, /hello from file/);

    const piped = await run(['pr', 'comment', '2', '--body-file', '-'], 'piped body');
    assert.match(piped.stdout, /piped body/);

    // A real --body-file path with piped stdin: the FILE is the body; stdin is never substituted.
    const mixed = await run(['issue', 'comment', '1', '--body-file', body], 'PIPED-SHOULD-NOT-APPEAR');
    assert.equal(mixed.status, 0, mixed.stderr);
    assert.match(mixed.stdout, /hello from file/);
    assert.doesNotMatch(mixed.stdout, /PIPED-SHOULD-NOT-APPEAR/);
    const twoStdin = await run(['issue', 'comment', '1', '--body-file', body, '-F', '-'], 'x');
    assert.notEqual(twoStdin.status, 0);
    assert.match(twoStdin.stderr, /only one file\/stdin argument/);

    // Multi-byte UTF-8 split across chunk boundaries (written byte-by-byte) round-trips byte-exact.
    const uni = 'Fix — naïve café 日本語 🚀 ü';
    const reqBytes = Buffer.from(`${JSON.stringify({ argv: ['issue', 'comment', '1', '--body', uni], cwd: ws, stdin: Buffer.from(uni).toString('base64') })}\n`, 'utf8');
    const respBytes = await new Promise((res, rej) => {
      const s = connect(sock); const parts = [];
      s.on('error', rej); s.on('data', (d) => parts.push(d)); s.on('close', () => res(Buffer.concat(parts)));
      s.on('connect', async () => { for (const byte of reqBytes) { s.write(Buffer.from([byte])); await new Promise((r) => setImmediate(r)); } });
    });
    let outBytes = Buffer.alloc(0);
    const reader = lineReader();
    for (let i = 0; i < respBytes.length; i++) {
      for (const line of reader(respBytes.subarray(i, i + 1))) { const m = JSON.parse(line); if (m.t === 'out') outBytes = Buffer.concat([outBytes, Buffer.from(m.d, 'base64')]); }
    }
    assert.ok(outBytes.includes(Buffer.from(`argv:issue comment 1 --body ${uni}`, 'utf8')), outBytes.toString('utf8'));
    assert.ok(outBytes.includes(Buffer.from(uni, 'utf8')));
    assert.ok(!outBytes.toString('utf8').includes('\uFFFD'));

    const fail = await run(['issue', 'view', 'boom']);
    assert.equal(fail.status, 3);
    assert.match(fail.stderr, /bad/);

    // #443: `gh auth` is answered by the shim itself (no credential in the sandbox).
    const tok = await run(['auth', 'token']);
    assert.equal(tok.status, 1);
    assert.match(tok.stderr, /gh auth is not available/);
    assert.doesNotMatch(tok.stdout + tok.stderr, /host-secret/);

    // #443 (1): --jq / --template are stripped and applied locally to the brokered output.
    const jq = await run(['api', 'repos/acme/app/pulls', '--jq', '.[].number']);
    assert.equal(jq.status, 0, jq.stderr);
    assert.equal(jq.stdout, '7\n8\n');
    const tpl = await run(['api', 'repos/acme/app/pulls', '-t', '{{range .}}#{{.number}} {{.title}}{{"\\n"}}{{end}}']);
    assert.equal(tpl.status, 0, tpl.stderr);
    assert.equal(tpl.stdout, '#7 a\n#8 b\n');
    // #443 (2): api -F key=@file is read in the sandbox and sent inline.
    const at = await run(['api', 'repos/acme/app/issues/1/comments', '-X', 'POST', '-F', `body=@${body}`]);
    assert.equal(at.status, 0, at.stderr);
    assert.match(at.stdout, /argv:api repos\/acme\/app\/issues\/1\/comments -X POST -f body=hello from file/);
    // #443 (3): no -R → inferred from the cwd remote (the broker still pins/checks it).
    const inf = await run(['pr', 'view', '5']);
    assert.equal(inf.status, 0, inf.stderr);
    assert.match(inf.stdout, /-R acme\/app/);

    const other = await run(['issue', 'view', '1', '-R', 'other/repo']);
    assert.equal(other.status, 1);

    // The shim itself carries no credential.
    assert.doesNotMatch(readFileSync(join(root, 'bin', 'gh'), 'utf8'), /host-secret/);
    assert.ok(lines.some((l) => /ALLOW\(read acme\/app\) gh issue view .*433/.test(l) && /job J1 \(eik E1\)/.test(l)));
    assert.ok(!lines.some((l) => /gh auth token/.test(l)));
    await broker.close();
    rmSync(sockDir, { recursive: true, force: true });
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('broker answers malformed frames (null / non-string argv) instead of crashing; close() drops open sockets', { skip: !posix }, async () => {

  const dir = mkdtempSync(join(tmpdir(), 'ghb-'));
  const b = await startGhBroker({ socketPath: join(dir, 's.sock'), scope, logger: { info() {}, warn() {} }, _spawn: () => { throw new Error('must not spawn'); } });
  const raw = (line) => new Promise((res) => { const s = connect(b.socketPath); let o = ''; s.on('data', (d) => { o += d; }); s.on('close', () => res(o)); s.on('connect', () => s.write(line)); });
  for (const frame of ['null\n', '{"argv":[1]}\n', '[]\n', '{"argv":["issue"],"env":null,"cwd":5}\n']) assert.match(await raw(frame), /"code":2/);
  const idle = connect(b.socketPath);
  await new Promise((r) => idle.on('connect', r));
  const closed = new Promise((r) => idle.on('close', r));
  await b.close();
  await closed;
  rmSync(dir, { recursive: true, force: true });
});

// #433 (operator decision): a brokered harness gets no GitHub token unless opted out.
import { brokerTokenStripNames as _strip } from './gh-broker.mjs';
import { runAgentJob as _runAgentJob } from './c8ctl-plugin.js';
test('brokerTokenStripNames: broker job strips tokens + authRef; allowPr / opt-out / inactive keep them', () => {
  const s = _strip({ brokerActive: true, authRefName: 'MY_PAT', env: {} });
  for (const k of ['GITHUB_TOKEN', 'GH_TOKEN', 'MY_PAT']) assert.ok(s.includes(k), k);
  assert.deepEqual(_strip({ brokerActive: true, allowPr: true, env: {} }), []);
  assert.deepEqual(_strip({ brokerActive: true, env: { NANO_GH_BROKER_KEEP_TOKEN: '1' } }), []);
  assert.deepEqual(_strip({ brokerActive: false, env: {} }), []);
  assert.ok(_strip({ brokerActive: true, env: { NANO_GH_BROKER_KEEP_TOKEN: 'off' } }).includes('GH_TOKEN'));
});
for (const keep of [false, true]) {
  test(`broker job harness ${keep ? 'with' : 'without'} the opt-out ${keep ? 'sees' : 'does not see'} the token`, { skip: process.platform === 'win32' }, async () => {
    const prev = { g: process.env.GITHUB_TOKEN, h: process.env.GH_TOKEN };
    process.env.GITHUB_TOKEN = 'envtok'; process.env.GH_TOKEN = 'envtok2';
    try {
      const stripEnv = _strip({ brokerActive: true, authRefName: 'MY_PAT', env: keep ? { NANO_GH_BROKER_KEEP_TOKEN: 'true' } : {} });
      const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
      const envelope = { schemaVersion: 1, setup: { commands: [], env: {} }, task: {} };
      const profile = { name: 'p', rank: 'senior', command: 'printf "%s|%s|%s" "$GITHUB_TOKEN" "$GH_TOKEN" "$MY_PAT"', model: '', capabilities: [] };
      const r = await _runAgentJob(profile, job, { sandbox: 'none', envelope, timeoutMs: 30_000, secretEnv: { MY_PAT: 'sec' }, stripEnv });
      assert.equal(r.ok, true, r.error || r.stderr);
      assert.equal(r.stdout, keep ? 'envtok|envtok2|sec' : '||');
    } finally {
      if (prev.g === undefined) delete process.env.GITHUB_TOKEN; else process.env.GITHUB_TOKEN = prev.g;
      if (prev.h === undefined) delete process.env.GH_TOKEN; else process.env.GH_TOKEN = prev.h;
    }
  });
}

// ── review round 2 ──
test('caller-supplied jq is refused on every route (gh jq exposes env.GH_TOKEN)', () => {
  for (const a of [
    ['api', 'repos/acme/app', '--jq', 'env.GH_TOKEN'],
    ['api', 'repos/acme/app', '-q', 'env.GH_TOKEN'],
    ['api', 'repos/acme/app', '--jq=env.GH_TOKEN'],
    ['pr', 'view', '1', '--json', 'url', '-q', 'env'],
    ['issue', 'list', '--json', 'title', '--jq=env'],
  ]) assert.equal(pol(a).allow, false, a.join(' '));
});

test('attachments are refused (host gh would open a sandbox symlink)', () => {
  for (const a of [
    ['issue', 'comment', '1', '-b', 'x', '--attach=/job/leak.png'],
    ['pr', 'comment', '1', '-b', 'x', '--attach', '/job/leak.png'],
  ]) assert.equal(pol(a).allow, false, a.join(' '));
});

test('pr edit by branch is also head-verified and pinned', () => {
  const d = pol(['pr', 'edit', 'feat/x', '-t', 'x']);
  assert.deepEqual(d.needsPrHeadCheck, { number: 'feat/x', branches: ['feat/x'], selIndex: 2 });
  const e = pol(['pr', 'edit', '-t', 'x']);
  assert.equal(e.needsPrHeadCheck?.selIndex, 2);
  assert.equal(e.argv[2], 'feat/x');
});

test('verifyPrHead requires the same repository and branch', () => {
  const ok = { number: 5, headRefName: 'feat/x', isCrossRepository: false, headRepository: { name: 'app' }, headRepositoryOwner: { login: 'Acme' } };
  assert.equal(verifyPrHead(ok, 'acme/app', ['feat/x']), null);
  assert.match(verifyPrHead({ ...ok, isCrossRepository: true, headRepositoryOwner: { login: 'evil' } }, 'acme/app', ['feat/x']), /head repository/);
  assert.match(verifyPrHead({ ...ok, headRepositoryOwner: { login: 'evil' } }, 'acme/app', ['feat/x']), /head repository/);
  assert.match(verifyPrHead({ ...ok, headRefName: 'main' }, 'acme/app', ['feat/x']), /not this job/);
  assert.ok(verifyPrHead(null, 'acme/app', ['feat/x']));
  assert.ok(verifyPrHead({ ...ok, number: undefined }, 'acme/app', ['feat/x']));
});

test('shim file rewrite is value-aware and handles attached shorthand', () => {
  assert.deepEqual(shimRewriteFiles(['issue', 'comment', '1', '--body', '--body-file', '-R', 'acme/app']),
    { argv: ['issue', 'comment', '1', '--body', '--body-file', '-R', 'acme/app'], file: null, stdin: false });
  assert.deepEqual(shimRewriteFiles(['issue', 'comment', '1', '-Fcomment.md']), { argv: ['issue', 'comment', '1', '-F', '-'], file: 'comment.md', stdin: false });
  assert.deepEqual(shimRewriteFiles(['pr', 'comment', '1', '--body-file=c.md']), { argv: ['pr', 'comment', '1', '--body-file', '-'], file: 'c.md', stdin: false });
  assert.deepEqual(shimRewriteFiles(['api', 'repos/a/b/issues/1/comments', '-F', 'body=x', '--input', 'b.json']),
    { argv: ['api', 'repos/a/b/issues/1/comments', '-F', 'body=x', '--input', '-'], file: 'b.json', stdin: false });
  assert.ok(shimRewriteFiles(['pr', 'comment', '1', '-F', 'a', '--body-file', 'b']).error);
  // Stdin is substituted ONLY for an explicit `-`; a real path never reads stdin,
  // and more than one stdin consumer (file + `-`, `-` twice, --input + @-) is refused.
  assert.deepEqual(shimRewriteFiles(['pr', 'comment', '1', '--body-file', '-']), { argv: ['pr', 'comment', '1', '--body-file', '-'], file: null, stdin: true });
  assert.deepEqual(shimRewriteFiles(['pr', 'comment', '1', '-F', '-']), { argv: ['pr', 'comment', '1', '-F', '-'], file: null, stdin: true });
  assert.ok(shimRewriteFiles(['pr', 'comment', '1', '--body-file', 'a.md', '-F', '-']).error);
  assert.ok(shimRewriteFiles(['pr', 'comment', '1', '-F', '-', '--body-file', '-']).error);
  assert.ok(shimRewriteFiles(['api', 'x', '--input', '-', '-F', 'body=@-']).error);
  assert.ok(shimRewriteFiles(['api', 'x', '--input', 'b.json', '-F', 'body=@-']).error);
  assert.equal(shimRewriteFiles(['api', 'x', '-F', 'body=@-']).stdin, true);
  // A literal `-` that is not a stdin flag value never triggers a stdin read.
  assert.equal(shimRewriteFiles(['pr', 'comment', '1', '--body', '-']).stdin, false);
  const rewritten = shimRewriteFiles(['issue', 'comment', '1', '-Fcomment.md']).argv;
  assert.equal(pol(rewritten).allow, true);
});

test('PR writes are limited to the working repository (review round 3)', () => {
  const ctx = { cwdRepos: ['acme/lib'], cwdBranch: 'feat/x' };
  assert.equal(evaluateGhPolicy(['pr', 'create', '-R', 'acme/lib', '--head', 'feat/x', '-t', 't', '-b', 'b'], scope, ctx).allow, false);
  assert.equal(evaluateGhPolicy(['pr', 'edit', '12', '-R', 'acme/lib', '-t', 't'], scope, ctx).allow, false);
  assert.equal(evaluateGhPolicy(['pr', 'edit', 'feat/x', '-t', 't'], scope, ctx).allow, false);
  assert.equal(evaluateGhPolicy(['pr', 'create', '-R', 'acme/app', '--head', 'feat/x', '-t', 't', '-b', 'b'], scope, ctx).allow, true);
  assert.equal(evaluateGhPolicy(['pr', 'comment', '12', '-R', 'acme/lib', '-b', 'x'], scope, ctx).allow, true);
});

test('brokerExecEnv: same sanitized env for lookup + exec; git config neutralized', () => {
  const e = brokerExecEnv({ GH_HOST: 'ghe.corp', GH_REPO: 'x/y', GIT_DIR: '/w/.git', GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'core.fsmonitor', GIT_CONFIG_VALUE_0: 'evil', GIT_CONFIG_PARAMETERS: "'core.fsmonitor'='evil'", GH_TOKEN: 't' });
  assert.equal(e.GH_HOST, 'github.com'); assert.equal(e.GH_REPO, undefined); assert.equal(e.GIT_DIR, undefined); assert.equal(e.GIT_CONFIG_PARAMETERS, undefined);
  assert.equal(e.GH_TOKEN, 't');
  const cfg = Object.fromEntries([...Array(Number(e.GIT_CONFIG_COUNT)).keys()].map((i) => [e[`GIT_CONFIG_KEY_${i}`], e[`GIT_CONFIG_VALUE_${i}`]]));
  assert.equal(cfg['core.fsmonitor'], 'false'); assert.equal(cfg['core.hooksPath'], '/dev/null');
  assert.equal(e.GIT_CEILING_DIRECTORIES, '/');
});

test('broker runs gh outside the agent workspace and looks up PR heads with the exec env', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join(process.platform !== 'win32' ? '/tmp' : tmpdir(), 'gb3-'));
  const calls = [];
  const fakeSpawn = (bin, args, opts) => {
    calls.push({ args, opts });
    const c = new EventEmitter(); c.stdout = new EventEmitter(); c.stderr = new EventEmitter(); c.stdin = Object.assign(new EventEmitter(), { end() {} }); c.kill = () => {};
    setImmediate(() => {
      if (args[0] === 'pr' && args.includes('--json')) c.stdout.emit('data', JSON.stringify({ number: 12, headRefName: 'feat/x', headRepository: { name: 'app' }, headRepositoryOwner: { login: 'acme' }, isCrossRepository: false }));
      c.emit('close', 0);
    });
    return c;
  };
  const b = await startGhBroker({ socketPath: join(dir, 's.sock'), scope, env: { GH_HOST: 'ghe.corp', GH_TOKEN: 't' }, logger: { info() {}, warn() {} }, _spawn: fakeSpawn, _cwdContext: () => ({ cwd: '/agent/ws', cwdRepos: ['acme/app'], cwdBranch: 'feat/x' }) });
  try {
    await ghBrokerRequest(join(dir, 's.sock'), { argv: ['pr', 'edit', '12', '-t', 'x'], cwd: '/agent/ws' });
    assert.equal(calls.length, 2);
    for (const c of calls) { assert.equal(c.opts.cwd, BROKER_EXEC_CWD); assert.equal(c.opts.env.GH_HOST, 'github.com'); assert.notEqual(c.opts.cwd, '/agent/ws'); }
  } finally { await b.close(); rmSync(dir, { recursive: true, force: true }); }
});

test('review round 4: help canonicalized, search grouping refused, primary only from repository.url', () => {
  assert.deepEqual(evaluateGhPolicy(['--help', 'auth', 'token', '--help=false'], scope).argv, ['--help']);
  assert.deepEqual(evaluateGhPolicy(['help', 'auth', 'token'], scope).argv, ['--help']);
  assert.equal(evaluateGhPolicy(['search', 'issues', 'is:open)', 'OR', '(repo:other/private)', 'OR', '(is:closed', '--repo', 'acme/app'], scope).allow, false);
  assert.equal(evaluateGhPolicy(['search', 'issues', 'bug', '--repo', 'acme/app'], scope).allow, true);
  const s2 = buildGhScope({ primaryUrl: 'https://gitlab.com/x/y.git', repoUrls: ['acme/lib'], branches: ['feat/x'] });
  assert.equal(s2.primary, null);
  assert.equal(evaluateGhPolicy(['pr', 'create', '-R', 'acme/lib', '--title', 't', '--body', 'b', '--head', 'feat/x'], s2).allow, false);
});

test('review round 5: search --repo lists are checked per element and forwarded canonical', () => {
  const smuggle = evaluateGhPolicy(['search', 'issues', 'bug', '--repo', 'https://github.com/acme/app?x=ignored,other/private'], scope);
  assert.equal(smuggle.allow, false);
  assert.equal(evaluateGhPolicy(['search', 'issues', 'bug', '-R', 'acme/app,other/private'], scope).allow, false);
  const ok = evaluateGhPolicy(['search', 'prs', 'bug', '--repo=https://github.com/acme/app.git', '-R', 'acme/lib,acme/app'], scope);
  assert.equal(ok.allow, true);
  assert.deepEqual(ok.argv, ['search', 'prs', 'bug', '--repo', 'acme/app', '--repo', 'acme/lib']);
});

test('review round 5: audit argv redacts credential headers and token values before truncation', () => {
  const out = redactArgv(['api', 'repos/acme/app', '-H', 'Authorization: Bearer sekret-value-1', '--header=X-GitHub-Token: abc', '-HCookie: a=b', 'ghp_abcdefghijklmnopqrstuvwxyz0123', 'x secret-env-tok y'], ['secret-env-tok']);
  assert.doesNotMatch(out, /sekret-value-1|abc$|a=b|ghp_abcdef|secret-env-tok/);
  assert.match(out, /Authorization: \[REDACTED\]/);
  assert.match(out, /repos\/acme\/app/);
});

test('review round 5: a caller that disconnects during the PR-head lookup gets no credentialed pr edit', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join('/tmp', 'gb5-'));
  const calls = [];
  let release;
  const gate = new Promise((r) => { release = r; });
  const fakeSpawn = (bin, args) => {
    calls.push(args);
    const c = new EventEmitter(); c.stdout = new EventEmitter(); c.stderr = new EventEmitter(); c.stdin = Object.assign(new EventEmitter(), { end() {} }); c.kill = () => {};
    gate.then(() => setImmediate(() => {
      c.stdout.emit('data', JSON.stringify({ number: 12, headRefName: 'feat/x', headRepository: { name: 'app' }, headRepositoryOwner: { login: 'acme' }, isCrossRepository: false }));
      c.emit('close', 0);
    }));
    return c;
  };
  const sockPath = join(dir, 's.sock');
  const b = await startGhBroker({ socketPath: sockPath, scope, logger: { info() {}, warn() {} }, _spawn: fakeSpawn, _cwdContext: () => ({ cwd: '/agent/ws', cwdRepos: ['acme/app'], cwdBranch: 'feat/x' }) });
  try {

    const s = connect(sockPath);
    await new Promise((r) => s.on('connect', r));
    s.write(`${JSON.stringify({ argv: ['pr', 'edit', '12', '-t', 'x'], cwd: '/agent/ws' })}\n`);
    while (calls.length === 0) await new Promise((r) => setTimeout(r, 5));
    s.destroy();
    await new Promise((r) => setTimeout(r, 30));
    release();
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(calls.length, 1, 'only the head lookup ran');
  } finally { await b.close(); rmSync(dir, { recursive: true, force: true }); }
});

// ── review round 6 ──────────────────────────────────────────────────────────
import { cwdContext as _cwdCtx, redactText as _redactText } from './gh-broker.mjs';

test('review round 6: broker-added flags are inserted before a `--` terminator (search, -R, --head)', () => {
  const s = pol(['search', 'issues', '--repo', 'acme/app', '--', 'is:open']);
  assert.equal(s.allow, true);
  assert.deepEqual(s.argv, ['search', 'issues', '--repo', 'acme/app', '--', 'is:open']);
  const s2 = pol(['search', 'prs', '--', 'x', '--repo=acme/app']);
  // `--repo=` after `--` is query text, not a repo flag → no scope → denied.
  assert.equal(s2.allow, false);
  const v = pol(['issue', 'view', '--', '7']);
  assert.deepEqual(v.argv, ['issue', 'view', '-R', 'acme/app', '--', '7']);
  const e = pol(['pr', 'edit', '-t', 'T', '--', '12']);
  assert.equal(e.allow, true);
  assert.equal(e.argv[e.needsPrHeadCheck.selIndex], '12');
  assert.ok(e.argv.indexOf('-R') < e.argv.indexOf('--'));
  const c = pol(['pr', 'create', '-t', 'T', '-b', '--']);
  // `-b --`: the `--` is the body VALUE, not a terminator → flags are appended after it.
  assert.equal(c.allow, true);
  assert.deepEqual(c.argv.slice(-4), ['-R', 'acme/app', '--head', 'feat/x']);
  const c2 = pol(['pr', 'create', '-t', 'T', '-b', 'B', '--', 'extra']);
  if (c2.allow) assert.ok(c2.argv.indexOf('--head') < c2.argv.lastIndexOf('--') && c2.argv.indexOf('-R') < c2.argv.lastIndexOf('--'));
});

test('review round 6: denial reasons are redacted in both the audit log and the caller message', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join(process.platform !== 'win32' ? '/tmp' : tmpdir(), 'gb6-'));
  const warns = [];
  const tok = 'host-token-value-123';
  const b = await startGhBroker({ socketPath: join(dir, 's.sock'), scope, env: { GH_TOKEN: tok }, logger: { info() {}, warn: (l) => warns.push(l) }, _spawn: () => { throw new Error('no spawn'); }, _cwdContext: async () => ({ cwd: '/agent/ws', cwdRepos: ['acme/app'], cwdBranch: 'feat/x' }) });
  try {
    let errText = '';
    await ghBrokerRequest(join(dir, 's.sock'), { argv: ['issue', 'view', '1', '-R', `${tok}/ghp_abcdefghijklmnopqrstuvwxyz0123`], cwd: '/agent/ws' }, { onErr: (d) => { errText += Buffer.from(d).toString(); } }).catch(() => {});
    assert.match(errText, /refused — .*\[REDACTED\]/);
    const all = `${warns.join('\n')}\n${errText}`;
    assert.ok(!all.includes(tok), all);
    assert.ok(!all.includes('ghp_abcdefghijklmnopqrstuvwxyz0123'), all);
    assert.match(warns.join('\n'), /DENY .*\[REDACTED\]/);
  } finally { await b.close(); rmSync(dir, { recursive: true, force: true }); }
  assert.equal(_redactText(`x ${tok} y`, [tok]), 'x [REDACTED] y');
});

test('review round 6: cwdContext is async, reads all remotes in one call, fails closed on deadline', { skip: process.platform === 'win32' }, async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'ghc-')));
  try {
    execFileSync('git', ['init', '-q', '-b', 'feat/x', root]);
    execFileSync('git', ['-C', root, 'remote', 'add', 'up', 'https://github.com/acme/lib.git']);
    execFileSync('git', ['-C', root, 'remote', 'add', 'origin', 'git@github.com:acme/app.git']);
    execFileSync('git', ['-C', root, 'remote', 'add', 'evil', 'https://example.com/x/y.git']);
    const p = _cwdCtx(root, [root]);
    assert.ok(p instanceof Promise);
    const c = await p;
    assert.deepEqual([...c.cwdRepos].sort(), ['!foreign:evil', 'acme/app', 'acme/lib']);
    assert.equal(c.cwdRepos[0], 'acme/app');
    assert.equal(c.cwdBranch, 'feat/x');
    const timedOut = await _cwdCtx(root, [root], { deadlineMs: 0 });
    assert.deepEqual(timedOut.cwdRepos, []);
    assert.deepEqual(await _cwdCtx('/', [root]), { cwdRepos: [], cwdBranch: null, cwd: null });
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('review round 7: a disconnecting caller kills its gh child; job abort closes the broker', { skip: process.platform === 'win32' }, async () => {
  const { EventEmitter } = await import('node:events');
  const { PassThrough } = await import('node:stream');
  const dir = mkdtempSync(join('/tmp', 'gb7-'));
  const kills = [];
  const mk = () => { const c = new EventEmitter(); c.stdout = new PassThrough(); c.stderr = new PassThrough(); c.stdin = new PassThrough(); c.kill = (s) => { kills.push(s); setImmediate(() => c.emit('close', null, s)); }; return c; };
  const ac = new AbortController();
  const b = await startGhBroker({ socketPath: join(dir, 's.sock'), scope, signal: ac.signal, logger: { info() {}, warn() {} }, _spawn: () => mk(), _cwdContext: async () => ({ cwd: '/agent/ws', cwdRepos: ['acme/app'], cwdBranch: 'feat/x' }) });
  try {

    const s = connect(join(dir, 's.sock'));
    await new Promise((r) => s.once('connect', r));
    s.write(`${JSON.stringify({ argv: ['issue', 'view', '1', '-R', 'acme/app'], cwd: '/agent/ws' })}\n`);
    await new Promise((r) => setTimeout(r, 100));
    s.destroy();
    await new Promise((r) => setTimeout(r, 100));
    assert.deepEqual(kills, ['SIGKILL']);
    ac.abort();
    await new Promise((r) => setTimeout(r, 50));
    await assert.rejects(ghBrokerRequest(join(dir, 's.sock'), { argv: ['issue', 'view', '1', '-R', 'acme/app'], cwd: '/agent/ws' }));
  } finally { await b.close(); rmSync(dir, { recursive: true, force: true }); }
});

// ── review round 8 ──
import { brokerGhEnv, brokerSetupBlocked, parseArgs as _parseArgs } from './gh-broker.mjs';
test('review round 8: a value flag missing its operand is refused (it would swallow the broker --repo/-R)', () => {
  const scope = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] });
  const ctx = { cwdRepos: ['acme/app'] };
  for (const argv of [
    ['search', 'issues', '--repo', 'acme/app', '--label'],
    ['search', 'prs', '--repo', 'acme/app', '-L'],
    ['issue', 'list', '-R', 'acme/app', '--label'],
    ['pr', 'list', '--search'],
    ['pr', 'comment', '12', '-b'],
    ['api', 'repos/acme/app/pulls', '-H'],
  ]) {
    const d = evaluateGhPolicy(argv, scope, ctx);
    assert.equal(d.allow, false, `allowed: ${argv.join(' ')} → ${JSON.stringify(d.argv)}`);
    assert.match(d.reason, /needs an argument/);
  }
  assert.equal(_parseArgs(['--label'], ['--label']).missingOperand, '--label');
  assert.equal(_parseArgs(['--label', 'bug'], ['--label']).missingOperand, null);
});
test('review round 8: the clone token is only handed to the broker for a github.com primary', () => {
  const base = { PATH: '/bin', GH_TOKEN: 'worker' };
  const gh = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', repoUrls: ['acme/lib'] });
  const gl = buildGhScope({ primaryUrl: 'https://gitlab.com/acme/app.git', repoUrls: ['acme/lib'] });
  assert.equal(brokerGhEnv({ repoToken: 'clone', scope: gh, baseEnv: base }).GH_TOKEN, 'clone');
  assert.equal(brokerGhEnv({ repoToken: 'gitlab', scope: gl, baseEnv: base }).GH_TOKEN, 'worker');
  assert.equal(brokerGhEnv({ repoToken: null, scope: gh, baseEnv: base }).GH_TOKEN, 'worker');
});
test('review round 8: broker setup without a TMPDIR/result dir fails closed for GitHub-scoped jobs', () => {
  const gh = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git' });
  const none = buildGhScope({ primaryUrl: 'https://gitlab.com/acme/app.git' });
  assert.equal(brokerSetupBlocked({ scope: gh, jobTmpPath: null, resultDir: '/r' }), true);
  assert.equal(brokerSetupBlocked({ scope: gh, jobTmpPath: '/t', resultDir: null }), true);
  assert.equal(brokerSetupBlocked({ scope: gh, jobTmpPath: '/t', resultDir: '/r' }), false);
  assert.equal(brokerSetupBlocked({ scope: none, jobTmpPath: null, resultDir: null }), false);
  assert.equal(brokerSetupBlocked({ scope: null }), true);
});

test('inherited Object.prototype names are never allowlisted (command, subcommand, flag table)', () => {
  const scope = buildGhScope({ primaryUrl: 'https://github.com/o/r.git' });
  for (const argv of [['toString', 'name'], ['constructor', 'x'], ['__proto__', 'x'], ['hasOwnProperty', 'x'],
    ['issue', 'constructor'], ['issue', 'toString'], ['pr', '__proto__'], ['run', 'valueOf'], ['search', 'hasOwnProperty']]) {
    assert.equal(evaluateGhPolicy([...argv, '-R', 'o/r'], scope, {}).allow, false, argv.join(' '));
  }
});

test('lineReader decodes multi-byte UTF-8 split across chunks byte-exact', () => {
  const text = 'é—日🚀\nsecond ü\n';
  const bytes = Buffer.from(text, 'utf8');
  const r = lineReader(); const got = [];
  for (const b of bytes) got.push(...r(Buffer.from([b])));
  assert.deepEqual(got, ['é—日🚀', 'second ü']);
});

test('comment --delete-last/--edit-last/--create-if-none are refused (operator comments)', () => {
  for (const c of ['issue', 'pr']) for (const f of ['--delete-last', '--edit-last', '--create-if-none'])
    assert.equal(pol([c, 'comment', '1', f, '--yes', '-R', 'acme/app']).allow, false, `${c} ${f}`);
  assert.equal(pol(['issue', 'comment', '1', '-b', 'hi', '-R', 'acme/app']).allow, true);
});

test('search --comments/--project/--reactions take values (missing operand refused)', () => {
  for (const k of ['issues', 'prs']) for (const f of ['--comments', '--project', '--reactions']) {
    assert.equal(pol(['search', k, '--repo', 'acme/app', f]).allow, false, `${k} ${f}`);
    assert.equal(pol(['search', k, f, '--repo', 'acme/app']).allow, false, `${k} ${f} swallow`);
  }
});

// ── issue #441: agents resolve review threads on their own PR ───────────────
import { parseResolveReviewThread, verifyThreadPr } from './gh-broker.mjs';

const RESOLVE_PROMPT_FORM = 'query=mutation($id:ID!){resolveReviewThread(input:{threadId:$id}){thread{isResolved}}}';

test('issue #441: resolveReviewThread is brokered (the review-round prompt form and inline ids) with a thread check', () => {
  const d = pol(['api', 'graphql', '-f', RESOLVE_PROMPT_FORM, '-F', 'id=PRRT_kwDOAbc-1_x']);
  assert.equal(d.allow, true, d.reason);
  assert.equal(d.kind, 'write');
  assert.equal(d.repo, 'acme/app');
  assert.deepEqual(d.needsThreadCheck, { threadId: 'PRRT_kwDOAbc-1_x', branches: ['feat/x'] });
  const inline = pol(['api', 'graphql', '-f', 'query=mutation Resolve { resolveReviewThread(input: { threadId: "PRRT_abc" }) { thread { id isResolved } } }']);
  assert.equal(inline.allow, true, inline.reason);
  assert.equal(inline.needsThreadCheck.threadId, 'PRRT_abc');
});

test('issue #441: every other mutation shape is still refused', () => {
  const q = (s) => ['query=' + s];
  const bad = [
    // a second top-level mutation, inside or after the selection
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a"}) { thread { id } } deleteRepository { clientMutationId } }', []],
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a"}) { thread { id } } }  mutation B { x }', []],
    ['mutation { a: resolveReviewThread(input: {threadId: "PRRT_a"}) { thread { id } } }', []],
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a"}) { thread { ...F } } }', []],
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a"}) { thread @include(if: true) { id } } }', []],
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a"}) { } }', []],
    ['mutation { unresolveReviewThread(input: {threadId: "PRRT_a"}) { thread { id } } }', []],
    ['mutation { resolveReviewThread(input: {threadId: "PR_notathread"}) { thread { id } } }', []],
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a", extra: 1}) { thread { id } } }', []],
    // variables: undeclared, mismatched, extra, or not a thread id
    ['mutation { resolveReviewThread(input:{threadId:$id}){thread{id}} }', ['id=PRRT_a']],
    ['mutation($id:ID!){resolveReviewThread(input:{threadId:$other}){thread{id}}}', ['id=PRRT_a']],
    ['mutation($id:ID!){resolveReviewThread(input:{threadId:$id}){thread{id}}}', ['id=PRRT_a', 'x=1']],
    ['mutation($id:ID!){resolveReviewThread(input:{threadId:$id}){thread{id}}}', ['id=PRRT_a b']],
    ['mutation($id:ID!){resolveReviewThread(input:{threadId:$id}){thread{id}}}', []],
    ['mutation { resolveReviewThread(input: {threadId: "PRRT_a"}) { thread { id } } }', ['id=PRRT_a']],
  ];
  for (const [doc, extra] of bad) {
    const argv = ['api', 'graphql', '-f', ...q(doc), ...extra.flatMap((f) => ['-f', f])];
    const d = pol(argv);
    assert.equal(d.allow, false, `allowed: ${doc} ${extra.join(' ')}`);
    assert.match(d.reason, /supervisor owns/);
    assert.equal(parseResolveReviewThread(doc, [{ v: q(doc)[0] }, ...extra.map((v) => ({ v }))]), null, doc);
  }
  const noBranch = evaluateGhPolicy(['api', 'graphql', '-f', RESOLVE_PROMPT_FORM, '-F', 'id=PRRT_a'], buildGhScope({ primaryUrl: 'acme/app' }), ctx);
  assert.equal(noBranch.allow, false);
  assert.match(noBranch.reason, /no known working branch/);
});

test('issue #441: whitespace-heavy malformed mutations are rejected in linear time', () => {
  const ws = ' '.repeat(200000);
  const docs = [`mutation${ws}!`, `mutation A${ws}!`, `mutation${ws}(${ws}!`, `mutation($id:ID!)${ws}!`, `${ws}mutation${ws}{${ws}!`];
  for (const doc of docs) {
    const t = Date.now();
    assert.equal(parseResolveReviewThread(doc, [{ v: 'query=' + doc }]), null);
    assert.ok(Date.now() - t < 100, `slow parse (${Date.now() - t}ms)`);
  }
  // Below the size cap the regex itself must stay fast too.
  const small = ' '.repeat(4000);
  for (const doc of [`mutation${small}!`, `mutation A${small}(${small}!`]) {
    const t = Date.now();
    assert.equal(parseResolveReviewThread(doc, []), null);
    assert.ok(Date.now() - t < 50, `slow parse (${Date.now() - t}ms)`);
  }
});

test('issue #441: verifyThreadPr requires the job repository, head repository and branch', () => {
  const pr = { number: 7, headRefName: 'feat/x', isCrossRepository: false, headRepository: { name: 'app' }, headRepositoryOwner: { login: 'acme' }, repository: { nameWithOwner: 'Acme/App' } };
  assert.equal(verifyThreadPr(pr, 'acme/app', ['feat/x']), null);
  assert.match(verifyThreadPr(null, 'acme/app', ['feat/x']), /could not find/);
  assert.match(verifyThreadPr({ ...pr, repository: { nameWithOwner: 'acme/lib' } }, 'acme/app', ['feat/x']), /acme\/lib, not this job's repository/);
  assert.match(verifyThreadPr({ ...pr, headRefName: 'main' }, 'acme/app', ['feat/x']), /PR 7: head 'main'/);
  assert.match(verifyThreadPr({ ...pr, isCrossRepository: true }, 'acme/app', ['feat/x']), /head repository/);
});

test('issue #441: broker resolves a thread only after its PR checks out', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join('/tmp', 'gb441-'));
  let threadPr;
  const calls = [];
  const fakeSpawn = (bin, args, opts) => {
    calls.push({ args, opts });
    const c = new EventEmitter(); c.stdout = new EventEmitter(); c.stderr = new EventEmitter(); c.stdin = Object.assign(new EventEmitter(), { end() {} }); c.kill = () => {};
    setImmediate(() => {
      if (args.some((a) => a.startsWith('query=query('))) c.stdout.emit('data', JSON.stringify({ data: { node: threadPr === undefined ? null : { pullRequest: threadPr } } }));
      else c.stdout.emit('data', '{"data":{"resolveReviewThread":{"thread":{"isResolved":true}}}}');
      c.emit('close', 0);
    });
    return c;
  };
  const b = await startGhBroker({ socketPath: join(dir, 's.sock'), scope, env: { GH_TOKEN: 't' }, logger: { info() {}, warn() {} }, _spawn: fakeSpawn, _cwdContext: () => ({ cwd: '/agent/ws', cwdRepos: ['acme/app'], cwdBranch: 'feat/x' }) });
  const run = async () => {
    let out = ''; let err = '';
    const code = await ghBrokerRequest(join(dir, 's.sock'), { argv: ['api', 'graphql', '-f', RESOLVE_PROMPT_FORM, '-F', 'id=PRRT_t1'], cwd: '/agent/ws' }, { onOut: (d) => { out += d; }, onErr: (d) => { err += d; } });
    return { code, out, err };
  };
  try {
    threadPr = { number: 7, headRefName: 'feat/x', isCrossRepository: false, headRepository: { name: 'app' }, headRepositoryOwner: { login: 'acme' }, repository: { nameWithOwner: 'acme/app' } };
    const ok = await run();
    assert.equal(ok.code, 0, ok.err);
    assert.equal(calls.length, 2, 'thread lookup, then the mutation');
    assert.deepEqual(calls[0].args.slice(-2), ['-f', 'id=PRRT_t1']);
    assert.ok(calls[1].args.includes(RESOLVE_PROMPT_FORM));
    for (const c of calls) assert.equal(c.opts.cwd, BROKER_EXEC_CWD);

    calls.length = 0;
    threadPr = { ...threadPr, headRefName: 'someone-else' };
    const other = await run();
    assert.notEqual(other.code, 0);
    assert.match(other.err, /refused .*PR 7: head 'someone-else'/);
    assert.equal(calls.length, 1, 'only the lookup ran');

    calls.length = 0;
    threadPr = undefined;
    const missing = await run();
    assert.notEqual(missing.code, 0);
    assert.match(missing.err, /could not find the thread's pull request/);
    assert.equal(calls.length, 1);
  } finally { await b.close(); rmSync(dir, { recursive: true, force: true }); }
});

// ── issue #443: shim-side preparation ──────────────────────────────────────
import { shimPrepare, renderGoTemplate, applyShimFilter, withGhBrokerNote, cwdGitRepo } from './gh-broker.mjs';
test('#443 shimPrepare strips --jq/--template (not create/edit -t titles)', () => {
  const io = { cwdRepo: () => 'acme/app' };
  const a = shimPrepare(['api', 'repos/acme/app/pulls', '--jq', '.[].number'], io);
  assert.deepEqual(a.argv, ['api', 'repos/acme/app/pulls']);
  assert.deepEqual(a.filter, { kind: 'jq', expr: '.[].number' });
  const b = shimPrepare(['pr', 'view', '1', '--json', 'title', '-q', '.title', '-R', 'acme/app'], io);
  assert.deepEqual(b.argv, ['pr', 'view', '1', '--json', 'title', '-R', 'acme/app']);
  const c = shimPrepare(['pr', 'list', '--json', 'number', '--template', '{{.}}'], io);
  assert.equal(c.filter.kind, 'template');
  const d = shimPrepare(['pr', 'create', '-t', 'My title', '-b', 'x', '-R', 'acme/app'], io);
  assert.deepEqual(d.argv, ['pr', 'create', '-t', 'My title', '-b', 'x', '-R', 'acme/app']);
  assert.equal(d.filter, null);
  assert.ok(shimPrepare(['api', 'x', '-q', '.a', '--jq', '.b'], io).error);
});
test('#443 shimPrepare inlines api -F key=@file (not @-) and fails on unreadable files', () => {
  const io = { readFile: (p) => (p === '/w/b.md' ? 'BODY' : (() => { throw new Error('ENOENT'); })()) };
  assert.deepEqual(shimPrepare(['api', 'e', '-F', 'body=@/w/b.md', '-F', 'n=1'], io).argv, ['api', 'e', '-f', 'body=BODY', '-F', 'n=1']);
  assert.deepEqual(shimPrepare(['api', 'graphql', '--field=query=@/w/b.md'], io).argv, ['api', 'graphql', '-f', 'query=BODY']);
  const s = shimPrepare(['api', 'e', '-F', 'body=@-'], io);
  assert.deepEqual(s.argv, ['api', 'e', '-F', 'body=@-']); assert.equal(s.stdin, true);
  assert.match(shimPrepare(['api', 'e', '-F', 'body=@/nope'], io).error, /cannot read/);
});
test('#443 shimPrepare infers -R from the cwd remote only when no repo is given', () => {
  const io = { cwdRepo: () => 'acme/app', env: {} };
  assert.deepEqual(shimPrepare(['pr', 'create', '--title', 't', '--', 'x'], io).argv, ['pr', 'create', '-R', 'acme/app', '--title', 't', '--', 'x']);
  assert.deepEqual(shimPrepare(['issue', 'view', '1', '--repo=o/r'], io).argv, ['issue', 'view', '1', '--repo=o/r']);
  assert.deepEqual(shimPrepare(['issue', 'view', '1'], { ...io, env: { GH_REPO: 'o/r' } }).argv, ['issue', 'view', '1']);
  assert.deepEqual(shimPrepare(['issue', 'view', '1'], { cwdRepo: () => null }).argv, ['issue', 'view', '1']);
  assert.deepEqual(shimPrepare(['api', 'user'], io).argv, ['api', 'user']);
  assert.equal(shimPrepare(['auth', 'token'], io).local.code, 1);
});
test('#443 cwdGitRepo prefers origin and normalizes', () => {
  const run = (a) => (a.length === 1 ? 'upstream\norigin\n' : a[2] === 'origin' ? 'git@github.com:acme/app.git\n' : 'https://github.com/x/y\n');
  assert.equal(cwdGitRepo('/w', run), 'acme/app');
  assert.equal(cwdGitRepo('/w', () => { throw new Error('no'); }), null);
});
test('#443 renderGoTemplate subset + applyShimFilter', () => {
  assert.equal(renderGoTemplate('{{.a.b}}-{{if .c}}y{{else}}n{{end}}', { a: { b: 1 }, c: [] }), '1-n');
  assert.equal(renderGoTemplate('{{range .}}{{.n}} {{- "," -}} {{end}}', [{ n: 1 }, { n: 2 }]), '1,2,');
  assert.throws(() => renderGoTemplate('{{len .}}', []), /unsupported/);
  assert.equal(renderGoTemplate('{{"}}"}}', {}), '}}');
  assert.equal(renderGoTemplate('a{{"x}}\\"}}"}}b', {}), 'ax}}"}}b');
  assert.equal(renderGoTemplate('{{if .a}}{{"}}"}}{{end}}', { a: 1 }), '}}');
  assert.throws(() => renderGoTemplate('{{"}}', {}), /unsupported/);
  assert.equal(applyShimFilter(Buffer.from('[{"n":1}][{"n":2}]'), { kind: 'template', expr: '{{range .}}{{.n}}{{end}}' }).toString(), '12');
  assert.equal(applyShimFilter(Buffer.from('{"a":"x"}'), { kind: 'jq', expr: '.a' }).toString(), 'x\n');
  assert.throws(() => applyShimFilter(Buffer.from('nope'), { kind: 'template', expr: '{{.}}' }), /JSON/);
});
test('#443 the broker still denies the raw forms if they reach it', () => {
  const sc = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git', branches: ['feat/x'] });
  assert.equal(evaluateGhPolicy(['api', 'repos/acme/app/pulls', '--jq', '.[]'], sc, {}).allow, false);
  assert.equal(evaluateGhPolicy(['api', 'repos/acme/app/issues/1/comments', '-X', 'POST', '-F', 'body=@/etc/passwd'], sc, {}).allow, false);
  assert.match(evaluateGhPolicy(['pr', 'view', '1'], sc, { cwdRepos: [] }).reason, /cannot determine the repository/);
  assert.equal(evaluateGhPolicy(['auth', 'token'], sc, {}).allow, false);
});
test('#443 withGhBrokerNote appends the broker note once', () => {
  const e = withGhBrokerNote({ task: { prompt: 'P' } });
  assert.match(e.task.prompt, /^P\n\n## gh through the broker/);
  assert.equal(withGhBrokerNote(e), e);
  assert.equal(withGhBrokerNote(null), null);
});

test('#443 applyShimFilter splits paginated JSON docs string-aware', async () => {
  const { splitJsonDocs } = await import('./gh-broker.mjs');
  const text = '[{"body":"left][right"}]\n[{"body":"next"}]';
  assert.deepEqual(splitJsonDocs(text).map((d) => JSON.parse(d)), [[{ body: 'left][right' }], [{ body: 'next' }]]);
  assert.equal(String(applyShimFilter(Buffer.from(text), { kind: 'template', expr: '{{range .}}{{.body}}|{{end}}' })), 'left][right|next|');
  assert.equal(String(applyShimFilter(Buffer.from('{"a":"}{\\"x"}{"a":"y"}'), { kind: 'template', expr: '{{.a}};' })), '}{"x;y;');
  assert.throws(() => applyShimFilter(Buffer.from('[1] junk'), { kind: 'template', expr: '{{.}}' }), /needs JSON/);
  assert.throws(() => applyShimFilter(Buffer.from('[1'), { kind: 'template', expr: '{{.}}' }), /needs JSON/);
});

test('#443 renderGoTemplate supports {{else if}} chains and rejects other else forms', () => {
  const t = '{{if .open}}open{{else if .merged}}merged{{end}}';
  assert.equal(renderGoTemplate(t, { open: false, merged: false }), '');
  assert.equal(renderGoTemplate(t, { open: false, merged: true }), 'merged');
  assert.equal(renderGoTemplate(t, { open: true, merged: true }), 'open');
  const t3 = '{{if .a}}A{{else if .b}}B{{else}}C{{end}}!';
  assert.equal(renderGoTemplate(t3, {}), 'C!');
  assert.equal(renderGoTemplate(t3, { b: 1 }), 'B!');
  assert.throws(() => renderGoTemplate('{{if .a}}A{{else with .b}}B{{end}}', {}), /unsupported/);
  assert.throws(() => renderGoTemplate('{{range .a}}A{{else if .b}}B{{end}}', {}), /unsupported/);
  assert.throws(() => renderGoTemplate('{{if .a}}A', {}), /unterminated/);
});
