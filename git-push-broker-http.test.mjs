// Issue #472: a REAL `git push` through the broker against a local smart-HTTP server that requires
// auth. git 2.56 strips the URL user from the URL it hands send-pack, so the old nonce-user askpass
// gate refused the receive-pack POST; the broker now answers through a credential helper scoped
// to the validated repo path. CI runs this on git 2.43 (Ubuntu 24.04) and a current git (2.5x).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, mkdirSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { createServer } from 'node:http';
import { spawn, execFileSync } from 'node:child_process';
import { brokerCredentialAllows, brokerCredentialScope, brokerCredentialConfig } from './gh-broker.mjs';

const TOKEN = 'tok-472-sekrit';
const git = (cwd, ...a) => execFileSync('git', a, { cwd, encoding: 'utf8', env: { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' } });

// Minimal CGI bridge to `git http-backend`; every request must carry Basic auth with TOKEN.
function startServer(root) {
  const seen = [];
  const server = createServer((req, res) => {
    const u = new URL(req.url, 'http://x');
    const auth = String(req.headers.authorization || '');
    const pass = auth.startsWith('Basic ') ? Buffer.from(auth.slice(6), 'base64').toString().split(':').slice(1).join(':') : null;
    seen.push({ method: req.method, path: u.pathname, pass });
    if (pass !== TOKEN) { res.writeHead(401, { 'WWW-Authenticate': 'Basic realm="t"' }); res.end(); return; }
    const cgi = spawn('git', ['http-backend'], { env: {
      PATH: process.env.PATH, GIT_PROJECT_ROOT: root, GIT_HTTP_EXPORT_ALL: '1', REMOTE_USER: 'x', GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null',
      REQUEST_METHOD: req.method, PATH_INFO: u.pathname, QUERY_STRING: u.search.slice(1),
      CONTENT_TYPE: req.headers['content-type'] || '', HTTP_CONTENT_ENCODING: req.headers['content-encoding'] || '', GIT_PROTOCOL: req.headers['git-protocol'] || '',
    } });
    req.pipe(cgi.stdin);
    let buf = Buffer.alloc(0); let headersDone = false;
    cgi.stdout.on('data', (d) => {
      if (headersDone) { res.write(d); return; }
      buf = Buffer.concat([buf, d]);
      const i = buf.indexOf('\r\n\r\n');
      if (i < 0) return;
      headersDone = true;
      let status = 200; const headers = {};
      for (const line of buf.slice(0, i).toString().split('\r\n')) {
        const c = line.indexOf(':'); const k = line.slice(0, c).trim(); const v = line.slice(c + 1).trim();
        if (/^status$/i.test(k)) status = parseInt(v, 10); else headers[k] = v;
      }
      res.writeHead(status, headers);
      res.write(buf.slice(i + 4));
    });
    cgi.on('close', () => res.end());
  });
  return new Promise((r) => server.listen(0, '127.0.0.1', () => r({ server, port: server.address().port, seen })));
}

function fixture() {
  const root = realpathSync(mkdtempSync('/tmp/ngh-'));
  const srv = join(root, 'srv');
  for (const r of ['acme/app.git', 'evil/app.git']) { mkdirSync(join(srv, r), { recursive: true }); execFileSync('git', ['init', '-q', '--bare', '-b', 'main', join(srv, r)]); }
  const ws = join(root, 'ws');
  mkdirSync(ws);
  git(ws, 'init', '-q', '-b', 'main');
  git(ws, 'config', 'user.email', 't@t'); git(ws, 'config', 'user.name', 't');
  writeFileSync(join(ws, 'a.txt'), 'a\n');
  git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'init');
  git(ws, 'checkout', '-q', '-b', 'feat/x');
  writeFileSync(join(ws, 'b.txt'), 'b'.repeat(5000) + '\n');
  git(ws, 'add', '.'); git(ws, 'commit', '-q', '-m', 'work');
  return { root, srv, ws };
}

test('brokerCredentialAllows answers only the exact validated protocol/host/path', () => {
  const s = brokerCredentialScope('https://nano-abc@github.com/acme/app.git');
  assert.deepEqual(s, { protocol: 'https', host: 'github.com', path: 'acme/app.git' });
  assert.equal(brokerCredentialAllows({ protocol: 'https', host: 'github.com', path: 'acme/app.git' }, s), true);
  assert.equal(brokerCredentialAllows({ protocol: 'https', host: 'GitHub.com', path: 'acme/app', username: 'nano-abc' }, s), true);
  for (const f of [{ protocol: 'https', host: 'github.com' }, { protocol: 'http', host: 'github.com', path: 'acme/app.git' }, { protocol: 'https', host: 'evil.com', path: 'acme/app.git' },
    { protocol: 'https', host: 'github.com', path: 'evil/app.git' }, { protocol: 'https', host: 'github.com', path: 'acme/app.git/../../evil/app' }, { protocol: 'https', host: 'github.com.evil.com', path: 'acme/app.git' }]) {
    assert.equal(brokerCredentialAllows(f, s), false, JSON.stringify(f));
  }
  assert.equal(brokerCredentialAllows({ protocol: 'https', host: 'github.com', path: '' }, { protocol: 'https', host: 'github.com', path: '' }), false);
  const pins = brokerCredentialConfig(s, '!h');
  assert.deepEqual(pins[0], ['credential.helper', '']);
  assert.ok(pins.some(([k, v]) => k === 'credential.useHttpPath' && v === 'true'));
  assert.deepEqual(pins[pins.length - 1], ['credential.https://github.com/acme/app.git.helper', '!h']);
});

test(`real brokered push over authenticated smart HTTP (git ${execFileSync('git', ['--version'], { encoding: 'utf8' }).trim()})`, { skip: process.platform === 'win32' }, async () => {
  const { brokeredAgentPush, runGitAsyncForPush } = await import('./c8ctl-plugin.js');
  const f = fixture();
  const { server, port, seen } = await startServer(f.srv);
  try {
    const plain = `http://127.0.0.1:${port}/acme/app.git`;
    git(f.ws, 'remote', 'add', 'origin', plain);
    // A repo-config helper the agent planted must never run (it would receive the token on `store`).
    const planted = join(f.root, 'planted');
    git(f.ws, 'config', 'credential.helper', `!f() { echo ran >> ${planted}; }; f`);
    git(f.ws, 'config', `credential.${plain}.helper`, `!f() { echo ran-scoped >> ${planted}; }; f`);
    git(f.ws, 'config', `credential.http://127.0.0.1:${port}.helper`, `!f() { echo ran-host >> ${planted}; }; f`);
    const env = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' };
    const push = (race) => brokeredAgentPush({ pushArgs: ['origin', 'HEAD:refs/heads/feat/x'], workspaceDir: f.ws, _remoteUrl: `http://nano-0123abcd@127.0.0.1:${port}/acme/app.git`, _hostCa: {}, gitEnv: env, token: TOKEN,
      _runner: (args, opts) => { if (race) git(f.ws, 'remote', 'set-url', 'origin', `http://127.0.0.1:${port}/evil/app.git`); return runGitAsyncForPush(args, opts); } });
    const ok = await push(false);
    assert.equal(ok.status, 0, ok.stderr);
    assert.equal(git(join(f.srv, 'acme/app.git'), 'rev-parse', 'refs/heads/feat/x').trim(), git(f.ws, 'rev-parse', 'HEAD').trim());
    assert.ok(seen.some((r) => r.method === 'POST' && /git-receive-pack$/.test(r.path) && r.pass === TOKEN), JSON.stringify(seen));
    assert.throws(() => execFileSync('cat', [planted], { stdio: 'pipe' }));
    // TOCTOU: a remote URL changed after validation to another repo on the same host gets no token.
    writeFileSync(join(f.ws, 'c.txt'), 'c\n'); git(f.ws, 'add', '.'); git(f.ws, 'commit', '-q', '-m', 'more');
    seen.length = 0;
    const bad = await push(true);
    assert.notEqual(bad.status, 0);
    assert.ok(seen.length > 0 && seen.every((r) => r.pass !== TOKEN), JSON.stringify(seen));
    assert.match(bad.stderr, /nano credential helper: refused|nano askpass: refused/);
    assert.throws(() => git(join(f.srv, 'evil/app.git'), 'rev-parse', '--verify', '-q', 'refs/heads/feat/x'));
  } finally { server.close(); rmSync(f.root, { recursive: true, force: true }); }
});
