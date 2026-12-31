// Local git servers for the partial-clone end-to-end test (issue #719): one bare repository served as
// https://github.com/acme/app.git and git@github.com:acme/app.git, without the network and with throwaway
// credentials only.
//
// The worker accepts nothing but github.com, so the names stay real and only the route is local, set up the way an
// operator would: the host's git config names an HTTP proxy (it ends every github.com:443 tunnel in a local TLS
// server) and a throwaway CA; `ssh` on PATH is a wrapper that connects to a local sshd.
import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer } from 'node:http';
import { createServer as createHttpsServer } from 'node:https';
import { createServer } from 'node:net';
import { userInfo } from 'node:os';
import { join } from 'node:path';

export const SSHD = ['/usr/sbin/sshd', '/usr/local/sbin/sshd', '/usr/bin/sshd'].find((p) => existsSync(p)) || null;

const sh = (v) => `'${String(v).replace(/'/g, `'\\''`)}'`;
const listen = (server) => new Promise((resolve, reject) => {
  server.on('error', reject);
  server.listen(0, '127.0.0.1', () => resolve(server.address().port));
});

/** Answer one smart-HTTP request with `git http-backend`. */
function httpBackend(req, res, { git, env }) {
  const url = new URL(req.url, 'https://github.com');
  const cgi = spawn(git, ['http-backend'], { stdio: ['pipe', 'pipe', 'ignore'], env: {
    ...env, GIT_HTTP_EXPORT_ALL: '1', REMOTE_USER: 'x', REQUEST_METHOD: req.method, PATH_INFO: url.pathname, QUERY_STRING: url.search.slice(1),
    CONTENT_TYPE: req.headers['content-type'] || '', HTTP_CONTENT_ENCODING: req.headers['content-encoding'] || '', GIT_PROTOCOL: req.headers['git-protocol'] || '',
  } });
  cgi.stdin.on('error', () => {});
  req.pipe(cgi.stdin);
  const chunks = [];
  cgi.stdout.on('data', (d) => chunks.push(d));
  cgi.on('close', () => {
    const out = Buffer.concat(chunks);
    const end = out.indexOf('\r\n\r\n');
    const headers = Object.fromEntries(out.subarray(0, Math.max(0, end)).toString().split('\r\n').filter(Boolean).map((l) => [l.slice(0, l.indexOf(':')), l.slice(l.indexOf(':') + 1).trim()]));
    const status = Number.parseInt(headers.Status || '200', 10);
    delete headers.Status;
    res.writeHead(end < 0 ? 500 : status, headers);
    res.end(end < 0 ? '' : out.subarray(end + 4));
  });
}

/**
 * Serve `<root>/srv/acme/app.git`. `isTokenValid(password)` decides every HTTPS request.
 * Returns the env a worker needs to reach the servers, and what they saw:
 *   requests   every HTTPS request `{ method, path, service, ok }` (`ok`: it carried the valid token)
 *   wants()    the object ids clients asked upload-pack for, over either transport
 *   sshLog()   the commands sshd was asked to run
 *   strays     proxy requests to the listener an agent may plant as a proxy
 */
export async function startGitServers({ root, git, gitDir, isTokenValid }) {
  const undo = [];
  const close = async () => { while (undo.length) await undo.pop()(); };
  try {
    const srv = join(root, 'srv');
    const bin = join(root, 'host-bin');
    const trace = join(root, 'packet-trace');
    const sshCommands = join(root, 'ssh-commands');
    mkdirSync(bin, { recursive: true });
    for (const f of [trace, sshCommands]) writeFileSync(f, '');
    // GIT_TRACE_PACKET of the server's upload-pack records every `want <oid>`.
    const serverEnv = { PATH: [gitDir, process.env.PATH].join(':'), HOME: srv, GIT_PROJECT_ROOT: srv, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TRACE_PACKET: trace };

    // HTTPS: a throwaway self-signed certificate for github.com, behind a CONNECT proxy.
    const key = join(root, 'tls.key'); const cert = join(root, 'tls.crt');
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-subj', '/CN=github.com', '-addext', 'subjectAltName=DNS:github.com', '-keyout', key, '-out', cert], { stdio: 'pipe' });
    const requests = [];
    const tls = createHttpsServer({ key: readFileSync(key), cert: readFileSync(cert) }, (req, res) => {
      const auth = String(req.headers.authorization || '');
      const password = auth.startsWith('Basic ') ? Buffer.from(auth.slice(6), 'base64').toString().split(':').slice(1).join(':') : null;
      const ok = password !== null && isTokenValid(password);
      const path = new URL(req.url, 'https://github.com').pathname;
      requests.push({ method: req.method, path, service: /git-(upload|receive)-pack/.exec(req.url)?.[0] ?? null, ok, credential: password !== null });
      if (!ok) { req.resume(); res.writeHead(401, { 'WWW-Authenticate': 'Basic realm="GitHub"' }); res.end(); return; }
      httpBackend(req, res, { git, env: serverEnv });
    });
    const sockets = new Set();
    const track = (s) => { sockets.add(s); s.on('error', () => {}); s.on('close', () => sockets.delete(s)); };
    const proxy = createHttpServer((req, res) => { res.writeHead(502); res.end(); });
    proxy.on('connection', track);
    proxy.on('connect', (req, socket, head) => {
      if (req.url !== 'github.com:443') { socket.end('HTTP/1.1 502 Not github.com\r\n\r\n'); return; }
      socket.write('HTTP/1.1 200 Connected\r\n\r\n');
      if (head.length) socket.unshift(head);
      tls.emit('connection', socket);
    });
    const proxyPort = await listen(proxy);
    undo.push(() => { for (const s of sockets) s.destroy(); proxy.close(); });

    // Where an agent-planted proxy points. A client using a proxy sends `CONNECT host` or an absolute URL. `GET /` is
    // something else: monitoring tools on a developer's machine probe every new local port.
    const strays = [];
    const stray = createServer((s) => { track(s); s.once('data', (d) => { const line = d.toString('latin1').split('\r\n', 1)[0]; if (!/^[A-Z]+ \//.test(line)) strays.push(line); s.destroy(); }); });
    const strayPort = await listen(stray);
    undo.push(() => { stray.close(); });

    // SSH: a real sshd run as this user. Its forced command serves only this repository.
    if (SSHD) {
      const hostKey = join(root, 'ssh_host_key'); const clientKey = join(root, 'ssh_client_key');
      for (const k of [hostKey, clientKey]) execFileSync('ssh-keygen', ['-q', '-t', 'ed25519', '-N', '', '-C', 'throwaway', '-f', k], { stdio: 'pipe' });
      const serve = join(root, 'ssh-serve.sh');
      writeFileSync(serve, `#!/bin/sh
printf '%s\\n' "$SSH_ORIGINAL_COMMAND" >> ${sh(sshCommands)}
${Object.entries(serverEnv).map(([k, v]) => `export ${k}=${sh(v)}`).join('\n')}
case "$SSH_ORIGINAL_COMMAND" in
  "git-upload-pack 'acme/app.git'") exec ${sh(git)} upload-pack ${sh(join(srv, 'acme/app.git'))} ;;
  "git-receive-pack 'acme/app.git'") exec ${sh(git)} receive-pack ${sh(join(srv, 'acme/app.git'))} ;;
esac
echo 'ERROR: Repository not found.' >&2
exit 1
`, { mode: 0o755 });
      const probe = createServer(); const sshPort = await listen(probe);
      await new Promise((r) => probe.close(r));
      const config = join(root, 'sshd_config');
      writeFileSync(config, `Port ${sshPort}
ListenAddress 127.0.0.1
HostKey ${hostKey}
AuthorizedKeysFile ${clientKey}.pub
ForceCommand ${serve}
AcceptEnv GIT_PROTOCOL
PasswordAuthentication no
KbdInteractiveAuthentication no
StrictModes no
UsePAM no
PidFile none
`);
      const sshd = spawn(SSHD, ['-D', '-e', '-f', config], { stdio: ['ignore', 'ignore', 'pipe'] });
      let log = '';
      const gone = new Promise((r) => { sshd.on('error', r); sshd.on('exit', r); });
      undo.push(async () => { sshd.kill('SIGTERM'); await gone; });
      await new Promise((resolve, reject) => {
        sshd.stderr.on('data', (d) => { log += d; if (/Server listening/.test(log)) resolve(); });
        gone.then(() => reject(new Error(`sshd did not start: ${log}`)));
      });
      const clientConfig = join(root, 'ssh_config');
      writeFileSync(clientConfig, `Host github.com
  HostName 127.0.0.1
  Port ${sshPort}
  IdentityFile ${clientKey}
  IdentitiesOnly yes
  IdentityAgent none
  BatchMode yes
  HostKeyAlias github.com
  UserKnownHostsFile ${root}/known_hosts
  StrictHostKeyChecking yes
`);
      writeFileSync(join(root, 'known_hosts'), `github.com ${readFileSync(`${hostKey}.pub`, 'utf8')}`);
      // `-l` wins over the `git@` of the URL: this sshd can only log in the user it runs as.
      const ssh = (process.env.PATH || '').split(':').map((d) => join(d, 'ssh')).find((p) => existsSync(p));
      writeFileSync(join(bin, 'ssh'), `#!/bin/sh\nexec ${sh(ssh)} -F ${sh(clientConfig)} -l ${sh(userInfo().username)} "$@"\n`, { mode: 0o755 });
    }

    return {
      bin, requests, strays, close,
      strayUrl: `http://127.0.0.1:${strayPort}`,
      hostGitConfig: `[http]\n\tproxy = http://127.0.0.1:${proxyPort}\n\tsslCAInfo = ${cert}\n`,
      wants: () => [...readFileSync(trace, 'utf8').matchAll(/upload-pack< want ([0-9a-f]{40})/g)].map((m) => m[1]),
      sshLog: () => readFileSync(sshCommands, 'utf8').split('\n').filter(Boolean),
    };
  } catch (e) { await close(); throw e; }
}
