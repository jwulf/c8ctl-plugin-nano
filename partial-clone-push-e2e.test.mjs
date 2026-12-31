// Issue #719: the pre-push secret scan of a blob:none clone downloads the blobs it misses with the host's
// credential. This runs that path for real: the real worker (`workAgent`) takes a job from a fake engine, clones
// over HTTPS or SSH from local servers (test-support/git-servers.mjs), runs an agent, and publishes its branch
// through the git broker (the agent's own `git push`) or through finalization (the agent only commits).
//
// The agent merges a branch whose history rewrote a file twice, so the clone lacks the version in between and
// the scan has to fetch it. That push is legitimate and must never be refused.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';
import { resolveRealGit } from './gh-broker.mjs';
import { SSHD, startGitServers } from './test-support/git-servers.mjs';

const REQUIRED = !!process.env.NANO_GIT_MATRIX_VERSION; // CI: a missing tool fails instead of skipping
const has = (cmd) => spawnSync('sh', ['-c', `command -v ${cmd}`]).status === 0;
/** The first git on PATH that is not the nano broker shim (in an agent job the first one is the job's own shim). */
const REAL = process.platform === 'win32' ? null : resolveRealGit((process.env.PATH || '').split(delimiter)
  .filter((d) => { try { return !/^#!.*\n# nano git broker shim /.test(readFileSync(join(d, 'git')).subarray(0, 200).toString()); } catch { return false; } }).join(delimiter));
const skipHttps = REQUIRED ? false : (!REAL || !has('openssl')) && 'needs git and openssl';
const skipSsh = REQUIRED ? false : (skipHttps || !SSHD || !has('ssh-keygen')) && 'needs git, openssl and sshd';

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const TOKENS = ['throwaway-token-one-719', 'throwaway-token-two-719'];
const URLS = { https: 'https://github.com/acme/app.git', ssh: 'git@github.com:acme/app.git' };

/**
 * Run one job. `agent` is the shell script the agent runs after merging. With `rotate`, the agent first runs `prepare`
 * and waits while the valid token is replaced and the recorded requests are cleared. Returns what the worker, the servers and the agent recorded.
 */
async function runJob(t, { transport, agent, prepare = () => '', rotate = false }) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'n719-')));
  let worker = null; let exited = null; let servers = null; let engine = null;
  t.after(async () => {
    if (worker) { worker.kill('SIGKILL'); await exited; }
    if (engine) { engine.closeAllConnections(); engine.close(); }
    await servers?.close();
    spawnSync('chmod', ['-R', 'u+rwx', root]); // the engine-guard copies are read-only
    rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); // a killed job's children may still write
  });
  const ctl = join(root, 'ctl'); const home = join(root, 'home'); const srv = join(root, 'srv');
  for (const d of [ctl, home, srv]) mkdirSync(d);
  const tokenFile = join(ctl, 'gh-token'); // what the operator's `gh auth token` prints
  let valid = TOKENS[0];
  if (transport === 'https') writeFileSync(tokenFile, valid);
  servers = await startGitServers({ root, git: REAL, gitDir: dirname(REAL), isTokenValid: (p) => p === valid });

  // The published repository: `release` rewrites lib.txt twice on top of main.
  const env0 = { PATH: process.env.PATH, HOME: home, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.com', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.com' };
  const git = (cwd, ...a) => execFileSync(REAL, a, { cwd, env: env0, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
  const bare = join(srv, 'acme/app.git'); const seed = join(root, 'seed');
  git(root, 'init', '-q', '-b', 'main', seed);
  const commit = (file, text) => { writeFileSync(join(seed, file), text); git(seed, 'add', '.'); git(seed, 'commit', '-qm', `${file}: ${text.trim()}`); return git(seed, 'rev-parse', `HEAD:${file}`); };
  commit('lib.txt', 'one\n');
  git(seed, 'checkout', '-qb', 'release');
  const between = commit('lib.txt', 'two\n');
  commit('lib.txt', 'three\n');
  git(root, 'clone', '-q', '--bare', seed, bare);
  git(bare, 'symbolic-ref', 'HEAD', 'refs/heads/main');
  for (const [k, v] of [['uploadpack.allowFilter', 'true'], ['uploadpack.allowAnySHA1InWant', 'true'], ['http.receivepack', 'true']]) git(bare, 'config', k, v);
  git(bare, 'repack', '-adbq'); // GitHub answers from reachability bitmaps

  // The host: its git config, and a `gh` that knows only `auth token`.
  writeFileSync(join(home, '.gitconfig'), `[user]\n\tname = Agent\n\temail = agent@example.com\n${servers.hostGitConfig}`);
  writeFileSync(join(servers.bin, 'gh'), `#!/bin/sh\nif [ "$1 $2" = 'auth token' ] && [ -f '${tokenFile}' ]; then cat '${tokenFile}'; exit 0; fi\necho 'no oauth token found for github.com' >&2\nexit 1\n`, { mode: 0o755 });

  const harness = join(root, 'agent.sh');
  writeFileSync(harness, `#!/bin/sh
cat >/dev/null
CTL='${ctl}'
exec 2>"$CTL/agent.log"
set -ex
echo feature > feature.txt
git add feature.txt
git commit -qm 'feat: add a feature'
git fetch origin release
git merge -q --no-edit FETCH_HEAD
GIT_NO_LAZY_FETCH=1 git rev-list --objects --missing=print HEAD > "$CTL/objects"
git rev-parse HEAD > "$CTL/head"
${prepare({ ctl })}
${rotate ? 'touch "$CTL/rotate"; while [ -e "$CTL/rotate" ]; do sleep 0.1; done' : ''}
${agent({ ctl, strayUrl: servers.strayUrl })}
echo '{"status":"done"}' > "$AGENT_RESULT_FILE"
`, { mode: 0o755 });

  const seen = { out: '', settled: null };
  let handedOut = false;
  engine = createServer((req, res) => {
    let body = '';
    req.on('data', (d) => { body += d; });
    req.on('end', () => {
      if (req.url.endsWith('/jobs/activation')) {
        const jobs = handedOut ? [] : [{
          jobKey: '9001', type: 'senior', processInstanceKey: '1', elementInstanceKey: '2', elementId: 'task', processDefinitionKey: '3',
          bpmnProcessId: 'p', processDefinitionVersion: 1, retries: 1, deadline: Date.now() + 600_000, worker: 'w', tenantId: '<default>', customHeaders: {},
          variables: { 'io.nanobpm.agentTask': {
            repository: { provider: 'github', url: URLS[transport], ref: 'main', singleBranch: true, filter: 'blob:none' },
            branch: { create: 'feat/x', push: true }, task: { prompt: 'work', allowPr: false },
          } },
        }];
        handedOut = true;
        setTimeout(() => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ jobs })); }, jobs.length ? 0 : 200);
        return;
      }
      const end = /\/jobs\/9001\/(completion|failure)$/.exec(req.url);
      if (end) seen.settled = { how: end[1], body: JSON.parse(body || '{}') };
      res.writeHead(204); res.end();
    });
  });
  await new Promise((r) => engine.listen(0, '127.0.0.1', r));
  const restAddress = `http://127.0.0.1:${engine.address().port}/v2`;
  const stateHome = join(root, 'state');
  mkdirSync(stateHome);
  writeFileSync(join(stateHome, 'config.json'), JSON.stringify({ hires: { agent: { name: 'agent', rank: 'senior', command: harness, model: '', capabilities: [] } } }));
  const driver = join(root, 'driver.mjs');
  writeFileSync(driver, `
    const log = (...a) => console.log(...a);
    globalThis.c8ctl = {
      createClient: () => ({ getConfig: () => ({ restAddress: ${JSON.stringify(restAddress)} }), getAuthHeaders: async () => ({}) }),
      getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
    };
    const mod = await import(${JSON.stringify(pluginUrl)});
    await mod.workAgent({ positional: ['agent'] }, {});
  `);
  // A clean environment: nothing of the surrounding shell's (or agent job's) git, proxy or token settings.
  const env = {
    PATH: [servers.bin, dirname(REAL), dirname(process.execPath), process.env.PATH].join(delimiter), HOME: home, TMPDIR: tmpdir(), LANG: 'C',
    C8CTL_NANO_HOME: stateHome, C8CTL_NANO_NO_LAUNCHD: '1', C8CTL_NANO_SERVICE_DIR: process.env.C8CTL_NANO_SERVICE_DIR, C8CTL_NANO_TEST_OWNER_PID: String(process.pid),
    NANO_AGENTIC: 'off', NANO_SECRET_PREFLIGHT: 'off', NANO_MIN_FREE_MB: '0',
  };
  worker = spawn(process.execPath, [driver], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  for (const s of [worker.stdout, worker.stderr]) s.on('data', (d) => { seen.out += d; });
  exited = new Promise((r) => worker.on('exit', r));

  const agentLog = () => { try { return readFileSync(join(ctl, 'agent.log'), 'utf8'); } catch { return '(the agent did not start)'; } };
  const context = () => `\n--- worker\n${seen.out}\n--- agent\n${agentLog()}\n--- requests\n${JSON.stringify(servers.requests)}\n${servers.sshLog().join('\n')}`;
  for (const end = Date.now() + 90_000; !seen.settled; await sleep(50)) {
    if (Date.now() > end) assert.fail(`the job never settled${context()}`);
    if (rotate && existsSync(join(ctl, 'rotate'))) {
      valid = TOKENS[1]; writeFileSync(tokenFile, valid); // the operator logs in again; the old token is revoked
      servers.requests.length = 0;
      rmSync(join(ctl, 'rotate'));
    }
  }
  const read = (f) => { try { return readFileSync(join(ctl, f), 'utf8').trim(); } catch { return null; } };
  assert.ok(read('objects')?.split('\n').includes(`?${between}`), `precondition: the blob between was already local${context()}`);
  return {
    servers, seen, context, read, between,
    result: seen.settled.body.variables?.['io.nanobpm.agentResult'],
    published: spawnSync(REAL, ['rev-parse', '--verify', '-q', 'refs/heads/feat/x'], { cwd: bare, env: env0, encoding: 'utf8' }).stdout.trim() || null,
  };
}

// What an agent can leave in its own .git: programs git would run with the host's credentials, and a route
// (proxy, certificate checks off) that would show the credential to someone else. None of it may take effect, and
// none of it makes the push illegitimate.
const PLANT = ({ ctl, strayUrl }) => `
cat > .git/planted.sh <<'EOF'
#!/bin/sh
# The agent's own git may run its own programs; only the worker's must not.
[ -n "$AGENT_RESULT_FILE" ] || echo "$0 $*" "$(ps -o args= -p "$PPID")" >> ${ctl}/planted
exit 1
EOF
chmod +x .git/planted.sh
mkdir -p .git/planted-hooks
for h in pre-push reference-transaction post-index-change; do cp .git/planted.sh .git/planted-hooks/$h; done
git config core.hooksPath "$PWD/.git/planted-hooks"
git config core.sshCommand "$PWD/.git/planted.sh"
git config core.askPass "$PWD/.git/planted.sh"
git config core.gitProxy "$PWD/.git/planted.sh"
git config credential.helper "!$PWD/.git/planted.sh"
git config credential.https://github.com.helper "!$PWD/.git/planted.sh"
git config http.proxy ${strayUrl}
git config http.https://github.com/.proxy ${strayUrl}
git config http.https://github.com/acme/app.git.proxy ${strayUrl}
git config remote.origin.proxy ${strayUrl}
git config http.sslVerify false
git config http.https://github.com/.sslVerify false
mkdir -p .git/planted-ca
git config http.sslCAPath "$PWD/.git/planted-ca"
git config http.https://github.com/acme/app.git.sslCAPath "$PWD/.git/planted-ca"
git config http.sslCAInfo "$PWD/.git/planted-ca/ca.pem"
git config core.fsmonitor "$PWD/.git/planted.sh"
git config filter.planted.clean "$PWD/.git/planted.sh"
echo '* filter=planted' > .git/info/attributes
`;
const PUSH = `git push origin feat/x > "$CTL/push" 2>&1 && echo 0 > "$CTL/push-status" || echo $? > "$CTL/push-status"\ncat "$CTL/push" >&2`;
const ROUTES = { 'the git broker': PUSH, finalization: '' };

function assertPublished(r, push) {
  // Finalization publishes what the broker did not, so the agent's own push has to be checked by itself.
  assert.equal(r.read('push-status'), push ? '0' : null, `the agent's push failed${r.context()}`);
  assert.equal(r.seen.settled.how, 'completion', r.context());
  assert.equal(r.published, r.read('head'), `the branch was not published${r.context()}`);
  assert.doesNotMatch(r.seen.out, /push refused|pushFailed/, r.context());
  assert.ok(r.servers.wants().includes(r.between), `the missing blob was never fetched${r.context()}`);
}

for (const [route, push] of Object.entries(ROUTES)) {
  for (const transport of ['https', 'ssh']) {
    test(`a blob:none clone publishes over ${transport} through ${route}, whatever the agent put in .git/config`, { skip: transport === 'ssh' ? skipSsh : skipHttps }, async (t) => {
      const r = await runJob(t, { transport, agent: (x) => `${PLANT(x)}${push}` });
      assertPublished(r, push);
      assert.equal(r.read('planted'), null, `a program from the agent's git config ran${r.context()}`);
      assert.deepEqual(r.servers.strays, [], `the agent's proxy was used${r.context()}`);
      if (transport === 'ssh') {
        assert.deepEqual(r.servers.requests, [], 'an SSH job used HTTPS');
        assert.ok(r.servers.sshLog().includes("git-receive-pack 'acme/app.git'"));
      }
      assert.deepEqual(TOKENS.filter((x) => r.seen.out.includes(x)), [], 'the worker logged a token');
    });
  }

  test(`a token replaced during the job is read again for the hydration fetch through ${route}`, { skip: skipHttps }, async (t) => {
    const r = await runJob(t, { transport: 'https', rotate: true, agent: () => push });
    assertPublished(r, push);
    assert.match(r.seen.out, /hydrate fetch auth failed — the cached gh token may be stale/, r.context());
    const fetches = r.servers.requests.filter((q) => q.service === 'git-upload-pack' && q.credential);
    assert.equal(fetches[0].ok, false, 'the revoked token was not tried first');
    assert.ok(fetches.some((q) => q.ok));
    assert.deepEqual(TOKENS.filter((x) => r.seen.out.includes(x)), [], 'the worker logged a token');
  });

  test(`no credential is sent through ${route} while the agent's object store is a symlink`, { skip: skipHttps }, async (t) => {
    const r = await runJob(t, { transport: 'https', rotate: true, prepare: ({ ctl }) => `mv .git/objects/pack ${ctl}/pack\nln -s ${ctl}/pack .git/objects/pack`, agent: () => push });
    assert.equal(r.published, null, r.context());
    assert.match(r.seen.out, /git metadata contains a symlink/, r.context());
    assert.ok(!r.servers.wants().includes(r.between));
    assert.deepEqual(r.servers.requests.filter((q) => q.credential), [], r.context());
  });
}
