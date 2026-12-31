// Issue #801: the real `workAgent` against a fake engine, with a fake `statfs`: a worker below the
// floor never asks for work, says so on its activity marker, and resumes once space is back.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createServer } from 'node:http';
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const pluginUrl = new URL('./c8ctl-plugin.js', import.meta.url).href;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(fn, what, ms = 20_000) {
  for (const end = Date.now() + ms; Date.now() < end;) { if (fn()) return; await sleep(50); }
  assert.fail(what());
}

const HARNESS = '#!/bin/sh\ncat >/dev/null\nprintf \'{"status":"done"}\' > "$AGENT_RESULT_FILE"\n';

/** The real worker with one hired agent against a fake engine that hands out job 9001 `maxJobs` times. */
async function startWorker(t, { prepare, hire = {}, variables = () => ({}), workerEnv = () => ({}), maxJobs = 1, flags = {}, job = {}, jobType = 'senior', harness: script = HARNESS, agentInstances = [], completionStatus = 204 }) {
  const HOME = mkdtempSync(join(tmpdir(), 'c8ctl-disk-gate-'));
  let child = null; let exited = null;
  t.after(async () => {
    if (child) { child.kill('SIGKILL'); await exited; }
    server.closeAllConnections(); server.close();
    spawnSync('chmod', ['-R', 'u+rwx', HOME]); // the engine-guard copies are read-only
    rmSync(HOME, { recursive: true, force: true });
  });
  const activity = join(HOME, 'activity.json');
  const seen = { activations: 0, completed: 0, results: [], failures: [], reservedWhileRunning: 0, out: '' };
  let offered = 0;
  const server = createServer((req, res) => {
    let sent = '';
    req.on('data', (d) => { sent += d; });
    req.on('end', () => {
      if (req.url.endsWith('/jobs/activation')) {
        seen.activations += 1;
        if (JSON.parse(sent).type === jobType) offered += 1;
        const jobs = JSON.parse(sent).type !== jobType || offered > maxJobs ? [] : [{
          jobKey: '9001', type: jobType, processInstanceKey: '1', elementInstanceKey: '2', elementId: 'task', processDefinitionKey: '3',
          bpmnProcessId: 'p', processDefinitionVersion: 1, retries: 3, deadline: Date.now() + 600_000, worker: 'w', tenantId: '<default>',
          customHeaders: {}, variables: { prompt: 'hello', ...variables(HOME) }, ...job,
        }];
        setTimeout(() => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ jobs })); }, jobs.length ? 0 : 200);
        return;
      }
      if (req.url.endsWith('/jobs/9001/completion')) {
        seen.completed += 1;
        seen.results.push(JSON.parse(sent).variables);
        seen.reservedWhileRunning = readdirSync(join(HOME, 'disk-reservations')).filter((f) => f.endsWith('.json')).length;
      }
      if (req.url.endsWith('/jobs/9001/failure')) seen.failures.push(JSON.parse(sent));
      res.writeHead(req.url.endsWith('/completion') ? completionStatus : 204); res.end();
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));

  prepare(HOME);
  const harness = join(HOME, 'harness.sh');
  writeFileSync(harness, script, { mode: 0o755 });
  writeFileSync(join(HOME, 'config.json'), JSON.stringify({ hires: { faker: { name: 'faker', rank: 'senior', command: harness, model: '', capabilities: [], ...hire } } }));
  const driver = join(HOME, 'driver.mjs');
  writeFileSync(driver, `
    import fs from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';
    import { dirname } from 'node:path';
    // The free space of a directory is the number in its nearest free-gib file, going up.
    fs.statfsSync = (path) => {
      let dir = path;
      while (!fs.existsSync(dir + '/free-gib') && dir !== '/') dir = dirname(dir);
      const file = dir === '/' ? ${JSON.stringify(join(HOME, 'free-gib'))} : dir + '/free-gib';
      return { bsize: 1048576, blocks: 200 * 1024, bavail: Number(fs.readFileSync(file, 'utf8')) * 1024 };
    };
    syncBuiltinESMExports();
    const log = (...a) => console.log(...a);
    globalThis.c8ctl = {
      createClient: () => ({ searchAgentInstances: async () => ({ items: ${JSON.stringify(agentInstances)} }), searchAgentInstanceHistory: async () => { log('HISTORY-READ'); return { items: [] }; }, createAgentInstance: async () => { log('AGENT-INSTANCE-MINTED'); return { agentInstanceKey: '77' }; }, updateAgentInstance: async () => ({}), getConfig: () => ({ restAddress: 'http://127.0.0.1:${server.address().port}/v2' }), getAuthHeaders: async () => ({}) }),
      getLogger: () => ({ info: log, warn: log, error: log, debug() {}, output: log }),
    };
    const mod = await import(${JSON.stringify(pluginUrl)});
    await mod.workAgent({ positional: ['faker'] }, ${JSON.stringify(flags)});
  `);
  const env = { ...process.env, C8CTL_NANO_HOME: HOME, NANO_AGENTIC: 'off', NANO_SECRET_PREFLIGHT: 'off', NANO_DISK_RECHECK_MS: '100',
    NANO_SUPERVISOR_ACTIVITY_FILE: activity, NANO_SUPERVISOR_DAEMON_PID: String(process.pid), ...workerEnv(HOME) };
  delete env.NANO_MIN_FREE_MB;
  // An agent job's own engine addresses must not win over this test's fake engine.
  for (const k of ['NANO_REST_URL', 'NANO_BASE_URL', 'CAMUNDA_REST_ADDRESS', 'CAMUNDA_BASE_URL', 'ZEEBE_REST_ADDRESS', 'CAMUNDA_CLUSTER_URL']) {
    if (env[k]) env[k] = `http://127.0.0.1:${server.address().port}`;
  }
  child = spawn(process.execPath, [driver], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout.on('data', (d) => { seen.out += d; });
  child.stderr.on('data', (d) => { seen.out += d; });
  exited = new Promise((r) => child.on('exit', r));

  await until(() => /Polling for work/.test(seen.out), () => `worker never started:\n${seen.out}`);
  return { HOME, activity, seen };
}

test('a worker below the disk floor claims nothing and resumes on its own', { skip: process.platform === 'win32' }, async (t) => {
  const { HOME, activity, seen } = await startWorker(t, { prepare: (home) => writeFileSync(join(home, 'free-gib'), '12') });
  await sleep(1000);
  assert.equal(seen.activations, 0, seen.out);
  const { blocked } = JSON.parse(readFileSync(activity, 'utf8'));
  assert.equal(blocked.kind, 'disk');
  assert.match(blocked.reason, /12\.0 GiB free, floor 30\.0 GiB/);

  writeFileSync(join(HOME, 'free-gib'), '100');
  await until(() => seen.completed === 1, () => `job never completed:\n${seen.out}`);
  assert.equal(seen.reservedWhileRunning, 1);
  await until(() => readdirSync(join(HOME, 'disk-reservations')).every((f) => !f.endsWith('.json')), () => 'reservation not released');
  assert.equal(JSON.parse(readFileSync(activity, 'utf8')).blocked ?? null, null);
  assert.equal(seen.out.match(/paused for disk/g).length, 1, seen.out);
  assert.equal(seen.out.match(/disk space is back/g).length, 1, seen.out);
});

test("a container job is checked on the disk of the daemon its setup picks", { skip: process.platform === 'win32' }, async (t) => {
  const { HOME, seen } = await startWorker(t, {
    maxJobs: 1000,
    prepare(home) {
      writeFileSync(join(home, 'free-gib'), '100');
      for (const [name, free] of [['a', '49'], ['b', '5']]) { mkdirSync(join(home, name)); writeFileSync(join(home, name, 'free-gib'), free); }
      mkdirSync(join(home, 'bin'));
      // Two daemons: each socket has its data root beside it.
      writeFileSync(join(home, 'bin', 'docker'), `#!/bin/sh
root=$(dirname "\${DOCKER_HOST#unix://}")
case "$1" in
  version) echo 1 ;;
  info) echo "$root" ;;
  run) cat >/dev/null; echo "$root" >> "${home}/ran" ;;
esac
`, { mode: 0o755 });
    },
    hire: { sandbox: 'docker', image: 'img:1' },
    variables: (home) => ({ 'io.nanobpm.agentTask': { setup: { env: { DOCKER_HOST: `unix://${home}/b/docker.sock` } } } }),
    workerEnv: (home) => ({ PATH: `${home}/bin:${process.env.PATH}`, DOCKER_HOST: `unix://${home}/a/docker.sock` }),
  });
  await until(() => seen.failures.length > 0, () => `job never handed back:\n${seen.out}`);
  assert.equal(existsSync(join(HOME, 'ran')), false, seen.out);
  assert.equal(seen.failures[0].retries, 3);
  assert.match(seen.failures[0].errorMessage, /low disk on .*\/b: 5\.0 GiB free, floor 30\.0 GiB/);

  writeFileSync(join(HOME, 'b', 'free-gib'), '100');
  await until(() => existsSync(join(HOME, 'ran')), () => `job never ran:\n${seen.out}`);
  assert.equal(readFileSync(join(HOME, 'ran'), 'utf8').split('\n')[0], join(HOME, 'b'));
});

// Issue #805: a bundle can hold a secret an amend removed, so its expiry must not wait for a later
// job that supersedes commits. Lives here for `startWorker`.
test('the worker prunes expired superseded-commit bundles at startup and on its reap, whatever fails', { skip: process.platform === 'win32' }, async (t) => {
  const bundle = (home, n) => join(home, 'superseded-commits', n);
  const { HOME, seen } = await startWorker(t, {
    flags: { 'reap-interval': '200' },
    prepare(home) {
      writeFileSync(join(home, 'free-gib'), '100');
      mkdirSync(bundle(home, 'stuck.bundle'), { recursive: true }); // a directory: removing it as a file fails
      for (const n of ['old.bundle', 'new.bundle']) writeFileSync(bundle(home, n), '');
      for (const n of ['old.bundle', 'stuck.bundle']) utimesSync(bundle(home, n), 1, 1);
    },
  });
  assert.equal(existsSync(bundle(HOME, 'old.bundle')), false, seen.out); // gone before the first poll
  await until(() => seen.completed === 1, () => `job never completed:\n${seen.out}`);
  assert.match(seen.out, /bundle prune warning/);
  assert.deepEqual(seen.failures, []);
  assert.equal(existsSync(bundle(HOME, 'new.bundle')), true);

  utimesSync(bundle(HOME, 'new.bundle'), 1, 1); // it expires while the worker runs
  await until(() => !existsSync(bundle(HOME, 'new.bundle')), () => `the periodic reap kept it:\n${seen.out}`);
});

// Issue #835: the head branch of a merged PR is gone. Real git against a local remote, fake `gh`. Lives here for `startWorker`.
const prJson = (state, headRefName = 'feat/gone', owner = 'acme') => `echo '${JSON.stringify({ state, headRefName, headRepository: owner && { name: 'app' }, headRepositoryOwner: owner && { login: owner } })}'`;
const GH = {
  merged: prJson('MERGED'),
  open: prJson('OPEN'),
  closed: prJson('CLOSED'),
  'merged from another branch': prJson('MERGED', 'feat/other'),
  'merged from the same branch of a fork': prJson('MERGED', 'feat/gone', 'contrib'),
  'merged from a deleted fork': prJson('MERGED', 'feat/gone', null),
  unreadable: 'echo "HTTP 502" >&2; exit 1',
};
const PR_VARS = { prUrl: 'https://github.com/acme/app/pull/7', repo: 'acme/app', prNumber: 7 };

async function goneBranchJob(t, { task = 'fix-ci', gh, pr = PR_VARS, url = 'https://github.com/acme/app.git', ref = 'feat/gone', agentRuns = false, agentInstances = [], completionStatus, retries = 3, setup = () => {}, onClone = () => ':', env = () => ({}) }) {
  const git = (...args) => assert.equal(spawnSync('git', args).status, 0, args.join(' '));
  const run = await startWorker(t, {
    jobType: `senior:${task}`,
    agentInstances,
    completionStatus,
    hire: { capabilities: [task] },
    job: { retries, leaseToken: 'lease-1' }, // an external agent job: it gets an AgentInstance
    harness: '#!/bin/sh\ntouch "$(dirname "$0")/agent-ran"\ncat >/dev/null\n',
    prepare(home) {
      writeFileSync(join(home, 'free-gib'), '100');
      writeFileSync(join(home, 'gitconfig'), '');
      git('init', '-q', '-b', 'main', join(home, 'remote'));
      git('-C', join(home, 'remote'), '-c', 'user.name=t', '-c', 'user.email=t@example.com', 'commit', '-q', '--allow-empty', '-m', 'base');
      mkdirSync(join(home, 'bin'));
      // Real git, except that its https transport serves the local remote for every URL.
      const execPath = spawnSync('git', ['--exec-path'], { encoding: 'utf8' }).stdout.trim();
      mkdirSync(join(home, 'git-core'));
      for (const f of readdirSync(execPath)) if (f !== 'git-remote-https') symlinkSync(join(execPath, f), join(home, 'git-core', f));
      writeFileSync(join(home, 'git-core', 'git-remote-https'), `#!/bin/sh\n${onClone(home)}\nexec git remote-ext "$1" "git %s ${home}/remote"\n`, { mode: 0o755 });
      writeFileSync(join(home, 'bin', 'gh'), `#!/bin/sh\necho "$*" >> "${home}/gh-calls"\n${gh}\n`, { mode: 0o755 });
      setup(home);
    },
    variables: (home) => ({ ...pr, 'io.nanobpm.agentTask': { repository: { ...(url && { url }), ref } } }),
    workerEnv: (home) => ({ GIT_EXEC_PATH: join(home, 'git-core'), GIT_CONFIG_GLOBAL: join(home, 'gitconfig'), PATH: `${home}/bin:${process.env.PATH}`, GITHUB_TOKEN: 'test-token', LC_ALL: 'de_DE.UTF-8', ...env(home) }),
  });
  await until(() => run.seen.completed + run.seen.failures.length > 0, () => `job never settled:\n${run.seen.out}`);
  assert.equal(existsSync(join(run.HOME, 'agent-ran')), agentRuns, run.seen.out);
  // A job that ends in provisioning must not leave an instance INITIALIZING.
  assert.equal(/AGENT-INSTANCE-MINTED/.test(run.seen.out), agentRuns, run.seen.out);
  return { ...run, ghCalls: existsSync(join(run.HOME, 'gh-calls')) ? readFileSync(join(run.HOME, 'gh-calls'), 'utf8') : '' };
}

for (const task of ['fix-ci', 'rebase', 'pr-review']) {
  test(`#835: a ${task} job whose PR merged and lost its branch completes as a no-op`, { skip: process.platform === 'win32' }, async (t) => {
    const { seen, ghCalls } = await goneBranchJob(t, { task, gh: GH.merged });
    assert.deepEqual(seen.failures, [], seen.out);
    assert.equal(seen.results.length, 1);
    const { status, prGone, summary } = seen.results[0];
    assert.deepEqual({ status, prGone, summary }, { status: null, prGone: 'merged', summary: 'PR already merged: https://github.com/acme/app/pull/7' });
    assert.match(ghCalls, /^pr view 7 --repo acme\/app /m);
  });
}

test('#835: a fork PR job, cloned from the fork, completes as a no-op', { skip: process.platform === 'win32' }, async (t) => {
  const { seen } = await goneBranchJob(t, { gh: prJson('MERGED', 'feat/gone', 'Contrib'), url: 'https://github.com/contrib/app.git' });
  assert.deepEqual(seen.failures, [], seen.out);
  assert.equal(seen.results[0].prGone, 'merged');
});

test('#835: a job whose clone succeeds gets its AgentInstance', { skip: process.platform === 'win32' }, async (t) => {
  const { ghCalls } = await goneBranchJob(t, { gh: GH.merged, ref: 'main', agentRuns: true });
  assert.doesNotMatch(ghCalls, /headRepository/, 'the PR is not checked');
});

test('#835: the PR is read with the credential of the clone, not one resolved later', { skip: process.platform === 'win32' }, async (t) => {
  const { HOME, seen } = await goneBranchJob(t, {
    gh: `[ "$1" = auth ] && { echo operator-login; exit 0; }\necho "$GH_TOKEN" > "$(dirname "$0")/pr-credential"\n${GH.merged}`,
    setup(home) {
      writeFileSync(join(home, 'secrets.env'), 'GITHUB_TOKEN=clone-credential\n', { mode: 0o600 });
    },
    onClone: (home) => `rm -f "${home}/secrets.env"`, // the file goes away while the clone runs
    env: () => ({ GITHUB_TOKEN: '', GH_TOKEN: '' }),
  });
  assert.deepEqual(seen.failures, [], seen.out);
  assert.equal(existsSync(join(HOME, 'secrets.env')), false);
  assert.equal(readFileSync(join(HOME, 'bin', 'pr-credential'), 'utf8').trim(), 'clone-credential');
});

for (const [name, opts, message = /^workspace provisioning failed: git clone failed: [^]*Remote branch feat\/gone not found in upstream origin/] of [
  ...Object.keys(GH).filter((k) => k !== 'merged').map((k) => [`PR ${k}`, { gh: GH[k] }]),
  ['no PR on the job', { gh: GH.merged, pr: {} }],
  ['another job type', { gh: GH.merged, task: 'feature' }],
  ['another clone failure', { gh: GH.merged, url: 'file:///nonexistent/repo' }, /^workspace provisioning failed: git clone failed: /],
]) {
  test(`#835: the clone failure stands: ${name}`, { skip: process.platform === 'win32' }, async (t) => {
    const { seen } = await goneBranchJob(t, opts);
    assert.equal(seen.completed, 0, seen.out);
    assert.equal(seen.failures[0].retries, 2);
    assert.match(seen.failures[0].errorMessage, message);
  });
}

// Issue #250: the finished run's incident wins over retrying a setup that failed, and nothing is minted to learn of it.
for (const [name, opts] of [
  ['the clone fails', { task: 'feature', gh: GH.merged }],
  ['the repository url is missing', { task: 'feature', gh: GH.merged, url: '' }],
]) {
  test(`#835: a redelivered job whose agent already finished raises the incident when ${name}`, { skip: process.platform === 'win32' }, async (t) => {
    const { seen } = await goneBranchJob(t, { ...opts, agentInstances: [{ elementInstanceKeys: ['2'], agentInstanceKey: '55', status: 'IDLE' }] });
    assert.equal(seen.completed, 0, seen.out);
    assert.equal(seen.failures[0].retries, 0, seen.out);
    assert.match(seen.failures[0].errorMessage, /^agent already finished: AgentInstance 55 is IDLE/);
  });
}

test('#835: the merged-PR no-op comes before the finished-agent incident', { skip: process.platform === 'win32' }, async (t) => {
  const { seen } = await goneBranchJob(t, { gh: GH.merged, agentInstances: [{ elementInstanceKeys: ['2'], agentInstanceKey: '55', status: 'IDLE' }] });
  assert.deepEqual(seen.failures, [], seen.out);
  assert.equal(seen.results[0].prGone, 'merged');
});

test('#835: the no-op is logged as completed only once the broker accepted it', { skip: process.platform === 'win32' }, async (t) => {
  const accepted = await goneBranchJob(t, { gh: GH.merged });
  await until(() => /completed as a no-op/.test(accepted.seen.out), () => accepted.seen.out);
  const { seen } = await goneBranchJob(t, { gh: GH.merged, completionStatus: 409 }); // the lease was lost
  await until(() => /409/.test(seen.out), () => `the rejection never surfaced:\n${seen.out}`);
  assert.doesNotMatch(seen.out, /completed as a no-op/);
});

test('#835: a throttled no-op completion hands the job back with its last retry', { skip: process.platform === 'win32' }, async (t) => {
  const { seen } = await goneBranchJob(t, { gh: GH.merged, completionStatus: 429, retries: 1 });
  await until(() => seen.failures.length > 0, () => `the job was never handed back:\n${seen.out}`);
  assert.equal(seen.failures[0].retries, 1, seen.out);
  assert.doesNotMatch(seen.out, /completed as a no-op/);
});

test('#835: a clone failure reads the status of an unfinished earlier run, not its history', { skip: process.platform === 'win32' }, async (t) => {
  const { seen } = await goneBranchJob(t, { task: 'feature', gh: GH.merged, agentInstances: [{ elementInstanceKeys: ['2'], agentInstanceKey: '55', status: 'THINKING' }] });
  assert.equal(seen.failures[0].retries, 2, seen.out);
  assert.doesNotMatch(seen.out, /HISTORY-READ/);
});

test('#835: a clone.defaultRemoteName in the git config does not hide the missing branch', { skip: process.platform === 'win32' }, async (t) => {
  const { seen } = await goneBranchJob(t, { gh: GH.merged, setup: (home) => appendFileSync(join(home, 'gitconfig'), '[clone]\n\tdefaultRemoteName = upstream\n') });
  assert.deepEqual(seen.failures, [], seen.out);
  assert.equal(seen.results[0].prGone, 'merged');
});

// The missing branch says something only about the repository git contacted, which the operator's config can change.
const rewrite = (to) => `[url "${to}"]\n\tinsteadOf = https://x-access-token@github.com/acme/app.git\n`;
const MIRROR = 'https://mirror.example.com/acme/app.git';
for (const [name, to, opts = {}] of [
  ['another github.com repository', 'https://github.com/contrib/app.git'],
  ['a mirror', MIRROR],
  ['a mirror, from an includeIf on the clone path', MIRROR, { setup(home) {
    writeFileSync(join(home, 'rewrite'), rewrite(MIRROR));
    writeFileSync(join(home, 'gitconfig'), `[includeIf "gitdir:**/workspace/.git"]\n\tpath = ${home}/rewrite\n`);
  } }],
  ['a mirror, in a config that changes during the clone', MIRROR, { onClone: (home) => `: > "${home}/gitconfig"` }],
  // The https helper also serves a plain http URL, which nothing authenticates.
  ['plain http through the https helper', 'https::http://github.com/acme/app.git'],
  // SSH: its own config can send github.com anywhere, so git cannot tell which host answered.
  ['SSH', 'git@github.com:acme/app.git', { env: (home) => ({ GIT_SSH_VARIANT: 'ssh', GIT_SSH_COMMAND: `git upload-pack "${home}/remote" #` }) }],
]) {
  test(`#835: the clone failure stands when the git config rewrites the clone to ${name}`, { skip: process.platform === 'win32' }, async (t) => {
    const { seen, ghCalls } = await goneBranchJob(t, { gh: GH.merged, setup: (home) => writeFileSync(join(home, 'gitconfig'), rewrite(to)), ...opts });
    assert.equal(seen.completed, 0, seen.out);
    assert.equal(seen.failures[0].retries, 2);
    assert.match(seen.failures[0].errorMessage, /Remote branch feat\/gone not found/);
    if (!to.startsWith('https://github.com/')) assert.doesNotMatch(ghCalls, /headRepository/);
  });
}

test('#835: a credential that a rewrite puts in the clone URL is never in a file of the run dir', { skip: process.platform === 'win32' }, async (t) => {
  const { HOME, seen } = await goneBranchJob(t, {
    gh: GH.merged,
    setup: (home) => writeFileSync(join(home, 'gitconfig'), rewrite('https://user:rewrite-pw@github.com/acme/app.git')),
    // The transport starts after git traced its URL.
    onClone: (home) => `grep -rl rewrite-pw "${home}" --exclude=gitconfig --exclude-dir=git-core > "${home}/leaks"\nfind "${home}" -name 'clone-trace*' >> "${home}/leaks"`,
  });
  assert.deepEqual(seen.failures, [], seen.out);
  assert.equal(seen.results[0].prGone, 'merged');
  assert.equal(readFileSync(join(HOME, 'leaks'), 'utf8'), '');
  assert.doesNotMatch(seen.out, /rewrite-pw/);
});

test('#835: a missing branch leaves a repository named by an inherited GIT_DIR untouched', { skip: process.platform === 'win32' }, async (t) => {
  let before;
  const { HOME, seen } = await goneBranchJob(t, {
    gh: GH.merged,
    setup(home) {
      assert.equal(spawnSync('git', ['init', '-q', join(home, 'other')]).status, 0);
      before = readFileSync(join(home, 'other', '.git', 'config'), 'utf8');
    },
    env: (home) => ({ GIT_DIR: join(home, 'other', '.git') }),
  });
  assert.deepEqual(seen.failures, [], seen.out);
  assert.equal(readFileSync(join(HOME, 'other', '.git', 'config'), 'utf8'), before);
});
