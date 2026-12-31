import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { jobPullRequest, mergedPrNoop, missingRemoteBranch, readPrState, settleMergedPrNoop } from './merged-pr-noop.mjs';
import { provisionRepo } from './provision.mjs';
import { killAllProcessGroupsSync, liveProcessGroups } from './liveness.mjs';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const gone = (b) => ({ status: 128, stderr: `Cloning into 'w'...\nwarning: Could not find remote branch ${b} to clone.\nfatal: Remote branch ${b} not found in upstream origin\n` });

test('only the requested branch missing on the remote counts', () => {
  assert.equal(missingRemoteBranch(gone('feat/a'), 'feat/a'), 'feat/a');
  assert.equal(missingRemoteBranch(gone('feat/a-b'), 'feat/a'), null);
  assert.equal(missingRemoteBranch({ ...gone('feat/a'), timedOut: true }, 'feat/a'), null);
  assert.equal(missingRemoteBranch({ status: 128, stderr: 'fatal: Authentication failed' }, 'feat/a'), null);
  assert.equal(missingRemoteBranch(gone(''), ''), null);
});

test('provisionRepo marks the missing branch on its error, and a timeout or auth failure not', (t) => {
  const runDir = mkdtempSync(join(tmpdir(), 'c8ctl-noop-'));
  t.after(() => rmSync(runDir, { recursive: true, force: true }));
  const errOf = (clone) => {
    try {
      provisionRepo({ envelope: { repository: { url: 'https://github.com/acme/app.git', ref: 'feat/a' } }, token: 't', runDir, runId: 'r',
        _runGit: (args, { env }) => { if (args.includes('clone')) assert.equal(env.LC_ALL, 'C'); return { stdout: '', ...clone }; } });
    } catch (err) { return err; }
    return assert.fail('must throw');
  };
  assert.equal(errOf(gone('feat/a')).missingRemoteBranch, 'feat/a');
  assert.ok(!errOf({ status: 128, stderr: 'fatal: Authentication failed' }).missingRemoteBranch);
  const timeout = errOf({ status: 128, stderr: '', timedOut: true });
  assert.match(timeout.message, /^git clone timed out after/);
  assert.ok(!timeout.missingRemoteBranch);
});

test('the PR comes from prUrl, or repo and prNumber; a contradiction names none', () => {
  const pr = { repo: 'o/r', number: 7 };
  assert.deepEqual(jobPullRequest({ prUrl: 'https://github.com/o/r/pull/7' }), pr);
  assert.deepEqual(jobPullRequest({ repo: 'o/r', prNumber: '7' }), pr);
  assert.deepEqual(jobPullRequest({ prUrl: 'https://github.com/o/r/pull/7', prNumber: '7', repo: '' }), pr);
  assert.deepEqual(jobPullRequest({ prUrl: 'https://github.com/o/r/pull/7', repo: 'O/R', prNumber: 7 }), pr);
  for (const v of [undefined, {}, { repo: 'o/r' }, { prNumber: 7 }, { repo: 'o/r', prNumber: 0 }, { repo: '--x', prNumber: 7 },
    { prUrl: 'https://example.com/o/r/pull/7', repo: 'o/r', prNumber: 7 },
    { prUrl: 'https://github.com/o/r/pull/7', repo: 'o/r', prNumber: 8 },
    { prUrl: 'https://github.com/o/r/pull/7', prNumber: 8 }, { prUrl: 'https://github.com/o/r/pull/7', repo: 'o/other' },
    { prUrl: 'https://github.com/o/r/pull/7', repo: 'o/r', prNumber: 'x' }]) assert.equal(jobPullRequest(v), null, JSON.stringify(v));
});

test('an unreadable PR state is an error, with the token redacted', async () => {
  const spawnImpl = (code, out, err = '') => () => {
    const child = Object.assign(new EventEmitter(), { stdout: new EventEmitter(), stderr: new EventEmitter(), kill() {} });
    if (code !== undefined) setImmediate(() => { child.stdout.emit('data', out); child.stderr.emit('data', err); child.emit('close', code); });
    return child;
  };
  const read = (impl, opts = {}) => readPrState({ repo: 'o/r', number: 7 }, { token: 'sekret-token', spawnImpl: impl, ...opts });
  assert.deepEqual(await read(spawnImpl(0, '{"state":"MERGED","headRefName":"b","headRepository":{"name":"r"},"headRepositoryOwner":{"login":"o"}}')), { state: 'MERGED', headRefName: 'b', headRepo: 'o/r' });
  assert.equal((await read(spawnImpl(0, '{"state":"MERGED","headRefName":"b","headRepository":null,"headRepositoryOwner":null}'))).headRepo, null);
  assert.deepEqual(await read(spawnImpl(1, '', 'denied for sekret-token')).then((r) => [r.state, r.error.includes('sekret-token')]), [undefined, false]);
  assert.match((await read(spawnImpl(0, 'null'))).error, /unreadable/);
  assert.match((await read(spawnImpl(), { timeoutMs: 5 })).error, /timed out/);
  assert.match((await read(() => { throw new Error('ENOENT'); })).error, /ENOENT/);
  assert.match((await read(spawnImpl(0, '{"state":"MERGED"}'), { token: null })).error, /no GitHub token/);
});

test('a gh that got no file descriptors is an error, not a crash', async () => {
  // What spawn returns on EMFILE: no pid, no streams, and `error` on the next tick.
  const spawnImpl = () => {
    const child = Object.assign(new EventEmitter(), { kill() {} });
    process.nextTick(() => child.emit('error', new Error('spawn gh EMFILE')));
    return child;
  };
  assert.deepEqual(await readPrState({ repo: 'o/r', number: 7 }, { token: 'x', spawnImpl }), { error: 'gh not runnable: spawn gh EMFILE' });
});

test('a UTF-8 character split across output chunks survives', async () => {
  const bytesApart = (emitter, text) => { for (const b of Buffer.from(text)) emitter.emit('data', Buffer.from([b])); };
  const read = (code, out, err) => readPrState({ repo: 'o/r', number: 7 }, { token: 'x', spawnImpl: () => {
    const child = Object.assign(new EventEmitter(), { stdout: new EventEmitter(), stderr: new EventEmitter(), kill() {} });
    setImmediate(() => { bytesApart(child.stdout, out); bytesApart(child.stderr, err); child.emit('close', code); });
    return child;
  } });
  assert.equal((await read(0, '{"state":"MERGED","headRefName":"feat/é🚀"}', '')).headRefName, 'feat/é🚀');
  assert.equal((await read(1, '', 'nicht verfügbar')).error, 'nicht verfügbar');
});

const http = (status) => new Error(`complete 1: HTTP ${status} from http://localhost/v2`);
const sdk = (status) => new Error('complete 1: SDK completeJob failed', { cause: Object.assign(new Error('rejected'), { status }) });
for (const [name, err, expected] of /** @type {[string, any, string][]} */ ([
  ['429 (REST)', http(429), 'handed back'], ['429 (SDK)', sdk(429), 'handed back'],
  ['503 (REST)', http(503), 'left'], ['500 (SDK)', sdk(500), 'left'], ['408', http(408), 'left'],
  ['no answer', new Error('fetch failed'), 'left'], ['outcome unknown', Object.assign(sdk(429), { outcomeUnknown: true }), 'left'],
  ['409', http(409), 'thrown'], ['400 (SDK)', sdk(400), 'thrown'],
])) {
  test(`a no-op completion rejected with ${name} is ${expected}`, async () => {
    const fails = [];
    const settleJob = { complete: async () => { throw err; }, fail: async (o) => { fails.push(o); } };
    const run = settleMergedPrNoop({ settleJob, variables: { summary: 'PR already merged' }, retries: 1, logger: { warn() {}, error() {} }, label: 'job 1' });
    if (expected === 'thrown') await assert.rejects(run, (e) => e === err);
    else assert.equal(await run, false);
    assert.deepEqual(fails.map((f) => [f.retries, f.retryBackOff]), expected === 'handed back' ? [[1, 15_000]] : []);
  });
}

test('the PR is not read for other failures or another provider', async () => {
  const readState = () => assert.fail('must not read the PR');
  const base = { err: { missingRemoteBranch: 'b' }, jobType: 'senior:rebase', variables: { repo: 'o/r', prNumber: 7 }, repoUrl: 'https://github.com/o/r.git', token: () => 't', readState };
  assert.equal(await mergedPrNoop({ ...base, err: new Error('git clone timed out') }), null);
  assert.equal(await mergedPrNoop({ ...base, provider: 'gitlab' }), null);
  assert.equal(await mergedPrNoop({ ...base, variables: {} }), null);
  assert.equal(await mergedPrNoop({ ...base, repoUrl: 'https://example.com/o/r.git' }), null);
});

for (const [how, timeoutMs] of /** @type {[string, number][]} */ ([['abort', 60_000], ['timeout', 200]])) {
  test(`${how} kills a gh that ignores SIGTERM behind a wrapper that did not exec it`, { skip: process.platform === 'win32' }, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), 'c8ctl-noop-'));
    const pidFile = join(dir, 'pid');
    const ghPid = () => (existsSync(pidFile) ? Number(readFileSync(pidFile, 'utf8')) : 0);
    let child;
    t.after(() => {
      for (const pid of [child?.pid, ghPid()]) { try { if (pid) process.kill(pid, 'SIGKILL'); } catch { /* gone */ } }
      rmSync(dir, { recursive: true, force: true });
    });
    writeFileSync(join(dir, 'gh.mjs'), `import { writeFileSync } from 'node:fs'; process.on('SIGTERM', () => {}); writeFileSync(${JSON.stringify(pidFile)}, String(process.pid)); setInterval(() => {}, 1000);`);
    const ac = new AbortController();
    let closed;
    const read = readPrState({ repo: 'o/r', number: 7 }, { token: 'x', signal: ac.signal, timeoutMs,
      spawnImpl: (_cmd, _args, opts) => {
        child = spawn('/bin/sh', ['-c', '"$0" "$1"; exit $?', process.execPath, join(dir, 'gh.mjs')], opts);
        closed = new Promise((r) => child.once('close', () => r('closed'))); // only once nothing holds its pipes
        // Block until gh runs, so that timeoutMs (armed after this returns) cannot end during its startup.
        const deadline = Date.now() + 15_000;
        while (!ghPid()) {
          if (Date.now() > deadline) throw new Error('the gh fixture never became ready');
          Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 20);
        }
        return child;
      } });
    if (how === 'abort') ac.abort();
    assert.match((await read).error, how === 'abort' ? /aborted/ : /timed out/);
    assert.equal(await Promise.race([closed, new Promise((r) => setTimeout(r, 5000, 'gh still running').unref())]), 'closed');
  });
}

test('an already aborted read does not start gh', async () => {
  const spawnImpl = () => assert.fail('must not start gh');
  assert.match((await readPrState({ repo: 'o/r', number: 7 }, { token: 'x', signal: AbortSignal.abort(), spawnImpl })).error, /aborted/);
});

for (const stream of ['stdout', 'stderr']) {
  test(`a gh that floods ${stream} is killed and the PR stays unread`, { skip: process.platform === 'win32' }, async (t) => {
    let child;
    t.after(() => { try { process.kill(-child.pid, 'SIGKILL'); } catch { /* gone */ } });
    const spawnImpl = (_cmd, _args, opts) => {
      child = spawn(process.execPath, ['-e', `const b = Buffer.alloc(65536, 97); const w = () => { while (process.${stream}.write(b)); process.${stream}.once('drain', w); }; w();`], opts);
      return child;
    };
    const { error } = await readPrState({ repo: 'o/r', number: 7 }, { token: 'x', spawnImpl, timeoutMs: 20_000 });
    assert.match(error, /wrote more than \d+ bytes/);
    if (child.signalCode === null) await new Promise((r) => child.once('exit', r));
    assert.equal(child.signalCode, 'SIGKILL');
  });
}

test('the exit sweep of the worker kills a gh still running', { skip: process.platform === 'win32' }, async (t) => {
  let child;
  t.after(() => { try { process.kill(-child.pid, 'SIGKILL'); } catch { /* gone */ } });
  const spawnImpl = (_cmd, _args, opts) => { child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], opts); return child; };
  const read = readPrState({ repo: 'o/r', number: 7 }, { token: 'x', spawnImpl, timeoutMs: 20_000 });
  assert.ok(liveProcessGroups().includes(child.pid));
  killAllProcessGroupsSync();
  assert.ok((await read).error);
  assert.equal(child.signalCode, 'SIGKILL');
});
