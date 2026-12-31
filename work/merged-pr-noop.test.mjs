import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { jobPullRequest, mergedPrNoop, missingRemoteBranch, readPrState } from './merged-pr-noop.mjs';
import { provisionRepo } from './provision.mjs';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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
        _runGit: (args, { env }) => { assert.equal(env.LC_ALL, 'C'); return { stdout: '', ...clone }; } });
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
  assert.deepEqual(jobPullRequest({ prUrl: 'https://github.com/o/r/pull/7', repo: 'O/R', prNumber: 7 }), pr);
  for (const v of [undefined, {}, { repo: 'o/r' }, { prNumber: 7 }, { repo: 'o/r', prNumber: 0 }, { repo: '--x', prNumber: 7 },
    { prUrl: 'https://example.com/o/r/pull/7', repo: 'o/r', prNumber: 7 },
    { prUrl: 'https://github.com/o/r/pull/7', repo: 'o/r', prNumber: 8 }]) assert.equal(jobPullRequest(v), null, JSON.stringify(v));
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

test('the PR is not read for other failures or another provider', async () => {
  const readState = () => assert.fail('must not read the PR');
  const base = { err: { missingRemoteBranch: 'b' }, jobType: 'senior:rebase', variables: { repo: 'o/r', prNumber: 7 }, repoUrl: 'https://github.com/o/r.git', token: () => 't', readState };
  assert.equal(await mergedPrNoop({ ...base, err: new Error('git clone timed out') }), null);
  assert.equal(await mergedPrNoop({ ...base, provider: 'gitlab' }), null);
  assert.equal(await mergedPrNoop({ ...base, variables: {} }), null);
  assert.equal(await mergedPrNoop({ ...base, repoUrl: 'https://example.com/o/r.git' }), null);
});

test('an abort kills a gh that ignores SIGTERM', { skip: process.platform === 'win32' }, async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'c8ctl-noop-'));
  let child;
  t.after(() => { child?.kill('SIGKILL'); rmSync(dir, { recursive: true, force: true }); });
  const ready = join(dir, 'ready');
  const script = join(dir, 'gh.mjs');
  writeFileSync(script, `import { writeFileSync } from 'node:fs'; process.on('SIGTERM', () => {}); writeFileSync(${JSON.stringify(ready)}, ''); setInterval(() => {}, 1000);`);
  const ac = new AbortController();
  const read = readPrState({ repo: 'o/r', number: 7 }, { token: 'x', signal: ac.signal,
    spawnImpl: (_cmd, _args, opts) => { child = spawn(process.execPath, [script], opts); return child; } });
  const exited = new Promise((r) => child.once('exit', (_code, sig) => r(sig)));
  while (!existsSync(ready)) await new Promise((r) => setTimeout(r, 20));
  ac.abort();
  assert.match((await read).error, /abort/i);
  assert.equal(await Promise.race([exited, new Promise((r) => setTimeout(r, 5000, 'still running'))]), 'SIGKILL');
});
