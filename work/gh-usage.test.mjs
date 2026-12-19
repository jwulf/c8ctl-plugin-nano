// Issue #553: per-call GitHub usage of brokered agent gh calls.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, readFileSync, chmodSync, rmSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import {
  ghCommandClass, ghCommandPool, isRateLimitedText, createGhUsageReporter, ghUsageUrl, usageLogLine, parseRateLimit,
} from './gh-usage.mjs';
import { startGhBroker, ghBrokerRequest } from '../gh-broker.mjs';

const COMMAND_RE = /^[a-z][a-z-]*( [a-z][a-z-]*)?$/; // nwf validateAgentCall

test('command normalisation: classes only, no raw args leak', () => {
  const cases = [
    [['pr', 'view', '123', '--json', 'title'], 'pr view'],
    [['pr', 'checks', '7'], 'pr checks'],
    [['pr', 'create', '--title', 'secret title', '--body', ['ghp', 'x'.repeat(36)].join('_')], 'pr create'],
    [['issue', 'view', '553', '--comments'], 'issue view'],
    [['-R', 'o/r', 'issue', 'comment', '1', '--body-file', '-'], 'issue comment'],
    [['api', 'graphql', '-f', 'query=query { viewer { login } }'], 'api graphql'],
    [['api', 'repos/o/r/pulls/1', '--paginate'], 'api rest'],
    [['api', '-X', 'POST', '/graphql'], 'api graphql'],
    [['run', 'view', '42', '--log'], 'run view'],
    [['pr', '123'], 'pr'],
    [['pr', '-R', 'o/r', 'view', '123'], 'pr view'],
    [['pr', '--repo', 'o/r', 'checks', '7'], 'pr checks'],
    [['pr', '--repo=o/r', 'create', '--title', 't'], 'pr create'],
    [['pr', '-Ro/r', 'view'], 'pr view'],
    [['issue', '--hostname', 'example.com', '-R', 'o/r', 'list'], 'issue list'],
    [['pr', '--json', 'title'], 'pr'],
    [['--version'], 'version'],
    [[], 'other'],
    [['/etc/passwd'], 'other'],
    [['Pr', 'view'], 'other'],
    // Leaf commands: positionals are arguments, never part of the class.
    [['status', 'confidential'], 'status'],
    [['browse', 'secret-path'], 'browse'],
    [['completion', 'bash'], 'completion'],
    // discussion / event are groups: the verb is kept, its arguments are not.
    [['discussion', 'list', 'secret-word'], 'discussion list'],
    [['discussion', 'view', '12'], 'discussion view'],
    [['event', 'list'], 'event list'],
    [['-R', 'o/r', 'status', 'confidential-word'], 'status'],
    // Absolute endpoint URLs are classified by their pathname.
    [['api', 'https://api.github.com/graphql', '-f', 'query=x'], 'api graphql'],
    [['api', 'https://api.github.com/graphql?x=1'], 'api graphql'],
    [['api', 'https://api.github.com/repos/o/r'], 'api rest'],
    [['api', 'https://api.github.com/repos/o/graphql-tools'], 'api rest'],
  ];
  for (const [argv, want] of cases) {
    const got = ghCommandClass(argv);
    assert.equal(got, want, argv.join(' '));
    if (want !== 'other') assert.match(got, COMMAND_RE);
    for (const a of argv) if (a.length > 3 && !/^[a-z-]+$/.test(a)) assert.ok(!got.includes(a), `leaked ${a}`);
  }
});

test('pool guess', () => {
  assert.equal(ghCommandPool('pr view'), 'graphql');
  assert.equal(ghCommandPool('issue view'), 'graphql');
  assert.equal(ghCommandPool('api graphql'), 'graphql');
  assert.equal(ghCommandPool('api rest'), 'core');
  assert.equal(ghCommandPool('version'), 'none');
  // nwf's pool table: REST-backed porcelain and its GraphQL exceptions.
  for (const c of ['run view', 'workflow list', 'cache list', 'release view', 'gist view', 'secret list', 'variable list', 'ruleset view', 'ssh-key list', 'gpg-key list', 'attestation verify', 'codespace list', 'pr diff']) assert.equal(ghCommandPool(c), 'core', c);
  for (const c of ['release list', 'gist list', 'ruleset list', 'pr list', 'repo view', 'status']) assert.equal(ghCommandPool(c), 'graphql', c);
});

test('rate-limit detection from realistic stderr', () => {
  assert.ok(isRateLimitedText('GraphQL: API rate limit exceeded for user ID 1234. (viewer)'));
  assert.ok(isRateLimitedText('gh: API rate limit already exceeded for user ID 1. If you reach out to GitHub Support…'));
  assert.ok(isRateLimitedText('HTTP 403: You have exceeded a secondary rate limit. Please wait a few minutes (https://api.github.com/graphql)'));
  assert.ok(isRateLimitedText('{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded"}]}'));
  assert.ok(!isRateLimitedText('HTTP 404: Not Found (https://api.github.com/repos/o/r)'));
  assert.ok(!isRateLimitedText('', undefined));
});

test('url and log line', () => {
  assert.equal(ghUsageUrl('http://localhost:8080', {}), 'http://localhost:8080/app/api/agentic/github-usage');
  // A discovered tunnel hub keeps its routing prefix (and drops the WS `/agentic` suffix).
  assert.equal(ghUsageUrl('https://example.com:8080/console/app-view/Workforce', {}), 'https://example.com:8080/console/app-view/Workforce/app/api/agentic/github-usage');
  assert.equal(ghUsageUrl('ws://example.com/console/app-view/W/agentic/', {}), 'http://example.com/console/app-view/W/app/api/agentic/github-usage');
  assert.equal(ghUsageUrl('ftp://example.com', {}), null);
  // NANO_GH_USAGE=off wins over an explicit ingest URL and over the agentic base.
  assert.equal(ghUsageUrl('http://localhost:8080', { NANO_GH_USAGE: 'off' }), null);
  assert.equal(ghUsageUrl(null, { NANO_GH_USAGE: 'off', NANO_GH_USAGE_URL: 'https://example.com/i' }), null);
  assert.equal(ghUsageUrl('wss://example.com', {}), 'https://example.com/app/api/agentic/github-usage');
  assert.equal(ghUsageUrl('x', { NANO_GH_USAGE_URL: 'https://example.com/i' }), 'https://example.com/i');
  assert.equal(ghUsageUrl(null, {}), null);
  assert.match(usageLogLine({ jobType: 't', command: 'pr view', pool: 'graphql', exitCode: 0, rateLimited: false, durationMs: 5 }), /\[gh-usage\] t pr view pool=graphql exit=0 5ms/);
  assert.deepEqual(parseRateLimit('{"resources":{"graphql":{"used":3,"reset":9}}}'), { graphql: { used: 3, reset: 9 } });
  assert.equal(parseRateLimit('nope'), null);
});

function harness(opts = {}) {
  let t = 1_000_000;
  const timers = [];
  const posts = [];
  const lines = [];
  let fail = opts.fail ?? false;
  const r = createGhUsageReporter({
    url: 'http://localhost/app/api/agentic/github-usage', secret: 's3cret-value', worker: 'w1', host: 'h1',
    logger: { debug: (l) => lines.push(l) },
    fetchImpl: async (url, init) => { posts.push({ url, init, body: JSON.parse(init.body) }); if (fail) throw new Error('down'); return { ok: true, status: 200, json: async () => ({ accepted: 1, rejected: [] }) }; },
    now: () => t, setTimer: (fn, ms) => { const x = { fn, ms }; timers.push(x); return x; }, clearTimer: () => {},
    ...opts.reporter,
  });
  return { r, posts, lines, timers, advance: (ms) => { t += ms; }, setFail: (v) => { fail = v; } };
}
const tick = () => new Promise((res) => setImmediate(res));

test('records match the wire contract and log one debug line each', async () => {
  const h = harness({ reporter: { batchMax: 2 } });
  const end = h.r.begin({ jobType: 'senior:feature', jobKey: 42, repo: 'o/r' });
  h.advance(30);
  end({ argv: ['pr', 'view', '1'], exitCode: 1, stderr: 'GraphQL: API rate limit exceeded for user ID 1.' });
  h.r.begin({ jobType: 'senior:feature' })({ argv: ['api', 'repos/o/r'], exitCode: 0 });
  await tick();
  assert.equal(h.posts.length, 1);
  const [a, b] = h.posts[0].body.records;
  assert.deepEqual(a, { ts: new Date(1_000_000).toISOString(), host: 'h1', worker: 'w1', jobType: 'senior:feature', jobKey: '42', repo: 'o/r', command: 'pr view', pool: 'graphql', exitCode: 1, rateLimited: true, durationMs: 30 });
  assert.equal(b.pool, 'core');
  assert.equal(h.posts[0].init.headers['x-hook-secret'], 's3cret-value');
  assert.equal(h.lines.length, 2);
});

test('batching by time, backoff on failure, bounded buffer with drop count', async () => {
  const h = harness({ fail: true, reporter: { batchMax: 200, bufferMax: 3, flushMs: 1000 } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  assert.equal(h.posts.length, 0);
  assert.equal(h.timers.length, 1);
  assert.equal(h.timers[0].ms, 1000);
  h.timers.shift().fn(); await tick(); await tick();
  assert.equal(h.posts.length, 1);
  assert.equal(h.r.stats().buffered, 1); // requeued
  // flush while backing off does not post
  await h.r.flush();
  assert.equal(h.posts.length, 1);
  for (let i = 0; i < 5; i++) h.r.begin({ jobType: 'j' })({ argv: ['pr', 'list'], exitCode: 0 });
  assert.equal(h.r.stats().buffered, 3);
  assert.equal(h.r.stats().dropped, 3);
  h.setFail(false); h.advance(10_000);
  await h.r.flush();
  assert.equal(h.posts.length, 2);
  assert.equal(h.posts[1].body.records.length, 3);
  assert.equal(h.r.stats().buffered, 0);
});

test('backoff grows exponentially and is capped', async () => {
  const h = harness({ fail: true, reporter: { flushMs: 1000, backoffMaxMs: 4000 } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await h.r.flush(); // failure 1
  for (const w of [1000, 2000, 4000, 4000]) {
    const n = h.posts.length;
    h.advance(w - 1); await h.r.flush();
    assert.equal(h.posts.length, n, `no post before ${w}ms`);
    h.advance(1); await h.r.flush();
    assert.equal(h.posts.length, n + 1, `post after ${w}ms`);
  }
});

test('cost from an isolated rate_limit delta', async () => {
  const h = harness({ reporter: { costSampleEvery: 1, batchMax: 1 } });
  let used = 10;
  const sample = async () => JSON.stringify({ resources: { graphql: { used, reset: 5 }, core: { used: 0, reset: 5 } } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0, sample }); // baseline
  await tick(); await tick();
  used = 13;
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0, sample });
  await tick(); await tick();
  assert.equal(h.posts[0].body.records[0].cost, undefined);
  assert.equal(h.posts[1].body.records[0].cost, 3);
  // Overlapping calls are never costed.
  const e1 = h.r.begin({ jobType: 'j' }); const e2 = h.r.begin({ jobType: 'j' });
  used = 20;
  e1({ argv: ['pr', 'view'], exitCode: 0, sample }); e2({ argv: ['pr', 'view'], exitCode: 0, sample });
  await tick(); await tick();
  assert.ok(h.posts.slice(2).every((p) => p.body.records[0].cost === undefined));
});

test('broker: a failing usage hook / ingest never changes the call output or exit', { skip: process.platform === 'win32' }, async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'ghu-')));
  try {
    const fake = join(root, 'gh');
    writeFileSync(fake, '#!/bin/sh\necho "out:$1 $2"\necho "API rate limit exceeded for user ID 1" >&2\nexit 5\n');
    chmodSync(fake, 0o755);
    const scope = { repos: ['o/r'], primary: 'o/r', branches: [] };
    const run = async (usage) => {
      const sock = join(mkdtempSync(join('/tmp', 'gu-')), 's.sock');
      const b = await startGhBroker({ socketPath: sock, scope, roots: [root], defaultCwd: root, ghBin: fake, env: {}, logger: { info() {}, warn() {} }, usage });
      let out = ''; let err = '';
      const code = await ghBrokerRequest(sock, { argv: ['pr', 'view', '-R', 'o/r', '1'], cwd: root, env: {} }, { onOut: (d) => { out += d; }, onErr: (d) => { err += d; } });
      await b.close();
      return { code, out, err };
    };
    const base = await run(null);
    const recs = [];
    // One-record batches and no cost sampling, so the single call's POST happens (and fails) now.
    const h = harness({ fail: true, reporter: { batchMax: 1, costSampleEvery: 0 } });
    const withReporter = await run((m) => { const e = h.r.begin({ ...m, jobType: 'j' }); return (r) => { recs.push(r); e(r); }; });
    const throwingBegin = await run(() => { throw new Error('boom'); });
    const throwingEnd = await run(() => () => { throw new Error('boom'); });
    for (const r of [withReporter, throwingBegin, throwingEnd]) assert.deepEqual(r, base);
    assert.equal(recs.length, 1);
    assert.equal(recs[0].exitCode, 5);
    assert.ok(isRateLimitedText(recs[0].stderr));
    for (let k = 0; k < 5 && h.posts.length === 0; k++) await tick();
    assert.equal(h.posts.length, 1, 'the ingest POST was attempted (and failed)');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a call begun while a cost sample is pending stays counted (not charged to the next call)', async () => {
  const h = harness({ reporter: { costSampleEvery: 1, batchMax: 1 } });
  let used = 10;
  let release;
  const sample = async () => JSON.stringify({ resources: { graphql: { used, reset: 5 } } });
  const slow = () => new Promise((r) => { release = () => r(JSON.stringify({ resources: { graphql: { used, reset: 5 } } })); });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0, sample }); // baseline
  await tick(); await tick();
  used = 12;
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0, sample: slow }); // measured, sample pending
  const late = h.r.begin({ jobType: 'j' }); // starts during the pending sample
  used = 15; release(); await tick(); await tick();
  late({ argv: ['pr', 'view'], exitCode: 0, sample });
  await tick(); await tick();
  const costs = h.posts.map((p) => p.body.records[0].cost);
  assert.equal(costs[1], undefined, 'the sample overlapped another call: not costed');
  assert.equal(costs[2], undefined, 'the late call must not be charged for two calls');
});

test('setUrl ships to the discovered target; stop finalizes pending samples without waiting', async () => {
  const h = harness({ reporter: { url: null, costSampleEvery: 1 } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  h.r.setUrl('http://localhost/x/app/api/agentic/github-usage');
  assert.equal(h.r.url, 'http://localhost/x/app/api/agentic/github-usage');
  let release;
  const slow = () => new Promise((r) => { release = r; });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0, sample: slow });
  await h.r.stop(); // never waits for the hung sample
  assert.equal(h.posts.length, 1);
  assert.equal(h.posts[0].url, 'http://localhost/x/app/api/agentic/github-usage');
  assert.equal(h.posts[0].body.records.length, 1, 'the pending-sample record ships (the pre-URL one was never pushed)');
  assert.equal(h.posts[0].body.records[0].cost, undefined);
  release('{}'); await tick(); await tick();
  assert.equal(h.posts.length, 1, 'a late sample completion does not enqueue the record again');
  assert.equal(h.r.stats().dropped, 0);
});

test('the POST never follows redirects (credential headers stay on the validated origin)', async () => {
  const h = harness({ reporter: { batchMax: 1 } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await tick(); await tick();
  assert.equal(h.posts[0].init.redirect, 'manual');
});

test('engine auth headers come from the gated resolver, keep x-hook-secret, fail open', async () => {
  const seen = [];
  const h = harness({ reporter: { batchMax: 1, authHeaders: async (u) => { seen.push(u); return { Authorization: 'Basic abc', 'x-hook-secret': 'spoof' }; } } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await tick(); await tick();
  assert.equal(h.posts.length, 1);
  assert.equal(h.posts[0].init.headers.Authorization, 'Basic abc');
  assert.equal(h.posts[0].init.headers['x-hook-secret'], 's3cret-value');
  assert.deepEqual(seen, ['http://localhost/app/api/agentic/github-usage']);
  const g = harness({ reporter: { batchMax: 1, authHeaders: async () => undefined } });
  g.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await tick(); await tick();
  assert.equal(g.posts[0].init.headers.Authorization, undefined, 'gate refused: no engine credential');
  const f = harness({ reporter: { batchMax: 1, authHeaders: async () => { throw new Error('x'); } } });
  f.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await tick(); await tick();
  assert.equal(f.posts.length, 1, 'a throwing resolver still ships');
});

test('stop drains every buffered batch, and stops on a failed POST', async () => {
  const h = harness({ reporter: { batchMax: 2, bufferMax: 100, flushMs: 1000 } });
  let hold;
  const gate = new Promise((r) => { hold = r; });
  const origPosts = h.posts;
  // Make the first POST pending while the backlog grows past several batches.
  let first = true;
  const r = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: {}, batchMax: 2, bufferMax: 100,
    fetchImpl: async (url, init) => { if (first) { first = false; await gate; } origPosts.push(JSON.parse(init.body)); return { ok: true, status: 200, json: async () => ({}) }; },
    setTimer: () => ({}), clearTimer: () => {},
  });
  for (let k = 0; k < 7; k++) r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  const stopping = r.stop();
  hold();
  await stopping;
  assert.equal(origPosts.reduce((n, b) => n + b.records.length, 0), 7);
  assert.equal(r.stats().buffered, 0);
  const posts = [];
  const bad = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: {}, batchMax: 2, flushMs: 1e9,
    fetchImpl: async () => { posts.push(1); throw new Error('down'); }, setTimer: () => ({}), clearTimer: () => {},
  });
  bad.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await bad.stop();
  assert.equal(posts.length, 1, 'a failed POST ends the drain');
  assert.equal(bad.stats().buffered, 0, 'what a failed drain leaves is dropped and logged');
  assert.equal(bad.stats().dropped, 1);
});

test('shutdown completes within the deadline when the credential lookup hangs', async () => {
  const warns = []; const posts = []; let authSignal;
  const r = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: { warn: (m) => warns.push(m) }, batchMax: 1000,
    authTimeoutMs: 60_000,
    authHeaders: (_u, { signal }) => { authSignal = signal; return new Promise(() => {}); },
    fetchImpl: async () => { posts.push(1); return { ok: true, status: 200, json: async () => ({}) }; },
    setTimer: () => ({}), clearTimer: () => {},
  });
  r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  const t0 = Date.now();
  await r.stop({ deadlineMs: 100 });
  assert.ok(Date.now() - t0 < 1000, 'stop settled near the deadline');
  assert.equal(authSignal.aborted, true, 'the lookup was cancelled through its AbortSignal');
  // Aborted auth fails open; the POST may or may not have run, but nothing is left buffered.
  assert.equal(r.stats().buffered, 0);
  if (!posts.length) assert.match(warns.join('\n'), /dropped 1 usage record/);
});

test('a hung credential lookup times out and later batches still ship', async () => {
  const posts = [];
  const r = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: {}, batchMax: 1, authTimeoutMs: 20,
    authHeaders: () => new Promise(() => {}),
    fetchImpl: async (_u, init) => { posts.push(init.headers); return { ok: true, status: 200, json: async () => ({}) }; },
    setTimer: () => ({}), clearTimer: () => {},
  });
  r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await r.flush();
  r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await r.flush();
  assert.equal(posts.length, 2);
  assert.equal(posts[0].Authorization, undefined, 'timed-out lookup fails open without auth');
});

test('shutdown completes within the deadline when the usage endpoint hangs', async () => {
  const warns = []; let postSignal;
  const r = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: { warn: (m) => warns.push(m) }, batchMax: 1000,
    fetchImpl: (_u, init) => { postSignal = init.signal; return new Promise((_, rej) => init.signal.addEventListener('abort', () => rej(new Error('aborted')))); },
    setTimer: () => ({}), clearTimer: () => {},
  });
  for (let k = 0; k < 3; k++) r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  const t0 = Date.now();
  await r.stop({ deadlineMs: 100 });
  assert.ok(Date.now() - t0 < 1000, 'stop settled near the deadline');
  assert.equal(postSignal.aborted, true, 'the POST was cancelled through its AbortSignal');
  assert.equal(r.stats().buffered, 0);
  assert.equal(r.stats().dropped, 3);
  assert.match(warns.join('\n'), /shutdown deadline \(100ms\) passed: dropped 3 usage record/);
});

test('a setUrl during the auth await never sends one origin\'s headers to another', async () => {
  let release; const asked = [];
  const h = harness({ reporter: { batchMax: 1, url: 'http://localhost/a/app/api/agentic/github-usage',
    authHeaders: (u) => { asked.push(u); return new Promise((r) => { release = () => r({ Authorization: 'Basic eA==' }); }); } } });
  h.r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await tick();
  h.r.setUrl('http://example.com/b/app/api/agentic/github-usage');
  release();
  await tick(); await tick(); await tick();
  assert.equal(h.posts.length, 1);
  assert.equal(h.posts[0].url, asked[0], 'the POST goes where the headers were resolved for');
});

test('a cost baseline is never reused across jobs (different credentials)', async () => {
  const h = harness({ reporter: { costSampleEvery: 1, batchMax: 1 } });
  let used = 10;
  const sample = async () => JSON.stringify({ resources: { graphql: { used, reset: 5 } } });
  h.r.begin({ jobType: 'j', jobKey: 1 })({ argv: ['pr', 'view'], exitCode: 0, sample });
  await tick(); await tick();
  used = 13;
  h.r.begin({ jobType: 'j', jobKey: 2 })({ argv: ['pr', 'view'], exitCode: 0, sample });
  await tick(); await tick();
  assert.equal(h.posts[1].body.records[0].cost, undefined, 'job 2 not measured against job 1\'s baseline');
  used = 15;
  h.r.begin({ jobType: 'j', jobKey: 2 })({ argv: ['pr', 'view'], exitCode: 0, sample });
  await tick(); await tick();
  assert.equal(h.posts[2].body.records[0].cost, 2, 'same job still measured');
});

test('a batch in flight at the stop deadline is counted, logged and never requeued', async () => {
  const warns = []; let reject;
  const r = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: { warn: (m) => warns.push(m) }, batchMax: 1000,
    // Ignores the abort signal and fails only later, after stop() returned.
    fetchImpl: () => new Promise((_, rej) => { reject = rej; }),
    setTimer: () => ({}), clearTimer: () => {},
  });
  for (let k = 0; k < 2; k++) r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0 });
  await r.stop({ deadlineMs: 50 });
  assert.equal(r.stats().dropped, 2);
  assert.match(warns.join('\n'), /dropped 2 usage record\(s\) \(2 in flight\)/);
  reject(new Error('late'));
  await tick(); await tick();
  assert.equal(r.stats().buffered, 0, 'a late failure does not requeue into a stopped reporter');
  assert.equal(r.stats().dropped, 2);
});

test('stop: a never-resolving cost sample is aborted, stop meets its deadline, record ships without cost', async () => {
  let sig = null;
  const sample = ({ signal } = {}) => { sig = signal; return new Promise(() => {}); };
  const posts = [];
  const r = createGhUsageReporter({
    url: 'http://localhost/i', worker: 'w', host: 'h', logger: {}, costSampleEvery: 1,
    fetchImpl: async (u, o) => { posts.push(JSON.parse(o.body)); return { ok: true, status: 200 }; },
    setTimer: () => ({}), clearTimer: () => {},
  });
  r.begin({ jobType: 'j' })({ argv: ['pr', 'view'], exitCode: 0, sample });
  assert.ok(sig && !sig.aborted);
  const t0 = Date.now();
  await r.stop({ deadlineMs: 50 });
  assert.ok(Date.now() - t0 < 1000);
  assert.equal(sig.aborted, true, 'the pending sample is told to die');
  assert.equal(posts.flatMap((p) => p.records).length, 1);
  assert.equal(posts[0].records[0].cost, undefined);
});

test('broker: a slow rate_limit sample child is killed at reporter stop and leaves nothing behind', { skip: process.platform === 'win32' }, async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'ghu-')));
  try {
    const fake = join(root, 'gh');
    const pidFile = join(root, 'pid');
    writeFileSync(fake, `#!/bin/sh\nif [ "$2" = rate_limit ]; then sleep 30 & echo $! > '${pidFile}.kid'; echo $$ > '${pidFile}'; wait; fi\necho '{}'\n`);
    chmodSync(fake, 0o755);
    const scope = { repos: ['o/r'], primary: 'o/r', branches: [] };
    const r = createGhUsageReporter({
      url: 'http://localhost/i', worker: 'w', host: 'h', logger: {}, costSampleEvery: 1,
      fetchImpl: async () => ({ ok: true, status: 200 }), setTimer: () => ({}), clearTimer: () => {},
    });
    const sock = join(mkdtempSync(join('/tmp', 'gu-')), 's.sock');
    const b = await startGhBroker({ socketPath: sock, scope, roots: [root], defaultCwd: root, ghBin: fake, env: { PATH: process.env.PATH }, logger: { info() {}, warn() {} }, usage: (m) => r.begin({ ...m, jobType: 'j' }) });
    await ghBrokerRequest(sock, { argv: ['pr', 'view', '-R', 'o/r', '1'], cwd: root, env: {} }, {});
    let pid = null;
    for (let i = 0; i < 100 && !pid; i++) { await new Promise((s) => setTimeout(s, 20)); try { pid = Number(readFileSync(pidFile, 'utf8')); } catch { /* not yet */ } }
    assert.ok(pid, 'the sample child started');
    const t0 = Date.now();
    await r.stop({ deadlineMs: 5000 });
    assert.ok(Date.now() - t0 < 5000, 'stop is within the budget');
    let alive = true;
    for (let i = 0; i < 50 && alive; i++) { try { process.kill(pid, 0); await new Promise((s) => setTimeout(s, 20)); } catch { alive = false; } }
    assert.equal(alive, false, 'the slow rate_limit child is gone');
    const kid = Number(readFileSync(pidFile + '.kid', 'utf8'));
    let kidAlive = true;
    for (let i = 0; i < 50 && kidAlive; i++) { try { process.kill(kid, 0); await new Promise((s) => setTimeout(s, 20)); } catch { kidAlive = false; } }
    assert.equal(kidAlive, false, 'the sampler descendant (its process group) is gone too');
    await b.close();
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('supervisorServiceEnv keeps the usage opt-out and endpoint override (#553)', async () => {
  const { supervisorServiceEnv } = await import('../supervisor/js/lifecycle.mjs');
  const { buildSystemdUserUnit } = await import('../supervisor/js/service.mjs');
  const env = supervisorServiceEnv({ PATH: '/bin', NANO_GH_USAGE: 'off', NANO_GH_USAGE_URL: 'https://example.com/u' });
  assert.equal(env.NANO_GH_USAGE, 'off');
  assert.equal(env.NANO_GH_USAGE_URL, 'https://example.com/u');
  const unit = buildSystemdUserUnit({ exec: '/n', entry: '/e', env });
  assert.match(unit, /NANO_GH_USAGE=off/);
});

test('ghCallTargetRepo attributes usage to the call target, not the workspace default (#553)', async () => {
  const { ghCallTargetRepo: t } = await import('./gh-usage.mjs');
  const d = 'acme/app';
  assert.equal(t(['api', 'repos/other/repo/issues'], d), 'other/repo');
  assert.equal(t(['api', '/repos/other/repo'], d), 'other/repo');
  assert.equal(t(['api', 'repos/{owner}/{repo}/pulls'], d), d);
  assert.equal(t(['api', 'user'], d), null);
  assert.equal(t(['api', 'graphql', '-f', 'query=x'], d), null);
  assert.equal(t(['api', 'graphql', '-F', 'o={owner}'], d), d);
  assert.equal(t(['repo', 'view', 'other/repo'], d), 'other/repo');
  assert.equal(t(['repo', 'view', '--json', 'name'], d), d);
  assert.equal(t(['pr', 'view', 'https://github.com/other/repo/pull/3'], d), 'other/repo');
  assert.equal(t(['pr', '-R', 'other/repo', 'view', '1'], d), 'other/repo');
  assert.equal(t(['issue', 'list', '--repo=github.com/other/repo'], d), 'other/repo');
  assert.equal(t(['issue', 'list', '-Rother/repo'], d), 'other/repo');
  assert.equal(t(['pr', 'list', '-R', 'bad'], d), null);
  assert.equal(t(['pr', 'list'], d), d);
  assert.equal(t(['pr', 'list'], null), null);
  // Flag values are never selectors or repo options (value-aware parsing).
  assert.equal(t(['issue', 'create', '--title', 'F', '--body', 'https://github.com/other/repo/issues/1'], d), d);
  assert.equal(t(['issue', 'create', '-b', '--repo=other/repo', '-t', 'x'], d), d);
  assert.equal(t(['pr', 'comment', '1', '--body', 'https://github.com/other/repo/pull/2'], d), d);
  assert.equal(t(['issue', 'comment', 'https://github.com/other/repo/issues/9', '-b', 'see https://github.com/x/y/pull/1'], d), 'other/repo');
  assert.equal(t(['repo', 'view', '--json', 'name', 'other/repo'], d), 'other/repo');
  assert.equal(t(['api', '-X', 'GET', 'repos/other/repo', '-f', 'q=repos/x/y'], d), 'other/repo');
  assert.equal(t(['api', 'user', '-f', 'u=repos/x/y'], d), null);
});

test('ghCallTargetRepo resolves partial placeholders and prefers a URL selector over -R (#700)', async () => {
  const { ghCallTargetRepo: t } = await import('./gh-usage.mjs');
  const d = 'acme/app';
  assert.equal(t(['api', 'repos/{owner}/x/issues'], d), 'acme/x');
  assert.equal(t(['api', 'repos/other/{repo}/pulls'], d), 'other/app');
  assert.equal(t(['api', 'repos/:owner/x'], d), 'acme/x');
  assert.equal(t(['api', 'repos/other/:repo'], d), 'other/app');
  assert.equal(t(['api', 'repos/{owner}/x'], null), null);
  assert.equal(t(['api', 'repos/{owner}/{repo}'], null), null);
  assert.equal(t(['pr', 'view', 'https://github.com/other/repo/pull/3', '-R', 'acme/app'], d), 'other/repo');
  assert.equal(t(['issue', '-R', 'acme/app', 'view', 'https://github.com/other/repo/issues/3'], d), 'other/repo');
  assert.equal(t(['pr', 'view', '3', '-R', 'other/repo'], d), 'other/repo');
  assert.equal(t(['repo', 'view', 'x/y', '-R', 'other/repo'], d), 'other/repo');
  // A URL-shaped search query is search text: the --repo restriction wins.
  assert.equal(t(['search', 'issues', 'https://github.com/other/repo/issues/3', '--repo', 'acme/app'], 'z/z'), 'acme/app');
  assert.equal(t(['search', 'prs', 'https://github.com/other/repo/pull/3', '-R', 'acme/app'], 'z/z'), 'acme/app');
});
