// Issue #775: a live, slow-starting engine is never reported as failed.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { probePath, isPidAlive } from './process.mjs';
import { DEFAULT_START_TIMEOUT_MS, resolveStartTimeoutMs, stillStartingLines, waitForStartup, waitForNodes } from './startup-wait.mjs';

// A fake node: optionally exits after `dieMs`, or starts answering /v2/topology after `answerMs`.
function fakeNode({ answerMs = null, dieMs = null }) {
  const script = `
    const http = require('node:http');
    ${dieMs !== null ? `setTimeout(() => process.exit(3), ${dieMs});` : ''}
    const srv = http.createServer((q, r) => { r.writeHead(200, {'content-type':'application/json'}); r.end('{}'); });
    srv.listen(0, '127.0.0.1', () => {
      process.stdout.write(String(srv.address().port) + '\\n');
      ${answerMs === null ? 'srv.close(); setInterval(() => {}, 1000);' : ''}
    });
    ${answerMs !== null ? `const orig = srv.emit.bind(srv); let ready = false; setTimeout(() => { ready = true; }, ${answerMs});
      srv.emit = (ev, ...a) => { if (ev === 'request' && !ready) { a[1].writeHead(503); a[1].end(); return true; } return orig(ev, ...a); };` : ''}
  `;
  const child = spawn(process.execPath, ['-e', script], { stdio: ['ignore', 'pipe', 'ignore'] });
  const port = new Promise((res) => child.stdout.once('data', (d) => res(Number(String(d).trim()))));
  return { child, port };
}

const probe = (port) => () => probePath(`http://127.0.0.1:${port}`, '/v2/topology');

test('a node that answers after the old 60s-style budget is waited for, with progress', async () => {
  const { child, port } = fakeNode({ answerMs: 1200 });
  const p = await port;
  const progress = [];
  try {
    const r = await waitForStartup({ probe: probe(p), isAlive: () => isPidAlive(child.pid), timeoutMs: 10_000, pollMs: 50, progressEveryMs: 300, onProgress: (ms) => progress.push(ms) });
    assert.equal(r.status, 'ready');
    assert.ok(r.elapsedMs >= 1000);
    assert.ok(progress.length >= 2, `expected progress lines, got ${progress.length}`);
  } finally { child.kill('SIGKILL'); }
});

test('a node that dies during start-up ends the wait early', async () => {
  const { child, port } = fakeNode({ answerMs: 60_000, dieMs: 300 });
  const p = await port;
  const exited = new Promise((r) => child.once('exit', r));
  let alive = true; exited.then(() => { alive = false; });
  const r = await waitForStartup({ probe: probe(p), isAlive: () => alive, timeoutMs: 20_000, pollMs: 50 });
  assert.equal(r.status, 'exited');
  assert.ok(r.elapsedMs < 5_000);
});

test('a node that never answers hits the limit and is reported as still running, not stopped', async () => {
  const { child, port } = fakeNode({ answerMs: null });
  const p = await port;
  try {
    const r = await waitForStartup({ probe: probe(p), isAlive: () => isPidAlive(child.pid), timeoutMs: 600, pollMs: 50 });
    assert.equal(r.status, 'timeout');
    assert.ok(isPidAlive(child.pid), 'the live node must not be killed');
    const text = stillStartingLines({ what: 'Node 0', pid: child.pid, logFile: '/x/node-0.log', elapsedMs: r.elapsedMs, statusCmd: 'c8ctl nano status' }).join('\n');
    assert.match(text, /still running/);
    assert.match(text, /upgrading its data/);
    assert.match(text, /node-0\.log/);
    assert.doesNotMatch(text, /nano stop/);
  } finally { child.kill('SIGKILL'); }
});

test('resolveStartTimeoutMs', () => {
  assert.equal(resolveStartTimeoutMs(undefined), DEFAULT_START_TIMEOUT_MS);
  assert.equal(resolveStartTimeoutMs('0'), DEFAULT_START_TIMEOUT_MS);
  assert.equal(resolveStartTimeoutMs('90'), 90_000);
  assert.ok(DEFAULT_START_TIMEOUT_MS >= 30 * 60_000);
});

import { parseProcessosRequest } from '../commands/processos.mjs';
test('processos forwards --start-timeout (issue #775)', () => {
  assert.equal(parseProcessosRequest(['start'], { 'start-timeout': '90' }).startTimeout, '90');
});

test('waitForNodes: a later node crashing ends the wait while an earlier node never answers', async () => {
  const t0 = Date.now();
  const res = await waitForNodes({
    nodes: [
      { id: 0, probe: async () => false, isAlive: () => true },
      { id: 1, probe: async () => false, isAlive: () => Date.now() - t0 < 300 },
    ],
    timeoutMs: 30_000, pollMs: 20,
  });
  assert.ok(Date.now() - t0 < 5_000, 'ended well before the timeout');
  assert.deepEqual(res.exited.map((n) => n.id), [1]);
  assert.deepEqual(res.stillStarting.map((n) => n.id), [0]);
});
