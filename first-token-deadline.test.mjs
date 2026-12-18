// Issue #155: a forked agent that connects but never returns a first token is
// bounded by a configurable first-token deadline, independent of idle liveness.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { spawnCaptureAcp } from './work/capture/acp.mjs';
import { isFirstTokenProgress, createFirstTokenDeadline, resolveFirstTokenTimeoutMs, DEFAULT_FIRST_TOKEN_TIMEOUT_MS, FIRST_TOKEN_TIMEOUT_ENV } from './work/first-token-deadline.mjs';

// Fake ACP agent: completes the handshake, then on session/prompt hangs without
// a single session/update (a request stuck after connecting). It keeps writing
// stderr noise, which re-arms the idle monitor, so only the deadline can end it.
// With FAKE_ONE_UPDATE it sends one update first, then hangs.
const SRC = `
const send = (o) => process.stdout.write(JSON.stringify(o) + '\\n');
setInterval(() => process.stderr.write('waiting on provider\\n'), 20);
let buf = '';
process.stdin.on('data', (d) => {
  buf += d;
  let nl;
  while ((nl = buf.indexOf('\\n')) !== -1) {
    const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1);
    if (!line) continue;
    const m = JSON.parse(line);
    if (m.method === 'initialize') send({ jsonrpc: '2.0', id: m.id, result: { protocolVersion: 1, agentCapabilities: {} } });
    else if (m.method === 'session/new') send({ jsonrpc: '2.0', id: m.id, result: { sessionId: 's1' } });
    else if (m.method === 'session/prompt' && process.env.FAKE_METADATA) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: { sessionUpdate: 'available_commands_update', availableCommands: [] } } });
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: { sessionUpdate: 'current_mode_update', currentModeId: 'x' } } });
    }
    else if (m.method === 'session/prompt' && process.env.FAKE_ONE_UPDATE) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'hi' } } } });
    }
  }
});
`;

function withAgent(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'ft-'));
  const file = join(dir, 'agent.mjs');
  writeFileSync(file, SRC);
  return Promise.resolve(fn(file)).finally(() => rmSync(dir, { recursive: true, force: true }));
}

test('resolveFirstTokenTimeoutMs: explicit > env > default; 0/off disables', () => {
  assert.equal(resolveFirstTokenTimeoutMs(undefined, {}), DEFAULT_FIRST_TOKEN_TIMEOUT_MS);
  assert.equal(resolveFirstTokenTimeoutMs(undefined, { [FIRST_TOKEN_TIMEOUT_ENV]: '1234' }), 1234);
  assert.equal(resolveFirstTokenTimeoutMs(50, { [FIRST_TOKEN_TIMEOUT_ENV]: '1234' }), 50);
  assert.equal(resolveFirstTokenTimeoutMs(undefined, { [FIRST_TOKEN_TIMEOUT_ENV]: 'off' }), 0);
  assert.equal(resolveFirstTokenTimeoutMs(undefined, { [FIRST_TOKEN_TIMEOUT_ENV]: 'junk' }), DEFAULT_FIRST_TOKEN_TIMEOUT_MS);
});

test('createFirstTokenDeadline fires once, never after satisfy or when disabled', async () => {
  let fired = 0;
  const d = createFirstTokenDeadline({ deadlineMs: 20, onExpire: () => { fired += 1; } });
  d.start(); d.start();
  await new Promise((r) => setTimeout(r, 60));
  assert.equal(fired, 1);
  const s = createFirstTokenDeadline({ deadlineMs: 20, onExpire: () => { fired += 1; } });
  s.start(); s.satisfy();
  await new Promise((r) => setTimeout(r, 60));
  assert.equal(fired, 1);
  const off = createFirstTokenDeadline({ deadlineMs: 0, onExpire: () => { fired += 1; } });
  off.start();
  assert.equal(off.enabled, false);
});

test('spawnCaptureAcp kills an agent that connects but never returns a first token (#155)', async () => {
  await withAgent(async (file) => {
    const started = Date.now();
    const result = await spawnCaptureAcp({
      command: process.execPath, args: [file], env: { ...process.env },
      stdinData: 'do it', idleTimeoutMs: 60_000, timeoutMs: 30_000, firstTokenTimeoutMs: 300,
    });
    assert.equal(result.ok, false);
    assert.equal(result.firstTokenTimeout, true);
    assert.equal(result.timedOut, true);
    assert.match(result.error, /no first token/);
    assert.ok(Date.now() - started < 10_000, 'bounded by the deadline, not the hard cap');
  });
});

test('spawnCaptureAcp does not apply the deadline once a first token arrived (#155)', async () => {
  await withAgent(async (file) => {
    const result = await spawnCaptureAcp({
      command: process.execPath, args: [file], env: { ...process.env, FAKE_ONE_UPDATE: '1' },
      stdinData: 'do it', idleTimeoutMs: 60_000, timeoutMs: 1_500, firstTokenTimeoutMs: 300,
    });
    assert.equal(result.ok, false);
    assert.notEqual(result.firstTokenTimeout, true);
    assert.match(result.error, /timed out after 1500ms/);
  });
});

test('isFirstTokenProgress: setup metadata and unknown kinds do not disarm', () => {
  for (const k of ['agent_message_chunk', 'agent_thought_chunk', 'tool_call', 'tool_call_update', 'plan']) assert.equal(isFirstTokenProgress({ sessionUpdate: k }), true, k);
  for (const k of ['available_commands_update', 'current_mode_update', 'user_message_chunk', 'mystery']) assert.equal(isFirstTokenProgress({ sessionUpdate: k }), false, k);
  assert.equal(isFirstTokenProgress(null), false);
  assert.equal(isFirstTokenProgress({}), false);
});

test('spawnCaptureAcp: metadata updates before a hung prompt do not disarm the deadline', async () => {
  await withAgent(async (file) => {
    const result = await spawnCaptureAcp({
      command: process.execPath, args: [file], env: { ...process.env, FAKE_METADATA: '1' },
      stdinData: 'do it', idleTimeoutMs: 60_000, timeoutMs: 30_000, firstTokenTimeoutMs: 300,
    });
    assert.equal(result.ok, false);
    assert.equal(result.firstTokenTimeout, true);
  });
});

test('supervisorServiceEnv forwards NANO_FIRST_TOKEN_TIMEOUT_MS to the generated service (#155)', async () => {
  const { supervisorServiceEnv } = await import('./supervisor/js/lifecycle.mjs');
  const { buildLaunchAgentPlist } = await import('./supervisor/js/service.mjs');
  for (const v of ['off', '1800000']) {
    const env = supervisorServiceEnv({ PATH: '/bin', NANO_FIRST_TOKEN_TIMEOUT_MS: v });
    assert.equal(env.NANO_FIRST_TOKEN_TIMEOUT_MS, v);
    assert.match(buildLaunchAgentPlist({ label: 'l', exec: 'node', entry: 'e', env, stdoutPath: '/o', stderrPath: '/e' }), new RegExp(`<string>${v}</string>`));
  }
});
