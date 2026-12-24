import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { normalizeStopGate, stopGateApplies, installStopGate, readStopGateResult, mergeStopGateResult } from './stop-gate.mjs';
import { evaluateStopGate, tailOutput } from './stop-gate-hook.mjs';
import { normalizeTaskEnvelope } from './task-envelope.mjs';

const repo = () => { const d = mkdtempSync(join(tmpdir(), 'sg-')); spawnSync('git', ['init', '-q', d]); return d; };

test('normalize + applies by task segment', () => {
  assert.equal(normalizeStopGate(null), null);
  assert.equal(normalizeStopGate({ enabled: false }), null);
  const g = normalizeStopGate({ enabled: 'true', maxAttempts: '2', jobTypes: 'feature,fix-ci' });
  assert.deepEqual(g.jobTypes, ['feature', 'fix-ci']);
  assert.equal(g.maxAttempts, 2);
  assert.equal(g.tailLines, 80);
  assert.ok(stopGateApplies(g, 'senior:feature'));
  assert.ok(!stopGateApplies(g, 'senior:review'));
  const env = normalizeTaskEnvelope({}, { 'io.nanobpm.agentTask': { stopGate: { enabled: true } } });
  assert.deepEqual(env.stopGate.jobTypes, ['feature', 'review-round', 'fix-ci', 'rebase']);
  assert.equal(normalizeTaskEnvelope({}, {}).stopGate, undefined);
});

test('tailOutput caps lines and bytes', () => {
  const t = Array.from({ length: 200 }, (_, i) => `line ${i}`).join('\n');
  assert.equal(tailOutput(t, 80, 8192).split('\n').length, 80);
  assert.ok(Buffer.byteLength(tailOutput('x'.repeat(20000), 80, 8192)) <= 8192);
});

test('evaluate: none, pass, fail, exhausted, infra', async () => {
  const ws = repo();
  const fail = async () => ({ code: 1, output: 'boom\n' });
  assert.equal((await evaluateStopGate({ workspaceDir: ws }, {})).state.stopGate, 'none');
  const cfg = { workspaceDir: ws, command: 'false', maxAttempts: 2 };
  assert.equal((await evaluateStopGate(cfg, {}, { run: async () => ({ code: 0 }) })).exit, 0);
  const r1 = await evaluateStopGate(cfg, {}, { run: fail });
  assert.equal(r1.exit, 2); assert.match(r1.stderr, /boom/);
  const r2 = await evaluateStopGate(cfg, r1.state, { run: fail });
  assert.equal(r2.exit, 0); assert.equal(r2.state.stopGate, 'exhausted'); assert.equal(r2.state.attempts, 2);
  const inf = await evaluateStopGate(cfg, {}, { run: async () => ({ timedOut: true }) });
  assert.equal(inf.exit, 0); assert.equal(inf.state.stopGate, 'error'); assert.equal(inf.state.friction[0].surface, 'worker-config');
  // the repo script wins over the command
  mkdirSync(join(ws, 'scripts')); writeFileSync(join(ws, 'scripts/check.sh'), 'exit 0\n');
  let argv; await evaluateStopGate(cfg, {}, { run: async (a) => { argv = a; return { code: 0 }; } });
  assert.deepEqual(argv, ['bash', 'scripts/check.sh']);
});

test('install writes an excluded hook, the hook runs, results merge, cleanup removes it', () => {
  const ws = repo();
  const res = mkdtempSync(join(tmpdir(), 'sgres-'));
  const gate = normalizeStopGate({ enabled: true, maxAttempts: 2, command: 'echo nope; exit 3' });
  const inst = installStopGate({ workspaceDir: ws, resultDir: res, stopGate: gate });
  const settings = JSON.parse(readFileSync(inst.settingsPath, 'utf8'));
  const cmd = settings.hooks.Stop[0].hooks[0].command;
  assert.match(readFileSync(join(ws, '.git/info/exclude'), 'utf8'), /\.claude\/settings\.local\.json/);
  assert.equal(spawnSync('git', ['status', '--porcelain'], { cwd: ws, encoding: 'utf8' }).stdout, '');
  const run = () => spawnSync('bash', ['-c', cmd], { input: '{}', encoding: 'utf8' });
  const a = run(); assert.equal(a.status, 2); assert.match(a.stderr, /nope/);
  const b = run(); assert.equal(b.status, 0);
  const out = readStopGateResult(inst.statePath);
  assert.equal(out.stopGate, 'exhausted'); assert.equal(out.stopGateAttempts, 2); assert.match(out.stopGateSummary, /nope/);
  const merged = mergeStopGateResult({ status: 'opened', friction: [{ what: 'x', surface: 'prompt' }] }, { ...out, friction: [{ what: 'y', surface: 'worker-config' }] });
  assert.equal(merged.status, 'opened'); assert.equal(merged.friction.length, 2);
  inst.cleanup();
  assert.ok(!existsSync(inst.settingsPath));
});
