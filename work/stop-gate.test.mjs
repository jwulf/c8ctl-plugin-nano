import { test } from 'node:test';
import assert from 'node:assert/strict';
import { chmodSync, mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, linkSync, readdirSync, renameSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { hookFailureReason, normalizeStopGate, stopGateApplies, installStopGate, mergeStopGateResult } from './stop-gate.mjs';
import { applyStopGateRequest, newStopGateState, startStopGateState, stopGateResultFields, stopGateSocketPath } from './stop-gate-state.mjs';
import { detectEmptyAgentJob } from './agent-result-resolve.mjs';
import { sanitizeResultVars } from './agent-result.mjs';
import { askWorker, evaluateStopGate, notRunnableLine, runGate, tailOutput } from './stop-gate-hook.mjs';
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

// Run evaluateStopGate against an in-memory worker state.
const evalWith = (config, state, result) => evaluateStopGate(config, {
  run: async () => result,
  ask: async (req) => { const r = applyStopGateRequest(state, req, config.maxAttempts); if (!r.ok) throw new Error(r.error); return r; },
});

test('evaluate: none, pass, fail, exhausted, infra', async () => {
  const ws = repo();
  let st = newStopGateState();
  assert.equal((await evalWith({ workspaceDir: ws, maxAttempts: 2 }, st)).exit, 0);
  assert.deepEqual(stopGateResultFields(st), { stopGate: 'none', stopGateAttempts: 0 });
  const cfg = { workspaceDir: ws, command: 'false', maxAttempts: 2 };
  st = newStopGateState();
  const r1 = await evalWith(cfg, st, { code: 1, output: 'boom\n' });
  assert.equal(r1.exit, 2); assert.match(r1.stderr, /boom/); assert.match(r1.stderr, /attempt 1 of 2/);
  assert.equal((await evalWith(cfg, st, { code: 1, output: 'boom\n' })).exit, 0);
  assert.equal(st.stopGate, 'exhausted');
  // once exhausted the bound holds: the check is not even run again
  assert.equal((await evalWith(cfg, st, { code: 1, output: '' })).exit, 0);
  assert.equal(stopGateResultFields(st).stopGateAttempts, 2);
  for (const r of [{ timedOut: true }, { code: 127 }, { code: 126 }, { code: null, signal: 'SIGKILL' }, { spawnError: 'ENOENT' }]) {
    st = newStopGateState();
    assert.equal((await evalWith(cfg, st, r)).exit, 0);
    const out = stopGateResultFields(st);
    assert.equal(out.stopGate, 'error'); assert.equal(out.stopGateAttempts, 1); assert.equal(out.friction[0].surface, 'worker-config');
  }
  // the repo script wins over the command
  mkdirSync(join(ws, 'scripts')); writeFileSync(join(ws, 'scripts/check.sh'), 'exit 0\n');
  let argv; await evaluateStopGate(cfg, { ask: async () => ({ run: true }), run: async (a) => { argv = a; return { code: 0 }; } });
  assert.deepEqual(argv, ['bash', 'scripts/check.sh']);
});

test('exit 126/127 names the command that could not run, for a repo script and for a command', async () => {
  const friction = async (cfg, result) => {
    const st = newStopGateState();
    const r = await evalWith({ maxAttempts: 2, ...cfg }, st, result);
    assert.equal(r.exit, 0);
    const { what } = stopGateResultFields(st).friction[0];
    assert.equal(r.stderr, `stop gate skipped: ${what.replace('stop gate infra error: ', '')}\n`);
    return what;
  };
  const output = '> lint\n> biome check\n\nsh: 1: biome: not found\nsh: 1: tsc: not found\n';
  const command = { workspaceDir: repo(), command: 'npm test' };
  assert.equal(await friction(command, { code: 127, output }), 'stop gate infra error: npm test: command not runnable (exit 127): sh: 1: biome: not found');
  assert.equal(await friction(command, { code: 126, output: '' }), 'stop gate infra error: npm test: command not runnable (exit 126)');

  const ws = repo();
  mkdirSync(join(ws, 'scripts')); writeFileSync(join(ws, 'scripts/check.sh'), 'nano-no-such-command\n');
  const inside = (code) => `stop gate infra error: scripts/check.sh: the script exists but a command inside it is not runnable (exit ${code}); are its dependencies installed?`;
  assert.equal(await friction({ workspaceDir: ws }, { code: 127, output }), `${inside(127)}: sh: 1: biome: not found`);
  assert.equal(await friction({ workspaceDir: ws }, { code: 126 }), inside(126));
  // a real run of the script
  const real = await friction({ workspaceDir: ws }, await runGate(['bash', 'scripts/check.sh'], { cwd: ws, timeoutMs: 10_000 }));
  assert.ok(real.startsWith(`${inside(127)}: `), real); assert.match(real, /nano-no-such-command: command not found$/);
});

test('notRunnableLine prefers a not-found line and falls back to other diagnostics', () => {
  assert.equal(notRunnableLine('cat: x: No such file or directory\nsh: 1: biome: not found\n'), 'sh: 1: biome: not found');
  assert.equal(notRunnableLine('ok\nbash: ./run: Permission denied\n'), 'bash: ./run: Permission denied');
  assert.equal(notRunnableLine('all good\n'), null);
  assert.equal(notRunnableLine(undefined), null);
});

test('stopGateAttempts counts every executed check; only failures use up maxAttempts', async () => {
  const cfg = { workspaceDir: repo(), command: 'x', maxAttempts: 2 };
  let st = newStopGateState();
  await evalWith(cfg, st, { code: 0 });
  assert.deepEqual(stopGateResultFields(st), { stopGate: 'passed', stopGateAttempts: 1 });
  st = newStopGateState();
  await evalWith(cfg, st, { code: 1, output: '' }); await evalWith(cfg, st, { code: 0 });
  assert.deepEqual(stopGateResultFields(st), { stopGate: 'passed', stopGateAttempts: 2 });
  st = newStopGateState();
  await evalWith(cfg, st, { code: 0 }); await evalWith(cfg, st, { timedOut: true });
  assert.equal((await evalWith(cfg, st, { code: 1, output: '' })).exit, 2, 'passes and infra errors do not exhaust the gate');
});

test('a failing check never blocks when its attempt cannot be recorded', async () => {
  const cfg = { workspaceDir: repo(), command: 'x', maxAttempts: 2 };
  const run = async () => ({ code: 1, output: 'boom' });
  let ran = false;
  const down = await evaluateStopGate(cfg, { run: async () => { ran = true; return run(); }, ask: async () => { throw new Error('down'); } });
  assert.equal(down.exit, 0); assert.match(down.stderr, /down/); assert.equal(ran, false);
  const st = newStopGateState();
  const lost = await evaluateStopGate(cfg, { run, ask: async (req) => { if (req.op === 'record') throw new Error('lost'); return applyStopGateRequest(st, req, 2); } });
  assert.equal(lost.exit, 0);
  const out = stopGateResultFields(st);
  assert.equal(out.stopGate, 'error'); assert.equal(out.stopGateAttempts, 1); assert.match(out.friction[0].what, /never recorded/);
});

test('gate telemetry is not evidence of agent work', () => {
  const gate = stopGateResultFields(newStopGateState());
  const resultVars = sanitizeResultVars(null);
  assert.ok(detectEmptyAgentJob({ resultVars, stdout: '' }));
  assert.equal(detectEmptyAgentJob({ resultVars: mergeStopGateResult(resultVars, gate), stdout: '' }), null, 'why the merge must come after the guard');
  // The worker hands the guard the agent's own variables and merges only when settling.
  const src = readFileSync(new URL('./work-command.mjs', import.meta.url), 'utf8');
  assert.match(src, /const resultVars = sanitizeResultVars\(rawResult\);/);
  assert.doesNotMatch(src, /rawResult = mergeStopGateResult/);
  assert.match(src, /settleJob\.complete\(\{\s*\.\.\.mergeStopGateResult\(resultVars, stopGateFields\)/);
  assert.match(src, /result: mergeStopGateResult\(rawResult, stopGateFields\)/);
});

test('merge: agent cannot forge gate fields, friction is appended', () => {
  const merged = mergeStopGateResult(
    { status: 'opened', stopGate: 'passed', stopGateSummary: 'forged', friction: [{ what: 'x', surface: 'prompt' }] },
    { stopGate: 'failed', stopGateAttempts: 1, friction: [{ what: 'y', surface: 'worker-config' }] });
  assert.deepEqual(merged, { status: 'opened', stopGate: 'failed', stopGateAttempts: 1, friction: [{ what: 'x', surface: 'prompt' }, { what: 'y', surface: 'worker-config' }] });
});

test('the state endpoint needs its token and its socket path fits sun_path', async () => {
  const s = await startStopGateState({ maxAttempts: 1 });
  try {
    await assert.rejects(askWorker({ socketPath: s.socketPath, token: 'nope' }, { op: 'begin' }), /bad request/);
    await assert.rejects(askWorker(s, { op: 'record', outcome: 'failed' }), /no check in progress/);
    assert.equal((await askWorker(s, { op: 'begin' })).run, true);
  } finally { s.close(); }
  await assert.rejects(askWorker(s, { op: 'begin' }));
  if (process.platform !== 'win32') assert.ok(Buffer.byteLength(stopGateSocketPath(`/tmp/${'x'.repeat(200)}`)) <= 104);
});

// The hook is a separate process talking to THIS one, so it must be spawned asynchronously.
const runHook = (inst) => new Promise((resolve) => {
  const cmd = JSON.parse(readFileSync(inst.settingsPath, 'utf8')).hooks.Stop[0].hooks[0].command;
  const c = spawn('bash', ['-c', cmd], { stdio: ['pipe', 'ignore', 'pipe'] });
  let stderr = ''; c.stderr.on('data', (d) => { stderr += d; });
  c.on('close', (status) => resolve({ status, stderr }));
  c.stdin.end('{}');
});

test('install writes an excluded hook, the hook runs, cleanup removes it', async () => {
  const ws = repo();
  const res = mkdtempSync(join(tmpdir(), 'sgres-'));
  const gate = normalizeStopGate({ enabled: true, maxAttempts: 2, command: 'echo nope; exit 3' });
  const inst = await installStopGate({ workspaceDir: ws, resultDir: res, stopGate: gate });
  assert.match(readFileSync(join(ws, '.git/info/exclude'), 'utf8'), /^\/\.claude\/settings\.local\.json$/m);
  assert.equal(spawnSync('git', ['status', '--porcelain'], { cwd: ws, encoding: 'utf8' }).stdout, '');
  const before = readdirSync(join(res, 'stop-gate')).sort();
  const a = await runHook(inst); assert.equal(a.status, 2); assert.match(a.stderr, /nope/);
  const b = await runHook(inst); assert.equal(b.status, 0);
  // the hook writes nothing outside the workspace (the harness sandbox would refuse it)
  assert.deepEqual(readdirSync(join(res, 'stop-gate')).sort(), before);
  const out = inst.result();
  assert.equal(out.stopGate, 'exhausted'); assert.equal(out.stopGateAttempts, 2); assert.match(out.stopGateSummary, /nope/);
  const { command } = JSON.parse(readFileSync(inst.settingsPath, 'utf8')).hooks.Stop[0].hooks[0];
  inst.cleanup(); inst.cleanup();
  assert.ok(!existsSync(inst.settingsPath));
  // a hook that outlives the job cannot block
  assert.equal(spawnSync('bash', ['-c', command], { input: '{}' }).status, 0);
});

const install = async (extra = {}) => {
  const ws = repo();
  const res = mkdtempSync(join(tmpdir(), 'sgres-'));
  const inst = await installStopGate({ workspaceDir: ws, resultDir: res, stopGate: normalizeStopGate({ enabled: true, command: 'exit 0' }), ...extra });
  return { ws, inst, hookPath: join(res, 'stop-gate', 'stop-gate-hook.mjs') };
};
const isRoot = process.getuid?.() === 0;

test('an unreadable or missing hook script or config is an infra error in the job result', async (t) => {
  const deny = (p) => chmodSync(p, 0o000);
  const cases = [['script', deny, /copied script is not readable/], ['script', rmSync, /copied script is not readable/],
    ['config', deny, /could not read its config/], ['config', rmSync, /could not read its config/]];
  for (const [what, breakIt, expected] of cases) {
    await t.test(`${what}: ${breakIt === deny ? 'permission denied' : 'missing'}`, { skip: breakIt === deny && isRoot }, async () => {
      const { ws, inst, hookPath } = await install();
      breakIt(what === 'script' ? hookPath : inst.configPath);
      assert.equal((await runHook(inst)).status, 0, 'the agent is never blocked by it');
      assert.equal(spawnSync('git', ['status', '--porcelain'], { cwd: ws, encoding: 'utf8' }).stdout, '');
      inst.cleanup(); inst.cleanup();
      const merged = mergeStopGateResult({ status: 'opened' }, inst.result());
      assert.equal(merged.stopGate, 'error'); assert.equal(merged.stopGateAttempts, 0);
      assert.equal(merged.friction.length, 1); assert.equal(merged.friction[0].surface, 'worker-config');
      assert.match(merged.friction[0].what, /^stop gate infra error: /); assert.match(merged.friction[0].what, expected);
      assert.ok(!existsSync(join(ws, '.git/nano-stop-gate-status')));
    });
  }
});

test('a Node.js runtime the hook cannot start is an infra error too', async () => {
  const { inst } = await install({ nodePath: '/nonexistent/node' });
  assert.equal((await runHook(inst)).status, 0);
  inst.cleanup();
  assert.equal(inst.result().stopGate, 'error'); assert.match(inst.result().friction[0].what, /exit 127/);
});

test('the hook status reports the last run, and never replaces a real outcome', async () => {
  const later = await install();
  const text = readFileSync(later.inst.configPath, 'utf8');
  rmSync(later.inst.configPath); await runHook(later.inst);
  writeFileSync(later.inst.configPath, text); await runHook(later.inst);
  later.inst.cleanup();
  assert.deepEqual(later.inst.result(), { stopGate: 'passed', stopGateAttempts: 1 });

  const passedFirst = await install();
  await runHook(passedFirst.inst);
  rmSync(passedFirst.inst.configPath); await runHook(passedFirst.inst);
  passedFirst.inst.cleanup();
  assert.equal(passedFirst.inst.result().stopGate, 'error', 'the final stop was not gated');

  const exhausted = await install({ stopGate: normalizeStopGate({ enabled: true, command: 'exit 1', maxAttempts: 1 }) });
  await runHook(exhausted.inst);
  rmSync(exhausted.inst.configPath); await runHook(exhausted.inst);
  exhausted.inst.cleanup();
  assert.equal(exhausted.inst.result().stopGate, 'exhausted');
});

test('a hook that never ran stays not-run; a malformed status is ignored and never followed', async () => {
  const outside = join(mkdtempSync(join(tmpdir(), 'sgout-')), 'status');
  writeFileSync(outside, '78');
  for (const plant of [() => {}, (p) => writeFileSync(p, '78'), (p) => symlinkSync('x; 78', p), (p) => symlinkSync(outside, p)]) {
    const { ws, inst } = await install();
    plant(join(ws, '.git/nano-stop-gate-status'));
    inst.cleanup();
    assert.deepEqual(inst.result(), { stopGate: 'not-run', stopGateAttempts: 0 });
  }
  assert.equal(readFileSync(outside, 'utf8'), '78');
  assert.equal(hookFailureReason(0), null); assert.equal(hookFailureReason(2), null);
});

test('the hook replaces whatever is planted at its status path, never writing through it', async () => {
  const plants = {
    'a link to the git config': (p, ws) => symlinkSync(join(ws, '.git/config'), p),
    'a dangling link': (p, ws) => symlinkSync(join(ws, '.git/planted'), p),
    'a link to a directory': (p, ws) => symlinkSync(join(ws, '.git/info'), p),
    'a hard link to the git config': (p, ws) => linkSync(join(ws, '.git/config'), p),
    'a FIFO': (p) => assert.equal(spawnSync('mkfifo', [p]).status, 0),
  };
  for (const [what, plant] of Object.entries(plants)) {
    const { ws, inst } = await install();
    const gitConfig = readFileSync(join(ws, '.git/config'), 'utf8');
    const info = readdirSync(join(ws, '.git/info'));
    plant(join(ws, '.git/nano-stop-gate-status'), ws);
    rmSync(inst.configPath);
    const { command } = JSON.parse(readFileSync(inst.settingsPath, 'utf8')).hooks.Stop[0].hooks[0];
    // `sh` as well as bash: the harness picks the shell.
    for (const shell of ['sh', 'bash']) {
      assert.equal(spawnSync(shell, ['-c', command], { input: '{}', timeout: 20_000 }).status, 0, `${what} (${shell})`);
    }
    assert.equal(readFileSync(join(ws, '.git/config'), 'utf8'), gitConfig, what);
    assert.ok(!existsSync(join(ws, '.git/planted')), what);
    assert.deepEqual(readdirSync(join(ws, '.git/info')), info, what);
    inst.cleanup();
    assert.equal(inst.result().stopGate, 'error', what);
  }
});

test('a FIFO planted while the hook records its status neither stalls it nor hides the failure', async () => {
  // Shims plant the FIFO at the two moments an agent process could: right after a removal, and right before the
  // entry is created. Each `rm`/`ln` the hook command runs goes through them.
  const bin = mkdtempSync(join(tmpdir(), 'sgbin-'));
  const real = (name) => spawnSync('sh', ['-c', `command -v ${name}`], { encoding: 'utf8' }).stdout.trim();
  const plant = 'for p; do :; done; [ -e "$p" ] || [ -L "$p" ] || mkfifo "$p"';
  writeFileSync(join(bin, 'rm'), `#!/bin/sh\n${real('rm')} "$@"\n${plant}\n`, { mode: 0o755 });
  writeFileSync(join(bin, 'ln'), `#!/bin/sh\n${plant}\nexec ${real('ln')} "$@"\n`, { mode: 0o755 });
  for (const shell of ['sh', 'bash']) {
    const { inst } = await install();
    rmSync(inst.configPath);
    const { command } = JSON.parse(readFileSync(inst.settingsPath, 'utf8')).hooks.Stop[0].hooks[0];
    const r = spawnSync(shell, ['-c', command], { input: '{}', timeout: 10_000, env: { ...process.env, PATH: `${bin}:${process.env.PATH}` } });
    inst.cleanup();
    assert.equal(r.status, 0, `the hook command finishes (${shell})`);
    assert.equal(inst.result().stopGate, 'error', shell);
  }
});

test('existing settings are merged and restored', async () => {
  const ws = repo();
  mkdirSync(join(ws, '.claude'));
  const file = join(ws, '.claude/settings.local.json');
  const text = '{"env":{"A":"1"},"hooks":{"Stop":[{"hooks":[]}]}}';
  writeFileSync(file, text);
  const inst = await installStopGate({ workspaceDir: ws, resultDir: mkdtempSync(join(tmpdir(), 'sgres-')), stopGate: normalizeStopGate({ enabled: true }) });
  const now = JSON.parse(readFileSync(file, 'utf8'));
  assert.equal(now.env.A, '1'); assert.equal(now.hooks.Stop.length, 2);
  inst.cleanup();
  assert.equal(readFileSync(file, 'utf8'), text);
});

test('a symlinked .claude is refused at install and left alone at cleanup', async () => {
  const outside = mkdtempSync(join(tmpdir(), 'sgout-'));
  const external = join(outside, 'settings.local.json');
  writeFileSync(external, '{"host":true}');
  const res = () => mkdtempSync(join(tmpdir(), 'sgres-'));
  const stopGate = normalizeStopGate({ enabled: true });

  const planted = repo();
  symlinkSync(outside, join(planted, '.claude'));
  await assert.rejects(installStopGate({ workspaceDir: planted, resultDir: res(), stopGate }), { code: 'EUNSAFEDIR' });

  const swapped = repo();
  const warnings = [];
  const inst = await installStopGate({ workspaceDir: swapped, resultDir: res(), stopGate, logger: { warn: (m) => warnings.push(m) } });
  renameSync(join(swapped, '.claude'), join(swapped, 'moved'));
  symlinkSync(outside, join(swapped, '.claude'));
  inst.cleanup();
  assert.equal(readFileSync(external, 'utf8'), '{"host":true}');
  assert.match(warnings.join('\n'), /left \.claude\/settings\.local\.json alone/);
  rmSync(outside, { recursive: true, force: true });
});

test('malformed record detail is refused without mutating state or throwing', () => {
  for (const outcome of ['failed', 'error']) {
    for (const detail of [{ toString: null }, 42, ['x'], { a: 1 }]) {
      const s = newStopGateState();
      applyStopGateRequest(s, { op: 'begin' }, 3);
      const before = JSON.stringify(s);
      assert.deepEqual(applyStopGateRequest(s, { op: 'record', outcome, detail }, 3), { ok: false, error: 'bad request' });
      assert.equal(JSON.stringify(s), before);
    }
  }
});

test('the gate reaps background descendants that outlive the check', { skip: process.platform === 'win32' }, async () => {
  const d = mkdtempSync(join(tmpdir(), 'sg-bg-'));
  const pidFile = join(d, 'pid');
  for (const [script, timeoutMs] of [[`trap '' TERM; (trap '' TERM; exec sleep 30) >/dev/null 2>&1 </dev/null & echo $! > ${pidFile}; exit 0`, 10_000],
    [`(trap '' TERM; exec sleep 30) >/dev/null 2>&1 </dev/null & echo $! > ${pidFile}; sleep 30`, 500]]) {
    await runGate(['bash', '-c', script], { cwd: d, timeoutMs });
    const pid = Number(readFileSync(pidFile, 'utf8'));
    await new Promise((r) => setTimeout(r, 200));
    assert.throws(() => process.kill(pid, 0), undefined, `descendant ${pid} survived`);
  }
  rmSync(d, { recursive: true, force: true });
});

test('runGate: a background child holding the pipes does not turn a result into a timeout', { skip: process.platform === 'win32' }, async () => {
  const ws = repo();
  const t0 = Date.now();
  const r = await runGate(['bash', '-c', 'sleep 30 & echo boom; exit 1'], { cwd: ws, timeoutMs: 5000 });
  assert.ok(Date.now() - t0 < 4000, `took ${Date.now() - t0}ms`);
  assert.equal(r.code, 1); assert.equal(r.timedOut, false); assert.match(r.output, /boom/);
  const ask = (st, cfg) => async (req) => { const x = applyStopGateRequest(st, req, cfg.maxAttempts); if (!x.ok) throw new Error(x.error); return x; };
  let cfg = { workspaceDir: ws, command: 'sleep 30 & echo boom; exit 1', maxAttempts: 2, timeoutMs: 5000 };
  let st = newStopGateState();
  const fail = await evaluateStopGate(cfg, { ask: ask(st, cfg) });
  assert.equal(fail.exit, 2); assert.match(fail.stderr, /boom/);
  assert.equal(st.stopGate, 'failed');
  cfg = { ...cfg, command: 'sleep 30 & echo ok; exit 0' };
  st = newStopGateState();
  assert.equal((await evaluateStopGate(cfg, { ask: ask(st, cfg) })).exit, 0);
  assert.equal(stopGateResultFields(st).stopGate, 'passed');
});
