// Decision workers (`protocol: decide`): decide.mjs builds nano-coder's
// `--decide` input from a job and maps its output to a settlement;
// runDecideJob runs it end to end (here against a stub harness script).
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync, chmodSync, readFileSync, realpathSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { buildDecideRequest, decideArgs, interpretDecideRun, DECIDE_DEFAULT_VARIABLE } from './decide.mjs';
import { createSecretMasker } from './lib/secret-mask.mjs';
import { runDecideJob, PROTOCOLS } from './c8ctl-plugin.js';

const QUESTIONS = { questions: { team: { type: 'choice', instructions: 'Which team?', criteria: ['billing', 'technical'] } } };

test('decide is a harness protocol', () => {
  assert.ok(PROTOCOLS.includes('decide'));
});

test('buildDecideRequest: state defaults to the job variables minus harness plumbing', () => {
  const r = buildDecideRequest({
    prompt: JSON.stringify(QUESTIONS),
    variables: { ticket: 'charged twice', prompt: 'x', 'io.nanobpm.agentTask': {}, appendPrompt: 'y' },
  });
  assert.equal(r.ok, true);
  assert.equal(r.resultVariable, DECIDE_DEFAULT_VARIABLE);
  const doc = JSON.parse(r.input);
  assert.deepEqual(doc.state, { ticket: 'charged twice' });
  assert.deepEqual(doc.questions, QUESTIONS.questions);
});

test('buildDecideRequest: decisionState wins, then stateVariables, then the document state', () => {
  const vars = { a: 1, b: 2, decisionState: 'the facts' };
  assert.equal(JSON.parse(buildDecideRequest({ prompt: JSON.stringify(QUESTIONS), variables: vars }).input).state, 'the facts');

  const picked = buildDecideRequest({ prompt: JSON.stringify({ ...QUESTIONS, stateVariables: ['b', 'missing'] }), variables: { a: 1, b: 2 } });
  const doc = JSON.parse(picked.input);
  assert.deepEqual(doc.state, { b: 2 });
  assert.equal(doc.stateVariables, undefined, 'stateVariables is ours, not sent to nano-coder');

  const own = JSON.parse(buildDecideRequest({ prompt: JSON.stringify({ ...QUESTIONS, context: 'fixed' }), variables: { a: 1 } }).input);
  assert.equal(own.context, 'fixed');
  assert.equal(own.state, undefined);

  // A job-supplied state replaces the document's context (nano-coder rejects both).
  const replaced = JSON.parse(buildDecideRequest({ prompt: JSON.stringify({ ...QUESTIONS, context: 'fixed' }), variables: { decisionState: 's' } }).input);
  assert.equal(replaced.context, undefined);
  assert.equal(replaced.state, 's');
});

test('buildDecideRequest: the answers variable comes from decisionVariable (variable over header)', () => {
  const p = JSON.stringify(QUESTIONS);
  assert.equal(buildDecideRequest({ prompt: p, customHeaders: { decisionVariable: 'routing' } }).resultVariable, 'routing');
  assert.equal(buildDecideRequest({ prompt: p, variables: { decisionVariable: 'v' }, customHeaders: { decisionVariable: 'h' } }).resultVariable, 'v');
  assert.match(buildDecideRequest({ prompt: p, customHeaders: { decisionVariable: 'a.b' } }).error, /plain variable name/);
});

test('buildDecideRequest: a missing, non-JSON or oversized prompt is an error', () => {
  assert.match(buildDecideRequest({ prompt: undefined }).error, /no prompt/);
  assert.match(buildDecideRequest({ prompt: 'Decide things.' }).error, /not JSON/);
  assert.match(buildDecideRequest({ prompt: '[1]' }).error, /JSON object/);
  assert.match(buildDecideRequest({ prompt: JSON.stringify({ ...QUESTIONS, stateVariables: 'a' }) }).error, /list of variable names/);
  assert.match(buildDecideRequest({ prompt: JSON.stringify(QUESTIONS), variables: { big: 'x'.repeat(800 * 1024) } }).error, /limit/);
});

test('decideArgs appends --model unless the args choose one, then --decide -', () => {
  assert.deepEqual(decideArgs([], 'github-copilot/gpt-6-luna-decisions'), ['--model', 'github-copilot/gpt-6-luna-decisions', '--decide', '-']);
  assert.deepEqual(decideArgs(['-m', 'x'], 'y'), ['-m', 'x', '--decide', '-']);
  assert.deepEqual(decideArgs(['--config', 'c.toml'], ''), ['--config', 'c.toml', '--decide', '-']);
});

test('interpretDecideRun maps exit codes to settlements', () => {
  const ok = interpretDecideRun({ exitCode: 0, stdout: 'noise\n{"answers":{"team":{"type":"choice","choice":"billing"}},"attempts":1,"model":"m"}\n' }, 'd');
  assert.deepEqual(ok, { kind: 'complete', variables: { d: { answers: { team: { type: 'choice', choice: 'billing' } }, model: 'm', attempts: 1 } } });

  const noAnswers = interpretDecideRun({ exitCode: 0, stdout: 'hello' });
  assert.equal(noAnswers.kind, 'fail');
  assert.equal(noAnswers.retryable, true);

  const failed = interpretDecideRun({ exitCode: 1, stdout: '{"error":"HTTP 503"}\n', stderr: 'nano-coder: --decide: HTTP 503' });
  assert.deepEqual(failed, { kind: 'fail', retryable: true, message: 'decision failed (exit 1): HTTP 503' });

  const invalid = interpretDecideRun({ exitCode: 2, stdout: '', stderr: 'nano-coder: --decide: question "x": `type` must be …' });
  assert.equal(invalid.retryable, false);
  assert.match(invalid.message, /^invalid decision input: .*`type` must be/);

  assert.equal(interpretDecideRun({ exitCode: null, error: 'timed out after 5ms' }).retryable, true);
});

// A stub harness: echoes its argv and stdin back as the answers, or exits with
// the code in STUB_EXIT.
function withStub(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'decide-stub-'));
  const stub = join(dir, 'nano-coder-stub');
  writeFileSync(stub, `#!/bin/sh
input=$(cat)
printf '%s' "$input" > "${dir}/stdin.json"
printf '%s\\n' "$*" > "${dir}/argv.txt"
pwd -P > "${dir}/cwd.txt"
case "\${STUB_EXIT:-0}" in
  0) echo '{"answers":{"team":{"type":"choice","choice":"billing","confidence":0.9}},"attempts":1,"model":"stub/m"}' ;;
  1) echo '{"error":"provider down"}'; echo 'nano-coder: --decide: provider down' >&2; exit 1 ;;
  2) echo 'nano-coder: --decide: bad questions' >&2; exit 2 ;;
esac
`);
  chmodSync(stub, 0o755);
  return Promise.resolve(fn({ dir, stub })).finally(() => rmSync(dir, { recursive: true, force: true }));
}

const job = (vars = {}) => ({ type: 'decider:route', jobKey: '1', retries: 3, variables: { ticket: 'charged twice', ...vars }, customHeaders: {} });
const profile = (stub) => ({ name: 'd', rank: 'decider', command: stub, args: [], model: 'github-copilot/gpt-6-luna-decisions', capabilities: ['route'] });
const envelope = { task: { prompt: JSON.stringify(QUESTIONS) } };

test('runDecideJob completes with the answers under the decision variable', () => withStub(async ({ dir, stub }) => {
  const s = await runDecideJob(profile(stub), job(), { envelope, idleTimeoutMs: 10_000 });
  assert.equal(s.kind, 'complete');
  assert.equal(s.variables.decision.answers.team.choice, 'billing');
  assert.equal(readFileSync(join(dir, 'argv.txt'), 'utf8').trim(), '--model github-copilot/gpt-6-luna-decisions --decide -');
  const sent = JSON.parse(readFileSync(join(dir, 'stdin.json'), 'utf8'));
  assert.deepEqual(sent.state, { ticket: 'charged twice' });
}));

test('runDecideJob runs the harness in opts.cwd (#560 sweep corroboration)', () => withStub(async ({ dir, stub }) => {
  const cwd = mkdtempSync(join(tmpdir(), 'decide-cwd-'));
  try {
    const s = await runDecideJob(profile(stub), job(), { envelope, cwd, idleTimeoutMs: 10_000 });
    assert.equal(s.kind, 'complete');
    assert.equal(readFileSync(join(dir, 'cwd.txt'), 'utf8').trim(), realpathSync(cwd));
  } finally { rmSync(cwd, { recursive: true, force: true }); }
}));

test('runDecideJob: exit 1 is retryable, exit 2 and bad input are not', () => withStub(async ({ stub }) => {
  const prev = process.env.STUB_EXIT;
  try {
    process.env.STUB_EXIT = '1';
    const s1 = await runDecideJob(profile(stub), job(), { envelope });
    assert.deepEqual(s1, { kind: 'fail', fail: { errorMessage: 'decision failed (exit 1): provider down', retries: 2, retryBackOff: 15_000 } });
    process.env.STUB_EXIT = '2';
    const s2 = await runDecideJob(profile(stub), job(), { envelope });
    assert.equal(s2.fail.retries, 0);
    assert.match(s2.fail.errorMessage, /bad questions/);
  } finally {
    if (prev === undefined) delete process.env.STUB_EXIT; else process.env.STUB_EXIT = prev;
  }
  const s3 = await runDecideJob(profile(stub), job(), { envelope: { task: { prompt: 'not json' } } });
  assert.equal(s3.fail.retries, 0);
}));

// --auto: decision tasks (io.nanobpm.agentTask.protocol=decide) go only to
// decide workers, and decide workers take nothing else.
import { scanAgentTaskLeaves, readDeployedAgentJobTypes, resolveAutoJobTypes } from './c8ctl-plugin.js';
import { demand } from './agentic.mjs';

const AUTO_XML = `<?xml version="1.0"?><bpmn:definitions xmlns:bpmn="http://x" xmlns:zeebe="http://y"><bpmn:process id="app" isExecutable="true">
<bpmn:serviceTask id="plan"><bpmn:extensionElements><zeebe:taskDefinition type="senior:plan" /><zeebe:agentDefinition agentType="external" /></bpmn:extensionElements></bpmn:serviceTask>
<bpmn:serviceTask id="route"><bpmn:extensionElements><zeebe:taskDefinition type="decider:route" /><zeebe:agentDefinition agentType="external" /><zeebe:properties><zeebe:property name="io.nanobpm.agentTask.protocol" value="decide" /></zeebe:properties></bpmn:extensionElements></bpmn:serviceTask>
<bpmn:serviceTask id="inert"><bpmn:extensionElements><zeebe:taskDefinition type="decider:inert" /><zeebe:agentDefinition agentType="external" /><!-- <zeebe:property name="io.nanobpm.agentTask.protocol" value="decide" /> --></bpmn:extensionElements></bpmn:serviceTask>
</bpmn:process></bpmn:definitions>`;
const types = (protocol) => scanAgentTaskLeaves(AUTO_XML, demand.scanTaskDefinitions, protocol === undefined ? undefined : { protocol }).map((l) => l.taskType);
const memReader = { searchProcessDefinitionKeys: async () => ['1'], getProcessDefinitionXml: async () => AUTO_XML };

test('--auto: a decide worker serves only decision tasks; other workers skip them', async () => {
  assert.deepEqual(types('decide'), ['decider:route']);
  assert.deepEqual(types('pipe'), ['senior:plan', 'decider:inert'], 'a commented-out marker does not count');
  assert.deepEqual(types('acp'), ['senior:plan', 'decider:inert']);
  assert.deepEqual(types(undefined), ['senior:plan', 'decider:route', 'decider:inert'], 'no protocol: unfiltered');
  assert.deepEqual(await readDeployedAgentJobTypes(memReader, { protocol: 'decide' }), ['decider:route']);
  assert.deepEqual(await resolveAutoJobTypes({ readerFactory: async () => memReader, protocol: 'pipe', timeoutMs: 0 }), ['senior:plan', 'decider:inert']);
});

test('runDecideJob strips host GitHub credentials from the harness env (#470)', () => withStub(async ({ dir, stub }) => {
  const keys = ['GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'NANO_GH_BROKER'];
  const prev = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  writeFileSync(stub, `#!/bin/sh\ncat >/dev/null\nenv > "${dir}/env.txt"\necho '{"answers":{},"attempts":1}'\n`);
  chmodSync(stub, 0o755);
  try {
    delete process.env.NANO_GH_BROKER;
    process.env.GITHUB_TOKEN = 'ghp_decideleak1111111111';
    process.env.GH_TOKEN = 'ghp_decideleak2222222222';
    process.env.GITHUB_PAT = 'ghp_decideleak3333333333';
    const s = await runDecideJob(profile(stub), job(), { envelope, env: { COPY: 'ghp_decideleak1111111111' } });
    assert.equal(s.kind, 'complete');
    const env = readFileSync(join(dir, 'env.txt'), 'utf8');
    assert.doesNotMatch(env, /ghp_decideleak/);
    assert.doesNotMatch(env, /^(GITHUB_TOKEN|GH_TOKEN|GITHUB_PAT|COPY)=/m);
  } finally {
    for (const k of keys) { if (prev[k] === undefined) delete process.env[k]; else process.env[k] = prev[k]; }
  }
}));

test('runDecideJob strips a custom authRef and credentials supplied only via env/profile (#470 review)', () => withStub(async ({ dir, stub }) => {
  const keys = ['GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'NANO_GH_BROKER', 'MY_REPO_TOKEN'];
  const prev = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  writeFileSync(stub, `#!/bin/sh\ncat >/dev/null\nenv > "${dir}/env.txt"\necho '{"answers":{},"attempts":1}'\n`);
  chmodSync(stub, 0o755);
  try {
    for (const k of keys) delete process.env[k];
    const env2 = { ...envelope, repository: { provider: 'github', url: 'https://github.com/o/r.git', authRef: 'MY_REPO_TOKEN' } };
    const p = { ...profile(stub), env: { GH_PAT: 'ghp_profileleak77777777', ALIAS2: 'ghp_profileleak77777777' } };
    const s = await runDecideJob(p, job(), { envelope: env2, env: { MY_REPO_TOKEN: 'ghp_customref55555555', GITHUB_PAT: 'ghp_envonly66666666', COPY: 'ghp_envonly66666666' } });
    assert.equal(s.kind, 'complete');
    const out = readFileSync(join(dir, 'env.txt'), 'utf8');
    assert.doesNotMatch(out, /ghp_(customref|envonly|profileleak)/);
  } finally {
    for (const k of keys) { if (prev[k] === undefined) delete process.env[k]; else process.env[k] = prev[k]; }
  }
}));

test('runDecideJob: an overridden work-env credential aliased elsewhere is still scrubbed (#470 review r3)', () => withStub(async ({ dir, stub }) => {
  const keys = ['GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'NANO_GH_BROKER'];
  const prev = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  writeFileSync(stub, `#!/bin/sh\ncat >/dev/null\nenv > "${dir}/env.txt"\necho '{"answers":{},"attempts":1}'\n`);
  chmodSync(stub, 0o755);
  try {
    for (const k of keys) delete process.env[k];
    // work --env GITHUB_PAT=A --env COPY=A, then setup.env GITHUB_PAT=B: the merged env only shows B.
    const s = await runDecideJob(profile(stub), job(), {
      envelope,
      credentialEnvLayers: [{ GITHUB_PAT: 'ghp_workvalueAAAAAAAA', COPY: 'ghp_workvalueAAAAAAAA' }, { GITHUB_PAT: 'ghp_setupvalueBBBBBBB' }],
      env: { GITHUB_PAT: 'ghp_setupvalueBBBBBBB', COPY: 'ghp_workvalueAAAAAAAA' },
    });
    assert.equal(s.kind, 'complete');
    const out = readFileSync(join(dir, 'env.txt'), 'utf8');
    assert.doesNotMatch(out, /ghp_(workvalue|setupvalue)/);
  } finally {
    for (const k of keys) { if (prev[k] === undefined) delete process.env[k]; else process.env[k] = prev[k]; }
  }
}));

test('interpretDecideRun masks diagnostics before truncating them (#509)', () => {
  const tok = 'ghp_' + 'A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8';
  // The token straddles the 1500-char tail cut: masking after the cut would leak a fragment.
  const stderr = `x token ${tok}` + ' '.repeat(1500 - 20);
  const r = interpretDecideRun({ exitCode: 1, stdout: '', stderr });
  assert.ok(!r.message.includes(tok.slice(10)), r.message);
  const known = 'Zq9-known-secret-value-77';
  const r2 = interpretDecideRun({ exitCode: 2, stdout: `{"error":"bad ${known}"}`, stderr: '' }, 'd', { secretValues: [known] });
  assert.ok(!r2.message.includes(known), r2.message);
  const r3 = interpretDecideRun({ exitCode: 0, stdout: `no answers ${tok}` });
  assert.ok(!r3.message.includes(tok), r3.message);
});

test('interpretDecideRun masks with the shared job masker before cutting (#509)', () => {
  const masker = createSecretMasker({ values: ['ordinary-resolved-secret-xyz'] });
  const r = interpretDecideRun({ exitCode: 1, stderr: `${'x'.repeat(1490)}ordinary-resolved-secret-xyz` }, 'd', { masker });
  assert.ok(!r.message.includes('ordinary-resolved'));
  assert.ok(masker.total() > 0);
});

test('interpretDecideRun masks edge fragments of truncated captures (#509 review)', () => {
  const known = 'Zq9-known-secret-value-77';
  const r = interpretDecideRun({ exitCode: 1, stdout: '', stderr: `boom ${known.slice(0, 12)}`, stderrTruncated: true }, 'd', { secretValues: [known] });
  assert.ok(!r.message.includes(known.slice(0, 12)), r.message);
  const r2 = interpretDecideRun({ exitCode: 0, stdout: `${known.slice(-12)} no answers`, truncated: true }, 'd', { secretValues: [known] });
  assert.ok(!r2.message.includes(known.slice(-12)), r2.message);
});

// #299 (review on PR 671): every decision-failure log line carries the runtime tag.
test('runDecideJob: failure log lines carry the runtime tag', () => withStub(async ({ stub }) => {
  const prev = process.env.STUB_EXIT;
  const lines = [];
  const logger = { info() {}, warn: (m) => lines.push(m), error: (m) => lines.push(m) };
  const TAG = '[c8ctl-plugin-nano@9.9.9]';
  try {
    process.env.STUB_EXIT = '1';
    await runDecideJob(profile(stub), job(), { envelope, logger, runtimeTag: TAG });
  } finally {
    if (prev === undefined) delete process.env.STUB_EXIT; else process.env.STUB_EXIT = prev;
  }
  await runDecideJob(profile(stub), job(), { envelope: { task: { prompt: 'not json' } }, logger, runtimeTag: TAG });
  assert.equal(lines.length, 2);
  for (const l of lines) assert.ok(l.endsWith(TAG), l);
}));
