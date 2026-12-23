// @ts-check
// Issue #250: reactivating a TERMINAL (finished) AgentInstance must not re-run the agent.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readPriorTranscript, resolveEffectiveEnvelope, isTerminalAgentInstanceStatus } from './agent-resume.mjs';
import { sdkFake } from './test-support/sdk-fake.mjs';

const work = { historyType: 'MESSAGE', role: 'ASSISTANT', content: [{ type: 'text', text: 'prior work here' }] };
const camundaWith = (status) => sdkFake({
  searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-1', status, history: [work] }] }),
});
const job = { elementInstanceKey: '42', leaseToken: 'L', jobKey: '9' };
const envelope = { task: { prompt: 'do the thing' } };

test('isTerminalAgentInstanceStatus: finished statuses only', () => {
  for (const s of ['IDLE', 'COMPLETED', 'completed', 'TERMINATED', 'CANCELED']) assert.ok(isTerminalAgentInstanceStatus(s), s);
  for (const s of ['ACTIVE', 'RUNNING', 'FAILED', '', null, undefined]) assert.ok(!isTerminalAgentInstanceStatus(s), String(s));
});

test('readPriorTranscript: a COMPLETED instance is reported terminal, not resumable', async () => {
  const got = await readPriorTranscript({ camunda: camundaWith('COMPLETED'), job, env: {} });
  assert.equal(got.terminal, true);
  assert.equal(got.status, 'COMPLETED');
  assert.equal(got.agentInstanceKey, 'ai-1');
});

test('readPriorTranscript: a non-terminal instance still resumes', async () => {
  const got = await readPriorTranscript({ camunda: camundaWith('ACTIVE'), job, env: {} });
  assert.ok(!got.terminal);
  assert.ok(got.text.includes('prior work here'));
});

test('readPriorTranscript: NANO_AGENT_RESUME_TERMINAL=rerun restores the old behaviour', async () => {
  const got = await readPriorTranscript({ camunda: camundaWith('IDLE'), job, env: { NANO_AGENT_RESUME_TERMINAL: 'rerun' } });
  assert.ok(!got.terminal);
});

test('resolveEffectiveEnvelope: terminal prior instance is not seeded and is flagged', async () => {
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda: camundaWith('IDLE'), env: {} });
  assert.equal(out.resumed, false);
  assert.equal(out.envelope, envelope);
  assert.deepEqual(out.terminal, { status: 'IDLE', agentInstanceKey: 'ai-1' });
});

test('readPriorTranscript: terminal status wins even when the history fetch fails (no embedded history)', async () => {
  let historyCalls = 0;
  const camunda = sdkFake({
    searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-2', status: 'COMPLETED' }] }),
    searchAgentInstanceHistory: async () => { historyCalls++; throw new Error('boom'); },
  });
  const got = await readPriorTranscript({ camunda, job, env: {} });
  assert.equal(got?.terminal, true);
  assert.equal(got.agentInstanceKey, 'ai-2');
  assert.equal(historyCalls, 0);
});

test('resolveEffectiveEnvelope: terminal detection still runs when the producer is unavailable', async () => {
  const read = async () => ({ terminal: true, status: 'COMPLETED', agentInstanceKey: 'ai-1', historyCount: 1 });
  const got = await resolveEffectiveEnvelope({ envelope, job, producerUnavailable: true, env: {}, readPrior: read });
  assert.equal(got.terminal.status, 'COMPLETED');
  assert.equal(got.resumed, false);
});

test('resolveEffectiveEnvelope: an unavailable producer still never SEEDS a non-terminal transcript', async () => {
  const read = async () => ({ text: 'prior', historyCount: 1 });
  const got = await resolveEffectiveEnvelope({ envelope, job, producerUnavailable: true, env: {}, readPrior: read });
  assert.equal(got.resumed, false);
  assert.equal(got.envelope, envelope);
});

test('workAgent terminal branch is pinned at the source: no spawn, abort recheck before settle, retries 0', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const start = src.indexOf('if (resumed.terminal) {');
  assert.ok(start > 0);
  const block = src.slice(start, src.indexOf('effectiveEnvelope = resumed.envelope;', start));
  assert.match(block, /if \(abortSignal\?\.aborted\) return;[\s\S]*failProvisioningJob\(settleJob, \{[^}]*retries: 0/);
  assert.match(block, /return await failProvisioningJob\(/, "settled via failProvisioningJob so a rejected fail keeps retries 0 (not job.retries - 1)");
  assert.doesNotMatch(block, /settleJob\.fail\(/);
  assert.doesNotMatch(block, /runAgentJob\(|\bspawn\w*\(/);
  assert.ok(src.indexOf('runAgentJob(', start) > start, 'harness spawn comes only after the terminal branch');
});

test('readPriorTranscript: IDLE on a multi-element instance is NOT terminal for this element (sibling run)', async () => {
  const camunda = sdkFake({ searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['41', '42'], agentInstanceKey: 'ai-3', status: 'IDLE', history: [work] }] }) });
  const got = await readPriorTranscript({ camunda, job, env: {} });
  assert.ok(!got?.terminal, 'not reported terminal (job is resumed or cold-run, never failed)');
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda, env: {} });
  assert.ok(!out.terminal);
});

test('readPriorTranscript: COMPLETED on a multi-element instance is still terminal', async () => {
  const camunda = sdkFake({ searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['41', '42'], agentInstanceKey: 'ai-4', status: 'COMPLETED', history: [work] }] }) });
  const got = await readPriorTranscript({ camunda, job, env: {} });
  assert.equal(got?.terminal, true);
});

// Issue #250 (review): a FAILED status lookup on an ADOPTED (409) instance is status
// UNKNOWN, not "absent" — never cold-run it.
const failingCamunda = () => sdkFake({ searchAgentInstances: async () => { throw new Error('503 unavailable'); } });

test('readPriorTranscript: a failed lookup is reported (reportFailure) and stays null by default', async () => {
  assert.equal(await readPriorTranscript({ camunda: failingCamunda(), job, env: {} }), null);
  const got = await readPriorTranscript({ camunda: failingCamunda(), job, env: {}, reportFailure: true });
  assert.equal(got?.lookupFailed, true);
});

test('resolveEffectiveEnvelope: adopted instance + failed lookup => statusUnknown, never a cold run', async () => {
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda: failingCamunda(), priorInstanceKnown: true, env: {} });
  assert.ok(out.statusUnknown);
  assert.equal(out.resumed, false);
});

test('resolveEffectiveEnvelope: adopted instance + read timeout/throw => statusUnknown', async () => {
  const readPrior = async () => { throw new Error('timeout'); };
  const out = await resolveEffectiveEnvelope({ envelope, job, priorInstanceKnown: true, env: {}, readPrior });
  assert.ok(out.statusUnknown);
});

test('resolveEffectiveEnvelope: failed lookup without a known instance still cold-runs', async () => {
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda: failingCamunda(), env: {} });
  assert.ok(!out.statusUnknown);
  assert.equal(out.envelope, envelope);
});

test('resolveEffectiveEnvelope: a lookup that answers empty is absent, not unknown', async () => {
  const camunda = sdkFake({ searchAgentInstances: async () => /** @type {any} */ ({ items: [] }) });
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda, priorInstanceKnown: true, env: {} });
  assert.ok(!out.statusUnknown);
});

test('workAgent statusUnknown branch sheds retryably before any spawn', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const start = src.indexOf('if (resumed.statusUnknown) {');
  assert.ok(start > 0);
  const block = src.slice(start, src.indexOf('if (resumed.terminal) {', start));
  assert.match(block, /return await failProvisioningJob\(settleJob, \{ errorMessage: msg, retries, retryBackOff/);
  assert.doesNotMatch(block, /runAgentJob\(/);
  assert.match(src.slice(src.indexOf('const priorInstanceKnown'), start), /isPriorInstanceKnown\(agentInstanceProducer\)/);
});

test('readPriorTranscript: a known nonterminal status survives a history-fetch failure (no lookupFailed)', async () => {
  let historyCalls = 0;
  const camunda = sdkFake({
    searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-5', status: 'THINKING' }] }),
    searchAgentInstanceHistory: async () => { historyCalls++; throw new Error('history page cap exceeded'); },
  });
  const got = await readPriorTranscript({ camunda, job, env: {}, reportFailure: true });
  assert.ok(historyCalls > 0);
  assert.equal(got, null);
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda, env: {}, priorInstanceKnown: true });
  assert.ok(!out.statusUnknown, 'a read status must not be reported unknown');
  assert.equal(out.resumed, false);
});

test('workAgent: retry-preserving sheds go through failProvisioningJob, never a raw settleJob.fail', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  assert.equal(/settleJob\.fail\(\{[^\n]*retries, retryBackOff: 30_000/.test(src), false);
});

test('readPriorTranscript: a shared (multi-element) IDLE status survives a history-fetch failure (no lookupFailed)', async () => {
  const camunda = sdkFake({
    searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['42', '43'], agentInstanceKey: 'ai-6', status: 'IDLE' }] }),
    searchAgentInstanceHistory: async () => { throw new Error('history page cap exceeded'); },
  });
  const got = await readPriorTranscript({ camunda, job, env: {}, reportFailure: true });
  assert.equal(got, null);
  const out = await resolveEffectiveEnvelope({ envelope, job, camunda, env: {}, priorInstanceKnown: true });
  assert.ok(!out.statusUnknown, 'a read shared IDLE must not be reported unknown');
  assert.ok(!out.terminal);
});

test('isPriorInstanceKnown: an adopt or an unparsed 409 conflict is a known prior instance (#250)', async () => {
  const { isPriorInstanceKnown } = await import('./agent-resume.mjs');
  assert.equal(isPriorInstanceKnown({ adopted: true, permanentlyRejected: null }), true);
  assert.equal(isPriorInstanceKnown({ adopted: false, permanentlyRejected: 409 }), true);
  assert.equal(isPriorInstanceKnown({ adopted: false, permanentlyRejected: 404 }), false);
  assert.equal(isPriorInstanceKnown({ adopted: false, permanentlyRejected: 400 }), false);
  assert.equal(isPriorInstanceKnown({ adopted: false, permanentlyRejected: null }), false);
  assert.equal(isPriorInstanceKnown(null), false);
});

test('readPriorTranscript: a matched status survives a history read that outlives the deadline (#250)', async () => {
  const mk = (status) => sdkFake({
    searchAgentInstances: async () => /** @type {any} */ ({ items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-6', status }] }),
    searchAgentInstanceHistory: () => new Promise(() => {}),
  });
  const got = await readPriorTranscript({ camunda: mk('THINKING'), job, env: {}, reportFailure: true, readTimeoutMs: 50 });
  assert.equal(got, null, 'a known nonterminal status degrades to the cold run, never lookupFailed');
  const term = await readPriorTranscript({ camunda: mk('COMPLETED'), job, env: {}, reportFailure: true, readTimeoutMs: 50 });
  assert.equal(term?.terminal, true);
  // Search itself hanging is still unknown.
  const hung = sdkFake({ searchAgentInstances: () => new Promise(() => {}) });
  const unk = await readPriorTranscript({ camunda: hung, job, env: {}, reportFailure: true, readTimeoutMs: 50 });
  assert.equal(unk?.lookupFailed, true);
});
