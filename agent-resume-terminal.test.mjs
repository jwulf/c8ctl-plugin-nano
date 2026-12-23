// Issue #250: reactivating a TERMINAL (finished) AgentInstance must not re-run the agent.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readPriorTranscript, resolveEffectiveEnvelope, isTerminalAgentInstanceStatus } from './agent-resume.mjs';

const work = { historyType: 'MESSAGE', role: 'ASSISTANT', content: [{ type: 'text', text: 'prior work here' }] };
const camundaWith = (status) => ({
  searchAgentInstances: async () => ({ items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-1', status, history: [work] }] }),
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
  const camunda = {
    searchAgentInstances: async () => ({ items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-2', status: 'COMPLETED' }] }),
    searchAgentInstanceHistory: async () => { historyCalls++; throw new Error('boom'); },
  };
  const got = await readPriorTranscript({ camunda, job, env: {} });
  assert.equal(got?.terminal, true);
  assert.equal(got.agentInstanceKey, 'ai-2');
  assert.equal(historyCalls, 0);
});
