// @ts-check
// Tests for the engine-native AgentInstance / AgentHistory producer (issue #194).
//
// Deterministic, dependency-injected: a fake SDK client records every
// createAgentInstance / updateAgentInstance call so we can assert the exact wire
// shapes the host `@camunda8/orchestration-cluster-api` client receives, without a
// live engine. A couple of tests exercise the REAL `@nanobpm/agentic` ACP classifier
// on real `session/update` shapes to prove the translation, not just the plumbing.

import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  createAgentInstanceProducer,
  isExternalAgentJob,
  deriveAgentDefinition,
  deriveLimits,
  inferProvider,
  describeSdkError,
  leaseTokenLabel,
  activationNamespace,
  buildProvenanceContent,
  PROVENANCE_KIND,
  buildPlanContent,
  PLAN_KIND,
  PLAN_OBJECT_CAP_CHARS,
  isPermanentCreateStatus,
  parseAssociatedInstanceKey,
} from './agent-instance.mjs';
import { sdkFake } from './test-support/sdk-fake.mjs';

// A logger that records every line per level so observability assertions (#229)
// can inspect exactly what the producer emitted.
function recordingLogger() {
  const lines = { info: [], warn: [], debug: [] };
  return {
    info: (m) => lines.info.push(String(m)),
    warn: (m) => lines.warn.push(String(m)),
    debug: (m) => lines.debug.push(String(m)),
    lines,
  };
}

// A fake SDK client that records calls and returns a fixed agentInstanceKey.
//
// `enforceContract` mimics the engine's request-model validation of the two
// invariants that matter here — every history item's loopIteration is a positive
// int32 (`LoopIterationId` min 1) — so a body that violates the contract is
// rejected with the same HTTP 400 the live engine returns, rather than silently
// accepted by a permissive mock.
function fakeClient({
  createResult = { agentInstanceKey: 'AGENT-1' },
  failCreate = false,
  failCreateTimes = 0,
  noKeyTimes = 0,
  createError = null,
  enforceContract = false,
} = {}) {
  const calls = { create: [], update: [] };
  const validate = (req) => {
    if (!enforceContract) return;
    for (const item of req.history ?? []) {
      if (!(Number.isInteger(item.loopIteration) && item.loopIteration >= 1)) {
        throw new Error(
          `HTTP 400: body.history[].loop_iteration: Validation error: range [min:1, value:${item.loopIteration}]`,
        );
      }
    }
  };
  return sdkFake({
    calls,
    createAgentInstance: async (req) => {
      calls.create.push(req);
      if (failCreate) throw createError || new Error('stale lease');
      if (calls.create.length <= failCreateTimes) throw createError || new Error('stale lease');
      // A resolved-but-keyless response for the next `noKeyTimes` attempts: the create
      // succeeds at the transport layer but carries no agentInstanceKey.
      if (calls.create.length <= failCreateTimes + noKeyTimes) return {};
      validate(req);
      return createResult;
    },
    updateAgentInstance: async (req) => {
      calls.update.push(req);
      // Mirror the engine: a successful append echoes the created history entries
      // (the append boundary is one turn per call). A status-only update carries no
      // history, so nothing is created. Tests that model a deduplicated append
      // override this to return an EMPTY createdHistory.
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
}

const EXTERNAL_JOB = {
  jobKey: '13954',
  type: 'senior:feature',
  leaseToken: 'FENCE99001',
  elementInstanceKey: 'EIK-7',
  elementId: 'agent-task',
  processInstanceKey: '13951',
};

const PROFILE = { name: 'copilot', model: 'Opus 4.8', rank: 'senior' };
const ENVELOPE = { task: { prompt: 'You are a helpful engineering agent.' } };

// #247: the per-activation historyItemId namespace for the shared EXTERNAL_JOB fixture.
const NS = activationNamespace(EXTERNAL_JOB);

// A fixed clock so producedAt is deterministic.
const FIXED = Date.parse('2026-02-03T04:05:06.000Z');
const now = () => FIXED;

const nullLogger = { info() {}, warn() {}, debug() {} };

function makeProducer(client, overrides = {}) {
  return createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
    ...overrides,
  });
}

// A deterministic replacement for setTimeout for the producer's bounded-call / create
// retirement timers (issue #230): instead of arming a real wall-clock timer, it records
// the pending deadline callbacks so a test can FIRE them on demand — no scheduler-timing
// sleeps. `clearTimeout(id)` on the returned object is a harmless no-op, and firing a
// deadline whose promise already settled resolves/rejects an already-settled promise (a
// no-op), so `fire()` may safely flush every pending deadline.
function makeManualTimer() {
  let pending = [];
  const setTimer = (fn) => {
    const entry = { fn };
    pending.push(entry);
    return entry;
  };
  // Fire every currently-pending deadline, then let the resulting microtasks (the
  // settleWithin/callWithin `.then` that drives retirement) run to completion.
  setTimer.fire = async () => {
    const batch = pending;
    pending = [];
    for (const e of batch) e.fn();
    await new Promise((r) => setImmediate(r));
  };
  return setTimer;
}

// ---------------------------------------------------------------------------
// Detection + definition derivation
// ---------------------------------------------------------------------------

test('isExternalAgentJob requires both a lease token and an elementInstanceKey', () => {
  assert.equal(isExternalAgentJob(EXTERNAL_JOB), true);
  assert.equal(isExternalAgentJob({ ...EXTERNAL_JOB, leaseToken: undefined }), false);
  assert.equal(isExternalAgentJob({ ...EXTERNAL_JOB, leaseToken: '' }), false);
  assert.equal(isExternalAgentJob({ ...EXTERNAL_JOB, elementInstanceKey: undefined }), false);
  assert.equal(isExternalAgentJob({ jobKey: '1', type: 't' }), false);
  assert.equal(isExternalAgentJob(null), false);
});

test('deriveAgentDefinition seeds model from the profile, infers the provider, and takes systemPrompt from the task', () => {
  const def = deriveAgentDefinition({ profile: PROFILE, envelope: ENVELOPE });
  assert.equal(def.model, 'Opus 4.8');
  assert.equal(def.provider, 'anthropic');
  assert.equal(def.systemPrompt, 'You are a helpful engineering agent.');
});

test('inferProvider maps common model families', () => {
  assert.equal(inferProvider('gpt-4o'), 'openai');
  assert.equal(inferProvider('claude-opus'), 'anthropic');
  assert.equal(inferProvider('gemini-2.0'), 'google');
  assert.equal(inferProvider('something-else'), 'unknown');
});

test('deriveLimits maps task.maxIterations to maxModelCalls, else undefined', () => {
  assert.deepEqual(deriveLimits({ task: { maxIterations: 5 } }), { maxModelCalls: 5, maxToolCalls: -1, maxTokens: -1 });
  assert.equal(deriveLimits({ task: {} }), undefined);
  assert.equal(deriveLimits({}), undefined);
});

// ---------------------------------------------------------------------------
// activate() — mint exactly one AgentInstance, lease-gated
// ---------------------------------------------------------------------------

test('activate mints exactly one AgentInstance, lease-gated, with an opening CONFIGURATION turn', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  const ok = await p.activate();
  assert.equal(ok, true);
  assert.equal(p.agentInstanceKey, 'AGENT-1');
  assert.equal(client.calls.create.length, 1);
  const req = client.calls.create[0];
  // Lease-gated on the activated job.
  assert.equal(req.elementInstanceKey, 'EIK-7');
  assert.equal(req.jobKey, '13954');
  assert.equal(req.jobLeaseToken, 'FENCE99001');
  // Opening CONFIGURATION turn carries the concrete runtime definition.
  assert.equal(req.history.length, 1);
  const cfg = req.history[0];
  assert.equal(cfg.role, 'CONFIGURATION');
  assert.equal(cfg.loopIteration, 1);
  assert.equal(cfg.model, 'Opus 4.8');
  assert.equal(cfg.provider, 'anthropic');
  assert.deepEqual(cfg.systemPrompt, [{ contentType: 'TEXT', text: 'You are a helpful engineering agent.' }]);
  assert.equal(cfg.producedAt, '2026-02-03T04:05:06.000Z');
  // A stable, element-instance-scoped historyItemId so a reactivation dedups it.
  assert.equal(cfg.historyItemId, 'configuration:EIK-7');
});

test('the opening CONFIGURATION turn satisfies the engine loopIteration contract (min 1) — create is not 400-rejected', async () => {
  // Regression for issue #218: a CONFIGURATION turn with loopIteration 0 violates
  // the engine's LoopIterationId contract (positive int32), so createAgentInstance
  // is rejected HTTP 400 and no durable transcript is ever written. The
  // contract-enforcing client rejects any sub-1 loopIteration exactly as the engine
  // does; activate() must still mint the instance.
  const client = fakeClient({ enforceContract: true });
  const p = makeProducer(client);
  const ok = await p.activate();
  assert.equal(ok, true);
  assert.equal(p.agentInstanceKey, 'AGENT-1');
  assert.equal(client.calls.create.length, 1);
  assert.ok(
    client.calls.create[0].history.every((h) => Number.isInteger(h.loopIteration) && h.loopIteration >= 1),
    'every created history item must carry a positive int32 loopIteration',
  );
});

test('activate is idempotent within a single producer (never mints twice)', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  await p.activate();
  assert.equal(client.calls.create.length, 1);
});

test('a reactivation reuses the same elementInstanceKey correlation and a stable CONFIGURATION id', async () => {
  const client = fakeClient();
  // Two separate producers for the SAME element instance (an ask-a-question loop
  // re-dispatch). Both correlate on the same elementInstanceKey and emit the same
  // config historyItemId, so the engine folds them into ONE instance (dedup).
  const a = makeProducer(fakeClient());
  await a.activate();
  const p = makeProducer(client);
  await p.activate();
  assert.equal(client.calls.create[0].elementInstanceKey, 'EIK-7');
  assert.equal(client.calls.create[0].history[0].historyItemId, 'configuration:EIK-7');
});

test('activate omits systemPrompt when the task carries no prompt', async () => {
  const client = fakeClient();
  const p = makeProducer(client, { envelope: { task: {} } });
  await p.activate();
  assert.equal('systemPrompt' in client.calls.create[0].history[0], false);
});

// ---------------------------------------------------------------------------
// #243: durable-transcript provenance (agent name, nano runtime/supervisor version,
// best-effort agent-CLI version) rides a parity-safe OBJECT content block.
// ---------------------------------------------------------------------------

test('buildProvenanceContent packs identity + diagnostics into a marked OBJECT content block', () => {
  const c = buildProvenanceContent({
    profile: { name: 'copilot' },
    runtimeVersion: '0.1.7',
    agentCliVersion: '1.2.3',
    host: 'engine-host',
    pid: 4242,
  });
  assert.equal(c.contentType, 'OBJECT');
  assert.deepEqual(c.object, {
    kind: PROVENANCE_KIND,
    agentName: 'copilot',
    runtimeVersion: '0.1.7',
    agentCliVersion: '1.2.3',
    host: 'engine-host',
    pid: 4242,
  });
});

test('buildProvenanceContent omits blank fields and returns null when no identity is present', () => {
  // A blank agentCliVersion / runtimeVersion drops its field but identity remains.
  const c = buildProvenanceContent({ profile: { name: 'copilot' }, runtimeVersion: '', agentCliVersion: '' });
  assert.deepEqual(Object.keys(c.object).sort(), ['agentName', 'kind']);
  // host/pid alone (no agent/runtime/cli identity) is diagnostics-only → no block.
  assert.equal(buildProvenanceContent({ host: 'engine-host', pid: 4242 }), null);
  assert.equal(buildProvenanceContent({ profile: {} }), null);
  assert.equal(buildProvenanceContent(), null);
});

test('the opening CONFIGURATION turn carries the provenance OBJECT content (parity-safe carrier)', async () => {
  const client = fakeClient();
  const p = makeProducer(client, { runtimeVersion: '0.1.7', agentCliVersion: '9.9.9', host: 'engine-host', pid: 4242 });
  await p.activate();
  const cfg = client.calls.create[0].history[0];
  assert.equal(cfg.role, 'CONFIGURATION');
  // The Camunda-pinned definition fields are untouched...
  assert.equal(cfg.model, 'Opus 4.8');
  assert.equal(cfg.provider, 'anthropic');
  // ...and provenance rides content[] as a single marked OBJECT block.
  assert.equal(cfg.content.length, 1);
  assert.equal(cfg.content[0].contentType, 'OBJECT');
  assert.deepEqual(cfg.content[0].object, {
    kind: PROVENANCE_KIND,
    agentName: 'copilot',
    runtimeVersion: '0.1.7',
    agentCliVersion: '9.9.9',
    host: 'engine-host',
    pid: 4242,
  });
});

test('the CONFIGURATION turn omits the provenance block when no substantive identity is available', async () => {
  const client = fakeClient();
  // No profile name, no runtime/CLI version → nothing to attribute → empty content.
  const p = makeProducer(client, {
    profile: { model: 'Opus 4.8', rank: 'senior' },
    runtimeVersion: '',
    agentCliVersion: '',
    host: '',
    pid: 0,
  });
  await p.activate();
  assert.deepEqual(client.calls.create[0].history[0].content, []);
});

// ---------------------------------------------------------------------------
// ingest() — ACP updates → AgentHistory turn appends
// ---------------------------------------------------------------------------

test('assistant message chunks coalesce into ONE ASSISTANT turn on flush', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Hello ' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'world' } });
  await p.complete(true);
  // One ASSISTANT append + one COMPLETED status update.
  const appends = client.calls.update.filter((u) => Array.isArray(u.history));
  assert.equal(appends.length, 1);
  const turn = appends[0].history[0];
  assert.equal(turn.role, 'ASSISTANT');
  assert.deepEqual(turn.content, [{ contentType: 'TEXT', text: 'Hello world' }]);
  assert.equal(appends[0].jobKey, '13954');
  assert.equal(appends[0].jobLeaseToken, 'FENCE99001');
  assert.equal(appends[0].elementInstanceKey, 'EIK-7');
  assert.equal(appends[0].agentInstanceKey, 'AGENT-1');
});

test('a role change flushes the previous message into its own turn', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'a question' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'an answer' } });
  await p.complete(true);
  const appends = client.calls.update.filter((u) => Array.isArray(u.history));
  assert.equal(appends.length, 2);
  assert.equal(appends[0].history[0].role, 'USER');
  assert.equal(appends[0].history[0].content[0].text, 'a question');
  assert.equal(appends[1].history[0].role, 'ASSISTANT');
  assert.equal(appends[1].history[0].content[0].text, 'an answer');
});

test('bash usage rides the existing result, not its output or the resume prompt', async () => {
  const { renderHistoryTurns } = await import('./agent-resume.mjs');
  const counters = { wallUs: 300, userUs: 0, systemUs: 21, maxRssBytes: 4096 };
  for (const [version, wallUs, status, valid] of [[1, 300, 'completed', true], [1, 300, 'failed', true],
    [1, -1, 'completed', false], [1, '300', 'completed', false], [2, 300, 'completed', false]]) {
    const client = fakeClient();
    const p = makeProducer(client);
    await p.activate();
    p.ingest({ sessionUpdate: 'tool_call', toolCallId: 'b', title: 'bash', status: 'in_progress', rawInput: {} });
    p.ingest({ sessionUpdate: 'tool_call_update', toolCallId: 'b', status, rawOutput: 'hello',
      content: [{ type: 'content', content: { type: 'text', text: 'hello' } }],
      _meta: { resources: { ...counters, version, wallUs, extra: 'not recorded' } } });
    await p.complete(true);
    const turns = client.calls.update.flatMap(u => u.history ?? []);
    assert.equal(turns.length, 2);
    const result = turns[1];
    assert.equal(result.historyItemId, `${NS}:toolresult:b`);
    assert.equal(result.content.length, valid ? 2 : 1);
    if (valid) assert.deepEqual(result.content[1], { contentType: 'OBJECT', object: { kind: 'nano.toolResources.v1', ...counters } });
    assert.match(renderHistoryTurns(turns), /hello/);
    assert.doesNotMatch(renderHistoryTurns(turns), /maxRssBytes|not recorded/);
  }
});

test('memorySample rides ACP through history serialization and replay', async () => {
  const { renderHistoryTurns } = await import('./agent-resume.mjs');
  const counters = { wallUs: 3_000_000, userUs: 1, systemUs: 2, maxRssBytes: 8192 };
  const memorySample = { version: 1, rssMiBMs: 1024, coveredMs: 2900, sampleCount: 29, intervalMs: 100, scope: 'process-tree', partial: true };
  for (const [ms, keep] of [[memorySample, true], [{ ...memorySample, scope: 'host' }, false], [{ ...memorySample, pid: 9 }, true]]) {
    const client = fakeClient();
    const p = makeProducer(client);
    await p.activate();
    p.ingest({ sessionUpdate: 'tool_call', toolCallId: 'b', title: 'bash', status: 'in_progress', rawInput: {} });
    p.ingest({ sessionUpdate: 'tool_call_update', toolCallId: 'b', status: 'completed', rawOutput: 'hi',
      content: [{ type: 'content', content: { type: 'text', text: 'hi' } }],
      _meta: { resources: { version: 1, ...counters, memorySample: ms } } });
    await p.complete(true);
    const turns = JSON.parse(JSON.stringify(client.calls.update.flatMap(u => u.history ?? [])));
    const object = turns[1].content[1].object;
    assert.deepEqual(object, { kind: 'nano.toolResources.v1', ...counters, ...(keep ? { memorySample } : {}) });
    assert.doesNotMatch(JSON.stringify(turns), /"pid"/);
    assert.doesNotMatch(renderHistoryTurns(turns), /memorySample|rssMiBMs/);
  }
});

test('a tool_call appends an ASSISTANT turn with a toolCalls entry; a tool result appends a TOOL_RESULT turn', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'tool_call', toolCallId: 't1', title: 'grep', status: 'pending', rawInput: { q: 'x' } });
  p.ingest({ sessionUpdate: 'tool_call_update', toolCallId: 't1', status: 'completed', content: [{ type: 'content', content: { type: 'text', text: 'match' } }] });
  await p.complete(true);
  const appends = client.calls.update.filter((u) => Array.isArray(u.history));
  assert.equal(appends.length, 2);

  const call = appends[0].history[0];
  assert.equal(call.role, 'ASSISTANT');
  assert.equal(call.historyItemId, `${NS}:toolcall:t1`);
  assert.equal(call.toolCalls.length, 1);
  assert.equal(call.toolCalls[0].toolCallId, 't1');
  assert.equal(call.toolCalls[0].toolName, 'grep');
  assert.equal(call.toolCalls[0].elementId, 'agent-task');
  assert.deepEqual(call.toolCalls[0].arguments, { q: 'x' });
  assert.equal(appends[0].status, 'TOOL_CALLING');

  const res = appends[1].history[0];
  assert.equal(res.role, 'TOOL_RESULT');
  assert.equal(res.historyItemId, `${NS}:toolresult:t1`);
  // The originating tool name is carried through from the tool_call.
  assert.equal(res.toolCalls[0].toolName, 'grep');
  // The BPMN element attribution is carried through from the activated job.
  assert.equal(res.toolCalls[0].elementId, 'agent-task');
  // A structured (non-string) result becomes an OBJECT content block.
  assert.equal(res.content[0].contentType, 'OBJECT');
});

test('an ignored update (a plan) produces no history append', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'plan', entries: [] });
  await p.drain();
  const appends = client.calls.update.filter((u) => Array.isArray(u.history));
  assert.equal(appends.length, 0);
});

test('a classifier exception elevates the FIRST ingest failure to warn (repeats stay debug) (#229)', async () => {
  // A translation/classification fault must NOT vanish silently: the first ingest
  // failure per instance is elevated to `warn`, later ones stay at `debug`.
  const log = recordingLogger();
  const throwingAcp = { classifyUpdate: () => { throw new Error('boom classify'); } };
  const p = makeProducer(fakeClient(), { logger: log, sessionAcp: throwingAcp });
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'a' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'b' } });
  await p.drain();
  const warns = log.lines.warn.filter((m) => /ingest failed/.test(m));
  const debugs = log.lines.debug.filter((m) => /ingest failed/.test(m));
  assert.equal(warns.length, 1, 'only the first classifier fault is elevated to warn');
  assert.ok(/boom classify/.test(warns[0]), 'the warn carries the classifier error');
  assert.equal(debugs.length, 1, 'the second classifier fault stays at debug');
});

// ---------------------------------------------------------------------------
// historyItemId stability (retry dedup)
// ---------------------------------------------------------------------------

test('identical message content yields the same historyItemId across producers (retry dedups)', async () => {
  const c1 = fakeClient();
  const p1 = makeProducer(c1);
  await p1.activate();
  p1.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'stable content' } });
  await p1.complete(true);

  const c2 = fakeClient();
  const p2 = makeProducer(c2);
  await p2.activate();
  p2.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'stable content' } });
  await p2.complete(true);

  const id1 = c1.calls.update.find((u) => Array.isArray(u.history)).history[0].historyItemId;
  const id2 = c2.calls.update.find((u) => Array.isArray(u.history)).history[0].historyItemId;
  assert.equal(id1, id2);
});

test('a stable messageId is honoured for the historyItemId', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-42', content: { type: 'text', text: 'x' } });
  await p.complete(true);
  const turn = client.calls.update.find((u) => Array.isArray(u.history)).history[0];
  assert.equal(turn.historyItemId, `${NS}:assistant:m-42`);
});

test('a resumed activation namespaces its historyItemId so restarted ACP ids are recorded, not deduped as stale history (#247)', async () => {
  // First activation: the harness emits m-1 / call-1 and completes.
  const c1 = fakeClient();
  const p1 = makeProducer(c1, { job: { ...EXTERNAL_JOB, leaseToken: 'LEASE-A' } });
  await p1.activate();
  p1.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-1', content: { type: 'text', text: 'first pass' } });
  p1.ingest({ sessionUpdate: 'tool_call', toolCallId: 'call-1', title: 'grep', status: 'pending', rawInput: {} });
  await p1.complete(true);

  // Resume: a fresh, cold-started harness re-activates the SAME element instance with a
  // NEW lease and RESTARTS its ACP numbering at m-1 / call-1 to append continuation
  // turns. Without a per-activation namespace these would carry the SAME historyItemId
  // as the prior activation and be silently deduped away as stale history.
  const c2 = fakeClient();
  const p2 = makeProducer(c2, { job: { ...EXTERNAL_JOB, leaseToken: 'LEASE-B' } });
  await p2.activate();
  p2.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-1', content: { type: 'text', text: 'second pass' } });
  p2.ingest({ sessionUpdate: 'tool_call', toolCallId: 'call-1', title: 'grep', status: 'pending', rawInput: {} });
  await p2.complete(true);

  const idFor = (client, suffix) =>
    client.calls.update
      .filter((u) => Array.isArray(u.history))
      .map((u) => u.history[0].historyItemId)
      .find((h) => h.endsWith(suffix));

  // The restarted ACP ids are identical, but the per-activation namespace differs, so
  // the resumed turns carry DISTINCT historyItemIds — the engine records them instead
  // of deduplicating them against the prior activation's turns.
  assert.ok(idFor(c1, ':assistant:m-1'), 'first activation recorded its message turn');
  assert.ok(idFor(c2, ':assistant:m-1'), 'resumed activation recorded its message turn');
  assert.notEqual(idFor(c1, ':assistant:m-1'), idFor(c2, ':assistant:m-1'));
  assert.notEqual(idFor(c1, ':toolcall:call-1'), idFor(c2, ':toolcall:call-1'));
});

test('at-least-once redelivery within ONE activation keeps a stable historyItemId (still dedups) (#247)', async () => {
  // Same activation identity (lease) → same namespace → identical historyItemId for
  // identical content, so a redelivery of the SAME activation still dedups correctly.
  const c1 = fakeClient();
  const p1 = makeProducer(c1, { job: { ...EXTERNAL_JOB, leaseToken: 'LEASE-SAME' } });
  await p1.activate();
  p1.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-1', content: { type: 'text', text: 'dup' } });
  await p1.complete(true);

  const c2 = fakeClient();
  const p2 = makeProducer(c2, { job: { ...EXTERNAL_JOB, leaseToken: 'LEASE-SAME' } });
  await p2.activate();
  p2.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-1', content: { type: 'text', text: 'dup' } });
  await p2.complete(true);

  const idOf = (client) => client.calls.update.find((u) => Array.isArray(u.history)).history[0].historyItemId;
  assert.equal(idOf(c1), idOf(c2));
});

test('activationNamespace is stable per activation, differs across activations, and prefers the lease (#247)', () => {
  // Stable for the same identity; distinct when the lease (the activation identity) changes.
  assert.equal(activationNamespace({ leaseToken: 'L1' }), activationNamespace({ leaseToken: 'L1' }));
  assert.notEqual(activationNamespace({ leaseToken: 'L1' }), activationNamespace({ leaseToken: 'L2' }));
  // The lease wins over the jobKey / elementInstanceKey (a resume keeps the eik but gets a new lease).
  assert.notEqual(
    activationNamespace({ leaseToken: 'L1', jobKey: 'J', elementInstanceKey: 'E' }),
    activationNamespace({ leaseToken: 'L2', jobKey: 'J', elementInstanceKey: 'E' }),
  );
  // Falls back to jobKey, then elementInstanceKey, and is '' only when no identity exists.
  assert.equal(activationNamespace({ jobKey: 'J' }), activationNamespace({ jobKey: 'J' }));
  assert.notEqual(activationNamespace({ jobKey: 'J1' }), activationNamespace({ jobKey: 'J2' }));
  assert.equal(activationNamespace({}), '');
});

// ---------------------------------------------------------------------------
// complete() — status IDLE (engine owns COMPLETED on process end, #274)
// ---------------------------------------------------------------------------

test('complete(true) drives the instance status to IDLE and never sends COMPLETED (#274)', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  await p.complete(true);
  const idleUpdates = client.calls.update.filter((u) => u.status === 'IDLE');
  assert.equal(idleUpdates.length, 1);
  assert.equal(idleUpdates[0].agentInstanceKey, 'AGENT-1');
  assert.equal(idleUpdates[0].jobKey, '13954');
  assert.equal(idleUpdates[0].jobLeaseToken, 'FENCE99001');
  assert.equal(
    client.calls.update.filter((u) => u.status === 'COMPLETED').length,
    0,
    'UPDATE never sends COMPLETED (rejected 422 by Camunda 8.10 and nanobpmn)',
  );
});

test('complete(false) does NOT send a final IDLE or COMPLETED status (a retry continues it)', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  await p.complete(false);
  assert.equal(client.calls.update.filter((u) => u.status === 'IDLE' || u.status === 'COMPLETED').length, 0);
});

// ---------------------------------------------------------------------------
// Best-effort: nothing here may throw or mint when preconditions fail
// ---------------------------------------------------------------------------

test('a failed create does NOT permanently disable — it is retried, and never throws (issue #230)', async () => {
  // Every create attempt throws, so no key is ever obtained and no append lands,
  // but the producer must stay retryable (not disabled) and never throw.
  const client = fakeClient({ failCreate: true });
  const p = makeProducer(client);
  const ok = await p.activate();
  assert.equal(ok, false);
  assert.equal(p.active, false);
  // No throw, no updates (there is no instance key to append against).
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'x' } });
  await p.complete(true);
  assert.equal(client.calls.update.length, 0);
  // At least the activate() attempt (and complete()'s final attempt) were made.
  assert.ok(client.calls.create.length >= 1);
});

test('the producer is inert for a non-external job (no SDK calls)', async () => {
  const client = fakeClient();
  const p = createAgentInstanceProducer({
    camunda: client,
    job: { jobKey: '1', type: 'ordinary' },
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
  });
  const ok = await p.activate();
  assert.equal(ok, false);
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'x' } });
  await p.complete(true);
  assert.equal(client.calls.create.length, 0);
  assert.equal(client.calls.update.length, 0);
});

test('the producer is inert when the SDK client lacks the AgentInstance methods', async () => {
  const p = createAgentInstanceProducer({
    camunda: sdkFake({ activateJobs() {} }),
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
  });
  assert.equal(await p.activate(), false);
});

test('ingest before activate mints nothing and appends nothing', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  // No activate() call.
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'x' } });
  await p.drain();
  // No create (no mint) AND no append: the hot-path retry only arms after an
  // activation attempt, so an ingest before activate() is a no-op (issue #230).
  assert.equal(client.calls.create.length, 0);
  assert.equal(client.calls.update.length, 0);
});

// ---------------------------------------------------------------------------
// Ordering: appends are serialized in ACP arrival order
// ---------------------------------------------------------------------------

test('appended turns preserve ACP arrival order even though ingest is non-blocking', async () => {
  const order = [];
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async () => ({ agentInstanceKey: 'AGENT-1' }),
    updateAgentInstance: async (req) => {
      if (Array.isArray(req.history)) order.push(/** @type {any} */ (req.history[0].content[0])?.text ?? req.history[0].role);
      await new Promise((r) => setTimeout(r, 1));
    },
  });
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'one' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'two' } });
  await p.complete(true);
  assert.deepEqual(order, ['one', 'two']);
});

// ---------------------------------------------------------------------------
// Create retry — a transient failure must not forfeit the run (issue #230)
// ---------------------------------------------------------------------------

test('a create that fails at second 0 then succeeds mid-run resumes the durable transcript', async () => {
  // The first create attempt (from activate) throws; a second attempt — driven by a
  // later ingest once the backoff window has elapsed — succeeds, and from then on
  // turns append to the same instance.
  const client = fakeClient({ failCreateTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const clock = () => t;
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: clock,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
  });

  // First attempt fails → no key yet, producer not disabled.
  const ok = await p.activate();
  assert.equal(ok, false);
  assert.equal(p.active, false);
  assert.equal(client.calls.create.length, 1);

  // An ingest before the backoff window elapses does NOT re-attempt — but the update
  // is now buffered for replay rather than dropped (issue #230).
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-early', content: { type: 'text', text: 'early' } });
  await p.drain();
  assert.equal(client.calls.create.length, 1);

  // Advance past the backoff window; the next ingest re-attempts the create, which
  // now succeeds — the instance is minted and subsequent turns append.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-later', content: { type: 'text', text: 'later' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2);
  assert.equal(p.active, true);

  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-captured', content: { type: 'text', text: 'captured' } });
  await p.complete(true);

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  assert.ok(texts.includes('captured'), 'post-recovery turn is durably appended');
  // The turns emitted while the create was still failing are replayed, not lost.
  assert.ok(texts.includes('early') && texts.includes('later'), 'pre-mint turns are replayed');
  assert.equal(client.calls.update.filter((u) => u.status === 'IDLE').length, 1);
  assert.equal(client.calls.update.filter((u) => u.status === 'COMPLETED').length, 0);
});

test('complete() makes a final un-throttled create attempt when the instance never minted', async () => {
  // fail once (activate), then complete()'s final attempt succeeds even inside the
  // backoff window, so at least the config turn + IDLE status survive.
  const client = fakeClient({ failCreateTimes: 1 });
  const p = makeProducer(client); // fixed clock
  await p.activate();
  assert.equal(client.calls.create.length, 1);
  assert.equal(p.active, false);
  await p.complete(true);
  assert.equal(client.calls.create.length, 2);
  assert.equal(p.active, true);
  assert.equal(client.calls.update.filter((u) => u.status === 'IDLE').length, 1);
  assert.equal(client.calls.update.filter((u) => u.status === 'COMPLETED').length, 0);
});

test('complete() without a prior activate() is a no-op — it does NOT mint an instance (issue #230)', async () => {
  // A producer that was never activated (createAttempts === 0) must not mint — and
  // therefore not complete — an AgentInstance for a run that never activated. The
  // last-chance create is gated on an activation attempt, matching ingest()'s
  // lifecycle contract, and no misleading "no durable AgentInstance" warning fires.
  const warnings = [];
  const client = fakeClient();
  const p = makeProducer(client, { logger: { info() {}, warn: (m) => warnings.push(m), debug() {} } });
  await p.complete(true);
  assert.equal(client.calls.create.length, 0);
  assert.equal(client.calls.update.length, 0);
  assert.equal(warnings.length, 0);
});

test('complete()\'s last-chance create is bounded — a hung createAgentInstance cannot block job settlement (issue #230)', async () => {
  // The harness awaits complete() before it settles the job, so a hung final create
  // must NOT block indefinitely (that could expire the job lease). Attempt 1 fails
  // fast (so activate() returns); the last-chance attempt in complete() then hangs
  // forever — complete() must still resolve, bounded by finalizeTimeoutMs.
  const warnings = [];
  let createCall = 0;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return Promise.reject(new Error('transient'));
      return new Promise(() => {}); // the final attempt never settles
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const p = makeProducer(client, {
    finalizeTimeoutMs: 20,
    logger: { info() {}, warn: (m) => warnings.push(m), debug() {} },
  });
  await p.activate();
  assert.equal(client.calls.create.length, 1, 'activate made the first (fast-failing) attempt');
  assert.equal(p.active, false);
  // If complete() awaited the hung create unbounded this would never resolve and the
  // test would time out; the bound makes it return.
  await p.complete(true);
  assert.equal(client.calls.create.length, 2, 'complete() made one final last-chance attempt');
  assert.equal(p.active, false, 'still un-minted — the hung create was abandoned, not awaited');
  assert.equal(
    client.calls.update.filter((u) => u.status === 'COMPLETED').length,
    0,
    'no terminal COMPLETED update without a minted instance',
  );
  assert.ok(
    warnings.some((m) => /no durable AgentInstance/.test(m)),
    'warns that no durable instance was recorded',
  );
});

test('activate() is bounded — a hung create cannot block the harness, and the attempt is retired so a later retry proceeds (issue #230)', async () => {
  // c8ctl-plugin.js awaits activate() before it starts runAgentJob, so a hung
  // createAgentInstance must NOT block activate() forever. The FIRST attempt hangs;
  // activate() must still return (bounded by finalizeTimeoutMs), and the hung attempt
  // must be RETIRED so a later ingest can start a fresh attempt rather than being
  // wedged behind the stuck request. A subsequent attempt that succeeds mints normally.
  let createCall = 0;
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return new Promise(() => {}); // first attempt hangs forever
      return Promise.resolve({ agentInstanceKey: 'AGENT-9' });
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    finalizeTimeoutMs: 20,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
  });
  // If activate() awaited the hung create unbounded this would never resolve.
  await p.activate();
  assert.equal(p.active, false, 'activate() returned without minting — the hung create was retired, not awaited');
  assert.equal(client.calls.create.length, 1, 'one (hung) attempt so far');
  // Past the backoff window, an ingest must be able to start a FRESH attempt — the
  // retired hung attempt must not leave `creating` set and wedge every later retry.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'hello' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'a later ingest started a fresh attempt despite the hung first one');
  assert.equal(p.active, true, 'the fresh attempt minted the instance');
});

test('a create that succeeds late for a RETIRED/finalized attempt is dropped — no orphaned mint or replay after complete() (issue #230)', async () => {
  // If a bounded wait times out, the underlying create is left running. Should it
  // succeed AFTER complete() has returned (job settled without a COMPLETED update),
  // it must NOT set agentInstanceKey or replay buffered turns — that would resurrect
  // an orphaned, non-terminal AgentInstance receiving late history. Here the final
  // last-chance create is deferred past complete()'s bound, then released.
  const warnings = [];
  let createCall = 0;
  /** @type {any} */ let releaseSecond = null;
  const secondSettled = new Promise((resolve) => { releaseSecond = resolve; });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return Promise.reject(new Error('transient')); // activate fails fast
      // The final attempt resolves only when the test releases it — AFTER complete().
      return secondSettled.then(() => ({ agentInstanceKey: 'AGENT-LATE' }));
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const p = makeProducer(client, {
    finalizeTimeoutMs: 20,
    logger: { info() {}, warn: (m) => warnings.push(m), debug() {} },
  });
  await p.activate();
  assert.equal(p.active, false);
  await p.complete(true); // final attempt is still pending → bounded out + retired/finalized
  assert.equal(p.active, false, 'complete() returned un-minted (the final create had not settled)');
  assert.equal(
    client.calls.update.filter((u) => u.status === 'COMPLETED').length,
    0,
    'no COMPLETED update was sent',
  );
  // Now let the retired create succeed. Its late result MUST be dropped.
  releaseSecond();
  await secondSettled;
  await new Promise((r) => setImmediate(r)); // let the late .then run (deterministic)
  assert.equal(p.active, false, 'the late create did NOT mint an orphaned instance');
  assert.equal(
    client.calls.update.length,
    0,
    'no buffered turns were replayed to a late-minted instance',
  );
});

test('the FINAL last-chance create failure does not promise a retry that cannot happen (issue #230)', async () => {
  // doCreate() is shared by the hot path (which WILL retry) and complete()'s one final
  // attempt (which will NOT — the producer is about to be discarded). The finalization
  // failure diagnostic must not tell operators to wait for a recovery that can't come.
  const warnings = [];
  const client = fakeClient({ failCreate: true }); // every create fails
  const p = makeProducer(client, { logger: { info() {}, warn: (m) => warnings.push(m), debug() {} } });
  await p.activate();
  await p.complete(true);
  const hotPathFailure = warnings.find((m) => /createAgentInstance failed \(attempt 1\)/.test(m));
  const finalFailure = warnings.find((m) => /createAgentInstance failed \(attempt 2\)/.test(m));
  assert.ok(hotPathFailure && /will retry/.test(hotPathFailure), 'the hot-path failure still promises a retry');
  assert.ok(finalFailure, 'the final attempt failure was logged');
  assert.ok(/no further create will be attempted/.test(finalFailure), 'the final failure does not promise a retry');
  assert.ok(!/will retry/.test(finalFailure), 'the final failure does not say "will retry"');
});

test('create backoff is anchored on when the attempt settles, not when it starts (issue #230)', async () => {
  // A create that FAILS SLOWLY must still pace the next attempt from the moment it
  // settled. Anchoring on request START would let a failure that outlasts the backoff
  // window trigger another request immediately, defeating the exponential pacing and
  // risking a retry storm during an outage.
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      t += 5000; // the failing attempt takes 5s — well past the 1s base backoff window
      throw new Error('slow transient failure');
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
  });
  await p.activate();
  assert.equal(client.calls.create.length, 1, 'one attempt so far');
  // The failure advanced the clock 5s. START-anchored, now-lastCreateAttemptAt would be
  // 5000 >= 1000 and this ingest would immediately re-attempt. SETTLE-anchored, we are
  // back at the window start → throttled.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'x' } });
  await p.drain();
  assert.equal(client.calls.create.length, 1, 'settle-anchored backoff throttles the immediate next attempt');
  // Advance past the window measured from settle → the next ingest re-attempts.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'y' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'past the settle-anchored window a new attempt fires');
});

test('a hung HOT-PATH create is bounded and retired so it cannot wedge every later retry, and its timeout paces the backoff (issue #230)', async () => {
  // ingest() → maybeStartCreate() starts a create that NOBODY awaits. If it hangs,
  // `creating` must not stay set forever — that would buffer every later ingest while
  // maybeStartCreate() refuses to launch another retry, deferring recovery to
  // complete(). startCreate self-supervises: after finalizeTimeoutMs the hung attempt
  // is RETIRED, freeing the slot. Retirement also records the attempt time so the next
  // ingest respects the backoff instead of firing a fresh request immediately.
  let createCall = 0;
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return Promise.reject(new Error('transient')); // activate fails fast
      if (createCall === 2) return new Promise(() => {}); // hot-path attempt hangs forever
      return Promise.resolve({ agentInstanceKey: 'AGENT-HOT' });
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const timer = makeManualTimer();
  const p = createAgentInstanceProducer({
    camunda: client, job: EXTERNAL_JOB, profile: PROFILE, envelope: ENVELOPE,
    logger: nullLogger, now: () => t, finalizeTimeoutMs: 20,
    createRetryBaseMs: 1000, createRetryMaxMs: 30000, setTimer: timer,
  });
  await p.activate(); // attempt 1 fails fast
  assert.equal(client.calls.create.length, 1);
  // Past the backoff window, a hot-path ingest starts attempt 2 (which hangs). Nobody awaits it.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'a' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'the hot path started a second (hung) attempt');
  // While it is still hung and un-retired, a later ingest cannot start a fresh attempt.
  t += 5000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'b' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'no new attempt while the hung one still owns the slot');
  // Deterministically fire the create-retirement deadline (finalizeTimeoutMs=20) instead
  // of sleeping on wall-clock time: retirement records lastCreateAttemptAt=now().
  await timer.fire();
  // Retirement recorded lastCreateAttemptAt=now(): an ingest at the SAME clock is still
  // throttled by the backoff, proving the timeout paced the next attempt (issue #230).
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm3', content: { type: 'text', text: 'c' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'retirement anchored the backoff — the immediate next ingest is throttled');
  // Past the backoff window (measured from retirement), the freed slot lets a fresh attempt mint.
  t += 5000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm4', content: { type: 'text', text: 'd' } });
  await p.drain();
  assert.equal(client.calls.create.length, 3, 'a fresh attempt fired after the hung one was retired');
  assert.equal(p.active, true, 'the fresh attempt minted the instance');
});

test('a hung final IDLE update is bounded so it cannot hold the lease and block job settlement (issue #230, #274)', async () => {
  // The harness awaits complete() before it settles the job. The final IDLE update is
  // awaited directly (so its outcome can be observed + retried), so a hung
  // updateAgentInstance must be BOUNDED (finalizeTimeoutMs) — otherwise it holds the
  // lease until expiry and stalls settlement during an AgentInstance outage.
  const warnings = [];
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'AGENT-T' }; },
    updateAgentInstance: (req) => {
      client.calls.update.push(req);
      if (req.status === 'IDLE') return new Promise(() => {}); // the final IDLE update hangs forever
      return Promise.resolve({ createdHistory: [] });
    },
  });
  const p = makeProducer(client, {
    finalizeTimeoutMs: 20,
    logger: { info() {}, warn: (m) => warnings.push(m), debug() {} },
  });
  await p.activate();
  assert.equal(p.active, true, 'the instance minted');
  // If complete() awaited the hung final update unbounded, this would never resolve.
  await p.complete(true);
  assert.ok(
    warnings.some((m) => /final status update to IDLE timed out/.test(m)),
    'the hung final update was bounded out and warned',
  );
});

test('drainBounded returns true when the queue settles and false (bounded out) on a hung append (thread 4118913008)', async () => {
  // The pre-settlement empty-job guard drains to sample appendedTurns/sawPlan, but the
  // public drain() awaits the ENTIRE serialized queue — a hung updateAgentInstance would
  // hold the job past the broker lease and prevent settlement. drainBounded() must
  // return within the bound, reporting whether the queue actually drained.
  const timer = makeManualTimer();
  let hangUpdate = false;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'AGENT-D' }; },
    updateAgentInstance: (req) => {
      client.calls.update.push(req);
      if (hangUpdate) return new Promise(() => {}); // hang forever
      return Promise.resolve({ createdHistory: [{ historyItemId: 'h1' }] });
    },
  });
  const p = makeProducer(client, { finalizeTimeoutMs: 20, setTimer: timer });
  await p.activate();
  // A normal append drains fully within the bound.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'x' } });
  assert.equal(await p.drainBounded(), true, 'a settled queue drains within the bound (true)');
  assert.equal(p.appendedTurns, 1, 'the confirmed turn is visible after a full drain');
  // Now a hung append: drainBounded must STILL return, reporting the bound won (false)
  // rather than blocking forever on the hung updateAgentInstance.
  hangUpdate = true;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'y' } });
  const boundedPromise = p.drainBounded();
  await timer.fire(); // fire the finalizeTimeoutMs deadline deterministically
  assert.equal(await boundedPromise, false, 'a hung append is bounded out (false) instead of blocking forever');
});

test('a retired create attempt that FAILS late is reported quietly, not as a misleading "will retry" (issue #230)', async () => {
  // A timed-out attempt keeps running and may reject AFTER it was retired and a newer
  // attempt has minted the instance. That late rejection must not emit the ordinary
  // "will retry" warning (maybeStartCreate won't retry once a key/finalization is
  // latched) — reading the shared attempt counter and promising a retry would mislead.
  const warnings = [];
  const debugs = [];
  let createCall = 0;
  /** @type {any} */ let rejectFirst = null;
  const firstSettled = new Promise((_resolve, reject) => { rejectFirst = () => reject(new Error('late stale lease')); });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return firstSettled; // hangs, then rejects late (after retirement)
      return Promise.resolve({ agentInstanceKey: 'AGENT-R' });
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = createAgentInstanceProducer({
    camunda: client, job: EXTERNAL_JOB, profile: PROFILE, envelope: ENVELOPE,
    logger: { info() {}, warn: (m) => warnings.push(m), debug: (m) => debugs.push(m) },
    now: () => t, finalizeTimeoutMs: 20, createRetryBaseMs: 1000, createRetryMaxMs: 30000,
  });
  await p.activate(); // attempt 1 hangs → bounded out + retired
  assert.equal(p.active, false);
  // A later ingest mints via a fresh attempt.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'x' } });
  await p.drain();
  assert.equal(p.active, true, 'a fresh attempt minted the instance');
  // Now the ORIGINAL (retired) attempt rejects late.
  rejectFirst();
  await firstSettled.catch(() => {});
  await new Promise((r) => setImmediate(r)); // let the late catch run (deterministic)
  const lateWarn = warnings.find((m) => /createAgentInstance failed \(attempt 1\)/.test(m) && /will retry/.test(m));
  assert.equal(lateWarn, undefined, "the retired attempt's late failure did NOT emit a misleading \"will retry\" warning");
  assert.ok(
    debugs.some((m) => /failed late for a retired attempt/.test(m)),
    'the late failure was reported quietly at debug instead',
  );
});

test('a create that resolves with a BLANK/whitespace agentInstanceKey stays retryable — no orphaned mint against an invalid key (issue #230)', async () => {
  // A resolved response carrying agentInstanceKey: '' (or whitespace) is NOT a mint —
  // updates need a usable key. It must take the keyless retry path, not latch state,
  // log a mint, and replay the pre-mint buffer against an invalid key.
  const warnings = [];
  let createCall = 0;
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return { agentInstanceKey: '   ' }; // blank/whitespace-only key
      return { agentInstanceKey: 'AGENT-OK' };
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = createAgentInstanceProducer({
    camunda: client, job: EXTERNAL_JOB, profile: PROFILE, envelope: ENVELOPE,
    logger: { info() {}, warn: (m) => warnings.push(m), debug() {} },
    now: () => t, createRetryBaseMs: 1000, createRetryMaxMs: 30000,
  });
  await p.activate();
  assert.equal(p.active, false, 'a blank key does not mint — it takes the keyless retry path');
  assert.equal(client.calls.update.length, 0, 'nothing was replayed against the invalid key');
  assert.ok(
    warnings.some((m) => /returned no agentInstanceKey \(attempt 1\)/.test(m) && /will retry/.test(m)),
    'the blank key is reported as a keyless (retryable) result',
  );
  // A later attempt returning a REAL key mints normally.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'x' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'a fresh attempt fired past the backoff window');
  assert.equal(p.active, true, 'the valid key minted the instance');
});

test('a keyless create result that arrives late for a retired attempt is dropped, not logged as "will retry" (issue #230)', async () => {
  // The no-key branch sits ABOVE the late-result/finalization guard, so a timed-out
  // create that later resolves with {} must ALSO be recognised as retired — emitting
  // "will retry" after a newer generation (or complete()) has moved on is misleading.
  const warnings = [];
  const debugs = [];
  let createCall = 0;
  /** @type {any} */ let resolveFirst = null;
  const firstSettled = new Promise((resolve) => { resolveFirst = () => resolve({}); }); // resolves keyless, late
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return firstSettled; // hangs, then resolves keyless after retirement
      return Promise.resolve({ agentInstanceKey: 'AGENT-K' });
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = createAgentInstanceProducer({
    camunda: client, job: EXTERNAL_JOB, profile: PROFILE, envelope: ENVELOPE,
    logger: { info() {}, warn: (m) => warnings.push(m), debug: (m) => debugs.push(m) },
    now: () => t, finalizeTimeoutMs: 20, createRetryBaseMs: 1000, createRetryMaxMs: 30000,
  });
  await p.activate(); // attempt 1 hangs → bounded out + retired
  assert.equal(p.active, false);
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'x' } });
  await p.drain();
  assert.equal(p.active, true, 'a fresh attempt minted the instance');
  // Now the ORIGINAL (retired) attempt resolves late with no key.
  resolveFirst();
  await firstSettled;
  await new Promise((r) => setImmediate(r)); // let the late .then run (deterministic)
  const lateNoKeyWarn = warnings.find((m) => /returned no agentInstanceKey \(attempt 1\)/.test(m) && /will retry/.test(m));
  assert.equal(lateNoKeyWarn, undefined, 'the retired attempt\'s late keyless result did NOT emit a misleading "will retry" warning');
  assert.ok(
    debugs.some((m) => /resolved without a usable key late for a retired attempt/.test(m)),
    'the late keyless result was reported quietly at debug instead',
  );
});

test('a retired attempt\'s late settle does not overwrite a newer attempt\'s backoff anchor (issue #230)', async () => {
  // A retired attempt already had its retirement time recorded. If its eventual late
  // settle overwrote the shared lastCreateAttemptAt, a NEWER (failed) attempt's backoff
  // anchor would be pushed forward to the old request's completion time, postponing the
  // next retry. doCreate's finally must only record while its generation is current.
  let createCall = 0;
  /** @type {any} */ let rejectFirst = null;
  const firstSettled = new Promise((_resolve, reject) => { rejectFirst = () => reject(new Error('late stale lease')); });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return firstSettled;               // hangs → retired, rejects late
      if (createCall === 2) return Promise.reject(new Error('fast fail')); // newer attempt fails fast
      return Promise.resolve({ agentInstanceKey: 'AGENT-Z' });  // attempt 3 mints
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const timer = makeManualTimer();
  const p = createAgentInstanceProducer({
    camunda: client, job: EXTERNAL_JOB, profile: PROFILE, envelope: ENVELOPE,
    logger: nullLogger, now: () => t, finalizeTimeoutMs: 20,
    createRetryBaseMs: 1000, createRetryMaxMs: 30000, setTimer: timer,
  });
  const activated = p.activate();        // attempt 1 hangs; activate awaits the bounded create
  await timer.fire();                    // fire the retirement deadline WHILE activate awaits it (anchor at T0)
  await activated;
  t += 2000;                             // T0+2000
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'a' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'attempt 2 fired past the backoff window and failed fast (anchor = T0+2000)');
  // Advance, THEN let the retired attempt 1 reject late. Its finally must NOT re-anchor
  // the backoff to now (T0+3000); the anchor must stay attempt 2's settle (T0+2000).
  t += 1000;                             // T0+3000
  rejectFirst();
  await firstSettled.catch(() => {});
  await new Promise((r) => setImmediate(r)); // let the late catch/finally run (deterministic)
  // At T0+4500: anchor T0+2000 → elapsed 2500 >= backoff(2)=2000 → a fresh attempt fires.
  // Had the late settle re-anchored to T0+3000, elapsed would be 1500 < 2000 → throttled.
  t += 1500;                             // T0+4500
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'b' } });
  await p.drain();
  assert.equal(client.calls.create.length, 3, 'the retired late settle did not postpone the next retry');
  assert.equal(p.active, true, 'attempt 3 minted the instance');
});

test('a hung history append is bounded so complete()\'s queue drain cannot stall settlement (issue #230)', async () => {
  // Appends are serialized on the queue and complete() drains it before settling the
  // job. A history append that HANGS (rather than rejects) must be bounded
  // (finalizeTimeoutMs) or the drain — and job settlement — blocks until lease expiry.
  let signalCompletedA;
  const completedSeenA = new Promise((r) => { signalCompletedA = r; });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'AGENT-A' }; },
    updateAgentInstance: (req) => {
      client.calls.update.push(req);
      if (req.status === 'IDLE') { signalCompletedA(); return Promise.resolve({ createdHistory: [] }); }
      return new Promise(() => {}); // history appends hang forever
    },
  });
  const p = makeProducer(client, { finalizeTimeoutMs: 20 });
  await p.activate();
  assert.equal(p.active, true);
  // Stream a turn whose append hangs. If the append were unbounded, complete()'s drain
  // would never resolve and this test would time out.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'hi' } });
  await p.complete(true);
  // complete() returned promptly (the hung append was bounded out) rather than stalling
  // settlement until lease expiry. Because the drain timed out with the append still in
  // flight, the final IDLE update is SERIALIZED behind it (not raced), landing in the
  // background once the bounded append settles.
  await completedSeenA;
  assert.ok(
    client.calls.update.some((u) => u.status === 'IDLE'),
    'the final IDLE update still ran once the hung append was bounded out',
  );
});

test('retiring a hung create emits a loud (warn-once) timeout diagnostic and caps concurrent in-flight creates so retries cannot overlap (issue #230)', async () => {
  // A hung createAgentInstance is bounded out and RETIRED, freeing the `creating` slot
  // for a retry — but its SDK POST is uncancellable and stays in flight. Two guarantees:
  // (1) retirement is logged at warn (once) so a timed-out create is visible even when a
  // later retry succeeds; (2) maybeStartCreate() will NOT launch a fresh attempt while
  // `maxInFlightCreates` POSTs are still outstanding, so retirement-driven retries can't
  // accumulate overlapping requests against a hung engine. Once an in-flight request
  // settles, the retry path re-opens.
  const warnings = [];
  const logger = { info() {}, warn: (m) => warnings.push(m), debug() {} };
  let createCall = 0;
  /** @type {any} */ let rejectFirst = null;
  const firstHung = new Promise((_resolve, reject) => { rejectFirst = () => reject(new Error('late transport error')); });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return firstHung;                    // hangs → bounded → retired, still in flight
      return Promise.resolve({ agentInstanceKey: 'AGENT-CAP' }); // a later retry mints
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = createAgentInstanceProducer({
    camunda: client, job: EXTERNAL_JOB, profile: PROFILE, envelope: ENVELOPE,
    logger, now: () => t, finalizeTimeoutMs: 20, maxInFlightCreates: 1,
    createRetryBaseMs: 1000, createRetryMaxMs: 30000,
  });
  // activate() awaits the bounded create; the hung attempt is retired on the deadline.
  await p.activate();
  assert.equal(p.active, false, 'the hung create was retired, not minted');
  assert.equal(client.calls.create.length, 1, 'one (hung, still in-flight) attempt so far');
  assert.equal(
    warnings.filter((m) => /did not settle within 20ms/.test(m)).length,
    1,
    'retirement emitted exactly one warn-level timeout diagnostic',
  );
  // The retired attempt's POST is still in flight (count = 1 = cap), so even well past
  // the backoff window a fresh retry must NOT start — that would overlap the hung POST.
  t += 5000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'a' } });
  await p.drain();
  assert.equal(client.calls.create.length, 1, 'the in-flight cap blocked an overlapping retry while the hung POST is outstanding');
  // Let the hung POST finally settle (transport error): the in-flight slot frees, so a
  // later ingest can start a fresh attempt, which mints the instance.
  rejectFirst();
  await firstHung.catch(() => {});
  await new Promise((r) => setImmediate(r)); // flush the late catch/finally (in-flight decrement)
  t += 5000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'b' } });
  await p.drain();
  assert.equal(client.calls.create.length, 2, 'once the in-flight POST settled, the retry path re-opened');
  assert.equal(p.active, true, 'the fresh attempt minted the instance');
});

test('a hung FINAL last-chance create is retired with the no-further-retry diagnostic, not a promise of a hot-path retry that cannot happen (issue #230)', async () => {
  // retireCreate() is reached for both hot-path attempts (which a later ingest WILL
  // retry) and complete()'s one FINAL last-chance attempt (after which `finalized`
  // latches, so NO retry can follow). The retirement diagnostic must match: the hot-path
  // retirement promises a later mint; the final-attempt retirement must say no further
  // create will be attempted (mirroring doCreate's `final` failure clause).
  const msgs = [];
  const logger = { info() {}, warn: (m) => msgs.push(m), debug: (m) => msgs.push(m) };
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => { client.calls.create.push(req); return new Promise(() => {}); }, // every create hangs
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  // Default maxInFlightCreates (3) leaves room for the final attempt to start.
  const p = makeProducer(client, { logger, finalizeTimeoutMs: 20 });
  await p.activate();               // hot-path attempt 1 hangs → retired (promises a retry)
  await p.complete(true);           // final attempt 2 hangs → retired (no further retry)
  const hotRetire = msgs.find((m) => /did not settle within 20ms \(attempt 1\)/.test(m));
  const finalRetire = msgs.find((m) => /did not settle within 20ms \(attempt 2\)/.test(m));
  assert.ok(hotRetire && /a later hot-path retry will attempt to mint/.test(hotRetire),
    'the hot-path retirement still promises a later retry');
  assert.ok(finalRetire, 'the final-attempt retirement was logged');
  assert.ok(/no further create will be attempted \(final attempt/.test(finalRetire),
    'the final-attempt retirement uses the no-further-retry diagnostic');
  assert.ok(!/a later hot-path retry will attempt to mint/.test(finalRetire),
    'the final-attempt retirement does not promise a hot-path retry that cannot happen');
});

test('complete()\'s FINAL last-chance create BYPASSES the maxInFlightCreates cap — the terminal durability attempt is always made once, even when retired POSTs still saturate the cap (issue #230)', async () => {
  // The circuit breaker in maybeStartCreate() bounds HOT-PATH retirement-driven retries
  // so overlapping create POSTs can't storm during an outage. But complete()'s ONE final
  // last-chance attempt is the durability backstop, and it runs at most once per job — it
  // is NOT a storm. A retired-but-hung POST that keeps the cap "saturated" is uncancellable
  // and may never settle, so the stale count does NOT prove the engine is still hung: if
  // the engine has recovered, the final POST would SUCCEED. Skipping it on a stale count
  // would strand a recoverable run with no durable record (the "cap permanently stops
  // recovery" case). So the final attempt bypasses the cap: a bounded, one-time +1
  // overshoot, always attempted once.
  const warnings = [];
  const logger = { info() {}, warn: (m) => warnings.push(m), debug() {} };
  let createCall = 0;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      if (createCall === 1) return new Promise(() => {}); // attempt 1 hangs, stays in flight (saturates cap)
      return Promise.resolve({ agentInstanceKey: 'AGENT-FINAL' }); // recovered engine: final attempt mints
    },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = makeProducer(client, { logger, finalizeTimeoutMs: 20, maxInFlightCreates: 1 });
  await p.activate();               // attempt 1 hangs → retired, but its POST is still in flight (count = 1 = cap)
  assert.equal(client.calls.create.length, 1, 'one (hung, still in-flight) attempt after activate');
  await p.complete(true);
  // Despite the cap being saturated by the hung attempt-1 POST, complete() still made its
  // single terminal attempt (create.length === 2) — and here the engine had recovered, so
  // it minted the instance and drove the terminal COMPLETED, exactly the recovery the old
  // cap-honoring behavior would have wrongly skipped.
  assert.equal(client.calls.create.length, 2, 'the final last-chance attempt was made once, bypassing the saturated cap');
  assert.equal(p.active, true, 'the final attempt minted the instance on the recovered engine');
  assert.ok(
    client.calls.update.some((u) => u.status === 'IDLE'),
    'the final IDLE update ran after the final attempt minted the instance',
  );
});


test('complete() bounds the AGGREGATE append drain and SERIALIZES the final IDLE behind pending appends — it neither waits for every hung append serially nor races the final update ahead of them (issue #230, #274)', async () => {
  let signalCompletedDR;
  const completedSeenDR = new Promise((r) => { signalCompletedDR = r; });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'AGENT-DR' }; },
    updateAgentInstance: (req) => {
      client.calls.update.push(req);
      if (req.status === 'IDLE') { signalCompletedDR(); return Promise.resolve({ createdHistory: [] }); }
      return new Promise(() => {}); // every history append hangs forever (bounded per-call)
    },
  });
  const p = makeProducer(client, { finalizeTimeoutMs: 20 });
  await p.activate();
  for (let i = 0; i < 6; i += 1) {
    p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: `m${i}`, content: { type: 'text', text: `t${i}` } });
  }
  await p.complete(true);
  const historyAtReturn = client.calls.update.filter((u) => u.status !== 'IDLE').length;
  assert.ok(
    historyAtReturn < 6,
    `the aggregate drain was bounded — only ${historyAtReturn} of 6 hung appends were issued before complete() returned`,
  );
  assert.ok(
    !client.calls.update.some((u) => u.status === 'IDLE'),
    'the final IDLE update was serialized behind the pending appends, not raced ahead of them',
  );
  await completedSeenDR;
  const completedIdx = client.calls.update.findIndex((u) => u.status === 'IDLE');
  assert.ok(completedIdx !== -1, 'the final IDLE update eventually ran in the background');
  assert.equal(completedIdx, client.calls.update.length - 1, 'IDLE is the last update issued');
  assert.equal(
    client.calls.update.slice(0, completedIdx).filter((u) => u.status !== 'IDLE').length,
    6,
    'all six history appends were issued before IDLE (ordering preserved)',
  );
});

test('a FINALIZED producer is inert to late ACP frames — nothing appended after COMPLETED (issue #230)', async () => {
  // spawnCaptureAcp can invoke onAcpUpdate (timeout/abort cleanup) after finish()
  // resolved, i.e. after complete() finalized the producer. A late frame must be
  // dropped, not appended after the terminal update nor buffered after finalization.
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'AGENT-F' }; },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = makeProducer(client, { finalizeTimeoutMs: 1000 });
  await p.activate();
  await p.complete(true);
  const updatesAfterComplete = client.calls.update.length;
  // A late frame arriving after finalization must be a no-op.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'zz', content: { type: 'text', text: 'late' } });
  await p.drain();
  assert.equal(client.calls.update.length, updatesAfterComplete, 'the late frame appended nothing');
});

test('pre-mint ACP updates are buffered and replayed once a retried create succeeds (issue #230)', async () => {
  // The create fails on activate; turns then stream in while it is still failing.
  // They must be buffered and durably replayed against the instance once a later
  // retry mints it — a transient create failure must not lose the agent's work.
  const client = fakeClient({ failCreateTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
  });

  await p.activate();
  assert.equal(p.active, false);

  // These arrive before the instance mints — throttled within the backoff window, so
  // no re-attempt yet, but they must be retained for replay.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'pre-one' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'pre-two' } });
  await p.drain();
  assert.equal(client.calls.create.length, 1, 'no re-attempt inside the backoff window');
  assert.equal(client.calls.update.length, 0, 'nothing appended before the mint');

  // Advance past the backoff window; the next ingest re-attempts the create, which
  // now succeeds and replays the buffered turns.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm3', content: { type: 'text', text: 'pre-three' } });
  await p.complete(true);

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  assert.deepEqual(
    texts,
    ['pre-one', 'pre-two', 'pre-three'],
    'every pre-mint turn is replayed in arrival order',
  );
  assert.equal(client.calls.update.filter((u) => u.status === 'IDLE').length, 1);
  assert.equal(client.calls.update.filter((u) => u.status === 'COMPLETED').length, 0);
});

test('the pre-mint replay buffer is bounded — overflow drops the newest, keeping a contiguous prefix', async () => {
  // A create that keeps failing must not let the buffer grow without bound.
  const client = fakeClient({ failCreate: true });
  const p = makeProducer(client, { preMintBufferMax: 2 });
  await p.activate();
  assert.equal(p.active, false);
  for (const text of ['a', 'b', 'c', 'd']) {
    p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: `m-${text}`, content: { type: 'text', text } });
  }
  await p.drain();
  // Now let the create succeed and complete; only the first two buffered turns survive.
  const client2 = client;
  // Swap create to succeed for the final attempt.
  Object.assign(client2, sdkFake({ createAgentInstance: async (req) => {
    client2.calls.create.push(req);
    return { agentInstanceKey: 'AGENT-1' };
  } }));
  await p.complete(true);
  const texts = client2.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  assert.deepEqual(texts, ['a', 'b'], 'buffer capped at 2; newest updates dropped');
});

test('a repeated activate() respects the create backoff (no engine hammering) (issue #230)', async () => {
  // Every create fails; calling activate() repeatedly inside the backoff window must
  // NOT fire a fresh create each time — the pacing applies to activate() too.
  const client = fakeClient({ failCreate: true });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
  });
  await p.activate();
  assert.equal(client.calls.create.length, 1);
  await p.activate(); // inside the backoff window → throttled, no new attempt
  await p.activate();
  assert.equal(client.calls.create.length, 1, 'reactivation inside backoff makes no new create');
  t += 2000; // past the window
  await p.activate();
  assert.equal(client.calls.create.length, 2, 'a reactivation past the window re-attempts');
});

test('complete() does not falsely report status→IDLE when the final status update fails (#230, #274)', async () => {
  const lines = { info: [], warn: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug() {},
  };
  let failUpdates = true;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-1' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      if (failUpdates) throw new Error('HTTP 409: non-terminal');
      return {};
    },
  });
  const p = makeProducer(client, { logger });
  await p.activate();
  await p.complete(true);
  assert.ok(
    lines.warn.some((m) => /final status update to IDLE failed/.test(m)),
    'a rejected final update is warned',
  );
  assert.ok(
    !lines.info.some((m) => /status→IDLE/.test(m)),
    'the info line does not falsely claim status→IDLE',
  );
  assert.ok(
    lines.info.some((m) => /IDLE update FAILED/.test(m)),
    'the info line reports the failed IDLE update',
  );
  // The final update is retried (not swallowed once) before giving up.
  assert.ok(
    client.calls.update.filter((u) => u.status === 'IDLE').length >= 2,
    'the final update is retried before giving up',
  );
});

test('complete() stops retrying a PERMANENT (422) status rejection immediately (issue #275, #274)', async () => {
  const lines = { info: [], warn: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug() {},
  };
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-1' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      if (req.status === 'IDLE') {
        throw Object.assign(new Error('Unprocessable Entity'), { statusCode: 422, body: 'invalid transition' });
      }
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  const p = makeProducer(client, { logger });
  await p.activate();
  await p.complete(true);
  // Exactly ONE final attempt — the 422 is permanent, so no blind retry.
  assert.equal(
    client.calls.update.filter((u) => u.status === 'IDLE').length,
    1,
    'a 422 status rejection is NOT retried',
  );
  const warn = lines.warn.find((m) => /final status update to IDLE/.test(m));
  assert.ok(warn, 'the permanent rejection is warned');
  assert.match(warn, /rejected permanently \(HTTP 422\) — not retried/, 'the warn names the permanent 422');
  assert.ok(!lines.info.some((m) => /status→IDLE/.test(m)), 'the info line does not claim IDLE');
});

test('complete() still retries a TRANSIENT (5xx) status rejection (issue #275, #274)', async () => {
  const lines = { info: [], warn: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug() {},
  };
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-1' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      if (req.status === 'IDLE') throw Object.assign(new Error('Server Error'), { statusCode: 500 });
      return { createdHistory: [] };
    },
  });
  const p = makeProducer(client, { logger });
  await p.activate();
  await p.complete(true);
  assert.ok(
    client.calls.update.filter((u) => u.status === 'IDLE').length >= 2,
    'a 5xx rejection IS retried',
  );
  const warn = lines.warn.find((m) => /final status update to IDLE/.test(m));
  assert.match(warn, /failed after \d+ attempt\(s\)/, 'a transient failure reports the retried attempt count');
});

test('a create that resolves without an agentInstanceKey stays retryable and mints + replays on a later attempt (issue #230)', async () => {
  // The no-key success path: createAgentInstance resolves but carries no key. The
  // producer must NOT disable or drop the run — it stays retryable, buffers the
  // pre-mint updates, and a later attempt that returns a key mints and replays them.
  const client = fakeClient({ noKeyTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
  });

  // First attempt resolves without a key → not minted, not disabled, still retryable.
  const ok = await p.activate();
  assert.equal(ok, false);
  assert.equal(p.active, false);
  assert.equal(client.calls.create.length, 1);

  // A turn streams in while un-minted — buffered (not dropped), no append yet.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'nk-1', content: { type: 'text', text: 'buffered' } });
  await p.drain();
  assert.equal(client.calls.update.length, 0, 'nothing appended before the mint');

  // Past the backoff window, the next attempt returns a key → mint + replay.
  t += 2000;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'nk-2', content: { type: 'text', text: 'after-mint' } });
  await p.complete(true);
  assert.equal(p.active, true, 'a later keyed attempt mints the instance');
  assert.ok(client.calls.create.length >= 2, 'the keyless attempt was retried');

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  assert.ok(
    texts.includes('buffered') && texts.includes('after-mint'),
    'the update buffered during the keyless window replays once a later attempt mints',
  );
  assert.equal(client.calls.update.filter((u) => u.status === 'IDLE').length, 1);
  assert.equal(client.calls.update.filter((u) => u.status === 'COMPLETED').length, 0);
});

test('the pre-mint replay buffer is bounded by an approximate byte budget, and the dropped count is reported (issue #230)', async () => {
  // A raw-count cap alone lets a token-chunk storm exhaust the buffer, so the buffer
  // is ALSO bounded by bytes. Once the byte budget is exceeded, further updates are
  // dropped (keeping a contiguous prefix) and the dropped count is surfaced on replay
  // so the truncation is visible rather than silent.
  const lines = { info: [], warn: [] };
  const logger = { info: (m) => lines.info.push(m), warn: (m) => lines.warn.push(m), debug() {} };
  const client = fakeClient({ failCreateTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
    // A tiny byte budget so a couple of small updates already overflow it, and a large
    // slot count so it is the BYTE cap (not the count cap) doing the bounding here.
    preMintBufferMax: 1000,
    preMintBufferMaxBytes: 120,
  });

  await p.activate();
  assert.equal(p.active, false);

  // Stream several updates while the create is still failing (inside the backoff
  // window → no re-attempt). The byte budget bounds how many are retained.
  for (const text of ['first', 'second', 'third', 'fourth', 'fifth']) {
    p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: `m-${text}`, content: { type: 'text', text } });
  }
  await p.drain();
  assert.equal(client.calls.create.length, 1, 'no re-attempt inside the backoff window');

  // Past the window, the next attempt succeeds → mint + replay of the retained prefix.
  t += 2000;
  await p.activate();
  assert.equal(p.active, true);
  // A post-mint turn now appends directly (the instance exists).
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-live', content: { type: 'text', text: 'live' } });
  await p.complete(true);

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  // Some early updates are retained (a contiguous prefix), some are dropped by the
  // byte cap — the buffer neither kept everything nor lost everything.
  assert.ok(texts.includes('first'), 'the earliest pre-mint update is retained');
  assert.ok(texts.length < 6, 'the byte budget dropped at least one buffered update');
  assert.ok(texts.includes('live'), 'the post-mint update is appended');
  // The overflow is reported (once at buffering, once with the dropped count on replay).
  assert.ok(
    lines.warn.some((m) => /pre-mint replay buffer full/.test(m)),
    'the buffer-full overflow is warned',
  );
  assert.ok(
    lines.warn.some((m) => /pre-mint update\(s\) were dropped .* truncated/.test(m)),
    'the dropped count is reported on replay so the truncation is visible',
  );
});

test('the pre-mint buffer only retains updates that persist a turn — a plan/status burst cannot starve it (issue #230)', async () => {
  // Non-history notifications (e.g. `plan`) are ignored on replay, so buffering them
  // would let a plan burst consume the caps during a create outage and drop later
  // message updates. They must be filtered out before buffering.
  const client = fakeClient({ failCreateTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
    // Only 2 slots: a naive buffer would fill them with the plan burst and drop the
    // real message updates.
    preMintBufferMax: 2,
  });

  await p.activate();
  assert.equal(p.active, false);

  // A burst of ignored plan notifications, then two real message chunks.
  for (let i = 0; i < 5; i += 1) p.ingest({ sessionUpdate: 'plan', entries: [{ content: `step ${i}` }] });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-a', content: { type: 'text', text: 'msg-a' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-b', content: { type: 'text', text: 'msg-b' } });
  await p.drain();

  // Past the window, the next attempt succeeds → mint + replay.
  t += 2000;
  await p.activate();
  assert.equal(p.active, true);
  await p.complete(true);

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  // The plan burst takes no buffer slots: both real message turns survive the 2-slot
  // buffer, and only the LATEST plan is recorded, after them.
  assert.deepEqual(texts, ['msg-a', 'msg-b', 'Plan (0/1 done):\n[ ] step 4']);
});

test('the latest pre-mint plan is replayed with a RESERVED append slot — a backlog filled by the replayed turns cannot drop it (issue #230)', async () => {
  // The plan is replayed LAST (it restates the whole plan), so if the buffered
  // message/tool turns just filled the append backlog, the naive drop-newest policy
  // would make the plan — the single most valuable turn — the first casualty. It gets
  // one reserved slot of headroom so it survives a backlog exactly at the cap.
  const client = fakeClient({ failCreateTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
    // Exactly enough backlog slots for the two replayed message turns: without the
    // reservation the plan (replayed third) would be dropped as the newest.
    maxPendingAppends: 2,
    preMintBufferMax: 10,
  });

  await p.activate();
  assert.equal(p.active, false);

  // Two real message chunks (they will fill the 2-slot backlog on replay), then a plan.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-a', content: { type: 'text', text: 'msg-a' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-b', content: { type: 'text', text: 'msg-b' } });
  p.ingest({ sessionUpdate: 'plan', entries: [{ content: 'step 0' }] });
  await p.drain();

  // Past the window, the next attempt succeeds → mint + replay.
  t += 2000;
  await p.activate();
  assert.equal(p.active, true);
  await p.complete(true);

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  // Both message turns AND the reserved plan survive the 2-slot backlog on replay.
  assert.deepEqual(texts, ['msg-a', 'msg-b', 'Plan (0/1 done):\n[ ] step 0']);
});

test('the pre-mint buffer skips metadata-only message chunks (no text/metrics) so they cannot starve it (issue #230)', async () => {
  // A message chunk with blank text and no metrics classifies to kind:'message' but
  // persists NO turn on replay (flushMessage discards it). Buffering it would let a
  // burst of such chunks consume the caps during a create outage and drop later real
  // turns. They must be filtered out before buffering, mirroring flushMessage.
  const client = fakeClient({ failCreateTimes: 1 });
  let t = Date.parse('2026-02-03T04:05:06.000Z');
  const p = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now: () => t,
    createRetryBaseMs: 1000,
    createRetryMaxMs: 30000,
    // Only 2 slots: a naive buffer would fill them with the blank chunks.
    preMintBufferMax: 2,
  });

  await p.activate();
  assert.equal(p.active, false);

  // A burst of blank-text (whitespace-only) message chunks, then two real ones.
  for (let i = 0; i < 5; i += 1) {
    p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: `blank-${i}`, content: { type: 'text', text: '   ' } });
  }
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'r-a', content: { type: 'text', text: 'real-a' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'r-b', content: { type: 'text', text: 'real-b' } });
  await p.drain();

  t += 2000;
  await p.activate();
  assert.equal(p.active, true);
  await p.complete(true);

  const texts = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0].content?.[0]?.text)
    .filter(Boolean);
  assert.deepEqual(
    texts,
    ['real-a', 'real-b'],
    'the blank message chunks were filtered; both real message turns survived the 2-slot buffer',
  );
});

test('retryPending distinguishes a transient un-minted create from a permanently disabled producer (issue #230)', async () => {
  // After the create-retry change, `active === false` no longer means "permanently
  // unavailable": a transient create rejection leaves the producer armed to retry on
  // the ACP hot path. `retryPending` exposes that transient state so the caller does
  // not misreport a recoverable run as a lost transcript.
  const client = fakeClient({ failCreate: true });
  const p = makeProducer(client);
  const ok = await p.activate();
  assert.equal(ok, false, 'a failed create does not mint');
  assert.equal(p.active, false);
  assert.equal(p.retryPending, true, 'an armed create is retry-pending, not permanently unavailable');

  // A producer with no classifier is DISABLED — it will never record a transcript, so
  // it is not retry-pending.
  const disabled = createAgentInstanceProducer({
    camunda: client,
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
    sessionAcp: {},
  });
  await disabled.activate();
  assert.equal(disabled.active, false);
  assert.equal(disabled.retryPending, false, 'a disabled producer is not retry-pending');

  // Once complete() has run its terminal path, no further retry can follow.
  await p.complete(true);
  assert.equal(p.retryPending, false, 'after finalization the producer is no longer retry-pending');
});

test('the post-mint append backlog is bounded — overflow drops the newest turn and warns once (issue #230)', async () => {
  // During an AgentInstance outage each serialized append can hang up to
  // finalizeTimeoutMs. Without a cap, ingest() could enqueue an unbounded backlog of
  // turn payloads. Once the cap is hit the newest turn is dropped (warn-once), mirroring
  // the pre-mint buffer's explicit drop policy.
  const lines = { info: [], warn: [], debug: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug: (m) => lines.debug.push(m),
  };
  /** @type {any} */ let openGate;
  const gate = new Promise((resolve) => {
    openGate = resolve;
  });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-1' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      // Hang until released so the append backlog cannot drain during the test.
      await gate;
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  const p = makeProducer(client, { logger, maxPendingAppends: 2 });
  await p.activate();
  assert.equal(p.active, true);

  // Four tool-call updates → four appendTurn calls. The first two fill the backlog
  // (one in flight on the hung update, one queued); the last two overflow and are
  // dropped.
  for (let i = 0; i < 4; i += 1) {
    p.ingest({ sessionUpdate: 'tool_call', toolCallId: `tc-${i}`, title: `t-${i}`, status: 'pending' });
  }

  const backlogWarns = lines.warn.filter((m) => /append backlog full/.test(m));
  assert.equal(backlogWarns.length, 1, 'the overflow is warned exactly once');
  assert.match(backlogWarns[0], /caps 2 turns/, 'the diagnostic reports the count cap');

  // Release the hang so the queue drains and the test does not leak a pending append.
  openGate();
  await p.drain();

  // Only the two accepted appends ever reached the SDK; the two overflow turns were
  // dropped and never enqueued.
  assert.equal(client.calls.update.length, 2, 'the two overflow turns were dropped; only two appends hit the SDK');
});

test('the post-mint append backlog is bounded by BYTES too — a large turn overflows the byte cap under the count cap (issue #230)', async () => {
  // The count cap alone can't bound memory: a handful of huge turns (e.g. a large tool
  // result) stay under maxPendingAppends yet retain unbounded bytes. The companion byte
  // cap drops the newest turn once the pending bytes would exceed it — even with plenty
  // of count headroom — and the byte cap applies to the FIRST pending append too.
  const lines = { info: [], warn: [], debug: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug: (m) => lines.debug.push(m),
  };
  /** @type {any} */ let openGate;
  const gate = new Promise((resolve) => {
    openGate = resolve;
  });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-BYTES' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      await gate; // hang so the backlog cannot drain
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  // Roomy count cap (100) but a tiny byte cap (2 KB): the byte cap must be the binding
  // constraint. Each tool_call carries a ~1.5 KB title payload.
  const big = 'x'.repeat(1500);
  const p = makeProducer(client, { logger, maxPendingAppends: 100, maxPendingAppendBytes: 2000 });
  await p.activate();
  assert.equal(p.active, true);

  // First large turn is accepted (in flight on the hung update). The second would push
  // pending bytes past 2 KB, so it is dropped despite ample count headroom.
  for (let i = 0; i < 3; i += 1) {
    p.ingest({ sessionUpdate: 'tool_call', toolCallId: `tc-${i}`, title: `${big}-${i}`, status: 'pending' });
  }

  const backlogWarns = lines.warn.filter((m) => /append backlog full/.test(m));
  assert.equal(backlogWarns.length, 1, 'the byte overflow is warned exactly once');
  assert.match(backlogWarns[0], /bytes; caps 100 turns \/ 2000 bytes/, 'the diagnostic reports the byte cap');

  openGate();
  await p.drain();

  // Only the first turn ever reached the SDK; the byte cap dropped the rest.
  assert.equal(client.calls.update.length, 1, 'the byte cap dropped the over-size turns; only one append hit the SDK');
});

test('the streaming message coalescing buffer is bounded by BYTES — a long response drops later chunks, warns once, and surfaces a truncation marker (issue #230)', async () => {
  // A single assistant message streams as many chunks coalesced in pendingMessage.texts
  // until a boundary flush. Without a cap that buffer grows unbounded before the turn is
  // ever appended (bypassing the append/pre-mint byte caps). The buffer cap drops later
  // chunks once the retained bytes would exceed it, warns once, and the flushed turn
  // carries a visible truncation marker so the dropped content is not silent.
  const lines = { info: [], warn: [], debug: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug: (m) => lines.debug.push(m),
  };
  const client = fakeClient();
  // Tiny 2 KB buffer cap; each chunk ~1.5 KB, so only the first is retained.
  const p = makeProducer(client, { logger, maxPendingMessageBytes: 2000 });
  await p.activate();
  const big = 'x'.repeat(1500);
  for (let i = 0; i < 4; i += 1) {
    p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-stream', content: { type: 'text', text: `${big}-${i}` } });
  }

  const bufWarns = lines.warn.filter((m) => /streaming message buffer full/.test(m));
  assert.equal(bufWarns.length, 1, 'the streaming-buffer overflow is warned exactly once');
  assert.match(bufWarns[0], /cap 2000 bytes/, 'the diagnostic reports the byte cap');

  await p.complete(true);

  // The coalesced ASSISTANT turn retains the first chunk plus a visible truncation marker.
  const appends = client.calls.update.filter((u) => Array.isArray(u.history) && u.history[0]?.role === 'ASSISTANT');
  assert.equal(appends.length, 1, 'the truncated response still flushes to exactly one ASSISTANT turn');
  const text = appends[0].history[0].content[0].text;
  assert.match(text, /^x{1500}-0/, 'the retained prefix (first chunk) is kept contiguous');
  assert.match(text, /assistant response truncated — exceeded the 2000-byte streaming buffer cap/, 'a truncation marker surfaces the drop');

  // The completion diagnostic quantifies the dropped streaming chunks.
  const completionLog = lines.info.find((m) => /streaming chunk\(s\) DROPPED/.test(m));
  assert.ok(completionLog, 'the completion diagnostic reports the dropped streaming chunk count');
  assert.match(completionLog, /3 streaming chunk\(s\) DROPPED/, 'all three over-cap chunks are counted');
});

test('a shaped create failure emits status/body, the redacted jobLease, model/provider, and all correlation keys (issue #230)', async () => {
  // The create-failure warning is a core observability acceptance criterion, so assert
  // the producer-level diagnostic (not just describeSdkError in isolation): a shaped SDK
  // error must surface its status + body, the REDACTED lease token, the model/provider,
  // and every correlation key — so an operator can tie the failure to the exact request.
  const lines = { info: [], warn: [], debug: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug: (m) => lines.debug.push(m),
  };
  const createError = Object.assign(new Error('Bad Request'), {
    statusCode: 400,
    body: { detail: 'stale lease fence mismatch' },
  });
  const client = fakeClient({ failCreate: true, createError });
  const p = makeProducer(client, { logger });

  const ok = await p.activate();
  assert.equal(ok, false, 'a failed create does not mint');
  assert.equal(p.active, false);

  const warn = lines.warn.find((m) => /createAgentInstance failed/.test(m));
  assert.ok(warn, 'the shaped create failure is warned');
  assert.match(warn, /status=400/, 'the HTTP status is surfaced');
  assert.match(warn, /stale lease fence mismatch/, 'the response body is surfaced');
  assert.match(warn, /message=Bad Request/, 'the error message is surfaced');
  // The lease token (FENCE99001) is redacted to a last-4 tail — never echoed verbatim.
  assert.match(warn, /jobLease=present\(…9001\)/, 'the lease token is redacted, not leaked');
  assert.ok(!warn.includes('FENCE99001'), 'the raw lease token never appears verbatim');
  assert.match(warn, /model=Opus 4\.8/, 'the model is surfaced');
  assert.match(warn, /provider=anthropic/, 'the provider is surfaced');
  // Every correlation key ties the failure back to the exact activated job.
  assert.match(warn, /jobKey=13954/, 'the jobKey correlation key is surfaced');
  assert.match(warn, /elementInstanceKey=EIK-7/, 'the elementInstanceKey correlation key is surfaced');
  assert.match(warn, /processInstanceKey=13951/, 'the processInstanceKey correlation key is surfaced');
});

test('the first per-turn append failure is warn, and repeats are debug (issue #230)', async () => {
  // An append storm (e.g. a 400/404 on every updateAgentInstance) must be visible without
  // flooding the log, so ONLY the first per-turn append failure is elevated to `warn`; the
  // rest stay `debug`. Assert that severity contract at the producer level.
  const lines = { info: [], warn: [], debug: [] };
  const logger = {
    info: (m) => lines.info.push(m),
    warn: (m) => lines.warn.push(m),
    debug: (m) => lines.debug.push(m),
  };
  const appendError = Object.assign(new Error('Not Found'), { statusCode: 404, body: 'no such instance' });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-1' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      throw appendError;
    },
  });
  const p = makeProducer(client, { logger });
  await p.activate();
  assert.equal(p.active, true, 'the instance minted (create succeeded)');

  // Two distinct messages → the boundary flushes the first, complete() flushes the second:
  // at least two append attempts, each rejected by the failing updateAgentInstance.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-a', content: { type: 'text', text: 'alpha' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-b', content: { type: 'text', text: 'beta' } });
  await p.complete(true);

  const warnAppends = lines.warn.filter((m) => /append failed/.test(m));
  const debugAppends = lines.debug.filter((m) => /append failed/.test(m));
  assert.equal(warnAppends.length, 1, 'exactly the FIRST append failure is elevated to warn');
  assert.ok(debugAppends.length >= 1, 'subsequent append failures stay at debug (no warn flood)');
  // The single warn carries the same shaped diagnostics + correlation keys.
  assert.match(warnAppends[0], /status=404/, 'the append warn surfaces the HTTP status');
  assert.match(warnAppends[0], /no such instance/, 'the append warn surfaces the response body');
  assert.match(warnAppends[0], /jobKey=13954/, 'the append warn carries the correlation keys');
});

test('leaseTokenLabel redacts short tokens to a fixed marker (no verbatim leak) (issue #230)', () => {
  assert.equal(leaseTokenLabel(undefined), 'ABSENT');
  assert.equal(leaseTokenLabel(''), 'ABSENT');
  assert.equal(leaseTokenLabel('   '), 'ABSENT');
  // A short (≤8 char) token must NOT be echoed verbatim — its last-4 tail would be
  // most or all of the value — so a fixed marker is used instead, matching the
  // producer's leaseNote() >8 threshold.
  assert.equal(leaseTokenLabel('ab'), 'present(short)');
  assert.equal(leaseTokenLabel('abcd'), 'present(short)');
  assert.ok(!leaseTokenLabel('abcd').includes('abcd'), 'the short token is not leaked verbatim');
  assert.equal(leaseTokenLabel('abcdefgh'), 'present(short)');
  assert.ok(
    !leaseTokenLabel('abcdefgh').includes('efgh'),
    'an 8-char token keeps no tail (matches leaseNote threshold)',
  );
  // A longer (>8 char) token keeps only a redacted last-4 tail for correlation.
  assert.equal(leaseTokenLabel('abcdefghi'), 'present(…fghi)');
});

// ---------------------------------------------------------------------------
// Lease plumbing (issue #230 ask 3): the job's leaseToken is submitted as jobLease
// ---------------------------------------------------------------------------
test('the activation leaseToken is submitted as jobLeaseToken (never the 8.10-rejected jobLease) on create AND every append', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'x' } });
  await p.complete(true);
  assert.ok(client.calls.create.length >= 1);
  for (const c of client.calls.create) assert.equal(c.jobLeaseToken, EXTERNAL_JOB.leaseToken);
  assert.ok(client.calls.update.length >= 1);
  for (const u of client.calls.update) assert.equal(u.jobLeaseToken, EXTERNAL_JOB.leaseToken);
  for (const c of [...client.calls.create, ...client.calls.update]) assert.ok(!("jobLease" in c), "legacy jobLease must not be sent");
});

// ---------------------------------------------------------------------------
// describeSdkError — status + body extraction for loud, diagnosable failures
// ---------------------------------------------------------------------------

test('describeSdkError reads the statusCode alias and coerces a missing/nullish status to null', () => {
  const a = describeSdkError({ statusCode: 400, body: { detail: 'lease fence mismatch' }, message: 'Bad Request' });
  assert.equal(a.status, 400);
  assert.match(a.body, /lease fence mismatch/);
  assert.equal(a.message, 'Bad Request');

  const b = describeSdkError({ response: { status: 404, data: 'not found' } });
  assert.equal(b.status, 404);
  assert.equal(b.body, 'not found');

  const c = describeSdkError(new Error('network down'));
  assert.equal(c.status, null);
  assert.equal(c.message, 'network down');

  assert.equal(describeSdkError(null).message, 'null');
});

// ---------------------------------------------------------------------------
// #229 observability — root-causable create failures, turn counters, correlation
// ---------------------------------------------------------------------------

test('describeSdkError extracts HTTP status + body from common SDK error shapes', () => {
  const a = describeSdkError({ status: 400, body: { message: 'lease fenced' }, message: 'Bad Request' });
  assert.equal(a.status, 400);
  assert.equal(a.body, JSON.stringify({ message: 'lease fenced' }));
  assert.equal(a.message, 'Bad Request');

  const b = describeSdkError({ response: { status: 404, data: 'not found' }, message: 'Not Found' });
  assert.equal(b.status, 404);
  assert.equal(b.body, 'not found');

  const c = describeSdkError(new Error('plain'));
  // Merge reconciliation (#230 × #232): the unified describeSdkError returns `null`
  // (not undefined) for a missing status — both are nullish and render identically.
  // Under node:assert/strict the two branches' expectations are irreconcilable, so
  // the single kept implementation (issue #230, which also caps/folds the body) wins.
  assert.equal(c.status, null);
  assert.equal(c.message, 'plain');

  assert.equal(describeSdkError(null).message, 'null');
});

test('describeSdkError caps an oversized response body so it cannot flood the log (issue #230)', () => {
  const huge = 'x'.repeat(5000);
  const capped = describeSdkError({ statusCode: 500, body: huge });
  assert.equal(capped.status, 500);
  assert.ok(capped.body.length < huge.length, 'the body is truncated');
  assert.ok(capped.body.startsWith('x'.repeat(500)), 'the first 500 chars are preserved');
  assert.match(capped.body, /\(5000 chars\)/, 'the original length is noted');

  // A serialized (non-string) oversized body is capped too.
  const bigObj = describeSdkError({ status: 400, body: { detail: 'y'.repeat(5000) } });
  assert.ok(bigObj.body.length <= 540, 'a serialized oversized body is bounded');

  // A short body is left intact.
  const small = describeSdkError({ statusCode: 400, body: 'short body' });
  assert.equal(small.body, 'short body');
});

// ---------------------------------------------------------------------------
// #289 review — cause-wrapped SDK errors must surface their status/body so the
// 409-adopt and permanent-4xx classification paths see them (a wrapped 409/404
// otherwise yields status===null and continues the retry loop this change stops).
// ---------------------------------------------------------------------------

test('describeSdkError walks a bounded cause chain to surface a wrapped status + body (#289)', () => {
  // A wrapped 409 "already associated" (the adopt path): status + body live only on
  // the cause, the outer error is a bare wrapper.
  const inner409 = /** @type {any} */ (new Error('element instance 247794 is already associated with agent instance 247990'));
  inner409.status = 409;
  inner409.body = { detail: 'already associated with agent instance 247990' };
  const outer409 = /** @type {any} */ (new Error('createAgentInstance failed'));
  outer409.cause = inner409;
  const d409 = describeSdkError(outer409);
  assert.equal(d409.status, 409, 'a cause-wrapped 409 surfaces its status');
  assert.match(d409.body, /already associated with agent instance 247990/, 'the cause body is surfaced');
  // …so the adopt path can parse the associated instance key off the wrapped error.
  assert.equal(parseAssociatedInstanceKey(d409), '247990', 'a wrapped 409 is adoptable');
  assert.equal(isPermanentCreateStatus(d409.status), true, 'a wrapped 409 classifies permanent');

  // A wrapped 404 "element instance is not active" (the permanent-stop path).
  const inner404 = /** @type {any} */ (new Error('element instance is not active'));
  inner404.response = { status: 404, data: 'element instance 247794 is not active' };
  const outer404 = /** @type {any} */ (new Error('createAgentInstance failed'));
  outer404.cause = inner404;
  const d404 = describeSdkError(outer404);
  assert.equal(d404.status, 404, 'a cause-wrapped 404 surfaces its status');
  assert.equal(isPermanentCreateStatus(d404.status), true, 'a wrapped 404 classifies permanent');

  // The outermost non-null status wins over a deeper contradictory one (the outermost
  // shape is the most specific surface), and a cyclic cause cannot loop.
  const cyclic = { statusCode: 500, message: 'outer' };
  cyclic.cause = { status: 409, message: 'inner', cause: cyclic };
  const dCyclic = describeSdkError(cyclic);
  assert.equal(dCyclic.status, 500, 'the outermost non-null status wins');
  assert.equal(dCyclic.message, 'outer', 'the outermost message wins');
});

test('describeSdkError prefers the outer status but falls back to the cause body (#289)', () => {
  // Status on the outer error, body only on the cause: both are surfaced.
  const inner = /** @type {any} */ (new Error('engine detail')); inner.body = 'element instance is not active';
  const outer = /** @type {any} */ (new Error('createAgentInstance failed')); outer.statusCode = 404; outer.cause = inner;
  const d = describeSdkError(outer);
  assert.equal(d.status, 404, 'the outer status is read');
  assert.equal(d.body, 'element instance is not active', 'the cause body is surfaced');
});

test('describeSdkError folds newlines and caps the message so a multiline error stays one bounded log line (issue #230)', () => {
  // A multiline body/message would split the single correlatable worker-log line, and a
  // message that embeds a large body would bypass the body cap and flood the log.
  const multiline = describeSdkError({ statusCode: 502, body: 'line1\nline2\r\nline3', message: 'oops\nsecond line' });
  assert.ok(!/\n|\r/.test(multiline.body), 'the body has no raw newlines');
  assert.ok(!/\n|\r/.test(multiline.message), 'the message has no raw newlines');
  assert.match(multiline.body, /line1.*line2.*line3/, 'the body content is preserved inline');

  // A message that embeds a huge body must be capped too — it cannot bypass the cap.
  const huge = 'z'.repeat(5000);
  const bigMessage = describeSdkError(new Error(`create failed: ${huge}`));
  assert.ok(bigMessage.message.length < huge.length, 'the message is bounded');
  assert.match(bigMessage.message, /chars\)/, 'the message notes its length when capped');
});

test('activate() rejection logs HTTP status + body + correlation + lease tail at warn (#229)', async () => {
  const client = fakeClient();
  Object.assign(client, sdkFake({ createAgentInstance: async (req) => {
    client.calls.create.push(req);
    throw { status: 400, body: { detail: 'jobLease fenced' }, message: 'Bad Request' };
  } }));
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  const ok = await p.activate();
  assert.equal(ok, false);
  const line = logger.lines.warn.find((l) => l.includes('createAgentInstance failed'));
  assert.ok(line, 'expected a create-failure warn line');
  assert.match(line, /status=400/);
  assert.match(line, /jobLease fenced/);
  assert.match(line, /jobKey=13954/);
  assert.match(line, /elementInstanceKey=EIK-7/);
  assert.match(line, /processInstanceKey=13951/);
  assert.match(line, /jobLease=present\(…/); // short token masked — not printed whole
  assert.match(line, /model=Opus 4\.8/);
  assert.match(line, /provider=anthropic/);
});

test('activate() rejection collapses a multiline error body/message to one log line (#229)', async () => {
  const client = fakeClient();
  Object.assign(client, sdkFake({ createAgentInstance: async (req) => {
    client.calls.create.push(req);
    // A pretty-printed / multiline engine error must NOT split the correlation
    // record across several worker-log lines (diagnostic dilution + log spoofing).
    throw { status: 500, body: 'line1\nline2\r\nline3', message: 'boom\ninjected: fake log line' };
  } }));
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  const ok = await p.activate();
  assert.equal(ok, false);
  const line = logger.lines.warn.find((l) => l.includes('createAgentInstance failed'));
  assert.ok(line, 'expected a create-failure warn line');
  assert.ok(!/[\r\n]/.test(line), 'the rendered SDK error must not contain CR/LF');
  assert.match(line, /body=line1 ⏎ line2 ⏎ line3/);
  assert.match(line, /message=boom ⏎ injected: fake log line/);
});

test('complete() logs a turn counter separating the 0-turns husk from a healthy run (#229, #274)', async () => {
  const client = fakeClient();
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  await p.activate();
  await p.complete(true);
  const line = logger.lines.info.find((l) => l.includes('turn(s) appended'));
  assert.ok(line, 'expected a turn-counter info line');
  assert.match(line, /0 turn\(s\) appended/);
  assert.match(line, /status→IDLE/);
  assert.match(line, /job 13954 eik EIK-7 pik 13951/);
});

test('complete(true) whose status→IDLE update is REJECTED reports the failed transition, not IDLE (#229, #274)', async () => {
  const client = fakeClient();
  Object.assign(client, sdkFake({ updateAgentInstance: async (req) => {
    client.calls.update.push(req);
    if (req.status === 'IDLE') throw { status: 409, message: 'lease expired' };
    return { createdHistory: Array.isArray(req.history) ? req.history : [] };
  } }));
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'hi' } });
  await p.complete(true);
  const line = logger.lines.info.find((l) => l.includes('turn(s) appended'));
  assert.ok(line, 'expected a turn-counter info line');
  assert.match(line, /IDLE update FAILED/);
  assert.doesNotMatch(line, /status→IDLE/);
  assert.ok(
    client.calls.update.some((r) => r.status === 'IDLE'),
    'the status→IDLE update was attempted',
  );
});

test('complete() counts appended turns (#229)', async () => {
  const client = fakeClient();
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'hello' } });
  await p.complete(true);
  const line = logger.lines.info.find((l) => l.includes('turn(s) appended'));
  assert.match(line, /1 turn\(s\) appended/);
});

test('complete() counts only ENGINE-created history — a deduplicated append does not inflate the turn counter (#229/#232)', async () => {
  // updateAgentInstance is deduplicated by historyItemId, so a retry/reactivation
  // can return 200 with an EMPTY createdHistory. The husk/healthy counter must
  // reflect what the engine actually appended, not the attempt — otherwise a
  // deduplicated no-op would masquerade as a healthy turn.
  const client = fakeClient();
  Object.assign(client, sdkFake({ updateAgentInstance: async (req) => {
    client.calls.update.push(req);
    return { createdHistory: [] }; // engine deduped: nothing new created
  } }));
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'dup' } });
  await p.complete(true);
  const line = logger.lines.info.find((l) => l.includes('turn(s) appended'));
  assert.match(line, /0 turn\(s\) appended/);
});

test('complete() falls back to +1 per append when the response omits createdHistory (#229/#232)', async () => {
  // An older engine (or a fake) that omits createdHistory must not zero the
  // counter — a genuine append is counted via the +1 fallback.
  const client = fakeClient();
  Object.assign(client, sdkFake({ updateAgentInstance: async (req) => {
    client.calls.update.push(req);
    return {}; // no createdHistory field at all
  } }));
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'x' } });
  await p.complete(true);
  const line = logger.lines.info.find((l) => l.includes('turn(s) appended'));
  assert.match(line, /1 turn\(s\) appended/);
});

test('first per-turn append failure is elevated to warn, repeats stay debug (#229)', async () => {
  const client = fakeClient();
  await (async () => {})();
  let calls = 0;
  Object.assign(client, sdkFake({ updateAgentInstance: async (req) => {
    client.calls.update.push(req);
    calls += 1;
    throw { status: 404, message: 'gone' };
  } }));
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  await p.activate();
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'a' } });
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'b' } });
  // force flush of both messages
  await p.complete(true);
  const appendWarns = logger.lines.warn.filter((l) => l.includes('updateAgentInstance append failed'));
  assert.equal(appendWarns.length, 1, 'exactly one append failure elevated to warn');
  assert.match(appendWarns[0], /status=404/);
  assert.ok(calls >= 2, 'multiple append attempts were made');
  const appendDebugs = logger.lines.debug.filter((l) => l.includes('updateAgentInstance append failed'));
  assert.ok(appendDebugs.length >= 1, 'subsequent append failures stay at debug');
});

test('#222 discard() makes a retry-pending producer inert — no final create attempt, and a late in-flight create is dropped (no orphaned mint)', async () => {
  // The setup-abort path calls discard() when a run is abandoned during setup. Unlike
  // complete(), discard() must NOT make a last-chance create attempt (that would mint
  // an instance for an abandoned run), and it must neutralise an ALREADY in-flight
  // create so its late settle cannot mint a durable instance after the runner returned
  // from the abort path — the window the suppressed advisory flags for a retry-pending
  // (`active === false`) producer.
  const warnings = [];
  let createCall = 0;
  /** @type {any} */ let releaseCreate = null;
  const createSettled = new Promise((resolve) => { releaseCreate = resolve; });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: (req) => {
      client.calls.create.push(req);
      createCall += 1;
      // The (only) create attempt hangs, then resolves with a real key AFTER discard().
      return createSettled.then(() => ({ agentInstanceKey: 'AGENT-ABANDONED' }));
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const p = makeProducer(client, {
    finalizeTimeoutMs: 20,
    logger: { info() {}, warn: (m) => warnings.push(m), debug() {} },
  });
  await p.activate(); // bounds out — the create hangs
  assert.equal(p.active, false, 'not minted yet (the create is still in flight)');
  assert.equal(p.retryPending, true, 'retry-pending: a create was attempted but not minted/finalized');
  assert.equal(client.calls.create.length, 1, 'exactly one create attempt so far');

  await p.discard();
  assert.equal(p.retryPending, false, 'discard() finalized the producer — no longer retry-pending');
  assert.equal(client.calls.create.length, 1, 'discard() did NOT make a final create attempt (unlike complete())');

  // Now let the in-flight create resolve LATE — its result must be dropped.
  releaseCreate();
  await createSettled;
  await new Promise((r) => setImmediate(r)); // let the late .then run (deterministic)
  assert.equal(p.active, false, 'the late create did NOT mint an orphaned instance after discard()');
  assert.equal(client.calls.update.length, 0, 'no updates were sent to a late-minted instance');
  assert.equal(
    client.calls.update.filter((u) => u.status === 'COMPLETED').length,
    0,
    'discard() never drives a terminal COMPLETED update',
  );
});

test('#222 discard() on an ACTIVE producer drains queued appends without a COMPLETED update', async () => {
  // For a producer that DID mint, discard() flushes already-queued appends (best
  // effort) so they are not lost, but — the run being abandoned, not completed — it
  // must not send a terminal COMPLETED status update.
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      return { agentInstanceKey: 'AGENT-LIVE' };
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const p = makeProducer(client, { finalizeTimeoutMs: 50 });
  await p.activate();
  assert.equal(p.active, true, 'minted');
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm1', content: { type: 'text', text: 'hi' } });
  await p.discard();
  assert.equal(
    client.calls.update.filter((u) => u.status === 'COMPLETED').length,
    0,
    'no COMPLETED update on a discarded (abandoned) run',
  );
  // A subsequent ingest is inert (finalized) — no resurrection.
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm2', content: { type: 'text', text: 'late' } });
  await p.drain();
  const updatesAfter = client.calls.update.length;
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm3', content: { type: 'text', text: 'later' } });
  await p.drain();
  assert.equal(client.calls.update.length, updatesAfter, 'ingest after discard() is inert (producer finalized)');
});

// ---------------------------------------------------------------------------
// ACP `plan` updates are recorded as parity-safe ASSISTANT turns (TEXT + OBJECT).
// ---------------------------------------------------------------------------

const PLAN_UPDATE = {
  sessionUpdate: 'plan',
  entries: [
    { content: 'Read the parser', priority: 'medium', status: 'completed' },
    { content: 'Add the flag', priority: 'medium', status: 'in_progress' },
  ],
  _meta: { plan: { goal: 'Add --json', items: [{ id: 1, title: 'Read the parser', status: 'done', notes: ['src/cli.rs'] }, { id: 2, title: 'Add the flag', status: 'in_progress' }] } },
};

test('buildPlanContent: a checklist for the cockpit plus the entries and full plan as an OBJECT', () => {
  const content = buildPlanContent(PLAN_UPDATE);
  assert.deepEqual(content[0], { contentType: 'TEXT', text: 'Goal: Add --json\nPlan (1/2 done):\n[x] Read the parser\n[>] Add the flag' });
  assert.equal(content[1].contentType, 'OBJECT');
  assert.equal(content[1].object.kind, PLAN_KIND);
  assert.deepEqual(content[1].object.entries[0], { content: 'Read the parser', status: 'completed', priority: 'medium' });
  assert.deepEqual(content[1].object.plan, PLAN_UPDATE._meta.plan);
  // No plan → nothing to record.
  assert.equal(buildPlanContent({ sessionUpdate: 'plan', entries: [] }), null);
  assert.equal(buildPlanContent({ sessionUpdate: 'agent_message_chunk' }), null);
  // An oversized full plan is dropped; the entries are kept.
  const huge = { ...PLAN_UPDATE, _meta: { plan: { items: [], goal: 'x'.repeat(PLAN_OBJECT_CAP_CHARS) } } };
  const capped = buildPlanContent(huge);
  assert.equal(capped[1].object.plan, undefined);
  assert.equal(capped[1].object.entries.length, 2);
});

test('buildPlanContent: the WHOLE content (unbounded ACP entries included) is capped at PLAN_OBJECT_CAP_CHARS (review round 8)', () => {
  // The agent-controlled `entries[].content` strings are otherwise unbounded, so an
  // oversized plan could pin arbitrary data in the pre-mint slot and enqueue a RESERVED
  // replay turn past the byte budget the reserved append deliberately bypasses.
  // A single huge entry: its content is truncated so the whole object fits the cap.
  const oneHuge = { sessionUpdate: 'plan', entries: [{ content: 'y'.repeat(PLAN_OBJECT_CAP_CHARS * 2), status: 'pending' }] };
  const c1 = buildPlanContent(oneHuge);
  assert.ok(JSON.stringify(c1[1].object).length <= PLAN_OBJECT_CAP_CHARS, 'single-entry object is bounded');
  assert.equal(c1[1].object.entries.length, 1, 'the entry is retained (truncated), not dropped');
  assert.ok(c1[1].object.entries[0].content.length > 0, 'some content survives');

  // Many entries that together blow the cap: trailing entries are shed until it fits,
  // and at least the first survives.
  const many = { sessionUpdate: 'plan', entries: Array.from({ length: 50 }, (_, i) => ({ content: `${i}:${'z'.repeat(2000)}`, status: 'pending' })) };
  const c2 = buildPlanContent(many);
  assert.ok(JSON.stringify(c2[1].object).length <= PLAN_OBJECT_CAP_CHARS, 'multi-entry object is bounded');
  assert.ok(c2[1].object.entries.length >= 1 && c2[1].object.entries.length < 50, 'trailing entries shed to fit');
  assert.ok(c2[1].object.entries[0].content.startsWith('0:'), 'earliest entries are kept');
});

test('buildPlanContent: a huge agent-controlled priority cannot bypass the whole-object cap', () => {
  // `priority` is copied verbatim and is otherwise unbounded; truncating only the last
  // entry's content would leave a huge priority string over the cap. The single-entry
  // shrink drops the optional priority so the object still fits.
  const oneHugePriority = {
    sessionUpdate: 'plan',
    entries: [{ content: 'do it', status: 'pending', priority: 'p'.repeat(PLAN_OBJECT_CAP_CHARS * 2) }],
  };
  const c = buildPlanContent(oneHugePriority);
  assert.ok(JSON.stringify(c[1].object).length <= PLAN_OBJECT_CAP_CHARS, 'object bounded despite huge priority');
  assert.equal(c[1].object.entries.length, 1, 'the entry is retained');
  assert.equal(c[1].object.entries[0].priority, undefined, 'the oversized priority is dropped');
});

test('buildPlanContent: a normal-sized priority is preserved (only bounded when shrinking)', () => {
  const c = buildPlanContent({ sessionUpdate: 'plan', entries: [{ content: 'do it', status: 'pending', priority: 'high' }] });
  assert.equal(c[1].object.entries[0].priority, 'high', 'nonstandard/normal priority metadata survives when it fits');
});

test('buildPlanContent: shedding a many-entry plan keeps the largest fitting prefix (binary search)', () => {
  // Regression for the O(n²) re-serialize-per-drop shed: with many small entries the prefix
  // is found by binary search. Assert the result is the exact largest fitting prefix.
  const entries = Array.from({ length: 400 }, (_, i) => ({ content: `${i}:${'z'.repeat(200)}`, status: 'pending' }));
  const c = buildPlanContent({ sessionUpdate: 'plan', entries });
  const kept = c[1].object.entries.length;
  assert.ok(JSON.stringify(c[1].object).length <= PLAN_OBJECT_CAP_CHARS, 'kept prefix fits the cap');
  assert.ok(kept >= 1 && kept < 400, 'trailing entries shed to fit');
  assert.ok(c[1].object.entries[0].content.startsWith('0:'), 'earliest entries are kept');
  // The prefix is maximal: keeping one more entry would exceed the cap.
  const oneMore = JSON.stringify({ kind: c[1].object.kind, entries: entries.slice(0, kept + 1) }).length;
  assert.ok(oneMore > PLAN_OBJECT_CAP_CHARS, 'kept prefix is the largest that fits');
});

test('a plan update appends one ASSISTANT turn per distinct plan', async () => {
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();
  p.ingest(PLAN_UPDATE);
  p.ingest(PLAN_UPDATE); // unchanged resend → no new turn
  p.ingest({ ...PLAN_UPDATE, entries: PLAN_UPDATE.entries.map((e) => ({ ...e, status: 'completed' })), _meta: undefined });
  await p.drain();
  const turns = client.calls.update.filter((u) => Array.isArray(u.history)).map((u) => u.history[0]);
  assert.equal(turns.length, 2);
  assert.equal(turns[0].role, 'ASSISTANT');
  assert.equal(turns[0].toolCalls, undefined);
  // #247: a plan turn is EXEMPT from the per-activation namespace — its id is the stable
  // content-addressed `plan:${hash}` (like the CONFIGURATION turn), so an identical plan
  // re-emitted by a resumed activation dedups instead of duplicating.
  assert.ok(turns[0].historyItemId.startsWith('plan:'), turns[0].historyItemId);
  assert.ok(!turns[0].historyItemId.startsWith(`${NS}:`), turns[0].historyItemId);
  assert.notEqual(turns[0].historyItemId, turns[1].historyItemId);
  assert.equal(turns[1].content[0].text, 'Plan (2/2 done):\n[x] Read the parser\n[x] Add the flag');
});

test('a plan turn keeps a STABLE historyItemId across activations so a re-emitted plan dedups (#247, review round 9)', async () => {
  // Unlike message/tool-call turns, a plan turn is content-addressed and represents
  // idempotent LATEST state. A resumed activation (new lease) whose in-memory dedup sets
  // start empty will re-emit the same latest plan; if the id were per-activation
  // namespaced the engine would see a NEW id and append a DUPLICATE plan turn. Keying on
  // the stable `plan:${hash}` lets the engine's history-item dedup collapse the resend.
  const c1 = fakeClient();
  const p1 = makeProducer(c1, { job: { ...EXTERNAL_JOB, leaseToken: 'LEASE-A' } });
  await p1.activate();
  p1.ingest(PLAN_UPDATE);
  await p1.complete(true);

  const c2 = fakeClient();
  const p2 = makeProducer(c2, { job: { ...EXTERNAL_JOB, leaseToken: 'LEASE-B' } });
  await p2.activate();
  p2.ingest(PLAN_UPDATE);
  await p2.complete(true);

  const planId = (client) =>
    client.calls.update
      .filter((u) => Array.isArray(u.history))
      .map((u) => u.history[0].historyItemId)
      .find((h) => h.startsWith('plan:'));
  // Sanity: the resumed activation DID namespace an ordinary message turn differently…
  assert.ok(planId(c1) && planId(c2), 'both activations recorded the plan turn');
  // …but the plan id is identical across the two distinct leases, so the engine dedups it.
  assert.equal(planId(c1), planId(c2));
});

test('recordPlans:false (NANO_AGENT_PLAN=off) keeps plan updates out of the history', async () => {
  const client = fakeClient();
  const p = makeProducer(client, { recordPlans: false });
  await p.activate();
  p.ingest(PLAN_UPDATE);
  await p.drain();
  assert.equal(client.calls.update.filter((u) => Array.isArray(u.history)).length, 0);
});

test('the facade exposes appendedTurns + sawPlan for the empty-job detector (issue #275)', async () => {
  // The worker's empty-job detector reads `producer.appendedTurns` / `producer.sawPlan`
  // to tell a genuinely-engaged ACP run from a protocol-mismatched husk that appended
  // nothing. Lock in that surface: a fresh producer reads 0/false; a plan update latches
  // sawPlan even before any turn persists; an appended message advances appendedTurns.
  const client = fakeClient();
  const p = makeProducer(client);
  assert.equal(p.appendedTurns, 0, 'no turns appended yet');
  assert.equal(p.sawPlan, false, 'no plan seen yet');
  await p.activate();
  p.ingest(PLAN_UPDATE);
  assert.equal(p.sawPlan, true, 'a plan update latches sawPlan');
  p.ingest({ sessionUpdate: 'agent_message_chunk', messageId: 'm-1', content: { type: 'text', text: 'hello' } });
  await p.drain();
  assert.ok(p.appendedTurns >= 1, 'an appended message turn advances appendedTurns');
});

test('a plan dropped for a full append backlog does not poison the dedup marker (records on resend)', async () => {
  // The dedup marker (`lastPlanId`) must advance only when the plan turn was actually
  // enqueued. If a plan is DROPPED because the append backlog is full, a later resend
  // of the SAME plan must still be recorded — not silently skipped as a duplicate of a
  // turn that was never persisted.
  let updateCalls = 0;
  /** @type {any} */ let releaseFirst;
  const firstGate = new Promise((resolve) => { releaseFirst = resolve; });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'A' }; },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      updateCalls += 1;
      if (updateCalls === 1) await firstGate; // first append hangs, occupying the only slot
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  const p = makeProducer(client, { maxPendingAppends: 1 });
  await p.activate();

  // Occupy the single backlog slot with a hanging tool_call append.
  p.ingest({ sessionUpdate: 'tool_call', toolCallId: 't1', title: 'grep', status: 'pending' });
  // The plan cannot enqueue (backlog full) and is dropped — its dedup marker must NOT advance.
  p.ingest(PLAN_UPDATE);
  await new Promise((r) => setImmediate(r));
  assert.equal(client.calls.update.length, 1, 'only the tool_call enqueued; the plan was dropped');

  // Free the slot, then resend the SAME plan: it must now be recorded, not deduped away.
  releaseFirst();
  await new Promise((r) => setImmediate(r));
  p.ingest(PLAN_UPDATE);
  await p.drain();

  const planTurns = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0])
    .filter((h) => h.historyItemId.includes('plan:'));
  assert.equal(planTurns.length, 1, 'the resent plan is recorded after the backlog drains');
});

test('a plan append that REJECTS does not advance the dedup marker (records on resend) — review round 3', async () => {
  // The queued SDK call swallows updateAgentInstance failures, so `appendTurn` enqueuing
  // a turn is NOT proof it was persisted. The dedup marker must advance only after the
  // append settles SUCCESSFULLY: a rejected (or timed-out) plan append leaves no history
  // turn, so a later resend of the SAME plan must still be recorded, not skipped.
  let updateCalls = 0;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'A' }; },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      updateCalls += 1;
      if (updateCalls === 1) throw new Error('boom: transient AgentInstance outage');
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  const p = makeProducer(client);
  await p.activate();

  // First plan append is attempted but REJECTS (swallowed by the queue) → marker unchanged.
  p.ingest(PLAN_UPDATE);
  await p.drain();
  assert.equal(client.calls.update.length, 1, 'the first plan append was attempted');

  // Resend the SAME plan: because the first never persisted, it must be recorded now.
  p.ingest(PLAN_UPDATE);
  await p.drain();

  const planTurns = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0])
    .filter((h) => h.historyItemId.includes('plan:'));
  assert.equal(planTurns.length, 2, 'the resent plan is recorded after the first append failed');
});

test('a plan resent while its first append is still in-flight does not enqueue a duplicate — review round 3', async () => {
  // Advancing the dedup marker only on a settled-successful append opens a window where a
  // resend could race the in-flight append and double-record it. An `inFlightPlanId`
  // guard prevents a duplicate enqueue while the first append is still settling.
  /** @type {any} */ let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let updateCalls = 0;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); return { agentInstanceKey: 'A' }; },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      updateCalls += 1;
      if (updateCalls === 1) await gate; // first plan append hangs (in-flight)
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  const p = makeProducer(client);
  await p.activate();

  p.ingest(PLAN_UPDATE); // enqueues the first plan append (hangs)
  await new Promise((r) => setImmediate(r));
  p.ingest(PLAN_UPDATE); // resend while in-flight → must NOT enqueue a duplicate
  await new Promise((r) => setImmediate(r));
  const midFlight = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .filter((h) => h.history[0].historyItemId.includes('plan:')).length;
  assert.equal(midFlight, 1, 'the resend did not enqueue a duplicate while the first was in-flight');

  release();
  await p.drain();
  const planTurns = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0])
    .filter((h) => h.historyItemId.includes('plan:'));
  assert.equal(planTurns.length, 1, 'exactly one plan turn recorded after the in-flight append settled');
});

test('re-emitting an EARLIER plan (A → B → A) does not enqueue a duplicate append — review round 4', async () => {
  // The dedup must remember EVERY recorded plan hash, not just the most recent one.
  // A scalar last-hash marker would let a re-emitted earlier plan (A after B) pass the
  // check and enqueue a second append for A, violating the one-turn-per-distinct-plan
  // contract. Track the full set of recorded hashes so A stays deduped after B.
  const client = fakeClient();
  const p = makeProducer(client);
  await p.activate();

  const planA = PLAN_UPDATE;
  const planB = { ...PLAN_UPDATE, entries: PLAN_UPDATE.entries.map((e) => ({ ...e, status: 'completed' })), _meta: undefined };

  p.ingest(planA); // A → recorded
  await p.drain();
  p.ingest(planB); // B → recorded
  await p.drain();
  p.ingest(planA); // A again → must be deduped (already recorded), NOT re-enqueued
  await p.drain();

  const planTurns = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .map((u) => u.history[0])
    .filter((h) => h.historyItemId.includes('plan:'));
  assert.equal(planTurns.length, 2, 'A and B each recorded once; the re-emitted A is deduped');
  assert.notEqual(planTurns[0].historyItemId, planTurns[1].historyItemId);
});

// ---------------------------------------------------------------------------
// #289 — create-failure classification: adopt a 409 conflict, stop on permanent 4xx
// ---------------------------------------------------------------------------

test('parseAssociatedInstanceKey extracts the existing instance key from a 409 body/message', () => {
  assert.equal(
    parseAssociatedInstanceKey({ message: 'Conflict', body: 'element instance 247794 is already associated with agent instance 247990' }),
    '247990',
  );
  // From the message too, with quoting and casing tolerance.
  assert.equal(
    parseAssociatedInstanceKey({ message: 'Already associated with agent instance "300209"', body: null }),
    '300209',
  );
  // Non-conflict shapes yield null.
  assert.equal(parseAssociatedInstanceKey({ message: 'element instance is not active', body: null }), null);
  assert.equal(parseAssociatedInstanceKey(null), null);
  assert.equal(parseAssociatedInstanceKey({}), null);
});

test('isPermanentCreateStatus treats 4xx as permanent except 429/408', () => {
  assert.equal(isPermanentCreateStatus(400), true);
  assert.equal(isPermanentCreateStatus(404), true);
  assert.equal(isPermanentCreateStatus(409), true);
  assert.equal(isPermanentCreateStatus(429), false);
  assert.equal(isPermanentCreateStatus(408), false);
  assert.equal(isPermanentCreateStatus(500), false);
  assert.equal(isPermanentCreateStatus(null), false);
});

test('#289: a 409 "already associated" ADOPTS the existing instance instead of re-creating', async () => {
  // The create rejects with a 409 naming an existing agent instance (the retry/
  // reactivation case). The producer must adopt N, not retry the create.
  const err409 = Object.assign(new Error('Conflict'), {
    statusCode: 409,
    body: 'element instance EIK-7 is already associated with agent instance 999777',
  });
  let createCalls = 0;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      createCalls += 1;
      client.calls.create.push(req);
      throw err409;
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  const active = await p.activate();
  assert.equal(active, true, 'activation reports active after adopting the existing instance');
  assert.equal(p.agentInstanceKey, '999777', 'the named instance key is adopted');
  assert.equal(createCalls, 1, 'the create was NOT retried — the 409 conflict is permanent');
  assert.ok(logger.lines.info.some((l) => /ADOPTED/.test(l) && /999777/.test(l)), 'the adoption is logged');

  // A subsequent append targets the adopted instance key.
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'hello' }, messageId: 'm-1' });
  await p.drain();
  assert.ok(client.calls.update.some((u) => u.agentInstanceKey === '999777'), 'appends target the adopted instance');
});

test('#289: adoption replays the pre-mint buffer against the adopted instance', async () => {
  const err409 = Object.assign(new Error('Conflict'), {
    status: 409,
    body: 'already associated with agent instance 555',
  });
  let firstCall = true;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      client.calls.create.push(req);
      // Reject the initial activate() create with a transient error so the instance
      // stays un-minted while an ACP update buffers, THEN a retry hits the 409 adopt.
      if (firstCall) { firstCall = false; throw new Error('transient'); }
      throw err409;
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: Array.isArray(req.history) ? req.history : [] };
    },
  });
  // A mutable clock so the hot-path retry clears the exponential-backoff window.
  let clock = Date.parse('2026-02-03T04:05:06.000Z');
  const p = makeProducer(client, { logger: nullLogger, now: () => clock });
  await p.activate(); // transient failure → retryPending, un-minted
  assert.equal(p.agentInstanceKey, null);
  // Buffer an update while un-minted, then drive a hot-path retry that adopts.
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'buffered' }, messageId: 'm-9' });
  clock += 60000; // advance well past the create-retry backoff window
  await p.activate(); // retry → 409 adopt
  assert.equal(p.agentInstanceKey, '555');
  await p.drain();
  const appended = client.calls.update
    .filter((u) => Array.isArray(u.history))
    .flatMap((u) => u.history)
    .some((h) => (h.content || []).some((c) => c.text === 'buffered'));
  assert.ok(appended, 'the pre-mint buffered turn is replayed against the adopted instance');
});

test('#289: a permanent 4xx create rejection (404) STOPS retrying and disables the producer', async () => {
  const err404 = Object.assign(new Error('Not Found'), {
    statusCode: 404,
    body: 'element instance EIK-7 is not active',
  });
  let createCalls = 0;
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => {
      createCalls += 1;
      client.calls.create.push(req);
      throw err404;
    },
    updateAgentInstance: async (req) => {
      client.calls.update.push(req);
      return { createdHistory: [] };
    },
  });
  const logger = recordingLogger();
  const p = makeProducer(client, { logger });
  const active = await p.activate();
  assert.equal(active, false, 'activation is not active after a permanent rejection');
  assert.equal(p.retryPending, false, 'the producer is disabled, not retry-pending');
  assert.equal(createCalls, 1, 'a permanent 404 is not retried');
  assert.ok(logger.lines.warn.some((l) => /not retried — the rejection is permanent/.test(l) && /404/.test(l)), 'the permanent rejection is logged');

  // A further ingest does nothing (disabled) and complete() makes no final attempt.
  p.ingest({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'x' }, messageId: 'm-1' });
  await p.complete(true);
  assert.equal(createCalls, 1, 'complete() makes no final create attempt for a permanently-disabled producer');
});

test('#289: unavailableReason reports which precondition failed', () => {
  // Missing SDK create/update.
  const noCreate = createAgentInstanceProducer({
    camunda: sdkFake({ updateAgentInstance() {} }),
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
  });
  assert.match(noCreate.unavailableReason, /SDK lacks createAgentInstance/);

  // Not an external agent job (no lease token).
  const notExternal = createAgentInstanceProducer({
    camunda: fakeClient(),
    job: { jobKey: '1', elementInstanceKey: 'EIK' },
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
  });
  assert.match(notExternal.unavailableReason, /not an external agent job/);

  // A fully usable producer reports null.
  const ok = makeProducer(fakeClient());
  assert.equal(ok.unavailableReason, null);
});

test('#289 review: a permanent create rejection reports permanentlyRejected (status), not a construction-time unavailableReason', async () => {
  // After a permanent 4xx create rejection the producer is `disabled`, but its
  // construction-time preconditions were VALID — so `unavailableReason` (which reports
  // only unmet preconditions) stays null. The worker must instead read
  // `permanentlyRejected` to log "activation attempted but permanently rejected
  // (HTTP N)", not the misleading "activation not attempted: unknown precondition".
  const err404 = Object.assign(new Error('Not Found'), {
    statusCode: 404,
    body: 'element instance EIK-7 is not active',
  });
  const client = sdkFake({
    calls: { create: [], update: [] },
    createAgentInstance: async (req) => { client.calls.create.push(req); throw err404; },
    updateAgentInstance: async (req) => { client.calls.update.push(req); return { createdHistory: [] }; },
  });
  const p = makeProducer(client, { logger: recordingLogger() });
  // Before activation nothing was rejected.
  assert.equal(p.permanentlyRejected, null, 'no rejection before activate()');
  const active = await p.activate();
  assert.equal(active, false, 'a permanent rejection does not activate');
  assert.equal(p.retryPending, false, 'a permanently rejected producer is not retry-pending');
  assert.equal(p.permanentlyRejected, 404, 'the permanent rejection status is surfaced to the worker');
  assert.equal(
    p.unavailableReason,
    null,
    'unavailableReason stays null — the preconditions were valid, the engine rejected the attempt',
  );
});

test('#289 review: permanentlyRejected is null for a usable producer and for an unmet precondition', () => {
  // A healthy producer: no rejection.
  const ok = makeProducer(fakeClient());
  assert.equal(ok.permanentlyRejected, null);

  // A construction-time precondition failure (missing SDK) is reported via
  // unavailableReason, NOT permanentlyRejected — the two are distinct signals.
  const noCreate = createAgentInstanceProducer({
    camunda: sdkFake({ updateAgentInstance() {} }),
    job: EXTERNAL_JOB,
    profile: PROFILE,
    envelope: ENVELOPE,
    logger: nullLogger,
    now,
  });
  assert.equal(noCreate.permanentlyRejected, null, 'an unmet precondition is not a permanent rejection');
  assert.match(noCreate.unavailableReason, /SDK lacks createAgentInstance/);
});
