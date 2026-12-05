// Unit tests for the sandboxed agent-worker plumbing (issue #8, increment 1):
// task-envelope normalization, secret resolution, result envelope, profile
// normalization, and (Docker-gated) container execution + disk hygiene.
import './test-support/hermetic-service.mjs'; // issue #325: no real LaunchAgents/units
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';

import { mkdtempSync, mkdirSync, writeFileSync, rmSync, existsSync, utimesSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, delimiter } from 'node:path';

import {
  normalizeTaskEnvelope,
  collectEnvelopeFrom,
  classifyRepoEnvelope,
  isPlausibleRepoUrl,
  parseLinkedResources,
  pickLinkedResource,
  resolveBrokerRestConfig,
  resolveAutoRestConfig,
  resolveWorkerEngineBase,
  resolveWorkerPollEngineBase,
  resolveLinkedPromptBase,
  resourceContentUrl,
  fetchLinkedResourceContent,
  resolveLinkedPrompt,
  resolveLinkedPromptSource,
  normalizeRestBase,
  coerceBool,
  coerceInt,
  deepMerge,
  resolveJobSecrets,
  makeSecretResolver,
  buildAgentPayload,
  buildResultEnvelope,
  buildWorldMarker,
  parseAgentResultObject,
  readAgentResultFile,
  parseResultFromStdout,
  pickAgentResult,
  sanitizeResultVars,
  resultVarsFromAcpOutcome,
  resolveAgentResultWithNudge,
  parseEnvPairs,
  parseJobTypeFlags,
  derivePollTimeoutMs,
  normalizeEnvMap,
  normalizeArgList,
  hasValuelessArg,
  shQuote,
  buildAgentCommandLine,
  extractVersionToken,
  probeAgentCliVersion,
  reapAgentContainers,
  diskBudgetOk,
  normalizeStoredProfile,
  applyAssign,
  jobTypeMatrix,
  diffJobTypes,
  resolveAssignInputs,
  containerEngineAvailable,
  runAgentJob,
  sampleSubtreeCpu,
  sampleSubtreeCpuPs,
  sampleWorkspaceCpu,
  sampleWorkspaceCpuProc,
  sampleWorkspaceCpuLsof,
  createIdleLivenessMonitor,
  pidSetChanged,
  resolveLivenessOverrides,
  parsePsTime,
  provisionRepo,
  finalizeGit,
  runGit,
  sanitizeBranchSegment,
  shouldPreserveRunDir,
  computeRelayCloseReason,
  describeGitFailure,
  boundGitOutput,
  reconcileAgentPr,
  resolveCommitterIdentity,
  isPlaceholderEmail,
  reapAgentRunDirs,
  agentRunsRoot,
  reclaimOrphanNamespaces,
  allocateWorkerNamespace,
  authUrl,
  githubCloneToken,
  primeGhAuthToken,
  ghAuthTokenFromCli,
  ghAuthEnv,
  redactToken,
  ProvisionError,
  AGENT_TASK_NS,
  AGENT_RESULT_KEY,
  LINKED_RESOURCES_HEADER,
  DEFAULT_PROMPT_LINK_NAME,
  RESULT_SENTINEL,
  RESERVED_RESULT_KEYS,
  SANDBOXES,
  EDITOR_NOOP_ENV,
  EDITOR_NOOP_VALUE,
} from './c8ctl-plugin.js';

test('coerceBool handles strings, bools, and defaults', () => {
  assert.equal(coerceBool('true'), true);
  assert.equal(coerceBool('FALSE'), false);
  assert.equal(coerceBool('1'), true);
  assert.equal(coerceBool('off'), false);
  assert.equal(coerceBool(undefined, true), true);
  assert.equal(coerceBool('nonsense', true), true);
  assert.equal(coerceBool(true), true);
});

test('coerceInt parses ints and falls back', () => {
  assert.equal(coerceInt('42', 0), 42);
  assert.equal(coerceInt('', 7), 7);
  assert.equal(coerceInt(undefined, 7), 7);
  assert.equal(coerceInt('abc', 9), 9);
});

test('deepMerge overrides win and nest', () => {
  const base = { a: 1, nested: { x: 1, y: 2 } };
  const over = { a: 2, nested: { y: 3, z: 4 } };
  assert.deepEqual(deepMerge(base, over), { a: 2, nested: { x: 1, y: 3, z: 4 } });
});

test('collectEnvelopeFrom expands dotpath keys and JSON blob', () => {
  const flat = collectEnvelopeFrom({
    [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
    [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
  });
  assert.equal(flat.repository.url, 'https://github.com/o/r.git');
  assert.equal(flat.task.allowPr, 'true');

  const blob = collectEnvelopeFrom({ [AGENT_TASK_NS]: '{"branch":{"push":false}}' });
  assert.equal(blob.branch.push, false);
});

test('normalizeTaskEnvelope: variables override headers, coercion applied', () => {
  const headers = {
    [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
    [`${AGENT_TASK_NS}.repository.provider`]: 'github',
    [`${AGENT_TASK_NS}.branch.push`]: 'true',
    [`${AGENT_TASK_NS}.task.allowPr`]: 'false',
    [`${AGENT_TASK_NS}.task.maxIterations`]: '5',
  };
  const variables = {
    [`${AGENT_TASK_NS}.task.allowPr`]: 'true', // override wins
    prompt: 'do the thing',
  };
  const env = normalizeTaskEnvelope(headers, variables);
  assert.equal(env.schemaVersion, 1);
  assert.equal(env.repository.url, 'https://github.com/o/r.git');
  assert.equal(env.repository.provider, 'github');
  assert.equal(env.repository.submodules, false);
  assert.equal(env.branch.push, true);
  assert.equal(env.task.allowPr, true, 'variable override should win');
  assert.equal(env.task.maxIterations, 5);
  assert.equal(env.task.prompt, 'do the thing');
});

test('normalizeTaskEnvelope: maps branch-scoped/partial clone fields (issue #91)', () => {
  const headers = {
    [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
  };
  const variables = {
    [`${AGENT_TASK_NS}.repository.singleBranch`]: 'true',
    [`${AGENT_TASK_NS}.repository.filter`]: 'blob:none',
    [`${AGENT_TASK_NS}.repository.depth`]: '1',
    [`${AGENT_TASK_NS}.repository.baseRef`]: 'main',
    [`${AGENT_TASK_NS}.repository.baseSha`]: 'deadbeef',
    [`${AGENT_TASK_NS}.repository.sha`]: 'cafebabe',
    [`${AGENT_TASK_NS}.repository.cloneTimeoutMs`]: '600000',
  };
  const env = normalizeTaskEnvelope(headers, variables);
  assert.equal(env.repository.singleBranch, true, 'string "true" coerces to boolean');
  assert.equal(env.repository.filter, 'blob:none');
  assert.equal(env.repository.depth, 1);
  assert.equal(env.repository.baseRef, 'main');
  assert.equal(env.repository.baseSha, 'deadbeef');
  assert.equal(env.repository.sha, 'cafebabe', 'dedicated commit-sha field is carried through');
  assert.equal(env.repository.cloneTimeoutMs, 600000, 'string coerces to int');
});

test('normalizeTaskEnvelope: new clone fields default to today’s behavior when absent', () => {
  const env = normalizeTaskEnvelope({ [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git' }, {});
  assert.equal(env.repository.singleBranch, false, 'absent singleBranch is false');
  assert.equal(env.repository.filter, undefined, 'absent filter is undefined');
  assert.equal(env.repository.baseRef, undefined);
  assert.equal(env.repository.baseSha, undefined);
  assert.equal(env.repository.sha, undefined);
  assert.equal(env.repository.cloneTimeoutMs, undefined);
});

test('normalizeTaskEnvelope: appendPrompt (reserved) is concatenated verbatim onto the header base', () => {
  const headers = { [`${AGENT_TASK_NS}.task.prompt`]: 'BASE PROMPT' };
  const variables = { [`${AGENT_TASK_NS}.task.appendPrompt`]: '\n\n---\n\nEXTRA' };
  const env = normalizeTaskEnvelope(headers, variables);
  assert.equal(env.task.prompt, 'BASE PROMPT\n\n---\n\nEXTRA');
});

test('normalizeTaskEnvelope: a plain appendPrompt variable also appends (no injected separator)', () => {
  const env = normalizeTaskEnvelope(
    { [`${AGENT_TASK_NS}.task.prompt`]: 'BASE' },
    { appendPrompt: 'SUFFIX' },
  );
  // Verbatim concat — the model owns any separator, so none is inserted by the harness.
  assert.equal(env.task.prompt, 'BASESUFFIX');
});

test('normalizeTaskEnvelope: a null/empty appendPrompt leaves the base prompt untouched', () => {
  const base = { [`${AGENT_TASK_NS}.task.prompt`]: 'BASE' };
  assert.equal(normalizeTaskEnvelope(base, { appendPrompt: null }).task.prompt, 'BASE');
  assert.equal(normalizeTaskEnvelope(base, { appendPrompt: '' }).task.prompt, 'BASE');
  assert.equal(normalizeTaskEnvelope(base, {}).task.prompt, 'BASE');
});

test('normalizeTaskEnvelope: appendPrompt also composes onto a base delivered as a plain prompt var', () => {
  const env = normalizeTaskEnvelope({}, { prompt: 'BASE', appendPrompt: '+MORE' });
  assert.equal(env.task.prompt, 'BASE+MORE');
});

// ---- Linked resources → live agent prompt (issue #63) ---------------------

test('normalizeTaskEnvelope: basePromptOverride (linked resource) wins over the header task.prompt', () => {
  const env = normalizeTaskEnvelope(
    { [`${AGENT_TASK_NS}.task.prompt`]: 'BAKED HEADER PROMPT' },
    { [`${AGENT_TASK_NS}.task.appendPrompt`]: '\n\n---\n\nEXTRA' },
    { basePromptOverride: 'LIVE RESOURCE PROMPT' },
  );
  // The override supplies the base; appendPrompt still concatenates verbatim.
  assert.equal(env.task.prompt, 'LIVE RESOURCE PROMPT\n\n---\n\nEXTRA');
});

test('normalizeTaskEnvelope: a null/absent basePromptOverride falls back to the header chain', () => {
  const headers = { [`${AGENT_TASK_NS}.task.prompt`]: 'BAKED' };
  assert.equal(normalizeTaskEnvelope(headers, {}, { basePromptOverride: null }).task.prompt, 'BAKED');
  assert.equal(normalizeTaskEnvelope(headers, {}, {}).task.prompt, 'BAKED');
  assert.equal(normalizeTaskEnvelope(headers, {}).task.prompt, 'BAKED');
});

test('normalizeTaskEnvelope: an empty-string basePromptOverride wins (resource resolved to empty)', () => {
  const env = normalizeTaskEnvelope(
    { [`${AGENT_TASK_NS}.task.prompt`]: 'BAKED' },
    {},
    { basePromptOverride: '' },
  );
  assert.equal(env.task.prompt, '');
});

test('parseLinkedResources: parses a JSON-string header, an array, and tolerates junk', () => {
  const arr = [{ resourceKey: '42', resourceType: 'RESOURCE', linkName: 'prompt' }];
  assert.deepEqual(parseLinkedResources({ [LINKED_RESOURCES_HEADER]: JSON.stringify(arr) }), arr);
  assert.deepEqual(parseLinkedResources({ [LINKED_RESOURCES_HEADER]: arr }), arr);
  assert.deepEqual(parseLinkedResources({}), []);
  assert.deepEqual(parseLinkedResources({ [LINKED_RESOURCES_HEADER]: '' }), []);
  assert.deepEqual(parseLinkedResources({ [LINKED_RESOURCES_HEADER]: 'not json' }), []);
  assert.deepEqual(parseLinkedResources({ [LINKED_RESOURCES_HEADER]: '{"not":"array"}' }), []);
  // entries without a resourceKey are dropped
  assert.deepEqual(parseLinkedResources({ [LINKED_RESOURCES_HEADER]: '[{"linkName":"prompt"}]' }), []);
});

test('pickLinkedResource: selects the entry whose linkName matches (default prompt)', () => {
  const list = [
    { resourceKey: '1', linkName: 'schema' },
    { resourceKey: '2', linkName: 'prompt' },
    { resourceKey: '3', linkName: 'prompt' },
  ];
  assert.equal(pickLinkedResource(list).resourceKey, '2'); // first match wins
  assert.equal(pickLinkedResource(list, 'schema').resourceKey, '1');
  assert.equal(pickLinkedResource(list, 'absent'), null);
  assert.equal(pickLinkedResource([]), null);
  assert.equal(DEFAULT_PROMPT_LINK_NAME, 'prompt');
});

test('resourceContentUrl: builds the /content/binary endpoint, trimming a trailing slash', () => {
  assert.equal(
    resourceContentUrl('http://localhost:8080/', '42'),
    'http://localhost:8080/v2/resources/42/content/binary',
  );
  assert.equal(
    resourceContentUrl('http://localhost:8080', 'abc'),
    'http://localhost:8080/v2/resources/abc/content/binary',
  );
});

test('resolveBrokerRestConfig: env base URL + optional bearer token', () => {
  const keys = ['NANO_REST_URL', 'NANO_BASE_URL', 'NANO_REST_TOKEN', 'NANO_AGENTIC_URL', 'NANO_AGENTIC_SECRET', 'NANO_AGENTIC_TOKEN'];
  const prev = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  try {
    for (const k of keys) delete process.env[k];
    process.env.NANO_REST_URL = 'http://broker:9999';
    process.env.NANO_REST_TOKEN = 'tok-123';
    const cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.baseUrl, 'http://broker:9999');
    assert.equal(cfg.token, 'tok-123');
  } finally {
    for (const k of keys) {
      if (prev[k] === undefined) delete process.env[k]; else process.env[k] = prev[k];
    }
  }
});

test('resolveBrokerRestConfig: agentic token only forwarded when same-origin as REST URL', () => {
  const keys = ['NANO_REST_URL', 'NANO_BASE_URL', 'NANO_REST_TOKEN', 'NANO_AGENTIC_URL', 'NANO_AGENTIC_SECRET', 'NANO_AGENTIC_TOKEN'];
  const prev = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  try {
    for (const k of keys) delete process.env[k];
    // Different-origin REST host with only an agentic token set: no leak.
    process.env.NANO_REST_URL = 'http://broker:9999';
    process.env.NANO_AGENTIC_URL = 'http://hub:8080';
    process.env.NANO_AGENTIC_TOKEN = 'identity-tok';
    let cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.baseUrl, 'http://broker:9999');
    assert.equal(cfg.token, '', 'agentic token must not leak to a different-origin REST host');
    // Same-origin single-token deployment: agentic token IS forwarded.
    process.env.NANO_AGENTIC_URL = 'http://broker:9999';
    cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.token, 'identity-tok');
    // An explicit REST token always wins regardless of origin.
    process.env.NANO_AGENTIC_URL = 'http://hub:8080';
    process.env.NANO_REST_TOKEN = 'rest-tok';
    cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.token, 'rest-tok');
  } finally {
    for (const k of keys) {
      if (prev[k] === undefined) delete process.env[k]; else process.env[k] = prev[k];
    }
  }
});

test('resolveBrokerRestConfig: NANO_AGENTIC_SECRET honours same-origin gate and outranks legacy token', () => {
  const keys = ['NANO_REST_URL', 'NANO_BASE_URL', 'NANO_REST_TOKEN', 'NANO_AGENTIC_URL', 'NANO_AGENTIC_SECRET', 'NANO_AGENTIC_TOKEN'];
  const prev = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
  try {
    for (const k of keys) delete process.env[k];
    // (1) Different-origin REST host with only the identity secret set: no leak.
    process.env.NANO_REST_URL = 'http://broker:9999';
    process.env.NANO_AGENTIC_URL = 'http://hub:8080';
    process.env.NANO_AGENTIC_SECRET = 'ident-secret';
    let cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.token, '', 'agentic secret must not leak to a different-origin REST host');
    // (2) Same-origin single-token deployment: the identity secret IS forwarded.
    process.env.NANO_AGENTIC_URL = 'http://broker:9999';
    cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.token, 'ident-secret', 'agentic secret forwarded same-origin');
    // (3) Secret outranks the legacy NANO_AGENTIC_TOKEN alias when both are set.
    process.env.NANO_AGENTIC_TOKEN = 'legacy-tok';
    cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.token, 'ident-secret', 'NANO_AGENTIC_SECRET wins over the legacy NANO_AGENTIC_TOKEN alias');
    // An explicit REST token still wins over everything, regardless of origin.
    process.env.NANO_AGENTIC_URL = 'http://hub:8080';
    process.env.NANO_REST_TOKEN = 'rest-tok';
    cfg = resolveBrokerRestConfig(process.env);
    assert.equal(cfg.token, 'rest-tok');
  } finally {
    for (const k of keys) {
      if (prev[k] === undefined) delete process.env[k]; else process.env[k] = prev[k];
    }
  }
});

test('fetchLinkedResourceContent: GETs /content/binary and decodes UTF-8 (with bearer when set)', async () => {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url, init });
    return { ok: true, status: 200, text: async () => 'LIVE PROMPT BODY' };
  };
  const body = await fetchLinkedResourceContent('77', { baseUrl: 'http://b', token: 'T', fetchImpl });
  assert.equal(body, 'LIVE PROMPT BODY');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'http://b/v2/resources/77/content/binary');
  assert.equal(calls[0].init.method, 'GET');
  assert.equal(calls[0].init.headers.Authorization, 'Bearer T');
});

test('fetchLinkedResourceContent: no Authorization header when unauthenticated', async () => {
  let seen;
  const fetchImpl = async (_url, init) => { seen = init; return { ok: true, status: 200, text: async () => 'x' }; };
  await fetchLinkedResourceContent('1', { baseUrl: 'http://b', token: '', fetchImpl });
  assert.equal(seen.headers.Authorization, undefined);
});

test('fetchLinkedResourceContent: a non-2xx (e.g. 406/404) throws a provisioning error', async () => {
  const fetchImpl = async () => ({ ok: false, status: 406, text: async () => '' });
  await assert.rejects(
    () => fetchLinkedResourceContent('9', { baseUrl: 'http://b', fetchImpl }),
    /prompt resource 9 fetch failed: HTTP 406/,
  );
});

test('fetchLinkedResourceContent: a network error throws a provisioning error', async () => {
  const fetchImpl = async () => { throw new Error('ECONNREFUSED'); };
  await assert.rejects(
    () => fetchLinkedResourceContent('9', { baseUrl: 'http://b', fetchImpl }),
    /prompt resource 9 fetch failed: ECONNREFUSED/,
  );
});

test('resolveLinkedPrompt: returns null when the job declares no prompt link (fallback path)', async () => {
  const fetchImpl = async () => { throw new Error('should not be called'); };
  const out = await resolveLinkedPrompt({}, { baseUrl: 'http://b', fetchImpl });
  assert.equal(out, null);
  const out2 = await resolveLinkedPrompt(
    { [LINKED_RESOURCES_HEADER]: '[{"resourceKey":"5","linkName":"schema"}]' },
    { baseUrl: 'http://b', fetchImpl },
  );
  assert.equal(out2, null);
});

test('resolveLinkedPrompt: fetches the prompt-linked resource and returns its content + key', async () => {
  const fetchImpl = async (url) => {
    assert.equal(url, 'http://b/v2/resources/42/content/binary');
    return { ok: true, status: 200, text: async () => '# Live prompt' };
  };
  const out = await resolveLinkedPrompt(
    { [LINKED_RESOURCES_HEADER]: JSON.stringify([{ resourceKey: '42', resourceType: 'RESOURCE', linkName: 'prompt' }]) },
    { baseUrl: 'http://b', fetchImpl },
  );
  assert.equal(out.basePrompt, '# Live prompt');
  assert.equal(out.resourceKey, '42');
  assert.equal(out.linkName, 'prompt');
});

test('resolveLinkedPrompt: a declared-but-unfetchable prompt resource propagates the provisioning error', async () => {
  const fetchImpl = async () => ({ ok: false, status: 404, text: async () => '' });
  await assert.rejects(
    () => resolveLinkedPrompt(
      { [LINKED_RESOURCES_HEADER]: JSON.stringify([{ resourceKey: '7', linkName: 'prompt' }]) },
      { baseUrl: 'http://b', fetchImpl },
    ),
    /prompt resource 7 fetch failed: HTTP 404/,
  );
});

test('fetchLinkedResourceContent: authHeaders map wins over token and is forwarded verbatim', async () => {
  let seen;
  const fetchImpl = async (_url, init) => { seen = init; return { ok: true, status: 200, text: async () => 'x' }; };
  await fetchLinkedResourceContent('1', {
    baseUrl: 'http://b',
    token: 'IGNORED',
    authHeaders: { Authorization: 'Bearer FROM_CLIENT', 'X-Extra': '1' },
    fetchImpl,
  });
  assert.equal(seen.headers.Authorization, 'Bearer FROM_CLIENT');
  assert.equal(seen.headers['X-Extra'], '1');
});

test('fetchLinkedResourceContent: an empty authHeaders map means unauthenticated (no Authorization)', async () => {
  let seen;
  const fetchImpl = async (_url, init) => { seen = init; return { ok: true, status: 200, text: async () => 'x' }; };
  // A NONE-auth client returns {}; it must win over a stray token → no header sent.
  await fetchLinkedResourceContent('1', { baseUrl: 'http://b', token: 'STRAY', authHeaders: {}, fetchImpl });
  assert.equal(seen.headers.Authorization, undefined);
});

test('normalizeRestBase: strips trailing slashes and an optional /v2 so resourceContentUrl re-adds it once', () => {
  assert.equal(normalizeRestBase('http://merlin.local:8080/v2'), 'http://merlin.local:8080');
  assert.equal(normalizeRestBase('http://merlin.local:8080/v2/'), 'http://merlin.local:8080');
  assert.equal(normalizeRestBase('http://merlin.local:8080/'), 'http://merlin.local:8080');
  assert.equal(normalizeRestBase('http://merlin.local:8080'), 'http://merlin.local:8080');
  // Round-trip: the normalized base yields exactly one /v2 in the content URL.
  assert.equal(
    resourceContentUrl(normalizeRestBase('http://merlin.local:8080/v2'), '42'),
    'http://merlin.local:8080/v2/resources/42/content/binary',
  );
});

test('resolveLinkedPromptSource: derives base + auth from the activating client', async () => {
  await withCleanAutoHome(async () => {
      const camunda = {
        getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }),
        getAuthHeaders: async () => ({ Authorization: 'Bearer CLIENT_TOKEN' }),
      };
      const src = await resolveLinkedPromptSource(camunda, {});
      assert.equal(src.baseUrl, 'http://merlin.local:8080');
      assert.deepEqual(src.authHeaders, { Authorization: 'Bearer CLIENT_TOKEN' });
  });
});

test('resolveLinkedPromptSource: NANO_REST_URL / NANO_REST_TOKEN override the client (operator escape hatch)', async () => {
  await withCleanAutoHome(async () => {
      const camunda = {
        getConfig: () => ({ restAddress: 'http://should-not-use:8080' }),
        getAuthHeaders: async () => ({ Authorization: 'Bearer CLIENT' }),
      };
      const src = await resolveLinkedPromptSource(camunda, {
        NANO_REST_URL: 'http://override:9000',
        NANO_REST_TOKEN: 'OP',
      });
      assert.equal(src.baseUrl, 'http://override:9000');
      assert.deepEqual(src.authHeaders, { Authorization: 'Bearer OP' });
  });
});

test('resolveLinkedPromptSource: a client without getConfig/getAuthHeaders degrades gracefully (no throw)', async () => {
  await withCleanAutoHome(async () => {
    // With no explicit override and no usable profile, the shared resolver
    // degrades to the localhost default (never throws); the caller then reuses it
    // in place of the old empty-string sentinel.
    const src = await resolveLinkedPromptSource({}, {});
    assert.equal(src.baseUrl, 'http://localhost:8080');
    assert.equal(src.authHeaders, undefined);
    // A throwing client is swallowed, not propagated.
    const throwing = { getConfig: () => { throw new Error('boom'); }, getAuthHeaders: async () => { throw new Error('boom'); } };
    const src2 = await resolveLinkedPromptSource(throwing, {});
    assert.equal(src2.baseUrl, 'http://localhost:8080');
    assert.equal(src2.authHeaders, undefined);
  });
});

test('resolveLinkedPromptSource: a pre-resolved baseUrl is reused verbatim (no config read) while auth is still resolved per call', async () => {
  await withCleanAutoHome(async () => {
    // The per-job hot path passes the once-at-startup resolveWorkerEngineBase
    // result so the resolver skips its own config.json read. The pre-resolved
    // base must win over what the client's profile would otherwise yield, and
    // auth headers must still come from the (possibly rotating) client.
    const camunda = {
      getConfig: () => ({ restAddress: 'http://pre-resolved:8080/v2' }),
      getAuthHeaders: async () => ({ Authorization: '******' }),
    };
    const src = await resolveLinkedPromptSource(camunda, {}, { baseUrl: 'http://pre-resolved:8080' });
    assert.equal(src.baseUrl, 'http://pre-resolved:8080');
    assert.deepEqual(src.authHeaders, { Authorization: '******' });
    // A cross-origin pre-resolved base never receives the profile's implicit SDK
    // credentials (PR #316 review: same-origin gate).
    const cross = await resolveLinkedPromptSource(camunda, {}, { baseUrl: 'http://other-host:8080' });
    assert.equal(cross.authHeaders, undefined);
  });
});

// ---------------------------------------------------------------------------
// resolveAutoRestConfig — the `--auto` engine-read base must follow the ACTIVE
// c8ctl profile (the same client that activates jobs), never a localhost
// default (jwulf/c8ctl-plugin-nano#93). Run each case under a throwaway
// C8CTL_NANO_HOME with no config.json so readConfig() yields {} (no stray
// cfg.nanoUrl), and with the NANO_* env override keys cleared.
// ---------------------------------------------------------------------------
const AUTO_ENV_KEYS = [
  'NANO_REST_URL', 'NANO_BASE_URL', 'NANO_REST_TOKEN',
  'NANO_AGENTIC_URL', 'NANO_AGENTIC_SECRET', 'NANO_AGENTIC_TOKEN',
];

function withCleanAutoHome(fn) {
  const home = mkdtempSync(join(tmpdir(), 'c8ctl-auto-route-'));
  const prevHome = process.env.C8CTL_NANO_HOME;
  const prevEnv = Object.fromEntries(AUTO_ENV_KEYS.map((k) => [k, process.env[k]]));
  process.env.C8CTL_NANO_HOME = home;
  for (const k of AUTO_ENV_KEYS) delete process.env[k];
  const cleanup = () => {
    if (prevHome === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prevHome;
    for (const k of AUTO_ENV_KEYS) { if (prevEnv[k] === undefined) delete process.env[k]; else process.env[k] = prevEnv[k]; }
    rmSync(home, { recursive: true, force: true });
  };
  let result;
  try {
    result = fn(home);
  } catch (err) {
    cleanup();
    throw err;
  }
  // Defer cleanup until an async callback settles so its env/home isolation
  // outlives its awaits; a sync callback cleans up immediately.
  if (result && typeof result.then === 'function') {
    return Promise.resolve(result).finally(cleanup);
  }
  cleanup();
  return result;
}

// RED (route): with no explicit override, the `--auto` reader base is derived
// from the activating client's profile REST address, NOT http://localhost:8080.
test('resolveAutoRestConfig: derives the base from the active c8ctl profile (not localhost)', () => {
  withCleanAutoHome(() => {
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    const cfg = resolveAutoRestConfig(camunda, process.env);
    assert.equal(cfg.baseUrl, 'http://merlin.local:8080');
    assert.notEqual(cfg.baseUrl, 'http://localhost:8080');
  });
});

// GUARD (parity): the `--auto` job-type reader and the job-activation client
// MUST resolve to the same base URL for a given profile — they must never
// diverge. defaultC8RestReader builds its restAddress as `${baseUrl}/v2`, so
// that reconstructed address must equal the client's own restAddress.
test('resolveAutoRestConfig: reader base matches the job-activation client base (no divergence)', () => {
  withCleanAutoHome(() => {
    const restAddress = 'http://merlin.local:8080/v2';
    const camunda = { getConfig: () => ({ restAddress }) };
    const cfg = resolveAutoRestConfig(camunda, process.env);
    // Mirror defaultC8RestReader's `${base}/v2` construction.
    const readerAddress = `${String(cfg.baseUrl).replace(/\/+$/, '')}/v2`;
    assert.equal(readerAddress, restAddress);
  });
});

// An explicit NANO_REST_URL / NANO_BASE_URL / cfg.nanoUrl override still wins
// over the profile (operator escape hatch) — matching resolveBrokerRestConfig
// precedence and the workaround documented in the issue.
test('resolveAutoRestConfig: explicit NANO_REST_URL overrides the profile', () => {
  withCleanAutoHome(() => {
    process.env.NANO_REST_URL = 'http://override:9000';
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    const cfg = resolveAutoRestConfig(camunda, process.env);
    assert.equal(cfg.baseUrl, 'http://override:9000');
  });
});

test('resolveAutoRestConfig: cfg.nanoUrl override (the documented band-aid) wins over the profile', () => {
  withCleanAutoHome((home) => {
    writeFileSync(join(home, 'config.json'), JSON.stringify({ nanoUrl: 'http://from-config:8080' }));
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    const cfg = resolveAutoRestConfig(camunda, process.env);
    assert.equal(cfg.baseUrl, 'http://from-config:8080');
  });
});

// A client without getConfig (or one that throws) degrades to the localhost
// default rather than throwing — the reader is still constructed, and the poll
// loop retries.
test('resolveAutoRestConfig: degrades to the localhost default when the client exposes no restAddress', () => {
  withCleanAutoHome(() => {
    assert.equal(resolveAutoRestConfig({}, process.env).baseUrl, 'http://localhost:8080');
    assert.equal(resolveAutoRestConfig(null, process.env).baseUrl, 'http://localhost:8080');
    const throwing = { getConfig: () => { throw new Error('boom'); } };
    assert.equal(resolveAutoRestConfig(throwing, process.env).baseUrl, 'http://localhost:8080');
  });
});

// ---------------------------------------------------------------------------
// resolveWorkerEngineBase — the ONE canonical worker engine-base resolver that
// every site (job read, linked-prompt fetch, status column, agentic channel)
// derives from (jwulf/c8ctl-plugin-nano#107). Precedence:
//   explicit override (NANO_REST_URL → NANO_BASE_URL → cfg.nanoUrl)
//     → active c8ctl profile restAddress → localhost default.
// ---------------------------------------------------------------------------
test('resolveWorkerEngineBase: profile-only (no NANO_*/nanoUrl) resolves to the profile restAddress', () => {
  withCleanAutoHome(() => {
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    assert.equal(resolveWorkerEngineBase(camunda, process.env), 'http://merlin.local:8080');
  });
});

test('resolveWorkerEngineBase: explicit NANO_REST_URL / NANO_BASE_URL / cfg.nanoUrl win over the profile', () => {
  withCleanAutoHome((home) => {
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    assert.equal(
      resolveWorkerEngineBase(camunda, { NANO_REST_URL: 'http://rest-override:9000' }),
      'http://rest-override:9000',
    );
    assert.equal(
      resolveWorkerEngineBase(camunda, { NANO_BASE_URL: 'http://base-override:9100' }),
      'http://base-override:9100',
    );
    writeFileSync(join(home, 'config.json'), JSON.stringify({ nanoUrl: 'http://from-config:8080' }));
    assert.equal(resolveWorkerEngineBase(camunda, {}), 'http://from-config:8080');
  });
});

test('resolveWorkerEngineBase: no override + no usable profile → localhost default (never throws)', () => {
  withCleanAutoHome(() => {
    assert.equal(resolveWorkerEngineBase(undefined, {}), 'http://localhost:8080');
    assert.equal(resolveWorkerEngineBase({}, {}), 'http://localhost:8080');
    const throwing = { getConfig: () => { throw new Error('boom'); } };
    assert.equal(resolveWorkerEngineBase(throwing, {}), 'http://localhost:8080');
  });
});

// resolveWorkerPollEngineBase — the base reported in the supervisor activity
// marker's ENGINE column: the engine the worker actually POLLS JOBS from (the SDK
// client's own profile restAddress), NOT the NANO_* / cfg.nanoUrl override that
// resolveWorkerEngineBase prefers for auxiliary REST reads. This keeps the ENGINE
// column honest when an override redirects reads but job activation still targets
// the profile engine (jwulf/c8ctl-plugin-nano#108 review advisory).
test('resolveWorkerPollEngineBase: prefers the profile restAddress even when a NANO_* override is set', () => {
  withCleanAutoHome((home) => {
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    // Override wins for the canonical (reads) resolver, but the poll engine is the profile.
    assert.equal(resolveWorkerEngineBase(camunda, { NANO_REST_URL: 'http://rest-override:9000' }), 'http://rest-override:9000');
    assert.equal(resolveWorkerPollEngineBase(camunda, { NANO_REST_URL: 'http://rest-override:9000' }), 'http://merlin.local:8080');
    writeFileSync(join(home, 'config.json'), JSON.stringify({ nanoUrl: 'http://from-config:8080' }));
    assert.equal(resolveWorkerPollEngineBase(camunda, {}), 'http://merlin.local:8080');
  });
});

test('resolveWorkerPollEngineBase: falls back to the canonical resolver when no usable profile base', () => {
  withCleanAutoHome(() => {
    // No profile base → canonical resolver: override wins, else localhost.
    assert.equal(resolveWorkerPollEngineBase({ getConfig: () => ({}) }, { NANO_REST_URL: 'http://rest-override:9000' }), 'http://rest-override:9000');
    assert.equal(resolveWorkerPollEngineBase(undefined, {}), 'http://localhost:8080');
    const throwing = { getConfig: () => { throw new Error('boom'); } };
    assert.equal(resolveWorkerPollEngineBase(throwing, {}), 'http://localhost:8080');
  });
});

// resolveLinkedPromptBase — the linked-prompt fetch base. The prompt resourceKey
// is BROKER-LOCAL, so the base must track the polling engine (the broker the SDK
// activated the job against), NOT the NANO_BASE_URL / cfg.nanoUrl auxiliary-read
// overrides — those would point the fetch at an engine that never issued the
// resourceKey and 404 it while activation still succeeds
// (jwulf/c8ctl-plugin-nano#108 review advisory). NANO_REST_URL stays an explicit
// escape hatch (e.g. a same-broker caching proxy).
test('resolveLinkedPromptBase: prefers the polling engine over NANO_BASE_URL / cfg.nanoUrl overrides', () => {
  withCleanAutoHome((home) => {
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    // NANO_BASE_URL steers auxiliary reads, but the broker-local prompt base stays the polling engine.
    assert.equal(resolveWorkerEngineBase(camunda, { NANO_BASE_URL: 'http://base-override:9100' }), 'http://base-override:9100');
    assert.equal(resolveLinkedPromptBase(camunda, { NANO_BASE_URL: 'http://base-override:9100' }), 'http://merlin.local:8080');
    // cfg.nanoUrl likewise must not divert the broker-local prompt fetch.
    writeFileSync(join(home, 'config.json'), JSON.stringify({ nanoUrl: 'http://from-config:8080' }));
    assert.equal(resolveLinkedPromptBase(camunda, {}), 'http://merlin.local:8080');
  });
});

test('resolveLinkedPromptBase: NANO_REST_URL remains an explicit escape hatch; no profile → polling-base fallback chain', () => {
  withCleanAutoHome(() => {
    const camunda = { getConfig: () => ({ restAddress: 'http://merlin.local:8080/v2' }) };
    // NANO_REST_URL wins even over the profile (same-broker proxy escape hatch).
    assert.equal(resolveLinkedPromptBase(camunda, { NANO_REST_URL: 'http://proxy:9000' }), 'http://proxy:9000');
    // No usable profile base → poll-engine fallback (canonical resolver): NANO_BASE_URL/localhost.
    assert.equal(resolveLinkedPromptBase({ getConfig: () => ({}) }, { NANO_BASE_URL: 'http://base-override:9100' }), 'http://base-override:9100');
    assert.equal(resolveLinkedPromptBase(undefined, {}), 'http://localhost:8080');
    const throwing = { getConfig: () => { throw new Error('boom'); } };
    assert.equal(resolveLinkedPromptBase(throwing, {}), 'http://localhost:8080');
  });
});

test('buildResultEnvelope: records the resolved promptResourceKey for audit', () => {
  const withKey = buildResultEnvelope({ ok: true, stdout: '' }, { sandbox: 'none', promptResourceKey: '42' });
  assert.equal(withKey.promptResourceKey, '42');
  const without = buildResultEnvelope({ ok: true, stdout: '' }, { sandbox: 'none' });
  assert.equal('promptResourceKey' in without, false);
});

test('buildResultEnvelope: records the agent\'s ACP outcome when it reported one', () => {
  const outcome = { status: 'completed', summary: 'Opened PR #5' };
  assert.deepEqual(buildResultEnvelope({ ok: true, stdout: '', acpOutcome: outcome }, { sandbox: 'none' }).outcome, outcome);
  assert.equal('outcome' in buildResultEnvelope({ ok: true, stdout: '' }, { sandbox: 'none' }), false);
});

// Worker-level integration of the blocked-ACP completion contract (#263). The
// individual seams (resolveAgentResultWithNudge, the readAgentResultFile ??
// parseResultFromStdout ?? resultVarsFromAcpOutcome fallback, buildResultEnvelope)
// are unit-tested elsewhere, but the runner's completion assembly is where they
// compose — a regression in the wiring (re-emit not skipped, outcome vars not
// merged into the completion, or the envelope losing `outcome`) would slip past
// the seam-level tests. `assembleWorkerCompletion` mirrors the runner's exact
// steps (c8ctl-plugin.js: the nudge call + outcome adoption, then the rawResult
// fallback + sanitize + envelope + settleJob.complete payload) so this test pins
// the observable completion contract without exporting the whole workAgent closure.
async function assembleWorkerCompletion({ result, resultFile, rerun }) {
  // Mirror the runner: one bounded re-emit nudge, then adopt its outcome/stdout.
  const { stdout, nudged, truncated, acpOutcome } = await resolveAgentResultWithNudge({ result, resultFile, rerun });
  result.stdout = stdout;
  if (nudged) {
    result.nudgedForResult = true;
    if (truncated) result.truncated = true;
    result.acpOutcome = acpOutcome;
  }
  // Mirror the runner's result read: file -> stdout sentinel -> ACP outcome vars,
  // preferring the first candidate with EFFECTIVE vars so an empty result file
  // does not shadow a usable blocked outcome (#263).
  const rawResult = pickAgentResult(
    () => readAgentResultFile(resultFile),
    () => parseResultFromStdout(result.stdout),
    () => resultVarsFromAcpOutcome(result.acpOutcome),
  );
  const resultVars = sanitizeResultVars(rawResult);
  const resultEnvelope = buildResultEnvelope(result, { sandbox: 'none' });
  // Mirror settleJob.complete's variable payload.
  return {
    completeVars: { ...resultVars, [AGENT_RESULT_KEY]: resultEnvelope, output: result.stdout, exitCode: 0 },
    nudged,
  };
}

test('worker completion: a blocked ACP outcome with no result file/sentinel escalates and records the envelope outcome (#263)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nudge-worker-'));
  try {
    const resultFile = join(dir, 'result.json'); // deliberately never written
    const outcome = { status: 'blocked', summary: 'need a deploy token' };
    let rerunCalls = 0;
    const rerun = async () => { rerunCalls += 1; return { ok: true, stdout: '' }; };
    const result = { ok: true, stdout: 'work log, no machine-readable result', acpOutcome: outcome };

    const { completeVars, nudged } = await assembleWorkerCompletion({ result, resultFile, rerun });

    // The re-emit turn is SKIPPED: a blocked outcome is already an actionable result.
    assert.equal(nudged, false, 're-emit nudge must be skipped for a blocked outcome');
    assert.equal(rerunCalls, 0, 'the rerun harness must not be invoked');

    // settleJob.complete receives the escalation contract vars.
    assert.equal(completeVars.status, 'blocked');
    assert.equal(completeVars.summary, 'need a deploy token');
    assert.equal(completeVars.question, 'need a deploy token');

    // ...and io.nanobpm.agentResult.outcome is still present on the envelope.
    assert.deepEqual(completeVars[AGENT_RESULT_KEY].outcome, outcome);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('worker completion: an empty result file does NOT shadow a blocked ACP outcome (#263)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nudge-worker-'));
  try {
    const resultFile = join(dir, 'result.json');
    // The agent wrote a result file, but it carries no effective vars (empty
    // object). Raw `??` precedence would let this present-but-empty object win
    // over the blocked outcome, forcing a needless nudge and dropping the
    // escalation vars from the completion. pickAgentResult must prefer the
    // blocked outcome instead.
    writeFileSync(resultFile, '{}');
    const outcome = { status: 'blocked', summary: 'need a deploy token' };
    let rerunCalls = 0;
    const rerun = async () => { rerunCalls += 1; return { ok: true, stdout: '' }; };
    const result = { ok: true, stdout: 'work log, empty result file', acpOutcome: outcome };

    const { completeVars, nudged } = await assembleWorkerCompletion({ result, resultFile, rerun });

    assert.equal(nudged, false, 'the blocked outcome short-circuits the nudge despite the empty file');
    assert.equal(rerunCalls, 0, 'the rerun harness must not be invoked');
    assert.equal(completeVars.status, 'blocked');
    assert.equal(completeVars.summary, 'need a deploy token');
    assert.equal(completeVars.question, 'need a deploy token');
    assert.deepEqual(completeVars[AGENT_RESULT_KEY].outcome, outcome);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('worker completion: a null-valued-only result file does NOT shadow a blocked ACP outcome (#263)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nudge-worker-'));
  try {
    const resultFile = join(dir, 'result.json');
    // `{"status":null}` survives sanitizeResultVars key-wise but carries no
    // effective value. A key-count-only predicate would let it win over the
    // blocked outcome; pickAgentResult must ignore null values and prefer the
    // outcome so the escalation vars survive.
    writeFileSync(resultFile, '{"status":null}');
    const outcome = { status: 'blocked', summary: 'need a deploy token' };
    let rerunCalls = 0;
    const rerun = async () => { rerunCalls += 1; return { ok: true, stdout: '' }; };
    const result = { ok: true, stdout: 'work log, null-valued result file', acpOutcome: outcome };

    const { completeVars, nudged } = await assembleWorkerCompletion({ result, resultFile, rerun });

    assert.equal(nudged, false, 'the blocked outcome short-circuits the nudge despite the null-valued file');
    assert.equal(rerunCalls, 0, 'the rerun harness must not be invoked');
    assert.equal(completeVars.status, 'blocked');
    assert.equal(completeVars.summary, 'need a deploy token');
    assert.equal(completeVars.question, 'need a deploy token');
    assert.deepEqual(completeVars[AGENT_RESULT_KEY].outcome, outcome);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('worker completion: a blocked ACP outcome first reported on the re-emit turn still escalates and records the envelope outcome (#263)', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nudge-worker-'));
  try {
    const resultFile = join(dir, 'result.json'); // never written by either turn
    // First turn wrote no result and reported no outcome -> a nudge fires. The
    // re-emit turn reports `blocked` via _meta.outcome but still writes no
    // file/sentinel; the runner adopts that outcome.
    const rerunOutcome = { status: 'blocked', summary: 'still stuck: missing secret' };
    let rerunCalls = 0;
    const rerun = async () => { rerunCalls += 1; return { ok: true, stdout: 'still no result', acpOutcome: rerunOutcome }; };
    const result = { ok: true, stdout: 'first turn, no result', acpOutcome: null };

    const { completeVars, nudged } = await assembleWorkerCompletion({ result, resultFile, rerun });

    assert.equal(nudged, true, 'a first turn with no result/outcome gets one nudge');
    assert.equal(rerunCalls, 1, 'the rerun harness is invoked exactly once');
    assert.equal(completeVars.status, 'blocked');
    assert.equal(completeVars.summary, 'still stuck: missing secret');
    assert.equal(completeVars.question, 'still stuck: missing secret');
    assert.deepEqual(completeVars[AGENT_RESULT_KEY].outcome, rerunOutcome);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});


test('normalizeTaskEnvelope: no repository when url absent', () => {
  const env = normalizeTaskEnvelope({}, {});
  assert.equal(env.repository, undefined);
  assert.equal(env.branch.push, true); // default
  assert.deepEqual(env.setup.commands, []);
  assert.equal(env.task.allowPr, false);
});

// ---- issue #129: repository-envelope classification (fail-closed on a
// half-specified repo block; safe temp-cwd default for the truly repo-less) ----

test('isPlausibleRepoUrl: accepts real clone targets, rejects unusable strings', () => {
  for (const ok of [
    'https://github.com/o/r.git',
    'http://gitea.local/o/r',
    'ssh://git@host/o/r.git',
    'git://host/o/r.git',
    'git@github.com:o/r.git',
    'file:///srv/repos/r.git',
    '/srv/repos/r.git',
    './r',
    '../sibling/r',
    'C:\\repo',
    'C:/repo',
    '\\\\server\\share\\repo',
    '.\\r',
    '..\\sibling\\r',
  ]) {
    assert.equal(isPlausibleRepoUrl(ok), true, `should accept ${ok}`);
  }
  for (const bad of ['', '   ', 'not-a-url', 'github.com/o/r', 'file://', 'r.git']) {
    assert.equal(isPlausibleRepoUrl(bad), false, `should reject ${JSON.stringify(bad)}`);
  }
});

test('classifyRepoEnvelope: no repository block → repo-less (present:false, not malformed)', () => {
  const c = classifyRepoEnvelope({}, {});
  assert.deepEqual(c, { present: false, url: null, malformed: false });
});

test('classifyRepoEnvelope: a valid url → present, carried, not malformed', () => {
  const c = classifyRepoEnvelope(
    { [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git' },
    {},
  );
  assert.equal(c.present, true);
  assert.equal(c.url, 'https://github.com/o/r.git');
  assert.equal(c.malformed, false);
});

test('classifyRepoEnvelope: repository fields present but url absent → malformed', () => {
  const c = classifyRepoEnvelope(
    {
      [`${AGENT_TASK_NS}.repository.provider`]: 'github',
      [`${AGENT_TASK_NS}.repository.ref`]: 'main',
    },
    {},
  );
  assert.deepEqual(c, { present: true, url: null, malformed: true });
});

test('classifyRepoEnvelope: a present-but-blank url with other fields → malformed', () => {
  const c = classifyRepoEnvelope(
    {
      [`${AGENT_TASK_NS}.repository.url`]: '   ',
      [`${AGENT_TASK_NS}.repository.ref`]: 'main',
    },
    {},
  );
  assert.deepEqual(c, { present: true, url: null, malformed: true });
});

test('classifyRepoEnvelope: ONLY a blank/whitespace url, no other fields → malformed (intent)', () => {
  // Spelling out `repository.url` at all is intent to clone, so even a lone
  // blank url must fail-closed rather than silently degrade to a repo-less run.
  for (const blank of ['', '   ']) {
    const c = classifyRepoEnvelope(
      { [`${AGENT_TASK_NS}.repository.url`]: blank },
      {},
    );
    assert.deepEqual(c, { present: true, url: null, malformed: true });
  }
  // Whole-envelope JSON form of the same lone-blank-url case.
  const cJson = classifyRepoEnvelope(
    { [AGENT_TASK_NS]: JSON.stringify({ repository: { url: '' } }) },
    {},
  );
  assert.deepEqual(cJson, { present: true, url: null, malformed: true });
});

test('classifyRepoEnvelope: a non-empty but unusable url → malformed (with url echoed)', () => {
  const c = classifyRepoEnvelope(
    { [`${AGENT_TASK_NS}.repository.url`]: 'github.com/o/r' },
    {},
  );
  assert.equal(c.present, true);
  assert.equal(c.url, 'github.com/o/r');
  assert.equal(c.malformed, true);
});

test('classifyRepoEnvelope: variables override headers (whole-envelope JSON supported)', () => {
  const c = classifyRepoEnvelope(
    { [AGENT_TASK_NS]: JSON.stringify({ repository: { url: '' } }) },
    { [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git' },
  );
  assert.equal(c.malformed, false);
  assert.equal(c.url, 'https://github.com/o/r.git');
});

test('normalizeTaskEnvelope: provider is lowercased so downstream comparisons work', () => {
  const env = normalizeTaskEnvelope(
    {
      [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
      [`${AGENT_TASK_NS}.repository.provider`]: 'GitHub',
    },
    {},
  );
  assert.equal(env.repository.provider, 'github');
});

test('resolveJobSecrets: host resolver reads env, reports missing', async () => {
  const resolver = makeSecretResolver('host');
  process.env.__NANO_TEST_SECRET = 'shhh';
  try {
    const env = normalizeTaskEnvelope(
      { [`${AGENT_TASK_NS}.setup.secretRefs`]: undefined },
      {},
    );
    env.setup.secretRefs = ['__NANO_TEST_SECRET', '__NANO_MISSING_SECRET'];
    const { resolved, missing } = await resolveJobSecrets(resolver, env);
    assert.equal(resolved.__NANO_TEST_SECRET, 'shhh');
    assert.deepEqual(missing, ['__NANO_MISSING_SECRET']);
  } finally {
    delete process.env.__NANO_TEST_SECRET;
  }
});

test('resolveJobSecrets: allowPr pulls the github default credential', async () => {
  const resolver = makeSecretResolver('host');
  process.env.GITHUB_TOKEN = 'ght';
  try {
    const env = normalizeTaskEnvelope(
      {
        [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
        [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
      },
      {},
    );
    const { resolved, names } = await resolveJobSecrets(resolver, env);
    assert.ok(names.includes('GITHUB_TOKEN'));
    assert.equal(resolved.GITHUB_TOKEN, 'ght');
  } finally {
    delete process.env.GITHUB_TOKEN;
  }
});

test('resolveJobSecrets: allowPr pulls the github default credential from gh when GITHUB_TOKEN is absent', async () => {
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const env = normalizeTaskEnvelope(
      {
        [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
        [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, { ghAuthToken: () => 'gh-cli-tok' });
    assert.equal(resolved.GITHUB_TOKEN, 'gh-cli-tok');
    assert.deepEqual(missing, []);
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('resolveJobSecrets: GITHUB_TOKEN in secretRefs is not left in missing when gh fallback resolves it', async () => {
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const env = normalizeTaskEnvelope(
      {
        [AGENT_TASK_NS]: JSON.stringify({
          repository: { url: 'https://github.com/o/r.git' },
          task: { allowPr: true },
          setup: { secretRefs: ['GITHUB_TOKEN'] },
        }),
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, { ghAuthToken: () => 'gh-cli-tok' });
    assert.equal(resolved.GITHUB_TOKEN, 'gh-cli-tok');
    assert.deepEqual(missing, []);
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('resolveJobSecrets: a custom github authRef does NOT fall back to gh (stays missing)', async () => {
  const resolver = makeSecretResolver('host');
  const env = normalizeTaskEnvelope(
    {
      [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
      [`${AGENT_TASK_NS}.repository.authRef`]: 'MY_PAT',
      [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
    },
    {},
  );
  const { missing } = await resolveJobSecrets(resolver, env, { ghAuthToken: () => 'gh-cli-tok' });
  assert.deepEqual(missing, ['MY_PAT']);
});

test('resolveJobSecrets: a default github gh-cache MISS with no fresh token STAYS missing (#294)', async () => {
  // The worker cached "logged out" (gh auth token → null). Round 11 dropped
  // GITHUB_TOKEN from `missing` unconditionally, trusting provisionRepo's
  // null → fresh recovery — but that recovery never runs for container jobs or
  // an anonymous clone of a PUBLIC repo, so the harness reached `allowPr` with
  // no token. Now the branch FORCE-re-reads `gh auth token`; when that ALSO
  // yields nothing the credential stays missing so the job fails early with a
  // clear error instead of silently tokenless (Copilot review on #294).
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const env = normalizeTaskEnvelope(
      {
        [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
        [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, {
      ghAuthToken: () => null,
      forceRefreshGhAuthToken: () => null,
    });
    assert.deepEqual(missing, ['GITHUB_TOKEN'], 'a gh-cache miss with no fresh token must fail the job early');
    assert.equal(resolved.GITHUB_TOKEN, undefined);
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('resolveJobSecrets: a default github gh-cache MISS is healed by a forced re-read (#294)', async () => {
  // Same cached-logout miss, but the operator has since run `gh auth login`. The
  // forced re-read recovers the token AT RESOLVE TIME (before the worker's
  // refresh timer re-primes), so the credential is populated and NOT missing —
  // reaching the harness even for a container job / public-repo anonymous clone
  // where provisionRepo's recovery would never have fired (Copilot review #294).
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const env = normalizeTaskEnvelope(
      {
        [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
        [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, {
      ghAuthToken: () => null,
      forceRefreshGhAuthToken: () => 'fresh-after-login',
    });
    assert.deepEqual(missing, []);
    assert.equal(resolved.GITHUB_TOKEN, 'fresh-after-login', 'the forced re-read populates the credential');
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('resolveJobSecrets: a default github gh-cache MISS with GITHUB_TOKEN in secretRefs and no fresh token stays missing (#294)', async () => {
  // Same recovery-eligible miss, but GITHUB_TOKEN is ALSO an explicit secretRef:
  // the generic resolver adds it to `missing`, and when the forced re-read finds
  // no token it must REMAIN missing (not silently dropped) so the job fails fast.
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const env = normalizeTaskEnvelope(
      {
        [AGENT_TASK_NS]: JSON.stringify({
          repository: { url: 'https://github.com/o/r.git' },
          task: { allowPr: true },
          setup: { secretRefs: ['GITHUB_TOKEN'] },
        }),
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, {
      ghAuthToken: () => null,
      forceRefreshGhAuthToken: () => null,
    });
    assert.deepEqual(missing, ['GITHUB_TOKEN']);
    assert.equal(resolved.GITHUB_TOKEN, undefined);
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('resolveJobSecrets: a default github gh-cache MISS with GITHUB_TOKEN in secretRefs is healed by a forced re-read (#294)', async () => {
  // Same, but the forced re-read now recovers the token: it is populated and the
  // explicit secretRef entry is dropped from `missing`.
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const env = normalizeTaskEnvelope(
      {
        [AGENT_TASK_NS]: JSON.stringify({
          repository: { url: 'https://github.com/o/r.git' },
          task: { allowPr: true },
          setup: { secretRefs: ['GITHUB_TOKEN'] },
        }),
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, {
      ghAuthToken: () => null,
      forceRefreshGhAuthToken: () => 'fresh-after-login',
    });
    assert.deepEqual(missing, []);
    assert.equal(resolved.GITHUB_TOKEN, 'fresh-after-login');
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('resolveJobSecrets: a present-but-blank authRef is missing, never borrows gh/default', async () => {
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  process.env.GITHUB_TOKEN = 'env-tok';
  try {
    const env = normalizeTaskEnvelope(
      {
        [`${AGENT_TASK_NS}.repository.url`]: 'https://github.com/o/r.git',
        [`${AGENT_TASK_NS}.repository.authRef`]: '   ',
        [`${AGENT_TASK_NS}.task.allowPr`]: 'true',
      },
      {},
    );
    const { resolved, missing } = await resolveJobSecrets(resolver, env, { ghAuthToken: () => 'gh-cli-tok' });
    assert.deepEqual(missing, ['repository.authRef']);
    assert.equal(resolved.GITHUB_TOKEN, undefined);
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('githubCloneToken: env GITHUB_TOKEN wins over gh fallback', () => {
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  process.env.GITHUB_TOKEN = 'env-tok';
  try {
    const tok = githubCloneToken({ provider: 'github', authRef: undefined, secretResolver: resolver, ghAuthToken: () => 'gh-tok' });
    assert.equal(tok, 'env-tok');
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('githubCloneToken: falls back to gh when the default credential is absent', () => {
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  try {
    const tok = githubCloneToken({ provider: 'github', authRef: undefined, secretResolver: resolver, ghAuthToken: () => 'gh-tok' });
    assert.equal(tok, 'gh-tok');
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('githubCloneToken: a custom authRef never borrows the gh login', () => {
  const resolver = makeSecretResolver('host');
  const tok = githubCloneToken({ provider: 'github', authRef: 'MY_PAT', secretResolver: resolver, ghAuthToken: () => 'gh-tok' });
  assert.equal(tok, null);
});

test('githubCloneToken: a present-but-blank authRef never borrows gh/default', () => {
  const resolver = makeSecretResolver('host');
  const saved = process.env.GITHUB_TOKEN;
  process.env.GITHUB_TOKEN = 'env-tok';
  try {
    const tok = githubCloneToken({ provider: 'github', authRef: '   ', secretResolver: resolver, ghAuthToken: () => 'gh-tok' });
    assert.equal(tok, null);
  } finally {
    if (saved === undefined) delete process.env.GITHUB_TOKEN;
    else process.env.GITHUB_TOKEN = saved;
  }
});

test('primeGhAuthToken warms the cache and is idempotent', () => {
  // Populates the process-lifetime cache (to a token or null, depending on the
  // host's gh state) and always reports the cache as populated afterwards. A
  // second call is a warm cache hit that returns the same result without error.
  assert.equal(primeGhAuthToken(), true);
  const first = ghAuthTokenFromCli();
  assert.equal(primeGhAuthToken(), true);
  assert.equal(ghAuthTokenFromCli(), first);
});

test('makeSecretResolver rejects unknown kinds', () => {
  assert.equal(makeSecretResolver('host').kind, 'host');
  assert.equal(makeSecretResolver(undefined).kind, 'host');
  assert.equal(makeSecretResolver('vault'), null);
});

test('buildAgentPayload embeds the normalized task envelope + prompt', () => {
  const env = normalizeTaskEnvelope({}, { prompt: 'hello' });
  const payload = buildAgentPayload(
    { name: 'p', rank: 'senior', model: 'm', capabilities: ['a'] },
    { jobKey: '1', type: 'senior', variables: { prompt: 'hello' }, customHeaders: {} },
    env,
  );
  assert.equal(payload.prompt, 'hello');
  assert.equal(payload.task.task.prompt, 'hello');
  assert.equal(payload.profile.name, 'p');
});

test('buildResultEnvelope reflects status/exit/sandbox', () => {
  const ok = buildResultEnvelope({ ok: true, stdout: 'out', exitCode: 0 }, { sandbox: 'docker', image: 'busybox' });
  assert.equal(ok.status, 'completed');
  assert.equal(ok.sandbox, 'docker');
  assert.equal(ok.image, 'busybox');
  assert.equal(ok.output, 'out');

  const timedOut = buildResultEnvelope({ ok: false, timedOut: true, error: 'timed out' }, { sandbox: 'none' });
  assert.equal(timedOut.status, 'timedOut');

  const failed = buildResultEnvelope({ ok: false, exitCode: 1 }, { sandbox: 'none' });
  assert.equal(failed.status, 'failed');
  assert.equal(failed.exitCode, 1);
});

test('buildResultEnvelope merges the git block when a repo was provisioned', () => {
  const env = buildResultEnvelope(
    { ok: true, stdout: 'done', exitCode: 0 },
    { sandbox: 'none', git: { branch: 'feat/x', baseSha: 'aaa', headSha: 'bbb', commits: ['bbb'], pushed: true, remote: 'https://github.com/o/r.git', pr: { openedBy: 'agent', found: true, number: 7 } } },
  );
  assert.equal(env.branch, 'feat/x');
  assert.deepEqual(env.commits, ['bbb']);
  assert.equal(env.pushed, true);
  assert.equal(env.remote ?? env.repository, 'https://github.com/o/r.git');
  assert.equal(env.pr.number, 7);

  const noGit = buildResultEnvelope({ ok: true, stdout: '', exitCode: 0 }, { sandbox: 'none' });
  assert.equal('branch' in noGit, false, 'no git block when no repo');

  // A failed job that WAS provisioned must still carry repo context.
  const failed = buildResultEnvelope(
    { ok: false, stdout: '', exitCode: 1, error: 'boom' },
    { sandbox: 'none', git: { remote: 'https://github.com/o/r.git', branch: 'feat/x', baseSha: 'aaa', commits: [], pushed: false, error: 'finalize failed' } },
  );
  assert.equal(failed.status, 'failed');
  assert.equal(failed.repository, 'https://github.com/o/r.git', 'repository preserved on failure');
  assert.equal(failed.branch, 'feat/x');
  assert.equal(failed.gitError, 'finalize failed');

  // A rejected (non-ff) push must forward BOTH recovery-contract fields into the
  // envelope so io.nanobpm.agentResult stays the durable recovery handle (#231).
  const rejected = buildResultEnvelope(
    { ok: true, stdout: 'done', exitCode: 0 },
    { sandbox: 'none', git: { remote: 'https://github.com/o/r.git', branch: 'feat/x', baseSha: 'aaa', headSha: 'ccc', commits: ['ccc', 'ddd'], pushed: false, pushFailed: true, pushError: '! [rejected] feat/x -> feat/x (non-fast-forward)', strandedCommits: ['ccc', 'ddd'] } },
  );
  assert.equal(rejected.pushed, false);
  assert.equal(rejected.pushFailed, true, 'pushFailed survives into the envelope');
  assert.deepEqual(rejected.strandedCommits, ['ccc', 'ddd'], 'strandedCommits survive into the envelope');

  // A branch-mismatch refusal carries a branchMismatch detail; it must ride into
  // the envelope too so a consumer can route recovery on the WHERE, not just the
  // WHAT, of the stranded work (#231, thread 6530).
  const mismatched = buildResultEnvelope(
    { ok: true, stdout: 'done', exitCode: 0 },
    { sandbox: 'none', git: { remote: 'https://github.com/o/r.git', branch: 'feat/x', baseSha: 'aaa', headSha: 'aaa', commits: [], pushed: false, pushFailed: true, strandedCommits: ['bbb'], branchMismatch: { expected: 'feat/x', actual: 'main' } } },
  );
  assert.equal(mismatched.pushFailed, true);
  assert.deepEqual(mismatched.strandedCommits, ['bbb']);
  assert.deepEqual(mismatched.branchMismatch, { expected: 'feat/x', actual: 'main' }, 'branchMismatch survives into the envelope');

  const noMismatch = buildResultEnvelope(
    { ok: true, stdout: 'done', exitCode: 0 },
    { sandbox: 'none', git: { remote: 'https://github.com/o/r.git', branch: 'feat/x', baseSha: 'aaa', headSha: 'bbb', commits: ['bbb'], pushed: true } },
  );
  assert.equal('branchMismatch' in noMismatch, false, 'no branchMismatch key on a clean push');

  // An INCOMPLETE local scan sets pushFailed WITHOUT attempting a push (a rev-list
  // did not complete): it records the cause in `scanError` and its strandedCommits
  // list is only PARTIAL. The envelope must forward `scanError` so a consumer can
  // distinguish it from a real rejected push (whose stranded list is complete) —
  // otherwise the two are indistinguishable and the recovery contract is defeated
  // (Copilot advisory: envelope drops scanError).
  const incompleteScan = buildResultEnvelope(
    { ok: true, stdout: 'done', exitCode: 0 },
    { sandbox: 'none', git: { remote: 'https://github.com/o/r.git', branch: 'feat/x', baseSha: 'aaa', headSha: 'ccc', commits: ['ccc'], pushed: false, pushFailed: true, scanError: 'rev-list --branches --not --remotes exited 128', strandedCommits: ['ccc'] } },
  );
  assert.equal(incompleteScan.pushFailed, true);
  assert.equal(incompleteScan.scanError, 'rev-list --branches --not --remotes exited 128', 'scanError is forwarded so an incomplete scan is distinguishable from a rejected push');
  assert.equal('pushError' in incompleteScan, false, 'an incomplete scan attempted no push, so it carries no pushError');
  // The plain rejected push above must NOT look like an incomplete scan.
  assert.equal('scanError' in rejected, false, 'a genuinely rejected push carries no scanError — the two are distinguishable');
});

// --- Structured agent result channel ($AGENT_RESULT_FILE + fallback) ---------

test('parseAgentResultObject accepts only plain JSON objects', () => {
  assert.deepEqual(parseAgentResultObject('{"status":"converged"}'), { status: 'converged' });
  assert.equal(parseAgentResultObject(''), null);
  assert.equal(parseAgentResultObject('   '), null);
  assert.equal(parseAgentResultObject('not json'), null);
  assert.equal(parseAgentResultObject('[1,2,3]'), null, 'arrays are not result objects');
  assert.equal(parseAgentResultObject('42'), null);
  assert.equal(parseAgentResultObject('null'), null);
});

test('readAgentResultFile reads the file the agent wrote, tolerating absence/garbage', () => {
  const dir = mkdtempSync(join(tmpdir(), 'res-'));
  try {
    const p = join(dir, 'result.json');
    assert.equal(readAgentResultFile(p), null, 'missing file → null');
    assert.equal(readAgentResultFile(null), null);
    writeFileSync(p, '{"status":"needs_input","question":"which base branch?"}');
    assert.deepEqual(readAgentResultFile(p), { status: 'needs_input', question: 'which base branch?' });
    writeFileSync(p, 'corrupt {');
    assert.equal(readAgentResultFile(p), null, 'malformed file → null, never throws');
    // Oversized agent output is refused (DoS guard) rather than read into memory.
    writeFileSync(p, `{"status":"${'x'.repeat(1_100_000)}"}`);
    assert.equal(readAgentResultFile(p), null, 'file over the size cap → null');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('parseResultFromStdout prefers the last sentinel line, then the last json fence', () => {
  // Sentinel wins and "last wins" supersedes an earlier draft.
  const withSentinel = [
    'thinking out loud...',
    `${RESULT_SENTINEL} {"status":"addressed"}`,
    'more chatter',
    `${RESULT_SENTINEL} {"status":"converged","summary":"all resolved"}`,
  ].join('\n');
  assert.deepEqual(parseResultFromStdout(withSentinel), { status: 'converged', summary: 'all resolved' });

  // No sentinel → fall back to the last fenced block (CRLF-tolerant, tag optional).
  const withFence = 'prose\r\n```json\r\n{"status":"blocked"}\r\n```\r\ntrailing\r\n';
  assert.deepEqual(parseResultFromStdout(withFence), { status: 'blocked' });
  const untagged = 'prose\n```\n{"status":"converged"}\n```\n';
  assert.deepEqual(parseResultFromStdout(untagged), { status: 'converged' });

  assert.equal(parseResultFromStdout('just a transcript, no result'), null);
  assert.equal(parseResultFromStdout(''), null);
});

test('sanitizeResultVars strips harness-reserved keys and the io.nanobpm namespace', () => {
  const vars = sanitizeResultVars({
    status: 'converged',
    summary: 'ok',
    output: 'agent tried to clobber capture',
    exitCode: 137,
    agent: 'impostor',
    truncated: true,
    branch: 'evil',
    forcedReap: true,
    // Git result contract keys an untrusted agent must not be able to inject as
    // top-level completion vars (thread 6772).
    pushFailed: true,
    pushError: '! [rejected] (forged non-fast-forward)',
    strandedCommits: ['deadbeef'],
    branchMismatch: { expected: 'x', actual: 'main' },
    scanError: 'forged incomplete-scan reason',
    // The world-restore marker is host-authored (buildWorldMarker); an agent must
    // not be able to inject one as a top-level completion var and forge a world
    // push-checkpoint / arbitrary restore SHA (thread 4117276817).
    worldMarker: { commitSha: 'f'.repeat(40), effects: [{ kind: 'push', idempotencyKey: 'f'.repeat(40) }] },
    // The resume pointer is host/process-owned (issue #295); a bare-string form is
    // trusted as occurrence-authoritative and bypasses the elementId correlation +
    // ambiguity guard, so an agent must not inject it (thread 4243776734).
    resumeFromCheckpoint: 'refs/nano/wip/forged',
    [AGENT_RESULT_KEY]: { forged: true },
    'io.nanobpm.somethingElse': 1,
  });
  assert.deepEqual({ ...vars }, { status: 'converged', summary: 'ok' });
  for (const k of RESERVED_RESULT_KEYS) assert.equal(k in vars, false, `${k} must be stripped`);
  for (const k of ['pushFailed', 'pushError', 'strandedCommits', 'branchMismatch', 'scanError', 'worldMarker', 'resumeFromCheckpoint']) assert.equal(k in vars, false, `git-contract key ${k} must be stripped`);
  assert.deepEqual(sanitizeResultVars(null), {});
  assert.deepEqual(sanitizeResultVars('nope'), {});
});

test('sanitizeResultVars is prototype-pollution safe with untrusted agent output', () => {
  // A malicious agent returns __proto__/constructor/prototype keys.
  const vars = sanitizeResultVars(JSON.parse('{"__proto__":{"polluted":true},"constructor":1,"prototype":2,"status":"ok"}'));
  assert.equal(({}).polluted, undefined, 'Object.prototype must not be polluted');
  assert.equal(Object.getPrototypeOf(vars), null, 'result is a null-prototype object');
  assert.equal('__proto__' in vars, false);
  assert.equal('constructor' in vars, false);
  assert.equal('prototype' in vars, false);
  assert.equal(vars.status, 'ok', 'benign keys survive');
});

test('buildResultEnvelope preserves the parsed agent result for audit', () => {
  const env = buildResultEnvelope(
    { ok: true, stdout: 'transcript', exitCode: 0 },
    { sandbox: 'none', result: { status: 'converged', summary: 'done' } },
  );
  assert.deepEqual(env.result, { status: 'converged', summary: 'done' });
  const none = buildResultEnvelope({ ok: true, stdout: '', exitCode: 0 }, { sandbox: 'none' });
  assert.equal('result' in none, false, 'no result key when the agent returned nothing');
});

// buildWorldMarker — the world-restore marker (nano-workforce #324 / #818, #270 Layer 1b). When a
// round's work actually landed on the remote, the harness must report a top-level `worldMarker`
// {commitSha, effects:[{kind:'push', idempotencyKey}]} so nano-workforce records a durable
// push-checkpoint (its no-advance self-heal + world-restore have a reachable SHA). Only a real push
// with a well-formed 40-hex head SHA yields a marker — the same isCommitSha guard the consumer uses.
const SHA40 = 'a'.repeat(40);
test('buildWorldMarker emits {commitSha, push effect} when a round pushed a 40-hex head', () => {
  const m = buildWorldMarker({ pushed: true, headSha: SHA40, branch: 'feat/x' });
  assert.equal(m.commitSha, SHA40, 'the pushed head SHA drives the restore checkout target');
  assert.equal(m.effects.length, 1);
  assert.equal(m.effects[0].kind, 'push', 'a push effect for the fence-replay ledger');
  assert.equal(m.effects[0].idempotencyKey, SHA40, 'the push fence key is the pushed SHA');
});

test('buildWorldMarker returns null when nothing was pushed (a waiting/no-advance round)', () => {
  assert.equal(buildWorldMarker({ pushed: false, headSha: SHA40, branch: 'feat/x' }), null);
  assert.equal(buildWorldMarker({ pushed: true, headSha: null, branch: 'feat/x' }), null, 'no head SHA → no marker');
  assert.equal(buildWorldMarker(null), null, 'no git result → no marker');
});

test('buildWorldMarker rejects a non-40-hex head SHA (abbreviated/symbolic would break exact-tree restore)', () => {
  assert.equal(buildWorldMarker({ pushed: true, headSha: 'abc1234', branch: 'feat/x' }), null, 'abbreviated SHA rejected');
  assert.equal(buildWorldMarker({ pushed: true, headSha: 'main', branch: 'feat/x' }), null, 'symbolic ref rejected');
  assert.equal(buildWorldMarker({ pushed: true, headSha: `${SHA40}f`, branch: 'feat/x' }), null, '41 chars rejected');
  // A valid SHA with surrounding whitespace still restores — the consumer trims too.
  const m = buildWorldMarker({ pushed: true, headSha: `  ${SHA40}\n`, branch: 'feat/x' });
  assert.equal(m.commitSha, SHA40, 'a whitespace-tainted valid SHA is trimmed, not dropped');
});


// These use the real `git` binary against local file:// repos — no network, no
// token — so they run in CI. gh-backed PR reconcile is gated separately.
const gitOk = (() => {
  try { return spawnSync('git', ['--version'], { timeout: 10_000 }).status === 0; } catch { return false; }
})();

function g(args, cwd) {
  const r = spawnSync('git', args, { cwd, encoding: 'utf8', timeout: 30_000, env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } });
  if (r.status !== 0) throw new Error(`git ${args.join(' ')} failed: ${r.stderr || r.stdout}`);
  return (r.stdout || '').trim();
}

// Build a bare origin repo with one commit on `main`, return its path + a
// throwaway root to clean up.
function makeOriginRepo() {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const src = join(root, 'src');
  mkdirSync(src, { recursive: true });
  g(['init', '-q', src], undefined);
  g(['checkout', '-q', '-B', 'main'], src);
  g(['config', 'user.name', 'seed'], src);
  g(['config', 'user.email', 'seed@example.com'], src);
  writeFileSync(join(src, 'README.md'), '# seed\n');
  g(['add', '-A'], src);
  g(['commit', '-q', '-m', 'seed'], src);
  const origin = join(root, 'origin.git');
  g(['clone', '-q', '--bare', src, origin], undefined);
  return { root, origin };
}

test('provisionRepo clones + creates the working branch', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/nano', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.ok(existsSync(join(prov.workspaceDir, 'README.md')), 'clone populated the workspace');
    assert.equal(prov.workingBranch, 'feat/nano');
    assert.equal(prov.ref, 'main', 'effective ref falls back to branch.base when repository.ref is absent');
    assert.match(prov.startSha, /^[0-9a-f]{7,40}$/);
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), 'feat/nano');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo reports detached HEAD (tag ref, no create) and finalizeGit skips push', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // tag the seed commit on the origin so we can clone --branch <tag>
  const tagClone = mkdtempSync(join(root, 'tag-'));
  g(['clone', '-q', origin, tagClone], undefined);
  g(['tag', 'v1'], tagClone);
  g(['push', '-q', 'origin', 'v1'], tagClone);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'v1', submodules: false },
      branch: { base: '', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, null, 'a tag checkout has no branch');
    assert.equal(prov.detached, true);
    assert.equal(prov.ref, 'v1', 'exposes the effective ref for AGENT_REPO_REF');
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, false, 'never push a detached HEAD');
    assert.equal(out.detached, true);
    assert.equal(out.pushError, undefined, 'no push attempted, so no push error');
    assert.equal(out.pr, null, 'no PR reconcile without a branch');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a correlated fallback work branch instead of committing DIRECTLY on a symbolic checkout with no branch.create (#229/#231)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  try {
    // A branch ref (not a tag/sha) with NO branch.create: the clone lands on a
    // real symbolic branch that IS the effective base. Under issue #231 committing
    // there and pushing would race the shared base and non-ff-lose the work, so
    // provisioning cuts a fallback work branch rather than leaving the agent on the
    // base — and #232 requires that recovery decision be LOUD and correlated.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'main', submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({
      envelope,
      token: null,
      runDir,
      logger: { warn: (m) => warnings.push(m), info: () => {} },
      corr: 'job 1 eik 2 pik 3',
    });
    assert.ok(/^nano\/agent-work\//.test(prov.workingBranch), 'cuts a fallback work branch rather than committing on the base');
    assert.equal(prov.fallbackBranch, true, 'the fallback branch is flagged');
    assert.equal(prov.hasPrBranch, true, 'a fallback work branch distinct from the base IS a PR branch');
    assert.notEqual(prov.detached, true, 'not detached — a real work branch');
    assert.ok(
      warnings.some((m) => /work would otherwise be committed on branch 'main'/.test(m)
        && /cut fallback work branch 'nano\/agent-work\//.test(m)
        && /never made directly on the base branch/.test(m)
        && /\[job 1 eik 2 pik 3\]/.test(m)),
      'warns (with correlation) that a fallback branch was cut so commits never land directly on the base',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo commits + pushes on a NON-base PR head branch (ref=<pr head>, no branch.create) rather than stranding on a nano/agent-work fallback (#270)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Seed a real, non-base PR head branch on the origin so the clone can land on it.
  const seed = mkdtempSync(join(root, 'seed-'));
  g(['clone', '-q', origin, seed], undefined);
  g(['config', 'user.name', 'seed'], seed);
  g(['config', 'user.email', 'seed@example.com'], seed);
  g(['checkout', '-q', '-B', 'feat/pr-head'], seed);
  writeFileSync(join(seed, 'HEAD.txt'), 'pr head tip\n');
  g(['add', '-A'], seed);
  g(['commit', '-q', '-m', 'pr head'], seed);
  g(['push', '-q', 'origin', 'feat/pr-head'], seed);
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  try {
    // The review-round / fix-ci / rebase shape: nano-workforce's repoEnvelope emits
    // repository.ref = <PR head branch> with NO branch.create and push enabled. The
    // clone lands on that NON-base head — it IS the intended push target, so the agent
    // must commit + push there so the PR head advances. Cutting a nano/agent-work
    // fallback here strands the commit off the PR head (the convergence no-advance
    // divergence that escalated nano-coder#26/#28).
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/pr-head', submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({
      envelope,
      token: null,
      runDir,
      logger: { warn: (m) => warnings.push(m), info: () => {} },
      corr: 'job 1 eik 2 pik 3',
    });
    assert.equal(prov.workingBranch, 'feat/pr-head', 'stays on the PR head branch so the push advances the PR head');
    assert.equal(prov.fallbackBranch, false, 'does NOT cut a nano/agent-work fallback for a non-base PR head');
    assert.ok(!/^nano\/agent-work\//.test(prov.workingBranch), 'not diverted onto a throwaway fallback ref');
    assert.equal(prov.hasPrBranch, true, 'a PR head branch distinct from the base IS a PR branch');
    assert.notEqual(prov.detached, true, 'not detached — a real symbolic PR head branch');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), 'feat/pr-head', 'HEAD stays on the PR head branch');
    assert.ok(
      !warnings.some((m) => /cut fallback work branch 'nano\/agent-work\//.test(m)),
      'does not warn about cutting a fallback — none is cut for a non-base head',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo fallback-branches a checked-out branch that IS the remote default even when baseRef names a DIFFERENT base (ref=main, baseRef=develop, no branch.create) (#270 mismatched-base fail-open)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  try {
    // The mismatched-base shape the reviewer flagged: the clone lands on 'main' (the
    // remote DEFAULT), but a stale/mismatched baseRef='develop' makes effectiveBase
    // 'develop'. An effectiveBase compare alone would miss that 'main' is the shared
    // default and (wrongly) push straight onto it. provisionRepo must resolve the remote
    // default (or treat main/master as base-like) for this no-create decision and cut a
    // fallback — mirroring the resume contract, which treats main/master as base-like.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'main', baseRef: 'develop', submodules: false },
      branch: { create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({
      envelope,
      token: null,
      runDir,
      logger: { warn: (m) => warnings.push(m), info: () => {}, debug: () => {} },
      corr: 'job 1 eik 2 pik 3',
    });
    assert.equal(prov.fallbackBranch, true, 'cuts a fallback rather than pushing onto the remote default');
    assert.notEqual(prov.workingBranch, 'main', 'never leaves us on the shared default when pushing');
    assert.match(prov.workingBranch, /^nano\/agent-work\//, 'diverted onto a throwaway fallback ref');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch, 'HEAD is on the fallback, not the default');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a correlated fallback branch when branch.create EQUALS the effective base (create===base is no direct-on-base) (#229/#231)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  const infos = [];
  try {
    // `checkout -B main` off base `main` would reset the base in place — the agent
    // would commit DIRECTLY on the base with no distinct PR branch, so a non-ff push
    // loses every commit. Under #231 provisioning instead cuts a fallback work
    // branch; the effective base is `repository.ref || branch.base`, pinned here via
    // repository.ref to also cover the normalized-envelope path.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'main', submodules: false },
      branch: { base: '', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({
      envelope,
      token: null,
      runDir,
      logger: { warn: (m) => warnings.push(m), info: (m) => infos.push(m) },
      corr: 'job 9 eik 8 pik 7',
    });
    assert.ok(/^nano\/agent-work\//.test(prov.workingBranch), 'create===base cuts a fallback work branch instead of committing on the base');
    assert.equal(prov.hasPrBranch, true, 'the fallback work branch is a distinct PR branch');
    assert.ok(
      warnings.some((m) => /work would otherwise be committed on branch 'main'/.test(m)
        && /resolved base 'main'/.test(m)
        && /cut fallback work branch 'nano\/agent-work\//.test(m)
        && /\[job 9 eik 8 pik 7\]/.test(m)),
      'warns (with correlation) that create===base cut a fallback branch so commits never land on the base',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a fallback branch when branch.create equals the cloned default even with NO ref/base pinned (empty branchName) (#229/#231)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  const infos = [];
  try {
    // Neither repository.ref NOR branch.base is set, so `branchName` is empty and
    // the clone lands on the remote's default branch ('main'). `create:'main'` would
    // do `checkout -B main` in place — the agent would commit DIRECTLY on the base
    // with no PR branch. Under #231 provisioning cuts a fallback branch off the
    // cloned-default detection, not just an explicit ref/base.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({
      envelope,
      token: null,
      runDir,
      logger: { warn: (m) => warnings.push(m), info: (m) => infos.push(m) },
      corr: 'job 3 eik 2 pik 1',
    });
    assert.ok(/^nano\/agent-work\//.test(prov.workingBranch), 'create===cloned-default cuts a fallback work branch');
    assert.equal(prov.hasPrBranch, true, 'the fallback work branch is a distinct PR branch');
    assert.ok(
      warnings.some((m) => /work would otherwise be committed on branch 'main'/.test(m)
        && /cut fallback work branch 'nano\/agent-work\//.test(m)
        && /\[job 3 eik 2 pik 1\]/.test(m)),
      'warns even when branchName is empty, using the cloned default branch as the effective base',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo treats a detached TAG base as a distinct PR branch even when the tag name equals branch.create (#232)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  const infos = [];
  const debugs = [];
  try {
  // Publish a tag 'v1' at main so the clone can pin `repository.ref: 'v1'`.
  const tagger = mkdtempSync(join(root, 'tag-'));
  g(['clone', '-q', origin, tagger], undefined);
  g(['tag', 'v1'], tagger);
  g(['push', '-q', 'origin', 'v1'], tagger);

  // `repository.ref: 'v1'` (a TAG) makes the clone land on DETACHED HEAD, and
  // `branch.create: 'v1'` then `checkout -B v1` cuts a REAL branch off that
  // detached HEAD — a genuine distinct PR branch. The old effective-base test
  // used `branchName` (== the tag name 'v1'), so it wrongly reported the tag as a
  // symbolic base and classified this as direct-on-base. The cloned-branch signal
  // ('HEAD', detached) is authoritative: this IS a PR branch.
  const envelope = {
    schemaVersion: 1,
    repository: { provider: 'github', url: origin, ref: 'v1', submodules: false },
    branch: { create: 'v1', push: true },
    setup: { commands: [], env: {}, secretRefs: [] },
    task: { allowPr: true },
  };
  const prov = provisionRepo({
    envelope,
    token: null,
    runDir,
    logger: { warn: (m) => warnings.push(m), info: (m) => infos.push(m), debug: (m) => debugs.push(m) },
    corr: 'job 7 eik 8 pik 9',
  });
  assert.equal(prov.workingBranch, 'v1', 'checkout -B v1 makes a real branch');
  assert.equal(prov.hasPrBranch, true, 'a branch cut off a detached tag IS a distinct PR branch');
  assert.equal(prov.fallbackBranch, false, 'an explicit create off a detached tag is honored, not a fallback');
  assert.ok(
    !warnings.some((m) => /equals the checkout base/.test(m) || /committed on branch/.test(m)),
    'does NOT warn direct-on-base for a branch cut off a detached tag',
  );
  assert.ok(
    debugs.some((m) => /branch\.create=v1 → cut work branch off base/.test(m)),
    'reports (debug) that a work branch was cut off the base for the honored explicit create',
  );
  } finally {
  rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit reports the RETAINED workspace (not LOST) for a no-PR-branch push failure under --keep-runs (#232)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // { base:'main', create:'main' } → no distinct PR branch. But with keepRuns the
    // worker's `finally` preserves runDir, so the commits are NOT lost — the loud
    // signal must say "retained in the run workspace (--keep-runs)", not "LOST".
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/keep-runs', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    // Under #231 provisioning cuts a fallback branch rather than ever leaving the
    // agent on the base, so a genuine "no PR branch" push failure is no longer
    // reachable from an envelope. Exercise finalizeGit's no-PR-branch wording branch
    // DIRECTLY by forcing the workspace onto the base and passing hasPrBranch:false —
    // the same shape a legacy/off-branch finalize hits — and assert the RETAINED (not
    // LOST) signal under --keep-runs.
    const prov = provisionRepo({ envelope, token: null, runDir });
    g(['checkout', '-q', '-B', 'main', 'origin/main'], prov.workspaceDir);
    const baseSha = g(['rev-parse', 'HEAD'], prov.workspaceDir).trim();
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);

    const rival = mkdtempSync(join(root, 'rival-'));
    g(['clone', '-q', origin, rival], undefined);
    writeFileSync(join(rival, 'RIVAL.txt'), 'rival change\n');
    g(['add', '-A'], rival);
    g(['-c', 'user.name=rival', '-c', 'user.email=rival@example.com', 'commit', '-q', '-m', 'rival: add RIVAL.txt'], rival);
    g(['push', '-q', 'origin', 'main'], rival);

    const errors = [];
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: baseSha,
      workingBranch: 'main',
      hasPrBranch: false,
      envelope,
      token: null,
      logger: { warn: () => {}, error: (m) => errors.push(m), info: () => {} },
      keepRuns: true,
    });
    assert.equal(out.pushed, false, 'a non-fast-forward push is rejected');
    assert.ok(
      errors.some((m) => /no PR branch/.test(m) && /retained in the run workspace \(--keep-runs\)/.test(m) && !/will be LOST/.test(m)),
      'no-PR-branch + keepRuns reports the retained workspace, not LOST',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit pushes the first commit into an empty repo (no base sha)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const origin = join(root, 'origin.git');
  g(['init', '-q', '--bare', origin], undefined);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: 'feat/first', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/first');
    assert.equal(prov.startSha, '', 'an empty repo has no initial commit');

    // Simulate the harness making the repo's first commit.
    writeFileSync(join(prov.workspaceDir, 'hello.txt'), 'hi\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'first'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.commits.length, 1, 'the first commit is enumerated even without a base sha');
    assert.equal(out.pushed, true, 'the branch is pushed');
    assert.equal(out.pushError, undefined);
    // the branch now exists on the origin
    assert.equal(g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', 'refs/heads/feat/first'], origin).length, 40);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// --- issue #231: never commit-on-base then non-ff-lose the work ---------------

test('provisionRepo cuts a pushable fallback for an UNBORN branch (empty repo, no create, push on)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const origin = join(root, 'origin.git');
  g(['init', '-q', '--bare', origin], undefined);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // An unborn branch must NOT be mis-classified as detached — that would skip
    // the push and strand the agent's first commit (issue #231 silent work-loss).
    assert.equal(prov.detached, false, 'an unborn branch is not detached');
    assert.equal(prov.fallbackBranch, true, 'a pushable fallback was cut off the unborn branch');
    assert.match(prov.workingBranch, /^nano\/agent-work\//, 'fallback branch is namespaced');

    // Simulate the harness making the repo's first commit, then push.
    writeFileSync(join(prov.workspaceDir, 'hello.txt'), 'hi\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'first'], prov.workspaceDir);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, 'the unborn first commit is pushed on the fallback branch');
    assert.equal(g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', `refs/heads/${prov.workingBranch}`], origin).length, 40);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit does NOT report pushFailed for a NO-OP agent on an UNBORN work branch (empty repo, no first commit — issue #231, thread 4787)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const origin = join(root, 'origin.git');
  g(['init', '-q', '--bare', origin], undefined);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // provisionRepo cut a pushable fallback off the unborn branch, but the harness
    // made NO commit — refs/heads/<workingBranch> is still unborn (no object). The
    // branch-anchored rev-list scans must NOT feed that unresolvable ref to git: doing
    // so is a hard error (exit 128) that would falsely trip scanFailed → a spurious
    // pushFailed that PRESERVES the workspace for a genuine no-op.
    assert.equal(prov.fallbackBranch, true, 'a fallback was cut off the unborn branch');
    assert.equal(prov.startSha, '', 'no base commit on an empty clone');
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.ok(!out.pushFailed, 'a no-op agent on an unborn branch is NOT a push failure');
    assert.equal(out.scanError, undefined, 'no scan error is surfaced for the no-commit case');
    assert.equal(out.pushed, false, 'nothing was pushed — there were no commits');
    assert.equal(out.strandedCommits, undefined, 'no stranded commits to preserve');
    assert.deepEqual(out.commits, [], 'no commits enumerated');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo preserves the UNBORN branch name for a read-only empty repo (push off) instead of reporting it detached (issue #231, suppressed 4406)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const origin = join(root, 'origin.git');
  g(['init', '-q', '--bare', origin], undefined);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // A read-only empty clone lands on a symbolic UNBORN branch (e.g. 'main'), not a
    // detached HEAD — preserve that name so AGENT_REPO_BRANCH is truthful and the
    // clone follows the same branch-metadata path as any other read-only clone.
    assert.equal(prov.detached, false, 'an unborn branch is not detached even when push is off');
    assert.equal(prov.fallbackBranch, false, 'no fallback is cut when push is disabled');
    assert.ok(prov.workingBranch, 'the unborn branch name is preserved');
    assert.equal(prov.workingBranch, g(['symbolic-ref', '--short', 'HEAD'], prov.workspaceDir), 'workingBranch is the actual symbolic HEAD, not null/detached');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// Advance origin/<branch> by one commit from a throwaway clone, so a workspace
// cloned earlier is now behind the remote (reproduces the non-ff push condition).
function advanceOrigin(root, origin, branch) {  const bump = mkdtempSync(join(root, 'bump-'));
  g(['clone', '-q', origin, bump], undefined);
  g(['checkout', '-q', branch], bump);
  writeFileSync(join(bump, `bump-${Date.now()}.txt`), 'advance\n');
  g(['add', '-A'], bump);
  g(['-c', 'user.name=bump', '-c', 'user.email=bump@example.com', 'commit', '-q', '-m', 'advance base'], bump);
  g(['push', '-q', 'origin', branch], bump);
}

test('provisionRepo cuts a fallback work branch when branch.create is absent (never commits on base)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'a fallback branch was cut');
    assert.notEqual(prov.workingBranch, 'main', 'the working branch is NOT the base branch');
    assert.match(prov.workingBranch, /^nano\/agent-work\/main-/, 'fallback branch is namespaced off the base');
    assert.equal(prov.baseBranch, 'main');
    // HEAD is on the fallback branch, not on base.
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo stays read-only on the base branch when push is disabled (no fallback)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, false, 'no fallback when nothing will be pushed');
    assert.equal(prov.workingBranch, 'main', 'a read-only clone may stay on the base branch');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit pushes the fallback branch cleanly even when the base advanced (issue #231 defense #1)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true);

    // The remote base advances AFTER we cloned — this is exactly what non-ff'd the
    // real repro when the agent had committed on base.
    advanceOrigin(root, origin, 'main');

    // The harness makes a commit on the fallback branch.
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'slice work'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.baseAdvanced, 1, 'the pre-push staleness check saw the base advance');
    assert.equal(out.pushed, true, 'a fresh work branch always fast-forwards, base advance notwithstanding');
    assert.equal(out.pushError, undefined, 'no work is stranded');
    assert.equal(out.strandedCommits, undefined);
    // the fallback branch now exists on the origin
    assert.equal(g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', `refs/heads/${out.branch}`], origin).length, 40);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit refuses to push and preserves the workspace when a critical commit-enumeration scan fails (issue #231, thread 4710)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true);

    // The harness makes a real commit on the fallback branch — work that MUST NOT be
    // silently reaped if the graph scan can't be trusted.
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'slice work'], prov.workspaceDir);

    // Drive finalizeGit with a startSha that is NOT a valid object, so `git rev-list
    // <bad>..HEAD` (and the branch-anchored scan) exit NONZERO — the exact incomplete
    // scan a timeout / corrupt object DB would produce. Before thread 4710 the failed
    // rev-list collapsed to an empty list indistinguishable from "no new commits", so
    // the push gate skipped BOTH the push and its preservation path and the throwaway
    // workspace (the only copy of the work) was reaped. It must now be a hard,
    // PRESERVED failure instead.
    const out = finalizeGit({ ...prov, startSha: 'deadbeefdeadbeefdeadbeefdeadbeefdeadbeef', envelope, token: null });
    assert.equal(out.pushed, false, 'an incomplete scan must never push');
    assert.equal(out.pushFailed, true, 'an incomplete scan is a hard, preserved failure');
    assert.ok(out.scanError, 'the failing scan is surfaced as scanError');
    assert.match(out.scanError, /rev-list/, 'scanError names the rev-list scan that did not complete');
    assert.equal(shouldPreserveRunDir(out), true, 'the workspace is preserved for recovery');
    // The commit was NOT published — it survives only because the workspace is kept.
    assert.throws(() => g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', `refs/heads/${prov.workingBranch}`], origin), 'nothing was pushed to origin');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit fails CLOSED when the final stranded-commit FILTER scan errors — flags the strand list best-effort via scanError, preserves the workspace (Copilot advisory: fail-closed on strand-filter failure)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // Force the workspace onto the base branch so HEAD is on 'main' (movedOff=false) →
    // the rejected-push path (not the branch-mismatch path) runs the final strand scan.
    g(['checkout', '-q', '-B', 'main', 'origin/main'], prov.workspaceDir);
    // Commit on main so a push is attempted.
    const baseSha = g(['rev-parse', 'HEAD'], prov.workspaceDir).trim();
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);
    // A rival advances origin/main → our push is a non-fast-forward reject, driving the
    // final stranded rev-list `<sha...> --not --remotes`.
    advanceOrigin(root, origin, 'main');

    // Inject a git runner that delegates every call to the real runGit EXCEPT the final
    // stranded FILTER scan (`rev-list <sha...> --not --remotes`), which it forces to
    // exit nonzero — exactly what a timeout / corrupt object DB would do. Without the
    // fix the unfiltered union is returned as an EXACT strand list with NO scanError,
    // so a consumer cannot tell it from a precise recovery set.
    let forcedFail = false;
    const failingRunGit = (args, opts) => {
      if (args[0] === 'rev-list' && /^[0-9a-f]{7,40}$/.test(args[1] || '') && args.includes('--not') && args.includes('--remotes')) {
        forcedFail = true;
        return { status: 128, stdout: '', stderr: 'fatal: forced strand-filter failure', signal: null, timedOut: false, timeoutMs: opts?.timeoutMs };
      }
      return runGit(args, opts);
    };

    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: baseSha,
      workingBranch: 'main',
      hasPrBranch: false,
      envelope,
      token: null,
      logger: { warn: () => {}, error: () => {}, info: () => {}, debug: () => {} },
      keepRuns: true,
      _runGit: failingRunGit,
    });
    assert.equal(forcedFail, true, 'the injected runner actually intercepted the final stranded filter scan');
    assert.equal(out.pushed, false, 'the non-ff push is rejected');
    assert.equal(out.pushFailed, true, 'a rejected push is a preserved failure');
    assert.ok(out.pushError, 'a push WAS attempted, so pushError is present');
    assert.ok(out.scanError, 'the incomplete strand-filter is surfaced as scanError so the list is flagged best-effort');
    assert.match(out.scanError, /rev-list <stranded>/, 'scanError names the strand-filter scan');
    // The unfiltered union survives as the best-effort recovery handle (never dropped),
    // and the workspace is preserved so the objects remain recoverable.
    assert.ok(Array.isArray(out.strandedCommits) && out.strandedCommits.length > 0, 'the best-effort strand list is still surfaced');
    assert.equal(shouldPreserveRunDir(out), true, 'the workspace is preserved for recovery');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo names the fallback branch after the DEFAULT/base, not the tag, on a tag-detached clone with branch.create=default (Copilot advisory: tag-base mislabels fallback branch)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Tag the seed commit on origin so we can clone --branch <tag> (detached HEAD).
  const tagClone = mkdtempSync(join(root, 'tag-'));
  g(['clone', '-q', origin, tagClone], undefined);
  g(['tag', 'v1'], tagClone);
  g(['push', '-q', 'origin', 'v1'], tagClone);
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  try {
    // ref=v1 (a TAG) → the clone detaches HEAD; NO branch.base / repository.baseRef, so
    // baseBranchName falls back to the tag 'v1'. branch.create='main' NAMES the remote
    // default, so the guard routes to cutFallbackBranch(effectiveBase='') — the OLD
    // code then labelled the recovery branch nano/agent-work/v1-… (the TAG). The fix
    // prefers the resolved default/base, so it must be nano/agent-work/main-….
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'v1', submodules: false },
      branch: { base: '', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({
      envelope, token: null, runDir,
      logger: { warn: (m) => warnings.push(m), info: () => {}, debug: () => {} },
    });
    assert.equal(prov.fallbackBranch, true, 'a fallback branch was cut (create names the default base)');
    assert.match(prov.workingBranch, /^nano\/agent-work\/main-/, 'the fallback segment names the DEFAULT branch, not the tag');
    assert.doesNotMatch(prov.workingBranch, /^nano\/agent-work\/v1-/, 'the fallback segment must NOT be named after the tag');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo bounds ALL provisioning git calls by ONE cumulative deadline (shrinking per-call timeouts), not an independent 120s each (Copilot advisory: cumulative provisioning lease budget)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // create=feat/x (≠ base main) with push → triggers the default-branch probe AND a
    // base fetch, so several TIMED network git calls run in sequence.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, baseRef: 'main', submodules: false },
      branch: { base: 'main', create: 'feat/x', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const timeouts = [];
    const recordingRunGit = (args, opts) => {
      if (opts && typeof opts.timeoutMs === 'number') timeouts.push(opts.timeoutMs);
      return runGit(args, opts);
    };
    const timeoutMs = 120_000;
    provisionRepo({ envelope, token: null, runDir, timeoutMs, _runGit: recordingRunGit });
    assert.ok(timeouts.length >= 2, 'multiple provisioning git calls carried a timeout');
    // Every call is bounded by the single budget…
    for (const t of timeouts) assert.ok(t <= timeoutMs && t >= 1, `each provisioning timeout is drawn from the shared budget (got ${t})`);
    // …and they SHRINK: each op takes only the REMAINING slice of one deadline, so a
    // later call's budget is strictly smaller than the first (clone) call's. Under the
    // OLD code every call got a fresh, identical `effectiveTimeoutMs` — no shrink.
    assert.ok(timeouts[timeouts.length - 1] < timeouts[0], `later provisioning calls draw a SMALLER remaining budget (first=${timeouts[0]}, last=${timeouts[timeouts.length - 1]})`);
    // The timeouts are non-increasing (a single monotonic deadline, never reset).
    for (let i = 1; i < timeouts.length; i++) assert.ok(timeouts[i] <= timeouts[i - 1], `provisioning timeouts never RESET to the full budget (i=${i})`);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// ---- Round 4 (Copilot review of b14894c) ---------------------------------

// Item #1: `--end-of-options` was added to git 2.24 and is NOT reliably accepted by
// `ls-remote` on older hosts — a failed probe forces the fallback path to treat valid
// work branches as base-like and cut a spurious fallback branch. The refs it queries
// (`HEAD`, `refs/heads/<x>`) are always 'r'-prefixed, so the flag buys no
// injection-safety on ls-remote. Guard: NO `ls-remote` invocation in the source may
// carry `--end-of-options` (while `fetch`/`rev-list` still may).
test('no git ls-remote invocation carries --end-of-options (Copilot advisory: ls-remote rejects --end-of-options on git <2.24)', () => {
  const src = readFileSync(new URL('./c8ctl-plugin.js', import.meta.url), 'utf8');
  // Match a `ls-remote` call and everything up to the closing `]` of its arg array.
  const re = /'ls-remote'[\s\S]*?\]/g;
  let m;
  let checked = 0;
  while ((m = re.exec(src)) !== null) {
    checked += 1;
    assert.equal(/--end-of-options/.test(m[0]), false, `an ls-remote call must not pass --end-of-options: ${m[0].slice(0, 120)}…`);
  }
  assert.ok(checked >= 2, `the source-scan actually inspected the ls-remote calls (found ${checked})`);
  // Sanity: fetch/rev-list DO still legitimately use --end-of-options somewhere.
  assert.ok(src.includes('--end-of-options'), 'the flag is still used (on fetch/rev-list), the guard only forbids it on ls-remote');
});

// Item #2: In the non-ff rejected-push path, the strand list is filtered against the
// VERIFIED remote tip; when that verification (ls-remote / fetch / ancestry) FAILS,
// `verifiedRemoteTip` stays null and the filter falls back to the STALE clone-time
// tracking ref. Without the fix that best-effort list is presented as EXACT (no
// scanError). The fix marks it scanError so consumers can tell exact from best-effort.
test('finalizeGit fails CLOSED when remote-tip VERIFICATION fails on a non-ff reject — strand filter fell back to stale refs, so scanError flags it best-effort (Copilot advisory: fail-closed on remote-tip verification failure)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    g(['checkout', '-q', '-B', 'main', 'origin/main'], prov.workspaceDir);
    const baseSha = g(['rev-parse', 'HEAD'], prov.workspaceDir).trim();
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);
    // Rival advance → our push is a non-fast-forward reject → the verification block runs.
    advanceOrigin(root, origin, 'main');

    // Force the remote-tip VERIFICATION ls-remote to fail (a deleted ref / network
    // flake in production) while EVERY OTHER git call — including the final strand
    // rev-list — succeeds. So the rev-list itself does NOT fail; only verification does,
    // and the strand walk uses the stale clone-time refs/remotes/origin/main.
    let forcedVerifyFail = false;
    const failingRunGit = (args, opts) => {
      if (args.includes('ls-remote')) {
        forcedVerifyFail = true;
        return { status: 128, stdout: '', stderr: 'fatal: forced ls-remote failure', signal: null, timedOut: false, timeoutMs: opts?.timeoutMs };
      }
      return runGit(args, opts);
    };

    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: baseSha,
      workingBranch: 'main',
      hasPrBranch: false,
      envelope,
      token: null,
      logger: { warn: () => {}, error: () => {}, info: () => {}, debug: () => {} },
      keepRuns: true,
      _runGit: failingRunGit,
    });
    assert.equal(forcedVerifyFail, true, 'the injected runner actually intercepted the verification ls-remote');
    assert.equal(out.pushed, false, 'the non-ff push is rejected');
    assert.equal(out.pushFailed, true, 'a rejected push is a preserved failure');
    assert.ok(out.scanError, 'a failed remote-tip verification flags the strand list best-effort via scanError');
    assert.match(out.scanError, /remote-tip verification/, 'scanError names the remote-tip verification failure');
    assert.ok(Array.isArray(out.strandedCommits) && out.strandedCommits.length > 0, 'the best-effort strand list is still surfaced');
    assert.equal(shouldPreserveRunDir(out), true, 'the workspace is preserved for recovery');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// Item #2 (round 5): an `ls-remote --heads` that SUCCEEDS (exit 0) but returns NO sha —
// the branch was DELETED on the remote between clone and this verification — must count
// as an UNVERIFIED remote tip. Otherwise `remoteTipVerifyFailed` stays false and the
// strand walk trusts the now-dangling clone-time refs/remotes/origin/<branch>, omitting
// commits reachable only through it and presenting an INCOMPLETE list as EXACT.
test('finalizeGit treats an EMPTY ls-remote result (deleted remote branch) as an unverified remote tip — scanError flags the strand list best-effort, workspace preserved (Copilot advisory: empty ls-remote must count as unverified)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    g(['checkout', '-q', '-B', 'main', 'origin/main'], prov.workspaceDir);
    const baseSha = g(['rev-parse', 'HEAD'], prov.workspaceDir).trim();
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);
    advanceOrigin(root, origin, 'main');

    // Force the verification ls-remote to SUCCEED but return an EMPTY result (deleted
    // branch), while every other git call — including the final strand rev-list —
    // runs for real. Without the fix `remoteTipVerifyFailed` stays false and the list
    // is presented as exact with NO scanError.
    let forcedEmpty = false;
    const emptyLsRemoteRunGit = (args, opts) => {
      if (args.includes('ls-remote')) {
        forcedEmpty = true;
        return { status: 0, stdout: '', stderr: '', signal: null, timedOut: false, timeoutMs: opts?.timeoutMs };
      }
      return runGit(args, opts);
    };

    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: baseSha,
      workingBranch: 'main',
      hasPrBranch: false,
      envelope,
      token: null,
      logger: { warn: () => {}, error: () => {}, info: () => {}, debug: () => {} },
      keepRuns: true,
      _runGit: emptyLsRemoteRunGit,
    });
    assert.equal(forcedEmpty, true, 'the injected runner actually intercepted the verification ls-remote with an empty result');
    assert.equal(out.pushed, false, 'the non-ff push is rejected');
    assert.equal(out.pushFailed, true, 'a rejected push is a preserved failure');
    assert.ok(out.scanError, 'an empty ls-remote (deleted branch) is an unverified remote tip → scanError flags the list best-effort');
    assert.match(out.scanError, /remote-tip verification/, 'scanError names the remote-tip verification failure');
    assert.ok(Array.isArray(out.strandedCommits) && out.strandedCommits.length > 0, 'the best-effort strand list is still surfaced');
    assert.equal(shouldPreserveRunDir(out), true, 'the workspace is preserved for recovery');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// Item #3: the shared provisioning deadline must bind EVERY provisioning git call —
// including the local `checkout`/`rev-parse`/`config`/`symbolic-ref` calls that
// previously omitted `timeoutMs` and silently fell back to the independent 120s
// default. Assert NO recorded provisioning git call is missing a numeric timeout, and
// that a local `checkout` call is among them (proving the previously-unbounded calls
// now draw from the budget).
test('provisionRepo binds EVERY git call to the shared budget — no local call (checkout/rev-parse/config) escapes with the independent default (Copilot advisory: budget hole on checkout)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, baseRef: 'main', submodules: false },
      branch: { base: 'main', create: 'feat/x', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const calls = [];
    const recordingRunGit = (args, opts) => {
      calls.push({ sub: args.find((a) => !a.startsWith('-') && !a.startsWith('http')) || args[0], hasTimeout: typeof opts?.timeoutMs === 'number' });
      return runGit(args, opts);
    };
    provisionRepo({ envelope, token: null, runDir, timeoutMs: 120_000, _runGit: recordingRunGit });
    // Every single provisioning git call must be budget-bound.
    for (const c of calls) assert.equal(c.hasTimeout, true, `provisioning git call '${c.sub}' must carry a budget timeout, not fall back to the 120s default`);
    // The previously-unbounded LOCAL calls are actually exercised (so the guard bites).
    assert.ok(calls.some((c) => c.sub === 'checkout'), 'a checkout call was made and is budget-bound');
    assert.ok(calls.some((c) => c.sub === 'rev-parse' || c.sub === 'symbolic-ref' || c.sub === 'config'), 'a local rev-parse/symbolic-ref/config call was made and is budget-bound');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// ---- Round 5 (Copilot review of 9de4598) ---------------------------------

// Item #1: under the shared provisioning budget a mandatory branch-STATE probe
// (`symbolic-ref -q HEAD` / `rev-parse --verify --quiet HEAD`) can TIME OUT if the
// clone consumed the deadline. A timed-out probe must NOT be classified as
// detached/unborn (→ workingBranch=null → push skipped → the harness commits on the
// real base and the workspace is reaped: silent work loss). It must throw a RETRYABLE
// ProvisionError so the job is redelivered.
for (const probe of ['symbolic-ref', 'rev-parse']) {
  test(`provisionRepo throws a retryable ProvisionError when the mandatory ${probe} branch-state probe TIMES OUT (never a detached/workingBranch=null success) (Copilot advisory: timeout must not look detached)`, { skip: !gitOk }, () => {
    const { root, origin } = makeOriginRepo();
    const runDir = mkdtempSync(join(root, 'run-'));
    try {
      const envelope = {
        schemaVersion: 1,
        repository: { provider: 'github', url: origin, submodules: false },
        branch: { base: 'main', create: 'feat/x', push: true },
        setup: { commands: [], env: {}, secretRefs: [] },
        task: { allowPr: false },
      };
      // Delegate every git call to the real runGit EXCEPT the targeted branch-state
      // probe, which we force to look TIMED OUT exactly as spawnSync surfaces it:
      // SIGTERM-killed, status coerced to 128, `timedOut: true`.
      let forced = false;
      const timingOutRunGit = (args, opts) => {
        const isSymref = probe === 'symbolic-ref' && args[0] === 'symbolic-ref';
        const isHeadProbe = probe === 'rev-parse' && args[0] === 'rev-parse' && args.includes('--verify') && args.includes('HEAD');
        if (isSymref || isHeadProbe) {
          forced = true;
          return { status: 128, stdout: '', stderr: '', signal: 'SIGTERM', timedOut: true, timeoutMs: opts?.timeoutMs };
        }
        return runGit(args, opts);
      };
      assert.throws(
        () => provisionRepo({ envelope, token: null, runDir, _runGit: timingOutRunGit }),
        (err) => {
          assert.ok(err instanceof ProvisionError, 'a probe timeout is a RETRYABLE ProvisionError, not a silent detached success');
          return true;
        },
      );
      assert.equal(forced, true, `the injected runner actually intercepted the ${probe} probe`);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
}

test('provisionRepo cuts a fallback when branch.create names the base branch (never commits on base, issue #231)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // An explicit create that equals the base is the same work-loss misconfig as an
    // omitted create: honouring it would commit on base and non-ff-lose the work.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'create===base is treated like an omitted create');
    assert.match(prov.workingBranch, /^nano\/agent-work\/main-/, 'a non-base fallback branch was cut');
    assert.notEqual(prov.workingBranch, 'main', 'never leaves us on the base branch when pushing');
    // HEAD is on the fallback branch, not on base.
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo honours branch.create equal to base when push is disabled (read-only, no fallback)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'main', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, false, 'nothing is pushed → no strand risk → honour the explicit create');
    assert.equal(prov.workingBranch, 'main');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a fallback when branch.create names the DEFAULT branch and no base is configured (issue #231)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // With BOTH branch.base and repository.ref omitted, baseBranchName is empty even
    // though the clone lands on the remote default branch (main). An explicit
    // create='main' must still be recognized as the base and cut a fallback, not
    // commit directly on main and non-ff-lose the work.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'create===default-branch (no configured base) still cuts a fallback');
    assert.notEqual(prov.workingBranch, 'main', 'never leaves us on the default branch when pushing');
    assert.match(prov.workingBranch, /^nano\/agent-work\/main-/, 'fallback names the branch the clone landed on');
    // Issue #231 (thread 4367): the resolved effectiveBase — the default branch the
    // clone landed on when branch.base/repository.ref are omitted — must propagate as
    // baseBranch so finalizeGit's pre-push staleness check still fires for this shape.
    assert.equal(prov.baseBranch, 'main', 'effectiveBase (checked-out default) propagates as baseBranch, not null');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo folds repository.baseRef into effectiveBase so branch.create naming the base cuts a fallback (issue #231, thread/advisory 4378)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish a feature branch so we can clone ref=feat/x while the base ref rides in
  // repository.baseRef (NOT branch.base) — the shape real PR envelopes use.
  const wc = mkdtempSync(join(root, 'wc4378-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // ref=feat/x (the clone lands on feat/x), baseRef=main carries the base, and an
    // explicit branch.create='main' names that base. Without folding repository.baseRef
    // into effectiveBase the guard treated 'main' as an ordinary work branch and would
    // `checkout -B main` → commit/push DIRECTLY on the base (the #231 hazard), AND the
    // pre-push staleness check would watch the FEATURE ref instead of main.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', baseRef: 'main', submodules: false },
      branch: { create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'create===repository.baseRef cuts a fallback, not a direct base checkout');
    assert.notEqual(prov.workingBranch, 'main', 'never leaves us on the base branch when pushing');
    assert.match(prov.workingBranch, /^nano\/agent-work\//, 'a non-base fallback work branch was cut');
    assert.equal(prov.baseBranch, 'main', 'effectiveBase folds in repository.baseRef so the staleness check watches main, not feat/x');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo commits + pushes on the checked-out PR head (ref=feat/x, baseRef carries the base, NO branch.create) instead of stranding on a fallback (#270; was #231/4317)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish a feature branch so we can clone ref=feat/x while the base rides in
  // repository.baseRef (NOT branch.base) with NO branch.create — the split shape.
  const wc = mkdtempSync(join(root, 'wc4317-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // This IS the real review-round / fix-ci / rebase envelope: ref=feat/x is the PR
    // HEAD (the clone lands on it), baseRef=main is emitted ONLY so the harness fetches
    // the base tip for the diff (it is NOT the push target), and there is NO
    // branch.create. feat/x is a per-PR head branch, not the shared base — pushing there
    // does not race the base, it is the whole point. Cutting a nano/agent-work fallback
    // here strands the agent's commit off the PR head so the head never advances, which
    // nano-workforce's convergence loop flags as a spurious no-advance escalation
    // (the #270 divergence that stranded nano-coder#26/#28). effectiveBase still folds
    // in baseRef so the pre-push staleness check watches main, not feat/x.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', baseRef: 'main', submodules: false },
      branch: { push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/x', 'stays on the PR head branch so the push advances the PR head');
    assert.equal(prov.fallbackBranch, false, 'does NOT cut a fallback for a non-base PR head');
    assert.ok(!/^nano\/agent-work\//.test(prov.workingBranch), 'not diverted onto a throwaway fallback ref');
    assert.equal(prov.baseBranch, 'main', 'effectiveBase still resolves the configured base ref (baseRef) for the staleness check');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), 'feat/x', 'HEAD stays on the PR head branch');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a fallback when branch.create names the remote DEFAULT branch on a feature-ref checkout with NO configured base (issue #231, thread 4435)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish a feature branch so we can clone ref=feat/x (the clone lands on feat/x).
  const wc = mkdtempSync(join(root, 'wc4435-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // ref=feat/x lands the clone on feat/x, so effectiveBase resolves to the FEATURE
    // ref (checkedOut wins) — NOT the real base. With NO branch.base and NO baseRef,
    // an explicit branch.create='main' (the remote default) would otherwise be treated
    // as an ordinary work branch → `checkout -B main` → commit + push DIRECTLY on the
    // base (the #231 non-ff work-loss hazard). singleBranch:true means the clone has
    // no local origin/HEAD, so the guard must resolve the default via the bounded
    // `ls-remote --symref` network fallback and still cut a fallback off feat/x.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, submodules: false },
      branch: { create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'create names the remote default → treated like an omitted create, a fallback is cut');
    assert.notEqual(prov.workingBranch, 'main', 'never leaves us on the remote default branch when pushing');
    assert.notEqual(prov.workingBranch, 'feat/x', 'a fresh fallback work branch is cut, not the checked-out ref');
    assert.match(prov.workingBranch, /^nano\/agent-work\//, 'a non-base fallback work branch was cut');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo FAILS CLOSED (cuts a fallback) when the remote default is UNVERIFIABLE and no base is configured (issue #231, thread 4444)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const wc = mkdtempSync(join(root, 'wc4444-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  // DETACH the origin's HEAD to a raw SHA so `ls-remote --symref origin HEAD`
  // advertises no `ref: refs/heads/... HEAD` line — the remote default becomes
  // UNVERIFIABLE. Combined with singleBranch:true (no local origin/HEAD) and NO
  // configured base, an explicit branch.create='main' cannot be confirmed to be
  // (or not be) the default branch. The guard must fail CLOSED — cut a throwaway
  // fallback rather than honor `checkout -B main` and risk pushing straight onto
  // a possibly-default branch (the #231 non-ff work-loss hazard).
  const sha = g(['rev-parse', 'HEAD'], wc);
  g(['-c', 'safe.bareRepository=all', 'update-ref', '--no-deref', 'HEAD', sha], origin);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, submodules: false },
      branch: { create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'unverifiable default + no base → fail closed, a fallback is cut');
    assert.notEqual(prov.workingBranch, 'main', 'never push straight onto an unverified create when the default is unknown');
    assert.notEqual(prov.workingBranch, 'feat/x', 'a fresh fallback work branch is cut, not the checked-out ref');
    assert.match(prov.workingBranch, /^nano\/agent-work\//, 'a non-base fallback work branch was cut');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('sanitizeBranchSegment reapplies trailing-dot/.lock checks AFTER truncation (issue #231, suppressed 3933)', () => {
  // A valid long base name with a dot at char 60 must not leave a trailing '.'
  // after .slice(0, 60), or `git checkout -B` rejects the fallback ref and the job
  // sheds. The cleanup must run AFTER truncation, not before.
  const dotAt60 = 'a'.repeat(59) + '.' + 'bbbbb'; // 65 chars; char index 59 is '.'
  const out = sanitizeBranchSegment(dotAt60);
  assert.ok(out.length <= 60, 'segment is bounded to 60 chars');
  assert.doesNotMatch(out, /[.-]$/, 'no trailing dot or dash survives truncation');
  assert.doesNotMatch(out, /\.lock$/i, 'no trailing ".lock" survives truncation');
  // A name that truncates to end in ".lock" is also repaired post-slice.
  const lockAt = 'c'.repeat(55) + '.lockXX'; // slices to 60 → ends '...c.lock'
  assert.doesNotMatch(sanitizeBranchSegment(lockAt), /\.lock$/i, 'post-truncation ".lock" is neutralized');
  // Leading junk is still stripped and empties still fall back to 'base'.
  assert.equal(sanitizeBranchSegment('...'), 'base');
  assert.equal(sanitizeBranchSegment('---feat/x'), 'feat-x');
});

test('shouldPreserveRunDir preserves the run dir only when a push FAILED (issue #231, suppressed 8491)', () => {
  // The recovery guarantee: a failed push strands the new commits in the throwaway
  // clone, so the run dir must survive even under --keep-runs=false. This is the
  // extracted, testable cleanup seam for that decision.
  assert.equal(shouldPreserveRunDir({ pushFailed: true, strandedCommits: ['abc'] }), true, 'preserve on push failure');
  assert.equal(shouldPreserveRunDir({ pushFailed: false, pushed: true }), false, 'do not preserve a clean push');
  assert.equal(shouldPreserveRunDir({ pushed: false }), false, 'no pushFailed flag ⇒ not a strand ⇒ no preserve');
  assert.equal(shouldPreserveRunDir(null), false, 'no git result ⇒ no preserve');
  assert.equal(shouldPreserveRunDir(undefined), false, 'undefined git result ⇒ no preserve');
});

test('computeRelayCloseReason closes as error on ANY hard finalize failure, keyed off pushFailed not pushError (Copilot advisory: relay close-reason)', () => {
  // A clean run closes normal.
  assert.equal(computeRelayCloseReason({ ok: true, aborted: false }, true, { pushed: true }), 'normal');
  assert.equal(computeRelayCloseReason({ ok: true }, true, null), 'normal');
  // A killed run takes precedence over everything.
  assert.equal(computeRelayCloseReason({ aborted: true, ok: false }, false, { pushFailed: true }), 'job-killed');
  // A failed harness / incomplete run closes error.
  assert.equal(computeRelayCloseReason({ ok: false }, true, null), 'error', 'failed harness result ⇒ error');
  assert.equal(computeRelayCloseReason({ ok: true }, false, null), 'error', 'run did not complete ⇒ error');
  // An ATTEMPTED-and-rejected push (pushError present) closes error.
  assert.equal(computeRelayCloseReason({ ok: true }, true, { pushFailed: true, pushError: '! [rejected] (non-fast-forward)' }), 'error');
  // The regression the advisory targets: a branch-mismatch / incomplete-scan finalize
  // sets pushFailed WITHOUT pushError (no push was attempted) — it MUST still close
  // as error, not normal.
  assert.equal(computeRelayCloseReason({ ok: true }, true, { pushFailed: true, branchMismatch: { expected: 'feat/x', actual: 'main' } }), 'error', 'branch-mismatch strand (no pushError) ⇒ error');
  assert.equal(computeRelayCloseReason({ ok: true }, true, { pushFailed: true, scanError: 'rev-list ... exited 128' }), 'error', 'incomplete-scan strand (no pushError) ⇒ error');
});

test('provisionRepo mints the fallback branch from the run UUID, not the run-dir basename (cross-worker collision safety, issue #231)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const runId = '11111111-2222-3333-4444-555555555555';
    const prov = provisionRepo({ envelope, token: null, runDir, runId });
    assert.equal(prov.fallbackBranch, true);
    assert.equal(prov.workingBranch, `nano/agent-work/main-${runId}`, 'the globally-unique run UUID suffixes the fallback ref');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit surfaces stranded commit SHAs on a non-ff push rejection (issue #231 defense #2)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // provisionRepo now refuses to leave us on the base branch, so drive finalizeGit
    // directly with workingBranch='main' to exercise its non-ff push handling: the
    // exact misconfig that strands work when the remote base advances. finalizeGit
    // must not swallow it.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // Land back on local main (still at the cloned base tip) to simulate work made
    // directly on base, then let the remote base advance under us.
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    advanceOrigin(root, origin, 'main');
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'slice work'], prov.workspaceDir);
    const headSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, workingBranch: 'main', envelope, token: null });
    assert.equal(out.pushed, false, 'the non-ff push is rejected');
    assert.ok(out.pushError, 'the push error is recorded');
    assert.equal(out.pushFailed, true, 'the failure is flagged, not soft');
    assert.deepEqual(out.strandedCommits, [headSha], 'the at-risk commit SHAs are surfaced for recovery');
    assert.equal(out.baseAdvanced, 1, 'the staleness check attributed the cause');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit does NOT report an already-PUSHED prefix as stranded on a non-ff reject (issue #231, suppressed advisory 4960)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // Drive finalizeGit directly with workingBranch='main' (provisionRepo refuses to
    // leave us on the base) to exercise the non-ff push-reject strand path with a
    // previously-landed prefix. The reviewer's scenario: C1 is ALREADY pushed, a later
    // local C2 follows, and another actor advances the remote FROM C1 — so pushing C2
    // is rejected non-ff, yet C1 is already recoverable on the remote and must NOT be
    // reported as stranded.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    // C1: commit and PUSH so origin/main (and the local remote-tracking ref) carries
    // it — the already-published prefix.
    writeFileSync(join(prov.workspaceDir, 'c1.txt'), 'c1\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'C1'], prov.workspaceDir);
    const c1 = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    g(['push', '-q', 'origin', 'main'], prov.workspaceDir);
    // Another actor advances the remote FROM C1 (C1 stays an ancestor) → a later push
    // is non-ff.
    advanceOrigin(root, origin, 'main');
    // C2: the further local commit the rejected push would strand.
    writeFileSync(join(prov.workspaceDir, 'c2.txt'), 'c2\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'C2'], prov.workspaceDir);
    const c2 = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, workingBranch: 'main', envelope, token: null });
    assert.equal(out.pushed, false, 'the non-ff push is rejected');
    assert.equal(out.pushFailed, true, 'the failure is flagged');
    assert.deepEqual(out.strandedCommits, [c2], 'only the unpublished C2 is stranded');
    assert.ok(!out.strandedCommits.includes(c1), 'the already-published prefix C1 is filtered out of the recovery list');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit filters the stranded list against the VERIFIED remote tip, not a STALE remote-tracking ref (Copilot advisory #1)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // Advisory #1: on a non-ff reject the recovery list is computed with
    // `rev-list <stranded> --not --remotes`. That trusts the CLONE-TIME
    // refs/remotes/origin/<branch>, which the pre-push verification does NOT refresh
    // (its fetch only updates FETCH_HEAD). If the branch's remote tip advanced past a
    // commit we ALSO hold locally, the stale tracking ref fails to exclude it and it
    // is wrongly reported UNPUSHED. The fix excludes against the VERIFIED remote tip.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    // Simulate the single-branch / PR-review clone shape: narrow the fetch refspec to
    // the base only. Then the landed-check's `git fetch origin refs/heads/feat/work`
    // updates FETCH_HEAD but does NOT opportunistically refresh
    // refs/remotes/origin/feat/work (no matching refspec) — so `--not --remotes`
    // trusts a STALE tracking ref, which is exactly the advisory-#1 hazard.
    g(['config', 'remote.origin.fetch', '+refs/heads/main:refs/remotes/origin/main'], prov.workspaceDir);
    // C1: agent commits and PUBLISHES it on origin/feat/work.
    writeFileSync(join(prov.workspaceDir, 'c1.txt'), 'c1\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'C1'], prov.workspaceDir);
    const c1 = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    g(['push', '-q', 'origin', 'feat/work'], prov.workspaceDir);
    // Make the local remote-tracking ref STALE for feat/work — as if C1 had been
    // pushed by ANOTHER actor after our clone and we never fetched its tracking ref.
    // Now `--not --remotes` can no longer see C1.
    g(['update-ref', '-d', 'refs/remotes/origin/feat/work'], prov.workspaceDir);
    // Another actor advances origin/feat/work PAST C1 (C1 stays an ancestor), so the
    // verified remote tip (C3) still contains C1 and our later push is non-ff.
    const rival = mkdtempSync(join(root, 'rival-'));
    g(['clone', '-q', origin, rival], undefined);
    g(['checkout', '-q', '-B', 'feat/work', 'origin/feat/work'], rival);
    writeFileSync(join(rival, 'rival.txt'), 'rival\n');
    g(['add', '-A'], rival);
    g(['-c', 'user.name=rival', '-c', 'user.email=rival@example.com', 'commit', '-q', '-m', 'C3'], rival);
    g(['push', '-q', 'origin', 'feat/work'], rival);
    // C2: the further local commit the rejected push actually strands.
    writeFileSync(join(prov.workspaceDir, 'c2.txt'), 'c2\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'C2'], prov.workspaceDir);
    const c2 = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, false, 'the non-ff push is rejected');
    assert.equal(out.pushFailed, true, 'the failure is flagged');
    assert.ok(!out.strandedCommits.includes(c1), 'the already-landed C1 is NOT stranded even though the remote-tracking ref was stale');
    assert.deepEqual(out.strandedCommits, [c2], 'only the genuinely-unpushed C2 is reported for recovery');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('cutFallbackBranch names the REQUESTED branch.create, not the checked-out ref, in its recovery warning (Copilot advisory #2)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const warnings = [];
  try {
    // Advisory #2: ref='feat/x' lands the clone on feat/x, but branch.create='main'
    // (recognized as the remote default) would `checkout -B main` and commit on the
    // BASE. The guard cuts a fallback instead — and the warning must name the branch
    // the commit WOULD have landed on ('main', the requested create), not the ref the
    // clone happens to sit on ('feat/x').
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', submodules: false },
      branch: { base: '', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    // Publish feat/x so the clone can pin repository.ref='feat/x'.
    const wc = mkdtempSync(join(root, 'wc-'));
    g(['clone', '-q', origin, wc], undefined);
    g(['checkout', '-q', '-b', 'feat/x'], wc);
    writeFileSync(join(wc, 'feature.txt'), 'feature\n');
    g(['add', '-A'], wc);
    g(['-c', 'user.name=seed', '-c', 'user.email=seed@example.com', 'commit', '-aqm', 'feature'], wc);
    g(['push', '-q', 'origin', 'feat/x'], wc);

    const prov = provisionRepo({
      envelope,
      token: null,
      runDir,
      logger: { warn: (m) => warnings.push(m), info: () => {}, debug: () => {} },
    });
    assert.ok(/^nano\/agent-work\//.test(prov.workingBranch), 'a fallback branch was cut');
    assert.ok(
      warnings.some((m) => /work would otherwise be committed on branch 'main'/.test(m) && /resolved base 'main'/.test(m)),
      "names the requested create ('main') and the resolved base, not the checked-out feat/x",
    );
    assert.ok(
      !warnings.some((m) => /committed on branch 'feat\/x'/.test(m)),
      'does NOT mislabel the recovery target as the checked-out feature ref',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit detects a base advance for a singleBranch clone whose BRANCH base was absent at clone (Copilot advisory #3)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish feat/x so we can single-branch clone it (origin/main ABSENT at clone).
  const wc = mkdtempSync(join(root, 'wc-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['-c', 'user.name=seed', '-c', 'user.email=seed@example.com', 'commit', '-aqm', 'feature'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // The documented singleBranch shape: ref=feat/x, baseRef=main. origin/main is
    // absent at clone, so the OLD code left baseCloneSha null and finalizeGit SILENTLY
    // skipped the base-advanced staleness check. Advisory #3 captures a pre-harness
    // baseline via ls-remote so a base advance during the run is still detected.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, baseRef: 'main', submodules: false },
      branch: { base: 'main', create: 'feat/x', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.match(prov.baseCloneSha || '', /^[0-9a-f]{40}$/, 'a pre-harness base baseline was captured for the branch base');
    // The remote base (main) advances during the run.
    advanceOrigin(root, origin, 'main');
    // The agent makes a commit on its feature branch so finalize runs the push path.
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'agent work'], prov.workspaceDir);

    const warnings = [];
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: prov.startSha,
      workingBranch: prov.workingBranch,
      baseBranch: prov.baseBranch,
      baseCloneSha: prov.baseCloneSha,
      baseBaselineUnknown: prov.baseBaselineUnknown,
      hasPrBranch: prov.hasPrBranch,
      provisioned: true,
      envelope,
      token: null,
      logger: { warn: (m) => warnings.push(m), error: () => {}, info: () => {}, debug: () => {} },
      corr: 'job 1 eik 2 pik 3',
    });
    assert.equal(out.baseAdvanced, 1, 'the pre-harness baseline lets finalize detect the base advanced by one commit');
    assert.ok(
      warnings.some((m) => /remote base 'main' advanced 1 commit\(s\) since clone/.test(m) && /\[job 1 eik 2 pik 3\]/.test(m)),
      'emits the correlated base-advanced staleness warning instead of silently skipping',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit detects a base advance for a singleBranch clone whose base is an explicit branch.base with NO repository.baseRef (Copilot advisory: branch.base staleness gap)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish feat/x so we can single-branch clone it (origin/main ABSENT at clone).
  const wc = mkdtempSync(join(root, 'wc-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['-c', 'user.name=seed', '-c', 'user.email=seed@example.com', 'commit', '-aqm', 'feature'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // The gap: `branch.base=main` is the base, but there is NO `repository.baseRef`,
    // so provisionRepo runs no base fetch and origin/main is absent at clone —
    // baseCloneSha would be null and finalize would take the tag/absent SILENT skip.
    // The fix captures a pre-harness ls-remote baseline for an explicit branch.base
    // too (not only repository.baseRef), so a base advance during the run is detected.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, submodules: false },
      branch: { base: 'main', create: 'feat/x', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    let originMainPresent = true;
    try { g(['rev-parse', '--verify', '--quiet', 'refs/remotes/origin/main'], prov.workspaceDir); } catch { originMainPresent = false; }
    assert.equal(originMainPresent, false, 'origin/main is absent at clone (single-branch clone of feat/x)');
    assert.match(prov.baseCloneSha || '', /^[0-9a-f]{40}$/, 'a pre-harness base baseline was captured for the explicit branch.base');
    // The remote base (main) advances during the run.
    advanceOrigin(root, origin, 'main');
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'agent work'], prov.workspaceDir);

    const warnings = [];
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: prov.startSha,
      workingBranch: prov.workingBranch,
      baseBranch: prov.baseBranch,
      baseCloneSha: prov.baseCloneSha,
      baseBaselineUnknown: prov.baseBaselineUnknown,
      hasPrBranch: prov.hasPrBranch,
      provisioned: true,
      envelope,
      token: null,
      logger: { warn: (m) => warnings.push(m), error: () => {}, info: () => {}, debug: () => {} },
      corr: 'job 7 eik 8 pik 9',
    });
    assert.equal(out.baseAdvanced, 1, 'the pre-harness branch.base baseline lets finalize detect the base advance');
    assert.ok(
      warnings.some((m) => /remote base 'main' advanced 1 commit\(s\) since clone/.test(m)),
      'emits the base-advanced staleness warning instead of silently skipping',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo captures the clone-time base baseline (pre-fetch tip), not a post-fetch advanced tip (Copilot advisory: ls-remote before optional base fetch / TOCTOU)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish feat/x so we single-branch clone it (origin/main absent at clone; the
  // baseRef=main path runs the optional base fetch).
  const wc = mkdtempSync(join(root, 'wc-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['-c', 'user.name=seed', '-c', 'user.email=seed@example.com', 'commit', '-aqm', 'feature'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // Snapshot the true clone-time base tip (what a pre-fetch ls-remote must record).
    const cloneTimeBase = g(['ls-remote', '--heads', origin, 'refs/heads/main'], undefined).split(/\s+/)[0];
    assert.match(cloneTimeBase, /^[0-9a-f]{40}$/);
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, baseRef: 'main', submodules: false },
      branch: { base: 'main', create: 'feat/x', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // The baseline must be the pre-fetch clone-time tip. If the ls-remote ran AFTER
    // the optional base fetch and the remote had advanced, this would drift.
    assert.equal(prov.baseCloneSha, cloneTimeBase, 'baseCloneSha is the clone-time (pre-fetch) base tip');
    // A subsequent advance is measured relative to that pinned clone-time baseline.
    advanceOrigin(root, origin, 'main');
    const afterAdvance = g(['ls-remote', '--heads', origin, 'refs/heads/main'], undefined).split(/\s+/)[0];
    assert.notEqual(afterAdvance, cloneTimeBase, 'origin/main really advanced');
    assert.equal(prov.baseCloneSha, cloneTimeBase, 'the pinned baseline is unaffected by the later advance');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit refuses to push when the harness moved HEAD off the work branch (issue #231, thread 4524)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    // The harness checks out the base branch and commits THERE instead of on the
    // provisioned work branch — the silent work-loss shape: pushing 'feat/work'
    // would report success while the base commit is reaped with the workspace.
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    writeFileSync(join(prov.workspaceDir, 'stray.txt'), 'stray\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'stray work on base'], prov.workspaceDir);
    const strayedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, false, 'the misdirected push is refused');
    assert.equal(out.pushFailed, true, 'a branch mismatch is a hard, preserved failure');
    assert.deepEqual(out.branchMismatch, { expected: 'feat/work', actual: 'main', strandedOnBranch: 0 }, 'the mismatch is reported');
    assert.deepEqual(out.strandedCommits, [strayedSha], 'the at-risk commit is surfaced for recovery');
    // Nothing was published: the provisioned work branch never reached the remote.
    assert.throws(() => g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', 'refs/heads/feat/work'], origin), 'no stale ref was published');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit reports a detached-HEAD harness move as detached, not a branch literally named HEAD (issue #231, thread 4574)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    // The harness DETACHES HEAD (e.g. `git checkout <sha>`) and commits there —
    // `git rev-parse --abbrev-ref HEAD` then echoes the literal 'HEAD'. That must
    // be normalized to the detached state, not recorded as a branch named 'HEAD'.
    g(['checkout', '-q', '--detach', 'HEAD'], prov.workspaceDir);
    writeFileSync(join(prov.workspaceDir, 'stray.txt'), 'stray\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'stray work on detached HEAD'], prov.workspaceDir);
    const strayedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true, 'a HEAD move off the work branch is a preserved failure');
    assert.deepEqual(out.branchMismatch, { expected: 'feat/work', actual: null, strandedOnBranch: 0 }, "the detached sentinel is normalized to null, not the string 'HEAD'");
    assert.deepEqual(out.strandedCommits, [strayedSha], 'the at-risk commit is surfaced for recovery');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit surfaces a REFLOG-ONLY detached commit (HEAD returned to the work branch) as stranded + preserves the run (Copilot advisory: detached/reflog scan gap)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    const startSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    // The harness DETACHES HEAD, commits there, then checks the work branch back
    // out. The detached commit is now on NO branch and HEAD is back at startSha, so
    // it is invisible to BOTH startSha..HEAD (out.commits) AND the `--branches` stray
    // scan — it is reachable ONLY via the reflog. Without the reflog scan the push
    // gate sees nothing and cleanup would reap the only copy.
    g(['checkout', '-q', '--detach', 'HEAD'], prov.workspaceDir);
    writeFileSync(join(prov.workspaceDir, 'stray.txt'), 'reflog-only\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'work on a since-abandoned detached HEAD'], prov.workspaceDir);
    const detachedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    g(['checkout', '-q', 'feat/work'], prov.workspaceDir);
    assert.equal(g(['rev-parse', 'HEAD'], prov.workspaceDir), startSha, 'HEAD is back on the (unmodified) work branch — the detached commit lives only in the reflog');
    assert.equal(g(['branch', '--contains', detachedSha, '--all'], prov.workspaceDir), '', 'no branch reaches the detached commit');

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true, 'a reflog-only stray must fail-preserve, not silently skip the push');
    assert.ok(out.strandedCommits?.includes(detachedSha), 'the reflog-only detached commit is surfaced for recovery');
    assert.equal(shouldPreserveRunDir(out), true, 'the run workspace is preserved so the reflog-only commit stays recoverable');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit measures base advance against the CLONE-TIME base SHA even if the harness re-fetched the base (issue #231/#229, thread 4600)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: '', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true);
    assert.equal(g(['rev-parse', '--verify', 'refs/remotes/origin/main'], prov.workspaceDir), prov.baseCloneSha, 'provisionRepo snapshots the clone-time base SHA');

    // The base advances on the remote AND the harness itself fetches it, moving the
    // clone's own `refs/remotes/origin/main` forward. A finalize that re-read that
    // remote-tracking ref now would see the advanced tip and report a ZERO advance;
    // anchoring on the captured clone-time SHA must still see the real advance.
    advanceOrigin(root, origin, 'main');
    g([...['fetch', '-q', 'origin', 'main']], prov.workspaceDir);
    assert.notEqual(g(['rev-parse', '--verify', 'refs/remotes/origin/main'], prov.workspaceDir), prov.baseCloneSha, 'the harness advanced the clone-local base ref');

    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'slice work'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.baseAdvanced, 1, 'the clone-time anchor still detects the base advance the harness would have masked');
    assert.equal(out.pushed, true, 'a fresh work branch still fast-forwards');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit strands commits the harness made off the work branch even when HEAD is returned to it (issue #231, thread 4604)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    const startSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // The harness checks out the base, commits THERE, then RETURNS HEAD to the
    // untouched work branch. `startSha..HEAD` is now empty (HEAD is back at
    // startSha), so the old `out.commits.length > 0` gate never ran and the base
    // commit was silently reaped with the workspace. finalizeGit must still detect
    // the off-branch commit and preserve it.
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    writeFileSync(join(prov.workspaceDir, 'stray.txt'), 'stray\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'stray work off the work branch'], prov.workspaceDir);
    const strayedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    g(['checkout', '-q', 'feat/work'], prov.workspaceDir);
    assert.equal(g(['rev-parse', 'HEAD'], prov.workspaceDir), startSha, 'HEAD is back on the unmodified work branch (empty startSha..HEAD)');

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, false, 'nothing is pushed while off-branch work is stranded');
    assert.equal(out.pushFailed, true, 'the abandoned off-branch commit is a hard, preserved failure');
    assert.deepEqual(out.strandedCommits, [strayedSha], 'the off-branch commit SHA is surfaced for recovery');
    assert.equal(out.branchMismatch.expected, 'feat/work');
    assert.equal(out.branchMismatch.actual, null, 'HEAD is back on the work branch, so there is no distinct current branch to report');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit PUSHES the work branch when the harness committed on it but left HEAD on the base (issue #231, thread 4601)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    const startSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // The harness commits ON the work branch (the intended output)...
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'real work on the work branch'], prov.workspaceDir);
    const workSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // ...then leaves HEAD back on the untouched base. `startSha..HEAD` is empty and
    // the work branch is excluded from offBranchStray, so the OLD gate skipped BOTH
    // the push AND the preservation path — the only copy of the work was reaped with
    // the workspace. finalizeGit must instead push the work branch by name: it holds
    // exactly the intended commits, so publishing it loses nothing and strands nothing.
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    assert.equal(g(['rev-parse', 'HEAD'], prov.workspaceDir), startSha, 'HEAD is back at the base tip (empty startSha..HEAD)');

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, 'the work branch is published even though HEAD moved off it');
    assert.ok(!out.pushFailed, 'no strand — all new work is on the pushable work branch');
    assert.equal(out.strandedCommits, undefined, 'nothing is stranded');
    // The output metadata must describe the branch we PUSHED (its tip + commits),
    // not the base HEAD was left on — otherwise a successful push reports the base
    // SHA and zero commits (threads 4646/4810, suppressed 4781/4812).
    assert.equal(out.headSha, workSha, 'headSha is promoted to the pushed work-branch tip, not the base HEAD');
    assert.deepEqual(out.commits, [workSha], 'commits describe the work-branch content, not the empty startSha..HEAD range');
    assert.equal(
      g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', 'refs/heads/feat/work'], origin),
      workSha,
      'origin/feat/work now carries the work commit',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit PUSHES the work branch when the harness committed on it then DETACHED HEAD at that same tip (issue #231, thread 4701)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    // The harness commits ON the work branch (the intended output)...
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'real work on the work branch'], prov.workspaceDir);
    const workSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // ...then DETACHES HEAD at that exact commit (e.g. `git checkout --detach HEAD`).
    // `startSha..HEAD` (out.commits) now enumerates [workSha] and HEAD is off any
    // branch (movedOff), so the OLD stray set = out.commits = [workSha] and the push
    // was FALSELY refused — even though workSha is already on the work branch and
    // `git push origin feat/work` would publish exactly it. Excluding branchCommits
    // from the moved-HEAD strays fixes the false strand.
    g(['checkout', '-q', '--detach', 'HEAD'], prov.workspaceDir);
    assert.equal(g(['rev-parse', 'HEAD'], prov.workspaceDir), workSha, 'HEAD is detached at the work-branch tip');

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, 'the work branch is published even though HEAD is detached at its tip');
    assert.ok(!out.pushFailed, 'no strand — the detached commit is already on the pushable work branch');
    assert.equal(out.strandedCommits, undefined, 'nothing is stranded');
    assert.equal(out.headSha, workSha, 'headSha is the pushed work-branch tip');
    assert.equal(
      g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', 'refs/heads/feat/work'], origin),
      workSha,
      'origin/feat/work now carries the work commit',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit does NOT strand a moved HEAD left at an already-PUBLISHED (remote-reachable) commit (issue #231, suppressed advisory 4714)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    const startSha = prov.startSha;
    // Simulate the harness advancing origin/main and leaving HEAD detached at that
    // fetched tip WITHOUT doing any local work of its own: make a commit, PUBLISH it
    // to origin's main, then rewind the work branch and detach HEAD at the fetched
    // (already-published) tip.
    writeFileSync(join(prov.workspaceDir, 'upstream.txt'), 'upstream\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'a commit that is published on origin/main'], prov.workspaceDir);
    const publishedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    g(['push', '-q', 'origin', 'HEAD:main'], prov.workspaceDir); // origin/main advances
    g(['reset', '--hard', '-q', startSha], prov.workspaceDir);   // feat/work back to start
    g(['fetch', '-q', 'origin', 'main'], prov.workspaceDir);     // refs/remotes/origin/main -> publishedSha
    g(['checkout', '-q', '--detach', publishedSha], prov.workspaceDir);
    assert.equal(g(['rev-parse', 'HEAD'], prov.workspaceDir), publishedSha, 'HEAD is detached at the already-published commit');
    // `startSha..HEAD` (out.commits) = [publishedSha] and HEAD moved off the work
    // branch, so the OLD moved-HEAD set = out.commits = [publishedSha] and the push
    // was FALSELY marked stranded (pushFailed → PR reconciliation suppressed) even
    // though that commit is already on origin/main and no local work is at risk.
    // Excluding remote-reachable commits from the moved-HEAD strays (as the
    // off-branch scan already does) fixes the false strand.
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.ok(!out.pushFailed, 'an already-published moved-HEAD commit is not a strand');
    assert.equal(out.strandedCommits, undefined, 'nothing is stranded — the commit is on origin/main');
    assert.equal(out.pushed, true, 'the (unchanged) work branch is still published, PR reconciliation not suppressed');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit records the per-ref strand split when the harness commits on BOTH the work branch and the base (issue #231, suppressed advisory 8882)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    // Commit ON the work branch (a legitimately-pushable commit)...
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'work-branch commit'], prov.workspaceDir);
    const workSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // ...then move to the base and commit THERE too (an off-branch stray). The
    // strand is now MIXED: workSha sits on the work branch, strayedSha on 'main'.
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    writeFileSync(join(prov.workspaceDir, 'stray.txt'), 'stray\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'stray on base'], prov.workspaceDir);
    const strayedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true, 'a mixed strand is refused + preserved');
    assert.equal(out.branchMismatch.expected, 'feat/work');
    assert.equal(out.branchMismatch.actual, 'main');
    assert.equal(out.branchMismatch.strandedOnBranch, 1, 'exactly the work-branch commit is attributed to the work branch');
    assert.deepEqual(new Set(out.strandedCommits), new Set([workSha, strayedSha]), 'both refs contribute to the union');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit does NOT strand ALREADY-PUSHED work-branch commits when an off-branch stray forces preservation (issue #231, suppressed advisory 4748)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'feat/work');
    // Commit on the work branch AND PUBLISH it to origin/feat/work — so this commit
    // is remote-reachable and NOT stranded...
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'published work-branch commit'], prov.workspaceDir);
    const workSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    g(['push', '-q', 'origin', 'feat/work'], prov.workspaceDir); // origin/feat/work -> workSha
    // ...then move to the base and commit an off-branch stray that IS unpublished.
    g(['checkout', '-B', 'main', 'origin/main'], prov.workspaceDir);
    writeFileSync(join(prov.workspaceDir, 'stray.txt'), 'stray\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'stray on base'], prov.workspaceDir);
    const strayedSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushFailed, true, 'the unpublished off-branch stray still forces a preserved failure');
    // The already-pushed work-branch commit must NOT be reported stranded (it lives on
    // origin/feat/work): only the genuinely unpublished stray is at risk.
    assert.deepEqual(new Set(out.strandedCommits), new Set([strayedSha]), 'only the unpublished stray is stranded — the pushed work-branch commit is filtered out');
    assert.ok(!out.strandedCommits.includes(workSha), 'the published work-branch commit is not falsely stranded');
    assert.equal(out.branchMismatch.strandedOnBranch, 0, 'no unpublished work-branch commits ⇒ strandedOnBranch is 0');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a fallback when a DETACHED repository.sha names a real remote branch via ref + branch.create (issue #231, thread 4344)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const peek = mkdtempSync(join(root, 'peek-'));
  g(['clone', '-q', origin, peek], undefined);
  const mainSha = g(['rev-parse', 'HEAD'], peek);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      // repository.sha pins the tip → HEAD is DETACHED (checkedOut/unbornBranch both
      // null) and there is NO branch.base. ref='main' + branch.create='main' means
      // the create NAMES a real remote branch (refs/remotes/origin/main resolves), so
      // honouring `checkout -B main` would commit + push directly onto the base. The
      // detached-tag path must NOT justify this: fold the remote-branch ref into the
      // effective base and cut a fallback instead.
      repository: { provider: 'github', url: origin, ref: 'main', sha: mainSha, submodules: false },
      branch: { create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.fallbackBranch, true, 'a detached ref that names a remote branch is treated as the base');
    assert.notEqual(prov.workingBranch, 'main', 'never commits directly on the base');
    assert.match(prov.workingBranch, /^nano\/agent-work\/main-/, 'fallback is namespaced off the base branch');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit treats a non-ff push as landed when the remote work branch is a DESCENDANT of headSha (issue #231, suppressed 4689)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'our work'], prov.workspaceDir);
    const headSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // Publish our work, then let ANOTHER actor push a further commit on the SAME
    // branch. At finalize our local feat/work is BEHIND origin/feat/work, so the
    // push is rejected non-ff — but our commit already landed (it is an ancestor of
    // the remote tip), so this must be treated as pushed, not a strand. This is the
    // recovery-critical `landed` decision (thread 4694): a non-zero push whose work
    // is already upstream must not be misreported as stranded.
    g(['push', '-q', 'origin', 'feat/work'], prov.workspaceDir);
    const other = join(root, 'other');
    g(['clone', '-q', '--branch', 'feat/work', origin, other], undefined);
    writeFileSync(join(other, 'more.txt'), 'more\n');
    g(['add', '-A'], other);
    g(['-c', 'user.name=other', '-c', 'user.email=other@example.com', 'commit', '-q', '-m', 'downstream commit'], other);
    g(['push', '-q', 'origin', 'feat/work'], other);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, 'our commit is already upstream (ancestor of the descendant remote tip)');
    assert.ok(!out.pushFailed, 'a landed-descendant push is not a strand');
    assert.equal(out.strandedCommits, undefined, 'no stranded commits are reported');
    assert.equal(out.headSha, headSha);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo honours branch.create equal to a TAG ref instead of silently skipping the push (issue #231, suppressed 4337)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const tagClone = mkdtempSync(join(root, 'tag-'));
  g(['clone', '-q', origin, tagClone], undefined);
  g(['tag', 'v1'], tagClone);
  g(['push', '-q', 'origin', 'v1'], tagClone);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      // repository.ref is a TAG and branch.create coincidentally equals it. The tag
      // must NOT be treated as the effective base (which would skip the explicit
      // checkout and leave workingBranch null → a silent no-push work-loss).
      repository: { provider: 'github', url: origin, ref: 'v1', submodules: false },
      branch: { base: '', create: 'v1', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'v1', 'the explicit work branch is honoured off the detached tag');
    assert.equal(prov.detached, false, 'not left detached/null');
    assert.equal(g(['rev-parse', '--verify', '--quiet', 'refs/heads/v1'], prov.workspaceDir).length, 40, 'a real branch ref was created (not left detached at the tag)');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit pushes a work branch whose name collides with a remote TAG via the explicit heads refspec (issue #231, thread 4767)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Put a tag named 'v1' on the origin so a normal clone fetches refs/tags/v1 into
  // the workspace. The work branch is ALSO named 'v1' (refs/heads/v1), so a bare
  // `git push origin v1` is ambiguous ("src refspec v1 matches more than one") and
  // would misreport the work as unpushed — the explicit refs/heads/v1:refs/heads/v1
  // refspec must disambiguate and publish it.
  const tagClone = mkdtempSync(join(root, 'tag-'));
  g(['clone', '-q', origin, tagClone], undefined);
  g(['tag', 'v1'], tagClone);
  g(['push', '-q', 'origin', 'v1'], tagClone);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'v1', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.workingBranch, 'v1', 'the work branch is the tag-colliding name');
    // provisionRepo clones with `--no-tags` (which disables AUTO tag-following);
    // whether the same-named refs/tags/v1 lands in the workspace is git-version /
    // clone-shape dependent, so explicitly fetch it to DETERMINISTICALLY guarantee
    // the collision exists when finalizeGit pushes — otherwise a bare `git push
    // origin v1` might not be ambiguous and the test would not exercise the
    // explicit-heads-refspec disambiguation it targets (Copilot advisory: same-named
    // -tag test setup). The fetch is a no-op fast-forward when the clone already
    // created it.
    g(['fetch', '--no-tags', 'origin', 'refs/tags/v1:refs/tags/v1'], prov.workspaceDir);
    assert.equal(g(['rev-parse', '--verify', '--quiet', 'refs/tags/v1'], prov.workspaceDir).length, 40, 'the same-named tag now exists, so a bare push would be ambiguous');
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'work on v1'], prov.workspaceDir);
    const workSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);

    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, 'the explicit heads refspec disambiguates the tag collision and publishes the work');
    assert.ok(!out.pushFailed, 'the collision no longer misreports a failed push');
    assert.equal(
      g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', 'refs/heads/v1'], origin),
      workSha,
      'origin refs/heads/v1 (the branch, not the tag) carries the work commit',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo derives the checked-out base via symbolic-ref, unfooled by a same-named TAG (issue #231, thread 4344)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish a branch 'v1' AND a same-named tag 'v1' on the origin, then clone with
  // `repository.ref: 'v1'` (→ `git clone --branch v1`), which lands on branch v1
  // while ALSO fetching refs/tags/v1. `git rev-parse --abbrev-ref HEAD` then returns
  // the qualified 'heads/v1' (disambiguating the branch from the tag), which the old
  // code recorded as the checked-out branch — making the returned baseBranch / the
  // pre-push staleness fetch target the bogus 'refs/heads/heads/v1'. `symbolic-ref`
  // must yield the clean 'v1'.
  const seed = mkdtempSync(join(root, 'seed-'));
  g(['clone', '-q', origin, seed], undefined);
  g(['checkout', '-q', '-B', 'v1'], seed);
  g(['push', '-q', 'origin', 'refs/heads/v1:refs/heads/v1'], seed);
  g(['tag', 'v1'], seed);
  g(['push', '-q', 'origin', 'refs/tags/v1:refs/tags/v1'], seed);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      // repository.ref='v1' checks out the branch v1 (and --branch fetches the
      // same-named tag). No branch.base / branch.create: the base is derived from
      // whatever the clone checked out, which is exactly where the tag collision
      // corrupts the abbrev-ref read.
      repository: { provider: 'github', url: origin, ref: 'v1', submodules: false },
      branch: { push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // provisionRepo clones with `--no-tags` (which disables AUTO tag-following); a
    // `--branch v1` clone still materializes refs/tags/v1 because it points at the
    // fetched branch tip, so the heads/v1-vs-tags/v1 collision is normally LIVE while
    // provisionRepo derives the base. Explicitly fetch the tag so that precondition
    // holds DETERMINISTICALLY (a stricter git that suppressed it would otherwise make
    // this bare rev-list throw on a missing ref BEFORE the real assertion, silently
    // not exercising the abbrev-ref path) — Copilot advisory: same-named-tag test
    // setup. The fetch is a no-op fast-forward when the clone already created it.
    g(['fetch', '--no-tags', 'origin', 'refs/tags/v1:refs/tags/v1'], prov.workspaceDir);
    assert.equal(g(['rev-parse', '--verify', '--quiet', 'refs/tags/v1'], prov.workspaceDir).length, 40, 'refs/tags/v1 exists so abbrev-ref would read the qualified heads/v1 — the exact collision symbolic-ref must survive');
    assert.equal(prov.baseBranch, 'v1', "the base is the clean 'v1', not the tag-disambiguated 'heads/v1'");
    assert.notEqual(prov.workingBranch, 'v1', 'a fallback work branch is cut so commits never land on the base');
    assert.match(prov.workingBranch, /^nano\/agent-work\/v1-/, "fallback is namespaced off the clean base 'v1', not 'heads/v1'");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit pushes under a finalization budget (thread 4754 — cumulative net-op cap does not break the happy path)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/budget', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'work'], prov.workspaceDir);
    const workSha = g(['rev-parse', 'HEAD'], prov.workspaceDir);
    // A generous budget must not shorten the healthy push; a fresh clone→push
    // completes in well under the derived per-op slice.
    const out = finalizeGit({ ...prov, envelope, token: null, budgetMs: 300_000 });
    assert.equal(out.pushed, true, 'the budgeted finalization still publishes the work branch');
    assert.ok(!out.pushFailed, 'no false strand under the budget cap');
    assert.equal(
      g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', 'refs/heads/feat/budget'], origin),
      workSha,
      'origin carries the pushed work commit',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a fallback from a DETACHED HEAD when branch.create equals the base (issue #231, thread 4380)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Tag the seed so we can clone a detached-HEAD checkout (repository.ref = tag).
  const tagClone = mkdtempSync(join(root, 'tag-'));
  g(['clone', '-q', origin, tagClone], undefined);
  g(['tag', 'v1'], tagClone);
  g(['push', '-q', 'origin', 'v1'], tagClone);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      // A tag checkout leaves HEAD DETACHED (checkedOut & unbornBranch both null),
      // while branch.base and branch.create BOTH name the base 'main'. The old code
      // suppressed the explicit checkout (create === effectiveBase) but then hit no
      // fallback arm → workingBranch stayed null, so finalizeGit skipped the push
      // AND its preservation path, silently deleting the harness's commits.
      repository: { provider: 'github', url: origin, ref: 'v1', submodules: false },
      branch: { base: 'main', create: 'main', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.detached, false, 'the detached HEAD is promoted to a pushable fallback, not left null');
    assert.equal(prov.fallbackBranch, true, 'a fallback work branch is cut from the detached HEAD');
    assert.notEqual(prov.workingBranch, 'main', 'never commits directly on the base');
    assert.match(prov.workingBranch, /^nano\/agent-work\/main-/, 'fallback is namespaced off the base');
    assert.equal(g(['rev-parse', '--abbrev-ref', 'HEAD'], prov.workspaceDir), prov.workingBranch, 'HEAD is on the fallback branch');
    // End-to-end: the harness commits, and finalizeGit PUSHES the fallback (the
    // commits are no longer silently stranded on a detached HEAD).
    writeFileSync(join(prov.workspaceDir, 'work.txt'), 'work\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['-c', 'user.name=nano', '-c', 'user.email=nano@example.com', 'commit', '-q', '-m', 'agent work'], prov.workspaceDir);
    const out = finalizeGit({ ...prov, envelope, token: null });
    assert.equal(out.pushed, true, 'the fallback branch is pushed (no silent work-loss)');
    assert.equal(out.commits.length, 1, 'the agent commit is enumerated');
    assert.equal(
      g(['-c', 'safe.bareRepository=all', 'rev-parse', '--verify', `refs/heads/${prov.workingBranch}`], origin).length,
      40,
      'the fallback branch reached the remote',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo cuts a fallback when branch.create equals the UNBORN default on an empty repo (issue #231, thread 4337)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const origin = join(root, 'origin.git');
  g(['init', '-q', '--bare', origin], undefined);
  // Force the empty remote's symbolic default so the clone's unborn branch is 'master'.
  g(['-c', 'safe.bareRepository=all', 'symbolic-ref', 'HEAD', 'refs/heads/master'], origin);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      // Explicit branch.create equal to the symbolic default: on an empty repo the
      // default is unborn (checkedOut null), so it must be treated like the base and
      // cut a fallback rather than committing the first commit directly on it.
      branch: { base: '', create: 'master', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.detached, false);
    assert.equal(prov.fallbackBranch, true, 'branch.create==unborn default cuts a fallback');
    assert.notEqual(prov.workingBranch, 'master', 'never commits the first commit directly on the base');
    assert.match(prov.workingBranch, /^nano\/agent-work\/master-/, 'fallback is namespaced off the unborn default');
    assert.equal(g(['symbolic-ref', '--short', 'HEAD'], prov.workspaceDir), prov.workingBranch, 'HEAD is on the (unborn) fallback branch, not the base');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo checks out a commit SHA via repository.sha (detached, not via --branch)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // add a second commit so we can pin the FIRST one by SHA
  const wc = mkdtempSync(join(root, 'wc-'));
  g(['clone', '-q', origin, wc], undefined);
  const firstSha = g(['rev-parse', 'HEAD'], wc);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  writeFileSync(join(wc, 'two.txt'), 'two\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'second'], wc);
  g(['push', '-q', 'origin', 'main'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, sha: firstSha, submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(g(['rev-parse', 'HEAD'], prov.workspaceDir), firstSha, 'HEAD is pinned to the requested SHA');
    assert.equal(prov.workingBranch, null, 'a SHA checkout has no branch');
    assert.equal(prov.detached, true);
    assert.equal(prov.ref, firstSha, 'exposes the effective SHA ref');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo rejects a non-hex repository.sha with a ProvisionError (issue #91 review)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    for (const badSha of ['--upload-pack=evil', 'not-a-sha', 'zzzz', 'HEAD~1']) {
      const envelope = {
        schemaVersion: 1,
        repository: { provider: 'github', url: origin, sha: badSha, submodules: false },
        branch: { base: '', create: '', push: false },
        setup: { commands: [], env: {}, secretRefs: [] },
        task: { allowPr: false },
      };
      assert.throws(() => provisionRepo({ envelope, token: null, runDir }), (err) => {
        assert.ok(err instanceof ProvisionError, `${badSha} throws ProvisionError`);
        assert.match(err.message, /repository\.sha/, 'names the offending field');
        return true;
      }, `non-hex sha ${JSON.stringify(badSha)} is rejected fast`);
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo treats a hex-like ref as a branch, not a SHA (issue #91 review)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // A legitimately-named branch whose name looks like a hex SHA. The old
  // "any hex-looking ref is a SHA" heuristic would skip `--branch`, then
  // `git fetch origin deadbeef` / `git checkout --detach deadbeef` would fail.
  const hexBranch = 'deadbeef';
  const wc = mkdtempSync(join(root, 'wc-hexref-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', hexBranch], wc);
  writeFileSync(join(wc, 'hexbranch.txt'), 'hex\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'hex branch commit'], wc);
  g(['push', '-q', 'origin', hexBranch], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: hexBranch, submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.ok(existsSync(join(prov.workspaceDir, 'hexbranch.txt')), 'the hex-named branch is checked out via --branch');
    assert.equal(prov.workingBranch, hexBranch, 'HEAD is on the branch, not a detached SHA');
    assert.equal(prov.detached, false, 'a hex-named branch ref is not a detached checkout');
    assert.equal(prov.ref, hexBranch, 'exposes the branch ref, not a raw sha');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo honors singleBranch + filter and fetches the base for a base...head diff (issue #91)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Add a feature branch with an extra commit on top of main.
  const wc = mkdtempSync(join(root, 'wc2-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, filter: 'blob:none', baseRef: 'main', submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.ok(existsSync(join(prov.workspaceDir, 'feature.txt')), 'the feature branch is checked out');
    // singleBranch restricts the fetch refspec to just the ref branch.
    const fetchRefspecs = g(['config', '--get-all', 'remote.origin.fetch'], prov.workspaceDir);
    assert.match(fetchRefspecs, /feat\/x/, 'single-branch clone tracks only the ref branch');
    // filter records a partial-clone filter on the remote.
    assert.equal(g(['config', 'remote.origin.partialclonefilter'], prov.workspaceDir), 'blob:none', 'partial clone filter is set');
    // The base was fetched and is exposed for a base...head diff.
    assert.equal(prov.base, 'origin/main');
    assert.equal(prov.baseFetchError, undefined, 'base fetch succeeded');
    assert.match(g(['rev-parse', 'origin/main'], prov.workspaceDir), /^[0-9a-f]{40}$/, 'origin/main resolves after the base fetch');
    const diff = g(['diff', '--name-only', 'origin/main...HEAD'], prov.workspaceDir);
    assert.equal(diff, 'feature.txt', 'base...head diff computes the feature change');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo captures a pre-harness base baseline via ls-remote for a BRANCH base absent at clone (advisory #3, supersedes 4473)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // Publish a feature branch so we can single-branch clone it (leaving origin/main
  // ABSENT at clone time).
  const wc = mkdtempSync(join(root, 'wc4473-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', 'feat/x'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      // single-branch clone of feat/x ⇒ refs/remotes/origin/main does NOT exist at
      // clone; baseRef='main' + branch.base='main' make effectiveBase='main', so the
      // optional base fetch is what CREATES origin/main.
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, baseRef: 'main', submodules: false },
      branch: { base: 'main', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    // The AUTHORITATIVE remote tip of the base branch at provision time — provisioning
    // must snapshot exactly this, PRE-HARNESS, via a fresh ls-remote.
    const remoteMain = g(['ls-remote', origin, 'refs/heads/main'], undefined).trim().split(/\s+/)[0];
    const prov = provisionRepo({ envelope, token: null, runDir });
    // The base fetch DID create origin/main...
    assert.match(g(['rev-parse', '--verify', 'refs/remotes/origin/main'], prov.workspaceDir), /^[0-9a-f]{40}$/, 'the base fetch created origin/main');
    // ...and advisory #3 requires a BRANCH base absent at clone to still yield a
    // clone-time baseline for finalizeGit's base-advanced check (the old behavior
    // silently kept it NULL and skipped the staleness diagnostic). The baseline is
    // taken from a FRESH ls-remote of refs/heads/main (not the post-fetch local ref),
    // so it equals the remote branch tip and finalizeGit has an anchor to measure a
    // base advance during the run.
    assert.equal(prov.baseCloneSha, remoteMain, 'branch base absent at clone ⇒ baseCloneSha snapshots the remote branch tip pre-harness');
    assert.equal(prov.baseBaselineUnknown, false, 'a captured baseline is not marked unknown');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo treats a hex-like baseRef as a branch, not a SHA (issue #91 review)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  // A legitimately-named branch whose name looks like a hex SHA. The heuristic
  // "any hex-looking baseRef is a SHA" would fetch it by id and skip creating
  // refs/remotes/origin/<baseRef>, breaking origin/<base> diffs.
  const hexBranch = 'deadbeef';
  const wc = mkdtempSync(join(root, 'wc-hex-'));
  g(['clone', '-q', origin, wc], undefined);
  g(['config', 'user.name', 'seed'], wc);
  g(['config', 'user.email', 'seed@example.com'], wc);
  g(['checkout', '-q', '-b', hexBranch], wc);
  g(['push', '-q', 'origin', hexBranch], wc);
  g(['checkout', '-q', '-b', 'feat/x', 'main'], wc);
  writeFileSync(join(wc, 'feature.txt'), 'feature\n');
  g(['add', '-A'], wc);
  g(['commit', '-q', '-m', 'feature commit'], wc);
  g(['push', '-q', 'origin', 'feat/x'], wc);
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'feat/x', singleBranch: true, baseRef: hexBranch, submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.baseFetchError, undefined, 'the hex-like branch fetch succeeded');
    assert.equal(prov.base, `origin/${hexBranch}`, 'baseRef maps to origin/<baseRef>, not a raw sha');
    assert.match(g(['rev-parse', `origin/${hexBranch}`], prov.workspaceDir), /^[0-9a-f]{40}$/, 'refs/remotes/origin/<baseRef> was created');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});


test('provisionRepo records a non-fatal baseFetchError when the base ref is missing (issue #91)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, ref: 'main', singleBranch: true, baseRef: 'no-such-base', submodules: false },
      branch: { base: '', create: 'feat/y', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.ok(existsSync(join(prov.workspaceDir, 'README.md')), 'the head clone still succeeded');
    assert.equal(prov.base, '', 'no usable base when the base fetch fails');
    assert.ok(prov.baseFetchError, 'a missing base ref is reported, not thrown');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo records a non-fatal baseFetchError (and skips the fetch) when both baseRef and baseSha are set (issue #91 review)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      // Ambiguous envelope: baseRef and baseSha are mutually exclusive. Rather
      // than silently prefer one (a surprising base...head diff), skip the fetch
      // and surface the ambiguity as a non-fatal diagnostic.
      repository: { provider: 'github', url: origin, ref: 'main', singleBranch: true, baseRef: 'main', baseSha: 'deadbeef', submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.ok(existsSync(join(prov.workspaceDir, 'README.md')), 'the head clone still succeeded');
    assert.equal(prov.base, '', 'no base is chosen when the envelope is ambiguous');
    assert.match(prov.baseFetchError, /ambiguous base.*baseRef.*baseSha/, 'the ambiguity is reported, not thrown');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo drops inherited GIT_ASKPASS/SSH_ASKPASS for an anonymous clone', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const savedGit = process.env.GIT_ASKPASS;
  const savedSsh = process.env.SSH_ASKPASS;
  process.env.GIT_ASKPASS = '/host/echo-secret';
  process.env.SSH_ASKPASS = '/host/echo-secret';
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: 'feat/x', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(prov.gitEnv.GIT_ASKPASS, undefined, 'host GIT_ASKPASS must not leak into an anonymous clone');
    assert.equal(prov.gitEnv.SSH_ASKPASS, undefined, 'host SSH_ASKPASS must not leak into an anonymous clone');
    assert.ok(prov.gitEnv.GIT_CONFIG_GLOBAL, 'anonymous clone neutralizes global git config');
  } finally {
    if (savedGit === undefined) delete process.env.GIT_ASKPASS; else process.env.GIT_ASKPASS = savedGit;
    if (savedSsh === undefined) delete process.env.SSH_ASKPASS; else process.env.SSH_ASKPASS = savedSsh;
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo throws a ProvisionError (redacted) on clone failure', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: join(root, 'does-not-exist'), submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    assert.throws(() => provisionRepo({ envelope, token: 'supersecret', runDir }), (err) => {
      assert.ok(err instanceof ProvisionError);
      assert.equal(err.message.includes('supersecret'), false, 'token must be redacted from errors');
      return true;
    });
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('describeGitFailure reports a timeout-kill (SIGTERM) with the duration and preserves last output', () => {
  const msg = describeGitFailure('git clone', {
    status: 128,
    signal: 'SIGTERM',
    stdout: "Cloning into '/tmp/ws'...",
    stderr: '',
  }, { token: null, timeoutMs: 120_000 });
  assert.match(msg, /timed out/, 'must say it timed out');
  assert.match(msg, /after 120s/, 'must state how long');
  assert.match(msg, /SIGTERM/, 'must name the kill signal');
  assert.match(msg, /Cloning into/, 'must preserve the last flushed git output');
  assert.doesNotMatch(msg, /failed \(exit/, 'a timeout must not be reported as a plain exit failure');
});

test('describeGitFailure captures BOTH streams so a fatal on stdout survives a noisy stderr', () => {
  // stderr carries only git's useless progress line; the real reason is on stdout.
  const msg = describeGitFailure('git clone', {
    status: 128,
    signal: null,
    stderr: "Cloning into '/tmp/ws'...",
    stdout: 'fatal: could not read Username for https://github.com: terminal prompts disabled',
  }, { token: null, timeoutMs: 120_000 });
  assert.match(msg, /failed \(exit 128\)/, 'a git-reported failure names the exit code');
  assert.match(msg, /fatal: could not read Username/, 'the real reason on stdout must survive');
});

test('describeGitFailure redacts the token from both streams', () => {
  const msg = describeGitFailure('git clone', {
    status: 128,
    signal: null,
    stderr: 'fatal: unable to access https://x-access-token:supersecret@github.com/o/r',
    stdout: 'supersecret leaked here too',
  }, { token: 'supersecret', timeoutMs: 120_000 });
  assert.equal(msg.includes('supersecret'), false, 'token must never appear in the failure reason');
});

test('boundGitOutput keeps head+tail instead of decapitating a long multiline error', () => {
  const head = 'fatal: the real reason is right here at the top';
  const tail = 'hint: and important recovery detail lives at the very bottom';
  const long = head + '\n' + 'x'.repeat(2000) + '\n' + tail;
  const bounded = boundGitOutput(long, 500);
  assert.ok(bounded.length <= 500, 'stays within the bound');
  assert.match(bounded, /the real reason is right here/, 'keeps the head');
  assert.match(bounded, /recovery detail lives at the very bottom/, 'keeps the tail');
  assert.match(bounded, /\[…\]/, 'marks the elision');
});

test('boundGitOutput never exceeds max even when max is smaller than the elision marker', () => {
  const long = 'x'.repeat(2000);
  for (const max of [0, 1, 3, 5, 6, 7]) {
    const bounded = boundGitOutput(long, max);
    assert.ok(bounded.length <= max, `max=${max}: stays within the bound (got ${bounded.length})`);
  }
});

test('describeGitFailure reports a non-timeout signal (e.g. SIGKILL) as a termination, not a timeout', () => {
  const msg = describeGitFailure('git clone', {
    status: 128,
    signal: 'SIGKILL',
    stdout: 'fatal: out of memory',
    stderr: '',
  }, { token: null, timeoutMs: 120_000 });
  assert.match(msg, /terminated by signal SIGKILL/, 'must name the signal');
  assert.doesNotMatch(msg, /timed out/, 'a SIGKILL/OOM kill must not be reported as a timeout');
  assert.match(msg, /out of memory/, 'must preserve the captured output');
});

test('provisionRepo: an anonymous credential-less clone fails fast with a fatal reason (no hang)', { skip: !gitOk }, () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-git-'));
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // Deterministic + offline: a non-existent local path (no network). On the
    // anonymous path provisionRepo sets GIT_TERMINAL_PROMPT=0 and strips every
    // askpass helper, so git must emit a `fatal:` at once instead of blocking on
    // a credential prompt to the timeout. Asserting the fail-fast behaviour here
    // (rather than hitting github.com) keeps the test hermetic and CI-stable.
    const missing = join(root, 'does-not-exist.git');
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: missing, submodules: false },
      branch: { base: '', create: '', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const started = Date.now();
    assert.throws(() => provisionRepo({ envelope, token: null, runDir, timeoutMs: 60_000 }), (err) => {
      assert.ok(err instanceof ProvisionError);
      assert.match(err.message, /git clone/);
      assert.doesNotMatch(err.message, /timed out/, 'a credential-less clone must fail fast, not time out');
      return true;
    });
    assert.ok(Date.now() - started < 55_000, 'must fail well before the timeout');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit enumerates new commits and pushes the branch', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // Simulate the harness doing work + committing.
    writeFileSync(join(prov.workspaceDir, 'NEW.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'agent: add NEW.txt'], prov.workspaceDir);

    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: prov.startSha,
      workingBranch: prov.workingBranch,
      envelope,
      token: null,
    });
    assert.equal(out.commits.length, 1, 'one new commit since start');
    assert.equal(out.pushed, true, out.pushError || 'push should succeed to a bare origin');
    assert.equal(out.branch, 'feat/work');
    // Origin now carries the pushed branch.
    assert.match(g(['--git-dir', origin, 'rev-parse', 'feat/work'], undefined), /^[0-9a-f]{40}$/);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit reports baseAdvanced + push failure when the remote branch moved ahead (#229)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/work', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // The agent commits locally on feat/work (off main).
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);

    // The remote BASE (main) advances during the run — this is what #231's pre-push
    // staleness check measures (baseCloneSha..origin/main), reported as baseAdvanced.
    const baseRival = mkdtempSync(join(root, 'baserival-'));
    g(['clone', '-q', origin, baseRival], undefined);
    writeFileSync(join(baseRival, 'BASE.txt'), 'base moved\n');
    g(['add', '-A'], baseRival);
    g(['-c', 'user.name=rival', '-c', 'user.email=rival@example.com', 'commit', '-q', '-m', 'rival: advance main'], baseRival);
    g(['push', '-q', 'origin', 'main'], baseRival);

    // Meanwhile the remote feat/work branch ALSO advances independently (a divergent
    // commit off main), so the branch we're about to push to has moved ahead and the
    // push is non-fast-forward.
    const rival = mkdtempSync(join(root, 'rival-'));
    g(['clone', '-q', origin, rival], undefined);
    g(['checkout', '-q', '-B', 'feat/work', 'origin/main'], rival);
    writeFileSync(join(rival, 'RIVAL.txt'), 'rival change\n');
    g(['add', '-A'], rival);
    g(['-c', 'user.name=rival', '-c', 'user.email=rival@example.com', 'commit', '-q', '-m', 'rival: add RIVAL.txt'], rival);
    g(['push', '-q', 'origin', 'feat/work'], rival);

    const warnings = [];
    const errors = [];
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: prov.startSha,
      workingBranch: prov.workingBranch,
      baseBranch: prov.baseBranch,
      baseCloneSha: prov.baseCloneSha,
      hasPrBranch: prov.hasPrBranch,
      provisioned: true,
      envelope,
      token: null,
      logger: { warn: (m) => warnings.push(m), error: (m) => errors.push(m), info: () => {} },
      corr: 'job 7 eik 8 pik 9',
    });
    assert.equal(out.commits.length, 1, 'one new local commit since start');
    assert.equal(out.baseAdvanced, 1, 'detects the remote base (main) advanced by one commit before pushing');
    assert.equal(out.pushed, false, 'a non-fast-forward push is rejected');
    assert.ok(out.pushError, 'the push failure is captured');
    assert.ok(
      warnings.some((m) => /remote base 'main' advanced 1 commit\(s\) since clone/.test(m) && /\[job 7 eik 8 pik 9\]/.test(m)),
      'warns (correlated) that the remote base advanced since clone',
    );
    // The error-level push-failure line is the primary observability behavior:
    // assert it carries the correlation and the unpushed/lost-commit signal (this
    // envelope has a `branch.create` feature branch, so it is "unpushed on branch",
    // not "LOST (no PR)").
    assert.ok(
      errors.some((m) => /push of branch 'feat\/work' FAILED/.test(m) && /unpushed on branch 'feat\/work'/.test(m) && /will be LOST when the run workspace is reaped/.test(m) && /--keep-runs/.test(m) && /\[job 7 eik 8 pik 9\]/.test(m)),
      'emits a correlated error line naming the unpushed commits on the feature branch, warning they are LOST on reap without --keep-runs',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit with --keep-runs reports the feature-branch commits as retained, not LOST (#229)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/keep', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);

    // Advance origin/feat/keep so the push is non-fast-forward.
    const rival = mkdtempSync(join(root, 'rival-'));
    g(['clone', '-q', origin, rival], undefined);
    g(['checkout', '-q', '-B', 'feat/keep', 'origin/main'], rival);
    writeFileSync(join(rival, 'RIVAL.txt'), 'rival change\n');
    g(['add', '-A'], rival);
    g(['-c', 'user.name=rival', '-c', 'user.email=rival@example.com', 'commit', '-q', '-m', 'rival'], rival);
    g(['push', '-q', 'origin', 'feat/keep'], rival);

    const errors = [];
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: prov.startSha,
      workingBranch: prov.workingBranch,
      envelope,
      token: null,
      logger: { warn: () => {}, error: (m) => errors.push(m), info: () => {} },
      corr: 'job 1 eik 2 pik 3',
      keepRuns: true,
    });
    assert.equal(out.pushed, false, 'a non-fast-forward push is rejected');
    assert.ok(
      errors.some((m) => /unpushed on branch 'feat\/keep'/.test(m) && /retained in the run workspace \(--keep-runs\)/.test(m)),
      'with --keep-runs the feature-branch commits are reported retained, not LOST',
    );
    assert.ok(
      !errors.some((m) => /will be LOST/.test(m)),
      'does not claim LOST when the run workspace is retained',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit emits the loud LOST (no PR) signal when branch.create equals the base (#229)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    // Under #231 provisioning would cut a fallback branch rather than leave the agent
    // on the base, so a genuine "no PR branch" push failure is only reachable by a
    // legacy/off-branch finalize. Exercise finalizeGit's LOST-no-PR wording DIRECTLY
    // by forcing the workspace onto the base and passing hasPrBranch:false with NO
    // --keep-runs — a failed push then LOSES the commits and must keep the loud
    // "(no PR)" signal, not the weaker "unpushed on branch" wording.
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/lost', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: true },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    g(['checkout', '-q', '-B', 'main', 'origin/main'], prov.workspaceDir);
    const baseSha = g(['rev-parse', 'HEAD'], prov.workspaceDir).trim();
    writeFileSync(join(prov.workspaceDir, 'AGENT.txt'), 'agent change\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'agent: add AGENT.txt'], prov.workspaceDir);

    // Advance origin/main independently so the agent's push is non-fast-forward.
    const rival = mkdtempSync(join(root, 'rival-'));
    g(['clone', '-q', origin, rival], undefined);
    writeFileSync(join(rival, 'RIVAL.txt'), 'rival change\n');
    g(['add', '-A'], rival);
    g(['-c', 'user.name=rival', '-c', 'user.email=rival@example.com', 'commit', '-q', '-m', 'rival: add RIVAL.txt'], rival);
    g(['push', '-q', 'origin', 'main'], rival);

    const errors = [];
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: baseSha,
      workingBranch: 'main',
      hasPrBranch: false,
      envelope,
      token: null,
      logger: { warn: () => {}, error: (m) => errors.push(m), info: () => {} },
      corr: 'job 4 eik 5 pik 6',
    });
    assert.equal(out.pushed, false, 'a non-fast-forward push is rejected');
    assert.ok(
      errors.some((m) => /will be LOST \(no PR branch/.test(m) && /\[job 4 eik 5 pik 6\]/.test(m)),
      'a no-PR-branch push failure keeps the loud LOST (no PR branch) signal',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('finalizeGit falls through to the push attempt when the remote branch is absent (#229)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/fresh', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    writeFileSync(join(prov.workspaceDir, 'FRESH.txt'), 'fresh\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'agent: add FRESH.txt'], prov.workspaceDir);

    // origin has no feat/fresh yet, so the pre-push staleness fetch fails and must
    // fall through to a successful push (no baseAdvanced signal).
    const out = finalizeGit({
      workspaceDir: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      startSha: prov.startSha,
      workingBranch: prov.workingBranch,
      envelope,
      token: null,
    });
    assert.equal(out.baseAdvanced, undefined, 'no staleness signal when the remote branch is absent');
    assert.equal(out.pushed, true, out.pushError || 'the push still proceeds and succeeds');
    assert.match(g(['--git-dir', origin, 'rev-parse', 'feat/fresh'], undefined), /^[0-9a-f]{40}$/);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('resolveCommitterIdentity: prefers operator identity over the nano-agent fallback', () => {
  const savedName = process.env.GIT_AUTHOR_NAME;
  const savedEmail = process.env.GIT_AUTHOR_EMAIL;
  try {
    delete process.env.GIT_AUTHOR_NAME;
    delete process.env.GIT_AUTHOR_EMAIL;

    // git global config wins over gh, and gh is not even consulted.
    let ghCalls = 0;
    const gh = () => { ghCalls++; return { name: 'GH User', email: 'gh@example.com' }; };
    const fromGit = resolveCommitterIdentity({
      gitIdentity: () => ({ name: 'Ada Lovelace', email: 'ada@example.com' }),
      ghIdentity: gh,
    });
    assert.deepEqual({ name: fromGit.name, email: fromGit.email, source: fromGit.source },
      { name: 'Ada Lovelace', email: 'ada@example.com', source: 'git-global' });
    assert.equal(ghCalls, 0, 'gh not consulted when git config supplies both fields');

    // gh fills in fields git config lacks (single lookup).
    ghCalls = 0;
    const fromGh = resolveCommitterIdentity({
      gitIdentity: () => ({ name: '', email: '' }),
      ghIdentity: gh,
    });
    assert.deepEqual({ name: fromGh.name, email: fromGh.email, source: fromGh.source },
      { name: 'GH User', email: 'gh@example.com', source: 'gh' });
    assert.equal(ghCalls, 1, 'gh consulted at most once');

    // Nothing resolvable ⇒ the nano-agent fallback (unsigned bot identity).
    const fallback = resolveCommitterIdentity({
      gitIdentity: () => ({ name: '', email: '' }),
      ghIdentity: () => ({ name: '', email: '' }),
    });
    assert.deepEqual({ name: fallback.name, email: fallback.email, source: fallback.source },
      { name: 'nano-agent', email: 'nano-agent@users.noreply.github.com', source: 'fallback' });

    // Explicit GIT_AUTHOR_* env overrides everything (per field), and neither the
    // git-config nor gh lookups are consulted when env fully supplies both fields.
    process.env.GIT_AUTHOR_NAME = 'Env Name';
    process.env.GIT_AUTHOR_EMAIL = 'env@example.com';
    ghCalls = 0;
    let gitCalls = 0;
    const gitSpy = () => { gitCalls++; return { name: 'Ada', email: 'ada@example.com' }; };
    const fromEnv = resolveCommitterIdentity({
      gitIdentity: gitSpy,
      ghIdentity: gh,
    });
    assert.deepEqual({ name: fromEnv.name, email: fromEnv.email, source: fromEnv.source },
      { name: 'Env Name', email: 'env@example.com', source: 'env' });
    assert.equal(gitCalls, 0, 'git config not consulted when env supplies both fields');
    assert.equal(ghCalls, 0, 'gh not consulted when env supplies both fields');
  } finally {
    if (savedName === undefined) delete process.env.GIT_AUTHOR_NAME; else process.env.GIT_AUTHOR_NAME = savedName;
    if (savedEmail === undefined) delete process.env.GIT_AUTHOR_EMAIL; else process.env.GIT_AUTHOR_EMAIL = savedEmail;
  }
});

test('isPlaceholderEmail: rejects non-routable placeholders, accepts real addresses', () => {
  // Non-routable / unattributable placeholders → rejected.
  assert.equal(isPlaceholderEmail('trial-merge@nano.local'), true);
  assert.equal(isPlaceholderEmail('agent@foo.local'), true);
  assert.equal(isPlaceholderEmail('x@build.internal'), true);
  assert.equal(isPlaceholderEmail('root@localhost'), true);
  assert.equal(isPlaceholderEmail('no-at-sign'), true);
  assert.equal(isPlaceholderEmail('user@'), true, 'empty domain — not routable');
  assert.equal(isPlaceholderEmail('@example.com'), true, 'empty local part — not attributable');
  assert.equal(isPlaceholderEmail('  bob@nano.local  '), true, 'whitespace-trimmed before matching');
  assert.equal(isPlaceholderEmail('BOB@Nano.Local'), true, 'case-insensitive');
  // Real, routable addresses (incl. GitHub noreply) → accepted.
  assert.equal(isPlaceholderEmail('ada@example.com'), false);
  assert.equal(isPlaceholderEmail('12345+octocat@users.noreply.github.com'), false);
  // Empty is not a "placeholder" — it is an absent field handled by per-field
  // fallthrough, so it must NOT invalidate a source outright.
  assert.equal(isPlaceholderEmail(''), false);
  assert.equal(isPlaceholderEmail(undefined), false);
});

test('resolveCommitterIdentity: a *@nano.local (or non-routable) author is never applied', () => {
  const savedName = process.env.GIT_AUTHOR_NAME;
  const savedEmail = process.env.GIT_AUTHOR_EMAIL;
  try {
    // The exact bug: launcher injects a placeholder GIT_AUTHOR_*. It must NOT be
    // stamped onto a commit — fall through to the gh-authenticated identity.
    process.env.GIT_AUTHOR_NAME = 'trial-merge';
    process.env.GIT_AUTHOR_EMAIL = 'trial-merge@nano.local';
    const fromGh = resolveCommitterIdentity({
      gitIdentity: () => ({ name: '', email: '' }),
      ghIdentity: () => ({ name: 'octocat', email: '12345+octocat@users.noreply.github.com' }),
    });
    assert.deepEqual(
      { name: fromGh.name, email: fromGh.email, source: fromGh.source },
      { name: 'octocat', email: '12345+octocat@users.noreply.github.com', source: 'gh' },
      'placeholder env author is discarded whole (no Frankenstein name), gh identity wins');

    // With no gh identity either, it falls all the way to the marked bot fallback —
    // never the *@nano.local placeholder.
    const fallback = resolveCommitterIdentity({
      gitIdentity: () => ({ name: '', email: '' }),
      ghIdentity: () => ({ name: '', email: '' }),
    });
    assert.equal(fallback.email.endsWith('@nano.local'), false);
    assert.deepEqual(
      { name: fallback.name, email: fallback.email, source: fallback.source },
      { name: 'nano-agent', email: 'nano-agent@users.noreply.github.com', source: 'fallback' });

    // A placeholder coming from git-global config is likewise rejected in favour
    // of the gh identity — the guard secures the whole class, not just env.
    delete process.env.GIT_AUTHOR_NAME;
    delete process.env.GIT_AUTHOR_EMAIL;
    const overGitPlaceholder = resolveCommitterIdentity({
      gitIdentity: () => ({ name: 'trial-merge', email: 'trial-merge@nano.local' }),
      ghIdentity: () => ({ name: 'octocat', email: '12345+octocat@users.noreply.github.com' }),
    });
    assert.deepEqual(
      { name: overGitPlaceholder.name, email: overGitPlaceholder.email, source: overGitPlaceholder.source },
      { name: 'octocat', email: '12345+octocat@users.noreply.github.com', source: 'gh' });
  } finally {
    if (savedName === undefined) delete process.env.GIT_AUTHOR_NAME; else process.env.GIT_AUTHOR_NAME = savedName;
    if (savedEmail === undefined) delete process.env.GIT_AUTHOR_EMAIL; else process.env.GIT_AUTHOR_EMAIL = savedEmail;
  }
});

test('resolveCommitterIdentity: whitespace-only name/email fields fall through as absent', () => {
  const savedName = process.env.GIT_AUTHOR_NAME;
  const savedEmail = process.env.GIT_AUTHOR_EMAIL;
  try {
    // A launcher that injects space-padded/whitespace-only GIT_AUTHOR_* must not
    // have that blank value treated as "present" — it would block per-field
    // fallthrough and get stamped as an invalid commit identity. Blank fields
    // behave like absent, so the git-global identity fills them per field.
    process.env.GIT_AUTHOR_NAME = '   ';
    process.env.GIT_AUTHOR_EMAIL = '   ';
    const filled = resolveCommitterIdentity({
      gitIdentity: () => ({ name: 'Grace Hopper', email: 'grace@example.com' }),
      ghIdentity: () => ({ name: 'octocat', email: '12345+octocat@users.noreply.github.com' }),
    });
    assert.deepEqual(
      { name: filled.name, email: filled.email, source: filled.source },
      { name: 'Grace Hopper', email: 'grace@example.com', source: 'git-global' },
      'whitespace-only env fields are treated as absent and filled from git-global');

    // Space-padded but otherwise valid fields are trimmed rather than stamped raw.
    process.env.GIT_AUTHOR_NAME = '  Ada Lovelace  ';
    process.env.GIT_AUTHOR_EMAIL = '  ada@example.com  ';
    const trimmed = resolveCommitterIdentity({
      gitIdentity: () => ({ name: '', email: '' }),
      ghIdentity: () => ({ name: '', email: '' }),
    });
    assert.deepEqual(
      { name: trimmed.name, email: trimmed.email, source: trimmed.source },
      { name: 'Ada Lovelace', email: 'ada@example.com', source: 'env' },
      'space-padded env fields are trimmed, not stamped with surrounding whitespace');
  } finally {
    if (savedName === undefined) delete process.env.GIT_AUTHOR_NAME; else process.env.GIT_AUTHOR_NAME = savedName;
    if (savedEmail === undefined) delete process.env.GIT_AUTHOR_EMAIL; else process.env.GIT_AUTHOR_EMAIL = savedEmail;
  }
});

test('provisionRepo stamps the operator identity onto the workspace (commits as the human)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const savedName = process.env.GIT_AUTHOR_NAME;
  const savedEmail = process.env.GIT_AUTHOR_EMAIL;
  try {
    process.env.GIT_AUTHOR_NAME = 'Grace Hopper';
    process.env.GIT_AUTHOR_EMAIL = 'grace@example.com';
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/ident', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    assert.equal(g(['config', 'user.name'], prov.workspaceDir), 'Grace Hopper');
    assert.equal(g(['config', 'user.email'], prov.workspaceDir), 'grace@example.com');
    // A commit the harness would make is authored as the operator, not nano-agent.
    writeFileSync(join(prov.workspaceDir, 'A.txt'), 'x\n');
    g(['add', '-A'], prov.workspaceDir);
    g(['commit', '-q', '-m', 'change'], prov.workspaceDir);
    assert.equal(g(['log', '-1', '--format=%an <%ae>'], prov.workspaceDir), 'Grace Hopper <grace@example.com>');
  } finally {
    if (savedName === undefined) delete process.env.GIT_AUTHOR_NAME; else process.env.GIT_AUTHOR_NAME = savedName;
    if (savedEmail === undefined) delete process.env.GIT_AUTHOR_EMAIL; else process.env.GIT_AUTHOR_EMAIL = savedEmail;
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo pins GIT_AUTHOR_*/GIT_COMMITTER_* env so a placeholder author is never stamped over config', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  const savedName = process.env.GIT_AUTHOR_NAME;
  const savedEmail = process.env.GIT_AUTHOR_EMAIL;
  const savedCName = process.env.GIT_COMMITTER_NAME;
  const savedCEmail = process.env.GIT_COMMITTER_EMAIL;
  try {
    // The launcher injects a non-routable placeholder author. Git honours
    // GIT_AUTHOR_* over user.name/user.email config, so without pinning it would
    // be stamped onto commits despite the clean identity config carries.
    process.env.GIT_AUTHOR_NAME = 'trial-merge';
    process.env.GIT_AUTHOR_EMAIL = 'trial-merge@nano.local';
    delete process.env.GIT_COMMITTER_NAME;
    delete process.env.GIT_COMMITTER_EMAIL;
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/pin', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // The resolved committer is placeholder-free, and gitEnv pins all four vars to it.
    assert.ok(!isPlaceholderEmail(prov.committer.email), 'resolved committer email is routable');
    assert.equal(prov.gitEnv.GIT_AUTHOR_NAME, prov.committer.name);
    assert.equal(prov.gitEnv.GIT_AUTHOR_EMAIL, prov.committer.email);
    assert.equal(prov.gitEnv.GIT_COMMITTER_NAME, prov.committer.name);
    assert.equal(prov.gitEnv.GIT_COMMITTER_EMAIL, prov.committer.email);
    // A commit made with the provisioned gitEnv (as finalizeGit's rebase would)
    // stamps the resolved identity, NOT the placeholder GIT_AUTHOR_* env.
    const env = { ...prov.gitEnv };
    writeFileSync(join(prov.workspaceDir, 'B.txt'), 'y\n');
    spawnSync('git', ['add', '-A'], { cwd: prov.workspaceDir, env, encoding: 'utf8' });
    spawnSync('git', ['commit', '-q', '-m', 'change'], { cwd: prov.workspaceDir, env, encoding: 'utf8' });
    const stamped = spawnSync('git', ['log', '-1', '--format=%ae%n%ce'], { cwd: prov.workspaceDir, env, encoding: 'utf8' }).stdout.trim().split('\n');
    for (const addr of stamped) {
      assert.notEqual(addr, 'trial-merge@nano.local', 'placeholder author/committer email is never stamped');
      assert.ok(!isPlaceholderEmail(addr), `stamped email ${addr} is routable`);
    }
  } finally {
    if (savedName === undefined) delete process.env.GIT_AUTHOR_NAME; else process.env.GIT_AUTHOR_NAME = savedName;
    if (savedEmail === undefined) delete process.env.GIT_AUTHOR_EMAIL; else process.env.GIT_AUTHOR_EMAIL = savedEmail;
    if (savedCName === undefined) delete process.env.GIT_COMMITTER_NAME; else process.env.GIT_COMMITTER_NAME = savedCName;
    if (savedCEmail === undefined) delete process.env.GIT_COMMITTER_EMAIL; else process.env.GIT_COMMITTER_EMAIL = savedCEmail;
    rmSync(root, { recursive: true, force: true });
  }
});

test('provisionRepo points every git editor at a non-interactive no-op so editor-launching commands return at once (issue #283)', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/editor', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    // The provisioned git env (the base the harness inherits) must pin every
    // editor variable to a no-op so a headless agent run can never block on an
    // editor. The no-op is `:`. Git's editor launcher (launch_specified_editor
    // in editor.c) special-cases the exact value `:` — `strcmp(editor, ":")` is
    // 0, so it skips launching any child process or shell and accepts the
    // on-disk (unchanged) buffer. No process is spawned, so unlike a bare
    // `true` it needs NO executable on PATH and NO shell, staying a working
    // no-op on Windows hosts and minimal environments (issue #283, thread
    // r4161790471).
    assert.equal(prov.gitEnv.GIT_EDITOR, ':');
    assert.equal(prov.gitEnv.GIT_SEQUENCE_EDITOR, ':');
    assert.equal(prov.gitEnv.EDITOR, ':');
    assert.equal(prov.gitEnv.VISUAL, ':');

    // Behavioural: `git commit` WITHOUT -m would normally open $GIT_EDITOR and
    // hang forever on a headless run. With the no-op editor it returns at once
    // (git aborts the commit because the message buffer is left empty). Bound
    // the wall time so a regression to a real editor would trip the timeout.
    const env = { ...prov.gitEnv };
    writeFileSync(join(prov.workspaceDir, 'C.txt'), 'z\n');
    spawnSync('git', ['add', '-A'], { cwd: prov.workspaceDir, env, encoding: 'utf8' });
    const started = Date.now();
    const commit = spawnSync('git', ['commit'], { cwd: prov.workspaceDir, env, encoding: 'utf8', timeout: 15_000 });
    const elapsed = Date.now() - started;
    assert.ok(elapsed < 14_000, `commit without -m returned at once (${elapsed}ms), not after the editor timeout`);
    assert.notEqual(commit.status, 0, 'an empty commit message aborts the commit (editor no-op left the buffer empty)');
    assert.match(`${commit.stderr}${commit.stdout}`, /Aborting commit due to empty commit message|empty commit message/i);

    // Behavioural: `git rebase -i` would normally open $GIT_SEQUENCE_EDITOR for
    // the todo list. With the no-op sequence editor it applies the (unchanged)
    // todo and returns at once instead of hanging. Add a second commit so the
    // rebase has a real todo (HEAD~1 → the seed commit).
    writeFileSync(join(prov.workspaceDir, 'D.txt'), 'w\n');
    spawnSync('git', ['add', '-A'], { cwd: prov.workspaceDir, env, encoding: 'utf8' });
    spawnSync('git', ['commit', '-q', '-m', 'second'], { cwd: prov.workspaceDir, env, encoding: 'utf8' });
    const r1 = spawnSync('git', ['rebase', '-i', 'HEAD~1'], { cwd: prov.workspaceDir, env, encoding: 'utf8', timeout: 15_000 });
    const elapsed2 = Date.now() - started;
    assert.ok(elapsed2 < 29_000, `rebase -i returned at once (${elapsed2}ms cumulative), not after the editor timeout`);
    assert.equal(r1.status, 0, `rebase -i over the unchanged todo succeeds (noop): ${r1.stderr || r1.stdout}`);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('the editor no-op value is `:` (git special-cases it to skip launching any editor process; no executable or shell needed) (issue #283)', { skip: !gitOk }, () => {
  // Thread r4161790471: a bare `true` is only a shell builtin/utility, and git
  // does NOT necessarily invoke a single-word editor value through a shell — on
  // Windows hosts and minimal environments without a `true` executable on PATH,
  // git can fail with "cannot run true" instead of running a successful no-op.
  // The fix value `:` works because git's editor launcher (launch_specified_editor
  // in editor.c) special-cases the exact value `:`: `strcmp(editor, ":")` is 0, so
  // it skips launching any child process or shell and accepts the on-disk
  // (unchanged) buffer. No process is spawned, so the no-op needs NO executable
  // and NO shell at all. Pin the value and prove it behaves as a no-op for both
  // editor-launching commands. This test is platform-AGNOSTIC (no win32 skip): it
  // spawns only git, never a POSIX-only harness, so it provides the Windows
  // coverage the runAgentJob printf-harness tests cannot.
  assert.equal(EDITOR_NOOP_VALUE, ':', 'the single source of truth is the git-special-cased `:`, not `true`');
  for (const k of ['GIT_EDITOR', 'GIT_SEQUENCE_EDITOR', 'EDITOR', 'VISUAL']) {
    assert.equal(EDITOR_NOOP_ENV[k], ':', `${k} uses the cross-platform no-op`);
  }

  // Behavioural, on whatever host runs this test (Windows included): with the
  // no-op editors, `git rebase -i` must apply the unchanged todo and `git
  // commit` (no -m) must abort on the empty buffer — both returning at once,
  // never hanging on an editor and never failing "cannot run <editor>".
  const root = mkdtempSync(join(tmpdir(), 'nano-noop-editor-'));
  try {
    const env = { ...process.env, GIT_CONFIG_NOSYSTEM: '1', ...EDITOR_NOOP_ENV };
    const gg = (args) => spawnSync('git', args, { cwd: root, env, encoding: 'utf8', timeout: 15_000 });
    gg(['init', '-q']);
    gg(['config', 'user.name', 't']);
    gg(['config', 'user.email', 't@example.com']);
    writeFileSync(join(root, 'a.txt'), 'a\n');
    gg(['add', '-A']);
    gg(['commit', '-q', '-m', 'seed']);
    writeFileSync(join(root, 'b.txt'), 'b\n');
    gg(['add', '-A']);
    gg(['commit', '-q', '-m', 'second']);

    const rebase = gg(['rebase', '-i', 'HEAD~1']);
    assert.equal(rebase.status, 0, `rebase -i over the unchanged todo succeeds via the \`:\` no-op: ${rebase.stderr || rebase.stdout}`);
    assert.doesNotMatch(`${rebase.stderr}${rebase.stdout}`, /cannot run/i, 'git did not fail to launch the editor');

    writeFileSync(join(root, 'c.txt'), 'c\n');
    gg(['add', '-A']);
    const commit = gg(['commit']); // no -m: opens $GIT_EDITOR, which `:` no-ops
    assert.notEqual(commit.status, 0, 'an empty commit message aborts the commit (editor no-op left the buffer empty)');
    assert.match(`${commit.stderr}${commit.stdout}`, /empty commit message/i);
    assert.doesNotMatch(`${commit.stderr}${commit.stdout}`, /cannot run/i, 'git did not fail to launch the editor');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('runAgentJob (host) harness inherits the provisioning git editor no-ops via the production env composition (issue #283)', { skip: !gitOk || process.platform === 'win32' }, async () => {
  // The finding behind the fix: provisioning pinned GIT_EDITOR et al. in
  // `provisioned.gitEnv`, but the production runAgentJob call never handed
  // that env to the harness — so the agent's own git commands inherited a
  // real editor from process.env and hung. The production runner now passes
  // `gitEnv: provisioned.gitEnv` and runAgentJob layers it UNDER
  // profile/setup env. This test drives runAgentJob with that exact opt and
  // asserts the editor no-ops reach a real harness — and that a setup.env
  // override still wins (operators keep the last word).
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/editor-harness', push: false },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    const profile = { name: 'p', rank: 'senior', command: 'printf "%s|%s|%s|%s" "$GIT_EDITOR" "$GIT_SEQUENCE_EDITOR" "$EDITOR" "$VISUAL"', model: '', capabilities: [] };
    const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
    const result = await runAgentJob(profile, job, {
      sandbox: 'none',
      envelope,
      cwd: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      timeoutMs: 30_000,
    });
    assert.equal(result.ok, true, result.error || result.stderr);
    assert.equal(result.stdout, ':|:|:|:', 'the harness runs with the no-op editors from the provisioning gitEnv');

    // Operator override: setup.env layers AFTER gitBaseEnv in harnessEnv
    // ({ ...process.env, ...gitBaseEnv, ...staticEnv, ... }), so a deliberate
    // per-run editor choice is never clobbered by the provisioning default.
    const overrideEnvelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: 'main', create: 'feat/editor-harness', push: false },
      setup: { commands: [], env: { GIT_EDITOR: 'nano' }, secretRefs: [] },
      task: { allowPr: false },
    };
    const overridden = await runAgentJob(profile, job, {
      sandbox: 'none',
      envelope: overrideEnvelope,
      cwd: prov.workspaceDir,
      gitEnv: prov.gitEnv,
      timeoutMs: 30_000,
    });
    assert.equal(overridden.ok, true, overridden.error || overridden.stderr);
    assert.equal(overridden.stdout, 'nano|:|:|:', 'profileEnv/setup.env still override the provisioning default');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('runAgentJob (host) applies the editor no-ops even for a repo-less job with no gitEnv (issue #283)', { skip: process.platform === 'win32' }, async () => {
  // Follow-up finding: `provisioned` is null for repo-less host jobs (and all
  // container jobs), so passing `gitEnv: provisioned.gitEnv` leaves gitEnv null
  // and — before the fix — the harness inherited a real editor from process.env.
  // An agent that runs its own `git init`/`clone` then `commit`/`rebase -i`
  // would still hang. runAgentJob now applies EDITOR_NOOP_ENV unconditionally at
  // its boundary, so the no-ops reach the harness with NO gitEnv at all. Pin a
  // real editor in the child's inherited env to prove the boundary default wins.
  const profile = { name: 'p', rank: 'senior', command: 'printf "%s|%s|%s|%s" "$GIT_EDITOR" "$GIT_SEQUENCE_EDITOR" "$EDITOR" "$VISUAL"', model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const prevEditor = process.env.GIT_EDITOR;
  process.env.GIT_EDITOR = 'vim';
  try {
    const result = await runAgentJob(profile, job, {
      sandbox: 'none',
      envelope: { schemaVersion: 1, setup: { commands: [], env: {}, secretRefs: [] }, task: {} },
      timeoutMs: 30_000,
    });
    assert.equal(result.ok, true, result.error || result.stderr);
    assert.equal(result.stdout, ':|:|:|:', 'the editor no-ops reach a repo-less harness even with gitEnv null and a real editor inherited from process.env');
  } finally {
    if (prevEditor === undefined) delete process.env.GIT_EDITOR; else process.env.GIT_EDITOR = prevEditor;
  }
});

test('finalizeGit does not push when the harness produced no commits', { skip: !gitOk }, () => {
  const { root, origin } = makeOriginRepo();
  const runDir = mkdtempSync(join(root, 'run-'));
  try {
    const envelope = {
      schemaVersion: 1,
      repository: { provider: 'github', url: origin, submodules: false },
      branch: { base: '', create: 'feat/empty', push: true },
      setup: { commands: [], env: {}, secretRefs: [] },
      task: { allowPr: false },
    };
    const prov = provisionRepo({ envelope, token: null, runDir });
    const out = finalizeGit({ workspaceDir: prov.workspaceDir, gitEnv: prov.gitEnv, startSha: prov.startSha, workingBranch: prov.workingBranch, envelope, token: null });
    assert.equal(out.commits.length, 0);
    assert.equal(out.pushed, false);
    assert.throws(() => g(['--git-dir', origin, 'rev-parse', 'feat/empty'], undefined), 'nothing pushed for an empty branch');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('authUrl embeds a username only when a token is present (https)', () => {
  assert.equal(authUrl('https://github.com/o/r.git', 'github', false), 'https://github.com/o/r.git');
  assert.equal(authUrl('https://github.com/o/r.git', 'github', true), 'https://x-access-token@github.com/o/r.git');
  assert.equal(authUrl('https://gitlab.com/o/r.git', 'gitlab', true), 'https://git@gitlab.com/o/r.git');
  // ssh + author-supplied creds are left untouched.
  assert.equal(authUrl('git@github.com:o/r.git', 'github', true), 'git@github.com:o/r.git');
  assert.equal(authUrl('https://user:pw@github.com/o/r.git', 'github', true), 'https://user:pw@github.com/o/r.git');
});

test('redactToken masks the token and any https userinfo', () => {
  assert.equal(redactToken('cloning https://x-access-token:sekret@github.com/o/r.git', 'sekret'), 'cloning https://github.com/o/r.git');
  assert.equal(redactToken('token is abc123 here', 'abc123'), 'token is *** here');
});

test('reconcileAgentPr reports unsupported provider without shelling out', () => {
  const r = reconcileAgentPr({ workspaceDir: '/tmp', token: null, branch: 'x', provider: 'gitlab' });
  assert.equal(r.openedBy, null);
  assert.equal(r.found, false);
  assert.match(r.error, /unsupported/);
});

// --- Harness env (profile.env + --env) --------------------------------------
test('parseEnvPairs parses NAME=VALUE, keeps = in values, reports bad input', () => {
  const ok = parseEnvPairs(['A=1', 'B=x=y', 'TOKEN_ENABLED=true']);
  assert.deepEqual(ok.env, { A: '1', B: 'x=y', TOKEN_ENABLED: 'true' });
  assert.equal(ok.errors.length, 0);

  const single = parseEnvPairs('ONLY=one'); // c8ctl may hand a scalar for a single flag
  assert.deepEqual(single.env, { ONLY: 'one' });

  const bad = parseEnvPairs(['noequals', '=nokey', '1BAD=x', 'GOOD=y']);
  assert.deepEqual(bad.env, { GOOD: 'y' });
  assert.equal(bad.errors.length, 3);

  // Errors must never echo the value (it may be a secret passed via --env).
  const leak = parseEnvPairs(['BAD NAME=sk-supersecret', 'no-dash=alsosecret']);
  assert.equal(leak.errors.length, 2);
  for (const e of leak.errors) {
    assert.equal(e.includes('supersecret'), false, 'error leaked a secret value');
    assert.equal(e.includes('alsosecret'), false, 'error leaked a secret value');
  }

  assert.deepEqual(parseEnvPairs(undefined).env, {});
});

test('parseJobTypeFlags: validates, dedupes, accepts token delimiters, scalars', () => {
  // Accepts rank:cap tokens, combined caps, and code-first flowId:task tokens.
  const ok = parseJobTypeFlags(['senior:pr-review', 'senior:pr-review+triage', 'convergence-loop:review-round']);
  assert.deepEqual(ok.jobTypes, ['senior:pr-review', 'senior:pr-review+triage', 'convergence-loop:review-round']);
  assert.deepEqual(ok.errors, []);

  // c8ctl may hand a scalar for a single flag occurrence.
  assert.deepEqual(parseJobTypeFlags('senior:pr-review').jobTypes, ['senior:pr-review']);

  // Dedupes repeats (and matrix union in workAgent dedupes again).
  assert.deepEqual(parseJobTypeFlags(['a:b', 'a:b']).jobTypes, ['a:b']);

  // Rejects empties and tokens with illegal characters, keeping the good ones.
  const bad = parseJobTypeFlags(['', '  ', 'has space', 'bad/slash', 'good.token']);
  assert.deepEqual(bad.jobTypes, ['good.token']);
  assert.equal(bad.errors.length, 4);

  // Absent input yields no job types and no errors.
  assert.deepEqual(parseJobTypeFlags(undefined), { jobTypes: [], errors: [] });
});

test('normalizeEnvMap drops invalid names and stringifies values', () => {
  assert.deepEqual(normalizeEnvMap({ OK: 1, FLAG: true, 'bad-name': 'x', GOOD_1: 'v', NIL: null }), { OK: '1', FLAG: 'true', GOOD_1: 'v' });
  assert.deepEqual(normalizeEnvMap(null), {});
});

test('normalizeStoredProfile carries a normalized env map', () => {
  const p = normalizeStoredProfile('coder', { rank: 'senior', command: 'copilot', env: { PERMS: 1, 'bad key': 'x' } });
  assert.deepEqual(p.profile.env, { PERMS: '1' });
  const none = normalizeStoredProfile('coder', { rank: 'senior', command: 'copilot' });
  assert.deepEqual(none.profile.env, {}, 'missing env → empty map');
});

test('normalizeArgList coerces to a clean string[], dropping empties/nullish', () => {
  assert.deepEqual(normalizeArgList('--allow-all'), ['--allow-all'], 'a bare string is one arg');
  assert.deepEqual(normalizeArgList(['--a', '', null, undefined, '--b']), ['--a', '--b']);
  assert.deepEqual(normalizeArgList([1, true]), ['1'], 'numbers coerce; a value-less flag (boolean true) is dropped, not persisted as "true"');
  assert.deepEqual(normalizeArgList(undefined), []);
  assert.deepEqual(normalizeArgList('--foo=a b'), ['--foo=a b'], 'interior whitespace is preserved');
});

test('hasValuelessArg flags a bare --arg (boolean true) so hire/work/add reject it', () => {
  assert.equal(hasValuelessArg(true), true, 'a lone bare --arg is value-less');
  assert.equal(hasValuelessArg(['--allow-all', true]), true, 'any bare --arg among values is value-less');
  assert.equal(hasValuelessArg('--allow-all'), false, 'a single valued --arg is fine');
  assert.equal(hasValuelessArg(['--a', '--b']), false, 'all valued --args are fine');
  assert.equal(hasValuelessArg(undefined), false, 'no --arg flag at all is not value-less');
});

test('shQuote wraps a value as one shell-safe literal, escaping single quotes', () => {
  assert.equal(shQuote('--allow-all'), `'--allow-all'`);
  assert.equal(shQuote('a b'), `'a b'`, 'spaces stay inside one token');
  assert.equal(shQuote(`it's`), `'it'\\''s'`, 'embedded single quote is escaped');
  assert.equal(shQuote(''), `''`, 'empty string → empty literal');
});

test('buildAgentCommandLine appends shell-quoted args, verbatim when none', () => {
  assert.equal(buildAgentCommandLine('copilot', []), 'copilot', 'no args → command verbatim');
  assert.equal(buildAgentCommandLine('copilot', ['--allow-all']), `copilot '--allow-all'`);
  assert.equal(
    buildAgentCommandLine('copilot', ['--model', 'gpt-5', '--dir', 'a b']),
    `copilot '--model' 'gpt-5' '--dir' 'a b'`,
  );
  // A malicious arg can't break out of its literal (no injection).
  assert.equal(buildAgentCommandLine('copilot', ['; rm -rf /']), `copilot '; rm -rf /'`);
});

// #243: agent-CLI version probe for the durable transcript provenance block.
test('extractVersionToken prefers a semver-ish token, else the first non-empty line', () => {
  assert.equal(extractVersionToken('copilot version 1.2.3'), '1.2.3');
  assert.equal(extractVersionToken('v0.10.0-rc.4\n'), 'v0.10.0-rc.4');
  assert.equal(extractVersionToken('  \n  claude-code (build abc)\n'), 'claude-code (build abc)');
  assert.equal(extractVersionToken(''), null);
  assert.equal(extractVersionToken('   \n\n  '), null);
  // Length-capped so a chatty/adversarial harness can't bloat the transcript.
  assert.equal(extractVersionToken('x'.repeat(200)).length, 64);
});

test('probeAgentCliVersion runs `<command> --version` (bounded) and extracts the version', () => {
  const calls = [];
  const run = (cmd, opts) => {
    calls.push({ cmd, opts });
    return { status: 0, stdout: 'copilot 3.4.5\n', stderr: '' };
  };
  const v = probeAgentCliVersion('copilot', { run });
  assert.equal(v, '3.4.5');
  assert.equal(calls[0].cmd, 'copilot --version');
  assert.equal(calls[0].opts.shell, true);
  assert.ok(calls[0].opts.timeout > 0, 'a hard timeout is set so a hung harness cannot block');
  assert.deepEqual(calls[0].opts.stdio, ['ignore', 'pipe', 'pipe'], 'stdin closed so an interactive harness gets EOF');
  assert.ok(Number.isFinite(calls[0].opts.maxBuffer) && calls[0].opts.maxBuffer > 0, 'a finite maxBuffer caps a chatty harness so it cannot exhaust memory');
});

test('probeAgentCliVersion omits an embedded-argument / compound command rather than run it (#257)', () => {
  // `buildAgentCommandLine` preserves an embedded-argument `command` verbatim when
  // structured args are empty, so `${command} --version` would run the script/compound
  // command and misattribute (or side-effect). Any whitespace or shell metacharacter
  // means it is not a bare executable — omit the probe entirely (spawner never called).
  for (const embedded of ['node agent.js', 'copilot; rm -rf /', 'sh -c "evil"', 'a && b', 'foo|bar', 'x$(whoami)']) {
    let called = false;
    assert.equal(
      probeAgentCliVersion(embedded, { run: () => { called = true; return { status: 0, stdout: '9.9.9' }; } }),
      null,
      `embedded/compound command "${embedded}" is not probed`,
    );
    assert.equal(called, false, 'the spawner is never invoked for a non-bare command');
  }
  // A plain absolute path token IS a bare executable — probe it normally.
  assert.equal(
    probeAgentCliVersion('/usr/local/bin/copilot', { run: () => ({ status: 0, stdout: 'copilot 1.2.3' }) }),
    '1.2.3',
    'a bare path executable still probes',
  );
});

test('probeAgentCliVersion skips a RELATIVE path command (cwd-ambiguous) but not bare/absolute (#257)', () => {
  // A relative path resolves against the probe's cwd (the worker's), not the per-job
  // cwd the harness actually runs from, so it could read a different file/version.
  // Omit it. Bare PATH names and absolute paths remain probeable.
  for (const rel of ['./harness', '../bin/tool', 'sub/dir/cmd', '.\\harness']) {
    let called = false;
    assert.equal(
      probeAgentCliVersion(rel, { run: () => { called = true; return { status: 0, stdout: '9.9.9' }; } }),
      null,
      `relative path "${rel}" is not probed`,
    );
    assert.equal(called, false, 'the spawner is never invoked for a relative-path command');
  }
  // A bare PATH-resolved name (cwd-independent) still probes.
  assert.equal(
    probeAgentCliVersion('copilot', { run: () => ({ status: 0, stdout: 'copilot 3.0.0' }) }),
    '3.0.0',
    'a bare PATH name still probes',
  );
  // An absolute path (fully determined) still probes.
  assert.equal(
    probeAgentCliVersion('/opt/bin/harness', { run: () => ({ status: 0, stdout: 'harness 4.5.6' }) }),
    '4.5.6',
    'an absolute path still probes',
  );
});

test('probeAgentCliVersion runs under the caller-supplied env so PATH matches the real harness (#257)', () => {
  const calls = [];
  const run = (cmd, opts) => { calls.push({ cmd, opts }); return { status: 0, stdout: 'copilot 4.5.6' }; };
  const env = { ...process.env, PATH: '/opt/harness/bin', NANO_MARKER: '1' };
  probeAgentCliVersion('copilot', { run, env });
  assert.equal(calls[0].opts.env, env, 'the probe environment is the supplied merged profile env');
  // Default (no env) inherits process.env — spawnSync default, so no `env` key is forced.
  const bare = [];
  probeAgentCliVersion('copilot', { run: (cmd, opts) => { bare.push(opts); return { status: 0, stdout: 'copilot 1.0.0' }; } });
  assert.equal(bare[0].env, undefined, 'without an explicit env the probe inherits process.env');
});

test('probeAgentCliVersion skips a bare name when the supplied env PATH is cwd-ambiguous (#257)', () => {
  // A bare PATH-resolved name is only cwd-independent if PATH is. When the caller-
  // supplied env's PATH carries a RELATIVE or EMPTY entry (cwd-dependent resolution),
  // the probe's cwd (the worker's) may resolve a different binary than the job's, so
  // omit the reading. An absolute command bypasses PATH and is unaffected.
  // Build the multi-entry cases with the platform `delimiter` (the implementation
  // splits PATH on it), so on Windows (`;`) `/usr/bin:.` is not mistaken for a single
  // absolute entry — mirror the real per-platform separator instead of hard-coding `:`.
  for (const badPath of ['.', './node_modules/.bin', `/usr/bin${delimiter}.`, `/usr/bin${delimiter}`, `${delimiter}/usr/bin`, 'rel/dir']) {
    let called = false;
    const env = { ...process.env, PATH: badPath };
    assert.equal(
      probeAgentCliVersion('copilot', { run: () => { called = true; return { status: 0, stdout: '9.9.9' }; }, env }),
      null,
      `bare name with cwd-ambiguous PATH "${badPath}" is not probed`,
    );
    assert.equal(called, false, 'the spawner is never invoked when PATH resolution is cwd-ambiguous');
  }
  // An all-absolute PATH is unambiguous — the bare name still probes.
  assert.equal(
    probeAgentCliVersion('copilot', { run: () => ({ status: 0, stdout: 'copilot 7.0.0' }), env: { PATH: `/usr/local/bin${delimiter}/usr/bin` } }),
    '7.0.0',
    'a bare name with an all-absolute PATH still probes',
  );
  // An ABSOLUTE command bypasses PATH entirely, so a cwd-ambiguous PATH is irrelevant.
  assert.equal(
    probeAgentCliVersion('/opt/bin/harness', { run: () => ({ status: 0, stdout: 'harness 8.0.0' }), env: { PATH: '.' } }),
    '8.0.0',
    'an absolute command probes regardless of PATH',
  );
});

test('probeAgentCliVersion is best-effort: blank command, thrown spawn, or off-switch → null', () => {
  assert.equal(probeAgentCliVersion('', { run: () => { throw new Error('nope'); } }), null);
  assert.equal(probeAgentCliVersion('   ', { run: () => ({ stdout: '1.0.0' }) }), null);
  assert.equal(probeAgentCliVersion('copilot', { run: () => { throw new Error('ENOENT'); } }), null);
  // Reads stderr too (many CLIs print --version to stderr) — but only on a clean exit.
  assert.equal(probeAgentCliVersion('copilot', { run: () => ({ status: 0, stdout: '', stderr: 'tool 2.0.1' }) }), '2.0.1');
  const prev = process.env.NANO_AGENT_CLI_PROBE;
  process.env.NANO_AGENT_CLI_PROBE = 'off';
  try {
    assert.equal(probeAgentCliVersion('copilot', { run: () => ({ stdout: '1.0.0' }) }), null, 'off-switch disables the probe');
  } finally {
    if (prev === undefined) delete process.env.NANO_AGENT_CLI_PROBE;
    else process.env.NANO_AGENT_CLI_PROBE = prev;
  }
});

test('probeAgentCliVersion rejects a returned failure result rather than persisting its diagnostics (#257)', () => {
  // spawnSync does not throw on a missing command / shell failure — it RETURNS a result
  // with a non-zero status and the error banner on stderr. That banner must not become
  // a bogus agentCliVersion.
  assert.equal(
    probeAgentCliVersion('copilot', { run: () => ({ status: 127, stdout: '', stderr: '/bin/sh: copilot: not found' }) }),
    null,
    'a non-zero exit is not trusted, even with version-ish-looking stderr',
  );
  // A timeout surfaces as `error` (ETIMEDOUT) and/or a null status (killed by signal),
  // with only a partial capture — reject it, do not record the partial output.
  assert.equal(
    probeAgentCliVersion('copilot', { run: () => ({ error: new Error('ETIMEDOUT'), status: null, stdout: 'copilot 9.9.9' }) }),
    null,
    'a timed-out probe (error set) is rejected',
  );
  assert.equal(
    probeAgentCliVersion('copilot', { run: () => ({ status: null, signal: 'SIGKILL', stdout: 'copilot 9.9.9' }) }),
    null,
    'a signal-killed probe (null status) is rejected',
  );
});

test('normalizeStoredProfile normalizes the args list', () => {
  const p = normalizeStoredProfile('coder', { rank: 'senior', command: 'copilot', args: ['--allow-all', '', null] });
  assert.deepEqual(p.profile.args, ['--allow-all']);
  const none = normalizeStoredProfile('coder', { rank: 'senior', command: 'copilot' });
  assert.deepEqual(none.profile.args, [], 'missing args → empty list');
});

test('runAgentJob (host) passes structured --arg switches to the harness', { skip: process.platform === 'win32' }, async () => {
  // The harness echoes its own argv (after the shell/-c script name), proving the
  // profile args are appended as distinct, shell-quoted tokens.
  const profile = { name: 'p', rank: 'senior', command: 'printf "%s|" "$@"', args: ['--allow-all', 'a b'], model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    timeoutMs: 30_000,
  });
  assert.equal(result.ok, true, result.error || result.stderr);
  // `sh -c 'printf "%s|" "$@"' <script0> --allow-all 'a b'` → "$@" is the args.
  assert.equal(result.stdout, '--allow-all|a b|');
});

test('runAgentJob (host) work-time opts.args override the profile args', { skip: process.platform === 'win32' }, async () => {
  const profile = { name: 'p', rank: 'senior', command: 'printf "%s|" "$@"', args: ['--from-profile'], model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    args: ['--from-profile', '--extra'],
    timeoutMs: 30_000,
  });
  assert.equal(result.ok, true, result.error || result.stderr);
  assert.equal(result.stdout, '--from-profile|--extra|');
});

test('runAgentJob (host) rejects --arg on a Windows host (POSIX quoting unsafe under cmd.exe)', async () => {
  const orig = process.platform;
  Object.defineProperty(process, 'platform', { value: 'win32', configurable: true });
  try {
    const profile = { name: 'p', rank: 'senior', command: 'copilot', args: ['--allow-all'], model: '', capabilities: [] };
    const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
    const result = await runAgentJob(profile, job, {
      sandbox: 'none',
      envelope: normalizeTaskEnvelope({}, {}),
      timeoutMs: 30_000,
    });
    assert.equal(result.ok, false);
    assert.match(result.error, /not supported for host execution on Windows/);
  } finally {
    Object.defineProperty(process, 'platform', { value: orig, configurable: true });
  }
});

test('runAgentJob (host) still runs on a Windows host when there are no --arg switches', async () => {
  // With no args, commandLine === command, so the Windows guard must NOT trip.
  // (We assert the guard is bypassed via buildAgentCommandLine equality rather
  // than spawning, because a stubbed win32 platform would make node spawn the
  // absent cmd.exe here.)
  assert.equal(buildAgentCommandLine('printf ok', []), 'printf ok');
});

test('runAgentJob (host) injects profileEnv + setup.env into the harness', async () => {
  // The host command runs via shell, so it can echo the injected vars. setup.env
  // (per-job) must win over profileEnv (profile default) for the same key.
  const profile = { name: 'p', rank: 'senior', command: 'printf "%s|%s" "$PERMX" "$TUNE"', model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const envelope = normalizeTaskEnvelope({}, {});
  envelope.setup.env = { PERMX: 'job-wins', TUNE: 'from-setup' };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope,
    profileEnv: { PERMX: 'profile-loses', OTHER: 'ignored' },
    timeoutMs: 30_000,
  });
  assert.equal(result.ok, true, result.error || result.stderr);
  assert.equal(result.stdout, 'job-wins|from-setup');
});

test('runAgentJob (host) reserved AGENT_* cannot be shadowed by profileEnv', async () => {
  const profile = { name: 'shadowy', rank: 'senior', command: 'printf %s "$AGENT_PROFILE"', model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    profileEnv: { AGENT_PROFILE: 'spoofed' },
    timeoutMs: 30_000,
  });
  assert.equal(result.stdout, 'shadowy', 'reserved AGENT_* wins over user env');
});

test('runAgentJob (host) exports AGENT_RESULT_FILE for the agent to write', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'res-'));
  try {
    const resultFile = join(dir, 'result.json');
    // The agent writes its structured result to the handed path.
    const profile = { name: 'p', rank: 'senior', command: 'printf %s \'{"status":"converged","summary":"ok"}\' > "$AGENT_RESULT_FILE"', model: '', capabilities: [] };
    const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
    const result = await runAgentJob(profile, job, {
      sandbox: 'none',
      envelope: normalizeTaskEnvelope({}, {}),
      timeoutMs: 30_000,
      resultFile,
    });
    assert.equal(result.ok, true, result.error || result.stderr);
    assert.deepEqual(readAgentResultFile(resultFile), { status: 'converged', summary: 'ok' });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('reapAgentRunDirs age-gates and skips in-flight dirs', () => {
  const home = mkdtempSync(join(tmpdir(), 'nano-home-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  try {
    const runs = join(home, 'agent-runs');
    mkdirSync(runs, { recursive: true });
    const oldDir = join(runs, 'run-old');
    const freshDir = join(runs, 'run-fresh');
    const liveDir = join(runs, 'run-live');
    for (const d of [oldDir, freshDir, liveDir]) mkdirSync(d, { recursive: true });
    const old = Date.now() / 1000 - 7200; // 2h ago
    utimesSync(oldDir, old, old);
    utimesSync(liveDir, old, old);

    const r = reapAgentRunDirs({ maxAgeMs: 60 * 60_000, liveRunDirs: new Set([liveDir]) });
    assert.equal(r.reaped, 1, 'only the aged, non-live dir is reaped');
    assert.equal(existsSync(oldDir), false);
    assert.equal(existsSync(freshDir), true, 'fresh dir under the age gate is kept');
    assert.equal(existsSync(liveDir), true, 'in-flight dir is never reaped');
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(home, { recursive: true, force: true });
  }
});

test('reclaimOrphanNamespaces retains a dead-owner namespace whose mtime was just refreshed (issue #231, thread 9056)', () => {
  // A worker that preserves a recovery workspace (failed push) refreshes NOT ONLY
  // the child run dir but also the ENCLOSING worker namespace dir's mtime, because
  // the cross-process reclaimer age-gates on the NAMESPACE dir's mtime. Without the
  // namespace touch, once this worker exits (owner proven dead) a sibling reclaimer
  // would see the already-aged namespace as old and delete it WHOLE — taking the
  // just-preserved recovery workspace with it. This proves the namespace-mtime
  // refresh grants a full reclaim-window reprieve even for a dead owner.
  const root = mkdtempSync(join(tmpdir(), 'nano-runs-'));
  try {
    const minAgeMs = 60 * 60_000; // 1h reclaim grace
    // A DEAD owner (an implausibly-high, non-alive pid ⇒ liveness 'dead') with an
    // OLD namespace mtime is normally reclaimed.
    const aged = allocateWorkerNamespace({ incarnation: 'dead-aged', pid: 0x7fffffff, root });
    const old = Date.now() / 1000 - 7200; // 2h ago (older than the grace)
    utimesSync(aged.nsDir, old, old);
    const before = reclaimOrphanNamespaces({ root, now: Date.now(), minAgeMs });
    assert.equal(existsSync(aged.nsDir), false, 'baseline: an aged dead-owner namespace IS reclaimed');
    assert.ok(before.reclaimed.some((r) => r.name.includes('dead-aged')), 'reclaimed list names it');

    // Same dead owner, but the preserve-branch just REFRESHED the namespace mtime.
    const kept = allocateWorkerNamespace({ incarnation: 'dead-refreshed', pid: 0x7fffffff, root });
    utimesSync(kept.nsDir, old, old);           // start aged…
    const now = new Date();
    utimesSync(kept.nsDir, now, now);           // …then the fix's touch bumps it to NOW
    const after = reclaimOrphanNamespaces({ root, now: Date.now(), minAgeMs });
    assert.equal(existsSync(kept.nsDir), true, 'a freshly-touched namespace survives despite a dead owner');
    assert.ok(
      after.retained.some((r) => r.name.includes('dead-refreshed') && /younger than min reclaim age/.test(r.reason)),
      'retained BECAUSE it is younger than the reclaim age, not for any other reason',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('reapAgentRunDirs reaps run-* and res-* dirs, never unrelated operator files', () => {
  const home = mkdtempSync(join(tmpdir(), 'nano-home-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  try {
    const runs = join(home, 'agent-runs');
    mkdirSync(runs, { recursive: true });
    const runDir = join(runs, 'run-old');
    const resDir = join(runs, 'res-old'); // structured-result temp dir
    const foreignDir = join(runs, 'operator-notes');
    for (const d of [runDir, resDir, foreignDir]) mkdirSync(d, { recursive: true });
    const foreignFile = join(runs, 'README.txt');
    writeFileSync(foreignFile, 'do not delete');
    const old = Date.now() / 1000 - 7200; // 2h ago
    for (const p of [runDir, resDir, foreignDir, foreignFile]) utimesSync(p, old, old);

    const r = reapAgentRunDirs({ maxAgeMs: 60 * 60_000 });
    assert.equal(r.reaped, 2, 'both the run-* and res-* dirs are reaped');
    assert.equal(existsSync(runDir), false);
    assert.equal(existsSync(resDir), false, 'leftover result dir is reaped');
    assert.equal(existsSync(foreignDir), true, 'unrelated dir is never reaped');
    assert.equal(existsSync(foreignFile), true, 'unrelated file is never reaped');
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(home, { recursive: true, force: true });
  }
});

// issue #129 (hardening 1): a repo-less host job defaults its cwd to a fresh,
// empty `run-*` dir under the runs root (never the worker's launch dir), tracked
// live so the run-dir reaper skips it in-flight and reaps it once the job's
// `finally` un-tracks it — the same lifecycle a provisioned clone uses. This
// exercises those building blocks against the real `agentRunsRoot()` reaper.
test('repo-less temp cwd: a fresh run-* dir under the runs root, distinct from cwd, reaped after the job', () => {
  const home = mkdtempSync(join(tmpdir(), 'nano-home-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  try {
    const liveRunDirs = new Set();

    // What the handler's repo-less branch does: mkdtemp a run-* under the runs
    // root and track it live as the agent cwd.
    mkdirSync(agentRunsRoot(), { recursive: true });
    const cwd = mkdtempSync(join(agentRunsRoot(), 'run-'));
    liveRunDirs.add(cwd);

    assert.equal(existsSync(cwd), true, 'the temp cwd exists');
    assert.notEqual(cwd, process.cwd(), 'the temp cwd is NOT the worker launch dir');
    assert.equal(cwd.startsWith(agentRunsRoot()), true, 'the temp cwd lives under the runs root');
    assert.deepEqual(readdirSync(cwd), [], 'the temp cwd is empty (no provisioned repo)');

    // While the job is in-flight (tracked live) an aged reaper sweep must skip it.
    const old = Date.now() / 1000 - 7200; // 2h ago
    utimesSync(cwd, old, old);
    const during = reapAgentRunDirs({ maxAgeMs: 60 * 60_000, liveRunDirs });
    assert.equal(during.reaped, 0, 'in-flight temp cwd is never reaped');
    assert.equal(existsSync(cwd), true);

    // The job's `finally` reaps the dir directly and un-tracks it (keepRuns=false).
    rmSync(cwd, { recursive: true, force: true });
    liveRunDirs.delete(cwd);
    assert.equal(existsSync(cwd), false, 'temp cwd is reaped after the job');
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(home, { recursive: true, force: true });
  }
});

// issue #129 (hardening 1): even after a crash that leaves the temp cwd behind
// (never un-tracked), the age-gated reaper eventually reclaims it as a `run-*`
// dir, so a repo-less default can't leak workspace dirs.
test('repo-less temp cwd: a leftover run-* dir is reclaimed by the age-gated reaper', () => {
  const home = mkdtempSync(join(tmpdir(), 'nano-home-'));
  const prev = process.env.C8CTL_NANO_HOME;
  process.env.C8CTL_NANO_HOME = home;
  try {
    mkdirSync(agentRunsRoot(), { recursive: true });
    const leftover = mkdtempSync(join(agentRunsRoot(), 'run-'));
    const old = Date.now() / 1000 - 7200; // 2h ago
    utimesSync(leftover, old, old);
    const r = reapAgentRunDirs({ maxAgeMs: 60 * 60_000 });
    assert.equal(r.reaped, 1, 'the aged, un-tracked temp cwd is reclaimed');
    assert.equal(existsSync(leftover), false);
  } finally {
    if (prev === undefined) delete process.env.C8CTL_NANO_HOME; else process.env.C8CTL_NANO_HOME = prev;
    rmSync(home, { recursive: true, force: true });
  }
});

test('normalizeStoredProfile validates sandbox + image', () => {
  const none = normalizeStoredProfile('p', { rank: 'senior', command: 'copilot' });
  assert.equal(none.profile.sandbox, 'none');
  assert.equal(none.profile.image, '');

  const bad = normalizeStoredProfile('p', { rank: 'senior', command: 'copilot', sandbox: 'vm' });
  assert.match(bad.error, /invalid sandbox/);

  const noImage = normalizeStoredProfile('p', { rank: 'senior', command: 'copilot', sandbox: 'docker' });
  assert.match(noImage.error, /no image/);

  const good = normalizeStoredProfile('p', { rank: 'senior', command: 'copilot', sandbox: 'docker', image: 'busybox' });
  assert.equal(good.profile.sandbox, 'docker');
  assert.equal(good.profile.image, 'busybox');
});

test('normalizeTaskEnvelope forces schemaVersion to v1 regardless of input', () => {
  const env = normalizeTaskEnvelope({ 'io.nanobpm.agentTask.schemaVersion': '9' }, {});
  assert.equal(env.schemaVersion, 1);
});

test('SANDBOXES exposes the expected set', () => {
  assert.deepEqual(SANDBOXES, ['none', 'docker', 'podman']);
});

test('diskBudgetOk fails open when the engine root cannot be resolved', () => {
  // A bogus engine binary makes dockerRootDir() return null → must NOT shed
  // (and must never statfs an unrelated path like the OS temp dir).
  const r = diskBudgetOk('definitely-not-a-real-engine-xyz', 1_073_741_824);
  assert.equal(r.ok, true);
  assert.equal(r.free, null);
});

// --- Docker-gated integration tests -----------------------------------------
// Opt-in: these pull a real image (busybox) and run a container, so they need
// BOTH a working Docker daemon AND an explicit opt-in. Gating on the env flag
// keeps them out of CI (release.yml's `test` job), where anonymous Docker Hub
// pulls rate-limit and flake. Run locally with:
//   C8CTL_NANO_DOCKER_TESTS=1 npm test
const dockerOptIn = process.env.C8CTL_NANO_DOCKER_TESTS === '1';
const dockerOk = dockerOptIn && (() => {
  try {
    return spawnSync('docker', ['version', '--format', '{{.Server.Version}}'], { timeout: 10_000 }).status === 0;
  } catch { return false; }
})();

test('reapAgentContainers is label-scoped and safe with no containers', { skip: !dockerOk }, () => {
  const r = reapAgentContainers('docker', { maxAgeMs: 0, liveRunIds: new Set() });
  assert.ok(typeof r.reaped === 'number');
});

test('runAgentJob (docker): pipes envelope, captures output, reaps container', { skip: !dockerOk }, async () => {
  assert.equal(containerEngineAvailable('docker'), true);
  const runId = `test-${Date.now()}`;
  const profile = { name: 'tester', rank: 'senior', command: 'cat', model: '', capabilities: [] };
  const job = { jobKey: 'jk-1', type: 'senior', variables: { prompt: 'hi' }, customHeaders: {} };
  const envelope = normalizeTaskEnvelope({}, { prompt: 'hi' });
  const result = await runAgentJob(profile, job, {
    timeoutMs: 30_000,
    envelope,
    sandbox: 'docker',
    image: 'busybox',
    runId,
    secretEnv: {},
    passThroughSecretNames: [],
  });
  assert.equal(result.ok, true, result.error || result.stderr);
  const payload = JSON.parse(result.stdout);
  assert.equal(payload.prompt, 'hi');
  assert.equal(payload.jobKey, 'jk-1');
  // --rm removes the container on exit; the reaper is a backstop and must not error.
  const reap = reapAgentContainers('docker', { maxAgeMs: 0, liveRunIds: new Set() });
  assert.ok(typeof reap.reaped === 'number');
});

// The idle-timeout is the liveness gate the runtime's lock lifecycle relies on: a
// harness that goes silent (no stdout/stderr) for longer than the window is killed
// as wedged, which resolves runAgentJob so the runner can fail+reclaim the job.
test('runAgentJob (host) idle-timeout kills a silent harness', { skip: process.platform === 'win32' }, async () => {
  const profile = { name: 'p', rank: 'senior', command: 'sleep 5', args: [], model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const t0 = Date.now();
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    idleTimeoutMs: 200,
  });
  assert.equal(result.ok, false);
  assert.equal(result.idle, true, 'silent harness is flagged idle');
  assert.equal(result.timedOut, true);
  assert.ok(Date.now() - t0 < 4_000, 'killed on idle, well before the 5s sleep completes');
});

test('runAgentJob (host) idle-timeout does NOT kill a harness that keeps producing output', { skip: process.platform === 'win32' }, async () => {
  // Emits a byte every ~100ms for ~500ms — each gap is under the 400ms idle
  // window, so the run must complete normally rather than be idle-killed.
  const profile = { name: 'p', rank: 'senior', command: 'i=0; while [ $i -lt 5 ]; do printf x; sleep 0.1; i=$((i+1)); done', args: [], model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    idleTimeoutMs: 400,
  });
  assert.equal(result.ok, true, result.error || result.stderr);
  assert.notEqual(result.idle, true);
  assert.equal(result.stdout, 'xxxxx');
});

// ---- #130: progress-aware idle liveness -----------------------------------
// The idle-liveness kill no longer treats terminal silence as "wedged": before
// killing it probes the spawned process subtree, and if a descendant is doing
// work (aggregate CPU advancing) the agent is treated as live and the kill is
// deferred. Only a genuinely quiescent tree ages out. This lets an agent keep
// the cheapest pattern — a fully silent `-q` build — without being mistaken for
// a hang.

test('sampleSubtreeCpu reports descendants + advancing CPU for a working subtree', { skip: process.platform === 'win32' }, async () => {
  // A shell that backgrounds a CPU spinner (a descendant burning CPU) then waits.
  const child = spawn('sh', ['-c', 'sh -c "while :; do :; done" & W=$!; sleep 3; kill $W 2>/dev/null'], { detached: true, stdio: 'ignore' });
  try {
    await new Promise((r) => setTimeout(r, 200));
    const a = sampleSubtreeCpu(child.pid);
    assert.ok(a, 'a live subtree is sampleable');
    assert.ok(a.descendants >= 1, `the backgrounded spinner is a descendant (got ${a?.descendants})`);
    // On the whole-second `ps` fallback (non-Linux), aggregate CPU only advances
    // in 1s steps, so a 300ms gap commonly reads flat even while the spinner is
    // running. Use a gap wider than that resolution off Linux and poll a couple
    // of windows (bounded well under the spinner's 3s lifetime) until CPU moves,
    // rather than asserting on a single short-gap sample.
    const gapMs = process.platform === 'linux' ? 300 : 1100;
    let b = sampleSubtreeCpu(child.pid);
    for (let waited = 0; waited < 2200 && !(b.cpu > a.cpu); waited += gapMs) {
      await new Promise((r) => setTimeout(r, gapMs));
      b = sampleSubtreeCpu(child.pid);
    }
    assert.ok(b.cpu > a.cpu, `aggregate subtree CPU advances while the spinner runs (${a.cpu} → ${b.cpu})`);
  } finally {
    try { process.kill(-child.pid, 'SIGKILL'); } catch { /* best effort */ }
  }
});

test('sampleSubtreeCpu: no descendants for a childless process; null for a bogus pid', { skip: process.platform === 'win32' }, async () => {
  const child = spawn('sleep', ['3'], { stdio: 'ignore' });
  try {
    await new Promise((r) => setTimeout(r, 100));
    const s = sampleSubtreeCpu(child.pid);
    assert.ok(s, 'a live leaf process is sampleable');
    assert.equal(s.descendants, 0, 'a `sleep` with no children has zero descendants');
  } finally {
    try { child.kill('SIGKILL'); } catch { /* best effort */ }
  }
  assert.equal(sampleSubtreeCpu(2 ** 31), null, 'a non-existent pid yields null');
  assert.equal(sampleSubtreeCpu(-1), null, 'an invalid pid yields null');
  assert.equal(sampleSubtreeCpu('x'), null, 'a non-numeric pid yields null');
});

test('parsePsTime parses ps CPU time fields into seconds', () => {
  assert.equal(parsePsTime('0:00'), 0);
  assert.equal(parsePsTime('0:05'), 5);
  assert.equal(parsePsTime('1:02'), 62);
  assert.equal(parsePsTime('1:00:00'), 3600);
  assert.equal(parsePsTime('2-03:00:00'), 2 * 86_400 + 3 * 3600);
  assert.equal(parsePsTime('bogus'), 0);
  // Unparsable time portion after a valid day count must yield 0 (contract:
  // an unrecognised token never poisons the aggregate), not days * 86400.
  assert.equal(parsePsTime('2-bogus'), 0);
  // Fractional ps time is floored to whole seconds per the documented contract.
  assert.equal(parsePsTime('0:01.99'), 1);
  assert.equal(parsePsTime('1:02.5'), 62);
});

// The monitor is the heart of the heuristic; drive it deterministically with an
// injected CPU sampler and fake wall-clock so the branch behaviour is exact.
test('createIdleLivenessMonitor defers while subtree CPU advances, kills when it stalls', async () => {
  let cpu = 0;
  let killed = 0;
  // Advance CPU steadily so every probe sees forward progress.
  const ticker = setInterval(() => { cpu += 3; }, 10);
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 30,
    recoveryWindowMs: 30,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 1, cpu }),
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 160)); // several probe windows of progress
  assert.equal(killed, 0, 'a subtree that keeps advancing CPU is never killed');
  clearInterval(ticker); // CPU now stalls (stays flat)
  await new Promise((r) => setTimeout(r, 120)); // a couple of flat-CPU windows
  mon.stop();
  assert.equal(killed, 1, 'a stalled (flat-CPU) subtree ages out and is killed exactly once');
});

test('createIdleLivenessMonitor with a coarse (ps) sampler needs cumulative flat time >= resolution before killing', async () => {
  // A whole-second-granularity sampler (`resolutionMs: 1000`) whose CPU reads
  // flat across sub-second probe windows must NOT be treated as a stall until
  // the cumulative flat time reaches the resolution: a low-churn subtree that
  // is still progressing may not cross the next whole-second tick within one
  // short window. With a 30ms window, ~1000ms of flat CPU is required before
  // the idle-kill fires.
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 30,
    recoveryWindowMs: 30,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 1, cpu: 7, resolutionMs: 1000 }), // flat but coarse
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 300)); // ~10 flat windows, well under 1000ms
  assert.equal(killed, 0, 'a coarse sampler reading flat under its resolution window is not a stall');
  await new Promise((r) => setTimeout(r, 900)); // cumulative flat time now exceeds 1000ms
  mon.stop();
  assert.equal(killed, 1, 'once cumulative flat time reaches the sampler resolution the subtree ages out');
});

test('createIdleLivenessMonitor with a coarse (ps) sampler still defers while CPU advances', async () => {
  // Progress under a coarse sampler (whole-second ticks) must reset the flat
  // accumulator so a subtree that keeps crossing ticks is never killed.
  let cpu = 0;
  let killed = 0;
  const ticker = setInterval(() => { cpu += 1; }, 20); // crosses a "tick" every window
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 30,
    recoveryWindowMs: 30,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 1, cpu, resolutionMs: 1000 }),
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 1500)); // well past the resolution, but CPU keeps moving
  clearInterval(ticker);
  mon.stop();
  assert.equal(killed, 0, 'advancing CPU keeps resetting the flat accumulator so no kill fires');
});

test('createIdleLivenessMonitor treats a CPU regression as progress (busy descendant exited), not a stall', async () => {
  let killed = 0;
  // Probe #1 baselines at cpu=100. Probe #2 regresses to 40 (a busy descendant
  // exited so its ticks no longer count) — this is activity, not a hang, so the
  // monitor must re-baseline and defer rather than kill. Probes then hold flat
  // at 40, which IS a true stall and must kill exactly once.
  const samples = [100, 40, 40, 40, 40];
  let i = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 20,
    recoveryWindowMs: 20,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 1, cpu: samples[Math.min(i++, samples.length - 1)] }),
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 50)); // baseline (20ms) + the regression probe (40ms); mid-window, before the 60ms kill probe (nano-bpm #2527)
  assert.equal(killed, 0, 'a CPU regression (descendant exit) is not treated as a stall');
  await new Promise((r) => setTimeout(r, 80)); // now CPU holds flat → true stall
  mon.stop();
  assert.equal(killed, 1, 'once CPU truly stalls (flat across a window) the subtree ages out');
});

test('createIdleLivenessMonitor kills immediately when there is no live descendant', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 15,
    recoveryWindowMs: 100,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 40));
  mon.stop();
  assert.equal(killed, 1, 'a childless silent agent still ages out on silence (legacy behaviour)');
});

test('createIdleLivenessMonitor kills on silence when the subtree is unsampleable (fallback)', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 15,
    recoveryWindowMs: 100,
    isSettled: () => false,
    sampleCpu: () => null, // sampling unsupported/failed → degrade to silence-kill
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 40));
  mon.stop();
  assert.equal(killed, 1, 'no usable sample → the legacy silence-only liveness applies');
});

test('createIdleLivenessMonitor arm() resets the silence window on output', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 30,
    recoveryWindowMs: 30,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  // Re-arm before the window elapses (simulating a steady drip of output).
  for (let i = 0; i < 4; i += 1) { await new Promise((r) => setTimeout(r, 15)); mon.arm(); }
  assert.equal(killed, 0, 'continuous output keeps re-arming so the idle-kill never fires');
  mon.stop();
});

test('createIdleLivenessMonitor is inert when idleTimeoutMs is not positive', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 0,
    recoveryWindowMs: 0,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    onIdleKill: () => { killed += 1; },
  });
  assert.equal(mon.enabled, false);
  mon.arm();
  await new Promise((r) => setTimeout(r, 30));
  mon.stop();
  assert.equal(killed, 0, 'idle-timeout disabled (0) → no idle-kill, unbounded silence allowed');
});

// #313: an in-flight tool call (ACP) holds off the idle-kill while it runs.
test('createIdleLivenessMonitor defers while an activity hold (in-flight tool call) is set, kills once it clears', async () => {
  let killed = 0;
  let held = true;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 30,
    recoveryWindowMs: 30,
    isSettled: () => false,
    // Even with a completely quiescent tree (no descendants — the extreme
    // case), the hold must defer the kill.
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    isActivityHold: () => held,
    // This test is about the hold, not its cap (covered by the cap tests
    // below). The default cap is 4 idle windows (120ms here), which would end
    // the hold inside the 155ms wait and race the assertion (nano-bpm #2527).
    maxActivityHoldMs: 60_000,
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 155)); // several windows, all held (off the 30ms probe grid)
  assert.equal(killed, 0, 'an in-flight tool call defers the idle-kill');
  held = false; // the tool call completed
  await new Promise((r) => setTimeout(r, 80));
  mon.stop();
  assert.equal(killed, 1, 'once the tool call completes the quiescent agent ages out');
});

// #313: a workspace-cwd sampler that keeps advancing CPU (an out-of-tree
// sccache daemon compiling the worktree) defers the idle-kill even when the
// agent's own subtree is childless/silent.
test('createIdleLivenessMonitor defers while an extra (workspace) sampler shows advancing CPU', async () => {
  let killed = 0;
  let wsCpu = 0;
  const ticker = setInterval(() => { wsCpu += 5; }, 10);
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 30,
    recoveryWindowMs: 30,
    isSettled: () => false,
    // The agent's own tree has NO live descendants — only the out-of-tree
    // workspace daemon is active.
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    extraSamplers: [() => ({ processes: 1, cpu: wsCpu })],
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 160)); // several probe windows of workspace progress
  assert.equal(killed, 0, 'workspace CPU activity outside the agent tree defers the idle-kill');
  clearInterval(ticker); // the daemon goes quiet
  await new Promise((r) => setTimeout(r, 80));
  mon.stop();
  assert.equal(killed, 1, 'once the workspace goes quiet too, the childless silent agent ages out');
});

// #313: a flat (non-advancing) workspace sample never defers on its own.
test('createIdleLivenessMonitor does not defer on a flat extra-sampler reading', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 25,
    recoveryWindowMs: 25,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    extraSamplers: [() => ({ processes: 1, cpu: 42 })], // present but never advancing
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 90));
  mon.stop();
  assert.equal(killed, 1, 'a workspace process burning NO CPU is not activity');
});

// #313: a throwing extra sampler degrades gracefully (treated as no reading).
test('createIdleLivenessMonitor ignores a throwing extra sampler', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 25,
    recoveryWindowMs: 25,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    extraSamplers: [() => { throw new Error('lsof exploded'); }],
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 80));
  mon.stop();
  assert.equal(killed, 1, 'a failing workspace sampler degrades to subtree-only liveness');
});

// #313: the monitor logs WHY it considered the agent active/idle.
test('createIdleLivenessMonitor logs the reason for each defer/kill decision', async () => {
  const lines = [];
  const logger = { info: (m) => lines.push(m) };
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    idleTimeoutMs: 20,
    recoveryWindowMs: 20,
    isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    logger,
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 60));
  mon.stop();
  assert.equal(killed, 1);
  assert.ok(lines.some((l) => /idle-watchdog/.test(l) && /idle-killing/.test(l)), `expected a why-idle log line, got: ${JSON.stringify(lines)}`);
});

// #313: the workspace sampler itself — injected /proc view.
test('sampleWorkspaceCpuProc filters by cwd prefix and sums utime+stime', { skip: process.platform !== 'linux' }, () => {
  const root = process.cwd();
  // A live NON-worker pid: the sampler excludes process.pid by design.
  const me = process.ppid;
  // The parent process has cwd == root and a real /proc stat. A pid with a cwd
  // OUTSIDE the root must be excluded; an unreadable cwd must be skipped.
  const s = sampleWorkspaceCpuProc(root, {
    listPids: () => [String(me), '999999'],
    readCwd: (pid) => (Number(pid) === me ? root : null),
  });
  assert.ok(s, 'sampleable on Linux');
  assert.equal(s.processes, 1, 'only the in-workspace pid counts');
  assert.ok(s.cpu >= 0);
  const outside = sampleWorkspaceCpuProc(root, {
    listPids: () => [String(me)],
    readCwd: () => '/definitely/not/the/workspace',
  });
  assert.equal(outside.processes, 0, 'a process cwd-ed outside the workspace is not counted');
  assert.equal(outside.cpu, 0);
  // A cwd UNDER the root (a nested worktree dir) counts too.
  const nested = sampleWorkspaceCpuProc(root, {
    listPids: () => [String(me)],
    readCwd: () => join(root, 'target', 'debug'),
  });
  assert.equal(nested.processes, 1, 'a process cwd-ed in a subdirectory of the workspace counts');
});

test('sampleWorkspaceCpu returns null on unsupported platforms and a shaped sample on linux/darwin', () => {
  const s = sampleWorkspaceCpu(process.cwd());
  if (process.platform === 'linux' || process.platform === 'darwin') {
    assert.ok(s === null || (typeof s.processes === 'number' && typeof s.cpu === 'number'));
  } else {
    assert.equal(s, null, 'unsupported platform → null (degrade, never mis-kill)');
  }
  assert.equal(sampleWorkspaceCpu(''), null, 'no workspace → null');
  assert.equal(sampleWorkspaceCpu(null), null, 'no workspace → null');
});

// #313 end-to-end (host, pipe protocol): a silent harness whose ONLY activity
// is a process cwd-ed inside its workspace but OUTSIDE its own process tree
// (the sccache shape) must not be idle-killed.
test('runAgentJob (host) idle-timeout does NOT kill when a workspace-cwd process outside the tree burns CPU', { skip: process.platform !== 'linux' }, async () => {
  const ws = mkdtempSync(join(tmpdir(), 'ws-live-'));
  try {
    // The "sccache daemon": a busy process whose cwd is the workspace but which
    // is NOT a descendant of the harness (it is a child of THIS test process,
    // re-parented sideways — exactly how a launchd/init-parented daemon looks).
    const daemon = spawn('sh', ['-c', `cd "${ws}" && while :; do :; done`], { stdio: 'ignore' });
    try {
      await new Promise((r) => setTimeout(r, 100));
      // The harness itself is silent and its own tree is CPU-idle (a bare
      // sleep): only the workspace sampler sees activity.
      const profile = { name: 'p', rank: 'senior', command: 'sleep 1.2', args: [], model: '', capabilities: [] };
      const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
      const result = await runAgentJob(profile, job, {
        sandbox: 'none',
        envelope: normalizeTaskEnvelope({}, {}),
        idleTimeoutMs: 250,
        recoveryWindowMs: 250,
        cwd: ws,
      });
      assert.notEqual(result.idle, true, 'workspace CPU outside the agent tree holds off the idle-kill');
      assert.equal(result.ok, true, result.error || result.stderr);
    } finally {
      try { daemon.kill('SIGKILL'); } catch { /* best effort */ }
    }
  } finally {
    rmSync(ws, { recursive: true, force: true });
  }
});


test('runAgentJob (host) idle-timeout does NOT kill a silent harness with a CPU-active descendant', { skip: process.platform === 'win32' }, async () => {
  // The harness produces ZERO output but keeps a busy descendant alive for ~1.2s,
  // then exits 0. Under the old silence-only heuristic the 300ms idle window
  // would kill it mid-work; the progress-aware check must defer and let it finish.
  const profile = { name: 'p', rank: 'senior', command: 'sh -c "while :; do :; done" >/dev/null 2>&1 & W=$!; sleep 1.2; kill $W 2>/dev/null; true', args: [], model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    idleTimeoutMs: 300,
    recoveryWindowMs: 300,
  });
  assert.notEqual(result.idle, true, 'a silent-but-working subtree is not idle-killed');
  assert.equal(result.ok, true, result.error || result.stderr);
});

test('runAgentJob (host) idle-timeout DOES kill a silent, CPU-idle tree', { skip: process.platform === 'win32' }, async () => {
  // A silent tree that burns no CPU (just sleeps) past the window is a genuine
  // hang and must still be reclaimed.
  const profile = { name: 'p', rank: 'senior', command: 'sleep 10', args: [], model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const t0 = Date.now();
  const result = await runAgentJob(profile, job, {
    sandbox: 'none',
    envelope: normalizeTaskEnvelope({}, {}),
    idleTimeoutMs: 150,
    recoveryWindowMs: 150,
  });
  assert.equal(result.ok, false);
  assert.equal(result.idle, true, 'a silent CPU-idle tree is aged out');
  assert.ok(Date.now() - t0 < 5_000, 'killed well before the 10s sleep completes');
});

// #130 (#3): the task envelope may carry per-task idle/recovery/hard-cap
// overrides, wired through to the values passed to runAgentJob.
test('normalizeTaskEnvelope carries per-task idle/recovery/timeout overrides', () => {
  const env = normalizeTaskEnvelope(
    { 'io.nanobpm.agentTask': { task: { idleTimeoutMs: '600000', recoveryWindowMs: 120000, timeoutMs: '1800000' } } },
    {},
  );
  assert.equal(env.task.idleTimeoutMs, 600000);
  assert.equal(env.task.recoveryWindowMs, 120000);
  assert.equal(env.task.timeoutMs, 1800000);
  // Absent → undefined (worker-flag behaviour preserved downstream).
  const bare = normalizeTaskEnvelope({}, {});
  assert.equal(bare.task.idleTimeoutMs, undefined);
  assert.equal(bare.task.recoveryWindowMs, undefined);
});

test('resolveLivenessOverrides: envelope overrides worker defaults; absent → unchanged; over-max → clamped', () => {
  const workerDefaults = { idleTimeoutMs: 300_000, recoveryWindowMs: 300_000, hardCapMs: 0 };
  // Absent envelope fields → worker defaults, unchanged.
  assert.deepEqual(
    resolveLivenessOverrides({}, workerDefaults),
    { idleTimeoutMs: 300_000, recoveryWindowMs: 300_000, hardCapMs: 0 },
  );
  assert.deepEqual(resolveLivenessOverrides(undefined, workerDefaults), workerDefaults);
  // Envelope override wins.
  assert.deepEqual(
    resolveLivenessOverrides({ idleTimeoutMs: 600_000, recoveryWindowMs: 120_000, timeoutMs: 900_000 }, workerDefaults),
    { idleTimeoutMs: 600_000, recoveryWindowMs: 120_000, hardCapMs: 900_000 },
  );
  // Over-max → clamped to the sane ceilings, not passed through unbounded.
  const clamped = resolveLivenessOverrides(
    { idleTimeoutMs: 9_999_999_999, recoveryWindowMs: 9_999_999_999, timeoutMs: 9_999_999_999_999 },
    workerDefaults,
  );
  assert.equal(clamped.idleTimeoutMs, 60 * 60_000);
  assert.equal(clamped.recoveryWindowMs, 60 * 60_000);
  assert.equal(clamped.hardCapMs, 24 * 60 * 60_000);
  // Non-positive / invalid envelope values are ignored (fall through to default).
  assert.deepEqual(
    resolveLivenessOverrides({ idleTimeoutMs: 0, recoveryWindowMs: -5, timeoutMs: 'x' }, workerDefaults),
    workerDefaults,
  );
});

// derivePollTimeoutMs resolves the broker long-poll window passed to the SDK as
// pollTimeoutMs. Parsing is parseInt-style: only input with no leading integer
// (absent/blank/non-numeric such as 'abc') falls back to the 30s default, while
// a leading integer with trailing junk (e.g. '30000ms') is honoured; 0 (broker
// default) and negative (immediate return) also pass through — the whole point
// of a dedicated helper rather than reusing intFlag's ">0" guard.
test('derivePollTimeoutMs: defaults to 30s but honours 0 and negative', () => {
  // Absent / blank / non-numeric → default.
  assert.equal(derivePollTimeoutMs(undefined), 30_000);
  assert.equal(derivePollTimeoutMs(null), 30_000);
  assert.equal(derivePollTimeoutMs(''), 30_000);
  assert.equal(derivePollTimeoutMs('   '), 30_000);
  assert.equal(derivePollTimeoutMs('abc'), 30_000);
  // Custom default is respected.
  assert.equal(derivePollTimeoutMs(undefined, 5_000), 5_000);
  // Explicit positive window (string, as flags arrive from the CLI).
  assert.equal(derivePollTimeoutMs('60000'), 60_000);
  assert.equal(derivePollTimeoutMs(45_000), 45_000);
  // 0 = broker default, negative = immediate — must pass through, NOT be floored.
  assert.equal(derivePollTimeoutMs('0'), 0);
  assert.equal(derivePollTimeoutMs('-1'), -1);
  assert.equal(derivePollTimeoutMs('-5000'), -5_000);
  // Leading numeric with trailing junk parses like parseInt (best-effort).
  assert.equal(derivePollTimeoutMs('30000ms'), 30_000);
});

test('applyAssign unions new capabilities into an existing profile (canonical, additive)', () => {
  const base = {
    name: 'reviewer',
    rank: 'senior',
    command: 'copilot',
    model: '',
    capabilities: ['code-review', 'testing'],
    sandbox: 'none',
    image: '',
    env: {},
    createdAt: '2026-01-01T00:00:00.000Z',
  };
  const { profile, added } = applyAssign(base, 'triage, Refactoring', '2026-02-02T00:00:00.000Z');
  // Union, deduped, lowercased, sorted.
  assert.deepEqual(profile.capabilities, ['code-review', 'refactoring', 'testing', 'triage']);
  // Only the genuinely new roles are reported.
  assert.deepEqual(added, ['refactoring', 'triage']);
  // Existing fields (incl. createdAt) preserved; updatedAt refreshed.
  assert.equal(profile.createdAt, '2026-01-01T00:00:00.000Z');
  assert.equal(profile.updatedAt, '2026-02-02T00:00:00.000Z');
  assert.equal(profile.rank, 'senior');
  assert.equal(profile.command, 'copilot');
});

test('applyAssign is idempotent: assigning existing capabilities is a no-op (added is empty)', () => {
  const base = { name: 'r', rank: 'senior', command: 'copilot', capabilities: ['code-review', 'testing'] };
  const { profile, added } = applyAssign(base, ['testing', 'code-review']);
  assert.deepEqual(added, []);
  assert.deepEqual(profile.capabilities, ['code-review', 'testing']);
});

test('applyAssign accepts an array of capabilities and adds to an empty set', () => {
  const base = { name: 'r', rank: 'junior', command: 'copilot', capabilities: [] };
  const { profile, added } = applyAssign(base, ['docs']);
  assert.deepEqual(profile.capabilities, ['docs']);
  assert.deepEqual(added, ['docs']);
});

test('diffJobTypes: added-only (capability gained via assign) — no drains', () => {
  const cur = jobTypeMatrix('senior', ['pr-review']);
  const want = jobTypeMatrix('senior', ['pr-review', 'fix-ci']);
  const { added, removed } = diffJobTypes(cur, want);
  assert.deepEqual(removed, []);
  // gains the new single-cap token and the combined token
  assert.deepEqual(added.sort(), ['senior:fix-ci', 'senior:fix-ci+pr-review'].sort());
});

test('diffJobTypes: removed-only (capability revoked) — no spawns', () => {
  const cur = jobTypeMatrix('senior', ['pr-review', 'fix-ci']);
  const want = jobTypeMatrix('senior', ['pr-review']);
  const { added, removed } = diffJobTypes(cur, want);
  assert.deepEqual(added, []);
  assert.deepEqual(removed.sort(), ['senior:fix-ci', 'senior:fix-ci+pr-review'].sort());
});

test('diffJobTypes: no-op when the sets match (unchanged types untouched)', () => {
  const cur = jobTypeMatrix('senior', ['plan', 'feature']);
  const want = jobTypeMatrix('senior', ['feature', 'plan']); // order-insensitive
  const { added, removed } = diffJobTypes(cur, want);
  assert.deepEqual(added, []);
  assert.deepEqual(removed, []);
});

test('diffJobTypes: preserves --job-type extras as unchanged (they live in both sets)', () => {
  const extras = ['custom:one'];
  const cur = [...jobTypeMatrix('senior', ['pr-review']), ...extras];
  const want = [...jobTypeMatrix('senior', ['pr-review', 'plan']), ...extras];
  const { added, removed } = diffJobTypes(cur, want);
  assert.deepEqual(removed, []);
  assert.ok(!added.includes('custom:one'));
  assert.ok(added.includes('senior:plan'));
});

test('resolveAssignInputs: positional name — first positional is the name, rest are capabilities', () => {
  const { name, incomingRaw } = resolveAssignInputs(
    { positional: ['reviewer', 'triage', 'refactoring'] },
    {},
  );
  assert.equal(name, 'reviewer');
  assert.equal(incomingRaw, 'triage,refactoring');
});

test('resolveAssignInputs: --name — every positional is a capability (no first-cap drop)', () => {
  const { name, incomingRaw } = resolveAssignInputs(
    { positional: ['triage', 'refactoring'] },
    { name: 'reviewer' },
  );
  assert.equal(name, 'reviewer');
  assert.equal(incomingRaw, 'triage,refactoring');
});

test('resolveAssignInputs: --name with --capabilities and positionals are all unioned', () => {
  const { name, incomingRaw } = resolveAssignInputs(
    { positional: ['triage'] },
    { name: 'reviewer', capabilities: 'docs,testing' },
  );
  assert.equal(name, 'reviewer');
  assert.equal(incomingRaw, 'triage,docs,testing');
});

test('resolveAssignInputs: positional name with only --capabilities (no capability positionals)', () => {
  const { name, incomingRaw } = resolveAssignInputs(
    { positional: ['reviewer'] },
    { capabilities: 'docs' },
  );
  assert.equal(name, 'reviewer');
  assert.equal(incomingRaw, 'docs');
});

test('ghAuthEnv: token path sets the job token and non-interactive flags', () => {
  const prev = { GH_TOKEN: process.env.GH_TOKEN, GITHUB_TOKEN: process.env.GITHUB_TOKEN };
  process.env.GH_TOKEN = 'ambient-operator';
  process.env.GITHUB_TOKEN = 'ambient-operator-2';
  try {
    const env = ghAuthEnv('job-token', '/tmp/does-not-matter');
    assert.equal(env.GH_TOKEN, 'job-token', 'job token takes precedence over ambient');
    assert.equal(env.GH_PROMPT_DISABLED, '1');
    assert.equal(env.GH_NO_UPDATE_NOTIFIER, '1');
    // A provided token short-circuits, so no anonymous config-dir isolation.
    assert.equal(env.GH_CONFIG_DIR, undefined);
  } finally {
    if (prev.GH_TOKEN === undefined) delete process.env.GH_TOKEN; else process.env.GH_TOKEN = prev.GH_TOKEN;
    if (prev.GITHUB_TOKEN === undefined) delete process.env.GITHUB_TOKEN; else process.env.GITHUB_TOKEN = prev.GITHUB_TOKEN;
  }
});

test('ghAuthEnv: no-token path scrubs ambient credentials and isolates GH_CONFIG_DIR', () => {
  const prev = {
    GH_TOKEN: process.env.GH_TOKEN,
    GITHUB_TOKEN: process.env.GITHUB_TOKEN,
    GH_ENTERPRISE_TOKEN: process.env.GH_ENTERPRISE_TOKEN,
    GITHUB_ENTERPRISE_TOKEN: process.env.GITHUB_ENTERPRISE_TOKEN,
  };
  process.env.GH_TOKEN = 'ambient-operator';
  process.env.GITHUB_TOKEN = 'ambient-operator-2';
  process.env.GH_ENTERPRISE_TOKEN = 'ambient-ent';
  process.env.GITHUB_ENTERPRISE_TOKEN = 'ambient-ent-2';
  const ws = mkdtempSync(join(tmpdir(), 'nano-ghauth-'));
  try {
    const env = ghAuthEnv(undefined, ws);
    assert.equal(env.GH_TOKEN, undefined, 'GH_TOKEN scrubbed');
    assert.equal(env.GITHUB_TOKEN, undefined, 'GITHUB_TOKEN scrubbed');
    assert.equal(env.GH_ENTERPRISE_TOKEN, undefined, 'GH_ENTERPRISE_TOKEN scrubbed');
    assert.equal(env.GITHUB_ENTERPRISE_TOKEN, undefined, 'GITHUB_ENTERPRISE_TOKEN scrubbed');
    assert.equal(env.GH_CONFIG_DIR, join(ws, '.nano-gh-anon'), 'isolated config dir set');
    assert.ok(existsSync(env.GH_CONFIG_DIR), 'isolated config dir created');
    assert.equal(env.GH_PROMPT_DISABLED, '1');
    assert.equal(env.GH_NO_UPDATE_NOTIFIER, '1');
  } finally {
    rmSync(ws, { recursive: true, force: true });
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k]; else process.env[k] = v;
    }
  }
});

test('ghAuthEnv: no-token path fails closed — GH_CONFIG_DIR is set even when the dir cannot be created', () => {
  // Point the workspace at a *file*, so join(file, .nano-gh-anon) cannot be
  // created (ENOTDIR). GH_CONFIG_DIR must still be set so gh fails closed
  // rather than falling back to the operator's on-disk credentials.
  const base = mkdtempSync(join(tmpdir(), 'nano-ghauth-fc-'));
  const asFile = join(base, 'not-a-dir');
  writeFileSync(asFile, 'x');
  try {
    const env = ghAuthEnv(undefined, asFile);
    const expected = join(asFile, '.nano-gh-anon');
    assert.equal(env.GH_CONFIG_DIR, expected, 'GH_CONFIG_DIR set despite mkdir failure');
    assert.ok(!existsSync(expected), 'dir was genuinely not creatable');
    assert.equal(env.GH_TOKEN, undefined);
  } finally {
    rmSync(base, { recursive: true, force: true });
  }
});

// #313 review: the activity hold is finite (no default hard cap in `nano work`).
test('createIdleLivenessMonitor caps an indefinite activity hold and then idle-kills a quiescent agent', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234, idleTimeoutMs: 20, recoveryWindowMs: 20, isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    isActivityHold: () => true, // announced tool call that never terminates
    maxActivityHoldMs: 60,
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 250));
  mon.stop();
  assert.equal(killed, 1, 'a hung tool call cannot defer the idle-kill forever');
});

test('createIdleLivenessMonitor default hold cap is finite', async () => {
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234, idleTimeoutMs: 15, recoveryWindowMs: 15, isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }), isActivityHold: () => true,
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 250));
  mon.stop();
  assert.equal(killed, 1);
});

// #313 review: coarse workspace sampler resolution is honoured on both paths.
for (const descendants of [0, 1]) {
  test(`createIdleLivenessMonitor honours workspace sampler resolution (descendants=${descendants})`, async () => {
    let killed = 0;
    const mon = createIdleLivenessMonitor({
      getPid: () => 1234, idleTimeoutMs: 20, recoveryWindowMs: 20, isSettled: () => false,
      sampleCpu: () => ({ descendants, cpu: 7 }),
      extraSamplers: [() => ({ processes: 1, cpu: 3, resolutionMs: 150 })],
      onIdleKill: () => { killed += 1; },
    });
    mon.arm();
    await new Promise((r) => setTimeout(r, 90));
    assert.equal(killed, 0, 'flat workspace CPU below its resolution must not kill');
    await new Promise((r) => setTimeout(r, 200));
    mon.stop();
    assert.equal(killed, 1, 'once flat time covers the resolution the agent ages out');
  });
}

// #313 review: empty / unreadable workspace readings must not pre-pay a newly
// live sampler's resolution allowance (flat time restarts on absent → live).
for (const before of ['empty', 'unreadable']) {
  test(`createIdleLivenessMonitor resets workspace flat time when a sampler goes ${before} -> live`, async () => {
    let killed = 0;
    let live = false;
    let cpu = 0;
    const mon = createIdleLivenessMonitor({
      getPid: () => 1234, idleTimeoutMs: 20, recoveryWindowMs: 20, isSettled: () => false,
      // The subtree keeps working (CPU advancing) while the workspace reads
      // empty, then goes flat exactly when a workspace process appears.
      sampleCpu: () => ({ descendants: 1, cpu: live ? cpu : (cpu += 1) }),
      extraSamplers: [() => {
        if (live) return { processes: 1, cpu: 3, resolutionMs: 150 };
        if (before === 'unreadable') throw new Error('lsof failed');
        return { processes: 0, cpu: 0 };
      }],
      onIdleKill: () => { killed += 1; },
    });
    mon.arm();
    // Accumulate well over 150ms of empty/unreadable workspace readings.
    await new Promise((r) => setTimeout(r, 250));
    live = true;
    await new Promise((r) => setTimeout(r, 90));
    assert.equal(killed, 0, 'a newly live workspace process gets its full resolution window');
    await new Promise((r) => setTimeout(r, 250));
    mon.stop();
    assert.equal(killed, 1);
  });
}

// #313 review: symlinked workspace roots + nested cwds on the lsof path.
test('sampleWorkspaceCpuLsof matches nested and physical (realpath) cwds', () => {
  const roots = { '/link/ws': '/phys/ws' };
  const s = sampleWorkspaceCpuLsof('/link/ws', {
    realpath: (p) => roots[p] ?? p,
    runLsof: () => ['p10', 'n/phys/ws', 'p11', 'n/phys/ws/crates/a', 'p12', 'n/phys/wsx', 'p13', 'n/elsewhere', 'p14', 'n/link/ws/x'].join('\n'),
    runPs: (pids) => { assert.deepEqual(pids, [10, 11, 14]); return '10 0:01\n11 0:02\n14 0:00\n'; },
  });
  assert.deepEqual(s, { processes: 3, cpu: 3, pids: [10, 11, 14], resolutionMs: 1000 });
  assert.equal(sampleWorkspaceCpuLsof('/link/ws', { runLsof: () => null }), null, 'lsof unavailable → null');
  const ex = sampleWorkspaceCpuLsof('/phys/ws', {
    excludePids: [10],
    runLsof: () => ['p10', 'n/phys/ws', `p${process.pid}`, 'n/phys/ws', 'p11', 'n/phys/ws'].join('\n'),
    runPs: (pids) => { assert.deepEqual(pids, [11], 'agent pid + worker pid excluded'); return '11 0:01\n'; },
  });
  assert.equal(ex.processes, 1);
});

test('sampleWorkspaceCpuProc matches the physical cwd of a symlinked root', () => {
  const s = sampleWorkspaceCpuProc('/link/ws', {
    realpath: () => '/phys/ws',
    listPids: () => [String(process.ppid)],
    readCwd: () => '/phys/ws/target',
  });
  if (process.platform === 'linux') assert.equal(s.processes, 1);
  else assert.equal(s.processes, 0, 'no /proc stat off-linux; but cwd matched (no throw)');
});

// #308: short-lived child turnover (cargo/rustc under coarse macOS ps) must
// register as progress even when aggregate whole-second CPU ties across samples.
test('pidSetChanged detects child exit/spawn turnover and ignores identical sets (#308)', () => {
  assert.equal(pidSetChanged([10, 20], [10, 20]), false);
  assert.equal(pidSetChanged([10, 20], [10, 21]), true);
  assert.equal(pidSetChanged([10], [10, 20]), true);
  assert.equal(pidSetChanged([10, 20], [10]), true);
  assert.equal(pidSetChanged(undefined, [10]), false);
  assert.equal(pidSetChanged([10], undefined), false);
});

test('sampleSubtreeCpuPs returns sorted descendant pids alongside cpu (#308)', () => {
  const ps1 = [
    '100 1 0:00.10',
    '201 100 0:00.40',
    '202 201 0:00.80',
    '999 1 0:10.00',
  ].join('\n');
  const ps2 = [
    '100 1 0:00.10',
    '201 100 0:00.40',
    '203 201 0:00.80',
    '999 1 0:10.00',
  ].join('\n');
  const a = sampleSubtreeCpuPs(100, { runPs: () => ps1 });
  const b = sampleSubtreeCpuPs(100, { runPs: () => ps2 });
  assert.deepEqual(a, { descendants: 2, cpu: 0, pids: [201, 202], resolutionMs: 1000 });
  assert.deepEqual(b, { descendants: 2, cpu: 0, pids: [201, 203], resolutionMs: 1000 });
  assert.equal(pidSetChanged(a.pids, b.pids), true, 'cycled short-lived rustc pid is detected even when whole-second cpu ties at 0');
});

test('createIdleLivenessMonitor defers when short-lived descendants churn with equal aggregate CPU, kills once hung (#308)', async () => {
  let killed = 0;
  let churning = true;
  let nextPid = 500;
  const mon = createIdleLivenessMonitor({
    getPid: () => 100,
    idleTimeoutMs: 25,
    recoveryWindowMs: 25,
    isSettled: () => false,
    // Aggregate CPU stays flat at 0 (simulating macOS ps whole-second floor on
    // sub-second rustc children), but descendant pids keep rotating while churning.
    sampleCpu: () => ({
      descendants: 2,
      cpu: 0,
      pids: churning ? [201, ++nextPid] : [201, nextPid],
      resolutionMs: 0,
    }),
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 140));
  assert.equal(killed, 0, 'churning short-lived descendants must not be idle-killed even with flat aggregate CPU');
  churning = false;
  await new Promise((r) => setTimeout(r, 120));
  mon.stop();
  assert.equal(killed, 1, 'once pid set stops changing and CPU stays flat, the hung subtree is idle-killed');
});

test('createIdleLivenessMonitor survives a real silent subtree cycling short-lived CPU-busy children via ps sampler (#308)', { skip: process.platform === 'win32' }, async () => {
  // Spawn a silent parent (like `cargo`) that keeps a persistent coordinator
  // child (like a subshell / build wrapper) while continuously cycling
  // short-lived CPU-busy children (like `rustc` workers) for longer than the
  // idle+recovery window, using `sampleSubtreeCpuPs` directly (the macOS
  // codepath) even on Linux.
  const child = spawn(process.execPath, ['-e', `
    const { spawn, spawnSync } = require('node:child_process');
    // Keep a long-lived child so the coordinator subtree mirrors \`sh -c "cargo ..."\`
    // while short-lived workers cycle underneath it.
    const keeper = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 5000)'], { stdio: 'ignore' });
    const end = Date.now() + 4000;
    try {
      while (Date.now() < end) {
        spawnSync(process.execPath, ['-e', 'const t=Date.now()+90; while(Date.now()<t){}'], { stdio: 'ignore' });
      }
    } finally {
      try { keeper.kill('SIGKILL'); } catch {}
    }
  `], { detached: true, stdio: 'ignore' });
  let killed = 0;
  const logs = [];
  try {
    // Wait briefly for the parent to enter its loop and spawn its children.
    const waitUntil = Date.now() + 1000;
    while (Date.now() < waitUntil) {
      const s = sampleSubtreeCpuPs(child.pid);
      if (s && s.descendants > 0) break;
      await new Promise((r) => setTimeout(r, 25));
    }
    const mon = createIdleLivenessMonitor({
      getPid: () => child.pid,
      idleTimeoutMs: 120,
      recoveryWindowMs: 120,
      isSettled: () => false,
      sampleCpu: sampleSubtreeCpuPs,
      logger: { info: (m) => logs.push(m) },
      onIdleKill: () => { killed += 1; },
    });
    mon.arm();
    await new Promise((r) => setTimeout(r, 1400));
    mon.stop();
    assert.equal(killed, 0, `real silent subtree cycling short-lived children must not be idle-killed under sampleSubtreeCpuPs; logs:\n${logs.join('\n')}`);
  } finally {
    // Kill the whole process group (the fixture is spawned `detached`), so a
    // cleanup that lands before the fixture's 4s loop finishes also reaps the
    // keeper and any in-flight CPU worker — killing only the parent would
    // bypass its `finally` and orphan them (matches the subtree test above).
    try { process.kill(-child.pid, 'SIGKILL'); } catch { /* best effort */ }
  }
});

// #308 review: bounded childless-gap grace. Drive deterministic sample sequences
// and record at which probe the idle-kill fires.
async function runSeqMonitor({ subtree, extra = null }) {
  let calls = 0; let killedAt = null;
  const at = (seq, i) => seq[Math.min(i, seq.length - 1)];
  const mon = createIdleLivenessMonitor({
    getPid: () => 100,
    idleTimeoutMs: 15,
    recoveryWindowMs: 15,
    isSettled: () => false,
    sampleCpu: () => at(subtree, calls++),
    extraSamplers: extra ? [() => at(extra, calls - 1)] : null,
    onIdleKill: () => { killedAt = calls; },
  });
  mon.arm();
  await new Promise((r) => setTimeout(r, 200));
  mon.stop();
  return killedAt;
}

test('createIdleLivenessMonitor: subtree 1 → 0 → 1 survives the childless gap (#308)', async () => {
  const one = (pid) => ({ descendants: 1, cpu: 0, pids: [pid], resolutionMs: 0 });
  const zero = { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 };
  const killedAt = await runSeqMonitor({ subtree: [one(201), zero, one(202), one(203), one(204), one(205), one(206), one(207), one(208), one(209), one(210), one(211), one(212), one(213), one(214), one(215), one(216)] });
  assert.ok(killedAt == null || killedAt > 3, `the gap sample must not kill (killed at probe ${killedAt})`);
});

test('createIdleLivenessMonitor: subtree 1 → 0 → 0 kills after one grace window (#308)', async () => {
  const killedAt = await runSeqMonitor({ subtree: [
    { descendants: 1, cpu: 0, pids: [201], resolutionMs: 0 },
    { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
    { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
  ] });
  assert.equal(killedAt, 3, 'second consecutive childless sample is killed');
});

test('createIdleLivenessMonitor: workspace [A] → [B] → [] grants a recovery window, [] → [] kills (#308)', async () => {
  const childless = { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 };
  const killedAt = await runSeqMonitor({
    subtree: [childless],
    extra: [
      { processes: 1, cpu: 0, pids: [301], resolutionMs: 0 },
      { processes: 1, cpu: 0, pids: [302], resolutionMs: 0 },
      { processes: 0, cpu: 0, pids: [], resolutionMs: 0 },
      { processes: 0, cpu: 0, pids: [], resolutionMs: 0 },
    ],
  });
  assert.equal(killedAt, 4, 'last workspace worker exiting defers once; a second empty sample ages out');
});

test('createIdleLivenessMonitor: subtree 1 → 0 → 0 with an empty workspace sampler still kills on probe 3 (#308)', async () => {
  const empty = { processes: 0, cpu: 0, pids: [], resolutionMs: 0 };
  const killedAt = await runSeqMonitor({
    subtree: [
      { descendants: 1, cpu: 0, pids: [201], resolutionMs: 0 },
      { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
      { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
    ],
    extra: [empty],
  });
  assert.equal(killedAt, 3, 'the childless grace window consumes the workspace baseline');
});

// #320: the worker→harness fence handoff. Host jobs get all four fence vars and
// they win over profile/setup env; containers get only the mounted fence FILE.
test('runAgentJob (host) #320 exports the four fence vars, which beat profile/setup env', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-fence-handoff-'));
  const fenceEnv = { NANO_FENCE: join(dir, 'fence'), NANO_FENCE_CHECK: '/x/fence-check.mjs', NANO_FENCE_SOCKET: '/x/s.sock', NANO_FENCE_TOKEN: 'tok' };
  const profile = { name: 'p', rank: 'senior', command: 'printf "%s|%s|%s|%s" "$NANO_FENCE" "$NANO_FENCE_CHECK" "$NANO_FENCE_SOCKET" "$NANO_FENCE_TOKEN"', model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const envelope = normalizeTaskEnvelope({}, {});
  envelope.setup.env = { NANO_FENCE: 'setup-spoof', NANO_FENCE_TOKEN: 'setup-spoof' };
  const result = await runAgentJob(profile, job, {
    sandbox: 'none', envelope, fenceEnv, resultFile: join(dir, 'result.json'),
    profileEnv: { NANO_FENCE_SOCKET: 'profile-spoof', NANO_FENCE_CHECK: 'profile-spoof' },
    timeoutMs: 30_000,
  });
  assert.equal(result.ok, true, result.error || result.stderr);
  assert.equal(result.stdout, `${fenceEnv.NANO_FENCE}|/x/fence-check.mjs|/x/s.sock|tok`);
});

test('runAgentJob (container) #320 forwards only the mounted /nano-agent fence, never the host socket/token', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-fence-ctr-'));
  const bin = join(dir, 'bin');
  mkdirSync(bin);
  // Fake engine: report argv + the forwarded fence values, then exit 0.
  writeFileSync(join(bin, 'docker'), '#!/bin/sh\nprintf "ARGS:%s\\n" "$*"\nprintf "FENCE:%s\\nSOCK:%s\\nTOK:%s\\n" "$NANO_FENCE" "$NANO_FENCE_SOCKET" "$NANO_FENCE_TOKEN"\n', { mode: 0o755 });
  const fenceEnv = { NANO_FENCE: join(dir, 'fence'), NANO_FENCE_CHECK: '/x/fence-check.mjs', NANO_FENCE_SOCKET: '/x/s.sock', NANO_FENCE_TOKEN: 'tok' };
  const profile = { name: 'p', rank: 'senior', command: 'cat', model: '', capabilities: [] };
  const job = { jobKey: 'jk', type: 'senior', variables: {}, customHeaders: {} };
  const oldPath = process.env.PATH;
  process.env.PATH = `${bin}:${oldPath}`;
  try {
    const result = await runAgentJob(profile, job, {
      sandbox: 'docker', image: 'busybox', runId: 'r-fence', envelope: normalizeTaskEnvelope({}, {}),
      fenceEnv, resultFile: join(dir, 'result.json'), timeoutMs: 30_000,
    });
    const out = `${result.stdout}`;
    assert.match(out, /FENCE:\/nano-agent\/fence\n/);
    assert.match(out, /SOCK:\n/);
    assert.match(out, /TOK:\n/);
    assert.doesNotMatch(out, /NANO_FENCE_SOCKET|NANO_FENCE_TOKEN|NANO_FENCE_CHECK/);
    assert.match(out, /-e NANO_FENCE\b/);
  } finally {
    process.env.PATH = oldPath;
  }
});
