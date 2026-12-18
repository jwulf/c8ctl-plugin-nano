import { test } from 'node:test';
import assert from 'node:assert/strict';
import { classifyRepoEnvelope } from './task-envelope.mjs';

// Issue #674: a job asking for git work with no repository block must fail loudly.
test('branch.create without repository.url is a missing-variable failure', () => {
  const r = classifyRepoEnvelope({}, { 'io.nanobpm.agentTask.branch.create': 'feat/x' });
  assert.equal(r.malformed, true);
  assert.equal(r.missing, 'io.nanobpm.agentTask.repository.url');
  assert.match(r.reason, /branch\.create/);
});

test('task.allowPr without repository.url is a missing-variable failure', () => {
  const r = classifyRepoEnvelope({ 'io.nanobpm.agentTask.task.allowPr': 'true' }, {});
  assert.equal(r.malformed, true);
  assert.match(r.reason, /allowPr/);
});

test('a repo-less task with no git intent still runs', () => {
  assert.deepEqual(classifyRepoEnvelope({}, { 'io.nanobpm.agentTask.task.prompt': 'hi', 'io.nanobpm.agentTask.task.allowPr': 'false' }), { present: false, url: null, malformed: false });
});

test('a full repository envelope is fine', () => {
  const r = classifyRepoEnvelope({}, { 'io.nanobpm.agentTask': { repository: { url: 'https://example.com/o/r.git' }, branch: { create: 'b' } } });
  assert.equal(r.malformed, false);
});

test('an effectively empty repository block with git intent is a missing-variable failure', () => {
  for (const repository of [{}, { ref: '' }, { ref: '  ' }]) {
    const raw = { repository, branch: { create: 'feat/x' } };
    const r = classifyRepoEnvelope({}, { 'io.nanobpm.agentTask': raw });
    assert.equal(r.malformed, true, JSON.stringify(repository));
    assert.equal(r.missing, 'io.nanobpm.agentTask.repository.url');
  }
  const r = classifyRepoEnvelope({}, { 'io.nanobpm.agentTask': { repository: {}, task: { allowPr: true } } });
  assert.equal(r.malformed, true);
});

test('an empty repository block without git intent still runs', () => {
  assert.equal(classifyRepoEnvelope({}, { 'io.nanobpm.agentTask': { repository: { ref: '' } } }).malformed, false);
});
