// Issue #642: resume reads only the newest history it needs, caches it per agent
// instance + change marker, and skips the read when no prior instance exists.
import { beforeEach, test } from 'node:test';
import assert from 'node:assert/strict';
import {
  RESUME_CONTEXT_CAP_CHARS,
  clearResumeHistoryCache,
  readPriorTranscript,
  resolveEffectiveEnvelope,
} from './agent-resume.mjs';

beforeEach(() => clearResumeHistoryCache());

const PAGES = 10;
const PER_PAGE = 5;
const TURN_TEXT = 'y'.repeat(Math.ceil(RESUME_CONTEXT_CAP_CHARS / (PER_PAGE * 1.5)));

// A 10-page history, served newest-first when asked for DESC, oldest-first otherwise.
function fakeEngine({ lastUpdatedDate = '2026-01-01T00:00:00Z', honourSort = true } = {}) {
  const total = PAGES * PER_PAGE;
  const turns = Array.from({ length: total }, (_, i) => ({
    role: 'ASSISTANT',
    producedAt: new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString(),
    content: [{ contentType: 'TEXT', text: `turn-${i} ${TURN_TEXT}` }],
  }));
  const calls = { search: 0, history: 0, sorts: [] };
  const camunda = {
    searchAgentInstances: async () => {
      calls.search += 1;
      return { items: [{ elementInstanceKeys: ['42'], agentInstanceKey: 'ai-42', lastUpdatedDate: engine.lastUpdatedDate }] };
    },
    searchAgentInstanceHistory: async (q) => {
      calls.history += 1;
      calls.sorts.push(q.sort?.[0]?.order);
      const desc = honourSort && q.sort?.[0]?.order === 'DESC';
      const ordered = desc ? [...turns].reverse() : turns;
      const page = Number(q.page?.after ?? 0);
      const items = ordered.slice(page * PER_PAGE, (page + 1) * PER_PAGE);
      const more = (page + 1) * PER_PAGE < total;
      return { items, page: { endCursor: more ? String(page + 1) : null } };
    },
  };
  const engine = { camunda, calls, lastUpdatedDate, total };
  return engine;
}

const job = { elementInstanceKey: '42', leaseToken: 'lease' };

test('a 10-page history re-activation reads at most 2 pages, keeping the newest turn', async () => {
  const e = fakeEngine();
  const got = await readPriorTranscript({ camunda: e.camunda, job });
  assert.ok(got, 'resumes');
  assert.ok(e.calls.history <= 2, `read ${e.calls.history} pages`);
  assert.equal(e.calls.sorts[0], 'DESC');
  assert.ok(got.text.includes(`turn-${e.total - 1} `), 'the newest turn is in the seed');
  // Chronological: the newest turn renders last.
  assert.ok(got.text.lastIndexOf(`turn-${e.total - 1} `) > got.text.lastIndexOf(`turn-${e.total - 2} `));
});

test('a second activation of an unchanged instance issues no history request (cached)', async () => {
  const e = fakeEngine();
  const first = await readPriorTranscript({ camunda: e.camunda, job });
  const pages = e.calls.history;
  const second = await readPriorTranscript({ camunda: e.camunda, job });
  assert.equal(e.calls.history, pages, 'no history page on the cached re-activation');
  assert.equal(second.text, first.text);
});

test('a changed instance (new lastUpdatedDate) re-reads the history', async () => {
  const e = fakeEngine();
  await readPriorTranscript({ camunda: e.camunda, job });
  const pages = e.calls.history;
  e.lastUpdatedDate = '2026-01-02T00:00:00Z';
  await readPriorTranscript({ camunda: e.camunda, job });
  assert.ok(e.calls.history > pages, 'a new change marker misses the cache');
});

test('a server that ignores the DESC sort falls back to the full oldest-first drain', async () => {
  const e = fakeEngine({ honourSort: false });
  const got = await readPriorTranscript({ camunda: e.camunda, job });
  assert.ok(got);
  assert.ok(got.text.includes(`turn-${e.total - 1} `), 'the newest turn survives the fallback');
  assert.ok(e.calls.sorts.includes('ASC'), 'fell back to ascending');
});

test('resolveEffectiveEnvelope skips the read entirely when the producer minted a new instance', async () => {
  let reads = 0;
  const envelope = { task: { prompt: 'go' } };
  const out = await resolveEffectiveEnvelope({
    envelope, job, env: {}, noPriorInstance: true,
    readPrior: async () => { reads += 1; return { text: 'x', historyCount: 1 }; },
  });
  assert.equal(reads, 0);
  assert.equal(out.resumed, false);
  assert.equal(out.envelope, envelope);
});

test('newest-first history read breaks producedAt ties by historyItemKey DESC (PR #644 review)', async () => {
  const { readHistoryNewest } = await import('./agent-resume.mjs');
  let seen;
  await readHistoryNewest(async (req) => { seen = req; return { items: [] }; }, { filter: {} }, undefined, {});
  assert.deepEqual(seen.sort, [{ field: 'producedAt', order: 'DESC' }, { field: 'historyItemKey', order: 'DESC' }]);
});

// PR #644 review: a timestamp tie must be newest-first by key too, else drain.
function tiedPages(keys, perPage = 5) {
  const stamp = '2026-01-01T00:00:00.000Z';
  const turns = keys.map((k, i) => ({ role: 'ASSISTANT', producedAt: stamp, ...(k === undefined ? {} : { historyItemKey: k }), content: [{ contentType: 'TEXT', text: `t${i} ${TURN_TEXT}` }] }));
  const sorts = [];
  const fn = async (req) => {
    sorts.push(req.sort?.[0]?.order);
    const page = Number(req.page?.after ?? 0);
    const items = turns.slice(page * perPage, (page + 1) * perPage);
    return { items, page: { endCursor: (page + 1) * perPage < turns.length ? String(page + 1) : null } };
  };
  return { fn, sorts };
}

for (const [name, keys] of [
  ['ascending keys (server ignored the sort)', Array.from({ length: 30 }, (_, i) => String(i + 1))],
  ['missing keys', Array.from({ length: 30 }, () => undefined)],
  ['equal keys', ['30', '30', ...Array.from({ length: 28 }, (_, i) => String(28 - i))]],
  ['non-numeric keys', Array.from({ length: 30 }, (_, i) => `k${30 - i}`)],
]) {
  test(`a producedAt tie with ${name} falls back to the full oldest-first drain`, async () => {
    const { readHistoryNewest } = await import('./agent-resume.mjs');
    const { fn, sorts } = tiedPages(keys);
    const got = await readHistoryNewest(fn, { filter: {} }, undefined, {});
    assert.equal(got.length, keys.length, 'the whole history is read');
    assert.ok(sorts.some((s) => s !== 'DESC'), 'fell back to the unsorted/ascending drain');
  });
}

test('a producedAt tie with descending keys is verified and stops early', async () => {
  const { readHistoryNewest } = await import('./agent-resume.mjs');
  const { fn, sorts } = tiedPages(Array.from({ length: 30 }, (_, i) => String(30 - i)));
  const got = await readHistoryNewest(fn, { filter: {} }, undefined, {});
  assert.ok(sorts.every((s) => s === 'DESC'));
  assert.ok(got.length < 30, `stopped early (${got.length})`);
  assert.equal(got.at(-1).historyItemKey, '30', 'newest turn last (chronological)');
});

// PR #644 review: the byte-limit exit must not accept history before the order is proven.
test('an oversized first page with one stamp is not accepted unverified (byte-limit exit)', async () => {
  const { readHistoryNewest, RESUME_MAX_HISTORY_BYTES } = await import('./agent-resume.mjs');
  const old = { role: 'ASSISTANT', producedAt: '2026-01-01T00:00:00.000Z', historyItemKey: '1', content: [{ contentType: 'TEXT', text: 'x'.repeat(RESUME_MAX_HISTORY_BYTES + 1000) }] };
  const newer = { role: 'ASSISTANT', producedAt: '2026-01-02T00:00:00.000Z', historyItemKey: '2', content: [{ contentType: 'TEXT', text: 'newer' }] };
  const sorts = [];
  const fn = async (req) => {
    sorts.push(req.sort?.[0]?.order);
    return req.page?.after ? { items: [newer], page: { endCursor: null } } : { items: [old], page: { endCursor: '1' } };
  };
  await assert.rejects(readHistoryNewest(fn, { filter: {} }, undefined, {}), /byte budget|budget/);
  assert.ok(sorts.some((s) => s !== 'DESC'), 'fell back to the verified drain');
});

test('a budgeted cache entry never satisfies a full read or a larger budget (PR #644 review)', async () => {
  const e = fakeEngine();
  await readPriorTranscript({ camunda: e.camunda, job });
  const pages = e.calls.history;
  const full = await readPriorTranscript({ camunda: e.camunda, job, env: { NANO_AGENT_RESUME_HISTORY: 'full' } });
  assert.ok(e.calls.history > pages, 'full read misses the budgeted cache entry');
  assert.equal(full.historyCount, e.total, 'full read returns every turn');
  const before = e.calls.history;
  await readPriorTranscript({ camunda: e.camunda, job, capChars: RESUME_CONTEXT_CAP_CHARS * 4 });
  assert.ok(e.calls.history > before, 'a larger capChars misses the smaller-budget entry');
});
