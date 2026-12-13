// Issue #477: recovered-delivery PR content.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parsePrCreateAttempt, buildRecoveredPrContent, RECOVERED_PR_FOOTER } from './recovered-pr.mjs';

test('parsePrCreateAttempt reads title/body/base/draft from argv and stdin', () => {
  assert.deepEqual(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '-b', 'B', '-B', 'main']), { title: 'T', body: 'B', base: 'main', draft: false });
  assert.deepEqual(parsePrCreateAttempt(['-R', 'a/b', 'pr', 'create', '--title=T', '--body-file', '-', '--draft'], 'from stdin'), { title: 'T', body: 'from stdin', base: null, draft: true });
  assert.equal(parsePrCreateAttempt(['pr', 'list']), null);
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-b', 'no title']), null);
});

test('attempt wins; footer appended; ready unless draft/escalated', () => {
  const c = buildRecoveredPrContent({ attempt: { title: ' feat: x ', body: 'Body\n\nCloses #1' }, commits: [{ subject: 'other' }] });
  assert.equal(c.title, 'feat: x');
  assert.equal(c.body, `Body\n\nCloses #1\n\n---\n${RECOVERED_PR_FOOTER}`);
  assert.equal(c.draft, false);
  assert.equal(c.source, 'gh-pr-create');
  assert.equal(buildRecoveredPrContent({ attempt: { title: 't', draft: true } }).draft, true);
  assert.equal(buildRecoveredPrContent({ attempt: { title: 't' }, report: { status: 'escalated' } }).draft, true);
});

test('fallback: first commit subject, commit bodies + report, closing keyword kept', () => {
  const c = buildRecoveredPrContent({
    commits: [{ subject: 'feat(a): one', body: 'First.\n\nPart of #7\n\nSigned-off-by: x <x@y>' }, { subject: 'test(a): two', body: 'Second.' }],
    report: { status: 'opened', summary: 'Did a.' },
  });
  assert.equal(c.title, 'feat(a): one');
  assert.match(c.body, /^Did a\./);
  assert.match(c.body, /- feat\(a\): one/);
  assert.match(c.body, /Part of #7/);
  assert.doesNotMatch(c.body, /Signed-off-by/);
  assert.ok(c.body.endsWith(RECOVERED_PR_FOOTER));
  assert.equal(c.source, 'commits');
  assert.equal(buildRecoveredPrContent({ commits: [] }), null);
});
