// Issue #477: recovered-delivery PR content.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parsePrCreateAttempt, buildRecoveredPrContent, agentSucceeded, RECOVERED_PR_FOOTER, attemptTargetsJob, githubRepoOfUrl } from './recovered-pr.mjs';

test('parsePrCreateAttempt reads title/body/base/draft from argv and stdin', () => {
  assert.deepEqual(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '-b', 'B', '-B', 'main']), { title: 'T', body: 'B', base: 'main', draft: false, head: null, repo: null });
  assert.deepEqual(parsePrCreateAttempt(['-R', 'a/b', 'pr', 'create', '--title=T', '--body-file', '-', '--draft'], 'from stdin'), { title: 'T', body: 'from stdin', base: null, draft: true, head: null, repo: 'a/b' });
  assert.equal(parsePrCreateAttempt(['pr', 'list']), null);
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-b', 'no title']), null);
});

test('attempt wins; footer appended; ready unless draft/escalated', () => {
  const c = buildRecoveredPrContent({ attempt: { title: ' feat: x ', body: 'Body\n\nCloses #1' }, commits: [{ subject: 'other' }], succeeded: true });
  assert.equal(c.title, 'feat: x');
  assert.equal(c.body, `Body\n\nCloses #1\n\n---\n${RECOVERED_PR_FOOTER}`);
  assert.equal(c.draft, false);
  assert.equal(c.source, 'gh-pr-create');
  assert.equal(buildRecoveredPrContent({ attempt: { title: 't', draft: true }, succeeded: true }).draft, true);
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

test('#477 review: --draft=<bool> honoured with last-value semantics', () => {
  const d = (...f) => parsePrCreateAttempt(['pr', 'create', '-t', 'T', ...f]).draft;
  assert.equal(d('--draft=true'), true);
  assert.equal(d('--draft=false'), false);
  assert.equal(d('--draft', '--draft=false'), false);
  assert.equal(d('--draft=false', '-d'), true);
});

test('#477 review: a --dry-run preview is not a recoverable attempt', () => {
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '--dry-run']), null);
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '--dry-run=true']), null);
  assert.ok(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '--dry-run=false']));
});

test('#477 review: attempts for another repo or head are never replayed', () => {
  const a = (...f) => parsePrCreateAttempt(['pr', 'create', '-t', 'T', ...f]);
  const job = { branch: 'feat/x', jobRepo: 'o/r' };
  assert.equal(attemptTargetsJob(a(), job), true);
  assert.equal(attemptTargetsJob(a('--head', 'feat/x', '-R', 'O/R'), job), true);
  assert.equal(attemptTargetsJob(a('--head', 'o:feat/x'), job), true);
  assert.equal(attemptTargetsJob(a('--head', 'other'), job), false);
  // An owner-qualified head must name the job repository's owner.
  assert.equal(attemptTargetsJob(a('--head', 'O:feat/x'), job), true);
  assert.equal(attemptTargetsJob(a('--head', 'someone-else:feat/x'), job), false);
  assert.equal(attemptTargetsJob(a('--head', ':feat/x'), job), false);
  assert.equal(attemptTargetsJob(a('--head', 'o:feat/x'), { branch: 'feat/x', jobRepo: null }), false);
  assert.equal(attemptTargetsJob(a('-R', 'x/y'), job), false);
  assert.equal(attemptTargetsJob(parsePrCreateAttempt(['-R', 'x/y', 'pr', 'create', '-t', 'T']), job), false);
  assert.equal(attemptTargetsJob({ ...a(), resolvedRepo: 'x/y' }, job), false);
  assert.equal(attemptTargetsJob(a('-R', 'o/r'), { branch: 'feat/x', jobRepo: null }), false, 'unknown job repo fails closed');
  assert.equal(githubRepoOfUrl('https://github.com/o/r.git'), 'o/r');
  assert.equal(githubRepoOfUrl('git@github.com:o/r.git'), 'o/r');
  assert.equal(githubRepoOfUrl('/tmp/origin'), null);
});

test('parsePrCreateAttempt consumes other value-taking flags before draft/dry-run (#477 review)', () => {
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '--label', '--dry-run']).title, 'T');
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '-l', '--draft']).draft, false);
  for (const f of ['-a', '--assignee', '-m', '--milestone', '-p', '--project', '-r', '--reviewer', '-T', '--template', '--recover']) {
    assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', f, '--draft']).draft, false, f);
  }
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '--label=x', '--draft']).draft, true);
  assert.equal(parsePrCreateAttempt(['pr', 'create', '-t', 'T', '-l', 'x', '--dry-run']), null);
});

test('parsePrCreateAttempt strips the pflag `=` separator from attached short flags', () => {
  const a = parsePrCreateAttempt(['-R=o/r', 'pr', 'create', '-t=T', '-b=B', '-B=main', '-H=feat', '-R=o/r']);
  assert.deepEqual(a, { title: 'T', body: 'B', base: 'main', draft: false, head: 'feat', repo: 'o/r' });
});

test('#477 review: a recovered PR stays draft unless the agent succeeded', () => {
  for (const status of ['opened', 'done', 'completed', 'converged', 'addressed', ' Opened ']) {
    assert.equal(agentSucceeded({ status }), true, status);
  }
  for (const status of ['blocked', 'needs_input', 'escalated', 'failed', 'error', 'waiting', 'unknown', '', undefined]) {
    assert.equal(agentSucceeded({ status }), false, String(status));
  }
  assert.equal(agentSucceeded(null), false, 'no report = unfinished');
  assert.equal(agentSucceeded('opened'), false, 'non-object report');
  assert.equal(agentSucceeded({ status: 'opened' }, { harnessOk: false }), false, 'crashed/timed-out harness');
  // Content builder: default (succeeded unspecified) is draft; each non-success outcome is draft.
  assert.equal(buildRecoveredPrContent({ attempt: { title: 't' } }).draft, true);
  assert.equal(buildRecoveredPrContent({ commits: [{ subject: 's' }] }).draft, true);
  for (const status of ['blocked', 'needs_input', 'failed']) {
    const report = { status };
    assert.equal(buildRecoveredPrContent({ attempt: { title: 't' }, report, succeeded: agentSucceeded(report) }).draft, true, status);
    assert.equal(buildRecoveredPrContent({ commits: [{ subject: 's' }], report, succeeded: agentSucceeded(report) }).draft, true, status);
  }
  const ok = { status: 'opened' };
  assert.equal(buildRecoveredPrContent({ attempt: { title: 't' }, report: ok, succeeded: agentSucceeded(ok) }).draft, false);
});

test('#477: a long recovered PR body keeps every issue-linking line', () => {
  const filler = Array.from({ length: 4000 }, (_, i) => `line ${i} ${'x'.repeat(30)}`).join('\n');
  const body = `Closes #1\n${filler}\nFixes #2\nPart of #3\nFollow-up: #4\nFollow-up #5\nResolves o/r#6`;
  const c = buildRecoveredPrContent({ attempt: { title: 't', body }, succeeded: true });
  for (const ref of ['Closes #1', 'Fixes #2', 'Part of #3', 'Follow-up: #4', 'Follow-up #5', 'Resolves o/r#6']) {
    assert.ok(c.body.includes(ref), ref);
  }
  assert.ok(c.body.includes('…(truncated)'));
  assert.ok(c.body.length < 60_000 + RECOVERED_PR_FOOTER.length + 10);
  const commitsC = buildRecoveredPrContent({ commits: [{ subject: 's', body }], succeeded: true });
  assert.ok(commitsC.body.includes('Follow-up #5') && commitsC.body.includes('Closes #1'));
});

test('#477: repository URLs with explicit ports normalise host and port', () => {
  assert.equal(githubRepoOfUrl('https://GitHub.com:443/o/r.git'), 'o/r');
  assert.equal(githubRepoOfUrl('ssh://git@github.com:22/o/r.git'), 'o/r');
  assert.equal(githubRepoOfUrl('ssh://git@ssh.github.com:443/o/r.git'), 'o/r');
  assert.equal(githubRepoOfUrl('https://user@github.com:443/o/r/'), 'o/r');
  assert.equal(githubRepoOfUrl('https://github.com:8443/o/r.git'), null);
  assert.equal(githubRepoOfUrl('https://evil.com/o/r.git'), null);
  const a = (...x) => parsePrCreateAttempt(['pr', 'create', '-t', 'T', ...x]);
  const job = { branch: 'feat/x', jobRepo: githubRepoOfUrl('https://github.com:443/o/r.git') };
  assert.equal(attemptTargetsJob({ ...a(), resolvedRepo: 'https://github.com:443/O/R.git' }, job), true);
  assert.equal(attemptTargetsJob(a('-R', 'github.com:443/o/r'), job), true);
  assert.equal(attemptTargetsJob(a('-R', 'GITHUB.COM/o/r'), job), true);
  assert.equal(attemptTargetsJob(a('-R', 'github.com:8443/o/r'), job), false);
  assert.equal(attemptTargetsJob(a('-R', 'ghe.example.com/o/r'), job), false);
});
