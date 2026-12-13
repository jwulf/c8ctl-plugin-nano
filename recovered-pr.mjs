// Recovered-delivery PR content (issue #477).
//
// When the agent's own push failed, its `gh pr create` failed too (the branch was
// not on the remote yet), and finalizeGit then pushed the branch. Instead of leaving
// the PR to a generic "recovered delivery" fallback, finalizeGit opens it itself
// with the agent's own words, in order of preference:
//   1. the title/body of the agent's LAST `gh pr create` attempt (recorded by the
//      gh broker, `parsePrCreateAttempt`);
//   2. otherwise the first commit's (conventional) subject as the title, and a body
//      built from the commit bodies plus the agent's final report — keeping the
//      closing keyword (Closes / Part of …) the commits use.
// It is opened READY (not draft) when the run succeeded, and always carries a
// one-line footer naming the reconcile path. Pure functions; table-tested in
// recovered-pr.test.mjs.

export const RECOVERED_PR_FOOTER = '_Opened by the nano reconcile path: the agent\'s own `gh pr create` failed because its push had not reached the remote; the branch was pushed at finalization._';

const MAX_TITLE = 256;
const MAX_BODY = 60_000;

function flagValue(argv, i, short, long) {
  const a = argv[i];
  if (a === short || a === long) return i + 1 < argv.length ? { value: argv[i + 1], next: i + 2 } : null;
  if (a.startsWith(`${long}=`)) return { value: a.slice(long.length + 1), next: i + 1 };
  if (short && a.length > 2 && a.startsWith(short) && !a.startsWith('--')) return { value: a.slice(short.length), next: i + 1 };
  return null;
}

/**
 * Parse a `gh pr create …` argv (with the request's stdin text, which carries a
 * `--body-file -` body or a sandbox body file the shim inlined) into
 * `{ title, body, base, draft }`. Returns null when argv is not `pr create` or
 * carries no title.
 */
export function parsePrCreateAttempt(argv, stdinText = '') {
  if (!Array.isArray(argv)) return null;
  // Skip a leading -R/--repo before the command path.
  let i = 0;
  const path = [];
  while (i < argv.length && path.length < 2) {
    const a = argv[i];
    if (a === '-R' || a === '--repo') { i += 2; continue; }
    if (a.startsWith('-')) { i += 1; continue; }
    path.push(a); i += 1;
  }
  if (path[0] !== 'pr' || path[1] !== 'create') return null;
  const out = { title: null, body: null, base: null, draft: false };
  while (i < argv.length) {
    const a = argv[i];
    if (a === '--') break;
    let m;
    if ((m = flagValue(argv, i, '-t', '--title'))) { out.title = m.value; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-b', '--body'))) { out.body = m.value; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-F', '--body-file'))) { out.body = typeof stdinText === 'string' ? stdinText : ''; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-B', '--base'))) { out.base = m.value; i = m.next; continue; }
    if (a === '-d' || a === '--draft') { out.draft = true; i += 1; continue; }
    i += 1;
  }
  if (typeof out.title !== 'string' || !out.title.trim()) return null;
  return out;
}

const CLOSING_RE = /^\s*(?:(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s+|part of\s+|refs?\s+)(?:[\w.-]+\/[\w.-]+)?#\d+/im;

function reportText(report) {
  if (!report || typeof report !== 'object') return '';
  return typeof report.summary === 'string' ? report.summary.trim() : '';
}

/**
 * Build the recovered PR's `{ title, body, draft, source }`.
 * - `attempt`: the parsed last `gh pr create` attempt (or null).
 * - `commits`: oldest-first `[{ subject, body }]` of the branch's new commits.
 * - `report`: the agent's result object (its `summary` is used in fallback 2).
 * - `succeeded`: the run otherwise succeeded ⇒ open ready (draft only when the
 *   agent itself asked for a draft, or the run did not succeed).
 * Returns null when there is nothing to build a title from.
 */
export function buildRecoveredPrContent({ attempt = null, commits = [], report = null, succeeded = true } = {}) {
  const withFooter = (body) => {
    const b = String(body || '').trim().slice(0, MAX_BODY);
    return b ? `${b}\n\n---\n${RECOVERED_PR_FOOTER}` : RECOVERED_PR_FOOTER;
  };
  const escalated = report && typeof report === 'object' && report.status === 'escalated';
  if (attempt?.title) {
    return {
      title: attempt.title.trim().slice(0, MAX_TITLE),
      body: withFooter(attempt.body),
      draft: !succeeded || !!attempt.draft || !!escalated,
      source: 'gh-pr-create',
    };
  }
  const list = (Array.isArray(commits) ? commits : []).filter((c) => c && typeof c.subject === 'string' && c.subject.trim());
  if (!list.length) return null;
  const parts = [];
  const summary = reportText(report);
  if (summary) parts.push(summary);
  const bodies = list.map((c) => String(c.body || '')
    // Drop DCO / co-author trailers; they belong to the commits, not the PR text.
    .split(/\r?\n/).filter((l) => !/^\s*(signed-off-by|co-authored-by):/i.test(l)).join('\n').trim());
  if (list.length === 1) {
    if (bodies[0]) parts.push(bodies[0]);
  } else {
    parts.push(list.map((c, i) => `- ${c.subject.trim()}${bodies[i] ? `\n\n${bodies[i].replace(/^/gm, '  ')}` : ''}`).join('\n'));
  }
  let body = parts.join('\n\n');
  // Keep the closing keyword the commits use (Closes / Part of / Refs …).
  if (!CLOSING_RE.test(body)) {
    for (const b of bodies) {
      const m = b.match(CLOSING_RE);
      if (m) { body = `${body}\n\n${m[0].trim()}`.trim(); break; }
    }
  }
  return {
    title: list[0].subject.trim().slice(0, MAX_TITLE),
    body: withFooter(body),
    draft: !succeeded || !!escalated,
    source: 'commits',
  };
}
