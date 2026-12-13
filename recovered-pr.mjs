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

// `gh pr create` flags that take a value but are not otherwise interpreted here.
const OTHER_VALUE_FLAGS = [['-a', '--assignee'], ['-l', '--label'], ['-m', '--milestone'], ['-p', '--project'], ['-r', '--reviewer'], ['-T', '--template'], [null, '--recover']];

function flagValue(argv, i, short, long) {
  const a = argv[i];
  if (a === short || a === long) return i + 1 < argv.length ? { value: argv[i + 1], next: i + 2 } : null;
  if (a.startsWith(`${long}=`)) return { value: a.slice(long.length + 1), next: i + 1 };
  if (short && a.length > 2 && a.startsWith(short) && !a.startsWith('--')) {
    // pflag: `-t=foo` is the attached form with an `=` separator (value `foo`).
    const v = a.slice(short.length);
    return { value: v.startsWith('=') ? v.slice(1) : v, next: i + 1 };
  }
  return null;
}

// A boolean flag: bare (`--draft`, `-d`) ⇒ true; `--draft=true|false|1|0|yes|no`
// (pflag accepts the explicit form) ⇒ that value; anything else ⇒ null (not this flag).
// Repeated flags keep last-value semantics because the caller overwrites.
function boolFlag(a, short, long) {
  if (a === long || (short && a === short)) return true;
  if (a.startsWith(`${long}=`)) {
    const v = a.slice(long.length + 1).toLowerCase();
    if (['true', '1', 't', 'yes'].includes(v)) return true;
    if (['false', '0', 'f', 'no'].includes(v)) return false;
    return true; // an invalid value makes gh fail; treat it as the bare flag
  }
  return null;
}

/**
 * Does a parsed attempt target THIS job's repository and branch? An attempt that
 * names another repo (`-R`, or the broker-resolved repo) or another head branch
 * must never have its content replayed onto the job's branch. `jobRepo` is
 * `owner/name` (null when unknown ⇒ an attempt naming a repo fails closed).
 */
export function attemptTargetsJob(attempt, { branch, jobRepo = null } = {}) {
  if (!attempt) return false;
  const norm = (r) => String(r || '').trim().replace(/^(?:https?:\/\/)?(?:www\.)?github\.com\//i, '').replace(/\.git$/i, '').replace(/\/+$/, '').toLowerCase();
  for (const r of [attempt.repo, attempt.resolvedRepo]) {
    if (r == null || r === '') continue;
    if (!jobRepo || norm(r) !== norm(jobRepo)) return false;
  }
  if (attempt.head != null && attempt.head !== '') {
    const raw = String(attempt.head);
    let h = raw;
    if (raw.includes(':')) {
      // An owner-qualified head must name the job repository's owner (another fork fails closed).
      const owner = raw.slice(0, raw.indexOf(':')).trim().toLowerCase();
      const jobOwner = jobRepo ? norm(jobRepo).split('/')[0] : '';
      if (!owner || !jobOwner || owner !== jobOwner) return false;
      h = raw.slice(raw.indexOf(':') + 1);
    }
    if (!branch || h !== branch) return false;
  }
  return true;
}

/** `owner/name` of a github.com repository URL (https or ssh), else null. */
export function githubRepoOfUrl(url) {
  const m = /^(?:https?:\/\/(?:[^@/]+@)?github\.com\/|(?:ssh:\/\/)?git@github\.com[:/])([^/\s]+)\/([^/\s]+?)(?:\.git)?\/?$/i.exec(String(url || '').trim());
  return m ? `${m[1]}/${m[2]}` : null;
}

/**
 * Parse a `gh pr create …` argv (with the request's stdin text, which carries a
 * `--body-file -` body or a sandbox body file the shim inlined) into
 * `{ title, body, base, draft, head, repo }`. Returns null when argv is not
 * `pr create`, carries no title, or is a `--dry-run` preview.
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
  const out = { title: null, body: null, base: null, draft: false, head: null, repo: null };
  // A leading -R/--repo (before the command path) also names the target repository.
  for (let j = 0; j < argv.length; j++) {
    const m = flagValue(argv, j, '-R', '--repo');
    if (m) { out.repo = m.value; break; }
    if (!argv[j].startsWith('-')) break;
  }
  let dryRun = false;
  while (i < argv.length) {
    const a = argv[i];
    if (a === '--') break;
    let m;
    if ((m = flagValue(argv, i, '-t', '--title'))) { out.title = m.value; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-b', '--body'))) { out.body = m.value; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-F', '--body-file'))) { out.body = typeof stdinText === 'string' ? stdinText : ''; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-B', '--base'))) { out.base = m.value; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-H', '--head'))) { out.head = m.value; i = m.next; continue; }
    if ((m = flagValue(argv, i, '-R', '--repo'))) { out.repo = m.value; i = m.next; continue; }
    // Other value-taking flags: consume their operand so a value like `--label --draft`
    // is never read as a draft/dry-run flag.
    if (OTHER_VALUE_FLAGS.some(([sh, lo]) => (m = flagValue(argv, i, sh, lo)))) { i = m.next; continue; }
    let b;
    if ((b = boolFlag(a, '-d', '--draft')) !== null) { out.draft = b; i += 1; continue; }
    if ((b = boolFlag(a, null, '--dry-run')) !== null) { dryRun = b; i += 1; continue; }
    i += 1;
  }
  // A dry-run is a preview, never an intent to publish: it is not a recoverable attempt.
  if (dryRun) return null;
  if (typeof out.title !== 'string' || !out.title.trim()) return null;
  return out;
}

const CLOSING_RE = /^\s*(?:(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s+|part of\s+|refs?\s+)(?:[\w.-]+\/[\w.-]+)?#\d+/im;

function reportText(report) {
  if (!report || typeof report !== 'object') return '';
  return typeof report.summary === 'string' ? report.summary.trim() : '';
}

// Report statuses that mean the agent FINISHED its work successfully. Anything
// else — blocked, needs_input, escalated, failed, waiting, unknown, or no report —
// is a non-success outcome and the recovered PR stays a draft.
export const SUCCESS_REPORT_STATUSES = Object.freeze(['opened', 'done', 'completed', 'success', 'succeeded', 'converged', 'addressed', 'merged']);

/**
 * True only when the agent succeeded: the harness exited cleanly (`harnessOk`
 * not false — a crash, timeout or kill is unfinished) AND its report carries a
 * success status. A missing/unparsable report is unfinished, never success.
 */
export function agentSucceeded(report, { harnessOk = true } = {}) {
  if (harnessOk === false) return false;
  if (!report || typeof report !== 'object') return false;
  const status = typeof report.status === 'string' ? report.status.trim().toLowerCase() : '';
  return SUCCESS_REPORT_STATUSES.includes(status);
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
export function buildRecoveredPrContent({ attempt = null, commits = [], report = null, succeeded = false } = {}) {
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
