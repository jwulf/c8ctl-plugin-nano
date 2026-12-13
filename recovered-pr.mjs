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
  const norm = normRepoSpec;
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

// Default ports per scheme, dropped when normalising (`github.com:443` == `github.com`).
const DEFAULT_PORTS = { https: '443', http: '80', ssh: '22', git: '9418' };
// Hosts that serve github.com repositories (ssh.github.com is GitHub's SSH-over-443 endpoint).
const GITHUB_HOSTS = new Set(['github.com', 'www.github.com', 'ssh.github.com']);

/**
 * `owner/name` of a github.com repository URL (https or ssh, any host case, with or
 * without an explicit port), else null. A port is accepted only when it is the
 * scheme's default (or 443 for ssh.github.com); any other port is not github.com.
 */
export function githubRepoOfUrl(url) {
  const raw = String(url || '').trim();
  let host; let port = ''; let path; let scheme;
  const u = /^([a-z][a-z0-9+.-]*):\/\/(?:[^@/]+@)?([^/:]+)(?::(\d*))?(\/.*)$/i.exec(raw);
  if (u) {
    [, scheme, host, port = '', path] = u;
    scheme = scheme.toLowerCase();
    if (scheme === 'git+ssh' || scheme === 'ssh+git') scheme = 'ssh';
    if (!(scheme in DEFAULT_PORTS)) return null;
  } else {
    const scp = /^(?:[^@/:]+@)?([^/:]+):(?!\/\/)(.+)$/.exec(raw);
    if (!scp) return null;
    scheme = 'ssh'; host = scp[1]; path = `/${scp[2]}`;
  }
  host = host.toLowerCase().replace(/\.$/, '');
  if (!GITHUB_HOSTS.has(host)) return null;
  if (port !== '' && port !== DEFAULT_PORTS[scheme] && !(host === 'ssh.github.com' && port === '443')) return null;
  const m = /^\/+([^/\s]+)\/([^/\s]+?)(?:\.git)?\/*$/i.exec(path);
  return m ? `${m[1]}/${m[2]}` : null;
}

/** Normalise a repo spec (`owner/name`, `host/owner/name` or a URL) to lowercase `owner/name`. */
function normRepoSpec(r) {
  const s = String(r || '').trim();
  const fromUrl = githubRepoOfUrl(s);
  if (fromUrl) return fromUrl.toLowerCase();
  const hp = /^([^/\s]+?)(?::(\d+))?\/([^/\s]+)\/([^/\s]+?)(?:\.git)?\/*$/i.exec(s);
  if (hp && /\./.test(hp[1])) {
    const host = hp[1].toLowerCase();
    if (!GITHUB_HOSTS.has(host) || (hp[2] && hp[2] !== '443')) return `\u0000foreign:${s.toLowerCase()}`;
    return `${hp[3]}/${hp[4]}`.toLowerCase();
  }
  return s.replace(/\.git$/i, '').replace(/\/+$/, '').toLowerCase();
}

// Issue-linking lines that must survive truncation of a long body.
const REF_LINE_RE = /^\s*(?:(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\b|part of\b|follow[- ]?up\b|refs?\b)[^\n]*#\d+/i;

/**
 * Truncate `body` to at most `max` chars, but never drop an issue-linking line
 * (Closes / Fixes / Resolves / Part of / Follow-up / Refs …): the head is cut and
 * every such line from the cut-off tail is re-appended after a truncation marker.
 */
export function truncateKeepingRefs(body, max = MAX_BODY) {
  const s = String(body || '');
  if (s.length <= max) return s;
  const marker = '\n\n…(truncated)\n\n';
  const lines = s.split(/\r?\n/);
  const refIdx = lines.map((l, i) => (REF_LINE_RE.test(l) ? i : -1)).filter((i) => i >= 0);
  // Budget the head so head + marker + every ref line fits; refs are kept even past `max`.
  const budget = Math.max(0, max - marker.length - refIdx.reduce((n, i) => n + lines[i].trim().length + 1, 0));
  let kept = 0; let pos = 0;
  for (const l of lines) { if (pos + l.length > budget) break; pos += l.length + 1; kept++; }
  const tail = refIdx.filter((i) => i >= kept).map((i) => lines[i].trim()).join('\n');
  return `${lines.slice(0, kept).join('\n').trimEnd()}${marker}${tail}`.trim();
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
    const b = truncateKeepingRefs(String(body || '').trim(), MAX_BODY);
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
