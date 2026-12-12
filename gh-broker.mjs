// Issue #433: `gh` broker — agents use `gh` without any credential in the sandbox.
//
// The job sandbox (nano-coder #339 read confinement) makes `~/.config/gh` and
// friends unreadable, which is correct: code under test must never see the
// operator's token. So the worker puts a credential-less `gh` SHIM first on the
// harness PATH. The shim forwards argv + stdin + cwd over a per-job unix socket
// (inside the job's private TMPDIR, which every sandbox already lets the job
// write/connect to) to the WORKER (supervisor side), which evaluates a policy and
// — only when allowed — runs the real `gh` with the host's credentials, streaming
// stdout/stderr/exit code back. Every call is audit-logged.
//
//   evaluateGhPolicy  — pure policy kernel (argv + job scope → allow/deny + reason)
//   startGhBroker     — the per-job socket server (impure; spawns the real gh)
//   installGhShim     — writes `<binDir>/gh` (+ the node client) for one job
//
// `git push` is brokered over the same socket (issue #438): a `git` shim forwards
// only `push` to `evaluatePushPolicy`; the push runs on the host through the same
// implementation finalizeGit uses. No git credential helper ever enters the sandbox.
import { createServer, connect } from 'node:net';
import { spawn, execFile, execFileSync, spawnSync } from 'node:child_process';
import { chmodSync, copyFileSync, mkdirSync, rmSync, writeFileSync, realpathSync, accessSync, statSync, constants as fsConstants } from 'node:fs';
import { dirname, join, resolve, sep, delimiter, isAbsolute } from 'node:path';
import { fileURLToPath } from 'node:url';

export const GH_BROKER_SOCKET_ENV = 'NANO_GH_BROKER_SOCK';
export const GH_BROKER_ENABLE_ENV = 'NANO_GH_BROKER';
export const SUPERVISOR_OWNS = 'the nano supervisor owns this action; it is not available to agents (this is expected — do not escalate it)';

// ── repo scope helpers ──────────────────────────────────────────────────────

/** Normalise `owner/repo`, `github.com/owner/repo`, `https://github.com/owner/repo(.git)`, `git@github.com:o/r.git` → `owner/repo` (lowercase); null when foreign host/unparseable. */
export function normalizeRepo(value) {
  if (typeof value !== 'string') return null;
  let s = value.trim();
  if (!s) return null;
  const ssh = /^(?:ssh:\/\/)?git@([^:/]+)[:/](.+)$/.exec(s);
  if (ssh) { if (ssh[1].toLowerCase() !== 'github.com') return null; s = ssh[2]; }
  else if (/^[a-z]+:\/\//i.test(s)) {
    let u; try { u = new URL(s); } catch { return null; }
    if (u.hostname.toLowerCase() !== 'github.com') return null;
    s = u.pathname;
  } else if (/^[^/]+\.[^/]+\//.test(s)) {
    // HOST/OWNER/REPO (gh accepts it in -R)
    const [host, ...rest] = s.split('/');
    if (host.toLowerCase() !== 'github.com') return null;
    s = rest.join('/');
  }
  s = s.replace(/^\/+|\/+$/g, '').replace(/\.git$/i, '');
  const parts = s.split('/');
  if (parts.length !== 2 || !parts.every((p) => /^[A-Za-z0-9_.-]+$/.test(p)) || parts.some((p) => p === '.' || p === '..')) return null;
  return `${parts[0]}/${parts[1]}`.toLowerCase();
}

/** Git destination → github.com repo ONLY for a network remote (scheme URL or scp-style `user@host:path`).
 * A bare `owner/repo` or `github.com/o/r` is a filesystem path to git, never a GitHub repo. */
export function normalizeGitRemoteRepo(value) {
  if (typeof value !== 'string') return null;
  const s = value.trim();
  if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(s) && !/^[^/@:]+@[^/:]+:/.test(s)) return null;
  return normalizeRepo(s);
}

/** Build the job scope: { repos: Set<owner/repo>, branches: string[], primary }. */
export function buildGhScope({ primaryUrl = null, repoUrls = [], branches = [] } = {}) {
  const repos = new Set();
  // The working repo comes ONLY from repository.url; extra repos are read/comment scope.
  const primary = typeof primaryUrl === 'string' ? normalizeRepo(primaryUrl) : null;
  if (primary) repos.add(primary);
  for (const r of repoUrls) { const n = normalizeRepo(r); if (n) repos.add(n); }
  const br = [...new Set(branches.filter((b) => typeof b === 'string' && b.trim()).map((b) => b.trim()))];
  return { repos, branches: br, primary };
}

// ── argv parsing ────────────────────────────────────────────────────────────

// Flags that take a value, per command (so positionals can be told from values).
const VALUE_FLAGS = {
  common: ['-R', '--repo', '--hostname', '-q', '--jq', '-t', '--template', '--json'],
  'issue view': [],
  'issue list': ['-a', '--assignee', '-A', '--author', '-l', '--label', '-L', '--limit', '--mention', '-m', '--milestone', '-S', '--search', '-s', '--state', '--app'],
  'issue comment': ['-b', '--body', '-F', '--body-file'],
  'pr view': [],
  'pr diff': ['--color'],
  'pr checks': ['-i', '--interval'],
  'pr list': ['-a', '--assignee', '-A', '--author', '-B', '--base', '-H', '--head', '-l', '--label', '-L', '--limit', '-S', '--search', '-s', '--state', '--app'],
  'pr comment': ['-b', '--body', '-F', '--body-file'],
  'pr review': ['-b', '--body', '-F', '--body-file'],
  'pr create': ['-a', '--assignee', '-B', '--base', '-b', '--body', '-F', '--body-file', '-H', '--head', '-l', '--label', '-m', '--milestone', '-p', '--project', '-r', '--reviewer', '-T', '--template', '-t', '--title'],
  'pr edit': ['--add-assignee', '--add-label', '--add-project', '--add-reviewer', '-B', '--base', '-b', '--body', '-F', '--body-file', '-m', '--milestone', '--remove-assignee', '--remove-label', '--remove-project', '--remove-reviewer', '-t', '--title'],
  'run view': ['-a', '--attempt', '-j', '--job'],
  'run list': ['-b', '--branch', '-c', '--commit', '--created', '-e', '--event', '-L', '--limit', '-s', '--status', '-u', '--user', '-w', '--workflow'],
  'run watch': ['-i', '--interval'],
  'search issues': ['--app', '--assignee', '--author', '--closed', '--commenter', '--created', '--interactions', '--involves', '--label', '--language', '-L', '--limit', '--match', '--mentions', '--milestone', '--comments', '--order', '--owner', '--project', '--reactions', '-R', '--repo', '--sort', '--state', '--team-mentions', '--updated', '--visibility'],
  'search prs': ['--app', '--assignee', '--author', '-B', '--base', '--checks', '--closed', '--commenter', '--created', '-H', '--head', '--interactions', '--involves', '--label', '--language', '-L', '--limit', '--match', '--mentions', '--merged-at', '--milestone', '--comments', '--order', '--owner', '--project', '--reactions', '-R', '--repo', '--review', '--review-requested', '--reviewed-by', '--sort', '--state', '--team-mentions', '--updated', '--visibility'],
  'search commits': ['--author', '--author-date', '--author-email', '--author-name', '--committer', '--committer-date', '--committer-email', '--committer-name', '--hash', '-L', '--limit', '--order', '--owner', '--parent', '-R', '--repo', '--sort', '--tree', '--visibility'],
  'search code': ['--extension', '--filename', '--language', '-L', '--limit', '--match', '--owner', '-R', '--repo', '--size'],
  api: ['-X', '--method', '-f', '--raw-field', '-F', '--field', '-H', '--header', '--input', '--cache', '-p', '--preview'],
};

const own = (obj, k) => (typeof k === 'string' && Object.hasOwn(obj, k) ? obj[k] : undefined);

const ALLOWED = {
  issue: { view: 'read', list: 'read', comment: 'write' },
  pr: { view: 'read', diff: 'read', checks: 'read', list: 'read', comment: 'write', review: 'write', create: 'write', edit: 'write' },
  run: { view: 'read', list: 'read', watch: 'read' },
  search: { issues: 'read', prs: 'read', commits: 'read', code: 'read' },
};
const ALWAYS_DENIED = new Set(['auth', 'secret', 'variable', 'ssh-key', 'gpg-key', 'release', 'workflow', 'extension', 'ext', 'alias', 'config', 'codespace', 'cs', 'gist', 'attestation', 'cache', 'ruleset', 'org', 'project', 'label', 'repo', 'browse', 'status', 'copilot', 'agent-task']);

/**
 * Split argv into { flags: [{name, value, raw[]}], positionals, items } using a value-flag table.
 * `items` keeps the original order ({flag} | {pos, raw}) so argv can be rebuilt value-aware.
 * Short clusters are walked like gh/pflag does: boolean shorts until the first value-taking
 * one, which consumes the rest of the token (or the next token) as its value.
 */
export function parseArgs(tokens, valueFlags) {
  const vf = new Set(valueFlags);
  const flags = []; const positionals = []; const items = [];
  const addFlag = (f) => { flags.push(f); items.push({ flag: f, raw: f.raw }); };
  for (let i = 0; i < tokens.length; i++) {
    const t = tokens[i];
    if (t === '--') { const rest = tokens.slice(i + 1); positionals.push(...rest); items.push({ pos: true, raw: tokens.slice(i) }); break; }
    if (t.startsWith('--')) {
      const eq = t.indexOf('=');
      if (eq > 0) { addFlag({ name: t.slice(0, eq), value: t.slice(eq + 1), raw: [t] }); continue; }
      if (vf.has(t)) { addFlag({ name: t, value: tokens[i + 1], raw: tokens.slice(i, i + 2) }); i++; continue; }
      addFlag({ name: t, value: true, raw: [t] }); continue;
    }
    if (t.startsWith('-') && t.length > 1) {
      const chars = t.slice(1);
      for (let j = 0; j < chars.length; j++) {
        const name = `-${chars[j]}`;
        if (vf.has(name)) {
          const attached = chars.slice(j + 1);
          if (attached.length) addFlag({ name, value: attached.replace(/^=/, ''), raw: [`${name}${attached}`] });
          else { addFlag({ name, value: tokens[i + 1], raw: tokens.slice(i + 1, i + 2).length ? [name, tokens[i + 1]] : [name] }); i++; }
          break;
        }
        addFlag({ name, value: true, raw: [name] });
      }
      continue;
    }
    positionals.push(t); items.push({ pos: true, raw: [t] });
  }
  // A value flag with no operand (end of argv) is a parse error in gh, and rebuilding argv
  // around it would let gh consume a broker-inserted flag (e.g. `--repo`) as its value.
  const missingOperand = flags.find((f) => f.value === undefined)?.name ?? null;
  return { flags, positionals, items, missingOperand };
}

const MISSING_OPERAND_DENY = (name) => `flag ${name} needs an argument`;

const flagValues = (flags, ...names) => flags.filter((f) => names.includes(f.name)).map((f) => f.value);
const hasFlag = (flags, ...names) => flags.some((f) => names.includes(f.name));

const JQ_DENY = '-q/--jq is not available through the broker (gh jq can read the credentialed environment); pipe the output to jq instead';
const ATTACH_DENY = 'attachments are not available through the broker (the file would be opened on the host)';
const deny = (reason, extra = {}) => ({ allow: false, reason, ...extra });

/** File references the WORKER would resolve on the host (sandbox bypass) — only stdin (`-`) is allowed; the shim inlines real files first. */
function hostFileRefs(flags) {
  for (const f of flags) {
    // gh's jq evaluator exposes the process env (`env.GH_TOKEN`): never on a credentialed route.
    if (f.name === '-q' || f.name === '--jq') return `JQ:${f.name}`;
    // Attachments are opened by the host gh (a sandbox symlink could point at host credentials).
    if (/attach/i.test(f.name)) return `ATTACH:${f.name}`;
    if (['-F', '--body-file', '--input'].includes(f.name) && f.value !== '-') return `${f.name} ${f.value}`;
  }
  return null;
}

/** Search text that could widen a repo-scoped query (GitHub ORs extra repo qualifiers; grouping escapes gh's wrapping). */
function searchQueryProblem(queries) {
  if (queries.some((q) => /[()]/.test(q))) return 'search grouping syntax ( ) is not allowed through the broker';
  if (queries.some((q) => /(^|[\s"'+-])(repo|org|user|owner):/i.test(q))) return 'search qualifiers repo:/org:/user: are not allowed; use --repo';
  return null;
}

/**
 * Pure policy kernel.
 *   argv     — the agent's gh argv (without `gh`)
 *   scope    — buildGhScope(...)
 *   ctx      — { env: { GH_REPO, GH_HOST } forwarded by the shim, cwdRepos: string[] (all remotes of the agent cwd, normalised), cwdBranch }
 * Returns { allow, reason, kind, repo, argv (to execute), needsPrHeadCheck? }.
 */
export function evaluateGhPolicy(argv, scope, ctx = {}) {
  if (!Array.isArray(argv) || argv.some((a) => typeof a !== 'string')) return deny('malformed argv');
  const env = ctx.env || {};
  if (env.GH_HOST && String(env.GH_HOST).toLowerCase() !== 'github.com') return deny(`GH_HOST=${env.GH_HOST}: only github.com is brokered`);
  if (argv.length === 0) return deny('no command');
  const [cmd, sub, ...rest0] = argv;
  if (cmd === '--version' || cmd === 'version') return { allow: true, kind: 'read', reason: 'version', repo: null, argv: ['--version'] };
  if (cmd === 'help' || cmd === '--help' || cmd === '-h') return { allow: true, kind: 'read', reason: 'help', repo: null, argv: ['--help'] }; // fixed: never forward trailing args
  if (cmd.startsWith('-')) return deny(`global flag ${cmd} before the command is not supported by the broker; put the command first`);
  if (ALWAYS_DENIED.has(cmd)) return deny(`gh ${cmd}: ${SUPERVISOR_OWNS}`);
  if (cmd === 'api') return evaluateApi(argv.slice(1), scope, ctx);
  const table = own(ALLOWED, cmd);
  if (!table) return deny(`gh ${cmd}: not in the broker allowlist (aliases and extensions are not brokered)`);
  if (sub === 'merge' && cmd === 'pr') return deny(`gh pr merge: ${SUPERVISOR_OWNS} (the PR gate merges)`);
  const kind = own(table, sub);
  if (!kind) return deny(`gh ${cmd} ${sub ?? ''}`.trim() + `: not in the broker allowlist${cmd === 'pr' || cmd === 'issue' ? ` (${SUPERVISOR_OWNS})` : ''}`);
  const key = `${cmd} ${sub}`;
  const { flags, positionals, items, missingOperand } = parseArgs(rest0, [...VALUE_FLAGS.common, ...(own(VALUE_FLAGS, key) || [])]);
  if (missingOperand) return deny(MISSING_OPERAND_DENY(missingOperand));
  for (const h of flagValues(flags, '--hostname')) if (String(h).toLowerCase() !== 'github.com') return deny(`--hostname ${h}: only github.com is brokered`);
  // -w/-e are --web/--editor only where they are boolean (run list: --workflow/--event take values).
  if (hasFlag(flags, '--web', '--editor') || flags.some((f) => (f.name === '-w' || f.name === '-e') && f.value === true)) return deny('interactive/browser flags (--web/--editor) are not available through the broker');
  // --delete-last/--edit-last act on the AUTHENTICATED user's (the operator's) existing comment.
  if (sub === 'comment' && hasFlag(flags, '--delete-last', '--edit-last', '--create-if-none')) return deny(`gh ${cmd} comment --delete-last/--edit-last: would modify the operator's existing comments (${SUPERVISOR_OWNS})`);
  const fileRef = hostFileRefs(flags);
  if (fileRef && fileRef.startsWith('JQ:')) return deny(JQ_DENY);
  if (fileRef && fileRef.startsWith('ATTACH:')) return deny(ATTACH_DENY);
  if (fileRef) return deny(`${fileRef}: file arguments must be piped on stdin ('-'); the shim inlines readable files automatically`);

  // ── repo resolution ──
  let repo;
  if (cmd === 'search') {
    const repoVals = flagValues(flags, '-R', '--repo');
    if (repoVals.length === 0) return deny(`gh search ${sub}: pass --repo <owner/repo> (search is scoped to the job's repositories)`);
    const checked = [];
    for (const r of repoVals) {
      // gh parses --repo as a comma-separated list: check EVERY element, then forward only the
      // checked canonical names (never the raw value, whose URL/query could smuggle another repo).
      for (const part of String(r).split(',')) {
        const n = normalizeRepo(part.trim());
        if (!n || !scope.repos.has(n)) return deny(`repo ${r} is outside this job's scope (${[...scope.repos].join(', ') || 'none'})`);
        if (!checked.includes(n)) checked.push(n);
      }
    }
    if (hasFlag(flags, '--owner')) return deny('gh search --owner widens the scope beyond the job repositories');
    // Grouping syntax can break gh's keyword wrapping and escape the repo restriction.
    const bad = searchQueryProblem(positionals);
    if (bad) return deny(bad);
    // Checked repo flags are inserted BEFORE any `--` terminator (insertFlags): after it gh
    // would read them as query text, i.e. an unscoped search.
    const rebuilt = [cmd, sub];
    for (const it of items) { if (it.flag && (it.flag.name === '-R' || it.flag.name === '--repo')) continue; rebuilt.push(...it.raw); }
    return { allow: true, kind, reason: `${key} in scope`, repo: checked[0], argv: insertFlags(rebuilt, checked.flatMap((n) => ['--repo', n])).argv };
  }
  // issue/pr list -S/--search reach the same search API: same qualifier/grouping guard.
  { const bad = searchQueryProblem(flagValues(flags, '-S', '--search').map(String)); if (bad) return deny(bad); }
  const repoVals = flagValues(flags, '-R', '--repo');
  if (repoVals.length > 1) return deny('multiple --repo flags');
  const explicit = repoVals[0] ?? env.GH_REPO;
  if (explicit !== undefined && explicit !== null && explicit !== '') {
    repo = normalizeRepo(String(explicit));
    if (!repo || !scope.repos.has(repo)) return deny(`repo ${explicit} is outside this job's scope (${[...scope.repos].join(', ') || 'none'})`);
  } else {
    const remotes = (ctx.cwdRepos || []).filter(Boolean);
    if (remotes.length === 0) return deny('cannot determine the repository from the current directory; pass -R <owner/repo>');
    const bad = remotes.find((r) => !scope.repos.has(r));
    if (bad) return deny(`the current directory has a remote outside this job's scope (${bad}); pass -R <owner/repo> explicitly`);
    repo = remotes[0];
  }
  // Always execute with an explicit -R (strip the agent's own repo flags, value-aware) so
  // the real gh can never resolve a different repo than the one we checked. URL selectors
  // carry their own repo (gh gives it precedence over -R): validate + rewrite to a number.
  const rewritten = [];
  let selIndex = -1;
  for (const it of items) {
    if (it.flag) { if (it.flag.name === '-R' || it.flag.name === '--repo') continue; rewritten.push(...it.raw); continue; }
    if (selIndex < 0 && it.raw[0] !== '--') selIndex = 2 + rewritten.length;
    else if (selIndex < 0 && it.raw.length > 1) selIndex = 2 + rewritten.length + 1;
    const conv = it.raw.map((p) => (p === '--' ? p : urlSelector(p)));
    const bad = conv.find((c) => c && c.error);
    if (bad) return deny(bad.error);
    const badRepo = conv.find((c) => c && typeof c === 'object' && c.repo !== repo);
    if (badRepo) return deny(`selector ${badRepo.raw} names a repository outside the checked one (${repo})`);
    rewritten.push(...conv.map((c, k) => (c && typeof c === 'object' ? c.number : it.raw[k])));
  }
  const selPositionals = positionals.map((p) => { const c = urlSelector(p); return c && typeof c === 'object' ? c.number : p; });
  // Broker-added flags are inserted BEFORE any `--` terminator (after it gh reads them as
  // positionals): shift the selector index when it sits past the insertion point.
  const ins = insertFlags([cmd, sub, ...rewritten], ['-R', repo]);
  let out = ins.argv;
  if (selIndex >= ins.at) selIndex += 2;
  const selectorCmds = new Set(['pr view', 'pr diff', 'pr checks', 'pr comment', 'pr review', 'pr edit']);
  if (selectorCmds.has(key) && positionals.length === 0) {
    // `-R` makes gh require an explicit selector; default to the agent's branch.
    if (!ctx.cwdBranch) return deny(`gh ${key}: pass a PR number/branch (cannot infer it from the current directory)`);
    out = insertFlags([cmd, sub, ctx.cwdBranch, ...rewritten], ['-R', repo]).argv;
    selIndex = 2;
  }
  if (key === 'pr review') {
    if (hasFlag(flags, '-a', '--approve', '-r', '--request-changes')) return deny(`gh pr review --approve/--request-changes: ${SUPERVISOR_OWNS}; use --comment`);
    if (!hasFlag(flags, '-c', '--comment')) return deny('gh pr review: only --comment reviews are brokered');
  }
  // PR writes are pinned to the job's WORKING repository (repository.url): a same-named
  // branch in another scoped repo (task.repos / variables.repo) is not this job's branch.
  if ((key === 'pr create' || key === 'pr edit') && (!scope.primary || repo !== scope.primary)) {
    return deny(`gh ${key}: PR writes are limited to the job's working repository (${scope.primary || 'none'}), not ${repo}`);
  }
  if (key === 'pr create') {
    if (scope.branches.length === 0) return deny(`gh pr create: this job has no known working branch; ${SUPERVISOR_OWNS}`);
    const heads = flagValues(flags, '-H', '--head');
    let head = heads.length ? String(heads[heads.length - 1]) : ctx.cwdBranch;
    if (head && head.includes(':')) return deny(`gh pr create: owner-qualified head '${head}' is not brokered (its fork/owner cannot be verified); use the bare branch name`);
    if (!head || !scope.branches.includes(head)) return deny(`gh pr create: head '${head || '(unknown)'}' is not this job's branch (${scope.branches.join(', ')})`);
    if (!heads.length) out = insertFlags(out, ['--head', head]).argv;
    // The real gh runs from a neutral cwd (BROKER_EXEC_CWD), so it cannot derive a title/body
    // from local commits: refuse --fill* and require an explicit title and body up front.
    if (hasFlag(flags, '-f', '--fill', '--fill-first', '--fill-verbose')) return deny('gh pr create: --fill/--fill-first/--fill-verbose are not brokered (the broker cannot read your local commits); pass --title and --body');
    if (!hasFlag(flags, '-t', '--title') || !hasFlag(flags, '-b', '--body', '-F', '--body-file')) return deny('gh pr create: pass both --title and --body (--body-file) explicitly; defaults computed from local commits are not brokered');
  }
  if (key === 'pr edit') {
    if (scope.branches.length === 0) return deny(`gh pr edit: this job has no known working branch; ${SUPERVISOR_OWNS}`);
    const sel = selPositionals[0] ?? ctx.cwdBranch;
    // Both a branch and a number selector are resolved by the broker, which checks the PR's
    // head repository AND branch (a fork PR can share the branch name) and then pins the
    // executed argv to the verified PR number.
    if (sel && (scope.branches.includes(sel) || /^#?\d+$/.test(sel)) && selIndex >= 2) {
      const selector = /^#?\d+$/.test(sel) ? /(\d+)$/.exec(sel)[1] : sel;
      return { allow: true, kind, reason: 'pr edit (head verified by broker)', repo, argv: out, needsPrHeadCheck: { number: selector, branches: scope.branches, selIndex } };
    }
    return deny(`gh pr edit: '${sel ?? '(none)'}' is not this job's PR/branch (${scope.branches.join(', ')})`);
  }
  return { allow: true, kind, reason: `${key} in scope`, repo, argv: out };
}

/**
 * Insert broker-added flags before the first `--` terminator of a rebuilt argv (argv[0..1] are
 * cmd/sub), else append. A `--` consumed as a value flag's operand is not a terminator.
 * Returns { argv, at } (the insertion index).
 */
export function insertFlags(argv, add) {
  const vf = new Set([...VALUE_FLAGS.common, ...(VALUE_FLAGS[`${argv[0]} ${argv[1]}`] || [])]);
  let at = argv.length;
  for (let i = 2; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--') { at = i; break; }
    if (vf.has(a)) i++; // `--flag value` / `-f value` (attached/`=` forms are one token)
  }
  return { argv: [...argv.slice(0, at), ...add, ...argv.slice(at)], at };
}

/**
 * A positional that is a URL selector → { repo, number, raw } (gh resolves the repo from it,
 * ignoring -R), { error } for any other URL shape, null for non-URL positionals.
 */
function urlSelector(p) {
  if (typeof p !== 'string' || !/^[a-z][a-z0-9+.-]*:\/\/|^(www\.)?github\.com\//i.test(p)) return null;
  let u; try { u = new URL(/:\/\//.test(p) ? p : `https://${p}`); } catch { return { error: `selector ${p}: unparseable URL` }; }
  if (!/^https?:$/.test(u.protocol) || !/^(www\.)?github\.com$/i.test(u.hostname)) return { error: `selector ${p}: only github.com URLs are brokered` };
  const m = /^\/([^/]+)\/([^/]+)\/(?:issues|pull)\/(\d+)(?:\/.*)?$/.exec(u.pathname);
  if (!m) return { error: `selector ${p}: only .../issues/<n> or .../pull/<n> URLs are brokered; pass the number` };
  const repo = normalizeRepo(`${m[1]}/${m[2]}`);
  if (!repo) return { error: `selector ${p}: unparseable repository` };
  return { repo, number: m[3], raw: p };
}

const API_WRITE_ALLOW = [
  /^repos\/[^/]+\/[^/]+\/issues\/\d+\/comments$/,
  /^repos\/[^/]+\/[^/]+\/pulls\/\d+\/comments$/,
  /^repos\/[^/]+\/[^/]+\/pulls\/\d+\/comments\/\d+\/replies$/,
  /^repos\/[^/]+\/[^/]+\/pulls\/\d+\/reviews$/,
];

function evaluateApi(tokens, scope, ctx) {
  const { flags, positionals, missingOperand } = parseArgs(tokens, [...VALUE_FLAGS.common, ...VALUE_FLAGS.api]);
  if (missingOperand) return deny(MISSING_OPERAND_DENY(missingOperand));
  for (const h of flagValues(flags, '--hostname')) if (String(h).toLowerCase() !== 'github.com') return deny(`--hostname ${h}: only github.com is brokered`);
  if (positionals.length !== 1) return deny('gh api: exactly one endpoint is required');
  const apiRef = hostFileRefs(flags.filter((f) => f.name !== '-F'));
  if (apiRef && apiRef.startsWith('JQ:')) return deny(JQ_DENY);
  if (apiRef && apiRef.startsWith('ATTACH:')) return deny(ATTACH_DENY);
  for (const h of flagValues(flags, '-H', '--header')) if (/^\s*x-http-method-override\s*:/i.test(String(h))) return deny('gh api: X-HTTP-Method-Override is not allowed');
  if (hasFlag(flags, '--input') && flagValues(flags, '--input').some((v) => v !== '-')) return deny('gh api --input: pipe the body on stdin (--input -)');
  const fields = [...flagValues(flags, '-f', '--raw-field').map((v) => ({ v: String(v), typed: false })), ...flagValues(flags, '-F', '--field').map((v) => ({ v: String(v), typed: true }))];
  for (const f of fields) if (f.typed && /^[^=]*=@/.test(f.v) && !/^[^=]*=@-$/.test(f.v)) return deny(`gh api -F ${f.v}: @file references are resolved on the host; inline the value or use @-`);
  const methods = flagValues(flags, '-X', '--method').map((m) => String(m).toUpperCase());
  const method = methods.length ? methods[methods.length - 1] : (fields.length || hasFlag(flags, '--input') ? 'POST' : 'GET');
  let endpoint = String(positionals[0]);
  if (/^https?:\/\//i.test(endpoint)) {
    let u; try { u = new URL(endpoint); } catch { return deny('gh api: bad URL'); }
    if (u.hostname.toLowerCase() !== 'api.github.com') return deny(`gh api: host ${u.hostname} is not brokered`);
    endpoint = u.pathname + u.search;
  }
  endpoint = endpoint.replace(/^\/+/, '');
  // gh resolves {owner}/{repo} from the repo context; we substitute ours.
  let ctxRepo = null;
  if (/\{(owner|repo|branch)\}/.test(endpoint)) {
    const r = ctx.env?.GH_REPO ? normalizeRepo(String(ctx.env.GH_REPO)) : (ctx.cwdRepos || [])[0];
    if (!r || !scope.repos.has(r)) return deny('gh api: cannot resolve {owner}/{repo} to an in-scope repository; spell the path out');
    ctxRepo = r;
    const [o, n] = r.split('/');
    endpoint = endpoint.replace(/\{owner\}/g, o).replace(/\{repo\}/g, n);
    if (endpoint.includes('{branch}')) { if (!ctx.cwdBranch) return deny('gh api: cannot resolve {branch}'); endpoint = endpoint.replace(/\{branch\}/g, encodeURIComponent(ctx.cwdBranch)); }
  }
  const path = endpoint.split('?')[0];
  let decoded; try { decoded = decodeURIComponent(path); } catch { return deny('gh api: bad endpoint encoding'); }
  if (decoded.split('/').some((seg) => seg === '..' || seg === '.') || decoded.includes('\\')) return deny('gh api: path traversal is not allowed');
  const rest = stripApiFlagsForExec(tokens, positionals[0], endpoint);
  if (path === 'graphql') {
    if (methods.length && methods.some((m) => m !== 'POST')) return deny('gh api graphql: method override is not allowed');
    const q = fields.filter((f) => /^query=/.test(f.v));
    if (q.length !== 1) return deny('gh api graphql: exactly one inline query= field is required');
    if (q[0].typed && /^query=@/.test(q[0].v)) return deny('gh api graphql: the query must be inline (no @file)');
    if (hasFlag(flags, '--input')) return deny('gh api graphql: --input is not allowed (mutations cannot be verified)');
    // Conservative: scan the ORIGINAL document (no comment stripping, which a string or
    // CR-terminated comment could defeat). Any occurrence of the keywords is refused.
    const body = q[0].v.slice('query='.length);
    if (/mutation|subscription/i.test(body)) {
      // Issue #441: the one mutation agents may run is resolving a review thread on their
      // own PR. The document must match the strict shape below; the broker then checks the
      // thread's PR (repository, head repository and branch) before running it.
      const threadId = parseResolveReviewThread(body, fields);
      if (!threadId) return deny(`gh api graphql mutations: ${SUPERVISOR_OWNS} (only \`mutation { resolveReviewThread(input: {threadId: "PRRT_…"}) { thread { isResolved } } }\` on this job's PR is brokered)`);
      if (!scope.primary || scope.branches.length === 0) return deny(`gh api graphql resolveReviewThread: this job has no known working branch; ${SUPERVISOR_OWNS}`);
      return { allow: true, kind: 'write', reason: 'resolveReviewThread (thread PR verified by broker)', repo: scope.primary, argv: ['api', ...rest], needsThreadCheck: { threadId, branches: scope.branches } };
    }
    return { allow: true, kind: 'read', reason: 'graphql query', repo: null, argv: ['api', ...rest] };
  }
  const m = /^repos\/([^/]+)\/([^/]+)(\/|$)/.exec(path);
  const repo = m ? normalizeRepo(`${m[1]}/${m[2]}`) : null;
  if (!repo) return deny(`gh api ${path}: only repos/<owner>/<repo>/… endpoints of this job's repositories are brokered`);
  if (!scope.repos.has(repo)) return deny(`gh api: repo ${repo} is outside this job's scope (${[...scope.repos].join(', ') || 'none'})`);
  if (method === 'GET' || method === 'HEAD') return { allow: true, kind: 'read', reason: 'api GET in scope', repo: repo || ctxRepo, argv: ['api', ...rest] };
  if (method === 'POST' && API_WRITE_ALLOW.some((re) => re.test(path))) {
    if (/\/reviews$/.test(path)) {
      // --input would replace the request body (fields then go to the query string).
      if (hasFlag(flags, '--input')) return deny(`gh api reviews: --input is not allowed (the review event cannot be verified; ${SUPERVISOR_OWNS})`);
      const ev = fields.filter((f) => /^event=/.test(f.v));
      if (ev.length !== 1 || ev[0].v !== 'event=COMMENT') return deny(`gh api reviews: only event=COMMENT reviews are brokered (${SUPERVISOR_OWNS})`);
    }
    return { allow: true, kind: 'write', reason: 'api allowlisted write', repo, argv: ['api', ...rest] };
  }
  return deny(`gh api ${method} ${path}: ${SUPERVISOR_OWNS}`);
}

// Issue #441: `resolveReviewThread` is the only brokered GraphQL mutation. The document is
// matched whole: one optional operation name, at most one `$var: ID!`, a single top-level
// `resolveReviewThread(input: {threadId: …})` field, and a selection of plain field names and
// braces only (no arguments, aliases, fragments, directives, strings or comments), so no
// second top-level mutation can hide in it.
const RESOLVE_THREAD_RE = /^\s*mutation(?:\s+[A-Za-z_]\w*)?(?:\s*\(\s*\$([A-Za-z_]\w*)\s*:\s*ID!\s*\))?\s*\{\s*resolveReviewThread\s*\(\s*input\s*:\s*\{\s*threadId\s*:\s*(?:"([^"\\]*)"|\$([A-Za-z_]\w*))\s*\}\s*\)\s*(\{[\sA-Za-z0-9_{}]*\})\s*\}\s*$/;
const RESOLVE_THREAD_MAX_CHARS = 4096;
const THREAD_ID_RE = /^PRRT_[A-Za-z0-9_-]{1,200}$/;

/** The thread id of a brokerable `resolveReviewThread` mutation (issue #441), or null. `fields` are the -f/-F values. */
export function parseResolveReviewThread(body, fields) {
  // Bound the input: a legitimate resolve mutation is tiny, and capping it keeps any
  // residual regex backtracking on a hostile body bounded (the parse runs synchronously).
  const text = String(body);
  if (text.length > RESOLVE_THREAD_MAX_CHARS) return null;
  const m = RESOLVE_THREAD_RE.exec(text);
  if (!m) return null;
  const [, declared, literal, used, selection] = m;
  // The selection's braces must balance and only close at its end.
  let depth = 0;
  for (let i = 0; i < selection.length; i++) {
    if (selection[i] === '{') depth++;
    else if (selection[i] === '}' && --depth === 0 && i !== selection.length - 1) return null;
  }
  if (depth !== 0 || !/[A-Za-z_]/.test(selection)) return null;
  const others = fields.filter((f) => !/^query=/.test(f.v));
  if (literal !== undefined) {
    if (declared || others.length) return null;
    return THREAD_ID_RE.test(literal) ? literal : null;
  }
  if (!declared || used !== declared || others.length !== 1) return null;
  const eq = others[0].v.indexOf('=');
  if (others[0].v.slice(0, eq) !== declared) return null;
  const id = others[0].v.slice(eq + 1);
  return THREAD_ID_RE.test(id) ? id : null;
}

function stripApiFlagsForExec(tokens, rawEndpoint, endpoint) {
  const i = tokens.indexOf(rawEndpoint);
  const out = [...tokens];
  if (i >= 0) out[i] = endpoint;
  return out;
}

/**
 * Shim-side rewrite (value-aware, shared parser): file flags (`issue`/`pr` -F/--body-file,
 * `api --input`) become `-` and the named file is returned so the shim reads it in the sandbox.
 */
export function shimRewriteFiles(argv) {
  const cmd = argv[0];
  const fileFlags = cmd === 'api' ? ['--input'] : (cmd === 'issue' || cmd === 'pr') ? ['-F', '--body-file'] : [];
  if (!fileFlags.length) return { argv: [...argv], file: null, stdin: false };
  const head = cmd === 'api' ? 1 : 2;
  const key = cmd === 'api' ? 'api' : `${cmd} ${argv[1]}`;
  const { items } = parseArgs(argv.slice(head), [...VALUE_FLAGS.common, ...(own(VALUE_FLAGS, key) || [])]);
  const out = argv.slice(0, head);
  let file = null;
  // Every argument that consumes the single stdin stream: a real file (inlined as
  // stdin), an explicit `-`, or an api `-F k=@-` field. More than one is ambiguous.
  let consumers = 0;
  let stdin = false;
  for (const it of items) {
    if (it.flag && fileFlags.includes(it.flag.name) && typeof it.flag.value === 'string') {
      consumers++;
      if (it.flag.value === '-') stdin = true;
      else file = it.flag.value;
      out.push(it.flag.name, '-');
      continue;
    }
    if (cmd === 'api' && it.flag && (it.flag.name === '-F' || it.flag.name === '--field') && typeof it.flag.value === 'string' && /=@-$/.test(it.flag.value)) {
      consumers++; stdin = true;
    }
    out.push(...it.raw);
  }
  if (consumers > 1) return { error: 'only one file/stdin argument is supported' };
  return { argv: out, file, stdin: stdin && file === null };
}

// ── shim-side preparation (issue #443) ──────────────────────────────────────
// Agents use `--jq`, `@file` and implicit repos by habit; each broker DENY costs a
// turn. The shim handles them INSIDE the sandbox without weakening the broker:
// output filters are applied locally to output that is already in the sandbox,
// files are read under the sandbox's own read rules, and an inferred `-R` is still
// scope-checked by the broker. The raw forms stay denied if they ever reach it.

/** Agent-facing note on what the broker can never do (appended to the job prompt). */
export const GH_BROKER_AGENT_NOTE = [
  '',
  '## gh through the broker',
  'Your `gh` is brokered by the nano supervisor. `--jq`/`--template`, `@file`/`--body-file` and an implicit repository (from the',
  'git remote) are handled for you. Do NOT try: `gh auth token`/`gh auth *` (there is no credential in your sandbox), GraphQL',
  'mutations other than `resolveReviewThread`, `gh pr merge`, `gh repo`/`release`/`secret`/`workflow`. The supervisor owns',
  'those actions; a refusal is policy, not an auth fault.',
].join('\n');

/** Append GH_BROKER_AGENT_NOTE to an envelope's task prompt (idempotent, never mutates). */
export function withGhBrokerNote(envelope) {
  if (!envelope || typeof envelope !== 'object' || !envelope.task || typeof envelope.task.prompt !== 'string') return envelope;
  if (envelope.task.prompt.includes('## gh through the broker')) return envelope;
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n${GH_BROKER_AGENT_NOTE}` } };
}

const REPO_INFER_CMDS = new Set(['issue', 'pr', 'run']);
const TITLE_T_SUBS = new Set(['create', 'edit']); // `-t` is --title there, not a template

/**
 * Pure shim-side rewrite. `io` = { env, cwdRepo: () => 'owner/repo'|null, readFile: (p) => string }.
 * Returns { argv, file, stdin, filter: null | { kind: 'jq'|'template', expr }, local?: { code, stderr }, error? }.
 */
export function shimPrepare(argv, io = {}) {
  const env = io.env || {};
  if (!Array.isArray(argv) || argv.length === 0) return { argv: [...(argv || [])], file: null, stdin: false, filter: null };
  const [cmd, sub] = argv;
  if (cmd === 'auth') {
    return { argv: [], file: null, stdin: false, filter: null, local: { code: 1, stderr: `gh (nano broker): gh auth is not available — there is no GitHub credential in this sandbox by design; the nano supervisor brokers gh and pushes your branch\n` } };
  }
  const head = cmd === 'api' ? 1 : 2;
  const key = cmd === 'api' ? 'api' : `${cmd} ${sub}`;
  const titleT = (cmd === 'pr' || cmd === 'issue') && TITLE_T_SUBS.has(sub);
  const { items } = parseArgs(argv.slice(head), [...VALUE_FLAGS.common, ...(own(VALUE_FLAGS, key) || [])]);
  const out = argv.slice(0, head);
  let filter = null;
  let hasRepo = false;
  for (const it of items) {
    const f = it.flag;
    if (f && typeof f.value === 'string') {
      if (f.name === '-q' || f.name === '--jq' || (!titleT && (f.name === '-t' || f.name === '--template'))) {
        if (filter) return { error: 'only one --jq/--template filter is supported' };
        filter = { kind: (f.name === '-q' || f.name === '--jq') ? 'jq' : 'template', expr: f.value };
        continue;
      }
      if (f.name === '-R' || f.name === '--repo') hasRepo = true;
      if (cmd === 'api' && (f.name === '-F' || f.name === '--field')) {
        const m = /^([^=]*)=@(.+)$/s.exec(f.value);
        if (m && m[2] !== '-') {
          let content;
          try { content = String(io.readFile(m[2])); } catch (e) { return { error: `cannot read ${m[2]}: ${e?.message || e}` }; }
          out.push('-f', `${m[1]}=${content}`);
          continue;
        }
      }
    }
    out.push(...it.raw);
  }
  let finalArgv = out;
  if (REPO_INFER_CMDS.has(cmd) && !hasRepo && !env.GH_REPO && typeof io.cwdRepo === 'function') {
    let repo = null;
    try { repo = io.cwdRepo(); } catch { repo = null; }
    if (repo) finalArgv = [cmd, sub, '-R', repo, ...out.slice(2)];
  }
  const rw = shimRewriteFiles(finalArgv);
  if (rw.error) return { error: rw.error };
  return { ...rw, filter };
}

/** Resolve owner/repo from the cwd's git remotes (origin first). Returns null when unknown. */
export function cwdGitRepo(cwd, run = (args) => execFileSync('git', args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000 })) {
  try {
    const names = run(['remote']).split('\n').map((s) => s.trim()).filter(Boolean);
    const ordered = names.includes('origin') ? ['origin', ...names.filter((n) => n !== 'origin')] : names;
    for (const n of ordered) {
      const r = normalizeRepo(run(['remote', 'get-url', n]).trim());
      if (r) return r;
    }
  } catch { /* not a repo */ }
  return null;
}

/** Apply a gh `--jq` expression locally with the sandbox's `jq` (strings raw, like gh). */
export function applyJqFilter(stdout, expr, { jqBin = 'jq' } = {}) {
  const r = spawnSync(jqBin, ['-r', expr], { input: stdout, maxBuffer: 256 * 1024 * 1024 });
  if (r.error) throw new Error(`--jq needs jq in the sandbox (${r.error.code || r.error.message})`);
  if (r.status !== 0) throw new Error(`jq: ${String(r.stderr || '').trim() || `exit ${r.status}`}`);
  return r.stdout;
}

/**
 * Minimal Go text/template subset for gh `--template`: `{{.a.b}}`, `{{.}}`, string literals,
 * `{{range .x}}…{{end}}`, `{{if .x}}…{{else if .y}}…{{else}}…{{end}}`, `{{-`/`-}}` trim markers. Anything
 * else throws (the shim then suggests --jq).
 */
export function renderGoTemplate(tpl, data) {
  const toks = [];
  // Action body is quote/escape-aware: a `}}` inside a "…" or `…` literal does not close it.
  const re = /\{\{(-?)\s*((?:"(?:[^"\\]|\\.)*"|`[^`]*`|[^"`}]|\}(?!\}))*?)\s*(-?)\}\}/gs;
  let last = 0; let m;
  while ((m = re.exec(tpl))) {
    toks.push({ text: tpl.slice(last, m.index) });
    if (m[1] && toks.length) toks[toks.length - 1].text = toks[toks.length - 1].text.replace(/\s+$/, '');
    toks.push({ act: m[2], trimRight: !!m[3] });
    last = re.lastIndex;
  }
  toks.push({ text: tpl.slice(last) });
  // An unmatched `{{` (e.g. an unterminated quote) must fail, not render as literal text.
  if (toks.some((t) => t.text !== undefined && t.text.includes('{{'))) throw new Error('unsupported template: unterminated action');
  for (let i = 0; i < toks.length; i++) if (toks[i].trimRight && toks[i + 1]?.text !== undefined) toks[i + 1].text = toks[i + 1].text.replace(/^\s+/, '');
  let pos = 0;
  // Parses from just after `{{if|range ARG}}` through its `{{end}}`; `{{else if C}}` chains nest
  // as an `if` node in the alt branch (sharing the single `{{end}}`), anything else after
  // `else` is rejected rather than silently treated as a plain `{{else}}`.
  const parseBranch = (kind, arg) => {
    const body = parseBlock(['end', 'else']);
    let alt = [];
    if (body.stop === 'else') {
      const rest = toks[pos].act.slice(4).trim();
      pos++;
      if (rest === '') alt = parseBlock(['end']).nodes;
      else if (kind === 'if' && /^if\s/.test(rest)) return { kind, arg, body: body.nodes, alt: [parseBranch('if', rest.slice(2).trim())] };
      else throw new Error(`unsupported template action {{else ${rest}}}`);
    }
    if (pos >= toks.length) throw new Error('unterminated {{range}}/{{if}}');
    pos++;
    return { kind, arg, body: body.nodes, alt };
  };
  const parseBlock = (stops) => {
    const nodes = [];
    while (pos < toks.length) {
      const t = toks[pos];
      if (t.text !== undefined) { nodes.push(t); pos++; continue; }
      const word = t.act.split(/\s+/)[0];
      if (stops.includes(word)) return { nodes, stop: word };
      pos++;
      if (word === 'range' || word === 'if') {
        const arg = t.act.slice(word.length).trim();
        nodes.push(parseBranch(word, arg));
        continue;
      }
      nodes.push({ kind: 'expr', arg: t.act });
    }
    if (stops.length) throw new Error('unterminated {{range}}/{{if}}');
    return { nodes, stop: null };
  };
  const evalArg = (arg, dot) => {
    if (/^"(?:[^"\\]|\\.)*"$/.test(arg)) return JSON.parse(arg);
    if (arg === '.') return dot;
    if (/^(\.[A-Za-z_][\w]*)+$/.test(arg)) return arg.slice(1).split('.').reduce((v, k) => (v == null ? undefined : v[k]), dot);
    throw new Error(`unsupported template action {{${arg}}}`);
  };
  const fmt = (v) => (v == null ? '<no value>' : typeof v === 'object' ? JSON.stringify(v) : String(v));
  const truthy = (v) => !(v == null || v === false || v === 0 || v === '' || (Array.isArray(v) && !v.length) || (typeof v === 'object' && !Array.isArray(v) && !Object.keys(v).length));
  const render = (nodes, dot) => nodes.map((n) => {
    if (n.text !== undefined) return n.text;
    if (n.kind === 'expr') return fmt(evalArg(n.arg, dot));
    const v = evalArg(n.arg, dot);
    if (n.kind === 'if') return truthy(v) ? render(n.body, dot) : render(n.alt, dot);
    const list = Array.isArray(v) ? v : (v && typeof v === 'object' ? Object.values(v) : []);
    return list.length ? list.map((x) => render(n.body, x)).join('') : render(n.alt, dot);
  }).join('');
  const { nodes } = parseBlock([]);
  return render(nodes, data);
}

/**
 * Split concatenated top-level JSON documents (gh `api --paginate` output) with a JSON-aware
 * scanner: tracks string/escape state and bracket depth, so `][` inside a string is never a
 * boundary. Throws on unbalanced input or stray text between documents.
 */
export function splitJsonDocs(text) {
  const docs = [];
  let depth = 0; let inStr = false; let esc = false; let start = -1;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (inStr) {
      if (esc) esc = false; else if (c === '\\') esc = true; else if (c === '"') inStr = false;
      continue;
    }
    if (depth === 0) {
      if (/\s/.test(c)) continue;
      if (c !== '[' && c !== '{') throw new Error('not a sequence of JSON arrays/objects');
      start = i;
    }
    if (c === '"') inStr = true;
    else if (c === '[' || c === '{') depth++;
    else if (c === ']' || c === '}') {
      depth--;
      if (depth < 0) throw new Error('unbalanced JSON');
      if (depth === 0) docs.push(text.slice(start, i + 1));
    }
  }
  if (depth !== 0 || inStr) throw new Error('unterminated JSON');
  return docs;
}

/** Apply a shim filter to the brokered stdout. Paginated api output may be several JSON docs. */
export function applyShimFilter(stdout, filter, opts = {}) {
  if (!filter) return stdout;
  if (filter.kind === 'jq') return applyJqFilter(stdout, filter.expr, opts);
  const text = Buffer.isBuffer(stdout) ? stdout.toString('utf8') : String(stdout);
  let docs;
  try { docs = [JSON.parse(text)]; } catch {
    try { docs = splitJsonDocs(text).map((d) => JSON.parse(d)); } catch { docs = null; }
    if (!docs || !docs.length) throw new Error('--template needs JSON output (add --json <fields>)');
  }
  return Buffer.from(docs.map((d) => renderGoTemplate(filter.expr, d)).join(''));
}

// ── broker server ───────────────────────────────────────────────────────────

/** Async git read (never blocks the worker's event loop); '' on any failure/timeout. */
function gitOut(cwd, args, signal) {
  return new Promise((res) => {
    try {
      execFile('git', ['-C', cwd, ...args], { encoding: 'utf8', timeout: 5000, signal, maxBuffer: 1024 * 1024 }, (err, out) => res(err ? '' : String(out).trim()));
    } catch { res(''); }
  });
}

/**
 * #438: the push worktree for a request cwd — its git top level, ONLY when that is exactly one of
 * the push roots (the provisioned workspace the push runs from). A nested checkout or linked
 * worktree under the workspace resolves elsewhere and gets null (refused).
 */
export async function pushWorktreeOf(cwd, pushRoots, _gitOut = gitOut) {
  const top = await _gitOut(cwd, ['rev-parse', '--show-toplevel']);
  if (!top) return null;
  let real; try { real = realpathSync(top); } catch { return null; }
  return (pushRoots || []).some((r) => { try { return realpathSync(r) === real; } catch { return false; } }) ? real : null;
}

/** The single repo every configured `origin` push destination normalizes to, else null (mixed/none). */
export async function originPushRepo(cwd, _gitOut = gitOut, remote = 'origin') {
  const urls = String(await _gitOut(cwd, ['remote', 'get-url', '--push', '--all', remote])).split('\n').map((u) => u.trim()).filter(Boolean);
  if (!urls.length) return null;
  const repos = new Set(urls.map((u) => normalizeGitRemoteRepo(u)));
  return repos.size === 1 && !repos.has(null) && !repos.has(undefined) ? [...repos][0] : null;
}

/** { remoteName → single github.com repo of every push URL | null } for every configured remote (bounded). */
export async function remotePushRepos(cwd, _gitOut = gitOut) {
  const names = String(await _gitOut(cwd, ['remote'])).split('\n').map((n) => n.trim()).filter(Boolean).slice(0, 32);
  const out = {};
  for (const n of names) out[n] = await originPushRepo(cwd, _gitOut, n);
  return out;
}

export const CWD_CONTEXT_DEADLINE_MS = 5000;

function isUnder(p, roots) {
  let real; try { real = realpathSync(p); } catch { return false; }
  return roots.some((r) => { let rr; try { rr = realpathSync(r); } catch { return false; } return real === rr || real.startsWith(rr + sep); });
}

/** Repo context of the agent cwd (only inside the job's own roots). */
/**
 * Repo context of the agent cwd (only inside the job's own roots). Async, two git calls run in
 * parallel (all remote URLs come from ONE `git remote -v`) under one overall deadline; on
 * timeout/failure the context is empty, which fails closed (cwd-derived requests are denied).
 */
export async function cwdContext(cwd, roots, { deadlineMs = CWD_CONTEXT_DEADLINE_MS } = {}) {
  const empty = { cwdRepos: [], cwdBranch: null, cwd: null };
  if (!cwd || !isUnder(cwd, roots)) return empty;
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), deadlineMs);
  try {
    const [remoteV, b] = await Promise.all([gitOut(cwd, ['remote', '-v'], ac.signal), gitOut(cwd, ['symbolic-ref', '-q', '--short', 'HEAD'], ac.signal)]);
    if (ac.signal.aborted) return empty;
    const names = []; const urls = new Map();
    for (const line of remoteV.split('\n')) {
      const m = /^(\S+)\t(.*) \(fetch\)$/.exec(line);
      if (m && !urls.has(m[1])) { names.push(m[1]); urls.set(m[1], m[2]); }
    }
    const cwdRepos = names.map((r) => normalizeRepo(urls.get(r)) || `!foreign:${r}`);
    const origin = names.indexOf('origin');
    if (origin > 0) cwdRepos.unshift(cwdRepos.splice(origin, 1)[0]);
    return { cwdRepos, cwdBranch: b || null, cwd };
  } finally { clearTimeout(timer); }
}

const CRED_HEADER_RE = /^\s*(authorization|proxy-authorization|x-[\w-]*token[\w-]*|cookie)\s*:/i;
const TOKEN_RE = /\b(gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b/g;
/** Audit-log form of argv: credential headers and known secret values redacted BEFORE truncation. */
export function redactArgv(argv, secrets = []) {
  return argv.map((a) => {
    let s = String(a);
    const hv = s.replace(/^-H=?|^--header=/, '');
    if (CRED_HEADER_RE.test(hv)) s = `${s.slice(0, s.length - hv.length)}${hv.slice(0, hv.indexOf(':') + 1)} [REDACTED]`;
    s = redactText(s, secrets);
    return s.length > 120 ? `${s.slice(0, 117)}…` : s;
  }).join(' ');
}

/** Free text (e.g. a denial reason echoing caller values) with known secrets/token shapes redacted. */
export function redactText(text, secrets = []) {
  let s = String(text);
  for (const v of secrets) if (typeof v === 'string' && v.length >= 8) s = s.split(v).join('[REDACTED]');
  return s.replace(TOKEN_RE, '[REDACTED]');
}

/**
 * Start the per-job broker. Returns { socketPath, close() }.
 * opts: { socketPath, scope, roots (dirs the agent cwd may be in), defaultCwd, ghBin='gh', env (host env for the real gh), logger, audit: { jobKey, elementInstanceKey, jobType }, timeoutMs }
 */
export async function startGhBroker({ socketPath, scope, roots = [], defaultCwd = null, ghBin = 'gh', env = process.env, logger = console, audit = {}, timeoutMs = 300_000, signal = null, gitPush = null, pushRoots = null, _spawn = spawn, _cwdContext = cwdContext }) {
  try { rmSync(socketPath, { force: true }); } catch { /* fresh */ }
  const children = new Set();
  const sockets = new Set();
  let closing = false;
  const activePushes = new Set();
  const pushAborts = new Set();
  const secretVals = ['GH_TOKEN', 'GITHUB_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN'].map((k) => env?.[k]).filter(Boolean);
  const tag = `[gh-broker] job ${audit.jobKey ?? '-'} (eik ${audit.elementInstanceKey ?? '-'})`;
  const server = createServer((sock) => {
    if (closing) { sock.destroy(); return; }
    sockets.add(sock);
    sock.on('close', () => sockets.delete(sock));
    let buf = Buffer.alloc(0); let started = false; let callerGone = false;
    // The request's own credentialed children: killed when the caller disconnects.
    const mine = new Set();
    sock.on('close', () => { callerGone = true; for (const c of mine) { try { c.kill('SIGKILL'); } catch { /* gone */ } } });
    const send = (o) => { try { sock.write(`${JSON.stringify(o)}\n`); } catch { /* gone */ } };
    const finish = (code, err) => { if (err) send({ t: 'err', d: Buffer.from(`${err}\n`).toString('base64') }); send({ t: 'exit', code }); sock.end(); };
    sock.on('error', () => {});
    sock.on('data', (chunk) => { handle(chunk).catch((e) => { try { finish(2, `gh broker: internal error (${e?.message})`); } catch { /* gone */ } }); });
    const handlePush = async (req) => {
      const argv = req.argv;
      if (!gitPush) {
        logger.warn?.(`${tag} DENY git ${redactArgv(argv, secretVals)} — git push is not brokered for this job`);
        return finish(1, 'git (nano broker): refused — git push is not brokered for this job (no provisioned workspace, or pushing is disabled); the supervisor pushes your branch after the job');
      }
      const pctx = await _cwdContext(req.cwd, pushRoots || roots);
      // Validate the SAME worktree the push runs from: the request cwd must resolve to a push
      // root's own git top level (a nested checkout/linked worktree is refused), and EVERY
      // configured origin destination (url + all pushurls) must be the job's repository.
      const ctxCwd = pctx.cwd ? await pushWorktreeOf(pctx.cwd, pushRoots || roots) : null;
      const remoteRepos = ctxCwd ? await remotePushRepos(ctxCwd) : {};
      const pushRemote = ctxCwd ? await gitPushRemoteOf(ctxCwd, pctx.cwdBranch) : null;
      if (closing) return finish(1, 'git (nano broker): the job has ended');
      if (sock.destroyed || callerGone) return finish(1, 'git (nano broker): the caller disconnected');
      const decision = evaluatePushPolicy(argv, scope, { cwd: ctxCwd, cwdBranch: pctx.cwdBranch, remoteRepos, pushRemote });
      if (!decision.allow) {
        const reason = redactText(decision.reason, secretVals);
        logger.warn?.(`${tag} DENY git ${redactArgv(argv, secretVals)} — ${reason}`);
        return finish(1, `git (nano broker): refused — ${reason}`);
      }
      logger.info?.(`${tag} ALLOW(git-push ${decision.repo} ${decision.branches.join(',')}) git ${redactArgv(argv, secretVals)}`);
      const ac = new AbortController();
      const kill = () => ac.abort();
      sock.on('close', kill);
      if (sock.destroyed || callerGone) ac.abort();
      const timer = setTimeout(kill, timeoutMs);
      let r;
      pushAborts.add(kill);
      const rawUrls = decision.trackingRemote ? await remoteRawUrls(ctxCwd, decision.trackingRemote) : [decision.remote];
      const p = Promise.resolve().then(() => gitPush({ pushArgs: decision.pushArgs, remote: decision.remote, rawUrls, cwd: pctx.cwd, branches: decision.branches, repo: decision.repo, trackingRemote: decision.trackingRemote, signal: ac.signal }));
      activePushes.add(p);
      try { r = await p; }
      catch (e) { r = { status: 1, stdout: '', stderr: `git push failed (${e?.message})` }; }
      finally { clearTimeout(timer); sock.off('close', kill); activePushes.delete(p); pushAborts.delete(kill); }
      if (r?.stdout) send({ t: 'out', d: Buffer.from(redactText(r.stdout, secretVals)).toString('base64') });
      if (r?.stderr) send({ t: 'err', d: Buffer.from(redactText(r.stderr, secretVals)).toString('base64') });
      if (r?.timedOut) send({ t: 'err', d: Buffer.from('git (nano broker): push timed out\n').toString('base64') });
      return finish(Number.isInteger(r?.status) ? r.status : 1);
    };
    const handle = async (chunk) => {
      if (started) return;
      buf = Buffer.concat([buf, chunk]);
      if (buf.length > 8 * 1024 * 1024) { started = true; return finish(2, 'gh broker: request too large'); }
      const nl = buf.indexOf(0x0a);
      if (nl < 0) return;
      started = true;
      let req; try { req = JSON.parse(buf.subarray(0, nl).toString('utf8')); } catch { return finish(2, 'gh broker: malformed request'); }
      if (!req || typeof req !== 'object' || Array.isArray(req)) return finish(2, 'gh broker: malformed request');
      if (!Array.isArray(req.argv) || req.argv.some((a) => typeof a !== 'string')) return finish(2, 'gh broker: malformed request (argv must be an array of strings)');
      const reqEnv = req.env && typeof req.env === 'object' && !Array.isArray(req.env) ? req.env : {};
      const envStr = (v) => (typeof v === 'string' && v ? v : undefined);
      if ((req.cwd != null && typeof req.cwd !== 'string') || (req.stdin != null && typeof req.stdin !== 'string')) return finish(2, 'gh broker: malformed request');
      if (req.kind === GIT_PUSH_REQUEST) return handlePush(req);
      const argv = req.argv;
      const ctx = { env: { GH_REPO: envStr(reqEnv.GH_REPO), GH_HOST: envStr(reqEnv.GH_HOST) }, ...(await _cwdContext(req.cwd, roots)) };
      if (closing) return finish(1, 'gh (nano broker): the job has ended');
      const decision = evaluateGhPolicy(argv, scope, ctx);
      // One sanitized env for BOTH the head lookup and the execution, so they target the
      // same host; executed from a neutral cwd with executable git config disabled, so the
      // agent-writable repo's .git/config (core.fsmonitor, hooks…) never runs credentialed.
      const runEnv = brokerExecEnv(env);
      if (decision.allow && decision.needsPrHeadCheck) {
        const chk = decision.needsPrHeadCheck;
        const head = await ghPrHead(_spawn, ghBin, runEnv, decision.repo, chk.number, { children, own: mine, timeoutMs: Math.min(timeoutMs, 30_000) });
        if (closing) return finish(1, 'gh (nano broker): the job has ended');
        if (sock.destroyed || callerGone) return finish(1, 'gh (nano broker): the caller disconnected');
        const verdict = verifyPrHead(head, decision.repo, chk.branches);
        if (verdict) Object.assign(decision, { allow: false, reason: `gh pr edit: PR ${chk.number}: ${verdict}` });
        else { decision.argv = [...decision.argv]; decision.argv[chk.selIndex] = String(head.number); }
      }
      if (decision.allow && decision.needsThreadCheck) {
        const chk = decision.needsThreadCheck;
        const out = await ghJson(_spawn, ghBin, runEnv, ['api', 'graphql', '-f', `query=${THREAD_PR_QUERY}`, '-f', `id=${chk.threadId}`], { children, own: mine, timeoutMs: Math.min(timeoutMs, 30_000) });
        if (closing) return finish(1, 'gh (nano broker): the job has ended');
        if (sock.destroyed || callerGone) return finish(1, 'gh (nano broker): the caller disconnected');
        const verdict = verifyThreadPr(out?.data?.node?.pullRequest, decision.repo, chk.branches);
        if (verdict) Object.assign(decision, { allow: false, reason: `gh api graphql resolveReviewThread ${chk.threadId}: ${verdict}` });
      }
      if (!decision.allow) {
        // The reason can echo caller values (a -R/GH_HOST/selector): redact it for BOTH sinks.
        const reason = redactText(decision.reason, secretVals);
        logger.warn?.(`${tag} DENY gh ${redactArgv(argv, secretVals)} — ${reason}`);
        return finish(1, `gh (nano broker): refused — ${reason}`);
      }
      logger.info?.(`${tag} ALLOW(${decision.kind}${decision.repo ? ` ${decision.repo}` : ''}) gh ${redactArgv(argv, secretVals)}`);
      if (closing) return finish(1, 'gh (nano broker): the job has ended');
      if (sock.destroyed || callerGone) return finish(1, 'gh (nano broker): the caller disconnected');
      let child;
      try { child = _spawn(ghBin, decision.argv, { cwd: BROKER_EXEC_CWD, env: runEnv, stdio: ['pipe', 'pipe', 'pipe'] }); } catch (e) { return finish(127, `gh broker: cannot run gh (${e?.message})`); }
      children.add(child); mine.add(child);
      if (callerGone) { try { child.kill('SIGKILL'); } catch { /* gone */ } }
      const timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } }, timeoutMs);
      child.stdout.on('data', (d) => send({ t: 'out', d: d.toString('base64') }));
      child.stderr.on('data', (d) => send({ t: 'err', d: d.toString('base64') }));
      child.on('error', (e) => { clearTimeout(timer); children.delete(child); mine.delete(child); finish(127, `gh broker: cannot run gh (${e?.message})`); });
      child.on('close', (code, signal) => { clearTimeout(timer); children.delete(child); mine.delete(child); finish(code ?? (signal ? 128 : 1)); });
      child.stdin.on('error', () => {});
      try { child.stdin.end(req.stdin ? Buffer.from(req.stdin, 'base64') : undefined); } catch { /* closed */ }
    };
  });
  await new Promise((res, rej) => { server.once('error', rej); server.listen(socketPath, () => { server.off('error', rej); res(); }); });
  try { chmodSync(socketPath, 0o600); } catch { /* best effort */ }
  let closeP = null;
  // close() aborts in-flight brokered pushes and waits for them to drain (incl. the SIGTERM→SIGKILL
  // grace), so the caller never reaps the workspace/TMPDIR under a still-running credentialed git.
  const close = () => closeP ??= new Promise((res) => {
      closing = true;
      for (const k of pushAborts) { try { k(); } catch { /* gone */ } }
      for (const so of sockets) { try { so.destroy(); } catch { /* gone */ } }
      for (const c of children) { try { c.kill('SIGKILL'); } catch { /* gone */ } }
      server.close(() => res());
      try { rmSync(socketPath, { force: true }); } catch { /* best effort */ }
      setTimeout(res, 1000).unref?.();
  }).then(() => Promise.allSettled([...activePushes]));
  // Job abort: stop serving and kill credentialed children now, not at delayed cleanup.
  if (signal) {
    if (signal.aborted) close();
    else signal.addEventListener('abort', () => { close(); }, { once: true });
  }
  return { socketPath, close };
}

// gh runs from here (never the agent's workspace); every call is pinned with -R.
export const BROKER_EXEC_CWD = process.platform === 'win32' ? process.cwd() : '/';
const GIT_SAFE_CONFIG = [['core.fsmonitor', 'false'], ['core.hooksPath', '/dev/null'], ['core.sshCommand', 'ssh'], ['diff.external', ''], ['core.pager', 'cat']];

/** The credentialed gh env: caller-controlled host/repo/git-dir vars removed, git config neutralized. */
export function brokerExecEnv(env) {
  const out = { ...env, GH_PROMPT_DISABLED: '1', GH_NO_UPDATE_NOTIFIER: '1', NO_COLOR: env.NO_COLOR ?? '1' };
  for (const k of ['GH_REPO', 'GH_HOST', GH_BROKER_SOCKET_ENV, 'GIT_DIR', 'GIT_WORK_TREE', 'GIT_CONFIG', 'GIT_CONFIG_GLOBAL', 'GIT_CONFIG_SYSTEM', 'GIT_EXEC_PATH']) delete out[k];
  for (const k of Object.keys(out)) if (/^GIT_CONFIG_(COUNT|KEY_\d+|VALUE_\d+|PARAMETERS)$/.test(k)) delete out[k];
  out.GH_HOST = 'github.com'; // gh would otherwise default to a sole configured enterprise host
  out.GIT_CEILING_DIRECTORIES = '/';
  out.GIT_CONFIG_COUNT = String(GIT_SAFE_CONFIG.length);
  GIT_SAFE_CONFIG.forEach(([k, v], i) => { out[`GIT_CONFIG_KEY_${i}`] = k; out[`GIT_CONFIG_VALUE_${i}`] = v; });
  return out;
}

/** null when the PR head is this job's branch in the checked repo; else a reason. */
export function verifyPrHead(head, repo, branches) {
  if (!head || typeof head !== 'object' || !Number.isInteger(head.number)) return 'could not verify its head';
  const headRepo = head.headRepository && head.headRepositoryOwner
    ? normalizeRepo(`${head.headRepositoryOwner.login}/${head.headRepository.name}`) : null;
  if (head.isCrossRepository !== false || headRepo !== repo) return `head repository '${headRepo || '?'}' is not ${repo}`;
  if (!branches.includes(head.headRefName)) return `head '${head.headRefName || '?'}' is not this job's branch`;
  return null;
}

/** null when a review thread's PR is in `repo` with this job's head repository and branch; else a reason. */
export function verifyThreadPr(pr, repo, branches) {
  if (!pr || typeof pr !== 'object') return 'could not find the thread\'s pull request';
  const prRepo = typeof pr.repository?.nameWithOwner === 'string' ? normalizeRepo(pr.repository.nameWithOwner) : null;
  if (prRepo !== repo) return `the thread is on ${prRepo || 'an unknown repository'}, not this job's repository ${repo}`;
  const v = verifyPrHead(pr, repo, branches);
  return v ? `PR ${Number.isInteger(pr.number) ? pr.number : '?'}: ${v}` : null;
}

const THREAD_PR_QUERY = 'query($id: ID!) { node(id: $id) { ... on PullRequestReviewThread { pullRequest { number headRefName isCrossRepository headRepository { name } headRepositoryOwner { login } repository { nameWithOwner } } } } }';

function ghPrHead(_spawn, ghBin, env, repo, number, opts = {}) {
  return ghJson(_spawn, ghBin, env, ['pr', 'view', String(number), '-R', repo, '--json', 'number,headRefName,headRepository,headRepositoryOwner,isCrossRepository'], opts);
}

/** Run a credentialed gh lookup and parse its JSON stdout; null on any failure or timeout. */
function ghJson(_spawn, ghBin, env, args, { children = new Set(), own = new Set(), timeoutMs = 30_000 } = {}) {
  return new Promise((res) => {
    const chunks = [];
    let c; try { c = _spawn(ghBin, args, { cwd: BROKER_EXEC_CWD, env, stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return res(null); }
    children.add(c); own.add(c);
    const timer = setTimeout(() => { try { c.kill('SIGKILL'); } catch { /* gone */ } res(null); }, timeoutMs);
    const done = (v) => { clearTimeout(timer); children.delete(c); own.delete(c); res(v); };
    c.stdout.on('data', (d) => { chunks.push(Buffer.from(d)); });
    c.on('error', () => done(null));
    c.on('close', (code) => { if (code !== 0) return done(null); try { done(JSON.parse(Buffer.concat(chunks).toString('utf8'))); } catch { done(null); } });
  });
}

// ── shim install ────────────────────────────────────────────────────────────

export const SHIM_CLIENT_SOURCE = join(dirname(fileURLToPath(import.meta.url)), 'gh-broker-shim.mjs');

/** Write `<binDir>/gh` (POSIX sh wrapper → node client). Returns the PATH env patch. */
export function installGhShim(binDir, { socketPath, nodePath = process.execPath, basePath = process.env.PATH || '' } = {}) {
  mkdirSync(binDir, { recursive: true, mode: 0o700 });
  const client = join(binDir, 'gh-broker-shim.mjs');
  copyFileSync(SHIM_CLIENT_SOURCE, client);
  copyFileSync(fileURLToPath(import.meta.url), join(binDir, 'gh-broker.mjs'));
  const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
  const gh = join(binDir, 'gh');
  writeFileSync(gh, `#!/bin/sh\n# nano gh broker shim (issue #433): no credentials here; calls are brokered by the supervisor.\n${GH_BROKER_SOCKET_ENV}=\${${GH_BROKER_SOCKET_ENV}:-${q(socketPath)}} exec ${q(nodePath)} ${q(client)} "$@"\n`, { mode: 0o755 });
  chmodSync(gh, 0o755);
  return { PATH: [binDir, ...basePath.split(delimiter).filter((p) => p && resolve(p) !== resolve(binDir))].join(delimiter), [GH_BROKER_SOCKET_ENV]: socketPath };
}

/** Broker on unless NANO_GH_BROKER=off. Host jobs only (no Windows: unix sh shim). */
export function ghBrokerEnabled(env = process.env, platform = process.platform) {
  if (platform === 'win32') return false;
  return !/^(off|0|false|no)$/i.test(String(env[GH_BROKER_ENABLE_ENV] ?? '').trim());
}

/** Opt-out: keep the GitHub token in a brokered harness env (e.g. github-copilot model auth). */
export const GH_BROKER_KEEP_TOKEN_ENV = 'NANO_GH_BROKER_KEEP_TOKEN';
const GH_TOKEN_ENV_NAMES = ['GITHUB_TOKEN', 'GH_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN'];

/**
 * Env names to strip from the harness when the broker is the gh boundary.
 * Empty when the broker is inactive, the job is allowPr (it owns its PR by
 * design), or NANO_GH_BROKER_KEEP_TOKEN opts out (default off).
 */
export function brokerTokenStripNames({ brokerActive, allowPr = false, authRefName = null, env = process.env } = {}) {
  if (!brokerActive || allowPr) return [];
  if (/^(1|on|true|yes)$/i.test(String(env?.[GH_BROKER_KEEP_TOKEN_ENV] ?? '').trim())) return [];
  const names = new Set(GH_TOKEN_ENV_NAMES);
  if (typeof authRefName === 'string' && authRefName.trim()) names.add(authRefName.trim());
  return [...names];
}

/**
 * Newline-framed reader over raw socket Buffers: accumulates bytes and decodes
 * only COMPLETE lines, so a multi-byte UTF-8 character split across chunks is
 * never corrupted to U+FFFD.
 */
export function lineReader() {
  let buf = Buffer.alloc(0);
  return (chunk) => {
    buf = buf.length ? Buffer.concat([buf, chunk]) : Buffer.from(chunk);
    const lines = [];
    let i;
    while ((i = buf.indexOf(0x0a)) >= 0) { lines.push(buf.subarray(0, i).toString('utf8')); buf = buf.subarray(i + 1); }
    return lines;
  };
}

/** Tiny client used by tests and the shim. */
export function ghBrokerRequest(socketPath, req, { onOut = () => {}, onErr = () => {} } = {}) {
  return new Promise((res, rej) => {
    const s = connect(socketPath);
    const lines = lineReader();
    s.on('connect', () => s.write(`${JSON.stringify(req)}\n`));
    s.on('error', rej);
    s.on('data', (d) => {
      for (const line of lines(d)) {
        let m; try { m = JSON.parse(line); } catch { continue; }
        if (m.t === 'out') onOut(Buffer.from(m.d, 'base64'));
        else if (m.t === 'err') onErr(Buffer.from(m.d, 'base64'));
        else if (m.t === 'exit') { res(m.code); s.destroy(); return; }
      }
    });
    s.on('close', () => res(1));
  });
}


/**
 * The worker-only env the broker runs the real gh with: the job's resolved clone token
 * becomes GH_TOKEN ONLY when the primary clone is on github.com (`scope.primary`) — a
 * GitLab/other clone token must never be sent to api.github.com.
 */
export function brokerGhEnv({ repoToken, scope, baseEnv = process.env } = {}) {
  return repoToken && scope?.primary ? { ...baseEnv, GH_TOKEN: repoToken } : baseEnv;
}

/**
 * Fail-closed predicate: the broker is enabled but cannot start for a job that has (or may
 * have) GitHub scope — no scope could be computed, or no per-job TMPDIR (socket) / result dir
 * (shim). The caller must then strip the inherited GitHub credentials.
 */
export function brokerSetupBlocked({ scope, jobTmpPath, resultDir } = {}) {
  if (!scope || !(scope.repos instanceof Set)) return true;
  return scope.repos.size > 0 && !(jobTmpPath && resultDir);
}

// ── git push broker (issue #438) ────────────────────────────────────────────
//
// The same per-job socket also brokers `git push`: a credential-less `git` shim on
// the harness PATH runs every subcommand through the REAL git unchanged, except
// `push`, which it forwards (argv + cwd) to the worker. `evaluatePushPolicy` (pure,
// pass-through deny-list per issue #449) decides; an allowed push runs ON THE HOST in the job worktree through the same
// push implementation finalizeGit uses (askpass + token, no credential helper, the
// fresh-token retry) — the token never enters the sandbox.

export const GIT_PUSH_REQUEST = 'git-push';
// Pass-through push policy (issue #449, operator scope change on PR 440): the broker keeps the
// credential on the host; it does NOT restrict what the agent pushes. GitHub branch protection
// guards protected branches. Only credential-exfiltration / host-code-execution vectors and
// non-github.com destinations are refused.
const PUSH_DENY = {
  '--receive-pack': '--receive-pack runs a program and is not allowed',
  '--exec': '--exec runs a program and is not allowed',
  // These would run host programs from agent-writable config (gpg.program, submodule remotes).
  '--signed': 'signed pushes would run a host signing program from repository config; not available through the broker',
};
/** Restricted long options git also accepts as unambiguous abbreviations (e.g. `--rec`, `--sig`). */
const PUSH_RESTRICTED_LONG = ['--receive-pack', '--exec', '--signed', '--recurse-submodules'];
const PUSH_KNOWN_LONG = new Set(['--repo', '--delete', '--all', '--branches', '--mirror', '--tags', '--force', '--force-with-lease', '--dry-run', '--porcelain', '--prune', '--verbose', '--quiet', '--progress', '--set-upstream', '--push-option', '--atomic', '--follow-tags', '--no-verify', '--verify', '--force-if-includes', '--no-force-if-includes', '--thin', '--no-thin', '--ipv4', '--ipv6']);
/** Expand an abbreviation of a restricted option to its full name, so the deny-list cannot be bypassed. */
export function canonicalPushOption(name) {
  if (!name.startsWith('--') || PUSH_KNOWN_LONG.has(name) || PUSH_RESTRICTED_LONG.includes(name)) return name;
  const hit = PUSH_RESTRICTED_LONG.find((r) => name.length > 2 && r.startsWith(name));
  return hit ?? name;
}
/** Upper bound on refspecs in one brokered push (bounds synchronous broker-side preparation). */
export const MAX_PUSH_REFSPECS = 64;
const PUSH_VALUE_OPTS = new Set(['-o', '--push-option', '--repo']);
/** `-c` keys an agent may never override on a credentialed push. */
export function dangerousGitConfigKey(key) {
  const k = String(key).toLowerCase();
  return k === 'core.sshcommand' || k.startsWith('credential.') || /\.helper$/.test(k) || /^url\..*\.(push)?insteadof$/.test(k);
}
/** `-c` keys that cannot change what a push publishes (dropped by the broker). */
export const COSMETIC_GIT_CONFIG_KEY = /^(advice|color|user|i18n)\.|^core\.quotepath$/i;
const isUrlRemote = (r) => /^[a-z][a-z0-9+.-]*:\/\//i.test(r) || /^[^/@:]+@[^/:]+:/.test(r) || r.includes('/') || r.startsWith('.');

/**
 * Pure push policy. argv = git argv (`[-c k=v …] push …`, after the shim's `-C` handling);
 * scope = { pushAllowed }; ctx = { cwd (null when outside the job workspace), cwdBranch,
 * originRepo, remoteRepos ({ name → normalized github.com repo | null }) }.
 * Returns { allow, reason, kind, pushArgs (after `push`; the remote is the `origin` placeholder,
 * pinned to the validated URL by the host transport), branches (head destinations), repo
 * (target owner/name on github.com), trackingRemote (configured remote name, or null for a URL) }.
 */
export function evaluatePushPolicy(argv, scope, ctx = {}) {
  const deny = (reason) => ({ allow: false, kind: GIT_PUSH_REQUEST, reason });
  if (!Array.isArray(argv)) return deny('only `git push` is brokered');
  let i0 = 0;
  while (argv[i0] === '-c' || (typeof argv[i0] === 'string' && argv[i0].startsWith('-c') && argv[i0].length > 2 && !argv[i0].startsWith('--'))) {
    const kv = argv[i0] === '-c' ? argv[i0 + 1] : argv[i0].slice(2);
    if (typeof kv !== 'string') return deny('-c needs a key=value');
    const key = kv.includes('=') ? kv.slice(0, kv.indexOf('=')) : kv;
    if (dangerousGitConfigKey(key)) return deny(`-c ${key} is not allowed (credential / ssh-command / URL-rewrite overrides are refused)`);
    // Only cosmetic overrides may be dropped; any other key could change what git pushes (e.g.
    // push.default), so refuse it explicitly rather than silently push something else.
    if (!COSMETIC_GIT_CONFIG_KEY.test(key)) return deny(`-c ${key} is not forwarded to the brokered push; set it in the repository config (\`git config ${key} …\`) instead`);
    i0 += argv[i0] === '-c' ? 2 : 1;
  }
  if (argv[i0] !== 'push') return deny(argv[i0]?.startsWith?.('-') ? `git global option ${argv[i0]} is not supported on a brokered push (use \`cd\` instead)` : 'only `git push` is brokered');
  if (!scope || scope.pushAllowed === false) return deny('this task does not allow pushing (branch.push=false)');
  if (!ctx.cwd) return deny('the current directory is outside the job workspace');
  const flags = []; const pos = []; let del = false; let repoOpt = null;
  for (let i = i0 + 1; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--') { pos.push(...argv.slice(i + 1)); break; }
    if (!a.startsWith('-') || a === '-') { pos.push(a); continue; }
    const name = canonicalPushOption(a.includes('=') ? a.slice(0, a.indexOf('=')) : a);
    if (name.startsWith('--receive-pack') || name.startsWith('--exec')) return deny(PUSH_DENY[name.startsWith('--exec') ? '--exec' : '--receive-pack']);
    if (PUSH_DENY[name]) return deny(PUSH_DENY[name]);
    if (name === '--recurse-submodules' && !/=no$/.test(a)) return deny('pushing submodules is not available through the broker (it would push other repositories); use --recurse-submodules=no');
    if (name === '--repo') { repoOpt = a.includes('=') ? a.slice(a.indexOf('=') + 1) : argv[++i]; if (repoOpt == null) return deny('--repo needs a value'); continue; }
    if (name === '-d' || name === '--delete') { del = true; continue; }
    if (PUSH_VALUE_OPTS.has(name) && !a.includes('=')) { if (argv[i + 1] == null) return deny(`${name} needs a value`); flags.push(a, argv[++i]); continue; }
    if (!a.startsWith('--')) {
      // short cluster: -d is turned into delete refspecs; -o takes a value; the rest pass through
      let rest = '';
      for (let j = 1; j < a.length; j++) {
        const ch = a[j];
        if (ch === 'd') { del = true; continue; }
        if (ch === 'o') { const v = a.slice(j + 1) || argv[++i]; if (v == null) return deny('-o needs a value'); flags.push('-o', v); break; }
        rest += ch;
      }
      if (rest) flags.push(`-${rest}`);
      continue;
    }
    flags.push(a);
  }
  // git's own precedence: a positional <repository> wins over --repo; with neither, the remote git
  // resolved for this branch (ctx.pushRemote: branch.<b>.pushRemote / remote.pushDefault /
  // branch.<b>.remote / origin, read from git itself).
  const remote = pos.length ? pos.shift() : (repoOpt ?? ctx.pushRemote ?? 'origin');
  let repo; let trackingRemote = null;
  if (isUrlRemote(remote) && !(ctx.remoteRepos && Object.prototype.hasOwnProperty.call(ctx.remoteRepos, remote))) {
    repo = normalizeGitRemoteRepo(remote);
    if (!repo) return deny(`'${remote}' is not a github.com repository URL; only github.com destinations are brokered`);
  } else {
    const repos = ctx.remoteRepos || { origin: ctx.originRepo ?? null };
    if (!Object.prototype.hasOwnProperty.call(repos, remote)) return deny(`no remote named '${remote}'`);
    repo = repos[remote];
    if (!repo) return deny(`remote '${remote}' does not point (every push URL) at a single github.com repository`);
    trackingRemote = remote;
  }
  if (pos.length > MAX_PUSH_REFSPECS) return deny(`too many refspecs (${pos.length}); push at most ${MAX_PUSH_REFSPECS} refs at once`);
  // Informational only (audit log): the branch names this push mentions. Git itself resolves the
  // refspecs, upstream, leases, dry-run and porcelain output — the broker never rewrites them.
  const heads = [];
  for (const raw of (pos.length ? pos : (ctx.cwdBranch ? [ctx.cwdBranch] : []))) {
    const sp = raw.replace(/^\+/, '');
    let d = del ? sp : (sp.includes(':') ? sp.slice(sp.indexOf(':') + 1) : sp);
    if ((d === 'HEAD' || d === '@') && ctx.cwdBranch) d = ctx.cwdBranch;
    if (d && !d.startsWith('refs/tags/') && (d.startsWith('refs/heads/') || !d.startsWith('refs/'))) heads.push(d.replace(/^refs\/heads\//, ''));
  }
  // The agent's own argv after `push` (harmless `-c` overrides dropped; the host pins its config).
  return { allow: true, kind: GIT_PUSH_REQUEST, reason: 'pass-through', pushArgs: argv.slice(i0 + 1), remote, branches: heads, repo, trackingRemote };
}

/** The remote `git push` with no <repository> would use, resolved by git (`%(push:remotename)`). */
export async function gitPushRemoteOf(cwd, branch, _gitOut = gitOut) {
  if (branch) {
    const r = String(await _gitOut(cwd, ['for-each-ref', '--format=%(push:remotename)', `refs/heads/${branch}`])).trim();
    if (r) return r;
  }
  return String(await _gitOut(cwd, ['config', '--get', 'remote.pushDefault'])).trim() || 'origin';
}

/** The raw (pre-rewrite) url + pushurl values configured for remote `name`. */
export async function remoteRawUrls(cwd, name, _gitOut = gitOut) {
  const get = async (k) => String(await _gitOut(cwd, ['config', '--get-all', `remote.${name}.${k}`])).split('\n').map((u) => u.trim()).filter(Boolean);
  return [...await get('url'), ...await get('pushurl')];
}

/**
 * The COMPLETE documented deny-list of the pass-through push broker (issue #449). README.md and
 * AGENTS.md carry exactly these lines between `push-deny-list` markers, and
 * git-push-broker.test.mjs proves each one is enforced. Everything else goes to git unchanged.
 */
export const PUSH_DENY_DOCS = [
  ['receive-pack', '`--receive-pack` / `--exec` (and their abbreviations): they run a program'],
  ['signed', '`--signed`: it would run a host signing program from repository config'],
  ['submodules', '`--recurse-submodules` other than `=no`: it would push other repositories'],
  ['config-override', '`-c` overrides other than `advice.*`/`color.*`/`user.*`/`i18n.*`/`core.quotePath` (they are not forwarded; use `git config`), and always of `core.sshCommand`, `credential.*`, `*.helper` or `url.*.insteadOf`/`pushInsteadOf`'],
  ['global-option', 'git global options before `push` other than `-C`/`-c` (e.g. `--git-dir`)'],
  ['not-github', 'a destination URL, or a remote with any push URL, that is not one github.com repository'],
  ['no-remote', 'a remote name that is not configured'],
  ['outside-workspace', 'a cwd outside the job workspace\'s own top level (nested checkouts / other worktrees)'],
  ['push-disabled', 'any push when the task sets `branch.push=false`'],
  ['refspec-cap', `more than ${MAX_PUSH_REFSPECS} refspecs in one push`],
  ['url-rewrite', 'repository config with a `url.*.insteadOf`/`pushInsteadOf` rule equal to a URL the broker pins'],
  ['remote-named-like-url', 'a configured remote named like the destination URL'],
  ['remote-helper', 'a destination remote with `remote.<name>.vcs` (remote helper) or `remote.<name>.receivepack` set'],
];

/** Find the real `git` on PATH (never inside `excludeDir`, so the shim can't recurse). */
export function resolveRealGit(basePath = process.env.PATH || '', excludeDir = null) {
  for (const d of basePath.split(delimiter)) {
    // A relative (cwd-dependent) entry would resolve differently from the job's cwd: skip it.
    if (!d || !isAbsolute(d) || (excludeDir && resolve(d) === resolve(excludeDir))) continue;
    const p = join(d, 'git');
    try { accessSync(p, fsConstants.X_OK); if (statSync(p).isFile()) return p; } catch { /* next */ }
  }
  return null;
}

export const GIT_SHIM_CLIENT_SOURCE = join(dirname(fileURLToPath(import.meta.url)), 'git-broker-shim.mjs');

/**
 * Write `<binDir>/git`: a POSIX sh wrapper that execs the REAL git (resolved now) for every
 * subcommand except `push`, which goes to the node client → broker socket. Returns the real
 * git path, or null (no shim written) when no real git could be resolved.
 */
export function installGitShim(binDir, { socketPath, nodePath = process.execPath, basePath = process.env.PATH || '', realGit = undefined } = {}) {
  const real = realGit === undefined ? resolveRealGit(basePath, binDir) : realGit;
  if (!real) return null;
  mkdirSync(binDir, { recursive: true, mode: 0o700 });
  const client = join(binDir, 'git-broker-shim.mjs');
  copyFileSync(GIT_SHIM_CLIENT_SOURCE, client);
  copyFileSync(fileURLToPath(import.meta.url), join(binDir, 'gh-broker.mjs'));
  const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
  const git = join(binDir, 'git');
  writeFileSync(git, `#!/bin/sh
# nano git broker shim (issue #438): only \`git push\` is brokered (no credentials here);
# every other subcommand runs the real git unchanged.
real=${q(real)}
skip=0; sub=
for a in "$@"; do
  if [ "$skip" = 1 ]; then skip=0; continue; fi
  case "$a" in
    -C|-c|--git-dir|--work-tree|--namespace|--super-prefix|--config-env|--exec-path|--list-cmds) skip=1 ;;
    -*) ;;
    *) sub=$a; break ;;
  esac
done
if [ "$sub" = push ]; then
  ${GH_BROKER_SOCKET_ENV}=\${${GH_BROKER_SOCKET_ENV}:-${q(socketPath)}} NANO_REAL_GIT="$real" exec ${q(nodePath)} ${q(client)} "$@"
fi
exec "$real" "$@"
`, { mode: 0o755 });
  chmodSync(git, 0o755);
  return real;
}

/** Shim-side: strip `-C <dir>` globals from the `-c`/`-C` prefix (resolving the cwd); other globals stay (policy denies). */
export function shimGitArgv(argv, cwd) {
  // `-C <dir>` anywhere in the `-c`/`-C` global prefix (git applies -C in order); `-c` stays.
  let dir = cwd; const out = []; let i = 0;
  while (i < argv.length) {
    if (argv[i] === '-C' && i + 1 < argv.length) { dir = resolve(dir, argv[i + 1]); i += 2; continue; }
    if (argv[i] === '-c' && i + 1 < argv.length) { out.push(argv[i], argv[i + 1]); i += 2; continue; }
    if (typeof argv[i] === 'string' && /^-c[^-]/.test(argv[i])) { out.push(argv[i]); i += 1; continue; }
    break;
  }
  return { argv: [...out, ...argv.slice(i)], cwd: dir };
}

// Repo-local config that could run code or redirect a credentialed push is overridden at
// command-line precedence (hooks, fsmonitor, ssh command, TLS verification).
export const GIT_PUSH_SAFE_CONFIG = [['core.hooksPath', '/dev/null'], ['core.fsmonitor', 'false'], ['core.sshCommand', 'ssh'], ['core.askPass', ''], ['http.sslVerify', 'true'], ['credential.helper', ''], ['credential.useHttpPath', 'false'],
  // No submodule pushes (they'd run from other repos to unchecked remotes/branches), no signing
  // program, no git:// proxy command (the transport itself is pinned per URL in brokerPushUrlConfig).
  ['push.recurseSubmodules', 'no'], ['core.alternateRefsCommand', 'true'], ['core.alternateRefsPrefixes', ''], ['submodule.recurse', 'false'], ['push.gpgSign', 'false'], ['core.gitProxy', 'none']];

/**
 * Repo-local URL rewrites (`url.<base>.insteadOf`/`pushInsteadOf`, scope local/worktree, incl.
 * includes) whose value EQUALS the push `url` (a shorter prefix loses to our identity pin, the
 * longest possible match). Git keeps the FIRST equal-length rewrite,
 * and repo config is read before command-line pins, so such a rule could redirect the push; the
 * broker refuses instead. `listing` is `git config --show-scope --get-regexp` output.
 */
export function agentUrlRewritesFor(url, listing) {
  const hits = [];
  for (const line of String(listing || '').split('\n')) {
    const m = /^(\S+)\s+(url\..*\.(?:push)?insteadof)(?:\s+(.*))?$/i.exec(line.trim());
    // Only agent-writable scopes (the repo's own config / worktree config, incl. their includes).
    if (!m || !/^(local|worktree)$/.test(m[1])) continue;
    const v = m[3] ?? '';
    if (v === url) hits.push(`${m[2]}=${v}`);
  }
  return hits;
}

/**
 * Per-URL pins for a brokered push to the explicit `url` (adversarial review of #438): the
 * credentialed push runs in the agent-writable workspace, whose `.git/config` can set a proxy,
 * a curl `--resolve`, a CA, client certs, extra headers or an `insteadOf` rewrite. Command-line
 * config is read last, so a plain key pinned here wins; URL-matched keys (`http.<url>.*`) are
 * pinned at the push URL itself — the most specific match, which an agent cannot out-specify
 * because the URL carries a per-push nonce username it never sees. The identity
 * `url.<url>.(push)insteadOf=<url>` is the longest possible prefix match, so no agent rewrite
 * can redirect it. `hostCaInfo`/`hostCaPath` (the host's own trust store) replace any CA the
 * workspace adds; when unknown, the proxy/resolve pins still keep traffic on the real host.
 */
export function brokerPushUrlConfig(url, { hostCaInfo = null, hostCaPath = null, hostProxy = null } = {}) {
  const out = [['url.' + url + '.insteadOf', url], ['url.' + url + '.pushInsteadOf', url], ['http.curloptResolve', '']];
  // Only the push URL's own transport is allowed (no ext::/git:// /fd:: via config or rewrites).
  const scheme = /^([a-z][a-z0-9+.-]*):\/\//i.exec(url)?.[1]?.toLowerCase() || (/^[^/@:]+@[^/:]+:/.test(url) ? 'ssh' : null);
  out.push(['protocol.allow', 'never']);
  if (scheme) out.push([`protocol.${scheme}.allow`, 'always']);
  const httpPins = [['proxy', hostProxy || ''], ['curloptResolve', ''], ['extraHeader', ''], ['cookieFile', ''], ['sslCert', ''], ['sslKey', ''], ['sslVerify', 'true'], ['proxySSLCert', ''], ['proxySSLKey', ''], ['proxySSLCAInfo', '']];
  if (hostCaInfo) httpPins.push(['sslCAInfo', hostCaInfo]);
  if (hostCaPath) httpPins.push(['sslCAPath', hostCaPath]);
  for (const [k, v] of httpPins) { out.push([`http.${k}`, v]); out.push([`http.${url}.${k}`, v]); }
  return out;
}

/** The credentialed host env for a brokered push: GIT_* redirections removed, safe config pinned. */
export function brokerPushEnv(env, extraConfig = []) {
  // GIT_NO_LAZY_FETCH: never let a missing object trigger a promisor fetch from an agent-chosen remote.
  const out = { ...env, GIT_TERMINAL_PROMPT: '0', GIT_NO_LAZY_FETCH: '1' };
  for (const k of [GH_BROKER_SOCKET_ENV, 'GIT_DIR', 'GIT_WORK_TREE', 'GIT_CONFIG', 'GIT_CONFIG_SYSTEM', 'GIT_EXEC_PATH', 'GIT_SSH', 'GIT_SSH_COMMAND', 'GIT_PROXY_COMMAND', 'GIT_NAMESPACE']) delete out[k];
  for (const k of Object.keys(out)) if (/^GIT_CONFIG_(COUNT|KEY_\d+|VALUE_\d+|PARAMETERS)$/.test(k)) delete out[k];
  const pins = [...GIT_PUSH_SAFE_CONFIG, ...extraConfig];
  out.GIT_CONFIG_COUNT = String(pins.length);
  pins.forEach(([k, v], i) => { out[`GIT_CONFIG_KEY_${i}`] = k; out[`GIT_CONFIG_VALUE_${i}`] = v; });
  return out;
}

/** Off switch for the git push broker (the gh broker's own switch also disables it). */
export const GIT_PUSH_BROKER_ENABLE_ENV = 'NANO_GIT_PUSH_BROKER';
export function gitPushBrokerEnabled(env = process.env, platform = process.platform) {
  return ghBrokerEnabled(env, platform) && !/^(off|0|false|no)$/i.test(String(env[GIT_PUSH_BROKER_ENABLE_ENV] ?? '').trim());
}

/**
 * SSH connection gate for a brokered push (adversarial review, round 13): git resolves the
 * destination remote again at push time from agent-writable config, so a remote URL changed
 * between policy evaluation and the push could send the host SSH key to another repository. The
 * HTTPS path is gated at connection time by the askpass nonce; this is the SSH equivalent:
 * `core.sshCommand` runs this check, which allows only `git@github.com` + `git-receive-pack` of
 * exactly the validated `repo`, then execs the real ssh. Pure and table-tested.
 * `argv` = the arguments git hands the ssh command.
 */
export function sshPushGateAllows(argv, repo) {
  if (!Array.isArray(argv) || argv.length < 2 || typeof repo !== 'string' || !/^[\w.-]+\/[\w.-]+$/.test(repo)) return false;
  const cmd = String(argv[argv.length - 1]);
  const host = String(argv[argv.length - 2]);
  // Only the options git itself passes (-o SendEnv=GIT_PROTOCOL, -p <port>, -4/-6) may precede.
  for (let i = 0; i < argv.length - 2; i++) {
    const a = String(argv[i]);
    if (a === '-4' || a === '-6') continue;
    if ((a === '-o' && String(argv[i + 1]) === 'SendEnv=GIT_PROTOCOL') || a === '-p') { i++; continue; }
    return false;
  }
  if (host.toLowerCase() !== 'git@github.com') return false;
  const m = /^git-receive-pack '\/?([^']+?)(?:\.git)?\/?'$/.exec(cmd);
  return !!m && m[1].toLowerCase() === repo.toLowerCase();
}

/** Source of the gate script (`node <file> <ssh args…>`); env NANO_SSH_ONLY_REPO = validated repo. */
export function sshPushGateScript() {
  return `const { spawnSync } = require('node:child_process');\n`
    + `const allows = ${sshPushGateAllows.toString()};\n`
    + `const argv = process.argv.slice(2);\n`
    + `if (!allows(argv, process.env.NANO_SSH_ONLY_REPO || '')) { process.stderr.write('git (nano broker): refused — the push destination changed after validation\\n'); process.exit(128); }\n`
    + `const r = spawnSync('ssh', argv, { stdio: 'inherit' });\n`
    + `process.exit(r.status == null ? 128 : r.status);\n`;
}
