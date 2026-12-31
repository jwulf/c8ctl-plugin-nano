// Issue #433: `gh` broker — agents use `gh` without any credential in the sandbox.
//
// The job sandbox (nano-coder #339 read confinement) makes `~/.config/gh` and
// friends unreadable, which is correct: code under test must never see the
// operator's token. So the worker puts a credential-less `gh` SHIM first on the
// harness PATH. The shim forwards argv + stdin + cwd over a per-job unix socket
// (inside the job's private TMPDIR, which every sandbox already lets the job
// write/connect to) to the WORKER (supervisor side), which runs the real `gh` with
// the host's credentials, streaming stdout/stderr/exit code back. Every call is
// audit-logged.
//
// Issue #449: the broker is PASS-THROUGH. Its job is credential isolation, not
// restricting what agents do: every built-in gh command runs, except a short
// deny-list of credential-exfiltration / host-code-execution / host-file forms.
//
//   evaluateGhPolicy  — pure deny-list kernel (argv → allow/deny + reason)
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
import { attributeParsedCall } from './gh-broker-attribution.mjs';

export const GH_BROKER_SOCKET_ENV = 'NANO_GH_BROKER_SOCK';
export const GH_BROKER_ENABLE_ENV = 'NANO_GH_BROKER';

// ── repo scope helpers ──────────────────────────────────────────────────────

/** Normalise `owner/repo`, `github.com/owner/repo`, `https://github.com/owner/repo(.git)`, `git@github.com:o/r.git` → `owner/repo` (lowercase); null when foreign host/unparseable. */
export function normalizeRepo(value) {
  if (typeof value !== 'string') return null;
  let s = value.trim();
  if (!s) return null;
  // scp-like `git@host:o/r` only; `ssh://` URLs go through URL parsing (host, optional port, path).
  const ssh = /^git@([^:/]+):(.+)$/.exec(s);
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

// Common value flags that are BOOLEAN for a specific command in gh (e.g. `workflow run --json`
// reads JSON inputs from stdin). Treating them as value flags would let them swallow — and hide
// from policy — the next option, so every parser goes through valueFlagsFor().
const BOOLEAN_OVERRIDES = { 'workflow run': ['--json'], 'repo edit': ['--template'] };

// Flags that take a value, per command (so positionals can be told from values).
const VALUE_FLAGS = {
  common: ['-R', '--repo', '--hostname', '-q', '--jq', '-t', '--template', '--json', '--format'],
  'issue view': [],
  'auth status': ['-h', '--hostname'],
  'auth token': ['-h', '--hostname', '-u', '--user'],
  'auth logout': ['-h', '--hostname', '-u', '--user'],
  'auth switch': ['-h', '--hostname', '-u', '--user'],
  'auth refresh': ['-h', '--hostname', '-s', '--scopes', '-r', '--remove-scopes'],
  'auth login': ['-h', '--hostname', '-p', '--git-protocol', '-s', '--scopes'],
  'issue list': ['-a', '--assignee', '-A', '--author', '-l', '--label', '-L', '--limit', '--mention', '-m', '--milestone', '-S', '--search', '-s', '--state', '--app'],
  'issue create': ['-a', '--assignee', '-b', '--body', '-F', '--body-file', '-l', '--label', '-m', '--milestone', '-p', '--project', '-T', '--template', '-t', '--title'],
  'issue edit': ['--add-assignee', '--add-label', '--add-project', '-b', '--body', '-F', '--body-file', '-m', '--milestone', '--remove-assignee', '--remove-label', '--remove-project', '-t', '--title'],
  'issue close': ['-c', '--comment', '-r', '--reason'],
  'issue reopen': ['-c', '--comment'],
  'repo deploy-key add': ['-t', '--title'],
  'repo view': ['-b', '--branch'],
  'repo edit': ['-d', '--description', '--default-branch', '-h', '--homepage', '--add-topic', '--remove-topic', '--visibility'],
  'secret list': ['-a', '--app', '-e', '--env', '-o', '--org'],
  'secret delete': ['-a', '--app', '-e', '--env', '-o', '--org'],
  'variable list': ['-e', '--env', '-o', '--org'],
  'variable get': ['-e', '--env', '-o', '--org'],
  'variable delete': ['-e', '--env', '-o', '--org'],
  'issue develop': ['-i', '--issue-repo', '--branch-repo', '-b', '--base', '-n', '--name'],
  'repo create': ['-p', '--template', '-d', '--description', '--homepage', '-t', '--team', '-g', '--gitignore', '-l', '--license', '-s', '--source', '-r', '--remote'],
  'attestation trusted-root': ['--tuf-root', '--tuf-url', '--hostname'],
  'attestation verify': ['-b', '--bundle', '--custom-trusted-root', '-o', '--owner', '-R', '--repo', '--signer-workflow', '--signer-repo', '--cert-identity', '--cert-oidc-issuer', '-d', '--digest-alg', '-L', '--limit', '--predicate-type'],
  'issue comment': ['-b', '--body', '-F', '--body-file'],
  'discussion create': ['-b', '--body', '-F', '--body-file', '-t', '--title', '-c', '--category', '-l', '--label'],
  'discussion edit': ['-b', '--body', '-F', '--body-file', '-t', '--title', '-c', '--category', '--add-label', '--remove-label'],
  'discussion comment': ['-b', '--body', '-F', '--body-file'],
  'discussion list': ['-A', '--author', '-c', '--category', '-l', '--label', '-s', '--state', '-L', '--limit', '--sort', '--order', '-S', '--search', '--after'],
  'discussion view': ['-L', '--limit', '--after', '--order'],
  'repo read-file': ['--ref', '-o', '--output'],
  'repo read-dir': ['--ref'],
  'event listen': ['--resource', '--event', '--subscription', '--count', '--timeout'],
  'event subscription create': ['--resource', '--event'],
  'pr view': [],
  'pr diff': ['--color'],
  'pr checks': ['-i', '--interval'],
  'pr list': ['-a', '--assignee', '-A', '--author', '-B', '--base', '-H', '--head', '-l', '--label', '-L', '--limit', '-S', '--search', '-s', '--state', '--app'],
  'pr comment': ['-b', '--body', '-F', '--body-file'],
  'pr review': ['-b', '--body', '-F', '--body-file'],
  'pr create': ['-a', '--assignee', '-B', '--base', '-b', '--body', '-F', '--body-file', '-H', '--head', '-l', '--label', '-m', '--milestone', '-p', '--project', '-r', '--reviewer', '-T', '--template', '-t', '--title'],
  'pr edit': ['--add-assignee', '--add-label', '--add-project', '--add-reviewer', '-B', '--base', '-b', '--body', '-F', '--body-file', '-m', '--milestone', '--remove-assignee', '--remove-label', '--remove-project', '--remove-reviewer', '-t', '--title'],
  'pr merge': ['-A', '--author-email', '-b', '--body', '-F', '--body-file', '--match-head-commit', '-t', '--subject'],
  'pr close': ['-c', '--comment'],
  'pr reopen': ['-c', '--comment'],
  'secret set': ['-a', '--app', '-b', '--body', '-e', '--env', '-f', '--env-file', '-o', '--org', '-r', '--repos', '-v', '--visibility'],
  'variable set': ['-b', '--body', '-e', '--env', '-f', '--env-file', '-o', '--org', '-r', '--repos', '-v', '--visibility'],
  'release create': ['-n', '--notes', '-F', '--notes-file', '--target', '-t', '--title', '--discussion-category', '--notes-start-tag'],
  'run view': ['-a', '--attempt', '-j', '--job'],
  'run list': ['-b', '--branch', '-c', '--commit', '--created', '-e', '--event', '-L', '--limit', '-s', '--status', '-u', '--user', '-w', '--workflow'],
  'run watch': ['-i', '--interval'],
  'search issues': ['--app', '--assignee', '--author', '--closed', '--commenter', '--created', '--interactions', '--involves', '--label', '--language', '-L', '--limit', '--match', '--mentions', '--milestone', '--comments', '--order', '--owner', '--project', '--reactions', '-R', '--repo', '--sort', '--state', '--team-mentions', '--updated', '--visibility'],
  'search prs': ['--app', '--assignee', '--author', '-B', '--base', '--checks', '--closed', '--commenter', '--created', '-H', '--head', '--interactions', '--involves', '--label', '--language', '-L', '--limit', '--match', '--mentions', '--merged-at', '--milestone', '--comments', '--order', '--owner', '--project', '--reactions', '-R', '--repo', '--review', '--review-requested', '--reviewed-by', '--sort', '--state', '--team-mentions', '--updated', '--visibility'],
  'search commits': ['--author', '--author-date', '--author-email', '--author-name', '--committer', '--committer-date', '--committer-email', '--committer-name', '--hash', '-L', '--limit', '--order', '--owner', '--parent', '-R', '--repo', '--sort', '--tree', '--visibility'],
  'search code': ['--extension', '--filename', '--language', '-L', '--limit', '--match', '--owner', '-R', '--repo', '--size'],
  'gist edit': ['-a', '--add', '-d', '--desc', '-f', '--filename', '-r', '--remove'],
  'gist create': ['-d', '--desc', '-f', '--filename'],
  'agent-task create': ['-F', '--from-file', '-b', '--base', '-a', '--custom-agent'],
  'workflow run': ['-F', '--field', '-f', '--raw-field', '-r', '--ref'],
  api: ['-X', '--method', '-f', '--raw-field', '-F', '--field', '-H', '--header', '--input', '--cache', '-p', '--preview'],
};

const own = (obj, k) => (typeof k === 'string' && Object.hasOwn(obj, k) ? obj[k] : undefined);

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

// ── policy (issue #449: pass-through, deny-list) ───────────────────────────
//
// The broker keeps the GitHub credential on the host; it does NOT restrict what agents do
// with GitHub. Any built-in gh command runs with the host credential, except the few forms
// that could hand the credential to the agent or run host code / read host files.

export const DENY_HINT = 'denied by the nano gh broker (credential isolation); everything else in gh works normally';

/** gh built-in top-level commands. Anything else is an alias or extension (host code) — denied. */
const GH_BUILTINS = new Set(['agent-task', 'api', 'attestation', 'auth', 'browse', 'cache', 'codespace', 'completion', 'config', 'discussion', 'event', 'gist', 'gpg-key', 'issue', 'label', 'licenses', 'org', 'pr', 'preview', 'project', 'release', 'repo', 'ruleset', 'run', 'search', 'secret', 'skill', 'ssh-key', 'status', 'variable', 'workflow']);

const OPERATOR_ONLY = 'the operator must do this, not an agent job';
const LASTING_CRED = `creates or changes a lasting credential on the operator's account; ${OPERATOR_ONLY}`;
const SECRETS = `plants or changes Actions secrets/variables; ${OPERATOR_ONLY}`;

/** Whole commands (or `cmd sub`) denied: credential exfiltration, host code execution, host filesystem I/O. */
const DENIED = new Map([
  ['auth token', 'prints the credential'],
  ['auth git-credential', 'prints the credential (git credential helper)'],
  ['auth login', 'changes the host credential'],
  ['auth logout', 'changes the host credential'],
  ['auth refresh', 'changes the host credential'],
  ['auth setup-git', 'changes the host git credential helper'],
  ['auth switch', 'changes the host credential'],
  ['extension', 'extensions run code on the host'],
  ['ext', 'extensions run code on the host'],
  ['extensions', 'extensions run code on the host'],
  ['alias', 'aliases can run shell commands on the host'],
  ['config set', 'changes the host gh configuration'],
  ['config clear-cache', 'changes the host gh configuration'],
  ['copilot', 'runs a downloaded program on the host'],
  ['codespace', 'opens host ssh/editor sessions and copies host files'],
  ['cs', 'opens host ssh/editor sessions and copies host files'],
  ['browse', 'opens a browser on the host'],
  ['pr co', 'checks out into a host directory; use git in your workspace'],
  ['co', 'checks out into a host directory; use git in your workspace'],
  ['pr checkout', 'checks out into a host directory; use git in your workspace'],
  ['repo clone', 'clones into a host directory; use git in your workspace'],
  ['release download', 'writes files on the host'],
  ['release upload', 'reads host files'],
  ['release verify-asset', 'opens and hashes a host file'],
  ['run download', 'writes files on the host'],
  ['attestation download', 'writes files on the host'],
  ['gist clone', 'clones into a host directory'],
  ['skill', 'installs agent skills into host directories'],
  ['issue artifact download', 'writes files on the host'],
  ['issue artifact create', 'reads host files'],
  ['issue artifact edit', 'reads host files (its file flags are not modelled by the broker)'],
  // Issue #510: lasting credentials / secrets — workforce jobs never need these.
  ['ssh-key add', LASTING_CRED], ['ssh-key delete', LASTING_CRED],
  ['gpg-key add', LASTING_CRED], ['gpg-key delete', LASTING_CRED],
  ['repo deploy-key add', LASTING_CRED], ['repo deploy-key delete', LASTING_CRED],
  ['secret set', SECRETS], ['secret delete', SECRETS],
  ['variable set', SECRETS], ['variable delete', SECRETS],
]);

/** Commands where a bare positional names a host file (only stdin `-` is allowed). */
const FILE_POSITIONAL = new Set(['gist create', 'ssh-key add', 'repo deploy-key add', 'gpg-key add', 'attestation verify']);
/** Host file/dir flags per command (read or write a host path regardless of value). */
const HOST_PATH_FLAGS = { 'gist edit': ['-a', '--add'], 'repo create': ['-s', '--source', '-c', '--clone'], 'repo fork': ['--clone'], 'attestation trusted-root': ['--tuf-root'], 'attestation verify': ['-b', '--bundle', '--custom-trusted-root'], 'repo read-file': ['-o', '--output'] };
/** Flags whose value names a repository (possibly HOST/OWNER/REPO) besides -R/--repo. */
export function valueFlagsFor(key) {
  const bool = Object.hasOwn(BOOLEAN_OVERRIDES, key) ? BOOLEAN_OVERRIDES[key] : [];
  const extra = Object.hasOwn(VALUE_FLAGS, key) && key !== 'common' ? VALUE_FLAGS[key] : [];
  return [...VALUE_FLAGS.common, ...extra].filter((f) => !bool.includes(f));
}
const REPO_VALUE_FLAGS = { 'issue develop': ['-i', '--issue-repo', '--branch-repo'], 'repo create': ['-p', '--template'] };
/** Flags that read a host file (the shim inlines readable files as stdin first). */
const HOST_FILE_FLAGS = new Set(['-F', '--from-file', '--body-file', '--input', '--env-file', '--notes-file', '--template-file']);
const FILE_FLAG_CMDS = { '-F': new Set(['issue', 'pr', 'release', 'discussion', 'agent-task']) };

/**
 * Built-in subcommands per gh group (canonical names). gh registers operator aliases beneath
 * built-in groups (`issue local` → shell alias), so the full command path must be verified
 * built-in, not just the top-level name. Unknown subcommands fail closed.
 */
const GH_SUBCOMMANDS = {
  'agent-task': ['create', 'list', 'view'],
  attestation: ['download', 'verify', 'trusted-root'],
  auth: ['login', 'logout', 'refresh', 'setup-git', 'status', 'switch', 'token', 'git-credential'],
  cache: ['delete', 'list'],
  config: ['get', 'set', 'list', 'clear-cache'],
  discussion: ['comment', 'create', 'edit', 'list', 'view'],
  event: ['listen', 'subscription'],
  gist: ['clone', 'create', 'delete', 'edit', 'list', 'rename', 'view'],
  'gpg-key': ['add', 'delete', 'list'],
  issue: ['artifact', 'close', 'comment', 'create', 'delete', 'develop', 'edit', 'list', 'lock', 'pin', 'reopen', 'status', 'transfer', 'unlock', 'unpin', 'view'],
  label: ['clone', 'create', 'delete', 'edit', 'list'],
  org: ['list'],
  pr: ['checkout', 'checks', 'close', 'comment', 'create', 'diff', 'edit', 'list', 'lock', 'merge', 'ready', 'reopen', 'revert', 'review', 'status', 'unlock', 'update-branch', 'view'],
  preview: ['prompter'],
  project: ['close', 'copy', 'create', 'delete', 'edit', 'field-create', 'field-delete', 'field-list', 'item-add', 'item-archive', 'item-create', 'item-delete', 'item-edit', 'item-list', 'link', 'list', 'mark-template', 'unlink', 'view'],
  release: ['create', 'delete', 'delete-asset', 'download', 'edit', 'list', 'upload', 'view', 'verify', 'verify-asset'],
  repo: ['archive', 'autolink', 'clone', 'create', 'delete', 'deploy-key', 'edit', 'fork', 'gitignore', 'license', 'list', 'read-dir', 'read-file', 'rename', 'set-default', 'sync', 'unarchive', 'view'],
  ruleset: ['check', 'list', 'view'],
  run: ['cancel', 'delete', 'download', 'list', 'rerun', 'view', 'watch'],
  search: ['code', 'commits', 'issues', 'prs', 'repos'],
  secret: ['delete', 'list', 'set'],
  skill: ['install', 'list', 'preview', 'publish', 'search', 'update'],
  'ssh-key': ['add', 'delete', 'list'],
  variable: ['delete', 'get', 'list', 'set'],
  workflow: ['disable', 'enable', 'list', 'run', 'view'],
};
/** gh's built-in subcommand aliases → canonical name (so every guard keys on one name). */
const SUB_ALIASES = { new: 'create', ls: 'list', co: 'checkout', remove: 'delete', rm: 'delete' };
const HELP_RE = /^(--help|-h)(=.*)?$/;
/** Nested built-in groups → their executable leaves (unknown leaves are aliases: fail closed). */
const GH_NESTED = {
  'event subscription': ['create', 'delete', 'list', 'view'],
  'issue artifact': ['create', 'delete', 'download', 'edit', 'list', 'view'],
  'repo autolink': ['create', 'delete', 'list', 'view'],
  'repo deploy-key': ['add', 'delete', 'list'],
  'repo gitignore': ['list', 'view'],
  'repo license': ['list', 'view'],
};
/** Commands whose positional operand is a repository ([HOST/]OWNER/REPO, any host label). */
const REPO_OPERAND_CMDS = new Set(['repo', 'label clone', 'issue transfer']);
/** Commands whose positionals are repository-internal paths, never repo/host selectors. */
const PATH_OPERAND_CMDS = new Set(['repo read-file', 'repo read-dir']);

/**
 * The host gh sends an event request to for a --resource value, mirroring gh's ResourceHost
 * (Go url.Parse: any `scheme://host` or scheme-relative `//host` names a host). Foreign hosts
 * and unparseable authorities are returned (deny); host-less values fall back to the selector checks.
 */
function foreignResourceHost(value) {
  const s = String(value).trim();
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(s) || s.startsWith('//')) {
    let u; try { u = new URL(s.startsWith('//') ? `https:${s}` : s); } catch { return s; }
    if (!u.hostname) return s;
    return isGithubHost(u.hostname) ? null : u.hostname;
  }
  return foreignSelectorHost(s) || foreignRepoHost(s);
}

const deny = (reason, extra = {}) => ({ allow: false, reason: `${reason} — ${DENY_HINT}`, ...extra });

// ── issue #777: PR state the nano-workforce app owns ────────────────────────
// The app requests reviews and promotes drafts itself, once its own review of the head is done.
const APP_OWNS_REVIEWERS = 'agents must not change a pull request\'s reviewers, because an early or repeated request reviews the wrong head; the nano-workforce app requests reviews itself';
const APP_OWNS_READY = 'agents must not change a pull request\'s draft state, because the draft holds external review back until the local review is done; the nano-workforce app marks the pull request ready itself';
const denyAppOwned = (what, rule) => ({ allow: false, reason: `${what}: ${rule}. Leave it as it is and carry on — denied by the nano gh broker (workforce rule)` });
const REVIEWER_FLAGS = { 'pr edit': ['--add-reviewer', '--remove-reviewer'], 'pr create': ['-r', '--reviewer'] };
/** GraphQL counterparts of the denied commands (case-insensitive, like DENIED_GRAPHQL_MUTATIONS). */
const APP_OWNED_MUTATIONS = [
  [/\b(requestReviews|requestReviewsByLogin)\b/i, APP_OWNS_REVIEWERS],
  [/\b(markPullRequestReadyForReview|convertPullRequestToDraft)\b/i, APP_OWNS_READY],
];

/** Denial for a call that changes a PR's reviewers or draft state (issue #777), else null. */
function appOwnedDenial(key, flags, endpoint, ctx) {
  if (key === 'pr ready') return denyAppOwned('gh pr ready', APP_OWNS_READY);
  const reviewerFlag = flags.find((f) => own(REVIEWER_FLAGS, key)?.includes(f.name));
  if (reviewerFlag) return denyAppOwned(`gh ${key} ${reviewerFlag.name}`, APP_OWNS_REVIEWERS);
  if (key !== 'api' || typeof endpoint !== 'string') return null;
  const path = normalizeApiPath(expandApiBranch(endpoint, ctx.cwdBranch));
  if (path === 'graphql') {
    for (const doc of graphqlDocuments(flags, ctx.stdin)) {
      for (const [re, rule] of APP_OWNED_MUTATIONS) { const m = re.exec(stripGraphqlNoise(doc)); if (m) return denyAppOwned(`gh api graphql mutation ${m[1]}`, rule); }
    }
    return null;
  }
  const method = apiMethod(flags);
  if (method !== 'GET' && method !== 'HEAD' && /(^|\/)pulls\/[^/]+\/requested_reviewers$/.test(path)) return denyAppOwned(`gh api ${method} /${path}`, APP_OWNS_REVIEWERS);
  return null;
}
const MISSING_OPERAND_DENY = (name) => `flag ${name} needs an argument`;
const flagValues = (flags, ...names) => flags.filter((f) => names.includes(f.name)).map((f) => f.value);
const hasFlag = (flags, ...names) => flags.some((f) => names.includes(f.name));
/** Top-level gh commands that are leaves (take flags directly); every other built-in is a group. */
const GH_LEAF_CMDS = new Set(['api', 'status', 'completion', 'licenses']);
const isGithubHost = (h) => /^(www\.)?github\.com$/i.test(String(h).trim());

/** A `-R/--repo` value naming a non-github.com host. */
function foreignRepoHost(value) {
  const s = String(value).trim();
  const ssh = /^(?:ssh:\/\/)?git@([^:/]+)[:/]/.exec(s);
  if (ssh) return isGithubHost(ssh[1]) ? null : ssh[1];
  if (/^[a-z]+:\/\//i.test(s)) { try { const h = new URL(s).hostname; return isGithubHost(h) ? null : h; } catch { return s; } }
  const parts = s.split('/');
  if (parts.length >= 3) return isGithubHost(parts[0]) ? null : parts[0];
  return null;
}

/** A positional selector naming a non-github.com host (URL, ssh remote, or HOST/OWNER/REPO[/…]). */
function foreignSelectorHost(value) {
  const s = String(value).trim();
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(s) || /^(?:ssh:\/\/)?git@/.test(s)) return foreignRepoHost(s);
  const m = /^([^/\s]+\.[^/\s]+)\/[^/\s]+\/[^/\s]+/.exec(s);
  return m && !isGithubHost(m[1]) ? m[1] : null;
}

// PR commands whose default selector is "the current branch" — the real gh runs from a
// neutral cwd, so the broker fills in the agent's branch.
const PR_SELECTOR_CMDS = new Set(['pr view', 'pr diff', 'pr checks', 'pr comment', 'pr review', 'pr edit', 'pr merge', 'pr ready', 'pr close', 'pr reopen', 'pr update-branch', 'pr lock', 'pr unlock']);

/**
 * Pure policy kernel (deny-list).
 *   argv  — the agent's gh argv (without `gh`)
 *   scope — buildGhScope(...) (unused by the policy; kept for the caller contract)
 *   ctx   — { env: { GH_REPO, GH_HOST }, cwdRepos, cwdBranch, stdin (decoded text) }
 * Returns { allow, reason, kind, repo, argv (to execute), env (extra exec env) }.
 */
/** #477: true only when the policy RESOLVED the command path to exactly `pr create` (not any argv mentioning both words). */
export function isPrCreateDecision(decision) {
  if (!decision || decision.allow !== true || decision.command !== 'pr create') return false;
  // A `--dry-run` preview is not an intent to publish (last value wins, like gh). Parsed
  // value-aware so a title/body OPERAND that reads `--dry-run` is never taken for the flag.
  const argv = Array.isArray(decision.argv) ? decision.argv : [];
  const at = argv.findIndex((a, i) => a === 'create' && argv.slice(0, i).includes('pr'));
  const { flags } = parseArgs(at >= 0 ? argv.slice(at + 1) : argv, valueFlagsFor('pr create'));
  let dry = false;
  for (const f of flags) {
    if (f.name !== '--dry-run') continue;
    dry = f.value === true ? true : !/^(false|0|f|no)$/i.test(String(f.value));
  }
  return !dry;
}

export function evaluateGhPolicy(argv, scope, ctx = {}) {
  // gh accepts its persistent `-R/--repo` between command names (`gh pr -R o/r view 1`).
  // Policy is evaluated on the canonical order (flag after the subcommand path), but a decision
  // that does not rewrite the argv forwards the agent's ORIGINAL argv byte-for-byte.
  const hoisted = hoistRepoFlag(argv);
  const d = evaluateGhPolicyCanonical(hoisted, scope, ctx);
  if (hoisted !== argv && d.allow && Array.isArray(d.argv) && d.argv.length === hoisted.length && d.argv.every((a, i) => a === hoisted[i])) return { ...d, argv: [...argv] };
  return d;
}

/** Move a leading `-R v` / `--repo v` / `--repo=v` / `-Rv` sitting between a gh group and its subcommand to after the path. */
function hoistRepoFlag(argv) {
  if (!Array.isArray(argv) || argv.some((a) => typeof a !== 'string') || argv.length < 3) return argv;
  const cmd = argv[0];
  if (!GH_BUILTINS.has(cmd) || GH_LEAF_CMDS.has(cmd) || cmd === 'api') return argv;
  const moved = [];
  let i = 1;
  while (i < argv.length) {
    const a = argv[i];
    if ((a === '-R' || a === '--repo') && i + 1 < argv.length && !argv[i + 1].startsWith('-')) { moved.push(a, argv[i + 1]); i += 2; continue; }
    if (/^--repo=./.test(a) || /^-R[^-=]/.test(a)) { moved.push(a); i += 1; continue; }
    break;
  }
  if (!moved.length || i >= argv.length || argv[i].startsWith('-')) return argv;
  const sub = argv[i];
  const depth = Object.hasOwn(GH_NESTED, `${cmd} ${sub}`) && typeof argv[i + 1] === 'string' && !argv[i + 1].startsWith('-') ? 2 : 1;
  const path = argv.slice(i, i + depth);
  return [cmd, ...path, ...moved, ...argv.slice(i + depth)];
}

// ── issue #510: `gh api` writes that create lasting credentials or reach secrets ──
const API_BODY_FLAGS = ['-f', '--raw-field', '-F', '--field', '--input'];
/** Write endpoints (normalized path) denied for any non-GET/HEAD method. */
const SENSITIVE_API_PATHS = [
  [/^user(\/|$)/, 'account settings and keys (/user/*)'],
  [/^authorizations(\/|$)/, 'OAuth authorizations'],
  [/^applications(\/|$)/, 'OAuth application grants/tokens'],
  [/^repos\/[^/]+\/[^/]+\/keys(\/|$)/, 'repository deploy keys'],
  [/^(repos\/[^/]+\/[^/]+|orgs\/[^/]+)\/(actions|dependabot|codespaces)\/(secrets|variables)(\/|$)/, 'Actions secrets/variables'],
  [/^repos\/[^/]+\/[^/]+\/environments\/[^/]+\/(secrets|variables)(\/|$)/, 'environment secrets/variables'],
  [/^(repos\/[^/]+\/[^/]+|orgs\/[^/]+)\/hooks(\/|$)/, 'webhooks'],
  [/^repos\/[^/]+\/[^/]+\/collaborators(\/|$)/, 'repository collaborators'],
  [/^repos\/[^/]+\/[^/]+\/invitations(\/|$)/, 'repository invitations'],
  [/^orgs\/[^/]+\/(members|memberships|invitations|outside_collaborators|credential-authorizations|personal-access-tokens?)(\/|$)/, 'organization membership/credentials'],
];
/** GraphQL mutations denied by name (case-insensitive). */
export const DENIED_GRAPHQL_MUTATIONS = [
  'addDeployKey', 'deleteDeployKey',
  'createIpAllowListEntry', 'updateIpAllowListEntry', 'deleteIpAllowListEntry',
  'updateIpAllowListEnabledSetting', 'updateIpAllowListForInstalledAppsEnabledSetting',
  'updateRepositoryCollaborator', 'addCollaborator', 'removeCollaborator', 'inviteEnterpriseAdmin', 'addEnterpriseAdmin',
  'createRepositoryRuleset', 'updateRepositoryRuleset', 'deleteRepositoryRuleset',
  'updateOrganizationAllowPrivateRepositoryForkingSetting', 'updateEnterpriseOwnerOrganizationRole',
];
const GRAPHQL_DENY_RE = new RegExp(`\\b(${DENIED_GRAPHQL_MUTATIONS.join('|')})\\b`, 'i');

/** Normalize a `gh api` endpoint to a lowercase relative path (no host, query, %-escapes, dup/edge slashes). */
export function normalizeApiPath(ep) {
  let s = String(ep ?? '').trim();
  for (let i = 0; i < 5; i++) { let d; try { d = decodeURIComponent(s); } catch { break; } if (d === s) break; s = d; }
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(s)) { try { s = new URL(s).pathname; } catch { /* keep */ } }
  s = s.replace(/[?#].*$/, '').replace(/\\/g, '/').replace(/\/+/g, '/').replace(/^\/|\/$/g, '');
  s = s.replace(/^api\/v3\//i, '');
  const parts = [];
  for (const seg of s.split('/')) { if (seg === '.' || seg === '') continue; if (seg === '..') parts.pop(); else parts.push(seg); }
  return parts.join('/').toLowerCase();
}

/** The effective HTTP method of a `gh api` call (gh: -X wins, else POST when a body flag is present). */
export function apiMethod(flags) {
  const m = flagValues(flags, '-X', '--method').filter((v) => typeof v === 'string').pop();
  if (m) return m.trim().toUpperCase();
  return flags.some((f) => API_BODY_FLAGS.includes(f.name)) ? 'POST' : 'GET';
}

/** Strip GraphQL comments and string literals (block and plain), leaving only executable tokens. */
export function stripGraphqlNoise(doc) {
  return String(doc).replace(/"""(?:\\"""|[\s\S])*?(?:"""|$)|"(?:\\.|[^"\\\n])*(?:"|$)|#[^\n]*/g, ' ');
}

/** The GraphQL documents a `gh api graphql` call executes: `query`/`--raw-field query=` values,
 *  `-F query=@-` (raw stdin) and `--input -` (JSON-decoded `query`; unparseable → raw, fail closed). */
export function graphqlDocuments(flags, stdin) {
  const docs = [];
  const raw = typeof stdin === 'string' ? stdin : '';
  for (const f of flags) {
    if (!API_BODY_FLAGS.includes(f.name)) continue;
    const v = String(f.value);
    if (f.name === '--input') {
      if (v !== '-') continue;
      let j; try { j = JSON.parse(raw); } catch { docs.push(raw); continue; }
      if (j && typeof j === 'object' && !Array.isArray(j) && typeof j.query === 'string') docs.push(j.query);
      else if (!(j && typeof j === 'object' && !Array.isArray(j) && j.query === undefined)) docs.push(raw);
      continue;
    }
    const eq = v.indexOf('=');
    if (eq < 0 || v.slice(0, eq).trim().toLowerCase() !== 'query') continue;
    const val = v.slice(eq + 1);
    if ((f.name === '-F' || f.name === '--field') && val === '@-') docs.push(raw);
    else docs.push(val);
  }
  return docs;
}

/** A `gh api` endpoint with `{branch}` substituted exactly as execution does: every endpoint policy matches on this. */
export function expandApiBranch(ep, cwdBranch) {
  return typeof ep === 'string' && cwdBranch ? ep.split('{branch}').join(encodeURIComponent(cwdBranch)) : ep;
}

/** Deny reason for a `gh api` call that writes credentials/secrets (issue #510), else null.
 *  `stdin` is the DECODED request body; `cwdBranch` substitutes `{branch}` exactly as execution does. */
export function sensitiveApiWrite(ep, flags, stdin, cwdBranch) {
  if (typeof ep !== 'string') return null;
  const path = normalizeApiPath(expandApiBranch(ep, cwdBranch));
  const method = apiMethod(flags);
  if (path === 'graphql') {
    for (const doc of graphqlDocuments(flags, stdin)) {
      const m = GRAPHQL_DENY_RE.exec(stripGraphqlNoise(doc));
      if (m) return `gh api graphql mutation ${m[1]}: creates or changes lasting access or credentials; ${OPERATOR_ONLY}`;
    }
    return null;
  }
  if (method === 'GET' || method === 'HEAD') return null;
  for (const [re, what] of SENSITIVE_API_PATHS) if (re.test(path)) return `gh api ${method} /${path}: writes ${what} (lasting credentials/secrets); ${OPERATOR_ONLY}`;
  return null;
}

/** The shim sends stdin base64-encoded: policy must inspect the bytes the child will receive. */
export function decodeStdin(b64) {
  if (typeof b64 !== 'string') return undefined;
  try { return Buffer.from(b64, 'base64').toString('utf8'); } catch { return ''; }
}

function evaluateGhPolicyCanonical(argv, scope, ctx = {}) {
  if (!Array.isArray(argv) || argv.some((a) => typeof a !== 'string')) return deny('malformed argv');
  const env = ctx.env || {};
  if (env.GH_HOST && !isGithubHost(env.GH_HOST)) return deny(`GH_HOST=${env.GH_HOST}: only github.com is brokered`);
  if (argv.length === 0) return deny('no command');
  const cmd = argv[0];
  if (cmd === '--version' || cmd === 'version') return { allow: true, kind: 'read', reason: 'version', repo: null, argv: ['--version'], env: {} };
  if (cmd === 'help' || cmd === '--help' || cmd === '-h') return { allow: true, kind: 'read', reason: 'help', repo: null, argv: ['--help'], env: {} };
  if (cmd.startsWith('-')) return deny(`global flag ${cmd} before the command is not supported by the broker; put the command first`);
  const isGroup = GH_BUILTINS.has(cmd) && !GH_LEAF_CMDS.has(cmd);
  if (DENIED.has(cmd)) return deny(`gh ${cmd}: ${DENIED.get(cmd)}`);
  if (!GH_BUILTINS.has(cmd)) return deny(`gh ${cmd}: not a built-in gh command (aliases and extensions run host code)`);
  // Group help (`gh pr --help`, `gh auth -h token …`): canonicalized, every other argument dropped.
  if (isGroup && typeof argv[1] === 'string' && HELP_RE.test(argv[1])) {
    if (argv[1].includes('=')) return deny('--help=<value> is not supported by the broker; use plain --help');
    return { allow: true, kind: 'read', reason: 'help', repo: null, argv: [cmd, '--help'], env: {} };
  }
  // gh accepts flags between command names (`gh pr -R x checkout 1`): resolve the command path
  // strictly — a group's subcommand must come right after it, or the deny-list could be evaded.
  if (isGroup && typeof argv[1] === 'string' && argv[1].startsWith('-')) return deny(`flag ${argv[1]} before the gh ${cmd} subcommand is not supported by the broker; put the subcommand first`);
  // Normalize built-in subcommand aliases (`gist new` → `gist create`) so every guard applies.
  if (isGroup && typeof argv[1] === 'string' && Object.hasOwn(SUB_ALIASES, argv[1])) argv = [cmd, SUB_ALIASES[argv[1]], ...argv.slice(2)];
  let sub = argv[1];
  if (isGroup && typeof sub === 'string' && !GH_SUBCOMMANDS[cmd]?.includes(sub)) return deny(`gh ${cmd} ${sub}: not a built-in gh subcommand (aliases beneath built-in groups run host code)`);
  // Nested groups (`repo autolink <leaf>`): verify the path through its executable leaf — gh
  // registers operator aliases beneath nested groups too.
  let depth = isGroup ? 2 : 1;
  const nestedKey = `${cmd} ${sub}`;
  if (isGroup && Object.hasOwn(GH_NESTED, nestedKey)) {
    let leaf = argv[2];
    if (typeof leaf === 'string' && HELP_RE.test(leaf)) {
      if (leaf.includes('=')) return deny('--help=<value> is not supported by the broker; use plain --help');
      return { allow: true, kind: 'read', reason: 'help', repo: null, argv: [cmd, sub, '--help'], env: {} };
    }
    if (typeof leaf === 'string' && leaf.startsWith('-')) return deny(`flag ${leaf} before the gh ${nestedKey} subcommand is not supported by the broker; put the subcommand first`);
    if (typeof leaf === 'string' && Object.hasOwn(SUB_ALIASES, leaf)) { leaf = SUB_ALIASES[leaf]; argv = [cmd, sub, leaf, ...argv.slice(3)]; }
    if (typeof leaf === 'string' && !GH_NESTED[nestedKey].includes(leaf)) return deny(`gh ${nestedKey} ${leaf}: not a built-in gh subcommand (aliases beneath built-in groups run host code)`);
    if (typeof leaf === 'string') { sub = `${sub} ${leaf}`; depth = 3; }
  }
  const isApi = cmd === 'api';
  const key = isApi ? 'api' : (isGroup ? `${cmd} ${sub}` : cmd);
  const path = argv.slice(0, depth);
  const rest = argv.slice(depth);
  const keyValueFlags = own(VALUE_FLAGS, key) || [];
  const { flags, positionals, items, missingOperand } = parseArgs(rest, valueFlagsFor(key));
  // Help is recognized value-aware (a `-b --help` body is an operand, not a help request) and
  // canonicalized to `gh <path> --help` with every other argument dropped.
  const helpFlags = flags.filter((f) => f.name === '--help' || (f.name === '-h' && !keyValueFlags.includes('-h')));
  if (helpFlags.length) {
    if (helpFlags.some((f) => f.value !== true)) return deny('--help=<value> is not supported by the broker; use plain --help');
    return { allow: true, kind: 'read', reason: 'help', repo: null, argv: [...path, '--help'], env: {} };
  }
  const whole = DENIED.get(cmd) ?? (typeof sub === 'string' ? DENIED.get(`${cmd} ${sub}`) : undefined);
  if (whole) return deny(`gh ${DENIED.has(cmd) ? cmd : `${cmd} ${sub}`}: ${whole}`);
  const appOwned = appOwnedDenial(key, flags, positionals[0], ctx);
  if (appOwned) return appOwned;
  if (missingOperand) return deny(MISSING_OPERAND_DENY(missingOperand));

  // Credential exfiltration.
  if (cmd === 'auth' && sub === 'status' && hasFlag(flags, '-t', '--show-token')) return deny('gh auth status --show-token prints the credential');
  // gh's jq/template evaluators can read the credentialed environment; the shim applies them sandbox-side.
  if (hasFlag(flags, '-q', '--jq')) return deny('-q/--jq must not reach the host (gh jq can read the credentialed environment); pipe the output to jq instead');
  if (hasFlag(flags, '--template', '-t') && (isApi || hasFlag(flags, '--json', '--format'))) return deny('-t/--template must not reach the host (templates can read the credentialed environment); format the output in your sandbox');
  // Foreign hosts would receive the credential.
  for (const h of flagValues(flags, '--hostname', ...(keyValueFlags.includes('-h') ? ['-h'] : []))) if (!isGithubHost(h)) return deny(`--hostname ${h}: only github.com is brokered`);
  for (const r of flagValues(flags, '-R', '--repo', ...(own(REPO_VALUE_FLAGS, key) || []))) { const h = foreignRepoHost(r); if (h) return deny(`repo ${r}: host ${h} is not brokered (only github.com)`); }
  // Host-bearing selectors (issue/PR/repo URLs, HOST/OWNER/REPO) pick gh's host themselves.
  const pathOperands = PATH_OPERAND_CMDS.has(key);
  if (!pathOperands && (REPO_OPERAND_CMDS.has(cmd) || REPO_OPERAND_CMDS.has(key))) for (const p of positionals) { const h = foreignRepoHost(p); if (h) return deny(`repo ${p}: host ${h} is not brokered (only github.com)`); }
  if (!isApi && !pathOperands) for (const p of positionals) { const h = foreignSelectorHost(p); if (h && !(cmd === 'gist' && /^gist\.github\.com$/i.test(h))) return deny(`selector ${p}: host ${h} is not brokered (only github.com)`); }
  // `gh event … --resource URL` picks gh's request host from the URL (overriding GH_HOST).
  for (const v of flagValues(flags, '--resource')) { const h = typeof v === 'string' ? foreignResourceHost(v) : null; if (h) return deny(`--resource ${v}: host ${h} is not brokered (only github.com)`); }
  if (env.GH_REPO) { const h = foreignRepoHost(env.GH_REPO); if (h) return deny(`GH_REPO=${env.GH_REPO}: host ${h} is not brokered (only github.com)`); }
  if (key === 'config get' && positionals.some((p) => /token/i.test(p))) return deny('gh config get oauth_token prints the credential');
  // Host code / browser / editor.
  if (hasFlag(flags, '--web', '--editor') || flags.some((f) => (f.name === '-w' || f.name === '-e') && f.value === true)) return deny('--web/--editor would open a browser/editor on the host');
  // Host file reads (the shim inlines sandbox files as stdin, so only `-` reaches here legitimately).
  for (const f of flags) {
    if (/attach/i.test(f.name)) return deny(`${f.name}: attachments would be opened on the host`);
    if (HOST_FILE_FLAGS.has(f.name) && (f.name !== '-F' || (!isApi && FILE_FLAG_CMDS['-F'].has(cmd))) && f.value !== '-') return deny(`${f.name} ${f.value}: the broker never opens a host path; pipe the content on stdin ('-') — the shim inlines readable files automatically`);
    if ((f.name === '-f' && cmd === 'secret' || f.name === '-f' && cmd === 'variable') && typeof f.value === 'string' && f.value !== '-') return deny(`${f.name} ${f.value}: the broker never opens a host path`);
  }
  if (isApi) {
    for (const v of flagValues(flags, '-F', '--field')) if (/^[^=]*=@/.test(String(v)) && !/^[^=]*=@-$/.test(String(v))) return deny(`gh api -F ${v}: @file references are resolved on the host; inline the value or use @-`);
    const ep = positionals[0];
    const sensitive = sensitiveApiWrite(ep, flags, ctx.stdin, ctx.cwdBranch);
    if (sensitive) return deny(sensitive);
    if (typeof ep === 'string' && /^[a-z][a-z0-9+.-]*:/i.test(ep)) {
      if (!/^https:\/\//i.test(ep)) return deny('gh api: only https:// URLs are brokered (a plaintext URL would expose the credential)');
      let u; try { u = new URL(ep); } catch { return deny('gh api: bad URL'); }
      if (!/^api\.github\.com$/i.test(u.hostname) && !isGithubHost(u.hostname)) return deny(`gh api: host ${u.hostname} is not brokered (only github.com)`);
    }
  }
  // `--fill*` computes title/body from local git, which the neutral exec cwd cannot see.
  if (key === 'pr create' && flags.some((f) => /^--fill(-first|-verbose)?$/.test(f.name))) return deny('gh pr create --fill: the broker runs gh outside your checkout so it cannot read your commits; pass --title and --body (or --body-file) explicitly');
  if (key === 'release create' && positionals.slice(1).some((p) => p !== '-')) return deny(`gh release create: asset arguments are read on the host`);
  if (cmd === 'workflow' && sub === 'run') for (const v of flagValues(flags, '-F', '--field')) if (/^[^=]*=@/.test(String(v))) return deny(`gh workflow run -F ${v}: @file references are resolved on the host; inline the value`);
  for (const n of own(HOST_PATH_FLAGS, key) || []) if (hasFlag(flags, n) || rest.some((a) => a === n || a.startsWith(`${n}=`))) return deny(`gh ${key} ${n}: reads or writes a host path`);
  if (key === 'gist edit') {
    if (positionals.slice(1).some((p) => p !== '-')) return deny('gh gist edit: file arguments are read on the host; pipe the content on stdin (\'-\')');
    if (!hasFlag(flags, '-r', '--remove') && positionals[1] !== '-') return deny('gh gist edit without a source would open an editor on the host; pipe the content on stdin (\'-\')');
  }
  if (FILE_POSITIONAL.has(key) && positionals.some((p) => p !== '-')) return deny(`gh ${key}: file arguments are read on the host; pipe the content on stdin ('-')`);

  // Repo context: the real gh runs from a neutral cwd, so pass the agent's repo as GH_REPO.
  const execEnv = {};
  let repo = null;
  const explicit = flagValues(flags, '-R', '--repo')[0];
  if (explicit) repo = normalizeRepo(String(explicit));
  else if (env.GH_REPO) { repo = normalizeRepo(String(env.GH_REPO)); execEnv.GH_REPO = String(env.GH_REPO); }
  else {
    const origin = (ctx.cwdRepos || []).find((r) => r && !r.startsWith('!foreign:'));
    if (origin) { repo = origin; execEnv.GH_REPO = origin; }
  }
  let out = [...argv];
  // `gh pr <x>` with no selector means "this branch's PR": supply the agent's branch.
  if (PR_SELECTOR_CMDS.has(key) && positionals.length === 0 && ctx.cwdBranch) out = [...path, ctx.cwdBranch, ...rest];
  // `gh pr create` without --head would infer it from the (neutral) cwd.
  if (key === 'pr create' && !hasFlag(flags, '-H', '--head') && ctx.cwdBranch) out = insertFlags(out, ['--head', ctx.cwdBranch]).argv;
  // Selector-less `gh auth status` enumerates every configured host: pin it to github.com.
  if (key === 'auth status' && !hasFlag(flags, '-h', '--hostname')) out = insertFlags(out, ['--hostname', 'github.com']).argv;
  // `gh api …{branch}…` resolves {branch} from local git in the (neutral) cwd: substitute it.
  if (isApi && ctx.cwdBranch) {
    let done = false;
    const sub = (e) => e.split('{branch}').join(encodeURIComponent(ctx.cwdBranch));
    out = [cmd, ...items.flatMap((it) => {
      if (done || !it.pos) return it.raw;
      if (it.raw[0] === '--') { done = true; return it.raw.length > 1 ? ['--', sub(it.raw[1]), ...it.raw.slice(2)] : it.raw; }
      if (it.raw.length === 1) { done = true; return [sub(it.raw[0])]; }
      return it.raw;
    })];
  }
  void scope; // eslint: kept for the caller contract
  return { allow: true, kind: 'pass-through', reason: key, command: key, repo, argv: out, env: execEnv };
}

/**
 * Issue #777: the argv and stdin to execute for an ALLOWED call, with the agent attribution marker
 * on any comment/review it posts. Both are returned as given when nothing changes.
 *   argv  — the decision's argv; stdin — the decoded request stdin (or undefined)
 */
export function attributeGhCall(argv, stdin) {
  const canonical = hoistRepoFlag(argv);
  const isApi = canonical[0] === 'api';
  const head = isApi ? 1 : 2;
  const key = isApi ? 'api' : canonical.slice(0, 2).join(' ');
  const { items, flags, positionals } = parseArgs(canonical.slice(head), valueFlagsFor(key));
  const r = attributeParsedCall({ key, items, stdin, ...(isApi ? { method: apiMethod(flags), path: normalizeApiPath(positionals[0]) } : {}) });
  const args = [...canonical.slice(0, head), ...r.args];
  // Only an actual edit replaces the caller's argv: the rebuild also splits short clusters (`-iX`).
  const same = args.join('\0') === [...canonical.slice(0, head), ...items.flatMap((it) => it.raw)].join('\0');
  return { argv: same ? argv : args, stdin: r.stdin };
}

/**
 * Insert broker-added flags before the first `--` terminator of a rebuilt argv (argv[0..1] are
 * cmd/sub), else append. A `--` consumed as a value flag's operand is not a terminator.
 * Returns { argv, at } (the insertion index).
 */
export function insertFlags(argv, add) {
  const vf = new Set(valueFlagsFor(`${argv[0]} ${argv[1]}`));
  let at = argv.length;
  for (let i = 2; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--') { at = i; break; }
    if (vf.has(a)) i++; // `--flag value` / `-f value` (attached/`=` forms are one token)
  }
  return { argv: [...argv.slice(0, at), ...add, ...argv.slice(at)], at };
}

/**
 * Shim-side rewrite (value-aware, shared parser): file flags (`issue`/`pr` -F/--body-file,
 * `api --input`) become `-` and the named file is returned so the shim reads it in the sandbox.
 */
export function shimRewriteFiles(argv) {
  const cmd = argv[0];
  // Commands whose content comes from stdin (no file flag): forward the caller's stdin.
  if ((cmd === 'gist' && (argv[1] === 'create' || argv[1] === 'edit') && argv.slice(2).includes('-'))
    || ((cmd === 'ssh-key' || cmd === 'gpg-key') && argv[1] === 'add' && argv.slice(2).includes('-'))
    || (cmd === 'repo' && argv[1] === 'deploy-key' && argv[2] === 'add' && argv.slice(3).includes('-'))
    || ((cmd === 'secret' || cmd === 'variable') && argv[1] === 'set' && parseArgs(argv.slice(2), valueFlagsFor(`${cmd} set`)).flags.some((f) => (f.name === '-f' || f.name === '--env-file') && f.value === '-'))
    // Issue #455: `gh workflow run --json` reads the workflow inputs as JSON from stdin.
    || (cmd === 'workflow' && argv[1] === 'run' && parseArgs(argv.slice(2), valueFlagsFor('workflow run')).flags.some((f) => f.name === '--json'))
    || (cmd === 'release' && argv[1] === 'create' && parseArgs(argv.slice(2), valueFlagsFor('release create')).flags.some((f) => (f.name === '-F' || f.name === '--notes-file') && f.value === '-'))
    || ((cmd === 'secret' || cmd === 'variable') && argv[1] === 'set' && !parseArgs(argv.slice(2), valueFlagsFor(`${cmd} set`)).flags.some((f) => ['-b', '--body', '-f', '--env-file'].includes(f.name)))) {
    return { argv: [...argv], file: null, stdin: true };
  }
  const fileFlags = cmd === 'api' ? ['--input'] : (cmd === 'issue' || cmd === 'pr' || cmd === 'discussion') ? ['-F', '--body-file'] : (cmd === 'agent-task' && argv[1] === 'create') ? ['-F', '--from-file']
    : (cmd === 'release' && argv[1] === 'create') ? ['-F', '--notes-file'] : ((cmd === 'secret' || cmd === 'variable') && argv[1] === 'set') ? ['-f', '--env-file'] : [];
  if (!fileFlags.length) return { argv: [...argv], file: null, stdin: false };
  const head = cmd === 'api' ? 1 : 2;
  const key = cmd === 'api' ? 'api' : `${cmd} ${argv[1]}`;
  const { items } = parseArgs(argv.slice(head), valueFlagsFor(key));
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
  '`gh` and `git` (including `git push` and `git fetch`) work normally through the broker. Denied: `gh auth token`/`gh auth status -t`, aliases and',
  'extensions, host file paths, other hosts, `gh pr ready` and changing PR reviewers (the app does both). `git pull` is not brokered: run `git fetch` then `git merge`/`git rebase`.',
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
  if (!Array.isArray(argv) || argv.length === 0) return { argv: [...(argv || [])], file: null, stdin: false, filter: null };
  // Resolve the command path first (`gh pr -R o/r comment …`): parse on the canonical order, but
  // forward the agent's original argv when nothing was rewritten.
  const hoisted = hoistRepoFlag(argv);
  const r = shimPrepareCanonical(hoisted, io);
  if (hoisted !== argv && Array.isArray(r.argv) && r.argv.length === hoisted.length && r.argv.every((a, i) => a === hoisted[i])) return { ...r, argv: [...argv] };
  return r;
}

function shimPrepareCanonical(argv, io) {
  const env = io.env || {};
  if (argv[0] !== 'api' && typeof argv[1] === 'string' && Object.hasOwn(SUB_ALIASES, argv[1])) argv = [argv[0], SUB_ALIASES[argv[1]], ...argv.slice(2)];
  const [cmd, sub] = argv;
  // `gh auth status` reaches the broker (which pins the host and denies -t); every other auth verb is answered here.
  if (cmd === 'auth' && sub !== 'status') {
    return { argv: [], file: null, stdin: false, filter: null, local: { code: 1, stderr: `gh (nano broker): gh auth is not available — there is no GitHub credential in this sandbox by design; the nano supervisor brokers gh and pushes your branch\n` } };
  }
  // Nested groups (`issue artifact list`): the command path is three words; flags and an inferred -R follow it.
  const nested = cmd !== 'api' && Object.hasOwn(GH_NESTED, `${cmd} ${sub}`) && typeof argv[2] === 'string' && !argv[2].startsWith('-');
  const head = cmd === 'api' ? 1 : (nested ? 3 : 2);
  const key = cmd === 'api' ? 'api' : (nested ? `${cmd} ${sub} ${argv[2]}` : `${cmd} ${sub}`);
  const titleT = (cmd === 'pr' || cmd === 'issue') && TITLE_T_SUBS.has(sub);
  const parsed = parseArgs(argv.slice(head), valueFlagsFor(key));
  // `-t/--template` is an OUTPUT template only for `api` or alongside `--json`/`--format` (project commands); elsewhere
  // (`release create -t`, `repo create --template`) it is a command argument and stays.
  const outputTemplate = cmd === 'api' || parsed.flags.some((f) => f.name === '--json' || f.name === '--format');
  const { items } = parseArgs(argv.slice(head), valueFlagsFor(key));
  const out = argv.slice(0, head);
  let filter = null;
  let hasRepo = false;
  for (const it of items) {
    const f = it.flag;
    if (f && typeof f.value === 'string') {
      if (f.name === '-q' || f.name === '--jq' || (!titleT && outputTemplate && (f.name === '-t' || f.name === '--template'))) {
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
  if (REPO_INFER_CMDS.has(cmd) && !hasRepo && hoistRepoFlag(out) === out && !env.GH_REPO && typeof io.cwdRepo === 'function') {
    let repo = null;
    try { repo = io.cwdRepo(); } catch { repo = null; }
    if (repo) finalArgv = [...out.slice(0, head), '-R', repo, ...out.slice(head)];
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

const READ_SUBS = new Set(['view', 'list', 'status', 'diff', 'checks', 'search', 'ls', 'watch', 'download', 'browse',
  'get', 'item-list', 'field-list', 'check', 'verify', 'trusted-root']);
// Command groups nested one level deeper (`gh repo autolink list`): the read verb is argv[2].
const NESTED_GROUPS = { repo: new Set(['autolink', 'deploy-key', 'gitignore', 'license']) };

/**
 * Whether a (shim-rewritten) gh argv may change remote state (issue #454): `gh api` with a method
 * other than GET/HEAD, or any non-read subcommand. Errs on the side of "write".
 */
export function isGhWriteCommand(argv) {
  if (!Array.isArray(argv) || !argv.length) return false;
  const [cmd, sub] = argv;
  if (cmd === 'api') {
    const { flags } = parseArgs(argv.slice(1), valueFlagsFor('api'));
    const m = apiMethod(flags);
    return m !== 'GET' && m !== 'HEAD';
  }
  if (cmd === 'search' || cmd === 'status') return false;
  if (NESTED_GROUPS[cmd]?.has(sub)) return !READ_SUBS.has(argv[2]);
  return !READ_SUBS.has(sub);
}

/**
 * Settle the brokered output through the shim's local filter (issue #454). A filter failure after a
 * successful WRITE keeps the brokered exit status and raw output (so the agent never retries and
 * duplicates the write) and reports "command succeeded; local filter failed" on stderr.
 * Returns { body, exitCode, stderr }.
 */
export function settleShimFilter(body, filter, exitCode, { write = false, apply = applyShimFilter } = {}) {
  if (!filter || exitCode !== 0) return { body, exitCode, stderr: '' };
  try { return { body: apply(body, filter), exitCode, stderr: '' }; } catch (e) {
    const msg = e?.message || String(e);
    if (write) return { body, exitCode, stderr: `gh (nano broker): command succeeded; local filter failed: ${msg} (raw output printed; do not retry the command)\n` };
    return { body: Buffer.alloc(0), exitCode: 1, stderr: `gh (nano broker): ${msg}\n` };
  }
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

/** { remoteName → single github.com repo of every fetch AND push URL | null } (issue #505). */
export async function remoteFetchRepos(cwd, _gitOut = gitOut) {
  const names = String(await _gitOut(cwd, ['remote'])).split('\n').map((n) => n.trim()).filter(Boolean).slice(0, 32);
  const out = {};
  for (const n of names) {
    const urls = String(await _gitOut(cwd, ['remote', 'get-url', '--all', n])).split('\n').map((u) => u.trim()).filter(Boolean);
    const repos = new Set(urls.map((u) => normalizeGitRemoteRepo(u)));
    const push = await originPushRepo(cwd, _gitOut, n);
    out[n] = urls.length && repos.size === 1 && !repos.has(null) && !repos.has(undefined) && push === [...repos][0] ? push : null;
  }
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
    const [remoteV, b] = await Promise.all([gitOut(cwd, ['remote', '-v'], ac.signal), gitOut(cwd, ['symbolic-ref', '-q', 'HEAD'], ac.signal)]);
    if (ac.signal.aborted) return empty;
    const names = []; const urls = new Map();
    for (const line of remoteV.split('\n')) {
      const m = /^(\S+)\t(.*) \(fetch\)$/.exec(line);
      if (m && !urls.has(m[1])) { names.push(m[1]); urls.set(m[1], m[2]); }
    }
    const cwdRepos = names.map((r) => normalizeRepo(urls.get(r)) || `!foreign:${r}`);
    const origin = names.indexOf('origin');
    if (origin > 0) cwdRepos.unshift(cwdRepos.splice(origin, 1)[0]);
    // Full ref, not `--short`: a tag named like the branch makes `--short` answer `heads/<b>`.
    const branchName = String(b || '').trim().replace(/^refs\/heads\//, '');
    return { cwdRepos, cwdBranch: branchName || null, cwd };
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
 * opts: { usage (issue #553: `(meta) => end(result)` per allowed gh call, fire-and-forget), socketPath, scope, roots (dirs the agent cwd may be in), defaultCwd, ghBin='gh', env (host env for the real gh), logger, audit: { jobKey, elementInstanceKey, jobType }, timeoutMs }
 */
export async function startGhBroker({ socketPath, scope, roots = [], defaultCwd = null, ghBin = 'gh', env = process.env, logger = console, audit = {}, timeoutMs = 300_000, signal = null, gitPush = null, gitFetch = null, pushRoots = null, usage = null, _spawn = spawn, _cwdContext = cwdContext }) {
  try { rmSync(socketPath, { force: true }); } catch { /* fresh */ }
  const children = new Set();
  const samples = new Set(); // kill() of each pending cost-sample child (issue #553)
  const sockets = new Set();
  let closing = false;
  const activePushes = new Set();
  const pushAborts = new Set();
  let lastPrCreate = null; // #477: the agent's last `gh pr create` attempt (title/body), for a recovered PR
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
    let finished = false;
    // Called only after the child's stdio has closed (its 'close' event), so every buffered
    // out/err frame is written before the exit frame; sock.end() flushes them in order (#435).
    const finish = (code, err) => { if (finished) return; finished = true; if (err) send({ t: 'err', d: Buffer.from(`${err}\n`).toString('base64') }); send({ t: 'exit', code }); sock.end(); };
    sock.on('error', () => {});
    sock.on('data', (chunk) => { handle(chunk).catch((e) => { try { finish(2, `gh broker: internal error (${e?.message})`); } catch { /* gone */ } }); });
    const handlePush = async (req) => {
      const argv = req.argv;
      if (!gitPush) {
        logger.warn?.(`${tag} DENY git ${redactArgv(argv, secretVals)} — git push is not brokered for this job`);
        return finish(1, 'git (nano broker): refused — git push is not brokered for this job (no provisioned workspace, or pushing is disabled)');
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
      const p = Promise.resolve().then(() => gitPush({ protectedBranches: scope.protectedBranches, pushArgs: decision.pushArgs, remote: decision.remote, rawUrls, cwd: pctx.cwd, branches: decision.branches, repo: decision.repo, trackingRemote: decision.trackingRemote, signal: ac.signal }));
      activePushes.add(p);
      try { r = await p; }
      catch (e) { r = { status: 1, stdout: '', stderr: `git push failed (${e?.message})` }; }
      finally { clearTimeout(timer); sock.off('close', kill); activePushes.delete(p); pushAborts.delete(kill); }
      if (r?.stdout) send({ t: 'out', d: Buffer.from(redactText(r.stdout, secretVals)).toString('base64') });
      if (r?.stderr) send({ t: 'err', d: Buffer.from(redactText(r.stderr, secretVals)).toString('base64') });
      if (r?.timedOut) send({ t: 'err', d: Buffer.from('git (nano broker): push timed out\n').toString('base64') });
      return finish(Number.isInteger(r?.status) ? r.status : 1);
    };
    // Issue #505: `git fetch` with the host credential, then the blobs rebase/diff need.
    const handleFetch = async (req) => {
      const argv = req.argv;
      if (!gitFetch) {
        logger.warn?.(`${tag} DENY git ${redactArgv(argv, secretVals)} — git fetch is not brokered for this job`);
        return finish(1, 'git (nano broker): refused — git fetch is not brokered for this job (no provisioned workspace)');
      }
      const pctx = await _cwdContext(req.cwd, pushRoots || roots);
      const ctxCwd = pctx.cwd ? await pushWorktreeOf(pctx.cwd, pushRoots || roots) : null;
      const remoteRepos = ctxCwd ? await remoteFetchRepos(ctxCwd) : {};
      const fetchRemote = ctxCwd ? await gitFetchRemoteOf(ctxCwd, pctx.cwdBranch) : null;
      if (closing) return finish(1, 'git (nano broker): the job has ended');
      if (sock.destroyed || callerGone) return finish(1, 'git (nano broker): the caller disconnected');
      const decision = evaluateFetchPolicy(argv, scope, { cwd: ctxCwd, remoteRepos, fetchRemote });
      if (!decision.allow) {
        const reason = redactText(decision.reason, secretVals);
        logger.warn?.(`${tag} DENY git ${redactArgv(argv, secretVals)} — ${reason}`);
        return finish(1, `git (nano broker): refused — ${reason}`);
      }
      logger.info?.(`${tag} ALLOW(git-fetch ${decision.repo}) git ${redactArgv(argv, secretVals)}`);
      const ac = new AbortController();
      const kill = () => ac.abort();
      sock.on('close', kill);
      if (sock.destroyed || callerGone) ac.abort();
      const timer = setTimeout(kill, timeoutMs);
      let r;
      pushAborts.add(kill);
      const rawUrls = await remoteRawUrls(ctxCwd, decision.trackingRemote);
      const p = Promise.resolve().then(() => gitFetch({ fetchArgs: decision.fetchArgs, remote: decision.remote, rawUrls, cwd: ctxCwd, repo: decision.repo, trackingRemote: decision.trackingRemote, signal: ac.signal }));
      activePushes.add(p);
      try { r = await p; }
      catch (e) { r = { status: 1, stdout: '', stderr: `git fetch failed (${e?.message})` }; }
      finally { clearTimeout(timer); sock.off('close', kill); activePushes.delete(p); pushAborts.delete(kill); }
      if (r?.stdout) send({ t: 'out', d: Buffer.from(redactText(r.stdout, secretVals)).toString('base64') });
      if (r?.stderr) send({ t: 'err', d: Buffer.from(redactText(r.stderr, secretVals)).toString('base64') });
      if (r?.timedOut) send({ t: 'err', d: Buffer.from('git (nano broker): fetch timed out\n').toString('base64') });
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
      if (req.kind === GIT_FETCH_REQUEST) return handleFetch(req);
      const argv = req.argv;
      const ctx = { env: { GH_REPO: envStr(reqEnv.GH_REPO), GH_HOST: envStr(reqEnv.GH_HOST) }, ...(await _cwdContext(req.cwd, roots)), stdin: decodeStdin(req.stdin) };
      if (closing) return finish(1, 'gh (nano broker): the job has ended');
      const decision = evaluateGhPolicy(argv, scope, ctx);
      // One sanitized env for BOTH the head lookup and the execution, so they target the
      // same host; executed from a neutral cwd with executable git config disabled, so the
      // agent-writable repo's .git/config (core.fsmonitor, hooks…) never runs credentialed.
      const runEnv = brokerExecEnv(env);
      if (!decision.allow) {
        // The reason can echo caller values (a -R/GH_HOST/selector): redact it for BOTH sinks.
        const reason = redactText(decision.reason, secretVals);
        logger.warn?.(`${tag} DENY gh ${redactArgv(argv, secretVals)} — ${reason}`);
        return finish(1, `gh (nano broker): refused — ${reason}`);
      }
      logger.info?.(`${tag} ALLOW(${decision.kind}${decision.repo ? ` ${decision.repo}` : ''}) gh ${redactArgv(argv, secretVals)}`);
      const attributed = attributeGhCall(decision.argv, ctx.stdin);
      const execArgv = attributed.argv;
      // Untouched stdin keeps the caller's exact bytes (it need not be UTF-8).
      const execStdin = attributed.stdin !== ctx.stdin ? Buffer.from(attributed.stdin, 'utf8') : req.stdin ? Buffer.from(req.stdin, 'base64') : undefined;
      if (closing) return finish(1, 'gh (nano broker): the job has ended');
      if (sock.destroyed || callerGone) return finish(1, 'gh (nano broker): the caller disconnected');
      // #477: record the accepted attempt BEFORE spawning (a shutdown that kills the child
      // must not lose it; a slower older attempt must not overwrite a newer one) — its close
      // handler only updates THIS record's exit code.
      let attemptRec = null;
      if (isPrCreateDecision(decision)) {
        let stdinText = '';
        try { stdinText = req.stdin ? Buffer.from(req.stdin, 'base64').toString('utf8') : ''; } catch { /* none */ }
        // The EXECUTED argv: it carries the head the broker inferred from the caller's cwd.
        attemptRec = { argv: (Array.isArray(decision.argv) ? decision.argv : argv).slice(), stdinText, exitCode: null, repo: decision.repo || null };
        lastPrCreate = attemptRec;
      }
      // Issue #553: per-call usage (normalised class, pool, rate limit, duration). The hook is
      // fire-and-forget: it never delays, changes or fails the brokered call.
      let usageEnd = null;
      try { usageEnd = typeof usage === 'function' ? usage({ repo: decision.repo || null /* the default; the reporter resolves the call's explicit target from argv */ }) : null; } catch { usageEnd = null; }
      const tails = { out: '', err: '' };
      const keepTail = (k, d) => { if (!usageEnd) return; tails[k] = (tails[k] + d.toString('utf8')).slice(-8192); };
      const reportUsage = (exitCode) => {
        if (!usageEnd) return;
        const end = usageEnd; usageEnd = null;
        // The cost sample is tracked (killed with its process group on close() or when the usage
        // reporter aborts `signal` at stop) and unref'd, so it can never keep a drained worker alive.
        const sample = ({ signal: sig = null } = {}) => new Promise((res) => {
          let sc = null; let onAbort = null;
          const kill = () => { try { if (sc?.pid) process.kill(-sc.pid, 'SIGKILL'); } catch { try { sc?.kill('SIGKILL'); } catch { /* gone */ } } };
          try {
            if (sig?.aborted || closing) return res('');
            // spawn, not execFile: execFile ignores `detached`, and the kill targets the GROUP so
            // descendants of the sampler die with it. Output is capped; a timeout kills the group.
            sc = _spawn(ghBin, ['api', 'rate_limit'], { cwd: BROKER_EXEC_CWD, env: runEnv, stdio: ['ignore', 'pipe', 'ignore'], detached: process.platform !== 'win32' });
            let buf = ''; let done = false;
            const t = setTimeout(kill, 10_000); t.unref?.();
            const settle = (v) => { if (done) return; done = true; clearTimeout(t); samples.delete(kill); if (onAbort) sig.removeEventListener('abort', onAbort); res(v); };
            sc.stdout?.on('data', (d) => { if (buf.length < 1024 * 1024) buf += d.toString('utf8'); else kill(); });
            sc.on('error', () => settle(''));
            sc.on('close', (code) => settle(code === 0 && buf.length <= 1024 * 1024 ? buf : ''));
            samples.add(kill);
            sc.unref?.(); sc.stdout?.unref?.(); sc.stderr?.unref?.(); sc.stdin?.unref?.();
            if (sig) { onAbort = () => { kill(); res(''); }; sig.addEventListener('abort', onAbort, { once: true }); }
          } catch { res(''); }
        });
        try { end({ argv: execArgv, exitCode, stderr: tails.err, stdout: tails.out, sample }); } catch { /* never affects the call */ }
      };
      let child;
      try { child = _spawn(ghBin, execArgv, { cwd: BROKER_EXEC_CWD, env: { ...runEnv, ...(decision.env || {}) }, stdio: ['pipe', 'pipe', 'pipe'] }); } catch (e) { finish(127, `gh broker: cannot run gh (${e?.message})`); reportUsage(127); return; }
      children.add(child); mine.add(child);
      if (callerGone) { try { child.kill('SIGKILL'); } catch { /* gone */ } }
      const timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } }, timeoutMs);
      child.stdout.on('data', (d) => { send({ t: 'out', d: d.toString('base64') }); keepTail('out', d); });
      child.stderr.on('data', (d) => { send({ t: 'err', d: d.toString('base64') }); keepTail('err', d); });
      child.on('error', (e) => { clearTimeout(timer); children.delete(child); mine.delete(child); finish(127, `gh broker: cannot run gh (${e?.message})`); reportUsage(127); });
      child.on('close', (code, signal) => {
        clearTimeout(timer); children.delete(child); mine.delete(child);
        const exitCode = code ?? (signal ? 128 : 1);
        // Raw record only (this file is copied beside the shim, so no extra imports);
        // the worker parses it with recovered-pr.mjs `parsePrCreateAttempt`.
        if (attemptRec) attemptRec.exitCode = exitCode;
        finish(exitCode);
        reportUsage(exitCode);
      });
      child.stdin.on('error', () => {});
      try { child.stdin.end(execStdin); } catch { /* closed */ }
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
      for (const k of [...samples]) { samples.delete(k); try { k(); } catch { /* gone */ } }
      server.close(() => res());
      try { rmSync(socketPath, { force: true }); } catch { /* best effort */ }
      setTimeout(res, 1000).unref?.();
  }).then(() => Promise.allSettled([...activePushes]));
  // Job abort: stop serving and kill credentialed children now, not at delayed cleanup.
  if (signal) {
    if (signal.aborted) close();
    else signal.addEventListener('abort', () => { close(); }, { once: true });
  }
  return { socketPath, close, lastPrCreate: () => lastPrCreate };
}

// gh runs from here (never the agent's workspace); every call is pinned with -R.
export const BROKER_EXEC_CWD = process.platform === 'win32' ? process.cwd() : '/';
const GIT_SAFE_CONFIG = [['core.fsmonitor', 'false'], ['core.hooksPath', '/dev/null'], ['core.sshCommand', 'ssh'], ['diff.external', ''], ['core.pager', 'cat']];

/** The credentialed gh env: caller-controlled host/repo/git-dir vars removed, git config neutralized. */
export function brokerExecEnv(env) {
  const out = { ...env, GH_PROMPT_DISABLED: '1', GH_NO_UPDATE_NOTIFIER: '1', GH_PAGER: 'cat', PAGER: 'cat', NO_COLOR: env.NO_COLOR ?? '1' };
  for (const k of ['GH_REPO', 'GH_HOST', GH_BROKER_SOCKET_ENV, 'GIT_DIR', 'GIT_WORK_TREE', 'GIT_CONFIG', 'GIT_CONFIG_GLOBAL', 'GIT_CONFIG_SYSTEM', 'GIT_EXEC_PATH']) delete out[k];
  for (const k of Object.keys(out)) if (/^GIT_CONFIG_(COUNT|KEY_\d+|VALUE_\d+|PARAMETERS)$/.test(k)) delete out[k];
  out.GH_HOST = 'github.com'; // gh would otherwise default to a sole configured enterprise host
  out.GIT_CEILING_DIRECTORIES = '/';
  out.GIT_CONFIG_COUNT = String(GIT_SAFE_CONFIG.length);
  GIT_SAFE_CONFIG.forEach(([k, v], i) => { out[`GIT_CONFIG_KEY_${i}`] = k; out[`GIT_CONFIG_VALUE_${i}`] = v; });
  return out;
}

// ── shim install ────────────────────────────────────────────────────────────

/**
 * Issue #779: the shims run on Node inside the sandbox, which may be denied the plugin
 * directory, so they run from copies in the job's bin dir. The copies are read-only
 * (re-installed by replacing, since a 0444 file can't be opened for writing).
 */
function copyReadOnly(src, dest) {
  rmSync(dest, { force: true });
  copyFileSync(src, dest);
  chmodSync(dest, 0o444);
}

/** Copy this module and its one local import beside a shim client. */
function installBrokerModules(binDir) {
  const here = fileURLToPath(import.meta.url);
  copyReadOnly(here, join(binDir, 'gh-broker.mjs'));
  copyReadOnly(join(dirname(here), 'gh-broker-attribution.mjs'), join(binDir, 'gh-broker-attribution.mjs'));
}

export const SHIM_CLIENT_SOURCE = join(dirname(fileURLToPath(import.meta.url)), 'gh-broker-shim.mjs');

/** Write `<binDir>/gh` (POSIX sh wrapper → node client). Returns the PATH env patch.
 * @param {any} binDir
 * @param {Record<string, any>} [opts1]
 */
export function installGhShim(binDir, { socketPath, nodePath = process.execPath, basePath = process.env.PATH || '' } = {}) {
  mkdirSync(binDir, { recursive: true, mode: 0o700 });
  const client = join(binDir, 'gh-broker-shim.mjs');
  copyReadOnly(SHIM_CLIENT_SOURCE, client);
  installBrokerModules(binDir);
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
export const GH_TOKEN_ENV_NAMES = ['GITHUB_TOKEN', 'GH_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN', 'GITHUB_PAT', 'GH_PAT'];

/** Shortest credential value matched by value (shorter strings would false-positive). */
export const MIN_SECRET_MATCH_LEN = 8;

function secretList(values) {
  const out = new Set();
  for (const v of values || []) if (typeof v === 'string' && v.trim().length >= MIN_SECRET_MATCH_LEN) out.add(v.trim());
  return [...out];
}

/**
 * Names of env vars whose value equals or contains any of `secretValues`
 * (issue #470). Pure; reports names only, never values.
 */
export function findSecretLeaks(env, secretValues) {
  const secrets = secretList(secretValues);
  if (!secrets.length || !env) return [];
  const hits = [];
  for (const [k, v] of Object.entries(env)) {
    // #470 review: the NAME is checked even when the value is empty/non-string.
    const val = typeof v === 'string' ? v : '';
    if (secrets.some((s) => k.includes(s) || (val && val.includes(s)))) hits.push(k);
  }
  return hits;
}

/**
 * Remove credential env from a harness env in place (issue #470): every name in
 * `stripNames`, then every variable whose value carries a stripped credential
 * VALUE (catches the same token re-exported under another name, e.g. a profile
 * `GITHUB_PAT` or a secrets.env alias). Returns the removed names.
 */
export function scrubCredentialEnv(env, { stripNames = [], secretValues = [] } = {}) {
  const removed = [];
  for (const k of stripNames || []) if (Object.prototype.hasOwnProperty.call(env, k)) { delete env[k]; removed.push(k); }
  for (const k of findSecretLeaks(env, secretValues)) { delete env[k]; removed.push(k); }
  return removed;
}

/**
 * Spawn-time sentinel (issue #470): refuse to start a harness whose env still
 * carries a credential value. Returns null when clean, else an error message
 * naming the offending variables (never their values).
 */
export function credentialSentinel(env, secretValues) {
  const leaks = findSecretLeaks(env, secretValues);
  return leaks.length ? `refusing to start the agent harness: a host credential value is present in its environment (${leaks.join(', ')}); credential isolation (issue #470)` : null;
}

/**
 * Every value a stripped credential NAME carries in ANY input env layer
 * (issue #470): profile/setup/secret/worker layers are merged later, so a layer a
 * later one overrides must still be collected — otherwise its value survives
 * under an alias (`COPY=<token>`) and also passes the sentinel. Returns a deduped
 * list merged with `base`.
 */
export function collectCredentialValues(names, layers = [], base = []) {
  const out = new Set((base || []).filter((v) => typeof v === 'string' && v));
  for (const n of names || []) for (const l of layers || []) { const v = l?.[n]; if (typeof v === 'string' && v) out.add(v); }
  return [...out];
}

/**
 * Fleet credential-isolation status (issue #470): the daemon's own view, but
 * UNKNOWN while any live (or retiring) worker was adopted from a previous daemon
 * across `supervisor upgrade` — it keeps its old code and env, which this daemon
 * cannot vouch for. `staleWorkerIds` lists them; reloading them clears it.
 */
export function fleetCredentialIsolation(daemonStatus, staleWorkerIds = []) {
  const ids = [...new Set((staleWorkerIds || []).filter(Boolean).map(String))];
  if (!ids.length || !daemonStatus?.effective) return daemonStatus;
  return { effective: null, unknown: true, staleWorkers: ids, reason: `worker(s) ${ids.join(', ')} were adopted from a previous supervisor daemon and keep its code/env; run \`supervisor reload\` to verify` };
}

/**
 * Ids of workers still running a process adopted from a previous daemon
 * (issue #476). A worker counts only while the adopted process is live — not
 * exited (`exitCode`/`signalCode` on its handle) and with a pid — either as the
 * current child or as a retiring one. A worker this daemon (re)spawned after a
 * restart, recovery or replacement is not stale.
 */
export function staleAdoptedWorkerIds(workers) {
  const live = (h) => !!h && h.exitCode == null && h.signalCode == null;
  const ids = [];
  for (const w of workers || []) {
    if (!w) continue;
    const cur = w.adopted === true && !!w.pid && live(w.child);
    const ret = Array.isArray(w.retiring) && w.retiring.some((r) => r?.adopted && !r.exited && !!r.pid && (r.child ? live(r.child) : true));
    if (cur || ret) ids.push(w.id);
  }
  return ids;
}

/**
 * Whether credential isolation is effective on this host (issue #470): the gh
 * broker is on (credential env stripped from every host harness) and no
 * NANO_GH_BROKER_KEEP_TOKEN opt-out. Pure; for `nano doctor`/`supervisor status`.
 */
export function credentialIsolationStatus(env = process.env, platform = process.platform) {
  if (platform === 'win32') return { effective: false, reason: 'gh broker unsupported on Windows; host harnesses inherit credential env' };
  if (!ghBrokerEnabled(env, platform)) return { effective: false, reason: `${GH_BROKER_ENABLE_ENV}=off; host harnesses inherit credential env` };
  if (/^(1|on|true|yes)$/i.test(String(env?.[GH_BROKER_KEEP_TOKEN_ENV] ?? '').trim())) return { effective: false, reason: `${GH_BROKER_KEEP_TOKEN_ENV} keeps the GitHub token in brokered harness env` };
  return { effective: true, reason: 'GitHub credential env stripped from every host harness; spawn-time sentinel active' };
}

/**
 * Env names to strip from the harness when the broker is the gh boundary.
 * Empty only when the broker is inactive or NANO_GH_BROKER_KEEP_TOKEN opts out
 * (default off). allowPr jobs are stripped too: their `gh` (including
 * `gh pr create`) and `git push` go through the broker, so the harness never
 * needs the token. Exempting them leaked the worker's real GitHub token into
 * every PR-opening agent's environment, and from there into transcripts
 * (issue #468).
 * @param {Record<string, any>} [opts]
 */
export function brokerTokenStripNames({ brokerActive, authRefName = null, env = process.env } = {}) {
  if (!brokerActive) return [];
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
 * @param {Record<string, any>} [opts]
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
/** Known short fetch flags that take no value (`-j`/`-o` take one; `-u`/`-m` are refused). */
const FETCH_SHORT_FLAGS = new Set(['a', 'f', 'k', 'n', 'p', 'P', 'q', 'v', 't', '4', '6']);
/** Expand an abbreviation of a restricted option to its full name, so the deny-list cannot be bypassed. */
export function canonicalPushOption(name) {
  if (!name.startsWith('--') || PUSH_KNOWN_LONG.has(name) || PUSH_RESTRICTED_LONG.includes(name)) return name;
  const hit = PUSH_RESTRICTED_LONG.find((r) => name.length > 2 && r.startsWith(name));
  if (hit) return hit;
  // git accepts any unambiguous abbreviation of a long option (`--del`, `--rep=`, `--mirr`): map a
  // unique prefix of a known option to its full name so policy checks see what git will do.
  const known = [...PUSH_KNOWN_LONG].filter((k) => name.length > 2 && k.startsWith(name));
  return known.length === 1 ? known[0] : name;
}
/** Does this word end the options of a git command? Git treats `--end-of-options` as `--` (issue #630); it accepts no abbreviation of it. */
const endsGitOptions = (a) => a === '--' || a === '--end-of-options';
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
  const flags = []; const pos = []; let del = false; let repoOpt = null; let pushArgs = argv.slice(i0 + 1);
  for (let i = i0 + 1; i < argv.length; i++) {
    const a = argv[i];
    // Forwarded as `--`, the one spelling the host's own argv parsers (secret scan, hydration) know.
    if (endsGitOptions(a)) { pos.push(...argv.slice(i + 1)); pushArgs = [...argv.slice(i0 + 1, i), '--', ...argv.slice(i + 1)]; break; }
    if (!a.startsWith('-') || a === '-') { pos.push(a); continue; }
    const name = canonicalPushOption(a.includes('=') ? a.slice(0, a.indexOf('=')) : a);
    if (name.startsWith('--receive-pack') || name.startsWith('--exec')) return deny(PUSH_DENY[name.startsWith('--exec') ? '--exec' : '--receive-pack']);
    if (PUSH_DENY[name]) return deny(PUSH_DENY[name]);
    if (name === '--recurse-submodules' && !/=no$/.test(a)) return deny('pushing submodules is not available through the broker (it would push other repositories); use --recurse-submodules=no');
    if (name === '--repo') { repoOpt = a.includes('=') ? a.slice(a.indexOf('=') + 1) : argv[++i]; if (repoOpt == null) return deny('--repo needs a value'); continue; }
    if (name === '-d' || name === '--delete') { del = true; continue; }
    if (PUSH_VALUE_OPTS.has(name) && !a.includes('=')) { if (argv[i + 1] == null) return deny(`${name} needs a value`); flags.push(a); i++; continue; } // #523: the value is data, never a flag
    if (!a.startsWith('--')) {
      // short cluster: -d is turned into delete refspecs; -o takes a value; the rest pass through
      let rest = '';
      for (let j = 1; j < a.length; j++) {
        const ch = a[j];
        if (ch === 'd') { del = true; continue; }
        if (ch === 'o') { const v = a.slice(j + 1) || argv[++i]; if (v == null) return deny('-o needs a value'); flags.push('-o'); break; } // #523: the value is data, never a flag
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
  // Issue #523: a forced update or deletion of a protected/base branch is refused (the job's own
  // work branch may be force-pushed, e.g. `--force-with-lease` after an amend).
  const protectedSet = new Set((Array.isArray(scope.protectedBranches) ? scope.protectedBranches : []).map((b) => String(b).replace(/^refs\/heads\//, ''))); // a qualified base (refs/heads/x) protects x
  if (protectedSet.size) {
    // git accepts unambiguous abbreviations of long options (`--forc`, `--force-with=`, `--mir`), so
    // match any prefix of the full name; an ambiguous prefix is rejected by git anyway (fail closed).
    const longName = (f) => (f.includes('=') ? f.slice(0, f.indexOf('=')) : f);
    const abbrevOf = (f, full) => { const n = longName(f); return n.length > 2 && full.startsWith(n); };
    // Force applies per ref: --force/-f/--mirror and a bare --force-with-lease force every pushed
    // ref, but `--force-with-lease=<ref>[:<expect>]` forces only <ref> (other refs still need a
    // fast-forward, which the pre-push guard checks exactly).
    const isLease = (f) => f.startsWith('--') && abbrevOf(f, '--force-with-lease');
    const allForced = del || flags.some((f) => (f.startsWith('--') ? ['--force', '--mirror'].some((o) => abbrevOf(f, o)) || (isLease(f) && !f.includes('=')) : /^-[^-]*f/.test(f)));
    const leaseHeads = flags.filter((f) => isLease(f) && f.includes('=')).map((f) => { let r = f.slice(f.indexOf('=') + 1); r = r.includes(':') ? r.slice(0, r.indexOf(':')) : r; if ((r === 'HEAD' || r === '@') && ctx.cwdBranch) r = ctx.cwdBranch; return r; })
      .filter((r) => r && !r.startsWith('refs/tags/') && (r.startsWith('refs/heads/') || !r.startsWith('refs/'))).map((r) => r.replace(/^refs\/heads\//, ''));
    const wholesale = flags.some((f) => f.startsWith('--') && ['--mirror', '--all', '--branches'].some((o) => abbrevOf(f, o)));
    // An empty-source refspec (`:dst`, `+:dst`) deletes its destination.
    const emptySrcDest = (raw) => { const sp = raw.replace(/^\+/, ''); if (!sp.startsWith(':') || sp === ':') return null; let d = sp.slice(1); if ((d === 'HEAD' || d === '@') && ctx.cwdBranch) d = ctx.cwdBranch; return d.replace(/^refs\/heads\//, ''); };
    const deletedHeads = pos.map(emptySrcDest).filter(Boolean);
    const plusDest = (raw) => { const sp = raw.slice(1); let d = sp.includes(':') ? sp.slice(sp.indexOf(':') + 1) : sp; if ((d === 'HEAD' || d === '@') && ctx.cwdBranch) d = ctx.cwdBranch; return d.replace(/^refs\/heads\//, ''); };
    const anyForced = allForced || pos.some((r) => r.startsWith('+'));
    // Destinations the broker cannot enumerate statically fail closed on a forced push: the
    // matching refspec (`:`/`+:`) and wildcard refspecs. Everything git resolves from config
    // (refspec-less pushes, push.default, remote.<r>.push/mirror, --prune) is checked exactly by
    // the host pre-push guard (protectedRefGuardScript), so it is not guessed at here.
    const opaque = (raw) => { const sp = raw.replace(/^\+/, ''); return sp === ':' || sp.includes('*'); };
    const forcedOpaque = (allForced && pos.some(opaque)) || pos.some((r) => r.startsWith('+') && opaque(r));
    // Only EXPLICIT refspecs are judged here: a refspec-less push (current branch, push.default,
    // remote.<r>.push, `--tags` alone) is resolved by git and checked exactly by the pre-push guard,
    // so a tag-only push from a protected branch is not mistaken for a forced update of it.
    const explicitHeads = pos.length ? heads : [];
    const forcedHeads = [...(allForced ? explicitHeads : [...pos.filter((r) => r.startsWith('+')).map(plusDest), ...leaseHeads.filter((h) => explicitHeads.includes(h))]), ...deletedHeads];
    // --no-verify would skip the pre-push guard that sees git's resolved ref updates.
    if (flags.some((f) => f.startsWith('--') && longName(f).length > 4 && '--no-verify'.startsWith(longName(f)))) return deny('--no-verify is not available through the broker (the protected-branch guard runs as a pre-push hook)');
    const hit = ((allForced && wholesale) || forcedOpaque) ? [...protectedSet] : forcedHeads.filter((h) => protectedSet.has(h));
    if (hit.length) return deny(`forced update or deletion of protected branch '${hit[0]}' is not allowed; force-push only the job's own work branch`);
  }
  // The agent's own argv after `push` (harmless `-c` overrides dropped; the host pins its config).
  return { allow: true, kind: GIT_PUSH_REQUEST, reason: 'pass-through', pushArgs, remote, branches: heads, repo, trackingRemote };
}

export const GIT_FETCH_REQUEST = 'git-fetch';
/** Fetch options that run a program, reach other repositories or read host files (issue #505). */
const FETCH_DENY = {
  '--upload-pack': '--upload-pack runs a program and is not allowed',
  '--all': '--all fetches every configured remote; name the remote (`git fetch origin`)',
  '--multiple': '--multiple fetches other remotes; fetch one remote at a time',
  '--stdin': '--stdin is not available through the broker; pass the refspecs as arguments',
};
const FETCH_RESTRICTED_LONG = ['--upload-pack', '--all', '--multiple', '--stdin', '--recurse-submodules', '--recurse-submodules-default'];
const FETCH_KNOWN_LONG = new Set(['--append', '--atomic', '--depth', '--deepen', '--shallow-since', '--shallow-exclude', '--unshallow', '--update-shallow', '--negotiation-tip', '--negotiation-restrict', '--negotiation-include', '--negotiate-only', '--dry-run', '--porcelain', '--write-fetch-head', '--no-write-fetch-head', '--force', '--keep', '--prefetch', '--prune', '--prune-tags', '--no-tags', '--tags', '--refetch', '--jobs', '--no-recurse-submodules', '--set-upstream', '--update-head-ok', '--quiet', '--verbose', '--progress', '--no-progress', '--show-forced-updates', '--no-show-forced-updates', '--ipv4', '--ipv6', '--filter', '--auto-maintenance', '--no-auto-maintenance', '--auto-gc', '--no-auto-gc', '--write-commit-graph', '--no-write-commit-graph', '--server-option', '--refmap', '--submodule-prefix']);
const FETCH_VALUE_OPTS = new Set(['--depth', '--deepen', '--shallow-since', '--shallow-exclude', '--negotiation-tip', '--negotiation-restrict', '--negotiation-include', '--jobs', '--filter', '--server-option', '--refmap', '--submodule-prefix']);
/** Expand an abbreviation of a restricted fetch option (an ambiguous one is treated as restricted). */
export function canonicalFetchOption(name) {
  if (!name.startsWith('--') || FETCH_KNOWN_LONG.has(name) || FETCH_RESTRICTED_LONG.includes(name)) return name;
  return FETCH_RESTRICTED_LONG.find((r) => name.length > 2 && r.startsWith(name)) ?? name;
}

/**
 * Pure fetch policy (issue #505). Same shape and philosophy as evaluatePushPolicy: the agent's
 * argv runs unchanged on the host (the broker holds the credential and pins WHERE it connects);
 * refused are only options that run a program, reach other remotes/repositories, or read stdin,
 * and destinations that are not one github.com repository. A missing <repository> is `ctx.fetchRemote` (the branch remote), else `origin`.
 */
export function evaluateFetchPolicy(argv, scope, ctx = {}) {
  const deny = (reason) => ({ allow: false, kind: GIT_FETCH_REQUEST, reason });
  if (!Array.isArray(argv)) return deny('only `git fetch` is brokered');
  let i0 = 0;
  while (argv[i0] === '-c' || (typeof argv[i0] === 'string' && argv[i0].startsWith('-c') && argv[i0].length > 2 && !argv[i0].startsWith('--'))) {
    const kv = argv[i0] === '-c' ? argv[i0 + 1] : argv[i0].slice(2);
    if (typeof kv !== 'string') return deny('-c needs a key=value');
    const key = kv.includes('=') ? kv.slice(0, kv.indexOf('=')) : kv;
    if (dangerousGitConfigKey(key)) return deny(`-c ${key} is not allowed (credential / ssh-command / URL-rewrite overrides are refused)`);
    if (!COSMETIC_GIT_CONFIG_KEY.test(key)) return deny(`-c ${key} is not forwarded to the brokered fetch; set it in the repository config (\`git config ${key} …\`) instead`);
    i0 += argv[i0] === '-c' ? 2 : 1;
  }
  if (argv[i0] !== 'fetch') return deny(argv[i0]?.startsWith?.('-') ? `git global option ${argv[i0]} is not supported on a brokered fetch (use \`cd\` instead)` : 'only `git fetch` is brokered');
  if (!scope) return deny('no repository scope for this job');
  if (!ctx.cwd) return deny('the current directory is outside the job workspace');
  const pos = []; let fetchArgs = argv.slice(i0 + 1);
  for (let i = i0 + 1; i < argv.length; i++) {
    const a = argv[i];
    // Forwarded as `--`, the one spelling the host's own argv parsers (secret scan, hydration) know.
    if (endsGitOptions(a)) { pos.push(...argv.slice(i + 1)); fetchArgs = [...argv.slice(i0 + 1, i), '--', ...argv.slice(i + 1)]; break; }
    if (!a.startsWith('-') || a === '-') { pos.push(a); continue; }
    if (!a.startsWith('--')) {
      // short cluster: -u (--upload-pack) is refused, -j takes a value
      for (let j = 1; j < a.length; j++) {
        if (a[j] === 'u') return deny(FETCH_DENY['--upload-pack']);
        if (a[j] === 'm') return deny(FETCH_DENY['--multiple']);
        if (a[j] === 'j' || a[j] === 'o') { if (j === a.length - 1) i++; break; }
        // fail closed: only known flag letters (#505 review r7)
        if (!FETCH_SHORT_FLAGS.has(a[j])) return deny(`unknown short option -${a[j]}; spell the option out in full`);
      }
      continue;
    }
    const name = canonicalFetchOption(a.includes('=') ? a.slice(0, a.indexOf('=')) : a);
    // An abbreviation of a value option (e.g. `--server-opt`) would consume the next argument in
    // git but not here, desynchronising the remote we audit from the one git fetches: only full
    // option names are accepted (#505 review r4).
    if (!FETCH_KNOWN_LONG.has(name) && !FETCH_RESTRICTED_LONG.includes(name) && !/^--no-/.test(name)) return deny(`unknown or abbreviated option ${name}; spell the option out in full`);
    if (FETCH_DENY[name]) return deny(FETCH_DENY[name]);
    if ((name === '--recurse-submodules' || name === '--recurse-submodules-default') && !/=no$/.test(a)) return deny('fetching submodules is not available through the broker (it would fetch other repositories); use --recurse-submodules=no');
    if (FETCH_VALUE_OPTS.has(name) && !a.includes('=')) { if (argv[i + 1] == null) return deny(`${name} needs a value`); i++; }
  }
  const remote = pos.length ? pos.shift() : (ctx.fetchRemote || 'origin');
  if (isUrlRemote(remote) && !(ctx.remoteRepos && Object.prototype.hasOwnProperty.call(ctx.remoteRepos, remote))) {
    return deny(`'${remote}' is a URL; fetch a configured remote (e.g. \`git fetch origin\`)`);
  }
  const repos = ctx.remoteRepos || {};
  if (!Object.prototype.hasOwnProperty.call(repos, remote)) return deny(`no remote named '${remote}'`);
  const repo = repos[remote];
  if (!repo) return deny(`remote '${remote}' does not point (every URL) at a single github.com repository`);
  if (pos.length > MAX_PUSH_REFSPECS) return deny(`too many refspecs (${pos.length}); fetch at most ${MAX_PUSH_REFSPECS} refs at once`);
  return { allow: true, kind: GIT_FETCH_REQUEST, reason: 'pass-through', fetchArgs, remote, repo, trackingRemote: remote };
}

/** The remote a bare `git fetch` uses: the branch's `branch.<b>.remote`, else origin (as git does). */
export async function gitFetchRemoteOf(cwd, branch, _gitOut = gitOut) {
  if (branch) {
    const r = String(await _gitOut(cwd, ['config', '--get', `branch.${branch}.remote`])).trim();
    if (r && r !== '.') return r;
  }
  return soleRemoteOr(cwd, _gitOut);
}

/** git's last fallback for an unconfigured default remote: the SOLE configured remote, else `origin`. */
async function soleRemoteOr(cwd, _gitOut) {
  const remotes = String(await _gitOut(cwd, ['remote']) ?? '').split('\n').map((r) => r.trim()).filter(Boolean);
  return remotes.length === 1 ? remotes[0] : 'origin';
}

/** The remote `git push` with no <repository> would use, resolved by git (`%(push:remotename)`). */
export async function gitPushRemoteOf(cwd, branch, _gitOut = gitOut) {
  if (branch) {
    const r = String(await _gitOut(cwd, ['for-each-ref', '--format=%(push:remotename)', `refs/heads/${branch}`])).trim();
    if (r) return r;
  }
  return String(await _gitOut(cwd, ['config', '--get', 'remote.pushDefault'])).trim() || soleRemoteOr(cwd, _gitOut);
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
  ['client-cert', 'repository config that sets a client certificate or key (`http.sslCert`, `http.sslKey` or their type/password settings)'],
  ['protected-force', 'a forced update (`--force`, `--force-with-lease`, `+refspec`, `--mirror`) or deletion of a protected/base branch (the job\'s base, `branch.base`, `repository.baseRef`, `main`, `master`); force-pushing the job\'s own work branch is allowed; `--no-verify` and a `remote.<name>.mirror` destination are refused because they would bypass the host pre-push guard that checks git\'s resolved ref updates'],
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

/** Git global options that take the NEXT word as their value. The wrapper and its client both skip by this list. */
export const GIT_GLOBAL_VALUE_OPTS = ['-C', '-c', '--git-dir', '--work-tree', '--namespace', '--super-prefix', '--config-env', '--exec-path', '--list-cmds', '--attr-source', '--shallow-file'];

/**
 * The subcommand of a git command line (without the leading `git`): the same scan as the sh wrapper of `installGitShim`.
 * @param {string[]} argv
 */
export function gitSubcommandOf(argv) {
  for (let i = 0; i < argv.length; i++) {
    if (GIT_GLOBAL_VALUE_OPTS.includes(argv[i])) i++;
    else if (!argv[i].startsWith('-')) return argv[i];
  }
  return undefined;
}

export const GIT_SHIM_CLIENT_SOURCE = join(dirname(fileURLToPath(import.meta.url)), 'git-broker-shim.mjs');

/**
 * Write `<binDir>/git`: a POSIX sh wrapper that execs the REAL git (resolved now) for every
 * subcommand except `push`, which goes to the node client → broker socket. Returns the real
 * git path, or null (no shim written) when no real git could be resolved.
 * @param {any} binDir
 * @param {Record<string, any>} [opts1]
 */
export function installGitShim(binDir, { socketPath, nodePath = process.execPath, basePath = process.env.PATH || '', realGit = undefined } = {}) {
  const real = realGit === undefined ? resolveRealGit(basePath, binDir) : realGit;
  if (!real) return null;
  mkdirSync(binDir, { recursive: true, mode: 0o700 });
  const client = join(binDir, 'git-broker-shim.mjs');
  copyReadOnly(GIT_SHIM_CLIENT_SOURCE, client);
  installBrokerModules(binDir);
  const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
  const git = join(binDir, 'git');
  writeFileSync(git, `#!/bin/sh
# nano git broker shim (issues #438, #505): only \`git push\` and \`git fetch\` are brokered (no credentials here);
# every other subcommand runs the real git unchanged.
real=${q(real)}
skip=0; sub=
for a in "$@"; do
  if [ "$skip" = 1 ]; then skip=0; continue; fi
  case "$a" in
    ${GIT_GLOBAL_VALUE_OPTS.join('|')}) skip=1 ;;
    -*) ;;
    *) sub=$a; break ;;
  esac
done
if [ "$sub" = push ] || [ "$sub" = fetch ]; then
  ${GH_BROKER_SOCKET_ENV}=\${${GH_BROKER_SOCKET_ENV}:-${q(socketPath)}} NANO_REAL_GIT="$real" exec ${q(nodePath)} ${q(client)} "$@"
fi
exec "$real" "$@"
`, { mode: 0o755 });
  chmodSync(git, 0o755);
  return real;
}

/** Shim-side: strip `-C <dir>` globals from the `-c`/`-C` prefix (resolving the cwd); other globals stay (policy denies). */
export function shimGitArgv(argv, cwd, realpath = null) {
  // `-C <dir>` anywhere in the `-c`/`-C` global prefix (git applies -C in order); `-c` stays.
  // With `realpath` (issue #617) each -C is resolved with FILESYSTEM semantics, as git's chdir does
  // (`alias/..` is the parent of the symlink TARGET, not lexically the start dir); it throws when a
  // directory cannot be resolved, so the caller can fail closed.
  let dir = cwd; const out = []; let i = 0;
  while (i < argv.length) {
    if (argv[i] === '-C' && i + 1 < argv.length) {
      const d = argv[i + 1];
      dir = realpath ? (d === '' ? realpath(dir) : realpath(isAbsolute(d) ? d : `${dir}${sep}${d}`)) : resolve(dir, d);
      i += 2; continue;
    }
    if (argv[i] === '-c' && i + 1 < argv.length) { out.push(argv[i], argv[i + 1]); i += 2; continue; }
    if (typeof argv[i] === 'string' && /^-c[^-]/.test(argv[i])) { out.push(argv[i]); i += 1; continue; }
    break;
  }
  return { argv: [...out, ...argv.slice(i)], cwd: dir };
}

/** True when a git URL/path names a LOCAL repository (a path or `file://`), never a network/helper transport. */
export function isLocalGitUrl(url) {
  const u = String(url ?? '').trim();
  if (!u) return false;
  if (u.startsWith('file://')) return true; // case-sensitive as in git: `FILE://` selects a `git-remote-FILE` helper
  if (u.includes('://')) return false;
  // scp-like `host:path` and `helper::addr` both have a colon before the first slash.
  const colon = u.indexOf(':'); const slash = u.indexOf('/');
  return colon < 0 || (slash >= 0 && slash < colon);
}

// Options of `git push` / `git fetch` that take a SEPARATE value argument.
const GIT_VALUE_OPTS = new Set(['-o', '--push-option', '--server-option', '--receive-pack', '--exec', '--upload-pack', '--depth', '--deepen',
  '--shallow-since', '--shallow-exclude', '--negotiation-tip', '--negotiation-restrict', '--negotiation-include', '--refmap', '-j', '--jobs', '--filter', '--recurse-submodules-default', '--submodule-prefix', '--porcelain-v']);

// Short options of `git push` / `git fetch` that take no value (`h` prints the usage).
const GIT_SHORT_FLAGS = { push: /^[vqdnfu46h]*$/, fetch: /^[vqafkmnpPtu46h]*$/ };

/** Is this long option of `git <sub>` (inline value and negation removed) in the option table, in full or abbreviated? */
function isKnownLongOption(sub, a) {
  const name = a.split('=')[0];
  const known = sub === 'push' ? [...PUSH_KNOWN_LONG, ...PUSH_RESTRICTED_LONG] : [...FETCH_KNOWN_LONG, ...FETCH_RESTRICTED_LONG];
  const names = name.startsWith('--no-') ? [name, `--${name.slice(5)}`] : [name];
  return names.some((n) => known.some((o) => o.startsWith(n)));
}

// Complete flags that happen to prefix a value option (`--porcelain` vs `--porcelain-v`).
const GIT_FULL_FLAGS = new Set(['--porcelain']);

/**
 * Issue #617: does this (shim-normalized) `git push|fetch` reach ONLY local repositories? Then it
 * needs no credentials and no network and the shim runs the real git directly (still inside the
 * agent's sandbox), whatever the cwd. Conservative: anything it cannot classify is NOT local and
 * goes to the broker as before. `git(args)` runs the real git in the request cwd and returns
 * stdout, or null on failure.
 */
/**
 * Issue #617: does the path operand `p` (relative to `cwd`) exist, resolved with FILESYSTEM semantics
 * as git does: symlinks are followed before `..` (realpath of the un-normalized join), never the lexical
 * `path.resolve`, which would drop `link/..` and miss a valid local repository behind a symlink.
 */
export function gitLocalPathExists(cwd, p, realpath = realpathSync.native) {
  if (typeof p !== 'string' || !p || p.includes('\0')) return false;
  const joined = p.startsWith('/') ? p : `${String(cwd).replace(/\/+$/, '')}/${p}`;
  try { realpath(joined); return true; } catch { return false; }
}

export function gitDestinationIsLocal(argv, git, exists = null) {
  const cfg = []; let i = 0;
  while (i < argv.length && (argv[i] === '-c' || /^-c./.test(argv[i]))) { if (argv[i] === '-c') { cfg.push('-c', argv[i + 1]); i += 2; } else { cfg.push(argv[i]); i += 1; } }
  const sub = argv[i];
  if (sub !== 'push' && sub !== 'fetch') return false;
  // Options that can reach MORE than the one destination (any position, abbreviations included):
  // --multiple/--all/--stdin/--repo and fetch's `-m` (also inside a short cluster); submodule recursion.
  // `--m` is already an unambiguous abbreviation of `--multiple`: any `--x` prefix counts.
  const reaches = (a, name) => a.length >= 3 && name.startsWith(a.split('=')[0]);
  let dest = null; let endOpts = false;
  for (let j = i + 1; j < argv.length; j++) {
    const a = argv[j];
    if (!endOpts && endsGitOptions(a)) { endOpts = true; continue; }
    if (!endOpts && a.startsWith('--')) {
      if (reaches(a, '--multiple') || reaches(a, '--stdin') || reaches(a, '--repo') || (sub === 'fetch' && reaches(a, '--all'))) return false;
      if (reaches(a, '--recurse-submodules') && !/^--recurse-submodules=no$/.test(a) && !a.startsWith('--recurse-submodules-')) return false;
      // Issue #630: an option this list does not know (newer git), in any form, is never local: it may reach
      // another repository, or take the next word, which would make us judge its value instead of the real
      // destination (2.56: `--negotiation-include loc net`).
      if (!isKnownLongOption(sub, a)) return false;
      if (GIT_VALUE_OPTS.has(a)) { j++; continue; }
      // An abbreviation of a value option (`--server-opt v`) would take the next word: refuse.
      if (GIT_FULL_FLAGS.has(a)) continue; // a complete flag, not an abbreviation (`--porcelain`)
      if (!a.includes('=') && [...GIT_VALUE_OPTS].some((o) => o.startsWith('--') && o.startsWith(a))) return false;
      continue;
    }
    if (!endOpts && a.startsWith('-') && a.length > 1) {
      // Short cluster: the first value letter takes the rest, or the next word when last (`-qo v`).
      // fetch: `-o`, `-j`; push: `-o` only (push's `-u` is --set-upstream, a flag).
      const v = a.slice(1).search(sub === 'fetch' ? /[oj]/ : /[o]/);
      // fetch's `-u` is --update-head-ok (a flag), but older docs/agents use it as --upload-pack:
      // either way the operand meaning is ambiguous, so a fetch with `-u` stays brokered (fail closed).
      if (sub === 'fetch' && /[mu]/.test(a.slice(1, v < 0 ? undefined : v + 1))) return false;
      if (!GIT_SHORT_FLAGS[sub].test(a.slice(1, v < 0 ? undefined : v + 1))) return false; // unknown letter: fail closed (#630)
      if (v >= 0 && v + 2 === a.length) j++;
      continue;
    }
    if (dest == null) dest = a; // later positionals are refspecs
  }
  const g = (args) => git([...cfg, ...args]);
  const val = (k) => { const out = g(['config', '--get', k]); return out == null ? '' : String(out).trim(); };
  // Presence, not the last value: a trailing EMPTY value (`pushurl = https://…` then `pushurl =`) makes
  // `--get` return '' while git still uses the earlier entries, so every gate keys on the key existing.
  const has = (k) => g(['config', '--get-all', k]) != null;
  // A push-only rewrite (url.*.pushInsteadOf) is not applied by `ls-remote --get-url`: stay brokered.
  if (sub === 'push' && String(g(['config', '--get-regexp', '^url\\..*\\.pushinsteadof$']) ?? '').trim()) return false;
  if (dest == null) {
    // Full ref, not `--short`: a tag named like the branch makes `--short` answer `heads/<b>`.
    const head = String(g(['symbolic-ref', '--quiet', 'HEAD']) ?? '').trim();
    const branch = head.startsWith('refs/heads/') ? head.slice('refs/heads/'.length) : '';
    dest = (sub === 'push' && ((branch && val(`branch.${branch}.pushRemote`)) || val('remote.pushDefault')))
      || (branch && val(`branch.${branch}.remote`)) || '';
    if (!dest) {
      // No configured default: git uses the SOLE configured remote before falling back to `origin`.
      // Enumeration failure fails closed (brokered).
      const out = g(['remote']);
      if (out == null) return false;
      const remotes = String(out).split('\n').map((r) => r.trim()).filter(Boolean);
      dest = remotes.length === 1 ? remotes[0] : 'origin';
    }
  }
  if (!dest || dest.startsWith('-')) return false;
  if (has(`remotes.${dest}`)) return false; // a remote group fetches several remotes
  // A bundle URI makes fetch download over the network even from a local remote: stay brokered.
  if (sub === 'fetch' && (has('fetch.bundleURI') || has('transfer.bundleURI'))) return false;
  let urls;
  // A remote configured with only a pushurl (no url) is still a named remote: resolve it, never as a path.
  if (has(`remote.${dest}.url`) || has(`remote.${dest}.pushurl`)) {
    if (has(`remote.${dest}.vcs`)) return false;
    const out = g(['remote', 'get-url', ...(sub === 'push' ? ['--push'] : []), '--all', dest]);
    if (out == null) return false;
    urls = String(out).split('\n').map((u) => u.trim()).filter(Boolean);
    // An empty value resets the list in newer git but not in older git: any configured network
    // url/pushurl keeps the call brokered, whatever `get-url` resolves (fail closed).
    // A push uses only the pushurl entries when any non-empty one is configured (the fetch url is
    // then unused); with none (or only empty resets) it falls back to url, so check both (fail closed).
    const rawOf = (k) => String(g(['config', '--get-all', `remote.${dest}.${k}`]) ?? '').split('\n').map((u) => u.trim()).filter(Boolean);
    const effectiveIsLocal = (u) => { const o = g(['ls-remote', '--get-url', u]); const e = o == null ? '' : String(o).trim(); return !!e && e !== u && isLocalGitUrl(e); };
    const pushRaw = sub === 'push' ? rawOf('pushurl') : [];
    for (const k of (sub === 'push' && pushRaw.length ? ['pushurl'] : sub === 'push' ? ['url', 'pushurl'] : ['url'])) {
      // Judge each raw entry by its EFFECTIVE url (`url.*.insteadOf` applied), as git uses it.
      if (rawOf(k).some((u) => !isLocalGitUrl(u) && !effectiveIsLocal(u))) return false;
    }
  } else {
    // A path: explicit (`/`, `./`, `../`, file://) or a relative one that exists; an unknown name goes to the broker.
    const explicit = /^(file:\/\/|\/|\.\.?\/|\.\.?$)/i.test(dest);
    // A legacy named remote (`.git/remotes/<name>`, `.git/branches/<name>`) can list several URLs that
    // `ls-remote --get-url` reports only the first of: any such file keeps the call brokered (fail closed).
    if (!dest.includes('/') && dest !== '.' && dest !== '..') {
      for (const d of ['remotes', 'branches']) {
        const p = g(['rev-parse', '--git-path', `${d}/${dest}`]);
        if (p == null || typeof exists !== 'function' || exists(String(p).trim())) return false;
      }
    }
    if (!explicit && !isLocalGitUrl(dest)) {
      // A network-shaped URL rewritten by `url.*.insteadOf` to a local repository needs no network:
      // judge the EFFECTIVE url (pushInsteadOf was refused above for push).
      const out = g(['ls-remote', '--get-url', dest]);
      const eff = out == null ? '' : String(out).trim();
      return !!eff && eff !== dest && isLocalGitUrl(eff);
    }
    if (!explicit && !(typeof exists === 'function' && exists(dest))) return false;
    const out = g(['ls-remote', '--get-url', dest]); // applies url.*.insteadOf
    if (out == null) return false;
    urls = [String(out).trim()];
  }
  return urls.length > 0 && urls.every(isLocalGitUrl);
}

// Issue #617: config pinned on the direct (local) run so submodule recursion configured in the repo
// cannot reach a network submodule remote; explicit recursion flags are refused by the classifier.
export const GIT_LOCAL_PASSTHROUGH_CONFIG = ['-c', 'submodule.recurse=false', '-c', 'fetch.recurseSubmodules=false', '-c', 'push.recurseSubmodules=no', '-c', 'fetch.all=false'];

/** Insert the passthrough pins right before the subcommand, AFTER the caller's global `-c`/`-C`, so they win. */
export function withLocalPassthroughPins(argv) {
  let i = 0;
  while (i < argv.length && /^-/.test(argv[i])) i += (argv[i] === '-c' || argv[i] === '-C') ? 2 : 1;
  const sub = argv[i];
  // `submodule.<name>.fetchRecurseSubmodules` (incl. `.gitmodules`) overrides `fetch.recurseSubmodules`;
  // only the command-line flag beats every per-submodule setting, so fetch/push also get it.
  const flag = (sub === 'fetch' || sub === 'push') ? ['--recurse-submodules=no'] : [];
  return [...argv.slice(0, i), ...GIT_LOCAL_PASSTHROUGH_CONFIG, ...argv.slice(i, i + 1), ...flag, ...argv.slice(i + 1)];
}

// Repo-local config that could run code or redirect a credentialed push is overridden at
// command-line precedence (hooks, fsmonitor, ssh command, TLS verification).
export const GIT_PUSH_SAFE_CONFIG = [['core.hooksPath', '/dev/null'], ['core.fsmonitor', 'false'], ['core.sshCommand', 'ssh'], ['core.askPass', ''], ['http.sslVerify', 'true'], ['credential.helper', ''], ['credential.useHttpPath', 'false'],
  // No submodule pushes (they'd run from other repos to unchecked remotes/branches), no signing
  // program, no git:// proxy command (the transport itself is pinned per URL in brokerPushUrlConfig).
  ['push.recurseSubmodules', 'no'], ['core.alternateRefsCommand', 'true'], ['core.alternateRefsPrefixes', ''], ['submodule.recurse', 'false'], ['push.gpgSign', 'false'], ['core.gitProxy', 'none'],
  // Issue #505: the brokered fetch never recurses into submodules or starts auto gc/maintenance.
  ['fetch.recurseSubmodules', 'false'], ['gc.auto', '0'], ['maintenance.auto', 'false'], ['fetch.writeCommitGraph', 'false']];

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
/**
 * Client-certificate settings in agent-writable config (issue #461). The credentialed host push
 * must not present an agent-chosen client certificate/key (or load a key engine), but it cannot
 * neutralise them by pinning an empty value: GnuTLS-backed git (Debian/Ubuntu) reads `''` as a
 * file path and fails every push with "error reading X.509 key or certificate file". So the
 * broker audits instead and refuses the push when any is set. `listing` is
 * `git config --name-only --get-regexp` output; returns the offending keys. Pure.
 */
export const CLIENT_CERT_CONFIG_RE = '^http\\.(.*\\.)?ssl(cert|key|certtype|keytype|certpasswordprotected)$';
export function agentClientCertConfig(listing) {
  return [...new Set(String(listing || '').split('\n').map((k) => k.trim()).filter((k) => /^http\.(.*\.)?ssl(cert|key|certtype|keytype|certpasswordprotected)$/i.test(k)))];
}

export function brokerPushUrlConfig(url, { hostCaInfo = null, hostCaPath = null, hostProxy = null } = {}) {
  const out = [['url.' + url + '.insteadOf', url], ['url.' + url + '.pushInsteadOf', url], ['http.curloptResolve', '']];
  // Only the push URL's own transport is allowed (no ext::/git:// /fd:: via config or rewrites).
  const scheme = /^([a-z][a-z0-9+.-]*):\/\//i.exec(url)?.[1]?.toLowerCase() || (/^[^/@:]+@[^/:]+:/.test(url) ? 'ssh' : null);
  out.push(['protocol.allow', 'never']);
  if (scheme) out.push([`protocol.${scheme}.allow`, 'always']);
  // http.emptyAuth=true (both forms): with the default `auto`, git 2.56 first tries the URL's
  // username with an empty password and, after GitHub's 401, prompts `Username for
  // 'https://github.com'` WITHOUT the nonce user, so the nonce-gated askpass refuses and every
  // brokered push fails (seen on a worker host). With `true`, git asks `Password for
  // 'https://nano-…@github.com'` on every version tested (2.43, 2.56).
  const httpPins = [['proxy', hostProxy || ''], ['curloptResolve', ''], ['extraHeader', ''], ['cookieFile', ''], ['sslVerify', 'true'], ['emptyAuth', 'true'], ['proxySSLCert', ''], ['proxySSLKey', ''], ['proxySSLCAInfo', '']];
  if (hostCaInfo) httpPins.push(['sslCAInfo', hostCaInfo]);
  if (hostCaPath) httpPins.push(['sslCAPath', hostCaPath]);
  for (const [k, v] of httpPins) { out.push([`http.${k}`, v]); out.push([`http.${url}.${k}`, v]); }
  return out;
}

/**
 * Remote-config audit for a brokered push/fetch (null = ok, else the refusal reason). A
 * receive-/upload-pack override runs a program (multi-valued: git uses the repo's FIRST one).
 * For a fetch (#505 review r4): a remote GROUP (`remotes.<name>`) would fan the credentialed fetch
 * out to unaudited remotes, and an fsck skipList makes git read a host file and print malformed
 * lines into the stderr returned to the agent. Fails closed when an audit cannot run.
 * `localGit(args)` → { status, stdout } (credential-free).
 */
export function brokerRemoteConfigRefusal(localGit, { verb = 'push', trackingRemote = null, dest = null } = {}) {
  for (const k of verb === 'fetch' ? ['uploadpack', 'receivepack'] : ['receivepack']) if (trackingRemote && localGit(['config', '--get-all', `remote.${trackingRemote}.${k}`]).status === 0) return `remote '${trackingRemote}' sets ${k}; not available through the broker`;
  if (verb !== 'fetch') return null;
  if (dest) {
    const gr = localGit(['config', '--get-all', `remotes.${dest}`]);
    if (gr.status === 0) return `'${dest}' is a remote group; fetch one remote at a time`;
    if (gr.status !== 1) return 'could not audit remote groups';
  }
  const sr = localGit(['config', '--name-only', '--get-regexp', '^((fetch|transfer|receive)\\.)?fsck\\.skiplist$']);
  const out = String(sr.stdout || '').trim();
  if (sr.status !== 0 && !(sr.status === 1 && !out)) return 'could not audit fsck skip-list settings';
  if (out) return `repository config sets an fsck skip list (${out.split('\n').join(', ')}); remove it`;
  // #505 r8: the fetch runs with GIT_DIR on a private dir, so a conditional include
  // (`includeIf.gitdir:…`) could load config — e.g. fetch.bundleURI — only in that context,
  // after these audits. Refuse every repository-scope include so the audited config IS the
  // config the fetch sees.
  for (const scope of ['--local', '--worktree']) {
    const ir = localGit(['config', scope, '--name-only', '--get-regexp', '^include(if\\..*)?\\.path$']);
    const iout = String(ir.stdout || '').trim();
    if (ir.status !== 0 && !(ir.status === 1 && !iout)) return 'could not audit config includes';
    if (iout) return `repository config uses includes (${[...new Set(iout.split('\n'))].join(', ')}); not available through the fetch broker`;
  }
  // #505 r5: fetch.bundleURI makes git copy an arbitrary (local) URI into the workspace.
  const br = localGit(['config', '--name-only', '--get-regexp', '^fetch\\.bundleuri$']);
  const bout = String(br.stdout || '').trim();
  if (br.status !== 0 && !(br.status === 1 && !bout)) return 'could not audit fetch.bundleURI';
  if (bout) return 'repository config sets fetch.bundleURI; remove it';
  return null;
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
 * HTTPS path is gated at connection time by the repo-scoped credential helper; this is the SSH equivalent:
 * `core.sshCommand` runs this check, which allows only `git@github.com` + `git-receive-pack` of
 * exactly the validated `repo`, then execs the real ssh. Pure and table-tested.
 * `argv` = the arguments git hands the ssh command.
 */
export function sshPushGateAllows(argv, repo, service = 'git-receive-pack') {
  if (service !== 'git-receive-pack' && service !== 'git-upload-pack') return false;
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
  const m = /^(git-receive-pack|git-upload-pack) '\/?([^']+?)(?:\.git)?\/?'$/.exec(cmd);
  if (!m || m[1] !== service) return false;
  return m[2].toLowerCase() === repo.toLowerCase();
}

/** Source of the gate script (`node <file> <ssh args…>`); env NANO_SSH_ONLY_REPO = validated repo. */
export function sshPushGateScript() {
  return `const { spawnSync } = require('node:child_process');\n`
    + `const allows = ${sshPushGateAllows.toString()};\n`
    + `const argv = process.argv.slice(2);\n`
    + `if (!allows(argv, process.env.NANO_SSH_ONLY_REPO || '', process.env.NANO_SSH_GATE_SERVICE || 'git-receive-pack')) { process.stderr.write('git (nano broker): refused — the destination changed after validation\\n'); process.exit(128); }\n`
    + `const r = spawnSync('ssh', argv, { stdio: 'inherit' });\n`
    + `process.exit(r.status == null ? 128 : r.status);\n`;
}

/**
 * Issue #523: the exact protected-branch guard. Runs as the brokered push's pre-push hook, so it
 * sees every ref update AFTER git resolved refspecs, push.default, remote.<r>.push/mirror, --all,
 * --prune and --mirror. `lines` = the hook's stdin lines (`<lref> <lsha> <rref> <rsha>`);
 * `isAncestor(old, new)` is true when `new` fast-forwards `old` (false when unknown); the hook's
 * check ignores refs/replace and grafts so it sees the graph push actually transfers. Returns the
 * refused branch, or null. A creation is allowed; a deletion or non-fast-forward is refused. Pure.
 */
export function protectedRefUpdateViolation(lines, protectedBranches, isAncestor) {
  const prot = new Set((Array.isArray(protectedBranches) ? protectedBranches : []).map((b) => String(b).replace(/^refs\/heads\//, ''))); // a qualified base (refs/heads/x) protects x
  const zero = (s) => /^0+$/.test(s);
  for (const line of lines) {
    const [, lsha, rref, rsha] = String(line).trim().split(/\s+/);
    if (!rref || !rref.startsWith('refs/heads/') || !prot.has(rref.slice('refs/heads/'.length))) continue;
    if (!rsha || zero(rsha)) continue;
    if (!lsha || zero(lsha) || !isAncestor(rsha, lsha)) return rref.slice('refs/heads/'.length);
  }
  return null;
}

/**
 * Issue #439: bind the pre-push secret scan's verdict to the objects git ACTUALLY sends. `lines` =
 * the pre-push hook's stdin; `coverage` = { commits, exclude } recorded by the clean scan;
 * `outgoing(lsha, exclude)` lists the commits reachable from lsha and not from exclude (null when
 * git cannot tell), and `typeOf(sha)` the object type. Refuses (returns a reason) when an update
 * sends a commit the scan did not inspect — a branch the agent advanced after the scan, a
 * remote-tracking/wildcard/configured refspec source, a dangling SHA — or a non-commit object
 * (an annotated tag message is never scanned). Fail closed on an unreadable coverage. Pure.
 */
export function scanCoverageViolation(lines, coverage, outgoing, typeOf) {
  if (!coverage || !Array.isArray(coverage.commits) || !Array.isArray(coverage.exclude)) return 'the pre-push secret scan coverage is unreadable';
  const seen = new Set(coverage.commits);
  for (const line of lines) {
    const [lref, lsha] = String(line).trim().split(/\s+/);
    if (!lsha || /^0+$/.test(lsha)) continue; // a deletion sends no objects
    if (typeOf(lsha) !== 'commit') return `'${String(lref).slice(0, 80)}' is not a commit; the secret scan inspects only commits`;
    const out = outgoing(lsha, coverage.exclude);
    if (!out) return `could not list the commits '${String(lref).slice(0, 80)}' sends`;
    const miss = out.find((c) => !seen.has(c));
    if (miss) return `'${String(lref).slice(0, 80)}' sends commit ${miss.slice(0, 12)} that the pre-push secret scan did not inspect (it changed after the scan, or is not a local branch); push again`;
  }
  return null;
}

/**
 * The pre-push hook script (node): protectedRefUpdateViolation (NANO_PROTECTED_BRANCHES = JSON list)
 * and, when NANO_SCAN_COVERAGE names a file, scanCoverageViolation against that file.
 */
export function protectedRefGuardScript() {
  return `const { spawnSync } = require('node:child_process');\n`
    + `const violation = ${protectedRefUpdateViolation.toString()};\n`
    + `const coverageViolation = ${scanCoverageViolation.toString()};\n`
    + `let prot = []; try { prot = JSON.parse(process.env.NANO_PROTECTED_BRANCHES || '[]'); } catch { process.stderr.write('git (nano broker): refused — unreadable protected-branch list\\n'); process.exit(1); }\n`
    + `const input = require('node:fs').readFileSync(0, 'utf8').split('\\n').filter(Boolean);\n`
    + `const genv = { ...process.env, GIT_NO_REPLACE_OBJECTS: '1', GIT_GRAFT_FILE: '/dev/null', GIT_NO_LAZY_FETCH: '1' };\n`
    + `const isAncestor = (a, b) => spawnSync('git', ['--no-replace-objects', 'merge-base', '--is-ancestor', a, b], { stdio: 'ignore', env: genv }).status === 0;\n`
    + `const hit = violation(input, prot, isAncestor);\n`
    + `if (hit) { process.stderr.write(\`git (nano broker): refused — forced update or deletion of protected branch '\${hit}' is not allowed; force-push only the job's own work branch\\n\`); process.exit(1); }\n`
    + `if (process.env.NANO_SCAN_COVERAGE) {\n`
    + `  let cov = null; try { cov = JSON.parse(require('node:fs').readFileSync(process.env.NANO_SCAN_COVERAGE, 'utf8')); } catch {}\n`
    + `  const typeOf = (x) => { const r = spawnSync('git', ['--no-replace-objects', 'cat-file', '-t', x], { encoding: 'utf8', env: genv }); return r.status === 0 ? String(r.stdout).trim() : null; };\n`
    + `  const outgoing = (x, ex) => { const r = spawnSync('git', ['--no-replace-objects', 'rev-list', '--stdin'], { encoding: 'utf8', env: genv, maxBuffer: 256 * 1024 * 1024, input: [x, '--not', ...ex].join('\\n') + '\\n' }); return r.status === 0 ? String(r.stdout).split('\\n').filter(Boolean) : null; };\n`
    + `  const why = coverageViolation(input, cov, outgoing, typeOf);\n`
    + `  if (why) { process.stderr.write('git (nano broker): refused — ' + why + '\\n'); process.exit(1); }\n`
    + `}\n`;
}

/**
 * Install the guard into a fresh hooks dir `dir` (0700) and return the config pins + env for the
 * push (`core.hooksPath` overrides the safe `/dev/null` pin, which comes earlier). Null when there
 * is nothing to protect.
 */
export function installProtectedRefGuard(dir, protectedBranches, nodePath = process.execPath, { coverageFile = null } = {}) {
  const prot = Array.isArray(protectedBranches) && protectedBranches.length;
  if (!prot && !coverageFile) return null;
  const q = (v) => `'${String(v).replace(/'/g, `'\\''`)}'`;
  const script = join(dir, 'guard.cjs');
  writeFileSync(script, protectedRefGuardScript(), { mode: 0o600 });
  writeFileSync(join(dir, 'pre-push'), `#!/bin/sh\nexec ${q(nodePath)} ${q(script)}\n`, { mode: 0o700 });
  return { pins: [['core.hooksPath', dir]], env: { NANO_PROTECTED_BRANCHES: JSON.stringify(prot ? protectedBranches : []), ...(coverageFile ? { NANO_SCAN_COVERAGE: coverageFile } : {}) } };
}

/**
 * Issue #472: the brokered HTTPS push gets its token from a credential helper scoped to the exact
 * validated repository, never from a URL-username-gated askpass. git 2.56 strips the userinfo from
 * the URL it hands `send-pack`, so the receive-pack POST prompts a bare `Username for
 * 'https://github.com'` that names neither the nonce user nor the repo. A credential helper gets
 * structured protocol/host/path fields on every git version (with `credential.useHttpPath=true`),
 * so the gate keys on the repo path instead. `scope` = { protocol, host, path } of the validated
 * push URL; `fields` = the parsed `key=value` request git sends the helper. Pure.
 */
export function brokerCredentialAllows(fields, scope) {
  if (!fields || !scope) return false;
  const norm = (p) => String(p || '').replace(/^\/+/, '').replace(/\/+$/, '').replace(/\.git$/i, '').toLowerCase();
  const want = norm(scope.path);
  return !!want && String(fields.protocol || '') === String(scope.protocol || '')
    && String(fields.host || '').toLowerCase() === String(scope.host || '').toLowerCase()
    && norm(fields.path) === want;
}

/** The scope a push URL authorises: { protocol, host, path } (userinfo dropped), or null. Pure. */
export function brokerCredentialScope(url) {
  let u;
  try { u = new URL(String(url)); } catch { return null; }
  const protocol = u.protocol.replace(/:$/, '');
  const path = u.pathname.replace(/^\/+/, '').replace(/\/+$/, '');
  if (!/^https?$/.test(protocol) || !u.host || !path) return null;
  return { protocol, host: u.host, path };
}

/**
 * Config pins for the scoped helper: clear every inherited helper (`credential.helper=` is read
 * last, so it resets repo/global helpers), add ours only under the exact repo URL, and send the
 * path to helpers. `helperCmd` is the shell command git runs (`!`-prefixed by the caller).
 */
export function brokerCredentialConfig(scope, helperCmd) {
  const scoped = `${scope.protocol}://${scope.host}/${scope.path}`;
  return [['credential.helper', ''], ['credential.useHttpPath', 'true'], [`credential.${scoped}.helper`, ''], [`credential.${scoped}.helper`, helperCmd]];
}

/** Source of the helper (`node <file> get|store|erase`); env NANO_CRED_SCOPE = JSON scope, NANO_CRED_TOKEN_FILE = path of a 0600 file holding the token (issue #518: never the env). */
export function brokerCredentialHelperScript() {
  return `const allows = ${brokerCredentialAllows.toString()};\n`
    + `const op = process.argv[2];\n`
    + `if (op !== 'get') process.exit(0);\n`
    + `let input = '';\n`
    + `process.stdin.on('data', (d) => { input += d; });\n`
    + `process.stdin.on('end', () => {\n`
    + `  const fields = {};\n`
    + `  for (const line of input.split('\\n')) { const i = line.indexOf('='); if (i > 0) fields[line.slice(0, i)] = line.slice(i + 1); }\n`
    + `  let scope = null; try { scope = JSON.parse(process.env.NANO_CRED_SCOPE || 'null'); } catch {}\n`
    + `  const where = (fields.protocol || '?') + '://' + (fields.host || '?') + '/' + (fields.path || '');\n`
    + `  if (!allows(fields, scope)) { process.stderr.write('nano credential helper: refused ' + JSON.stringify(where) + ' (answers only the validated push repository)\\n'); process.exit(0); }\n`
    + `  let tok = ''; try { tok = require('fs').readFileSync(process.env.NANO_CRED_TOKEN_FILE || '', 'utf8'); } catch {}\n`
    + `  if (!tok || /[\\r\\n]/.test(tok)) { process.stderr.write('nano credential helper: no usable token file for ' + JSON.stringify(where) + '\\n'); process.exit(0); }\n`
    + `  process.stdout.write('username=x-access-token\\npassword=' + tok + '\\n');\n`
    + `});\n`;
}

/**
 * Issue #556: with a non-TTY stdout (every sandbox), `gh issue|pr view --comments` prints ONLY the
 * comments in gh's raw format — no title or body — so an item with no comments prints nothing and
 * exits 0. That is gh's own behaviour (the brokered stdout is byte-identical), but agents read it as a
 * lost output. Returns a stderr note for that case (stdout is left untouched), else null.
 */
export function viewCommentsNote(argv, { exitCode, stdoutBytes } = {}) {
  if (!Array.isArray(argv) || exitCode !== 0) return null;
  const args = [];
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '-R' || argv[i] === '--repo') { i++; continue; }
    if (typeof argv[i] === 'string' && /^(--repo=|-R.)/.test(argv[i])) continue;
    args.push(argv[i]);
  }
  const cmd = args[0];
  const sub = typeof args[1] === 'string' && Object.hasOwn(SUB_ALIASES, args[1]) ? SUB_ALIASES[args[1]] : args[1];
  if ((cmd !== 'issue' && cmd !== 'pr') || sub !== 'view') return null;
  const rest = args.slice(2);
  if (!rest.some((a) => a === '--comments' || a === '-c')) return null;
  if (rest.some((a) => /^(--json|--jq|-q|--template|-t|--web|-w)(=|$)/.test(a))) return null;
  const what = cmd === 'pr' ? 'pull request' : 'issue';
  if (stdoutBytes === 0) {
    return `gh (nano broker): this ${what} has no comments. Without a terminal, \`gh ${cmd} view --comments\` prints only the comments (no title or body); run \`gh ${cmd} view\` without --comments for the body.\n`;
  }
  return `gh (nano broker): without a terminal, \`gh ${cmd} view --comments\` prints only the comments (no title or body); run \`gh ${cmd} view\` without --comments for the body.\n`;
}

/** Issue #455: the built-in command table, for the drift check against the installed gh (`gh-command-drift.mjs`). */
export const GH_COMMAND_TABLE = Object.freeze({
  builtins: GH_BUILTINS,
  subcommands: GH_SUBCOMMANDS,
  nested: GH_NESTED,
  leaves: GH_LEAF_CMDS,
  denied: new Set([...DENIED.keys()].filter((k) => !k.includes(' '))),
});
