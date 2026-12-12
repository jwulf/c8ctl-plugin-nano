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
// `git push` brokering is separate (issue #438 / PR #440).
import { createServer, connect } from 'node:net';
import { spawn, execFile, execFileSync, spawnSync } from 'node:child_process';
import { chmodSync, copyFileSync, mkdirSync, rmSync, writeFileSync, realpathSync } from 'node:fs';
import { dirname, join, resolve, sep, delimiter } from 'node:path';
import { fileURLToPath } from 'node:url';

export const GH_BROKER_SOCKET_ENV = 'NANO_GH_BROKER_SOCK';
export const GH_BROKER_ENABLE_ENV = 'NANO_GH_BROKER';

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
  'repo deploy-key add': ['-t', '--title'],
  'repo view': ['-b', '--branch'],
  'issue develop': ['-i', '--issue-repo', '--branch-repo', '-b', '--base', '-n', '--name'],
  'repo create': ['-p', '--template', '-d', '--description', '--homepage', '-t', '--team', '-g', '--gitignore', '-l', '--license', '-s', '--source', '-r', '--remote'],
  'attestation trusted-root': ['--tuf-root', '--tuf-url', '--hostname'],
  'attestation verify': ['-b', '--bundle', '--custom-trusted-root', '-o', '--owner', '-R', '--repo', '--signer-workflow', '--signer-repo', '--cert-identity', '--cert-oidc-issuer', '-d', '--digest-alg', '-L', '--limit', '--predicate-type'],
  'issue comment': ['-b', '--body', '-F', '--body-file'],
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
const GH_BUILTINS = new Set(['agent-task', 'api', 'attestation', 'auth', 'browse', 'cache', 'codespace', 'completion', 'config', 'gist', 'gpg-key', 'issue', 'label', 'org', 'pr', 'preview', 'project', 'release', 'repo', 'ruleset', 'run', 'search', 'secret', 'ssh-key', 'status', 'variable', 'workflow']);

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
]);

/** Commands where a bare positional names a host file (only stdin `-` is allowed). */
const FILE_POSITIONAL = new Set(['gist create', 'ssh-key add', 'repo deploy-key add', 'gpg-key add', 'attestation verify']);
/** Host file/dir flags per command (read or write a host path regardless of value). */
const HOST_PATH_FLAGS = { 'gist edit': ['-a', '--add'], 'repo create': ['-s', '--source', '-c', '--clone'], 'repo fork': ['--clone'], 'attestation trusted-root': ['--tuf-root'], 'attestation verify': ['-b', '--bundle', '--custom-trusted-root'] };
/** Flags whose value names a repository (possibly HOST/OWNER/REPO) besides -R/--repo. */
const REPO_VALUE_FLAGS = { 'issue develop': ['-i', '--issue-repo', '--branch-repo'], 'repo create': ['-p', '--template'] };
/** Flags that read a host file (the shim inlines readable files as stdin first). */
const HOST_FILE_FLAGS = new Set(['-F', '--from-file', '--body-file', '--input', '--env-file', '--notes-file', '--template-file', '--signer-workflow']);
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
  gist: ['clone', 'create', 'delete', 'edit', 'list', 'rename', 'view'],
  'gpg-key': ['add', 'delete', 'list'],
  issue: ['close', 'comment', 'create', 'delete', 'develop', 'edit', 'list', 'lock', 'pin', 'reopen', 'status', 'transfer', 'unlock', 'unpin', 'view'],
  label: ['clone', 'create', 'delete', 'edit', 'list'],
  org: ['list'],
  pr: ['checkout', 'checks', 'close', 'comment', 'create', 'diff', 'edit', 'list', 'lock', 'merge', 'ready', 'reopen', 'revert', 'review', 'status', 'unlock', 'update-branch', 'view'],
  preview: ['prompter'],
  project: ['close', 'copy', 'create', 'delete', 'edit', 'field-create', 'field-delete', 'field-list', 'item-add', 'item-archive', 'item-create', 'item-delete', 'item-edit', 'item-list', 'link', 'list', 'mark-template', 'unlink', 'view'],
  release: ['create', 'delete', 'delete-asset', 'download', 'edit', 'list', 'upload', 'view', 'verify', 'verify-asset'],
  repo: ['archive', 'autolink', 'clone', 'create', 'delete', 'deploy-key', 'edit', 'fork', 'gitignore', 'license', 'list', 'rename', 'set-default', 'sync', 'unarchive', 'view'],
  ruleset: ['check', 'list', 'view'],
  run: ['cancel', 'delete', 'download', 'list', 'rerun', 'view', 'watch'],
  search: ['code', 'commits', 'issues', 'prs', 'repos'],
  secret: ['delete', 'list', 'set'],
  'ssh-key': ['add', 'delete', 'list'],
  variable: ['delete', 'get', 'list', 'set'],
  workflow: ['disable', 'enable', 'list', 'run', 'view'],
};
/** gh's built-in subcommand aliases → canonical name (so every guard keys on one name). */
const SUB_ALIASES = { new: 'create', ls: 'list', co: 'checkout', remove: 'delete', rm: 'delete' };
const HELP_RE = /^(--help|-h)(=.*)?$/;
/** Nested built-in groups → their executable leaves (unknown leaves are aliases: fail closed). */
const GH_NESTED = {
  'repo autolink': ['create', 'delete', 'list', 'view'],
  'repo deploy-key': ['add', 'delete', 'list'],
  'repo gitignore': ['list', 'view'],
  'repo license': ['list', 'view'],
};
/** Commands whose positional operand is a repository ([HOST/]OWNER/REPO, any host label). */
const REPO_OPERAND_CMDS = new Set(['repo', 'label clone', 'issue transfer']);

const deny = (reason, extra = {}) => ({ allow: false, reason: `${reason} — ${DENY_HINT}`, ...extra });
const MISSING_OPERAND_DENY = (name) => `flag ${name} needs an argument`;
const flagValues = (flags, ...names) => flags.filter((f) => names.includes(f.name)).map((f) => f.value);
const hasFlag = (flags, ...names) => flags.some((f) => names.includes(f.name));
/** Top-level gh commands that are leaves (take flags directly); every other built-in is a group. */
const GH_LEAF_CMDS = new Set(['api', 'status', 'completion']);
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
 *   ctx   — { env: { GH_REPO, GH_HOST }, cwdRepos, cwdBranch }
 * Returns { allow, reason, kind, repo, argv (to execute), env (extra exec env) }.
 */
export function evaluateGhPolicy(argv, scope, ctx = {}) {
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
  const { flags, positionals, items, missingOperand } = parseArgs(rest, [...VALUE_FLAGS.common, ...keyValueFlags]);
  // Help is recognized value-aware (a `-b --help` body is an operand, not a help request) and
  // canonicalized to `gh <path> --help` with every other argument dropped.
  const helpFlags = flags.filter((f) => f.name === '--help' || (f.name === '-h' && !keyValueFlags.includes('-h')));
  if (helpFlags.length) {
    if (helpFlags.some((f) => f.value !== true)) return deny('--help=<value> is not supported by the broker; use plain --help');
    return { allow: true, kind: 'read', reason: 'help', repo: null, argv: [...path, '--help'], env: {} };
  }
  const whole = DENIED.get(cmd) ?? (typeof sub === 'string' ? DENIED.get(`${cmd} ${sub}`) : undefined);
  if (whole) return deny(`gh ${DENIED.has(cmd) ? cmd : `${cmd} ${sub}`}: ${whole}`);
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
  if (REPO_OPERAND_CMDS.has(cmd) || REPO_OPERAND_CMDS.has(key)) for (const p of positionals) { const h = foreignRepoHost(p); if (h) return deny(`repo ${p}: host ${h} is not brokered (only github.com)`); }
  if (!isApi) for (const p of positionals) { const h = foreignSelectorHost(p); if (h) return deny(`selector ${p}: host ${h} is not brokered (only github.com)`); }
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
  return { allow: true, kind: 'pass-through', reason: key, repo, argv: out, env: execEnv };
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
 * Shim-side rewrite (value-aware, shared parser): file flags (`issue`/`pr` -F/--body-file,
 * `api --input`) become `-` and the named file is returned so the shim reads it in the sandbox.
 */
export function shimRewriteFiles(argv) {
  const cmd = argv[0];
  // Commands whose content comes from stdin (no file flag): forward the caller's stdin.
  if ((cmd === 'gist' && (argv[1] === 'create' || argv[1] === 'edit') && argv.slice(2).includes('-'))
    || ((cmd === 'ssh-key' || cmd === 'gpg-key') && argv[1] === 'add' && argv.slice(2).includes('-'))
    || (cmd === 'repo' && argv[1] === 'deploy-key' && argv[2] === 'add' && argv.slice(3).includes('-'))
    || ((cmd === 'secret' || cmd === 'variable') && argv[1] === 'set' && parseArgs(argv.slice(2), [...VALUE_FLAGS.common, ...VALUE_FLAGS[`${cmd} set`]]).flags.some((f) => (f.name === '-f' || f.name === '--env-file') && f.value === '-'))
    || (cmd === 'release' && argv[1] === 'create' && parseArgs(argv.slice(2), [...VALUE_FLAGS.common, ...VALUE_FLAGS['release create']]).flags.some((f) => (f.name === '-F' || f.name === '--notes-file') && f.value === '-'))
    || ((cmd === 'secret' || cmd === 'variable') && argv[1] === 'set' && !parseArgs(argv.slice(2), [...VALUE_FLAGS.common, ...VALUE_FLAGS[`${cmd} set`]]).flags.some((f) => ['-b', '--body', '-f', '--env-file'].includes(f.name)))) {
    return { argv: [...argv], file: null, stdin: true };
  }
  const fileFlags = cmd === 'api' ? ['--input'] : (cmd === 'issue' || cmd === 'pr') ? ['-F', '--body-file'] : (cmd === 'agent-task' && argv[1] === 'create') ? ['-F', '--from-file'] : [];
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
  if (argv[0] !== 'api' && typeof argv[1] === 'string' && Object.hasOwn(SUB_ALIASES, argv[1])) argv = [argv[0], SUB_ALIASES[argv[1]], ...argv.slice(2)];
  const [cmd, sub] = argv;
  if (cmd === 'auth') {
    return { argv: [], file: null, stdin: false, filter: null, local: { code: 1, stderr: `gh (nano broker): gh auth is not available — there is no GitHub credential in this sandbox by design; the nano supervisor brokers gh and pushes your branch\n` } };
  }
  const head = cmd === 'api' ? 1 : 2;
  const key = cmd === 'api' ? 'api' : `${cmd} ${sub}`;
  const titleT = (cmd === 'pr' || cmd === 'issue') && TITLE_T_SUBS.has(sub);
  const parsed = parseArgs(argv.slice(head), [...VALUE_FLAGS.common, ...(own(VALUE_FLAGS, key) || [])]);
  // `-t/--template` is an OUTPUT template only for `api` or alongside `--json`/`--format` (project commands); elsewhere
  // (`release create -t`, `repo create --template`) it is a command argument and stays.
  const outputTemplate = cmd === 'api' || parsed.flags.some((f) => f.name === '--json' || f.name === '--format');
  const { items } = parseArgs(argv.slice(head), [...VALUE_FLAGS.common, ...(own(VALUE_FLAGS, key) || [])]);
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
export async function startGhBroker({ socketPath, scope, roots = [], defaultCwd = null, ghBin = 'gh', env = process.env, logger = console, audit = {}, timeoutMs = 300_000, signal = null, _spawn = spawn, _cwdContext = cwdContext }) {
  try { rmSync(socketPath, { force: true }); } catch { /* fresh */ }
  const children = new Set();
  const sockets = new Set();
  let closing = false;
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
      const argv = req.argv;
      const ctx = { env: { GH_REPO: envStr(reqEnv.GH_REPO), GH_HOST: envStr(reqEnv.GH_HOST) }, ...(await _cwdContext(req.cwd, roots)) };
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
      if (closing) return finish(1, 'gh (nano broker): the job has ended');
      if (sock.destroyed || callerGone) return finish(1, 'gh (nano broker): the caller disconnected');
      let child;
      try { child = _spawn(ghBin, decision.argv, { cwd: BROKER_EXEC_CWD, env: { ...runEnv, ...(decision.env || {}) }, stdio: ['pipe', 'pipe', 'pipe'] }); } catch (e) { return finish(127, `gh broker: cannot run gh (${e?.message})`); }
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
  const close = () => closeP ??= new Promise((res) => {
      closing = true;
      for (const so of sockets) { try { so.destroy(); } catch { /* gone */ } }
      for (const c of children) { try { c.kill('SIGKILL'); } catch { /* gone */ } }
      server.close(() => res());
      try { rmSync(socketPath, { force: true }); } catch { /* best effort */ }
      setTimeout(res, 1000).unref?.();
  });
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
