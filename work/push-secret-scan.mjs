// Issue #439: pre-push secret scan for the shared push path (`pushWithAuthRecovery`), used by
// the brokered agent `git push` and finalizeGit's safety-net push. Before the credentialed push
// runs on the host, the commits it could publish — every commit reachable from a local branch or
// HEAD that no remote-tracking ref already carries — are scanned (added diff lines + commit
// messages) for the job's secret values (resolved secretRefs, the repo token, …) and for the
// well-known credential shapes in SECRET_CONTENT_PATTERNS. A hit refuses the push with a reason
// naming the commit and the kind of match — never the value. The scan is local, credential-free
// and never lazy-fetches (GIT_NO_LAZY_FETCH). `NANO_PUSH_SECRET_SCAN=off` disables it.

import { SECRET_CONTENT_PATTERNS, normalizeSecretValues } from '../agent-checkpoint.mjs';
import { brokerPushEnv } from '../gh-broker.mjs';
import { randomBytes } from 'node:crypto';
import { runGit } from './git-exec.mjs';

export const PUSH_SCAN_MAX_BUFFER = 64 * 1024 * 1024;
const PATTERN_NAMES = ['private key', 'GitHub token', 'GitHub fine-grained token', 'AWS access key', 'Slack token', 'API key (sk-)', 'Google API key', 'npm token'];

export function pushSecretScanEnabled(env = process.env) {
  return !/^(off|0|false|no)$/i.test(String(env.NANO_PUSH_SECRET_SCAN ?? '').trim());
}

// Git must inspect exactly the objects a push transfers: replacement objects and grafts are
// ignored (as the protected-ref guard does), signature verification never runs a repository
// `gpg.program` on the host, and the scan never lazy-fetches.
const SCAN_CONFIG = [['log.showSignature', 'false'], ['core.useReplaceRefs', 'false'], ['core.quotePath', 'false']];

/** Credential-free, hook-free, lazy-fetch-free env for the local scan. */
export function pushScanEnv(baseEnv = process.env) {
  const env = { ...brokerPushEnv(baseEnv, SCAN_CONFIG), GIT_NO_LAZY_FETCH: '1', GIT_NO_REPLACE_OBJECTS: '1', GIT_GRAFT_FILE: '/dev/null' };
  for (const k of ['GIT_TOKEN', 'GIT_ASKPASS', 'SSH_ASKPASS', 'GH_TOKEN', 'GITHUB_TOKEN']) delete env[k];
  return env;
}

/**
 * Pure: find secrets in the scan's `git log -p` output (only commit messages and ADDED lines
 * count — a removal of a leaked secret must remain pushable). Commit messages and patches are
 * framed by `nonce` markers the commit content cannot predict, and patch lines are classified by
 * hunk state, so neither a `diff --git` line in a message nor an added `++ …` line is misread.
 * Returns { commit, kind } or null.
 */
export function findSecretInLog(text, secretValues = [], nonce = '') {
  const values = normalizeSecretValues(secretValues);
  const commitRe = new RegExp(`^\\x1enano-commit${nonce ? `-${nonce}` : ''} ([0-9a-f]{7,64})$`);
  const patchMark = `\x1enano-patch${nonce ? `-${nonce}` : ''}`;
  let commit = null;
  let state = 'message'; // message | header | hunk
  for (const line of String(text ?? '').split('\n')) {
    const m = commitRe.exec(line);
    if (m) { commit = m[1]; state = 'message'; continue; }
    if (state === 'message') {
      if (line === patchMark) { state = 'header'; continue; }
      if (!nonce && line.startsWith('diff --git ')) { state = 'header'; continue; } // legacy unframed input
    } else if (line.startsWith('@@')) { state = 'hunk'; continue; } else if (state === 'hunk') {
      if (line.startsWith(' ') || line.startsWith('-') || line.startsWith('\\') || line === '') continue;
      if (!line.startsWith('+')) { state = 'header'; continue; }
    } else continue; // file headers (diff --git, ---/+++, index, mode)
    if (values.some((v) => line.includes(v))) return { commit, kind: 'a secret value given to this job' };
    const i = SECRET_CONTENT_PATTERNS.findIndex((re) => re.test(line));
    if (i >= 0) return { commit, kind: PATTERN_NAMES[i] || 'a credential pattern' };
  }
  return null;
}

// Options of `git push` that take a separate value (so the value is not a remote/refspec).
const PUSH_VALUE_OPTS = new Set(['-o', '--push-option', '--repo', '--receive-pack', '--exec']);

/** Pure: the explicit refspec sources of push argv (`[+]src[:dst]`, after the remote). */
export function pushSources(pushArgs = []) {
  const out = [];
  let positional = 0; let endOpts = false;
  for (let i = 0; i < pushArgs.length; i++) {
    const a = String(pushArgs[i]);
    if (!endOpts && a === '--') { endOpts = true; continue; }
    // --delete pushes no objects: its positionals are remote ref names, not sources.
    if (!endOpts && (a === '--delete' || a === '-d')) return [];
    if (!endOpts && a.startsWith('-')) { if (PUSH_VALUE_OPTS.has(a)) i++; continue; }
    if (positional++ === 0) continue; // the remote
    const src = a.replace(/^\+/, '').split(':')[0];
    // A pattern (`refs/heads/*`) expands to local refs, which the scan already covers via --all.
    if (src && !src.includes('*')) out.push(src);
  }
  return out;
}

/**
 * Generator form of the scan: yields runGit-shaped `{ args, opts }` steps (so the broker drives
 * it asynchronously and finalizeGit synchronously, like pushWithAuthRecovery) and returns null
 * when clean (or disabled), else a refusal reason. Fails closed when the scan cannot complete.
 *
 * Scanned: every local ref except remote-tracking ones, HEAD, and every explicit refspec source.
 * Excluded as already published: `trustedTips` (host-recorded at provisioning, outside the
 * agent-writable ref namespace). Remote-tracking refs are agent-writable, so they are only
 * trusted when the caller has no host-recorded tip.
 */
export function* scanPushForSecretsSteps({ workspaceDir, gitEnv = process.env, secretValues = [], env = process.env, pushArgs = [], trustedTips = null, timeoutMs = null } = {}) {
  if (!pushSecretScanEnabled(env) || !workspaceDir) return null;
  const env0 = pushScanEnv(gitEnv);
  const budget = (cap) => Math.max(1, Math.min(cap, typeof timeoutMs === 'function' ? timeoutMs() : (timeoutMs || cap)));
  const step = (args, cap, extra = {}) => ({ args: ['-c', 'log.showSignature=false', '--no-replace-objects', ...args], opts: { cwd: workspaceDir, env: env0, timeoutMs: budget(cap), scan: true, ...extra } });
  // An unborn HEAD is not a revision; scan the refs alone then.
  const head = yield step(['rev-parse', '--verify', '--quiet', 'HEAD'], 10_000);
  const tips = [...(head.status === 0 ? ['HEAD'] : []), '--exclude=refs/remotes/*', '--all'];
  for (const src of pushSources(pushArgs)) {
    const r = yield step(['rev-parse', '--verify', '--quiet', '--end-of-options', `${src}^{commit}`], 10_000);
    const sha = String(r.stdout || '').trim();
    if (r.status !== 0 || !/^[0-9a-f]{40,64}$/.test(sha)) {
      // A source naming no object at all publishes nothing (git push itself rejects it);
      // one naming a non-commit object (tree/blob/odd ref) cannot be inspected: refuse.
      const any = yield step(['rev-parse', '--verify', '--quiet', '--end-of-options', src], 10_000);
      if (any.status !== 0 && !String(any.stdout || '').trim()) continue;
      return `the pre-push secret scan could not resolve push source '${src.slice(0, 80)}' to a commit; refusing to publish uninspected objects`;
    }
    tips.push(sha);
  }
  const trusted = [];
  for (const t of (trustedTips || []).filter(Boolean)) {
    const r = yield step(['rev-parse', '--verify', '--quiet', '--end-of-options', `${t}^{commit}`], 10_000);
    if (r.status === 0) trusted.push(String(r.stdout).trim());
  }
  const exclude = trustedTips ? trusted : ['--remotes'];
  const nonce = randomBytes(12).toString('hex');
  const r = yield step(['log', '-p', '-m', '--text', '--no-show-signature', '--no-color', '--no-ext-diff', '--no-textconv', '--no-renames', `--format=%x1enano-commit-${nonce} %H%n%B%n%x1enano-patch-${nonce}`, ...tips, ...(exclude.length ? ['--not', ...exclude] : []), '--'], 60_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
  if (r.status !== 0) {
    // An unborn HEAD (no commit at all) has nothing to publish.
    if (/does not have any commits|bad default revision|unknown revision/i.test(String(r.stderr || ''))) return null;
    return `the pre-push secret scan could not complete (git log exited ${r.status ?? 'null'}${r.timedOut ? ', timed out' : ''}); refusing to publish unscanned commits`;
  }
  const hit = findSecretInLog(r.stdout, secretValues, nonce);
  if (!hit) return null;
  return `pre-push secret scan: commit ${hit.commit ? hit.commit.slice(0, 12) : '(unknown)'} adds ${hit.kind}; remove it from the branch history (e.g. amend or rebase) before pushing`;
}

/** Synchronous driver of scanPushForSecretsSteps (finalization, tests). */
export function scanPushForSecrets({ _runGit = runGit, ...opts } = {}) {
  const gen = scanPushForSecretsSteps(opts);
  let s = gen.next();
  while (!s.done) s = gen.next(_runGit(s.value.args, s.value.opts));
  return s.value;
}
