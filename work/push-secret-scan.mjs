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
import { runGit } from './git-exec.mjs';

export const PUSH_SCAN_MAX_BUFFER = 64 * 1024 * 1024;
const PATTERN_NAMES = ['private key', 'GitHub token', 'GitHub fine-grained token', 'AWS access key', 'Slack token', 'API key (sk-)', 'Google API key', 'npm token'];

export function pushSecretScanEnabled(env = process.env) {
  return !/^(off|0|false|no)$/i.test(String(env.NANO_PUSH_SECRET_SCAN ?? '').trim());
}

/** Credential-free, hook-free, lazy-fetch-free env for the local scan. */
export function pushScanEnv(baseEnv = process.env) {
  const env = { ...brokerPushEnv(baseEnv), GIT_NO_LAZY_FETCH: '1' };
  for (const k of ['GIT_TOKEN', 'GIT_ASKPASS', 'SSH_ASKPASS', 'GH_TOKEN', 'GITHUB_TOKEN']) delete env[k];
  return env;
}

/**
 * Pure: find secrets in `git log -p` output (only commit messages and ADDED lines count — a
 * removal of a leaked secret must remain pushable). Returns { commit, kind } or null.
 */
export function findSecretInLog(text, secretValues = []) {
  const values = normalizeSecretValues(secretValues);
  let commit = null;
  let inDiff = false;
  for (const line of String(text ?? '').split('\n')) {
    const m = /^\x1enano-commit ([0-9a-f]{7,64})$/.exec(line);
    if (m) { commit = m[1]; inDiff = false; continue; }
    if (line.startsWith('diff --git ')) { inDiff = true; continue; }
    // In a diff only ADDED lines count (not headers, context or removals).
    if (inDiff && (!line.startsWith('+') || line.startsWith('+++ '))) continue;
    if (values.some((v) => line.includes(v))) return { commit, kind: 'a secret value given to this job' };
    const i = SECRET_CONTENT_PATTERNS.findIndex((re) => re.test(line));
    if (i >= 0) return { commit, kind: PATTERN_NAMES[i] || 'a credential pattern' };
  }
  return null;
}

/**
 * Scan the commits a push from `workspaceDir` could publish. Returns null when clean (or when
 * disabled), else a refusal reason. Fails closed when the scan itself cannot complete.
 */
export function scanPushForSecrets({ workspaceDir, gitEnv = process.env, secretValues = [], _runGit = runGit, env = process.env } = {}) {
  if (!pushSecretScanEnabled(env) || !workspaceDir) return null;
  const env0 = pushScanEnv(gitEnv);
  // An unborn HEAD is not a revision; scan the branches alone then.
  const head = _runGit(['rev-parse', '--verify', '--quiet', 'HEAD'], { cwd: workspaceDir, env: env0, timeoutMs: 10_000 });
  const tips = head.status === 0 ? ['HEAD', '--branches'] : ['--branches'];
  const r = _runGit(['log', '-p', '--no-color', '--no-ext-diff', '--no-textconv', '--no-renames', '--format=%x1enano-commit %H%n%B', ...tips, '--not', '--remotes', '--'], { cwd: workspaceDir, env: env0, timeoutMs: 60_000, maxBuffer: PUSH_SCAN_MAX_BUFFER });
  if (r.status !== 0) {
    // An unborn HEAD (no commit at all) has nothing to publish.
    if (/does not have any commits|bad default revision|unknown revision/i.test(String(r.stderr || ''))) return null;
    return `the pre-push secret scan could not complete (git log exited ${r.status ?? 'null'}${r.timedOut ? ', timed out' : ''}); refusing to publish unscanned commits`;
  }
  const hit = findSecretInLog(r.stdout, secretValues);
  if (!hit) return null;
  return `pre-push secret scan: commit ${hit.commit ? hit.commit.slice(0, 12) : '(unknown)'} adds ${hit.kind}; remove it from the branch history (e.g. amend or rebase) before pushing`;
}
