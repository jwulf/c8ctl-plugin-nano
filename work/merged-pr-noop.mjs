// Issue #835: a merged PR's head branch is deleted, so a job leased between the merge and
// nano-workforce's next poll cannot clone it. When the PR is confirmed merged there is nothing left
// to do, so the worker completes the job as a no-op instead of failing it into an incident.
// Anything less than a confirmed merge keeps the provisioning failure.

import { spawn } from 'node:child_process';
import { redactToken } from './git-exec.mjs';
import { ghAuthEnv } from './agent-pr.mjs';
import { jobTaskSegment } from './stop-gate.mjs';

// The jobs whose loops can route the no-op (nano-workforce merge-loop and convergence-loop).
const MERGED_NOOP_JOB_TYPES = ['fix-ci', 'rebase', 'pr-review'];

/** The branch `git clone --branch` reported as missing on the remote, else null. Needs LC_ALL=C output. */
export function missingRemoteBranch(clone, branch) {
  if (!branch || !clone || clone.timedOut || clone.status === 0) return null;
  return String(clone.stderr || '').split(/\r?\n/).includes(`fatal: Remote branch ${branch} not found in upstream origin`) ? branch : null;
}

/** The github.com PR a job names (`prUrl`, else `repo` + `prNumber`), or null when absent, malformed or contradictory. */
export function jobPullRequest(variables) {
  const { prUrl, repo, prNumber } = variables ?? {};
  const url = /^https:\/\/github\.com\/([\w.-]+\/[\w.-]+)\/pull\/([1-9]\d*)\/?$/.exec(String(prUrl ?? '').trim());
  const named = /^[\w.-]+\/[\w.-]+$/.test(String(repo ?? '')) && /^[1-9]\d*$/.test(String(prNumber ?? ''))
    ? { repo: String(repo), number: Number(prNumber) } : null;
  if (!url) return prUrl ? null : named;
  const pr = { repo: url[1], number: Number(url[2]) };
  if (named && (named.number !== pr.number || named.repo.toLowerCase() !== pr.repo.toLowerCase())) return null;
  return pr;
}

/**
 * Read a PR's state and head branch with `gh`. Resolves `{ state, headRefName }` or `{ error }`; never
 * throws. Async, so the job's lock heartbeat keeps running.
 * @param {{ repo: string, number: number }} pr
 * @param {{ token?: string | null, signal?: AbortSignal | null, timeoutMs?: number, spawnImpl?: any }} [opts]
 * @returns {Promise<{ state?: string, headRefName?: string, error?: string }>}
 */
export function readPrState({ repo, number }, { token, signal = null, timeoutMs = 30_000, spawnImpl = spawn } = {}) {
  if (!token) return Promise.resolve({ error: 'no GitHub token' });
  return new Promise((resolve) => {
    let stdout = '';
    let stderr = '';
    /** @type {any} */
    let timer = null;
    const finish = (v) => { clearTimeout(timer); resolve(v); };
    const fail = (why) => finish({ error: redactToken(String(why), token).trim().slice(0, 200) });
    let child;
    try {
      child = spawnImpl('gh', ['pr', 'view', String(number), '--repo', repo, '--json', 'state,headRefName'],
        { env: ghAuthEnv(token, null), stdio: ['ignore', 'pipe', 'pipe'], signal: signal || undefined });
    } catch (err) { fail(err.message); return; }
    timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } fail(`gh pr view timed out after ${timeoutMs}ms`); }, timeoutMs);
    child.stdout.on('data', (d) => { stdout += d; });
    child.stderr.on('data', (d) => { stderr += d; });
    child.on('error', (err) => fail(`gh not runnable: ${err.message}`));
    child.on('close', (code) => {
      if (code !== 0) { fail(stderr || `gh pr view failed (exit ${code})`); return; }
      try {
        const { state, headRefName } = JSON.parse(stdout);
        finish({ state, headRefName });
      } catch { fail('gh pr view returned unreadable output'); }
    });
  });
}

/**
 * The result variables that complete a job whose head branch is gone because its PR merged.
 * `prGone: 'merged'` is the value nano-workforce's liveness checks already publish. `status` is null on
 * purpose: every loop then re-reads the PR instead of recording an agent verdict, and an unknown token
 * would be rejected as an invalid review round. The other result fields are null so no gateway or
 * output mapping sees a missing value.
 */
export function mergedPrNoopVariables(pr) {
  return {
    status: null,
    prGone: 'merged',
    summary: `PR already merged: https://github.com/${pr.repo}/pull/${pr.number}`,
    question: null,
    dependsOn: null,
    pushed: false,
  };
}

/**
 * Decide whether a provisioning failure is a merged PR's deleted head branch. Returns the no-op result
 * variables, or null to fail the job as usual.
 * @param {{ err: any, jobType: string, variables: any, provider?: string, token: () => (string | null),
 *   signal?: AbortSignal | null, logger?: any, label?: string, readState?: typeof readPrState }} opts
 */
export async function mergedPrNoop({ err, jobType, variables, provider = 'github', token, signal = null, logger, label = 'job', readState = readPrState }) {
  const branch = err?.missingRemoteBranch;
  if (!branch || provider !== 'github' || !MERGED_NOOP_JOB_TYPES.includes(jobTaskSegment(jobType))) return null;
  const pr = jobPullRequest(variables);
  if (!pr) return null;
  const { state, headRefName, error } = await readState(pr, { token: token(), signal });
  if (state === 'MERGED' && headRefName === branch) return mergedPrNoopVariables(pr);
  logger?.info?.(`${label}: head branch ${branch} is gone, but https://github.com/${pr.repo}/pull/${pr.number} is not confirmed merged from it (${error || `state ${state}, head ${headRefName}`})`);
  return null;
}
