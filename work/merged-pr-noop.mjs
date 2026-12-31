// Issue #835: a merged PR's head branch is deleted, so a job leased between the merge and
// nano-workforce's next poll cannot clone it. When the PR is confirmed merged there is nothing left
// to do, so the worker completes the job as a no-op instead of failing it into an incident.
// Anything less than a confirmed merge keeps the provisioning failure.

import { spawn } from 'node:child_process';
import { redactToken } from './git-exec.mjs';
import { ghAuthEnv } from './agent-pr.mjs';
import { trackProcessGroup } from './liveness.mjs';
import { jobTaskSegment } from './stop-gate.mjs';
import { githubRepoOfUrl } from '../recovered-pr.mjs';

// The jobs whose loops can route the no-op (nano-workforce merge-loop and convergence-loop).
const MERGED_NOOP_JOB_TYPES = ['fix-ci', 'rebase', 'pr-review'];
// The answer is one small JSON object; more output than this is a broken gh.
const MAX_GH_OUTPUT_BYTES = 1024 * 1024;

/** The branch `git clone --branch` reported as missing on the remote, else null. Needs LC_ALL=C output. */
export function missingRemoteBranch(clone, branch) {
  if (!branch || !clone || clone.timedOut || clone.status === 0) return null;
  return String(clone.stderr || '').split(/\r?\n/).includes(`fatal: Remote branch ${branch} not found in upstream origin`) ? branch : null;
}

/** The github.com PR a job names (`prUrl`, else `repo` + `prNumber`), or null when absent, malformed or contradictory. */
export function jobPullRequest(variables) {
  const { prUrl, repo, prNumber } = variables ?? {};
  const url = /^https:\/\/github\.com\/([\w.-]+\/[\w.-]+)\/pull\/([1-9]\d*)\/?$/.exec(String(prUrl ?? '').trim());
  const givenRepo = String(repo ?? '');
  const givenNumber = String(prNumber ?? '');
  if (!url) {
    const named = !prUrl && /^[\w.-]+\/[\w.-]+$/.test(givenRepo) && /^[1-9]\d*$/.test(givenNumber);
    return named ? { repo: givenRepo, number: Number(givenNumber) } : null;
  }
  // Each field the job gives must agree with the URL, also when the other one is absent.
  if (givenRepo && givenRepo.toLowerCase() !== url[1].toLowerCase()) return null;
  if (givenNumber && givenNumber !== url[2]) return null;
  return { repo: url[1], number: Number(url[2]) };
}

/**
 * Read a PR's state, head branch and head repository (null when unknown) with `gh`. Resolves those or `{ error }`; never
 * throws. Async, so the job's lock heartbeat keeps running.
 * @param {{ repo: string, number: number }} pr
 * @param {{ token?: string | null, signal?: AbortSignal | null, timeoutMs?: number, spawnImpl?: any }} [opts]
 * @returns {Promise<{ state?: string, headRefName?: string, headRepo?: string | null, error?: string }>}
 */
export function readPrState({ repo, number }, { token, signal = null, timeoutMs = 30_000, spawnImpl = spawn } = {}) {
  if (!token) return Promise.resolve({ error: 'no GitHub token' });
  return new Promise((resolve) => {
    let stdout = '';
    let stderr = '';
    let outputBytes = 0;
    let done = false;
    /** @type {any} */
    let timer = null;
    let onAbort = () => {};
    const finish = (v) => { done = true; clearTimeout(timer); signal?.removeEventListener('abort', onAbort); resolve(v); };
    const fail = (why) => finish({ error: redactToken(String(why), token).trim().slice(0, 200) });
    if (signal?.aborted) { fail('gh pr view aborted'); return; }
    let child;
    try {
      child = spawnImpl('gh', ['pr', 'view', String(number), '--repo', repo, '--json', 'state,headRefName,headRepository,headRepositoryOwner'],
        { env: ghAuthEnv(token, null), stdio: ['ignore', 'pipe', 'pipe'], detached: process.platform !== 'win32' });
    } catch (err) { fail(err.message); return; }
    trackProcessGroup(child); // a worker that exits without aborting this read still kills the group
    // The child leads its own process group (POSIX), so this also kills a real gh that a PATH wrapper started
    // without exec. SIGKILL: the read has no state to save, and nothing re-kills a gh that ignores SIGTERM.
    const stop = (why) => {
      try {
        if (process.platform !== 'win32' && child.pid) process.kill(-child.pid, 'SIGKILL');
        else child.kill('SIGKILL');
      } catch { /* gone */ }
      fail(why);
    };
    onAbort = () => stop('gh pr view aborted');
    signal?.addEventListener('abort', onAbort, { once: true });
    timer = setTimeout(() => stop(`gh pr view timed out after ${timeoutMs}ms`), timeoutMs);
    const collect = (/** @type {(d: any) => void} */ add) => (/** @type {any} */ d) => {
      if (done) return;
      outputBytes += d.length;
      if (outputBytes > MAX_GH_OUTPUT_BYTES) stop(`gh pr view wrote more than ${MAX_GH_OUTPUT_BYTES} bytes`);
      else add(d);
    };
    child.stdout.on('data', collect((d) => { stdout += d; }));
    child.stderr.on('data', collect((d) => { stderr += d; }));
    child.on('error', (err) => fail(`gh not runnable: ${err.message}`));
    child.on('close', (code) => {
      if (code !== 0) { fail(stderr || `gh pr view failed (exit ${code})`); return; }
      try {
        const { state, headRefName, headRepository, headRepositoryOwner } = JSON.parse(stdout);
        const headRepo = headRepositoryOwner?.login && headRepository?.name ? `${headRepositoryOwner.login}/${headRepository.name}` : null;
        finish({ state, headRefName, headRepo });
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
 * variables, or null to fail the job as usual. The PR's head must be the cloned repository (the fork, for a
 * fork PR) and branch: another fork's merged PR can have the same branch name.
 * @param {{ err: any, jobType: string, variables: any, repoUrl: string, provider?: string, token: () => (string | null),
 *   signal?: AbortSignal | null, logger?: any, label?: string, readState?: typeof readPrState }} opts
 */
export async function mergedPrNoop({ err, jobType, variables, repoUrl, provider = 'github', token, signal = null, logger, label = 'job', readState = readPrState }) {
  const branch = err?.missingRemoteBranch;
  if (!branch || provider !== 'github' || !MERGED_NOOP_JOB_TYPES.includes(jobTaskSegment(jobType))) return null;
  const pr = jobPullRequest(variables);
  const cloned = githubRepoOfUrl(repoUrl)?.toLowerCase();
  if (!pr || !cloned) return null;
  const { state, headRefName, headRepo, error } = await readState(pr, { token: token(), signal });
  if (state === 'MERGED' && headRefName === branch && headRepo?.toLowerCase() === cloned) return mergedPrNoopVariables(pr);
  logger?.info?.(`${label}: head branch ${branch} is gone, but https://github.com/${pr.repo}/pull/${pr.number} is not confirmed merged from it (${error || `state ${state}, head ${headRepo ?? 'unknown repository'}:${headRefName}`})`);
  return null;
}
