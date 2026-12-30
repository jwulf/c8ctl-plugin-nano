// Agent PR reconciliation, recovered PRs and attribution comments. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { coerceBool } from '../lib/hires.mjs';
import { redactToken, runGit } from './git-exec.mjs';

// Look up a PR for this branch (2a does NOT open it — the harness does, driven
// by the prompt). Uses gh with the resolved token so it works headless. Reports
// the PR's ACTUAL author login in `openedBy` (null when unknown/not found) —
// gh returns whatever PR is open for the head branch, which may not be ours.
export function reconcileAgentPr({ workspaceDir, token, branch, provider, timeoutMs = 30_000, repo = null }) {
  if (provider && provider !== 'github') return { openedBy: null, found: false, error: `PR reconcile unsupported for provider "${provider}"` };
  const env = ghAuthEnv(token, workspaceDir);
  try {
    const r = spawnSync('gh', ['pr', 'list', '--head', branch, '--state', 'all', '--json', 'number,url,state,isDraft,title,author', '--limit', '1', ...(repo ? ['--repo', repo] : [])],
      { cwd: workspaceDir, env, encoding: 'utf8', timeout: Math.max(1, Math.min(30_000, Number(timeoutMs) || 30_000)) });
    if (r.error) return { openedBy: null, found: false, error: `gh not runnable: ${redactToken(r.error.message, token).trim().slice(0, 200)}` };
    if (r.status !== 0) return { openedBy: null, found: false, error: redactToken(r.stderr, token).trim().slice(0, 200) || `gh pr list failed (exit ${r.status ?? 'null'}${r.signal ? `, signal ${r.signal}` : ''})` };
    const arr = JSON.parse((r.stdout || '[]').trim() || '[]');
    if (!Array.isArray(arr) || arr.length === 0) return { openedBy: null, found: false };
    const pr = arr[0];
    return { openedBy: pr.author?.login || null, found: true, number: pr.number, url: pr.url, state: pr.state, isDraft: !!pr.isDraft, title: pr.title };
  } catch (err) {
    return { openedBy: null, found: false, error: err.message };
  }
}

// #477: `[{ subject, body }]` for the given commit SHAs (oldest first), best-effort.
// Bounded by `deadline` (finalization's netDeadline; 0 = none): stops reading once it passes.
export function commitMessagesOf(workspaceDir, gitEnv, shas, { deadline = 0 } = {}) {
  const outList = [];
  for (const sha of shas.slice(0, 50)) {
    const left = deadline ? deadline - Date.now() : 10_000;
    if (left <= 0) break;
    const r = runGit(['log', '-1', '--format=%s%x00%b', sha], { cwd: workspaceDir, env: gitEnv, timeoutMs: Math.min(10_000, left) });
    if (r.status !== 0) continue;
    const [subject, body = ''] = (r.stdout || '').split('\0');
    outList.push({ subject: subject.trim(), body: body.trim() });
  }
  return outList;
}

// #481: the commits that are THIS branch's own work, oldest first: reachable from
// `tip` (the pushed work-branch tip; default HEAD) but not from the base (`merge-base..HEAD`, i.e. `HEAD --not origin/<base>`)
// nor the clone's start commit, and never merge commits. A branch that merged the
// base brings upstream commits into `startSha..HEAD`; their subjects/bodies must
// never become the recovered PR's title or body. Falls back to `fallback` (minus
// merge commits, when they can be identified) when the scan fails.
export function ownBranchCommitsOf(workspaceDir, gitEnv, { base = '', baseSha = '', startSha = '', tip = '', workBranch = '', fallback = [], deadline = 0 } = {}) {
  // The budget is recomputed before EVERY synchronous git call (they block heartbeats), so
  // their cumulative duration never exceeds finalization's shared deadline.
  const budget = () => (deadline ? Math.min(10_000, deadline - Date.now()) : 10_000);
  if (budget() <= 0) return fallback.slice();
  const excludes = [];
  const validBaseSha = Boolean(baseSha && /^[0-9a-f]{40,64}$/i.test(String(baseSha)));
  if (base) {
    // The local base branch is agent-movable (e.g. fast-forwarded to the feature tip), so it is
    // only a last resort: used when there is neither origin/<base> nor a valid fetched baseSha.
    const refs = validBaseSha ? [`refs/remotes/origin/${base}`] : [`refs/remotes/origin/${base}`, `refs/heads/${base}`];
    for (const ref of refs) {
      const t = budget();
      if (t <= 0) return fallback.slice();
      const v = runGit(['rev-parse', '--verify', '--quiet', `${ref}^{commit}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: t });
      if (v.status === 0 && (v.stdout || '').trim()) { excludes.push((v.stdout || '').trim()); break; }
    }
  }
  // The base commit finalization fetched (a single-branch clone has no base ref; the
  // fetch lands only in FETCH_HEAD), so upstream merged via FETCH_HEAD is excluded too.
  if (validBaseSha) excludes.push(String(baseSha));
  // #698: no base resolved (e.g. a tag checkout without branch.base/repository.baseRef). Fall back
  // to the remote default branch (origin/HEAD) when the clone has it, AND always walk only the
  // first-parent chain: origin/HEAD may be stale (clone-time tip) while a newer upstream was merged
  // via FETCH_HEAD, so the merge's second parent must be skipped either way.
  let firstParent = false;
  if (!excludes.length) {
    firstParent = true;
    const t0 = budget();
    if (t0 <= 0) return fallback.slice();
    const v = runGit(['rev-parse', '--verify', '--quiet', 'refs/remotes/origin/HEAD^{commit}'], { cwd: workspaceDir, env: gitEnv, timeoutMs: t0 });
    if (v.status === 0 && (v.stdout || '').trim()) excludes.push((v.stdout || '').trim());
  }
  if (startSha) excludes.push(startSha);
  if (!excludes.length) return fallback.slice();
  const t = budget();
  if (t <= 0) return fallback.slice();
  // Walk the pushed work-branch tip when known: the harness may leave HEAD on the base.
  const r = runGit(['rev-list', '--no-merges', ...(firstParent ? ['--first-parent'] : []), '--reverse', tip || 'HEAD', '--not', ...excludes], { cwd: workspaceDir, env: gitEnv, timeoutMs: t });
  if (r.status !== 0) return fallback.slice();
  const own = (r.stdout || '').trim().split('\n').filter(Boolean);
  // An empty scan is trusted (e.g. a run that only merged the base, or fast-forwarded to an
  // advanced base, adds no own work) UNLESS the base IS the work branch (explicit identity, never
  // ancestry: a genuine base that contains the tip must keep the empty result) — then the scan
  // proves nothing, so use the fallback minus merge commits so a recovered PR still opens.
  if (!own.length && fallback.length && base && workBranch && base === workBranch) {
    const t2 = budget();
    if (t2 <= 0) return fallback.slice();
    const m = runGit(['rev-list', '--no-walk=unsorted', '--no-merges', ...fallback], { cwd: workspaceDir, env: gitEnv, timeoutMs: t2 });
    if (m.status !== 0) return fallback.slice();
    const keep = new Set((m.stdout || '').trim().split('\n').filter(Boolean));
    return fallback.filter((sha) => keep.has(sha));
  }
  return own;
}

// #477: open the recovered-delivery PR with the agent's own title/body (body on stdin,
// never argv-interpolated into a shell). Ready unless `draft`.
export function openRecoveredPr({ workspaceDir, token, branch, base, title, body, draft = false, timeoutMs = 30_000, repo = null }) {
  // Pinned to the validated job repo: an inherited GH_REPO must never redirect it.
  const args = ['pr', 'create', '--head', branch, '--title', title, '--body-file', '-', ...(repo ? ['--repo', repo] : [])];
  if (base) args.push('--base', base);
  if (draft) args.push('--draft');
  try {
    const r = spawnSync('gh', args, { cwd: workspaceDir, env: ghAuthEnv(token, workspaceDir), input: body, encoding: 'utf8', timeout: Math.max(1, Math.min(30_000, timeoutMs)) });
    if (r.error) return { ok: false, error: redactToken(r.error.message, token) };
    if (r.status !== 0) return { ok: false, error: redactToken(r.stderr || '', token).trim().slice(0, 300) || `gh pr create failed (exit ${r.status})` };
    return { ok: true, url: (r.stdout || '').trim() };
  } catch (err) {
    return { ok: false, error: err.message };
  }
}

// Does `branch` head an OPEN PR? Used by the agent-work branch GC, which must never delete a
// PR's head branch (GitHub closes the PR). Tri-state: true / false, or null when unknown (non-
// GitHub provider, gh missing/failing, unparsable output) — the GC treats null as "keep".
// Async (not spawnSync) so a slow gh never blocks the event loop; aborts with the GC signal.
export function ghHasOpenPr({ cwd, token, branch, provider = 'github', signal = null, timeoutMs = 30_000, spawnImpl = spawn }) {
  if (provider !== 'github') return Promise.resolve(null);
  return new Promise((resolve) => {
    let stdout = '';
    let done = false;
    // Declared BEFORE the spawn so a synchronous spawn throw (invalid cwd/options) reaching
    // finish() never reads `timer` in its TDZ (a ReferenceError instead of the tri-state null).
    let timer = null;
    const finish = (v) => { if (!done) { done = true; if (timer) clearTimeout(timer); resolve(v); } };
    let child;
    try {
      child = spawnImpl('gh', ['pr', 'list', '--head', branch, '--state', 'open', '--json', 'number', '--limit', '1'],
        { cwd, env: ghAuthEnv(token, cwd), stdio: ['ignore', 'pipe', 'ignore'], signal: signal || undefined });
    } catch { finish(null); return; }
    timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } finish(null); }, timeoutMs);
    timer.unref?.();
    child.stdout?.on('data', (d) => { stdout += d; });
    child.on('error', () => finish(null));
    child.on('close', (code) => {
      if (code !== 0) return finish(null);
      try {
        const arr = JSON.parse(stdout.trim() || 'null');
        finish(Array.isArray(arr) ? arr.length > 0 : null);
      } catch { finish(null); }
    });
  });
}

// Build the gh environment for PR-side calls: inject the resolved job token, or
// (anonymous path) scrub every ambient gh credential so we can only use what we
// were explicitly handed. Scrubbing the token env vars alone is not enough — gh
// will still authenticate from its on-disk config (hosts.yml / OS keychain), so
// in the anonymous path we also point gh at a private, empty GH_CONFIG_DIR
// (created inside the harness-reaped workspace) and disable interactive prompts,
// guaranteeing a token-less job cannot act as the operator via stored creds.
export function ghAuthEnv(token, workspaceDir) {
  const env = { ...process.env };
  // These apply on every path: workers are non-interactive, so gh must fail
  // fast rather than block on an auth/update prompt — even a provided token can
  // be invalid/expired, in which case gh would otherwise try to prompt.
  env.GH_PROMPT_DISABLED = '1';
  env.GH_NO_UPDATE_NOTIFIER = '1';
  // Job repositories are github.com only: never let an ambient GH_HOST/GH_REPO
  // redirect lookups, PR creation or attribution to another host/repo (#477).
  env.GH_HOST = 'github.com';
  delete env.GH_REPO;
  if (token) {
    env.GH_TOKEN = token;
    return env;
  }
  for (const k of ['GH_TOKEN', 'GITHUB_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN']) delete env[k];
  // Fail closed: always point gh at an isolated (empty) config dir so it can
  // never fall back to the operator's on-disk config/keychain. Set GH_CONFIG_DIR
  // unconditionally — even if mkdirSync fails, gh reading a missing/empty dir
  // errors out rather than silently authenticating as the operator, preserving
  // the "token-less job cannot act as the operator" guarantee.
  const dir = join(workspaceDir || tmpdir(), '.nano-gh-anon');
  env.GH_CONFIG_DIR = dir;
  try {
    mkdirSync(dir, { recursive: true });
  } catch {
    // Directory couldn't be created; GH_CONFIG_DIR still points at it so gh
    // fails closed rather than using ambient operator credentials.
  }
  return env;
}

// The agent whose authorship we record on the PR. Because commits are now
// authored under the operator's own identity (so they satisfy CLA/DCO), this
// comment preserves the provenance that the change was machine-generated.
export const AGENT_ATTRIBUTION_NAME = process.env.NANO_AGENT_NAME || 'nano-agent';
export const ATTRIBUTION_MARKER = '<!-- nano-agent-attribution -->';

// Post a one-time attribution comment on the agent-opened PR, recording that the
// change was produced by the autonomous agent even though the commits carry the
// operator's identity. Idempotent via a hidden marker so convergence's repeated
// rounds don't spam the thread. Gated off with NANO_AGENT_ATTRIBUTION=0. Best
// effort: never throws; returns a small status object.
export function postAgentAttribution({ workspaceDir, token, number, repo = null, agentName = AGENT_ATTRIBUTION_NAME, deadline = 0 }) {
  if (!coerceBool(process.env.NANO_AGENT_ATTRIBUTION, true)) return { posted: false, reason: 'disabled' };
  if (!number) return { posted: false, reason: 'no-pr' };
  // Bounded by the caller's lease deadline (0 = none): each gh call gets at most
  // what remains (capped at 30s), and the step is skipped once under 1s is left.
  const stepTimeout = () => (deadline ? Math.min(30_000, deadline - Date.now()) : 30_000);
  if (stepTimeout() < 1000) return { posted: false, reason: 'deadline' };
  const env = ghAuthEnv(token, workspaceDir);
  const repoArgs = repo ? ['-R', repo] : [];
  try {
    // Ask jq for a single boolean ("marker present?") rather than streaming every
    // comment body back through stdout. On PRs with many/large comments the full
    // dump can be slow and can exceed spawnSync's output buffer (maxBuffer),
    // surfacing as existing.error and wedging attribution forever; a lone
    // true/false keeps output tiny while preserving idempotency.
    const markerFilter = `any((.comments // [])[].body; contains(${JSON.stringify(ATTRIBUTION_MARKER)}))`;
    const existing = spawnSync('gh', ['pr', 'view', String(number), ...repoArgs, '--json', 'comments', '--jq', markerFilter],
      { cwd: workspaceDir, env, encoding: 'utf8', timeout: stepTimeout() });
    // Idempotency hinges on reliably reading the existing comments: if we cannot
    // verify whether the marker is already present (transient gh failure — rate
    // limit, auth glitch, timeout), do NOT post. Posting blind would let repeated
    // convergence rounds spam duplicate attribution comments. Bail out instead.
    if (existing.error) {
      return { posted: false, error: `gh not runnable: ${redactToken(existing.error.message, token).trim().slice(0, 200)}` };
    }
    if (existing.status !== 0) {
      return { posted: false, error: redactToken(existing.stderr || existing.stdout, token).trim().slice(0, 200) || `gh pr view failed (exit ${existing.status ?? 'null'}${existing.signal ? `, signal ${existing.signal}` : ''})` };
    }
    if ((existing.stdout || '').trim() === 'true') {
      return { posted: false, reason: 'exists' };
    }
    const body = `${ATTRIBUTION_MARKER}\n`
      + `🤖 The changes in this PR were produced by **${agentName}**, an autonomous agent. `
      + `Commits are authored under the operator's own git identity when one is resolvable (the human running the fleet), so they can satisfy CLA/DCO requirements; `
      + `this note records that the work was generated by the agent.`;
    if (stepTimeout() < 1000) return { posted: false, reason: 'deadline' };
    const r = spawnSync('gh', ['pr', 'comment', String(number), ...repoArgs, '--body', body],
      { cwd: workspaceDir, env, encoding: 'utf8', timeout: stepTimeout() });
    if (r.error) {
      return { posted: false, error: `gh not runnable: ${redactToken(r.error.message, token).trim().slice(0, 200)}` };
    }
    if (r.status !== 0) {
      return { posted: false, error: redactToken(r.stderr || r.stdout, token).trim().slice(0, 200) || `gh pr comment failed (exit ${r.status ?? 'null'}${r.signal ? `, signal ${r.signal}` : ''})` };
    }
    return { posted: true };
  } catch (err) {
    return { posted: false, error: err.message };
  }
}

// Decide whether a finished job's throwaway run dir must be PRESERVED for
// recovery even under the default `--keep-runs=false`. A FAILED push strands the
// new commits in this clone's object database, so `strandedCommits` is only a
// usable recovery handle while those objects still exist. Pure + exported so the
// recovery guarantee is unit-tested without spinning a full worker job (issue
// #231): the cleanup boundary calls this instead of inlining the predicate.
export function shouldPreserveRunDir(gitResult) {
  return !!gitResult?.pushFailed || (gitResult?.leftoverStashes?.length ?? 0) > 0 // #787: a stash not in the pushed commits
    || ((gitResult?.supersededCommits?.length ?? 0) > 0 && !gitResult.supersededBundle); // #805: replaced commits with no bundle
}
