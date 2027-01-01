// Host git provisioning of a job's repository (issue #8). Moved from c8ctl-plugin.js.

import { closeSync, fstatSync, openSync, readSync, unlinkSync, writeFileSync } from 'node:fs';
import { devNull } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { isAuthenticatedRemote, sanitizeBranchSegment } from '../agent-checkpoint.mjs';
import { getLogger } from '../lib/paths.mjs';
import { githubRepoOfUrl } from '../recovered-pr.mjs';
import { coerceBool } from '../lib/hires.mjs';
import { EDITOR_NOOP_ENV } from './agent-result.mjs';
import { ProvisionError, askpassHost, authUrl, trackWorkBranch, credArgs, describeGitFailure, gitErrorDetail, redactToken, runGit, writeAskpass } from './git-exec.mjs';
import { describeGhAuthToken, ghAuthTokenInfo } from './gh-auth.mjs';
import { CONVENTIONAL_BASE_BRANCHES, isGitAuthFailure, resolveCommitterIdentity } from './git-identity.mjs';
import { recoverGhTokenAfterAuthFailure } from './gh-token.mjs';
import { missingRemoteBranch } from './merged-pr-noop.mjs';
import { hydratePartialClone, runHydrateSync, describeHydrate, HYDRATE_LIST_MAX_BUFFER, NO_HAVES_ARGS } from '../lib/partial-clone.mjs';

// The trace of a clone whose branch is missing is a few KB: git stops before it fetches anything.
const MAX_CLONE_TRACE_BYTES = 1024 * 1024;

/**
 * Run `git clone` and add `clonedUrl` to its result: `https://github.com/<owner>/<name>` of the repository this git
 * really contacted, after every config rewrite, read from its own trace of the transport it started. Never derived
 * afterwards: the config can change, and a second git can read it differently. Null for a clone that succeeded, any
 * other host or transport, or without a readable trace.
 * The trace holds raw URLs, and a rewrite can embed a credential in one. So git writes it to a file that has no name
 * (other jobs can read the run dir), each attempt has its own, and only the repository leaves this function. A pipe
 * would not do: spawnSync kills the clone when one overflows. It replaces an operator's GIT_TRACE2_EVENT.
 */
function runClone(runGitFn, args, { env, timeoutMs, runDir }) {
  // LC_ALL: missingRemoteBranch (#835) and isGitAuthFailure read git's English errors.
  const opts = { env: { ...env, LC_ALL: 'C' }, timeoutMs };
  const trace = openUnnamedFile(join(runDir, 'clone-trace'));
  if (trace === null) return { ...runGitFn(args, opts), clonedUrl: null };
  try {
    // GIT_TRACE2_EVENT=3: write to the inherited descriptor 3.
    const result = runGitFn(args, { ...opts, env: { ...opts.env, GIT_TRACE2_EVENT: '3' }, stdio: ['pipe', 'pipe', 'pipe', trace] });
    return { ...result, clonedUrl: result.status === 0 ? null : tracedGithubUrl(trace) };
  } finally {
    closeSync(trace);
  }
}

/** A descriptor of a new file that is already unlinked, or null. */
function openUnnamedFile(path) {
  let fd = null;
  try {
    fd = openSync(path, 'wx+', 0o600);
    unlinkSync(path);
    return fd;
  } catch {
    if (fd !== null) closeSync(fd);
    return null;
  }
}

function tracedGithubUrl(fd) {
  try {
    const { size } = fstatSync(fd);
    if (size > MAX_CLONE_TRACE_BYTES) return null;
    const buf = Buffer.alloc(size);
    const text = buf.toString('utf8', 0, readSync(fd, buf, 0, size, 0));
    const events = text.split('\n').filter(Boolean).map((line) => JSON.parse(line));
    // The first event is the clone's own; its children have longer session ids.
    const urls = events.filter((e) => e.event === 'child_start' && e.sid === events[0].sid && e.argv?.[1] === 'remote-https').map((e) => e.argv[3]);
    // The helper's name does not prove the scheme: `https::http://…` hands it a plain http URL.
    const repo = urls.length === 1 && /^https:\/\//i.test(urls[0]) ? githubRepoOfUrl(urls[0]) : null;
    return repo && `https://github.com/${repo}`;
  } catch { return null; /* unreadable: the URL stays unknown */ }
}

export function provisionRepo({ envelope, token, runDir, runId, timeoutMs = 120_000, logger = null, corr = '', abortSignal = null, credentialSource = null, _runGit = null }) {
  // Test-only seam mirroring finalizeGit: route every git call through `runGitFn` so a
  // deterministic test can observe the per-call timeouts drawn from the shared
  // provisioning budget below. Defaults to the module `runGit` (production unchanged).
  let runGitFn = _runGit || runGit;
  // #222: the git ops below are blocking spawnSync calls that cannot observe an
  // AbortSignal mid-call, so provisioning is made signal-aware by rechecking
  // BETWEEN operations: if a lock-loss race won, bail before the NEXT side effect
  // (the sha fetch/checkout, base fetch, or config writes) instead of pressing on.
  // The throw is a ProvisionError so the callsite's existing catch reaps the clone;
  // that catch rechecks the same signal and returns WITHOUT settling.
  const throwIfAborted = (stage) => {
    if (abortSignal && abortSignal.aborted === true) {
      throw new ProvisionError(`provisioning aborted during ${stage} — lease loss/force-stop won the race`);
    }
  };
  const repo = envelope.repository;
  if (!repo || !repo.url) throw new ProvisionError('repository.url is required to provision a workspace');
  // #229: correlation suffix so git provisioning lines can be joined to the job /
  // AgentInstance / relay channels (git logs carried no elementInstanceKey before).
  const cs = corr ? ` [${corr}]` : '';
  const workspaceDir = join(runDir, 'workspace');
  // #222: honor an ALREADY-aborted signal at the seam ENTRY, before the first repo
  // side effects (the askpass helper write and the clone). Without this, a signal
  // that flipped before provisionRepo was even called still wrote the askpass helper
  // and ran `git clone` before the first `throwIfAborted('post-clone')` fired — the
  // caller's gate has a race window, so the exported provisioning seam must refuse an
  // already-lost lease without starting any repository side effect.
  throwIfAborted('entry');
  const askpass = writeAskpass(runDir, token);
  // `let` (not const): the #293 clone auth-failure retry swaps in a FRESH token
  // (rewritten askpass + GIT_TOKEN) and re-runs the clone with an updated env.
  let gitEnv = {
    ...process.env,
    GIT_TERMINAL_PROMPT: '0',
    GIT_CONFIG_NOSYSTEM: '1',
    // #283: the headless editor no-ops (GIT_EDITOR/GIT_SEQUENCE_EDITOR/EDITOR/
    // VISUAL = `:`). Single source of truth is EDITOR_NOOP_ENV; runAgentJob
    // also applies it unconditionally at its boundary so repo-less host jobs and
    // container jobs get it too. Keeping a copy here means finalizeGit's own
    // rebase (which runs with this gitEnv) stays non-interactive, and an operator
    // can still override per-run via profile/setup env (those layer on top of the
    // git base in the harness env).
    ...EDITOR_NOOP_ENV,
  };
  // Drop any inherited askpass helpers so a no-token ("anonymous") clone can't
  // authenticate with host-provided credentials. We re-set GIT_ASKPASS below
  // only when we minted our own token-backed helper.
  delete gitEnv.GIT_ASKPASS;
  delete gitEnv.SSH_ASKPASS;
  delete gitEnv.NANO_ASKPASS_HOST;
  delete gitEnv.NANO_ASKPASS_ONLY;
  const tokenHost = askpassHost(repo.url);
  if (tokenHost) gitEnv.NANO_ASKPASS_HOST = tokenHost; // unset: the askpass answers nothing
  if (askpass) {
    gitEnv.GIT_ASKPASS = askpass;
    gitEnv.GIT_TOKEN = token;
  } else {
    // No token ⇒ honor the documented "anonymous" guarantee strictly: neutralize
    // the user's global git config too, so knobs like http.<url>.extraHeader
    // (added by `gh auth setup-git`) or url.<...>.insteadOf can't silently inject
    // operator credentials. Only done on the anonymous path — token-backed jobs
    // keep global config (e.g. http.proxy for reaching the remote).
    gitEnv.GIT_CONFIG_GLOBAL = devNull;
  }

  const branchName = repo.ref || envelope.branch?.base || '';
  // A raw commit is requested ONLY via the dedicated `repository.sha` field —
  // the sole unambiguous way to pin a commit. `ref` (→ `branchName`) is ALWAYS a
  // branch/tag name and is passed to `git clone --branch`; there is no hex
  // heuristic, so a legitimately hex-named branch like `deadbeef` is cloned as a
  // branch, not misread as a SHA. When a `sha` is given we clone `branchName`
  // (if any — the branch that should contain it) then fetch + detach onto it.
  const commitSha = repo.sha || '';
  // `sha` pins a raw commit and is passed to `git fetch origin <sha>` /
  // `git checkout --detach <sha>`. Validate it is a hex commit id (7–40 chars)
  // before use: this fails a misconfigured envelope fast and, because a hex id
  // can never start with `-`, forecloses a value being (mis)parsed as a git
  // option.
  if (commitSha && !/^[0-9a-f]{7,40}$/i.test(commitSha)) {
    throw new ProvisionError(`invalid repository.sha ${JSON.stringify(commitSha)} — expected a hex commit id (7–40 chars)`);
  }
  const isSha = !!commitSha;
  // Per-envelope timeout override (backstop for giant monorepos that approach the
  // default cap even when shallow); falls back to the caller-supplied timeout.
  const effectiveTimeoutMs = (repo.cloneTimeoutMs && repo.cloneTimeoutMs > 0) ? repo.cloneTimeoutMs : timeoutMs;
  // Cumulative provisioning lease budget (advisory: provisioning runs under a
  // supervisor heartbeat that CANNOT fire during the blocking spawnSync git calls
  // below). The clone PLUS the added network probes (ls-remote --symref default-branch
  // probe, the base-snapshot ls-remote, the base fetch) each formerly claimed their OWN
  // full `effectiveTimeoutMs`, so their SUM could exceed the recovery lease (default
  // 300s) and get the job REDELIVERED before the harness even started. Bound them all
  // against ONE shared deadline instead: the clone draws the full budget first (it is
  // the dominant cost and stays a retryable ProvisionError on timeout), and each
  // subsequent op takes only the REMAINING slice — so the cumulative provisioning
  // wall-time is capped by a single budget, not N×120s. A near-exhausted budget makes
  // the best-effort probes fail fast (clamped to 1ms) rather than blocking past the
  // lease; the base-snapshot/default-branch probes already degrade safely (fail-closed
  // / baseSnapshotUnknown) when they cannot complete.
  const provDeadline = Date.now() + effectiveTimeoutMs;
  const provTimeoutMs = () => Math.max(1, Math.min(effectiveTimeoutMs, provDeadline - Date.now()));
  // `--origin`: a user's clone.defaultRemoteName must not rename the remote; everything after the clone,
  // and missingRemoteBranch (#835), expects `origin`.
  const cloneArgs = [...credArgs(), 'clone', '--no-tags', '--origin', 'origin'];
  if (repo.depth && repo.depth > 0) cloneArgs.push('--depth', String(repo.depth));
  // `--single-branch` restricts the fetch to just `ref` — a plain `clone --branch`
  // still downloads every branch and all history. `--depth` implies this, but
  // honor it independently for a full-history single-branch clone.
  if (repo.singleBranch) cloneArgs.push('--single-branch');
  // Partial (blob-filtered) clone: full commit graph, lazy blobs — best fit for
  // reviewing a PR on a monorepo where a full checkout blows the timeout.
  if (repo.filter) cloneArgs.push(`--filter=${repo.filter}`);
  if (repo.submodules) cloneArgs.push('--recurse-submodules');
  if (branchName) cloneArgs.push('--branch', branchName);
  const remote = authUrl(repo.url, repo.provider || 'github', !!token);
  cloneArgs.push(remote, workspaceDir);

  const clone = runClone(runGitFn, cloneArgs, { env: gitEnv, timeoutMs: provTimeoutMs(), runDir });
  if (clone.status !== 0) {
    if (clone.timedOut) {
      // Preserve whatever git managed to print before SIGTERM (plus exit/signal
      // context) so a timeout is still diagnosable, not an opaque wall-clock hit.
      const detail = gitErrorDetail(clone, token);
      const detailNote = detail && detail !== 'unknown error' ? ` — last git output: ${detail}` : '';
      throw new ProvisionError(`git clone timed out after ${effectiveTimeoutMs}ms — the repo may be too large, or the network stalled; raise the timeout (repository.cloneTimeoutMs in the envelope, or the worker's --clone-timeout flag) or scope the clone with filter/singleBranch/depth${detailNote}`);
    }
    const detail = gitErrorDetail(clone, token);
    // #293: an AUTH failure here usually means the cached gh token went stale
    // (the operator re-logged in / rotated it after this worker primed). Force a
    // fresh re-read and retry the clone ONCE with it before reporting failure —
    // a rotated credential self-heals instead of shedding the job. Only when the
    // re-read yields a token DIFFERENT from the one that failed (a same-token
    // retry can't fix a genuine permission denial). The recovery is
    // NON-DESTRUCTIVE (see recoverGhTokenAfterAuthFailure): it never invalidates
    // the cache first, so a transiently-failing re-read can't erase a still-valid
    // — possibly newer — cached credential (Copilot review on #294). The retry
    // re-runs the whole clone with the new token threaded through the askpass
    // env, re-anchored to the remaining provisioning budget.
    // GATED on the credential's SOURCE (Copilot review on #293): this fallback
    // replaces the failed token with the operator's `gh auth token`, so it is
    // only legitimate when the failed token CAME from that same gh cache
    // ('gh-cache'). An explicit GITHUB_TOKEN ('env') or custom authRef
    // ('custom') is a deliberately configured identity — silently swapping it
    // for the operator's gh login would violate githubCloneToken's documented
    // precedence and could act as a different identity, so those sources fail
    // without the gh retry.
    // The `token` guard is deliberately ABSENT (Copilot review on #293): a
    // default gh-cache MISS (token null, source 'gh-cache') is eligible too, so
    // a worker that cached "logged out" recovers null → fresh token after the
    // operator runs `gh auth login` instead of failing the job anonymous. That
    // recovery must REBUILD the credential plumbing the anonymous path omitted
    // (the askpass helper, GIT_ASKPASS/GIT_TOKEN, and the username-embedded
    // remote) — a bare GIT_TOKEN swap leaves the clone unauthenticated.
    if (credentialSource === 'gh-cache' && isGitAuthFailure(detail)) {
      const fresh = recoverGhTokenAfterAuthFailure(token, { budgetMs: provTimeoutMs() });
      if (fresh) {
        logger?.info?.(`git clone auth failed${cs} — the cached gh token may be stale; re-read it (${describeGhAuthToken(ghAuthTokenInfo())}) and retrying the clone once`);
        throwIfAborted('clone-auth-retry');
        // Rebuild the credential env for the fresh token. On the null→fresh
        // recovery the original env was the ANONYMOUS one (no askpass helper,
        // GIT_CONFIG_GLOBAL neutralized), so re-mint the askpass helper and
        // restore global config; on a stale-token rotation this is a no-op
        // re-point of the same GIT_TOKEN.
        const retryEnv = { ...gitEnv, GIT_TOKEN: fresh };
        const retryAskpass = writeAskpass(runDir, fresh);
        if (retryAskpass) {
          retryEnv.GIT_ASKPASS = retryAskpass;
          // The anonymous path set GIT_CONFIG_GLOBAL=/dev/null so a no-token
          // clone can't inherit operator credentials; the fresh token is ours,
          // so global config (e.g. http.proxy) may apply again.
          delete retryEnv.GIT_CONFIG_GLOBAL;
        }
        // Rebuild the clone argv so the remote carries the fresh credential's
        // username (authUrl embeds x-access-token only when a token is present);
        // the anonymous remote had no username, so git would never consult the
        // askpass helper for it. `workspaceDir` stays last; the remote is the
        // argument immediately before it (cloneArgs.push(remote, workspaceDir)).
        const retryCloneArgs = cloneArgs.slice();
        retryCloneArgs[retryCloneArgs.length - 2] = authUrl(repo.url, repo.provider || 'github', true);
        const retry = runClone(runGitFn, retryCloneArgs, { env: retryEnv, timeoutMs: provTimeoutMs(), runDir });
        if (retry.status === 0) {
          // Adopt the fresh token for the REST of provisioning + the returned
          // gitEnv (finalizeGit pushes with it) so the whole job runs on the
          // rotated credential.
          token = fresh;
          gitEnv = retryEnv;
          return provisionRepoAfterClone();
        }
        throw cloneFailure(`git clone failed after a fresh gh token retry: ${gitErrorDetail(retry, fresh)}`, retry);
      }
    }
    throw cloneFailure(`git clone failed: ${detail}`, clone);
  }
  return provisionRepoAfterClone();

  // #835: a missing branch also names the URL git really cloned, so the PR is matched against that repository.
  function cloneFailure(message, result) {
    return Object.assign(new ProvisionError(message), { missingRemoteBranch: missingRemoteBranch(result, branchName), clonedUrl: result.clonedUrl });
  }

  // Everything after a successful clone — hoisted into a closure so the
  // auth-retry path above re-enters it without duplicating the body. The clone
  // result itself is not read below (only its success mattered); the workspace
  // on disk is the real output.
  function provisionRepoAfterClone() {

  // #222: the clone (the dominant blocking op and the first repo side effect) is
  // done. Recheck the abort signal before the remaining side effects/network ops
  // (sha fetch+checkout, base fetch, config writes) so a lock-loss race that won
  // during the clone stops here rather than compounding the wasted work.
  throwIfAborted('post-clone');

  if (isSha) {
    // The SHA may not be present under a shallow clone of the branch — fetch it
    // explicitly (best effort), then check it out (detached HEAD).
    const fetch = runGitFn([...credArgs(), 'fetch', '--no-tags', 'origin', commitSha], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    // #222: the fetch above is its own blocking network op — recheck the abort signal
    // BEFORE the checkout mutates the working tree, so a lock-loss race that won while
    // `git fetch origin <sha>` was blocking stops here (cleanup/no-settle path) rather
    // than running `git checkout --detach` and continuing to mutate the throwaway repo
    // after cancellation.
    throwIfAborted('post-sha-fetch');
    const co = runGitFn(['checkout', '--detach', commitSha], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (co.status !== 0) {
      // Combine the fetch + checkout output (the real reason often lives in the
      // fetch), and annotate a fetch timeout explicitly so a slow `git fetch
      // origin <sha>` is not misread as an opaque checkout failure.
      const fetchNote = fetch.timedOut ? ` (preceding git fetch origin ${commitSha} timed out after ${effectiveTimeoutMs}ms)` : '';
      throw new ProvisionError(`git checkout ${commitSha} failed: ${gitErrorDetail([fetch, co], token, 300)}${fetchNote}`);
    }
  }

  // #222: recheck before the base-fetch network probes (another blocking op set).
  throwIfAborted('pre-base-fetch');

  // Optional base fetch: with a single-branch/shallow clone the head has no base
  // and no merge-base, so a naive `git diff <base>` fails. When a base branch or
  // sha is supplied, fetch it (respecting depth/filter) into a remote-tracking
  // ref so the harness can compute `git diff origin/<base>...HEAD`. Best-effort:
  // a failed base fetch is recorded, not fatal (the head clone still succeeded).
  //
  // Snapshot the CONFIGURED base's clone-time tip BEFORE the optional base fetch
  // below, so finalizeGit's pre-push base-advanced staleness check anchors on a
  // genuine clone-time baseline. The explicitly-configured base is `branch.base`
  // (or `repository.baseRef`); anything else `effectiveBase` (below) resolves to is
  // the ref the CLONE itself landed on, whose `origin/<base>` is present locally and
  // read directly there. This pre-fetch snapshot guards two hazards:
  //   * a baseRef fetch fast-forwards refs/remotes/origin/<baseRef>, so reading that
  //     remote-tracking ref AFTER the fetch records the already-advanced tip and
  //     under-counts a real base advance (suppressed advisory 4433); and
  //   * a single-branch clone of a DIFFERENT ref has NO local origin/<base>, so the
  //     baseline must come from the remote — and taking that `ls-remote` AFTER the
  //     fetch lets a base advance in the fetch→query window slip into the baseline
  //     (TOCTOU under-count). Doing it PRE-fetch pins the true clone-time tip.
  // Capture the LOCAL remote-tracking tip when present (full clone, cheap, no
  // network); else query the remote ONCE, pre-fetch. A BRANCH base yields a SHA (the
  // baseline finalizeGit measures against); a TAG/absent base yields empty (tags are
  // immutable → the staleness skip is correct); a failed remote query leaves the
  // baseline UNKNOWN so finalizeGit reports it explicitly rather than silently
  // skipping (covers an explicit `branch.base` single-branch clone too, not only
  // `repository.baseRef`).
  const configuredBase = envelope.branch?.base
    || (repo.baseRef && !String(repo.baseRef).startsWith('-') ? String(repo.baseRef) : '');
  let baseCloneSnapshot = null;    // pre-fetch clone-time baseline SHA (null ⇒ none)
  let baseSnapshotUnknown = false; // remote query failed ⇒ baseline cannot be confirmed
  if (configuredBase && !String(configuredBase).startsWith('-')) {
    const local = runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${configuredBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (local.status === 0 && (local.stdout || '').trim()) {
      baseCloneSnapshot = (local.stdout || '').trim();
    } else {
      const ls = runGitFn([...credArgs(), 'ls-remote', '--heads', 'origin', `refs/heads/${configuredBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (ls.status === 0) {
        baseCloneSnapshot = ((ls.stdout || '').trim().split(/\s+/)[0] || '') || null; // branch → baseline; empty → tag/absent (skip)
      } else {
        baseSnapshotUnknown = true; // network failure — cannot confirm branch vs tag
      }
    }
  }
  // #222: the pre-base-fetch snapshot probe above can itself BLOCK on the network
  // (the `ls-remote --heads` fallback when there is no local `origin/<base>`), so
  // `pre-base-fetch` (before the probe) is too early to cover an abort that wins
  // DURING it. Recheck here — after the snapshot probe, before the OPTIONAL base
  // fetch below — so a lock-loss race that landed while the snapshot ls-remote was
  // blocking stops before the base fetch mutates the throwaway repo (thread 4389).
  throwIfAborted('pre-base-fetch-op');
  let base = '';
  let baseFetchError;
  // `baseRef` (branch/tag) and `baseSha` (raw commit) are mutually exclusive — a
  // caller picks one. If BOTH are set the envelope is ambiguous, so rather than
  // silently preferring one (a surprising `base...head` diff), skip the base
  // fetch and record a non-fatal diagnostic so the misconfiguration is visible.
  if (repo.baseSha && repo.baseRef) {
    baseFetchError = `ambiguous base: both baseRef (${repo.baseRef}) and baseSha (${repo.baseSha}) set — provide only one`;
  } else {
    const baseTarget = repo.baseSha || repo.baseRef;
    if (baseTarget) {
      const isBaseSha = !!repo.baseSha;
      const fetchArgs = [...credArgs(), 'fetch', '--no-tags'];
      if (repo.depth && repo.depth > 0) fetchArgs.push('--depth', String(repo.depth));
      if (repo.filter) fetchArgs.push(`--filter=${repo.filter}`);
      if (isBaseSha) {
        // A raw sha can't be mapped to a stable name — fetch it (updates FETCH_HEAD)
        // and expose the sha itself as the diff base.
        fetchArgs.push('origin', baseTarget);
        base = baseTarget;
      } else {
        // Map the branch onto refs/remotes/origin/<baseRef> so `origin/<base>`
        // resolves for the reviewer even on a single-branch clone.
        fetchArgs.push('origin', `+${baseTarget}:refs/remotes/origin/${baseTarget}`);
        base = `origin/${baseTarget}`;
      }
      const bf = runGitFn(fetchArgs, { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (bf.status !== 0) {
        // Name the base target (branch vs sha) so the warning is actionable when
        // multiple refs are in play, and preserve git's output/context in both the
        // timeout and non-timeout paths.
        const baseLabel = `${isBaseSha ? 'sha' : 'branch'} ${baseTarget}`;
        base = '';
        baseFetchError = bf.timedOut
          ? `base fetch (${baseLabel}) timed out after ${effectiveTimeoutMs}ms: ${gitErrorDetail(bf, token, 300)}`
          : `base fetch (${baseLabel}) failed: ${gitErrorDetail(bf, token, 300)}`;
      }
    }
  }

  // #222: the base-fetch group above is the last blocking NETWORK op set. Recheck the
  // abort signal BEFORE the committer-config writes (which mutate .git/config) so a
  // lock-loss race that won while the base fetch / snapshot probes were blocking stops
  // here rather than mutating the throwaway repo's config after cancellation.
  throwIfAborted('post-base-fetch');

  // Give the harness a committer identity in case it commits (many do). Prefer
  // the operator's real identity (git global / gh user) over the `nano-agent`
  // fallback so autonomous commits are authored by the human running the fleet —
  // who has signed any CLA — instead of an anonymous bot. The agent's authorship
  // is instead recorded as a PR comment (postAgentAttribution). Set via repo-
  // level config, which overrides global, so the identity is deterministic.
  const committer = resolveCommitterIdentity();
  // #222: `resolveCommitterIdentity()` runs blocking git/gh identity probes and the
  // two `git config` writes below MUTATE .git/config, so `post-base-fetch` (before
  // the identity resolution) is not the last gate. Recheck after identity resolution
  // and around each config write so an abort that wins during any of them stops
  // before starting the next blocking op rather than mutating the throwaway repo's
  // config after cancellation (suppressed advisory 4389).
  throwIfAborted('post-committer-identity');
  runGitFn(['config', 'user.name', committer.name], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  throwIfAborted('post-committer-name');
  runGitFn(['config', 'user.email', committer.email], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  throwIfAborted('post-committer-config');
  // Config alone is not enough: git honours GIT_AUTHOR_*/GIT_COMMITTER_* OVER
  // user.name/user.email config, so a placeholder GIT_AUTHOR_EMAIL inherited from
  // the launch environment (e.g. `trial-merge@nano.local`) would still be stamped
  // onto commits even though we just wrote a clean identity into config. Pin all
  // four env vars to the resolved (already placeholder-sanitized) identity so
  // EVERY commit — finalizeGit's own rebase commits (which run with gitEnv) and
  // the harness's commits (extraEnv below carries these into harnessEnv) — uses
  // it deterministically, and a non-routable `*@nano.local` author can never be
  // written. When GIT_AUTHOR_* already held a real identity, resolveCommitterIdentity
  // returned it verbatim, so this is a no-op in that case.
  gitEnv.GIT_AUTHOR_NAME = committer.name;
  gitEnv.GIT_AUTHOR_EMAIL = committer.email;
  gitEnv.GIT_COMMITTER_NAME = committer.name;
  gitEnv.GIT_COMMITTER_EMAIL = committer.email;

  // Determine the working branch. With branch.create we make a real branch.
  // Otherwise we're on whatever the clone checked out: a branch only if
  // rev-parse resolves a symbolic name — a tag/sha leaves detached HEAD, in
  // which case there is NO branch to push and workingBranch stays null so
  // finalizeGit skips the push/PR reconcile instead of pushing a bogus ref.
  const log = logger || getLogger();
  // Fold the CONFIGURED base ref (`repository.baseRef`) in ahead of the checked-out
  // ref so the fallback branch NAME and the "configured base" log identify the ACTUAL
  // base. Real PR envelopes carry the base as `repository.baseRef` (not branch.base),
  // so without this the split shape (ref='feat/x' + baseRef='main', no branch.create)
  // named the fallback after the FEATURE ref (`nano/agent-work/feat-x-…`) and logged
  // 'feat/x' as the configured base even though `effectiveBase` (below) is 'main'
  // (suppressed advisory 4317). This is observability only — the #231 guard already
  // compares against `effectiveBase`, which folds the same value.
  const configuredBaseRef = repo.baseRef && !String(repo.baseRef).startsWith('-') ? String(repo.baseRef) : '';
  const baseBranchName = envelope.branch?.base || configuredBaseRef || branchName || '';
  const wantPush = coerceBool(envelope.branch?.push, true);
  let workingBranch = null;
  let fallbackBranch = false;
  // Cut a fresh, uniquely-named work branch off the base so commits are NEVER made
  // directly on the base branch (issue #231). Being new on the remote it always
  // fast-forwards, and its name rides back in the result envelope (env.branch) so
  // the process model can still find the work. Prefer the run's UUID (`runId`)
  // over `basename(runDir)` for the unique suffix: the latter is only unique within
  // this worker incarnation's namespace, so two workers could mint the same
  // `run-XXXXXX` basename and collide on a repo-wide remote ref (non-ff strand);
  // the UUID is globally unique. (`basename(runDir)` remains a fallback for the
  // direct-call unit tests that do not thread a runId.)
  // What the clone actually landed on: a branch only if HEAD is a SYMBOLIC ref —
  // a tag/sha leaves detached HEAD, in which case there is NO branch to push and
  // workingBranch stays null. Read it with `git symbolic-ref -q HEAD` (the FULL
  // ref, then strip `refs/heads/`), NOT `git rev-parse --abbrev-ref HEAD`: when a
  // TAG shares the branch's name (e.g. refs/tags/v1 alongside refs/heads/v1),
  // `--abbrev-ref` disambiguates by emitting the qualified 'heads/v1', which would
  // be recorded as `checkedOut` and make the returned `baseBranch` and the pre-push
  // staleness fetch target 'refs/heads/heads/v1' instead of the real base (thread
  // 4344, mirroring finalizeGit's same fix). `symbolic-ref` returns the full,
  // unambiguous ref and exits nonzero for a DETACHED HEAD → symName '' → no branch.
  const symref = runGitFn(['symbolic-ref', '-q', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  // A TIMEOUT (or spawn failure) on a MANDATORY branch-state probe must NOT be
  // misread as "detached/unborn HEAD" — under the shared provisioning budget a
  // nearly-exhausted deadline can time this probe out, and classifying that as
  // detached would return `workingBranch=null`, make `finalizeGit` SKIP the push, and
  // let the harness commit directly on the real base while the workspace is reaped:
  // silent work loss (issue #231). `runGit` surfaces a timeout as `timedOut` and a
  // spawn failure as a null status; a GENUINE detached/unborn HEAD exits 1 (a real,
  // completed status) and is unaffected. Throw a retryable ProvisionError so the job
  // is REDELIVERED instead of losing work.
  const probeFailedToRun = (r) => r.timedOut === true || r.status === null;
  if (probeFailedToRun(symref)) throw new ProvisionError(describeGitFailure('git symbolic-ref -q HEAD', symref, { token, timeoutMs }));
  const symRef = symref.status === 0 ? ((symref.stdout || '').trim()) : '';
  const symName = symRef.startsWith('refs/heads/') ? symRef.slice('refs/heads/'.length) : '';
  // A symbolic HEAD can still be UNBORN (freshly cloned EMPTY repo — a branch ref
  // pointing at no commit yet). A DETACHED checkout (tag/sha) has no symbolic ref at
  // all, but an UNBORN branch does become pushable the moment the agent makes the
  // first commit. Separate the committed vs unborn case by whether HEAD resolves to
  // a commit, so an empty-repo job is not mis-classified as detached (which would
  // skip the push and silently strand that first commit, issue #231 work-loss).
  const headProbe = runGitFn(['rev-parse', '--verify', '--quiet', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  if (probeFailedToRun(headProbe)) throw new ProvisionError(describeGitFailure('git rev-parse --verify --quiet HEAD', headProbe, { token, timeoutMs }));
  const headHasCommit = headProbe.status === 0;
  const checkedOut = (symName && headHasCommit) ? symName : null; // null ⇒ detached HEAD or unborn branch
  const unbornBranch = (symName && !headHasCommit) ? symName : null;
  // The base we must never commit-and-push onto. Derive it ONLY from an explicit
  // `branch.base` or a SYMBOLIC checked-out/unborn branch — never from
  // `repository.ref`, which may be a TAG: a tag clone leaves detached HEAD
  // (checkedOut null), and if `branch.create` happened to equal that tag the old
  // `baseBranchName`-derived compare would make the guard below skip the explicit
  // checkout, leaving workingBranch null and silently skipping the push. When both
  // branch.base and repository.ref are omitted, fall back to the actually
  // checked-out ref (e.g. the remote default 'main') so an explicit
  // branch.create='main' can't slip past the guard (=== '' is false) and commit
  // directly on default — and to the UNBORN branch name for an empty-repo clone
  // (checkedOut null) so branch.create equal to the symbolic default ('master')
  // is likewise treated as the base and cut a fallback instead of committing on it.
  //
  // When `repository.sha` DETACHES HEAD (checkedOut AND unbornBranch both null) the
  // clone still landed on `repository.ref` (`branchName`) first. If that ref names a
  // REAL remote branch (e.g. ref=main + sha=<main commit> + branch.create=main), the
  // create equals a base branch and honouring the `checkout -B main` path would
  // commit and push DIRECTLY onto the base — the #231 hazard (thread 4344). Resolve
  // whether the detached ref is a remote branch and, if so, fold it into the base so
  // the guard cuts a fallback. A TAG leaves no `refs/remotes/origin/<ref>` (tags land
  // under refs/tags and are excluded by `--no-tags`), so the detached-tag case is
  // unaffected — it is exactly the branch case that must not be treated the same.
  let refBaseBranch = '';
  if (!checkedOut && !unbornBranch && branchName && !branchName.startsWith('-')) {
    const rb = runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${branchName}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (rb.status === 0 && (rb.stdout || '').trim()) refBaseBranch = branchName;
  }
  // A `repository.sha` clone with NO `repository.ref` (branchName empty) still lands
  // on the remote's DEFAULT branch before detaching, so an explicit branch.create
  // naming that default (e.g. create='main') would slip past the guard below (=== ''
  // is false) and commit/push DIRECTLY onto the base — the #231 hazard, but with no
  // ref to name it (thread 4378). Resolve the remote's default branch from
  // origin/HEAD so it too counts as a base the guard must refuse to commit onto.
  if (!refBaseBranch && !checkedOut && !unbornBranch && !branchName) {
    const dh = runGitFn(['rev-parse', '--abbrev-ref', 'origin/HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (dh.status === 0) {
      const def = (dh.stdout || '').trim().replace(/^origin\//, '');
      if (def && def !== 'HEAD' && !def.startsWith('-')) refBaseBranch = def;
    }
  }
  // Fold the CONFIGURED base ref (`repository.baseRef`, the documented base) into the
  // effective base ahead of the checked-out ref. Real PR envelopes carry the base as
  // `repository.baseRef` (not `branch.base`), so without this the chain fell through
  // to `checkedOut` (the FEATURE ref) and the guard treated an explicit
  // `branch.create` that names the real base as an ordinary work branch — committing
  // and pushing directly onto the base (the #231 hazard) AND making the pre-push
  // staleness check watch the feature ref instead of the base (thread/advisory 4378).
  const effectiveBase = (envelope.branch?.base || '') || configuredBaseRef || checkedOut || unbornBranch || refBaseBranch || '';
  const cutFallbackBranch = (landedOn) => {
    const uniq = runId || basename(runDir);
    // Name the fallback segment for the REAL base/default the commit would have raced,
    // NOT the ref the clone happens to sit on. When the clone is DETACHED at a tag/SHA
    // and no base was configured, `baseBranchName` is derived from `branchName` (the
    // TAG), so an explicit `branch.create` equal to the remote default routes here with
    // an empty `effectiveBase` and would mislabel the recovery branch
    // `nano/agent-work/<tag>-…` instead of `<default>-…` (advisory: tag-base mislabels
    // fallback branch). Prefer the resolved `effectiveBase`/`remoteDefaultBranch` ahead
    // of `baseBranchName` so the segment names the real default/base, falling back to
    // the landed ref only when neither resolved.
    const baseSeg = effectiveBase || remoteDefaultBranch || baseBranchName || landedOn || 'base';
    const fb = `nano/agent-work/${sanitizeBranchSegment(baseSeg)}-${sanitizeBranchSegment(uniq)}`;
    const cb = runGitFn(['checkout', '-B', fb], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (cb.status !== 0) throw new ProvisionError(describeGitFailure(`git checkout -B ${fb}`, cb, { token, timeoutMs }));
    workingBranch = fb;
    fallbackBranch = true;
    // Name the branch the commit WOULD have landed on had the fallback not been cut.
    // When an explicit branch.create is present (and recognized as the base/default),
    // the unguarded path would have checked out and committed on that REQUESTED create
    // ref, NOT the ref the clone currently sits on (`landedOn`): e.g. ref=feat/x +
    // branch.create=main lands on 'feat/x' at clone but would have committed on 'main'.
    // Reporting `landedOn` alone mislabels that case (advisory: fallback-branch warning
    // names the wrong branch), so prefer `explicitCreate` when set. Also surface the
    // resolved effective/default base so the recovery diagnostic points at the branch
    // the commit would ACTUALLY have landed on and the base it would have raced.
    const wouldLandOn = explicitCreate || landedOn;
    const resolvedBase = (remoteDefaultBranch && (explicitCreate === remoteDefaultBranch || defaultUnverified))
      ? remoteDefaultBranch
      : (effectiveBase || baseBranchName || '(unknown)');
    log.warn?.(`provisionRepo${cs}: work would otherwise be committed on branch '${wouldLandOn}' (resolved base '${resolvedBase}') — cut fallback work branch '${fb}' so commits are never made directly on the base branch (the app should supply branch.create=feat/<task.id>)`);
  };
  const explicitCreate = envelope.branch?.create ? String(envelope.branch.create) : '';
  // Resolve the remote's DEFAULT branch (best-effort) ONLY when it can change the
  // decision: an explicit branch.create we would otherwise HONOR (push enabled, and
  // not already the effective base). A FEATURE-ref checkout short-circuits the
  // `refBaseBranch` (origin/HEAD) resolution above, and a job may omit the base
  // entirely, so without this an explicit `branch.create` naming the real default
  // branch (e.g. 'main') slips the base guard below and the harness commits + pushes
  // DIRECTLY onto the base — the #231 non-ff work-loss hazard (thread 4435). Try the
  // local `origin/HEAD` first; a --single-branch clone (the PR-review shape) has no
  // origin/HEAD, so fall back to a bounded `ls-remote --symref` network query. If it
  // still cannot be resolved, fall through to honoring the create — finalizeGit's
  // non-ff strand/preserve path is the backstop, so this stays best-effort, never a
  // hard failure that could wrongly reject a legitimate new work branch.
  let remoteDefaultBranch = '';
  // When default resolution was NEEDED (an explicit create we would otherwise honor)
  // but BOTH the local origin/HEAD read AND the ls-remote --symref network fallback
  // came back empty, we cannot PROVE the create is not the remote default. Fail CLOSED
  // — when the create names an ALREADY-EXISTING remote branch and no base was
  // configured: an existing remote branch could BE the default, and a push onto it
  // fast-forwards silently (the reviewer's bypass — "if that base has not advanced, the
  // push succeeds, so the new defense is bypassed"), so treat it as base-like and cut a
  // fallback. A create that does NOT exist on the remote is a genuine NEW branch: the
  // push creates it, can never non-ff a shared base, and must be honored (e.g. an empty
  // repo with an explicit `branch.create=feat/x`), so it is left alone (thread 4444).
  // Also fail CLOSED when the existence probe ITSELF fails (a transient network/auth
  // timeout): an indeterminate probe cannot prove the create is not the default, so
  // honoring it would re-open the fail-OPEN this guard exists to close (thread 4477).
  let defaultUnverified = false;
  // Resolve the remote default whenever it can change a push-target decision:
  //  - an explicit branch.create we would otherwise HONOR (push enabled, not the base), OR
  //  - #270: the no-create decision below that would otherwise STAY ON and push the
  //    checked-out branch. A checked-out branch that IS the remote default (the
  //    mismatched shape the reviewer flagged: ref=main + baseRef=develop with no
  //    branch.create, where effectiveBase='develop' so an effectiveBase compare alone
  //    misses that 'main' is the shared default) must be recognised as base-like and
  //    fallback-branched, not pushed onto directly.
  const resolveDefaultForCreate = explicitCreate && wantPush && explicitCreate !== effectiveBase;
  const resolveDefaultForCheckedOut = !explicitCreate && wantPush && !!checkedOut && checkedOut !== effectiveBase;
  if (resolveDefaultForCreate || resolveDefaultForCheckedOut) {
    const dh = runGitFn(['rev-parse', '--abbrev-ref', 'origin/HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (dh.status === 0) {
      const def = (dh.stdout || '').trim().replace(/^origin\//, '');
      if (def && def !== 'HEAD' && !def.startsWith('-')) remoteDefaultBranch = def;
    }
    if (!remoteDefaultBranch) {
      const sr = runGitFn([...credArgs(), 'ls-remote', '--symref', 'origin', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (sr.status === 0) {
        const m = /^ref:\s+refs\/heads\/(\S+)\s+HEAD\b/m.exec(sr.stdout || '');
        if (m && m[1] && !m[1].startsWith('-')) remoteDefaultBranch = m[1];
      }
    }
    if (resolveDefaultForCreate && !remoteDefaultBranch && !configuredBaseRef && !envelope.branch?.base) {
      // The create could still be the unverified default — but only if it already
      // exists remotely. Probe for it; a genuinely-new branch stays honored.
      // `ls-remote` does NOT reliably accept `--end-of-options` on older git (<2.24),
      // so it is omitted here; pass the FULLY-QUALIFIED `refs/heads/<create>` pattern
      // (always 'r'-prefixed) instead of the bare name so a create beginning with '-'
      // can never be parsed as an option — same injection-safety without the flag.
      const ec = runGitFn([...credArgs(), 'ls-remote', '--heads', 'origin', `refs/heads/${explicitCreate}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (ec.status === 0) {
        const wantRef = `refs/heads/${explicitCreate}`;
        const exists = (ec.stdout || '').split('\n').some((ln) => ln.split('\t')[1] === wantRef);
        if (exists) defaultUnverified = true;
      } else {
        // The existence probe ITSELF failed (a transient network/auth timeout, the same
        // condition that emptied origin/HEAD and the --symref fallback above). We cannot
        // PROVE the create is a genuinely-new branch, so honoring it risks a silent
        // fast-forward push directly onto the unverified default — the exact fail-OPEN
        // the two successful-probe branches guard against. Treat the indeterminate probe
        // as base-like and fail CLOSED: cut the fallback (work is preserved on the
        // fallback branch, never lost) rather than committing on a possibly-shared base.
        defaultUnverified = true;
      }
    }
  }
  // An explicit create NAMES the base when it equals the effective base OR the remote's
  // resolved default branch — both mean "commit directly on a shared base". When the
  // default could NOT be verified and no base was configured, fail closed (treat every
  // such create as base-like) so an unverified default can never slip the guard (4444).
  const createNamesBase = (name) => name === effectiveBase || (!!remoteDefaultBranch && name === remoteDefaultBranch) || defaultUnverified;
  // #222: the branch-state probes above (symref/HEAD reads, refBaseBranch and
  // remoteDefaultBranch resolution) are blocking git ops too. Recheck the abort signal
  // one last time BEFORE the branch-checkout decisions below, which run `git checkout
  // -B` — the working-tree mutation this issue guards. A lock-loss race that won while
  // those probes were blocking stops here rather than cutting/checking out a branch on
  // the throwaway repo after cancellation.
  throwIfAborted('pre-branch-checkout');
  // Defense against silent work-loss (issue #231): committing on the base branch
  // with intent to push is ALWAYS wrong for the PR flow — a push to the shared
  // base races it and a non-ff reject strands the commits in this throwaway
  // workspace with no PR (re-running the agent is non-idempotent, so there is no
  // recovery). An explicit `branch.create` that NAMES the effective base (the
  // configured base, the default branch the clone landed on, OR the remote's default
  // branch when no base was given) is that same misconfiguration, so treat it like an
  // omitted create and cut a fallback rather than honouring the checkout onto the base.
  if (explicitCreate && !(wantPush && createNamesBase(explicitCreate))) {
    const cb = runGitFn(['checkout', '-B', explicitCreate], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (cb.status !== 0) throw new ProvisionError(describeGitFailure(`git checkout -B ${explicitCreate}`, cb, { token, timeoutMs }));
    workingBranch = explicitCreate;
    // An explicit branch.create that NAMES the effective base reaches here only
    // with push DISABLED (the push-enabled base-equal case is routed to a fallback
    // by the guard above). The agent still commits DIRECTLY on the base, so emit
    // the same base-branch warning the omitted-create read-only path does — a
    // debug-only line would leave this misconfiguration silent at normal verbosity.
    if (workingBranch === effectiveBase) log.warn?.(`provisionRepo${cs}: branch.create='${workingBranch}' IS the effective base and push is disabled → any commits land directly on the base branch (not pushed, but this throwaway workspace is reaped)`);
    else log.debug?.(`provisionRepo${cs}: branch.create=${workingBranch} → cut work branch off base '${baseBranchName || '(unknown)'}'`);
  } else if (checkedOut && wantPush) {
    // No branch.create (or a create that named the base, routed here): the clone
    // landed on a symbolic branch. If that branch IS the shared base/default — or the
    // base/default could NOT be resolved (fail closed, #231/4444) — committing +
    // pushing there races the base and a non-ff reject strands the work, so cut a
    // fallback off it. But when the clone landed on a KNOWN NON-base branch it is the
    // PR head (the review-round / fix-ci / rebase shape: nano-workforce's repoEnvelope
    // emits repository.ref=<PR head> with NO branch.create). That branch IS the
    // intended push target — stay on it so `finalizeGit` advances the PR head. Cutting
    // a fallback here would strand the agent's commit on a throwaway nano/agent-work/*
    // ref while the PR head never moves, which nano-workforce's convergence loop then
    // (correctly) flags as a no-advance escalation despite a genuine "pushed" round
    // (the divergence that stranded nano-coder#26/#28 — c8ctl-plugin-nano#270).
    const baseKnown = !!(effectiveBase || remoteDefaultBranch);
    const createNamedBase = !!explicitCreate && createNamesBase(explicitCreate);
    // The checked-out branch is base-like — cut a fallback rather than push onto it —
    // when it equals the effective base or the RESOLVED remote default
    // (`createNamesBase`), OR when it is a conventional default name (main/master):
    // provisionRepo also fallback-branches the resolved remote default, and the resume
    // contract (agent-resume.mjs `envelopeHasPushedBranch`) conservatively treats
    // main/master as base-like, so mirror it here so a mismatched ref=main + baseRef=develop
    // shape is fallback-branched on BOTH sides.
    const checkedOutBaseLike = createNamesBase(checkedOut) || CONVENTIONAL_BASE_BRANCHES.has(String(checkedOut).toLowerCase());
    // Fail closed (#231/4444): we needed the remote default to clear a checked-out branch
    // that is NOT the effective base, but could not resolve it (a transient network/auth
    // failure emptied both origin/HEAD and the ls-remote --symref fallback). We cannot
    // prove the branch is not the shared default, so cut a fallback rather than risk a
    // silent fast-forward push directly onto it.
    const defaultUnresolvedForCheckedOut = !remoteDefaultBranch && checkedOut !== effectiveBase;
    if (baseKnown && !checkedOutBaseLike && !createNamedBase && !defaultUnresolvedForCheckedOut) {
      workingBranch = checkedOut;
      log.debug?.(`provisionRepo${cs}: no base-naming branch.create; clone landed on non-base PR head '${checkedOut}' (base '${effectiveBase || remoteDefaultBranch}') → commit + push there so the PR head advances`);
    } else {
      cutFallbackBranch(checkedOut);
    }
  } else if (unbornBranch && wantPush) {
    // Unborn branch (empty remote clone) with push enabled: the agent's FIRST
    // commit belongs on a pushable work branch, not stranded on the unborn default.
    // Cut a fallback off the unborn branch name so finalizeGit still pushes it
    // once the harness makes that first commit.
    cutFallbackBranch(unbornBranch);
  } else if (wantPush && explicitCreate && createNamesBase(explicitCreate)) {
    // Detached HEAD (a tag/sha checkout leaves checkedOut AND unbornBranch both
    // null) where an explicit branch.create NAMES the effective base (or the remote's
    // default branch): the first `if` above suppressed the explicit checkout (to avoid
    // committing on the base), but with no symbolic branch for the arms above to fall
    // back from, workingBranch would stay null — so finalizeGit skips BOTH the push and
    // its failed-push preservation path, silently deleting any commits the harness
    // makes from the detached HEAD (issue #231 silent work-loss). Cut the fallback
    // from the CURRENT (detached) HEAD so those commits ride a pushable work
    // branch instead of being reaped with the throwaway workspace.
    cutFallbackBranch(effectiveBase);
  } else {
    // Detached HEAD (tag/sha ⇒ null, no branch to push) or a read-only clone
    // (push disabled) — safe to stay on the checked-out ref; nothing is pushed.
    // Prefer the UNBORN branch name for an empty-repo read-only clone (checkedOut
    // null, push disabled): it is a real symbolic branch, so preserving it here
    // keeps `detached: false` and exports the true `AGENT_REPO_BRANCH` (and lets
    // finalizeGit record the first commit under that branch) rather than
    // mis-reporting the empty repo as detached (suppressed advisory, line 4406).
    workingBranch = checkedOut || unbornBranch;
    if (checkedOut) {
      // push=false only prevents PUBLICATION — the agent can still commit on this
      // ref before the throwaway workspace is reaped. Promote the effective-base
      // case to warn (committing on the base is the #231 hazard even unpushed);
      // keep debug for a non-base checkout.
      if (checkedOut === effectiveBase) log.warn?.(`provisionRepo${cs}: no branch.create; push disabled → working read-only on '${checkedOut}', which IS the effective base — any commits land on the base branch (not pushed, but this throwaway workspace is reaped)`);
      else log.debug?.(`provisionRepo${cs}: no branch.create; push disabled → working read-only on '${checkedOut}'`);
    }
  }
  // #222: the branch-selection block above runs `git checkout -B` (the working-tree
  // mutation) plus its fallback-branch cuts. Recheck one last time AFTER those ops and
  // BEFORE the HEAD/base-tip probes below, so a lock-loss race that won DURING the
  // checkout stops at this boundary (cleanup + no-settle) rather than continuing
  // through the remaining synchronous provisioning until the later relay-open gate.
  throwIfAborted('post-branch-checkout'); if (workingBranch) trackWorkBranch(runGitFn, workspaceDir, gitEnv, workingBranch, provTimeoutMs()); // #523: lease force-pushes need a tracking ref
  const sha = runGitFn(['rev-parse', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  // Capture the base ref's SHA AT CLONE TIME (issue #229/#231 observability): the
  // harness runs arbitrary code between here and finalizeGit and can itself advance
  // `refs/remotes/origin/<base>` (e.g. its own `git fetch`), so finalizeGit's
  // staleness check must compare the post-run base tip against THIS snapshot, not a
  // value re-read after the harness ran (which would misreport a real base advance
  // as zero). Best-effort — null when there is no remote-tracking base (a
  // single-branch clone of a different ref), in which case finalizeGit anchors on
  // the clone-time HEAD instead.
  let baseCloneSha = null;
  // When we could not capture a genuine pre-harness baseline for a base that MIGHT
  // be a branch, flag it so finalizeGit emits an EXPLICIT unknown-count diagnostic
  // instead of the (tag-base) silent skip. Stays false for a captured baseline or a
  // confirmed tag/absent base (tags are immutable — the silent skip is correct).
  let baseBaselineUnknown = false;
  if (effectiveBase && !effectiveBase.startsWith('-')) {
    if (configuredBase && effectiveBase === configuredBase) {
      // effectiveBase is the EXPLICITLY-configured base (`branch.base`/`baseRef`).
      // Use the PRE-FETCH snapshot captured above — NEVER a post-fetch or
      // post-harness tip (advisories 4433 / TOCTOU / singleBranch silent skip). A
      // branch base carries a baseline SHA; a tag/absent base carries null (correct
      // silent skip); a failed remote query marks the baseline unknown so finalizeGit
      // says so explicitly. This now covers an explicit `branch.base` single-branch
      // clone too, not only `repository.baseRef`.
      baseCloneSha = baseCloneSnapshot;
      baseBaselineUnknown = baseSnapshotUnknown;
    } else {
      // effectiveBase is the ref the CLONE itself landed on (no explicit
      // branch.base/baseRef) — its origin/<base> is present locally, so read the
      // clone-time tip directly.
      const br = runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${effectiveBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      baseCloneSha = br.status === 0 ? ((br.stdout || '').trim() || null) : null;
    }
  }
  // `git rev-parse HEAD` on an unborn branch (freshly cloned empty repo) exits
  // non-zero and echoes the literal "HEAD" on stdout — treat that as "no base
  // commit" (empty startSha) rather than a bogus revision.
  // #229/#232 observability compat: `hasPrBranch` — the agent's commits land on a
  // branch DISTINCT from the effective base (a fallback/feat branch that shields
  // them from a non-ff push of a shared base). Under issue #231 provisioning ALWAYS
  // cuts such a branch when it would otherwise commit on the base, so this is true
  // exactly when a real work branch was resolved that is not the base itself
  // (false for a read-only base checkout with push disabled, or a detached HEAD).
  const hasPrBranch = !!workingBranch && workingBranch !== effectiveBase;
  // #505: a partial clone gets origin/<base> plus every blob of HEAD/base/merge-base now, so the sandboxed agent's rebase/diff never lazy-fetches.
  if (repo.filter) { const h = runHydrateSync(hydratePartialClone({ base: effectiveBase, fetchBase: true, refs: base ? [base] : [] }), { local: (a) => runGitFn(a, { cwd: workspaceDir, env: { ...gitEnv, GIT_NO_LAZY_FETCH: '1' }, timeoutMs: provTimeoutMs(), maxBuffer: HYDRATE_LIST_MAX_BUFFER }), fetch: (a, { noHaves }) => runGitFn([...credArgs(), ...(noHaves ? NO_HAVES_ARGS : []), 'fetch', ...a], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() }) }); if (!h.skipped) log.info?.(`partial clone hydrated${cs}: ${redactToken(describeHydrate(h), token)}`); }
  // Authentication is not synonymous with a token: an author-embedded HTTPS
  // userinfo URL or an SSH remote authenticates the push with no `token`. Stamp
  // the authoritative result so eligibility (auto checkpointing) doesn't
  // under-detect an authenticated clone.
  const authenticated = !!token || isAuthenticatedRemote(repo.url);
  // `effectiveToken` is the credential the workspace ACTUALLY runs on after any
  // #293 auth-failure retry rotated it mid-provisioning (the local `token` is
  // reassigned on adoption). The caller (workAgent) must use THIS — not its own
  // pre-provisioning resolution — for the post-provisioning credential users
  // (finalizeGit's PR reconcile/push, the checkpoint GC/ref-delete askpass), or
  // a recovered clone would keep failing with the stale credential (Copilot
  // review on #293). `credentialSource` is echoed back so finalizeGit can gate
  // its own push-retry on the same source rule.
  return { workspaceDir, gitEnv, committer, startSha: sha.status === 0 ? (sha.stdout || '').trim() : '', workingBranch, fallbackBranch, hasPrBranch, authenticated, effectiveToken: token || null, credentialSource, baseBranch: effectiveBase || null, baseCloneSha, baseBaselineUnknown, detached: !workingBranch, ref: commitSha || branchName || '', base, baseFetchError, remote: redactToken(repo.url, token) };
  } // end provisionRepoAfterClone
}
