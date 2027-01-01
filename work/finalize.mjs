// Post-job git finalization, the shared push implementation and the brokered agent push (issue #438). Moved from c8ctl-plugin.js.

import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { agentSucceeded, attemptTargetsJob, buildRecoveredPrContent, githubRepoOfUrl } from '../recovered-pr.mjs';
import { CLIENT_CERT_CONFIG_RE, scrubCredentialEnv, agentClientCertConfig, agentUrlRewritesFor, brokerCredentialConfig, brokerCredentialHelperScript, brokerCredentialScope, brokerPushEnv, brokerRemoteConfigRefusal, brokerPushUrlConfig, sshPushGateScript, installProtectedRefGuard } from '../gh-broker.mjs';
import { prepareIsolatedFetch, readRegularFileNoFollow, workspaceGitStoreRefusal, hydrateStoreRefusal, publishFetchResult, cleanupIsolatedFetch } from '../lib/fetch-head-isolation.mjs';
import { getLogger } from '../lib/paths.mjs';
import { coerceBool } from '../lib/hires.mjs';
import { brokerPushQueues, brokeredPushFailureSummary, credArgs, describeGitFailure, hostGitHttp, isTransientPushDisconnect, oneLineLog, redactToken, runGit, runGitAsyncForPush, runPushAsync, runPushSync, writeAskpass } from './git-exec.mjs';
import { describeGhAuthToken, ghAuthTokenInfo } from './gh-auth.mjs';
import { isGitAuthFailure } from './git-identity.mjs';
import { commitMessagesOf, ownBranchCommitsOf, openRecoveredPr, postAgentAttribution, reconcileAgentPr } from './agent-pr.mjs';
import { recoverGhTokenAfterAuthFailure } from './gh-token.mjs';
import { buildRunOwnership, pushCreatedBranch, scanRunCommits } from './run-ownership.mjs';
import { adoptRebasedStray, adoptionGitEnv } from './adopt-rebase.mjs';
import { bundleSuperseded, inspectWorkBranch } from './superseded-commits.mjs';
import { brokerProtectedBranches } from '../lib/broker-protected-branches.mjs';
import { listStashEntries, stashInternalCommits, uncoveredStashes } from './stash-strays.mjs';
import { scanPushForSecretsSteps, pushSecretScanEnabled, hydrateFetchArgs } from './push-secret-scan.mjs';
import { NO_HAVES_ARGS, NO_HAVES_CONFIG, gitStderrText } from '../lib/partial-clone.mjs';
import { ORIGIN_URL_ARGS, originUrls, routePins } from './workspace-git-guard.mjs';
import { appendGitConfigEnv, hostGitEnv, hostRemoteRefusal, HOST_FETCH_ARGS, HOST_UPLOAD_PACK_ARG, hostReceivePackArgSteps, pushEnvForReceivePack } from '../lib/host-git-env.mjs';

/**
 * #439: add the coverage guard's config pins (counted GIT_CONFIG_* pairs, appended after any
 * existing ones so they win) and env to `env`. Pure.
 */
export function withCoverageGuard(env, guard) {
  if (!guard) return env;
  const out = { ...env, ...(guard.env || {}) };
  let n = Number.parseInt(String(out.GIT_CONFIG_COUNT ?? '0'), 10);
  if (!Number.isFinite(n) || n < 0) n = 0;
  for (const [k, v] of guard.pins || []) { out[`GIT_CONFIG_KEY_${n}`] = k; out[`GIT_CONFIG_VALUE_${n}`] = v; n += 1; }
  out.GIT_CONFIG_COUNT = String(n);
  return out;
}

/**
 * #439: undo `withCoverageGuard` on an env derived from the guarded one (e.g. the #293 retry env,
 * which adds GIT_TOKEN/GIT_ASKPASS and drops GIT_CONFIG_GLOBAL). Only keys the guard injected or
 * changed (guarded[k] !== base[k]) are restored to `base`; every change the caller made survives. Pure.
 */
export function withoutCoverageGuard(after, base, guarded) {
  const out = { ...after };
  for (const k of Object.keys(guarded)) {
    if (guarded[k] === base[k]) continue;
    if (Object.prototype.hasOwnProperty.call(base, k)) out[k] = base[k]; else delete out[k];
  }
  return out;
}

// After the harness runs: enumerate new commits, push the branch (when
// branch.push), and reconcile the agent-opened PR (when task.allowPr). A push
// failure is reported (pushError) rather than thrown — the process model decides
// what to do next, and re-running the agent would be non-idempotent.
// Issue #438: the SINGLE push implementation shared by finalizeGit (post-job safety
// net) and the git-push broker (agent's mid-job `git push`). A generator that YIELDS
// each git invocation `{ args, opts }` and receives its runGit-shaped result, so the
// same logic is driven synchronously (finalizeGit: `runPushSync`) and asynchronously
// (the broker: `runPushAsync`, never blocking the event loop on the push itself).
// Credential plumbing: `credArgs()` (no credential helper), the askpass/GIT_TOKEN env,
// and the #293 one-shot fresh-token retry on an auth failure of a gh-cache token.
// Returns { push, gitEnv, token, pushFailureToken, pushFailureTimeout }.
/** #293: the env for a retry with a fresh gh token (rebound into the helper's file, else GIT_TOKEN + askpass). */
function freshTokenEnv(gitEnv, fresh, { rebindToken, workspaceDir }) {
  // Issue #518: a caller whose credential helper reads the token from a 0600 file rebinds it
  // there, so the token never enters the push child's environment (/proc/<pid>/environ).
  const rebound = rebindToken ? rebindToken(fresh) : false;
  const retryEnv = rebound ? { ...gitEnv } : { ...gitEnv, GIT_TOKEN: fresh };
  if (!rebound && !retryEnv.GIT_ASKPASS) {
    const retryAskpass = writeAskpass(dirname(workspaceDir), fresh);
    if (retryAskpass) {
      retryEnv.GIT_ASKPASS = retryAskpass;
      delete retryEnv.GIT_CONFIG_GLOBAL;
    }
  }
  return retryEnv;
}

export function* pushWithAuthRecovery({ pushArgs, workspaceDir, gitEnv, token, credentialSource = null, timeoutMs = () => 120_000, log = null, label = 'git push', verb = 'push', rebindToken = null, prePushCheck = null, hydrateRemote = null, hydrateRefusal = null }) {
  // Issue #684: host git in an agent workspace never runs repo-configured programs.
  // Pinned UNDER the caller's entries: the broker's sshCommand gate / pre-push hooksPath must win.
  gitEnv = hostGitEnv(gitEnv || process.env, { underExisting: true });
  // The full rationale for the retry lives in the #293 notes: only a gh-cache
  // credential may be swapped; only a DIFFERENT fresh token retries; the
  // anonymous null→fresh recovery mints an askpass in the PARENT run dir (never
  // inside the worktree) and restores global config; the env is rebound to the
  // fresh credential whenever the retry ran; a failed retry is the reported one.
  // Issue #439: the pre-push secret scan (scanPushForSecrets) gates every push, before any
  // credentialed git runs. A refusal is reported like a failed push.
  if (verb === 'push' && typeof prePushCheck === 'function') {
    // A check may be a step generator (scanPushForSecretsSteps): its git steps run through this
    // generator's driver, so the broker's scan is asynchronous and abortable like the push.
    let why = prePushCheck();
    if (why && typeof why.next === 'function') {
      // Issue #715: a scan `hydrate` step (missing partial-clone blobs) runs as a credentialed
      // fetch with this push's env; every other scan step runs as given.
      // Issue #715 r2: the hydrate fetch (a) passes the fetch-specific config audits first
      // (`hydrateRefusal`, e.g. fetch.bundleURI) — a refusal skips it and the scan fails closed;
      // (b) fetches from the broker-resolved remote (`hydrateRemote`); (c) gets the upload-pack
      // SSH gate service, never the push env's receive-pack one; (d) gets the same one-shot
      // gh-cache token recovery as the push, and a refreshed credential carries to later steps.
      const gen = why;
      let s = gen.next();
      while (!s.done) {
        const h = s.value?.opts?.hydrate;
        let res;
        if (h) {
          // #715 r11: audit before EVERY credentialed fetch attempt (no cached pass): the agent can
          // change the store or fetch config while an earlier asynchronous fetch runs.
          const audit = () => (typeof hydrateRefusal === 'function' ? hydrateRefusal() : null) || '';
          const audited = audit();
          if (audited) res = { status: 1, stdout: '', stderr: `git (nano): hydration refused — ${audited}\n` };
          else {
            const fetchArgs = [...NO_HAVES_ARGS, 'fetch', ...HOST_FETCH_ARGS, ...hydrateFetchArgs(h, hydrateRemote || h.remote)];
            const fetchEnv = (e) => ({ ...e, LC_ALL: 'C', ...(e.NANO_SSH_ONLY_REPO ? { NANO_SSH_GATE_SERVICE: 'git-upload-pack' } : {}) }); // #803: the scan reads git's English errors
            const hTimeout = timeoutMs();
            res = yield { args: [...credArgs(gitEnv), ...fetchArgs], opts: { cwd: workspaceDir, env: fetchEnv(gitEnv), timeoutMs: hTimeout } };
            if (res.status !== 0 && credentialSource === 'gh-cache' && isGitAuthFailure(describeGitFailure('git fetch', res, { token, timeoutMs: hTimeout }))) {
              const fresh = recoverGhTokenAfterAuthFailure(token, { budgetMs: timeoutMs() });
              if (fresh) {
                log?.info?.(`${label}: hydrate fetch auth failed — the cached gh token may be stale; re-read it and retrying once`);
                gitEnv = freshTokenEnv(gitEnv, fresh, { rebindToken, workspaceDir });
                token = fresh;
                const again = audit();
                res = again ? { status: 1, stdout: '', stderr: `git (nano): hydration refused — ${again}\n` }
                  : yield { args: [...credArgs(gitEnv), ...fetchArgs], opts: { cwd: workspaceDir, env: fetchEnv(gitEnv), timeoutMs: timeoutMs() } };
              }
            }
          }
          // #803: the complete error, for the worker log (the refusal goes to the agent).
          if (res.status !== 0) {
            res = { ...res, stderr: redactToken(res.stderr || '', token) };
            log?.warn?.(`${label}: ${h.refs ? `unfiltered fetch of ${h.refs.join(', ')}` : `hydrating ${h.oids.length} missing blob(s)`} failed — ${gitStderrText(res)} (exit ${res.status ?? 'null'})`);
          }
        } else res = yield s.value;
        s = gen.next(res);
      }
      why = s.value;
    }
    if (why) {
      log?.warn?.(`${label}: push refused — ${why}`);
      return { push: { status: 1, stdout: '', stderr: `git (nano): push refused — ${why}\n`, refused: why }, gitEnv, token, pushFailureToken: token, pushFailureTimeout: 0 };
    }
  }
  // Receive-pack discovery runs through this generator's driver (abortable, async on the broker
  // path) and within the caller's remaining budget.
  const packArgs = verb === 'push' ? [yield* hostReceivePackArgSteps({ cwd: workspaceDir, env: gitEnv, pushArgs, stepTimeoutMs: timeoutMs })] : verb === 'fetch' ? [...HOST_FETCH_ARGS] : [];
  if (verb === 'push') gitEnv = pushEnvForReceivePack(gitEnv, packArgs[0]);
  const pushTimeout = timeoutMs();
  let push = yield { args: [...credArgs(gitEnv), verb, ...packArgs, ...pushArgs], opts: { cwd: workspaceDir, env: gitEnv, timeoutMs: pushTimeout } };
  let pushFailureToken = token;
  let pushFailureTimeout = pushTimeout;
  if (push.status !== 0 && credentialSource === 'gh-cache' && isGitAuthFailure(describeGitFailure('git push', push, { token, timeoutMs: pushTimeout }))) {
    const fresh = recoverGhTokenAfterAuthFailure(token, { budgetMs: timeoutMs() });
    if (fresh) {
      log?.info?.(`${label}: git push auth failed — the cached gh token may be stale; re-read it (${describeGhAuthToken(ghAuthTokenInfo())}) and retrying the push once`);
      // Issue #518: a caller whose credential helper reads the token from a 0600 file rebinds it
      // there, so the token never enters the push child's environment (/proc/<pid>/environ).
      const retryEnv = freshTokenEnv(gitEnv, fresh, { rebindToken, workspaceDir });
      const retryTimeout = timeoutMs();
      const retry = yield { args: [...credArgs(retryEnv), verb, ...packArgs, ...pushArgs], opts: { cwd: workspaceDir, env: retryEnv, timeoutMs: retryTimeout } };
      gitEnv = retryEnv;
      token = fresh;
      push = retry;
      if (retry.status !== 0) {
        pushFailureToken = fresh;
        pushFailureTimeout = retryTimeout;
        log?.warn?.(`${label}: push still failed with the fresh gh token — ${oneLineLog(describeGitFailure('git push', retry, { token: fresh, timeoutMs: retryTimeout }))}`);
      }
    }
  }
  return { push, gitEnv, token, pushFailureToken, pushFailureTimeout };
}


/** `git@host:path` / `ssh://…` — the clone authenticated through the host's SSH setup. */

/**
 * #438: the broker's protected set — base names (provisioned, envelope base, baseRef) plus
 * main/master, ALWAYS kept, even when one of them is also the working branch (a job working on
 * `main` must not get a brokered mid-job push to it; finalizeGit's own policy handles that).
 */
export function brokeredAgentPush(opts) {
  const key = opts?.workspaceDir || '';
  const prev = brokerPushQueues.get(key) || Promise.resolve();
  const run = prev.catch(() => {}).then(() => brokeredAgentPushOnce(opts));
  const tail = run.catch(() => {});
  brokerPushQueues.set(key, tail);
  tail.then(() => { if (brokerPushQueues.get(key) === tail) brokerPushQueues.delete(key); });
  return run;
}
// Issue #449 / PR 440 operator decision: the brokered push behaves EXACTLY like the agent's own
// `git push` — the agent's argv runs unchanged in the job worktree, so git itself resolves the
// remote, refspecs, upstream (-u), leases, --dry-run and --porcelain, and updates the tracking refs.
// The broker only (a) keeps the credential on the host and (b) pins WHERE the credentialed
// connection goes: every raw URL of the destination is rewritten (`url.<target>.insteadOf` /
// `pushInsteadOf` = the raw URL, the longest possible match) to the validated repo's URL carrying a
// per-push nonce username, at which the transport/proxy/TLS config is pinned.
export async function brokeredAgentPushOnce({ protectedBranches = null, verb = 'push', pushArgs, signal, trackingRemote = 'origin', remote = null, rawUrls = null, workspaceDir, gitEnv, token, credentialSource, repo = null, transport = 'https', logger = null, label = 'brokered git push', timeoutMs = 300_000, secretValues = [], trustedTips = null, baseBranch = null, noHaves = false, onFetchedTips = null, _runner = null, _remoteUrl = null, _hostCa = null }) {
  const runner = _runner || ((args, opts) => runGitAsyncForPush(args, { ...opts, signal }));
  const baseEnv = gitEnv || process.env;
  const refuse = (m) => ({ status: 1, stdout: '', stderr: `git (nano broker): refused — ${m}\n` });
  // Local helper git (config audits) runs credential-free with hooks and executable repo config off.
  const localEnv = brokerPushEnv(baseEnv);
  for (const k of ['GIT_TOKEN', 'GIT_ASKPASS', 'SSH_ASKPASS', 'GH_TOKEN', 'GITHUB_TOKEN']) delete localEnv[k];
  const localGit = (args) => runGit(args, { cwd: workspaceDir, env: localEnv, timeoutMs: 5000 });
  const dest = remote ?? trackingRemote ?? 'origin'; { const why = workspaceGitStoreRefusal(workspaceDir); if (why) return refuse(why); } // #505 r10: before any config read
  let url = _remoteUrl;
  if (!url) {
    if (!repo || !/^[\w.-]+\/[\w.-]+$/.test(repo)) return refuse('no validated repository to push to');
    // SSH-provisioned clones (no token) keep their approved SSH transport; otherwise HTTPS with a
    // per-push nonce username (the target of the per-URL config pins).
    url = transport === 'ssh' ? `git@github.com:${repo}.git` : `https://nano-${randomBytes(8).toString('hex')}@github.com/${repo}.git`;
  }
  let raws = Array.isArray(rawUrls) ? rawUrls.filter((u) => typeof u === 'string' && u) : null;
  if (!raws) {
    if (trackingRemote) {
      const get = (k) => { const r = localGit(['config', '--get-all', `remote.${trackingRemote}.${k}`]); return r.status === 0 ? String(r.stdout).split('\n').map((u) => u.trim()).filter(Boolean) : []; };
      raws = [...get('url'), ...get('pushurl')];
    } else raws = [dest];
  }
  if (!raws.length) return refuse(`remote '${dest}' has no URL`);
  // A remote helper (`remote.<n>.vcs`) would run a host program with the credential.
  // A receive-pack override is multi-valued (git uses the FIRST, i.e. the repo's), so refuse it.
  if (trackingRemote && localGit(['config', '--get', `remote.${trackingRemote}.vcs`]).status === 0) return refuse(`remote '${trackingRemote}' sets a remote helper (vcs); not available through the broker`);
  if (trackingRemote && protectedBranches?.length && ((m) => m.status === 0 ? String(m.stdout).trim() !== 'false' : m.status !== 1)(localGit(['config', '--type=bool', '--get', `remote.${trackingRemote}.mirror`]))) return refuse(`remote '${trackingRemote}' sets mirror; a mirror push could delete protected branches`); // #523: pre-push never sees mirror deletions; only mirror=false passes (an unreadable value fails closed)
  { const why = brokerRemoteConfigRefusal(localGit, { verb, trackingRemote, dest }); if (why) return refuse(why); }
  // Refuse when agent-writable config carries a rewrite EQUAL to a URL we pin (equal-length
  // rewrites keep the first one read, i.e. the repo's, over our pin).
  {
    const lr = localGit(['config', '--show-scope', '--get-regexp', '^url\\..*\\.(push)?insteadof$']);
    // Fail closed on an incomplete audit (exit 1 = no matches).
    if (lr.status !== 0 && !(lr.status === 1 && !String(lr.stdout || '').trim())) return refuse('could not audit repository URL rewrites');
    const bad = [...new Set([url, ...raws].flatMap((u) => agentUrlRewritesFor(u, lr.stdout)))];
    if (bad.length) return refuse(`repository config rewrites the push URL (${bad.join(', ')}); remove it`);
  }
  // Client certificate/key settings can't be pinned empty (GnuTLS git fails on `''`, issue #461),
  // so refuse a workspace that sets any instead of letting the credentialed push use them.
  {
    const cr = localGit(['config', '--name-only', '--get-regexp', CLIENT_CERT_CONFIG_RE]);
    if (cr.status !== 0 && !(cr.status === 1 && !String(cr.stdout || '').trim())) return refuse('could not audit client certificate settings');
    const bad = agentClientCertConfig(cr.stdout);
    if (bad.length) return refuse(`repository config sets a client certificate (${bad.join(', ')}); remove it`);
  }
  // A URL destination: git resolves a configured remote NAMED like it first. Refuse such a remote.
  if (!trackingRemote || /^[^/@:]+@[^/:]+:/.test(url)) {
    const rr = localGit(['config', '--name-only', '--get-regexp', '^remote\\.']);
    if (rr.status !== 0 && !(rr.status === 1 && !String(rr.stdout || '').trim())) return refuse('could not audit repository remotes');
    const names = new Set([url, trackingRemote ? null : dest].filter(Boolean).map((u) => u.toLowerCase()));
    const clash = String(rr.stdout || '').split('\n').some((k) => { const m = /^remote\.(.+)\.[^.]+$/s.exec(k.trim()); return m && names.has(m[1].toLowerCase()); });
    if (clash) return refuse('a configured remote is named like the push URL; remove it');
  }
  const ca = _hostCa || (url.startsWith('https://') ? hostGitHttp(url, baseEnv) : {});
  const pins = [...brokerPushUrlConfig(url, ca), ...(verb === 'fetch' ? [['fetch.all', 'false']] : []), ...(verb === 'fetch' && noHaves ? [[...NO_HAVES_CONFIG]] : [])]; // #505 r4: no fan-out to other remotes; #803: blob-id fetches
  for (const raw of raws) if (raw !== url) pins.push([`url.${url}.insteadOf`, raw], [`url.${url}.pushInsteadOf`, raw]);
  if (trackingRemote) pins.push([`remote.${trackingRemote}.proxy`, ca.hostProxy || '']);
  if (trackingRemote && protectedBranches?.length) pins.push([`remote.${trackingRemote}.mirror`, 'false']); // #523: pin the audited mirror=false so a later config change can't enable it
  // Issue #472: hand the token out through a credential helper scoped to the validated repo path
  // (protocol + host + path), never through a URL-username-gated askpass: git 2.56 drops the
  // nonce user from the URL it passes send-pack, so the receive-pack POST asks a bare
  // `Username for 'https://github.com'` that no prompt gate can safely answer. Any other repo,
  // host or protocol (e.g. a URL added to repo config after the audit) gets no credential.
  let credDir = null;
  let credEnv = null;
  let credTokenFile = null;
  const credScope = /^https?:\/\//.test(url) ? brokerCredentialScope(url) : null;
  if (credScope) {
    try {
      credDir = mkdtempSync(join(tmpdir(), 'nano-cred-'));
      const helper = join(credDir, 'cred.cjs');
      writeFileSync(helper, brokerCredentialHelperScript(), { mode: 0o600 });
      // The askpass is a loud refuser, so nothing outside the helper's scope can prompt a token
      // (and pushWithAuthRecovery's anonymous recovery never mints an unscoped askpass).
      const refuser = join(credDir, 'askpass.sh');
      writeFileSync(refuser, '#!/bin/sh\necho "nano askpass: refused prompt \\"$1\\" (brokered pushes get the token only from the repo-scoped credential helper)" >&2\nexit 1\n', { mode: 0o700 });
      const q = (v) => `'${String(v).replace(/'/g, `'\\''`)}'`;
      pins.push(...brokerCredentialConfig(credScope, `!${q(process.execPath)} ${q(helper)}`));
      // Issue #518: the token goes to the helper through a 0600 file, never the push child's env
      // (same-UID code could read it from /proc/<pid>/environ while the push runs).
      credTokenFile = join(credDir, 'token');
      writeFileSync(credTokenFile, token || '', { mode: 0o600 });
      credEnv = { GIT_ASKPASS: refuser, NANO_CRED_SCOPE: JSON.stringify(credScope), NANO_CRED_TOKEN_FILE: credTokenFile };
    } catch (e) {
      if (credDir) try { rmSync(credDir, { recursive: true, force: true }); } catch { /* best effort */ }
      return refuse(`could not install the scoped credential helper (${e?.message || e})`);
    }
  }
  let guardDir = null; let guard = null; // issue #523: exact protected-branch guard (pre-push hook)
  // #439: the scan's coverage file binds its verdict to the objects git sends (checked by the hook).
  const scanOn = verb === 'push' && pushSecretScanEnabled(process.env); // the same switch the scan reads
  let coverageFile = null;
  try { if (protectedBranches?.length || scanOn) { guardDir = mkdtempSync(join(tmpdir(), 'nano-guard-')); coverageFile = scanOn ? join(guardDir, 'scan-coverage.json') : null; guard = installProtectedRefGuard(guardDir, protectedBranches, process.execPath, { coverageFile }); } } catch (e) { for (const d of [guardDir, credDir]) if (d) try { rmSync(d, { recursive: true, force: true }); } catch { /* best effort */ } return refuse(`could not install the protected-branch guard (${e?.message || e})`); }
  const pushEnv = { ...brokerPushEnv(baseEnv, [...pins, ...(guard?.pins || [])]), ...(guard?.env || {}) };
  if (credScope) {
    Object.assign(pushEnv, credEnv);
    delete pushEnv.SSH_ASKPASS;
    delete pushEnv.NANO_ASKPASS_ONLY;
    delete pushEnv.GIT_TOKEN; // issue #518: the helper reads NANO_CRED_TOKEN_FILE instead
  }
  try { scrubPushChildEnv(pushEnv, token, { privateDir: credDir }); } catch (e) {
    for (const d of [credDir, guardDir]) if (d) try { rmSync(d, { recursive: true, force: true }); } catch { /* best effort */ }
    return refuse(`could not isolate token-bearing push config (${e?.message || e})`);
  }
  // SSH has no askpass nonce: git re-resolves the remote from agent-writable config at push time,
  // so gate the CONNECTION itself — the ssh command only connects for receive-pack of the validated
  // repo (sshPushGateAllows), whatever URL the config names by then.
  let gateDir = null;
  const sshRepo = /^git@github\.com:(.+?)(?:\.git)?$/.exec(url)?.[1];
  if (sshRepo) {
    try {
      gateDir = mkdtempSync(join(tmpdir(), 'nano-sshgate-'));
      const gate = join(gateDir, 'gate.cjs');
      writeFileSync(gate, sshPushGateScript(), { mode: 0o600 });
      const q = (v) => `'${String(v).replace(/'/g, `'\\''`)}'`;
      const n = Object.keys(pushEnv).filter((k) => /^GIT_CONFIG_KEY_\d+$/.test(k)).length;
      pushEnv[`GIT_CONFIG_KEY_${n}`] = 'core.sshCommand';
      pushEnv[`GIT_CONFIG_VALUE_${n}`] = `${q(process.execPath)} ${q(gate)}`;
      pushEnv.GIT_CONFIG_COUNT = String(n + 1);
      pushEnv.GIT_SSH_VARIANT = 'ssh';
      Object.assign(pushEnv, { NANO_SSH_ONLY_REPO: sshRepo, NANO_SSH_GATE_SERVICE: verb === 'fetch' ? 'git-upload-pack' : 'git-receive-pack' }); // #505: fetch needs upload-pack
    } catch (e) {
      for (const d of [gateDir, credDir, guardDir]) if (d) try { rmSync(d, { recursive: true, force: true }); } catch { /* best effort */ }
      return refuse(`could not install the ssh destination gate (${e?.message || e})`);
    }
  }
  const fetchIso = verb === 'fetch' ? prepareIsolatedFetch(localGit, pushArgs, { workTree: workspaceDir }) : null; // #505 r5: FETCH_HEAD lands in a private git dir
  try {
    if (fetchIso?.refuse) return refuse(fetchIso.refuse); else if (fetchIso?.env) Object.assign(pushEnv, fetchIso.env);
    // A transport retry reuses any credential the first attempt's auth recovery refreshed, so it
    // never re-pushes with the known-stale token (nor re-reads gh auth for it).
    // #439: scan once per brokered push (a transport retry reuses the verdict). The scan runs as
    // steps of the push generator, so runPushAsync drives it off the event loop with `signal`.
    // Only a CLEAN verdict (null) is reused: a refusal (e.g. a transiently failed hydrate fetch)
    // is never cached, so a retry scans — and hydrates — again (issue #715).
    let scanned; // undefined = no clean scan yet
    const pushScan = () => (scanned === null ? null : (function* () {
      const v = yield* scanPushForSecretsSteps({ workspaceDir, gitEnv: baseEnv, pushArgs, trustedTips, baseBranch, pushRemote: trackingRemote, timeoutMs: () => timeoutMs, onCoverage: coverageFile ? (c) => writeFileSync(coverageFile, JSON.stringify(c), { mode: 0o600 }) : null, secretValues: [token, ...(typeof secretValues === 'function' ? secretValues() : secretValues || [])] });
      if (v == null) scanned = null;
      return v;
    })());
    let anyFetchFailed = false; // #549: a failed attempt (even one a retry hid) may have imported refs
    const attempt = (env = pushEnv, tok = token) => runPushAsync(pushWithAuthRecovery({
      pushArgs, workspaceDir, gitEnv: env, token: tok, credentialSource, verb,
      rebindToken: credTokenFile ? (fresh) => { writeFileSync(credTokenFile, fresh, { mode: 0o600 }); return true; } : null,
      timeoutMs: () => timeoutMs, log: logger, label, prePushCheck: pushScan,
      hydrateRemote: trackingRemote || dest, hydrateRefusal: () => hydrateStoreRefusal(workspaceDir) || brokerRemoteConfigRefusal(localGit, { verb: 'fetch', trackingRemote, dest }),
    }), (args, opts) => (opts?.scan ? runGitAsyncForPush(args, { ...opts, signal }) : Promise.resolve(runner(args, opts)).then((r) => { if (verb === 'fetch' && r?.status !== 0) anyFetchFailed = true; return r; })));
    let outcome = await attempt();
    // Issue #472: a transport disconnect ("remote end hung up", sideband/EOF/reset) is transient;
    // retry ONCE so the agent's own push (and its `gh pr create`) does not fail on a blip.
    if (outcome.push.status !== 0 && !signal?.aborted && isTransientPushDisconnect(outcome.push, outcome.pushFailureToken ?? token)) {
      logger?.warn?.(`${label}: push failed with a transport disconnect (${brokeredPushFailureSummary(outcome.push, [token, outcome.pushFailureToken])}); retrying once`);
      const first = outcome;
      outcome = await attempt(first.gitEnv || pushEnv, first.token ?? token);
      if (outcome.pushFailureToken == null) outcome.pushFailureToken = first.pushFailureToken;
    }
    if (outcome.push.status !== 0) logger?.warn?.(`${label}: push FAILED — ${brokeredPushFailureSummary(outcome.push, [token, outcome.token, outcome.pushFailureToken])}`);
    return fetchIso?.privDir ? publishFetchResult(fetchIso, anyFetchFailed ? { ...outcome.push, anyAttemptFailed: true } : outcome.push, (m) => logger?.warn?.(`${label}: ${m}`), onFetchedTips) : outcome.push;
  } finally {
    cleanupIsolatedFetch(fetchIso); // FIRST: never leaves the private git dir behind
    for (const d of [gateDir, credDir, guardDir]) if (d) try { rmSync(d, { recursive: true, force: true }); } catch { /* best effort */ }
  }
}

// #481 r7: every host-side fetch finalization runs writes FETCH_HEAD into a PRIVATE git dir
// (prepareIsolatedFetch) — never the harness-controlled .git/FETCH_HEAD, which a symlink could
// point at any worker-writable file. The fetched objects still land in the shared store; the
// fetched tip is read from the private FETCH_HEAD and returned as `sha`. A refused isolation
// fails the fetch (closed), never falls back to the shared FETCH_HEAD.
export function isolatedHostFetch(git, args, { cwd, env, timeoutMs }) {
  // One deadline for the probes AND the fetch (lease safety): each call gets only what remains.
  const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : 0;
  const left = () => (deadline ? Math.max(0, deadline - Date.now()) : timeoutMs);
  const expired = () => ({ status: 1, stdout: '', stderr: 'error: isolated fetch deadline expired\n' });
  const localGit = (a) => { const t = left(); return deadline && t <= 0 ? expired() : git(a, { cwd, env, timeoutMs: t }); };
  const iso = prepareIsolatedFetch(localGit, args, { workTree: cwd });
  try {
    if (iso?.refuse) return { status: 1, stdout: '', stderr: `error: isolated fetch refused: ${iso.refuse}\n`, sha: null };
    const t = left();
    if (deadline && t <= 0) return { ...expired(), sha: null };
    const r = git(args, { cwd, env: { ...(env || process.env), ...iso.env }, timeoutMs: t });
    let sha = null;
    if (r?.status === 0) {
      const m = /^([0-9a-f]{40,64})\b/i.exec(readRegularFileNoFollow(join(iso.privDir, 'FETCH_HEAD')) || '');
      sha = m ? m[1].toLowerCase() : null;
    }
    return { ...r, sha };
  } finally { cleanupIsolatedFetch(iso); }
}

/**
 * @param {Record<string, any>} [opts]
 */
export function finalizeGit({ workspaceDir, gitEnv, startSha, workingBranch, baseBranch: effectiveBase, baseCloneSha = null, baseBaselineUnknown = false, hasPrBranch, envelope, token, logger = null, corr = '', budgetMs = 0, provisioned = false, keepRuns = false, credentialSource = null, _runGit = null, _pushGit = null, _reconcilePr = null, _postAttribution = null, prCreateAttempt = null, agentReport = null, agentHarnessOk = true, _openPr = null, secretValues = [], runId = null, provenanceUnverified = false, importedTips = null, supersededDir = null }) {
  // Issue #684: pin repo-controlled program config for every host git call below.
  gitEnv = hostGitEnv(gitEnv || process.env);
  // Issue #684: a remote helper on origin runs a program no pack override stops — never contact it.
  const opTimeoutMs = 120_000; // matches runGit's default; surfaced in a timeout reason
  const netDeadline = budgetMs > 0 ? Date.now() + Math.floor(budgetMs * 0.8) : 0;
  const netTimeoutMs = () => (netDeadline ? Math.min(opTimeoutMs, Math.max(1, netDeadline - Date.now())) : opTimeoutMs);
  const remoteRefusal = hostRemoteRefusal((a) => runGit(a, { cwd: workspaceDir, env: gitEnv, timeoutMs: Math.min(10_000, netTimeoutMs()) }));
  // Issue #719: the agent's config must not choose the proxy or switch certificate checks off.
  if (!remoteRefusal) gitEnv = appendGitConfigEnv(gitEnv, routePins(originUrls(ORIGIN_URL_ARGS.map((a) => runGit(a, { cwd: workspaceDir, env: gitEnv, timeoutMs: Math.min(10_000, netTimeoutMs()) }))), gitEnv));
  const log = logger || getLogger(); // route observability through the injected logger (tests) or the host logger
  let fetchedBaseSha = null; // #481: the base tip the pre-push fetch resolved (FETCH_HEAD), excluded from recovered-PR commits
  // Test-only seam: the late remote-reachability FILTER scans (movedStray /
  // unpushedBranchCommits / final stranded) AND the remote-tip VERIFICATION calls
  // (ls-remote / fetch / merge-base in the pushFailed path) are routed through
  // `lateScanGit` so a deterministic test can force ONE of them to fail (a timeout /
  // corrupt object DB / deleted remote ref in production) while the earlier enumeration
  // scans still succeed — otherwise these `--not --remotes` filters and the verification
  // probes cannot be made to fail deterministically. Defaults to the module `runGit`, so
  // production behaviour is unchanged.
  const lateScanGit = _runGit || runGit;
  // Test-only seam for the branch PUSH itself (the initial push AND the single
  // post-auth-failure retry). Routed separately from `lateScanGit` so a
  // hermetic test can drive the central push-recovery branches — changed-token
  // retry success, the unchanged-token guard, the credential-source gate, and
  // retry-still-fails — without a live remote, while the local enumeration and
  // late remote-reachability scans keep their own runner (Copilot review on
  // #293). Defaults to the module `runGit`, so production behaviour is unchanged.
  const pushGit = _pushGit || runGit;
  const reconcilePr = _reconcilePr || reconcileAgentPr;
  const postAttribution = _postAttribution || postAgentAttribution;
  const cs = corr ? ` [${corr}]` : ''; // #229 cross-channel correlation suffix
  const out = { branch: workingBranch, baseSha: startSha || null, headSha: null, commits: [], pushed: false, remote: null, pr: null };
  // The credential this finalize was HANDED. The push auth-failure recovery below
  // may rotate `token` to a freshly re-read gh credential mid-finalize; capturing
  // the original lets the return expose `rotatedToken` so the CALLER can propagate
  // the rotation to subsystems that captured the pre-rotation credential — notably
  // the WIP-checkpoint cleanup, whose `discardAfterAck()` would otherwise push a
  // ref deletion with the already-rejected token (Copilot review on #293).
  const originalToken = token;

  // Bound EVERY finalize git op against ONE shared deadline derived from the recovery
  // window (budgetMs) — the LOCAL graph scans below AND the sequential NETWORK ops
  // later. Each runs via spawnSync, which BLOCKS the event loop so the worker's
  // lock-heartbeat fiber cannot fire while it is in flight; on a very large repository
  // an unbounded local rev-list could itself burn up to the full 120s per scan before
  // the network phase even starts, letting the recovery window lapse and the broker
  // reactivate this same job mid-finalization (suppressed advisory 4670). Establish the
  // deadline BEFORE the very first git call (the `remote`/`HEAD`/commit-enumeration
  // scans here, not only the branch scans below) and draw each op's remaining slice
  // from it so their CUMULATIVE wall-time — including the later FETCH_HEAD/merge-base
  // checks — stays inside the lease (thread 4670). Enforce it STRICTLY with NO per-op
  // floor (a floor let N sequential ops each claim a minimum slice past the deadline —
  // thread 4672); clamp only to the per-op default and a 1ms minimum so a
  // near/over-exhausted budget makes the op fail-fast (spawnSync treats 0/absent as "no
  // timeout") rather than block past the window. Without a budget (direct callers /
  // unit tests) keep the full per-op timeout — behaviour-neutral (thread 4754).
  // opTimeoutMs / netDeadline / netTimeoutMs are established at the top of finalizeGit (issue #684:
  // before the remote-helper audit, so its time counts against the same lease budget).

  // Track whether any CRITICAL commit-enumeration scan did NOT complete. A rev-list
  // that fails (nonzero exit — a timeout on a huge/stuck graph, a corrupt object DB)
  // yields an EMPTY list, which is indistinguishable from a genuine "no new commits".
  // Trusting that empty result is unsafe: it lets the push gate skip BOTH the push and
  // its preservation path when the harness really did commit, and lets the promotion
  // overwrite a real recovery list with [] so a rejected push carries no stranded SHAs.
  // Treat an incomplete scan as a hard, PRESERVED finalization failure instead (thread
  // 4710); the check below the scans acts on this flag.
  let scanFailed = false, scanFailedReason = '';
  const noteScanFail = (label, r) => { if (!scanFailed) { scanFailed = true; scanFailedReason = `${label} exited ${r.status ?? 'null'}${r.signal ? ` (signal ${r.signal})` : ''}`; } };

  const rem = runGit(['remote', 'get-url', 'origin'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
  if (rem.status === 0) out.remote = redactToken(rem.stdout.trim(), token);
  const headNow = runGit(['rev-parse', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
  out.headSha = headNow.status === 0 ? ((headNow.stdout || '').trim() || null) : null;
  if (startSha) {
    const log = runGit(['rev-list', `${startSha}..HEAD`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    if (log.status === 0) out.commits = log.stdout.trim().split('\n').filter(Boolean);
    else noteScanFail('rev-list startSha..HEAD', log);
  } else if (out.headSha) {
    // Empty-repo case: provisionRepo found no initial commit (unborn branch), so
    // there is no base to diff against — every commit now on HEAD is new. Without
    // this, a harness that makes the repo's first commit would enumerate as "0
    // commits" and the branch would never be pushed.
    const log = runGit(['rev-list', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    if (log.status === 0) out.commits = log.stdout.trim().split('\n').filter(Boolean);
    else noteScanFail('rev-list HEAD', log);
  }

  // No commit exists anywhere yet: provisionRepo recorded no base (`startSha` empty)
  // AND HEAD does not resolve (an unborn work branch on an empty clone). The work-ref
  // `refs/heads/<workingBranch>` therefore has no object, so the branch-anchored scans
  // below must NOT reference it (doing so is a hard rev-list error that would falsely
  // trip `scanFailed` → a spurious `pushFailed` + leaked workspace for a no-op agent,
  // thread 4787).
  const noCommitYet = !startSha && !out.headSha;

  // Commits made on ANY local branch that are not yet on a remote, EXCLUDING the
  // work branch we intend to push. `startSha..HEAD` (out.commits) misses work the
  // harness committed while HEAD was checked out on a DIFFERENT branch and then
  // returned HEAD to the (unmodified) work branch — HEAD is back at startSha, so
  // out.commits is empty, yet those commits are real and would be reaped with the
  // throwaway workspace (issue #231 silent work-loss, thread 4604). Anchoring on
  // `--branches --not --remotes refs/heads/<workingBranch>` enumerates exactly the
  // abandoned strays: reachable from some local branch, not yet on any remote, and
  // not carried by the branch we are about to push.
  let offBranchStray = [];
  let stashInternal = new Set();
  let stashEntries = [];
  if (workingBranch && coerceBool(envelope.branch?.push, true)) {
    // An unborn work branch (an empty clone where the harness made NO first commit)
    // has no `refs/heads/<workingBranch>` object, so feeding it to rev-list is a hard
    // error (exit 128) that spuriously trips `scanFailed` → a false `pushFailed` and a
    // leaked workspace for a genuine no-op agent (thread 4787). When there is no commit
    // anywhere (no `startSha` AND no resolvable HEAD), omit the unresolvable work-ref
    // exclusion — `--branches --not --remotes` alone exits 0/empty on an empty repo, so
    // a real off-branch stray is still detected while the no-op case stays clean.
    const strayArgs = noCommitYet
      ? ['rev-list', '--branches', '--not', '--remotes']
      : ['rev-list', '--branches', '--not', '--remotes', `refs/heads/${workingBranch}`];
    const stray = runGit(strayArgs, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    if (stray.status === 0) offBranchStray = stray.stdout.trim().split('\n').filter(Boolean);
    else noteScanFail('rev-list --branches --not --remotes', stray);

    // The `--branches` walk above misses a commit that sits on NO branch at all: a
    // harness that DETACHES HEAD, commits, then checks the work branch back out (or
    // deletes the temp branch) leaves that commit reachable ONLY via the reflog. It
    // is absent from BOTH out.commits (startSha..HEAD — HEAD is back on the work
    // branch) AND offBranchStray (no branch points at it), so the push gate below
    // would see "no strays", skip preservation, and the run-dir reaper would destroy
    // the only copy of that commit (advisory: detached/reflog commit scan gap). Walk
    // the reflog for reachable-but-unpushed commits that the work-branch push would
    // NOT publish and fold them into the stray set, so they gate preservation and land
    // in strandedCommits exactly like an off-branch stray. Fail CLOSED on a scan error
    // (preserve) as with every other enumeration above.
    // Issue #787: the reflog walk includes refs/stash; a stash entry's own commit and its
    // index/untracked parents are not stranded work. Its first parent may be, so it stays.
    const stashGit = (args) => runGit(args, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    const stashes = listStashEntries(stashGit);
    if (!stashes.ok) noteScanFail('log -g refs/stash', { status: 1, stderr: 'stash scan failed' });
    stashInternal = stashInternalCommits(stashes.entries);
    stashEntries = stashes.entries;
    const reflogArgs = noCommitYet
      ? ['rev-list', '--reflog', '--not', '--remotes']
      : ['rev-list', '--reflog', '--not', '--remotes', `refs/heads/${workingBranch}`];
    const reflog = runGit(reflogArgs, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    if (reflog.status === 0) {
      const reflogStray = reflog.stdout.trim().split('\n').filter(Boolean).filter((c) => !stashInternal.has(c));
      if (reflogStray.length) offBranchStray = [...new Set([...offBranchStray, ...reflogStray])];
    } else noteScanFail('rev-list --reflog --not --remotes', reflog);
  }

  // Commits the work branch ITSELF carries, anchored on refs/heads/<workingBranch>
  // rather than the final HEAD. The harness may commit on the work branch and then
  // move HEAD back to the base (or detach), leaving `startSha..HEAD` (out.commits)
  // empty even though the work branch legitimately carries pushable commits. Without
  // counting them the push gate below (out.commits || offBranchStray) would be false
  // and finalizeGit would skip BOTH the push and the preservation path, letting the
  // finally-cleanup reap the only copy of the work (thread 4601).
  let branchCommits = [];
  if (workingBranch && !noCommitYet) {
    const range = startSha ? `${startSha}..refs/heads/${workingBranch}` : `refs/heads/${workingBranch}`;
    const bl = runGit(['rev-list', range], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    if (bl.status === 0) branchCommits = bl.stdout.trim().split('\n').filter(Boolean);
    else noteScanFail('rev-list startSha..refs/heads/<branch>', bl);
  }

  // Issue #673: the harness rebased on a scratch branch / detached HEAD and left the
  // work branch behind. When exactly one stray tip is an unambiguous rebase (or
  // fast-forward) of the work branch, adopt it instead of refusing the push.
  let adoptLeaseSha = null;
  // No push below may overwrite a base branch, so neither lease (adoption, supersession) is taken on one.
  const mayLease = !brokerProtectedBranches({ baseBranch: effectiveBase }, envelope).includes(workingBranch);
  const inspectWork = (strays) => inspectWorkBranch({ git: (args) => runGit(args, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() }), workingBranch, startSha, strays });
  if (workingBranch && !noCommitYet && !scanFailed && offBranchStray.length > 0 && coerceBool(envelope.branch?.push, true)) {
    // Credential-free, hook-free runner: the workspace is agent-writable (see adoptionGitEnv).
    const adoptEnv = adoptionGitEnv(gitEnv);
    const git = (args) => runGit(args, { cwd: workspaceDir, env: adoptEnv, timeoutMs: netTimeoutMs() });
    const tryAdopt = (strays) => adoptRebasedStray({ workspaceDir, workingBranch, baseBranch: String(effectiveBase || envelope.branch?.base || ''), strays, git });
    let adopt = tryAdopt(offBranchStray);
    if (!adopt.adopted) {
      // #805: commits replaced on the work branch itself must not make the stray tip ambiguous.
      const seen = inspectWork(offBranchStray);
      const rest = seen.hasOwnCommits ? offBranchStray.filter((c) => !seen.history.has(c)) : offBranchStray;
      if (rest.length && rest.length < offBranchStray.length) adopt = tryAdopt(rest);
    }
    if (adopt.adopted) {
      adoptLeaseSha = mayLease ? adopt.leaseSha : null;
      out.adoptedStray = { from: adopt.from, to: adopt.to, kind: adopt.kind, forced: !!adoptLeaseSha };
      log.warn?.(`finalizeGit${cs}: the harness left ${adopt.kind === 'rebase' ? 'a rebase' : 'commits'} of '${workingBranch}' off the branch — moved '${workingBranch}' ${adopt.from.slice(0, 12)} -> ${adopt.to.slice(0, 12)} (${adopt.kind})${adoptLeaseSha ? ', pushing with --force-with-lease' : ''}`);
      // Re-scan: the superseded pre-rebase commits (reachable from the old tip) are not strays.
      const rescan = (extra) => runGit(['rev-list', extra, '--not', '--remotes', `refs/heads/${workingBranch}`, adopt.from], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
      const b = rescan('--branches'); const r = rescan('--reflog');
      if (b.status === 0 && r.status === 0) offBranchStray = [...new Set([...b.stdout.trim().split('\n'), ...r.stdout.trim().split('\n')].filter(Boolean))].filter((c) => !stashInternal.has(c));
      else noteScanFail('rev-list (after adopting a rebase)', b.status === 0 ? r : b);
      const range = startSha ? `${startSha}..refs/heads/${workingBranch}` : `refs/heads/${workingBranch}`;
      const bl = runGit(['rev-list', range], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
      if (bl.status === 0) branchCommits = bl.stdout.trim().split('\n').filter(Boolean);
      else noteScanFail('rev-list startSha..refs/heads/<branch> (after adopting a rebase)', bl);
      const hn = runGit(['rev-parse', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
      if (hn.status === 0) out.headSha = (hn.stdout || '').trim() || out.headSha;
      if (startSha) {
        const cl = runGit(['rev-list', `${startSha}..HEAD`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
        if (cl.status === 0) out.commits = cl.stdout.trim().split('\n').filter(Boolean);
      }
    } else {
      log.debug?.(`finalizeGit${cs}: not adopting stray commits for '${workingBranch}': ${adopt.reason}`);
    }
  }

  // Issue #805: commits the agent replaced on the work branch itself (amend, in-place rebase,
  // squash) are superseded, not stranded, as long as the branch ends with new commits of its own.
  let supersededCommits = [];
  let droppedFromBranch = 0; // strays that were on the work branch, which ends with nothing new
  let supersedeLeaseSha = null;
  if (workingBranch && !noCommitYet && !scanFailed && coerceBool(envelope.branch?.push, true) && (offBranchStray.length > 0 || branchCommits.length > 0)) {
    const seen = inspectWork(offBranchStray);
    if (!seen.ok) log.debug?.(`finalizeGit${cs}: could not read the history of '${workingBranch}' (HEAD off the branch, no reflog, or a failed scan); replaced commits count as stranded`);
    if (seen.hasOwnCommits) {
      supersededCommits = offBranchStray.filter((c) => seen.history.has(c));
      offBranchStray = offBranchStray.filter((c) => !seen.history.has(c));
      // The remote work branch holds commits this branch replaced: overwrite exactly that tip.
      if (!adoptLeaseSha && seen.leaseSha && mayLease) {
        supersedeLeaseSha = seen.leaseSha;
        supersededCommits = [...new Set([...supersededCommits, ...seen.replacedRemote])];
      }
    } else droppedFromBranch = seen.history.size;
    if (supersededCommits.length) out.supersededCommits = supersededCommits;
  }

  // Stash coverage is judged against the FINAL work ref, i.e. after a rebase adoption moved it.
  if (workingBranch && stashEntries.length && !noCommitYet) {
    const stashGit = (args) => runGit(args, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    const left = uncoveredStashes(stashGit, stashEntries, `refs/heads/${workingBranch}`);
    if (left.length) {
      out.leftoverStashes = left;
      log.warn?.(`finalizeGit${cs}: ${left.length} stash entr${left.length === 1 ? 'y holds' : 'ies hold'} changes not in '${workingBranch}' — keeping the workspace for recovery (${left.map((c) => c.slice(0, 12)).join(', ')})`);
    }
  }

  if (!workingBranch) {
    out.detached = true; // clone landed on a tag/sha ⇒ no branch to push
  } else if (coerceBool(envelope.branch?.push, true) && scanFailed) {
    // A critical commit-enumeration scan did NOT complete (see `scanFailed` above), so
    // the empty lists it produced cannot be trusted to mean "no commits". Refuse to
    // push on an incomplete graph and PRESERVE the workspace for recovery rather than
    // silently skipping the push (and reaping the only copy of the work) or promoting
    // an empty recovery list onto a rejected push (thread 4710).
    out.pushFailed = true;
    out.scanError = scanFailedReason;
    // Surface whatever SHAs the partial scans DID reveal as a best-effort recovery
    // handle; the preserved workspace keeps the full object DB for the rest.
    const partial = [...new Set([...out.commits, ...offBranchStray, ...branchCommits])];
    if (partial.length > 0) out.strandedCommits = partial;
    log.error?.(`finalizeGit${cs}: a git graph scan did not complete (${scanFailedReason}) — refusing to push '${workingBranch}' on an incomplete commit enumeration; preserving workspace for recovery (${partial.length} partial SHA(s) surfaced).`);
  } else if (coerceBool(envelope.branch?.push, true) && (out.commits.length > 0 || offBranchStray.length > 0 || branchCommits.length > 0)) {
    const pushTimeoutMs = opTimeoutMs; // the shared per-op cap, surfaced in a timeout reason
    // The finalization deadline (netDeadline / netTimeoutMs) was established at the top
    // of finalizeGit so it also bounded the local graph scans above; the sequential
    // NETWORK ops below (pre-push staleness fetch → push → ls-remote/ff verify) simply
    // keep drawing their remaining slice from that same shared deadline.
    // Verify HEAD is still on the branch we intend to push (issue #231). The
    // harness runs arbitrary code; if it checked out a DIFFERENT ref (e.g. the
    // base branch) and committed there, out.commits (startSha..HEAD) enumerates
    // those new commits but `git push origin <workingBranch>` would push the
    // UNTOUCHED work branch and report success — after which the workspace is
    // reaped and the real commits are lost. Treat a branch mismatch as a failed,
    // preserved result: surface the stranded SHAs, skip the misdirected push (and,
    // via pushFailed, the PR reconcile) so the recovery handle survives.
    // Read the current branch via `git symbolic-ref -q HEAD`, NOT
    // `git rev-parse --abbrev-ref HEAD`. When a TAG shares the work branch's name
    // (e.g. refs/tags/v1 alongside refs/heads/v1), `--abbrev-ref` disambiguates by
    // emitting the qualified 'heads/v1' form, so `currentBranch !== workingBranch`
    // spuriously reads as a branch mismatch and finalizeGit REFUSES to push a branch
    // HEAD never actually left (thread 4767). `symbolic-ref` returns the full,
    // unambiguous `refs/heads/<name>` and exits nonzero for a DETACHED HEAD, so the
    // detached case maps cleanly to '' (no 'HEAD' sentinel to special-case).
    const headBranchNow = runGit(['symbolic-ref', '-q', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    const rawHeadRef = headBranchNow.status === 0 ? ((headBranchNow.stdout || '').trim()) : '';
    const currentBranch = rawHeadRef.startsWith('refs/heads/') ? rawHeadRef.slice('refs/heads/'.length) : '';
    const movedOff = currentBranch !== workingBranch;
    // Commits pushing `workingBranch` would NOT publish — the harness made them off
    // the work branch: either HEAD moved away and committed there (out.commits =
    // startSha..HEAD, meaningful ONLY when movedOff) or they were left on another
    // local branch (offBranchStray). If ANY exist, pushing the work branch would
    // publish stale work and abandon them, so refuse + preserve. But a moved/detached
    // HEAD sitting at a commit that is ALREADY on the work branch is NOT stranded:
    // `git push origin <workingBranch>` publishes it. Excluding `branchCommits` from
    // the moved-HEAD set keeps a `git checkout --detach HEAD` (after committing on
    // the work branch) from falsely refusing an otherwise-pushable branch
    // (thread 4701). When HEAD merely moved off while ALL new commits are on the
    // work branch itself (no strays), `git push origin <workingBranch>` publishes
    // exactly those commits regardless of where HEAD points — that is the intended
    // output, so push it.
    const branchCommitSet = new Set(branchCommits);
    // Moved-HEAD strays: commits reachable from the current (moved-off) HEAD that
    // `git push origin <workingBranch>` would NOT publish. Exclude commits the work
    // branch already carries (branchCommitSet) AND commits already reachable from a
    // remote: if the harness fetched e.g. `origin/main` and left HEAD at that fetched
    // tip (or pushed the work branch before moving HEAD), `startSha..HEAD` holds
    // already-PUBLISHED commits that are NOT at risk — counting them would set a
    // false `pushFailed` and suppress PR reconciliation even though no local work is
    // stranded. Anchor on `--not --remotes refs/heads/<workingBranch>` exactly as the
    // off-branch scan above does, so only genuinely unpublished, off-work-branch
    // commits count (suppressed advisory 4714). Fall back to the plain filter only if
    // the rev-list itself errors.
    let movedStray = [];
    if (movedOff) {
      const range = startSha ? `${startSha}..HEAD` : 'HEAD';
      const ms = lateScanGit(['rev-list', range, '--not', '--remotes', `refs/heads/${workingBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
      if (ms.status === 0) {
        movedStray = ms.stdout.trim().split('\n').filter(Boolean);
      } else {
        // The filtered walk did NOT complete, so the unfiltered fallback below cannot
        // exclude commits already reachable from a remote — it may over-report LANDED
        // commits as stranded. Fail CLOSED: mark the scan incomplete (scanError) so the
        // recovery list is flagged best-effort, never presented as an EXACT strand set
        // (advisory: fail-closed on movedStray scan failure).
        noteScanFail('rev-list startSha..HEAD --not --remotes (movedStray)', ms);
        movedStray = out.commits.filter((c) => !branchCommitSet.has(c));
      }
    }
    const strays = [...new Set([...movedStray, ...offBranchStray])];
    if (strays.length > 0) {
      out.pushFailed = true;
      // Only the UNPUBLISHED work-branch commits are actually stranded. If the harness
      // already pushed the work branch, `branchCommits` (startSha..refs/heads/<branch>)
      // are reachable from origin/<workingBranch> and are safe — unioning them
      // wholesale would falsely report published commits as UNPUSHED, preserve the run
      // unnecessarily, suppress PR reconciliation, and inflate strandedOnBranch
      // (suppressed advisory 4748). Re-derive the branch portion excluding
      // remote-reachable commits, mirroring the off-branch scan; fall back to the raw
      // list only if the rev-list itself errors.
      let unpushedBranchCommits = branchCommits;
      if (branchCommits.length > 0) {
        const range = startSha ? `${startSha}..refs/heads/${workingBranch}` : `refs/heads/${workingBranch}`;
        const ub = lateScanGit(['rev-list', range, '--not', '--remotes'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
        if (ub.status === 0) unpushedBranchCommits = ub.stdout.trim().split('\n').filter(Boolean);
        // Fail CLOSED on a failed filter: this scan removes commits already reachable
        // from a remote, so its unfiltered fallback (`branchCommits`) can include a
        // PUBLISHED prefix. Mark the scan incomplete (scanError) so the resulting
        // strand list is flagged best-effort, not exact (advisory: fail-closed on the
        // unpushedBranchCommits scan failure).
        else noteScanFail('rev-list startSha..refs/heads/<branch> --not --remotes (unpushedBranchCommits)', ub);
      }
      // Union every at-risk source so recovery finds them all: the off-branch strays
      // AND the UNPUBLISHED work-branch commits we are refusing to push.
      out.strandedCommits = [...new Set([...strays, ...unpushedBranchCommits])];
      // Distinguish "HEAD moved to another ref" (actual = that ref) from "HEAD is
      // back on the work branch but commits were left on ANOTHER local branch"
      // (actual null + offBranch flag) so the completion note labels the stranded
      // ref correctly instead of rendering the null as '(detached)' (suppressed
      // advisory 8746). Carry the per-ref strand split (how many stranded commits
      // sit ON the work branch vs. elsewhere) so the completion log can attribute a
      // MIXED strand accurately instead of claiming a single ref for all of them
      // (suppressed advisory 8882).
      const strandedOnBranch = unpushedBranchCommits.filter((c) => strays.indexOf(c) === -1).length;
      out.branchMismatch = movedOff
        ? { expected: workingBranch, actual: currentBranch || null, strandedOnBranch }
        : { expected: workingBranch, actual: null, ...(droppedFromBranch < offBranchStray.length ? { offBranch: true } : {}), ...(droppedFromBranch ? { dropped: droppedFromBranch } : {}), strandedOnBranch };
      // #805: name the real reason, so a dropped commit is not reported as left on another branch.
      const elsewhere = offBranchStray.length - droppedFromBranch;
      const where = movedOff
        ? `HEAD is on '${currentBranch || '(detached)'}' — the harness moved HEAD off the provisioned work branch`
        : [
          droppedFromBranch ? `${droppedFromBranch} commit(s) were dropped from '${workingBranch}' (e.g. by a hard reset), which ends with no new commits of its own` : '',
          elsewhere ? `HEAD is on '${workingBranch}' but ${elsewhere} commit(s) that were never part of it were left on another local branch or an abandoned detached HEAD` : '',
        ].filter(Boolean).join('; ');
      log.warn?.(`finalizeGit${cs}: ${where}; refusing to push '${workingBranch}' (it would strand ${out.strandedCommits.length} new commit(s)). Preserving workspace for recovery.`);
      // If either remote-reachability FILTER above (movedStray / unpushedBranchCommits)
      // did NOT complete, `strandedCommits` is a best-effort union that may include
      // already-published commits — surface that via `scanError` so a consumer can tell
      // an EXACT recovery list from a partial one (advisory: fail-closed on scan
      // failure). No push was attempted here, so there is no pushError to confuse it.
      if (scanFailed) out.scanError = out.scanError || scanFailedReason;
    } else {
    // We are pushing `workingBranch`. Promote the WORK-BRANCH tip + its commit list
    // into the authoritative output/recovery metadata BEFORE push verification
    // (threads 4646/4810, suppressed advisories 4781/4812). out.headSha (final HEAD)
    // and out.commits (startSha..HEAD) describe wherever the harness left HEAD, which
    // — in the newly supported case where it committed on the work branch then moved
    // HEAD back to the base/detached — is the BASE, not the branch we publish. Left
    // uncorrected: (1) a successful push reports the base SHA + zero commits; (2) the
    // landed-check below compares origin/<branch> against the base out.headSha, so a
    // diverged work branch can look like a descendant of the base head → false
    // landed → pushFailed suppressed → the recovery workspace deleted though the work
    // never landed; (3) a genuine non-ff reject copies an empty out.commits into
    // strandedCommits, dropping the recovery SHAs. Anchoring on refs/heads/<branch>
    // (a no-op when HEAD is already on it) makes the metadata track what we push.
    const branchTip = runGit(['rev-parse', '--verify', '--quiet', `refs/heads/${workingBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    const branchTipSha = branchTip.status === 0 ? ((branchTip.stdout || '').trim() || null) : null;
    if (branchTipSha) {
      out.headSha = branchTipSha;
      out.commits = branchCommits.slice();
    }
    // advanced on the remote since we cloned, a push can be rejected non-ff. Fetch
    // the base and report how far it moved so the non-ff cause is visible in the
    // log BEFORE the push, not inferred after the fact. Best-effort — never fatal.
    // Prefer the effective base resolved during provisioning (an explicit
    // branch.base or the symbolic branch the clone landed on) so this diagnostic
    // still fires in that valid shape; only fall back to the raw envelope field if
    // it was absent.
    const baseBranch = String(effectiveBase || envelope.branch?.base || '');
    if (baseBranch && baseBranch.startsWith('-')) {
      // Git permits ref names beginning with '-', and passing an untrusted base
      // ref straight after `origin` would let a value like '--upload-pack=…' be
      // parsed as a fetch OPTION rather than a ref (argument injection). A ref that
      // begins with '-' is not a valid branch name anyway, so refuse it outright.
      log.debug?.(`finalizeGit${cs}: skipping pre-push staleness check — base ref '${baseBranch}' is not a valid branch name (begins with '-')`);
    } else if (baseBranch) {
      // Anchor the staleness range at a CLONE-TIME snapshot of the base. Prefer
      // the SHA captured during provisioning (`baseCloneSha`): the harness runs
      // between provision and finalize and can itself advance
      // `refs/remotes/origin/<base>` (e.g. its own `git fetch`), so re-reading that
      // remote-tracking ref HERE would no longer be the clone-time value and a real
      // base advance during the run would misreport as zero. Fall back to reading
      // the remote-tracking ref only for direct/legacy callers that do NOT thread a
      // provisioning snapshot (`provisioned` false). For a PROVISIONED job a null
      // `baseCloneSha` means provisioning genuinely captured no clone-time snapshot
      // (no origin/<base>, or the base fetch failed), so a live read here would be a
      // POST-harness tip — if the harness fetched the base mid-run it would read at
      // or ahead of the real tip and silently zero the staleness count, hiding a
      // non-ff cause. Skip the fallback and let the count be omitted instead
      // (suppressed advisory 4764).
      let beforeSha = baseCloneSha;
      if (!beforeSha && !provisioned) {
        const beforeRef = runGit(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${baseBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
        beforeSha = beforeRef.status === 0 ? ((beforeRef.stdout || '').trim() || null) : null;
      }
      if (!beforeSha) {
        // No clone-time base snapshot to measure against, so the base-advanced count
        // cannot be computed regardless — do NOT fetch. A null `beforeSha` here also
        // means there was no `refs/remotes/origin/<base>` at clone, which is exactly
        // the TAG-base case: `repository.baseRef` may be a tag, and tags land under
        // refs/tags (never a remote-tracking branch), so a `refs/heads/<base>` fetch
        // would always fail and log a misleading `stalenessFetchError` for a perfectly
        // valid tag base (suppressed advisory 4862). A tag is immutable and cannot
        // "advance" anyway, so skipping the check is the correct outcome; emit a debug
        // note so the skip is distinguishable from a diagnostic that never ran.
        //
        // Advisory #3: distinguish the case where provisioning tried to snapshot a
        // BRANCH base pre-harness but the remote query FAILED (`baseBaselineUnknown`).
        // There we cannot silently pretend the base is an immutable tag — a real base
        // advance would go unreported. Surface it as an EXPLICIT unknown-count
        // diagnostic (a distinct signal, `out.stalenessBaselineUnknown`) so a later
        // non-ff push failure is not read as an unchanged base.
        if (baseBaselineUnknown) {
          out.stalenessBaselineUnknown = true;
          log.warn?.(`finalizeGit${cs}: pre-push base-advanced check for base '${baseBranch}' is UNKNOWN — provisioning could not capture a clone-time baseline (remote query failed) and a post-harness read would be unsafe, so whether the base advanced since clone cannot be confirmed; pushing branch '${workingBranch}'`);
        } else {
          log.debug?.(`finalizeGit${cs}: no clone-time snapshot for base '${baseBranch}' (origin/${baseBranch} absent at clone — e.g. a tag base or a single-branch clone of a different ref) — skipping the base-advanced staleness check`);
        }
      } else {
      // Fetch the EXACT `refs/heads/<branch>` ref, not the bare name: git treats a
      // bare refspec beginning with '+' as the force-update prefix, so a valid
      // branch like '+release' would fetch the wrong ref and make the staleness
      // count unreliable. The `refs/heads/` prefix makes the leading char always
      // 'r', and `--end-of-options` terminates option parsing so the ref can never
      // be reinterpreted as a flag even for future/edge values.
      const bfTimeoutMs = netTimeoutMs();
      const bf = remoteRefusal ? { status: 1, stdout: '', stderr: `git (nano): ${remoteRefusal}\n`, sha: null } : isolatedHostFetch(runGit, [...credArgs(), 'fetch', ...HOST_FETCH_ARGS, '--no-tags', '--end-of-options', 'origin', `refs/heads/${baseBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: bfTimeoutMs });
      if (bf.status === 0) {
        const fetchedSha = bf.sha;
        fetchedBaseSha = fetchedSha;
        // Measure how far the BASE advanced since we cloned, not how far our post-
        // work HEAD sits behind the new base tip: `beforeSha` is the base ref as of
        // clone, so `beforeSha..FETCH_HEAD` counts exactly the commits the base
        // gained.
        {
          const ahead = fetchedSha ? runGit(['rev-list', '--count', `${beforeSha}..${fetchedSha}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() }) : { status: null, stdout: '' };
          const n = ahead.status === 0 ? parseInt((ahead.stdout || '').trim(), 10) : NaN;
          if (Number.isFinite(n) && n > 0) {
            out.baseAdvanced = n;
            const shaNote = ` [base '${baseBranch}': ${beforeSha.slice(0, 12)} → ${fetchedSha ? fetchedSha.slice(0, 12) : '(unknown)'}]`;
            log.warn?.(`finalizeGit${cs}: remote base '${baseBranch}' advanced ${n} commit(s) since clone${shaNote} — pushing branch '${workingBranch}'${workingBranch === baseBranch ? ' (which IS the base — a non-ff reject would strand the commits)' : ''}`);
          } else if (Number.isFinite(n)) {
            // Record the CLEAN result too (n === 0), so a base that did not advance is
            // distinguishable from a skipped or errored check in the logs rather than
            // leaving silence that reads as "diagnostic never ran" (advisory 4847).
            log.debug?.(`finalizeGit${cs}: remote base '${baseBranch}' unchanged since clone (0 new commit(s)) — pushing branch '${workingBranch}'`);
          } else {
            // The staleness count could NOT be computed — `rev-list --count` failed
            // (timeout / incomplete graph) or returned a non-numeric result. Log it as
            // UNKNOWN, NOT as an unchanged base: collapsing a failed probe to 0 would
            // fabricate a clean "0 new commit(s)" and hide the exact base advance this
            // diagnostic exists to expose, so a later non-ff push failure reads as an
            // unchanged base (advisory 4985). Best-effort — still never fatal.
            log.warn?.(`finalizeGit${cs}: pre-push staleness count for base '${baseBranch}' is UNKNOWN (git rev-list --count exited ${ahead.status ?? 'null'}) — cannot confirm whether the base advanced since clone; pushing branch '${workingBranch}'`);
          }
        }
      } else {
        // The pre-push staleness diagnostic disappears exactly when the best-effort
        // fetch fails: a subsequent non-ff (or other) push failure is then
        // indistinguishable from an unchanged base. Surface the fetch failure so
        // that lost observability is itself visible (issue #229/#231). Best-effort
        // — still never fatal.
        out.stalenessFetchError = describeGitFailure(`git fetch origin refs/heads/${baseBranch}`, bf, { token, timeoutMs: bfTimeoutMs });
        log.warn?.(`finalizeGit${cs}: pre-push staleness check could not fetch base '${baseBranch}' (${out.stalenessFetchError}) — a later non-ff or other push failure will be indistinguishable from an unchanged base`);
      }
      }
    }
    // Push the EXPLICIT refs/heads/<branch>:refs/heads/<branch> refspec, not the bare
    // `workingBranch`: a bare source ref is ambiguous when a same-named TAG also
    // exists (e.g. workingBranch 'v1' while origin — and thus the local clone — has
    // refs/tags/v1), so `git push origin v1` fails "src refspec v1 matches more than
    // one" and misreports the work as unpublished (threads 4767/4777). The fully
    // qualified heads ref resolves unambiguously; --set-upstream still tracks the
    // local branch.
    // ONE push implementation (issue #438): finalizeGit's safety-net push and the
    // agent's brokered mid-job `git push` both run `pushWithAuthRecovery` (askpass +
    // token, credential helpers disabled, the #293 fresh-token retry). finalizeGit
    // drives it synchronously; the broker drives the same generator asynchronously.
    // #439: like the brokered push, bind the scan verdict to the objects git actually sends: the
    // scan writes its coverage and a pre-push hook refuses any outgoing commit it did not cover, so
    // a process that advances the branch after the scan cannot publish an unscanned commit.
    const scanCovered = pushSecretScanEnabled(process.env);
    let finGuardDir = null; let finCoverage = null; let finPushEnv = gitEnv;
    if (scanCovered) {
      try {
        finGuardDir = mkdtempSync(join(tmpdir(), 'nano-guard-'));
        finCoverage = join(finGuardDir, 'scan-coverage.json');
        finPushEnv = withCoverageGuard(gitEnv, installProtectedRefGuard(finGuardDir, [], process.execPath, { coverageFile: finCoverage }));
      } catch (e) {
        if (finGuardDir) try { rmSync(finGuardDir, { recursive: true, force: true }); } catch { /* best effort */ }
        finGuardDir = null; finCoverage = null;
        finPushEnv = null;
        log.warn?.(`finalizeGit${cs}: could not install the secret-scan coverage guard (${e?.message || e}) — refusing the push`);
      }
    }
    // #549: snapshot the run's own commits BEFORE the push moves origin/<branch>.
    const ownBranchRef = `refs/heads/${workingBranch}`;
    const ownTip = runGit(['rev-parse', '--verify', '--quiet', ownBranchRef], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    const ownTipSha = ownTip.status === 0 ? ((ownTip.stdout || '').trim() || null) : null;
    const ownRunCommits = ownTipSha ? scanRunCommits(runGit, { workspaceDir, gitEnv, startSha, ref: ownBranchRef, timeoutMs: netTimeoutMs, importedTips: importedTips ? [...importedTips] : [] }) : null;
    const ownBranchCommitsSnapshot = [...branchCommits];
    let pushOutcome;
    try {
      pushOutcome = remoteRefusal
        ? { push: { status: 1, stdout: '', stderr: `git (nano): push refused — ${remoteRefusal}\n`, refused: remoteRefusal }, gitEnv, token, pushFailureToken: token, pushFailureTimeout: 0 }
        : finPushEnv === null
        ? { push: { status: 1, stdout: '', stderr: 'git (nano): push refused — could not install the secret-scan coverage guard\n', refused: 'could not install the secret-scan coverage guard' }, gitEnv, token, pushFailureToken: token, pushFailureTimeout: 0 }
        : runPushSync(pushWithAuthRecovery({
          pushArgs: ['--set-upstream', '--no-follow-tags', ...(adoptLeaseSha || supersedeLeaseSha ? [`--force-with-lease=refs/heads/${workingBranch}:${adoptLeaseSha || supersedeLeaseSha}`] : []), 'origin', `${ownTipSha || `refs/heads/${workingBranch}`}:refs/heads/${workingBranch}`], // #549: push the exact tip the ownership scan read; --no-follow-tags: tag objects are never scanned (#439)
          workspaceDir, gitEnv: { ...finPushEnv, LC_ALL: 'C' }, token, credentialSource, timeoutMs: netTimeoutMs, log, label: `finalizeGit${cs}`, // #549 R9043: branchCreatedByPush reads git's English '[new branch]' line
          hydrateRemote: 'origin', hydrateRefusal: () => hydrateStoreRefusal(workspaceDir) || brokerRemoteConfigRefusal((args) => runGit(args, { cwd: workspaceDir, env: brokerPushEnv(gitEnv), timeoutMs: Math.min(5000, netTimeoutMs()) }), { verb: 'fetch', trackingRemote: 'origin', dest: 'origin' }),
          prePushCheck: () => scanPushForSecretsSteps({ workspaceDir, gitEnv, pushArgs: ['origin', `${ownTipSha || `refs/heads/${workingBranch}`}:refs/heads/${workingBranch}`], trustedTips: [startSha, baseCloneSha], baseBranch: effectiveBase, timeoutMs: netTimeoutMs, onCoverage: finCoverage ? (c) => writeFileSync(finCoverage, JSON.stringify(c), { mode: 0o600 }) : null, secretValues: [token, ...(typeof secretValues === 'function' ? secretValues() : secretValues || [])] }), // #439
        }), (args, opts) => (opts?.scan ? runGit(args, opts) : pushGit(args, opts)));
    } finally {
      if (finGuardDir) try { rmSync(finGuardDir, { recursive: true, force: true }); } catch { /* best effort */ }
    }
    // Later git calls must not inherit the (now removed) guard, but must keep the #293 retry's
    // credential setup (GIT_TOKEN, GIT_ASKPASS, dropped GIT_CONFIG_GLOBAL) for remote-tip verification.
    if (finPushEnv && finPushEnv !== gitEnv) {
      const after = pushOutcome.gitEnv;
      pushOutcome.gitEnv = after && after !== finPushEnv ? withoutCoverageGuard(after, gitEnv, finPushEnv) : gitEnv;
    }
    let push = pushOutcome.push;
    gitEnv = pushOutcome.gitEnv;
    token = pushOutcome.token;
    const pushFailureToken = pushOutcome.pushFailureToken;
    const pushFailureTimeout = pushOutcome.pushFailureTimeout;
    out.runOwnership = buildRunOwnership({ runId, branch: workingBranch, startSha, headSha: ownTipSha, branchCommits: ownBranchCommitsSnapshot, runCommits: ownRunCommits, pushed: push.status === 0, branchCreatedByPush: pushCreatedBranch(push, workingBranch), provenanceUnverified });
    if (push.status === 0) out.pushed = true;
    else {
      // A nonzero `git push` does NOT prove the ref was not updated: a timeout or
      // connection drop can occur AFTER the server accepted the ref. Before
      // labeling the commits stranded (and suppressing PR reconciliation), verify
      // the remote — if origin/<branch> already points at our headSha, the push
      // actually landed and this was a transport hiccup, so report success rather
      // than misreporting published work as lost (issue #231).
      let landed = false;
      // The work branch's VERIFIED remote tip whose OBJECT is local (fetched below),
      // so it is safe to feed to `rev-list --not`. The clone-time refs/remotes/origin/
      // <branch> is NOT refreshed by the fetch below (that updates FETCH_HEAD only), so
      // the strand walk must exclude against THIS verified tip rather than trust the
      // stale remote-tracking ref (advisory: stranded list uses a stale remote ref).
      let verifiedRemoteTip = null;
      // Did the remote-tip VERIFICATION itself fail (ls-remote could not query, or the
      // remote tip is known-different but the follow-up fetch failed)? If so, the
      // clone-time refs/remotes/origin/<branch> the strand filter falls back to is
      // KNOWN-STALE, so the resulting strand list is best-effort — surface that via
      // scanError below rather than presenting it as exact (advisory: fail-closed on
      // remote-tip verification failure, not just the final rev-list).
      let remoteTipVerifyFailed = false;
      if (out.headSha) {
        // Query the EXACT `refs/heads/<branch>` ref (with `--heads`) so a same-named
        // TAG at headSha can't spoof a "landed" head: a bare `<branch>` pattern makes
        // `ls-remote` match tags too, which would falsely suppress pushFailed. The
        // fully-qualified `refs/heads/` pattern is always 'r'-prefixed, so no
        // `--end-of-options` is needed (and `ls-remote` doesn't reliably accept it on
        // git <2.24).
        // Issue #719: no credential goes out from a store that was refused for the push itself.
        const noContact = remoteRefusal || hydrateStoreRefusal(workspaceDir);
        const ls = noContact ? { status: 2, stdout: '', stderr: `git (nano): ${noContact}\n` } : lateScanGit([...credArgs(), 'ls-remote', HOST_UPLOAD_PACK_ARG, '--heads', 'origin', `refs/heads/${workingBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
        if (ls.status === 0) {
          const remoteSha = ((ls.stdout || '').trim().split(/\s+/)[0] || '');
          if (remoteSha && remoteSha === out.headSha) {
            landed = true; // exact-match fast path
          } else if (remoteSha) {
            // The remote tip differs from our head but may be a DESCENDANT of it:
            // another actor (or the harness) pushed a further commit on the SAME
            // branch after ours landed, so `origin/<branch>` is ahead of `headSha`
            // and our work is already published — not stranded. Fetch the ref so its
            // objects are local, then test `headSha` is an ancestor of the remote
            // tip. Best-effort: a failed fetch/ancestry check just falls through to
            // the strand path (issue #231, suppressed advisory 4689).
            const ff = isolatedHostFetch(lateScanGit, [...credArgs(), 'fetch', ...HOST_FETCH_ARGS, '--no-tags', '--end-of-options', 'origin', `refs/heads/${workingBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
            if (ff.status === 0) {
              // The fetch made `remoteSha`'s object local (via FETCH_HEAD). Record it
              // as the verified remote tip so the strand walk can exclude commits
              // already reachable from the CURRENT remote tip even though the
              // clone-time refs/remotes/origin/<branch> was never refreshed.
              verifiedRemoteTip = remoteSha;
              const anc = lateScanGit(['merge-base', '--is-ancestor', out.headSha, remoteSha], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
              if (anc.status === 0) landed = true;
            } else {
              // The remote tip is known-DIFFERENT from headSha, but we could not fetch
              // it to verify ancestry — so the strand filter cannot exclude against the
              // real tip and must fall back to the STALE clone-time tracking ref.
              remoteTipVerifyFailed = true;
            }
          } else {
            // `ls-remote` succeeded but returned NO sha for refs/heads/<branch> — the
            // branch was DELETED on the remote between clone and this verification. The
            // clone-time refs/remotes/origin/<branch> is now stale (points at a tip that
            // no longer exists), so a `--not --remotes` walk against it can omit commits
            // reachable only through that dangling tracking ref and present an INCOMPLETE
            // strand list as exact. Treat an empty result as an UNVERIFIED remote tip so
            // the list is flagged best-effort (scanError) and the workspace is preserved.
            remoteTipVerifyFailed = true;
          }
        } else {
          // ls-remote could not query the remote at all — we cannot confirm whether the
          // clone-time tracking ref is current, so the strand fallback is best-effort.
          remoteTipVerifyFailed = true;
        }
      }
      if (landed) {
        out.pushed = true;
        log.warn?.(`finalizeGit${cs}: 'git push' exited nonzero but origin/'${workingBranch}' already contains ${out.headSha.slice(0, 12)} (at or ahead of it) — treating as a transport hiccup after the ref was accepted, not a strand`);
      } else {
        // A rejected push (typically non-fast-forward) would otherwise strand every
        // new commit in this throwaway workspace. Surface the at-risk SHAs explicitly
        // (issue #231, defense #2) so the failure is a hard, actionable signal with
        // the commits to recover — not a soft pushError that reads as "completed".
        out.pushError = describeGitFailure('git push', push, { token: pushFailureToken, timeoutMs: pushFailureTimeout });
        out.pushFailed = true;
        // Union the work-branch commit list into the stranded set: out.commits is now
        // the promoted branchCommits, but if HEAD sat off the branch and promotion
        // found no tip, out.commits could still be the (empty) final-HEAD range —
        // branchCommits carries the commits the rejected push actually strands, so
        // include them explicitly (suppressed advisory 4812). But a NON-FF reject does
        // NOT mean the whole branch is unpushed: an earlier prefix may already be on
        // the remote (e.g. C1 landed, local C2 followed, another actor advanced the
        // remote from C1, so pushing C2 is rejected — yet C1 is already recoverable).
        // Reporting C1 as stranded is a false alarm, so filter the union against every
        // remote-tracking ref (`--not --remotes`) exactly as the branch-mismatch path
        // does, leaving only the genuinely unpublished commits; fall back to the raw
        // union only if the rev-list itself errors (suppressed advisory 4960). The
        // clone-time refs/remotes/origin/<branch> is STALE (never refreshed from the
        // verified tip above), so `--not --remotes` alone could list an already-landed
        // commit — another actor's post-clone push — as UNPUSHED; also exclude against
        // the VERIFIED remote tip whose object we fetched (advisory: stranded list uses
        // a stale remote-tracking ref).
        let stranded = [...new Set([...out.commits, ...branchCommits])];
        // The strand filter excludes against the VERIFIED remote tip when we have it;
        // without it (verification failed) it falls back to the clone-time tracking ref,
        // which — when `remoteTipVerifyFailed` — is KNOWN-STALE, so the resulting list is
        // best-effort even if the rev-list itself succeeds.
        const strandFilterStale = !verifiedRemoteTip && remoteTipVerifyFailed;
        if (stranded.length > 0) {
          const strandExcludes = verifiedRemoteTip
            ? ['--not', '--remotes', verifiedRemoteTip]
            : ['--not', '--remotes'];
          const sr = lateScanGit(['rev-list', ...stranded, ...strandExcludes], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
          if (sr.status === 0) stranded = sr.stdout.trim().split('\n').filter(Boolean);
          // Fail CLOSED: if the remote-reachability filter did NOT complete, the
          // unfiltered union stays as `stranded` — which can falsely label
          // already-remote commits as unpushed. Surface the incomplete scan via
          // `scanError` so a consumer distinguishes an EXACT recovery list from this
          // best-effort fallback (advisory: fail-closed on the final stranded scan).
          else noteScanFail('rev-list <stranded> --not --remotes', sr);
        }
        out.strandedCommits = stranded;
        // Even when the rev-list SUCCEEDED, a failed remote-tip verification means it
        // filtered against a stale clone-time ref — so the list is best-effort. Mark it
        // scanError too (advisory: fail-closed on remote-tip VERIFICATION failure, not
        // just the final rev-list).
        if (strandFilterStale && !scanFailed) {
          scanFailed = true;
          scanFailedReason = 'remote-tip verification (ls-remote/fetch) failed — strand filter used stale clone-time tracking refs';
        }
        if (scanFailed) out.scanError = out.scanError || scanFailedReason;
        // #229/#232 observability: elevate the push failure to a LOUD, correlated
        // signal. `hasPrBranch` (threaded from provisionRepo, which knows the branch
        // the clone ACTUALLY landed on) says whether the stranded commits sit on a
        // DISTINCT work branch; fall back to the envelope heuristic only for direct
        // callers that don't thread it. Even a distinct branch's commits are LOST when
        // the throwaway run workspace is reaped, UNLESS `--keep-runs` retains it — so
        // the wording distinguishes cause (no PR branch vs. reaped workspace) and fate
        // (LOST vs. retained).
        const prBranch = typeof hasPrBranch === 'boolean'
          ? hasPrBranch
          : (!!envelope.branch?.create && workingBranch !== (envelope.repository?.ref || envelope.branch?.base || ''));
        const n = out.strandedCommits.length;
        const lossNote = prBranch
          ? (keepRuns
            ? `${n} commit(s) are unpushed on branch '${workingBranch}' and retained in the run workspace (--keep-runs)`
            : `${n} commit(s) are unpushed on branch '${workingBranch}' and will be LOST when the run workspace is reaped (re-run with --keep-runs to retain them)`)
          : (keepRuns
            ? `${n} commit(s) are unpushed (no PR branch) but retained in the run workspace (--keep-runs)`
            : `${n} commit(s) are unpushed and will be LOST (no PR branch, and the run workspace is reaped — re-run with --keep-runs to retain them)`);
        log.error?.(`git finalize: push of branch '${workingBranch}' FAILED — ${lossNote}: ${oneLineLog(out.pushError)}${cs}`);
      }
    }
    if (out.pushed && supersededCommits.length) {
      const bundle = bundleSuperseded({ git: (args) => runGit(args, { cwd: workspaceDir, env: { ...gitEnv, GIT_NO_LAZY_FETCH: '1' }, timeoutMs: netTimeoutMs() }), dir: supersededDir, name: runId || out.headSha, commits: supersededCommits, baseShas: effectiveBase && effectiveBase !== workingBranch ? [baseCloneSha, fetchedBaseSha] : [] });
      if (bundle) out.supersededBundle = bundle;
      log.info?.(`finalizeGit${cs}: pushed '${workingBranch}'${supersedeLeaseSha ? ` over ${supersedeLeaseSha.slice(0, 12)} (--force-with-lease)` : ''}; ${supersededCommits.length} commit(s) replaced on the branch are superseded, not stranded (${supersededCommits.map((c) => c.slice(0, 12)).join(', ')}) — ${bundle ? `kept in ${bundle}` : 'keeping the workspace for them'}`);
    }
    } // end HEAD-on-workingBranch else
  }

  // Skip PR reconciliation when the push FAILED (issue #231): a non-fast-forward
  // reject leaves this run's commits stranded, but an explicit work branch may
  // still have an OLDER remote PR — reporting `pr.found` for it would falsely
  // claim this run's stranded commits are in a PR. Leave `out.pr` unset so the
  // envelope + completion note carry only the `pushFailed`/`strandedCommits`
  // recovery signal, not a misleading PR reference.
  if (workingBranch && envelope.task?.allowPr && !out.pushFailed) {
    // Pin to the job's own repository (never an inherited GH_REPO).
    const jobRepo = githubRepoOfUrl(envelope.repository?.url);
    out.pr = reconcilePr({ workspaceDir, token, branch: workingBranch, provider: envelope.repository?.provider || 'github', repo: jobRepo });
    // #477: the agent's own `gh pr create` failed (its push had not reached the remote)
    // and this finalize pushed the branch — open the PR with the agent's own title/body
    // (or its commits + final report) instead of leaving a generic recovered-delivery PR.
    const provider = envelope.repository?.provider || 'github';
    // An attempt for ANOTHER repo/head (the broker passes `-R x/y --head z` through) is
    // never replayed onto this job's branch; then only the report can request publication.
    const attempt = prCreateAttempt && attemptTargetsJob(prCreateAttempt, { branch: workingBranch, jobRepo }) ? prCreateAttempt : null;
    const wantsPr = !!attempt || agentReport?.status === 'opened' || agentReport?.status === 'escalated';
    // The recovery calls share finalization's network deadline (lease safety): skip
    // when it has expired and bound every call by what remains.
    const remaining = () => (netDeadline ? netDeadline - Date.now() : Infinity);
    if (provider === 'github' && out.pr && !out.pr.found && !out.pr.error && out.pushed && out.commits.length && wantsPr && remaining() > 1000) {
      try {
        // The attempt already supplies the content: no commit reads needed.
        // #481: only this branch's own commits (merge-base..HEAD, no merges) — never
        // upstream commits the branch inherited by merging its base.
        // Never the work branch itself (after the push origin/<branch> holds every work
        // commit) nor a tag; prefer repository.baseRef over repository.ref.
        const refCand = String(envelope.repository?.ref || '');
        const refIsTag = !!refCand && (refCand.startsWith('refs/tags/') || runGit(['rev-parse', '--verify', '--quiet', `refs/tags/${refCand}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() }).status === 0);
        const ownBase = [effectiveBase, envelope.branch?.base, envelope.repository?.baseRef, refIsTag ? '' : refCand]
          .map((b) => String(b || '')).find((b) => b && b !== workingBranch) || '';
        // A single-branch clone has no base ref and the pre-push fetch may have been
        // skipped: fetch the base tip (FETCH_HEAD only) so upstream merged through
        // FETCH_HEAD is excluded too. Best-effort, bounded by the shared deadline.
        if (!attempt && !fetchedBaseSha && ownBase && remaining() > 1000) {
          const hasRef = hasRemoteBaseRef(runGit, ownBase, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
          if (!hasRef && remaining() > 1000) {
            const bf = isolatedHostFetch(runGit, [...credArgs(), 'fetch', ...HOST_FETCH_ARGS, '--no-tags', '--end-of-options', 'origin', `refs/heads/${ownBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
            if (bf.status === 0 && bf.sha) fetchedBaseSha = bf.sha;
          }
        }
        const own = attempt ? [] : ownBranchCommitsOf(workspaceDir, gitEnv, { baseSha: fetchedBaseSha || '', base: ownBase, startSha, tip: out.headSha || '', workBranch: workingBranch, fallback: out.commits.slice().reverse(), deadline: netDeadline });
        const commits = attempt ? [] : commitMessagesOf(workspaceDir, gitEnv, own, { deadline: netDeadline });
        const content = buildRecoveredPrContent({ attempt, commits, report: agentReport, succeeded: agentSucceeded(agentReport, { harnessOk: agentHarnessOk }) });
        if (content && remaining() > 1000) {
          const base = attempt?.base || effectiveBase || envelope.branch?.base || envelope.repository?.baseRef || null;
          const opened = (_openPr || openRecoveredPr)({ workspaceDir, token, branch: workingBranch, base, ...content, repo: jobRepo, timeoutMs: netTimeoutMs() });
          if (opened?.ok) {
            log.info?.(`git finalize: opened the recovered-delivery PR for '${workingBranch}' from the agent's ${content.source === 'gh-pr-create' ? 'last gh pr create attempt' : 'commits and final report'}${content.draft ? ' (draft)' : ''}${cs}`);
            out.pr = remaining() > 1000 ? reconcilePr({ workspaceDir, token, branch: workingBranch, provider, repo: jobRepo, timeoutMs: Math.min(30_000, remaining()) }) : null;
            if (!out.pr?.found) out.pr = { found: true, url: opened.url || null, openedBy: null };
            out.pr.recovered = content.source;
          } else {
            log.warn?.(`git finalize: could not open the recovered-delivery PR for '${workingBranch}' — ${oneLineLog(opened?.error || 'unknown')}${cs}`);
          }
        }
      } catch (err) {
        log.warn?.(`git finalize: recovered-delivery PR failed — ${oneLineLog(redactToken(err?.message || String(err), token))}${cs}`);
      }
    }
    // Record the agent's authorship on the PR (commits carry the operator's
    // identity now, so this preserves the machine-generated provenance).
    if (out.pr?.found && out.pr.number && (envelope.repository?.provider || 'github') === 'github') {
      out.attribution = postAttribution({ workspaceDir, token, number: out.pr.number, repo: jobRepo, deadline: netDeadline });
    }
  }
  // Surface a mid-finalize credential rotation (the push auth-failure recovery
  // re-read a fresh gh token) so the caller can propagate it to subsystems that
  // captured the pre-rotation credential — the WIP-checkpoint cleanup in
  // particular (Copilot review on #293). Absent when the token was never rotated.
  if (token && token !== originalToken) out.rotatedToken = token;
  return out;
}

// Issue #518 r1: the push child must carry no credential in its env — neither the inherited
// GITHUB_TOKEN/GH_TOKEN family nor any alias (e.g. a custom authRef name) whose VALUE is the token.
export const PUSH_CHILD_CREDENTIAL_NAMES = ['GIT_TOKEN', 'GITHUB_TOKEN', 'GH_TOKEN', 'GITHUB_PAT', 'GH_PAT', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN'];
// Issue #518 r2: GIT_CONFIG_KEY_n/VALUE_n are COUNTED — deleting one half of a pair (or leaving a
// gap) makes git reject the whole env before the credential helper runs. So config pairs are never
// scrubbed piecemeal: a pair whose key or value carries the token (e.g. a url.*.insteadOf pin of a
// remote URL with the token in its userinfo) moves into a private 0600 config file pulled in by
// `include.path` (when `privateDir` is given; otherwise the pair is dropped), and the remaining
// pairs are renumbered densely with a matching GIT_CONFIG_COUNT.
export function scrubPushChildEnv(env, token, { privateDir = null } = {}) {
  const tok = typeof token === 'string' && token ? token : null;
  const count = Number.parseInt(env.GIT_CONFIG_COUNT || '0', 10) || 0;
  const pairs = [];
  for (let i = 0; i < count; i++) {
    const k = env[`GIT_CONFIG_KEY_${i}`];
    const v = env[`GIT_CONFIG_VALUE_${i}`];
    if (typeof k === 'string') pairs.push([k, v == null ? '' : String(v)]);
  }
  for (const k of Object.keys(env)) if (/^GIT_CONFIG_(KEY|VALUE)_\d+$/.test(k) || k === 'GIT_CONFIG_COUNT') delete env[k];
  const leaks = (s) => tok != null && String(s).includes(tok);
  const kept = pairs.filter(([k, v]) => !leaks(k) && !leaks(v));
  const moved = pairs.filter(([k, v]) => leaks(k) || leaks(v));
  if (moved.length && privateDir) {
    const lines = [];
    for (const [k, v] of moved) {
      const a = k.indexOf('.'); const b = k.lastIndexOf('.');
      if (a < 1 || b === k.length - 1 || /[\r\n\0]/.test(k + v)) continue; // unrepresentable: drop
      const q = (x) => x.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
      lines.push(a === b ? `[${k.slice(0, a)}]` : `[${k.slice(0, a)} "${q(k.slice(a + 1, b))}"]`, `\t${k.slice(b + 1)} = "${q(v)}"`);
    }
    if (lines.length) {
      const file = join(privateDir, 'private.gitconfig');
      writeFileSync(file, lines.join('\n') + '\n', { mode: 0o600 });
      kept.push(['include.path', file]);
    }
  }
  kept.forEach(([k, v], i) => { env[`GIT_CONFIG_KEY_${i}`] = k; env[`GIT_CONFIG_VALUE_${i}`] = v; });
  if (kept.length) env.GIT_CONFIG_COUNT = String(kept.length);
  return scrubCredentialEnv(env, { stripNames: PUSH_CHILD_CREDENTIAL_NAMES, secretValues: tok ? [tok] : [] });
}

// #481: whether the recovery can skip fetching the base tip. Only the remote-tracking
// ref counts: a local base branch is agent-movable (it may sit at the feature tip), so
// it never suppresses fetching the real base.
export function hasRemoteBaseRef(runGitFn, base, opts) {
  return runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${base}^{commit}`], opts).status === 0;
}
