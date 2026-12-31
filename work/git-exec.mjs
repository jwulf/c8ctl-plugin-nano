// Git command execution, token redaction, askpass, credential args and push runners. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { isOutcomeUnknown } from '../lib/outcome-unknown.mjs';
import { spawn, spawnSync } from 'node:child_process';
import { chmodSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { isGitAuthFailure } from './git-identity.mjs';
import { hostGitHttp } from '../lib/host-git-http.mjs';
import { isSshRemoteUrl } from '../lib/ssh-remote-url.mjs';
import { brokerProtectedBranches } from '../lib/broker-protected-branches.mjs';
export { hostGitHttp, isSshRemoteUrl, brokerProtectedBranches };

// Redact a token that may have been embedded in a URL or surfaced in git output,
// plus any https userinfo (x-access-token:secret@host), before it hits a log or
// the result envelope.
export function redactToken(text, token) {
  let s = String(text ?? '');
  if (token) s = s.split(token).join('***');
  return s.replace(/(https?:\/\/)[^@/\s]+@/gi, '$1');
}

// Build an operator-actionable diagnostic from one or more runGit results.
// git splits its output unpredictably across stdout/stderr, so preferring one
// stream (`stderr || stdout`) can drop the only useful line — the root of the
// "stub reason"/"opaque exit 128" incidents. Combine BOTH streams of every
// command, redact the token, and always append status/signal context (from the
// last, i.e. failing, command) so an empty-output failure still says something.
export function gitErrorDetail(results, token, limit = 500) {
  const list = Array.isArray(results) ? results : [results];
  const body = redactToken(
    list
      .flatMap((r) => [r?.stderr, r?.stdout])
      .map((s) => String(s ?? '').trim())
      .filter(Boolean)
      .join('\n'),
    token,
  ).trim().slice(0, limit);
  const last = list[list.length - 1] || {};
  const ctx = [];
  if (last.status != null) ctx.push(`exit ${last.status}`);
  if (last.signal) ctx.push(`signal ${last.signal}`);
  const ctxStr = ctx.length ? `(${ctx.join(', ')})` : '';
  return [body, ctxStr].filter(Boolean).join(' ') || 'unknown error';
}

export function runGit(args, { cwd, env, timeoutMs = 120_000, maxBuffer = undefined, stdio = 'pipe' } = {}) {
  try {
    const r = spawnSync('git', args, { cwd, env, stdio, encoding: 'utf8', timeout: timeoutMs, ...(maxBuffer ? { maxBuffer } : {}) });
    // spawnSync does not throw on timeout — it returns with `error.code` set to
    // 'ETIMEDOUT' and the child SIGTERM-killed (signal set, status null). Surface
    // that as `timedOut` so callers can report a timeout instead of an
    // uninformative "exit 128" (ties to #89).
    const timedOut = !!(r.error && r.error.code === 'ETIMEDOUT');
    // A non-timeout spawn failure (e.g. ENOENT when `git` is missing, EACCES)
    // comes back via `r.error` with empty stdout/stderr; discarding
    // `r.error.message` leaves callers reporting an empty/"unknown error"
    // detail. Fold the spawn error (code + message) into stderr so
    // `gitErrorDetail` still surfaces something actionable.
    let stderr = r.stderr || '';
    if (r.error && !timedOut) {
      const spawnMsg = [r.error.code, r.error.message].filter(Boolean).join(': ');
      stderr = [stderr.trim(), spawnMsg].filter(Boolean).join('\n');
    }
    return { status: r.status ?? (r.signal ? 128 : null), stdout: r.stdout || '', stderr, signal: r.signal || null, timedOut, timeoutMs };
  } catch (err) {
    return { status: null, stdout: '', stderr: err.message, signal: null, timedOut: false, timeoutMs };
  }
}

// Bound a git output string without decapitating it: a hard `.slice(0, max)`
// drops the tail, but the real reason can live at either end of a long
// multiline git error (the `fatal:` up top, wrapping/hint detail below). Keep a
// head+tail window joined by an elision marker so both survive.
export function boundGitOutput(text, max = 500) {
  const s = String(text ?? '').trim();
  if (s.length <= max) return s;
  const marker = ' […] ';
  // When max is too small to fit even the elision marker the head+tail budget
  // goes negative, making the slices behave unexpectedly and return MORE than
  // max — so hard-cap to max (never below zero) in that degenerate case.
  if (max <= marker.length) return s.slice(0, Math.max(0, max));
  const budget = max - marker.length;
  const head = Math.ceil(budget * 0.6);
  const tail = budget - head;
  return `${s.slice(0, head)}${marker}${s.slice(s.length - tail)}`;
}

// Collapse every line-break / vertical-whitespace run into a single space so an
// error string (git stderr/stdout, an SDK message) that carries CR/LF can never
// split one correlated worker-log record into uncorrelated continuation lines
// (remote git output is repository-controlled — a log-spoofing/dilution vector).
export const oneLineLog = (v) => String(v ?? '').replace(/[\r\n\t\f\v\u0085\u2028\u2029]+/g, ' ');

// #282 (class fix): settle the runner's OUTER catch — an unexpected throw anywhere
// on the settlement path (e.g. the preGuardDrainTimedOut ReferenceError this issue
// fixed) must FAIL the job rather than escape to the supervisor's `run failed` log
// and leave the job to time out and re-activate forever. Extracted from the runner's
// catch so the production behavior (abort → no settle; unexpected throw → settleJob.fail
// with retries preserved; a rejected fallback fail → contained, left for the broker)
// is exercised directly by tests (empty-job-guard.test.mjs) rather than only scanned
// in source. Returns the settleJob.fail result on the fail path, and undefined when the
// run was aborted or the fallback fail itself rejected (matching the runner's `return;`).
function maskFull(text, masker) {
  if (!masker || typeof masker.mask !== 'function') return text;
  try { return masker.mask(text); } catch { return text; }
}

export async function settleRunError({ err, abortSignal, settleJob, profileName, jobType, jobKey, retries, logger, secretMasker = null }) {
  // An ABORTED run (force-stop / lock-loss) must NOT be failed here: its lease is
  // already being yielded/transferred, so return WITHOUT settling and let the
  // force-stop yield win — exactly as the setup-abort gates do.
  if (abortSignal?.aborted === true) {
    logger.warn(`[${jobType}] job ${jobKey} aborted mid-settlement — lease loss/force-stop won the race; stopping without a settle (the job is being yielded for retry).`);
    return undefined;
  }
  // #548: an outcome-unknown settlement (the complete/fail may already have taken effect)
  // must not be followed by a fallback fail; the engine re-delivers if it did not.
  if (isOutcomeUnknown(err)) {
    logger.warn(`[${jobType}] job ${jobKey}: settlement outcome unknown — not sending a fallback fail (the engine re-delivers if it did not apply) — ${oneLineLog(maskFull(String(err?.message || err), secretMasker))}`);
    return undefined;
  }
  const errMsg = err instanceof Error ? (err.stack || err.message) : String(err);
  logger.error(`[${jobType}] job ${jobKey}: settlement-path error — failing job rather than leaving it unsettled (retries left ${retries}) — ${oneLineLog(maskFull(errMsg, secretMasker))}`);
  try {
    // #509: mask the COMPLETE message before the 2000-char cut (a cut through a
    // known secret would leave an unrecognisable prefix behind).
    return await settleJob.fail({
      errorMessage: `agent "${profileName}" settlement error: ${oneLineLog(maskFull(String(err?.message || err), secretMasker))}`.slice(0, 2000),
      retries,
    });
  } catch (settleErr) {
    // The fail-settle itself rejected (e.g. the lease already lapsed and the broker
    // reclaimed the job — a 409/404). There is nothing more this worker can do: log
    // and return so the error does not propagate as a SECOND, masking failure. The
    // job is then the broker's to re-deliver.
    logger.error(`[${jobType}] job ${jobKey}: settlement-path fail also failed — job left for the broker to re-deliver — ${oneLineLog(maskFull(String(settleErr?.message || settleErr), secretMasker))}`);
    return undefined;
  }
}

// Build an informative, token-redacted failure reason from a runGit result.
// Two things the old `stderr || stdout`.slice(0,500) message threw away:
//   1. On a timeout Node SIGTERM-kills git (status→128, signal='SIGTERM') — say
//      so, and after how long, instead of surfacing only git's flushed
//      "Cloning into '…'..." progress line as if it were the failure.
//   2. `stderr || stdout` let a non-empty-but-useless stderr mask a real reason
//      on stdout — capture BOTH streams (stderr then stdout) so either survives.
export function describeGitFailure(action, result, { token, timeoutMs } = {}) {
  const combined = boundGitOutput(
    redactToken([result && result.stderr, result && result.stdout].filter(Boolean).join('\n'), token),
  );
  // spawnSync's timeout kill lands as SIGTERM (its default killSignal); runGit
  // maps the null status to 128. Only SIGTERM means "timed out" — any OTHER
  // signal (e.g. SIGKILL from an OOM kill) is a distinct termination that we
  // must not misreport as a timeout.
  const signal = result && result.signal;
  if (signal === 'SIGTERM') {
    const secs = timeoutMs ? Math.round(timeoutMs / 1000) : null;
    const dur = secs ? ` after ${secs}s` : '';
    return `${action} timed out${dur} (SIGTERM)${combined ? `; last output: ${combined}` : ''}`;
  }
  if (signal) {
    return `${action} terminated by signal ${signal}${combined ? `: ${combined}` : ''}`;
  }
  const exit = result && result.status != null ? result.status : '?';
  return `${action} failed (exit ${exit})${combined ? `: ${combined}` : ''}`;
}

// Write a GIT_ASKPASS helper that echoes $GIT_TOKEN, so the token reaches git
// via the child's ENV — never on argv or in the remote URL. Uses a Node helper
// (askpass.js reads GIT_TOKEN and writes it verbatim), launched by a per-OS
// shim: git can't exec a POSIX `.sh` on Windows, and a raw `.cmd` would let
// cmd.exe re-parse token metacharacters (&, |, ^). The shim keeps the token in
// env only and never expands it in a shell.
export const ASKPASS_JS_SOURCE = [
  'const only = process.env.NANO_ASKPASS_ONLY;',
  'const prompt = String(process.argv[2] || "");',
  'if (only && !prompt.includes(only)) { process.stderr.write("nano askpass: refused prompt " + JSON.stringify(prompt) + " (answers only " + only + "); the push URL lost its per-push nonce user\\n"); process.exit(1); }',
  'const host = process.env.NANO_ASKPASS_HOST;',
  // The whole prompt must match: older git prints a `'`, `\` or `#` of the URL as it is, and a partial match would read another host.
  // It also prints a `%2F` in the user name as a slash; the real host then follows an `@`, so no `@` may come after the first slash.
  'if (!process.env.GIT_TOKEN) { process.stderr.write("nano askpass: no GIT_TOKEN in the environment for prompt " + JSON.stringify(prompt) + "\\n"); process.exit(1); }',
  'if (host || !only) { let at = null; try { at = new URL("https://" + /^(?:Username|Password) for \'https:\\/\\/(?:[^\\/@]*@)?([\\w.:[\\]-]+)(?:\\/[^@]*)?\': ?$/i.exec(prompt)[1]).host; } catch { /* not an https prompt */ } if (at !== host) { process.stderr.write("nano askpass: refused prompt " + JSON.stringify(prompt) + (host ? " (the token is only for https://" + host + ")" : " (this job has no https host for the token)") + "\\n"); process.exit(1); } }',
  'process.stdout.write(process.env.GIT_TOKEN);',
  '',
].join('\n');
export function writeAskpass(dir, token, { platform = process.platform } = {}) {
  if (!token) return null;
  const js = join(dir, 'askpass.js');
  // NANO_ASKPASS_ONLY (brokered agent pushes): answer only a prompt naming that exact
  // user@host, i.e. the per-push nonce URL the broker pinned. A URL the agent slipped into
  // its config after validation (no nonce) gets no token.
  // NANO_ASKPASS_HOST (issue #719, set by provisioning from `askpassHost`): the token belongs to this
  // https host, so a remote the agent pointed elsewhere gets none. With neither variable set it
  // answers nothing: a job cloned over SSH may hold a token too.
  // Issue #472: every refusal is LOUD on stderr (git relays it; the broker logs it), so an
  // "unable to read askpass response" names its cause. The prompt never carries a secret.
  writeFileSync(js, ASKPASS_JS_SOURCE, { mode: 0o600 });
  // Launch via this process's own Node (process.execPath) rather than bare
  // `node`, which may not be on PATH when Node was invoked by absolute path.
  const node = process.execPath;
  if (platform === 'win32') {
    const p = join(dir, 'askpass.cmd');
    // The helper checks the prompt's host. Quoted, so cmd.exe leaves its & | ^ alone.
    writeFileSync(p, `@"${node}" "%~dp0askpass.js" "%~1"\r\n`, { mode: 0o700 });
    return p;
  }
  const p = join(dir, 'askpass.sh');
  writeFileSync(p, `#!/bin/sh\nexec "${node}" "$(dirname "$0")/askpass.js" "$@"\n`, { mode: 0o700 });
  try { chmodSync(p, 0o700); } catch { /* best effort */ }
  return p;
}

/**
 * The https host a job's token may be sent to, or null for none. An SSH clone of github.com keeps
 * github.com (https submodules, an operator's `insteadOf`); any other SSH host, plain http or a local
 * path gets none, because nothing shows that the token belongs to an https server there.
 */
export function askpassHost(url) {
  const s = String(url ?? '').trim();
  if (isSshRemoteUrl(s)) {
    let host = /^[^/@:]+@([^/:]+):/.exec(s)?.[1];
    if (!host) { try { host = new URL(s).hostname; } catch { return null; } }
    return /^(?:ssh\.)?github\.com$/i.test(host) ? 'github.com' : null;
  }
  try { const u = new URL(s); return u.protocol === 'https:' ? u.host : null; } catch { return null; }
}

// For https URLs, embed a username (no secret) so git asks GIT_ASKPASS for the
// password. Non-https URLs and author-supplied credentials are left untouched.
export function authUrl(url, provider, hasToken) {
  if (!hasToken) return url;
  try {
    const u = new URL(url);
    if (u.protocol !== 'https:') return url;
    if (u.username || u.password) return url; // author already embedded creds
    u.username = provider === 'github' ? 'x-access-token' : 'git';
    return u.toString();
  } catch {
    return url;
  }
}

export class ProvisionError extends Error {}

// Never let git invoke the host's configured credential helper for our clone/
// push. Reset the helper list ("") so no helper runs — even when we DO have a
// token, because helpers like `store`/keychain would persist the job's repo
// token to disk. GIT_ASKPASS supplies the secret directly, so no helper is
// needed. Combined with GIT_TERMINAL_PROMPT=0 this keeps tokens ephemeral and
// an absent-token clone genuinely anonymous.
// Issue #472: a brokered push carries its OWN reset + repo-scoped helper in GIT_CONFIG_* (marked by
// NANO_CRED_SCOPE); a command-line `-c credential.helper=` is read after those and would clear it.
// Issue #396: an inherited `credential.interactive=never` (e.g. via GIT_CONFIG_COUNT/KEY/VALUE in
// the worker env) makes git refuse to run our token-backed GIT_ASKPASS. Override it to `always`
// on the command line (read after env config); GIT_TERMINAL_PROMPT=0 still forbids terminal prompts.
export function credArgs(env = null) {
  if (env && env.NANO_CRED_SCOPE) return [];
  return ['-c', 'credential.helper=', '-c', 'credential.interactive=always'];
}

export function runPushSync(gen, runner = runGit) {
  let step = gen.next();
  while (!step.done) step = gen.next(runner(step.value.args, step.value.opts));
  return step.value;
}

export async function runPushAsync(gen, runner = runGitAsyncForPush) {
  let step = gen.next();
  while (!step.done) step = gen.next(await runner(step.value.args, step.value.opts));
  return step.value;
}

// Async runGit-shaped runner (same result shape as runGit) for the broker path. The child is a
// process-group leader (POSIX) so a timeout/abort terminates git AND its transport/askpass
// descendants (SIGTERM, then SIGKILL after a grace window), and the promise settles only on
// `close` — after all child I/O has closed — never on an abort `error` while git still runs.
/**
 * @param {any} args
 * @param {Record<string, any>} [opts1]
 */
export function runGitAsyncForPush(args, { cwd, env, timeoutMs = 120_000, signal, killGraceMs = 5000, maxBuffer = Infinity } = {}) {
  return new Promise((resolveRun) => {
    if (signal?.aborted) return resolveRun({ status: null, stdout: '', stderr: 'git push aborted', signal: null, timedOut: false, timeoutMs });
    let child;
    try { child = spawn('git', args, { cwd, env, stdio: ['ignore', 'pipe', 'pipe'], detached: process.platform !== 'win32' }); } catch (e) { return resolveRun({ status: null, stdout: '', stderr: e.message, signal: null, timedOut: false, timeoutMs }); }
    let stdout = ''; let stderr = ''; let timedOut = false; let killTimer = null; let spawnError = null;
    const killGroup = (sig) => {
      if (process.platform !== 'win32' && typeof child.pid === 'number') { try { process.kill(-child.pid, sig); return; } catch { /* fall through */ } }
      try { child.kill(sig); } catch { /* gone */ }
    };
    const terminate = () => {
      killGroup('SIGTERM');
      if (!killTimer) { killTimer = setTimeout(() => killGroup('SIGKILL'), killGraceMs); killTimer.unref?.(); }
    };
    const timer = setTimeout(() => { timedOut = true; terminate(); }, timeoutMs);
    const onAbort = () => terminate();
    signal?.addEventListener?.('abort', onAbort, { once: true });
    let overflow = false; const cap = (d, cur) => { if (cur.length + d.length > maxBuffer) { if (!overflow) { overflow = true; terminate(); } return cur; } return cur + d; };
    // Streaming UTF-8 decode: a multibyte character split across chunks must not become U+FFFD.
    child.stdout.setEncoding('utf8'); child.stderr.setEncoding('utf8');
    child.stdout.on('data', (d) => { stdout = cap(d, stdout); }); child.stderr.on('data', (d) => { stderr = cap(d, stderr); });
    child.on('error', (e) => { spawnError = e; if (child.pid === undefined) child.emit('close', null, null); });
    child.on('close', (code, sig) => {
      clearTimeout(timer); if (killTimer) clearTimeout(killTimer);
      signal?.removeEventListener?.('abort', onAbort);
      if (spawnError) return resolveRun({ status: null, stdout, stderr: [stderr.trim(), [spawnError.code, spawnError.message].filter(Boolean).join(': ')].filter(Boolean).join('\n'), signal: null, timedOut, timeoutMs });
      if (overflow) return resolveRun({ status: null, stdout, stderr: `${stderr}\ngit output exceeded ${maxBuffer} bytes`, signal: sig || null, timedOut, timeoutMs }); resolveRun({ status: code ?? (sig ? 128 : null), stdout, stderr: signal?.aborted && !timedOut ? `${stderr}git push aborted\n` : stderr, signal: sig || null, timedOut, timeoutMs });
    });
  });
}

// #438: an agent's brokered mid-job push. Same implementation as finalizeGit's push
// (pushWithAuthRecovery), driven asynchronously; runs in the job worktree with the
// host credential and the repo-local code-running/redirecting git config pinned off.
// The push goes to an EXPLICIT url built from the policy-validated repo (never re-resolving the
// agent-writable `origin`), with per-URL proxy/resolve/CA/rewrite pins (brokerPushUrlConfig).
// Per-workspace serialization: concurrent brokered pushes + their tracking-ref updates run one at a
// time, so an older push that returns late can never overwrite a newer recorded remote tip.
export const brokerPushQueues = new Map();
// Issue #472: worker-log diagnostics for a failed brokered push — exit status and the last
// stderr line (token redacted), plus any askpass refusal line, so it is diagnosable without
// the agent transcript.
export function brokeredPushFailureSummary(push, token) {
  // Accepts one token or a list (original + an auth-recovery rotated token): redact every one.
  const toks = (Array.isArray(token) ? token : [token]).filter((t) => typeof t === 'string' && t);
  const red = (t) => toks.reduce((acc, k) => acc.split(k).join('***'), String(t));
  const lines = red(push?.stderr || '').split('\n').map((l) => l.trim()).filter(Boolean);
  const parts = [`exit ${push?.status ?? 'null'}`];
  if (push?.signal) parts.push(`signal ${push.signal}`);
  if (push?.timedOut) parts.push(`timed out after ${push.timeoutMs}ms`);
  const askpass = lines.find((l) => /askpass/i.test(l) && l !== lines[lines.length - 1]);
  if (askpass) parts.push(`askpass: ${askpass.slice(0, 300)}`);
  parts.push(`last stderr: ${lines.length ? lines[lines.length - 1].slice(0, 300) : '(none)'}`);
  return parts.join('; ');
}
export const TRANSIENT_PUSH_RE = /remote end hung up unexpectedly|unexpected disconnect while reading sideband|early EOF|RPC failed|Connection reset by peer|was not closed cleanly/i;
export function isTransientPushDisconnect(push, token) {
  if (!push || push.status === 0 || push.timedOut) return false;
  const err = String(push.stderr || '');
  if (!TRANSIENT_PUSH_RE.test(err) || /\[rejected\]|\[remote rejected\]|nano askpass:|nano credential helper:|unable to read askpass response|git \(nano broker\): refused/.test(err)) return false;
  // Issue #480: with `--porcelain`, per-ref status goes to STDOUT (`!` flag = rejected ref).
  const out = String(push.stdout || '');
  if (/^!\t/m.test(out) || /\[rejected\]|\[remote rejected\]/.test(out)) return false;
  return !isGitAuthFailure(describeGitFailure('git push', push, { token, timeoutMs: push.timeoutMs }));
}

/**
 * Issue #523: a `--single-branch` clone only tracks `ref` (remote.origin.fetch names that one
 * branch), so the work branch never gets `refs/remotes/origin/<branch>` — and a later
 * `git push --force-with-lease` (the agent amending its own PR branch) is rejected as
 * "stale info" because git has no lease to compare against. Add the work branch to the fetch
 * refspecs (as a glob, so fetching before the first push still works) so a push updates its tracking ref and a lease force-push behaves like on a full clone.
 * Best-effort and local only (no network).
 */
export function trackWorkBranch(runGitFn, workspaceDir, gitEnv, branch, timeoutMs = 5000) {
  if (typeof branch !== 'string' || !branch || branch.startsWith('-') || /[\s*:?[\\^~]/.test(branch)) return false;
  // A glob (`<branch>*`), not an exact refspec: an exact configured refspec makes every plain
  // `git fetch origin` fail with "couldn't find remote ref" until the work branch is first pushed,
  // whereas a glob matching nothing is fine. Over-matching only tracks a few extra branches.
  const want = `+refs/heads/${branch}*:refs/remotes/origin/${branch}*`;
  const cur = runGitFn(['config', '--get-all', 'remote.origin.fetch'], { cwd: workspaceDir, env: gitEnv, timeoutMs });
  if (cur.status !== 0) return false; // no origin fetch config at all — leave it alone
  const specs = String(cur.stdout || '').split('\n').map((s) => s.trim().replace(/^\+/, '')).filter(Boolean);
  if (specs.includes(want.slice(1)) || specs.includes('refs/heads/*:refs/remotes/origin/*')) return false;
  return runGitFn(['config', '--add', 'remote.origin.fetch', want], { cwd: workspaceDir, env: gitEnv, timeoutMs }).status === 0;
}
