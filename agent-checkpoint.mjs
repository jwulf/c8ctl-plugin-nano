// WIP checkpoints for ephemeral agent workers (issue #264).
//
// A host-provisioned agent job runs in a throwaway clone. If the worker dies
// mid-run (crash, OOM, preemption, `stop --force`), every UNCOMMITTED change and
// every unpushed local commit dies with it, and the re-activation (#239) can only
// replay the transcript. This module lets the worker periodically snapshot the
// workspace to a deterministic remote ref WITHOUT touching the agent's HEAD,
// index, or branch, and restore that snapshot on the next activation.
//
//   - Snapshot: a "shadow commit" built through a TEMPORARY index
//     (`GIT_INDEX_FILE`): `read-tree HEAD` (or the empty tree on an UNBORN HEAD) →
//     `add -A` (honours .gitignore) → drop deny-listed / oversized paths →
//     `write-tree` → `commit-tree -p HEAD` (parentless when unborn).
//     The agent's own index and refs are never written.
//   - Push: `refs/nano/wip/<elementInstanceKey>` with `--force-with-lease` against
//     the last sha WE pushed, so a zombie prior owner can't clobber a newer run.
//     The snapshot's ancestry carries any unpushed local commits too.
//   - Restore: fetch the ref; if the fresh clone's HEAD is an ancestor of the
//     snapshot's parent, move the branch to that parent (recovering local commits)
//     and lay the snapshot tree down as UNCOMMITTED changes. Otherwise apply the
//     prior run's base→snapshot diff onto the new HEAD (`--3way`), else skip.
//   - Delete the ref after a successful finalize.
//
//   - GC: a throttled background sweep deletes WIP refs past a TTL, or whose
//     element instance the engine reports terminal (orphans from cancelled or
//     never-reactivated jobs).
//
// Mode (`NANO_AGENT_CHECKPOINT`): `auto` (default) runs only for provisioned jobs
// that already push an authenticated working branch; `on` forces it for any
// provisioned job; `off` disables. Everything is BEST-EFFORT: any failure is
// logged and degrades to today's behaviour (transcript-only resume). Git runs
// ASYNC here (not spawnSync) so a slow push never blocks the ACP event loop.

import { spawn } from 'node:child_process';
import { accessSync, constants as fsConstants, existsSync, mkdtempSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, isAbsolute, join } from 'node:path';

export const CHECKPOINT_REF_PREFIX = 'refs/nano/wip/';
export const CHECKPOINT_BASE_TRAILER = 'Nano-Checkpoint-Base';
export const CHECKPOINT_RUN_TRAILER = 'Nano-Checkpoint-Run';
// The RAW (unsanitized) base ref the run was provisioned against (e.g. `main` or
// `feature/foo`). The generated per-run fallback branch embeds only the SANITIZED
// base segment, and distinct real refs can sanitize identically (`feature/foo` and
// `feature-foo` both become `feature-foo`), so the branch name alone cannot prove
// two fallbacks share a base. Restore requires this unambiguous raw identity to
// match before treating a per-run rename as benign; a snapshot that cannot prove
// it (no trailer) is refused rather than patch-restored onto the wrong branch.
export const CHECKPOINT_BASEREF_TRAILER = 'Nano-Checkpoint-BaseRef';
// The symbolic branch HEAD was on when the snapshot was taken. Restore refuses to
// FAST-restore (reset HEAD + recover commits) a snapshot whose branch differs from
// the run's expected working branch, so off-branch commits can never be reset onto
// — and later pushed by finalizeGit to — the wrong branch.
export const CHECKPOINT_BRANCH_TRAILER = 'Nano-Checkpoint-Branch';
// Explicit "HEAD was detached" identity, recorded (instead of an OMITTED trailer)
// when a snapshot is taken off any branch. The `:` makes it an impossible git
// branch name, so it can never equal a real `expectedBranch` and always trips the
// branch-identity guard — a detached snapshot's `parent` may still be an ancestor
// of the run's work-branch tip, so without this it would masquerade as a legacy
// trailerless snapshot and be fast-restored (resetting the work branch onto the
// off-branch commit). Legacy snapshots (created before this trailer existed) carry
// NO trailer at all and keep the prior ancestry-only behaviour.
export const CHECKPOINT_DETACHED_MARKER = 'HEAD:detached';

// Per-run fallback branches provisioning cuts when a job supplies no stable working
// branch: `nano/agent-work/<base>-<runId>`. The `runId` segment makes the name differ
// on EVERY activation, so a checkpoint's branch trailer can never equal the next run's
// expected working branch. That rename is BENIGN — both are ephemeral fallbacks off the
// same base, not a genuine off-branch/detached move — so the restore path treats it
// specially: it still refuses the ancestry-RESET fast path but falls through to the
// non-reset PATCH restore, recovering the fallback job's WIP instead of stranding it.
const FALLBACK_BRANCH_RE = /^nano\/agent-work\//;
// The unique run-token provisioning appends to a generated fallback segment:
// `nano/agent-work/<base>-<runToken>`, where <runToken> is the run's UUID (production)
// or a `run-<token>` workspace basename (the direct-call test fallback). Anchored at the
// END so a <base> that itself contains dashes still parses. Used to validate a benign
// per-run rename on the generated fallback IDENTITY (its <base> AND <runToken>), not
// merely the `nano/agent-work/` namespace prefix — an unrelated or stable branch that
// only lives under that namespace must NOT be mistaken for a per-run fallback rename.
const FALLBACK_UNIQ_RE = /-((?:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})|run-[0-9A-Za-z]+)$/;
// Parse a generated per-run fallback branch into { base, token }, or null when `name`
// is not a generated fallback (missing namespace prefix, or no trailing run-token).
function fallbackBranchParts(name) {
  if (typeof name !== 'string' || !FALLBACK_BRANCH_RE.test(name)) return null;
  const m = name.match(FALLBACK_UNIQ_RE);
  if (!m) return null;
  const base = name.slice('nano/agent-work/'.length, name.length - m[0].length);
  if (!base) return null;
  return { base, token: m[1] };
}

// Canonical git branch-segment sanitizer. Provisioning builds a per-run fallback
// branch `nano/agent-work/${sanitizeBranchSegment(base)}-${sanitizeBranchSegment(runId)}`
// (c8ctl-plugin.js), and the restore path reconstructs that generated run-token to
// validate a benign per-run rename — so both MUST share ONE implementation to avoid
// drift. Exported and consumed by the plugin as the single source of truth.
export function sanitizeBranchSegment(s) {
  const cleaned = String(s == null ? '' : s)
    .replace(/[^0-9A-Za-z._-]+/g, '-') // collapse anything unusual to a dash
    .replace(/\.{2,}/g, '.')            // no doubled dots (git forbids "..")
    .replace(/^[-.]+/, '')              // no leading dot or dash
    .slice(0, 60)                       // bound the segment BEFORE the trailing
    .replace(/[-.]+$/g, '')             // checks, so truncating at char 60 can't
    .replace(/\.lock$/i, 'lock');       // re-introduce a trailing dot/dash or ".lock"
  return cleaned || 'base';
}

const DEFAULTS = Object.freeze({
  minIntervalMs: 60_000,
  intervalMs: 300_000,
  maxFileBytes: 5 * 1024 * 1024,
  gitTimeoutMs: 60_000,
  // Grace window after SIGTERM before escalating to SIGKILL when a git child (or a
  // transport/credential helper it spawned) ignores the polite terminate on
  // timeout/abort — bounds how long the runner can stay pending past its deadline.
  gitKillGraceMs: 5_000,
  flushTimeoutMs: 20_000,
  // Deadline every checkpoint-path SDK call (createElementInstanceVariables, the
  // #295 occurrence/terminal lookups) is bounded by. A seam so a test can drive the
  // timeout deterministically with a tiny value instead of consuming the real 10s of
  // wall clock to observe the cancel-on-timeout behaviour (Copilot review on #296).
  sdkTimeoutMs: 10_000,
  ttlMs: 7 * 24 * 60 * 60 * 1000,
  // Retention for archived (unmerged) fallback-branch tips — see sweepStaleAgentWorkBranches.
  agentWorkArchiveTtlMs: 90 * 24 * 60 * 60 * 1000,
  gcGraceMs: 60 * 60 * 1000,
  gcEveryMs: 60 * 60 * 1000,
});
const MIN_INTERVAL_FLOOR_MS = 5_000;

// Paths that must never leave the worker even if the agent forgot to gitignore
// them. Matched against the repo-relative path (any directory depth).
export const DENY_PATTERNS = Object.freeze([
  // Any basename beginning with `.env` (the documented `.env*` policy): `.env`,
  // `.env.local`, but also `.envrc`, `.envlocal`, … — not just dot-suffixed names.
  /(^|\/)\.env[^/]*$/i,
  /(^|\/)\.npmrc$/i,
  /(^|\/)\.netrc$/i,
  /(^|\/)\.pypirc$/i,
  // The whole `id_` basename family (the documented `id_*` policy): `id_rsa`,
  // `id_ed25519`, but also `id_token`, `id_ed25519_old`, `id_custom`, … so a
  // private key the content scanner does not recognise still never leaves the host.
  /(^|\/)id_[^/]*$/i,
  /\.(pem|key|p12|pfx|jks|keystore)$/i,
  /(^|\/)\.(aws|ssh|gnupg)\//i,
  /(^|\/)credentials(\.json)?$/i,
  /(^|\/)secrets?\.(json|ya?ml|toml)$/i,
  /(^|\/)\.git-credentials$/i,
]);

// Untracked scratch locations (issue #623): agents park throwaway probes there
// (`.scratch/rd.java`). A NEW path under one of these is left out of the snapshot,
// so a resumed agent never inherits it as if it were part of the change. A path the
// base already tracks is not scratch and is snapshotted normally.
export const SCRATCH_PATTERNS = Object.freeze([
  /(^|\/)\.scratch\//,
]);

export function isScratchPath(path) {
  const p = String(path ?? '');
  return SCRATCH_PATTERNS.some((re) => re.test(p));
}

// Paths the repo declares generated (issue #623): the `.gitattributes`
// `linguist-generated` convention. Their drift is regenerated, never restored.
// Returns the subset of `paths` that is generated. Fail-open (an error → none).
export async function generatedPaths(git, paths, env = undefined) {
  if (!paths.length) return new Set();
  const r = await git(['check-attr', '-z', '--stdin', 'linguist-generated'], { env, input: paths.join('\0') + '\0' });
  const set = new Set();
  if (!ok(r)) return set;
  const f = r.stdout.split('\0');
  for (let i = 0; i + 2 < f.length; i += 3) {
    if (f[i + 2] === 'set' || f[i + 2] === 'true') set.add(f[i]);
  }
  return set;
}

export function isDeniedPath(path) {
  const p = String(path ?? '');
  return DENY_PATTERNS.some((re) => re.test(p));
}

// Content patterns for well-known credential formats. A changed file whose text
// matches any of these (or contains a secret value this job was given) is kept
// out of the snapshot.
export const SECRET_CONTENT_PATTERNS = Object.freeze([
  /-----BEGIN [A-Z ]*PRIVATE KEY-----/,
  /\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36,}\b/,
  /\bgithub_pat_[A-Za-z0-9_]{60,}\b/,
  /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/,
  /\bxox[abposr]-[A-Za-z0-9-]{10,}\b/,
  /\bsk-(?:proj-|ant-)?[A-Za-z0-9_-]{32,}\b/,
  /\bAIza[0-9A-Za-z_-]{35}\b/,
  /\bnpm_[A-Za-z0-9]{36}\b/,
]);
export function normalizeSecretValues(values) {
  const out = new Set();
  for (const v of values || []) {
    const s = typeof v === 'string' ? v.trim() : '';
    // Honour EVERY non-empty injected secret value regardless of length. The
    // documented guarantee excludes any changed file whose content contains an
    // injected secret from the checkpoint; dropping short values (the old 8-char
    // floor) would silently let a short `setup.secretRefs` value slip into a WIP
    // ref. Over-excluding a file that merely contains a short secret substring is
    // the safe degradation — leaking a secret is not.
    if (s) out.add(s);
  }
  return [...out];
}

export function containsSecret(text, secretValues = []) {
  const t = String(text ?? '');
  if (!t) return false;
  if (secretValues.some((v) => t.includes(v))) return true;
  return SECRET_CONTENT_PATTERNS.some((re) => re.test(t));
}

// Extract any credentials embedded in a remote URL's userinfo (`user:pass@host`).
// Provisioning deliberately preserves author-supplied userinfo in the origin URL,
// and for such credential-bearing URLs no separate repo token exists — so the URL
// password would otherwise never be in the checkpoint secret-scan set and a changed
// file echoing it could enter the readable WIP ref. Returns the password (and
// username), in BOTH raw and percent-decoded forms, so a file containing either the
// encoded or decoded credential is excluded. Non-HTTP(S) / userinfo-less URLs yield [].
export function credentialsFromUrl(url) {
  const s = typeof url === 'string' ? url.trim() : '';
  if (!s) return [];
  let u;
  try { u = new URL(s); } catch { return []; }
  if (!/^https?:$/i.test(u.protocol)) return [];
  const out = new Set();
  for (const raw of [u.password, u.username]) {
    if (!raw) continue;
    out.add(raw);
    try { const dec = decodeURIComponent(raw); if (dec) out.add(dec); } catch { /* leave raw */ }
  }
  return [...out];
}

const truthy = (v) => /^(1|on|true|yes)$/i.test(String(v ?? '').trim());
const intOr = (v, dflt) => {
  const n = Number.parseInt(String(v ?? ''), 10);
  return Number.isFinite(n) && n >= 0 ? n : dflt;
};

const MODES = new Set(['auto', 'on', 'off']);
export function checkpointMode(value) {
  const v = String(value ?? '').trim().toLowerCase();
  if (!v) return 'auto';
  if (MODES.has(v)) return v;
  if (truthy(v)) return 'on';
  if (/^(0|false|no|disabled?)$/.test(v)) return 'off';
  return 'auto';
}

export function checkpointConfig(env = process.env) {
  const mode = checkpointMode(env.NANO_AGENT_CHECKPOINT);
  return {
    mode,
    enabled: mode !== 'off',
    minIntervalMs: Math.max(MIN_INTERVAL_FLOOR_MS, intOr(env.NANO_AGENT_CHECKPOINT_MIN_INTERVAL_MS, DEFAULTS.minIntervalMs)),
    // 0 disables the safety-net timer (event-driven + final flush only).
    intervalMs: intOr(env.NANO_AGENT_CHECKPOINT_INTERVAL_MS, DEFAULTS.intervalMs),
    maxFileBytes: intOr(env.NANO_AGENT_CHECKPOINT_MAX_FILE_BYTES, DEFAULTS.maxFileBytes),
    ttlMs: intOr(env.NANO_AGENT_CHECKPOINT_TTL_MS, DEFAULTS.ttlMs),
    // Age after which a recovery ref whose run the engine does not know is deleted.
    // 0 (default) keeps it; a ref of an active run is kept whatever this says (#297).
    recoveredUnknownTtlMs: intOr(env.NANO_AGENT_RECOVERED_UNKNOWN_TTL_MS, 0),
    // 0 disables purging archived agent-work tips (they are then kept forever).
    agentWorkArchiveTtlMs: intOr(env.NANO_AGENT_WORK_ARCHIVE_TTL_MS, DEFAULTS.agentWorkArchiveTtlMs),
    gcGraceMs: DEFAULTS.gcGraceMs,
    gcEveryMs: DEFAULTS.gcEveryMs,
    gitTimeoutMs: DEFAULTS.gitTimeoutMs,
    // Exposed so the force-stop path can reserve a drain window: abortRecovery()
    // only SIGTERMs checkpoint git, and createGitRunner grants this grace before
    // SIGKILL — so the recovery race must finish early enough to leave close() a
    // real window to drain the now-terminated git, not the 1ms an expired deadline
    // would otherwise hand it (Copilot review on #296).
    gitKillGraceMs: DEFAULTS.gitKillGraceMs,
    flushTimeoutMs: DEFAULTS.flushTimeoutMs,
    // Floor of 1ms so a test can inject a near-instant deadline; production uses the
    // 10s default when the env var is unset (Copilot review on #296).
    sdkTimeoutMs: Math.max(1, intOr(env.NANO_AGENT_CHECKPOINT_SDK_TIMEOUT_MS, DEFAULTS.sdkTimeoutMs)),
  };
}

// Does this remote URL carry its OWN push authentication, independent of a
// separately-supplied token? Provisioning preserves author-embedded HTTPS
// userinfo (`https://user:pass@host/…`, kept by `authUrl`) and an SSH remote
// (`git@host:path` or `ssh://…`) authenticates through the host SSH agent/config.
// Either can push with NO `repoToken`, so token presence alone under-detects an
// authenticated clone and would silently skip default-on checkpointing.
export function isAuthenticatedRemote(url) {
  const s = String(url ?? '').trim();
  if (!s) return false;
  // scp-like SSH syntax `[user@]host:path` (no URL scheme).
  if (/^[^/@]+@[^/:]+:/.test(s)) return true;
  try {
    const u = new URL(s);
    if (u.protocol === 'ssh:') return true;
    if ((u.protocol === 'https:' || u.protocol === 'http:') && (u.username || u.password)) return true;
  } catch { /* not a parseable URL — no embedded auth we can recognize */ }
  return false;
}

// Should this job checkpoint? `auto` only when the job already publishes its work:
// a provisioned, authenticated clone on a symbolic working branch that pushes.
export function checkpointEligibility({ mode, provisioned, envelope, token }) {
  if (mode === 'off') return { enabled: false, reason: 'NANO_AGENT_CHECKPOINT=off' };
  if (!provisioned?.workspaceDir) return { enabled: false, reason: 'no provisioned workspace' };
  if (mode === 'on') return { enabled: true, reason: 'NANO_AGENT_CHECKPOINT=on' };
  const push = envelope?.branch?.push;
  if (push === false || /^(false|0|no|off)$/i.test(String(push ?? ''))) return { enabled: false, reason: 'job does not push (branch.push=false)' };
  // Authentication is NOT synonymous with a token: provisioning also authenticates
  // via author-embedded HTTPS userinfo or an SSH remote. Prefer provisioning's own
  // authentication result when it stamped one; else fall back to token presence or
  // recognizing an authenticated remote URL form.
  const authenticated = provisioned?.authenticated === true
    || !!token
    || isAuthenticatedRemote(envelope?.repository?.url);
  if (!authenticated) return { enabled: false, reason: 'anonymous clone (no push credentials)' };
  if (!provisioned.workingBranch) return { enabled: false, reason: 'detached checkout (no working branch)' };
  return { enabled: true, reason: 'auto: job pushes an authenticated working branch' };
}

export function checkpointRef(elementInstanceKey) {
  const key = String(elementInstanceKey ?? '').trim();
  return /^[0-9A-Za-z_-]{1,128}$/.test(key) ? `${CHECKPOINT_REF_PREFIX}${key}` : null;
}

// Durable "recovery" refs (#295) live OUTSIDE the WIP namespace so a snapshot promoted
// here on an SLA-cancel or force-stop is GC-PROOF against the per-checkpoint reap — it
// survives the WIP cleanup so the human escalation can be answered and the run resumed.
// It is NOT immortal: the orphan sweep reclaims it once the engine confirms that the run
// is finished (`makeRecoveredRefProbe`). Unlike a WIP ref, its age alone never authorises
// deleting it (issue #297): an escalation can wait for a human longer than any TTL.
export const RECOVERED_REF_PREFIX = 'refs/nano/recovered/';
// Shared root of every nano-managed ref namespace, and the full set the orphan GC reaps.
export const NANO_REF_ROOT = 'refs/nano/';
export const SWEPT_REF_PREFIXES = Object.freeze([CHECKPOINT_REF_PREFIX, RECOVERED_REF_PREFIX]);
export function recoveredCheckpointRef(elementInstanceKey) {
  const key = String(elementInstanceKey ?? '').trim();
  return /^[0-9A-Za-z_-]{1,128}$/.test(key) ? `${RECOVERED_REF_PREFIX}${key}` : null;
}

// A resumed run re-enters the task as a NEW element instance with a new key, so the
// deterministic `refs/nano/wip/<newKey>` is empty even though the interrupted run
// pushed `refs/nano/wip/<oldKey>` (#295). The predecessor writes its ref into a
// PROCESS-scoped `resumeFromCheckpoint` variable (survives element re-entry); on
// resume the new run reads it here, fetches that ref and adopts it under the new
// key. Returns the predecessor WIP ref, or null when absent / malformed / the same
// ref this run already owns.
//
// `resumeFromCheckpoint` is ONE process-scoped slot shared by every agent task in
// the process, so it must be correlated to THIS task before adoption (Copilot
// review on #295): in a process with parallel/sequential agent tasks, whichever
// task checkpointed last overwrites the slot, and an un-correlated read could adopt
// ANOTHER task's repository state. The writer stamps the producing task's
// `elementId`; when the current job's `elementId` is supplied here, a recorded
// `elementId` that DIFFERS is refused (returns null). A recorded `elementId` that
// is absent/null (an older writer, or a writer whose job carried no elementId) is
// still adopted — refusing it would break the very resume #295 exists to support —
// and when the caller passes no `elementId` the correlation is simply skipped
// (legacy callers/tests). Task identity is `elementId`, NOT the recorded
// `elementInstanceKey`: a resume re-enters as a NEW element instance, so the
// instance key always differs and can never correlate.
export function predecessorCheckpointRef(variables, selfRef = null, elementId = null) {
  const v = variables && typeof variables === 'object' ? variables.resumeFromCheckpoint : null;
  const ref = typeof v === 'string' ? v : (v && typeof v === 'object' ? v.ref : null);
  const s = typeof ref === 'string' ? ref.trim() : '';
  // Accept a WIP ref (the normal per-checkpoint pointer) OR a GC-proof recovery ref
  // (`refs/nano/recovered/<eik>`). The recovery ref is what an SLA-cancelled /
  // force-stopped run writes here (Copilot review on #296, AC3): its element is
  // terminated before buildResultEnvelope runs, so the process-scoped slot is the
  // durable path that lets the resumed run discover the recovery point. Both are
  // adopted identically below (fetch + restore are ref-agnostic).
  const prefix = s.startsWith(CHECKPOINT_REF_PREFIX) ? CHECKPOINT_REF_PREFIX
    : (s.startsWith(RECOVERED_REF_PREFIX) ? RECOVERED_REF_PREFIX : null);
  if (!s || !prefix) return null;
  const key = s.slice(prefix.length);
  if (!/^[0-9A-Za-z_-]{1,128}$/.test(key)) return null;
  if (s === selfRef) return null;
  // Correlation gate: only a POSITIVE mismatch on a present recorded elementId
  // refuses adoption. A missing recorded elementId (legacy/elementId-less writer)
  // or a missing caller elementId (correlation unavailable) both fall through.
  if (elementId != null && v && typeof v === 'object') {
    const recorded = typeof v.elementId === 'string' ? v.elementId : null;
    if (recorded != null && recorded !== elementId) return null;
  }
  return s;
}

// Push `sha` to `ref` on `remote`, FENCED so a slower/stale activation can never
// blind-overwrite a newer run's state (Copilot review on #296). A plain `+<sha>:<ref>`
// force let whichever writer ran LAST win, so a zombie prior activation could clobber
// the recovery point of the newer run that superseded it — the exact failure the WIP
// path already guards against with `--force-with-lease`. `expectSha` is the remote sha
// this run believes `ref` holds and the write is leased against it:
//   - '' (default) demands the ref be ABSENT — "create-only". Used to ADOPT a
//     predecessor's checkpoint under THIS run's own key (#295): if a concurrent
//     activation already populated the key the lease is lost and we keep theirs.
//   - a non-empty sha only overwrites while `ref` still points at exactly that sha —
//     used to promote a GC-proof recovery ref over the value we OBSERVED, so a stale
//     activation that observed an older/absent value loses the lease once a newer run
//     moved the ref.
//   - `null` keeps the legacy unconditional force (no caller uses it; kept for tests).
// A lease mismatch means another writer moved `ref` first: returns
// { ok:false, staleLease:true, error } and leaves their state intact. Other failures
// return { ok:false, error }.
export async function pushNamedRef({ git, ref, sha, remote = 'origin', expectSha = '' }) {
  if (!ref || !sha) return { ok: false, error: 'missing ref or sha' };
  const args = expectSha != null
    ? ['push', '--quiet', '--no-verify', `--force-with-lease=${ref}:${expectSha}`, remote, `${sha}:${ref}`]
    : ['push', '--quiet', '--no-verify', remote, `+${sha}:${ref}`];
  const r = await git(args);
  if (ok(r)) return { ok: true };
  const text = `${r.stderr}\n${r.stdout}`;
  if (expectSha != null && classifyPushFailure(text) === 'lease') {
    return { ok: false, staleLease: true, error: errText(r) };
  }
  return { ok: false, error: errText(r) };
}

// Observe the sha `ref` currently holds on `remote` ('' when absent/unreadable), so a
// fenced `pushNamedRef` can lease against it. Best-effort: any ls-remote failure
// returns '' (create-only semantics — fail closed, never blind-overwrite).
export async function observeRemoteRefSha({ git, ref, remote = 'origin' }) {
  try {
    const r = await git(['ls-remote', '--quiet', remote, ref]);
    if (!ok(r)) return '';
    const first = String(r.stdout ?? '').trim().split(/\s+/)[0] || '';
    return /^[0-9a-f]{7,64}$/i.test(first) ? first : '';
  } catch { return ''; }
}

// Build the orphan predicate the GC sweep consults (#295). A WIP ref is an orphan
// ONLY when its element instance is terminal AND — when a process-instance reader is
// available — its PROCESS instance is also finished. An element cancelled by an SLA
// boundary timer inside a STILL-ACTIVE process is pending human escalation/resume,
// NOT an orphan, so it must be spared (the TTL stays the final backstop). Any
// unknown / unreachable lookup (404, a foreign engine, a missing field, a thrown
// error) returns false so only the TTL reclaims it — losing a recoverable checkpoint
// is never worth an eager delete. `getElementInstance`/`getProcessInstance` are
// injected (key → instance object with a `state`), so this is deterministically
// unit-testable without the SDK. Returns null when element lookups are unavailable
// (the sweep then reclaims purely by TTL).
// The probe takes the sweep's abort signal: it is handed to each reader, and no further
// lookup starts once it has fired (the answer is then false).
/**
 * @param {{ getElementInstance?: (key: string, signal?: AbortSignal | null) => Promise<any>, getProcessInstance?: ((pik: string, signal?: AbortSignal | null) => Promise<any>) | null }} [readers]
 * @returns {((key: string, signal?: AbortSignal | null) => Promise<boolean>) | null}
 */
export function makeOrphanProbe({ getElementInstance, getProcessInstance = null } = {}) {
  if (typeof getElementInstance !== 'function') return null;
  const terminal = (s) => s === 'COMPLETED' || s === 'TERMINATED' || s === 'CANCELED';
  return async (key, signal = null) => {
    if (signal?.aborted) return false;
    let ei;
    try { ei = await getElementInstance(key, signal); } catch { return false; }
    if (!(ei?.state === 'COMPLETED' || ei?.state === 'TERMINATED')) return false;
    // Element is terminal. Without a process reader, keep the legacy element-only
    // behaviour; with one, require the process to be finished too.
    if (typeof getProcessInstance !== 'function') return true;
    const pik = ei?.processInstanceKey ?? ei?.processInstanceId ?? null;
    // Can't identify / reach the process → cannot PROVE it is finished, so spare the
    // ref (recoverable until the TTL) rather than delete a possibly-active run's WIP.
    if (pik == null || signal?.aborted) return false;
    let pi;
    try { pi = await getProcessInstance(pik, signal); } catch { return false; }
    return terminal(pi?.state);
  };
}

// The state of the run behind a recovery ref (issue #297): 'finished', 'active' or
// 'unknown'. Stricter than `makeOrphanProbe`, because a recovery ref may be the only copy
// a resume can use: 'finished' needs a terminal element AND a terminal process AND, for a
// called process, terminal callers up to the root. Every failed, missing or incomplete
// lookup is 'unknown', and a host SDK without process lookup can never answer 'finished'.
// The sweep's abort signal is handed to each reader and stops the walk between lookups.
const MAX_CALLER_DEPTH = 16;
/**
 * @param {{ getElementInstance?: (key: string, signal?: AbortSignal | null) => Promise<any>, getProcessInstance?: ((pik: string, signal?: AbortSignal | null) => Promise<any>) | null }} [readers]
 * @returns {(key: string, signal?: AbortSignal | null) => Promise<'finished' | 'active' | 'unknown'>}
 */
export function makeRecoveredRefProbe({ getElementInstance, getProcessInstance = null } = {}) {
  const stateOf = (s, terminal) => (terminal.includes(s) ? 'finished' : (s ? 'active' : 'unknown'));
  return async (key, signal = null) => {
    if (signal?.aborted || typeof getElementInstance !== 'function' || typeof getProcessInstance !== 'function') return 'unknown';
    try {
      const ei = await getElementInstance(key, signal);
      const element = stateOf(ei?.state, ['COMPLETED', 'TERMINATED']);
      if (element !== 'finished') return element;
      let pik = ei?.processInstanceKey ?? null;
      for (let depth = 0; pik != null && depth < MAX_CALLER_DEPTH; depth++) {
        if (signal?.aborted) return 'unknown';
        const pi = await getProcessInstance(String(pik), signal);
        const process = stateOf(pi?.state, ['COMPLETED', 'TERMINATED', 'CANCELED']);
        if (process !== 'finished') return process;
        const caller = pi.rootProcessInstanceKey ?? pi.parentProcessInstanceKey ?? null;
        if (caller == null || String(caller) === String(pik)) return 'finished';
        pik = caller;
      }
    } catch { /* unreachable, 404, foreign engine */ }
    return 'unknown';
  };
}

// #295 ambiguity guard (scope decided on nanobpmn/nano-workforce#891). The
// predecessor checkpoint is correlated to THIS task by its STATIC `elementId`, which
// is NOT unique when one agent-task element runs as PARALLEL multi-instance within a
// single process instance: N concurrent occurrences share the elementId AND the one
// process-scoped `resumeFromCheckpoint` slot, so a last-writer-wins read could make a
// resumed occurrence adopt a SIBLING occurrence's repository state. Parallel MI of a
// single agent-task element is OUT OF SCOPE for resume (no nano-workforce process fans
// one agent-task element out in parallel within a single instance — plan-fanout's
// parallel `implement` MI calls a separate CHILD process, delivery graphs fan out to
// DISTINCT elementIds, and review rounds / retries are sequential).
//
// Copilot review on #296 (r4244212483): the earlier "count ACTIVE occurrences" probe
// could NOT actually make a wrong adoption impossible, so it has been REMOVED as an
// adoption gate. Counting active instances never establishes occurrence identity:
//   - the search is explicitly allowed to return ZERO from index lag (`consistency
//     waitUpToMs: 0`), and that same lag can hide a genuinely-active sibling; and
//   - even on a fresh index, a sibling that already went TERMINAL drops out of the
//     `state:'ACTIVE'` result yet may have been the LAST WRITER of the shared
//     process-scoped slot — so `items.length <= 1` can still adopt that sibling's
//     checkpoint.
// Because a self-recorded (object) predecessor is correlated ONLY by the ambiguous
// static elementId, NO engine query can prove it names THIS occurrence. The guard
// therefore FAILS CLOSED BY CONSTRUCTION: it always reports `{ safe:false }`, so the
// caller never auto-adopts a self-record. The ONLY predecessor this run trusts is the
// EXPLICIT, occurrence-authoritative ref the process delivers as a bare STRING
// (`resumeRefIsExplicit`, nano-workforce#891 option 2) — the process's exact choice of
// predecessor for THIS occurrence. Until #891 delivers that, a resume starts clean
// (transcript-only) rather than risk restoring a sibling occurrence's state.
//
// Kept exported (and still returning a probe) for backward compatibility and so the
// diagnostics/tests can observe the refusal reason; it no longer consults the engine.
export function makeOccurrenceGuard() {
  return async () => ({
    safe: false,
    candidates: [],
    reason: 'an elementId-correlated self-record cannot establish occurrence identity (parallel multi-instance shares the elementId and the resume slot); only an explicit occurrence-authoritative ref is adopted',
  });
}

// The resume slot carries EITHER the predecessor's self-stamped record (a structured
// object `{ ref, elementId, ... }` the plugin writes at the process scope) OR — once
// the process delivers it (nanobpmn/nano-workforce#891, option 2) — an EXPLICIT,
// occurrence-authoritative ref as a bare STRING. An explicit ref is the process's exact
// choice of predecessor for THIS occurrence, so it bypasses the elementId correlation
// AND the ambiguity guard (which exist only because a self-record cannot identify the
// occurrence). A self-record (object) is correlated by elementId and gated by the
// guard. This lets #891 plug in with NO further plugin change: deliver a bare ref string
// and the restore path trusts it; until then the elementId-correlated self-record path
// (with the guard) is used. Returns true only for a bare, well-formed ref string in
// EITHER supported checkpoint namespace — the WIP prefix (a normal per-checkpoint
// pointer) OR the GC-proof recovered prefix (`refs/nano/recovered/<eik>`, the explicit
// pointer an SLA-cancelled run leaves). Both are occurrence-authoritative when delivered
// as a bare string, so both bypass the guard; restricting this to the WIP prefix would
// route a recovered pointer through the ambiguity guard and reject it whenever the host
// SDK can't prove uniqueness (Copilot review on #296). The suffix is validated against
// the same elementInstanceKey shape `checkpointRef`/`recoveredCheckpointRef` enforce
// (`/^[0-9A-Za-z_-]{1,128}$/`), so a malformed ref such as `refs/nano/wip/bad/key` is
// NOT occurrence-authoritative — this predicate is an authorization boundary (it decides
// whether the ambiguity guard is bypassed), so it must not trust a ref the canonical
// builders would never mint (Copilot review on #296).
export function resumeRefIsExplicit(variables) {
  const v = variables && typeof variables === 'object' ? variables.resumeFromCheckpoint : null;
  if (typeof v !== 'string') return false;
  const s = v.trim();
  const prefix = s.startsWith(CHECKPOINT_REF_PREFIX) ? CHECKPOINT_REF_PREFIX
    : (s.startsWith(RECOVERED_REF_PREFIX) ? RECOVERED_REF_PREFIX : null);
  if (!prefix) return false;
  return /^[0-9A-Za-z_-]{1,128}$/.test(s.slice(prefix.length));
}

// Never let git invoke the host's configured credential helper for our remote
// checkpoint ops. The job token is delivered ONLY via GIT_ASKPASS; a configured
// helper such as `store` would otherwise reuse or PERSIST that token to disk on a
// push/fetch/delete. Suppress it on EVERY invocation (mirrors the provisioning
// path's `credential.helper=` at clone/fetch/push) — it is a no-op for local ops,
// so baking it into the runner guarantees no remote checkpoint op (main runner,
// scratch-repo delete, or GC sweep) is ever missed. Preserves askpass-only secrets.
const CRED_SUPPRESS = ['-c', 'credential.helper='];

// Async git runner: `git(args, { env?, input? })` → { status, stdout, stderr }.
// An optional `signal` (AbortSignal) makes the runner CANCELLABLE: once it aborts,
// any in-flight child is killed and every subsequent invocation fails fast instead
// of spawning. This lets a bounded background job (e.g. the GC sweep) be TORN DOWN
// deterministically rather than abandoned to keep running git against a workspace
// the caller is about to reap.
// Issue #743: the message a runner reports (and the checkpoint paths log) when the
// workspace it runs in no longer exists. Node reports a missing spawn `cwd` as
// `spawn git ENOENT`, which reads like a missing git binary; say what happened.
export const WORKSPACE_GONE_MESSAGE = 'workspace already removed — nothing to checkpoint';
export const isWorkspaceGone = (r) => !!(r && r.workspaceGone);

// Issue #743: resolve the ABSOLUTE git binary from the worker's own PATH (the same
// git the rest of the worker runs), so a job env with a stripped/rewritten PATH, or
// a per-job shim dir that was already reaped, cannot turn into `spawn git ENOENT`.
// Cached per PATH value; falls back to a bare `git` when nothing resolves.
const gitPathCache = new Map();
export function resolveWorkerGit(basePath = process.env.PATH || '') {
  if (gitPathCache.has(basePath)) return gitPathCache.get(basePath);
  let found = 'git';
  const names = process.platform === 'win32' ? ['git.exe', 'git.cmd', 'git'] : ['git'];
  outer: for (const d of String(basePath).split(delimiter)) {
    if (!d || !isAbsolute(d)) continue;
    for (const n of names) {
      const p = join(d, n);
      try { accessSync(p, fsConstants.X_OK); if (statSync(p).isFile()) { found = p; break outer; } } catch { /* next */ }
    }
  }
  gitPathCache.set(basePath, found);
  return found;
}

export function createGitRunner({ cwd, env = process.env, timeoutMs = DEFAULTS.gitTimeoutMs, killGraceMs = DEFAULTS.gitKillGraceMs, signal, gitPath = undefined, logger = null } = {}) {
  const gitBin = gitPath || resolveWorkerGit();
  return (args, opts = {}) => new Promise((resolve) => {
    if (signal?.aborted) {
      resolve({ status: null, stdout: '', stderr: '[aborted]' });
      return;
    }
    // Issue #743: a removed workspace is reported plainly, never as `spawn git ENOENT`.
    if (cwd && !existsSync(cwd)) {
      resolve({ status: null, stdout: '', stderr: `${WORKSPACE_GONE_MESSAGE} (cwd ${cwd} does not exist)`, workspaceGone: true });
      return;
    }
    let child;
    try {
      // `detached` makes the child a process-group leader on POSIX, so a timeout or
      // abort can signal the WHOLE group (git plus any transport / credential helper
      // it spawned) via a negative pid — a transport that ignores git's own SIGTERM
      // would otherwise keep the stdio pipes open so `close` never fires, stranding
      // the runner past `gitTimeoutMs`.
      child = spawn(gitBin, [...CRED_SUPPRESS, ...args], {
        cwd,
        env: { ...env, ...(opts.env || {}) },
        stdio: ['pipe', 'pipe', 'pipe'],
        detached: process.platform !== 'win32',
      });
    } catch (err) {
      resolve({ status: null, stdout: '', stderr: String(err?.message || err) });
      return;
    }
    let stdout = '';
    let stderr = '';
    let killTimer = null;
    // Signal the child's whole PROCESS GROUP (negative pid, where `detached` made it
    // the leader); fall back to the single pid on Windows or if the group signal
    // fails (e.g. the child already reaped).
    const killGroup = (sig) => {
      const pid = child.pid;
      if (process.platform !== 'win32' && typeof pid === 'number') {
        try { process.kill(-pid, sig); return; } catch { /* fall through */ }
      }
      try { child.kill(sig); } catch { /* already gone */ }
    };
    // Bounded, ESCALATING termination: SIGTERM, then SIGKILL after a grace window if
    // the group is still alive, so the child is guaranteed to exit and `close` fires
    // — the runner settles only once all child I/O has closed, never hangs.
    const terminate = () => {
      killGroup('SIGTERM');
      if (!killTimer) {
        killTimer = setTimeout(() => killGroup('SIGKILL'), opts.killGraceMs ?? killGraceMs);
        killTimer.unref?.();
      }
    };
    const timer = setTimeout(() => { stderr += '\n[timed out]'; terminate(); }, opts.timeoutMs ?? timeoutMs);
    timer.unref?.();
    let aborted = false;
    const onAbort = () => { if (aborted) return; aborted = true; stderr += '\n[aborted]'; terminate(); };
    signal?.addEventListener?.('abort', onAbort, { once: true });
    // `maxStdoutBytes` ends a command whose output the agent decides and the worker holds in memory.
    let stdoutBytes = 0;
    let tooMuch = false;
    child.stdout.on('data', (d) => {
      if (tooMuch) return;
      stdoutBytes += d.length;
      if (stdoutBytes > (opts.maxStdoutBytes ?? Infinity)) { tooMuch = true; stdout = ''; stderr += `\n[more than ${opts.maxStdoutBytes} bytes of output]`; terminate(); return; }
      stdout += d;
    });
    child.stderr.on('data', (d) => { stderr += d; });
    let workspaceGone = false;
    child.on('error', (err) => {
      if (err?.code === 'ENOENT') {
        // Issue #743: Node reports a missing cwd as ENOENT for the command. Log the
        // cwd and whether it exists so the cause is visible.
        const cwdExists = cwd ? existsSync(cwd) : true;
        if (!cwdExists) { workspaceGone = true; stderr += `${WORKSPACE_GONE_MESSAGE} (cwd ${cwd} was removed)`; return; }
        stderr += `${String(err?.message || err)} (git ${gitBin}; cwd ${cwd || process.cwd()} exists)`;
        logger?.warn?.(`git spawn failed: ${err.message} — git ${gitBin}, cwd ${cwd || process.cwd()} exists`);
        return;
      }
      stderr += String(err?.message || err);
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      if (killTimer) clearTimeout(killTimer);
      signal?.removeEventListener?.('abort', onAbort);
      // An aborted op never reports success, even if the child won the race and
      // exited 0 before the SIGTERM landed.
      resolve({ status: aborted || tooMuch ? null : code, stdout, stderr, ...(workspaceGone ? { workspaceGone: true } : {}) });
    });
    // An `AbortSignal` does NOT replay an abort that already fired: one that lands in
    // the window between the fast-path guard at entry and `addEventListener` above is
    // never delivered to `onAbort`, so the child would otherwise run to its normal
    // timeout — holding a workspace the caller is reaping open for up to `timeoutMs`.
    // Recheck now, with all handlers wired, so a race-landed abort still tears the
    // child down immediately. (`onAbort` is idempotent with the `once` listener.)
    if (signal?.aborted) onAbort();
    if (opts.input != null) child.stdin.end(opts.input); else child.stdin.end();
  });
}

const ok = (r) => r && r.status === 0;
const out = (r) => (r?.stdout || '').trim();
// Redact HTTPS/HTTP URL userinfo (`user:pass@host` → `***@host`) before any git
// diagnostic reaches a log or result. Git echoes the origin URL in some failure
// messages, and a provisioned remote can carry the token in its userinfo.
export const redactUrlUserinfo = (s) => String(s).replace(/(https?:\/\/)[^/@\s]+@/gi, '$1***@');
const errText = (r) => redactUrlUserinfo((r?.stderr || r?.stdout || '').trim()).split('\n').slice(-3).join(' | ').slice(0, 400);

// Build a shadow commit of the working tree. Never writes the real index/refs.
// Returns { sha, tree, head, excluded } or { skipped: reason }.
export async function snapshotWorktree({ git, baseSha = '', baseRefName = '', runId = '', lastTree = null, maxFileBytes = DEFAULTS.maxFileBytes, secretValues = [], message = 'nano: WIP checkpoint' }) {
  const head = await git(['rev-parse', '--verify', '-q', 'HEAD']);
  if (isWorkspaceGone(head)) return { skipped: WORKSPACE_GONE_MESSAGE, workspaceGone: true };
  // An UNBORN HEAD (a fresh clone of an empty repo, or before the agent's first
  // commit) has no HEAD commit, yet provisioning treats such a clone as pushable —
  // so pre-first-commit WIP is checkpoint-ELIGIBLE and must not be silently dropped.
  // We snapshot the working tree as a PARENTLESS shadow commit (diffed against the
  // empty tree) that `restoreCheckpoint` lays back onto a fresh unborn clone.
  const unborn = !ok(head);
  const headSha = unborn ? '' : out(head);
  // The symbolic branch HEAD is on right now. When HEAD is DETACHED there is no
  // branch, so we record an explicit detached marker (not an omitted trailer):
  // that distinguishes a genuinely off-branch snapshot from a legacy trailerless
  // one, so a later restore refuses to fast-restore it onto the run's work branch
  // (which would otherwise reset the work branch to the detached/off-branch commit).
  const symbolicBranch = out(await git(['symbolic-ref', '--short', '-q', 'HEAD'])) || CHECKPOINT_DETACHED_MARKER;
  const dir = mkdtempSync(join(tmpdir(), 'nano-ckpt-'));
  const env = { GIT_INDEX_FILE: join(dir, 'index') };
  try {
    // For an unborn HEAD there is no HEAD tree to seed from / diff against, so use
    // git's empty tree (computed for the repo's object format). `git read-tree`,
    // `git diff --cached` and the path-limited `git reset` all accept a tree-ish, so
    // the same code path serves born and unborn snapshots with only `baseRef` swapped.
    const emptyTree = out(await git(['hash-object', '-t', 'tree', '--stdin'], { input: '' })) || '4b825dc642cb6eb9a060e54bf8d69288fbee4904';
    const baseRef = unborn ? emptyTree : 'HEAD';
    let r = await git(['read-tree', baseRef], { env });
    if (isWorkspaceGone(r)) return { skipped: WORKSPACE_GONE_MESSAGE, workspaceGone: true };
    if (!ok(r)) return { skipped: `read-tree failed: ${errText(r)}` };
    r = await git(['add', '-A'], { env });
    if (!ok(r)) return { skipped: `add failed: ${errText(r)}` };

    // AMT (added/modified/type-changed), NOT D: a type change (e.g. a tracked
    // symlink/submodule replaced by a regular file) is staged by `add -A` and
    // enters the written tree, so it must be scanned against the deny-list, size
    // limit and secret-content check too — excluding T would let it bypass them.
    const changed = await git(['diff', '--cached', '--name-only', '--no-renames', '-z', '--diff-filter=AMT', baseRef], { env });
    if (!ok(changed)) return { skipped: `diff failed: ${errText(changed)}` };
    const excluded = [];
    const changedPaths = changed.stdout.split('\0').filter(Boolean);
    // New (untracked-at-base) paths, for the scratch rule.
    const added = await git(['diff', '--cached', '--name-only', '--no-renames', '-z', '--diff-filter=A', baseRef], { env });
    const addedSet = new Set(ok(added) ? added.stdout.split('\0').filter(Boolean) : []);
    // Deleted tracked paths (D) never reach the blob/secret scan (nothing to read),
    // but a deleted GENERATED file must be reverted too, or resume deletes it again.
    const deleted = await git(['diff', '--cached', '--name-only', '--no-renames', '-z', '--diff-filter=D', baseRef], { env });
    if (!ok(deleted)) return { skipped: `diff failed: ${errText(deleted)}` };
    const deletedPaths = deleted.stdout.split('\0').filter(Boolean);
    const generated = await generatedPaths(git, [...changedPaths, ...deletedPaths], env);
    for (const path of deletedPaths) if (generated.has(path)) excluded.push({ path, why: 'generated' });
    for (const path of changedPaths) {
      let why = isDeniedPath(path) ? 'denied' : null;
      if (!why && addedSet.has(path) && isScratchPath(path)) why = 'scratch';
      if (!why && generated.has(path)) why = 'generated';
      if (!why) {
        const size = await git(['cat-file', '-s', `:${path}`], { env });
        if (maxFileBytes > 0 && ok(size) && Number(out(size)) > maxFileBytes) why = 'too-large';
        else {
          const blob = await git(['cat-file', 'blob', `:${path}`], { env });
          if (!ok(blob)) why = 'unreadable';
          else if (containsSecret(blob.stdout, secretValues)) why = 'secret-content';
        }
      }
      if (why) excluded.push({ path, why });
    }
    if (excluded.length) {
      // Revert excluded paths to their base state in the temp index (drops new ones).
      r = await git(['--literal-pathspecs', 'reset', '-q', baseRef, '--', ...excluded.map((e) => e.path)], { env });
      if (!ok(r)) return { skipped: `exclude failed: ${errText(r)}` };
    }

    const tree = await git(['write-tree'], { env });
    if (!ok(tree)) return { skipped: `write-tree failed: ${errText(tree)}` };
    const treeSha = out(tree);
    if (lastTree && treeSha === lastTree.tree && headSha === lastTree.head) return { skipped: 'unchanged' };
    const headTree = unborn ? emptyTree : out(await git(['rev-parse', 'HEAD^{tree}']));
    // "Clean" (nothing worth a WIP ref) means the working tree matches HEAD AND the
    // committed state is already safe on the remote. With a known base that is
    // `headSha === baseSha` (HEAD is the base, no local commits). But an EMPTY-base
    // run (`!baseSha`, a fresh clone of an empty repo) is only clean while HEAD is
    // still UNBORN: once the agent lands its first local commit, `treeSha === headTree`
    // again, yet that commit is unpushed — skipping it would lose it if the worker
    // dies before the branch push, so snapshot it (recoverable via the WIP ref).
    if (treeSha === headTree && (baseSha ? headSha === baseSha : unborn)) return { skipped: 'clean' };

    const trailers = [
      baseSha ? `${CHECKPOINT_BASE_TRAILER}: ${baseSha}` : '',
      // A ref name never contains whitespace, so a single-token value is the only
      // valid shape — guard against anything else so a malformed value can neither
      // inject an extra trailer line nor be silently truncated on read-back.
      /^\S+$/.test(baseRefName) ? `${CHECKPOINT_BASEREF_TRAILER}: ${baseRefName}` : '',
      runId ? `${CHECKPOINT_RUN_TRAILER}: ${runId}` : '',
      symbolicBranch ? `${CHECKPOINT_BRANCH_TRAILER}: ${symbolicBranch}` : '',
    ].filter(Boolean).join('\n');
    const body = `${message}\n\n${trailers}\n`;
    // A born snapshot descends from HEAD; an unborn one is PARENTLESS (there is no
    // HEAD commit) — `restoreCheckpoint` keys the unborn-restore path off that.
    const commit = await git(unborn ? ['commit-tree', treeSha] : ['commit-tree', treeSha, '-p', headSha], { input: body });
    if (!ok(commit)) return { skipped: `commit-tree failed: ${errText(commit)}` };
    return { sha: out(commit), tree: treeSha, head: headSha, excluded };
  } finally {
    try { rmSync(dir, { recursive: true, force: true }); } catch { /* best effort */ }
  }
}

// Push `sha` to `ref`. `expectSha` is the last sha we believe the remote holds
// ('' = must not exist). Returns { ok, rejected?, error? }.
// Why did a push fail?
//   lease     — our --force-with-lease expectation was stale (another writer moved the ref)
//   policy    — the remote refused it (repository rules, secret push protection, hooks)
//   auth      — no permission / bad credentials
//   transient — anything else (network, timeout); worth retrying later
export function classifyPushFailure(text) {
  const t = String(text ?? '');
  if (/\(stale info\)/i.test(t)) return 'lease';
  if (/remote rejected|GH0\d\d|push protection|repository rule|pre-receive hook|protected ref|declined/i.test(t)) return 'policy';
  if (/permission (to .* )?denied|403|authentication failed|could not read username|invalid username or password|access denied|not authorized/i.test(t)) return 'auth';
  if (/! \[rejected\]/i.test(t)) return 'lease';
  return 'transient';
}

export async function pushCheckpoint({ git, ref, sha, expectSha = '', remote = 'origin' }) {
  const r = await git(['push', '--quiet', '--no-verify', `--force-with-lease=${ref}:${expectSha}`, remote, `${sha}:${ref}`]);
  if (ok(r)) return { ok: true };
  const kind = classifyPushFailure(`${r.stderr}\n${r.stdout}`);
  return { ok: false, kind, rejected: kind === 'lease', error: errText(r) };
}

// Delete `ref`. When `expectSha` is a non-null string the delete is FENCED with
// `--force-with-lease=<ref>:<expectSha>` so it only removes the ref while it still
// holds the SHA this run owns: an older activation that finishes after a newer one
// took over the same element-instance ref can no longer delete the newer worker's
// recoverable WIP. A lease mismatch (the ref moved on) returns `{ staleLease:true }`
// and leaves the ref intact for its new owner. `expectSha = ''` demands the ref not
// exist. `expectSha = null` (default) is the legacy unconditional delete.
export async function deleteCheckpointRef({ git, ref, remote = 'origin', expectSha = null }) {
  const args = expectSha != null
    ? ['push', '--quiet', '--no-verify', `--force-with-lease=${ref}:${expectSha}`, remote, `:${ref}`]
    : ['push', '--quiet', '--no-verify', remote, `:${ref}`];
  const r = await git(args);
  if (ok(r)) return { ok: true };
  const text = `${r.stderr}${r.stdout}`;
  if (/remote ref does not exist|unable to delete .*not found/i.test(text)) return { ok: true, absent: true };
  if (expectSha != null && classifyPushFailure(text) === 'lease') return { ok: false, staleLease: true, error: errText(r) };
  return { ok: false, error: errText(r) };
}

// Fetch the checkpoint ref. Returns { sha, parent, base } or null when absent.
export async function fetchCheckpoint({ git, ref, remote = 'origin' }) {
  const r = await git(['fetch', '--quiet', '--no-tags', remote, `+${ref}:${ref}`]);
  if (!ok(r)) {
    if (/couldn't find remote ref|no such ref|not our ref/i.test(`${r.stderr}${r.stdout}`)) return null;
    throw new Error(`fetch ${ref} failed: ${errText(r)}`);
  }
  const sha = out(await git(['rev-parse', '--verify', '-q', `${ref}^{commit}`]));
  if (!sha) return null;
  const parent = out(await git(['rev-parse', '--verify', '-q', `${sha}^1`]));
  const msg = (await git(['log', '-1', '--format=%B', sha])).stdout || '';
  const trailer = (name) => (msg.match(new RegExp(`^${name}:[ \\t]*(\\S+)[ \\t]*$`, 'mi')) || [])[1] || '';
  const base = trailer(CHECKPOINT_BASE_TRAILER);
  return { sha, parent, base: /^[0-9a-f]{7,64}$/.test(base) ? base : '', baseRef: trailer(CHECKPOINT_BASEREF_TRAILER), runId: trailer(CHECKPOINT_RUN_TRAILER), branch: trailer(CHECKPOINT_BRANCH_TRAILER) };
}

// Lay a fetched checkpoint down onto the fresh clone. HEAD stays on the current
// branch; the snapshot's changes become UNCOMMITTED working-tree changes.
// `expectedBranchEphemeral` marks the run's working branch as a per-run fallback
// branch (`nano/agent-work/…-<runId>`), whose name necessarily differs from the
// snapshot's every activation — a benign rename that must still recover WIP.
// Is the snapshot's branch a PRIOR run's per-run fallback branch for the same base
// as this run's (validated fallback/run/base identity)? Then that branch, which a
// retry re-cuts under a new name, is also a delivery target / recovery source.
export function isPriorFallbackBranch({ checkpoint, expectedBranch, expectedBranchEphemeral = false, expectedBaseRef = '' }) {
  const { branch = '', runId = '', baseRef = '' } = checkpoint || {};
  if (expectedBranchEphemeral !== true || !branch || branch === expectedBranch) return false;
  const snapParts = fallbackBranchParts(branch);
  const expParts = fallbackBranchParts(expectedBranch);
  return snapParts !== null && expParts !== null
    && snapParts.base === expParts.base
    && baseRef === expectedBaseRef
    && snapParts.token === sanitizeBranchSegment(runId);
}

// Is the snapshot's work already in `candidate` (issue #623)? True when every path
// the snapshot changed (vs its recorded base, else its parent, else the empty tree)
// has the snapshot's content in `candidate`. A tree with no changes is trivially in.
export async function checkpointContainedIn({ git, checkpoint, candidate }) {
  const { sha, parent, base } = checkpoint || {};
  if (!sha || !candidate) return false;
  // No recorded base (a run cloned from an empty remote): the parent may carry the
  // run's own unpushed local commits, so diff against the empty tree, not the parent.
  let from = base;
  if (!from) {
    const mk = await git(['mktree'], { input: '' });
    if (!ok(mk)) return false;
    from = out(mk);
  }
  const names = await git(['diff', '--name-only', '--no-renames', '--ignore-submodules=none', '-z', from, sha]);
  if (!ok(names)) return false;
  const paths = names.stdout.split('\0').filter(Boolean);
  if (!paths.length) return true;
  const d = await git(['--literal-pathspecs', 'diff', '--quiet', '--no-renames', '--ignore-submodules=none', candidate, sha, '--', ...paths]);
  return d?.status === 0;
}

// What a resumed agent is looking at after a restore (issue #623): commits that are
// on the branch but not on the remote tip it was cloned from, uncommitted paths, and
// every path that differs from that tip. `remoteTip` '' = nothing on the remote.
// `checkpointParent` (the snapshot's parent commit) adds `replayedCommits`: commits the
// prior run made that are NOT on the current branch (patch-mode restores after a fallback
// re-cut or an advanced base) — their changes are in the worktree, not recovered as commits.
// `checkpointBase` (the snapshot's base trailer) bounds that list to what the patch restore
// actually replayed (`base..parent`): after the remote base was rebased/force-pushed, the old
// base commits are still ancestors of the parent but were NOT restored. Commits whose patch is
// already on HEAD (e.g. rebased onto the new base) are dropped too (`--cherry-pick`).
export async function restoreManifest({ git, remoteTip = '', checkpointParent = '', checkpointBase = '', limit = 30 }) {
  const lines = (r) => (ok(r) ? r.stdout.split('\n').map((l) => l.trimEnd()).filter(Boolean) : []);
  const parseLog = (r) => lines(r).map((l) => { const [sha, ...rest] = l.split('\t'); return { sha, subject: rest.join('\t') }; });
  const hasHead = Boolean(out(await git(['rev-parse', '--verify', '-q', 'HEAD'])));
  const unpushed = !hasHead ? [] : parseLog(await git(['log', '--format=%H%x09%s', `-n${limit + 1}`, remoteTip ? `${remoteTip}..HEAD` : 'HEAD']));
  let replayed = [];
  if (checkpointParent && out(await git(['rev-parse', '--verify', '-q', `${checkpointParent}^{commit}`]))) {
    const baseOk = checkpointBase && out(await git(['rev-parse', '--verify', '-q', `${checkpointBase}^{commit}`]));
    // HEAD descends from the remote tip, so `HEAD...parent` already drops it; an extra `^tip`
    // would hide the left side from `--cherry-pick` and keep patch-equivalent commits.
    const excl = [remoteTip && !hasHead ? `^${remoteTip}` : null, baseOk ? `^${checkpointBase}` : null].filter(Boolean);
    const range = hasHead ? ['--right-only', '--cherry-pick', `HEAD...${checkpointParent}`] : [checkpointParent];
    replayed = parseLog(await git(['log', '--format=%H%x09%s', `-n${limit + 1}`, ...range, ...excl]));
  }
  const uncommitted = lines(await git(['status', '--porcelain', '--untracked-files=all'])).map((l) => l.slice(3));
  let differs;
  if (remoteTip) {
    const tracked = lines(await git(['diff', '--name-only', '--no-renames', '--ignore-submodules=none', remoteTip]));
    const untracked = lines(await git(['ls-files', '--others', '--exclude-standard']));
    differs = [...new Set([...tracked, ...untracked])];
  } else {
    differs = [...new Set([...lines(await git(['ls-files'])), ...lines(await git(['ls-files', '--others', '--exclude-standard']))])];
  }
  return { remoteTip, unpushedCommits: unpushed, replayedCommits: replayed, uncommitted, differsFromRemote: differs, limit };
}

// `remoteTip` is the fetched remote working-branch tip (the manifest baseline); the
// clone's HEAD before the restore is only a fallback when it is unknown.
export async function restoreCheckpoint({ git, checkpoint, expectedBranch = null, expectedBranchEphemeral = false, expectedBaseRef = '', deliveredShas = [], remoteTip = '' }) {
  const r0 = await restoreCheckpointInner({ git, checkpoint, expectedBranch, expectedBranchEphemeral, expectedBaseRef, deliveredShas });
  if (r0?.restored) {
    try { r0.manifest = await restoreManifest({ git, remoteTip: remoteTip || r0.priorHead || '', checkpointParent: checkpoint?.parent || '', checkpointBase: checkpoint?.base || '' }); } catch { /* best effort */ }
  }
  return r0;
}

async function restoreCheckpointInner({ git, checkpoint, expectedBranch, expectedBranchEphemeral, expectedBaseRef, deliveredShas }) {
  const { sha, parent, base, branch, runId: snapshotRunId = '', baseRef: snapshotBaseRef = '' } = checkpoint || {};
  if (!sha) return { restored: false, reason: 'no-sha' };
  const head = out(await git(['rev-parse', '--verify', '-q', 'HEAD']));
  const status = await git(['status', '--porcelain']);
  if (!ok(status) || out(status)) return { restored: false, reason: 'workspace-dirty' };

  // #623: the snapshot's work may already have been pushed (the fresh clone's HEAD
  // is the remote branch tip) or be on an open PR's head. Restoring it again would
  // point the agent at stale, already-delivered work.
  for (const candidate of [head, ...deliveredShas].filter(Boolean)) {
    if (await checkpointContainedIn({ git, checkpoint, candidate })) {
      // HEAD already includes the delivery tip (it merged it, then moved on): the
      // work IS checked out, so never recommend resetting onto the older commit.
      const inHead = candidate === head || (!!head && (await git(['merge-base', '--is-ancestor', candidate, head]))?.status === 0);
      return { restored: false, reason: `already delivered (contained in ${String(candidate).slice(0, 12)})`, alreadyDelivered: true, deliveredIn: candidate, deliveredIsHead: inHead };
    }
  }

  // Branch-identity guard (applies to EVERY restore below — parentless OR parentful,
  // born OR unborn clone): a snapshot records the symbolic branch HEAD was on (or an
  // explicit detached marker). If it was taken on a DIFFERENT branch — or DETACHED —
  // relative to this run's expected working branch, recovering it would lay off-branch
  // work into this run's workspace and let a later `finalizeGit` commit/push it to the
  // wrong branch (bypassing branch-mismatch protection). This is true even for a
  // PARENTLESS (unborn) snapshot: an agent can `git checkout -b other` before its first
  // commit, so the snapshot records `other`; restoring its tree onto this run's expected
  // branch and committing it there publishes off-branch WIP just the same. Refuse
  // cross-identity recovery and retain the checkpoint for explicit recovery. (Legacy
  // snapshots carry no branch trailer — `branch` empty — and keep the prior
  // ancestry-only behaviour; the detached marker never equals a real branch name.)
  const branchMismatch = Boolean(branch) && Boolean(expectedBranch) && branch !== expectedBranch;
  // A per-run fallback branch is re-cut with a fresh runId every activation, so its name
  // never matches the snapshot's trailer even though both are ephemeral fallbacks off the
  // SAME base. Validate that benign rename on the generated fallback IDENTITY — but the
  // shared `<base>` alone is NOT proof: an agent can `git checkout` a DIFFERENT generated
  // branch under the same namespace+base (or a base that sanitizes identically), whose
  // off-branch commits must not be patch-restored onto — and then published on — this
  // run's work branch. Provisioning names the branch `nano/agent-work/<base>-<sanitize(runId)>`,
  // so require the snapshot's branch <runToken> to equal the sanitized run-token of the run
  // that WROTE the snapshot (its own `runId` trailer, returned by `fetchCheckpoint`).
  //
  // The sanitized `<base>` segment is AMBIGUOUS — distinct real refs (`feature/foo` vs
  // `feature-foo`) collapse to the same segment — so matching it cannot prove the two
  // fallbacks share a base and a colliding snapshot could be patch-restored onto the wrong
  // branch. Require the UNAMBIGUOUS raw base identity instead: the snapshot's recorded raw
  // `baseRef` trailer must equal this run's `expectedBaseRef`. A snapshot with no baseRef
  // trailer (identity unprovable) can only satisfy this against an equally-empty base — a
  // real (non-empty) base ref never matches an empty one, so an unprovable snapshot is
  // refused rather than restored across a base boundary.
  const snapParts = fallbackBranchParts(branch);
  const expParts = fallbackBranchParts(expectedBranch);
  const fallbackRename = branchMismatch && isPriorFallbackBranch({ checkpoint, expectedBranch, expectedBranchEphemeral, expectedBaseRef });
  const branchGuardRefused = branchMismatch && !fallbackRename;

  // A PARENTLESS snapshot was taken on an UNBORN HEAD (pre-first-commit WIP). It can
  // only be laid back onto a still-unborn clone: read its tree into the working tree,
  // then empty the index so the files return as uncommitted (untracked) changes on the
  // unborn branch. No branch pointer moves during the restore, but a later `finalizeGit`
  // commits+pushes the laid-down tree onto this run's expected branch, so the SAME
  // branch-identity guard applies: refuse an off-branch/detached snapshot (a benign
  // per-run fallback rename still passes) so pre-commit off-branch WIP is not published
  // to the wrong branch.
  if (!parent) {
    if (head) return { restored: false, reason: 'unborn snapshot but clone already has commits' };
    if (branchGuardRefused) {
      const where = branch === CHECKPOINT_DETACHED_MARKER ? 'a detached HEAD' : `'${branch}'`;
      return { restored: false, reason: `branch-mismatch (snapshot on ${where}, expected '${expectedBranch}')`, branchMismatch: true };
    }
    let r = await git(['read-tree', '-u', '--reset', sha]);
    if (!ok(r)) return { restored: false, reason: `read-tree failed: ${errText(r)}` };
    r = await git(['read-tree', '--empty']);
    if (!ok(r)) return { restored: false, reason: `unstage failed: ${errText(r)}` };
    return { restored: true, mode: 'unborn', head: '', priorHead: '', commitsRecovered: false };
  }

  // PARENTFUL snapshot on an UNBORN clone: the prior run made its first local commit(s)
  // on a fresh clone of an (empty) remote — never pushed to the base — then checkpointed,
  // so the snapshot is parentful (its parent is that first commit) while a re-clone of the
  // still-empty remote is unborn again. The fetched WIP ref carries those commits as
  // `parent`'s ancestry; recover them by pointing the (unborn) branch at `parent`, then
  // lay the snapshot tree down as uncommitted changes — instead of unconditionally
  // discarding the fetch as `no-head` and losing the first local commit. Subject to the
  // same branch-identity guard (a genuine off-branch/detached snapshot is left on the ref).
  if (!head) {
    if (branchGuardRefused) {
      const where = branch === CHECKPOINT_DETACHED_MARKER ? 'a detached HEAD' : `'${branch}'`;
      return { restored: false, reason: `branch-mismatch (snapshot on ${where}, expected '${expectedBranch}')`, branchMismatch: true };
    }
    // The clone is UNBORN, so `reset --hard parent` makes the branch BORN — recovering
    // the prior run's first local commit onto it. A FAILURE in the following tree
    // operations must therefore roll the clone back to its pristine unborn+empty state:
    // otherwise a `restored: false` return leaves those recovered commits sitting on the
    // branch, and the caller (which then degrades to transcript-only) would still publish
    // them via finalizeGit — exactly the data the "not restored, ref retained" path is
    // meant to withhold. Capture the unborn branch ref up front so we can detach it again.
    const unbornRef = out(await git(['symbolic-ref', '-q', 'HEAD']));
    const rollbackUnborn = async (reason) => {
      // Detach the (now-born) branch back to unborn and wipe the partially-restored tree.
      let recovered = true;
      if (unbornRef) recovered = ok(await git(['update-ref', '-d', unbornRef])) && recovered;
      recovered = ok(await git(['read-tree', '--empty'])) && recovered;
      recovered = ok(await git(['clean', '-fdq'])) && recovered;
      return recovered
        ? { restored: false, reason }
        : { restored: false, reason: `${reason}; rollback to the pristine unborn state FAILED`, rollbackFailed: true };
    };
    let r = await git(['reset', '-q', '--hard', parent]);
    if (!ok(r)) return rollbackUnborn(`reset failed: ${errText(r)}`);
    r = await git(['read-tree', '-u', '--reset', sha]);
    if (!ok(r)) return rollbackUnborn(`read-tree failed: ${errText(r)}`);
    r = await git(['reset', '-q', parent]);
    if (!ok(r)) return rollbackUnborn(`unstage failed: ${errText(r)}`);
    return { restored: true, mode: 'unborn-parentful', head: parent, priorHead: '', commitsRecovered: true };
  }

  const fast = !branchMismatch && ok(await git(['merge-base', '--is-ancestor', head, parent]));
  if (fast) {
    let r = await git(['reset', '-q', '--hard', parent]);
    if (!ok(r)) return { restored: false, reason: `reset failed: ${errText(r)}` };
    r = await git(['read-tree', '-u', '--reset', sha]);
    if (!ok(r)) { await git(['reset', '-q', '--hard', head]); return { restored: false, reason: `read-tree failed: ${errText(r)}` }; }
    r = await git(['reset', '-q', parent]);
    if (!ok(r)) { await git(['reset', '-q', '--hard', head]); return { restored: false, reason: `unstage failed: ${errText(r)}` }; }
    return { restored: true, mode: 'fast-forward', head: parent, priorHead: head, commitsRecovered: head !== parent };
  }

  // A GENUINELY branch-mismatched snapshot (off-branch/detached) must NOT be
  // commit-recovered onto this branch; its work lives only on the ref and is left
  // there for explicit, human recovery. A benign per-run fallback rename instead
  // falls through to the non-reset patch restore below (it never moves the branch).
  if (branchMismatch && !fallbackRename) {
    const where = branch === CHECKPOINT_DETACHED_MARKER ? 'a detached HEAD' : `'${branch}'`;
    return { restored: false, reason: `branch-mismatch (snapshot on ${where}, expected '${expectedBranch}')`, branchMismatch: true };
  }

  // The fresh clone moved past the prior run's base (e.g. main advanced and the
  // job cuts a per-run fallback branch): replay base→snapshot as a patch. A snapshot
  // with NO base trailer was taken on a clone of an EMPTY remote (no base sha existed):
  // if that remote has since gained its first commit this clone is now born, so rather
  // than refuse (and lose the checkpointed WIP) diff the snapshot against the empty tree
  // — the full snapshot tree becomes an additive patch laid onto the current HEAD (any
  // path the new base commit already introduced is reconciled by `apply --3way`, which
  // still refuses a genuine conflict). The branch guard above already gated this.
  let patchBase = base;
  if (!base) {
    // Empty tree object id for this repo's hash algo, computed cross-platform via
    // `mktree` reading empty stdin (avoids the non-portable `hash-object /dev/null`).
    const mk = await git(['mktree'], { input: '' });
    if (!ok(mk) || !/^[0-9a-f]{7,64}$/.test(out(mk))) return { restored: false, reason: 'diverged (no base trailer; empty-tree unavailable)' };
    patchBase = out(mk);
  }
  const diff = await git(['diff', '--binary', '--full-index', patchBase, sha]);
  if (!ok(diff)) return { restored: false, reason: `diff failed: ${errText(diff)}` };
  if (!diff.stdout.trim()) return { restored: false, reason: 'empty diff' };
  const apply = await git(['apply', '--3way', '--whitespace=nowarn'], { input: diff.stdout });
  if (!ok(apply) || /conflict/i.test(apply.stderr)) {
    await git(['reset', '-q', '--hard', head]);
    await git(['clean', '-fdq']);
    return { restored: false, reason: `patch did not apply cleanly: ${errText(apply)}` };
  }
  await git(['reset', '-q']);
  return { restored: true, mode: base ? 'patch' : 'patch-empty-base', head, priorHead: head, commitsRecovered: false };
}

// Stateful "take a checkpoint now" function bound to one workspace + ref.
//
// Ownership: `expectSha` is the remote sha this run took over (the restored
// checkpoint) and `priorRunId` the run that wrote it. On a lease rejection we
// re-read the ref: if it was moved by THIS run itself (a transient push error
// after the server had already accepted our checkpoint left our `remoteSha`
// stale) we take over from it and re-push. If it was moved by the SAME
// superseded run (`priorRunId` — a zombie's late abort-flush racing our startup)
// we must NOT clobber it: that write is independent, newer WIP our divergent
// workspace does not hold, so we leave the ref intact and retry rather than
// overwriting it. If it was moved by any other run, a newer owner exists and we
// stop writing.
//
// `startupFetchFailed` marks a BLIND START: the setup-time `fetchCheckpoint`
// threw, so we hold no `priorRunId` and could not restore the existing ref. An
// existing ref then rejects our first `--force-with-lease=ref:''` push, but that
// rejection is NOT proof a newer run owns it — it may simply be the ref we failed
// to read. Per the documented retry-on-next-trigger contract, treat that initial
// conflict as RETRYABLE rather than permanently disabling (and never clobber it:
// blind-clobbering could overwrite a genuinely newer run's WIP). Once we prove the
// ref's state (a successful push or a legitimate take-over) the blind window ends
// and a later lease rejection disables normally.
export function createWorkspaceCheckpoint({ git, ref, baseSha = '', baseRefName = '', runId = '', expectSha = '', priorRunId = '', startupFetchFailed = false, maxFileBytes, secretValues = [], message, now = () => Date.now() }) {
  let lastTree = null;
  let remoteSha = expectSha;
  let disabled = null;
  let established = !startupFetchFailed;
  return async function checkpoint(reason = 'manual') {
    if (disabled) return { skipped: `disabled: ${disabled}` };
    const snap = await snapshotWorktree({ git, baseSha, baseRefName, runId, lastTree, maxFileBytes, secretValues, message: `${message || 'nano: WIP checkpoint'} (${reason})` });
    if (!snap.sha) return snap;
    let pushed = await pushCheckpoint({ git, ref, sha: snap.sha, expectSha: remoteSha });
    if (!pushed.ok && pushed.kind === 'lease') {
      let current = null;
      try { current = await fetchCheckpoint({ git, ref }); } catch { /* treat as foreign */ }
      // Take over ONLY when the ref moved to a checkpoint THIS run itself wrote: a
      // transient push error after the server had already accepted our push leaves our
      // `remoteSha` stale, so re-pushing our own (identical-lineage) snapshot is safe.
      const selfTakeOver = !!(current && runId && current.runId === runId);
      if (selfTakeOver) {
        remoteSha = current?.sha || '';
        pushed = await pushCheckpoint({ git, ref, sha: snap.sha, expectSha: remoteSha });
      } else if (current && priorRunId && current.runId === priorRunId) {
        // The SUPERSEDED run we took over from wrote a NEWER checkpoint after our startup
        // fetch (a zombie's late abort-flush). That ref holds independent, uncommitted WIP
        // (and possibly local commits) our divergent workspace does not contain — a
        // `--force-with-lease` over it would destroy exactly the work this takeover path
        // exists to preserve. Leave the newer ref INTACT and retry on a future trigger
        // rather than overwriting it; never disable (ownership may still legitimately
        // settle, e.g. the zombie finally exits and a later run reconciles).
        return { skipped: `push failed (lease): superseded run ${priorRunId} wrote a newer checkpoint — left intact`, kind: 'lease', rejected: true, retryable: true, disabled: null };
      }
    }
    if (!pushed.ok) {
      // Retrying would fail the same way for everything but a transient error.
      if (pushed.kind === 'lease') {
        if (!established) {
          // Blind start: a transient setup fetch left us unable to read/own the
          // ref. Don't disable — retry on the next trigger (the fetch may recover
          // and a legitimate owner emerge); clobbering could destroy a newer run's WIP.
          return { skipped: `push failed (lease, blind start): ${pushed.error}`, kind: 'lease', rejected: true, retryable: true, disabled: null };
        }
        disabled = 'lease rejected (ref moved by a newer run)';
      }
      else if (pushed.kind === 'policy') disabled = `remote refused the push (repository rule / push protection): ${pushed.error}`;
      else if (pushed.kind === 'auth') disabled = `no permission to push ${ref}: ${pushed.error}`;
      return { skipped: `push failed (${pushed.kind}): ${pushed.error}`, kind: pushed.kind, rejected: pushed.kind === 'lease', disabled: disabled || null };
    }
    lastTree = { tree: snap.tree, head: snap.head };
    remoteSha = snap.sha;
    established = true;
    return { ref, sha: snap.sha, head: snap.head, at: new Date(now()).toISOString(), reason, excluded: snap.excluded };
  };
}

// Is this ACP `session/update` a good moment to snapshot? A completed tool call
// (edits/commands just finished) or a plan change (a step boundary).
export function isCheckpointTrigger(update) {
  if (!update || typeof update !== 'object') return false;
  if (update.sessionUpdate === 'plan') return true;
  return update.sessionUpdate === 'tool_call_update' && (update.status === 'completed' || update.status === 'failed');
}

// Rate-limited, serialized scheduler around a `checkpoint(reason)` function.
//   notify(update)  — feed ACP session/updates; triggers are coalesced so at most
//                     one checkpoint runs per `minIntervalMs` (trailing edge).
//   flush(reason)   — run one now (bounded by timeoutMs), after pending work.
//   stop()          — clear timers; later notify/flush calls are no-ops.
/**
 * @param {{ checkpoint: Function, minIntervalMs?: number, intervalMs?: number, onCheckpoint?: Function | null, logger?: any, now?: () => number, setTimer?: Function, clearTimer?: Function }} opts
 */
export function createCheckpointer({ checkpoint, minIntervalMs = DEFAULTS.minIntervalMs, intervalMs = DEFAULTS.intervalMs, onCheckpoint = null, logger = null, now = () => Date.now(), setTimer = setTimeout, clearTimer = clearTimeout }) {
  let lastRunAt = -Infinity;
  let trailing = null;
  let ticker = null;
  let chain = Promise.resolve();
  let running = false;
  let stopped = false;
  const stats = { taken: 0, skipped: 0, failed: 0 };

  const run = (reason, { force = false } = {}) => {
    // Reserve the run slot SYNCHRONOUSLY, before the async `chain.then` body runs.
    // If several ACP updates arrive in one tick, the first `request()` that lands
    // here flips `running`/`lastRunAt` immediately, so the rest coalesce onto the
    // trailing timer instead of each enqueueing its own checkpoint.
    running = true;
    lastRunAt = now();
    const p = chain.then(async () => {
      if (stopped && !force) { running = false; return null; }
      try {
        const res = await checkpoint(reason);
        if (res?.sha) {
          stats.taken++;
          if (onCheckpoint) { try { await onCheckpoint(res); } catch (err) { logger?.debug?.(`checkpoint onCheckpoint threw: ${err?.message || err}`); } }
        } else {
          stats.skipped++;
          if (res?.disabled) logger?.warn?.(`WIP checkpoints stopped for this job — ${res.disabled}`);
          else if (res?.workspaceGone) logger?.warn?.(`WIP checkpoint (${reason}): ${WORKSPACE_GONE_MESSAGE}`);
          else if (res?.skipped && !/^(unchanged|clean|disabled: )/.test(res.skipped)) logger?.warn?.(`WIP checkpoint (${reason}) skipped — ${res.skipped}`);
        }
        return res;
      } catch (err) {
        stats.failed++;
        logger?.warn?.(`WIP checkpoint (${reason}) failed — ${err?.message || err}`);
        return null;
      } finally {
        running = false;
      }
    });
    chain = p.catch(() => null);
    return p;
  };

  const request = (reason) => {
    if (stopped || trailing) return;
    const wait = lastRunAt + minIntervalMs - now();
    if (wait <= 0 && !running) { run(reason); return; }
    trailing = setTimer(() => { trailing = null; run(reason); }, Math.max(0, wait));
    trailing?.unref?.();
  };

  const scheduleTick = () => {
    if (!intervalMs || stopped) return;
    ticker = setTimer(() => { ticker = null; request('timer'); scheduleTick(); }, intervalMs);
    ticker?.unref?.();
  };
  scheduleTick();

  const clearAll = () => {
    if (trailing) { clearTimer(trailing); trailing = null; }
    if (ticker) { clearTimer(ticker); ticker = null; }
  };

  return {
    stats,
    notify(update) { if (isCheckpointTrigger(update)) request(update.sessionUpdate === 'plan' ? 'plan' : 'tool'); },
    async flush(reason = 'final', { timeoutMs = DEFAULTS.flushTimeoutMs } = {}) {
      clearAll();
      stopped = true;
      // Force the run past the post-stop guard AND preserve the caller's reason so
      // an abort/failure flush records `abort`/`failed` (not `final`) in the commit
      // message, logs and `agentCheckpoint.reason`.
      const p = run(reason, { force: true }).then((r) => r, () => null);
      if (!timeoutMs) return p;
      let t;
      const timeout = new Promise((resolve) => { t = setTimer(() => resolve({ skipped: `flush timed out after ${timeoutMs}ms (${reason})` }), timeoutMs); t?.unref?.(); });
      try { return await Promise.race([p, timeout]); } finally { clearTimer(t); }
    },
    // Clear timers and wait for any in-flight checkpoint to finish.
    stop() { clearAll(); stopped = true; return chain; },
  };
}

// ── Orphan GC ────────────────────────────────────────────────────────────────
// A WIP ref outlives its job when the job never succeeds again (cancelled
// instance, exhausted retries, deleted definition). Sweep them from any job's
// clone: delete refs whose snapshot is older than `ttlMs`, and refs older than
// `graceMs` whose element instance the engine reports terminal. An unknown /
// unreachable element (404, another engine sharing the repo) is NOT treated as
// terminal — only the TTL reclaims those.
//
// Recovery refs (`refs/nano/recovered/*`) have their own rule (issue #297): one is deleted
// only when `recoveredState` answers 'finished', never because of its age. A ref whose run
// is 'unknown' is kept unless the operator set `recoveredUnknownTtlMs`. They have their own
// lookup budget per sweep, spent in random order so refs that must be kept cannot stop the
// others from ever being looked at.
const lastSweepAt = new Map();

export function shouldSweep(key, { everyMs = DEFAULTS.gcEveryMs, now = Date.now(), registry = lastSweepAt } = {}) {
  const last = registry.get(key);
  if (last != null && now - last < everyMs) return false;
  registry.set(key, now);
  return true;
}

export async function sweepStaleCheckpoints({ git, ownRef = null, ttlMs = DEFAULTS.ttlMs, graceMs = DEFAULTS.gcGraceMs, isTerminal = null, now = () => Date.now(), maxDeletes = 50, maxLookups = 20, remote = 'origin', signal = null, prefixes = SWEPT_REF_PREFIXES, recoveredState = null, recoveredUnknownTtlMs = 0, random = Math.random }) {
  // Sweep EVERY nano-managed ref namespace, not just the WIP one: recovery refs would
  // otherwise grow without bound (one pinned snapshot per element instance).
  const prefixList = (Array.isArray(prefixes) ? prefixes : [prefixes]).filter((p) => typeof p === 'string' && p);
  if (!prefixList.length) return { scanned: 0, deleted: [] };
  const prefixOf = (r) => prefixList.find((p) => r.startsWith(p)) || null;
  const ls = await git(['ls-remote', '--refs', remote, ...prefixList.map((p) => `${p}*`)]);
  if (!ok(ls)) return { error: errText(ls), deleted: [] };
  const entries = out(ls).split('\n').filter(Boolean).map((l) => { const [sha, ref] = l.split(/\s+/); return { sha, ref }; })
    .filter((e) => e.ref && e.ref !== ownRef && prefixOf(e.ref));
  if (!entries.length) return { scanned: 0, deleted: [] };
  const refs = entries.map((e) => e.ref);
  // Distinct local temp refs across namespaces: every swept prefix shares the
  // `refs/nano/` root, so slicing it keeps `wip/<key>` and `recovered/<key>` apart
  // (a bare key slice would collide a WIP ref with its recovery ref under one local).
  const local = (r) => `refs/nano-gc/${r.startsWith(NANO_REF_ROOT) ? r.slice(NANO_REF_ROOT.length) : r.replace(/^refs\//, '')}`;
  const keyOf = (r) => { const p = prefixOf(r); return p ? r.slice(p.length) : r; };
  const fetch = await git(['fetch', '--quiet', '--no-tags', '--no-write-fetch-head', remote, ...refs.map((r) => `+${r}:${local(r)}`)]);
  if (!ok(fetch)) return { error: errText(fetch), deleted: [] };
  const doomed = [];
  let lookups = 0;
  const isRecovered = (e) => e.ref.startsWith(RECOVERED_REF_PREFIX);
  const ageOf = async (ref) => {
    const at = Number(out(await git(['log', '-1', '--format=%ct', local(ref)]))) * 1000;
    return Number.isFinite(at) && at > 0 ? now() - at : null;
  };
  try {
    for (const { ref, sha } of entries.filter((e) => !isRecovered(e))) {
      if (doomed.length >= maxDeletes) break;
      // The overall GC deadline (the caller's abort signal) bounds the WHOLE sweep, not
      // just its git ops: each `isTerminal` engine lookup carries its own per-call
      // deadline, so up to `maxLookups` sequential hung lookups could otherwise outlast
      // the overall timeout and keep the awaited `close()` (and the job workspace) alive
      // far past it. Stop scheduling any further lookups/git ops once it fires; unreached
      // refs are reclaimed on a later sweep.
      if (signal?.aborted) break;
      const age = await ageOf(ref);
      if (age == null) continue;
      if (ttlMs > 0 && age > ttlMs) { doomed.push({ ref, sha, why: 'ttl' }); continue; }
      if (isTerminal && age > graceMs && lookups < maxLookups && !signal?.aborted) {
        lookups++;
        let terminal = false;
        try { terminal = await isTerminal(keyOf(ref), signal); } catch { terminal = false; }
        if (terminal) doomed.push({ ref, sha, why: 'element-terminal' });
      }
    }
    const recovered = entries.filter(isRecovered)
      .map((e) => ({ e, order: random() })).sort((a, b) => a.order - b.order).map(({ e }) => e);
    let recoveredLookups = 0;
    for (const { ref, sha } of recovered) {
      // `maxDeletes` is one limit for the whole sweep, shared with the WIP refs above.
      if (doomed.length >= maxDeletes || recoveredLookups >= maxLookups || signal?.aborted) break;
      const age = await ageOf(ref);
      if (age == null || age <= graceMs) continue;
      recoveredLookups++;
      let state = 'unknown';
      try { state = recoveredState ? await recoveredState(keyOf(ref), signal) : 'unknown'; } catch { state = 'unknown'; }
      // A lookup cut short by the GC deadline says nothing about the run.
      if (signal?.aborted) break;
      if (state === 'finished') doomed.push({ ref, sha, why: 'process-finished' });
      else if (state === 'unknown' && recoveredUnknownTtlMs > 0 && age > recoveredUnknownTtlMs) doomed.push({ ref, sha, why: 'unknown-ttl' });
    }
    if (!doomed.length) return { scanned: refs.length, deleted: [] };
    // Lease each delete against the SHA we observed at ls-remote time so a newer
    // checkpoint another activation pushed in the meantime is left intact (a lease
    // mismatch skips that one ref rather than race-deleting a live recovery point).
    const deleted = [];
    let lastError = null;
    for (const d of doomed) {
      const r = await deleteCheckpointRef({ git, ref: d.ref, remote, expectSha: d.sha });
      if (r.ok) deleted.push({ ref: d.ref, sha: d.sha, why: d.why });
      else if (r.error) lastError = r.error;
    }
    const result = { scanned: refs.length, deleted };
    if (!deleted.length && lastError) result.error = lastError;
    return result;
  } finally {
    for (const ref of refs) await git(['update-ref', '-d', local(ref)]);
  }
}

// The fallback work-branch namespace `provisionRepo` cuts when a push-enabled round is
// provisioned WITHOUT a `branch.create` naming a real (non-base) work branch (issue #231):
// rather than commit directly on the base, the harness cuts `nano/agent-work/<base>-<runId>`
// and pushes it so the round's commits are never lost. When the round's work also landed on a
// real PR branch (the app now emits `branch.create`, jwulf/c8ctl-plugin-nano#231 / nano-workforce
// service fix), or the run is long dead, these pushed fallbacks are pure orphans that otherwise
// accumulate forever — the WIP-checkpoint sweep only reclaims `refs/nano/wip/*`.
export const AGENT_WORK_REF_PREFIX = 'refs/heads/nano/agent-work/';

// Archive namespace for unmerged fallback tips the GC removes from the branch list. NOT under
// `refs/heads/`, so it never clutters branches / PR pickers, but the commits stay reachable
// (and fetchable by exact ref) on the remote. Layout: `<prefix><archivedAtMs>/<branch-suffix>` —
// the archive TIME is encoded in the ref because git refs carry no timestamp and the tip's
// commit date (old by construction) can't measure how long it has been archived.
export const AGENT_WORK_ARCHIVE_PREFIX = 'refs/nano/archive/agent-work/';

// Orphan GC for the pushed fallback work branches. A fallback branch can be the ONLY copy of a
// run's work (the agent died without opening a PR), so age alone never authorises deleting it.
// A branch past `ttlMs` (tip commit age — the branch segment is a UUID runId, not an element
// instance key, so the WIP sweep's element-terminal lookup can't map here) is then:
//   1. KEPT if it heads an open PR (`hasOpenPr(branch) === true`) — deleting a PR's head branch
//      closes the PR. FAIL-CLOSED: no lookup, a throw, or any non-boolean answer also keeps it.
//   2. DELETED ('merged') if its tip is contained in another remote branch — the work is safe.
//   3. Otherwise ARCHIVED ('archived'): the tip is pushed to `AGENT_WORK_ARCHIVE_PREFIX` FIRST and
//      the branch is deleted only after that push succeeds, so the commits are never unreachable.
// Archive refs are purged once `archiveTtlMs` past their archive time (<= 0 disables purging).
// Every remote delete is leased against the SHA observed at ls-remote time, so a ref a
// concurrent activation just advanced is left intact. Runs in the same isolated scratch repo as
// `sweepStaleCheckpoints`, so it shares the GC deadline/abort signal.
//
// Only GENERATED per-run fallbacks are GC candidates. The `nano/agent-work/` namespace is not
// fallback-only — a stable/unrelated branch (`nano/agent-work/my-feature`) can live under it
// (see `fallbackBranchParts`), and age must never authorise deleting one. So the ls-remote list
// is filtered through the same generated-name parser provisioning's names satisfy
// (`<base>-<runToken>`, runToken a UUID or `run-<token>`): a name that does not parse is NOT a
// fallback — it is kept (reported 'not-a-fallback'), never fetched as a candidate, and counts
// as a safe "other" head for the containment test (its commits are real, retained work).
export async function sweepStaleAgentWorkBranches({ git, ttlMs = DEFAULTS.ttlMs, archiveTtlMs = DEFAULTS.agentWorkArchiveTtlMs, hasOpenPr = null, now = () => Date.now(), maxDeletes = 50, remote = 'origin', signal = null }) {
  const ls = await git(['ls-remote', '--refs', remote, 'refs/heads/*', `${AGENT_WORK_ARCHIVE_PREFIX}*`]);
  if (!ok(ls)) return { error: errText(ls), deleted: [], kept: [], purged: [] };
  const entries = out(ls).split('\n').filter(Boolean).map((l) => { const [sha, ref] = l.split(/\s+/); return { sha, ref }; }).filter((e) => e.ref);
  const inNs = entries.filter((e) => e.ref.startsWith(AGENT_WORK_REF_PREFIX));
  // Split the namespace into generated fallbacks (GC candidates) and everything else (stable —
  // kept, and a safe containment home). `fallbackBranchParts` is the single source of truth for
  // what provisioning's generated name looks like, so the GC can never mistake a stable branch
  // for a fallback no matter how old its tip is.
  const work = [];
  const stable = [];
  for (const e of inNs) (fallbackBranchParts(e.ref.slice('refs/heads/'.length)) ? work : stable).push(e);
  const others = entries.filter((e) => e.ref.startsWith('refs/heads/') && !e.ref.startsWith(AGENT_WORK_REF_PREFIX));
  const archives = entries.filter((e) => e.ref.startsWith(AGENT_WORK_ARCHIVE_PREFIX));
  const result = { scanned: work.length, deleted: [], kept: stable.map((e) => ({ ref: e.ref, why: 'not-a-fallback' })), purged: [] };
  let lastError = null;

  // Purge archives past their retention. Needs no fetch: the archive time is in the ref name.
  if (archiveTtlMs > 0) {
    for (const { ref, sha } of archives) {
      if (result.purged.length >= maxDeletes || signal?.aborted) break;
      const at = Number(ref.slice(AGENT_WORK_ARCHIVE_PREFIX.length).split('/')[0]);
      if (!Number.isFinite(at) || at <= 0 || now() - at <= archiveTtlMs) continue;
      const r = await deleteCheckpointRef({ git, ref, remote, expectSha: sha });
      if (r.ok) result.purged.push({ ref, why: 'archive-ttl' });
      else if (r.error) lastError = r.error;
    }
  }
  if (!work.length) { if (lastError && !result.purged.length) result.error = lastError; return result; }

  // Fetch the fallback tips AND every other branch head (for the containment test) into
  // throwaway local refs, always removed in `finally`. The two sets land in DISJOINT namespaces
  // so the containment scan can never count a fallback branch (itself or a sibling fallback,
  // both GC candidates) as a safe home for the work. Stable namespace branches are NOT
  // candidates, so they join `others` as legitimate containment homes.
  const workLocal = (r) => `refs/nano-gc/agent-work/${r.slice(AGENT_WORK_REF_PREFIX.length)}`;
  const otherLocal = (r) => `refs/nano-gc/other-heads/${r.slice('refs/heads/'.length)}`;
  const specs = [...work.map((e) => [e.ref, workLocal(e.ref)]), ...others.map((e) => [e.ref, otherLocal(e.ref)]), ...stable.map((e) => [e.ref, otherLocal(e.ref)])];
  const fetch = await git(['fetch', '--quiet', '--no-tags', '--no-write-fetch-head', remote, ...specs.map(([r, l]) => `+${r}:${l}`)]);
  if (!ok(fetch)) return { ...result, error: errText(fetch) };
  try {
    const stale = [];
    for (const e of work) {
      if (signal?.aborted) break;
      const at = Number(out(await git(['log', '-1', '--format=%ct', workLocal(e.ref)]))) * 1000;
      if (!Number.isFinite(at) || at <= 0) continue;
      if (ttlMs > 0 && now() - at > ttlMs) stale.push(e);
    }
    let actions = 0;
    for (const { ref, sha } of stale) {
      if (actions >= maxDeletes || signal?.aborted) break;
      const branch = ref.slice('refs/heads/'.length);
      let open = null;
      try { open = typeof hasOpenPr === 'function' ? await hasOpenPr(branch) : null; } catch { open = null; }
      if (open !== false) { result.kept.push({ ref, why: open === true ? 'open-pr' : 'pr-unknown' }); continue; }
      actions++;
      // Any containment home — a non-namespace branch OR a stable namespace branch — runs the query.
      const contains = (others.length || stable.length)
        ? await git(['for-each-ref', '--count=1', '--format=%(refname)', '--contains', sha, 'refs/nano-gc/other-heads/'])
        : null;
      if (contains && !ok(contains)) { lastError = errText(contains); result.kept.push({ ref, why: 'containment-unknown' }); continue; }
      let contained = !!(contains && out(contains));
      if (contained) {
        // The containment answer comes from the ls-remote/fetch SNAPSHOT, but only the
        // candidate's own delete is leased: a home that contained the tip at scan time can be
        // force-pushed or deleted before this delete lands, orphaning the tip despite the
        // must-never-lose-work contract (Copilot discussion_r4475075083). Revalidate the home
        // against the LIVE remote immediately before deleting: a home that no longer contains
        // the tip demotes the delete to the archive path. An UNREACHABLE remote fails closed
        // (kept, 'containment-unknown') — never delete on an unverifiable home.
        // The for-each-ref output is the LOCAL throwaway ref — map it back to the remote
        // branch name it was fetched from (the fetch spec inverted `otherLocal`).
        const homeLocal = out(contains).trim();
        const homeRef = `refs/heads/${homeLocal.slice('refs/nano-gc/other-heads/'.length)}`;
        const live = await git(['ls-remote', remote, homeRef]);
        if (!ok(live)) { lastError = errText(live); result.kept.push({ ref, why: 'containment-unknown' }); continue; }
        const liveSha = (out(live).split(/\s+/)[0] || '').trim();
        if (!liveSha) contained = false; // the home itself is gone
        else {
          const re = await git(['merge-base', '--is-ancestor', sha, liveSha]);
          if (re.status !== 0 && re.status !== 1) { lastError = errText(re); result.kept.push({ ref, why: 'containment-unknown' }); continue; }
          contained = re.status === 0;
        }
      }
      if (!contained) {
        const archiveRef = `${AGENT_WORK_ARCHIVE_PREFIX}${now()}/${ref.slice(AGENT_WORK_REF_PREFIX.length)}`;
        const a = await git(['push', '--quiet', '--no-verify', remote, `${sha}:${archiveRef}`]);
        if (!ok(a)) { lastError = errText(a); result.kept.push({ ref, why: 'archive-failed' }); continue; }
      }
      const r = await deleteCheckpointRef({ git, ref, remote, expectSha: sha });
      if (r.ok) result.deleted.push({ ref, why: contained ? 'merged' : 'archived' });
      else if (r.error) lastError = r.error;
    }
    if (!result.deleted.length && !result.purged.length && lastError) result.error = lastError;
    return result;
  } finally {
    for (const [, l] of specs) await git(['update-ref', '-d', l]);
  }
}

// Prompt note appended when a checkpoint was restored into the workspace.
function manifestLines(m) {
  if (!m) return [];
  const cap = (arr, fmt) => {
    const lim = m.limit || 30;
    const shown = arr.slice(0, lim).map(fmt);
    if (arr.length > lim) shown.push(`  … and ${arr.length - lim} more`);
    return shown.length ? shown : ['  (none)'];
  };
  return [
    '',
    'Resume manifest:',
    `- Committed but NOT pushed${m.remoteTip ? ` (on the branch, not on the remote tip ${m.remoteTip.slice(0, 12)})` : ' (nothing on the remote yet)'}:`,
    ...cap(m.unpushedCommits || [], (c) => `  ${String(c.sha).slice(0, 12)} ${c.subject}`),
    '- Uncommitted working-tree changes:',
    ...cap(m.uncommitted || [], (p) => `  ${p}`),
    ...((m.replayedCommits || []).length ? [
      '- Prior-run commits NOT on this branch (their changes were REPLAYED into the working tree above as uncommitted edits, not recovered as commits):',
      ...cap(m.replayedCommits, (c) => `  ${String(c.sha).slice(0, 12)} ${c.subject}`),
    ] : []),
    '- Files that differ from the remote branch tip:',
    ...cap(m.differsFromRemote || [], (p) => `  ${p}`),
    'The committed-but-unpushed commits may exist ONLY here: keep them (push them) unless they are wrong.',
  ];
}

export function checkpointRestoredNote(info) {
  if (info?.alreadyDelivered) {
    const at = info.deliveredIn ? String(info.deliveredIn) : '';
    const base = [
      '',
      '---',
      'A WIP checkpoint from a previous attempt was found, but its work is ALREADY DELIVERED',
      `(already on the remote branch or an open PR head${at ? `, commit ${at}` : ''}), so it was NOT restored.`,
    ];
    if (info.deliveredIsHead === false && at) {
      base.push(
        `That commit is NOT checked out in this workspace: the current branch does not contain the delivered work.`,
        `Continue from commit ${at} (e.g. \`git fetch origin ${at}\` then reset or rebase onto it) before editing or`,
        'testing; do not redo that work on top of the pre-work code.',
      );
    } else {
      base.push('Continue from the current branch state; do not redo or re-restore that work.');
    }
    return base.join('\n');
  }
  if (!info?.restored) return '';
  const lines = [
    '',
    '---',
    'WORKSPACE RESTORED FROM A WIP CHECKPOINT: a previous attempt at this task was interrupted.',
    'Its in-progress working tree has been restored into this workspace as UNCOMMITTED changes',
    info.commitsRecovered ? '(its local commits were recovered too — they are on the current branch).' : '(on top of the current branch).',
    'Before doing anything else, run `git status` and `git diff` to see what was already done,',
    'then continue from there rather than redoing it. The restored state may include a',
    'partially written file if the interruption happened mid-edit — verify before relying on it.',
    'This supersedes any statement above that uncommitted work from the prior run was lost.',
    'The snapshot may contain debug code (asserts, prints) or partial edits: review every restored',
    'change before keeping it, and drop what is not part of the task.',
    ...manifestLines(info.manifest),
  ];
  return lines.join('\n');
}

export function withCheckpointNote(envelope, info) {
  const note = checkpointRestoredNote(info);
  if (!note || !envelope || typeof envelope !== 'object' || !envelope.task || typeof envelope.task.prompt !== 'string') return envelope;
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n${note}` } };
}
