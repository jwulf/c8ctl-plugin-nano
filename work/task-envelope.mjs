// Task-envelope constants, harness protocol version and agentic registration capability. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { hostname } from 'node:os';
import { coerceBool, isPlainObject } from '../lib/hires.mjs';
import { normalizeStopGate } from './stop-gate.mjs';

// Reserved namespaces. The INPUT envelope is assembled from the job's static
// customHeaders (model-authored defaults) deep-merged with per-instance
// variables (overrides win), then normalized/coerced to schema v1. The OUTPUT
// envelope is written back on the job's completion variables.
export const AGENT_TASK_NS = 'io.nanobpm.agentTask';
export const AGENT_RESULT_KEY = 'io.nanobpm.agentResult';
// Zeebe/Camunda-parity linked resources (issue #63). At job activation the
// engine resolves each declared `<zeebe:linkedResource resourceId … linkName>`
// to the LATEST deployed key and delivers this custom header: a JSON array of
// `{ resourceKey, resourceType, linkName }`. The header carries the key, not the
// content — the worker fetches the bytes over the broker REST API. The entry
// whose `linkName` matches DEFAULT_PROMPT_LINK_NAME supplies the agent's base
// prompt (live-updatable by redeploying just the resource).
export const LINKED_RESOURCES_HEADER = 'linkedResources';
export const DEFAULT_PROMPT_LINK_NAME = 'prompt';
export const TASK_ENVELOPE_SCHEMA_VERSION = 1;
// Upper bounds for per-task liveness overrides (#130). A task envelope may widen
// the idle/recovery window (and the absolute hard cap) for a long-idle task
// class, but never unboundedly — a runaway or malicious envelope can't pin a
// worker forever. Generous but finite: 1h of silence-with-progress, 1h recovery
// cadence, 24h absolute runtime cap.
export const MAX_TASK_IDLE_TIMEOUT_MS = 60 * 60_000;
export const MAX_TASK_RECOVERY_WINDOW_MS = 60 * 60_000;
export const MAX_TASK_HARD_CAP_MS = 24 * 60 * 60_000;
// The result-envelope version is intentionally independent of the task-envelope
// version so the two contracts can evolve separately without silently coupling.
export const RESULT_ENVELOPE_SCHEMA_VERSION = 1;

// The harness-protocol version this worker advertises at registration (issue
// #272). nano-workforce (issue nanobpm/nano-workforce#802) grades a worker's
// harness by this integer: a worker that advertises none is flagged "stale
// harness" (and, under NANO_AGENTIC_STALE_HARNESS_POLICY=refuse, drained). It is
// carried in the agentic presence REGISTER capability frame (the path this fleet
// uses) so a freshly-registered worker reports `harnessStale: false` against a
// default-configured nano-workforce (min protocol 1).
//
// SINGLE SOURCE OF TRUTH — bump this whenever the machine-readable-artifact
// contract a downstream cockpit/app consumes changes: AgentInstance minting
// (agent-instance.mjs), transcript flush, the result envelope
// (RESULT_ENVELOPE_SCHEMA_VERSION / buildResultEnvelope), or the reserved
// `worldMarker` completion variable.
export const HARNESS_PROTOCOL_VERSION = 1;

// The presence attributes a worker announces on the agentic `register`
// (ENROLMENT attributes, not routing tokens — jobKeys are carried by the
// explicit claim/release ownership frames the dispatch lifecycle emits, never
// smuggled in here). Extracted as a pure builder so the *actual* advertised
// capability — the value `workAgent` hands to `supervisor.ownership.register` —
// is directly testable (issue #272): the tests pin `harnessProtocol` to the
// single-source-of-truth constant here, so a dropped/misspelled production
// assignment fails a test rather than silently regressing.
export function buildAgenticCapability(profile, host = hostname()) {
  return {
    cognition: profile.rank,
    family: profile.model || undefined,
    host,
    // Advertise the harness-protocol version (issue #272) so nano-workforce
    // (#802) does not flag this worker "stale harness". Absent => stale; min
    // configurable via NANO_AGENTIC_MIN_HARNESS_PROTOCOL (default 1).
    harnessProtocol: HARNESS_PROTOCOL_VERSION,
  };
}

export function coerceInt(v, dflt) {
  if (v == null || v === '') return dflt;
  const n = Number.parseInt(String(v), 10);
  return Number.isFinite(n) ? n : dflt;
}

export function deepMerge(base, over) {
  if (!isPlainObject(base)) return isPlainObject(over) ? deepMerge({}, over) : over;
  const out = { ...base };
  if (!isPlainObject(over)) return out;
  for (const [k, v] of Object.entries(over)) {
    if (v === undefined) continue;
    out[k] = isPlainObject(v) && isPlainObject(out[k]) ? deepMerge(out[k], v) : v;
  }
  return out;
}

export function setPath(obj, path, value) {
  let cur = obj;
  for (let i = 0; i < path.length - 1; i++) {
    const k = path[i];
    if (!isPlainObject(cur[k])) cur[k] = {};
    cur = cur[k];
  }
  cur[path[path.length - 1]] = value;
}

// Collect the reserved namespace out of a flat key→value map (customHeaders or
// variables). Supports both a single `io.nanobpm.agentTask` key whose value is
// a JSON string/object, AND flattened dotpath keys like
// `io.nanobpm.agentTask.repository.ref` (element templates emit the latter).
export function collectEnvelopeFrom(source) {
  const out = {};
  if (!isPlainObject(source)) return out;
  const whole = source[AGENT_TASK_NS];
  if (whole != null) {
    let val = whole;
    if (typeof whole === 'string') {
      try { val = JSON.parse(whole); } catch { val = undefined; }
    }
    if (isPlainObject(val)) Object.assign(out, deepMerge(out, val));
  }
  const prefix = `${AGENT_TASK_NS}.`;
  for (const [key, value] of Object.entries(source)) {
    if (!key.startsWith(prefix)) continue;
    const rest = key.slice(prefix.length);
    if (!rest) continue;
    setPath(out, rest.split('.'), value);
  }
  return out;
}

// Normalize the assembled envelope to schema v1, coercing header string values
// (element templates write everything as strings) into bool/int as needed.
//
// `opts.basePromptOverride` (issue #63): when a `linkName: prompt` linked
// resource resolves, its fetched content is passed here and WINS over the
// header-baked `task.prompt` / `variables.prompt` / `variables.task` chain. The
// FEEL-composed `appendPrompt` concatenation is unchanged — it still appends to
// whatever base was resolved.
export function normalizeTaskEnvelope(customHeaders, variables, opts = {}) {
  const raw = deepMerge(collectEnvelopeFrom(customHeaders), collectEnvelopeFrom(variables));
  const str = (v) => (v == null ? undefined : String(v));
  const env = {
    // Normalization always emits the v1 shape, so the version is forced to v1
    // (the raw input version is only a hint about how the author authored it).
    schemaVersion: TASK_ENVELOPE_SCHEMA_VERSION,
  };

  const repo = raw.repository;
  if (isPlainObject(repo) && str(repo.url)) {
    env.repository = {
      provider: (str(repo.provider) || 'github').toLowerCase(),
      url: str(repo.url),
      ref: str(repo.ref),
      // Dedicated field for a raw commit SHA to check out (detached), mirroring
      // baseSha/baseRef. `ref` is ALWAYS a branch/tag name — there is no hex
      // heuristic — so a legitimately hex-named branch (e.g. `deadbeef`) is
      // never misread as a commit; pin a commit via `sha` instead.
      sha: str(repo.sha),
      depth: coerceInt(repo.depth, undefined),
      // Scope the fetch to just `ref` (independent of depth) for callers that want
      // full history of one branch but not every branch of a huge monorepo.
      singleBranch: coerceBool(repo.singleBranch, false),
      // Partial/treeless clone spec (e.g. "blob:none"): full commit graph with
      // lazy blob fetch, so `merge-base` / `git diff base...head` still work.
      filter: str(repo.filter),
      // When a base branch/sha is supplied we additionally fetch it so a
      // single-branch/shallow clone can still diff `base...head`.
      baseRef: str(repo.baseRef),
      baseSha: str(repo.baseSha),
      // Per-envelope override of the clone/fetch timeout (ms) — a backstop for
      // repos big enough to approach the default 120s cap even when shallow.
      cloneTimeoutMs: coerceInt(repo.cloneTimeoutMs, undefined),
      submodules: coerceBool(repo.submodules, false),
      authRef: str(repo.authRef),
    };
  }

  const branch = isPlainObject(raw.branch) ? raw.branch : {};
  env.branch = {
    base: str(branch.base),
    create: str(branch.create),
    push: coerceBool(branch.push, true),
  };

  const setup = isPlainObject(raw.setup) ? raw.setup : {};
  env.setup = {
    commands: Array.isArray(setup.commands) ? setup.commands.map(String) : [],
    env: isPlainObject(setup.env) ? setup.env : {},
    secretRefs: Array.isArray(setup.secretRefs) ? setup.secretRefs.map(String) : [],
  };

  const task = isPlainObject(raw.task) ? raw.task : {};
  // Base prompt: an override supplied by a resolved `linkName: prompt` linked
  // resource (issue #63) wins; else the reserved `task.prompt` (typically a model
  // header filled at deploy time), else a plain `prompt`/`task` job variable (the
  // pre-header delivery path).
  const overrideBase = opts && opts.basePromptOverride != null ? String(opts.basePromptOverride) : undefined;
  const basePrompt = overrideBase ?? str(task.prompt) ?? str(variables?.prompt) ?? str(variables?.task);
  // Verbatim dynamic append: a header-delivered base prompt can't be composed in FEEL, so a task
  // may supply per-instance context (e.g. plan-revision feedback, a per-task brief) via the
  // reserved `task.appendPrompt`, or a plain `appendPrompt` variable. It is concatenated onto the
  // base with NO injected separator — the caller (the model's ioMapping) owns any leading
  // separator/preamble — so a null/empty append leaves the base prompt untouched.
  const appendPrompt = str(task.appendPrompt) ?? str(variables?.appendPrompt);
  const prompt =
    appendPrompt != null && appendPrompt !== ''
      ? `${basePrompt ?? ''}${appendPrompt}`
      : basePrompt;
  env.task = {
    prompt,
    promptFile: str(task.promptFile),
    maxIterations: coerceInt(task.maxIterations, undefined),
    timeoutMs: coerceInt(task.timeoutMs, undefined),
    // #130: per-task liveness overrides. `idleTimeoutMs` is the max silence
    // (with no subtree CPU progress) before the harness is treated as wedged;
    // `recoveryWindowMs` is the cadence at which a silent-but-working tree is
    // re-probed and also the broker lock recovery window. Both let the
    // orchestrator widen the window for a specific long-idle task class (e.g. a
    // JVM-heavy monorepo build) without a global `--idle-timeout` widen. Absent
    // → the worker-flag defaults apply, unchanged. Clamped to a sane max at the
    // point of use so a task can't request an unbounded window.
    idleTimeoutMs: coerceInt(task.idleTimeoutMs, undefined),
    recoveryWindowMs: coerceInt(task.recoveryWindowMs, undefined),
    allowPr: coerceBool(task.allowPr, false),
    prBase: str(task.prBase),
    // #433: extra repositories in the job's gh broker scope (strings only).
    repos: Array.isArray(task.repos) ? task.repos.filter((r) => typeof r === 'string' && r.trim()).map((r) => r.trim()) : undefined,
  };
  // #778: the nwf stop gate (null when absent/disabled).
  const stopGate = normalizeStopGate(raw.stopGate);
  if (stopGate) env.stopGate = stopGate;

  return env;
}

// Does a string look like a usable git clone URL? Used to fail-closed on a
// half-specified repository envelope (issue #129) rather than silently degrading
// to a launch/temp cwd. Deliberately permissive — it only rejects values git
// clone could never resolve to a remote:
//   - `scheme://host/…` (https/http/ssh/git), host required;
//   - `file://…` with a path;
//   - scp-like `user@host:path` (e.g. `git@github.com:o/r.git`);
//   - a POSIX local filesystem path (`/…`, `./…`, `../…`);
//   - a Windows local path — drive-absolute (`C:\repo`, `C:/repo`), UNC
//     (`\\server\share\repo`), or backslash-relative (`.\repo`, `..\repo`) —
//     since the plugin also runs on win32 hosts.
// Anything else (a bare word, `github.com/o/r` with no scheme) is treated as
// malformed.
export function isPlausibleRepoUrl(url) {
  const s = String(url == null ? '' : url).trim();
  if (!s) return false;
  // scp-like syntax has no scheme: user@host:path (the colon is not a port).
  if (/^[^\s/@]+@[^\s/:]+:.+/.test(s)) return true;
  // Windows local paths — checked BEFORE new URL() because a drive letter like
  // `C:` parses as a (hostname-less) URL scheme and would otherwise be rejected.
  if (/^[A-Za-z]:[\\/]/.test(s) || /^\\\\[^\\]/.test(s) || s.startsWith('.\\') || s.startsWith('..\\')) return true;
  try {
    const u = new URL(s);
    if (u.protocol === 'file:') return !!u.pathname && u.pathname !== '/';
    return !!u.hostname;
  } catch { /* not a URL — fall through to the local-path check */ }
  return s.startsWith('/') || s.startsWith('./') || s.startsWith('../');
}

// Classify the RAW `repository` block of a task envelope BEFORE normalization
// drops it (issue #129). `normalizeTaskEnvelope` only emits `env.repository`
// when a truthy `url` is present, so a half-specified repo block (other
// `repository.*` fields, but `url` absent — or a `url` that isn't a usable clone
// target) is invisible downstream and silently degrades to a repo-less run in
// the launch/temp cwd. This surfaces that intent so the job handler can
// fail-closed on it.
//
// Returns { present, url, malformed }:
//   - present   — repository intent was supplied: a `repository` block that
//                 either carries at least one non-empty field OR explicitly
//                 includes a `url` key at all (even blank/whitespace — spelling
//                 out `repository.url` IS intent to clone, so it must fail-closed
//                 rather than silently degrade). A task with NO repository block,
//                 or one with only blank non-url fields, is legitimately
//                 repo-less and is `present: false`.
//   - url       — the trimmed url string when present & non-empty, else null.
//   - malformed — repository intent is expected but unusable: the block is
//                 present with fields but the `url` is absent/blank, or the `url`
//                 is a non-empty string that isn't a plausible clone target.
// Which raw envelope fields imply the job needs a git checkout (issue #674).
// Returns a short description, or null when nothing does.
function workspaceIntentOf(raw) {
  const set = (v) => v != null && String(v).trim() !== '';
  const b = isPlainObject(raw.branch) ? raw.branch : {};
  if (set(b.create)) return 'branch.create is set';
  if (set(b.base)) return 'branch.base is set';
  const t = isPlainObject(raw.task) ? raw.task : {};
  if (coerceBool(t.allowPr, false)) return 'task.allowPr is true';
  return null;
}

export function classifyRepoEnvelope(customHeaders, variables) {
  const raw = deepMerge(collectEnvelopeFrom(customHeaders), collectEnvelopeFrom(variables));
  const repo = raw.repository;
  // An effectively empty block (`{}`, or only blank non-url fields) is no
  // repository at all, so the git-intent check below must apply to it too.
  const emptyRepo = isPlainObject(repo)
    && !Object.prototype.hasOwnProperty.call(repo, 'url')
    && !Object.keys(repo).some((k) => repo[k] != null && String(repo[k]).trim() !== '');
  if (!isPlainObject(repo) || emptyRepo) {
    // Issue #674: no repository block at all, but the task asks for git work —
    // a branch to create/base on, or permission to open a PR. That job can only
    // run in a checkout; without one the agent starts in the temp cwd and fails
    // with "no provisioned workspace". This happens when the repository.url was
    // set as a LOCAL variable on a sibling scope (e.g. the task subprocess) and
    // is not visible from the job's own scope (e.g. a review round).
    const workspaceIntent = workspaceIntentOf(raw);
    if (workspaceIntent) return { present: false, url: null, malformed: true, missing: 'io.nanobpm.agentTask.repository.url', reason: workspaceIntent };
    return { present: false, url: null, malformed: false };
  }
  // A `url` key present at all — even blank/whitespace/null — is repository
  // intent, so an envelope carrying only a blank `repository.url` must
  // fail-closed instead of silently running repo-less in the temp cwd.
  const url = repo.url == null ? '' : String(repo.url).trim();
  if (!url) return { present: true, url: null, malformed: true };
  if (!isPlausibleRepoUrl(url)) return { present: true, url, malformed: true };
  return { present: true, url, malformed: false };
}

// Parse the `linkedResources` custom header off an activated job. The engine
// delivers a JSON array; element-template/header transport stringifies it. Also
// tolerate an already-parsed array. Anything malformed/absent → [] (fallback
// path). Never throws.
export function parseLinkedResources(customHeaders) {
  if (!isPlainObject(customHeaders)) return [];
  const raw = customHeaders[LINKED_RESOURCES_HEADER];
  if (raw == null) return [];
  let val = raw;
  if (typeof raw === 'string') {
    if (!raw.trim()) return [];
    try { val = JSON.parse(raw); } catch { return []; }
  }
  if (!Array.isArray(val)) return [];
  return val.filter((e) => isPlainObject(e) && e.resourceKey != null);
}

// Select the linked resource that supplies the base prompt: the first entry
// whose `linkName` matches (default `prompt`). Returns the entry or null.
export function pickLinkedResource(linkedResources, linkName = DEFAULT_PROMPT_LINK_NAME) {
  if (!Array.isArray(linkedResources)) return null;
  return linkedResources.find((e) => isPlainObject(e) && String(e.linkName) === String(linkName)) || null;
}
