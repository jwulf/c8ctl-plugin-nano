// hires: helpers shared by the work harness, supervisor and workforce. Moved from c8ctl-plugin.js.

import { readConfig, readConfigStrict } from './config.mjs';

// ---------------------------------------------------------------------------
// hire / work — CLI agent harness workers.
//
// A "hire" is a persisted agent profile (name, rank, CLI command, model,
// capabilities). "work <name>" turns that profile into a set of Nano job
// workers: one per job-type in the rank×capability matrix. When a job is
// activated, the profile's CLI command is spawned fresh (one-shot), fed the job
// as JSON on stdin, and its stdout is returned as the job's `output` variable.
// ---------------------------------------------------------------------------

export const RANKS = ['principal', 'senior', 'junior', 'decider'];

// C3 (#42): a role's live-terminal mode — a full PTY (streamed + steerable) or a
// plain pipe. Default is `pipe` (the safe non-interactive default); `pty` is
// opt-in per role because a TTY changes the harness's I/O semantics.
export const TERMINAL_MODES = ['pipe', 'pty'];

// #110: the harness protocol a role drives its agent over — a plain stdin/scrape
// `pipe` (the default floor) or `acp` (Agent Client Protocol, JSON-RPC over
// stdio). Default is `pipe`; `acp` is opt-in per role. The ACP executor lands in
// a downstream task — this seam only carries the schema/plumbing.
// `decide`: answer the job with one `nano-coder --decide -` run (decide.mjs),
// not an agent loop. Host only (sandbox none).
export const PROTOCOLS = ['pipe', 'acp', 'decide'];

// #110: the ACP permission policy for a role. Only `yolo` (auto-allow-all) is
// enforced today; `escalate`/`filter` are RESERVED pending nano-workforce#559
// (the permission-event + escalation bridge) and are not yet enforced — they are
// accepted and persisted for forward-compatibility (never downgraded), but today
// effectively behave like `yolo` (auto-allow). Default is `yolo`.
export const PERMISSION_MODES = ['yolo', 'escalate', 'filter'];


/** Normalize a capability list: trim, drop empties, de-dupe, sort (canonical). */
export function normalizeCapabilities(input) {
  const raw = Array.isArray(input)
    ? input
    : String(input || '').split(',');
  return [...new Set(raw.map((c) => String(c).trim().toLowerCase()).filter(Boolean))].sort();
}

// A conventional (POSIX-ish) environment variable name.
export const ENV_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

// Normalize a stored/model env map into a clean { NAME: "value" } object:
// drops entries with an invalid name, coerces values to strings. Used for the
// profile's static env and the per-job envelope's setup.env.
export function normalizeEnvMap(input) {
  const out = {};
  if (!isPlainObject(input)) return out;
  for (const [k, v] of Object.entries(input)) {
    if (!ENV_NAME_RE.test(k)) continue;
    if (v == null) continue;
    out[k] = String(v);
  }
  return out;
}


// Normalize a stored/CLI argument list (string | string[]) into a clean string[]:
// each entry is one whole argv token (e.g. "--allow-all"), coerced to a string,
// with null/undefined and empty tokens dropped. Interior whitespace is preserved
// so a single arg may carry a value like "--foo=a b" intact.
export function normalizeArgList(input) {
  const list = input == null ? [] : (Array.isArray(input) ? input : [input]);
  const out = [];
  for (const item of list) {
    if (item == null) continue;
    // A value-less string flag (e.g. a bare `--arg` with no following value) is
    // coerced to boolean `true` by the flag layer. That is never a real arg, so
    // drop it rather than persist the misleading literal token "true".
    if (typeof item === 'boolean') continue;
    const s = String(item);
    if (s.length === 0) continue;
    out.push(s);
  }
  return out;
}

// True when a repeatable `--arg` flag contains a value-less occurrence: a bare
// `--arg` with no following value arrives as boolean `true` from the flag layer.
// Such an invocation is malformed — normalizeArgList would silently drop it,
// making it look like the intended arg was accepted — so callers reject it up
// front rather than let it be a silent no-op.
export function hasValuelessArg(argFlag) {
  if (argFlag === undefined) return false;
  const items = Array.isArray(argFlag) ? argFlag : [argFlag];
  return items.some((a) => a === true);
}


export function isValidProfileName(name) {
  return typeof name === 'string' && /^[a-z0-9][a-z0-9._-]*$/i.test(name);
}


/** All persisted hire profiles, keyed by name. */
export function readHires() {
  const cfg = readConfig();
  // A JSON array is `typeof === 'object'` but drops string-keyed writes on
  // JSON.stringify, so treat only plain objects as a valid hires map.
  return cfg.hires && typeof cfg.hires === 'object' && !Array.isArray(cfg.hires) ? cfg.hires : {};
}

/**
 * Like readHires(), but propagates a malformed-config parse error instead of
 * swallowing it. Lets a caller distinguish "profile genuinely removed" from
 * "config temporarily unreadable/torn" so it can report an accurate reason.
 */
export function readHiresStrict() {
  const cfg = readConfigStrict();
  return cfg.hires && typeof cfg.hires === 'object' && !Array.isArray(cfg.hires) ? cfg.hires : {};
}


/**
 * Validate and normalize a stored profile before use so a hand-edited or
 * version-skewed config.json can't produce undefined job types or an invalid
 * spawn. Returns the normalized profile, or a { error } describing the problem.
 */
export function normalizeStoredProfile(name, profile) {
  if (!profile || typeof profile !== 'object' || Array.isArray(profile)) {
    return { error: `profile "${name}" is not an object` };
  }
  const rank = String(profile.rank || '').trim().toLowerCase();
  if (!RANKS.includes(rank)) {
    return { error: `profile "${name}" has an invalid rank "${profile.rank}" (expected one of: ${RANKS.join(', ')})` };
  }
  const command = String(profile.command || '').trim();
  if (!command) {
    return { error: `profile "${name}" has no command to run` };
  }
  const sandbox = String(profile.sandbox || 'none').trim().toLowerCase();
  if (!SANDBOXES.includes(sandbox)) {
    return { error: `profile "${name}" has an invalid sandbox "${profile.sandbox}" (expected one of: ${SANDBOXES.join(', ')})` };
  }
  const image = typeof profile.image === 'string' ? profile.image.trim() : '';
  if (CONTAINER_SANDBOXES.has(sandbox) && !image) {
    return { error: `profile "${name}" uses sandbox "${sandbox}" but has no image` };
  }
  // C3 (#42): live-terminal mode. Tolerant — an unknown/legacy value falls back
  // to the safe `pipe` default rather than failing the whole profile.
  const terminalRaw = typeof profile.terminal === 'string' ? profile.terminal.trim().toLowerCase() : '';
  const terminal = TERMINAL_MODES.includes(terminalRaw) ? terminalRaw : 'pipe';
  // #110: harness protocol + ACP permission policy. Tolerant like `terminal` —
  // an unknown/legacy/missing value falls back to the safe defaults ('pipe' /
  // 'yolo') rather than failing the whole profile. A persisted escalate/filter
  // is preserved verbatim (it is enforced by a downstream task pending
  // nano-workforce#559), never downgraded.
  const protocolRaw = typeof profile.protocol === 'string' ? profile.protocol.trim().toLowerCase() : '';
  const protocol = PROTOCOLS.includes(protocolRaw) ? protocolRaw : 'pipe';
  const permissionRaw = typeof profile.permission === 'string' ? profile.permission.trim().toLowerCase() : '';
  const permission = PERMISSION_MODES.includes(permissionRaw) ? permissionRaw : 'yolo';
  return {
    profile: {
      name,
      rank,
      command,
      args: normalizeArgList(profile.args),
      model: typeof profile.model === 'string' ? profile.model.trim() : '',
      capabilities: normalizeCapabilities(profile.capabilities),
      sandbox,
      image,
      terminal,
      protocol,
      permission,
      env: normalizeEnvMap(profile.env),
      // #543: engine-reachability settings (unreachableHook, thresholds); kept only when set.
      ...(profile.engine && typeof profile.engine === 'object' && !Array.isArray(profile.engine) ? { engine: { ...profile.engine } } : {}),
      // #548: worker transport preference (validated by resolveWorkerTransport); kept only when set.
      ...(typeof profile.transport === 'string' && profile.transport.trim() ? { transport: profile.transport.trim() } : {}),
    },
  };
}


export const SANDBOXES = ['none', 'docker', 'podman'];
// Only container-based sandboxes need an image / disk hygiene / a runtime bin.
export const CONTAINER_SANDBOXES = new Set(['docker', 'podman']);


export function coerceBool(v, dflt = false) {
  if (typeof v === 'boolean') return v;
  if (v == null) return dflt;
  const s = String(v).trim().toLowerCase();
  if (['true', '1', 'yes', 'on'].includes(s)) return true;
  if (['false', '0', 'no', 'off', ''].includes(s)) return false;
  return dflt;
}


export function isPlainObject(v) {
  return v != null && typeof v === 'object' && !Array.isArray(v);
}
