// worker-names: helpers shared by the work harness, supervisor and workforce. Moved from c8ctl-plugin.js.

import { randomBytes } from 'node:crypto';
import { hostname } from 'node:os';

// sysexits.h EX_CONFIG: a worker that exits with this code refused to start on a
// NON-RESTARTABLE configuration failure (a missing/invalid/hand-edited profile, a
// command↔protocol mismatch, bad --env). Restarting it would re-hit the identical
// refusal forever, re-allocating startup state and re-emitting the same error
// (thread 4118560521) — so the supervisor's death handler treats this code as
// terminal and does NOT schedule a restart, surfacing one actionable failure.
export const NANO_EXIT_CONFIG = 78;
// Log `msg` and exit with NANO_EXIT_CONFIG (EX_CONFIG). Used for the non-restartable
// configuration failures a worker can hit BEFORE it starts polling — under `nano
// supervisor` a plain exit(1) is indistinguishable from a crash and the daemon would
// restart-loop the same refusal forever (thread 4118560521). Pure-ish (exits).
export function exitConfigError(logger, msg) {
  logger.error(msg);
  process.exit(NANO_EXIT_CONFIG);
}


// The c8ctl connection profile (its global `--profile` flag) resolved for THIS
// invocation, for handing to `createClient(profile)`. c8ctl core builds the
// plugin handler's third `ctx` argument with `ctx.profile = --profile override
// ?? activeProfile` (index.js), then exposes a lazy `createClient(pluginProfile)`
// — but this plugin creates its own client via `globalThis.c8ctl.createClient()`
// and, before this, called it with NO profile, so `work`/`supervisor` always
// connected to the ACTIVE session profile and silently ignored a per-invocation
// `--profile <name>` (jwulf/c8ctl-plugin-nano#189). Threading this value into
// `createClient(profile)` makes them honour `--profile` the way core c8ctl
// commands do. Returns undefined when ctx carries no profile, so
// `createClient(undefined)` resolves the active session profile itself (its own
// documented default) — byte-identical to the old no-arg call. Pure.
export function resolveConnectionProfile(ctx) {
  const p = ctx && typeof ctx.profile === 'string' ? ctx.profile.trim() : '';
  return p || undefined;
}


/**
 * Sanitize one token for use inside a worker name: keep `[A-Za-z0-9._-]`,
 * collapse every other run to a single `-`, and trim leading/trailing
 * separators. Returns `fallback` when nothing survives (e.g. an all-symbol
 * input). Pure.
 */
export function sanitizeNameToken(raw, fallback = 'x') {
  const s = String(raw ?? '')
    .trim()
    .replace(/[^A-Za-z0-9._-]+/g, '-')
    .replace(/^[-._]+|[-._]+$/g, '');
  return s || fallback;
}

/**
 * An explicit worker name (`--name`) is valid iff — after trimming — it is a
 * non-empty run of `[A-Za-z0-9._-]`. That charset is the intersection of what
 * is safe in a broker `workerName` (no `:` to corrupt the `‹name›:‹jobType›`
 * form) and what survives `supervisorWorkerLogFile`'s filename sanitization
 * unchanged (so distinct ids can never collapse onto the same `worker-‹id›.log`
 * or escape the log dir). Auto-generated names are already in this shape;
 * operator-supplied names are validated against it so both invariants hold.
 * Pure.
 */
export function isValidWorkerName(name) {
  const s = typeof name === 'string' ? name.trim() : '';
  return s !== '' && /^[A-Za-z0-9._-]+$/.test(s);
}

/** A short, lowercase, collision-resistant suffix for auto worker names. */
export function randomNameSuffix(bytes = 4) {
  return randomBytes(bytes).toString('hex');
}

/**
 * Auto-generated worker name: `‹short-hostname›-‹profile›-‹random›`. The host
 * defaults to this machine's short hostname (the first dot-label, lowercased);
 * the random suffix keeps two same-profile workers on the same host distinct.
 * `host`/`rand` are injectable so tests can assert a deterministic shape. Pure
 * given its options.
 */
export function autoWorkerName(profile, { host = hostname(), rand = randomNameSuffix } = {}) {
  const shortHost = sanitizeNameToken(String(host || '').split('.')[0].toLowerCase(), 'host');
  const prof = sanitizeNameToken(profile, 'worker');
  const suffix = sanitizeNameToken(typeof rand === 'function' ? rand() : rand, '0');
  return `${shortHost}-${prof}-${suffix}`;
}
