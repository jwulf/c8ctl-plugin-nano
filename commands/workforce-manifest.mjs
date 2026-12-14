// `nano workforce`: manifest parsing, validation, planning and formatting. Moved from c8ctl-plugin.js.

import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { getStateHome } from '../lib/paths.mjs';
import { formatDuration } from '../lib/format.mjs';
import { isValidProfileName, normalizeArgList } from '../lib/hires.mjs';
import { parseInstancesCount } from '../supervisor/js/status.mjs';

// ---------------------------------------------------------------------------
// workforce — declarative workforce manifests (issue #117). A manifest is a
// named, user-curated document (`<stateHome>/workforce/<name>.json`) describing
// a fleet of supervised workers you compose once (`workforce add`) and bring up
// convergently with one command (`workforce start`). It is deliberately a
// SEPARATE file per manifest — a portable artifact meant to be read, edited,
// diffed and copied between machines — not a key in `config.json` (plugin
// state). `workforce start` reconciles the running supervisor to the manifest
// using deterministic `wf-<manifest>-<profile>-<index>` worker names, so a
// second start with an unchanged manifest starts/stops/restarts nothing.
// ---------------------------------------------------------------------------

export const WORKFORCE_MANIFEST_VERSION = 1;
export const DEFAULT_WORKFORCE_MANIFEST = 'default';

/** The directory holding per-name workforce manifests. */
export function getWorkforceDir() {
  return join(getStateHome(), 'workforce');
}

/** The manifest file for a given manifest name (`<stateHome>/workforce/<name>.json`). */
export function getWorkforceManifestFile(name) {
  return join(getWorkforceDir(), `${name}.json`);
}

/**
 * A manifest name is valid iff it is a non-empty string of `[A-Za-z0-9._-]`
 * whose first character is alphanumeric (`[A-Za-z0-9]`; same charset and rule
 * as a profile name). It rides in both a filename and the deterministic
 * `wf-<name>-` worker-name prefix, so this charset keeps it safe on disk and as
 * a broker/supervisor worker id. Pure.
 */
export function isValidManifestName(name) {
  return typeof name === 'string' && /^[a-z0-9][a-z0-9._-]*$/i.test(name);
}

/** An empty v1 manifest with the given name. Pure. */
export function emptyWorkforceManifest(name) {
  return { version: WORKFORCE_MANIFEST_VERSION, name: String(name), workers: [] };
}

// A workforce role name (a capability token): starts with a letter/digit, then
// letters/digits/`. _ + -`. No `:` (that delimits rank↔role in the mapped job
// type). Roles are lowercased to match `normalizeCapabilities`.
export const WORKFORCE_ROLE_RE = /^[a-z0-9][a-z0-9._+-]*$/i;

/**
 * Parse a `--roles a,b,c` value (string | string[]) into a deduped, validated,
 * lowercased list of role names. Returns `{ roles, errors }`. Pure.
 */
export function parseRolesList(raw) {
  const fromArray = Array.isArray(raw);
  const rawItems = fromArray ? raw : [raw];
  const seen = new Set();
  const roles = [];
  const errors = [];
  for (const rawItem of rawItems) {
    if (typeof rawItem !== 'string') {
      // Array elements must all be strings. For a lone scalar, a nullish value
      // means "no roles supplied" (empty result, no error), but any other
      // non-string (e.g. boolean `true` from a value-less `--roles` flag, or a
      // torn JSON value) is a malformed value, not a role — reject it rather
      // than coerce it into a phantom role like "true".
      if (fromArray || rawItem != null) {
        errors.push(`invalid role ${JSON.stringify(rawItem)} (expected a role-name string)`);
      }
      continue;
    }
    // A single value may itself be comma-separated (`--roles a,b`); repeated
    // flags arrive as an array whose elements may also be comma-separated
    // (`--roles a,b --roles c`), so split every element on commas.
    for (const item of rawItem.split(',')) {
      const r = item.trim().toLowerCase();
      if (!r) continue;
      if (!WORKFORCE_ROLE_RE.test(r)) { errors.push(`invalid role "${item.trim()}" (use letters, digits, and . _ + -)`); continue; }
      if (seen.has(r)) continue;
      seen.add(r);
      roles.push(r);
    }
  }
  return { roles, errors };
}

/**
 * Map an explicit role list to repeatable `--job-type <rank>:<role>` tokens,
 * resolved AT START TIME from the manifest and the hired profile's rank —
 * independent of what the profile was hired with (the install script hires with
 * `--capabilities ""`). `["pr-review"]` × rank `senior` → `["senior:pr-review"]`.
 * Pure and unit-tested.
 */
export function rolesToJobTypes(roles, rank) {
  if (!Array.isArray(roles)) return [];
  const r = String(rank || '').trim();
  return roles.map((role) => `${r}:${String(role).trim()}`);
}

/**
 * Translate one manifest entry (+ the resolved hired-profile rank) into the
 * `nano work` argv tail a supervised worker runs with:
 *   - `roles: "auto"` → `--auto [--auto-scope <s>]` (no capability gate; serves
 *     every deployed agent job type — what the install script sets).
 *   - `roles: [...]`  → repeatable `--job-type <rank>:<role>` per role.
 * Then any verbatim `entry.args` escape-hatch flags are appended. Neither form
 * mutates the hired profile. Pure and unit-tested.
 */
export function manifestEntryToWorkArgs(entry, rank) {
  const out = [];
  const roles = entry?.roles;
  if (roles === 'auto' || roles == null) {
    out.push('--auto');
    const scope = typeof entry?.autoScope === 'string' ? entry.autoScope.trim() : '';
    if (scope) out.push('--auto-scope', scope);
  } else if (Array.isArray(roles)) {
    for (const jt of rolesToJobTypes(roles, rank)) out.push('--job-type', jt);
  }
  for (const a of normalizeArgList(entry?.args)) out.push(a);
  return out;
}

/** The ownership prefix for a manifest's workforce-owned workers. Pure. */
export function workforceOwnerPrefix(manifest) {
  return `wf-${manifest}-`;
}

/** The deterministic worker name for the Nth instance of a profile. Pure. */
export function workforceWorkerName(manifest, profile, index) {
  return `${workforceOwnerPrefix(manifest)}${profile}-${index}`;
}

/**
 * Is worker `id` owned by `manifest`? A worker name is
 * `wf-<manifest>-<profile>-<index>`, and BOTH the manifest name and the profile
 * may contain `-` (see `isValidManifestName`), so a bare `wf-<manifest>-` prefix
 * test is ambiguous: manifest `a` would otherwise claim `wf-a-b-...` workers that
 * actually belong to manifest `a-b`, letting `workforce start/stop/status`
 * stop or report another manifest's workers. We disambiguate by LONGEST-prefix
 * ownership against the manifest names that exist on this machine
 * (`manifestNames`): `id` belongs to `manifest` only when no OTHER existing
 * manifest name is a longer `wf-<name>-` prefix of `id`. When `manifestNames` is
 * absent/empty this degrades to the plain prefix test (unchanged behaviour), so
 * a worker whose more-specific owner no longer exists on disk stays claimable as
 * an orphan under its prefix. Pure.
 */
export function isWorkforceOwnedWorker(id, manifest, manifestNames) {
  if (typeof id !== 'string' || !id.startsWith(workforceOwnerPrefix(manifest))) return false;
  const names = Array.isArray(manifestNames) ? manifestNames : [];
  for (const other of names) {
    if (other === manifest) continue;
    if (other.length > manifest.length && id.startsWith(workforceOwnerPrefix(other))) return false;
  }
  return true;
}

/**
 * Parse the `<profile>` embedded in a deterministic
 * `wf-<manifest>-<profile>-<index>` worker id, given the owning manifest.
 * Returns the profile string, or `null` when `id` does not carry this manifest's
 * `wf-<manifest>-` prefix or does not end in a `-<index>` counter (a hand-added
 * id that merely shares the prefix). A profile name may itself contain dashes,
 * so we peel the trailing `-<digits>` index and treat the remainder as the
 * profile. Pure — mirrors `workforceWorkerName`'s construction.
 */
export function workforceProfileFromWorkerName(manifest, id) {
  const prefix = workforceOwnerPrefix(manifest);
  if (typeof id !== 'string' || !id.startsWith(prefix)) return null;
  const rest = id.slice(prefix.length);
  const m = rest.match(/^(.+)-(\d+)$/);
  return m ? m[1] : null;
}

/**
 * Expand a manifest into the flat list of desired workers it describes:
 * `[{ name, profile, index, entry }]`, one per instance. Pure.
 */
export function expandWorkforceDesired(manifest) {
  const name = manifest?.name;
  const entries = Array.isArray(manifest?.workers) ? manifest.workers : [];
  const out = [];
  for (const entry of entries) {
    const profile = entry?.profile;
    const instances = Number(entry?.instances) || 0;
    for (let i = 1; i <= instances; i++) {
      out.push({ name: workforceWorkerName(name, profile, i), profile, index: i, entry });
    }
  }
  return out;
}

/**
 * The convergent reconcile diff for `workforce start`, factored as a PURE
 * function over (desired workers, live supervisor workers, manifest name) so it
 * is unit-testable directly (mirroring how `diffJobTypes` is factored):
 *   - `toStart`   — desired workers not currently running (by exact name).
 *   - `toStop`    — live workers OWNED by this manifest (the `wf-<manifest>-`
 *                   name prefix) that are no longer desired (entry removed or
 *                   `instances` reduced).
 *   - `toRestart` — desired workers present in supervisor status under the same
 *                   profile but NOT actually running (e.g. `state: "down"` while
 *                   crashed / mid-backoff). Restarting them lets `workforce
 *                   start` converge back to the desired *running* fleet instead
 *                   of counting a down worker as "unchanged". A live worker with
 *                   no `state` field (older status payloads) is assumed running.
 *   - `unchanged` — desired workers already running under the same profile.
 *   - `collisions`— a desired name is already taken by a worker running a
 *                   DIFFERENT profile (a hand-added worker that clashes): it is
 *                   neither started (don't clobber) nor stopped (not ours).
 * Workers NOT owned by this manifest (added by hand with `supervisor add`, or
 * owned by another manifest) are never in `toStop`. `desired` is
 * `[{ name, profile, ... }]`; `live` is `[{ id, profile }]`.
 *
 * `skippedProfiles` names manifest entries whose profile could not be resolved
 * this run (a local config error, e.g. a deleted hire). Such an entry produces
 * NO desired workers, so its already-running `wf-<manifest>-<profile>-*` workers
 * would otherwise be swept into `toStop` — turning a validation error into a
 * destructive teardown. We PROTECT those workers instead: they are left running
 * (reported under `protected`) so a config problem never tears down part of the
 * live fleet. Pure.
 */
export function reconcileWorkforce({ desired, live, manifest, skippedProfiles, manifestNames }) {
  const liveList = Array.isArray(live) ? live : [];
  const liveById = new Map();
  for (const w of liveList) { if (w && typeof w.id === 'string') liveById.set(w.id, w); }
  const desiredList = Array.isArray(desired) ? desired : [];
  const desiredNames = new Set(desiredList.map((d) => d.name));
  const protectedProfiles = new Set(Array.isArray(skippedProfiles) ? skippedProfiles : []);
  // Compare the worker id's EMBEDDED profile exactly against skippedProfiles.
  // A prefix `startsWith` check would over-match when profile names contain '-'
  // (e.g. skipping "a" must not protect "a-b"'s `wf-<manifest>-a-b-*` workers).
  const isProtected = (id) => protectedProfiles.has(workforceProfileFromWorkerName(manifest, id));
  const toStart = [];
  const toRestart = [];
  const unchanged = [];
  const collisions = [];
  for (const d of desiredList) {
    const existing = liveById.get(d.name);
    if (!existing) { toStart.push(d); continue; }
    if (existing.profile != null && d.profile != null && existing.profile !== d.profile) {
      collisions.push({ name: d.name, wantProfile: d.profile, haveProfile: existing.profile });
      continue;
    }
    // A worker known to the supervisor but NOT running (state present and not
    // "running", e.g. "down" while crashed/mid-backoff) is restarted so `start`
    // converges to the desired *running* fleet. Missing state ⇒ assume running.
    if (existing.state != null && existing.state !== 'running') { toRestart.push(d); continue; }
    unchanged.push(d);
  }
  const toStop = [];
  const protectedWorkers = [];
  for (const w of liveList) {
    if (!w || typeof w.id !== 'string') continue;
    if (!isWorkforceOwnedWorker(w.id, manifest, manifestNames) || desiredNames.has(w.id)) continue;
    if (isProtected(w.id)) { protectedWorkers.push(w.id); continue; }
    toStop.push(w.id);
  }
  return { toStart, toRestart, toStop, unchanged, collisions, protected: protectedWorkers };
}

/**
 * Validate + normalize one stored manifest entry, returning `{ entry }` or
 * `{ error }`. Enforces: a profile string, `instances` in `[1, MAX_ADD_INSTANCES]`,
 * and `roles` being either `"auto"` (with an optional `autoScope`) or a
 * non-empty array of valid role names. Pure — no config/hire I/O (the profile's
 * EXISTENCE is checked at add/start against `hires`, not here). Pure.
 */
export function normalizeManifestEntry(entry) {
  if (!entry || typeof entry !== 'object' || Array.isArray(entry)) return { error: 'entry is not an object' };
  const profile = String(entry.profile || '').trim();
  if (!profile) return { error: 'entry is missing a profile' };
  // A manifest is hand-editable, so enforce the same safe charset as a hired
  // profile name here: the profile rides into the deterministic
  // `wf-<manifest>-<profile>-<index>` worker id, and a torn value like "bad
  // name" would otherwise pass and fail later in a less obvious place.
  if (!isValidProfileName(profile)) {
    return { error: `entry "${profile}": invalid profile name (use letters, digits, dot, dash or underscore)` };
  }
  const { count, error } = parseInstancesCount(entry.instances, 'workforce add');
  if (error) return { error: `entry "${profile}": ${error}` };
  let roles;
  let autoScope;
  // Distinguish an ABSENT `roles` field (a legitimate "default to auto") from a
  // field that is PRESENT but malformed — including an explicit `null`, which is
  // a torn value, not "auto". Keying on presence (mirrors the strict `workers:
  // null` rejection above) surfaces the corruption instead of silently
  // broadening the worker to `--auto` serving.
  const rolesAbsent = !('roles' in entry) || entry.roles === undefined;
  if (entry.roles === 'auto' || rolesAbsent) {
    roles = 'auto';
    const scope = typeof entry.autoScope === 'string' ? entry.autoScope.trim() : '';
    if (scope) autoScope = scope;
  } else if (Array.isArray(entry.roles)) {
    const { roles: rs, errors } = parseRolesList(entry.roles);
    if (errors.length) return { error: `entry "${profile}": ${errors.join('; ')}` };
    if (rs.length === 0) return { error: `entry "${profile}": roles array is empty` };
    roles = rs;
  } else {
    return { error: `entry "${profile}": roles must be "auto" or an array of role names` };
  }
  // `args` is documented as an array of extra verbatim `work` flags. Like
  // roles/workers above, distinguish an ABSENT `args` (legitimately "no extra
  // flags") from one that is PRESENT but malformed. Left to normalizeArgList, a
  // torn/hand-edited value such as { "args": [true] } (or an empty string) would
  // be silently dropped/coerced, so the flag looks accepted when it was actually
  // discarded — contradicting the "malformed manifests are refused" contract and
  // making debugging hard. Reject non-string / empty values here, naming the
  // entry, rather than normalize them away.
  const argsAbsent = !('args' in entry) || entry.args === undefined;
  let args = [];
  if (!argsAbsent) {
    if (!Array.isArray(entry.args)) {
      return { error: `entry "${profile}": args must be an array of flag strings` };
    }
    for (const a of entry.args) {
      if (typeof a !== 'string') {
        return { error: `entry "${profile}": invalid arg ${JSON.stringify(a)} (expected a flag string)` };
      }
      if (a.length === 0) {
        return { error: `entry "${profile}": args contains an empty string (expected a flag string)` };
      }
    }
    args = normalizeArgList(entry.args);
  }
  const out = { profile, instances: count, roles };
  if (autoScope) out.autoScope = autoScope;
  if (args.length) out.args = args;
  return { entry: out };
}

/**
 * Validate a parsed manifest object against the v1 schema, THROWING a clear
 * error naming the file path on any problem (mirroring `readConfigStrict()`'s
 * "absent vs unreadable" distinction — a torn/unknown manifest is never silently
 * treated as empty). Refuses an unknown `version` rather than best-effort
 * parsing. Returns the normalized manifest.
 */
export function validateWorkforceManifest(parsed, file, expectedName) {
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`workforce manifest ${file} is malformed (expected a JSON object).`);
  }
  if (parsed.version !== WORKFORCE_MANIFEST_VERSION) {
    throw new Error(`workforce manifest ${file} has unsupported version ${JSON.stringify(parsed.version)} (this build understands version ${WORKFORCE_MANIFEST_VERSION}).`);
  }
  // Distinguish an ABSENT `workers` field (a legitimately empty manifest) from
  // one that is PRESENT but not an array — including an explicit `null`, which
  // is a malformed value, not "empty". `!= null` used to let `null` slip
  // through as empty; keying on presence surfaces the corruption instead.
  if ('workers' in parsed && parsed.workers !== undefined && !Array.isArray(parsed.workers)) {
    throw new Error(`workforce manifest ${file} has a malformed "workers" field (expected an array, got ${parsed.workers === null ? 'null' : typeof parsed.workers}).`);
  }
  const workersRaw = Array.isArray(parsed.workers) ? parsed.workers : [];
  const workers = [];
  const seenProfiles = new Set();
  for (const raw of workersRaw) {
    const norm = normalizeManifestEntry(raw);
    if (norm.error) throw new Error(`workforce manifest ${file}: ${norm.error}.`);
    // Reject duplicate profiles: two entries for the same profile expand to the
    // same deterministic `wf-<manifest>-<profile>-<index>` worker names, so
    // `workforce start` would try `supervisor add` for the same worker id twice
    // and fail non-deterministically. Surface the corruption here (naming the
    // path) — use "instances" to run multiple copies of one profile.
    if (seenProfiles.has(norm.entry.profile)) {
      throw new Error(`workforce manifest ${file} has a duplicate profile ${JSON.stringify(norm.entry.profile)} — each profile may appear at most once (use "instances" to run more than one).`);
    }
    seenProfiles.add(norm.entry.profile);
    workers.push(norm.entry);
  }
  const onDiskName = typeof parsed.name === 'string' && parsed.name.trim() ? parsed.name.trim() : '';
  // When loaded by name, the file's identity (its path) is authoritative: a
  // hand-edited `name` that disagrees would make writeWorkforceManifest() target
  // a *different* file, silently corrupting an unrelated manifest. Refuse it
  // rather than trust the field (mirrors the strict "surface corruption" ethos).
  const expected = String(expectedName || '').trim();
  if (expected && onDiskName && onDiskName !== expected) {
    throw new Error(`workforce manifest ${file} declares name ${JSON.stringify(onDiskName)} but was loaded as ${JSON.stringify(expected)} — the manifest name must match its filename.`);
  }
  const name = onDiskName || expected;
  return { version: WORKFORCE_MANIFEST_VERSION, name, workers };
}

/**
 * Read + validate a manifest by name. Returns the normalized manifest, or
 * `null` when the file is absent. THROWS (naming the path) on an unreadable
 * file, torn/non-JSON content, or a schema/version violation — so callers never
 * mistake "unreadable" for "empty".
 */
export function readWorkforceManifestStrict(name) {
  const file = getWorkforceManifestFile(name);
  if (!existsSync(file)) return null;
  let raw;
  try { raw = readFileSync(file, 'utf-8'); }
  catch (err) { throw new Error(`could not read workforce manifest ${file}: ${err.message}`); }
  let parsed;
  try { parsed = JSON.parse(raw); }
  catch (err) { throw new Error(`workforce manifest ${file} is not valid JSON: ${err.message}`); }
  return validateWorkforceManifest(parsed, file, name);
}

/** Atomically persist a manifest to `<stateHome>/workforce/<name>.json`. */
export function writeWorkforceManifest(manifest) {
  mkdirSync(getWorkforceDir(), { recursive: true });
  const target = getWorkforceManifestFile(manifest.name);
  const tmp = `${target}.${process.pid}.${Date.now()}.tmp`;
  // Owner-only (0600): manifests record forwarded `work` flags via `args`
  // (e.g. `--env NAME=VALUE`), so keep them out of world-readable view on
  // multi-user machines, consistent with supervisor.json.
  writeFileSync(tmp, JSON.stringify(manifest, null, 2), { mode: 0o600 });
  try { renameSync(tmp, target); }
  catch (err) { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } throw err; }
}

/** All manifest names that exist on disk (sorted). Best-effort IO. */
export function listWorkforceManifestNames() {
  let entries;
  try { entries = readdirSync(getWorkforceDir()); }
  catch { return []; }
  return entries
    .filter((f) => f.endsWith('.json'))
    .map((f) => f.slice(0, -'.json'.length))
    .filter((n) => n && isValidManifestName(n))
    .sort();
}

/**
 * Append or update-in-place a manifest entry, matched by `profile` (idempotent,
 * matching `hire`'s update-in-place semantics). Returns a new manifest. Pure.
 */
export function upsertManifestEntry(manifest, entry) {
  const workers = Array.isArray(manifest.workers) ? manifest.workers.slice() : [];
  const idx = workers.findIndex((w) => w && w.profile === entry.profile);
  if (idx >= 0) workers[idx] = entry; else workers.push(entry);
  return { ...manifest, workers };
}

/**
 * Drop a manifest entry by profile, or clear ALL entries when `profile` is
 * `"all"`. Returns `{ manifest, removed }` where `removed` lists the dropped
 * profiles. Pure.
 */
export function removeManifestEntry(manifest, profile) {
  const workers = Array.isArray(manifest.workers) ? manifest.workers : [];
  if (profile === 'all') {
    return { manifest: { ...manifest, workers: [] }, removed: workers.map((w) => w && w.profile).filter(Boolean) };
  }
  const kept = [];
  let removed = null;
  for (const w of workers) {
    if (w && w.profile === profile) removed = w.profile;
    else kept.push(w);
  }
  return { manifest: { ...manifest, workers: kept }, removed: removed ? [removed] : [] };
}

/** Human-readable one-line summary of an entry's roles. Pure. */
export function describeEntryRoles(entry) {
  if (Array.isArray(entry?.roles)) return entry.roles.join(', ');
  const scope = typeof entry?.autoScope === 'string' && entry.autoScope ? ` (scope ${entry.autoScope})` : '';
  return `auto${scope}`;
}

/** Render a manifest as an aligned text table for `workforce list`. Pure. */
export function formatWorkforceManifest(manifest) {
  const lines = [];
  lines.push(`Workforce "${manifest.name}" (v${manifest.version ?? WORKFORCE_MANIFEST_VERSION}):`);
  const entries = Array.isArray(manifest.workers) ? manifest.workers : [];
  if (entries.length === 0) {
    lines.push('  (empty — add workers with: c8ctl nano workforce add <profile> --instances N [--auto|--roles a,b])');
    return lines.join('\n');
  }
  const rows = entries.map((e) => ({
    profile: String(e.profile),
    instances: String(e.instances ?? 1),
    roles: describeEntryRoles(e),
    args: Array.isArray(e.args) && e.args.length ? e.args.join(' ') : '-',
  }));
  const head = { profile: 'PROFILE', instances: 'INSTANCES', roles: 'ROLES', args: 'ARGS' };
  const cols = ['profile', 'instances', 'roles', 'args'];
  const width = {};
  for (const c of cols) width[c] = Math.max(head[c].length, ...rows.map((r) => r[c].length));
  const fmt = (r) => '  ' + cols.map((c) => r[c].padEnd(width[c])).join('  ');
  lines.push(fmt(head));
  for (const r of rows) lines.push(fmt(r));
  return lines.join('\n');
}

/**
 * Build the `workforce status` report — the manifest's entries joined against
 * the live supervisor worker set — as a plain data object (also the `--json`
 * shape). For each entry it reports desired vs actual instance counts and the
 * per-instance worker (present/state/pid/uptime/restarts); plus `extra` workers
 * owned by this manifest (the `wf-<name>-` prefix) that no entry desires. Pure
 * over its inputs. `live` is an array of summarized supervisor workers.
 */
export function buildWorkforceStatus(manifest, name, live, supervisorRunning, manifestNames) {
  const liveList = Array.isArray(live) ? live : [];
  const liveById = new Map();
  for (const w of liveList) { if (w && typeof w.id === 'string') liveById.set(w.id, w); }
  const entriesRaw = Array.isArray(manifest?.workers) ? manifest.workers : [];
  const desiredNames = new Set();
  const entries = entriesRaw.map((e) => {
    const workers = [];
    let running = 0;
    for (let i = 1; i <= (Number(e.instances) || 0); i++) {
      const wname = workforceWorkerName(name, e.profile, i);
      desiredNames.add(wname);
      const w = liveById.get(wname) || null;
      // Mirror reconcile's collision rule: a live worker occupying the desired
      // NAME but running a DIFFERENT profile does NOT satisfy this instance
      // (workforce start skips such a name collision rather than clobbering it).
      // Treat it as a collision — the desired instance is effectively absent —
      // and surface the intruding profile so status doesn't mask the clash by
      // reporting the instance as "running".
      const collision = w && w.profile != null && e.profile != null && String(w.profile) !== String(e.profile)
        ? String(w.profile)
        : null;
      const eff = collision ? null : w;
      // Mirror reconcile: a live worker with no `state` (older supervisor
      // status payloads) is assumed running, not "undefined".
      const state = eff ? (eff.state != null ? String(eff.state) : 'running') : 'absent';
      if (state === 'running') running++;
      workers.push({
        name: wname,
        present: Boolean(eff),
        state,
        pid: eff && eff.pid != null ? eff.pid : null,
        uptimeMs: eff && Number.isFinite(eff.uptimeMs) ? eff.uptimeMs : null,
        restarts: eff ? Number(eff.restarts) || 0 : 0,
        collision,
      });
    }
    return {
      profile: e.profile,
      roles: e.roles,
      autoScope: e.autoScope ?? null,
      desired: Number(e.instances) || 0,
      running,
      workers,
    };
  });
  const extra = liveList
    .filter((w) => w && typeof w.id === 'string' && isWorkforceOwnedWorker(w.id, name, manifestNames) && !desiredNames.has(w.id))
    .map((w) => ({ name: w.id, profile: w.profile ?? null, state: w.state != null ? String(w.state) : 'running', pid: w.pid ?? null }));
  return {
    name,
    exists: Boolean(manifest),
    supervisorRunning: Boolean(supervisorRunning),
    entries,
    extra,
  };
}

/** Render a `buildWorkforceStatus` report as an aligned text table. Pure. */
export function formatWorkforceStatus(report) {
  const lines = [];
  lines.push(`Workforce "${report.name}":`);
  if (!report.exists) {
    lines.push('  (no manifest — create one with: c8ctl nano workforce add <profile> ...)');
    return lines.join('\n');
  }
  lines.push(`  supervisor: ${report.supervisorRunning ? 'running' : 'not running'}`);
  const entries = Array.isArray(report.entries) ? report.entries : [];
  if (entries.length === 0) {
    lines.push('  (empty manifest)');
    return lines.join('\n');
  }
  const rows = [];
  for (const e of entries) {
    for (const w of e.workers) {
      rows.push({
        worker: w.name,
        profile: String(e.profile),
        desired: `${e.running}/${e.desired}`,
        state: w.collision ? `collision(${w.collision})` : w.state,
        pid: w.pid ? String(w.pid) : '-',
        restarts: String(w.restarts),
        uptime: w.state === 'running' && w.uptimeMs != null ? formatDuration(w.uptimeMs) : '-',
      });
    }
  }
  if (rows.length > 0) {
    const head = { worker: 'WORKER', profile: 'PROFILE', desired: 'RUN/WANT', state: 'STATE', pid: 'PID', restarts: 'RESTARTS', uptime: 'UPTIME' };
    const cols = ['worker', 'profile', 'desired', 'state', 'pid', 'restarts', 'uptime'];
    const width = {};
    for (const c of cols) width[c] = Math.max(head[c].length, ...rows.map((r) => r[c].length));
    const fmt = (r) => '  ' + cols.map((c) => r[c].padEnd(width[c])).join('  ');
    lines.push('');
    lines.push(fmt(head));
    for (const r of rows) lines.push(fmt(r));
  }
  const missing = entries.filter((e) => e.running < e.desired);
  if (missing.length > 0) {
    lines.push('');
    lines.push(`  Missing: ${missing.map((e) => `${e.profile} (${e.running}/${e.desired})`).join(', ')} — run: c8ctl nano workforce start${report.name === DEFAULT_WORKFORCE_MANIFEST ? '' : ` --manifest ${report.name}`}`);
  }
  if (Array.isArray(report.extra) && report.extra.length > 0) {
    lines.push('');
    lines.push(`  Extra (owned by this workforce, not desired): ${report.extra.map((w) => w.name).join(', ')} — will be stopped on next start.`);
  }
  return lines.join('\n');
}

/** Resolve the manifest name from `--manifest` (default `default`). Pure. */
