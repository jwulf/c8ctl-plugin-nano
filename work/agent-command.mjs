// Agent command lines, CLI version probe, job-type tokens and hire capability assignment. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { spawnSync } from 'node:child_process';
import { delimiter, isAbsolute } from 'node:path';
import { brokerTokenStripNames, collectCredentialValues, ghBrokerEnabled, scrubCredentialEnv } from '../gh-broker.mjs';
import { getLogger } from '../lib/paths.mjs';
import { readConfig, writeConfig } from '../lib/config.mjs';
import { ENV_NAME_RE, isValidProfileName, normalizeArgList, normalizeCapabilities, normalizeEnvMap, normalizeStoredProfile, readHires } from '../lib/hires.mjs';

// #110: resolve a role's agentic setting (protocol/permission) with a uniform
// env-override → profile → default precedence, tolerating invalid values at
// every layer. A one-off worker env var wins if it names an allowed value; else
// the persisted hire profile decides if it holds an allowed value; else the safe
// default. Reserved-but-allowed values (e.g. escalate/filter) carry through
// verbatim; unknown values are ignored and fall through to the next layer.
export function resolveAgenticSetting(envValue, profileValue, allowed, dflt) {
  const env = String(envValue || '').trim().toLowerCase();
  if (allowed.includes(env)) return env;
  const profile = String(profileValue || '').trim().toLowerCase();
  if (allowed.includes(profile)) return profile;
  return dflt;
}

// Parse repeatable `--env NAME=VALUE` CLI input (string | string[]) into a map.
// The value may contain `=`; only the first `=` splits. Returns { env, errors }.
export function parseEnvPairs(input) {
  const list = input == null ? [] : (Array.isArray(input) ? input : [input]);
  const env = {};
  const errors = [];
  for (const item of list) {
    const s = String(item);
    const eq = s.indexOf('=');
    // Never echo the value in diagnostics — a user may pass a secret via --env.
    if (eq <= 0) { errors.push(`--env entry ${eq === 0 ? 'has an empty name' : 'must be NAME=VALUE'} (value hidden)`); continue; }
    const name = s.slice(0, eq);
    if (!ENV_NAME_RE.test(name)) { errors.push(`--env name "${name}" is invalid (must match ${ENV_NAME_RE.source})`); continue; }
    env[name] = s.slice(eq + 1);
  }
  return { env, errors };
}

// POSIX single-quote a string so it survives `sh -c`/shell:true as one literal
// argv token, no matter what it contains (spaces, $, quotes, globs). Empty
// string → ''. This is what keeps structured `--arg` values injection-safe even
// though the harness is spawned through a shell (for PATH resolution).
export function shQuote(s) {
  return `'${String(s).replace(/'/g, `'\\''`)}'`;
}

// Build the shell command line for the agent harness: the base command followed
// by each structured argument, shell-quoted. With no args the command is used
// verbatim (preserving pre-existing hires that baked switches into the command).
export function buildAgentCommandLine(command, args) {
  const list = normalizeArgList(args);
  if (list.length === 0) return command;
  return `${command} ${list.map(shQuote).join(' ')}`;
}

// #243: extract a plausible version token from an agent CLI's `--version` output for
// the durable transcript's provenance block. Prefers a semver-ish token, else the
// first non-empty line; length-capped so a chatty (or adversarial) harness can't bloat
// the transcript. Returns null when nothing usable is present.
export function extractVersionToken(text) {
  const s = String(text || '');
  const semver = s.match(/\bv?\d+\.\d+(?:\.\d+)?(?:[-+][0-9A-Za-z.-]+)?\b/);
  if (semver) return semver[0].slice(0, 64);
  const firstLine = s.split(/\r?\n/).map((l) => l.trim()).find((l) => l.length > 0);
  return firstLine ? firstLine.slice(0, 64) : null;
}

export function agentCliProbeEnv(baseEnv = process.env, profileEnv = undefined, { brokerActive = ghBrokerEnabled() } = {}) {
  const base = baseEnv || {};
  const prof = normalizeEnvMap(profileEnv);
  const env = { ...base, ...prof };
  if (!brokerActive) return env;
  const stripNames = brokerTokenStripNames({ brokerActive: true, authRefName: null });
  const values = collectCredentialValues(stripNames, [base, prof]);
  scrubCredentialEnv(env, { stripNames, secretValues: values });
  return env;
}

export function probeAgentCliVersion(command, { timeoutMs = 1500, run = spawnSync, env = undefined } = {}) {
  if (typeof command !== 'string' || command.trim() === '') return null;
  if (String(process.env.NANO_AGENT_CLI_PROBE || '').trim().toLowerCase() === 'off') return null;
  // #257 review: only probe a BARE single executable. `buildAgentCommandLine`
  // preserves an embedded-argument `command` verbatim when structured args are
  // empty (e.g. `command: "node agent.js"`), so `${command} --version` would run
  // that script/compound command — probing the interpreter or a wholly different
  // program — and persist a false `agentCliVersion`. A token carrying whitespace or
  // shell metacharacters is not a bare executable: omit the probe rather than
  // record a wrong (or side-effecting) reading. A plain path token (with / \ : . _ -)
  // is still allowed so an absolute harness path probes normally.
  if (!/^[\w./\\:+-]+$/.test(command.trim())) return null;
  // #257 review: SKIP a RELATIVE path command (a token carrying a path separator
  // that is not absolute, e.g. `./harness`, `../bin/tool`, `sub/dir/cmd`). Unlike a
  // bare PATH-resolved name (cwd-independent) or an absolute path (fully determined),
  // a relative path resolves against the probe's cwd — which is the WORKER's cwd, NOT
  // the per-job `cwd` (a fresh run dir / cloned repo) the harness is actually launched
  // from in `runAgentJob`. Probing `./harness` here could read a different file/version
  // than the command the job runs (or find nothing where the job would), persisting a
  // false/omitted `agentCliVersion`. Best-effort: omit rather than record a wrong
  // reading for a command whose resolution is cwd-ambiguous.
  {
    const cmd = command.trim();
    if (/[\\/]/.test(cmd) && !isAbsolute(cmd)) return null;
    // #257 review: a BARE PATH-resolved name is only cwd-independent if PATH itself
    // is. If the caller-supplied env's PATH carries a RELATIVE or EMPTY entry (e.g.
    // `.`, an empty field meaning cwd, or `./node_modules/.bin`), resolution depends
    // on the working directory — and the probe's cwd (the WORKER's) is NOT the per-job
    // cwd (the run dir / cloned repo) the harness is launched from — so `--version`
    // could resolve a different executable/version than the job's. Omit rather than
    // record a cwd-ambiguous reading. An ABSOLUTE command bypasses PATH entirely, so
    // it is unaffected; a probe with no explicit `env` inherits `process.env` verbatim
    // (the caller opted into that resolution) and is left untouched.
    if (env && !isAbsolute(cmd)) {
      const pathVar = env.PATH ?? env.Path ?? env.path ?? '';
      if (String(pathVar).split(delimiter).some((e) => e === '' || !isAbsolute(e))) return null;
    }
  }
  let out;
  try {
    out = run(`${command} --version`, {
      shell: true,
      timeout: timeoutMs,
      killSignal: 'SIGKILL',
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      // #257 review: run the probe under the SAME environment the harness will run
      // under (the profile env merged over the host env), so PATH resolution matches
      // the real invocation and the probe can't resolve a different binary than the
      // one the job will spawn. Undefined inherits `process.env` (spawnSync default).
      ...(env ? { env } : {}),
      // #257 review: cap the captured output. Without a finite maxBuffer a harness
      // that streams continuously during the timeout window makes each worker retain
      // unbounded stdout/stderr (exhausting memory) before the 64-byte transcript cap
      // is ever applied. On overflow spawnSync sets `out.error` (ENOBUFS), which the
      // guard below already rejects — so the probe stays best-effort (yields null).
      maxBuffer: 256 * 1024,
      windowsHide: true,
    });
  } catch {
    return null;
  }
  if (!out) return null;
  // #257 review: spawnSync does NOT throw for a normal shell failure or timeout —
  // with `shell: true` it returns a result carrying `error` (spawn failure /
  // ETIMEDOUT) and/or a non-zero/null exit `status`, alongside diagnostic text on
  // stderr (e.g. `/bin/sh: <cmd>: not found`) or a partial capture. Feeding that to
  // extractVersionToken (whose fallback accepts the first non-empty line) would
  // persist the error banner as a bogus `agentCliVersion`. Trust only a clean exit
  // (no `error`, status 0); anything else omits the field.
  if (out.error || out.status !== 0) return null;
  return extractVersionToken(`${out.stdout || ''}\n${out.stderr || ''}`);
}

// A worker job-type token: rank/capability tokens use `:` (rank↔cap) and `+`
// (combined caps) as delimiters, and code-first `@nanobpm/workflow` job types
// are `<flowId>:<taskName>` or an explicit override. The first character must be
// a letter, digit, or `_`; the remainder may also include `. : + -`. Mirrors the
// SDK's assertJobType so a token authored on one side is accepted on the other.
export const JOB_TYPE_TOKEN_RE = /^[A-Za-z0-9_][A-Za-z0-9_.:+-]*$/;

// Parse repeatable `--job-type <token>` CLI input (string | string[]) into a
// deduped, validated list of explicit job types a worker should also service,
// in addition to its rank×capability matrix. Returns { jobTypes, errors }.
export function parseJobTypeFlags(input) {
  const list = input == null ? [] : (Array.isArray(input) ? input : [input]);
  const seen = new Set();
  const jobTypes = [];
  const errors = [];
  for (const item of list) {
    const token = String(item).trim();
    if (!token) { errors.push('--job-type must be a non-empty token'); continue; }
    if (!JOB_TYPE_TOKEN_RE.test(token)) {
      errors.push(`--job-type "${token}" is invalid (must match ${JOB_TYPE_TOKEN_RE.source})`);
      continue;
    }
    if (seen.has(token)) continue;
    seen.add(token);
    jobTypes.push(token);
  }
  return { jobTypes, errors };
}

export function agenticInstanceName(workerName, incarnation) {
  const inc = typeof incarnation === 'string' ? incarnation.replace(/[^A-Za-z0-9._-]/g, '').slice(0, 32) : '';
  return inc ? `${workerName}~${inc}` : workerName;
}

export function jobTypeMatrix(rank, capabilities) {
  const caps = normalizeCapabilities(capabilities);
  const tokens = [rank];
  for (const c of caps) tokens.push(`${rank}:${c}`);
  if (caps.length > 1) tokens.push(`${rank}:${caps.join('+')}`);
  return [...new Set(tokens)];
}

export function diffJobTypes(current, desired) {
  const cur = new Set(current);
  const want = new Set(desired);
  const added = [...want].filter((t) => !cur.has(t));
  const removed = [...cur].filter((t) => !want.has(t));
  return { added, removed };
}

export function writeHire(profile) {
  const cfg = readConfig();
  if (!cfg.hires || typeof cfg.hires !== 'object' || Array.isArray(cfg.hires)) cfg.hires = {};
  cfg.hires[profile.name] = profile;
  writeConfig(cfg);
}

export function applyAssign(existing, incoming, now = new Date().toISOString()) {
  const before = new Set(normalizeCapabilities(existing && existing.capabilities));
  const union = normalizeCapabilities([...before, ...normalizeCapabilities(incoming)]);
  const added = union.filter((c) => !before.has(c));
  return {
    profile: { ...existing, capabilities: union, updatedAt: now },
    added,
  };
}

export function resolveAssignInputs(req, flags) {
  const positional = Array.isArray(req?.positional) ? req.positional : [];
  const name = flags?.name ? String(flags.name).trim() : positional[0];
  const positionalCaps = flags?.name ? positional : positional.slice(1);
  const flagCaps = flags?.capabilities !== undefined ? String(flags.capabilities) : '';
  const incomingRaw = [...positionalCaps, flagCaps].filter(Boolean).join(',');
  return { name, incomingRaw };
}

export async function assignCapabilities(req, flags) {
  const logger = getLogger();
  const { name, incomingRaw } = resolveAssignInputs(req, flags);
  if (!name) {
    logger.error('Usage: c8ctl nano assign <profileName> <cap[,cap...]> [--name <n>] [--capabilities <a,b>]');
    logger.info('Grant new capabilities to an existing hire. List profiles with: c8ctl nano hire --list');
    process.exit(1);
  }
  if (!isValidProfileName(name)) {
    logger.error(`Invalid profile name "${name}". Use letters, digits, dot, dash or underscore.`);
    process.exit(1);
  }

  if (normalizeCapabilities(incomingRaw).length === 0) {
    logger.error('Provide at least one capability to assign.');
    logger.info(`Example: c8ctl nano assign ${name} code-review,testing`);
    process.exit(1);
  }

  const raw = readHires()[name];
  if (!raw) {
    logger.error(`No hire named "${name}". List profiles with: c8ctl nano hire --list`);
    process.exit(1);
  }
  const normalized = normalizeStoredProfile(name, raw);
  if (normalized.error) {
    logger.error(`Cannot assign to "${name}": ${normalized.error}. Re-create it with: c8ctl nano hire`);
    process.exit(1);
  }

  // Preserve createdAt (normalizeStoredProfile drops it) on the canonical form.
  const base = {
    ...normalized.profile,
    createdAt: typeof raw.createdAt === 'string' ? raw.createdAt : new Date().toISOString(),
  };
  const { profile, added } = applyAssign(base, incomingRaw);
  if (added.length === 0) {
    logger.info(`"${name}" already has: ${profile.capabilities.join(', ') || '(none)'} — no change.`);
    return;
  }
  writeHire(profile);

  const matrix = jobTypeMatrix(profile.rank, profile.capabilities);
  logger.info(`Assigned to "${name}" [${profile.rank}]: +${added.join(', ')}`);
  logger.info(`  capabilities: ${profile.capabilities.join(', ')}`);
  logger.info(`  job types (${matrix.length}): ${matrix.join('  ')}`);
  logger.info(`Running workers pick this up automatically within ~1.5s — no restart needed.`);
}
