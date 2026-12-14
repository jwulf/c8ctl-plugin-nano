// `nano hire`: persist an agent profile and print its job-type matrix. Moved from c8ctl-plugin.js.

import { createInterface } from 'node:readline/promises';
import { getLogger } from '../lib/paths.mjs';
import { CONTAINER_SANDBOXES, PERMISSION_MODES, PROTOCOLS, RANKS, SANDBOXES, TERMINAL_MODES, hasValuelessArg, isValidProfileName, normalizeArgList, normalizeCapabilities, readHires } from '../lib/hires.mjs';
import { buildAgentCommandLine, jobTypeMatrix, parseEnvPairs, shQuote, writeHire } from './agent-command.mjs';
import { effectiveHarnessProtocol } from './agent-result.mjs';
import { detectProtocolMismatch } from './agent-result-resolve.mjs';

// #243: best-effort probe of an agent harness CLI's OWN version (distinct from the nano
// plugin/supervisor version), for the durable transcript's provenance block. Runs
// `<command> --version` through a shell (PATH resolution, mirroring how the harness is
// spawned) with a hard timeout + SIGKILL and stdin closed so an interactive harness
// gets EOF and exits rather than hanging. Restricted to a BARE single executable and run
// under the caller-supplied `env` (the merged profile env) so it can neither run an
// embedded-argument command nor resolve a different PATH binary than the real run
// (#257). ENTIRELY best-effort: any failure, timeout, non-zero exit with no version-ish
// output, an embedded/compound command, or unrecognizable output yields null (the field
// is simply omitted). Meant to be called ONCE per worker process (the command is fixed
// per profile), so it never taxes the activation hot path. Disable via
// NANO_AGENT_CLI_PROBE=off. The spawner is injected for deterministic testing.
/**
 * Worker-static env for the harness `--version` probe (issue #470 review): the
 * probe runs the harness binary too, so while the gh broker is on it gets the same
 * credential scrub as a job spawn (credential names + any alias carrying their values).
 */

/**
 * The in-process registry / agentic instance name for a worker (#340 review):
 * `<name>` normally, `<name>~<incarnation>` for an overlapping surge
 * incarnation so two live processes never share an agentic identity. The
 * incarnation is sanitised to `[A-Za-z0-9._-]` (≤32 chars); anything else
 * (absent, blank, all-invalid) yields the bare name.
 */

/**
 * The job-type matrix a worker subscribes to, from a profile's rank
 * and sorted capabilities [c1, c2, ...]:
 *   - `rank`                 (rank alone)
 *   - `rank:c1`, `rank:c2`   (rank + a single capability, "spread")
 *   - `rank:c1+c2+...`       (rank + all capabilities combined; only when >1 cap)
 * Delimiters: `:` separates rank from capabilities, `+` joins combined caps.
 * Capabilities are sorted so the combined token is canonical/predictable.
 */

/**
 * Diff a running set of job-type pollers against a desired set. Pure so the
 * profile-watch reconcile in `work` (which starts pollers for `added` types and
 * gracefully drains pollers for `removed` types) is unit-testable. Order in the
 * returned arrays is stable (desired order for `added`, current order for
 * `removed`) for deterministic logging.
 */

/** Persist a single hire profile into config.json under `hires`. */

/**
 * Merge additional capabilities into an already-normalized profile, returning a
 * new profile object with the union of capabilities (canonical order) and a
 * refreshed `updatedAt`. Pure (no config I/O), so it is unit-testable. Existing
 * fields — including `createdAt` — are preserved. `incoming` may be a
 * comma-string or an array. Returns `{ profile, added }`, where `added` lists
 * the newly gained capabilities (empty when the assign is a no-op).
 */

/**
 * Resolve the profile name and the raw comma-joined capability string for an
 * `assign` invocation from parsed positionals + flags. Pure (no I/O) so the
 * positional-slicing rules are unit-testable.
 *
 * When `--name` is supplied the name does NOT consume a positional, so every
 * positional is a capability. Otherwise the first positional is the name and
 * the rest are capabilities. `--capabilities a,b` is always appended.
 */

/**
 * assign — grant new capabilities (roles) to an existing hire without
 * re-running `hire`. The profile name is positional[0] (or `--name`);
 * capabilities are the remaining positionals and/or `--capabilities a,b`.
 * Capabilities are unioned with the profile's existing set (additive; assign
 * never removes a role) and the updated rank×capability job-type matrix is
 * printed. Running workers hot-reload the new job types within ~1.5s — no
 * restart needed.
 */

/**
 * field can also be supplied via a flag (--name/--rank/--command/--model/
 * --capabilities) for scripting. Prompts only for the fields still missing.
 * `--list` prints existing profiles instead.
 */
export async function hireWorker(req, flags) {
  const logger = getLogger();

  if (flags?.list) {
    const hires = readHires();
    const names = Object.keys(hires);
    if (names.length === 0) {
      logger.info('No hires yet. Create one with: c8ctl nano hire');
      return;
    }
    logger.info('Hired agent profiles:');
    for (const name of names.sort()) {
      const p = hires[name];
      const term = String(p.terminal || '').trim().toLowerCase() === 'pty' ? '; terminal: pty' : '';
      const proto = String(p.protocol || '').trim().toLowerCase() === 'acp' ? '; protocol: acp' : '';
      const perm = (() => {
        const v = String(p.permission || '').trim().toLowerCase();
        // Only surface recognized non-default modes; normalizeStoredProfile
        // coerces unknown/legacy values back to yolo at runtime, so showing them
        // here would make --list disagree with actual behavior.
        return v && v !== 'yolo' && PERMISSION_MODES.includes(v) ? `; permission: ${v}` : '';
      })();
      logger.info(`  ${name}  [${p.rank}]  ${buildAgentCommandLine(p.command, p.args)}  (model: ${p.model || '-'}; caps: ${normalizeCapabilities(p.capabilities).join(', ') || '-'}${term}${proto}${perm})`);
    }
    logger.info('');
    logger.info('Put one to work with: c8ctl nano work <name>');
    return;
  }

  // Seed from flags; prompt for anything still missing. Trim string flags so a
  // stray space can't be persisted into config.json or the spawned command.
  let name = flags?.name ? String(flags.name).trim() : req.positional[0];
  let rank = flags?.rank ? String(flags.rank).trim().toLowerCase() : undefined;
  let command = flags?.command !== undefined ? String(flags.command).trim() : undefined;
  let model = flags?.model !== undefined ? String(flags.model).trim() : undefined;
  let capabilities = flags?.capabilities !== undefined ? flags.capabilities : undefined;
  let sandbox = flags?.sandbox !== undefined ? String(flags.sandbox).trim().toLowerCase() : undefined;
  let image = flags?.image !== undefined ? String(flags.image).trim() : undefined;
  let terminal = flags?.terminal !== undefined ? String(flags.terminal).trim().toLowerCase() : undefined;
  let protocol = flags?.protocol !== undefined ? String(flags.protocol).trim().toLowerCase() : undefined;
  let permission = flags?.permission !== undefined ? String(flags.permission).trim().toLowerCase() : undefined;
  // Structured command-line switches appended to the command when spawned, e.g.
  // `--arg --allow-all` for `copilot`. Repeatable; each --arg is one argv token.
  // A value-less `--arg` (bare flag, boolean `true`) is a malformed invocation —
  // reject it up front rather than silently drop it (mirrors workforce add).
  if (hasValuelessArg(flags?.arg)) {
    logger.error('--arg requires a value (e.g. --arg "--allow-all").');
    process.exit(1);
  }
  const commandArgs = normalizeArgList(flags?.arg);
  const envFromFlags = flags?.env !== undefined;
  const { env: profileEnv, errors: envErrors } = parseEnvPairs(flags?.env);
  if (envErrors.length > 0) {
    logger.error(envErrors.join('; '));
    logger.info('Example: c8ctl nano hire --name coder --rank senior --command copilot --arg --allow-all --env COPILOT_ENABLE_ALL_TOOLS=1');
    process.exit(1);
  }

  const missingRequired = !name || !rank || !command;
  // NOTE: --env is deliberately NOT part of missingOptional — a fully-specified
  // scripted hire must not be forced into interactive mode just to skip env.
  // The env prompt below is gated separately on !envFromFlags, so it only runs
  // when we're already interactive for another reason.
  const missingOptional = model === undefined || capabilities === undefined;
  const interactive = process.stdin.isTTY && process.stdout.isTTY;

  // Non-interactively only name/rank/command are required; model and
  // capabilities are optional (they default to empty), matching how the
  // interactive prompts label them.
  if (missingRequired && !interactive) {
    logger.error('Non-interactive: provide at least --name, --rank and --command.');
    logger.info('Example: c8ctl nano hire --name reviewer --rank senior --command copilot --model gpt-5 --capabilities code-review,testing');
    process.exit(1);
  }

  if (interactive && (missingRequired || missingOptional)) {
    const rl = createInterface({ input: process.stdin, output: process.stdout });
    try {
      console.log('Hire a CLI agent worker. Press Ctrl-C to cancel.');
      console.log('');
      while (!name) {
        const ans = (await rl.question('Profile name: ')).trim();
        if (isValidProfileName(ans)) { name = ans; break; }
        console.log('  Please use letters, digits, dot, dash or underscore.');
      }
      while (!rank) {
        const ans = (await rl.question(`Rank (${RANKS.join('|')}): `)).trim().toLowerCase();
        if (RANKS.includes(ans)) { rank = ans; break; }
        console.log(`  Rank must be one of: ${RANKS.join(', ')}`);
      }
      while (!command) {
        const ans = (await rl.question('CLI command (e.g. copilot, claude, pi): ')).trim();
        if (ans) { command = ans; break; }
        console.log('  A command is required.');
      }
      if (model === undefined) {
        model = (await rl.question('Model name (optional): ')).trim();
      }
      if (capabilities === undefined) {
        capabilities = (await rl.question('Capabilities (comma-separated, optional): ')).trim();
      }
      // Static harness env (permission toggles, etc.). Prompted one NAME=VALUE at
      // a time — blank finishes — so values may safely contain '=' and ','.
      // Skipped when --env was supplied on the command line.
      if (!envFromFlags) {
        console.log('Harness env vars — NAME=VALUE, blank to finish (optional):');
        for (;;) {
          const ans = (await rl.question('  env (NAME=VALUE): ')).trim();
          if (!ans) break;
          const { env: one, errors } = parseEnvPairs([ans]);
          if (errors.length > 0) { console.log(`  ${errors.join('; ')}`); continue; }
          Object.assign(profileEnv, one);
        }
      }
    } finally {
      rl.close();
    }
  }

  // Optional fields default to empty when omitted (e.g. scripted invocations).
  if (model === undefined) model = '';
  if (capabilities === undefined) capabilities = '';
  if (sandbox === undefined || sandbox === '') sandbox = 'none';
  if (image === undefined) image = '';
  if (terminal === undefined || terminal === '') terminal = 'pipe';
  if (protocol === undefined || protocol === '') protocol = 'pipe';
  if (permission === undefined || permission === '') permission = 'yolo';

  if (!SANDBOXES.includes(sandbox)) {
    logger.error(`Invalid --sandbox "${sandbox}". Use one of: ${SANDBOXES.join(', ')}`);
    process.exit(1);
  }
  if (!TERMINAL_MODES.includes(terminal)) {
    logger.error(`Invalid --terminal "${terminal}". Use one of: ${TERMINAL_MODES.join(', ')}`);
    process.exit(1);
  }
  if (!PROTOCOLS.includes(protocol)) {
    logger.error(`Invalid --protocol "${protocol}". Use one of: ${PROTOCOLS.join(', ')}`);
    process.exit(1);
  }
  if (!PERMISSION_MODES.includes(permission)) {
    logger.error(`Invalid --permission "${permission}". Use one of: ${PERMISSION_MODES.join(', ')}`);
    process.exit(1);
  }
  // #110: escalate/filter are accepted and persisted for forward-compatibility,
  // but not yet enforced (pending nano-workforce#559). Warn the operator so a
  // hire is never misread as gating destructive ops today — the value is kept as
  // given (never downgraded to yolo).
  if (permission === 'escalate' || permission === 'filter') {
    logger.warn(`Permission policy "${permission}" is RESERVED and NOT enforced in this build (pending nano-workforce#559): it does not gate anything today and effectively behaves like yolo (auto-allow all permission requests). The value is persisted as-is for forward-compatibility.`);
  }

  if (protocol === 'decide' && CONTAINER_SANDBOXES.has(sandbox)) {
    logger.error('--protocol decide runs nano-coder on the host; it does not combine with a container --sandbox.');
    process.exit(1);
  }
  if (CONTAINER_SANDBOXES.has(sandbox) && !image) {
    logger.error(`--sandbox ${sandbox} requires --image <ref> (the container image the agent runs in).`);
    process.exit(1);
  }

  // Issue #275 (2): refuse the exact hire that caused the incident — a command
  // that runs the harness in ACP mode (`--acp` / `acp` subcommand / `*-acp`
  // adapter binary) persisted with `protocol: pipe`. The worker would pipe plain
  // JSON to an ACP-speaking binary that rejects it and exits 0 empty, silently
  // completing every job it takes. Fail loudly at hire time instead. Checked
  // against the EFFECTIVE protocol (`effectiveHarnessProtocol`): a container
  // sandbox runs pipe-only regardless of `--protocol`, so `--sandbox docker
  // --command 'nano-coder --acp' --protocol acp` is the same empty-husk mismatch
  // and must be rejected at hire time too — otherwise it persists cleanly here
  // and only `work` refuses it later (thread 4118414685).
  const hireEffectiveProtocol = effectiveHarnessProtocol(protocol, CONTAINER_SANDBOXES.has(sandbox));
  const hireMismatch = detectProtocolMismatch({ command, args: commandArgs, protocol: hireEffectiveProtocol });
  if (hireMismatch) {
    logger.error(`Refusing to hire "${name || '(unnamed)'}": ${hireMismatch.reason}`);
    process.exit(1);
  }

  if (!isValidProfileName(name)) {
    logger.error(`Invalid profile name "${name}". Use letters, digits, dot, dash or underscore.`);
    process.exit(1);
  }
  if (!RANKS.includes(rank)) {
    logger.error(`Invalid rank "${rank}". Must be one of: ${RANKS.join(', ')}`);
    process.exit(1);
  }
  if (!command) {
    logger.error('A CLI command is required.');
    process.exit(1);
  }

  const existed = Boolean(readHires()[name]);
  const profile = {
    name,
    rank,
    command,
    args: commandArgs,
    model: model || '',
    capabilities: normalizeCapabilities(capabilities),
    sandbox,
    image: image || '',
    terminal,
    protocol,
    permission,
    env: profileEnv,
    createdAt: new Date().toISOString(),
  };
  writeHire(profile);

  const matrix = jobTypeMatrix(profile.rank, profile.capabilities);
  logger.info(`${existed ? 'Updated' : 'Hired'} "${name}" [${profile.rank}] → ${buildAgentCommandLine(profile.command, profile.args)}`);
  logger.info(`  model: ${profile.model || '(none)'}`);
  logger.info(`  capabilities: ${profile.capabilities.join(', ') || '(none)'}`);
  if (profile.args.length > 0) logger.info(`  args: ${profile.args.map(shQuote).join(' ')}`);
  logger.info(`  sandbox: ${profile.sandbox}${CONTAINER_SANDBOXES.has(profile.sandbox) ? ` (image ${profile.image})` : ''}`);
  logger.info(`  live terminal: ${profile.terminal}${profile.terminal === 'pty' ? ' (streamed + steerable on the relay lane)' : ''}`);
  logger.info(`  protocol: ${profile.protocol}${profile.protocol === 'acp' ? ' (Agent Client Protocol — JSON-RPC over stdio; ACTIVE on the host executor (sandbox=none): the harness is driven over ACP. Container sandboxes (docker/podman) do NOT yet run ACP and are pipe-only today (--terminal pty is host-only))' : ''}`);
  logger.info(`  permission: ${profile.permission}${(profile.permission === 'escalate' || profile.permission === 'filter') ? ' (RESERVED — not yet enforced, pending nano-workforce#559)' : ''}`);
  const envKeys = Object.keys(profile.env);
  if (envKeys.length > 0) logger.info(`  env: ${envKeys.join(', ')}`);
  logger.info(`  job types (${matrix.length}): ${matrix.join('  ')}`);
  logger.info(`Put it to work with: c8ctl nano work ${name}`);
}
