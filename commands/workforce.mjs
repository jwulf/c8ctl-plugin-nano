// `nano workforce`: the add|remove|list|start|status|stop|reload subcommands. Moved from c8ctl-plugin.js.

import { getLogger, hostOutputIsJson } from '../lib/paths.mjs';
import { getSupervisorSocketPath } from '../lib/supervisor-state.mjs';
import { coerceBool, hasValuelessArg, isValidProfileName, normalizeArgList, normalizeStoredProfile, readHiresStrict } from '../lib/hires.mjs';
import { fetchSupervisorWorkers, liveSupervisor, supervisorRequest } from '../lib/supervisor-client.mjs';
import { parseInstancesCount, redactWorkArgs, withConnectionProfileArg } from '../supervisor/js/status.mjs';
import { buildRemoveRequest, startSupervisorWithServicePolicy, streamSupervisorReload, supervisorStopCmd, waitForWorkersDrained } from '../supervisor/js/client.mjs';
import { DEFAULT_WORKFORCE_MANIFEST, buildWorkforceStatus, describeEntryRoles, emptyWorkforceManifest, formatWorkforceManifest, formatWorkforceStatus, isValidManifestName, isWorkforceOwnedWorker, listWorkforceManifestNames, manifestEntryToWorkArgs, parseRolesList, readWorkforceManifestStrict, reconcileWorkforce, removeManifestEntry, upsertManifestEntry, workforceProfileFromWorkerName, workforceWorkerName, writeWorkforceManifest } from './workforce-manifest.mjs';

export function lastManifestValue(flags) {
  // A repeated `--manifest` flag arrives as a string[]; honor the last value.
  let manifest = flags?.manifest;
  if (Array.isArray(manifest)) manifest = manifest.length ? manifest[manifest.length - 1] : '';
  return typeof manifest === 'string' ? manifest.trim() : '';
}

export function workforceManifestName(flags) {
  return lastManifestValue(flags) || DEFAULT_WORKFORCE_MANIFEST;
}

export async function workforceAddCmd(req, flags, manifestName) {
  const logger = getLogger();
  const profile = req.positional[1];
  if (!profile) {
    logger.error('Usage: c8ctl nano workforce add <profile> [--instances <n>] [--auto [--auto-scope <s>] | --roles a,b,c] [--arg <flag> ...] [--manifest <manifest>]');
    process.exit(1);
  }
  if (!isValidProfileName(profile)) {
    logger.error(`Invalid profile name "${profile}". Use letters, digits, dot, dash or underscore.`);
    process.exit(1);
  }
  // The profile must be a hired profile — validated here at `add` and again at
  // `start`. readHiresStrict throws on a torn config (surfaced by the handler).
  const hires = readHiresStrict();
  if (!hires[profile]) {
    logger.error(`No hired profile "${profile}". Create one first with: c8ctl nano hire --name ${profile} --rank <r> --command <cmd>`);
    process.exit(1);
  }
  const { count, error } = parseInstancesCount(flags?.instances, 'workforce add');
  if (error) { logger.error(error); process.exit(1); }
  const auto = coerceBool(flags?.auto, false);
  const rolesFlag = flags?.roles;
  // A bare `--roles` (no value) is parsed as boolean `true` by the flag layer;
  // reject it rather than let `String(true)` create a phantom role named "true"
  // (mirrors how `--instances` rejects a non-numeric value).
  if (rolesFlag === true) {
    logger.error('--roles requires a comma-separated list of role names (e.g. --roles pr-review,fix).');
    process.exit(1);
  }
  // An explicitly provided but empty `--roles` (e.g. `--roles ""`, or an empty
  // array from the flag layer) is a user error, not an implicit "auto": reject
  // it rather than silently defaulting the entry to `roles: "auto"`.
  if (rolesFlag != null && String(rolesFlag).trim() === '') {
    logger.error('--roles requires a comma-separated list of role names (e.g. --roles pr-review,fix).');
    process.exit(1);
  }
  const hasRoles = rolesFlag != null;
  if (flags?.['auto-scope'] === true) {
    logger.error('--auto-scope requires a value.');
    process.exit(1);
  }
  const autoScope = flags?.['auto-scope'] != null ? String(flags['auto-scope']).trim() : '';
  if (auto && hasRoles) {
    logger.error('--auto and --roles are mutually exclusive: an entry is either "auto" (serve all deployed job types) or an explicit role list.');
    process.exit(1);
  }
  if (autoScope && !auto) {
    logger.error('--auto-scope requires --auto.');
    process.exit(1);
  }
  let entry;
  if (hasRoles) {
    const { roles, errors } = parseRolesList(rolesFlag);
    if (errors.length) { logger.error(errors.join('; ')); process.exit(1); }
    if (roles.length === 0) { logger.error('--roles must name at least one role.'); process.exit(1); }
    entry = { profile, instances: count, roles };
  } else {
    // Neither --auto nor --roles → default to "auto" (serve every deployed agent
    // job type), the onboarding/install-script happy path.
    entry = { profile, instances: count, roles: 'auto' };
    if (autoScope) entry.autoScope = autoScope;
  }
  // A value-less `--arg` (a bare flag with no following value) arrives as
  // boolean `true` from the flag layer; normalizeArgList would silently drop it,
  // making a malformed invocation look like it accepted the intended arg. Reject
  // it up front (mirrors the `--roles`/`--auto-scope` value-less validation).
  if (hasValuelessArg(flags?.arg)) {
    logger.error('--arg requires a value (e.g. --arg "--allow-all-tools").');
    process.exit(1);
  }
  const extraArgs = normalizeArgList(flags?.arg);
  if (extraArgs.length) entry.args = extraArgs;

  let manifest = readWorkforceManifestStrict(manifestName) || emptyWorkforceManifest(manifestName);
  const existed = (manifest.workers || []).some((w) => w && w.profile === profile);
  manifest = upsertManifestEntry(manifest, entry);
  writeWorkforceManifest(manifest);
  logger.info(`${existed ? 'Updated' : 'Added'} "${profile}" in workforce "${manifestName}": instances ${count}, roles ${describeEntryRoles(entry)}${extraArgs.length ? `, args ${redactWorkArgs(extraArgs).join(' ')}` : ''}.`);
  logger.info(`Bring it up with: c8ctl nano workforce start${manifestName === DEFAULT_WORKFORCE_MANIFEST ? '' : ` --manifest ${manifestName}`}`);
}

export async function workforceRemoveCmd(req, flags, manifestName) {
  const logger = getLogger();
  const profile = req.positional[1];
  if (!profile) {
    logger.error('Usage: c8ctl nano workforce remove <profile|all> [--stop [--force]] [--manifest <manifest>]');
    process.exit(1);
  }
  const stop = coerceBool(flags?.stop, false);
  const manifest = readWorkforceManifestStrict(manifestName);
  let removed = [];
  if (!manifest) logger.warn(`Workforce "${manifestName}" does not exist — nothing to remove.`);
  else {
    const r = removeManifestEntry(manifest, profile);
    removed = r.removed;
    if (removed.length === 0) logger.warn(`No entry for "${profile}" in workforce "${manifestName}".`);
    else {
      writeWorkforceManifest(r.manifest);
      if (profile === 'all') logger.info(`Cleared workforce "${manifestName}" (${removed.length} entr${removed.length === 1 ? 'y' : 'ies'} removed).`);
      else logger.info(`Removed "${profile}" from workforce "${manifestName}".`);
    }
  }
  // #216: `--stop` additionally stops the matching LIVE owned workers atomically
  // (drain by default, `--force` aborts) without touching the rest of the fleet.
  if (!stop) return;
  if (!await liveSupervisor()) { logger.info('Supervisor is not running — no live workers to stop.'); return; }
  const { running, reachable, workers: live } = await fetchSupervisorWorkers();
  if (!running) { logger.info('Supervisor is not running — no live workers to stop.'); return; }
  if (!reachable) { logger.error('Supervisor status socket is unreachable — cannot enumerate live workers to stop.'); process.exit(1); }
  const ids = selectWorkforceLiveWorkers(live, manifestName, listWorkforceManifestNames(), profile);
  if (ids.length === 0) { logger.info(`No live "${profile}" workers from workforce "${manifestName}" are running.`); return; }
  const force = coerceBool(flags?.force, false);
  let hadError = false;
  const stopped = [];
  const liveProfile = new Map((live || []).filter((w) => w && typeof w.id === 'string').map((w) => [w.id, w.profile ?? workforceProfileFromWorkerName(manifestName, w.id)]));
  for (const id of ids) {
    const res = await supervisorRequest(buildRemoveRequest(id, { force }, { exact: true, profile: liveProfile.get(id) }));
    if (res && res.ok) { stopped.push(id); logger.info(force ? `Removed worker "${id}" (aborted in-flight work).` : `Draining worker "${id}"...`); }
    else { logger.error(`Could not ${force ? 'remove' : 'drain'} "${id}": ${(res && res.error) || 'unknown error'}`); hadError = true; }
  }
  if (!force && stopped.length > 0) {
    const drained = await waitForWorkersDrained(stopped, logger, { label: `"${profile}" in workforce "${manifestName}"` });
    if (!drained) { logger.error('Supervisor became unreachable while draining — could not confirm the workers stopped; check `nano supervisor status`.'); hadError = true; }
  }
  if (hadError) process.exit(1);
}

/**
 * #216: live worker ids owned by `manifestName` whose profile matches `profile`
 * (or every owned worker for `all`). Same ownership rules as `workforce stop`:
 * longest-prefix manifest match + live-profile name-collision guard.
 */
export function selectWorkforceLiveWorkers(live, manifestName, manifestNames, profile) {
  return (live || [])
    .filter((w) => w && typeof w.id === 'string' && isWorkforceOwnedWorker(w.id, manifestName, manifestNames))
    .filter((w) => {
      const embedded = workforceProfileFromWorkerName(manifestName, w.id);
      if (embedded != null && w.profile != null && w.profile !== embedded) return false;
      if (profile === 'all') return true;
      return (w.profile ?? embedded) === profile;
    })
    .map((w) => w.id);
}

export async function workforceListCmd(req, flags, manifestName) {
  const logger = getLogger();
  const json = flags?.json === false ? false : (coerceBool(flags?.json, false) || hostOutputIsJson());
  const explicitManifest = lastManifestValue(flags) !== '';
  const manifest = readWorkforceManifestStrict(manifestName);
  const others = explicitManifest ? null : listWorkforceManifestNames();
  if (json) {
    const payload = { manifest: manifest || null };
    if (others) payload.manifests = others;
    logger.output(JSON.stringify(payload, null, 2));
    return;
  }
  if (!manifest) {
    logger.info(`Workforce "${manifestName}" does not exist. Create it with: c8ctl nano workforce add <profile> --instances N [--auto|--roles a,b]`);
  } else {
    logger.output(formatWorkforceManifest(manifest));
  }
  if (others && others.length > 0) {
    logger.info('');
    logger.info(`Manifests on this machine: ${others.join(', ')}`);
  }
}

export async function workforceStartCmd(req, flags, manifestName, ctx) {
  const logger = getLogger();
  const manifest = readWorkforceManifestStrict(manifestName);
  if (!manifest || !Array.isArray(manifest.workers) || manifest.workers.length === 0) {
    logger.info(`Workforce "${manifestName}" is empty — nothing to start. Add workers with: c8ctl nano workforce add <profile> --instances N [--auto|--roles a,b]`);
    return; // friendly, exit 0
  }
  // Resolve each entry's profile → rank and its work args. A profile deleted
  // since it was added yields a clear error, is skipped, and forces a non-zero
  // exit at the end — a partial start never leaves a half-reconciled fleet
  // silently.
  const hires = readHiresStrict();
  const desired = [];
  const skippedProfiles = [];
  let hadError = false;
  for (const entry of manifest.workers) {
    const stored = hires[entry.profile];
    if (!stored) {
      logger.error(`Skipping "${entry.profile}": no such hired profile (create it with c8ctl nano hire --name ${entry.profile} ...).`);
      skippedProfiles.push(entry.profile);
      hadError = true;
      continue;
    }
    const norm = normalizeStoredProfile(entry.profile, stored);
    if (norm.error) {
      logger.error(`Skipping "${entry.profile}": ${norm.error}.`);
      skippedProfiles.push(entry.profile);
      hadError = true;
      continue;
    }
    const args = manifestEntryToWorkArgs(entry, norm.profile.rank);
    for (let i = 1; i <= entry.instances; i++) {
      desired.push({ name: workforceWorkerName(manifestName, entry.profile, i), profile: entry.profile, args });
    }
  }

  // If every manifest entry was skipped (missing/invalid profiles), `desired` is
  // empty and there is nothing to reconcile. Starting the supervisor daemon here
  // would spin up (and leave behind) an empty daemon purely as a side effect of
  // an all-error run. Report the failure, render current status without starting
  // anything, and exit non-zero.
  if (desired.length === 0) {
    logger.error(`Workforce "${manifestName}": every entry was skipped (${skippedProfiles.join(', ')}) — nothing to start. Not starting a supervisor daemon.`);
    await workforceStatusCmd(req, { ...flags, json: false }, manifestName);
    process.exit(1);
  }

  const state = await startSupervisorWithServicePolicy(logger);
  logger.info(`Supervisor daemon running (pid ${state.pid}).`);
  const { reachable, workers: live } = await fetchSupervisorWorkers();
  // A running daemon with an unreachable status socket reports `live: []`, which
  // would make reconcile think the fleet is empty — duplicating workers it can't
  // see or "stopping" surplus it can't enumerate. Refuse to reconcile blindly
  // and exit non-zero (mirrors `workforce stop`).
  if (!reachable) {
    logger.error('Supervisor daemon is running but its status socket is unreachable — cannot enumerate live workers to reconcile against. Refusing to reconcile blindly; try again once the socket responds.');
    process.exit(1);
  }
  const { toStart, toRestart, toStop, unchanged, collisions, protected: protectedWorkers } = reconcileWorkforce({ desired, live, manifest: manifestName, skippedProfiles, manifestNames: listWorkforceManifestNames() });

  for (const c of collisions) {
    logger.warn(`Skipping "${c.name}": a worker with that name already runs profile "${c.haveProfile}" (manifest wants "${c.wantProfile}") — not clobbering a hand-added worker.`);
    hadError = true;
  }
  for (const id of protectedWorkers) {
    logger.warn(`  = kept "${id}" running (its profile could not be resolved this run — not tearing it down over a config error).`);
  }
  for (const id of toStop) {
    const res = await supervisorRequest({ op: 'remove', target: id });
    if (res && res.ok) logger.info(`  - stopped "${id}" (no longer desired)`);
    else { logger.error(`  ! could not stop "${id}": ${(res && res.error) || 'unknown error'}`); hadError = true; }
  }
  for (const d of toStart) {
    const res = await supervisorRequest({ op: 'add', profile: d.profile, name: d.name, args: withConnectionProfileArg(d.args, ctx) });
    if (res && res.ok) logger.info(`  + started "${d.name}" (profile ${d.profile})`);
    else { logger.error(`  ! could not start "${d.name}": ${(res && res.error) || 'unknown error'}`); hadError = true; }
  }
  for (const d of toRestart) {
    const res = await supervisorRequest({ op: 'restart', target: d.name });
    if (res && res.ok) logger.info(`  ↻ restarted "${d.name}" (was not running)`);
    else { logger.error(`  ! could not restart "${d.name}": ${(res && res.error) || 'unknown error'}`); hadError = true; }
  }
  logger.info(`Workforce "${manifestName}" reconciled: ${toStart.length} started, ${toRestart.length} restarted, ${toStop.length} stopped, ${unchanged.length} unchanged${protectedWorkers.length ? `, ${protectedWorkers.length} kept (profile unresolved)` : ''}.`);

  // `--json` is documented for `workforce list/status` only; forcing it off here
  // keeps `workforce start --json` from appending a stray JSON blob to start's
  // human-readable log (which would be neither pure text nor machine-readable).
  await workforceStatusCmd(req, { ...flags, json: false }, manifestName);
  if (hadError) process.exit(1);
}

export async function workforceStatusCmd(req, flags, manifestName) {
  const logger = getLogger();
  const json = flags?.json === false ? false : (coerceBool(flags?.json, false) || hostOutputIsJson());
  const manifest = readWorkforceManifestStrict(manifestName);
  const { running, reachable, workers: live } = await fetchSupervisorWorkers();
  // When the daemon is up but its status socket can't be reached, `live` is
  // empty and the report would falsely show every worker as absent — misleading
  // a human and any automation consuming `--json`. Fail non-zero instead of
  // rendering a phantom "everything down" status (mirrors `workforce stop`).
  if (running && !reachable) {
    logger.error('Supervisor is running but its status socket is unreachable — cannot report worker status. Try again once the socket responds.');
    process.exit(1);
  }
  const report = buildWorkforceStatus(manifest, manifestName, live, running, listWorkforceManifestNames());
  if (json) { logger.output(JSON.stringify(report, null, 2)); return; }
  logger.output(formatWorkforceStatus(report));
}

export async function workforceStopCmd(req, flags, manifestName) {
  const logger = getLogger();
  const running = await liveSupervisor();
  if (!running) { logger.warn('Supervisor is not running — nothing to stop.'); return; }
  const manifestNames = listWorkforceManifestNames();
  const { running: stillRunning, reachable, workers: live } = await fetchSupervisorWorkers();
  // The daemon can exit between the liveSupervisor() check above and this call;
  // fetchSupervisorWorkers() then reports running:false (not merely
  // unreachable). Treat that as "nothing to stop" rather than erroring out with
  // a misleading "socket unreachable" message.
  if (!stillRunning) { logger.warn('Supervisor is not running — nothing to stop.'); return; }
  if (!reachable) {
    logger.error('Supervisor is running but its status socket is unreachable — cannot enumerate workers. Leaving the daemon and its workers untouched.');
    process.exit(1);
  }
  const owned = live
    // Ownership is decided by longest-prefix match against the manifests that
    // exist on this machine, so manifest `a` never claims manifest `a-b`'s
    // `wf-a-b-...` workers even though its `wf-a-` prefix technically matches.
    .filter((w) => w && typeof w.id === 'string' && isWorkforceOwnedWorker(w.id, manifestName, manifestNames))
    // A worker id that carries our prefix but whose LIVE profile disagrees with
    // the profile embedded in its deterministic name is a hand-added worker that
    // merely collides on the name (the same case `workforce start` skips): it is
    // NOT ours, so never remove it. Skip only on a positive disagreement — an
    // id we can't parse a profile from, or a live worker with no reported
    // profile, stays owned (unchanged from prior behaviour).
    .filter((w) => {
      const embedded = workforceProfileFromWorkerName(manifestName, w.id);
      if (embedded != null && w.profile != null && w.profile !== embedded) {
        logger.info(`Skipping "${w.id}" — it runs profile "${w.profile}", not the "${embedded}" this manifest owns (name collision); not removing.`);
        return false;
      }
      return true;
    })
    .map((w) => w.id);
  let hadError = false;
  const force = coerceBool(flags?.force, false);
  if (owned.length === 0) {
    logger.info(`No workers from workforce "${manifestName}" are running.`);
  } else if (force) {
    for (const id of owned) {
      const res = await supervisorRequest({ op: 'remove', target: id, force: true });
      if (res && res.ok) logger.info(`Removed worker "${id}" (aborted in-flight work).`);
      else { logger.error(`Could not remove "${id}": ${(res && res.error) || 'unknown error'}`); hadError = true; }
    }
  } else {
    // #202 graceful drain: ask the daemon to quiesce each owned worker (finish
    // in-flight jobs, then exit) and poll status until they've all drained away.
    for (const id of owned) {
      const res = await supervisorRequest({ op: 'remove', target: id, force: false });
      if (res && res.ok) logger.info(`Draining worker "${id}"...`);
      else { logger.error(`Could not drain "${id}": ${(res && res.error) || 'unknown error'}`); hadError = true; }
    }
    const drained = await waitForWorkersDrained(owned, logger, { label: `workforce "${manifestName}"` });
    if (!drained) { logger.error('Supervisor became unreachable while draining — could not confirm the workers stopped; check `nano supervisor status`.'); hadError = true; }
  }
  // If no supervised workers remain, stop the daemon too — but only when the
  // status socket actually answered. A `{ workers: [] }` from an *unreachable*
  // socket is ambiguous, and treating it as "empty" would wrongly kill the
  // daemon (and any foreign workers it still supervises).
  const { running: daemonStillRunning, reachable: stillReachable, workers: remaining } = await fetchSupervisorWorkers();
  if (!daemonStillRunning) {
    // The daemon exited/crashed between the removals and this re-check (its pid
    // is no longer live), so there is nothing left to stop and reporting an
    // unreachable *socket* would misdescribe a dead daemon as merely unanswered.
    logger.warn('Supervisor daemon is no longer running.');
  } else if (!stillReachable) {
    logger.warn('Supervisor status socket became unreachable; leaving the daemon running.');
  } else if (remaining.length === 0) {
    logger.info('No supervised workers remain — stopping the supervisor daemon.');
    await supervisorStopCmd(force);
  } else {
    logger.info(`${remaining.length} other supervised worker(s) remain; leaving the daemon running.`);
  }
  // A worker that could not be removed means the workforce is NOT fully stopped:
  // exit non-zero so automation doesn't mistake a partial stop for success
  // (consistent with `supervisor remove`, which also exits non-zero on failure).
  if (hadError) process.exit(1);
}

/**
 * Hot-adopt new plugin code into a workforce's running workers with zero
 * downtime: roll through the manifest-owned workers, gracefully draining and
 * respawning each so the new child re-reads the updated plugin from disk.
 * Mirrors `workforce stop`'s ownership resolution (longest-prefix match + a
 * live-profile collision guard) so it only ever reloads workers this manifest
 * owns.
 */
export async function workforceReloadCmd(req, flags, manifestName) {
  const logger = getLogger();
  const running = await liveSupervisor();
  if (!running) { logger.error('Supervisor is not running.'); process.exit(1); }
  const manifestNames = listWorkforceManifestNames();
  const { running: stillRunning, reachable, workers: live } = await fetchSupervisorWorkers();
  if (!stillRunning) { logger.warn('Supervisor is not running — nothing to reload.'); return; }
  if (!reachable) {
    logger.error('Supervisor is running but its status socket is unreachable — cannot enumerate workers.');
    process.exit(1);
  }
  const owned = live
    .filter((w) => w && typeof w.id === 'string' && isWorkforceOwnedWorker(w.id, manifestName, manifestNames))
    .filter((w) => {
      const embedded = workforceProfileFromWorkerName(manifestName, w.id);
      if (embedded != null && w.profile != null && w.profile !== embedded) return false;
      return true;
    })
    .map((w) => w.id);
  if (owned.length === 0) { logger.info(`No workers from workforce "${manifestName}" are running.`); return; }
  const socketPath = running.socket || getSupervisorSocketPath();
  const outcome = await streamSupervisorReload(socketPath, { op: 'reload', targets: owned, ...(flags?.surge != null && flags.surge !== '' ? { surge: String(flags.surge) } : {}) }, logger, { label: `workforce "${manifestName}"` });
  if (outcome === 'unreachable') { logger.error('Could not reach the supervisor control socket to reload it.'); process.exit(1); }
  if (outcome === 'closed') { logger.error('The supervisor closed the connection before the reload finished (daemon crash or concurrent stop?) — the roll may be incomplete. Rerun `nano supervisor status` to check the fleet.'); process.exit(1); }
  if (outcome === 'error') process.exit(1);
}

export async function workforceCommand(req, flags, ctx) {
  const logger = getLogger();
  const action = (req.positional[0] || '').toLowerCase();
  // A bare `--manifest` (no value) is parsed as boolean `true`; reject it so we
  // fail fast instead of silently operating on the default manifest.
  if (flags?.manifest === true) {
    logger.error('--manifest requires a manifest name.');
    process.exit(1);
  }
  const manifestName = workforceManifestName(flags);
  if (!isValidManifestName(manifestName)) {
    logger.error(`Invalid --manifest "${manifestName}". Use letters, digits, dot, dash or underscore.`);
    process.exit(1);
  }
  switch (action) {
    case 'add':
      await workforceAddCmd(req, flags, manifestName);
      return;
    case 'remove':
    case 'rm':
      await workforceRemoveCmd(req, flags, manifestName);
      return;
    case 'list':
    case 'ls':
      await workforceListCmd(req, flags, manifestName);
      return;
    case 'start':
    case 'up':
      await workforceStartCmd(req, flags, manifestName, ctx);
      return;
    case 'status':
      await workforceStatusCmd(req, flags, manifestName);
      return;
    case 'stop':
    case 'down':
      await workforceStopCmd(req, flags, manifestName);
      return;
    case 'reload':
      await workforceReloadCmd(req, flags, manifestName);
      return;
    default:
      logger.error(`Unknown workforce action "${action}". Use: add|remove|list|start|status|stop|reload`);
      process.exit(1);
  }
}
