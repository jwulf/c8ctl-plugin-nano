/**
 * c8ctl-plugin-nano
 *
 * Start, inspect, and stop a local Nano BPM (nanobpmn) cluster.
 *
 * A nanobpmn deployment is one or more node *processes*. Each node is a single
 * binary configured entirely through environment variables:
 *
 *   PORT               this node's HTTP listen port
 *   NANOBPMN_NODE_ID   this node's id (index into NANOBPMN_NODES)
 *   NANOBPMN_NODES     comma-separated peer base URLs, index = node id
 *   NANOBPMN_PARTITIONS total partitions across the cluster
 *   NANOBPMN_RF        replication factor (1 = single-homed, no Raft)
 *   NANOBPMN_RAFT      set when RF > 1 to enable per-partition Raft
 *   NANOBPMN_DATA_DIR  this node's engine data directory
 *   NANOBPMN_CONSOLE   runtime console profile (off | observe | studio)
 *   NANOBPMN_NODE_BIN  Node path for the server's worker fallback runtime
 *
 * This plugin spawns N detached node processes wired to talk to each other on
 * localhost, tracks them in a state file, and stops them on request.
 *
 * Usage:
 *   c8ctl nano start [<nodes>] [--port <basePort>] [--partitions <n>] [--rf <n>]
 *                    [--in-memory] [--history-max <n>] [--console <profile>]
 *   c8ctl nano status
 *   c8ctl nano stop [--purge]
 *   c8ctl nano logs [<nodeId>] [--follow]
 *   c8ctl nano restart [<nodes>] [--purge] ...
 */

import { rm as rmAsync } from 'node:fs/promises';
import { spawn, spawnSync, execFileSync, execSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  openSync,
  copyFileSync,
  statSync,
  readFileSync,
  writeFileSync,
  appendFileSync,
  rmSync,
  readdirSync,
  chmodSync,
  renameSync,
  linkSync,
  realpathSync,
  statfsSync,
  lstatSync,
  utimesSync,
  mkdtempSync,
  closeSync,
  readlinkSync,
  symlinkSync,
  watchFile,
  unwatchFile,
} from 'node:fs';
import { createConnection, createServer } from 'node:net';
import * as nodeNet from 'node:net';
import { lookup as dnsLookup } from 'node:dns/promises';
import * as nodeDns from 'node:dns';
import { randomUUID, createHash, randomBytes, X509Certificate } from 'node:crypto';
import { homedir, platform as osPlatform, devNull, tmpdir, hostname } from 'node:os';
import { join, isAbsolute, resolve as resolvePath, dirname, basename, sep, delimiter } from 'node:path';
import { createRequire } from 'node:module';
import { AsyncLocalStorage } from 'node:async_hooks';
import { fileURLToPath } from 'node:url';
import { createInterface } from 'node:readline/promises';
import { StringDecoder } from 'node:string_decoder';
import { createInterface as createReadline, cursorTo as rlCursorTo, moveCursor as rlMoveCursor, clearScreenDown as rlClearScreenDown } from 'node:readline';
import { platformForHost } from './lib/platforms.mjs';
import { buildDecideRequest, decideArgs, interpretDecideRun } from './decide.mjs';
import { redactAgenticUrl, buildAgenticUrl } from './work-channel.mjs';
import { createHostRelaySession, roleTerminalMode } from './work-relay.mjs';
import { resolveBufferCapacity } from './work-buffer.mjs';
import { createLogRing, resolveLogMaxBytes } from './supervisor-log-ring.mjs';
import { installDaemonStdioDetach, WORKER_LOG_FILE_ENV } from './worker-stdio.mjs';
import { createDiskXmlCache, withDiskXmlCache, xmlCacheDirFor, mapSettledBounded, DEFAULT_XML_FETCH_CONCURRENCY } from './xml-cache.mjs';
import { buildRecoveredPrContent, agentSucceeded, parsePrCreateAttempt, attemptTargetsJob, githubRepoOfUrl } from './recovered-pr.mjs';
// Canonical ACP → transcript wire bridge (nanobpm/nano-ide#534), consumed through
// the single agentic import surface. `acpUpdateToTranscriptChunk(update)` maps one
// raw ACP `session/update` to the exact transcript-chunk bytes the cockpit decodes,
// replacing the plugin's former hand-rolled `nwfTranscriptEvent` envelope grammar.
import { sessionAcp as agenticSessionAcp } from './agentic.mjs';
// Producer-side message-boundary preservation (jwulf/c8ctl-plugin-nano#206). Wraps
// the canonical bridge to carry the ACP `messageId` / role / delta semantics into
// the shared additive `MessageEvent` contract (nanobpm/nano-ide#566), so a consumer
// folding these chunks through `deriveDisplay` reconstructs transport-fragmented
// deltas into coherent blocks and keeps distinct same-speaker messages apart —
// falling back to byte-identical bridge output when the provider omits identity.
import { acpUpdateToDisplayChunk } from './acp-transcript-producer.mjs';
// Engine-native AgentInstance / AgentHistory durable-transcript producer (issue
// #194): mints an AgentInstance for an `external` agent job and appends each ACP
// turn to the engine's append-only AgentHistory via the host SDK client.
import { createAgentInstanceProducer, isExternalAgentJob } from './agent-instance.mjs';
// Engine-transcript resume (issue #239): on a re-activation, fetch the prior
// AgentInstance transcript for this elementInstanceKey and seed the harness with it
// so the new agent CONTINUES rather than cold-reruns — at-least-once delivery becomes
// a continuation, not a duplicate. Best-effort; degrades to the legacy cold rerun.
import { resolveEffectiveEnvelope } from './agent-resume.mjs';
import { buildGhScope, startGhBroker, installGhShim, withGhBrokerNote, ghBrokerEnabled, brokerTokenStripNames, scrubCredentialEnv, credentialSentinel, credentialIsolationStatus, collectCredentialValues, fleetCredentialIsolation, brokerGhEnv, brokerSetupBlocked, installGitShim, gitPushBrokerEnabled, brokerPushEnv, brokerPushUrlConfig, agentUrlRewritesFor, agentClientCertConfig, CLIENT_CERT_CONFIG_RE, sshPushGateScript, brokerCredentialScope, brokerCredentialConfig, brokerCredentialHelperScript } from './gh-broker.mjs';
import { hostC8ctlDataDir, jobC8ctlDataDirFor, prepareJobC8ctlDataDir, prepareJobC8ctlDataDirAsync, fingerprintC8ctlState, checkC8ctlTamper, c8ctlTamperMessage } from './c8ctl-isolation.mjs';
import { createSecretPreflight, secretPreflightEnabled, requiredPreflightSecrets } from './secret-preflight.mjs';
import { resolveBuildEnvConfig, jobBuildDirFor, buildJobEnv, sccacheLifecycleEnv, sccacheBinary, sccacheCleanupSupported, checkSharedDirs, stopJobSccache, sccacheStopTimeoutMs, killSccacheServersFor, waitSccacheServersExit, sweepSharedCaches, liveJobsSince, recordLiveHarnessPid, effectiveCacheDirs, recordEffectiveCaches, readRecordedCaches, sweepTargets } from './build-env.mjs';
import { checkpointConfig, checkpointEligibility, checkpointRef, recoveredCheckpointRef, predecessorCheckpointRef, resumeRefIsExplicit, pushNamedRef, observeRemoteRefSha, makeOrphanProbe, normalizeSecretValues, credentialsFromUrl, isAuthenticatedRemote, shouldSweep, sweepStaleCheckpoints, sweepStaleAgentWorkBranches, createGitRunner, fetchCheckpoint, restoreCheckpoint, createWorkspaceCheckpoint, createCheckpointer, deleteCheckpointRef, withCheckpointNote, sanitizeBranchSegment } from './agent-checkpoint.mjs';

// Shared leaves moved out of this file (see AGENTS.md, "Module layout"). The entry keeps
// re-exporting everything it exported before, so existing importers keep working.
import { binaryVersion, formatHostSdkInfo, pluginDir, probeHostSdkInfo, readBundledBinaryInfo, requireFromHere } from './lib/runtime.mjs';
export { buildHostSdkResolvers, formatHostSdkInfo, probeHostSdkInfo } from './lib/runtime.mjs';
import { AUTO_ENGINE_READ_TIMEOUT_MS, DEFAULT_BASE_PORT, DEFAULT_NANO_URL, FORCE_STOP_DAEMON_GRACE_MS, FORCE_STOP_RECOVERY_MS, LOCAL_AGENTIC_TOKEN, PRE_ABORT_CHECKPOINT_MS, PRE_ABORT_HOOK_MS, PROCESSOS_BINARY_META_FILE, PROCESSOS_DEFAULT_PORT, PROCESSOS_STATE_FILE, PROCESSOS_UPDATE_CACHE_FILE, PROCESSOS_VERSION_META, READINESS_POLL_MS, READINESS_TIMEOUT_MS, STOP_GRACE_MS, SUPERVISOR_ADOPT_POLL_MS, SUPERVISOR_DRAIN_SIGNAL, SUPERVISOR_FLEET_FILE, SUPERVISOR_RELOAD_READY_POLL_MS, SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS, SUPERVISOR_SOCKET_CHECK_MS, SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS, SUPERVISOR_UPGRADE_QUIESCE_TIMEOUT_MS, UPDATE_CACHE_FILE, UPDATE_CHECK_TTL_MS, UPDATE_NOTIFY_TTL_MS, WORKER_FORCE_STOP_BACKSTOP_MS, advanceRetargetSignal, agentRunsRoot, agentRunsWhitespaceWarning, defaultStateHome, enableWorkerLogTimestamps, expandHome, getDataDir, getLogDir, getLogger, getStateHome, hostOutputIsJson, reloadReadyTimeoutMsFor, resolveDarwinStateLayout, syncWorkerLogTimestamps, withLogTimestamps, workerLogTimestamps, writeRetargetSidecar } from './lib/paths.mjs';
export { advanceRetargetSignal, writeRetargetSidecar } from './lib/paths.mjs';
import { SUPERVISOR_RELOAD_SURGE_ENV, SUPERVISOR_UPGRADE_MARKER_WAIT_MS, activityMarkerReadyFor, awaitSnapshotCompat, classifySnapshotCompat, drainSignalReadyFor, getSupervisorActivityDir, getSupervisorFleetFile, getSupervisorLogDir, getSupervisorSocketPath, getSupervisorStateFile, incompatibleSnapshotWorkers, parseReloadSurge, readWorkerActivity, reloadCredentialsReady, runSurgeRoll, snapshotRecActivityFile, stoppingWorkerEscalation, supervisorStoppingIdleMs, supervisorUpgradeCliWaitBudgetMs, supervisorWorkerActivityFile, unknownSnapshotWorkers, workerPredatesSignalReady } from './lib/supervisor-state.mjs';
export { DEFAULT_SUPERVISOR_STOPPING_IDLE_MS, SUPERVISOR_RELOAD_SURGE_ENV, SUPERVISOR_STOPPING_IDLE_ENV, parseReloadSurge, runSurgeRoll, stoppingWorkerEscalation, supervisorStoppingIdleMs, supervisorUpgradeCliWaitBudgetMs } from './lib/supervisor-state.mjs';
import { ensureWorkspace, findBinary, getConfigFile, getRepoRoot, getWorkspaceDir, launcherEnvMarkers, pluginPackage, readConfig, readConfigStrict, resolveBinary, writeConfig } from './lib/config.mjs';
import { VALID_SUBCOMMANDS, derivePollTimeoutMs, parseRequest } from './lib/args.mjs';
import { CLUSTER_PORT_OFFSET, CLUSTER_TLS_CERT_ENV, CLUSTER_TLS_DEFAULT_SANS, CLUSTER_TLS_ENV, INTERNAL_ADDR_ENV, SUPERVISOR_HANDOFF_RETIRE_WAIT_MS, applyEnvPatch, awaitPidExit, buildNodeEnv, classifyTopology, clearState, clusterListenHost, clusterTlsConfigConflict, clusterTlsNodeName, clusterTlsPaths, consoleLinkLabel, effectiveClusterTlsPaths, fetchTopology, formatCertExpiry, getClusterSecretFile, identifyEndpoint, isPidAlive, isPortBindable, liveNodeCount, planClusterPorts, probeHealthy, probePath, readCertExpiry, readConfigClusterTlsMode, readState, resolveClusterSecret, resolveClusterTls, tlsCommand, waitForHealthy, webConsoleUrl, writeState } from './lib/process.mjs';
export { CLUSTER_PORT_OFFSET, CLUSTER_SECRET_ENV, CLUSTER_TLS_CA_ENV, CLUSTER_TLS_CERT_ENV, CLUSTER_TLS_DEFAULT_SANS, CLUSTER_TLS_ENV, CLUSTER_TLS_KEY_ENV, CLUSTER_TLS_MODES, INTERNAL_ADDR_ENV, LISTEN_ENV, applyEnvPatch, awaitPidExit, buildClusterTlsArgs, buildNodeEnv, clusterListenHost, clusterTlsConfigConflict, clusterTlsNodeName, clusterTlsPaths, effectiveClusterTlsPaths, formatCertExpiry, getClusterSecretFile, getClusterTlsDir, isPortBindable, lockDownTlsDir, parseClusterTlsMode, planClusterPorts, readCertExpiry, readConfigClusterTlsMode, resolveClusterSecret, resolveClusterTls, tlsCommand } from './lib/process.mjs';
import { buildNpmInvocation, compareSemver, filterReleasesSince, githubRepoSlug, renderReleaseBody, updatePlugin } from './commands/update.mjs';
import { maybeNotifyUpdate } from './commands/update-notice.mjs';
import { PROCESSOS_VALID_SUBCOMMANDS, READ_MODEL_BACKUP_RING, backupReadModelsBeforeUpgrade, downloadProcessosBinary, logsProcessos, maybeNotifyProcessosUpdate, parseProcessosRequest, parseSha256Sums, printProcessosClosedBeta, printProcessosUsage, processosEnabled, processosReleaseBase, pruneReadModelBackups, sanitizeVersionTag, setProcessosConfig, showProcessosConfig, startProcessos, statusProcessos, stopProcessos, verifyProcessosAttestation, verifyProcessosChecksum } from './commands/processos.mjs';
import { formatDuration } from './lib/format.mjs';
import { CONTAINER_SANDBOXES, ENV_NAME_RE, PERMISSION_MODES, PROTOCOLS, RANKS, SANDBOXES, TERMINAL_MODES, coerceBool, hasValuelessArg, isPlainObject, isValidProfileName, normalizeArgList, normalizeCapabilities, normalizeEnvMap, normalizeStoredProfile, readHires, readHiresStrict } from './lib/hires.mjs';
import { compareStartTokens, installParentDeathWatchdog, pidStartToken } from './lib/process-identity.mjs';
export { compareStartTokens } from './lib/process-identity.mjs';
import { defaultSecretsFilePath, parseSecretsFileContent, readSecretsFile, updateSecretsFile, writeSecretsFile } from './lib/secrets-file.mjs';
import { SETTLEMENT_PENDING_GHOST_TTL_MS, SUPERVISOR_CONNECT_TIMEOUT_MS, SUPERVISOR_PROBE_RESPONSE_TIMEOUT_MS, SUPERVISOR_SERVICE_LABEL_PREFIX, decodeFrames, encodeFrame, fetchSupervisorWorkers, liveSupervisor, readSupervisorState, runningSupervisor, stateFromStatus, supervisorBlockedLines, supervisorBlockedStatusLines, supervisorConnect, supervisorRequest, writeSupervisorState } from './lib/supervisor-client.mjs';
import { PROVIDER_TIMEOUT_ENV, deriveProviderTimeoutSecs, providerTimeoutEnv, providerTimeoutWarning } from './lib/provider-timeout.mjs';
export { PROVIDER_TIMEOUT_ENV, deriveProviderTimeoutSecs, providerTimeoutEnv, providerTimeoutWarning };
import { collectAgentResultFile, createSandboxLineScanner, isResultPathConfined, parseHarnessSandboxMode, prepareAgentResultFile, resultRootFor } from './work/agent-result-path.mjs';
import { NANO_EXIT_CONFIG, autoWorkerName, exitConfigError, isValidWorkerName, randomNameSuffix, resolveConnectionProfile, sanitizeNameToken } from './lib/worker-names.mjs';
import { startCluster, stopCluster } from './commands/cluster.mjs';
import { statusCluster } from './commands/status.mjs';
export { clusterTlsStatusLines } from './commands/status.mjs';
import { logsCluster } from './commands/logs.mjs';
import { controlNode } from './commands/pause.mjs';
import { cleanCluster } from './commands/clean.mjs';
import { SETTING_ALIASES, setConfig, showConfig, unsetConfig } from './commands/config.mjs';
import { SUPERVISOR_SERVICE_ENV_KEYS, SUPERVISOR_SERVICE_PREFLIGHT_KEYS, SUPERVISOR_SERVICE_VERB, buildLaunchAgentPlist, buildSystemdUserUnit, ensureLaunchAgentStarted, ghPathNotice, isSshSession, launchAgentPlistPath, launchdDomainTarget, launchdServiceTarget, runLaunchctl, runSystemctlUser, serviceDirOverride, shouldWarnSshTeardown, sshAutoInstallPolicy, stateHomeOverridden, supervisorSecretCmd, supervisorServiceInstalled, supervisorServiceLabel, systemdUnitName, systemdUserAvailable, systemdUserUnitPath, warnSshTeardown, withGhOnPath, xmlEscape } from './supervisor/js/service.mjs';
import { SUPERVISOR_ANCHOR_PID_ENV, SUPERVISOR_ANCHOR_SPAWN_TIMEOUT_MS, SUPERVISOR_HANDOVER_EXIT_CODE, chooseUpgradeHandover, getSupervisorServiceAnchorFile, handoverExitCode, installedServiceUsesAnchor, readSupervisorServiceAnchor, upgradeRefusalMessage } from './supervisor/js/service-anchor.mjs';
import { MAX_ADD_INSTANCES, WORK_FORWARD_FLAGS, clampToWidth, createSupervisorLiveView, extractInstancesFlag, extractNameFlag, formatSupervisorDrainLines, formatSupervisorLogsLines, formatSupervisorStatus, parseInstancesCount, printSupervisorStatus, reageSupervisorStatus, reconstructWorkArgs, redactWorkArgs, summarizeSupervisorWorker, supervisorAgenticCell, supervisorBackoffMs, supervisorEngineCell, supervisorGhAuthCell, supervisorJobCell, supervisorStatusSignature, supervisorWorkerId, withConnectionProfileArg } from './supervisor/js/status.mjs';
import { clearFleetAfterDaemonExit, clearFleetState, clearSupervisorState, normalizeFleetRecords, readFleetState, seedFleetFromLegacyDaemon, statusFromState, supervisorDaemonDescriptor, supervisorDaemonLogFile, waitForChildExit, writeFleetState } from './supervisor/js/state.mjs';
export { LEAKED_RETRY_BASE_MS, LEAKED_RETRY_MAX_MS, abortHandoverWithStop, acquirePendingStopLock, acquirePendingStopLockDiagnosed, acquireTakeoverClaim, applyHandoffStopRecord, breakStalePendingStopLock, cancelLeakedRetryTimer, clearLegacyPendingStopFenced, clearSupervisorPendingStop, deliverHandoffFallbackOnce, describePendingStopLockFailure, guardHandoffStop, handoffStopPersistedCovers, isLockHolderAlive, isTornPendingStopLockToken, leakedPendingStopTokens, leakedRetryDelayMs, legacyPendingStopMirrorContentions, legacyPendingStopMirrorErrors, legacyPendingStopMirrorRecoveries, lockDirMissing, mirrorLegacyPendingStop, noteHandoffStopPersisted, pendingStopLockOwnerPid, pendingStopLockOwnerStart, pendingStopLockToken, readSupervisorPendingStop, reclaimDeadLockGuard, reclaimDeadSocketPath, recordSupervisorPendingStop, releasePendingStopLock, retryLeakedPendingStopLocks, sameSocketPathIdentity, setLeakedLockTokenReader, setLegacyPendingStopMirrorContendedHook, setLegacyPendingStopMirrorErrorHook, setLegacyPendingStopMirrorRecoveredHook, setPendingStopLockClock, socketPathIdentity, withPendingStopLock } from './supervisor/js/state.mjs';
import { forwardStopToSuccessor, runSupervisorDaemon, startSupervisorDaemon } from './supervisor/js/daemon.mjs';
export { resolveRemoveTargets } from './supervisor/js/daemon.mjs';
import { SUPERVISOR_CONSOLE_HELP, attachSupervisorConsole, buildRemoveRequest, countSupervisorInFlight, runSupervisorUpgrade, startSupervisorWithServicePolicy, streamSupervisorReload, supervisorAddCmd, supervisorReloadCmd, supervisorReloadCredentialsCmd, supervisorStartCmd, supervisorStopCmd, supervisorUpgradeCmd, waitForWorkersDrained } from './supervisor/js/client.mjs';
export { buildRemoveRequest, consoleCommandNeedsDaemon, parseConsoleRemoveArgs, parseSupervisorConsoleCommand, waitForWorkersDrained } from './supervisor/js/client.mjs';
import { runSupervisorServiceAnchor, supervisorServiceEnv, uninstallSupervisorServiceDarwin, uninstallSupervisorServiceLinux } from './supervisor/js/lifecycle.mjs';
import { supervisorCommand } from './supervisor/js/command.mjs';
import { DEFAULT_WORKFORCE_MANIFEST, WORKFORCE_MANIFEST_VERSION, buildWorkforceStatus, describeEntryRoles, emptyWorkforceManifest, expandWorkforceDesired, formatWorkforceManifest, formatWorkforceStatus, getWorkforceDir, getWorkforceManifestFile, isValidManifestName, isWorkforceOwnedWorker, listWorkforceManifestNames, manifestEntryToWorkArgs, normalizeManifestEntry, parseRolesList, readWorkforceManifestStrict, reconcileWorkforce, removeManifestEntry, rolesToJobTypes, upsertManifestEntry, validateWorkforceManifest, workforceOwnerPrefix, workforceProfileFromWorkerName, workforceWorkerName, writeWorkforceManifest } from './commands/workforce-manifest.mjs';
import { lastManifestValue, workforceCommand, workforceManifestName, workforceReloadCmd } from './commands/workforce.mjs';
export { selectWorkforceLiveWorkers } from './commands/workforce.mjs';


// #110: resolve a role's agentic setting (protocol/permission) with a uniform
// env-override → profile → default precedence, tolerating invalid values at
// every layer. A one-off worker env var wins if it names an allowed value; else
// the persisted hire profile decides if it holds an allowed value; else the safe
// default. Reserved-but-allowed values (e.g. escalate/filter) carry through
// verbatim; unknown values are ignored and fall through to the next layer.
function resolveAgenticSetting(envValue, profileValue, allowed, dflt) {
  const env = String(envValue || '').trim().toLowerCase();
  if (allowed.includes(env)) return env;
  const profile = String(profileValue || '').trim().toLowerCase();
  if (allowed.includes(profile)) return profile;
  return dflt;
}

// Parse repeatable `--env NAME=VALUE` CLI input (string | string[]) into a map.
// The value may contain `=`; only the first `=` splits. Returns { env, errors }.
function parseEnvPairs(input) {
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
function shQuote(s) {
  return `'${String(s).replace(/'/g, `'\\''`)}'`;
}

// Build the shell command line for the agent harness: the base command followed
// by each structured argument, shell-quoted. With no args the command is used
// verbatim (preserving pre-existing hires that baked switches into the command).
function buildAgentCommandLine(command, args) {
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

function probeAgentCliVersion(command, { timeoutMs = 1500, run = spawnSync, env = undefined } = {}) {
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
const JOB_TYPE_TOKEN_RE = /^[A-Za-z0-9_][A-Za-z0-9_.:+-]*$/;

// Parse repeatable `--job-type <token>` CLI input (string | string[]) into a
// deduped, validated list of explicit job types a worker should also service,
// in addition to its rank×capability matrix. Returns { jobTypes, errors }.
function parseJobTypeFlags(input) {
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

/**
 * The in-process registry / agentic instance name for a worker (#340 review):
 * `<name>` normally, `<name>~<incarnation>` for an overlapping surge
 * incarnation so two live processes never share an agentic identity. The
 * incarnation is sanitised to `[A-Za-z0-9._-]` (≤32 chars); anything else
 * (absent, blank, all-invalid) yields the bare name.
 */
export function agenticInstanceName(workerName, incarnation) {
  const inc = typeof incarnation === 'string' ? incarnation.replace(/[^A-Za-z0-9._-]/g, '').slice(0, 32) : '';
  return inc ? `${workerName}~${inc}` : workerName;
}

/**
 * The job-type matrix a worker subscribes to, from a profile's rank
 * and sorted capabilities [c1, c2, ...]:
 *   - `rank`                 (rank alone)
 *   - `rank:c1`, `rank:c2`   (rank + a single capability, "spread")
 *   - `rank:c1+c2+...`       (rank + all capabilities combined; only when >1 cap)
 * Delimiters: `:` separates rank from capabilities, `+` joins combined caps.
 * Capabilities are sorted so the combined token is canonical/predictable.
 */
function jobTypeMatrix(rank, capabilities) {
  const caps = normalizeCapabilities(capabilities);
  const tokens = [rank];
  for (const c of caps) tokens.push(`${rank}:${c}`);
  if (caps.length > 1) tokens.push(`${rank}:${caps.join('+')}`);
  return [...new Set(tokens)];
}

/**
 * Diff a running set of job-type pollers against a desired set. Pure so the
 * profile-watch reconcile in `work` (which starts pollers for `added` types and
 * gracefully drains pollers for `removed` types) is unit-testable. Order in the
 * returned arrays is stable (desired order for `added`, current order for
 * `removed`) for deterministic logging.
 */
function diffJobTypes(current, desired) {
  const cur = new Set(current);
  const want = new Set(desired);
  const added = [...want].filter((t) => !cur.has(t));
  const removed = [...cur].filter((t) => !want.has(t));
  return { added, removed };
}

/** Persist a single hire profile into config.json under `hires`. */
function writeHire(profile) {
  const cfg = readConfig();
  if (!cfg.hires || typeof cfg.hires !== 'object' || Array.isArray(cfg.hires)) cfg.hires = {};
  cfg.hires[profile.name] = profile;
  writeConfig(cfg);
}

/**
 * Merge additional capabilities into an already-normalized profile, returning a
 * new profile object with the union of capabilities (canonical order) and a
 * refreshed `updatedAt`. Pure (no config I/O), so it is unit-testable. Existing
 * fields — including `createdAt` — are preserved. `incoming` may be a
 * comma-string or an array. Returns `{ profile, added }`, where `added` lists
 * the newly gained capabilities (empty when the assign is a no-op).
 */
function applyAssign(existing, incoming, now = new Date().toISOString()) {
  const before = new Set(normalizeCapabilities(existing && existing.capabilities));
  const union = normalizeCapabilities([...before, ...normalizeCapabilities(incoming)]);
  const added = union.filter((c) => !before.has(c));
  return {
    profile: { ...existing, capabilities: union, updatedAt: now },
    added,
  };
}

/**
 * Resolve the profile name and the raw comma-joined capability string for an
 * `assign` invocation from parsed positionals + flags. Pure (no I/O) so the
 * positional-slicing rules are unit-testable.
 *
 * When `--name` is supplied the name does NOT consume a positional, so every
 * positional is a capability. Otherwise the first positional is the name and
 * the rest are capabilities. `--capabilities a,b` is always appended.
 */
function resolveAssignInputs(req, flags) {
  const positional = Array.isArray(req?.positional) ? req.positional : [];
  const name = flags?.name ? String(flags.name).trim() : positional[0];
  const positionalCaps = flags?.name ? positional : positional.slice(1);
  const flagCaps = flags?.capabilities !== undefined ? String(flags.capabilities) : '';
  const incomingRaw = [...positionalCaps, flagCaps].filter(Boolean).join(',');
  return { name, incomingRaw };
}

/**
 * assign — grant new capabilities (roles) to an existing hire without
 * re-running `hire`. The profile name is positional[0] (or `--name`);
 * capabilities are the remaining positionals and/or `--capabilities a,b`.
 * Capabilities are unioned with the profile's existing set (additive; assign
 * never removes a role) and the updated rank×capability job-type matrix is
 * printed. Running workers hot-reload the new job types within ~1.5s — no
 * restart needed.
 */
async function assignCapabilities(req, flags) {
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

/**
 * field can also be supplied via a flag (--name/--rank/--command/--model/
 * --capabilities) for scripting. Prompts only for the fields still missing.
 * `--list` prints existing profiles instead.
 */
async function hireWorker(req, flags) {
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

/**
 * Concatenate captured Buffer chunks into a UTF-8 string, dropping a trailing
 * incomplete multibyte sequence (which the byte cap may have split) so decoding
 * never emits a replacement char or pushes the string over the byte cap.
 */
function joinCapped(chunks) {
  if (!chunks.length) return '';
  let buf = Buffer.concat(chunks);
  let i = buf.length - 1;
  let cont = 0;
  while (i >= 0 && (buf[i] & 0xc0) === 0x80 && cont < 3) { i -= 1; cont += 1; }
  if (i >= 0) {
    const lead = buf[i];
    let needed;
    if ((lead & 0x80) === 0x00) needed = 0;
    else if ((lead & 0xe0) === 0xc0) needed = 1;
    else if ((lead & 0xf0) === 0xe0) needed = 2;
    else if ((lead & 0xf8) === 0xf0) needed = 3;
    else needed = -1;
    if (needed > 0 && cont < needed) buf = buf.subarray(0, i);
  }
  return buf.toString('utf8');
}

/**
 * Kill a spawned child and its whole process tree. With `detached: true` on
 * POSIX the child leads its own process group, so a negative PID signals every
 * process in that group (shell wrapper + the actual harness command). Falls
 * back to a plain child.kill() on Windows or if the group signal fails.
 */
function killTree(child) {
  const pid = child.pid;
  if (process.platform !== 'win32' && typeof pid === 'number') {
    try { process.kill(-pid, 'SIGKILL'); return; } catch { /* fall through */ }
  }
  try { child.kill('SIGKILL'); } catch { /* already gone */ }
}

// ---- Progress-aware idle liveness (#130) ---------------------------------
// The idle-liveness kill used to treat terminal silence as "wedged": a harness
// that emitted no stdout/stderr for `idleTimeoutMs` was killed, which stops the
// broker lock extension and lets the job be reclaimed. But an agent running a
// long, QUIET subprocess (e.g. a cold `./mvnw -q … | tail` reactor build) can
// produce zero output for 10+ minutes while actively progressing — a silence
// that is NOT a hang. The fix: before the idle-kill fires, probe the spawned
// process subtree; if a descendant is doing work (aggregate CPU time across the
// tree is advancing) treat the agent as live and defer the kill instead of
// reclaiming a job that is genuinely making forward progress. Only a quiescent
// tree — no live descendant, or descendants burning no CPU across the window —
// ages out and is killed, so a truly wedged agent is still reclaimed.

/**
 * Parse a `ps`-style CPU time field (`[[dd-]hh:]mm:ss[.frac]`) into whole
 * seconds. Best-effort: an unrecognised token yields 0 so a single odd line
 * never poisons the aggregate.
 */
function parsePsTime(token) {
  if (typeof token !== 'string') return 0;
  let s = token.trim();
  let days = 0;
  const dash = s.indexOf('-');
  if (dash !== -1) { days = Number(s.slice(0, dash)) || 0; s = s.slice(dash + 1); }
  const parts = s.split(':').map((p) => Number.parseFloat(p));
  if (parts.length === 0 || parts.some((n) => !Number.isFinite(n))) return 0;
  let secs = 0;
  for (const p of parts) secs = secs * 60 + p;
  return Math.floor(days * 86_400 + secs);
}

/**
 * Sample the process subtree rooted at `rootPid` from Linux `/proc`.
 * Returns `{ descendants, cpu, pids }` — the count of live descendant processes
 * (excluding the root), the aggregate CPU time (utime+stime, in clock ticks)
 * summed across the WHOLE subtree including the root, and the sorted array of
 * live descendant PIDs — or `null` when the tree cannot be read (e.g. `/proc`
 * unavailable). The descendant count is the presence gate (a childless silent
 * agent still ages out on silence); the CPU aggregate and descendant PID-set
 * turnover are the progress signals (a present-but-hung `java` burning no CPU
 * with an unchanged PID set still ages out; a silent `cargo`/`rustc` tree
 * cycling short-lived children registers progress even when aggregate CPU lands
 * on the same value across samples, #308).
 */
function sampleSubtreeCpuProc(rootPid) {
  let entries;
  try { entries = readdirSync('/proc'); } catch { return null; }
  const children = new Map(); // ppid -> [pid]
  const cpu = new Map();      // pid  -> aggregate ticks (utime+stime)
  for (const name of entries) {
    if (name.charCodeAt(0) < 48 || name.charCodeAt(0) > 57) continue; // fast /^\d/ gate
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    let stat;
    try { stat = readFileSync(`/proc/${name}/stat`, 'utf8'); } catch { continue; }
    // `comm` (field #2) is parenthesised and may itself contain spaces or
    // parentheses, so split on the LAST ')' — everything after it is the
    // space-separated tail starting at field #3 (state).
    const rparen = stat.lastIndexOf(')');
    if (rparen < 0) continue;
    // Split the post-`comm` tail on RUNS of whitespace (not a single space): a
    // stray double space would otherwise yield empty tokens and shift the
    // ppid/utime/stime field indexes, mis-sampling the subtree.
    const tail = stat.slice(rparen + 1).trim().split(/\s+/);
    // tail[0]=state(#3), tail[1]=ppid(#4) … utime(#14)=tail[11], stime(#15)=tail[12].
    const ppid = Number(tail[1]);
    if (!Number.isFinite(ppid)) continue;
    const utime = Number(tail[11]);
    const stime = Number(tail[12]);
    if (!children.has(ppid)) children.set(ppid, []);
    children.get(ppid).push(pid);
    cpu.set(pid, (Number.isFinite(utime) ? utime : 0) + (Number.isFinite(stime) ? stime : 0));
  }
  if (!cpu.has(rootPid) && !children.has(rootPid)) return null; // root already gone
  let descendants = 0;
  let totalCpu = cpu.get(rootPid) || 0;
  const descendantPids = [];
  const seen = new Set([rootPid]);
  const stack = [...(children.get(rootPid) || [])];
  while (stack.length) {
    const pid = stack.pop();
    if (seen.has(pid)) continue;
    seen.add(pid);
    descendants += 1;
    descendantPids.push(pid);
    totalCpu += cpu.get(pid) || 0;
    const kids = children.get(pid);
    if (kids) for (const k of kids) if (!seen.has(k)) stack.push(k);
  }
  descendantPids.sort((a, b) => a - b);
  return { descendants, cpu: totalCpu, pids: descendantPids };
}

/**
 * Non-Linux fallback: sample the subtree via a one-shot `ps`. Heavier than the
 * `/proc` read (it spawns a process) but only runs during an idle window, which
 * is rare by construction. Returns `{ descendants, cpu, pids, resolutionMs }`
 * (cpu in whole seconds here) plus `resolutionMs: 1000` to flag the coarse
 * whole-second CPU granularity — the monitor uses that so a probe window shorter
 * than a whole-second tick can't read flat CPU and false-kill a still-progressing
 * but low-churn subtree. Also captures `pids` so short-lived child churn (e.g.
 * `cargo` spawning/reaping `rustc` workers between samples) is detected as
 * progress even if aggregate whole-second CPU happens to tie (#308). Returns
 * `null` when `ps` is unavailable/unparsable.
 */
function sampleSubtreeCpuPs(rootPid, { runPs } = {}) {
  let out;
  try {
    if (typeof runPs === 'function') {
      out = runPs();
    } else {
      const r = spawnSync('ps', ['-A', '-o', 'pid=,ppid=,time='], { encoding: 'utf8', timeout: 5_000 });
      if (r.status !== 0 || !r.stdout) return null;
      out = r.stdout;
    }
    if (typeof out !== 'string' || !out) return null;
  } catch { return null; }
  const children = new Map();
  const cpu = new Map();
  for (const line of out.split('\n')) {
    const m = line.trim().match(/^(\d+)\s+(\d+)\s+(\S+)$/);
    if (!m) continue;
    const pid = Number(m[1]);
    const ppid = Number(m[2]);
    if (!children.has(ppid)) children.set(ppid, []);
    children.get(ppid).push(pid);
    cpu.set(pid, parsePsTime(m[3]));
  }
  if (!cpu.has(rootPid) && !children.has(rootPid)) return null;
  let descendants = 0;
  let totalCpu = cpu.get(rootPid) || 0;
  const descendantPids = [];
  const seen = new Set([rootPid]);
  const stack = [...(children.get(rootPid) || [])];
  while (stack.length) {
    const pid = stack.pop();
    if (seen.has(pid)) continue;
    seen.add(pid);
    descendants += 1;
    descendantPids.push(pid);
    totalCpu += cpu.get(pid) || 0;
    const kids = children.get(pid);
    if (kids) for (const k of kids) if (!seen.has(k)) stack.push(k);
  }
  descendantPids.sort((a, b) => a - b);
  return { descendants, cpu: totalCpu, pids: descendantPids, resolutionMs: 1000 };
}

/**
 * Sample the aggregate CPU + descendant count of the process subtree rooted at
 * `rootPid`. Linux reads `/proc`; other POSIX platforms fall back to `ps`.
 * Returns `null` when sampling is unsupported/failed, so callers degrade to the
 * legacy silence-only liveness rather than mis-killing.
 */
function sampleSubtreeCpu(rootPid) {
  if (typeof rootPid !== 'number' || !(rootPid > 0)) return null;
  if (process.platform === 'win32') return null;
  if (process.platform === 'linux') return sampleSubtreeCpuProc(rootPid);
  return sampleSubtreeCpuPs(rootPid);
}

// ---- Workspace-CPU liveness + in-flight tool holds (#313) ------------------
// The #130 subtree probe only sees processes INSIDE the agent's own process
// tree. Real work often happens OUTSIDE that tree: `cargo` builds through a
// shared `sccache` server (a daemon parented to launchd/init, not the agent),
// and a long foreground bash tool call can compile/test silently for minutes
// (nanobpm/nano-bpm#1664 attempt 1 was idle-killed at 216 turns / 156 min with
// a build genuinely running). Two extra liveness signals close that gap:
//  1. `sampleWorkspaceCpu` — aggregate CPU of ANY process whose cwd is inside
//     the agent's workspace (the sccache/rustc case: the daemon's compile
//     workers chdir into the worktree they compile for).
//  2. an in-flight-tool-call hold — while the agent has an ACP tool call still
//     open (a bash call it started has not reported a terminal status) it is
//     treated as active; the call's own timeout / the absolute hard cap still
//     bound a genuinely hung call.
// Both ride the monitor below as extra samplers consulted only during an idle
// window, so a truly quiescent agent still ages out exactly as before.

/** Default upper bound for the workspace-cwd scan (pid count). */
const WORKSPACE_CPU_SCAN_LIMIT = 4096;

/**
 * Canonicalize a workspace root for cwd prefix checks. The kernel reports a
 * process cwd as the PHYSICAL path (`/proc/<pid>/cwd`, lsof), so a root reached
 * through a symlink (e.g. `C8CTL_NANO_HOME` under a symlinked dir, or macOS
 * `/tmp` → `/private/tmp`) must be realpath'd or every in-workspace process
 * fails the prefix check. Returns the list of distinct roots to accept (the
 * physical one plus the lexical one), or `[]` when the input is unusable.
 */
function workspaceRoots(workspaceDir, realpath = realpathSync) {
  if (typeof workspaceDir !== 'string' || !workspaceDir) return [];
  const lexical = resolvePath(workspaceDir);
  let physical = lexical;
  try { physical = realpath(lexical); } catch { /* missing dir → lexical only */ }
  return physical === lexical ? [lexical] : [physical, lexical];
}

/** True when `cwd` is one of `roots` or lies beneath one. */
function cwdInRoots(cwd, roots) {
  if (typeof cwd !== 'string' || !cwd) return false;
  return roots.some((root) => cwd === root || cwd.startsWith(root.endsWith(sep) ? root : root + sep));
}

/**
 * Linux: aggregate CPU (utime+stime ticks) of every process whose cwd resolves
 * inside `workspaceDir` — regardless of parentage — via `/proc/<pid>/cwd`
 * symlinks. Returns `{ processes, cpu }` (cpu in clock ticks, matching the
 * `/proc` subtree sampler), or `null` when the workspace is unusable (so the
 * caller degrades to subtree-only liveness rather than mis-killing). A process
 * counted here is NOT a descendant of the agent, so it is a pure CPU-progress
 * signal, never a presence signal. Bounded by `scanLimit` pids so a wedged
 * /proc read can't stall the watchdog. `readCwd`/`listPids` are injectable for
 * tests.
 */
function sampleWorkspaceCpuProc(workspaceDir, { readCwd, listPids, realpath, excludePids = [], scanLimit = WORKSPACE_CPU_SCAN_LIMIT } = {}) {
  const roots = workspaceRoots(workspaceDir, realpath);
  if (roots.length === 0) return null;
  const read = typeof readCwd === 'function' ? readCwd : (pid) => {
    try { return readlinkSync(`/proc/${pid}/cwd`); } catch { return null; }
  };
  let entries;
  if (typeof listPids === 'function') entries = listPids();
  else {
    try { entries = readdirSync('/proc'); } catch { return null; }
  }
  let processes = 0;
  let totalCpu = 0;
  const matchedPids = [];
  let scanned = 0;
  for (const name of entries) {
    if (scanned >= scanLimit) break;
    if (!/^\d+$/.test(name)) continue;
    scanned += 1;
    const pid = Number(name);
    if (pid === process.pid || excludePids.includes(pid)) continue;
    const cwd = read(pid);
    if (typeof cwd !== 'string' || !cwd) continue;
    if (!cwdInRoots(cwd, roots)) continue;
    let stat;
    try { stat = readFileSync(`/proc/${pid}/stat`, 'utf8'); } catch { continue; }
    const rparen = stat.lastIndexOf(')');
    if (rparen < 0) continue;
    const tail = stat.slice(rparen + 1).trim().split(/\s+/);
    const utime = Number(tail[11]);
    const stime = Number(tail[12]);
    totalCpu += (Number.isFinite(utime) ? utime : 0) + (Number.isFinite(stime) ? stime : 0);
    processes += 1;
    matchedPids.push(pid);
  }
  matchedPids.sort((a, b) => a - b);
  return { processes, cpu: totalCpu, pids: matchedPids };
}

/**
 * Non-Linux fallback (macOS): aggregate CPU of processes whose cwd is inside
 * `workspaceDir`, via a bounded `lsof` + `ps`. Heavier (two short-lived
 * spawns) but runs only during an idle window. Returns
 * `{ processes, cpu, resolutionMs: 1000 }` (cpu in whole seconds, so the
 * coarse-resolution flat-CPU rule applies) or `null` when unavailable.
 */
function sampleWorkspaceCpuLsof(workspaceDir, { runLsof, runPs, realpath, excludePids = [], scanLimit = WORKSPACE_CPU_SCAN_LIMIT } = {}) {
  const roots = workspaceRoots(workspaceDir, realpath);
  if (roots.length === 0) return null;
  const lsof = typeof runLsof === 'function' ? runLsof : () => {
    // `lsof -d cwd -Fpn` lists the cwd of EVERY process as machine-readable
    // `p<pid>` / `n<path>` records. A path filter (`-- <root>`) would only match
    // processes whose cwd is EXACTLY the root, missing a compiler working in a
    // nested crate dir, so we collect all cwd records and apply the
    // root-or-descendant check ourselves. Bounded by timeout + maxBuffer; lsof
    // exits 1 on partial permission errors, which still yields usable stdout.
    const r = spawnSync('lsof', ['-n', '-P', '-w', '-d', 'cwd', '-Fpn'], { encoding: 'utf8', timeout: 5_000, maxBuffer: 16 * 1024 * 1024 });
    if (r.error && r.error.code === 'ENOENT') return null; // lsof missing → degrade
    if (r.error && !r.stdout) return null; // timeout / overflow with nothing usable
    return typeof r.stdout === 'string' ? r.stdout : '';
  };
  let lsofOut;
  try { lsofOut = lsof(); } catch { return null; }
  if (typeof lsofOut !== 'string') return null;
  const pids = [];
  let curPid = null;
  for (const line of lsofOut.split('\n')) {
    const tag = line.charCodeAt(0);
    if (tag === 112 /* 'p' */) {
      const pid = Number(line.slice(1));
      curPid = Number.isFinite(pid) && pid > 0 && pid !== process.pid && !excludePids.includes(pid) ? pid : null;
    } else if (tag === 110 /* 'n' */ && curPid != null) {
      if (cwdInRoots(line.slice(1), roots) && !pids.includes(curPid)) pids.push(curPid);
      curPid = null;
      if (pids.length >= scanLimit) break;
    }
  }
  if (pids.length === 0) return { processes: 0, cpu: 0, pids: [], resolutionMs: 1000 };
  const ps = typeof runPs === 'function' ? runPs : (list) => {
    const r = spawnSync('ps', ['-p', list.join(','), '-o', 'pid=,time='], { encoding: 'utf8', timeout: 5_000 });
    // ps exits 1 when some pids vanished between scans; partial stdout is valid.
    return typeof r.stdout === 'string' ? r.stdout : null;
  };
  let psOut;
  try { psOut = ps(pids); } catch { return null; }
  if (typeof psOut !== 'string') return null;
  let processes = 0;
  let totalCpu = 0;
  const matchedPids = [];
  for (const line of psOut.split('\n')) {
    const m = line.trim().match(/^(\d+)\s+(\S+)$/);
    if (!m) continue;
    matchedPids.push(Number(m[1]));
    totalCpu += parsePsTime(m[2]);
    processes += 1;
  }
  matchedPids.sort((a, b) => a - b);
  return { processes, cpu: totalCpu, pids: matchedPids, resolutionMs: 1000 };
}

/**
 * Sample aggregate CPU of processes working inside `workspaceDir` regardless of
 * parentage (the sccache/shared-daemon case, #313). Linux reads `/proc`; macOS
 * falls back to `lsof`+`ps`; other platforms return `null` (unsupported → the
 * monitor degrades to subtree-only liveness). The result shape mirrors the
 * subtree sampler (`cpu` in ticks on Linux, whole seconds under `ps`) with
 * `processes` instead of `descendants`.
 */
function sampleWorkspaceCpu(workspaceDir, { excludePids } = {}) {
  // The agent itself runs with cwd == workspace; its own CPU (an idle harness
  // ticking timers) is NOT out-of-tree work and must never defer its idle-kill.
  const exclude = Array.isArray(excludePids) ? excludePids.filter((p) => Number.isFinite(p) && p > 0) : [];
  if (process.platform === 'linux') return sampleWorkspaceCpuProc(workspaceDir, { excludePids: exclude });
  if (process.platform === 'darwin') return sampleWorkspaceCpuLsof(workspaceDir, { excludePids: exclude });
  return null; // win32 et al: unsupported → degrade, never mis-kill
}

/**
 * Build a progress-aware idle-liveness monitor shared by the pipe/PTY/ACP
 * capture paths. `arm()` is called on every output chunk (and once at start) to
 * (re)start the silence window; `stop()` is called when the run settles.
 *
 * When the silence window elapses the monitor probes the subtree via `sampleCpu`
 * instead of killing outright:
 *  - no usable sample OR no live descendant → the tree is childless/quiescent →
 *    `onIdleKill()` (preserves the legacy "silence == wedged" behaviour, so a
 *    genuinely wedged agent with no children still ages out).
 *  - a live descendant whose aggregate CPU advanced since the last probe → the
 *    tree is doing work → defer another probe window (`recoveryWindowMs`, or the
 *    idle window when unset) instead of killing.
 *  - a live descendant whose aggregate CPU regressed → a busy descendant exited
 *    (its ticks no longer count) → that is progress, not a stall → re-baseline
 *    and defer instead of killing.
 *  - a live descendant whose CPU was exactly unchanged across a probe window →
 *    a candidate stall, but only a *confirmed* stall once the cumulative flat
 *    time reaches the sampler's CPU-time resolution (`sample.resolutionMs`, e.g.
 *    the whole-second `ps` fallback reports 1000ms). A probe window shorter than
 *    that resolution can read flat CPU while a low-churn subtree is still
 *    progressing but hasn't crossed the next whole-second tick, so a single flat
 *    read under a coarse sampler must NOT kill; the fine-grained `/proc` path
 *    carries no resolution and so ages out on the first flat window as before →
 *    `onIdleKill()`.
 * #313 extensions:
 *  - `extraSamplers`: additional activity probes (e.g. the workspace-cwd CPU
 *    scan covering out-of-tree sccache/rustc daemons). Each returns
 *    `{ processes, cpu, resolutionMs? } | null`; advancing CPU on ANY sampler
 *    defers the kill. Extra samplers are pure progress signals — they never
 *    satisfy the presence gate (a childless agent with a busy workspace daemon
 *    still needs its own live descendant to count as present... EXCEPT that a
 *    workspace daemon burning CPU IS evidence the agent's work is in flight, so
 *    when an extra sampler shows advancing CPU the kill is deferred even with
 *    no live descendant: the agent may be blocked reading a pipe its daemon
 *    fills. A flat/zero extra sample never kills on its own — presence is
 *    judged from the subtree as before).
 *  - `isActivityHold`: an in-flight-tool-call latch (ACP). While it returns
 *    true the agent has an open tool call, so silence is expected; the kill is
 *    deferred window-by-window. The absolute `--job-timeout` hard cap (and the
 *    tool call's own timeout, enforced by the agent) remain the bound for a
 *    genuinely hung call.
 *  - `logger`: when given, the monitor logs WHY it considered the agent active
 *    or idle at each probe (diagnosability, #313).
 * The first elapse with live descendants takes a baseline (a single sample can't
 * show movement) and re-probes after the recovery window. The absolute
 * `--job-timeout` hard cap remains the ultimate backstop, untouched by this.
 */
/**
 * True when two samples both carry `pids` arrays and their live PID sets differ
 * (a child exited or a new child spawned between samples). Used by the idle
 * watchdog (#308) so a silent build spawning many short-lived children (e.g.
 * `cargo` cycling `rustc` workers under macOS's coarse whole-second `ps`) is
 * recognised as active even if the aggregate CPU happens to tie across samples.
 * A hung process tree keeps the exact same PID set and flat CPU, so it still
 * ages out and gets idle-killed.
 */
function pidSetChanged(prevPids, nextPids) {
  if (!Array.isArray(prevPids) || !Array.isArray(nextPids)) return false;
  if (prevPids.length !== nextPids.length) return true;
  for (let i = 0; i < prevPids.length; i += 1) {
    if (prevPids[i] !== nextPids[i]) return true;
  }
  return false;
}

function createIdleLivenessMonitor({ getPid, idleTimeoutMs, recoveryWindowMs, onIdleKill, isSettled, sampleCpu = sampleSubtreeCpu, extraSamplers = null, isActivityHold = null, maxActivityHoldMs, logger = null }) {
  const enabled = idleTimeoutMs && idleTimeoutMs > 0;
  const probeWindow = recoveryWindowMs && recoveryWindowMs > 0 ? recoveryWindowMs : idleTimeoutMs;
  let timer = null;
  let prev = null; // last subtree CPU probe taken during the current silent stretch
  let prevExtra = null; // last per-extra-sampler CPU readings (array parallel to extraSamplers)
  let extraBaselined = false; // true once the extra samplers have a baseline to compare against
  let extraResolutionMs = 0; // coarsest resolution among live extra samples at the last probe
  let flatMs = 0;  // cumulative time observed with flat CPU since the last movement/baseline
  let lastWindow = idleTimeoutMs; // duration of the currently pending probe window
  let extraFlatMs = 0; // cumulative flat time across the extra (workspace) samplers
  let holdMs = 0; // cumulative silent time deferred by the activity hold this stretch
  // #313: the activity hold must be FINITE — `nano work` defaults to no hard cap,
  // so an announced-then-hung tool call would otherwise defer forever. Default:
  // 4 idle windows (configurable). Past it, the hold is ignored and the normal
  // CPU probes decide (real silent work still defers via CPU progress).
  const holdCap = Number.isFinite(maxActivityHoldMs) && maxActivityHoldMs >= 0 ? maxActivityHoldMs : (idleTimeoutMs > 0 ? idleTimeoutMs * 4 : 0);
  const settled = () => (typeof isSettled === 'function' ? isSettled() : false);
  const clear = () => { if (timer) { clearTimeout(timer); timer = null; } };
  const schedule = (ms) => { lastWindow = ms; timer = setTimeout(onElapse, ms); };
  const log = (msg) => { try { logger?.info?.(`[idle-watchdog] ${msg}`); } catch { /* best effort */ } };
  const extras = Array.isArray(extraSamplers) ? extraSamplers.filter((s) => typeof s === 'function') : [];
  const held = () => { try { return typeof isActivityHold === 'function' && isActivityHold(); } catch { return false; } };
  function onElapse() {
    timer = null;
    if (settled()) return;
    const elapsed = lastWindow;
    // #313: an in-flight tool call (the agent started a bash call that has not
    // reported a terminal status) means the silence is expected — defer. The
    // call's own timeout / the absolute hard cap still bound a hung call.
    if (held()) {
      if (holdMs < holdCap) {
        holdMs += elapsed;
        log(`silent for >= ${elapsed}ms but a tool call is still in flight; deferring the idle-kill (hold ${holdMs}/${holdCap}ms)`);
        prev = null; prevExtra = null; extraBaselined = false; flatMs = 0; extraFlatMs = 0;
        schedule(probeWindow);
        return;
      }
      log(`a tool call has been in flight for >= ${holdMs}ms (hold cap ${holdCap}ms); falling back to CPU-progress probes`);
    }
    const pid = typeof getPid === 'function' ? getPid() : undefined;
    const sample = pid != null ? sampleCpu(pid) : null;
    // #313: consult the extra (workspace-cwd) samplers. Advancing CPU on any of
    // them is work attributable to this agent even when it lives outside the
    // agent's process tree (a shared sccache daemon), so it defers the kill —
    // INCLUDING when the subtree itself looks childless/quiescent.
    let extraActive = false;
    if (extras.length) {
      const next = [];
      extraResolutionMs = 0;
      for (let i = 0; i < extras.length; i += 1) {
        let s = null;
        try { s = extras[i](); } catch { s = null; }
        next.push(s);
        if (!s || !Number.isFinite(s.cpu)) continue;
        if (s.processes > 0 && Number.isFinite(s.resolutionMs)) extraResolutionMs = Math.max(extraResolutionMs, s.resolutionMs);
        const before = prevExtra && prevExtra[i];
        if (before != null && Number.isFinite(before.cpu) && s.cpu !== before.cpu) extraActive = true;
        if (before != null && pidSetChanged(before.pids, s.pids)) extraActive = true;
      }
      const hadBaseline = prevExtra != null;
      const prevReadings = prevExtra || [];
      prevExtra = next;
      if (extraActive) {
        log(`silent for >= ${elapsed}ms but a workspace process outside the agent tree is burning CPU (e.g. sccache/rustc); deferring the idle-kill`);
        prev = sample; flatMs = 0; extraFlatMs = 0;
        schedule(probeWindow);
        return;
      }
      // Flat time only counts while a workspace sampler stays LIVE (a reading
      // with processes > 0) across consecutive probes. Empty / unreadable
      // readings must not pre-pay a sampler's resolution allowance: when any
      // sampler transitions absent/unreadable → live, restart the accumulator
      // so a fresh process gets its full resolution window before a kill.
      const isLive = (r) => r != null && Number.isFinite(r.cpu) && r.processes > 0;
      let newlyLive = false; let continuedLive = false;
      for (let i = 0; i < next.length; i += 1) {
        if (!isLive(next[i])) continue;
        if (hadBaseline && isLive(prevReadings[i])) continuedLive = true; else newlyLive = true;
      }
      if (newlyLive || !continuedLive) extraFlatMs = 0;
      else extraFlatMs += elapsed;
    }
    // A live workspace process read flat, but a coarse sampler (whole-second
    // `ps`) can read flat across a sub-resolution window while still working:
    // only treat workspace CPU as idle once the flat time covers its resolution.
    const extraIdleConfirmed = extraFlatMs >= extraResolutionMs;
    // Childless / unsampleable / dead tree → silence is very likely a hang.
    // Two exceptions before declaring a kill:
    //  1. If we previously saw live descendants (`prev != null`) and `sample`
    //     shows the root is still alive (`sample != null`) with 0 descendants,
    //     the probe may have landed in the brief gap between one short-lived
    //     child exiting and the next spawning (e.g. `cargo` between `rustc`
    //     invocations, #308). Don't kill on a single childless sample when we
    //     just saw live children — re-baseline (`prev = null`) and re-check
    //     after one probe window. A genuinely finished/childless silent agent
    //     will read `descendants === 0` again on the next window and be killed.
    //  2. With extra (workspace) samplers wired we cannot yet distinguish "no
    //     workspace work" from "a workspace daemon whose baseline we have not
    //     taken" on a single reading — so take ONE baseline probe window before
    //     killing, exactly like the subtree first-elapse baseline below.
    if (!sample || sample.descendants <= 0) {
      if (sample && prev != null && prev.descendants > 0) {
        log(`silent for >= ${elapsed}ms with 0 descendants right after ${prev.descendants} live descendant(s) — child may have just exited between spawns; re-checking in ${probeWindow}ms`);
        prev = null;
        flatMs = 0;
        // The workspace samplers were already read this probe (prevExtra is
        // set), so this grace window doubles as their baseline — don't grant
        // a second baseline window on the next childless probe.
        if (extras.length) extraBaselined = true;
        schedule(probeWindow);
        return;
      }
      if (extras.length && !extraBaselined) {
        // Consume the baseline: the NEXT elapse compares against prevExtra and
        // either defers (workspace CPU moved) or kills (flat).
        extraBaselined = true;
        log(`silent for >= ${elapsed}ms with ${!sample ? 'an unsampleable tree' : 'no live descendant'}; baselining the workspace CPU probe and re-checking in ${probeWindow}ms`);
        schedule(probeWindow);
        return;
      }
      if (!extraIdleConfirmed) {
        log(`silent for >= ${elapsed}ms with ${!sample ? 'an unsampleable tree' : 'no live descendant'}; workspace CPU flat for ${extraFlatMs}ms < sampler resolution ${extraResolutionMs}ms, re-checking in ${probeWindow}ms`);
        schedule(probeWindow);
        return;
      }
      log(`silent for >= ${elapsed}ms with ${!sample ? 'an unsampleable tree' : 'no live descendant'} and no workspace CPU; idle-killing`);
      onIdleKill();
      return;
    }
    if (prev != null) {
      // Aggregate CPU advanced across the window → the tree is doing work; defer.
      if (sample.cpu > prev.cpu) {
        log(`silent for >= ${elapsed}ms but subtree CPU advanced (${prev.cpu} → ${sample.cpu}); deferring the idle-kill`);
        prev = sample; flatMs = 0; schedule(probeWindow); return;
      }
      // Aggregate CPU REGRESSED → `sampleSubtreeCpu*` only sums CPU for live
      // PIDs, so the total can legitimately drop when a busy descendant exits
      // (its ticks stop counting) even though the subtree just made progress.
      // A regression is activity, not a stall: re-baseline and defer rather
      // than mis-killing a silent-but-busy job.
      if (sample.cpu < prev.cpu) {
        log(`silent for >= ${elapsed}ms but subtree CPU regressed (${prev.cpu} → ${sample.cpu}; a busy descendant exited) — progress, not a stall; deferring the idle-kill`);
        prev = sample; flatMs = 0; schedule(probeWindow); return;
      }
      // Descendant PID set CHANGED → short-lived children exited/spawned (e.g.
      // `cargo` cycling `rustc` invocations on macOS where coarse whole-second
      // `ps` can read an equal aggregate CPU across samples, #308). Process
      // turnover inside a live subtree is forward progress, not a hang.
      if (pidSetChanged(prev.pids, sample.pids)) {
        log(`silent for >= ${elapsed}ms but subtree descendant PID set changed (${prev.descendants} → ${sample.descendants}, cpu ${sample.cpu}) — short-lived child turnover is progress; deferring the idle-kill`);
        prev = sample; flatMs = 0; schedule(probeWindow); return;
      }
      // Live descendants but CPU exactly unchanged across a full window → a
      // candidate stall. Only confirm it once we have observed flat CPU for at
      // least the sampler's CPU-time resolution: a probe window shorter than the
      // granularity (the whole-second `ps` fallback) can read flat while a
      // low-churn subtree is still progressing but hasn't crossed the next tick.
      flatMs += elapsed;
      const resolutionMs = Number.isFinite(sample.resolutionMs) ? sample.resolutionMs : 0;
      if (flatMs >= resolutionMs && extraIdleConfirmed) {
        log(`silent for >= ${elapsed}ms with a live but CPU-flat subtree (${sample.descendants} descendant(s), cpu ${sample.cpu}) and no workspace CPU; idle-killing`);
        onIdleKill();
        return;
      }
      schedule(probeWindow);
      return;
    }
    // First elapse with live descendants: baseline, then re-probe (can't judge
    // progress from one sample).
    log(`silent for >= ${elapsed}ms with ${sample.descendants} live descendant(s); baselining CPU (${sample.cpu}) and re-probing in ${probeWindow}ms`);
    prev = sample;
    flatMs = 0;
    schedule(probeWindow);
  }
  return {
    enabled: !!enabled,
    arm() {
      if (!enabled || settled()) return;
      prev = null; // output resumed → a fresh silent stretch starts
      prevExtra = null;
      extraBaselined = false;
      flatMs = 0;
      extraFlatMs = 0;
      extraResolutionMs = 0;
      holdMs = 0;
      clear();
      schedule(idleTimeoutMs);
    },
    stop() { clear(); },
  };
}

/**
 * Resolve the effective per-job liveness values (#130) from the task envelope
 * with precedence: envelope override → worker-flag default → built-in default.
 * Each override is clamped to a sane max so a task envelope can't request an
 * unbounded window. Absent/invalid envelope fields fall through to the
 * worker-flag value unchanged. `hardCapMs` (0 = no absolute cap) is preserved as
 * the ultimate backstop; an envelope `timeoutMs` can raise it (clamped).
 */
function resolveLivenessOverrides(envelopeTask, { idleTimeoutMs, recoveryWindowMs, hardCapMs } = {}) {
  const task = isPlainObject(envelopeTask) ? envelopeTask : {};
  const clampPos = (v, max) => (Number.isFinite(v) && v > 0 ? Math.min(v, max) : undefined);
  return {
    idleTimeoutMs: clampPos(task.idleTimeoutMs, MAX_TASK_IDLE_TIMEOUT_MS) ?? idleTimeoutMs,
    recoveryWindowMs: clampPos(task.recoveryWindowMs, MAX_TASK_RECOVERY_WINDOW_MS) ?? recoveryWindowMs,
    hardCapMs: clampPos(task.timeoutMs, MAX_TASK_HARD_CAP_MS) ?? hardCapMs,
  };
}

// ===========================================================================
// Agent task envelope + sandboxed execution (issue #8, increment 1)
// ===========================================================================

// Reserved namespaces. The INPUT envelope is assembled from the job's static
// customHeaders (model-authored defaults) deep-merged with per-instance
// variables (overrides win), then normalized/coerced to schema v1. The OUTPUT
// envelope is written back on the job's completion variables.
const AGENT_TASK_NS = 'io.nanobpm.agentTask';
const AGENT_RESULT_KEY = 'io.nanobpm.agentResult';
// Zeebe/Camunda-parity linked resources (issue #63). At job activation the
// engine resolves each declared `<zeebe:linkedResource resourceId … linkName>`
// to the LATEST deployed key and delivers this custom header: a JSON array of
// `{ resourceKey, resourceType, linkName }`. The header carries the key, not the
// content — the worker fetches the bytes over the broker REST API. The entry
// whose `linkName` matches DEFAULT_PROMPT_LINK_NAME supplies the agent's base
// prompt (live-updatable by redeploying just the resource).
const LINKED_RESOURCES_HEADER = 'linkedResources';
const DEFAULT_PROMPT_LINK_NAME = 'prompt';
const TASK_ENVELOPE_SCHEMA_VERSION = 1;
// Upper bounds for per-task liveness overrides (#130). A task envelope may widen
// the idle/recovery window (and the absolute hard cap) for a long-idle task
// class, but never unboundedly — a runaway or malicious envelope can't pin a
// worker forever. Generous but finite: 1h of silence-with-progress, 1h recovery
// cadence, 24h absolute runtime cap.
const MAX_TASK_IDLE_TIMEOUT_MS = 60 * 60_000;
const MAX_TASK_RECOVERY_WINDOW_MS = 60 * 60_000;
const MAX_TASK_HARD_CAP_MS = 24 * 60 * 60_000;
// The result-envelope version is intentionally independent of the task-envelope
// version so the two contracts can evolve separately without silently coupling.
const RESULT_ENVELOPE_SCHEMA_VERSION = 1;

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
const HARNESS_PROTOCOL_VERSION = 1;

// The presence attributes a worker announces on the agentic `register`
// (ENROLMENT attributes, not routing tokens — jobKeys are carried by the
// explicit claim/release ownership frames the dispatch lifecycle emits, never
// smuggled in here). Extracted as a pure builder so the *actual* advertised
// capability — the value `workAgent` hands to `supervisor.ownership.register` —
// is directly testable (issue #272): the tests pin `harnessProtocol` to the
// single-source-of-truth constant here, so a dropped/misspelled production
// assignment fails a test rather than silently regressing.
function buildAgenticCapability(profile, host = hostname()) {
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

// Structured result channel (agent → harness). A coding CLI streams a lot of
// noisy prose/tool output on stdout, so scraping it for the job's structured
// result is fragile. Instead the harness hands the agent a private file path in
// `AGENT_RESULT_FILE`; the agent writes a JSON object of *job result variables*
// there (e.g. `{ "status": "needs_input", "question": "…" }`). The harness reads
// it after the run and merges those variables into the job's completion, so the
// model sees them as first-class outputs. A `::nano:result:: {json}` stdout
// sentinel (or a trailing ```json fence) is honoured as a fallback for agents
// that cannot write the file. The harness stays app-agnostic: it merges whatever
// object the agent returns; the *app's prompt* owns the field vocabulary.
const AGENT_RESULT_FILE_ENV = 'AGENT_RESULT_FILE';
// #283: an agent run is headless, so any git command that launches an editor
// would block until the tool timeout kills the run (which then ends with no
// result). Point every editor git might spawn at a non-interactive no-op so
// `commit` (no -m), `rebase -i`, `merge`/`revert` (no --no-edit) and `tag -a`
// (no -m) return at once instead of hanging. The no-op value is `:` — NOT
// `true`. Git's editor launcher (launch_specified_editor in editor.c)
// special-cases the exact value `:`: `strcmp(editor, ":")` is 0, so it skips
// launching any child process or shell altogether and treats the on-disk
// (unchanged) buffer as accepted. Because no process is spawned, the no-op
// needs NO executable on PATH and NO shell — which is what keeps it working on
// supported Windows host runs and in minimal environments where a standalone
// `true` executable may be absent (a bare `true` relies on git exec'ing or
// shelling out to a real `true` binary, and can fail with "cannot run true"
// where that binary is missing). This is the SINGLE source of truth, applied
// unconditionally at the runAgentJob boundary for EVERY job (repo-provisioned
// or not) and also folded into provisioning's gitEnv so finalizeGit's own
// rebase inherits it.
const EDITOR_NOOP_VALUE = ':';
const EDITOR_NOOP_ENV = Object.freeze({
  GIT_EDITOR: EDITOR_NOOP_VALUE,
  GIT_SEQUENCE_EDITOR: EDITOR_NOOP_VALUE,
  EDITOR: EDITOR_NOOP_VALUE,
  VISUAL: EDITOR_NOOP_VALUE,
});
const RESULT_SENTINEL = '::nano:result::';
// Completion keys the harness owns — an agent's returned result can never
// overwrite these (nor anything in the reserved `io.nanobpm.*` namespace), so a
// stray `output`/`exitCode`/git field in the agent's JSON can't corrupt the
// audit envelope or process bookkeeping.
const RESERVED_RESULT_KEYS = new Set([
  AGENT_RESULT_KEY, 'output', 'exitCode', 'agent', 'truncated',
  'branch', 'commits', 'pushed', 'pullRequest', 'forcedReap',
  // The host-authored Git result contract (issue #231): these carry the "push
  // rejected" signal, the recovery SHAs, and the branch-mismatch detail into
  // io.nanobpm.agentResult. Reserve them alongside branch/commits/pushed so
  // untrusted agent output cannot inject/shadow them as top-level completion vars
  // and spoof the finalize contract downstream (thread 6772). `scanError` marks an
  // INCOMPLETE local scan (partial strandedCommits, no push attempted) distinctly
  // from a rejected push — reserve it too so an agent can't forge it. `pushError`
  // is the host-authored "the push was ATTEMPTED and rejected" detail — reserve it
  // alongside `pushFailed` so an untrusted agent result cannot emit a top-level
  // `pushError` that spreads into the completion vars and forges the git-failure
  // signal for consumers (the nested envelope is host-built and correct, but the
  // flat completion vars must not be spoofable).
  'pushFailed', 'pushError', 'strandedCommits', 'branchMismatch', 'scanError',
  // `worldMarker` is the host-authored world-restore marker (buildWorldMarker,
  // nano-workforce #324): shape `{commitSha, effects}`, emitted ONLY on a real push
  // with a 40-hex head. It is spread into the completion vars AFTER the agent's
  // sanitized result, but ONLY when the host actually built one — so without
  // reserving it here an agent-supplied `worldMarker` survives sanitizeResultVars
  // and, whenever this round produced no host marker (no push, or an abbreviated
  // head SHA), leaks through UNSHADOWED into the completion. That forges a world
  // push-checkpoint / points world-restore at an arbitrary SHA, so reserve it
  // alongside the other host-owned git-result keys (thread 4117276817).
  'worldMarker',
  // `resumeFromCheckpoint` is the host/process-owned resume pointer (issue #295):
  // the plugin writes it at the PROCESS scope so a re-entered (new element
  // instance) activation can find the predecessor's WIP checkpoint. When it is a
  // bare STRING it is trusted as an EXPLICIT, occurrence-authoritative ref that
  // BYPASSES both the elementId correlation AND the ambiguity guard
  // (resumeRefIsExplicit). Because a successful agent result is merged into the
  // process variables, an unreserved `resumeFromCheckpoint` lets an untrusted
  // harness emit a bare-string ref that a later activation then trusts as
  // occurrence-authoritative — restoring an ARBITRARY WIP ref from the repository
  // with no correlation or guard. Reserve it so the agent result can never inject
  // or shadow the host/process-owned pointer (Copilot review on #296, thread
  // 4243776734).
  'resumeFromCheckpoint',
]);

// Parse `text` as a JSON object, returning it only when it is a plain object.
// Never throws — malformed agent output degrades to `null`.
function parseAgentResultObject(text) {
  if (typeof text !== 'string' || !text.trim()) return null;
  try {
    const v = JSON.parse(text);
    return isPlainObject(v) ? v : null;
  } catch { return null; }
}

// Read + parse the agent's result file, if it wrote one. Best-effort; a missing
// or malformed file is treated as "no structured result". The file is
// agent-controlled, so guard against a symlink or an oversized payload (DoS):
// only a regular file no larger than the cap is read. A well-formed result is a
// tiny JSON object, so the cap is generous.
const MAX_RESULT_FILE_BYTES = 1_048_576; // 1 MiB
function readAgentResultFile(path, root = null) {
  if (!path || (root && !isResultPathConfined(path, root))) return null; // #335: no symlinked ancestor
  try {
    const st = lstatSync(path); // lstat: never follow a symlink the agent planted
    if (!st.isFile() || st.size > MAX_RESULT_FILE_BYTES) return null;
    return parseAgentResultObject(readFileSync(path, 'utf8'));
  } catch { return null; }
}

// Fallback extraction from stdout, robust to the surrounding transcript: prefer
// the LAST `::nano:result:: {json}` sentinel line (cheapest + most explicit),
// else the LAST ```json fenced block. "Last wins" so a re-stated result
// supersedes an earlier draft.
function parseResultFromStdout(stdout) {
  if (typeof stdout !== 'string' || !stdout) return null;
  const lines = stdout.split(/\r?\n/);
  for (let i = lines.length - 1; i >= 0; i--) {
    const idx = lines[i].indexOf(RESULT_SENTINEL);
    if (idx === -1) continue;
    const obj = parseAgentResultObject(lines[i].slice(idx + RESULT_SENTINEL.length).trim());
    if (obj) return obj;
  }
  // Match the opening fence tolerantly (optional language tag, CRLF or LF) so a
  // Windows agent's `\r\n` output still parses.
  const fences = [...stdout.matchAll(/```[^\n]*\r?\n([\s\S]*?)```/g)];
  for (let i = fences.length - 1; i >= 0; i--) {
    const obj = parseAgentResultObject(fences[i][1].trim());
    if (obj) return obj;
  }
  return null;
}

// The domain result variables an agent may return: the parsed object with the
// harness-reserved keys (and the `io.nanobpm.*` namespace) stripped, so it can
// never clobber the audit envelope, transcript, or git facts. The agent's output
// is untrusted, so build the result on a null-prototype object and drop the
// prototype-pollution keys — a merged `__proto__`/`constructor`/`prototype`
// must never mutate object prototypes when spread into the job completion.
const PROTO_POLLUTION_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
function sanitizeResultVars(obj) {
  if (!isPlainObject(obj)) return {};
  const out = Object.create(null);
  for (const [k, v] of Object.entries(obj)) {
    if (RESERVED_RESULT_KEYS.has(k)) continue;
    if (PROTO_POLLUTION_KEYS.has(k)) continue;
    if (k.startsWith('io.nanobpm.')) continue;
    out[k] = v;
  }
  return out;
}

// True when `obj` carries at least one EFFECTIVE result var: a key that survives
// sanitizeResultVars (reserved / io.nanobpm.* / proto keys stripped) AND whose
// value is not null/undefined. A key present with a null/undefined value (e.g.
// `{"status":null}`) is NOT effective — it leaves downstream gateways with no
// decision value — so it must neither shadow a usable ACP outcome (pickAgentResult)
// nor suppress the dropped-result nudge (resolveAgentResultWithNudge). Both
// predicates route through here so they stay consistent.
function hasEffectiveResultVars(obj) {
  for (const v of Object.values(sanitizeResultVars(obj))) {
    if (v !== null && v !== undefined) return true;
  }
  return false;
}

// Remove from `stdout` only the result markers that carry NO effective vars — a
// `::nano:result:: {…}` sentinel, or a fenced JSON block, whose parsed object is
// empty / reserved-keys-only / null-valued (so `hasEffectiveResultVars` is false).
// A marker that DID carry effective vars, and every other line of ordinary prose,
// is left intact. Used by the empty-job detector so that a run whose sole stdout
// is a value-less result sentinel/fence is treated as producing no work (issue
// #275, thread 4118471796) while substantive stdout still counts as evidence.
//
// Only the marker itself is stripped, NOT the whole line: a sentinel can share a
// line with substantive prose (`work done ::nano:result:: {}`), and dropping the
// entire line would mis-classify that run as a husk even though the harness
// produced real output (thread 4118560562). The sentinel runs to end-of-line, so
// we cut from the sentinel start to EOL and keep the prefix (trimmed); a line
// that is ONLY the sentinel reduces to '' and is dropped.
function stdoutStrippedOfEmptyResult(stdout) {
  if (typeof stdout !== 'string' || stdout === '') return '';
  const keptLines = stdout.split(/\r?\n/).map((line) => {
    const idx = line.indexOf(RESULT_SENTINEL);
    if (idx === -1) return line;
    const obj = parseAgentResultObject(line.slice(idx + RESULT_SENTINEL.length).trim());
    // Strip the sentinel only when it parsed to a value-less result object; keep
    // an unparseable sentinel (it isn't a recognised result) or one that carried
    // real vars. Preserve any substantive text BEFORE the sentinel on the same
    // line (thread 4118560562) rather than dropping the whole line.
    if (obj && !hasEffectiveResultVars(obj)) return line.slice(0, idx).replace(/\s+$/, '');
    return line;
  });
  return keptLines
    .join('\n')
    .replace(/```[^\n]*\r?\n([\s\S]*?)```/g, (whole, inner) => {
      const obj = parseAgentResultObject(inner.trim());
      return obj && !hasEffectiveResultVars(obj) ? '' : whole;
    });
}

// Choose the agent's structured result from its candidate sources (result file,
// stdout sentinel, ACP outcome) in priority order. Prefer the first candidate
// that carries at least one EFFECTIVE var (i.e. survives sanitizeResultVars —
// the reserved / io.nanobpm.* / proto keys stripped, with a non-null value) so an
// empty `{}`, a reserved-keys-only, or a null-valued-only result file/sentinel
// does NOT shadow a usable `blocked`
// ACP outcome via raw `??` nullish precedence: `??` only falls through on
// null/undefined, so a present-but-empty object would otherwise win and force
// the dropped-result nudge even though the ACP outcome already escalates. Falls
// back to the FIRST present-but-empty candidate when none carries effective vars
// so the raw object is still surfaced to the audit envelope and the
// dropped-result nudge still fires. Candidates are thunks so a later source is
// only computed when an earlier one is absent/empty (preserving the previous
// short-circuit evaluation and never double-reading the result file needlessly).
function pickAgentResult(...thunks) {
  let firstPresent;
  for (const thunk of thunks) {
    const candidate = thunk();
    if (candidate == null) continue;
    if (firstPresent === undefined) firstPresent = candidate;
    if (hasEffectiveResultVars(candidate)) return candidate;
  }
  return firstPresent ?? null;
}

// Issue #275 (1): the empty-job detector. A harness run that exits 0 yet produced
// NOTHING — no result vars, no output, no commits, no push — did no work (the
// canonical case: a protocol-mismatched harness, e.g. an ACP-mode binary fed a
// pipe payload, rejects stdin and exits 0 empty). COMPLETING such a job silently
// drops whatever the job carried (an escalation answer, a review verdict) because
// downstream gateways see no status and fall through to their default — so the
// worker FAILS the job instead, preserving retries so it reactivates (ideally on
// a healthy worker) and surfaces as an incident.
//
// `hasTurns`/`hasPlan` attest the harness genuinely engaged (a real ACP session
// emitted updates / a plan); `hasOutcome` attests the agent reported an explicit
// ACP `_meta.outcome`. Any one of these means the run was real work, not a husk.
// A non-empty `stderr` is deliberately NOT a work signal: the canonical husk (a
// protocol-mismatched harness fed a pipe payload) prints an ACP parse error to
// stderr while producing nothing on stdout/result vars/transcript/git, so treating
// stderr diagnostics as evidence of work would let exactly the run this detector
// exists to catch slip through. Only a POSITIVE stdout/result/ACP/git signal counts.
//
// stdout counts as a work signal only when it carries SUBSTANTIVE content. A run
// whose ONLY stdout is an empty/reserved/null-valued result sentinel or fence
// (`::nano:result:: {}`, a `{}`/reserved-keys-only/null-valued JSON fence) did no
// work: `parseResultFromStdout` accepts it but it yields no EFFECTIVE vars, so the
// job would otherwise be COMPLETED with no usable result — the husk this detector
// exists to catch (thread 4118471796). `stdoutStrippedOfEmptyResult` removes only
// those value-less result markers; any other prose survives and still attests work.
// Pure + exported for tests; the caller folds the result into the settle path.
function detectEmptyAgentJob({ resultVars, stdout, gitResult, hasTurns, hasPlan, hasOutcome, transcriptFloorOnly } = {}) {
  if (hasEffectiveResultVars(resultVars)) return null;
  // A synthetic ACP transcript FLOOR (see `maybeEmitTranscriptFloor`) is captured
  // into stdout even when the harness produced no real work, so when the returned
  // stdout is ONLY that floor it is NOT evidence of agent work — skip the stdout
  // check so a no-op ACP husk is still detected as empty (thread 4118913047).
  if (transcriptFloorOnly !== true && typeof stdout === 'string' && stdoutStrippedOfEmptyResult(stdout).trim() !== '') return null;
  if (hasTurns === true || hasPlan === true || hasOutcome === true) return null;
  if ((gitResult?.commits?.length ?? 0) > 0) return null;
  if (gitResult?.pushed === true) return null;
  return {
    reason:
      'agent exited 0 but produced nothing — no result vars, no output, no transcript turns, ' +
      'no commits and no push. This is the signature of a protocol-mismatched or no-op harness ' +
      '(e.g. an ACP-mode binary driven over protocol "pipe"): completing the job would silently ' +
      'drop what it carried, so it is failed (retries preserved) instead of completed.',
  };
}

// Issue #275 (2): command ↔ protocol consistency. The incident behind #275 was a
// hire whose command ran the harness in ACP mode (`nano-coder --acp`) while the
// profile protocol stayed `pipe`, so the worker piped plain JSON to an
// ACP-speaking binary that rejected it and exited 0 empty. Detect the mismatch
// from the command line itself:
//   - `protocol: pipe` (or anything else) while the command line carries an ACP
//     selector (`--acp` / `acp` subcommand / `*-acp` adapter binary) → the
//     harness will speak JSON-RPC while the worker pipes plain JSON. Refused.
//   - `protocol: acp` with no ACP selector on the line is NOT an error:
//     `ensureAcpFlag` appends `--acp` at spawn time, so that shape is supported.
// The selector scan reuses ensureAcpFlag's contract: a line where ensureAcpFlag
// returns the line UNCHANGED already carries a selector. A shell wrapper hides
// the selector inside its `-c` script (which the pipe executor runs through a
// shell), so descend into that script too (bounded recursion). Pure + exported.
function commandLineHasAcpSelector(commandLine, depth = 0) {
  if (typeof commandLine !== 'string' || commandLine.trim() === '') return false;
  if (ensureAcpFlag(commandLine) === commandLine) return true;
  if (depth >= 4) return false; // bound recursion against pathological nesting
  const script = shellWrappedScript(commandLine);
  return script != null && commandLineHasAcpSelector(script, depth + 1);
}

function detectProtocolMismatch({ command, args = [], protocol } = {}) {
  const line = buildAgentCommandLine(String(command || ''), Array.isArray(args) ? args : []);
  if (!line.trim()) return null;
  const proto = String(protocol || 'pipe').trim().toLowerCase();
  if (proto !== 'acp' && commandLineHasAcpSelector(line)) {
    return {
      reason:
        `command "${line}" selects ACP mode (an --acp/acp token or a *-acp adapter binary) but ` +
        `protocol is "${proto}" — the worker would pipe plain JSON to an ACP-speaking harness that ` +
        'rejects it and exits 0 empty, silently completing jobs with no work done (issue #275). ' +
        'Re-hire with --protocol acp (or drop the ACP selector from the command).',
    };
  }
  return null;
}

// The transport protocol a worker will ACTUALLY use, which is what the startup
// command↔protocol mismatch check must be evaluated against (issue #275
// follow-up). A container sandbox runs the harness over the pipe path today
// REGARDLESS of the declared `protocol` (runAgentJob's `void protocol`), so its
// effective protocol is always `pipe` — an ACP selector baked into a container
// profile's command (`command: nano-coder --acp`, `protocol: acp`) would still
// feed plain JSON to an ACP-speaking harness (the same empty-husk mismatch),
// which the host-only `!isContainer` guard used to miss. Reducing the effective
// protocol to `pipe` for containers makes detectProtocolMismatch flag exactly
// that case while still passing a plain (non-ACP) container command.
function effectiveHarnessProtocol(protocol, isContainer) {
  return isContainer ? 'pipe' : String(protocol || 'pipe').trim().toLowerCase();
}

// Result-nudge (#678). A weak / non-Claude agent can finish a result-contract
// job (exit 0, real work done) yet never emit the machine-readable result — the
// downstream gateway then falls through to its default (e.g. a completed review
// silently re-waits instead of converging). Rather than accept the empty result,
// give the agent exactly ONE bounded "emit your result now" turn, feeding back
// its own prior output, in the SAME workspace. This never redoes work; it only
// recovers a dropped result. Bounded independently of the main run so a second
// hang can't double a long idle window.
const NUDGE_IDLE_TIMEOUT_MS = 120_000;
const NUDGE_HARD_CAP_MS = 300_000;
// Cap the prior transcript we echo back so a huge run can't blow the nudge prompt.
// This is a UTF-16 code-unit (character) cap, not a byte cap: `String.slice`
// counts code units, so with multi-byte output the byte size may be larger.
const NUDGE_CONTEXT_CAP_CHARS = 24_000;

// The bespoke prompt for the re-emit turn: derive the status from the work the
// agent already did, write ONLY the result, change nothing else.
// ACP `StopReason` values (#301). Only `end_turn` means the agent finished its
// turn on its own; anything else (`max_turn_requests`, `max_tokens`, `refusal`,
// `cancelled`, …) means the turn was CUT OFF, so the work may be incomplete.
export function acpStopReasonFrom(promptResult) {
  const r = promptResult?.stopReason;
  return typeof r === 'string' && r.trim() ? r.trim().slice(0, 64) : null;
}
export function isTruncatedStopReason(stopReason) {
  return typeof stopReason === 'string' && stopReason !== '' && stopReason !== 'end_turn';
}

function buildResultNudgePrompt(priorStdout, { hasResultFile = true, stopReason = null } = {}) {
  const ctx = typeof priorStdout === 'string' ? priorStdout.slice(-NUDGE_CONTEXT_CAP_CHARS) : '';
  // #301: never ASSERT completion. A budget-cut turn gets a bounded continuation
  // that asks the agent to preserve its work and report honestly; a clean
  // end_turn gets a softened re-emit that still allows `blocked`.
  const intro = isTruncatedStopReason(stopReason)
    ? [
        `Your previous turn was CUT OFF before you finished (stop reason: ${stopReason}).`,
        'You did NOT emit a machine-readable result, and the task may be INCOMPLETE.',
        '',
        'Do not start new work. If you have uncommitted changes that belong to the task,',
        'commit them (`git commit -s`) so they are not lost. gh and git work normally',
        'through the broker; denied: gh auth token/status -t, aliases and extensions,',
        'host file paths, other hosts.',
        'Then report your TRUE status as a single flat JSON object of result variables.',
        'Use "blocked" (with a "summary" and a "question" explaining what remains) unless',
        'you actually delivered the full task (e.g. the PR is open). Never claim',
        '"completed" for work that was not committed and delivered.',
        '',
      ]
    : [
        'Your previous turn ended, but you did NOT emit a machine-readable result, so',
        'the orchestrator cannot read your status and the run cannot advance.',
        '',
        'Do NOT redo the work, re-run tools, edit files, push, or open/modify a PR. Just',
        'report your TRUE status for the work so far: a single flat JSON object of your',
        'result variables (at minimum {"status":"..."}). If the task is not actually',
        'finished, report "blocked" with a "summary" and a "question" — do not claim',
        'completion for work you did not deliver.',
        '',
      ];
  // When the harness could not create the result file, AGENT_RESULT_FILE is NOT
  // exported (runAgentJob only sets it for a truthy resultFile), so the usual
  // "write to $AGENT_RESULT_FILE" instruction is impossible. Lead with the stdout
  // sentinel in that case so weaker agents don't waste the turn chasing an unset
  // env var; otherwise keep the file the primary path with the sentinel fallback.
  const how = hasResultFile
    ? [
        'Write it to the file named by the AGENT_RESULT_FILE environment variable, e.g.:',
        '',
        '    printf \'%s\' \'{"status":"...","summary":"..."}\' > "$AGENT_RESULT_FILE"',
        '',
        'If you truly cannot write that file, print exactly one line: ::nano:result:: {json}',
      ]
    : [
        'The AGENT_RESULT_FILE environment variable is unset/empty in this run, so you',
        'CANNOT write a result file. Instead, print exactly one line to stdout:',
        '',
        '    ::nano:result:: {"status":"...","summary":"..."}',
      ];
  return [
    ...intro,
    ...how,
    '',
    'Your previous output (reference — derive the status/summary from it):',
    '-----',
    ctx,
  ].join('\n');
}

// Given a finished agent run, decide whether it dropped its result and, if so,
// perform ONE re-emit nudge via the injected `rerun(nudgeText)` (which re-invokes
// the agent in the same workspace, writing to the same AGENT_RESULT_FILE).
// `rerun` is injected so this is unit-testable without a real model. Returns the
// (possibly appended) stdout and whether a nudge was attempted; the caller reads
// the structured result from the result file / stdout afterwards as usual.
// Cap a string to MAX_CAPTURE_BYTES of UTF-8 keeping the TAIL (so a trailing
// `::nano:result::` sentinel / fenced JSON block survives the trim) and skipping
// any partial leading continuation byte so we start on a char boundary. Mirrors
// the per-stream capture cap for the nudge's post-concatenation stdout. Returns
// `{ text, truncated }`.
function capStdoutTail(s) {
  const buf = Buffer.from(s, 'utf8');
  if (buf.length <= MAX_CAPTURE_BYTES) return { text: s, truncated: false };
  let start = buf.length - MAX_CAPTURE_BYTES;
  while (start < buf.length && (buf[start] & 0xc0) === 0x80) start += 1;
  return { text: buf.subarray(start).toString('utf8'), truncated: true };
}

// #301: statuses that already report an honest non-success; left untouched.
// `needs_input` belongs here too: it is a supported non-success result that
// carries the actual `question` a human must answer. Rewriting it to `blocked`
// would replace that question with the generic budget-retry prompt and lose the
// information needed to unblock the task (Copilot review on #302, "previously
// missed" — see agent-workers.test.mjs for needs_input as a supported status).
const HONEST_NON_SUCCESS_STATUSES = new Set(['blocked', 'escalated', 'failed', 'incomplete', 'needs_input']);
export function isWorkDelivered(git) {
  if (!git) return false;
  // A PR only proves delivery while it is OPEN or MERGED. `reconcileAgentPr`
  // searches `--state all`, so `found: true` also matches a CLOSED, unmerged PR
  // — e.g. an old, abandoned PR on the same branch. Treating that as delivered
  // would leave a claimed `completed` result unchanged for work that never
  // shipped, so a closed-unmerged PR is NOT delivery proof (Copilot review on
  // #302, discussion_r4464312576). `state` is the gh `pr list` field
  // (OPEN/CLOSED/MERGED); an absent/unknown state fails closed (not delivered).
  if (git.pr?.found) {
    const state = typeof git.pr.state === 'string' ? git.pr.state.trim().toUpperCase() : '';
    if (state === 'OPEN' || state === 'MERGED') return true;
    // CLOSED (unmerged) or unknown: fall through to the commit proof below.
  }
  return git.pushed === true && Array.isArray(git.commits) && git.commits.length > 0;
}
// Given the picked raw result of a run whose ACP turn ended with `stopReason`,
// return an honest `blocked` result when the turn was cut off (non-`end_turn`)
// and the work was NOT verifiably delivered. Otherwise return `raw` unchanged.
export function downgradeBudgetStopResult(raw, { stopReason, git } = {}) {
  if (!isTruncatedStopReason(stopReason)) return raw;
  if (isWorkDelivered(git)) return raw;
  const status = isPlainObject(raw) && typeof raw.status === 'string' ? raw.status.trim().toLowerCase() : null;
  if (status && HONEST_NON_SUCCESS_STATUSES.has(status)) return raw;
  const prior = isPlainObject(raw) && typeof raw.summary === 'string' && raw.summary.trim() ? ` Agent's own summary: ${raw.summary.trim().slice(0, 2000)}` : '';
  const msg = `The agent's turn was cut off (stopReason=${stopReason}) before it delivered the task (no PR found, no commits pushed).${prior}`;
  return {
    ...(isPlainObject(raw) ? raw : {}),
    status: 'blocked',
    summary: msg,
    question: `Agent run stopped early (${stopReason}) without delivering. Retry with a larger budget, or recover the WIP checkpoint and continue?`,
    stopReason,
    claimedStatus: status,
  };
}

async function resolveAgentResultWithNudge({ result, resultFile, resultRoot = null, rerun, logger, logPrefix = '' }) {
  const stdout0 = result && typeof result.stdout === 'string' ? result.stdout : '';
  // A parsed result only counts as usable if it still carries at least one
  // *effective* var after sanitizeResultVars strips the reserved / io.nanobpm.* /
  // proto keys AND ignoring null/undefined values. An empty `{}`, a reserved-keys-
  // only, or a null-valued-only (e.g. `{"status":null}`) object leaves downstream
  // gateways with no status/decision vars — exactly the dropped-result case the
  // nudge exists to recover — so gate on effective vars, not raw object presence.
  const hasUsableResult = (parsed) => hasEffectiveResultVars(parsed);
  // A `blocked` ACP outcome is a usable result (it escalates), so it needs no nudge.
  const already = pickAgentResult(
    () => readAgentResultFile(resultFile, resultRoot),
    () => parseResultFromStdout(stdout0),
    () => resultVarsFromAcpOutcome(result?.acpOutcome),
  );
  // Only nudge a clean run that produced NO usable result but DID produce output
  // (silence means a crash/hang the idle path already handles, not a dropped result).
  // A null `resultFile` (temp-dir creation failed) is NOT a reason to skip: the
  // read-back already falls through to `parseResultFromStdout`, and the nudge
  // prompt explicitly offers the `::nano:result::` stdout sentinel, so recovery
  // still works in stdout-sentinel-only mode.
  if (hasUsableResult(already) || !result?.ok || !stdout0.trim() || typeof rerun !== 'function') {
    // No nudge: `stdout0` is the incoming stdout verbatim, so keep the returned
    // `truncated` flag consistent with it — echo the incoming `result.truncated`
    // rather than hardcoding false, so callers that trust the return value don't
    // see an already-truncated stdout reported as untruncated.
    return { stdout: stdout0, nudged: false, truncated: result?.truncated === true, acpOutcome: result?.acpOutcome ?? null, transcriptFloorOnly: result?.acpTranscriptFloorOnly === true };
  }
  let nudge = null;
  let nudgeError = null;
  const stopReason = result?.stopReason ?? null;
  try { nudge = await rerun(buildResultNudgePrompt(stdout0, { hasResultFile: resultFile != null, stopReason })); } catch (err) { nudge = null; nudgeError = err; }
  const nudgeOut = nudge && typeof nudge.stdout === 'string' ? nudge.stdout : '';
  // Re-apply the per-stream capture cap after concatenation: `result.stdout` is
  // forwarded verbatim into the job vars (`output`) and the audit envelope, so
  // the nudge must not let the combined output bypass MAX_CAPTURE_BYTES. Keep the
  // tail so a `::nano:result::` sentinel emitted by the nudge survives the trim,
  // and surface truncation so `result.truncated` stays honest.
  const capped = capStdoutTail(nudgeOut ? `${stdout0}\n${nudgeOut}` : stdout0);
  const stdout = capped.text;
  // The returned `stdout` still starts with `stdout0`, so if the FIRST turn was
  // already truncated the returned output is truncated regardless of whether the
  // post-concatenation cap trimmed anything: an empty/short nudge leaves
  // `capped.truncated` false even though `stdout0` was clipped. OR in the incoming
  // flag so `truncated` stays consistent with the returned stdout (and with the
  // no-nudge early return above).
  const truncated = result?.truncated === true || capped.truncated;
  const recovered = hasUsableResult(readAgentResultFile(resultFile, resultRoot) ?? parseResultFromStdout(stdout));
  // The nudge turn has its OWN ACP `stopReason` (#301, Copilot review on #302,
  // discussion_r4464312610). It must NOT be discarded: when the first turn ended
  // cleanly (`end_turn`) but the NUDGE was itself cut off (`max_turn_requests`,
  // `max_tokens`, …) after writing `status:"completed"`, the delivery check must
  // still see a truncated reason or it would permit completion without delivery
  // and the logs/audit would show only the first turn's reason. Prefer the
  // nudge's reason when it is truncated; otherwise keep the first turn's.
  const nudgeStopReason = nudge && typeof nudge.stopReason === 'string' && nudge.stopReason.trim() ? nudge.stopReason.trim() : null;
  const effectiveStopReason = (isTruncatedStopReason(nudgeStopReason) ? nudgeStopReason : null) ?? stopReason;
  if (nudgeError && logger?.warn) {
    logger.warn(`${logPrefix} re-emit nudge rerun threw — ${nudgeError?.message ?? nudgeError}`);
  }
  if (logger?.info) {
    logger.info(recovered
      ? `${logPrefix} no result on the first turn${stopReason ? ` (stopReason=${stopReason})` : ''} — recovered it via one ${isTruncatedStopReason(stopReason) ? 'budget-continuation' : 're-emit'} nudge${nudgeStopReason ? ` (nudge stopReason=${nudgeStopReason})` : ''}`
      : `${logPrefix} no result on the first turn${stopReason ? ` (stopReason=${stopReason})` : ''} — ${isTruncatedStopReason(stopReason) ? 'budget-continuation' : 're-emit'} nudge did not recover one${nudgeStopReason ? ` (nudge stopReason=${nudgeStopReason})` : ''}`);
  }
  // Propagate the rerun turn's OWN validated ACP outcome back to the caller (#263):
  // the nudge is a continuation, so a fresh `_meta.outcome` it reports (e.g. a
  // `blocked` that wrote no file/sentinel) is the latest state and must reach
  // `workAgent` — otherwise the escalation and the recorded envelope outcome would
  // silently reflect only the first turn's outcome. Fall back to the first result's
  // outcome when the nudge reported none.
  // The combined stdout is FLOOR-ONLY only when both turns produced no real work:
  // the first turn was floor-only AND the nudge added nothing real (no output, or
  // its own turn was floor-only). Any real nudge output makes the stdout genuine
  // agent work (thread 4118913047).
  const transcriptFloorOnly = result?.acpTranscriptFloorOnly === true
    && (!nudgeOut.trim() || nudge?.acpTranscriptFloorOnly === true);
  return { stdout, nudged: true, truncated, acpOutcome: nudge?.acpOutcome ?? result?.acpOutcome ?? null, transcriptFloorOnly, stopReason: effectiveStopReason, nudgeStopReason };
}

function coerceInt(v, dflt) {
  if (v == null || v === '') return dflt;
  const n = Number.parseInt(String(v), 10);
  return Number.isFinite(n) ? n : dflt;
}

function deepMerge(base, over) {
  if (!isPlainObject(base)) return isPlainObject(over) ? deepMerge({}, over) : over;
  const out = { ...base };
  if (!isPlainObject(over)) return out;
  for (const [k, v] of Object.entries(over)) {
    if (v === undefined) continue;
    out[k] = isPlainObject(v) && isPlainObject(out[k]) ? deepMerge(out[k], v) : v;
  }
  return out;
}

function setPath(obj, path, value) {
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
function collectEnvelopeFrom(source) {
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
function normalizeTaskEnvelope(customHeaders, variables, opts = {}) {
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
function isPlausibleRepoUrl(url) {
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
function classifyRepoEnvelope(customHeaders, variables) {
  const raw = deepMerge(collectEnvelopeFrom(customHeaders), collectEnvelopeFrom(variables));
  const repo = raw.repository;
  if (!isPlainObject(repo)) return { present: false, url: null, malformed: false };
  // A `url` key present at all — even blank/whitespace/null — is repository
  // intent, so an envelope carrying only a blank `repository.url` must
  // fail-closed instead of silently running repo-less in the temp cwd.
  const hasUrlKey = Object.prototype.hasOwnProperty.call(repo, 'url');
  const hasAnyField = Object.keys(repo).some((k) => repo[k] != null && String(repo[k]).trim() !== '');
  if (!hasUrlKey && !hasAnyField) return { present: false, url: null, malformed: false };
  const url = repo.url == null ? '' : String(repo.url).trim();
  if (!url) return { present: true, url: null, malformed: true };
  if (!isPlausibleRepoUrl(url)) return { present: true, url, malformed: true };
  return { present: true, url, malformed: false };
}

// ---- Linked resources → live agent prompt (issue #63) ----------------------
// A job's `linkedResources` activation header carries KEYS (not content); the
// worker resolves each to the LATEST deployed bytes over the broker REST API, so
// an agent prompt can be updated by redeploying one Markdown resource — no
// process redeploy, no harness restart.

// Parse the `linkedResources` custom header off an activated job. The engine
// delivers a JSON array; element-template/header transport stringifies it. Also
// tolerate an already-parsed array. Anything malformed/absent → [] (fallback
// path). Never throws.
function parseLinkedResources(customHeaders) {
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
function pickLinkedResource(linkedResources, linkName = DEFAULT_PROMPT_LINK_NAME) {
  if (!Array.isArray(linkedResources)) return null;
  return linkedResources.find((e) => isPlainObject(e) && String(e.linkName) === String(linkName)) || null;
}

// The broker REST base URL + optional bearer the harness uses to fetch resource
// content — the SAME nano endpoint the worker already talks to (env wins over
// persisted config, falling back to the default localhost port). A local nano
// cluster is unauthenticated, so the token is optional; when set (e.g. against a
// secured gateway) it is sent as a Bearer credential.
// Same-origin test for two URLs (protocol + host + port). Returns false if
// either string is missing or unparseable, so a token is never forwarded to an
// endpoint we can't positively confirm matches.
function sameOrigin(a, b) {
  if (!a || !b) return false;
  try {
    return new URL(a).origin === new URL(b).origin;
  } catch {
    return false;
  }
}

function resolveBrokerRestConfig(env = process.env, opts = {}) {
  // readConfig() swallows parse/IO errors and never throws (returns {}), so no
  // local try/catch is needed here. `opts.config` injects the config (tests).
  const cfg = opts.config || readConfig() || {};
  // `opts.baseUrl` lets a caller pin the effective base (e.g. the active c8ctl
  // profile's REST address — see resolveAutoRestConfig) while still running it
  // through the SAME token same-origin gate below, so the token logic stays
  // single-sourced (never duplicated per call site).
  const baseUrl =
    opts.baseUrl ||
    env.NANO_REST_URL ||
    env.NANO_BASE_URL ||
    cfg.nanoUrl ||
    DEFAULT_NANO_URL;
  // An explicit REST token always wins. The agentic identity secret is only a
  // fallback for single-token deployments where the broker REST endpoint IS the
  // agentic endpoint — so only forward it when the REST base URL is same-origin
  // as the agentic URL. This prevents leaking the identity secret to a different
  // NANO_REST_URL host when no REST token is set (see resolveAgenticConfig).
  let token = env.NANO_REST_TOKEN || '';
  if (!token) {
    const agenticToken = env.NANO_AGENTIC_SECRET
      || cfg.agenticSecret
      || env.NANO_AGENTIC_TOKEN
      || cfg.agenticToken
      || '';
    const agenticUrl =
      env.NANO_AGENTIC_URL ||
      cfg.agenticUrl ||
      cfg.nanoUrl ||
      env.NANO_BASE_URL ||
      DEFAULT_NANO_URL;
    if (agenticToken && sameOrigin(baseUrl, agenticUrl)) token = agenticToken;
  }
  return { baseUrl, token };
}

// Resolve the C8 REST config the `--auto` engine-read reader is built from.
// This is the job-type-read analogue of resolveLinkedPromptSource: an explicit
// NANO_REST_URL / NANO_BASE_URL / cfg.nanoUrl override still wins (operator
// escape hatch), but with NONE of those set the base is derived from the SAME
// c8ctl client that activates jobs (its getConfig().restAddress) rather than the
// localhost default — so a worker that can activate jobs against a profile
// engine can also read the deployed job types from it. Without this, an `--auto`
// worker on an active remote profile reads from http://localhost:8080, finds no
// engine, discovers 0 job types, and crash-loops (jwulf/c8ctl-plugin-nano#93).
// Falls back to resolveBrokerRestConfig's localhost default only when the client
// exposes no usable restAddress. The token same-origin gate lives in
// resolveBrokerRestConfig (re-run against the profile base), never duplicated.
function resolveAutoRestConfig(camunda, env = process.env) {
  // Derive the base from the single canonical resolver (explicit override →
  // profile restAddress → localhost), then run it through resolveBrokerRestConfig
  // so the token same-origin gate stays single-sourced. resolveWorkerEngineBase
  // always returns a base, so opts.baseUrl always pins it here.
  const baseUrl = resolveWorkerEngineBase(camunda, env);
  return resolveBrokerRestConfig(env, { baseUrl });
}

// ---------------------------------------------------------------------------
// `nano work --auto`: zero-config engine-read enrolment (issue #66).
//
// Subscribe a generic worker to ALL deployed *agent* job types by reading the
// demand straight from the engine (C8 REST) the worker already talks to — no
// capability, no app enrol endpoint, no hub rendezvous. The engine is the
// guaranteed shared rendezvous: if a worker can execute an app's agent jobs at
// all, it and the app are already on the same engine, so "what agent job types
// exist" is answerable from that engine alone.
//
// `@nanobpm/agentic/demand` already reads deployed `taskDefinition` leaves over
// C8 REST (`process-definitions/search` → `/{key}/xml`): `scanTaskDefinitions(xml)`
// yields every service-task leaf with its `taskType`/`process`/`elementId`. Since
// issue #235 the SINGLE auto-discovery convention is the external-agent marker
// `<zeebe:agentDefinition agentType="external">` (see below), not the earlier
// linked-prompt `agentic` flag or the legacy `io.nanobpm.agentTask` header. Not
// every service task is an agent task — plain connectors and record-keepers (e.g.
// `pr.record-plan`) carry no marker and are ordinary workers.
//
// Per AGENTS.md "Derivation Over Duplication: No Drift Surfaces", the authoritative
// task-type / process derivation still comes from `scanTaskDefinitions`; the plugin
// only supplements the "is this an external agent task?" answer locally until the
// package exposes an `external` leaf flag (`scanAgentTaskLeaves` prefers it when
// present). Advertise the raw job-type string the engine matches (`senior:plan`)
// verbatim — colon-named types are NOT forced through the agentic dot-grammar.
// ---------------------------------------------------------------------------

// Single-convention agent-task marker (issue #235): every external agent task
// carries the ONE canonical eligibility flag
//
//     <zeebe:agentDefinition agentType="external" />
//
// inside its `extensionElements` (nano-workforce enforces it via
// `agent-marker.test.ts`; registered in its `app/contracts.ts`). This replaces the
// former dual `--auto` detection — the `@nanobpm/agentic` linked-prompt `agentic`
// flag OR the pre-#203 `io.nanobpm.agentTask` `<zeebe:header>` fallback — with the
// single marker every external agent task already declares. Behaviour change: a
// prompt-bearing task WITHOUT the external marker is no longer auto-discovered
// (safe for nano-workforce, where every `senior:*` task carries the marker).
//
// Preferred long-term derivation is a package-supplied `external` flag on each
// `scanTaskDefinitions` leaf ("derivation over duplication"); until the package
// exposes it, this self-contained supplement scan answers "is this leaf an
// external agent task?" and `scanAgentTaskLeaves` prefers `leaf.external` when
// present, falling back to it. The authoritative task-type / process derivation
// still comes from `scanTaskDefinitions`.
//
// True when `body` (a service task's inner XML) declares a
// `<zeebe:agentDefinition agentType="external">` element (attribute order and
// quote style tolerated). Compiled once — called per matched `<serviceTask>`
// during `--auto` scans, so recompiling per call would allocate needlessly.
// CASE-SENSITIVE by design: XML attribute values are case-sensitive and the
// convention specifies the literal `external`, so `agentType="External"`/`"EXTERNAL"`
// is NOT the canonical marker and must not auto-enrol a non-conforming task.
// Boundaries are anchored on XML whitespace / tag termination, NOT `\b`
// (a word boundary): `agentDefinition\b` would also match a foreign element
// like `<zeebe:agentDefinition-extra …>`. Require `[\s/>]` after the element
// name so only the canonical marker enrols a task. Attribute matching is
// QUOTE-AWARE (`parseXmlAttrs`, not a raw substring scan): a naive
// `\sagentType\s*=\s*"external"` would also fire on `agentType='external'`
// nested inside ANOTHER attribute's quoted value (e.g.
// `description="text agentType='external'"`), auto-enrolling a non-conforming
// task; parsing the element's attributes left-to-right and reading the real
// unqualified `agentType` avoids that (and naturally rejects a prefixed
// `other:agentType`). Compiled once — called per matched `<serviceTask>` during
// `--auto` scans, so recompiling per call would allocate needlessly.
const AGENT_DEFINITION_RE = /<(?:\w+:)?agentDefinition(?=[\s/>])([^>]*)>/g;
function serviceTaskIsExternalAgent(body) {
  const src = String(body || '');
  AGENT_DEFINITION_RE.lastIndex = 0;
  let m;
  while ((m = AGENT_DEFINITION_RE.exec(src)) !== null) {
    if (parseXmlAttrs(m[1]).agentType === 'external') return true;
  }
  return false;
}

// Opt-out namespace (issue #235): an external agent task authored with
//
//     <zeebe:property name="io.nanobpm.agentTask.autoSubscribe" value="false" />
//
// is EXCLUDED from the `--auto` set — served only by explicit subscription
// (`--job-type`/profile, unioned unchanged with `autoTypes`). Only the exact
// `value="false"` opts out (fail-safe: any other value, or absence, auto-subscribes).
const AGENT_TASK_AUTO_SUBSCRIBE_PROP = `${AGENT_TASK_NS}.autoSubscribe`;

// Parse a raw element attribute string (`name="…" other='…'`) into a
// `{ name: value }` map, walking LEFT-TO-RIGHT and consuming each COMPLETE quoted
// value so text INSIDE one attribute's value can never be mistaken for a separate
// attribute. This is the quote-aware core both the external-marker and the
// auto-subscribe-opt-out scans read through: a plain "search the whole string for
// `key=…`" would match e.g. `value='false'` embedded in another attribute's
// quoted value and misclassify the element. First occurrence wins (XML attribute
// names are unique). Attribute NAMES may be namespace-prefixed and carry XML name
// chars (`:`/`-`/`.`); values hold any non-quote text. Case-sensitive: XML
// attribute names are case-sensitive and the conventions here are literal.
function parseXmlAttrs(attrs) {
  const out = Object.create(null);
  const re = /([:\w.\-]+)\s*=\s*(["'])([\s\S]*?)\2/g;
  let m;
  while ((m = re.exec(String(attrs || ''))) !== null) {
    if (!(m[1] in out)) out[m[1]] = m[3];
  }
  return out;
}

// Read a named attribute's value from a raw element's attribute string
// (`name="…"`/`name='…'`), quote-style and order tolerant; undefined when absent.
// Quote-aware (via `parseXmlAttrs`): only a REAL attribute matches, so neither a
// `\b`-style boundary trick (`other-name`) NOR text nested inside another
// attribute's quoted value can masquerade as the canonical `name`/`value`.
// Case-sensitive: XML attribute names are case-sensitive and the convention is literal.
function readXmlAttr(attrs, key) {
  return parseXmlAttrs(attrs)[key];
}

// True when `body` (a service task's inner XML) declares a
// `<zeebe:property name="io.nanobpm.agentTask.autoSubscribe" value="false">` —
// attribute order tolerated (name/value read independently). Fail-safe: only the
// literal `false` opts out.
function serviceTaskOptsOutOfAutoSubscribe(body) {
  const src = String(body || '');
  if (!src.includes(AGENT_TASK_AUTO_SUBSCRIBE_PROP)) return false;
  // `property(?=[\s/>])` (not `property\b`): a `\b` boundary would also match a
  // foreign element named `<zeebe:property-extra …>`, which — if it carried the
  // same `name`/`value` attributes — could wrongly opt a task out. Require XML
  // whitespace or tag termination right after the exact element name.
  // CASE-SENSITIVE (no `i` flag): XML element names are case-sensitive and the
  // convention specifies the literal `property`, so a non-canonical `<zeebe:Property …>`
  // is NOT the opt-out element and must not remove a task from `--auto`.
  const propRe = /<(?:\w+:)?property(?=[\s/>])([^>]*?)\/?>/g;
  let m;
  while ((m = propRe.exec(src)) !== null) {
    if (readXmlAttr(m[1], 'name') !== AGENT_TASK_AUTO_SUBSCRIBE_PROP) continue;
    if (readXmlAttr(m[1], 'value') === 'false') return true;
  }
  return false;
}

// Strip XML comments (`<!-- … -->`) and CDATA sections (`<![CDATA[ … ]]>`) from a
// fragment so marker/property detection never fires on INERT text: a commented-out
// or CDATA-wrapped `agentDefinition`/`autoSubscribe` is not a live declaration and
// must not auto-enrol (or silently suppress) a task.
function stripXmlCommentsAndCdata(s) {
  return String(s || '')
    .replace(/<!--[\s\S]*?-->/g, '')
    .replace(/<!\[CDATA\[[\s\S]*?\]\]>/g, '');
}

// Walk `xml` collecting the service-task element ids whose inner body satisfies
// `predicate(body)`, correlating back to `scanTaskDefinitions` leaves by
// `elementId`. Shared by the external-marker and auto-subscribe-opt-out scans.
function serviceTaskElementIds(xml, guardSubstring, predicate) {
  const ids = new Set();
  const raw = String(xml || '');
  // Cheap guard on the RAW document: skip the full `<serviceTask>` walk when the
  // document cannot possibly match, so `--auto` enrolment loops don't parse every
  // deployed definition needlessly. (A marker that appears ONLY inside a comment/
  // CDATA still passes this guard, but the strip below then correctly drops it.)
  if (guardSubstring && !raw.includes(guardSubstring)) return ids;
  // Strip comments/CDATA from the WHOLE document BEFORE matching serviceTasks: a
  // marker/property inside a comment or CDATA is inert and must not drive enrolment
  // or opt-out, AND an inert `</serviceTask>` inside a comment/CDATA would otherwise
  // truncate the non-greedy task-body capture at that fake close — hiding a real
  // marker/property later in the same task (silently omitting it from `--auto`).
  const src = stripXmlCommentsAndCdata(raw);
  const taskRe =
    /<(?:\w+:)?serviceTask\b[^>]*?\bid\s*=\s*(["'])(.*?)\1[^>]*?>([\s\S]*?)<\/(?:\w+:)?serviceTask>/g;
  let m;
  while ((m = taskRe.exec(src)) !== null) {
    if (predicate(m[3])) ids.add(m[2]);
  }
  return ids;
}

// The set of service-task element ids in `xml` carrying the external-agent
// marker (`<zeebe:agentDefinition agentType="external">`).
function externalAgentElementIds(xml) {
  return serviceTaskElementIds(xml, 'agentDefinition', serviceTaskIsExternalAgent);
}

// The set of service-task element ids in `xml` opted out of `--auto`
// (`io.nanobpm.agentTask.autoSubscribe = "false"`).
function autoSubscribeOptOutElementIds(xml) {
  return serviceTaskElementIds(xml, AGENT_TASK_AUTO_SUBSCRIBE_PROP, serviceTaskOptsOutOfAutoSubscribe);
}

// Decision tasks: an external agent task authored with
//
//     <zeebe:property name="io.nanobpm.agentTask.protocol" value="decide" />
//
// is answered by a `protocol: decide` worker (one `nano-coder --decide -` run,
// decide.mjs). Under `--auto` a decide worker serves ONLY these tasks and every
// other worker skips them, so neither runs the other's jobs.
const AGENT_TASK_PROTOCOL_PROP = `${AGENT_TASK_NS}.protocol`;

// True when `body` (a service task's inner XML) declares the decide protocol.
function serviceTaskIsDecision(body) {
  const src = String(body || '');
  if (!src.includes(AGENT_TASK_PROTOCOL_PROP)) return false;
  const propRe = /<(?:\w+:)?property(?=[\s/>])([^>]*?)\/?>/g;
  let m;
  while ((m = propRe.exec(src)) !== null) {
    if (readXmlAttr(m[1], 'name') !== AGENT_TASK_PROTOCOL_PROP) continue;
    if (readXmlAttr(m[1], 'value') === 'decide') return true;
  }
  return false;
}

// The set of service-task element ids in `xml` marked as decision tasks.
function decisionTaskElementIds(xml) {
  return serviceTaskElementIds(xml, AGENT_TASK_PROTOCOL_PROP, serviceTaskIsDecision);
}

// Scan one deployed BPMN document for its `--auto`-eligible *agent* task-definition
// leaves: the subset of `@nanobpm/agentic` `demand.scanTaskDefinitions(xml)` leaves
// that carry the single-convention external-agent marker (issue #235) — preferring
// a package-supplied `leaf.external` flag, falling back to the local
// `externalAgentElementIds` scan — MINUS any leaf that opts out via
// `io.nanobpm.agentTask.autoSubscribe="false"`. Returns `{ taskType, process }`
// leaves in first-occurrence order. The published `scanTaskDefinitions` is INJECTED
// so this stays a pure, synchronous function; `readDeployedAgentJobTypes` supplies
// the real one from the lazily-imported demand surface (`agentic.mjs`).
// `protocol` (the worker's harness protocol), when given, keeps only the leaves
// that worker can run: decision tasks for `decide`, every other task otherwise.
function scanAgentTaskLeaves(xml, scanTaskDefinitions, { protocol } = {}) {
  if (typeof scanTaskDefinitions !== 'function') {
    throw new TypeError(
      'scanAgentTaskLeaves: `scanTaskDefinitions` must be an injected function ' +
        `(got ${typeof scanTaskDefinitions}); pass demand.scanTaskDefinitions from ./agentic.mjs`
    );
  }
  const src = String(xml || '');
  const externalIds = externalAgentElementIds(src);
  const optedOutIds = autoSubscribeOptOutElementIds(src);
  const decisionIds = protocol === undefined ? null : decisionTaskElementIds(src);
  return scanTaskDefinitions(src)
    // A package-supplied boolean `leaf.external` is AUTHORITATIVE: `false` is not
    // the same as absent — it explicitly classifies the leaf as non-external, so
    // it must exclude the leaf even when the local marker scan sees the marker.
    // Fall back to the local `externalAgentElementIds` scan ONLY when the package
    // does not supply a boolean flag.
    .filter((leaf) =>
      typeof leaf.external === 'boolean' ? leaf.external : externalIds.has(leaf.elementId))
    .filter((leaf) => !optedOutIds.has(leaf.elementId))
    .filter((leaf) => decisionIds === null || decisionIds.has(leaf.elementId) === (protocol === 'decide'))
    .map((leaf) => ({ taskType: leaf.taskType, process: leaf.process }));
}

// Read the distinct deployed *agent* job types through a demand C8RestReader
// seam: enumerate the deployed definitions, fetch each one's BPMN XML, scan the
// agent leaves, and return the distinct job types in first-occurrence order. An
// optional `scope` narrows to one app/network — kept only when the leaf's
// `bpmn:process` id equals or is prefixed by the scope string.
async function readDeployedAgentJobTypes(reader, { scope = '', protocol, concurrency = DEFAULT_XML_FETCH_CONCURRENCY, signal, onPartial, collected } = {}) {
  const { demand } = await import('./agentic.mjs');
  const keys = await reader.searchProcessDefinitionKeys(signal);
  // Issue #445: fetch with bounded concurrency and keep partial progress — one
  // failed fetch no longer throws away every other definition (the disk XML cache
  // behind the default reader keeps what was fetched for the next pass too).
  // `collected` (optional) receives each XML as it lands, so a caller whose
  // deadline expires mid-crawl can still use what completed (PR #450 review).
  if (collected) collected.total = keys.length;
  const settled = await mapSettledBounded(keys, concurrency, async (key) => {
    const xml = await reader.getProcessDefinitionXml(key, signal);
    if (collected) collected.xmls.push(xml);
    return xml;
  }, { signal });
  const failed = settled.filter((r) => r.status === 'rejected');
  if (failed.length > 0 && failed.length === settled.length) throw failed[0].reason;
  if (failed.length > 0 && typeof onPartial === 'function') {
    onPartial({ failed: failed.length, total: keys.length, error: failed[0].reason });
  }
  return agentJobTypesFromXmls(settled.filter((r) => r.status === 'fulfilled').map((r) => r.value), { scope, protocol, demand });
}

// Distinct agent job types (first-occurrence order) across BPMN XML documents.
function agentJobTypesFromXmls(xmls, { scope = '', protocol, demand }) {
  const seen = new Set();
  const out = [];
  for (const xml of xmls) {
    for (const leaf of scanAgentTaskLeaves(xml, demand.scanTaskDefinitions, { protocol })) {
      if (scope && !(leaf.process === scope || leaf.process.startsWith(scope))) continue;
      if (seen.has(leaf.taskType)) continue;
      seen.add(leaf.taskType);
      out.push(leaf.taskType);
    }
  }
  return out;
}

// Single source of truth for auth headers on hand-rolled engine REST requests
// (issue #315). Precedence:
//   1. Explicit ready-made `authHeaders` map (or per-call resolver function)
//   2. Bare REST bearer `token` (e.g. `restConfig.token` / `NANO_REST_TOKEN`)
//   3. The activating SDK client's `camunda.getAuthHeaders()`, resolved PER CALL
//      (so rotating OAuth tokens refresh and basic-auth / none profiles work
//      identically to the SDK's own job-activation calls).
//
// Returns a per-call async resolver `() => Promise<Record<string, string> | undefined>`
// when auth is configured (or `undefined` when no auth source is present). Guarded
// so an older/atypical SDK client degrades cleanly to unauthenticated rather than
// throwing.
//
// Same-origin gate (PR #316 review): when a `targetUrl` is supplied, the
// IMPLICIT SDK credentials (step 3) are only forwarded when `targetUrl` is
// same-origin as the SDK client's own `getConfig().restAddress`. An operator
// override (NANO_REST_URL / NANO_BASE_URL / cfg.nanoUrl) pointing at another
// host therefore never receives the profile's Basic password / OAuth token;
// explicit destination credentials (steps 1-2) still apply cross-origin. Fails
// closed: an unreadable/absent restAddress forwards nothing.
function sdkCredentialsAllowedFor(camunda, targetUrl) {
  if (targetUrl === undefined || targetUrl === null) return true;
  if (!camunda || typeof camunda.getConfig !== 'function') return false;
  try {
    const restAddress = camunda.getConfig()?.restAddress;
    return typeof restAddress === 'string' && sameOrigin(String(targetUrl), restAddress);
  } catch {
    return false;
  }
}

// The profile's NANOBPM_API_TOKEN is a profile credential too: when a profile
// restAddress is known, only send it same-origin (an override to another host
// must not receive it). With no known profile address (standalone discovery)
// there is nothing to compare, so it is allowed.
function profileTokenAllowedFor(camunda, targetUrl) {
  if (targetUrl === undefined || targetUrl === null) return true;
  let restAddress;
  try {
    restAddress = camunda && typeof camunda.getConfig === 'function' ? camunda.getConfig()?.restAddress : undefined;
  } catch {
    return false;
  }
  if (typeof restAddress !== 'string' || !restAddress.trim()) return true;
  return sameOrigin(String(targetUrl), restAddress);
}

function createEngineAuthResolver({ camunda, token, authHeaders, targetUrl } = {}) {
  if (typeof authHeaders === 'function') {
    return async () => {
      try {
        const h = await authHeaders();
        return h && typeof h === 'object' ? h : undefined;
      } catch {
        return undefined;
      }
    };
  }
  if (authHeaders && typeof authHeaders === 'object') {
    const fixed = { ...authHeaders };
    return async () => fixed;
  }
  if (token) {
    const fixed = { Authorization: `Bearer ${token}` };
    return async () => fixed;
  }
  if (camunda && typeof camunda.getAuthHeaders === 'function' && sdkCredentialsAllowedFor(camunda, targetUrl)) {
    return async () => {
      try {
        const h = await camunda.getAuthHeaders();
        return h && typeof h === 'object' ? h : undefined;
      } catch {
        return undefined;
      }
    };
  }
  return undefined;
}

/**
 * Issue #463: the single precedence for engine REST/WS credentials on a target
 * already proven to be the engine origin: caller `authHeaders` > explicit
 * `NANO_REST_TOKEN` > profile (SDK) Authorization > `NANOBPM_API_TOKEN` >
 * the implicit same-origin agentic channel secret (last: it is a channel
 * identity, so it must never shadow a real API credential).
 */
async function resolveEngineRestAuthHeaders({ camunda, authHeaders, env = process.env, targetUrl } = {}) {
  const hasAuthz = (h) => !!h && typeof h === 'object' && Object.keys(h).some((k) => k.toLowerCase() === 'authorization');
  if (authHeaders) {
    const r = createEngineAuthResolver({ authHeaders });
    return r ? await r() : undefined;
  }
  const explicit = typeof env.NANO_REST_TOKEN === 'string' ? env.NANO_REST_TOKEN.trim() : '';
  if (explicit) return { Authorization: `Bearer ${explicit}` };
  const profile = createEngineAuthResolver({ camunda, targetUrl });
  let h = profile ? await profile() : undefined;
  if (hasAuthz(h)) return h;
  const apiToken = profileTokenAllowedFor(camunda, targetUrl) && typeof env.NANOBPM_API_TOKEN === 'string' ? env.NANOBPM_API_TOKEN.trim() : '';
  const fallback = apiToken || (resolveBrokerRestConfig(env, { baseUrl: targetUrl }).token || '');
  if (fallback) h = { ...(h && typeof h === 'object' ? h : {}), Authorization: `Bearer ${fallback}` };
  return h && typeof h === 'object' && Object.keys(h).length > 0 ? h : undefined;
}

// ── Transient engine-fetch retry (issue #323) ──────────────────────────────
// Hand-rolled (non-activation) engine REST fetches open a fresh TLS connection
// after an idle gap; a relay ingress (e.g. Tailscale Funnel) intermittently
// resets new handshakes. Retry those transient connection errors and
// 429/502/503/504 with jittered exponential backoff. 4xx (incl. 401/403) is
// never retried. The caller's `signal` (its whole-read timeout) stays the outer
// bound: an aborted signal stops retrying immediately.
const TRANSIENT_FETCH_CODES = new Set([
  'ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT', 'EPIPE', 'UND_ERR_SOCKET',
  'UND_ERR_CONNECT_TIMEOUT', 'EAI_AGAIN', 'ENETUNREACH', 'EHOSTUNREACH',
]);
const TRANSIENT_FETCH_STATUSES = new Set([429, 502, 503, 504]);
const ENGINE_FETCH_RETRY_DEFAULTS = { attempts: 4, baseMs: 250, maxMs: 4000 };

// Walk a bounded `cause` chain and return the first `{ code, message }` found
// below the top-level error (the top `fetch failed` message hides the reason).
function fetchErrorCause(err) {
  let cur = err && err.cause;
  for (let i = 0; cur && i < 5; i++, cur = cur.cause) {
    const code = cur.code ? String(cur.code) : '';
    const message = cur.message ? String(cur.message) : '';
    if (code || message) return { code, message };
  }
  return null;
}

// `fetch failed` → `fetch failed (ECONNRESET: Client network socket …)`.
function describeFetchError(err) {
  const base = err && err.message ? String(err.message) : String(err);
  const c = fetchErrorCause(err);
  if (!c) return base;
  const detail = [c.code, c.message].filter(Boolean).join(': ');
  if (!detail || base.includes(detail)) return base;
  return `${base} (${detail})`;
}

function isTransientFetchError(err) {
  if (!err || (err.name === 'AbortError')) return false;
  if (err.code && TRANSIENT_FETCH_CODES.has(String(err.code))) return true;
  let cur = err.cause;
  for (let i = 0; cur && i < 5; i++, cur = cur.cause) {
    if (cur.code && TRANSIENT_FETCH_CODES.has(String(cur.code))) return true;
    if (/before secure TLS connection was established|socket hang up/i.test(String(cur.message || ''))) return true;
  }
  return false;
}

function engineRetryDelayMs(attempt, { baseMs, maxMs }, random = Math.random) {
  const exp = Math.min(maxMs, baseMs * 2 ** attempt);
  return Math.round(exp / 2 + random() * (exp / 2));
}

function abortableSleep(ms, signal) {
  return new Promise((resolve) => {
    if (signal && signal.aborted) return resolve();
    let onAbort;
    const t = setTimeout(() => { if (signal) signal.removeEventListener('abort', onAbort); resolve(); }, ms);
    if (signal) {
      onAbort = () => { clearTimeout(t); resolve(); };
      signal.addEventListener('abort', onAbort, { once: true });
    }
  });
}

// Wrap a fetch so transient failures are retried. On final failure the thrown
// error's message carries the cause code/message (`describeFetchError`).
function withTransientFetchRetry(fetchImpl, opts = {}) {
  const baseFetch = typeof fetchImpl === 'function' ? fetchImpl : ((input, init) => globalThis.fetch(input, init));
  const cfg = { ...ENGINE_FETCH_RETRY_DEFAULTS, ...opts };
  const sleep = typeof opts.sleep === 'function' ? opts.sleep : abortableSleep;
  return async (input, init = {}) => {
    const signal = init && init.signal;
    for (let attempt = 0; ; attempt++) {
      // Never start a RETRY once the caller has aborted (e.g. the `--auto` read
      // deadline fired during a backoff sleep) — no orphan background attempts.
      // The first attempt still goes to the underlying fetch, which owns its
      // own aborted-signal semantics.
      if (attempt > 0 && signal && signal.aborted) throw signal.reason instanceof Error ? signal.reason : new Error('engine fetch aborted');
      const last = attempt >= cfg.attempts - 1;
      let res;
      try {
        res = await baseFetch(input, init);
      } catch (err) {
        if (last || (signal && signal.aborted) || !isTransientFetchError(err)) {
          const msg = describeFetchError(err);
          if (err && typeof err === 'object' && msg !== err.message) {
            try { err.message = msg; } catch { /* frozen */ }
            if (err.message !== msg) throw new Error(msg, { cause: err });
          }
          throw err;
        }
        if (typeof opts.onRetry === 'function') opts.onRetry({ attempt: attempt + 1, reason: describeFetchError(err) });
        await sleep(engineRetryDelayMs(attempt, cfg), signal);
        continue;
      }
      if (!last && res && TRANSIENT_FETCH_STATUSES.has(res.status) && !(signal && signal.aborted)) {
        try { if (res.body && typeof res.body.cancel === 'function') await res.body.cancel(); } catch { /* best effort */ }
        if (typeof opts.onRetry === 'function') opts.onRetry({ attempt: attempt + 1, reason: `HTTP ${res.status}` });
        await sleep(engineRetryDelayMs(attempt, cfg), signal);
        continue;
      }
      return res;
    }
  };
}

// Wrap a `fetch` implementation so every outgoing engine REST request receives
// per-call auth headers from `createEngineAuthResolver` (issue #315). Used by
// `defaultC8RestReader` (so `@nanobpm/agentic`'s `httpC8RestReader` — which
// only natively accepts a static bearer `token` — sends basic-auth / OAuth /
// rotating SDK headers on both `POST /process-definitions/search` and
// `GET /process-definitions/{key}/xml`). Caller-supplied headers are preserved
// while auth headers from the resolver are merged in (avoiding duplicate
// case-variant `authorization` / `Authorization` keys).
function withEngineAuthFetch(fetchImpl, authOpts) {
  // Transient connection errors / 429/502/503/504 are retried (issue #323).
  const baseFetch = withTransientFetchRetry(fetchImpl, (authOpts && authOpts.retry) || {});
  const resolveAuth = createEngineAuthResolver(authOpts);
  if (!resolveAuth) return baseFetch;
  return async (input, init = {}) => {
    // Race auth resolution against the caller's abort signal (PR #316 review):
    // a stalled SDK credential refresh (e.g. a hung OAuth token endpoint) must
    // not outlive the fetch's own timeout — otherwise an optional, time-boxed
    // caller like hub discovery (`fetchTimeoutMs`) stays pending on the auth
    // promise even after its AbortController fires, wedging worker startup.
    // On abort we proceed WITHOUT auth headers (matching the resolver's own
    // fail-open catch) so the request still honours its deadline. The loser is
    // listener-cleaned and .catch()-swallowed so a late-settling auth promise
    // never leaks a listener or an unhandled rejection.
    const signal = init && init.signal;
    let auth;
    if (signal) {
      if (signal.aborted) return baseFetch(input, init);
      let onAbort;
      const aborted = new Promise((resolve) => {
        onAbort = () => resolve(undefined);
        signal.addEventListener('abort', onAbort, { once: true });
      });
      const settling = resolveAuth().catch(() => undefined);
      auth = await Promise.race([settling, aborted]);
      signal.removeEventListener('abort', onAbort);
      settling.catch(() => {});
    } else {
      auth = await resolveAuth();
    }
    if (!auth || Object.keys(auth).length === 0) return baseFetch(input, init);
    const merged = {};
    if (init.headers) {
      // Tuple arrays first: arrays also have `forEach`, which would otherwise
      // write numeric keys (`0`, `1`, …) and drop the caller's headers.
      if (Array.isArray(init.headers)) {
        for (const [k, v] of init.headers) merged[k] = v;
      } else if (typeof init.headers.forEach === 'function') {
        init.headers.forEach((v, k) => { merged[k] = v; });
      } else if (typeof init.headers === 'object') {
        Object.assign(merged, init.headers);
      }
    }
    const authLowerKeys = new Set(Object.keys(auth).map((k) => k.toLowerCase()));
    for (const k of Object.keys(merged)) {
      if (authLowerKeys.has(k.toLowerCase())) delete merged[k];
    }
    Object.assign(merged, auth);
    return baseFetch(input, { ...init, headers: merged });
  };
}

// Detect a 401/403 authentication/authorization failure from an engine REST
// error (e.g. `C8 REST process-definitions/search failed: 401 Unauthorized` or
// `HTTP 403 ...`). Used to surface a loud, distinct auth-misconfigured warning
// on reconcile / `--auto` initial read instead of a generic transient skip
// (issue #315).
function isEngineAuthError(err) {
  const msg = String(err && err.message ? err.message : err || '');
  return /\b(?:401|403)\b/.test(msg);
}

// Build the live C8 v2 REST reader from the broker REST config. `httpC8RestReader`
// appends `/process-definitions/...` to its `restAddress`, and the C8 v2 API is
// mounted under `/v2` on the broker (same base the linked-resource fetch uses),
// so the reader's address is `<baseUrl>/v2`. Auth headers are injected per call
// via `withEngineAuthFetch` (using the same `createEngineAuthResolver` source as
// the engine client and linked-resource fetch — covering basic auth, OAuth, bare
// bearer token, and unauthenticated local clusters, issue #315). The demand
// module is imported lazily through the single agentic surface (`agentic.mjs`)
// so the whole agentic module graph only loads when `--auto` is actually used.
//
// Cancellation: `httpC8RestReader` does not thread an AbortSignal, so the
// reader's methods accept an optional trailing `signal` which is carried to the
// (retrying) fetch through an AsyncLocalStorage scope — merged with any
// reader-wide `signal` option. An aborted read therefore stops retrying instead
// of running its backoff schedule in the background (PR #324 review).
const readerSignalScope = new AsyncLocalStorage();
function combineSignals(...signals) {
  const live = signals.filter(Boolean);
  if (live.length <= 1) return live[0];
  return AbortSignal.any(live);
}
// Root of the host-shared on-disk BPMN XML cache (issue #445); `null` when
// disabled with NANO_XML_CACHE=off.
function defaultXmlCacheRoot(env = process.env) {
  if (/^(?:0|off|false|no)$/i.test(String(env.NANO_XML_CACHE || '').trim())) return null;
  return join(getStateHome(), 'xml-cache');
}

// Wrap a raw reader with the disk XML cache for `engineUrl` (issue #445), or
// return it unchanged when `xmlCacheRoot` is falsy.
function withXmlCacheRoot(reader, xmlCacheRoot, engineUrl) {
  if (!xmlCacheRoot) return reader;
  return withDiskXmlCache(reader, createDiskXmlCache(xmlCacheDirFor(xmlCacheRoot, engineUrl)));
}

async function defaultC8RestReader(restConfig, { camunda, authHeaders, fetchImpl, signal, xmlCacheRoot } = {}) {
  const { demand } = await import('./agentic.mjs');
  const base = String(restConfig?.baseUrl || DEFAULT_NANO_URL).replace(/\/+$/, '');
  const authedFetch = withEngineAuthFetch(fetchImpl, {
    camunda,
    token: restConfig?.token,
    authHeaders,
    targetUrl: base,
  });
  const scopedFetch = (input, init = {}) => {
    const s = combineSignals(init && init.signal, signal, readerSignalScope.getStore());
    return authedFetch(input, s ? { ...init, signal: s } : init);
  };
  const inner = demand.httpC8RestReader({
    restAddress: `${base}/v2`,
    fetch: scopedFetch,
  });
  return withXmlCacheRoot({
    searchProcessDefinitionKeys: (callSignal) =>
      readerSignalScope.run(callSignal, () => inner.searchProcessDefinitionKeys()),
    getProcessDefinitionXml: (key, callSignal) =>
      readerSignalScope.run(callSignal, () => inner.getProcessDefinitionXml(key)),
  }, xmlCacheRoot, `${base}/v2`);
}

// Resolve the desired job-type set for `--auto`: all deployed agent job types
// read from the engine, optionally scoped to one process-id/prefix. A test may
// inject an in-memory `readerFactory` to drive it without a live engine. The
// whole read is time-bounded (`timeoutMs`, 0 disables) and a timeout rejects
// with a clear error, so a stalled engine read settles the awaited promise
// (KEEP the running set) instead of wedging the reconcile — and, via shutdown's
// `await inFlightReconcile`, wedging `Ctrl-C`/SIGTERM.
async function resolveAutoJobTypes({ restConfig, camunda, authHeaders, fetchImpl, scope = '', protocol, readerFactory, timeoutMs = AUTO_ENGINE_READ_TIMEOUT_MS, xmlCacheRoot, onPartial } = {}) {
  // Abort the read itself on timeout (not just stop awaiting it), so the
  // retrying fetch never keeps attempting in the background past the deadline
  // and overlaps the next crawl (PR #324 review).
  const controller = new AbortController();
  const collected = { xmls: [], total: 0 };
  const read = (async () => {
    const reader = readerFactory
      ? await readerFactory({ signal: controller.signal })
      : await defaultC8RestReader(restConfig, { camunda, authHeaders, fetchImpl, signal: controller.signal, xmlCacheRoot });
    return readDeployedAgentJobTypes(reader, { scope, protocol, signal: controller.signal, onPartial, collected });
  })();
  if (!(timeoutMs > 0)) return read;
  read.catch(() => {}); // a post-timeout abort rejection is expected, not unhandled
  let timer;
  const timeout = new Promise((_resolve, reject) => {
    timer = setTimeout(() => {
      const err = new Error(`engine read timed out after ${timeoutMs}ms`);
      controller.abort(err);
      reject(err);
    }, timeoutMs);
  });
  try {
    return await Promise.race([read, timeout]);
  } catch (err) {
    // Deadline hit mid-crawl: keep the definitions that DID land (a cold cache
    // over a slow link can need minutes) instead of discarding them; the rest
    // were aborted above and the reconcile fetches them (PR #450 review).
    if (!controller.signal.aborted || collected.xmls.length === 0) throw err;
    const { demand } = await import('./agentic.mjs');
    if (typeof onPartial === 'function') {
      onPartial({ failed: collected.total - collected.xmls.length, total: collected.total, error: err });
    }
    return agentJobTypesFromXmls(collected.xmls, { scope, protocol, demand });
  } finally {
    clearTimeout(timer);
  }
}

// Lazily load the bundled, Effect-backed single-owner supervisor runtime
// (`supervisor.dist.js`, authored in TypeScript under `supervisor/src/` and
// esbuild-bundled with Effect tree-shaken in — see AGENTS.md "Supervisor
// runtime"). The import is deferred so the ~100 KB Effect surface only loads
// when the new activation runtime is actually used, and the raw-JS plugin stays
// importable with zero Effect cost on every other code path. The returned module
// exposes `makeSupervisor`, the port interfaces, and the tree-shaken Effect
// namespaces (`Effect`, `Duration`, `Fiber`, …) a JS caller needs to run it.
let _supervisorRuntime;
function loadSupervisorRuntime() {
  // Cache the in-flight Promise (not just the resolved module) so concurrent
  // callers racing before the first import settles share a single import()
  // instead of each kicking off a redundant one. Clear the cache on failure so
  // a later call can retry rather than being wedged on a rejected Promise.
  if (!_supervisorRuntime) {
    _supervisorRuntime = import('./supervisor.dist.js').catch((err) => {
      _supervisorRuntime = undefined;
      throw err;
    });
  }
  return _supervisorRuntime;
}

// Build the concrete single host-connection agentic endpoint (issue #160) the
// supervisor consumes as `deps.agenticEndpoint`. Composes the raw-JS wire client
// (`agentic-endpoint.mjs`, one multiplexed connection over `@nanobpm/agentic`
// `^0.11.0`'s `claim`/`release` families, consumed through this plugin's single
// import surface) with the supervisor bundle's `makeAgenticEndpoint` adapter,
// which lifts the plain client into the Effect `AgenticHandle`. This is the ONE
// place the ownership/presence/transcript wire is instantiated for the
// single-owner runtime. It is the eventual replacement for the per-worker
// `createWorkChannel` fan-out — where every `nano work` process opened its own
// socket for a single identity — but that per-worker flip is deferred, so
// `createWorkChannel` is still imported and used elsewhere in this file for now.
// The ~100 KB Effect surface loads lazily on the first `createAgenticEndpoint()`
// call (which awaits `loadSupervisorRuntime()`) — not at module load and not
// deferred to `endpoint.connect()` — so a plugin invocation that never runs an
// agentic connection never pays for it.
//
// @param {object} opts see `createRawEmitConnect` in `agentic-endpoint.mjs`
//   (`url`, `token`, `credential`, optional `remoteAdvertisement`, `logger`, …)
// @returns {Promise<import('./supervisor.dist.js').AgenticEndpoint>}
async function createAgenticEndpoint(opts) {
  const { makeAgenticEndpoint } = await loadSupervisorRuntime();
  const { createRawEmitConnect } = await import('./agentic-endpoint.mjs');
  const connect = await createRawEmitConnect(opts);
  return makeAgenticEndpoint(connect);
}

// Compose the monolith's real edges into the single-owner supervisor runtime's
// injected ports (issue #156) — the live-cut-over seam that turns the #154
// runtime interface into a runnable host owner. This is the ONE place the
// concrete `EngineClient`/`ReconcileReader`/`JobRunner`/`Logger` are assembled
// for the runtime, the direct analogue of `createAgenticEndpoint` for the
// ownership wire:
//
//   - engine          → `supervisor-engine.mjs` (direct `POST /v2/jobs/activation`
//                        + `PATCH /v2/jobs/{key}/timeout`), REPLACING the SDK job
//                        worker per the issue, base/auth derived from the SAME
//                        `resolveWorkerEngineBase` chain the reconcile read uses;
//   - reconcileReader → the existing `defaultC8RestReader` (a keep-alive,
//                        IPv4-first `httpC8RestReader`), whose shape already IS a
//                        `RawReconcileReader`;
//   - scan            → `demand.scanTaskDefinitions` via `scanAgentTaskLeaves`,
//                        the single agentic-leaf source of truth (no drift);
//   - logger          → `getLogger()`;
//   - runner          → the caller's raw `{ run(job): Promise<void> }` (the
//                        `runAgentJob`-owning-completion harness). REQUIRED to
//                        actually execute; a test injects a fake.
//
// Returns everything a JS caller needs to run `makeSupervisor` — the assembled
// `deps`, the seeded `registry` (so workers can be add/remove'd live), and the
// `makeSupervisor` + `Effect` handles from the bundle. NOTE (issue #172): the
// hot-path flip this seam unblocks is now DONE — `workAgent` runs
// `makeSupervisor(deps).run` as the single per-host owner, having retired the
// per-type SDK pollers, the process-wide `singleFlight`, the per-process reconcile
// crawl, and the per-job lock extender. Constructing deps stays side-effect-free
// (no socket opens, no activation) until the caller forks `supervisor.run`.
//
// @param {object} opts
// @param {{ run(job): Promise<void> }} opts.runner  raw job runner (required to run)
// @param {object} [opts.camunda]        SDK client, for base/auth derivation
// @param {{ baseUrl: string, token?: string }} [opts.restConfig]  explicit REST config (else derived)
// @param {Record<string,string>} [opts.authHeaders]  ready-made auth header map
// @param {string} [opts.worker]         worker id stamped on activations
// @param {Array<{id: string, types?: Iterable<string>, capacity?: number}>} [opts.workers]  registry seed
// @param {string} [opts.autoWorkerId]   worker whose types the reconcile loop rewrites
// @param {ReadonlyArray<string>} [opts.autoExtraTypes]  explicit `--job-type` extras unioned into every reconcile write (survive the auto rewrite). MUST be an array (the supervisor gates the union on `.length`); a bare `Iterable`/`Set` would be silently dropped.
// @param {import('./supervisor.dist.js').AgenticEndpoint} [opts.agenticEndpoint]  the ownership wire
// @param {object} [opts.agenticConfig]  reconnect backoff config
// @param {string} [opts.scope]          reconcile process-id scope narrowing
// @param {object} [opts.config]         partial SupervisorConfig overrides
// @param {{ searchProcessDefinitionKeys: Function, getProcessDefinitionXml: Function }} [opts.reconcileReader]  raw reconcile reader overriding the default keep-alive `defaultC8RestReader`
// @param {typeof fetch} [opts.fetchImpl] injected fetch (tests)
// @param {NodeJS.ProcessEnv} [opts.env]
// @returns {Promise<{ deps: object, registry: object, settle: { complete: Function, fail: Function }, makeSupervisor: Function, Effect: object, Fiber: object }>}
// Bind a settle seam to a SINGLE activation's lease token, captured from `job`
// in closure scope. A settlement is thereby fenced with the exact activation
// that ran — NOT a token re-read from a shared activeJobs map at settle time: a
// same-key reactivation can overwrite that entry while an interrupted runner is
// still unwinding, so a map lookup could fence the completion with the WRONG
// (newer) token and clobber the new activation — the very lease bypass this
// fence exists to prevent. `job.leaseToken` in the returned closures cannot drift.
// @param {{ complete: Function, fail: Function }} settle  the raw settle seam
// @param {{ jobKey: string, leaseToken?: string }} job    the activation whose lease fences the settlement
// @returns {{ complete: (variables:any)=>any, fail: (opts?:object)=>any }}
function bindJobSettle(settle, job) {
  return {
    complete: (variables) => settle.complete(job.jobKey, variables, job.leaseToken),
    fail: (opts2) => settle.fail(job.jobKey, { ...(opts2 || {}), leaseToken: job.leaseToken }),
  };
}
// #256 review: cap the per-key `settleInFlightByKey` entry Map. A same-key
// redelivery loop whose fenced settles never resolve could otherwise append
// unboundedly many live entries WITHIN the ghost TTL window (TTL GC only drops
// AGED entries). Evicting oldest-first when a key exceeds this cap keeps the map
// constant-space per key while retaining the newest live identity that governs
// protection — a generous headroom over the 1–2 realistic concurrent same-key
// activations (an interrupted older runner still settling while a newer one runs).
const MAX_SETTLE_IN_FLIGHT_PER_KEY = 16;

// #254 (PR #256 review): does a fenced-settle rejection mean the activation was
// DEFINITIVELY lost — the lock lapsed and the broker reclaimed the job, or the
// lease was superseded — leaving the engine still projecting the job `CREATED`
// and awaiting settlement? That is the ONLY case the settlement-pending ghost is
// meant to surface. Only the unambiguous ownership-loss signals count: a 409
// (reclaim / `JobLeaseMismatch`), a 404 (job gone), or the engine's "not
// activated" body. Everything TRANSIENT (a 5xx, a 429, a network blip, a timeout)
// or a deterministic client error (a 400 validation, a 401/403 auth failure) is
// NOT lease loss — those settles retry or fail deterministically, so marking them
// as `settlement-pending` would report a false 30-minute stuck window. Mirrors the
// supervisor runtime's `dispatch.isLeaseLostError` contract (regex on the message
// + a numeric 409/404 anywhere on the cause chain).
//
// #256 review: the STRUCTURED status is authoritative. The raw settle client stamps
// the message as `… HTTP <status> from <url><arbitrary response body>` (readErrorBody
// appends the ARBITRARY response body), so EITHER an engine-semantic phrase
// ("not activated"/lease mismatch) OR a generic ownership word ("not found",
// "reclaim") can appear in the body of a NON-loss response (e.g. a 500/400) and must
// NOT then be read as lease loss. So we parse every explicit HTTP status first: a
// 404/409 anywhere is lease loss; a message ownership phrase (strong OR weak) is
// trusted only when NO contradictory (non-404/409) status is present. A GENUINE
// engine lease loss is always stamped 404/409, so this veto only ever removes a
// phrase echoed inside some other status's body, never a real loss (#256 review).
const LEASE_LOST_STRONG_RE = /\bnot activated\b|joblease\s*mismatch|lease\s*mismatch/i;
const LEASE_LOST_WEAK_RE = /\bnot found\b|\breclaim/i;
// The AUTHORITATIVE transport status the raw settle client stamps: it formats the
// message as `<phase> <jobKey>: HTTP <n> from <url><arbitrary response body>`
// (supervisor-engine.mjs), so only an `HTTP <n> from` (or an SDK's `status code
// <n>`) is a real status — a bare `HTTP 409`/`status code 404` mentioned INSIDE the
// appended response body is not. The `from` anchor pins the HTTP alternative to the
// stamped transport prefix, and we read only the FIRST match (the transport status
// precedes the body) so body text can never override the real status (#256 review).
const HTTP_STATUS_RE = /\bHTTP\s+(\d{3})\s+from\b|status\s*code\s*(\d{3})\b/i;
function isLeaseLostSettleError(err) {
  if (err == null) return false;
  const msg = err instanceof Error ? err.message : String(err);
  // Parse the explicit status from the message (transport status only — see
  // HTTP_STATUS_RE) AND the cause chain, separating a definitive lease-loss status
  // (404/409) from a contradictory one. SDK rejections often carry the status as
  // `err.status`/`err.statusCode`/`err.response.status`/`err.response.statusCode`
  // or a NUMERIC `err.code` (a string code like `ECONNRESET` is NOT a status)
  // rather than in the message (all the nested shapes `describeSdkError` normalizes,
  // agent-instance.mjs); the cause walk is bounded so a cycle can't loop. The
  // STRUCTURED status (from the object / cause chain) is AUTHORITATIVE and is tracked
  // SEPARATELY from a status parsed out of the message text: readErrorBody appends the
  // arbitrary response body, and an SDK's own message may echo a `status code <n>`
  // that DISAGREES with its structured response, so a message-only status match must
  // stay SUBORDINATE to a contradictory structured status (#256 review).
  let msgLease = false;
  let msgOther = false;
  const m = HTTP_STATUS_RE.exec(msg);
  if (m) {
    const code = Number(m[1] ?? m[2]);
    if (code === 404 || code === 409) msgLease = true;
    else msgOther = true;
  }
  let structLease = false;
  let structOther = false;
  let e = err;
  for (let depth = 0; e != null && typeof e === 'object' && depth <= 4; depth += 1) {
    const s = e.status ?? e.statusCode ?? (e.response && (e.response.status ?? e.response.statusCode))
      ?? (typeof e.code === 'number' ? e.code : undefined);
    if (s === 409 || s === 404) structLease = true;
    else if (Number.isFinite(s)) structOther = true;
    e = e.cause;
  }
  // Structured status is AUTHORITATIVE: a definitive 404/409 on the object/cause chain
  // IS lease loss, and a contradictory (non-404/409) structured status vetoes
  // EVERYTHING below it — even a message that itself mentions `status code 404`, which
  // may merely be echoed from the arbitrary response body of a 5xx rejection (#256).
  if (structLease) return true;
  if (structOther) return false;
  // No structured status — fall back to the message-STAMPED transport status. The raw
  // settle client's authoritative status IS the `HTTP <n> from` stamp, so a 404/409
  // there is lease loss.
  if (msgLease) return true;
  // Message ownership phrases — engine-semantic (STRONG) or generic (WEAK) — are read
  // from the message, and readErrorBody appends the ARBITRARY response body to it, so
  // a NON-loss transport response (e.g. HTTP 500/400) whose body merely ECHOES
  // "not activated"/"lease mismatch"/"not found" is NOT a lease loss. A genuine engine
  // loss is always stamped 404/409 (handled above), so a contradictory (non-404/409)
  // message status vetoes EITHER phrase — removing only the false-ghost class.
  if (!msgOther && (LEASE_LOST_STRONG_RE.test(msg) || LEASE_LOST_WEAK_RE.test(msg))) return true;
  return false;
}

// #254 (PR #256 review): prune the per-key activation identity guard
// (`lastActivationByKey`) so it stays bounded no matter how settlements behave.
// A key whose fenced settle is still in flight (`settleInFlightByKey`, a Map of
// per-activation `id -> since`) is RETAINED past the soft size cap so an interrupted older
// runner's late settle can still find its identity and not resurrect a stale
// ghost. But that protection is itself TIME-BOUNDED — a settle that has hung past
// the ghost TTL (the production SDK settle path has no deadline, so a
// never-resolving `complete`/`fail` promise could otherwise pin its guard and its
// per-key counter forever) is treated as never-resolving, GC'd from
// `settleInFlightByKey`, and no longer protects its guard — AND a HARD ceiling
// (`hardMax`) evicts oldest-first REGARDLESS of protection, so even a flood of
// simultaneously-stuck settles can never grow the guard without bound. The
// `settleInFlightByKey` map is ALSO bounded on BOTH axes: per-KEY (`maxInFlightPerKey`)
// and total-KEYS (`maxKeys`, evicting oldest keys), so a stream of UNIQUE stuck keys
// can't grow it (or the per-prune scan cost) unbounded within the TTL either. The worst
// case is a bounded, self-expiring stale ghost (already capped + TTL'd elsewhere),
// never unbounded memory. Pure w.r.t. the two maps (mutated in place); `nowMs` is
// injected for deterministic tests.
function pruneActivationGuard(lastActivationByKey, settleInFlightByKey, opts = {}) {
  const nowMs = Number.isFinite(opts.nowMs) ? opts.nowMs : Date.now();
  const ttlMs = Number.isFinite(opts.ttlMs) ? opts.ttlMs : SETTLEMENT_PENDING_GHOST_TTL_MS;
  const maxGhosts = Number.isFinite(opts.maxGhosts) ? opts.maxGhosts : 64;
  const hardMax = Number.isFinite(opts.hardMax) ? opts.hardMax : maxGhosts * 4;
  const maxInFlightPerKey = Number.isFinite(opts.maxInFlightPerKey)
    ? opts.maxInFlightPerKey
    : MAX_SETTLE_IN_FLIGHT_PER_KEY;
  // Total-KEYS ceiling on settleInFlightByKey itself. Defaults to the guard's hard
  // ceiling so the settle map is bounded by the same absolute constant.
  const maxKeys = Number.isFinite(opts.maxKeys) ? opts.maxKeys : hardMax;
  const isProtected = (key) => {
    const entries = settleInFlightByKey.get(key);
    if (!entries) return false;
    // Retained while ANY non-expired activation is still in flight: a newer same-key
    // run's fresh `since` keeps the guard even after an older run's `since` ages out.
    for (const since of entries.values()) {
      if (nowMs - (since ?? nowMs) <= ttlMs) return true;
    }
    return false;
  };
  // GC never-resolving in-flight markers so settleInFlightByKey itself stays
  // bounded (a hung settle's clear() may never run). Drop aged per-activation
  // entries individually, cap the per-key count so a same-key redelivery loop
  // cannot accumulate unbounded live entries WITHIN the TTL window, then drop a
  // key once it has no entries left.
  for (const [key, entries] of settleInFlightByKey.entries()) {
    for (const [id, since] of entries) {
      if (nowMs - (since ?? nowMs) > ttlMs) entries.delete(id);
    }
    // Per-key cap: evict oldest-first (insertion order === id order ===
    // non-decreasing `since`), retaining the newest live identity that governs
    // protection (#256 review).
    while (entries.size > maxInFlightPerKey) {
      const oldest = entries.keys().next().value;
      entries.delete(oldest);
    }
    if (entries.size === 0) settleInFlightByKey.delete(key);
  }
  // Total-keys ceiling on settleInFlightByKey itself. The per-key cap above bounds
  // each key's entry count, but a stream of UNIQUE keys each with a never-resolving
  // settle would still grow the OUTER map until each key's TTL — so a flood of
  // distinct stuck keys could enlarge the map (and make every prune scan more
  // expensive) within the TTL window. Evict oldest-first (insertion order) so the
  // settle map is ABSOLUTELY bounded like lastActivationByKey. Defined behavior for
  // an evicted identity: its marks are dropped, so its later clearSettleInFlight(mark)
  // is a harmless no-op (entries absent) and its guard loses protection here — it
  // then falls to the TTL / soft-cap / hard-ceiling eviction below, the SAME graceful
  // degradation as a TTL-expired settle. Worst case a bounded self-expiring stale
  // ghost, never unbounded memory (#256 review).
  if (settleInFlightByKey.size > maxKeys) {
    for (const key of [...settleInFlightByKey.keys()]) {
      if (settleInFlightByKey.size <= maxKeys) break;
      settleInFlightByKey.delete(key);
    }
  }
  // 1) TTL: drop aged, unprotected identity entries.
  for (const [key, v] of lastActivationByKey.entries()) {
    if (nowMs - (v.at ?? nowMs) > ttlMs && !isProtected(key)) lastActivationByKey.delete(key);
  }
  // 2) Soft size cap: evict oldest-first, retaining a live settle's guard.
  if (lastActivationByKey.size > maxGhosts) {
    for (const key of [...lastActivationByKey.keys()]) {
      if (lastActivationByKey.size <= maxGhosts) break;
      if (isProtected(key)) continue;
      lastActivationByKey.delete(key);
    }
  }
  // 3) Hard ceiling: protected keys alone can never grow past this — evict
  //    oldest-first regardless so the guard is ABSOLUTELY bounded.
  if (lastActivationByKey.size > hardMax) {
    for (const key of [...lastActivationByKey.keys()]) {
      if (lastActivationByKey.size <= hardMax) break;
      lastActivationByKey.delete(key);
    }
  }
}

// #254: wrap a job's fenced settle seam so a settle FAILURE that means the
// activation's lease was DEFINITIVELY lost (see isLeaseLostSettleError) — the
// fenced `complete`/`fail` was rejected with a 409 reclaim / 404 / "not activated"
// while the engine still projects the job `CREATED` — is recorded as
// `settlement-pending` for `supervisor status` BEFORE the error is re-thrown
// unchanged. A transient (5xx/429/network) or deterministic (validation/auth)
// settle failure is NOT recorded: those do not establish a stuck settlement, so
// marking them would surface a false stuck window. Purely observational: it never
// swallows the rejection or alters the settle outcome, so the runtime's dispatch
// handles the failed settle exactly as before. `onPending(job, phase)` is the
// recorder; `phase` is 'complete' or 'fail' (which settle call was stuck), and a
// throw from the recorder itself is swallowed so a marker write can never mask the
// real error. Retention of the activation identity guard across an interrupted
// runner's late settle is owned by the RUNNER lifecycle (markSettleInFlight from
// runner start to its finally), not this wrapper — so the guard is protected for
// the whole runner, including the awaits BEFORE the settle promise begins.
// @param {{ complete: Function, fail: Function }} settleJob  the per-activation settle seam (see bindJobSettle)
// @param {{ jobKey: string, type?: string, leaseToken?: string }} job  the activation being settled
// @param {(job: object, phase: 'complete'|'fail') => void} onPending  records the stuck settlement
// @returns {{ complete: Function, fail: Function }}
function withSettlementPendingMarker(settleJob, job, onPending) {
  const mark = (phase) => {
    try { if (typeof onPending === 'function') onPending(job, phase); } catch { /* advisory only */ }
  };
  const around = async (phase, call) => {
    try {
      return await call();
    } catch (err) {
      // Only a definitive lease-loss rejection is a stuck settlement (#256 review).
      if (isLeaseLostSettleError(err)) mark(phase);
      throw err;
    }
  };
  return {
    complete: (variables) => around('complete', () => settleJob.complete(variables)),
    fail: (opts2) => around('fail', () => settleJob.fail(opts2)),
  };
}

// #256 review: the SINGLE composition the runner hot path uses to build a job's
// fenced, settlement-pending-aware settle seam — `withSettlementPendingMarker`
// wrapping a `bindJobSettle`-fenced settler. Extracted so the exact production
// wiring (not a test-local reconstruction of it) is exercised by a test: removing
// or mis-wiring either layer here reddens `composeFencedSettleJob`'s coverage.
// @param {{ complete: Function, fail: Function }} settle  the raw per-key engine settle seam
// @param {{ jobKey: string, type?: string, leaseToken?: string }} job  the activation being settled
// @param {(job: object, phase: 'complete'|'fail') => void} onPending  records the stuck settlement
// @returns {{ complete: Function, fail: Function }}
function composeFencedSettleJob(settle, job, onPending) {
  return withSettlementPendingMarker(bindJobSettle(settle, job), job, onPending);
}

async function createSupervisorDeps(opts = {}) {
  const {
    runner,
    camunda,
    restConfig,
    authHeaders,
    worker,
    workers = [],
    autoWorkerId,
    autoExtraTypes,
    autoProtocol,
    agenticEndpoint,
    agenticConfig,
    scope = '',
    config,
    fetchImpl,
    env = process.env,
    // A plain JS thunk (Effect-free, monolith-supplied) fired ONCE when the
    // activation loop begins leasing — lifted below into the runtime's
    // `onFirstActivation` Effect. Used as the rolling-reload readiness handshake
    // (#253): stamping readiness only when the runtime is actually serving.
    onFirstActivation,
    // #467: plain JS `() => boolean` admission check run before every activation
    // poll/retry (the secret preflight); lifted into the runtime's `admitPoll`.
    admitPoll,
  } = opts;
  if (!runner || typeof runner.run !== 'function') {
    throw new TypeError('createSupervisorDeps: `runner` must be a raw job runner `{ run(job): Promise<void> }`');
  }

  const rt = await loadSupervisorRuntime();
  const { demand } = await import('./agentic.mjs');
  const { createRawEngineClient } = await import('./supervisor-engine.mjs');
  // Base/auth: the single canonical worker-engine chain (explicit restConfig →
  // profile restAddress → localhost), ALWAYS run through the token same-origin
  // gate — even when a caller pins the base via `restConfig` — so token
  // derivation (env/config REST token, same-origin agentic fallback) is never
  // bypassed. An explicit `restConfig.token` still wins over the gate's derived
  // token; a caller passing only `{ baseUrl }` no longer silently skips auth.
  const gated = resolveBrokerRestConfig(env, {
    baseUrl:
      (restConfig && restConfig.baseUrl) ||
      (camunda ? resolveWorkerEngineBase(camunda, env) : undefined),
  });
  const rc = {
    baseUrl: gated.baseUrl,
    token: (restConfig && restConfig.token) || gated.token,
  };

  // Auth: single source of truth via `createEngineAuthResolver` (issue #315).
  // Precedence: explicit `authHeaders` → bare REST token (`rc.token`) → per-call
  // `camunda.getAuthHeaders()` (covering OAuth, basic auth, and rotating tokens).
  // Shared by BOTH `createRawEngineClient` AND `defaultC8RestReader` so the
  // reconcile reader never drops credentials behind basic/OAuth auth.
  const resolvedAuthHeaders = createEngineAuthResolver({ camunda, token: rc.token, authHeaders, targetUrl: rc.baseUrl });

  const rawEngine = createRawEngineClient({ baseUrl: rc.baseUrl, token: rc.token, authHeaders: resolvedAuthHeaders, worker, fetchImpl, camunda });
  const engine = rt.makeEngineClient(rawEngine);
  // `reconcileReader` (a raw `{ searchProcessDefinitionKeys, getProcessDefinitionXml }`)
  // may be injected to override the default keep-alive `httpC8RestReader` — the
  // caller may already hold one, and a test drives the crawl without a socket.
  const rawReader = opts.reconcileReader || (await defaultC8RestReader(rc, { camunda, authHeaders: resolvedAuthHeaders, fetchImpl, xmlCacheRoot: opts.xmlCacheRoot === undefined ? defaultXmlCacheRoot() : opts.xmlCacheRoot }));
  const reconcileReader = rt.makeReconcileReader(rawReader);
  const scan = (xml) => scanAgentTaskLeaves(xml, demand.scanTaskDefinitions, { protocol: autoProtocol });
  const logger = rt.asLogger(getLogger());

  const registry = await rt.Effect.runPromise(rt.makeRegistry());
  for (const w of workers) {
    await rt.Effect.runPromise(registry.add(w.id, w.types || [], w.capacity ?? 1));
  }

  const deps = rt.makeSupervisorDeps({
    engine,
    runner: rt.makeJobRunner(runner),
    registry,
    reconcileReader,
    scan,
    logger,
    autoWorkerId,
    autoExtraTypes,
    agenticEndpoint,
    agenticConfig,
    config: scope ? { ...config, scope } : config,
    // Lift the plain readiness thunk into an Effect the runtime runs on its own
    // fiber the instant it starts leasing (#253). Effect-free JS in, Effect out —
    // the same "monolith supplies plain JS, TS lifts it" seam as the other ports.
    onFirstActivation:
      typeof onFirstActivation === 'function' ? rt.Effect.sync(onFirstActivation) : undefined,
    admitPoll:
      typeof admitPoll === 'function' ? rt.Effect.sync(() => { try { return admitPoll() !== false; } catch { return true; } }) : undefined,
  });

  // The `settle` seam (issue #156, escalation answer (a)): the runner settles a
  // finished job through the SAME engine client the supervisor activates/extends
  // with — one base URL, one (rotating) auth resolver — so a `complete`/`fail`
  // can never drift from the activation's credentials. A plain `ActivatedJob`
  // carries no `job.complete()`/`job.fail()` (unlike the SDK job object), so the
  // supervisor path settles via these `{ complete, fail }` calls. This is the
  // direct analogue of returning `registry` for live worker add/remove: the
  // caller wires it into `runAgentJob`'s completion, replacing the SDK job object.
  // Route through the LIFTED `engine` port (not `rawEngine`) + `Effect.runPromise`
  // so a settle rejection surfaces as the normalized `SupervisorError` the rest of
  // the runtime uses (activate/extendLock), and any future port instrumentation
  // covers the settle path too.
  const settle = {
    complete: (jobKey, variables, leaseToken) => rt.Effect.runPromise(engine.complete(jobKey, variables, leaseToken)),
    fail: (jobKey, opts2) => rt.Effect.runPromise(engine.fail(jobKey, opts2)),
  };

  // Issue #320: a FRESH, lease-fenced ownership check for `fence-check` — the same
  // `extendLock` the heartbeat beats with (a SET to the recovery window, so it is
  // idempotent with the heartbeat), through the same authenticated engine client.
  // Only a definitive loss (`isLeaseLostError`) is `lost`; anything else (429/5xx/
  // network/auth) is `unknown` so the agent retries rather than abandoning.
  const fenceRecoveryWindowMs = config?.dispatch?.recoveryWindowMs ?? rt.defaultDispatchConfig.recoveryWindowMs;
  const FENCE_CHECK_ENGINE_TIMEOUT_MS = Number(opts.fenceCheckTimeoutMs) > 0 ? Number(opts.fenceCheckTimeoutMs) : 20_000; // < the fence-check client's 30s
  const checkLease = (job) =>
    rt.Effect.runPromise(
      engine.extendLock(job.jobKey, fenceRecoveryWindowMs, job.leaseToken).pipe(
        // Bound the renewal so a hung SDK call can't outlive the agent's check
        // (and pile up across retries): the timeout INTERRUPTS the effect, which
        // aborts the adapter's AbortSignal and cancels the SDK request.
        rt.Effect.timeout(FENCE_CHECK_ENGINE_TIMEOUT_MS),
        // A confirmed renewal counts toward the heartbeat's lapse window too, so a
        // fence-check that extended the lock can't be followed by a false `lapsed`.
        rt.Effect.tap(() => rt.recordExternalRenewal(job.jobKey, job.leaseToken)),
        rt.Effect.match({
          onSuccess: () => ({ state: 'held' }),
          onFailure: (err) =>
            rt.isLeaseLostError(err)
              ? { state: 'lost', reason: rt.leaseLostReason(err) }
              : { state: 'unknown', error: err?.message ?? String(err) },
        }),
      ),
    ).catch((err) => ({ state: 'unknown', error: err instanceof Error ? err.message : String(err) }));

  return { deps, registry, settle, checkLease, makeSupervisor: rt.makeSupervisor, Effect: rt.Effect, Fiber: rt.Fiber };
}

// Build the content endpoint. Per issue #63 / nano-bpm #759 the non-binary
// `/content` variant is deprecated for non-RPA types (Markdown → 406), so the
// worker always fetches `/content/binary`.
function resourceContentUrl(baseUrl, resourceKey) {
  const base = String(baseUrl || '').replace(/\/+$/, '');
  return `${base}/v2/resources/${encodeURIComponent(String(resourceKey))}/content/binary`;
}

// Fetch a linked resource's bytes and decode UTF-8. A non-2xx or network error
// is surfaced as a ProvisionError so the caller fails the job with a clear
// provisioning message (never runs an agent with a silently-empty prompt).
async function fetchLinkedResourceContent(resourceKey, opts = {}) {
  const { baseUrl, token, authHeaders, fetchImpl = fetch, timeoutMs = 15_000, retry } = opts;
  const retryingFetch = withTransientFetchRetry(fetchImpl, retry || {});
  const url = resourceContentUrl(baseUrl, resourceKey);
  const controller = new AbortController();
  const timer = timeoutMs > 0 ? setTimeout(() => controller.abort(), timeoutMs) : null;
  let res;
  try {
    const headers = { Accept: 'application/octet-stream' };
    // A ready-made auth-headers map (from the activating SDK client's
    // getAuthHeaders(), covering OAuth/basic/none) wins over a bare token. An
    // empty map means unauthenticated — deliberately no Authorization header.
    if (authHeaders && typeof authHeaders === 'object') Object.assign(headers, authHeaders);
    else if (token) headers.Authorization = `Bearer ${token}`;
    res = await retryingFetch(url, { method: 'GET', headers, signal: controller.signal });
  } catch (err) {
    throw new ProvisionError(`prompt resource ${resourceKey} fetch failed: ${describeFetchError(err)}`);
  } finally {
    if (timer) clearTimeout(timer);
  }
  if (!res || !res.ok) {
    const status = res ? res.status : '?';
    throw new ProvisionError(`prompt resource ${resourceKey} fetch failed: HTTP ${status} from ${url}`);
  }
  try {
    return await res.text();
  } catch (err) {
    throw new ProvisionError(`prompt resource ${resourceKey} decode failed: ${err && err.message ? err.message : String(err)}`);
  }
}

// Resolve the base prompt from a `linkName: prompt` linked resource, if the job
// declares one. Returns `{ basePrompt, resourceKey }` when a prompt resource is
// present and fetched, or null when no such entry exists (→ fall back to the
// header-baked task.prompt chain). Throws a ProvisionError when a declared
// prompt resource cannot be fetched — a provisioning failure, not a silent
// empty-prompt run.
async function resolveLinkedPrompt(customHeaders, opts = {}) {
  const { linkName = DEFAULT_PROMPT_LINK_NAME, baseUrl, token, authHeaders, fetchImpl, timeoutMs } = opts;
  const entry = pickLinkedResource(parseLinkedResources(customHeaders), linkName);
  if (!entry) return null;
  const resourceKey = entry.resourceKey;
  const basePrompt = await fetchLinkedResourceContent(resourceKey, { baseUrl, token, authHeaders, fetchImpl, timeoutMs });
  return { basePrompt, resourceKey, resourceType: entry.resourceType ?? null, linkName: String(linkName) };
}

// Normalize a client-configured REST address for use as a linked-resource fetch
// base. The SDK's restAddress may or may not already include the `/v2` API
// prefix (CAMUNDA_REST_ADDRESS accepts either); resourceContentUrl re-adds it,
// so strip a trailing `/v2` (and any trailing slashes) to avoid a double `/v2`.
function normalizeRestBase(addr) {
  return String(addr || '').replace(/\/+$/, '').replace(/\/v2$/i, '');
}

// The ONE place that answers "what engine base does this worker use?" — the
// single source of truth for the worker's engine-base precedence chain:
//
//   explicit override (NANO_REST_URL → NANO_BASE_URL → persisted cfg.nanoUrl)
//     → active c8ctl profile restAddress (the client that activates jobs)
//     → localhost default (DEFAULT_NANO_URL).
//
// Every worker engine reference derives from this (derivation over duplication):
// the `--auto` job-type read (resolveAutoRestConfig, injecting it into the
// resolveBrokerRestConfig token gate), the linked-prompt fetch
// (resolveLinkedPromptSource), the `supervisor status` engine column
// (workerEngine), and the agentic visibility channel base (resolveAgenticConfig).
// Before this existed the chain was hand-copied at each site and the agentic copy
// silently lost the profile fallback, so a profile-only remote worker degraded to
// its own localhost and never enrolled (jwulf/c8ctl-plugin-nano#107, sibling of
// #93/#99). Sharing this resolver fixes that by construction and removes the
// drift surface. The token same-origin gate stays in resolveBrokerRestConfig,
// never duplicated here.
function resolveWorkerEngineBase(camunda, env = process.env) {
  // readConfig() swallows parse/IO errors and returns {} — never throws.
  const cfg = readConfig() || {};
  const explicit = env.NANO_REST_URL || env.NANO_BASE_URL || cfg.nanoUrl;
  if (explicit) return normalizeRestBase(explicit);
  if (camunda && typeof camunda.getConfig === 'function') {
    try {
      const profileBase = normalizeRestBase(camunda.getConfig()?.restAddress);
      if (profileBase) return profileBase;
    } catch {
      // degrade to the localhost default below rather than throw
    }
  }
  return DEFAULT_NANO_URL;
}

// The engine authority reported in the supervisor activity marker's ENGINE
// column (#99): the base the worker actually POLLS JOBS from. The SDK job worker
// (`camunda.createJobWorker`) activates jobs against the client's OWN profile
// restAddress — which is NOT affected by the explicit NANO_REST_URL / NANO_BASE_URL
// / cfg.nanoUrl overrides that resolveWorkerEngineBase prefers for auxiliary REST
// reads (linked prompts, `--auto` reads, agentic channel). Reporting an override
// there would make the ENGINE column claim an engine the worker is not polling,
// violating supervisorEngineCell's "engine this worker polls jobs from" contract.
// So prefer the profile restAddress (the polling engine) and fall back to the
// canonical resolver only when the client exposes no usable base.
function resolveWorkerPollEngineBase(camunda, env = process.env) {
  if (camunda && typeof camunda.getConfig === 'function') {
    try {
      const profileBase = normalizeRestBase(camunda.getConfig()?.restAddress);
      if (profileBase) return profileBase;
    } catch {
      // degrade to the canonical resolver below rather than throw
    }
  }
  return resolveWorkerEngineBase(camunda, env);
}

// The base URL for a linked-prompt fetch. A linked-resource `resourceKey` is
// BROKER-LOCAL: it lives on the engine the SDK client activated this job against
// — the polling engine (its OWN profile restAddress). So the prompt fetch must
// target that same broker, NOT the NANO_BASE_URL / cfg.nanoUrl auxiliary-read
// overrides that resolveWorkerEngineBase prefers. Those overrides steer reads
// that are NOT broker-local; honoring them here makes the base drift from the
// activation broker so a broker-local resourceKey 404s ("prompt resource N fetch
// failed") even while job activation still succeeds. Precedence:
//
//   explicit NANO_REST_URL  (same-broker escape hatch, e.g. a caching proxy in
//                            front of the polling engine)
//     → polling engine base (resolveWorkerPollEngineBase → profile restAddress)
//     → localhost default.
//
// NANO_REST_URL is retained as an explicit escape hatch, but NANO_BASE_URL /
// cfg.nanoUrl are deliberately NOT — steering the prompt fetch to a different
// engine than the one that issued the broker-local resourceKey is the very bug
// this resolves.
function resolveLinkedPromptBase(camunda, env = process.env) {
  const explicit = env.NANO_REST_URL;
  if (explicit) return normalizeRestBase(explicit);
  return resolveWorkerPollEngineBase(camunda, env);
}

// Derive the linked-resource fetch base URL + auth headers from the SAME SDK
// client that activated the job. A linked-resource `resourceKey` is broker-local,
// so prompt content must be fetched from the broker this worker POLLS jobs from
// (the polling engine — its profile restAddress). The base comes from
// resolveLinkedPromptBase (explicit NANO_REST_URL escape hatch → polling engine
// base → localhost); it deliberately does NOT follow the NANO_BASE_URL /
// cfg.nanoUrl auxiliary-read overrides, since those would point the fetch at an
// engine that never issued this broker-local resourceKey (the cause of "prompt
// resource N fetch failed"). getAuthHeaders() is guarded so an older or atypical
// client runtime degrades to the legacy path rather than throw.
//
// The base URL is invariant for a worker's lifetime, so callers on the per-job
// hot path pass the once-at-startup `resolveLinkedPromptBase` result via
// `baseUrl` to skip the synchronous config.json read (existsSync + readFileSync)
// that this resolver would otherwise repeat on every job; only the auth headers
// (which the client may rotate) are resolved per call. When `baseUrl` is omitted
// it falls back to computing the base itself, so standalone callers and tests
// keep the single-argument behaviour.
//
// TODO: once c8ctl bumps @camunda8/orchestration-cluster-api to v10 (10.0.0-alpha
// exposes the typed camunda.getResourceContentBinary({resourceKey}) → Blob), drop
// this raw /content/binary fetch and call that method directly. The pinned ^9.1.0
// SDK only exposes the deprecated getResourceContent, which 406s for generic
// (Markdown) prompt resources — see camunda/orchestration-cluster-api-js.
async function resolveLinkedPromptSource(camunda, env = process.env, { baseUrl: preResolvedBase } = {}) {
  // The fetch base follows resolveLinkedPromptBase (explicit NANO_REST_URL escape
  // hatch → polling engine base → localhost) so it tracks the broker the job was
  // activated against — the resourceKey is broker-local. A caller-supplied
  // pre-resolved base (already normalized at worker startup) is reused verbatim to
  // avoid a per-job config.json read.
  const baseUrl = preResolvedBase ?? resolveLinkedPromptBase(camunda, env);
  const resolveAuth = createEngineAuthResolver({ camunda, token: env.NANO_REST_TOKEN, targetUrl: baseUrl });
  const authHeaders = resolveAuth ? await resolveAuth() : undefined;
  return { baseUrl, authHeaders };
}

// Memoize a resolver for ONE job activation: every name is read at most once,
// so all consumers within the job see one consistent credential snapshot.
// A fresh wrapper per job keeps rotation effective between jobs.
function snapshotSecretResolver(resolver) {
  if (!resolver || typeof resolver.resolve !== 'function') return resolver;
  const cache = new Map();
  const snap = Object.create(resolver);
  // #470 review: capture the secrets files AT activation, so a credential rotated or
  // removed before spawn is still collected for value-scrubbing an alias of it.
  snap.fileSnapshot = readSecretsFileMaps(resolver.filePath);
  snap.resolve = (name) => {
    if (!cache.has(name)) cache.set(name, resolver.resolve(name));
    return cache.get(name);
  };
  return snap;
}

// File-based secret resolver (issue #266): reads secrets from a `chmod 600`
// dotenv or JSON file on disk (freshly read per resolve so rotated secrets are
// picked up immediately without restarting workers).
function createFileSecretResolver(filePath, { logger = null } = {}) {
  const resolvedPath = expandHome(filePath || defaultSecretsFilePath());
  let warnedInsecure = false;
  let warnedParse = false;
  return {
    kind: `file:${resolvedPath}`,
    filePath: resolvedPath,
    resolve(name) {
      const { secrets, error, insecureMode } = readSecretsFile(resolvedPath);
      if (insecureMode && !warnedInsecure) {
        warnedInsecure = true;
        logger?.warn?.(`Secrets file ${resolvedPath} is readable by group/other — run \`chmod 600 "${resolvedPath}"\`.`);
      }
      if (error && !warnedParse) {
        warnedParse = true;
        logger?.warn?.(`Failed to read secrets file ${resolvedPath}: ${error}`);
      }
      const v = secrets[name];
      return v == null || v === '' ? undefined : v;
    },
  };
}

// Host secret resolver: checks `process.env[name]` first, then falls back to
// the durable operator secrets file (`<stateHome>/secrets.env`, issue #266)
// when present — so headless launchd/systemd workers resolve secrets without
// hand-editing the plist or relying on the macOS gh keyring. The fallback goes
// through the FILE resolver so a group/world-readable secrets file (or an
// unreadable one) surfaces the same once-only warning instead of being
// silently consumed; an explicit process.env value still wins and never
// touches the file.
function createHostSecretResolver({ logger = null } = {}) {
  const fileFallback = createFileSecretResolver(defaultSecretsFilePath(), { logger });
  return {
    kind: 'host',
    filePath: fileFallback.filePath,
    resolve(name) {
      const v = process.env[name];
      if (v != null && v !== '') return v;
      return fileFallback.resolve(name);
    },
  };
}

function makeSecretResolver(kind, { logger = null } = {}) {
  const raw = (kind || 'host').trim();
  const lower = raw.toLowerCase();
  if (lower === 'host' || lower === '') return createHostSecretResolver({ logger });
  if (lower === 'file') return createFileSecretResolver(defaultSecretsFilePath(), { logger });
  if (lower.startsWith('file:')) {
    const target = raw.slice(5).trim();
    if (!target) return null;
    return createFileSecretResolver(target, { logger });
  }
  return null; // unknown → caller reports a clear error
}

// Build an actionable missing-secret diagnostic message (issue #266). When
// GITHUB_TOKEN is missing, explains why (env empty, secrets file absent/missing
// key, and gh CLI keyring unavailable/expired) and gives a one-line fix.
function formatMissingSecretsMessage(missing, resolver, { ghAuthReason = null } = {}) {
  const base = `missing secret(s): ${missing.join(', ')} (resolver: ${resolver.kind})`;
  if (!missing.includes('GITHUB_TOKEN')) return base;
  const secretsPath = resolver.filePath || defaultSecretsFilePath();
  const fileExists = existsSync(secretsPath);
  const envEmpty = !process.env.GITHUB_TOKEN;
  const causes = [];
  if (resolver.kind === 'host' && envEmpty) causes.push('GITHUB_TOKEN env unset');
  causes.push(fileExists ? `${secretsPath} has no GITHUB_TOKEN` : `${secretsPath} not found`);
  causes.push(ghAuthReason || ghAuthLastReadFailure || 'gh auth token returned no token');
  return sanitizeJobErrorMessage(`${base} — ${causes.join('; ')}. Fix: run gh auth login as the worker's user (and make sure gh is on the supervisor's PATH: re-run c8ctl nano supervisor install from a login shell), or c8ctl nano supervisor secret set GITHUB_TOKEN, or put GITHUB_TOKEN=YOUR_PAT in ${secretsPath} (chmod 600).`);
}

// Issue #467: resolve the secrets a worker needs BEFORE leasing. GITHUB_TOKEN
// falls back to `gh auth token` (a forced async read — off the job path) like
// resolveJobSecrets. Returns { missing, reason } with a plain-words reason.
// `strict` (a Set) names secrets a job needs from env/secrets file ONLY (an
// explicit secretRef / authRef): they never take the gh fallback (#467 review).
async function checkWorkerSecrets(resolver, names, { refreshGh = () => refreshGhAuthTokenAsync({ force: true }), strict = new Set() } = {}) {
  const missing = [];
  let reason = '';
  for (const name of names) {
    if (resolver.resolve(name) !== undefined) continue;
    if (name === 'GITHUB_TOKEN' && !strict.has(name)) {
      let tok = null;
      try { tok = (await refreshGh())?.token || null; } catch { tok = null; }
      if (tok) continue;
      reason = ghAuthLastReadFailure || 'gh auth token returned no token';
    }
    missing.push(name);
  }
  return { missing, reason };
}

// Issue #467: the synchronous pre-activation counterpart of checkWorkerSecrets —
// resolver (env/secrets file) plus the CACHED gh token only (never a gh spawn on
// the activation path). Returns the missing names.
function quickCheckWorkerSecrets(resolver, names, { cachedGhToken = () => (ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache?.token || null), strict = new Set() } = {}) {
  const missing = [];
  for (const name of names) {
    if (resolver.resolve(name) !== undefined) continue;
    if (name === 'GITHUB_TOKEN' && !strict.has(name) && cachedGhToken()) continue;
    missing.push(name);
  }
  return missing;
}

// Issue #467: engine errorMessages must be short plain text — no angle brackets
// (a `<pat>` placeholder was observed alongside a rejected failJob) and bounded.
const JOB_ERROR_MESSAGE_MAX = 500;
function sanitizeJobErrorMessage(msg, max = JOB_ERROR_MESSAGE_MAX) {
  let s = String(msg ?? '').replace(/[<>]/g, '').replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, ' ');
  if (s.length > max) s = `${s.slice(0, Math.max(0, max - 1))}…`;
  return s;
}

// Issue #467: settle a provisioning failure so it is never silent. Sends a
// sanitized/bounded message; if the engine REJECTS that failJob, logs an error
// and retries once with a minimal fallback message (same retries — a yield), and
// if that is rejected too, logs an error naming the job as stuck until timeout.
async function failProvisioningJob(settleJob, { errorMessage, retries, retryBackOff } = {}, { logger = getLogger(), label = 'job', signal } = {}) {
  const opts = { errorMessage: sanitizeJobErrorMessage(errorMessage), retries };
  if (retryBackOff != null) opts.retryBackOff = retryBackOff;
  try {
    return await settleJob.fail(opts);
  } catch (err) {
    // An activation aborted (stop --force) while the first failJob was pending
    // must NOT submit the fallback: its decremented retries could incident a
    // last-retry job instead of leaving it for the stop path's yield.
    if (signal?.aborted) {
      logger.error(`${label}: failJob rejected (${sanitizeJobErrorMessage(err?.message || err, 300)}) after the activation was aborted — not retrying`);
      return undefined;
    }
    logger.error(`${label}: failJob rejected (${sanitizeJobErrorMessage(err?.message || err, 300)}) — retrying with a minimal message`);
    try {
      const fb = { errorMessage: 'provisioning failed (see worker log)', retries };
      if (retryBackOff != null) fb.retryBackOff = retryBackOff;
      return await settleJob.fail(fb);
    } catch (err2) {
      logger.error(`${label}: fallback failJob rejected too (${sanitizeJobErrorMessage(err2?.message || err2, 300)}) — the job stays activated until its timeout`);
      return undefined;
    }
  }
}

// Force a fresh `gh auth token` read, bypassing the TTL cache, and
// return the token (or null). Injectable into resolveJobSecrets so a default
// github gh-cache MISS re-reads at job-resolve time — catching a `gh auth login`
// the worker-lifetime refresh timer has not re-primed yet — instead of trusting
// provisionRepo's (non-universal) auth-failure recovery (Copilot review on #294).
// ASYNC (spawn, never spawnSync): resolveJobSecrets runs on the activated-job
// path after recordJobStart, so a SYNCHRONOUS `gh auth token` + scopes probe
// here would block the shared event loop (and the lock-extension heartbeat) for
// up to ~15s — the very hot-path stall the async refresh exists to prevent
// (Copilot review on #294). refreshGhAuthTokenAsync also defers to any refresh
// already in flight instead of starting a second concurrent read.
async function defaultForceRefreshGhAuthToken() {
  const r = await refreshGhAuthTokenAsync({ force: true });
  return (r && r.token) || null;
}

// Resolve the names a job needs (setup.secretRefs, plus the repo/PR credential
// when allowPr). Returns resolved values + a list of names that were missing so
// the caller can fail the job with a clear provisioning error. ASYNC: the
// gh-cache-miss force-refresh awaits a spawned (non-blocking) gh read, so the
// caller must `await` this (the workAgent job runner already is async).
// #470: every value a stripped credential name can carry into a harness — the
// worker env, the job's resolved secrets, the repo token and the durable
// secrets file — so the harness env can be scrubbed and sentinel-checked by VALUE.
// `secretsFile` may be a string or a list: the default file is ALWAYS read, plus the
// active resolver's custom `file:<path>` (#470 review), so an alias in either is caught.
export function readSecretsFileMaps(secretsFile = null) {
  const files = [...new Set([defaultSecretsFilePath(), ...(Array.isArray(secretsFile) ? secretsFile : [secretsFile])].filter((f) => typeof f === 'string' && f))];
  return files.map((f) => { try { return existsSync(f) ? parseSecretsFileContent(readFileSync(f, 'utf8')) : {}; } catch { return {}; } });
}

// `fileSnapshot` (#470 review): file maps captured at activation (snapshotSecretResolver),
// unioned with a fresh read so a rotation between activation and spawn can't drop a value.
export function credentialValuesFor(names, { resolved = {}, repoToken = null, env = process.env, secretsFile = null, fileSnapshot = [], extraValues = [] } = {}) {
  const out = new Set();
  // #470 review: activation-time values (pre-rotation cache/resolved/repo token) are
  // unioned in so a mid-setup rotation A→B can't drop A from scrubbing.
  for (const v of Array.isArray(extraValues) ? extraValues : []) if (typeof v === 'string' && v) out.add(v);
  const fileMaps = [...(Array.isArray(fileSnapshot) ? fileSnapshot : []), ...readSecretsFileMaps(secretsFile)];
  for (const n of names) for (const src of [env, resolved, ...fileMaps]) { const v = src?.[n]; if (typeof v === 'string' && v) out.add(v); }
  if (typeof repoToken === 'string' && repoToken) out.add(repoToken);
  // #470 review: the worker already knows the primed `gh auth token` cache value even
  // when this job has no repo token (repo-less / decide jobs) — include it, read-only
  // (never triggers a refresh), so an alias carrying it is still scrubbed.
  const cached = primedGhAuthTokenValue();
  if (cached) out.add(cached);
  return [...out];
}

async function resolveJobSecrets(resolver, envelope, { ghAuthToken = ghAuthTokenFromCli, forceRefreshGhAuthToken = defaultForceRefreshGhAuthToken } = {}) {
  const names = new Set();
  for (const n of envelope.setup?.secretRefs || []) if (n) names.add(n);
  const resolved = {};
  const missing = [];
  // #467 review: names that were given the gh-CLI fallback (a DEFAULT github
  // credential). Every other missing name is STRICT (env/secrets file only).
  const ghFallback = [];
  for (const name of names) {
    const v = resolver.resolve(name);
    if (v === undefined) missing.push(name);
    else resolved[name] = v;
  }
  // The github clone/push credential is resolved with a gh-CLI fallback so a
  // default GITHUB_TOKEN isn't reported "missing" merely because it isn't in the
  // env when `gh auth login` provides it. A default github credential whose gh
  // cache is a MISS is force-re-read here (bypassing the TTL cache); it is
  // reported missing only when that forced read ALSO finds no token. A custom
  // authRef stays strict.
  if (envelope.task?.allowPr) {
    const provider = envelope.repository?.provider || 'github';
    const authRef = envelope.repository?.authRef;
    const ref = normalizeAuthRef(authRef);
    if (ref.kind === 'invalid') {
      // A present-but-blank authRef is a misconfiguration: surface it as missing
      // so provisioning sheds rather than silently borrowing the default/gh token.
      if (!missing.includes('repository.authRef')) missing.push('repository.authRef');
    } else {
      const ghAuthRef = ghCredentialEnvName({ provider, authRef });
      if (ghAuthRef) {
        names.add(ghAuthRef);
        const { token, source } = githubCloneTokenWithSource({ provider, authRef, secretResolver: resolver, ghAuthToken });
        const missingIdx = missing.indexOf(ghAuthRef);
        if (token) {
          resolved[ghAuthRef] = token;
          if (missingIdx !== -1) missing.splice(missingIdx, 1);
        } else if (source === 'gh-cache') {
          // A DEFAULT github credential whose gh-CLI cache is a MISS (null).
          // provisionRepo's null → fresh auth-failure recovery is NOT universal:
          // container jobs never call provisionRepo, and an anonymous clone of a
          // PUBLIC repo SUCCEEDS (no auth failure → no forced re-read), so the
          // harness would otherwise reach an `allowPr` job with GITHUB_TOKEN
          // ABSENT instead of failing early. FORCE a fresh `gh auth token` read
          // HERE (catching a `gh auth login` the worker-lifetime refresh timer
          // has not re-primed yet): populate + drop from `missing` only if a
          // token now exists; otherwise KEEP it missing so the job fails with a
          // clear provisioning error rather than silently handing the harness no
          // credential (Copilot review on #294). Priming the cache here also
          // feeds provisioning's own re-resolve the same fresh token. A
          // custom/invalid authRef reports source 'none' and still fails strict.
          ghFallback.push(ghAuthRef);
          const fresh = await forceRefreshGhAuthToken();
          if (fresh) {
            resolved[ghAuthRef] = fresh;
            if (missingIdx !== -1) missing.splice(missingIdx, 1);
          } else if (missingIdx === -1) {
            missing.push(ghAuthRef);
          }
        } else if (missingIdx === -1) {
          missing.push(ghAuthRef);
        }
      }
    }
  }
  return { resolved, missing, names: [...names], ghFallback };
}

// ---- Disk hygiene (container sandboxes only) -------------------------------
const CONTAINER_LABEL = 'nano.managed=1';

function containerEngineAvailable(engine) {
  try {
    const r = spawnSync(engine, ['version', '--format', '{{.Server.Version}}'], { encoding: 'utf8', timeout: 10_000 });
    return r.status === 0;
  } catch {
    return false;
  }
}

// Resolve the container engine's data root. Returns null when it can't be
// determined so the caller can fail OPEN (never fall back to an unrelated path
// like the OS temp dir, which would shed on the wrong filesystem's free space).
function dockerRootDir(engine) {
  try {
    const r = spawnSync(engine, ['info', '-f', '{{.DockerRootDir}}'], { encoding: 'utf8', timeout: 10_000 });
    const dir = (r.stdout || '').trim();
    if (r.status === 0 && dir) return dir;
  } catch { /* fall through */ }
  return null;
}

// Fail-open disk-budget check: shed work when free space on the engine's data
// root drops below the configured floor (mirrors nano's admission-shed pattern).
function diskBudgetOk(engine, minFreeBytes) {
  if (!minFreeBytes || minFreeBytes <= 0) return { ok: true, free: null };
  try {
    if (typeof statfsSync !== 'function') return { ok: true, free: null };
    const root = dockerRootDir(engine);
    if (!root) return { ok: true, free: null }; // can't resolve the real root → fail open
    const st = statfsSync(root);
    const free = st.bavail * st.bsize;
    return { ok: free >= minFreeBytes, free };
  } catch {
    return { ok: true, free: null }; // never block work on a stat failure
  }
}

// Issue #336: per-job temp directory + host temp-filesystem admission check.
// Agent jobs (and the test suites they run) leak temp files into the shared
// `/tmp`; on a quota'd tmpfs that eventually breaks EVERY shell on the host. Each
// host job gets its own TMPDIR inside its run directory, deleted with the job.
//
// Placement: a provisioned clone gets `<workspace>/.git/nano-tmp` — inside the
// workspace the harness sandbox (nano-coder >= 1.30 `--sandbox workspace`) already
// lets the agent write (issue #335), yet outside the git worktree, so nothing
// leaked there can be `git add`ed. A repo-less job (cwd = its empty run dir) gets
// `<cwd>/.nano-tmp`; with no cwd it falls back to `<resultDir>/tmp`.
export const JOB_TMP_ENV_KEYS = Object.freeze(['TMPDIR', 'TMP', 'TEMP']);

export function jobTmpDirFor({ cwd = null, resultDir = null } = {}) {
  if (cwd) {
    try {
      if (statSync(join(cwd, '.git')).isDirectory()) return join(cwd, '.git', 'nano-tmp');
    } catch { /* not a clone */ }
    return join(cwd, '.nano-tmp');
  }
  if (resultDir) return join(resultDir, 'tmp');
  return null;
}

// AF_UNIX socket paths are capped (~104 bytes on macOS, 108 on Linux); tools that
// bind sockets under TMPDIR (test runners, our own fence/supervisor helpers) fail
// with "path too long" when the run dir is deep. When the real dir is longer than
// JOB_TMP_MAX_PATH, expose a short private symlink under the OS temp dir instead —
// the bytes still land in the run dir (so a quota'd /tmp is not filled), only the
// alias inode lives in /tmp. Returns { path, alias } (alias = symlink to remove).
export const JOB_TMP_MAX_PATH = 48;
// The alias itself must fit maxLen (in BYTES — socket limits are bytes): a long
// inherited tmpdir() is skipped in favour of /tmp, and any candidate that would
// still exceed the bound is rejected rather than handed out.
export function boundJobTmpPath(dir, { maxLen = JOB_TMP_MAX_PATH, base = tmpdir(), fallbackBases = process.platform === 'win32' ? [] : ['/tmp'], rand = () => randomBytes(6).toString('hex') } = {}) {
  if (!dir || Buffer.byteLength(dir) <= maxLen) return { path: dir, alias: null };
  const bases = [...new Set([base, ...fallbackBases].filter(Boolean))];
  for (const b of bases) {
    for (let i = 0; i < 3; i++) {
      const alias = join(b, `nj-${rand()}`);
      if (Buffer.byteLength(alias) > maxLen) break; // this base is too long: try the next
      try { symlinkSync(dir, alias, 'dir'); return { path: alias, alias }; } catch (e) { if (e?.code !== 'EEXIST') break; }
    }
  }
  return { path: dir, alias: null }; // fail open: long path beats no TMPDIR
}

export function jobTmpEnv(dir) {
  if (!dir) return {};
  return Object.fromEntries(JOB_TMP_ENV_KEYS.map((k) => [k, dir]));
}

// Fail-open free-space check over the host paths a host job writes to (the OS
// temp dir and the agent-runs dir). Returns the FIRST path below the floor so the
// shed message can say exactly why the worker stopped taking work.
export function hostTempBudget({ paths = [], minFreeBytes = 0, statfs = statfsSync } = {}) {
  if (!minFreeBytes || minFreeBytes <= 0 || typeof statfs !== 'function') return { ok: true, path: null, free: null };
  const seen = new Set();
  for (const raw of paths) {
    if (!raw || seen.has(raw)) continue;
    seen.add(raw);
    let free;
    try {
      // The agent-runs dir may not exist yet: stat its nearest existing ancestor.
      let probe = raw;
      while (!existsSync(probe) && dirname(probe) !== probe) probe = dirname(probe);
      const st = statfs(probe);
      free = Number(st.bavail) * Number(st.bsize);
    } catch { continue; } // never block work on a stat failure
    if (Number.isFinite(free) && free < minFreeBytes) return { ok: false, path: raw, free };
  }
  return { ok: true, path: null, free: null };
}

// Reap our own leaked/finished containers. Label-scoped (never touches anything
// we didn't create — safe on shared hosts, NEVER `system prune -a`), age-gated,
// and skips any run id still in flight.
function reapAgentContainers(engine, { maxAgeMs = 0, liveRunIds = new Set() } = {}) {
  let reaped = 0;
  try {
    const fmt = '{{.ID}}\t{{.Label "nano.run"}}\t{{.State}}\t{{.CreatedAt}}';
    const r = spawnSync(engine, ['ps', '-a', '--filter', `label=${CONTAINER_LABEL}`, '--format', fmt], { encoding: 'utf8', timeout: 15_000 });
    if (r.status !== 0) return { reaped, error: (r.stderr || '').trim() || 'ps failed' };
    const now = Date.now();
    for (const line of (r.stdout || '').split('\n')) {
      if (!line.trim()) continue;
      const [id, run, state, created] = line.split('\t');
      if (run && liveRunIds.has(run)) continue; // in-flight; leave it
      if (!/exited|dead|created/i.test(state || '')) continue; // only finished/stuck
      if (maxAgeMs > 0) {
        const createdMs = Date.parse(created || '');
        if (Number.isFinite(createdMs) && now - createdMs < maxAgeMs) continue;
      }
      const rm = spawnSync(engine, ['rm', '-f', id], { timeout: 15_000 });
      if (rm.status === 0) reaped++;
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}

// ---- Git provisioning (issue #8, increment 2a — host harness) --------------
// A repository-bearing task is provisioned on the HOST: clone into a throwaway
// run dir, check out / create the working branch, run the harness with the
// workspace as CWD, then push the branch + reconcile the agent-opened PR.
// Container-side provisioning (strong isolation) is a later increment.


// Redact a token that may have been embedded in a URL or surfaced in git output,
// plus any https userinfo (x-access-token:secret@host), before it hits a log or
// the result envelope.
function redactToken(text, token) {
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
function gitErrorDetail(results, token, limit = 500) {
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

function runGit(args, { cwd, env, timeoutMs = 120_000 } = {}) {
  try {
    const r = spawnSync('git', args, { cwd, env, encoding: 'utf8', timeout: timeoutMs });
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
function boundGitOutput(text, max = 500) {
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
const oneLineLog = (v) => String(v ?? '').replace(/[\r\n\t\f\v\u0085\u2028\u2029]+/g, ' ');

// #282 (class fix): settle the runner's OUTER catch — an unexpected throw anywhere
// on the settlement path (e.g. the preGuardDrainTimedOut ReferenceError this issue
// fixed) must FAIL the job rather than escape to the supervisor's `run failed` log
// and leave the job to time out and re-activate forever. Extracted from the runner's
// catch so the production behavior (abort → no settle; unexpected throw → settleJob.fail
// with retries preserved; a rejected fallback fail → contained, left for the broker)
// is exercised directly by tests (empty-job-guard.test.mjs) rather than only scanned
// in source. Returns the settleJob.fail result on the fail path, and undefined when the
// run was aborted or the fallback fail itself rejected (matching the runner's `return;`).
async function settleRunError({ err, abortSignal, settleJob, profileName, jobType, jobKey, retries, logger }) {
  // An ABORTED run (force-stop / lock-loss) must NOT be failed here: its lease is
  // already being yielded/transferred, so return WITHOUT settling and let the
  // force-stop yield win — exactly as the setup-abort gates do.
  if (abortSignal?.aborted === true) {
    logger.warn(`[${jobType}] job ${jobKey} aborted mid-settlement — lease loss/force-stop won the race; stopping without a settle (the job is being yielded for retry).`);
    return undefined;
  }
  const errMsg = err instanceof Error ? (err.stack || err.message) : String(err);
  logger.error(`[${jobType}] job ${jobKey}: settlement-path error — failing job rather than leaving it unsettled (retries left ${retries}) — ${oneLineLog(errMsg)}`);
  try {
    return await settleJob.fail({
      errorMessage: `agent "${profileName}" settlement error: ${oneLineLog(err?.message || err)}`.slice(0, 2000),
      retries,
    });
  } catch (settleErr) {
    // The fail-settle itself rejected (e.g. the lease already lapsed and the broker
    // reclaimed the job — a 409/404). There is nothing more this worker can do: log
    // and return so the error does not propagate as a SECOND, masking failure. The
    // job is then the broker's to re-deliver.
    logger.error(`[${jobType}] job ${jobKey}: settlement-path fail also failed — job left for the broker to re-deliver — ${oneLineLog(settleErr?.message || settleErr)}`);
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
function describeGitFailure(action, result, { token, timeoutMs } = {}) {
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
const ASKPASS_JS_SOURCE = [
  'const only = process.env.NANO_ASKPASS_ONLY;',
  'const prompt = String(process.argv[2] || "");',
  'if (only && !prompt.includes(only)) { process.stderr.write("nano askpass: refused prompt " + JSON.stringify(prompt) + " (answers only " + only + "); the push URL lost its per-push nonce user\\n"); process.exit(1); }',
  'if (!process.env.GIT_TOKEN) { process.stderr.write("nano askpass: no GIT_TOKEN in the environment for prompt " + JSON.stringify(prompt) + "\\n"); process.exit(1); }',
  'process.stdout.write(process.env.GIT_TOKEN);',
  '',
].join('\n');
function writeAskpass(dir, token) {
  if (!token) return null;
  const js = join(dir, 'askpass.js');
  // NANO_ASKPASS_ONLY (brokered agent pushes): answer only a prompt naming that exact
  // user@host, i.e. the per-push nonce URL the broker pinned. A URL the agent slipped into
  // its config after validation (no nonce) gets no token.
  // Issue #472: every refusal is LOUD on stderr (git relays it; the broker logs it), so an
  // "unable to read askpass response" names its cause. The prompt never carries a secret.
  writeFileSync(js, ASKPASS_JS_SOURCE, { mode: 0o600 });
  // Launch via this process's own Node (process.execPath) rather than bare
  // `node`, which may not be on PATH when Node was invoked by absolute path.
  const node = process.execPath;
  if (process.platform === 'win32') {
    const p = join(dir, 'askpass.cmd');
    writeFileSync(p, `@"${node}" "%~dp0askpass.js"\r\n`, { mode: 0o700 });
    return p;
  }
  const p = join(dir, 'askpass.sh');
  writeFileSync(p, `#!/bin/sh\nexec "${node}" "$(dirname "$0")/askpass.js" "$@"\n`, { mode: 0o700 });
  try { chmodSync(p, 0o700); } catch { /* best effort */ }
  return p;
}

// For https URLs, embed a username (no secret) so git asks GIT_ASKPASS for the
// password. Non-https URLs and author-supplied credentials are left untouched.
function authUrl(url, provider, hasToken) {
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

class ProvisionError extends Error {}

// `sanitizeBranchSegment` (the deterministic fallback-work-branch segment builder,
// issue #231) now lives in ./agent-checkpoint.mjs as the single source of truth: the
// restore path reconstructs the generated `nano/agent-work/<base>-<runId>` identity to
// validate a benign per-run rename, so provisioning and restore must share one impl.

// Never let git invoke the host's configured credential helper for our clone/
// push. Reset the helper list ("") so no helper runs — even when we DO have a
// token, because helpers like `store`/keychain would persist the job's repo
// token to disk. GIT_ASKPASS supplies the secret directly, so no helper is
// needed. Combined with GIT_TERMINAL_PROMPT=0 this keeps tokens ephemeral and
// an absent-token clone genuinely anonymous.
// Issue #472: a brokered push carries its OWN reset + repo-scoped helper in GIT_CONFIG_* (marked by
// NANO_CRED_SCOPE); a command-line `-c credential.helper=` is read after those and would clear it.
function credArgs(env = null) {
  if (env && env.NANO_CRED_SCOPE) return [];
  return ['-c', 'credential.helper='];
}

// Fall back to the `gh` CLI's stored credential when GITHUB_TOKEN is not exported
// to the env. Most interactive setups authenticate with `gh auth login` (keychain)
// rather than an env var, so an env-only secret resolver yields no token and a
// private/internal clone fails with "could not read Username". Best effort: returns
// a trimmed token, or null when gh is missing / not logged in. The token is fed to
// git via GIT_ASKPASS only (never argv/URL/helper), preserving the ephemeral-token
// guarantee.
//
// Caching (issue #293): the lookup is a synchronous spawnSync (up to a 10s
// timeout), so it cannot run on the per-job hot path — but a PROCESS-LIFETIME
// memo goes stale the moment the operator refreshes the gh login (re-login, a new
// scope, a rotation), and nothing told the worker (or the operator) it was now
// handing every job the OLD token. The cache is therefore a RECORD
// (`{ token, fingerprint, scopes, since, lastCheck }`) with a TTL:
//   - `ghAuthTokenFromCli()` (the per-job hot path) serves the PRIMED cache
//     record VERBATIM — even once `lastCheck` is older than
//     GH_AUTH_TOKEN_TTL_MS — and NEVER triggers a synchronous TTL re-read, so a
//     job never pays `gh auth token`'s spawn cost (Copilot review on #293). The
//     sole synchronous read is for a still-UNSET cache (a worker that never
//     primed), and even that defers to any async refresh already in flight. The
//     off-path refreshers below keep a primed record current.
//   - `nano work` PRIMES at startup (`primeGhAuthToken()`) AND re-primes on a
//     timer (`startGhAuthTokenRefresh`) so the TTL re-read happens OFF the job
//     path. The timer's refresh is ASYNC (spawn, never spawnSync) and DEFERRED
//     while a job is active, so it can never block the event loop / lock
//     heartbeat (Copilot review on #293) — a refreshed login is therefore
//     adopted within one TTL only when the worker is idle at a tick. Under
//     sustained back-to-back load the defer is BOUNDED by
//     GH_AUTH_TOKEN_MAX_DEFER_MS, after which the tick refreshes DESPITE an
//     active job (still async) to cap staleness at a few intervals. When the
//     identity changes it republishes the activity marker via an onChange
//     callback.
//   - A git/gh auth FAILURE (clone/push/PR-reconcile — see isGitAuthFailure)
//     forces one re-read (`refreshGhAuthToken({ force, budgetMs })`, bounded by
//     the caller's remaining lease budget so the synchronous re-read can't
//     overrun the lock heartbeat) and a single retry, so a rotated token
//     self-heals instead of failing the job. The re-read is
//     NON-destructive (it never invalidates the cache first), so a transient
//     re-read failure keeps the still-valid cached credential.
//   - `primeGhAuthToken({ logger })` logs the token's FINGERPRINT (a short sha256
//     prefix — never the value) and its OAuth scopes at startup and whenever the
//     token changes, so "this worker has a stale token" is a one-line check; the
//     same record rides the supervisor activity marker (`ghAuthTokenInfo()`) into
//     `supervisor status`, and `supervisor reload-credentials` re-reads it
//     fleet-wide (async; the old token is served until the new one lands)
//     without restarting workers.
// A sentinel distinguishes "not yet computed" from a cached null (gh missing /
// not logged in).
const GH_AUTH_TOKEN_UNSET = Symbol('gh-auth-token-unset');
// How long a cached gh token is trusted before a re-read. 5 minutes bounds the
// staleness window after a `gh auth login`/`refresh` while keeping `gh auth
// token` (a cheap keychain read) off the per-job path. Override with
// NANO_GH_TOKEN_TTL_MS (0 = re-read on every lookup, honouring the spawn cost).
const GH_AUTH_TOKEN_TTL_MS = Math.max(0, coerceInt(process.env.NANO_GH_TOKEN_TTL_MS, 5 * 60_000));
// Upper bound on how long the maintenance timer may KEEP DEFERRING its refresh
// while jobs run back-to-back. The tick normally defers while a job is active
// (`isIdle`) so it never even spawns `gh` mid-job — but that defer is only an
// optimization, because the refresh is async (spawn, never spawnSync) and so
// cannot block the event loop / lock heartbeat even when it DOES run mid-job.
// Under SUSTAINED saturation the worker is never idle at a tick, so an unbounded
// defer would leave an expired, non-null cache reaching every subsequent job for
// the worker's whole busy lifetime — defeating issue #293's "keep the token
// fresh for the worker's lifetime" goal (Copilot review on #294). Bound it: once
// a PRIMED cache is stale beyond this window, the tick refreshes DESPITE an
// active job (still async/non-blocking), capping staleness at a few intervals
// instead of the busy lifetime. Derived from the TTL (4 intervals) and overridable
// via NANO_GH_TOKEN_MAX_DEFER_MS. Priming an UNSET cache is NEVER forced mid-job
// (the defer there still holds), so a worker that starts logged-out stays anonymous
// until it goes idle, exactly as before.
const GH_AUTH_TOKEN_MAX_DEFER_MS = Math.max(0, coerceInt(process.env.NANO_GH_TOKEN_MAX_DEFER_MS, 4 * GH_AUTH_TOKEN_TTL_MS));
// The gh subprocesses below must never block on an interactive prompt inside a
// worker (a missing/expired login would otherwise hang the event loop for the
// full timeout). GH_PROMPT_DISABLED fails fast instead; GH_NO_UPDATE_NOTIFIER
// keeps gh's upgrade check out of the captured output.
const GH_NONINTERACTIVE_ENV = () => ({ ...process.env, GH_PROMPT_DISABLED: '1', GH_NO_UPDATE_NOTIFIER: '1' });
let ghAuthTokenCache = GH_AUTH_TOKEN_UNSET;
// #470 review: read-only view of the primed cache (no refresh, no spawn).
export function primedGhAuthTokenValue() {
  const c = ghAuthTokenCache;
  return c && c !== GH_AUTH_TOKEN_UNSET && typeof c.token === 'string' && c.token ? c.token : null;
}
// A Promise while an ASYNC gh-token refresh (the periodic timer tick or the
// `reload-credentials` SIGUSR1 handler) is actually spawning `gh` subprocesses;
// null otherwise. This is the serialization point that keeps a refresh off the
// job path (Copilot review on #293): while it is set, the SYNCHRONOUS per-job
// lookup (`ghAuthTokenFromCli`) must NOT start its own blocking `spawnSync`
// re-read — it hands out the currently-cached token and lets the in-flight
// async refresh update the cache, so an async refresh overlapping a freshly
// activated job can never degrade into a 15s event-loop/lease-heartbeat stall.
// It also prevents the timer and the SIGUSR1 handler from racing two concurrent
// reads: a second async refresh awaits the first instead of spawning again.
let ghAuthRefreshInFlight = null;
// Monotonic generation counter bumped on EVERY write to `ghAuthTokenCache`
// (`writeGhAuthCache` below is the single mutation point). It fences a stale
// async refresh against a newer forced recovery (Copilot review on #293): the
// synchronous clone/push auth-failure recovery (a forced `refreshGhAuthToken({
// force })`) CANNOT await an already-running async timer
// refresh (sync code can't await the `ghAuthRefreshInFlight` promise). So an
// async refresh can read the OLD token, yield across its scopes probe, the sync
// recovery can adopt the ROTATED token in the meantime, and then the async
// refresh's late `adoptGhAuthTokenAsync` would overwrite the cache with its
// now-stale read — resurrecting the revoked credential. `refreshGhAuthTokenAsync`
// snapshots this generation BEFORE it starts reading and `adoptGhAuthTokenAsync`
// refuses to commit when the generation has advanced (a newer definitive write
// landed), so an older read can never clobber a newer forced recovery.
let ghAuthCacheGeneration = 0;
// The single mutation point for `ghAuthTokenCache`. Every write (adopt, preserve,
// invalidate/reset) goes through here so the generation fence above sees them all.
function writeGhAuthCache(record) {
  ghAuthTokenCache = record;
  ghAuthCacheGeneration++;
  return record;
}
// Test-only seam: the `gh auth token` reader `refreshGhAuthToken` consults when
// no per-call `run` is injected. Production leaves this unset (the real
// spawnSync of the gh CLI); a test installs a stub so the clone/push
// invalidation-and-retry paths — which refresh through the MODULE cache, not a
// per-call `run` — can rotate the token deterministically. Always a function
// returning a trimmed token-or-null; reset with `resetGhAuthTokenReader()`.
let ghAuthTokenReader = null;
function setGhAuthTokenReader(fn) { ghAuthTokenReader = typeof fn === 'function' ? fn : null; }
function resetGhAuthTokenReader() { ghAuthTokenReader = null; }

// Sentinel distinguishing a TRANSIENT `gh auth token` read failure from a
// definitive logout (Copilot review on #293). The readers used to collapse a
// timeout / spawn error / unrecognised nonzero exit into `null`, which the
// refresh path then adopted as a real "logged out" change — discarding a
// previously usable cached token, stamping the cache fresh with `null`, and
// dropping the worker (and its clone-auth recovery) to anonymous until the next
// interval. A read that returns this sentinel instead means "could not
// determine"; `adoptGhAuthToken*` preserves the prior credential rather than
// wiping it, and only a DEFINITIVE result (a real token, or a confirmed logout)
// ever changes the cache.
const GH_AUTH_READ_FAILED = Symbol('gh-auth-read-failed');
// gh's not-logged-in signatures ("no oauth token found for github.com",
// "You are not logged into any GitHub hosts"). Matched on stderr ONLY for a
// nonzero exit, so an unrelated nonzero failure (keychain error, transient
// network) stays a transient read failure rather than a spurious logout.
const GH_LOGGED_OUT_RE = /no oauth token|no token found|not logged in/i;
// Map one completed (or failed) `gh auth token` invocation to:
//   - a trimmed token string → logged in
//   - null → the read DEFINITIVELY established no login (clean exit with empty
//     output, or a nonzero exit whose stderr carries gh's logged-out message)
//   - GH_AUTH_READ_FAILED → the read could not be completed (spawn error,
//     timeout — spawnSync sets `.error` — or a nonzero exit WITHOUT a
//     logged-out signal), so the caller must preserve any prior cached token.
function classifyGhAuthRead({ error = null, status = null, stdout = '', stderr = '' } = {}) {
  ghAuthLastReadFailure = describeGhAuthReadOutcome({ error, status, stdout, stderr });
  if (error) return GH_AUTH_READ_FAILED;
  if (status === 0) return (String(stdout ?? '').trim()) || null;
  if (GH_LOGGED_OUT_RE.test(String(stderr ?? ''))) return null;
  return GH_AUTH_READ_FAILED;
}

// Issue #467: WHY the last `gh auth token` read produced no token, in plain
// words, so the missing-secret diagnostic names the real cause ("gh not found on
// PATH" — the headless launchd plist PATH lacking /opt/homebrew/bin — versus "gh
// auth token failed: <stderr>") instead of a blanket "keyring locked". null when
// the last read returned a token (or none has run yet).
let ghAuthLastReadFailure = null;
function describeGhAuthReadOutcome({ error = null, status = null, stdout = '', stderr = '', path = process.env.PATH } = {}) {
  const errText = (t) => String(t ?? '').replace(/\s+/g, ' ').trim().slice(0, 200);
  if (error) {
    if (error.code === 'ENOENT') return `gh not found on PATH (PATH=${path || ''})`;
    if (error.code === 'ETIMEDOUT') return 'gh auth token timed out';
    return `gh auth token failed: ${errText(error.message || error.code || error)}`;
  }
  if (status === 0) return String(stdout ?? '').trim() ? null : 'gh auth token printed no token (not logged in)';
  const e = errText(stderr);
  return `gh auth token failed: ${e || `exit ${status}`}`;
}
function ghAuthLastReadFailureReason() { return ghAuthLastReadFailure; }

function readGhAuthTokenDefault(timeoutMs = 10_000) {
  let r;
  try {
    r = spawnSync('gh', ['auth', 'token'], { encoding: 'utf8', timeout: Math.max(1, timeoutMs), env: GH_NONINTERACTIVE_ENV() });
  } catch (e) {
    return classifyGhAuthRead({ error: e || new Error('spawn failed') });
  }
  return classifyGhAuthRead({ error: r.error, status: r.status, stdout: r.stdout, stderr: r.stderr });
}

// A short, non-reversible identity for a token so logs/status can show WHEN the
// credential changed (and that two workers hold the SAME one) without ever
// printing a usable fragment of the secret. 12 hex chars of sha256.
function ghTokenFingerprint(token) {
  if (!token) return null;
  try { return createHash('sha256').update(String(token)).digest('hex').slice(0, 12); }
  catch { return null; }
}

// Read the token's OAuth scopes from the live `X-OAuth-Scopes` response header
// (the issue's own diagnostic). Best-effort and bounded: a single lightweight
// api.github.com ping, failure → null (scopes simply go unreported). The token
// rides the Authorization HEADER — never argv — so it can't leak via `ps`.
function ghTokenScopes(token, { timeoutMs = 5_000, run = spawnSync } = {}) {
  if (!token) return null;
  try {
    const r = run('gh', ['api', '-i', '--include', 'user'], { encoding: 'utf8', timeout: timeoutMs, env: { ...GH_NONINTERACTIVE_ENV(), GH_TOKEN: token } });
    const out = `${r.stdout || ''}\n${r.stderr || ''}`;
    const m = out.match(/^x-oauth-scopes:\s*(.+)$/im);
    return m ? m[1].trim() : null;
  } catch {
    return null;
  }
}

// Fold one (re)read result into the cache record. Shared by the sync and async
// refresh paths so both maintain identical cache semantics. Returns
// { token, changed, snapshotChanged } — `changed` is true when the token VALUE
// differs from what the cache previously held (including null → token and token
// → null), so a caller doing credential-rotation recovery fires exactly when the
// credential the worker hands out actually rotates. `snapshotChanged` is the
// broader "did the OBSERVABLE snapshot move" flag: `changed` OR a same-token
// scopes self-repair (a prior null scopes reading re-probed to a real value) —
// both of which change what `supervisor status`/the activity marker should show,
// so the log + republish paths gate on IT, not on `changed` (Copilot review on
// #293). `scopes` is read only when the token changed, on the first populate, or
// to re-probe a cached null reading.
function adoptGhAuthToken(token, { scopesProbe = ghTokenScopes } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  if (token === GH_AUTH_READ_FAILED) {
    // Transient read failure: never discard a usable cached credential. Preserve
    // the prior record but bump `lastCheck` so the per-job hot path keeps serving
    // it via the TTL short-circuit (no blocking re-read on every lookup); the
    // off-path refresh timer retries on its own cadence. With no usable prior
    // token, fall back to anonymous (null) as before.
    if (prev && prev.token != null) {
      writeGhAuthCache({ ...prev, lastCheck: now });
      return { token: prev.token, changed: false, snapshotChanged: false };
    }
    token = null;
  }
  const changed = !prev || prev.token !== token;
  // On a CHANGE re-read the scopes; otherwise carry the previous reading forward
  // (a TTL re-read that finds the same token must not pay the scopes ping, and
  // must not silently DROP the scopes it already reported). BUT a prior probe
  // that failed transiently stored `scopes: null` — carrying that null forward
  // would leave the GH AUTH visibility unrepaired until the token rotates or the
  // worker restarts (Copilot review on #293). Re-probe when the cached scope
  // value is MISSING (null) while a token is present; reuse only a SUCCESSFUL
  // (non-null) prior reading.
  const scopes = token ? ((changed || !(prev && prev.scopes)) ? scopesProbe(token) : prev.scopes) : null;
  // `snapshotChanged` is true when the OBSERVABLE identity (the token-free
  // fingerprint + scopes that ghAuthTokenInfo/describeGhAuthToken surface) moved
  // — not only when the token VALUE rotated. A scopes self-repair (a prior
  // transient probe cached `scopes:null`, now re-probed to a real value) leaves
  // the token unchanged yet DOES change what `supervisor status` should show, so
  // the republish/log path must fire on it too; gating republishing on `changed`
  // alone leaves an idle worker reporting `?` scopes indefinitely (Copilot review
  // on #293).
  const snapshotChanged = changed || (!!prev && (prev.scopes ?? null) !== (scopes ?? null));
  writeGhAuthCache({
    token,
    fingerprint: ghTokenFingerprint(token),
    scopes: scopes ?? null,
    // `since` tracks the TOKEN's age (when THIS value was first seen) so status
    // can answer "how stale is the credential"; `lastCheck` tracks the CACHE's
    // age (when we last asked gh) so the TTL is honoured.
    since: prev && prev.token === token && token != null ? prev.since : now,
    lastCheck: now,
  });
  return { token, changed, snapshotChanged };
}

// The async twin of adoptGhAuthToken: identical cache semantics, but the scopes
// probe is awaited so it may return a Promise (the async ghTokenScopesAsync).
// `generation` (when provided by refreshGhAuthTokenAsync) is the cache generation
// snapshotted BEFORE this refresh started reading. If it no longer matches at
// commit time, a NEWER definitive write (a forced sync clone/push recovery, an
// invalidate, or another refresh) landed while we were reading/probing — so this
// read is stale and MUST NOT be committed, or it would resurrect the superseded
// token (Copilot review on #293). We leave the newer cache in place and report
// it as superseded.
async function adoptGhAuthTokenAsync(token, { scopesProbe, generation = null } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  const superseded = () => {
    const c = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
    return { token: c ? c.token : null, changed: false, snapshotChanged: false, superseded: true };
  };
  if (token === GH_AUTH_READ_FAILED) {
    // Transient read failure (see adoptGhAuthToken): preserve the prior token and
    // bump `lastCheck` so the hot path keeps serving it; anonymous only with no prior.
    if (prev && prev.token != null) {
      if (generation != null && generation !== ghAuthCacheGeneration) return superseded();
      writeGhAuthCache({ ...prev, lastCheck: now });
      return { token: prev.token, changed: false, snapshotChanged: false };
    }
    token = null;
  }
  const changed = !prev || prev.token !== token;
  // Same re-probe-on-missing rule as the sync twin: a same-token refresh reuses a
  // successful prior scope reading but RE-PROBES when the cached value is null
  // (a prior transient probe failure), so the GH AUTH visibility self-repairs.
  const scopes = token ? ((changed || !(prev && prev.scopes)) ? await scopesProbe(token) : prev.scopes) : null;
  // See adoptGhAuthToken: publish when the observable snapshot (fingerprint +
  // scopes) moved, not only when the token value rotated, so a same-token scopes
  // self-repair still republishes the activity marker (Copilot review on #293).
  const snapshotChanged = changed || (!!prev && (prev.scopes ?? null) !== (scopes ?? null));
  // Generation fence: re-check AFTER the (awaited) scopes probe, the last point a
  // forced recovery could have slipped a newer credential in underneath us.
  if (generation != null && generation !== ghAuthCacheGeneration) return superseded();
  writeGhAuthCache({
    token,
    fingerprint: ghTokenFingerprint(token),
    scopes: scopes ?? null,
    since: prev && prev.token === token && token != null ? prev.since : now,
    lastCheck: now,
  });
  return { token, changed, snapshotChanged };
}

// One (re)read of `gh auth token`, folding the result into the cache record.
// Returns { token, changed } (see adoptGhAuthToken). SYNCHRONOUS (spawnSync) —
// safe off the job path (the startup prime and the clone/push auth-failure
// recovery, where the caller is already blocked waiting on git) but it blocks
// the event loop while it runs, so the periodic refresh AND the SIGUSR1
// reload-credentials handler use refreshGhAuthTokenAsync instead.
function refreshGhAuthToken({ force = false, run = null, scopesProbe, budgetMs = null } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  if (!force && prev && now - prev.lastCheck < GH_AUTH_TOKEN_TTL_MS) {
    return { token: prev.token, changed: false, snapshotChanged: false };
  }
  // When a caller on the ACTIVE-JOB path (the clone/push auth-failure recovery)
  // threads its remaining lease budget, bound BOTH synchronous gh subprocesses
  // (the `gh auth token` read AND the scopes probe) to it so this forced
  // spawnSync re-read can never block the event loop / lock heartbeat past the
  // caller's lease-safe window — the finalizeGit/clone git ops are already
  // netDeadline-bounded, and this read must participate in the same budget
  // (Copilot review on #294). Absent a budget (startup prime, UNSET-cache hot
  // path, unit tests) the historical 10s read / 5s scopes caps stand.
  const haveBudget = Number.isFinite(budgetMs) && budgetMs > 0;
  const deadline = haveBudget ? now + budgetMs : null;
  const readTimeout = haveBudget ? Math.max(1, Math.min(10_000, budgetMs)) : 10_000;
  let token = null;
  if (run) {
    // Explicit per-call spawn injection (unit tests of this function in isolation).
    try {
      const r = run('gh', ['auth', 'token'], { encoding: 'utf8', timeout: readTimeout, env: GH_NONINTERACTIVE_ENV() });
      token = classifyGhAuthRead({ error: r.error, status: r.status, stdout: r.stdout, stderr: r.stderr });
    } catch {
      token = GH_AUTH_READ_FAILED;
    }
  } else {
    // The module reader (production: the real gh CLI; tests: setGhAuthTokenReader).
    token = (ghAuthTokenReader || readGhAuthTokenDefault)(readTimeout);
  }
  // The scopes probe gets whatever of the budget the read left (still capped at
  // 5s); a read that consumed the whole budget leaves it ~1ms so the probe fails
  // fast to null (scopes are best-effort) rather than overrunning the lease.
  const scopesTimeout = haveBudget ? Math.max(1, Math.min(5_000, deadline - Date.now())) : 5_000;
  // The scopes probe defaults to the live `gh api -i user` ping — but when a
  // test installed a token READER (hermetic, no network) and did not inject a
  // scopesProbe, skip the ping so a stubbed refresh never hits the network.
  const probe = scopesProbe ?? (ghAuthTokenReader ? (() => null) : ((t) => ghTokenScopes(t, { timeoutMs: scopesTimeout })));
  return adoptGhAuthToken(token, { scopesProbe: probe });
}

// Async `gh auth token` read (spawn, never spawnSync) for the periodic refresh
// path — the whole point of the timer is that it must NOT block the worker's
// event loop (and with it the lock heartbeat) while a job runs. Same 10s bound
// and non-interactive env as the sync reader; resolves a trimmed token-or-null.
// `_spawn` is a test-only seam (production uses node:child_process.spawn).
function readGhAuthTokenAsync({ _spawn = spawn } = {}) {
  return new Promise((resolve) => {
    let child;
    try {
      child = _spawn('gh', ['auth', 'token'], { env: GH_NONINTERACTIVE_ENV() });
    } catch (e) {
      resolve(classifyGhAuthRead({ error: e || new Error('spawn failed') }));
      return;
    }
    let out = '';
    let err = '';
    let settled = false;
    const finish = (token) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(token);
    };
    // Same 10s bound as the sync reader. On expiry SIGTERM the child (matching
    // spawnSync's timeout semantics) and resolve the transient sentinel — a
    // wedged gh must never pin the refresh chain, NOR masquerade as a logout.
    const timer = setTimeout(() => { try { child.kill('SIGTERM'); } catch { /* best effort */ } ghAuthLastReadFailure = 'gh auth token timed out'; finish(GH_AUTH_READ_FAILED); }, 10_000);
    if (typeof timer.unref === 'function') timer.unref();
    child.stdout?.on('data', (d) => { out += d; });
    // stderr is now CAPTURED (not just drained) so classifyGhAuthRead can tell a
    // definitive logout (gh's "no oauth token found" message) from a transient
    // nonzero failure that must preserve the cached credential.
    child.stderr?.on('data', (d) => { err += d; });
    // #467 review: guard BEFORE classifying — classifyGhAuthRead records the
    // failure reason, so a late `close` after a spawn `error` (or after the
    // timeout) must not overwrite the earlier, more precise diagnostic.
    child.on('error', (e) => { if (!settled) finish(classifyGhAuthRead({ error: e })); });
    child.on('close', (code) => { if (!settled) finish(classifyGhAuthRead({ status: code, stdout: out, stderr: err })); });
  });
}

// Async scopes probe mirroring ghTokenScopes (same 5s default bound, same
// header parse, same GH_TOKEN-in-env delivery so the token never touches argv).
// `_spawn` is a test-only seam.
function ghTokenScopesAsync(token, { timeoutMs = 5_000, _spawn = spawn } = {}) {
  if (!token) return Promise.resolve(null);
  return new Promise((resolve) => {
    let child;
    try {
      child = _spawn('gh', ['api', '-i', '--include', 'user'], { env: { ...GH_NONINTERACTIVE_ENV(), GH_TOKEN: token } });
    } catch {
      resolve(null);
      return;
    }
    let out = '';
    let settled = false;
    const finish = (scopes) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(scopes);
    };
    const timer = setTimeout(() => { try { child.kill('SIGTERM'); } catch { /* best effort */ } finish(null); }, timeoutMs);
    if (typeof timer.unref === 'function') timer.unref();
    child.stdout?.on('data', (d) => { out += d; });
    child.stderr?.on('data', (d) => { out += d; });
    child.on('error', () => finish(null));
    child.on('close', () => {
      const m = out.match(/^x-oauth-scopes:\s*(.+)$/im);
      finish(m ? m[1].trim() : null);
    });
  });
}

// The async twin of refreshGhAuthToken for the periodic timer: same TTL
// short-circuit and the same cache record, but the gh subprocesses are spawned
// (never spawnSync) so a refresh that DOES run while a job is active yields the
// event loop instead of blocking the lock heartbeat (Copilot review on #293).
// When a test installed a token READER (hermetic, no network) and did not
// inject a scopesProbe, the scopes ping is skipped — mirroring the sync path.
async function refreshGhAuthTokenAsync({ force = false, scopesProbe, _spawn } = {}) {
  const prev = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
  const now = Date.now();
  if (!force && prev && now - prev.lastCheck < GH_AUTH_TOKEN_TTL_MS) {
    return { token: prev.token, changed: false, snapshotChanged: false };
  }
  // Serialize against any refresh already spawning (another timer tick, or the
  // reload-credentials SIGUSR1 handler): await IT and report its (already
  // applied) cache rather than starting a second concurrent `gh` read. This is
  // what lets the synchronous per-job path safely defer to an in-flight async
  // refresh instead of blocking (Copilot review on #293).
  // LOOP (not a one-shot `if`): re-check the marker after EVERY await so forced
  // refreshes stay serialized. A plain `if` let multiple forced callers all await
  // the SAME in-flight promise and then fall through together, each overwriting
  // ghAuthRefreshInFlight with its own read; the first to settle then clears the
  // marker (its `finally` nulls it) while another forced read is still active, so
  // the hot path (ghAuthTokenFromCli) sees no marker and resumes a blocking
  // synchronous re-read — the very stall the marker exists to prevent. Re-checking
  // in a loop means a forced caller that finds a NEW refresh in flight (started by
  // another forced caller that fell through first) awaits THAT one too, so at most
  // one forced read runs at a time and the marker is never cleared out from under
  // an active read (Copilot review on #293).
  while (ghAuthRefreshInFlight) {
    try { await ghAuthRefreshInFlight; } catch { /* swallowed — the owner logs/handles it */ }
    // A NON-forced caller (a periodic timer tick) is happy with whatever the
    // in-flight refresh just applied. A FORCED caller (the reload-credentials
    // SIGUSR1 handler) must NOT be: the in-flight read may have captured the OLD
    // token microseconds before the operator's `gh auth refresh`/`login` landed,
    // so returning its result would report "reloaded" while leaving the stale
    // credential cached until the next TTL. Loop back: once no refresh is in
    // flight, fall through to start a fresh forced read AFTER the signal.
    if (!force) {
      const c = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
      return { token: c ? c.token : null, changed: false, snapshotChanged: false };
    }
  }
  // Honor the module reader seam when a test installed one (mirroring the sync
  // path) so a stubbed refresh never spawns; production (reader null) spawns.
  // Snapshot the cache generation BEFORE the read begins: if a forced sync
  // recovery commits a newer credential while we read/probe, adoptGhAuthTokenAsync
  // sees the generation advance and refuses to clobber it (Copilot review on #293).
  const startGen = ghAuthCacheGeneration;
  const run = (async () => {
    const token = ghAuthTokenReader ? ((ghAuthTokenReader() || null)) : await readGhAuthTokenAsync({ _spawn });
    const probe = scopesProbe ?? (ghAuthTokenReader ? (() => null) : ((tok) => ghTokenScopesAsync(tok, { _spawn })));
    return adoptGhAuthTokenAsync(token, { scopesProbe: probe, generation: startGen });
  })();
  // Publish the in-flight marker BEFORE the first await inside `run` has a chance
  // to yield, so a job activated on the very next tick already sees it. The
  // marker never rejects (so a concurrent awaiter can't throw on it); the real
  // result/rejection is surfaced to this caller below.
  ghAuthRefreshInFlight = run.then(() => {}, () => {});
  try {
    return await run;
  } finally {
    ghAuthRefreshInFlight = null;
  }
}

function ghAuthTokenFromCli() {
  // If an async refresh is already spawning (a timer tick or the
  // reload-credentials SIGUSR1 handler), do NOT start a blocking synchronous
  // re-read on this per-job path — that is exactly the 15s event-loop/lease
  // stall the async refresh exists to avoid (Copilot review on #293). Hand out
  // the currently-cached token; the in-flight refresh updates the cache for the
  // next lookup, and the clone/push auth-failure recovery still force-re-reads
  // if the handed-out token turns out stale. A not-yet-primed cache (UNSET)
  // yields null — the same anonymous fallback the refresh would briefly produce.
  if (ghAuthRefreshInFlight) {
    return ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache.token;
  }
  if (ghAuthTokenCache === GH_AUTH_TOKEN_UNSET) return refreshGhAuthToken({ force: true }).token;
  // A PRIMED cache is served verbatim — NEVER a synchronous TTL-triggered
  // re-read on this per-job hot path (Copilot review on #293). The async timer
  // DEFERS a tick while a job is active, so a skipped tick can leave the cache
  // past its TTL when the next job arrives; a `refreshGhAuthToken()` here would
  // then run `spawnSync('gh auth token')` + the synchronous scopes probe inline,
  // blocking the event loop (and the lock heartbeat) for up to 15s. Startup
  // priming, the async maintenance timer, and the clone/push auth-failure
  // recovery (which force-re-reads if the handed-out token turns out stale) own
  // every refresh; this path only hands out what they populated.
  return ghAuthTokenCache.token;
}

// Drop the cached gh token so the next lookup re-reads the CLI. A cache-reset
// primitive — exported and used by the tests to reset state between cases. NO
// production path calls it anymore: both the git clone/push auth-failure
// recovery (recoverGhTokenAfterAuthFailure) and the supervisor's
// `reload-credentials` broadcast (SIGUSR1) were made deliberately
// NON-destructive (a forced re-read that preserves/atomically-swaps the cached
// record), so neither drops the cache first (Copilot review on #294).
function invalidateGhAuthToken() {
  writeGhAuthCache(GH_AUTH_TOKEN_UNSET);
}

// Recover from a git/gh auth failure on a gh-cache-derived credential: force a
// fresh `gh auth token` read and return it IFF it differs from the credential
// that just FAILED (`failingToken`), otherwise null.
//
// Deliberately does NOT `invalidateGhAuthToken()` first (Copilot review on
// #294). An invalidate-before-reread blows the cached record away, so if the
// forced re-read then fails TRANSIENTLY (gh momentarily unavailable), there is
// no prior record left for `adoptGhAuthToken` to preserve — it falls back to
// `{token:null}` and the worker is left "logged out", ERASING a still-usable —
// and possibly NEWER (a `reload-credentials` SIGUSR1 swap that landed mid-job)
// — cached credential. `refreshGhAuthToken({ force })` already re-reads past the
// TTL, and `adoptGhAuthToken` PRESERVES the prior cached token on a transient
// read failure, so a transient hiccup keeps the good token (and we even retry
// with a newer cached one) instead of discarding it. This mirrors the SIGUSR1
// reload-credentials handler, which is likewise deliberately NON-destructive.
//
// The retry is gated on `fresh !== failingToken` — NOT on the re-read's
// `changed` flag (which compares against the CACHE): when the cache already
// holds the newer token (the `reload-credentials` swap case), a forced re-read
// returns it with `changed:false`, yet that newer token is exactly the
// credential we want to retry with. `fresh !== failingToken` also covers the
// genuine-denial case (the re-read returns the SAME failing token → null → no
// retry) and the null→fresh recovery (a logged-out worker re-reads a real token
// after `gh auth login`).
// `budgetMs` (threaded by the clone/push recovery call sites from their
// remaining lease budget — provTimeoutMs()/netTimeoutMs()) bounds the forced
// synchronous `gh auth token` + scopes probe so this on-the-active-job-path
// re-read participates in the caller's lease-safe window instead of blocking the
// event loop / lock heartbeat for the full 15s (Copilot review on #294).
function recoverGhTokenAfterAuthFailure(failingToken, { budgetMs = null } = {}) {
  const { token: fresh } = refreshGhAuthToken({ force: true, budgetMs });
  return fresh && fresh !== failingToken ? fresh : null;
}

// A snapshot of the cached token's observable identity for logs and the
// supervisor activity marker. Never carries the token value. `ageMs` is the
// TOKEN's age (since this value was first seen); `lastCheckAgoMs` is how long
// ago gh was last consulted (TTL freshness). Returns null when the cache has
// never been populated (a worker that has not primed yet).
function ghAuthTokenInfo(now = Date.now()) {
  const c = ghAuthTokenCache;
  if (c === GH_AUTH_TOKEN_UNSET) return null;
  return {
    present: c.token != null,
    fingerprint: c.fingerprint ?? null,
    scopes: c.scopes ?? null,
    since: c.since ?? null,
    ageMs: Number.isFinite(c.since) ? Math.max(0, now - c.since) : null,
    lastCheckAgoMs: Number.isFinite(c.lastCheck) ? Math.max(0, now - c.lastCheck) : null,
  };
}

// One-line, token-free description for logs: `gho_…` →
// "gh auth token: fingerprint ab12cd34ef56 (scopes: gist, read:org, repo; age 2m)".
function describeGhAuthToken(info) {
  if (!info) return 'gh auth token: (not yet read)';
  if (!info.present) return 'gh auth token: none (gh missing or not logged in)';
  const bits = [];
  bits.push(`fingerprint ${info.fingerprint || 'unknown'}`);
  bits.push(info.scopes ? `scopes: ${info.scopes}` : 'scopes: unknown');
  if (info.ageMs != null) bits.push(`age ${formatDuration(info.ageMs)}`);
  return `gh auth token: ${bits.join('; ')}`;
}

// Warm the gh-token cache, off the job-handling path. Safe to call any number of
// times: within the TTL it is a no-op cache hit; past it (or after an
// invalidation) it re-reads the CLI. With a `logger` it reports the token's
// fingerprint + scopes on the FIRST populate and whenever the observable
// snapshot moves — a rotated token OR a scopes self-repair (a prior null reading
// re-probed to a real value) — the "which credential is this worker holding?"
// line from issue #293. Returns true once the cache is populated.
function primeGhAuthToken({ logger = null } = {}) {
  const { snapshotChanged } = refreshGhAuthToken();
  if (logger && (snapshotChanged || ghAuthTokenCache === GH_AUTH_TOKEN_UNSET)) {
    logger.info(describeGhAuthToken(ghAuthTokenInfo()));
  }
  return ghAuthTokenCache !== GH_AUTH_TOKEN_UNSET;
}

// Keep the cache fresh for the worker's lifetime: re-prime on a TTL cadence so
// a `gh auth login`/`refresh` the operator runs while the fleet is up is adopted
// within one interval — WITHOUT ever blocking the job path (Copilot review on
// #293). Two guards make that true:
//   1. The refresh itself is ASYNC (refreshGhAuthTokenAsync — spawn, never
//      spawnSync), so even when a tick fires mid-job the gh subprocesses yield
//      the event loop instead of freezing the lock heartbeat for up to 15s.
//   2. `isIdle` (optional) lets the worker DEFER a tick while a job is active:
//      the refresh is then simply adopted by the next idle tick (staleness is
//      bounded by the job length + one interval, and the sync per-job paths —
//      TTL lookup, auth-failure recovery — remain as the safety net). That defer
//      is itself BOUNDED (`maxStaleMs`): once a PRIMED cache is stale beyond the
//      bound, the tick refreshes DESPITE an active job (still async/non-blocking),
//      so sustained back-to-back jobs can't keep deferring the refresh for the
//      worker's whole busy lifetime and serve an expired non-null cache to every
//      job (Copilot review on #294). An UNSET cache is never primed mid-job — the
//      defer there still holds — so a logged-out worker stays anonymous until idle.
// Ticks never overlap (a slow gh can't stack refreshes), a tick failure is
// swallowed (the next tick retries), and the change log fires from here so a
// rotation is visible even when no job runs. `onChange` (optional) fires on a
// genuine observable-snapshot change — a rotated token OR a scopes self-repair
// (a prior null scopes reading re-probed to a real value), both of which move
// what `supervisor status` should show — so the caller can republish the
// supervisor activity marker; an idle worker otherwise keeps reporting the
// pre-refresh fingerprint/scopes indefinitely (Copilot review on #293).
//
// The timer is UNREF'd (like the other maintenance/watchdog intervals): this is
// a background credential refresh, NOT a serving handle, so it must never be the
// thing that keeps the process alive. `unref()` does not starve the cadence —
// contrary to a common misconception, it does not deprioritise or defer the
// timer; it only drops the timer's claim on the event loop's "keep the process
// alive" accounting. A busy worker's poll/heartbeat fibers keep the loop running,
// so an unref'd interval still fires exactly on cadence. The one case where
// unref matters is the dangerous one: if the worker's supervisor runtime has
// unexpectedly terminated (its serving handles gone), a REF'd refresh timer
// would keep the PID alive forever, masking the dead worker so the daemon never
// observes the exit and never restarts the non-serving worker — whereas an
// unref'd timer lets the now-idle process exit and be restarted. (The `--auto`
// poll timer is deliberately the opposite — ref'd — because it IS a serving
// handle that must keep a 0-poller worker alive to retry.) The returned handle
// carries a `stop()` (clearInterval) so tests can halt it deterministically.
function startGhAuthTokenRefresh({ logger = null, intervalMs = GH_AUTH_TOKEN_TTL_MS, isIdle = null, onChange = null, maxStaleMs = GH_AUTH_TOKEN_MAX_DEFER_MS, _spawn } = {}) {
  // Clamp to a 1s floor so a test can pass a tiny interval; an explicit 0 is
  // honoured (→ the floor), not treated as "use the default".
  const raw = Number.isFinite(Number(intervalMs)) ? Number(intervalMs) : GH_AUTH_TOKEN_TTL_MS;
  const every = Math.max(1000, raw || 1000);
  // The bounded-defer ceiling: a non-finite/negative value disables the bound
  // (pure defer-while-busy, the pre-#294 behaviour).
  const staleBound = Number.isFinite(Number(maxStaleMs)) && Number(maxStaleMs) >= 0 ? Number(maxStaleMs) : Infinity;
  let inFlight = false;
  const tick = async () => {
    if (inFlight) return; // a slow gh must not stack overlapping refreshes
    if (isIdle && !isIdle()) {
      // A job is active — normally defer so we don't even spawn gh mid-job. But
      // bound that defer: a PRIMED cache stale beyond `staleBound` must refresh
      // anyway (still async/non-blocking) rather than reach every subsequent job
      // for the worker's whole busy lifetime under sustained saturation (Copilot
      // review on #294). An UNSET cache is never primed mid-job (no bound applies),
      // so a logged-out worker stays anonymous until it goes idle, as before.
      const cached = ghAuthTokenCache === GH_AUTH_TOKEN_UNSET ? null : ghAuthTokenCache;
      const staleBeyondBound = cached && (Date.now() - cached.lastCheck) >= staleBound;
      if (!staleBeyondBound) return; // defer to the next idle tick
    }
    inFlight = true;
    try {
      const { snapshotChanged } = await refreshGhAuthTokenAsync({ _spawn });
      if (logger && (snapshotChanged || ghAuthTokenCache === GH_AUTH_TOKEN_UNSET)) {
        logger.info(describeGhAuthToken(ghAuthTokenInfo()));
      }
      if (snapshotChanged && onChange) {
        try { onChange(); } catch { /* best effort — republishing is advisory */ }
      }
    } catch {
      // A failed tick (gh wedged, spawn error) must never crash the worker or
      // surface as an unhandled rejection — the next tick retries.
    } finally {
      inFlight = false;
    }
  };
  const t = setInterval(() => { tick(); }, every);
  // Unref so a dead worker runtime (serving handles gone) can exit and be
  // restarted — this maintenance refresh must not keep a non-serving PID alive
  // (see the header comment). Guarded for fake-timer test harnesses.
  if (typeof t.unref === 'function') t.unref();
  t.stop = () => clearInterval(t);
  return t;
}

// Classify a git/gh failure as an AUTH (or auth-scope) failure — the cases where
// the cached credential, not the request, is the problem: a 401/403, git's
// credential prompts on an anonymous/rejected clone, or GitHub's OAuth-scope
// refusal ("refusing to allow an OAuth App to create or update workflow …
// without `workflow` scope" — the exact escalation from issue #293). Matched on
// the ALREADY-REDACTED detail string (gitErrorDetail/describeGitFailure output),
// so the token value is never inspected here. Deliberately conservative: a
// non-fast-forward reject, a missing repo (404) or a network timeout are NOT
// auth failures and must not trigger a token drop + retry.
function isGitAuthFailure(detail) {
  const s = String(detail ?? '');
  if (!s) return false;
  return /HTTP\s*40[13]\b|\b40[13]\s*\((Unauthorized|Forbidden)\)|returned error:\s*40[13]\b|could not read (Username|Password)|Authentication failed|authentication required|Permission to .+ denied|refusing to allow an OAuth App|without .?workflow.? scope|Bad credentials|Resource not accessible by (integration|personal access token)/i.test(s);
}

// Read the operator's own git identity from their GLOBAL config, using the real
// host environment (process.env) rather than a job's sanitized gitEnv — so it
// resolves even on the anonymous clone path, where gitEnv points
// GIT_CONFIG_GLOBAL at /dev/null. Returns { name, email }, each possibly ''.
function hostGitIdentity() {
  const read = (key) => {
    try {
      const r = spawnSync('git', ['config', '--global', '--get', key], { encoding: 'utf8', timeout: 5_000 });
      return r.status === 0 ? (r.stdout || '').trim() : '';
    } catch {
      return '';
    }
  };
  return { name: read('user.name'), email: read('user.email') };
}

// Fall back to the gh-authenticated GitHub user for a committer identity. Uses
// the account's public email, or the id+login noreply address when the email is
// private/unset. Returns { name, email }, each possibly ''.
function ghUserIdentity() {
  try {
    const r = spawnSync('gh', ['api', 'user', '--jq', '[.name // "", .login // "", .email // "", (.id // "" | tostring)] | @tsv'],
      { encoding: 'utf8', timeout: 10_000,
        env: { ...process.env, GH_PROMPT_DISABLED: '1', GH_NO_UPDATE_NOTIFIER: '1' } });
    if (r.status !== 0) return { name: '', email: '' };
    const [name = '', login = '', email = '', id = ''] = (r.stdout || '').trim().split('\t');
    const resolvedName = name || login || '';
    const resolvedEmail = email || (id && login ? `${id}+${login}@users.noreply.github.com` : '');
    return { name: resolvedName, email: resolvedEmail };
  } catch {
    return { name: '', email: '' };
  }
}

// Reject a commit-author email that can't be attributed to a real account and
// can't receive mail — a `*@nano.local` (or other non-routable) placeholder
// injected by the launch environment. Such an address produces UNVERIFIED
// commits that look like a person but map to no GitHub user, so the harness must
// never stamp it onto a commit; it falls through to the next identity source
// instead. An EMPTY email is NOT a placeholder — it is an absent field handled
// by ordinary per-field fallthrough, so it does not invalidate its source.
// Matching is trim + case-insensitive.
function isPlaceholderEmail(email) {
  const e = String(email || '').trim().toLowerCase();
  if (!e) return false; // absent — handled by per-field fallthrough, not a placeholder
  const at = e.lastIndexOf('@');
  if (at < 0) return true; // no domain at all — not a routable address
  const local = e.slice(0, at);
  const domain = e.slice(at + 1);
  // Malformed addresses missing a local part (`@example.com`) or a domain
  // (`user@`) can't be routed or attributed either — reject them too.
  if (!local || !domain) return true;
  // Non-routable mDNS/host-local TLDs and the loopback host: unattributable and
  // undeliverable, so never a legitimate commit author.
  return domain === 'localhost'
    || domain.endsWith('.local')
    || domain.endsWith('.internal');
}

// Coerce one identity source into a usable { name, email }. When the source's
// email is a non-routable placeholder we discard the WHOLE candidate (both
// fields) rather than just the email — otherwise a placeholder-derived name
// (e.g. `trial-merge`) would be stitched onto a borrowed email from a lower
// source, forging a Frankenstein author. An empty email is preserved as-is so
// ordinary per-field fill still works (e.g. git supplies a name, gh the email).
// Fields are trimmed so a whitespace-only/space-padded name or email behaves
// like "absent" (empty) rather than a truthy value that would block per-field
// fallthrough and get stamped as an invalid commit identity — this matches
// isPlaceholderEmail, which already normalizes via trim().
function sanitizeIdentity(id) {
  const name = String((id && id.name) || '').trim();
  const email = String((id && id.email) || '').trim();
  if (isPlaceholderEmail(email)) return { name: '', email: '' };
  return { name, email };
}

// Resolve the committer identity the harness stamps onto the cloned workspace.
// Source precedence: explicit GIT_AUTHOR_* env → the operator's global git
// config → the gh-authenticated GitHub user → the `nano-agent` fallback.
// Precedence is per-field only for ABSENT fields (an empty name/email falls
// through to the next source); a source whose email is a non-routable
// placeholder is discarded WHOLE by sanitizeIdentity (name included), so in that
// case its name does not participate in per-field fill (see sanitizeIdentity).
// Preferring the operator's real identity means autonomous commits are authored
// by the human running the fleet (who has signed any CLA) rather than an
// anonymous bot that hasn't; the agent's own authorship is recorded as a PR
// comment (see postAgentAttribution) instead of forged onto the commit. Both the
// git-config and gh lookups are lazy and performed at most once each, and only
// when a higher-precedence source didn't already supply the field — so explicit
// GIT_AUTHOR_* env fully short-circuits them (no `git config`/`gh` spawns, hence
// no added latency or failure modes when the override is present).
// Every candidate source is passed through sanitizeIdentity, so a non-routable
// `*@nano.local` placeholder from ANY source (env, git-global) is discarded and
// falls through to the gh identity / marked bot fallback — never stamped onto a
// commit. `gitIdentity`/`ghIdentity` are injectable for testing.
function resolveCommitterIdentity({ gitIdentity = hostGitIdentity, ghIdentity = ghUserIdentity } = {}) {
  const env = sanitizeIdentity({ name: process.env.GIT_AUTHOR_NAME || '', email: process.env.GIT_AUTHOR_EMAIL || '' });
  let g = null;
  const gitOnce = () => (g ??= sanitizeIdentity(gitIdentity() || {}));
  let gh = null;
  const ghOnce = () => (gh ??= sanitizeIdentity(ghIdentity() || {}));

  const name = env.name || gitOnce().name || ghOnce().name || 'nano-agent';
  const email = env.email || gitOnce().email || ghOnce().email || 'nano-agent@users.noreply.github.com';

  const source =
    (env.name || env.email) ? 'env'
      : (g && (g.name || g.email)) ? 'git-global'
        : (gh && (gh.name || gh.email)) ? 'gh'
          : 'fallback';
  return { name, email, source };
}

// Normalize a repository authRef into one of three intents. Trimming matters so
// a present-but-blank authRef ('' or whitespace) is treated as a misconfiguration
// rather than "absent": absence enables the default/gh fallback, but a blank
// custom ref must NOT silently borrow the operator's gh login.
//   { kind: 'default' }        no custom authRef configured (undefined/null)
//   { kind: 'custom', name }   a non-empty custom authRef (strict)
//   { kind: 'invalid' }        authRef present but blank (config error)
function normalizeAuthRef(authRef) {
  if (authRef === undefined || authRef === null) return { kind: 'default' };
  const trimmed = String(authRef).trim();
  if (trimmed === '') return { kind: 'invalid' };
  return { kind: 'custom', name: trimmed };
}

// The env-var NAME the github clone/push credential is forwarded to the harness
// under. Single source of truth so `resolveJobSecrets` (which builds the
// `resolved` secret map) and the clone-recovery rotation glue (which keeps that
// map in sync when the token rotates) can NEVER drift on the key: a custom
// authRef uses its own name; the default github credential uses GITHUB_TOKEN.
// Returns null when no credential is forwarded (a non-github provider with no
// custom ref, or a blank/invalid authRef).
/** #470: resolved secrets that are GitHub credentials (token names + authRef) — never other secretRefs. */
export function activationSecretCredValues(resolved, envelope) {
  const names = brokerTokenStripNames({ brokerActive: true, authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }), env: {} });
  const out = [];
  for (const n of names) { const v = resolved?.[n]; if (typeof v === 'string' && v) out.push(v); }
  return out;
}

function ghCredentialEnvName({ provider, authRef }) {
  const prov = provider || 'github';
  const ref = normalizeAuthRef(authRef);
  if (ref.kind === 'invalid') return null;
  if (ref.kind === 'custom') return ref.name;
  return prov === 'github' ? 'GITHUB_TOKEN' : null;
}

// When clone recovery ROTATES the cache-derived credential during provisioning
// (a stale gh token re-read after an auth failure), the `resolved` secret map —
// built BEFORE provisioning and later forwarded to the harness as `secretEnv` —
// still holds the STALE token, so an allowPr harness's own `gh`/`git` runs would
// use a credential the clone already proved dead (Copilot review on #293). Sync
// the map so it hands the harness the SAME credential provisioning just adopted.
// Guard rails: only a 'gh-cache'-sourced credential may be swapped (an explicit
// `env`/`custom` identity is deliberate and never silently replaced), only when
// a token actually exists, and ONLY when that key was already forwarded (never
// inject a brand-new secret the job did not request). Pure: mutates and returns
// `resolved`.
function applyRotatedGhCredential({ resolved, provider, authRef, source, token }) {
  if (!resolved || source !== 'gh-cache' || !token) return resolved;
  const key = ghCredentialEnvName({ provider, authRef });
  if (key && Object.prototype.hasOwnProperty.call(resolved, key)) resolved[key] = token;
  return resolved;
}

// Resolve the github clone/push credential AND record where it came from. The
// default credential (env GITHUB_TOKEN) falls back to the gh CLI's stored token
// so `gh auth login` setups work without exporting GITHUB_TOKEN. A custom
// `authRef` is honored strictly (env/secret resolver only, no gh fallback) so a
// misconfigured named secret surfaces as missing rather than silently borrowing
// the operator's gh login. An authRef that is present but blank is a
// misconfiguration and yields no token (never the gh fallback). `ghAuthToken`
// is injectable for testing.
// The returned `source` matters downstream: the #293 auth-failure recovery
// (force-re-read `gh auth token`, retry once — NON-destructive, never drops the
// cache first) is only legitimate when
// the token CAME from that cache ('gh-cache'). Retrying an explicit
// GITHUB_TOKEN ('env') or a custom authRef ('custom') failure with the
// operator's unrelated gh login would silently swap the configured identity
// mid-job (Copilot review on #293), so those sources never take the fallback.
// A DEFAULT github lookup that found NO cached gh token ALSO reports
// 'gh-cache' (with `token: null`) rather than 'none': it is still the gh-cache
// credential path, merely a cache MISS. Tagging it 'gh-cache' keeps the
// clone/push auth-failure recovery ELIGIBLE so a worker that cached
// "logged out" can still self-heal (a forced re-read recovers null → fresh
// token after the operator runs `gh auth login`) instead of failing the job
// anonymous and waiting for the periodic TTL refresh (Copilot review on #293).
// 'none' is reserved for a non-github provider and an invalid/blank authRef —
// neither may borrow the gh login.
// Returns { token, source: 'env' | 'custom' | 'gh-cache' | 'none' }.
function githubCloneTokenWithSource({ provider, authRef, secretResolver, ghAuthToken = ghAuthTokenFromCli }) {
  const prov = provider || 'github';
  const ref = normalizeAuthRef(authRef);
  if (ref.kind === 'invalid') return { token: null, source: 'none' };
  const usesDefault = prov === 'github' && ref.kind === 'default';
  const name = ref.kind === 'custom' ? ref.name : (prov === 'github' ? 'GITHUB_TOKEN' : null);
  const resolved = name ? (secretResolver.resolve(name) || null) : null;
  if (resolved) return { token: resolved, source: ref.kind === 'custom' ? 'custom' : 'env' };
  if (!resolved && usesDefault) {
    const token = ghAuthToken() || null;
    // A hit AND a miss both report 'gh-cache' (see the header): the miss keeps
    // the auth-failure recovery eligible so a post-`gh auth login` forced
    // re-read can still recover this job.
    return { token, source: 'gh-cache' };
  }
  return { token: null, source: 'none' };
}

// Resolve the github clone/push credential. The default credential (env
// GITHUB_TOKEN) falls back to the gh CLI's stored token so `gh auth login`
// setups work without exporting GITHUB_TOKEN. A custom `authRef` is honored
// strictly (env/secret resolver only, no gh fallback) so a misconfigured named
// secret surfaces as missing rather than silently borrowing the operator's gh
// login. An authRef that is present but blank is a misconfiguration and yields no
// token (never the gh fallback). `ghAuthToken` is injectable for testing.
// Returns a token or null. (Callers that need the credential's SOURCE — e.g. to
// gate the #293 gh-token auth-failure retry — use githubCloneTokenWithSource.)
function githubCloneToken({ provider, authRef, secretResolver, ghAuthToken = ghAuthTokenFromCli }) {
  return githubCloneTokenWithSource({ provider, authRef, secretResolver, ghAuthToken }).token;
}

// Clone repo into <runDir>/workspace and check out / create the working branch.
// Returns { workspaceDir, gitEnv, startSha, workingBranch, remote }. Throws a
// ProvisionError (token-redacted) on any git failure so the caller can shed.
//
// Conventional default-branch names. provisionRepo resolves the remote's ACTUAL default
// (origin/HEAD / ls-remote --symref) where it can, but when that resolution fails it
// conservatively treats these names as base-like so a checked-out branch that is very
// likely the shared base is fallback-branched rather than pushed onto directly. Kept in
// lockstep with agent-resume.mjs's CONVENTIONAL_BASE_BRANCHES so the provisioning and
// resume sides agree on which no-create push targets are recoverable (#270).
const CONVENTIONAL_BASE_BRANCHES = new Set(['main', 'master']);

function provisionRepo({ envelope, token, runDir, runId, timeoutMs = 120_000, logger = null, corr = '', abortSignal = null, credentialSource = null, _runGit = null }) {
  // Test-only seam mirroring finalizeGit: route every git call through `runGitFn` so a
  // deterministic test can observe the per-call timeouts drawn from the shared
  // provisioning budget below. Defaults to the module `runGit` (production unchanged).
  let runGitFn = _runGit || runGit;
  // #222: the git ops below are blocking spawnSync calls that cannot observe an
  // AbortSignal mid-call, so provisioning is made signal-aware by rechecking
  // BETWEEN operations: if a lock-loss race won, bail before the NEXT side effect
  // (the sha fetch/checkout, base fetch, or config writes) instead of pressing on.
  // The throw is a ProvisionError so the callsite's existing catch reaps the clone;
  // that catch rechecks the same signal and returns WITHOUT settling.
  const throwIfAborted = (stage) => {
    if (abortSignal && abortSignal.aborted === true) {
      throw new ProvisionError(`provisioning aborted during ${stage} — lease loss/force-stop won the race`);
    }
  };
  const repo = envelope.repository;
  if (!repo || !repo.url) throw new ProvisionError('repository.url is required to provision a workspace');
  // #229: correlation suffix so git provisioning lines can be joined to the job /
  // AgentInstance / relay channels (git logs carried no elementInstanceKey before).
  const cs = corr ? ` [${corr}]` : '';
  const workspaceDir = join(runDir, 'workspace');
  // #222: honor an ALREADY-aborted signal at the seam ENTRY, before the first repo
  // side effects (the askpass helper write and the clone). Without this, a signal
  // that flipped before provisionRepo was even called still wrote the askpass helper
  // and ran `git clone` before the first `throwIfAborted('post-clone')` fired — the
  // caller's gate has a race window, so the exported provisioning seam must refuse an
  // already-lost lease without starting any repository side effect.
  throwIfAborted('entry');
  const askpass = writeAskpass(runDir, token);
  // `let` (not const): the #293 clone auth-failure retry swaps in a FRESH token
  // (rewritten askpass + GIT_TOKEN) and re-runs the clone with an updated env.
  let gitEnv = {
    ...process.env,
    GIT_TERMINAL_PROMPT: '0',
    GIT_CONFIG_NOSYSTEM: '1',
    // #283: the headless editor no-ops (GIT_EDITOR/GIT_SEQUENCE_EDITOR/EDITOR/
    // VISUAL = `:`). Single source of truth is EDITOR_NOOP_ENV; runAgentJob
    // also applies it unconditionally at its boundary so repo-less host jobs and
    // container jobs get it too. Keeping a copy here means finalizeGit's own
    // rebase (which runs with this gitEnv) stays non-interactive, and an operator
    // can still override per-run via profile/setup env (those layer on top of the
    // git base in the harness env).
    ...EDITOR_NOOP_ENV,
  };
  // Drop any inherited askpass helpers so a no-token ("anonymous") clone can't
  // authenticate with host-provided credentials. We re-set GIT_ASKPASS below
  // only when we minted our own token-backed helper.
  delete gitEnv.GIT_ASKPASS;
  delete gitEnv.SSH_ASKPASS;
  if (askpass) {
    gitEnv.GIT_ASKPASS = askpass;
    gitEnv.GIT_TOKEN = token;
  } else {
    // No token ⇒ honor the documented "anonymous" guarantee strictly: neutralize
    // the user's global git config too, so knobs like http.<url>.extraHeader
    // (added by `gh auth setup-git`) or url.<...>.insteadOf can't silently inject
    // operator credentials. Only done on the anonymous path — token-backed jobs
    // keep global config (e.g. http.proxy for reaching the remote).
    gitEnv.GIT_CONFIG_GLOBAL = devNull;
  }

  const branchName = repo.ref || envelope.branch?.base || '';
  // A raw commit is requested ONLY via the dedicated `repository.sha` field —
  // the sole unambiguous way to pin a commit. `ref` (→ `branchName`) is ALWAYS a
  // branch/tag name and is passed to `git clone --branch`; there is no hex
  // heuristic, so a legitimately hex-named branch like `deadbeef` is cloned as a
  // branch, not misread as a SHA. When a `sha` is given we clone `branchName`
  // (if any — the branch that should contain it) then fetch + detach onto it.
  const commitSha = repo.sha || '';
  // `sha` pins a raw commit and is passed to `git fetch origin <sha>` /
  // `git checkout --detach <sha>`. Validate it is a hex commit id (7–40 chars)
  // before use: this fails a misconfigured envelope fast and, because a hex id
  // can never start with `-`, forecloses a value being (mis)parsed as a git
  // option.
  if (commitSha && !/^[0-9a-f]{7,40}$/i.test(commitSha)) {
    throw new ProvisionError(`invalid repository.sha ${JSON.stringify(commitSha)} — expected a hex commit id (7–40 chars)`);
  }
  const isSha = !!commitSha;
  // Per-envelope timeout override (backstop for giant monorepos that approach the
  // default cap even when shallow); falls back to the caller-supplied timeout.
  const effectiveTimeoutMs = (repo.cloneTimeoutMs && repo.cloneTimeoutMs > 0) ? repo.cloneTimeoutMs : timeoutMs;
  // Cumulative provisioning lease budget (advisory: provisioning runs under a
  // supervisor heartbeat that CANNOT fire during the blocking spawnSync git calls
  // below). The clone PLUS the added network probes (ls-remote --symref default-branch
  // probe, the base-snapshot ls-remote, the base fetch) each formerly claimed their OWN
  // full `effectiveTimeoutMs`, so their SUM could exceed the recovery lease (default
  // 300s) and get the job REDELIVERED before the harness even started. Bound them all
  // against ONE shared deadline instead: the clone draws the full budget first (it is
  // the dominant cost and stays a retryable ProvisionError on timeout), and each
  // subsequent op takes only the REMAINING slice — so the cumulative provisioning
  // wall-time is capped by a single budget, not N×120s. A near-exhausted budget makes
  // the best-effort probes fail fast (clamped to 1ms) rather than blocking past the
  // lease; the base-snapshot/default-branch probes already degrade safely (fail-closed
  // / baseSnapshotUnknown) when they cannot complete.
  const provDeadline = Date.now() + effectiveTimeoutMs;
  const provTimeoutMs = () => Math.max(1, Math.min(effectiveTimeoutMs, provDeadline - Date.now()));
  const cloneArgs = [...credArgs(), 'clone', '--no-tags'];
  if (repo.depth && repo.depth > 0) cloneArgs.push('--depth', String(repo.depth));
  // `--single-branch` restricts the fetch to just `ref` — a plain `clone --branch`
  // still downloads every branch and all history. `--depth` implies this, but
  // honor it independently for a full-history single-branch clone.
  if (repo.singleBranch) cloneArgs.push('--single-branch');
  // Partial (blob-filtered) clone: full commit graph, lazy blobs — best fit for
  // reviewing a PR on a monorepo where a full checkout blows the timeout.
  if (repo.filter) cloneArgs.push(`--filter=${repo.filter}`);
  if (repo.submodules) cloneArgs.push('--recurse-submodules');
  if (branchName) cloneArgs.push('--branch', branchName);
  const remote = authUrl(repo.url, repo.provider || 'github', !!token);
  cloneArgs.push(remote, workspaceDir);

  const clone = runGitFn(cloneArgs, { env: gitEnv, timeoutMs: provTimeoutMs() });
  if (clone.status !== 0) {
    if (clone.timedOut) {
      // Preserve whatever git managed to print before SIGTERM (plus exit/signal
      // context) so a timeout is still diagnosable, not an opaque wall-clock hit.
      const detail = gitErrorDetail(clone, token);
      const detailNote = detail && detail !== 'unknown error' ? ` — last git output: ${detail}` : '';
      throw new ProvisionError(`git clone timed out after ${effectiveTimeoutMs}ms — the repo may be too large, or the network stalled; raise the timeout (repository.cloneTimeoutMs in the envelope, or the worker's --clone-timeout flag) or scope the clone with filter/singleBranch/depth${detailNote}`);
    }
    const detail = gitErrorDetail(clone, token);
    // #293: an AUTH failure here usually means the cached gh token went stale
    // (the operator re-logged in / rotated it after this worker primed). Force a
    // fresh re-read and retry the clone ONCE with it before reporting failure —
    // a rotated credential self-heals instead of shedding the job. Only when the
    // re-read yields a token DIFFERENT from the one that failed (a same-token
    // retry can't fix a genuine permission denial). The recovery is
    // NON-DESTRUCTIVE (see recoverGhTokenAfterAuthFailure): it never invalidates
    // the cache first, so a transiently-failing re-read can't erase a still-valid
    // — possibly newer — cached credential (Copilot review on #294). The retry
    // re-runs the whole clone with the new token threaded through the askpass
    // env, re-anchored to the remaining provisioning budget.
    // GATED on the credential's SOURCE (Copilot review on #293): this fallback
    // replaces the failed token with the operator's `gh auth token`, so it is
    // only legitimate when the failed token CAME from that same gh cache
    // ('gh-cache'). An explicit GITHUB_TOKEN ('env') or custom authRef
    // ('custom') is a deliberately configured identity — silently swapping it
    // for the operator's gh login would violate githubCloneToken's documented
    // precedence and could act as a different identity, so those sources fail
    // without the gh retry.
    // The `token` guard is deliberately ABSENT (Copilot review on #293): a
    // default gh-cache MISS (token null, source 'gh-cache') is eligible too, so
    // a worker that cached "logged out" recovers null → fresh token after the
    // operator runs `gh auth login` instead of failing the job anonymous. That
    // recovery must REBUILD the credential plumbing the anonymous path omitted
    // (the askpass helper, GIT_ASKPASS/GIT_TOKEN, and the username-embedded
    // remote) — a bare GIT_TOKEN swap leaves the clone unauthenticated.
    if (credentialSource === 'gh-cache' && isGitAuthFailure(detail)) {
      const fresh = recoverGhTokenAfterAuthFailure(token, { budgetMs: provTimeoutMs() });
      if (fresh) {
        logger?.info?.(`git clone auth failed${cs} — the cached gh token may be stale; re-read it (${describeGhAuthToken(ghAuthTokenInfo())}) and retrying the clone once`);
        throwIfAborted('clone-auth-retry');
        // Rebuild the credential env for the fresh token. On the null→fresh
        // recovery the original env was the ANONYMOUS one (no askpass helper,
        // GIT_CONFIG_GLOBAL neutralized), so re-mint the askpass helper and
        // restore global config; on a stale-token rotation this is a no-op
        // re-point of the same GIT_TOKEN.
        const retryEnv = { ...gitEnv, GIT_TOKEN: fresh };
        const retryAskpass = writeAskpass(runDir, fresh);
        if (retryAskpass) {
          retryEnv.GIT_ASKPASS = retryAskpass;
          // The anonymous path set GIT_CONFIG_GLOBAL=/dev/null so a no-token
          // clone can't inherit operator credentials; the fresh token is ours,
          // so global config (e.g. http.proxy) may apply again.
          delete retryEnv.GIT_CONFIG_GLOBAL;
        }
        // Rebuild the clone argv so the remote carries the fresh credential's
        // username (authUrl embeds x-access-token only when a token is present);
        // the anonymous remote had no username, so git would never consult the
        // askpass helper for it. `workspaceDir` stays last; the remote is the
        // argument immediately before it (cloneArgs.push(remote, workspaceDir)).
        const retryCloneArgs = cloneArgs.slice();
        retryCloneArgs[retryCloneArgs.length - 2] = authUrl(repo.url, repo.provider || 'github', true);
        const retry = runGitFn(retryCloneArgs, { env: retryEnv, timeoutMs: provTimeoutMs() });
        if (retry.status === 0) {
          // Adopt the fresh token for the REST of provisioning + the returned
          // gitEnv (finalizeGit pushes with it) so the whole job runs on the
          // rotated credential.
          token = fresh;
          gitEnv = retryEnv;
          return provisionRepoAfterClone();
        }
        throw new ProvisionError(`git clone failed after a fresh gh token retry: ${gitErrorDetail(retry, fresh)}`);
      }
    }
    throw new ProvisionError(`git clone failed: ${detail}`);
  }
  return provisionRepoAfterClone();

  // Everything after a successful clone — hoisted into a closure so the
  // auth-retry path above re-enters it without duplicating the body. The clone
  // result itself is not read below (only its success mattered); the workspace
  // on disk is the real output.
  function provisionRepoAfterClone() {

  // #222: the clone (the dominant blocking op and the first repo side effect) is
  // done. Recheck the abort signal before the remaining side effects/network ops
  // (sha fetch+checkout, base fetch, config writes) so a lock-loss race that won
  // during the clone stops here rather than compounding the wasted work.
  throwIfAborted('post-clone');

  if (isSha) {
    // The SHA may not be present under a shallow clone of the branch — fetch it
    // explicitly (best effort), then check it out (detached HEAD).
    const fetch = runGitFn([...credArgs(), 'fetch', '--no-tags', 'origin', commitSha], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    // #222: the fetch above is its own blocking network op — recheck the abort signal
    // BEFORE the checkout mutates the working tree, so a lock-loss race that won while
    // `git fetch origin <sha>` was blocking stops here (cleanup/no-settle path) rather
    // than running `git checkout --detach` and continuing to mutate the throwaway repo
    // after cancellation.
    throwIfAborted('post-sha-fetch');
    const co = runGitFn(['checkout', '--detach', commitSha], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (co.status !== 0) {
      // Combine the fetch + checkout output (the real reason often lives in the
      // fetch), and annotate a fetch timeout explicitly so a slow `git fetch
      // origin <sha>` is not misread as an opaque checkout failure.
      const fetchNote = fetch.timedOut ? ` (preceding git fetch origin ${commitSha} timed out after ${effectiveTimeoutMs}ms)` : '';
      throw new ProvisionError(`git checkout ${commitSha} failed: ${gitErrorDetail([fetch, co], token, 300)}${fetchNote}`);
    }
  }

  // #222: recheck before the base-fetch network probes (another blocking op set).
  throwIfAborted('pre-base-fetch');

  // Optional base fetch: with a single-branch/shallow clone the head has no base
  // and no merge-base, so a naive `git diff <base>` fails. When a base branch or
  // sha is supplied, fetch it (respecting depth/filter) into a remote-tracking
  // ref so the harness can compute `git diff origin/<base>...HEAD`. Best-effort:
  // a failed base fetch is recorded, not fatal (the head clone still succeeded).
  //
  // Snapshot the CONFIGURED base's clone-time tip BEFORE the optional base fetch
  // below, so finalizeGit's pre-push base-advanced staleness check anchors on a
  // genuine clone-time baseline. The explicitly-configured base is `branch.base`
  // (or `repository.baseRef`); anything else `effectiveBase` (below) resolves to is
  // the ref the CLONE itself landed on, whose `origin/<base>` is present locally and
  // read directly there. This pre-fetch snapshot guards two hazards:
  //   * a baseRef fetch fast-forwards refs/remotes/origin/<baseRef>, so reading that
  //     remote-tracking ref AFTER the fetch records the already-advanced tip and
  //     under-counts a real base advance (suppressed advisory 4433); and
  //   * a single-branch clone of a DIFFERENT ref has NO local origin/<base>, so the
  //     baseline must come from the remote — and taking that `ls-remote` AFTER the
  //     fetch lets a base advance in the fetch→query window slip into the baseline
  //     (TOCTOU under-count). Doing it PRE-fetch pins the true clone-time tip.
  // Capture the LOCAL remote-tracking tip when present (full clone, cheap, no
  // network); else query the remote ONCE, pre-fetch. A BRANCH base yields a SHA (the
  // baseline finalizeGit measures against); a TAG/absent base yields empty (tags are
  // immutable → the staleness skip is correct); a failed remote query leaves the
  // baseline UNKNOWN so finalizeGit reports it explicitly rather than silently
  // skipping (covers an explicit `branch.base` single-branch clone too, not only
  // `repository.baseRef`).
  const configuredBase = envelope.branch?.base
    || (repo.baseRef && !String(repo.baseRef).startsWith('-') ? String(repo.baseRef) : '');
  let baseCloneSnapshot = null;    // pre-fetch clone-time baseline SHA (null ⇒ none)
  let baseSnapshotUnknown = false; // remote query failed ⇒ baseline cannot be confirmed
  if (configuredBase && !String(configuredBase).startsWith('-')) {
    const local = runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${configuredBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (local.status === 0 && (local.stdout || '').trim()) {
      baseCloneSnapshot = (local.stdout || '').trim();
    } else {
      const ls = runGitFn([...credArgs(), 'ls-remote', '--heads', 'origin', `refs/heads/${configuredBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (ls.status === 0) {
        baseCloneSnapshot = ((ls.stdout || '').trim().split(/\s+/)[0] || '') || null; // branch → baseline; empty → tag/absent (skip)
      } else {
        baseSnapshotUnknown = true; // network failure — cannot confirm branch vs tag
      }
    }
  }
  // #222: the pre-base-fetch snapshot probe above can itself BLOCK on the network
  // (the `ls-remote --heads` fallback when there is no local `origin/<base>`), so
  // `pre-base-fetch` (before the probe) is too early to cover an abort that wins
  // DURING it. Recheck here — after the snapshot probe, before the OPTIONAL base
  // fetch below — so a lock-loss race that landed while the snapshot ls-remote was
  // blocking stops before the base fetch mutates the throwaway repo (thread 4389).
  throwIfAborted('pre-base-fetch-op');
  let base = '';
  let baseFetchError;
  // `baseRef` (branch/tag) and `baseSha` (raw commit) are mutually exclusive — a
  // caller picks one. If BOTH are set the envelope is ambiguous, so rather than
  // silently preferring one (a surprising `base...head` diff), skip the base
  // fetch and record a non-fatal diagnostic so the misconfiguration is visible.
  if (repo.baseSha && repo.baseRef) {
    baseFetchError = `ambiguous base: both baseRef (${repo.baseRef}) and baseSha (${repo.baseSha}) set — provide only one`;
  } else {
    const baseTarget = repo.baseSha || repo.baseRef;
    if (baseTarget) {
      const isBaseSha = !!repo.baseSha;
      const fetchArgs = [...credArgs(), 'fetch', '--no-tags'];
      if (repo.depth && repo.depth > 0) fetchArgs.push('--depth', String(repo.depth));
      if (repo.filter) fetchArgs.push(`--filter=${repo.filter}`);
      if (isBaseSha) {
        // A raw sha can't be mapped to a stable name — fetch it (updates FETCH_HEAD)
        // and expose the sha itself as the diff base.
        fetchArgs.push('origin', baseTarget);
        base = baseTarget;
      } else {
        // Map the branch onto refs/remotes/origin/<baseRef> so `origin/<base>`
        // resolves for the reviewer even on a single-branch clone.
        fetchArgs.push('origin', `+${baseTarget}:refs/remotes/origin/${baseTarget}`);
        base = `origin/${baseTarget}`;
      }
      const bf = runGitFn(fetchArgs, { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (bf.status !== 0) {
        // Name the base target (branch vs sha) so the warning is actionable when
        // multiple refs are in play, and preserve git's output/context in both the
        // timeout and non-timeout paths.
        const baseLabel = `${isBaseSha ? 'sha' : 'branch'} ${baseTarget}`;
        base = '';
        baseFetchError = bf.timedOut
          ? `base fetch (${baseLabel}) timed out after ${effectiveTimeoutMs}ms: ${gitErrorDetail(bf, token, 300)}`
          : `base fetch (${baseLabel}) failed: ${gitErrorDetail(bf, token, 300)}`;
      }
    }
  }

  // #222: the base-fetch group above is the last blocking NETWORK op set. Recheck the
  // abort signal BEFORE the committer-config writes (which mutate .git/config) so a
  // lock-loss race that won while the base fetch / snapshot probes were blocking stops
  // here rather than mutating the throwaway repo's config after cancellation.
  throwIfAborted('post-base-fetch');

  // Give the harness a committer identity in case it commits (many do). Prefer
  // the operator's real identity (git global / gh user) over the `nano-agent`
  // fallback so autonomous commits are authored by the human running the fleet —
  // who has signed any CLA — instead of an anonymous bot. The agent's authorship
  // is instead recorded as a PR comment (postAgentAttribution). Set via repo-
  // level config, which overrides global, so the identity is deterministic.
  const committer = resolveCommitterIdentity();
  // #222: `resolveCommitterIdentity()` runs blocking git/gh identity probes and the
  // two `git config` writes below MUTATE .git/config, so `post-base-fetch` (before
  // the identity resolution) is not the last gate. Recheck after identity resolution
  // and around each config write so an abort that wins during any of them stops
  // before starting the next blocking op rather than mutating the throwaway repo's
  // config after cancellation (suppressed advisory 4389).
  throwIfAborted('post-committer-identity');
  runGitFn(['config', 'user.name', committer.name], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  throwIfAborted('post-committer-name');
  runGitFn(['config', 'user.email', committer.email], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  throwIfAborted('post-committer-config');
  // Config alone is not enough: git honours GIT_AUTHOR_*/GIT_COMMITTER_* OVER
  // user.name/user.email config, so a placeholder GIT_AUTHOR_EMAIL inherited from
  // the launch environment (e.g. `trial-merge@nano.local`) would still be stamped
  // onto commits even though we just wrote a clean identity into config. Pin all
  // four env vars to the resolved (already placeholder-sanitized) identity so
  // EVERY commit — finalizeGit's own rebase commits (which run with gitEnv) and
  // the harness's commits (extraEnv below carries these into harnessEnv) — uses
  // it deterministically, and a non-routable `*@nano.local` author can never be
  // written. When GIT_AUTHOR_* already held a real identity, resolveCommitterIdentity
  // returned it verbatim, so this is a no-op in that case.
  gitEnv.GIT_AUTHOR_NAME = committer.name;
  gitEnv.GIT_AUTHOR_EMAIL = committer.email;
  gitEnv.GIT_COMMITTER_NAME = committer.name;
  gitEnv.GIT_COMMITTER_EMAIL = committer.email;

  // Determine the working branch. With branch.create we make a real branch.
  // Otherwise we're on whatever the clone checked out: a branch only if
  // rev-parse resolves a symbolic name — a tag/sha leaves detached HEAD, in
  // which case there is NO branch to push and workingBranch stays null so
  // finalizeGit skips the push/PR reconcile instead of pushing a bogus ref.
  const log = logger || getLogger();
  // Fold the CONFIGURED base ref (`repository.baseRef`) in ahead of the checked-out
  // ref so the fallback branch NAME and the "configured base" log identify the ACTUAL
  // base. Real PR envelopes carry the base as `repository.baseRef` (not branch.base),
  // so without this the split shape (ref='feat/x' + baseRef='main', no branch.create)
  // named the fallback after the FEATURE ref (`nano/agent-work/feat-x-…`) and logged
  // 'feat/x' as the configured base even though `effectiveBase` (below) is 'main'
  // (suppressed advisory 4317). This is observability only — the #231 guard already
  // compares against `effectiveBase`, which folds the same value.
  const configuredBaseRef = repo.baseRef && !String(repo.baseRef).startsWith('-') ? String(repo.baseRef) : '';
  const baseBranchName = envelope.branch?.base || configuredBaseRef || branchName || '';
  const wantPush = coerceBool(envelope.branch?.push, true);
  let workingBranch = null;
  let fallbackBranch = false;
  // Cut a fresh, uniquely-named work branch off the base so commits are NEVER made
  // directly on the base branch (issue #231). Being new on the remote it always
  // fast-forwards, and its name rides back in the result envelope (env.branch) so
  // the process model can still find the work. Prefer the run's UUID (`runId`)
  // over `basename(runDir)` for the unique suffix: the latter is only unique within
  // this worker incarnation's namespace, so two workers could mint the same
  // `run-XXXXXX` basename and collide on a repo-wide remote ref (non-ff strand);
  // the UUID is globally unique. (`basename(runDir)` remains a fallback for the
  // direct-call unit tests that do not thread a runId.)
  // What the clone actually landed on: a branch only if HEAD is a SYMBOLIC ref —
  // a tag/sha leaves detached HEAD, in which case there is NO branch to push and
  // workingBranch stays null. Read it with `git symbolic-ref -q HEAD` (the FULL
  // ref, then strip `refs/heads/`), NOT `git rev-parse --abbrev-ref HEAD`: when a
  // TAG shares the branch's name (e.g. refs/tags/v1 alongside refs/heads/v1),
  // `--abbrev-ref` disambiguates by emitting the qualified 'heads/v1', which would
  // be recorded as `checkedOut` and make the returned `baseBranch` and the pre-push
  // staleness fetch target 'refs/heads/heads/v1' instead of the real base (thread
  // 4344, mirroring finalizeGit's same fix). `symbolic-ref` returns the full,
  // unambiguous ref and exits nonzero for a DETACHED HEAD → symName '' → no branch.
  const symref = runGitFn(['symbolic-ref', '-q', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  // A TIMEOUT (or spawn failure) on a MANDATORY branch-state probe must NOT be
  // misread as "detached/unborn HEAD" — under the shared provisioning budget a
  // nearly-exhausted deadline can time this probe out, and classifying that as
  // detached would return `workingBranch=null`, make `finalizeGit` SKIP the push, and
  // let the harness commit directly on the real base while the workspace is reaped:
  // silent work loss (issue #231). `runGit` surfaces a timeout as `timedOut` and a
  // spawn failure as a null status; a GENUINE detached/unborn HEAD exits 1 (a real,
  // completed status) and is unaffected. Throw a retryable ProvisionError so the job
  // is REDELIVERED instead of losing work.
  const probeFailedToRun = (r) => r.timedOut === true || r.status === null;
  if (probeFailedToRun(symref)) throw new ProvisionError(describeGitFailure('git symbolic-ref -q HEAD', symref, { token, timeoutMs }));
  const symRef = symref.status === 0 ? ((symref.stdout || '').trim()) : '';
  const symName = symRef.startsWith('refs/heads/') ? symRef.slice('refs/heads/'.length) : '';
  // A symbolic HEAD can still be UNBORN (freshly cloned EMPTY repo — a branch ref
  // pointing at no commit yet). A DETACHED checkout (tag/sha) has no symbolic ref at
  // all, but an UNBORN branch does become pushable the moment the agent makes the
  // first commit. Separate the committed vs unborn case by whether HEAD resolves to
  // a commit, so an empty-repo job is not mis-classified as detached (which would
  // skip the push and silently strand that first commit, issue #231 work-loss).
  const headProbe = runGitFn(['rev-parse', '--verify', '--quiet', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  if (probeFailedToRun(headProbe)) throw new ProvisionError(describeGitFailure('git rev-parse --verify --quiet HEAD', headProbe, { token, timeoutMs }));
  const headHasCommit = headProbe.status === 0;
  const checkedOut = (symName && headHasCommit) ? symName : null; // null ⇒ detached HEAD or unborn branch
  const unbornBranch = (symName && !headHasCommit) ? symName : null;
  // The base we must never commit-and-push onto. Derive it ONLY from an explicit
  // `branch.base` or a SYMBOLIC checked-out/unborn branch — never from
  // `repository.ref`, which may be a TAG: a tag clone leaves detached HEAD
  // (checkedOut null), and if `branch.create` happened to equal that tag the old
  // `baseBranchName`-derived compare would make the guard below skip the explicit
  // checkout, leaving workingBranch null and silently skipping the push. When both
  // branch.base and repository.ref are omitted, fall back to the actually
  // checked-out ref (e.g. the remote default 'main') so an explicit
  // branch.create='main' can't slip past the guard (=== '' is false) and commit
  // directly on default — and to the UNBORN branch name for an empty-repo clone
  // (checkedOut null) so branch.create equal to the symbolic default ('master')
  // is likewise treated as the base and cut a fallback instead of committing on it.
  //
  // When `repository.sha` DETACHES HEAD (checkedOut AND unbornBranch both null) the
  // clone still landed on `repository.ref` (`branchName`) first. If that ref names a
  // REAL remote branch (e.g. ref=main + sha=<main commit> + branch.create=main), the
  // create equals a base branch and honouring the `checkout -B main` path would
  // commit and push DIRECTLY onto the base — the #231 hazard (thread 4344). Resolve
  // whether the detached ref is a remote branch and, if so, fold it into the base so
  // the guard cuts a fallback. A TAG leaves no `refs/remotes/origin/<ref>` (tags land
  // under refs/tags and are excluded by `--no-tags`), so the detached-tag case is
  // unaffected — it is exactly the branch case that must not be treated the same.
  let refBaseBranch = '';
  if (!checkedOut && !unbornBranch && branchName && !branchName.startsWith('-')) {
    const rb = runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${branchName}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (rb.status === 0 && (rb.stdout || '').trim()) refBaseBranch = branchName;
  }
  // A `repository.sha` clone with NO `repository.ref` (branchName empty) still lands
  // on the remote's DEFAULT branch before detaching, so an explicit branch.create
  // naming that default (e.g. create='main') would slip past the guard below (=== ''
  // is false) and commit/push DIRECTLY onto the base — the #231 hazard, but with no
  // ref to name it (thread 4378). Resolve the remote's default branch from
  // origin/HEAD so it too counts as a base the guard must refuse to commit onto.
  if (!refBaseBranch && !checkedOut && !unbornBranch && !branchName) {
    const dh = runGitFn(['rev-parse', '--abbrev-ref', 'origin/HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (dh.status === 0) {
      const def = (dh.stdout || '').trim().replace(/^origin\//, '');
      if (def && def !== 'HEAD' && !def.startsWith('-')) refBaseBranch = def;
    }
  }
  // Fold the CONFIGURED base ref (`repository.baseRef`, the documented base) into the
  // effective base ahead of the checked-out ref. Real PR envelopes carry the base as
  // `repository.baseRef` (not `branch.base`), so without this the chain fell through
  // to `checkedOut` (the FEATURE ref) and the guard treated an explicit
  // `branch.create` that names the real base as an ordinary work branch — committing
  // and pushing directly onto the base (the #231 hazard) AND making the pre-push
  // staleness check watch the feature ref instead of the base (thread/advisory 4378).
  const effectiveBase = (envelope.branch?.base || '') || configuredBaseRef || checkedOut || unbornBranch || refBaseBranch || '';
  const cutFallbackBranch = (landedOn) => {
    const uniq = runId || basename(runDir);
    // Name the fallback segment for the REAL base/default the commit would have raced,
    // NOT the ref the clone happens to sit on. When the clone is DETACHED at a tag/SHA
    // and no base was configured, `baseBranchName` is derived from `branchName` (the
    // TAG), so an explicit `branch.create` equal to the remote default routes here with
    // an empty `effectiveBase` and would mislabel the recovery branch
    // `nano/agent-work/<tag>-…` instead of `<default>-…` (advisory: tag-base mislabels
    // fallback branch). Prefer the resolved `effectiveBase`/`remoteDefaultBranch` ahead
    // of `baseBranchName` so the segment names the real default/base, falling back to
    // the landed ref only when neither resolved.
    const baseSeg = effectiveBase || remoteDefaultBranch || baseBranchName || landedOn || 'base';
    const fb = `nano/agent-work/${sanitizeBranchSegment(baseSeg)}-${sanitizeBranchSegment(uniq)}`;
    const cb = runGitFn(['checkout', '-B', fb], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (cb.status !== 0) throw new ProvisionError(describeGitFailure(`git checkout -B ${fb}`, cb, { token, timeoutMs }));
    workingBranch = fb;
    fallbackBranch = true;
    // Name the branch the commit WOULD have landed on had the fallback not been cut.
    // When an explicit branch.create is present (and recognized as the base/default),
    // the unguarded path would have checked out and committed on that REQUESTED create
    // ref, NOT the ref the clone currently sits on (`landedOn`): e.g. ref=feat/x +
    // branch.create=main lands on 'feat/x' at clone but would have committed on 'main'.
    // Reporting `landedOn` alone mislabels that case (advisory: fallback-branch warning
    // names the wrong branch), so prefer `explicitCreate` when set. Also surface the
    // resolved effective/default base so the recovery diagnostic points at the branch
    // the commit would ACTUALLY have landed on and the base it would have raced.
    const wouldLandOn = explicitCreate || landedOn;
    const resolvedBase = (remoteDefaultBranch && (explicitCreate === remoteDefaultBranch || defaultUnverified))
      ? remoteDefaultBranch
      : (effectiveBase || baseBranchName || '(unknown)');
    log.warn?.(`provisionRepo${cs}: work would otherwise be committed on branch '${wouldLandOn}' (resolved base '${resolvedBase}') — cut fallback work branch '${fb}' so commits are never made directly on the base branch (the app should supply branch.create=feat/<task.id>)`);
  };
  const explicitCreate = envelope.branch?.create ? String(envelope.branch.create) : '';
  // Resolve the remote's DEFAULT branch (best-effort) ONLY when it can change the
  // decision: an explicit branch.create we would otherwise HONOR (push enabled, and
  // not already the effective base). A FEATURE-ref checkout short-circuits the
  // `refBaseBranch` (origin/HEAD) resolution above, and a job may omit the base
  // entirely, so without this an explicit `branch.create` naming the real default
  // branch (e.g. 'main') slips the base guard below and the harness commits + pushes
  // DIRECTLY onto the base — the #231 non-ff work-loss hazard (thread 4435). Try the
  // local `origin/HEAD` first; a --single-branch clone (the PR-review shape) has no
  // origin/HEAD, so fall back to a bounded `ls-remote --symref` network query. If it
  // still cannot be resolved, fall through to honoring the create — finalizeGit's
  // non-ff strand/preserve path is the backstop, so this stays best-effort, never a
  // hard failure that could wrongly reject a legitimate new work branch.
  let remoteDefaultBranch = '';
  // When default resolution was NEEDED (an explicit create we would otherwise honor)
  // but BOTH the local origin/HEAD read AND the ls-remote --symref network fallback
  // came back empty, we cannot PROVE the create is not the remote default. Fail CLOSED
  // — when the create names an ALREADY-EXISTING remote branch and no base was
  // configured: an existing remote branch could BE the default, and a push onto it
  // fast-forwards silently (the reviewer's bypass — "if that base has not advanced, the
  // push succeeds, so the new defense is bypassed"), so treat it as base-like and cut a
  // fallback. A create that does NOT exist on the remote is a genuine NEW branch: the
  // push creates it, can never non-ff a shared base, and must be honored (e.g. an empty
  // repo with an explicit `branch.create=feat/x`), so it is left alone (thread 4444).
  // Also fail CLOSED when the existence probe ITSELF fails (a transient network/auth
  // timeout): an indeterminate probe cannot prove the create is not the default, so
  // honoring it would re-open the fail-OPEN this guard exists to close (thread 4477).
  let defaultUnverified = false;
  // Resolve the remote default whenever it can change a push-target decision:
  //  - an explicit branch.create we would otherwise HONOR (push enabled, not the base), OR
  //  - #270: the no-create decision below that would otherwise STAY ON and push the
  //    checked-out branch. A checked-out branch that IS the remote default (the
  //    mismatched shape the reviewer flagged: ref=main + baseRef=develop with no
  //    branch.create, where effectiveBase='develop' so an effectiveBase compare alone
  //    misses that 'main' is the shared default) must be recognised as base-like and
  //    fallback-branched, not pushed onto directly.
  const resolveDefaultForCreate = explicitCreate && wantPush && explicitCreate !== effectiveBase;
  const resolveDefaultForCheckedOut = !explicitCreate && wantPush && !!checkedOut && checkedOut !== effectiveBase;
  if (resolveDefaultForCreate || resolveDefaultForCheckedOut) {
    const dh = runGitFn(['rev-parse', '--abbrev-ref', 'origin/HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (dh.status === 0) {
      const def = (dh.stdout || '').trim().replace(/^origin\//, '');
      if (def && def !== 'HEAD' && !def.startsWith('-')) remoteDefaultBranch = def;
    }
    if (!remoteDefaultBranch) {
      const sr = runGitFn([...credArgs(), 'ls-remote', '--symref', 'origin', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (sr.status === 0) {
        const m = /^ref:\s+refs\/heads\/(\S+)\s+HEAD\b/m.exec(sr.stdout || '');
        if (m && m[1] && !m[1].startsWith('-')) remoteDefaultBranch = m[1];
      }
    }
    if (resolveDefaultForCreate && !remoteDefaultBranch && !configuredBaseRef && !envelope.branch?.base) {
      // The create could still be the unverified default — but only if it already
      // exists remotely. Probe for it; a genuinely-new branch stays honored.
      // `ls-remote` does NOT reliably accept `--end-of-options` on older git (<2.24),
      // so it is omitted here; pass the FULLY-QUALIFIED `refs/heads/<create>` pattern
      // (always 'r'-prefixed) instead of the bare name so a create beginning with '-'
      // can never be parsed as an option — same injection-safety without the flag.
      const ec = runGitFn([...credArgs(), 'ls-remote', '--heads', 'origin', `refs/heads/${explicitCreate}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      if (ec.status === 0) {
        const wantRef = `refs/heads/${explicitCreate}`;
        const exists = (ec.stdout || '').split('\n').some((ln) => ln.split('\t')[1] === wantRef);
        if (exists) defaultUnverified = true;
      } else {
        // The existence probe ITSELF failed (a transient network/auth timeout, the same
        // condition that emptied origin/HEAD and the --symref fallback above). We cannot
        // PROVE the create is a genuinely-new branch, so honoring it risks a silent
        // fast-forward push directly onto the unverified default — the exact fail-OPEN
        // the two successful-probe branches guard against. Treat the indeterminate probe
        // as base-like and fail CLOSED: cut the fallback (work is preserved on the
        // fallback branch, never lost) rather than committing on a possibly-shared base.
        defaultUnverified = true;
      }
    }
  }
  // An explicit create NAMES the base when it equals the effective base OR the remote's
  // resolved default branch — both mean "commit directly on a shared base". When the
  // default could NOT be verified and no base was configured, fail closed (treat every
  // such create as base-like) so an unverified default can never slip the guard (4444).
  const createNamesBase = (name) => name === effectiveBase || (!!remoteDefaultBranch && name === remoteDefaultBranch) || defaultUnverified;
  // #222: the branch-state probes above (symref/HEAD reads, refBaseBranch and
  // remoteDefaultBranch resolution) are blocking git ops too. Recheck the abort signal
  // one last time BEFORE the branch-checkout decisions below, which run `git checkout
  // -B` — the working-tree mutation this issue guards. A lock-loss race that won while
  // those probes were blocking stops here rather than cutting/checking out a branch on
  // the throwaway repo after cancellation.
  throwIfAborted('pre-branch-checkout');
  // Defense against silent work-loss (issue #231): committing on the base branch
  // with intent to push is ALWAYS wrong for the PR flow — a push to the shared
  // base races it and a non-ff reject strands the commits in this throwaway
  // workspace with no PR (re-running the agent is non-idempotent, so there is no
  // recovery). An explicit `branch.create` that NAMES the effective base (the
  // configured base, the default branch the clone landed on, OR the remote's default
  // branch when no base was given) is that same misconfiguration, so treat it like an
  // omitted create and cut a fallback rather than honouring the checkout onto the base.
  if (explicitCreate && !(wantPush && createNamesBase(explicitCreate))) {
    const cb = runGitFn(['checkout', '-B', explicitCreate], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
    if (cb.status !== 0) throw new ProvisionError(describeGitFailure(`git checkout -B ${explicitCreate}`, cb, { token, timeoutMs }));
    workingBranch = explicitCreate;
    // An explicit branch.create that NAMES the effective base reaches here only
    // with push DISABLED (the push-enabled base-equal case is routed to a fallback
    // by the guard above). The agent still commits DIRECTLY on the base, so emit
    // the same base-branch warning the omitted-create read-only path does — a
    // debug-only line would leave this misconfiguration silent at normal verbosity.
    if (workingBranch === effectiveBase) log.warn?.(`provisionRepo${cs}: branch.create='${workingBranch}' IS the effective base and push is disabled → any commits land directly on the base branch (not pushed, but this throwaway workspace is reaped)`);
    else log.debug?.(`provisionRepo${cs}: branch.create=${workingBranch} → cut work branch off base '${baseBranchName || '(unknown)'}'`);
  } else if (checkedOut && wantPush) {
    // No branch.create (or a create that named the base, routed here): the clone
    // landed on a symbolic branch. If that branch IS the shared base/default — or the
    // base/default could NOT be resolved (fail closed, #231/4444) — committing +
    // pushing there races the base and a non-ff reject strands the work, so cut a
    // fallback off it. But when the clone landed on a KNOWN NON-base branch it is the
    // PR head (the review-round / fix-ci / rebase shape: nano-workforce's repoEnvelope
    // emits repository.ref=<PR head> with NO branch.create). That branch IS the
    // intended push target — stay on it so `finalizeGit` advances the PR head. Cutting
    // a fallback here would strand the agent's commit on a throwaway nano/agent-work/*
    // ref while the PR head never moves, which nano-workforce's convergence loop then
    // (correctly) flags as a no-advance escalation despite a genuine "pushed" round
    // (the divergence that stranded nano-coder#26/#28 — c8ctl-plugin-nano#270).
    const baseKnown = !!(effectiveBase || remoteDefaultBranch);
    const createNamedBase = !!explicitCreate && createNamesBase(explicitCreate);
    // The checked-out branch is base-like — cut a fallback rather than push onto it —
    // when it equals the effective base or the RESOLVED remote default
    // (`createNamesBase`), OR when it is a conventional default name (main/master):
    // provisionRepo also fallback-branches the resolved remote default, and the resume
    // contract (agent-resume.mjs `envelopeHasPushedBranch`) conservatively treats
    // main/master as base-like, so mirror it here so a mismatched ref=main + baseRef=develop
    // shape is fallback-branched on BOTH sides.
    const checkedOutBaseLike = createNamesBase(checkedOut) || CONVENTIONAL_BASE_BRANCHES.has(String(checkedOut).toLowerCase());
    // Fail closed (#231/4444): we needed the remote default to clear a checked-out branch
    // that is NOT the effective base, but could not resolve it (a transient network/auth
    // failure emptied both origin/HEAD and the ls-remote --symref fallback). We cannot
    // prove the branch is not the shared default, so cut a fallback rather than risk a
    // silent fast-forward push directly onto it.
    const defaultUnresolvedForCheckedOut = !remoteDefaultBranch && checkedOut !== effectiveBase;
    if (baseKnown && !checkedOutBaseLike && !createNamedBase && !defaultUnresolvedForCheckedOut) {
      workingBranch = checkedOut;
      log.debug?.(`provisionRepo${cs}: no base-naming branch.create; clone landed on non-base PR head '${checkedOut}' (base '${effectiveBase || remoteDefaultBranch}') → commit + push there so the PR head advances`);
    } else {
      cutFallbackBranch(checkedOut);
    }
  } else if (unbornBranch && wantPush) {
    // Unborn branch (empty remote clone) with push enabled: the agent's FIRST
    // commit belongs on a pushable work branch, not stranded on the unborn default.
    // Cut a fallback off the unborn branch name so finalizeGit still pushes it
    // once the harness makes that first commit.
    cutFallbackBranch(unbornBranch);
  } else if (wantPush && explicitCreate && createNamesBase(explicitCreate)) {
    // Detached HEAD (a tag/sha checkout leaves checkedOut AND unbornBranch both
    // null) where an explicit branch.create NAMES the effective base (or the remote's
    // default branch): the first `if` above suppressed the explicit checkout (to avoid
    // committing on the base), but with no symbolic branch for the arms above to fall
    // back from, workingBranch would stay null — so finalizeGit skips BOTH the push and
    // its failed-push preservation path, silently deleting any commits the harness
    // makes from the detached HEAD (issue #231 silent work-loss). Cut the fallback
    // from the CURRENT (detached) HEAD so those commits ride a pushable work
    // branch instead of being reaped with the throwaway workspace.
    cutFallbackBranch(effectiveBase);
  } else {
    // Detached HEAD (tag/sha ⇒ null, no branch to push) or a read-only clone
    // (push disabled) — safe to stay on the checked-out ref; nothing is pushed.
    // Prefer the UNBORN branch name for an empty-repo read-only clone (checkedOut
    // null, push disabled): it is a real symbolic branch, so preserving it here
    // keeps `detached: false` and exports the true `AGENT_REPO_BRANCH` (and lets
    // finalizeGit record the first commit under that branch) rather than
    // mis-reporting the empty repo as detached (suppressed advisory, line 4406).
    workingBranch = checkedOut || unbornBranch;
    if (checkedOut) {
      // push=false only prevents PUBLICATION — the agent can still commit on this
      // ref before the throwaway workspace is reaped. Promote the effective-base
      // case to warn (committing on the base is the #231 hazard even unpushed);
      // keep debug for a non-base checkout.
      if (checkedOut === effectiveBase) log.warn?.(`provisionRepo${cs}: no branch.create; push disabled → working read-only on '${checkedOut}', which IS the effective base — any commits land on the base branch (not pushed, but this throwaway workspace is reaped)`);
      else log.debug?.(`provisionRepo${cs}: no branch.create; push disabled → working read-only on '${checkedOut}'`);
    }
  }
  // #222: the branch-selection block above runs `git checkout -B` (the working-tree
  // mutation) plus its fallback-branch cuts. Recheck one last time AFTER those ops and
  // BEFORE the HEAD/base-tip probes below, so a lock-loss race that won DURING the
  // checkout stops at this boundary (cleanup + no-settle) rather than continuing
  // through the remaining synchronous provisioning until the later relay-open gate.
  throwIfAborted('post-branch-checkout');
  const sha = runGitFn(['rev-parse', 'HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
  // Capture the base ref's SHA AT CLONE TIME (issue #229/#231 observability): the
  // harness runs arbitrary code between here and finalizeGit and can itself advance
  // `refs/remotes/origin/<base>` (e.g. its own `git fetch`), so finalizeGit's
  // staleness check must compare the post-run base tip against THIS snapshot, not a
  // value re-read after the harness ran (which would misreport a real base advance
  // as zero). Best-effort — null when there is no remote-tracking base (a
  // single-branch clone of a different ref), in which case finalizeGit anchors on
  // the clone-time HEAD instead.
  let baseCloneSha = null;
  // When we could not capture a genuine pre-harness baseline for a base that MIGHT
  // be a branch, flag it so finalizeGit emits an EXPLICIT unknown-count diagnostic
  // instead of the (tag-base) silent skip. Stays false for a captured baseline or a
  // confirmed tag/absent base (tags are immutable — the silent skip is correct).
  let baseBaselineUnknown = false;
  if (effectiveBase && !effectiveBase.startsWith('-')) {
    if (configuredBase && effectiveBase === configuredBase) {
      // effectiveBase is the EXPLICITLY-configured base (`branch.base`/`baseRef`).
      // Use the PRE-FETCH snapshot captured above — NEVER a post-fetch or
      // post-harness tip (advisories 4433 / TOCTOU / singleBranch silent skip). A
      // branch base carries a baseline SHA; a tag/absent base carries null (correct
      // silent skip); a failed remote query marks the baseline unknown so finalizeGit
      // says so explicitly. This now covers an explicit `branch.base` single-branch
      // clone too, not only `repository.baseRef`.
      baseCloneSha = baseCloneSnapshot;
      baseBaselineUnknown = baseSnapshotUnknown;
    } else {
      // effectiveBase is the ref the CLONE itself landed on (no explicit
      // branch.base/baseRef) — its origin/<base> is present locally, so read the
      // clone-time tip directly.
      const br = runGitFn(['rev-parse', '--verify', '--quiet', `refs/remotes/origin/${effectiveBase}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: provTimeoutMs() });
      baseCloneSha = br.status === 0 ? ((br.stdout || '').trim() || null) : null;
    }
  }
  // `git rev-parse HEAD` on an unborn branch (freshly cloned empty repo) exits
  // non-zero and echoes the literal "HEAD" on stdout — treat that as "no base
  // commit" (empty startSha) rather than a bogus revision.
  // #229/#232 observability compat: `hasPrBranch` — the agent's commits land on a
  // branch DISTINCT from the effective base (a fallback/feat branch that shields
  // them from a non-ff push of a shared base). Under issue #231 provisioning ALWAYS
  // cuts such a branch when it would otherwise commit on the base, so this is true
  // exactly when a real work branch was resolved that is not the base itself
  // (false for a read-only base checkout with push disabled, or a detached HEAD).
  const hasPrBranch = !!workingBranch && workingBranch !== effectiveBase;
  // Authentication is not synonymous with a token: an author-embedded HTTPS
  // userinfo URL or an SSH remote authenticates the push with no `token`. Stamp
  // the authoritative result so eligibility (auto checkpointing) doesn't
  // under-detect an authenticated clone.
  const authenticated = !!token || isAuthenticatedRemote(repo.url);
  // `effectiveToken` is the credential the workspace ACTUALLY runs on after any
  // #293 auth-failure retry rotated it mid-provisioning (the local `token` is
  // reassigned on adoption). The caller (workAgent) must use THIS — not its own
  // pre-provisioning resolution — for the post-provisioning credential users
  // (finalizeGit's PR reconcile/push, the checkpoint GC/ref-delete askpass), or
  // a recovered clone would keep failing with the stale credential (Copilot
  // review on #293). `credentialSource` is echoed back so finalizeGit can gate
  // its own push-retry on the same source rule.
  return { workspaceDir, gitEnv, committer, startSha: sha.status === 0 ? (sha.stdout || '').trim() : '', workingBranch, fallbackBranch, hasPrBranch, authenticated, effectiveToken: token || null, credentialSource, baseBranch: effectiveBase || null, baseCloneSha, baseBaselineUnknown, detached: !workingBranch, ref: commitSha || branchName || '', base, baseFetchError, remote: redactToken(repo.url, token) };
  } // end provisionRepoAfterClone
}

// Look up a PR for this branch (2a does NOT open it — the harness does, driven
// by the prompt). Uses gh with the resolved token so it works headless. Reports
// the PR's ACTUAL author login in `openedBy` (null when unknown/not found) —
// gh returns whatever PR is open for the head branch, which may not be ours.
function reconcileAgentPr({ workspaceDir, token, branch, provider, timeoutMs = 30_000, repo = null }) {
  if (provider && provider !== 'github') return { openedBy: null, found: false, error: `PR reconcile unsupported for provider "${provider}"` };
  const env = ghAuthEnv(token, workspaceDir);
  try {
    const r = spawnSync('gh', ['pr', 'list', '--head', branch, '--state', 'all', '--json', 'number,url,state,isDraft,title,author', '--limit', '1', ...(repo ? ['--repo', repo] : [])],
      { cwd: workspaceDir, env, encoding: 'utf8', timeout: Math.max(1, Math.min(30_000, Number(timeoutMs) || 30_000)) });
    if (r.error) return { openedBy: null, found: false, error: `gh not runnable: ${redactToken(r.error.message, token).trim().slice(0, 200)}` };
    if (r.status !== 0) return { openedBy: null, found: false, error: redactToken(r.stderr, token).trim().slice(0, 200) || `gh pr list failed (exit ${r.status ?? 'null'}${r.signal ? `, signal ${r.signal}` : ''})` };
    const arr = JSON.parse((r.stdout || '[]').trim() || '[]');
    if (!Array.isArray(arr) || arr.length === 0) return { openedBy: null, found: false };
    const pr = arr[0];
    return { openedBy: pr.author?.login || null, found: true, number: pr.number, url: pr.url, state: pr.state, isDraft: !!pr.isDraft, title: pr.title };
  } catch (err) {
    return { openedBy: null, found: false, error: err.message };
  }
}

// #477: `[{ subject, body }]` for the given commit SHAs (oldest first), best-effort.
// Bounded by `deadline` (finalization's netDeadline; 0 = none): stops reading once it passes.
function commitMessagesOf(workspaceDir, gitEnv, shas, { deadline = 0 } = {}) {
  const outList = [];
  for (const sha of shas.slice(0, 50)) {
    const left = deadline ? deadline - Date.now() : 10_000;
    if (left <= 0) break;
    const r = runGit(['log', '-1', '--format=%s%x00%b', sha], { cwd: workspaceDir, env: gitEnv, timeoutMs: Math.min(10_000, left) });
    if (r.status !== 0) continue;
    const [subject, body = ''] = (r.stdout || '').split('\0');
    outList.push({ subject: subject.trim(), body: body.trim() });
  }
  return outList;
}

// #477: open the recovered-delivery PR with the agent's own title/body (body on stdin,
// never argv-interpolated into a shell). Ready unless `draft`.
function openRecoveredPr({ workspaceDir, token, branch, base, title, body, draft = false, timeoutMs = 30_000, repo = null }) {
  // Pinned to the validated job repo: an inherited GH_REPO must never redirect it.
  const args = ['pr', 'create', '--head', branch, '--title', title, '--body-file', '-', ...(repo ? ['--repo', repo] : [])];
  if (base) args.push('--base', base);
  if (draft) args.push('--draft');
  try {
    const r = spawnSync('gh', args, { cwd: workspaceDir, env: ghAuthEnv(token, workspaceDir), input: body, encoding: 'utf8', timeout: Math.max(1, Math.min(30_000, timeoutMs)) });
    if (r.error) return { ok: false, error: redactToken(r.error.message, token) };
    if (r.status !== 0) return { ok: false, error: redactToken(r.stderr || '', token).trim().slice(0, 300) || `gh pr create failed (exit ${r.status})` };
    return { ok: true, url: (r.stdout || '').trim() };
  } catch (err) {
    return { ok: false, error: err.message };
  }
}

// Does `branch` head an OPEN PR? Used by the agent-work branch GC, which must never delete a
// PR's head branch (GitHub closes the PR). Tri-state: true / false, or null when unknown (non-
// GitHub provider, gh missing/failing, unparsable output) — the GC treats null as "keep".
// Async (not spawnSync) so a slow gh never blocks the event loop; aborts with the GC signal.
function ghHasOpenPr({ cwd, token, branch, provider = 'github', signal = null, timeoutMs = 30_000, spawnImpl = spawn }) {
  if (provider !== 'github') return Promise.resolve(null);
  return new Promise((resolve) => {
    let stdout = '';
    let done = false;
    // Declared BEFORE the spawn so a synchronous spawn throw (invalid cwd/options) reaching
    // finish() never reads `timer` in its TDZ (a ReferenceError instead of the tri-state null).
    let timer = null;
    const finish = (v) => { if (!done) { done = true; if (timer) clearTimeout(timer); resolve(v); } };
    let child;
    try {
      child = spawnImpl('gh', ['pr', 'list', '--head', branch, '--state', 'open', '--json', 'number', '--limit', '1'],
        { cwd, env: ghAuthEnv(token, cwd), stdio: ['ignore', 'pipe', 'ignore'], signal: signal || undefined });
    } catch { finish(null); return; }
    timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } finish(null); }, timeoutMs);
    timer.unref?.();
    child.stdout?.on('data', (d) => { stdout += d; });
    child.on('error', () => finish(null));
    child.on('close', (code) => {
      if (code !== 0) return finish(null);
      try {
        const arr = JSON.parse(stdout.trim() || 'null');
        finish(Array.isArray(arr) ? arr.length > 0 : null);
      } catch { finish(null); }
    });
  });
}

// Build the gh environment for PR-side calls: inject the resolved job token, or
// (anonymous path) scrub every ambient gh credential so we can only use what we
// were explicitly handed. Scrubbing the token env vars alone is not enough — gh
// will still authenticate from its on-disk config (hosts.yml / OS keychain), so
// in the anonymous path we also point gh at a private, empty GH_CONFIG_DIR
// (created inside the harness-reaped workspace) and disable interactive prompts,
// guaranteeing a token-less job cannot act as the operator via stored creds.
function ghAuthEnv(token, workspaceDir) {
  const env = { ...process.env };
  // These apply on every path: workers are non-interactive, so gh must fail
  // fast rather than block on an auth/update prompt — even a provided token can
  // be invalid/expired, in which case gh would otherwise try to prompt.
  env.GH_PROMPT_DISABLED = '1';
  env.GH_NO_UPDATE_NOTIFIER = '1';
  // Job repositories are github.com only: never let an ambient GH_HOST/GH_REPO
  // redirect lookups, PR creation or attribution to another host/repo (#477).
  env.GH_HOST = 'github.com';
  delete env.GH_REPO;
  if (token) {
    env.GH_TOKEN = token;
    return env;
  }
  for (const k of ['GH_TOKEN', 'GITHUB_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN']) delete env[k];
  // Fail closed: always point gh at an isolated (empty) config dir so it can
  // never fall back to the operator's on-disk config/keychain. Set GH_CONFIG_DIR
  // unconditionally — even if mkdirSync fails, gh reading a missing/empty dir
  // errors out rather than silently authenticating as the operator, preserving
  // the "token-less job cannot act as the operator" guarantee.
  const dir = join(workspaceDir || tmpdir(), '.nano-gh-anon');
  env.GH_CONFIG_DIR = dir;
  try {
    mkdirSync(dir, { recursive: true });
  } catch {
    // Directory couldn't be created; GH_CONFIG_DIR still points at it so gh
    // fails closed rather than using ambient operator credentials.
  }
  return env;
}

// The agent whose authorship we record on the PR. Because commits are now
// authored under the operator's own identity (so they satisfy CLA/DCO), this
// comment preserves the provenance that the change was machine-generated.
const AGENT_ATTRIBUTION_NAME = process.env.NANO_AGENT_NAME || 'nano-agent';
const ATTRIBUTION_MARKER = '<!-- nano-agent-attribution -->';

// Post a one-time attribution comment on the agent-opened PR, recording that the
// change was produced by the autonomous agent even though the commits carry the
// operator's identity. Idempotent via a hidden marker so convergence's repeated
// rounds don't spam the thread. Gated off with NANO_AGENT_ATTRIBUTION=0. Best
// effort: never throws; returns a small status object.
function postAgentAttribution({ workspaceDir, token, number, repo = null, agentName = AGENT_ATTRIBUTION_NAME, deadline = 0 }) {
  if (!coerceBool(process.env.NANO_AGENT_ATTRIBUTION, true)) return { posted: false, reason: 'disabled' };
  if (!number) return { posted: false, reason: 'no-pr' };
  // Bounded by the caller's lease deadline (0 = none): each gh call gets at most
  // what remains (capped at 30s), and the step is skipped once under 1s is left.
  const stepTimeout = () => (deadline ? Math.min(30_000, deadline - Date.now()) : 30_000);
  if (stepTimeout() < 1000) return { posted: false, reason: 'deadline' };
  const env = ghAuthEnv(token, workspaceDir);
  const repoArgs = repo ? ['-R', repo] : [];
  try {
    // Ask jq for a single boolean ("marker present?") rather than streaming every
    // comment body back through stdout. On PRs with many/large comments the full
    // dump can be slow and can exceed spawnSync's output buffer (maxBuffer),
    // surfacing as existing.error and wedging attribution forever; a lone
    // true/false keeps output tiny while preserving idempotency.
    const markerFilter = `any((.comments // [])[].body; contains(${JSON.stringify(ATTRIBUTION_MARKER)}))`;
    const existing = spawnSync('gh', ['pr', 'view', String(number), ...repoArgs, '--json', 'comments', '--jq', markerFilter],
      { cwd: workspaceDir, env, encoding: 'utf8', timeout: stepTimeout() });
    // Idempotency hinges on reliably reading the existing comments: if we cannot
    // verify whether the marker is already present (transient gh failure — rate
    // limit, auth glitch, timeout), do NOT post. Posting blind would let repeated
    // convergence rounds spam duplicate attribution comments. Bail out instead.
    if (existing.error) {
      return { posted: false, error: `gh not runnable: ${redactToken(existing.error.message, token).trim().slice(0, 200)}` };
    }
    if (existing.status !== 0) {
      return { posted: false, error: redactToken(existing.stderr || existing.stdout, token).trim().slice(0, 200) || `gh pr view failed (exit ${existing.status ?? 'null'}${existing.signal ? `, signal ${existing.signal}` : ''})` };
    }
    if ((existing.stdout || '').trim() === 'true') {
      return { posted: false, reason: 'exists' };
    }
    const body = `${ATTRIBUTION_MARKER}\n`
      + `🤖 The changes in this PR were produced by **${agentName}**, an autonomous agent. `
      + `Commits are authored under the operator's own git identity when one is resolvable (the human running the fleet), so they can satisfy CLA/DCO requirements; `
      + `this note records that the work was generated by the agent.`;
    if (stepTimeout() < 1000) return { posted: false, reason: 'deadline' };
    const r = spawnSync('gh', ['pr', 'comment', String(number), ...repoArgs, '--body', body],
      { cwd: workspaceDir, env, encoding: 'utf8', timeout: stepTimeout() });
    if (r.error) {
      return { posted: false, error: `gh not runnable: ${redactToken(r.error.message, token).trim().slice(0, 200)}` };
    }
    if (r.status !== 0) {
      return { posted: false, error: redactToken(r.stderr || r.stdout, token).trim().slice(0, 200) || `gh pr comment failed (exit ${r.status ?? 'null'}${r.signal ? `, signal ${r.signal}` : ''})` };
    }
    return { posted: true };
  } catch (err) {
    return { posted: false, error: err.message };
  }
}

// Decide whether a finished job's throwaway run dir must be PRESERVED for
// recovery even under the default `--keep-runs=false`. A FAILED push strands the
// new commits in this clone's object database, so `strandedCommits` is only a
// usable recovery handle while those objects still exist. Pure + exported so the
// recovery guarantee is unit-tested without spinning a full worker job (issue
// #231): the cleanup boundary calls this instead of inlining the predicate.
function shouldPreserveRunDir(gitResult) {
  return !!gitResult?.pushFailed;
}

// #264: WIP checkpoint wiring for one host-provisioned job (see agent-checkpoint.mjs).
// Returns null when disabled/ineligible/unavailable, else `{ checkpointer,
// restored, flushTimeoutMs, discard(), close() }`. Never throws — best-effort.
async function setupWorkspaceCheckpoints({ liveEnv = null, provisioned, envelope = null, token = null, secretValues = [], job, jobType, runId, camunda, logger, corr = '', env = process.env, deps = {}, abortSignal = null }) {
  const cfg = checkpointConfig(env);
  const prefix = `[${jobType}] job ${job?.jobKey}`;
  // Cancellation contract: if the runner was already interrupted (lock loss /
  // stop --force) before we begin, do no git work — the Effect slot may already be
  // released and the throwaway workspace is about to be reaped.
  if (abortSignal?.aborted === true) return null;
  const eligible = checkpointEligibility({ mode: cfg.mode, provisioned, envelope, token });
  if (!eligible.enabled) {
    if (provisioned?.workspaceDir) logger.debug?.(`${prefix}: WIP checkpoints off for this job — ${eligible.reason}.`);
    return null;
  }
  const ref = checkpointRef(job?.elementInstanceKey);
  if (!ref) {
    if (cfg.mode === 'on') logger.warn?.(`${prefix}: WIP checkpoints enabled but the job has no usable elementInstanceKey — checkpoints off for this job.`);
    return null;
  }
  const {
    createGitRunner: mkGit = createGitRunner,
    fetchCheckpoint: fetchCp = fetchCheckpoint,
    restoreCheckpoint: restoreCp = restoreCheckpoint,
    deleteCheckpointRef: deleteCp = deleteCheckpointRef,
    sweep = sweepStaleCheckpoints,
    sweepAgentWork = sweepStaleAgentWorkBranches,
    hasOpenPr: openPr = ghHasOpenPr,
    now = () => Date.now(),
  } = deps;
  const log = {
    warn: (m) => logger.warn?.(`${prefix} (${corr}): ${m}`),
    debug: (m) => logger.debug?.(`${prefix} (${corr}): ${m}`),
  };
  try {
    const committer = provisioned.committer || {};
    // #431: when the caller passes `liveEnv`, the runners use THAT object (createGitRunner
    // spreads it at each spawn) so env added after setup (private C8CTL_DATA_DIR) applies.
    const gitEnv = Object.assign(liveEnv || {}, {
      ...(provisioned.gitEnv || process.env),
      ...(committer.name ? { GIT_AUTHOR_NAME: committer.name, GIT_COMMITTER_NAME: committer.name } : {}),
      ...(committer.email ? { GIT_AUTHOR_EMAIL: committer.email, GIT_COMMITTER_EMAIL: committer.email } : {}),
    });
    // #296 (F9): the checkpoint-path git runner must stay USABLE after the harness
    // abort. The force-stop RECOVERY path (flush + preserveRecovery, promoting the
    // durable recovery ref #295) runs only once `result.aborted` is observed — i.e.
    // AFTER the job's `abortSignal` has already fired. Binding this runner to
    // `abortSignal` (the round-4 F8 attempt) made `createGitRunner` fail every
    // recovery command (`[aborted]`), so the abort flush could not push its snapshot
    // and preserveRecovery could not even observe/create the recovery ref — recovery
    // was self-defeating. Instead drive it from a DEDICATED recovery-deadline
    // controller that is NEVER aborted by the harness stop, only when the recovery
    // budget (FORCE_STOP_RECOVERY_MS) expires. That still delivers F8's goal — an
    // in-flight push is torn down at the deadline so the chain settles and `close()`
    // drains inside the supervisor's SIGKILL window — without killing the recovery
    // before it can write the ref.
    const recoveryController = new AbortController();
    const git = mkGit({ cwd: provisioned.workspaceDir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs, signal: recoveryController.signal });
    // The STARTUP git work (origin lookup, checkpoint fetch, restore) is cancellable:
    // if the runner is interrupted (lock loss / stop --force) mid-setup, the in-flight
    // git child is killed and later ops fail fast, so setup unwinds instead of holding
    // a released Effect slot until a git timeout. The checkpointer keeps the UNBOUND
    // `git` runner above so its abort-flush can still push a final snapshot.
    const startupGit = mkGit({ cwd: provisioned.workspaceDir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs, signal: abortSignal || undefined });
    // Captured now: the ref is deleted only after the engine acks completion, by
    // which time the workspace (and its askpass helper) has been reaped.
    const originUrl = ((await startupGit(['remote', 'get-url', 'origin'])).stdout || '').trim();

    // Bound every checkpoint-path SDK call: a timed-out call rejects; a late settle is
    // swallowed so it can never surface as an unhandled rejection. Hoisted here (ahead
    // of the GC block, which reuses them) so the #295 ambiguity guard below is bounded.
    const CP_SDK_TIMEOUT_MS = cfg.sdkTimeoutMs;
    const withDeadline = (p, ms, label, signal = null) => {
      let timer;
      let onAbort = null;
      // #296 (review): a bare Promise.race REJECTS on timeout but leaves the SDK
      // mutation in flight — a timed-out `resumeFromCheckpoint` write could then
      // complete AFTER a retry already wrote a newer pointer and overwrite it with
      // the stale ref. The SDK returns a CancelablePromise (toCancelable): cancel it
      // on timeout so the underlying fetch is aborted and the late settle can never
      // land. `p.cancel?.()` is a no-op for a plain (non-cancelable) promise, and a
      // cancelled SDK call rejects with CancelSdkError, which the `.catch(() => {})`
      // below swallows.
      // #296 (review r4245146247): the SAME stale-write hazard applies to the job's
      // ABORT (lease loss), not just the per-call timeout. An optional `signal` lets a
      // setup-path side-effect write be cancelled the instant the job loses its lease,
      // so a write left pending after a replacement activation published a newer
      // pointer is torn down and its late settle can never overwrite that newer value.
      const race = new Promise((_r, reject) => {
        timer = setTimeout(() => { try { p?.cancel?.(); } catch { /* best effort */ } reject(new Error(`${label} timed out after ${ms}ms`)); }, ms);
        timer?.unref?.();
        if (signal) {
          if (signal.aborted === true) { try { p?.cancel?.(); } catch { /* best effort */ } reject(new Error(`${label} aborted`)); return; }
          onAbort = () => { try { p?.cancel?.(); } catch { /* best effort */ } reject(new Error(`${label} aborted`)); };
          signal.addEventListener('abort', onAbort, { once: true });
        }
      });
      Promise.resolve(p).catch(() => {});
      const cleanup = () => { clearTimeout(timer); if (signal && onAbort) { try { signal.removeEventListener('abort', onAbort); } catch { /* best effort */ } } };
      return Promise.race([Promise.resolve(p).finally(cleanup), race]);
    };

    let prior = null;
    let restored = null;
    let startupFetchFailed = false;
    try {
      prior = await fetchCp({ git: startupGit, ref });
    } catch (err) {
      startupFetchFailed = true;
      log.warn(`could not fetch WIP checkpoint ${ref} — ${oneLineLog(err?.message || err)}; starting without it.`);
    }
    // #295: nothing at this run's deterministic ref, but a human may have answered an
    // SLA escalation and re-entered the task as a NEW element instance. The predecessor
    // recorded its ref in a process-scoped `resumeFromCheckpoint` variable (survives
    // re-entry); adopt it under THIS run's key so the restore/ownership/discard paths
    // below operate unchanged and no GC can reclaim it between activations.
    if (!prior && !startupFetchFailed) {
      // Correlate the shared process-scoped slot to THIS task. Copilot review on #296
      // (r4244212483): a SELF-RECORDED (object) predecessor is correlated only by the
      // STATIC elementId, which is NOT unique under parallel multi-instance of one
      // agent-task element (N occurrences share the elementId AND the one process-scoped
      // resume slot). Counting ACTIVE occurrences cannot establish occurrence identity
      // (index lag can hide a live sibling; a terminal sibling drops out of the ACTIVE
      // result yet may have been the slot's last writer), so NO engine query makes a
      // self-record adoption provably safe. We therefore adopt ONLY an EXPLICIT,
      // occurrence-authoritative ref — a bare STRING the process delivers naming THIS
      // occurrence's exact predecessor (nano-workforce#891, option 2). A self-recorded
      // object is NEVER auto-adopted (fail closed to a clean start); until #891 delivers
      // the explicit ref, a resume is transcript-only rather than risking a sibling's
      // state. `predecessorCheckpointRef` still parses/locates the candidate ref; the
      // explicit check below is what authorizes adopting it.
      const predRef = predecessorCheckpointRef(job?.variables, ref, job?.elementId ?? null);
      if (predRef) {
        const adoptAllowed = resumeRefIsExplicit(job?.variables);
        if (!adoptAllowed) {
          log.warn(`not adopting predecessor WIP checkpoint ${predRef} — it is an elementId-correlated self-record, which cannot be proven to name THIS occurrence (parallel multi-instance of one agent-task element shares the elementId and the process-scoped resume slot); starting clean. Resume is transcript-only until the process delivers an explicit occurrence-authoritative ref (nano-workforce#891).`);
        }
        let predCp = null;
        if (adoptAllowed) {
          try { predCp = await fetchCp({ git: startupGit, ref: predRef }); } catch (err) { log.debug(`could not fetch predecessor WIP checkpoint ${predRef} — ${oneLineLog(err?.message || err)}.`); }
        }
        if (predCp?.sha) {
          // #296 (review): after ANY adoption the process-scoped slot still names the
          // stale PREDECESSOR ref. If this resumed activation then succeeds WITHOUT
          // taking another checkpoint (a short run before the safety timer), its adopted
          // WIP ref is deleted on ack while the slot keeps pointing at the predecessor —
          // a later activation would re-restore that old snapshot. Advance the slot to
          // THIS run's key (with the sha we actually adopted) so the pointer tracks the
          // current owner. Factored into one helper so EVERY adoption branch advances it
          // (the create-only win AND the lost-race re-read, whose race winner's own
          // best-effort advance may have failed — this makes the advance idempotent
          // across the race rather than reliant on the winner). Best-effort; a failure
          // never blocks setup.
          const advanceResumePointer = async (adoptedSha) => {
            if (!adoptedSha || typeof camunda?.createElementInstanceVariables !== 'function' || !job?.processInstanceKey) return;
            // #296 (review r4245146247): recheck the job signal before this process-scoped
            // side effect. The startup git work above (fetch/push) may have straddled a
            // lease loss; once aborted, a replacement activation owns this pointer slot and
            // may already have published a newer value, so writing our (now stale) ref here
            // would overwrite it. Skip when aborted, and bind the SDK call to abortSignal so
            // a lease loss DURING the write cancels it before its late settle can land.
            if (abortSignal?.aborted === true) return;
            try {
              await withDeadline(camunda.createElementInstanceVariables({
                elementInstanceKey: String(job.processInstanceKey),
                variables: { resumeFromCheckpoint: { ref, sha: adoptedSha, elementInstanceKey: String(job.elementInstanceKey ?? ''), elementId: job.elementId ?? null, branch: provisioned.workingBranch || null, at: Date.now(), adoptedFrom: predRef } },
                local: true,
              }), CP_SDK_TIMEOUT_MS, 'createElementInstanceVariables', abortSignal || undefined);
            } catch (err) { log.debug(`could not advance the resumeFromCheckpoint pointer to ${ref} — ${oneLineLog(err?.message || err)}.`); }
          };
          // Create-only adoption (default expectSha=''): only write our key while it
          // is ABSENT, so a concurrent same-key retry that already adopted + advanced
          // the ref is never clobbered (Copilot review on #296).
          const copied = await pushNamedRef({ git: startupGit, ref, sha: predCp.sha });
          if (copied?.ok) {
            try { prior = await fetchCp({ git: startupGit, ref }); } catch { prior = { ...predCp, ref }; }
            if (!prior) prior = { ...predCp, ref };
            logger.info?.(`${prefix} (${corr}): adopted predecessor WIP checkpoint ${predRef}@${predCp.sha.slice(0, 12)} under this run's key ${ref} (SLA-escalation resume); restoring it below.`);
            await advanceResumePointer(predCp.sha);
          } else if (copied?.staleLease) {
            // A concurrent activation populated this key first — adopt what IS there
            // rather than force over it; the ref now holds the race winner's state.
            try { prior = await fetchCp({ git: startupGit, ref }); } catch { prior = null; }
            if (prior) {
              logger.info?.(`${prefix} (${corr}): a concurrent activation already populated ${ref}; adopting its checkpoint ${prior.sha ? '@' + String(prior.sha).slice(0, 12) : ''} (SLA-escalation resume); restoring it below.`);
              // Advance the pointer to the re-read sha too: the race winner's own
              // best-effort advance may have failed, which would leave the slot naming
              // the bare predecessor and risk a later re-adoption of stale work.
              await advanceResumePointer(prior.sha);
            } else {
              log.warn(`found predecessor WIP checkpoint ${predRef}@${predCp.sha.slice(0, 12)} but ${ref} was concurrently moved and could not be re-read — the predecessor ref is retained for explicit recovery.`);
            }
          } else {
            log.warn(`found predecessor WIP checkpoint ${predRef}@${predCp.sha.slice(0, 12)} but could not copy it to ${ref} — ${copied?.error || 'unknown'}; the predecessor ref is retained for explicit recovery.`);
          }
        }
      }
    }
    if (prior) {
      const r = await restoreCp({ git: startupGit, checkpoint: prior, expectedBranch: provisioned.workingBranch || null, expectedBranchEphemeral: provisioned.fallbackBranch === true, expectedBaseRef: provisioned.baseBranch || '' });
      if (r?.restored) {
        restored = r;
        logger.info?.(`${prefix} (${corr}): restored WIP checkpoint ${ref}@${prior.sha.slice(0, 12)} (${r.mode}${r.commitsRecovered ? ', local commits recovered' : ''}) as uncommitted changes.`);
      } else {
        const rb = r?.rollbackFailed
          ? ' — WARNING: the workspace could NOT be rolled back to its pristine state and may hold partially-recovered content'
          : '';
        log.warn(`found WIP checkpoint ${ref}@${prior.sha.slice(0, 12)} but did not restore it — ${r?.reason || 'unknown'}${rb}; the ref is RETAINED (not overwritten) for this activation, so its content can still be recovered explicitly.`);
      }
    }
    // Cancellation recheck: after the startup git work, bail before starting the
    // background GC or the checkpointer if the runner was interrupted — a released
    // slot must not leave a GC sweep or a live checkpointer overlapping the next
    // activation on a workspace that is about to be reaped.
    if (abortSignal?.aborted === true) {
      log.debug('setup interrupted after restore — not starting GC/checkpointer for this (yielded) job.');
      return null;
    }
    // The ref held a prior checkpoint we could NOT lay into the workspace (restore
    // skipped): its content lives ONLY on the ref, so discarding it on ack would be
    // the same data loss as discarding uncommitted content. Keep the ref in that case.
    const priorNotRestored = Boolean(prior) && !restored;

    // Orphan GC for this remote, throttled per worker process, in the background.
    let gc = Promise.resolve();
    // #296: the GC sweep's abort controller, hoisted so the force-stop recovery
    // DEADLINE (abortRecovery) can tear the (up to 120s) sweep down too — otherwise
    // the single shared force-stop budget would bound only the recovery git, and a
    // still-running GC could hold close()'s drain past the supervisor's SIGKILL window.
    let gcAbort = null;
    const gcKey = provisioned.remote || provisioned.workspaceDir;
    // A single overall bound on the whole GC sweep. Individual ops are already
    // bounded (each terminal lookup CP_SDK_TIMEOUT_MS, each git op cfg.gitTimeoutMs),
    // but a sweep chains up to maxLookups + maxDeletes of them, so a slow/unreachable
    // remote could otherwise hold `close()`/`discard()` (awaited in job cleanup /
    // force-stop) for many minutes and starve worker capacity. Cap the total; on the
    // deadline we ABORT the sweep's cancellable git (below) and still AWAIT it to fully
    // settle — never abandon it to run git against a workspace the job is about to
    // reap. Any refs it did not reach are reclaimed on a future hourly sweep (thread
    // 4099558206 / 4099762442).
    const GC_OVERALL_TIMEOUT_MS = 120000;
    if (shouldSweep(gcKey, { everyMs: cfg.gcEveryMs, now: now(), registry: deps.sweepRegistry })) {
      // #295: a nano-managed ref (WIP or durable recovery) is an orphan only when its
      // element is terminal AND its PROCESS instance is finished too. An element
      // cancelled by an SLA boundary timer, inside a process that is still active (human
      // escalation pending), must NOT be reclaimed — the TTL is the final backstop.
      // `makeOrphanProbe` encodes that; it degrades to the legacy element-only check when
      // the host SDK exposes no `getProcessInstance`. The sweep applies this to BOTH the
      // `refs/nano/wip/*` and `refs/nano/recovered/*` namespaces so recovery refs cannot
      // grow without bound once their escalation is resolved.
      const isTerminal = makeOrphanProbe({
        getElementInstance: typeof camunda?.getElementInstance === 'function'
          ? (key) => withDeadline(
              camunda.getElementInstance({ elementInstanceKey: key }, { consistency: { waitUpToMs: 0 } }),
              CP_SDK_TIMEOUT_MS, 'getElementInstance')
          : undefined,
        getProcessInstance: typeof camunda?.getProcessInstance === 'function'
          ? (pik) => withDeadline(
              camunda.getProcessInstance({ processInstanceKey: String(pik) }, { consistency: { waitUpToMs: 0 } }),
              CP_SDK_TIMEOUT_MS, 'getProcessInstance')
          : null,
      });
      // Run the sweep in an ISOLATED throwaway scratch repo (its own `.git`), NEVER the
      // job workspace. The sweep fetches remote WIP refs, writes local throwaway refs and
      // push-deletes stale ones, while the workspace is concurrently driven by the harness
      // and later by `finalizeGit` (which fetches the base and reads FETCH_HEAD). Sharing
      // one `.git` risks ref-lock contention and FETCH_HEAD being clobbered between the
      // finalizer's fetch and read. A scratch repo with only `origin` configured fully
      // decouples them; its dir is reaped when the sweep settles. On the overall deadline
      // we abort the sweep's cancellable git so the promise unwinds instead of hanging.
      const sweepAbort = new AbortController();
      gcAbort = sweepAbort;
      let sweepDir = null;
      try {
        if (!originUrl) throw new Error('workspace had no origin URL');
        sweepDir = mkdtempSync(join(tmpdir(), 'nano-wip-gc-'));
        const sweepEnv = { ...(provisioned.gitEnv || process.env), GIT_TERMINAL_PROMPT: '0' };
        delete sweepEnv.GIT_ASKPASS;
        delete sweepEnv.GIT_TOKEN;
        const askpass = token ? writeAskpass(sweepDir, token) : null;
        if (askpass) { sweepEnv.GIT_ASKPASS = askpass; sweepEnv.GIT_TOKEN = token; }
        const sweepGit = mkGit({ cwd: sweepDir, env: sweepEnv, timeoutMs: cfg.gitTimeoutMs, signal: sweepAbort.signal });
        const init = await sweepGit(['init', '--quiet', '.']);
        if (init.status !== 0) throw new Error(`git init failed: ${oneLineLog(init.stderr || init.stdout || '')}`);
        // Configure origin through the protected `.git/config` (0700 tmpdir) rather than
        // argv, so any userinfo embedded in `originUrl` never lands on `git`'s argv/`ps`.
        const escUrl = originUrl.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
        appendFileSync(join(sweepDir, '.git', 'config'), `[remote "origin"]\n\turl = "${escUrl}"\n`);
        const deadlineTimer = setTimeout(() => sweepAbort.abort(), GC_OVERALL_TIMEOUT_MS);
        deadlineTimer.unref?.();
        // `gc` is tied to the sweep's ACTUAL completion (not a race that abandons it),
        // so `close()`/`discard()` — which await `gc` — never reap the scratch repo while
        // the sweep's git is still live. The deadline only bounds it by aborting the git.
        gc = Promise.resolve(sweep({ git: sweepGit, ownRef: ref, ttlMs: cfg.ttlMs, graceMs: cfg.gcGraceMs, isTerminal, now, signal: sweepAbort.signal }))
          .then((r) => {
            if (r?.deleted?.length) logger.info?.(`${prefix} (${corr}): reclaimed ${r.deleted.length} orphaned checkpoint ref(s): ${r.deleted.map((d) => `${d.ref}@${String(d.sha || '') || '?'} [${d.why}]`).join(', ')}.`);
            else if (sweepAbort.signal.aborted) log.debug(`checkpoint GC bounded at ${GC_OVERALL_TIMEOUT_MS}ms — aborted its in-flight git and drained; leftover refs reclaimed on a later sweep.`);
            else if (r?.error) log.debug(`checkpoint GC skipped — ${redactToken(oneLineLog(r.error), token)}.`);
          }, (err) => log.debug(`checkpoint GC threw — ${redactToken(oneLineLog(err?.message || err), token)}.`))
          // Reclaim orphaned `nano/agent-work/*` fallback branches in the SAME scratch repo, sharing
          // the deadline/abort (issue #231). Chained (not raced) so `close()`/`discard()` await
          // both sweeps before the scratch dir is reaped. Never loses work: open-PR heads are kept,
          // contained tips are deleted, unmerged tips are archived first. Failures stay debug-level.
          .then(() => sweepAgentWork({
            git: sweepGit, ttlMs: cfg.ttlMs, archiveTtlMs: cfg.agentWorkArchiveTtlMs, now, signal: sweepAbort.signal,
            // gh resolves the repo from the scratch repo's `origin`. Unknown (null) => branch kept.
            hasOpenPr: (branch) => openPr({ cwd: sweepDir, token, branch, provider: envelope?.repository?.provider || 'github', signal: sweepAbort.signal }),
          }))
          .then((r) => {
            if (r?.deleted?.length) logger.info?.(`${prefix} (${corr}): reclaimed ${r.deleted.length} orphaned agent-work branch(es): ${r.deleted.map((d) => `${d.ref} [${d.why}]`).join(', ')}.`);
            if (r?.purged?.length) logger.info?.(`${prefix} (${corr}): purged ${r.purged.length} expired agent-work archive ref(s): ${r.purged.map((d) => d.ref).join(', ')}.`);
            if (r?.kept?.length) log.debug(`agent-work branch GC kept ${r.kept.length} stale branch(es): ${r.kept.map((k) => `${k.ref} [${k.why}]`).join(', ')}.`);
            if (r?.deleted?.length || r?.purged?.length) return;
            if (sweepAbort.signal.aborted) log.debug(`agent-work branch GC bounded at ${GC_OVERALL_TIMEOUT_MS}ms — aborted its in-flight git and drained; leftover branches reclaimed on a later sweep.`);
            else if (r?.error) log.debug(`agent-work branch GC skipped — ${redactToken(oneLineLog(r.error), token)}.`);
          }, (err) => log.debug(`agent-work branch GC threw — ${redactToken(oneLineLog(err?.message || err), token)}.`))
          .finally(() => { clearTimeout(deadlineTimer); if (sweepDir) { try { rmSync(sweepDir, { recursive: true, force: true }); } catch { /* best effort */ } } });
      } catch (err) {
        if (sweepDir) { try { rmSync(sweepDir, { recursive: true, force: true }); } catch { /* best effort */ } }
        log.debug(`WIP checkpoint GC not started — ${redactToken(oneLineLog(err?.message || err), token)}.`);
      }
    }

    const branch = provisioned.workingBranch || null;
    // The SHA this run currently owns on the ref: the checkpoint we restored to
    // begin with, then each checkpoint we successfully push. `discard()` leases its
    // delete against it so a stale activation cannot delete a newer owner's WIP.
    let ownedSha = prior?.sha || '';
    let varWarned = false;
    let resumeVarWarned = false;
    // #296 (review): the in-flight ABORT-path metadata write (`setVar` fired
    // fire-and-forget on a force-stop flush, below). The force-stop recovery path
    // later writes the durable recovery ref to the SAME process-scoped
    // `resumeFromCheckpoint` slot. If this earlier WIP write is still in flight and
    // lands AFTER the recovery-pointer write, it overwrites the recovery pointer with
    // a stale WIP ref — and once the WIP TTL expires, auto-resume can no longer
    // discover the still-existing recovery ref. Track the promise so the recovery
    // path can AWAIT it (bounded) before writing the recovery pointer, guaranteeing
    // the recovery write lands last. The WIP write still lands on its own when
    // promotion fails (the fallback is retained); we only serialize the ordering.
    let abortMetaWrite = null;
    const setVar = typeof camunda?.createElementInstanceVariables === 'function' && job?.elementInstanceKey
      ? (res, signal = null) => {
        // #296 (review r4245278256): bind these shared process-scoped writes to the
        // job abort signal for NON-`abort` checkpoints (periodic/`failed`). A periodic
        // or failed checkpoint can be AWAITING this mutation (`await setVar(res).promise`
        // below) when heartbeat lease loss interrupts the raw runner and releases the
        // slot; a replacement activation may then publish a newer `resumeFromCheckpoint`
        // pointer before this stale call completes and overwrites it — and the later
        // post-flush signal recheck cannot undo a write that already landed. Passing
        // `abortSignal` makes `withDeadline` cancel the in-flight SDK call the instant
        // the lease is lost, so the stale write is torn down and can never land late.
        // The `abort`-reason path deliberately passes NO signal: that write is owned by
        // the dedicated `settleAbortMetaWrite` flow (recovery-deadline governed), which
        // must still fire AFTER the job abort during the force-stop recovery window.
        // #296: run the element-scope and process-scope writes CONCURRENTLY, not
        // sequentially. Each carries its own CP_SDK_TIMEOUT_MS deadline, so a
        // sequential pair could stall for 2× the timeout (20s) — enough to exhaust
        // the whole FORCE_STOP_RECOVERY_MS budget during a force-stop flush and
        // starve the recovery git promotion. Racing them caps the worst case at a
        // single timeout, and each has an independent try/catch so one failing (or
        // being absent, e.g. no processInstanceKey) never blocks the other.
        // #296 (review, r4244281967): RETAIN the underlying CancelablePromise(s) so
        // the abort path can CANCEL them when the recovery deadline fires — not just
        // stop awaiting. Otherwise a fire-and-forget abort write whose own SDK timeout
        // outlasts the recovery window stays in flight after the worker yields and can
        // land LATE over a newer activation's `resumeFromCheckpoint`. The SDK returns a
        // CancelablePromise (toCancelable); `.cancel?.()` is a no-op for a plain promise
        // (the test stubs), so capturing the raw return is enough.
        const rawWrites = [
          camunda.createElementInstanceVariables({
            elementInstanceKey: String(job.elementInstanceKey),
            variables: { agentCheckpoint: { ref, sha: res.sha, head: res.head, at: res.at, reason: res.reason, branch } },
            local: true,
          }),
        ];
        const writes = [
          withDeadline(rawWrites[0], CP_SDK_TIMEOUT_MS, 'createElementInstanceVariables', signal || undefined).catch((err) => {
            if (!varWarned) { varWarned = true; log.warn(`could not set the agentCheckpoint variable — ${oneLineLog(err?.message || err)}; checkpoints still pushed to ${ref}.`); }
          }),
        ];
        // #295: also record the ref at the PROCESS instance scope (local on the root
        // scope key = the process instance key). Unlike the local `agentCheckpoint`
        // above, this survives the element re-entry an SLA escalation triggers, so a
        // resumed run (a NEW element instance) can find and adopt its predecessor's
        // checkpoint via `resumeFromCheckpoint`. Best-effort and independent of the
        // local write; a failure never blocks the push.
        if (job?.processInstanceKey) {
          const rawProcess = camunda.createElementInstanceVariables({
            elementInstanceKey: String(job.processInstanceKey),
            variables: { resumeFromCheckpoint: { ref, sha: res.sha, elementInstanceKey: String(job.elementInstanceKey ?? ''), elementId: job.elementId ?? null, branch, at: res.at } },
            local: true,
          });
          rawWrites.push(rawProcess);
          writes.push(withDeadline(rawProcess, CP_SDK_TIMEOUT_MS, 'createElementInstanceVariables', signal || undefined).catch((err) => {
            if (!resumeVarWarned) { resumeVarWarned = true; log.warn(`could not set the resumeFromCheckpoint variable — ${oneLineLog(err?.message || err)}; a resumed run may not auto-find ${ref}.`); }
          }));
        }
        const promise = Promise.all(writes);
        // Cancel every in-flight underlying write (best-effort; no-op for plain
        // promises). Used by the abort path when the recovery deadline fires.
        const cancel = () => { for (const w of rawWrites) { try { w?.cancel?.(); } catch { /* best effort */ } } };
        return { promise, cancel };
      }
      : null;

    const checkpoint = createWorkspaceCheckpoint({
      git,
      ref,
      baseSha: provisioned.startSha || '',
      // The RAW base ref this run was provisioned against — recorded UNSANITIZED so a
      // later restore can prove two per-run fallbacks share a base without relying on
      // the ambiguous sanitized branch segment (see CHECKPOINT_BASEREF_TRAILER).
      baseRefName: provisioned.baseBranch || '',
      runId: String(runId || ''),
      // When a prior snapshot EXISTED but could NOT be restored (branch-mismatch /
      // detached refusal, or a diverged patch that did not apply), its content lives
      // ONLY on the ref. Do NOT hand this run ownership of it: with `expectSha`/
      // `priorRunId` set, the first checkpoint would `--force-with-lease` over the
      // ref and destroy the only copy of that un-restored snapshot. Withholding
      // ownership makes the first push a create-only that the existing ref rejects,
      // so checkpointing disables for this activation and the old ref is left intact
      // for explicit recovery (matching `priorNotRestored` retaining it on discard).
      expectSha: priorNotRestored ? '' : (prior?.sha || ''),
      priorRunId: priorNotRestored ? '' : (prior?.runId || ''),
      startupFetchFailed,
      maxFileBytes: cfg.maxFileBytes,
      // Include any credential embedded in the origin URL's userinfo: provisioning
      // preserves author-supplied userinfo (authUrl), and for such credential-bearing
      // URLs `token` is null, so the URL password would otherwise be absent from the
      // scan set and a changed file echoing it could enter the readable WIP ref.
      secretValues: normalizeSecretValues([...(secretValues || []), token, ...credentialsFromUrl(originUrl)]),
      message: `nano: WIP checkpoint for job ${job.jobKey}`,
    });
    const checkpointer = createCheckpointer({
      checkpoint,
      minIntervalMs: cfg.minIntervalMs,
      intervalMs: cfg.intervalMs,
      logger: log,
      onCheckpoint: async (res) => {
        ownedSha = res.sha;
        log.debug(`WIP checkpoint ${ref}@${res.sha.slice(0, 12)} pushed (${res.reason})${res.excluded?.length ? `; excluded ${res.excluded.map((e) => `${e.path} [${e.why}]`).join(', ')}` : ''}.`);
        if (!setVar) return;
        // #296: `ownedSha` (above) is the only state preserveRecovery() needs from
        // this callback, and it is already set. Only a FORCE-STOP (`abort`) flush
        // fires the metadata writes off the serialized flush/promote chain: that path
        // is bounded by FORCE_STOP_RECOVERY_MS and the worker returns early (no
        // settle), so awaiting a hung engine there could burn the whole recovery
        // budget before the recovery git promotion runs — and the durable recovery
        // ref, not these vars, is the durable artifact of a force-stopped run.
        // A `failed` flush is DIFFERENT: the job settles (settleJob.fail) right after
        // the flush returns, and a retry/reactivation can read variables before a
        // fire-and-forget `resumeFromCheckpoint` write is durable — worse, a delayed
        // process-scoped write could overwrite a NEWER activation's pointer. So the
        // failed path (and every normal checkpoint) AWAITS the write before
        // settlement, keeping the predecessor pointer durable before the job settles.
        // #296 (review r4245278256): and it passes `abortSignal`, so if heartbeat lease
        // loss fires DURING this awaited write the in-flight SDK call is cancelled — a
        // replacement activation then owns the slot and this run's now-stale pointer can
        // never land late over its newer value.
        // #296 (review): on the abort path, CAPTURE the fire-and-forget write (promise +
        // cancel) so the force-stop recovery path can await it before writing the
        // recovery pointer to the same slot — otherwise a slow WIP write lands after and
        // clobbers the recovery ref. `.promise.catch(() => {})` keeps it fire-and-forget
        // for the flush; the settled/rejected result is irrelevant to the caller. The
        // retained `cancel` lets settleAbortMetaWrite tear down the in-flight SDK call
        // when the recovery deadline fires (r4244281967), so it can never land late. This
        // path deliberately passes NO abortSignal to setVar: the abort write is owned by
        // settleAbortMetaWrite's recovery-deadline flow and must outlive the job abort.
        if (res.reason === 'abort') { const w = setVar(res); abortMetaWrite = { promise: w.promise.catch(() => {}), cancel: w.cancel }; return; }
        await setVar(res, abortSignal || undefined).promise;
      },
    });
    return {
      ref,
      mode: cfg.mode,
      checkpointer,
      restored,
      priorNotRestored,
      flushTimeoutMs: cfg.flushTimeoutMs,
      // #296 (review): the git SIGKILL grace window, surfaced so the force-stop path
      // can reserve a real drain window for close() instead of the 1ms an expired
      // shared deadline would otherwise hand it (see the force-stop block).
      gitKillGraceMs: cfg.gitKillGraceMs,
      // #296 (F9): abort the recovery-deadline controller — tears down an in-flight
      // checkpoint/recovery git push so `stop()`/`close()` settle promptly. Driven by
      // the force-stop path once the recovery budget expires (NOT by the job's
      // abortSignal, which fires BEFORE recovery runs and would fail every recovery
      // command). Also aborts the background GC sweep so the ONE shared force-stop
      // deadline bounds recovery AND cleanup together — otherwise a still-running
      // (up to 120s) sweep could hold close()'s drain past the supervisor's SIGKILL
      // window even after recovery settled. Idempotent / best-effort; a no-op once
      // already aborted.
      abortRecovery() {
        try { recoveryController.abort(); } catch { /* best effort */ }
        try { gcAbort?.abort(); } catch { /* best effort */ }
      },
      // Adopt a credential the job ROTATED after this checkpointer was created —
      // e.g. finalizeGit's push auth-failure recovery re-read a fresh gh token
      // (its `rotatedToken`). The post-ack ref deletion (`discardAfterAck`) rebuilds
      // its own askpass purely from `token`, so re-binding `token` here is enough
      // to make the cleanup push authenticate with the live credential instead of
      // the one the remote already rejected — otherwise the WIP ref lingers until a
      // later GC (Copilot review on #293). Ignored when the token is unchanged or
      // falsy; the live checkpointer has already stopped by the time this is called.
      updateCredential(nextToken) {
        if (nextToken && nextToken !== token) token = nextToken;
      },
      // #296 (review): await the in-flight ABORT-path metadata write (the WIP
      // `resumeFromCheckpoint` write fired fire-and-forget on a force-stop flush),
      // bounded, so the force-stop recovery path can guarantee ITS recovery-pointer
      // write to the same slot lands LAST (a slow WIP write must not overwrite the
      // durable recovery ref). Best-effort, never throws; resolves immediately when
      // no abort write is in flight. The caller bounds the wait inside the shared
      // force-stop budget, so a hung engine cannot stall the force-stop exit.
      // #296 (review, r4244116341): accept the recovery-deadline `signal` so this SDK
      // await is cancelled by the SAME deadline that tears down the recovery git — the
      // recover chain must SETTLE (not dangle) when the budget expires, so a stale
      // continuation can never write the old recovery pointer over a reactivated
      // worker's newer one.
      // #296 (review, r4244281967): stopping the AWAIT is not enough — the underlying
      // `createElementInstanceVariables` mutation would otherwise stay in flight past
      // the deadline and could land LATE over a newer activation's `resumeFromCheckpoint`.
      // So when `signal` aborts we also CANCEL the retained CancelablePromise(s)
      // (`abortMetaWrite.cancel()`), aborting the fetch so the late settle can never land.
      async settleAbortMetaWrite(signal = null) {
        const w = abortMetaWrite;
        if (!w) return;
        if (signal?.aborted) { try { w.cancel?.(); } catch { /* best effort */ } return; }
        if (!signal) { try { await w.promise; } catch { /* best effort */ } return; }
        let onAbort = null;
        try {
          await Promise.race([
            w.promise.catch(() => {}),
            new Promise((res) => { onAbort = () => { try { w.cancel?.(); } catch { /* best effort */ } res(); }; signal.addEventListener('abort', onAbort, { once: true }); }),
          ]);
        } catch { /* best effort */ } finally { if (onAbort) signal.removeEventListener('abort', onAbort); }
      },
      // #295: promote the latest snapshot to a durable recovery ref on an SLA
      // cancellation or a force-stop. `refs/nano/recovered/<elementInstanceKey>`
      // lives OUTSIDE the `refs/nano/wip/*` namespace, so it survives the
      // per-checkpoint WIP cleanup (`discardAfterAck`, which only deletes WIP refs)
      // and workspace reaping — long enough for the human escalation to be answered
      // and the work recovered. It is NOT exempt from the orphan GC, though: the
      // sweep reclaims it under the same process-terminal / 7d-TTL policy as a WIP
      // ref (#296), sparing it only while its process is still ACTIVE. Returns
      // `{ ref, sha }` (surfaced in the job outcome) or
      // null when there is nothing durable to preserve / the push failed. Best-effort;
      // never throws. The live WIP ref is kept too (this is an additional durable copy).
      async preserveRecovery(reason = 'recovery') {
        // Copilot review on #295: the caller invokes this right after a BOUNDED
        // `flush()`, which can RETURN while its forced checkpoint is still in flight
        // — and `ownedSha` is only updated later, by `onCheckpoint`, once that
        // checkpoint's push resolves. Reading `ownedSha` immediately could therefore
        // see `null`/the pre-flush SHA and promote an older snapshot (or nothing).
        // DRAIN the checkpoint chain first (`stop()` resolves once the in-flight
        // chain settles, letting `onCheckpoint` record the latest SHA) so the SHA
        // selected below is the newest snapshot this run actually pushed. This
        // mirrors the success path, which already `stop()`s before finalizeGit.
        try { await checkpointer.stop(); } catch { /* best effort — fall through to the last recorded ownedSha */ }
        if (!ownedSha) return null;
        const recRef = recoveredCheckpointRef(job?.elementInstanceKey);
        if (!recRef) return null;
        try {
          // Fence the recovery promotion against the sha we OBSERVE on the ref now,
          // so a slower/stale activation that observed an older/absent value loses
          // the lease once a newer run moved it, instead of blind-forcing over
          // whatever is current (Copilot review on #296).
          const prevRecSha = await observeRemoteRefSha({ git, ref: recRef });
          // #296 (F7/F10): a bare CAS against the just-observed value is NOT ownership
          // — a superseded activation can observe the newer run's `shaB` here and
          // still overwrite it with its older `ownedShaA`. Mirror the WIP path's
          // `Nano-Checkpoint-Run` ownership check: only overwrite an EXISTING recovery
          // ref when it is POSITIVELY identified as either ours (a re-preservation by
          // this same run) or the run we explicitly superseded (`prior?.runId`). An
          // absent ref is a create-only write. FAIL CLOSED: if the owner cannot be
          // positively identified — the ownership fetch THREW/failed, or the ref
          // carries no `runId` trailer — refuse the overwrite rather than fall through
          // to the CAS, so a transient read failure can never let a stale activation
          // clobber a newer (or unknown) run's recovery point (F10). The WIP ref +
          // TTL remain the fallback in every refused case.
          if (prevRecSha) {
            let ownerRunId = '';
            let ownerKnown = false;
            try { ownerRunId = (await fetchCheckpoint({ git, ref: recRef }))?.runId || ''; ownerKnown = true; } catch { ownerKnown = false; }
            const myRun = String(runId || '');
            const supersededRun = String(prior?.runId || '');
            const mine = ownerKnown && ownerRunId && (ownerRunId === myRun || (supersededRun && ownerRunId === supersededRun));
            if (!mine) {
              const who = !ownerKnown ? 'could not be read (transient)' : (ownerRunId ? `owned by another run (${ownerRunId})` : 'carries no run identity');
              log.warn(`recovery checkpoint ${recRef} ${who} — refusing to overwrite it; the WIP ref ${ref} is still retained for recovery.`);
              return null;
            }
          }
          const r = await pushNamedRef({ git, ref: recRef, sha: ownedSha, expectSha: prevRecSha });
          if (r?.ok) {
            logger.info?.(`${prefix} (${corr}): preserved a durable recovery checkpoint ${recRef}@${ownedSha.slice(0, 12)} (${reason}) — it survives the per-checkpoint WIP cleanup and workspace reaping (the orphan GC spares it while its process stays active, up to the ${Math.round(cfg.ttlMs / 86400000)}d TTL backstop, which reclaims it regardless of process state) so the SLA-cancelled/force-stopped run can be recovered and resumed.`);
            return { ref: recRef, sha: ownedSha };
          }
          if (r?.staleLease) {
            // A newer activation already preserved a recovery point on this ref;
            // keep theirs. Our WIP ref is still retained as a fallback.
            log.warn(`recovery checkpoint ${recRef} was moved by a newer activation — keeping its recovery point; the WIP ref ${ref} is still retained for recovery.`);
            return null;
          }
          log.warn(`could not preserve recovery checkpoint ${recRef} — ${redactToken(r?.error || 'unknown', token)}; the WIP ref ${ref} is still retained for recovery.`);
        } catch (err) {
          log.warn(`could not preserve recovery checkpoint ${recRef} — ${redactToken(oneLineLog(err?.message || err), token)}; the WIP ref ${ref} is still retained for recovery.`);
        }
        return null;
      },
      // #296 (review, r4244827082): re-verify, IMMEDIATELY before the process-scoped
      // `resumeFromCheckpoint` recovery-pointer write, that THIS run still owns the
      // durable recovery ref it just preserved. `preserveRecovery` fences the GIT ref
      // (CAS + `Nano-Checkpoint-Run` ownership), but the subsequent process-scoped
      // variable write is unconditional last-writer-wins: a superseded activation that
      // won its ref earlier can still land its stale pointer AFTER a newer activation
      // (which re-activated the job on lease loss) published its own. Close that
      // residual race by re-observing the recovery ref now and confirming it still
      // resolves to the sha this run preserved AND is still owned by this run (or the
      // run it explicitly superseded) — the same ownership rule the GIT fence applies.
      // FAIL CLOSED: any read failure, a moved/absent ref, or an owner that is not
      // positively this run returns false, so the caller SKIPS the variable write and
      // leaves the newer activation's pointer intact (the pushed ref stays the durable
      // fallback). `expectedSha` is the sha this run's preserveRecovery returned.
      // #296 (review, r4244916101): accept a per-call `signal` and run the git reads
      // on a DEDICATED runner bound to it (AND the recovery deadline). The caller
      // races this against a 5s timeout; without a wired signal the losing branch
      // left the verify's git process live on the 60s runner — untracked by
      // checkpointer.stop()/gc — so recover() returned and the run dir was reaped
      // under a live git. Binding the runner to the per-call signal lets the caller
      // abort+await the verify on timeout so it is SETTLED before cleanup proceeds.
      async verifyRecoveryOwnership(expectedSha, { signal } = {}) {
        try {
          const recRef = recoveredCheckpointRef(job?.elementInstanceKey);
          if (!recRef || !expectedSha) return false;
          // Combine the per-call abort with the recovery-deadline abort so EITHER
          // tears the git down (whichever fires first). AbortSignal.any is Node 20+.
          const signals = [recoveryController.signal, signal].filter(Boolean);
          const combined = signals.length > 1 ? AbortSignal.any(signals) : (signals[0] || undefined);
          const vgit = mkGit({ cwd: provisioned.workspaceDir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs, signal: combined });
          const curSha = await observeRemoteRefSha({ git: vgit, ref: recRef });
          if (!curSha || curSha !== expectedSha) return false;
          let ownerRunId = '';
          try { ownerRunId = (await fetchCheckpoint({ git: vgit, ref: recRef }))?.runId || ''; } catch { return false; }
          const myRun = String(runId || '');
          const supersededRun = String(prior?.runId || '');
          return Boolean(ownerRunId) && (ownerRunId === myRun || (supersededRun && ownerRunId === supersededRun));
        } catch { return false; }
      },
      // True when the workspace still holds checkpoint content NOT captured by a
      // commit, so the pushed branch does not represent it (an uncommitted restored
      // or working delta that lives only on the WIP ref). The discard-on-ack gate
      // uses this: `gitResult.pushed` alone is not proof the WIP is durable — the
      // agent can push an unrelated commit while restored changes stay uncommitted.
      // Best-effort; on any git error we report "dirty" so the caller KEEPS the ref.
      async hasUncommittedChanges() {
        try {
          const r = await git(['status', '--porcelain', '--untracked-files=all']);
          if (r.status !== 0) return true;
          return (r.stdout || '').trim().length > 0;
        } catch { return true; }
      },
      // Stop snapshotting and wait for in-flight git work (checkpoint + GC) so the
      // run dir can be reaped safely. `close()` is bounded by `closeTimeoutMs` so a
      // force-stopped worker is never held past the supervisor's SIGKILL backstop by
      // the (up to 120s) GC sweep: on the deadline we stop awaiting and let the
      // caller proceed (the in-flight checkpoint git AND the GC sweep are both
      // cancelled by the recovery DEADLINE — abortRecovery() — so the chain settles on
      // its own). The force-stop caller passes only the REMAINING of the one shared
      // force-stop budget, so recovery + this drain never exceed it together. Default
      // 0 = unbounded (normal/failed paths fully drain).
      async close({ timeoutMs = 0 } = {}) {
        const drain = (async () => { await checkpointer.stop(); await gc; })();
        if (!timeoutMs) return drain;
        let t;
        const cap = new Promise((resolve) => { t = setTimeout(resolve, timeoutMs); t?.unref?.(); });
        try { return await Promise.race([drain, cap]); } finally { clearTimeout(t); }
      },
      async discard() {
        await checkpointer.stop();
        try {
          const r = await deleteCp({ git, ref, expectSha: ownedSha });
          if (r?.staleLease) log.debug(`WIP checkpoint ${ref} left intact — the ref moved to a newer activation; not deleting another owner's WIP.`);
          else if (!r?.ok) log.warn(`could not delete WIP checkpoint ${ref} — ${r?.error || 'unknown'}.`);
        } catch (err) {
          log.warn(`could not delete WIP checkpoint ${ref} — ${oneLineLog(err?.message || err)}.`);
        }
      },
      // Delete the ref once the engine has acknowledged the job's completion.
      // Independent of the (by then reaped) workspace: pushes the delete from a
      // throwaway scratch repo with its own askpass helper. Never throws; a ref left
      // behind is reclaimed by the orphan GC once the element instance is terminal.
      async discardAfterAck() {
        await checkpointer.stop();
        await gc;
        if (!originUrl) { log.warn(`could not delete WIP checkpoint ${ref} — workspace had no origin URL; the orphan GC will reclaim it.`); return; }
        let dir = null;
        try {
          dir = mkdtempSync(join(tmpdir(), 'nano-wip-'));
          const gitEnv = { ...(provisioned.gitEnv || process.env), GIT_TERMINAL_PROMPT: '0' };
          delete gitEnv.GIT_ASKPASS;
          delete gitEnv.GIT_TOKEN;
          const askpass = token ? writeAskpass(dir, token) : null;
          if (askpass) { gitEnv.GIT_ASKPASS = askpass; gitEnv.GIT_TOKEN = token; }
          // A plain (non-bare) repo: `safe.bareRepository=explicit` refuses implicit bare dirs.
          const scratch = mkGit({ cwd: dir, env: gitEnv, timeoutMs: cfg.gitTimeoutMs });
          const init = await scratch(['init', '--quiet', '.']);
          if (init.status !== 0) throw new Error(`git init failed: ${oneLineLog(init.stderr || init.stdout || '')}`);
          // Configure origin through the throwaway repo's protected `.git/config`
          // (a 0700 tmpdir) rather than passing `originUrl` positionally to
          // `git push`: `authUrl` preserves any userinfo an author embedded in
          // `repository.url`, and an argv URL would leak those credentials into the
          // push process's argv / `ps` listing. Writing the config file directly
          // keeps the URL off argv entirely (a `git remote add` would still expose
          // it); auth still flows through GIT_ASKPASS (thread 4099558181).
          const escUrl = originUrl.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
          appendFileSync(join(dir, '.git', 'config'), `[remote "origin"]\n\turl = "${escUrl}"\n`);
          const r = await deleteCp({ git: scratch, ref, expectSha: ownedSha });
          if (r?.ok) log.debug(`deleted WIP checkpoint ${ref} after the engine acknowledged completion.`);
          else if (r?.staleLease) log.debug(`WIP checkpoint ${ref} left intact — the ref moved to a newer activation; the orphan GC will reclaim it if needed.`);
          else log.warn(`could not delete WIP checkpoint ${ref} — ${redactToken(r?.error || 'unknown', token)}; the orphan GC will reclaim it.`);
        } catch (err) {
          log.warn(`could not delete WIP checkpoint ${ref} — ${redactToken(oneLineLog(err?.message || err), token)}; the orphan GC will reclaim it.`);
        } finally {
          if (dir) { try { rmSync(dir, { recursive: true, force: true }); } catch { /* best effort */ } }
        }
      },
    };
  } catch (err) {
    log.warn(`WIP checkpoint setup failed — ${oneLineLog(err?.message || err)}; continuing without checkpoints.`);
    return null;
  }
}

// Decide the agentic/transcript relay's close reason (normal / job-killed / error)
// for a finished job. Pure + exported so the close-reason contract is unit-tested
// without spinning a full worker job. `error` must cover ANY hard finalization
// failure: a killed run (`job-killed` takes precedence), a run that did not
// complete, a failed harness result, OR a stranded-work finalize — the latter is
// keyed off `pushFailed`, NOT `pushError`, because the branch-mismatch and
// incomplete-scan paths set `pushFailed` (with `branchMismatch`/`scanError`)
// WITHOUT attempting a push, so `pushError` is absent yet the work is preserved and
// the loud error is logged (#229 relay close-reason).
function computeRelayCloseReason(result, runCompleted, gitResult) {
  if (result?.aborted) return 'job-killed';
  if (!runCompleted || (result && result.ok === false) || gitResult?.pushFailed || gitResult?.pushError) return 'error';
  return 'normal';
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
function* pushWithAuthRecovery({ pushArgs, workspaceDir, gitEnv, token, credentialSource = null, timeoutMs = () => 120_000, log = null, label = 'git push' }) {
  // The full rationale for the retry lives in the #293 notes: only a gh-cache
  // credential may be swapped; only a DIFFERENT fresh token retries; the
  // anonymous null→fresh recovery mints an askpass in the PARENT run dir (never
  // inside the worktree) and restores global config; the env is rebound to the
  // fresh credential whenever the retry ran; a failed retry is the reported one.
  const pushTimeout = timeoutMs();
  let push = yield { args: [...credArgs(gitEnv), 'push', ...pushArgs], opts: { cwd: workspaceDir, env: gitEnv, timeoutMs: pushTimeout } };
  let pushFailureToken = token;
  let pushFailureTimeout = pushTimeout;
  if (push.status !== 0 && credentialSource === 'gh-cache' && isGitAuthFailure(describeGitFailure('git push', push, { token, timeoutMs: pushTimeout }))) {
    const fresh = recoverGhTokenAfterAuthFailure(token, { budgetMs: timeoutMs() });
    if (fresh) {
      log?.info?.(`${label}: git push auth failed — the cached gh token may be stale; re-read it (${describeGhAuthToken(ghAuthTokenInfo())}) and retrying the push once`);
      const retryEnv = { ...gitEnv, GIT_TOKEN: fresh };
      if (!retryEnv.GIT_ASKPASS) {
        const retryAskpass = writeAskpass(dirname(workspaceDir), fresh);
        if (retryAskpass) {
          retryEnv.GIT_ASKPASS = retryAskpass;
          delete retryEnv.GIT_CONFIG_GLOBAL;
        }
      }
      const retryTimeout = timeoutMs();
      const retry = yield { args: [...credArgs(retryEnv), 'push', ...pushArgs], opts: { cwd: workspaceDir, env: retryEnv, timeoutMs: retryTimeout } };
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

function runPushSync(gen, runner = runGit) {
  let step = gen.next();
  while (!step.done) step = gen.next(runner(step.value.args, step.value.opts));
  return step.value;
}

async function runPushAsync(gen, runner = runGitAsyncForPush) {
  let step = gen.next();
  while (!step.done) step = gen.next(await runner(step.value.args, step.value.opts));
  return step.value;
}

// Async runGit-shaped runner (same result shape as runGit) for the broker path. The child is a
// process-group leader (POSIX) so a timeout/abort terminates git AND its transport/askpass
// descendants (SIGTERM, then SIGKILL after a grace window), and the promise settles only on
// `close` — after all child I/O has closed — never on an abort `error` while git still runs.
function runGitAsyncForPush(args, { cwd, env, timeoutMs = 120_000, signal, killGraceMs = 5000 } = {}) {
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
    child.stdout.on('data', (d) => { stdout += d; });
    child.stderr.on('data', (d) => { stderr += d; });
    child.on('error', (e) => { spawnError = e; if (child.pid === undefined) child.emit('close', null, null); });
    child.on('close', (code, sig) => {
      clearTimeout(timer); if (killTimer) clearTimeout(killTimer);
      signal?.removeEventListener?.('abort', onAbort);
      if (spawnError) return resolveRun({ status: null, stdout, stderr: [stderr.trim(), [spawnError.code, spawnError.message].filter(Boolean).join(': ')].filter(Boolean).join('\n'), signal: null, timedOut, timeoutMs });
      resolveRun({ status: code ?? (sig ? 128 : null), stdout, stderr: signal?.aborted && !timedOut ? `${stderr}git push aborted\n` : stderr, signal: sig || null, timedOut, timeoutMs });
    });
  });
}

/** `git@host:path` / `ssh://…` — the clone authenticated through the host's SSH setup. */
function isSshRemoteUrl(url) {
  const s = String(url ?? '').trim();
  if (/^[^/@:]+@[^/:]+:/.test(s)) return true;
  try { return new URL(s).protocol === 'ssh:'; } catch { return false; }
}

/**
 * #438: the broker's protected set — base names (provisioned, envelope base, baseRef) plus
 * main/master, ALWAYS kept, even when one of them is also the working branch (a job working on
 * `main` must not get a brokered mid-job push to it; finalizeGit's own policy handles that).
 */
function brokerProtectedBranches(provisioned, envelope) {
  return [...new Set([provisioned?.baseBranch, envelope?.branch?.base, envelope?.repository?.baseRef, 'main', 'master']
    .filter((b) => typeof b === 'string' && b.trim()).map((b) => b.trim()))];
}

// #438: an agent's brokered mid-job push. Same implementation as finalizeGit's push
// (pushWithAuthRecovery), driven asynchronously; runs in the job worktree with the
// host credential and the repo-local code-running/redirecting git config pinned off.
// The push goes to an EXPLICIT url built from the policy-validated repo (never re-resolving the
// agent-writable `origin`), with per-URL proxy/resolve/CA/rewrite pins (brokerPushUrlConfig).
const HOST_CA_CANDIDATES = ['/etc/ssl/certs/ca-certificates.crt', '/etc/pki/tls/certs/ca-bundle.crt', '/etc/ssl/ca-bundle.pem', '/etc/ssl/cert.pem'];
function hostGitHttp(url, env) {
  // The host's own setting, read from a neutral cwd (no repo config in play).
  const read = (key) => {
    const r = spawnSync('git', ['config', '--get-urlmatch', key, url], { cwd: tmpdir(), env: { ...env, GIT_DIR: join(tmpdir(), 'nano-no-such-repo') }, encoding: 'utf8', timeout: 5000 });
    return r.status === 0 ? String(r.stdout).trim() || null : null;
  };
  const caInfo = env.GIT_SSL_CAINFO || read('http.sslcainfo') || HOST_CA_CANDIDATES.find((p) => { try { return statSync(p).isFile(); } catch { return false; } }) || null;
  // The host-approved proxy (git config from a neutral context, else the standard env vars) —
  // pinned instead of the workspace's, so proxy-only hosts still reach GitHub.
  const hostProxy = read('http.proxy') || env.https_proxy || env.HTTPS_PROXY || env.all_proxy || env.ALL_PROXY || null;
  return { hostCaInfo: caInfo, hostCaPath: env.GIT_SSL_CAPATH || read('http.sslcapath'), hostProxy };
}
// Per-workspace serialization: concurrent brokered pushes + their tracking-ref updates run one at a
// time, so an older push that returns late can never overwrite a newer recorded remote tip.
const brokerPushQueues = new Map();
// Issue #472: worker-log diagnostics for a failed brokered push — exit status and the last
// stderr line (token redacted), plus any askpass refusal line, so it is diagnosable without
// the agent transcript.
function brokeredPushFailureSummary(push, token) {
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
const TRANSIENT_PUSH_RE = /remote end hung up unexpectedly|unexpected disconnect while reading sideband|early EOF|RPC failed|Connection reset by peer|was not closed cleanly/i;
function isTransientPushDisconnect(push, token) {
  if (!push || push.status === 0 || push.timedOut) return false;
  const err = String(push.stderr || '');
  if (!TRANSIENT_PUSH_RE.test(err) || /\[rejected\]|\[remote rejected\]|nano askpass:|nano credential helper:|unable to read askpass response|git \(nano broker\): refused/.test(err)) return false;
  return !isGitAuthFailure(describeGitFailure('git push', push, { token, timeoutMs: push.timeoutMs }));
}
function brokeredAgentPush(opts) {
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
async function brokeredAgentPushOnce({ pushArgs, signal, trackingRemote = 'origin', remote = null, rawUrls = null, workspaceDir, gitEnv, token, credentialSource, repo = null, transport = 'https', logger = null, label = 'brokered git push', timeoutMs = 300_000, _runner = null, _remoteUrl = null, _hostCa = null }) {
  const runner = _runner || ((args, opts) => runGitAsyncForPush(args, { ...opts, signal }));
  const baseEnv = gitEnv || process.env;
  const refuse = (m) => ({ status: 1, stdout: '', stderr: `git (nano broker): refused — ${m}\n` });
  // Local helper git (config audits) runs credential-free with hooks and executable repo config off.
  const localEnv = brokerPushEnv(baseEnv);
  for (const k of ['GIT_TOKEN', 'GIT_ASKPASS', 'SSH_ASKPASS', 'GH_TOKEN', 'GITHUB_TOKEN']) delete localEnv[k];
  const localGit = (args) => runGit(args, { cwd: workspaceDir, env: localEnv, timeoutMs: 5000 });
  const dest = remote ?? trackingRemote ?? 'origin';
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
  if (trackingRemote && localGit(['config', '--get-all', `remote.${trackingRemote}.receivepack`]).status === 0) return refuse(`remote '${trackingRemote}' sets receivepack; not available through the broker`);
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
  const pins = [...brokerPushUrlConfig(url, ca)];
  for (const raw of raws) if (raw !== url) pins.push([`url.${url}.insteadOf`, raw], [`url.${url}.pushInsteadOf`, raw]);
  if (trackingRemote) pins.push([`remote.${trackingRemote}.proxy`, ca.hostProxy || '']);
  // Issue #472: hand the token out through a credential helper scoped to the validated repo path
  // (protocol + host + path), never through a URL-username-gated askpass: git 2.56 drops the
  // nonce user from the URL it passes send-pack, so the receive-pack POST asks a bare
  // `Username for 'https://github.com'` that no prompt gate can safely answer. Any other repo,
  // host or protocol (e.g. a URL added to repo config after the audit) gets no credential.
  let credDir = null;
  let credEnv = null;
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
      credEnv = { GIT_ASKPASS: refuser, NANO_CRED_SCOPE: JSON.stringify(credScope) };
    } catch (e) {
      if (credDir) try { rmSync(credDir, { recursive: true, force: true }); } catch { /* best effort */ }
      return refuse(`could not install the scoped credential helper (${e?.message || e})`);
    }
  }
  const pushEnv = brokerPushEnv(baseEnv, pins);
  if (credScope) {
    Object.assign(pushEnv, credEnv);
    delete pushEnv.SSH_ASKPASS;
    delete pushEnv.NANO_ASKPASS_ONLY;
    if (token) pushEnv.GIT_TOKEN = token;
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
      pushEnv.NANO_SSH_ONLY_REPO = sshRepo;
    } catch (e) {
      if (gateDir) try { rmSync(gateDir, { recursive: true, force: true }); } catch { /* best effort */ }
      if (credDir) try { rmSync(credDir, { recursive: true, force: true }); } catch { /* best effort */ }
      return refuse(`could not install the ssh destination gate (${e?.message || e})`);
    }
  }
  try {
    // A transport retry reuses any credential the first attempt's auth recovery refreshed, so it
    // never re-pushes with the known-stale token (nor re-reads gh auth for it).
    const attempt = (env = pushEnv, tok = token) => runPushAsync(pushWithAuthRecovery({
      pushArgs, workspaceDir, gitEnv: env, token: tok, credentialSource,
      timeoutMs: () => timeoutMs, log: logger, label,
    }), runner);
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
    return outcome.push;
  } finally {
    if (gateDir) try { rmSync(gateDir, { recursive: true, force: true }); } catch { /* best effort */ }
    if (credDir) try { rmSync(credDir, { recursive: true, force: true }); } catch { /* best effort */ }
  }
}

function finalizeGit({ workspaceDir, gitEnv, startSha, workingBranch, baseBranch: effectiveBase, baseCloneSha = null, baseBaselineUnknown = false, hasPrBranch, envelope, token, logger = null, corr = '', budgetMs = 0, provisioned = false, keepRuns = false, credentialSource = null, _runGit = null, _pushGit = null, _reconcilePr = null, _postAttribution = null, prCreateAttempt = null, agentReport = null, agentHarnessOk = true, _openPr = null }) {
  const log = logger || getLogger(); // route observability through the injected logger (tests) or the host logger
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
  const opTimeoutMs = 120_000; // matches runGit's default; surfaced in a timeout reason
  const netDeadline = budgetMs > 0 ? Date.now() + Math.floor(budgetMs * 0.8) : 0;
  const netTimeoutMs = () => (netDeadline ? Math.min(opTimeoutMs, Math.max(1, netDeadline - Date.now())) : opTimeoutMs);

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
    const reflogArgs = noCommitYet
      ? ['rev-list', '--reflog', '--not', '--remotes']
      : ['rev-list', '--reflog', '--not', '--remotes', `refs/heads/${workingBranch}`];
    const reflog = runGit(reflogArgs, { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
    if (reflog.status === 0) {
      const reflogStray = reflog.stdout.trim().split('\n').filter(Boolean);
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
        : { expected: workingBranch, actual: null, offBranch: true, strandedOnBranch };
      const where = movedOff
        ? `HEAD is on '${currentBranch || '(detached)'}'`
        : `HEAD is back on '${workingBranch}' but ${offBranchStray.length} commit(s) were left on another local branch or an abandoned detached HEAD`;
      log.warn?.(`finalizeGit${cs}: ${where} — the harness moved HEAD off the provisioned work branch; refusing to push '${workingBranch}' (it would publish stale work and strand the ${out.strandedCommits.length} new commit(s)). Preserving workspace for recovery.`);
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
      const bf = runGit([...credArgs(), 'fetch', '--no-tags', '--end-of-options', 'origin', `refs/heads/${baseBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: bfTimeoutMs });
      if (bf.status === 0) {
        const fetched = runGit(['rev-parse', '--verify', '--quiet', 'FETCH_HEAD'], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
        const fetchedSha = fetched.status === 0 ? ((fetched.stdout || '').trim() || null) : null;
        // Measure how far the BASE advanced since we cloned, not how far our post-
        // work HEAD sits behind the new base tip: `beforeSha` is the base ref as of
        // clone, so `beforeSha..FETCH_HEAD` counts exactly the commits the base
        // gained.
        {
          const ahead = runGit(['rev-list', '--count', `${beforeSha}..FETCH_HEAD`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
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
    const pushOutcome = runPushSync(pushWithAuthRecovery({
      pushArgs: ['--set-upstream', 'origin', `refs/heads/${workingBranch}:refs/heads/${workingBranch}`],
      workspaceDir, gitEnv, token, credentialSource, timeoutMs: netTimeoutMs, log, label: `finalizeGit${cs}`,
    }), pushGit);
    let push = pushOutcome.push;
    gitEnv = pushOutcome.gitEnv;
    token = pushOutcome.token;
    const pushFailureToken = pushOutcome.pushFailureToken;
    const pushFailureTimeout = pushOutcome.pushFailureTimeout;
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
        const ls = lateScanGit([...credArgs(), 'ls-remote', '--heads', 'origin', `refs/heads/${workingBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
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
            const ff = lateScanGit([...credArgs(), 'fetch', '--no-tags', '--end-of-options', 'origin', `refs/heads/${workingBranch}`], { cwd: workspaceDir, env: gitEnv, timeoutMs: netTimeoutMs() });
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
        const commits = attempt ? [] : commitMessagesOf(workspaceDir, gitEnv, out.commits.slice().reverse(), { deadline: netDeadline });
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

// LEGACY flat reaper (pre-issue-#205). Reaps `run-*`/`res-*` directly under the
// runs ROOT — the shared-namespace design that caused the cross-worker data-loss
// incident. It is NO LONGER CALLED by the worker (which now allocates a private
// `worker-<incarnation>/` namespace and uses `reapOwnedNamespace` +
// `reclaimOrphanNamespaces`), and is retained ONLY so that (a) a mixed-version
// host with an OLD worker still running this code stays interoperable, and (b)
// the mixed-version regression test can assert this flat sweep never descends
// into a new `worker-*` namespace (it only matches the `run-`/`res-` prefixes at
// the root, so `worker-*` dirs are invisible to it). Do not reintroduce it into
// the worker cleanup path.
function reapAgentRunDirs({ maxAgeMs = 0, liveRunDirs = new Set() } = {}) {
  let reaped = 0;
  const root = agentRunsRoot();
  try {
    if (!existsSync(root)) return { reaped };
    const now = Date.now();
    for (const name of readdirSync(root)) {
      // Only reap the throwaway dirs this worker creates under agent-runs: the
      // `run-*` job workspaces and the `res-*` structured-result dirs (see the
      // `mkdtempSync(...)` calls in workAgent). Never touch unrelated files/dirs
      // an operator may have placed under agent-runs.
      if (!name.startsWith('run-') && !name.startsWith('res-')) continue;
      const p = join(root, name);
      if (liveRunDirs.has(p)) continue;
      try {
        const st = lstatSync(p);
        if (!st.isDirectory()) continue; // lstat: a symlink is not a dir ⇒ skipped, never followed
        if (maxAgeMs > 0 && now - st.mtimeMs < maxAgeMs) continue;
        rmSync(p, { recursive: true, force: true });
        reaped++;
      } catch { /* skip */ }
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}

// ---- Cross-process-safe worker run/result namespaces (issue #205) ----------
// The old shared flat `agent-runs/{run,res}-*` layout let ANY worker process's
// age-gated reaper delete another live worker's active checkout or result
// channel: `reapAgentRunDirs` excludes only ITS OWN caller's in-flight dirs, so
// a sibling process (empty `liveRunDirs`) treated an aged-but-active dir as
// garbage and removed it (data loss — see the incident in issue #205). Age is
// not evidence of completion; editing files inside a checkout does not refresh
// the enclosing dir's mtime.
//
// The fix isolates each worker PROCESS INCARNATION under its own
// `agent-runs/worker-<incarnation>/` namespace and splits cleanup in two:
//
//   * OWNER-SCOPED ordinary cleanup — a worker's startup/periodic reaper only
//     ever traverses its OWN namespace, where its `liveRunDirs` set is the sole
//     authority. It can never see, let alone delete, a sibling's dir.
//   * ORPHAN RECLAMATION — a separate, cross-process-safe sweep that may reclaim
//     ANOTHER incarnation's namespace ONLY on positive proof the owner process
//     is dead (PID-reuse-safe) and no harness it spawned survives, under an
//     exclusive lock with a final recheck. Unknown ownership/liveness always
//     RETAINS and logs an actionable diagnostic, never deletes.
//
// The `worker-` namespace prefix is deliberately invisible to the legacy flat
// `run-*`/`res-*` sweep, so an OLD worker still running the pre-fix code cannot
// enter a new namespace, and the new reaper never touches unowned legacy flat
// dirs. See issue #205 and the mixed-version rollout note in the README.

const WORKER_NS_PREFIX = 'worker-';
const OWNER_RECORD = 'owner.json';
const RECLAIM_LOCK = '.reclaiming';
const LIVE_MARKER_DIR = 'live';

// A fresh, unique-per-process incarnation id. NOT the reusable configured worker
// name: two processes running the same profile must land in distinct namespaces.
function newIncarnationId() {
  return `${process.pid}-${Date.now().toString(36)}-${randomBytes(6).toString('hex')}`;
}

// Sanitise an incarnation id for safe use as a single path segment.
function workerNamespaceDir(incarnation, root = agentRunsRoot()) {
  return join(root, `${WORKER_NS_PREFIX}${String(incarnation).replace(/[^\w.#-]/g, '_')}`);
}

function readOwnerRecord(nsDir) {
  try {
    const rec = JSON.parse(readFileSync(join(nsDir, OWNER_RECORD), 'utf-8'));
    if (!rec || typeof rec !== 'object' || typeof rec.incarnation !== 'string') return null;
    return rec;
  } catch { return null; }
}

// Allocate (idempotently) this incarnation's namespace and publish its immutable
// ownership record ATOMICALLY *before* any reapable child dir can exist inside
// it. A concurrent reclaimer that catches the dir mid-creation sees no owner
// record and RETAINS it (never reclaims an incompletely-registered namespace).
function allocateWorkerNamespace({ incarnation, worker = null, pid = process.pid, pidStart = null, version = null, root = agentRunsRoot() } = {}) {
  const nsDir = workerNamespaceDir(incarnation, root);
  mkdirSync(nsDir, { recursive: true });
  const ownerFile = join(nsDir, OWNER_RECORD);
  if (!existsSync(ownerFile)) {
    const owner = { schema: 1, incarnation, worker, pid, pidStart, host: hostname(), createdAt: new Date().toISOString(), version };
    const tmp = `${ownerFile}.${process.pid}.${Date.now()}.tmp`;
    writeFileSync(tmp, JSON.stringify(owner, null, 2));
    // Publish EXCLUSIVELY: linkSync is an atomic create-if-absent on POSIX and
    // Windows, so a racing allocator can never overwrite an already-published
    // owner record (the immutability guarantee). EEXIST ⇒ a peer won the race,
    // which is success — the record is immutable, so whoever wrote it is fine.
    try {
      linkSync(tmp, ownerFile);
    } catch (err) {
      if (err?.code !== 'EEXIST') { try { rmSync(tmp, { force: true }); } catch { /* */ } throw err; }
    } finally {
      try { rmSync(tmp, { force: true }); } catch { /* */ }
    }
  }
  mkdirSync(join(nsDir, LIVE_MARKER_DIR), { recursive: true });
  return { nsDir, owner: readOwnerRecord(nsDir) };
}

// Classify a recorded owner's incarnation as 'alive' | 'dead' | 'unknown'.
// PID-reuse-safe: a live PID whose start token no longer matches the record is a
// DIFFERENT process ⇒ the recorded incarnation is 'dead'. A missing pid, or a
// live pid we cannot re-fingerprint (null token on either side), is 'unknown' —
// never 'dead' — so reclamation errs toward preservation.
function incarnationLiveness(owner, { isAlive = isPidAlive, startToken = pidStartToken } = {}) {
  if (!owner || !Number.isInteger(owner.pid) || owner.pid <= 0) return 'unknown';
  let alive;
  try { alive = isAlive(owner.pid); } catch { return 'unknown'; }
  if (!alive) return 'dead';
  if (owner.pidStart == null) return 'unknown'; // never recorded ⇒ can't disprove reuse
  let current;
  try { current = startToken(owner.pid); } catch { current = null; }
  if (current == null) return 'unknown'; // can't re-fingerprint ⇒ conservative
  const cmp = compareStartTokens(owner.pidStart, current);
  return cmp === 'same' ? 'alive' : cmp === 'different' ? 'dead' : 'unknown';
}

function jobMarkerPath(nsDir, jobKey) {
  return join(nsDir, LIVE_MARKER_DIR, `${String(jobKey).replace(/[^\w.#-]/g, '_')}.json`);
}

// Record that a job is in-flight in this namespace (a harness may be spawned).
// Written BEFORE the harness starts so a crash mid-spawn still leaves evidence
// that a harness could be orphaned (an empty `harnessPids` ⇒ retain conservatively).
function writeJobMarker(nsDir, { jobKey, workerPid = process.pid, incarnation = null }) {
  try {
    mkdirSync(join(nsDir, LIVE_MARKER_DIR), { recursive: true });
    const p = jobMarkerPath(nsDir, jobKey);
    writeFileSync(p, JSON.stringify({ jobKey: String(jobKey), workerPid, incarnation, harnessPids: [], startedAt: new Date().toISOString() }));
    return p;
  } catch { return null; }
}

// Append the spawned harness's PID (its process-group leader) to the in-flight
// job marker, so orphan reclamation can probe whether it survived the worker.
function recordHarnessPid(nsDir, jobKey, pid) {
  if (!nsDir || !Number.isInteger(pid) || pid <= 0) return;
  try {
    const p = jobMarkerPath(nsDir, jobKey);
    const rec = JSON.parse(readFileSync(p, 'utf-8'));
    if (!Array.isArray(rec.harnessPids)) rec.harnessPids = [];
    if (!rec.harnessPids.includes(pid)) {
      rec.harnessPids.push(pid);
      const tmp = `${p}.${process.pid}.tmp`;
      writeFileSync(tmp, JSON.stringify(rec));
      renameSync(tmp, p);
    }
  } catch { /* best effort */ }
}

function removeJobMarker(nsDir, jobKey) {
  try { rmSync(jobMarkerPath(nsDir, jobKey), { force: true }); } catch { /* best effort */ }
}

function readJobMarkers(nsDir) {
  let names;
  try { names = readdirSync(join(nsDir, LIVE_MARKER_DIR)); }
  catch (err) {
    // ENOENT ⇒ the live/ dir never existed: genuinely no in-flight markers.
    // Any other error (EACCES, transient FS) means marker liveness is UNKNOWN,
    // so return a synthetic malformed marker to force a conservative retain
    // (never reclaim a namespace whose harness state we couldn't determine).
    if (err && err.code === 'ENOENT') return [];
    return [{ jobKey: '(unreadable)', harnessPids: [], malformed: true }];
  }
  const out = [];
  for (const n of names) {
    if (!n.endsWith('.json')) continue;
    try { out.push(JSON.parse(readFileSync(join(nsDir, LIVE_MARKER_DIR, n), 'utf-8'))); }
    catch { out.push({ jobKey: n, harnessPids: [], malformed: true }); }
  }
  return out;
}

// Does a (presumed-dead-owner) namespace still have a possibly-live harness? An
// in-flight marker that is malformed or records no harness pid (a registration
// race — the job started but the harness pid was not yet recorded) is treated as
// possibly-live (conservative). Otherwise probe each recorded pid.
function namespaceHasLiveHarness(nsDir, { isAlive = isPidAlive } = {}) {
  for (const m of readJobMarkers(nsDir)) {
    const pids = Array.isArray(m.harnessPids) ? m.harnessPids : [];
    if (m.malformed || pids.length === 0) return true;
    for (const pid of pids) { try { if (isAlive(pid)) return true; } catch { return true; } }
  }
  return false;
}

// Shared eligibility used by BOTH the startup and periodic owner-scoped sweeps
// (so they can never drift): reap the `run-*`/`res-*` children of `dir` that are
// (a) not in `liveRunDirs`, (b) older than `maxAgeMs`, (c) a real directory (an
// lstat rejects a symlink — never followed). `onReap(path)` fires per removal for
// evidence logging. Confined to `dir`; unrelated entries (owner.json, live/,
// .reclaiming, operator files) are ignored.
function reapChildRunDirs(dir, { maxAgeMs = 0, liveRunDirs = new Set(), now = Date.now(), onReap } = {}) {
  let reaped = 0;
  try {
    if (!existsSync(dir)) return { reaped };
    for (const name of readdirSync(dir)) {
      if (!name.startsWith('run-') && !name.startsWith('res-')) continue;
      const p = join(dir, name);
      if (liveRunDirs.has(p)) continue;
      try {
        const st = lstatSync(p);
        if (!st.isDirectory()) continue;
        if (maxAgeMs > 0 && now - st.mtimeMs < maxAgeMs) continue;
        rmSync(p, { recursive: true, force: true });
        reaped++;
        if (onReap) { try { onReap(p); } catch { /* */ } }
      } catch { /* skip */ }
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}

// OWNER-SCOPED ordinary cleanup: reap aged, not-in-flight job/result dirs inside THIS
// worker's own namespace only. Safe by construction — no sibling shares this
// namespace, and `liveRunDirs` authoritatively excludes in-flight dirs.
function reapOwnedNamespace(nsDir, { maxAgeMs = 0, liveRunDirs = new Set(), now = Date.now(), logger, incarnation } = {}) {
  return reapChildRunDirs(nsDir, {
    maxAgeMs,
    liveRunDirs,
    now,
    onReap: (p) => { if (logger) logger.info(`[reaper] ${new Date(now).toISOString()} incarnation=${incarnation ?? '?'} removed own aged, not-in-flight ${basename(p)} (owner-scoped)`); },
  });
}

// ORPHAN RECLAMATION (cross-process-safe). Sweep sibling `worker-*` namespaces
// and reclaim ONLY those whose owner incarnation is provably dead and which have
// no surviving harness, under an exclusive per-namespace lock with a final
// recheck. Everything uncertain — a missing/malformed owner record, a live or
// unknown owner, a possibly-live harness, a lock held by another reclaimer, a
// namespace younger than `minAgeMs`, a symlink, or a path escaping `root` — is
// RETAINED with a diagnostic. Legacy flat `run-*`/`res-*` (no `worker-` prefix)
// are never considered. Injectable probes (`liveness`, `harnessAlive`, `now`)
// make every branch deterministically testable.
function reclaimOrphanNamespaces({
  root = agentRunsRoot(),
  selfIncarnation = null,
  now = Date.now(),
  minAgeMs = 0,
  liveness = incarnationLiveness,
  harnessAlive = isPidAlive,
  logger,
} = {}) {
  const reclaimed = [];
  const retained = [];
  const stamp = () => new Date(now).toISOString();
  const note = (name, reason, owner) => {
    retained.push({ name, reason });
    if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} target=${name} owner=${owner?.incarnation ?? 'unknown'}(pid ${owner?.pid ?? '?'}) RETAINED — ${reason}`);
  };
  let rootReal;
  try { rootReal = realpathSync(root); } catch (err) {
    if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} RETAINED all — could not resolve runs root ${root} (${err.code || err.message})`);
    return { reclaimed, retained };
  }
  let names;
  try { names = readdirSync(root); } catch (err) {
    if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} RETAINED all — could not scan runs root ${root} (${err.code || err.message})`);
    return { reclaimed, retained };
  }
  for (const name of names) {
    if (!name.startsWith(WORKER_NS_PREFIX)) continue;
    const nsDir = join(root, name);
    let st;
    try { st = lstatSync(nsDir); } catch (err) { note(name, `could not lstat (${err.code || err.message}) — retained`, null); continue; }
    if (!st.isDirectory()) { note(name, 'not a directory (symlink?) — skipped', null); continue; }
    if (minAgeMs > 0 && now - st.mtimeMs < minAgeMs) { note(name, 'younger than min reclaim age', null); continue; }
    // Containment: the resolved namespace must sit directly under the resolved root.
    let nsReal;
    try { nsReal = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path (${err.code || err.message}) — retained`, null); continue; }
    if (dirname(nsReal) !== rootReal) { note(name, 'path escapes runs root — skipped', null); continue; }
    const owner = readOwnerRecord(nsDir);
    if (!owner) { note(name, 'missing/malformed owner record — not garbage', null); continue; }
    if (selfIncarnation && owner.incarnation === selfIncarnation) continue; // never our own
    const state = liveness(owner);
    if (state !== 'dead') { note(name, `owner ${state}`, owner); continue; }
    if (namespaceHasLiveHarness(nsDir, { isAlive: harnessAlive })) { note(name, 'a spawned harness may still be alive', owner); continue; }
    // Exclusive reclamation ownership: an atomic mkdir lock. A loser retains.
    const lock = join(nsDir, RECLAIM_LOCK);
    try { mkdirSync(lock); } catch { note(name, 'another reclaimer holds the lock', owner); continue; }
    try {
      // FINAL recheck under the lock: identity + liveness + harness must all hold.
      const owner2 = readOwnerRecord(nsDir);
      if (!owner2 || owner2.incarnation !== owner.incarnation) { note(name, 'ownership changed under lock', owner2 || owner); continue; }
      if (liveness(owner2) !== 'dead') { note(name, 'owner became alive under lock', owner2); continue; }
      if (namespaceHasLiveHarness(nsDir, { isAlive: harnessAlive })) { note(name, 'harness became live under lock', owner2); continue; }
      let real2;
      try { real2 = realpathSync(nsDir); } catch (err) { note(name, `could not resolve real path under lock (${err.code || err.message}) — retained`, owner2); continue; }
      if (dirname(real2) !== rootReal) { note(name, 'path escaped runs root under lock', owner2); continue; }
      rmSync(nsDir, { recursive: true, force: true });
      reclaimed.push({ name, owner: owner2 });
      if (logger) logger.info(`[reclaim] ${stamp()} actor=${selfIncarnation ?? '?'} target=${name} owner=${owner2.incarnation}(pid ${owner2.pid}) RECLAIMED — owner proven dead, no surviving harness`);
    } finally {
      // Drop the lock unless the whole namespace was reclaimed (lock gone with it).
      try { if (existsSync(nsDir)) rmSync(lock, { recursive: true, force: true }); } catch { /* best effort */ }
    }
  }
  return { reclaimed, retained };
}

// ---- One-shot capture (shared by host + container executors) ---------------
const MAX_CAPTURE_BYTES = 1_048_576; // 1 MiB per stream

// Spawn a child, pipe `stdinData`, capture byte-capped stdout/stderr, enforce a
// timeout (invoking `onTimeout(child)` to tear the child down), and resolve to a
// uniform result. Used by both the host and container executors.
function spawnCaptureOneShot({ command, args = [], shell = false, detached = false, cwd, env, stdinData, timeoutMs, idleTimeoutMs, recoveryWindowMs, onTimeout, stream = false, streamPrefix = '', onStreamOut, onStreamErr, relayTap = null, abortSignal = null, onSpawn = null }) {
  return new Promise((resolve) => {
    let child;
    const stdoutChunks = [];
    const stderrChunks = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let stdoutTruncated = false;
    let stderrTruncated = false;
    let settled = false;
    let timer = null;
    let idleMon = null;
    let onAbort = null;

    // Live "spy" tee (--stream): mirror the child's output line-by-line to a
    // caller-supplied emitter (the worker routes these through c8ctl's
    // output-mode-aware logger so streaming never corrupts a structured/JSON
    // output mode; falling back to a raw console write only when none is given).
    // Each complete line is tagged with the job prefix so interleaved jobs stay
    // legible. A per-stream buffer holds partial lines across chunk boundaries;
    // it is force-flushed once it exceeds STREAM_TEE_LINE_CAP so a newline-less
    // torrent (progress bars, binary output) can't grow it without bound.
    const STREAM_TEE_LINE_CAP = 64 * 1024;
    const makeTee = (emit) => {
      if (!stream) return null;
      const sink = emit || ((line) => process.stdout.write(`${line}\n`));
      let partial = '';
      const flush = (text, final) => {
        partial += text;
        let nl;
        while ((nl = partial.indexOf('\n')) !== -1) {
          sink(`${streamPrefix}${partial.slice(0, nl)}`);
          partial = partial.slice(nl + 1);
        }
        while (partial.length >= STREAM_TEE_LINE_CAP) {
          sink(`${streamPrefix}${partial.slice(0, STREAM_TEE_LINE_CAP)}`);
          partial = partial.slice(STREAM_TEE_LINE_CAP);
        }
        if (final && partial) { sink(`${streamPrefix}${partial}`); partial = ''; }
      };
      return flush;
    };
    const teeOut = makeTee(onStreamOut);
    const teeErr = makeTee(onStreamErr || onStreamOut);

    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (idleMon) idleMon.stop();
      if (onAbort && abortSignal) { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } onAbort = null; }
      if (teeOut) teeOut('', true);
      if (teeErr) teeErr('', true);
      resolve(result);
    };

    try {
      child = spawn(command, args, { shell, detached, cwd, stdio: ['pipe', 'pipe', 'pipe'], env });
    } catch (err) {
      finish({ ok: false, exitCode: null, stdout: '', stderr: '', error: err.message, truncated: false, stderrTruncated: false });
      return;
    }
    if (onSpawn) { try { onSpawn(child.pid); } catch { /* best effort */ } }

    // #202: a `stop --force`/abort aborts this signal — kill the harness process
    // group (via the same onTimeout kill that the hard-cap/idle paths use) and
    // settle as aborted so the worker fails/yields the job for immediate retry
    // instead of letting the detached child outlive the interrupt (orphaned to
    // init) and the lock lapse.
    if (abortSignal) {
      if (abortSignal.aborted) {
        try { if (onTimeout) onTimeout(child); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: 'aborted', aborted: true, truncated: stdoutTruncated, stderrTruncated });
        return;
      }
      onAbort = () => {
        try { if (onTimeout) onTimeout(child); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: 'aborted', aborted: true, truncated: stdoutTruncated, stderrTruncated });
      };
      abortSignal.addEventListener('abort', onAbort);
    }

    timer = timeoutMs && timeoutMs > 0
      ? setTimeout(() => {
          try { if (onTimeout) onTimeout(child); } catch { /* best effort */ }
          finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: `timed out after ${timeoutMs}ms`, timedOut: true, truncated: stdoutTruncated, stderrTruncated });
        }, timeoutMs)
      : null;

    // Idle-liveness kill: if the child emits no stdout/stderr for `idleTimeoutMs`
    // AND its process subtree is quiescent (no live descendant, or descendants
    // burning no CPU across the window), treat it as wedged and kill the tree.
    // This is the liveness signal the worker's lock-extender relies on — a silent
    // hang stops producing output, we kill it here, `runAgentJob` resolves, and
    // the worker fails the job (retryable) so the broker reclaims it. Distinct
    // from the absolute `timeoutMs` hard cap: this fires on *silence without
    // progress*, not total runtime. A long, QUIET subprocess that keeps a
    // descendant doing work (advancing subtree CPU) is deferred, not killed
    // (#130). Re-armed on every chunk.
    idleMon = createIdleLivenessMonitor({
      getPid: () => child?.pid,
      idleTimeoutMs,
      recoveryWindowMs,
      isSettled: () => settled,
      logger: getLogger(),
      // #313: count CPU burned by any process whose cwd is inside the agent's
      // workspace (a shared sccache daemon lives outside the agent's tree), so
      // a silent compile holds off the idle-kill.
      extraSamplers: cwd ? [() => sampleWorkspaceCpu(cwd, { excludePids: [child?.pid] })] : null,
      onIdleKill: () => {
        try { if (onTimeout) onTimeout(child); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: `no output and no subtree progress for >= ${idleTimeoutMs}ms (idle)`, timedOut: true, idle: true, truncated: stdoutTruncated, stderrTruncated });
      },
    });
    const armIdle = () => idleMon.arm();
    armIdle();

    child.stdout.on('data', (d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(d);
      if (teeOut) teeOut(buf.toString('utf8'), false);
      if (relayTap && typeof relayTap.onData === 'function') relayTap.onData(buf);
      const remaining = MAX_CAPTURE_BYTES - stdoutBytes;
      if (remaining <= 0) { stdoutTruncated = true; return; }
      if (buf.length > remaining) { stdoutChunks.push(buf.subarray(0, remaining)); stdoutBytes = MAX_CAPTURE_BYTES; stdoutTruncated = true; }
      else { stdoutChunks.push(buf); stdoutBytes += buf.length; }
    });
    child.stderr.on('data', (d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(d);
      if (teeErr) teeErr(buf.toString('utf8'), false);
      if (relayTap && typeof relayTap.onData === 'function') relayTap.onData(buf);
      const remaining = MAX_CAPTURE_BYTES - stderrBytes;
      if (remaining <= 0) { stderrTruncated = true; return; }
      if (buf.length > remaining) { stderrChunks.push(buf.subarray(0, remaining)); stderrBytes = MAX_CAPTURE_BYTES; stderrTruncated = true; }
      else { stderrChunks.push(buf); stderrBytes += buf.length; }
    });

    child.on('error', (err) => {
      finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: err.message, truncated: stdoutTruncated, stderrTruncated });
    });
    child.on('close', (code, signal) => {
      finish({ ok: code === 0, exitCode: code, signal: signal ?? null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), truncated: stdoutTruncated, stderrTruncated });
    });

    child.stdin.on('error', () => {});
    // C3 (#42): pipe mode is one-shot — the job is written to stdin which is then
    // closed (below), so there is no open channel to feed later steer-in frames
    // into. We therefore do NOT attach steer-in here: steer-in requires a PTY
    // (see spawnCapturePty), where stdin stays open for the life of the child.
    // Pipe-mode roles still stream their output on the relay lane via the tee.
    try {
      if (stdinData != null) child.stdin.write(stdinData);
      child.stdin.end();
    } catch { /* 'error' handler resolves on failure */ }
  });
}

// ---- PTY capture (C3 #42 — full terminal for roles opted into `terminal: pty`)
// node-pty is a NATIVE, OPTIONAL dependency: a role that runs its harness on a
// real PTY needs it, but the vast majority of workers run on plain pipes, and we
// must never let a missing/failed native build break `npm install` or the test
// suite on stock Node. It is therefore an optionalDependency, lazily required
// only when a PTY role actually runs, and memoized. Returns null when it is not
// installed so the caller can fall back to a pipe.
let ptyModuleCache; // undefined = not tried; null = unavailable; object = loaded
function loadPtyModule() {
  if (ptyModuleCache !== undefined) return ptyModuleCache;
  try {
    ptyModuleCache = requireFromHere('node-pty');
  } catch {
    ptyModuleCache = null;
  }
  return ptyModuleCache;
}

/**
 * Whether a real PTY can be allocated on this host: node-pty is installed AND we
 * are on a POSIX platform (the PTY path spawns `sh -c <commandLine>`, mirroring
 * the container executor; Windows conpty is out of scope for this slice).
 */
function ptyAvailable(ptyFactory) {
  if (process.platform === 'win32') return false;
  // An injected factory only counts if it actually looks like a node-pty
  // factory (has a spawn()); a bad injection degrades to the pipe fallback
  // rather than routing to the PTY path and failing the job.
  if (ptyFactory) return typeof ptyFactory.spawn === 'function';
  return loadPtyModule() != null;
}

// Spawn the harness on a PTY, capture byte-capped output for the job result,
// tee every chunk to the relay tap (framed + jobKey-tagged by the caller), and
// feed steer-in bytes back into the PTY. Same result contract as
// spawnCaptureOneShot. A PTY merges stdout+stderr into one stream, so stderr is
// always '' here; that is expected for a live terminal. `ptyFactory` is
// injectable for tests (defaults to node-pty).
function spawnCapturePty({ command, args = [], cwd, env, stdinData, timeoutMs, idleTimeoutMs, recoveryWindowMs, cols = 120, rows = 30, ptyFactory, relayTap = null, stream = false, streamPrefix = '', onStreamOut, abortSignal = null, onSpawn = null }) {
  return new Promise((resolve) => {
    const factory = ptyFactory || loadPtyModule();
    if (!factory || typeof factory.spawn !== 'function') {
      resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: 'node-pty is not available; cannot allocate a PTY (install node-pty or use terminal: pipe)', truncated: false, stderrTruncated: false });
      return;
    }

    const chunks = [];
    let bytes = 0;
    let truncated = false;
    let settled = false;
    let timer = null;
    let idleMon = null;
    let detachSteer = null;
    let term;
    let onAbort = null;

    // Live "spy" tee (--stream), line-buffered, mirroring spawnCaptureOneShot.
    const STREAM_TEE_LINE_CAP = 64 * 1024;
    let teePartial = '';
    const teeSink = stream ? (onStreamOut || ((line) => process.stdout.write(`${line}\n`))) : null;
    const tee = (text, final) => {
      if (!teeSink) return;
      teePartial += text;
      let nl;
      while ((nl = teePartial.indexOf('\n')) !== -1) {
        teeSink(`${streamPrefix}${teePartial.slice(0, nl)}`);
        teePartial = teePartial.slice(nl + 1);
      }
      while (teePartial.length >= STREAM_TEE_LINE_CAP) {
        teeSink(`${streamPrefix}${teePartial.slice(0, STREAM_TEE_LINE_CAP)}`);
        teePartial = teePartial.slice(STREAM_TEE_LINE_CAP);
      }
      if (final && teePartial) { teeSink(`${streamPrefix}${teePartial}`); teePartial = ''; }
    };

    const killTerm = () => {
      try { term?.kill(); } catch { /* already gone */ }
    };

    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (idleMon) idleMon.stop();
      if (detachSteer) { try { detachSteer(); } catch { /* best effort */ } detachSteer = null; }
      if (onAbort && abortSignal) { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } onAbort = null; }
      if (teeSink) tee('', true);
      resolve(result);
    };

    try {
      term = factory.spawn(command, args, { name: 'xterm-256color', cols, rows, cwd, env });
    } catch (err) {
      finish({ ok: false, exitCode: null, stdout: '', stderr: '', error: `pty spawn failed: ${err?.message || err}`, truncated: false, stderrTruncated: false });
      return;
    }
    if (onSpawn) { try { onSpawn(term?.pid); } catch { /* best effort */ } }

    // #202: abort (stop --force) kills the PTY and settles as aborted so the job
    // is failed/yielded for immediate retry rather than left to lock-lapse.
    if (abortSignal) {
      const abortNow = () => {
        killTerm();
        finish({ ok: false, exitCode: null, stdout: joinCapped(chunks), stderr: '', error: 'aborted', aborted: true, truncated, stderrTruncated: false });
      };
      if (abortSignal.aborted) { abortNow(); return; }
      onAbort = abortNow;
      abortSignal.addEventListener('abort', onAbort);
    }

    timer = timeoutMs && timeoutMs > 0
      ? setTimeout(() => {
          killTerm();
          finish({ ok: false, exitCode: null, stdout: joinCapped(chunks), stderr: '', error: `timed out after ${timeoutMs}ms`, timedOut: true, truncated, stderrTruncated: false });
        }, timeoutMs)
      : null;

    const armIdle = () => idleMon.arm();
    idleMon = createIdleLivenessMonitor({
      getPid: () => term?.pid,
      idleTimeoutMs,
      recoveryWindowMs,
      isSettled: () => settled,
      logger: getLogger(),
      // #313: count CPU burned by any process whose cwd is inside the agent's
      // workspace (a shared sccache daemon lives outside the agent's tree), so
      // a silent compile holds off the idle-kill.
      extraSamplers: cwd ? [() => sampleWorkspaceCpu(cwd, { excludePids: [term?.pid] })] : null,
      onIdleKill: () => {
        killTerm();
        finish({ ok: false, exitCode: null, stdout: joinCapped(chunks), stderr: '', error: `no output and no subtree progress for >= ${idleTimeoutMs}ms (idle)`, timedOut: true, idle: true, truncated, stderrTruncated: false });
      },
    });
    armIdle();

    term.onData((d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(String(d), 'utf8');
      if (teeSink) tee(buf.toString('utf8'), false);
      if (relayTap && typeof relayTap.onData === 'function') relayTap.onData(buf);
      const remaining = MAX_CAPTURE_BYTES - bytes;
      if (remaining <= 0) { truncated = true; return; }
      if (buf.length > remaining) { chunks.push(buf.subarray(0, remaining)); bytes = MAX_CAPTURE_BYTES; truncated = true; }
      else { chunks.push(buf); bytes += buf.length; }
    });

    term.onExit(({ exitCode, signal }) => {
      finish({ ok: exitCode === 0, exitCode: typeof exitCode === 'number' ? exitCode : null, signal: signal || null, stdout: joinCapped(chunks), stderr: '', truncated, stderrTruncated: false });
    });

    // Steer-in: write cockpit bytes straight into the PTY so an operator can
    // drive the running agent.
    if (relayTap && typeof relayTap.attachSteer === 'function') {
      detachSteer = relayTap.attachSteer((data) => {
        try { term.write(typeof data === 'string' ? data : Buffer.from(data).toString('utf8')); } catch { /* term gone */ }
      });
    }

    // Deliver the task envelope on the PTY, then an EOT (Ctrl-D) so a harness
    // that reads its payload from stdin sees an end-of-input, while the PTY
    // itself stays open for interactive steer-in.
    try {
      if (stdinData != null) term.write(String(stdinData));
      term.write('\x04');
    } catch { /* onExit resolves on failure */ }
  });
}

// Split a shell command line into WORDS. A shell WORD is a contiguous run of
// quoted and/or unquoted segments with no whitespace between them (so `FOO='a b'`
// is ONE word), which is why a naive `\S+` split is wrong. Returns each word with
// its shell quoting stripped (POSIX single-quotes AND double-quotes). Shared by
// ensureAcpFlag (via unquoteShellWord) and the shell-wrapper descent below.
function unquoteShellWord(tok) {
  let out = '';
  const seg = /'((?:[^']|'\\'')*)'|"((?:[^"\\]|\\.)*)"|([^\s'"]+)/g;
  let m;
  while ((m = seg.exec(tok)) !== null) {
    if (m[1] !== undefined) out += m[1].replace(/'\\''/g, "'");
    else if (m[2] !== undefined) out += m[2].replace(/\\(["\\$`])/g, '$1');
    else out += m[3];
  }
  return out;
}
function tokenizeShellWords(commandLine) {
  const words = commandLine.match(/(?:'(?:[^']|'\\'')*'|"(?:[^"\\]|\\.)*"|[^\s'"]+)+/g) || [];
  return words.map(unquoteShellWord);
}

// A shell wrapper runs its `-c <script>` argument through a shell, so an ACP
// selector INSIDE that script is live even though the top-level tokenizer sees
// only the wrapper (`sh -c 'nano-coder --acp'`). Return the inner <script> so the
// selector scan can descend into what the wrapper actually launches; null when the
// line is not a recognised `<shell> [-opts] -c <script>` wrapper (thread 4118471822).
//
// The shell need not be word 0: a profile may prefix it with a run of environment
// assignments (`FOO=1 sh -c …`) or an `env` wrapper (`env FOO=1 sh -c …`,
// `env -i sh -c …`). Skip that leading prefix — assignments, the `env` command and
// its options/assignments — so the shell lookup lands on the real shell token
// (thread 4118560608). Mirrors the leading-assignment skip in ensureAcpFlag.
const WRAPPER_SHELL_BASENAMES = new Set(['sh', 'bash', 'dash', 'zsh', 'ash', 'ksh']);
// A leading `NAME=value` environment assignment (POSIX name, `=` present).
const ENV_ASSIGNMENT_RE = /^[A-Za-z_][A-Za-z0-9_]*=/;
// The shell-word tokenizer regex (a run of quoted/unquoted segments with no
// whitespace between them). Shared so both the read (`shellWrappedScript`) and
// the rewrite (`ensureAcpFlag`'s wrapper injection) tokenize identically.
const SHELL_WORD_RE = /(?:'(?:[^']|'\\'')*'|"(?:[^"\\]|\\.)*"|[^\s'"]+)+/g;
// Locate the `-c <script>` payload of a shell wrapper. Returns the RAW tokens
// (quoting preserved) and the index of the `<script>` token — or null when the
// line is not a recognised `<prefix> <shell> [-opts] -c <script>` wrapper. The
// prefix-skip (leading `NAME=value` assignments / an `env` wrapper) and the
// shell/`-c` detection live here ONCE, shared by `shellWrappedScript` (which
// just reads the inner script) and `ensureAcpFlag` (which rewrites it to inject
// the ACP flag INSIDE the script) so the two can never drift.
// Skip a leading `NAME=value` env-assignment run and an optional `env` wrapper
// (`env` itself, its options `-i`/`--null`/`-u NAME`/bare `-`, and any
// assignments it carries) to reach the index of the REAL command token. Shared
// by `locateShellWrapperScript` (to find the wrapping shell past the prefix) and
// `ensureAcpFlag` (to find the command token for the `*-acp` adapter check) so an
// `env`-wrapped adapter (`env claude-agent-acp`, `env FOO=1 claude-agent-acp`) is
// unwrapped identically on both paths — otherwise the adapter check treats `env`
// as the executable and misses the selector (thread 4118839851).
function commandStartIndex(tokens) {
  let i = 0;
  // Skip a leading run of `NAME=value` assignments (`FOO=1 sh -c …`).
  while (i < tokens.length && ENV_ASSIGNMENT_RE.test(unquoteShellWord(tokens[i]))) i++;
  // Skip an `env` wrapper: `env` itself, its options (`-i`, `-u NAME`, `--null`),
  // and any `NAME=value` assignments it carries, up to the command it runs.
  if (i < tokens.length && unquoteShellWord(tokens[i]).replace(/^.*[\\/]/, '') === 'env') {
    i++;
    while (i < tokens.length) {
      const w = unquoteShellWord(tokens[i]);
      if (ENV_ASSIGNMENT_RE.test(w)) { i++; continue; }
      // `env` options: a switch that is not yet the command. `-u`/`--unset` take a
      // NAME argument — skip it too. A bare `-` (env's "ignore rest") ends options.
      if (w === '-') { i++; break; }
      if (w.startsWith('-')) {
        if (w === '-u' || w === '--unset') { i += 2; continue; }
        i++;
        continue;
      }
      break; // first non-option, non-assignment word is the command env runs
    }
  }
  return i;
}
function locateShellWrapperScript(commandLine) {
  const tokens = String(commandLine).match(SHELL_WORD_RE) || [];
  if (tokens.length < 3) return null;
  const i = commandStartIndex(tokens);
  if (tokens.length - i < 3) return null;
  const base = unquoteShellWord(tokens[i]).replace(/^.*[\\/]/, '');
  if (!WRAPPER_SHELL_BASENAMES.has(base)) return null;
  for (let j = i + 1; j < tokens.length; j++) {
    const w = unquoteShellWord(tokens[j]);
    if (!w.startsWith('-')) return null; // reached the command/script without a -c
    // `-c` (possibly combined with other short opts, e.g. `-lc`, `-euxc`) takes
    // the NEXT word as the script to run.
    if (/^-[a-z]*c$/i.test(w)) return j + 1 < tokens.length ? { tokens, scriptIndex: j + 1 } : null;
  }
  return null;
}
function shellWrappedScript(commandLine) {
  const loc = locateShellWrapperScript(commandLine);
  return loc ? unquoteShellWord(loc.tokens[loc.scriptIndex]) : null;
}

// ---- ACP capture (C3 #110 — the third harness path, "minimal mode") ---------
// Some ACP agents are native (`copilot --acp`, `qwen --experimental-acp`,
// `opencode acp`), some ride an adapter (`claude-code-acp`, `pi-acp`). In every
// case the profile's command + `--arg`s already assemble the ACP invocation; we
// only append a default `--acp` switch when the assembled line doesn't already
// select ACP, so a native/adapter invocation is never doubled. This mirrors how
// the pipe path spawns the line under a shell.
function ensureAcpFlag(commandLine) {
  // A shell wrapper runs the harness INSIDE its `-c <script>`. Tokens AFTER the
  // script are the shell's positional params ($0, $1, …), NOT arguments to the
  // wrapped command, and the shell's own options come BEFORE the script — so an
  // ACP selector is only meaningful INSIDE the script. Handle the wrapper FIRST,
  // before the outer-token scan, so a trailing `--acp` that is really the `-c`
  // script's `$0` (`sh -c 'copilot' --acp`) is NOT mistaken for a live selector
  // (which would leave the harness in pipe mode while an ACP worker sends it ACP
  // frames, and falsely pass `protocol: pipe` validation — thread 4118839872).
  // Recurse into the script: a selector already present leaves it unchanged;
  // otherwise inject `--acp` INTO the script (so it reaches the harness, not the
  // outer `$0`), rebuilding the `-c` argument. The inner script shrinks each
  // level, so the mutual recursion with `locateShellWrapperScript` terminates.
  const wrapperLoc = locateShellWrapperScript(commandLine);
  if (wrapperLoc) {
    const inner = unquoteShellWord(wrapperLoc.tokens[wrapperLoc.scriptIndex]);
    const ensuredInner = ensureAcpFlag(inner);
    if (ensuredInner === inner) return commandLine; // ACP already selected inside
    const rebuilt = wrapperLoc.tokens.slice();
    // Re-quote the rewritten script as one POSIX literal so it survives the
    // shell as a single `-c` argument; other tokens keep their original quoting.
    rebuilt[wrapperLoc.scriptIndex] = shQuote(ensuredInner);
    return rebuilt.join(' ');
  }
  // Not a shell wrapper. Detection must survive buildAgentCommandLine()'s POSIX
  // single-quoting: a structured `--arg acp` (or `--arg --acp`) lands here as the
  // quoted token 'acp' / '--acp', so a naive `\bacp\b` on the raw line would miss
  // it and wrongly append a second --acp. Tokenise the line, strip the shell
  // quoting (both POSIX single-quotes from buildAgentCommandLine() AND
  // double-quotes a legacy `profile.command` may bake in, e.g. `copilot "--acp"`),
  // and match:
  //   - a native ACP selector `acp`/`-acp`/`--acp` (subcommand or switch) as a
  //     WHOLE token, in ANY position (it may be the command or an argument), or
  //   - an adapter command whose basename ends in `-acp` (claude-agent-acp,
  //     pi-acp) — but ONLY the command token (the first token past any leading
  //     env-assignment / `env`-wrapper prefix, see commandIndex below), since an
  //     *argument* that merely ends in `-acp` (e.g. `--model foo-acp`) is not an
  //     ACP selector. Matching whole tokens/basenames (not a substring) also
  //     avoids the false positive of a path that merely contains `/acp/`.
  // A shell WORD is a contiguous run of quoted and/or unquoted segments with no
  // whitespace between them, so a `\S+` token boundary is wrong: an env prefix
  // whose value is quoted and contains spaces (e.g. `FOO='a b' claude-code-acp`)
  // is a SINGLE word `FOO=a b`, but `\S+` would split it into `FOO='a` and `b'`,
  // corrupting commandIndex so the real `*-acp` command token is never checked
  // (and `--acp` wrongly appended). Glue adjacent segments into one word.
  const tokens = commandLine.match(/(?:'(?:[^']|'\\'')*'|"(?:[^"\\]|\\.)*"|[^\s'"]+)+/g) || [];
  // Strip shell quoting across ALL of a word's segments (a word may mix quoted
  // and unquoted runs, e.g. `FOO='a b'`), yielding the logical value.
  const unquote = unquoteShellWord;
  // The `*-acp` adapter suffix identifies the COMMAND token, but the command is
  // not always token 0: a shell command line may be prefixed with a contiguous
  // run of env assignments (`NAME=value`, e.g. the `ACP=true` in
  // `ACP=true claude-code-acp`) and/or an `env` wrapper (`env claude-agent-acp`).
  // Skip that leading prefix so the adapter check lands on the real command token
  // (thread 4118839851). Only a *leading* prefix counts — once a real command
  // token appears, later `FOO=bar` tokens are arguments.
  const commandIndex = commandStartIndex(tokens);
  for (let i = 0; i < tokens.length; i++) {
    let tok = unquote(tokens[i]);
    // Normalise a GNU-style `--opt=value` selector to its option-NAME part, so
    // `--acp=true` / `--experimental-acp=true` are detected as ACP selectors and
    // never doubled. Only the option NAME selects ACP — a `--model=foo-acp`
    // VALUE must not trigger (its name `--model` doesn't end in `-acp`).
    // Strip `=value` ONLY for switch tokens (those starting with `-`): a
    // non-switch token that happens to contain `=` — a leading env assignment
    // like `ACP=true copilot` or a bare value `acp=true` — must NOT be truncated
    // to `acp` and mis-detected as an ACP selector (a false positive that would
    // wrongly skip appending `--acp`).
    const name = tok.startsWith('-') ? tok.replace(/=.*$/s, '') : tok;
    const base = name.replace(/^.*[\\/]/, ''); // basename, for path-form commands
    if (/^-{0,2}acp$/i.test(base)) return commandLine;
    // A switch that NAMES acp, e.g. qwen's hidden `--experimental-acp` (present
    // in the shipped cli.js but not in `qwen --help`) — a long/short option
    // whose flag name ends in `-acp`. Matched in ANY position, since it is an
    // argument to the harness command (not the command token). A bare value that
    // merely ends in `-acp` (e.g. `--model foo-acp`) does NOT start with `-`, so
    // it is not a switch and still (correctly) triggers the append below.
    if (/^--?[a-z0-9][a-z0-9-]*-acp$/i.test(name)) return commandLine;
    if (i === commandIndex && /-acp$/i.test(base)) return commandLine;
  }
  // No ACP selector on the line. This is not a shell wrapper (those are handled
  // at the top), so the harness runs directly — append the default `--acp`.
  return `${commandLine} --acp`;
}

// The steer control byte the cockpit sends to interrupt a live ACP turn: ETX
// (Ctrl-C, 0x03), matching terminal semantics. Any other inbound steer text is
// treated as a mid-turn steer prompt (a fresh `session/prompt` on the live
// session). This keeps the ACP steer surface consistent with the PTY path
// (where Ctrl-C already interrupts) without needing a PTY.
const ACP_INTERRUPT_BYTE = '\x03';

// After the main session/prompt turn resolves we wait for the child's `close`
// event (so $AGENT_RESULT_FILE is fully flushed before the caller reads it). A
// well-behaved agent exits promptly once stdin closes; this bounds how long a
// finished-but-lingering agent may hold the turn open before it is force-reaped,
// so a completed turn is never held hostage to the full run timeout. Resolved at
// call time (see acpPostTurnGraceMs) so tests can shrink it and exercise the
// force-reap path without a 10s wait.
const ACP_POST_TURN_GRACE_DEFAULT_MS = 10_000;
function acpPostTurnGraceMs() {
  const v = Number(process.env.NANO_ACP_POST_TURN_GRACE_MS);
  return Number.isFinite(v) && v >= 0 ? v : ACP_POST_TURN_GRACE_DEFAULT_MS;
}

// Hard cap on a single un-terminated JSON-RPC frame. ACP frames are one compact
// JSON object per `\n`-terminated line; a conformant agent never emits a line
// this large. Without a cap a peer that streams bytes without a newline would
// grow `rxBuf` without bound (and keep re-arming the idle timer), risking memory
// exhaustion — so once the pending (newline-free) tail exceeds this we treat it
// as a framing violation and fail the run rather than buffer forever.
const ACP_MAX_LINE_BYTES = 8 * 1024 * 1024; // 8 MiB

// Drive an ACP (Agent Client Protocol) agent over JSON-RPC 2.0 on stdio.
//
// This executor drives ACP end-to-end. Each `session/update` is mapped to the
// CANONICAL transcript-chunk wire form via the shared `@nanobpm/agentic` bridge
// (`acpUpdateToTranscriptChunk` — nanobpm/nano-ide#534) and published on the relay
// session's transcript-chunk seam (`relayTap.relayTranscriptChunk`) — the exact
// `{ nwfTranscriptEvent: 1, kind, … }` bytes the cockpit's `parseTranscriptEvent` +
// `deriveView` decode into messages / tool cards. The raw relay TRANSPORT is
// untouched (still `relaySession.relay(text)`); only the payload shape on the lane
// changes. When an update has no canonical mapping (an `ignored` classification), or
// the relay exposes no transcript seam (minimal mode / a plain tap), it falls back
// to the human-TEXT chunk on the same lane (`relayTap.onData`) so nothing is
// dropped. The raw JSON-RPC is never tee'd either way.
//
// Framing: ACP frames are newline-delimited JSON-RPC 2.0 messages on stdio (one
// compact JSON object per line, `\n`-terminated). We implement a tiny inline
// framer/parser rather than pull a dependency.
//
// Sequence: initialize → session/new { cwd } → session/prompt { prompt } →
// consume session/update notifications until the prompt request resolves
// (end-of-turn) → end stdin for a clean shutdown → wait for the child's `close`
// to settle the promise. Settling on the real exit (rather than the instant the
// turn resolves) avoids racing the caller's result-file read and surfaces a late
// non-zero/early exit as a failure. The result-file merge is unchanged: the
// agent writes `$AGENT_RESULT_FILE` (already set in `env`) and the caller reads
// it exactly as in pipe mode.
//
// Permission: inbound `session/request_permission` requests are answered by the
// `permission` policy switch — see below. `yolo` auto-allow-always is the only
// policy enforced today; `escalate`/`filter` fall back to a warned safe interim
// policy pending nano-workforce#559.
//
// Same result contract as spawnCaptureOneShot/spawnCapturePty so buildResultEnvelope
// and every caller work unchanged. Because the raw stream is JSON-RPC (not human
// output), `stdout` here is the accumulated human-readable transcript text (what
// we relay), and `stderr` is the child's real stderr (agent diagnostics).
// `session/new` params. A resumed job's prior plan rides `_meta.plan` ONLY for an agent
// that advertises `agentCapabilities._meta.planSeed === true` (e.g. rusty-harness), so
// every other agent gets exactly the params it always did. `planInPrompt` tells the
// agent the resume prompt already shows the plan, so it restores it without restating
// it to the model.
export function acpSessionNewParams({ cwd, init, resumePlan }) {
  const params = { cwd, mcpServers: [] };
  if (resumePlan && typeof resumePlan === 'object' && init?.agentCapabilities?._meta?.planSeed === true) {
    params._meta = { plan: resumePlan, planInPrompt: true };
  }
  return params;
}

// The agent's explicit end-of-task report, when its `session/prompt` result carries
// `_meta.outcome` (rusty-harness's `report_outcome` tool): `{ status: 'completed' |
// 'blocked', summary }`. Anything else — no `_meta`, another agent, a malformed
// value — is `null`, so agents that don't send it are handled exactly as before.
const ACP_OUTCOME_STATUSES = new Set(['completed', 'blocked']);
const ACP_OUTCOME_SUMMARY_MAX_CHARS = 8_000;
export function acpOutcomeFrom(promptResult) {
  const o = promptResult?._meta?.outcome;
  if (!isPlainObject(o) || !ACP_OUTCOME_STATUSES.has(o.status)) return null;
  const summary = typeof o.summary === 'string' ? o.summary.trim().slice(0, ACP_OUTCOME_SUMMARY_MAX_CHARS) : '';
  if (!summary) return null;
  return { status: o.status, summary };
}

// Result vars implied by an ACP outcome, used ONLY when the agent wrote no result
// file / sentinel of its own. `blocked` maps to the workforce escalation contract
// (`status: "blocked"` with a non-blank `question`), so the job escalates instead of
// spending a re-emit nudge turn. `completed` implies no vars: job-specific status
// values can't be guessed, so the normal result / nudge path still applies.
export function resultVarsFromAcpOutcome(outcome) {
  if (outcome?.status !== 'blocked') return null;
  return { status: 'blocked', summary: outcome.summary, question: outcome.summary };
}

function spawnCaptureAcp({ command, args = [], cwd, env, stdinData, timeoutMs, idleTimeoutMs, recoveryWindowMs, relayTap = null, stream = false, streamPrefix = '', onStreamOut, onStreamErr, permission = 'yolo', shell = false, onAcpUpdate = null, abortSignal = null, onSpawn = null, resumePlan = null }) {
  return new Promise((resolve) => {
    const logger = getLogger();
    const humanChunks = [];
    let humanBytes = 0;
    let humanTruncated = false;
    const stderrChunks = [];
    const sandboxScan = createSandboxLineScanner();
    let stderrBytes = 0;
    let stderrTruncated = false;
    let settled = false;
    let timer = null;
    let idleMon = null;
    let detachSteer = null;
    let child;
    let onAbort = null;
    let sessionId = null;
    let nextId = 1;
    const pending = new Map();
    let childClosed = null; // { code, signal } once the child exits
    let promptResolved = false; // the main session/prompt turn sent + resolved
    let acpOutcome = null; // the turn's `_meta.outcome`, if the agent reported one
    let acpStopReason = null; // the turn's ACP `stopReason` (#301)
    let settleTimer = null; // post-turn grace before force-reaping a lingering agent
    // One-time warning latch for the reserved escalate/filter policies so the
    // deferral is observable (not silent) but never spams a warning per request.
    let interimWarned = false;
    // #137: count of canonical transcript chunks actually PUBLISHED to the relay's
    // transcript-chunk seam, plus a one-time latch for the fallback floor. Some ACP
    // agents (e.g. copilot 1.0.82 on some hosts) complete a turn without ever
    // emitting a mappable `session/update`, so `emitTranscript` never fires and the
    // cockpit drill-in would show an empty session. When the turn completes having
    // published zero chunks, we synthesise ONE structured floor chunk so the
    // drill-in shows the outcome instead of nothing (see `maybeEmitTranscriptFloor`).
    let transcriptChunksPublished = 0;
    let floorEmitted = false;
    // #275: did the harness ever send a real `session/update`? The synthetic floor
    // is captured into stdout even when it did not, so the empty-job guard needs to
    // tell "stdout carries agent work" from "stdout is ONLY the synthetic floor"
    // (thread 4118913047). Any session/update — mapped chunk OR fallback text —
    // flips this; the floor never does.
    let sawRealTranscript = false;

    // #313: ACP tool calls currently in flight (`toolCallId` → true). A
    // `tool_call` notification with a non-terminal status opens the call; a
    // `tool_call`/`tool_call_update` with a terminal status closes it. While
    // any call is open the idle watchdog treats the agent as ACTIVE (a long
    // silent bash call is work, not a hang) — the call's own timeout and the
    // absolute job hard cap still bound a genuinely hung call.
    const inFlightToolCalls = new Map();
    const ACP_TOOL_TERMINAL_STATUSES = new Set(['completed', 'failed', 'cancelled', 'canceled']);
    const noteToolCallUpdate = (update) => {
      if (!update || typeof update !== 'object') return;
      const kind = update.sessionUpdate || update.type;
      if (kind !== 'tool_call' && kind !== 'tool_call_update') return;
      const id = update.toolCallId;
      if (id == null) return;
      const status = typeof update.status === 'string' ? update.status.toLowerCase() : '';
      if (ACP_TOOL_TERMINAL_STATUSES.has(status)) inFlightToolCalls.delete(id);
      else if (!inFlightToolCalls.has(id)) {
        inFlightToolCalls.set(id, true);
        try { logger.info?.(`[idle-watchdog] tool call in flight (${update.title || id}${status ? `, status ${status}` : ''}) — the idle-kill is held while it runs`); } catch { /* best effort */ }
      }
    };

    // Live "spy" tee (--stream), line-buffered, mirroring the other paths.
    // Separate line buffers per lane (stdout-human vs stderr) so a partial line
    // on one lane never interleaves mid-line with the other — matching pipe/PTY.
    // stderr routes through its own sink (`onStreamErr`) so it keeps its warn/
    // error severity instead of being flattened onto the stdout sink; it falls
    // back to the stdout sink (then process.stdout) when no error sink is wired.
    const STREAM_TEE_LINE_CAP = 64 * 1024;
    const defaultTeeOut = (line) => process.stdout.write(`${line}\n`);
    const outSink = stream ? (onStreamOut || defaultTeeOut) : null;
    const errSink = stream ? (onStreamErr || onStreamOut || defaultTeeOut) : null;
    const teeSink = outSink; // truthy iff --stream is on (shared streaming guard)
    const makeTee = (sink) => {
      let partial = '';
      return (text, final) => {
        if (!sink) return;
        partial += text;
        let nl;
        while ((nl = partial.indexOf('\n')) !== -1) {
          sink(`${streamPrefix}${partial.slice(0, nl)}`);
          partial = partial.slice(nl + 1);
        }
        while (partial.length >= STREAM_TEE_LINE_CAP) {
          sink(`${streamPrefix}${partial.slice(0, STREAM_TEE_LINE_CAP)}`);
          partial = partial.slice(STREAM_TEE_LINE_CAP);
        }
        if (final && partial) { sink(`${streamPrefix}${partial}`); partial = ''; }
      };
    };
    const tee = makeTee(outSink);
    const teeErr = makeTee(errSink);

    const humanStdout = () => joinCapped(humanChunks);

    // Local mirrors of a human text chunk: the --stream spy tee and the byte-
    // capped stdout capture (what the result envelope carries). Deliberately does
    // NOT touch the relay lane, so a canonical-transcript update can mirror its
    // human text locally (for the result + spy) WITHOUT also re-emitting raw text
    // onto the relay lane — which carries the canonical transcript chunk instead.
    const captureHuman = (text) => {
      if (!text) return;
      const buf = Buffer.from(text, 'utf8');
      if (teeSink) tee(text, false);
      const remaining = MAX_CAPTURE_BYTES - humanBytes;
      if (remaining <= 0) { humanTruncated = true; return; }
      if (buf.length > remaining) { humanChunks.push(buf.subarray(0, remaining)); humanBytes = MAX_CAPTURE_BYTES; humanTruncated = true; }
      else { humanChunks.push(buf); humanBytes += buf.length; }
    };

    // Emit a human-meaningful text chunk on the SAME lanes the pipe/pty paths
    // use: the relay tap (framed + jobKey-tagged by the caller) and the local
    // --stream spy tee. Byte-capped like the raw captures. This is the minimal-
    // mode text path — used for stderr, and as the fallback for any session/update
    // that has no canonical transcript mapping (or when the relay exposes no
    // transcript-chunk seam).
    const emitHuman = (text) => {
      if (!text) return;
      if (relayTap && typeof relayTap.onData === 'function') {
        try { relayTap.onData(text); } catch { /* relay best-effort */ }
      }
      captureHuman(text);
    };

    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (idleMon) idleMon.stop();
      if (settleTimer) { clearTimeout(settleTimer); settleTimer = null; }
      if (detachSteer) { try { detachSteer(); } catch { /* best effort */ } detachSteer = null; }
      if (onAbort && abortSignal) { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } onAbort = null; }
      // #137: a turn that completed but produced no mappable session/update gets a
      // synthesised structured floor so the cockpit drill-in isn't empty. Only for
      // a resolved turn (`promptResolved`) — a handshake/spawn failure has nothing
      // to floor and its error is surfaced in the result envelope. Best-effort and
      // guarded, so it can never turn a settle into a throw. Runs before the tee is
      // flushed so a --stream watcher sees the floored line too.
      if (promptResolved) { try { maybeEmitTranscriptFloor(); } catch { /* floor best-effort */ } }
      if (teeSink) { tee('', true); teeErr('', true); }
      // Reap the child if it is still alive (turn resolved but agent lingering).
      try { if (child && childClosed === null) killTree(child); } catch { /* best effort */ }
      // #275: flag when the ONLY captured stdout is the synthetic transcript floor
      // (the turn resolved but no real session/update ever arrived). The empty-job
      // guard reads this so a no-op ACP husk is not made to look non-empty by its own
      // floor (thread 4118913047).
      const floorOnly = floorEmitted && !sawRealTranscript;
      let resolved = acpOutcome ? { ...result, acpOutcome } : result;
      if (acpStopReason) resolved = { ...resolved, stopReason: acpStopReason };
      if (floorOnly) resolved = { ...resolved, acpTranscriptFloorOnly: true };
      resolve(resolved);
    };

    // --- JSON-RPC 2.0 plumbing (newline-delimited framing) -------------------
    const send = (obj) => {
      try { child.stdin.write(`${JSON.stringify(obj)}\n`); } catch { /* child gone; close handler settles */ }
    };
    const request = (method, params) => new Promise((res, rej) => {
      const id = nextId++;
      pending.set(id, { res, rej });
      send({ jsonrpc: '2.0', id, method, params });
    });
    const notify = (method, params) => send({ jsonrpc: '2.0', method, params });
    const respond = (id, result) => send({ jsonrpc: '2.0', id, result });
    const respondError = (id, code, message) => send({ jsonrpc: '2.0', id, error: { code, message } });

    // Pick the "allow-always" option (yolo / safe-interim structural path). ACP
    // permission options carry a `kind` (allow_always|allow_once|reject_*). We
    // prefer allow_always, then allow_once, then the first option; this is the
    // conservative structural default the interim policy also uses.
    const pickAllowOption = (options) => {
      const list = Array.isArray(options) ? options : [];
      return list.find((o) => o && o.kind === 'allow_always')
        || list.find((o) => o && o.kind === 'allow_once')
        || list[0]
        || null;
    };

    const handlePermission = (id, params) => {
      const options = params?.options;
      const allow = pickAllowOption(options);
      const grant = () => {
        if (allow && allow.optionId != null) {
          respond(id, { outcome: { outcome: 'selected', optionId: allow.optionId } });
        } else {
          // No option to select (malformed request) — cancel rather than hang.
          respond(id, { outcome: { outcome: 'cancelled' } });
        }
      };
      switch (permission) {
        case 'yolo':
          // The ONLY fully-enforced policy: auto-allow-always, no human, sub-ms
          // local round-trip.
          grant();
          break;
        // TODO(#559): implement escalate/filter — the real permission-event +
        // escalation bridge (block-until-answered for escalate; auto-allow
        // reads/edits + escalate destructive ops for filter) lands with the
        // companion nano-workforce#559 task. Until then these reserved policies
        // must NOT masquerade as enforced: warn once, then fall through to the
        // safe interim structural policy (same allow-always grant as yolo).
        case 'escalate':
        case 'filter':
        default:
          if (!interimWarned) {
            interimWarned = true;
            logger.warn?.(`ACP permission policy '${permission}' is not yet enforced in this build; requests handled by interim policy pending nano-workforce#559`);
          }
          grant();
          break;
      }
    };

    // Extract plain text from an ACP content value (string, {type,text}, or an
    // array of content blocks). Shared by the typed-envelope mapper and the
    // human-text describer so both agree on what the "text" of an update is.
    const acpTextOf = (content) => {
      if (content == null) return '';
      if (typeof content === 'string') return content;
      if (Array.isArray(content)) return content.map(acpTextOf).join('');
      if (typeof content === 'object') return typeof content.text === 'string' ? content.text : '';
      return '';
    };

    // Serialise an ACP session/update into a short human-readable line. This is
    // the minimal-mode TEXT for the existing cockpit lane (the fallback), not a
    // typed envelope.
    const describeUpdate = (update) => {
      if (!update || typeof update !== 'object') return '';
      const kind = update.sessionUpdate || update.type || 'update';
      switch (kind) {
        case 'agent_message_chunk':
          return acpTextOf(update.content);
        case 'agent_thought_chunk':
          return `\u{1F4AD} ${acpTextOf(update.content)}`;
        case 'user_message_chunk':
          return acpTextOf(update.content);
        case 'tool_call': {
          const title = update.title || update.toolCallId || 'tool';
          return `\u2699 [tool: ${title}${update.status ? ` — ${update.status}` : ''}]\n`;
        }
        case 'tool_call_update': {
          const title = update.title || update.toolCallId || 'tool';
          return `\u2699 [tool: ${title}${update.status ? ` — ${update.status}` : ''}]\n`;
        }
        case 'plan':
          return `\u{1F4CB} [plan updated]\n`;
        default:
          return `[${kind}]\n`;
      }
    };

    // #110 / nanobpm/nano-ide#534 / jwulf/c8ctl-plugin-nano#206: map an ACP
    // session/update to the CANONICAL transcript-chunk wire form via the shared
    // `@nanobpm/agentic` seams. `acpUpdateToDisplayChunk` (this plugin's producer)
    // wraps the canonical bridge (`classifyUpdate` composed with
    // `encodeTranscriptEvent`) and additionally carries the ACP `messageId` / role /
    // delta semantics into the shared additive `MessageEvent` contract (#566) so a
    // consumer folding these chunks through `deriveDisplay` reconstructs
    // transport-fragmented deltas into coherent blocks and keeps distinct
    // same-speaker messages apart — degrading to byte-identical bridge output when
    // the provider omits identity. It returns the exact `{ nwfTranscriptEvent: 1,
    // kind, … }` bytes the cockpit's `parseTranscriptEvent` decodes, or `null` for an
    // update with no canonical meaning (an `ignored` classification: a plan, an
    // intermediate tool_call_update, a non-text chunk, or a malformed update). No
    // envelope grammar or vocab is hand-rolled here — the marker, version, kinds and
    // additive fields all come from the package, so a producer and a consumer can
    // never diverge on the wire again. `null` (and any throw) falls through to the
    // minimal human-text path below, so nothing is ever dropped.
    const encodeTranscriptChunk = (update) => {
      try { return acpUpdateToDisplayChunk(update, { sessionAcp: agenticSessionAcp }); }
      catch { return null; }
    };

    // Publish a session/update: prefer the canonical transcript chunk on the
    // relay's transcript-chunk seam; fall back to the minimal human-text path when
    // the update has no canonical mapping OR the relay exposes no transcript seam,
    // so nothing is ever dropped (no regression vs minimal mode).
    const emitTranscript = (update) => {
      // A real `session/update` reached us — agent work, distinct from the synthetic
      // floor below (thread 4118913047).
      sawRealTranscript = true;
      const chunk = encodeTranscriptChunk(update);
      if (chunk && relayTap && typeof relayTap.relayTranscriptChunk === 'function') {
        // Only skip the text fallback when the chunk publish ACTUALLY succeeded.
        // If the seam throws (a downstream tap implementation, not just the
        // built-in best-effort guard), the chunk never reached the relay lane — so
        // we must fall through to the text path or that update would be silently
        // dropped, breaking the "nothing is ever dropped" guarantee.
        let published = false;
        try { relayTap.relayTranscriptChunk(chunk); published = true; } catch { /* relay best-effort */ }
        if (published) {
          transcriptChunksPublished++;
          // Mirror the human text locally (spy tee + captured stdout) so the
          // result envelope and --stream spy are unchanged — without re-emitting
          // raw text onto the relay lane, which now carries the canonical chunk.
          captureHuman(describeUpdate(update));
          return;
        }
        // Chunk publish threw → fall through to the text lane below.
      }
      // Fallback: minimal text-chunk path (relay text + spy tee + capture).
      emitHuman(describeUpdate(update));
    };

    // #137: build the human-readable text for a fallback transcript FLOOR — used
    // only when a turn completed having produced no mappable session/update, so
    // the cockpit drill-in shows the run's OUTCOME instead of an empty session.
    // Prefer the agent's own structured result (from $AGENT_RESULT_FILE: summary,
    // status, pr), then its stderr diagnostics, then a fixed explanatory note.
    const buildFloorText = () => {
      const resultPath = env && typeof env === 'object' ? env[AGENT_RESULT_FILE_ENV] : null;
      const res = readAgentResultFile(resultPath, resultRootFor(resultPath, cwd)); // #335: confine to workspace
      if (res && typeof res === 'object') {
        const parts = [];
        if (typeof res.summary === 'string' && res.summary.trim()) parts.push(res.summary.trim());
        if (typeof res.status === 'string' && res.status.trim()) parts.push(`(status: ${res.status.trim()})`);
        if (typeof res.pr === 'string' && res.pr.trim()) parts.push(`PR: ${res.pr.trim()}`);
        else if (res.pr && typeof res.pr === 'object' && typeof res.pr.url === 'string' && res.pr.url.trim()) parts.push(`PR: ${res.pr.url.trim()}`);
        if (parts.length) return parts.join(' ');
      }
      const diag = joinCapped(stderrChunks).trim();
      if (diag) {
        // Surface the tail of the agent's stderr (its own diagnostics) as the
        // floor — capped so a chatty agent can't blow up a single transcript card.
        const FLOOR_DIAG_CAP = 2_000;
        const tail = diag.length > FLOOR_DIAG_CAP ? `…${diag.slice(diag.length - FLOOR_DIAG_CAP)}` : diag;
        return `Agent published no structured/canonical transcript content. Diagnostics:\n${tail}`;
      }
      return 'Agent completed the turn but published no structured/canonical transcript content, so no transcript messages were produced.';
    };

    // #137: synthesise ONE structured transcript-chunk FLOOR when a completed turn
    // published zero canonical chunks. The floor rides the SAME canonical bridge
    // (an `agent_message_chunk` run through `acpUpdateToTranscriptChunk`) so the
    // cockpit renders a real assistant-message card — never a hand-rolled envelope
    // — and honours the acceptance's "structured/raw transcript floor" so the
    // drill-in shows something useful rather than an empty session. Idempotent
    // (one-time latch), inert unless the relay exposes the transcript-chunk seam,
    // and skipped entirely when any real chunk already reached the lane.
    const maybeEmitTranscriptFloor = () => {
      if (floorEmitted) return;
      if (transcriptChunksPublished > 0) return;
      if (!relayTap || typeof relayTap.relayTranscriptChunk !== 'function') return;
      floorEmitted = true;
      const text = buildFloorText();
      if (!text) return;
      const chunk = encodeTranscriptChunk({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } });
      if (!chunk) {
        // Canonical bridge couldn't produce a chunk (bridge throw or unmapped
        // classification) → emit the floor on the text lane rather than dropping
        // it, exactly like `emitTranscript`, so the cockpit transcript is never
        // left empty in the very failure mode this floor exists to mitigate.
        emitHuman(text);
        return;
      }
      // Only skip the text lane when the chunk publish ACTUALLY succeeded. If the
      // seam throws (a downstream tap implementation bug, not just the built-in
      // best-effort guard), the floor never reached the relay lane — so fall back
      // to the text lane, exactly like `emitTranscript`, or the cockpit transcript
      // could still be empty in that failure mode.
      let published = false;
      try { relayTap.relayTranscriptChunk(chunk); published = true; } catch { /* relay best-effort */ }
      if (published) {
        transcriptChunksPublished++;
        // Mirror locally (spy tee + captured stdout) so a --stream watcher and the
        // result envelope also reflect the floor, matching the mapped-update path.
        captureHuman(text);
        return;
      }
      // Chunk publish threw → emit the floor on the text lane (relay text + spy
      // tee + capture) so nothing is dropped.
      emitHuman(text);
    };

    const handleMessage = (msg) => {
      if (!msg || typeof msg !== 'object') return;
      // A response to one of OUR requests.
      if (msg.id !== undefined && msg.method === undefined && (msg.result !== undefined || msg.error !== undefined)) {
        const p = pending.get(msg.id);
        if (p) {
          pending.delete(msg.id);
          if (msg.error) p.rej(new Error(msg.error.message || `rpc error ${msg.error.code}`));
          else p.res(msg.result);
        }
        return;
      }
      // A request or notification FROM the agent.
      if (typeof msg.method === 'string') {
        if (msg.method === 'session/update') {
          noteToolCallUpdate(msg.params?.update);
          emitTranscript(msg.params?.update);
          // #194: durable engine-native producer seam. In parallel with the
          // transcript-chunk relay overlay, hand the SAME raw `session/update` to
          // the AgentInstance producer so each ACP turn is appended to the engine's
          // append-only AgentHistory. Best-effort and non-blocking (the producer
          // enqueues its own SDK append), so a producer failure never disturbs the
          // ACP loop or the transcript relay. Inert when no producer is wired.
          if (onAcpUpdate) { try { onAcpUpdate(msg.params?.update); } catch { /* producer best-effort */ } }
          return;
        }
        if (msg.method === 'session/request_permission') {
          if (msg.id !== undefined) handlePermission(msg.id, msg.params);
          return;
        }
        // Unknown request → method-not-found; unknown notification → ignore.
        if (msg.id !== undefined) respondError(msg.id, -32601, `method not found: ${msg.method}`);
      }
    };

    // --- spawn ---------------------------------------------------------------
    try {
      child = spawn(command, args, { cwd, stdio: ['pipe', 'pipe', 'pipe'], env, detached: process.platform !== 'win32', shell });
    } catch (err) {
      finish({ ok: false, exitCode: null, stdout: '', stderr: '', error: err.message, truncated: false, stderrTruncated: false });
      return;
    }
    if (onSpawn) { try { onSpawn(child.pid); } catch { /* best effort */ } }

    // #202: abort (stop --force) — finish() reaps the still-alive child via
    // killTree, so settle as aborted and let it reap the ACP harness group.
    if (abortSignal) {
      const abortNow = () => finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: 'aborted', aborted: true, truncated: humanTruncated, stderrTruncated });
      if (abortSignal.aborted) { abortNow(); return; }
      onAbort = abortNow;
      abortSignal.addEventListener('abort', onAbort);
    }

    timer = timeoutMs && timeoutMs > 0
      ? setTimeout(() => {
          try { killTree(child); } catch { /* best effort */ }
          finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `timed out after ${timeoutMs}ms`, timedOut: true, truncated: humanTruncated, stderrTruncated });
        }, timeoutMs)
      : null;

    const armIdle = () => idleMon.arm();
    idleMon = createIdleLivenessMonitor({
      getPid: () => child?.pid,
      idleTimeoutMs,
      recoveryWindowMs,
      isSettled: () => settled,
      logger,
      // #313: while an ACP tool call is in flight the agent is active even
      // when totally silent (a long foreground bash compile/test). Bounded by
      // the call's own timeout and the absolute job hard cap.
      isActivityHold: () => inFlightToolCalls.size > 0,
      // #313: also count CPU burned by processes whose cwd is inside the
      // agent's workspace, wherever they sit in the process tree — a shared
      // sccache daemon (parented to launchd/init, not the agent) compiling
      // this worktree is real work and must hold off the idle-kill.
      extraSamplers: cwd ? [() => sampleWorkspaceCpu(cwd, { excludePids: [child?.pid] })] : null,
      onIdleKill: () => {
        try { killTree(child); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `no output and no subtree progress for >= ${idleTimeoutMs}ms (idle)`, timedOut: true, idle: true, truncated: humanTruncated, stderrTruncated });
      },
    });
    armIdle();

    // Newline-delimited JSON-RPC parser over stdout. Progress on stdout re-arms
    // the idle liveness timer (every frame counts as progress). A StringDecoder
    // buffers any multibyte UTF-8 sequence split across chunk boundaries so the
    // assembled JSON text is never corrupted (a partial code point is held back
    // until the continuation byte arrives, rather than emitting U+FFFD).
    let rxBuf = '';
    const rxDecoder = new StringDecoder('utf8');
    child.stdout.on('data', (d) => {
      armIdle();
      rxBuf += rxDecoder.write(Buffer.isBuffer(d) ? d : Buffer.from(d));
      let nl;
      while ((nl = rxBuf.indexOf('\n')) !== -1) {
        const line = rxBuf.slice(0, nl).trim();
        rxBuf = rxBuf.slice(nl + 1);
        if (!line) continue;
        let msg;
        try {
          msg = JSON.parse(line);
        } catch {
          // stdout is a pure newline-delimited JSON-RPC stream; a line that
          // isn't JSON is a framing/protocol violation, not noise. Silently
          // skipping it would mask a misconfigured agent as an opaque idle
          // timeout (and keep re-arming the idle timer on garbage). Fail fast
          // with an explicit error, mirroring the un-terminated-frame cap below.
          const preview = line.length > 200 ? `${line.slice(0, 200)}…` : line;
          rxBuf = '';
          try { killTree(child); } catch { /* best effort */ }
          finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `ACP framing violation: non-JSON line on stdout: ${preview}`, truncated: humanTruncated, stderrTruncated });
          return;
        }
        try { handleMessage(msg); } catch { /* one bad frame must not wedge the loop */ }
      }
      // No newline in the (now line-free) tail past the cap → the peer is
      // streaming an unbounded frame. Fail rather than buffer to exhaustion.
      if (Buffer.byteLength(rxBuf, 'utf8') > ACP_MAX_LINE_BYTES) {
        rxBuf = '';
        try { killTree(child); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `ACP framing violation: un-terminated JSON-RPC frame exceeded ${ACP_MAX_LINE_BYTES} bytes`, truncated: humanTruncated, stderrTruncated });
      }
    });

    child.stderr.on('data', (d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(d);
      // Forward stderr to the SAME live lanes the pipe/PTY paths use — the
      // --stream spy tee and the relay tap — so agent diagnostics are visible
      // during execution rather than only after it finishes. This is safe
      // precisely because stdout is the pure JSON-RPC channel here: stderr never
      // carries protocol frames, so teeing/relaying it can't corrupt the
      // relayed human stream.
      const text = buf.toString('utf8');
      // #335: log the sandbox mode the harness reports (once).
      { const sb = sandboxScan.push(text); if (sb) { try { getLogger().info(`[acp] harness sandbox: ${sb.mode}${sb.source ? ` (${sb.source})` : ''}`); } catch { /* best effort */ } } }
      if (teeSink) teeErr(text, false);
      if (relayTap && typeof relayTap.onData === 'function') {
        try { relayTap.onData(text); } catch { /* relay best-effort */ }
      }
      const remaining = MAX_CAPTURE_BYTES - stderrBytes;
      if (remaining <= 0) { stderrTruncated = true; return; }
      if (buf.length > remaining) { stderrChunks.push(buf.subarray(0, remaining)); stderrBytes = MAX_CAPTURE_BYTES; stderrTruncated = true; }
      else { stderrChunks.push(buf); stderrBytes += buf.length; }
    });

    child.stdin.on('error', () => { /* peer may close first; close handler settles */ });

    child.on('error', (err) => {
      finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: err.message, truncated: humanTruncated, stderrTruncated });
    });
    child.on('close', (code, signal) => {
      childClosed = { code, signal: signal ?? null };
      if (settleTimer) { clearTimeout(settleTimer); settleTimer = null; }
      // Flush the UTF-8 decoder's held-back bytes (an incomplete multibyte
      // sequence at EOF) and drain any now-complete newline-delimited frames,
      // so a final frame that arrives in the same read as EOF isn't dropped.
      // Whatever remains after that is an un-terminated tail on what is supposed
      // to be a pure newline-delimited JSON-RPC stream — a framing violation we
      // must NOT let masquerade as success.
      let unterminatedTail = '';
      let framingViolation = '';
      try {
        rxBuf += rxDecoder.end();
        let nl;
        while ((nl = rxBuf.indexOf('\n')) !== -1) {
          const line = rxBuf.slice(0, nl).trim();
          rxBuf = rxBuf.slice(nl + 1);
          if (!line) continue;
          let msg;
          try {
            msg = JSON.parse(line);
          } catch {
            // A final newline-delimited frame that isn't JSON is a framing/
            // protocol violation on what must be a pure JSON-RPC stream — the
            // same rule the `data` handler enforces. Silently swallowing it here
            // would let a malformed shutdown masquerade as a clean success, so
            // record it and fail below instead of ignoring the parse error.
            framingViolation = line;
            break;
          }
          try { handleMessage(msg); } catch { /* one bad frame must not wedge shutdown */ }
        }
        if (!framingViolation) unterminatedTail = rxBuf.trim();
      } catch { /* decoder flush best effort */ }
      rxBuf = '';
      // Settle on the child's ACTUAL exit — this is what avoids racing the
      // caller's $AGENT_RESULT_FILE read: the file's write/flush is guaranteed
      // complete once the process is gone. Success requires BOTH the main
      // session/prompt turn to have resolved AND a clean exit AND no leftover
      // un-terminated frame — an early exit (e.g. code 0 during the handshake,
      // before the turn completes), any non-zero exit, or a dangling tail is a
      // failure, never a false success.
      const ok = promptResolved && code === 0 && !unterminatedTail && !framingViolation;
      // On failure, populate an explicit `error` so callers/logs explain WHY —
      // otherwise an early exit (code 0 before the turn resolved) surfaces as a
      // confusing bare "exit code 0" with no detail.
      let error;
      if (!ok) {
        if (framingViolation && promptResolved && code === 0) {
          const preview = framingViolation.length > 200 ? `${framingViolation.slice(0, 200)}…` : framingViolation;
          error = `ACP framing violation: non-JSON line on stdout at exit: ${preview}`;
        } else if (unterminatedTail && promptResolved && code === 0) {
          const preview = unterminatedTail.length > 200 ? `${unterminatedTail.slice(0, 200)}…` : unterminatedTail;
          error = `ACP framing violation: un-terminated JSON-RPC frame on stdout at exit: ${preview}`;
        } else {
          const how = signal ? `signal ${signal}` : `code ${code}`;
          error = promptResolved
            ? `ACP agent exited with ${how} (session/prompt completed)`
            : `ACP agent exited with ${how} before the session/prompt turn completed`;
        }
      }
      finish({ ok, exitCode: code, signal: signal ?? null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), ...(error ? { error } : {}), truncated: humanTruncated, stderrTruncated });
    });

    // Steer + cancel via the relay tap — NO PTY. Wired once the session exists.
    const attachSteerIfAny = () => {
      if (!relayTap || typeof relayTap.attachSteer !== 'function') return;
      detachSteer = relayTap.attachSteer((data) => {
        const text = typeof data === 'string' ? data : Buffer.from(data).toString('utf8');
        if (text.includes(ACP_INTERRUPT_BYTE)) {
          // Ctrl-C / ETX → interrupt the live turn.
          if (sessionId != null) notify('session/cancel', { sessionId });
          return;
        }
        const steer = text.replace(/[\r\n]+$/, '');
        if (!steer) return;
        // Mid-turn steer → a fresh prompt on the live session (fire-and-forget;
        // its own resolution is not part of the main turn sequence).
        if (sessionId != null) {
          request('session/prompt', { sessionId, prompt: [{ type: 'text', text: steer }] }).catch(() => {});
        }
      });
    };

    // --- drive the handshake + turn -----------------------------------------
    (async () => {
      const init = await request('initialize', {
        protocolVersion: 1,
        clientCapabilities: { fs: { readTextFile: false, writeTextFile: false } },
      });
      const created = await request('session/new', acpSessionNewParams({ cwd: cwd || process.cwd(), init, resumePlan }));
      sessionId = created?.sessionId ?? null;
      attachSteerIfAny();
      // Deliver the task envelope as the prompt (from stdinData, matching the
      // pipe/pty paths which write the same payload to stdin).
      const prompted = await request('session/prompt', {
        sessionId,
        prompt: [{ type: 'text', text: String(stdinData ?? '') }],
      });
      acpOutcome = acpOutcomeFrom(prompted);
      acpStopReason = acpStopReasonFrom(prompted);
      // End-of-turn: the main session/prompt request resolved. Mark it so the
      // `close` handler can tell a completed turn from an early/handshake exit.
      promptResolved = true;
      // The agent has written $AGENT_RESULT_FILE; close stdin so it can flush and
      // exit, then let the child's `close` event settle the promise. Settling on
      // the real exit (not here) avoids racing the caller's result-file read and
      // surfaces a late non-zero exit as a failure instead of a false success. A
      // well-behaved agent exits promptly once stdin closes; force-reap a
      // lingering one after a short grace so a finished turn is never held hostage
      // to the full timeout.
      try { child.stdin.end(); } catch { /* already gone */ }
      if (childClosed === null) {
        settleTimer = setTimeout(() => {
          settleTimer = null;
          try { if (child && childClosed === null) killTree(child); } catch { /* best effort */ }
          // The turn completed and the result file is already written, so this
          // is still a success — but the child did NOT exit on its own; we just
          // force-reaped it. Report that honestly instead of a fabricated clean
          // exit (code 0 / signal null): killTree sends SIGKILL, so surface the
          // real signal (or the child's actual exit if it slipped in) plus a
          // `forcedReap` flag so audits can spot agents that consistently hang
          // on shutdown rather than seeing a misleading exitCode: 0.
          finish({
            ok: true,
            exitCode: childClosed ? childClosed.code : null,
            signal: childClosed ? childClosed.signal : 'SIGKILL',
            forcedReap: childClosed === null,
            stdout: humanStdout(),
            stderr: joinCapped(stderrChunks),
            truncated: humanTruncated,
            stderrTruncated,
          });
        }, acpPostTurnGraceMs());
        if (typeof settleTimer.unref === 'function') settleTimer.unref();
      }
    })().catch((err) => {
      finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `acp: ${err?.message || err}`, truncated: humanTruncated, stderrTruncated });
    });
  });
}

function buildAgentPayload(profile, job, envelope) {
  const variables = job.variables && typeof job.variables === 'object' ? job.variables : {};
  return {
    jobKey: job.jobKey,
    jobType: job.type,
    processInstanceKey: job.processInstanceKey ?? null,
    elementInstanceKey: job.elementInstanceKey ?? null,
    elementId: job.elementId ?? null,
    bpmnProcessId: job.bpmnProcessId ?? job.processDefinitionId ?? null,
    prompt: envelope?.task?.prompt ?? variables.prompt ?? variables.task ?? null,
    task: envelope || null,
    variables,
    customHeaders: job.customHeaders ?? {},
    profile: {
      name: profile.name,
      rank: profile.rank,
      model: profile.model,
      capabilities: profile.capabilities,
    },
  };
}

// Build the exact bytes handed to the harness on stdin for a run (#678).
//
// Normal run: the JSON job envelope from `buildAgentPayload`. Every non-ACP
// harness (pipe/PTY/container) reads that JSON off stdin, so the shape is a
// contract — a re-emit nudge must NOT replace it with a bare string or the
// harness fails to parse its job. So when a `nudgePayload` (the bounded "re-emit
// your result" prompt) is present:
//   - ACP delivers stdin verbatim as the `session/prompt` text, so it takes the
//     raw nudge string.
//   - Non-ACP keeps the JSON envelope and overrides its prompt fields (top-level
//     `prompt` and the reserved `task.task.prompt`, i.e. `envelope.task.prompt`)
//     so a harness that dispatches on either sees the nudge. The shared envelope
//     is copied, never mutated.
function buildAgentStdin(profile, job, envelope, { nudgePayload = null, acp = false } = {}) {
  if (nudgePayload == null) return JSON.stringify(buildAgentPayload(profile, job, envelope));
  const nudgeText = String(nudgePayload);
  if (acp) return nudgeText;
  const base = buildAgentPayload(profile, job, envelope);
  base.prompt = nudgeText;
  if (isPlainObject(base.task) && isPlainObject(base.task.task)) {
    base.task = { ...base.task, task: { ...base.task.task, prompt: nudgeText } };
  }
  return JSON.stringify(base);
}

function baseAgentEnv(profile, job) {
  return {
    AGENT_PROFILE: profile.name,
    AGENT_RANK: profile.rank,
    AGENT_MODEL: profile.model || '',
    AGENT_CAPABILITIES: (profile.capabilities || []).join(','),
    AGENT_JOB_TYPE: String(job.type ?? ''),
  };
}

// Issue #172 retired `createSingleFlight` (the process-wide capacity-1 mutex the
// per-type SDK pollers shared) and `startLockExtender` (the per-job broker-lock
// heartbeat). Both are now owned by the single-owner supervisor runtime: race-free
// per-type slot accounting lives in `supervisor/src/registry.ts` (this worker
// registers with capacity 1), and the lock lifecycle — extend-winner-before-start
// plus a `Schedule`-driven heartbeat — lives in `supervisor/src/dispatch.ts`.

/**
 * Run a single activated job through the profile's CLI command (one-shot),
 * dispatching on the profile's sandbox:
 *   - none            → spawn the command on the host (legacy behaviour).
 *   - docker | podman → `run --rm` a labelled, log-capped container, piping the
 *                       task envelope on stdin; a run that outlives the timeout
 *                       is force-removed so it never leaks a slot or disk.
 * Both paths resolve to the same result contract.
 */
// #305: derive the harness PROVIDER timeout from the worker idle-kill budget.
// The worker idle-kills a silent harness after `idleTimeoutMs`; if the harness's
// own provider (LLM request) stall timeout is >= that budget, a hung model request
// kills the WHOLE run instead of being retried inside the harness. We hand the
// harness `NANO_CODER_PROVIDER_TIMEOUT_SECS = floor(idleMs/1000/2)` so a stalled
// request always times out (and can retry) well inside the idle window. Returns
// null when there is no idle kill (<= 0 / non-finite) or the budget is too small
// to express a whole-second timeout strictly below it. Invariant (tested):
// `secs * 1000 < idleTimeoutMs` whenever non-null.
// Issue #328: the worker's runtime interrupt (`SupervisorFiber.interrupt`) can
// hang forever when an uninterruptible region is stuck (e.g. a fetch with no
// timeout to an unreachable ingress). Bound every teardown so a graceful drain
// (or a force abort) always exits instead of sitting in `stopping` for hours.
export const WORKER_TEARDOWN_TIMEOUT_ENV = 'NANO_WORKER_TEARDOWN_TIMEOUT_MS';
export const DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS = 30_000;
export function workerTeardownTimeoutMs(env = process.env) {
  const n = Number.parseInt(env?.[WORKER_TEARDOWN_TIMEOUT_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS;
}
// #339: bound how long a drain may wait on an in-flight count the worker itself
// no longer backs with a running job (a leaked registry counter).
export const WORKER_DRAIN_STUCK_ENV = 'NANO_WORKER_DRAIN_STUCK_MS';
export const DEFAULT_WORKER_DRAIN_STUCK_MS = 60_000;
export function workerDrainStuckMs(env = process.env) {
  const n = Number.parseInt(env?.[WORKER_DRAIN_STUCK_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_WORKER_DRAIN_STUCK_MS;
}
// #339: after the worker lifecycle has ended, a leftover handle (a socket, an
// un-cleared interval, a producer flush timer) can keep the event loop alive so
// a drained worker never exits. Arm an UNREF'D timer: a process whose loop
// empties naturally exits first and never sees it; one that is still alive
// after `ms` logs what is holding the loop open and force-exits.
export const WORKER_EXIT_BACKSTOP_ENV = 'NANO_WORKER_EXIT_BACKSTOP_MS';
export const DEFAULT_WORKER_EXIT_BACKSTOP_MS = 10_000;
export function workerExitBackstopMs(env = process.env) {
  const n = Number.parseInt(env?.[WORKER_EXIT_BACKSTOP_ENV] ?? '', 10);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_WORKER_EXIT_BACKSTOP_MS;
}
export function describeOpenHandles(proc = process) {
  try {
    if (typeof proc.getActiveResourcesInfo !== 'function') return 'unknown';
    const counts = {};
    for (const r of proc.getActiveResourcesInfo()) counts[r] = (counts[r] || 0) + 1;
    const parts = Object.entries(counts).map(([k, v]) => `${k}×${v}`);
    return parts.length ? parts.join(', ') : 'none';
  } catch { return 'unknown'; }
}
export function armWorkerExitBackstop({
  ms = DEFAULT_WORKER_EXIT_BACKSTOP_MS, logger = console,
  exitProcess = (code) => process.exit(code), describe = () => describeOpenHandles(),
  setTimer = (fn, t) => setTimeout(fn, t),
} = {}) {
  const t = setTimer(() => {
    logger.warn(`worker lifecycle ended ${ms}ms ago but the process is still alive — open handles: ${describe()}; forcing exit (issue #339; tune ${WORKER_EXIT_BACKSTOP_ENV}).`);
    exitProcess(process.exitCode ?? 0);
  }, ms);
  try { t?.unref?.(); } catch { /* best effort */ }
  return t;
}

// Race `promise` against `ms`. Resolves `{ timedOut:false, error? }` when the
// promise settles (rejections are captured, never thrown) or `{ timedOut:true }`
// at the deadline. The timer is cleared on settle so it never holds the loop.
// An optional AbortSignal cancels the deadline early (resolves
// `{ timedOut:false, cancelled:true }` and clears the timer) so an abandoned
// race never keeps the event loop alive.
export function raceTeardown(promise, ms, signal) {
  return new Promise((resolve) => {
    let done = false;
    const timer = setTimeout(() => { if (!done) { done = true; resolve({ timedOut: true }); } }, ms);
    const cancel = () => { if (!done) { done = true; clearTimeout(timer); resolve({ timedOut: false, cancelled: true }); } };
    if (signal) { if (signal.aborted) cancel(); else signal.addEventListener('abort', cancel, { once: true }); }
    Promise.resolve(promise).then(
      () => { if (!done) { done = true; clearTimeout(timer); resolve({ timedOut: false }); } },
      (error) => { if (!done) { done = true; clearTimeout(timer); resolve({ timedOut: false, error }); } },
    );
  });
}


/**
 * Flush every given checkpointer in parallel ('pre-abort'), each bounded by
 * `timeoutMs`. Never throws. Returns the per-checkpointer results (#351).
 */
export async function flushCheckpointersBeforeAbort(checkpointers, { timeoutMs = PRE_ABORT_CHECKPOINT_MS } = {}) {
  return Promise.all((Array.isArray(checkpointers) ? checkpointers : []).map(async (cp) => {
    try { return await cp.flush('pre-abort', { timeoutMs }); } catch { return null; }
  }));
}

// #328: the worker's stop-signal state machine, extracted so its escalation
// rules are testable. SIGUSR2 → gracefulDrain; SIGTERM/SIGINT → forceAbort. A
// stop signal arriving while ANY teardown (graceful OR a force abort) is stuck
// on a non-settling runtime interrupt exits immediately and arms the process
// exit backstop, instead of being ignored until the teardown timeout.
export function createWorkerStopLifecycle({
  logger = console, teardownMs = DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS, interrupt,
  inFlightCount = () => 0, onDrainStart = () => {}, onDrainIdle = () => {}, onTeardownStart = () => {},
  onCleanTeardown = () => {}, onAbortStart = () => [], yieldInflight = async () => {},
  beforeAbort = async () => {}, beforeAbortMs = PRE_ABORT_HOOK_MS, snapshotInflight = null,
  onExit = () => {}, pollMs = 200, backstopMs = 2_000,
  exitProcess = (code) => process.exit(code),
  // #339: the worker-LOCAL in-flight count (the jobs this process is actually
  // running). `inFlightCount` reads the runtime registry; if that counter leaks
  // (never decremented for a settled job) a drain would wait forever. When the
  // registry still reports work but the local set has been EMPTY for
  // `drainStuckMs`, the drain proceeds to teardown (logged). null = no guard.
  localInFlightCount = null, drainStuckMs = DEFAULT_WORKER_DRAIN_STUCK_MS,
  now = () => Date.now(),
} = {}) {
  let quiescing = false;
  let aborting = false;
  let finished = false; // a teardown STARTED
  let exited = false;   // onExit actually ran
  let backstopArmed = false;
  // Cancels any pending teardown deadline once we exit, so an abandoned
  // interrupt's timer can't hold the event loop open.
  const raceAbort = new AbortController();
  const exitNow = () => {
    if (exited) return;
    exited = true;
    raceAbort.abort();
    onExit();
  };
  // After a timed-out/abandoned interrupt the stuck fiber (and its sockets) can
  // keep the event loop alive. Force the process out shortly after, unref'd so a
  // loop that drains naturally wins.
  const forceProcessExitSoon = () => {
    if (backstopArmed) return;
    backstopArmed = true;
    try { setTimeout(() => exitProcess(process.exitCode ?? 0), backstopMs).unref(); } catch { /* best effort */ }
  };
  const interruptRuntime = async (what) => {
    const r = await raceTeardown(Promise.resolve().then(() => interrupt()), teardownMs, raceAbort.signal);
    if (r.timedOut) {
      logger.warn(`${what}: runtime interrupt did not complete within ${teardownMs}ms (a stuck in-flight call?) — exiting anyway (issue #328; tune ${WORKER_TEARDOWN_TIMEOUT_ENV}).`);
      forceProcessExitSoon();
    }
    return r;
  };
  const teardownAndExit = async (signal) => {
    if (finished) return;
    finished = true;
    try { onTeardownStart(signal); } catch { /* best effort */ }
    const r = await interruptRuntime('graceful stop');
    if (exited) return; // a stop signal escalated the stuck teardown and already exited
    if (r.error) logger.warn(`supervisor shutdown error — runtime loop may not have shut down cleanly: ${r.error?.message || r.error}`);
    else if (!r.timedOut) logger.info('Worker stopped.');
    try { onCleanTeardown(); } catch { /* best effort */ }
    if (r.timedOut) logger.info('Worker stopped (teardown timed out).');
    exitNow();
  };
  const forceAbort = async (signal) => {
    if (exited) return;
    if (aborting || finished) {
      // A teardown is already under way but its interrupt is stuck — honour the
      // repeated signal instead of ignoring it (persistent handlers mean the
      // signal's default terminate action no longer applies).
      logger.warn(`Received ${signal} during a stuck ${aborting ? 'force abort' : 'graceful teardown'} — exiting now.`);
      forceProcessExitSoon();
      exitNow();
      return;
    }
    aborting = true;
    logger.info(`Received ${signal} — aborting in-flight work and stopping worker...`);
    let inflight = [];
    try { inflight = onAbortStart(signal) || []; } catch { /* best effort */ }
    // #351: bounded pre-abort hook (WIP checkpoint push) before the interrupt.
    try { await raceTeardown(Promise.resolve().then(() => beforeAbort(signal)), beforeAbortMs, raceAbort.signal); } catch { /* best effort */ }
    if (exited) return;
    // #351 review: re-capture the in-flight set (and lease tokens) right before
    // the interrupt — a job admitted during the pre-abort wait must be yielded too.
    if (typeof snapshotInflight === 'function') {
      try { inflight = snapshotInflight(signal) || inflight; } catch { /* keep the first snapshot */ }
    }
    const r = await interruptRuntime('force abort');
    if (exited) return;
    if (r.error) logger.warn(`supervisor abort error — runtime loop may not have shut down cleanly: ${r.error?.message || r.error}`);
    try { await yieldInflight(inflight, signal); } catch { /* best effort */ }
    finished = true;
    if (exited) return;
    logger.info('Worker stopped.');
    exitNow();
  };
  const gracefulDrain = async (signal) => {
    if (quiescing || aborting || finished) return;
    quiescing = true;
    try { onDrainStart(signal); } catch { /* best effort */ }
    logger.info(`Received ${signal} — draining: polling stopped; waiting on ${inFlightCount()} in-flight job(s) to finish (send SIGTERM to abort).`);
    // Wait INDEFINITELY for in-flight work — a force abort is the only escape.
    let localIdleSince = null;
    const tick = async () => {
      if (aborting || finished || exited) return;
      const n = inFlightCount();
      // #339 review: republish the idle ack once the drain observes zero claims —
      // a job that ended mid-drain published BEFORE its registry slot was freed.
      if (n <= 0) { try { onDrainIdle(signal); } catch { /* best effort */ } await teardownAndExit(signal); return; }
      if (typeof localInFlightCount === 'function' && drainStuckMs > 0) {
        let local = 1;
        try { local = Number(localInFlightCount()); } catch { local = 1; }
        if (local <= 0) {
          if (localIdleSince == null) localIdleSince = now();
          else if (now() - localIdleSince >= drainStuckMs) {
            logger.warn(`drain: runtime still reports ${n} in-flight job(s) but this worker has run none for ${drainStuckMs}ms — treating the count as leaked and stopping (issue #339; tune ${WORKER_DRAIN_STUCK_ENV}).`);
            await teardownAndExit(signal);
            return;
          }
        } else localIdleSince = null;
      }
      setTimeout(tick, pollMs);
    };
    setTimeout(tick, pollMs);
  };
  return {
    forceAbort, gracefulDrain, inFlightCount,
    get state() { return { quiescing, aborting, finished, exited, backstopArmed }; },
  };
}

/**
 * Answer a job with one `nano-coder --decide -` run (`protocol: decide`,
 * decide.mjs): the task prompt is the decision document, the job's variables
 * supply its state, and the answers become one process variable. Returns how
 * to settle: `{kind: 'complete', variables}`, `{kind: 'fail', fail: {errorMessage,
 * retries, retryBackOff?}}` (retries 0 for input that can never validate), or
 * `{kind: 'aborted'}` (force-stop / lease loss: don't settle).
 */
export async function runDecideJob(profile, job, opts = {}) {
  const { envelope, args, env = {}, credentialEnvLayers = [], secretsFile = null, fileSnapshot = [], activationCredValues = [], timeoutMs, idleTimeoutMs, recoveryWindowMs, abortSignal = null, logger = null, logPrefix = '' } = opts;
  const retriesLeft = Math.max(0, (Number(job.retries) || 1) - 1);
  const req = buildDecideRequest({ prompt: envelope?.task?.prompt, variables: job.variables ?? {}, customHeaders: job.customHeaders ?? {} });
  if (!req.ok) {
    logger?.warn(`${logPrefix} decision input invalid — ${req.error}`);
    return { kind: 'fail', fail: { errorMessage: req.error.slice(0, 2000), retries: 0 } };
  }
  // #470: decide harnesses are host harnesses too — strip credential env and
  // refuse to spawn if a credential value still leaks.
  const decideEnv = { ...process.env, ...env, ...baseAgentEnv(profile, job) };
  const stripNames = brokerTokenStripNames({ brokerActive: ghBrokerEnabled(), authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }) });
  // Values from EVERY input layer (supplied env, profile env, setup env), not only the worker env.
  const credValues = stripNames.length
    ? collectCredentialValues(stripNames, [...(Array.isArray(credentialEnvLayers) ? credentialEnvLayers.map(normalizeEnvMap) : []), env, normalizeEnvMap(profile?.env), normalizeEnvMap(envelope?.setup?.env)], credentialValuesFor(stripNames, { secretsFile, fileSnapshot, extraValues: activationCredValues }))
    : [];
  scrubCredentialEnv(decideEnv, { stripNames, secretValues: credValues });
  const leak = credentialSentinel(decideEnv, credValues);
  if (leak) {
    logger?.warn(`${logPrefix} ${leak}`);
    return { kind: 'fail', fail: { errorMessage: leak, retries: 0 } };
  }
  const started = Date.now();
  const run = await spawnCaptureOneShot({
    command: buildAgentCommandLine(profile.command, decideArgs(normalizeArgList(args ?? profile.args), profile.model)),
    shell: true,
    detached: process.platform !== 'win32',
    env: decideEnv,
    stdinData: req.input,
    timeoutMs,
    idleTimeoutMs,
    recoveryWindowMs,
    onTimeout: (child) => killTree(child),
    abortSignal,
  });
  if (run.aborted) {
    logger?.warn(`${logPrefix} decision aborted (worker force-stop or lease loss); releasing the job.`);
    return { kind: 'aborted' };
  }
  const outcome = interpretDecideRun(run, req.resultVariable);
  const ms = Date.now() - started;
  if (outcome.kind === 'complete') {
    logger?.info(`${logPrefix} decided in ${ms}ms → ${req.resultVariable} = ${JSON.stringify(outcome.variables[req.resultVariable]).slice(0, 500)}`);
    return { kind: 'complete', variables: outcome.variables };
  }
  const retries = outcome.retryable ? retriesLeft : 0;
  logger?.warn(`${logPrefix} decision failed after ${ms}ms — ${outcome.message}; retries left ${retries}`);
  return { kind: 'fail', fail: { errorMessage: outcome.message.slice(0, 2000), retries, ...(outcome.retryable ? { retryBackOff: 15_000 } : {}) } };
}

function runAgentJob(profile, job, opts = {}) {
  const { timeoutMs, idleTimeoutMs, recoveryWindowMs, envelope, sandbox = 'none', image, runId, secretEnv = {}, passThroughSecretNames = [], cwd, extraEnv = {}, fenceEnv = null, tmpEnv = {}, lockedEnv = {}, stripEnv = [], credentialValues = [], profileEnv = {}, credentialEnvLayers = [], gitEnv = null, resultFile, stream = false, streamPrefix = '', onStreamOut, onStreamErr, args: commandArgs, terminal = 'pipe', protocol = 'pipe', permission = 'yolo', relaySession = null, ptyFactory, nudgePayload = null, onAcpUpdate = null, abortSignal = null, onSpawn = null, resumePlan = null } = opts;
  // #110: `protocol`/`permission` drive the ACP executor branch below. The
  // pipe/PTY paths are unchanged, so `protocol === 'pipe'` behaviour is identical.
  // A `nudgePayload` (#678) carries the bespoke "re-emit your result" prompt for a
  // bounded second turn in the SAME workspace; everything else (env, cwd, command,
  // result file) is identical to the main run. ACP delivers stdin as the prompt
  // text so it takes the raw nudge; every non-ACP harness reads the JSON envelope
  // off stdin, so there we keep the envelope and override its prompt fields
  // (buildAgentStdin). Container sandboxes ignore `protocol` (pipe-only today).
  const acpStdin = protocol === 'acp' && !CONTAINER_SANDBOXES.has(sandbox);
  const payload = buildAgentStdin(profile, job, envelope, { nudgePayload, acp: acpStdin });
  const agentEnv = baseAgentEnv(profile, job);
  // The harness command line: the profile command plus its structured switches
  // (persisted `--arg`s, possibly extended at work time via opts.args), each
  // shell-quoted. Spawned through a shell so `command` still resolves on PATH.
  const commandLine = buildAgentCommandLine(profile.command, commandArgs ?? profile.args);
  // Static, non-secret env for the harness: the worker/profile's env (e.g. a
  // harness's permission toggles) plus the per-job envelope's setup.env
  // (job-specific tuning wins over the profile default). Reserved AGENT_* and
  // resolved secrets are layered on top so user env can never shadow them.
  const staticEnv = { ...providerTimeoutEnv(idleTimeoutMs), ...normalizeEnvMap(profileEnv), ...normalizeEnvMap(envelope?.setup?.env) };
  // #283: the provisioning git env (non-interactive editor no-ops,
  // GIT_TERMINAL_PROMPT=0, GIT_CONFIG_NOSYSTEM=1, …) is the harness env's
  // BOTTOM layer above process.env — a headless agent's own `git commit` (no
  // -m) / `git rebase -i` must never open a real editor and hang until the
  // idle timeout. It sits UNDER staticEnv so an operator's profile/setup.env
  // override still wins, and under secretEnv/agentEnv/extraEnv so reserved
  // AGENT_* + the pinned commit identity can never be shadowed by it. The
  // credential keys are stripped: GIT_ASKPASS/GIT_TOKEN name a worker-private
  // helper file (and the clone token) that must not leak into the harness,
  // and GIT_CONFIG_GLOBAL stays provisioning-scoped (the harness keeps the
  // host's real global git config).
  const gitBaseEnv = {
    // #283: editor no-ops apply to EVERY agent harness, unconditionally. For a
    // repo-provisioned job `gitEnv` already carries them (identical values), but
    // `provisioned` is null for repo-less host jobs AND all container jobs, so
    // those agents can still run their own `git init`/`clone` then `commit`/
    // `rebase -i` and hang on an inherited editor — hence the boundary default
    // here rather than relying solely on provisioning's copy.
    ...EDITOR_NOOP_ENV,
    ...Object.fromEntries(
      Object.entries(gitEnv || {})
        .filter(([k]) => k !== 'GIT_ASKPASS' && k !== 'GIT_TOKEN' && k !== 'GIT_CONFIG_GLOBAL'),
    ),
  };

  // C3 (#42): when a relay session is present, tap the harness terminal onto the
  // relay lane (framed + tagged with this job's jobKey) and accept steer-in. The
  // tap is inert when there is no session, preserving legacy behaviour exactly.
  const relayTap = relaySession
    ? {
        onData: (buf) => relaySession.relay(buf),
        // #110 / nanobpm/nano-ide#534: canonical transcript-chunk publish seam. The
        // ACP producer maps each session/update to the exact `{ nwfTranscriptEvent:
        // 1, kind, … }` chunk bytes via `acpUpdateToTranscriptChunk` and hands them
        // here PRE-ENCODED; we relay them verbatim (newline-framed) onto the SAME
        // relay lane — the raw relay TRANSPORT (ring/QoS/offsets/jobKey routing) is
        // unchanged, still `relaySession.relay(text)`. Consumers (cockpit
        // parseTranscriptEvent + deriveView) decode the chunk; unmapped updates fall
        // back to the `onData` text path so nothing is dropped (no regression vs the
        // minimal-mode floor). Best-effort: a relay-transport failure must never
        // crash the worker, so swallow here.
        relayTranscriptChunk: (chunk) => {
          try { relaySession.relay(`${chunk}\n`); } catch { /* relay best-effort */ }
        },
        attachSteer: (write) => relaySession.attachSteer(write),
      }
    : null;

  if (!CONTAINER_SANDBOXES.has(sandbox)) {
    // Host: hand the agent the result file by its real path.
    // Defense in depth: --arg tokens are POSIX single-quoted, which cmd.exe on
    // a Windows host does not honour, so args would be mis-parsed under the
    // shell:true spawn. workAgent already rejects this at startup, but guard the
    // spawn site too so the invariant holds for any direct caller of runAgentJob.
    if (commandLine !== profile.command && process.platform === 'win32') {
      return Promise.resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: 'command-line args (--arg) are not supported for host execution on Windows; use a container sandbox or bake switches into the command', truncated: false, stderrTruncated: false });
    }
    // #320: the lease fence (NANO_FENCE + fence-check socket) rides with the result file.
    const resultEnv = resultFile ? { ...(fenceEnv || {}), [AGENT_RESULT_FILE_ENV]: resultFile } : { ...(fenceEnv || {}) };
    // Propagate IPv4-first DNS ordering into the forked agent via NODE_OPTIONS
    // (jwulf/c8ctl-plugin-nano#151): the parent's process-wide setDefaultResultOrder
    // can't reach the child, so its own Node runtime must read the flag at startup.
    // Merges (never clobbers) any inherited/operator NODE_OPTIONS.
    const harnessEnv = withIpv4FirstNodeOptions({ ...process.env, ...gitBaseEnv, ...(tmpEnv || {}), ...staticEnv, ...(lockedEnv || {}), ...secretEnv, ...agentEnv, ...extraEnv, ...resultEnv });
    // #433: the gh broker is only a boundary if the harness can't hold the token itself.
    // #470: also drop any variable carrying a stripped credential VALUE, then refuse
    // to spawn if one still leaks (spawn-time sentinel).
    // Collect stripped-name values from EVERY input layer, including ones a later
    // layer overrides (a profile GITHUB_PAT aliased as COPY must not survive).
    const stripList = Array.isArray(stripEnv) ? stripEnv : [];
    const allCredentialValues = stripList.length
      ? collectCredentialValues(stripList, [...(Array.isArray(credentialEnvLayers) ? credentialEnvLayers.map(normalizeEnvMap) : []), process.env, gitBaseEnv, normalizeEnvMap(profileEnv), normalizeEnvMap(envelope?.setup?.env), staticEnv, lockedEnv, secretEnv, agentEnv, extraEnv], credentialValues)
      : (credentialValues || []);
    scrubCredentialEnv(harnessEnv, { stripNames: stripList, secretValues: allCredentialValues });
    const credentialLeak = credentialSentinel(harnessEnv, allCredentialValues);
    if (credentialLeak) {
      return Promise.resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: credentialLeak, truncated: false, stderrTruncated: false });
    }

    // A role opted into ACP (`protocol: acp`) drives its harness over the Agent
    // Client Protocol (JSON-RPC 2.0 over stdio) instead of the stdin/scrape pipe
    // or a PTY. Checked BEFORE the PTY branch: ACP owns the process when selected
    // and needs no node-pty at all (steer/cancel ride JSON-RPC, not terminal
    // writes). The ACP switch is appended to the assembled command line only when
    // it isn't already present. `permission` selects the request_permission
    // policy (yolo enforced; escalate/filter warned interim, pending #559).
    if (protocol === 'acp') {
      return spawnCaptureAcp({
        // Route the assembled line through the platform shell (cmd.exe on
        // Windows, /bin/sh elsewhere) exactly like the pipe path, rather than
        // hard-coding `sh -c` which does not exist on Windows hosts. The
        // Windows `--arg` restriction is already enforced by the guard above.
        command: ensureAcpFlag(commandLine),
        shell: true,
        cwd,
        env: harnessEnv,
        stdinData: payload,
        timeoutMs,
        idleTimeoutMs,
        recoveryWindowMs,
        relayTap,
        stream,
        streamPrefix,
        onStreamOut,
        onStreamErr,
        permission,
        onAcpUpdate,
        abortSignal,
        onSpawn,
        resumePlan,
      });
    }

    // A role opted into a full PTY (`terminal: pty`) runs the harness on a real
    // terminal when one can be allocated — so its live output streams as a true
    // terminal and cockpit steer-in reaches it. Falls back to a pipe (still
    // relayed) when node-pty is unavailable or on Windows.
    if (terminal === 'pty' && ptyAvailable(ptyFactory)) {
      return spawnCapturePty({
        command: 'sh',
        args: ['-c', commandLine],
        cwd,
        env: harnessEnv,
        stdinData: payload,
        timeoutMs,
        idleTimeoutMs,
        recoveryWindowMs,
        ptyFactory,
        relayTap,
        stream,
        streamPrefix,
        onStreamOut,
        abortSignal,
        onSpawn,
      });
    }

    return spawnCaptureOneShot({
      command: commandLine,
      shell: true,
      // Own process group so the timeout handler can kill the whole tree.
      detached: process.platform !== 'win32',
      // When a repository was provisioned, run the harness IN the workspace.
      cwd,
      // Reserved harness env (AGENT_* + the result-file path) is layered AFTER
      // resolved secrets so a task-supplied secret NAME can never shadow it.
      env: harnessEnv,
      stdinData: payload,
      timeoutMs,
      idleTimeoutMs,
      recoveryWindowMs,
      onTimeout: (child) => killTree(child),
      stream,
      streamPrefix,
      onStreamOut,
      onStreamErr,
      relayTap,
      abortSignal,
      onSpawn,
    });
  }

  const engine = sandbox;
  const containerName = `nano-${runId}`;
  // #110: ACP-in-container is deferred for this slice — a container sandbox runs
  // the harness over the pipe path below regardless of `protocol`, so container
  // pipe mode is never regressed. Host ACP (above) is the minimal-mode surface.
  void protocol;
  // Container: bind-mount the result file's directory read-write at a fixed
  // in-container path and point AGENT_RESULT_FILE at the mounted file, so the
  // agent writes it inside the sandbox and the harness reads it back on the host.
  let resultEnv = {};
  const mountArgs = [];
  if (resultFile) {
    const hostDir = dirname(resultFile);
    const containerPath = `/nano-agent/${basename(resultFile)}`;
    mountArgs.push('-v', `${hostDir}:/nano-agent`);
    resultEnv = { [AGENT_RESULT_FILE_ENV]: containerPath };
    // #320: inside a container only the fence FILE is reachable (via the same
    // mount); the host-local fence-check socket is not, so it is not forwarded.
    if (fenceEnv && fenceEnv.NANO_FENCE && dirname(fenceEnv.NANO_FENCE) === hostDir) {
      resultEnv.NANO_FENCE = `/nano-agent/${basename(fenceEnv.NANO_FENCE)}`;
    }
  }
  // Forward env by NAME only (`-e NAME`) so secret VALUES stay out of argv and
  // `docker inspect`; docker reads the value from our child's environment.
  const envArgs = [];
  for (const k of Object.keys(agentEnv)) envArgs.push('-e', k);
  for (const k of Object.keys(extraEnv)) envArgs.push('-e', k);
  for (const k of Object.keys(resultEnv)) envArgs.push('-e', k);
  for (const n of passThroughSecretNames) envArgs.push('-e', n);
  for (const k of Object.keys(staticEnv)) envArgs.push('-e', k);
  // #283: forward the editor no-ops by NAME so docker actually sets them inside
  // the container (merely having them in `containerEnv` is inert — docker only
  // sets vars whose names appear in `-e`). Skipped when an operator already put
  // the same name in agent/extra/static env (it is forwarded above, with the
  // operator's overriding value) to avoid a duplicate `-e` flag.
  for (const k of Object.keys(EDITOR_NOOP_ENV)) {
    if (!Object.prototype.hasOwnProperty.call(staticEnv, k)
      && !Object.prototype.hasOwnProperty.call(agentEnv, k)
      && !Object.prototype.hasOwnProperty.call(extraEnv, k)) {
      envArgs.push('-e', k);
    }
  }

  // Propagate IPv4-first DNS ordering into the containerised agent's Node runtime
  // via NODE_OPTIONS (jwulf/c8ctl-plugin-nano#151), merged (never clobbered) with
  // any inherited/operator value. Forwarded by NAME like every other env so the
  // value stays out of argv/`docker inspect`; `-e NODE_OPTIONS` is added only when
  // it wasn't already forwarded via the static env above (avoid a duplicate flag).
  const containerEnv = withIpv4FirstNodeOptions({ ...process.env, ...gitBaseEnv, ...staticEnv, ...secretEnv, ...agentEnv, ...extraEnv, ...resultEnv });
  if (!Object.prototype.hasOwnProperty.call(staticEnv, 'NODE_OPTIONS')) {
    envArgs.push('-e', 'NODE_OPTIONS');
  }

  const args = [
    'run', '--rm', '-i',
    '--name', containerName,
    '--label', CONTAINER_LABEL,
    '--label', `nano.worker=${profile.name}`,
    '--label', `nano.jobKey=${job.jobKey}`,
    '--label', `nano.run=${runId}`,
    '--log-opt', 'max-size=10m',
    '--log-opt', 'max-file=3',
    ...mountArgs,
    ...envArgs,
    image,
    'sh', '-c', commandLine,
  ];

  return spawnCaptureOneShot({
    command: engine,
    args,
    shell: false,
    // Reserved harness env (AGENT_* + the result-file path) is layered AFTER
    // resolved secrets so a task-supplied secret NAME can never shadow it. In
    // container mode docker reads these values from our child env by NAME.
    env: containerEnv,
    stdinData: payload,
    timeoutMs,
    idleTimeoutMs,
    recoveryWindowMs,
    stream,
    streamPrefix,
    onStreamOut,
    onStreamErr,
    relayTap,
    // #205: thread the harness-PID callback through the container path too, so a
    // crashed worker's in-flight job marker records the spawned client PID and
    // orphan reclamation can tell a possibly-surviving harness from an abandoned
    // namespace (an empty `harnessPids` otherwise forces indefinite retention).
    onSpawn,
    onTimeout: (child) => {
      try { spawnSync(engine, ['rm', '-f', containerName], { timeout: 15_000 }); } catch { /* best effort */ }
      try { killTree(child); } catch { /* best effort */ }
    },
    abortSignal,
  });
}

// Shape the io.nanobpm.agentResult output envelope. When a repository was
// provisioned (increment 2a), the `git` block adds branch/commits/push/PR facts.
/**
 * Build the world-restore marker (nano-workforce issue #324 / ADR 0062 Slice 4/5, the WORLD half)
 * from a finalizeGit result, or `null` when the round pushed nothing durable.
 *
 * When a round's work actually LANDED on the remote (`gitResult.pushed`), nano-workforce's
 * `persist-round` worker records a durable push-checkpoint keyed off the pushed commit SHA so a
 * REPLACEMENT activation (a fresh worktree after a lease loss) reconstructs the working tree to the
 * EXACT pushed SHA — inverting this round's `git push` into `git fetch && git checkout <sha>` — and
 * so its no-advance self-heal has a reachable SHA to reconcile the PR head against. It reads the
 * reserved top-level `worldMarker` completion variable, shape `{commitSha, effects?}` (see
 * `workers/persist-round/worker.ts` `worldMarkerOf`). Without this the world store stays empty and
 * world-restore is dark.
 *
 * The marker is emitted ONLY when the push succeeded AND the final head SHA is a well-formed 40-hex
 * object name — the SAME `isCommitSha` guard the consumer applies, so the emit/consume boundaries
 * can't drift (an abbreviated SHA or a symbolic ref would fail the exact-tree restore contract).
 * A single `push` effect carries the pushed SHA as its fence idempotency key (per the contract:
 * push → commit SHA), so a fence-replay on resume skips an already-landed push.
 */
function buildWorldMarker(gitResult) {
  if (!gitResult || !gitResult.pushed) return null;
  const commitSha = typeof gitResult.headSha === 'string' ? gitResult.headSha.trim() : '';
  if (!/^[0-9a-f]{40}$/i.test(commitSha)) return null;
  const branch = gitResult.branch ? String(gitResult.branch) : null;
  return {
    commitSha,
    effects: [
      { kind: 'push', idempotencyKey: commitSha, ...(branch ? { description: `push ${branch}@${commitSha.slice(0, 12)}` } : {}) },
    ],
  };
}

function buildResultEnvelope(result, { sandbox, image, git, result: agentResult, promptResourceKey } = {}) {
  const status = result.ok ? 'completed' : (result.timedOut ? 'timedOut' : 'failed');
  const env = {
    schemaVersion: RESULT_ENVELOPE_SCHEMA_VERSION,
    status,
    sandbox,
    image: image || null,
    output: result.stdout ?? '',
    truncated: !!result.truncated,
    stderrTruncated: !!result.stderrTruncated,
    exitCode: result.exitCode ?? null,
    signal: result.signal ?? null,
    error: result.error ?? null,
  };
  // Audit: a turn that completed but whose child had to be force-reaped on
  // shutdown (didn't exit on its own within the post-turn grace) — surfaced so
  // consistently-hanging agents are visible rather than hidden behind a success.
  if (result.forcedReap) env.forcedReap = true;
  // The agent's explicit ACP end-of-task report (`_meta.outcome`), host-recorded
  // alongside whatever result vars it returned.
  if (result.acpOutcome) env.outcome = result.acpOutcome;
  // #301: why the (first) ACP turn ended — `end_turn` or a budget cut-off. After a
  // nudge this is the EFFECTIVE reason (the nudge's when it was truncated), and the
  // nudge turn's own reason is recorded separately so the audit shows both turns.
  if (result.stopReason) env.stopReason = result.stopReason;
  if (result.nudgeStopReason) env.nudgeStopReason = result.nudgeStopReason;
  if (result.budgetDowngraded) env.budgetDowngraded = true;
  // Audit (issue #63): record which linked-resource key supplied the base prompt.
  // The engine only keeps `latest` per resourceId (no pinning), so recording the
  // resolved key is the only reproducibility handle for which prompt version ran.
  if (promptResourceKey != null) env.promptResourceKey = String(promptResourceKey);
  // The agent's structured result (as returned via $AGENT_RESULT_FILE / sentinel),
  // preserved verbatim for auditability even when merged into the completion vars.
  if (isPlainObject(agentResult)) env.result = agentResult;
  if (git) {
    env.repository = git.remote ?? null;
    env.branch = git.branch ?? null;
    env.baseSha = git.baseSha ?? null;
    env.headSha = git.headSha ?? null;
    env.commits = git.commits ?? [];
    env.pushed = !!git.pushed;
    if (git.pushError) env.pushError = git.pushError;
    // Forward the explicit failure flag AND the stranded SHAs together: consumers
    // of io.nanobpm.agentResult key off `pushFailed` for the hard "push rejected"
    // signal, and `strandedCommits` carries the SHAs to recover (see README).
    if (git.pushFailed) env.pushFailed = true;
    if (git.strandedCommits && git.strandedCommits.length) env.strandedCommits = git.strandedCommits;
    // Distinguish an INCOMPLETE local commit scan from a real rejected push. The
    // incomplete-graph path in finalizeGit sets `pushFailed=true` even though NO push
    // was attempted (a critical rev-list did not complete), recording the cause in
    // `scanError` — and in that case `strandedCommits` may be only PARTIAL. Forwarding
    // only `pushFailed`/`strandedCommits` makes (a) a rejected push and (b) an
    // incomplete scan look identical, so a consumer cannot tell that the stranded list
    // is best-effort and the run must be recovered manually (advisory: envelope drops
    // scanError). Thread `scanError` through so the two are distinguishable; a plain
    // rejected push carries `pushError`, not `scanError`.
    if (git.scanError) env.scanError = git.scanError;
    // Forward the branch-mismatch detail too (thread 6530): for a branch-mismatch
    // refusal the README/finalizeGit contract lists `branchMismatch` as part of the
    // envelope, and it is the only field carrying the expected-vs-actual ref a
    // consumer needs to route recovery — the SHAs alone don't say which ref they sit
    // on. Without this the mismatch reason is dropped from io.nanobpm.agentResult.
    if (git.branchMismatch) env.branchMismatch = git.branchMismatch;
    if (git.pr) env.pr = git.pr;
    if (git.error) env.gitError = git.error;
    // #295: a durable recovery ref (refs/nano/recovered/<eik>) an SLA-cancelled or
    // force-stopped run left behind — carried in the outcome so the escalation /
    // resume can recover the snapshot from it even after the workspace is reaped.
    if (git.recoveryRef) env.recoveryRef = git.recoveryRef;
    if (git.recoverySha) env.recoverySha = git.recoverySha;
  }
  return env;
}

/**
 * Resolve the agentic-visibility channel connection target + credentials for a
 * worker (ADR 0056 — slice C2). The channel is served same-port on the app's own
 * HTTP base URL at `/agentic`; the identity token + capability credential follow
 * the blackboard's `?token=…` pattern.
 *
 * Local-first (security opt-in). Nano is designed for local use, so visibility is
 * ON BY DEFAULT:
 *   - LOCAL mode (default): no credentials configured — the worker connects with
 *     the well-known LOCAL token ({@link LOCAL_AGENTIC_TOKEN}) and no capability
 *     credential, so it appears live with zero configuration (the hub honours this
 *     well-known token from any origin on a trusted LAN).
 *   - SECURE mode: set NANO_AGENTIC_SECRET — the SAME env var name and value the
 *     server is started with (Tab A → Slot A). The worker presents it as its
 *     identity token and the hub verifies it against its own NANO_AGENTIC_SECRET.
 *     The legacy NANO_AGENTIC_TOKEN name (and persisted `agenticToken`) is still
 *     accepted as a deprecated alias. The capability credential was removed from
 *     the hub contract (it was accept-any, pure friction), so NANO_AGENTIC_CREDENTIAL
 *     is OPTIONAL and forwarded only if still configured; a credential set WITHOUT a
 *     secret is ignored (LOCAL mode).
 *   - OFF: NANO_AGENTIC=off (or 0/false/no), or persisted `agentic:false`.
 *
 * Env wins over persisted config; when no explicit agentic target is set the base
 * URL defers to the shared resolveWorkerEngineBase (explicit engine override →
 * active c8ctl profile restAddress → localhost default), so a profile-only remote
 * worker discovers the agentic channel of the engine its jobs actually run on
 * rather than its own loopback (jwulf/c8ctl-plugin-nano#107). It is never empty.
 * Returns `null` only when disabled (the off-switch).
 *
 * @param {object} [camunda] the SDK client that activates jobs — its
 *   getConfig().restAddress supplies the profile engine base when no explicit
 *   agentic/engine override is set. Threaded from the `work` call site.
 * @returns {{ url: string, token: string, credential: string, bufferCapacity: number, secure: boolean, explicitUrl: boolean } | null}
 */
function resolveAgenticConfig(camunda) {
  const cfg = readConfig();
  // Explicit off-switch (env wins). Lets an operator fully opt out of visibility.
  const offSetting = process.env.NANO_AGENTIC
    ?? (cfg.agentic === false ? 'off' : cfg.agentic);
  if (/^(0|off|false|no)$/i.test(String(offSetting ?? ''))) return null;

  // An explicit agentic target (env NANO_AGENTIC_URL or persisted `agenticUrl`)
  // is used verbatim and short-circuits hub auto-discovery (#75). When neither is
  // set the base defers to the shared worker-engine resolver (explicit engine
  // override → profile restAddress → localhost default) — NOT a re-inlined
  // nanoUrl → NANO_BASE_URL → default chain — so agentic discovery targets the
  // same engine the worker's jobs run on (jwulf/c8ctl-plugin-nano#107).
  const explicitUrl = !!(process.env.NANO_AGENTIC_URL || cfg.agenticUrl);
  const url = process.env.NANO_AGENTIC_URL
    || cfg.agenticUrl
    || resolveWorkerEngineBase(camunda);
  // SECURE-mode shared secret. Named NANO_AGENTIC_SECRET to match the server's env
  // var EXACTLY (Tab A → Slot A): set the same name + value on the server and every
  // worker box. The worker presents it as its identity token; the hub verifies it
  // against its own NANO_AGENTIC_SECRET. NANO_AGENTIC_TOKEN / `agenticToken` remain
  // as a deprecated alias.
  const secret = process.env.NANO_AGENTIC_SECRET
    || cfg.agenticSecret
    || process.env.NANO_AGENTIC_TOKEN
    || cfg.agenticToken
    || '';
  const credential = process.env.NANO_AGENTIC_CREDENTIAL || cfg.agenticCredential || '';
  // Outbound hub-down buffer bound (frames). Operator-tunable (C4, #43) so a
  // long expected outage can be given more headroom; resolveBufferCapacity
  // validates it to a positive integer and falls back to the client default.
  const bufferCapacity = resolveBufferCapacity(
    process.env.NANO_AGENTIC_BUFFER_CAPACITY ?? cfg.agenticBufferCapacity,
  );

  // SECURE mode: an explicit shared secret means the operator opted into a real
  // per-peer secret. The capability credential was removed from the hub contract
  // (accept-any → pure friction), so it is OPTIONAL — forwarded only if still
  // configured. A credential set without a secret is meaningless and falls through
  // to LOCAL mode.
  if (secret) {
    return { url, token: secret, credential, bufferCapacity, secure: true, explicitUrl };
  }

  // LOCAL mode (default): well-known token, no capability credential.
  return { url, token: LOCAL_AGENTIC_TOKEN, credential: '', bufferCapacity, secure: false, explicitUrl };
}

// Total budget for zero-config hub auto-discovery (#75): the projects-API read
// and every WS upgrade probe must degrade to a "not discoverable" advisory
// within this window so discovery never meaningfully delays job polling.
const AGENTIC_DISCOVERY_TIMEOUT_MS = 2_000;

/**
 * Is `hostname` a loopback address? Discovery reads the engine's projects API
 * and then probes `127.0.0.1:<advertised port>`, so it must only run against a
 * loopback engine — otherwise a remote engine's response would steer a local
 * port probe, breaking the loopback-only guarantee (#75/#76). Accepts
 * `localhost`, the IPv4 loopback block `127.0.0.0/8`, and IPv6 `::1` (with or
 * without URL brackets); case-insensitive and trimmed.
 *
 * @param {string} hostname a URL hostname (e.g. `127.0.0.1`, `localhost`, `[::1]`)
 * @returns {boolean}
 */
function isLoopbackHost(hostname) {
  const h = String(hostname || '').trim().toLowerCase().replace(/^\[|\]$/g, '');
  if (!h) return false;
  if (h === 'localhost' || h === '::1') return true;
  return /^127(?:\.\d{1,3}){3}$/.test(h);
}

/**
 * Format a hostname for the authority component of a `ws://`/`http://` URL:
 * a bare IPv6 literal (contains `:`, not already bracketed) is wrapped in `[…]`,
 * everything else is used verbatim. Idempotent — an already-bracketed host is
 * left as-is. Guards against building an invalid `ws://::1:3000/…` when a raw or
 * normalized IPv6 host (e.g. the `::1` constant) has not been bracketed.
 *
 * @param {string} host a hostname from `URL.hostname` or a normalized loopback
 * @returns {string}
 */
function wsHostPart(host) {
  const h = String(host || '');
  return h.includes(':') && !h.startsWith('[') ? `[${h}]` : h;
}

/**
 * URL-encode the zone id of an IPv6 scoped address so it is safe to embed in a
 * URL host (#133). A resolver may return a link-local address carrying an
 * interface zone id (e.g. `fe80::1%en0`); the raw `%` is not URL-safe and yields
 * an invalid `ws://[fe80::1%en0]:…` that fails to parse even when the address is
 * reachable. Percent-encode the delimiter (`%` → `%25`) so the bracketed host is
 * valid. Idempotent — an already-encoded zone id (`%25`) is left untouched — and
 * a no-op for any host without a zone id.
 *
 * @param {string} host a raw address, possibly `<ipv6>%<zone>`
 * @returns {string}
 */
function encodeIpZoneId(host) {
  const h = String(host || '');
  return h.replace(/%(25)?/g, '%25');
}

/**
 * Normalise the engine's `GET /console/api/projects` payload into the running
 * embedded apps that advertise an agentic UI port. Accepts the shapes the
 * console may serve — a keyed map (`{ "Nano_Workforce": { appUi } }`), a bare
 * array (`[{ name, appUi }]`), or a wrapped array (`{ projects: [...] }`) — and
 * keeps only apps with `appUi.enabled === true` and a positive integer
 * `appUi.port`. Anything else (a Camunda engine, an API-only gateway, malformed
 * JSON) yields `[]`.
 *
 * @param {unknown} projects the parsed projects-API body
 * @returns {Array<{ project: string, port: number, label?: string }>}
 */
function normalizeProjectApps(projects) {
  if (!projects || typeof projects !== 'object') return [];
  let entries;
  if (Array.isArray(projects)) {
    entries = projects.map((p) => [p?.name ?? p?.project ?? p?.id, p]);
  } else if (Array.isArray(projects.projects)) {
    entries = projects.projects.map((p) => [p?.name ?? p?.project ?? p?.id, p]);
  } else {
    entries = Object.entries(projects);
  }
  const apps = [];
  for (const [name, proj] of entries) {
    const ui = proj?.appUi;
    if (ui && ui.enabled === true && Number.isInteger(ui.port) && ui.port > 0) {
      apps.push({
        project: String(name ?? ui.label ?? ui.port),
        port: ui.port,
        label: ui.label,
      });
    }
  }
  return apps;
}

/**
 * Map a `ws(s)://` (or `http(s)://`) URL to its HTTP origin, or null.
 * @param {string} url
 * @returns {string|null}
 */
function agenticWsHttpOrigin(url) {
  try {
    const u = new URL(String(url));
    const proto = u.protocol === 'wss:' ? 'https:' : u.protocol === 'ws:' ? 'http:' : u.protocol;
    if (proto !== 'http:' && proto !== 'https:') return null;
    return `${proto}//${u.host}`;
  } catch {
    return null;
  }
}

/**
 * Registry of discovered tunnel credential aliases (issue #365), keyed by the
 * ROUTED origin. `record` only adds/refreshes (a config without `authUrl` is a
 * no-op, never a clear), so background rediscovery can't strip the alias a
 * live client's reconnect depends on. `lookup(wsUrl)` returns the alias for
 * that exact routed origin (or null); the same-origin gate still applies.
 */
function createAgenticAuthAliasRegistry() {
  const byOrigin = new Map();
  return {
    record(cfg) {
      if (!cfg || !cfg.authUrl || !cfg.url) return;
      const o = agenticWsHttpOrigin(cfg.url);
      if (o) byOrigin.set(o, { authUrl: cfg.authUrl, routedUrl: cfg.url });
    },
    lookup(wsUrl) {
      const o = agenticWsHttpOrigin(wsUrl);
      return (o && byOrigin.get(o)) || null;
    },
  };
}

/**
 * Resolve the engine auth headers for an agentic WebSocket upgrade to `wsUrl`
 * (issue #365) from the SAME source as the REST path (`createEngineAuthResolver`:
 * injected `authHeaders` → `NANO_REST_TOKEN`/agentic-token fallback → c8ctl
 * profile SDK headers, i.e. Basic / OAuth). Same-origin gate: credentials are
 * only sent when the WS target's origin matches the engine REST origin (the
 * c8ctl profile `restAddress`, else the broker REST base) — never to a foreign
 * host. Fail-open: any error resolves `undefined` (connect without auth).
 * Called per (re)connect, so OAuth tokens refresh.
 *
 * @param {string} wsUrl
 * @param {{ camunda?: object, authHeaders?: object|Function, authUrl?: string, routedUrl?: string, env?: object }} [opts]
 * @returns {Promise<Record<string,string>|undefined>}
 */
async function resolveAgenticWsAuthHeaders(wsUrl, { camunda, authHeaders, authUrl, routedUrl, env = process.env } = {}) {
  try {
    let target = agenticWsHttpOrigin(wsUrl);
    if (!target) return undefined;
    // Discovery routes the channel to the engine's RESOLVED address (an IP),
    // while the credential gate must compare the engine's trusted HOSTNAME
    // origin. `authUrl` is that hostname URL; `routedUrl` is the exact URL the
    // discovery routed to. The alias applies ONLY when `wsUrl` is that routed
    // origin and scheme+port match, so it can only re-label that one host.
    if (authUrl && routedUrl && agenticWsHttpOrigin(routedUrl) === target) {
      const alias = agenticWsHttpOrigin(authUrl);
      const routed = new URL(target);
      if (alias) {
        const a = new URL(alias);
        if (a.protocol === routed.protocol && a.port === routed.port) target = alias;
      }
    }
    let engineOrigins = [];
    try {
      const ra = camunda && typeof camunda.getConfig === 'function' ? camunda.getConfig()?.restAddress : undefined;
      if (typeof ra === 'string' && ra) engineOrigins.push(ra);
    } catch { /* no SDK config */ }
    // Profile-aware: explicit overrides win, else the profile restAddress; the
    // localhost default is trusted only when no engine base is available.
    try { engineOrigins.push(resolveWorkerEngineBase(camunda, env)); } catch { /* none */ }
    if (!engineOrigins.some((o) => sameOrigin(target, o))) return undefined;
    const h = await resolveEngineRestAuthHeaders({ camunda, authHeaders, env, targetUrl: target });
    return h && typeof h === 'object' && Object.keys(h).length > 0 ? h : undefined;
  } catch {
    return undefined;
  }
}

/**
 * After a failed tunnel WS probe, check whether the engine rejected the
 * upgrade for AUTH (issue #365). A browser-style WebSocket hides the non-101
 * status, so issue a plain GET of the same path (http scheme, same headers) and
 * report a 401/403. Any other outcome / error → null. Bounded by `timeoutMs`.
 * @returns {Promise<number|null>}
 */
async function probeAgenticAuthStatus(httpUrl, { fetchImpl = globalThis.fetch, headers, timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS } = {}) {
  if (typeof fetchImpl !== 'function') return null;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetchImpl(httpUrl, { signal: controller.signal, ...(headers ? { headers } : {}) });
    try { if (res && res.body && typeof res.body.cancel === 'function') await res.body.cancel(); } catch { /* best effort */ }
    const status = res && Number(res.status);
    return status === 401 || status === 403 ? status : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Probe whether a `/agentic` endpoint answers a WebSocket upgrade. Connects to
 * `ws(s)://<host>:<port><pathPrefix>/agentic?token=…` (host defaults to
 * `127.0.0.1`; a bare IPv6 literal is bracketed for the URL authority) and
 * resolves `true` only if the socket opens within `timeoutMs`; a refused
 * connection, a `404`/`501`, or a timeout all resolve `false`. Self-cleaning —
 * the probe socket is closed as soon as the outcome is known. Never throws.
 *
 * `pathPrefix` targets either the app's own port (empty prefix → `/agentic`) or
 * the engine's console **app-view WebSocket tunnel** (engine #1054), where the
 * prefix is `/console/app-view/<project>` so the channel rides the single engine
 * port instead of the app's direct port (see {@link discoverAgenticHubs}).
 *
 * `secure` selects the WS scheme: `false` → `ws://` (plain), `true` → `wss://`.
 * The tunnel leg rides the engine's own port, so an `https://` engine base
 * requires a `wss://` upgrade — probing it with plain `ws://` would spuriously
 * fail the tunnel and force the direct-port fallback (see {@link discoverAgenticHubs}).
 *
 * @param {number|string} port the port the WS connects to (app port, or engine port for the tunnel)
 * `headers` (issue #365) are sent on the upgrade (`new WebSocket(url, { headers })`)
 * — the caller resolves them through the same-origin gate.
 *
 * @param {{ host?: string, token?: string, WebSocketImpl?: Function, timeoutMs?: number, pathPrefix?: string, secure?: boolean, headers?: Record<string,string> }} [opts]
 * @returns {Promise<boolean>}
 */
function probeAgenticChannel(port, {
  host = '127.0.0.1',
  token = LOCAL_AGENTIC_TOKEN,
  WebSocketImpl = globalThis.WebSocket,
  timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS,
  pathPrefix = '',
  secure = false,
  headers,
} = {}) {
  if (typeof WebSocketImpl !== 'function') return Promise.resolve(false);
  const hasHeaders = !!(headers && typeof headers === 'object' && Object.keys(headers).length > 0);
  const wsScheme = secure ? 'wss' : 'ws';
  const url = `${wsScheme}://${wsHostPart(host)}:${port}${pathPrefix}/agentic?token=${encodeURIComponent(token)}`;
  return new Promise((resolve) => {
    let done = false;
    let ws;
    const finish = (ok) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { ws?.close(); } catch { /* best-effort cleanup */ }
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    try {
      ws = hasHeaders ? new WebSocketImpl(url, { headers }) : new WebSocketImpl(url);
      ws.onopen = () => finish(true);
      ws.onerror = () => finish(false);
      ws.onclose = () => finish(false);
    } catch {
      finish(false);
    }
  });
}

/**
 * Is `address` a link-local address? Node's default `dns.lookup` can return an
 * IPv6 link-local `fe80::…` (interface-scoped) address FIRST for a `.local`/mDNS
 * host, and on some hosts (notably macOS) opening a TCP/WS connection to such a
 * peer stalls for hundreds of ms — long enough to blow the discovery budget and
 * strand the worker in `advisory` (#133). Covers IPv6 `fe80::/10` and IPv4
 * link-local `169.254.0.0/16`; tolerates URL brackets and a zone-id suffix.
 * @param {string} address
 * @returns {boolean}
 */
function isLinkLocalAddress(address) {
  const a = String(address || '')
    .trim().toLowerCase()
    .replace(/^\[|\]$/g, '')
    .replace(/%.*$/, '');
  // IPv6 link-local is the full fe80::/10 block, whose first hextet spans
  // fe80–febf (the low byte's top two bits are `10`), not just the fe80:
  // prefix — match the whole range so e.g. fe90::/fea0::/febf:: are covered too.
  return /^fe[89ab][0-9a-f]:/.test(a) || /^169\.254\./.test(a);
}

/**
 * Is `host` an IP literal (v4 or bracketed/bare v6) that needs no DNS
 * resolution? Used to skip the resolver for an address that is already concrete.
 * @param {string} host
 * @returns {boolean}
 */
function isIpLiteral(host) {
  const h = String(host || '').trim().replace(/^\[|\]$/g, '');
  if (!h) return false;
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(h)) return true; // IPv4 dotted-quad
  return h.includes(':'); // any colon → IPv6 literal
}

/**
 * Order resolved connect candidates routable-first (#133, fix B). Ranks a
 * link-local `fe80::`/`169.254.` candidate LAST (stable within a rank) so a fast
 * routable IPv4/global address wins the Happy-Eyeballs race instead of a slow
 * interface-scoped one dominating the connect budget.
 * @param {Array<{address:string, family?:number}>} addresses
 * @returns {Array<{address:string, family?:number}>} a new, rank-sorted array
 */
function orderProbeAddresses(addresses) {
  const list = Array.isArray(addresses) ? addresses.filter((a) => a && a.address) : [];
  return list
    .map((a, i) => ({ a, i, rank: isLinkLocalAddress(a.address) ? 1 : 0 }))
    .sort((x, y) => (x.rank - y.rank) || (x.i - y.i))
    .map((x) => x.a);
}

/**
 * Resolve a probe host to an ordered list of candidate host strings to try,
 * routable-first (#133, fix B). A loopback host, an IP literal, or an
 * unavailable resolver yields the single host verbatim (unchanged legacy
 * behaviour); a real hostname is resolved via `lookupImpl(host, { all:true })`
 * and its addresses are ranked so a link-local `fe80::` never dominates the
 * connect budget. Fail-open: any resolver error or empty result falls back to
 * `[host]`, so a host that can't be pre-resolved still gets its one legacy probe.
 * @param {string} host
 * @param {{ lookupImpl?: Function }} [opts]
 * @returns {Promise<string[]>}
 */
async function resolveProbeCandidates(host, { lookupImpl = dnsLookup } = {}) {
  const h = String(host || '').trim();
  if (!h) return [];
  if (isLoopbackHost(h) || isIpLiteral(h) || typeof lookupImpl !== 'function') return [h];
  try {
    const all = await lookupImpl(h, { all: true });
    const hosts = orderProbeAddresses(Array.isArray(all) ? all : [])
      .map((a) => wsHostPart(encodeIpZoneId(String(a.address))));
    return hosts.length ? hosts : [h];
  } catch {
    return [h];
  }
}

/**
 * Race a WS `/agentic` probe across ordered candidate hosts (Happy-Eyeballs,
 * #133 fix B) and resolve with the FIRST host whose socket opens — or `null` if
 * every candidate fails/times out. Candidates are tried in order (routable
 * first) with a small stagger so the preferred address gets a head start but a
 * slow-to-open one can't stall the whole probe: a fast later candidate still
 * wins. Each per-host probe is bounded by `timeoutMs`. A single candidate skips
 * the racing machinery entirely (unchanged legacy path).
 * @param {number|string} port
 * @param {{ hosts?: string[], token?: string, timeoutMs?: number, wsProbe?: Function, staggerMs?: number, pathPrefix?: string, secure?: boolean }} [opts]
 * @returns {Promise<string|null>} the winning host, or null
 */
async function raceProbeCandidates(port, {
  hosts = [],
  token = LOCAL_AGENTIC_TOKEN,
  timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS,
  wsProbe = probeAgenticChannel,
  staggerMs = 250,
  pathPrefix = '',
  secure = false,
  headers,
} = {}) {
  const list = Array.isArray(hosts) ? hosts.filter(Boolean) : [];
  if (list.length === 0) return null;
  if (list.length === 1) {
    try {
      return (await wsProbe(port, { host: list[0], token, timeoutMs, pathPrefix, secure, ...(headers ? { headers } : {}) })) ? list[0] : null;
    } catch {
      return null;
    }
  }
  return new Promise((resolve) => {
    let pending = list.length;
    let settled = false;
    const timers = [];
    const done = (host) => {
      if (settled) return;
      settled = true;
      timers.forEach(clearTimeout);
      resolve(host);
    };
    const start = (host) => {
      Promise.resolve()
        .then(() => wsProbe(port, { host, token, timeoutMs, pathPrefix, secure, ...(headers ? { headers } : {}) }))
        .catch(() => false)
        .then((ok) => {
          if (ok) done(host);
          else if (--pending === 0) done(null);
        });
    };
    list.forEach((host, idx) => {
      if (idx === 0) start(host);
      else timers.push(setTimeout(() => start(host), staggerMs * idx));
    });
  });
}

/**
 * Auto-discover the embedded nwf agentic hub(s) reachable from an engine base
 * URL (#75, #96, #97). Reads `GET <engine>/console/api/projects`, keeps the apps
 * that advertise an agentic UI port, and WS-probes each app's `/agentic` **on the
 * engine's own host** to confirm the channel is actually served there. Works
 * cross-machine on a trusted LAN: a loopback engine probes `127.0.0.1`, a remote
 * engine (e.g. `merlin.local`) probes that same host — the port is taken from the
 * projects API but the host is always the engine's, so a rogue projects API can
 * never steer a probe at the worker's own loopback (#76).
 *
 * **Single-port hardening (#97, engine #1054):** each app is probed **tunnel-first** —
 * `ws://<engineHost>:<enginePort>/console/app-view/<project>/agentic`, the console
 * app-view WebSocket tunnel on the engine's *own* port (the same host:port the
 * worker already reached for the projects read). A surviving tunnel hub is marked
 * `via:'tunnel'` and needs only the engine port to be reachable — the app's direct
 * port need not be LAN-open. If the tunnel probe fails (an engine that predates
 * #1054 refuses the `/agentic` WS upgrade with `501`), it falls back to probing the
 * app's **direct** port and marks the hub `via:'direct'` (unchanged #96 behaviour).
 *
 * Gives the projects fetch and each WS probe INDEPENDENT deadlines (#133) so a slow
 * fetch can't starve the probe, prefers a routable address over a link-local `fe80::`
 * one (Happy-Eyeballs), and is fail-open: any error — not a nano engine (Camunda),
 * network failure, malformed body, or a timeout — degrades to `[]` so the worker's
 * real job is never blocked.
 *
 * @param {string} engineBaseUrl the engine base URL (e.g. `http://merlin.local:8080`)
 * @param {{ token?: string, fetchImpl?: Function, wsProbe?: Function, lookupImpl?: Function, timeoutMs?: number, fetchTimeoutMs?: number, probeTimeoutMs?: number }} [opts]
 * @returns {Promise<Array<{ project: string, port: number, label?: string, host: string, via: 'tunnel'|'direct', enginePort?: string, scheme?: string }>>}
 */
async function discoverAgenticHubs(engineBaseUrl, {
  token = LOCAL_AGENTIC_TOKEN,
  camunda,
  authHeaders,
  fetchImpl = globalThis.fetch,
  wsProbe = probeAgenticChannel,
  lookupImpl = dnsLookup,
  timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS,
  fetchTimeoutMs = timeoutMs,
  probeTimeoutMs = timeoutMs,
  diagnostics,
} = {}) {
  if (typeof fetchImpl !== 'function' || typeof engineBaseUrl !== 'string' || !engineBaseUrl.trim()) {
    return [];
  }
  const base = engineBaseUrl.replace(/\/+$/, '');
  // Discover against the ENGINE's own host — the app is embedded in the engine,
  // so its /agentic port lives on the same host the worker already trusts as its
  // engine (that's where it pulls jobs from). A loopback engine keeps probing
  // 127.0.0.1 (unchanged local behaviour); a remote/LAN engine (e.g.
  // merlin.local) steers the probe back to ITSELF, never at the worker's own
  // loopback services — which was the actual #76 concern (a rogue projects API
  // making the worker probe its own localhost). So the port comes from the
  // engine's projects API, but the HOST is always the engine's, never guessed.
  let engineUrl;
  try {
    engineUrl = new URL(base);
  } catch {
    return [];
  }
  const host = engineUrl.hostname;
  const engineScheme = engineUrl.protocol; // 'http:' | 'https:'
  const enginePort = engineUrl.port || (engineScheme === 'https:' ? '443' : '80');
  const probeHost = isLoopbackHost(host) ? '127.0.0.1' : host;
  // (C) Decoupled budgets (#133): the projects fetch and each WS probe get their
  // OWN independent deadline. Previously they shared one 2s budget, so a fetch
  // that consumed most of the window starved the probe to ~0ms remaining and
  // stranded an otherwise-reachable worker in `advisory`. They no longer subtract
  // from each other — the fetch is bounded by `fetchTimeoutMs`, each probe by
  // `probeTimeoutMs`.
  let projects;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), fetchTimeoutMs);
  try {
    // Issue #315: carry the engine's auth headers (e.g. profile basic auth /
    // OAuth) on the `/console/api/projects` discovery fetch so a reverse proxy
    // enforcing basic auth doesn't 401 hub discovery.
    // REST credentials for the discovery target resolve through the same
    // token gate as every other engine REST call (NANO_REST_TOKEN / same-origin
    // agentic fallback); `token` stays solely the WS channel identity. SDK
    // credentials are only forwarded same-origin (targetUrl gate).
    // Issue #463: same credential precedence as the WS legs (incl. NANOBPM_API_TOKEN).
    const authedFetch = withEngineAuthFetch(fetchImpl, {
      authHeaders: () => resolveEngineRestAuthHeaders({ camunda, authHeaders, env: process.env, targetUrl: base }),
    });
    const res = await authedFetch(`${base}/console/api/projects`, { signal: controller.signal });
    if (!res || !res.ok) return [];
    projects = await res.json();
  } catch {
    return [];
  } finally {
    clearTimeout(timer);
  }
  const apps = normalizeProjectApps(projects);
  if (apps.length === 0) return [];
  // (B) Prefer a routable address over a link-local one and race families
  // (Happy-Eyeballs, #133): resolve the engine host to ordered candidate
  // addresses (routable first) so a fast IPv4/global address wins over a slow
  // `fe80::` link-local one that Node's default dns.lookup may return first. Each
  // surviving hub carries the WINNING host so the caller (and the real channel
  // connect) reuse that fast, routable address rather than re-resolving to the
  // slow link-local path.
  const candidates = await resolveProbeCandidates(probeHost, { lookupImpl });
  // Issue #365: the tunnel leg rides the ENGINE's own origin, so it carries the
  // engine auth (profile Basic / OAuth) via the same resolver + same-origin gate
  // as the REST path. Resolved against the engine URL (not a resolved IP
  // candidate) so the gate compares real origins. The direct leg targets a
  // different port (another origin) and gets none.
  // Bounded by `probeTimeoutMs` (a stalled OAuth/profile lookup must never block
  // discovery — and so worker startup); on expiry probe without headers.
  const wsHeadersFor = (u) => {
    let timer;
    return Promise.race([
      resolveAgenticWsAuthHeaders(u, { camunda, authHeaders }),
      new Promise((r) => { timer = setTimeout(() => r(undefined), probeTimeoutMs); }),
    ]).finally(() => clearTimeout(timer));
  };
  const settled = await Promise.all(apps.map(async (app) => {
    try {
      // Tunnel-first (#97): confirm the channel over the console app-view WS
      // tunnel on the ENGINE port — the same host:port the projects read just
      // used — so the app's direct port need not be reachable. A pre-#1054
      // engine 501s the upgrade and the probe fails; we then fall back to the
      // app's direct port (unchanged #96 path).
      const tunnelPath = `/console/app-view/${encodeURIComponent(app.project)}`;
      const tunnelHeaders = await wsHeadersFor(`${engineScheme}//${engineUrl.host}${tunnelPath}/agentic`);
      const tunnelHost = await raceProbeCandidates(enginePort, {
        hosts: candidates,
        token,
        ...(tunnelHeaders ? { headers: tunnelHeaders } : {}),
        timeoutMs: probeTimeoutMs,
        wsProbe,
        pathPrefix: `/console/app-view/${encodeURIComponent(app.project)}`,
        // The tunnel rides the engine's own port, so match its TLS: an
        // `https://` engine base upgrades over `wss://`, not `ws://` (else the
        // tunnel probe spuriously fails and we drop to the direct port).
        secure: engineScheme === 'https:',
      });
      if (tunnelHost) {
        return { ...app, host: tunnelHost, via: 'tunnel', enginePort, scheme: engineScheme, engineHost: host };
      }
      // Say WHY the tunnel failed when it was an auth rejection (issue #365), so
      // the advisory doesn't misreport an authed engine as "not discoverable".
      if (diagnostics && typeof diagnostics === 'object' && !diagnostics.authRejected) {
        const status = await probeAgenticAuthStatus(
          `${base}${tunnelPath}/agentic?token=${encodeURIComponent(token)}`,
          { fetchImpl, headers: tunnelHeaders, timeoutMs: probeTimeoutMs },
        );
        if (status) diagnostics.authRejected = { status, project: app.project, sentAuth: !!tunnelHeaders };
      }
      const directHost = await raceProbeCandidates(app.port, {
        hosts: candidates,
        token,
        timeoutMs: probeTimeoutMs,
        wsProbe,
      });
      return directHost ? { ...app, host: directHost, via: 'direct' } : null;
    } catch {
      return null;
    }
  }));
  return settled.filter(Boolean);
}

/**
 * Resolve the final agentic-channel target for a worker, running zero-config hub
 * auto-discovery when no explicit target is configured (#75). Layered on top of
 * {@link resolveAgenticConfig}:
 *
 *   - `{ status: 'off' }` — visibility disabled (off-switch) or SECURE mode
 *     half-configured. No discovery attempted.
 *   - `{ status: 'connect', config }` — a target to connect to. Either the
 *     explicit `NANO_AGENTIC_URL`/`agenticUrl` verbatim (no discovery), or the
 *     single discovered app: the console app-view WS tunnel on the engine port
 *     (`<engineHost>:<enginePort>/console/app-view/<project>/agentic`, `via:'tunnel'`,
 *     #97) when available, else the direct app port
 *     (`ws://<engineHost>:<appPort>/agentic`, `via:'direct'`, #96) — loopback for a
 *     local engine, the engine's LAN host for a remote one.
 *   - `{ status: 'ambiguous', message, candidates }` — two+ apps expose a
 *     channel. Hard stop for the worker: it must not silently pick one.
 *   - `{ status: 'advisory', message }` — nothing discoverable (zero matches,
 *     no projects API / not a nano engine, or discovery error/timeout). The
 *     worker continues doing real work with no channel.
 *
 * (C) When a `cache` Map is supplied, a successfully-resolved hub URL is
 * remembered against the engine base URL, and a later discovery that comes up
 * empty for that same engine reuses the cached known-good hub instead of dropping
 * to `advisory` — so a brief blip doesn't strip visibility from an
 * already-connected worker (#133).
 *
 * @param {{ camunda?: object, fetchImpl?: Function, wsProbe?: Function, lookupImpl?: Function, cache?: Map, timeoutMs?: number }} [opts]
 * @returns {Promise<{ status: string, config?: object, message?: string, candidates?: Array }>}
 */
async function resolveAgenticTarget({ camunda, cache, ...opts } = {}) {
  const base = resolveAgenticConfig(camunda);
  if (!base) return { status: 'off' };
  // Explicit target wins verbatim and skips discovery entirely.
  if (base.explicitUrl) return { status: 'connect', config: base };

  const diagnostics = {};
  const hubs = await discoverAgenticHubs(base.url, { token: base.token, camunda, diagnostics, ...opts });

  // The host to suggest in operator-facing messages: the engine's own host
  // (bracketed if an IPv6 literal, so the suggested URL authority is valid), so a
  // remote-engine advisory names the reachable LAN host rather than 127.0.0.1.
  let suggestHost = '127.0.0.1';
  try {
    const h = new URL(base.url).hostname;
    suggestHost = wsHostPart(isLoopbackHost(h) ? '127.0.0.1' : h);
  } catch { /* keep the loopback default */ }

  if (hubs.length === 1) {
    const { project, port, host, via, enginePort, scheme, engineHost } = hubs[0];
    // A tunnel hub rides the console app-view WS bridge on the engine's own port
    // (#97): `<scheme>//<engineHost>:<enginePort>/console/app-view/<project>`, to
    // which `buildAgenticUrl` appends `/agentic`. A direct hub keeps the #96
    // `http://<host>:<appPort>` form. `discovered.port` stays the app's advertised
    // port either way (the hub identity); the local `via` records the route taken.
    const url = via === 'tunnel'
      ? `${scheme}//${wsHostPart(host)}:${enginePort}/console/app-view/${encodeURIComponent(project)}`
      : `http://${wsHostPart(host)}:${port}`;
    // The routed URL uses the winning resolved address; `authUrl` keeps the
    // engine's trusted hostname for the credential same-origin gate (#365).
    const authUrl = via === 'tunnel' && engineHost
      ? `${scheme}//${wsHostPart(engineHost)}:${enginePort}/console/app-view/${encodeURIComponent(project)}`
      : undefined;
    const config = {
      ...base,
      url,
      ...(authUrl ? { authUrl } : {}),
      discovered: { project, port, host },
    };
    // Cache the known-good hub so a later blip self-heals from cache (#133-C).
    if (cache && typeof cache.set === 'function') cache.set(base.url, config);
    return { status: 'connect', config };
  }
  if (hubs.length > 1) {
    const list = hubs.map((h) => `${h.project} → :${h.port}`).join(', ');
    return {
      status: 'ambiguous',
      candidates: hubs,
      message: `multiple embedded apps expose an agentic channel (${list}); refusing to guess. `
        + `Disambiguate by setting NANO_AGENTIC_URL=http://${suggestHost}:<port> (or persisted agenticUrl) to the one you want.`,
    };
  }
  // Zero matches: reuse a cached known-good hub for this engine if we have one, so
  // a transient discovery miss doesn't drop an already-known-good worker to
  // advisory (#133-C).
  if (cache && typeof cache.get === 'function') {
    const cached = cache.get(base.url);
    if (cached) return { status: 'connect', config: { ...cached, fromCache: true } };
  }
  if (diagnostics.authRejected) {
    const { status, project, sentAuth } = diagnostics.authRejected;
    return {
      status: 'advisory',
      authRejected: status,
      message: `agentic visibility at ${base.url} was rejected with HTTP ${status} on the `
        + `console app-view channel for project ${project} (the projects API answered) — `
        + (sentAuth
          ? 'the engine refused the configured engine credentials; check NANO_REST_TOKEN (it takes precedence when set) or the c8ctl profile auth (e.g. CAMUNDA_AUTH_STRATEGY / basic credentials). '
          : 'no engine credentials were sent; configure the c8ctl profile auth (e.g. CAMUNDA_AUTH_STRATEGY=BASIC) for this engine. ')
        + 'Continuing without it.',
    };
  }
  return {
    status: 'advisory',
    message: `agentic visibility was not discoverable at ${base.url} — the embedded app port could `
      + 'not be found (not a nano engine, or its console projects API is absent). Set '
      + `NANO_AGENTIC_URL=http://${suggestHost}:<appUi.port> to enable the visibility channel. Continuing without it.`,
  };
}

// Worker-side liveness watchdog defaults (jwulf/c8ctl-plugin-nano#144). A
// previously-connected agentic channel that has been `disconnected` for longer
// than the stale threshold — because the client lib's own reconnect never
// brought it back (e.g. a half-open drop after a server restart/crash/partition,
// or a reconnect that keeps failing) — is force-healed: the wedged channel is
// torn down and full discovery + reopen is re-armed, instead of trusting the
// client lib alone. Overridable via NANO_AGENTIC_STALE_MS / NANO_AGENTIC_WATCHDOG_MS.
const DEFAULT_AGENTIC_STALE_MS = 60_000;
const DEFAULT_AGENTIC_WATCHDOG_INTERVAL_MS = 15_000;
// #147 presence-keyed staleness. #144's stale trigger keys on a SUSTAINED socket
// drop (`disconnectedSince` ages past the threshold). On a lossy WiFi/NAT link
// that drops `1006` repeatedly, the client lib reconnects and re-announces, but
// each brief reconnect clears the drop clock — so the sustained-drop trigger
// never fires even though presence never actually re-lands on the hub (the
// worker stays absent from the Workers view). The presence-keyed trigger closes
// that gap: a connection only counts as "presence confirmed" once it HOLDS for
// the grace window, so a reconnect that immediately re-drops cannot mask an
// unrecovered presence. When presence has not been confirmed within the stale
// threshold — regardless of transient reconnect flapping — the watchdog forces a
// full re-discovery + reopen. Overridable via NANO_AGENTIC_PRESENCE_STALE_MS /
// NANO_AGENTIC_PRESENCE_GRACE_MS.
const DEFAULT_AGENTIC_PRESENCE_STALE_MS = DEFAULT_AGENTIC_STALE_MS;
const DEFAULT_AGENTIC_PRESENCE_GRACE_MS = 5_000;

/**
 * Decide whether a worker's agentic channel is *stale* — i.e. it once connected,
 * is no longer connected, and has stayed down past `staleAfterMs`. Pure so the
 * watchdog's trigger condition is unit-testable without timers or sockets. A
 * channel that never opened (`everConnected() === false`) is NOT stale — it is
 * still doing its first connect, which the initial open / cold-start self-heal
 * owns. `disconnectedSince` is null whenever the channel is up (or never went
 * down), which also reads as not-stale.
 *
 * @param {{
 *   connected: () => boolean,
 *   everConnected: () => boolean,
 *   disconnectedSince: () => (number|null),
 *   now?: () => number,
 *   staleAfterMs?: number,
 * }} opts
 * @returns {boolean}
 */
function agenticChannelIsStale({
  connected,
  everConnected,
  disconnectedSince,
  now = () => Date.now(),
  staleAfterMs = DEFAULT_AGENTIC_STALE_MS,
}) {
  if (typeof connected !== 'function' || typeof everConnected !== 'function') return false;
  if (!everConnected()) return false; // never opened → the initial connect owns it
  if (connected()) return false; // healthy
  const since = typeof disconnectedSince === 'function' ? disconnectedSince() : null;
  if (since == null) return false; // no recorded drop → nothing to heal
  return now() - since >= staleAfterMs;
}

/**
 * Decide whether a worker's agentic channel is *presence-stale* (#147) — i.e. it
 * once connected but its presence has NOT been re-confirmed on the hub within
 * `staleAfterMs`, even though the socket may be intermittently reconnecting. This
 * is the churn counterpart to {@link agenticChannelIsStale}: on a lossy link the
 * client lib reconnects and re-announces after every `1006`, which keeps clearing
 * the sustained-drop clock, so the socket-keyed trigger never fires — yet
 * presence never actually lands. `presenceHealthySince` is the epoch-ms of the
 * last time the channel was observed *stably* connected long enough for presence
 * to be considered landed. The first open seeds it immediately (that open drains
 * the buffered REGISTER, so presence lands with it); thereafter it advances only
 * once a connection has *held* past a grace window (via `onPresenceHealthy`), so a
 * reconnect that immediately re-drops does not count. Pure so the trigger is
 * unit-testable
 * without timers or sockets. A channel that never opened is not presence-stale
 * (the initial connect owns it); a null `presenceHealthySince` (never confirmed,
 * or reset by a heal) also reads as not-stale so a fresh open is given its grace.
 *
 * @param {{
 *   everConnected: () => boolean,
 *   presenceHealthySince?: () => (number|null),
 *   now?: () => number,
 *   staleAfterMs?: number,
 * }} opts
 * @returns {boolean}
 */
function agenticPresenceIsStale({
  everConnected,
  presenceHealthySince,
  now = () => Date.now(),
  staleAfterMs = DEFAULT_AGENTIC_PRESENCE_STALE_MS,
}) {
  if (typeof everConnected !== 'function') return false;
  if (!everConnected()) return false; // never opened → the initial connect owns it
  const since = typeof presenceHealthySince === 'function' ? presenceHealthySince() : null;
  if (since == null) return false; // never confirmed / freshly reset → give the open its grace
  return now() - since >= staleAfterMs;
}

/**
 * Equal-jitter backoff (#147). Given a base backoff `baseMs`, keep half of it and
 * randomise the other half: `baseMs/2 + rand()*baseMs/2`. A fleet of workers that
 * all dropped on the same lossy link would otherwise reconnect in lockstep (the
 * client lib's exponential backoff is deterministic), re-congesting the link and
 * re-triggering the `1006` drops that stranded them. Spreading the reconnect
 * attempts bounds that thundering-herd churn while preserving the exponential
 * growth of the underlying policy. Pure (`rand` injectable) so it is testable.
 *
 * @param {number} baseMs the deterministic backoff the client lib computed
 * @param {{ rand?: () => number }} [opts]
 * @returns {number} the jittered delay in ms (0 when baseMs is non-positive)
 */
function jitteredDelay(baseMs, { rand = Math.random } = {}) {
  const b = Number.isFinite(baseMs) && baseMs > 0 ? baseMs : 0;
  if (b === 0) return 0;
  const half = b / 2;
  return Math.round(half + rand() * half);
}

/**
 * Build a reconnect `schedule` function that applies {@link jitteredDelay} to the
 * backoff the client lib passes, so the worker's reconnect attempts on a lossy
 * link are de-synchronised (#147). Drops straight into `createWorkChannel`'s
 * injectable `schedule` seam; the timer is injectable for tests.
 *
 * @param {{ rand?: () => number, timer?: (fn: () => void, ms: number) => any }} [opts]
 * @returns {(fn: () => void, ms: number) => void}
 */
function makeJitteredReconnectSchedule({ rand = Math.random, timer = setTimeout } = {}) {
  return (fn, ms) => { timer(fn, jitteredDelay(ms, { rand })); };
}

/**
 * Start the worker-side agentic-channel liveness watchdog (#144). On a fixed
 * interval it asks {@link agenticChannelIsStale} whether the channel dropped and
 * never recovered within the threshold; when it has, it fires `onStale()` (which
 * tears the wedged channel down and re-runs discovery + reopen). It fires
 * `onStale` **exactly once per stale episode** — a per-episode latch is re-armed
 * only when the channel is next observed healthy (or gone), or when a heal
 * throws (a failed recovery retries on the next tick), so a persistent stale
 * condition with a successful heal does not retrigger the heal on every tick. Re-entrancy is
 * guarded so a slow heal never overlaps a later tick. Timers, clock, and the
 * channel accessors are injectable so this is unit-testable without real waits.
 * Returns a `{ stop, tick }` handle — `stop()` clears the timer AND latches the
 * watchdog stopped so any tick already scheduled or in flight around shutdown
 * becomes a no-op before it can reach `onStale` (shutdown relies on this to
 * prevent a stale-channel resurrection mid-teardown), and `tick()` runs a single
 * check (tests drive it directly).
 *
 * #147 adds a second, presence-keyed trigger alongside the #144 sustained-drop
 * one: each tick, a channel observed *stably* connected (connected for at least
 * `presenceGraceMs` since `connectedSince()`) advances the presence-health clock
 * via `onPresenceHealthy()`; when presence has not been confirmed within
 * `presenceStaleAfterMs` — even while the socket flaps `1006` reconnects — the
 * watchdog heals just as it does for a sustained drop. The presence accessors are
 * optional: omitting them leaves the #147 trigger inert, so the #144 behaviour is
 * unchanged.
 *
 * @param {{
 *   getChannel: () => (import('./work-channel.mjs').WorkChannel | null),
 *   disconnectedSince: () => (number|null),
 *   connectedSince?: () => (number|null),
 *   presenceHealthySince?: () => (number|null),
 *   onPresenceHealthy?: () => void,
 *   presenceGraceMs?: number,
 *   presenceStaleAfterMs?: number,
 *   onStale: () => (void|Promise<void>),
 *   staleAfterMs?: number,
 *   intervalMs?: number,
 *   now?: () => number,
 *   setIntervalFn?: typeof setInterval,
 *   clearIntervalFn?: typeof clearInterval,
 *   logger?: object|null,
 * }} opts
 * @returns {{ stop: () => void, tick: () => Promise<void> }}
 */
function startAgenticChannelWatchdog({
  getChannel,
  disconnectedSince,
  onStale,
  connectedSince = null,
  presenceHealthySince = null,
  onPresenceHealthy = null,
  presenceGraceMs = DEFAULT_AGENTIC_PRESENCE_GRACE_MS,
  presenceStaleAfterMs = DEFAULT_AGENTIC_PRESENCE_STALE_MS,
  staleAfterMs = DEFAULT_AGENTIC_STALE_MS,
  intervalMs = DEFAULT_AGENTIC_WATCHDOG_INTERVAL_MS,
  now = () => Date.now(),
  setIntervalFn = setInterval,
  clearIntervalFn = clearInterval,
  logger = null,
} = {}) {
  let healing = false;
  // Set once `stop()` runs so any tick already scheduled/in flight around
  // shutdown becomes a no-op and can never re-open the channel mid-teardown
  // (shutdown relies on `stop()` to prevent a stale-channel resurrection).
  let stopped = false;
  // Per-episode latch: fire `onStale` exactly once when a connected channel goes
  // stale, and don't fire again until it recovers (a fresh episode). Without this
  // the helper would re-heal on every tick whenever `onStale` does not itself
  // clear the staleness signal, causing repeated teardown/re-discovery attempts.
  let firedForEpisode = false;
  const tick = async () => {
    if (stopped || healing) return; // shutting down, or a heal is in flight — don't stack a second re-discovery
    const ch = typeof getChannel === 'function' ? getChannel() : null;
    // #147: advance the presence-health clock when the channel is observed
    // STABLY connected (held for the grace window). A churny link that reconnects
    // but immediately re-drops never accrues the grace, so its health clock ages
    // out and the presence-keyed trigger below fires — unlike the sustained-drop
    // trigger, which the churn keeps resetting. Inert unless the accessors are wired.
    if (ch && typeof onPresenceHealthy === 'function' && typeof connectedSince === 'function') {
      try {
        const cs = connectedSince();
        if (ch.connected() && cs != null && now() - cs >= presenceGraceMs) onPresenceHealthy();
      } catch { /* best effort — never let a health probe break the tick */ }
    }
    // The channel is stale when EITHER trigger fires: #144's sustained socket
    // drop, or #147's presence-not-confirmed-despite-reconnect-churn.
    const stale = !!ch && (
      agenticChannelIsStale({
        connected: () => ch.connected(),
        everConnected: () => ch.everConnected(),
        disconnectedSince,
        now,
        staleAfterMs,
      })
      || agenticPresenceIsStale({
        everConnected: () => ch.everConnected(),
        presenceHealthySince,
        now,
        staleAfterMs: presenceStaleAfterMs,
      })
    );
    // No channel object → the initial open or the cold-start self-heal loop owns
    // recovery; the watchdog only guards a channel that HAS connected and stalled.
    // A missing or non-stale (healthy / recovered / still-connecting) channel also
    // ends any current stale episode, so re-arm the latch for the next one.
    if (!stale) {
      firedForEpisode = false;
      return;
    }
    if (firedForEpisode) return; // already fired once for this stale episode
    healing = true;
    firedForEpisode = true;
    try {
      if (stopped) return; // shutdown raced us between the checks — do not heal
      const since = typeof disconnectedSince === 'function' ? disconnectedSince() : null;
      // During reconnect churn `disconnectedSince` can be null (no sustained drop)
      // or reset by the latest blip, so it under-reports the real staleness. Fall
      // back to the presence-health clock — the signal we actually acted on — so
      // the logged age reflects how long presence has genuinely been unconfirmed.
      const staleSince = since != null
        ? since
        : (typeof presenceHealthySince === 'function' ? presenceHealthySince() : null);
      const downFor = staleSince != null ? Math.round((now() - staleSince) / 1000) : '?';
      logger?.warn?.(`  agentic channel: presence not confirmed within threshold (down ${downFor}s / reconnect churn) — forcing re-discovery (the client lib did not self-heal; likely a lossy-link 1006 churn or half-open drop).`);
      await onStale?.();
    } catch (err) {
      firedForEpisode = false; // heal failed → re-arm so a later tick retries this episode
      logger?.debug?.(`agentic watchdog heal failed: ${err?.message || err}`);
    } finally {
      healing = false;
    }
  };
  const timer = setIntervalFn(() => { tick().catch(() => {}); }, intervalMs);
  if (timer && typeof timer.unref === 'function') timer.unref();
  return { stop: () => { stopped = true; try { clearIntervalFn(timer); } catch { /* best effort */ } }, tick };
}

/**
 * Collapse an agentic disconnect/failure detail into the single short string the
 * marker's `agentic.message` field carries (#99 contract). Accepts the close
 * `info` the work channel's onDisconnect passes (transport-dependent shape, e.g.
 * `{ code, reason, local }`), a thrown Error, or a bare string.
 * @param {unknown} x diagnostic input (close info, Error, or string)
 * @returns {string|null} a human-readable reason, or null when nothing useful
 */
function normalizeAgenticMessage(x) {
  // Collapse an agentic disconnect/failure detail into the single short string
  // the marker's `agentic.message` field carries (#99 contract). Accepts the
  // close `info` the work channel's onDisconnect passes (transport-dependent
  // shape, e.g. `{ code, reason, local }`), a thrown Error, or a bare string,
  // and returns a human-readable reason or null when there is nothing useful.
  if (x == null) return null;
  if (typeof x === 'string') return x.trim() || null;
  if (x instanceof Error) return x.message ? String(x.message) : String(x);
  if (typeof x === 'object') {
    const reason = typeof x.reason === 'string' ? x.reason.trim() : '';
    const code = x.code != null && x.code !== '' ? String(x.code) : '';
    if (reason && code) return `${reason} (code ${code})`;
    if (reason) return reason;
    if (code) return `close code ${code}`;
    if (x.message) return String(x.message);
    if (x.local === true) return 'closed locally';
    if (x.local === false) return 'connection dropped';
    return null;
  }
  return String(x);
}

/**
 * Map a resolved `resolveAgenticTarget` result to the INITIAL agentic-channel
 * state persisted on the supervisor activity marker (#99). Pure so the marker
 * producer's state transitions are unit-testable without a live broker/SDK
 * client — a regression here would leave every supervised worker stuck at
 * `?`/`starting`, which the reader/renderer tests can't catch. `connected`/
 * `disconnected` are layered on top of this base by the channel lifecycle
 * (a `{ ...state, status }` merge). The `ambiguous` status is a hard-stop
 * handled by the caller (never reaches the marker), so it degrades to `off`
 * here. `safeUrl` mirrors the caller's defensive display-URL builder.
 * @param {{ status?: string, config?: any, message?: string }} target
 * @param {(u: string) => (string|null)} [safeUrl]
 */
function agenticStateForTarget(target, safeUrl = (u) => u) {
  switch (target?.status) {
    case 'connect': {
      const cfg = target.config || {};
      return {
        status: 'connecting',
        mode: cfg.secure ? 'secure' : 'local',
        url: safeUrl(cfg.url),
        discovered: cfg.discovered || null,
      };
    }
    case 'advisory':
      // Retain the discovery diagnostic so the supervisor can distinguish a
      // missing projects API, a timeout, or a non-Nano endpoint (#99).
      return { status: 'advisory', message: target.message || null };
    case 'off':
    default:
      return { status: 'off' };
  }
}

/**
 * Build the supervisor activity-marker payload the worker atomically writes for
 * `supervisor status`. Pure so the producer's field set is unit-testable without
 * spawning a worker: the reader/renderer tests exercise a hand-written marker and
 * `agenticStateForTarget` in isolation, so a regression that dropped `engine` or
 * `agentic` from THIS payload — leaving every supervised worker's Engine/Agentic
 * column stuck at `?` — would otherwise slip through. `jobs` is the live active-job
 * list; `busy` is derived so callers can't desync it from `jobs`.
 *
 * `busy` counts only ACTIVELY-RUNNING jobs, never a `settlementPending` ghost
 * (#254): a job whose fenced settle failed (activation ownership lost around
 * `completeJob`/`failJob`, so the engine may still project it `CREATED`) is no
 * longer running here, so it rides the marker as a flagged, observational entry
 * without making an idle worker look busy or inflating the drain's in-flight count.
 * @param {{ pid:number, updatedAt:number, jobs:Array<{key:string,type:string,since:number,settlementPending?:boolean}>, engine:(string|null), agentic:object, readyAt:(number|null), ghAuth:(object|null), watchdogPid:(number|null|undefined), signalReadyAt?:(number|null) }} fields
 */
function buildActivityPayload({ pid, updatedAt, jobs, engine, agentic, readyAt, ghAuth, watchdogPid, signalReadyAt, drainIdleAt, jobTypeCount, version, drainStartedAt, blocked }) {
  const jobList = Array.isArray(jobs) ? jobs : [];
  return {
    pid,
    // #467: { reason, sinceMs } while the secret preflight holds the activation
    // loop shut (a required secret is unresolvable); null otherwise.
    blocked: blocked && blocked.blocked ? { reason: String(blocked.reason || ''), sinceMs: Number.isFinite(blocked.sinceMs) ? blocked.sinceMs : null } : null,
    updatedAt,
    busy: jobList.some((j) => j && !j.settlementPending),
    jobs: jobList,
    engine: engine ?? null,
    agentic,
    // When the worker's activation loop has started (it has imported, built its
    // SDK client and begun leasing), the producer stamps this; null until then.
    // The supervisor's rolling reload gates on it (a spawn/PID is not readiness).
    readyAt: readyAt ?? null,
    // #309 review: stamped once this worker's SIGUSR2 handler is INSTALLED —
    // independent of leasing readiness (`readyAt` needs a nonempty poll set, so
    // a healthy `--auto` worker with no deployed types never stamps it). The
    // daemon-upgrade handoff gates its retarget SIGUSR2 on THIS, not readyAt.
    signalReadyAt: signalReadyAt ?? null,
    // #339 review: stamped only while DRAINING with no local in-flight job — the
    // worker's explicit idle acknowledgement the daemon's wedge escalation requires.
    drainIdleAt: drainIdleAt ?? null,
    // #293: the cached gh auth token's observable identity — { present,
    // fingerprint, scopes, since, ageMs, lastCheckAgoMs }, NEVER the value — so
    // `supervisor status` can show the credential's age/scopes per worker. Null
    // on a worker that has not primed the cache yet (or predates the field).
    ghAuth: ghAuth ?? null,
    // #309: the daemon pid this worker's parent-death watchdog currently guards.
    // A rolling daemon upgrade SIGUSR2s each worker to RETARGET that watchdog at
    // the successor daemon before the old one exits; the old daemon waits
    // (bounded) for this stamp to name the successor — the ack that the worker
    // survives the handoff — so it never exits while a worker would still read
    // the (expected) reparent-to-init as an orphan event and self-reap.
    watchdogPid: Number.isInteger(watchdogPid) ? watchdogPid : null,
    // #340: how many job types this worker is actually polling — the rolling
    // reload counts a replacement ready only when it polls at least one.
    // Omitted (key absent) when unknown, so older readers fall back to readyAt.
    ...(Number.isInteger(jobTypeCount) && jobTypeCount >= 0 ? { jobTypeCount } : {}),
    // #340: the plugin code version this worker process loaded, so `status` can
    // show old-code vs new-code workers during a roll.
    version: typeof version === 'string' && version ? version : null,
    // #340: when this worker began a graceful drain (null while serving).
    drainStartedAt: Number.isFinite(drainStartedAt) ? drainStartedAt : null,
  };
}

/**
 * Enable Happy-Eyeballs (RFC 8305) dual-stack connect for the engine client so a
 * worker whose engine host resolves IPv6-first with an *unreachable* v6 address
 * (macOS mDNS `fe80::` link-local, a stray/misordered AAAA, an IPv6-advertised
 * host) transparently races and falls back to IPv4 — matching `curl`/`fetch` —
 * instead of connecting to the dead address and failing the activation / `--auto`
 * engine read with `fetch failed` / `write EPIPE` / `UND_ERR_CONNECT_TIMEOUT`
 * (jwulf/c8ctl-plugin-nano#139).
 *
 * We set Node's PROCESS-WIDE `net` default rather than an instance option so the
 * fix covers the *class*, not one call site: BOTH transports the worker harness
 * uses inherit it — the `@camunda8` SDK client's `activateJobs` (its undici
 * dispatcher connects via `net`) AND the raw-`fetch` `--auto` reconcile / initial
 * engine reads. Node ≥20 already defaults this on, but older runtimes — and any
 * build where the client's dispatcher inherits a `false` default — leave it off;
 * the reporter's repro shows the failing "SDK default path" is exactly
 * `setDefaultAutoSelectFamily(false)`, and asserting `true` here is what fixes it.
 * The attempt timeout bounds the per-address race so a dead `fe80::` yields to
 * IPv4 quickly (RFC 8305 default of 250ms) instead of stalling the connect.
 *
 * Fail-open and idempotent: a runtime without the API (or any throw) is swallowed
 * so Happy-Eyeballs — an optimisation — can never block a worker from starting.
 *
 * @param {{ net?: object, attemptTimeoutMs?: number }} [opts] injection seam for tests
 * @returns {boolean} true if the net default was (re)asserted to Happy-Eyeballs
 */
function enableEngineHappyEyeballs(opts = {}) {
  try {
    // Destructure INSIDE the try so a non-object arg (e.g. `null`) fails open
    // like any other throw rather than blowing up before the guard.
    const { net = nodeNet, attemptTimeoutMs = 250 } = opts || {};
    if (net && typeof net.setDefaultAutoSelectFamily === 'function') {
      net.setDefaultAutoSelectFamily(true);
      // The attempt timeout is an optional refinement: once the primary family
      // default is asserted the contract is satisfied, so a throw here must not
      // retract our `true`. Swallow it independently.
      try {
        if (typeof net.setDefaultAutoSelectFamilyAttemptTimeout === 'function'
            && Number.isFinite(attemptTimeoutMs) && attemptTimeoutMs > 0) {
          net.setDefaultAutoSelectFamilyAttemptTimeout(attemptTimeoutMs);
        }
      } catch {
        // Fail-open on the optional timeout setter; the family default still holds.
      }
      return true;
    }
  } catch {
    // Fail-open: Happy-Eyeballs is a connectivity optimisation, never a start gate.
  }
  return false;
}

// The Node DNS result-order token that ranks any A (IPv4) record ahead of an
// AAAA (IPv6) one, so a host advertised over mDNS (`*.local`) that answers with
// an unreachable IPv6 link-local `fe80::…` FIRST is still connected over its
// reachable IPv4 A record. Used both process-wide (setDefaultResultOrder) and as
// the `--dns-result-order` value propagated into the forked agent's NODE_OPTIONS.
const DNS_RESULT_ORDER_IPV4_FIRST = 'ipv4first';

/**
 * Prefer IPv4 whenever an A record exists, PROCESS-WIDE, by flipping Node's
 * default DNS result order to `ipv4first` (jwulf/c8ctl-plugin-nano#151). This is
 * the harness-wide *class* fix that complements the engine-client Happy-Eyeballs
 * enabler (#139): Happy-Eyeballs races families but can't help when the *only*
 * answer picked is a single dead address, and it doesn't govern ordering; forcing
 * `ipv4first` makes every `dns.lookup` (and therefore every outbound the worker
 * and any in-process client make — the SDK's `activateJobs`, the raw-`fetch`
 * `--auto` engine reads, agentic discovery) rank the reachable A record ahead of
 * a dead AAAA. Because `dns.lookup` re-resolves per connection (Node keeps no
 * process-wide lookup cache), a *running* worker that started against a bad
 * resolution also heals the moment DNS is corrected — no supervisor restart — as
 * the next long-poll / reconcile re-resolves under the new ordering.
 *
 * Fail-open and idempotent: a runtime without `setDefaultResultOrder` (or any
 * throw) is swallowed so an ordering hint — an optimisation — can never block a
 * worker from starting.
 *
 * @param {{ dns?: object, order?: string }} [opts] injection seam for tests
 * @returns {boolean} true if the default DNS result order was (re)asserted
 */
function preferIpv4Resolution(opts = {}) {
  try {
    // Destructure INSIDE the try so a non-object arg (e.g. `null`) fails open
    // like any other throw rather than blowing up before the guard.
    const { dns = nodeDns, order = DNS_RESULT_ORDER_IPV4_FIRST } = opts || {};
    if (dns && typeof dns.setDefaultResultOrder === 'function') {
      dns.setDefaultResultOrder(order);
      return true;
    }
  } catch {
    // Fail-open: DNS ordering is a connectivity optimisation, never a start gate.
  }
  return false;
}

/**
 * Merge `--dns-result-order=ipv4first` into an existing `NODE_OPTIONS` string so
 * a forked agent child (and any node-based tool it spawns) inherits the same
 * IPv4-first ordering as its parent worker (jwulf/c8ctl-plugin-nano#151) — a
 * `dns.setDefaultResultOrder` call in THIS process can't reach the child, but the
 * child's own Node runtime reads the flag from `NODE_OPTIONS` at startup.
 *
 * Preserves any other options already in `NODE_OPTIONS` (we append, never
 * clobber) and, crucially, RESPECTS an operator who has *explicitly* pinned a
 * `--dns-result-order` (e.g. `verbatim`): we only add ours when none is present,
 * so we harden the default without overriding a deliberate choice.
 *
 * @param {string} [existing] the incoming NODE_OPTIONS value (may be empty)
 * @returns {string} the NODE_OPTIONS value with an ordering flag guaranteed
 */
function ipv4FirstNodeOptions(existing = '') {
  const flag = `--dns-result-order=${DNS_RESULT_ORDER_IPV4_FIRST}`;
  const cur = typeof existing === 'string' ? existing.trim() : '';
  // An explicit operator ordering (any `--dns-result-order=…`) wins untouched.
  if (/--dns-result-order[=\s]/.test(cur)) return cur;
  return cur ? `${cur} ${flag}` : flag;
}

/**
 * Return a shallow copy of an env map whose `NODE_OPTIONS` carries the
 * IPv4-first ordering flag, so the forked harness inherits it (#151). Applied at
 * every harness spawn site (host pipe/PTY/ACP and container) so the ordering
 * follows the agent regardless of transport. Never mutates the input.
 *
 * @param {Record<string,string>} [env] the env map about to be handed to a child
 * @returns {Record<string,string>} a new env map with NODE_OPTIONS hardened
 */
function withIpv4FirstNodeOptions(env) {
  const base = env && typeof env === 'object' ? env : {};
  return { ...base, NODE_OPTIONS: ipv4FirstNodeOptions(base.NODE_OPTIONS) };
}

/**
 * True when THIS process is running under the supervisor's launchd LaunchAgent
 * (the `gui/$UID` service, macOS). Keyed off the inherited `XPC_SERVICE_NAME`.
 * @param {Record<string,string|undefined>} [env]
 */
function isUnderLaunchdSupervisorService(env = process.env) {
  const xpc = env?.XPC_SERVICE_NAME;
  return typeof xpc === 'string' && xpc.startsWith(SUPERVISOR_SERVICE_LABEL_PREFIX);
}

/**
 * True when `address` is a private (RFC1918) or link-local IPv4 — i.e. a *local
 * network* peer, the class macOS 15+ Local Network Privacy gates. Tailscale's
 * CGNAT range (100.64.0.0/10) is deliberately EXCLUDED: it rides the `utun`
 * tunnel, which the OS does not treat as "local network", so it is not blocked
 * and must not trip the heuristic. Loopback and public addresses are excluded.
 * @param {unknown} address
 */
function isPrivateLanIPv4(address) {
  if (typeof address !== 'string') return false;
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(address);
  if (!m) return false;
  const a = Number(m[1]);
  const b = Number(m[2]);
  if (a > 255 || b > 255 || Number(m[3]) > 255 || Number(m[4]) > 255) return false;
  if (a === 10) return true; // 10.0.0.0/8
  if (a === 172 && b >= 16 && b <= 31) return true; // 172.16.0.0/12
  if (a === 192 && b === 168) return true; // 192.168.0.0/16
  if (a === 169 && b === 254) return true; // 169.254.0.0/16 link-local
  return false;
}

// Walk an error and its `.cause` chain (undici wraps the OS-level `code`/`address`
// under `.cause`), returning the first defined value of `field`. Bounded depth so
// a self-referential cause can't loop.
function errorChainField(error, field, maxDepth = 6) {
  let e = error;
  for (let i = 0; i < maxDepth && e && typeof e === 'object'; i++) {
    if (e[field] !== undefined && e[field] !== null) return e[field];
    e = e.cause;
  }
  return undefined;
}

/**
 * Heuristic: does this engine-read / activation failure look like a macOS Local
 * Network Privacy (TCC) block rather than an ordinary connectivity error?
 *
 * On macOS 15 Sequoia / 26 Tahoe the supervisor's `gui/$UID` LaunchAgent is a
 * distinct TCC identity that is NOT granted Local Network access, so every
 * connection to a LAN peer fails `EHOSTUNREACH` (even the raw IPv4 literal) while
 * internet hosts still work — the fleet wedges with `fetch failed` / `0` job
 * types even though an interactive SSH shell reaches the same engine fine. The
 * signature that distinguishes it from the IPv6/mDNS case (#139/#151 — which
 * fails against a dead `fe80::…` but succeeds on IPv4) is: running under the
 * launchd service, `EHOSTUNREACH`, to a *private IPv4* address.
 *
 * Injection seams (`platform`, `env`) keep it unit-testable without a Mac.
 * @param {{ error?: unknown, platform?: string, env?: Record<string,string|undefined> }} [opts]
 */
function isLikelyLocalNetworkTccBlock({ error, platform = osPlatform(), env = process.env } = {}) {
  if (platform !== 'darwin') return false;
  if (!isUnderLaunchdSupervisorService(env)) return false;
  if (errorChainField(error, 'code') !== 'EHOSTUNREACH') return false;
  return isPrivateLanIPv4(errorChainField(error, 'address'));
}

/** Actionable multi-line hint shown when {@link isLikelyLocalNetworkTccBlock}. */
function localNetworkTccHint() {
  return [
    '↳ This looks like macOS Local Network Privacy blocking the supervisor service.',
    '  The gui/$UID LaunchAgent has no Local Network grant, so it cannot reach a LAN',
    '  engine (an interactive SSH/Terminal session can). Common fixes (see the',
    '  README "macOS Local Network Privacy" section for the full list, including',
    '  running the daemon as root):',
    '    • System Settings → Privacy & Security → Local Network → enable Node.js',
    '      (may show as "Node.js Foundation" / "App Background Activity"), then',
    '      `c8ctl nano supervisor stop && c8ctl nano supervisor start`.',
    '    • Route over Tailscale (utun is exempt): point the engine at the tailnet',
    '      address, e.g. NANO_REST_URL=http://<host>.<tailnet>.ts.net:8080',
    '    • Or run in the SSH session (`c8ctl nano supervisor uninstall`) and pin a',
    '      tmux/SSH session so the fleet does not die on logout. Note: over SSH,',
    '      `supervisor start` auto-reparents back under launchd (same block) unless',
    '      you set C8CTL_NANO_NO_LAUNCHD=1 or start from a local Terminal.',
  ].join('\n');
}

/**
 * #222 — setup-phase abort gate. #221 makes the dispatch heartbeat `raceFirst`
 * interrupt the agent on a definitive lease loss, and `runAgentJob` honours that
 * by wiring the forwarded `AbortSignal` to killTree the harness. But `workAgent`
 * does real work BEFORE it reaches `runAgentJob` — prompt/AgentInstance setup,
 * repository provisioning, and `relaySessionFor` (which emits `lifecycle/open`,
 * the first transcript event). None of that setup path observes the signal, so if
 * a lock-loss race wins DURING setup the abandoned run would still create the
 * transcript husk (an empty `lifecycle/open`-only record) and perform repo side
 * effects before an eventually-fenced settle. Call this at each pre-`runAgentJob`
 * stage boundary: when the signal is already aborted it logs once and returns
 * `true` so the caller can skip that stage's side effect and return WITHOUT
 * settling (the lease is lost / the job is being yielded for retry). A missing or
 * never-aborted signal is a no-op (returns `false`), leaving the normal and
 * graceful-drain paths unchanged.
 *
 * @param {AbortSignal|null|undefined} abortSignal the run's interruption signal
 * @param {{ jobType?: string, jobKey?: string|number, stage?: string, logger?: { warn?: (msg: string) => void } }} [ctx]
 * @returns {boolean} true iff the run was aborted during setup and must stop
 */
function checkSetupAbort(abortSignal, { jobType, jobKey, stage, logger } = {}) {
  if (!abortSignal || abortSignal.aborted !== true) return false;
  // The invariant that holds at EVERY stage is the same: we stop and DO NOT settle,
  // so the job is yielded for retry. What has already happened by this point is NOT
  // the same across stages, though — the earlier "no repo side effects / no transcript
  // husk" wording was inaccurate at `agent-instance` (an instance may have minted, then
  // discarded here) and especially at `repo-provisioning`/`relay-open` (the throwaway
  // clone + config + branch setup may already exist). Describe only what is TRUE for
  // this stage so operators investigating a cleaned-up but partially-provisioned run
  // are not misled (issue #222).
  const sideEffectNote = stage === 'prompt'
    ? 'stopping before any side effect (no transcript, no repo work, no settle)'
    : stage === 'agent-instance'
      ? 'any AgentInstance minted this run is discarded (no COMPLETED update); stopping without a settle'
      : stage === 'repo-provisioning' || stage === 'relay-open'
        ? 'any partially-provisioned throwaway workspace is removed best-effort on the way out (a failed removal is left for the age-gated reaper; the entry gate may have created none yet) and no transcript is completed; stopping without a settle'
        : 'stopping without a settle';
  logger?.warn?.(`[${jobType}] job ${jobKey} aborted during setup (${stage}) — lease loss/force-stop won the race; ${sideEffectNote} (the job is being yielded for retry).`);
  return true;
}

/**
 * work — turn a hire profile into live Nano job workers (one per job-type in
 * the rank×capability matrix) and poll for work in the foreground until Ctrl-C.
 * Uses the c8ctl-provided SDK client (globalThis.c8ctl.createClient()).
 */
async function workAgent(req, flags, ctx) {
  // Issue #323 (review): the timestamp flag is module-global, so a worker that
  // returns or throws would otherwise leave it enabled and leak timestamps into
  // a LATER text-mode command in a reused host process (the JSON-mode guard in
  // getLogger only covers text→JSON, not text→text). Save the prior flag and
  // restore it in a `finally` around the whole worker lifecycle below.
  const prevWorkerLogTimestamps = workerLogTimestamps;
  try {
  syncWorkerLogTimestamps();
  const logger = getLogger();
  { const w = agentRunsWhitespaceWarning(); if (w) logger.warn(w); }
  // The hire to run always comes from the positional profile. `--name` no longer
  // selects the hire (that was a footgun: `work reviewer --name coder` silently
  // ran `coder`); it now names THIS worker instance (see `workerName` below).
  const name = req.positional[0];

  if (!name) {
    const hires = readHires();
    const names = Object.keys(hires).sort();
    logger.error('Usage: c8ctl nano work <profileName>');
    if (names.length > 0) logger.info(`Profiles: ${names.join(', ')}`);
    else logger.info('No hires yet. Create one with: c8ctl nano hire');
    process.exit(1);
  }

  const stored = readHires()[name];
  if (!stored) {
    exitConfigError(logger, `No hire named "${name}". List profiles with: c8ctl nano hire --list`);
  }
  const normalized = normalizeStoredProfile(name, stored);
  if (normalized.error) {
    exitConfigError(logger, `Cannot work "${name}": ${normalized.error}. Re-create it with: c8ctl nano hire`);
  }
  const profile = normalized.profile;

  // This worker's identity, surfaced to the broker as the `workerName` on every
  // activateJobs call (`‹workerName›:‹jobType›`). An explicit `--name` wins;
  // otherwise auto-generate `‹host›-‹profile›-‹random›` so two workers of the
  // same profile (e.g. launched by the supervisor) stay distinct at the broker
  // and in logs. A blank/whitespace `--name` falls back to auto (mirrors the
  // supervisor path); a non-blank one must be a safe worker-name token.
  const explicitName = flags?.name ? String(flags.name).trim() : '';
  if (explicitName !== '' && !isValidWorkerName(explicitName)) {
    exitConfigError(logger, `Invalid --name "${flags.name}": use only letters, digits, and . _ -`);
  }
  const workerName = explicitName !== '' ? explicitName : autoWorkerName(name);
  // #340 review: the in-process registry + agentic identity (ownership/presence/
  // transcript/steer instance). A rolling-reload SURGE runs a replacement
  // alongside the old child under the SAME `--name`, so the daemon hands an
  // overlapping incarnation a distinct NANO_WORKER_INCARNATION; without it the
  // old child's teardown deregister would remove the replacement's cockpit
  // presence. The stable supervisor row id (`workerName`) is unchanged.
  const agenticInstance = agenticInstanceName(workerName, process.env.NANO_WORKER_INCARNATION);

  if (!globalThis.c8ctl || typeof globalThis.c8ctl.createClient !== 'function') {
    logger.error('work requires the c8ctl runtime (createClient). Run it via the c8ctl CLI.');
    process.exit(1);
  }

  // Static env for the harness: the profile's persisted env, extended/overridden
  // by any work-time `--env NAME=VALUE` (repeatable). These carry harness startup
  // config such as permission toggles (e.g. a coder CLI started with tools enabled).
  const { env: workEnv, errors: workEnvErrors } = parseEnvPairs(flags?.env);
  if (workEnvErrors.length > 0) {
    exitConfigError(logger, workEnvErrors.join('; '));
  }
  const profileEnv = { ...profile.env, ...workEnv };

  // Structured command-line switches: the profile's persisted `--arg`s, extended
  // by any work-time `--arg` (appended). Lets an operator add switches (e.g.
  // `--allow-all`) at dispatch time without re-hiring. A value-less `--arg`
  // (bare flag, boolean `true`) is malformed — reject it rather than drop it.
  if (hasValuelessArg(flags?.arg)) {
    logger.error('--arg requires a value (e.g. --arg "--allow-all").');
    process.exit(1);
  }
  const effectiveArgs = [...profile.args, ...normalizeArgList(flags?.arg)];

  const intFlag = (v, dflt) => {
    const n = Number.parseInt(String(v ?? ''), 10);
    return Number.isFinite(n) && n > 0 ? n : dflt;
  };
  // One job per worker, hard-wired (there is deliberately no --max-parallel
  // flag): an agent harness holds a PTY + a git workspace for the whole life of
  // a job, so a worker must never lease a second job concurrently. Issue #172:
  // this is now enforced by registering this worker with capacity 1 in the
  // single-owner runtime's shared registry (one worker, capacity 1, across all
  // job types) — retiring the process-wide capacity-1 single-flight the per-type
  // SDK pollers needed. Race-free slot accounting lives in the runtime registry.
  // The broker job-activation lock is NOT hardcoded up front. A fixed timeout is
  // impossible to size for an agent: too short reclaims a still-working job (a
  // second agent starts + the stale complete/fail is rejected 409), too long
  // strands a dead worker's job. Instead the runtime's dispatch lifecycle keeps
  // the lock a bounded `recovery-window` ahead of *now* while the harness runs
  // (extend-winner-before-start + a Schedule heartbeat in dispatch.ts), so long
  // runs never lose their lock, and a dead/killed worker's job is reclaimed
  // within one window. Liveness is enforced by `idle-timeout` (max silence before
  // the harness is killed as wedged), so the lock is held only while the agent is
  // alive AND producing output.
  const recoveryWindowMs = intFlag(flags?.['recovery-window'], 5 * 60_000);
  const idleTimeoutMs = intFlag(flags?.['idle-timeout'], 5 * 60_000);
  // `--job-timeout` is now an OPTIONAL absolute hard cap on total harness runtime
  // (0/absent = unlimited), for operators who still want a ceiling regardless of
  // output. It no longer governs the broker lock. intFlag floors non-positive to
  // the default, so 0/absent both mean "no cap".
  const hardCapMs = intFlag(flags?.['job-timeout'], 0);
  // Refresh the lock well before it lapses: to `recovery-window` every ~1/3 of it,
  // so a couple of missed beats (a slow extend RPC) don't drop the job, while a
  // true stop (exit / idle-kill / hard cap) still reclaims within one window.
  // Floored at 5s so a tiny window can't spin the extender.
  // Refresh interval: ~1/3 of the window so we always renew comfortably before it
  // lapses, floored at 5s (avoid hammering the gateway) and capped strictly below
  // the window so even a tiny recovery window still renews before it expires.
  const lockExtendIntervalMs = Math.min(
    Math.max(5_000, Math.floor(recoveryWindowMs / 3)),
    // Strict upper bound: always renew before the window lapses. `* 0.75` (never
    // floored back up above the window) keeps the interval < recoveryWindowMs even
    // for a tiny window, so the lock can't lapse between beats.
    Math.max(1, Math.floor(recoveryWindowMs * 0.75)),
  );
  // Broker long-poll window: how long each activateJobs request is held open
  // waiting for work. 30s default so idle workers hold one connection open ~30s
  // rather than reconnecting every few seconds — fewer reconnects, fewer chances
  // to hit a transient connect error on a flaky link. Passed to the SDK verbatim.
  const pollTimeoutMs = derivePollTimeoutMs(flags?.['poll-timeout']);

  // Sandbox: flag overrides the stored profile default. `none` runs on the host
  // (legacy); `docker`/`podman` run each job in a throwaway labelled container.
  const sandbox = String(flags?.sandbox ?? profile.sandbox ?? 'none').trim().toLowerCase();
  if (!SANDBOXES.includes(sandbox)) {
    logger.error(`Invalid --sandbox "${sandbox}". Use one of: ${SANDBOXES.join(', ')}`);
    process.exit(1);
  }
  const image = flags?.image ? String(flags.image).trim() : (profile.image || '');
  const isContainer = CONTAINER_SANDBOXES.has(sandbox);
  if (isContainer && !image) {
    logger.error(`--sandbox ${sandbox} requires an --image (or hire the profile with --image).`);
    process.exit(1);
  }
  // Structured --arg tokens are POSIX single-quoted (shQuote) for the harness
  // shell. On the host path that shell is the platform default — cmd.exe on
  // Windows, which does not honour single quotes — so the quoting would leak
  // literal quote characters and mis-parse the switches. The container path
  // always targets the image's `sh`, so it stays correct regardless of host OS.
  // Fail fast with actionable guidance rather than silently corrupting argv.
  if (!isContainer && effectiveArgs.length > 0 && process.platform === 'win32') {
    logger.error('--arg is not supported for host execution on Windows (cmd.exe does not honour POSIX quoting).');
    logger.error('Use a container sandbox (--sandbox docker|podman --image <ref>) or bake the switches into --command.');
    process.exit(1);
  }

  const secretResolver = makeSecretResolver(flags?.['secret-resolver'], { logger });
  if (!secretResolver) {
    logger.error(`Unknown --secret-resolver "${flags?.['secret-resolver']}". Supported: "host", "file", or "file:<path>".`);
    process.exit(1);
  }

  // Disk-hygiene knobs (container sandboxes only). Reaper age + interval and the
  // free-space admission floor mirror nano's own disk-budget/reaper patterns.
  const reapAgeMs = intFlag(flags?.['reap-age'], 60 * 60_000); // 1h
  const reapIntervalMs = intFlag(flags?.['reap-interval'], 5 * 60_000); // 5m
  const minFreeBytes = flags?.['min-free-mb'] != null
    ? Math.max(0, intFlag(flags['min-free-mb'], 0)) * 1_048_576
    : 1_073_741_824; // 1 GiB default floor

  // Git provisioning knobs (increment 2a — host harness with a repository).
  const cloneTimeoutMs = intFlag(flags?.['clone-timeout'], 120_000);
  const keepRuns = coerceBool(flags?.['keep-runs'], false);
  // --stream: tee each agent job's live stdout/stderr to this console (spy/debug),
  // in addition to the existing byte-capped capture used for the result envelope.
  const stream = coerceBool(flags?.stream, false);

  // Tracks run ids currently executing so the reaper never removes a live
  // container out from under an in-flight job.
  const liveRunIds = new Set();
  // Tracks per-job workspace dirs currently in use so the run-dir reaper never
  // deletes a workspace out from under an in-flight host job.
  const liveRunDirs = new Set();
  let reaperTimer = null;
  let runDirTimer = null;

  // --- Cross-process-safe run/result namespace (issue #205) ----------------
  // Every worker PROCESS gets a fresh incarnation id and its OWN namespace under
  // agent-runs/worker-<incarnation>/. All of this process's run-*/res- dirs live
  // there, and its ordinary reaper only ever traverses that namespace, so it can
  // never delete a sibling worker's active checkout or result channel (the
  // data-loss defect this issue fixes). The immutable ownership record is
  // published atomically before any child dir is created.
  const workerIncarnation = newIncarnationId();
  const workerPidStart = pidStartToken(process.pid);
  let pluginVersion = null;
  try { pluginVersion = JSON.parse(readFileSync(join(pluginDir, 'package.json'), 'utf-8')).version ?? null; } catch { /* best effort */ }
  // #243: the agent harness CLI's own version is probed ONCE per worker process
  // (bounded, best-effort) so the durable transcript's provenance block can attribute
  // a run to a specific harness build. The probe is DEFERRED until the FIRST
  // external-agent activation (its only consumer is the AgentInstance producer), so a
  // worker that only services ordinary jobs never runs the harness `--version`. The
  // probe env is WORKER-STATIC — `process.env` merged with the profile `env` only,
  // NOT the per-job `setup.env` — so the once-per-worker cache can't leak one job's
  // setup-derived reading to later jobs (#257). Never fatal — a null result just omits
  // the field. `agentCliProbed` latches the once-only semantics.
  let agentCliVersion = null;
  let agentCliProbed = false;
  let workerNsDir;
  try {
    ({ nsDir: workerNsDir } = allocateWorkerNamespace({
      incarnation: workerIncarnation,
      worker: profile?.name ?? null,
      pid: process.pid,
      pidStart: workerPidStart,
      version: pluginVersion,
    }));
    logger.info(`Worker namespace ${basename(workerNsDir)} (incarnation ${workerIncarnation}, pid ${process.pid}) — run/result dirs are isolated here.`);
  } catch (err) {
    logger.error(`Could not allocate the worker run/result namespace under ${agentRunsRoot()}: ${err.message}`);
    process.exit(1);
  }

  // Run-dir hygiene runs regardless of sandbox: any sandbox=none job that carries
  // a repository clones a throwaway workspace under this worker's namespace, and a
  // crashed job handler can leave one behind. OWNER-SCOPED: bounded to our own
  // namespace, age-gated, and skipping in-flight dirs (liveRunDirs) — never a
  // sibling's namespace or a legacy flat run-*/res- dir. A SEPARATE,
  // cross-process-safe reclamation sweep handles other incarnations' abandoned namespaces.
  // #413: per-job build environment + shared-cache LRU cap (host jobs only).
  // The container disable is applied AFTER env overrides: NANO_BUILD_ENV=on must not let a
  // container worker sweep host caches with default (not host-configured) caps.
  const buildEnvConf = isContainer ? { ...resolveBuildEnvConfig({}), enabled: false } : resolveBuildEnvConfig(readConfig().buildEnv);
  const buildEnvSccacheBin = sccacheBinary(buildEnvConf);
  const buildEnvLiveDir = join(getStateHome(), 'build-env', 'live');
  const buildEnvCachesDir = join(getStateHome(), 'build-env', 'caches');
  let buildEnvTimer = null;
  if (buildEnvConf.enabled) {
    for (const w of buildEnvConf.warnings || []) logger.warn(`Build env: ${w}`);
    for (const p of checkSharedDirs(buildEnvConf)) {
      logger.warn(`Build env: shared cache "${p.name}" at ${p.path} is not writable (${p.error}) — grant it to the agent sandbox or override its path (config buildEnv.caches.${p.name}.path).`);
    }
    if (buildEnvConf.sccache !== 'off') {
      if (buildEnvSccacheBin) logger.info(`Build env: per-run sccache servers via ${buildEnvSccacheBin} (shared cache dir, per-job UDS).`);
      else if (buildEnvConf.sccache === 'on') {
        if (!sccacheCleanupSupported()) logger.warn('Build env: sccache=on but per-run sccache is disabled: no /proc owned-process cleanup on this platform — Rust jobs build without it.');
        else logger.warn('Build env: sccache=on but no sccache binary on PATH — Rust jobs build without it.');
      }
    }
    let sweeping = false; // async sweep: never overlap two walks of the same caches
    const sweep = async () => {
      if (sweeping) return;
      sweeping = true;
      try {
        // Cap the dirs jobs ACTUALLY use (recorded from each job's final env), not
        // only the table defaults; unmanaged dirs are reported, never swept.
        const rep = await sweepSharedCaches(sweepTargets(buildEnvConf, readRecordedCaches(buildEnvCachesDir, 'managed'), { excludeRoots: [getStateHome()] }), { protectSince: () => liveJobsSince(buildEnvLiveDir) });
        for (const r of rep) if (r.failed > 0) logger.warn(`Build env: shared cache "${r.name}" still ${Math.round(r.after / 1048576)}MB (cap ${Math.round(r.capBytes / 1048576)}MB): ${r.failed} unit(s) could not be evicted.`);
        for (const r of rep) if (r.removed > 0) logger.info(`Build env: capped shared cache "${r.name}" ${Math.round(r.before / 1048576)}MB → ${Math.round(r.after / 1048576)}MB (${r.removed} LRU unit(s) evicted).`);
      } catch (e) { logger.warn(`Build env cache sweep failed: ${e?.message || e}`); }
      finally { sweeping = false; }
    };
    buildEnvTimer = setInterval(sweep, reapIntervalMs);
    if (typeof buildEnvTimer.unref === 'function') buildEnvTimer.unref();
  }
  {
    const initialRuns = reapOwnedNamespace(workerNsDir, { maxAgeMs: reapAgeMs, liveRunDirs, logger, incarnation: workerIncarnation });
    if (initialRuns.reaped > 0) logger.info(`Reaped ${initialRuns.reaped} leftover job workspace(s) in this worker's namespace at startup.`);
    if (initialRuns.error) logger.warn(`Startup workspace reap warning: ${initialRuns.error}`);
    const reclaimStartup = reclaimOrphanNamespaces({ selfIncarnation: workerIncarnation, minAgeMs: reapAgeMs, logger });
    if (reclaimStartup.reclaimed.length > 0) logger.info(`Reclaimed ${reclaimStartup.reclaimed.length} abandoned worker namespace(s) at startup.`);
    runDirTimer = setInterval(() => {
      const r = reapOwnedNamespace(workerNsDir, { maxAgeMs: reapAgeMs, liveRunDirs, logger, incarnation: workerIncarnation });
      if (r.reaped > 0) logger.info(`Reaper removed ${r.reaped} aged, not-in-flight job workspace(s) from this worker's namespace.`);
      if (r.error) logger.warn(`Workspace reaper warning: ${r.error}`);
      const rc = reclaimOrphanNamespaces({ selfIncarnation: workerIncarnation, minAgeMs: reapAgeMs, logger });
      if (rc.reclaimed.length > 0) logger.info(`Reclaimed ${rc.reclaimed.length} abandoned worker namespace(s).`);
    }, reapIntervalMs);
    if (typeof runDirTimer.unref === 'function') runDirTimer.unref();
  }

  if (isContainer) {
    if (!containerEngineAvailable(sandbox)) {
      logger.error(`--sandbox ${sandbox} selected but "${sandbox}" is not available/running on this host.`);
      process.exit(1);
    }
    // Age-gate the startup sweep too (not maxAgeMs:0): on a shared host other
    // worker processes may have just-created containers not yet in liveRunIds,
    // so only reap ones older than --reap-age, matching the interval reaper.
    const initial = reapAgentContainers(sandbox, { maxAgeMs: reapAgeMs, liveRunIds });
    if (initial.reaped > 0) logger.info(`Reaped ${initial.reaped} leftover agent container(s) at startup.`);
    if (initial.error) logger.warn(`Startup reap warning: ${initial.error}`);
    reaperTimer = setInterval(() => {
      const r = reapAgentContainers(sandbox, { maxAgeMs: reapAgeMs, liveRunIds });
      if (r.reaped > 0) logger.info(`Reaper removed ${r.reaped} finished agent container(s).`);
    }, reapIntervalMs);
    if (typeof reaperTimer.unref === 'function') reaperTimer.unref();
  }

  const matrix = jobTypeMatrix(profile.rank, profile.capabilities);
  // Optional explicit job types (repeatable `--job-type`), serviced in addition
  // to the rank×capability matrix. This lets a hired profile also drive a pool
  // keyed on a token the matrix can't express — e.g. a code-first
  // `@nanobpm/workflow` flow whose external task type isn't a `rank:cap` token.
  const { jobTypes: extraJobTypes, errors: jobTypeErrors } = parseJobTypeFlags(flags?.['job-type']);
  if (jobTypeErrors.length > 0) {
    logger.error(jobTypeErrors.join('; '));
    process.exit(1);
  }
  // Zero-config engine-read enrolment (issue #66). `--auto` subscribes this
  // worker to ALL deployed *agent* job types read straight from the engine —
  // no capability, no app enrol endpoint, no channel connection. It is the
  // mutually-exclusive counterpart to capability-resolved SERVE: in `--auto`
  // the rank×capability matrix is bypassed entirely (any deployed agent job is
  // served, gated only by the leaf's canonical external-agent marker —
  // `<zeebe:agentDefinition agentType="external">` (issue #235), preferring a
  // package-supplied boolean `leaf.external` flag and falling back to a local
  // scan, minus any leaf that opts out via
  // `io.nanobpm.agentTask.autoSubscribe="false"`), and the
  // desired set is reconciled by polling the engine rather than watching the
  // profile. `--auto-scope <process-id|prefix>` narrows the blast radius to one
  // app/network; without it, every agent job type on the engine is served.
  //
  // TRUST: engine-read has no capability gate — a `--auto` worker will serve any
  // deployed agent job on its engine. That is the accepted trade for the
  // local/zero-config target; capability-gated serving is the specialised path.
  const autoMode = coerceBool(flags?.auto, false);
  const autoScope = flags?.['auto-scope'] ? String(flags['auto-scope']).trim() : '';
  if (!autoMode && autoScope) {
    logger.error('--auto-scope requires --auto (it narrows the engine-read agent job types).');
    process.exit(1);
  }
  // Enable Happy-Eyeballs (RFC 8305) at the socket layer BEFORE the SDK client
  // or any engine read is created, so a worker whose engine host resolves
  // IPv6-first with a dead v6 address falls back to IPv4 instead of silently
  // scaling the fleet to zero (jwulf/c8ctl-plugin-nano#139). Process-wide, so it
  // covers both the SDK's activateJobs and the raw-fetch --auto engine reads.
  enableEngineHappyEyeballs();
  // Prefer IPv4 whenever an A record exists (jwulf/c8ctl-plugin-nano#151): the
  // process-wide, class-level complement to Happy-Eyeballs. `ipv4first` ranks the
  // reachable A record ahead of a dead AAAA (mDNS `fe80::` link-local), so BOTH
  // the SDK activateJobs and the raw-fetch --auto reads resolve to it — and,
  // since Node re-resolves per connection, a running worker heals the moment a
  // bad DNS answer is corrected, without a supervisor restart. Set before the
  // client is created so every outbound inherits it.
  preferIpv4Resolution();
  // Honour c8ctl's global `--profile <name>` for this invocation: the handler
  // ctx carries `profile` (the `--profile` override, else the active session
  // profile). Passing it to createClient(profile) connects the worker to the
  // profile named on the command line, not just the active session — closing the
  // silently-ignored-`--profile` gap (jwulf/c8ctl-plugin-nano#189). ctx-less
  // callers (undefined) fall back to createClient(undefined), which resolves the
  // active profile itself — identical to the old no-arg behaviour.
  const camunda = globalThis.c8ctl.createClient(resolveConnectionProfile(ctx));

  // #243/#257: precompute the job-independent gates for the harness `--version`
  // probe (the probe itself is DEFERRED to the first external-agent activation
  // below — see maybeProbeAgentCliVersion). The probe only yields a consumable
  // reading when:
  //   - HOST execution (a container job runs `sh -c` inside the selected image, so a
  //     same-named host binary would report a plausible-but-wrong version);
  //   - the AgentInstance kill-switch is not set (NANO_AGENT_INSTANCE=off disables the
  //     producer — the probe's only consumer — so probing would needlessly run a
  //     possibly non-idempotent harness with no reader);
  //   - the host SDK actually supports AgentInstance (create/update). The producer
  //     degrades to a disabled facade for older clients, so probing under such a client
  //     is pure waste + an unnecessary side effect (Copilot review, #257);
  //   - the ACP classifier is available. `createAgentInstanceProducer` is ALSO inert
  //     (the `usable` gate requires `classifyUpdate`) when the agentic classifier is
  //     missing, even with a create/update-capable SDK — so probing would run the
  //     harness `--version` for a producer that can never mint a transcript to consume
  //     it. Mirror that precondition here so the probe stays side-effect-free whenever
  //     the producer is disabled (Copilot review, #257);
  //   - the profile command alone is the full invocation (no extra args). An
  //     interpreter-style profile (`command:'node', args:['agent.js']`) would probe the
  //     interpreter, not the harness — omit rather than misattribute.
  // The probe itself (probeAgentCliVersion) additionally refuses an embedded-argument
  // command and runs under the WORKER-STATIC profile env (see maybeProbeAgentCliVersion
  // for why per-job setup.env is deliberately excluded), so PATH resolves a stable
  // representative harness binary.
  const agentInstanceProbeOff = String(process.env.NANO_AGENT_INSTANCE || '').trim().toLowerCase() === 'off';
  // Harness transport protocol, resolved with env-override-then-profile precedence and
  // reduced to the EFFECTIVE protocol the worker actually runs (a container sandbox is
  // pipe-only regardless of `protocol`). Computed here — ahead of the durable-transcript
  // diagnostic below and the #275 mismatch refusal later — so the startup "ACP note" is
  // keyed on the transport the worker WILL use, not a brittle reparse of the command
  // line (issue #289 review).
  const envProtocol = (process.env.NANO_AGENTIC_PROTOCOL || '').trim().toLowerCase();
  const roleProtocol = resolveAgenticSetting(envProtocol, profile.protocol, PROTOCOLS, 'pipe');
  const effectiveProtocol = effectiveHarnessProtocol(roleProtocol, isContainer);
  const sdkSupportsAgentInstance =
    !!camunda &&
    typeof camunda.createAgentInstance === 'function' &&
    typeof camunda.updateAgentInstance === 'function';
  // #289: best-effort host c8ctl / SDK versions, so the startup warning and the
  // per-job "producer unavailable" diagnostic can name the package that must be
  // upgraded (the macbook workers ran @camunda8/cli 4.1.0-alpha.2 bundling
  // @camunda8/orchestration-cluster-api 9.1.5, which has no AgentInstance verbs).
  // Resolved from the HOST c8ctl CLI's dependency graph (rooted at the real entry /
  // CLI package), not this plugin's sibling node_modules, so the nested host SDK
  // actually resolves (issue #289 review). Null when unresolvable.
  const hostSdkInfo = probeHostSdkInfo();
  // The producer's `usable` gate also requires the ACP classifier (agent-instance.mjs);
  // without it the producer is inert regardless of SDK support, so exclude the probe too.
  const acpClassifierAvailable = typeof agenticSessionAcp?.classifyUpdate === 'function';
  const agentCliProbeEligible =
    !isContainer && !agentInstanceProbeOff && sdkSupportsAgentInstance && acpClassifierAvailable && effectiveArgs.length === 0;
  // #257 review: DEFER the probe until an external-agent job is actually being
  // serviced — so a worker that only ever receives ordinary service jobs never runs
  // the harness `--version` at all (no wasted startup delay / side effect). Runs at
  // most once per worker (cached), so the per-job hot path pays nothing after the
  // first external activation. The probe env is WORKER-STATIC — `process.env` merged
  // with the profile `env` only, NOT the per-job `setup.env`: `agentCliProbed` is a
  // worker-wide latch, so folding a single job's `setup.env` (which can change PATH,
  // and thus which CLI build resolves) into the cache would leak THAT job's reading
  // to every later job serviced by the same worker (#257). A worker-static basis makes
  // the cached `agentCliVersion` a correct-by-construction representative reading for
  // the profile; a job whose `setup.env` genuinely alters the resolved binary is a
  // per-job divergence the single cached provenance reading deliberately does not chase.
  const maybeProbeAgentCliVersion = () => {
    if (agentCliProbed || !agentCliProbeEligible) return;
    agentCliProbed = true;
    // #470 review: the probe can't see a job's authRef / pre-override layers, so
    // while the broker isolates credentials skip this optional probe entirely.
    if (ghBrokerEnabled()) return;
    try {
      agentCliVersion = probeAgentCliVersion(profile?.command, {
        env: agentCliProbeEnv(process.env, profileEnv),
      });
    } catch { /* best effort */ }
  };

  // Broker REST endpoint for live linked-resource prompts (issue #63) and the
  // C8 REST source for `--auto`'s engine-read enrolment. Derived from the SAME
  // client that activates jobs (its profile REST address) when no explicit
  // NANO_REST_URL/NANO_BASE_URL/cfg.nanoUrl override is set — so a worker that
  // can activate jobs against the active profile engine also reads job types
  // from it, instead of a localhost default that crash-loops when nothing is
  // listening on :8080 (jwulf/c8ctl-plugin-nano#93). Resolved once at startup.
  const restConfig = resolveAutoRestConfig(camunda);

  // The desired job-type set. In `--auto` it is engine-read (∪ any --job-type
  // extras); otherwise it is the rank×capability matrix (∪ extras). The initial
  // engine read is best-effort — a transient failure starts the worker with no
  // auto pollers and the poll reconcile below fills them in on the next pass,
  // rather than refusing to start.
  let jobTypes;
  if (autoMode) {
    try {
      const autoTypes = await resolveAutoJobTypes({
        restConfig, camunda, scope: autoScope, protocol: roleProtocol,
        xmlCacheRoot: defaultXmlCacheRoot(),
        onPartial: ({ failed, total, error }) => logger.warn(`--auto: initial engine read partial — ${failed}/${total} definition(s) not fetched (${error?.message || error}); starting with the job types found, the reconcile fetches the rest.`),
      });
      jobTypes = [...new Set([...autoTypes, ...extraJobTypes])];
    } catch (err) {
      if (isEngineAuthError(err)) {
        logger.warn(`--auto: ENGINE AUTH FAILED (${err?.message || err}) — check your c8ctl profile credentials / NANO_REST_TOKEN. Starting with 0 auto job types; this worker will serve NO auto-discovered jobs until auth is fixed.`);
      } else {
        logger.warn(`--auto: initial engine read failed (${err?.message || err}); starting with no auto pollers — will retry on the next poll.`);
      }
      if (isLikelyLocalNetworkTccBlock({ error: err })) logger.warn(localNetworkTccHint());
      jobTypes = [...new Set(extraJobTypes)];
    }
  } else {
    jobTypes = [...new Set([...matrix, ...extraJobTypes])];
  }

  logger.info(`Putting "${name}" [${profile.rank}] to work → ${buildAgentCommandLine(profile.command, effectiveArgs)}`);
  logger.info(`  worker: ${workerName}`);
  logger.info(`  model: ${profile.model || '(none)'}; capabilities: ${profile.capabilities.join(', ') || '(none)'}`);
  logger.info(`  sandbox: ${sandbox}${isContainer ? ` (image ${image})` : ''}`);
  const profileEnvKeys = Object.keys(profileEnv);
  if (profileEnvKeys.length > 0) logger.info(`  harness env: ${profileEnvKeys.join(', ')}`);
  {
    const ptWarn = providerTimeoutWarning(profileEnv, idleTimeoutMs);
    if (ptWarn) logger.warn(`  ${ptWarn}`);
    else if (deriveProviderTimeoutSecs(idleTimeoutMs) != null && !(PROVIDER_TIMEOUT_ENV in profileEnv)) logger.info(`  harness provider timeout: ${PROVIDER_TIMEOUT_ENV}=${deriveProviderTimeoutSecs(idleTimeoutMs)}s (derived from idle budget ${idleTimeoutMs}ms)`);
  }
  if (autoMode) {
    logger.info(`  enrolment: --auto (zero-config engine read${autoScope ? `, scope "${autoScope}"` : ', all agent job types'}) — no capability gate; serves any deployed ${roleProtocol === 'decide' ? 'decision task (io.nanobpm.agentTask.protocol=decide)' : 'agent job except decision tasks'} on this engine.`);
  }
  const extraNote = extraJobTypes.length > 0 ? ` (${extraJobTypes.length} via --job-type)` : '';
  logger.info(`  listening on ${jobTypes.length} job type(s)${extraNote}: ${jobTypes.join('  ')}`);
  logger.info(`  one job per worker (registry capacity 1 across all ${jobTypes.length} job type(s)); recovery window: ${recoveryWindowMs}ms; idle timeout: ${idleTimeoutMs}ms; hard cap: ${hardCapMs > 0 ? `${hardCapMs}ms` : 'off'}; poll timeout: ${pollTimeoutMs}ms`);
  // #289: fail LOUDLY at worker start — not silently per job — when this worker
  // cannot record a durable AgentInstance transcript on an agentic profile. Every
  // `nano work` profile runs an agent harness, so any worker that services external
  // agent jobs needs the host c8ctl SDK's createAgentInstance/updateAgentInstance
  // verbs. When the host SDK lacks them (e.g. @camunda8/cli 4.1.0-alpha.2 bundling
  // @camunda8/orchestration-cluster-api 9.1.5), EVERY job silently records no
  // transcript — the exact macbook-fleet defect. Name the host versions and the fix so
  // it is actionable from the startup log alone, rather than a per-job "producer
  // unavailable" line that merges two causes. NANO_AGENT_INSTANCE=off suppresses the
  // warning (transcripts were intentionally disabled).
  if (!agentInstanceProbeOff) {
    if (!sdkSupportsAgentInstance) {
      logger.warn(
        `[${name}] DURABLE AGENT TRANSCRIPTS DISABLED — the host c8ctl SDK lacks ` +
          `createAgentInstance/updateAgentInstance, so NO AgentInstance transcript will be ` +
          `recorded for any job this worker runs. Host SDK: ${formatHostSdkInfo(hostSdkInfo)}. ` +
          `Upgrade the host c8ctl (the plugin version is irrelevant — the SDK ships with c8ctl): ` +
          `@camunda8/cli must bundle @camunda8/orchestration-cluster-api >= 10.0.0-alpha.45 ` +
          `(the first with the AgentInstance verbs). Set NANO_AGENT_INSTANCE=off to silence this ` +
          `if transcripts are intentionally disabled.`,
      );
    } else if (!acpClassifierAvailable) {
      logger.warn(
        `[${name}] DURABLE AGENT TRANSCRIPTS DISABLED — the ACP classifier ` +
          `(agenticSessionAcp.classifyUpdate) is unavailable, so no AgentInstance transcript ` +
          `will be recorded. This is unexpected (it is a static import) — the plugin install may ` +
          `be corrupt. Host SDK: ${formatHostSdkInfo(hostSdkInfo)}.`,
      );
    } else {
      // Transcripts CAN be recorded, but only for an ACP harness: a non-ACP harness
      // emits no session/update stream for the producer to classify, so it records
      // only the opening CONFIGURATION turn (no body). Surface this once at startup so
      // an operator running e.g. `copilot --allow-all` (no --acp) knows why a run has a
      // header-only transcript. Key the note on the EFFECTIVE transport the worker will
      // actually use (`effectiveProtocol === 'acp'`), NOT a reparse of the command line:
      // a `protocol: acp` profile is driven over ACP even when the command carries no
      // literal `--acp` (`ensureAcpFlag` appends it at spawn), and a hand-reparse also
      // misses supported selectors (`acp` subcommand, `*-acp` adapter, `--experimental-acp`)
      // while a container sandbox runs pipe-only regardless of `protocol` (issue #289 review).
      const protoNote = effectiveProtocol === 'acp'
        ? ''
        : ` NOTE: the harness does not run in ACP mode (effective protocol "${effectiveProtocol}") — a non-ACP harness emits no ACP session/update stream, so only the opening CONFIGURATION turn is recorded (no body). Run the harness in ACP mode (--protocol acp on the host executor) for a full transcript.`;
      logger.info(`[${name}] Durable agent transcripts enabled (host SDK: ${formatHostSdkInfo(hostSdkInfo)}).${protoNote}`);
    }
  }
  // Warm the gh-token cache now, off the job-handling path: githubCloneToken()
  // may consult `gh auth token` (a synchronous spawn, up to 10s) as its default
  // credential fallback, and doing that inside a job handler would block the
  // event loop — stalling the lock heartbeat and delaying the job itself.
  // Priming here pays that cost once at startup so every later lookup is a warm
  // cache hit. Pass the logger so the token's fingerprint + scopes (never the
  // value) land in the worker log at startup — issue #293's "which credential is
  // this worker actually holding?" line.
  primeGhAuthToken({ logger });
  // …and keep it fresh for the worker's lifetime (issue #293): a process-lifetime
  // memo went silently stale the moment the operator refreshed the gh login, and
  // every job kept getting the OLD token until a restart. The TTL timer re-reads
  // `gh auth token` — ASYNCHRONOUSLY (spawn, never spawnSync) and DEFERRED while
  // a job is active (`isIdle`) — so the refresh can never block the event loop /
  // lock heartbeat the way a synchronous prime on the interval could (Copilot
  // review on #293). When the cached identity actually changes, `onChange`
  // republishes the activity marker so `supervisor status` shows the adopted
  // credential even while the worker sits idle. The supervisor's
  // `reload-credentials` broadcast (SIGUSR1) forces the same re-read on demand
  // (non-destructive — an atomic swap, never a drop).
  // `activeJobs`/`writeActivity` are declared below this point but are only
  // dereferenced when a tick fires (≥1s later) or a change lands — long after
  // the whole module body has run — so the closures capture the initialized
  // bindings (TDZ-safe). The handle is tracked so the stop-signal teardown can
  // clear it (a ref'd interval would otherwise keep the process alive past
  // SIGTERM/SIGINT — the --auto liveness test relies on the poll timer being
  // the sole keepalive).
  const ghRefreshTimer = startGhAuthTokenRefresh({
    logger,
    isIdle: () => activeJobs.size === 0,
    onChange: () => writeActivity(),
  });
  // `supervisor reload-credentials` asks every worker to re-read its gh token
  // without draining in-flight jobs. The daemon signals SIGUSR1; the handler
  // re-reads the CLI ASYNCHRONOUSLY (spawn, never spawnSync) and serialized
  // against the TTL timer, so even a worker mid-job keeps its event loop / lock
  // heartbeat responsive while the new credential is adopted. Deliberately NOT
  // the SIGUSR2 drain path — reloading a credential must not park the fleet.
  // Windows cannot deliver SIGUSR1 (Node terminates the process), so the daemon
  // refuses the op there. `writeActivityRef` is late-bound to `writeActivity`
  // once it is defined below so the handler can republish the token's
  // age/scopes once the async re-read settles.
  let writeActivityRef = null;
  if (process.platform !== 'win32') {
    process.on('SIGUSR1', () => {
      // Use the ASYNC refresh (spawn, never spawnSync) so re-reading/replacing
      // the cached credential can never pause the event loop / lock heartbeat of a
      // worker servicing a job — the whole promise of `reload-credentials` is
      // that it does NOT disrupt in-flight jobs (Copilot review on #293). It is
      // serialized against the periodic timer via `ghAuthRefreshInFlight`.
      // Deliberately NOT `invalidateGhAuthToken()` first: the async `force` read
      // re-reads `gh auth token` regardless of TTL and swaps the cache ATOMICALLY
      // when the new value lands, so the worker keeps serving the still-valid old
      // token for the ~10s read window instead of handing out null meanwhile.
      refreshGhAuthTokenAsync({ force: true })
        .then(({ changed }) => {
          logger.info(`Credentials reload requested — re-read the gh auth token: ${describeGhAuthToken(ghAuthTokenInfo())}${changed ? ' (token changed)' : ''}`);
          if (writeActivityRef) writeActivityRef();
        })
        .catch(() => { /* best effort — a wedged gh must not crash the worker */ });
    });
  }
  logger.info('Polling for work — press Ctrl-C to stop.');

  // When launched under the supervisor, report per-job activity — which job(s)
  // this worker is currently servicing, or that it is idle — to a small marker
  // file the supervisor reads for `supervisor status`. The daemon passes the
  // path via NANO_SUPERVISOR_ACTIVITY_FILE; a standalone `nano work` has no such
  // env var and writes nothing (this is entirely advisory).
  const activityFile = process.env.NANO_SUPERVISOR_ACTIVITY_FILE || null;
  // Supervised workers (spawned by the daemon, hence NANO_SUPERVISOR_ACTIVITY_FILE)
  // arm a parent-death watchdog: if the daemon dies *ungracefully* (SIGKILL /
  // crash / its host force-killed) it can't run its child-reaping shutdown, and
  // this worker would otherwise idle forever as an orphan reparented to init.
  // The watchdog makes the child self-exit the moment it is reparented. A
  // standalone `nano work` (no activity file) keeps classic nohup semantics.
  // The handle is retained so a rolling daemon upgrade (#309) can RETARGET the
  // same installation at the successor daemon's pid instead of self-reaping
  // when the old daemon hands over and exits (see the SIGUSR2 handler below).
  // #459: a supervised worker's stdio may be pipes owned by the daemon that
  // spawned it; after a daemon upgrade that daemon exits. Never let a dead pipe
  // reader kill the worker (EPIPE safety net) and detach on the retarget.
  const daemonStdio = activityFile ? installDaemonStdioDetach() : null;
  let parentWatchdog = null;
  if (activityFile) {
    const daemonPid = Number.parseInt(process.env.NANO_SUPERVISOR_DAEMON_PID ?? '', 10);
    parentWatchdog = installParentDeathWatchdog({ parentPid: Number.isInteger(daemonPid) ? daemonPid : undefined });
  }
  const activeJobs = new Map(); // jobKey -> { type, since (ms epoch) }
  // #351: live WIP checkpointers of in-flight agent jobs, so a force abort
  // (SIGTERM — e.g. host shutdown) can push a checkpoint BEFORE it interrupts
  // the harness instead of only inside the post-abort recovery budget.
  const liveCheckpointers = new Set();
  // #254: settlement-pending ghosts — jobKey -> { type, since, phase, leaseToken }.
  // A job whose fenced settle FAILED (activation ownership lost around
  // `completeJob`/`failJob`, so the engine may still project it `CREATED`) is
  // recorded here so `supervisor status` can SURFACE the stuck window instead of
  // an operator inferring it from a silently-idle worker + a stuck `CREATED` job.
  // Kept OUT of `activeJobs` on purpose: these jobs are no longer running here, so
  // they must not count as busy/in-flight (force-abort yield, drain, capacity) —
  // this is observation only; recovery is already owned by the lease-fence +
  // transcript-resume path. Bounded so a long-lived worker can't accumulate ghosts.
  //
  // A ghost is INVALIDATED locally when THIS worker re-activates the same key
  // (recordJobStart). That invalidation is process-local, so in a multi-worker
  // fleet a key re-activated on ANOTHER worker never clears this worker's ghost
  // (that worker can't reach this in-memory map). To stop such a ghost lingering
  // until this worker restarts, every ghost also carries an explicit TTL: it
  // self-expires SETTLEMENT_PENDING_GHOST_TTL_MS after the settle FAILED (pruned
  // in writeActivity on the producer, AND dropped at read time in
  // summarizeSupervisorWorker so an idle worker that has stopped writing activity
  // still expires the ghost), bounding the stale-observation window without
  // needing shared cross-worker state. Both the TTL and the ghost's displayed age
  // are anchored at recordedAt (when settlement failed), not the job's activation
  // start.
  const settlementPendingJobs = new Map();
  const MAX_SETTLEMENT_PENDING_GHOSTS = 64;
  // The most recent activation leaseToken seen per key, retained AFTER the job
  // ends so a late fenced settle from an OLDER, interrupted runner cannot
  // resurrect a ghost once its own activeJobs entry is gone (recordJobEnd removed
  // it). Pruned by TTL/size in pruneLastActivation — called from recordJobStart
  // (so a standalone `nano work`, whose writeActivity is a no-op, still bounds it)
  // AND writeActivity. The soft size cap retains a key whose fenced settle is still
  // outstanding (settleInFlightByKey) — a settle is not cancelled when its runner is
  // interrupted, so evicting the guard purely by key count could let that late
  // rejection resurrect a stale ghost — but that retention is TIME-BOUNDED and a
  // HARD ceiling caps the map absolutely, so a never-resolving settle (the SDK
  // settle path has no deadline) can never grow it without bound (#256 review). See
  // recordSettlementPending's absent-`cur` guard.
  const lastActivationByKey = new Map();
  // Keys with an UNOBSERVED fenced settle in flight. Each key maps to a Map of
  // per-ACTIVATION entries `id -> since` (NOT a single {count, since}): concurrent
  // same-key activations (an interrupted older runner still settling while a newer
  // one starts) must each carry their OWN start time and identity, so (a) protection
  // is retained while ANY non-expired activation remains — a newer run's fresh
  // `since` keeps the guard even after the older run's `since` crosses the TTL — and
  // (b) an older runner's `clearSettleInFlight` removes only ITS entry, never a
  // same-key newer runner's marker (#256 review). An interrupted older runner's
  // settle keeps running (dispatch does not cancel it), so while its outcome is
  // pending its identity guard in lastActivationByKey must be retained past the size
  // cap. Bracketed by the RUNNER lifecycle (markSettleInFlight right BEFORE
  // recordJobStart → clearSettleInFlight in the runner's finally), NOT the settle
  // promise, so the guard is protected across the awaits BEFORE the settle even
  // begins — AND across recordJobStart's own pruneLastActivation, which would
  // otherwise evict this activation's just-inserted (still unprotected) guard at the
  // soft-cap boundary when every other guard is protected (#256 review). Each entry's
  // `since` (runner start) time-bounds the protection: a settle
  // hung past the ghost TTL is treated as never-resolving and GC'd, so the map can
  // never grow without bound.
  const settleInFlightByKey = new Map();
  let settleMarkSeq = 0;
  const markSettleInFlight = (key, nowMs = Date.now()) => {
    let entries = settleInFlightByKey.get(key);
    if (!entries) { entries = new Map(); settleInFlightByKey.set(key, entries); }
    const id = (settleMarkSeq += 1);
    entries.set(id, nowMs);
    // Bound the per-key entry count immediately (not only at the next prune): a
    // same-key redelivery loop whose settles never resolve could otherwise append
    // unbounded live entries within the TTL window. Evict oldest-first (insertion
    // order === id order === non-decreasing `since`), retaining the newest live
    // identity that governs protection (#256 review).
    while (entries.size > MAX_SETTLE_IN_FLIGHT_PER_KEY) {
      const oldest = entries.keys().next().value;
      entries.delete(oldest);
    }
    // Bound the TOTAL key count immediately too (#256 review): recordJobStart runs
    // pruneLastActivation (which enforces the maxKeys ceiling on this map) BEFORE this
    // insertion, and writeActivity no-ops for a standalone worker, so without an
    // eviction here a fresh activation could leave settleInFlightByKey above its
    // absolute key ceiling until the next job start. Evict oldest keys first (Map
    // insertion order), but never THIS key — it is the newest and holds the live
    // in-flight marker we just recorded.
    if (settleInFlightByKey.size > HARD_MAX_LAST_ACTIVATIONS) {
      for (const k of [...settleInFlightByKey.keys()]) {
        if (settleInFlightByKey.size <= HARD_MAX_LAST_ACTIVATIONS) break;
        if (k === key) continue;
        settleInFlightByKey.delete(k);
      }
    }
    return { key, id };
  };
  const clearSettleInFlight = (mark) => {
    if (!mark) return;
    const entries = settleInFlightByKey.get(mark.key);
    if (!entries) return;
    entries.delete(mark.id);
    if (entries.size === 0) settleInFlightByKey.delete(mark.key);
  };
  const MAX_SETTLEMENT_PENDING_LAST_ACTIVATIONS = MAX_SETTLEMENT_PENDING_GHOSTS;
  // Hard ceiling: even a flood of simultaneously-stuck settles can never grow the
  // guard past this — pruneActivationGuard evicts oldest-first regardless of
  // protection above it, so the map is ABSOLUTELY bounded (#256 review).
  const HARD_MAX_LAST_ACTIVATIONS = MAX_SETTLEMENT_PENDING_GHOSTS * 4;
  // Bound lastActivationByKey INDEPENDENTLY of writeActivity (which returns early
  // for a standalone `nano work` with no NANO_SUPERVISOR_ACTIVITY_FILE), so a
  // long-lived standalone worker cannot accumulate one retained token per key.
  // Delegates to the pure pruneActivationGuard (TTL → soft size cap retaining live
  // settles → hard ceiling), so an interrupted runner's late settle can find its
  // guard while a never-resolving settle can never pin it unbounded.
  const pruneLastActivation = (nowMs = Date.now()) =>
    pruneActivationGuard(lastActivationByKey, settleInFlightByKey, {
      nowMs,
      ttlMs: SETTLEMENT_PENDING_GHOST_TTL_MS,
      maxGhosts: MAX_SETTLEMENT_PENDING_LAST_ACTIVATIONS,
      hardMax: HARD_MAX_LAST_ACTIVATIONS,
      maxKeys: HARD_MAX_LAST_ACTIVATIONS,
    });
  // Which engine this worker polls jobs from, surfaced to `supervisor status` via
  // the activity marker (#99). Derived from resolveWorkerPollEngineBase — the SDK
  // client's OWN profile restAddress (the base createJobWorker actually activates
  // against), NOT the NANO_* / cfg.nanoUrl override that resolveWorkerEngineBase
  // prefers for auxiliary REST reads. That keeps the ENGINE column honest: it
  // reports the engine the worker truly polls, never an override the job worker
  // ignores. Falls back to the canonical resolver only when the client exposes no
  // usable profile base.
  const workerEngine = resolveWorkerPollEngineBase(camunda);
  // Base URL for the per-job linked-prompt fetch (issue #63). This follows
  // resolveLinkedPromptBase — the polling engine (profile restAddress the SDK
  // activates jobs against), since the linked resourceKey is BROKER-LOCAL and must
  // be fetched from the broker that issued it — with NANO_REST_URL as the only
  // explicit escape hatch. It deliberately does NOT follow the NANO_BASE_URL /
  // cfg.nanoUrl auxiliary-read overrides resolveWorkerEngineBase prefers: pointing
  // the prompt fetch at a different engine than the activation broker would 404 a
  // broker-local resourceKey while job activation still succeeds. Computed ONCE at
  // startup so the per-job hot path skips a config.json read. It coincides with
  // `workerEngine` (the polling engine) unless NANO_REST_URL is set.
  const linkedPromptBase = resolveLinkedPromptBase(camunda);
  // The live agentic-visibility channel status, also surfaced to `supervisor
  // status` via the activity marker (#99). `agenticState` starts 'starting' and
  // is updated once the channel target is resolved and again on each
  // connect/disconnect below.
  let agenticState = { status: 'starting' };
  // Readiness handshake (Copilot review on #253): null until this worker's
  // activation loop is actually up and leasing; the supervisor's rolling reload
  // waits for this stamp before draining the next worker so a bare spawn/PID is
  // never mistaken for a serving replacement.
  let readyAt = null;
  // #467: secret preflight. `secretPreflight` gates leasing while a required
  // secret is unresolvable; `onMissingSecrets` lets the job runner report one.
  let secretPreflight = null;
  let onMissingSecrets = null;
  // #309 review: set once the SIGUSR2 (drain/retarget) handler is installed.
  let signalReadyAt = null;
  const markSignalReady = () => { signalReadyAt = Date.now(); };
  // #339 review: set when a graceful drain starts; drainIdleAt is the explicit
  // post-quiesce idle ack (re-stamped each write while draining and job-free).
  let drainQuiesced = false;
  // #339 review: registry-claimed slots (a dispatch still awaiting its initial
  // extendLock is claimed but not yet in activeJobs). Fails closed: any probe
  // error counts as busy, so no idle ack is published.
  let registryInFlight = () => 0;
  // #340: size of the registry's poll set (union of this worker's job types);
  // late-bound once the registry exists. Throws → field omitted.
  let pollTypeCount = () => { throw new Error('registry not ready'); };
  // #340: this process's plugin code version (status shows old vs new code).
  const workerCodeVersion = (() => { try { return pluginPackage().version; } catch { return null; } })();
  let drainStartedAt = null;
  const writeActivity = () => {
    if (!activityFile) return;
    let claimed;
    try { claimed = registryInFlight(); } catch { claimed = 1; }
    const drainIdleAt = drainQuiesced && activeJobs.size === 0 && claimed === 0 ? Date.now() : null;
    const jobs = [...activeJobs.entries()].map(([key, v]) => ({ key, type: v.type, since: v.since }));
    // #254: append settlement-pending ghosts as flagged, observational entries. A
    // ghost whose key was re-activated (now live in `activeJobs`) is superseded —
    // skip it so a reactivation replaces the stuck row rather than duplicating it.
    // A ghost past its TTL is pruned here (see SETTLEMENT_PENDING_GHOST_TTL_MS): a
    // same-key reactivation on a DIFFERENT worker can never clear this worker's
    // in-memory entry, so the TTL bounds how long a stale ghost lingers.
    const nowMs = Date.now();
    for (const [key, v] of settlementPendingJobs.entries()) {
      if (nowMs - (v.recordedAt ?? v.since ?? nowMs) > SETTLEMENT_PENDING_GHOST_TTL_MS) {
        settlementPendingJobs.delete(key);
        continue;
      }
      if (activeJobs.has(key)) continue;
      jobs.push({ key, type: v.type, since: v.since, settlementPending: true, settlePhase: v.phase ?? null });
    }
    // Bound the last-activation guard map (TTL + settle-aware size cap). Shared
    // with recordJobStart so a standalone worker still prunes it.
    pruneLastActivation(nowMs);
    // #293: publish the cached gh token's identity (fingerprint/scopes/age —
    // never the value) so `supervisor status` can answer "is this worker holding
    // a stale token?" in one line.
    const payload = buildActivityPayload({ pid: process.pid, updatedAt: Date.now(), jobs, engine: workerEngine, agentic: agenticState, readyAt, signalReadyAt, drainIdleAt, jobTypeCount: (() => { try { return pollTypeCount(); } catch { return undefined; } })(), version: workerCodeVersion, drainStartedAt, ghAuth: ghAuthTokenInfo(), watchdogPid: parentWatchdog && typeof parentWatchdog.watchedPid === 'function' ? parentWatchdog.watchedPid() : null, blocked: secretPreflight ? secretPreflight.state() : null });
    const tmp = `${activityFile}.${process.pid}.tmp`;
    try {
      mkdirSync(dirname(activityFile), { recursive: true });
      writeFileSync(tmp, JSON.stringify(payload), { mode: 0o600 });
      renameSync(tmp, activityFile); // atomic swap so a reader never sees a half-write
    } catch {
      try { rmSync(tmp, { force: true }); } catch { /* best effort */ }
      /* best effort — activity is advisory, never fail a job over it */
    }
  };
  // Late-bind the SIGUSR1 (reload-credentials) handler's republish hook now that
  // writeActivity exists (#293).
  writeActivityRef = writeActivity;
  // The single-owner supervisor's agentic plane (issue #173): ONE multiplexed
  // host connection carries presence/steer/ownership/transcript for EVERY
  // supervised agent, retiring the per-`work`-process `createWorkChannel` fan-out
  // (where each process opened its own socket for a single identity). Built below
  // from the resolved connect config and injected into the runtime as
  // `deps.agenticEndpoint`; `agenticPlane` is late-bound to the running
  // supervisor's presence/steer/transcript seams once `makeSupervisor` returns, so
  // the per-job runner streams a job's terminal + accepts steer over that one
  // connection instead of a per-process channel.
  /** @type {import('./supervisor.dist.js').AgenticEndpoint | null} */
  let agenticEndpoint = null;
  /** @type {{ register: () => void, deregister: (reason?: string) => void, relaySessionFor: (jobKey: string|number, extra?: { elementInstanceKey?: string|number, processInstanceKey?: string|number, agentInstanceKey?: string|number|(() => string|number|undefined) }) => (object|null) } | null} */
  let agenticPlane = null;
  // The presence attributes this worker announces on `register` (ENROLMENT
  // attributes, not routing tokens — jobKeys are carried by the explicit
  // claim/release ownership frames the dispatch lifecycle emits, never smuggled in
  // here). Reused for the initial seed and any resync. Built by the exported
  // `buildAgenticCapability` so the advertised value is directly under test.
  const agenticCapability = buildAgenticCapability(profile);
  // Maintain `activeJobs` unconditionally: it feeds the supervisor activity file
  // (gated inside writeActivity) so a standalone worker still reports its current
  // jobs. Live presence/ownership jobKeys are now owned by the runtime — the
  // dispatch claim/release lifecycle keyed by this worker's instance drives the
  // cockpit's jobKeys — so the recorders no longer poke a per-process channel.
  const recordJobStart = (job, jobType) => {
    activeJobs.set(String(job.jobKey), { type: jobType, since: Date.now(), retries: Number(job.retries), leaseToken: job.leaseToken });
    // #254: a fresh activation of this key supersedes any earlier stuck-settlement
    // ghost — clear it so status shows the live run, not a stale pending row.
    settlementPendingJobs.delete(String(job.jobKey));
    // Remember this as the newest activation for the key so a late settle from an
    // older runner (whose activeJobs entry is already gone) can't resurrect a ghost.
    lastActivationByKey.set(String(job.jobKey), { token: job.leaseToken, at: Date.now() });
    // Bound the guard map here too: writeActivity no-ops for a standalone worker
    // (no activity file), so the activation recorder must prune it unconditionally.
    pruneLastActivation();
    writeActivity();
  };
  const recordJobEnd = (job) => {
    // Delete only if the current entry is THIS activation. A same-key
    // reactivation may have replaced the entry (new leaseToken) while this
    // (interrupted) run unwinds — deleting then would erase the NEWER activation
    // from status and can make force-stop miss its yield. The per-activation
    // leaseToken is the identity; an unleased job (no token both sides) deletes as
    // before.
    const cur = activeJobs.get(String(job.jobKey));
    if (cur && cur.leaseToken !== job.leaseToken) return;
    activeJobs.delete(String(job.jobKey));
    writeActivity();
  };
  // #254: record a job whose fenced settle FAILED as settlement-pending so
  // `supervisor status` surfaces the stuck window. Derived purely from the
  // in-flight settle outcome the worker already knows (no durable journal, no
  // extra engine read) — the superseded settlement approach of the closed PR #226.
  // `since` is anchored at the moment the settle failed (the settlement-pending
  // window, which is what the JOB cell labels), NOT the job's activation start —
  // otherwise a job that ran 20m and then failed settlement would immediately
  // render as `settlement-pending (20m)`. Only the CURRENT activation may create a
  // ghost (leaseToken guard), so a superseded run's late settle failure can't
  // resurrect a stale row. The map is bounded (oldest evicted) so ghosts can't
  // grow without bound on a long-lived worker.
  const recordSettlementPending = (job, phase) => {
    const key = String(job.jobKey);
    // Settlement-pending is a FENCED-settle concept: it surfaces a lease whose
    // ownership we could no longer prove on settle (a 404/409 on the fenced
    // complete/fail). An UNLEASED job carries NO fencing identity — `leaseToken` is
    // documented as absent for ordinary service jobs (supervisor/src/ports.ts) — so
    // two same-key unleased activations are indistinguishable (both `leaseToken`
    // values compare === undefined), and an older superseded runner's late 404/409
    // could resurrect a false ghost against a newer run's identity. There is no
    // identity to fence, hence no ghost to record: skip unleased failures entirely
    // (#256 review). "Leased" must mirror the ENGINE's fencing predicate: it fences
    // only NON-BLANK tokens (`isNonBlankString`, supervisor-engine.mjs) and sends a
    // blank/whitespace token's complete/fail UNFENCED — so such a token carries no
    // fencing identity either and must be treated as unleased here, else a '' /
    // whitespace token would record a false ghost for an unfenced 404/409 (#256 review).
    if (!(typeof job.leaseToken === "string" && job.leaseToken.trim() !== "")) return;
    const cur = activeJobs.get(key);
    // Only the CURRENT activation may create a ghost. A same-key reactivation
    // (recordJobStart) installs a newer leaseToken; if THIS (older) activation's
    // fenced settle then fails, recording a ghost would surface a stale row after
    // the newer run's recordJobEnd — even when the newer settle succeeded. Skip it
    // (mirrors recordJobEnd's identity guard).
    //
    // `cur` can also be ABSENT here: the newer activation already ran AND finished,
    // so recordJobEnd removed its activeJobs entry. A bare `cur &&` guard would then
    // let this older runner's late rejection resurrect a stale ghost. Fall back to
    // the retained last-activation identity: record only if the newest activation
    // seen for this key is THIS job (matching leaseToken). If the identity guard is
    // ALSO gone (TTL / hard cap), we can no longer prove currency — treat it as
    // stale/unknown and skip (#256 review).
    if (cur) {
      if (cur.leaseToken !== job.leaseToken) return;
    } else {
      const last = lastActivationByKey.get(key);
      // Token-bearing job (unleased already returned above): record only when the
      // retained identity still names THIS run; a pruned guard can't prove currency.
      if (!last || last.token !== job.leaseToken) return;
    }
    const recordedAt = Date.now();
    settlementPendingJobs.set(key, {
      type: cur?.type ?? job.type ?? null,
      since: recordedAt,
      phase: phase ?? null,
      leaseToken: job.leaseToken,
      recordedAt,
    });
    while (settlementPendingJobs.size > MAX_SETTLEMENT_PENDING_GHOSTS) {
      const oldest = settlementPendingJobs.keys().next().value;
      settlementPendingJobs.delete(oldest);
    }
    writeActivity();
  };
  // Seed an initial idle marker so status reports 'idle' immediately after spawn.
  writeActivity();

  // ---- Agentic visibility connection (ADR 0056; issue #173) -----------------
  // Resolve WHERE this worker's presence is announced, then hand the connect
  // config to the single-owner supervisor runtime as its ONE multiplexed host
  // connection (built below). The supervisor announces presence (identity, host),
  // heartbeats it, claims/releases jobs, and streams transcript + accepts steer
  // for EVERY supervised agent over that single connection — replacing the retired
  // per-`work`-process `createWorkChannel` fan-out where each process opened its
  // own socket for a single identity. The sibling data planes (C3 PTY relay #42,
  // steer #163) now ride this connection via the runtime's transcript/steer seams
  // rather than a per-process channel.
  //
  // Local-first (security opt-in): visibility is ON BY DEFAULT. In LOCAL mode the
  // worker joins with the well-known LOCAL token and no credential; SECURE mode
  // (NANO_AGENTIC_SECRET) sends a real per-peer shared secret as the identity;
  // NANO_AGENTIC=off disables it (see resolveAgenticConfig).
  const agenticDiscoveryCache = new Map();
  const agenticTarget = await resolveAgenticTarget({ camunda, logger, cache: agenticDiscoveryCache });
  let agenticCfg = null;
  let agenticSelfHeal = false;
  // Self-heal resolver (jwulf/c8ctl-plugin-nano#133): re-run discovery on demand
  // and hand back a fresh connect config, or null while still undiscoverable. The
  // endpoint's connect factory calls this in the background so `superviseAgentic`'s
  // ≤30s-capped reconnect doubles as periodic re-discovery — an `advisory`-at-
  // startup worker (a cold-start discovery miss during an engine hiccup) upgrades
  // to `connected` without a restart when the hub reappears. The shared cache lets
  // a later transient miss reuse the last known-good hub (#133-C).
  // Trusted engine-hostname URL for the current discovered tunnel (#365); the
  // routed URL may be a resolved IP, which the credential gate would reject.
  // Bound per ROUTED origin and only ever added/refreshed, never cleared by a
  // later (background) rediscovery: a live client's reconnect must keep its
  // credentials even if rediscovery misses or moves the hub (#365 follow-up).
  const agenticAuthAliases = createAgenticAuthAliasRegistry();
  const resolveAgenticConnectConfig = async () => {
    const t = await resolveAgenticTarget({ camunda, logger, cache: agenticDiscoveryCache });
    if (t && t.status === 'connect') {
      agenticAuthAliases.record(t.config);
      return { url: t.config.url, token: t.config.token, credential: t.config.credential };
    }
    return null;
  };
  // buildAgenticUrl can throw on a malformed/unsupported explicit NANO_AGENTIC_URL.
  // This is only the display URL for the activity marker, so compute it
  // defensively: a bad URL must be recorded as a channel failure (via the
  // createWorkChannel try/catch below), never crash the worker before it — which
  // would violate the best-effort channel contract and cause a restart loop.
  const safeAgenticDisplayUrl = (u) => {
    try { return redactAgenticUrl(buildAgenticUrl(u, {})); }
    catch { return null; }
  };
  switch (agenticTarget.status) {
    case 'connect':
      agenticCfg = agenticTarget.config;
      agenticAuthAliases.record(agenticCfg);
      // 'connecting' until the socket actually opens (wired on the channel
      // lifecycle below). Carry the resolved mode/target/discovery so the
      // supervisor can show WHERE presence is being announced (#99).
      agenticState = agenticStateForTarget(agenticTarget, safeAgenticDisplayUrl);
      break;
    case 'ambiguous':
      // The operator ran with visibility on-by-default but the hub is
      // unresolved — a misconfiguration to fix, not to guess through. Hard stop.
      logger.error(`  agentic visibility is ambiguous: ${agenticTarget.message}`);
      process.exit(1);
      break;
    case 'advisory': {
      // Don't give up: build a SELF-HEALING endpoint whose connect re-discovers
      // on each of `superviseAgentic`'s ≤30s-capped reconnects, so a cold-start
      // discovery miss (e.g. the engine hiccuped just as the worker started)
      // upgrades to `connected` without a restart (jwulf/c8ctl-plugin-nano#133).
      agenticSelfHeal = true;
      // Derive one retry-aware message so the marker's `agentic.message` and the
      // log line agree: consumers of `supervisor status`/markers must see that the
      // worker WILL self-heal, not the raw "Continuing without it." advisory text.
      const retryMessage = agenticTarget.message.replace(
        'Continuing without it.',
        'Retrying discovery on each ≤30s reconnect until it self-heals.',
      );
      // Derive the auth mode from the resolved agentic config so `supervisor
      // status`/markers report SECURE (NANO_AGENTIC_SECRET) correctly while the
      // worker is still reconnecting, instead of hard-coding 'local'.
      agenticState = {
        status: 'connecting',
        mode: resolveAgenticConfig(camunda)?.secure ? 'secure' : 'local',
        url: null,
        message: retryMessage,
      };
      logger.info(`  agentic channel: ${retryMessage}`);
      break;
    }
    case 'off':
    default:
      agenticState = agenticStateForTarget(agenticTarget);
      logger.info('  agentic channel: disabled — the off-switch is set (NANO_AGENTIC=off or persisted agentic:false). Clear it to use default LOCAL visibility.');
      break;
  }
  // Persist the resolved channel state to the activity marker now, so
  // `supervisor status` reflects connecting/advisory/off immediately, before
  // the socket opens (or without a channel at all).
  writeActivity();
  // Track the live connection state on the activity marker so the supervisor
  // shows connected↔disconnected transitions (#99). Diagnostics ride the contract
  // `agentic.message` field (not `reason`): the endpoint's connection observer
  // only reports a state (`connected`/`disconnected`) — the underlying close does
  // not surface a reason — so a hub drop records a generic 'connection dropped'
  // message, while an endpoint-construction failure records the normalized error
  // (see the catch below). A fresh (re)connect clears any stale message.
  const markAgentic = (status, message = null) => { agenticState = { ...agenticState, status, message }; writeActivity(); };
  // Build the ONE multiplexed host-connection endpoint (issue #173) for the
  // resolved connect config and hand it to the single-owner runtime as
  // `deps.agenticEndpoint`. This RETIRES the per-`work`-process createWorkChannel
  // fan-out: the supervisor now owns exactly one connection carrying presence
  // (register/heartbeat/deregister projected from the registry), ownership
  // (claim/release per job), inbound steer, and transcript for EVERY supervised
  // agent — each frame carrying its `instance` explicitly. The endpoint composes
  // the raw-JS wire (`agentic-endpoint.mjs` → the single agentic import surface)
  // with the bundle's Effect adapter; additive negotiation still degrades
  // claim/release/steer to a no-op against an older hub. Reconnect + resync (and
  // teardown-on-interruption) are owned by the runtime's `superviseAgentic`; the
  // #133 self-heal is REINSTATED without a parallel loop by handing the `advisory`
  // case a re-discovering connect factory (`resolveConfig`), so `superviseAgentic`'s
  // own ≤30s-capped reconnect retry IS the periodic re-discovery (the #144/#147
  // liveness watchdog remains retired) — the marker's agentic status is driven by
  // the endpoint's connection observer below. Constructing the endpoint opens NO
  // socket (the runtime's supervision calls the connect factory), so this stays
  // cheap and side-effect-free until `run` forks.
  if (agenticCfg || agenticSelfHeal) {
    try {
      agenticEndpoint = await createAgenticEndpoint({
        // Discovered/explicit connect: a fixed URL (static factory). Advisory
        // self-heal: no URL yet — the resolver supplies it (and heals a moved hub)
        // on each supervised reconnect.
        ...(agenticCfg
          ? { url: agenticCfg.url, token: agenticCfg.token, credential: agenticCfg.credential }
          : { resolveConfig: resolveAgenticConnectConfig }),
        // Issue #365: send the engine auth (profile Basic / OAuth) on the channel
        // upgrade, re-resolved on every (re)connect so OAuth tokens refresh;
        // same-origin gated (no creds to a foreign host).
        wsAuthHeaders: (wsUrl) => resolveAgenticWsAuthHeaders(wsUrl, { camunda, ...(agenticAuthAliases.lookup(wsUrl) || {}) }),
        // Keep the activity marker's agentic status honest across the single
        // connection's open/drop transitions (#99) — the direct analogue of the
        // retired createWorkChannel onConnect/onDisconnect marker wiring.
        onConnectionState: (state) => {
          if (state === 'connected') markAgentic('connected');
          else markAgentic('disconnected', 'connection dropped');
        },
        logger,
      });
    } catch (err) {
      // Never let endpoint construction stop the worker from doing its job — the
      // agentic plane is best-effort visibility. Record the failure on the marker
      // and run the supervisor with no agenticEndpoint (presence/steer become no-ops).
      agenticEndpoint = null;
      agenticState = { ...agenticState, status: 'disconnected', message: normalizeAgenticMessage(err) };
      writeActivity();
      logger.warn(`  agentic endpoint unavailable (${err?.message || err}); continuing without visibility.`);
    }
  }
  // C3 (#42): the role's live-terminal mode — a full PTY (streamed on the relay
  // lane when a relay session exists, steerable) or a plain pipe. Honors the
  // vocab's per-role opt-in read off the hire profile (`terminal: pty|pipe`),
  // with an env override for a one-off worker (`NANO_AGENTIC_TERMINAL`). The PTY
  // itself is allocated locally regardless of enrollment; relay streaming (and
  // steer-in) only engages when the worker is enrolled (a live agentic endpoint),
  // so without it there's simply no relay tap — the harness still runs on the
  // chosen local transport.
  const envTerminal = (process.env.NANO_AGENTIC_TERMINAL || '').trim().toLowerCase();
  const roleTerminal = (envTerminal === 'pty' || envTerminal === 'pipe')
    ? envTerminal
    : roleTerminalMode(profile);
  if (agenticEndpoint) {
    logger.info(`  live terminal: ${roleTerminal === 'pty' ? 'PTY (streamed + steerable)' : 'pipe (streamed)'} on the supervised connection.`);
  }

  // #110: the role's ACP permission policy (yolo|escalate|filter), resolved with
  // the same env-override-then-profile precedence as terminal. The harness protocol
  // (`envProtocol`/`roleProtocol`/`effectiveProtocol`) is resolved earlier, ahead of
  // the durable-transcript startup diagnostic (issue #289 review).
  // `NANO_AGENTIC_PERMISSION` overrides a one-off worker; otherwise the hire profile
  // decides; else the safe default (yolo). escalate/filter are carried through
  // verbatim — the acp-executor task enforces yolo and interim-handles the reserved
  // policies.
  const envPermission = (process.env.NANO_AGENTIC_PERMISSION || '').trim().toLowerCase();
  const rolePermission = resolveAgenticSetting(envPermission, profile.permission, PERMISSION_MODES, 'yolo');

  // Issue #275 (2): refuse to poll with a command/protocol mismatch. A hire
  // predating the hire-time refusal (or one hand-edited into config.json) can
  // still pair an ACP-mode command (`--acp`) with a transport that pipes plain
  // JSON; starting the worker would let it silently complete every job it takes
  // with no work done. Checked against the EFFECTIVE protocol (env override
  // included) and the full effective args (profile --arg + work-time --arg),
  // before any polling begins. Container sandboxes run pipe-only today regardless
  // of `protocol` (runAgentJob's `void protocol`), so an ACP selector baked into a
  // container profile's command STILL pipes plain JSON to an ACP harness — the
  // same husk. `effectiveHarnessProtocol` reduces a container's protocol to `pipe`
  // so the refusal covers that pipe-only executor too, not just the host (thread
  // 4118327651). `effectiveProtocol` is computed earlier (issue #289 review).
  const startupMismatch = detectProtocolMismatch({ command: profile.command, args: effectiveArgs, protocol: effectiveProtocol });
  if (roleProtocol === 'decide' && isContainer) {
    exitConfigError(logger, `Cannot work "${name}": protocol decide runs nano-coder on the host; it does not combine with sandbox ${sandbox}.`);
  }
  if (startupMismatch) {
    // Non-restartable config failure: under the supervisor this must exit with
    // NANO_EXIT_CONFIG so the daemon stops retrying instead of restart-looping the
    // same refusal (thread 4118560521).
    exitConfigError(logger, `Cannot work "${name}": ${startupMismatch.reason}`);
  }

  // The agent job runner (issue #172 hot-path flip). The single-owner supervisor
  // runtime dispatches each activated job to this `run(job)`; it executes the
  // harness exactly as the retired per-type SDK jobHandler did, but SETTLES via the
  // injected `settle` seam (engine complete/fail) because the plain ActivatedJob
  // carries no SDK `job.complete()/job.fail()`. Capacity (one job per worker), the
  // activation long-polls, the lock lifecycle, and reconcile are all owned by the
  // runtime now — retiring the per-type pollers, the process-wide single-flight,
  // the per-process 1+N reconcile crawl, and the per-job lock extender.
  let settle;
  // Issue #320: per-worker lease fence (NANO_FENCE + fence-check). `checkLease` is
  // bound once the runtime deps are composed (below), like `settle`.
  let checkLease = null;
  const { createFenceRegistry } = await import('./nano-fence.mjs');
  const fences = createFenceRegistry({
    check: (job) => (checkLease ? checkLease(job) : Promise.resolve({ state: 'unknown', error: 'worker not ready' })),
    logger,
  });
  process.once('exit', () => fences.close());
  const runner = {
    // Called by the runtime heartbeat BEFORE it interrupts the run (#320).
    onLeaseLost: (job, reason) => {
      fences.leaseLost(job, reason);
      logger.warn(`[${job.type}] job ${job.jobKey}: lease fence written (${reason})`);
    },
    run: async (job, abortSignal) => {
      const jobType = job.type;
      // #256 review: mark THIS activation's settle in flight BEFORE recordJobStart,
      // so its identity guard is already PROTECTED (present in settleInFlightByKey)
      // when recordJobStart runs its own pruneLastActivation. Otherwise, at the
      // soft-cap boundary the just-inserted guard is still unprotected (this key is
      // not in settleInFlightByKey yet) and — if every OTHER guard is protected by an
      // older interrupted settle — the soft-cap eviction drops THIS newly inserted
      // (unprotected) key, leaving the subsequent settle with no matching identity
      // guard; an interrupted run whose fenced settle then rejects after recordJobEnd
      // clears activeJobs would find no currency proof and silently drop the ghost.
      // Marking first also retains the guard from runner START — not merely once the
      // settle promise begins — so a same-key eviction can't drop it during the awaits
      // BEFORE settlement either. Balanced in the finally (clearSettleInFlight) via the
      // returned per-activation handle, so an older runner's clear removes only ITS
      // marker, never a same-key newer runner's; the guard is then pruned with a time
      // bound + hard ceiling so a never-resolving settle cannot pin it forever.
      const settleMark = markSettleInFlight(String(job.jobKey));
      recordJobStart(job, jobType);
      // Bind the settler to THIS activation's lease token, captured from the job
      // in closure scope. A settlement is fenced with the exact activation that
      // ran — NOT a token re-read from the shared activeJobs map at settle time: a
      // same-key reactivation can overwrite that entry while an interrupted runner
      // is still unwinding, so a map lookup could fence the completion with the
      // WRONG (newer) token and clobber the new activation — the very lease bypass
      // this fence exists to prevent. `job.leaseToken` in the closure cannot drift.
      const settleJob = composeFencedSettleJob(settle, job, recordSettlementPending);
      try {
        logger.info(`[${jobType}] job ${job.jobKey} (instance ${job.processInstanceKey ?? '-'}) → ${buildAgentCommandLine(profile.command, effectiveArgs)}`);

        // #222: setup-abort gate (stage: prompt). If a lock-loss race already won
        // before setup begins, stop now — before the prompt/AgentInstance fetch,
        // repo provisioning, or the first transcript event. Return WITHOUT settling
        // (the lease is lost / the job is being yielded), so no husk is created.
        // This gate sits AHEAD of every pre-setup failure/settlement branch (the
        // disk-budget shed below included): an already-aborted run must return
        // without settling rather than race the force-stop yield with a fail-settle.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'prompt', logger })) return;

        // Disk-budget admission shed: if the engine data root is below the free
        // floor, don't start a container — fail (retryable) so work sheds until
        // the reaper/host frees space.
        if (!isContainer) {
          // #336: a host job writes to the OS temp dir and the agent-runs dir. When
          // either filesystem is nearly full every shell in the job fails, so stop
          // taking work (retryable shed) and say which path is short instead of
          // handing the job to a broken shell.
          const tmpBudget = hostTempBudget({ paths: [tmpdir(), agentRunsRoot()], minFreeBytes });
          if (!tmpBudget.ok) {
            const freeMb = Math.round(tmpBudget.free / 1_048_576);
            // Infrastructure-only shed: the harness never ran, so do NOT consume a
            // retry (a last-retry job would otherwise raise an incident instead of
            // resuming once space is freed).
            const retries = Math.max(1, Number(job.retries) || 1);
            if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'prompt', logger })) return;
            logger.warn(`[${jobType}] job ${job.jobKey} shed — low disk on ${tmpBudget.path} (${freeMb}MB free, floor ${Math.round(minFreeBytes / 1_048_576)}MB); not taking work until space is freed; retries left ${retries}`);
            return settleJob.fail({ errorMessage: `host temp space exhausted: ${tmpBudget.path} has only ${freeMb}MB free`, retries, retryBackOff: 30_000 });
          }
        }
        if (isContainer) {
          const budget = diskBudgetOk(sandbox, minFreeBytes);
          if (!budget.ok) {
            const freeMb = budget.free != null ? Math.round(budget.free / 1_048_576) : '?';
            const retries = Math.max(0, (Number(job.retries) || 1) - 1);
            // #222: diskBudgetOk() runs synchronous Docker probes for container jobs
            // (including a 10s spawnSync), so the abort can flip WHILE we were checking
            // disk. Recheck before the low-disk fail-settle: an already-lost lease must
            // return WITHOUT settling (yield the job) rather than be clobbered into a
            // retryable provisioning failure that races the force-stop yield.
            if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'prompt', logger })) return;
            logger.warn(`[${jobType}] job ${job.jobKey} shed — low disk (${freeMb}MB free); retries left ${retries}`);
            return settleJob.fail({ errorMessage: `disk budget exceeded (only ${freeMb}MB free)`, retries, retryBackOff: 30_000 });
          }
        }

        // Live agent prompt (issue #63): if the job declares a `linkName: prompt`
        // linked resource, fetch its LATEST deployed content and use it as the
        // base prompt (it wins over the header-baked task.prompt). A declared
        // prompt resource that can't be fetched is a provisioning failure — fail
        // (retryable) rather than run an agent with an empty prompt.
        let promptResourceKey = null;
        let basePromptOverride;
        let promptFetchError = null;
        try {
          // Fetch the prompt from the broker the SDK client is connected to,
          // deriving base URL + auth from that client (not restConfig, whose base
          // defaults to localhost) — the resourceKey is broker-local. The base is
          // invariant, so reuse the once-at-startup linkedPromptBase and let the
          // resolver only compute per-job auth headers (no per-job config.json read).
          const promptSource = await resolveLinkedPromptSource(camunda, process.env, { baseUrl: linkedPromptBase });
          const linked = await resolveLinkedPrompt(job.customHeaders ?? {}, {
            baseUrl: promptSource.baseUrl || restConfig.baseUrl,
            authHeaders: promptSource.authHeaders,
            token: restConfig.token,
          });
          if (linked) {
            basePromptOverride = linked.basePrompt;
            promptResourceKey = linked.resourceKey;
            logger.info(`[${jobType}] job ${job.jobKey} base prompt from linked resource key ${promptResourceKey} (linkName=${linked.linkName}, ${Buffer.byteLength(String(basePromptOverride), 'utf8')} bytes)`);
          }
        } catch (err) {
          // Capture — don't settle here. The prompt fetch above is AWAITED, so a
          // lock-loss race can win DURING it (surfacing as either a rejection here
          // or a value that then reaches the missing-secret settlement below). Defer
          // the settlement past the post-await abort recheck so an aborted run
          // returns WITHOUT settling rather than racing the force-stop yield.
          promptFetchError = err;
        }

        // #222: recheck after the awaited prompt fetch (stage: prompt) — before the
        // prompt-fetch failure settlement above OR the missing-secret settlement
        // below. An abort that landed during the await returns WITHOUT settling.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'prompt', logger })) return;
        if (promptFetchError) {
          const err = promptFetchError;
          const retries = Math.max(0, (Number(job.retries) || 1) - 1);
          const msg = err instanceof ProvisionError ? err.message : `prompt resource fetch failed: ${err.message}`;
          logger.warn(`[${jobType}] job ${job.jobKey} not provisioned — ${msg}; retries left ${retries}`);
          return failProvisioningJob(settleJob, { errorMessage: msg, retries, retryBackOff: 15_000 }, { logger, label: `[${jobType}] job ${job.jobKey}`, signal: abortSignal });
        }

        // Assemble + normalize the task envelope from headers (defaults) and
        // variables (overrides), then resolve any secrets it references.
        const envelope = normalizeTaskEnvelope(job.customHeaders ?? {}, job.variables ?? {}, { basePromptOverride });
        // One credential snapshot per activation (Copilot review on #319): the
        // secrets file is re-read fresh between jobs, but within a job the
        // harness-forwarded secrets and provisioning's clone token must come
        // from the SAME read, so a mid-setup rotation can't split them.
        const jobSecretResolver = snapshotSecretResolver(secretResolver);
        const activationCredValues = [primedGhAuthTokenValue()].filter(Boolean);
        const { resolved, missing, names, ghFallback = [] } = await resolveJobSecrets(jobSecretResolver, envelope);
        // #470 review: retain activation-time credentials across later rotation.
        // Only the GitHub credential names + authRef: other secretRefs (e.g. a
        // model API key) must survive the scrub.
        for (const v of [primedGhAuthTokenValue(), ...activationSecretCredValues(resolved, envelope)]) if (typeof v === 'string' && v) activationCredValues.push(v);
        // #222: recheck after the awaited secret resolution (stage: secrets) —
        // resolveJobSecrets AWAITS the gh-cache-miss forced refresh, so a
        // force-stop / lease loss can win DURING that await. Gate BEFORE the
        // missing-secret settlement below so an abort that landed mid-resolve
        // returns WITHOUT settling (which would race the force-stop yield),
        // mirroring the post-prompt-fetch gate above.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'secrets', logger })) return;
        if (missing.length > 0) {
          const retries = Math.max(0, (Number(job.retries) || 1) - 1);
          const msg = formatMissingSecretsMessage(missing, secretResolver);
          logger.warn(`[${jobType}] job ${job.jobKey} not provisioned — ${msg}; retries left ${retries}`);
          // #467: stop leasing until the secret resolves again (preflight).
          if (typeof onMissingSecrets === 'function') { try { onMissingSecrets(missing, missing.filter((n) => !ghFallback.includes(n))); } catch { /* best effort */ } }
          return failProvisioningJob(settleJob, { errorMessage: msg, retries }, { logger, label: `[${jobType}] job ${job.jobKey}`, signal: abortSignal });
        }

        // #130: per-task liveness overrides. Precedence: envelope override →
        // worker-flag default → built-in default, each clamped to a sane max so
        // a task can't request an unbounded window. Absent envelope fields leave
        // the worker-flag behaviour unchanged. These drive the harness idle
        // liveness (idle/recovery/hard-cap) so a JVM-heavy task can widen its own
        // window without a global flag change. NOTE: after the hot-path flip
        // (#172) the broker lock cadence/window is owned by the supervisor
        // runtime dispatch config at the worker level (the `dispatch` config's
        // `recoveryWindowMs` / `extendIntervalMs`), so a per-task override no
        // longer widens the broker lock window — only the harness liveness.
        const {
          idleTimeoutMs: effectiveIdleTimeoutMs,
          recoveryWindowMs: effectiveRecoveryWindowMs,
          hardCapMs: effectiveHardCapMs,
        } = resolveLivenessOverrides(envelope.task, { idleTimeoutMs, recoveryWindowMs, hardCapMs });
        if (
          effectiveIdleTimeoutMs !== idleTimeoutMs ||
          effectiveRecoveryWindowMs !== recoveryWindowMs ||
          effectiveHardCapMs !== hardCapMs
        ) {
          logger.info(`[${jobType}] job ${job.jobKey} liveness (envelope override) → idle timeout: ${effectiveIdleTimeoutMs}ms; recovery window: ${effectiveRecoveryWindowMs}ms; hard cap: ${effectiveHardCapMs > 0 ? `${effectiveHardCapMs}ms` : 'off'}`);
        }

        // Decision workers (protocol decide): one `nano-coder --decide -` run
        // answers the job; no workspace, git, AgentInstance, result nudge or
        // empty-job guard. The task prompt is the decision document.
        if (roleProtocol === 'decide') {
          // #431: decision runs are host subprocesses too — same private
          // C8CTL_DATA_DIR + tamper check, failing closed when it can't be made.
          let decideDir = null;
          try { mkdirSync(workerNsDir, { recursive: true }); decideDir = mkdtempSync(join(workerNsDir, 'res-')); liveRunDirs.add(decideDir); } catch { decideDir = null; }
          const decideC8ctlEnv = prepareJobC8ctlDataDir(jobC8ctlDataDirFor({ resultDir: decideDir }));
          if (!decideC8ctlEnv.C8CTL_DATA_DIR) {
            if (decideDir) { try { rmSync(decideDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(decideDir); }
            const retries = Math.max(1, Number(job.retries) || 1);
            logger.warn(`[${jobType}] job ${job.jobKey} shed — could not create a private C8CTL_DATA_DIR; refusing to run against the host c8ctl state; retries left ${retries}`);
            return settleJob.fail({ errorMessage: 'could not create a private C8CTL_DATA_DIR for the job', retries, retryBackOff: 30_000 });
          }
          const decideHostDir = hostC8ctlDataDir();
          const decideHostBefore = fingerprintC8ctlState(decideHostDir);
          let settlement;
          try {
          settlement = await runDecideJob(profile, job, {
            envelope,
            args: effectiveArgs,
            // #470 review: unmerged layers so setup/resolved overrides can't hide an aliased credential.
            credentialEnvLayers: [profile.env, workEnv, envelope?.setup?.env, resolved],
            secretsFile: jobSecretResolver?.filePath,
            fileSnapshot: jobSecretResolver?.fileSnapshot,
            activationCredValues,
            env: {
              ...providerTimeoutEnv(effectiveIdleTimeoutMs),
              ...normalizeEnvMap(profileEnv),
              ...normalizeEnvMap(envelope?.setup?.env),
              ...resolved,
              ...decideC8ctlEnv,
            },
            timeoutMs: effectiveHardCapMs > 0 ? effectiveHardCapMs : undefined,
            idleTimeoutMs: effectiveIdleTimeoutMs,
            recoveryWindowMs: effectiveRecoveryWindowMs,
            abortSignal,
            logger,
            logPrefix: `[${jobType}] job ${job.jobKey}`,
          });
          } finally {
            const { changes, restored } = checkC8ctlTamper(decideHostDir, decideHostBefore);
            if (changes.length) logger.warn(c8ctlTamperMessage({ jobType, jobKey: job.jobKey, repo: envelope?.repository?.url ? redactToken(envelope.repository.url) : null, dir: decideHostDir, changes, restored }));
            try { rmSync(decideDir, { recursive: true, force: true }); } catch { /* best effort */ }
            liveRunDirs.delete(decideDir);
          }
          if (settlement.kind === 'aborted') return;
          if (settlement.kind === 'complete') return settleJob.complete(settlement.variables);
          return settleJob.fail(settlement.fail);
        }

        const runId = randomUUID();
        if (isContainer) liveRunIds.add(runId);

        // #222: setup-abort gate (stage: agent-instance). The prompt fetch above
        // awaited the broker, so a lock-loss race may have won during it. Stop
        // before minting the durable AgentInstance (a side effect) and return
        // without settling; release the just-allocated container run id.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'agent-instance', logger })) {
          if (isContainer) liveRunIds.delete(runId);
          return;
        }

        // #194: durable engine-native AgentInstance producer. For an `external`
        // agent job (one carrying the activation's lease token + elementInstanceKey)
        // mint an AgentInstance now — lease-gated on THIS activation — seeding the
        // concrete definition (model/provider/systemPrompt) from the worker/model
        // and task prompt. Correlated on the elementInstanceKey, so a reactivation
        // (ask-a-question loop) folds into the SAME instance rather than a second.
        // Entirely best-effort and orthogonal to job completion: a mint failure (or
        // the kill-switch NANO_AGENT_INSTANCE=off) leaves the harness path unchanged.
        // Each ACP `session/update` is fed to `producer.ingest` (wired via runOpts'
        // `onAcpUpdate`), which appends the translated turn to AgentHistory; on job
        // end the instance is driven to COMPLETED (success only) — `job.complete`
        // fires exactly as before regardless.
        let agentInstanceProducer = null;
        // #222: shared teardown for EVERY setup-abort return branch after the
        // producer has been created. There is no delete verb for a minted instance,
        // so `discard()` the producer: it makes it permanently inert (dropping any
        // late/in-flight create so an abandoned run can't mint an orphaned instance
        // after we return) and drains already-queued appends — WITHOUT driving a
        // COMPLETED update (that would try to complete an instance for a run being
        // yielded for retry). Covers BOTH an active producer AND a retry-pending one
        // whose armed create could otherwise settle late. Every abort branch below
        // (agent-instance, repo-provisioning entry, the provisionRepo-catch abort,
        // and relay-open) routes through this so none leaves the producer un-discarded.
        const discardAgentInstanceProducer = async () => {
          if (agentInstanceProducer?.active || agentInstanceProducer?.retryPending) {
            try { await agentInstanceProducer.discard(); } catch { /* best effort */ }
          }
        };
        const agentInstanceOff = String(process.env.NANO_AGENT_INSTANCE || '').trim().toLowerCase() === 'off';
        // #229: correlation stamp for the decision-point + outer-catch logs below,
        // so the AgentInstance producer lifecycle can be joined to the relay/git/job
        // channels (elementInstanceKey + processInstanceKey today live only on the
        // job, never on these lines).
        const aiCorr = `job ${job.jobKey} eik ${job.elementInstanceKey ?? '?'} pik ${job.processInstanceKey ?? '?'}`;
        if (!agentInstanceOff && isExternalAgentJob(job)) {
          maybeProbeAgentCliVersion();
          // #257 review: the synchronous CLI `--version` probe above can block for up
          // to its timeout on the FIRST external activation. A force-stop/lease-loss
          // can win that race while spawnSync is blocked, so re-check the setup-abort
          // gate before minting the durable AgentInstance — otherwise an already-aborted
          // run would call activate() and mint an instance/transcript that is then
          // immediately orphaned (the post-activate gates run too late to prevent the
          // create). Mirrors the pre-probe agent-instance gate above.
          if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'agent-instance', logger })) {
            if (isContainer) liveRunIds.delete(runId);
            return;
          }
          agentInstanceProducer = createAgentInstanceProducer({ camunda, job, profile, envelope, logger, runtimeVersion: pluginVersion, agentCliVersion });
          try {
            // `createAgentInstanceProducer` always returns an object — including a
            // DISABLED facade when the host SDK lacks createAgentInstance/
            // updateAgentInstance. Report based on the ACTUAL activation outcome
            // (`active`), not the mere fact a producer object exists, so an
            // unavailable/rejected producer doesn't masquerade as a usable one and
            // leave the no-transcript cause silent.
            const active = await agentInstanceProducer.activate();
            if (active) {
              logger.info(`[${jobType}] AgentInstance producer active for external agent job (${aiCorr}).`);
            } else if (agentInstanceProducer.retryPending) {
              logger.info(`[${jobType}] AgentInstance producer not yet active for external agent job (${aiCorr}) — the initial createAgentInstance did not mint a key in time (transient rejection, no-key response, or bounded-out create), but the create stays armed to retry on the ACP hot path, so a run that recovers can still record a durable transcript (job completion unaffected).`);
            } else {
              // #289: report WHICH precondition failed (SDK create, SDK update, ACP
              // classifier, or not-external) plus the host SDK versions, instead of
              // merging the causes into one opaque line — so the no-transcript cause is
              // root-causable from this line alone. A PERMANENT create rejection (a 4xx
              // the engine will never mint on retry) is NOT a construction-time
              // precondition failure — activation WAS attempted and permanently
              // rejected — so report it distinctly rather than as "activation not
              // attempted: unknown precondition" (issue #289 review).
              const rejectedStatus = agentInstanceProducer.permanentlyRejected;
              if (rejectedStatus != null) {
                logger.info(`[${jobType}] AgentInstance producer unavailable for external agent job (${aiCorr}) — activation attempted but permanently rejected (HTTP ${rejectedStatus}); host SDK: ${formatHostSdkInfo(hostSdkInfo)}; continuing without a durable transcript (job completion unaffected).`);
              } else {
                const reason = agentInstanceProducer.unavailableReason || 'unknown precondition';
                logger.info(`[${jobType}] AgentInstance producer unavailable for external agent job (${aiCorr}) — activation not attempted: ${reason}; host SDK: ${formatHostSdkInfo(hostSdkInfo)}; continuing without a durable transcript (job completion unaffected).`);
              }
            }
          } catch (err) {
            logger.warn(`[${jobType}] AgentInstance producer activate() threw (${aiCorr}) — ${oneLineLog(err?.message || err)}; continuing without a durable transcript (job completion unaffected).`);
          }
        } else {
          logger.debug?.(`[${jobType}] AgentInstance producer skipped (${aiCorr}) — ${agentInstanceOff ? 'NANO_AGENT_INSTANCE=off' : 'not an external agent job (no lease token / elementInstanceKey)'}.`);
        }

        // #222: recheck after the awaited activate() (stage: agent-instance). The
        // pre-activate gate above only guards ENTRY; `activate()` then awaits an
        // uncancellable createAgentInstance round-trip, so a lock-loss race can win
        // DURING it (and a pending create may still mint a durable instance). Recheck
        // BEFORE the later setup-failure settlements (the malformed-repository refusal
        // below and the repo-provisioning path) so an aborted run returns WITHOUT
        // settling. There is no delete verb for a minted instance, so `discard()` the
        // producer: it makes it permanently inert (dropping any late create so an
        // abandoned run can't mint an orphaned instance after we return) and drains
        // already-queued appends — WITHOUT driving a COMPLETED update (that would try
        // to mint/complete an instance for a run being yielded for retry). This covers
        // BOTH an active producer AND a retry-pending one whose in-flight/armed create
        // could otherwise settle late and mint after the abort path returned.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'agent-instance', logger })) {
          await discardAgentInstanceProducer();
          if (isContainer) liveRunIds.delete(runId);
          return;
        }

        // #239: engine-transcript resume. On a re-activation the durable
        // AgentInstance transcript (minted above, #194) already holds the prior
        // instance's work, so instead of cold-rerunning we fetch it and SEED the
        // harness prompt with a rendered continuation — turning an at-least-once
        // re-delivery into a continuation, not a duplicate. The transcript carries the
        // reasoning/steps so the resumed agent doesn't repeat completed work.
        //
        // COMMITTED work is recovered from the pushed branch only when this activation
        // RE-CHECKS-OUT the exact branch the prior one pushed its commits onto. That is a
        // SINGLE exact invariant: `repository.ref` names a stable non-base branch AND
        // `branch.create` names that SAME branch (`create === ref`). The clone lands the
        // workspace on `ref` (prior commits present), and provisionRepo's honored
        // `git checkout -B <create>` is then a NO-OP that keeps the workspace on it and
        // pushes it back. It does NOT hold when `create !== ref` (a `checkout -B <create>`
        // off the FRESHLY re-cloned base HEAD never fetches an existing remote `<create>`,
        // so prior commits on it are absent), nor for a `ref`-only push job (provisionRepo
        // cuts a fresh per-activation `nano/agent-work/<base>-<runId>` fallback, so the
        // commits land on a DIFFERENT branch than `ref` and the next clone lacks them),
        // nor for a base-like ref/create, repo-less, `branch.push=false`, or
        // `repository.sha`-detached job. All those degrade to a transcript-only
        // continuation, which the seeded prompt states honestly (`seedResumeEnvelope` →
        // `envelopeHasPushedBranch` gates the recovery text on `create === ref`, non-base).
        // Carrying the prior `workingBranch` across reactivations (or a full prior-branch
        // resolve+checkout) is the later isolated-context increment; uncommitted deltas
        // from the prior run are not recovered in any case.
        //
        // The gating + best-effort read/seed live in `resolveEffectiveEnvelope`
        // (unit-tested) so this wiring stays a thin call; a read failure /
        // no-prior-work / an SDK without a read surface / the NANO_AGENT_RESUME=off
        // kill switch all fall through to the legacy cold rerun with
        // `effectiveEnvelope === envelope`.
        let effectiveEnvelope = envelope;
        // The prior run's recorded plan, handed to an ACP harness that advertises
        // `agentCapabilities._meta.planSeed` (see spawnCaptureAcp). Null on a cold run.
        let resumePlan = null;
        {
          // Only resume when the producer is actually LIVE (active or retry-armed). An
          // inert producer (host SDK lacks create/updateAgentInstance, ACP classifier
          // unavailable, or activate() threw) records NO new turns, so seeding from a
          // prior transcript would leave the SAME stale transcript for the next
          // reactivation to replay — repeating side effects. Gate resume off it exactly
          // like NANO_AGENT_INSTANCE=off (review round 4).
          const producerUnavailable = !(agentInstanceProducer?.active || agentInstanceProducer?.retryPending);
          const resumed = await resolveEffectiveEnvelope({ envelope, job, camunda, agentInstanceOff, producerUnavailable, containerMode: isContainer, logger });
          effectiveEnvelope = resumed.envelope;
          resumePlan = resumed.plan ?? null;
          if (resumed.resumed) {
            logger.info(`[${jobType}] resuming from prior engine transcript (${aiCorr}) — ${resumed.historyCount} history turn(s) read from the prior run and rendered into the harness prompt (some non-content turns, e.g. CONFIGURATION, are elided); continuing from the last pushed commit when the branch identity is stable (uncommitted deltas from the prior run are not recovered).`);
          }
        }

        // #239 (post-resume abort recheck): `resolveEffectiveEnvelope` above awaits an
        // eventually-consistent transcript READ that can last up to ~10s and is not itself
        // cancellable. The #222 recheck above only guards the `activate()` await; without a
        // recheck HERE, a force-stop / lease-loss that wins DURING the transcript read would
        // fall through to the malformed-repository `settleJob.fail` path below, racing the
        // supervisor's yield and leaving the just-activated AgentInstance producer
        // undiscarded. Recheck, discard the producer, and return WITHOUT settling.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'agent-instance-resume', logger })) {
          await discardAgentInstanceProducer();
          if (isContainer) liveRunIds.delete(runId);
          return;
        }

        // Fail-closed on a half-specified repository envelope (issue #129,
        // hardening 2): a `repository` block that declares intent (any field set)
        // but whose `url` is absent or not a usable clone target almost always
        // means an orchestrator bug. Refuse the job LOUDLY (retryable) instead of
        // silently degrading to a launch/temp cwd and running an agent with no
        // repo where one was expected. A task with NO `repository` block at all
        // is legitimately repo-less and takes the temp-cwd default below.
        // Container runs don't provision a host repo (cloning is a later
        // increment), so this gate is host-only, mirroring `hasRepo`.
        if (!isContainer) {
          const repoIntent = classifyRepoEnvelope(job.customHeaders ?? {}, job.variables ?? {});
          if (repoIntent.malformed) {
            const retries = Math.max(0, (Number(job.retries) || 1) - 1);
            const why = repoIntent.url
              ? `repository.url ${JSON.stringify(repoIntent.url)} is not a usable clone target`
              : 'repository.url is missing';
            const msg = `incomplete repository envelope — ${why}; refusing to run in the launch/temp cwd (likely an orchestrator bug emitting a half-specified repository block)`;
            logger.warn(`[${jobType}] job ${job.jobKey} not provisioned — ${msg}; retries left ${retries}`);
            return failProvisioningJob(settleJob, { errorMessage: msg, retries, retryBackOff: 15_000 }, { logger, label: `[${jobType}] job ${job.jobKey}`, signal: abortSignal });
          }
        }

        // Host git provisioning (increment 2a): sandbox=none + a repository →
        // clone into a throwaway workspace, run the harness there, then push +
        // reconcile the agent PR. Container-side cloning is a later increment.
        const hasRepo = !isContainer && !!envelope.repository?.url;
        let runDir = null;
        let provisioned = null;
        // #222: setup-abort gate (stage: repo-provisioning). The AgentInstance
        // activate above awaited the broker, so a lock-loss race may have won.
        // Stop BEFORE cloning/branching (the first repo side effects) and return
        // without settling; release the just-allocated container run id.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'repo-provisioning', logger })) {
          // #222: an active/retry-pending producer minted before this gate must be
          // made inert too — otherwise a late create resolves after we return and
          // mints an orphaned AgentInstance, while an active one is never finalized.
          await discardAgentInstanceProducer();
          if (isContainer) liveRunIds.delete(runId);
          return;
        }
        // The broker activation lock is owned by the single-owner runtime's dispatch
        // lifecycle (supervisor/src/dispatch.ts): it extends the winner to the
        // recovery window BEFORE this runner starts and heartbeats it on a Schedule
        // for the whole run, so the retired per-job startLockExtender is gone here.
        let cwd;
        let extraEnv;
        let repoToken = null;
        let repoCredentialSource = null;
        if (hasRepo) {
          const provider = envelope.repository.provider || 'github';
          const authRef = envelope.repository.authRef;
          // Resolve the credential AND its source once: the source gates whether
          // a later auth failure may fall back to the operator's `gh auth token`
          // (only a 'gh-cache' token may — never an explicit GITHUB_TOKEN or a
          // custom authRef; Copilot review on #293).
          const cred = githubCloneTokenWithSource({ provider, authRef, secretResolver: jobSecretResolver });
          repoToken = cred.token; // absent → anonymous clone
          if (typeof repoToken === 'string' && repoToken) activationCredValues.push(repoToken);
          repoCredentialSource = cred.source;
          try {
            mkdirSync(workerNsDir, { recursive: true });
            runDir = mkdtempSync(join(workerNsDir, 'run-'));
            liveRunDirs.add(runDir);
            provisioned = provisionRepo({ envelope, token: repoToken, runDir, runId, timeoutMs: cloneTimeoutMs, logger, corr: aiCorr, abortSignal, credentialSource: repoCredentialSource });
            // #293: provisioning's clone auth-retry may have ROTATED the token
            // (adopting the fresh gh token into the workspace's askpass env).
            // Adopt that effective credential for the rest of the job —
            // finalizeGit's push/PR-reconcile and the checkpoint GC/ref-delete
            // askpass — so they don't keep failing with the stale pre-provision
            // token (Copilot review on #293).
            if (provisioned.effectiveToken) repoToken = provisioned.effectiveToken;
            if (provisioned.credentialSource) repoCredentialSource = provisioned.credentialSource;
            // #293: when the rotation above swapped a gh-cache credential, the
            // `resolved` secret map (built pre-provisioning, forwarded to the
            // harness as `secretEnv`) still holds the STALE token — sync it so an
            // allowPr harness's own gh/git runs use the credential provisioning
            // just adopted, not the one the clone proved dead (Copilot review on
            // #293). No-op for an env/custom identity, an unchanged token, or a
            // key the job never forwarded.
            applyRotatedGhCredential({ resolved, provider, authRef, source: repoCredentialSource, token: repoToken });
            if (provisioned.baseFetchError) {
              logger.warn(`[${jobType}] job ${job.jobKey} base fetch failed (${aiCorr}) — ${oneLineLog(provisioned.baseFetchError)}; base...head diffs may be unavailable`);
            }
            cwd = provisioned.workspaceDir;
            extraEnv = {
              AGENT_WORKSPACE: provisioned.workspaceDir,
              AGENT_REPO_URL: provisioned.remote,
              AGENT_REPO_BRANCH: provisioned.workingBranch || '',
              AGENT_REPO_REF: provisioned.ref || '',
              // The fetched base ref (e.g. `origin/main` or a base sha) for
              // computing `git diff <base>...HEAD`; empty when none was requested
              // or the base fetch failed (see provisioned.baseFetchError).
              AGENT_REPO_BASE: provisioned.base || '',
              // Pin the harness's commit identity to the resolved (placeholder-
              // sanitized) committer so the agent's own `git commit` can't be
              // hijacked by a placeholder GIT_AUTHOR_* inherited from process.env
              // (git honours these over user.name/user.email config). Layered via
              // extraEnv so they override any inherited placeholder in harnessEnv.
              GIT_AUTHOR_NAME: provisioned.committer.name,
              GIT_AUTHOR_EMAIL: provisioned.committer.email,
              GIT_COMMITTER_NAME: provisioned.committer.name,
              GIT_COMMITTER_EMAIL: provisioned.committer.email,
            };
          } catch (err) {
            if (runDir) { try { rmSync(runDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(runDir); }
            if (isContainer) liveRunIds.delete(runId);
            // #222: guard the abort/error exit BEFORE settling. `provisionRepo` runs
            // blocking spawnSync clone/fetch/checkout ops and only observes the signal
            // BETWEEN them, so a lock-loss race that won mid-clone surfaces here as a
            // throw. If the run was aborted, return WITHOUT settling (the run-dir is
            // already reaped above) rather than fail-settle and race the force-stop
            // yield. The throwaway clone is the only residue, and it is reaped.
            if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'repo-provisioning', logger })) { await discardAgentInstanceProducer(); return; }
            const retries = Math.max(0, (Number(job.retries) || 1) - 1);
            const msg = err instanceof ProvisionError ? err.message : `provisioning error: ${err.message}`;
            // #229: include the correlation keys — a clone/checkout failure occurs
            // before provisionRepo reaches either branch-decision log, so this is the
            // ONLY git-provisioning signal and must be joinable to the other channels.
            // Normalize ONLY the logged value to one line (git stderr/stdout preserved
            // by gitErrorDetail is multiline) so continuation lines can't split this
            // correlated record; the settlement error below keeps the full detail.
            logger.warn(`[${jobType}] job ${job.jobKey} not provisioned (${aiCorr}) — ${oneLineLog(msg)}; retries left ${retries}`);
            return failProvisioningJob(settleJob, { errorMessage: msg, retries, retryBackOff: 15_000 }, { logger, label: `[${jobType}] job ${job.jobKey}`, signal: abortSignal });
          }
        } else if (!isContainer) {
          // Repo-less host job (issue #129, hardening 1): nothing is provisioned,
          // so default the agent's cwd to a fresh, empty `run-*` dir under the
          // runs root instead of leaving it undefined (which inherits the
          // worker's launch dir and lets stray scratch files / a `git init`
          // pollute it — or worse, an agent `cd` into a shared checkout). Track
          // it in `liveRunDirs` and let the SAME `finally` below reap it, reusing
          // the existing run-dir lifecycle — the only difference from the
          // provisioned path is an EMPTY workspace.
          //
          // Hygiene, not a sandbox: the agent runs as the user with full
          // filesystem access, so an empty cwd does not CONFINE it (it can still
          // `cd` to a known absolute path). True confinement is the container
          // increment; a provisioned repository envelope stays the preferred path.
          try {
            mkdirSync(workerNsDir, { recursive: true });
            runDir = mkdtempSync(join(workerNsDir, 'run-'));
            liveRunDirs.add(runDir);
            cwd = runDir;
          } catch (err) {
            if (runDir) { try { rmSync(runDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(runDir); runDir = null; }
            const retries = Math.max(0, (Number(job.retries) || 1) - 1);
            const msg = `could not create a temp workspace under the worker namespace: ${err.message}`;
            logger.warn(`[${jobType}] job ${job.jobKey} not provisioned — ${msg}; retries left ${retries}`);
            return failProvisioningJob(settleJob, { errorMessage: msg, retries, retryBackOff: 15_000 }, { logger, label: `[${jobType}] job ${job.jobKey}`, signal: abortSignal });
          }
        }

        let result;
        let gitResult = null;
        // #229: a finalizeGit throw is an ERROR outcome even though `result.ok` was
        // true — track it so the relay close reason below is 'error', not 'normal'.
        let gitFinalizeFailed = false;
        // #229: track whether the run + finalization actually ran to completion. The
        // relay close reason must NOT be inferred from `result` alone: if
        // runAgentJob (or any later step) throws before `result` is assigned, the
        // finally runs with `result === undefined` and would mislabel an ERRORED run
        // as a `normal` close. This flag flips true only once we reach the end of the
        // try body, so an early throw is correctly reported as `error`.
        let runCompleted = false;
        let discardCheckpointOnAck = false;
        // #282: settlement-scoped. The empty-job guard reads this AFTER the run
        // try/finally below has closed, so it must be declared here — declaring it
        // inside the try left it out of scope at the guard and threw a
        // ReferenceError that dropped every successful job whose AgentInstance
        // producer was unavailable (so `appendedTurns` was undefined and the `||`
        // did not short-circuit). See the drainBounded call site for its meaning.
        let preGuardDrainTimedOut = false;
        // #264: whether a TERMINAL WIP checkpoint decision (abort/failed flush, or the
        // success-path stop) was already taken on the normal control flow. If the run
        // throws before any of those (e.g. runAgentJob rejects), the finally below
        // performs a last-chance `failed` flush so edits since the last periodic
        // checkpoint are not lost.
        let checkpointFinalized = false;
        // #296 (F8/F9): set on the worker force-stop path so the `finally` below bounds
        // its `close()` drain to the same FORCE_STOP_RECOVERY_MS budget — a force-stop
        // must never be held past the supervisor's SIGKILL backstop by the (up to
        // 120s) GC sweep. The in-flight checkpoint git is cancelled by the recovery
        // DEADLINE (checkpointing.abortRecovery(), fired from the force-stop block),
        // not the job's abortSignal, so the chain settles on its own after we stop
        // awaiting while recovery can still run after the harness abort.
        let forceStopping = false;
        // #296: the SINGLE absolute force-stop deadline (set when the force-stop
        // recovery block begins). The recover race AND the `finally`'s close() drain
        // BOTH bound against it, so recovery + cleanup together fit inside ONE
        // FORCE_STOP_RECOVERY_MS window rather than consuming it twice (recovery race,
        // then an independent close() wait) and risking a SIGKILL during cleanup
        // (Copilot review on #296). 0 until a force-stop begins.
        let forceStopDeadline = 0;
        // #295: the durable recovery ref (and SHA) a preserveRecovery() pushed on an
        // SLA cancellation / failed run, surfaced in the job outcome (io.nanobpm.agentResult)
        // — but ONLY on the failed/SLA-cancel path, which settles normally and so reaches
        // buildResultEnvelope. A FORCE-STOPPED run is yielded (settle.fail, retries
        // preserved) and returns early below WITHOUT an outcome envelope, so its
        // recoveryRefInfo is intentionally NOT reported there (Copilot review on #295).
        let recoveryRefInfo = null;
        // The per-job live-terminal relay session (issue #173): streams this job's
        // harness terminal over the single-owner supervisor's ONE multiplexed host
        // connection, keyed by this worker's instance + the jobKey, and accepts
        // cockpit steer-in fanned back to this job's PTY by the runtime's steer
        // router. Only when the worker is enrolled (a live agentic plane); closed
        // in the finally so its steer subscription never leaks across jobs.
        // #222: setup-abort gate (stage: relay-open). This is the last gate before
        // `relaySessionFor` emits `lifecycle/open` — the FIRST transcript event and
        // the source of the empty transcript husk this issue targets. If a lock-loss
        // race won during provisioning, stop here: never open the relay session (no
        // husk), reap the throwaway clone/run dir so no stale workspace is left, and
        // return without settling. Runs BEFORE the try/finally below, so the run-dir
        // reaping is done inline here.
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'relay-open', logger })) {
          // #222: after repository setup the producer may be active/retry-pending, so
          // discard it before returning too — a late create would otherwise mint an
          // orphaned instance after the runner exits, and an active one stays
          // unfinalized. This return only reaped the run dir before.
          await discardAgentInstanceProducer();
          if (runDir) { try { rmSync(runDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(runDir); }
          if (isContainer) liveRunIds.delete(runId);
          return;
        }

        // #264: WIP checkpoints (NANO_AGENT_CHECKPOINT=auto|on|off, default auto). Restore a prior
        // attempt's snapshot into the fresh clone, then snapshot the workspace to
        // `refs/nano/wip/<elementInstanceKey>` as the run progresses. Best-effort:
        // any failure logs and degrades to the transcript-only resume.
        // #431: live env shared with the checkpoint git runners (read at each spawn), so
        // the private C8CTL_DATA_DIR prepared below reaches checkpoint `git add -A`.
        const checkpointGitEnv = {};
        const checkpointing = await setupWorkspaceCheckpoints({ provisioned, envelope, token: repoToken, secretValues: Object.values(resolved || {}), job, jobType, runId, camunda, logger, corr: aiCorr, abortSignal, liveEnv: checkpointGitEnv });
        // #264 cancellation contract: setup does cancellable git work (fetch/restore)
        // and may start a background GC + live checkpointer. If a lock-loss/force-stop
        // won during that await, stop here before opening the relay/harness so a
        // released slot never proceeds into the runner path or overlaps the next
        // activation. (setupWorkspaceCheckpoints already declined to start GC/the
        // checkpointer on an observed abort, so there is nothing to tear down.)
        if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'relay-open', logger })) {
          // A checkpointer may have been created just before the abort landed; stop
          // it (and drain its GC) so no snapshot timer or sweep overlaps the next
          // activation on the about-to-be-reaped workspace.
          if (checkpointing?.close) { try { await checkpointing.close(); } catch { /* best effort */ } }
          await discardAgentInstanceProducer();
          if (runDir) { try { rmSync(runDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(runDir); }
          if (isContainer) liveRunIds.delete(runId);
          return;
        }
        if (checkpointing?.restored) effectiveEnvelope = withCheckpointNote(effectiveEnvelope, checkpointing.restored);
        const checkpointer = checkpointing?.checkpointer ?? null;
        if (checkpointer) liveCheckpointers.add(checkpointer);

        let relaySession = null;
        if (agenticPlane) {
          // #229: thread the correlation join keys + a lazy AgentInstance-key getter
          // so the relay's open/close/first-update logs can be reconciled against the
          // engine (AgentInstance), job and git channels.
          relaySession = agenticPlane.relaySessionFor(job.jobKey, {
            elementInstanceKey: job.elementInstanceKey,
            processInstanceKey: job.processInstanceKey,
            agentInstanceKey: () => agentInstanceProducer?.agentInstanceKey,
          });
        }
        // Private structured-result channel: hand the agent a file (outside any
        // repo clone so it can't be `git add`ed) to write its job-result vars to.
        let resultDir = null;
        let resultFile = null;
        let fenceToken = null;
        let fenceEnv = null;
        let jobTmpDir = null;
        let jobTmpPath = null;
        let jobTmpAlias = null;
        let jobBuildDir = null; // #413: class-1 per-run build output
        let jobBuildEnv = {};
        let jobSccacheSocket = null;
        let jobLiveMarker = null;
        let jobC8ctlEnv = {}; // #431: private C8CTL_DATA_DIR for the harness tree
        let lastPrCreateAttempt = null; // #477
        let ghBroker = null; // #433: per-job gh broker (shim on PATH, real gh in the worker)
        let ghBrokerEnv = {};
        let ghStripEnv = []; // #433: token env names removed from a brokered harness
        let hostC8ctlDir = null;
        let hostC8ctlBefore = null;
        // Idempotent: every exit path (success, abort, exception, preserved run dir).
        const releaseJobBuildEnv = async () => {
          if (jobSccacheSocket) {
            const sock = jobSccacheSocket; jobSccacheSocket = null;
            if (existsSync(sock)) {
              // Share the force-stop deadline so the PID fallback still runs before SIGKILL.
              const r = await stopJobSccache({ bin: buildEnvSccacheBin, socket: sock, timeoutMs: sccacheStopTimeoutMs(forceStopDeadline) });
              if (r.stopped) {
                // Stop acknowledged, but the server may still be draining: wait for it
                // to exit (bounded by the same deadline) before its dirs are removed.
                const left = await waitSccacheServersExit(sock, { timeoutMs: sccacheStopTimeoutMs(forceStopDeadline) });
                if (left.length) {
                  const killed = killSccacheServersFor(sock);
                  logger.warn(`[${jobType}] job ${job.jobKey}: per-run sccache server did not exit after --stop-server${killed.length ? `; killed pid ${killed.join(',')}` : ''}`);
                }
              } else {
                // Its socket dir is about to be reaped and it has no idle timeout:
                // kill the server owned by THIS socket so it can't be stranded.
                const killed = killSccacheServersFor(sock);
                logger.warn(`[${jobType}] job ${job.jobKey}: could not stop the per-run sccache server (${r.error ?? 'non-zero exit'})${killed.length ? `; killed pid ${killed.join(',')}` : ''}`);
              }
            } else {
              // Socket gone (harness removed TMPDIR / unlinked it) but a server may still
              // run with no idle timeout: kill by owner env. Silent when none was started.
              const killed = killSccacheServersFor(sock);
              if (killed.length) logger.warn(`[${jobType}] job ${job.jobKey}: per-run sccache socket was missing; killed orphaned server pid ${killed.join(',')}`);
            }
          }
          if (jobBuildDir) {
            // Async: a large build tree must not block the event loop (lease heartbeats).
            const dir = jobBuildDir; jobBuildDir = null;
            try { await rmAsync(dir, { recursive: true, force: true }); } catch { /* best effort */ }
          }
          if (jobLiveMarker) { try { rmSync(jobLiveMarker, { force: true }); } catch { /* best effort */ } jobLiveMarker = null; }
          // #431: the private c8ctl dir goes on every exit path (aborts/exceptions
          // skip the resultDir cleanup); result.json is left alone.
          if (jobC8ctlEnv.C8CTL_DATA_DIR) {
            const d = jobC8ctlEnv.C8CTL_DATA_DIR;
            try { await rmAsync(d, { recursive: true, force: true }); } catch { /* best effort */ }
          }
          // #431: tamper detector — the host's real c8ctl state must be unchanged.
          if (hostC8ctlBefore) {
            const before = hostC8ctlBefore; hostC8ctlBefore = null;
            const { changes, restored } = checkC8ctlTamper(hostC8ctlDir, before);
            if (changes.length) logger.warn(c8ctlTamperMessage({ jobType, jobKey: job.jobKey, repo: envelope?.repository?.url ? redactToken(envelope.repository.url) : null, dir: hostC8ctlDir, changes, restored }));
          }
        };
        try {
          try {
            mkdirSync(workerNsDir, { recursive: true });
            resultDir = mkdtempSync(join(workerNsDir, 'res-'));
            resultFile = join(resultDir, 'result.json');
            // Track it so the run-dir reaper skips it while in-flight and reaps it
            // (as a `res-*` dir) if this worker crashes before the cleanup below.
            liveRunDirs.add(resultDir);
          } catch { resultDir = null; resultFile = null; }
          // #320: the agent-visible lease fence lives beside the result file (so a
          // container sandbox sees it through the same /nano-agent mount).
          if (resultDir) {
            try {
              const reg = await fences.register(job, join(resultDir, 'fence'));
              fenceToken = reg.token;
              fenceEnv = reg.env;
            } catch { fenceEnv = null; }
          }
          // #336: per-job TMPDIR (host only; a container has its own /tmp), deleted
          // with the job in the finally below.
          if (!isContainer) {
            // #431: private, empty c8ctl data dir (reaped with resultDir) + a
            // pre-job fingerprint of the host's real one for the tamper check.
            // A force-stop/lease-loss during `fences.register` must reach the abort
            // gate below, never a competing settleJob.fail here.
            // Async + abortable: copying the plugin tree must not block heartbeats.
            if (abortSignal?.aborted) jobC8ctlEnv = {};
            else jobC8ctlEnv = await prepareJobC8ctlDataDirAsync(jobC8ctlDataDirFor({ resultDir }), { hostDir: hostC8ctlDataDir(), signal: abortSignal });
            if (jobC8ctlEnv.aborted) jobC8ctlEnv = {};
            // Checkpoint git runs (`git add -A` may run job-installed filters) must
            // use the private dir too: the runners share this live env object.
            if (jobC8ctlEnv.C8CTL_DATA_DIR) Object.assign(checkpointGitEnv, jobC8ctlEnv);
            if (!abortSignal?.aborted && !jobC8ctlEnv.C8CTL_DATA_DIR) {
              // Fail closed: never hand the harness the host's real c8ctl state.
              const retries = Math.max(1, Number(job.retries) || 1);
              logger.warn(`[${jobType}] job ${job.jobKey} shed — could not create a private C8CTL_DATA_DIR; refusing to run against the host c8ctl state; retries left ${retries}`);
              return settleJob.fail({ errorMessage: 'could not create a private C8CTL_DATA_DIR for the job', retries, retryBackOff: 30_000 });
            }
            if (jobC8ctlEnv.C8CTL_DATA_DIR) hostC8ctlDir = hostC8ctlDataDir();
            if (hostC8ctlDir) hostC8ctlBefore = fingerprintC8ctlState(hostC8ctlDir);
            const dir = jobTmpDirFor({ cwd, resultDir });
            if (dir) {
              try { mkdirSync(dir, { recursive: true, mode: 0o700 }); jobTmpDir = dir; } catch { jobTmpDir = null; }
              if (jobTmpDir) ({ path: jobTmpPath, alias: jobTmpAlias } = boundJobTmpPath(jobTmpDir));
            }
            // #335: the result file must be writable under nano-coder's workspace sandbox.
            if (resultFile && cwd) resultFile = prepareAgentResultFile({ cwd, resultDir, fallback: resultFile });
            // #433: broker `gh` through the worker — the sandbox can't read the
            // host's gh credentials (and must not), so a credential-less shim on
            // PATH forwards each call over a per-job socket to a repo-scoped policy.
            const ghFailClosedStrip = () => brokerTokenStripNames({
              brokerActive: true,
              authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }),
            });
            let ghScope = null;
            if (ghBrokerEnabled() && !abortSignal?.aborted) {
              try {
                const extraRepos = Array.isArray(envelope?.task?.repos) ? envelope.task.repos : [];
                ghScope = buildGhScope({
                  primaryUrl: envelope?.repository?.url,
                  repoUrls: [job.variables?.repo, ...extraRepos].filter((r) => typeof r === 'string'),
                  // Once provisioned, only the ACTUAL working branch (a rejected request may differ).
                  branches: provisioned ? [provisioned.workingBranch] : [envelope?.branch?.create],
                });
              } catch { ghScope = null; }
              // Fail closed: a GitHub-scoped job whose broker cannot start (no TMPDIR for the
              // socket, no result dir for the shim, unparseable scope) must not inherit the
              // GH_TOKEN the broker would have stripped.
              if (brokerSetupBlocked({ scope: ghScope, jobTmpPath, resultDir })) {
                logger.warn?.(`[${jobType}] job ${job.jobKey}: gh broker unavailable (${ghScope ? 'no per-job TMPDIR/result dir' : 'scope error'}); agent gh calls will fail`);
                ghStripEnv = ghFailClosedStrip();
              }
            }
            if (ghScope && ghScope.repos.size > 0 && jobTmpPath && resultDir && !abortSignal?.aborted) {
              const scope = ghScope;
              // #438: broker the agent's `git push` over the same socket — only for a
              // provisioned workspace whose task allows pushing, through the SAME push
              // implementation finalizeGit uses (credentials stay on the host).
              // Only a GitHub primary clone's credential may be reused for a GitHub push (mirrors brokerGhEnv).
              const pushBrokered = !!(scope.primary && provisioned?.workspaceDir && provisioned.workingBranch && gitPushBrokerEnabled());
              scope.pushAllowed = envelope?.branch?.push !== false;
              // Informational only since #449 (pass-through push policy): GitHub branch
              // protection, not the broker, guards protected branches.
              scope.protectedBranches = brokerProtectedBranches(provisioned, envelope);
              const gitPush = pushBrokered ? ({ pushArgs, signal, repo, trackingRemote, remote, rawUrls }) => brokeredAgentPush({
                pushArgs, signal, repo, trackingRemote, remote, rawUrls, workspaceDir: provisioned.workspaceDir,
                transport: !repoToken && isSshRemoteUrl(envelope?.repository?.url) ? 'ssh' : 'https',
                gitEnv: { ...provisioned.gitEnv, ...jobC8ctlEnv }, token: repoToken, credentialSource: repoCredentialSource,
                logger, label: `[${jobType}] job ${job.jobKey} brokered git push`,
              }) : null;
              try {
                {
                  const socketPath = join(jobTmpPath, 'ghb.sock');
                  ghBroker = await startGhBroker({
                    socketPath, scope, roots: [cwd, jobTmpDir, resultDir].filter(Boolean), defaultCwd: cwd, logger,
                    // The worker-only gh env carries the job's resolved repo credential
                    // (secrets/authRef/gh cache) so the broker acts as the same identity.
                    // Only when the primary clone IS on github.com (`scope.primary`): a GitLab/other
                    // clone token must never be sent to api.github.com.
                    env: brokerGhEnv({ repoToken, scope }),
                    audit: { jobKey: job.jobKey, elementInstanceKey: job.elementInstanceKey, jobType },
                    signal: abortSignal,
                    gitPush,
                    pushRoots: provisioned?.workspaceDir ? [provisioned.workspaceDir] : [],
                  });
                  const basePath = normalizeEnvMap(envelope?.setup?.env).PATH ?? normalizeEnvMap(profileEnv).PATH ?? process.env.PATH ?? '';
                  ghBrokerEnv = installGhShim(join(resultDir, 'bin'), { socketPath, basePath });
                  // Every runner gets the git shim (only `push` is brokered; the rest is the real git).
                  if (gitPush && !installGitShim(join(resultDir, 'bin'), { socketPath, basePath })) {
                    logger.warn?.(`[${jobType}] job ${job.jobKey}: git push broker unavailable (no real git on PATH); the supervisor still pushes after the job`);
                  }
                  // #443: tell the agent which gh actions the broker never performs.
                  effectiveEnvelope = withGhBrokerNote(effectiveEnvelope);
                  ghStripEnv = brokerTokenStripNames({
                    brokerActive: true,
                    authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }),
                  });
                }
              } catch (e) {
                logger.warn?.(`[${jobType}] job ${job.jobKey}: gh broker unavailable (${e?.code || e?.message}); agent gh calls will fail`);
                if (ghBroker) { try { await ghBroker.close(); } catch { /* best effort */ } }
                ghBroker = null; ghBrokerEnv = {};
                // Fail closed: a broker setup failure must not hand the harness
                // the GitHub token the broker would have stripped.
                ghStripEnv = ghFailClosedStrip();
              }
            }
            // #413: per-job build environment (class-1 dirs under the run dir, shared
            // class-2 cache paths, class-3 daemons disabled or per-run). Host only.
            if (buildEnvConf.enabled) {
              const bdir = jobBuildDirFor({ cwd, resultDir });
              if (bdir) {
                try { mkdirSync(bdir, { recursive: true, mode: 0o700 }); jobBuildDir = bdir; } catch { jobBuildDir = null; }
              }
              if (jobBuildDir) {
                // The per-run sccache UDS lives in the (short, aliased) TMPDIR so it
                // fits AF_UNIX limits; the job's first compile starts the server
                // INSIDE its sandbox, and the finally below stops it.
                if (buildEnvSccacheBin && jobTmpPath) jobSccacheSocket = join(jobTmpPath, 'sccache.sock');
                jobBuildEnv = buildJobEnv(buildEnvConf, { buildDir: jobBuildDir, sccacheSocket: jobSccacheSocket, sccacheBin: buildEnvSccacheBin });
                try {
                  mkdirSync(buildEnvLiveDir, { recursive: true });
                  const m = join(buildEnvLiveDir, `${process.pid}-${String(job.jobKey).replace(/[^\w.-]/g, '_')}-${runId}`);
                  writeFileSync(m, ''); jobLiveMarker = m;
                  // Record the cache dirs this job will really use (its final env:
                  // inherited + build + profile/setup), so the sweep caps exactly those.
                  const finalEnv = { ...process.env, ...jobBuildEnv, ...normalizeEnvMap(profileEnv), ...normalizeEnvMap(envelope?.setup?.env), ...sccacheLifecycleEnv(jobBuildEnv) };
                  const fresh = recordEffectiveCaches(buildEnvCachesDir, effectiveCacheDirs(buildEnvConf, finalEnv, { ephemeralRoots: [jobBuildDir], excludeRoots: [getStateHome()] }));
                  for (const u of fresh.unmanaged) logger.warn?.(`Build env: shared cache "${u.name}" resolves to ${u.path} (via ${u.source}), outside the host-approved cache paths (root ${buildEnvConf.cacheRoot}) — UNMANAGED: it is not size-capped or swept. Move it under the root or set buildEnv.cacheRoot.`);
                } catch (e) {
                  // Fail closed: without a live marker the shared caches are not
                  // protected from eviction, so run this job WITHOUT the build env.
                  jobLiveMarker = null; jobBuildEnv = {}; jobSccacheSocket = null;
                  logger.warn?.(`[nano work] ${jobType} job ${job.jobKey}: build-env live marker failed (${e?.code || e?.message}); running without the per-job build environment`);
                }
              }
            }
          }
          // #320: `fences.register` awaits the socket listen, so a lease-loss /
          // force-stop may have won the race. Stop BEFORE the job marker and the
          // harness spawn (executors spawn before observing an already-aborted
          // signal); the finally below unregisters the fence and reaps the run dirs.
          if (checkSetupAbort(abortSignal, { jobType, jobKey: job.jobKey, stage: 'fence-register', logger })) {
            checkpointFinalized = true;
            if (resultDir) { try { rmSync(resultDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(resultDir); resultDir = null; }
            await discardAgentInstanceProducer();
            return;
          }

          // Record an in-flight job marker in this worker's namespace BEFORE the
          // harness starts (#205). A later orphan reclamation of a dead owner uses
          // it to detect a possibly-surviving harness: an empty `harnessPids`
          // (registration race) forces conservative retention; once `onSpawn`
          // records the harness PID, reclamation can probe whether it outlived us.
          writeJobMarker(workerNsDir, { jobKey: job.jobKey, workerPid: process.pid, incarnation: workerIncarnation });

          const runOpts = {
            timeoutMs: effectiveHardCapMs,
            idleTimeoutMs: effectiveIdleTimeoutMs,
            recoveryWindowMs: effectiveRecoveryWindowMs,
            // #205: record the spawned harness's PID (its process-group leader) in
            // the in-flight job marker so cross-process orphan reclamation can tell
            // a still-running orphaned harness from a genuinely abandoned namespace.
            onSpawn: (pid) => { recordHarnessPid(workerNsDir, job.jobKey, pid); recordLiveHarnessPid(jobLiveMarker, pid); },
            // #202: the supervisor fiber's interruption AbortSignal (a
            // `stop --force`/abort). runAgentJob wires it to killTree the harness
            // process group so an abort CANCELS the work instead of orphaning the
            // detached agent grandchild to init. Absent (undefined) on the normal
            // and graceful-drain paths, where the harness runs to completion.
            abortSignal,
            // #239: the resume-seeded envelope when this is a re-activation with a
            // prior transcript (else the original envelope). Only the task prompt is
            // reframed as a continuation; repository/setup are unchanged.
            envelope: effectiveEnvelope,
            resumePlan,
            sandbox,
            image,
            runId,
            // #431: a secretRef named C8CTL_DATA_DIR must not undo isolation.
            secretEnv: { ...resolved, ...jobC8ctlEnv },
            passThroughSecretNames: names,
            cwd,
            extraEnv,
            fenceEnv,
            tmpEnv: { ...jobBuildEnv, ...jobTmpEnv(jobTmpPath) },
            // #431: locked so a profile/setup env can't point jobs back at the host dir.
            lockedEnv: { ...sccacheLifecycleEnv(jobBuildEnv), ...jobC8ctlEnv, ...ghBrokerEnv },
            // #470: credential env is stripped from EVERY host harness while the broker is
            // on (not only when this job's broker started), and values are matched too.
            ...(() => {
              const names = ghStripEnv.length ? ghStripEnv
                : (ghBrokerEnabled() && !CONTAINER_SANDBOXES.has(sandbox)
                  ? brokerTokenStripNames({ brokerActive: true, authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }) })
                  : []);
              return { stripEnv: names, credentialValues: names.length ? credentialValuesFor(names, { resolved, repoToken, secretsFile: jobSecretResolver?.filePath, fileSnapshot: jobSecretResolver?.fileSnapshot, extraValues: activationCredValues }) : [] };
            })(),
            profileEnv,
            // #470 review: the UNMERGED layers too, so a work-time override can't hide a
            // persisted credential value aliased under another name.
            credentialEnvLayers: [profile.env, workEnv],
            // #283: the provisioning git env — runAgentJob layers it UNDER
            // profile/setup env (minus the credential keys) so the harness's
            // own git commands get the non-interactive editor no-ops while an
            // operator override still wins. Absent on the repo-less/container
            // paths (no provisioning ran).
            gitEnv: provisioned?.gitEnv ?? null,
            resultFile,
            stream,
            streamPrefix: `[${jobType} ${job.jobKey}] `,
            args: effectiveArgs,
            // C3 (#42): a full PTY for a role that opted in, else a pipe. Both
            // stream on the relay lane when a relay session exists (skipped when
            // relaySession is null); only a PTY is interactively steerable.
            terminal: roleTerminal,
            // #110: harness protocol + ACP permission policy threaded to
            // runAgentJob. Inert in this seam task (pipe/pty dispatch unchanged);
            // the acp-executor task acts on them.
            protocol: roleProtocol,
            permission: rolePermission,
            relaySession,
            // Route the --stream tee through c8ctl's output-mode-aware logger so
            // spying never corrupts a structured/JSON output mode.
            onStreamOut: stream ? (line) => logger.info(line) : undefined,
            onStreamErr: stream ? (line) => logger.warn(line) : undefined,
            // #194: feed each raw ACP `session/update` to the durable AgentInstance
            // producer so its turn is appended to the engine's AgentHistory. Inert
            // when no producer was minted (non-external job / off / mint failed) and
            // for non-ACP harnesses (no session/updates are emitted). Best-effort.
            // #264: the same updates pace WIP checkpoints (a completed tool call or a
            // plan change is a natural snapshot boundary; rate-limited inside).
            onAcpUpdate: (agentInstanceProducer || checkpointer)
              ? (u) => { agentInstanceProducer?.ingest(u); checkpointer?.notify(u); }
              : undefined,
          };
          result = await runAgentJob(profile, job, runOpts);

          // #202: a `stop --force`/abort killed the harness mid-run. Do NOT settle
          // here — the worker's force-stop handler yields the job (settle.fail with
          // its retries preserved) so it is immediately retryable, and the process
          // is about to exit. Settling here (or nudging/finalizing git) would race
          // that yield. The finally below still runs (container/run-dir/relay
          // cleanup); recordJobEnd fires in the outer finally.
          if (result && result.aborted) {
            logger.warn(`[${jobType}] job ${job.jobKey} aborted (worker force-stop or SLA/lease-loss cancellation) — harness killed; releasing the job (the broker re-activates it for retry when the run is still live).`);
            // #264: last-chance WIP checkpoint so the retry can pick up the
            // uncommitted work (bounded; the lease guards a newer owner).
            // #295: then promote it to a durable recovery ref so a force-stopped or
            // SLA-cancelled run keeps a recovery point. The orphan GC spares that ref
            // while its process stays active, so it survives long enough to be
            // resumed. The ref is
            // pushed here, but it is NOT surfaced in a job outcome: this path yields
            // the job and returns early, never reaching buildResultEnvelope — a
            // force-stopped run produces no outcome envelope by design (Copilot
            // review on #295), so the recovery ref is recoverable from the pushed
            // refs/nano/recovered/<eik> ref itself, not from any job result.
            // #296: bound the WHOLE flush+promote to FORCE_STOP_RECOVERY_MS so it
            // reliably finishes (and this worker exits) inside the window the
            // supervisor's forceStopWorker now waits before its SIGKILL backstop —
            // otherwise the default flush (20s) + recovery git push (60s) could run
            // long and be SIGKILLed before refs/nano/recovered/<eik> is written.
            // Best-effort: if the budget elapses we give up on the recovery ref (the
            // WIP ref + TTL remain the fallback), never block the yield/exit.
            if (checkpointer) {
              forceStopping = true;
              const recoveryDeadline = FORCE_STOP_RECOVERY_MS;
              // #296: anchor the ONE shared force-stop deadline here. The recover race
              // below and the `finally`'s close() both bound against it, so the TOTAL
              // force-stop window is a single FORCE_STOP_RECOVERY_MS (not 2x), fitting
              // inside the supervisor's WORKER_FORCE_STOP_BACKSTOP_MS backstop.
              forceStopDeadline = Date.now() + recoveryDeadline;
              // #296 (review): reserve a DRAIN window inside the deadline. abortRecovery()
              // only SIGTERMs the checkpoint git; createGitRunner then grants up to
              // gitKillGraceMs before SIGKILL. If abortRecovery() fires AT the deadline,
              // a stubborn git is still dying when close() hits its (expired) cap and the
              // finally reaps the workspace under a live process. Fire the abort EARLY —
              // gitKillGraceMs + a small margin before the deadline — so the SIGKILL lands
              // by `forceStopDeadline` and close() gets the remaining grace window to
              // actually drain the now-dead git, not the 1ms `Math.max(1, …)` would give.
              const killGrace = Math.max(0, Number(checkpointing?.gitKillGraceMs) || 0);
              const drainReserveMs = killGrace + 250;
              const abortAtMs = Math.max(1, recoveryDeadline - drainReserveMs);
              // #296 (F9): arm the recovery-deadline. When the budget expires, abort
              // the DEDICATED recovery git runner (not the job's abortSignal, which
              // has already fired and would fail every recovery command) so an
              // in-flight flush/preserveRecovery push is torn down and the chain
              // settles — letting the `finally`'s bounded `close()` drain inside the
              // supervisor's SIGKILL window. Fires `abortAtMs` (the deadline MINUS the
              // reserved drain window) so the git SIGKILL completes before the deadline;
              // unref'd so it never keeps the process alive.
              // #296 (review, r4244116341): the recover-race `Promise.race([recover,
              // budget])` below only bounds the AWAIT — when `budget` wins, the SDK
              // mutations inside `recover` (settleAbortMetaWrite's awaited WIP write and
              // the recovery-pointer write) keep running. The job then yields and a
              // reactivated worker can publish a NEWER `resumeFromCheckpoint`; a stale
              // `recover` continuation that completes afterward would clobber it with the
              // old recovery pointer. abortRecovery() cancels only git/GC, not these SDK
              // calls. So drive the SDK mutations off a DEDICATED recovery-deadline
              // signal, fired by the same deadline (and on budget expiry), and AWAIT
              // `recover` after the race so it is SETTLED/cancelled before we yield.
              const recoverySdkAbort = new AbortController();
              let deadlineTimer = setTimeout(() => {
                try { checkpointing.abortRecovery(); } catch { /* best effort */ }
                try { recoverySdkAbort.abort(); } catch { /* best effort */ }
              }, abortAtMs);
              deadlineTimer?.unref?.();
              const recover = (async () => {
                await checkpointer.flush('abort', { timeoutMs: recoveryDeadline }); checkpointFinalized = true;
                try { recoveryRefInfo = await checkpointing.preserveRecovery('force-stop') || recoveryRefInfo; } catch { /* best effort */ }
                // #296 (review, AC3): an SLA boundary cancel reaches THIS aborted branch
                // too — the supervisor heartbeat treats the resulting lease-loss 404 as
                // terminal and interrupts the runner (supervisor/src/dispatch.ts), so
                // runAgentJob returns aborted:true. The early return below then skips
                // buildResultEnvelope, so recoveryRef/recoverySha are never reported in a
                // job outcome. Persist the recovery ref through the PROCESS-scoped
                // `resumeFromCheckpoint` slot instead: it survives the element re-entry an
                // SLA escalation triggers, so the resumed run's predecessorCheckpointRef
                // can discover the durable refs/nano/recovered/<eik> point. Bounded and
                // best-effort — never holds the force-stop exit; the pushed ref itself
                // remains the authoritative recovery handle.
                // #296 (review): the abort flush fired its OWN WIP `resumeFromCheckpoint`
                // write fire-and-forget (see onCheckpoint). If that write is still in
                // flight it could land AFTER the recovery-pointer write below and
                // overwrite the recovery ref with a stale WIP pointer (which the orphan
                // GC then reclaims on TTL, losing the recovery discovery). Await the WIP
                // write FIRST — under the recovery-deadline signal so the await is
                // cancelled when the budget expires — so the recovery pointer is
                // guaranteed to land last. Bounded by the recover-race budget; best-effort.
                try { await checkpointing.settleAbortMetaWrite?.(recoverySdkAbort.signal); } catch { /* best effort */ }
                // #296 (review, r4244116341): if the recovery deadline has already fired,
                // do NOT write the recovery pointer — a write that lands after this branch
                // yields could overwrite a reactivated worker's newer resumeFromCheckpoint.
                if (recoverySdkAbort.signal.aborted) return;
                if (recoveryRefInfo && typeof camunda?.createElementInstanceVariables === 'function' && job?.processInstanceKey) {
                  try {
                    // #296 (review, r4244827082): gate the process-scoped pointer write on
                    // PROVEN current ownership of the recovery ref. preserveRecovery only
                    // fences the GIT ref; this variable write is last-writer-wins, so a
                    // superseded activation could otherwise land its stale pointer after a
                    // newer activation (which re-activated the job on lease loss) published
                    // its own. Re-verify the ref still resolves to the sha THIS run
                    // preserved and is still owned by this run; skip the write when it has
                    // moved (a newer activation's pointer stays authoritative). Bounded by
                    // the recovery deadline; a failed/aborted verify fails closed (skip).
                    let stillOwns = false;
                    try {
                      let vt; let vOnAbort = null;
                      // #296 (review, r4244916101): drive the verify off its OWN
                      // AbortController so that when the 5s branch wins we can CANCEL
                      // the in-flight git reads AND await the verify to full settlement
                      // in the finally below — before recover() returns and the run dir
                      // is reaped. Without this the losing verify kept running on the
                      // 60s runner (untracked by stop()/gc) under a reaped workspace.
                      const verifyAbort = new AbortController();
                      const verifyOp = Promise.resolve(
                        checkpointing.verifyRecoveryOwnership?.(recoveryRefInfo.sha, { signal: verifyAbort.signal }),
                      ).then((v) => v === true);
                      stillOwns = await Promise.race([
                        verifyOp,
                        new Promise((res) => { vt = setTimeout(() => res(false), 5000); vt?.unref?.(); }),
                        new Promise((res) => { vOnAbort = () => res(false); recoverySdkAbort.signal.addEventListener('abort', vOnAbort, { once: true }); }),
                      ]).finally(() => {
                        clearTimeout(vt);
                        if (vOnAbort) recoverySdkAbort.signal.removeEventListener('abort', vOnAbort);
                        // The race settled (timeout/abort/complete). If the verify is
                        // still mid-git (timeout/abort won), cancel its runner so the
                        // git process is SIGTERM→SIGKILLed now, not at abortAtMs.
                        try { verifyAbort.abort(); } catch { /* best effort */ }
                      });
                      // AWAIT the verify to full settlement (its git is now aborted, so
                      // this resolves promptly) so no live git outlives recover()/close().
                      try { await verifyOp; } catch { /* best effort */ }
                    } catch { stillOwns = false; }
                    if (!stillOwns) {
                      logger.warn?.(`[${jobType}] job ${job.jobKey}: recovery ref ${recoveryRefInfo.ref} is no longer owned by this run (a newer activation superseded it) — skipping the process-scoped resumeFromCheckpoint write so the newer pointer stays authoritative.`);
                      return;
                    }
                    // #296 (review, r4245472572): the Git-ref ownership check above cannot
                    // fence THIS write across an SLA resume — a re-activated run is a NEW
                    // element instance, so it owns a DIFFERENT refs/nano/recovered/<eik>
                    // and this run still "owns" its old one (passing the check) even after
                    // the new activation published a newer resumeFromCheckpoint. The write
                    // is unconditional last-writer-wins, so it could then overwrite that
                    // newer pointer. Two fences close the class (no atomic process-scoped
                    // CAS exists — so the write is a best-effort DISCOVERY HINT, not an
                    // authoritative fence, and these two narrowings reduce (not eliminate)
                    // its staleness:
                    //  (1) OCCURRENCE-SCOPED READ-BACK — re-read the shared slot and skip
                    //      when it already names a DIFFERENT run's ref (a newer activation
                    //      beat us). Best-effort: a read failure/empty/absent result fails
                    //      OPEN (we still write) so a transient search outage never strands
                    //      recovery; eventual consistency (index lag) can hide a JUST-landed
                    //      newer write, which is exactly why fence (2) is also required.
                    //  (2) NATIVE ABORT SIGNAL on the write itself — the SDK options extend
                    //      RequestInit, so `signal` reaches fetch and aborts the in-flight
                    //      HTTP request the instant the recovery deadline fires, tearing the
                    //      mutation down at the transport (not just a best-effort .cancel()).
                    // #296 (review, r4245620621): a read-then-write is NOT atomic, so a
                    // replacement activation can still publish its ref between the read-back
                    // and this write — the residual TOCTOU the reviewer notes is real. It is
                    // BENIGN for recovery CORRECTNESS, which does not rest on this write:
                    // the self-recorded OBJECT form of resumeFromCheckpoint is NEVER
                    // auto-adopted on resume (`makeOccurrenceGuard` fails closed BY
                    // CONSTRUCTION — only a process-delivered bare STRING is adopted), and
                    // the authoritative durable recovery handle is the CAS-fenced git ref
                    // refs/nano/recovered/<eik> (`preserveRecovery` → `pushNamedRef`
                    // --force-with-lease). A stale object pointer therefore yields a
                    // transcript-only resume (identical to an ABSENT pointer), never an
                    // incorrect restore. These narrowings keep the HINT as fresh as is
                    // cheaply possible; they are not relied on for a safety property.
                    // #296 (review, r4245620587): the consistency options MUST be nested
                    // under `consistency` (the real @camunda8 client throws "Missing
                    // consistency options" otherwise — mirrors the 6994/6999 reads and
                    // agent-resume's READ_CONSISTENCY) or the catch below would swallow the
                    // throw and this read-back would silently fail OPEN on every call.
                    if (typeof camunda?.searchVariables === 'function') {
                      try {
                        const found = await Promise.resolve(camunda.searchVariables(
                          { filter: { name: 'resumeFromCheckpoint', scopeKey: String(job.processInstanceKey) }, truncateValues: false },
                          { consistency: { waitUpToMs: 0 }, signal: recoverySdkAbort.signal },
                        ));
                        const items = Array.isArray(found?.items) ? found.items : (Array.isArray(found?.data?.items) ? found.data.items : []);
                        let slotRef = null;
                        for (const it of items) {
                          try { const v = JSON.parse(it?.value ?? 'null'); slotRef = (v && typeof v === 'object' ? v.ref : (typeof v === 'string' ? v : null)) ?? slotRef; } catch { /* unparseable entry — ignore */ }
                        }
                        if (slotRef && slotRef !== recoveryRefInfo.ref) {
                          logger.warn?.(`[${jobType}] job ${job.jobKey}: the process-scoped resumeFromCheckpoint slot already names a newer activation's ref ${slotRef} (not this run's ${recoveryRefInfo.ref}) — skipping the stale overwrite so the newer pointer stays authoritative.`);
                          return;
                        }
                      } catch { /* best effort — a read failure fails OPEN (write proceeds) */ }
                    }
                    const w = camunda.createElementInstanceVariables({
                      elementInstanceKey: String(job.processInstanceKey),
                      variables: { resumeFromCheckpoint: { ref: recoveryRefInfo.ref, sha: recoveryRefInfo.sha, elementInstanceKey: String(job.elementInstanceKey ?? ''), elementId: job.elementId ?? null, recovered: true, at: Date.now() } },
                      local: true,
                      signal: recoverySdkAbort.signal,
                    });
                    let wt; let onAbort = null;
                    // Cancel the in-flight write when the recovery deadline fires (the SDK
                    // returns a CancelablePromise), AND reject the race so the chain
                    // settles — the mutation never lands late over a newer pointer.
                    await Promise.race([
                      Promise.resolve(w).finally(() => { clearTimeout(wt); if (onAbort) recoverySdkAbort.signal.removeEventListener('abort', onAbort); }),
                      new Promise((_r, rej) => { wt = setTimeout(() => { try { w?.cancel?.(); } catch { /* best effort */ } rej(new Error('resumeFromCheckpoint recovery write timed out')); }, 5000); wt?.unref?.(); }),
                      new Promise((_r, rej) => { onAbort = () => { try { w?.cancel?.(); } catch { /* best effort */ } rej(new Error('resumeFromCheckpoint recovery write aborted')); }; recoverySdkAbort.signal.addEventListener('abort', onAbort, { once: true }); }),
                    ]);
                  } catch { /* best effort — the pushed ref is the fallback */ }
                }
              })();
              let budgetTimer = null;
              const budget = new Promise((res) => { budgetTimer = setTimeout(res, recoveryDeadline); if (budgetTimer.unref) budgetTimer.unref(); });
              try { await Promise.race([recover, budget]); } catch { /* best effort */ }
              // Clear the recover-race budget timer (it has fired or the race settled).
              // deadlineTimer is deliberately NOT cleared: even when the recover race
              // settles early, abortRecovery() must still fire at abortAtMs to abort the
              // background GC sweep (gcAbort) — otherwise close() below would await a
              // sweep that can run up to GC_OVERALL_TIMEOUT_MS (120s), holding the
              // force-stop open past the supervisor's SIGKILL window (the F8 failure).
              if (budgetTimer) clearTimeout(budgetTimer);
              // #296 (review, r4244116341): the race above only bounds the await — when
              // `budget` wins, `recover` may still be mid-SDK-write. Abort the recovery
              // signal (cancels the in-flight SDK mutation and short-circuits recover's
              // remaining steps) and AWAIT `recover` so it is fully settled BEFORE we
              // yield the job. This guarantees no stale continuation writes the old
              // recovery pointer after a reactivated worker publishes a newer one. The
              // signal + each step's internal deadline keep this await bounded.
              try { recoverySdkAbort.abort(); } catch { /* best effort */ }
              try { await recover; } catch { /* best effort */ }
              checkpointFinalized = true;
            }
            return;
          }
          // #264: a failed run is retried — checkpoint what it left behind.
          // #295: an SLA-cancelled run surfaces here as a non-ok (timed-out) result;
          // preserve a durable recovery ref and report it in the job outcome below.
          if (checkpointer && !result.ok) {
            await checkpointer.flush('failed', { timeoutMs: checkpointing.flushTimeoutMs }); checkpointFinalized = true;
            try { recoveryRefInfo = await checkpointing.preserveRecovery('failed') || recoveryRefInfo; } catch { /* best effort */ }
          }
          // #296 (review, r4244991586): the failed-result path can outlive its lease.
          // `result.aborted` is only true when the harness observed the abort WHILE the
          // process ran; an abortSignal that fires AFTER runAgentJob() returned (with a
          // genuine non-ok result) but DURING the flush/promote above leaves
          // `result.aborted === false`. Effect has already interrupted the raw runner and
          // released the slot, so if we now fall through to settleJob.fail (and the
          // checkpoint-variable/envelope writes) we overlap a replacement activation with
          // STALE writes + a STALE settle. Recheck the job signal here — after the
          // post-run flush/promote, before any settlement — and switch to the
          // interrupted/yield path (return WITHOUT settling, exactly like the
          // result.aborted branch and settleRunError's abort idiom) when it has fired.
          // The recovery ref preserved above still stands (the durable handle); we simply
          // do not settle a job whose lease is already gone. The broker re-activates it.
          if (!result.ok && abortSignal?.aborted === true) {
            logger.warn(`[${jobType}] job ${job.jobKey}: abortSignal fired after the failed run returned (lease loss/force-stop won the race) — yielding WITHOUT settleJob.fail so a replacement activation does not overlap stale checkpoint/settle writes (the preserved recovery ref remains the durable handle).`);
            return;
          }

          // Gap 2 (#678): a clean run that emitted no machine-readable result gets
          // ONE bounded re-emit nudge in the same workspace, feeding back its own
          // output, before we accept an empty result. Runs before finalizeGit so
          // the workspace/result file are still live; the nudge changes no code.
          // Not gated on `resultFile`: when the temp dir/file could not be created
          // the result is recoverable only via the stdout `::nano:result::`
          // sentinel, which `resolveAgentResultWithNudge` handles directly.
          if (result.ok) {
            const { stdout, nudged, truncated, acpOutcome, transcriptFloorOnly, stopReason: effectiveStopReason, nudgeStopReason } = await resolveAgentResultWithNudge({
              result,
              resultFile, resultRoot: resultFile && cwd && dirname(resultFile) !== resultDir ? cwd : null,
              logger,
              logPrefix: `[${jobType}] job ${job.jobKey}:`,
              rerun: (nudgeText) => runAgentJob(profile, job, {
                ...runOpts,
                // The nudge re-emits a result; it continues no plan.
                resumePlan: null,
                nudgePayload: nudgeText,
                stream: false,
                idleTimeoutMs: Math.min(effectiveIdleTimeoutMs || NUDGE_IDLE_TIMEOUT_MS, NUDGE_IDLE_TIMEOUT_MS),
                // Cap the recovery/probe window to the same 120s idle bound: it is
                // used by createIdleLivenessMonitor as the probe window when >0, so
                // inheriting the (possibly minutes-long) `effectiveRecoveryWindowMs`
                // from runOpts would let a silent nudge run outlive the intended
                // 120s idle bound and delay convergence on a wedged second turn.
                recoveryWindowMs: Math.min(effectiveRecoveryWindowMs || NUDGE_IDLE_TIMEOUT_MS, NUDGE_IDLE_TIMEOUT_MS),
                timeoutMs: Math.min(effectiveHardCapMs || NUDGE_HARD_CAP_MS, NUDGE_HARD_CAP_MS) || NUDGE_HARD_CAP_MS,
              }),
            });
            result.stdout = stdout;
            // Recompute the floor-only signal over the COMBINED (first + nudge) stdout
            // so a nudge that added real output is no longer classed floor-only, and a
            // still-empty husk stays floor-only for the guard (thread 4118913047).
            result.acpTranscriptFloorOnly = transcriptFloorOnly;
            if (nudged) {
              result.nudgedForResult = true;
              if (truncated) result.truncated = true;
              // Adopt the nudge turn's outcome so the escalation / envelope reflect
              // the latest continuation, not only the first turn (#263).
              result.acpOutcome = acpOutcome;
              // Adopt the EFFECTIVE stopReason (#301, Copilot review on #302,
              // discussion_r4464312610): when the nudge turn was itself cut off
              // (e.g. first turn `end_turn`, nudge `max_turn_requests`), the
              // delivery check + logs/audit must reflect the truncated nudge turn,
              // not only the first turn. `effectiveStopReason` is the nudge's reason
              // when truncated, else the first turn's. Record the nudge's own reason
              // separately for audit.
              if (effectiveStopReason) result.stopReason = effectiveStopReason;
              if (nudgeStopReason) result.nudgeStopReason = nudgeStopReason;
            }
          }

          // #194 + #275: flush any pending turn and DRAIN the append queue now, so
          // the `appendedTurns`/`sawPlan` signals the empty-job guard reads below
          // reflect a trailing coalesced message — but DEFER the terminal COMPLETED
          // transition until AFTER that guard has run. Driving the instance to
          // COMPLETED here on `result.ok === true` would terminalize an empty husk
          // (which the guard is about to FAIL, retries preserved) before the guard
          // ever sees it: the instance would be stranded COMPLETED, a retry could no
          // longer continue the same non-terminal instance, and the terminal update
          // could hit the same 422 (thread 4118327671). `drain()` transitions no
          // status. Best-effort — never disturbs job settlement. BOUNDED (drainBounded):
          // the public `drain()` awaits the ENTIRE serialized append queue, so a large ACP
          // transcript or an AgentHistory outage could otherwise hold the job here — past
          // the broker lease — before settleJob.fail/complete ever runs, preventing the
          // empty-job guard from settling at all. A bounded-out drain leaves appends still
          // in flight (they keep draining in the background); that is itself transcript
          // evidence — turns were produced but not yet confirmed — which the guard below
          // treats as non-empty via `preGuardDrainTimedOut` (thread 4118913008).
          // (#282: `preGuardDrainTimedOut` is declared at settlement scope above, not
          // here — the empty-job guard reads it after this try/finally closes.)
          if (agentInstanceProducer) {
            try { preGuardDrainTimedOut = (await agentInstanceProducer.drainBounded()) === false; } catch (err) { logger.warn(`[${jobType}] AgentInstance producer drainBounded() threw (${aiCorr}) — ${oneLineLog(err?.message || err)}; job settlement unaffected.`); }
          }

          // #264: the run is done — take a FINAL snapshot (so edits still pending in
          // the rate-limiter's trailing timer are not lost) and stop snapshotting
          // before finalizeGit touches the workspace. `flush('final')` forces one
          // last checkpoint past the post-stop guard, then latches the scheduler
          // stopped; on a successful run with no branch commit (or a crash before
          // job.complete is acked) the retained WIP ref then still holds the latest
          // work rather than only the last periodic checkpoint (advisory 10713).
          // `flush` is bounded by a timeout, so it can RETURN while its snapshot is
          // still queued/in-flight; that snapshot reads the same workspace/HEAD that
          // finalizeGit is about to commit and push. DRAIN the scheduler (stop()
          // resolves once the in-flight checkpoint chain settles) before finalizeGit
          // so finalization never races a late snapshot (thread 4099675063).
          if (checkpointer && result.ok) { await checkpointer.flush('final'); await checkpointer.stop(); checkpointFinalized = true; }

          // Finalize git only when the harness succeeded — never push a
          // half-finished workspace.
          // #438: stop the push broker (abort + drain in-flight brokered pushes and their
          // tracking-ref updates) BEFORE finalization, so finalizeGit is the last writer.
          if (ghBroker) { try { await ghBroker.close(); } catch { /* best effort */ } try { const raw = ghBroker.lastPrCreate?.(); const parsed = raw ? parsePrCreateAttempt(raw.argv, raw.stdinText) : null; lastPrCreateAttempt = parsed ? { ...parsed, resolvedRepo: raw.repo || null, exitCode: raw.exitCode } : null; } catch { /* none */ } ghBroker = null; }
          if (provisioned?.workspaceDir) { try { await brokerPushQueues.get(provisioned.workspaceDir); } catch { /* drained */ } }
          // The drain awaits above can span a lease loss / force-stop: re-check before
          // publishing so a lost activation never runs finalizeGit or settles the job.
          if (abortSignal?.aborted === true) {
            logger.warn(`[${jobType}] job ${job.jobKey}: abortSignal fired while draining the push broker — yielding WITHOUT finalizeGit/settle (lease lost or force-stopped).`);
            return;
          }
          // #335: copy a workspace-held result into the result dir before the run dir is reaped.
          if (resultDir && resultFile) resultFile = collectAgentResultFile(resultFile, resultDir, { root: cwd });
          if (provisioned && result.ok) {
            try {
              gitResult = finalizeGit({
                workspaceDir: provisioned.workspaceDir,
                // #431: hooks run by finalization (pre-push tests) see the private dir too.
                gitEnv: { ...provisioned.gitEnv, ...jobC8ctlEnv },
                startSha: provisioned.startSha,
                workingBranch: provisioned.workingBranch,
                baseBranch: provisioned.baseBranch,
                baseCloneSha: provisioned.baseCloneSha,
                baseBaselineUnknown: provisioned.baseBaselineUnknown,
                hasPrBranch: provisioned.hasPrBranch,
                envelope,
                token: repoToken,
                credentialSource: repoCredentialSource,
                logger,
                corr: aiCorr,
                keepRuns,
                // Cap finalization's cumulative network-git wall-time below the
                // worker's activation-lock/recovery window so its event-loop-blocking
                // spawnSync ops cannot outlast the lease and let this job be
                // reactivated mid-finalization (thread 4754). Use the WORKER-level
                // `recoveryWindowMs`, NOT the per-task `effectiveRecoveryWindowMs`: a
                // task override widens only the harness liveness window, not the
                // broker lock (see #172 note above + dispatch config below), so
                // budgeting against the widened value could still let the git ops run
                // past the real lease (thread 8811). SUBTRACT `lockExtendIntervalMs`:
                // the lock is renewed to a full `recoveryWindowMs` only at each
                // heartbeat, and the heartbeat fiber cannot fire while finalization's
                // spawnSync ops block the event loop. At finalization start the last
                // beat could have fired up to `lockExtendIntervalMs` ago, so the lease
                // GUARANTEED to remain is `recoveryWindowMs - lockExtendIntervalMs`
                // (e.g. 300s window, 100s interval ⇒ 200s left, not 300s). Budgeting
                // against that worst-case remaining lease — not the full window —
                // keeps the git ops inside the lock even across a stale heartbeat
                // (thread 4678). Pass a MINIMUM of 1 (not 0): finalizeGit treats
                // budgetMs 0 as "no budget" and restores the full per-op 120s
                // timeouts, so a window too small to budget (e.g. recoveryWindowMs
                // equal to lockExtendIntervalMs ⇒ difference 0) must still enforce a
                // near-zero deadline that fails the git ops FAST rather than defeat
                // the lease-safety cap (suppressed advisory 8877).
                budgetMs: Math.max(1, recoveryWindowMs - lockExtendIntervalMs),
                // Provisioned job: a null baseCloneSha means no genuine clone-time
                // base snapshot exists, so finalizeGit must NOT fall back to a live
                // (post-harness) read for its staleness count (advisory 4764).
                provisioned: true,
                // #477: the agent's own PR text, for a recovered-delivery PR.
                prCreateAttempt: lastPrCreateAttempt,
                // Same selection as settlement (pickAgentResult): an empty result file never shadows a stdout report.
                agentReport: (() => { try { return pickAgentResult(() => readAgentResultFile(resultFile), () => parseResultFromStdout(result.stdout)); } catch { return null; } })(),
                // #477: a crashed/timed-out harness is unfinished — keep a recovered PR draft.
                agentHarnessOk: !!result?.ok,
              });
            } catch (err) {
              gitResult = { remote: provisioned.remote, branch: provisioned.workingBranch, baseSha: provisioned.startSha || null, commits: [], pushed: false, error: redactToken(err.message, repoToken) };
              // #229: a finalizeGit throw is an ERROR outcome, not a clean end.
              // Keep runCompleted false so the relay close reason is 'error' (not
              // 'normal'), and surface the redacted cause with correlation keys —
              // this catch would otherwise be the only silent git-failure path.
              gitFinalizeFailed = true;
              logger.error(`[${jobType}] job ${job.jobKey} git finalize threw (${aiCorr}) — ${oneLineLog(gitResult.error)}`);
            }
          } else if (provisioned) {
            gitResult = { remote: provisioned.remote, branch: provisioned.workingBranch, baseSha: provisioned.startSha || null, commits: [], pushed: false };
          }
          // #295: surface the durable recovery ref (pushed on an SLA cancellation /
          // failed run above) in the job outcome so the escalation can point a resume
          // at it. Attach to whatever gitResult was built for this (provisioned) job.
          if (recoveryRefInfo && gitResult) { gitResult.recoveryRef = recoveryRefInfo.ref; gitResult.recoverySha = recoveryRefInfo.sha; }
          // Propagate a mid-finalize credential rotation (finalizeGit's push
          // auth-failure recovery re-read a fresh gh token) to every subsystem that
          // captured the pre-rotation token: the outer `repoToken` (later redaction /
          // consumers) and the WIP-checkpoint cleanup, whose post-ack ref deletion
          // would otherwise authenticate with the credential origin already rejected
          // and leave the remote WIP ref behind until a GC sweep (Copilot review on
          // #293). No-op when the token was not rotated.
          if (gitResult?.rotatedToken) {
            repoToken = gitResult.rotatedToken;
            checkpointing?.updateCredential?.(gitResult.rotatedToken);
          }
          // #264: the work is durable on the pushed branch, so the WIP ref goes —
          // but only once the engine acks job.complete (below): until then a lost
          // lease or failed settle redelivers the job, and the next activation must
          // still be able to restore from it. Kept too when finalization failed.
          // REQUIRE `gitResult.pushed`: the README/AGENTS contract deletes the ref
          // only "for a run whose branch push SUCCEEDED". A clean run can restore a
          // checkpoint as uncommitted changes and make no commit (so finalizeGit
          // pushes nothing and `pushed` is false while none of the error flags trip)
          // — discarding then would drop the only durable copy of the recovered WIP.
          // When not pushed, keep the ref; the orphan GC reclaims it once the element
          // instance is terminal.
          //
          // `pushed` alone is NOT proof the WIP is durable, though: the agent can push
          // an UNRELATED commit while restored/working checkpoint content stays
          // uncommitted (or the prior ref was never restored at all). Only discard when
          // the workspace is clean (everything the checkpointer would snapshot is
          // committed, hence on the pushed branch) AND no prior checkpoint was left
          // unrestored — otherwise the WIP ref is the only durable copy, so keep it
          // (thread 4099856563).
          let checkpointContentUncommitted = false;
          if (checkpointing) {
            try { checkpointContentUncommitted = await checkpointing.hasUncommittedChanges(); } catch { checkpointContentUncommitted = true; }
          }
          discardCheckpointOnAck = Boolean(checkpointing && result.ok && gitResult?.pushed && !gitFinalizeFailed && !gitResult?.error && !gitResult?.pushFailed && !gitResult?.pushError && !checkpointContentUncommitted && !checkpointing.priorNotRestored);
          // Reached the end of the run + finalization without throwing. A git
          // finalization error keeps this false so the relay close is 'error'.
          runCompleted = !gitFinalizeFailed;
        } finally {
          if (fenceToken) fences.unregister(fenceToken);
          // #431: drain checkpoint git FIRST — its runners use the private
          // C8CTL_DATA_DIR, which releaseJobBuildEnv removes (and then tamper-checks).
          if (checkpointing) {
            // #264: exception path — if the run threw before any terminal checkpoint
            // decision was taken (abort/failed flush or the success-path stop), take a
            // last-chance `failed` flush so the retry can recover edits made since the
            // last periodic checkpoint. `flush` forces past the post-stop guard and is
            // bounded; the lease still protects a newer owner. Then close (drain).
            if (checkpointer && !checkpointFinalized) { try { await checkpointer.flush('failed', { timeoutMs: checkpointing.flushTimeoutMs }); } catch { /* best effort */ } }
            // #296 (F8): on a force-stop, bound the drain to the REMAINING of the ONE
            // shared force-stop deadline (set when the recovery block began) — NOT a
            // fresh full FORCE_STOP_RECOVERY_MS. The recovery race may already have
            // consumed most of the budget, so a fresh window here could run the total
            // (recovery + cleanup) to ~2x the budget and be SIGKILLed mid-cleanup
            // (Copilot review on #296). The recovery DEADLINE (abortRecovery) tears down
            // both the checkpoint git AND the GC sweep — and it now fires gitKillGraceMs
            // BEFORE the deadline, so by the time we get here the git SIGKILL has landed
            // (or is in its grace window) and the drain settles on its own. The cap is the
            // REMAINING budget; the floor is the git kill grace (not 1ms) so that even when
            // the recover race consumed the whole window the drain still awaits the actual
            // SIGKILL of the already-SIGTERMed git instead of abandoning a live process to
            // have its workspace reaped under it (Copilot review on #296, 1ms finding).
            const closeFloorMs = Math.max(1, Number(checkpointing?.gitKillGraceMs) || 0);
            const closeOpts = forceStopping
              ? { timeoutMs: Math.max(closeFloorMs, forceStopDeadline - Date.now()) }
              : undefined;
            try { await checkpointing.close(closeOpts); } catch { /* best effort */ }
          }
          // #413: stop this job's sccache server (its UDS lives in the TMPDIR, so
          // BEFORE the TMPDIR goes) and drop the class-1 build dir.
          await releaseJobBuildEnv();
          if (ghBroker) { try { await ghBroker.close(); } catch { /* best effort */ } ghBroker = null; }
          // #336: always release the per-job TMPDIR — aborted returns and exceptions
          // skip the success-path cleanup, and --keep-runs retains the workspace.
          if (jobTmpDir) { try { rmSync(jobTmpDir, { recursive: true, force: true }); } catch { /* best effort */ } jobTmpDir = null; }
          if (jobTmpAlias) { try { rmSync(jobTmpAlias, { force: true }); } catch { /* best effort */ } jobTmpAlias = null; }
          if (checkpointing?.checkpointer) liveCheckpointers.delete(checkpointing.checkpointer);
          if (isContainer) liveRunIds.delete(runId);
          // #205: clear the in-flight job marker now the harness has stopped — the
          // owning lifecycle's finally is the authoritative "job finished" signal,
          // so this namespace no longer holds a surviving harness for this job.
          removeJobMarker(workerNsDir, job.jobKey);
          // Preserve the workspace when a push FAILED even under the default
          // --keep-runs=false (issue #231): a rejected push strands the new commits
          // in this throwaway clone's object database, so `strandedCommits` is only a
          // recovery HANDLE if the objects still exist. Keep the run dir (still
          // age-gated by the reaper, so it is a recovery window, not a leak) and log
          // its path so an operator can recover the SHAs the error line named.
          const preserveForRecovery = shouldPreserveRunDir(gitResult);
          // Correlation handle (issue #231 observability): join these push-failure
          // diagnostics to the AgentInstance / relay timelines even with concurrent
          // jobs — jobKey alone is not enough, so carry the process + element keys.
          const corr = `instance ${job.processInstanceKey ?? '-'}/elem ${job.elementInstanceKey ?? '-'}`;
          if (runDir && !keepRuns && !preserveForRecovery) { try { rmSync(runDir, { recursive: true, force: true }); } catch { /* best effort */ } }
          else if (runDir && preserveForRecovery) {
            // Refresh the run dir's mtime so the age-gated reaper grants it a FULL
            // recovery window from NOW. The reaper deletes `run-*`/`res-*` dirs whose
            // mtime is older than maxAgeMs (default 1h); a long-running (multi-hour)
            // job's dir is already aged when the push fails, so without this touch the
            // "preserved" recovery workspace would be reaped on the very next sweep,
            // defeating the preservation (thread 8905). Also refresh the ENCLOSING
            // worker namespace dir: the cross-process reclaimer (`reclaimOrphanNamespaces`)
            // age-gates on the NAMESPACE dir's mtime, NOT the child run dir's, so once
            // this worker exits (owner proven dead) a sibling would otherwise see the
            // already-aged namespace as old and delete it WHOLE — taking the just-preserved
            // recovery workspace with it (thread 9056). Best-effort — a failed touch
            // must never mask the recovery log below.
            try { const t = new Date(); utimesSync(runDir, t, t); if (workerNsDir) utimesSync(workerNsDir, t, t); } catch { /* best effort */ }
            // Label the stranded location accurately: an `offBranch` mismatch means
            // HEAD is BACK on the work branch but commits were left on ANOTHER local
            // branch, so "HEAD left the work branch" would be wrong for it; a moved
            // mismatch means HEAD itself left (advisory 8907).
            const bm = gitResult?.branchMismatch;
            const reason = bm
              ? (bm.offBranch
                  ? 'push refused — commits left on another local branch'
                  : `push refused — HEAD left the work branch (now on '${bm.actual || 'detached HEAD'}')`)
              : 'push failed';
            logger.error(`[${jobType}] job ${job.jobKey} (${corr}): preserving workspace '${runDir}' (${reason}) so the stranded commit(s) remain recoverable — copy them out before the reaper ages it away`);
          }
          if (runDir) liveRunDirs.delete(runDir);
          // Emit the relay session's `phase:close` lifecycle event and drain its
          // outbound buffer before the job settles (so the live-terminal tail is
          // flushed, nanobpm/nano-workforce#710), then detach its inbound-frame
          // subscription so it never outlives the job or leaks a steer listener
          // across jobs. Bounded internally — a hub outage never wedges completion.
          // #229: pass a close reason (normal / job-killed / error) so the relay's
          // close log distinguishes a clean end from a killed/errored run. The error
          // reason is keyed off `pushFailed` (not `pushError`) so a branch-mismatch /
          // incomplete-scan finalize — which strands work + preserves the workspace
          // but attempts NO push — still closes as `error`. See computeRelayCloseReason.
          if (relaySession) {
            const relayCloseReason = computeRelayCloseReason(result, runCompleted, gitResult);
            try { await relaySession.close(relayCloseReason); } catch { /* best effort */ }
          }
        }

        // Read the agent's structured result: the file it wrote, else a stdout
        // sentinel/`json fence fallback. The raw object is attached to the audit
        // envelope; the sanitized (reserved-key-stripped) vars are merged into the
        // job completion so the model sees `status`/`summary`/… as first-class
        // outputs. Read before deleting the temp dir.
        // Last resort: vars implied by the agent's ACP `_meta.outcome` (a `blocked`
        // report → an escalation) when it wrote no result of its own.
        let rawResult = pickAgentResult(
          () => readAgentResultFile(resultFile),
          () => parseResultFromStdout(result.stdout),
          () => resultVarsFromAcpOutcome(result.acpOutcome),
        );
        // #301: a turn cut off by its budget is never recorded as a success
        // unless the work was verifiably delivered (PR found / commits pushed).
        {
          const honest = downgradeBudgetStopResult(rawResult, { stopReason: result.stopReason, git: gitResult });
          if (honest !== rawResult) {
            logger.warn(`[${jobType}] job ${job.jobKey}: turn ended with stopReason=${result.stopReason} and the work was not delivered — recording status "blocked" instead of ${JSON.stringify(rawResult?.status ?? null)}`);
            rawResult = honest;
            result.budgetDowngraded = true;
          }
        }
        if (resultDir) { try { rmSync(resultDir, { recursive: true, force: true }); } catch { /* best effort */ } liveRunDirs.delete(resultDir); }
        // #336: drop the per-job TMPDIR even when the run dir is preserved for recovery.
        if (jobTmpDir) { try { rmSync(jobTmpDir, { recursive: true, force: true }); } catch { /* best effort */ } }
        await releaseJobBuildEnv();
        const resultVars = sanitizeResultVars(rawResult);

        const resultEnvelope = buildResultEnvelope(result, { sandbox, image, git: gitResult, result: rawResult, promptResourceKey });
        if (result.ok) {
          const gitNote = gitResult
            ? ` [${gitResult.branch ? `branch ${gitResult.branch}` : 'detached HEAD'}: ${gitResult.commits.length} commit(s), ${gitResult.branch ? (gitResult.pushed ? 'pushed' : (gitResult.pushFailed ? 'push FAILED' : 'not pushed')) : 'no branch to push'}${gitResult.pr?.found ? `, PR #${gitResult.pr.number}` : ''}]`
            : '';
          logger.info(`[${jobType}] job ${job.jobKey} complete (exit 0)${result.stopReason ? ` [stopReason=${result.stopReason}]` : ''}${result.truncated ? ' [output truncated]' : ''}${gitNote}`);
          if (gitResult?.pushFailed) {
            // Elevate a push failure from a terse info tail to a loud, actionable
            // error naming the stranded commit SHAs (issue #231): these commits are
            // unpushed in a throwaway workspace and will be lost with no PR unless
            // recovered from these SHAs. Key off `pushFailed`, not `pushError`, so
            // the branch-mismatch strand (HEAD moved off the work branch — no push
            // attempted, so no pushError) is reported too; use its `branchMismatch`
            // as the failure detail when there is no push error string.
            const stranded = gitResult.strandedCommits && gitResult.strandedCommits.length ? gitResult.strandedCommits : (gitResult.commits || []);
            // Label the stranded commits with the ref they ACTUALLY sit on. For a
            // branch mismatch where HEAD moved that is `branchMismatch.actual` (the
            // ref the harness moved HEAD to, or '(detached)'); for the off-branch
            // case (HEAD returned to the work branch, `offBranch` set, actual null)
            // the commits sit on ANOTHER local branch — render neutral wording, NOT
            // '(detached)', which would misdescribe them (suppressed advisory 8746).
            // Fall back to the work branch for a plain (non-mismatch) push failure.
            const strandedRef = gitResult.branchMismatch
              ? (gitResult.branchMismatch.actual
                  || (gitResult.branchMismatch.offBranch ? '(another local branch)' : '(detached)'))
              : gitResult.branch;
            // A branch-mismatch strand is a UNION of commits on two different refs:
            // the ones the harness left off the work branch (on `strandedRef`) AND
            // the work-branch commits we refused to push (`strandedOnBranch`). Naming
            // a single ref for the whole set would misdescribe the work-branch
            // portion, so when the strand is genuinely MIXED attribute each group to
            // its own ref; otherwise keep the precise single-ref wording (suppressed
            // advisory 8882).
            const onBranchCount = gitResult.branchMismatch?.strandedOnBranch || 0;
            let shaNote = '';
            if (stranded.length) {
              if (gitResult.branchMismatch && onBranchCount > 0 && onBranchCount < stranded.length) {
                const elsewhereCount = stranded.length - onBranchCount;
                shaNote = ` — ${stranded.length} commit(s) are UNPUSHED and will be lost, no PR (${onBranchCount} on work branch '${gitResult.branchMismatch.expected}', ${elsewhereCount} on '${strandedRef}') [stranded: ${stranded.join(', ')}]`;
              } else {
                // Whole strand sits on one ref: the work branch itself when every
                // stranded commit is a work-branch commit, else `strandedRef`.
                const soleRef = (gitResult.branchMismatch && onBranchCount >= stranded.length)
                  ? gitResult.branchMismatch.expected
                  : strandedRef;
                shaNote = ` — ${stranded.length} commit(s) on branch '${soleRef}' are UNPUSHED and will be lost, no PR [stranded: ${stranded.join(', ')}]`;
              }
            }
            const corr = `instance ${job.processInstanceKey ?? '-'}/elem ${job.elementInstanceKey ?? '-'}`;
            const failDetail = gitResult.pushError
              || (gitResult.branchMismatch
                ? (gitResult.branchMismatch.offBranch
                    ? `commits were left on another local branch (HEAD returned to work branch '${gitResult.branchMismatch.expected}') — refused to push stale work`
                    : `HEAD moved to '${gitResult.branchMismatch.actual || '(detached)'}' off work branch '${gitResult.branchMismatch.expected}' — refused to push stale work`)
                : 'push not attempted');
            logger.error(`[${jobType}] job ${job.jobKey} (${corr}): branch push FAILED${shaNote} — ${failDetail}`);
          }
          // Guard the operator against silent empty escalations: a success that
          // yields no *effective* result vars (no file/sentinel at all, an empty
          // `{}`, or only reserved keys that were sanitized away) means the
          // model's status/decision vars stay unset and any status gateway will
          // fall through to its default. Warn on the merged-vars emptiness, not
          // just a missing rawResult.
          const resultKeys = Object.keys(resultVars);
          if (resultKeys.length === 0) logger.warn(`[${jobType}] job ${job.jobKey}: agent returned no usable result vars — write a JSON object of result variables to $AGENT_RESULT_FILE (or print a "${RESULT_SENTINEL} {…}" line) so downstream gateways see status/summary/etc.`);
          else logger.info(`[${jobType}] job ${job.jobKey}: merged agent result vars [${resultKeys.join(', ')}]`);

          // Issue #275 (1): FAIL an empty job instead of completing it. A run
          // that exited 0 with no result vars, no output, no transcript turns,
          // no commits and no push did no work (the canonical case is a
          // protocol-mismatched harness — an ACP-mode binary fed a pipe payload
          // rejects stdin and exits 0 empty). Completing it silently drops
          // whatever the job carried (an escalation answer, a review verdict),
          // so fail it here: retries are preserved, the job reactivates (on a
          // healthy worker), and it surfaces as an incident. A run with ANY
          // evidence of real work (output, ACP turns, a plan, an outcome,
          // commits, a push) is NOT empty and completes as before.
          const emptyJob = detectEmptyAgentJob({
            resultVars,
            stdout: result.stdout,
            gitResult,
            // A bounded pre-guard drain that timed out left appends in flight — turns
            // WERE produced (real activity), just not yet confirmed — so treat it as
            // transcript evidence (thread 4118913008).
            hasTurns: agentInstanceProducer?.appendedTurns > 0 || preGuardDrainTimedOut,
            hasPlan: agentInstanceProducer?.sawPlan === true,
            hasOutcome: result.acpOutcome != null,
            // The ACP path synthesises a transcript FLOOR into stdout when the turn
            // resolved but no session/update arrived (`maybeEmitTranscriptFloor`). That
            // floor is NOT agent work, so a no-op ACP husk must not look non-empty on
            // the strength of its own synthetic floor (thread 4118913047).
            transcriptFloorOnly: result.acpTranscriptFloorOnly === true,
          });
          // #194 + #275: NOW terminalize the AgentInstance, keyed off REAL work — not
          // the bare exit code. A non-empty success drives COMPLETED; an empty husk
          // (about to be FAILED below with retries preserved) passes `false` so the
          // instance stays non-terminal and a retry/reactivation continues the SAME
          // instance rather than being stranded COMPLETED (thread 4118327671).
          // Best-effort — never disturbs job settlement.
          if (agentInstanceProducer) {
            try { await agentInstanceProducer.complete(!emptyJob); } catch (err) { logger.warn(`[${jobType}] AgentInstance producer complete() threw (${aiCorr}) — ${oneLineLog(err?.message || err)}; job settlement unaffected.`); }
          }
          if (emptyJob) {
            const retries = Math.max(0, (Number(job.retries) || 1) - 1);
            logger.error(`[${jobType}] job ${job.jobKey}: FAILING empty agent job — ${emptyJob.reason} (retries left ${retries})`);
            return await settleJob.fail({
              errorMessage: `agent "${profile.name}" produced an empty result: ${emptyJob.reason}`.slice(0, 2000),
              retries,
              variables: { [AGENT_RESULT_KEY]: resultEnvelope },
            });
          }

          const settled = await settleJob.complete({
            ...resultVars,
            [AGENT_RESULT_KEY]: resultEnvelope,
            output: result.stdout,
            exitCode: 0,
            agent: profile.name,
            truncated: Boolean(result.truncated),
            ...(gitResult
              ? { branch: gitResult.branch, commits: gitResult.commits, pushed: gitResult.pushed, pullRequest: gitResult.pr || null }
              : {}),
            ...(buildWorldMarker(gitResult) ? { worldMarker: buildWorldMarker(gitResult) } : {}),
          });
          // The engine acknowledged completion: the WIP checkpoint is no longer needed.
          if (discardCheckpointOnAck) await checkpointing.discardAfterAck();
          return settled;
        }
        // #194: the run failed (non-zero exit / signal / harness error). Leave the
        // AgentInstance NON-terminal so a retry/reactivation continues the same
        // instance; complete(false) drains pending appends without a terminal
        // transition. Best-effort — never disturbs job settlement.
        if (agentInstanceProducer) {
          try { await agentInstanceProducer.complete(false); } catch (err) { logger.warn(`[${jobType}] AgentInstance producer complete() threw (${aiCorr}) — ${oneLineLog(err?.message || err)}; job settlement unaffected.`); }
        }
        const retries = Math.max(0, (Number(job.retries) || 1) - 1);
        const detail = result.error
          || (result.stderr || '').trim() + (result.stderrTruncated && (result.stderr || '').trim() ? ' [stderr truncated]' : '')
          || (result.signal ? `terminated by signal ${result.signal}` : `exit code ${result.exitCode}`);
        logger.warn(`[${jobType}] job ${job.jobKey} failed (${detail}); retries left ${retries}`);
        return await settleJob.fail({
          errorMessage: `agent "${profile.name}" failed: ${detail}`.slice(0, 2000),
          retries,
          variables: { [AGENT_RESULT_KEY]: resultEnvelope },
        });
      } catch (err) {
        // #282 (class fix): no settlement-path exception may leave a job UNSETTLED.
        // The run try/finally above settles on every KNOWN path (complete, empty-job
        // fail, non-zero-exit fail, and the pre-setup fail sheds). An UNEXPECTED throw
        // anywhere in that settlement path (e.g. the preGuardDrainTimedOut
        // ReferenceError this issue fixed) otherwise escaped this handler and surfaced
        // only as the supervisor's `run failed — …` log (dispatch.ts), leaving the job
        // to time out and re-activate forever — the work ran, but the job never
        // settled. Delegate to settleRunError: it FAILS the job instead (retries
        // preserved, so it reactivates on a healthy worker), returns WITHOUT settling
        // on an abort (force-stop/lock-loss is yielding the lease), and contains a
        // rejected fallback fail. Extracted so this behavior is tested directly.
        const retries = Math.max(0, (Number(job.retries) || 1) - 1);
        return await settleRunError({
          err, abortSignal, settleJob, profileName: profile.name,
          jobType, jobKey: job.jobKey, retries, logger,
        });
      } finally {
        clearSettleInFlight(settleMark);
        recordJobEnd(job);
      }
    },
  };

  // Compose the runtime deps over the plugin's real edges (issue #156 seam) and
  // register THIS worker (capacity 1) into the shared registry. In --auto the
  // runtime's reconcile loop rewrites this worker's serviceable types from the
  // engine read (`autoWorkerId`); otherwise the profile watch below does.
  const composed = await createSupervisorDeps({
    runner,
    camunda,
    restConfig,
    worker: workerName,
    workers: [{ id: agenticInstance, types: jobTypes, capacity: 1 }],
    autoWorkerId: autoMode ? agenticInstance : undefined,
    // Explicit `--job-type` extras must outlive the first reconcile: the runtime's
    // reconcile rewrites the --auto worker's set from the engine scan, so pass the
    // extras through to be unioned into every reconcile write (else an explicit
    // subscription stops being served once reconcile succeeds).
    autoExtraTypes: autoMode && extraJobTypes.length > 0 ? extraJobTypes : undefined,
    // Decision tasks go only to decide workers (and only decide workers' --auto
    // set holds them): see AGENT_TASK_PROTOCOL_PROP.
    autoProtocol: autoMode ? roleProtocol : undefined,
    scope: autoScope,
    // The ONE multiplexed host connection (issue #173): the runtime owns its
    // connect/reconnect/resync + teardown lifecycle. Omitted (undefined) when the
    // agentic target didn't resolve to a connect — the runtime then runs with no
    // agentic scope and presence/steer degrade to no-ops.
    agenticEndpoint: agenticEndpoint || undefined,
    // Readiness handshake (#253): the runtime fires this the instant its activation
    // loop begins leasing (on its OWN fiber, after reconcile/presence are forked;
    // under agentic the connect cycle is a concurrent child, so the connection may
    // still be connecting — readiness is LEASING-gated, not connection-gated). Stamp
    // `readyAt` on the
    // activity marker here so the supervisor's rolling `reload` waits for THIS
    // replacement to be genuinely serving before draining the next worker. A bare
    // `runFork` return (which only schedules the fiber) is NOT readiness.
    // Best-effort — a marker write never fails the worker.
    onFirstActivation: () => { readyAt = Date.now(); writeActivity(); },
    // #467: the secret preflight's pre-activation check (before EVERY poll).
    admitPoll: () => (secretPreflight ? secretPreflight.admit() : true),
    config: {
      activation: { requestTimeoutMs: pollTimeoutMs },
      dispatch: { recoveryWindowMs, extendIntervalMs: lockExtendIntervalMs },
    },
  });
  // The settle seam is used directly with an EXPLICIT lease token per call: the
  // runner binds `settleJob` to its activation's `job.leaseToken` (race-free —
  // see the runner), and the force-stop yield passes the token captured in
  // `inflight`. We deliberately do NOT wrap `settle` to look the token up from the
  // shared `activeJobs` map by jobKey, because a same-key reactivation could make
  // that lookup fence a settlement with the wrong activation's token.
  settle = composed.settle;
  checkLease = composed.checkLease;
  const {
    deps: supervisorDeps,
    registry: workerRegistry,
    makeSupervisor: makeSupervisorRuntime,
    Effect: SupervisorEffect,
    Fiber: SupervisorFiber,
  } = composed;
  registryInFlight = () => SupervisorEffect.runSync(workerRegistry.activeCount);
  pollTypeCount = () => {
    const st = SupervisorEffect.runSync(workerRegistry.get);
    const all = new Set();
    for (const ws of st.workers.values()) for (const t of ws.types) all.add(t);
    return all.size;
  };

  // Run the single per-host owner. `Effect.runFork` keeps the process alive on the
  // runtime's own Schedule cadences (reconcile + activation/idle loop), so even an
  // --auto worker that starts with zero types stays up and fills them in on the
  // next reconcile — the same liveness the retired ref'd auto-poll timer provided.
  // #467: secret preflight BEFORE the activation loop starts. A host agentic
  // worker needs GITHUB_TOKEN (env, secrets file, or `gh auth token`); while it
  // (or a secret a job reported missing) is unresolvable the registry is
  // quiesced — no activateJobs — and the activity marker carries the reason.
  let preflightDraining = false;
  if (secretPreflightEnabled() && roleProtocol !== 'decide' && !isContainer) {
    secretPreflight = createSecretPreflight({
      names: requiredPreflightSecrets(),
      check: (names, strict) => checkWorkerSecrets(secretResolver, names, { strict }),
      quickCheck: (names, strict) => quickCheckWorkerSecrets(secretResolver, names, { strict }),
      setPaused: (on) => SupervisorEffect.runSync(workerRegistry.quiesce(on)),
      isDraining: () => preflightDraining,
      onChange: () => { try { writeActivity(); } catch { /* best effort */ } },
      logger,
    });
    // The gh diagnostic only explains a missing gh-fallback GITHUB_TOKEN (#467 review).
    onMissingSecrets = (missing, strictNames = []) => secretPreflight.reportMissing(
      missing,
      missing.includes('GITHUB_TOKEN') && !strictNames.includes('GITHUB_TOKEN') ? ghAuthLastReadFailureReason() : '',
      { strict: strictNames },
    );
    await secretPreflight.start();
    process.once('exit', () => secretPreflight.stop());
  }

  const supervisor = await SupervisorEffect.runPromise(makeSupervisorRuntime(supervisorDeps));
  const supervisorFiber = SupervisorEffect.runFork(supervisor.run);

  // Readiness is stamped by the runtime's `onFirstActivation` handshake (wired
  // into `createSupervisorDeps` above), NOT here: `runFork` only *schedules* the
  // fiber and can return before it has executed at all, so stamping `readyAt`
  // in this continuation could report the worker ready before its activation loop
  // is leasing — defeating the rolling reload's one-at-a-time guarantee (#253).

  // Seed this worker's presence into the runtime's ownership registry (issue
  // #173) and late-bind the per-job relay seam to the running supervisor. The
  // presence-projection fiber announces (register) then heartbeats this instance
  // over the one multiplexed connection, and drops it (deregister) when it leaves
  // the registry; ownership jobKeys are driven by the dispatch claim/release
  // lifecycle keyed by this same instance. Every hop is best-effort — a
  // visibility seam must never fail the worker.
  if (agenticEndpoint) {
    const agenticEncoder = new TextEncoder();
    const seedPresence = () => {
      try {
        SupervisorEffect.runSync(supervisor.ownership.register(agenticInstance, agenticCapability));
      } catch (err) {
        logger.warn(`  agentic presence seed failed (${err?.message || err}); continuing.`);
      }
    };
    seedPresence();
    agenticPlane = {
      register: seedPresence,
      // Graceful teardown: emit an explicit deregister for this identity over the
      // live connection, then drop it from the registry so the projection stops
      // heartbeating it. Best-effort — teardown must never hang or throw.
      deregister: (reason) => {
        try { SupervisorEffect.runSync(supervisor.presence.deregister(agenticInstance, reason)); } catch { /* best effort */ }
        try { SupervisorEffect.runSync(supervisor.ownership.deregister(agenticInstance)); } catch { /* best effort */ }
      },
      // Build a per-job relay session over the supervisor's transcript + steer
      // seams (issue #173), shape-compatible with the retired createWorkChannel
      // relay session so `runAgentJob` consumes it unchanged. Transcript rides the
      // one connection keyed by this instance + jobKey; inbound steer is fanned
      // back to this job's PTY by the runtime's per-instance steer router.
      relaySessionFor: (jobKey, extra = {}) => {
        try {
          return createHostRelaySession({
            instance: agenticInstance,
            jobKey,
            // #229: correlation join keys + lazy AgentInstance-key resolver.
            elementInstanceKey: extra.elementInstanceKey,
            processInstanceKey: extra.processInstanceKey,
            agentInstanceKey: extra.agentInstanceKey,
            publish: (text) => {
              // Fire-and-forget over the live handle; a frame between a drop and
              // the next reconnect is a harmless no-op (best-effort semantics).
              try { SupervisorEffect.runSync(supervisor.transcript(agenticInstance, String(jobKey), agenticEncoder.encode(text))); } catch { /* best effort */ }
            },
            subscribeSteer: (onChunk) => {
              // The router keys sinks by instance, not jobKey, so it hands every
              // steer frame for this instance to the active sink. Filter by the
              // session's own jobKey before delivering: even at capacity=1 a
              // late/queued steer frame for a PRIOR job could otherwise land in
              // the NEXT job's PTY. Drop any frame whose jobKey isn't this job's.
              const sink = (jk, chunk) => SupervisorEffect.sync(() => {
                if (String(jk) === String(jobKey)) onChunk(chunk);
              });
              try { SupervisorEffect.runSync(supervisor.steerRouter.register(agenticInstance, sink)); } catch { /* best effort */ }
              return () => { try { SupervisorEffect.runSync(supervisor.steerRouter.unregister(agenticInstance)); } catch { /* best effort */ } };
            },
            logger,
          });
        } catch (err) {
          logger.warn(`  host relay session unavailable (${err?.message || err}); continuing without live terminal.`);
          return null;
        }
      },
    };
  }

  // Non-auto live retype: the runtime's reconcile loop only rewrites the --auto
  // worker's types (from the engine read), so keep watching the profile file to
  // honour `nano assign` — a profile edit rewrites THIS worker's serviceable types
  // in the shared registry without a restart (a single `registry.setTypes` call,
  // the direct analogue of the retired per-process reconcile). In --auto the
  // runtime owns the desired set, so no profile watch is installed.
  const configFile = getConfigFile();
  const WATCH_INTERVAL_MS = 1500;
  let draining = false;
  if (!autoMode) {
    // Serialize reloads on a chain (never overlap a `setTypes` write) and coalesce
    // with a monotonic generation guard, so a slow older reload can never apply a
    // stale job-type set after a newer edit has already superseded it.
    let reloadSeq = 0;
    let reloadChain = Promise.resolve();
    watchFile(configFile, { interval: WATCH_INTERVAL_MS }, (curr, prev) => {
      // A callback can already be queued when teardown flips `draining`; bail so we
      // never write to the shared registry (or race its teardown) during shutdown.
      if (draining) return;
      // Fires each interval; act only on real changes. Compare mtime, ctime and
      // size, not mtime alone: coarse-mtime filesystems (or two edits in one tick)
      // can leave mtimeMs unchanged while size/ctimeMs differ.
      if (
        curr.mtimeMs === prev.mtimeMs &&
        curr.ctimeMs === prev.ctimeMs &&
        curr.size === prev.size
      ) return;
      const mySeq = ++reloadSeq;
      reloadChain = reloadChain.then(async () => {
        if (draining) return;
        // A newer edit already landed while we were queued — skip this stale
        // reload so its (older) job-type set never lands after the newer one.
        if (mySeq !== reloadSeq) return;
        let stored;
        try {
          stored = readHiresStrict()[name];
        } catch (err) {
          // config exists but doesn't parse (torn write) — keep current types
          logger.warn(`Profile "${name}" reload skipped — ${configFile} unreadable/unparseable (keeping current job types): ${err?.message || err}`);
          return;
        }
        if (!stored) {
          // profile vanished — keep serving the current types
          logger.warn(`Profile "${name}" reload skipped — profile no longer present in ${configFile} (keeping current job types)`);
          return;
        }
        const norm = normalizeStoredProfile(name, stored);
        if (norm.error) {
          // invalid edit — keep current types
          logger.warn(`Profile "${name}" reload skipped — invalid profile edit (keeping current job types): ${norm.error}`);
          return;
        }
        const m = jobTypeMatrix(norm.profile.rank, norm.profile.capabilities);
        const desired = [...new Set([...m, ...extraJobTypes])];
        if (draining) return; // teardown began while we were reading — don't write
        if (mySeq !== reloadSeq) return; // superseded during the async read — skip
        await SupervisorEffect.runPromise(workerRegistry.setTypes(agenticInstance, desired));
        logger.info(`Profile "${name}" changed — now servicing ${desired.length} job type(s): ${desired.join('  ')}`);
      }).catch((err) => logger.warn(`profile reload failed: ${err?.message || err}`));
    });
  }

  // Keep the process alive until a stop signal. Three stop modes (issue #202):
  //  - SIGUSR2  → GRACEFUL DRAIN: quiesce the activation loop (lease no new job),
  //    wait for in-flight jobs to settle normally, then interrupt the idle runtime
  //    and exit 0. No harness is killed — work completes.
  //  - SIGTERM / SIGINT → FORCE ABORT: interrupt the runtime (which aborts each
  //    running job's AbortSignal → runAgentJob killTree's the harness process
  //    group) and yield each in-flight job (settle.fail, retries preserved) so it
  //    is immediately retryable, then exit.
  // A SIGTERM arriving mid-drain ESCALATES the drain to a force abort.
  await new Promise((resolve) => {
    const lifecycle = createWorkerStopLifecycle({
      logger,
      teardownMs: workerTeardownTimeoutMs(),
      interrupt: () => SupervisorEffect.runPromise(SupervisorFiber.interrupt(supervisorFiber)),
      inFlightCount: () => {
        try { return SupervisorEffect.runSync(workerRegistry.activeCount); }
        catch { return activeJobs.size; }
      },
      localInFlightCount: () => activeJobs.size,
      drainStuckMs: workerDrainStuckMs(),
      onDrainStart: () => {
        draining = true;
        preflightDraining = true;
        if (secretPreflight) secretPreflight.stop();
        drainQuiesced = true;
        if (drainStartedAt == null) drainStartedAt = Date.now();
        try { writeActivity(); } catch { /* best effort */ }
        // Authoritative quiesce: the activation loop leases no new job even if the
        // --auto reconcile rewrites this worker's job types (registry.quiesce wins).
        try { SupervisorEffect.runSync(workerRegistry.quiesce()); } catch { /* best effort */ }
        if (!autoMode) { try { unwatchFile(configFile); } catch { /* best effort */ } }
        // The refresh timer is ref'd and there may be NO in-flight job during a
        // drain — clear it so it can't keep the process alive after the drain.
        if (ghRefreshTimer) clearInterval(ghRefreshTimer);
      },
      onDrainIdle: () => { try { writeActivity(); } catch { /* best effort */ } },
      onTeardownStart: (signal) => {
        if (!autoMode) { try { unwatchFile(configFile); } catch { /* best effort */ } }
        if (ghRefreshTimer) clearInterval(ghRefreshTimer);
        if (reaperTimer) clearInterval(reaperTimer);
        if (runDirTimer) clearInterval(runDirTimer);
        if (buildEnvTimer) clearInterval(buildEnvTimer);
        if (agenticPlane) {
          try { agenticPlane.deregister(`worker stopped (${signal})`); } catch { /* best effort */ }
        }
      },
      onCleanTeardown: () => {
        // #205: tear down this worker's own namespace on a clean exit (skipped
        // under --keep-runs so kept workspaces age out via reclamation).
        if (workerNsDir && !keepRuns) { try { rmSync(workerNsDir, { recursive: true, force: true }); } catch { /* best effort */ } }
      },
      onAbortStart: (signal) => {
        draining = true;
        preflightDraining = true;
        if (secretPreflight) secretPreflight.stop();
        // #351 review: quiesce admission FIRST so no job is leased during the
        // bounded pre-abort checkpoint wait (it would escape the yield snapshot).
        try { SupervisorEffect.runSync(workerRegistry.quiesce()); } catch { /* best effort */ }
        if (!autoMode) { try { unwatchFile(configFile); } catch { /* best effort */ } }
        if (ghRefreshTimer) clearInterval(ghRefreshTimer);
        if (agenticPlane) { try { agenticPlane.deregister(`worker aborted (${signal})`); } catch { /* best effort */ } }
        // Snapshot in-flight jobs (with their retry budget) BEFORE the interrupt
        // clears the ownership registry, so we can yield each one afterwards.
        return [...activeJobs.entries()].map(([jobKey, info]) => ({ jobKey, retries: info?.retries, leaseToken: info?.leaseToken }));
      },
      snapshotInflight: () => [...activeJobs.entries()].map(([jobKey, info]) => ({ jobKey, retries: info?.retries, leaseToken: info?.leaseToken })),
      // #351: push a WIP checkpoint for every in-flight agent job BEFORE the
      // harness is interrupted (bounded), so a reboot loses as little work as
      // possible. The post-abort recovery flush still runs as before.
      beforeAbort: async () => {
        if (liveCheckpointers.size === 0) return;
        logger.info(`  checkpointing ${liveCheckpointers.size} in-flight agent job(s) before abort...`);
        await flushCheckpointersBeforeAbort([...liveCheckpointers], { timeoutMs: PRE_ABORT_CHECKPOINT_MS });
      },
      yieldInflight: async (inflight, signal) => {
        // Yield each in-flight job so the broker re-activates it at once (retries
        // preserved). Best-effort: a failed yield just lets the lock lapse.
        for (const { jobKey, retries, leaseToken } of inflight) {
          try {
            await SupervisorEffect.runPromise(settle.fail(jobKey, {
              errorMessage: `worker force-stopped (${signal}); job yielded for retry`,
              retries: Number.isFinite(retries) && retries > 0 ? retries : 1,
              retryBackOff: 0,
              leaseToken,
            }));
            logger.info(`  yielded job ${jobKey} for immediate retry.`);
          } catch (err) {
            logger.warn(`  could not yield job ${jobKey} (${err?.message || err}); its lock will lapse and the broker will reclaim it.`);
          }
        }
      },
      onExit: () => {
        process.removeListener('SIGINT', onSigint);
        process.removeListener('SIGTERM', onSigterm);
        // #339: a supervised worker must actually EXIT once stopped — a leftover
        // handle would otherwise leave it in `stopping` forever.
        if (activityFile) armWorkerExitBackstop({ ms: workerExitBackstopMs(), logger });
        resolve();
      },
    });
    const onSigint = () => { lifecycle.forceAbort('SIGINT'); };
    const onSigterm = () => { lifecycle.forceAbort('SIGTERM'); };
    const gracefulDrain = (signal) => lifecycle.gracefulDrain(signal);
    const inFlightCount = () => lifecycle.inFlightCount();

    // #309: the SIGUSR2 handler is a named, re-armable function. The legacy path
    // (graceful drain) fires once and the worker exits, so `once` semantics
    // suffice there; but the daemon-upgrade path (below) does NOT exit the
    // worker, so it re-arms the handler for a later drain/upgrade.
    const onDrainSignal = () => {
      // #309 rolling daemon upgrade: the daemon reuses SIGUSR2 as its
      // per-worker signal, but when it names a successor daemon pid this is a
      // watchdog RETARGET, not a drain — the old daemon is handing the fleet to
      // a successor running the new plugin code and this worker must KEEP
      // SERVING (jobs in flight are never touched; only the parent process is
      // swapped). The successor pid arrives two ways, in priority order:
      //   1. `<activityFile>.upgrade` — written by the old daemon just before
      //      it SIGUSR2s (authoritative: the daemon learns the successor pid
      //      only at handoff time, after this worker was spawned, so it cannot
      //      have ridden this worker's env);
      //   2. NANO_SUPERVISOR_UPGRADE_PID — covers a worker spawned mid-upgrade.
      // Re-arm the parent-death watchdog at the successor so the old daemon's
      // (expected) exit — which reparents this worker to init — is not read as
      // an orphan event, then republish the activity marker: the old daemon
      // waits (bounded) for the marker's `watchdogPid` to name the successor
      // before it exits, so the handoff never strands a worker that would
      // self-reap mid-upgrade.
      let upgradePid = Number.parseInt(process.env.NANO_SUPERVISOR_UPGRADE_PID ?? '', 10);
      if (activityFile) {
        try {
          const raw = readFileSync(`${activityFile}.upgrade`, 'utf8').trim();
          const fromFile = Number.parseInt(raw, 10);
          if (Number.isInteger(fromFile) && fromFile > 0) upgradePid = fromFile;
        } catch { /* no upgrade file — fall back to the env var */ }
      }
      if (Number.isInteger(upgradePid) && upgradePid > 0 && parentWatchdog && typeof parentWatchdog.retarget === 'function') {
        // #459: stop writing into the predecessor daemon's pipes BEFORE it exits.
        try { daemonStdio?.detach(`daemon upgrade to successor pid ${upgradePid}`); } catch { /* best effort */ }
        const ok = parentWatchdog.retarget(upgradePid);
        logger.info(`Received ${SUPERVISOR_DRAIN_SIGNAL} — daemon upgrade in progress: parent-death watchdog ${ok ? `retargeted to successor daemon pid ${upgradePid}` : `could NOT be retargeted (invalid pid)`}; this worker keeps serving.`);
        // Consume the retarget request: delete the `.upgrade` sidecar so a LATER
        // SIGUSR2 (a genuine drain, or a later upgrade that has not written a
        // fresh sidecar yet) is not misread as another retarget to this same
        // successor. Without this the sidecar is sticky — every later SIGUSR2
        // would retarget to the same (possibly long-gone) pid instead of
        // draining, breaking graceful stop / drain-remove / worker reload after
        // an upgrade (#309 review). Best-effort: a leftover only matters if it
        // names a live pid, and the successor also clears it on adopt.
        if (activityFile) { try { rmSync(`${activityFile}.upgrade`, { force: true }); } catch { /* best effort */ } }
        try { writeActivityRef?.(); } catch { /* best effort — the ack stamp is advisory */ }
        // Re-arm: an upgrade that aborts (successor died before binding) must
        // leave this worker drainable by the surviving old daemon, and a LATER
        // upgrade/drain needs the handler again. (The drain path never re-arms —
        // the worker is on its way out.)
        process.once(SUPERVISOR_DRAIN_SIGNAL, onDrainSignal);
        return;
      }
      // #322: keep a handler installed for the rest of the drain. A drain is
      // idempotent, but with NO listener a second SIGUSR2 (e.g. `supervisor stop`
      // arriving while a `reload` is already draining this worker) takes the
      // signal's DEFAULT action — terminate — killing the in-flight job.
      process.on(SUPERVISOR_DRAIN_SIGNAL, onRepeatDrainSignal);
      // #339: republish the marker so the daemon's wedge escalation sees a marker
      // fresher than the drain signal (it fails closed on a stale one).
      try { writeActivityRef?.(); } catch { /* best effort */ }
      gracefulDrain(SUPERVISOR_DRAIN_SIGNAL);
    };
    const onRepeatDrainSignal = () => {
      logger.info(`Received ${SUPERVISOR_DRAIN_SIGNAL} — already draining; waiting on ${inFlightCount()} in-flight job(s) to finish.`);
    };
    process.once(SUPERVISOR_DRAIN_SIGNAL, onDrainSignal);
    // #309 review: publish that the handler is installed, so an upgrade handoff
    // can retarget this worker even before (or without ever) leasing.
    try { markSignalReady(); writeActivityRef?.(); } catch { /* best effort */ }
    // #328: `on`, not `once` — a second SIGTERM/SIGINT must still reach
    // forceAbort (which escalates a stuck teardown) rather than being dropped.
    process.on('SIGINT', onSigint);
    process.on('SIGTERM', onSigterm);
  });
  } finally {
    // Restore the caller's timestamp flag now the worker lifecycle has ended
    // (normal return OR a setup throw), so a reused host process's next command
    // does not inherit this worker's timestamping. Best-effort and synchronous.
    enableWorkerLogTimestamps(prevWorkerLogTimestamps);
  }
}



// ---------------------------------------------------------------------------
// metadata + commands
// ---------------------------------------------------------------------------

// Internal helpers exported for tests/tooling only. c8ctl consumes just
// `metadata` and `commands`; these named exports are inert to it.
export { resolveBinary, findBinary, launcherEnvMarkers };
export {
  backupReadModelsBeforeUpgrade,
  parseSha256Sums,
  processosReleaseBase,
  verifyProcessosChecksum,
  verifyProcessosAttestation,
  downloadProcessosBinary,
  pruneReadModelBackups,
  sanitizeVersionTag,
  READ_MODEL_BACKUP_RING,
};
export { setConfig, unsetConfig, readConfig, writeConfig, getConfigFile, SETTING_ALIASES };
export { attachSupervisorConsole, runSupervisorUpgrade, SUPERVISOR_CONSOLE_HELP };
export { buildNpmInvocation };
export { resolveAgenticConfig, LOCAL_AGENTIC_TOKEN };
export { resolveAgenticSetting, PROTOCOLS, PERMISSION_MODES };
export { resolveAgenticTarget, discoverAgenticHubs, probeAgenticChannel, normalizeProjectApps, isLoopbackHost, resolveAgenticWsAuthHeaders, createAgenticAuthAliasRegistry };
export {
  orderProbeAddresses,
  resolveProbeCandidates,
  raceProbeCandidates,
  isLinkLocalAddress,
  agenticChannelIsStale,
  agenticPresenceIsStale,
  jitteredDelay,
  makeJitteredReconnectSchedule,
  startAgenticChannelWatchdog,
};
export { compareSemver, githubRepoSlug, filterReleasesSince, renderReleaseBody };
export { probeAgentCliVersion };
export { HARNESS_PROTOCOL_VERSION, buildAgenticCapability };
export { settleRunError };
export {
  webConsoleUrl,
  consoleLinkLabel,
  hireWorker,
  assignCapabilities,
};
export {
  normalizeTaskEnvelope,
  collectEnvelopeFrom,
  classifyRepoEnvelope,
  isPlausibleRepoUrl,
  parseLinkedResources,
  pickLinkedResource,
  resolveBrokerRestConfig,
  resolveAutoRestConfig,
  resolveWorkerEngineBase,
  resolveWorkerPollEngineBase,
  resolveLinkedPromptBase,
  resourceContentUrl,
  fetchLinkedResourceContent,
  resolveLinkedPrompt,
  resolveLinkedPromptSource,
  normalizeRestBase,
  coerceBool,
  coerceInt,
  deepMerge,
  resolveJobSecrets,
  makeSecretResolver,
  createHostSecretResolver,
  createFileSecretResolver,
  defaultSecretsFilePath,
  parseSecretsFileContent,
  readSecretsFile,
  updateSecretsFile,
  snapshotSecretResolver,
  writeSecretsFile,
  formatMissingSecretsMessage,
  sanitizeJobErrorMessage,
  failProvisioningJob,
  checkWorkerSecrets,
  quickCheckWorkerSecrets,
  describeGhAuthReadOutcome,
  classifyGhAuthRead,
  ghAuthLastReadFailureReason,
  withGhOnPath,
  ghPathNotice,
  supervisorBlockedLines,
  buildActivityPayload,
  supervisorSecretCmd,
  buildAgentPayload,
  buildAgentStdin,
  buildResultEnvelope,
  buildWorldMarker,
  parseAgentResultObject,
  readAgentResultFile,
  parseResultFromStdout,
  sanitizeResultVars,
  hasEffectiveResultVars,
  pickAgentResult,
  stdoutStrippedOfEmptyResult,
  detectEmptyAgentJob,
  detectProtocolMismatch,
  effectiveHarnessProtocol,
  commandLineHasAcpSelector,
  shellWrappedScript,
  buildResultNudgePrompt,
  resolveAgentResultWithNudge,
  parseEnvPairs,
  normalizeEnvMap,
  normalizeArgList,
  hasValuelessArg,
  shQuote,
  buildAgentCommandLine,
  reapAgentContainers,
  diskBudgetOk,
  containerEngineAvailable,
  runAgentJob,
  spawnCapturePty,
  spawnCaptureAcp,
  sampleSubtreeCpu,
  sampleSubtreeCpuPs,
  sampleWorkspaceCpu,
  sampleWorkspaceCpuProc,
  sampleWorkspaceCpuLsof,
  createIdleLivenessMonitor,
  pidSetChanged,
  resolveLivenessOverrides,
  parsePsTime,
  ensureAcpFlag,
  provisionRepo,
  finalizeGit,
  runGit,
  sanitizeBranchSegment,
  shouldPreserveRunDir,
  setupWorkspaceCheckpoints,
  ghHasOpenPr,
  computeRelayCloseReason,
  describeGitFailure,
  boundGitOutput,
  reconcileAgentPr,
  resolveCommitterIdentity,
  isPlaceholderEmail,
  postAgentAttribution,
  reapAgentRunDirs,
  reapChildRunDirs,
  reapOwnedNamespace,
  reclaimOrphanNamespaces,
  allocateWorkerNamespace,
  workerNamespaceDir,
  readOwnerRecord,
  incarnationLiveness,
  pidStartToken,
  newIncarnationId,
  writeJobMarker,
  recordHarnessPid,
  removeJobMarker,
  readJobMarkers,
  namespaceHasLiveHarness,
  authUrl,
  githubCloneToken,
  githubCloneTokenWithSource,
  ghAuthTokenFromCli,
  primeGhAuthToken,
  refreshGhAuthToken,
  refreshGhAuthTokenAsync,
  invalidateGhAuthToken,
  recoverGhTokenAfterAuthFailure,
  setGhAuthTokenReader,
  resetGhAuthTokenReader,
  GH_AUTH_READ_FAILED,
  adoptGhAuthToken,
  adoptGhAuthTokenAsync,
  readGhAuthTokenAsync,
  ghCredentialEnvName,
  applyRotatedGhCredential,
  ghAuthTokenInfo,
  describeGhAuthToken,
  ghTokenFingerprint,
  ghTokenScopes,
  ghTokenScopesAsync,
  isGitAuthFailure,
  pushWithAuthRecovery,
  runPushSync,
  runPushAsync,
  brokeredAgentPush,
  brokeredPushFailureSummary,
  isTransientPushDisconnect,
  ASKPASS_JS_SOURCE,
  writeAskpass,
  brokerProtectedBranches,
  isSshRemoteUrl,
  runGitAsyncForPush,
  startGhAuthTokenRefresh,
  GH_AUTH_TOKEN_TTL_MS,
  ghAuthEnv,
  redactToken,
  agentRunsRoot,
  ProvisionError,
  normalizeStoredProfile,
  applyAssign,
  resolveAssignInputs,
  jobTypeMatrix,
  diffJobTypes,
  parseJobTypeFlags,
  scanAgentTaskLeaves,
  serviceTaskIsExternalAgent,
  externalAgentElementIds,
  serviceTaskOptsOutOfAutoSubscribe,
  autoSubscribeOptOutElementIds,
  readDeployedAgentJobTypes,
  defaultXmlCacheRoot,
  defaultC8RestReader,
  createEngineAuthResolver,
  withEngineAuthFetch,
  withTransientFetchRetry,
  withLogTimestamps,
  enableWorkerLogTimestamps,
  syncWorkerLogTimestamps,
  getLogger as __getLoggerForTest,
  describeFetchError,
  isTransientFetchError,
  isEngineAuthError,
  resolveAutoJobTypes,
  loadSupervisorRuntime,
  createAgenticEndpoint,
  createSupervisorDeps,
  bindJobSettle,
  withSettlementPendingMarker,
  composeFencedSettleJob,
  isLeaseLostSettleError,
  pruneActivationGuard,
  enableEngineHappyEyeballs,
  preferIpv4Resolution,
  isLikelyLocalNetworkTccBlock,
  isUnderLaunchdSupervisorService,
  isPrivateLanIPv4,
  localNetworkTccHint,
  SUPERVISOR_SERVICE_LABEL_PREFIX,
  ipv4FirstNodeOptions,
  withIpv4FirstNodeOptions,
  DNS_RESULT_ORDER_IPV4_FIRST,
  workAgent,
  checkSetupAbort,
  derivePollTimeoutMs,
  AGENT_TASK_NS,
  AGENT_RESULT_KEY,
  LINKED_RESOURCES_HEADER,
  DEFAULT_PROMPT_LINK_NAME,
  RESULT_SENTINEL,
  RESERVED_RESULT_KEYS,
  SANDBOXES,
  EDITOR_NOOP_ENV,
  EDITOR_NOOP_VALUE,
};
export {
  reconstructWorkArgs,
  resolveConnectionProfile,
  withConnectionProfileArg,
  supervisorWorkerId,
  autoWorkerName,
  sanitizeNameToken,
  isValidWorkerName,
  randomNameSuffix,
  extractNameFlag,
  parseInstancesCount,
  extractInstancesFlag,
  redactWorkArgs,
  supervisorBackoffMs,
  encodeFrame,
  decodeFrames,
  formatDuration,
  summarizeSupervisorWorker,
  formatSupervisorDrainLines,
  formatSupervisorStatus,
  statusFromState,
  stateFromStatus,
  supervisorDaemonDescriptor,
  formatSupervisorLogsLines,
  reageSupervisorStatus,
  clampToWidth,
  createSupervisorLiveView,
  printSupervisorStatus,
  supervisorStatusSignature,
  supervisorJobCell,
  countSupervisorInFlight,
  supervisorEngineCell,
  supervisorAgenticCell,
  supervisorGhAuthCell,
  agenticStateForTarget,
  normalizeAgenticMessage,
  activityMarkerReadyFor,
  drainSignalReadyFor,
  workerPredatesSignalReady,
  incompatibleSnapshotWorkers,
  unknownSnapshotWorkers,
  classifySnapshotCompat,
  snapshotRecActivityFile,
  reloadReadyTimeoutMsFor,
  awaitSnapshotCompat,
  reloadCredentialsReady,
  waitForChildExit,
  supervisorWorkerActivityFile,
  SETTLEMENT_PENDING_GHOST_TTL_MS,
  WORK_FORWARD_FLAGS,
  installParentDeathWatchdog,
  runSupervisorDaemon,
  startSupervisorDaemon,
  supervisorRequest,
  supervisorStartCmd,
  supervisorAddCmd,
  supervisorReloadCmd,
  supervisorUpgradeCmd,
  supervisorReloadCredentialsCmd,
  workforceReloadCmd,
  runningSupervisor,
  readSupervisorState,
  clearSupervisorState,
  readFleetState,
  writeFleetState,
  clearFleetState,
  clearFleetAfterDaemonExit,
  uninstallSupervisorServiceDarwin,
  uninstallSupervisorServiceLinux,
  normalizeFleetRecords, seedFleetFromLegacyDaemon,
  getSupervisorFleetFile,
  supervisorDaemonLogFile,
  SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS,
  FORCE_STOP_DAEMON_GRACE_MS,
  WORKER_FORCE_STOP_BACKSTOP_MS,
  PRE_ABORT_HOOK_MS,
  PRE_ABORT_CHECKPOINT_MS,
  STOP_GRACE_MS,
  FORCE_STOP_RECOVERY_MS,
  getSupervisorSocketPath,
  getSupervisorStateFile,
  isSshSession,
  stateHomeOverridden,
  sshAutoInstallPolicy,
  serviceDirOverride,
  defaultStateHome,
  resolveDarwinStateLayout,
  agentRunsWhitespaceWarning,
  xmlEscape,
  supervisorServiceLabel,
  launchAgentPlistPath,
  systemdUnitName,
  systemdUserUnitPath,
  launchdDomainTarget,
  launchdServiceTarget,
  supervisorServiceEnv,
  buildLaunchAgentPlist,
  buildSystemdUserUnit,
  chooseUpgradeHandover,
  upgradeRefusalMessage,
  runSupervisorServiceAnchor,
  handoverExitCode,
  forwardStopToSuccessor,
  SUPERVISOR_HANDOVER_EXIT_CODE,
  SUPERVISOR_ANCHOR_PID_ENV,
  installedServiceUsesAnchor,
  SUPERVISOR_SERVICE_VERB,
  supervisorServiceInstalled,
  shouldWarnSshTeardown,
  ensureLaunchAgentStarted,
};

export {
  WORKFORCE_MANIFEST_VERSION,
  DEFAULT_WORKFORCE_MANIFEST,
  isValidManifestName,
  emptyWorkforceManifest,
  parseRolesList,
  rolesToJobTypes,
  manifestEntryToWorkArgs,
  workforceOwnerPrefix,
  workforceWorkerName,
  workforceProfileFromWorkerName,
  isWorkforceOwnedWorker,
  expandWorkforceDesired,
  reconcileWorkforce,
  normalizeManifestEntry,
  validateWorkforceManifest,
  readWorkforceManifestStrict,
  writeWorkforceManifest,
  listWorkforceManifestNames,
  getWorkforceDir,
  getWorkforceManifestFile,
  upsertManifestEntry,
  removeManifestEntry,
  describeEntryRoles,
  formatWorkforceManifest,
  buildWorkforceStatus,
  formatWorkforceStatus,
  workforceManifestName,
  lastManifestValue,
  hostOutputIsJson,
};

export const metadata = {
  name: 'c8ctl-plugin-nano',
  description: 'Start, inspect, and stop a local Nano BPM (nanobpmn) cluster',
  commands: {
    nano: {
      description: 'Manage a local Nano BPM cluster — start, status, stop, logs',
      examples: [
        { command: 'c8ctl nano start', description: 'Start a single-node Nano BPM cluster' },
        { command: 'c8ctl nano start 3', description: 'Start a 3-node local cluster' },
        {
          command: 'c8ctl nano start 3 --rf 3',
          description: 'Start a 3-node Raft-replicated cluster (RF=3)',
        },
        { command: 'c8ctl nano start 3 --port 9000', description: 'Start 3 nodes on ports 9000..9002' },
        { command: 'c8ctl nano start --capture', description: 'Start with trace capture for historical replay/analysis' },
        { command: 'c8ctl nano start --in-memory --history-max 50000', description: 'Stress mode: no disk journal, cap retained instances in RAM' },
        { command: 'c8ctl nano status', description: 'Show cluster status and per-node health' },
        { command: 'c8ctl nano tls init', description: 'Create a private cluster CA (P-384) for files-mode cluster TLS' },
        { command: 'c8ctl nano tls issue --node node-0', description: 'Issue node 0\'s cluster certificate (default SANs 127.0.0.1,localhost); start uses files mode once every node has one' },
        { command: 'c8ctl nano start 3 --cluster-tls off', description: 'Start 3 nodes with plaintext cluster traffic (trusted network / mixed-version roll only)' },
        { command: 'c8ctl nano pause 1', description: 'Freeze node 1 (SIGSTOP) to simulate a node failure' },
        { command: 'c8ctl nano resume 1', description: 'Resume node 1 (SIGCONT) to bring it back online' },
        { command: 'c8ctl nano logs 1 --follow', description: "Stream node 1's log" },
        { command: 'c8ctl nano stop', description: 'Stop the running cluster (keep data)' },
        { command: 'c8ctl nano stop --purge', description: 'Stop the cluster and delete engine data' },
        { command: 'c8ctl nano restart', description: 'Stop and start the cluster (keep data)' },
        { command: 'c8ctl nano restart --purge', description: 'Restart the cluster from a clean slate (delete engine data)' },
        { command: 'c8ctl nano clean', description: 'Wipe journal/data + logs on disk (keeps models/workers)' },
        { command: 'c8ctl nano set bin <path>', description: 'Set the nanobpmn server binary path' },
        { command: 'c8ctl nano unset bin', description: 'Clear a custom binary path and return to the managed/release binary' },
        { command: 'c8ctl nano set model-dir <path>', description: 'Set the workspace dir (models + workers)' },
        { command: 'c8ctl nano config', description: 'Show current plugin configuration and paths' },
        { command: 'c8ctl nano update', description: 'Pull the latest published nano release (re-installs via npm)' },
        { command: 'c8ctl nano update --check', description: 'Check for a newer nano release and show the changelog since the installed version (no install)' },
        { command: 'c8ctl nano hire', description: 'Interactively create a CLI agent worker profile (name, rank, command, model, capabilities)' },
        { command: 'c8ctl nano hire --name reviewer --rank senior --command copilot --model gpt-5 --capabilities code-review,testing', description: 'Create a profile non-interactively' },
        { command: 'c8ctl nano hire --name coder --rank senior --command copilot --arg --allow-all', description: 'Hire copilot with a command-line switch (copilot --allow-all)' },
        { command: 'c8ctl nano hire --name coder --rank senior --command copilot --env COPILOT_ENABLE_ALL_TOOLS=1', description: 'Persist a harness startup env var (e.g. permissions) on the profile' },
        { command: 'c8ctl nano hire --list', description: 'List hired agent profiles' },
        { command: 'c8ctl nano hire --name coder --rank senior --command "agent-harness" --sandbox docker --image ghcr.io/acme/agent:1', description: 'Create a profile that runs each job in a throwaway Docker container' },
        { command: 'c8ctl nano hire --name coder --rank senior --command copilot --terminal pty', description: 'Opt this role into a full, steerable live terminal (PTY) streamed on the agentic relay lane (default: pipe)' },
        { command: 'c8ctl nano hire --name coder --rank senior --command copilot --protocol acp --permission yolo', description: 'Drive this role over ACP (JSON-RPC/stdio) — ACTIVE on the host executor (sandbox=none); container sandboxes do not yet run ACP (pipe-only today; --terminal pty is host-only). permission yolo is enforced; escalate/filter are reserved (persisted, warned, behave like yolo)' },
        { command: 'c8ctl nano assign reviewer code-review,testing', description: 'Grant more capabilities (comma-separated, like hire) to an existing hire — additive; running workers hot-reload it' },
        { command: 'c8ctl nano work reviewer', description: 'Spawn Nano job workers for the "reviewer" profile and poll for work' },
        { command: 'c8ctl nano work coder --auto', description: 'Zero-config: serve every deployed agent job type read straight from the engine — no capability, no wiring (great for a local single-tenant plane)' },
        { command: 'c8ctl nano work coder --auto --auto-scope my-app', description: 'Zero-config, scoped to one app: serve only agent job types deployed under process ids prefixed "my-app"' },
        { command: 'c8ctl nano work coder --sandbox docker --image ghcr.io/acme/agent:1', description: 'Run jobs in isolated containers with disk-hygiene reaping' },
        { command: 'NANO_AGENTIC_URL=http://localhost:8080 NANO_AGENTIC_SECRET=<shared-secret> c8ctl nano work reviewer', description: 'Enrol the worker on the app\'s same-port /agentic channel in SECURE mode (same NANO_AGENTIC_SECRET as the server) so it appears live (presence + relay terminals) on the Workforce visibility page' },
        { command: 'c8ctl nano supervisor start --worker reviewer --worker coder', description: 'Start a detached supervisor managing several workers from one terminal' },
        { command: 'c8ctl nano supervisor install', description: 'Install a session-independent supervisor service (macOS LaunchAgent in gui/$UID; Linux systemd --user + lingering) so the fleet survives SSH logout and returns at login/reboot' },
        { command: 'c8ctl nano supervisor uninstall', description: 'Remove the installed supervisor service (LaunchAgent / systemd --user unit)' },
        { command: 'c8ctl nano supervisor', description: 'Attach an interactive console to the supervisor (detach with Ctrl-D, leaving it running)' },
        { command: 'c8ctl nano supervisor status', description: 'List supervised workers (state, ENGINE + AGENTIC visibility diagnostics, serviced job / idle, pid, restarts, uptime) without the console' },
        { command: 'c8ctl nano supervisor add decider', description: 'Add a supervised worker (forwarding work flags) to the running supervisor' },
        { command: 'c8ctl nano supervisor add reviewer --instances 3', description: 'Add 3 distinct auto-named instances of a profile in one call' },
        { command: 'c8ctl nano supervisor restart reviewer', description: 'Restart a supervised worker by id or profile' },
        { command: 'c8ctl nano supervisor reload', description: 'Adopt updated harness code with zero downtime: after `nano update`, roll through the fleet draining in-flight jobs and respawning each worker so it re-reads the new plugin (workers only — use `supervisor upgrade` for the daemon)' },
        { command: 'c8ctl nano supervisor upgrade', description: 'Rolling hot-upgrade of the supervisor DAEMON itself (alias: `reload --daemon`): a successor daemon on the new code takes the control socket and ADOPTS the running workers (no drain — in-flight jobs never stop), then the old daemon exits. Status shows `upgrade: rolling <from> → <to>` while it runs' },
        { command: 'c8ctl nano supervisor reload-credentials', description: 'After a `gh auth login`/`refresh`, tell every worker to re-read its gh token from the CLI now (async; the still-valid old token is served until the new one lands; no drain, in-flight jobs keep running) — status shows each worker\'s token age/scopes' },
        { command: 'c8ctl nano supervisor stop', description: 'Stop the supervisor daemon and all its workers' },
        { command: 'c8ctl nano workforce add copilot --instances 5 --auto', description: 'Compose a reusable fleet: 5 copilot workers serving every deployed agent job type (--auto)' },
        { command: 'c8ctl nano workforce add qwen --instances 2 --roles pr-review,feature', description: "Add an entry mapped to explicit job types (<rank>:pr-review, <rank>:feature, where <rank> is the qwen hire's rank at start) — does not mutate the hired profile" },
        { command: 'c8ctl nano workforce start', description: "Ensure the daemon is up, then reconcile running workers to the 'default' manifest (idempotent — a second run changes nothing)" },
        { command: 'c8ctl nano workforce start --manifest review-only', description: 'Bring up a named manifest (<stateHome>/workforce/review-only.json)' },
        { command: 'c8ctl nano workforce status --json', description: 'Manifest entries joined against live supervisor status (desired vs actual), machine-readable for the install script / CI' },
        { command: 'c8ctl nano workforce list', description: 'Print the default manifest and list the manifests that exist on this machine' },
        { command: 'c8ctl nano workforce stop', description: "Remove this manifest's workers; stop the daemon too if no supervised workers remain" },
        { command: 'c8ctl nano workforce reload', description: "Hot-adopt updated code into this manifest's workers (rolling graceful drain+respawn, zero downtime)" },
      ],
    },
    processos: {
      description: 'Manage a local ProcessOS instance — start, status, stop, logs, config',
      examples: [
        { command: 'c8ctl processos set download-url <url>', description: 'Enable the closed beta + auto-download the matching binary' },
        { command: 'c8ctl processos set bin <path>', description: 'Point the plugin at a ProcessOS binary you already have' },
        { command: 'c8ctl processos start', description: 'Start ProcessOS against the local Nano BPM engine' },
        { command: 'c8ctl processos start --nano-url http://localhost:8080', description: 'Start against a specific engine' },
        { command: 'c8ctl processos status', description: 'Show ProcessOS status and health' },
        { command: 'c8ctl processos logs --follow', description: "Stream ProcessOS's log" },
        { command: 'c8ctl processos stop', description: 'Stop the running ProcessOS instance' },
        { command: 'c8ctl processos set port 8090', description: 'Set the listen port' },
        { command: 'c8ctl processos set nano-url <url>', description: 'Set the target Nano BPM engine URL' },
        { command: 'c8ctl processos set env PROCESSOS_LLM_MODEL=...', description: 'Set a passthrough env var' },
        { command: 'c8ctl processos config', description: 'Show current ProcessOS configuration and paths' },
      ],
    },
  },
};

export const commands = {
  nano: {
    flags: {
      nodes: { type: 'string', description: 'Number of nodes to start (alt to positional arg)' },
      port: { type: 'string', description: 'start: base port (node i = basePort+i); status: endpoint port to probe (default 8080)' },
      partitions: { type: 'string', description: 'Total partitions across the cluster (default = node count)' },
      rf: { type: 'string', description: 'Replication factor; >1 enables Raft (default 1)' },
      raft: { type: 'boolean', description: 'Force per-partition Raft on/off (default: on when rf>1)' },
      capture: { type: 'boolean', description: 'start: enable trace capture (recorded-input replay) on every node' },
      'in-memory': { type: 'boolean', description: 'start: run with NO on-disk journal/read-model (in-memory engine; state lost on restart). Alias: --no-journal' },
      'no-journal': { type: 'boolean', description: 'start: alias for --in-memory' },
      'history-max': { type: 'string', description: 'start: cap retained terminal instances in the read model (NANOBPMN_HISTORY_MAX_INSTANCES; 0/unset = unbounded)' },
      console: { type: 'string', description: 'start: runtime console profile off|observe|studio (NANOBPMN_CONSOLE; default studio)' },
      follow: { type: 'boolean', description: 'logs: stream output (tail -F)', short: 'f' },
      purge: { type: 'boolean', description: 'stop/restart: also delete per-node engine data' },
      'keep-fleet': { type: 'boolean', description: 'supervisor stop: keep the desired-fleet record (fleet.json) so the next supervisor start restores the same workers' },
      force: { type: 'boolean', description: 'start: stop any existing cluster first; supervisor/workforce stop, supervisor remove, workforce remove --stop: abort in-flight work (kill harness, yield jobs for retry) instead of the default graceful drain' },
      stop: { type: 'boolean', description: 'workforce remove: also stop the removed entry\'s running workers (graceful drain by default; --force aborts in-flight work)' },
      'no-wait': { type: 'boolean', description: 'supervisor remove: request the drain and return immediately instead of waiting for the workers to exit' },
      workspace: { type: 'boolean', description: 'clean: also delete the workspace (models + workers)' },
      check: { type: 'boolean', description: 'update: report whether a new release is available (with the changelog since the installed version); do not install' },
      binary: { type: 'string', description: 'Path to the nanobpmn server binary' },
      'cluster-tls': { type: 'string', description: 'start/restart (multi-node): cluster transport TLS auto|files|off (default: files when `nano tls issue` made a certificate for every node, else auto). Use off only on a trusted network or during a mixed-version roll' },
      dir: { type: 'string', description: 'tls: directory for the cluster CA and node certificates (default <stateHome>/cluster-tls; tls init --dir is remembered)' },
      node: { type: 'string', description: 'tls issue: node name to issue a certificate for (local node i = node-<i>)' },
      san: { type: 'string', description: `tls issue: comma-separated DNS names / IPs for the certificate (default ${CLUSTER_TLS_DEFAULT_SANS})` },
      days: { type: 'string', description: 'tls issue: certificate validity in days (1-3650, server default 365)' },
      name: { type: 'string', description: 'work/supervisor add: worker name (auto ‹host›-‹profile›-‹random› if omitted); hire/assign: agent profile name' },
      rank: { type: 'string', description: 'hire: agent rank (principal|senior|junior|decider)' },
      command: { type: 'string', description: 'hire: CLI command that runs the agent harness (e.g. copilot, claude, pi)' },
      arg: { type: 'string', multiple: true, description: 'hire/work/workforce add: command-line switch/arg appended to the harness command (repeatable), e.g. --arg --allow-all. Persisted on hire; work appends more; workforce add sets the entry args.' },
      model: { type: 'string', description: 'hire: model name passed to the harness (AGENT_MODEL)' },
      capabilities: { type: 'string', description: 'hire/assign: comma-separated capability list' },
      sandbox: { type: 'string', description: 'hire/work: execution sandbox none|docker|podman (default none). Containers isolate each job.' },
      image: { type: 'string', description: 'hire/work: container image the agent runs in (required for --sandbox docker|podman)' },
      terminal: { type: 'string', description: 'hire: live-terminal mode for this role — pty (full terminal, streamed + steerable on the relay lane) or pipe (default). NANO_AGENTIC_TERMINAL overrides at work time.' },
      protocol: { type: 'string', description: 'hire: harness protocol pipe|acp|decide (default pipe). decide answers each job with one `nano-coder --decide -` run (the task prompt is the decision JSON; answers go to the `decision` variable). acp drives the harness over ACP (JSON-RPC 2.0 over stdio) on the host executor (sandbox=none); container sandboxes (docker/podman) do NOT yet run ACP and are pipe-only today (--terminal pty is host-only; container ACP lands downstream). NANO_AGENTIC_PROTOCOL overrides at work time.' },
      permission: { type: 'string', description: 'hire: ACP permission policy (default yolo). yolo auto-allows all permission requests. escalate|filter are RESERVED/not-yet-active in this build (pending nano-workforce#559): they are persisted but not enforced and effectively behave like yolo (auto-allow). NANO_AGENTIC_PERMISSION overrides at work time.' },
      env: { type: 'string', multiple: true, description: 'hire/work: static env var for the harness as NAME=VALUE (repeatable); persisted on hire, work extends/overrides. E.g. permission toggles.' },
      'secret-resolver': { type: 'string', description: 'work: secret resolver for task secretRefs (host = process env + <stateHome>/secrets.env; file or file:<path> = dotenv/JSON file; default host)' },
      'reap-age': { type: 'string', description: 'work: age in ms before a finished agent container or job workspace is reaped (default 3600000)' },
      'reap-interval': { type: 'string', description: 'work: how often to sweep finished agent containers and job workspaces in ms (default 300000)' },
      'min-free-mb': { type: 'string', description: 'work: shed jobs when the engine data root (container) or the host temp/agent-runs filesystem (host) has less than this many MB free (default 1024)' },
      'clone-timeout': { type: 'string', description: 'work: max time in ms for cloning a task repository on the host (default 120000)' },
      'keep-runs': { type: 'boolean', description: 'work: keep per-job workspaces under <state>/agent-runs instead of deleting them after each job (debug)' },
      stream: { type: 'boolean', description: 'work: tee each agent job\'s live stdout/stderr to this console, prefixed with the job type + key (spy/debug)' },
      list: { type: 'boolean', description: 'hire: list existing agent profiles instead of creating one' },
      'job-timeout': { type: 'string', description: 'work: OPTIONAL absolute hard cap on total harness runtime per job in ms; the process is killed past this. Default 0 = unlimited (the broker lock is auto-managed — see --recovery-window / --idle-timeout).' },
      'recovery-window': { type: 'string', description: 'work: broker activation-lock window in ms, auto-refreshed while the agent runs; also the node-loss reclaim time (a dead/killed worker\'s job is re-activated within this). Default 300000.' },
      'idle-timeout': { type: 'string', description: 'work: max ms an agent may produce no stdout/stderr before it is killed as wedged (stops lock extension → job reclaimed). Default 300000.' },
      'lock-grace': { type: 'string', description: 'work: DEPRECATED and ignored — the broker lock is now auto-managed via --recovery-window.' },
      'poll-timeout': { type: 'string', description: 'work: broker long-poll window in ms each activateJobs request is held open (fewer reconnects → fewer transient connect errors); default 30000, 0 = broker default, negative = return immediately' },
      'job-type': { type: 'string', multiple: true, description: 'work: extra job type to service alongside the rank×capability matrix (repeatable)' },
      auto: { type: 'boolean', description: 'work / workforce add: zero-config enrolment — serve ALL deployed agent job types read straight from the engine (no capability, no app enrol endpoint, no channel). Mutually exclusive with capability-resolved serving (--roles); has NO capability gate (serves any deployed agent job on the engine). For workforce add it sets roles: "auto" in the manifest.' },
      'auto-scope': { type: 'string', description: 'work / workforce add: with --auto, narrow the served agent job types to those whose bpmn:process id equals or is prefixed by this value (one app/network). Default: all agent job types on the engine. For workforce add it sets autoScope in the manifest.' },
      worker: { type: 'string', multiple: true, description: 'supervisor start: profile to launch as a supervised worker (repeatable)' },
      instances: { type: 'string', description: `supervisor add / workforce add: spawn/compose N distinct instances of the profile in one call (default 1, max ${MAX_ADD_INSTANCES}; for supervisor add cannot combine with --name)` },
      attach: { type: 'boolean', description: 'supervisor start: attach the interactive console after starting the daemon' },
      surge: { type: 'string', description: 'supervisor/workforce reload: how many BUSY workers may have a new-code replacement booting at once (surge-then-drain; default 1, or `all`). Idle workers always swap at once (issue #340)' },
      daemon: { type: 'boolean', description: 'supervisor reload: roll the DAEMON process itself onto the on-disk code (alias of `supervisor upgrade`) instead of rolling worker code' },
      manifest: { type: 'string', description: `workforce: manifest name to operate on (default ${DEFAULT_WORKFORCE_MANIFEST}); each subcommand reads/writes <stateHome>/workforce/<name>.json. Renamed from --profile (which now collides with c8ctl's global connection-profile flag).` },
      roles: { type: 'string', description: 'workforce add: comma-separated role list for the entry (→ --job-type <rank>:<role> at start); mutually exclusive with --auto' },
    },
    handler: async (args, flags, ctx) => {
      const logger = getLogger();
      const req = parseRequest(args, flags);

      if (!req.subcommand || !VALID_SUBCOMMANDS.includes(req.subcommand)) {
        printUsage();
        return;
      }

      let failed = false;
      try {
        switch (req.subcommand) {
          case 'start':
            await startCluster(req);
            break;
          case 'stop':
            await stopCluster(req);
            break;
          case 'status':
            await statusCluster(req);
            break;
          case 'log':
          case 'logs':
            logsCluster(req);
            break;
          case 'restart':
            await stopCluster({ purge: req.purge });
            await startCluster({ ...req, force: true });
            break;
          case 'pause':
            controlNode(req, { signal: 'SIGSTOP', verb: 'pause', paused: true });
            break;
          case 'resume':
            controlNode(req, { signal: 'SIGCONT', verb: 'resume', paused: false });
            break;
          case 'clean':
            cleanCluster(req);
            break;
          case 'set':
            setConfig(req);
            break;
          case 'unset':
            unsetConfig(req);
            break;
          case 'config':
            showConfig();
            break;
          case 'update':
            await updatePlugin(req);
            break;
          case 'hire':
            await hireWorker(req, flags);
            break;
          case 'assign':
            await assignCapabilities(req, flags);
            break;
          case 'work':
            await workAgent(req, flags, ctx);
            break;
          case 'supervisor':
            await supervisorCommand(req, flags, ctx);
            break;
          case 'workforce':
            await workforceCommand(req, flags, ctx);
            break;
          case 'tls':
            await tlsCommand(req, flags);
            break;
          case 'fence-check': {
            // Issue #320: the agent-side lease check. Exit 0 held, 1 lost (fence
            // written), 75 unknown/transient — so it bypasses the generic failure path.
            const { runFenceCheck } = await import('./nano-fence.mjs');
            const { code, message } = await runFenceCheck();
            if (code === 0) logger.output(message); else logger.error(message);
            process.exit(code);
          }
        }
      } catch (error) {
        logger.error(`nano ${req.subcommand} failed: ${error instanceof Error ? error.message : error}`);
        failed = true;
      }
      maybeNotifyUpdate(req.subcommand);
      if (failed) process.exit(1);
    },
  },
  processos: {
    flags: {
      port: { type: 'string', description: 'start: listen port (default 8090)' },
      'nano-url': { type: 'string', description: 'start: target Nano BPM engine URL (default http://localhost:8080)' },
      binary: { type: 'string', description: 'Path to the ProcessOS binary' },
      'spawn-nano': { type: 'boolean', description: 'start: force ProcessOS to spawn its own pilot Nano engine (default on when a nano binary is available)' },
      'no-spawn-nano': { type: 'boolean', description: 'start: do NOT spawn a pilot engine; use the --nano-url engine for the pilot too' },
      follow: { type: 'boolean', description: 'logs: stream output (tail -F)', short: 'f' },
      force: { type: 'boolean', description: 'start: stop any existing instance first' },
    },
    handler: async (args, flags) => {
      const logger = getLogger();
      const req = parseProcessosRequest(args, flags);

      if (!req.subcommand || !PROCESSOS_VALID_SUBCOMMANDS.includes(req.subcommand)) {
        printProcessosUsage();
        return;
      }

      // ProcessOS is a closed beta: gate the operational commands until the
      // user has opted in (download URL set or a binary on their system).
      // `set`/`config` stay open so users can configure/inspect at any time.
      const ungated = req.subcommand === 'set' || req.subcommand === 'config';
      if (!ungated && !processosEnabled(req)) {
        printProcessosClosedBeta();
        process.exit(1);
      }

      let failed = false;
      try {
        switch (req.subcommand) {
          case 'start':
            await startProcessos(req);
            break;
          case 'stop':
            await stopProcessos(req);
            break;
          case 'status':
            await statusProcessos();
            break;
          case 'log':
          case 'logs':
            logsProcessos(req);
            break;
          case 'restart':
            await stopProcessos({});
            await startProcessos({ ...req, force: true });
            break;
          case 'set':
            setProcessosConfig(req);
            break;
          case 'config':
            showProcessosConfig();
            break;
        }
      } catch (error) {
        logger.error(`processos ${req.subcommand} failed: ${error instanceof Error ? error.message : error}`);
        failed = true;
      }
      maybeNotifyUpdate(req.subcommand);
      maybeNotifyProcessosUpdate(req);
      if (failed) process.exit(1);
    },
  },
};

function printUsage() {
  console.log('Usage:');
  console.log('  c8ctl nano start [<nodes>] [--port <basePort>] [--partitions <n>] [--rf <n>] [--raft] [--capture] [--in-memory] [--history-max <n>] [--console <profile>] [--binary <path>]');
  console.log('  c8ctl nano status [--port <port>]');
  console.log('  c8ctl nano tls init [--dir <dir>] | tls issue --node <name> [--san <a,b>] [--days <n>] | tls status');
  console.log('  c8ctl nano stop [--purge]');
  console.log('  c8ctl nano logs [<nodeId>] [--follow]');
  console.log('  c8ctl nano pause <nodeId>');
  console.log('  c8ctl nano resume <nodeId>');
  console.log('  c8ctl nano restart [<nodes>] [--purge] ...');
  console.log('  c8ctl nano clean [--workspace]');
  console.log('  c8ctl nano set <bin|model-dir> <path>');
  console.log('  c8ctl nano unset <bin|model-dir>');
  console.log('  c8ctl nano config');
  console.log('  c8ctl nano update [--check]');
  console.log('  c8ctl nano hire [--name <n>] [--rank <r>] [--command <c>] [--arg <switch> ...] [--model <m>] [--capabilities <a,b>] [--sandbox none|docker|podman] [--image <ref>] [--terminal pty|pipe] [--protocol pipe|acp|decide] [--permission yolo|escalate|filter] [--env NAME=VALUE ...] [--list]');
  console.log('  c8ctl nano assign <profileName> <cap[,cap...]> [--name <n>] [--capabilities <a,b>]');
  console.log('  c8ctl nano work <profileName> [--auto [--auto-scope <p>]] [--arg <switch> ...] [--recovery-window <ms>] [--idle-timeout <ms>] [--job-timeout <ms>] [--poll-timeout <ms>] [--job-type <token> ...] [--sandbox none|docker|podman] [--image <ref>] [--env NAME=VALUE ...] [--secret-resolver host|file|file:<path>] [--min-free-mb <n>] [--clone-timeout <ms>] [--keep-runs] [--stream]');
  console.log('  c8ctl nano supervisor [start|install|uninstall|status|add|remove|restart|reload|reload-credentials|secret|stop|logs|attach] ... (manage many workers from one terminal)');
  console.log('  c8ctl nano workforce [add|remove|list|start|status|stop|reload] ... [--manifest <manifest>] (declarative, reusable fleet manifests)');
  console.log('');
  console.log('Subcommands:');
  console.log('  start    Spawn an N-node local cluster wired to talk to each other on localhost');
  console.log('  status   Show cluster status; queries /v2/topology (works for any running node)');
  console.log('  stop     Stop all nodes (add --purge to also delete engine data)');
  console.log('  logs     Show or follow node logs');
  console.log('  pause    Freeze a node (SIGSTOP) to simulate it failing');
  console.log('  resume   Resume a frozen node (SIGCONT) to bring it back online');
  console.log('  restart  Stop then start');
  console.log('  tls      Cluster transport TLS material: init a CA, issue node certificates (used by start in files mode)');
  console.log('  clean    Wipe journal/data + logs on disk (keeps models/workers)');
  console.log('  set      Persist a setting: "bin <path>" or "model-dir <path>"');
  console.log('  unset    Clear a setting ("bin" or "model-dir") back to its default');
  console.log('  config   Show current configuration and on-disk locations');
  console.log('  update   Pull the latest published nano release (--check to only report)');
  console.log('  hire     Create a CLI agent worker profile (rank + capabilities → job-type matrix)');
  console.log('  assign   Grant new capabilities (roles) to an existing hire (additive; comma-separated; workers hot-reload)');
  console.log('  work     Run a hired profile as Nano job workers, polling for work until Ctrl-C');
  console.log('  supervisor  Run/manage a fleet of workers from one terminal (detachable console + non-interactive control)');
  console.log('  workforce   Compose a reusable, declarative fleet manifest and reconcile it up/down (add|remove|list|start|status|stop|reload)');
  console.log('');
  console.log('Options:');
  console.log('  <nodes>              Number of nodes to start (default 1)');
  console.log('  --port <basePort>    start: base port (node i = basePort+i); status: port to probe (default 8080)');
  console.log('  --partitions <n>     Total partitions across the cluster (default = node count)');
  console.log('  --rf <n>             Replication factor; >1 enables Raft (default 1)');
  console.log('  --raft               Force Raft on (default: on iff rf>1)');
  console.log('  --capture            start: enable trace capture (recorded-input replay) on every node');
  console.log('  --in-memory          start: run with NO on-disk journal/read-model (alias --no-journal; state lost on restart)');
  console.log('  --history-max <n>    start: cap retained terminal instances in the read model (0/unset = unbounded)');
  console.log('  --console <profile>  start: runtime console profile off|observe|studio (default studio)');
  console.log('  --binary <path>      Path to the nanobpmn server binary (overrides "set bin")');
  console.log('  --purge              stop: also delete per-node engine data');
  console.log('  --force              start: stop any existing cluster first');
  console.log('  --workspace          clean: also delete the workspace (models + workers)');
  console.log('  --name <n>           hire/work/assign: agent profile name (alt to positional arg)');
  console.log('  --rank <r>           hire: agent rank (principal|senior|junior|decider)');
  console.log('  --command <c>        hire: CLI command that runs the agent harness');
  console.log('  --model <m>          hire: model name passed to the harness (AGENT_MODEL)');
  console.log('  --capabilities <a,b> hire/assign: comma-separated capability list');
  console.log('  --sandbox <s>        hire/work: execution sandbox none|docker|podman (default none)');
  console.log('  --image <ref>        hire/work: container image the agent runs in (required for docker|podman)');
  console.log('  --terminal <m>       hire: live-terminal mode pty|pipe (default pipe); pty streams a steerable terminal on the relay lane');
  console.log('  --protocol <p>       hire: harness protocol pipe|acp|decide (default pipe); decide answers each job with one `nano-coder --decide -` run; acp drives the harness over ACP (JSON-RPC/stdio) on the host executor (sandbox=none) — container sandboxes do not yet run ACP (pipe-only today; --terminal pty is host-only). NANO_AGENTIC_PROTOCOL overrides at work time');
  console.log('  --permission <p>     hire: ACP permission policy yolo|escalate|filter (default yolo); yolo auto-allows all requests. escalate|filter are RESERVED/not-yet-active (pending nano-workforce#559) — persisted but not enforced, effectively behave like yolo (auto-allow). NANO_AGENTIC_PERMISSION overrides at work time');
  console.log('  --env NAME=VALUE     hire/work: static env var for the harness (repeatable); persisted on hire, work extends/overrides');
  console.log('  --list               hire: list existing agent profiles instead of creating one');
  console.log('  --job-type <token>   work: extra job type to service alongside the rank×capability matrix (repeatable)');
  console.log('  --auto               work: zero-config enrolment — serve ALL deployed agent job types read from the engine (no capability, no app enrol endpoint, no channel). NO capability gate: serves any deployed agent job on the engine.');
  console.log('  --auto-scope <p>     work: with --auto, narrow to agent job types whose bpmn:process id equals or is prefixed by <p> (one app/network); default all');
  console.log('  --recovery-window <ms> work: broker activation-lock window, auto-refreshed while the agent runs; also the node-loss reclaim time (default 300000)');
  console.log('  --idle-timeout <ms>  work: max silence (no agent stdout/stderr) before the harness is killed as wedged and the job reclaimed (default 300000)');
  console.log('  --job-timeout <ms>   work: OPTIONAL absolute hard cap on total harness runtime; killed past this (default 0 = unlimited)');
  console.log('  --lock-grace <ms>    work: DEPRECATED, ignored — the broker lock is now auto-managed via --recovery-window');
  console.log('  --poll-timeout <ms>  work: broker long-poll window per activateJobs request (default 30000; 0 = broker default, negative = immediate)');
  console.log('  --secret-resolver <r> work: secret resolver for task secretRefs (host, file, or file:<path>; default host)');
  console.log('  --reap-age <ms>      work: age before a finished agent container/workspace is reaped (default 3600000)');
  console.log('  --reap-interval <ms> work: how often to sweep finished agent containers/workspaces (default 300000)');
  console.log('  --min-free-mb <n>    work: shed jobs when the engine data root / host temp dir has < this many MB free (default 1024)');
  console.log('  --clone-timeout <ms> work: max time to clone a task repository on the host (default 120000)');
  console.log('  --keep-runs          work: keep per-job workspaces instead of deleting them (debug)');
  console.log('');
  console.log('Persistent assets:');
  console.log('  Models and workers live in the workspace dir (NANOBPMN_WORKSPACE_DIR),');
  console.log('  shared by all nodes and never touched by "stop" or "clean". Engine data');
  console.log('  (journal/snapshots/spill) is per-node and ephemeral. Set the workspace');
  console.log('  location with "c8ctl nano set model-dir <path>"; see "c8ctl nano config".');
  console.log('');
  console.log('Trace capture (--capture):');
  console.log('  Sets NANOBPMN_TRACE_STIMULI=1 on every node, enabling the recorded-input');
  console.log('  (stimuli) log plus variable capture for historical replay/analysis. Read a');
  console.log('  trace with GET /console/api/traces/{instanceKey} (creationVariables +');
  console.log('  stimuli[] + per-incident variables). Tune via env vars passed through from');
  console.log('  your shell: NANOBPMN_TRACE_VARIABLES_MAX_BYTES (16384), NANOBPMN_TRACE_STIMULI_MAX');
  console.log('  (1024), NANOBPMN_TRACE_CAPACITY (2000).');
  console.log('');
  console.log('Examples:');
  console.log('  c8ctl nano start 3            # 3-node cluster on ports 8080..8082');
  console.log('  c8ctl nano start 3 --rf 3     # 3-node Raft-replicated cluster');
  console.log('  c8ctl nano start --capture    # single node with trace capture for replay');
  console.log('  c8ctl nano status');
  console.log('  c8ctl nano pause 1            # freeze node 1 to simulate a failure');
  console.log('  c8ctl nano resume 1          # bring node 1 back online');
  console.log('  c8ctl nano logs 1 --follow');
  console.log('  c8ctl nano stop --purge');
  console.log('  c8ctl nano clean             # free disk after stopping, keep models/workers');
  console.log('  c8ctl nano set bin ~/workspace/nanobpmn/server/target/release/nanobpm-gateway-rest-server');
  console.log('  c8ctl nano set model-dir ~/bpmn-workspace');
}
