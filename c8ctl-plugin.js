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
import { agentCliProbeEnv, agenticInstanceName, applyAssign, assignCapabilities, buildAgentCommandLine, diffJobTypes, jobTypeMatrix, parseEnvPairs, parseJobTypeFlags, probeAgentCliVersion, resolveAgenticSetting, resolveAssignInputs, shQuote, writeHire } from './work/agent-command.mjs';
export { agentCliProbeEnv, agenticInstanceName, extractVersionToken } from './work/agent-command.mjs';
import { joinCapped, killTree, parsePsTime, pidSetChanged, resolveLivenessOverrides, sampleSubtreeCpu, sampleSubtreeCpuPs, sampleWorkspaceCpu, sampleWorkspaceCpuLsof, sampleWorkspaceCpuProc } from './work/liveness.mjs';
import { AGENT_RESULT_KEY, AGENT_TASK_NS, DEFAULT_PROMPT_LINK_NAME, HARNESS_PROTOCOL_VERSION, LINKED_RESOURCES_HEADER, buildAgenticCapability, classifyRepoEnvelope, coerceInt, collectEnvelopeFrom, deepMerge, isPlausibleRepoUrl, normalizeTaskEnvelope, parseLinkedResources, pickLinkedResource } from './work/task-envelope.mjs';
import { AGENT_RESULT_FILE_ENV, EDITOR_NOOP_ENV, EDITOR_NOOP_VALUE, NUDGE_HARD_CAP_MS, NUDGE_IDLE_TIMEOUT_MS, RESERVED_RESULT_KEYS, RESULT_SENTINEL, acpStopReasonFrom, buildResultNudgePrompt, capStdoutTail, downgradeBudgetStopResult, effectiveHarnessProtocol, isTruncatedStopReason, parseAgentResultObject, parseResultFromStdout, readAgentResultFile, sanitizeResultVars } from './work/agent-result.mjs';
export { acpStopReasonFrom, downgradeBudgetStopResult, isTruncatedStopReason, isWorkDelivered } from './work/agent-result.mjs';
import { combineSignals, createEngineAuthResolver, defaultXmlCacheRoot, describeFetchError, isEngineAuthError, isTransientFetchError, normalizeRestBase, profileTokenAllowedFor, readerSignalScope, resolveAutoRestConfig, resolveBrokerRestConfig, resolveWorkerEngineBase, resolveWorkerPollEngineBase, resourceContentUrl, sameOrigin, withTransientFetchRetry, withXmlCacheRoot } from './work/engine-fetch.mjs';
import { AGENT_TASK_AUTO_SUBSCRIBE_PROP, AGENT_TASK_PROTOCOL_PROP, externalAgentElementIds, serviceTaskElementIds, serviceTaskIsDecision, serviceTaskIsExternalAgent, serviceTaskOptsOutOfAutoSubscribe } from './work/auto-enrol.mjs';
import { MAX_SETTLE_IN_FLIGHT_PER_KEY, bindJobSettle, createAgenticEndpoint, isLeaseLostSettleError, loadSupervisorRuntime, pruneActivationGuard, withSettlementPendingMarker } from './work/job-settle.mjs';
import { createFileSecretResolver, createHostSecretResolver, failProvisioningJob, formatMissingSecretsMessage, makeSecretResolver, quickCheckWorkerSecrets, readSecretsFileMaps, sanitizeJobErrorMessage, snapshotSecretResolver } from './work/secrets.mjs';
export { readSecretsFileMaps } from './work/secrets.mjs';
import { CONTAINER_LABEL, boundJobTmpPath, containerEngineAvailable, diskBudgetOk, hostTempBudget, jobTmpDirFor, jobTmpEnv, reapAgentContainers } from './work/sandbox-hygiene.mjs';
export { JOB_TMP_ENV_KEYS, JOB_TMP_MAX_PATH, boundJobTmpPath, hostTempBudget, jobTmpDirFor, jobTmpEnv } from './work/sandbox-hygiene.mjs';
import { ASKPASS_JS_SOURCE, ProvisionError, authUrl, boundGitOutput, brokerProtectedBranches, brokerPushQueues, brokeredPushFailureSummary, credArgs, describeGitFailure, gitErrorDetail, hostGitHttp, isSshRemoteUrl, isTransientPushDisconnect, oneLineLog, redactToken, runGit, runGitAsyncForPush, runPushAsync, runPushSync, settleRunError, writeAskpass } from './work/git-exec.mjs';
import { GH_AUTH_READ_FAILED, GH_AUTH_TOKEN_MAX_DEFER_MS, GH_AUTH_TOKEN_TTL_MS, GH_AUTH_TOKEN_UNSET, GH_NONINTERACTIVE_ENV, classifyGhAuthRead, describeGhAuthReadOutcome, describeGhAuthToken, ghAuthCacheGeneration, ghAuthLastReadFailure, ghAuthLastReadFailureReason, ghAuthTokenCache, ghAuthTokenInfo, ghAuthTokenReader, ghTokenFingerprint, ghTokenScopes, ghTokenScopesAsync, primedGhAuthTokenValue, readGhAuthTokenAsync, readGhAuthTokenDefault, resetGhAuthTokenReader, setGhAuthTokenReader, writeGhAuthCache } from './work/gh-auth.mjs';
export { primedGhAuthTokenValue } from './work/gh-auth.mjs';
import { CONVENTIONAL_BASE_BRANCHES, activationSecretCredValues, applyRotatedGhCredential, ghCredentialEnvName, isGitAuthFailure, isPlaceholderEmail, normalizeAuthRef, resolveCommitterIdentity } from './work/git-identity.mjs';
export { activationSecretCredValues } from './work/git-identity.mjs';
import { commitMessagesOf, ghAuthEnv, ghHasOpenPr, openRecoveredPr, postAgentAttribution, reconcileAgentPr, shouldPreserveRunDir } from './work/agent-pr.mjs';
import { setupWorkspaceCheckpoints } from './work/workspace-checkpoints.mjs';
import { armWorkerExitBackstop, computeRelayCloseReason, createWorkerStopLifecycle, flushCheckpointersBeforeAbort, workerDrainStuckMs, workerExitBackstopMs, workerTeardownTimeoutMs } from './work/worker-lifecycle.mjs';
export { DEFAULT_WORKER_DRAIN_STUCK_MS, DEFAULT_WORKER_EXIT_BACKSTOP_MS, DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS, WORKER_DRAIN_STUCK_ENV, WORKER_EXIT_BACKSTOP_ENV, WORKER_TEARDOWN_TIMEOUT_ENV, armWorkerExitBackstop, createWorkerStopLifecycle, describeOpenHandles, flushCheckpointersBeforeAbort, raceTeardown, workerDrainStuckMs, workerExitBackstopMs, workerTeardownTimeoutMs } from './work/worker-lifecycle.mjs';
import { RECLAIM_LOCK, WORKER_NS_PREFIX, allocateWorkerNamespace, incarnationLiveness, namespaceHasLiveHarness, newIncarnationId, readJobMarkers, readOwnerRecord, reapAgentRunDirs, reapChildRunDirs, reapOwnedNamespace, recordHarnessPid, removeJobMarker, workerNamespaceDir, writeJobMarker } from './work/run-dirs.mjs';
import { ACP_INTERRUPT_BYTE, ACP_MAX_LINE_BYTES, MAX_CAPTURE_BYTES, acpOutcomeFrom, acpPostTurnGraceMs, acpSessionNewParams, commandStartIndex, loadPtyModule, locateShellWrapperScript, ptyAvailable, resultVarsFromAcpOutcome, unquoteShellWord } from './work/harness-shell.mjs';
export { acpOutcomeFrom, acpSessionNewParams, resultVarsFromAcpOutcome } from './work/harness-shell.mjs';
import { baseAgentEnv, buildAgentPayload, buildAgentStdin, buildResultEnvelope, buildWorldMarker } from './work/agent-payload.mjs';
import { AGENTIC_DISCOVERY_TIMEOUT_MS, DEFAULT_AGENTIC_PRESENCE_GRACE_MS, DEFAULT_AGENTIC_PRESENCE_STALE_MS, DEFAULT_AGENTIC_STALE_MS, DEFAULT_AGENTIC_WATCHDOG_INTERVAL_MS, agenticChannelIsStale, agenticPresenceIsStale, agenticStateForTarget, agenticWsHttpOrigin, buildActivityPayload, createAgenticAuthAliasRegistry, isLinkLocalAddress, isLoopbackHost, jitteredDelay, makeJitteredReconnectSchedule, normalizeAgenticMessage, normalizeProjectApps, orderProbeAddresses, probeAgenticAuthStatus, probeAgenticChannel, raceProbeCandidates, resolveAgenticConfig, resolveProbeCandidates, wsHostPart } from './work/agentic.mjs';
import { DNS_RESULT_ORDER_IPV4_FIRST, checkSetupAbort, enableEngineHappyEyeballs, ipv4FirstNodeOptions, isLikelyLocalNetworkTccBlock, isPrivateLanIPv4, isUnderLaunchdSupervisorService, localNetworkTccHint, preferIpv4Resolution, withIpv4FirstNodeOptions } from './work/engine-network.mjs';
import { createIdleLivenessMonitor } from './work/idle-liveness.mjs';
import { commandLineHasAcpSelector, detectEmptyAgentJob, detectProtocolMismatch, hasEffectiveResultVars, pickAgentResult, resolveAgentResultWithNudge, stdoutStrippedOfEmptyResult } from './work/agent-result-resolve.mjs';
import { autoSubscribeOptOutElementIds, defaultC8RestReader, readDeployedAgentJobTypes, resolveAutoJobTypes, scanAgentTaskLeaves, withEngineAuthFetch } from './work/auto-job-types.mjs';
import { composeFencedSettleJob, createSupervisorDeps } from './work/supervisor-deps.mjs';
import { fetchLinkedResourceContent, resolveLinkedPrompt, resolveLinkedPromptBase, resolveLinkedPromptSource } from './work/linked-prompt.mjs';
import { checkWorkerSecrets, credentialValuesFor, resolveJobSecrets } from './work/job-secrets.mjs';
export { credentialValuesFor } from './work/job-secrets.mjs';
import { adoptGhAuthToken, adoptGhAuthTokenAsync, ghAuthTokenFromCli, githubCloneToken, githubCloneTokenWithSource, invalidateGhAuthToken, primeGhAuthToken, recoverGhTokenAfterAuthFailure, refreshGhAuthToken, refreshGhAuthTokenAsync, startGhAuthTokenRefresh } from './work/gh-token.mjs';
import { provisionRepo } from './work/provision.mjs';
import { brokeredAgentPush, finalizeGit, pushWithAuthRecovery } from './work/finalize.mjs';
import { reclaimOrphanNamespaces } from './work/orphan-namespaces.mjs';
import { shellWrappedScript, spawnCapturePty } from './work/capture-pipe.mjs';
import { ensureAcpFlag, spawnCaptureAcp } from './work/capture-acp.mjs';
import { runAgentJob, runDecideJob } from './work/run-agent-job.mjs';
export { runDecideJob } from './work/run-agent-job.mjs';
import { discoverAgenticHubs, resolveAgenticTarget, resolveAgenticWsAuthHeaders, startAgenticChannelWatchdog } from './work/agentic-hubs.mjs';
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
 * Collapse an agentic disconnect/failure detail into the single short string the
 * marker's `agentic.message` field carries (#99 contract). Accepts the close
 * `info` the work channel's onDisconnect passes (transport-dependent shape, e.g.
 * `{ code, reason, local }`), a thrown Error, or a bare string.
 * @param {unknown} x diagnostic input (close info, Error, or string)
 * @returns {string|null} a human-readable reason, or null when nothing useful
 */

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

/**
 * Return a shallow copy of an env map whose `NODE_OPTIONS` carries the
 * IPv4-first ordering flag, so the forked harness inherits it (#151). Applied at
 * every harness spawn site (host pipe/PTY/ACP and container) so the ordering
 * follows the agent regardless of transport. Never mutates the input.
 *
 * @param {Record<string,string>} [env] the env map about to be handed to a child
 * @returns {Record<string,string>} a new env map with NODE_OPTIONS hardened
 */

/**
 * True when THIS process is running under the supervisor's launchd LaunchAgent
 * (the `gui/$UID` service, macOS). Keyed off the inherited `XPC_SERVICE_NAME`.
 * @param {Record<string,string|undefined>} [env]
 */

/**
 * True when `address` is a private (RFC1918) or link-local IPv4 — i.e. a *local
 * network* peer, the class macOS 15+ Local Network Privacy gates. Tailscale's
 * CGNAT range (100.64.0.0/10) is deliberately EXCLUDED: it rides the `utun`
 * tunnel, which the OS does not treat as "local network", so it is not blocked
 * and must not trip the heuristic. Loopback and public addresses are excluded.
 * @param {unknown} address
 */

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

/** Actionable multi-line hint shown when {@link isLikelyLocalNetworkTccBlock}. */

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
