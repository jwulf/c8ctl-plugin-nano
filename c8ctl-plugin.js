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
import { CONTAINER_LABEL, boundJobTmpPath, containerEngineAvailable, diskBudgetOk, goModCacheRwEnv, hostTempBudget, jobTmpDirFor, jobTmpEnv, reapAgentContainers } from './work/sandbox-hygiene.mjs';
export { JOB_TMP_ENV_KEYS, JOB_TMP_MAX_PATH, boundJobTmpPath, goModCacheRwEnv, hostTempBudget, jobTmpDirFor, jobTmpEnv } from './work/sandbox-hygiene.mjs';
import { ASKPASS_JS_SOURCE, ProvisionError, authUrl, boundGitOutput, brokerProtectedBranches, brokerPushQueues, brokeredPushFailureSummary, credArgs, describeGitFailure, gitErrorDetail, hostGitHttp, isSshRemoteUrl, isTransientPushDisconnect, oneLineLog, redactToken, runGit, runGitAsyncForPush, runPushAsync, runPushSync, settleRunError, writeAskpass } from './work/git-exec.mjs';
import { GH_AUTH_READ_FAILED, GH_AUTH_TOKEN_MAX_DEFER_MS, GH_AUTH_TOKEN_TTL_MS, GH_AUTH_TOKEN_UNSET, GH_NONINTERACTIVE_ENV, classifyGhAuthRead, describeGhAuthReadOutcome, describeGhAuthToken, ghAuthCacheGeneration, ghAuthLastReadFailure, ghAuthLastReadFailureReason, ghAuthTokenCache, ghAuthTokenInfo, ghAuthTokenReader, ghTokenFingerprint, ghTokenScopes, ghTokenScopesAsync, primedGhAuthTokenValue, readGhAuthTokenAsync, readGhAuthTokenDefault, resetGhAuthTokenReader, setGhAuthTokenReader, writeGhAuthCache } from './work/gh-auth.mjs';
export { primedGhAuthTokenValue } from './work/gh-auth.mjs';
import { CONVENTIONAL_BASE_BRANCHES, activationSecretCredValues, applyRotatedGhCredential, ghCredentialEnvName, isGitAuthFailure, isPlaceholderEmail, normalizeAuthRef, resolveCommitterIdentity } from './work/git-identity.mjs';
export { activationSecretCredValues } from './work/git-identity.mjs';
import { commitMessagesOf, ghAuthEnv, ghHasOpenPr, openRecoveredPr, postAgentAttribution, reconcileAgentPr, shouldPreserveRunDir } from './work/agent-pr.mjs';
import { setupWorkspaceCheckpoints } from './work/workspace-checkpoints.mjs';
import { armWorkerExitBackstop, computeRelayCloseReason, createWorkerStopLifecycle, flushCheckpointersBeforeAbort, workerDrainStuckMs, workerExitBackstopMs, workerTeardownTimeoutMs } from './work/worker-lifecycle.mjs';
export { DEFAULT_WORKER_DRAIN_STUCK_MS, DEFAULT_WORKER_EXIT_BACKSTOP_MS, DEFAULT_WORKER_TEARDOWN_TIMEOUT_MS, WORKER_DRAIN_STUCK_ENV, WORKER_EXIT_BACKSTOP_ENV, WORKER_TEARDOWN_TIMEOUT_ENV, armWorkerExitBackstop, createWorkerStopLifecycle, describeOpenHandles, flushCheckpointersBeforeAbort, raceTeardown, workerDrainStuckMs, workerExitBackstopMs, workerTeardownTimeoutMs } from './work/worker-lifecycle.mjs';
import { reapAgentRunDirs } from './work/run-dirs.mjs';
import { RECLAIM_LOCK, RECOVERY_HOLD, WORKER_NS_PREFIX, allocateWorkerNamespace, incarnationLiveness, namespaceHasLiveHarness, newIncarnationId, readJobMarkers, readOwnerRecord, reapChildRunDirs, reapOwnedNamespace, reclaimOrphanNamespaces, recordHarnessPid, removeJobMarker, removeRunTree, workerNamespaceDir, writeJobMarker } from './lib/worker-namespace.mjs';
export { RECOVERY_HOLD, assertNoSymlinkAncestors, forceRemoveTree, ownerlessNamespaceLiveness, parseNamespaceName, parsePsEtime, youngestWorkspaceAgeMs } from './lib/worker-namespace.mjs';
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
import { shellWrappedScript, spawnCapturePty } from './work/capture/pipe.mjs';
import { ensureAcpFlag, spawnCaptureAcp } from './work/capture/acp.mjs';
import { runAgentJob, runDecideJob } from './work/run-agent-job.mjs';
export { runDecideJob } from './work/run-agent-job.mjs';
import { discoverAgenticHubs, resolveAgenticTarget, resolveAgenticWsAuthHeaders, startAgenticChannelWatchdog } from './work/agentic-hubs.mjs';
import { hireWorker } from './work/hire.mjs';
import { workAgent } from './work/work-command.mjs';
export { PROVIDER_TIMEOUT_ENV, deriveProviderTimeoutSecs, providerTimeoutEnv, providerTimeoutWarning };
import { collectAgentResultFile, createSandboxLineScanner, isResultPathConfined, parseHarnessSandboxMode, prepareAgentResultFile, resultRootFor } from './work/agent-result-path.mjs';
import { NANO_EXIT_CONFIG, autoWorkerName, exitConfigError, isValidWorkerName, randomNameSuffix, resolveConnectionProfile, sanitizeNameToken } from './lib/worker-names.mjs';
import { restartCluster, startCluster, stopCluster } from './commands/cluster.mjs';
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
        { command: 'c8ctl nano tls issue-client --name worker-1', description: 'Issue a worker client certificate signed by the cluster CA' }, { command: 'c8ctl nano tls issue --node node-0', description: 'Issue node 0\'s cluster certificate (default SANs 127.0.0.1,localhost); start uses files mode once every node has one' },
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
      nodes: { type: 'string', description: 'Number of nodes to start (alt to positional arg), or, with --node-id, the comma-separated URLs of every node of a multi-host cluster' }, 'node-id': { type: 'string', description: 'start: run only this node (its index in the --nodes URLs); the peers run on other hosts' }, listen: { type: 'string', description: 'start --node-id: IP address to listen on (default NANOBPM_LISTEN, else 127.0.0.1); needs NANOBPM_API_TOKEN when not loopback' },
      port: { type: 'string', description: 'start: base port (node i = basePort+i); status: endpoint port to probe (default 8080)' },
      partitions: { type: 'string', description: 'Total partitions across the cluster (default = node count)' },
      rf: { type: 'string', description: 'Replication factor; >1 enables Raft (default 1)' },
      raft: { type: 'boolean', description: 'Force per-partition Raft on/off (default: on when rf>1)' },
      capture: { type: 'boolean', description: 'start: enable trace capture (recorded-input replay) on every node' },
      'in-memory': { type: 'boolean', description: 'start: run with NO on-disk journal/read-model (in-memory engine; state lost on restart). Alias: --no-journal' },
      'no-journal': { type: 'boolean', description: 'start: alias for --in-memory' },
      'history-max': { type: 'string', description: 'start: cap retained terminal instances in the read model (NANOBPMN_HISTORY_MAX_INSTANCES; 0/unset = unbounded)' }, 'start-timeout': { type: 'string', description: 'start/restart: seconds to wait for a live node to answer before giving up waiting (default 3600; the node is never stopped)' },
      console: { type: 'string', description: 'start: runtime console profile off|observe|studio (NANOBPMN_CONSOLE; default studio)' },
      follow: { type: 'boolean', description: 'logs: stream output (tail -F)', short: 'f' },
      purge: { type: 'boolean', description: 'stop/restart: also delete per-node engine data' },
      'keep-fleet': { type: 'boolean', description: 'supervisor stop: keep the desired-fleet record (fleet.json) so the next supervisor start restores the same workers' },
      force: { type: 'boolean', description: 'start: stop any existing cluster first; supervisor/workforce stop, supervisor remove, workforce remove --stop: abort in-flight work (kill harness, yield jobs for retry) instead of the default graceful drain' },
      stop: { type: 'boolean', description: 'workforce remove: also stop the removed entry\'s running workers (graceful drain by default; --force aborts in-flight work)' },
      'no-wait': { type: 'boolean', description: 'supervisor remove: request the drain and return immediately instead of waiting for the workers to exit' },
      workspace: { type: 'boolean', description: 'clean: also delete the workspace (models + workers)' }, topology: { type: 'boolean', description: 'clean: also forget the stored multi-host topology (start --node-id)' },
      check: { type: 'boolean', description: 'update: report whether a new release is available (with the changelog since the installed version); do not install' },
      binary: { type: 'string', description: 'Path to the nanobpmn server binary' },
      'cluster-tls': { type: 'string', description: 'start/restart (multi-node): cluster transport TLS auto|files|off (default: files when `nano tls issue` made a certificate for every node, else auto). Use off only on a trusted network or during a mixed-version roll' },
      dir: { type: 'string', description: 'tls: directory for the cluster CA and node certificates (default <stateHome>/cluster-tls; tls init --dir is remembered)' },
      node: { type: 'string', description: 'tls issue: node name to issue a certificate for (local node i = node-<i>)' }, san: { type: 'string', description: `tls issue: comma-separated DNS names / IPs for the certificate (default ${CLUSTER_TLS_DEFAULT_SANS})` },
      days: { type: 'string', description: 'tls issue/issue-client: certificate validity in days (1-3650, server default 365)' },
      alg: { type: 'string', description: 'tls issue-client: key algorithm passed to the server (e.g. ecdsa-p384)' }, out: { type: 'string', description: 'tls issue-client: output directory (default <tls dir>/clients/<name>)' },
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
      'clone-timeout': { type: 'string', description: 'work: max time in ms for cloning a task repository on the host (default 120000; 300000 for blobless or single-branch clones)' },
      transport: { type: 'string', description: 'work: job transport rest|auto|falcon (default auto: Falcon push when the engine offers it, else REST; or profile transport / NANO_WORKER_TRANSPORT)' },
      'on-engine-unreachable': { type: 'string', description: 'work: shell command run (rate-limited) when this worker turns engine-unreachable, e.g. a tunnel restart (or profile engine.unreachableHook)' },
      'keep-runs': { type: 'boolean', description: 'work: keep per-job workspaces under <state>/agent-runs instead of deleting them after each job (debug)' },
      stream: { type: 'boolean', description: 'work: tee each agent job\'s live stdout/stderr to this console, prefixed with the job type + key (spy/debug)' },
      list: { type: 'boolean', description: 'hire: list existing agent profiles instead of creating one' },
      'job-timeout': { type: 'string', description: 'work: OPTIONAL absolute hard cap on total harness runtime per job in ms; the process is killed past this. Default 0 = unlimited (the broker lock is auto-managed — see --recovery-window / --idle-timeout).' },
      'recovery-window': { type: 'string', description: 'work: broker activation-lock window in ms, auto-refreshed while the agent runs; also the node-loss reclaim time (a dead/killed worker\'s job is re-activated within this). Default 900000.' },
      'idle-timeout': { type: 'string', description: 'work: max ms an agent may produce no stdout/stderr before it is killed as wedged (stops lock extension → job reclaimed). Default 300000.' },
      'lock-grace': { type: 'string', description: 'work: DEPRECATED and ignored — the broker lock is now auto-managed via --recovery-window.' },
      'poll-timeout': { type: 'string', description: 'work: broker long-poll window in ms each activateJobs request is held open (fewer reconnects → fewer transient connect errors); default 30000; zero or negative uses the default' },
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
            await restartCluster(req);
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
      force: { type: 'boolean', description: 'start: stop any existing instance first' }, 'start-timeout': { type: 'string', description: 'start/restart: seconds to wait for ProcessOS to answer (default 3600; a live process is never stopped)' },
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
  console.log('  c8ctl nano start --node-id <i> --nodes <url0>,<url1>,... [--rf <n>] [--partitions <n>] [--listen <ip>]   (one node; its peers run on other hosts)');
  console.log('  c8ctl nano status [--port <port>]');
  console.log('  c8ctl nano tls init [--dir <dir>] | tls issue --node <name> [--san <a,b>] [--days <n>] | tls issue-client --name <client> | tls status');
  console.log('  c8ctl nano stop [--purge]');
  console.log('  c8ctl nano logs [<nodeId>] [--follow]');
  console.log('  c8ctl nano pause <nodeId>');
  console.log('  c8ctl nano resume <nodeId>');
  console.log('  c8ctl nano restart [<nodes>] [--purge] ...');
  console.log('  c8ctl nano clean [--workspace] [--topology]');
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
  console.log('  tls      Cluster transport TLS material: init a CA, issue node/worker client certificates (used by start in files mode)');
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
  console.log('  --recovery-window <ms> work: broker activation-lock window, auto-refreshed while the agent runs; also the node-loss reclaim time (default 900000)');
  console.log('  --idle-timeout <ms>  work: max silence (no agent stdout/stderr) before the harness is killed as wedged and the job reclaimed (default 300000)');
  console.log('  --job-timeout <ms>   work: OPTIONAL absolute hard cap on total harness runtime; killed past this (default 0 = unlimited)');
  console.log('  --lock-grace <ms>    work: DEPRECATED, ignored — the broker lock is now auto-managed via --recovery-window');
  console.log('  --poll-timeout <ms>  work: broker long-poll window per activateJobs request (default 30000; zero or negative uses the default)');
  console.log('  --secret-resolver <r> work: secret resolver for task secretRefs (host, file, or file:<path>; default host)');
  console.log('  --reap-age <ms>      work: age before a finished agent container/workspace is reaped (default 3600000)');
  console.log('  --reap-interval <ms> work: how often to sweep finished agent containers/workspaces (default 300000)');
  console.log('  --min-free-mb <n>    work: shed jobs when the engine data root / host temp dir has < this many MB free (default 1024)');
  console.log('  --clone-timeout <ms> work: max time to clone a task repository on the host (default 120000; 300000 for blobless or single-branch clones)');
  console.log('  --on-engine-unreachable <cmd> work: run <cmd> once (rate-limited) when the worker cannot reach its engine');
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
