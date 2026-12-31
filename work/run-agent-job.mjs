import { randomUUID } from 'node:crypto';
// Run one activated job through the profile's harness (`runAgentJob`, `runDecideJob`). Moved from c8ctl-plugin.js.

import { withEngineGuardNodeOptions } from '../lib/engine-isolation.mjs';
import { wrapWithEngineNetguard } from '../lib/engine-netguard.mjs';
import { engineGuardConfigError, installEngineGuardAssets, preflightNodeOptions } from '../lib/engine-guard-assets.mjs';
import { spawnSync } from 'node:child_process';
import { basename, dirname } from 'node:path';
import { buildDecideRequest, decideArgs, interpretDecideRun } from '../decide.mjs';
import { brokerTokenStripNames, collectCredentialValues, credentialSentinel, ghBrokerEnabled, scrubCredentialEnv } from '../gh-broker.mjs';
import { CONTAINER_SANDBOXES, normalizeArgList, normalizeEnvMap } from '../lib/hires.mjs';
import { getLogger } from '../lib/paths.mjs';
import { JOB_RUN_ENV } from '../lib/job-tags.mjs';
import { providerTimeoutEnv } from '../lib/provider-timeout.mjs';
import { withLaunchDenyRead } from '../lib/supervisor-secret-files.mjs';
import { buildAgentCommandLine } from './agent-command.mjs';
import { killTreeFor } from './liveness.mjs';
import { AGENT_RESULT_FILE_ENV, EDITOR_NOOP_ENV } from './agent-result.mjs';
import { CONTAINER_LABEL, agentContainerName } from './sandbox-hygiene.mjs';
import { ghCredentialEnvName } from './git-identity.mjs';
import { ptyAvailable } from './harness-shell.mjs';
import { baseAgentEnv, buildAgentStdin } from './agent-payload.mjs';
import { withIpv4FirstNodeOptions } from './engine-network.mjs';
import { containerCpusetArgs } from '../lib/cpu-affinity.mjs';
import { applyMemoryVerdict, containerDaemonEnv, containerMemoryArgs, containerOomVerdict } from '../lib/memory-limits.mjs';
import { credentialValuesFor } from './job-secrets.mjs';
import { ensureAcpFlag, spawnCaptureAcp } from './capture/acp.mjs';
import { spawnCaptureOneShot, spawnCapturePty } from './capture/pipe.mjs';
import { imageDigestVar } from './provenance-vars.mjs';
import { createSecretMasker, maskChunk, maskTranscriptChunk, secretValuesFromEnv } from '../lib/secret-mask.mjs';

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


/**
 * Flush every given checkpointer in parallel ('pre-abort'), each bounded by
 * `timeoutMs`. Never throws. Returns the per-checkpointer results (#351).
 */

/**
 * Answer a job with one `nano-coder --decide -` run (`protocol: decide`,
 * decide.mjs): the task prompt is the decision document, the job's variables
 * supply its state, and the answers become one process variable. Returns how
 * to settle: `{kind: 'complete', variables}`, `{kind: 'fail', fail: {errorMessage,
 * retries, retryBackOff?}}` (retries 0 for input that can never validate), or
 * `{kind: 'aborted'}` (force-stop / lease loss: don't settle).
 */
export async function runDecideJob(profile, job, opts = {}) {
  const { envelope, args, env = {}, credentialEnvLayers = [], secretsFile = null, fileSnapshot = [], activationCredValues = [], timeoutMs, idleTimeoutMs, recoveryWindowMs, abortSignal = null, logger = null, logPrefix = '', memoryLimiter = null, runtimeTag = '', denyReadFiles = [] } = opts;
  const rtTag = runtimeTag ? ` ${runtimeTag}` : ''; // #299: every decision-failure line names the plugin version
  const retriesLeft = Math.max(0, (Number(job.retries) || 1) - 1);
  const req = buildDecideRequest({ prompt: envelope?.task?.prompt, variables: job.variables ?? {}, customHeaders: job.customHeaders ?? {} });
  if (!req.ok) {
    logger?.warn(`${logPrefix} decision input invalid — ${req.error}${rtTag}`);
    return { kind: 'fail', fail: { errorMessage: req.error.slice(0, 2000), retries: 0 } };
  }
  // #470: decide harnesses are host harnesses too — strip credential env and
  // refuse to spawn if a credential value still leaks.
  const decideEnv = { ...process.env, ...env, ...baseAgentEnv(profile, job) };
  const guard = applyEngineGuard(decideEnv, { root: opts.engineGuardRoot }); // #749/#779: sandbox-readable preload copy
  if (guard.error) {
    logger?.warn(`${logPrefix} ${guard.error}${rtTag}`);
    return { kind: 'fail', fail: { errorMessage: guard.error.slice(0, 2000), retries: 0 } };
  }
  const stripNames = brokerTokenStripNames({ brokerActive: ghBrokerEnabled(), authRefName: ghCredentialEnvName({ provider: envelope?.repository?.provider || 'github', authRef: envelope?.repository?.authRef }) });
  // Values from EVERY input layer (supplied env, profile env, setup env), not only the worker env.
  const credValues = stripNames.length
    ? collectCredentialValues(stripNames, [...(Array.isArray(credentialEnvLayers) ? credentialEnvLayers.map(normalizeEnvMap) : []), env, normalizeEnvMap(profile?.env), normalizeEnvMap(envelope?.setup?.env)], credentialValuesFor(stripNames, { secretsFile, fileSnapshot, extraValues: activationCredValues }))
    : [];
  scrubCredentialEnv(decideEnv, { stripNames, secretValues: credValues });
  withLaunchDenyRead(decideEnv, denyReadFiles); // #745
  const leak = credentialSentinel(decideEnv, credValues);
  if (leak) {
    logger?.warn(`${logPrefix} ${leak}${rtTag}`);
    return { kind: 'fail', fail: { errorMessage: leak, retries: 0 } };
  }
  const started = Date.now();
  // #565: decide harnesses are host runs too — same scope/watchdog, env and verdict.
  if (memoryLimiter) memoryLimiter.env(decideEnv);
  const memRunId = `decide-${job.jobKey}-${randomUUID()}`; // per activation: overlapping redeliveries must not share registry/OOM files
  let memHandle = null;
  const decideLine = netguardLine(buildAgentCommandLine(profile.command, decideArgs(normalizeArgList(args ?? profile.args), profile.model)), decideEnv, logger, logPrefix, guard.script); // #765
  // #779: Node must start with the job's NODE_OPTIONS under the same wrappers, or the agent is not run.
  const decidePreflight = preflightNodeOptions(decideEnv, { preloadUrl: guard.preloadUrl, cwd: opts.cwd, wrap: (l) => netguardLine(l, decideEnv, logger, logPrefix, guard.script) });
  if (decidePreflight) {
    logger?.warn(`${logPrefix} ${decidePreflight}${rtTag}`);
    return { kind: 'fail', fail: { errorMessage: decidePreflight.slice(0, 2000), retries: 0 } };
  }
  let run;
  try {
  run = await spawnCaptureOneShot({
    command: memoryLimiter ? memoryLimiter.wrapHost(decideLine, memRunId) : decideLine,
    shell: true,
    onSpawn: memoryLimiter ? (pid) => { memHandle = memoryLimiter.track(memRunId, pid, { tag: env[JOB_RUN_ENV], cwd: opts.cwd }); } : undefined,
    detached: process.platform !== 'win32',
    // #560 review: run inside the private decision dir so the per-job sweep's
    // workspace-cwd corroboration (macOS) covers the harness and its children.
    ...(opts.cwd ? { cwd: opts.cwd } : {}),
    env: decideEnv,
    stdinData: req.input,
    timeoutMs,
    idleTimeoutMs,
    recoveryWindowMs,
    onTimeout: (child) => killTreeFor(child, abortSignal),
    abortSignal,
  });
  run = applyMemoryVerdict(run, memHandle);
  } finally {
    // #565 review: like ordinary jobs, a caller that sweeps detached descendants
    // passes `deferMemoryRelease` (an array) so the run stays tracked (and a late
    // OOM is still recorded) until that sweep finishes; it reads `.verdict()` first.
    if (memHandle && Array.isArray(opts.deferMemoryRelease)) {
      const h = memHandle;
      const release = () => h.release();
      release.verdict = () => h.verdict(null);
      opts.deferMemoryRelease.push(release);
    } else memHandle?.release();
  }
  if (run.ok === false && run.error && /^out-of-memory:/.test(run.error)) {
    logger?.warn(`${logPrefix} ${run.error}${rtTag}`);
    return { kind: 'fail', fail: { errorMessage: run.error.slice(0, 2000), retries: retriesLeft, retryBackOff: 15_000 } };
  }
  if (run.aborted) {
    logger?.warn(`${logPrefix} decision aborted (worker force-stop or lease loss); releasing the job.`);
    return { kind: 'aborted' };
  }
  const masker = opts.secretMasker || createSecretMasker(); masker.addValues(secretValuesFromEnv(decideEnv)); // #509
  const outcome = interpretDecideRun(run, req.resultVariable, { masker });
  const ms = Date.now() - started;
  if (outcome.kind === 'complete') {
    logger?.info(`${logPrefix} decided in ${ms}ms → ${req.resultVariable} = ${JSON.stringify(masker.maskDeep(outcome.variables[req.resultVariable])).slice(0, 500)}`);
    return { kind: 'complete', variables: outcome.variables };
  }
  const retries = outcome.retryable ? retriesLeft : 0;
  logger?.warn(`${logPrefix} decision failed after ${ms}ms — ${outcome.message}; retries left ${retries}${rtTag}`);
  return { kind: 'fail', fail: { errorMessage: outcome.message.slice(0, 2000), retries, ...(outcome.retryable ? { retryBackOff: 15_000 } : {}) } };
}

/**
 * Issue #779: point the job's NODE_OPTIONS at the sandbox-readable copy of the guard
 * preload (agents may be denied the plugin directory). Mutates env. Returns
 * { script, preloadUrl, error }: `script` is the copied netguard script; `error` (a
 * worker-configuration error) when the guard is active but cannot be copied.
 */
export function applyEngineGuard(env, { root } = {}) {
  if (typeof env?.NANO_ENGINE_GUARD !== 'string' || !env.NANO_ENGINE_GUARD.trim()) return { script: undefined, preloadUrl: undefined, error: null };
  let assets;
  try { assets = installEngineGuardAssets(root ? { root } : {}); }
  catch (e) { return { script: undefined, preloadUrl: undefined, error: engineGuardConfigError(`copying the guard files: ${e?.code || ''} ${e?.message || e}`) }; }
  withEngineGuardNodeOptions(env, { preload: assets.preloadUrl });
  return { script: assets.netguardScript, preloadUrl: assets.preloadUrl, error: null };
}

let netguardWarned = false;
/** #765: wrap a host harness line in the kernel engine guard; say once when it can't apply. */
export function netguardLine(line, env, logger, logPrefix = '', script = undefined) {
  const g = wrapWithEngineNetguard(line, env, script ? { script } : {});
  if (!g.applied && !g.optOut && !netguardWarned) {
    netguardWarned = true;
    (logger?.warn ? logger : getLogger()).warn(`${logPrefix} kernel engine guard not applied (${g.reason}); only Node clients are kept off the host engine ports`.trim());
  }
  return g.line;
}

export function runAgentJob(profile, job, opts = {}) {
  const memFallbackId = `job-${job.jobKey}-${randomUUID()}`;
  const { timeoutMs, idleTimeoutMs, recoveryWindowMs, envelope, sandbox = 'none', image, runId, secretEnv = {}, passThroughSecretNames = [], cwd, extraEnv = {}, fenceEnv = null, tmpEnv = {}, lockedEnv = {}, stripEnv = [], credentialValues = [], profileEnv = {}, credentialEnvLayers = [], gitEnv = null, resultFile, stream = false, streamPrefix = '', onStreamOut, onStreamErr, args: commandArgs, terminal = 'pipe', protocol = 'pipe', permission = 'yolo', relaySession = null, ptyFactory, nudgePayload = null, onAcpUpdate = null, abortSignal = null, onSpawn: onSpawnOpt = null, onContainer = null, memoryLimiter = null, resumePlan = null, secretMasker = null, deferMemoryRelease = null, logger = null, engineGuardRoot, denyReadFiles = [] } = opts;
  const logPrefix = `[job ${job.jobKey}]`;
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
        onData: (buf) => relaySession.relay(maskChunk(secretMasker, buf)),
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
          try { relaySession.relay(`${maskTranscriptChunk(secretMasker, chunk)}\n`); } catch { /* relay best-effort */ }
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
    const guard = applyEngineGuard(harnessEnv, { root: engineGuardRoot }); // #749/#779: sandbox-readable preload copy
    if (guard.error) return Promise.resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: guard.error, configError: true, truncated: false, stderrTruncated: false });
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
    withLaunchDenyRead(harnessEnv, denyReadFiles); // #745: after every env layer, so none can drop it
    const credentialLeak = credentialSentinel(harnessEnv, allCredentialValues);
    if (credentialLeak) {
      return Promise.resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: credentialLeak, truncated: false, stderrTruncated: false });
    }

    // #565: per-run memory limits — a systemd scope (cgroup) or the watchdog
    // tracks the run; an out-of-memory kill becomes a clear job failure.
    if (memoryLimiter) memoryLimiter.env(harnessEnv);
    let memHandle = null;
    // #565 review: a unique tracking id per harness invocation — a result nudge
    // reuses the job's runId, and tracking it under that id would overwrite the
    // first (deferred-release) entry and drop its retained descendants. The job's
    // runId still tags the processes for the sweep (jobRunEnv).
    const memRunId = `${runId || memFallbackId}-${randomUUID().slice(0, 8)}`;
    const onSpawn = memoryLimiter
      ? (pid) => { memHandle = memoryLimiter.track(memRunId, pid, { tag: lockedEnv?.[JOB_RUN_ENV], cwd }); onSpawnOpt?.(pid); }
      : onSpawnOpt;
    // #565 review: a caller that sweeps the job's detached descendants later
    // (workAgent) passes `deferMemoryRelease` (an array) so the run stays tracked —
    // and limited — until that sweep finishes; it then calls each queued release.
    const releaseMem = () => {
      const h = memHandle;
      if (!h) return;
      if (Array.isArray(deferMemoryRelease)) {
        // The caller reads `.verdict()` before releasing, so an OOM kill of a
        // retained descendant during finalization still fails the job.
        const release = () => h.release();
        release.verdict = () => h.verdict(null);
        deferMemoryRelease.push(release);
      }
      else h.release();
    };
    const limited = (p) => (memoryLimiter
      ? p.then((r) => { const out = applyMemoryVerdict(r, memHandle); releaseMem(); return out; }, (e) => { releaseMem(); throw e; })
      : p);
    // #765: the kernel engine guard sits INSIDE the memory scope (systemd-run starts
    // the scope from the manager, so a guard outside it would not be inherited).
    const wrapLine = (line) => { const g = netguardLine(line, harnessEnv, logger, logPrefix, guard.script); return memoryLimiter ? memoryLimiter.wrapHost(g, memRunId) : g; };
    // #779: Node must start with the job's NODE_OPTIONS (guard preload) under the
    // same kernel guard as the harness; otherwise fail as a worker-config error.
    const preflightErr = preflightNodeOptions(harnessEnv, { preloadUrl: guard.preloadUrl, cwd, wrap: (l) => netguardLine(l, harnessEnv, logger, logPrefix, guard.script) });
    if (preflightErr) { logger?.warn?.(`${logPrefix} ${preflightErr}`.trim()); return Promise.resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: preflightErr, configError: true, truncated: false, stderrTruncated: false }); }

    // A role opted into ACP (`protocol: acp`) drives its harness over the Agent
    // Client Protocol (JSON-RPC 2.0 over stdio) instead of the stdin/scrape pipe
    // or a PTY. Checked BEFORE the PTY branch: ACP owns the process when selected
    // and needs no node-pty at all (steer/cancel ride JSON-RPC, not terminal
    // writes). The ACP switch is appended to the assembled command line only when
    // it isn't already present. `permission` selects the request_permission
    // policy (yolo enforced; escalate/filter warned interim, pending #559).
    if (protocol === 'acp') {
      return limited(spawnCaptureAcp({
        // Route the assembled line through the platform shell (cmd.exe on
        // Windows, /bin/sh elsewhere) exactly like the pipe path, rather than
        // hard-coding `sh -c` which does not exist on Windows hosts. The
        // Windows `--arg` restriction is already enforced by the guard above.
        command: wrapLine(ensureAcpFlag(commandLine)),
        shell: true,
        cwd,
        env: harnessEnv,
        stdinData: payload,
        timeoutMs,
        idleTimeoutMs,
        recoveryWindowMs,
        secretMasker,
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
      }));
    }

    // A role opted into a full PTY (`terminal: pty`) runs the harness on a real
    // terminal when one can be allocated — so its live output streams as a true
    // terminal and cockpit steer-in reaches it. Falls back to a pipe (still
    // relayed) when node-pty is unavailable or on Windows.
    if (terminal === 'pty' && ptyAvailable(ptyFactory)) {
      return limited(spawnCapturePty({
        command: 'sh',
        args: ['-c', wrapLine(commandLine)],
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
      }));
    }

    return limited(spawnCaptureOneShot({
      command: wrapLine(commandLine),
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
      onTimeout: (child) => killTreeFor(child, abortSignal),
      stream,
      streamPrefix,
      onStreamOut,
      onStreamErr,
      relayTap,
      abortSignal,
      onSpawn,
    }));
  }

  const onSpawn = onSpawnOpt;
  const engine = sandbox;
  const containerName = agentContainerName(runId);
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
  if (memoryLimiter) memoryLimiter.env(containerEnv); // #565: Node heap cap applies in containers too
  if (!Object.prototype.hasOwnProperty.call(staticEnv, 'NODE_OPTIONS')) {
    envArgs.push('-e', 'NODE_OPTIONS');
  }

  // #691: resolve the image digest BEFORE launch, against the same daemon the launch uses
  // (containerEnv: DOCKER_HOST/DOCKER_CONTEXT/CONTAINER_HOST from profile/setup env), and run
  // that exact digest so the recorded `image` is the image that ran even if the tag moves.
  return imageDigestVar(image, engine, { env: containerEnv }).then((imageDigest) => {
  // #691: a force-stop / lease loss during the (async) inspection must not launch the
  // container: spawnCaptureOneShot spawns before it checks the signal, so cleanup would race
  // container creation. Bail out with an aborted result before tracking or spawning anything.
  if (abortSignal?.aborted) {
    return { ok: false, aborted: true, error: 'aborted', code: null, stdout: '', stderr: '', imageDigest: imageDigest || null };
  }
  const args = [
    'run', '--rm', '-i',
    '--name', containerName,
    '--label', CONTAINER_LABEL,
    '--label', `nano.worker=${profile.name}`,
    '--label', `nano.jobKey=${job.jobKey}`,
    '--label', `nano.run=${runId}`,
    '--log-opt', 'max-size=10m',
    '--log-opt', 'max-file=3', ...containerCpusetArgs({ engine, env: containerEnv }), // #511: containers don't inherit worker affinity
    ...containerMemoryArgs(memoryLimiter), // #565: run ceiling
    ...mountArgs,
    ...envArgs,
    imageDigest || image,
    'sh', '-c', commandLine,
  ];

  // #565: `--rm` removes the container, so an engine OOM kill (exit 137 of a
  // memory-capped container we did not time out) becomes the OOM failure here.
  // #565: account the container in the shared pool (across workers), not only its own ceiling.
  const memContainer = memoryLimiter?.trackContainer ? memoryLimiter.trackContainer(runId || containerName, { engine, name: containerName, env: containerEnv }) : null;
  // #801: whoever measures the container must ask the daemon this launch uses.
  onContainer?.({ engine, name: containerName, daemonEnv: containerDaemonEnv(containerEnv) });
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
      try { return killTreeFor(child, abortSignal); } catch { return null; }
    },
    abortSignal,
  }).then((r) => {
    const oom = memContainer?.verdict() || containerOomVerdict(r, memoryLimiter);
    const out = oom ? { ...r, ok: false, error: oom } : r;
    return { ...out, imageDigest: imageDigest || null };
  }).finally(() => { memContainer?.release(); });
  });
}
