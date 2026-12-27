// `nano start` / `nano stop` (and restart helpers). Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, openSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { DEFAULT_BASE_PORT, READINESS_POLL_MS, STOP_GRACE_MS, getDataDir, getLogDir, getLogger, getStateHome } from '../lib/paths.mjs';
import { ensureWorkspace, launcherEnvMarkers, resolveBinary } from '../lib/config.mjs';
import { checkBinaryRuns, checkBindable, checkReplacementAuth, heldBindings, prepareMultiHost, refuseGeneratedSecret } from './multi-host.mjs';
import { canonicalIp, writeTopology } from '../lib/cluster-topology.mjs';
import { formatElapsed, resolveStartTimeoutMs, stillStartingLines, waitForNodes } from '../lib/startup-wait.mjs';
import { CLUSTER_PORT_OFFSET, CLUSTER_TLS_CERT_ENV, CLUSTER_TLS_ENV, INTERNAL_ADDR_ENV, LISTEN_ENV, applyEnvPatch, buildNodeEnv, clearState, clusterListenHost, clusterTlsConfigConflict, consoleLinkLabel, getClusterSecretFile, identifyEndpoint, isPidAlive, isPortBindable, liveNodeCount, planClusterPorts, probeHealthy, probePath, readConfigClusterTlsMode, readState, resolveClusterSecret, resolveClusterTls, webConsoleUrl, writeState } from '../lib/process.mjs';

// ---------------------------------------------------------------------------
// start
// ---------------------------------------------------------------------------

/** Runtime console profiles the server understands (nano-bpm ADR 0035 §C). */
export const CONSOLE_PROFILES = ['off', 'observe', 'studio'];

/**
 * Resolves the runtime console profile to pass through as NANOBPMN_CONSOLE.
 * Precedence: --console flag > inherited NANOBPMN_CONSOLE env >
 * 'studio' (the full IDE, our default). Unknown values are rejected so a typo
 * fails fast here rather than silently degrading the console in the server.
 */
export function resolveConsoleProfile(reqConsole) {
  const raw = reqConsole ?? process.env.NANOBPMN_CONSOLE ?? 'studio';
  const profile = String(raw).trim().toLowerCase();
  if (!CONSOLE_PROFILES.includes(profile)) {
    throw new Error(
      `invalid console profile "${raw}" (use one of: ${CONSOLE_PROFILES.join(', ')})`,
    );
  }
  return profile;
}

/** Everything else that could refuse a multi-host start, checked while the old node still runs. */
async function checkReplacement(remote, req) {
  if (!remote) return;
  const state = readState();
  checkReplacementAuth(remote, state);
  checkBinaryRuns(resolveBinary(req).path);
  resolveConsoleProfile(req.console);
  await checkBindable(remote, heldBindings(state));
}

/** `nano restart`. A multi-host node is checked first, so a refused start never leaves it stopped. */
export async function restartCluster(req) {
  await checkReplacement(prepareMultiHost(req), req);
  await stopCluster({ purge: req.purge });
  await startCluster({ ...req, force: true });
}

export async function startCluster(req) {
  const logger = getLogger();
  // One node of a multi-host cluster (issue #790), or null for a local cluster. Throws on a
  // conflict or a missing prerequisite, before anything below stops a running node.
  const remote = prepareMultiHost(req);

  // Refuse to start over a live cluster unless forced.
  const existing = readState();
  if (existing && liveNodeCount(existing) > 0) {
    if (!req.force) {
      logger.warn(`A nano cluster is already running (${liveNodeCount(existing)} node(s) alive).`);
      logger.info('Use "c8ctl nano status" to inspect it, "c8ctl nano stop" to stop it,');
      logger.info('or "c8ctl nano start ... --force" to stop it and start fresh.');
      return;
    }
    await checkReplacement(remote, req);
    logger.info('Stopping existing cluster before starting a new one (--force)...');
    await stopCluster({ purge: false });
  } else if (existing) {
    // Stale state — no live processes. Clean it up silently.
    clearState();
  }

  const nodeCount = remote ? remote.nodes.length : Math.max(1, req.nodes ?? (Number.parseInt(req.positional[0] ?? '1', 10) || 1));
  const basePort = remote?.port ?? req.basePort ?? DEFAULT_BASE_PORT;
  const partitions = remote?.topology.partitions ?? req.partitions ?? nodeCount;
  const rf = remote?.topology.rf ?? Math.min(Math.max(1, req.rf ?? 1), nodeCount);
  // Raft is required for replication; auto-enable when RF > 1, allow override.
  const raft = remote ? remote.topology.raft : req.raft === undefined ? rf > 1 : Boolean(req.raft);
  const capture = Boolean(req.capture);
  const inMemory = Boolean(req.inMemory);
  const historyMax = req.historyMax;
  const consoleProfile = resolveConsoleProfile(req.console);

  if (partitions < nodeCount) {
    logger.warn(
      `partitions (${partitions}) < nodes (${nodeCount}): some nodes will own no partitions ` +
        `and act as gateways only. Pass --partitions >= ${nodeCount} to spread ownership.`,
    );
  }
  if (req.rf && req.rf > nodeCount) {
    logger.warn(`--rf ${req.rf} clamped to node count (${nodeCount}).`);
  }
  if (inMemory) {
    logger.warn(
      'In-memory mode: no journal or read-model is written to disk. Engine state is ' +
        'lost on stop/restart, and every retained instance lives in RAM' +
        (historyMax === undefined
          ? ' — pair with --history-max <N> to bound RAM under sustained load.'
          : '.'),
    );
    if (raft || rf > 1) {
      logger.warn(
        'In-memory mode with Raft/replication: replicated logs are not persisted; ' +
          'a restarted node recovers nothing.',
      );
    }
  }

  const resolvedBinary = resolveBinary(req);
  const binary = resolvedBinary.path;
  // Launcher-identity + binary-provenance markers, stamped on every node so the
  // server's console can offer (or suppress) a self-update. Computed once here.
  const launcherMarkers = launcherEnvMarkers(resolvedBinary);

  // Pre-flight: make sure the chosen ports are free, and tell the user exactly
  // what is in the way (Camunda vs Nano vs some other HTTP server). We refuse to
  // start on top of an existing gateway — pass a different --port to coexist
  // (e.g. run Nano alongside a local Camunda on 8080).
  const { clientPorts: ports, clusterPorts, error: portPlanError } = remote
    ? { clientPorts: [remote.port], clusterPorts: [remote.clusterPort], error: null }
    : planClusterPorts(basePort, nodeCount);
  const localIds = remote ? [remote.nodeId] : ports.map((_, id) => id);
  if (portPlanError) {
    logger.error(`Cannot start: ${portPlanError}. Choose another --port base.`);
    process.exit(1);
  }
  if (process.env[INTERNAL_ADDR_ENV]) {
    logger.warn(`Ignoring exported ${INTERNAL_ADDR_ENV}: local nodes each bind their internal cluster listener on their port + ${CLUSTER_PORT_OFFSET}.`);
  }
  // Multi-node (nanobpmn >= 0.19.0, nano-bpm#2674): each node also binds an
  // internal cluster listener on port + 1000 — it must be free too.
  const listenHost = clusterListenHost(process.env);
  for (const warning of remote?.warnings ?? []) logger.warn(warning);
  for (const cport of remote ? [] : clusterPorts) {
    if (!(await isPortBindable(cport, listenHost))) {
      logger.error(
        `Internal cluster port ${cport} (node port ${cport - CLUSTER_PORT_OFFSET} + ${CLUSTER_PORT_OFFSET}) is already in use on ${listenHost}.`,
      );
      logger.info(`Start on a free base port instead, e.g. "c8ctl nano start ${nodeCount} --port ${basePort + 100}".`);
      process.exit(1);
    }
  }
  for (const port of ports) {
    const url = `http://127.0.0.1:${port}`;
    const found = await identifyEndpoint(url);
    if (found) {
      logger.error(
        `Port ${port} is already serving a ${found.label} gateway` +
          `${found.version ? ` (v${found.version})` : ''}.`,
      );
      if (found.product === 'camunda') {
        logger.error('Refusing to start Nano on top of a running Camunda instance.');
      } else {
        logger.error('A Nano node appears to already be bound to this port.');
      }
      if (!remote) logger.info(
        `Start on a free base port instead, e.g. ` +
          `"c8ctl nano start ${nodeCount} --port ${basePort + 100}".`,
      );
      process.exit(1);
    }
    if (await probeHealthy(url)) {
      logger.error(`Port ${port} is already serving an HTTP endpoint. Choose another --port base.`);
      process.exit(1);
    }
  }

  if (remote) await checkBindable(remote);

  const peers = ports.map((p) => `http://127.0.0.1:${p}`);
  // Cluster transport TLS (issue #426). Files mode refuses plaintext peer URLs,
  // so NANOBPMN_NODES uses https:// there (peers dial the internal port + 1000;
  // the public client listener stays plain http, which our probes use).
  const clusterTls = remote?.clusterTls ?? resolveClusterTls({ flag: req.clusterTls, nodeCount });
  if (clusterTls.error) {
    logger.error(`Cannot start: ${clusterTls.error}`);
    process.exit(1);
  }
  const tlsConfig = readConfigClusterTlsMode();
  const tlsConfigConflict = clusterTlsConfigConflict(clusterTls.mode, tlsConfig);
  if (tlsConfigConflict) {
    logger.error(`Cannot start: ${tlsConfigConflict}`);
    process.exit(1);
  }
  if (nodeCount === 1 && req.clusterTls !== undefined) {
    logger.warn('--cluster-tls has no effect on a single node (no cluster channel).');
  }
  const nodesEnv = remote?.nodesEnv ?? ports.map((p) => `${clusterTls.scheme}://127.0.0.1:${p}`).join(',');

  mkdirSync(getDataDir(), { recursive: true });
  mkdirSync(getLogDir(), { recursive: true });
  const workspaceDir = ensureWorkspace();

  logger.info(
    `Starting Nano BPM ${remote ? `node ${remote.nodeId} of a multi-host cluster` : 'cluster'}: ${nodeCount} node(s), ${partitions} partition(s), ` +
      `RF=${rf}${raft ? ', Raft on' : ''}${capture ? ', trace capture on' : ''}` +
      `${inMemory ? ', in-memory (no disk)' : ''}` +
      `${historyMax !== undefined ? `, history-max=${historyMax}` : ''}` +
      `${consoleProfile !== 'studio' ? `, console=${consoleProfile}` : ''}`,
  );
  logger.info(`Binary:    ${binary}`);
  logger.info(`Workspace: ${workspaceDir} (models/, workers/)`);

  // Same secret on every node (required by nanobpmn >= 0.16.0 for multi-node).
  const { secret: clusterSecret, source: secretSource } = resolveClusterSecret({ nodeCount, ...(remote ? { gen: refuseGeneratedSecret } : {}) });
  if (secretSource === 'generated') logger.info(`Cluster secret: generated (${getClusterSecretFile()}, mode 0600)`);
  else if (secretSource === 'persisted') logger.info(`Cluster secret: ${getClusterSecretFile()}`);
  else if (secretSource === 'env') logger.info('Cluster secret: from exported NANOBPMN_CLUSTER_SECRET');
  if (clusterTls.mode) {
    const why = { flag: '--cluster-tls', env: `exported ${CLUSTER_TLS_ENV}`, 'env-files': `exported ${CLUSTER_TLS_CERT_ENV}/KEY/CA`, 'tls-dir': `certificates in ${clusterTls.dir}`, default: 'server default' }[clusterTls.source] ?? clusterTls.source;
    logger.info(`Cluster TLS: ${clusterTls.mode} (${why})`);
    if (clusterTls.mode === 'off') logger.warn('Cluster TLS is off: peer traffic and the cluster secret travel in plaintext. Use only on a trusted network or during a mixed-version roll.');
  }

  const nodes = [];
  // Stored before the node can write any data, so its data directory always has an owner.
  if (remote) writeTopology(remote.topology);
  for (const [slot, id] of localIds.entries()) {
    const port = ports[slot];
    const dataDir = join(getDataDir(), `node-${id}`);
    const logFile = join(getLogDir(), `node-${id}.log`);
    if (!inMemory) mkdirSync(dataDir, { recursive: true });

    // Durability/replication defaults and the shared workspace/console are set
    // in buildNodeEnv; exported NANOBPMN_* values override the defaults.
    const env = buildNodeEnv({
      markers: launcherMarkers, id, port, nodesEnv, partitions, rf,
      workspaceDir, consoleProfile, clusterSecret,
    });
    applyEnvPatch(env, clusterTls.nodeEnv(id));
    if (remote) env[LISTEN_ENV] = remote.listen;
    // Storage axis: an on-disk journal + read-model under the per-node data dir
    // (default), or a fully in-memory engine (in-memory journal + :memory: read
    // store) when --in-memory is set. In in-memory mode, scrub any inherited
    // path vars so nothing leaks back to disk.
    if (inMemory) {
      delete env.NANOBPMN_DATA_DIR;
      delete env.NANOBPMN_JOURNAL;
      delete env.NANOBPMN_READ_DB;
    } else {
      env.NANOBPMN_DATA_DIR = dataDir;
    }
    // Bound retained terminal instances in the read model when requested. Works
    // in both storage modes (caps disk growth on-disk; caps RAM in-memory).
    if (historyMax !== undefined) {
      env.NANOBPMN_HISTORY_MAX_INSTANCES = String(historyMax);
    }
    if (raft) env.NANOBPMN_RAFT = '1';
    // Trace capture: a single flag enables the Tier 2 recorded-input (stimuli)
    // log AND auto-enables Tier 1 variable capture, so historical replay /
    // analysis can reconstruct each instance. Must be set on every node — each
    // node's TraceStore only sees instances on its own partitions. Optional
    // tuning vars (NANOBPMN_TRACE_VARIABLES_MAX_BYTES / _STIMULI_MAX /
    // _CAPACITY) pass through automatically from the environment if set.
    if (capture) env.NANOBPMN_TRACE_STIMULI = '1';

    const out = openSync(logFile, 'a');
    const child = spawn(binary, [], {
      env,
      stdio: ['ignore', out, out],
      detached: true,
    });
    child.unref();

    if (typeof child.pid !== 'number') {
      logger.error(`Failed to spawn node ${id}.`);
      // Best-effort cleanup of anything already started.
      for (const n of nodes) {
        try {
          process.kill(n.pid, 'SIGTERM');
        } catch {
          /* ignore */
        }
      }
      process.exit(1);
    }

    nodes.push({ id, port, clusterPort: clusterPorts[slot] ?? null, pid: child.pid, url: peers[slot], dataDir: inMemory ? null : dataDir, logFile });
    logger.info(`  node ${id}: pid ${child.pid} → ${peers[slot]}${clusterPorts[slot] ? ` (cluster port ${clusterPorts[slot]})` : ''} (log: ${logFile})`);
  }

  const state = {
    version: 1,
    startedAt: new Date().toISOString(),
    binary,
    workspaceDir,
    partitions,
    rf,
    raft,
    capture,
    inMemory,
    historyMax: historyMax ?? null,
    basePort,
    ...(remote ? { multiHost: { nodeId: remote.nodeId, nodes: remote.nodes, listen: remote.listen, ...(remote.unverifiedAuth ? { authDigest: remote.unverifiedAuth.digest } : {}) } } : { listen: canonicalIp(listenHost) }),
    consoleProfile,
    clusterTls: clusterTls.mode
      ? { mode: clusterTls.mode, source: clusterTls.source, dir: clusterTls.mode === 'files' && clusterTls.source !== 'env-files' ? clusterTls.dir : null, ...(clusterTls.exported ? { exported: clusterTls.exported } : {}), ...(clusterTls.mode === 'files' && tlsConfig.paths ? { toml: { file: tlsConfig.file, paths: tlsConfig.paths } } : {}) }
      : null,
    nodes,
  };
  writeState(state);

  // Wait for every node to report reachable on /v2/topology. A live node is
  // never treated as failed on a timeout (issue #775): the first start after an
  // upgrade can migrate a large read model for many minutes.
  const startTimeoutMs = resolveStartTimeoutMs(req.startTimeout);
  logger.info('Waiting for nodes to become reachable...');
  // One overall deadline shared by every node (not a fresh limit per node);
  // a crash of any not-yet-ready node ends the wait at once.
  const waitStart = Date.now();
  const res = await waitForNodes({
    nodes: nodes.map((n) => ({ node: n, probe: () => probeHealthy(n.url), isAlive: () => isPidAlive(n.pid) })),
    timeoutMs: startTimeoutMs,
    pollMs: READINESS_POLL_MS,
    onProgress: ({ node: n }) => logger.info(`  node ${n.id} still starting (${formatElapsed(Date.now() - waitStart)} elapsed; may be upgrading its data — log: ${n.logFile})`),
    onReady: ({ node: n }) => logger.info(`  node ${n.id} ready at ${n.url}`),
  });
  const exited = res.exited.length > 0;
  for (const { node: n } of res.exited) logger.error(`Node ${n.id} (pid ${n.pid}) exited during startup. Check ${n.logFile}`);
  const stillStarting = res.stillStarting.map((x) => x.node);
  if (!exited) {
    for (const n of stillStarting) {
      for (const line of stillStartingLines({ what: `Node ${n.id}`, pid: n.pid, logFile: n.logFile, elapsedMs: Date.now() - waitStart, statusCmd: 'c8ctl nano status' })) logger.warn(`  ${line}`);
    }
  }

  if (exited && stillStarting.length) {
    logger.error(`Cluster did not fully start: a node exited (see logs above) while ${stillStarting.length} node(s) are still starting. Do not stop the cluster while they may be upgrading their data; check "c8ctl nano status" and the logs.`);
    process.exit(1);
  }
  if (exited) {
    logger.error('Cluster did not fully start. Inspect logs above, then "c8ctl nano stop".');
    process.exit(1);
  }
  if (stillStarting.length) {
    logger.warn(`Cluster is still starting (${stillStarting.length} node(s) not answering yet). It was left running; do not stop it while it upgrades.`);
    process.exit(1);
  }

  await printSummary(state);
}

export async function printSummary(state) {
  console.log('');
  console.log(
    `Nano BPM ${state.multiHost ? `node ${state.multiHost.nodeId} is up: ${state.multiHost.nodes.length}-node multi-host cluster` : `cluster is up: ${state.nodes.length} node(s)`}, ${state.partitions} partition(s), ` +
      `RF=${state.rf}${state.raft ? ', Raft on' : ''}${state.inMemory ? ', in-memory (no disk)' : ''}`,
  );
  console.log('');
  for (const n of state.nodes) {
    console.log(`  node ${n.id}  ${n.url}  (pid ${n.pid})`);
  }
  console.log('');
  const entry = state.nodes[0];
  // The landing page (and the /docs user guide + /console) only exist in builds
  // compiled with the web console; probe so we advertise the right entry point.
  const hasConsole = await probePath(entry.url, '/');
  const profile = state.consoleProfile ?? 'studio';
  // Lead with the web IDE — it is Nano's headline surface and the thing users
  // most often did not realise was there. Only advertise it when this build
  // actually serves a console and the profile is not 'off'.
  if (hasConsole && profile !== 'off') {
    console.log(`  ${consoleLinkLabel(profile)}   ${webConsoleUrl(entry.url)}`);
    const surface = profile === 'studio' ? 'the Nano web IDE' : 'the Nano web console';
    console.log(`    ^ open this in your browser: ${surface}`);
    console.log('');
  }
  if (hasConsole) {
    console.log(`  Landing      ${entry.url}/          (console, user guide & API docs)`);
    console.log(`  User guide   ${entry.url}/docs`);
  }
  console.log(`  REST API     ${entry.url}/v2`);
  console.log(`  Topology     ${entry.url}/v2/topology`);
  if (state.workspaceDir) {
    console.log(`  Workspace    ${state.workspaceDir} (models/, workers/)`);
  }
  console.log('');
  if (state.multiHost) console.log('  Peers are not waited for; "c8ctl nano status" shows which are reachable.');
  console.log('  Inspect with: c8ctl nano status');
  console.log('  Stop with:    c8ctl nano stop');
  console.log('');
}

// ---------------------------------------------------------------------------
// stop
// ---------------------------------------------------------------------------

export async function stopCluster(req) {
  const logger = getLogger();
  const state = readState();

  if (!state || !Array.isArray(state.nodes) || state.nodes.length === 0) {
    logger.warn('No nano cluster state found — nothing to stop.');
    if (req.purge) purgeData();
    clearState();
    return;
  }

  const alive = state.nodes.filter((n) => isPidAlive(n.pid));
  if (alive.length === 0) {
    logger.warn('No running nano nodes found (stale state). Cleaning up.');
    clearState();
    if (req.purge) purgeData();
    return;
  }

  logger.info(`Stopping ${alive.length} nano node(s)...`);

  // Phase 1: polite SIGTERM. Continue any paused (SIGSTOP'd) node first, else
  // the SIGTERM stays pending and the node can only be force-killed.
  for (const n of alive) {
    try {
      if (n.paused) process.kill(n.pid, 'SIGCONT');
      process.kill(n.pid, 'SIGTERM');
    } catch {
      /* already gone */
    }
  }

  // Phase 2: wait for graceful exit.
  const deadline = Date.now() + STOP_GRACE_MS;
  let remaining = alive;
  while (Date.now() < deadline) {
    remaining = remaining.filter((n) => isPidAlive(n.pid));
    if (remaining.length === 0) break;
    await new Promise((r) => setTimeout(r, 200));
  }

  // Phase 3: force-kill stragglers.
  remaining = remaining.filter((n) => isPidAlive(n.pid));
  for (const n of remaining) {
    logger.warn(`  node ${n.id} (pid ${n.pid}) did not exit gracefully — sending SIGKILL.`);
    try {
      process.kill(n.pid, 'SIGKILL');
    } catch {
      /* ignore */
    }
  }

  clearState();
  if (req.purge) purgeData();

  logger.info('Nano cluster stopped.');
  if (!req.purge) {
    logger.info(
      `Engine data retained under ${getDataDir()} (run "c8ctl nano clean" to delete it now that the server is stopped).`,
    );
  }
}

export function purgeData() {
  const logger = getLogger();
  const dir = getDataDir();
  if (existsSync(dir)) {
    rmSync(dir, { recursive: true, force: true });
    logger.info(`Purged engine data: ${dir}`);
  }
  purgeXmlCache();
}

// A data reset lets the engine re-mint definition keys from zero, so the
// URL+key-keyed XML cache (issue #445) must go with the data (PR #450 review).
export function purgeXmlCache() {
  const dir = join(getStateHome(), 'xml-cache');
  try { rmSync(dir, { recursive: true, force: true }); } catch { /* fail open */ }
}
