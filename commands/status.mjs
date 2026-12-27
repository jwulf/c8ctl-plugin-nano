// `nano status`. Moved from c8ctl-plugin.js.

import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { readRecordedCaches } from '../build-env.mjs';
import { binaryVersion } from '../lib/runtime.mjs';
import { DEFAULT_BASE_PORT, getDataDir, getLogDir, getStateHome } from '../lib/paths.mjs';
import { getWorkspaceDir } from '../lib/config.mjs';
import { CLUSTER_TLS_CERT_ENV, classifyTopology, clusterTlsNodeName, clusterTlsPaths, consoleLinkLabel, effectiveClusterTlsPaths, fetchTopology, formatCertExpiry, isPidAlive, probeHealthy, probePath, readCertExpiry, readState, webConsoleUrl } from '../lib/process.mjs';
import { readTopology } from '../lib/cluster-topology.mjs';
import { printPeers } from './multi-host.mjs';
import { supervisorBlockedStatusLines } from '../lib/supervisor-client.mjs';
import { proxyStatusLines } from './proxy.mjs';

// ---------------------------------------------------------------------------
// status
// ---------------------------------------------------------------------------

/**
 * Render a cluster's live topology (brokers + partition roles) as reported by
 * GET /v2/topology. Works for any reachable Nano BPM gateway, whether or not
 * c8ctl started it.
 */
export function printTopology(topo, endpoint) {
  const id = classifyTopology(topo);
  console.log(
    `  product:      ${id.label}${id.engine ? ` (${id.engine})` : ''}` +
      `${id.version ? ` ${id.version}` : ''}`,
  );
  console.log(
    `  cluster size: ${topo.clusterSize ?? topo.brokers.length}` +
      `   partitions: ${topo.partitionsCount ?? '?'}` +
      `   RF: ${topo.replicationFactor ?? '?'}` +
      `${topo.gatewayVersion ? `   gateway: ${topo.gatewayVersion}` : ''}`,
  );
  console.log(`  endpoint:     ${endpoint}/v2/topology`);
  console.log('');
  console.log('  NODE  ADDRESS               PARTITIONS (role)            VERSION');
  const sorted = [...topo.brokers].sort((a, b) => (a.nodeId ?? 0) - (b.nodeId ?? 0));
  for (const b of sorted) {
    const addr = `${b.host}:${b.port}`;
    const parts = Array.isArray(b.partitions)
      ? b.partitions.map((p) => `${p.partitionId}:${p.role ?? '?'}`).join(' ')
      : '';
    console.log(
      `  ${String(b.nodeId ?? '?').padEnd(4)}  ${addr.padEnd(20)}  ${parts.padEnd(27)}  ${b.version ?? ''}`,
    );
  }
  console.log('');
}

// #413: cache dirs jobs use that lie outside the managed cache root (never swept).
export function printUnmanagedBuildCaches() {
  let rows = [];
  try { rows = readRecordedCaches(join(getStateHome(), 'build-env', 'caches'), 'unmanaged'); } catch { rows = []; }
  const live = rows.filter((r) => existsSync(r.path));
  if (!live.length) return;
  console.log(`Build env: ${live.length} UNMANAGED shared cache dir(s) (outside the cache root; not size-capped):`);
  for (const r of live) console.log(`  ${r.name}: ${r.path} (via ${r.source || 'default'})`);
}

/**
 * `nano status` lines for the cluster TLS mode + certificate expiry (issue #426).
 * Files mode reads each node's certificate; auto mode certificates live in the
 * server's memory (7-day, rotated by the server), so there is no file to read.
 */
export function clusterTlsStatusLines(state, { now = Date.now() } = {}) {
  const tls = state?.clusterTls;
  const nodeCount = state?.multiHost?.nodes?.length ?? (Array.isArray(state?.nodes) ? state.nodes.length : 0);
  if (nodeCount <= 1) return [];
  if (!tls?.mode) return ['  cluster TLS: unknown (cluster started by an older plugin)'];
  if (tls.mode === 'off') return ['  cluster TLS: off (plaintext peer traffic)'];
  if (tls.mode === 'auto') return ['  cluster TLS: auto (mTLS from the cluster secret; in-memory 7-day node certificates, rotated by the server)'];
  const shared = effectiveClusterTlsPaths(tls, state.nodes[0]?.id ?? 0);
  if (shared && shared.source !== 'tls-dir') {
    // One certificate for every node (TOML or exported env): report it once.
    const lines = [shared.source === 'toml'
      ? `  cluster TLS: files ([cluster.mtls] in ${shared.file})`
      : `  cluster TLS: files (exported ${CLUSTER_TLS_CERT_ENV}/KEY/CA)`];
    if (shared.ca) lines.push(`    CA        expires ${formatCertExpiry(readCertExpiry(shared.ca, { now }))}`);
    if (shared.cert) lines.push(`    cert      expires ${formatCertExpiry(readCertExpiry(shared.cert, { now }))}`);
    return lines;
  }
  const lines = [`  cluster TLS: files (${tls.dir})`];
  const ca = clusterTlsPaths(tls.dir).ca;
  lines.push(`    CA        expires ${formatCertExpiry(readCertExpiry(ca, { now }))}`);
  for (const n of state.nodes) {
    const name = clusterTlsNodeName(n.id);
    lines.push(`    ${name.padEnd(8)}  expires ${formatCertExpiry(readCertExpiry(effectiveClusterTlsPaths(tls, n.id).cert, { now }))}`);
  }
  return lines;
}

// #467 review: report blocked workers on EVERY status path (managed, external,
// remote-engine/no-cluster) — the supervisor runs independently of the cluster.
export async function statusCluster(req, { blockedLines = supervisorBlockedStatusLines, proxyLines = proxyStatusLines } = {}) {
  try {
    return await statusClusterBody(req);
  } finally {
    for (const read of [proxyLines, blockedLines]) {
      let lines = [];
      try { lines = await read(); } catch { lines = []; }
      for (const line of lines) console.log(line);
    }
  }
}

export async function statusClusterBody(req) {
  try { printUnmanagedBuildCaches(); } catch { /* best effort */ }
  const state = readState();
  let topology = null;
  let topologyError = null;
  try { topology = readTopology(); } catch (err) { topologyError = err.message; }
  if (topologyError) console.log(`  WARNING: ${topologyError}`);

  // Where to look for a live topology: the recorded cluster's nodes if we have
  // them, otherwise a default localhost endpoint (overridable with --port).
  const probePort = req?.basePort ?? state?.basePort ?? topology?.nodes[topology.nodeId].port ?? DEFAULT_BASE_PORT;
  const probeUrls =
    state && Array.isArray(state.nodes) && state.nodes.length > 0
      ? state.nodes.map((n) => n.url)
      : [`http://127.0.0.1:${probePort}`];

  // Find the first node that answers /v2/topology — the authoritative view.
  let topo = null;
  let topoUrl = null;
  for (const url of probeUrls) {
    topo = await fetchTopology(url);
    if (topo) {
      topoUrl = url;
      break;
    }
  }

  // No cluster recorded by c8ctl: fall back entirely to the topology probe so
  // status still works for an externally started cluster.
  if (!state || !Array.isArray(state.nodes) || state.nodes.length === 0) {
    if (!topo) {
      console.log(
        `Nano cluster status: stopped (no cluster recorded by c8ctl; nothing answering at ` +
          `http://127.0.0.1:${probePort}/v2/topology)`,
      );
      if (topology) {
        console.log(`  Node ${topology.nodeId} of a multi-host cluster is set up on this host; start it with "c8ctl nano start".`);
        await printPeers(topology);
        return;
      }
      console.log('  Tip: point at a different port with "c8ctl nano status --port <port>".');
      return;
    }
    const id = classifyTopology(topo);
    if (id.product === 'camunda') {
      console.log(`Detected a Camunda gateway (not Nano) at ${topoUrl}.`);
      console.log('  This was not started by c8ctl nano; manage it with Camunda tooling.');
      printTopology(topo, topoUrl);
      return;
    }
    console.log('Nano cluster status: running (external — not started by c8ctl)');
    printTopology(topo, topoUrl);
    return;
  }

  // c8ctl-managed cluster: report process liveness + per-node health.
  const checks = await Promise.all(
    state.nodes.map(async (n) => ({
      ...n,
      alive: isPidAlive(n.pid),
      healthy: await probeHealthy(n.url),
    })),
  );

  const liveCount = checks.filter((c) => c.alive).length;
  const healthyCount = checks.filter((c) => c.healthy).length;
  const overall =
    healthyCount === checks.length ? 'running' : liveCount > 0 ? 'degraded' : 'stopped';

  console.log(`Nano cluster status: ${overall}`);
  console.log(
    `  started: ${state.startedAt}   partitions: ${state.partitions}   RF: ${state.rf}` +
      `${state.raft ? '   raft: on' : ''}${state.capture ? '   trace capture: on' : ''}`,
  );
  console.log(`  binary:    ${state.binary}`);
  console.log(`  version:   ${binaryVersion(state.binary) ?? 'unknown'}`);
  console.log(`  workspace: ${state.workspaceDir || getWorkspaceDir()}`);
  const historyNote =
    state.historyMax != null ? `, history-max ${state.historyMax}` : '';
  if (state.inMemory) {
    console.log(`  storage:   in-memory (no journal/read-model on disk${historyNote})`);
  } else {
    console.log(`  storage:   on-disk${historyNote}`);
    console.log(`  data:      ${getDataDir()}`);
  }
  for (const line of clusterTlsStatusLines(state)) console.log(line);
  console.log('');
  console.log('  NODE  PORT   PID       PROCESS   HEALTH    URL');
  for (const c of checks) {
    const proc = c.alive ? (c.paused ? 'paused' : 'alive') : 'dead';
    const health = c.healthy ? 'healthy' : c.paused ? 'paused' : c.alive ? 'unreachable' : '-';
    console.log(
      `  ${String(c.id).padEnd(4)}  ${String(c.port).padEnd(5)}  ${String(c.pid).padEnd(8)}  ` +
        `${proc.padEnd(8)}  ${health.padEnd(8)}  ${c.url}`,
    );
  }
  console.log('');

  if (state.multiHost) await printPeers(state.multiHost);

  // Surface the web IDE again here so it stays discoverable long after the
  // initial `start` scrolled off — probe a healthy node so we only advertise a
  // console that is actually served (API-only builds 404 `/`).
  const profile = state.consoleProfile ?? 'studio';
  if (overall !== 'stopped' && profile !== 'off') {
    // Only probe a HEALTHY node: it already answered /v2/topology this run, so
    // GET / returns fast. Falling back to a merely-alive (unreachable) node
    // would add a full probe timeout to every `nano status` in a degraded state.
    const consoleNode = checks.find((c) => c.healthy);
    if (consoleNode && (await probePath(consoleNode.url, '/'))) {
      console.log(`  ${consoleLinkLabel(profile)}   ${webConsoleUrl(consoleNode.url)}`);
      console.log('');
    }
  }

  // Enrich with the live topology when reachable — the authoritative view of
  // partition leadership across the cluster.
  if (topo) {
    console.log('  Live topology:');
    printTopology(topo, topoUrl);
  }

  if (overall === 'stopped') {
    console.log('  All recorded nodes are dead. Run "c8ctl nano stop" to clear stale state.');
  } else if (overall === 'degraded') {
    console.log('  Some nodes are not healthy. Check logs in ' + getLogDir());
  }

  const paused = checks.filter((c) => c.paused && c.alive);
  if (paused.length > 0) {
    console.log(
      `  Paused (SIGSTOP): node(s) ${paused.map((c) => c.id).join(', ')} — ` +
        `resume with "c8ctl nano resume <nodeId>".`,
    );
  }

  if (state.capture) {
    console.log(
      '  Trace capture is ON (recorded-input replay). Read a trace with ' +
        'GET /console/api/traces/{instanceKey} (creationVariables + stimuli[]).',
    );
  }
}
