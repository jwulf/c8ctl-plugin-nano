// One node of a cluster whose peers run on other hosts (`nano start --node-id --nodes`, issue #790):
// everything that can be checked before a running node is stopped, and the peer part of `nano status`.

import { connect, createServer, isIP } from 'node:net';
import { networkInterfaces } from 'node:os';
import { HEALTH_TIMEOUT_MS, getDataDir } from '../lib/paths.mjs';
import { CLUSTER_PORT_OFFSET, CLUSTER_SECRET_ENV, CLUSTER_TLS_ENV, LISTEN_ENV, clusterTlsConfigConflict, clusterTlsNodeName, effectiveClusterTlsPaths, getClusterSecretFile, isPidAlive, readConfigClusterTlsMode, resolveClusterSecret, resolveClusterTls } from '../lib/process.mjs';
import { GROW_SINGLE_NODE_ISSUE, canonicalIp, certHostError, existingNodeData, isLoopbackHost, listenError, readTopology, resolveTopology, tlsFilesError } from '../lib/cluster-topology.mjs';

const API_TOKEN_ENV = 'NANOBPM_API_TOKEN';
const API_TOKEN_MIN = 32;

/** `gen` for resolveClusterSecret(): a multi-host node must never invent a secret. */
export function refuseGeneratedSecret() {
  throw new Error(`a multi-host node needs the cluster secret its peers use, and none was given. Export ${CLUSTER_SECRET_ENV}, ` +
    `or copy the secret file of an existing node to ${getClusterSecretFile()} (mode 0600). It is never generated here: it would not match the peers`);
}

/**
 * The plan for this host's node, or null for a plain local cluster. Throws when the node could not
 * start. Has no side effects, so `restart` and `start --force` call it before they stop anything.
 */
export function prepareMultiHost(req, { env = process.env } = {}) {
  const stored = readTopology();
  const topology = resolveTopology({ raw: req.raw, positional: req.positional, raft: req.raft, stored });
  if (!topology) return null;
  const { nodeId, nodes } = topology;
  const own = nodes[nodeId];

  if (req.inMemory) throw new Error('--in-memory cannot be used for a node of a multi-host cluster: after a restart it would have lost the log its peers count on');
  if (!stored) {
    const found = existingNodeData(getDataDir());
    if (found.length) {
      throw new Error(`${getDataDir()} already holds engine data (${found.join(', ')}) that does not belong to this multi-host node, so nothing was changed. ` +
        `Turning an existing node into a cluster is not supported yet: ${GROW_SINGLE_NODE_ISSUE}. ` +
        'To start a new, empty cluster node, use another state home (C8CTL_NANO_HOME), or delete the data with "c8ctl nano clean" if you no longer need it');
    }
  }

  const listen = canonicalIp(String(req.raw?.listen ?? (env[LISTEN_ENV]?.trim() || stored?.listen || '127.0.0.1')).trim());
  const badListen = listenError(own.host, listen);
  if (badListen) throw new Error(badListen);
  const warnings = [];
  if (!isLoopbackHost(listen) && (env[API_TOKEN_ENV] ?? '').trim().length < API_TOKEN_MIN) {
    const why = `listening on ${listen} needs ${API_TOKEN_ENV} (at least ${API_TOKEN_MIN} characters), which clients on other hosts send as a bearer token`;
    // A server TOML may set the token; the plugin does not read it.
    if (!env.NANOBPM_CONFIG?.trim()) throw new Error(`${why}. Export it before starting the node`);
    warnings.push(`${why}. It is not exported; the node only starts if ${env.NANOBPM_CONFIG.trim()} sets it.`);
  }

  resolveClusterSecret({ nodeCount: nodes.length, env, gen: refuseGeneratedSecret });

  // The mode is stored too: a node that came back in another mode could not talk to its peers.
  const flag = req.clusterTls ?? (env[CLUSTER_TLS_ENV]?.trim() ? undefined : stored?.clusterTls);
  const clusterTls = resolveClusterTls({ flag, nodeCount: nodes.length, nodeIds: [nodeId], env });
  if (clusterTls.error) throw new Error(clusterTls.error);
  const tlsConfig = readConfigClusterTlsMode({ env });
  if (tlsConfig.error) throw new Error(`cannot read the server config ${tlsConfig.file} (from NANOBPM_CONFIG): ${tlsConfig.error}`);
  const conflict = clusterTlsConfigConflict(clusterTls.mode, tlsConfig);
  if (conflict) throw new Error(conflict);
  const tlsFiles = effectiveClusterTlsPaths(clusterTls, nodeId, tlsConfig);
  const badFiles = tlsFiles && tlsFilesError(tlsFiles);
  if (badFiles) throw new Error(badFiles);
  const badCert = tlsFiles && certHostError(tlsFiles.cert, own.host);
  if (badCert) {
    throw new Error(`${badCert}. Issue one that is, e.g. "c8ctl nano tls issue --node ${clusterTlsNodeName(nodeId)} --san ${own.host.replace(/^\[|\]$/g, '')}"`);
  }

  return {
    topology: { ...topology, listen, clusterTls: clusterTls.mode },
    nodeId, nodes, listen, warnings, clusterTls,
    port: own.port,
    clusterPort: own.port + CLUSTER_PORT_OFFSET,
    nodesEnv: nodes.map((n) => `${clusterTls.scheme}://${n.host}:${n.port}`).join(','),
  };
}

/** The error code of binding `host:port`, or null when it can be bound. */
function bindError(host, port) {
  return new Promise((resolve) => {
    const srv = createServer();
    srv.once('error', (err) => resolve(err.code ?? err.message));
    srv.listen({ port, host, exclusive: true }, () => srv.close(() => resolve(null)));
  });
}

/** Every `[host, port, what]` the server binds. */
function bindings({ listen, port, clusterPort }) {
  const out = [[listen, port, 'client port']];
  if (clusterPort) out.push([listen, clusterPort, `internal cluster port (client port + ${CLUSTER_PORT_OFFSET})`]);
  // The server's own clients dial 127.0.0.1, so it also binds that when `listen` does not accept it
  // (`::1`, 127.0.0.2, one interface address).
  if (!['127.0.0.1', '0.0.0.0', '::'].includes(listen)) out.push(['127.0.0.1', port, 'client port']);
  return out;
}

/** What the running nodes in `state` hold, and so give back when they stop: `[host, port]`. */
export function heldBindings(state) {
  // A local cluster does not record its listen address; `::` stands for "any address".
  return (state?.nodes ?? []).filter((n) => isPidAlive(n.pid))
    .flatMap((n) => bindings({ listen: state.multiHost?.listen ?? '::', port: n.port, clusterPort: n.clusterPort }));
}

/** This host's addresses that a listener on the wildcard `host` also takes. */
function wildcardAddresses(host) {
  return Object.entries(networkInterfaces()).flatMap(([name, list]) => (list ?? [])
    .filter((a) => host === '::' || isIP(a.address) === 4)
    .map((a) => (a.scopeid ? `${a.address}%${name}` : a.address)));
}

/** bindError(), but a conflict with only the `held` bindings (`[host, port]`) is no error. */
async function bindErrorBesides(held, host, port) {
  const code = await bindError(host, port);
  const holders = held.filter(([, p]) => p === port).map(([h]) => h);
  if (code !== 'EADDRINUSE' || !holders.length) return code;
  const isHeld = (h) => holders.some((o) => o === h || o === '::' || (o === '0.0.0.0' && isIP(h) === 4));
  if (isHeld(host)) return null;
  if (!['0.0.0.0', '::'].includes(host)) return code;
  // A wildcard conflicts with our own listener on one address; look for others on the rest.
  for (const address of wildcardAddresses(host)) {
    if (!isHeld(address) && (await bindError(address, port)) === 'EADDRINUSE') return code;
  }
  return null;
}

/**
 * Throw unless every address the node needs can be bound. `held` (from `heldBindings`) lets this run
 * while the node to be replaced is still up.
 */
export async function checkBindable(plan, held = []) {
  for (const [host, p, what] of bindings(plan)) {
    const code = await bindErrorBesides(held, host, p);
    if (!code) continue;
    const why = { EADDRINUSE: 'it is already in use', EADDRNOTAVAIL: 'that address does not belong to this host', EACCES: 'permission denied' }[code] ?? code;
    throw new Error(`cannot bind the ${what} ${p} on ${host}: ${why}`);
  }
}

async function httpState(url, timeoutMs) {
  try {
    const res = await fetch(`${url}/v2/topology`, { signal: AbortSignal.timeout(timeoutMs), redirect: 'manual' });
    await res.body?.cancel();
    // 401/403: the peer is up and wants its API token.
    return res.ok || res.status === 401 || res.status === 403 ? 'reachable' : `HTTP ${res.status}`;
  } catch (err) {
    return /CERT|SELF_SIGNED|ISSUER/.test(err?.cause?.code ?? '') ? 'reachable' : 'unreachable';
  }
}

function tcpState(host, port, timeoutMs) {
  return new Promise((resolve) => {
    const socket = connect({ host: host.replace(/^\[|\]$/g, ''), port });
    const done = (state) => { socket.destroy(); resolve(state); };
    socket.setTimeout(timeoutMs, () => done('unreachable'));
    socket.once('connect', () => done('reachable'));
    socket.once('error', () => done('unreachable'));
  });
}

/**
 * Probe every peer (not this host's node). The engine's own /v2/topology reports a peer that is
 * down as healthy, so each one is asked directly: its client API and its internal cluster port.
 */
export async function probePeers({ nodeId, nodes }, { timeoutMs = HEALTH_TIMEOUT_MS } = {}) {
  return Promise.all(nodes.map((n, id) => ({ ...n, id })).filter((n) => n.id !== nodeId).map(async (n) => {
    const other = n.url.startsWith('https:') ? n.url.replace('https:', 'http:') : n.url.replace('http:', 'https:');
    const [first, second, cluster] = await Promise.all([
      httpState(n.url, timeoutMs), httpState(other, timeoutMs), tcpState(n.host, n.port + CLUSTER_PORT_OFFSET, timeoutMs),
    ]);
    return { id: n.id, url: n.url, client: first === 'unreachable' ? second : first, cluster };
  }));
}

/** Print the "peers" part of `nano status` for a multi-host node. */
export async function printPeers(topology) {
  const peers = await probePeers(topology);
  console.log(`  This host runs node ${topology.nodeId} of ${topology.nodes.length}. Peers on other hosts, as seen from here:`);
  console.log('  NODE  CLIENT API   CLUSTER PORT  URL');
  for (const p of peers) console.log(`  ${String(p.id).padEnd(4)}  ${p.client.padEnd(11)}  ${p.cluster.padEnd(12)}  ${p.url}`);
  console.log('');
}
