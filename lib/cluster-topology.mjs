// The stored topology of a multi-host cluster node (issue #790): this host runs ONE node, its
// peers run on other hosts. Parsing, validation, conflict checks and storage; no process handling.
//
// It lives in its own file, not in cluster.json: `nano stop` clears cluster.json, and a later plain
// `nano start` must still bring back the same node.

import { X509Certificate, createPrivateKey } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { isIP } from 'node:net';
import { join } from 'node:path';
import { getStateHome } from './paths.mjs';
import { CLUSTER_PORT_OFFSET } from './process.mjs';

export const TOPOLOGY_FILE = 'cluster-topology.json';
export const TOPOLOGY_VERSION = 1;
/** Growing a live single node into a cluster is engine work, not something `start` may do. */
export const GROW_SINGLE_NODE_ISSUE = 'https://github.com/nanobpm/nano-bpm/issues/4337';

export function getTopologyFile() {
  return join(getStateHome(), TOPOLOGY_FILE);
}

const bareHost = (host) => String(host).replace(/^\[|\]$/g, '').toLowerCase();

/** True for `localhost`, 127.0.0.0/8 and ::1 (also IPv4-mapped). Names are not resolved. */
export function isLoopbackHost(host) {
  const h = bareHost(host);
  return h === 'localhost' || h.endsWith('.localhost') || h === '::1'
    || (isIP(h) === 4 && h.startsWith('127.')) || /^::ffff:(127\.|7f[0-9a-f]{2}:)/.test(h);
}

/** True when a `--nodes` value is a peer list rather than a node count. */
export function isNodeList(raw) {
  return typeof raw === 'string' && /[:,/]/.test(raw);
}

/**
 * Parse `--nodes http://a:8080,http://b:8080,...` (index = node id) into
 * `[{ url, host, port }]`. Throws on anything the peers could not all dial.
 */
export function parseNodeList(raw) {
  const entries = String(raw).split(',').map((s) => s.trim());
  if (entries.some((e) => !e)) throw new Error('--nodes has an empty entry');
  if (entries.length < 2) throw new Error('--nodes needs the URL of every node in the cluster (at least 2), comma-separated');
  const nodes = entries.map((entry, i) => {
    // Never echo an entry: a malformed one can hold credentials that no parser would find.
    const which = `--nodes: entry ${i} (counted from 0)`;
    let u;
    try { u = new URL(entry); } catch { u = null; }
    if (u && (u.username || u.password)) throw new Error(`${which} must not contain credentials`);
    if (!u || !['http:', 'https:'].includes(u.protocol) || !u.hostname) {
      throw new Error(`${which} is not a peer URL (expected http://<host>:<port>, with a port up to 65535)`);
    }
    if (u.pathname !== '/' || u.search || u.hash) throw new Error(`${which} must be only http://<host>:<port>, with no path or query`);
    const host = u.hostname;
    if (['0.0.0.0', '::'].includes(bareHost(host))) throw new Error(`${which} is a wildcard address; use one the other hosts can reach`);
    const port = Number(u.port || (u.protocol === 'https:' ? 443 : 80));
    if (port < 1 || port + CLUSTER_PORT_OFFSET > 65535) {
      throw new Error(`--nodes: port ${port} is out of range (its internal cluster port is ${port} + ${CLUSTER_PORT_OFFSET})`);
    }
    return { url: `${u.protocol}//${host}:${port}`, host, port };
  });
  const used = new Set();
  for (const n of nodes) {
    for (const [what, port] of [['client', n.port], ['internal cluster', n.port + CLUSTER_PORT_OFFSET]]) {
      const key = `${n.host}:${port}`;
      if (used.has(key)) throw new Error(`--nodes: ${key} (${what} port of ${n.url}) is used twice`);
      used.add(key);
    }
  }
  if (nodes.some((n) => isLoopbackHost(n.host)) && !nodes.every((n) => isLoopbackHost(n.host))) {
    throw new Error('--nodes mixes loopback and non-loopback addresses; peers on other hosts cannot reach a loopback address');
  }
  return nodes;
}

function strictInt(flag, raw, min, max) {
  if (raw === undefined || raw === null || raw === '') return undefined;
  const text = String(raw).trim();
  const n = /^\d+$/.test(text) ? Number(text) : NaN;
  if (!(n >= min && n <= max)) throw new Error(`--${flag} must be a whole number from ${min} to ${max} (got "${raw}")`);
  return n;
}

const addresses = (nodes) => nodes.map((n) => `${n.host}:${n.port}`).join(',');

/**
 * The multi-host topology a `start` request means, or null for a plain local cluster.
 * `raw` holds the unparsed flags (`parseRequest().raw`). With a stored topology every flag that
 * is given must agree with it; without one, both --node-id and --nodes are required.
 */
export function resolveTopology({ raw = {}, positional = [], raft, stored = null }) {
  const isList = isNodeList(raw.nodes);
  const wanted = raw.nodeId !== undefined || isList;
  if (!stored && !wanted) {
    if (raw.listen !== undefined) throw new Error('--listen needs --node-id and --nodes (for a local cluster, export NANOBPM_LISTEN)');
    return null;
  }
  const count = positional[0] ?? (isList ? undefined : raw.nodes);
  const nodes = isList ? parseNodeList(raw.nodes) : stored?.nodes;

  if (!stored) {
    if (count !== undefined) throw new Error(`a node count ("${count}") cannot be combined with --node-id; pass --nodes <url>,<url>,... with the URL of every node`);
    if (!nodes) throw new Error('--node-id needs --nodes <url>,<url>,... with the URL of every node (index = node id)');
    if (raw.nodeId === undefined) throw new Error('--nodes with peer URLs needs --node-id <n>: the index of this host\'s node in the list');
    const nodeId = strictInt('node-id', raw.nodeId, 0, nodes.length - 1);
    if (nodeId === undefined) throw new Error('--node-id needs a value');
    const rf = strictInt('rf', raw.rf, 1, nodes.length) ?? 1;
    const partitions = strictInt('partitions', raw.partitions, 1, 65535) ?? nodes.length;
    const port = strictInt('port', raw.port, 1, 65535);
    if (port !== undefined && port !== nodes[nodeId].port) {
      throw new Error(`--port ${port} differs from the port of node ${nodeId} in --nodes (${nodes[nodeId].port}); leave --port out`);
    }
    return { version: TOPOLOGY_VERSION, nodeId, nodes, partitions, rf, raft: raft === undefined ? rf > 1 : Boolean(raft) };
  }

  const diffs = [];
  const differs = (flag, given, have) => {
    if (given !== undefined && given !== have) diffs.push(`${flag}: stored ${have}, given ${given}`);
  };
  if (count !== undefined) diffs.push(`node count: this host is set up as node ${stored.nodeId} of a ${stored.nodes.length}-node multi-host cluster, given a local cluster of ${count}`);
  differs('--node-id', strictInt('node-id', raw.nodeId, 0, 65535), stored.nodeId);
  differs('--nodes', addresses(nodes), addresses(stored.nodes));
  differs('--partitions', strictInt('partitions', raw.partitions, 1, 65535), stored.partitions);
  differs('--rf', strictInt('rf', raw.rf, 1, 65535), stored.rf);
  differs('--raft', raft === undefined ? undefined : Boolean(raft), stored.raft);
  differs('--port', strictInt('port', raw.port, 1, 65535), stored.nodes[stored.nodeId].port);
  if (diffs.length) {
    throw new Error(`the flags conflict with the topology stored in ${getTopologyFile()}:\n  ${diffs.join('\n  ')}\n` +
      'Run a plain "c8ctl nano start" to bring back the stored node. To set this host up differently, first forget it with ' +
      '"c8ctl nano clean --topology" (this also deletes the node\'s engine data).');
  }
  return stored;
}

/** The stored topology, or null when there is none. Throws on a damaged file: it is never treated as absent. */
export function readTopology(file = getTopologyFile()) {
  if (!existsSync(file)) return null;
  try {
    const t = JSON.parse(readFileSync(file, 'utf-8'));
    const int = (v, min, max) => Number.isInteger(v) && v >= min && v <= max;
    if (t?.version !== TOPOLOGY_VERSION) throw new Error(`unsupported version ${t?.version}`);
    if (!Array.isArray(t.nodes)) throw new Error('no node list');
    const nodes = parseNodeList(t.nodes.map((n) => n?.url).join(','));
    if (!int(t.nodeId, 0, nodes.length - 1) || !int(t.rf, 1, nodes.length) || !int(t.partitions, 1, 65535) || typeof t.raft !== 'boolean') {
      throw new Error('a field is missing or invalid');
    }
    return { ...t, nodes };
  } catch (err) {
    throw new Error(`cannot read the stored cluster topology ${file}: ${err.message}. Repair it, or forget it with "c8ctl nano clean --topology" (this also deletes the node's engine data).`);
  }
}

export function writeTopology(topology, file = getTopologyFile()) {
  mkdirSync(getStateHome(), { recursive: true });
  const tmp = `${file}.${process.pid}.tmp`;
  writeFileSync(tmp, `${JSON.stringify(topology, null, 2)}\n`);
  renameSync(tmp, file);
}

/** Forget the stored topology. Returns true when there was one. */
export function removeTopology(file = getTopologyFile()) {
  const had = existsSync(file);
  rmSync(file, { force: true });
  return had;
}

/** An IPv6 address in its shortest form (`0:0:0:0:0:0:0:1` → `::1`); anything else unchanged. */
export function canonicalIp(ip) {
  if (isIP(ip) !== 6) return ip;
  try { return bareHost(new URL(`http://[${ip}]`).hostname); } catch { return ip; }
}

/** Why `listen` cannot serve a node whose peers dial `ownHost`, or null. */
export function listenError(ownHost, listen) {
  // The server's address parser takes no IPv6 zone (`fe80::1%eth0`).
  if (!isIP(listen) || listen.includes('%')) return `the listen address "${listen}" is not an IP address`;
  if (isLoopbackHost(listen) && !isLoopbackHost(ownHost)) {
    return `this node's address in --nodes is ${ownHost}, but it would listen on ${listen} (loopback), where peers on other hosts cannot reach it. ` +
      'Pass --listen <ip> (this host\'s private address, or 0.0.0.0 for all interfaces) or export NANOBPM_LISTEN';
  }
  return null;
}

/** Names of the non-empty `node-<i>` engine data directories under `dataRoot`. */
export function existingNodeData(dataRoot) {
  if (!existsSync(dataRoot)) return [];
  return readdirSync(dataRoot, { withFileTypes: true })
    .filter((e) => /^node-\d+$/.test(e.name) && (!e.isDirectory() || readdirSync(join(dataRoot, e.name)).length > 0))
    .map((e) => e.name)
    .sort();
}

/** Why the certificate in `file` does not identify `host` (peers verify its SANs), or null. */
export function certHostError(file, host) {
  let cert;
  try { cert = new X509Certificate(readFileSync(file)); } catch (err) { return `cannot read the certificate ${file}: ${err.message}`; }
  const h = bareHost(host);
  const ok = isIP(h) ? cert.checkIP(h) : cert.checkHost(h, { subject: 'never' });
  return ok ? null : `the certificate ${file} is not valid for "${h}", this node's host in --nodes (its names: ${cert.subjectAltName ?? 'none'})`;
}

/** Every certificate in a PEM bundle (at least one), else throws. */
export function pemCerts(buf) {
  const blocks = String(buf).match(/-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g) ?? [];
  const certs = blocks.length ? blocks.map((b) => new X509Certificate(b)) : [new X509Certificate(buf)];
  return certs;
}

/** True when `leaf` chains, through `intermediates`, to a certificate in `roots` (signatures checked). */
export function chainsTo(leaf, intermediates, roots, now = Date.now()) {
  const signedBy = (c, issuer) => { try { return c.checkIssued(issuer) && c.verify(issuer.publicKey); } catch { return false; } };
  const valid = (c) => now >= Date.parse(c.validFrom) && now <= Date.parse(c.validTo);
  // Search every path: an intermediate can have a cross-signed twin that leads to another root.
  const unseen = new Set(intermediates);
  const queue = [leaf];
  for (const cur of queue) { // grows while it runs; each intermediate is queued at most once
    if (roots.some((r) => r.fingerprint256 === cur.fingerprint256 || (valid(r) && signedBy(cur, r)))) return true;
    for (const c of unseen) {
      if (valid(c) && signedBy(cur, c)) { unseen.delete(c); queue.push(c); }
    }
  }
  return false;
}

/**
 * Why the server could not start in `files` mode with these `{ cert, key, ca }` paths, or null.
 * Every file is read and parsed here, so that a bad one is found while the old node still runs.
 * Never quotes the content of a file.
 */
export function tlsFilesError(paths, now = Date.now()) {
  const parsed = {};
  const parse = { cert: (b) => pemCerts(b), key: (b) => createPrivateKey(b), ca: (b) => pemCerts(b) };
  for (const [name, what] of [['cert', 'certificate'], ['key', 'private key'], ['ca', 'CA certificate']]) {
    if (!paths[name]) return `cluster TLS mode "files" needs a ${what}, and none is configured`;
    try { parsed[name] = parse[name](readFileSync(paths[name])); } catch (err) { return `cannot read the ${what} ${paths[name]}: ${err.message}`; }
  }
  const [leaf, ...intermediates] = parsed.cert;
  parsed.cert = leaf;
  if (!chainsTo(leaf, intermediates, parsed.ca, now)) return `the certificate ${paths.cert} is not issued by the CA bundle ${paths.ca}, so peers that trust it could not verify this node`;
  if (!parsed.cert.checkPrivateKey(parsed.key)) return `the private key ${paths.key} does not belong to the certificate ${paths.cert}`;
  if (now < Date.parse(parsed.cert.validFrom) || now > Date.parse(parsed.cert.validTo)) return `the certificate ${paths.cert} is expired or not yet valid`;
  return null;
}
