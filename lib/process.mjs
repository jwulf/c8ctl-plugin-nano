// Process and cluster-state helpers: pid liveness, the state file, readiness and health
// probes. Moved from c8ctl-plugin.js.

import { spawnSync } from 'node:child_process';
import { chmodSync, closeSync, mkdtempSync, existsSync, lstatSync, openSync, unlinkSync, writeSync, realpathSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { X509Certificate, randomBytes } from 'node:crypto';
import { basename, dirname, isAbsolute, join, relative, resolve as resolvePath } from 'node:path';
import { HEALTH_TIMEOUT_MS, READINESS_POLL_MS, READINESS_TIMEOUT_MS, expandHome, getLogger, getStateFile, getStateHome } from './paths.mjs';
import { findBinary, readConfig, writeConfig } from './config.mjs';

// ---------------------------------------------------------------------------
// Process / state helpers
// ---------------------------------------------------------------------------

// #367 review: how long a successor stopped mid-handoff waits for its
// released predecessor to retire before exiting anyway.
export const SUPERVISOR_HANDOFF_RETIRE_WAIT_MS = 10_000;

/**
 * Poll until `pid` is no longer alive or `timeoutMs` elapses. Resolves `true`
 * when the process is gone, `false` on timeout. `isAlive`/`sleep` are seams.
 */
export async function awaitPidExit(pid, { timeoutMs = 10_000, pollMs = 50, isAlive = isPidAlive, sleep = (ms) => new Promise((r) => setTimeout(r, ms)), now = Date.now } = {}) {
  const deadline = now() + Math.max(0, timeoutMs);
  for (;;) {
    if (!isAlive(pid)) return true;
    if (now() >= deadline) return false;
    await sleep(pollMs);
  }
}

/** True if a process with `pid` is currently alive. */
export function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    // EPERM means the process exists but we can't signal it — still alive.
    return err && err.code === 'EPERM';
  }
}

/**
 * Multi-node cluster secret (issue #394). nanobpmn >= 0.16.0 refuses to start a
 * gateway in a multi-node topology without NANOBPMN_CLUSTER_SECRET. Precedence:
 * a user-exported NANOBPMN_CLUSTER_SECRET wins; otherwise a strong random
 * secret is generated once and persisted (mode 0600) beside the cluster state,
 * so stop/start/restart reuse it. Single-node clusters need none (returns the
 * exported value, or null) and never generate a file.
 */
export const CLUSTER_SECRET_ENV = 'NANOBPMN_CLUSTER_SECRET';
export function getClusterSecretFile() {
  return join(getStateHome(), 'cluster-secret');
}
export function resolveClusterSecret({ nodeCount, env = process.env, file = getClusterSecretFile(), gen = () => randomBytes(32).toString('hex') } = {}) {
  const exported = typeof env[CLUSTER_SECRET_ENV] === 'string' ? env[CLUSTER_SECRET_ENV].trim() : '';
  if (exported) return { secret: exported, source: 'env' };
  if (!(nodeCount > 1)) return { secret: null, source: 'none' };
  if (existsSync(file)) {
    try {
      const saved = readFileSync(file, 'utf-8').trim();
      if (saved) {
        try { chmodSync(file, 0o600); } catch { /* best effort */ }
        return { secret: saved, source: 'persisted' };
      }
    } catch { /* fall through and regenerate */ }
  }
  const secret = gen();
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, `${secret}\n`, { mode: 0o600 });
  try { chmodSync(file, 0o600); } catch { /* best effort */ }
  return { secret, source: 'generated' };
}

/**
 * Cluster transport TLS (issue #426, nanobpmn >= 0.19.0 / nano-bpm#2575).
 *
 * The server has three modes for the `/cluster` channel: `auto` (its default
 * with peers: a CA derived from the shared cluster secret, in-memory node
 * certificates), `files` (an operator CA + per-node PEM files) and `off`
 * (plaintext, for trusted networks / mixed-version rolls). `c8 nano tls
 * init|issue` wraps the bundled server's `cluster-tls init|issue` and keeps
 * the material under `<stateHome>/cluster-tls` (or `nano tls init --dir`, which
 * is remembered in config.json as `clusterTlsDir`):
 *
 *   <dir>/ca/ca.pem, ca-key.pem                    (cluster-tls init)
 *   <dir>/nodes/<node>/<node>.pem, <node>-key.pem  (cluster-tls issue)
 *
 * Local node `i` uses the files of node name `node-<i>`.
 */
export const CLUSTER_TLS_ENV = 'NANOBPMN_CLUSTER_TLS';
export const CLUSTER_TLS_CERT_ENV = 'NANOBPMN_CLUSTER_TLS_CERT';
export const CLUSTER_TLS_KEY_ENV = 'NANOBPMN_CLUSTER_TLS_KEY';
export const CLUSTER_TLS_CA_ENV = 'NANOBPMN_CLUSTER_TLS_CA';
export const CLUSTER_TLS_MODES = ['auto', 'files', 'off'];
export const CLUSTER_TLS_FILE_ENVS = [CLUSTER_TLS_CERT_ENV, CLUSTER_TLS_KEY_ENV, CLUSTER_TLS_CA_ENV];
/** Default SANs for a local node certificate: peers dial 127.0.0.1. */
export const CLUSTER_TLS_DEFAULT_SANS = '127.0.0.1,localhost';
export const CLUSTER_TLS_NODE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/;

/** The cluster TLS material dir: explicit > config `clusterTlsDir` > `<stateHome>/cluster-tls`. */
export function getClusterTlsDir(explicit = null, cfg = null) {
  const raw = explicit || (cfg ?? safeReadConfig()).clusterTlsDir;
  const pick = typeof raw === 'string' ? raw.trim() : raw;
  if (pick) {
    const p = expandHome(String(pick));
    return isAbsolute(p) ? p : resolvePath(process.cwd(), p);
  }
  return join(getStateHome(), 'cluster-tls');
}

export function safeReadConfig() {
  try { return readConfig() ?? {}; } catch { return {}; }
}

/** Name of local node `id`'s certificate (`node-<id>`). */
export function clusterTlsNodeName(id) {
  return `node-${id}`;
}

/** Paths of the CA and a node's certificate/key under `dir`. */
export function clusterTlsPaths(dir, node = null) {
  const caDir = join(dir, 'ca');
  const out = { caDir, ca: join(caDir, 'ca.pem'), caKey: join(caDir, 'ca-key.pem') };
  if (node) {
    out.nodeDir = join(dir, 'nodes', node);
    out.cert = join(out.nodeDir, `${node}.pem`);
    out.key = join(out.nodeDir, `${node}-key.pem`);
  }
  return out;
}

/** Validate a `--cluster-tls` value; returns the normalized mode or undefined. */
export function parseClusterTlsMode(value) {
  if (value === undefined || value === null || value === '' || value === true) return undefined;
  const v = String(value).trim().toLowerCase();
  if (!CLUSTER_TLS_MODES.includes(v)) {
    throw new Error(`--cluster-tls must be one of ${CLUSTER_TLS_MODES.join('|')} (got "${value}")`);
  }
  return v;
}

/**
 * Decide the cluster TLS mode for a local cluster and the per-node env.
 * Precedence: `--cluster-tls` > exported NANOBPMN_CLUSTER_TLS > exported
 * NANOBPMN_CLUSTER_TLS_* files (`files`) > plugin files present for every node
 * (`files`) > `auto` (server default; nothing beyond the cluster secret).
 *
 * `nodeIds` limits the certificate check to the nodes this host runs (default: all of them).
 * Returns `{ mode, source, scheme, nodeEnv(id), error }`. `mode` is null for a
 * single node (no cluster channel). `nodeEnv(id)` is an env PATCH: keys with
 * value `undefined` must be deleted from the node env. `scheme` is the
 * NANOBPMN_NODES URL scheme (`https` in files mode, which refuses plaintext peers).
 */
export function resolveClusterTls({ flag, nodeCount, nodeIds = null, env = process.env, dir = getClusterTlsDir(), exists = existsSync, cwd = process.cwd() } = {}) {
  const none = { mode: null, source: 'single-node', scheme: 'http', nodeEnv: () => ({}), error: null, dir };
  if (!(nodeCount > 1)) return none;
  const fail = (error) => ({ ...none, mode: undefined, source: null, error });
  let requested;
  let source;
  try {
    requested = parseClusterTlsMode(flag);
  } catch (err) {
    return fail(err.message);
  }
  if (requested) source = 'flag';
  else {
    const exported = typeof env[CLUSTER_TLS_ENV] === 'string' ? env[CLUSTER_TLS_ENV].trim().toLowerCase() : '';
    if (exported) {
      if (!CLUSTER_TLS_MODES.includes(exported)) return fail(`exported ${CLUSTER_TLS_ENV}="${env[CLUSTER_TLS_ENV]}" is not one of ${CLUSTER_TLS_MODES.join('|')}`);
      requested = exported;
      source = 'env';
    }
  }
  const setFileEnvs = CLUSTER_TLS_FILE_ENVS.filter((k) => typeof env[k] === 'string' && env[k].trim());
  const exportedFiles = setFileEnvs.length === CLUSTER_TLS_FILE_ENVS.length;
  if (setFileEnvs.length > 0 && !exportedFiles && requested !== 'off' && requested !== 'auto') {
    const unset = CLUSTER_TLS_FILE_ENVS.filter((k) => !setFileEnvs.includes(k));
    return fail(`cluster TLS: ${setFileEnvs.join(', ')} exported but ${unset.join(', ')} not; export all of ${CLUSTER_TLS_FILE_ENVS.join(', ')} or none`);
  }
  const nodeFiles = (id) => {
    const p = clusterTlsPaths(dir, clusterTlsNodeName(id));
    return { [CLUSTER_TLS_CERT_ENV]: p.cert, [CLUSTER_TLS_KEY_ENV]: p.key, [CLUSTER_TLS_CA_ENV]: p.ca };
  };
  const ids = nodeIds ?? Array.from({ length: nodeCount }, (_, i) => i);
  const missingFor = (id) => Object.values(nodeFiles(id)).filter((f) => !exists(f));
  const pluginFilesComplete = ids.every((id) => missingFor(id).length === 0);
  const exportedPaths = {
    cert: env[CLUSTER_TLS_CERT_ENV]?.trim() ? resolvePath(cwd, env[CLUSTER_TLS_CERT_ENV].trim()) : null,
    key: env[CLUSTER_TLS_KEY_ENV]?.trim() ? resolvePath(cwd, env[CLUSTER_TLS_KEY_ENV].trim()) : null,
    ca: env[CLUSTER_TLS_CA_ENV]?.trim() ? resolvePath(cwd, env[CLUSTER_TLS_CA_ENV].trim()) : null,
  };
  const envFilesResult = (setMode) => ({
    ...none, mode: 'files', source: 'env-files', scheme: 'https', exported: exportedPaths,
    nodeEnv: () => (setMode ? { [CLUSTER_TLS_ENV]: 'files' } : {}),
  });
  const clearFiles = { [CLUSTER_TLS_CERT_ENV]: undefined, [CLUSTER_TLS_KEY_ENV]: undefined, [CLUSTER_TLS_CA_ENV]: undefined };

  if (requested === 'off' || requested === 'auto') {
    return { ...none, mode: requested, source, nodeEnv: () => ({ [CLUSTER_TLS_ENV]: requested, ...clearFiles }) };
  }
  if (!requested) {
    if (exportedFiles) {
      // The user's own exported files: passed through unchanged to every node.
      return envFilesResult(false);
    }
    if (pluginFilesComplete) {
      return { ...none, mode: 'files', source: 'tls-dir', scheme: 'https', nodeEnv: (id) => ({ [CLUSTER_TLS_ENV]: 'files', ...nodeFiles(id) }) };
    }
    // auto is the server default: nothing to set beyond the cluster secret.
    return { ...none, mode: 'auto', source: 'default', nodeEnv: () => ({}) };
  }
  // requested === 'files': the user's exported material wins over plugin files
  // (never silently substitute another identity/CA), and the files mode is set
  // explicitly so the flag overrides an inherited auto/off.
  if (exportedFiles) return envFilesResult(true);
  if (pluginFilesComplete) {
    return { ...none, mode: 'files', source, scheme: 'https', nodeEnv: (id) => ({ [CLUSTER_TLS_ENV]: 'files', ...nodeFiles(id) }) };
  }
  const missing = ids.flatMap((id) => missingFor(id));
  const hint = !exists(clusterTlsPaths(dir).ca)
    ? `run "c8ctl nano tls init" and then "c8ctl nano tls issue --node node-<i>" for each node`
    : `run "c8ctl nano tls issue --node node-<i>" for each missing node`;
  return fail(`cluster TLS mode "files" needs a certificate for every node under ${dir}; missing:\n  ${missing.join('\n  ')}\n${hint}`);
}

/**
 * Read the effective `[cluster.mtls]` mode (`mode`, or `enabled = true` → files)
 * from the server TOML named by NANOBPM_CONFIG. The bundled server prefers that setting over the env, so a
 * conflicting value would silently override the mode the plugin resolved.
 * Returns `{ file, mode }` (mode null when absent) or `{ file, error }`; `security: true` when the
 * file has any `security` key (authentication settings, which the plugin does not interpret).
 */
export function readConfigClusterTlsMode({ env = process.env, read = readFileSync, cwd = process.cwd() } = {}) {
  // Only NANOBPM_CONFIG names the TOML security config; NANOBPMN_CONFIG is the
  // server's YAML runtime config and must not be parsed as TOML.
  const raw = (env.NANOBPM_CONFIG ?? '').trim();
  if (!raw) return { file: null, mode: null };
  const file = resolvePath(cwd, raw);
  let text;
  try { text = String(read(file, 'utf8')); } catch (err) { return { file, error: err?.message || String(err) }; }
  let parsed;
  try { parsed = parseTomlMtlsMode(text); } catch (err) { return { file, mode: null, ambiguous: err?.message || String(err) }; }
  // The server takes `[cluster.mtls] cert/key/ca` over the NANOBPMN_CLUSTER_TLS_* env
  // whenever the section selects files mode (`mode = "files"` or `enabled = true`)
  // and names any path; record them so `nano status` reads the certificate in use.
  const p = parsed.paths;
  const pathsApply = parsed.mode === 'files' && (parsed.explicitFiles) && (p.cert || p.key || p.ca);
  const paths = pathsApply
    ? { cert: p.cert ? resolvePath(cwd, p.cert) : null, key: p.key ? resolvePath(cwd, p.key) : null, ca: p.ca ? resolvePath(cwd, p.ca) : null }
    : null;
  return { file, mode: parsed.mode, ...(paths ? { paths } : {}), ...(parsed.security ? {
    security: true,
    staticTokens: parsed.staticTokens,
    securityFiles: parsed.securityFiles.map((f) => resolvePath(cwd, f)),
  } : {}) };
}

// Minimal structural TOML reader for `cluster.mtls.mode`: quoted/bare dotted keys,
// [table] / [[array]] headers, inline tables, and comments (with or without leading
// whitespace, never inside strings). Anything it cannot read that touches the
// cluster.mtls path throws, so the caller fails CLOSED instead of guessing "absent".
export const TOML_TARGET = ['cluster', 'mtls', 'mode'];
export function parseTomlMtlsMode(text) {
  let pos = text.charCodeAt(0) === 0xfeff ? 1 : 0; // tolerate a leading UTF-8 BOM
  let mode = null;
  let enabled = false;
  let security = false;
  let staticTokens = false;
  const securityFiles = [];
  const paths = {};
  let table = [];
  const ws = () => { while (pos < text.length && (text[pos] === ' ' || text[pos] === '\t')) pos++; };
  const err = (m) => { throw new Error(`unsupported TOML near offset ${pos}: ${m}`); };
  const relevant = (path) => {
    const n = Math.min(path.length, TOML_TARGET.length);
    for (let i = 0; i < n; i++) if (path[i] !== TOML_TARGET[i]) return false;
    return true;
  };
  const str = (allowMulti = false) => {
    const q = text[pos];
    let multi = false;
    if (text.startsWith(q.repeat(3), pos)) {
      if (!allowMulti) err('multi-line string');
      pos += 3;
      multi = true;
      // A newline right after the opening delimiter is not part of the value.
      if (text[pos] === '\n') pos++;
      else if (text.startsWith('\r\n', pos)) pos += 2;
    } else pos++;
    let out = '';
    while (pos < text.length && !(multi ? text.startsWith(q.repeat(3), pos) : text[pos] === q)) {
      if (!multi && text[pos] === '\n') err('unterminated string');
      if (q === '"' && text[pos] === '\\') {
        // A backslash at the end of a line joins it with the next text.
        const joined = multi && /^\\[ \t]*\r?\n[ \t\r\n]*/.exec(text.slice(pos));
        if (joined) { pos += joined[0].length; continue; }
        const e = text[pos + 1];
        const simple = { b: '\b', t: '\t', n: '\n', f: '\f', r: '\r', e: '\x1b', '"': '"', '\\': '\\' };
        if (e in simple) { out += simple[e]; pos += 2; continue; }
        const len = e === 'u' ? 4 : e === 'U' ? 8 : e === 'x' ? 2 : 0;
        const hex = len ? text.slice(pos + 2, pos + 2 + len) : '';
        if (!len || !new RegExp(`^[0-9A-Fa-f]{${len}}$`).test(hex)) err('bad string escape');
        const cp = parseInt(hex, 16);
        if (cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) err('bad unicode escape');
        out += String.fromCodePoint(cp);
        pos += 2 + len;
        continue;
      }
      out += text[pos++];
    }
    if (text[pos] !== q) err('unterminated string');
    pos += multi ? 3 : 1;
    // Up to two quotes may precede the closing delimiter; they belong to the value.
    for (let i = 0; multi && i < 2 && text[pos] === q; i++) { out += q; pos++; }
    return out;
  };
  const keyPart = () => {
    ws();
    if (text[pos] === '"' || text[pos] === "'") return str();
    const m = /^[A-Za-z0-9_-]+/.exec(text.slice(pos));
    if (!m) err('bad key');
    pos += m[0].length;
    return m[0];
  };
  const key = () => {
    const parts = [keyPart()];
    for (;;) { ws(); if (text[pos] !== '.') break; pos++; parts.push(keyPart()); }
    return parts;
  };
  const skipLineEnd = () => {
    ws();
    if (text[pos] === '#') while (pos < text.length && text[pos] !== '\n') pos++;
    if (text[pos] === '\r') pos++;
    if (pos < text.length && text[pos] !== '\n') err('trailing content');
    pos++;
  };
  // Returns a string for scalars, an object for inline tables; `track` = path is relevant.
  const value = (path) => {
    ws();
    const c = text[pos];
    // Quoted scalars come back boxed (String object) so a boolean check can tell
    // `enabled = "true"` (a TOML string the server rejects) from a bare `true`.
    if (c === '"' || c === "'") return new String(str(!relevant(path)));
    if (c === '{') {
      pos++;
      ws();
      if (text[pos] === '}') { pos++; return {}; }
      for (;;) {
        const k = key();
        ws(); if (text[pos] !== '=') err('expected ='); pos++;
        assign(path.concat(k), value(path.concat(k)));
        ws();
        if (text[pos] === ',') { pos++; continue; }
        if (text[pos] === '}') { pos++; return {}; }
        err('bad inline table');
      }
    }
    if (c === '[') {
      if (relevant(path)) err('array on cluster.mtls path');
      // Skip an array that cannot affect the target (track nesting + strings).
      let depth = 0;
      while (pos < text.length) {
        const ch = text[pos];
        if (ch === '"' || ch === "'") { str(true); continue; }
        if (ch === '#') { while (pos < text.length && text[pos] !== '\n') pos++; continue; }
        if (ch === '[') depth++;
        if (ch === ']' && --depth === 0) { pos++; return null; }
        pos++;
      }
      err('unterminated array');
    }
    const m = /^[^\s,}#]+/.exec(text.slice(pos));
    if (!m) err('bad value');
    pos += m[0].length;
    return m[0];
  };
  function assign(path, v) {
    // Authentication files the server must read at startup (`[security.basic] file`, …), named
    // exactly as written: the server does not trim them.
    if (path[0] === 'security' && path.length >= 2 && path[path.length - 1] === 'file' && v instanceof String && String(v).trim()) {
      securityFiles.push(String(v));
      // Only a file replaces the exported API token; the table alone does not.
      if (path.length === 3 && /^static[-_]tokens$/.test(path[1])) staticTokens = true;
    }
    if (path.length === TOML_TARGET.length && relevant(path)) {
      if (!(v instanceof String)) err('cluster.mtls.mode is not a string');
      mode = String(v).trim().toLowerCase();
    }
    if (path.length === 3 && path[0] === 'cluster' && path[1] === 'mtls' && ['cert', 'key', 'ca'].includes(path[2])) {
      if (!(v instanceof String)) err(`cluster.mtls.${path[2]} is not a string`);
      const t = String(v).trim();
      if (t) paths[path[2]] = t;
    }
    if (path.length === 3 && path[0] === 'cluster' && path[1] === 'mtls' && path[2] === 'enabled') {
      if (typeof v === 'string' && v === 'true') enabled = true;
      else if (!(typeof v === 'string' && v === 'false')) err('cluster.mtls.enabled is not a boolean');
    }
  }
  while (pos < text.length) {
    ws();
    const c = text[pos];
    if (c === '\n' || c === '\r' || c === '#') { skipLineEnd(); continue; }
    if (c === '[') {
      const arr = text[pos + 1] === '[';
      pos += arr ? 2 : 1;
      const k = key();
      ws();
      if (text[pos] !== ']' || (arr && text[pos + 1] !== ']')) err('bad table header');
      pos += arr ? 2 : 1;
      if (arr && relevant(k)) err('array of tables on cluster.mtls path');
      if (k[0] === 'security') security = true;
      table = k;
      skipLineEnd();
      continue;
    }
    const k = table.concat(key());
    if (k[0] === 'security') security = true;
    ws(); if (text[pos] !== '=') err('expected ='); pos++;
    assign(k, value(k));
    skipLineEnd();
  }
  // The server treats `enabled = true` as mode "files" and refuses it next to auto/off.
  if (enabled) {
    if (mode && mode !== 'files') err(`cluster.mtls.enabled = true conflicts with mode "${mode}"`);
    return { mode: 'files', explicitFiles: true, paths, ...(security ? { security, securityFiles, staticTokens } : {}) };
  }
  return { mode, explicitFiles: mode === 'files', paths, ...(security ? { security, securityFiles, staticTokens } : {}) };
}

/**
 * The certificate files the server actually loads for local node `id`, with the
 * server's startup precedence: `[cluster.mtls] cert/key/ca` from the TOML (when it
 * selects files mode) > exported NANOBPMN_CLUSTER_TLS_CERT/KEY/CA > plugin files.
 * `tls` is a `resolveClusterTls()` result or the recorded state; `cfg` a
 * `readConfigClusterTlsMode()` result (or the recorded `tls.toml`).
 * Returns `{ source, cert, key, ca }` or null outside files mode.
 */
export function effectiveClusterTlsPaths(tls, id, cfg = tls?.toml ?? null) {
  if (tls?.mode !== 'files') return null;
  if (cfg?.paths) return { source: 'toml', file: cfg.file ?? null, ...cfg.paths };
  if (tls.source === 'env-files' || !tls.dir) {
    const ex = tls.exported || {};
    return { source: 'env-files', cert: ex.cert ?? null, key: ex.key ?? null, ca: ex.ca ?? null };
  }
  const p = clusterTlsPaths(tls.dir, clusterTlsNodeName(id));
  return { source: 'tls-dir', cert: p.cert, key: p.key, ca: p.ca };
}

/** Fail when the server TOML pins a cluster mTLS mode that differs from `mode`. */
export function clusterTlsConfigConflict(mode, cfg) {
  if (!mode || !cfg?.file) return null;
  if (cfg.error) return null;
  if (cfg.ambiguous) {
    return `cluster TLS: cannot verify [cluster.mtls].mode in ${cfg.file} (${cfg.ambiguous}); the server prefers that setting over the resolved mode "${mode}", so refusing to start — simplify the TOML or set it to "${mode}"`;
  }
  if (cfg.mode && cfg.mode !== mode) {
    return `cluster TLS: ${cfg.file} sets [cluster.mtls].mode = "${cfg.mode}", which the server prefers over the resolved mode "${mode}"; remove it or pass --cluster-tls ${cfg.mode}`;
  }
  return null;
}

/** Apply a `resolveClusterTls().nodeEnv(id)` patch to a node env (undefined deletes). */
export function applyEnvPatch(env, patch) {
  for (const [k, v] of Object.entries(patch || {})) {
    if (v === undefined) delete env[k];
    else env[k] = v;
  }
  return env;
}

/** Expiry of a PEM certificate file: `{ validTo: Date, daysLeft }`, or `{ error }`. */
export function readCertExpiry(file, { now = Date.now(), read = readFileSync } = {}) {
  try {
    const cert = new X509Certificate(read(file));
    const validTo = new Date(cert.validTo);
    if (Number.isNaN(validTo.getTime())) return { error: `unparseable expiry "${cert.validTo}"` };
    return { validTo, daysLeft: Math.floor((validTo.getTime() - now) / 86_400_000) };
  } catch (err) {
    return { error: err?.code === 'ENOENT' ? 'missing' : (err?.message || String(err)) };
  }
}

/** One-line `validTo (N days left)` / `EXPIRED` / error rendering of a cert expiry. */
export function formatCertExpiry(exp) {
  if (!exp || exp.error) return `unknown (${exp?.error ?? 'no certificate'})`;
  const when = exp.validTo.toISOString();
  if (exp.daysLeft < 0) return `${when} (EXPIRED)`;
  return `${when} (${exp.daysLeft} day(s) left${exp.daysLeft < 30 ? ' — re-issue soon' : ''})`;
}

/**
 * Restrict generated TLS material: files 0600, dirs 0700 (best effort, non-Windows).
 * Only the MANAGED subtrees (`ca/`, `nodes/`) are touched, so `tls init --dir .`
 * never rewrites unrelated files' modes. The root itself is tightened to 0700 only
 * when it holds nothing but managed entries (a dedicated TLS dir).
 */
/** Tighten a single output dir (files 0600, dirs 0700), best effort. */
function lockDownDir(d) {
  if (process.platform === 'win32' || !existsSync(d)) return;
  try { chmodSync(d, 0o700); } catch { /* best effort */ }
  for (const e of readdirSync(d, { withFileTypes: true })) {
    const p = join(d, e.name);
    if (e.isDirectory()) lockDownDir(p);
    else if (e.isFile()) { try { chmodSync(p, 0o600); } catch { /* best effort */ } }
  }
}

export const CLUSTER_TLS_MANAGED_ENTRIES = ['ca', 'nodes', 'clients'];
export function lockDownTlsDir(dir) {
  if (process.platform === 'win32' || !existsSync(dir)) return;
  const walk = (d) => {
    try { chmodSync(d, 0o700); } catch { /* best effort */ }
    for (const entry of readdirSync(d, { withFileTypes: true })) {
      const p = join(d, entry.name);
      if (entry.isDirectory()) walk(p);
      else if (entry.isFile()) { try { chmodSync(p, 0o600); } catch { /* best effort */ } }
    }
  };
  let entries;
  try { entries = readdirSync(dir, { withFileTypes: true }); } catch { return; }
  for (const e of entries) {
    if (CLUSTER_TLS_MANAGED_ENTRIES.includes(e.name) && e.isDirectory()) walk(join(dir, e.name));
  }
  if (entries.every((e) => CLUSTER_TLS_MANAGED_ENTRIES.includes(e.name))) {
    try { chmodSync(dir, 0o700); } catch { /* best effort */ }
  }
}

/**
 * Build the bundled server's `cluster-tls` argv for `nano tls init|issue`.
 * Throws on bad input. Pure (paths only), so it is unit-tested.
 */
export function buildClusterTlsArgs(action, { dir, node, san, days, name, alg, out } = {}) {
  if (typeof node === 'string') node = node.trim();
  if (action === 'issue-client') return buildClusterTlsClientArgs({ dir, name, san, days, alg, out });
  const p = clusterTlsPaths(dir, action === 'issue' ? node : null);
  if (action === 'init') return { args: ['cluster-tls', 'init', '--out', p.caDir], outDir: p.caDir };
  if (action !== 'issue') throw new Error(`unknown tls subcommand "${action}" (expected init|issue|issue-client)`);
  if (!node || typeof node !== 'string') throw new Error('tls issue needs --node <name> (local node i uses node-<i>)');
  if (!CLUSTER_TLS_NODE_NAME_RE.test(node)) throw new Error(`invalid --node "${node}" (letters, digits, . _ -)`);
  const sans = (san === undefined || san === null || san === '' ? CLUSTER_TLS_DEFAULT_SANS : String(san))
    .split(',').map((s) => s.trim()).filter(Boolean);
  if (!sans.length) throw new Error('tls issue needs at least one --san <dns-or-ip>');
  const args = ['cluster-tls', 'issue', '--ca', p.caDir, '--node', node, '--san', sans.join(',')];
  if (days !== undefined && days !== null && days !== '') {
    const d = Number(days);
    if (!Number.isInteger(d) || d < 1 || d > 3650) throw new Error('--days must be a whole number between 1 and 3650');
    args.push('--days', String(d));
  }
  args.push('--out', p.nodeDir);
  return { args, outDir: p.nodeDir, paths: p };
}

/** Paths of a worker client certificate issued by `nano tls issue-client` (issue #552). */
export function clusterTlsClientPaths(dir, name, out = null) {
  const clientDir = out ? resolvePath(String(out)) : join(dir, 'clients', name);
  return { clientDir, cert: join(clientDir, `${name}.pem`), key: join(clientDir, `${name}-key.pem`) };
}

/** Resolve symlinks of `p`'s deepest existing ancestor so aliases compare equal. */
export function realPathOf(p) {
  let cur = resolvePath(String(p));
  const rest = [];
  for (;;) {
    try { return join(realpathSync(cur), ...rest); } catch {}
    const parent = dirname(cur);
    if (parent === cur) return resolvePath(String(p));
    rest.unshift(cur.slice(parent.length).replace(/^[\\/]+/, ''));
    cur = parent;
  }
}

function isInside(parent, child) {
  const rel = relative(parent, child);
  return !rel.startsWith('..') && !isAbsolute(rel);
}

function validDays(days) {
  if (days === undefined || days === null || days === '') return null;
  const d = Number(days);
  if (!Number.isInteger(d) || d < 1 || d > 3650) throw new Error('--days must be a whole number between 1 and 3650');
  return String(d);
}

/**
 * argv for the server's `cluster-tls issue-client --ca <dir> --name <client>
 * [--san ..] [--days N] [--alg ..] --out <dir>` (nano-bpm#2631). SANs and the
 * algorithm are optional: the server's defaults apply when they are omitted.
 */
export function buildClusterTlsClientArgs({ dir, name, san, days, alg, out } = {}) {
  if (typeof name === 'string') name = name.trim();
  if (!name || typeof name !== 'string') throw new Error('tls issue-client needs --name <client>');
  if (!CLUSTER_TLS_NODE_NAME_RE.test(name)) throw new Error(`invalid --name "${name}" (letters, digits, . _ -)`);
  const p = { ...clusterTlsPaths(dir), ...clusterTlsClientPaths(dir, name, out) };
  {
    // Compare resolved paths for EVERY destination (default or --out): a symlinked
    // directory (or ancestor) must not alias the CA/node dirs.
    const real = realPathOf(p.clientDir);
    if (isInside(realPathOf(p.caDir), real) || isInside(resolvePath(p.caDir), p.clientDir)) throw new Error(`client output directory must not be inside the cluster CA directory ${p.caDir}`);
    const nodes = join(dir, 'nodes');
    if (isInside(realPathOf(nodes), real) || isInside(resolvePath(nodes), p.clientDir)) throw new Error('client output directory must not be inside the node certificate directory');
    if (!out) {
      // The default destination is replaced as a whole directory: it must not
      // contain (even via a symlinked clients/ dir) the CA or node material.
      for (const prot of [p.caDir, nodes]) {
        if (isInside(real, realPathOf(prot)) || isInside(resolvePath(p.clientDir), resolvePath(prot))) {
          throw new Error(`client output directory ${p.clientDir} must not contain the cluster CA or node certificate directories`);
        }
      }
    } else {
      // A shared --out holds several clients: <a>-key.pem (client a's key) is
      // also the certificate filename of client "<a>-key". Refuse to overwrite
      // a file that belongs to another client.
      // Compare case-insensitively: on a case-insensitive filesystem
      // WORKER-KEY.pem and WORKER-key.pem are the same file.
      let existing = [];
      try { existing = readdirSync(p.clientDir).map((f) => f.toLowerCase()); } catch { /* not created yet */ }
      const has = (f) => existing.includes(f.toLowerCase());
      const m = /^(.+)-key$/i.exec(name);
      if (m && has(`${m[1]}.pem`)) throw new Error(`--name "${name}" would overwrite the private key of client "${m[1]}" in ${p.clientDir}`);
      if (has(`${name}-key-key.pem`)) throw new Error(`--name "${name}" would overwrite the certificate of client "${name}-key" in ${p.clientDir}`);
    }
  }
  const args = ['cluster-tls', 'issue-client', '--ca', p.caDir, '--name', name];
  if (san !== undefined && san !== null && san !== '') {
    const sans = String(san).split(',').map((s) => s.trim()).filter(Boolean);
    if (!sans.length) throw new Error('--san needs at least one DNS name or IP');
    args.push('--san', sans.join(','));
  }
  const d = validDays(days);
  if (d) args.push('--days', d);
  if (alg !== undefined && alg !== null && alg !== '') {
    const a = String(alg).trim();
    if (!/^[A-Za-z0-9_-]+$/.test(a)) throw new Error(`invalid --alg "${alg}"`);
    args.push('--alg', a);
  }
  args.push('--out', p.clientDir);
  return { args, outDir: p.clientDir, paths: p };
}

const sleepSync = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);

function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; }
}

/**
 * Cross-process lock on an issuance destination (canonical path), held from
 * collision validation through installation of the issued files, so concurrent
 * issuances into one shared --out cannot interleave their renames or both pass
 * validation and overwrite the same file. A lock left by a dead pid is broken.
 * Returns a release function.
 */
export function acquireTlsOutLock(outDir, { timeoutMs = 60000, pollMs = 50, write = writeSync } = {}) {
  const parent = realPathOf(dirname(outDir));
  mkdirSync(parent, { recursive: true });
  const real = realPathOf(outDir);
  const lockPath = join(dirname(real), `.${basename(real) || 'out'}.nano-issue.lock`);
  const deadline = Date.now() + timeoutMs;
  const token = `${process.pid}:${randomBytes(8).toString('hex')}`;
  const readOwner = () => { try { return readFileSync(lockPath, 'utf-8'); } catch { return null; } };
  for (;;) {
    try {
      const fd = openSync(lockPath, 'wx', 0o600);
      try {
        try { write(fd, token); } finally { closeSync(fd); }
      } catch (err) {
        // An empty/partial lock has no parsable owner and could never be
        // reclaimed: remove the lock we just created before failing.
        try { unlinkSync(lockPath); } catch { /* gone */ }
        throw err;
      }
      // Release only a lock we still own: never unlink a successor's lock.
      return () => { if (readOwner() === token) { try { unlinkSync(lockPath); } catch { /* already gone */ } } };
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      const seen = readOwner();
      const owner = seen === null ? NaN : Number.parseInt(seen, 10);
      if (Number.isInteger(owner) && !pidAlive(owner) && breakStaleTlsLock(lockPath, seen)) continue;
      if (Date.now() > deadline) throw new Error(`another certificate issuance holds ${lockPath}; retry when it finishes`);
      sleepSync(pollMs);
    }
  }
}

/**
 * Break a dead owner's lock under a short-lived breaker lock, and only if the
 * lock still holds the content we saw: a second waiter that read the same dead
 * owner cannot delete the live replacement lock the first waiter created.
 */
export function breakStaleTlsLock(lockPath, seen, { breakerStaleMs = 10000 } = {}) {
  const breaker = `${lockPath}.break`;
  let fd;
  try { fd = openSync(breaker, 'wx', 0o600); } catch (e) {
    if (e.code !== 'EEXIST') throw e;
    try { if (Date.now() - statSync(breaker).mtimeMs > breakerStaleMs) unlinkSync(breaker); } catch { /* raced */ }
    return false;
  }
  closeSync(fd);
  try {
    let now = null;
    try { now = readFileSync(lockPath, 'utf-8'); } catch { return true; }
    if (now !== seen) return true;
    try { unlinkSync(lockPath); } catch { /* raced */ }
    return true;
  } finally {
    try { unlinkSync(breaker); } catch { /* gone */ }
  }
}

/**
 * Install every file of `staging` into `outDir` all-or-nothing: each
 * destination is validated (absent or a regular file) before anything is
 * replaced, existing files are moved aside, and on any failure the earlier
 * replacements are undone and the originals restored, so a failed issuance
 * never destroys existing credentials. `rename` is a test seam.
 */
export function installStagedTlsFiles(staging, outDir, { rename = renameSync } = {}) {
  const files = readdirSync(staging);
  for (const f of files) {
    const dest = join(outDir, f);
    let st = null;
    try { st = lstatSync(dest); } catch (e) { if (e?.code !== 'ENOENT') throw e; }
    if (st && !st.isFile()) throw new Error(`refusing to install ${dest}: it exists and is not a regular file`);
  }
  // Backups live in a private directory this invocation created exclusively,
  // so they can never collide with (or delete) another client's files.
  const backupDir = files.length ? mkdtempSync(join(outDir, '.nano-issue-bak-')) : null;
  const done = []; // { dest, backup|null }
  try {
    for (const f of files) {
      const dest = join(outDir, f);
      const backup = existsSync(dest) ? join(backupDir, f) : null;
      if (backup) rename(dest, backup);
      const entry = { dest, backup, installed: false };
      done.push(entry);
      rename(join(staging, f), dest);
      entry.installed = true;
    }
  } catch (err) {
    let restored = true;
    for (const { dest, backup, installed } of done.reverse()) {
      try { if (installed) unlinkSync(dest); } catch { /* best effort */ }
      try { if (backup) rename(backup, dest); } catch { restored = false; }
    }
    // Keep the backups if any could not be restored, so nothing is lost.
    if (restored && backupDir) rmSync(backupDir, { recursive: true, force: true });
    throw err;
  }
  if (backupDir) rmSync(backupDir, { recursive: true, force: true });
}

/** Swap `staging` in for `outDir`, restoring the old directory if the swap fails. */
export function installStagedTlsDir(staging, outDir, { rename = renameSync } = {}) {
  // The backup goes into a private, exclusively created sibling directory:
  // never a predictable path that may belong to someone else.
  const backupParent = existsSync(outDir) ? mkdtempSync(join(dirname(outDir), `.${basename(outDir)}.nano-bak-`)) : null;
  const backup = backupParent ? join(backupParent, 'old') : null;
  if (backup) rename(outDir, backup);
  try {
    rename(staging, outDir);
  } catch (err) {
    let restored = true;
    if (backup) { try { rename(backup, outDir); } catch { restored = false; } }
    if (backupParent && restored) rmSync(backupParent, { recursive: true, force: true });
    rmSync(staging, { recursive: true, force: true });
    throw err;
  }
  if (backupParent) rmSync(backupParent, { recursive: true, force: true });
}

/** `c8ctl nano tls init|issue|status` (issue #426). `run` is a spawnSync seam. */
export async function tlsCommand(req, flags, { run = spawnSync, binary = null, cfgWrite = null } = {}) {
  const logger = getLogger();
  const action = req.positional[0];
  if (!action || !['init', 'issue', 'issue-client', 'status'].includes(action)) {
    console.log('Usage:');
    console.log('  c8ctl nano tls init [--dir <dir>]');
    console.log(`  c8ctl nano tls issue --node <name> [--san <dns-or-ip>[,...]] [--days <n>] [--dir <dir>]   (default --san ${CLUSTER_TLS_DEFAULT_SANS})`);
    console.log('  c8ctl nano tls issue-client --name <client> [--san <dns-or-ip>[,...]] [--days <n>] [--alg <alg>] [--out <dir>] [--dir <dir>]');
    console.log('  c8ctl nano tls status [--dir <dir>]');
    console.log('Local node i uses the certificate issued for --node node-<i>.');
    return;
  }
  const dir = getClusterTlsDir(flags?.dir);
  if (action === 'status') {
    printClusterTlsMaterial(dir);
    return;
  }
  const issuing = action === 'issue' || action === 'issue-client';
  const buildOpts = { dir, node: flags?.node, san: flags?.san, days: flags?.days, name: flags?.name, alg: flags?.alg, out: flags?.out };
  const first = buildClusterTlsArgs(action, buildOpts);
  if (!issuing) return tlsCommandLocked(action, dir, flags, first, { run, binary, cfgWrite, req, logger });
  const release = acquireTlsOutLock(first.outDir);
  try {
    // Re-validate under the lock: collision checks must see files a concurrent
    // issuance installed while we waited.
    return tlsCommandLocked(action, dir, flags, buildClusterTlsArgs(action, buildOpts), { run, binary, cfgWrite, req, logger });
  } finally {
    release();
  }
}

function tlsCommandLocked(action, dir, flags, { args, outDir, paths }, { run, binary, cfgWrite, req, logger }) {
  const issuing = action === 'issue' || action === 'issue-client';
  if (issuing && !existsSync(clusterTlsPaths(dir).ca)) {
    throw new Error(`no cluster CA under ${dir} — run "c8ctl nano tls init${flags?.dir ? ` --dir ${flags.dir}` : ''}" first`);
  }
  const bin = binary ?? findBinary(req);
  mkdirSync(dirname(outDir), { recursive: true });
  lockDownTlsDir(dir);
  // The server never overwrites; re-issuing (renewal) writes to a staging dir
  // and swaps it in only on success, so a failed renewal keeps the old cert.
  // Staging is a fresh subdirectory of a private, exclusively created temp
  // dir beside the destination (same filesystem for the rename); only paths
  // this invocation created are ever cleaned up.
  const stagingParent = issuing ? mkdtempSync(join(dirname(outDir), `.${basename(outDir)}.nano-staging-`)) : null;
  const staging = stagingParent ? join(stagingParent, 'out') : null;
  if (staging) args[args.length - 1] = staging;
  try {
    return tlsRunAndInstall(action, dir, flags, { args, outDir, paths }, { bin, run, cfgWrite, logger, staging });
  } finally {
    if (stagingParent) rmSync(stagingParent, { recursive: true, force: true });
  }
}

function tlsRunAndInstall(action, dir, flags, { args, outDir, paths }, { bin, run, cfgWrite, logger, staging }) {
  const res = run(bin, args, { encoding: 'utf-8' });
  if (staging) {
    if (res.status === 0 && !res.error) {
      if (flags?.out) {
        // An explicit --out may hold unrelated files: replace only the issued
        // files, never the whole directory.
        if (!existsSync(outDir)) { mkdirSync(outDir, { recursive: true, mode: 0o700 }); chmodSync(outDir, 0o700); }
        try { installStagedTlsFiles(staging, outDir); } finally { rmSync(staging, { recursive: true, force: true }); }
      } else {
        installStagedTlsDir(staging, outDir);
      }
    } else {
      rmSync(staging, { recursive: true, force: true });
    }
    args[args.length - 1] = outDir;
  }
  if (res.error) throw new Error(`could not run ${bin} cluster-tls: ${res.error.message}`);
  if (res.status !== 0) {
    const msg = String(res.stderr || res.stdout || '').trim();
    throw new Error(`cluster-tls ${action} failed${msg ? `: ${msg}` : ` (exit ${res.status})`}` +
      (/unknown|usage/i.test(msg) ? ' — the server binary may predate nanobpmn 0.19.0 (cluster-tls)' : ''));
  }
  lockDownTlsDir(dir);
  if (action === 'issue-client') {
    // Only the issued files: never touch unrelated contents of a shared --out.
    if (flags?.out) for (const f of [paths.cert, paths.key]) if (existsSync(f)) chmodSync(f, 0o600);
    logger.info(`Issued client certificate ${paths.cert} (key ${paths.key}, mode 0600), expires ${formatCertExpiry(readCertExpiry(paths.cert))}.`);
    logger.info(`Workers trust the cluster CA ${paths.ca}; keep the client key private.`);
  } else if (action === 'init') {
    // Remember a custom --dir so `tls issue` and `nano start` find the material.
    if (flags?.dir) {
      const write = cfgWrite ?? ((patch) => { const cfg = readConfig(); writeConfig({ ...cfg, ...patch }); });
      write({ clusterTlsDir: dir });
    }
    logger.info(`Cluster CA created in ${clusterTlsPaths(dir).caDir} (mode 0600). Keep ca-key.pem private.`);
    logger.info('Next: "c8ctl nano tls issue --node node-<i>" for each local node, then "c8ctl nano start <n>".');
  } else {
    const p = clusterTlsPaths(dir, flags.node);
    logger.info(`Issued ${p.cert} (key ${p.key}, mode 0600), expires ${formatCertExpiry(readCertExpiry(p.cert))}.`);
    logger.info('"c8ctl nano start" uses it (files mode) once every node has a certificate; restart the cluster to load it.');
  }
  return { args, dir };
}

/** Print the CA + node certificates under `dir` with their expiry. */
export function printClusterTlsMaterial(dir) {
  const p = clusterTlsPaths(dir);
  console.log(`Cluster TLS material: ${dir}`);
  if (!existsSync(p.ca)) {
    console.log('  CA:   none (run "c8ctl nano tls init")');
    return;
  }
  console.log(`  CA:   ${p.ca}  expires ${formatCertExpiry(readCertExpiry(p.ca))}`);
  const nodesDir = join(dir, 'nodes');
  const names = existsSync(nodesDir) ? readdirSync(nodesDir).sort() : [];
  if (!names.length) console.log('  nodes: none (run "c8ctl nano tls issue --node node-<i>")');
  for (const n of names) {
    const np = clusterTlsPaths(dir, n);
    console.log(`  ${n.padEnd(10)} ${np.cert}  expires ${formatCertExpiry(readCertExpiry(np.cert))}`);
  }
  const clientsDir = join(dir, 'clients');
  for (const n of existsSync(clientsDir) ? readdirSync(clientsDir).sort() : []) {
    const cp = clusterTlsClientPaths(dir, n);
    if (existsSync(cp.cert)) console.log(`  client ${n.padEnd(10)} ${cp.cert}  expires ${formatCertExpiry(readCertExpiry(cp.cert))}`);
  }
}

/**
 * nanobpmn >= 0.19.0 (nano-bpm#2674) serves the intra-cluster `/cluster` channel
 * on a dedicated internal listener at each node's NANOBPMN_NODES port + this
 * offset (multi-node only); peers dial it there.
 */
export const CLUSTER_PORT_OFFSET = 1000;
export const INTERNAL_ADDR_ENV = 'NANOBPMN_INTERNAL_ADDR';

/**
 * Plan the client + internal cluster ports for a cluster (issue #423). Returns
 * `{ clientPorts, clusterPorts, error }`; `clusterPorts` is empty for a single
 * node. `error` is set when any port is out of range or a client port collides
 * with another node's internal cluster port (port + 1000).
 */
export function planClusterPorts(basePort, nodeCount) {
  const clientPorts = Array.from({ length: nodeCount }, (_, i) => basePort + i);
  const clusterPorts = nodeCount > 1 ? clientPorts.map((p) => p + CLUSTER_PORT_OFFSET) : [];
  let error = null;
  const bad = [...clientPorts, ...clusterPorts].find((p) => !Number.isInteger(p) || p < 1 || p > 65535);
  if (bad !== undefined) {
    error = `port ${bad} is out of range (1-65535); node ports are ${clientPorts[0]}-${clientPorts.at(-1)}` +
      (clusterPorts.length ? ` and their internal cluster ports (+${CLUSTER_PORT_OFFSET}) ${clusterPorts[0]}-${clusterPorts.at(-1)}` : '');
  } else {
    const clash = clusterPorts.find((p) => clientPorts.includes(p));
    if (clash !== undefined) {
      error = `client port ${clash} collides with an internal cluster port (node port + ${CLUSTER_PORT_OFFSET}); use fewer than ${CLUSTER_PORT_OFFSET + 1} nodes`;
    }
  }
  return { clientPorts, clusterPorts, error };
}

/** Client listen-IP env (nanobpmn `--listen`); the internal listener binds on it too. */
export const LISTEN_ENV = 'NANOBPM_LISTEN';

/**
 * The IP each node's internal cluster listener binds on: the inherited
 * `NANOBPM_LISTEN` (e.g. `0.0.0.0`) when set, else nanobpmn's loopback default.
 */
export function clusterListenHost(env = process.env) {
  const v = typeof env[LISTEN_ENV] === 'string' ? env[LISTEN_ENV].trim() : '';
  return v || '127.0.0.1';
}

/** True when nothing is bound to `port` on `host` (we can listen on it). */
export function isPortBindable(port, host = '127.0.0.1') {
  return new Promise((resolve) => {
    const srv = createServer();
    srv.once('error', () => resolve(false));
    srv.listen({ port, host, exclusive: true }, () => srv.close(() => resolve(true)));
  });
}

/** Per-node env for a cluster node; every node gets the same cluster secret. */
export function buildNodeEnv({ baseEnv = process.env, markers = {}, id, port, nodesEnv, partitions, rf, workspaceDir, consoleProfile, clusterSecret = null }) {
  const env = {
    ...baseEnv,
    ...markers,
    PORT: String(port),
    NANOBPMN_NODE_ID: String(id),
    NANOBPMN_NODES: nodesEnv,
    NANOBPMN_PARTITIONS: String(partitions),
    NANOBPMN_RF: String(rf),
    NANOBPMN_DURABILITY: baseEnv.NANOBPMN_DURABILITY ?? 'async',
    NANOBPMN_REPLICATE_ACTIVATION: baseEnv.NANOBPMN_REPLICATE_ACTIVATION ?? 'digest',
    NANOBPMN_REPLICATION: baseEnv.NANOBPMN_REPLICATION ?? 'leader-durable',
    NANOBPMN_WORKSPACE_DIR: workspaceDir,
    NANOBPMN_CONSOLE: consoleProfile,
  };
  if (clusterSecret) env[CLUSTER_SECRET_ENV] = clusterSecret;
  // A single exported NANOBPMN_INTERNAL_ADDR would give every local node the
  // same internal listener (issue #423); each node uses its own port + 1000.
  delete env[INTERNAL_ADDR_ENV];
  return env;
}

export function readState() {
  const file = getStateFile();
  if (!existsSync(file)) return null;
  try {
    return JSON.parse(readFileSync(file, 'utf-8'));
  } catch {
    return null;
  }
}

export function writeState(state) {
  mkdirSync(getStateHome(), { recursive: true });
  writeFileSync(getStateFile(), JSON.stringify(state, null, 2));
}

export function clearState() {
  const file = getStateFile();
  if (existsSync(file)) rmSync(file);
}

/** How many of a cluster's recorded nodes are still alive. */
export function liveNodeCount(state) {
  if (!state || !Array.isArray(state.nodes)) return 0;
  return state.nodes.filter((n) => isPidAlive(n.pid)).length;
}

/**
 * Compose a web-console URL for a node's base URL. Never hardcodes a port:
 * `baseUrl` is the real address the node came up on.
 *
 * No longer carries a `?tour=<id>` deep link: onboarding is chosen in the
 * console's own startup persona panel (nano-bpm #464), not sprayed across every
 * command's output.
 */
export function webConsoleUrl(baseUrl) {
  return `${baseUrl}/console`;
}

/**
 * Human label for the console link, keyed on the runtime console profile.
 * The default `studio` profile IS the full web IDE, so name it as such — users
 * kept missing that Nano ships a browser IDE when it was labelled "Web console".
 * `observe` is the read-only console. `off` serves no console, so the label is
 * meaningless there; callers must guard `profile !== 'off'` before rendering it,
 * and this helper returns null for `off` to enforce that contract.
 */
export function consoleLinkLabel(profile) {
  if (profile === 'off') return null;
  return profile === 'studio' ? 'Web IDE (Studio)' : `Web console (${profile})`;
}

/** Probe a node's always-on GET /v2/topology endpoint for reachability. */
export async function probeHealthy(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), HEALTH_TIMEOUT_MS);
  try {
    const res = await fetch(`${url}/v2/topology`, { signal: controller.signal });
    return res.ok;
  } catch {
    return false;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Probe whether `path` on `url` answers with a 2xx. Used to detect whether this
 * binary was built with the web console (which serves the landing page `/`,
 * `/console`, and the `/docs` user guide); the API-only gateway 404s them.
 */
export async function probePath(url, path) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), HEALTH_TIMEOUT_MS);
  try {
    const res = await fetch(`${url}${path}`, { signal: controller.signal });
    return res.ok;
  } catch {
    return false;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Fetch and parse a node's GET /v2/topology, or null if unreachable / not a
 * Nano BPM endpoint. The topology is the authoritative cluster view, so this
 * lets `nano status` report on a cluster that c8ctl did not start.
 */
export async function fetchTopology(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), HEALTH_TIMEOUT_MS);
  try {
    const res = await fetch(`${url}/v2/topology`, { signal: controller.signal });
    if (!res.ok) return null;
    const body = await res.json();
    return body && Array.isArray(body.brokers) ? body : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Classify a parsed /v2/topology body as Nano BPM vs stock Camunda.
 *
 * Nano advertises itself with a `nano` object (`engine: "nanobpmn"`) in its
 * topology — a superset of the Camunda Orchestration Cluster API. A stock
 * Camunda gateway answers the same /v2/topology shape but without that object,
 * so its absence is the discriminator.
 */
export function classifyTopology(topo) {
  const nano = topo && topo.nano;
  if (nano && nano.engine) {
    return {
      product: 'nano',
      label: 'Nano BPM',
      engine: nano.engine,
      version: nano.version ?? topo.gatewayVersion ?? null,
    };
  }
  return {
    product: 'camunda',
    label: 'Camunda',
    engine: null,
    version: (topo && topo.gatewayVersion) ?? null,
  };
}

/**
 * Probe `url` and identify what is answering: returns the classification plus
 * the raw topology, or null if nothing Camunda-compatible is listening.
 */
export async function identifyEndpoint(url) {
  const topo = await fetchTopology(url);
  if (!topo) return null;
  return { ...classifyTopology(topo), topo };
}

export async function waitForHealthy(url, timeoutMs = READINESS_TIMEOUT_MS) {  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await probeHealthy(url)) return true;
    await new Promise((r) => setTimeout(r, READINESS_POLL_MS));
  }
  return false;
}
