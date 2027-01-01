// The host's own git HTTP settings (CA bundle, proxy) for a brokered push/fetch. Moved from c8ctl-plugin.js.

import { spawnSync } from 'node:child_process';
import { statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

export const HOST_CA_CANDIDATES = ['/etc/ssl/certs/ca-certificates.crt', '/etc/pki/tls/certs/ca-bundle.crt', '/etc/ssl/ca-bundle.pem', '/etc/ssl/cert.pem'];
export const HOST_CA_DIRS = ['/etc/ssl/certs', '/etc/pki/tls/certs'];
/** Pinned when the host has no CA bundle: git then refuses the server and names this path, which says what is missing. */
export const NO_HOST_CA_BUNDLE = '/nano-no-host-ca-bundle-set-http.sslCAInfo';

/** Git for Windows ships its CA bundle inside its own installation. */
function bundledCaFile(env) {
  const r = spawnSync('git', ['--exec-path'], { cwd: tmpdir(), env, encoding: 'utf8', timeout: 5000 });
  return r.status === 0 && r.stdout.trim() ? [resolve(r.stdout.trim(), '../../etc/ssl/certs/ca-bundle.crt')] : [];
}

/**
 * `hostCaInfo` and `hostCaPath` are never empty: a caller pins both, and one left out would leave the repository's own
 * `http.sslCAInfo`/`http.sslCAPath` in force. An empty pin is no way out, TLS libraries read `''` as a broken path.
 */
export function hostGitHttp(url, env, { caFiles = HOST_CA_CANDIDATES, caDirs = HOST_CA_DIRS } = {}) {
  // The host's own setting, read from a neutral cwd (no repo config in play).
  const read = (key) => {
    const r = spawnSync('git', ['config', '--get-urlmatch', key, url], { cwd: tmpdir(), env: { ...env, GIT_DIR: join(tmpdir(), 'nano-no-such-repo') }, encoding: 'utf8', timeout: 5000 });
    return r.status === 0 ? String(r.stdout).trim() || null : null;
  };
  const is = (p, kind) => { try { return statSync(p)[kind](); } catch { return false; } };
  const caInfo = env.GIT_SSL_CAINFO || read('http.sslcainfo') || [...caFiles, ...(process.platform === 'win32' ? bundledCaFile(env) : [])].find((p) => is(p, 'isFile')) || NO_HOST_CA_BUNDLE;
  // An existing directory (GnuTLS fails on a missing one) that only the host's administrator can write.
  const caPath = env.GIT_SSL_CAPATH || read('http.sslcapath') || caDirs.find((p) => is(p, 'isDirectory')) || '/';
  // The host-approved proxy (git config from a neutral context, else the standard env vars) —
  // pinned instead of the workspace's, so proxy-only hosts still reach GitHub.
  const hostProxy = read('http.proxy') || env.https_proxy || env.HTTPS_PROXY || env.all_proxy || env.ALL_PROXY || null;
  // Only an operator who switched certificate checks off for this URL gets them off.
  const hostSslVerify = !/^(false|no|off|0)$/i.test(read('http.sslverify') || 'true');
  return { hostCaInfo: caInfo, hostCaPath: caPath, hostProxy, hostSslVerify };
}
// Per-workspace serialization: concurrent brokered pushes + their tracking-ref updates run one at a
// time, so an older push that returns late can never overwrite a newer recorded remote tip.
