// The host's own git HTTP settings (CA bundle, proxy) for a brokered push/fetch. Moved from c8ctl-plugin.js.

import { spawnSync } from 'node:child_process';
import { statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export const HOST_CA_CANDIDATES = ['/etc/ssl/certs/ca-certificates.crt', '/etc/pki/tls/certs/ca-bundle.crt', '/etc/ssl/ca-bundle.pem', '/etc/ssl/cert.pem'];
export function hostGitHttp(url, env) {
  // The host's own setting, read from a neutral cwd (no repo config in play).
  const read = (key) => {
    const r = spawnSync('git', ['config', '--get-urlmatch', key, url], { cwd: tmpdir(), env: { ...env, GIT_DIR: join(tmpdir(), 'nano-no-such-repo') }, encoding: 'utf8', timeout: 5000 });
    return r.status === 0 ? String(r.stdout).trim() || null : null;
  };
  const caInfo = env.GIT_SSL_CAINFO || read('http.sslcainfo') || HOST_CA_CANDIDATES.find((p) => { try { return statSync(p).isFile(); } catch { return false; } }) || null;
  // The host-approved proxy (git config from a neutral context, else the standard env vars) —
  // pinned instead of the workspace's, so proxy-only hosts still reach GitHub.
  const hostProxy = read('http.proxy') || env.https_proxy || env.HTTPS_PROXY || env.all_proxy || env.ALL_PROXY || null;
  // Only an operator who switched certificate checks off for this URL gets them off.
  const hostSslVerify = !/^(false|no|off|0)$/i.test(read('http.sslverify') || 'true');
  return { hostCaInfo: caInfo, hostCaPath: env.GIT_SSL_CAPATH || read('http.sslcapath'), hostProxy, hostSslVerify };
}
// Per-workspace serialization: concurrent brokered pushes + their tracking-ref updates run one at a
// time, so an older push that returns late can never overwrite a newer recorded remote tip.
