// `nano proxy install|uninstall`: the failover proxy as a user service (LaunchAgent / systemd --user),
// one per port, so that it starts at login or boot and is restarted after a crash (issue #791).
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, platform as osPlatform } from 'node:os';
import { dirname, join } from 'node:path';
import { getLogDir } from '../lib/paths.mjs';
import { buildLaunchAgentPlist, buildSystemdUserUnit, launchdDomainTarget, launchdServiceTarget, runLaunchctl, runSystemctlUser, serviceDirOverride, supervisorServiceHash } from '../supervisor/js/service.mjs';
import { c8ctlInvocation } from '../supervisor/js/state.mjs';

// Only what the CLI needs to start again, plus the CA bundle that verifies https nodes.
const SERVICE_ENV_KEYS = ['PATH', 'HOME', 'LANG', 'LC_ALL', 'C8CTL_NANO_HOME', 'C8CTL_DATA_DIR', 'XDG_DATA_HOME', 'NODE_EXTRA_CA_CERTS'];

/** Label and file of the service for `port`; the state-home hash keeps separate installs apart. */
export function proxyServiceTarget(port, platform = osPlatform()) {
  const id = `${supervisorServiceHash()}-${port}`;
  if (platform === 'darwin') {
    const label = `io.nanobpm.c8ctl-nano.proxy.${id}`;
    return { label, path: join(serviceDirOverride() ?? join(homedir(), 'Library', 'LaunchAgents'), `${label}.plist`) };
  }
  if (platform === 'linux') {
    const label = `c8ctl-nano-proxy-${id}.service`;
    return { label, path: join(serviceDirOverride() ?? join(process.env.XDG_CONFIG_HOME || join(homedir(), '.config'), 'systemd', 'user'), label) };
  }
  return null;
}

/** Ports with an installed proxy service. */
export function proxyServicePorts(platform = osPlatform()) {
  const probe = proxyServiceTarget(0, platform);
  if (!probe) return [];
  const [prefix, suffix] = [probe.label.slice(0, probe.label.lastIndexOf('-') + 1), platform === 'darwin' ? '.plist' : '.service'];
  let names = [];
  try { names = readdirSync(dirname(probe.path)); } catch { return []; }
  return names.filter((n) => n.startsWith(prefix) && n.endsWith(suffix))
    .map((n) => Number(n.slice(prefix.length, -suffix.length))).filter((p) => Number.isInteger(p) && p > 0);
}

export function buildProxyService({ nodes, port, host }, { platform = osPlatform(), env = process.env, invocation = c8ctlInvocation(), logDir = getLogDir() } = {}) {
  const target = proxyServiceTarget(port, platform);
  const { exec, entry } = invocation;
  const args = ['nano', 'proxy', 'run', '--nodes', nodes.map((n) => n.url).join(','), '--port', String(port), ...(host ? ['--host', host] : [])];
  const serviceEnv = Object.fromEntries(SERVICE_ENV_KEYS.filter((k) => env[k]).map((k) => [k, env[k]]));
  const log = join(logDir, `proxy-${port}.log`);
  const text = platform === 'darwin'
    ? buildLaunchAgentPlist({ label: target.label, exec, entry, args, env: serviceEnv, stdoutPath: log, stderrPath: log })
    : buildSystemdUserUnit({ exec, entry, args, description: `c8ctl nano failover proxy (port ${port})`, env: serviceEnv });
  return { ...target, text, log };
}

const failed = (what, r) => new Error(`${what} failed: ${r.stderr || r.error?.message || `exit ${r.code}`}`);

export async function installProxyService(spec, logger, { platform = osPlatform(), launchctl = runLaunchctl, systemctl = runSystemctlUser, uid = process.getuid?.() ?? 0, invocation } = {}) {
  if (!proxyServiceTarget(spec.port, platform)) throw new Error('a proxy service is supported on macOS and Linux; run `c8ctl nano proxy run` under your own service manager');
  const svc = buildProxyService(spec, { platform, invocation });
  mkdirSync(dirname(svc.path), { recursive: true });
  mkdirSync(dirname(svc.log), { recursive: true });
  writeFileSync(svc.path, svc.text);
  if (platform === 'darwin') {
    const target = launchdServiceTarget(uid, svc.label);
    launchctl(['bootout', target]); // replace an earlier install; fails when there is none
    launchctl(['enable', target]);
    // bootout is asynchronous: launchd refuses the label until the old process has gone.
    let r;
    for (let i = 0; i < 10; i++) {
      r = launchctl(['bootstrap', launchdDomainTarget(uid), svc.path]);
      if (r.code === 0) break;
      await new Promise((res) => setTimeout(res, 500));
    }
    if (r.code !== 0) throw failed('launchctl bootstrap', r);
  } else {
    const user = process.env.USER || process.env.LOGNAME;
    if (systemctl === runSystemctlUser) spawnSync('loginctl', user ? ['enable-linger', user] : ['enable-linger'], { timeout: 10_000 }); // keep it running after logout
    systemctl(['daemon-reload']);
    let r = systemctl(['enable', serviceDirOverride() ? svc.path : svc.label]);
    if (r.code !== 0) throw failed('systemctl --user enable', r);
    r = systemctl(['restart', svc.label]); // also applies changed nodes to a running service
    if (r.code !== 0) throw failed('systemctl --user restart', r);
  }
  logger.info(`Installed and started the proxy service ${svc.label}.`);
  logger.info(`  file: ${svc.path}`);
  logger.info(`  log:  ${platform === 'darwin' ? svc.log : `journalctl --user -u ${svc.label}`}`);
  logger.info(`Point clients at http://localhost:${spec.port} and check it with: c8ctl nano proxy status`);
}

/**
 * Whether the service manager confirms that the service is not running. The exit code of the stop command
 * is not that: it fails for a service that was never loaded, and `bootout` returns before the process is gone.
 */
function serviceStopped(platform, label, { launchctl, systemctl, uid }) {
  if (platform === 'darwin') {
    const r = launchctl(['print', launchdServiceTarget(uid, label)]);
    return r.code === 113 || (r.code !== 0 && /could not find service/i.test(r.stderr ?? ''));
  }
  // Prints the state whatever the exit code; prints nothing when the user manager cannot be reached.
  return ['inactive', 'failed', 'unknown'].includes(systemctl(['is-active', label]).stdout);
}

export async function uninstallProxyService(port, logger, { platform = osPlatform(), launchctl = runLaunchctl, systemctl = runSystemctlUser, uid = process.getuid?.() ?? 0, pollMs = 500 } = {}) {
  const target = proxyServiceTarget(port, platform);
  if (!target || !existsSync(target.path)) { logger.info(`No proxy service is installed for port ${port}.`); return; }
  const darwin = platform === 'darwin';
  const r = darwin ? launchctl(['bootout', launchdServiceTarget(uid, target.label)]) : systemctl(['disable', '--now', target.label]);
  for (let i = 1; !serviceStopped(platform, target.label, { launchctl, systemctl, uid }); i++) {
    if (i < 10) { await new Promise((res) => setTimeout(res, pollMs)); continue; }
    // Keep the file: without it a second uninstall would find nothing to stop.
    const why = r.code === 0 ? 'it is still running' : failed(darwin ? 'launchctl bootout' : 'systemctl --user disable --now', r).message;
    throw new Error(`could not confirm that the proxy service ${target.label} stopped (${why}); ${target.path} was kept, run uninstall again`);
  }
  rmSync(target.path, { force: true });
  if (platform === 'linux') systemctl(['daemon-reload']);
  logger.info(`Removed the proxy service for port ${port}.`);
}
