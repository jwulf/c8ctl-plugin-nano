// `nano proxy install` / `uninstall` against the REAL service manager (issue
// https://github.com/jwulf/c8ctl-plugin-nano/issues/799): launchd on macOS, `systemd --user` on Linux.
// proxy.test.mjs covers the logic with stubbed launchctl/systemctl answers; this proves, through the real
// `c8ctl` CLI, that the installed service serves and that once uninstall returns nothing listens on the
// port, the process is gone, and neither the service file nor the service manager's record of it is left.
//
// Opt-in: NANO_LAUNCHD_IT=1 on macOS, NANO_SYSTEMD_IT=1 on Linux (the CI jobs `process-sweep-macos` and
// `systemd-it`). With NANO_LAUNCHD_IT_REQUIRED=1 / NANO_SYSTEMD_IT_REQUIRED=1 (CI) a missing service
// manager fails instead of skipping.
//
// Safe beside installed services: the label is derived from a new temp state home and a free port, the
// test refuses to start when anything has that label already, and it only ever names that label.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile, spawnSync } from 'node:child_process';
import { existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync } from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import { homedir, tmpdir, userInfo } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { isPidAlive } from '../lib/process.mjs';
import { launchdDomainTarget, launchdServiceTarget, runLaunchctl, runSystemctlUser } from '../supervisor/js/service.mjs';
import { proxyServiceTarget } from './proxy-service.mjs';
import { fetchProxyStatus } from './proxy.mjs';

const REPO = fileURLToPath(new URL('..', import.meta.url));
const CLI = join(REPO, 'node_modules', '@camunda8', 'cli', 'dist', 'index.js');
const darwin = process.platform === 'darwin';
const OPT_IN = darwin ? 'NANO_LAUNCHD_IT' : 'NANO_SYSTEMD_IT';
const REQUIRED = process.env[`${OPT_IN}_REQUIRED`] === '1';

/** Why the test cannot run here, or null. */
function unavailable() {
  if (!darwin && process.platform !== 'linux') return 'no launchd or systemd on this platform';
  if (process.env[OPT_IN] !== '1') return `set ${OPT_IN}=1 to run against the real service manager`;
  if (!existsSync(CLI)) return 'no @camunda8/cli (run npm ci)';
  if (darwin) {
    const r = runLaunchctl(['print', launchdDomainTarget(process.getuid())]);
    return r.code === 0 ? null : `no launchd GUI domain for this user (${r.stderr || r.error?.message || `exit ${r.code}`})`;
  }
  const s = runSystemctlUser(['is-system-running']);
  if (!['running', 'degraded'].includes(s.stdout)) return `systemctl --user unavailable (${s.stdout || s.stderr || s.error?.message})`;
  // `install` enables lingering. Do not change that for a user who does not have it.
  const l = spawnSync('loginctl', ['show-user', userInfo().username, '--property=Linger', '--value'], { encoding: 'utf8', timeout: 10_000 });
  return l.stdout?.trim() === 'yes' ? null : 'lingering is not enabled for this user, and installing the service would enable it';
}
const why = unavailable();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const listen = (s) => new Promise((resolve, reject) => { s.once('error', reject).listen(0, '127.0.0.1', () => resolve(s.address().port)); });

/** Whether something accepts connections on the port, on either loopback family. */
async function listening(port) {
  const accepts = (host) => new Promise((resolve, reject) => {
    const s = net.connect({ port, host });
    s.setTimeout(5_000, () => { s.destroy(); reject(new Error(`connecting to the port on ${host} timed out`)); });
    s.once('connect', () => { s.destroy(); resolve(true); });
    s.once('error', () => resolve(false));
  });
  return (await Promise.all(['127.0.0.1', '::1'].map(accepts))).includes(true);
}

/** What the service manager itself knows about `label`: `{ known, pid }`. */
function managerState(label) {
  if (darwin) {
    const r = runLaunchctl(['print', launchdServiceTarget(process.getuid(), label)]);
    if (r.code === 113) return { known: false, pid: 0 };
    assert.equal(r.code, 0, `launchctl print: ${r.stderr || r.error?.message}`);
    return { known: true, pid: Number(/^\s*pid = (\d+)$/m.exec(r.stdout)?.[1] ?? 0) };
  }
  const r = runSystemctlUser(['show', label, '-p', 'LoadState', '-p', 'MainPID']);
  assert.equal(r.code, 0, `systemctl show: ${r.stderr || r.error?.message}`);
  return { known: !/^LoadState=not-found$/m.test(r.stdout), pid: Number(/^MainPID=(\d+)$/m.exec(r.stdout)[1]) };
}

const stopService = (label) => (darwin
  ? runLaunchctl(['bootout', launchdServiceTarget(process.getuid(), label)])
  : runSystemctlUser(['stop', label]));

const present = (path) => lstatSync(path, { throwIfNoEntry: false }) !== undefined; // sees a dangling symlink too

test('the real service manager is available when it is required', { skip: !REQUIRED && `${OPT_IN}_REQUIRED is not 1` }, () => {
  assert.equal(why, null);
});

for (const stoppedFirst of [false, true]) {
  const name = `issue #799: install, ${stoppedFirst ? 'stop with the service manager, ' : ''}uninstall leaves no listener, process or service behind`;
  test(name, { skip: why ?? false, timeout: 110_000 }, async (t) => {
    const dir = realpathSync(mkdtempSync(join(tmpdir(), 'nano-proxy-svc-')));
    const node = http.createServer((req, res) => res.end('from node'));
    let removeService = () => {}; // set once the label is known to be ours
    t.after(() => {
      try { removeService(); } finally {
        node.closeAllConnections();
        node.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
      }
    });
    const nodeUrl = `http://127.0.0.1:${await listen(node)}`;
    const free = net.createServer();
    const port = await listen(free);
    await new Promise((r) => free.close(r));

    // The plugin is installed the way c8ctl finds it. HOME stays real: the service files must be where the
    // service manager reads them. Everything else c8ctl and the plugin keep goes to the temp dir.
    const plugins = join(dir, 'c8ctl', 'plugins', 'node_modules');
    mkdirSync(plugins, { recursive: true });
    symlinkSync(REPO, join(plugins, 'c8ctl-plugin-nano'));
    const env = { HOME: homedir(), TMPDIR: dir, C8CTL_DATA_DIR: join(dir, 'c8ctl'), C8CTL_NANO_HOME: join(dir, 'state') };
    for (const k of ['PATH', 'USER', 'LOGNAME', 'XDG_CONFIG_HOME', 'XDG_RUNTIME_DIR', 'DBUS_SESSION_BUS_ADDRESS']) if (process.env[k]) env[k] = process.env[k];
    const proxy = (...args) => new Promise((resolve) => {
      execFile(process.execPath, [CLI, 'nano', 'proxy', ...args, '--port', String(port)], { cwd: dir, env, timeout: 60_000 },
        (error, stdout, stderr) => resolve({ code: error ? error.code ?? error.signal : 0, log: `${stdout}${stderr}` }));
    });

    // The label the CLI derives from the same state home.
    process.env.C8CTL_NANO_HOME = env.C8CTL_NANO_HOME;
    delete process.env.C8CTL_NANO_SERVICE_DIR;
    const { label, path } = proxyServiceTarget(port);
    const enabledLink = darwin ? null : join(dirname(path), 'default.target.wants', label);
    assert.ok(!present(path) && !managerState(label).known, `${label} exists already; not touching it`);
    assert.equal(await listening(port), false);

    // After a failure only, and without relying on the uninstall under test.
    removeService = () => {
      if (!present(path) && !managerState(label).known) return;
      const log = join(env.C8CTL_NANO_HOME, 'logs', `proxy-${port}.log`);
      const text = darwin
        ? existsSync(log) && readFileSync(log, 'utf8')
        : spawnSync('journalctl', ['--user', '--no-pager', '-n', '50', '-u', label], { encoding: 'utf8' }).stdout;
      t.diagnostic(`service log:\n${text || '(none)'}`);
      stopService(label);
      if (!darwin) runSystemctlUser(['disable', label]);
      rmSync(path, { force: true });
      if (!darwin) { runSystemctlUser(['daemon-reload']); runSystemctlUser(['reset-failed', label]); }
    };

    const installed = await proxy('install', '--nodes', nodeUrl);
    assert.equal(installed.code, 0, installed.log);
    assert.ok(present(path), `${path} was written`);
    if (enabledLink) assert.ok(present(enabledLink), 'the unit starts with the user manager');

    let status = null;
    for (const end = Date.now() + 30_000; !status?.current;) {
      assert.ok(Date.now() < end, `the service did not serve: ${JSON.stringify(status)}`);
      await sleep(100);
      status = await fetchProxyStatus(port, { host: 'localhost' });
    }
    assert.equal(managerState(label).pid, status.pid, 'the listener is the process of the installed service');
    assert.equal(await (await fetch(`http://localhost:${port}/`)).text(), 'from node');
    assert.equal(await listening(port), true);

    if (stoppedFirst) {
      const r = stopService(label);
      // `bootout` can return before the process has gone, so its exit code is only reported.
      t.diagnostic(`stop: exit ${r.code} ${r.stderr}`);
      for (const end = Date.now() + 30_000; managerState(label).pid || await listening(port);) {
        assert.ok(Date.now() < end, 'the service did not stop');
        await sleep(100);
      }
      assert.ok(present(path), 'stopping keeps the service file');
    }

    const removed = await proxy('uninstall');
    // Checked at once, without polling: uninstall must not return before the service has stopped.
    const after = { listening: await listening(port), alive: isPidAlive(status.pid), file: present(path), manager: managerState(label) };
    assert.equal(removed.code, 0, removed.log);
    assert.deepEqual(after, { listening: false, alive: false, file: false, manager: { known: false, pid: 0 } }, removed.log);
    if (enabledLink) assert.ok(!present(enabledLink), 'the unit is no longer enabled');
  });
}
