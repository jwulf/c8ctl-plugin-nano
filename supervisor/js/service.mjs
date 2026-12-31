// Session-independent supervisor service (issue #196): launchd/systemd units, service paths, gh PATH, launchctl/systemctl helpers, `supervisor secret`. Moved from c8ctl-plugin.js.

import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { homedir, platform as osPlatform } from 'node:os';
import { delimiter, isAbsolute, join, resolve as resolvePath } from 'node:path';
import { SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS, defaultStateHome, expandHome, getLogger, getStateHome } from '../../lib/paths.mjs';
import { coerceBool } from '../../lib/hires.mjs';
import { defaultSecretsFilePath, readSecretsFile, updateSecretsFile } from '../../lib/secrets-file.mjs';
import { SUPERVISOR_SERVICE_LABEL_PREFIX } from '../../lib/supervisor-client.mjs';
import { summarizePath } from '../../lib/path-summary.mjs';

// ---------------------------------------------------------------------------
// Session-independent supervisor service (issue #196).
//
// On macOS a supervisor started over SSH is bound to the SSH login session's
// launchd/bootstrap + audit context. On SSH logout macOS tears that per-session
// context down and the orphaned daemon + workers lose their network / mDNS
// resolution path — the fleet does NOT cleanly exit, it WEDGES (the activation
// loop spins on `activateJobs failed: fetch failed` forever and claims zero
// jobs). `setsid`/double-fork detachment is not sufficient there: the daemon
// must live in a persistent per-user launchd domain (`gui/$UID`).
//
// Linux is unaffected — under systemd-logind with the default
// `KillUserProcesses=no` a `setsid`'d daemon keeps full network access after
// logout — so this is a macOS-specific defect in how the supervisor detaches.
//
// The fix gives the supervisor a session-independent launch path symmetric with
// Linux: `supervisor install` writes a per-user LaunchAgent and bootstraps it
// into `gui/$UID` (macOS) or a `systemd --user` unit with lingering (Linux),
// and `supervisor start` over SSH on macOS auto-reparents into that domain (or,
// when it cannot, WARNS that the fleet will die on logout).
//
// CAVEAT (macOS 15 Sequoia / 26 Tahoe — Local Network Privacy): the `gui/$UID`
// LaunchAgent is a distinct TCC identity that is NOT granted Local Network
// access (an interactive SSH/Terminal session inherits it for free). So a
// service-owned fleet whose engine is on the LAN (`engine.local`, `192.168.x.x`)
// hits the SAME wedge — `fetch failed` / `EHOSTUNREACH` to the LAN IP, `0` job
// types — even while logged in, while internet hosts still work. There is no
// `tccutil`/CLI grant for a headless tool: grant the node runtime Local Network
// access in System Settings, route over a VPN or overlay network (tunnel interfaces are exempt), or run in
// the SSH session / as root. See README "Surviving SSH logout" for the full note.
// ---------------------------------------------------------------------------

/** True when the current process is running inside an SSH login session. */
export function isSshSession(env = process.env) {
  return Boolean(env.SSH_CONNECTION || env.SSH_CLIENT || env.SSH_TTY);
}

/** Minimal XML text escaping for the LaunchAgent plist. */
export function xmlEscape(s) {
  return String(s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;');
}

// Short hash of the (possibly overridden) state home, so distinct
// C8CTL_NANO_HOME instances get distinct services and never fight over the same
// launchd label / systemd unit.
export function supervisorServiceHash() {
  return createHash('sha1').update(getStateHome()).digest('hex').slice(0, 8);
}

/** Reverse-DNS LaunchAgent label for this state home. */
export function supervisorServiceLabel() {
  return `${SUPERVISOR_SERVICE_LABEL_PREFIX}${supervisorServiceHash()}`;
}

/** Per-user LaunchAgent plist path (macOS). */
export function launchAgentPlistPath() {
  return join(serviceDirOverride() ?? join(homedir(), 'Library', 'LaunchAgents'), `${supervisorServiceLabel()}.plist`);
}

/**
 * C8CTL_NANO_SERVICE_DIR overrides the directory the LaunchAgent plist / systemd
 * user unit is written to (issue #325), so a test exercising install/uninstall
 * never touches the real ~/Library/LaunchAgents or ~/.config/systemd/user.
 */
export function serviceDirOverride(env = process.env) {
  const v = env.C8CTL_NANO_SERVICE_DIR;
  // Resolve to absolute: `systemctl --user enable <path>` rejects a relative unit path.
  return v ? resolvePath(expandHome(v)) : null;
}

/**
 * True when C8CTL_NANO_HOME points somewhere other than the platform default
 * state home (issue #325). Auto re-parenting a throwaway/custom state home into
 * a login item is never what an operator wants — they must ask explicitly with
 * `supervisor install`.
 */
export function stateHomeOverridden(env = process.env) {
  const v = env.C8CTL_NANO_HOME;
  if (!v) return false;
  return resolvePath(expandHome(v)) !== resolvePath(defaultStateHome());
}

/** systemd --user unit file name / path (Linux). */
export function systemdUnitName() {
  return `c8ctl-nano-supervisor-${supervisorServiceHash()}.service`;
}
export function systemdUserUnitPath() {
  const override = serviceDirOverride();
  if (override) return join(override, systemdUnitName());
  const base = process.env.XDG_CONFIG_HOME || join(homedir(), '.config');
  return join(base, 'systemd', 'user', systemdUnitName());
}

/** launchd domain / service targets. */
export function launchdDomainTarget(uid) {
  return `gui/${uid}`;
}
export function launchdServiceTarget(uid, label) {
  return `gui/${uid}/${label}`;
}

// Curate the env a persistent service should inherit — enough to re-invoke the
// CLI and locate its state, but NOT the whole SSH environment (which could bleed
// short-lived tokens into a persistent plist/unit that outlives the session).
// Issue #467: headless launchd/systemd PATHs often lack the directory `gh` lives
// in (e.g. /opt/homebrew/bin), so workers can't run `gh auth token` at all.
// Locate `gh` on `env.PATH`, else in well-known install dirs, and add its dir to
// PATH. Returns { env, ghPath, addedDir }; ghPath null = not found (warn). Pure
// apart from the injectable `exists` probe.
export const GH_FALLBACK_DIRS = ['/opt/homebrew/bin', '/usr/local/bin', '/home/linuxbrew/.linuxbrew/bin', '/usr/bin', '/snap/bin'];
export function withGhOnPath(env = process.env, { exists = (f) => { try { return statSync(f).isFile(); } catch { return false; } }, extraDirs = GH_FALLBACK_DIRS, home = homedir(), platform = process.platform } = {}) {
  // Windows installs gh as gh.exe (PATHEXT); probe it there in BOTH searches.
  const names = platform === 'win32' ? ['gh.exe', 'gh'] : ['gh'];
  const find = (d) => { for (const n of names) { const f = join(d, n); if (exists(f)) return f; } return null; };
  const pathDirs = String(env.PATH || '').split(delimiter).filter(Boolean);
  for (const d of pathDirs) {
    if (!isAbsolute(d)) continue;
    const f = find(d);
    if (f) return { env, ghPath: f, addedDir: null };
  }
  const candidates = [...extraDirs, home ? join(home, '.local', 'bin') : null, home ? join(home, 'bin') : null].filter(Boolean);
  for (const d of candidates) {
    const f = find(d);
    if (f) {
      return { env: { ...env, PATH: [...pathDirs, d].join(delimiter) }, ghPath: f, addedDir: d };
    }
  }
  return { env, ghPath: null, addedDir: null };
}
export function ghPathNotice({ ghPath, addedDir }, env = process.env) {
  if (!ghPath) return { level: 'warn', text: `gh not found — workers cannot read a GitHub token via gh auth token. Fix: install gh and run gh auth login, or set GITHUB_TOKEN with c8ctl nano supervisor secret set GITHUB_TOKEN. (searched PATH: ${summarizePath(env.PATH)})` };
  if (addedDir) return { level: 'info', text: `gh found at ${ghPath}; added ${addedDir} to the supervisor PATH.` };
  return null;
}

export const SUPERVISOR_SERVICE_ENV_KEYS = ['PATH', 'HOME', 'LANG', 'LC_ALL', 'C8CTL_NANO_HOME', 'XDG_DATA_HOME', 'NANO_FIRST_TOKEN_TIMEOUT_MS', 'NANO_GH_USAGE', 'NANO_GH_USAGE_URL', 'NANO_TEST_CONCURRENCY', 'NANO_AGENT_MEMORY', 'NANO_SLEEP_GUARD', 'NANO_AGENT_ENGINE', 'NANO_AGENT_ENGINE_URL', 'NANO_AGENT_ENGINE_BLOCK_PORTS', 'NANO_ENGINE_NETGUARD', 'NANO_AGENT_RESUME_TERMINAL', 'NANO_MIN_FREE_MB', 'NANO_JOB_DISK_RESERVE_MB', 'NANO_DISK_RESERVATIONS_DIR', 'NANO_AUTO_ENGINE_READ_TIMEOUT_MS', 'NANO_AGENT_RECOVERED_UNKNOWN_TTL_MS']; // #453: --auto startup read budget; #297: unknown-run recovery ref TTL; #801: disk admission; #155: first-token deadline override; #553: usage opt-out + endpoint override; #681 test concurrency; #717 agent memory opt-out; #735 sleep guard opt-out; #444 agent engine isolation; #765 kernel guard opt-out; #250 terminal-rerun override
export const SUPERVISOR_SERVICE_PREFLIGHT_KEYS = ['NANO_SECRET_PREFLIGHT', 'NANO_SECRET_PREFLIGHT_REQUIRE'];
export const keepServiceEnvEntry = ([k, v]) => v != null && (v !== '' || k === 'NANO_SECRET_PREFLIGHT_REQUIRE');

/**
 * Build a per-user LaunchAgent plist that runs `nano supervisor __service` (the
 * service anchor, issue #361 — it runs `__daemon` as its child).
 * `RunAtLoad` starts it at login/reboot; `KeepAlive`={SuccessfulExit:false}
 * restarts it only on a crash — an intentional `supervisor stop` exits 0 and
 * stays down, so the invariant "stop stops the fleet" is preserved.
 */
/**
 * launchd ProcessType for the supervisor job (issue #688). `Background` clamps the
 * daemon, every worker, every agent harness and every build/test they run to
 * background QoS (priority 4, efficiency cores, throttled I/O) — a CLI test file
 * that takes 33 s from a shell took 20+ minutes under a worker. The workers do
 * work the user waits on, so the job runs at `Standard`.
 */
export const LAUNCHD_PROCESS_TYPE = 'Standard';

/** The ProcessType string of a LaunchAgent plist's text, or null when absent. */
export function plistProcessType(text) {
  const m = /<key>ProcessType<\/key>\s*<string>([^<]*)<\/string>/.exec(String(text ?? ''));
  return m ? m[1].trim() : null;
}

/** Rewrite a plist text's ProcessType to LAUNCHD_PROCESS_TYPE (only when it is `Background`). */
export function rewritePlistProcessType(text) {
  return String(text).replace(/(<key>ProcessType<\/key>\s*<string>)Background(<\/string>)/, `$1${LAUNCHD_PROCESS_TYPE}$2`);
}

/**
 * Migrate an installed LaunchAgent plist written with ProcessType `Background`
 * (issue #688) to `Standard`. Returns { migrated, from }. A running daemon keeps
 * its QoS until launchd re-bootstraps the job (`supervisor install` does that).
 */
export function migrateLaunchAgentProcessType({ plistPath = launchAgentPlistPath(), read = (f) => readFileSync(f, 'utf8'), write = (f, t) => writeFileSync(f, t) } = {}) {
  let text;
  try { text = read(plistPath); } catch { return { migrated: false, from: null }; }
  const from = plistProcessType(text);
  if (from !== 'Background') return { migrated: false, from };
  write(plistPath, rewritePlistProcessType(text));
  return { migrated: true, from };
}

/** Scheduling priority of a pid from `ps -o pri=` (macOS normal is 31, background QoS 4), or null. */
export function processPriority(pid, { run = (args) => spawnSync('ps', args, { encoding: 'utf8', timeout: 5_000 }) } = {}) {
  if (!pid) return null;
  try {
    const r = run(['-o', 'pri=', '-p', String(pid)]);
    const n = Number.parseInt(String(r?.stdout ?? '').trim(), 10);
    return Number.isFinite(n) ? n : null;
  } catch { return null; }
}

/** The hint shown when the running launchd job still has background QoS. */
export const LAUNCHD_QOS_RESTART_HINT = 'run `c8ctl nano supervisor install` at an idle moment to re-bootstrap the launchd job (the fleet is kept)';

/**
 * `supervisor status` lines for the launchd QoS on macOS (issue #688): the daemon's
 * effective priority and, when the plist or the running job is still at background
 * QoS, how to apply Standard. Empty off macOS or without an installed LaunchAgent.
 */
export function launchdQosStatusLines({ platform = osPlatform(), pid, plistPath = launchAgentPlistPath(), read = (f) => readFileSync(f, 'utf8'), priority = (p) => processPriority(p) } = {}) {
  if (platform !== 'darwin') return [];
  let text;
  try { text = read(plistPath); } catch { return []; }
  const type = plistProcessType(text) ?? 'unset';
  const pri = pid ? priority(pid) : null;
  const lines = [];
  const qos = pri == null ? 'unknown' : pri <= 4 ? 'background QoS' : 'normal';
  lines.push(`launchd ProcessType: ${type}; daemon priority: ${pri ?? '?'} (${qos})`);
  if (type === 'Background') lines.push(`  The LaunchAgent plist uses ProcessType Background, which throttles every worker and agent: ${LAUNCHD_QOS_RESTART_HINT}.`);
  else if (pri != null && pri <= 4) lines.push(`  The launchd job runs at Background QoS: ${LAUNCHD_QOS_RESTART_HINT}.`);
  return lines;
}

export function buildLaunchAgentPlist({ label, exec, entry, args = ['nano', 'supervisor', SUPERVISOR_SERVICE_VERB], env = {}, stdoutPath, stderrPath }) {
  const argXml = [exec, entry, ...args].map((a) => `    <string>${xmlEscape(a)}</string>`).join('\n');
  const envXml = Object.entries(env)
    .filter(keepServiceEnvEntry)
    .map(([k, v]) => `    <key>${xmlEscape(k)}</key>\n    <string>${xmlEscape(String(v))}</string>`)
    .join('\n');
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${xmlEscape(label)}</string>
  <key>ProgramArguments</key>
  <array>
${argXml}
  </array>
  <key>EnvironmentVariables</key>
  <dict>
${envXml}
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <dict>
    <key>SuccessfulExit</key>
    <false/>
  </dict>
  <key>ExitTimeOut</key>
  <integer>${SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS}</integer>
  <key>ProcessType</key>
  <string>${LAUNCHD_PROCESS_TYPE}</string>
  <key>StandardOutPath</key>
  <string>${xmlEscape(stdoutPath)}</string>
  <key>StandardErrorPath</key>
  <string>${xmlEscape(stderrPath)}</string>
</dict>
</plist>
`;
}

/**
 * Quote one `ExecStart` argument for a systemd unit. systemd splits the command
 * line on unquoted whitespace, so any argument containing whitespace or a shell
 * metacharacter must be double-quoted with C-style escaping inside. A literal
 * `%` is doubled so systemd never mistakes it for a specifier (e.g. `%h`).
 */
export function systemdQuoteExecArg(arg) {
  const s = String(arg).replace(/%/g, '%%');
  if (s === '') return '""';
  if (/[\s"'\\`$;&|<>()]/.test(String(arg))) {
    return `"${s.replace(/[\\"]/g, (c) => `\\${c}`)}"`;
  }
  return s;
}

/**
 * Render one `Environment=` line for a systemd unit. When the `KEY=VALUE`
 * assignment contains whitespace or a quote/backslash, the whole assignment is
 * double-quoted (systemd otherwise splits it into multiple assignments on
 * whitespace). A literal `%` is doubled so it is not expanded as a specifier.
 */
export function systemdEnvLine(k, v) {
  const key = String(k).replace(/%/g, '%%');
  const val = String(v).replace(/%/g, '%%');
  const assignment = `${key}=${val}`;
  if (/[\s"'\\`$]/.test(`${k}=${v}`)) {
    return `Environment="${assignment.replace(/[\\"]/g, (c) => `\\${c}`)}"`;
  }
  return `Environment=${assignment}`;
}

/**
 * Build a `systemd --user` unit that runs `nano supervisor __service` (the
 * service anchor, issue #361 — it runs `__daemon` as its child).
 * `Restart=on-failure` mirrors the launchd KeepAlive: a crash is restarted, an
 * intentional `supervisor stop` (clean exit) stays down. `exec`/`entry` and env
 * values are quoted/escaped so paths or values with whitespace or quotes don't
 * make systemd misparse the line and fail to start the service.
 */
export function buildSystemdUserUnit({ exec, entry, args = ['nano', 'supervisor', SUPERVISOR_SERVICE_VERB], description = 'c8ctl nano worker supervisor', env = {} }) {
  const cmd = [exec, entry, ...args].map(systemdQuoteExecArg).join(' ');
  const envLines = Object.entries(env)
    .filter(keepServiceEnvEntry)
    .map(([k, v]) => systemdEnvLine(k, v))
    .join('\n');
  return `[Unit]
Description=${description}
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=${cmd}
${envLines}
Restart=on-failure
RestartSec=5
KillMode=mixed
TimeoutStopSec=${SUPERVISOR_SERVICE_STOP_TIMEOUT_SECS}

[Install]
WantedBy=default.target
`;
}

export const SUPERVISOR_SERVICE_VERB = '__service';

/** Whether a persistent supervisor service is installed for this state home. */
export function supervisorServiceInstalled(platform = osPlatform()) {
  if (platform === 'darwin') return existsSync(launchAgentPlistPath());
  if (platform === 'linux') return existsSync(systemdUserUnitPath());
  return false;
}

/**
 * Pure predicate: should `supervisor start` warn about SSH-logout teardown?
 * Only macOS over SSH without an installed service is exposed to the wedge.
 */
export function shouldWarnSshTeardown({
  platform = osPlatform(),
  env = process.env,
  installed = supervisorServiceInstalled(platform),
} = {}) {
  return platform === 'darwin' && isSshSession(env) && !installed;
}

export function warnSshTeardown(logger) {
  logger.warn('⚠ macOS + SSH: this supervisor is bound to your SSH login session.');
  logger.warn('  When you log out, macOS tears that session down and the fleet WEDGES —');
  logger.warn('  workers keep showing "running" but stop claiming jobs (the activation');
  logger.warn('  loop spins on: SDK activateJobs failed: fetch failed).');
  logger.warn('  Install a session-independent service so it survives logout:');
  logger.warn('    c8ctl nano supervisor install');
}

export function runLaunchctl(args) {
  try {
    const r = spawnSync('launchctl', args, { encoding: 'utf8', timeout: 15_000 });
    return { code: r.status, stdout: (r.stdout || '').trim(), stderr: (r.stderr || '').trim(), error: r.error };
  } catch (err) {
    return { code: null, stdout: '', stderr: '', error: err };
  }
}

export function runSystemctlUser(args) {
  try {
    const r = spawnSync('systemctl', ['--user', ...args], { encoding: 'utf8', timeout: 15_000 });
    return { code: r.status, stdout: (r.stdout || '').trim(), stderr: (r.stderr || '').trim(), error: r.error };
  } catch (err) {
    return { code: null, stdout: '', stderr: '', error: err };
  }
}

export function systemdUserAvailable() {
  return runSystemctlUser(['--version']).code === 0;
}

/**
 * Start an already-installed LaunchAgent when it is not running, so a
 * service-owned start can adopt it. `RunAtLoad` only fires at bootstrap/login and
 * `KeepAlive` is crash-only, so nothing brings the daemon back after a clean
 * `supervisor stop` — adopt-only would poll an empty socket and fail. Plain
 * `kickstart` (never `-k`) is a no-op when the service is up, so a live fleet is
 * never bounced; a service launchd no longer has loaded is re-bootstrapped from
 * its plist. `run`/`uid`/`label`/`plistPath` are injectable for deterministic tests.
 */
export function ensureLaunchAgentStarted(logger, { run = runLaunchctl, uid, label, plistPath } = {}) {
  const svcUid = uid ?? (typeof process.getuid === 'function' ? process.getuid() : 0);
  const target = launchdServiceTarget(svcUid, label ?? supervisorServiceLabel());
  let kick = run(['kickstart', target]);
  if (kick.code === 0) return true;

  // Not loaded in the domain (a `bootout` without uninstall, or a login that
  // predated the plist): reload it from disk. `bootstrap`'s own status is not the
  // verdict — an already-loaded service reports a non-zero "Input/output error" —
  // so re-enable, kick again, and let that decide.
  run(['bootstrap', launchdDomainTarget(svcUid), plistPath ?? launchAgentPlistPath()]);
  run(['enable', target]);
  kick = run(['kickstart', target]);
  if (kick.code === 0) return true;
  logger.warn(`launchctl kickstart failed: ${kick.stderr || kick.error?.message || 'unknown error'}`);
  return false;
}

/**
 * Pure policy for an uninstalled macOS+SSH start (issue #325): 'opt-out'
 * (C8CTL_NANO_NO_LAUNCHD), 'custom-home' (non-default C8CTL_NANO_HOME — never
 * auto-install), else 'install'.
 */
export function sshAutoInstallPolicy(env = process.env) {
  if (coerceBool(env.C8CTL_NANO_NO_LAUNCHD, false)) return 'opt-out';
  if (stateHomeOverridden(env)) return 'custom-home';
  return 'install';
}

/**
 * Manage durable operator secrets stored in `<stateHome>/secrets.env` (chmod 600,
 * issue #266). Readable by headless launchd/systemd workers and `host` / `file`
 * secret resolvers without touching the launchd plist or the macOS gh keyring.
 *
 * Subcommands:
 *   c8ctl nano supervisor secret set <NAME> [VALUE]   (reads stdin if VALUE omitted)
 *   c8ctl nano supervisor secret unset|rm <NAME>
 *   c8ctl nano supervisor secret list|ls              (names + path only, never values)
 *   c8ctl nano supervisor secret path
 */
export async function supervisorSecretCmd(args, { filePath = defaultSecretsFilePath(), stdin = process.stdin, logger = getLogger() } = {}) {
  const op = (args[0] || 'list').toLowerCase();
  if (op === 'path') {
    logger.info(filePath);
    return;
  }
  if (op === 'list' || op === 'ls') {
    const { secrets, exists, error, insecureMode } = readSecretsFile(filePath);
    if (error) {
      logger.error(`Failed to read secrets file ${filePath}: ${error}`);
      process.exit(1);
    }
    const keys = Object.keys(secrets).sort();
    if (!exists || keys.length === 0) {
      logger.info(`No supervisor secrets configured (${filePath}).`);
      return;
    }
    logger.info(`Supervisor secrets (${filePath}):`);
    for (const k of keys) logger.info(`  ${k}`);
    if (insecureMode) {
      logger.warn(`Secrets file ${filePath} is readable by group/other — run \`chmod 600 "${filePath}"\`.`);
    }
    return;
  }
  if (op === 'set') {
    const name = args[1];
    if (!name || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
      logger.error('Usage: c8ctl nano supervisor secret set <NAME> [VALUE]  (or pipe VALUE on stdin)');
      process.exit(1);
    }
    let value = args[2];
    if (value === undefined) {
      if (stdin.isTTY) {
        logger.error(`Provide the value via stdin (recommended, avoids shell history): printf '%s' "$TOKEN" | c8ctl nano supervisor secret set ${name}`);
        process.exit(1);
      }
      const chunks = [];
      for await (const chunk of stdin) chunks.push(chunk);
      value = Buffer.concat(chunks.map((c) => (Buffer.isBuffer(c) ? c : Buffer.from(String(c))))).toString('utf8').replace(/\r?\n$/, '');
    }
    if (!value) {
      logger.error(`Refusing to store an empty value for ${name}.`);
      process.exit(1);
    }
    try {
      updateSecretsFile(filePath, (secrets) => { secrets[name] = value; });
    } catch (err) {
      logger.error(err?.message || String(err));
      process.exit(1);
    }
    logger.info(`Stored secret ${name} in ${filePath} (chmod 600).`);
    return;
  }
  if (op === 'unset' || op === 'rm' || op === 'remove' || op === 'delete') {
    const name = args[1];
    if (!name) {
      logger.error('Usage: c8ctl nano supervisor secret unset <NAME>');
      process.exit(1);
    }
    let removed;
    try {
      removed = updateSecretsFile(filePath, (secrets, { exists }) => {
        if (!exists || !(name in secrets)) return false;
        delete secrets[name];
        return true;
      });
    } catch (err) {
      logger.error(err?.message || String(err));
      process.exit(1);
    }
    if (!removed) {
      logger.info(`Secret ${name} is not set in ${filePath}.`);
      return;
    }
    logger.info(`Removed secret ${name} from ${filePath}.`);
    return;
  }
  logger.error(`Unknown secret action "${op}". Use: set|unset|list|path`);
  process.exit(1);
}
