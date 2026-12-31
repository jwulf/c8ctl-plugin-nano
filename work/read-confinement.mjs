// Does this host harness really deny reads of the supervisor secret files (issue #745)?
//
// Every host job is GIVEN the list (`withLaunchDenyRead`, lib/supervisor-secret-files.mjs), but only a
// nano-coder that knows `NANO_CODER_SANDBOX_DENY_READ` (>= 1.74.0, nanobpm/nano-coder#626) and runs with
// its sandbox and read confinement on enforces it. Older releases ignore the variable silently, so the
// worker checks before it claims anything. Every doubt resolves to "not confined": the operator then
// keeps the start-up warning.
//
// The checks run in the worker, outside any sandbox, so a job must not steer them: they run and read only
// what the worker's own configuration selects. A job env that would change that makes the answer unknown.

import { accessSync, closeSync, constants, fstatSync, openSync, readSync, realpathSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { basename, delimiter, isAbsolute, join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { READ_CONFINED_HARNESSES, secretFilesExposureWarning, undeniableSecretFiles } from '../lib/supervisor-secret-files.mjs';
import { tomlEntries } from '../lib/toml-scalars.mjs';
import { tokenizeShellWords } from './harness-shell.mjs';

/** The first nano-coder release that reads `NANO_CODER_SANDBOX_DENY_READ`. */
export const NANO_CODER_DENY_READ_VERSION = '1.74.0';

const MODES_ON = new Set(['workspace', 'workspace-write', 'read-only', 'readonly']);
const READ_CONFINE_ON = new Set(['secrets', 'workspace']);

/** Is `text` (`nano-coder --version` output) a release that supports launch-time read denies? */
export function supportsLaunchDenyRead(text) {
  const m = /^nano-coder v?(\d+)\.(\d+)\.(\d+)(-\S+)?/m.exec(String(text || ''));
  if (!m) return false;
  const min = NANO_CODER_DENY_READ_VERSION.split('.').map(Number);
  for (let i = 0; i < 3; i++) {
    const n = Number(m[i + 1]);
    if (n !== min[i]) return n > min[i];
  }
  return !m[4]; // a pre-release of the first supporting version predates it
}

/** The absolute file `command` runs, or null when that depends on the job's cwd or nothing is found. */
function resolveExecutable(command, env) {
  if (isAbsolute(command)) return command;
  if (/[\\/]/.test(command)) return null;
  for (const dir of String(env.PATH ?? '').split(delimiter)) {
    if (!isAbsolute(dir)) return null; // a relative or empty entry resolves in the job's cwd
    const p = join(dir, command);
    try { accessSync(p, constants.X_OK); if (statSync(p).isFile()) return p; } catch { /* next entry */ }
  }
  return null;
}

const versionCache = new Map();
/** `<exe> --version` output, cached until the file changes. Runs without the worker's credentials. */
function harnessVersionText(exe, env, run) {
  let key;
  try { const real = realpathSync(exe); const s = statSync(real); key = `${real}:${s.ino}:${s.size}:${s.mtimeMs}:${s.ctimeMs}`; } catch { return null; }
  if (versionCache.has(key)) return versionCache.get(key);
  const probeEnv = {};
  for (const k of ['PATH', 'HOME', 'TMPDIR', 'LANG']) if (env[k] !== undefined) probeEnv[k] = env[k];
  let out;
  try { out = run(exe, ['--version'], { env: probeEnv, encoding: 'utf8', timeout: 3_000, killSignal: 'SIGKILL', maxBuffer: 256 * 1024, stdio: ['ignore', 'pipe', 'ignore'] }); } catch { return null; }
  if (!out || out.error || out.status !== 0) return null;
  versionCache.set(key, String(out.stdout || ''));
  return versionCache.get(key);
}

/**
 * The `[sandbox]` `mode` and `read_confine` values set in nano-coder's config.toml, as lists (normally of
 * at most one entry). A value that is not a plain string is reported as `?`, which counts as "not on".
 * Throws when the file can't be parsed.
 */
export function sandboxSettings(toml) {
  const found = { mode: [], read_confine: [] };
  for (const { path, value, table } of tomlEntries(toml)) {
    if (path[0] !== 'sandbox') continue;
    if (path.length === 1) { if (!table) found.mode.push('?'); continue; } // `sandbox` is not a table
    if (Object.hasOwn(found, path[1])) found[path[1]].push(path.length === 2 && value !== undefined ? value : '?');
  }
  return found;
}

const MAX_CONFIG_BYTES = 1024 * 1024;
/** Read a config file without waiting on a writer: only a regular file of a sane size, never a FIFO or device. */
function readConfigText(path) {
  const refuse = (code) => { throw Object.assign(new Error(code), { code }); };
  if (!statSync(path).isFile()) refuse('not a regular file'); // opening a device can have side effects
  const fd = openSync(path, constants.O_RDONLY | (constants.O_NONBLOCK ?? 0)); // it may be a FIFO by now
  try {
    if (!fstatSync(fd).isFile()) refuse('not a regular file');
    const buf = Buffer.alloc(MAX_CONFIG_BYTES + 1);
    let len = 0;
    for (let n; len < buf.length && (n = readSync(fd, buf, len, buf.length - len, null)) > 0;) len += n;
    if (len > MAX_CONFIG_BYTES) refuse('too large');
    return buf.toString('utf8', 0, len);
  } finally { closeSync(fd); }
}

const NATIVE_MAGIC = new Set(['7f454c46', 'cffaedfe', 'cefaedfe', 'cafebabe', 'cafebabf']); // ELF, Mach-O (thin, universal)
/** Is the file at `exe` a native binary? A script may pass other switches or env to the program it starts. */
export function isNativeExecutable(exe) {
  let fd;
  try {
    fd = openSync(exe, constants.O_RDONLY | (constants.O_NONBLOCK ?? 0));
    const head = Buffer.alloc(4);
    return readSync(fd, head, 0, 4, 0) === 4 && NATIVE_MAGIC.has(head.toString('hex'));
  } catch { return false; } finally { if (fd !== undefined) closeSync(fd); }
}

// nano-coder's command line (`flags` and `parseArgs` in its source/app.d). Flags of its other modes
// (`--login`, `--stats`, …) are left out: a job does not run those, so they make the answer unknown.
const VALUE_FLAGS = new Set(['--model', '--config', '--prompt', '--fork', '--at', '--name', '--sandbox', '--deny-read', '--allow', '--deny', '--verbosity', '--output-style', '--decide']);
const SWITCHES = new Set(['--plan', '--no-session', '--no-hooks', '--yolo', '--web', '--no-web', '--wait-timers', '--verbose', '--acp', '--session-messages']);
const ALIASES = { '-m': '--model', '-p': '--prompt', '-v': '--verbose' };

/**
 * The flags nano-coder reads from `words`, as a map (the last value wins; a switch is `true`), or null when
 * a word is not understood. The word after a value flag is its value, whatever it looks like.
 */
export function parseNanoCoderArgs(words) {
  const flags = new Map();
  for (let i = 0; i < words.length; i++) {
    const w = words[i];
    const eq = w.startsWith('--') ? w.indexOf('=') : -1;
    const spelled = eq > 0 ? w.slice(0, eq) : w;
    const name = Object.hasOwn(ALIASES, spelled) ? ALIASES[spelled] : spelled;
    if (SWITCHES.has(name)) flags.set(name, true);
    else if (VALUE_FLAGS.has(name)) {
      if (eq <= 0 && i + 1 >= words.length) return null;
      flags.set(name, eq > 0 ? w.slice(eq + 1) : words[++i]);
    } else if (name === '--resume') { // its value is optional
      flags.set(name, eq > 0 ? w.slice(eq + 1) : i + 1 < words.length && !words[i + 1].startsWith('-') ? words[++i] : '');
    } else return null;
  }
  return flags;
}

/** Why nano-coder's effective sandbox settings leave reads open, or null when reads are confined. */
function sandboxGap(flags, env, interactive) {
  const configPath = flags.get('--config') || env.NANO_CODER_CONFIG
    || (env.XDG_CONFIG_HOME ? join(env.XDG_CONFIG_HOME, 'nano-coder', 'config.toml') : join(env.HOME || homedir(), '.config', 'nano-coder', 'config.toml'));
  if (!isAbsolute(configPath)) return 'its config path is relative, so its sandbox settings are unknown';
  let settings;
  let text = '';
  try { text = readConfigText(configPath); } catch (e) {
    if (e?.code !== 'ENOENT') return `its config could not be read (${e?.code || e?.message})`;
  }
  try { settings = sandboxSettings(text); } catch { return 'its config could not be parsed'; }
  // nano-coder's order: flag, environment, config, then on for headless runs and off on a terminal.
  const explicit = flags.get('--sandbox') || env.NANO_CODER_SANDBOX;
  const modes = explicit ? [explicit] : settings.mode;
  if (!modes.length && interactive) return 'its sandbox is off by default on a terminal';
  if (!modes.every((m) => MODES_ON.has(m))) return 'its sandbox is off';
  if (!settings.read_confine.every((c) => READ_CONFINE_ON.has(c))) return 'its sandbox does not confine reads (read_confine)';
  return null;
}

/** Variables that choose which program the command starts, or which config file it reads. */
const STEERING_ENV = /^(PATH|HOME|XDG_CONFIG_HOME|NANO_CODER_CONFIG|BASH_ENV|ENV|LD_.*|DYLD_.*)$/;

/**
 * Whether the harness this command line starts enforces the launch-time read-deny list.
 * @param {{ command?: string, args?: string[], env?: Record<string, string | undefined>, jobEnv?: Record<string, string | undefined>, terminal?: string, protocol?: string, platform?: string, run?: any, isNative?: (exe: string) => boolean }} opts
 *   `command` is the profile command (a shell line), `args` its structured switches, `env` the worker's own
 *   env (process and profile), `jobEnv` what the job adds to it (it never selects a file to run or read).
 * @returns {{ harness: string, confined: boolean, reason: string | null }}
 */
export function assessReadConfinement({ command = '', args = [], env = process.env, jobEnv = {}, terminal = 'pipe', protocol = 'pipe', platform = process.platform, run = spawnSync, isNative = isNativeExecutable } = {}) {
  const line = String(command || '').trim();
  const own = tokenizeShellWords(line);
  const harness = basename(own[0] || '');
  const no = (reason) => ({ harness, confined: false, reason });
  if (!READ_CONFINED_HARNESSES.includes(harness)) return no(null);
  if (platform !== 'darwin' && platform !== 'linux') return no('it has no sandbox on this platform');
  // A compound or expanded line may start something else, or carry switches that can't be read here.
  if (/[;&|<>()$`\\*?{}[#]|[^\S \t]/.test(line)) return no('its command is a compound shell line');
  const steered = Object.keys(jobEnv).find((k) => STEERING_ENV.test(k) && jobEnv[k] !== env[k]);
  if (steered) return no(`the job sets ${steered}, so what it runs was not checked`);
  const exe = resolveExecutable(own[0], env);
  if (!exe) return no('its executable could not be resolved');
  if (String(env.NANO_AGENT_CLI_PROBE || '').trim().toLowerCase() === 'off') return no('its version was not checked (NANO_AGENT_CLI_PROBE=off)');
  const version = harnessVersionText(exe, env, run);
  if (!version) return no('its version could not be read');
  if (!supportsLaunchDenyRead(version)) return no(`${version.trim().split('\n')[0].slice(0, 64)} is older than ${NANO_CODER_DENY_READ_VERSION}, the first release with a launch-time read-deny option`);
  // Checked after the version probe: the npm package's launcher script replaces itself with the binary on its first run.
  if (!isNative(exe)) return no('its executable is a script, which can change the sandbox switches');
  const flags = parseNanoCoderArgs([...own.slice(1), ...args.map(String)]);
  if (!flags) return no('its arguments were not understood, so its sandbox switches are unknown');
  const interactive = terminal === 'pty' && protocol === 'pipe' && !flags.has('--acp') && !flags.get('--prompt');
  const gap = sandboxGap(flags, { ...env, ...jobEnv }, interactive);
  return gap ? no(gap) : { harness, confined: true, reason: null };
}

/**
 * Report, once per distinct answer, whether the harness can read the supervisor secret files. Called at
 * worker start and again per job, because a job's env, an upgrade or a config edit can change the answer.
 */
export function createSecretExposureReporter({ sandbox, logger, ...harness }) {
  const seen = new Set();
  return ({ files, env, jobEnv = {}, args = harness.args }) => {
    if (sandbox && sandbox !== 'none') return;
    try {
      const a = assessReadConfinement({ ...harness, args, env, jobEnv });
      const warning = secretFilesExposureWarning({ ...a, sandbox, files });
      const denied = files.length - undeniableSecretFiles(files).length;
      const line = warning || `supervisor secret files: ${a.harness} is told to deny reads of ${denied} file(s) and its sandbox enforces it`;
      if (seen.has(line)) return;
      seen.add(line);
      if (warning) logger.warn(`  ${warning}`); else logger.info(`  ${line}`);
    } catch { /* advisory only */ }
  };
}
