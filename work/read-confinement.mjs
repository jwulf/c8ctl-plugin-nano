// Does this host harness really deny reads of the supervisor secret files (issue #745)?
//
// Every host job is GIVEN the list (`withLaunchDenyRead`, lib/supervisor-secret-files.mjs), but only a
// nano-coder that knows `NANO_CODER_SANDBOX_DENY_READ` (>= 1.74.0, nanobpm/nano-coder#626) and runs with
// its sandbox and read confinement on enforces it. Older releases ignore the variable silently, so the
// worker checks before it claims anything. Every doubt resolves to "not confined": the operator then
// keeps the start-up warning.

import { accessSync, constants, readFileSync, realpathSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { basename, delimiter, isAbsolute, join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { READ_CONFINED_HARNESSES, secretFilesExposureWarning, undeniableSecretFiles } from '../lib/supervisor-secret-files.mjs';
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
 */
export function sandboxSettings(toml) {
  const found = { mode: [], read_confine: [] };
  const add = (key, raw) => { if (Object.hasOwn(found, key)) found[key].push(/^\s*(["'])([\w-]*)\1/.exec(raw)?.[2] ?? '?'); };
  const bare = (s) => s.replace(/["'\s]/g, '');
  let table = '';
  let inString = false; // inside a multi-line string, where lines are text and not keys
  for (const line of String(toml).split(/\r?\n/)) {
    const toggles = (line.match(/"""|'''/g) || []).length % 2 === 1;
    if (inString) { if (toggles) inString = false; continue; }
    if (toggles) inString = true;
    if (/^\s*#/.test(line)) continue;
    const header = /^\s*\[+([^\]]+)\]/.exec(line);
    if (header) { table = bare(header[1]); continue; }
    const kv = /^\s*([^=]+?)\s*=(.*)$/.exec(line);
    if (!kv) continue;
    const key = (table ? `${table}.` : '') + bare(kv[1]);
    if (key === 'sandbox') { // inline table
      for (const m of kv[2].matchAll(/["']?(mode|read_confine)["']?\s*=([^,}]*)/g)) add(m[1], m[2]);
    } else if (key.startsWith('sandbox.')) add(key.slice('sandbox.'.length), kv[2]);
  }
  return found;
}

/** The last value of `--name VALUE` / `--name=VALUE` in `words`, or null. */
function flagValue(words, name) {
  let value = null;
  words.forEach((w, i) => {
    if (w === name) value = words[i + 1] ?? '';
    else if (w.startsWith(`${name}=`)) value = w.slice(name.length + 1);
  });
  return value;
}

/** Why nano-coder's effective sandbox settings leave reads open, or null when reads are confined. */
function sandboxGap(words, env, interactive) {
  const configPath = flagValue(words, '--config') || env.NANO_CODER_CONFIG
    || (env.XDG_CONFIG_HOME ? join(env.XDG_CONFIG_HOME, 'nano-coder', 'config.toml') : join(env.HOME || homedir(), '.config', 'nano-coder', 'config.toml'));
  if (!isAbsolute(configPath)) return 'its config path is relative, so its sandbox settings are unknown';
  let settings = { mode: [], read_confine: [] };
  try { settings = sandboxSettings(readFileSync(configPath, 'utf8')); } catch (e) {
    if (e?.code !== 'ENOENT') return `its config could not be read (${e?.code || e?.message})`;
  }
  // nano-coder's order: flag, environment, config, then on for headless runs and off on a terminal.
  const explicit = flagValue(words, '--sandbox') || env.NANO_CODER_SANDBOX;
  const modes = explicit ? [explicit] : settings.mode;
  if (!modes.length && interactive) return 'its sandbox is off by default on a terminal';
  if (!modes.every((m) => MODES_ON.has(m))) return 'its sandbox is off';
  if (!settings.read_confine.every((c) => READ_CONFINE_ON.has(c))) return 'its sandbox does not confine reads (read_confine)';
  return null;
}

/**
 * Whether the harness this command line starts enforces the launch-time read-deny list.
 * @param {{ command?: string, args?: string[], env?: Record<string, string | undefined>, terminal?: string, protocol?: string, platform?: string, run?: any }} opts
 *   `command` is the profile command (a shell line), `args` its structured switches, `env` the job's env.
 * @returns {{ harness: string, confined: boolean, reason: string | null }}
 */
export function assessReadConfinement({ command = '', args = [], env = process.env, terminal = 'pipe', protocol = 'pipe', platform = process.platform, run = spawnSync } = {}) {
  const line = String(command || '').trim();
  const own = tokenizeShellWords(line);
  const harness = basename(own[0] || '');
  const no = (reason) => ({ harness, confined: false, reason });
  if (!READ_CONFINED_HARNESSES.includes(harness)) return no(null);
  if (platform !== 'darwin' && platform !== 'linux') return no('it has no sandbox on this platform');
  // A compound or expanded line may start something else, or carry switches that can't be read here.
  if (/[;&|<>()$`\\*?{}\n]/.test(line)) return no('its command is a compound shell line');
  const exe = resolveExecutable(own[0], env);
  if (!exe) return no('its executable could not be resolved');
  if (String(env.NANO_AGENT_CLI_PROBE || '').trim().toLowerCase() === 'off') return no('its version was not checked (NANO_AGENT_CLI_PROBE=off)');
  const version = harnessVersionText(exe, env, run);
  if (!version) return no('its version could not be read');
  if (!supportsLaunchDenyRead(version)) return no(`${version.trim().split('\n')[0].slice(0, 64)} is older than ${NANO_CODER_DENY_READ_VERSION}, the first release with a launch-time read-deny option`);
  const words = [...own.slice(1), ...args.map(String)];
  const interactive = terminal === 'pty' && protocol === 'pipe' && !words.some((w) => /^(--acp|-p|--prompt(=.*)?)$/.test(w));
  const gap = sandboxGap(words, env, interactive);
  return gap ? no(gap) : { harness, confined: true, reason: null };
}

/**
 * Report, once per distinct answer, whether the harness can read the supervisor secret files. Called at
 * worker start and again per job, because a job's env, an upgrade or a config edit can change the answer.
 */
export function createSecretExposureReporter({ sandbox, logger, ...harness }) {
  const seen = new Set();
  return ({ files, env, args = harness.args }) => {
    if (sandbox && sandbox !== 'none') return;
    try {
      const a = assessReadConfinement({ ...harness, args, env });
      const warning = secretFilesExposureWarning({ ...a, sandbox, files });
      const denied = files.length - undeniableSecretFiles(files).length;
      const line = warning || `supervisor secret files: ${a.harness} is told to deny reads of ${denied} file(s) and its sandbox enforces it`;
      if (seen.has(line)) return;
      seen.add(line);
      if (warning) logger.warn(`  ${warning}`); else logger.info(`  ${line}`);
    } catch { /* advisory only */ }
  };
}
