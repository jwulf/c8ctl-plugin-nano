// Alire (Ada/SPARK) provisioning outside the sandbox (issue #545).
//
// In the agent sandbox `alr` cannot write `XDG_RUNTIME_DIR` (/run/user/<uid>) nor the shared
// release store under `~/.local/share/alire`, so `alr build` / `gnatprove` fail. Same model as
// the Rust pin provisioning (#504): for a workspace with an `alire.toml`, the worker runs on the
// HOST, before the harness starts,
//   alr -n settings --global --set dependencies.shared false
//   alr -n toolchain --select          (only when no toolchain is selected yet)
//   alr -n update
//   alr -n build --stop-after=post-fetch
// all with a PER-JOB settings dir (`ALIRE_SETTINGS_DIR`, seeded from the host settings so the
// host toolchain selection carries over) whose dependencies are local to the workspace
// (`./alire/cache`), so the sandboxed agent only writes inside its workspace and job TMPDIR.
// The job env gets ALIRE_SETTINGS_DIR + XDG_RUNTIME_DIR pointing at those private dirs.
// Never blocks the job: a failure becomes a prompt note + NANO_ALIRE_UNAVAILABLE.

import { copyFileSync, existsSync, lstatSync, mkdirSync, accessSync, constants as fsConstants } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { runCommand } from './toolchain-provision.mjs';

/** Does `dir` hold an Alire crate (a regular, non-symlink `alire.toml`)? */
export function detectAlireCrate(dir) {
  if (!dir) return false;
  try { const st = lstatSync(join(dir, 'alire.toml')); return st.isFile() && !st.isSymbolicLink(); } catch { return false; }
}

/** The host's Alire settings dir (ALIRE_SETTINGS_DIR, else ~/.config/alire). */
export function hostAlireSettingsDir(env = process.env, home = homedir()) {
  const v = typeof env.ALIRE_SETTINGS_DIR === 'string' ? env.ALIRE_SETTINGS_DIR.trim() : '';
  return v || join(env.XDG_CONFIG_HOME?.trim() || join(home, '.config'), 'alire');
}

/** Per-job dirs, under the job TMPDIR (reaped with it). */
export function alireJobDirs(jobTmpDir) {
  if (!jobTmpDir) return null;
  return { settingsDir: join(jobTmpDir, 'alire-settings'), runtimeDir: join(jobTmpDir, 'xdg-runtime') };
}

/** The env the harness (and provisioning) gets: writable private settings + runtime dir. */
export function alireJobEnv(dirs) {
  if (!dirs) return {};
  return { ALIRE_SETTINGS_DIR: dirs.settingsDir, XDG_RUNTIME_DIR: dirs.runtimeDir };
}

/**
 * The provisioning plan (pure): the `alr` invocations to run on the host, in order.
 * `toolchainSelected` false → add `toolchain --select` (non-interactive picks the defaults).
 */
export function planAlireProvision({ toolchainSelected = false } = {}) {
  const steps = [{ name: 'settings', args: ['-n', 'settings', '--global', '--set', 'dependencies.shared', 'false'] }];
  if (!toolchainSelected) steps.push({ name: 'toolchain', args: ['-n', 'toolchain', '--select'] });
  steps.push({ name: 'update', args: ['-n', 'update'] });
  steps.push({ name: 'fetch', args: ['-n', 'build', '--stop-after=post-fetch'] });
  return steps;
}

/** Is a private /dev/shm usable on this host? null = not applicable (non-Linux). */
export function devShmAvailable({ platform = process.platform, exists = existsSync, canWrite = defaultCanWrite } = {}) {
  if (platform !== 'linux') return null;
  return exists('/dev/shm') && canWrite('/dev/shm');
}

function defaultCanWrite(p) { try { accessSync(p, fsConstants.W_OK); return true; } catch { return false; } }

/** Off switch: NANO_ALIRE_PROVISION=off. */
export function alireProvisionEnabled(env = process.env) {
  return String(env.NANO_ALIRE_PROVISION ?? '').toLowerCase() !== 'off';
}

/**
 * Provision an Alire crate in `workspaceDir`. Never throws.
 * Returns { status: 'none'|'provisioned'|'failed', env, error?, devShm }.
 */
export async function provisionAlire(workspaceDir, { jobTmpDir, signal, run = runCommand, logger = console, env = process.env, hostSettingsDir = hostAlireSettingsDir(env), shm = devShmAvailable } = {}) {
  if (!detectAlireCrate(workspaceDir)) return { status: 'none', env: {} };
  const devShm = shm();
  if (devShm === false) logger.warn?.('[alire] /dev/shm is not available on this host: gnatprove may fail with "failed to create semaphore: Permission denied" inside the sandbox (no private /dev/shm)');
  const dirs = alireJobDirs(jobTmpDir);
  if (!dirs) return { status: 'failed', env: {}, devShm, error: 'no job TMPDIR for the Alire settings/runtime dirs' };
  const jobEnv = alireJobEnv(dirs);
  try {
    mkdirSync(dirs.settingsDir, { recursive: true, mode: 0o700 });
    mkdirSync(dirs.runtimeDir, { recursive: true, mode: 0o700 });
    const hostSettings = join(hostSettingsDir, 'settings.toml');
    let toolchainSelected = false;
    if (existsSync(hostSettings)) {
      copyFileSync(hostSettings, join(dirs.settingsDir, 'settings.toml'));
      toolchainSelected = true; // the host's selection (if any) carries over; alr selects defaults otherwise
    }
    const runEnv = { ...env, ...jobEnv, TMPDIR: dirs.runtimeDir };
    for (const step of planAlireProvision({ toolchainSelected })) {
      if (signal?.aborted) return { status: 'failed', env: jobEnv, devShm, error: 'aborted' };
      const r = await run('alr', step.args, { env: runEnv, signal, cwd: workspaceDir });
      if (r.code !== 0) {
        const error = `alr ${step.args.join(' ')} failed: ${(r.stderr || r.stdout || `exit ${r.code}`).trim().split('\n').slice(-3).join(' ').slice(0, 300)}`;
        logger.warn?.(`[alire] ${error}`);
        return { status: 'failed', env: jobEnv, devShm, error };
      }
    }
    logger.info?.('[alire] crate dependencies provisioned outside the sandbox');
    return { status: 'provisioned', env: jobEnv, devShm };
  } catch (e) {
    const error = e?.message || String(e);
    logger.warn?.(`[alire] provisioning failed: ${error}`);
    return { status: 'failed', env: jobEnv, devShm, error };
  }
}

/** Harness env: the job dirs, plus NANO_ALIRE_UNAVAILABLE on failure. */
export function alireEnv(result) {
  if (!result || result.status === 'none') return {};
  return result.status === 'failed' ? { ...result.env, NANO_ALIRE_UNAVAILABLE: result.error } : { ...result.env };
}

/** Append a note to the prompt on failure / missing /dev/shm (idempotent, never mutates). */
export function withAlireNote(envelope, result) {
  if (!result || result.status === 'none' || !envelope?.task || typeof envelope.task.prompt !== 'string') return envelope;
  const lines = [];
  if (result.status === 'failed') lines.push(`- Alire dependency provisioning failed on the host: ${result.error}. Report it in your result (\`friction\`, \`summary\`).`);
  if (result.devShm === false) lines.push('- This host has no private /dev/shm: a gnatprove "failed to create semaphore" error is an environment limit, report it rather than working around it.');
  if (!lines.length || envelope.task.prompt.includes('## Alire environment')) return envelope;
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n\n## Alire environment\n${lines.join('\n')}` } };
}
