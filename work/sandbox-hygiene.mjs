// Container disk hygiene and the per-job TMPDIR. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { spawnSync } from 'node:child_process';
import { existsSync, statSync, symlinkSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { containerEndpoint } from '../lib/cpu-affinity.mjs';
import { containerCommandEnv, containerDaemonEnv } from '../lib/memory-limits.mjs';

// ---- Disk hygiene (container sandboxes only) -------------------------------
export const CONTAINER_LABEL = 'nano.managed=1';
export const agentContainerName = (runId) => `nano-${runId}`;

export function containerEngineAvailable(engine) {
  try {
    const r = spawnSync(engine, ['version', '--format', '{{.Server.Version}}'], { encoding: 'utf8', timeout: 10_000 });
    return r.status === 0;
  } catch {
    return false;
  }
}

// Resolve the container engine's data root. Returns null when it can't be
// determined so the caller can fail OPEN (never fall back to an unrelated path
// like the OS temp dir, which would shed on the wrong filesystem's free space).
// `env` selects the daemon, as for the launch.
export function dockerRootDir(engine, { env = process.env } = {}) {
  try {
    const r = spawnSync(engine, ['info', '-f', '{{.DockerRootDir}}'], { encoding: 'utf8', timeout: 10_000, env });
    const dir = (r.stdout || '').trim();
    if (r.status === 0 && dir) return dir;
  } catch { /* fall through */ }
  return null;
}

const ENGINE_ROOT_RETRY_MS = 60_000;

/**
 * #801: `(launchEnv) => path | null`: the local data root of the daemon a launch with that env uses.
 * null = unknown: a remote daemon (its path would name an unrelated disk here), one inside a VM (the
 * path does not exist here), or one that did not answer. Asking blocks, so an answer (or a failure) is
 * reused for ENGINE_ROOT_RETRY_MS. It then expires, because `docker context use` moves new containers to
 * another daemon without changing the env. A unix:// socket needs no endpoint check, unless DOCKER_CONTEXT
 * is set too: the CLI may follow either, so both must name the same local daemon.
 */
export function createEngineRootLookup(engine, { ask = dockerRootDir, now = Date.now, exists = existsSync } = {}) {
  const known = new Map(); // daemon selection -> { root, askedAt }
  return (launchEnv) => {
    const socket = (engine === 'podman' && launchEnv.CONTAINER_HOST) || launchEnv.DOCKER_HOST || '';
    const contextToo = engine === 'docker' && String(launchEnv.DOCKER_CONTEXT ?? '').trim() !== '';
    if ((contextToo || !socket.trim().startsWith('unix://')) && containerEndpoint({ engine, env: launchEnv }) === 'unknown') return null;
    const daemonEnv = containerDaemonEnv(launchEnv);
    const key = JSON.stringify(daemonEnv);
    let entry = known.get(key);
    if (!entry || now() - entry.askedAt >= ENGINE_ROOT_RETRY_MS) {
      entry = { root: ask(engine, { env: containerCommandEnv(daemonEnv) }), askedAt: now() };
      known.set(key, entry);
    }
    return entry.root && exists(entry.root) ? entry.root : null;
  };
}

// Issue #336: per-job temp directory.
// Agent jobs (and the test suites they run) leak temp files into the shared
// `/tmp`; on a quota'd tmpfs that eventually breaks EVERY shell on the host. Each
// host job gets its own TMPDIR inside its run directory, deleted with the job.
//
// Placement: a provisioned clone gets `<workspace>/.git/nano-tmp` — inside the
// workspace the harness sandbox (nano-coder >= 1.30 `--sandbox workspace`) already
// lets the agent write (issue #335), yet outside the git worktree, so nothing
// leaked there can be `git add`ed. A repo-less job (cwd = its empty run dir) gets
// `<cwd>/.nano-tmp`; with no cwd it falls back to `<resultDir>/tmp`.
export const JOB_TMP_ENV_KEYS = Object.freeze(['TMPDIR', 'TMP', 'TEMP']);

export function jobTmpDirFor({ cwd = null, resultDir = null } = {}) {
  if (cwd) {
    try {
      if (statSync(join(cwd, '.git')).isDirectory()) return join(cwd, '.git', 'nano-tmp');
    } catch { /* not a clone */ }
    return join(cwd, '.nano-tmp');
  }
  if (resultDir) return join(resultDir, 'tmp');
  return null;
}

// AF_UNIX socket paths are capped (~104 bytes on macOS, 108 on Linux); tools that
// bind sockets under TMPDIR (test runners, our own fence/supervisor helpers) fail
// with "path too long" when the run dir is deep. When the real dir is longer than
// JOB_TMP_MAX_PATH, expose a short private symlink under the OS temp dir instead —
// the bytes still land in the run dir (so a quota'd /tmp is not filled), only the
// alias inode lives in /tmp. Returns { path, alias } (alias = symlink to remove).
export const JOB_TMP_MAX_PATH = 48;
// The alias itself must fit maxLen (in BYTES — socket limits are bytes): a long
// inherited tmpdir() is skipped in favour of /tmp, and any candidate that would
// still exceed the bound is rejected rather than handed out.
export function boundJobTmpPath(dir, { maxLen = JOB_TMP_MAX_PATH, base = tmpdir(), fallbackBases = process.platform === 'win32' ? [] : ['/tmp'], rand = () => randomBytes(6).toString('hex') } = {}) {
  if (!dir || Buffer.byteLength(dir) <= maxLen) return { path: dir, alias: null };
  const bases = [...new Set([base, ...fallbackBases].filter(Boolean))];
  for (const b of bases) {
    for (let i = 0; i < 3; i++) {
      const alias = join(b, `nj-${rand()}`);
      if (Buffer.byteLength(alias) > maxLen) break; // this base is too long: try the next
      try { symlinkSync(dir, alias, 'dir'); return { path: alias, alias }; } catch (e) { if (e?.code !== 'EEXIST') break; }
    }
  }
  return { path: dir, alias: null }; // fail open: long path beats no TMPDIR
}

// Issue #482: Go makes its module cache read-only (0555), so a job workspace
// holding one can't be removed by rmSync. `-modcacherw` makes Go write a
// deletable cache. Appended to any GOFLAGS already exported (idempotent).
export function goModCacheRwEnv(existing = '') {
  const cur = String(existing || '').trim();
  if (/(^|\s)-modcacherw(=\S*)?(\s|$)/.test(cur)) return { GOFLAGS: cur };
  return { GOFLAGS: cur ? `${cur} -modcacherw` : '-modcacherw' };
}

export function jobTmpEnv(dir) {
  if (!dir) return {};
  return Object.fromEntries(JOB_TMP_ENV_KEYS.map((k) => [k, dir]));
}

// Reap our own leaked/finished containers. Label-scoped (never touches anything
// we didn't create — safe on shared hosts, NEVER `system prune -a`), age-gated,
// and skips any run id still in flight.
export function reapAgentContainers(engine, { maxAgeMs = 0, liveRunIds = new Set() } = {}) {
  let reaped = 0;
  try {
    const fmt = '{{.ID}}\t{{.Label "nano.run"}}\t{{.State}}\t{{.CreatedAt}}';
    const r = spawnSync(engine, ['ps', '-a', '--filter', `label=${CONTAINER_LABEL}`, '--format', fmt], { encoding: 'utf8', timeout: 15_000 });
    if (r.status !== 0) return { reaped, error: (r.stderr || '').trim() || 'ps failed' };
    const now = Date.now();
    for (const line of (r.stdout || '').split('\n')) {
      if (!line.trim()) continue;
      const [id, run, state, created] = line.split('\t');
      if (run && liveRunIds.has(run)) continue; // in-flight; leave it
      if (!/exited|dead|created/i.test(state || '')) continue; // only finished/stuck
      if (maxAgeMs > 0) {
        const createdMs = Date.parse(created || '');
        if (Number.isFinite(createdMs) && now - createdMs < maxAgeMs) continue;
      }
      const rm = spawnSync(engine, ['rm', '-f', id], { timeout: 15_000 });
      if (rm.status === 0) reaped++;
    }
  } catch (err) {
    return { reaped, error: err.message };
  }
  return { reaped };
}
