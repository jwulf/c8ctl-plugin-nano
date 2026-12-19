// Issue #431: isolate agent jobs from the host's c8ctl data dir.
//
// Agent jobs run arbitrary code under test (`npm test`, …) on the worker host. A
// careless test once deleted the host's real c8ctl `profiles.json`/`plugins.json`/
// `session.json` (camunda/c8ctl#735). So every host job gets a private, empty
// `C8CTL_DATA_DIR` under its run dir (the worker itself keeps the real dir — only
// the harness subprocess tree is redirected), and the host's real files are
// fingerprinted before and after each job: a change is logged loudly naming the
// job, and a DELETED file is restored from the pre-job snapshot. Modified files
// are only reported, never reverted: the operator (or the worker) may change
// them legitimately while a job runs (`c8ctl use profile`, `c8 upgrade plugin`).
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync, linkSync, rmSync, copyFileSync, readdirSync, statSync, realpathSync } from 'node:fs';
import { mkdir as mkdirAsync, copyFile as copyFileAsync, readdir as readdirAsync, stat as statAsync, realpath as realpathAsync } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';

export const C8CTL_STATE_FILES = Object.freeze(['profiles.json', 'plugins.json', 'session.json']);

/** The host's real c8ctl data dir, mirroring c8ctl's own resolution. */
export function hostC8ctlDataDir({ env = process.env, platform = process.platform, home = homedir() } = {}) {
  if (env.C8CTL_DATA_DIR) return resolve(env.C8CTL_DATA_DIR);
  if (platform === 'darwin') return join(home, 'Library', 'Application Support', 'c8ctl');
  if (platform === 'win32') return join(env.APPDATA || join(home, 'AppData', 'Roaming'), 'c8ctl');
  return join(env.XDG_CONFIG_HOME || join(home, '.config'), 'c8ctl');
}

/** Per-job data dir: beside the result file (outside any repo clone), reaped with it. */
export function jobC8ctlDataDirFor({ resultDir = null } = {}) {
  return resultDir ? join(resultDir, 'c8ctl-data') : null;
}

/** Create the (empty) per-job dir and return its env patch; {} when unavailable. */
export function prepareJobC8ctlDataDir(dir, { hostDir = null } = {}) {
  if (!dir) return {};
  try { mkdirSync(dir, { recursive: true, mode: 0o700 }); } catch { return {}; }
  // Plugin discovery: c8ctl finds managed plugins via <dataDir>/plugins.json +
  // <dataDir>/plugins/node_modules. Give the job a COPY of the registry (its
  // edits/deletes never reach the host) and a COPY of the installed plugin code
  // (never a link, and symlinks inside are DEREFERENCED: a writable link, e.g. an npm-linked plugin, would let job code modify host plugins), so `c8 nano …` still resolves. Credentials/session stay isolated. Best effort.
  if (hostDir && resolve(hostDir) !== resolve(dir)) {
    try { if (existsSync(join(hostDir, 'plugins.json'))) copyFileSync(join(hostDir, 'plugins.json'), join(dir, 'plugins.json')); } catch { /* best effort */ }
    try { if (existsSync(join(hostDir, 'plugins'))) copyTreeDereferenced(join(hostDir, 'plugins'), join(dir, 'plugins')); } catch { /* best effort */ }
  }
  return { C8CTL_DATA_DIR: dir };
}

/**
 * Copy a tree, materialising EVERY symlink (nested ones included — fs.cpSync's
 * `dereference` only follows the top-level source) as real files/dirs, so the
 * copy contains no link back to host code. Cycles (a link to an ancestor) are
 * skipped; dangling links and unreadable entries are skipped (best effort).
 */
export function copyTreeDereferenced(src, dst, seen = new Set()) {
  let real; let st;
  try { real = realpathSync(src); st = statSync(real); } catch { return; }
  if (st.isDirectory()) {
    if (seen.has(real)) return;
    seen.add(real);
    mkdirSync(dst, { recursive: true });
    let names = [];
    try { names = readdirSync(real); } catch { names = []; }
    for (const n of names) copyTreeDereferenced(join(src, n), join(dst, n), seen);
    seen.delete(real);
  } else if (st.isFile()) {
    try { copyFileSync(real, dst); } catch { /* best effort */ }
  }
}

/**
 * Async, cancellable variant of prepareJobC8ctlDataDir used by the worker: the
 * plugin-tree copy can be large (native binaries, npm-linked checkouts), so it
 * must never block the event loop (lease heartbeats, abort handling). On abort
 * the copy stops early and `{ aborted: true }` is returned (no env patch); the
 * caller's abort gate then handles the job. Each job still gets its own copy.
 */
export async function prepareJobC8ctlDataDirAsync(dir, { hostDir = null, signal = null } = {}) {
  if (!dir) return {};
  try { await mkdirAsync(dir, { recursive: true, mode: 0o700 }); } catch { return {}; }
  if (hostDir && resolve(hostDir) !== resolve(dir)) {
    try { if (existsSync(join(hostDir, 'plugins.json'))) await copyFileAsync(join(hostDir, 'plugins.json'), join(dir, 'plugins.json')); } catch { /* best effort */ }
    try { if (existsSync(join(hostDir, 'plugins'))) await copyTreeDereferencedAsync(join(hostDir, 'plugins'), join(dir, 'plugins'), { signal }); } catch { /* best effort */ }
  }
  if (signal?.aborted) return { aborted: true };
  return { C8CTL_DATA_DIR: dir };
}

/** Async, abortable copyTreeDereferenced (same semantics: every symlink materialised). */
export async function copyTreeDereferencedAsync(src, dst, { signal = null, seen = new Set() } = {}) {
  if (signal?.aborted) return;
  let real; let st;
  try { real = await realpathAsync(src); st = await statAsync(real); } catch { return; }
  if (st.isDirectory()) {
    if (seen.has(real)) return;
    seen.add(real);
    await mkdirAsync(dst, { recursive: true });
    let names = [];
    try { names = await readdirAsync(real); } catch { names = []; }
    for (const n of names) {
      if (signal?.aborted) break;
      await copyTreeDereferencedAsync(join(src, n), join(dst, n), { signal, seen });
    }
    seen.delete(real);
  } else if (st.isFile()) {
    try { await copyFileAsync(real, dst); } catch { /* best effort */ }
  }
}

/** { file: { exists, hash, content } } for the tracked state files. Never throws. */
export function fingerprintC8ctlState(dir, { files = C8CTL_STATE_FILES } = {}) {
  const out = {};
  for (const f of files) {
    const p = join(dir, f);
    let content = null;
    let readError = false;
    try { if (existsSync(p)) content = readFileSync(p); } catch { content = null; readError = true; }
    out[f] = content === null
      ? { exists: false, hash: null, content: null, ...(readError ? { readError: true } : {}) }
      : { exists: true, hash: createHash('sha256').update(content).digest('hex'), content };
  }
  return out;
}

/** [{ file, change: 'deleted'|'modified'|'created' }] between two fingerprints. */
export function diffC8ctlState(before, after) {
  const changes = [];
  for (const f of Object.keys(before || {})) {
    const b = before[f]; const a = after?.[f];
    if (!a) continue;
    if (b.exists && !a.exists) changes.push({ file: f, change: 'deleted' });
    else if (!b.exists && a.exists) changes.push({ file: f, change: 'created' });
    else if (b.exists && a.exists && b.hash !== a.hash) changes.push({ file: f, change: 'modified' });
  }
  return changes;
}

/**
 * Compare the host dir against a pre-job snapshot; restore deleted files and
 * return { changes, restored }. Best effort, never throws.
 */
export function checkC8ctlTamper(dir, before, { restore = true, _beforePublish } = {}) {
  if (!dir || !before) return { changes: [], restored: [] };
  const changes = diffC8ctlState(before, fingerprintC8ctlState(dir, { files: Object.keys(before) }));
  const restored = [];
  if (restore) {
    for (const c of changes) {
      if (c.change !== 'deleted') continue;
      try {
        mkdirSync(dir, { recursive: true, mode: 0o700 });
        const p = join(dir, c.file); const tmp = `${p}.nano-restore-${process.pid}`;
        writeFileSync(tmp, before[c.file].content, { mode: 0o600 });
        // Publish only if still absent: link() fails with EEXIST rather than
        // clobbering a file recreated concurrently after the fingerprint.
        if (_beforePublish) _beforePublish(c.file); // test seam: race window
        try { linkSync(tmp, p); restored.push(c.file); } finally { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } }
      } catch { /* reported as not restored */ }
    }
  }
  return { changes, restored };
}

export function c8ctlTamperMessage({ jobType, jobKey, repo, dir, changes, restored }) {
  const list = changes.map((c) => `${c.file} ${c.change}${restored.includes(c.file) ? ' (restored)' : ''}`).join(', ');
  return `[${jobType}] job ${jobKey}${repo ? ` (${repo})` : ''}: HOST c8ctl STATE CHANGED during the job in ${dir}: ${list}. Agent jobs get a private C8CTL_DATA_DIR; something reached the host's real c8ctl dir (or it was changed concurrently) — check it.`;
}
