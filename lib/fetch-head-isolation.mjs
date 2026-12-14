// Brokered `git fetch` metadata isolation (issue #505, review round 5).
//
// The host git of a brokered fetch runs with the worker's privileges inside an agent-writable
// `.git`. Git truncates and rewrites `$GIT_DIR/FETCH_HEAD` with a plain fopen, which follows a
// symlink: an agent could point `.git/FETCH_HEAD` at a worker-only file and have an allowed
// fetch overwrite it. So the host fetch writes FETCH_HEAD into a PRIVATE per-worktree git dir
// (GIT_DIR = a worker-owned temp dir holding only HEAD and a `commondir` pointing at the
// workspace's real object/ref store), and the broker publishes the result into the workspace by creating a new
// file exclusively (never following a link) and renaming it over `FETCH_HEAD` — a rename
// replaces a symlink instead of writing through it, so a swap during the fetch changes nothing.
import { closeSync, fstatSync, lstatSync, mkdtempSync, openSync, readFileSync, renameSync, rmSync, writeSync, constants } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomBytes } from 'node:crypto';

const lstatOrNull = (p) => { try { return lstatSync(p); } catch { return null; } };

/** Read a regular file without following a symlink (null when absent, a link, not a regular file — e.g. a FIFO — or unreadable). */
export function readRegularFileNoFollow(path) {
  let fd;
  try {
    // O_NONBLOCK: opening a FIFO for reading must not block the worker's event loop; then
    // refuse anything that is not a regular file (FIFO, device, socket, directory).
    fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW || 0) | (constants.O_NONBLOCK || 0));
    if (!fstatSync(fd).isFile()) return null;
    return readFileSync(fd, 'utf8');
  } catch { return null; } finally { if (fd !== undefined) try { closeSync(fd); } catch { /* ignore */ } }
}

/**
 * Prepare a private git dir for one host fetch. `localGit(args)` runs credential-free git in the
 * workspace. Returns `{ env, privDir, gitDir }` (env to layer onto the fetch env), `{ skip: true }`
 * when the fetch writes no FETCH_HEAD, or `{ refuse }` (fail closed).
 */
export function prepareIsolatedFetch(localGit, fetchArgs = [], { workTree, _tmp = tmpdir() } = {}) {
  // Always isolate (review r6): git's last-wins boolean parsing means a raw `--no-write-fetch-head`
  // / `--dry-run` can be re-enabled by a later `--write-fetch-head` / `--no-dry-run`.
  void fetchArgs;
  const q = (args) => { const r = localGit(args); return r?.status === 0 ? String(r.stdout || '').trim() : ''; };
  const gitDir = q(['rev-parse', '--absolute-git-dir']);
  const commonDir = q(['rev-parse', '--path-format=absolute', '--git-common-dir']);
  if (!gitDir || !commonDir) return { refuse: 'could not resolve the workspace git directory' };
  const head = readRegularFileNoFollow(join(gitDir, 'HEAD'));
  if (head == null || !/^(ref: refs\/[^\0\n]+|[0-9a-f]{40,64})\n?$/.test(head)) return { refuse: 'the workspace HEAD is not a regular ref file' };
  let privDir;
  try {
    privDir = mkdtempSync(join(_tmp, 'nano-fetchdir-'));
    const fd = openSync(join(privDir, 'HEAD'), 'wx', 0o600);
    try { writeSync(fd, head.endsWith('\n') ? head : `${head}\n`); } finally { closeSync(fd); }
    // A `commondir` file (as in a linked worktree), not GIT_COMMON_DIR: with the env var git 2.43
    // writes remote-tracking refs into the private dir instead of the shared ref store.
    const cfd = openSync(join(privDir, 'commondir'), 'wx', 0o600);
    try { writeSync(cfd, `${commonDir}\n`); } finally { closeSync(cfd); }
    // Seed FETCH_HEAD (no-follow, regular files only) so `--append` keeps earlier entries and
    // a no-write/dry-run fetch republishes it unchanged; git truncates it itself otherwise.
    const prior = readRegularFileNoFollow(join(gitDir, 'FETCH_HEAD'));
    if (prior != null) {
      const ffd = openSync(join(privDir, 'FETCH_HEAD'), 'wx', 0o600);
      try { writeSync(ffd, prior); } finally { closeSync(ffd); }
    }
  } catch (e) {
    if (privDir) try { rmSync(privDir, { recursive: true, force: true }); } catch { /* best effort */ }
    return { refuse: `could not prepare an isolated fetch directory (${e?.message || e})` };
  }
  return { privDir, gitDir, env: { GIT_DIR: privDir, GIT_WORK_TREE: workTree || join(gitDir, '..') } };
}

/**
 * Publish the private FETCH_HEAD into the workspace git dir by exclusive create + rename.
 * Returns true when published, null when the fetch produced no FETCH_HEAD (nothing to publish),
 * false when publication failed.
 */
export function publishFetchHead({ privDir, gitDir }) {
  if (!lstatOrNull(join(privDir, 'FETCH_HEAD'))) return null;
  const text = readRegularFileNoFollow(join(privDir, 'FETCH_HEAD'));
  if (text == null) return false;
  const tmp = join(gitDir, `.nano-FETCH_HEAD-${randomBytes(6).toString('hex')}`);
  let fd;
  try {
    fd = openSync(tmp, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | (constants.O_NOFOLLOW || 0), 0o644);
    writeSync(fd, text);
    closeSync(fd); fd = undefined;
    renameSync(tmp, join(gitDir, 'FETCH_HEAD'));
    return true;
  } catch {
    if (fd !== undefined) try { closeSync(fd); } catch { /* ignore */ }
    if (lstatOrNull(tmp)) try { rmSync(tmp, { force: true }); } catch { /* ignore */ }
    return false;
  }
}

/** After a successful fetch, publish FETCH_HEAD; a failed publication turns the result into a failure. */
export function publishFetchResult(prep, result, warn) {
  if (result?.status !== 0 || publishFetchHead(prep) !== false) return result;
  const msg = 'could not publish FETCH_HEAD into the workspace git directory';
  warn?.(msg);
  const err = String(result.stderr || '');
  return { ...result, status: 1, stderr: `${err}${err && !err.endsWith('\n') ? '\n' : ''}error: ${msg}\n` };
}

export function cleanupIsolatedFetch(prep) {
  if (prep?.privDir) try { rmSync(prep.privDir, { recursive: true, force: true }); } catch { /* best effort */ }
}
