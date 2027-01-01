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
import { realpathSync, utimesSync, closeSync, fstatSync, lstatSync, mkdtempSync, readdirSync, openSync, readFileSync, readSync, renameSync, rmSync, writeSync, constants } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomBytes } from 'node:crypto';

const lstatOrNull = (p) => { try { return lstatSync(p); } catch { return null; } };

/** Read a regular file without following a symlink (null when absent, a link, not a regular file — e.g. a FIFO — or unreadable).
 * With `maxBytes` it never reads more than that, whatever size the file reports or grows to, and throws for a larger file. */
export function readRegularFileNoFollow(path, { maxBytes } = {}) {
  let fd;
  let tooLarge = false;
  try {
    // O_NONBLOCK: opening a FIFO for reading must not block the worker's event loop; then
    // refuse anything that is not a regular file (FIFO, device, socket, directory).
    fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW || 0) | (constants.O_NONBLOCK || 0));
    if (!fstatSync(fd).isFile()) return null;
    if (maxBytes === undefined) return readFileSync(fd, 'utf8');
    const chunks = [];
    for (let left = maxBytes + 1; left > 0;) {
      const buf = Buffer.allocUnsafe(Math.min(left, 65536));
      const n = readSync(fd, buf, 0, buf.length, null);
      if (n === 0) return Buffer.concat(chunks).toString('utf8');
      chunks.push(buf.subarray(0, n));
      left -= n;
    }
    tooLarge = true;
  } catch { return null; } finally { if (fd !== undefined) try { closeSync(fd); } catch { /* ignore */ } }
  if (tooLarge) throw new Error(`${path} is larger than ${maxBytes} bytes`);
  return null;
}

const SCAN_MAX_ENTRIES = 500000;

/**
 * Review r9: git writes shared metadata in the common dir (reflogs under `logs/`, `shallow`,
 * refs, packed-refs, objects) with plain opens that follow symlinks. Rather than isolate each
 * file, refuse the fetch when ANY entry of the git metadata is a symlink or a non-regular,
 * non-directory file (FIFO, socket, device). Returns a reason string or null.
 */
// Harness-owned per-job dirs inside `.git` (TMPDIR / build output; sockets live there); git never writes them.
// FETCH_HEAD is exempt too: git writes it only in the private dir; the broker replaces the workspace one by rename.
const HARNESS_DIRS = new Set(['nano-tmp', 'nano-build', 'FETCH_HEAD']);

export function auditGitMetadataLinks(dir, { max = SCAN_MAX_ENTRIES } = {}) {
  const root = lstatOrNull(dir);
  if (!root || !root.isDirectory()) return `${dir} is not a directory`;
  const stack = [dir];
  let seen = 0;
  while (stack.length) {
    const d = stack.pop();
    let entries;
    try { entries = readdirSync(d, { withFileTypes: true }); } catch { return `could not scan ${d}`; }
    for (const e of entries) {
      if (++seen > max) return 'git metadata too large to audit';
      if (d === dir && HARNESS_DIRS.has(e.name)) continue;
      const p = join(d, e.name);
      if (e.isSymbolicLink()) return `git metadata contains a symlink (${p}); remove it`;
      if (e.isDirectory()) stack.push(p);
      else if (!e.isFile()) return `git metadata contains a non-regular file (${p}); remove it`;
    }
  }
  return null;
}

/**
 * Review r10: bind the git metadata to the provisioned store. A regular `.git/commondir` (or
 * `.git/gitdir`, or a `.git` FILE / symlink at the top level) can redirect git's common dir to
 * another host repository without any symlink, so a brokered fetch/push run with worker privileges
 * would update THAT repository's refs and objects. The provisioned workspace is a plain clone:
 * require `<workTree>/.git` to be a real directory holding no `commondir`/`gitdir` entry.
 * Returns a reason string or null.
 */
export function workspaceGitStoreRefusal(workTree) {
  if (!workTree) return 'no workspace to bind the git directory to';
  const dotGit = join(workTree, '.git');
  const st = lstatOrNull(dotGit);
  if (!st || !st.isDirectory()) return `${dotGit} is not a plain git directory (linked worktrees, gitfiles and symlinks are refused)`;
  for (const name of ['commondir', 'gitdir']) {
    if (lstatOrNull(join(dotGit, name))) return `git metadata redirects the repository store (${join(dotGit, name)}); remove it`;
  }
  return null;
}

/**
 * Issue #715 r3: the metadata safety checks a hydration fetch needs. Hydration writes objects
 * into the workspace store directly (no private git dir), so the store must be bound to the
 * workspace and carry no symlink / special file (e.g. a planted `.git/objects/pack` link).
 */
export function hydrateStoreRefusal(workTree) {
  return workspaceGitStoreRefusal(workTree) || auditGitMetadataLinks(join(workTree, '.git'));
}

/**
 * Issue #719: what a credentialed checkpoint push/fetch needs. Only the directories git writes to are audited (objects,
 * refs and their reflogs), not all of `.git`: other harness features keep links there while a job runs, and a refusal
 * costs the job its WIP checkpoint. FETCH_HEAD is not covered: the caller must keep git from writing it.
 */
export function objectStoreRefusal(workTree) {
  const bad = workspaceGitStoreRefusal(workTree) || auditGitMetadataLinks(join(workTree, '.git', 'objects'));
  if (bad) return bad;
  for (const name of ['refs', 'logs']) {
    const dir = join(workTree, '.git', name);
    const why = lstatOrNull(dir) && auditGitMetadataLinks(dir); // no `logs` before the first reflog
    if (why) return why;
  }
  return null;
}

const realOrNull = (p) => { try { return realpathSync(p); } catch { return null; } };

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
  if (workTree) {
    const why = workspaceGitStoreRefusal(workTree);
    if (why) return { refuse: why };
    const store = realOrNull(join(workTree, '.git'));
    if (!store || realOrNull(gitDir) !== store || realOrNull(commonDir) !== store) return { refuse: 'the git directory resolves outside the provisioned workspace store' };
  }
  // Review r9: the private GIT_DIR drops the per-worktree `config.worktree`, so the real fetch
  // could use a different remote than the one validated. Refuse worktree config outright.
  const wtc = localGit(['config', '--type=bool', '--get', 'extensions.worktreeConfig']);
  const wtcOut = String(wtc?.stdout || '').trim();
  if (wtc?.status !== 0 && !(wtc?.status === 1 && !wtcOut)) return { refuse: 'could not audit extensions.worktreeConfig' };
  if (wtcOut === 'true' || lstatOrNull(join(gitDir, 'config.worktree'))) return { refuse: 'repository uses per-worktree config (extensions.worktreeConfig / config.worktree); remove it' };
  for (const d of new Set([commonDir, gitDir])) {
    const bad = auditGitMetadataLinks(d);
    if (bad) return { refuse: bad };
  }
  const head = readRegularFileNoFollow(join(gitDir, 'HEAD'));
  if (head == null || !/^(ref: refs\/[^\0\n]+|[0-9a-f]{40,64})\n?$/.test(head)) return { refuse: 'the workspace HEAD is not a regular ref file' };
  let privDir;
  let prior = null;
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
    prior = readRegularFileNoFollow(join(gitDir, 'FETCH_HEAD'));
    if (prior != null) {
      const ffd = openSync(join(privDir, 'FETCH_HEAD'), 'wx', 0o600);
      try { writeSync(ffd, prior); } finally { closeSync(ffd); }
      // #549: stamp the seed with the epoch so publishFetchResult can tell whether git rewrote it,
      // whatever option spelling (abbreviation, value, last-wins) suppressed the write.
      utimesSync(join(privDir, 'FETCH_HEAD'), 0, 0);
    }
  } catch (e) {
    if (privDir) try { rmSync(privDir, { recursive: true, force: true }); } catch { /* best effort */ }
    return { refuse: `could not prepare an isolated fetch directory (${e?.message || e})` };
  }
  return { privDir, gitDir, seeded: prior != null, env: { GIT_DIR: privDir, GIT_WORK_TREE: workTree || join(gitDir, '..') } };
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
export function publishFetchResult(prep, result, warn, onTips = null) {
  // #549: report every fetched tip to a supervisor-owned record BEFORE publication, so a later
  // fetch that replaces the workspace FETCH_HEAD cannot erase what an earlier one imported.
  // The second argument says whether the tips are COMPLETE: false when the private FETCH_HEAD is
  // missing, unreadable or unparseable, or git did not rewrite it (--no-write-fetch-head / --dry-run
  // in any spelling: the seed keeps its epoch mtime), or any attempt (transport/auth retry) failed, so the caller can mark the run's provenance unverified.
  // A FAILED fetch may still have imported some refs (a non-atomic fetch updates refs one by
  // one), so its readable tips are recorded too and its provenance is always incomplete.
  if (result && onTips) {
    const text = readRegularFileNoFollow(join(prep.privDir, 'FETCH_HEAD'));
    // Whether git wrote FETCH_HEAD is read from the file itself, never inferred from the arguments:
    // an unchanged seed (still at the epoch mtime) or a missing file means the tips are unknown.
    const st = lstatOrNull(join(prep.privDir, 'FETCH_HEAD'));
    const written = !!st && st.isFile() && (!prep.seeded || st.mtimeMs > 0);
    const shas = text != null ? fetchHeadShasOf(text) : [];
    const lines = text != null ? String(text).split('\n').filter((l) => l.trim()).length : 0;
    onTips(shas, result.status === 0 && !result.anyAttemptFailed && written && text != null && shas.length === lines);
  }
  if (result?.status !== 0 || publishFetchHead(prep) !== false) return result;
  const msg = 'could not publish FETCH_HEAD into the workspace git directory';
  warn?.(msg);
  const err = String(result.stderr || '');
  return { ...result, status: 1, stderr: `${err}${err && !err.endsWith('\n') ? '\n' : ''}error: ${msg}\n` };
}

/** Object ids at the start of each FETCH_HEAD line (unparseable lines are skipped). */
export function fetchHeadShasOf(text) {
  const out = [];
  for (const line of String(text || '').split('\n')) {
    const m = /^([0-9a-f]{40}|[0-9a-f]{64})(\t|$)/.exec(line);
    if (m) out.push(m[1]);
  }
  return out;
}

export function cleanupIsolatedFetch(prep) {
  if (prep?.privDir) try { rmSync(prep.privDir, { recursive: true, force: true }); } catch { /* best effort */ }
}
