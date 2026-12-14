// Issue #335: where the agent's $AGENT_RESULT_FILE lives, and the sandbox mode
// the harness reports.
//
// nano-coder >= 1.30 runs headless/ACP jobs under `--sandbox workspace`: writes
// are confined to the job workspace (plus caches and configured `writable`
// paths). The result dir (`res-*`) is a sibling of the workspace, so a result
// file there is unwritable. nano-coder has no per-invocation writable grant, so
// the result channel goes into a path the sandbox already allows but git never
// sees: `<workspace>/.git/nano-result/result.json` for a clone (inside the
// workspace, outside the worktree, like the #336 TMPDIR), `<cwd>/.nano-result/`
// for a repo-less run dir. Without a cwd it stays in the result dir.
import { closeSync, constants as fsc, fstatSync, lstatSync, mkdirSync, realpathSync, openSync, readSync, statSync, unlinkSync, writeFileSync, writeSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, resolve, relative, sep } from 'node:path';

export const AGENT_RESULT_BASENAME = 'result.json';

export function agentResultDirFor({ cwd = null, resultDir = null } = {}) {
  if (cwd) {
    try {
      if (statSync(join(cwd, '.git')).isDirectory()) return join(cwd, '.git', 'nano-result');
    } catch { /* not a clone */ }
    return join(cwd, '.nano-result');
  }
  return resultDir || null;
}

// Creates the directory (0700) and returns the file path, or `fallback` when the
// directory cannot be created.
export function prepareAgentResultFile({ cwd = null, resultDir = null, fallback = null } = {}) {
  const dir = agentResultDirFor({ cwd, resultDir });
  if (!dir) return fallback;
  try { mkdirSync(dir, { recursive: true, mode: 0o700 }); } catch { return fallback; }
  return join(dir, AGENT_RESULT_BASENAME);
}

// nano-coder prints `nano-coder: sandbox <mode> (<source>)` on stderr at startup.
const SANDBOX_LINE = /^nano-coder: sandbox (\S+)(?: \(([^)]*)\))?\s*$/m;
export function parseHarnessSandboxMode(text) {
  if (typeof text !== 'string') return null;
  const m = SANDBOX_LINE.exec(text);
  return m ? { mode: m[1], source: m[2] || null } : null;
}

// Buffers stderr chunks into complete lines (bounded) and reports the first
// sandbox line once. A chunk boundary mid-line can never yield a truncated mode.
const MAX_PENDING_LINE = 4096;
export function createSandboxLineScanner() {
  let pending = '';
  let done = false;
  return {
    push(text) {
      if (done || typeof text !== 'string') return null;
      pending += text;
      const nl = pending.lastIndexOf('\n');
      if (nl === -1) { if (pending.length > MAX_PENDING_LINE) pending = ''; return null; }
      const complete = pending.slice(0, nl + 1);
      pending = pending.slice(nl + 1);
      if (pending.length > MAX_PENDING_LINE) pending = '';
      const sb = parseHarnessSandboxMode(complete);
      if (sb) done = true;
      return sb;
    },
  };
}

// True when `file` lies under `root` and no directory between them is a symlink
// (or missing / not a directory). The agent controls the workspace, so a planted
// symlinked ancestor would otherwise redirect a read outside it.
export function isResultPathConfined(file, root) {
  if (typeof file !== 'string' || typeof root !== 'string' || !file || !root) return false;
  const rel = relative(root, dirname(file));
  if (isAbsolute(rel) || rel === '..' || rel.startsWith(`..${sep}`)) return false;
  // The root itself must be a real directory, not a symlink to (say) a sibling
  // workspace: an agent that can replace its own cwd would otherwise redirect
  // every path beneath it.
  try {
    const st = lstatSync(root);
    if (st.isSymbolicLink() || !st.isDirectory()) return false;
  } catch { return false; }
  let cur = root;
  for (const part of rel ? rel.split(sep) : []) {
    cur = join(cur, part);
    try {
      const st = lstatSync(cur);
      if (st.isSymbolicLink() || !st.isDirectory()) return false;
    } catch { return false; }
  }
  return true;
}

// The confinement root for reading a result file before collection: the job
// workspace `cwd` when the file lies (lexically) inside it, else null (a
// worker-owned res-* path needs no confinement).
export function resultRootFor(file, cwd) {
  if (typeof file !== 'string' || typeof cwd !== 'string' || !file || !cwd) return null;
  const rel = relative(cwd, file);
  return rel && !isAbsolute(rel) && rel !== '..' && !rel.startsWith(`..${sep}`) ? cwd : null;
}

export const MAX_AGENT_RESULT_BYTES = 1_048_576;

// Copies a result file held outside `resultDir` (in the workspace) into it, so it
// survives the workspace being reaped. Returns the path to read from, or null
// when the source is unsafe (a symlink, not a regular file, or over the cap):
// the file is agent-controlled, so it is opened with O_NOFOLLOW and validated
// on the open descriptor before any byte is copied.
//
// `root` (the trusted job workspace) confines the source: O_NOFOLLOW guards only
// the final component, so every directory between `root` and the file must be a
// real directory (no symlinked `.git/nano-result` pointing outside).
function isTrustedResultDir(dir) {
  try {
    const abs = resolve(dir);
    const st = lstatSync(abs);
    if (st.isSymbolicLink() || !st.isDirectory()) return false;
    return realpathSync(abs) === join(realpathSync(dirname(abs)), basename(abs));
  } catch { return false; }
}

export function collectAgentResultFile(file, resultDir, { root = null } = {}) {
  const dest = join(resultDir, AGENT_RESULT_BASENAME);
  if (!file || file === dest) return file;
  if (root && !isResultPathConfined(file, root)) return null;
  let fd;
  try {
    fd = openSync(file, fsc.O_RDONLY | (fsc.O_NOFOLLOW || 0) | (fsc.O_NONBLOCK || 0));
  } catch (e) { return e && e.code === 'ENOENT' ? file : null; }
  try {
    const st = fstatSync(fd);
    if (!st.isFile() || st.size > MAX_AGENT_RESULT_BYTES) return null;
    const buf = Buffer.alloc(MAX_AGENT_RESULT_BYTES + 1);
    let n = 0;
    for (let r; n < buf.length && (r = readSync(fd, buf, n, buf.length - n, null)) > 0;) n += r;
    if (n > MAX_AGENT_RESULT_BYTES) return null;
    // The destination is created exclusively: an agent-planted entry (e.g. a
    // symlink to a host file) is unlinked — never followed — and O_EXCL refuses
    // one re-planted in between, so collection cannot overwrite a host file.
    // The destination directory must be a real directory, not a symlink that
    // redirects the unlink/create below outside the worker namespace (O_EXCL/
    // O_NOFOLLOW guard only the final component).
    if (!isTrustedResultDir(resultDir)) return null;
    try { unlinkSync(dest); } catch (e) { if (!e || e.code !== 'ENOENT') return null; }
    const out = openSync(dest, fsc.O_WRONLY | fsc.O_CREAT | fsc.O_EXCL | (fsc.O_NOFOLLOW || 0), 0o600);
    try { writeSync(out, buf, 0, n); } finally { closeSync(out); }
    return dest;
  } catch { return null; } finally { try { closeSync(fd); } catch { /* ignore */ } }
}
