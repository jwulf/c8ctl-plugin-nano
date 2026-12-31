// Host-side reads/writes of small files inside an agent-controlled workspace (issue #778).
// Every directory below `root` is opened without following symlinks, so a `.claude` (or `.git/info`)
// that is, or becomes, a link can never redirect an operation outside the workspace.
//
// On Linux the operation itself goes through the opened directory's descriptor
// (`/proc/self/fd/<fd>/<name>`), so swapping a component afterwards has no effect. Node has no
// openat(), so elsewhere the directory chain's identity is re-checked right before each operation:
// that rejects a planted link but leaves a very small check-to-use window.
import { closeSync, constants as fsc, existsSync, fstatSync, lstatSync, mkdirSync, openSync, readFileSync, readlinkSync, renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { join } from 'node:path';

const MAX_CONFINED_FILE_BYTES = 1_048_576;
const NOFOLLOW = fsc.O_NOFOLLOW || 0;
const HAS_FD_PATHS = process.platform === 'linux' && existsSync('/proc/self/fd');

function realDirStat(path) {
  const st = lstatSync(path);
  if (st.isSymbolicLink() || !st.isDirectory()) throw Object.assign(new Error(`not a real directory (symlink or other file): ${path}`), { code: 'EUNSAFEDIR' });
  return st;
}

const sameFile = (a, b) => a.dev === b.dev && a.ino === b.ino;

/** The identity (`{ dev, ino }`) of a real, non-symlink directory; throws otherwise. */
export function dirIdentity(path) {
  const { dev, ino } = realDirStat(path);
  return { dev, ino };
}

/**
 * Run `fn(dir)` on the directory `root/<parts…>`; `dir` offers `read(name)` (null when absent),
 * `readLink(name)` (a symlink's target text, never followed; null when absent or not a symlink),
 * `write(name, text, mode)` (atomic replace) and `remove(name)`. Throws when a component is a
 * symlink or not a directory, or when `root` is no longer the directory `rootId` names.
 * @param {string} root
 * @param {string[]} parts
 * @param {{ create?: boolean, rootId?: { dev: number, ino: number } | null, fdPaths?: boolean }} opts
 * @param {(dir: any) => any} fn
 */
export function withConfinedDir(root, parts, { create = false, rootId = null, fdPaths = HAS_FD_PATHS }, fn) {
  const fds = [];
  const chain = []; // [path, identity] of every directory, for the non-fd re-check
  const enter = (path, label) => {
    let st;
    if (fdPaths) {
      try { fds.push(openSync(path, fsc.O_RDONLY | fsc.O_DIRECTORY | NOFOLLOW)); } catch (e) {
        if (e?.code === 'ELOOP' || e?.code === 'ENOTDIR') throw Object.assign(new Error(`not a real directory (symlink or other file): ${label}`), { code: 'EUNSAFEDIR' });
        throw e;
      }
      st = fstatSync(fds[fds.length - 1]);
    } else st = realDirStat(path);
    chain.push([path, st]);
    return fdPaths ? `/proc/self/fd/${fds[fds.length - 1]}` : path;
  };
  try {
    let base = enter(root, root);
    if (rootId && !sameFile(chain[0][1], rootId)) throw Object.assign(new Error(`directory was replaced: ${root}`), { code: 'EUNSAFEDIR' });
    let label = root;
    for (const part of parts) {
      const next = join(base, part);
      label = join(label, part);
      if (create) { try { mkdirSync(next); } catch (e) { if (e?.code !== 'EEXIST') throw e; } }
      base = enter(next, label);
    }
    const at = (name) => {
      if (!fdPaths) for (const [path, id] of chain) if (!sameFile(realDirStat(path), id)) throw Object.assign(new Error(`directory was replaced: ${path}`), { code: 'EUNSAFEDIR' });
      return join(base, name);
    };
    return fn({
      read(name) {
        let fd;
        try { fd = openSync(at(name), fsc.O_RDONLY | NOFOLLOW | (fsc.O_NONBLOCK || 0)); } catch (e) { if (e?.code === 'ENOENT') return null; throw e; }
        try {
          const st = fstatSync(fd);
          if (!st.isFile() || st.size > MAX_CONFINED_FILE_BYTES) throw new Error(`not a regular file under ${MAX_CONFINED_FILE_BYTES} bytes: ${join(label, name)}`);
          return { text: readFileSync(fd, 'utf8'), mode: st.mode & 0o777 };
        } finally { closeSync(fd); }
      },
      readLink(name) { try { return readlinkSync(at(name)); } catch (e) { if (e?.code === 'ENOENT' || e?.code === 'EINVAL') return null; throw e; } },
      // A fresh file renamed over the name: an existing link (symbolic or hard) is replaced, never written through.
      write(name, text, mode = 0o600) {
        const tmp = `.${name}.${randomBytes(6).toString('hex')}.tmp`;
        const fd = openSync(at(tmp), fsc.O_WRONLY | fsc.O_CREAT | fsc.O_EXCL | NOFOLLOW, mode);
        try { try { writeFileSync(fd, text); } finally { closeSync(fd); } renameSync(at(tmp), at(name)); } catch (e) {
          try { unlinkSync(at(tmp)); } catch { /* best effort */ }
          throw e;
        }
      },
      remove(name) { try { unlinkSync(at(name)); } catch (e) { if (e?.code !== 'ENOENT') throw e; } },
    });
  } finally { for (const fd of fds) { try { closeSync(fd); } catch { /* ignore */ } } }
}
