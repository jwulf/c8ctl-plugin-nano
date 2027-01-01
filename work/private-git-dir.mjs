// A git directory the agent cannot write, for host git that reads the agent's worktree (issue #840).
//
// Git runs the filter drivers its config names. Listing the drivers of `.git/config` and switching them off by name
// leaves a window in which a running agent adds another one. So such commands do not read `.git/config` at all: they get
// a throwaway GIT_DIR (in the worker's temp directory), get only the inert settings below, copied as values, and use the workspace for its files and its object store only.

import { lstatSync, mkdirSync, mkdtempSync, opendirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readRegularFileNoFollow } from '../lib/fetch-head-isolation.mjs';

// What decides which files git sees and how it stores them. Nothing here names a program, and nothing may be added that does.
const INERT_KEYS = ['core.filemode', 'core.symlinks', 'core.ignorecase', 'core.precomposeunicode', 'core.trustctime', 'core.checkstat',
  'core.autocrlf', 'core.eol', 'core.excludesfile', 'core.attributesfile', 'core.sparsecheckout', 'core.sparsecheckoutcone', 'extensions.objectformat'];
// The agent writes what is read here, and the worker reads it on its event loop: everything has a limit, and a workspace
// beyond it gets no checkpoint. (Leaving the file out instead would let ignored files into the snapshot.)
export const MAX_METADATA_BYTES = 4 * 1024 * 1024;
const MAX_STORE_ENTRIES = 10000;
const PROMISOR = /^(remote\..*\.promisor|extensions\.partialclone)$/s;

/** `git config` arguments (run in the workspace) whose output `privateSettings` reads. */
export const INERT_CONFIG_ARGS = Object.freeze(['config', '-z', '--show-scope', '--get-regexp',
  `^(${INERT_KEYS.join('|').replaceAll('.', '\\.')}|remote\\..*\\.promisor|extensions\\.partialclone)$`]);

const sqQuote = (s) => `'${s.replace(/['!]/g, "'\\$&'")}'`; // as git quotes: `'` and `!` end the quotes for a moment

/**
 * From the workspace's settings, in git's order of precedence: `{ config, parameters }`. `config` is the text of the
 * private config file. `parameters` is `inherited` (the env's GIT_CONFIG_PARAMETERS) followed by the value in force of
 * every inert setting. They go there, and not into the file, because git still reads the host's config and environment
 * without the `includeIf` entries (`gitdir:`, `onbranch:`) that match only the workspace: what such an entry overrides
 * would come back. GIT_CONFIG_PARAMETERS beats all other config, GIT_CONFIG_COUNT entries included, and its last entry wins.
 */
export function privateSettings(stdout, inherited) {
  const fields = String(stdout || '').split('\0');
  const out = ['[core]\n\trepositoryformatversion = 1\n\tbare = false\n'];
  const inForce = new Map();
  let promisor = false;
  for (let i = 0; i + 1 < fields.length; i += 2) {
    const nl = fields[i + 1].indexOf('\n');
    const key = nl < 0 ? fields[i + 1] : fields[i + 1].slice(0, nl);
    const value = nl < 0 ? 'true' : fields[i + 1].slice(nl + 1); // a key without `=` is true
    if (PROMISOR.test(key)) { promisor ||= !/^(false|no|off|0|)$/i.test(value); continue; }
    if (!INERT_KEYS.includes(key)) continue;
    if (!key.startsWith('extensions.')) { inForce.set(key, value); continue; }
    // Git reads `extensions.*` only from the repository's own config file; a copy from elsewhere would put it in force.
    if (fields[i] !== 'local' && fields[i] !== 'worktree') continue;
    const [section, name] = key.split('.');
    out.push(`[${section}]\n\t${name} = "${value.replace(/["\\]/g, '\\$&').replaceAll('\n', '\\n')}"\n`);
  }
  // Tells git that a missing object is expected in a partial clone. No URL, so there is nothing to fetch it from.
  if (promisor) out.push('[remote "origin"]\n\tpromisor = true\n');
  const parameters = [...(inherited ? [inherited] : []), ...[...inForce].map(([k, v]) => sqQuote(`${k}=${v}`))].join(' ');
  return { config: out.join(''), parameters: parameters || undefined };
}

function sharedIndexes(store) {
  let dir;
  try { dir = opendirSync(store); } catch { return []; } // git reports it
  const names = [];
  try {
    let seen = 0;
    for (let e = dir.readSync(); e; e = dir.readSync()) {
      if (++seen > MAX_STORE_ENTRIES) throw new Error(`${store} has more than ${MAX_STORE_ENTRIES} entries`);
      if (/^sharedindex\.[0-9a-f]+$/.test(e.name)) names.push(e.name);
    }
  } finally { dir.closeSync(); }
  return names;
}

/**
 * A metadata file's text, or null only when it is absent. Anything present that cannot be copied as a regular file (a
 * symlink, a FIFO, a directory, unreadable) throws: leaving it out would silently drop ignore or sparse rules.
 */
export function readMetadata(path) {
  try { lstatSync(path); } catch (err) {
    if (err?.code === 'ENOENT' || err?.code === 'ENOTDIR') return null;
    throw new Error(`cannot inspect ${path}: ${err?.code || err}`);
  }
  const text = readRegularFileNoFollow(path, { maxBytes: MAX_METADATA_BYTES });
  if (text == null) throw new Error(`${path} is not a readable regular file`);
  return text;
}

/**
 * Create the directory. `head` is the commit of the workspace's HEAD, '' when unborn. Returns `{ env, remove() }`; `env`
 * names the workspace's own index, which a caller's GIT_INDEX_FILE replaces.
 */
export function createPrivateGitDir({ workTree, head, config }) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-gitdir-'));
  const remove = () => { try { rmSync(dir, { recursive: true, force: true }); } catch { /* best effort */ } };
  try {
    const store = join(workTree, '.git');
    mkdirSync(join(dir, 'refs'));
    mkdirSync(join(dir, 'info'));
    writeFileSync(join(dir, 'config'), config);
    writeFileSync(join(dir, 'HEAD'), head ? `${head}\n` : 'ref: refs/heads/unborn\n');
    for (const name of ['info/exclude', 'info/attributes', 'info/sparse-checkout', 'shallow']) {
      const text = readMetadata(join(store, name));
      if (text != null) writeFileSync(join(dir, name), text);
    }
    // A split index names a second file, which git looks for in GIT_DIR.
    for (const n of sharedIndexes(store)) try { symlinkSync(join(store, n), join(dir, n)); } catch { /* git reports it */ }
    return { remove, env: { GIT_DIR: dir, GIT_COMMON_DIR: undefined, GIT_WORK_TREE: workTree, GIT_OBJECT_DIRECTORY: join(store, 'objects'), GIT_INDEX_FILE: join(store, 'index') } };
  } catch (err) {
    remove();
    throw err;
  }
}
