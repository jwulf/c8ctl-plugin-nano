// A git directory the agent cannot write, for host git that reads the agent's worktree (issue #840).
//
// Git runs the filter drivers its config names. Listing the drivers of `.git/config` and switching them off by name
// leaves a window in which a running agent adds another one. So such commands do not read `.git/config` at all: they get
// a throwaway GIT_DIR (in the worker's temp directory) whose config holds only the inert settings below, copied as
// values, and use the workspace for its files and its object store only.

import { mkdirSync, mkdtempSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readRegularFileNoFollow } from '../lib/fetch-head-isolation.mjs';

// What decides which files git sees and how it stores them. Nothing here names a program, and nothing may be added that does.
const INERT_KEYS = ['core.filemode', 'core.symlinks', 'core.ignorecase', 'core.precomposeunicode', 'core.trustctime', 'core.checkstat',
  'core.autocrlf', 'core.eol', 'core.excludesfile', 'core.attributesfile', 'core.sparsecheckout', 'core.sparsecheckoutcone', 'extensions.objectformat'];
const PROMISOR = /^(remote\..*\.promisor|extensions\.partialclone)$/s;

/** `git config` arguments (run in the workspace) whose output `privateConfig` reads. */
export const INERT_CONFIG_ARGS = Object.freeze(['config', '-z', '--show-scope', '--get-regexp',
  `^(${INERT_KEYS.join('|').replaceAll('.', '\\.')}|remote\\..*\\.promisor|extensions\\.partialclone)$`]);

/** The text of the private config file. Only the repository's own scopes are copied: git still reads the host's. */
export function privateConfig(stdout) {
  const fields = String(stdout || '').split('\0');
  const out = ['[core]\n\trepositoryformatversion = 1\n\tbare = false\n'];
  let promisor = false;
  for (let i = 0; i + 1 < fields.length; i += 2) {
    if (fields[i] !== 'local' && fields[i] !== 'worktree') continue;
    const nl = fields[i + 1].indexOf('\n');
    const key = nl < 0 ? fields[i + 1] : fields[i + 1].slice(0, nl);
    const value = nl < 0 ? 'true' : fields[i + 1].slice(nl + 1); // a key without `=` is true
    if (PROMISOR.test(key)) { promisor ||= !/^(false|no|off|0|)$/i.test(value); continue; }
    if (!INERT_KEYS.includes(key)) continue;
    const [section, name] = key.split('.');
    out.push(`[${section}]\n\t${name} = "${value.replace(/["\\]/g, '\\$&').replaceAll('\n', '\\n')}"\n`);
  }
  // Tells git that a missing object is expected in a partial clone. No URL, so there is nothing to fetch it from.
  if (promisor) out.push('[remote "origin"]\n\tpromisor = true\n');
  return out.join('');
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
      const text = readRegularFileNoFollow(join(store, name));
      if (text != null) writeFileSync(join(dir, name), text);
    }
    // A split index names a second file, which git looks for in GIT_DIR.
    let names = [];
    try { names = readdirSync(store).filter((n) => /^sharedindex\.[0-9a-f]+$/.test(n)); } catch { /* git reports it */ }
    for (const n of names) try { symlinkSync(join(store, n), join(dir, n)); } catch { /* git reports it */ }
    return { remove, env: { GIT_DIR: dir, GIT_COMMON_DIR: undefined, GIT_WORK_TREE: workTree, GIT_OBJECT_DIRECTORY: join(store, 'objects'), GIT_INDEX_FILE: join(store, 'index') } };
  } catch (err) {
    remove();
    throw err;
  }
}
