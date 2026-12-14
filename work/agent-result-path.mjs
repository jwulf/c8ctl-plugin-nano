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
import { copyFileSync, statSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';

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

// Copies a result file held outside `resultDir` (in the workspace) into it, so it
// survives the workspace being reaped. Returns the path to read from.
export function collectAgentResultFile(file, resultDir) {
  const dest = join(resultDir, AGENT_RESULT_BASENAME);
  if (!file || file === dest) return file;
  try { copyFileSync(file, dest); return dest; } catch { return file; }
}
