import { delimiter } from 'node:path';

// Issue #475: a long PATH in a "gh not found" diagnostic must not push the
// remediation hints out of view (messages are truncated downstream), so callers
// show at most `max` PATH entries plus a count of the rest.
export const PATH_SUMMARY_MAX_DIRS = 5;
export function summarizePath(path, max = PATH_SUMMARY_MAX_DIRS, sep = delimiter) {
  const dirs = String(path || '').split(sep).filter(Boolean);
  if (!dirs.length) return '(empty)';
  const shown = dirs.slice(0, max).join(sep);
  return dirs.length > max ? `${shown}${sep}… (+${dirs.length - max} more)` : shown;
}
