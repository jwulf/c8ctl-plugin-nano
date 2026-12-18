import { delimiter } from 'node:path';

// Issue #475: a long PATH in a "gh not found" diagnostic must not push the
// remediation hints out of view (messages are truncated downstream), so callers
// show at most `max` PATH entries plus a count of the rest.
// The summary is also bounded in characters (`maxChars`, for the shown entries)
// so a few very long entries cannot do the same; an entry that alone exceeds
// the budget is cut with an ellipsis.
export const PATH_SUMMARY_MAX_DIRS = 5;
export const PATH_SUMMARY_MAX_CHARS = 160;
export function summarizePath(path, max = PATH_SUMMARY_MAX_DIRS, sep = delimiter, maxChars = PATH_SUMMARY_MAX_CHARS) {
  const dirs = String(path || '').split(sep).filter(Boolean);
  if (!dirs.length) return '(empty)';
  const shown = [];
  let len = 0;
  for (const d of dirs.slice(0, max)) {
    const add = (shown.length ? sep.length : 0) + d.length;
    if (len + add > maxChars) {
      if (!shown.length) shown.push(`${d.slice(0, Math.max(1, maxChars - 1))}…`);
      break;
    }
    shown.push(d);
    len += add;
  }
  const rest = dirs.length - shown.length;
  return rest > 0 ? `${shown.join(sep)}${sep}… (+${rest} more)` : shown.join(sep);
}
