// #548: one classifier for "the settle command's outcome is unknown" (it may already have
// applied), shared by every settle path so none of them sends a fallback fail after it.

/** True when `err` (or any error in its `cause` chain) says the command's outcome is unknown. */
export function isOutcomeUnknown(err) {
  for (let e = err, i = 0; e && typeof e === 'object' && i < 10; e = e.cause, i++) {
    if (e.outcomeUnknown === true) return true;
    const tag = `${e.code ?? ''} ${e.name ?? ''}`;
    if (/outcome[_ -]?unknown/i.test(tag) || /outcome[ -]unknown/i.test(String(e.message ?? ''))) return true;
  }
  return false;
}
