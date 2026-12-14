// SSH remote URL detection. Moved from c8ctl-plugin.js.



/** `git@host:path` / `ssh://…` — the clone authenticated through the host's SSH setup. */
export function isSshRemoteUrl(url) {
  const s = String(url ?? '').trim();
  if (/^[^/@:]+@[^/:]+:/.test(s)) return true;
  try { return new URL(s).protocol === 'ssh:'; } catch { return false; }
}
