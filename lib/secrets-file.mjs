// secrets-file: helpers shared by the work harness, supervisor and workforce. Moved from c8ctl-plugin.js.

import { chmodSync, closeSync, existsSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { getStateHome } from './paths.mjs';

// Secrets are referenced by NAME, never by value, in the model. A resolver maps
// a name → value at run time. The wrapper injects them into the child ENV, so
// values never appear in argv or `docker inspect`.
//
// Default secrets file path (`<stateHome>/secrets.env`, chmod 600, issue #266):
// gives headless launchd/systemd workers a durable, gh-keyring-independent
// secret channel that survives plugin updates and plist regeneration.
export function defaultSecretsFilePath() {
  return join(getStateHome(), 'secrets.env');
}

// Parse a secrets file (JSON object `{ "NAME": "VALUE" }` or dotenv `NAME=VALUE`
// lines with `#` comments, optional `export `, and single/double quotes).
// Non-empty string values only. Pure for unit tests.
export function parseSecretsFileContent(raw) {
  const out = {};
  if (typeof raw !== 'string') return out;
  const trimmed = raw.trim();
  if (!trimmed) return out;
  if (trimmed.startsWith('{')) {
    let parsed;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      // Never forward the parser's message: JSON syntax errors can include
      // excerpts of the input, which for a secrets file means credentials
      // leaking into resolver warnings and `supervisor secret list` output.
      throw new Error('secrets JSON file is not valid JSON');
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new Error('secrets JSON file must contain a top-level object');
    }
    for (const [k, v] of Object.entries(parsed)) {
      if (!k || typeof v !== 'string' || v === '') continue;
      out[k] = v;
    }
    return out;
  }
  for (const rawLine of raw.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const body = line.startsWith('export ') ? line.slice(7).trim() : line;
    const eq = body.indexOf('=');
    if (eq <= 0) continue;
    const key = body.slice(0, eq).trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) continue;
    let val = body.slice(eq + 1).trim();
    // Strip a trailing inline comment outside quotes: for a quoted value, cut
    // at its (unescaped) closing quote when only whitespace/`# comment` follows;
    // for an unquoted value, a `#` preceded by whitespace starts a comment.
    if (val.startsWith('"') || val.startsWith("'")) {
      const q = val[0];
      let end = -1;
      for (let i = 1; i < val.length; i++) {
        if (q === '"' && val[i] === '\\') { i++; continue; }
        if (val[i] === q) { end = i; break; }
      }
      if (end > 0 && /^\s*(#.*)?$/.test(val.slice(end + 1))) val = val.slice(0, end + 1);
    } else {
      const m = val.match(/\s#/);
      if (m) val = val.slice(0, m.index).trim();
    }
    if (val.length >= 2 && ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'")))) {
      const quote = val[0];
      val = val.slice(1, -1);
      if (quote === '"') {
        // Decode escapes in ONE pass: successive replacements would decode the
        // `n`/`r`/`t` of an escaped backslash's second char a second time
        // (e.g. `C:\\new\\token` → `C:\<LF>ew\token`), corrupting the secret on
        // a write/read round trip. A single regex pass consumes each escape
        // pair atomically, so an escaped backslash is never re-decoded.
        val = val.replace(/\\([nrt"\\])/g, (_m, c) => {
          if (c === 'n') return '\n';
          if (c === 'r') return '\r';
          if (c === 't') return '\t';
          return c; // `\"` → `"`, `\\` → `\`
        });
      }
    }
    if (val !== '') out[key] = val;
  }
  return out;
}

// Read a secrets file from disk. Returns `{ secrets, exists, error, insecureMode }`.
// Never throws; callers decide whether to warn on parse/permission issues.
export function readSecretsFile(filePath) {
  try {
    if (!existsSync(filePath)) return { secrets: {}, exists: false, error: null, insecureMode: false };
    let insecureMode = false;
    if (process.platform !== 'win32') {
      try {
        const mode = statSync(filePath).mode & 0o777;
        if ((mode & 0o077) !== 0) insecureMode = true;
      } catch { /* ignore stat error */ }
    }
    const raw = readFileSync(filePath, 'utf8');
    const secrets = parseSecretsFileContent(raw);
    return { secrets, exists: true, error: null, insecureMode };
  } catch (err) {
    return { secrets: {}, exists: existsSync(filePath), error: err?.message || String(err), insecureMode: false };
  }
}

// Atomically write a secret map to `<filePath>` in dotenv format with mode 0600.
export function writeSecretsFile(filePath, secrets) {
  const dir = dirname(filePath);
  mkdirSync(dir, { recursive: true });
  const keys = Object.keys(secrets).sort();
  const lines = [
    '# Managed by `c8ctl nano supervisor secret` (chmod 600).',
    '# One KEY=VALUE per line; readable by headless launchd/systemd workers.',
  ];
  for (const k of keys) {
    const v = String(secrets[k]);
    const escaped = v
      .replace(/\\/g, '\\\\')
      .replace(/"/g, '\\"')
      .replace(/\n/g, '\\n')
      .replace(/\r/g, '\\r')
      .replace(/\t/g, '\\t');
    lines.push(`${k}="${escaped}"`);
  }
  const tmp = `${filePath}.tmp.${process.pid}.${Date.now()}`;
  writeFileSync(tmp, `${lines.join('\n')}\n`, { encoding: 'utf8', mode: 0o600 });
  if (process.platform !== 'win32') {
    try { chmodSync(tmp, 0o600); } catch { /* best effort */ }
  }
  renameSync(tmp, filePath);
  if (process.platform !== 'win32') {
    try { chmodSync(filePath, 0o600); } catch { /* best effort */ }
  }
}


// Serialize a read-modify-write of the secrets file across processes with an
// exclusive lock file (O_EXCL). The map is re-read AFTER the lock is held so
// concurrent `set`/`unset` invocations can't drop each other's updates. A lock
// older than `staleMs` (crashed holder) is broken. `mutate(secrets)` returns
// false to skip the write. Throws on a read error or lock timeout.
export function updateSecretsFile(filePath, mutate, { timeoutMs = 10_000, staleMs = 30_000 } = {}) {
  mkdirSync(dirname(filePath), { recursive: true });
  const lockPath = `${filePath}.lock`;
  const deadline = Date.now() + timeoutMs;
  const owner = `${process.pid}:${Date.now()}:${Math.random().toString(36).slice(2)}`;
  let fd = null;
  while (fd === null) {
    try {
      fd = openSync(lockPath, 'wx', 0o600);
      writeFileSync(fd, owner);
    } catch (err) {
      if (err?.code !== 'EEXIST') throw err;
      // Never auto-delete another holder's lock: two waiters could both judge
      // the same lock stale and one would unlink the other's LIVE replacement.
      // Fail closed with manual-recovery guidance instead.
      let stale = false;
      try { stale = Date.now() - statSync(lockPath).mtimeMs > staleMs; } catch { continue; }
      if (stale) {
        throw new Error(`secrets lock ${lockPath} looks stale (older than ${Math.round(staleMs / 1000)}s); if no other \`nano secret\` command is running, remove it manually and retry`);
      }
      if (Date.now() > deadline) throw new Error(`timed out waiting for secrets lock ${lockPath}`);
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 50);
    }
  }
  try {
    const { secrets, exists, error } = readSecretsFile(filePath);
    if (error) throw new Error(`Failed to read existing secrets file ${filePath}: ${error}`);
    const changed = mutate(secrets, { exists });
    if (changed !== false) writeSecretsFile(filePath, secrets);
    return changed !== false;
  } finally {
    try { closeSync(fd); } catch { /* ignore */ }
    // Release only our own lock (identified by the owner token we wrote).
    try { if (readFileSync(lockPath, 'utf8') === owner) rmSync(lockPath, { force: true }); } catch { /* gone */ }
  }
}
