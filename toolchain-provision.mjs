// Pinned toolchain provisioning (issue #504).
//
// A sandboxed agent cannot install a repo's pinned toolchain itself (e.g. rustup
// auto-install: `~/.rustup` read-only and/or the dist server unreachable), so it
// silently builds with a different toolchain than CI. The worker therefore reads
// the repo's pin files after checkout and installs the pinned toolchain on the
// HOST, outside the sandbox, before the harness starts.
//
// Generic mechanism + a small provider table (TOOLCHAIN_PROVIDERS). Rust first;
// other ecosystems (.nvmrc, .tool-versions, go.mod toolchain, .python-version)
// add one entry each. Everything that reaches argv is validated first, so a
// crafted pin file cannot inject arguments. Failures never block the job: they
// become a prompt note + env var so the agent tells the operator instead of
// quietly building with `+stable`.

import { lstatSync, openSync, readSync, fstatSync, closeSync, mkdirSync, rmdirSync, rmSync, renameSync, linkSync, statSync, readFileSync, writeFileSync, constants as fsConstants } from 'node:fs';
import { userInfo } from 'node:os';
import { randomBytes } from 'node:crypto';
import { join, isAbsolute, resolve as resolvePath } from 'node:path';
import { accessSync } from 'node:fs';
import { spawn } from 'node:child_process';

/** Accepts `1.x.y`, `1.x`, `stable`, `beta`, `nightly`, `nightly-YYYY-MM-DD` (and beta-date). */
export const RUST_CHANNEL_RE = /^(?:1\.\d{1,4}(?:\.\d{1,4})?|stable|beta(?:-\d{4}-\d{2}-\d{2})?|nightly(?:-\d{4}-\d{2}-\d{2})?)$/;
const RUST_COMPONENT_RE = /^[a-z][a-z0-9_-]{0,63}$/;
const RUST_TARGET_RE = /^[a-z0-9][a-z0-9_.-]{0,99}$/;

export function validRustChannel(ch) { return typeof ch === 'string' && RUST_CHANNEL_RE.test(ch); }

/** Parse a TOML string-array body strictly: only quoted strings, commas, whitespace. null = malformed. */
function parseStringArray(val) {
  const m = /^\[(.*)\]$/s.exec(val.trim());
  if (!m) return null;
  const out = [];
  const re = /\s*(?:"([^"\\]*)"|'([^']*)')\s*(,|$)/y;
  let body = m[1].trim();
  if (!body) return out;
  let pos = 0;
  while (pos < body.length) {
    re.lastIndex = pos;
    const t = re.exec(body);
    if (!t) return null;
    out.push(t[1] ?? t[2]);
    pos = re.lastIndex;
    if (!t[3]) break;
    if (/^\s*$/.test(body.slice(pos))) break; // trailing comma
  }
  return pos >= body.length || /^\s*$/.test(body.slice(pos)) ? out : null;
}

/** Strip a `#` comment that is not inside a quoted string. */
function stripComment(line) {
  let q = null;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (q) { if (c === q) q = null; } else if (c === '"' || c === "'") q = c; else if (c === '#') return line.slice(0, i);
  }
  return line;
}

/**
 * Minimal TOML reader for the `[toolchain]` table: strings and string arrays only.
 * Bare and quoted keys are recognised; a value of the wrong shape for a known key is an error
 * (never silently dropped), so provisioning cannot report success for a pin rustup rejects.
 */
function parseToolchainToml(text) {
  const out = {};
  let section = '';
  const lines = text.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const line = stripComment(lines[i]).trim();
    if (!line) continue;
    const sec = /^\[\s*(?:"([^"]+)"|'([^']+)'|([^\]\s]+))\s*\]$/.exec(line);
    if (sec) { section = sec[1] ?? sec[2] ?? sec[3]; continue; }
    if (section !== 'toolchain') continue;
    const kv = /^(?:"([^"]*)"|'([^']*)'|([A-Za-z0-9_-]+))\s*=\s*(.*)$/.exec(line);
    if (!kv) continue;
    const key = kv[1] ?? kv[2] ?? kv[3];
    let val = kv[4];
    const isList = key === 'components' || key === 'targets';
    if (val.startsWith('[')) {
      while (!val.includes(']') && i + 1 < lines.length) val += ' ' + stripComment(lines[++i]).trim();
      const arr = parseStringArray(val);
      if (isList && arr === null) return { error: `malformed ${key} array in pin file` };
      if (arr !== null) out[key] = arr;
    } else {
      const s = /^(?:"([^"\\]*)"|'([^']*)')$/.exec(val);
      if (s) out[key] = s[1] ?? s[2];
      else if (isList || key === 'channel' || key === 'path' || key === 'profile') return { error: `malformed ${key} value in pin file` };
    }
  }
  return out;
}

/**
 * Parse a Rust pin (`rust-toolchain.toml` or legacy `rust-toolchain`) from its text.
 * Returns { channel, components, targets } or { error } (invalid values are reported, never passed on).
 */
export function parseRustToolchain(text, { legacy = false } = {}) {
  if (typeof text !== 'string') return { error: 'unreadable pin file' };
  let channel; let components = []; let targets = [];
  const trimmed = text.trim();
  if (legacy && !/^\s*\[/m.test(trimmed)) {
    // Validate the WHOLE legacy value: `1.100.1 --force` is invalid, not `1.100.1`.
    channel = trimmed;
  } else {
    const t = parseToolchainToml(text);
    if (t.error) return { error: t.error };
    if (t.path) return { error: 'toolchain.path pins a local toolchain; nothing to install' };
    channel = t.channel;
    if (t.components !== undefined && !Array.isArray(t.components)) return { error: 'components must be an array of strings' };
    if (t.targets !== undefined && !Array.isArray(t.targets)) return { error: 'targets must be an array of strings' };
    components = t.components || [];
    targets = t.targets || [];
  }
  if (!channel) return { error: 'no toolchain channel in pin file' };
  if (!validRustChannel(channel)) return { error: `invalid toolchain channel ${JSON.stringify(String(channel).slice(0, 60))}` };
  const badC = components.find((c) => !RUST_COMPONENT_RE.test(c));
  if (badC !== undefined) return { error: `invalid component ${JSON.stringify(String(badC).slice(0, 60))}` };
  const badT = targets.find((t) => !RUST_TARGET_RE.test(t));
  if (badT !== undefined) return { error: `invalid target ${JSON.stringify(String(badT).slice(0, 60))}` };
  const comps = [...new Set([...components, 'clippy', 'rustfmt'])];
  return { channel, components: comps, targets: [...new Set(targets)] };
}

/** Run a command; resolves { code, stdout, stderr } (code -1 on spawn error). An abort kills the child and resolves only once it has exited. */
export function runCommand(cmd, args, { env = process.env, timeoutMs = 600_000, signal, cwd } = {}) {
  return new Promise((resolve) => {
    let stdout = ''; let stderr = ''; let done = false;
    if (signal?.aborted) { resolve({ code: -1, stdout, stderr: 'aborted', aborted: true }); return; }
    let child;
    // Own process group (POSIX) so a timeout/abort kills the whole tree, not only the direct
    // child: a grandchild (alr -> git/gprbuild, rustup -> curl) must not outlive cancellation.
    const group = process.platform !== 'win32';
    try { child = spawn(cmd, args, { env, cwd, stdio: ['ignore', 'pipe', 'pipe'], detached: group }); } catch (e) { resolve({ code: -1, stdout, stderr: e?.message || String(e) }); return; }
    let killed = false; let exited = null;
    const drain = () => { child.stdout?.destroy(); child.stderr?.destroy(); finish({ code: -1, stdout, stderr: stderr || 'killed (timeout/abort)', killed: true }); }; // a kill is never success, even after the child exited 0
    const kill = () => {
      killed = true;
      // The direct child already exited but a descendant still holds the pipes: 'exit' will not
      // fire again, so close the pipes and settle now (after still killing the group).
      if (exited !== null) { if (group && child.pid) { try { process.kill(-child.pid, 'SIGKILL'); } catch { /* gone */ } } drain(); return; }
      if (group && child.pid) { try { process.kill(-child.pid, 'SIGKILL'); return; } catch { /* fall back */ } }
      try { child.kill('SIGKILL'); } catch { /* gone */ }
    };
    const timer = setTimeout(kill, timeoutMs);
    const onAbort = () => kill();
    signal?.addEventListener?.('abort', onAbort, { once: true });
    child.stdout.on('data', (d) => { if (stdout.length < 65536) stdout += d; });
    child.stderr.on('data', (d) => { if (stderr.length < 65536) stderr += d; });
    const finish = (r) => { if (done) return; done = true; clearTimeout(timer); signal?.removeEventListener?.('abort', onAbort); resolve(signal?.aborted ? { ...r, aborted: true } : r); };
    // A spawn failure (no pid) never emits 'close'; a running child is drained via 'close'.
    child.on('error', (e) => { if (child.pid === undefined) finish({ code: -1, stdout, stderr: stderr || e?.message || String(e) }); });
    child.on('close', (code) => finish({ code: code ?? -1, stdout, stderr }));
    // After a kill, settle on the direct child's exit: a descendant that escaped the group
    // (setsid) and still holds the pipes must not keep the job pending.
    child.on('exit', (code) => { exited = code ?? -1; if (killed) drain(); });
  });
}

const PIN_MAX_BYTES = 64 * 1024;

/** Read a pin file safely: no symlinks, regular files only, bounded. Returns text, null (absent) or { error }. */
export function readPinFile(p) {
  let st;
  try { st = lstatSync(p); } catch (e) { return e?.code === 'ENOENT' ? null : { error: 'unreadable pin file' }; }
  if (st.isSymbolicLink()) return { error: 'pin file is a symlink; refusing to follow it' };
  if (!st.isFile()) return { error: 'pin file is not a regular file' };
  let fd;
  try {
    fd = openSync(p, fsConstants.O_RDONLY | (fsConstants.O_NOFOLLOW || 0) | (fsConstants.O_NONBLOCK || 0));
    if (!fstatSync(fd).isFile()) return { error: 'pin file is not a regular file' };
    const buf = Buffer.alloc(PIN_MAX_BYTES + 1);
    let n = 0;
    for (;;) { const r = readSync(fd, buf, n, buf.length - n, null); if (r <= 0) break; n += r; if (n > PIN_MAX_BYTES) return { error: `pin file larger than ${PIN_MAX_BYTES} bytes` }; }
    return buf.subarray(0, n).toString('utf8');
  } catch { return { error: 'unreadable pin file' }; } finally { if (fd !== undefined) try { closeSync(fd); } catch { /* closed */ } }
}

const LOCK_OWNER = 'owner';

/**
 * Publish the lock's owner token atomically (issue #536): write it to a private temp file in the
 * lock dir, then hard-link it to `owner` (link is atomic AND exclusive, unlike rename, so a
 * foreign token is never overwritten — EEXIST/ENOENT keep their meaning). A crash or short
 * write can therefore never leave a partial `owner` that blocks provisioning until staleMs.
 */
export function writeOwnerAtomic(lockDir, token, { write = writeFileSync, link = linkSync } = {}) {
  const tmp = join(lockDir, `.${LOCK_OWNER}.${process.pid}-${randomBytes(4).toString('hex')}.tmp`);
  try {
    write(tmp, token, { flag: 'wx' });
    link(tmp, join(lockDir, LOCK_OWNER));
  } finally { try { rmSync(tmp, { force: true }); } catch { /* best effort */ } }
}

/**
 * The host env for toolchain provisioning, with the rustup/cargo stores resolved independently
 * of HOME (issue #536): a worker whose HOME is overridden (service unit, profile) would otherwise
 * install into `<HOME>/.rustup` while the sandbox expects the user's real store. An explicit
 * RUSTUP_HOME/CARGO_HOME wins; else the account's home directory from the passwd entry.
 */
export function toolchainHostEnv(env = process.env, accountHome = defaultAccountHome) {
  const out = { ...env };
  const has = (k) => typeof env[k] === 'string' && env[k].trim() !== '';
  if (has('RUSTUP_HOME') && has('CARGO_HOME')) return out;
  const home = typeof accountHome === 'function' ? accountHome() : accountHome;
  if (!home || !isAbsolute(home)) return out;
  if (!has('RUSTUP_HOME')) out.RUSTUP_HOME = join(home, '.rustup');
  if (!has('CARGO_HOME')) out.CARGO_HOME = join(home, '.cargo');
  return out;
}

function defaultAccountHome() {
  try { return userInfo().homedir || null; } catch { return null; }
}

const MUTEX_STALE_MS = 10_000;

/**
 * A message naming an abandoned reclaim mutex for `lockDir`, or '' when there is none.
 * The reclaim mutex is NEVER broken automatically: ordinary acquire/release cannot coordinate
 * with any breaker, so a check-then-remove could delete a fresh mutex another worker took
 * after the staleness check. A crash-abandoned one (held for microseconds, so practically
 * never) is left for an operator; waiters stay bounded by withHostLock's timeout.
 */
export function staleMutexHint(lockDir, now = Date.now) {
  const mutex = `${lockDir}.reclaim`;
  try {
    if (now() - statSync(mutex).mtimeMs > MUTEX_STALE_MS) return `; a crash left the reclaim mutex ${mutex} behind: remove it once no toolchain provisioning is running`;
  } catch { /* absent */ }
  return '';
}

/** Try to take the reclaim mutex (also held by release). Never removes an existing one. Returns whether taken. */
export function tryReclaimMutex(mutex) {
  try { mkdirSync(mutex); return true; } catch { return false; }
}

/** An owner-token write error that means the lock changed hands under us: retry, never clean up. */
export function ownerWriteRetryable(e) { return e?.code === 'ENOENT' || e?.code === 'EEXIST'; }

/** Reclaim a stale lock dir: rename it away atomically (only one reclaimer wins), then delete the tombstone. Returns whether it reclaimed. */
function reclaimStale(lockDir, staleMs, now) {
  // Serialise reclamation: re-check staleness under a short-lived reclaim mutex so a reclaimer
  // that observed the OLD stale lock can never remove a FRESH lock another worker just acquired.
  const mutex = `${lockDir}.reclaim`;
  if (!tryReclaimMutex(mutex)) return false;
  try {
    if (now() - statSync(lockDir).mtimeMs <= staleMs) return false; // re-checked: no longer stale
    const tomb = `${lockDir}.stale-${process.pid}-${randomBytes(4).toString('hex')}`;
    renameSync(lockDir, tomb);
    rmSync(tomb, { recursive: true, force: true });
    return true;
  } catch { return false; /* raced: gone or replaced */ } finally { try { rmdirSync(mutex); } catch { /* best effort */ } }
}

/**
 * Host-wide lock (mkdir is atomic) with an owner token; stale locks (older than staleMs) are
 * reclaimed under a reclaim mutex, and release removes the lock only while we still own it.
 */
export async function withHostLock(lockDir, fn, { signal, timeoutMs = 15 * 60_000, staleMs = 30 * 60_000, pollMs = 250, now = Date.now, sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  const start = now();
  const token = `${process.pid}-${randomBytes(8).toString('hex')}`;
  for (;;) {
    if (signal?.aborted) throw new Error('toolchain provisioning aborted');
    try { mkdirSync(lockDir, { recursive: false }); } catch (e) {
      if (e?.code === 'ENOENT') { mkdirSync(join(lockDir, '..'), { recursive: true }); continue; }
      if (e?.code !== 'EEXIST') throw e;
      try { if (now() - statSync(lockDir).mtimeMs > staleMs && reclaimStale(lockDir, staleMs, now)) continue; } catch { /* raced */ }
      if (now() - start > timeoutMs) throw new Error(`timed out waiting for toolchain lock ${lockDir}${staleMutexHint(lockDir, now)}`);
      await sleep(pollMs);
      continue;
    }
    try { writeOwnerAtomic(lockDir, token); break; } catch (e) {
      // ENOENT: reclaimed under us. EEXIST: reclaimed AND re-acquired by another worker, whose
      // owner token that is — retry without touching its lock.
      if (ownerWriteRetryable(e)) continue;
      // Don't leave an owner-less lock behind for everyone to wait on until staleMs, but remove
      // only an owner file that is ours (partial/empty), never a foreign token.
      try {
        let cur = null; try { cur = readFileSync(join(lockDir, LOCK_OWNER), 'utf8'); } catch { /* absent */ }
        if (cur === null || cur === '' || token.startsWith(cur)) { rmSync(join(lockDir, LOCK_OWNER), { force: true }); rmdirSync(lockDir); }
      } catch { /* raced */ }
      throw e;
    }
  }
  try { return await fn(); } finally {
    // Release under the SAME mutex as stale reclamation, so the owner check and the rename are
    // atomic with respect to reclaim: our lock cannot be reclaimed and re-acquired by another
    // job between reading our token and renaming the dir. If the mutex can't be had (bounded
    // wait), leave the lock; it is reclaimed once stale rather than risk deleting a foreign one.
    const mutex = `${lockDir}.reclaim`;
    let held = false;
    for (let i = 0; i < 400 && !(held = tryReclaimMutex(mutex)); i++) await sleep(Math.min(pollMs, 50));
    if (held) {
      try {
        if (readFileSync(join(lockDir, LOCK_OWNER), 'utf8') === token) {
          const tomb = `${lockDir}.done-${process.pid}-${randomBytes(4).toString('hex')}`;
          renameSync(lockDir, tomb);
          rmSync(tomb, { recursive: true, force: true });
        }
      } catch { /* not ours any more, or already gone */ } finally { try { rmdirSync(mutex); } catch { /* best effort */ } }
    }
  }
}

/** A rustup target triple (`<arch>-<vendor>-<os>[-<env>]`); a known arch first segment so `json-x86_64-…` is not one. */
const TRIPLE_RE = /^(?:x86_64|i[3-6]86|aarch64|arm64ec|arm[a-z0-9_]*|thumb[a-z0-9_]*|riscv[a-z0-9_]*|powerpc[a-z0-9_]*|mips[a-z0-9_]*|s390x|wasm32|wasm64|loongarch64|sparc[a-z0-9_]*|nvptx64|avr|bpfe[lb]|csky|hexagon|m68k|msp430|xtensa)-[a-z0-9_.]+(?:-[a-z0-9_.]+){0,2}$/;
/** `installed` is exactly `name` or `name-<triple>` (never `name-<other component>-<triple>`). */
export function rustupNameMatches(installed, name) {
  return installed === name || (installed.startsWith(`${name}-`) && TRIPLE_RE.test(installed.slice(name.length + 1)));
}

/** rustup lists renamed `-preview` components under their stable name (e.g. `llvm-tools-preview` as `llvm-tools`). */
export function rustupComponentAliases(name) {
  const base = name.endsWith('-preview') ? name.slice(0, -'-preview'.length) : name;
  return [...new Set([name, base, `${base}-preview`])];
}

/** rustup's configured default host triple (`Default host:` of `rustup show`), or null when unknown. */
export async function rustDefaultHost(run) {
  try {
    const r = await run('rustup', ['show'], { env: { ...toolchainHostEnv(process.env), RUSTUP_AUTO_INSTALL: '0' } });
    if (r.code !== 0) return null;
    const m = /^Default host:\s*(\S+)\s*$/m.exec(String(r.stdout || ''));
    return m && TRIPLE_RE.test(m[1]) ? m[1] : null;
  } catch { return null; }
}

/**
 * Inspect `channel`: { present, missingComponents, missingTargets }, or null when rustup can't be
 * queried. Uses `rustup toolchain list` / `component|target list --installed`.
 */
async function rustState(pin, run) {
  const list = await run('rustup', ['toolchain', 'list']);
  if (list.code !== 0) return null;
  const names = list.stdout.split('\n').map((l) => l.trim().split(/\s+/)[0]).filter(Boolean);
  // rustup resolves `--toolchain <channel>` against its DEFAULT HOST, so a foreign-host build
  // (`<channel>-<other triple>`) is not the requested toolchain: require the exact host identity
  // when it is known, and treat a foreign-only channel as missing (installed, never updated).
  const host = await rustDefaultHost(run);
  const present = host
    ? names.some((n) => n === pin.channel || n === `${pin.channel}-${host}`)
    : names.some((n) => rustupNameMatches(n, pin.channel));
  if (!present) return { present: false, missingComponents: [...pin.components], missingTargets: [...pin.targets] };
  const comps = await run('rustup', ['component', 'list', '--installed', '--toolchain', pin.channel]);
  if (comps.code !== 0) return null;
  const have = comps.stdout.split('\n').map((l) => l.trim()).filter(Boolean);
  const has = (name) => rustupComponentAliases(name).some((n) => have.some((h) => rustupNameMatches(h, n)));
  const missingComponents = pin.components.filter((c) => !has(c));
  let missingTargets = [];
  if (pin.targets.length) {
    const tg = await run('rustup', ['target', 'list', '--installed', '--toolchain', pin.channel]);
    if (tg.code !== 0) return null;
    const ht = new Set(tg.stdout.split('\n').map((l) => l.trim()));
    missingTargets = pin.targets.filter((t) => !ht.has(t));
  }
  return { present: true, missingComponents, missingTargets };
}

/** Is `channel` installed (with every component/target)? */
export async function rustInstalled(pin, run) {
  const st = await rustState(pin, run);
  return !!st && st.present && !st.missingComponents.length && !st.missingTargets.length;
}

function rustInstallArgs(pin) {
  const args = ['toolchain', 'install', pin.channel, '--profile', 'minimal', '--no-self-update'];
  for (const c of pin.components) args.push('--component', c);
  for (const t of pin.targets) args.push('--target', t);
  return args;
}

/**
 * Install a missing toolchain, or (issue #506) add only the missing components/targets to an
 * already-installed one. A present toolchain is SHARED by every job on the host, so it is never
 * updated or reinstalled (`rustup toolchain install` on a present `stable` would update it).
 */
export async function rustInstall(pin, run) {
  const st = await rustState(pin, run);
  if (!st) return { code: 1, stdout: '', stderr: 'could not inspect installed rust toolchains (rustup list failed)' };
  if (!st.present) return run('rustup', rustInstallArgs(pin));
  if (st.missingComponents.length) {
    const r = await run('rustup', ['component', 'add', '--toolchain', pin.channel, ...st.missingComponents]);
    if (r.code !== 0) return { ...r, stderr: `adding components ${st.missingComponents.join(', ')} to installed toolchain ${pin.channel} failed (the toolchain is shared and is not updated): ${(r.stderr || r.stdout || `exit ${r.code}`).trim()}` };
  }
  if (st.missingTargets.length) {
    const r = await run('rustup', ['target', 'add', '--toolchain', pin.channel, ...st.missingTargets]);
    if (r.code !== 0) return { ...r, stderr: `adding targets ${st.missingTargets.join(', ')} to installed toolchain ${pin.channel} failed (the toolchain is shared and is not updated): ${(r.stderr || r.stdout || `exit ${r.code}`).trim()}` };
  }
  return { code: 0, stdout: '', stderr: '' };
}

/** Provider table: one entry per ecosystem. `detect(dir)` → pin|{error}|null. */
export const TOOLCHAIN_PROVIDERS = Object.freeze([
  {
    name: 'rust',
    tool: 'rustup',
    detect(dir) {
      // rustup precedence: the legacy `rust-toolchain` wins when both exist.
      for (const [file, legacy] of [['rust-toolchain', true], ['rust-toolchain.toml', false]]) {
        const text = readPinFile(join(dir, file));
        if (text === null) continue;
        if (typeof text !== 'string') return { file, ...text };
        return { file, ...parseRustToolchain(text, { legacy }) };
      }
      return null;
    },
    label: (pin) => `rust ${pin.channel}`,
    installed: rustInstalled,
    install: rustInstall,
  },
]);

/**
 * Detect and provision every pinned toolchain in `dir`. Never throws.
 * Returns [{ provider, file, label, status: 'present'|'installed'|'failed'|'invalid', error? }].
 * @param {any} dir
 * @param {Record<string, any>} [opts1]
 */
export async function provisionPinnedToolchains(dir, { signal, providers = TOOLCHAIN_PROVIDERS, run = runCommand, lockDir, lock = withHostLock, logger = console } = {}) {
  const results = [];
  if (!dir) return results;
  const runner = (cmd, args, opts = {}) => run(cmd, args, { ...opts, env: opts.env ?? toolchainHostEnv(process.env), signal });
  for (const p of providers) {
    if (signal?.aborted) break;
    let pin;
    try { pin = p.detect(dir); } catch (e) { pin = { error: e?.message || String(e) }; }
    if (!pin) continue;
    if (pin.error) { results.push({ provider: p.name, file: pin.file, label: p.name, status: 'invalid', error: pin.error }); continue; }
    const label = p.label(pin);
    const pinInfo = typeof pin.channel === 'string' ? { channel: pin.channel } : {};
    try {
      if (await p.installed(pin, runner)) { results.push({ provider: p.name, file: pin.file, label, ...pinInfo, status: 'present' }); continue; }
      const work = async () => {
        if (await p.installed(pin, runner)) return { status: 'present' };
        if (signal?.aborted) return { status: 'failed', error: 'aborted' };
        const r = await p.install(pin, runner);
        if (r.code !== 0) return { status: 'failed', error: (r.stderr || r.stdout || `exit ${r.code}`).trim().split('\n').slice(-3).join(' ').slice(0, 300) };
        return { status: 'installed' };
      };
      const r = lockDir ? await lock(join(lockDir, `${p.name}.lock`), work, { signal }) : await work();
      results.push({ provider: p.name, file: pin.file, label, ...pinInfo, ...r });
    } catch (e) {
      results.push({ provider: p.name, file: pin.file, label, status: 'failed', error: e?.message || String(e) });
    }
  }
  for (const r of results) {
    const msg = `[toolchain] ${r.label} (${r.file}): ${r.status}${r.error ? ` — ${r.error}` : ''}`;
    if (r.status === 'failed' || r.status === 'invalid') logger.warn?.(msg); else logger.info?.(msg);
  }
  return results;
}

const NOTE_STATUSES = new Set(['failed', 'invalid', 'store-mismatch', 'store-unreadable']);

/** Failed/invalid/store-diverging results → a human-readable note (null when all is fine). */
export function toolchainFailureNote(results) {
  const bad = (results || []).filter((r) => NOTE_STATUSES.has(r.status));
  if (!bad.length) return null;
  return [
    '',
    '## Pinned toolchain unavailable',
    ...bad.map((r) => `- pinned toolchain ${r.label} (${r.file}) unavailable: ${r.error}`),
    'Do NOT silently build with a different toolchain (e.g. `cargo +stable`). Tell the operator the pinned',
    'toolchain is missing in your result (`friction`, and in `summary`), so it is installed on the host.',
  ].join('\n');
}

/** Append the failure note to an envelope's prompt (idempotent, never mutates). */
export function withToolchainNote(envelope, results) {
  const note = toolchainFailureNote(results);
  if (!note || !envelope?.task || typeof envelope.task.prompt !== 'string') return envelope;
  if (envelope.task.prompt.includes('## Pinned toolchain unavailable')) return envelope;
  return { ...envelope, task: { ...envelope.task, prompt: `${envelope.task.prompt}\n${note}` } };
}

/** Env exposed to the harness: NANO_TOOLCHAIN_UNAVAILABLE lists the failed labels. */
export function toolchainEnv(results) {
  const bad = (results || []).filter((r) => NOTE_STATUSES.has(r.status));
  return bad.length ? { NANO_TOOLCHAIN_UNAVAILABLE: bad.map((r) => `${r.label}: ${r.error}`).join('; ') } : {};
}

/** Off switch: NANO_TOOLCHAIN_PROVISION=off. */
export function toolchainProvisionEnabled(env = process.env) {
  return String(env.NANO_TOOLCHAIN_PROVISION ?? '').toLowerCase() !== 'off';
}

/**
 * Resolve the rustup store the worker provisioned into: `rustup show home`, run with the
 * worker's own (host) env, never job/profile/setup env. Returns an absolute path or null.
 */
export async function resolveRustupHome({ run = runCommand, signal, env = toolchainHostEnv(process.env) } = {}) {
  try {
    const r = await run('rustup', ['show', 'home'], { env, signal, timeoutMs: 30_000 });
    if (r.code !== 0) return null;
    const lines = String(r.stdout || '').split('\n').map((l) => l.trim()).filter(Boolean);
    if (lines.length !== 1 || !isAbsolute(lines[0]) || /[\0\r]/.test(lines[0])) return null;
    return lines[0];
  } catch { return null; }
}

/**
 * Pin the sandboxed harness to the store provisioning used (issue #504 follow-up).
 * After a rust pin is present/installed, RUSTUP_HOME goes into the job's lockedEnv so a
 * profile/setup env can't point the agent at a different store. A diverging
 * profile/setup RUSTUP_HOME is reported (a 'store-mismatch' result → warning, prompt note,
 * NANO_TOOLCHAIN_UNAVAILABLE); an unreadable store is reported as 'store-unreadable'.
 * Returns { lockedEnv, results } — `results` are extra entries to merge for the note/env.
 * No pin, a failed pin, or provisioning off → { lockedEnv: {}, results: [] }.
 * @param {any} results
 * @param {Record<string, any>} [opts1]
 */
export async function toolchainStoreLock(results, { profileEnv = {}, setupEnv = {}, run = runCommand, signal, env = process.env, logger = console, canRead = defaultCanRead } = {}) {
  // A repo pin (provider 'rust') wins; an extra toolchain from .nano/provision.toml
  // ('rust-extra') still locks the store, but never sets the default RUSTUP_TOOLCHAIN.
  const ok = (p) => (results || []).find((r) => r.provider === p && (r.status === 'present' || r.status === 'installed'));
  const rust = ok('rust') || ok('rust-extra');
  if (!rust) return { lockedEnv: {}, results: [] };
  const home = await resolveRustupHome({ run, signal, env: toolchainHostEnv(env) });
  if (!home) {
    logger.warn?.('[toolchain] could not resolve the rustup store (`rustup show home`); RUSTUP_HOME not pinned');
    return { lockedEnv: {}, results: [] };
  }
  const extra = [];
  if (!canRead(home)) {
    extra.push({ provider: 'rust', file: rust.file, label: rust.label, status: 'store-unreadable', error: `rustup store ${home} is not readable` });
  }
  const norm = (v) => (typeof v === 'string' && v.trim() ? resolvePath(v.trim()) : null);
  for (const [src, e] of [['profile', profileEnv], ['setup', setupEnv]]) {
    const v = norm(e?.RUSTUP_HOME);
    if (v && v !== resolvePath(home)) {
      extra.push({ provider: 'rust', file: rust.file, label: rust.label, status: 'store-mismatch', error: `${src} env RUSTUP_HOME=${v} differs from the provisioning store ${home}; overridden to ${home}` });
    }
  }
  // Lock the validated channel too: an inherited/profile/setup RUSTUP_TOOLCHAIN would
  // otherwise override the repository pin (rustup override precedence).
  const channel = rust.provider === 'rust' && typeof rust.channel === 'string' && validRustChannel(rust.channel) ? rust.channel : null;
  if (channel) {
    for (const [src, e] of [['worker', env], ['profile', profileEnv], ['setup', setupEnv]]) {
      const v = typeof e?.RUSTUP_TOOLCHAIN === 'string' ? e.RUSTUP_TOOLCHAIN.trim() : '';
      if (v && v !== channel) extra.push({ provider: 'rust', file: rust.file, label: rust.label, status: 'toolchain-override', error: `${src} env RUSTUP_TOOLCHAIN=${v.slice(0, 60)} differs from the pinned channel ${channel}; overridden to ${channel}` });
    }
  }
  for (const r of extra) logger.warn?.(`[toolchain] ${r.label} (${r.file}): ${r.status} — ${r.error}`);
  return { lockedEnv: channel ? { RUSTUP_HOME: home, RUSTUP_TOOLCHAIN: channel } : { RUSTUP_HOME: home }, results: extra };
}

function defaultCanRead(p) {
  try { accessSync(p, fsConstants.R_OK | fsConstants.X_OK); return true; } catch { return false; }
}
