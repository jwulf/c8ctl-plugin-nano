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

import { lstatSync, openSync, readSync, fstatSync, closeSync, mkdirSync, rmdirSync, statSync, constants as fsConstants } from 'node:fs';
import { join } from 'node:path';
import { spawn } from 'node:child_process';

/** Accepts `1.x.y`, `1.x`, `stable`, `beta`, `nightly`, `nightly-YYYY-MM-DD` (and beta-date). */
export const RUST_CHANNEL_RE = /^(?:1\.\d{1,4}(?:\.\d{1,4})?|stable|beta(?:-\d{4}-\d{2}-\d{2})?|nightly(?:-\d{4}-\d{2}-\d{2})?)$/;
const RUST_COMPONENT_RE = /^[a-z][a-z0-9_-]{0,63}$/;
const RUST_TARGET_RE = /^[a-z0-9][a-z0-9_.-]{0,99}$/;

export function validRustChannel(ch) { return typeof ch === 'string' && RUST_CHANNEL_RE.test(ch); }

/** Minimal TOML reader for the `[toolchain]` table: strings and string arrays only. */
function parseToolchainToml(text) {
  const out = {};
  let section = '';
  const lines = text.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    let line = lines[i].replace(/#.*$/, '').trim();
    if (!line) continue;
    const sec = /^\[([^\]]+)\]$/.exec(line);
    if (sec) { section = sec[1].trim(); continue; }
    if (section !== 'toolchain') continue;
    const kv = /^([A-Za-z_-]+)\s*=\s*(.*)$/.exec(line);
    if (!kv) continue;
    let val = kv[2];
    if (val.startsWith('[')) {
      while (!val.includes(']') && i + 1 < lines.length) val += ' ' + lines[++i].replace(/#.*$/, '').trim();
      out[kv[1]] = [...val.matchAll(/["']([^"']*)["']/g)].map((m) => m[1]);
    } else {
      const s = /^["']([^"']*)["']$/.exec(val);
      if (s) out[kv[1]] = s[1];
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
    if (t.path) return { error: 'toolchain.path pins a local toolchain; nothing to install' };
    channel = t.channel;
    components = Array.isArray(t.components) ? t.components : [];
    targets = Array.isArray(t.targets) ? t.targets : [];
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
export function runCommand(cmd, args, { env = process.env, timeoutMs = 600_000, signal } = {}) {
  return new Promise((resolve) => {
    let stdout = ''; let stderr = ''; let done = false;
    if (signal?.aborted) { resolve({ code: -1, stdout, stderr: 'aborted', aborted: true }); return; }
    let child;
    try { child = spawn(cmd, args, { env, stdio: ['ignore', 'pipe', 'pipe'] }); } catch (e) { resolve({ code: -1, stdout, stderr: e?.message || String(e) }); return; }
    const kill = () => { try { child.kill('SIGKILL'); } catch { /* gone */ } };
    const timer = setTimeout(kill, timeoutMs);
    const onAbort = () => kill();
    signal?.addEventListener?.('abort', onAbort, { once: true });
    child.stdout.on('data', (d) => { if (stdout.length < 65536) stdout += d; });
    child.stderr.on('data', (d) => { if (stderr.length < 65536) stderr += d; });
    const finish = (r) => { if (done) return; done = true; clearTimeout(timer); signal?.removeEventListener?.('abort', onAbort); resolve(signal?.aborted ? { ...r, aborted: true } : r); };
    // A spawn failure (no pid) never emits 'close'; a running child is drained via 'close'.
    child.on('error', (e) => { if (child.pid === undefined) finish({ code: -1, stdout, stderr: stderr || e?.message || String(e) }); });
    child.on('close', (code) => finish({ code: code ?? -1, stdout, stderr }));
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

/** Host-wide lock (mkdir is atomic); stale locks (older than staleMs) are broken. */
export async function withHostLock(lockDir, fn, { signal, timeoutMs = 15 * 60_000, staleMs = 30 * 60_000, pollMs = 250, now = Date.now, sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  const start = now();
  for (;;) {
    if (signal?.aborted) throw new Error('toolchain provisioning aborted');
    try { mkdirSync(lockDir, { recursive: false }); break; } catch (e) {
      if (e?.code === 'ENOENT') { mkdirSync(join(lockDir, '..'), { recursive: true }); continue; }
      if (e?.code !== 'EEXIST') throw e;
      try { if (now() - statSync(lockDir).mtimeMs > staleMs) { rmdirSync(lockDir); continue; } } catch { /* raced */ }
      if (now() - start > timeoutMs) throw new Error(`timed out waiting for toolchain lock ${lockDir}`);
      await sleep(pollMs);
    }
  }
  try { return await fn(); } finally { try { rmdirSync(lockDir); } catch { /* best effort */ } }
}

/** Is `channel` installed (with every component/target)? Uses `rustup toolchain list`/`component list --installed`. */
async function rustInstalled(pin, run) {
  const list = await run('rustup', ['toolchain', 'list']);
  if (list.code !== 0) return false;
  const names = list.stdout.split('\n').map((l) => l.trim().split(/\s+/)[0]).filter(Boolean);
  if (!names.some((n) => n === pin.channel || n.startsWith(`${pin.channel}-`))) return false;
  const comps = await run('rustup', ['component', 'list', '--installed', '--toolchain', pin.channel]);
  if (comps.code !== 0) return false;
  const have = comps.stdout.split('\n').map((l) => l.trim()).filter(Boolean);
  const has = (name) => have.some((h) => h === name || h.startsWith(`${name}-`));
  if (!pin.components.every(has)) return false;
  if (pin.targets.length) {
    const tg = await run('rustup', ['target', 'list', '--installed', '--toolchain', pin.channel]);
    if (tg.code !== 0) return false;
    const ht = new Set(tg.stdout.split('\n').map((l) => l.trim()));
    if (!pin.targets.every((t) => ht.has(t))) return false;
  }
  return true;
}

function rustInstallArgs(pin) {
  const args = ['toolchain', 'install', pin.channel, '--profile', 'minimal', '--no-self-update'];
  for (const c of pin.components) args.push('--component', c);
  for (const t of pin.targets) args.push('--target', t);
  return args;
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
    install: (pin, run) => run('rustup', rustInstallArgs(pin)),
  },
]);

/**
 * Detect and provision every pinned toolchain in `dir`. Never throws.
 * Returns [{ provider, file, label, status: 'present'|'installed'|'failed'|'invalid', error? }].
 */
export async function provisionPinnedToolchains(dir, { signal, providers = TOOLCHAIN_PROVIDERS, run = runCommand, lockDir, lock = withHostLock, logger = console } = {}) {
  const results = [];
  if (!dir) return results;
  const runner = (cmd, args, opts = {}) => run(cmd, args, { ...opts, signal });
  for (const p of providers) {
    if (signal?.aborted) break;
    let pin;
    try { pin = p.detect(dir); } catch (e) { pin = { error: e?.message || String(e) }; }
    if (!pin) continue;
    if (pin.error) { results.push({ provider: p.name, file: pin.file, label: p.name, status: 'invalid', error: pin.error }); continue; }
    const label = p.label(pin);
    try {
      if (await p.installed(pin, runner)) { results.push({ provider: p.name, file: pin.file, label, status: 'present' }); continue; }
      const work = async () => {
        if (await p.installed(pin, runner)) return { status: 'present' };
        if (signal?.aborted) return { status: 'failed', error: 'aborted' };
        const r = await p.install(pin, runner);
        if (r.code !== 0) return { status: 'failed', error: (r.stderr || r.stdout || `exit ${r.code}`).trim().split('\n').slice(-3).join(' ').slice(0, 300) };
        return { status: 'installed' };
      };
      const r = lockDir ? await lock(join(lockDir, `${p.name}.lock`), work, { signal }) : await work();
      results.push({ provider: p.name, file: pin.file, label, ...r });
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

/** Failed/invalid results → a human-readable note (null when all is fine). */
export function toolchainFailureNote(results) {
  const bad = (results || []).filter((r) => r.status === 'failed' || r.status === 'invalid');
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
  const bad = (results || []).filter((r) => r.status === 'failed' || r.status === 'invalid');
  return bad.length ? { NANO_TOOLCHAIN_UNAVAILABLE: bad.map((r) => `${r.label}: ${r.error}`).join('; ') } : {};
}

/** Off switch: NANO_TOOLCHAIN_PROVISION=off. */
export function toolchainProvisionEnabled(env = process.env) {
  return String(env.NANO_TOOLCHAIN_PROVISION ?? '').toLowerCase() !== 'off';
}
