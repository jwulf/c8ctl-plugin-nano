// Repo-declared extra toolchains and cargo tools (issue #555).
//
// `rust-toolchain.toml` (issue #504) pins ONE toolchain. Repos also need tools it cannot declare:
// a secondary toolchain (e.g. a pinned nightly only for `rustfmt`) and cargo subcommands
// (`cargo-nextest`). The sandbox cannot install them (`~/.rustup`, `~/.cargo` are read-only), so
// a repo lists them in `.nano/provision.toml` and the worker installs them on the HOST before the
// harness starts:
//
//   [rust]
//   toolchains = [{ channel = "nightly-2026-06-26", components = ["rustfmt"] }]
//   cargo-tools = ["cargo-nextest"]
//
// Same contract as the pinned toolchain: every value reaching argv is validated (channels and
// components by the #504 regexes, cargo tools by an ALLOWLIST), installs are serialised by the
// host lock, present tools are skipped, and a failure never blocks the job — it becomes the
// "Pinned toolchain unavailable" prompt note + NANO_TOOLCHAIN_UNAVAILABLE (see
// toolchainFailureNote). NANO_TOOLCHAIN_PROVISION=off disables it with the rest.

import { lstatSync, mkdtempSync, rmSync, mkdirSync, statSync, renameSync, chmodSync, constants as fsConstants, accessSync } from 'node:fs';
import { join, delimiter } from 'node:path';
import { homedir, tmpdir } from 'node:os';
import { readPinFile, runCommand, withHostLock, validRustChannel, rustInstall, rustInstalled } from './toolchain-provision.mjs';

export const PROVISION_MANIFEST = join('.nano', 'provision.toml');
const RUST_COMPONENT_RE = /^[a-z][a-z0-9_-]{0,63}$/;
const RUST_TARGET_RE = /^[a-z0-9][a-z0-9_.-]{0,99}$/;

/**
 * Allowlisted cargo tools. `prebuilt(platform, arch)` → a tar.gz URL that extracts the binary
 * into a directory, or null; `crate` is the `cargo install --locked` fallback.
 */
export const CARGO_TOOLS = Object.freeze({
  'cargo-nextest': Object.freeze({
    bin: 'cargo-nextest',
    crate: 'cargo-nextest',
    prebuilt(platform, arch) {
      if (platform === 'linux' && arch === 'x64') return 'https://get.nexte.st/latest/linux';
      if (platform === 'linux' && arch === 'arm64') return 'https://get.nexte.st/latest/linux-arm';
      if (platform === 'darwin') return 'https://get.nexte.st/latest/mac';
      if (platform === 'win32') return 'https://get.nexte.st/latest/windows-tar';
      return null;
    },
  }),
});

// ---- minimal TOML value reader: strings, arrays, inline tables (no numbers/bools needed) ----

function parseValue(src, pos) {
  const ws = () => { while (pos < src.length && /\s/.test(src[pos])) pos++; };
  const val = () => {
    ws();
    const c = src[pos];
    if (c === '"' || c === "'") {
      const end = src.indexOf(c, pos + 1);
      if (end < 0) throw new Error('unterminated string');
      const s = src.slice(pos + 1, end);
      if (c === '"' && s.includes('\\')) throw new Error('escapes are not supported');
      pos = end + 1; return s;
    }
    if (c === '[') {
      pos++; const out = [];
      for (;;) {
        ws(); if (src[pos] === ']') { pos++; return out; }
        out.push(val()); ws();
        if (src[pos] === ',') { pos++; continue; }
        if (src[pos] === ']') { pos++; return out; }
        throw new Error('malformed array');
      }
    }
    if (c === '{') {
      pos++; const out = {};
      for (;;) {
        ws(); if (src[pos] === '}') { pos++; return out; }
        const k = /^(?:"([^"]*)"|'([^']*)'|([A-Za-z0-9_-]+))\s*=/.exec(src.slice(pos));
        if (!k) throw new Error('malformed inline table');
        pos += k[0].length;
        out[k[1] ?? k[2] ?? k[3]] = val(); ws();
        if (src[pos] === ',') { pos++; continue; }
        if (src[pos] === '}') { pos++; return out; }
        throw new Error('malformed inline table');
      }
    }
    throw new Error('unsupported value (strings, arrays and inline tables only)');
  };
  const v = val();
  return { value: v, pos };
}

/** Strip comments outside quotes, keeping line structure. */
function stripComments(text) {
  return text.split(/\r?\n/).map((line) => {
    let q = null;
    for (let i = 0; i < line.length; i++) {
      const c = line[i];
      if (q) { if (c === q) q = null; } else if (c === '"' || c === "'") q = c; else if (c === '#') return line.slice(0, i);
    }
    return line;
  }).join('\n');
}

/**
 * Parse `.nano/provision.toml`. Returns { toolchains: [{channel, components, targets}], cargoTools: [name] }
 * or { error }. Unknown sections/keys are ignored (forward compatible); known keys are strict.
 */
export function parseProvisionManifest(text) {
  if (typeof text !== 'string') return { error: 'unreadable manifest' };
  const src = stripComments(text);
  let section = ''; let pos = 0;
  const raw = {};
  try {
    while (pos < src.length) {
      while (pos < src.length && /\s/.test(src[pos])) pos++;
      if (pos >= src.length) break;
      const rest = src.slice(pos);
      const sec = /^\[\s*([A-Za-z0-9_.-]+)\s*\][^\S\n]*(?:\n|$)/.exec(rest);
      if (sec) { section = sec[1]; pos += sec[0].length; continue; }
      if (/^\[\[/.test(rest)) throw new Error('arrays of tables are not supported; use inline tables');
      const kv = /^(?:"([^"]*)"|'([^']*)'|([A-Za-z0-9_-]+))[^\S\n]*=/.exec(rest);
      if (!kv) throw new Error(`unexpected input near ${JSON.stringify(rest.split('\n')[0].slice(0, 40))}`);
      pos += kv[0].length;
      const r = parseValue(src, pos);
      pos = r.pos;
      const tail = /^[^\S\n]*(?:\n|$)/.exec(src.slice(pos));
      if (!tail) throw new Error('trailing characters after value');
      pos += tail[0].length;
      if (section === 'rust') raw[kv[1] ?? kv[2] ?? kv[3]] = r.value;
    }
  } catch (e) { return { error: `malformed ${PROVISION_MANIFEST}: ${e.message}` }; }
  const toolchains = [];
  const tcs = raw.toolchains ?? [];
  if (!Array.isArray(tcs)) return { error: 'rust.toolchains must be an array of inline tables' };
  for (const t of tcs) {
    if (!t || typeof t !== 'object' || Array.isArray(t)) return { error: 'rust.toolchains entries must be inline tables' };
    if (!validRustChannel(t.channel)) return { error: `invalid toolchain channel ${JSON.stringify(String(t.channel ?? '').slice(0, 60))}` };
    const components = t.components ?? []; const targets = t.targets ?? [];
    if (!Array.isArray(components) || components.some((c) => typeof c !== 'string' || !RUST_COMPONENT_RE.test(c))) return { error: `invalid components for ${t.channel}` };
    if (!Array.isArray(targets) || targets.some((c) => typeof c !== 'string' || !RUST_TARGET_RE.test(c))) return { error: `invalid targets for ${t.channel}` };
    toolchains.push({ channel: t.channel, components: [...new Set(components)], targets: [...new Set(targets)] });
  }
  const tools = raw['cargo-tools'] ?? [];
  if (!Array.isArray(tools) || tools.some((x) => typeof x !== 'string')) return { error: 'rust.cargo-tools must be an array of strings' };
  const bad = tools.find((x) => !Object.hasOwn(CARGO_TOOLS, x));
  if (bad !== undefined) return { error: `cargo tool ${JSON.stringify(bad.slice(0, 60))} is not allowlisted (allowed: ${Object.keys(CARGO_TOOLS).join(', ')})` };
  return { toolchains, cargoTools: [...new Set(tools)] };
}

/** Read the manifest from a workspace: null (absent), parsed, or { error }. Refuses a symlinked `.nano`. */
export function readProvisionManifest(dir) {
  try { const st = lstatSync(join(dir, '.nano')); if (st.isSymbolicLink() || !st.isDirectory()) return { error: '.nano is not a directory' }; } catch (e) { return e?.code === 'ENOENT' ? null : { error: 'unreadable .nano' }; }
  const text = readPinFile(join(dir, PROVISION_MANIFEST));
  if (text === null) return null;
  if (typeof text !== 'string') return text;
  return parseProvisionManifest(text);
}

/** `~/.cargo/bin` (or $CARGO_HOME/bin) of the HOST worker env. */
export function cargoBinDir(env = process.env) {
  return join(env.CARGO_HOME?.trim() || join(env.HOME || homedir(), '.cargo'), 'bin');
}

/** Is an executable named `bin` on PATH (or in the cargo bin dir)? */
export function toolOnPath(bin, env = process.env, platform = process.platform) {
  const dirs = [...String(env.PATH || '').split(delimiter).filter(Boolean), cargoBinDir(env)];
  const names = platform === 'win32' ? [`${bin}.exe`, bin] : [bin];
  for (const d of dirs) for (const n of names) {
    try { const p = join(d, n); if (statSync(p).isFile()) { accessSync(p, fsConstants.X_OK); return true; } } catch { /* next */ }
  }
  return false;
}

/** Install one allowlisted cargo tool: prebuilt tarball into the cargo bin dir, else `cargo install --locked`. */
export async function installCargoTool(name, run, { env = process.env, platform = process.platform, arch = process.arch } = {}) {
  const spec = CARGO_TOOLS[name];
  if (!spec) return { code: 1, stdout: '', stderr: `cargo tool ${name} is not allowlisted` };
  const binDir = cargoBinDir(env);
  const url = spec.prebuilt(platform, arch);
  let prebuiltErr = '';
  if (url) {
    let tmp; let stage;
    try {
      mkdirSync(binDir, { recursive: true });
      tmp = mkdtempSync(join(tmpdir(), 'nano-cargo-tool-'));
      const file = join(tmp, 'tool.tar.gz');
      const dl = await run('curl', ['--proto', '=https', '--tlsv1.2', '-fsSL', '-o', file, url]);
      if (dl.code === 0) {
        // Stage on the destination filesystem, then rename the finished binary into place:
        // concurrent workers (and later jobs) never see a partial/truncated executable.
        stage = mkdtempSync(join(binDir, '.nano-stage-'));
        const x = await run('tar', ['xzf', file, '-C', stage]);
        if (x.code === 0) {
          const name = platform === 'win32' ? `${spec.bin}.exe` : spec.bin;
          const src = join(stage, name);
          let st = null; try { st = lstatSync(src); } catch { /* missing */ }
          if (st?.isFile()) {
            if (platform !== 'win32') chmodSync(src, 0o755);
            renameSync(src, join(binDir, name));
            return { code: 0, stdout: '', stderr: '', via: 'prebuilt' };
          }
          prebuiltErr = `extract failed: archive has no regular file ${name}`;
        } else prebuiltErr = `extract failed: ${(x.stderr || '').trim()}`;
      } else prebuiltErr = `download failed: ${(dl.stderr || '').trim()}`;
    } catch (e) { prebuiltErr = e?.message || String(e); } finally {
      if (tmp) rmSync(tmp, { recursive: true, force: true });
      if (stage) rmSync(stage, { recursive: true, force: true });
    }
  }
  const r = await run('cargo', ['install', '--locked', spec.crate]);
  if (r.code === 0) return { ...r, via: 'cargo-install' };
  return { ...r, stderr: `${prebuiltErr ? `prebuilt ${prebuiltErr}; ` : ''}cargo install --locked ${spec.crate} failed: ${(r.stderr || r.stdout || `exit ${r.code}`).trim()}` };
}

const tail = (s) => String(s || '').trim().split('\n').slice(-3).join(' ').slice(0, 300);

/**
 * Provision `.nano/provision.toml` in `dir`. Never throws. Returns results in the
 * provisionPinnedToolchains shape (provider 'rust-extra' | 'cargo-tool'), so they feed
 * withToolchainNote / toolchainEnv unchanged. Toolchains share the `rust.lock` of #504.
 * @param {any} dir
 * @param {Record<string, any>} [opts1]
 */
export async function provisionManifestTools(dir, { signal, run = runCommand, lockDir, lock = withHostLock, logger = console, env = process.env, onPath = toolOnPath, installTool = installCargoTool } = {}) {
  const results = [];
  if (!dir) return results;
  const file = PROVISION_MANIFEST;
  let m;
  try { m = readProvisionManifest(dir); } catch (e) { m = { error: e?.message || String(e) }; }
  if (!m) return results;
  if (m.error) { results.push({ provider: 'rust-extra', file, label: 'provision manifest', status: 'invalid', error: m.error }); }
  const runner = (cmd, args, opts = {}) => run(cmd, args, { ...opts, signal });
  const locked = (name, fn) => (lockDir ? lock(join(lockDir, `${name}.lock`), fn, { signal }) : fn());
  for (const pin of m.toolchains || []) {
    if (signal?.aborted) break;
    const label = `rust ${pin.channel}${pin.components.length ? ` (${pin.components.join(', ')})` : ''}`;
    try {
      if (await rustInstalled(pin, runner)) { results.push({ provider: 'rust-extra', file, label, status: 'present' }); continue; }
      const r = await locked('rust', async () => {
        if (await rustInstalled(pin, runner)) return { status: 'present' };
        if (signal?.aborted) return { status: 'failed', error: 'aborted' };
        const x = await rustInstall(pin, runner);
        return x.code === 0 ? { status: 'installed' } : { status: 'failed', error: tail(x.stderr || x.stdout || `exit ${x.code}`) };
      });
      results.push({ provider: 'rust-extra', file, label, ...r });
    } catch (e) { results.push({ provider: 'rust-extra', file, label, status: 'failed', error: e?.message || String(e) }); }
  }
  for (const name of m.cargoTools || []) {
    if (signal?.aborted) break;
    const spec = CARGO_TOOLS[name];
    const label = `cargo tool ${name}`;
    try {
      if (onPath(spec.bin, env)) { results.push({ provider: 'cargo-tool', file, label, status: 'present' }); continue; }
      const r = await locked('cargo-tools', async () => {
        if (onPath(spec.bin, env)) return { status: 'present' };
        if (signal?.aborted) return { status: 'failed', error: 'aborted' };
        const x = await installTool(name, runner, { env });
        return x.code === 0 ? { status: 'installed' } : { status: 'failed', error: tail(x.stderr || x.stdout || `exit ${x.code}`) };
      });
      results.push({ provider: 'cargo-tool', file, label, ...r });
    } catch (e) { results.push({ provider: 'cargo-tool', file, label, status: 'failed', error: e?.message || String(e) }); }
  }
  for (const r of results) {
    const msg = `[toolchain] ${r.label} (${r.file}): ${r.status}${r.error ? ` — ${r.error}` : ''}`;
    if (r.status === 'failed' || r.status === 'invalid') logger.warn?.(msg); else logger.info?.(msg);
  }
  return results;
}
