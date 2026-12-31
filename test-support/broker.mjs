// A disposable single-node engine for end-to-end tests (issues #694, #627): the real server binary on a random
// free loopback port, with its data in the test's temp dir and nothing of the host's engines or environment.
// Used when a server binary is available (NANO_E2E_BINARY, or the installed platform package).
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { platformForHost } from '../lib/platforms.mjs';

export const REPO = fileURLToPath(new URL('..', import.meta.url));
/** The pinned c8ctl. */
export const CLI = join(REPO, 'node_modules', '@camunda8', 'cli', 'dist', 'index.js');

function findServer() {
  if (process.env.NANO_E2E_BINARY) return process.env.NANO_E2E_BINARY;
  const host = platformForHost();
  const bin = host && join(REPO, 'node_modules', host.pkg, host.bin);
  return bin && existsSync(bin) ? bin : null;
}

const server = findServer();

/** Why a test against a real broker cannot run here, or `false`. */
export const skip = process.platform === 'win32' ? 'POSIX only' : !server ? 'no nanobpmn server binary' : !existsSync(CLI) ? 'no @camunda8/cli (run npm ci)' : false;

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const freePort = () => new Promise((resolve, reject) => {
  const s = createServer().once('error', reject).listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); });
});

/** Spawn with only the given env; `log` collects the output, `exited` resolves at the end. */
export function run(cmd, args, opts) {
  const child = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'pipe'], ...opts });
  child.log = '';
  for (const s of [child.stdout, child.stderr]) s.on('data', (d) => { child.log += d; });
  child.exited = new Promise((r) => { child.once('error', (e) => { child.log += e; r(-1); }); child.once('close', r); });
  return child;
}
const running = (c) => c.pid !== undefined && c.exitCode === null && c.signalCode === null;

/** SIGTERM the children in the given order, SIGKILL after 5s, and wait for each. */
export async function stop(children) {
  for (const c of children) {
    if (!running(c)) continue;
    c.kill('SIGTERM');
    const forced = setTimeout(() => c.kill('SIGKILL'), 5_000);
    await c.exited;
    clearTimeout(forced);
  }
}

async function until(what, child, fn, ms) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    // The child is checked after the probe too: an answer from someone else's server must not count.
    if (!running(child)) assert.fail(`${what}: the process exited early\n${child.log.slice(-4000)}`);
    if (v) return v;
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}\n${child.log.slice(-4000)}`);
    await sleep(200);
  }
}

/** Start the engine under `dir`; `children` gets the process at once, so a failed start is still stopped. */
export async function startEngine({ dir, env, children }) {
  mkdirSync(dir, { recursive: true });
  const port = await freePort();
  const url = `http://127.0.0.1:${port}`;
  const engine = run(server, [], {
    cwd: dir,
    env: { ...env, PORT: String(port), NANOBPM_LISTEN: '127.0.0.1', NANOBPMN_NODE_ID: '0', NANOBPMN_NODES: url, NANOBPMN_PARTITIONS: '1', NANOBPMN_RF: '1', NANOBPMN_DATA_DIR: join(dir, 'data'), NANOBPMN_WORKSPACE_DIR: join(dir, 'ws'), NANOBPMN_CONSOLE: 'off' },
  });
  children.push(engine);
  await until('the engine', engine, () => fetch(`${url}/v2/topology`, { signal: AbortSignal.timeout(2_000) }).then((r) => r.ok, () => false), 30_000);
  return { url, port };
}
