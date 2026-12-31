// Shared setup of the end-to-end tests against a REAL broker (issues #694, #772, #627): `startBroker` also runs
// `c8ctl nano` (the pinned @camunda8/cli, this checkout as its plugin), `startEngine` is the engine alone.
//
// The engine is a disposable single node on a random free loopback port, in a temp dir, killed at the end.
// Nothing of the host's engines, workers, c8ctl profiles or environment is used. A server binary comes from
// NANO_E2E_BINARY or the installed platform package; without one the tests skip, unless NANO_E2E_REQUIRED is
// set (the CI job does), which makes a skip a failure.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { platformForHost } from '../lib/platforms.mjs';

const REPO = fileURLToPath(new URL('..', import.meta.url));
const CLI = join(REPO, 'node_modules', '@camunda8', 'cli', 'dist', 'index.js');

function findServer() {
  if (process.env.NANO_E2E_BINARY) return process.env.NANO_E2E_BINARY;
  const host = platformForHost();
  const bin = host && join(REPO, 'node_modules', host.pkg, host.bin);
  return bin && existsSync(bin) ? bin : null;
}

const server = findServer();
/** The `skip` option for a test that uses `startBroker` or `startEngine`. */
export const skip = process.platform === 'win32' ? 'POSIX only' : !server ? 'no nanobpmn server binary' : !existsSync(CLI) ? 'no @camunda8/cli (run npm ci)' : false;
if (process.env.NANO_E2E_REQUIRED) test('the broker end-to-end tests can run', () => assert.equal(skip, false, 'NANO_E2E_REQUIRED is set, but the tests would skip'));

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

/** Poll `fn` until it returns something truthy; fails when `child` exits or `ms` pass. */
export async function until(what, child, fn, ms) {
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

/**
 * Start the disposable engine and return how to use it: `at(...)` is a path in the test's temp dir, `camunda` an
 * SDK client, `c8ctl(args, env)` runs the CLI. Everything started is stopped when the test ends.
 */
export async function startBroker(t) {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), 'nano-e2e-')));
  const children = [];
  t.after(async () => {
    // The worker first, so that it can stop its harness and leave the engine cleanly.
    await stop(children.reverse());
    rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
  });
  const at = (...p) => join(dir, ...p);
  for (const d of ['home', 'tmp', 'state', 'c8ctl/plugins/node_modules']) mkdirSync(at(d), { recursive: true });
  const base = { PATH: process.env.PATH, HOME: at('home'), TMPDIR: at('tmp') };

  const { url } = await startEngine({ dir: at('engine'), env: base, children });

  // The plugin is installed the way c8ctl finds it: a package in its plugins directory. It only re-exports this
  // checkout: the worker copies the plugins directory for every job, following links, so a link to the checkout
  // would copy node_modules and .git each time.
  const plugin = at('c8ctl', 'plugins', 'node_modules', 'c8ctl-plugin-nano');
  mkdirSync(plugin);
  copyFileSync(join(REPO, 'package.json'), join(plugin, 'package.json'));
  writeFileSync(join(plugin, 'c8ctl-plugin.js'), `export * from ${JSON.stringify(pathToFileURL(join(REPO, 'c8ctl-plugin.js')).href)};\n`);
  const env = {
    ...base,
    C8CTL_DATA_DIR: at('c8ctl'),
    C8CTL_NANO_HOME: at('state'),
    CAMUNDA_BASE_URL: url,
    CAMUNDA_AUTH_STRATEGY: 'NONE',
    NANO_MIN_FREE_MB: '0', // take the job however full this machine's disk is
    NANO_SECRET_PREFLIGHT: 'off', // the job needs no GITHUB_TOKEN
    NANO_AGENTIC: 'off',
    NANO_AGENT_ENGINE: 'host', // no engine guard: the stub calls no engine, and the guard's read-only copies would block the cleanup
    C8CTL_NANO_TEST_OWNER_PID: String(process.pid),
  };
  /** Run `c8ctl <args>` against the engine, with `extra` added to its environment. */
  const c8ctl = (args, extra = {}) => { const c = run(process.execPath, [CLI, ...args], { cwd: dir, env: { ...env, ...extra } }); children.push(c); return c; };

  // The test's own calls use the SDK the c8ctl CLI resolves.
  const { createCamundaClient } = await import(pathToFileURL(createRequire(CLI).resolve('@camunda8/orchestration-cluster-api')).href);
  const camunda = createCamundaClient({ config: { CAMUNDA_REST_ADDRESS: url, CAMUNDA_AUTH_STRATEGY: 'NONE' } });
  return { at, camunda, c8ctl };
}
