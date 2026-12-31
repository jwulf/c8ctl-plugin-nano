// Issue #694 (acceptance item 2 of #679): a job's linked prompt resolves through the host SDK's typed
// getResourceContentBinary against a REAL broker, driven through the real entry point:
// `c8ctl nano work` (the pinned @camunda8/cli) serves one job of a deployed process whose service task
// links `prompt.md`, and a stub harness records the prompt it was given on stdin.
//
// The engine is a disposable single node on a random free loopback port, in a temp dir, killed at the end.
// Nothing of the host's engines, workers, c8ctl profiles or environment is used. Runs when a server
// binary is available (NANO_E2E_BINARY, or the installed platform package); the "Linked prompt against a
// real broker" CI job sets NANO_E2E_REQUIRED=1 so it cannot skip there.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { platformForHost } from '../lib/platforms.mjs';

const REPO = fileURLToPath(new URL('..', import.meta.url));
const CLI = join(REPO, 'node_modules', '@camunda8', 'cli', 'dist', 'index.js');
const JOB_TYPE = 'linked-prompt-e2e';
const PROMPT = '# Héllo from the broker ✓\n\nDo the linked thing.\n';
const INLINE = 'INLINE FALLBACK PROMPT';

function findServer() {
  if (process.env.NANO_E2E_BINARY) return process.env.NANO_E2E_BINARY;
  const host = platformForHost();
  const bin = host && join(REPO, 'node_modules', host.pkg, host.bin);
  return bin && existsSync(bin) ? bin : null;
}

const server = findServer();
const skip = process.platform === 'win32' ? 'POSIX only' : !server ? 'no nanobpmn server binary' : !existsSync(CLI) ? 'no @camunda8/cli (run npm ci)' : false;
if (process.env.NANO_E2E_REQUIRED) test('the linked-prompt broker test can run', () => assert.equal(skip, false, 'NANO_E2E_REQUIRED is set, but the test would skip'));

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="linkedPrompt" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t"/>
    <bpmn:serviceTask id="t">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="${JOB_TYPE}" retries="1"/>
        <zeebe:taskHeaders><zeebe:header key="io.nanobpm.agentTask.task.prompt" value="${INLINE}"/></zeebe:taskHeaders>
        <zeebe:linkedResources><zeebe:linkedResource resourceId="prompt.md" bindingType="latest" resourceType="GenericScript" linkName="prompt"/></zeebe:linkedResources>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e"/>
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>`;

// Loaded into the c8ctl process: records each typed read and its outcome, then hands on the real one.
const SPY = `import { appendFileSync } from 'node:fs';
let host;
Object.defineProperty(globalThis, 'c8ctl', { configurable: true, get: () => host, set(v) {
  const create = v.createClient;
  v.createClient = function (...a) {
    const client = create.apply(this, a);
    const read = client.getResourceContentBinary;
    client.getResourceContentBinary = function (...b) {
      const p = read.apply(this, b);
      const log = (outcome) => appendFileSync(process.env.TYPED_READS, JSON.stringify({ resourceKey: b[0]?.resourceKey, outcome }) + '\\n');
      Promise.resolve(p).then(() => log('ok'), (e) => log(String(e)));
      return p;
    };
    return client;
  };
  host = v;
} });
`;

const HARNESS = `import { readFileSync, writeFileSync } from 'node:fs';
writeFileSync(process.env.HARNESS_INPUT, readFileSync(0));
writeFileSync(process.env.AGENT_RESULT_FILE, JSON.stringify({ served: true }));
`;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const freePort = () => new Promise((resolve, reject) => {
  const s = createServer().once('error', reject).listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); });
});

/** Spawn with only the given env; `log` collects the output, `exited` resolves at the end. */
function run(cmd, args, opts) {
  const child = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'pipe'], ...opts });
  child.log = '';
  for (const s of [child.stdout, child.stderr]) s.on('data', (d) => { child.log += d; });
  child.exited = new Promise((r) => { child.once('error', (e) => { child.log += e; r(-1); }); child.once('close', r); });
  return child;
}
const running = (c) => c.pid !== undefined && c.exitCode === null && c.signalCode === null;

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

test('c8ctl nano work: a linked prompt deployed to a real broker reaches the harness through the typed SDK read', { skip, timeout: 110_000 }, async (t) => {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), 'nano-lp-')));
  const children = [];
  t.after(async () => {
    // The worker first, so that it can stop its harness and leave the engine cleanly.
    for (const c of children.reverse()) {
      if (!running(c)) continue;
      c.kill('SIGTERM');
      const forced = setTimeout(() => c.kill('SIGKILL'), 5_000);
      await c.exited;
      clearTimeout(forced);
    }
    rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
  });
  const at = (...p) => join(dir, ...p);
  for (const d of ['home', 'tmp', 'engine', 'state', 'c8ctl/plugins/node_modules']) mkdirSync(at(d), { recursive: true });
  const base = { PATH: process.env.PATH, HOME: at('home'), TMPDIR: at('tmp') };

  const port = await freePort();
  const url = `http://127.0.0.1:${port}`;
  const engine = run(server, [], {
    cwd: at('engine'),
    env: { ...base, PORT: String(port), NANOBPM_LISTEN: '127.0.0.1', NANOBPMN_NODE_ID: '0', NANOBPMN_NODES: url, NANOBPMN_PARTITIONS: '1', NANOBPMN_RF: '1', NANOBPMN_DATA_DIR: at('engine', 'data'), NANOBPMN_WORKSPACE_DIR: at('engine', 'ws'), NANOBPMN_CONSOLE: 'off' },
  });
  children.push(engine);
  await until('the engine', engine, () => fetch(`${url}/v2/topology`, { signal: AbortSignal.timeout(2_000) }).then((r) => r.ok, () => false), 30_000);

  // The plugin is installed the way c8ctl finds it: a package in its plugins directory.
  symlinkSync(REPO, at('c8ctl', 'plugins', 'node_modules', 'c8ctl-plugin-nano'));
  writeFileSync(at('spy.mjs'), SPY);
  writeFileSync(at('harness.mjs'), HARNESS);
  const env = {
    ...base,
    C8CTL_DATA_DIR: at('c8ctl'),
    C8CTL_NANO_HOME: at('state'),
    CAMUNDA_BASE_URL: url,
    CAMUNDA_AUTH_STRATEGY: 'NONE',
    NODE_OPTIONS: `--import=${pathToFileURL(at('spy.mjs')).href}`,
    TYPED_READS: at('typed-reads'),
    NANO_MIN_FREE_MB: '0', // take the job however full this machine's disk is
    NANO_SECRET_PREFLIGHT: 'off', // the job needs no GITHUB_TOKEN
    NANO_AGENTIC: 'off',
    NANO_AGENT_ENGINE: 'host', // no engine guard: the stub calls no engine, and the guard's read-only copies would block the cleanup
    C8CTL_NANO_TEST_OWNER_PID: String(process.pid),
  };
  const c8ctl = (...args) => { const c = run(process.execPath, [CLI, ...args], { cwd: dir, env }); children.push(c); return c; };

  const hire = c8ctl('nano', 'hire', '--name', 'stub', '--rank', 'junior', '--command', process.execPath, '--arg', at('harness.mjs'), '--model', 'stub', '--capabilities', 'e2e', '--env', `HARNESS_INPUT=${at('input.json')}`);
  assert.equal(await hire.exited, 0, hire.log);

  // The test's own calls use the SDK the c8ctl CLI resolves.
  const { createCamundaClient } = await import(pathToFileURL(createRequire(CLI).resolve('@camunda8/orchestration-cluster-api')).href);
  const camunda = createCamundaClient({ config: { CAMUNDA_REST_ADDRESS: url, CAMUNDA_AUTH_STRATEGY: 'NONE' } });
  const deployed = await camunda.createDeployment({ resources: [new File([BPMN], 'linked.bpmn'), new File([PROMPT], 'prompt.md')] });
  const resourceKey = String(deployed.resources[0]?.resourceKey);
  assert.match(resourceKey, /^\d+$/, JSON.stringify(deployed));

  const worker = c8ctl('nano', 'work', 'stub', '--name', 'linked-prompt-e2e', '--job-type', JOB_TYPE);
  // Answers when the process has completed (which takes the worker completing the job), else after requestTimeout.
  const done = camunda.createProcessInstance({ processDefinitionId: 'linkedPrompt', awaitCompletion: true, requestTimeout: 45_000, fetchVariables: ['served'] });
  const result = await Promise.race([done, worker.exited.then((code) => assert.fail(`the worker exited (${code})\n${worker.log.slice(-4000)}`))]);
  assert.equal(result.variables.served, true, `the harness result did not complete the process: ${JSON.stringify(result)}\n${worker.log.slice(-4000)}`);

  const input = JSON.parse(readFileSync(at('input.json'), 'utf8'));
  assert.ok(input.prompt.startsWith(PROMPT.trimEnd()), input.prompt.slice(0, 500));
  assert.ok(!input.prompt.includes(INLINE), 'the linked prompt wins over the inline one');
  const reads = !existsSync(at('typed-reads')) ? [] : readFileSync(at('typed-reads'), 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  assert.deepEqual(reads, [{ resourceKey, outcome: 'ok' }], 'read once, through the typed SDK method');
});
