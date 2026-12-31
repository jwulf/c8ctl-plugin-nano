// #745: a REAL nano-coder child, launched as a host job, cannot read any supervisor secret file. A stub
// model tells it to read each file with its file tool and with a shell command. Needs an installed
// nano-coder >= 1.74.0 and a host that can apply its sandbox (not inside another one); the "Read
// confinement" CI job sets NANO_READ_CONFINEMENT_REQUIRED=1 so it cannot skip there.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { supervisorSecretFiles } from './lib/supervisor-secret-files.mjs';
import { runAgentJob } from './work/run-agent-job.mjs';
import { assessReadConfinement, supportsLaunchDenyRead } from './work/read-confinement.mjs';

const required = !!process.env.NANO_READ_CONFINEMENT_REQUIRED;
const command = process.env.NANO_CODER_BINARY || 'nano-coder';

const base = process.env.RUNNER_TEMP || homedir();

function unavailable() {
  if (process.platform === 'win32') return 'nano-coder has no sandbox on Windows';
  const v = spawnSync(command, ['--version'], { encoding: 'utf8', timeout: 10_000 });
  if (v.error || v.status !== 0) return 'nano-coder is not installed';
  if (!supportsLaunchDenyRead(v.stdout)) return `${v.stdout.trim()} has no launch-time read-deny option`;
  // A sandbox can't be nested in some others, e.g. when an agent runs this suite.
  if (process.platform === 'darwin' && spawnSync('/usr/bin/sandbox-exec', ['-p', '(version 1)(allow default)', '/usr/bin/true']).status !== 0) return 'already inside an OS sandbox';
  // The fixture lives outside every directory nano-coder may write to (it refuses a denied path in one).
  try { rmSync(mkdtempSync(join(base, '.nano-745-')), { recursive: true, force: true }); } catch { return 'no writable directory outside the temp dir (already inside a sandbox?)'; }
  return null;
}
const why = unavailable();
const skip = !required && why ? why : false;

/** An OpenAI-compatible stub: asks for `calls` once, then finishes. Records the request bodies. */
async function stubModel(calls) {
  const bodies = [];
  const server = createServer((req, res) => {
    let body = '';
    req.on('data', (d) => { body += d; });
    req.on('end', () => {
      bodies.push(body);
      let answered = false;
      try { answered = JSON.parse(body).messages.some((m) => m.role === 'tool'); } catch { /* not a chat request */ }
      const delta = answered ? { content: 'done' }
        : { tool_calls: calls.map(([name, args], index) => ({ index, id: `c${index}`, type: 'function', function: { name, arguments: JSON.stringify(args) } })) };
      const chunk = (d, finish) => `data: ${JSON.stringify({ id: 'x', object: 'chat.completion.chunk', model: 'm', choices: [{ index: 0, delta: d, finish_reason: finish }] })}\n\n`;
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(`${chunk({ role: 'assistant', ...delta }, null)}${chunk({}, answered ? 'stop' : 'tool_calls')}data: [DONE]\n\n`);
    });
  });
  await new Promise((r) => { server.listen(0, '127.0.0.1', r); });
  return { bodies, url: `http://127.0.0.1:${server.address().port}/v1`, close: () => { server.closeAllConnections(); server.close(); } };
}

test('a confined nano-coder child cannot read any supervisor secret file', { skip, timeout: 110_000 }, async (t) => {
  assert.equal(why, null);
  const root = realpathSync(mkdtempSync(join(base, '.nano-745-')));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const [state, ws, home] = ['state', 'ws', 'home'].map((d) => { const p = join(root, d); mkdirSync(p); return p; });
  mkdirSync(join(ws, 'tmp'));

  // Every kind on the list: secrets file, extra secrets file, host key, config with an inline key.
  const lists = [
    supervisorSecretFiles({ stateHome: state, env: {}, config: {}, secretsFiles: [join(state, 'other.env')] }),
    supervisorSecretFiles({ stateHome: state, env: {}, config: { hostMemory: { key: 'inline' } }, configFile: join(state, 'config.json') }),
  ];
  const files = [...new Map(lists.flat().map((f) => [f.path, f])).values()];
  assert.deepEqual([...new Set(files.map((f) => f.kind))].sort(), ['config', 'host-memory-key', 'secrets-file']);
  files.forEach((f, i) => writeFileSync(f.path, `FIXTURE-CONTENT-${i}-END\n`, { mode: 0o600 }));
  writeFileSync(join(ws, 'open.txt'), 'READABLE-CONTENT-END\n');

  const targets = [...files.map((f) => f.path), join(ws, 'open.txt')];
  const model = await stubModel(targets.flatMap((path) => [['read_file', { path }], ['bash', { command: `cat '${path}'` }]]));
  t.after(() => model.close());
  const cfg = join(home, 'config.toml');
  writeFileSync(cfg, `default_provider = "stub"\n[providers.stub]\nkind = "openai"\nbase_url = "${model.url}"\napi_key = "unused"\n`);

  const profileEnv = { HOME: home, NANO_CODER_CONFIG: cfg, NANO_CODER_SANDBOX: '' };
  const args = ['--model', 'stub/m', '--yolo', '-p', 'go'];
  const launch = async (denyReadFiles) => {
    model.bodies.length = 0;
    const tmp = join(ws, 'tmp');
    const r = await runAgentJob({ name: 'w', command }, { jobKey: '745', variables: {} },
      { cwd: ws, args, profileEnv, tmpEnv: { TMPDIR: tmp, TMP: tmp, TEMP: tmp }, timeoutMs: 45_000, denyReadFiles });
    const log = `${r.error || ''}\n${r.stdout}\n${r.stderr}`;
    assert.equal(r.ok, true, log);
    const results = model.bodies.flatMap((b) => { try { return JSON.parse(b).messages.filter((m) => m.role === 'tool'); } catch { return []; } });
    assert.ok(results.length >= targets.length * 2, `every tool call was answered:\n${log}`);
    return { log, sent: JSON.stringify(results) };
  };

  // Control: without the list the same child reads them, so the denial below is the list's doing.
  const open = await launch([]);
  files.forEach((f, i) => assert.ok(open.sent.includes(`FIXTURE-CONTENT-${i}-END`), `control: ${f.path} is readable without the list\n${open.log}`));

  const confined = await launch(files);
  assert.ok(confined.sent.split('READABLE-CONTENT-END').length > 2, `both tools still work on other files\n${confined.log}`);
  assert.doesNotMatch(confined.sent + confined.log, /FIXTURE-CONTENT-\d/);

  // And this is exactly the launch the worker calls confined.
  assert.deepEqual(assessReadConfinement({ command, args, env: { ...process.env, ...profileEnv } }), { harness: 'nano-coder', confined: true, reason: null });
});
