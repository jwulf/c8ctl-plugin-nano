// `nano proxy` command and service (issue #791). The server itself: proxy-core.test.mjs.
import { HERMETIC_STATE_HOME } from '../test-support/hermetic-state-home.mjs';
import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import http from 'node:http';
import { join } from 'node:path';
import { DEFAULT_PROXY_PORT, fetchProxyStatus, formatProxyStatus, parseProxyPort, proxyStatusLines, readRunningProxies } from './proxy.mjs';
import { parseNodeList } from './proxy-core.mjs';
import { buildProxyService, installProxyService, proxyServicePorts, uninstallProxyService } from './proxy-service.mjs';

const prevDir = process.env.C8CTL_NANO_SERVICE_DIR;
process.env.C8CTL_NANO_SERVICE_DIR = join(HERMETIC_STATE_HOME, 'units');
after(() => { if (prevDir === undefined) delete process.env.C8CTL_NANO_SERVICE_DIR; else process.env.C8CTL_NANO_SERVICE_DIR = prevDir; });

const ENTRY = new URL('../c8ctl-plugin.js', import.meta.url).href;
const listen = (s) => new Promise((r) => s.listen(0, '127.0.0.1', () => r(s.address().port)));
const quiet = { info() {}, warn() {}, error() {} };
const spec = { nodes: parseNodeList('https://node-0.example.com,https://node-1.example.com'), port: 8070 };
const invocation = { exec: '/usr/bin/node', entry: '/opt/c8ctl/bin.js' };

test('port: default, and rejects what is not a port', () => {
  assert.equal(parseProxyPort(undefined), DEFAULT_PROXY_PORT);
  assert.equal(parseProxyPort('9000'), 9000);
  for (const bad of ['0', '70000', '80a', '1.5']) assert.throws(() => parseProxyPort(bad), /invalid --port/);
});

test('the real command: runs, reports status to `nano status`, stops on SIGTERM', async (t) => {
  const node = http.createServer((req, res) => res.end('from node'));
  t.after(() => { node.closeAllConnections(); node.close(); });
  const nodeUrl = `http://127.0.0.1:${await listen(node)}`;
  const free = http.createServer(); const port = await listen(free); await new Promise((r) => free.close(r));

  const code = `const { commands } = await import(${JSON.stringify(ENTRY)}); await commands.nano.handler(['proxy'], ${JSON.stringify({ nodes: nodeUrl, port: String(port) })});`;
  const child = spawn(process.execPath, ['--input-type=module', '-e', code], { stdio: ['ignore', 'pipe', 'pipe'] });
  t.after(() => child.kill('SIGKILL'));
  let log = '';
  for (const s of [child.stdout, child.stderr]) s.on('data', (d) => { log += d; });
  const exited = new Promise((r) => child.on('close', r));
  for (let i = 0; i < 200 && !((await fetchProxyStatus(port))?.current && readRunningProxies().length); i++) {
    assert.equal(child.exitCode, null, log);
    await new Promise((r) => setTimeout(r, 50));
  }
  assert.equal(await (await fetch(`http://127.0.0.1:${port}/v2/x`)).text(), 'from node');
  const lines = await proxyStatusLines();
  assert.equal(lines.length, 2, lines.join('\n'));
  assert.ok(lines[0].includes(`http://localhost:${port} -> ${nodeUrl}`), lines[0]);
  assert.match(lines[1], /\* .* up /);
  child.kill('SIGTERM');
  assert.equal(await exited, 0, log);
  assert.deepEqual(readRunningProxies(), []);
});

test('status: another program on the port is not taken for a proxy', async (t) => {
  const other = http.createServer((req, res) => res.end('{}'));
  t.after(() => { other.closeAllConnections(); other.close(); });
  assert.equal(await fetchProxyStatus(await listen(other)), null);
  assert.match(formatProxyStatus(8070, null)[0], /not responding/);
});

test('service files run the foreground command and restart it', () => {
  const env = { PATH: '/bin', NODE_EXTRA_CA_CERTS: '/etc/ca.pem', CAMUNDA_CLIENT_SECRET: 'x' };
  const unit = buildProxyService(spec, { platform: 'linux', env, invocation });
  assert.match(unit.text, /ExecStart=.*nano"? "?proxy"? "?run"? "?--nodes"? "?https:\/\/node-0\.example\.com,https:\/\/node-1\.example\.com"? "?--port"? "?8070/);
  assert.match(unit.text, /Restart=/);
  assert.match(unit.text, /failover proxy/);
  assert.match(unit.text, /NODE_EXTRA_CA_CERTS/);
  const plist = buildProxyService(spec, { platform: 'darwin', env, invocation });
  assert.match(plist.text, /<string>proxy<\/string>\s*<string>run<\/string>\s*<string>--nodes<\/string>/);
  assert.match(plist.text, /KeepAlive/);
  for (const s of [unit, plist]) assert.doesNotMatch(s.text, /CLIENT_SECRET/);
});

for (const platform of ['linux', 'darwin']) {
  test(`install and uninstall on ${platform}`, async () => {
    const calls = [];
    const run = (args) => { calls.push(args[0]); return { code: 0, stderr: '' }; };
    const opts = { platform, launchctl: run, systemctl: run, uid: 501, invocation };
    await installProxyService(spec, quiet, opts);
    const { path } = buildProxyService(spec, { platform, invocation });
    assert.match(readFileSync(path, 'utf8'), /node-1\.example\.com/);
    assert.deepEqual(proxyServicePorts(platform), [8070]);
    assert.deepEqual(calls, platform === 'linux' ? ['daemon-reload', 'enable', 'restart'] : ['bootout', 'enable', 'bootstrap']);
    await uninstallProxyService(8070, quiet, opts);
    assert.equal(existsSync(path), false);
    assert.deepEqual(proxyServicePorts(platform), []);
  });
}

test('a failed service start is an error', async () => {
  const systemctl = (args) => (args[0] === 'restart' ? { code: 1, stderr: 'boom' } : { code: 0 });
  await assert.rejects(installProxyService(spec, quiet, { platform: 'linux', systemctl, invocation }), /restart failed: boom/);
  await uninstallProxyService(8070, quiet, { platform: 'linux', systemctl: () => ({ code: 0 }) });
});
