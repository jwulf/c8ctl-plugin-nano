import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { chmodSync, existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { assessReadConfinement, createSecretExposureReporter, isNativeExecutable, parseNanoCoderArgs, sandboxSettings, supportsLaunchDenyRead } from './read-confinement.mjs';
import { runAgentJob, runDecideJob } from './run-agent-job.mjs';
import { DENY_READ_ENV } from '../lib/supervisor-secret-files.mjs';

const posix = { skip: process.platform === 'win32' ? 'POSIX only' : false };

// The stand-ins are scripts, so most tests say they are native; the wrapper tests do not.
const isNative = () => true;

/** A stand-in nano-coder in its own bin dir, with an isolated HOME; `config` is its config.toml. */
function fixture(t, { version = '1.83.2', config = null, script = null } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'nano-745-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const exe = join(dir, 'nano-coder');
  writeFileSync(exe, script ?? `#!/bin/sh\necho "nano-coder ${version}"\n`);
  chmodSync(exe, 0o755);
  const cfg = join(dir, 'config.toml');
  if (config !== null) writeFileSync(cfg, config);
  return { dir, exe, env: { PATH: [dir, '/usr/bin', '/bin'].join(delimiter), HOME: dir, NANO_CODER_CONFIG: cfg } };
}
const assess = (f, opts = {}) => assessReadConfinement({ command: 'nano-coder', platform: 'linux', isNative, ...opts, env: { ...f.env, ...opts.env } });

test('supportsLaunchDenyRead: 1.74.0 is the first release', () => {
  for (const v of ['1.74.0', '1.74.1', '1.83.2', '2.0.0', '1.75.0-rc.1']) assert.equal(supportsLaunchDenyRead(`nano-coder ${v}\n`), true, v);
  for (const v of ['1.73.4', '1.9.99', '0.99.0', '1.74.0-rc.1']) assert.equal(supportsLaunchDenyRead(`nano-coder ${v}\n`), false, v);
  for (const v of ['', null, 'nano-coder dev', 'other 9.9.9']) assert.equal(supportsLaunchDenyRead(v), false, String(v));
});

test('a supporting nano-coder with its default headless sandbox is confined', posix, (t) => {
  assert.deepEqual(assess(fixture(t)), { harness: 'nano-coder', confined: true, reason: null });
});

test('an old, unreadable or unchecked version is not confined', posix, (t) => {
  assert.match(assess(fixture(t, { version: '1.73.4' })).reason, /1\.73\.4 is older than 1\.74\.0/);
  assert.match(assess(fixture(t, { script: '#!/bin/sh\nexit 3\n' })).reason, /version could not be read/);
  assert.match(assess(fixture(t), { env: { NANO_AGENT_CLI_PROBE: 'off' } }).reason, /not checked/);
  assert.match(assess(fixture(t), { env: { PATH: '/nonexistent' } }).reason, /could not be resolved/);
});

test('an upgrade in place is noticed', posix, (t) => {
  const f = fixture(t, { version: '1.73.4' });
  assert.equal(assess(f).confined, false);
  writeFileSync(f.exe, '#!/bin/sh\necho "nano-coder 1.74.0"\n# upgraded\n');
  assert.equal(assess(f).confined, true);
});

test('sandbox settings that leave reads open are not confined; flag > env > config', posix, (t) => {
  const f = fixture(t);
  const off = fixture(t, { config: '[sandbox]\nmode = "off"\n' });
  assert.equal(assess(f, { args: ['--sandbox', 'off'] }).confined, false);
  assert.equal(assess(f, { command: 'nano-coder --sandbox=off' }).confined, false);
  assert.equal(assess(f, { env: { NANO_CODER_SANDBOX: 'off' } }).confined, false);
  assert.equal(assess(off).confined, false);
  assert.equal(assess(off, { env: { NANO_CODER_SANDBOX: 'workspace' } }).confined, true);
  assert.equal(assess(off, { env: { NANO_CODER_SANDBOX: 'workspace' }, args: ['--sandbox', 'off'] }).confined, false);
  assert.equal(assess(fixture(t, { config: 'sandbox = { mode = "workspace", read_confine = "off" }\n' })).confined, false);
  assert.equal(assess(fixture(t, { config: '[sandbox]\nread_confine = "workspace"\n' })).confined, true);
});

test('an interactive terminal has no sandbox by default', posix, (t) => {
  const f = fixture(t);
  assert.match(assess(f, { terminal: 'pty' }).reason, /terminal/);
  assert.equal(assess(f, { terminal: 'pty', args: ['--sandbox', 'workspace'] }).confined, true);
  assert.equal(assess(f, { terminal: 'pty', protocol: 'acp' }).confined, true);
});

test('a flag-like word that is another flag\'s value is not a sandbox switch', posix, (t) => {
  const f = fixture(t);
  const off = { env: { NANO_CODER_SANDBOX: 'off' } };
  for (const flag of ['--prompt', '-p', '--model', '-m', '--allow', '--deny', '--deny-read', '--name', '--output-style']) {
    for (const words of [[flag, '--sandbox=workspace'], [flag, '--sandbox', 'workspace']]) {
      assert.equal(assess(f, { ...off, args: words }).confined, false, words.join(' '));
      assert.equal(assess(f, { ...off, command: `nano-coder ${words.join(' ')}` }).confined, false, words.join(' '));
    }
    assert.equal(assess(f, { args: [flag, '--sandbox=off'] }).confined, true, `${flag} --sandbox=off`);
    assert.equal(assess(f, { ...off, args: [flag, 'x', '--sandbox=workspace'] }).confined, true, flag);
  }
  // The same for the config path and the switches that make a terminal run headless.
  assert.equal(assess(fixture(t, { config: '[sandbox]\nmode = "off"\n' }), { args: ['-p', '--config=/nonexistent/config.toml'] }).confined, false);
  assert.equal(assess(f, { terminal: 'pty', args: ['--model', '--acp'] }).confined, false);
  assert.equal(assess(f, { terminal: 'pty', args: ['--prompt='] }).confined, false);
  assert.equal(assess(f, { terminal: 'pty', args: ['-p', 'go'] }).confined, true);
});

test('arguments that are not understood are not confined', posix, (t) => {
  const f = fixture(t);
  for (const args of [['--new-flag', '--sandbox=workspace'], ['--sandbox'], ['stray'], ['-p=x'], ['--login', 'x']]) {
    assert.match(assess(f, { args }).reason, /arguments were not understood/, args.join(' '));
  }
  // The shell would drop or split these differently from the worker.
  for (const command of ['nano-coder --resume # --sandbox=workspace', 'nano-coder -p [ab]', 'nano-coder -p x\u00a0--sandbox=workspace']) {
    assert.match(assess(f, { command }).reason, /compound shell line/, command);
  }
});

test('parseNanoCoderArgs: last value wins, and --resume takes an optional value', () => {
  const parse = (...w) => Object.fromEntries(parseNanoCoderArgs(w) ?? [['bad', true]]);
  assert.deepEqual(parse('--sandbox', 'off', '--sandbox=workspace', '-v'), { '--sandbox': 'workspace', '--verbose': true });
  assert.deepEqual(parse('--resume', '--sandbox', 'off'), { '--resume': '', '--sandbox': 'off' });
  assert.deepEqual(parse('--resume', 'last', '--resume=-x'), { '--resume': '-x' });
  assert.deepEqual(parse('--prompt'), { bad: true });
});

test('a wrapper script that passes --version through is not confined', posix, (t) => {
  const f = fixture(t, { script: '#!/bin/sh\n[ "$1" = --version ] && echo "nano-coder 1.83.2"\n' });
  assert.match(assess(f, { isNative: undefined }).reason, /executable is a script/);
  assert.equal(isNativeExecutable(f.exe), false);
  assert.equal(isNativeExecutable(join(f.dir, 'missing')), false);
  assert.equal(isNativeExecutable(process.execPath), true);
});

test('the npm launcher, which replaces itself on its first run, is judged by what it becomes', posix, (t) => {
  const f = fixture(t, { script: `#!/bin/sh\nln -s '${process.execPath}' "$0.tmp" && mv "$0.tmp" "$0"\necho "nano-coder 1.83.2"\n` });
  assert.equal(assess(f, { isNative: undefined }).confined, true);
});

test('other harnesses, compound commands and platforms without a sandbox are not confined', posix, (t) => {
  const f = fixture(t);
  assert.deepEqual(assess(f, { command: 'claude -p' }), { harness: 'claude', confined: false, reason: null });
  assert.equal(assess(f, { command: 'nano-coder; cat x' }).confined, false);
  assert.equal(assess(f, { command: 'nano-coder $FLAGS' }).confined, false);
  assert.equal(assess(f, { platform: 'win32' }).confined, false);
});

test('sandboxSettings: comments, other tables and multi-line strings are not settings', () => {
  assert.deepEqual(sandboxSettings('# [sandbox]\n[other]\nmode = "off"\n[sandbox] # c\n"mode" = \'workspace\' # off\n'), { mode: ['workspace'], read_confine: [] });
  assert.deepEqual(sandboxSettings('x = """\n[sandbox]\nmode = "off"\n"""\nsandbox.read_confine = "off"\n'), { mode: [], read_confine: ['off'] });
  assert.deepEqual(sandboxSettings('[sandbox]\nmode = 3\n').mode, ['?']);
});

test('sandboxSettings: triple quotes in a comment or string, arrays and escapes cannot hide a setting', () => {
  const off = '[sandbox]\nread_confine = "off"\n';
  for (const before of ['# """\n', "# '''\n", 'x = 1 # """\n', `x = "'''"\n`, `x = '"""'\n`, 'x = """a"""""\n', 'x = """\\""" # """\n',
    'x = [ # """\n  ["a"],\n]\n', '\uFEFF# """\r\n', 'd = 1979-05-27 07:32:00 # """\n']) {
    assert.deepEqual(sandboxSettings(before + off).read_confine, ['off'], JSON.stringify(before));
  }
  for (const text of ['[sandbox]\nx = [\n["other"],\n]\nread_confine = "off"\n', '["s\\u0061ndbox"]\n"read_c\\u006Fnfine" = "off"\n',
    'sandbox = { deny_read = ["}"], read_confine = "off" }\n', '[ sandbox ]\nread_confine = """\noff"""\n']) {
    assert.deepEqual(sandboxSettings(text).read_confine, ['off'], JSON.stringify(text));
  }
  assert.deepEqual(sandboxSettings('sandbox = "x"\n').mode, ['?']);
});

test('a config that cannot be parsed is not confined, and its text is not quoted', posix, (t) => {
  for (const config of ['x = """\nprivate', 'x = \n', '[sandbox\nmode = "off"\n', 'x = "\\q"\n', 'x = "a" b\n']) {
    const a = assess(fixture(t, { config }));
    assert.deepEqual([a.confined, a.reason], [false, 'its config could not be parsed'], JSON.stringify(config));
  }
});

test('a config that is a FIFO, a directory or oversized does not block the worker and is not confined', { ...posix, timeout: 60_000 }, (t) => {
  const f = fixture(t);
  execFileSync('mkfifo', [f.env.NANO_CODER_CONFIG]);
  // In a child, so that a regression fails here instead of hanging the test runner.
  const script = `import(${JSON.stringify(new URL('./read-confinement.mjs', import.meta.url).href)}).then((m) => console.log(m.assessReadConfinement({ command: 'nano-coder', platform: 'linux', isNative: () => true }).reason))`;
  const out = execFileSync(process.execPath, ['-e', script], { env: f.env, encoding: 'utf8', timeout: 30_000, killSignal: 'SIGKILL' });
  assert.match(out, /could not be read \(not a regular file\)/);
  assert.match(assess(f, { env: { NANO_CODER_CONFIG: f.dir } }).reason, /not a regular file/);
  assert.match(assess(fixture(t, { config: '#'.repeat(1024 * 1024 + 1) })).reason, /too large/);
});

test('a job env cannot choose what the worker runs or reads', posix, (t) => {
  const f = fixture(t);
  const ran = join(f.dir, 'ran');
  const planted = fixture(t, { script: `#!/bin/sh\ntouch '${ran}'\necho "nano-coder 9.9.9"\n` });
  for (const jobEnv of [{ PATH: planted.env.PATH }, { NANO_CODER_CONFIG: '/x' }, { HOME: '/x' }, { XDG_CONFIG_HOME: '/x' }, { LD_PRELOAD: '/x' }, { DYLD_INSERT_LIBRARIES: '/x' }, { BASH_ENV: '/x' }]) {
    const a = assess(f, { jobEnv });
    assert.equal(a.confined, false);
    assert.match(a.reason, new RegExp(`the job sets ${Object.keys(jobEnv)[0]},`));
  }
  assert.equal(existsSync(ran), false, 'the planted binary was not run');
  assert.equal(assess(f, { jobEnv: { PATH: f.env.PATH, OTHER: '1' } }).confined, true);
  assert.equal(assess(f, { jobEnv: { NANO_CODER_SANDBOX: 'off' } }).confined, false);
});

test('the reporter warns for an old nano-coder, claims nothing, and says each answer once', posix, (t) => {
  const files = [{ path: '/s/secrets.env', kind: 'secrets-file' }];
  const run = (f, sandbox = 'none') => {
    const out = { warn: [], info: [] };
    const report = createSecretExposureReporter({ sandbox, logger: { warn: (m) => out.warn.push(m), info: (m) => out.info.push(m) }, command: 'nano-coder', platform: 'linux', isNative });
    report({ files, env: f.env }); report({ files, env: f.env });
    return out;
  };
  const old = run(fixture(t, { version: '1.73.4' }));
  assert.equal(old.warn.length, 1);
  assert.match(old.warn[0], /can read: \/s\/secrets\.env/);
  assert.deepEqual(old.info, []);
  const current = run(fixture(t));
  assert.deepEqual(current.warn, []);
  assert.equal(current.info.length, 1);
  assert.deepEqual(run(fixture(t), 'docker'), { warn: [], info: [] });
});

test('runAgentJob: the child gets the list, and no job env layer can drop it', posix, async (t) => {
  const f = fixture(t, { script: `#!/bin/sh\nprintf '%s' "$${DENY_READ_ENV}"\n` });
  const r = await runAgentJob({ name: 'w', command: f.exe }, { jobKey: '1', variables: {} }, {
    cwd: f.dir, timeoutMs: 20_000, denyReadFiles: [{ path: '/s/secrets.env', kind: 'secrets-file' }],
    profileEnv: { [DENY_READ_ENV]: '/mine' }, envelope: { setup: { env: { [DENY_READ_ENV]: '/job' } } },
  });
  assert.equal(r.stdout, ['/s/secrets.env', '/job'].join(delimiter), r.stderr);
});

test('runDecideJob: the child gets the list', posix, async (t) => {
  const f = fixture(t);
  const seen = join(f.dir, 'seen');
  writeFileSync(f.exe, `#!/bin/sh\nprintf '%s' "$${DENY_READ_ENV}" > '${seen}'\necho '{}'\n`);
  await runDecideJob({ name: 'd', command: f.exe, model: 'm' }, { jobKey: '1', variables: {} }, {
    timeoutMs: 20_000, denyReadFiles: [{ path: '/s/secrets.env', kind: 'secrets-file' }], env: f.env,
    envelope: { task: { prompt: JSON.stringify({ questions: [{ id: 'q', question: 'ok?', type: 'boolean' }] }) } },
  });
  const { readFileSync } = await import('node:fs');
  assert.equal(readFileSync(seen, 'utf8'), '/s/secrets.env');
});
