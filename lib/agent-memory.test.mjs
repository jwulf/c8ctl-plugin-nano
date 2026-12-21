import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { agentMemoryEnv, agentMemoryMode, operatorNanoCoderConfigPath, tomlSecretInfo, tomlStatements, tomlStringValues, withMemoryDir } from './agent-memory.mjs';

const memoryDirOf = (toml) => toml.split('\n').filter((l) => /^\s*memory_dir\s*=/.test(l));

test('worker nano-coder never resolves the default user memory_dir', () => {
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  mkdirSync(join(home, '.config', 'nano-coder'), { recursive: true });
  writeFileSync(join(home, '.config', 'nano-coder', 'config.toml'),
    'model = "x/y"\nmemory_dir = "/operator/memory"\n[web]\nmemory_dir = "keep-in-table"\n');
  const env = agentMemoryEnv({ stateHome: state, env: {}, home });
  const cfg = readFileSync(env.NANO_CODER_CONFIG, 'utf8');
  const top = memoryDirOf(cfg.split('[web]')[0]);
  assert.deepEqual(top, [`memory_dir = ${JSON.stringify(join(state, 'agent-memory', 'memory'))}`]);
  assert.ok(!cfg.includes('/operator/memory'));
  assert.ok(!cfg.includes('.local/share/nano-coder'));
  assert.match(cfg, /model = "x\/y"/);
  assert.match(cfg, /\[web\]\nmemory_dir = "keep-in-table"/);
});

test('works without an operator config and honours NANO_CODER_CONFIG as the base', () => {
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const env1 = agentMemoryEnv({ stateHome: state, env: {}, home });
  assert.equal(memoryDirOf(readFileSync(env1.NANO_CODER_CONFIG, 'utf8')).length, 1);
  const base = join(home, 'custom.toml');
  writeFileSync(base, 'model = "a/b"\n');
  const env2 = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: base }, home });
  assert.match(readFileSync(env2.NANO_CODER_CONFIG, 'utf8'), /model = "a\/b"/);
  // idempotent when the base is the derived file itself
  const again = withMemoryDir(readFileSync(env2.NANO_CODER_CONFIG, 'utf8'), '/m');
  assert.equal(memoryDirOf(again).length, 1);
  assert.equal(again.split('# Generated').length, 2);
});

test('shared opt-out: config or env (env wins)', () => {
  assert.equal(agentMemoryMode('shared', {}), 'shared');
  assert.equal(agentMemoryMode('shared', { NANO_AGENT_MEMORY: 'isolated' }), 'isolated');
  assert.equal(agentMemoryMode(undefined, {}), 'isolated');
  assert.deepEqual(agentMemoryEnv({ stateHome: '/x', configValue: 'shared', env: {} }), {});
});

test('XDG_CONFIG_HOME is honoured before ~/.config (nano-coder resolver order)', () => {
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const xdg = mkdtempSync(join(tmpdir(), 'am-xdg-'));
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  mkdirSync(join(xdg, 'nano-coder'), { recursive: true });
  writeFileSync(join(xdg, 'nano-coder', 'config.toml'), 'model = "xdg/model"\n');
  assert.equal(operatorNanoCoderConfigPath({ XDG_CONFIG_HOME: xdg }, home), join(xdg, 'nano-coder', 'config.toml'));
  assert.equal(operatorNanoCoderConfigPath({ XDG_CONFIG_HOME: 'rel' }, home), join(home, '.config', 'nano-coder', 'config.toml'));
  assert.equal(operatorNanoCoderConfigPath({ XDG_CONFIG_HOME: xdg, NANO_CODER_CONFIG: '/c.toml' }, home), '/c.toml');
  const env = agentMemoryEnv({ stateHome: state, env: { XDG_CONFIG_HOME: xdg }, home });
  assert.match(readFileSync(env.NANO_CODER_CONFIG, 'utf8'), /model = "xdg\/model"/);
});

test('quoted root keys and multiline values are replaced whole (TOML-aware)', () => {
  const toml = [
    '"memory_dir" = "/op/a"',
    "'memory_dir' = '/op/b'",
    'memory_dir = """',
    '/op/c',
    '"""',
    "memory_dir = '''",
    "/op/d'''",
    'model = "x/y"',
    'tags = [',
    '  "a", # memory_dir = "no"',
    '  "]",',
    ']',
    '[web]',
    '"memory_dir" = "keep"',
  ].join('\n');
  const out = withMemoryDir(toml, '/m');
  assert.ok(!/\/op\//.test(out), out);
  assert.equal(tomlStatements(out).filter((st) => st.kind === 'kv' && st.table.length === 0 && st.key.join('.') === 'memory_dir').length, 1);
  assert.match(out, /tags = \[\n {2}"a",\n {2}"\]",\n\]/); // comments are dropped (#717 review)
  assert.match(out, /\[web\]\n"memory_dir" = "keep"/);
});

test('unparseable TOML fails open (no env patch)', () => {
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  const base = join(home, 'bad.toml');
  writeFileSync(base, 'memory_dir = """\nunterminated\n');
  const errs = [];
  assert.deepEqual(agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: base }, home, onError: (e) => errs.push(e) }), {});
  assert.equal(errs.length, 1);
  assert.throws(() => withMemoryDir('a.memory_dir = 1\nmemory_dir.x = 1\n', '/m'));
});

test('the original config is added to sandbox.deny_read (existing entries kept)', () => {
  const denyOf = (out) => out.split('\n').filter((l) => /deny_read/.test(l));
  assert.deepEqual(denyOf(withMemoryDir('model = "a"\n', '/m', { denyRead: '/src.toml' })), ['deny_read = ["/src.toml"]']);
  assert.match(withMemoryDir('[sandbox]\nmode = "x"\n[web]\n', '/m', { denyRead: '/s' }), /\[sandbox\]\ndeny_read = \["\/s"\]\nmode = "x"\n\[web\]/);
  assert.match(withMemoryDir('[sandbox]\ndeny_read = ["/a", "/b"]\n', '/m', { denyRead: '/s' }), /deny_read = \["\/s", "\/a", "\/b"\]/);
  assert.match(withMemoryDir('[sandbox]\ndeny_read = []\n', '/m', { denyRead: '/s' }), /deny_read = \["\/s"\]/);
  assert.match(withMemoryDir('[sandbox]\ndeny_read = [\n  "/a",\n]\n', '/m', { denyRead: '/s' }), /deny_read = \["\/s", \n {2}"\/a",\n\]/);
  assert.throws(() => withMemoryDir('sandbox.deny_read = ["/a"]\n', '/m', { denyRead: '/s' }));
  assert.throws(() => withMemoryDir('sandbox = { deny_read = ["/keep"] }\n', '/m', { denyRead: '/s' }));
  assert.throws(() => withMemoryDir('sandbox = { mode = "x" }\n', '/m', { denyRead: '/s' }));
  assert.throws(() => withMemoryDir('"sandbox".mode = "x"\n', '/m', { denyRead: '/s' }));
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  const src = join(home, 'custom-nano.toml');
  writeFileSync(src, 'model = "a/b"\n');
  const env = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: src }, home });
  assert.ok(readFileSync(env.NANO_CODER_CONFIG, 'utf8').includes(`deny_read = [${JSON.stringify(src)}]`));
  // re-deriving from the derived file itself does not deny the derived config
  const env2 = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: env.NANO_CODER_CONFIG }, home });
  assert.ok(!readFileSync(env2.NANO_CODER_CONFIG, 'utf8').includes(JSON.stringify(env.NANO_CODER_CONFIG)));
});

test('relative stateHome yields absolute config and memory_dir paths (#717 review)', async () => {
  const { mkdtempSync, readFileSync: rf, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { isAbsolute: abs, relative } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'am-rel-'));
  try {
    const rel = relative(process.cwd(), dir);
    const out = agentMemoryEnv({ stateHome: rel, env: { NANO_CODER_CONFIG: join(dir, 'none.toml') } });
    assert.ok(abs(out.NANO_CODER_CONFIG));
    assert.match(rf(out.NANO_CODER_CONFIG, 'utf8'), /memory_dir = "\//);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('derived config never contains a literal secret; old copies are deleted (#717 review)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'am-secret-'));
  const src = join(dir, 'op.toml');
  const secrets = ['sk-LITERAL-1', 'ghp_LITERAL2', 'pw-LITERAL-3', 'tok-LITERAL-4', 'inline-LITERAL-5', 'dotted-LITERAL-6', 'quoted-LITERAL-7', 'urlpw-LITERAL-8', 'urluser-LITERAL-9'];
  writeFileSync(src, [
    'model = "x"', `api_key = "${secrets[0]}"`,
    '[providers.openai]', `apiKey = "${secrets[0]}"`, `"github_token" = """`, `${secrets[1]}`, '"""',
    '[db]', `password = '${secrets[2]}'`, `auth.token = "${secrets[3]}"`,
    `proxy = { url = "http://localhost", api_key = "${secrets[4]}" }`, 'base_url = "http://localhost"',
    `providers = { openai.api_key = "${secrets[5]}" }`, `p2 = { "x" . 'api_key' = "${secrets[6]}" }`,
    `[remote]`, `base_url = "https://user:${secrets[7]}@example.com/v1"`, `urls = ["ftp://${secrets[8]}@example.com"]`, '',
  ].join('\n'));
  const state = join(dir, 'state');
  mkdirSync(join(state, 'agent-memory'), { recursive: true });
  const stale = join(state, 'agent-memory', 'nano-coder-config.toml.2147483646.tmp');
  writeFileSync(stale, `api_key = "${secrets[0]}"`);
  const patch = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: src }, home: dir });
  const out = readFileSync(patch.NANO_CODER_CONFIG, 'utf8');
  for (const s of secrets) assert.ok(!out.includes(s), `${s} leaked:\n${out}`);
  assert.match(out, /base_url = "http:\/\/localhost"/);
  assert.match(out, /model = "x"/);
  assert.throws(() => readFileSync(stale));
});

test('env-var selectors and token limits survive secret stripping (#717 review)', () => {
  const out = withMemoryDir([
    '[providers.custom]', 'api_key_env = "MY_KEY"', 'max_tokens = 4096', 'max_tokens_param = "max_completion_tokens"',
    'api_key = "sk-LIT"', 'x = { token_env = "T", token = "lit-T" }', '',
  ].join('\n'), '/m');
  assert.match(out, /api_key_env = "MY_KEY"/);
  assert.match(out, /max_tokens = 4096/);
  assert.match(out, /max_tokens_param = "max_completion_tokens"/);
  assert.ok(!out.includes('sk-LIT') && !out.includes('lit-T'), out);
});

test('a live concurrent writer temp file and a published copy are never deleted (#717 review)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'am-race-'));
  const state = join(dir, 'state');
  const root = join(state, 'agent-memory');
  mkdirSync(root, { recursive: true });
  // The parent process is alive: its temp file belongs to a concurrent worker.
  const live = join(root, `nano-coder-config.toml.${process.ppid}.tmp`);
  writeFileSync(live, 'x');
  const patch = agentMemoryEnv({ stateHome: state, env: {}, home: dir });
  assert.ok(existsSync(live));
  // A later failure (unparseable source) must not delete the published, stripped copy.
  const bad = join(dir, 'bad.toml');
  writeFileSync(bad, 'a = "unterminated\n');
  let err = null;
  assert.deepEqual(agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: bad }, home: dir, onError: (e) => { err = e; } }), {});
  assert.ok(err);
  assert.ok(existsSync(patch.NANO_CODER_CONFIG));
  // ...but an older non-stripped legacy copy is removed, even on failure.
  const legacy = join(root, 'nano-coder-config.toml');
  writeFileSync(legacy, 'api_key = "old"\n');
  agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: bad }, home: dir });
  assert.ok(!existsSync(legacy));
});

test('escaped inline keys, assignments in strings and comments (#717 review)', () => {
  const out = withMemoryDir([
    '# api_key = "sk-COMMENTED"',
    'custom = { "api\\u005fkey" = "sk-ESCAPED" }',
    'model = "m" # token = "tk-TRAILING"',
    '[sandbox] # password = "pw-HEADER"',
    '[permissions]',
    'deny = ["Bash(env GITHUB_TOKEN=x *)", "Read(~/.ssh)"]',
    '',
  ].join('\n'), '/m', { denyRead: '/orig.toml' });
  for (const s of ['sk-COMMENTED', 'sk-ESCAPED', 'tk-TRAILING', 'pw-HEADER']) assert.ok(!out.includes(s), out);
  assert.match(out, /deny = \["Bash\(env GITHUB_TOKEN=x \*\)", "Read\(~\/\.ssh\)"\]/);
  assert.match(out, /^model = "m"\n/m);
  assert.match(out, /^\[sandbox\]\n/m);
  // '#' inside a string value is not a comment.
  assert.match(withMemoryDir('url = "a#b"\n', '/m'), /url = "a#b"\n/);
});

test('cookie headers and named-secret commands are stripped; secrets masking controls kept (#717 review)', () => {
  const out = withMemoryDir([
    '[secrets]',
    'allow = ["not-a-secret"]',
    'inline = { command = "printf lit-INLINE" }',
    'other.command = "printf lit-DOTTED"',
    '[secrets.gateway]',
    'command = "printf lit-TABLE"',
    '[providers.x]',
    'headers = { Cookie = "c-INLINE" }',
    '[providers.y.headers]',
    'cookie = "c-TABLE"',
    'X-Trace = "keep"',
    '',
  ].join('\n'), '/m');
  for (const s of ['lit-INLINE', 'lit-DOTTED', 'lit-TABLE', 'c-INLINE', 'c-TABLE', '[secrets.gateway]']) assert.ok(!out.includes(s), out);
  assert.match(out, /^allow = \["not-a-secret"\]$/m);
  assert.match(out, /X-Trace = "keep"/);
});

test('workers with different source configs publish distinct files (#717 review)', () => {
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  const a = join(mkdtempSync(join(tmpdir(), 'am-a-')), 'a.toml');
  const b = join(mkdtempSync(join(tmpdir(), 'am-b-')), 'b.toml');
  writeFileSync(a, 'model = "A"\n');
  writeFileSync(b, 'model = "B"\n');
  const pa = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: a } }).NANO_CODER_CONFIG;
  const pb = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: b } }).NANO_CODER_CONFIG;
  assert.notEqual(pa, pb);
  assert.match(readFileSync(pa, 'utf8'), /model = "A"/);
  assert.match(readFileSync(pb, 'utf8'), /model = "B"/);
  assert.equal(agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: a } }).NANO_CODER_CONFIG, pa);
});

test('named-secret files stay read-denied in the derived config (~, relative, dotted, inline)', () => {
  const out = withMemoryDir([
    '[secrets]',
    'gw2 = { command = "x", file = "rel/p" }',
    '[secrets.gateway]',
    'file = "~/gw-pass"',
    '[secrets.abs]',
    "file = '/abs/p'",
  ].join('\n'), '/m', { denyRead: '/src.toml', home: '/h', baseDir: '/cfg' });
  assert.match(out, /deny_read = \["\/src.toml", "\/cfg\/rel\/p", "\/h\/gw-pass", "\/abs\/p"\]/);
  assert.doesNotMatch(out, /gw-pass"\n|command/);
  assert.match(withMemoryDir('secrets.n.file = "/f"\n', '/m'), /deny_read = \["\/f"\]/);
});

test('secrets.mask_keys names are stripped case-insensitively (regular and inline keys)', () => {
  const out = withMemoryDir([
    '[secrets]',
    "mask_keys = ['X-Company-Sig', \"Other\\u002dKey\"]",
    '[providers.x.headers]',
    'x-company-sig = "lit1"',
    'keep = 1',
    '[providers.y]',
    'headers = { OTHER-KEY = "lit2", fine = "v" }',
  ].join('\n') + '\n', '/m');
  assert.doesNotMatch(out, /lit1|lit2/);
  assert.match(out, /keep = 1/);
  // A root inline secrets table mixes masking controls with sources: refused (fail open).
  assert.throws(() => withMemoryDir('secrets = { mask_keys = ["Sig"] }\n[p]\nsig = "lit3"\n', '/m'));
});

test('secrets masking controls (mask_keys, files) survive in every table/dotted form', () => {
  for (const t of [
    '[secrets]\nmask_keys = ["webhook_sig"]\nfiles = ["/custom/credentials.json"]\n',
    'secrets.mask_keys = ["webhook_sig"]\nsecrets.files = ["/custom/credentials.json"]\n',
  ]) {
    const out = withMemoryDir(t, '/m');
    assert.match(out, /mask_keys = \["webhook_sig"\]/, t);
    assert.match(out, /files = \["\/custom\/credentials.json"\]/, t);
  }
  assert.throws(() => withMemoryDir('secrets = { files = ["/c"] }\n', '/m'));
});

test('nested inline named-secret files stay read-denied; undecodable key forms fail closed', () => {
  // A root inline secrets table is refused (fail open to the operator config's own protections).
  assert.throws(() => withMemoryDir('secrets = { gateway = { file = "/operator/gateway-password" } }\n', '/m', { denyRead: '/orig' }));
  const out = withMemoryDir('[secrets]\ngateway = { file = "/operator/gateway-password" }\n', '/m', { denyRead: '/orig' });
  assert.match(out, /deny_read = \["\/orig", "\/operator\/gateway-password"\]/);
  assert.doesNotMatch(out, /gateway =/);
  // Escaped keys are decoded by the scanner, so their file is denied.
  assert.match(withMemoryDir('[secrets]\ngw = { "fi\\u006ce" = "/x" }\n', '/m', { denyRead: '/orig' }), /deny_read = \["\/orig", "\/x"\]/);
  assert.throws(() => withMemoryDir('secrets = { gw = { "fi\\u006ce" = "/x" } }\n', '/m', { denyRead: '/orig' }));
  // Dotted inline paths and multiline-string values are unsupported forms: fail open, never publish without the deny.
  for (const t of ['secrets = { gw.file = "/x" }\n', 'secrets = { gw = { file = """/x""" } }\n', 'secrets = { mask_keys = """x""" }\n']) {
    assert.throws(() => withMemoryDir(t, '/m', { denyRead: '/orig' }), t);
  }
  // Dotted inline paths and multiline values under [secrets] come from the parsed entries: denied.
  for (const t of ['[secrets]\ngw = { a.file = "/x" }\n', "[secrets]\ngw = { file = '''/x''' }\n"]) {
    assert.match(withMemoryDir(t, '/m', { denyRead: '/orig' }), /deny_read = \["\/orig", "\/x"\]/, t);
  }
});

test('URL userinfo hidden by escapes or continuations is stripped; multiline file quote runs decode exactly', () => {
  for (const v of ['"https://user:pw\\u0040example.com/v1"', '"https://user:pw\\U00000040example.com/v1"', '"""https://user:pw\\\n  @example.com/v1"""']) {
    const out = withMemoryDir(`base_url = ${v}\n`, '/m');
    assert.ok(!out.includes('example.com'), v);
  }
  for (const [v, want] of [['"""/operator/credential""""', '/operator/credential"'], ['"""/op/c"""""', '/op/c""'], ["'''/op/c''''", "/op/c'"]]) {
    const out = withMemoryDir(`[secrets.gw]\nfile = ${v}\n`, '/m');
    assert.ok(out.includes(`deny_read = [${JSON.stringify(want)}]`), out);
  }
});

test('escaped backslash pairs are consumed before \\e / \\U / continuations (#717 review)', () => {
  assert.deepEqual(tomlStringValues('"/op/cred\\\\example"'), ['/op/cred\\example']);
  assert.deepEqual(tomlStringValues('"/op/cred\\\\U0001F600"'), ['/op/cred\\U0001F600']);
  assert.deepEqual(tomlStringValues('"a\\eb\\U0001F600"'), ['a\u001bb\u{1F600}']);
  assert.deepEqual(tomlStringValues('"""x\\\\\ny"""'), ['x\\\ny']);
  assert.deepEqual(tomlStringValues('"""x\\\n   y"""'), ['xy']);
  assert.throws(() => tomlStringValues('"bad\\q"'));
  const info = tomlSecretInfo('[secrets.a]\nfile = "/op/cred\\\\example"\n', { baseDir: '/' });
  assert.deepEqual(info.files, ['/op/cred\\example']);
});

test('relative named-secret files are denied against the harness cwd too (#717 review)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'am-cwd-'));
  const cfgDir = join(dir, 'cfg'); const job = join(dir, 'job'); mkdirSync(cfgDir); mkdirSync(job);
  writeFileSync(join(cfgDir, 'config.toml'), '[secrets.a]\nfile = "rel/key.txt"\n');
  const out = agentMemoryEnv({ stateHome: join(dir, 'state'), cwd: job, env: { NANO_CODER_CONFIG: join(cfgDir, 'config.toml') }, home: dir });
  const txt = readFileSync(out.NANO_CODER_CONFIG, 'utf8');
  assert.ok(txt.includes(JSON.stringify(join(job, 'rel/key.txt')).slice(1, -1)), txt);
  assert.ok(txt.includes(JSON.stringify(join(cfgDir, 'rel/key.txt')).slice(1, -1)), txt);
});

test('review round 20: apostrophe userinfo, escaped quote in multiline, ~user paths', () => {
  const out = withMemoryDir(`base_url = "https://operator:p'assword@example.com/v1"\n`, '/m');
  assert.ok(!out.includes("p'assword"));
  assert.deepEqual(tomlStringValues('"""/operator/credential\\"""suffix"""'), ['/operator/credential"""suffix']);
  assert.throws(() => tomlSecretInfo('[secrets.a]\nfile = "~user/credential"\n'));
});

test('review round 21: file syntax inside purpose text; env-backed named secrets fail open', () => {
  const t = `[secrets]\ngateway = { file = '''/operator/credential''', purpose = "Use {file='/example'} syntax" }\n`;
  const out = withMemoryDir(t, '/m', { denyRead: '/orig' });
  assert.match(out, /deny_read = \["\/orig", "\/operator\/credential"\]/);
  assert.doesNotMatch(out, /example/);
  // A non-string file value is an unsupported form.
  assert.throws(() => withMemoryDir('[secrets]\ngw = { file = 1 }\n', '/m', { denyRead: '/orig' }));
  // Env-backed sources: stripping the declaration would expose the inherited variable to bash.
  for (const e of ['[secrets.production]\nenv = "DEPLOY_VALUE"\n', 'secrets.production.env = "DEPLOY_VALUE"\n', '[secrets]\nproduction = { env = "DEPLOY_VALUE" }\n']) {
    assert.throws(() => withMemoryDir(e, '/m', { denyRead: '/orig' }), e);
  }
});

test('a source config inside the agent-memory dir is still denied unless it is a generated copy', () => {
  const home = mkdtempSync(join(tmpdir(), 'am-home-'));
  const state = mkdtempSync(join(tmpdir(), 'am-state-'));
  const root = join(state, 'agent-memory');
  mkdirSync(root, { recursive: true });
  const src = join(root, 'operator.toml');
  writeFileSync(src, 'model = "x/y"\napi_key = "sk-literal-secret-value"\n');
  const env = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: src }, home });
  const cfg = readFileSync(env.NANO_CODER_CONFIG, 'utf8');
  assert.ok(cfg.includes(JSON.stringify(src)), 'operator source in the agent-memory dir must be in deny_read');
  assert.ok(!cfg.includes('sk-literal-secret-value'));
  // Re-deriving from a verified generated copy does not deny the copy itself.
  const env2 = agentMemoryEnv({ stateHome: state, env: { NANO_CODER_CONFIG: env.NANO_CODER_CONFIG }, home });
  assert.ok(!readFileSync(env2.NANO_CODER_CONFIG, 'utf8').includes(JSON.stringify(env.NANO_CODER_CONFIG)));
});

test('derived copies unused for DERIVED_CONFIG_MAX_AGE_MS are reclaimed; fresh and published kept (#717 review)', async () => {
  const { utimesSync } = await import('node:fs');
  const { DERIVED_CONFIG_MAX_AGE_MS } = await import('./agent-memory.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'am-age-'));
  const root = join(dir, 'state', 'agent-memory');
  mkdirSync(root, { recursive: true });
  const old = join(root, 'nano-coder-config-aaaaaaaaaaaaaaaa.toml');
  const fresh = join(root, 'nano-coder-config-bbbbbbbbbbbbbbbb.toml');
  writeFileSync(old, 'x'); writeFileSync(fresh, 'y');
  const past = new Date(Date.now() - DERIVED_CONFIG_MAX_AGE_MS - 60_000);
  utimesSync(old, past, past);
  const env = { HOME: dir, XDG_CONFIG_HOME: join(dir, 'xdg') };
  const first = agentMemoryEnv({ stateHome: join(dir, 'state'), env, home: dir });
  utimesSync(first.NANO_CODER_CONFIG, past, past);
  const r = agentMemoryEnv({ stateHome: join(dir, 'state'), env, home: dir });
  assert.equal(r.NANO_CODER_CONFIG, first.NANO_CODER_CONFIG);
  assert.equal(existsSync(old), false);
  assert.equal(existsSync(fresh), true);
  assert.equal(existsSync(r.NANO_CODER_CONFIG), true);
});
