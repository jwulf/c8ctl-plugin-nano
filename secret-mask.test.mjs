// Issue #509: secret masking at every sink that leaves the worker.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { registerExplicitSecret } from './lib/secret-mask.mjs';
import { createSecretMasker, secretValuesFromEnv, maskSettleJob, maskAgentResult, maskChunk, maskSecrets } from './lib/secret-mask.mjs';
import { createLogRing } from './supervisor-log-ring.mjs';

const GH = ['ghp', 'a1B2'.repeat(9)].join('_');

test('known values and their base64 / URL-encoded forms are masked', () => {
  const v = 'p@ss/w0rd+secret!';
  const m = createSecretMasker({ values: [v] });
  const b64 = Buffer.from(v).toString('base64');
  const out = m.mask(`raw=${v} b64 ${b64} url ${encodeURIComponent(v)}`);
  assert.ok(!out.includes(v) && !out.includes(b64) && !out.includes(encodeURIComponent(v)), out);
  assert.equal(m.counts().known, 3);
});

test('token shapes are masked with their kind', () => {
  const cases = {
    github: GH,
    aws: 'AKIA' + 'Q3EGRT5YHNXK2W4Z',
    slack: 'xox' + 'b-123456789012-abcdefABCDEF',
    stripe: 'sk_' + 'live_' + 'Zz9Yy8Xx7Ww6Vv5Uu4Tt',
    sk: 'sk-proj-abcdefghijklmnopqrstuvwx1234',
    jwt: ['eyJhbGciOiJIUzI1NiJ9', 'eyJzdWIiOiJ0ZXN0In0', 'c2lnbmF0dXJlLWZha2U'].join('.'),
    pem: ['-----BEGIN', 'RSA PRIVATE KEY-----\nZmFrZQ\n-----END RSA PRIVATE KEY-----'].join(' '),
  };
  for (const [kind, value] of Object.entries(cases)) {
    const out = maskSecrets(`before ${value} after`);
    assert.equal(out, `before [redacted:${kind}] after`, kind);
  }
});

test('secret-named keys, Authorization and userinfo are masked; the key stays', () => {
  assert.equal(maskSecrets('password=Hunter2Hunter2'), 'password=[redacted:keyed]');
  assert.equal(maskSecrets('{"token": "abcDEF123456"}'), '{"token": "[redacted:keyed]"}');
  assert.equal(maskSecrets('OPENAI_API_KEY=zz9Xy8Wv7Ut6'), 'OPENAI_API_KEY=[redacted:keyed]');
  assert.equal(maskSecrets('Authorization: Bearer abc.def.ghi123'), 'Authorization: Bearer [redacted:authorization]');
  assert.equal(maskSecrets('https://user:s3cretpw@example.com/x'), 'https://user:[redacted:userinfo]@example.com/x');
});

test('false positives: package.json, compose and workflow files are unchanged', () => {
  const pkg = JSON.stringify({ name: 'x', version: '1.2.3', keywords: ['c8ctl'], dependencies: { tokenizer: '^1.0.0', 'secret-sauce': '2.0.0' }, scripts: { test: 'node --test' } }, null, 2);
  const compose = 'services:\n  db:\n    image: postgres:16\n    environment:\n      POSTGRES_PASSWORD: postgres\n      API_KEY: ${API_KEY}\n';
  const wf = 'permissions:\n  id-token: write\njobs:\n  x:\n    secrets: inherit\n    steps:\n      - uses: actions/checkout@v4\n        with:\n          token: ${{ secrets.GITHUB_TOKEN }}\n      - uses: actions/cache@v4\n        with:\n          key: npm-${{ hashFiles(\'**/package-lock.json\') }}\n';
  const code = 'const token = getToken();\nconst password = process.env.PASSWORD;\n';
  for (const t of [pkg, compose, wf, code]) assert.equal(maskSecrets(t), t);
});

test('secretValuesFromEnv picks secret-named variables only', () => {
  const vals = secretValuesFromEnv({ GITHUB_TOKEN: 'tok123456', CAMUNDA_CLIENT_SECRET: 'cs1234567', ANTHROPIC_API_KEY: 'k1234567', NANO_AGENTIC_SECRET: 'agentic123', PATH: '/usr/bin:/bin', HOME: '/home/x', GH_TOKEN_TTL_MS: '300000' });
  assert.deepEqual(vals.sort(), ['agentic123', 'cs1234567', 'k1234567', 'tok123456']);
});

test('sink: job outcome — complete/fail are masked and counted by kind', async () => {
  const m = createSecretMasker({ values: ['myResolvedSecret'] });
  const calls = [];
  const s = maskSettleJob({ complete: (v) => calls.push(['c', v]), fail: (o) => calls.push(['f', o]) }, m);
  await s.complete({ output: `leaked myResolvedSecret and ${GH}`, nested: { a: ['myResolvedSecret'] } });
  const [, v] = calls[0];
  assert.equal(v.output, 'leaked [redacted:known] and [redacted:github]');
  assert.deepEqual(v.nested.a, ['[redacted:known]']);
  assert.deepEqual(v.secretRedactions, { known: 2, github: 1 });
  await s.fail({ errorMessage: `boom ${GH}`, retries: 1 });
  assert.equal(calls[1][1].errorMessage, 'boom [redacted:github]');
  assert.equal(calls[1][1].retries, 1);
  assert.ok(!JSON.stringify(calls).includes('myResolvedSecret'));
});

test('sink: no redactions → outcome variables carry no secretRedactions', async () => {
  const m = createSecretMasker();
  let got;
  await maskSettleJob({ complete: (v) => { got = v; }, fail() {} }, m).complete({ output: 'hello' });
  assert.deepEqual(got, { output: 'hello' });
});

test('sink: captured harness stdout/stderr/error', () => {
  const m = createSecretMasker({ values: ['abcdefSECRET'] });
  const r = maskAgentResult({ ok: true, stdout: 'x abcdefSECRET', stderr: `e ${GH}`, error: null }, m);
  assert.equal(r.stdout, 'x [redacted:known]');
  assert.equal(r.stderr, 'e [redacted:github]');
});

test('sink: transcript relay chunks (Buffer and encoded string) and ACP updates', () => {
  const m = createSecretMasker({ values: ['abcdefSECRET'] });
  const buf = maskChunk(m, Buffer.from('out abcdefSECRET'));
  assert.ok(Buffer.isBuffer(buf));
  assert.equal(buf.toString(), 'out [redacted:known]');
  const chunk = JSON.stringify({ nwfTranscriptEvent: 1, kind: 'message', text: `t ${GH}` });
  assert.equal(JSON.parse(maskChunk(m, chunk)).text, 't [redacted:github]');
  const untouched = Buffer.from('plain');
  assert.equal(maskChunk(m, untouched), untouched);
  const update = { sessionUpdate: 'tool_call', rawInput: { command: 'echo abcdefSECRET' }, content: [{ type: 'text', text: 'thought abcdefSECRET' }] };
  const masked = m.maskDeep(update);
  assert.equal(masked.rawInput.command, 'echo [redacted:known]');
  assert.equal(masked.content[0].text, 'thought [redacted:known]');
  assert.equal(update.rawInput.command, 'echo abcdefSECRET', 'input not mutated');
});

test('sink: supervisor log ring masks before writing to disk', () => {
  const dir = mkdtempSync(join(tmpdir(), 'mask-ring-'));
  const file = join(dir, 'w.log');
  const ring = createLogRing(file, 0);
  ring.write(`token leaked ${GH}\n`);
  ring.write(Buffer.from('plain line\n'));
  ring.close();
  assert.equal(readFileSync(file, 'utf8'), 'token leaked [redacted:github]\nplain line\n');
});

// #509 review round 1: class sweep — quoted literals, JSON-escaped known values, key-aware maskDeep.
import { createSecretMasker as _csm } from './lib/secret-mask.mjs';
import _test from 'node:test';
import _assert from 'node:assert/strict';
_test('#509 r1: quoted password literals with punctuation/spaces are masked', () => {
  const m = _csm();
  _assert.equal(m.mask('{"password":"Very.Strong123"}'), '{"password":"[redacted:keyed]"}');
  _assert.equal(m.mask("password = 'two words Here1'"), "password = '[redacted:keyed]'");
  _assert.equal(m.mask('password: "changeme"'), 'password: "changeme"');
  _assert.equal(m.mask('token = "${GH_TOKEN}"'), 'token = "${GH_TOKEN}"');
});
_test('#509 r1: JSON-escaped known values are masked in encoded chunks', () => {
  const secret = 'ab"c\\d\nefgh';
  const m = _csm({ values: [secret] });
  const out = m.mask(JSON.stringify({ text: `x ${secret} y` }));
  _assert.ok(!out.includes(JSON.stringify(secret).slice(1, -1)), out);
  _assert.match(out, /\[redacted:known\]/);
});
_test('#509 r1: maskDeep uses property names', () => {
  const m = _csm();
  const out = m.maskDeep({ password: 'Hunter2Hunter2', nested: { api_key: 'abc123XYZ789' }, Authorization: 'Bearer abcdefgh1234', name: 'Hunter2Hunter2', pw2: { token: '${X}' } });
  _assert.equal(out.password, '[redacted:keyed]');
  _assert.equal(out.nested.api_key, '[redacted:keyed]');
  _assert.equal(out.Authorization, 'Bearer [redacted:authorization]');
  _assert.equal(out.name, 'Hunter2Hunter2');
  _assert.equal(out.pw2.token, '${X}');
  _assert.ok(m.counts().keyed >= 2);
});
_test('#509 r1: runOpts carries the masker; stream tee + producer prompt + short checkpoint secrets masked', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  _assert.match(src, /secretMasker: jobMasker,/);
  _assert.match(src, /runAgentJob\(profile, job, runOpts\)/);
  _assert.match(src, /logger\.info\(jobMasker\.mask\(line\)\)/);
  _assert.match(src, /logger\.warn\(jobMasker\.mask\(line\)\)/);
  _assert.match(src, /registerExplicitSecret\(jobMasker, [^\n]*githubCloneTokenWithSource[^\n]*\.token\); agentInstanceProducer = createAgentInstanceProducer\(\{[^}]*envelope: jobMasker\.maskDeep\(envelope\)/);
  _assert.match(src, /secretValues: \[\.\.\.Object\.values\(resolved/);
});

// ---- review round 2 (#509) ----
import { maskTranscriptChunk, maskLogger, maskStdoutKeepingResults } from './lib/secret-mask.mjs';
test('#509: explicit short secrets are masked; inferred short ones are not', () => {
  const m = createSecretMasker();
  m.addValues(['aB12!'], { explicit: true });
  assert.equal(m.mask('val aB12! end'), 'val [redacted:known] end');
  const n = createSecretMasker(); n.addValues(['aB12!']);
  assert.equal(n.mask('aB12!'), 'aB12!');
});
test('#509: transcript events are decoded and masked structurally', () => {
  const m = createSecretMasker();
  const ev = JSON.stringify({ nwfTranscriptEvent: 1, kind: 'text', text: '{"password":"Very.Strong123"} Authorization: "x"' });
  const out = maskTranscriptChunk(m, ev);
  const parsed = JSON.parse(out);
  assert.ok(!out.includes('Very.Strong123'));
  assert.equal(parsed.kind, 'text');
  const plain = 'not json';
  assert.equal(maskTranscriptChunk(m, plain), plain);
});
test('#509: maskLogger masks job-scoped log strings with registered values', () => {
  const m = createSecretMasker(); m.addValues(['customSecretXYZ'], { explicit: true });
  const lines = [];
  const log = maskLogger({ info: (s) => lines.push(s), warn: (s) => lines.push(s) }, m);
  log.info('gh api -f body=customSecretXYZ'); log.warn?.('ok');
  assert.deepEqual(lines, ['gh api -f body=[redacted:known]', 'ok']);
});
test('#509: a rotated token added later is masked alongside the old one', () => {
  const m = createSecretMasker();
  m.addValues(['oldTokenValue1'], { explicit: true }); m.addValues(['newTokenValue2'], { explicit: true });
  const b64 = Buffer.from('newTokenValue2').toString('base64');
  assert.ok(!m.mask(`oldTokenValue1 ${b64}`).includes('oldTokenValue1'));
  assert.ok(!m.mask(b64).includes(b64));
});
test('#509 review: every Authorization scheme masks its full credential (text + structured)', () => {
  const m = createSecretMasker();
  for (const [t, leak] of [
    ['Authorization: Negotiate TlRMTVNTUAABAAAAB4IIog==', 'TlRMTVNT'],
    ['Authorization: NTLM TlRMTVNTUAABAAAAB4IIog==', 'TlRMTVNT'],
    ['Proxy-Authorization: Digest username="a", response="6629fae49393a05397450978507c4ef1"', '6629fae4'],
    ['{"Authorization":"Bearer abcdefghijkl","x":1}', 'abcdefghijkl'],
  ]) { const out = m.mask(t); assert.ok(!out.includes(leak), out); assert.match(out, /\[redacted:authorization\]/); }
  assert.equal(JSON.parse(m.mask('{"Authorization":"Bearer abcdefghijkl","x":1}')).x, 1);
  const d = m.maskDeep({ authorization: 'Digest username="a", response="6629fae49393a05397450978507c4ef1"', Authorization: 'Negotiate TlRMTVNTUAABAAAAB4IIog==' });
  assert.ok(!JSON.stringify(d).includes('6629fae4') && !JSON.stringify(d).includes('TlRMTVNT'));
});
test('#509 review: JSON-escaped keyed credentials in formatted text/stdout are masked, escapes kept', () => {
  const m = createSecretMasker();
  const once = `decision: ${JSON.stringify({ password: 'Very.Strong123' })}`;
  assert.ok(!m.mask(once).includes('Very.Strong123'));
  const twice = `::nano:result:: ${JSON.stringify({ status: 'ok', summary: JSON.stringify({ password: 'Very.Strong123' }) })}`;
  const out = m.mask(twice);
  assert.ok(!out.includes('Very.Strong123'));
  assert.equal(JSON.parse(out.slice('::nano:result:: '.length)).status, 'ok');
});
test('#509 review: registerExplicitSecret registers a resolved credential before a durable sink; resolver errors are swallowed', () => {
  const m = createSecretMasker();
  registerExplicitSecret(m, () => 'cloneTok42');
  registerExplicitSecret(m, () => { throw new Error('x'); });
  registerExplicitSecret(m, () => null);
  assert.equal(m.mask('prompt cloneTok42'), 'prompt [redacted:known]');
});

test('JSON-escaped Authorization is masked; unquoted header stops at an unbalanced quote (#509)', () => {
  assert.equal(maskSecrets('{\\"Authorization\\":\\"Bearer abcdefghijk123\\"}'), '{\\"Authorization\\":\\"Bearer [redacted:authorization]\\"}');
  assert.equal(maskSecrets('curl -H "Authorization: Negotiate YIIabcdefgh123" https://x'), 'curl -H "Authorization: Negotiate [redacted:authorization]" https://x');
  assert.equal(maskSecrets('Authorization: Digest username="bob", response="abcdef123456"'), 'Authorization: Digest [redacted:authorization]');
});

test('placeholder detection only skips COMPLETE references (dollar/percent-prefixed literals are masked)', () => {
  const m = createSecretMasker();
  assert.ok(!m.mask('{"password":"$Abc12345!"}').includes('$Abc12345!'));
  assert.ok(!m.mask('https://user:%21Secret123@example.com/repo').includes('%21Secret123'));
  assert.ok(!m.mask('{"token":"<Zz9secretvalue"}').includes('Zz9secretvalue'));
  for (const ref of ['${DB_PASSWORD}', '$DB_PASSWORD', '%DB_PASSWORD%', '<your-password>', '{{ secrets.PW }}', '$(cat pw.txt)']) {
    const s = JSON.stringify({ password: ref });
    assert.equal(m.mask(s), s, ref);
    assert.deepEqual(m.maskDeep({ password: ref }), { password: ref }, ref);
  }
  assert.equal(m.maskDeep({ password: '$Abc12345!' }).password, '[redacted:keyed]');
});

test('maskDeep masks known secrets and token shapes used as property names (transcript + settle sinks)', async () => {
  const m = createSecretMasker({ values: ['myResolvedSecretXYZ'] });
  const out = m.maskDeep({ myResolvedSecretXYZ: 'enabled', nested: { ['ghp_' + 'a'.repeat(36)]: 1 } });
  assert.ok(!JSON.stringify(out).includes('myResolvedSecretXYZ'));
  assert.ok(!JSON.stringify(out).includes('ghp_'));
  const chunk = maskTranscriptChunk(m, JSON.stringify({ myResolvedSecretXYZ: 'enabled' }));
  assert.ok(!String(chunk).includes('myResolvedSecretXYZ'));
  let seen;
  const settle = maskSettleJob({ complete: async (v) => { seen = v; } }, m);
  await settle.complete({ myResolvedSecretXYZ: 'enabled' });
  assert.ok(!JSON.stringify(seen).includes('myResolvedSecretXYZ'));
});

test('#509: unquoted keyed $-prefixed literals are masked; $NAME/${X}/$(cmd) refs are not', () => {
  const m = createSecretMasker({});
  for (const s of ['password=$Abc12345!', 'export DB_PASSWORD=$Xy9abcdefg']) {
    assert.match(m.mask(s), /\[redacted:keyed\]/, s);
  }
  for (const s of ['password=$DB_PASS', 'token=${TOKEN}', 'password=$(cat f)']) {
    assert.equal(m.mask(s), s);
  }
});

// Round 5 review (#509).
import { createSecretMasker as _cm5 } from './lib/secret-mask.mjs';
import { test as _t5 } from 'node:test';
import _a5 from 'node:assert/strict';
_t5('doubly encoded JSON: interior escaped quote does not end the value (keyed + Authorization)', () => {
  for (const inner of [{ password: 'Long.Strong123"suffixSecret456' }, { Authorization: 'Digest username="bob", response="6629fae49393a05397450978507c4ef1"' }]) {
    const twice = JSON.stringify(JSON.stringify(inner));
    const m = _cm5();
    const out = m.mask(twice);
    _a5.doesNotMatch(out, /suffixSecret456|6629fae4/);
    const back = JSON.parse(JSON.parse(out));
    _a5.match(Object.values(back)[0], /\[redacted:/);
  }
});
_t5('maskDeep classifies by the original key name even when the key itself is a known value', () => {
  const m = _cm5({ values: ['password', 'Authorization'] });
  const out = m.maskDeep({ password: 'Hunter2Hunter2', Authorization: 'Bearer abcdefgh12345' });
  _a5.doesNotMatch(JSON.stringify(out), /Hunter2Hunter2|abcdefgh12345/);
});
_t5('GitHub Actions ${{ … }} expressions are placeholders', () => {
  const m = _cm5();
  const s = 'token: "${{ secrets.GITHUB_TOKEN }}"';
  _a5.equal(m.mask(s), s);
  _a5.deepEqual(m.maskDeep({ token: '${{ secrets.GITHUB_TOKEN }}' }), { token: '${{ secrets.GITHUB_TOKEN }}' });
});
_t5('uncapped log ring (NANO_SUPERVISOR_LOG_MAX_BYTES=0) still masks', async () => {
  const { createLogRing } = await import('./supervisor-log-ring.mjs');
  const fs = await import('node:fs'); const os = await import('node:os'); const path = await import('node:path');
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'lr-')); const f = path.join(d, 'w.log');
  const r = createLogRing(f, 0); r.write(`x ghp_${'a'.repeat(36)}\n`); r.close();
  _a5.doesNotMatch(fs.readFileSync(f, 'utf8'), /ghp_a/); fs.rmSync(d, { recursive: true, force: true });
});

// #509 review round 6: overlapping detectors and numeric known secrets.
test('a known value inside a token shape does not split the token', () => {
  const m = createSecretMasker({ values: ['github'] });
  const tok = 'github_pat_' + 'A'.repeat(40);
  const out = m.mask(`x ${tok} y`);
  assert.ok(!out.includes('AAAA'), out);
  assert.equal(out, 'x [redacted:github] y');
  const m2 = createSecretMasker({ values: ['ghp_' + 'B'.repeat(10) + 'zz'] });
  assert.ok(!m2.mask('ghp_' + 'B'.repeat(10) + 'zz' + 'C'.repeat(30)).includes('CCC'));
});

test('maskDeep masks numeric scalars equal to a known secret', () => {
  const m = createSecretMasker();
  m.addValues(['12345678901'], { explicit: true });
  const v = m.maskDeep({ pin: 12345678901, n: 42, arr: [12345678901] });
  assert.equal(v.pin, '[redacted:known]');
  assert.equal(v.n, 42);
  assert.equal(v.arr[0], '[redacted:known]');
});

test('a known value overlapping a key label cannot expose the labelled credential (review)', () => {
  for (const [text, secret] of [
    ['password=Zx9qLm2Vt7Pw', 'Zx9qLm2Vt7Pw'],
    ['password: "Zx9qLm2Vt7Pw"', 'Zx9qLm2Vt7Pw'],
    ['{\\"password\\":\\"Zx9qLm2Vt7Pw\\"}', 'Zx9qLm2Vt7Pw'],
    ['Authorization: Bearer Zx9qLm2Vt7Pw', 'Zx9qLm2Vt7Pw'],
    ['https://user:Zx9qLm2Vt7Pw@host/x', 'Zx9qLm2Vt7Pw'],
  ]) {
    const m = createSecretMasker({ values: ['password', 'Authorization', 'https://user'] });
    const out = m.mask(text);
    assert.ok(!out.includes(secret), `${text} -> ${out}`);
  }
});

test('#509 review: stdout result channels stay parseable when a numeric known secret is masked', () => {
  const m = createSecretMasker({ values: ['98765432109876'] });
  const stdout = 'log 98765432109876\n::nano:result:: {"status":"addressed","n":98765432109876}\n```json\n{"code":98765432109876,"ok":true}\n```\n';
  const r = maskAgentResult({ stdout }, m);
  assert.ok(!r.stdout.includes('98765432109876'));
  const line = r.stdout.split('\n').find((l) => l.startsWith('::nano:result::'));
  assert.deepEqual(JSON.parse(line.slice('::nano:result::'.length)), { status: 'addressed', n: '[redacted:known]' });
  const fence = r.stdout.match(/```json\n([\s\S]*?)```/)[1];
  assert.deepEqual(JSON.parse(fence), { code: '[redacted:known]', ok: true });
  assert.ok(r.stdout.startsWith('log [redacted:known]\n'));
});

test('#509 review: quoted credentials longer than the old detector limits are still masked', () => {
  const m = createSecretMasker();
  const long = 'aB3' + 'x'.repeat(3000);
  for (const text of [`password="${long}"`, `{\\"password\\":\\"${long}\\"}`, `{\\"Authorization\\":\\"Bearer ${long}\\"}`]) {
    assert.ok(!m.mask(text).includes(long), text.slice(0, 30));
  }
});

// #509 review round 10
test('form-urlencoded variant of a known secret is masked', () => {
  const m = createSecretMasker({ values: ['alpha beta+123!'] });
  assert.ok(!m.mask('body=alpha+beta%2B123%21').includes('alpha+beta'));
});
test('a known secret clipped at the head-kept end of truncated stdout is redacted', () => {
  const m = createSecretMasker({ values: ['supersecretvalue123'] });
  const r = maskAgentResult({ stdout: 'log line supersecr', truncated: true, stderr: 'X' }, m);
  assert.ok(!r.stdout.includes('supersecr'));
});
test('a known secret clipped at the tail-kept start of truncated stderr is redacted', () => {
  const m = createSecretMasker({ values: ['supersecretvalue123'] });
  const r = maskAgentResult({ stdout: '', stderr: 'value123 more', stderrTruncated: true }, m);
  assert.ok(!r.stderr.includes('value123'));
  assert.ok(r.stderr.endsWith(' more'));
});
test('untruncated output keeps ordinary edges', () => {
  const m = createSecretMasker({ values: ['supersecretvalue123'] });
  assert.equal(maskAgentResult({ stdout: 'supe' }, m).stdout, 'supe');
});

import { urlPasswordValues } from './lib/secret-mask.mjs';
_t5('#509: repository URL passwords are registered (raw, decoded, base64) but usernames are not', () => {
  assert.deepEqual(urlPasswordValues('https://alice:p%40ssW0rd9x@github.com/o/r.git').sort(), ['p%40ssW0rd9x', 'p@ssW0rd9x'].sort());
  assert.deepEqual(urlPasswordValues('https://github.com/o/r.git'), []);
  assert.deepEqual(urlPasswordValues('https://alice@github.com/o/r.git'), []);
  assert.deepEqual(urlPasswordValues('git@github.com:o/r.git'), []);
  assert.deepEqual(urlPasswordValues(null), []);
  const m = createSecretMasker();
  m.addValues(urlPasswordValues('https://alice:p%40ssW0rd9x@github.com/o/r.git'), { explicit: true });
  const out = m.mask(`pw p@ssW0rd9x b64 ${Buffer.from('p@ssW0rd9x').toString('base64')} user alice`);
  assert.ok(!out.includes('p@ssW0rd9x') && !out.includes(Buffer.from('p@ssW0rd9x').toString('base64')), out);
  assert.ok(out.includes('alice'));
});

test('#509 lowercase percent escapes of a known secret are masked (URI + form)', () => {
  const m = createSecretMasker({ values: ['p@ss/w0rd+secret!'] });
  for (const s of ['p%40ss%2fw0rd%2bsecret!', 'p%40ss%2Fw0rd%2bsecret%21', 'x=p%40ss%2fw0rd%2bsecret%21&y=1']) {
    assert.ok(!m.mask(s).includes('w0rd'), s);
  }
  // clipped edge with lowercase escapes
  assert.ok(!m.maskEdges('tail p%40ss%2fw0').includes('w0'));
  // case-sensitive raw secret stays case-sensitive
  assert.equal(m.mask('P@SS/W0RD+SECRET!'), 'P@SS/W0RD+SECRET!');
});

test('#509 key-name and URL-scheme patterns do not rescan inside long identifiers (linear time)', () => {
  const m = createSecretMasker();
  const hy = 'a-'.repeat(20000) + 'x';
  const sch = 'a'.repeat(40000) + '://x';
  const t0 = Date.now();
  m.mask(hy); m.mask(sch); m.mask('b_'.repeat(20000));
  assert.ok(Date.now() - t0 < 2000, `took ${Date.now() - t0}ms`);
  // detection unchanged
  assert.ok(!m.mask('db_password=s3cr3tPass1').includes('s3cr3tPass1'));
  assert.ok(!m.mask('see https://u:s3cr3tPass1@h/x').includes('s3cr3tPass1'));
});

test('log ring keeps split UTF-8 bytes intact when a chunk is masked (#509 review)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'ring-utf8-'));
  const file = join(dir, 'log');
  const ring = createLogRing(file, 0, { mask: (t) => t.replace(/SECRETVAL/g, '[redacted:known]') });
  const euro = Buffer.from('€');
  ring.write(Buffer.concat([euro.subarray(2), Buffer.from(' SECRETVAL ü'), euro.subarray(0, 1)]));
  ring.write(Buffer.concat([euro.subarray(1), Buffer.from('\n')]));
  ring.close();
  const out = readFileSync(file);
  assert.ok(out.includes(Buffer.from('[redacted:known] ü€\n')), out.toString());
  assert.ok(out.subarray(0, 1).equals(euro.subarray(2)));
});

test('preflight requirement list is a list of names, not a secret (#509 review)', () => {
  const vals = secretValuesFromEnv({ NANO_SECRET_PREFLIGHT_REQUIRE: 'GITHUB_TOKEN', MY_TOKEN: 'Zq9-real-secret-77' });
  assert.ok(!vals.includes('GITHUB_TOKEN'));
  assert.ok(vals.includes('Zq9-real-secret-77'));
});

// #509 round 15: classes the reviewer cited.
test('#509 r15: masks CLI option assignments (--password=, --api-key=, quoted)', () => {
    const m = createSecretMasker();
    for (const s of ['tool --password=ExampleSecret42', 'tool --api-key=ExampleSecret42', 'tool --client-secret="Example Secret42"', '-token=ExampleSecret42']) {
      assert.ok(!m.mask(s).includes('ExampleSecret42') && !m.mask(s).includes('Example Secret42'), s);
    }
});
test('#509 r15: detects a PEM key when a result sentinel line follows', () => {
    const m = createSecretMasker();
    const pem = '-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----END PRIVATE KEY-----';
    const out = maskStdoutKeepingResults(`x\n${pem}\n::nano:result:: {"status":"ok"}\n`, m);
    assert.ok(!out.includes('MIIEvQIBADANBgkqhkiG9w0BAQEFAASC'));
    assert.ok(out.includes('::nano:result:: {"status":"ok"}'));
});
test('#509 r15: maskChunk keeps split UTF-8 bytes at both edges of a buffer that holds a secret', () => {
    const m = createSecretMasker({ values: ['KnownSecretValue123'] });
    const euro = Buffer.from('€', 'utf8');
    const buf = Buffer.concat([euro.subarray(2), Buffer.from(' KnownSecretValue123 '), euro.subarray(0, 1)]);
    const out = maskChunk(m, buf);
    assert.ok(!out.toString('latin1').includes('KnownSecretValue123'));
    assert.deepEqual(out.subarray(0, 1), euro.subarray(2));
    assert.deepEqual(out.subarray(out.length - 1), euro.subarray(0, 1));
});

import { settleRunError } from './work/git-exec.mjs';
test('#509 r15: settleRunError masks the full message before truncating', async () => {
  const secret = 'KnownSecretValue123';
  const m = createSecretMasker({ values: [secret] });
  let seen;
  const err = new Error(`${'x'.repeat(1995 - 'agent "p" settlement error: '.length)}${secret}`);
  await settleRunError({ err, settleJob: { fail: async (o) => { seen = o; } }, profileName: 'p', jobType: 't', jobKey: '1', retries: 1, logger: { error() {}, warn() {} }, secretMasker: m });
  assert.ok(!seen.errorMessage.includes(secret.slice(0, 5)));
});

test('#509 r17: agent-supplied secretRedactions is discarded when nothing was masked', async () => {
  const m = createSecretMasker();
  let got; let failed;
  const s = maskSettleJob({ complete: (v) => { got = v; }, fail: (o) => { failed = o; } }, m);
  await s.complete({ output: 'hi', secretRedactions: { github: 99 } });
  assert.deepEqual(got, { output: 'hi' });
  await s.fail({ errorMessage: 'x', variables: { secretRedactions: { github: 1 } } });
  assert.deepEqual(failed.variables, {});
});

test('#509 r17: settleRunError masks a multiline secret before whitespace normalization (message + logs)', async () => {
  const secret = 'line-one-SECRET\nline-two-SECRET';
  const m = createSecretMasker({ values: [secret] });
  let seen; const logs = [];
  const logger = { error: (l) => logs.push(l), warn: (l) => logs.push(l) };
  await settleRunError({ err: new Error(`boom ${secret}`), settleJob: { fail: async (o) => { seen = o; throw new Error(`again ${secret}`); } }, profileName: 'p', jobType: 't', jobKey: '1', retries: 1, logger, secretMasker: m });
  const all = JSON.stringify([seen, logs]);
  assert.ok(!all.includes('line-one-SECRET'), all);
  assert.ok(!all.includes('line-two-SECRET'), all);
});

// Issue #538: placeholders stay usable; every redaction is counted.
test('#538: credential placeholders are never registered or redacted', async () => {
  const { createSecretMasker, isCredentialPlaceholder } = await import('./lib/secret-mask.mjs');
  const m = createSecretMasker({ values: ['x-access-token', '${GITHUB_TOKEN}', 'YOUR_API_KEY'] });
  m.addValues(['x-oauth-basic', 'token'], { explicit: true });
  const text = 'git clone https://x-access-token:${GITHUB_TOKEN}@github.com/o/r.git; password: YOUR_API_KEY; user x-oauth-basic token\nAuthorization: Bearer ${GITHUB_TOKEN}';
  assert.equal(m.mask(text), text);
  assert.equal(m.total(), 0);
  assert.equal(isCredentialPlaceholder('x-access-token'), true);
  assert.equal(isCredentialPlaceholder('s3cr3tPass!'), false);
  // A real value beside a placeholder is still masked.
  assert.match(createSecretMasker().mask('https://x-access-token:s3cr3tPass9@github.com/o/r'), /x-access-token:\[redacted:userinfo\]@/);
});

test('#538: structured Authorization values keep their placeholders', async () => {
  const { createSecretMasker } = await import('./lib/secret-mask.mjs');
  const m = createSecretMasker();
  for (const key of ['Authorization', 'Proxy-Authorization', 'authorization']) {
    for (const v of ['Bearer ${GITHUB_TOKEN}', 'Bearer YOUR_API_KEY', 'token x-access-token', 'Basic ${BASIC_AUTH}']) {
      assert.deepEqual(m.maskDeep({ [key]: v }), { [key]: v }, `${key}: ${v}`);
    }
  }
  assert.equal(m.total(), 0);
  // A real credential is still redacted.
  assert.deepEqual(m.maskDeep({ Authorization: 'Bearer Zq9vLm2Kp7XwRt' }), { Authorization: 'Bearer [redacted:authorization]' });
});

test('#538: redaction counts match the markers emitted', async () => {
  const { createSecretMasker } = await import('./lib/secret-mask.mjs');
  const secret = 'Zq9vLm2Kp7Xw';
  const m = createSecretMasker({ values: [secret] });
  // Fully clipped value (both edges cover it) is counted.
  const periodic = createSecretMasker({ values: ['abcdabcdabcd'] });
  assert.equal(periodic.maskEdges('abcdabcd'), '[redacted:known]');
  assert.equal(periodic.counts().known, 1);
  assert.equal(m.total(), 0);
  const m2 = createSecretMasker({ values: [secret] });
  const out = m2.mask(`a ${secret} b ghp_${'a'.repeat(36)} password=s3cr3tPass9 c ${secret}`);
  const markers = out.match(/\[redacted:[a-z]+\]/g).length;
  assert.equal(m2.total(), markers);
  assert.deepEqual(m2.counts(), { known: 2, github: 1, keyed: 1 });
});

test('#538: placeholder lookup is case-insensitive for every entry', async () => {
  const { createSecretMasker, isCredentialPlaceholder, CREDENTIAL_PLACEHOLDERS } = await import('./lib/secret-mask.mjs');
  for (const p of CREDENTIAL_PLACEHOLDERS) assert.equal(p, p.toLowerCase(), `${p} must be stored lowercase`);
  const m = createSecretMasker({});
  for (const v of ['YOUR_API_KEY', 'your_api_key', 'Your_Api_Key', 'YOUR_TOKEN', 'your_token', 'Your_Token', 'X-Access-Token', 'ChangeMe']) {
    assert.equal(isCredentialPlaceholder(v), true, v);
    assert.equal(m.mask(`api_key: ${v}`), `api_key: ${v}`, v);
    assert.equal(m.mask(`Authorization: Bearer ${v}`), `Authorization: Bearer ${v}`, v);
  }
});
