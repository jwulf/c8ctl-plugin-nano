// Issue #472: brokered push failure diagnostics, transient-disconnect retry, loud askpass.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawnSync, execFileSync } from 'node:child_process';

const { brokeredAgentPush, brokeredPushFailureSummary, isTransientPushDisconnect, ASKPASS_JS_SOURCE } = await import('./c8ctl-plugin.js');

const HUNG = 'error: unable to read askpass response from \'/x/askpass.sh\'\nfatal: the remote end hung up unexpectedly\nerror: failed to push some refs to \'https://github.com/a/b.git\'\n';

test('failure summary: exit, askpass line and last stderr line, token redacted', () => {
  const s = brokeredPushFailureSummary({ status: 128, stderr: `${HUNG}tok-SECRET\n` }, 'tok-SECRET');
  assert.match(s, /exit 128/);
  assert.match(s, /askpass: error: unable to read askpass/);
  assert.match(s, /last stderr: \*\*\*/);
  assert.doesNotMatch(s, /SECRET/);
  assert.match(brokeredPushFailureSummary({ status: null, timedOut: true, timeoutMs: 5, stderr: '' }), /timed out after 5ms; last stderr: \(none\)/);
});

test('transient classification', () => {
  assert.equal(isTransientPushDisconnect({ status: 128, stderr: 'fatal: the remote end hung up unexpectedly\n' }), true);
  assert.equal(isTransientPushDisconnect({ status: 1, stderr: 'send-pack: unexpected disconnect while reading sideband packet\n' }), true);
  assert.equal(isTransientPushDisconnect({ status: 1, stderr: ' ! [rejected] x -> x (non-fast-forward)\nfatal: the remote end hung up unexpectedly\n' }), false);
  assert.equal(isTransientPushDisconnect({ status: 1, stderr: 'remote: Invalid username or password.\nfatal: Authentication failed\n' }), false);
  assert.equal(isTransientPushDisconnect({ status: null, timedOut: true, stderr: 'the remote end hung up unexpectedly' }), false);
  assert.equal(isTransientPushDisconnect({ status: 0, stderr: '' }), false);
  // Issue #480: a --porcelain rejection is on stdout; a disconnect on stderr must not retry it.
  assert.equal(isTransientPushDisconnect({ status: 1, stdout: 'To https://github.com/o/r.git\n!\trefs/heads/x:refs/heads/x\t[rejected] (non-fast-forward)\nDone\n', stderr: 'fatal: the remote end hung up unexpectedly\n' }), false);
  assert.equal(isTransientPushDisconnect({ status: 1, stdout: '!\trefs/heads/x:refs/heads/x\t[remote rejected] (hook declined)\n', stderr: 'send-pack: unexpected disconnect while reading sideband packet\n' }), false);
  assert.equal(isTransientPushDisconnect({ status: 128, stdout: 'To https://github.com/o/r.git\n', stderr: 'fatal: the remote end hung up unexpectedly\n' }), true);
});

function ws() {
  const d = mkdtempSync(join(tmpdir(), 'nano-pd-'));
  execFileSync('git', ['init', '-q', d]);
  return d;
}

test('brokered push retries once on a disconnect and logs a final failure', { skip: process.platform === 'win32' }, async () => {
  const d = ws();
  try {
    const logs = [];
    const logger = { info: (m) => logs.push(m), warn: (m) => logs.push(m) };
    let n = 0;
    const r = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD'], workspaceDir: d, rawUrls: ['https://github.com/a/b.git'], _remoteUrl: 'https://nano-ab@github.com/a/b.git', _hostCa: {}, gitEnv: process.env, token: 't0k', logger, label: 'L',
      _runner: async () => { n++; return n === 1 ? { status: 128, stderr: HUNG.replace(/.*askpass.*\n/, '') } : { status: 0, stdout: '', stderr: '' }; } });
    assert.equal(r.status, 0);
    assert.equal(n, 2);
    assert.ok(logs.some((l) => /transport disconnect.*retrying once/.test(l)));
    let m = 0; logs.length = 0;
    const f = await brokeredAgentPush({ pushArgs: ['origin', 'HEAD'], workspaceDir: d, rawUrls: ['https://github.com/a/b.git'], _remoteUrl: 'https://nano-ab@github.com/a/b.git', _hostCa: {}, gitEnv: process.env, token: 't0k', logger, label: 'L',
      _runner: async () => { m++; return { status: 128, stderr: 'fatal: the remote end hung up unexpectedly\n' }; } });
    assert.equal(f.status, 128);
    assert.equal(m, 2, 'retried exactly once');
    assert.ok(logs.some((l) => /L: push FAILED — exit 128; last stderr: fatal: the remote end hung up unexpectedly/.test(l)), logs.join('\n'));
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('askpass refusals are loud on stderr', () => {
  const d = mkdtempSync(join(tmpdir(), 'nano-ap-'));
  try {
    const js = join(d, 'a.js'); writeFileSync(js, ASKPASS_JS_SOURCE);
    const run = (prompt, env) => spawnSync(process.execPath, [js, prompt], { env: { PATH: process.env.PATH, ...env }, encoding: 'utf8' });
    const ok = run("Password for 'https://nano-1@github.com': ", { NANO_ASKPASS_ONLY: "'https://nano-1@github.com'", GIT_TOKEN: 'x' });
    assert.equal(ok.status, 0); assert.equal(ok.stdout, 'x');
    const bad = run("Username for 'https://github.com': ", { NANO_ASKPASS_ONLY: "'https://nano-1@github.com'", GIT_TOKEN: 'x' });
    assert.equal(bad.status, 1); assert.equal(bad.stdout, ''); assert.match(bad.stderr, /nano askpass: refused prompt .*Username/);
    const none = run('Password: ', {});
    assert.equal(none.status, 1); assert.match(none.stderr, /no GIT_TOKEN/);
  } finally { rmSync(d, { recursive: true, force: true }); }
});

test('failure summary redacts both the original and an auth-recovery rotated token', () => {
  const s = brokeredPushFailureSummary({ status: 128, stderr: 'remote: old-TOK\nfatal: bad new-TOK\n' }, ['old-TOK', 'new-TOK', undefined]);
  assert.doesNotMatch(s, /old-TOK|new-TOK/);
  const a = brokeredPushFailureSummary({ status: 1, stderr: 'x old-TOK\nfatal: new-TOK\n' }, ['old-TOK', 'new-TOK']);
  assert.doesNotMatch(a, /TOK/);
});

test('askpass credential failures with a disconnect are not transient (#478 review)', () => {
  assert.equal(isTransientPushDisconnect({ status: 128, stderr: 'nano askpass: no GIT_TOKEN in the environment for prompt "x"\nfatal: the remote end hung up unexpectedly\n' }), false);
  assert.equal(isTransientPushDisconnect({ status: 128, stderr: "error: unable to read askpass response from '/x/askpass.sh'\nfatal: the remote end hung up unexpectedly\n" }), false);
});
