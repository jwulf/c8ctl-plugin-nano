// Issue #335: $AGENT_RESULT_FILE must be writable under a workspace-only sandbox.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, relative, isAbsolute } from 'node:path';
import { spawnSync } from 'node:child_process';
import { agentResultDirFor, prepareAgentResultFile, collectAgentResultFile, parseHarnessSandboxMode } from './agent-result-path.mjs';

const inside = (root, p) => { const r = relative(root, p); return r && !r.startsWith('..') && !isAbsolute(r); };

function fixture() {
  const base = realpathSync(mkdtempSync(join(tmpdir(), 'arp-')));
  const ws = join(base, 'run-x'); const res = join(base, 'res-x');
  mkdirSync(ws); mkdirSync(res);
  spawnSync('git', ['init', '-q', ws]);
  return { base, ws, res };
}

test('clone: result file is inside the workspace but outside the git worktree', () => {
  const { base, ws, res } = fixture();
  try {
    const f = prepareAgentResultFile({ cwd: ws, resultDir: res, fallback: join(res, 'result.json') });
    assert.equal(f, join(ws, '.git', 'nano-result', 'result.json'));
    assert.ok(inside(ws, f));
    writeFileSync(f, '{"status":"opened"}');
    const st = spawnSync('git', ['-C', ws, 'status', '--porcelain', '--ignored'], { encoding: 'utf8' });
    assert.equal(st.stdout.trim(), '');
    const got = collectAgentResultFile(f, res);
    assert.equal(got, join(res, 'result.json'));
    rmSync(ws, { recursive: true, force: true });
    assert.equal(readFileSync(got, 'utf8'), '{"status":"opened"}');
  } finally { rmSync(base, { recursive: true, force: true }); }
});

test('repo-less run dir and no cwd', () => {
  assert.equal(agentResultDirFor({ cwd: '/nonexistent/run' }), join('/nonexistent/run', '.nano-result'));
  assert.equal(agentResultDirFor({ resultDir: '/r' }), '/r');
  assert.equal(prepareAgentResultFile({ fallback: 'x' }), 'x');
  assert.equal(collectAgentResultFile('/missing/result.json', '/also-missing'), '/missing/result.json');
});

test('parses the sandbox mode nano-coder reports on stderr', () => {
  assert.deepEqual(parseHarnessSandboxMode('foo\nnano-coder: sandbox workspace (flag --sandbox)\n'), { mode: 'workspace', source: 'flag --sandbox' });
  assert.deepEqual(parseHarnessSandboxMode('nano-coder: sandbox off'), { mode: 'off', source: null });
  assert.equal(parseHarnessSandboxMode('nano-coder: the workspace sandbox (flag --sandbox) can\'t be applied'), null);
});

// A real workspace-confined agent: macOS sandbox-exec allowing writes only to the
// workspace. Skipped where the OS sandbox is unavailable (e.g. nested sandbox).
test('a workspace-sandboxed agent can write $AGENT_RESULT_FILE but not the res dir', (t) => {
  if (process.platform !== 'darwin') return t.skip('sandbox-exec is macOS only');
  const probe = spawnSync('sandbox-exec', ['-p', '(version 1)(allow default)', '/usr/bin/true']);
  if (probe.status !== 0) return t.skip('sandbox-exec unavailable here');
  const { base, ws, res } = fixture();
  try {
    const f = prepareAgentResultFile({ cwd: ws, resultDir: res, fallback: join(res, 'result.json') });
    const profile = `(version 1)(allow default)(deny file-write*)(allow file-write* (subpath "${ws}") (literal "/dev/null"))`;
    const run = (target) => spawnSync('sandbox-exec', ['-p', profile, '/bin/sh', '-c', 'printf %s \'{"status":"opened"}\' > "$AGENT_RESULT_FILE"'], { env: { ...process.env, AGENT_RESULT_FILE: target } });
    assert.notEqual(run(join(res, 'result.json')).status, 0, 'the old res-dir location must be blocked');
    assert.equal(run(f).status, 0);
    assert.equal(readFileSync(collectAgentResultFile(f, res), 'utf8'), '{"status":"opened"}');
  } finally { rmSync(base, { recursive: true, force: true }); }
});

test('collectAgentResultFile hardening (review)', async (t) => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const { collectAgentResultFile: collect, MAX_AGENT_RESULT_BYTES } = await import('./agent-result-path.mjs');
  const mk = () => fs.mkdtempSync(path.join(os.tmpdir(), 'arp-'));
  await t.test('refuses a symlinked result file and copies nothing', () => {
    const ws = mk(); const res = mk();
    fs.writeFileSync(path.join(ws, 'secret.json'), '{"token":"x"}');
    fs.symlinkSync(path.join(ws, 'secret.json'), path.join(ws, 'result.json'));
    assert.equal(collect(path.join(ws, 'result.json'), res), null);
    assert.equal(fs.existsSync(path.join(res, 'result.json')), false);
  });
  await t.test('refuses an oversized result file', () => {
    const ws = mk(); const res = mk();
    fs.writeFileSync(path.join(ws, 'result.json'), Buffer.alloc(MAX_AGENT_RESULT_BYTES + 1, 32));
    assert.equal(collect(path.join(ws, 'result.json'), res), null);
  });
  await t.test('refuses a directory', () => {
    const ws = mk(); const res = mk();
    fs.mkdirSync(path.join(ws, 'result.json'));
    assert.equal(collect(path.join(ws, 'result.json'), res), null);
  });
  await t.test('copies a regular file', () => {
    const ws = mk(); const res = mk();
    fs.writeFileSync(path.join(ws, 'result.json'), '{"status":"ok"}');
    assert.equal(collect(path.join(ws, 'result.json'), res), path.join(res, 'result.json'));
    assert.equal(fs.readFileSync(path.join(res, 'result.json'), 'utf8'), '{"status":"ok"}');
  });
});

test('createSandboxLineScanner (review)', async (t) => {
  const { createSandboxLineScanner } = await import('./agent-result-path.mjs');
  await t.test('does not match a line split across chunks until it completes', () => {
    const s = createSandboxLineScanner();
    assert.equal(s.push('nano-coder: sandbox work'), null);
    assert.deepEqual(s.push('space (headless default)\n'), { mode: 'workspace', source: 'headless default' });
    assert.equal(s.push('nano-coder: sandbox off\n'), null);
  });
  await t.test('ignores an unterminated tail', () => {
    assert.equal(createSandboxLineScanner().push('nano-coder: sandbox work'), null);
  });
});
