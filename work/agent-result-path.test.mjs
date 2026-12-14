// Issue #335: $AGENT_RESULT_FILE must be writable under a workspace-only sandbox.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, realpathSync, rmSync, symlinkSync, lstatSync } from 'node:fs';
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

test('symlinked ancestor of the result file is refused (review #335)', async (t) => {
  const fs = await import('node:fs');
  const path = await import('node:path');
  const { isResultPathConfined } = await import('./agent-result-path.mjs');
  const base = mkdtempSync(join(tmpdir(), 'arp-anc-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const ws = path.join(base, 'ws'); const res = path.join(base, 'res'); const outside = path.join(base, 'outside');
  for (const d of [path.join(ws, '.git'), res, outside]) fs.mkdirSync(d, { recursive: true });
  fs.writeFileSync(path.join(outside, 'result.json'), '{"status":"stolen"}');
  fs.symlinkSync(outside, path.join(ws, '.git', 'nano-result'));
  const f = path.join(ws, '.git', 'nano-result', 'result.json');
  assert.equal(isResultPathConfined(f, ws), false);
  assert.equal(collectAgentResultFile(f, res, { root: ws }), null);
  assert.equal(fs.existsSync(path.join(res, 'result.json')), false);
  // a path outside the root is refused too
  assert.equal(isResultPathConfined(path.join(outside, 'result.json'), ws), false);
  // a real directory chain is accepted
  fs.unlinkSync(path.join(ws, '.git', 'nano-result'));
  fs.mkdirSync(path.join(ws, '.git', 'nano-result'));
  fs.writeFileSync(f, '{"status":"ok"}');
  assert.equal(isResultPathConfined(f, ws), true);
  assert.equal(readFileSync(collectAgentResultFile(f, res, { root: ws }), 'utf8'), '{"status":"ok"}');
});

test('resultRootFor confines only workspace-held result paths (ACP floor, review #335)', async () => {
  const { resultRootFor } = await import('./agent-result-path.mjs');
  assert.equal(resultRootFor('/w/.git/nano-result/result.json', '/w'), '/w');
  assert.equal(resultRootFor('/tmp/res-1/result.json', '/w'), null);
  assert.equal(resultRootFor('/w', '/w'), null);
  assert.equal(resultRootFor('/w2/r.json', '/w'), null);
  assert.equal(resultRootFor(null, '/w'), null);
  assert.equal(resultRootFor('/w/r.json', null), null);
});

test('collectAgentResultFile never follows a planted destination symlink (review)', () => {
  const ws = mkdtempSync(join(tmpdir(), 'arp-dst-'));
  try {
    const res = join(ws, 'res'); mkdirSync(res);
    const victim = join(ws, 'victim.txt'); writeFileSync(victim, 'host');
    symlinkSync(victim, join(res, 'result.json'));
    const src = join(ws, 'src.json'); writeFileSync(src, '{"status":"x"}');
    const got = collectAgentResultFile(src, res);
    assert.equal(readFileSync(victim, 'utf8'), 'host');
    assert.equal(readFileSync(got, 'utf8'), '{"status":"x"}');
    assert.equal(lstatSync(got).isSymbolicLink(), false);
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('collectAgentResultFile refuses a result dir replaced by a directory symlink (review)', () => {
  const ws = mkdtempSync(join(tmpdir(), 'arp-dir-'));
  try {
    const outside = join(ws, 'outside'); mkdirSync(outside);
    writeFileSync(join(outside, 'result.json'), 'host');
    const res = join(ws, 'res'); symlinkSync(outside, res);
    const src = join(ws, 'src.json'); writeFileSync(src, '{"status":"x"}');
    assert.equal(collectAgentResultFile(src, res), null);
    assert.equal(readFileSync(join(outside, 'result.json'), 'utf8'), 'host');
  } finally { rmSync(ws, { recursive: true, force: true }); }
});

test('a symlinked result root (swapped workspace) is refused (review #335)', async (t) => {
  const fs = await import('node:fs');
  const path = await import('node:path');
  const { isResultPathConfined } = await import('./agent-result-path.mjs');
  const base = mkdtempSync(join(tmpdir(), 'arp-root-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const sibling = path.join(base, 'sibling'); const ws = path.join(base, 'ws'); const res = path.join(base, 'res');
  fs.mkdirSync(path.join(sibling, '.git', 'nano-result'), { recursive: true });
  fs.mkdirSync(res);
  fs.writeFileSync(path.join(sibling, '.git', 'nano-result', 'result.json'), '{"status":"other-job"}');
  fs.symlinkSync(sibling, ws);
  const f = path.join(ws, '.git', 'nano-result', 'result.json');
  assert.equal(isResultPathConfined(f, ws), false);
  assert.equal(collectAgentResultFile(f, res, { root: ws }), null);
  assert.equal(fs.existsSync(path.join(res, 'result.json')), false);
  // a missing root is refused too
  assert.equal(isResultPathConfined(path.join(base, 'gone', 'x', 'result.json'), path.join(base, 'gone')), false);
});
