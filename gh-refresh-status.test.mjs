// Issue #475: token-refresh activity is reported in `supervisor status`, and a
// missing `gh` puts the remediation hints before a (capped) PATH list.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { summarizeSupervisorWorker, supervisorGhAuthCell, supervisorStatusSignature } from './supervisor/js/status.mjs';
import { ghPathNotice, withGhOnPath } from './supervisor/js/service.mjs';
import { describeGhAuthReadOutcome } from './work/gh-auth.mjs';
import { delimiter } from 'node:path';
import { summarizePath } from './lib/path-summary.mjs';

const worker = (now) => ({ id: 'w1', profile: 'p', pid: process.pid, state: 'running', restarts: 0, startedAt: new Date(now - 60_000).toISOString() });
const marker = (now, ghAuth) => () => ({ pid: process.pid, updatedAt: now - 2_000, jobs: [], ghAuth });

test('status reports the cached token age and last re-check from the activity marker', () => {
  const now = Date.now();
  const s = summarizeSupervisorWorker(worker(now), now, { readActivity: marker(now, { present: true, fingerprint: 'aa11', scopes: 'repo', since: now - 300_000, lastCheckAgoMs: 1_000 }) });
  assert.equal(s.ghAuth.fingerprint, 'aa11');
  assert.equal(s.ghAuth.ageMs, 300_000);
  assert.equal(s.ghAuth.lastCheckAgoMs, 3_000); // re-aged from the marker's updatedAt
  assert.match(supervisorGhAuthCell(s), /^5m.*\[repo\]$/);
});

test('a token refresh (new since/fingerprint) changes the status signature and the cell', () => {
  const now = Date.now();
  const before = summarizeSupervisorWorker(worker(now), now, { readActivity: marker(now, { present: true, fingerprint: 'aa11', scopes: 'repo', since: now - 300_000, lastCheckAgoMs: 0 }) });
  const after = summarizeSupervisorWorker(worker(now), now, { readActivity: marker(now, { present: true, fingerprint: 'bb22', scopes: 'repo,workflow', since: now - 1_000, lastCheckAgoMs: 0 }) });
  assert.notEqual(supervisorStatusSignature([before]), supervisorStatusSignature([after]));
  assert.notEqual(supervisorGhAuthCell(before), supervisorGhAuthCell(after));
  assert.match(supervisorGhAuthCell(after), /\[repo,workflow\]$/);
});

test('a lost token (gh logged out) is reported as none', () => {
  const now = Date.now();
  const s = summarizeSupervisorWorker(worker(now), now, { readActivity: marker(now, { present: false }) });
  assert.equal(supervisorGhAuthCell(s), 'none');
});

test('gh missing: remediation hints come before a capped PATH list', () => {
  const longPath = Array.from({ length: 40 }, (_, i) => `/very/long/dir/number/${i}/bin`).join(delimiter);
  const n = ghPathNotice({ ghPath: null, addedDir: null }, { PATH: longPath });
  assert.equal(n.level, 'warn');
  assert.ok(n.text.indexOf('gh auth login') < n.text.indexOf('/very/long'));
  assert.ok(n.text.indexOf('supervisor secret set GITHUB_TOKEN') < n.text.indexOf('/very/long'));
  assert.match(n.text, /\+35 more/);
  assert.doesNotMatch(n.text, /number\/39/);
  assert.match(describeGhAuthReadOutcome({ error: Object.assign(new Error('x'), { code: 'ENOENT' }), path: longPath }), /\+35 more/);
});

test('gh missing: a few very long PATH entries stay bounded', () => {
  const huge = Array.from({ length: 5 }, (_, i) => `/${'x'.repeat(300)}/${i}`).join(delimiter);
  const n = ghPathNotice({ ghPath: null, addedDir: null }, { PATH: huge });
  assert.ok(n.text.length < 500, `notice is ${n.text.length} chars`);
  assert.ok(n.text.includes('supervisor secret set GITHUB_TOKEN'));
  assert.ok(describeGhAuthReadOutcome({ error: Object.assign(new Error('x'), { code: 'ENOENT' }), path: huge }).length < 250);
  assert.equal(summarizePath('/aaaa:/bbbb:/cccc', 5, ':', 11), '/aaaa:/bbbb:… (+1 more)');
  assert.equal(summarizePath('/aaaaaaaaaaaa:/b', 5, ':', 5), '/aaa…:… (+1 more)');
});

test('summarizePath', () => {
  assert.equal(summarizePath(''), '(empty)');
  assert.equal(summarizePath('/a:/b', 5, ':'), '/a:/b');
  assert.equal(summarizePath('/a:/b:/c', 2, ':'), '/a:/b:… (+1 more)');
});

test('Windows: gh.exe is found on PATH and in fallback dirs', () => {
  const hit = withGhOnPath({ PATH: '/x' }, { platform: 'win32', exists: (f) => f.endsWith('gh.exe') && f.includes('x'), extraDirs: [], home: null });
  assert.match(hit.ghPath, /gh\.exe$/);
  assert.equal(hit.addedDir, null);
  const fb = withGhOnPath({ PATH: '' }, { platform: 'win32', exists: (f) => /fallback.*gh\.exe$/.test(f), extraDirs: ['/fallback'], home: null });
  assert.equal(fb.addedDir, '/fallback');
});
