// Issue #678: on macOS the memory watchdog finds a reparented descendant no sample ever saw by its job tag
// plus a cwd in the run's workspace. The real-host proof is memory-orphans.integration.test.mjs.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createMemoryLimiter, orphanBelongsTo, resolveMemoryLimitsConfig, tagOrphans } from './memory-limits.mjs';

const G = 1024 ** 3;
const row = (pid, ppid, pgid, gb, start, extra = {}) => ({ pid, ppid, pgid, rssBytes: gb * G, start, ...extra });

/** A watchdog over a fake process table (`state.table`), with a 5 GB run ceiling. */
function watchdog(t, state, { dir = null } = {}) {
  const killed = [];
  const l = createMemoryLimiter({
    conf: { ...resolveMemoryLimitsConfig({ mode: 'watchdog' }, {}), reserve: '0', runCeiling: '5G', intervalMs: 600_000 },
    totalBytes: 100 * G, platform: 'darwin', registryDir: dir, sample: async () => state.table,
    startToken: (pid) => state.table.find((p) => p.pid === pid)?.start ?? null, kill: (pid) => killed.push(pid),
  });
  t.after(() => l.stop());
  return { l, killed };
}

test('tagOrphans: tags orphans only, and looks up the cwd of the tagged ones only', async () => {
  const calls = [];
  const run = async (cmd, args) => {
    calls.push([cmd, ...args]);
    if (cmd === 'lsof') return 'p11\nfcwd\nn/ws/run-1\n';
    const env = args.includes('-AEww');
    return ['10 sh', '11 node x', '12 node y', '13 daemon'].map((l) => (env && !l.startsWith('13') ? `${l} HOME=/h NANO_JOB_RUN=r1 NANO_JOB_OWNER=5` : l)).join('\n');
  };
  const table = [row(10, 5, 10, 0, 1), row(11, 1, 11, 0, 1), row(12, 10, 10, 0, 1), row(13, 1, 13, 0, 1)];
  await tagOrphans(table, { run });
  assert.deepEqual(table.map((p) => [p.pid, p.runTag, p.cwd]), [[10, undefined, undefined], [11, 'r1', '/ws/run-1'], [12, undefined, undefined], [13, undefined, undefined]]);
  assert.equal(calls.filter(([c]) => c === 'lsof').length, 1);
  assert.equal(calls.find(([c]) => c === 'lsof')[calls.find(([c]) => c === 'lsof').indexOf('-p') + 1], '11');
});

test('tagOrphans: a failed environment or cwd listing keeps the table and attributes nothing', async () => {
  const fresh = () => [row(11, 1, 11, 1, 1)];
  assert.deepEqual(await tagOrphans(fresh(), { run: async () => null }), fresh());
  const noCwd = await tagOrphans(fresh(), { run: async (c, a) => (c === 'lsof' ? null : a.includes('-AEww') ? '11 x NANO_JOB_RUN=r1' : '11 x') });
  assert.equal(orphanBelongsTo(noCwd[0], { tag: 'r1', roots: ['/ws'], start: 1 }), false);
});

test('orphanBelongsTo: exact tag, cwd in the workspace and a start after the root are all required', () => {
  const run = { tag: 'r1', roots: ['/ws/run-1'], start: 100 };
  const p = row(11, 1, 11, 1, 105, { runTag: 'r1', cwd: '/ws/run-1/sub' });
  assert.equal(orphanBelongsTo(p, run), true);
  for (const bad of [{ runTag: 'r10' }, { runTag: undefined }, { cwd: '/ws/run-10' }, { cwd: null }, { start: 90 }, { start: null }]) {
    assert.equal(orphanBelongsTo({ ...p, ...bad }, run), false, JSON.stringify(bad));
  }
  assert.equal(orphanBelongsTo({ ...p, runTag: undefined }, { ...run, tag: undefined }), false);
  assert.equal(orphanBelongsTo(p, { ...run, roots: undefined }), false);
});

test('an unsampled orphan and its children count towards the run, and are killed over the ceiling', async (t) => {
  const state = { table: [
    row(500, 9, 500, 1, 100),
    row(510, 1, 510, 3, 101, { runTag: 'r1', cwd: '/ws/run-1' }), row(511, 510, 511, 2, 102),
    row(600, 1, 600, 50, 101, { runTag: 'other', cwd: '/ws/run-1' }), row(601, 1, 601, 50, 101, { runTag: 'r1', cwd: '/elsewhere' }),
  ] };
  const { l, killed } = watchdog(t, state);
  const h = l.track('m1', 500, { tag: 'r1', cwd: '/ws/run-1' });
  // Pid 500 is made up: refuse the group signal, only the injected `kill` records.
  t.mock.method(process, 'kill', () => { throw Object.assign(new Error('x'), { code: 'ESRCH' }); });
  const kills = await l.tick();
  assert.deepEqual(kills.map((k) => [k.runId, k.bytes / G]), [['m1', 6]]);
  assert.deepEqual(killed.sort(), [500, 510, 511]);
  assert.match(h.verdict(), /out-of-memory: run used 6\.0 GB/);
  h.release();
});

test('an unsampled orphan is still enforced once the root has exited, also by another worker', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'memorph-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const state = { table: [row(500, 9, 500, 1, 100)] };
  const owner = watchdog(t, state, { dir });
  const other = watchdog(t, state, { dir });
  const h = owner.l.track('m1', 500, { tag: 'r1', cwd: '/ws/run-1' });
  state.table = [row(510, 1, 510, 6, 101, { runTag: 'r1', cwd: '/ws/run-1' })];
  assert.deepEqual((await other.l.tick()).map((k) => k.runId), ['m1']);
  assert.deepEqual(other.killed, [510]);
  assert.match(h.verdict(), /out-of-memory/);
  assert.deepEqual((await owner.l.tick()).map((k) => k.runId), ['m1']);
  // Nothing of the run left: the foreign entry goes away as before.
  state.table = [];
  await other.l.tick();
  assert.equal(existsSync(join(dir, 'm1.json')), false);
});

test('runs that share a tag (a result nudge) never both count an orphan', async (t) => {
  const state = { table: [row(500, 9, 500, 1, 100), row(700, 9, 700, 1, 200)] };
  const { l, killed } = watchdog(t, state);
  t.mock.method(process, 'kill', () => { throw Object.assign(new Error('x'), { code: 'ESRCH' }); });
  const a = l.track('a', 500, { tag: 'r1', cwd: '/ws/run-1' });
  const b = l.track('b', 700, { tag: 'r1', cwd: '/ws/run-1' });
  const orphan = (pid, gb, start) => row(pid, 1, pid, gb, start, { runTag: 'r1', cwd: '/ws/run-1' });
  // 510 is older than b's root, 710 is not: 4 GB each, both under the 5 GB ceiling.
  state.table.push(orphan(510, 3, 150), orphan(710, 3, 250));
  assert.deepEqual(await l.tick(), []);
  state.table.push(orphan(711, 2, 260));
  assert.deepEqual((await l.tick()).map((k) => [k.runId, k.bytes / G]), [['b', 6]]);
  assert.deepEqual(killed.sort(), [700, 710, 711]);
  a.release(); b.release();
});
