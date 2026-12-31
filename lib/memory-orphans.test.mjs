// Issue #678: on macOS the memory watchdog finds a reparented descendant no sample ever saw by its job tag
// plus a cwd in the run's workspace. The real-host proof is memory-orphans.integration.test.mjs.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { capture, createMemoryLimiter, orphanBelongsTo, orphanMayBelongTo, resolveMemoryLimitsConfig, tagOrphans } from './memory-limits.mjs';

const G = 1024 ** 3;
const row = (pid, ppid, pgid, gb, start, extra = {}) => ({ pid, ppid, pgid, rssBytes: gb * G, start, ...extra });

/** A watchdog over a fake process table (`state.table`), with a 5 GB run ceiling. */
function watchdog(t, state, { dir = null, reserve = '0', containerUsage } = {}) {
  const killed = [];
  const l = createMemoryLimiter({
    conf: { ...resolveMemoryLimitsConfig({ mode: 'watchdog' }, {}), reserve, runCeiling: '5G', intervalMs: 600_000 },
    totalBytes: 100 * G, platform: 'darwin', registryDir: dir, containerUsage, sample: async () => state.table,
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

/** `tagOrphans` commands for one orphan, pid 510, of run r1; `broken` names what fails in this sample. */
const listing = (broken) => async (cmd, args) => {
  if (cmd === 'lsof') return broken === 'lsof' ? null : broken === 'lsof misses the pid' ? 'p9\nfcwd\nn/ws/run-1\n' : 'p510\nfcwd\nn/ws/run-1\n';
  if (args.includes('-AEww')) return broken === 'ps -E' ? null : broken?.startsWith('missing from ps -E') ? '9 z' : broken === 'command extended' ? '510 x-helper NANO_JOB_RUN=r1' : '510 x NANO_JOB_RUN=r1';
  return broken === 'ps' ? null : ({ 'command changed': '510 y', 'no command': '510 ', 'missing from ps': '9 z', 'missing from ps -E and ps': '9 z' })[broken] ?? '510 x';
};
const BROKEN = ['ps', 'ps -E', 'command changed', 'command extended', 'no command', 'missing from ps', 'missing from ps -E', 'missing from ps -E and ps', 'lsof', 'lsof misses the pid'];

for (const broken of BROKEN) {
  test(`tagOrphans: an incomplete lookup (${broken}) attributes nothing and says so`, async () => {
    const run = { tag: 'r1', roots: ['/ws/run-1'], start: 1 };
    const [p] = await tagOrphans([row(510, 1, 510, 1, 1)], { run: listing(broken) });
    assert.equal(orphanBelongsTo(p, run), false);
    assert.equal(orphanMayBelongTo(p, run), true);
    // Only for a run it could belong to.
    assert.equal(orphanMayBelongTo(p, { ...run, start: 100 }), false);
    assert.equal(orphanMayBelongTo(p, { ...run, tag: null }), false);
    assert.equal(orphanMayBelongTo(p, { ...run, roots: [] }), false);
  });

  test(`an incomplete lookup (${broken}) never drops another worker's run; the next good sample enforces it`, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), 'memorph-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const state = { table: [row(500, 9, 500, 1, 100)] };
    const owner = watchdog(t, state, { dir });
    const other = watchdog(t, state, { dir });
    const h = owner.l.track('m1', 500, { tag: 'r1', cwd: '/ws/run-1' });
    // The harness exited before any sample; its orphan is all that is left.
    const orphan = () => [row(510, 1, 510, 6, 101)];
    state.table = await tagOrphans(orphan(), { run: listing(broken) });
    assert.deepEqual(await other.l.tick(), []);
    assert.equal(existsSync(join(dir, 'm1.json')), true, 'the registration is kept');
    state.table = await tagOrphans(orphan(), { run: listing(null) });
    assert.deepEqual((await other.l.tick()).map((k) => k.runId), ['m1']);
    assert.deepEqual(other.killed, [510]);
    h.release();
  });
}

test("an orphan that exits between the listings never costs its detached child the run's registration", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'memorph-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const state = { table: [row(500, 9, 500, 1, 100)] };
  const owner = watchdog(t, state, { dir });
  const other = watchdog(t, state, { dir });
  const h = owner.l.track('m1', 500, { tag: 'r1', cwd: '/ws/run-1' });
  // The snapshot still has 510 as the parent of 511; `ps -E` and `ps` list only 511.
  const only511 = async (cmd, args) => (cmd === 'lsof' ? 'p511\nfcwd\nn/ws/run-1\n' : args.includes('-AEww') ? '511 x NANO_JOB_RUN=r1' : '511 x');
  state.table = await tagOrphans([row(510, 1, 510, 0, 101), row(511, 510, 511, 6, 102)], { run: only511 });
  assert.deepEqual(await other.l.tick(), []);
  assert.equal(existsSync(join(dir, 'm1.json')), true, 'the registration is kept');
  state.table = await tagOrphans([row(511, 1, 511, 6, 102)], { run: only511 });
  assert.deepEqual((await other.l.tick()).map((k) => k.runId), ['m1']);
  assert.deepEqual(other.killed, [511]);
  h.release();
});

test('orphanMayBelongTo: an orphan that was read completely is never in doubt', async () => {
  const run = { tag: 'r1', roots: ['/ws/run-1'], start: 1 };
  const [own] = await tagOrphans([row(510, 1, 510, 1, 1)], { run: listing(null) });
  assert.equal(orphanBelongsTo(own, run), true);
  assert.equal(orphanMayBelongTo(own, run), false);
  assert.equal(orphanMayBelongTo(row(13, 1, 13, 1, 1), run), false);
  assert.equal(orphanMayBelongTo({ ...own, runTag: 'r2', cwd: null }, run), false);
});

test('capture: output cut short by the timeout, or of a failed command, is not used', { skip: process.platform === 'win32' }, async () => {
  assert.equal(await capture('sh', ['-c', 'echo ok']), 'ok\n');
  assert.equal(await capture('sh', ['-c', 'echo partial; exit 1']), null);
  assert.equal(await capture('sh', ['-c', 'echo partial; exec sleep 30'], { timeout: 500 }), null);
  assert.equal(await capture('/nonexistent/ps', []), null);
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

// Registry files are read in name order: with both namings, one of the two orders visits the nudge first.
for (const [harness, nudge] of [['a', 'b'], ['b', 'a']]) {
  for (const [what, nudgeStart] of [['equal', 100], ['jittered', 99]]) {
    test(`every worker gives an orphan to the later run when start tokens are ${what} (harness ${harness}, nudge ${nudge})`, async (t) => {
      const dir = mkdtempSync(join(tmpdir(), 'memorph-'));
      t.after(() => rmSync(dir, { recursive: true, force: true }));
      const state = { table: [row(500, 9, 500, 1, 100), row(700, 9, 700, 2, nudgeStart)] };
      const owner = watchdog(t, state, { dir });
      const other = watchdog(t, state, { dir });
      t.mock.method(process, 'kill', (pid, sig) => { if (sig === 0) return true; throw Object.assign(new Error('x'), { code: 'ESRCH' }); });
      const handles = [[harness, 500], [nudge, 700]].map(([id, pid]) => owner.l.track(id, pid, { tag: 'r1', cwd: '/ws/run-1' }));
      state.table.push(row(710, 1, 710, 4, 100, { runTag: 'r1', cwd: '/ws/run-1' }));
      for (const w of [owner, other]) {
        assert.deepEqual((await w.l.tick()).map((k) => [k.runId, k.bytes / G]), [[nudge, 6]]);
        assert.deepEqual(w.killed.sort(), [700, 710]);
      }
      for (const h of handles) h.release();
    });
  }
}

// A parent may be adopted by the nudge while its child is the harness's: each process counts once, in every sample.
for (const [harness, nudge] of [['a', 'b'], ['b', 'a']]) {
  for (const how of ['alive', 'exited']) {
    test(`a child the harness holds is not counted again with its parent, adopted by the nudge (harness ${harness}, ${how})`, async (t) => {
      const dir = mkdtempSync(join(tmpdir(), 'memorph-'));
      t.after(() => rmSync(dir, { recursive: true, force: true }));
      const child = row(511, 510, 500, 3, 100);
      const state = { table: [row(500, 9, 500, 0, 100), row(510, 1, 510, 1, 100, { untraced: true }), child] };
      const owner = watchdog(t, state, { dir });
      const other = watchdog(t, state, { dir });
      t.mock.method(process, 'kill', (pid, sig) => { if (sig === 0) return true; throw Object.assign(new Error('x'), { code: 'ESRCH' }); });
      const handles = [owner.l.track(harness, 500, { tag: 'r1', cwd: '/ws/run-1' })];
      for (const w of [owner, other]) assert.deepEqual(await w.l.tick(), []);
      // 510 is readable now, and the child has one of its own (512): harness 4 GB, nudge 2 GB.
      const later = (nudgeGb) => [...(how === 'alive' ? [row(500, 9, 500, 0, 100)] : []), row(700, 9, 700, nudgeGb, 100),
        row(510, 1, 510, 1, 100, { runTag: 'r1', cwd: '/ws/run-1' }), child, row(512, 511, 512, 1, 100)];
      state.table = later(1);
      handles.push(owner.l.track(nudge, 700, { tag: 'r1', cwd: '/ws/run-1' }));
      for (let sample = 0; sample < 3; sample++) for (const w of [owner, other]) assert.deepEqual(await w.l.tick(), [], `sample ${sample}`);
      // Over the ceiling, the nudge is killed with what it holds only.
      state.table = later(5);
      for (const w of [owner, other]) {
        assert.deepEqual((await w.l.tick()).map((k) => [k.runId, k.bytes / G]), [[nudge, 6]]);
        assert.deepEqual(w.killed.sort(), [510, 700]);
      }
      // The harness's run is over: its child is the nudge's from now on, never uncounted.
      handles[0].release();
      for (const w of [owner, other]) assert.deepEqual((await w.l.tick()).map((k) => [k.runId, k.bytes / G]), [[nudge, 10]]);
      handles[1].release();
    });
  }
}

test('the second sample of a tick with containers does not count a held child twice either', async (t) => {
  const child = row(511, 510, 500, 3, 100);
  const table = [row(500, 9, 500, 0, 100), row(510, 1, 510, 1, 100, { untraced: true }), child];
  const state = { table };
  const { l } = watchdog(t, state, { containerUsage: async () => 0, reserve: '94G' });
  t.mock.method(process, 'kill', () => { throw Object.assign(new Error('x'), { code: 'ESRCH' }); });
  const handles = [l.track('a', 500, { tag: 'r1', cwd: '/ws/run-1' })];
  await l.tick();
  state.table = [row(500, 9, 500, 0, 100), row(700, 9, 700, 1, 100), row(510, 1, 510, 1, 100, { runTag: 'r1', cwd: '/ws/run-1' }), child];
  handles.push(l.track('b', 700, { tag: 'r1', cwd: '/ws/run-1' }), l.trackContainer('c', { name: 'cc' }));
  // 5 GB are used, of a 6 GB pool.
  for (let sample = 0; sample < 2; sample++) assert.deepEqual(await l.tick(), []);
  for (const h of handles) h.release();
});
