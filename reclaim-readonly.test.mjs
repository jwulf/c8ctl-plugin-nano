// Issue #482: dead workers' agent-runs leaked forever when a job left a
// read-only tree (Go module cache, 0555 dirs) — rmSync threw EACCES part-way,
// after deleting owner.json, so every later sweep retained the namespace.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync, existsSync, chmodSync, utimesSync, symlinkSync, statSync, realpathSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  forceRemoveTree, assertNoSymlinkAncestors, parsePsEtime, goModCacheRwEnv, parseNamespaceName, ownerlessNamespaceLiveness,
  reclaimOrphanNamespaces, reapOwnedNamespace, allocateWorkerNamespace, writeJobMarker, RECOVERY_HOLD, namespaceHasLiveHarness,
} from './c8ctl-plugin.js';
import { processCwdInsideDir, recordHarnessPid, cwdSnapshotHasDir } from './lib/worker-namespace.mjs';

const HOUR = 3_600_000;
const isRoot = typeof process.getuid === 'function' && process.getuid() === 0;
const age = (p, ms) => { const t = (Date.now() - ms) / 1000; utimesSync(p, t, t); };

function freshRoot() {
  const home = mkdtempSync(join(tmpdir(), 'nano-482-'));
  const root = join(home, 'agent-runs');
  mkdirSync(root, { recursive: true });
  return { home, root, cleanup: () => { try { forceRemoveTree(home); } catch { rmSync(home, { recursive: true, force: true }); } } };
}

// A Go-modcache-like read-only tree: dirs 0555 with files inside.
function readOnlyTree(base) {
  const d = join(base, 'workspace', '.git', 'nano-tmp', 'gomod', 'example.com', 'm@v1');
  mkdirSync(d, { recursive: true });
  writeFileSync(join(d, 'go.mod'), 'module m\n');
  for (const p of [d, join(base, 'workspace', '.git', 'nano-tmp', 'gomod', 'example.com')]) chmodSync(p, 0o555);
  return d;
}

test('forceRemoveTree removes a tree containing 0555 directories', () => {
  const { home, cleanup } = freshRoot();
  try {
    const run = join(home, 'run-x');
    readOnlyTree(run);
    forceRemoveTree(run, { root: home });
    assert.equal(existsSync(run), false);
  } finally { cleanup(); }
});

test('forceRemoveTree does not follow symlinks out of the tree', () => {
  const { home, cleanup } = freshRoot();
  try {
    const outside = join(home, 'outside');
    mkdirSync(outside); chmodSync(outside, 0o555);
    const run = join(home, 'run-y');
    readOnlyTree(run);
    symlinkSync(outside, join(run, 'link'));
    forceRemoveTree(run, { root: run });
    assert.equal(existsSync(run), false);
    assert.equal(existsSync(outside), true);
    if (!isRoot) assert.equal(statSync(outside).mode & 0o777, 0o555);
    chmodSync(outside, 0o755);
  } finally { cleanup(); }
});

test('owner-scoped reaper removes an aged run dir holding a read-only tree', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '1-a-b', pid: process.pid, root });
    const run = join(nsDir, 'run-go');
    readOnlyTree(run); age(run, 2 * HOUR);
    const r = reapOwnedNamespace(nsDir, { maxAgeMs: HOUR });
    assert.equal(r.reaped, 1);
    assert.equal(existsSync(run), false);
  } finally { cleanup(); }
});

test('orphan reclamation removes a dead namespace with a read-only tree, owner.json last', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '999-a-b', pid: 999999, root });
    readOnlyTree(join(nsDir, 'run-go'));
    age(join(nsDir, 'run-go'), 2 * HOUR);
    age(nsDir, 2 * HOUR);
    const r = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false });
    assert.equal(r.reclaimed.length, 1);
    assert.equal(existsSync(nsDir), false);
  } finally { cleanup(); }
});

test('a namespace whose reclamation fails part-way keeps owner.json and is reclaimed next sweep', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '999-a-c', pid: 999999, root });
    for (const c of ['run-a', 'run-b', 'res-c']) { mkdirSync(join(nsDir, c, 'sub'), { recursive: true }); writeFileSync(join(nsDir, c, 'sub', 'f'), 'x'); age(join(nsDir, c), 2 * HOUR); }
    age(nsDir, 2 * HOUR);
    // Inject a fault on the SECOND child removal so at least one child is really deleted first.
    let calls = 0;
    const faulty = (p, o) => { calls++; if (calls === 2) { const e = new Error('injected'); e.code = 'EACCES'; throw e; } return forceRemoveTree(p, o); };
    const r1 = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false, removeTree: faulty });
    assert.equal(r1.reclaimed.length, 0);
    const left = ['run-a', 'run-b', 'res-c'].filter((c) => existsSync(join(nsDir, c)));
    assert.ok(left.length >= 1 && left.length < 3, 'partial removal happened');
    assert.equal(existsSync(join(nsDir, 'owner.json')), true, 'owner.json must survive a partial failure');
    const r2 = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false });
    assert.equal(r2.reclaimed.length, 1);
    assert.equal(existsSync(nsDir), false);
  } finally { cleanup(); }
});

test('a partial deletion INSIDE a workspace keeps its age, so the next sweep still reclaims it', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '999-a-d', pid: 999999, root });
    mkdirSync(join(nsDir, 'run-a', 'sub'), { recursive: true }); writeFileSync(join(nsDir, 'run-a', 'f'), 'x');
    age(join(nsDir, 'run-a'), 2 * HOUR); age(nsDir, 2 * HOUR);
    // Delete an entry inside the workspace (refreshing its mtime), then fail.
    const faulty = (p) => { rmSync(join(p, 'f'), { force: true }); const e = new Error('injected'); e.code = 'EACCES'; throw e; };
    const r1 = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false, removeTree: faulty });
    assert.equal(r1.reclaimed.length, 0);
    assert.equal(existsSync(join(nsDir, 'run-a')), true);
    const r2 = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false });
    assert.equal(r2.reclaimed.length, 1);
    assert.equal(existsSync(nsDir), false);
  } finally { cleanup(); }
});

test('a fresh stranded-commit recovery hold retains an old production-named namespace; an expired one does not', () => {
  const { root, cleanup } = freshRoot();
  try {
    const created = Date.now() - 5 * HOUR;
    const name = `worker-999999-${created.toString(36)}-abcdef012345`;
    const nsDir = join(root, name);
    mkdirSync(join(nsDir, 'run-x'), { recursive: true });
    writeFileSync(join(nsDir, 'owner.json'), JSON.stringify({ incarnation: name.slice(7), pid: 999999 }));
    age(join(nsDir, 'run-x'), 2 * HOUR);
    writeFileSync(join(nsDir, RECOVERY_HOLD), 'x');
    const opts = { root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false };
    assert.equal(reclaimOrphanNamespaces(opts).reclaimed.length, 0);
    assert.equal(existsSync(join(nsDir, 'run-x')), true);
    age(join(nsDir, RECOVERY_HOLD), 2 * HOUR);
    assert.equal(reclaimOrphanNamespaces(opts).reclaimed.length, 1);
    assert.equal(existsSync(nsDir), false);
  } finally { cleanup(); }
});

test('an ownerless namespace of a dead pid is reclaimed (with its read-only tree)', () => {
  const { root, cleanup } = freshRoot();
  try {
    const created = Date.now() - 3 * HOUR;
    const name = `worker-4065057-${created.toString(36)}-abcdef012345`;
    const nsDir = join(root, name);
    readOnlyTree(join(nsDir, 'run-hLJwGc'));
    age(join(nsDir, 'run-hLJwGc'), 2 * HOUR);
    age(nsDir, 2 * HOUR);
    const r = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, harnessAlive: () => false, ownerlessLiveness: (p) => (p.pid === 4065057 ? 'dead' : 'unknown') });
    assert.deepEqual(r.reclaimed.map((x) => x.name), [name]);
    assert.equal(existsSync(nsDir), false);
  } finally { cleanup(); }
});

test('ownerless namespaces are retained when unparseable, young, or the owner may be alive', () => {
  const { root, cleanup } = freshRoot();
  try {
    const odd = join(root, 'worker-not-a-real-name'); mkdirSync(odd); age(odd, 2 * HOUR);
    const alive = join(root, `worker-1-${(Date.now() - 3 * HOUR).toString(36)}-aa`); mkdirSync(alive); age(alive, 2 * HOUR);
    const young = join(root, `worker-2-${Date.now().toString(36)}-bb`); mkdirSync(young);
    reclaimOrphanNamespaces({ root, minAgeMs: HOUR, harnessAlive: () => false, ownerlessLiveness: (p) => (p.pid === 2 ? 'dead' : 'unknown') });
    assert.ok(existsSync(odd) && existsSync(alive) && existsSync(young));
  } finally { cleanup(); }
});

test('parseNamespaceName / ownerlessNamespaceLiveness', () => {
  const p = parseNamespaceName('worker-123-lz1abc-0a1b2c');
  assert.equal(p.pid, 123);
  assert.equal(p.createdMs, parseInt('lz1abc', 36));
  assert.equal(parseNamespaceName('worker-x'), null);
  assert.equal(ownerlessNamespaceLiveness(p, { isAlive: () => false }), 'dead');
  assert.equal(ownerlessNamespaceLiveness(p, { isAlive: () => true, startMs: () => p.createdMs + HOUR }), 'dead', 'reused pid');
  assert.equal(ownerlessNamespaceLiveness(p, { isAlive: () => true, startMs: () => p.createdMs - 1000 }), 'unknown');
  assert.equal(ownerlessNamespaceLiveness(p, { isAlive: () => true, startMs: () => null }), 'unknown');
});

test('an empty-harnessPids marker older than the reap age no longer pins the namespace', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '9-a-b', pid: 999999, root });
    writeJobMarker(nsDir, { jobKey: 'j1' });
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: HOUR, now: Date.now() }), true, 'young marker retains');
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: HOUR, now: Date.now() + 2 * HOUR, dirInUse: () => false }), false);
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: 0, now: Date.now() + 2 * HOUR }), true, 'no age gate ⇒ conservative');
  } finally { cleanup(); }
});

test('an aged empty marker stays pinned while an unregistered harness still runs inside, or when that is unknown', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '9-a-c', pid: 999999, root });
    writeJobMarker(nsDir, { jobKey: 'j1' });
    const later = Date.now() + 2 * HOUR;
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: HOUR, now: later, dirInUse: () => true }), true, 'process inside ⇒ live');
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: HOUR, now: later, dirInUse: () => null }), true, 'unknown ⇒ live');
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: HOUR, now: later, dirInUse: () => { throw new Error('x'); } }), true, 'probe error ⇒ live');
    assert.equal(namespaceHasLiveHarness(nsDir, { minAgeMs: HOUR, now: later, dirInUse: () => false }), false);
    const r = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, now: later, liveness: () => 'dead', harnessAlive: () => false, dirInUse: () => true });
    assert.equal(r.reclaimed.length, 0, JSON.stringify(r));
  } finally { cleanup(); }
});

test('processCwdInsideDir sees a live child whose cwd is inside the dir', { skip: !['linux', 'darwin'].includes(process.platform) }, async () => {
  const { root, cleanup } = freshRoot();
  const { spawn } = await import('node:child_process');
  const child = spawn('sleep', ['30'], { cwd: root, stdio: 'ignore' });
  try {
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(processCwdInsideDir(root), true);
    child.kill('SIGKILL');
    await new Promise((r) => child.once('exit', r));
    const { mkdtempSync } = await import('node:fs');
    const empty = mkdtempSync(join(root, 'e-'));
    // false, or null when some same-uid process's cwd is unreadable (e.g. a sandbox)
    assert.notEqual(processCwdInsideDir(empty), true);
  } finally { try { child.kill('SIGKILL'); } catch {} cleanup(); }
});

test('a reused harness pid (start token differs) is not a live harness', () => {
  const { root, cleanup } = freshRoot();
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: '9-a-c', pid: 999999, root });
    const p = join(nsDir, 'live', 'j.json');
    writeFileSync(p, JSON.stringify({ jobKey: 'j', harnessPids: [4242], harnessStarts: { 4242: 'lx:100' }, startedAt: new Date().toISOString() }));
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: () => true, startToken: () => 'lx:999', dirInUse: () => false }), false);
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: () => true, startToken: () => 'lx:100' }), true);
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: () => true, startToken: () => null }), true);
  } finally { cleanup(); }
});

test('goModCacheRwEnv appends -modcacherw to an existing GOFLAGS once', () => {
  assert.deepEqual(goModCacheRwEnv(''), { GOFLAGS: '-modcacherw' });
  assert.deepEqual(goModCacheRwEnv(undefined), { GOFLAGS: '-modcacherw' });
  assert.deepEqual(goModCacheRwEnv('-mod=mod'), { GOFLAGS: '-mod=mod -modcacherw' });
  assert.deepEqual(goModCacheRwEnv('-modcacherw -x'), { GOFLAGS: '-modcacherw -x' });
});

test('forceRemoveTree refuses a path whose ancestor (.git) is a symlink to an external tree', () => {
  const { home, cleanup } = freshRoot();
  try {
    const external = join(home, 'external');
    mkdirSync(join(external, 'nano-tmp', 'keep'), { recursive: true });
    writeFileSync(join(external, 'nano-tmp', 'keep', 'f'), 'x');
    const ws = join(home, 'run-z', 'workspace');
    mkdirSync(ws, { recursive: true });
    symlinkSync(external, join(ws, '.git'));
    const tmp = join(ws, '.git', 'nano-tmp');
    assert.throws(() => forceRemoveTree(tmp, { root: tmp, trust: home }), /not a real directory/);
    assert.equal(existsSync(join(external, 'nano-tmp', 'keep', 'f')), true);
    // default anchor (parent dir) still catches an ancestor deeper than one level
    assert.throws(() => assertNoSymlinkAncestors(join(tmp, 'x'), ws), /not a real directory/);
    assert.throws(() => assertNoSymlinkAncestors(join(home, 'elsewhere'), ws), /outside trusted root/);
  } finally { cleanup(); }
});

test('parsePsEtime parses POSIX etime formats (macOS has no etimes)', () => {
  assert.equal(parsePsEtime('00:05'), 5);
  assert.equal(parsePsEtime('  12:34 '), 754);
  assert.equal(parsePsEtime('01:02:03'), 3723);
  assert.equal(parsePsEtime('2-01:02:03'), 2 * 86400 + 3723);
  assert.equal(parsePsEtime('2-02:03'), null);
  assert.equal(parsePsEtime(''), null);
  assert.equal(parsePsEtime('123'), null);
});

test('reclaim age gate uses the name-encoded creation time, not a refreshed mtime', () => {
  const { root, cleanup } = freshRoot();
  try {
    const now = Date.now();
    const name = `worker-999999-${(now - 5 * HOUR).toString(36)}-abcd`;
    const ns = join(root, name);
    mkdirSync(ns); // fresh mtime, as after a failed attempt
    const res = reclaimOrphanNamespaces({ root, now, minAgeMs: HOUR, ownerlessLiveness: () => 'dead', harnessAlive: () => false });
    assert.ok(!res.retained.some((r) => /younger/.test(r.reason)), JSON.stringify(res));
    assert.equal(existsSync(ns), false);
  } finally { cleanup(); }
});

test('an old worker exiting does not reclaim a fresh workspace: each workspace keeps its own reap-age window (--keep-runs)', () => {
  const { root, cleanup } = freshRoot();
  try {
    const created = Date.now() - 5 * HOUR;
    const name = `worker-999999-${created.toString(36)}-abcdef012345`;
    const nsDir = join(root, name);
    mkdirSync(join(nsDir, 'run-old'), { recursive: true });
    age(join(nsDir, 'run-old'), 3 * HOUR);
    mkdirSync(join(nsDir, 'run-fresh')); // a workspace kept by --keep-runs moments ago
    writeFileSync(join(nsDir, 'owner.json'), JSON.stringify({ incarnation: name.slice(7), pid: 999999 }));
    age(nsDir, 5 * HOUR);
    const opts = { root, minAgeMs: HOUR, liveness: () => 'dead', harnessAlive: () => false };
    const r = reclaimOrphanNamespaces(opts);
    assert.equal(r.reclaimed.length, 0);
    assert.ok(r.retained.some((x) => /workspace younger/.test(x.reason)), JSON.stringify(r));
    assert.equal(existsSync(join(nsDir, 'run-fresh')), true, 'fresh workspace survives');
    // Ownerless path too.
    rmSync(join(nsDir, 'owner.json'));
    assert.equal(reclaimOrphanNamespaces({ ...opts, ownerlessLiveness: () => 'dead' }).reclaimed.length, 0);
    assert.equal(existsSync(join(nsDir, 'run-fresh')), true);
    // Once the fresh one ages past the window, the namespace goes.
    age(join(nsDir, 'run-fresh'), 2 * HOUR);
    assert.equal(reclaimOrphanNamespaces({ ...opts, ownerlessLiveness: () => 'dead' }).reclaimed.length, 1);
    assert.equal(existsSync(nsDir), false);
  } finally { cleanup(); }
});

test('processCwdInsideDir: an unreadable cwd of our own uid is unknown (null), not outside', { skip: process.platform !== 'linux' }, () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'cwdprobe-')));
  try {
    const eacces = () => { const e = new Error('EACCES'); e.code = 'EACCES'; throw e; };
    const enoent = () => { const e = new Error('ENOENT'); e.code = 'ENOENT'; throw e; };
    const base = { platform: 'linux', listPids: () => ['1', '2'], myUid: 1000 };
    assert.equal(processCwdInsideDir(root, { ...base, readCwd: eacces, ownerUid: () => 1000 }), null);
    assert.equal(processCwdInsideDir(root, { ...base, readCwd: eacces, ownerUid: eacces }), null);
    assert.equal(processCwdInsideDir(root, { ...base, readCwd: eacces, ownerUid: () => 0 }), false);
    assert.equal(processCwdInsideDir(root, { ...base, readCwd: enoent }), false);
    assert.equal(processCwdInsideDir(root, { ...base, readCwd: (p) => (p === '1' ? eacces() : root), ownerUid: () => 1000 }), true);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('processCwdInsideDir on darwin: truncated lsof output (timeout/maxBuffer/kill) is unknown, not outside', () => {
  const root = mkdtempSync(join(tmpdir(), 'nano-lsof-'));
  try {
    const fail = (props) => () => { throw Object.assign(new Error('lsof'), { stdout: 'p1\nn/elsewhere\n' }, props); };
    const run = (runLsof) => processCwdInsideDir(root, { platform: 'darwin', runLsof });
    assert.equal(run(fail({ code: 'ETIMEDOUT', signal: 'SIGTERM', status: null })), null);
    assert.equal(run(fail({ code: 'ENOBUFS', status: null })), null);
    assert.equal(run(fail({ code: 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER', status: null })), null);
    assert.equal(run(fail({ signal: 'SIGKILL', status: null })), null);
    assert.equal(run(fail({ status: 2 })), null);
    assert.equal(run(fail({ status: 1 })), false, 'exit 1 (some processes uninspectable) is a complete listing');
    assert.equal(run(() => { throw Object.assign(new Error('x'), { stdout: `n${realpathSync(root)}/a\n`, code: 'ETIMEDOUT' }); }), true, 'a match in partial output still proves in use');
    assert.equal(run(() => { throw Object.assign(new Error('x'), { stdout: '' }); }), null);
    assert.equal(run(() => 'p1\nn/elsewhere\n'), false);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a reclaim sweep enumerates process cwds at most once, however many aged empty-marker namespaces it checks', () => {
  const { root, cleanup } = freshRoot();
  try {
    for (const i of [1, 2, 3]) {
      const { nsDir } = allocateWorkerNamespace({ incarnation: `9-s-${i}`, pid: 999990 + i, root });
      writeJobMarker(nsDir, { jobKey: `j${i}` });
    }
    let calls = 0;
    const snapshotCwds = () => { calls++; return { cwds: [], complete: true }; };
    const r = reclaimOrphanNamespaces({ root, minAgeMs: HOUR, now: Date.now() + 2 * HOUR, liveness: () => 'dead', harnessAlive: () => false, snapshotCwds });
    assert.equal(r.reclaimed.length, 3, JSON.stringify(r));
    assert.equal(calls, 1);
    let calls2 = 0;
    const fail = () => { calls2++; return null; };
    const r2 = (() => { for (const i of [4, 5]) { const { nsDir } = allocateWorkerNamespace({ incarnation: `9-s-${i}`, pid: 999990 + i, root }); writeJobMarker(nsDir, { jobKey: 'x' }); } return reclaimOrphanNamespaces({ root, minAgeMs: HOUR, now: Date.now() + 2 * HOUR, liveness: () => 'dead', harnessAlive: () => false, snapshotCwds: fail }); })();
    assert.equal(r2.reclaimed.length, 0, 'unknown snapshot keeps every namespace pinned');
    assert.equal(calls2, 1);
  } finally { cleanup(); }
});

test('cwdSnapshotHasDir: match ⇒ true, incomplete without match ⇒ null, no snapshot ⇒ null', () => {
  const { root, cleanup } = freshRoot();
  try {
    const real = realpathSync(root);
    assert.equal(cwdSnapshotHasDir({ cwds: [real + '/x'], complete: false }, root), true);
    assert.equal(cwdSnapshotHasDir({ cwds: ['/elsewhere'], complete: true }, root), false);
    assert.equal(cwdSnapshotHasDir({ cwds: ['/elsewhere'], complete: false }, root), null);
    assert.equal(cwdSnapshotHasDir(null, root), null);
    assert.equal(cwdSnapshotHasDir({ cwds: [real + 'suffix'], complete: true }, root), false);
  } finally { cleanup(); }
});

test('#515 review: all-dead recorded pids still retain while a process runs inside the namespace', () => {
  const root = mkdtempSync(join(tmpdir(), 'ns-dead-pids-'));
  try {
    const { nsDir } = allocateWorkerNamespace({ incarnation: 'inc-deadpids', root });
    writeJobMarker(nsDir, { jobKey: 'j1' });
    recordHarnessPid(nsDir, 'j1', 424242);
    const dead = () => false;
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: dead, dirInUse: () => true }), true, 'unrecorded live child inside ⇒ live');
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: dead, dirInUse: () => null }), true, 'unknown ⇒ live');
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: dead, dirInUse: () => { throw new Error('x'); } }), true, 'probe error ⇒ live');
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: dead, dirInUse: () => false }), false, 'proven empty ⇒ reclaimable');
    assert.equal(namespaceHasLiveHarness(nsDir, { isAlive: () => true, startToken: () => 'lx:1', dirInUse: () => true }), true, 'reused pid + process inside ⇒ live');
  } finally { rmSync(root, { recursive: true, force: true }); }
});
