// Issue #413: per-job build environment.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, chmodSync, symlinkSync, utimesSync, existsSync, rmSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import {
  BUILD_ENV_TOOLCHAINS, resolveBuildEnvConfig, jobBuildDirFor, buildJobEnv, sccacheLifecycleEnv, sccacheBinary,
  checkSharedDirs, sweepSharedCaches, killSccacheServersFor, waitSccacheServersExit, removeUnit, normalizeUnitDepth, findSccacheServersFor, liveJobsSince, recordLiveHarnessPid, unitLastUsed, stopJobSccache, findOnPath,
  sccacheStopTimeoutMs, effectiveCacheDirs, recordEffectiveCaches, readRecordedCaches, sweepTargets,
} from './build-env.mjs';

const GiB = 1024 ** 3;
const tmp = () => mkdtempSync(join(tmpdir(), 'be-'));

test('table → job env: class-1 under the run build dir, class-2 shared paths, class-3 daemons off', () => {
  const conf = resolveBuildEnvConfig({}, { env: {}, home: '/h' });
  const env = buildJobEnv(conf, { buildDir: '/run/build' });
  assert.equal(env.CARGO_TARGET_DIR, '/run/build/cargo-target');
  assert.equal(env.GOCACHE, '/h/.cache/go-build');
  assert.equal(env.NUGET_PACKAGES, undefined, 'keep nano-coder sandbox NuGet fallback');
  assert.match(env.GRADLE_OPTS, /-Dorg\.gradle\.project\.kotlin\.compiler\.execution\.strategy=in-process/);
  assert.equal(env.SCCACHE_DIR, '/h/.cache/sccache');
  assert.equal(env.MSBUILDDISABLENODEREUSE, '1');
  assert.equal(env.DOTNET_CLI_USE_MSBUILD_SERVER, '0');
  assert.equal(env.UseSharedCompilation, 'false');
  assert.match(env.GRADLE_OPTS, /org\.gradle\.daemon=false/);
  assert.equal(env.RUSTC_WRAPPER, undefined, 'no sccache unless opted in');
  assert.deepEqual(buildJobEnv(conf, { buildDir: null }), {});
  // every toolchain in the table is plain data
  for (const def of Object.values(BUILD_ENV_TOOLCHAINS)) assert.equal(typeof def.shared, 'object');
});

test('config + env override paths and caps; NANO_BUILD_ENV=off disables', () => {
  const conf = resolveBuildEnvConfig({ caches: { sccache: { capGiB: 60 }, gocache: { path: '/fast/go' } } }, { env: { NANO_BUILD_CACHE_CAP_NPM: '2' }, home: '/h' });
  const by = Object.fromEntries(conf.caches.map((c) => [c.name, c]));
  assert.equal(by.sccache.capBytes, 60 * GiB);
  assert.equal(by.gocache.path, '/fast/go');
  assert.equal(by.npm.capBytes, 2 * GiB);
  // a path override with no redirecting env var is rejected, not silently swept
  const m = resolveBuildEnvConfig({ caches: { maven: { path: '/fast/m2' }, 'cargo-registry': { path: '/x' } } }, { env: {}, home: '/h' });
  const mb = Object.fromEntries(m.caches.map((c) => [c.name, c]));
  assert.equal(mb.maven.path, '/h/.m2/repository');
  assert.equal(mb['cargo-registry'].path, '/h/.cargo/registry');
  assert.equal(m.warnings.length, 2);
  assert.equal(resolveBuildEnvConfig({}, { env: { NANO_BUILD_ENV: 'off' } }).enabled, false);
  // a new toolchain is data, not code
  const extra = resolveBuildEnvConfig({ toolchains: { zig: { perRun: { ZIG_LOCAL_CACHE_DIR: 'zig' }, shared: { zig: { env: 'ZIG_GLOBAL_CACHE_DIR', path: '.cache/zig', capBytes: 1 } } } } }, { env: {}, home: '/h' });
  const e = buildJobEnv(extra, { buildDir: '/b' });
  assert.equal(e.ZIG_LOCAL_CACHE_DIR, '/b/zig');
  assert.equal(e.ZIG_GLOBAL_CACHE_DIR, '/h/.cache/zig');
});

test('sccache: per-run UDS + no idle timeout only when opted in and installed', () => {
  const conf = resolveBuildEnvConfig({ sccache: 'auto' }, { env: {}, home: '/h' });
  const env = buildJobEnv(conf, { buildDir: '/b', sccacheSocket: '/t/sccache.sock', sccacheBin: '/usr/bin/sccache' });
  assert.equal(env.SCCACHE_SERVER_UDS, '/t/sccache.sock');
  assert.equal(env.SCCACHE_IDLE_TIMEOUT, '600'); // crash-safe bound, never 0 (immortal)
  assert.equal(env.RUSTC_WRAPPER, '/usr/bin/sccache');
  assert.equal(env.SCCACHE_DIR, '/b/sccache', 'per-run server never shares a local cache dir');
  const other = buildJobEnv(conf, { buildDir: '/b2', sccacheSocket: '/t2/s.sock', sccacheBin: '/usr/bin/sccache' });
  assert.notEqual(other.SCCACHE_DIR, env.SCCACHE_DIR);
  assert.equal(sccacheBinary(conf, { PATH: '' }), null, 'a host without sccache is unaffected');
  assert.equal(sccacheBinary(resolveBuildEnvConfig({}, { env: {} })), null, 'default off');
});

test('jobBuildDirFor mirrors jobTmpDirFor placement', () => {
  const root = tmp();
  try {
    const clone = join(root, 'c'); mkdirSync(join(clone, '.git'), { recursive: true });
    assert.equal(jobBuildDirFor({ cwd: clone }), join(clone, '.git', 'nano-build'));
    assert.equal(jobBuildDirFor({ cwd: root }), join(root, '.nano-build'));
    assert.equal(jobBuildDirFor({ resultDir: '/r' }), join('/r', 'build'));
    assert.equal(jobBuildDirFor({}), null);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('checkSharedDirs creates dirs and names the ones it cannot write', () => {
  const root = tmp();
  try {
    writeFileSync(join(root, 'file'), '');
    const probs = checkSharedDirs({ caches: [{ name: 'ok', path: join(root, 'ok') }, { name: 'bad', path: join(root, 'file', 'sub') }] });
    assert.ok(existsSync(join(root, 'ok')));
    assert.deepEqual(probs.map((p) => p.name), ['bad']);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('sweep evicts LRU files down to the cap and never touches files used by a live job', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    for (let i = 0; i < 6; i++) {
      const f = join(root, `f${i}`);
      writeFileSync(f, Buffer.alloc(100));
      utimesSync(f, now - 1000 + i * 100, now - 1000 + i * 100);
    }
    // live job started before f4 was used → f4, f5 protected even though over cap
    const protectSince = (now - 1000 + 350) * 1000;
    const [r] = await sweepSharedCaches([{ name: 'x', path: root, capBytes: 50, unitDepth: 0 }], { protectSince, inUse: [join(root, 'f0')] });
    assert.deepEqual(readdirSync(root).sort(), ['f0', 'f4', 'f5']);
    assert.equal(r.removed, 3);
    const [r2] = await sweepSharedCaches([{ name: 'x', path: root, capBytes: 1000, unitDepth: 0 }]);
    assert.equal(r2.removed, 0, 'under cap: nothing evicted');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

function mk(root, rel, size, t) {
  const f = join(root, rel);
  mkdirSync(join(f, '..'), { recursive: true });
  writeFileSync(f, Buffer.alloc(size));
  utimesSync(f, t, t);
}

test('sweep evicts whole package units (unitDepth), never a single file inside one', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    // cargo-registry layout: src/<host>/<crate>/... — old crate has an ancient file
    mk(root, 'src/h/old-1.0/.cargo-ok', 1, now - 5000);
    mk(root, 'src/h/old-1.0/src/lib.rs', 100, now - 5000);
    mk(root, 'src/h/mixed-1.0/.cargo-ok', 1, now - 100);
    mk(root, 'src/h/mixed-1.0/src/ancient.rs', 100, now - 9000); // oldest FILE, but unit is recent
    const [r] = await sweepSharedCaches([{ name: 'cr', path: root, capBytes: 150, unitDepth: 3 }]);
    assert.equal(existsSync(join(root, 'src/h/old-1.0')), false, 'old unit removed whole');
    assert.equal(existsSync(join(root, 'src/h/mixed-1.0/src/ancient.rs')), true, 'no partial eviction of a live unit');
    assert.equal(r.removed, 1);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('sweep leafDir units evict a whole Maven artifact version (jar + pom together)', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    mk(root, 'org/a/x/1.0/x-1.0.jar', 100, now - 5000);
    mk(root, 'org/a/x/1.0/x-1.0.pom', 10, now - 10);
    mk(root, 'com/b/y/2.0/y-2.0.jar', 100, now - 3000);
    mk(root, 'com/b/y/2.0/y-2.0.pom', 10, now - 3000);
    await sweepSharedCaches([{ name: 'm2', path: root, capBytes: 150, unitDepth: 'leafDir' }]);
    assert.equal(existsSync(join(root, 'com/b/y/2.0')), false);
    assert.equal(existsSync(join(root, 'org/a/x/1.0/x-1.0.jar')), true, 'jar kept with its recently-used pom');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#424: Go module cache evicts per module version, not per host grouping', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    mk(root, 'github.com/a/old@v1.0.0/x.go', 100, now - 9000);
    mk(root, 'github.com/a/old@v1.0.0/go.mod', 10, now - 9000);
    mk(root, 'github.com/a/new@v2.0.0/x.go', 100, now - 10);
    mk(root, 'github.com/a/new@v2.0.0/sub/y.go', 10, now - 8000);
    await sweepSharedCaches([{ name: 'gomodcache', path: root, capBytes: 150, unitDepth: 'moduleVersion' }]);
    assert.equal(existsSync(join(root, 'github.com/a/old@v1.0.0')), false, 'stale module version evicted whole');
    assert.equal(existsSync(join(root, 'github.com/a/new@v2.0.0/sub/y.go')), true, 'live module version kept whole');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#424: Go cache/vcs repositories are evicted whole, never file by file', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    mk(root, 'cache/vcs/abc/objects/pack/p.pack', 100, now - 9000);
    mk(root, 'cache/vcs/abc/objects/pack/p.idx', 10, now - 10);
    mk(root, 'cache/vcs/abc/config', 10, now - 10);
    mk(root, 'cache/vcs/old/objects/pack/q.pack', 100, now - 8000);
    await sweepSharedCaches([{ name: 'gomodcache', path: root, capBytes: 150, unitDepth: 'moduleVersion' }]);
    assert.equal(existsSync(join(root, 'cache/vcs/abc/objects/pack/p.pack')), true, 'packfile kept with its recently-used index');
    assert.equal(existsSync(join(root, 'cache/vcs/old')), false, 'stale repo evicted whole');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#424: Go cache/vcs/<hash>.info shares its repo dir unit; the .lock is never evicted', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    mk(root, 'cache/vcs/abc.info', 10, now - 99999);
    mk(root, 'cache/vcs/abc.lock', 0, now - 99999);
    mk(root, 'cache/vcs/abc/objects/pack/p.pack', 100, now - 10);
    mk(root, 'cache/vcs/old.info', 10, now - 9000);
    mk(root, 'cache/vcs/old.lock', 0, now - 9000);
    mk(root, 'cache/vcs/old/objects/pack/q.pack', 100, now - 9000);
    await sweepSharedCaches([{ name: 'gomodcache', path: root, capBytes: 150, unitDepth: 'moduleVersion' }]);
    assert.equal(existsSync(join(root, 'cache/vcs/abc.info')), true, 'old .info kept with its recently used repo');
    assert.equal(existsSync(join(root, 'cache/vcs/abc/objects/pack/p.pack')), true, 'recently used repo kept');
    assert.equal(existsSync(join(root, 'cache/vcs/old')), false, 'stale repo evicted');
    assert.equal(existsSync(join(root, 'cache/vcs/old.info')), false, 'stale repo .info evicted with its dir');
    assert.equal(existsSync(join(root, 'cache/vcs/old.lock')), true, 'lock never evicted');
    assert.equal(existsSync(join(root, 'cache/vcs/abc.lock')), true, 'lock never evicted');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#424: coordination lock files are never evicted on their own, even when stale and over cap', async () => {
  for (const unitDepth of ['moduleVersion', 0]) {
    const root = tmp();
    try {
      const now = Date.now() / 1000;
      mk(root, 'cache/vcs/abc.lock', 0, now - 99999);
      mk(root, 'cache/vcs/abc/objects/pack/p.pack', 100, now - 10);
      mk(root, 'cache/download/example.com/m/@v/v1.0.0.lock', 0, now - 99999);
      mk(root, 'cache/download/example.com/m/@v/v1.0.0.zip', 100, now - 9000);
      mk(root, 'stale.lock', 0, now - 99999);
      await sweepSharedCaches([{ name: 'gomodcache', path: root, capBytes: 1, unitDepth }]);
      assert.equal(existsSync(join(root, 'cache/vcs/abc.lock')), true, `vcs lock kept (${unitDepth})`);
      assert.equal(existsSync(join(root, 'cache/download/example.com/m/@v/v1.0.0.lock')), true, `download lock kept (${unitDepth})`);
      assert.equal(existsSync(join(root, 'stale.lock')), true, `root lock kept (${unitDepth})`);
    } finally { rmSync(root, { recursive: true, force: true }); }
  }
});

test('gomodcache uses per-module-version units', () => {
  const g = resolveBuildEnvConfig({}, { env: {} }).caches.find((c) => c.name === 'gomodcache');
  assert.equal(g.unitDepth, 'moduleVersion');
});

test('leafDir units are disjoint: artifact-level metadata never takes a protected version dir', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    mk(root, 'org/a/x/maven-metadata-central.xml', 100, now - 9000);
    mk(root, 'org/a/x/1.0/x-1.0.jar', 100, now - 10);
    await sweepSharedCaches([{ name: 'm2', path: root, capBytes: 150, unitDepth: 'leafDir' }]);
    assert.equal(existsSync(join(root, 'org/a/x/maven-metadata-central.xml')), false);
    assert.equal(existsSync(join(root, 'org/a/x/1.0/x-1.0.jar')), true);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('include restricts eviction to listed subtrees (DUB settings.json survives)', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    mk(root, 'settings.json', 100, now - 9000);
    mk(root, 'packages/p/1.0/a', 100, now - 5000);
    mk(root, 'packages/q/1.0/a', 100, now - 10);
    await sweepSharedCaches([{ name: 'dub', path: root, capBytes: 150, unitDepth: 2, include: ['packages', 'cache'] }]);
    assert.equal(existsSync(join(root, 'settings.json')), true);
    assert.equal(existsSync(join(root, 'packages/p')), false);
    const dub = resolveBuildEnvConfig({}, { env: {}, home: '/h' }).caches.find((c) => c.name === 'dub');
    assert.deepEqual(dub.include, ['packages', 'cache']);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('every built-in shared cache declares an explicit eviction unit', () => {
  for (const def of Object.values(BUILD_ENV_TOOLCHAINS)) for (const [n, sd] of Object.entries(def.shared)) assert.ok(sd.unitDepth !== undefined, n);
  assert.equal(normalizeUnitDepth(undefined), 1);
  assert.equal(normalizeUnitDepth('x'), 1);
});

test('liveJobsSince returns the oldest live marker and drops dead ones', () => {
  const root = tmp();
  try {
    writeFileSync(join(root, `${process.pid}-1`), '');
    utimesSync(join(root, `${process.pid}-1`), 1000, 1000);
    writeFileSync(join(root, '999999999-2'), '');
    assert.equal(liveJobsSince(root, { isAlive: (p) => p === process.pid }), 1_000_000);
    assert.deepEqual(readdirSync(root), [`${process.pid}-1`]);
    assert.equal(liveJobsSince(join(root, 'none')), Infinity);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('liveJobsSince fails closed (-Infinity) when the registry cannot be read', () => {
  const root = tmp();
  try {
    const f = join(root, 'not-a-dir'); writeFileSync(f, '');
    assert.equal(liveJobsSince(f), -Infinity); // ENOTDIR: unreadable, not "empty"
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('stopJobSccache is a no-op without a socket and bounded on a hung binary', async () => {
  assert.deepEqual(await stopJobSccache({}), { stopped: false });
  const r = await stopJobSccache({ bin: process.execPath, socket: '/x', timeoutMs: 200, spawnFn: () => spawn(process.execPath, ['-e', 'setTimeout(()=>{},5000)']) });
  assert.equal(r.error, 'timeout');
  const t = await stopJobSccache({ bin: 'x', socket: '/x', spawnFn: () => { throw new Error('boom'); } });
  assert.deepEqual(t, { stopped: false, error: 'boom' }, 'a synchronous spawn throw resolves, never a TDZ ReferenceError');
});

test('killSccacheServersFor kills only sccache processes bound to this socket', () => {
  const root = tmp();
  try {
    const mk = (pid, comm, envs) => { mkdirSync(join(root, pid)); writeFileSync(join(root, pid, 'comm'), comm + '\n'); writeFileSync(join(root, pid, 'environ'), envs.join('\0') + '\0'); };
    mk('11', 'sccache', ['A=1', 'SCCACHE_SERVER_UDS=/t/a.sock']);
    mk('12', 'sccache', ['SCCACHE_SERVER_UDS=/t/b.sock']);
    mk('13', 'bash', ['SCCACHE_SERVER_UDS=/t/a.sock']);
    mk('14', 'sccache', ['SCCACHE_SERVER_UDS=/t/a.sock.x']);
    const k = [];
    assert.deepEqual(killSccacheServersFor('/t/a.sock', { procDir: root, kill: (p) => k.push(p) }), [11]);
    assert.deepEqual(k, [11]);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('killSccacheServersFor also kills the server\'s descendant compilers, deepest first', () => {
  const root = tmp();
  try {
    const mk = (pid, comm, envs, ppid) => { mkdirSync(join(root, pid)); writeFileSync(join(root, pid, 'comm'), comm + '\n'); writeFileSync(join(root, pid, 'environ'), envs.join('\0') + '\0'); writeFileSync(join(root, pid, 'stat'), `${pid} (${comm}) S ${ppid} 1 1`); };
    mk('11', 'sccache', ['SCCACHE_SERVER_UDS=/t/a.sock'], 1);
    mk('20', 'rustc', [], 11);
    mk('21', 'cc ) x', [], 20);
    mk('30', 'rustc', [], 12);
    const k = [];
    assert.deepEqual(killSccacheServersFor('/t/a.sock', { procDir: root, kill: (p) => k.push(p) }), [21, 20, 11]);
    assert.deepEqual(k, [21, 20, 11]);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('removeUnit deletes read-only module trees (Go extracts modules 0555)', { skip: process.getuid?.() === 0 && 'root bypasses perms' }, async () => {
  const root = tmp();
  try {
    const u = join(root, 'mod@v1'); mkdirSync(join(u, 'sub'), { recursive: true });
    writeFileSync(join(u, 'sub', 'f.go'), 'x'); chmodSync(join(u, 'sub'), 0o555); chmodSync(u, 0o555);
    await removeUnit(u);
    assert.equal(existsSync(u), false);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('sweep re-validates before deleting: escaped symlink, fresh use, late-registered job', async () => {
  const root = tmp();
  try {
    const cache = join(root, 'c'); const outside = join(root, 'outside');
    mkdirSync(join(cache, 'a'), { recursive: true }); mkdirSync(outside);
    writeFileSync(join(cache, 'a', 'f'), Buffer.alloc(100)); utimesSync(join(cache, 'a', 'f'), 1, 1);
    // late registration: cutoff function re-sampled before each delete
    let late = Infinity; let calls = 0;
    const rep1 = await sweepSharedCaches([{ name: 'c', path: cache, capBytes: 10, unitDepth: 1 }], { protectSince: () => (++calls > 0 ? (late = 0) : late) });
    assert.equal(rep1[0].removed, 0); assert.ok(existsSync(join(cache, 'a', 'f')));
    // unit dir swapped for a symlink escaping the root → refused, counted as failed
    let swapped = false;
    const rep2 = await sweepSharedCaches([{ name: 'c', path: cache, capBytes: 10, unitDepth: 1 }], { protectSince: () => {
      if (!swapped) { swapped = true; rmSync(join(cache, 'a'), { recursive: true }); writeFileSync(join(outside, 'keep'), 'k'); symlinkSync(outside, join(cache, 'a')); }
      return Infinity;
    } });
    assert.equal(rep2[0].removed, 0); assert.equal(rep2[0].failed, 1);
    assert.ok(existsSync(join(outside, 'keep')));
  } finally { rmSync(root, { recursive: true, force: true }); }
});

const sccache = findOnPath('sccache');
test('two concurrent per-run sccache servers are isolated and stop cleanly', { skip: !sccache && 'sccache not installed' }, async () => {
  const root = tmp();
  try {
    const socks = [join(root, 'a.sock'), join(root, 'b.sock')];
    const conf = resolveBuildEnvConfig({}, { env: {} });
    const dirs = new Set();
    for (const [i, s] of socks.entries()) {
      // the REAL job env, each with its own build dir (→ private SCCACHE_DIR)
      const jobEnv = buildJobEnv(conf, { buildDir: join(root, `build-${i}`), sccacheSocket: s, sccacheBin: sccache });
      assert.equal(jobEnv.SCCACHE_SERVER_UDS, s);
      dirs.add(jobEnv.SCCACHE_DIR);
      const r = spawnSync(sccache, ['--start-server'], { env: { ...process.env, ...jobEnv }, encoding: 'utf8', timeout: 20_000 });
      assert.equal(r.status, 0, r.stderr);
    }
    assert.equal(dirs.size, 2, 'each per-run server gets a distinct SCCACHE_DIR');
    // stopping A leaves B serving
    assert.equal((await stopJobSccache({ bin: sccache, socket: socks[0] })).stopped, true);
    const stats = spawnSync(sccache, ['--show-stats'], { env: { ...process.env, SCCACHE_SERVER_UDS: socks[1], SCCACHE_NO_DAEMON: '1' }, encoding: 'utf8', timeout: 20_000 });
    assert.equal(stats.status, 0, stats.stderr);
    assert.equal((await stopJobSccache({ bin: sccache, socket: socks[1] })).stopped, true);
  } finally {
    // stop both before removing their socket dir (IDLE_TIMEOUT=0 → else orphans)
    for (const s of [join(root, 'a.sock'), join(root, 'b.sock')]) {
      if (existsSync(s) && !(await stopJobSccache({ bin: sccache, socket: s })).stopped) killSccacheServersFor(s);
    }
    rmSync(root, { recursive: true, force: true });
  }
});

test('no Gradle daemon is left behind after a build under the job env', { skip: !findOnPath('gradle') && 'gradle not installed' }, () => {
  const proj = tmp();
  const gHome = tmp();
  try {
    writeFileSync(join(proj, 'settings.gradle'), "rootProject.name = 'probe'\n");
    writeFileSync(join(proj, 'build.gradle'), "tasks.register('hello') { doLast { println 'hello' } }\n");
    const env = { ...process.env, ...buildJobEnv(resolveBuildEnvConfig({}, { env: {} }), { buildDir: tmp() }), GRADLE_USER_HOME: gHome };
    const b = spawnSync('gradle', ['-q', 'hello'], { cwd: proj, env, encoding: 'utf8', timeout: 300_000 });
    assert.equal(b.status, 0, b.stderr);
    assert.match(b.stdout, /hello/);
    const r = spawnSync('gradle', ['--status'], { cwd: proj, env, encoding: 'utf8', timeout: 60_000 });
    assert.doesNotMatch(r.stdout || '', /BUSY|IDLE/, 'the build left a daemon running');
  } finally {
    spawnSync('gradle', ['--stop'], { env: { ...process.env, GRADLE_USER_HOME: gHome }, timeout: 60_000 });
    rmSync(proj, { recursive: true, force: true });
    rmSync(gHome, { recursive: true, force: true });
  }
});

test('worker releases the build env on every exit path, before the TMPDIR (holding the sccache UDS) goes', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const calls = src.split('await afterJsDepsInstaller(releaseJobBuildEnv);').length - 1;
  assert.ok(calls >= 2, 'finally (abort/exception) + post-run (preserved run dir) paths, deferred past a live JS deps installer');
  const fin = src.indexOf('await afterJsDepsInstaller(releaseJobBuildEnv);');
  const tmpRm = src.indexOf('if (jobTmpDir) { removeRunTree(jobTmpDir', fin - 2000);
  assert.ok(fin < tmpRm, 'stop sccache before deleting the TMPDIR');
});

test('liveJobsSince keeps a dead-worker marker while a recorded harness is alive', () => {
  const root = mkdtempSync(join(tmpdir(), 'be-live-h-'));
  try {
    const m = join(root, '999999-job');
    writeFileSync(m, '');
    utimesSync(m, 2000, 2000);
    recordLiveHarnessPid(m, 4242);
    assert.equal(liveJobsSince(root, { isAlive: (p) => p === 4242 }), 2_000_000, 'mtime preserved, marker kept');
    assert.equal(liveJobsSince(root, { isAlive: () => false }), Infinity);
    assert.equal(existsSync(m), false, 'dropped once worker and harness are dead');
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('sweep skips a directory unit whose child was used after the walk', async () => {
  const root = mkdtempSync(join(tmpdir(), 'be-desc-'));
  try {
    const pkg = join(root, 'pkg'); mkdirSync(pkg);
    const f = join(pkg, 'a.bin'); writeFileSync(f, Buffer.alloc(2048));
    utimesSync(f, 1000, 1000);
    const rep = await sweepSharedCaches([{ name: 'x', path: root, capBytes: 1, unitDepth: 1 }], {
      rm: async () => { throw new Error('must not delete'); },
      protectSince: (() => { let first = true; return () => { if (first) { first = false; utimesSync(f, new Date(), new Date()); } return Infinity; }; })(),
    });
    assert.equal(rep[0].removed, 0);
    assert.ok((await unitLastUsed(pkg)) > 1_000_000);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('sccacheStopTimeoutMs is bounded by the shared force-stop deadline', () => {
  assert.equal(sccacheStopTimeoutMs(0), 10_000);
  assert.equal(sccacheStopTimeoutMs(100_000, { now: 0 }), 10_000);
  assert.equal(sccacheStopTimeoutMs(5_000, { now: 0 }), 4_000);
  assert.equal(sccacheStopTimeoutMs(500, { now: 1_000 }), 250);
});

test('worker runs the socket-owned PID fallback when the sccache socket is missing', async () => {
  const { readFileSync } = await import('node:fs');
  const src = readFileSync(new URL('./work/work-command.mjs', import.meta.url), 'utf8');
  const body = src.slice(src.indexOf('const releaseJobBuildEnv = async'), src.indexOf('if (jobBuildDir) { try { rmSync(jobBuildDir'));
  assert.match(body, /timeoutMs: sccacheStopTimeoutMs\(forceStopDeadline\)/);
  assert.match(body, /\} else \{[\s\S]*killSccacheServersFor\(sock\)/);
});

test('waitSccacheServersExit: waits for a draining server after an acknowledged stop, bounded', async () => {
  let calls = 0;
  const left = await waitSccacheServersExit('/s', { timeoutMs: 1000, intervalMs: 5, find: () => (++calls < 3 ? [42] : []) });
  assert.deepEqual(left, []);
  assert.equal(calls, 3);
  const stuck = await waitSccacheServersExit('/s', { timeoutMs: 30, intervalMs: 5, find: () => [7] });
  assert.deepEqual(stuck, [7]);
});

test('live markers of overlapping activations of one job are distinct (runId in name)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'live-'));
  const a = join(dir, `${process.pid}-123-runA`), b = join(dir, `${process.pid}-123-runB`);
  writeFileSync(a, ''); writeFileSync(b, '');
  rmSync(a); // older activation unwinds
  assert.notEqual(liveJobsSince(dir), Infinity);
  rmSync(dir, { recursive: true, force: true });
});

test('per-run sccache is disabled on hosts without /proc cleanup (macOS)', async () => {
  const { mkdtempSync, writeFileSync, chmodSync, mkdirSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const d = mkdtempSync(join(tmpdir(), 'scc-'));
  writeFileSync(join(d, 'sccache'), '#!/bin/sh\n'); chmodSync(join(d, 'sccache'), 0o755);
  const conf = resolveBuildEnvConfig({ sccache: 'on' }, { env: {} });
  assert.equal(sccacheBinary(conf, { PATH: d }, { procDir: join(d, 'noproc') }), null);
  mkdirSync(join(d, 'proc', 'self'), { recursive: true }); writeFileSync(join(d, 'proc', 'self', 'environ'), '');
  assert.ok(sccacheBinary(conf, { PATH: d }, { procDir: join(d, 'proc') }));
});

test('#413: inherited sccache RUSTC_WRAPPER is disabled when no per-run server', () => {
  const conf = resolveBuildEnvConfig({}, {});
  for (const w of ['/usr/bin/sccache', 'sccache', 'C:\\bin\\sccache.exe']) {
    assert.equal(buildJobEnv(conf, { buildDir: '/b', inheritedEnv: { RUSTC_WRAPPER: w } }).RUSTC_WRAPPER, '');
  }
  assert.equal(buildJobEnv(conf, { buildDir: '/b', inheritedEnv: { RUSTC_WRAPPER: '/usr/bin/other' } }).RUSTC_WRAPPER, undefined);
  assert.equal(buildJobEnv(conf, { buildDir: '/b', inheritedEnv: {} }).RUSTC_WRAPPER, undefined);
  const on = buildJobEnv(conf, { buildDir: '/b', sccacheSocket: '/t/s.sock', sccacheBin: '/x/sccache', inheritedEnv: { RUSTC_WRAPPER: '/usr/bin/sccache' } });
  assert.equal(on.RUSTC_WRAPPER, '/x/sccache');
});

test('#413: inherited sccache via cargo sibling wrapper keys is disabled when no per-run server', () => {
  const conf = resolveBuildEnvConfig({}, {});
  for (const k of ['CARGO_BUILD_RUSTC_WRAPPER', 'RUSTC_WORKSPACE_WRAPPER', 'CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER']) {
    const env = buildJobEnv(conf, { buildDir: '/b', inheritedEnv: { [k]: '/usr/local/bin/sccache' } });
    assert.equal(env[k], '', k);
    assert.equal(env.RUSTC_WRAPPER, undefined, k);
    assert.equal(buildJobEnv(conf, { buildDir: '/b', inheritedEnv: { [k]: '/usr/bin/other' } })[k], undefined, k);
  }
});

test('#413: sccache lifecycle keys are locked over profile/setup overrides', () => {
  const conf = resolveBuildEnvConfig({}, {});
  const env = buildJobEnv(conf, { buildDir: '/b', sccacheSocket: '/t/s.sock', sccacheBin: '/x/sccache' });
  assert.deepEqual(sccacheLifecycleEnv(env), { SCCACHE_SERVER_UDS: '/t/s.sock', SCCACHE_IDLE_TIMEOUT: '600', SCCACHE_DIR: join('/b', 'sccache') });
  assert.deepEqual(sccacheLifecycleEnv(buildJobEnv(conf, { buildDir: '/b' })), {});
  const merged = { ...env, ...{ SCCACHE_SERVER_UDS: '/evil.sock', SCCACHE_DIR: '/shared/sccache' }, ...sccacheLifecycleEnv(env) };
  assert.equal(merged.SCCACHE_SERVER_UDS, '/t/s.sock');
  assert.equal(merged.SCCACHE_DIR, join('/b', 'sccache'), 'profile/setup SCCACHE_DIR cannot share one cache across per-run servers');
});

test('findSccacheServersFor matches a non-ASCII (UTF-8) socket path byte-exactly', () => {
  const root = tmp();
  try {
    const sock = '/tmp/é/sccache.sock';
    mkdirSync(join(root, '31'));
    writeFileSync(join(root, '31', 'environ'), Buffer.from(`A=1\0SCCACHE_SERVER_UDS=${sock}\0`, 'utf8'));
    writeFileSync(join(root, '31', 'comm'), 'sccache\n');
    mkdirSync(join(root, '32'));
    writeFileSync(join(root, '32', 'environ'), Buffer.from(`SCCACHE_SERVER_UDS=${sock}x\0`, 'utf8'));
    writeFileSync(join(root, '32', 'comm'), 'sccache\n');
    assert.deepEqual(findSccacheServersFor(sock, { procDir: root }), [31]);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('sweep: a unit already deleted by a sibling sweeper counts toward the cap (no over-eviction)', async () => {
  const root = tmp();
  try {
    const now = Date.now() / 1000;
    for (let i = 0; i < 4; i++) mk(root, `f${i}`, 100, now - 1000 + i * 100);
    // Simulate a sibling worker deleting f0 after our walk (first cutoff sample).
    let first = true;
    const [r] = await sweepSharedCaches([{ name: 'x', path: root, capBytes: 250, unitDepth: 0 }], {
      inUse: [], protectSince: () => { if (first && existsSync(join(root, 'f0'))) { first = false; rmSync(join(root, 'f0')); } return Infinity; },
    });
    assert.deepEqual(readdirSync(root).sort(), ['f2', 'f3'], 'only one more unit evicted after the sibling deleted f0');
    assert.equal(r.removed, 1);
    assert.equal(r.after, 200);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('#413: inherited GRADLE_OPTS is extended, not clobbered; daemon still disabled', () => {
  const conf = resolveBuildEnvConfig({}, { env: {} });
  const env = buildJobEnv(conf, { buildDir: '/b', inheritedEnv: { GRADLE_OPTS: '-Dhttps.proxyHost=x -Xmx2g' } });
  assert.match(env.GRADLE_OPTS, /^-Dhttps\.proxyHost=x -Xmx2g /);
  assert.match(env.GRADLE_OPTS, /-Dorg\.gradle\.daemon=false/);
  const bare = buildJobEnv(conf, { buildDir: '/b', inheritedEnv: {} });
  assert.equal(bare.GRADLE_OPTS, '-Dorg.gradle.daemon=false -Dorg.gradle.project.kotlin.compiler.execution.strategy=in-process');
});

test('effective cache dirs follow the job final env: inherited CARGO_HOME inside the root is recorded and swept/capped', async () => {
  const home = tmp();
  const state = tmp();
  try {
    const conf = resolveBuildEnvConfig({ cacheRoot: home }, { env: {}, home: join(home, 'unused-home') });
    const cargoHome = join(home, 'alt-cargo');
    const eff = effectiveCacheDirs(conf, { CARGO_HOME: cargoHome, GRADLE_USER_HOME: join(home, 'g'), NUGET_PACKAGES: join(home, 'nu') });
    const reg = eff.find((c) => c.name === 'cargo-registry');
    assert.equal(reg.path, join(cargoHome, 'registry'));
    assert.equal(reg.source, 'CARGO_HOME');
    assert.equal(reg.managed, true);
    assert.equal(eff.find((c) => c.name === 'cargo-git').path, join(cargoHome, 'git'));
    assert.equal(eff.find((c) => c.name === 'gradle').path, join(home, 'g', 'caches'));
    assert.equal(eff.find((c) => c.name === 'nuget').path, join(home, 'nu'));
    const fresh = recordEffectiveCaches(state, eff);
    assert.equal(fresh.unmanaged.length, 0);
    const targets = sweepTargets(conf, readRecordedCaches(state, 'managed'));
    const t = targets.find((c) => c.path === reg.path);
    assert.ok(t, 'inherited CARGO_HOME registry is a sweep target');
    assert.ok(targets.some((c) => c.path === join(home, 'unused-home', '.cargo/registry')), 'configured default still swept');
    // Fill the inherited registry over its cap: old unit evicted, in-use (live job) unit kept.
    const now = Date.now() / 1000;
    mk(reg.path, 'src/idx/old-1.0/a', 100, now - 1000);
    mk(reg.path, 'src/idx/new-1.0/a', 100, now - 10);
    const protectSince = (now - 100) * 1000;
    const [r] = await sweepSharedCaches([{ ...t, capBytes: 50 }], { protectSince });
    assert.equal(r.removed, 1);
    assert.ok(!existsSync(join(reg.path, 'src/idx/old-1.0')));
    assert.ok(existsSync(join(reg.path, 'src/idx/new-1.0/a')), 'unit used by a live job is protected');
  } finally { rmSync(home, { recursive: true, force: true }); rmSync(state, { recursive: true, force: true }); }
});

test('an inherited CARGO_HOME outside the managed root is reported unmanaged and never swept', async () => {
  const home = tmp();
  const outside = tmp();
  const state = tmp();
  try {
    const conf = resolveBuildEnvConfig({}, { env: {}, home });
    const eff = effectiveCacheDirs(conf, { CARGO_HOME: outside });
    const reg = eff.find((c) => c.name === 'cargo-registry');
    assert.equal(reg.managed, false);
    const fresh = recordEffectiveCaches(state, eff);
    assert.ok(fresh.unmanaged.some((c) => c.path === reg.path));
    assert.equal(recordEffectiveCaches(state, eff).unmanaged.length, 0, 'reported once (new only)');
    assert.ok(readRecordedCaches(state, 'unmanaged').some((c) => c.path === reg.path));
    const targets = sweepTargets(conf, [...readRecordedCaches(state, 'managed'), { ...reg, managed: true }]);
    assert.ok(!targets.some((c) => c.path.startsWith(outside)), 'never swept outside the root');
    // A configured cacheRoot that contains it makes it managed.
    const conf2 = resolveBuildEnvConfig({ cacheRoot: outside }, { env: {}, home });
    assert.equal(effectiveCacheDirs(conf2, { CARGO_HOME: join(outside, 'cargo') }).find((c) => c.name === 'cargo-registry').managed, true);
  } finally { for (const d of [home, outside, state]) rmSync(d, { recursive: true, force: true }); }
});

test('per-run dirs (SCCACHE_DIR in the build dir) are not recorded as shared caches', () => {
  const conf = resolveBuildEnvConfig({}, { env: {}, home: '/h' });
  const eff = effectiveCacheDirs(conf, { SCCACHE_DIR: '/h/run/build/sccache' }, { ephemeralRoots: ['/h/run/build'] });
  assert.ok(!eff.some((c) => c.name === 'sccache'));
});

test('broad redirects (root itself, ancestor, state dir) are never managed or swept; recorded entries expire', () => {
  const home = tmp();
  const state = join(home, '.local', 'state', 'nano');
  try {
    const conf = resolveBuildEnvConfig({}, { env: {}, home });
    const eff = effectiveCacheDirs(conf, { NUGET_PACKAGES: home, SCCACHE_DIR: home, GRADLE_USER_HOME: home, CARGO_HOME: join(state, 'agent-runs', 'run-x') }, { excludeRoots: [state] });
    for (const n of ['nuget', 'gradle', 'cargo-registry', 'cargo-git']) assert.equal(eff.find((c) => c.name === n).managed, false, n);
    const sc = eff.find((c) => c.name === 'sccache');
    if (sc) assert.equal(sc.managed, false);
    const now = Date.now();
    const bogus = [{ name: 'nuget', path: home, seenAt: now }, { name: 'x', path: join(state, 'a'), seenAt: now }];
    const t = sweepTargets(conf, bogus, { now, excludeRoots: [state] });
    assert.ok(!t.some((c) => c.path === home || c.path.startsWith(state)));
    const old = { name: 'cargo-registry', path: join(home, 'p', 'registry'), seenAt: now - 8 * 24 * 3600 * 1000 };
    assert.ok(!sweepTargets(conf, [old], { now }).some((c) => c.path === old.path), 'expired record dropped');
    assert.ok(!sweepTargets(conf, [{ ...old, seenAt: now }], { now }).some((c) => c.path === old.path), 'default $HOME root does not approve redirects');
    const confX = resolveBuildEnvConfig({ cacheRoot: home }, { env: {}, home: join(home, 'h') });
    assert.ok(sweepTargets(confX, [{ ...old, seenAt: now }], { now }).some((c) => c.path === old.path));
  } finally { rmSync(home, { recursive: true, force: true }); }
});

test('symlinked redirect escaping the cache root is unmanaged and never swept; recorded caps follow current config', () => {
  const home = tmp();
  const outside = tmp();
  try {
    symlinkSync(outside, join(home, 'cache-link'));
    const conf = resolveBuildEnvConfig({}, { env: {}, home });
    const eff = effectiveCacheDirs(conf, { CARGO_HOME: join(home, 'cache-link', 'cargo'), GRADLE_USER_HOME: join(home, 'cache-link') });
    assert.equal(eff.find((c) => c.name === 'cargo-registry').managed, false);
    assert.equal(eff.find((c) => c.name === 'gradle').managed, false);
    const now = Date.now();
    const esc = { name: 'cargo-registry', path: join(home, 'cache-link', 'cargo', 'registry'), seenAt: now, capBytes: 1 };
    assert.ok(!sweepTargets(conf, [esc], { now }).some((c) => c.path === esc.path), 'escaping alias revalidated at sweep');
    const rec = { name: 'cargo-registry', path: join(home, 'alt', 'registry'), seenAt: now, capBytes: 1, unitDepth: 9 };
    const conf2 = resolveBuildEnvConfig({ cacheRoot: home }, { env: { NANO_BUILD_CACHE_CAP_CARGO_REGISTRY: '60' }, home: join(home, 'h') });
    const t = sweepTargets(conf2, [rec], { now }).find((c) => c.path === rec.path);
    assert.equal(t.capBytes, 60 * 1024 ** 3);
    assert.equal(t.unitDepth, conf2.caches.find((c) => c.name === 'cargo-registry').unitDepth);
  } finally { rmSync(home, { recursive: true, force: true }); rmSync(outside, { recursive: true, force: true }); }
});

test('built-in cache paths are canonically validated before sweeping', () => {
  const home = tmp();
  const outside = tmp();
  const state = tmp();
  try {
    const conf = resolveBuildEnvConfig({}, { env: {}, home });
    const gb = conf.caches.find((c) => c.path.endsWith('go-build'));
    mkdirSync(join(gb.path, '..'), { recursive: true });
    symlinkSync(outside, gb.path);
    assert.ok(!sweepTargets(conf, [], { excludeRoots: [state] }).some((c) => c.path === gb.path), 'escaping built-in dropped');
    rmSync(gb.path); symlinkSync(state, gb.path);
    assert.ok(!sweepTargets(conf, [], { excludeRoots: [state] }).some((c) => c.path === gb.path), 'built-in into state dropped');
    const ext = { ...conf, caches: [{ ...gb, path: join(outside, 'gocache') }] };
    assert.ok(sweepTargets(ext, [], { excludeRoots: [state] }).some((c) => c.path === join(outside, 'gocache')), 'explicit external kept');
    const bad = { ...conf, caches: [{ ...gb, path: join(state, 'gocache') }] };
    assert.equal(sweepTargets(bad, [], { excludeRoots: [state] }).length, 0, 'external inside state dropped');
  } finally { for (const d of [home, outside, state]) rmSync(d, { recursive: true, force: true }); }
});

test('a default cache path symlinked outside the cache root is reported unmanaged, matching sweepTargets', () => {
  const home = tmp();
  const outside = tmp();
  try {
    const conf = resolveBuildEnvConfig({}, { env: {}, home });
    const c = conf.caches.find((x) => !x.env && !(x.redirect || []).length) || conf.caches[0];
    mkdirSync(dirname(c.path), { recursive: true });
    symlinkSync(outside, c.path);
    const e = effectiveCacheDirs(conf, {}).find((x) => x.name === c.name);
    assert.equal(e.managed, false);
    assert.ok(!sweepTargets(conf, [], {}).some((x) => x.name === c.name && x.path === e.path));
  } finally { rmSync(home, { recursive: true, force: true }); rmSync(outside, { recursive: true, force: true }); }
});

test('with the default $HOME root, task redirects under $HOME are NOT managed (not host-approved)', () => {
  const home = tmp();
  try {
    const conf = resolveBuildEnvConfig({}, { env: {}, home });
    const eff = effectiveCacheDirs(conf, { NUGET_PACKAGES: join(home, 'Documents'), CARGO_HOME: join(home, 'alt-cargo'), GRADLE_USER_HOME: join(home, 'g') });
    for (const n of ['nuget', 'cargo-registry', 'cargo-git', 'gradle']) assert.equal(eff.find((c) => c.name === n).managed, false, n);
    // Table defaults stay managed.
    assert.equal(effectiveCacheDirs(conf, {}).find((c) => c.name === 'nuget').managed, true);
    // A redirect that lands exactly on the default path is still managed.
    assert.equal(effectiveCacheDirs(conf, { CARGO_HOME: join(home, '.cargo') }).find((c) => c.name === 'cargo-registry').managed, true);
  } finally { rmSync(home, { recursive: true, force: true }); }
});

test('an explicit cacheRoot equal to $HOME still approves redirected caches (approval = configured, not value)', () => {
  const home = '/tmp/nano-home-x';
  assert.equal(resolveBuildEnvConfig({ cacheRoot: home }, { env: {}, home }).redirectRootApproved, true);
  assert.equal(resolveBuildEnvConfig({ cacheRoot: home + '/.' }, { env: {}, home }).redirectRootApproved, true);
  assert.equal(resolveBuildEnvConfig({}, { env: {}, home }).redirectRootApproved, false);
  assert.equal(resolveBuildEnvConfig({ cacheRoot: '  ' }, { env: {}, home }).redirectRootApproved, false);
});
