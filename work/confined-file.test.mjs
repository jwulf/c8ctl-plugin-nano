import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, linkSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, renameSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { dirIdentity, withConfinedDir } from './confined-file.mjs';

const setup = (t) => {
  const base = mkdtempSync(join(tmpdir(), 'cf-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const root = join(base, 'ws'); const outside = join(base, 'outside');
  mkdirSync(root); mkdirSync(outside); writeFileSync(join(outside, 'f'), 'host');
  return { root, outside };
};

// Both strategies: descriptor paths (Linux) and the identity re-check used elsewhere.
for (const fdPaths of process.platform === 'linux' ? [true, false] : [false]) {
  test(`creates, reads, replaces and removes a file (fdPaths=${fdPaths})`, (t) => {
    const { root } = setup(t);
    withConfinedDir(root, ['a', 'b'], { create: true, fdPaths }, (d) => {
      assert.equal(d.read('f'), null);
      d.write('f', 'one', 0o640); d.write('f', 'two', 0o640);
      assert.deepEqual(d.read('f'), { text: 'two', mode: 0o640 });
    });
    assert.deepEqual(readdirSync(join(root, 'a/b')), ['f']); // no temp file left
    withConfinedDir(root, ['a', 'b'], { fdPaths }, (d) => { d.remove('f'); d.remove('f'); });
    assert.ok(!existsSync(join(root, 'a/b/f')));
  });

  test(`refuses a symlinked directory at any level (fdPaths=${fdPaths})`, (t) => {
    const { root, outside } = setup(t);
    symlinkSync(outside, join(root, 'link'));
    mkdirSync(join(root, 'real')); symlinkSync(outside, join(root, 'real/link'));
    symlinkSync(root, `${root}-link`);
    for (const [r, parts] of [[root, ['link']], [root, ['real', 'link']], [`${root}-link`, ['real']]]) {
      assert.throws(() => withConfinedDir(r, parts, { create: true, fdPaths }, (d) => d.write('f', 'x')), { code: 'EUNSAFEDIR' });
    }
    assert.equal(readFileSync(join(outside, 'f'), 'utf8'), 'host');
  });

  test(`a file that is a link is never read or written through (fdPaths=${fdPaths})`, (t) => {
    const { root, outside } = setup(t);
    symlinkSync(join(outside, 'f'), join(root, 'sym')); writeFileSync(join(root, 'orig'), 'host'); linkSync(join(root, 'orig'), join(root, 'hard')); // same directory: a sandbox may refuse cross-directory links
    withConfinedDir(root, [], { fdPaths }, (d) => {
      assert.throws(() => d.read('sym'));
      d.write('sym', 'x'); d.write('hard', 'x');
    });
    assert.equal(readFileSync(join(outside, 'f'), 'utf8'), 'host');
    assert.equal(readFileSync(join(root, 'orig'), 'utf8'), 'host');
    assert.equal(readFileSync(join(root, 'sym'), 'utf8'), 'x');
  });

  test(`a directory swapped for a symlink mid-operation cannot redirect it (fdPaths=${fdPaths})`, (t) => {
    const { root, outside } = setup(t);
    mkdirSync(join(root, 'd'));
    const run = () => withConfinedDir(root, ['d'], { fdPaths }, (d) => {
      renameSync(join(root, 'd'), join(root, 'moved')); symlinkSync(outside, join(root, 'd'));
      d.write('f', 'x'); d.remove('f');
    });
    if (fdPaths) run(); else assert.throws(run, { code: 'EUNSAFEDIR' });
    assert.equal(readFileSync(join(outside, 'f'), 'utf8'), 'host');
  });

  test(`readLink returns a link's own target, never what it points at (fdPaths=${fdPaths})`, (t) => {
    const { root, outside } = setup(t);
    symlinkSync('78', join(root, 'code')); symlinkSync(join(outside, 'f'), join(root, 'out')); writeFileSync(join(root, 'file'), '78');
    withConfinedDir(root, [], { fdPaths }, (d) => {
      assert.equal(d.readLink('code'), '78'); assert.equal(d.readLink('out'), join(outside, 'f'));
      assert.equal(d.readLink('file'), null); assert.equal(d.readLink('missing'), null);
    });
  });

  test(`a replaced root is refused (fdPaths=${fdPaths})`, (t) => {
    const { root } = setup(t);
    const rootId = dirIdentity(root);
    renameSync(root, `${root}-old`); mkdirSync(root);
    assert.throws(() => withConfinedDir(root, [], { rootId, fdPaths }, () => {}), { code: 'EUNSAFEDIR' });
  });
}
