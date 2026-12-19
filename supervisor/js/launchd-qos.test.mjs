import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildLaunchAgentPlist, launchdQosStatusLines, migrateLaunchAgentProcessType, plistProcessType } from './service.mjs';

const plist = () => buildLaunchAgentPlist({ label: 'x', exec: '/bin/node', entry: '/e.js', env: {}, stdoutPath: '/o', stderrPath: '/o' });

test('#688: the generated plist uses ProcessType Standard', () => {
  assert.equal(plistProcessType(plist()), 'Standard');
  assert.doesNotMatch(plist(), /Background/);
});

test('#688: a Background plist is migrated to Standard; others are left alone', () => {
  const old = plist().replace('<string>Standard</string>', '<string>Background</string>');
  let written = null;
  const r = migrateLaunchAgentProcessType({ plistPath: '/p', read: () => old, write: (_f, t) => { written = t; } });
  assert.deepEqual(r, { migrated: true, from: 'Background' });
  assert.equal(plistProcessType(written), 'Standard');
  assert.equal(written, plist());
  written = null;
  assert.equal(migrateLaunchAgentProcessType({ plistPath: '/p', read: () => plist(), write: () => { written = 1; } }).migrated, false);
  assert.equal(written, null);
  assert.equal(migrateLaunchAgentProcessType({ plistPath: '/p', read: () => { throw new Error('ENOENT'); } }).migrated, false);
});

test('#688: status lines show priority and a hint at background QoS', () => {
  assert.deepEqual(launchdQosStatusLines({ platform: 'linux', pid: 1 }), []);
  const bg = launchdQosStatusLines({ platform: 'darwin', pid: 9, plistPath: '/p', read: () => plist(), priority: () => 4 });
  assert.match(bg[0], /Standard; daemon priority: 4 \(background QoS\)/);
  assert.match(bg[1], /supervisor install/);
  const ok = launchdQosStatusLines({ platform: 'darwin', pid: 9, plistPath: '/p', read: () => plist(), priority: () => 31 });
  assert.equal(ok.length, 1);
  assert.match(ok[0], /31 \(normal\)/);
});
