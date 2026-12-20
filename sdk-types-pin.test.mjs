// Issue #712: SDK types come from the `@camunda8/cli` dev dependency, which must be pinned
// to the plugin's declared minimum c8ctl so the type check matches the SDK it runs with.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { MIN_C8CTL_FOR_FALCON } from './work/falcon-engine.mjs';

const pkg = JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf8'));

test('@camunda8/cli dev dependency is pinned exactly to c8ctl.minVersion', () => {
  const pin = pkg.devDependencies?.['@camunda8/cli'];
  assert.ok(pin, '@camunda8/cli must be a dev dependency (it supplies the SDK types)');
  assert.equal(pin, pkg.c8ctl.minVersion, 'bump @camunda8/cli and c8ctl.minVersion together');
  assert.equal(pin, MIN_C8CTL_FOR_FALCON);
});

test('no separately pinned SDK dev dependency', () => {
  assert.equal(pkg.devDependencies?.['@camunda8/orchestration-cluster-api'], undefined);
  assert.equal(pkg.dependencies?.['@camunda8/orchestration-cluster-api'], undefined);
});

test('the lockfile installs the pinned @camunda8/cli', () => {
  const lock = JSON.parse(readFileSync(new URL('./package-lock.json', import.meta.url), 'utf8'));
  assert.equal(lock.packages?.['node_modules/@camunda8/cli']?.version, pkg.c8ctl.minVersion);
});
