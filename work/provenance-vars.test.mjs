import { test } from 'node:test';
import assert from 'node:assert/strict';
import { digestFromRef, imageDigestVar, resolvedToolchainVar } from './provenance-vars.mjs';

const D = 'sha256:' + 'a'.repeat(64);

test('resolvedToolchainVar lists present/installed labels, else null', () => {
  assert.equal(resolvedToolchainVar([]), null);
  assert.equal(resolvedToolchainVar(undefined), null);
  assert.equal(resolvedToolchainVar([{ label: 'rust 1.80.0', status: 'installed' }, { label: 'go 1.22', status: 'present' }, { label: 'zig', status: 'failed' }]), 'rust 1.80.0, go 1.22');
  assert.equal(resolvedToolchainVar([{ label: 'x', status: 'invalid' }]), null);
});

test('digestFromRef', () => {
  assert.equal(digestFromRef(`ghcr.io/o/i@${D}`), `ghcr.io/o/i@${D}`);
  assert.equal(digestFromRef('ghcr.io/o/i:latest'), null);
});

test('imageDigestVar: null for host jobs, pinned ref without inspect, inspect otherwise', async () => {
  const boom = () => { throw new Error('must not exec'); };
  assert.equal(await imageDigestVar('img', 'none', { exec: boom }), null);
  assert.equal(await imageDigestVar(`img@${D}`, 'docker', { exec: boom }), `img@${D}`);
  const ok = (cmd, args, opts, cb) => { assert.equal(cmd, 'podman'); cb(null, JSON.stringify([`docker.io/library/img@${D}`])); };
  assert.equal(await imageDigestVar('img:1', 'podman', { exec: ok }), `docker.io/library/img@${D}`);
  assert.equal(await imageDigestVar('img:1', 'docker', { exec: (c, a, o, cb) => cb(new Error('no')) }), null);
  assert.equal(await imageDigestVar('img:1', 'docker', { exec: (c, a, o, cb) => cb(null, '[]') }), null);
});

test('imageDigestVar: inspects against the given launch env (same daemon as the run)', async () => {
  let seen;
  const exec = (c, a, o, cb) => { seen = o.env; cb(null, '[]'); };
  await imageDigestVar('img:1', 'docker', { exec, env: { DOCKER_HOST: 'unix:///x.sock' } });
  assert.equal(seen.DOCKER_HOST, 'unix:///x.sock');
});
