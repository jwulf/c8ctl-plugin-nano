// #407: an abort that lands while finish() waits for the harness to shut down
// (awaitKill) must still settle the capture as aborted.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnCaptureOneShot } from './pipe.mjs';
import { killTree } from '../liveness.mjs';

test('abort during awaitKill settles as aborted', { skip: process.platform === 'win32' }, async () => {
  const ac = new AbortController();
  const result = await spawnCaptureOneShot({
    command: process.execPath,
    args: ['-e', "process.on('SIGTERM', () => setTimeout(() => process.exit(0), 300)); setInterval(() => {}, 1000)"],
    detached: true,
    stdinData: '',
    timeoutMs: 300,
    abortSignal: ac.signal,
    onTimeout: (child) => { killTree(child, { graceMs: 5000 }); setTimeout(() => ac.abort(), 50); },
  });
  assert.equal(result.aborted, true);
  assert.equal(result.ok, false);
  assert.equal(result.error, 'aborted');
});
