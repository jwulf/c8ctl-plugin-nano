import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, readFileSync, existsSync, rmSync, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runAgentJob } from './run-agent-job.mjs';

// #691: an abort (force-stop / lease loss) that lands while the image digest is being
// inspected must not launch the container at all.
test('runAgentJob: abort during image inspection never runs the container', { skip: process.platform === 'win32' }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-abort-'));
  const log = join(dir, 'calls.log');
  const ac = new AbortController();
  // Fake engine: records every call; `image inspect` aborts the job then answers.
  writeFileSync(join(dir, 'docker'), `#!/bin/sh\necho "$1 $2" >> "${log}"\nif [ "$1" = image ]; then echo '[{"RepoDigests":[]}]'; fi\n`);
  chmodSync(join(dir, 'docker'), 0o755);
  const oldPath = process.env.PATH;
  process.env.PATH = `${dir}:${oldPath}`;
  try {
    const p = runAgentJob({ name: 'w', command: 'true' }, { jobKey: '1', variables: {} },
      { sandbox: 'docker', image: 'img:1', runId: 'r1', abortSignal: ac.signal, timeoutMs: 10_000 });
    ac.abort();
    const r = await p;
    assert.equal(r.aborted, true);
    const calls = existsSync(log) ? readFileSync(log, 'utf8') : '';
    assert.ok(!/^run /m.test(calls), `container must not run: ${calls}`);
  } finally {
    process.env.PATH = oldPath;
    rmSync(dir, { recursive: true, force: true });
  }
});
