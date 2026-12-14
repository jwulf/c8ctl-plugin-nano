#!/usr/bin/env node
// Issue #320: `node "$NANO_FENCE_CHECK"` — exit 0 held, 1 lost (fence written),
// 75 unknown (retry). See nano-fence.mjs.
//
// Issue #530: this script is COPIED into each job's run directory (the sandbox
// can't read the plugin dir, and the plugin may be upgraded on disk under a
// running worker), so it must stay SELF-CONTAINED: Node built-ins only, no
// imports from sibling plugin files. It mirrors runFenceCheck in nano-fence.mjs.
import { connect } from 'node:net';
import { openSync, readSync, fstatSync, closeSync, writeFileSync, constants as fsc } from 'node:fs';

const HELD = 0, LOST = 1, UNKNOWN = 75;
const env = process.env;

function readFence(path) {
  if (!path) return null;
  let fd;
  try {
    fd = openSync(path, fsc.O_RDONLY | (fsc.O_NONBLOCK ?? 0) | (fsc.O_NOFOLLOW ?? 0));
  } catch (err) {
    if (err && (err.code === 'ENOENT' || err.code === 'ENOTDIR')) return null;
    return 'lease-lost: fence-invalid';
  }
  try {
    if (!fstatSync(fd).isFile()) return 'lease-lost: fence-invalid';
    const buf = Buffer.alloc(4096);
    const n = readSync(fd, buf, 0, 4096, 0);
    return buf.subarray(0, n).toString('utf8').split('\n')[0].trim() || 'lease-lost';
  } catch {
    return 'lease-lost: fence-invalid';
  } finally {
    try { closeSync(fd); } catch { /* ignore */ }
  }
}

function writeFence(path, reason) {
  if (!path) return;
  try { writeFileSync(path, `${String(reason || 'lease-lost').split('\n')[0]}\n`, { flag: 'wx' }); } catch { /* ignore */ }
}

function check() {
  const fencePath = env.NANO_FENCE;
  const pre = readFence(fencePath);
  if (pre) return Promise.resolve({ code: LOST, message: pre });
  const socketPath = env.NANO_FENCE_SOCKET;
  const token = env.NANO_FENCE_TOKEN;
  if (!socketPath || !token) {
    return Promise.resolve({ code: UNKNOWN, message: 'no fence-check socket (NANO_FENCE_SOCKET/NANO_FENCE_TOKEN unset) — only $NANO_FENCE is available' });
  }
  return new Promise((resolve) => {
    let done = false;
    let buf = '';
    const finish = (r) => {
      if (done) return;
      if (r.code !== LOST) {
        const post = readFence(fencePath);
        if (post) r = { code: LOST, message: post };
      }
      done = true; clearTimeout(timer); try { sock.destroy(); } catch { /* ignore */ } resolve(r);
    };
    const sock = connect(socketPath);
    const timer = setTimeout(() => finish({ code: UNKNOWN, message: 'fence-check timed out' }), 30_000);
    sock.setEncoding('utf8');
    sock.on('connect', () => sock.write(`${JSON.stringify({ op: 'fence-check', token })}\n`));
    sock.on('data', (c) => { buf += c; });
    sock.on('error', (err) => finish({ code: UNKNOWN, message: `worker unreachable: ${err.message}` }));
    sock.on('close', () => {
      let res = null;
      try { res = JSON.parse(buf.trim()); } catch { /* fallthrough */ }
      if (res?.state === 'held') return finish({ code: HELD, message: 'held' });
      if (res?.state === 'lost') {
        writeFence(fencePath, res.reason || 'lease-lost');
        return finish({ code: LOST, message: res.reason || 'lease-lost' });
      }
      return finish({ code: UNKNOWN, message: res?.error || 'no answer from worker' });
    });
  });
}

const { code, message } = await check();
(code === HELD ? process.stdout : process.stderr).write(`${message}\n`);
process.exit(code);
