// A gate for the Falcon (WebSocket) connection between a worker and a real engine (issue #849): it keeps back a job the
// engine has pushed until the worker has revoked its credit or closed the socket. The two then always cross on the wire.

/**
 * Decodes the frames of ONE direction of a WebSocket connection, however TCP splits them; the HTTP handshake before them
 * is skipped, and a connection that is not upgraded has no frames. Gives `{ op, json }`, `json` null when it is not JSON.
 */
export function frameDecoder() {
  let buf = Buffer.alloc(0);
  let upgraded = null; // not known until the handshake is complete
  return (chunk) => {
    const frames = [];
    if (upgraded === false) return frames;
    buf = Buffer.concat([buf, chunk]);
    if (upgraded === null) {
      const end = buf.indexOf('\r\n\r\n');
      if (end < 0) return frames;
      upgraded = /^upgrade: *websocket/im.test(buf.toString('latin1', 0, end));
      buf = buf.subarray(end + 4);
      if (!upgraded) return frames;
    }
    while (buf.length >= 2) {
      const short = buf[1] & 0x7f;
      const masked = (buf[1] & 0x80) !== 0;
      const maskAt = short === 126 ? 4 : short === 127 ? 10 : 2;
      const start = maskAt + (masked ? 4 : 0);
      if (buf.length < start) break;
      const length = short === 126 ? buf.readUInt16BE(2) : short === 127 ? Number(buf.readBigUInt64BE(2)) : short;
      if (buf.length < start + length) break;
      const data = Buffer.from(buf.subarray(start, start + length));
      if (masked) for (let i = 0; i < length; i++) data[i] ^= buf[maskAt + (i % 4)];
      let json = null;
      try { json = JSON.parse(data.toString()); } catch { /* a control frame */ }
      frames.push({ op: buf[0] & 0x0f, json });
      buf = buf.subarray(start + length);
    }
    return frames;
  };
}

const CLOSE = 8;

/** The gate of one worker. `wire` connects its sockets to the engine; everything passes until `hold`. */
export function falconGate() {
  let held = null; // { type, job, release: [], pushed }
  return {
    /**
     * Keep back what the engine sends over Falcon from now on, until the worker revokes its credit for `type` or closes
     * the socket while a job of that type is kept back. Resolves with the job once the engine has pushed it.
     */
    hold: (type) => new Promise((pushed) => { held = { type, job: null, release: [], pushed }; }),
    /** Whether something is still kept back: the worker has neither revoked nor closed. */
    get holding() { return held !== null; },
    wire(worker, engine) {
      const sent = frameDecoder();
      const received = frameDecoder();
      let falcon = false;
      worker.on('data', (chunk) => {
        engine.write(chunk);
        for (const { op, json } of sent(chunk)) {
          falcon = true;
          const revoked = json?.type === 'subscribe' && json.jobType === held?.type && json.jobCredits === 0;
          if (!held?.job || !(revoked || op === CLOSE)) continue;
          const { release } = held;
          held = null;
          for (const send of release) send();
        }
      });
      engine.on('data', (chunk) => {
        const frames = received(chunk);
        if (!held || !falcon) { worker.write(chunk); return; }
        held.release.push(() => worker.write(chunk));
        const job = frames.find(({ json }) => json?.type === 'job' && json.job?.type === held.type)?.json.job;
        if (job) { held.job = job; held.pushed(job); }
      });
    },
  };
}
