// One-shot and PTY capture executors for harness runs. Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { getLogger } from '../../lib/paths.mjs';
import { awaitKill, joinCapped, reflectAbort, killTreeFor, sampleWorkspaceCpu, trackProcessGroup } from '../liveness.mjs';
import { MAX_CAPTURE_BYTES, loadPtyModule, locateShellWrapperScript, unquoteShellWord } from '../harness-shell.mjs';
import { createIdleLivenessMonitor } from '../idle-liveness.mjs';

// Spawn a child, pipe `stdinData`, capture byte-capped stdout/stderr, enforce a
// timeout (invoking `onTimeout(child)` to tear the child down), and resolve to a
// uniform result. Used by both the host and container executors.
// Grace between the leader's exit and its pipes closing before escaped
// pipe holders are reaped (#560). NANO_EXIT_CLOSE_GRACE_MS overrides.
export function exitCloseGraceMs() {
  const n = Number(process.env.NANO_EXIT_CLOSE_GRACE_MS);
  return Number.isFinite(n) && n >= 0 ? n : 2000;
}

export function spawnCaptureOneShot({ command, args = [], shell = false, detached = false, cwd, env, stdinData, timeoutMs, idleTimeoutMs, recoveryWindowMs, onTimeout, stream = false, streamPrefix = '', onStreamOut, onStreamErr, relayTap = null, abortSignal = null, onSpawn = null }) {
  return new Promise((resolve) => {
    let child;
    const stdoutChunks = [];
    const stderrChunks = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let stdoutTruncated = false;
    let stderrTruncated = false;
    let settled = false;
    let timer = null;
    let idleMon = null;
    let onAbort = null;

    // Live "spy" tee (--stream): mirror the child's output line-by-line to a
    // caller-supplied emitter (the worker routes these through c8ctl's
    // output-mode-aware logger so streaming never corrupts a structured/JSON
    // output mode; falling back to a raw console write only when none is given).
    // Each complete line is tagged with the job prefix so interleaved jobs stay
    // legible. A per-stream buffer holds partial lines across chunk boundaries;
    // it is force-flushed once it exceeds STREAM_TEE_LINE_CAP so a newline-less
    // torrent (progress bars, binary output) can't grow it without bound.
    const STREAM_TEE_LINE_CAP = 64 * 1024;
    const makeTee = (emit) => {
      if (!stream) return null;
      const sink = emit || ((line) => process.stdout.write(`${line}\n`));
      let partial = '';
      const flush = (text, final) => {
        partial += text;
        let nl;
        while ((nl = partial.indexOf('\n')) !== -1) {
          sink(`${streamPrefix}${partial.slice(0, nl)}`);
          partial = partial.slice(nl + 1);
        }
        while (partial.length >= STREAM_TEE_LINE_CAP) {
          sink(`${streamPrefix}${partial.slice(0, STREAM_TEE_LINE_CAP)}`);
          partial = partial.slice(STREAM_TEE_LINE_CAP);
        }
        if (final && partial) { sink(`${streamPrefix}${partial}`); partial = ''; }
      };
      return flush;
    };
    const teeOut = makeTee(onStreamOut);
    const teeErr = makeTee(onStreamErr || onStreamOut);

    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (idleMon) idleMon.stop();
      if (onAbort && abortSignal) { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } onAbort = null; }
      if (teeOut) teeOut('', true);
      if (teeErr) teeErr('', true);
      // #407/#560: await the harness's termination (killTree's promise) so a caller
      // never acts on the workspace while the SIGTERM'd harness still runs.
      Promise.resolve(reaping || awaitKill(child)).catch(() => {}).then(() => resolve(reflectAbort(result, abortSignal)));
    };
    let reaping = null;
    const reap = () => { try { if (onTimeout) reaping = onTimeout(child) || null; } catch { /* best effort */ } };

    try {
      child = spawn(command, args, { shell, detached, cwd, stdio: ['pipe', 'pipe', 'pipe'], env });
      trackProcessGroup(child, { detached: !!detached });
    } catch (err) {
      finish({ ok: false, exitCode: null, stdout: '', stderr: '', error: err.message, truncated: false, stderrTruncated: false });
      return;
    }
    if (onSpawn) { try { onSpawn(child.pid); } catch { /* best effort */ } }

    // #202: a `stop --force`/abort aborts this signal — kill the harness process
    // group (via the same onTimeout kill that the hard-cap/idle paths use) and
    // settle as aborted so the worker fails/yields the job for immediate retry
    // instead of letting the detached child outlive the interrupt (orphaned to
    // init) and the lock lapse.
    if (abortSignal) {
      if (abortSignal.aborted) {
        reap();
        finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: 'aborted', aborted: true, truncated: stdoutTruncated, stderrTruncated });
        return;
      }
      onAbort = () => {
        reap();
        finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: 'aborted', aborted: true, truncated: stdoutTruncated, stderrTruncated });
      };
      abortSignal.addEventListener('abort', onAbort);
    }

    timer = timeoutMs && timeoutMs > 0
      ? setTimeout(() => {
          reap();
          finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: `timed out after ${timeoutMs}ms`, timedOut: true, truncated: stdoutTruncated, stderrTruncated });
        }, timeoutMs)
      : null;

    // Idle-liveness kill: if the child emits no stdout/stderr for `idleTimeoutMs`
    // AND its process subtree is quiescent (no live descendant, or descendants
    // burning no CPU across the window), treat it as wedged and kill the tree.
    // This is the liveness signal the worker's lock-extender relies on — a silent
    // hang stops producing output, we kill it here, `runAgentJob` resolves, and
    // the worker fails the job (retryable) so the broker reclaims it. Distinct
    // from the absolute `timeoutMs` hard cap: this fires on *silence without
    // progress*, not total runtime. A long, QUIET subprocess that keeps a
    // descendant doing work (advancing subtree CPU) is deferred, not killed
    // (#130). Re-armed on every chunk.
    idleMon = createIdleLivenessMonitor({
      getPid: () => child?.pid,
      idleTimeoutMs,
      recoveryWindowMs,
      isSettled: () => settled,
      logger: getLogger(),
      // #313: count CPU burned by any process whose cwd is inside the agent's
      // workspace (a shared sccache daemon lives outside the agent's tree), so
      // a silent compile holds off the idle-kill.
      extraSamplers: cwd ? [() => sampleWorkspaceCpu(cwd, { excludePids: [child?.pid] })] : null,
      onIdleKill: () => {
        reap();
        finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: `no output and no subtree progress for >= ${idleTimeoutMs}ms (idle)`, timedOut: true, idle: true, truncated: stdoutTruncated, stderrTruncated });
      },
    });
    const armIdle = () => idleMon.arm();
    armIdle();

    child.stdout.on('data', (d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(d);
      if (teeOut) teeOut(buf.toString('utf8'), false);
      if (relayTap && typeof relayTap.onData === 'function') relayTap.onData(buf);
      const remaining = MAX_CAPTURE_BYTES - stdoutBytes;
      if (remaining <= 0) { stdoutTruncated = true; return; }
      if (buf.length > remaining) { stdoutChunks.push(buf.subarray(0, remaining)); stdoutBytes = MAX_CAPTURE_BYTES; stdoutTruncated = true; }
      else { stdoutChunks.push(buf); stdoutBytes += buf.length; }
    });
    child.stderr.on('data', (d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(d);
      if (teeErr) teeErr(buf.toString('utf8'), false);
      if (relayTap && typeof relayTap.onData === 'function') relayTap.onData(buf);
      const remaining = MAX_CAPTURE_BYTES - stderrBytes;
      if (remaining <= 0) { stderrTruncated = true; return; }
      if (buf.length > remaining) { stderrChunks.push(buf.subarray(0, remaining)); stderrBytes = MAX_CAPTURE_BYTES; stderrTruncated = true; }
      else { stderrChunks.push(buf); stderrBytes += buf.length; }
    });

    child.on('error', (err) => {
      finish({ ok: false, exitCode: null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), error: err.message, truncated: stdoutTruncated, stderrTruncated });
    });
    // #560: an escaped descendant that inherited stdout/stderr holds the pipes
    // open, so 'close' never fires after the leader exits. Bound that wait from
    // the leader's own 'exit': after a short grace, reap the group, drop the
    // pipes and settle with the leader's real exit status.
    let exitTimer = null;
    child.on('exit', (code, signal) => {
      if (settled) return;
      exitTimer = setTimeout(() => {
        if (settled) return;
        reap();
        try { child.stdout.destroy(); } catch { /* best effort */ }
        try { child.stderr.destroy(); } catch { /* best effort */ }
        finish({ ok: code === 0, exitCode: code, signal: signal ?? null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), truncated: stdoutTruncated, stderrTruncated, leftoverPipeHolders: true });
      }, exitCloseGraceMs());
      exitTimer.unref?.();
    });
    child.on('close', (code, signal) => {
      if (exitTimer) { clearTimeout(exitTimer); exitTimer = null; }
      finish({ ok: code === 0, exitCode: code, signal: signal ?? null, stdout: joinCapped(stdoutChunks), stderr: joinCapped(stderrChunks), truncated: stdoutTruncated, stderrTruncated });
    });

    child.stdin.on('error', () => {});
    // C3 (#42): pipe mode is one-shot — the job is written to stdin which is then
    // closed (below), so there is no open channel to feed later steer-in frames
    // into. We therefore do NOT attach steer-in here: steer-in requires a PTY
    // (see spawnCapturePty), where stdin stays open for the life of the child.
    // Pipe-mode roles still stream their output on the relay lane via the tee.
    try {
      if (stdinData != null) child.stdin.write(stdinData);
      child.stdin.end();
    } catch { /* 'error' handler resolves on failure */ }
  });
}


/**
 * Whether a real PTY can be allocated on this host: node-pty is installed AND we
 * are on a POSIX platform (the PTY path spawns `sh -c <commandLine>`, mirroring
 * the container executor; Windows conpty is out of scope for this slice).
 */

// Spawn the harness on a PTY, capture byte-capped output for the job result,
// tee every chunk to the relay tap (framed + jobKey-tagged by the caller), and
// feed steer-in bytes back into the PTY. Same result contract as
// spawnCaptureOneShot. A PTY merges stdout+stderr into one stream, so stderr is
// always '' here; that is expected for a live terminal. `ptyFactory` is
// injectable for tests (defaults to node-pty).
export function spawnCapturePty({ command, args = [], cwd, env, stdinData, timeoutMs, idleTimeoutMs, recoveryWindowMs, cols = 120, rows = 30, ptyFactory, relayTap = null, stream = false, streamPrefix = '', onStreamOut, abortSignal = null, onSpawn = null }) {
  return new Promise((resolve) => {
    const factory = ptyFactory || loadPtyModule();
    if (!factory || typeof factory.spawn !== 'function') {
      resolve({ ok: false, exitCode: null, stdout: '', stderr: '', error: 'node-pty is not available; cannot allocate a PTY (install node-pty or use terminal: pipe)', truncated: false, stderrTruncated: false });
      return;
    }

    const chunks = [];
    let bytes = 0;
    let truncated = false;
    let settled = false;
    let timer = null;
    let idleMon = null;
    let detachSteer = null;
    let term;
    let onAbort = null;

    // Live "spy" tee (--stream), line-buffered, mirroring spawnCaptureOneShot.
    const STREAM_TEE_LINE_CAP = 64 * 1024;
    let teePartial = '';
    const teeSink = stream ? (onStreamOut || ((line) => process.stdout.write(`${line}\n`))) : null;
    const tee = (text, final) => {
      if (!teeSink) return;
      teePartial += text;
      let nl;
      while ((nl = teePartial.indexOf('\n')) !== -1) {
        teeSink(`${streamPrefix}${teePartial.slice(0, nl)}`);
        teePartial = teePartial.slice(nl + 1);
      }
      while (teePartial.length >= STREAM_TEE_LINE_CAP) {
        teeSink(`${streamPrefix}${teePartial.slice(0, STREAM_TEE_LINE_CAP)}`);
        teePartial = teePartial.slice(STREAM_TEE_LINE_CAP);
      }
      if (final && teePartial) { teeSink(`${streamPrefix}${teePartial}`); teePartial = ''; }
    };

    // node-pty forkpty()s the child into a session of its own (setsid), so its pid
    // is also its process-group id. Killing only the leader would leave any
    // grandchild alive, so signal the whole group (issue #393).
    const killGroup = () => {
      const pid = term?.pid;
      if (process.platform === 'win32' || typeof pid !== 'number' || pid <= 1) return;
      try { process.kill(-pid, 'SIGKILL'); } catch { /* group already gone */ }
    };
    let stopping = false;
    let groupHandle = null;
    // Abort/timeout/idle shut the group down gracefully via killTree (SIGTERM ->
    // NANO_KILL_GRACE_MS -> SIGKILL, #407), awaited before the run settles so the
    // workspace is never reaped while the harness is inside its grace period.
    const stopThen = (result) => {
      if (settled || stopping) return;
      stopping = true;
      // killTree signals the whole group; no term.kill() here, its SIGHUP would
      // end the leader before its SIGTERM cleanup could run.
      const done = groupHandle ? killTreeFor(groupHandle, abortSignal) : (() => { try { term?.kill(); } catch { /* gone */ } return Promise.resolve(); })();
      // Output captured during the grace period (cleanup diagnostics, a final result
      // sentinel) must reach the result, so refresh the snapshot once shutdown settles.
      const settle = () => finish(reflectAbort({ ...result, stdout: joinCapped(chunks), truncated }, abortSignal));
      done.then(settle, settle);
    };

    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (idleMon) idleMon.stop();
      if (detachSteer) { try { detachSteer(); } catch { /* best effort */ } detachSteer = null; }
      if (onAbort && abortSignal) { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } onAbort = null; }
      if (teeSink) tee('', true);
      resolve(result);
    };

    try {
      term = factory.spawn(command, args, { name: 'xterm-256color', cols, rows, cwd, env });
    } catch (err) {
      finish({ ok: false, exitCode: null, stdout: '', stderr: '', error: `pty spawn failed: ${err?.message || err}`, truncated: false, stderrTruncated: false });
      return;
    }
    if (onSpawn) { try { onSpawn(term?.pid); } catch { /* best effort */ } }
    // Register the PTY session's group so worker exit kills it too. The handle
    // mimics the ChildProcess surface trackProcessGroup/killTree rely on.
    const exitListeners = [];
    groupHandle = {
      pid: term?.pid,
      exitCode: null,
      signalCode: null,
      kill: (sig) => { if (sig === 'SIGKILL') killGroup(); else { try { term?.kill(); } catch { /* gone */ } } },
      once: (ev, fn) => { if (ev === 'exit') exitListeners.push(fn); },
      removeListener: (ev, fn) => { const i = exitListeners.indexOf(fn); if (ev === 'exit' && i !== -1) exitListeners.splice(i, 1); },
    };
    trackProcessGroup(groupHandle);

    // Register the exit handler BEFORE any early return (e.g. a pre-aborted
    // signal) so the tracker always observes the leader's exit and never keeps a
    // stale pgid that a later worker exit could SIGKILL after pid reuse.
    term.onExit(({ exitCode, signal }) => {
      // The leader is gone; reap any descendant left in its process group, unless
      // a graceful shutdown is in progress (killTree owns the escalation then).
      if (!stopping) killGroup();
      groupHandle.exitCode = typeof exitCode === 'number' ? exitCode : 0;
      if (signal) groupHandle.signalCode = signal;
      for (const fn of exitListeners.splice(0)) { try { fn(); } catch { /* best effort */ } }
      if (stopping) return; // stopThen settles with the abort/timeout/idle result
      finish({ ok: exitCode === 0, exitCode: typeof exitCode === 'number' ? exitCode : null, signal: signal || null, stdout: joinCapped(chunks), stderr: '', truncated, stderrTruncated: false });
    });

    // #202: abort (stop --force) kills the PTY and settles as aborted so the job
    // is failed/yielded for immediate retry rather than left to lock-lapse.
    if (abortSignal) {
      const abortNow = () => {
        stopThen({ ok: false, exitCode: null, stdout: joinCapped(chunks), stderr: '', error: 'aborted', aborted: true, truncated, stderrTruncated: false });
      };
      if (abortSignal.aborted) { abortNow(); return; }
      onAbort = abortNow;
      abortSignal.addEventListener('abort', onAbort);
    }

    timer = timeoutMs && timeoutMs > 0
      ? setTimeout(() => {
          stopThen({ ok: false, exitCode: null, stdout: joinCapped(chunks), stderr: '', error: `timed out after ${timeoutMs}ms`, timedOut: true, truncated, stderrTruncated: false });
        }, timeoutMs)
      : null;

    const armIdle = () => idleMon.arm();
    idleMon = createIdleLivenessMonitor({
      getPid: () => term?.pid,
      idleTimeoutMs,
      recoveryWindowMs,
      isSettled: () => settled,
      logger: getLogger(),
      // #313: count CPU burned by any process whose cwd is inside the agent's
      // workspace (a shared sccache daemon lives outside the agent's tree), so
      // a silent compile holds off the idle-kill.
      extraSamplers: cwd ? [() => sampleWorkspaceCpu(cwd, { excludePids: [term?.pid] })] : null,
      onIdleKill: () => {
        stopThen({ ok: false, exitCode: null, stdout: joinCapped(chunks), stderr: '', error: `no output and no subtree progress for >= ${idleTimeoutMs}ms (idle)`, timedOut: true, idle: true, truncated, stderrTruncated: false });
      },
    });
    armIdle();

    term.onData((d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(String(d), 'utf8');
      if (teeSink) tee(buf.toString('utf8'), false);
      if (relayTap && typeof relayTap.onData === 'function') relayTap.onData(buf);
      const remaining = MAX_CAPTURE_BYTES - bytes;
      if (remaining <= 0) { truncated = true; return; }
      if (buf.length > remaining) { chunks.push(buf.subarray(0, remaining)); bytes = MAX_CAPTURE_BYTES; truncated = true; }
      else { chunks.push(buf); bytes += buf.length; }
    });

    // Steer-in: write cockpit bytes straight into the PTY so an operator can
    // drive the running agent.
    if (relayTap && typeof relayTap.attachSteer === 'function') {
      detachSteer = relayTap.attachSteer((data) => {
        try { term.write(typeof data === 'string' ? data : Buffer.from(data).toString('utf8')); } catch { /* term gone */ }
      });
    }

    // Deliver the task envelope on the PTY, then an EOT (Ctrl-D) so a harness
    // that reads its payload from stdin sees an end-of-input, while the PTY
    // itself stays open for interactive steer-in.
    try {
      if (stdinData != null) term.write(String(stdinData));
      term.write('\x04');
    } catch { /* onExit resolves on failure */ }
  });
}

export function shellWrappedScript(commandLine) {
  const loc = locateShellWrapperScript(commandLine);
  return loc ? unquoteShellWord(loc.tokens[loc.scriptIndex]) : null;
}
