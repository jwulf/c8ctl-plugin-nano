// The `work` command's live-terminal relay seam (ADR 0056 — slice C3,
// jwulf/c8ctl-plugin-nano#42).
//
// This module streams a running agent harness's terminal on the agentic
// channel's RELAY lane, tagged with the originating `jobKey`, and accepts
// steer-in: bytes an operator's cockpit sends back on the same relay stream are
// written into the harness's PTY so the run can be steered live.
//
// It BUILDS ON C2's merged channel seam (`work-channel.mjs`): the single
// connected + authenticated channel client is instantiated once in `workAgent`,
// and this slice consumes the accessors on that holder — it does NOT open,
// authenticate, or re-instantiate the channel:
//
//   - {@link createRelaySession} publishes framed terminal output through
//     `channel.relayLane().relay(stream, chunk)` (C2's bulk-lane sink), and
//     subscribes to inbound relay frames via `channel.client.onFrame` for
//     steer-in.
//
// Everything on the wire (the `relay` message family + its `{ stream, offset,
// chunk }` payload) is CONSUMED through C2's client — nothing is re-declared
// here. PTY allocation itself is a local concern (see `openTerminal` /
// `spawnCapturePty` in the plugin); this module is transport-agnostic and takes
// a duck-typed terminal handle, so it is unit-testable with a fake terminal and
// a fake channel.

import { transcript as agenticTranscript, composeStreamId } from './agentic.mjs';

/** Prefix for a per-job relay stream name. One stream carries a job's terminal. */
export const RELAY_STREAM_PREFIX = 'job:';

/**
 * The canonical relay stream name for a job. Both the worker's produced output
 * frames and the cockpit's steer-in frames ride this one stream, so the two
 * ends agree on routing from the `jobKey` alone (the `jobKey` is available from
 * `activateJobs` when the job is activated). Direction distinguishes them: the
 * worker PRODUCES output frames on it and READS inbound frames on it as steer.
 *
 * @param {string|number} jobKey
 * @returns {string}
 */
export function relayStreamName(jobKey) {
  return `${RELAY_STREAM_PREFIX}${String(jobKey)}`;
}

/**
 * The initial produce frame emitted on a relay stream the instant a session is
 * created: a canonical `@nanobpm/agentic` lifecycle "open" transcript event.
 *
 * It carries no agent output — its sole job is to OPEN the `job:<jobKey>` stream
 * immediately so the app's correlation registry links this worker→jobKey on
 * session creation, INDEPENDENT of whether the agent later emits any transcript
 * bytes. Without it, a quiet ACP agent (one that emits no mappable
 * `session/update`) never produces a `job:` frame, so the app never correlates
 * the job — it renders "—" in the cockpit with no drill-in, even though the job
 * ran and completed (regression since #128 coupled correlation to transcript
 * bytes). Newline-framed to match the transcript-chunk framing the ACP relay
 * path uses, and derived through `encodeTranscriptEvent` (never hand-rolled) so
 * the wire marker stays single-sourced in `@nanobpm/agentic`.
 */
export const RELAY_OPEN_CHUNK = `${agenticTranscript.encodeTranscriptEvent({
  kind: 'lifecycle',
  phase: 'open',
})}\n`;

/**
 * The final produce frame emitted on a relay stream the instant a session is
 * closed: the closing twin of {@link RELAY_OPEN_CHUNK} — a canonical
 * `@nanobpm/agentic` lifecycle "close" transcript event.
 *
 * It carries no agent output — its sole job is to CLOSE the `job:<jobKey>`
 * stream so the app can flush the durable transcript deterministically at job
 * completion (nanobpm/nano-workforce#710), instead of relying only on the
 * supersede/disconnect fallback (which can abandon the tail frames). Without it,
 * a completed job's live-terminal transcript is truncated at the tail. Emitted
 * from {@link RelaySession.close} before the outbound buffer is drained, so the
 * close marker itself rides the same buffered, QoS-ordered relay lane as the
 * agent's output (and survives a brief hub outage via C4's ring where possible).
 * Newline-framed to match `RELAY_OPEN_CHUNK`, and derived through
 * `encodeTranscriptEvent` (never hand-rolled) so the wire marker stays
 * single-sourced in `@nanobpm/agentic`.
 */
export const RELAY_CLOSE_CHUNK = `${agenticTranscript.encodeTranscriptEvent({
  kind: 'lifecycle',
  phase: 'close',
})}\n`;

/** Default bound on the outbound-buffer drain at session close (ms). A hub
 * outage must never wedge job completion, so the drain is always bounded: on
 * timeout the caller completes anyway and the app's supersede/disconnect
 * fallback still eventually flushes whatever arrived. */
export const DEFAULT_DRAIN_TIMEOUT_MS = 2_000;
/** Default poll cadence while awaiting `channel.buffered() → 0` (ms). */
export const DEFAULT_DRAIN_POLL_MS = 25;

/**
 * Resolve a role's terminal mode — whether the agent harness for this role gets
 * a full PTY or a plain pipe. Honors the vocab's per-role opt-in: a role may set
 * `terminal: 'pty' | 'pipe'` (preferred) or the boolean shorthand `pty: true`.
 * Defaults to `'pipe'` — a pipe is the safe, non-interactive default; a PTY is
 * opt-in per role because it changes the harness's I/O semantics (a TTY, line
 * discipline, echo).
 *
 * The lookup is deliberately structural so it works whether it is fed a vocab
 * `VocabRole` (forward-compatible: the schema tolerates extra fields) or this
 * repo's local role notion (a hire profile).
 *
 * @param {{ terminal?: unknown, pty?: unknown } | null | undefined} role
 * @returns {'pty' | 'pipe'}
 */
export function roleTerminalMode(role) {
  if (role && typeof role === 'object') {
    const t = role.terminal;
    if (typeof t === 'string') {
      const norm = t.trim().toLowerCase();
      if (norm === 'pty') return 'pty';
      if (norm === 'pipe') return 'pipe';
    }
    if (role.pty === true) return 'pty';
  }
  return 'pipe';
}

/**
 * Narrow an inbound channel {@link Frame} to the steer-in chunk destined for a
 * given relay stream, or `null` when it is not one. Consumes the shared `relay`
 * family payload (`{ stream, offset, chunk }`) — never re-declares it.
 *
 * @param {{ family?: unknown, payload?: unknown } | null | undefined} frame
 * @param {string} stream the relay stream this session listens on
 * @returns {string | null} the steer bytes (as the payload's `chunk` string), or null
 */
export function parseInboundRelayChunk(frame, stream) {
  if (!frame || frame.family !== 'relay') return null;
  const payload = frame.payload;
  if (!payload || typeof payload !== 'object') return null;
  if (payload.stream !== stream) return null;
  const chunk = payload.chunk;
  return typeof chunk === 'string' ? chunk : null;
}

/**
 * @typedef {object} RelaySession
 * @property {string} stream the relay stream name (derived from the jobKey)
 * @property {(chunk: string|Uint8Array) => void} relay publish one framed, jobKey-tagged output chunk on the relay lane
 * @property {(write: (chunk: string) => void) => (() => void)} attachSteer wire inbound steer bytes for this stream to `write`; returns a detach fn
 * @property {(reason?: string) => Promise<{ closeEmitted: boolean, drained: boolean, timedOut: boolean, updates?: number, bytes?: number, reason?: string }>} close emit the `phase:close` lifecycle event, detach any steer subscription, then drain the outbound buffer (bounded). The channel-backed session ({@link createRelaySession}) IGNORES `reason`, logs no reason/totals, and resolves only `{ closeEmitted, drained, timedOut }`. The host-connection session ({@link createHostRelaySession}) accepts `reason` (normal / job-killed / error), logs it with the update/byte totals (#229), and additionally resolves with the observability totals `updates`, `bytes`, and the resolved `reason`.
 */

/**
 * Create the live-terminal relay session for one job. Ties C2's connected
 * channel to a single job's terminal:
 *
 *   - {@link RelaySession.relay} frames each stdout/PTY chunk and streams it on
 *     the relay lane tagged with this job's `jobKey` (the stream name), through
 *     C2's `channel.relayLane()` sink — so it rides the shared, buffered,
 *     QoS-ordered outbound path (and survives a hub outage via C4's ring).
 *   - {@link RelaySession.attachSteer} subscribes to inbound relay frames on the
 *     same stream (via C2's `channel.client.onFrame`) and hands their bytes to a
 *     writer that feeds the harness's PTY — the operator's steer-in.
 *
 * @param {object} opts
 * @param {import('./work-channel.mjs').WorkChannel} opts.channel the C2 channel holder (NOT re-instantiated)
 * @param {string|number} opts.jobKey the activated job's key; tags every frame and names the stream
 * @param {{ warn?: Function, debug?: Function }} [opts.logger]
 * @param {number} [opts.drainTimeoutMs] bound on the close-time outbound-buffer drain (ms); a hub outage must never wedge completion
 * @param {number} [opts.drainPollMs] poll cadence while awaiting `channel.buffered() → 0` (ms)
 * @param {(ms: number) => Promise<void>} [opts.sleep] injectable delay (tests); defaults to a `setTimeout` promise
 * @param {() => number} [opts.now] injectable clock (tests); defaults to `Date.now`
 * @returns {RelaySession}
 */
export function createRelaySession({
  channel,
  jobKey,
  logger,
  drainTimeoutMs = DEFAULT_DRAIN_TIMEOUT_MS,
  drainPollMs = DEFAULT_DRAIN_POLL_MS,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  now = () => Date.now(),
} = {}) {
  if (!channel || typeof channel.relayLane !== 'function') {
    throw new Error('createRelaySession requires a WorkChannel with a relayLane() accessor');
  }
  if (jobKey === undefined || jobKey === null || String(jobKey) === '') {
    throw new Error('createRelaySession requires a jobKey');
  }
  const stream = relayStreamName(jobKey);
  const log = logger || {};
  // Bind the sink once. C2's relayLane() delegates to the single connected
  // client, so relay frames coalesce onto the one buffered outbound ring.
  const sink = channel.relayLane();

  const relay = (chunk) => {
    if (chunk == null) return;
    const text = typeof chunk === 'string'
      ? chunk
      : Buffer.isBuffer(chunk)
        ? chunk.toString('utf8')
        : Buffer.from(chunk).toString('utf8');
    if (text === '') return;
    try {
      sink.relay(stream, text);
    } catch (err) {
      try {
        log.warn?.(`relay produce failed for ${stream}: ${err?.message || err}`);
      } catch {
        /* never let a logging failure escape the relay path */
      }
    }
  };

  // Each attachSteer call owns its own subscription + detach fn; close() tears
  // down every one. Tracking them individually (rather than a single shared
  // handle) means a second attachSteer can't clobber an earlier subscription's
  // detach — every returned fn detaches exactly the subscription it created.
  const activeDetaches = new Set();
  const attachSteer = (write) => {
    if (typeof write !== 'function') return () => {};
    const client = channel.client;
    if (!client || typeof client.onFrame !== 'function') {
      // No inbound frame surface (e.g. a channel without a client) — steer is a
      // no-op rather than a crash; output relay still works.
      return () => {};
    }
    const detachFrame = client.onFrame((frame) => {
      const chunk = parseInboundRelayChunk(frame, stream);
      if (chunk === null) return;
      try {
        write(chunk);
      } catch (err) {
        try {
          log.warn?.(`steer-in write failed for ${stream}: ${err?.message || err}`);
        } catch {
          /* swallow */
        }
      }
    });
    let detached = false;
    const detach = () => {
      if (detached) return;
      detached = true;
      activeDetaches.delete(detach);
      try {
        detachFrame?.();
      } catch {
        /* swallow */
      }
    };
    activeDetaches.add(detach);
    return detach;
  };

  // The outbound-buffer drain: poll `channel.buffered()` down to zero, bounded
  // by drainTimeoutMs. A channel without a buffered() accessor (or one that
  // throws) is treated as already drained — the drain must never block or crash
  // completion. Returns whether the buffer emptied and whether we hit the bound.
  const drain = async () => {
    if (typeof channel.buffered !== 'function') return { drained: true, timedOut: false };
    const deadline = now() + Math.max(0, Number(drainTimeoutMs) || 0);
    for (;;) {
      let pending;
      try {
        pending = channel.buffered();
      } catch {
        return { drained: true, timedOut: false };
      }
      if (!(Number(pending) > 0)) return { drained: true, timedOut: false };
      if (now() >= deadline) {
        try {
          log.warn?.(`relay drain timed out for ${stream}: ${pending} frame(s) still buffered; completing anyway`);
        } catch {
          /* never let a logging failure escape the drain path */
        }
        return { drained: false, timedOut: true };
      }
      await sleep(Math.max(1, Number(drainPollMs) || 1));
    }
  };

  // close() is idempotent: a second call returns the same settled promise
  // without re-emitting the close marker or re-draining.
  let closed = false;
  let closedPromise = Promise.resolve({ closeEmitted: false, drained: true, timedOut: false });
  const close = () => {
    if (closed) return closedPromise;
    closed = true;
    // Emit the closing lifecycle twin of RELAY_OPEN_CHUNK FIRST, so the app can
    // flush the durable transcript deterministically at completion
    // (nanobpm/nano-workforce#710). Routed through the internal relay(), which
    // swallows sink errors, so emitting the close marker never fails the job. It
    // rides the same buffered relay lane as the agent's output, and is included
    // in the drain below.
    relay(RELAY_CLOSE_CHUNK);
    // Detach every steer subscription so none outlives the job.
    for (const detach of [...activeDetaches]) detach();
    // Then drain the outbound buffer — a bounded await until the agent's tail
    // bytes (and the close marker) are actually transmitted before the job
    // settles. The bound is essential: a hub outage must not wedge completion,
    // so on timeout we resolve anyway (the app's supersede/disconnect fallback
    // still eventually flushes what arrived).
    closedPromise = drain().then((res) => ({ closeEmitted: true, ...res }));
    return closedPromise;
  };

  // Open the stream the instant the session exists, so the app correlates
  // worker→jobKey immediately — independent of any later agent transcript bytes
  // (a quiet ACP agent emits none). Routed through the internal relay(), which
  // already swallows sink errors, so opening the stream never fails the job.
  relay(RELAY_OPEN_CHUNK);

  return { stream, relay, attachSteer, close };
}

/**
 * Create a per-job relay session backed by the single-owner supervisor's ONE
 * multiplexed host connection (issue #173) instead of a per-worker
 * {@link createWorkChannel} socket.
 *
 * It is shape-compatible with {@link createRelaySession} — `runAgentJob`
 * consumes the identical `{ relay, attachSteer, close }` contract — but every
 * frame rides the supervisor's connection keyed by explicit `instance`/`jobKey`:
 *
 *   - {@link RelaySession.relay} streams a terminal chunk over the connection's
 *     transcript lane via the injected `publish(text)` (the plugin wires it to
 *     `supervisor.transcript(instance, jobKey, bytes)`), so N agents' transcript
 *     streams multiplex over one socket without crossing.
 *   - {@link RelaySession.attachSteer} registers a per-instance inbound sink via
 *     the injected `subscribeSteer(onChunk) → unsubscribe` (the plugin wires it
 *     to `supervisor.steerRouter.register/unregister`), so cockpit → agent steer
 *     bytes fan back to exactly this job's PTY.
 *
 * Kept Effect-free and transport-agnostic (the plugin owns the Effect glue), so
 * it is unit-testable with plain fakes. Every wire op is best-effort: a publish
 * or steer failure is logged and swallowed, never crashing the worker — the
 * ownership registry (claim/release), not the transcript, is the source of truth.
 *
 * @param {object} opts
 * @param {string} opts.instance the owning worker instance (explicit on every frame)
 * @param {string|number} opts.jobKey the activated job's key
 * @param {(text: string) => void} opts.publish stream one transcript chunk over the host connection
 * @param {(onChunk: (chunk: string|Uint8Array) => void) => (() => void)} [opts.subscribeSteer]
 *   register a steer-in sink for this instance; returns an unsubscribe fn
 * @param {string|number} [opts.elementInstanceKey] correlation join key stamped on open/close logs (#229)
 * @param {string|number} [opts.processInstanceKey] correlation join key stamped on open/close logs (#229)
 * @param {string|number|(() => string|number)} [opts.agentInstanceKey] the AgentInstance key (or a lazy getter, since it is minted after the session opens) — joins the relay and engine channels (#229)
 * @param {{ warn?: Function, debug?: Function }} [opts.logger]
 * @returns {RelaySession}
 */
export function createHostRelaySession({ instance, jobKey, publish, subscribeSteer, logger, elementInstanceKey, processInstanceKey, agentInstanceKey } = {}) {
  if (instance === undefined || instance === null || String(instance) === '') {
    throw new Error('createHostRelaySession requires an instance');
  }
  if (jobKey === undefined || jobKey === null || String(jobKey) === '') {
    throw new Error('createHostRelaySession requires a jobKey');
  }
  if (typeof publish !== 'function') {
    throw new Error('createHostRelaySession requires a publish(text) sink');
  }
  // The canonical host-connection transcript stream id for this supervised job:
  // the single connection multiplexes N workers, so the id carries BOTH the
  // owning `instance` and the `jobKey` explicitly (the injective `composeStreamId`
  // codec — `stream = String(jobKey)`), so two workers' (or two jobs') streams
  // over the one socket can never collide. Used here for observability/logging;
  // the actual wire id is composed by the emit client at emit time.
  const stream = composeStreamId(String(instance), String(jobKey));
  const log = logger || {};
  // #229: the AgentInstance key is only known AFTER the producer's activate()
  // resolves — which can be after this session is created — so accept it as a
  // getter (or a value) and resolve it lazily when logging open/close.
  const resolveAik = () => {
    try {
      const v = typeof agentInstanceKey === 'function' ? agentInstanceKey() : agentInstanceKey;
      return v != null && String(v) !== '' ? String(v) : '?';
    } catch {
      return '?';
    }
  };
  // #229 cross-channel correlation for the relay lane: join the relay to the
  // AgentInstance + engine channels (today the relay and engine channels can't be
  // reconciled) and to the job/git channels via jobKey/eik/pik.
  const eik = elementInstanceKey != null ? String(elementInstanceKey) : '?';
  const pik = processInstanceKey != null ? String(processInstanceKey) : '?';
  const corr = () => `stream ${stream} aik ${resolveAik()} eik ${eik} pik ${pik} job ${String(jobKey)}`;
  // #229 relay activity accounting: number of agent-output chunks relayed and their
  // total bytes, plus a one-shot "received first update" marker. A relay that opens
  // but never receives an update (the 59-byte husk signature) is now visible.
  let updateCount = 0;
  let byteCount = 0;
  let firstUpdateLogged = false;

  const relay = (chunk) => {
    if (chunk == null) return;
    const text = typeof chunk === 'string'
      ? chunk
      : Buffer.isBuffer(chunk)
        ? chunk.toString('utf8')
        : Buffer.from(chunk).toString('utf8');
    if (text === '') return;
    try {
      publish(text);
    } catch (err) {
      try {
        log.warn?.(`host relay publish failed for ${stream}: ${err?.message || err}`);
      } catch {
        /* never let a logging failure escape the relay path */
      }
    }
  };

  // Count + log agent-output activity (never the open/close lifecycle markers,
  // which go through relay() directly). The first update proves the relay is live.
  const relayUpdate = (chunk) => {
    if (chunk == null) return;
    // #229: once close() has emitted RELAY_CLOSE_CHUNK, the close marker must stay
    // terminal and the logged totals stable. A one-shot/ACP capture can resolve on
    // timeout/abort before the child's final close event, after which workAgent
    // closes the relay; a late data event arriving here would otherwise publish
    // after the close marker and bump updateCount/byteCount past the close summary.
    if (closed) return;
    const text = typeof chunk === 'string'
      ? chunk
      : Buffer.isBuffer(chunk)
        ? chunk.toString('utf8')
        : Buffer.from(chunk).toString('utf8');
    if (text === '') return;
    updateCount += 1;
    byteCount += Buffer.byteLength(text, 'utf8');
    if (!firstUpdateLogged) {
      firstUpdateLogged = true;
      try { log.debug?.(`relay received first update (${corr()})`); } catch { /* swallow */ }
    }
    relay(text);
  };

  // Each attachSteer call owns its own subscription + detach fn (mirrors
  // createRelaySession), so a second attachSteer can't clobber an earlier one.
  const activeDetaches = new Set();
  const attachSteer = (write) => {
    if (typeof write !== 'function' || typeof subscribeSteer !== 'function') return () => {};
    let unsub;
    try {
      unsub = subscribeSteer((data) => {
        const text = typeof data === 'string' ? data : Buffer.from(data).toString('utf8');
        try {
          write(text);
        } catch (err) {
          try {
            log.warn?.(`host steer-in write failed for ${stream}: ${err?.message || err}`);
          } catch {
            /* swallow */
          }
        }
      });
    } catch (err) {
      try {
        log.warn?.(`host steer-in subscribe failed for ${stream}: ${err?.message || err}`);
      } catch {
        /* swallow */
      }
      return () => {};
    }
    let detached = false;
    const detach = () => {
      if (detached) return;
      detached = true;
      activeDetaches.delete(detach);
      try {
        unsub?.();
      } catch {
        /* swallow */
      }
    };
    activeDetaches.add(detach);
    return detach;
  };

  // close() is idempotent: a second call returns the same settled promise
  // without re-emitting the close marker or re-detaching. There is no outbound
  // buffer to drain on the host connection (the supervisor owns reconnect +
  // resync), so close resolves as soon as the close marker is emitted and every
  // steer subscription is torn down.
  let closed = false;
  let closedPromise = Promise.resolve({ closeEmitted: false, drained: true, timedOut: false });
  const close = (reason = 'normal') => {
    if (closed) return closedPromise;
    closed = true;
    // Emit the closing lifecycle twin of RELAY_OPEN_CHUNK so the app can flush the
    // durable transcript deterministically at completion (nano-workforce#710).
    relay(RELAY_CLOSE_CHUNK);
    for (const detach of [...activeDetaches]) detach();
    // #229: log the close with total updates, total bytes, and the close reason
    // (normal / job-killed / error) so a relay that opened but never received an
    // update (the 59-byte husk) is unambiguous in the worker log.
    try {
      log.debug?.(`relay closed (${corr()}) — ${updateCount} update(s), ${byteCount} byte(s), reason ${reason || 'normal'}`);
    } catch {
      /* swallow */
    }
    closedPromise = Promise.resolve({ closeEmitted: true, drained: true, timedOut: false, updates: updateCount, bytes: byteCount, reason: reason || 'normal' });
    return closedPromise;
  };

  // Open the stream the instant the session exists (parity with createRelaySession).
  relay(RELAY_OPEN_CHUNK);
  // #229: log the open with the correlation join keys (stream + AgentInstance key +
  // elementInstanceKey/processInstanceKey) so the relay, engine, job and git
  // channels can finally be reconciled — the AgentInstance key is resolved lazily
  // so a producer that mints slightly later is still captured on close.
  try {
    log.debug?.(`relay opened (${corr()})`);
  } catch {
    /* swallow */
  }

  return { stream, relay: relayUpdate, attachSteer, close };
}
