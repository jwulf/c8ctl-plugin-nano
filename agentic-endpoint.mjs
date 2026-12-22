// The concrete host-connection agentic endpoint (ADR 0056; issues #160, #186).
//
// #158 shipped the host-owned job-ownership protocol as an Effect *interface*
// (`AgenticEndpoint` → `AgenticHandle` implementing `register`/`heartbeat`/
// `deregister`/`claim`/`transcript`/`release`, identity explicit on every frame)
// but no concrete transport. #160 wired a bespoke one by hand. Since #546 (in
// `@nanobpm/agentic` 0.12.0) the package ships a high-level `@nanobpm/agentic/
// emit` `AgenticEmitClient` that already provides everything this file used to
// hand-roll: multiplexed multi-instance presence, register/heartbeat/deregister,
// idempotent claim/release, transcript emit over QoS lanes, additive
// negotiation, capability shaping, and — critically — reconnect-resync from its
// own write-through shadow of the presence + in-flight-claim maps. #186 retires
// the bespoke emit surface in favour of that client and its injective
// `composeStreamId`/`parseStreamId` stream-id codec.
//
// This module is now a THIN adapter: it lifts one `AgenticEmitClient` into the
// plain, Effect-free `RawEmitClient` port (`supervisor/src/emit.ts`) the
// supervisor bundle lifts into the Effect `AgenticHandle`. Two seams remain the
// adapter's responsibility because the emit client is a pure emitter that holds
// no inbound sub-protocol:
//
//   1. Inbound steer routing — the client ignores inbound frames, so the
//      EmitSocket adapter decodes each inbound relay DELIVERY frame and fans it
//      to the installed steer route, keyed by the package `parseStreamId` codec
//      (a foreign/blackboard stream is dropped, never misrouted).
//   2. Reconnect ownership — the emit client OWNS reconnect and re-emits presence
//      + active claims from its shadow on every reconnect, so the RawEmitClient
//      surfaces a mid-life drop only as a liveness transition (`onConnectionState`)
//      and reserves its single-shot `onClose` for a permanent teardown. That
//      retires the supervisor's manual re-register/re-claim resync (#186): the
//      `ownership.ts` registry stays the authority and the single write path into
//      the client, while the wire-level replay is the client's job.
//
// Everything on the wire is CONSUMED through this plugin's single import surface
// (`agentic.mjs` → `@nanobpm/agentic/emit` + `@nanobpm/urban-agent-client`);
// nothing is re-declared here.

import {
  AgenticEmitClient,
  parseStreamId,
  decodeFrame,
  encodeFrame,
  loadAgenticClient,
} from './agentic.mjs';
import { buildAgenticUrl } from './work-channel.mjs';

const textDecoder = new TextDecoder();
const textEncoder = new TextEncoder();

/**
 * Adapt one `@nanobpm/urban-agent-client` websocket transport (the `{ send,
 * close }` value + `{ onOpen, onFrame, onClose, onError }` hook shape) to the
 * `EmitSocket` the {@link AgenticEmitClient} drives (`send`/`close` +
 * `onMessage`/`onOpen`/`onClose` registrations). Opens a fresh transport per
 * call — the emit client invokes its `connect` factory once per (re)connect.
 *
 * Inbound relay DELIVERY frames are decoded HERE and fanned to the current steer
 * route (the emit client ignores inbound frames), keyed by {@link parseStreamId}
 * so a frame for a foreign stream is dropped rather than misrouted.
 *
 * @param {string} url the resolved `ws(s)://…/agentic?token=…` channel URL
 * @param {import('@nanobpm/urban-agent-client').TransportFactory} transportFactory
 * @param {() => (((instance: string, jobKey: string, chunk: Uint8Array) => void) | null)} getSteerRoute
 * @param {{ warn?: Function, debug?: Function }} log
 * @returns {import('@nanobpm/agentic/emit').EmitSocket}
 */
/**
 * Issue #730: stamp the job's `processInstanceKey` on an outbound relay
 * `produce` frame. The emit client builds the frame itself and has no field for
 * it, so the adapter rewrites the encoded bytes on the way out. Any other frame,
 * or a frame that does not decode, is returned unchanged.
 *
 * @param {Uint8Array} bytes one encoded outbound frame
 * @param {string|null|undefined} processInstanceKey
 * @returns {Uint8Array}
 */
export function stampProduceFrame(bytes, processInstanceKey) {
  if (processInstanceKey == null || String(processInstanceKey) === '') return bytes;
  let frame;
  try {
    frame = decodeFrame(bytes);
  } catch {
    return bytes;
  }
  const payload = frame?.payload;
  if (frame?.family !== 'relay' || !payload || typeof payload !== 'object' || payload.op !== 'produce') return bytes;
  try {
    return encodeFrame({ ...frame, payload: { ...payload, processInstanceKey: String(processInstanceKey) } });
  } catch {
    return bytes;
  }
}

function makeEmitSocket(url, transportFactory, getSteerRoute, log, getProduceStamp = () => null) {
  let onMessageCb = () => {};
  let onOpenCb = () => {};
  let onCloseCb = () => {};
  let opened = false;
  let closed = false;

  const routeSteer = (bytes) => {
    const route = getSteerRoute();
    if (typeof route !== 'function') return;
    let frame;
    try {
      frame = decodeFrame(bytes);
    } catch (err) {
      log.debug?.(`agentic: undecodable inbound frame dropped — ${err?.message || err}`);
      return;
    }
    // Inbound steer rides the relay family as a DELIVERY chunk ({ stream, offset,
    // chunk }, no `op`) whose stream is one of our transcript streams; the stream
    // id carries the target instance + jobKey. A frame for a foreign stream is
    // dropped, never misrouted.
    if (frame.family !== 'relay') return;
    const payload = frame.payload;
    if (!payload || typeof payload !== 'object' || 'op' in payload) return;
    const target = parseStreamId(payload.stream);
    if (target === undefined) return;
    const chunk = typeof payload.chunk === 'string' ? textEncoder.encode(payload.chunk) : new Uint8Array(0);
    try {
      // `target.stream` is `String(jobKey)` by the transcript convention.
      route(target.instance, target.stream, chunk);
    } catch (err) {
      log.debug?.(`agentic: steer route threw — ${err?.message || err}`);
    }
  };

  const transport = transportFactory(url, {
    onOpen() {
      opened = true;
      onOpenCb();
    },
    onFrame(bytes) {
      routeSteer(bytes);
      onMessageCb(bytes);
    },
    onClose() {
      // At most ONE disconnect per transport connection (issue #369): a close
      // racing an error (or a transport that reports close twice) must not
      // re-enter the emit client's close handler, which would double-notify
      // liveness listeners and schedule a second reconnect.
      if (closed) return;
      closed = true;
      onCloseCb();
    },
    onError(err) {
      // Non-fatal on its own; a close follows and drives the client's reconnect.
      log.debug?.(`agentic transport error — ${err?.message || err}`);
    },
  });

  return {
    send(bytes) {
      // Drop sends outside the open window: a pre-open send (the client can
      // emit before the transport's onOpen fires) or a post-close send would
      // otherwise hit a transport that throws while connecting/torn down,
      // producing noisy onError logs. The emit client replays presence + active
      // claims on the next open anyway, so a dropped pre-open frame is not lost.
      if (!opened || closed) return;
      transport.send(stampProduceFrame(bytes, getProduceStamp()));
    },
    close() {
      try {
        transport.close();
      } catch {
        /* idempotent best-effort teardown — never throw on close */
      }
    },
    onMessage(listener) {
      if (typeof listener === 'function') onMessageCb = listener;
    },
    onOpen(listener) {
      if (typeof listener !== 'function') return;
      onOpenCb = listener;
      // If the transport already opened before this registered (synchronous
      // injected factories can), fire immediately.
      if (opened) listener();
    },
    onClose(listener) {
      if (typeof listener !== 'function') return;
      onCloseCb = listener;
      // Mirror onOpen: a close-before-registration is observable immediately.
      if (closed) listener();
    },
  };
}

/**
 * Build a {@link import('./supervisor.dist.js').RawEmitClient} backed by ONE
 * {@link AgenticEmitClient}. The client owns reconnect + resync internally; this
 * adapter maps its emitter surface onto the port and installs the inbound-steer
 * seam the client does not carry.
 */
function buildRawEmitClient({ channelUrl, transportFactory, peerAdvertisement, logger, onConnectionState }) {
  const log = logger || {};
  // The inbound-steer route, shared with every socket the client opens across
  // reconnects (each fresh EmitSocket reads it, so steer survives a flap without
  // a per-reconnect re-install).
  const steerHolder = { route: null };
  // Issue #730: the processInstanceKey of the transcript chunk being emitted. The
  // emit client sends synchronously inside `client.transcript`, so it is set just
  // around that call and read by the socket's send.
  const produceStamp = { pik: null };

  let firstOpenFired = false;
  let permanentlyClosed = false;
  const openSubs = [];
  const closeSubs = [];

  // Reconnect timers (issue #369). The emit client's default scheduler is a bare
  // `setTimeout(run, 0)` that is neither tracked nor unref'd, so a reconnect
  // pending at teardown kept an otherwise-finished worker alive. Track every
  // timer, unref it (a pending reconnect alone never holds the event loop
  // open), and clear them all on the permanent close.
  const timers = new Set();
  const schedule = (run) => {
    if (permanentlyClosed) return;
    const timer = setTimeout(() => {
      timers.delete(timer);
      if (permanentlyClosed) return;
      run();
    }, 0);
    timer.unref?.();
    timers.add(timer);
  };
  const clearTimers = () => {
    for (const timer of timers) clearTimeout(timer);
    timers.clear();
  };

  // Last state reported to the liveness observer: consecutive duplicates (a
  // transient drop followed by the permanent close) collapse into one
  // `disconnected` notification.
  let lastState = null;
  const notifyState = (state) => {
    if (typeof onConnectionState !== 'function') return;
    if (state === lastState) return;
    lastState = state;
    try {
      onConnectionState(state);
    } catch (err) {
      log.debug?.(`agentic onConnectionState threw — ${err?.message || err}`);
    }
  };

  const client = new AgenticEmitClient({
    connect: () => makeEmitSocket(channelUrl, transportFactory, () => steerHolder.route, log, () => produceStamp.pik),
    peerAdvertisement,
    schedule,
    onOpen() {
      // Fires AFTER the client's resync on every (re)connect. Track liveness on
      // each, but resolve the single-shot RawEmitClient `onOpen` (which drives
      // the Effect connect) only once, on the first open.
      notifyState('connected');
      if (firstOpenFired) return;
      firstOpenFired = true;
      for (const cb of openSubs.splice(0)) {
        try {
          cb();
        } catch (err) {
          log.debug?.(`agentic onOpen subscriber threw — ${err?.message || err}`);
        }
      }
    },
    onClose() {
      // A transient mid-life drop: the client reconnects itself and replays
      // presence + claims from its write-through shadow. Surface liveness only —
      // the RawEmitClient's single-shot `onClose` is reserved for a permanent
      // teardown so `superviseAgentic` never double-reconnects underneath it.
      if (permanentlyClosed) return;
      notifyState('disconnected');
    },
    onError(err) {
      log.debug?.(`agentic emit error — ${err?.message || err}`);
    },
  });

  // Negotiated protocol is fixed at construction (additive): a legacy hub that
  // never learned families 8/9 yields a negotiation without claim/release, so the
  // adapter reports them unsupported and the supervisor degrades to a no-op.
  const negotiated = client.protocol;
  const supportsClaimRelease =
    negotiated.supportsFeature('claim-release') &&
    negotiated.supportsFamily('claim') &&
    negotiated.supportsFamily('release');
  const supportsSteer = negotiated.supportsFamily('relay');

  // Open the first socket; the client drives every subsequent reconnect.
  client.open();

  return {
    register(instance, capability) {
      client.register(instance, capability || {});
    },
    heartbeat(instance) {
      client.heartbeat(instance);
    },
    deregister(instance, reason) {
      client.deregister(instance, reason);
    },
    claim(instance, jobKey) {
      client.claim(instance, jobKey);
    },
    release(instance, jobKey) {
      client.release(instance, jobKey);
    },
    transcript(instance, jobKey, chunk, processInstanceKey) {
      // The transcript convention: stream = String(jobKey); the client composes
      // the injective per-instance stream id via composeStreamId.
      produceStamp.pik = processInstanceKey == null || String(processInstanceKey) === '' ? null : String(processInstanceKey);
      try {
        client.transcript({ instance, stream: String(jobKey) }, textDecoder.decode(chunk));
      } finally {
        produceStamp.pik = null;
      }
    },
    onSteer(route) {
      steerHolder.route = route;
    },
    onOpen(cb) {
      // If already open (the client can open before this registers), fire now —
      // otherwise the queued callback never runs and connect() hangs.
      if (typeof cb !== 'function') return;
      if (firstOpenFired) {
        cb();
        return;
      }
      openSubs.push(cb);
    },
    onClose(cb) {
      // Mirror onOpen: if already permanently closed, fire immediately so a
      // post-close subscriber still observes the drop.
      if (typeof cb !== 'function') return;
      if (permanentlyClosed) {
        cb();
        return;
      }
      closeSubs.push(cb);
    },
    close() {
      if (permanentlyClosed) return;
      // Mark closed BEFORE teardown so the client's transient onClose observer
      // no-ops and only this permanent path notifies subscribers + liveness.
      permanentlyClosed = true;
      clearTimers();
      try {
        client.close();
      } catch {
        /* idempotent best-effort teardown — never throw on close */
      }
      for (const cb of closeSubs.splice(0)) {
        try {
          cb();
        } catch (err) {
          log.debug?.(`agentic onClose subscriber threw — ${err?.message || err}`);
        }
      }
      notifyState('disconnected');
    },
    supportsClaimRelease,
    supportsSteer,
  };
}

// Upper bound on resolving the WS auth headers for one (re)connect (issue #365).
// A hung OAuth token endpoint must not wedge the channel in `connecting`: on
// timeout we proceed WITHOUT auth (fail-open, like the REST resolver), and the
// next reconnect re-resolves.
export const WS_AUTH_RESOLVE_TIMEOUT_MS = 10_000;

function normaliseIncomingBytes(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return undefined;
}

/**
 * A `TransportFactory` (same contract as `@nanobpm/urban-agent-client`'s
 * `websocketTransport`) that sends engine auth headers on the WebSocket upgrade
 * (issue #365). The upstream transport opens a bare `new WebSocket(url)`
 * (nanobpm/nano-ide#655), which a Basic/OAuth-protected engine 401s; this one
 * opens `new WebSocket(url, { headers })` (Node's undici WebSocket accepts
 * `headers`). `getHeaders(url)` is called on EVERY transport construction — i.e.
 * every (re)connect — so a rotating OAuth token refreshes. It is the caller's
 * job (the same-origin gate) to return nothing for a foreign host.
 *
 * Header resolution is async, so the returned transport is live immediately and
 * the socket opens once headers settle; `send` before open throws (as upstream).
 *
 * @param {(url: string) => (Promise<Record<string,string>|undefined>|Record<string,string>|undefined)} getHeaders
 * @param {{ WebSocketImpl?: Function, resolveTimeoutMs?: number }} [opts]
 * @returns {import('@nanobpm/urban-agent-client').TransportFactory}
 */
export function createAuthedWebsocketTransport(getHeaders, {
  WebSocketImpl = globalThis.WebSocket,
  resolveTimeoutMs = WS_AUTH_RESOLVE_TIMEOUT_MS,
} = {}) {
  return (url, hooks) => {
    if (typeof WebSocketImpl !== 'function') {
      throw new Error('No global WebSocket is available. Run on Node >= 22.6 or pass a custom transport factory.');
    }
    let socket = null;
    let localClose = false;
    let closedBeforeOpen = false;
    const resolveHeaders = async () => {
      if (typeof getHeaders !== 'function') return undefined;
      let timer;
      try {
        return await Promise.race([
          Promise.resolve().then(() => getHeaders(url)),
          new Promise((resolve) => { timer = setTimeout(() => resolve(undefined), resolveTimeoutMs); }),
        ]);
      } catch {
        return undefined;
      } finally {
        clearTimeout(timer);
      }
    };
    resolveHeaders().then((headers) => {
      if (closedBeforeOpen) return;
      const h = headers && typeof headers === 'object' && Object.keys(headers).length > 0 ? headers : undefined;
      try {
        socket = h ? new WebSocketImpl(url, { headers: h }) : new WebSocketImpl(url);
      } catch (err) {
        hooks.onError(err instanceof Error ? err : new Error(String(err)));
        hooks.onClose({ reason: 'transport construction failed', local: false });
        return;
      }
      try { socket.binaryType = 'arraybuffer'; } catch { /* best effort */ }
      // Exactly one onClose per socket. Node 22's undici WebSocket fires
      // `error` but never `close` when the handshake is rejected (e.g. a 401
      // upgrade), so a pre-open error synthesises the close itself —
      // otherwise the caller would wait forever and never reconnect.
      let opened = false;
      let closeReported = false;
      const reportClose = (ev) => {
        if (closeReported) return;
        closeReported = true;
        hooks.onClose(ev);
      };
      socket.addEventListener('open', () => { opened = true; hooks.onOpen(); });
      socket.addEventListener('message', (event) => {
        const bytes = normaliseIncomingBytes(event.data);
        if (bytes !== undefined) hooks.onFrame(bytes);
        else hooks.onError(new Error('agentic channel received a non-binary message; expected one binary frame per message'));
      });
      socket.addEventListener('error', (event) => {
        hooks.onError(new Error('agentic channel transport error', { cause: event }));
        if (!opened) reportClose({ code: 1006, reason: 'connection failed before open', local: localClose });
      });
      socket.addEventListener('close', (event) => {
        reportClose({ code: event?.code, reason: event?.reason, local: localClose });
      });
    });
    return {
      send(bytes) {
        const OPEN = typeof WebSocketImpl.OPEN === 'number' ? WebSocketImpl.OPEN : 1;
        if (!socket || socket.readyState !== OPEN) throw new Error('agentic channel is not open');
        socket.send(bytes);
      },
      close(code, reason) {
        localClose = true;
        if (!socket) {
          if (closedBeforeOpen) return;
          closedBeforeOpen = true;
          // Mirror the upstream transport: close() always yields one local close event.
          hooks.onClose({ code, reason, local: true });
          return;
        }
        socket.close(code, reason);
      },
    };
  };
}

/**
 * Build the `RawEmitConnect` factory the supervisor's `makeAgenticEndpoint`
 * lifts into `deps.agenticEndpoint`. Each returned `connect()` constructs ONE
 * {@link AgenticEmitClient} over a single multiplexed host connection; the client
 * owns its own reconnect + resync, so — unlike the retired bespoke client —
 * `superviseAgentic` does not re-`connect` or re-emit per drop.
 *
 * The WebSocket transport is loaded once through the plugin's single import
 * surface (`loadAgenticClient()` — which installs the source→dist resolve hook so
 * the client is importable under stock Node); a test injects its own
 * `transportFactory` and never touches the real client.
 *
 * @param {object} opts
 * @param {string} [opts.url] the app's HTTP(S) base URL (channel served same-port at
 *   `/agentic`). OPTIONAL in self-heal mode: when `resolveConfig` is supplied the base
 *   URL is not fixed, but a static `url` may still be passed to SEED the initial memo
 *   before the first re-discovery lands. Required only when `resolveConfig` is absent.
 * @param {string} [opts.token] ADR 0028 identity token (carried as `?token=`)
 * @param {string} [opts.credential] capability credential (carried as `?capability=`)
 * @param {import('@nanobpm/agentic/protocol').ProtocolAdvertisement} [opts.remoteAdvertisement]
 *   the peer's advertised support; omit to assume full support
 * @param {import('@nanobpm/urban-agent-client').TransportFactory} [opts.transportFactory] injectable transport (tests)
 * @param {(state: 'connected'|'disconnected') => void} [opts.onConnectionState] observer fired
 *   when the single host connection opens/drops, so a caller can track its liveness
 * @param {{ warn?: Function, debug?: Function }} [opts.logger]
 * @param {() => Promise<{url:string, token?:string, credential?:string}|null>} [opts.resolveConfig]
 *   OPTIONAL self-heal resolver (jwulf/c8ctl-plugin-nano#133). When present the
 *   base URL is NOT fixed: each (re)connect consults a background-refreshed,
 *   memoised config, and while none is known the synchronous factory THROWS —
 *   which `superviseAgentic` turns into its jittered, ≤30s-capped reconnect
 *   retry — and kicks a guarded async re-discovery, so a later retry finds the
 *   hub and connects (`advisory → connected` without a restart). A moved hub
 *   self-heals the same way. Fail-open: a throwing resolver is swallowed.
 * @returns {Promise<() => import('./supervisor.dist.js').RawEmitClient>} a synchronous
 *   `connect` factory. In self-heal (`resolveConfig`) mode it may THROW when the
 *   hub is not yet discoverable — by contract that drives `superviseAgentic`'s retry.
 *
 * `opts.wsAuthHeaders(wsUrl)` (issue #365), when supplied and no explicit
 * `transportFactory` is injected, swaps the bare upstream transport for
 * {@link createAuthedWebsocketTransport}, re-resolving headers on every
 * (re)connect. `opts.WebSocketImpl` overrides the socket class (tests).
 */
export async function createRawEmitConnect(opts) {
  const {
    url, token, credential, remoteAdvertisement, transportFactory, logger, onConnectionState, resolveConfig,
    wsAuthHeaders, WebSocketImpl,
  } = opts || {};
  const hasResolver = typeof resolveConfig === 'function';
  const hasStaticUrl = typeof url === 'string' && url.trim() !== '';
  if (!hasResolver && !hasStaticUrl) {
    throw new Error(
      'createRawEmitConnect requires an agentic channel base `url`, or a `resolveConfig` self-heal resolver to discover one',
    );
  }

  const factory = transportFactory
    ?? (typeof wsAuthHeaders === 'function'
      ? createAuthedWebsocketTransport(wsAuthHeaders, WebSocketImpl ? { WebSocketImpl } : {})
      : (await loadAgenticClient()).websocketTransport);

  // Static mode: a fixed, known URL (explicit NANO_AGENTIC_URL or an
  // already-discovered hub). The channel URL is built once; the emit client owns
  // reconnect to it and `superviseAgentic` re-`connect`s to the SAME URL on a
  // permanent close. Unchanged behaviour.
  if (!hasResolver) {
    const channelUrl = buildAgenticUrl(url, { token, credential });
    return () =>
      buildRawEmitClient({
        channelUrl,
        transportFactory: factory,
        peerAdvertisement: remoteAdvertisement,
        logger,
        onConnectionState,
      });
  }

  // Self-heal mode: re-resolve discovery on each (re)connect via a guarded,
  // background-refreshed memoised config. While unresolved the factory throws so
  // `superviseAgentic`'s ≤30s-capped retry doubles as periodic re-discovery.
  let current = hasStaticUrl ? { url, token, credential } : null;
  let refreshing = false;
  const kickRefresh = () => {
    if (refreshing) return;
    refreshing = true;
    Promise.resolve()
      .then(() => resolveConfig())
      .then((next) => {
        if (next && typeof next.url === 'string' && next.url.trim() !== '') {
          // Preserve the last memoised credentials when a later refresh omits
          // them, falling back to the initial opts only when nothing was ever
          // discovered — so a partial refresh never clears a known-good token.
          current = {
            url: next.url,
            token: next.token ?? current?.token ?? token,
            credential: next.credential ?? current?.credential ?? credential,
          };
        }
      })
      .catch((err) => {
        logger?.debug?.(`agentic re-discovery attempt failed: ${err?.message || err}`);
      })
      .finally(() => {
        refreshing = false;
      });
  };

  return () => {
    // Kick a background refresh on every (re)connect so a moved hub self-heals on
    // the next attempt; it's a no-op while one is in flight, and only runs on a
    // (re)connect (a steady socket never re-enters this factory).
    kickRefresh();
    if (!current) {
      throw new Error('agentic hub not yet discoverable — retrying via supervised reconnect');
    }
    return buildRawEmitClient({
      channelUrl: buildAgenticUrl(current.url, { token: current.token, credential: current.credential }),
      transportFactory: factory,
      peerAdvertisement: remoteAdvertisement,
      logger,
      onConnectionState,
    });
  };
}
