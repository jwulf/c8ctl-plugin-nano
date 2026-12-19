// Agentic hub discovery, WS auth, target resolution and the channel watchdog. Moved from c8ctl-plugin.js.

import { lookup as dnsLookup } from 'node:dns/promises';
import { LOCAL_AGENTIC_TOKEN } from '../lib/paths.mjs';
import { resolveWorkerEngineBase, sameOrigin } from './engine-fetch.mjs';
import { authUrl } from './git-exec.mjs';
import { AGENTIC_DISCOVERY_TIMEOUT_MS, DEFAULT_AGENTIC_PRESENCE_GRACE_MS, DEFAULT_AGENTIC_PRESENCE_STALE_MS, DEFAULT_AGENTIC_STALE_MS, DEFAULT_AGENTIC_WATCHDOG_INTERVAL_MS, agenticChannelIsStale, agenticPresenceIsStale, agenticWsHttpOrigin, isLoopbackHost, normalizeProjectApps, probeAgenticAuthStatus, probeAgenticChannel, raceProbeCandidates, resolveAgenticConfig, resolveProbeCandidates, wsHostPart } from './agentic.mjs';
import { resolveEngineRestAuthHeaders, withEngineAuthFetch } from './auto-job-types.mjs';

// Shape the io.nanobpm.agentResult output envelope. When a repository was
// provisioned (increment 2a), the `git` block adds branch/commits/push/PR facts.
/**
 * Build the world-restore marker (nano-workforce issue #324 / ADR 0062 Slice 4/5, the WORLD half)
 * from a finalizeGit result, or `null` when the round pushed nothing durable.
 *
 * When a round's work actually LANDED on the remote (`gitResult.pushed`), nano-workforce's
 * `persist-round` worker records a durable push-checkpoint keyed off the pushed commit SHA so a
 * REPLACEMENT activation (a fresh worktree after a lease loss) reconstructs the working tree to the
 * EXACT pushed SHA — inverting this round's `git push` into `git fetch && git checkout <sha>` — and
 * so its no-advance self-heal has a reachable SHA to reconcile the PR head against. It reads the
 * reserved top-level `worldMarker` completion variable, shape `{commitSha, effects?}` (see
 * `workers/persist-round/worker.ts` `worldMarkerOf`). Without this the world store stays empty and
 * world-restore is dark.
 *
 * The marker is emitted ONLY when the push succeeded AND the final head SHA is a well-formed 40-hex
 * object name — the SAME `isCommitSha` guard the consumer applies, so the emit/consume boundaries
 * can't drift (an abbreviated SHA or a symbolic ref would fail the exact-tree restore contract).
 * A single `push` effect carries the pushed SHA as its fence idempotency key (per the contract:
 * push → commit SHA), so a fence-replay on resume skips an already-landed push.
 */

/**
 * Resolve the agentic-visibility channel connection target + credentials for a
 * worker (ADR 0056 — slice C2). The channel is served same-port on the app's own
 * HTTP base URL at `/agentic`; the identity token + capability credential follow
 * the blackboard's `?token=…` pattern.
 *
 * Local-first (security opt-in). Nano is designed for local use, so visibility is
 * ON BY DEFAULT:
 *   - LOCAL mode (default): no credentials configured — the worker connects with
 *     the well-known LOCAL token ({@link LOCAL_AGENTIC_TOKEN}) and no capability
 *     credential, so it appears live with zero configuration (the hub honours this
 *     well-known token from any origin on a trusted LAN).
 *   - SECURE mode: set NANO_AGENTIC_SECRET — the SAME env var name and value the
 *     server is started with (Tab A → Slot A). The worker presents it as its
 *     identity token and the hub verifies it against its own NANO_AGENTIC_SECRET.
 *     The legacy NANO_AGENTIC_TOKEN name (and persisted `agenticToken`) is still
 *     accepted as a deprecated alias. The capability credential was removed from
 *     the hub contract (it was accept-any, pure friction), so NANO_AGENTIC_CREDENTIAL
 *     is OPTIONAL and forwarded only if still configured; a credential set WITHOUT a
 *     secret is ignored (LOCAL mode).
 *   - OFF: NANO_AGENTIC=off (or 0/false/no), or persisted `agentic:false`.
 *
 * Env wins over persisted config; when no explicit agentic target is set the base
 * URL defers to the shared resolveWorkerEngineBase (explicit engine override →
 * active c8ctl profile restAddress → localhost default), so a profile-only remote
 * worker discovers the agentic channel of the engine its jobs actually run on
 * rather than its own loopback (jwulf/c8ctl-plugin-nano#107). It is never empty.
 * Returns `null` only when disabled (the off-switch).
 *
 * @param {object} [camunda] the SDK client that activates jobs — its
 *   getConfig().restAddress supplies the profile engine base when no explicit
 *   agentic/engine override is set. Threaded from the `work` call site.
 * @returns {{ url: string, token: string, credential: string, bufferCapacity: number, secure: boolean, explicitUrl: boolean } | null}
 */

/**
 * Is `hostname` a loopback address? Discovery reads the engine's projects API
 * and then probes `127.0.0.1:<advertised port>`, so it must only run against a
 * loopback engine — otherwise a remote engine's response would steer a local
 * port probe, breaking the loopback-only guarantee (#75/#76). Accepts
 * `localhost`, the IPv4 loopback block `127.0.0.0/8`, and IPv6 `::1` (with or
 * without URL brackets); case-insensitive and trimmed.
 *
 * @param {string} hostname a URL hostname (e.g. `127.0.0.1`, `localhost`, `[::1]`)
 * @returns {boolean}
 */

/**
 * Format a hostname for the authority component of a `ws://`/`http://` URL:
 * a bare IPv6 literal (contains `:`, not already bracketed) is wrapped in `[…]`,
 * everything else is used verbatim. Idempotent — an already-bracketed host is
 * left as-is. Guards against building an invalid `ws://::1:3000/…` when a raw or
 * normalized IPv6 host (e.g. the `::1` constant) has not been bracketed.
 *
 * @param {string} host a hostname from `URL.hostname` or a normalized loopback
 * @returns {string}
 */

/**
 * URL-encode the zone id of an IPv6 scoped address so it is safe to embed in a
 * URL host (#133). A resolver may return a link-local address carrying an
 * interface zone id (e.g. `fe80::1%en0`); the raw `%` is not URL-safe and yields
 * an invalid `ws://[fe80::1%en0]:…` that fails to parse even when the address is
 * reachable. Percent-encode the delimiter (`%` → `%25`) so the bracketed host is
 * valid. Idempotent — an already-encoded zone id (`%25`) is left untouched — and
 * a no-op for any host without a zone id.
 *
 * @param {string} host a raw address, possibly `<ipv6>%<zone>`
 * @returns {string}
 */

/**
 * Normalise the engine's `GET /console/api/projects` payload into the running
 * embedded apps that advertise an agentic UI port. Accepts the shapes the
 * console may serve — a keyed map (`{ "Nano_Workforce": { appUi } }`), a bare
 * array (`[{ name, appUi }]`), or a wrapped array (`{ projects: [...] }`) — and
 * keeps only apps with `appUi.enabled === true` and a positive integer
 * `appUi.port`. Anything else (a Camunda engine, an API-only gateway, malformed
 * JSON) yields `[]`.
 *
 * @param {unknown} projects the parsed projects-API body
 * @returns {Array<{ project: string, port: number, label?: string }>}
 */

/**
 * Map a `ws(s)://` (or `http(s)://`) URL to its HTTP origin, or null.
 * @param {string} url
 * @returns {string|null}
 */

/**
 * Registry of discovered tunnel credential aliases (issue #365), keyed by the
 * ROUTED origin. `record` only adds/refreshes (a config without `authUrl` is a
 * no-op, never a clear), so background rediscovery can't strip the alias a
 * live client's reconnect depends on. `lookup(wsUrl)` returns the alias for
 * that exact routed origin (or null); the same-origin gate still applies.
 */

/**
 * Resolve the engine auth headers for an agentic WebSocket upgrade to `wsUrl`
 * (issue #365) from the SAME source as the REST path (`createEngineAuthResolver`:
 * injected `authHeaders` → `NANO_REST_TOKEN`/agentic-token fallback → c8ctl
 * profile SDK headers, i.e. Basic / OAuth). Same-origin gate: credentials are
 * only sent when the WS target's origin matches the engine REST origin (the
 * c8ctl profile `restAddress`, else the broker REST base) — never to a foreign
 * host. Fail-open: any error resolves `undefined` (connect without auth).
 * Called per (re)connect, so OAuth tokens refresh.
 *
 * @param {string} wsUrl
 * @param {{ camunda?: object, authHeaders?: object|Function, authUrl?: string, routedUrl?: string, env?: object }} [opts]
 * @returns {Promise<Record<string,string>|undefined>}
 */
export async function resolveAgenticWsAuthHeaders(wsUrl, { camunda, authHeaders, authUrl, routedUrl, env = process.env } = {}) {
  try {
    let target = agenticWsHttpOrigin(wsUrl);
    if (!target) return undefined;
    // Discovery routes the channel to the engine's RESOLVED address (an IP),
    // while the credential gate must compare the engine's trusted HOSTNAME
    // origin. `authUrl` is that hostname URL; `routedUrl` is the exact URL the
    // discovery routed to. The alias applies ONLY when `wsUrl` is that routed
    // origin and scheme+port match, so it can only re-label that one host.
    if (authUrl && routedUrl && agenticWsHttpOrigin(routedUrl) === target) {
      const alias = agenticWsHttpOrigin(authUrl);
      const routed = new URL(target);
      if (alias) {
        const a = new URL(alias);
        if (a.protocol === routed.protocol && a.port === routed.port) target = alias;
      }
    }
    let engineOrigins = [];
    try {
      const ra = camunda && typeof camunda.getConfig === 'function' ? camunda.getConfig()?.restAddress : undefined;
      if (typeof ra === 'string' && ra) engineOrigins.push(ra);
    } catch { /* no SDK config */ }
    // Profile-aware: explicit overrides win, else the profile restAddress; the
    // localhost default is trusted only when no engine base is available.
    try { engineOrigins.push(resolveWorkerEngineBase(camunda, env)); } catch { /* none */ }
    if (!engineOrigins.some((o) => sameOrigin(target, o))) return undefined;
    const h = await resolveEngineRestAuthHeaders({ camunda, authHeaders, env, targetUrl: target, channelSecretFallback: true });
    return h && typeof h === 'object' && Object.keys(h).length > 0 ? h : undefined;
  } catch {
    return undefined;
  }
}

/**
 * After a failed tunnel WS probe, check whether the engine rejected the
 * upgrade for AUTH (issue #365). A browser-style WebSocket hides the non-101
 * status, so issue a plain GET of the same path (http scheme, same headers) and
 * report a 401/403. Any other outcome / error → null. Bounded by `timeoutMs`.
 * @returns {Promise<number|null>}
 */

/**
 * Probe whether a `/agentic` endpoint answers a WebSocket upgrade. Connects to
 * `ws(s)://<host>:<port><pathPrefix>/agentic?token=…` (host defaults to
 * `127.0.0.1`; a bare IPv6 literal is bracketed for the URL authority) and
 * resolves `true` only if the socket opens within `timeoutMs`; a refused
 * connection, a `404`/`501`, or a timeout all resolve `false`. Self-cleaning —
 * the probe socket is closed as soon as the outcome is known. Never throws.
 *
 * `pathPrefix` targets either the app's own port (empty prefix → `/agentic`) or
 * the engine's console **app-view WebSocket tunnel** (engine #1054), where the
 * prefix is `/console/app-view/<project>` so the channel rides the single engine
 * port instead of the app's direct port (see {@link discoverAgenticHubs}).
 *
 * `secure` selects the WS scheme: `false` → `ws://` (plain), `true` → `wss://`.
 * The tunnel leg rides the engine's own port, so an `https://` engine base
 * requires a `wss://` upgrade — probing it with plain `ws://` would spuriously
 * fail the tunnel and force the direct-port fallback (see {@link discoverAgenticHubs}).
 *
 * @param {number|string} port the port the WS connects to (app port, or engine port for the tunnel)
 * `headers` (issue #365) are sent on the upgrade (`new WebSocket(url, { headers })`)
 * — the caller resolves them through the same-origin gate.
 *
 * @param {{ host?: string, token?: string, WebSocketImpl?: Function, timeoutMs?: number, pathPrefix?: string, secure?: boolean, headers?: Record<string,string> }} [opts]
 * @returns {Promise<boolean>}
 */

/**
 * Is `address` a link-local address? Node's default `dns.lookup` can return an
 * IPv6 link-local `fe80::…` (interface-scoped) address FIRST for a `.local`/mDNS
 * host, and on some hosts (notably macOS) opening a TCP/WS connection to such a
 * peer stalls for hundreds of ms — long enough to blow the discovery budget and
 * strand the worker in `advisory` (#133). Covers IPv6 `fe80::/10` and IPv4
 * link-local `169.254.0.0/16`; tolerates URL brackets and a zone-id suffix.
 * @param {string} address
 * @returns {boolean}
 */

/**
 * Is `host` an IP literal (v4 or bracketed/bare v6) that needs no DNS
 * resolution? Used to skip the resolver for an address that is already concrete.
 * @param {string} host
 * @returns {boolean}
 */

/**
 * Order resolved connect candidates routable-first (#133, fix B). Ranks a
 * link-local `fe80::`/`169.254.` candidate LAST (stable within a rank) so a fast
 * routable IPv4/global address wins the Happy-Eyeballs race instead of a slow
 * interface-scoped one dominating the connect budget.
 * @param {Array<{address:string, family?:number}>} addresses
 * @returns {Array<{address:string, family?:number}>} a new, rank-sorted array
 */

/**
 * Resolve a probe host to an ordered list of candidate host strings to try,
 * routable-first (#133, fix B). A loopback host, an IP literal, or an
 * unavailable resolver yields the single host verbatim (unchanged legacy
 * behaviour); a real hostname is resolved via `lookupImpl(host, { all:true })`
 * and its addresses are ranked so a link-local `fe80::` never dominates the
 * connect budget. Fail-open: any resolver error or empty result falls back to
 * `[host]`, so a host that can't be pre-resolved still gets its one legacy probe.
 * @param {string} host
 * @param {{ lookupImpl?: Function }} [opts]
 * @returns {Promise<string[]>}
 */

/**
 * Race a WS `/agentic` probe across ordered candidate hosts (Happy-Eyeballs,
 * #133 fix B) and resolve with the FIRST host whose socket opens — or `null` if
 * every candidate fails/times out. Candidates are tried in order (routable
 * first) with a small stagger so the preferred address gets a head start but a
 * slow-to-open one can't stall the whole probe: a fast later candidate still
 * wins. Each per-host probe is bounded by `timeoutMs`. A single candidate skips
 * the racing machinery entirely (unchanged legacy path).
 * @param {number|string} port
 * @param {{ hosts?: string[], token?: string, timeoutMs?: number, wsProbe?: Function, staggerMs?: number, pathPrefix?: string, secure?: boolean }} [opts]
 * @returns {Promise<string|null>} the winning host, or null
 */

/**
 * Auto-discover the embedded nwf agentic hub(s) reachable from an engine base
 * URL (#75, #96, #97). Reads `GET <engine>/console/api/projects`, keeps the apps
 * that advertise an agentic UI port, and WS-probes each app's `/agentic` **on the
 * engine's own host** to confirm the channel is actually served there. Works
 * cross-machine on a trusted LAN: a loopback engine probes `127.0.0.1`, a remote
 * engine (e.g. `engine.local`) probes that same host — the port is taken from the
 * projects API but the host is always the engine's, so a rogue projects API can
 * never steer a probe at the worker's own loopback (#76).
 *
 * **Single-port hardening (#97, engine #1054):** each app is probed **tunnel-first** —
 * `ws://<engineHost>:<enginePort>/console/app-view/<project>/agentic`, the console
 * app-view WebSocket tunnel on the engine's *own* port (the same host:port the
 * worker already reached for the projects read). A surviving tunnel hub is marked
 * `via:'tunnel'` and needs only the engine port to be reachable — the app's direct
 * port need not be LAN-open. If the tunnel probe fails (an engine that predates
 * #1054 refuses the `/agentic` WS upgrade with `501`), it falls back to probing the
 * app's **direct** port and marks the hub `via:'direct'` (unchanged #96 behaviour).
 *
 * Gives the projects fetch and each WS probe INDEPENDENT deadlines (#133) so a slow
 * fetch can't starve the probe, prefers a routable address over a link-local `fe80::`
 * one (Happy-Eyeballs), and is fail-open: any error — not a nano engine (Camunda),
 * network failure, malformed body, or a timeout — degrades to `[]` so the worker's
 * real job is never blocked.
 *
 * @param {string} engineBaseUrl the engine base URL (e.g. `http://engine.local:8080`)
 * @param {{ token?: string, fetchImpl?: Function, wsProbe?: Function, lookupImpl?: Function, timeoutMs?: number, fetchTimeoutMs?: number, probeTimeoutMs?: number }} [opts]
 * @returns {Promise<Array<{ project: string, port: number, label?: string, host: string, via: 'tunnel'|'direct', enginePort?: string, scheme?: string }>>}
 */
export async function discoverAgenticHubs(engineBaseUrl, {
  token = LOCAL_AGENTIC_TOKEN,
  camunda,
  authHeaders,
  fetchImpl = globalThis.fetch,
  wsProbe = probeAgenticChannel,
  lookupImpl = dnsLookup,
  timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS,
  fetchTimeoutMs = timeoutMs,
  probeTimeoutMs = timeoutMs,
  diagnostics,
} = {}) {
  if (typeof fetchImpl !== 'function' || typeof engineBaseUrl !== 'string' || !engineBaseUrl.trim()) {
    return [];
  }
  const base = engineBaseUrl.replace(/\/+$/, '');
  // Discover against the ENGINE's own host — the app is embedded in the engine,
  // so its /agentic port lives on the same host the worker already trusts as its
  // engine (that's where it pulls jobs from). A loopback engine keeps probing
  // 127.0.0.1 (unchanged local behaviour); a remote/LAN engine (e.g.
  // engine.local) steers the probe back to ITSELF, never at the worker's own
  // loopback services — which was the actual #76 concern (a rogue projects API
  // making the worker probe its own localhost). So the port comes from the
  // engine's projects API, but the HOST is always the engine's, never guessed.
  let engineUrl;
  try {
    engineUrl = new URL(base);
  } catch {
    return [];
  }
  const host = engineUrl.hostname;
  const engineScheme = engineUrl.protocol; // 'http:' | 'https:'
  const enginePort = engineUrl.port || (engineScheme === 'https:' ? '443' : '80');
  const probeHost = isLoopbackHost(host) ? '127.0.0.1' : host;
  // (C) Decoupled budgets (#133): the projects fetch and each WS probe get their
  // OWN independent deadline. Previously they shared one 2s budget, so a fetch
  // that consumed most of the window starved the probe to ~0ms remaining and
  // stranded an otherwise-reachable worker in `advisory`. They no longer subtract
  // from each other — the fetch is bounded by `fetchTimeoutMs`, each probe by
  // `probeTimeoutMs`.
  let projects;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), fetchTimeoutMs);
  try {
    // Issue #315: carry the engine's auth headers (e.g. profile basic auth /
    // OAuth) on the `/console/api/projects` discovery fetch so a reverse proxy
    // enforcing basic auth doesn't 401 hub discovery.
    // REST credentials for the discovery target resolve through the same
    // token gate as every other engine REST call (NANO_REST_TOKEN / same-origin
    // agentic fallback); `token` stays solely the WS channel identity. SDK
    // credentials are only forwarded same-origin (targetUrl gate).
    // Issue #463: same credential precedence as the WS legs (incl. NANOBPM_API_TOKEN).
    const authedFetch = withEngineAuthFetch(fetchImpl, {
      authHeaders: () => resolveEngineRestAuthHeaders({ camunda, authHeaders, env: process.env, targetUrl: base, channelSecretFallback: true }),
    });
    const res = await authedFetch(`${base}/console/api/projects`, { signal: controller.signal });
    if (!res || !res.ok) return [];
    projects = await res.json();
  } catch {
    return [];
  } finally {
    clearTimeout(timer);
  }
  const apps = normalizeProjectApps(projects);
  if (apps.length === 0) return [];
  // (B) Prefer a routable address over a link-local one and race families
  // (Happy-Eyeballs, #133): resolve the engine host to ordered candidate
  // addresses (routable first) so a fast IPv4/global address wins over a slow
  // `fe80::` link-local one that Node's default dns.lookup may return first. Each
  // surviving hub carries the WINNING host so the caller (and the real channel
  // connect) reuse that fast, routable address rather than re-resolving to the
  // slow link-local path.
  const candidates = await resolveProbeCandidates(probeHost, { lookupImpl });
  // Issue #365: the tunnel leg rides the ENGINE's own origin, so it carries the
  // engine auth (profile Basic / OAuth) via the same resolver + same-origin gate
  // as the REST path. Resolved against the engine URL (not a resolved IP
  // candidate) so the gate compares real origins. The direct leg targets a
  // different port (another origin) and gets none.
  // Bounded by `probeTimeoutMs` (a stalled OAuth/profile lookup must never block
  // discovery — and so worker startup); on expiry probe without headers.
  const wsHeadersFor = (u) => {
    let timer;
    return Promise.race([
      resolveAgenticWsAuthHeaders(u, { camunda, authHeaders }),
      new Promise((r) => { timer = setTimeout(() => r(undefined), probeTimeoutMs); }),
    ]).finally(() => clearTimeout(timer));
  };
  const settled = await Promise.all(apps.map(async (app) => {
    try {
      // Tunnel-first (#97): confirm the channel over the console app-view WS
      // tunnel on the ENGINE port — the same host:port the projects read just
      // used — so the app's direct port need not be reachable. A pre-#1054
      // engine 501s the upgrade and the probe fails; we then fall back to the
      // app's direct port (unchanged #96 path).
      const tunnelPath = `/console/app-view/${encodeURIComponent(app.project)}`;
      const tunnelHeaders = await wsHeadersFor(`${engineScheme}//${engineUrl.host}${tunnelPath}/agentic`);
      const tunnelHost = await raceProbeCandidates(enginePort, {
        hosts: candidates,
        token,
        ...(tunnelHeaders ? { headers: tunnelHeaders } : {}),
        timeoutMs: probeTimeoutMs,
        wsProbe,
        pathPrefix: `/console/app-view/${encodeURIComponent(app.project)}`,
        // The tunnel rides the engine's own port, so match its TLS: an
        // `https://` engine base upgrades over `wss://`, not `ws://` (else the
        // tunnel probe spuriously fails and we drop to the direct port).
        secure: engineScheme === 'https:',
      });
      if (tunnelHost) {
        return { ...app, host: tunnelHost, via: 'tunnel', enginePort, scheme: engineScheme, engineHost: host };
      }
      // Say WHY the tunnel failed when it was an auth rejection (issue #365), so
      // the advisory doesn't misreport an authed engine as "not discoverable".
      if (diagnostics && typeof diagnostics === 'object' && !diagnostics.authRejected) {
        const status = await probeAgenticAuthStatus(
          `${base}${tunnelPath}/agentic?token=${encodeURIComponent(token)}`,
          { fetchImpl, headers: tunnelHeaders, timeoutMs: probeTimeoutMs },
        );
        if (status) diagnostics.authRejected = { status, project: app.project, sentAuth: !!tunnelHeaders };
      }
      const directHost = await raceProbeCandidates(app.port, {
        hosts: candidates,
        token,
        timeoutMs: probeTimeoutMs,
        wsProbe,
      });
      return directHost ? { ...app, host: directHost, via: 'direct' } : null;
    } catch {
      return null;
    }
  }));
  return settled.filter(Boolean);
}

/**
 * Resolve the final agentic-channel target for a worker, running zero-config hub
 * auto-discovery when no explicit target is configured (#75). Layered on top of
 * {@link resolveAgenticConfig}:
 *
 *   - `{ status: 'off' }` — visibility disabled (off-switch) or SECURE mode
 *     half-configured. No discovery attempted.
 *   - `{ status: 'connect', config }` — a target to connect to. Either the
 *     explicit `NANO_AGENTIC_URL`/`agenticUrl` verbatim (no discovery), or the
 *     single discovered app: the console app-view WS tunnel on the engine port
 *     (`<engineHost>:<enginePort>/console/app-view/<project>/agentic`, `via:'tunnel'`,
 *     #97) when available, else the direct app port
 *     (`ws://<engineHost>:<appPort>/agentic`, `via:'direct'`, #96) — loopback for a
 *     local engine, the engine's LAN host for a remote one.
 *   - `{ status: 'ambiguous', message, candidates }` — two+ apps expose a
 *     channel. Hard stop for the worker: it must not silently pick one.
 *   - `{ status: 'advisory', message }` — nothing discoverable (zero matches,
 *     no projects API / not a nano engine, or discovery error/timeout). The
 *     worker continues doing real work with no channel.
 *
 * (C) When a `cache` Map is supplied, a successfully-resolved hub URL is
 * remembered against the engine base URL, and a later discovery that comes up
 * empty for that same engine reuses the cached known-good hub instead of dropping
 * to `advisory` — so a brief blip doesn't strip visibility from an
 * already-connected worker (#133).
 *
 * @param {{ camunda?: object, fetchImpl?: Function, wsProbe?: Function, lookupImpl?: Function, cache?: Map<any, any>, timeoutMs?: number, logger?: any, [k: string]: any }} [opts]
 * @returns {Promise<{ status: string, config?: object, message?: string, candidates?: Array }>}
 */
export async function resolveAgenticTarget({ camunda, cache, ...opts } = {}) {
  const base = resolveAgenticConfig(camunda);
  if (!base) return { status: 'off' };
  // Explicit target wins verbatim and skips discovery entirely.
  if (base.explicitUrl) return { status: 'connect', config: base };

  const diagnostics = {};
  const hubs = await discoverAgenticHubs(base.url, { token: base.token, camunda, diagnostics, ...opts });

  // The host to suggest in operator-facing messages: the engine's own host
  // (bracketed if an IPv6 literal, so the suggested URL authority is valid), so a
  // remote-engine advisory names the reachable LAN host rather than 127.0.0.1.
  let suggestHost = '127.0.0.1';
  try {
    const h = new URL(base.url).hostname;
    suggestHost = wsHostPart(isLoopbackHost(h) ? '127.0.0.1' : h);
  } catch { /* keep the loopback default */ }

  if (hubs.length === 1) {
    const { project, port, host, via, enginePort, scheme, engineHost } = hubs[0];
    // A tunnel hub rides the console app-view WS bridge on the engine's own port
    // (#97): `<scheme>//<engineHost>:<enginePort>/console/app-view/<project>`, to
    // which `buildAgenticUrl` appends `/agentic`. A direct hub keeps the #96
    // `http://<host>:<appPort>` form. `discovered.port` stays the app's advertised
    // port either way (the hub identity); the local `via` records the route taken.
    const url = via === 'tunnel'
      ? `${scheme}//${wsHostPart(host)}:${enginePort}/console/app-view/${encodeURIComponent(project)}`
      : `http://${wsHostPart(host)}:${port}`;
    // The routed URL uses the winning resolved address; `authUrl` keeps the
    // engine's trusted hostname for the credential same-origin gate (#365).
    const authUrl = via === 'tunnel' && engineHost
      ? `${scheme}//${wsHostPart(engineHost)}:${enginePort}/console/app-view/${encodeURIComponent(project)}`
      : undefined;
    const config = {
      ...base,
      url,
      ...(authUrl ? { authUrl } : {}),
      discovered: { project, port, host },
    };
    // Cache the known-good hub so a later blip self-heals from cache (#133-C).
    if (cache && typeof cache.set === 'function') cache.set(base.url, config);
    return { status: 'connect', config };
  }
  if (hubs.length > 1) {
    const list = hubs.map((h) => `${h.project} → :${h.port}`).join(', ');
    return {
      status: 'ambiguous',
      candidates: hubs,
      message: `multiple embedded apps expose an agentic channel (${list}); refusing to guess. `
        + `Disambiguate by setting NANO_AGENTIC_URL=http://${suggestHost}:<port> (or persisted agenticUrl) to the one you want.`,
    };
  }
  // Zero matches: reuse a cached known-good hub for this engine if we have one, so
  // a transient discovery miss doesn't drop an already-known-good worker to
  // advisory (#133-C).
  if (cache && typeof cache.get === 'function') {
    const cached = cache.get(base.url);
    if (cached) return { status: 'connect', config: { ...cached, fromCache: true } };
  }
  if (diagnostics.authRejected) {
    const { status, project, sentAuth } = diagnostics.authRejected;
    return {
      status: 'advisory',
      authRejected: status,
      message: `agentic visibility at ${base.url} was rejected with HTTP ${status} on the `
        + `console app-view channel for project ${project} (the projects API answered) — `
        + (sentAuth
          ? 'the engine refused the configured engine credentials; check NANO_REST_TOKEN (it takes precedence when set) or the c8ctl profile auth (e.g. CAMUNDA_AUTH_STRATEGY / basic credentials). '
          : 'no engine credentials were sent; configure the c8ctl profile auth (e.g. CAMUNDA_AUTH_STRATEGY=BASIC) for this engine. ')
        + 'Continuing without it.',
    };
  }
  return {
    status: 'advisory',
    message: `agentic visibility was not discoverable at ${base.url} — the embedded app port could `
      + 'not be found (not a nano engine, or its console projects API is absent). Set '
      + `NANO_AGENTIC_URL=http://${suggestHost}:<appUi.port> to enable the visibility channel. Continuing without it.`,
  };
}


/**
 * Decide whether a worker's agentic channel is *stale* — i.e. it once connected,
 * is no longer connected, and has stayed down past `staleAfterMs`. Pure so the
 * watchdog's trigger condition is unit-testable without timers or sockets. A
 * channel that never opened (`everConnected() === false`) is NOT stale — it is
 * still doing its first connect, which the initial open / cold-start self-heal
 * owns. `disconnectedSince` is null whenever the channel is up (or never went
 * down), which also reads as not-stale.
 *
 * @param {{
 *   connected: () => boolean,
 *   everConnected: () => boolean,
 *   disconnectedSince: () => (number|null),
 *   now?: () => number,
 *   staleAfterMs?: number,
 * }} opts
 * @returns {boolean}
 */

/**
 * Decide whether a worker's agentic channel is *presence-stale* (#147) — i.e. it
 * once connected but its presence has NOT been re-confirmed on the hub within
 * `staleAfterMs`, even though the socket may be intermittently reconnecting. This
 * is the churn counterpart to {@link agenticChannelIsStale}: on a lossy link the
 * client lib reconnects and re-announces after every `1006`, which keeps clearing
 * the sustained-drop clock, so the socket-keyed trigger never fires — yet
 * presence never actually lands. `presenceHealthySince` is the epoch-ms of the
 * last time the channel was observed *stably* connected long enough for presence
 * to be considered landed. The first open seeds it immediately (that open drains
 * the buffered REGISTER, so presence lands with it); thereafter it advances only
 * once a connection has *held* past a grace window (via `onPresenceHealthy`), so a
 * reconnect that immediately re-drops does not count. Pure so the trigger is
 * unit-testable
 * without timers or sockets. A channel that never opened is not presence-stale
 * (the initial connect owns it); a null `presenceHealthySince` (never confirmed,
 * or reset by a heal) also reads as not-stale so a fresh open is given its grace.
 *
 * @param {{
 *   everConnected: () => boolean,
 *   presenceHealthySince?: () => (number|null),
 *   now?: () => number,
 *   staleAfterMs?: number,
 * }} opts
 * @returns {boolean}
 */

/**
 * Equal-jitter backoff (#147). Given a base backoff `baseMs`, keep half of it and
 * randomise the other half: `baseMs/2 + rand()*baseMs/2`. A fleet of workers that
 * all dropped on the same lossy link would otherwise reconnect in lockstep (the
 * client lib's exponential backoff is deterministic), re-congesting the link and
 * re-triggering the `1006` drops that stranded them. Spreading the reconnect
 * attempts bounds that thundering-herd churn while preserving the exponential
 * growth of the underlying policy. Pure (`rand` injectable) so it is testable.
 *
 * @param {number} baseMs the deterministic backoff the client lib computed
 * @param {{ rand?: () => number }} [opts]
 * @returns {number} the jittered delay in ms (0 when baseMs is non-positive)
 */

/**
 * Build a reconnect `schedule` function that applies {@link jitteredDelay} to the
 * backoff the client lib passes, so the worker's reconnect attempts on a lossy
 * link are de-synchronised (#147). Drops straight into `createWorkChannel`'s
 * injectable `schedule` seam; the timer is injectable for tests.
 *
 * @param {{ rand?: () => number, timer?: (fn: () => void, ms: number) => any }} [opts]
 * @returns {(fn: () => void, ms: number) => void}
 */

/**
 * Start the worker-side agentic-channel liveness watchdog (#144). On a fixed
 * interval it asks {@link agenticChannelIsStale} whether the channel dropped and
 * never recovered within the threshold; when it has, it fires `onStale()` (which
 * tears the wedged channel down and re-runs discovery + reopen). It fires
 * `onStale` **exactly once per stale episode** — a per-episode latch is re-armed
 * only when the channel is next observed healthy (or gone), or when a heal
 * throws (a failed recovery retries on the next tick), so a persistent stale
 * condition with a successful heal does not retrigger the heal on every tick. Re-entrancy is
 * guarded so a slow heal never overlaps a later tick. Timers, clock, and the
 * channel accessors are injectable so this is unit-testable without real waits.
 * Returns a `{ stop, tick }` handle — `stop()` clears the timer AND latches the
 * watchdog stopped so any tick already scheduled or in flight around shutdown
 * becomes a no-op before it can reach `onStale` (shutdown relies on this to
 * prevent a stale-channel resurrection mid-teardown), and `tick()` runs a single
 * check (tests drive it directly).
 *
 * #147 adds a second, presence-keyed trigger alongside the #144 sustained-drop
 * one: each tick, a channel observed *stably* connected (connected for at least
 * `presenceGraceMs` since `connectedSince()`) advances the presence-health clock
 * via `onPresenceHealthy()`; when presence has not been confirmed within
 * `presenceStaleAfterMs` — even while the socket flaps `1006` reconnects — the
 * watchdog heals just as it does for a sustained drop. The presence accessors are
 * optional: omitting them leaves the #147 trigger inert, so the #144 behaviour is
 * unchanged.
 *
 * @param {{
 *   getChannel: () => (import('../work-channel.mjs').WorkChannel | null),
 *   disconnectedSince: () => (number|null),
 *   connectedSince?: () => (number|null),
 *   presenceHealthySince?: () => (number|null),
 *   onPresenceHealthy?: () => void,
 *   presenceGraceMs?: number,
 *   presenceStaleAfterMs?: number,
 *   onStale: () => (void|Promise<void>),
 *   staleAfterMs?: number,
 *   intervalMs?: number,
 *   now?: () => number,
 *   setIntervalFn?: typeof setInterval,
 *   clearIntervalFn?: typeof clearInterval,
 *   logger?: object|null,
 * }} opts
 * @returns {{ stop: () => void, tick: () => Promise<void> }}
 */
export function startAgenticChannelWatchdog({
  getChannel,
  disconnectedSince,
  onStale,
  connectedSince = null,
  presenceHealthySince = null,
  onPresenceHealthy = null,
  presenceGraceMs = DEFAULT_AGENTIC_PRESENCE_GRACE_MS,
  presenceStaleAfterMs = DEFAULT_AGENTIC_PRESENCE_STALE_MS,
  staleAfterMs = DEFAULT_AGENTIC_STALE_MS,
  intervalMs = DEFAULT_AGENTIC_WATCHDOG_INTERVAL_MS,
  now = () => Date.now(),
  setIntervalFn = setInterval,
  clearIntervalFn = clearInterval,
  logger = null,
} = {}) {
  let healing = false;
  // Set once `stop()` runs so any tick already scheduled/in flight around
  // shutdown becomes a no-op and can never re-open the channel mid-teardown
  // (shutdown relies on `stop()` to prevent a stale-channel resurrection).
  let stopped = false;
  // Per-episode latch: fire `onStale` exactly once when a connected channel goes
  // stale, and don't fire again until it recovers (a fresh episode). Without this
  // the helper would re-heal on every tick whenever `onStale` does not itself
  // clear the staleness signal, causing repeated teardown/re-discovery attempts.
  let firedForEpisode = false;
  const tick = async () => {
    if (stopped || healing) return; // shutting down, or a heal is in flight — don't stack a second re-discovery
    const ch = typeof getChannel === 'function' ? getChannel() : null;
    // #147: advance the presence-health clock when the channel is observed
    // STABLY connected (held for the grace window). A churny link that reconnects
    // but immediately re-drops never accrues the grace, so its health clock ages
    // out and the presence-keyed trigger below fires — unlike the sustained-drop
    // trigger, which the churn keeps resetting. Inert unless the accessors are wired.
    if (ch && typeof onPresenceHealthy === 'function' && typeof connectedSince === 'function') {
      try {
        const cs = connectedSince();
        if (ch.connected() && cs != null && now() - cs >= presenceGraceMs) onPresenceHealthy();
      } catch { /* best effort — never let a health probe break the tick */ }
    }
    // The channel is stale when EITHER trigger fires: #144's sustained socket
    // drop, or #147's presence-not-confirmed-despite-reconnect-churn.
    const stale = !!ch && (
      agenticChannelIsStale({
        connected: () => ch.connected(),
        everConnected: () => ch.everConnected(),
        disconnectedSince,
        now,
        staleAfterMs,
      })
      || agenticPresenceIsStale({
        everConnected: () => ch.everConnected(),
        presenceHealthySince,
        now,
        staleAfterMs: presenceStaleAfterMs,
      })
    );
    // No channel object → the initial open or the cold-start self-heal loop owns
    // recovery; the watchdog only guards a channel that HAS connected and stalled.
    // A missing or non-stale (healthy / recovered / still-connecting) channel also
    // ends any current stale episode, so re-arm the latch for the next one.
    if (!stale) {
      firedForEpisode = false;
      return;
    }
    if (firedForEpisode) return; // already fired once for this stale episode
    healing = true;
    firedForEpisode = true;
    try {
      if (stopped) return; // shutdown raced us between the checks — do not heal
      const since = typeof disconnectedSince === 'function' ? disconnectedSince() : null;
      // During reconnect churn `disconnectedSince` can be null (no sustained drop)
      // or reset by the latest blip, so it under-reports the real staleness. Fall
      // back to the presence-health clock — the signal we actually acted on — so
      // the logged age reflects how long presence has genuinely been unconfirmed.
      const staleSince = since != null
        ? since
        : (typeof presenceHealthySince === 'function' ? presenceHealthySince() : null);
      const downFor = staleSince != null ? Math.round((now() - staleSince) / 1000) : '?';
      logger?.warn?.(`  agentic channel: presence not confirmed within threshold (down ${downFor}s / reconnect churn) — forcing re-discovery (the client lib did not self-heal; likely a lossy-link 1006 churn or half-open drop).`);
      await onStale?.();
    } catch (err) {
      firedForEpisode = false; // heal failed → re-arm so a later tick retries this episode
      logger?.debug?.(`agentic watchdog heal failed: ${err?.message || err}`);
    } finally {
      healing = false;
    }
  };
  const timer = setIntervalFn(() => { tick().catch(() => {}); }, intervalMs);
  if (timer && typeof timer.unref === 'function') timer.unref();
  return { stop: () => { stopped = true; try { clearIntervalFn(timer); } catch { /* best effort */ } }, tick };
}
