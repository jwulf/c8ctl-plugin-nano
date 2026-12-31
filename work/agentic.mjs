// Agentic config, channel probes, presence staleness, reconnect schedule and the activity payload. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { lookup as dnsLookup } from 'node:dns/promises';
import { hostname } from 'node:os';
import { resolveBufferCapacity } from '../work-buffer.mjs';
import { LOCAL_AGENTIC_TOKEN } from '../lib/paths.mjs';
import { readConfig } from '../lib/config.mjs';
import { resolveWorkerEngineBase } from './engine-fetch.mjs';

export function resolveAgenticConfig(camunda) {
  const cfg = readConfig();
  // Explicit off-switch (env wins). Lets an operator fully opt out of visibility.
  const offSetting = process.env.NANO_AGENTIC
    ?? (cfg.agentic === false ? 'off' : cfg.agentic);
  if (/^(0|off|false|no)$/i.test(String(offSetting ?? ''))) return null;

  // An explicit agentic target (env NANO_AGENTIC_URL or persisted `agenticUrl`)
  // is used verbatim and short-circuits hub auto-discovery (#75). When neither is
  // set the base defers to the shared worker-engine resolver (explicit engine
  // override → profile restAddress → localhost default) — NOT a re-inlined
  // nanoUrl → NANO_BASE_URL → default chain — so agentic discovery targets the
  // same engine the worker's jobs run on (jwulf/c8ctl-plugin-nano#107).
  const explicitUrl = !!(process.env.NANO_AGENTIC_URL || cfg.agenticUrl);
  const url = process.env.NANO_AGENTIC_URL
    || cfg.agenticUrl
    || resolveWorkerEngineBase(camunda);
  // SECURE-mode shared secret. Named NANO_AGENTIC_SECRET to match the server's env
  // var EXACTLY (Tab A → Slot A): set the same name + value on the server and every
  // worker box. The worker presents it as its identity token; the hub verifies it
  // against its own NANO_AGENTIC_SECRET. NANO_AGENTIC_TOKEN / `agenticToken` remain
  // as a deprecated alias.
  const secret = process.env.NANO_AGENTIC_SECRET
    || cfg.agenticSecret
    || process.env.NANO_AGENTIC_TOKEN
    || cfg.agenticToken
    || '';
  const credential = process.env.NANO_AGENTIC_CREDENTIAL || cfg.agenticCredential || '';
  // Outbound hub-down buffer bound (frames). Operator-tunable (C4, #43) so a
  // long expected outage can be given more headroom; resolveBufferCapacity
  // validates it to a positive integer and falls back to the client default.
  const bufferCapacity = resolveBufferCapacity(
    process.env.NANO_AGENTIC_BUFFER_CAPACITY ?? cfg.agenticBufferCapacity,
  );

  // SECURE mode: an explicit shared secret means the operator opted into a real
  // per-peer secret. The capability credential was removed from the hub contract
  // (accept-any → pure friction), so it is OPTIONAL — forwarded only if still
  // configured. A credential set without a secret is meaningless and falls through
  // to LOCAL mode.
  if (secret) {
    return { url, token: secret, credential, bufferCapacity, secure: true, explicitUrl };
  }

  // LOCAL mode (default): well-known token, no capability credential.
  return { url, token: LOCAL_AGENTIC_TOKEN, credential: '', bufferCapacity, secure: false, explicitUrl };
}

// Total budget for zero-config hub auto-discovery (#75): the projects-API read
// and every WS upgrade probe must degrade to a "not discoverable" advisory
// within this window so discovery never meaningfully delays job polling.
export const AGENTIC_DISCOVERY_TIMEOUT_MS = 2_000;

export function isLoopbackHost(hostname) {
  const h = String(hostname || '').trim().toLowerCase().replace(/^\[|\]$/g, '');
  if (!h) return false;
  if (h === 'localhost' || h === '::1') return true;
  return /^127(?:\.\d{1,3}){3}$/.test(h);
}

export function wsHostPart(host) {
  const h = String(host || '');
  return h.includes(':') && !h.startsWith('[') ? `[${h}]` : h;
}

export function encodeIpZoneId(host) {
  const h = String(host || '');
  return h.replace(/%(25)?/g, '%25');
}

export function normalizeProjectApps(projects) {
  if (!projects || typeof projects !== 'object') return [];
  let entries;
  if (Array.isArray(projects)) {
    entries = projects.map((p) => [p?.name ?? p?.project ?? p?.id, p]);
  } else if (Array.isArray(projects.projects)) {
    entries = projects.projects.map((p) => [p?.name ?? p?.project ?? p?.id, p]);
  } else {
    entries = Object.entries(projects);
  }
  const apps = [];
  for (const [name, proj] of entries) {
    const ui = proj?.appUi;
    if (ui && ui.enabled === true && Number.isInteger(ui.port) && ui.port > 0) {
      apps.push({
        project: String(name ?? ui.label ?? ui.port),
        port: ui.port,
        label: ui.label,
      });
    }
  }
  return apps;
}

export function agenticWsHttpOrigin(url) {
  try {
    const u = new URL(String(url));
    const proto = u.protocol === 'wss:' ? 'https:' : u.protocol === 'ws:' ? 'http:' : u.protocol;
    if (proto !== 'http:' && proto !== 'https:') return null;
    return `${proto}//${u.host}`;
  } catch {
    return null;
  }
}

export function createAgenticAuthAliasRegistry() {
  const byOrigin = new Map();
  return {
    record(cfg) {
      if (!cfg || !cfg.authUrl || !cfg.url) return;
      const o = agenticWsHttpOrigin(cfg.url);
      if (o) byOrigin.set(o, { authUrl: cfg.authUrl, routedUrl: cfg.url });
    },
    lookup(wsUrl) {
      const o = agenticWsHttpOrigin(wsUrl);
      return (o && byOrigin.get(o)) || null;
    },
  };
}

export async function probeAgenticAuthStatus(httpUrl, { fetchImpl = globalThis.fetch, headers, timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS } = {}) {
  if (typeof fetchImpl !== 'function') return null;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetchImpl(httpUrl, { signal: controller.signal, ...(headers ? { headers } : {}) });
    try { if (res && res.body && typeof res.body.cancel === 'function') await res.body.cancel(); } catch { /* best effort */ }
    const status = res && Number(res.status);
    return status === 401 || status === 403 ? status : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

export function probeAgenticChannel(port, {
  host = '127.0.0.1',
  token = LOCAL_AGENTIC_TOKEN,
  WebSocketImpl = globalThis.WebSocket,
  timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS,
  pathPrefix = '',
  secure = false,
  headers,
} = {}) {
  if (typeof WebSocketImpl !== 'function') return Promise.resolve(false);
  const hasHeaders = !!(headers && typeof headers === 'object' && Object.keys(headers).length > 0);
  const wsScheme = secure ? 'wss' : 'ws';
  const url = `${wsScheme}://${wsHostPart(host)}:${port}${pathPrefix}/agentic?token=${encodeURIComponent(token)}`;
  return new Promise((resolve) => {
    let done = false;
    let ws;
    const finish = (ok) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { ws?.close(); } catch { /* best-effort cleanup */ }
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    try {
      ws = hasHeaders ? new WebSocketImpl(url, { headers }) : new WebSocketImpl(url);
      ws.onopen = () => finish(true);
      ws.onerror = () => finish(false);
      ws.onclose = () => finish(false);
    } catch {
      finish(false);
    }
  });
}

export function isLinkLocalAddress(address) {
  const a = String(address || '')
    .trim().toLowerCase()
    .replace(/^\[|\]$/g, '')
    .replace(/%.*$/, '');
  // IPv6 link-local is the full fe80::/10 block, whose first hextet spans
  // fe80–febf (the low byte's top two bits are `10`), not just the fe80:
  // prefix — match the whole range so e.g. fe90::/fea0::/febf:: are covered too.
  return /^fe[89ab][0-9a-f]:/.test(a) || /^169\.254\./.test(a);
}

export function isIpLiteral(host) {
  const h = String(host || '').trim().replace(/^\[|\]$/g, '');
  if (!h) return false;
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(h)) return true; // IPv4 dotted-quad
  return h.includes(':'); // any colon → IPv6 literal
}

export function orderProbeAddresses(addresses) {
  const list = Array.isArray(addresses) ? addresses.filter((a) => a && a.address) : [];
  return list
    .map((a, i) => ({ a, i, rank: isLinkLocalAddress(a.address) ? 1 : 0 }))
    .sort((x, y) => (x.rank - y.rank) || (x.i - y.i))
    .map((x) => x.a);
}

export async function resolveProbeCandidates(host, { lookupImpl = dnsLookup } = {}) {
  const h = String(host || '').trim();
  if (!h) return [];
  if (isLoopbackHost(h) || isIpLiteral(h) || typeof lookupImpl !== 'function') return [h];
  try {
    const all = await lookupImpl(h, { all: true });
    const hosts = orderProbeAddresses(Array.isArray(all) ? all : [])
      .map((a) => wsHostPart(encodeIpZoneId(String(a.address))));
    return hosts.length ? hosts : [h];
  } catch {
    return [h];
  }
}

export async function raceProbeCandidates(port, {
  hosts = [],
  token = LOCAL_AGENTIC_TOKEN,
  timeoutMs = AGENTIC_DISCOVERY_TIMEOUT_MS,
  wsProbe = probeAgenticChannel,
  staggerMs = 250,
  pathPrefix = '',
  secure = false,
  headers,
} = {}) {
  const list = Array.isArray(hosts) ? hosts.filter(Boolean) : [];
  if (list.length === 0) return null;
  if (list.length === 1) {
    try {
      return (await wsProbe(port, { host: list[0], token, timeoutMs, pathPrefix, secure, ...(headers ? { headers } : {}) })) ? list[0] : null;
    } catch {
      return null;
    }
  }
  return new Promise((resolve) => {
    let pending = list.length;
    let settled = false;
    const timers = [];
    const done = (host) => {
      if (settled) return;
      settled = true;
      timers.forEach(clearTimeout);
      resolve(host);
    };
    const start = (host) => {
      Promise.resolve()
        .then(() => wsProbe(port, { host, token, timeoutMs, pathPrefix, secure, ...(headers ? { headers } : {}) }))
        .catch(() => false)
        .then((ok) => {
          if (ok) done(host);
          else if (--pending === 0) done(null);
        });
    };
    list.forEach((host, idx) => {
      if (idx === 0) start(host);
      else timers.push(setTimeout(() => start(host), staggerMs * idx));
    });
  });
}

// Worker-side liveness watchdog defaults (jwulf/c8ctl-plugin-nano#144). A
// previously-connected agentic channel that has been `disconnected` for longer
// than the stale threshold — because the client lib's own reconnect never
// brought it back (e.g. a half-open drop after a server restart/crash/partition,
// or a reconnect that keeps failing) — is force-healed: the wedged channel is
// torn down and full discovery + reopen is re-armed, instead of trusting the
// client lib alone. Overridable via NANO_AGENTIC_STALE_MS / NANO_AGENTIC_WATCHDOG_MS.
export const DEFAULT_AGENTIC_STALE_MS = 60_000;
export const DEFAULT_AGENTIC_WATCHDOG_INTERVAL_MS = 15_000;
// #147 presence-keyed staleness. #144's stale trigger keys on a SUSTAINED socket
// drop (`disconnectedSince` ages past the threshold). On a lossy WiFi/NAT link
// that drops `1006` repeatedly, the client lib reconnects and re-announces, but
// each brief reconnect clears the drop clock — so the sustained-drop trigger
// never fires even though presence never actually re-lands on the hub (the
// worker stays absent from the Workers view). The presence-keyed trigger closes
// that gap: a connection only counts as "presence confirmed" once it HOLDS for
// the grace window, so a reconnect that immediately re-drops cannot mask an
// unrecovered presence. When presence has not been confirmed within the stale
// threshold — regardless of transient reconnect flapping — the watchdog forces a
// full re-discovery + reopen. Overridable via NANO_AGENTIC_PRESENCE_STALE_MS /
// NANO_AGENTIC_PRESENCE_GRACE_MS.
export const DEFAULT_AGENTIC_PRESENCE_STALE_MS = DEFAULT_AGENTIC_STALE_MS;
export const DEFAULT_AGENTIC_PRESENCE_GRACE_MS = 5_000;

export function agenticChannelIsStale({
  connected,
  everConnected,
  disconnectedSince,
  now = () => Date.now(),
  staleAfterMs = DEFAULT_AGENTIC_STALE_MS,
}) {
  if (typeof connected !== 'function' || typeof everConnected !== 'function') return false;
  if (!everConnected()) return false; // never opened → the initial connect owns it
  if (connected()) return false; // healthy
  const since = typeof disconnectedSince === 'function' ? disconnectedSince() : null;
  if (since == null) return false; // no recorded drop → nothing to heal
  return now() - since >= staleAfterMs;
}

export function agenticPresenceIsStale({
  everConnected,
  presenceHealthySince,
  now = () => Date.now(),
  staleAfterMs = DEFAULT_AGENTIC_PRESENCE_STALE_MS,
}) {
  if (typeof everConnected !== 'function') return false;
  if (!everConnected()) return false; // never opened → the initial connect owns it
  const since = typeof presenceHealthySince === 'function' ? presenceHealthySince() : null;
  if (since == null) return false; // never confirmed / freshly reset → give the open its grace
  return now() - since >= staleAfterMs;
}

export function jitteredDelay(baseMs, { rand = Math.random } = {}) {
  const b = Number.isFinite(baseMs) && baseMs > 0 ? baseMs : 0;
  if (b === 0) return 0;
  const half = b / 2;
  return Math.round(half + rand() * half);
}

export function makeJitteredReconnectSchedule({ rand = Math.random, timer = setTimeout } = {}) {
  return (fn, ms) => { timer(fn, jitteredDelay(ms, { rand })); };
}

export function normalizeAgenticMessage(x) {
  // Collapse an agentic disconnect/failure detail into the single short string
  // the marker's `agentic.message` field carries (#99 contract). Accepts the
  // close `info` the work channel's onDisconnect passes (transport-dependent
  // shape, e.g. `{ code, reason, local }`), a thrown Error, or a bare string,
  // and returns a human-readable reason or null when there is nothing useful.
  if (x == null) return null;
  if (typeof x === 'string') return x.trim() || null;
  if (x instanceof Error) return x.message ? String(x.message) : String(x);
  if (typeof x === 'object') {
    const reason = typeof x.reason === 'string' ? x.reason.trim() : '';
    const code = x.code != null && x.code !== '' ? String(x.code) : '';
    if (reason && code) return `${reason} (code ${code})`;
    if (reason) return reason;
    if (code) return `close code ${code}`;
    if (x.message) return String(x.message);
    if (x.local === true) return 'closed locally';
    if (x.local === false) return 'connection dropped';
    return null;
  }
  return String(x);
}

export function agenticStateForTarget(target, safeUrl = (u) => u) {
  switch (target?.status) {
    case 'connect': {
      const cfg = target.config || {};
      return {
        status: 'connecting',
        mode: cfg.secure ? 'secure' : 'local',
        url: safeUrl(cfg.url),
        discovered: cfg.discovered || null,
      };
    }
    case 'advisory':
      // Retain the discovery diagnostic so the supervisor can distinguish a
      // missing projects API, a timeout, or a non-Nano endpoint (#99).
      return { status: 'advisory', message: target.message || null };
    case 'off':
    default:
      return { status: 'off' };
  }
}

export function buildActivityPayload({ pid, updatedAt, jobs, engine, agentic, readyAt, ghAuth, watchdogPid, signalReadyAt, drainIdleAt, jobTypeCount, version, drainStartedAt, blocked, engineHealth, transport, servingNothing, discovery }) {
  const jobList = Array.isArray(jobs) ? jobs : [];
  return {
    pid,
    // #467: { reason, sinceMs } while the secret preflight holds the activation
    // loop shut (a required secret is unresolvable); null otherwise.
    // #801: `kind: 'disk'` while the disk gate holds it.
    blocked: blocked && blocked.blocked ? { reason: String(blocked.reason || ''), sinceMs: Number.isFinite(blocked.sinceMs) ? blocked.sinceMs : null, ...(blocked.kind === 'disk' ? { kind: 'disk' } : {}) } : null,
    // #543: engine reachability { state: 'reachable'|'unreachable', sinceMs,
    // consecutiveFailures, lastSuccessAt, lastError }; null when not tracked.
    engineHealth: engineHealth && typeof engineHealth === 'object' ? engineHealth : null,
    // #548: the job transport actually in use ('falcon' | 'rest'); null until selected.
    transport: transport === 'falcon' || transport === 'rest' ? transport : null,
    updatedAt,
    busy: jobList.some((j) => j && !j.settlementPending),
    jobs: jobList,
    engine: engine ?? null,
    agentic,
    // When the worker's activation loop has started (it has imported, built its
    // SDK client and begun leasing), the producer stamps this; null until then.
    // The supervisor's rolling reload gates on it (a spawn/PID is not readiness).
    readyAt: readyAt ?? null,
    // #309 review: stamped once this worker's SIGUSR2 handler is INSTALLED —
    // independent of leasing readiness (`readyAt` needs a nonempty poll set, so
    // a healthy `--auto` worker with no deployed types never stamps it). The
    // daemon-upgrade handoff gates its retarget SIGUSR2 on THIS, not readyAt.
    signalReadyAt: signalReadyAt ?? null,
    // #339 review: stamped only while DRAINING with no local in-flight job — the
    // worker's explicit idle acknowledgement the daemon's wedge escalation requires.
    drainIdleAt: drainIdleAt ?? null,
    // #293: the cached gh auth token's observable identity — { present,
    // fingerprint, scopes, since, ageMs, lastCheckAgoMs }, NEVER the value — so
    // `supervisor status` can show the credential's age/scopes per worker. Null
    // on a worker that has not primed the cache yet (or predates the field).
    ghAuth: ghAuth ?? null,
    // #309: the daemon pid this worker's parent-death watchdog currently guards.
    // A rolling daemon upgrade SIGUSR2s each worker to RETARGET that watchdog at
    // the successor daemon before the old one exits; the old daemon waits
    // (bounded) for this stamp to name the successor — the ack that the worker
    // survives the handoff — so it never exits while a worker would still read
    // the (expected) reparent-to-init as an orphan event and self-reap.
    watchdogPid: Number.isInteger(watchdogPid) ? watchdogPid : null,
    // #340: how many job types this worker is actually polling — the rolling
    // reload counts a replacement ready only when it polls at least one.
    // Omitted (key absent) when unknown, so older readers fall back to readyAt.
    ...(Number.isInteger(jobTypeCount) && jobTypeCount >= 0 ? { jobTypeCount } : {}),
    // #340: the plugin code version this worker process loaded, so `status` can
    // show old-code vs new-code workers during a roll.
    version: typeof version === 'string' && version ? version : null,
    // #340: when this worker began a graceful drain (null while serving).
    drainStartedAt: Number.isFinite(drainStartedAt) ? drainStartedAt : null,
    // #333: { jobTypes, deployed } when none of the polled job types is a deployed
    // agent job type (a non-`--auto` worker serving nothing); null otherwise.
    // Omitted (key absent) when the worker serves something or the state is unknown.
    // #453: `--auto` discovery is not complete yet: { state: 'partial'|'failed', read, total }.
    // Absent once a pass has read every definition.
    ...(discovery ? { discovery } : {}),
    ...(servingNothing && Array.isArray(servingNothing.jobTypes) ? { servingNothing: { jobTypes: servingNothing.jobTypes, deployed: Array.isArray(servingNothing.deployed) ? servingNothing.deployed : [] } } : {}),
  };
}
