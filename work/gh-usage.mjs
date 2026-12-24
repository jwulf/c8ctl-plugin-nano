// Issue #553: per-call GitHub usage of the agents' brokered `gh` calls, shipped to nwf.
//
// The nwf fleet shares one user's GitHub quota (GraphQL 5,000 points/hour). nwf measures the
// pool and its own calls (nano-workforce #1345); the agents' share is only visible here, because
// every agent `gh` call goes through the broker (`gh-broker.mjs`). For each brokered call the
// broker reports one record of the wire contract `githubUsage.agentCalls` (nwf `app/contracts.ts`):
//
//   { ts, host, worker, jobType, jobKey?, repo?, command, pool, exitCode, rateLimited, durationMs, cost? }
//
//   ghCommandClass    — normalised command class (`pr view`, `api graphql`, `api rest`), never raw args
//   ghCommandPool     — the pool it spends (`core` for REST `gh api`, `graphql` otherwise, `none`)
//   isRateLimitedText — rate-limit detection from the gh stderr / exit
//   createGhUsageReporter — bounded buffer + batched POST with backoff; never blocks or fails the call
//
// gh-broker.mjs is copied beside the shim (with only gh-broker-attribution.mjs), so it imports nothing from here: the worker
// passes a `usage` hook (`reporter.begin`) into `startGhBroker`.
import { hostname } from 'node:os';
import { parseArgs, valueFlagsFor } from '../gh-broker.mjs';

/** The ingest route on the agentic surface (nwf operation `ingestGithubAgentCalls`). */
export const GH_USAGE_PATH = '/app/api/agentic/github-usage';
export const GH_USAGE_BATCH_MAX = 200;
export const GH_USAGE_FLUSH_MS = 60_000;
export const GH_USAGE_BUFFER_MAX = 5_000;
export const GH_USAGE_BACKOFF_MAX_MS = 10 * 60_000;
export const GH_USAGE_AUTH_TIMEOUT_MS = 3_000;
export const GH_USAGE_POST_TIMEOUT_MS = 15_000;
export const GH_USAGE_DRAIN_DEFAULT_MS = 5_000;
/** Cost is sampled (rate_limit read after an isolated call) once every N isolated calls. */
export const GH_USAGE_COST_SAMPLE_EVERY = 10;
/** A cost baseline older than this is not used (other clients' spend would dominate). */
export const GH_USAGE_BASELINE_MAX_AGE_MS = 120_000;

const WORD = /^[a-z][a-z-]*$/;
// gh command groups that take a subcommand verb. Any other command is a leaf: no verb is read.
const GH_GROUPS = new Set([
  'agent-task', 'alias', 'attestation', 'auth', 'cache', 'codespace', 'config', 'discussion', 'event', 'extension', 'ext',
  'gist', 'gpg-key', 'issue', 'label', 'org', 'pr', 'preview', 'project', 'release', 'repo', 'ruleset',
  'run', 'search', 'secret', 'ssh-key', 'variable', 'workflow',
]);
/** `graphql`, `/graphql`, or an absolute URL whose pathname ends in `/graphql` (query ignored). */
function isGraphqlEndpoint(a) {
  if (a === 'graphql' || /^\/?graphql(\?|$)/.test(a)) return true;
  if (!/^https?:\/\//i.test(a)) return false;
  try { return /\/graphql\/?$/.test(new URL(a).pathname); } catch { return false; }
}
// Pool table, mirroring nwf `app/githubUsage.ts` (the one per-command-class pool table).
const REST_GROUPS = new Set(['run', 'workflow', 'cache', 'release', 'gist', 'secret', 'variable', 'ruleset', 'ssh-key', 'gpg-key', 'attestation', 'codespace']);
const REST_COMMANDS = new Set(['pr diff']);
const GRAPHQL_COMMANDS = new Set(['release list', 'gist list', 'ruleset list']);
// gh global/value flags that may precede the command word (`-R o/r pr view`).
const LEADING_VALUE_FLAGS = new Set(['-R', '--repo', '--hostname']);

/**
 * Normalised command class of a gh argv: `<command> <verb>` (`pr view`, `issue comment`),
 * `api graphql` / `api rest` for `gh api`, `version`, else `other`. Only words matching
 * `[a-z][a-z-]*` survive, so no argument value (number, body, path, token) can leak.
 */
export function ghCommandClass(argv) {
  const args = Array.isArray(argv) ? argv.filter((a) => typeof a === 'string') : [];
  let i = 0;
  while (i < args.length && args[i].startsWith('-')) {
    if (args[i] === '--version') return 'version';
    i += LEADING_VALUE_FLAGS.has(args[i]) ? 2 : 1;
  }
  const first = args[i];
  if (!first || !WORD.test(first)) return 'other';
  if (first === 'version') return 'version';
  if (first === 'api') return args.slice(i + 1).some(isGraphqlEndpoint) ? 'api graphql' : 'api rest';
  // A leaf command (`status`, `browse`, …) has no verb: its positionals are arguments, never class.
  if (!GH_GROUPS.has(first)) return first;
  // The broker keeps `gh pr -R o/r view 1` in that order: skip interspersed repo/host flags
  // (`-R x`, `--repo x`, `--repo=x`, `-Rx`, `--hostname[=]x`) before reading the verb.
  let j = i + 1;
  while (j < args.length && args[j].startsWith('-')) {
    const a = args[j];
    if (LEADING_VALUE_FLAGS.has(a)) j += 2;
    else if (/^(--repo|--hostname)=/.test(a) || /^-R./.test(a)) j += 1;
    else break;
  }
  const verb = args[j];
  return verb && WORD.test(verb) ? `${first} ${verb}` : first;
}

const REPO_NAME = /^[A-Za-z0-9_.-]+$/;
const isPlaceholder = (s) => /^(\{owner\}|\{repo\}|:owner|:repo)$/.test(s);
/** `o/r`, `host/o/r` or a github.com URL → `o/r`; null when it is not one repository. */
function repoOfRef(ref) {
  if (typeof ref !== 'string' || !ref) return null;
  const url = /^https?:\/\/(?:www\.)?github\.com\/([^/?#\s]+)\/([^/?#\s]+)/i.exec(ref);
  let o; let r;
  if (url) [, o, r] = url;
  else if (/^https?:/i.test(ref)) return null;
  else {
    const parts = ref.split('/');
    if (parts.length === 2) [o, r] = parts;
    else if (parts.length === 3 && parts[0].toLowerCase() === 'github.com') [, o, r] = parts;
    else return null;
  }
  r = r.replace(/\.git$/, '');
  return REPO_NAME.test(o) && REPO_NAME.test(r) ? `${o}/${r}` : null;
}

const URL_SELECTOR_GROUPS = new Set(['pr', 'issue', 'repo', 'release', 'run', 'workflow']);

/**
 * The repository a brokered gh call actually targets, for usage attribution: an explicit
 * `-R/--repo`, a github.com URL argument, a `gh api repos/<o>/<r>/…` endpoint, or the
 * `o/r` positional of `gh repo <verb>`. `{owner}/{repo}` placeholders and calls with no
 * explicit target fall back to `defaultRepo` (the workspace repo); a `gh api` call to a
 * non-repository endpoint (`/user`, `graphql`, …) has no repository → null, so usage is
 * never attributed to the wrong repo.
 */
export function ghCallTargetRepo(argv, defaultRepo = null) {
  const args = Array.isArray(argv) ? argv.filter((a) => typeof a === 'string') : [];
  const fallback = defaultRepo ? String(defaultRepo) : null;
  const command = ghCommandClass(args);
  // Value-aware, like the broker: a flag VALUE (`--body https://…`, `--title --repo=x`) is
  // never read as a repository option or a selector positional.
  const { flags, positionals } = parseArgs(args, valueFlagsFor(command.startsWith('api') ? 'api' : command));
  const repoFlag = flags.find((f) => f.name === '-R' || f.name === '--repo');
  const flagRepo = repoFlag ? (repoOfRef(typeof repoFlag.value === 'string' ? repoFlag.value : '') || null) : undefined;
  // Positionals after the command words (`pr view <sel>`, `api <endpoint>`).
  const words = command.startsWith('api') ? 1 : command.split(' ').length;
  const operands = positionals.slice(words);
  if (command.startsWith('api')) {
    if (flagRepo !== undefined) return flagRepo;
    if (command === 'api graphql') {
      return fallback && flags.some((f) => typeof f.value === 'string' && /\{owner\}|\{repo\}/.test(f.value)) ? fallback : null;
    }
    const m = /^\/?repos\/([^/?#\s]+)\/([^/?#\s]+)/.exec(operands[0] || '');
    if (!m) return null;
    // Resolve each placeholder against the default repo (as gh does); a placeholder without a
    // default repo is unattributable.
    const [dOwner, dName] = fallback ? fallback.split('/') : [];
    const owner = isPlaceholder(m[1]) ? (/owner/.test(m[1]) ? dOwner : dName) : m[1];
    const name = isPlaceholder(m[2]) ? (/repo/.test(m[2]) ? dName : dOwner) : m[2];
    if (!owner || !name) return null;
    return repoOfRef(`${owner}/${name}`);
  }
  // Only a command's selector (its first operand) names the target: a URL or, for `repo <verb>`, `o/r`.
  // A URL selector names the repo the call acts on and wins over a (possibly shim-inserted) -R.
  // Only for commands whose first operand IS a selector (pr/issue/repo/…): a `search` query that
  // looks like a URL is search text, so there the -R/--repo restriction still wins.
  const sel = operands[0];
  const urlWins = URL_SELECTOR_GROUPS.has(command.split(' ')[0]);
  if (typeof sel === 'string') {
    if (/^https?:\/\//i.test(sel) && (urlWins || flagRepo === undefined)) { const r = repoOfRef(sel); if (r) return r; }
    else if (flagRepo === undefined && command.startsWith('repo ')) { const r = repoOfRef(sel); if (r) return r; }
  }
  if (flagRepo !== undefined) return flagRepo;
  return fallback;
}

/** The quota pool a command class spends, per nwf's table: REST `gh api` + REST-backed porcelain → core; else graphql. */
export function ghCommandPool(command) {
  if (command === 'version' || command === 'other') return 'none';
  if (command === 'api rest' || REST_COMMANDS.has(command)) return 'core';
  if (GRAPHQL_COMMANDS.has(command)) return 'graphql';
  return REST_GROUPS.has(command.split(' ')[0]) ? 'core' : 'graphql';
}

const RATE_LIMIT_RE = /API rate limit (exceeded|already exceeded)|secondary rate limit|\bRATE_LIMITED\b|rate limit exceeded/i;
/** True when gh's stderr (or stdout, for `gh api` error bodies) says the call was rate limited. */
export function isRateLimitedText(...texts) {
  return texts.some((t) => typeof t === 'string' && RATE_LIMIT_RE.test(t));
}

/** `used` per pool from a `gh api rate_limit` body, or null. */
export function parseRateLimit(text) {
  try {
    const res = JSON.parse(text)?.resources;
    if (!res || typeof res !== 'object') return null;
    const out = {};
    for (const [k, v] of Object.entries(res)) if (Number.isFinite(v?.used)) out[k] = { used: v.used, reset: v.reset };
    return out;
  } catch { return null; }
}

/** One compact debug line per call (supervisor log), no args. */
export function usageLogLine(r) {
  return `[gh-usage] ${r.jobType}${r.jobKey ? ` job ${r.jobKey}` : ''} ${r.command} pool=${r.pool} exit=${r.exitCode}${r.rateLimited ? ' RATE-LIMITED' : ''} ${r.durationMs}ms${r.cost != null ? ` cost=${r.cost}` : ''}${r.repo ? ` ${r.repo}` : ''}`;
}

/**
 * The ingest URL, or null when reporting is disabled (`NANO_GH_USAGE=off` wins over every URL):
 * `NANO_GH_USAGE_URL` verbatim, else `<agentic base><routing prefix>/app/api/agentic/github-usage`.
 * The base's path is kept as a routing prefix (a tunnel hub is `…/console/app-view/<project>`),
 * minus a trailing `/agentic` (the WS endpoint suffix).
 */
export function ghUsageUrl(agenticUrl, env = process.env) {
  if (!ghUsageEnabled(env)) return null;
  if (env.NANO_GH_USAGE_URL) return env.NANO_GH_USAGE_URL;
  if (!agenticUrl) return null;
  try {
    const u = new URL(agenticUrl);
    if (u.protocol === 'ws:') u.protocol = 'http:';
    else if (u.protocol === 'wss:') u.protocol = 'https:';
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return null;
    const prefix = u.pathname.replace(/\/+$/, '').replace(/\/agentic$/, '');
    return `${u.origin}${prefix}${GH_USAGE_PATH}`;
  } catch { return null; }
}

/** `NANO_GH_USAGE=off` disables reporting (local debug lines still go to the log). */
export function ghUsageEnabled(env = process.env) {
  return !/^(0|off|false|no)$/i.test(String(env.NANO_GH_USAGE ?? ''));
}

/**
 * Worker-wide reporter. `begin(meta)` is called by the broker when a gh call starts and returns
 * `end({ argv, exitCode, stderr, stdout, sample })`. Nothing here is awaited on the call path and
 * every failure is swallowed: reporting never changes what the agent sees.
 */
export function createGhUsageReporter({
  url = null, secret = '', authHeaders = null, worker = 'worker', host = hostname(), logger = console,
  fetchImpl = globalThis.fetch, batchMax = GH_USAGE_BATCH_MAX, flushMs = GH_USAGE_FLUSH_MS,
  bufferMax = GH_USAGE_BUFFER_MAX, backoffMaxMs = GH_USAGE_BACKOFF_MAX_MS,
  costSampleEvery = GH_USAGE_COST_SAMPLE_EVERY, now = () => Date.now(),
  setTimer = (fn, ms) => { const t = setTimeout(fn, ms); t.unref?.(); return t; }, clearTimer = clearTimeout,
  authTimeoutMs = GH_USAGE_AUTH_TIMEOUT_MS, postTimeoutMs = GH_USAGE_POST_TIMEOUT_MS,
} = {}) {
  // Aborted by stop() when its deadline passes: cancels the in-flight auth lookup and POST.
  const stopCtl = new AbortController();
  // Aborted as soon as stop() starts: kills every pending cost-sample child (it is finalized without cost).
  const sampleCtl = new AbortController();
  // Resolve engine auth headers, bounded: a hung resolver (or a stop deadline) yields no headers
  // (fail open, the same as a throwing resolver) so the in-flight POST always settles.
  const boundedAuth = (dest) => {
    if (typeof authHeaders !== 'function') return Promise.resolve(undefined);
    return new Promise((resolve) => {
      let t = null;
      const done = (v) => { if (t) clearTimeout(t); stopCtl.signal.removeEventListener('abort', onAbort); resolve(v); };
      const onAbort = () => done(undefined);
      if (stopCtl.signal.aborted) return done(undefined);
      stopCtl.signal.addEventListener('abort', onAbort, { once: true });
      t = setTimeout(() => { logger.debug?.(`[gh-usage] auth header lookup exceeded ${authTimeoutMs}ms; posting without engine auth`); done(undefined); }, authTimeoutMs);
      // Kept ref'd: a hung lookup holds no handle, so an unref'd timeout could let the loop exit
      // before it fires. Bounded and cleared on settle.
      Promise.resolve().then(() => authHeaders(dest, { signal: stopCtl.signal })).then(done, () => done(undefined));
    });
  };
  const postSignal = () => {
    const parts = [stopCtl.signal, AbortSignal.timeout?.(postTimeoutMs)].filter(Boolean);
    return AbortSignal.any ? AbortSignal.any(parts) : parts[parts.length - 1];
  };
  const buffer = [];
  let dropped = 0; let sent = 0; let failures = 0; let backoffUntil = 0;
  let timer = null; let inflightPost = null; let stopped = false;
  let inflightBatch = null; let abandonedBatch = null; // the POSTing batch; the one stop() wrote off
  let inflight = 0; let callsSinceBaseline = 0; let isolatedCount = 0;
  let baseline = null; // { at, pools, scope } — scope = the job whose broker (credential) read it
  let generation = 0; // monotonic count of calls begun (survives a pending sample)
  const pendingSamples = new Set();

  const push = (rec) => {
    buffer.push(rec);
    while (buffer.length > bufferMax) { buffer.shift(); dropped++; }
    if (buffer.length >= batchMax) void flush();
    else schedule();
  };
  const schedule = (ms = flushMs) => {
    if (timer || stopped || !url) return;
    timer = setTimer(() => { timer = null; void flush(); }, ms);
  };
  const flush = () => {
    if (inflightPost) return inflightPost;
    if (!url || !fetchImpl || buffer.length === 0) return Promise.resolve();
    if (now() < backoffUntil) { schedule(backoffUntil - now()); return Promise.resolve(); }
    const batch = buffer.splice(0, batchMax);
    // Pin the destination: setUrl() may run while auth is awaited, and headers resolved for one
    // origin must never be sent to another.
    const dest = url;
    inflightBatch = batch;
    inflightPost = (async () => {
      let ok = false;
      try {
        // Engine auth for an app-view target behind an authenticated engine. The resolver owns the
        // same-origin gate (no engine credentials to a foreign override URL); it is fail-open.
        let auth;
        try { auth = await boundedAuth(dest); } catch { auth = undefined; }
        const res = await fetchImpl(dest, {
          method: 'POST',
          headers: { ...(auth && typeof auth === 'object' ? auth : {}), 'content-type': 'application/json', ...(secret ? { 'x-hook-secret': secret } : {}) },
          body: JSON.stringify({ records: batch }),
          signal: postSignal(),
          // Never follow redirects: fetch would forward x-hook-secret / engine auth to the
          // redirect target, which was never validated. A 3xx is a failed POST (backoff).
          redirect: 'manual',
        });
        // 4xx other than 408/429 will not get better by retrying: drop the batch.
        ok = res.ok || (res.status >= 400 && res.status < 500 && res.status !== 408 && res.status !== 429);
        if (abandonedBatch === batch) { /* written off by stop()'s deadline: already counted */ } else if (res.ok) {
          sent += batch.length;
          const body = await res.json().catch(() => null);
          if (body?.rejected?.length) logger.debug?.(`[gh-usage] nwf rejected ${body.rejected.length} record(s): ${body.rejected[0]?.error ?? ''}`);
        } else if (ok) {
          dropped += batch.length;
          logger.debug?.(`[gh-usage] nwf ingest refused the batch (HTTP ${res.status}); dropped ${batch.length}`);
        }
      } catch { ok = false; }
      if (abandonedBatch === batch) { /* stop() dropped and logged it: never requeue after stop */ } else if (ok) { failures = 0; backoffUntil = 0; } else {
        // Requeue at the front (oldest first), still bounded.
        buffer.unshift(...batch);
        while (buffer.length > bufferMax) { buffer.shift(); dropped++; }
        failures++;
        backoffUntil = now() + Math.min(backoffMaxMs, flushMs * 2 ** Math.min(failures - 1, 10));
      }
    })().finally(() => {
      inflightPost = null; inflightBatch = null;
      if (buffer.length && !stopped) schedule(failures === 0 ? (buffer.length >= batchMax ? 0 : flushMs) : Math.max(0, backoffUntil - now()));
    });
    return inflightPost;
  };

  const sampleCost = async (rec, sample, scope) => {
    const genAtStart = generation;
    const sinceAtStart = callsSinceBaseline;
    try {
      const pools = parseRateLimit(await sample({ signal: sampleCtl.signal }));
      if (!pools) return;
      // Calls begun while the sample was pending may already be in `pools`: they stay counted
      // against the new baseline, and they make this measurement unclean.
      const startedDuring = generation - genAtStart;
      const prev = baseline;
      // Each job's broker may use a different GitHub credential: never diff counters across jobs.
      const clean = startedDuring === 0 && prev && prev.scope === scope && sinceAtStart === 1 && now() - prev.at <= GH_USAGE_BASELINE_MAX_AGE_MS;
      // A baseline read while another call was running is mid-call: never measure against it.
      baseline = startedDuring === 0 ? { at: now(), pools, scope } : null; callsSinceBaseline = startedDuring;
      if (!clean) return;
      baseline = null; // measured: the next measurement waits for the next due sample
      const a = prev.pools[rec.pool]; const b = pools[rec.pool];
      if (a && b && a.reset === b.reset && b.used >= a.used) rec.cost = b.used - a.used;
    } catch { /* best effort */ }
  };

  const begin = (meta = {}) => {
    const start = now();
    inflight++; callsSinceBaseline++; generation++;
    let overlapped = inflight > 1;
    const mark = () => { overlapped = true; };
    marks.add(mark);
    if (overlapped) for (const m of marks) m();
    let done = false;
    return ({ argv, exitCode, stderr = '', stdout = '', sample = null } = {}) => {
      if (done) return; done = true;
      try {
        inflight--; marks.delete(mark);
        const command = ghCommandClass(argv);
        const rec = {
          ts: new Date(start).toISOString(), host, worker, jobType: meta.jobType || 'unknown',
          ...(meta.jobKey != null ? { jobKey: String(meta.jobKey) } : {}),
          ...((r) => (r ? { repo: r } : {}))(ghCallTargetRepo(argv, meta.repo)),
          command, pool: ghCommandPool(command),
          exitCode: Number.isInteger(exitCode) ? exitCode : 1,
          rateLimited: isRateLimitedText(stderr, exitCode !== 0 ? stdout : ''),
          durationMs: Math.max(0, now() - start),
        };
        // Idempotent: stop() finalizes a record whose cost sample is still pending (without cost),
        // and the sample's late completion must not log or enqueue it again.
        let finished = false;
        const finish = () => { if (finished) return; finished = true; logger.debug?.(usageLogLine(rec)); if (url && !stopped) push(rec); };
        const isolated = !overlapped && inflight === 0 && rec.pool !== 'none';
        const scope = meta.jobKey != null ? String(meta.jobKey) : null;
        if (isolated && typeof sample === 'function' && costSampleEvery > 0 && (isolatedCount++ % costSampleEvery === 0 || (baseline && baseline.scope === scope && callsSinceBaseline === 1 && now() - baseline.at <= GH_USAGE_BASELINE_MAX_AGE_MS))) {
          const entry = { finish };
          pendingSamples.add(entry);
          sampleCost(rec, sample, scope).finally(() => { pendingSamples.delete(entry); finish(); });
        } else finish();
      } catch { /* never affects the call */ }
    };
  };
  const marks = new Set();

  return {
    begin,
    flush,
    /** Point reporting at a (re)discovered ingest URL; null disables shipping. */
    setUrl(next) { url = next || null; if (url && buffer.length) schedule(); },
    get url() { return url; },
    /**
     * Drain: wait for pending cost samples, then flush batch after batch until the buffer is
     * empty or a POST fails. Bounded by `deadlineMs` (tie it to the worker shutdown deadline):
     * when it passes, the in-flight auth lookup and POST are aborted through an AbortSignal and
     * the records still buffered are dropped and logged. Never throws; always settles.
     */
    async stop({ deadlineMs = GH_USAGE_DRAIN_DEFAULT_MS } = {}) {
      let timedOut = false; let t = null;
      const deadline = new Promise((r) => {
        t = setTimeout(() => { timedOut = true; stopCtl.abort(); r(); }, Math.max(0, deadlineMs));
        // Kept ref'd on purpose: the deadline must fire even when the only pending work is a
        // hung promise holding no handle (an unref'd timer would let the event loop exit first).
        // It is bounded and always cleared below.
      });
      const drain = (async () => {
        // Never wait for a cost sample (it may outlive the whole shutdown budget): finalize each
        // pending record now, without cost, so it is shipped (or counted as dropped) with the rest.
        sampleCtl.abort();
        for (const e of [...pendingSamples]) { pendingSamples.delete(e); try { e.finish(); } catch { /* best effort */ } }
        stopped = true;
        if (timer) { clearTimer(timer); timer = null; }
        try {
          await inflightPost;
          backoffUntil = 0;
          while (buffer.length && url && !timedOut) {
            const before = failures;
            const n = buffer.length;
            await flush();
            if (failures > before || buffer.length >= n) break;
          }
        } catch { /* best effort */ }
      })();
      try { await Promise.race([drain, deadline]); } catch { /* best effort */ }
      clearTimeout(t);
      stopped = true;
      if (timer) { clearTimer(timer); timer = null; }
      if (timedOut) stopCtl.abort();
      // A batch still POSTing at the deadline is written off too (its fetch was just aborted).
      const lost = timedOut && inflightBatch ? inflightBatch.length : 0;
      if (lost) abandonedBatch = inflightBatch;
      const left = buffer.length + lost;
      if (left) {
        buffer.length = 0; dropped += left;
        try { logger.warn?.(`[gh-usage] ${timedOut ? `shutdown deadline (${deadlineMs}ms) passed` : 'drain ended'}: dropped ${left} usage record(s)${lost ? ` (${lost} in flight)` : ''}`); } catch { /* never throws */ }
      }
    },
    stats: () => ({ buffered: buffer.length, dropped, sent, failures }),
  };
}
