// Issue #505: agent workspaces are partial clones (`--filter=blob:none`). Inside the job
// sandbox git has no credentials, so any command that needs a blob the clone never
// downloaded (rebase, merge, `git diff origin/<base>...HEAD`) fails when git tries to
// lazy-fetch it from the promisor remote. Before the agent sees the workspace (and again
// after every brokered `git fetch`), the HOST downloads, in a few batched fetches, every
// blob of the trees those commands need: HEAD, `origin/<base>` and their merge base.
//
// `hydratePartialClone` is a generator that YIELDS each git step as
// `{ kind: 'local' | 'fetch', args }` and receives its runGit-shaped result
// (`{ status, stdout, stderr }`), so the same logic runs synchronously during provisioning
// (`runHydrateSync`) and asynchronously in the git broker (`runHydrateAsync`). `local`
// steps need no network and must run with GIT_NO_LAZY_FETCH=1; `fetch` steps are the args
// AFTER `git fetch` and run with the host credential.

import { readRegularFileNoFollow } from './fetch-head-isolation.mjs';
import { readFileSync } from 'node:fs';

/** Blob ids per `git fetch origin <oid>…` call (bounded argv). */
export const HYDRATE_FETCH_CHUNK = 256;

/**
 * Issue #803: config every fetch of explicit blob ids needs (git's own lazy fetch pins it too). With
 * normal negotiation the client sends `have <commit>` for its local history, and a server that
 * answers from reachability bitmaps (GitHub) then leaves out every requested blob reachable from
 * those commits, although this clone never got them: "did not send all necessary objects".
 */
export const NO_HAVES_CONFIG = Object.freeze(['fetch.negotiationAlgorithm', 'noop']);
export const NO_HAVES_ARGS = Object.freeze(['-c', NO_HAVES_CONFIG.join('=')]);

export const isRefName = (s) => typeof s === 'string' && s.trim() !== '' && !s.startsWith('-') && !/[\s\0~^:?*[\\]|\.\.|@\{/.test(s);

/**
 * refs: extra commits to hydrate besides HEAD (ref names or shas). base: the base branch name;
 * `refs/remotes/origin/<base>` and merge-base(HEAD, it) are hydrated too, and with
 * `fetchBase` the base is fetched into that ref first when the (single-branch) clone lacks it.
 * Returns { skipped?, tips, missing, fetched, errors }.
 */
/** Output cap for the object listings: they print every object of a tree, which outgrows spawnSync's 1 MiB default on large repos (ENOBUFS). */
export const HYDRATE_LIST_MAX_BUFFER = 256 * 1024 * 1024;

/** Cap on extra tips (refs + fetched tips) hydrated per call, so one huge fetch can't fan out unbounded. */
export const HYDRATE_MAX_TIPS = 32;

export function* hydratePartialClone({ refs = [], base = null, fetchBase = false, remote = 'origin', chunk = HYDRATE_FETCH_CHUNK } = {}) {
  // Blobs are downloaded from `remote` (the remote the caller holds credentials/pins for); the base
  // branch is only fetched from origin.
  if (!isRefName(remote)) remote = 'origin';
  const out = { tips: [], missing: 0, fetched: 0, errors: [] };
  const promisor = yield { kind: 'local', args: ['config', '--get', 'remote.origin.promisor'] };
  if (promisor?.status !== 0 || String(promisor.stdout || '').trim().toLowerCase() !== 'true') return { ...out, skipped: 'not a partial clone' };
  const baseRef = isRefName(base) ? `refs/remotes/origin/${base}` : null;
  if (baseRef && fetchBase && remote === 'origin') {
    const have = yield { kind: 'local', args: ['rev-parse', '--verify', '--quiet', `${baseRef}^{commit}`] };
    if (have?.status !== 0) {
      const f = yield { kind: 'fetch', args: ['--no-tags', 'origin', `+refs/heads/${base}:${baseRef}`] };
      if (f?.status !== 0) out.errors.push(`fetch of base ${base} failed: ${lastLine(f)}`);
    }
  }
  const resolve = function* (ref) {
    const r = yield { kind: 'local', args: ['rev-parse', '--verify', '--quiet', `${ref}^{commit}`] };
    return r?.status === 0 ? String(r.stdout || '').trim() || null : null;
  };
  const tips = new Set();
  const head = yield* resolve('HEAD');
  if (head) tips.add(head);
  for (const ref of refs.slice(0, HYDRATE_MAX_TIPS)) if (isRefName(ref)) { const s = yield* resolve(ref); if (s) tips.add(s); }
  const baseSha = baseRef ? yield* resolve(baseRef) : null;
  let mergeBase = '';
  if (baseSha) {
    tips.add(baseSha);
    if (head) {
      const mb = yield { kind: 'local', args: ['merge-base', head, baseSha] };
      mergeBase = mb?.status === 0 ? String(mb.stdout || '').trim().split('\n')[0] : '';
      if (mergeBase) tips.add(mergeBase);
    }
  }
  out.tips = [...tips];
  if (!out.tips.length) return out;
  const missingOf = (r) => String(r?.stdout || '').split('\n').map((l) => l.trim()).filter((l) => /^\?[0-9a-f]{40,64}$/.test(l)).map((l) => l.slice(1));
  // The objects of each tip's tree only (`--no-walk`: no history); missing ones print as `?<oid>`.
  const rl = yield { kind: 'local', args: ['rev-list', '--objects', '--no-object-names', '--missing=print', '--no-walk', ...out.tips] };
  if (rl?.status !== 0) { out.errors.push(`listing missing objects failed: ${lastLine(rl)}`); return out; }
  const missingSet = new Set(missingOf(rl));
  // A rebase replays every commit in merge-base..HEAD and reads their intermediate blob versions,
  // so hydrate that (bounded: the branch's own commits) range too.
  if (head && mergeBase && mergeBase !== head) {
    const rr = yield { kind: 'local', args: ['rev-list', '--objects', '--no-object-names', '--missing=print', head, `^${mergeBase}`] };
    if (rr?.status !== 0) out.errors.push(`listing missing objects of the branch commits failed: ${lastLine(rr)}`);
    else for (const o of missingOf(rr)) missingSet.add(o);
  }
  // A default rebase also reads the upstream commits (merge-base..base) to drop already-applied
  // patches, so a blob an upstream commit changed twice is needed even though no tip holds it.
  if (baseSha && mergeBase && mergeBase !== baseSha) {
    const ru = yield { kind: 'local', args: ['rev-list', '--objects', '--no-object-names', '--missing=print', baseSha, `^${mergeBase}`] };
    if (ru?.status !== 0) out.errors.push(`listing missing objects of the upstream commits failed: ${lastLine(ru)}`);
    else for (const o of missingOf(ru)) missingSet.add(o);
  }
  const missing = [...missingSet];
  out.missing = missing.length;
  for (let i = 0; i < missing.length; i += chunk) {
    const part = missing.slice(i, i + chunk);
    const f = yield { kind: 'fetch', noHaves: true, args: ['--no-tags', '--no-write-fetch-head', '--recurse-submodules=no', remote, ...part] };
    if (f?.status === 0) out.fetched += part.length;
    else out.errors.push(`fetching ${part.length} blob(s) failed: ${gitStderrText(f)}`);
  }
  return out;
}

/**
 * Every stderr line of a failed git step on one line, URL userinfo stripped (issue #803: git names the
 * cause before its last line). Over `max`, the end is cut.
 */
export function gitStderrText(r, max = 2000) {
  if (r?.timedOut) return 'timed out';
  const text = redactUrlUserinfo(String(r?.stderr || '').split('\n').map((l) => l.trim()).filter(Boolean).join(' | ')) || `exit ${r?.status ?? 'null'}`;
  return text.length > max ? `${text.slice(0, max)}…` : text;
}

function lastLine(r) {
  if (r?.timedOut) return 'timed out';
  const lines = String(r?.stderr || '').split('\n').map((l) => l.trim()).filter(Boolean);
  // Git stderr can echo an author-supplied `https://user:TOKEN@host/...` URL: strip userinfo.
  return redactUrlUserinfo(lines[lines.length - 1] || `exit ${r?.status ?? 'null'}`).slice(0, 300);
}

/** Remove the userinfo of every `scheme://user[:pass]@` URL in text. Pure. */
export function redactUrlUserinfo(text) {
  return String(text ?? '').replace(/([a-z][a-z0-9+.-]*:\/\/)[^@/\s]+@/gi, '$1***@');
}

/**
 * Drive hydratePartialClone with synchronous runners `{ local(args), fetch(args, { noHaves }) }`; a
 * `noHaves` fetch must run with NO_HAVES_CONFIG.
 */
export function runHydrateSync(gen, { local, fetch }) {
  let step = gen.next();
  while (!step.done) step = gen.next(step.value.kind === 'fetch' ? fetch(step.value.args, { noHaves: !!step.value.noHaves }) : local(step.value.args));
  return step.value;
}

/** Async driver (the broker path never blocks the worker's event loop on a fetch). */
export async function runHydrateAsync(gen, { local, fetch }) {
  let step = gen.next();
  while (!step.done) step = gen.next(await (step.value.kind === 'fetch' ? fetch(step.value.args, { noHaves: !!step.value.noHaves }) : local(step.value.args)));
  return step.value;
}

/** One-line log form of a hydrate result. */
export function describeHydrate(r) {
  if (!r) return 'not run';
  if (r.skipped) return `skipped (${r.skipped})`;
  const s = `${r.fetched}/${r.missing} missing blob(s) fetched for ${r.tips.length} commit(s)`;
  return r.errors.length ? `${s}; ${r.errors.join('; ')}` : s;
}

/**
 * The broker's `git fetch` (issue #505): run the agent's fetch with the host credential
 * (`fetch(args)` → runGit-shaped result, e.g. brokeredAgentPush with verb 'fetch'), then hydrate
 * HEAD / origin/<base> / their merge base so the agent's next rebase/merge/diff needs no lazy
 * download. A hydration problem never fails the agent's fetch; it is appended to stderr.
 * `serialKey` (the workspace dir) serializes the whole fetch → FETCH_HEAD read → hydration
 * sequence per workspace; hydration's own commands use `local`/`fetch` directly (no re-entry).
 */
const fetchSerial = new Map();

/**
 * Run `fn` after every earlier call with the same `key` settled (issue #505 review): concurrent
 * brokered fetches in one workspace would otherwise overwrite FETCH_HEAD between a fetch and its
 * tip read. A null key runs immediately. The map entry is dropped when the chain drains.
 */
export function serializeByKey(key, fn) {
  if (key == null || key === '') return fn();
  const prev = fetchSerial.get(key) || Promise.resolve();
  const run = prev.then(fn, fn);
  const tail = run.then(() => {}, () => {});
  fetchSerial.set(key, tail);
  tail.then(() => { if (fetchSerial.get(key) === tail) fetchSerial.delete(key); });
  return run;
}

export function brokeredFetchAndHydrate(opts) {
  return serializeByKey(opts?.serialKey ?? null, () => fetchAndHydrateOnce(opts));
}

async function fetchAndHydrateOnce({ fetchArgs, fetch, hydrate = null, local, base = null, remote = 'origin', logger = null, label = 'brokered git fetch' }) {
  const r = await fetch(fetchArgs);
  if (r?.status !== 0 || lastFlagWins(fetchArgs, '--dry-run', '--no-dry-run')) return r; // `-n` is --no-tags, a real fetch
  let h;
  try {
    const refs = await fetchedTips(fetchArgs, local);
    h = await runHydrateAsync(hydratePartialClone({ base, remote, refs }), { local, fetch: hydrate || fetch }); // #549 R9043: the host's own blob fetches go through `hydrate` (no tip/provenance record)
  } catch (e) { h = { tips: [], missing: 0, fetched: 0, errors: [String(e?.message || e)] }; }
  if (!h.skipped && (h.missing || h.errors.length)) logger?.info?.(`${label}: hydrated partial clone — ${describeHydrate(h)}`);
  if (h.errors?.length) return { ...r, stderr: `${r.stderr || ''}git (nano broker): could not download every blob for HEAD/origin/${base || '<base>'} (${h.errors.join('; ')}); rebase/diff may fail\n` };
  return r;
}

/**
 * Whether boolean option `on` is in effect: git's last-option-wins over `on`/`off` (issue #505
 * review: `--dry-run --no-dry-run` is a real fetch). Stops at `--`. Pure.
 */
export function lastFlagWins(args, on, off) {
  let v = false;
  for (const a of args || []) {
    if (a === '--') break;
    if (a === on) v = true; else if (a === off) v = false;
  }
  return v;
}

/** Refspec destinations named by fetch args (`[+]src:dst`), skipping options and the remote. Pure. */
export function fetchRefspecDestinations(fetchArgs) {
  const pos = [];
  for (const a of fetchArgs || []) if (typeof a === 'string' && !a.startsWith('-')) pos.push(a);
  return pos.slice(1).map((r) => r.replace(/^\+/, '')).filter((r) => r.includes(':')).map((r) => r.slice(r.indexOf(':') + 1)).filter(Boolean);
}

/**
 * The commits the agent's fetch brought in (issue #505 review): every FETCH_HEAD entry (e.g.
 * `git fetch origin refs/pull/1/head` leaves the commit only there) plus explicit refspec
 * destinations (written even with --no-write-fetch-head). Bounded by HYDRATE_MAX_TIPS.
 */
export async function fetchedTips(fetchArgs, local) {
  const tips = new Set(fetchRefspecDestinations(fetchArgs));
  if (!lastFlagWins(fetchArgs, '--no-write-fetch-head', '--write-fetch-head')) {
    const r = await local(['rev-parse', '--path-format=absolute', '--git-path', 'FETCH_HEAD']);
    const p = r?.status === 0 ? String(r.stdout || '').trim() : '';
    if (p) {
      let text = '';
      text = readRegularFileNoFollow(p) || ''; // never follow an agent-planted symlink
      for (const line of text.split('\n')) { const m = /^([0-9a-f]{40,64})\t/.exec(line); if (m) tips.add(m[1]); }
    }
  }
  return [...tips].slice(0, HYDRATE_MAX_TIPS);
}
