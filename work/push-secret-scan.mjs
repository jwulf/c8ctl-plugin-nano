// Issue #439: pre-push secret scan for the shared push path (`pushWithAuthRecovery`), used by
// the brokered agent `git push` and finalizeGit's safety-net push. Before the credentialed push
// runs on the host, the commits it could publish — every commit reachable from a local branch or
// HEAD that no remote-tracking ref already carries — are scanned (added diff lines + commit
// messages) for the job's secret values (resolved secretRefs, the repo token, …) and for the
// well-known credential shapes in SECRET_CONTENT_PATTERNS. A hit refuses the push with a reason
// naming the commit and the kind of match — never the value. The scan is local, credential-free
// and never lazy-fetches (GIT_NO_LAZY_FETCH). `NANO_PUSH_SECRET_SCAN=off` disables it.

import { SECRET_CONTENT_PATTERNS, normalizeSecretValues } from '../agent-checkpoint.mjs';
import { brokerPushEnv, findSecretLeaks, GH_TOKEN_ENV_NAMES } from '../gh-broker.mjs';
import { randomBytes } from 'node:crypto';
import { runGit } from './git-exec.mjs';
import { NO_HAVES_ARGS, gitStderrText, isRefName } from '../lib/partial-clone.mjs';

export const PUSH_SCAN_MAX_BUFFER = 64 * 1024 * 1024;
const PATTERN_NAMES = ['private key', 'GitHub token', 'GitHub fine-grained token', 'AWS access key', 'Slack token', 'API key (sk-)', 'Google API key', 'npm token'];

export function pushSecretScanEnabled(env = process.env) {
  return !/^(off|0|false|no)$/i.test(String(env.NANO_PUSH_SECRET_SCAN ?? '').trim());
}

// Git must inspect exactly the objects a push transfers: replacement objects and grafts are
// ignored (as the protected-ref guard does), signature verification never runs a repository
// `gpg.program` on the host, and the scan never lazy-fetches.
// The diff line indicators are pinned so a repository `diff.outputIndicator*` cannot hide added
// lines from the `+`-based parser.
const SCAN_CONFIG = [['log.showSignature', 'false'], ['core.useReplaceRefs', 'false'], ['core.quotePath', 'false'],
  ['diff.outputIndicatorNew', '+'], ['diff.outputIndicatorOld', '-'], ['diff.outputIndicatorContext', ' '], ['diff.suppressBlankEmpty', 'false'],
  ['i18n.logOutputEncoding', 'UTF-8']]; // stdout is decoded as UTF-8; a repo encoding would corrupt non-ASCII secrets

/** Credential-free, hook-free, lazy-fetch-free env for the local scan. */
// Every credential is removed by NAME and by VALUE (an alias such as a custom `authRef` or
// `COPY=<token>`), so the scanner child's environment never carries one. A counted
// GIT_CONFIG_* pair holding a credential drops the whole counted set (a local scan needs no
// inherited config) so the remaining pairs stay consistent; the pinned SCAN_CONFIG is re-added.
const CONFIG_ENV_RE = /^GIT_CONFIG_(COUNT|KEY_\d+|VALUE_\d+)$/;
export function pushScanEnv(baseEnv = process.env, secretValues = []) {
  const base = { ...baseEnv };
  for (const k of ['GIT_TOKEN', 'GIT_ASKPASS', 'SSH_ASKPASS', ...GH_TOKEN_ENV_NAMES]) delete base[k];
  const values = (Array.isArray(secretValues) ? secretValues : []).filter((v) => typeof v === 'string' && v);
  const leaks = values.length ? findSecretLeaks(base, values) : [];
  if (leaks.some((k) => CONFIG_ENV_RE.test(k))) for (const k of Object.keys(base)) if (CONFIG_ENV_RE.test(k)) delete base[k];
  for (const k of leaks) delete base[k];
  // Diff-shaping env must not override the scan's own flags (GIT_DIFF_OPTS=--unified=0 would drop
  // the context a multi-line secret match needs; an external diff/pager must never run).
  for (const k of Object.keys(base)) if (/^GIT_(DIFF_OPTS|DIFF_PATH_|EXTERNAL_DIFF|PAGER$)/.test(k)) delete base[k];
  delete base.PAGER;
  const env = { ...brokerPushEnv(base, SCAN_CONFIG), GIT_NO_LAZY_FETCH: '1', GIT_NO_REPLACE_OBJECTS: '1', GIT_GRAFT_FILE: '/dev/null' };
  for (const k of ['GIT_TOKEN', 'GIT_ASKPASS', 'SSH_ASKPASS', ...GH_TOKEN_ENV_NAMES]) delete env[k];
  return env;
}

/**
 * Pure: find secrets in the scan's `git log -p` output (only commit messages and ADDED lines
 * count — a removal of a leaked secret must remain pushable). Commit messages and patches are
 * framed by `nonce` markers the commit content cannot predict, and patch lines are classified by
 * hunk state, so neither a `diff --git` line in a message nor an added `++ …` line is misread.
 * Returns { commit, kind } or null.
 */
export function findSecretInLog(text, secretValues = [], nonce = '') {
  const values = normalizeSecretValues(secretValues);
  const commitRe = new RegExp(`^\\x1enano-commit${nonce ? `-${nonce}` : ''} ([0-9a-f]{7,64})$`);
  const patchMark = `\x1enano-patch${nonce ? `-${nonce}` : ''}`;
  // A multi-line value can only match a reconstructed block: the whole commit message, or a run
  // of post-image lines (context + added, removals skipped) within one hunk. A block match counts
  // only when it overlaps an added line, so a removal or untouched context never counts, but an
  // added line completing a value whose other lines are unchanged context does.
  const multi = values.filter((v) => v.includes('\n'));
  let commit = null;
  let state = 'message'; // message | header | hunk
  let block = []; let blockCommit = null;
  const flush = () => {
    const lines = block; const c = blockCommit; block = [];
    if (!multi.length || !lines.length) return null;
    const text = lines.map((l) => l.text).join('\n');
    const starts = []; let o = 0;
    for (const l of lines) { starts.push(o); o += l.text.length + 1; }
    for (const v of multi) {
      for (let i = text.indexOf(v); i >= 0; i = text.indexOf(v, i + 1)) {
        const end = i + v.length;
        if (lines.some((l, k) => l.added && starts[k] < end && starts[k] + l.text.length >= i)) return { commit: c, kind: 'a secret value given to this job' };
      }
    }
    return null;
  };
  const push = (t, added) => { if (multi.length) { if (!block.length) blockCommit = commit; block.push({ text: t, added }); } };
  for (const line of String(text ?? '').split('\n')) {
    const m = commitRe.exec(line);
    if (m) { const h = flush(); if (h) return h; commit = m[1]; blockCommit = commit; state = 'message'; continue; }
    let added = line;
    if (state === 'message') {
      if (line === patchMark || (!nonce && line.startsWith('diff --git '))) { const h = flush(); if (h) return h; state = 'header'; continue; } // legacy unframed input
    } else if (line.startsWith('@@')) { const h = flush(); if (h) return h; state = 'hunk'; continue; } else if (state === 'hunk') {
      if (line.startsWith('-') || line.startsWith('\\')) continue; // not in the post-image
      if (line.startsWith(' ') || line === '') { push(line.slice(1), false); continue; }
      if (!line.startsWith('+')) { const h = flush(); if (h) return h; state = 'header'; continue; }
      added = line.slice(1);
    } else continue; // file headers (diff --git, ---/+++, index, mode)
    push(added, true);
    if (values.some((v) => added.includes(v))) return { commit, kind: 'a secret value given to this job' };
    const i = SECRET_CONTENT_PATTERNS.findIndex((re) => re.test(added));
    if (i >= 0) return { commit, kind: PATTERN_NAMES[i] || 'a credential pattern' };
  }
  return flush();
}

/** Pure: every commit id the scan's framed `git log` output inspected. */
export function scannedCommitsOf(text, nonce) {
  const re = new RegExp(`^\\x1enano-commit-${nonce} ([0-9a-f]{7,64})$`, 'gm');
  return [...new Set([...String(text ?? '').matchAll(re)].map((m) => m[1]))];
}

// Options of `git push` that take a separate value (so the value is not a remote/refspec).
const ENCODING_BATCH = 500;

const HYDRATE_BATCH = 256;

/** Pure: the remote a push names (first positional, else `--repo`), else `origin`. The broker passes its resolved remote instead. */
export function pushRemoteOf(pushArgs = []) {
  for (let i = 0; i < pushArgs.length; i++) {
    const a = String(pushArgs[i]);
    if (a === '--') { const n = pushArgs[i + 1]; return n && /^[A-Za-z0-9._-]+$/.test(n) ? n : 'origin'; }
    if (a === '--repo') { const n = String(pushArgs[i + 1] ?? ''); return /^[A-Za-z0-9._-]+$/.test(n) ? n : 'origin'; }
    if (a.startsWith('--repo=')) { const n = a.slice(7); return /^[A-Za-z0-9._-]+$/.test(n) ? n : 'origin'; }
    if (a.startsWith('-')) { if (PUSH_VALUE_OPTS.has(a)) i++; continue; }
    return /^[A-Za-z0-9._-]+$/.test(a) ? a : 'origin';
  }
  return 'origin';
}

/** Blob ids per batched presence check (bounded argv). */
const PRESENCE_BATCH = 500;

/**
 * Pure: the `git fetch` arguments (after the host's own options) of a hydrate step: the missing blobs
 * (`oids`), or the issue #803 fallback: a full, unfiltered download of `refs`. `--refmap=` keeps the
 * fallback from moving a remote-tracking ref, which an agent's `--force-with-lease` relies on.
 */
export function hydrateFetchArgs({ oids = [], refs = null }, remote) {
  return ['--no-tags', '--no-write-fetch-head', '--recurse-submodules=no',
    ...(refs ? ['--no-filter', '--refetch', '--no-auto-maintenance', '--refmap='] : []), remote, ...(refs || oids)];
}

/**
 * Pure: the remote branches (`refs/heads/…`) a push updates, resolved as git does: explicit refspecs,
 * else `remote.<r>.push`, else `push.default`. `current`: the checked-out branch (null when detached);
 * `branches`: every local branch; `config`: `[key, value]` pairs with git's key spelling.
 */
export function pushDestRefs(pushArgs = [], { remote = 'origin', current = null, branches = [], config = [] } = {}) {
  const pos = [];
  const flags = [];
  let endOpts = false;
  for (let i = 0; i < pushArgs.length; i++) {
    const a = String(pushArgs[i]);
    if (!endOpts && a === '--') { endOpts = true; continue; }
    if (!endOpts && a.startsWith('-')) { flags.push(a); if (PUSH_VALUE_OPTS.has(a)) i++; continue; }
    pos.push(a);
  }
  if (flags.some((f) => f === '--delete' || f === '-d')) return []; // no objects are pushed
  const values = (key) => config.filter(([k]) => k === key).map(([, v]) => v);
  const strip = (r) => r.replace(/^refs\/heads\//, '');
  const upstream = ['upstream', 'tracking'].includes(values('push.default').at(-1));
  const out = new Set();
  const add = (dst) => {
    if (isRefName(dst) && (dst.startsWith('refs/heads/') || !dst.startsWith('refs/'))) out.add(`refs/heads/${strip(dst)}`);
  };
  // `heads/<b>` is git's short form of a branch that shares its name with a tag.
  const full = (r) => r.replace(/^heads\//, 'refs/heads/');
  const splitSpec = (raw) => { const t = raw.replace(/^\+/, ''); const c = t.indexOf(':'); return c < 0 ? [full(t), null] : [full(t.slice(0, c)), full(t.slice(c + 1))]; };
  /** The destination a pattern refspec gives local branch `b`, or null. */
  const expand = (src, dst, b) => {
    const [pre, post = ''] = src.split('*');
    const ref = `refs/heads/${b}`;
    if (ref.length < pre.length + post.length || !ref.startsWith(pre) || !ref.endsWith(post)) return null;
    return (dst ?? src).replace('*', () => ref.slice(pre.length, ref.length - post.length));
  };
  const configured = values(`remote.${remote}.push`);
  /** A branch named without a destination: git maps it by `remote.<r>.push`, then `push.default=upstream`. */
  const addMapped = (b) => {
    for (const [src, dst] of configured.map(splitSpec)) {
      const to = src.includes('*') ? expand(src, dst, b) : (dst && strip(src) === b ? dst : null);
      if (to) { add(to); return; }
    }
    const merge = upstream ? values(`branch.${b}.merge`) : [];
    if (merge.length) merge.forEach(add); else add(b);
  };
  const addSpec = (raw, map) => {
    const [src, dst] = splitSpec(raw);
    if (!src && dst === '') branches.forEach(add); // `:` = matching
    else if (!src) return; // a deletion
    else if (src.includes('*')) { for (const b of branches) { const to = expand(src, dst, b); if (to) add(to); } }
    else if (dst || src === 'HEAD' || src === '@') { const to = dst || 'HEAD'; if (to !== 'HEAD' && to !== '@') add(to); else if (current) add(current); }
    else if (map && !(src.startsWith('refs/') && !src.startsWith('refs/heads/'))) addMapped(strip(src));
    else add(src);
  };
  const specs = pos.slice(1);
  if (flags.some((f) => ['--all', '--branches', '--mirror'].includes(f))) branches.forEach(add);
  else if (specs.length) for (const x of specs) addSpec(x, true);
  else if (configured.length) for (const x of configured) addSpec(x, false);
  else if (values('push.default').at(-1) === 'matching') branches.forEach(add);
  else if (current) addMapped(current);
  return [...out];
}

/** Env for an uncredentialed hydrate fetch (the sync driver); the push driver substitutes its own. */
function hydrateEnv(gitEnv) {
  const e = { ...(gitEnv || process.env) };
  delete e.GIT_NO_LAZY_FETCH;
  return e;
}

const PUSH_VALUE_OPTS = new Set(['-o', '--push-option', '--repo', '--receive-pack', '--exec']);

/** Pure: the explicit refspec sources of push argv (`[+]src[:dst]`, after the remote). */
export function pushSources(pushArgs = []) {
  const out = [];
  let positional = 0; let endOpts = false;
  for (let i = 0; i < pushArgs.length; i++) {
    const a = String(pushArgs[i]);
    if (!endOpts && a === '--') { endOpts = true; continue; }
    // --delete pushes no objects: its positionals are remote ref names, not sources.
    if (!endOpts && (a === '--delete' || a === '-d')) return [];
    if (!endOpts && a.startsWith('-')) { if (PUSH_VALUE_OPTS.has(a)) i++; continue; }
    if (positional++ === 0) continue; // the remote
    const src = a.replace(/^\+/, '').split(':')[0];
    // A pattern (`refs/heads/*`) expands to local refs, which the scan already covers via --all.
    if (src && !src.includes('*')) out.push(src);
  }
  return out;
}

/**
 * Generator form of the scan: yields runGit-shaped `{ args, opts }` steps (so the broker drives
 * it asynchronously and finalizeGit synchronously, like pushWithAuthRecovery) and returns null
 * when clean (or disabled), else a refusal reason. Fails closed when the scan cannot complete.
 *
 * Scanned: every local ref except remote-tracking ones, HEAD, and every explicit refspec source.
 * Excluded as already published: `trustedTips` (host-recorded at provisioning, outside the
 * agent-writable ref namespace). Remote-tracking refs are agent-writable, so they are only
 * trusted when the caller has no host-recorded tip.
 *
 * `baseBranch`: the base branch name, downloaded with the pushed branches when hydration fails (#803).
 * `pushRemote`: the remote the caller resolved, when the push argv may not name it.
 */
export function* scanPushForSecretsSteps({ workspaceDir, gitEnv = process.env, secretValues = [], env = process.env, pushArgs = [], trustedTips = null, baseBranch = null, pushRemote = null, timeoutMs = null, onCoverage = null } = {}) {
  if (!pushSecretScanEnabled(env) || !workspaceDir) return null;
  // Recording coverage (a file write in production) must never throw out of finalization: a
  // failure there refuses the push, so the normal failed-push path preserves the clone.
  const recordCoverage = (c) => {
    if (!onCoverage) return null;
    try { onCoverage(c); return null; } catch (e) {
      return `the pre-push secret scan could not record its coverage (${String(e?.code || e?.message || e).slice(0, 80)}); refusing to publish`;
    }
  };
  const env0 = pushScanEnv(gitEnv, Array.isArray(secretValues) ? secretValues : []);
  const budget = (cap) => Math.max(1, Math.min(cap, typeof timeoutMs === 'function' ? timeoutMs() : (timeoutMs || cap)));
  const step = (args, cap, extra = {}) => ({ args: ['-c', 'log.showSignature=false', '--no-replace-objects', ...args], opts: { cwd: workspaceDir, env: env0, timeoutMs: budget(cap), scan: true, ...extra } });
  // An unborn HEAD is not a revision; scan the refs alone then.
  const head = yield step(['rev-parse', '--verify', '--quiet', 'HEAD'], 10_000);
  const tips = [...(head.status === 0 ? ['HEAD'] : []), '--exclude=refs/remotes/*', '--all'];
  for (const src of pushSources(pushArgs)) {
    const r = yield step(['rev-parse', '--verify', '--quiet', '--end-of-options', `${src}^{commit}`], 10_000);
    const sha = String(r.stdout || '').trim();
    if (r.status !== 0 || !/^[0-9a-f]{40,64}$/.test(sha)) {
      // A source naming no object at all publishes nothing (git push itself rejects it);
      // one naming a non-commit object (tree/blob/odd ref) cannot be inspected: refuse.
      const any = yield step(['rev-parse', '--verify', '--quiet', '--end-of-options', src], 10_000);
      if (any.status !== 0 && !String(any.stdout || '').trim()) continue;
      return `the pre-push secret scan could not resolve push source '${src.slice(0, 80)}' to a commit; refusing to publish uninspected objects`;
    }
    tips.push(sha);
  }
  const trusted = [];
  for (const t of (trustedTips || []).filter(Boolean)) {
    const r = yield step(['rev-parse', '--verify', '--quiet', '--end-of-options', `${t}^{commit}`], 10_000);
    if (r.status === 0) trusted.push(String(r.stdout).trim());
  }
  // Resolve the exclusions to object ids now, so the push-time guard (onCoverage) checks against
  // exactly what this scan excluded, not refs the agent may move in between.
  let exclude = trusted;
  if (!trustedTips) {
    const rr = yield step(['rev-parse', '--remotes'], 10_000);
    if (rr.status !== 0) return 'the pre-push secret scan could not complete (listing remote-tracking refs failed); refusing to publish unscanned commits';
    exclude = String(rr.stdout || '').split('\n').map((x) => x.trim()).filter((x) => /^[0-9a-f]{40,64}$/.test(x));
  }
  // Nothing to publish only when there is provably no tip at all (unborn HEAD, no local ref, no
  // explicit source); never inferred from git log's stderr, so any log failure fails closed.
  if (head.status !== 0 && tips.length === 2) {
    const refs = yield step(['for-each-ref', '--format=%(refname)'], 10_000);
    if (refs.status !== 0) return 'the pre-push secret scan could not complete (listing local refs failed); refusing to publish unscanned commits';
    if (!String(refs.stdout || '').split('\n').some((x) => x.trim() && !x.trim().startsWith('refs/remotes/'))) return recordCoverage({ commits: [], exclude });
  }
  // Issue #715: a blob:none partial clone may lack blobs of commits the walk reaches (e.g. a
  // branch rebased onto a newer base). The scan never lazy-fetches, so list the missing objects
  // first and download them in batched explicit fetches (`hydrate` steps: the push driver runs
  // them with its credentials). The scan itself stays lazy-fetch-free and still fails closed.
  let hydrateNote = ''; // #715 r3: the first failed hydration's reason, named if the scan then fails
  const remote = pushRemote || pushRemoteOf(pushArgs);
  const hydrate = function* (h) {
    const r = yield { args: [...NO_HAVES_ARGS, 'fetch', ...hydrateFetchArgs(h, remote)], opts: { cwd: workspaceDir, env: hydrateEnv(gitEnv), timeoutMs: budget(120_000), hydrate: { remote, ...h } } };
    return r && r.status !== 0 ? gitStderrText(r) : '';
  };
  const promisor = yield step(['config', '--get', 'remote.origin.promisor'], 10_000);
  const partial = promisor.status === 0 && String(promisor.stdout || '').trim().toLowerCase() === 'true';
  if (partial) {
    const ml = yield step(['rev-list', '--objects', '--no-object-names', '--missing=print', ...tips, ...(exclude.length ? ['--not', ...exclude] : []), '--'], 60_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
    const missing = ml.status === 0 ? [...new Set(String(ml.stdout || '').split('\n').map((l) => l.trim()).filter((l) => /^\?[0-9a-f]{40,64}$/.test(l)).map((l) => l.slice(1)))] : [];
    // #715 r7/r10: `git log -p` diffs each walked commit against EVERY parent, and a pre-image blob
    // can be inherited from the excluded base even when that parent is itself walked (an unrelated
    // first commit, then a later commit modifying an old file) — the listing above omits it. Read the
    // old blob ids of every walked parent diff in ONE `log --raw` (trees only, no blob content), then
    // check their presence in batched `rev-list --no-walk --missing=print` calls (no per-blob spawn).
    const pre = yield step(['log', '--raw', '--no-abbrev', '--no-renames', '--diff-merges=separate', '--root', '--format=', ...tips, ...(exclude.length ? ['--not', ...exclude] : []), '--'], 60_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
    if (pre.status === 0) {
      const seen = new Set(missing);
      const cand = [];
      for (const line of String(pre.stdout || '').split('\n')) {
        const m = /^:(\d{6}) \d{6} ([0-9a-f]{40,64}) [0-9a-f]{40,64} /.exec(line);
        if (!m || m[1] === '000000' || m[1] === '160000' || /^0+$/.test(m[2]) || seen.has(m[2])) continue;
        seen.add(m[2]);
        cand.push(m[2]);
      }
      for (let i = 0; i < cand.length; i += PRESENCE_BATCH) {
        // #715 r11: `--ignore-missing` skips an absent command-line tip on every git version (git
        // < 2.45 dies with `bad object` on one even with --missing=print), so presence is "printed
        // as a plain id"; every candidate not printed that way is missing and gets hydrated.
        const batch = cand.slice(i, i + PRESENCE_BATCH);
        const pr = yield step(['rev-list', '--objects', '--no-object-names', '--ignore-missing', '--missing=print', '--no-walk', ...batch, '--'], 60_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
        if (pr.status !== 0) continue; // the scan below fails closed and names the cause
        const present = new Set(String(pr.stdout || '').split('\n').map((l) => l.trim()).filter((l) => /^[0-9a-f]{40,64}$/.test(l)));
        for (const o of batch) if (!present.has(o)) missing.push(o);
      }
    }
    for (let i = 0; i < missing.length; i += HYDRATE_BATCH) {
      // A failed hydrate is not fatal here: the scan below then fails, falls back, or names the cause.
      const why = yield* hydrate({ oids: missing.slice(i, i + HYDRATE_BATCH) });
      hydrateNote ||= why;
    }
  }
  const nonce = randomBytes(12).toString('hex');
  // Enough context that every line of a multi-line known value adjoining an addition is visible.
  const ctx = Math.max(3, ...normalizeSecretValues(secretValues).map((v) => v.split('\n').length));
  const logStep = () => step(['-c', 'i18n.logOutputEncoding=UTF-8', '-c', 'diff.outputIndicatorNew=+', '-c', 'diff.outputIndicatorOld=-', '-c', 'diff.outputIndicatorContext= ', 'log', '-p', `-U${ctx}`, '--diff-merges=separate', '--root', '--text', '--no-show-signature', '--no-color', '--no-ext-diff', '--no-textconv', '--no-renames', `--format=%x1enano-commit-${nonce} %H%n%B%n%x1enano-patch-${nonce}`, ...tips, ...(exclude.length ? ['--not', ...exclude] : []), '--'], 60_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
  let r = yield logStep();
  // Issue #803: blobs are still missing. Download the base and the pushed branches without the filter
  // (what agents did by hand), then scan once more. A ref the remote lacks (a new branch) fails the
  // whole fetch before any download and git names it, so drop just that ref and ask again.
  if (partial && r.status !== 0 && !r.timedOut && (hydrateNote || /promisor remote|missing|unable to read/i.test(String(r.stderr || '')))) {
    // Full ref, not `--short`: a tag named like the branch makes `--short` answer `heads/<b>`.
    const cur = yield step(['symbolic-ref', '--quiet', 'HEAD'], 10_000);
    const curRef = cur.status === 0 ? String(cur.stdout || '').trim() : '';
    const heads = yield step(['for-each-ref', '--format=%(refname:lstrip=2)', 'refs/heads/'], 10_000);
    const cfg = yield step(['config', '-z', '--get-regexp', '^(push\\.default|remote\\..*\\.push|branch\\..*\\.merge)$'], 10_000);
    const refs = new Set([isRefName(baseBranch) ? `refs/heads/${baseBranch}` : 'HEAD', // HEAD = the remote's default branch
      ...pushDestRefs(pushArgs, {
        remote,
        current: curRef.startsWith('refs/heads/') ? curRef.slice('refs/heads/'.length) : null,
        branches: String(heads.stdout || '').split('\n').filter(Boolean),
        config: String(cfg.stdout || '').split('\0').filter((x) => x.includes('\n')).map((x) => [x.slice(0, x.indexOf('\n')), x.slice(x.indexOf('\n') + 1)]),
      })]);
    let why = yield* hydrate({ oids: [], refs: [...refs] });
    for (let m; refs.size > 1 && (m = /couldn't find remote ref (\S+)/i.exec(why)) && refs.delete(m[1]);) why = yield* hydrate({ oids: [], refs: [...refs] });
    if (why) hydrateNote = `${hydrateNote ? `${hydrateNote}; ` : ''}the unfiltered fetch failed too: ${why}`;
    else r = yield logStep();
  }
  if (r.status !== 0) {
    const why = String(r.stderr || '').trim() ? gitStderrText({ stderr: r.stderr }) : '';
    return `the pre-push secret scan could not complete (git log exited ${r.status ?? 'null'}${r.timedOut ? ', timed out' : ''}${why ? `: ${why}` : ''}${hydrateNote ? `; hydrating missing blobs failed: ${hydrateNote}` : ''}); refusing to publish unscanned commits`;
  }
  // A commit declaring an `encoding` header has its message recoded by %B, which could hide a
  // known value stored verbatim; scan the RAW message bytes of every such commit too. The check
  // runs over the immutable commit ids the first walk recorded (never re-resolving mutable refs,
  // which the agent could move between walks), in bounded batches.
  const scannedIds = scannedCommitsOf(r.stdout, nonce);
  let rawLog = '';
  for (let b = 0; b < scannedIds.length; b += ENCODING_BATCH) {
    const batch = scannedIds.slice(b, b + ENCODING_BATCH);
    const enc = yield step(['log', '--no-walk=unsorted', '--no-patch', '--no-show-signature', '--no-color', '--format=%H %e', '--end-of-options', ...batch, '--'], 60_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
    if (enc.status !== 0) return `the pre-push secret scan could not complete (listing commit encodings exited ${enc.status ?? 'null'}${enc.timedOut ? ', timed out' : ''}); refusing to publish unscanned commits`;
    for (const line of String(enc.stdout || '').split('\n')) {
      const m = /^([0-9a-f]{40,64}) (\S.*)$/.exec(line.trim());
      if (!m) continue;
      const c = yield step(['cat-file', 'commit', m[1]], 10_000, { maxBuffer: PUSH_SCAN_MAX_BUFFER });
      if (c.status !== 0) return `the pre-push secret scan could not complete (reading commit ${m[1].slice(0, 12)} failed); refusing to publish unscanned commits`;
      const body = String(c.stdout || '');
      const at = body.indexOf('\n\n');
      rawLog += `\x1enano-commit-${nonce} ${m[1]}\n${at >= 0 ? body.slice(at + 2) : ''}\n`;
    }
  }
  const hit = findSecretInLog(r.stdout, secretValues, nonce) || (rawLog ? findSecretInLog(rawLog, secretValues, nonce) : null);
  if (!hit) return recordCoverage({ commits: scannedIds, exclude });
  return `pre-push secret scan: commit ${hit.commit ? hit.commit.slice(0, 12) : '(unknown)'} adds ${hit.kind}; remove it from the branch history (e.g. amend or rebase) before pushing`;
}

/** Synchronous driver of scanPushForSecretsSteps (finalization, tests). */
export function scanPushForSecrets({ _runGit = runGit, ...opts } = {}) {
  const gen = scanPushForSecretsSteps(opts);
  let s = gen.next();
  while (!s.done) s = gen.next(_runGit(s.value.args, s.value.opts));
  return s.value;
}
