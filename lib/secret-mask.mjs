// Issue #509: mask secrets in everything a worker relays or persists — the
// transcript relay, the durable AgentInstance transcript, the job outcome/error
// envelope, captured harness stdout/stderr, the supervisor log ring and WIP
// checkpoints. Mirrors nano-coder's detectors (docs/permissions-sandbox.md
// "Secrets"):
//   1. known values (job secretRefs, host GitHub token, engine password, agentic
//      secret, LLM keys) plus their base64 / base64url / URL-encoded forms;
//   2. token shapes (GitHub, AWS, Slack, Stripe, `sk-…`, JWT, PEM);
//   3. secret-named keys (`token`, `password`, `Authorization`, `user:pass@`, `*_KEY`).
// Each match becomes `[redacted:<kind>]`. The value is never logged; only the
// per-kind count is kept (reported in the job outcome as `secretRedactions`).
// Pure leaf module: no imports from the entry.

const MIN_KNOWN_LEN = 6;
// Floor for EXPLICITLY supplied secrets: shorter values would redact ordinary text.
const MIN_EXPLICIT_LEN = 3;

// Ordered: specific shapes before generic ones (stripe `sk_live_` before `sk-`).
const SHAPES = [
  ['pem', /-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----[\s\S]*?-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----/g],
  ['github', /\b(?:gh[pousr]_[A-Za-z0-9]{36,255}|github_pat_[A-Za-z0-9_]{22,255})\b/g],
  ['aws', /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g],
  ['slack', /\bxox[abprs]-[A-Za-z0-9-]{10,}/g],
  ['stripe', /\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}\b/g],
  ['sk', /\bsk-(?:[A-Za-z0-9]+-)?[A-Za-z0-9_-]{20,}/g],
  ['jwt', /\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/g],
];

// A COMPLETE reference/placeholder (`${X}`, `${{ secrets.X }}` (GitHub Actions), `$(cmd)`, `$UPPER_NAME`, `%NAME%`, `<value>`,
// `{{x}}`, `[redacted:…`, `***`) — never a bare leading character, so literals such as
// `$Abc12345!` or `%21Secret123` are still detected.
const PLACEHOLDER = /^(?:\$\{\{[^{}]*\}\}|\$\{[^{}\s]*\}|\$\([^()]*\)|\$[A-Z_][A-Z0-9_]*|%[A-Za-z_][A-Za-z0-9_]*%|<[^<>]*>|\{\{[^{}]*\}\}|\*+)$|^\[redacted:/;
// #538: well-known credential PLACEHOLDER tokens (git/GitHub usernames, documentation
// stand-ins). An agent must be able to reference them (e.g. `https://x-access-token:${TOKEN}@…`),
// so they are never registered as known values and never redacted on their own.
// Entries are lowercase: the lookup is case-insensitive.
export const CREDENTIAL_PLACEHOLDERS = new Set([
  'x-access-token', 'x-oauth-basic', 'oauth2', 'x-token-auth', 'token', 'password', 'secret',
  'changeme', 'redacted', 'placeholder', 'your-token-here', 'your_token_here', 'your_token',
  'your_api_key', 'xxx', 'xxxx', 'xxxxxxxx', 'dummy', 'example',
]);
/** True when `v` is a credential placeholder/reference that must stay usable (never masked). */
export function isCredentialPlaceholder(v) {
  if (typeof v !== 'string') return false;
  const t = v.trim();
  return t !== '' && (CREDENTIAL_PLACEHOLDERS.has(t.toLowerCase()) || PLACEHOLDER.test(t));
}

// A credential-looking literal: >= 8 chars, at least two character classes
// (so `postgres`, `changeme`, `write` stay; `s3cr3tPass` goes).
function looksSecret(v) {
  if (typeof v !== 'string' || v.length < 8 || isCredentialPlaceholder(v)) return false;
  let classes = 0;
  if (/[a-z]/.test(v)) classes++;
  if (/[A-Z]/.test(v)) classes++;
  if (/[0-9]/.test(v)) classes++;
  if (/[^A-Za-z0-9]/.test(v)) classes++;
  return classes >= 2;
}

const KEY_NAME = String.raw`(?<![A-Za-z0-9_-])[A-Za-z0-9_-]*(?:token|passw(?:or)?d|secret|api[_-]?key|access[_-]?key|private[_-]?key|client[_-]?secret|_key)`;
// key = value / key: value / "key": "value" — value chars exclude code-ish
// punctuation so `token = getToken()` / `password: process.env.X` are untouched.
const KEYED = new RegExp(String.raw`(${KEY_NAME}\b(["']?)\s*[:=]\s*(["']?))([^\s"'\x60,;(){}\[\]<>.]+)(?=$|[\s"'\x60,;}\]])`, 'gi');
// Quoted literal values: any punctuation/spaces allowed inside the quotes (a quoted
// password is data, not a code expression); still gated by looksSecret.
const QUOTED_KEYED = new RegExp(String.raw`(${KEY_NAME}\b(["']?)\s*[:=]\s*)(["'])((?:(?!\3)[^\\\n]|\\.)+)\3`, 'gi');
const KEY_ONLY = new RegExp(String.raw`^${KEY_NAME}$`, 'i');
const AUTH_KEY = /^(?:proxy-)?authorization$/i;
// Any auth scheme (Bearer/Basic/token/Negotiate/NTLM/Digest/AWS4-HMAC-SHA256…): the
// whole credential portion after the scheme word is masked, up to the line/quote end.
const AUTH_SCHEME = String.raw`[A-Za-z][A-Za-z0-9-]*`;
// Quoted value (`"Authorization": "…"`): up to the closing quote (escapes skipped);
// unquoted header (`Authorization: Digest a="b", …`): up to the line end or an unbalanced quote
// (`curl -H "Authorization: Negotiate x" https://…` keeps the closing quote and URL).
const AUTH = new RegExp(String.raw`(\b(?:Proxy-)?Authorization\b["']?\s*[:=]\s*(?:(["'])(?:${AUTH_SCHEME}\s+(?=\S))?((?:\\.|(?!\2)[^\\\r\n])+)|(?:${AUTH_SCHEME}\s+(?=\S))?((?:"[^"\r\n]*"|'[^'\r\n]*'|[^\r\n"'])+)))`, 'gi');
// One character of a JSON string value seen through ONE extra layer of JSON encoding: an
// encoded escape (`\\` + any encoded char, e.g. the inner quote `\\\"`), an encoded
// non-quote escape (`\n`), or a plain char. A bare `\"` is the closing delimiter, so an
// interior escaped quote (doubly encoded JSON) never ends the value early.
const ESC_VALUE = String.raw`(?:\\\\(?:\\[\s\S]|[^\\\r\n])|\\[^"\\\r\n]|[^\\\r\n])`;
// JSON-escaped (`{\"Authorization\":\"Bearer …\"}`): up to the escaped closing quote.
const ESC_AUTH = new RegExp(String.raw`(\b(?:Proxy-)?Authorization\\"\s*:\s*\\"(?:${AUTH_SCHEME}\s+(?=\S))?)(${ESC_VALUE}+)(\\")`, 'gi');
const AUTH_VALUE = new RegExp(String.raw`^((?:${AUTH_SCHEME}\s+(?=\S))?)([\s\S]+)$`);
// JSON-escaped keyed strings inside formatted text (`{\"password\":\"x\"}` in logs/stdout).
const ESC_QUOTED_KEYED = new RegExp(String.raw`(${KEY_NAME}\\"\s*:\s*\\")(${ESC_VALUE}+)(\\")`, 'gi');
const USERINFO = /((?<![a-z0-9+.-])[a-z][a-z0-9+.-]*:\/\/[^\s:@/]+:)([^\s@/]+)(@)/gi;

const MIN_EDGE_FRAG = 4;
const PCT_ESCAPE = /%[0-9A-F]{2}/;

function encodedForms(v, minLen = MIN_KNOWN_LEN) {
  const out = new Set([v]);
  try {
    const b = Buffer.from(v, 'utf8');
    out.add(b.toString('base64'));
    out.add(b.toString('base64').replace(/=+$/, ''));
    out.add(b.toString('base64url'));
  } catch { /* ignore */ }
  try { out.add(encodeURIComponent(v)); } catch { /* lone surrogate */ }
  // application/x-www-form-urlencoded (space → `+`, `!'()~` escaped): form bodies, query strings.
  try { out.add(new URLSearchParams({ v }).toString().slice(2)); } catch { /* ignore */ }
  // JSON-escaped form: relay chunks are already-encoded JSON events.
  try { out.add(JSON.stringify(v).slice(1, -1)); } catch { /* ignore */ }
  return [...out].filter((s) => s.length >= minLen);
}

// Env var names whose values are secrets the worker knows (known-value detector).
const SECRET_ENV_NAME = /(?:^|_)(?:TOKEN|PAT|PASSWORD|PASSWD|SECRET|API_KEY|APIKEY|ACCESS_KEY|PRIVATE_KEY|CLIENT_SECRET|AUTH)(?:_|$)|_KEY$/i;
const NOT_SECRET_ENV = /^(?:NANO_CODER_PROVIDER_TIMEOUT_SECS|NANO_SECRET_PREFLIGHT_REQUIRE|.*_(?:REQUIRE|REQUIRED)|.*_(?:PATH|FILE|DIR|URL|TTL_MS|MS|ENABLED|MODE|NAME|USER|USERNAME))$/i;

/** Values of secret-named variables in `env` (GITHUB_TOKEN, engine password, agentic secret, LLM keys…). */
export function secretValuesFromEnv(env = process.env) {
  const out = [];
  for (const [k, v] of Object.entries(env || {})) {
    if (typeof v !== 'string' || v.length < MIN_KNOWN_LEN) continue;
    if (!SECRET_ENV_NAME.test(k) || NOT_SECRET_ENV.test(k)) continue;
    out.push(v);
  }
  return out;
}

/**
 * Create a masker. `mask(text)` / `maskDeep(value)` redact and count; `counts()`
 * returns `{ kind: n }`; `addValues(values)` registers more known values.
 */
export function createSecretMasker({ values = [] } = {}) {
  const known = new Set();
  let knownList = [];
  const counts = Object.create(null);
  const bump = (kind, n = 1) => { counts[kind] = (counts[kind] || 0) + n; };
  const addValues = (vals, { explicit = false } = {}) => {
    for (const v of vals || []) {
      if (typeof v !== 'string') continue;
      // Explicitly supplied secrets (resolved secretRefs, repo tokens) are kept down to
      // MIN_EXPLICIT_LEN: the inferred-secret threshold must not drop a real short secret.
      if (v.trim().length < (explicit ? MIN_EXPLICIT_LEN : MIN_KNOWN_LEN)) continue;
      // #538: a placeholder value (`${GITHUB_TOKEN}`, `x-access-token`) is not a secret.
      if (isCredentialPlaceholder(v)) continue;
      for (const f of encodedForms(v, explicit ? MIN_EXPLICIT_LEN : MIN_KNOWN_LEN)) known.add(f);
    }
    knownList = [...known].sort((a, b) => b.length - a.length);
  };
  addValues(values);

  const mask = (input) => {
    if (typeof input !== 'string' || input === '') return input;
    // Known values and token shapes are matched on the ORIGINAL text and overlapping spans are
    // merged, so one detector's replacement can never split a larger credential another would catch.
    const spans = [];
    const pctInput = input.replace(/%[0-9a-f]{2}/gi, (m) => m.toUpperCase());
    for (const v of knownList) {
      for (let i = input.indexOf(v); i !== -1; i = input.indexOf(v, i + 1)) spans.push([i, i + v.length, 'known']);
      // Percent escapes are case-insensitive (`%2f` == `%2F`): also match the URI/form forms on a
      // length-preserving copy with every escape uppercased, so a lowercase encoding cannot bypass.
      if (pctInput !== input && PCT_ESCAPE.test(v)) {
        for (let i = pctInput.indexOf(v); i !== -1; i = pctInput.indexOf(v, i + 1)) spans.push([i, i + v.length, 'known']);
      }
    }
    for (const [kind, re] of SHAPES) {
      re.lastIndex = 0;
      for (const m of input.matchAll(re)) if (m[0]) spans.push([m.index, m.index + m[0].length, kind]);
    }
    // Contextual (key-labelled) values are ALSO located on the original text: a known value that
    // overlaps a key label (e.g. `password`) would otherwise erase the label before the contextual
    // passes below run, leaving the credential beside it exposed.
    const ctx = (re, kind, valueAt, ok) => {
      re.lastIndex = 0;
      for (const m of input.matchAll(re)) {
        const r = valueAt(m);
        if (r && ok(r[2])) spans.push([m.index + r[0], m.index + r[1], kind]);
      }
    };
    const okAuth = (v) => v.trim().length >= 8 && !isCredentialPlaceholder(v);
    ctx(USERINFO, 'userinfo', (m) => [m[1].length, m[1].length + m[2].length, m[2]], (v) => !isCredentialPlaceholder(v));
    ctx(ESC_AUTH, 'authorization', (m) => [m[1].length, m[1].length + m[2].length, m[2]], okAuth);
    ctx(AUTH, 'authorization', (m) => { const v = m[3] ?? m[4] ?? ''; return [m[0].length - v.length, m[0].length, v]; }, okAuth);
    ctx(ESC_QUOTED_KEYED, 'keyed', (m) => [m[1].length, m[1].length + m[2].length, m[2]], (v) => looksSecret(v.replace(/\\([\s\S])/g, '$1')));
    ctx(QUOTED_KEYED, 'keyed', (m) => [m[1].length + 1, m[1].length + 1 + m[4].length, m[4]], looksSecret);
    ctx(KEYED, 'keyed', (m) => [m[1].length, m[1].length + m[4].length, m[4]], looksSecret);
    let s = input;
    if (spans.length) {
      spans.sort((a, b) => a[0] - b[0] || (b[1] - b[0]) - (a[1] - a[0]));
      const merged = [];
      for (const sp of spans) {
        const last = merged[merged.length - 1];
        if (last && sp[0] < last[1]) {
          if (sp[1] > last[1]) {
            if (sp[1] - sp[0] > last[3]) { last[2] = sp[2]; last[3] = sp[1] - sp[0]; }
            last[1] = sp[1];
          }
        } else merged.push([sp[0], sp[1], sp[2], sp[1] - sp[0]]);
      }
      let out = '';
      let pos = 0;
      for (const [a, b, kind] of merged) {
        out += input.slice(pos, a) + `[redacted:${kind}]`;
        bump(kind);
        pos = b;
      }
      s = out + input.slice(pos);
    }
    s = s.replace(USERINFO, (m, pre, pw, at) => {
      if (isCredentialPlaceholder(pw)) return m;
      bump('userinfo'); return `${pre}[redacted:userinfo]${at}`;
    });
    s = s.replace(ESC_AUTH, (m, pre, val, post) => {
      if (val.trim().length < 8 || isCredentialPlaceholder(val) || val.includes('[redacted:')) return m;
      bump('authorization'); return `${pre}[redacted:authorization]${post}`;
    });
    s = s.replace(AUTH, (m, _all, _q, qval, rawval) => {
      const val = qval ?? rawval ?? '';
      if (val.trim().length < 8 || isCredentialPlaceholder(val) || val.includes('[redacted:')) return m;
      bump('authorization'); return m.slice(0, m.length - val.length) + '[redacted:authorization]';
    });
    s = s.replace(ESC_QUOTED_KEYED, (m, pre, val, post) => {
      if (!looksSecret(val.replace(/\\([\s\S])/g, '$1'))) return m;
      bump('keyed'); return `${pre}[redacted:keyed]${post}`;
    });
    s = s.replace(QUOTED_KEYED, (m, pre, _q1, q, val) => {
      if (!looksSecret(val)) return m;
      bump('keyed'); return `${pre}${q}[redacted:keyed]${q}`;
    });
    s = s.replace(KEYED, (m, pre, _q1, _q2, val) => {
      if (!looksSecret(val)) return m;
      bump('keyed'); return `${pre}[redacted:keyed]`;
    });
    return s;
  };

  const maskDeep = (value, seen = new WeakMap()) => {
    if (typeof value === 'string') return mask(value);
    if (typeof value === 'number' || typeof value === 'bigint') {
      // A known secret serialized as a JSON number: mask when its decimal text is a known value.
      const t = String(value);
      return known.has(t) ? mask(t) : value;
    }
    if (!value || typeof value !== 'object') return value;
    if (Buffer.isBuffer(value) || ArrayBuffer.isView(value)) return value;
    if (seen.has(value)) return seen.get(value);
    if (Array.isArray(value)) {
      const out = [];
      seen.set(value, out);
      for (const v of value) out.push(maskDeep(v, seen));
      return out;
    }
    const out = {};
    seen.set(value, out);
    for (const [rawKey, v] of Object.entries(value)) {
      // Property names leave the worker too: a known secret / token shape used as a key is masked.
      const k = mask(rawKey);
      // Property-name context (the text detectors only see `key: value` in strings).
      if (typeof v === 'string' && AUTH_KEY.test(rawKey) && v.length >= 8 && !PLACEHOLDER.test(v)) {
        const m = mask(v);
        if (m !== v) { out[k] = m; continue; }
        const sp = v.trim().match(AUTH_VALUE);
        if (sp && sp[2].trim().length >= 8 && !isCredentialPlaceholder(sp[2].trim())) { bump('authorization'); out[k] = `${sp[1] || ''}[redacted:authorization]`; continue; }
      }
      if (typeof v === 'string' && KEY_ONLY.test(rawKey) && looksSecret(v)) {
        const m = mask(v);
        if (m !== v) { out[k] = m; continue; }
        bump('keyed'); out[k] = '[redacted:keyed]'; continue;
      }
      out[k] = maskDeep(v, seen);
    }
    return out;
  };

  // #509 review: text CLIPPED by a capture cap can end (head-kept) or start (tail-kept)
  // with a fragment of a known value that no full-value match sees. Redact any edge that
  // is a prefix/suffix (>= MIN_EDGE_FRAG chars) of a known value. Call after mask().
  const maskEdges = (input) => {
    if (typeof input !== 'string' || input === '') return input;
    let text = input;
    let tailCut = 0;
    let headCut = 0;
    const pct = text.replace(/%[0-9a-f]{2}/gi, (m) => m.toUpperCase());
    const endsWith = (f) => text.endsWith(f) || pct.endsWith(f);
    const startsWith = (f) => text.startsWith(f) || pct.startsWith(f);
    for (const v of knownList) {
      for (let k = Math.min(v.length - 1, text.length); k >= MIN_EDGE_FRAG && k > tailCut; k--) {
        if (endsWith(v.slice(0, k))) { tailCut = k; break; }
      }
      for (let k = Math.min(v.length - 1, text.length); k >= MIN_EDGE_FRAG && k > headCut; k--) {
        if (startsWith(v.slice(-k))) { headCut = k; break; }
      }
    }
    // #538: count every redaction, including a fully-clipped value.
    if (tailCut + headCut > text.length) { bump('known'); return '[redacted:known]'; }
    if (tailCut) { text = `${text.slice(0, text.length - tailCut)}[redacted:known]`; bump('known'); }
    if (headCut) { text = `[redacted:known]${text.slice(headCut)}`; bump('known'); }
    return text;
  };

  return {
    mask,
    maskEdges,
    maskDeep: (v) => maskDeep(v),
    addValues,
    values: () => [...known],
    counts: () => ({ ...counts }),
    total: () => Object.values(counts).reduce((a, b) => a + b, 0),
  };
}

// Process-wide masker (log ring, worker logger): env-known values + shapes.
let processMasker = null;
export function processSecretMasker() {
  if (!processMasker) processMasker = createSecretMasker({ values: secretValuesFromEnv(process.env) });
  return processMasker;
}
/** Test seam: reset the process masker (re-reads process.env on next use). */
export function resetProcessSecretMasker() { processMasker = null; }

/** One-shot convenience: mask `text` with shapes + keys + the given known values. */
export function maskSecrets(text, { values = [] } = {}) {
  return createSecretMasker({ values }).mask(text);
}

/** A job-scoped masker seeded with the worker's env-known secret values. */
export function createJobSecretMasker(env = process.env) {
  return createSecretMasker({ values: secretValuesFromEnv(env) });
}

/** Count of UTF-8 continuation bytes at the start of `buf` (the end of a character split by the previous buffer; max 3). */
export function utf8LeadingContinuation(buf) {
  let i = 0;
  while (i < buf.length && i < 3 && (buf[i] & 0xc0) === 0x80) i++;
  return i;
}

/** Bytes of an incomplete UTF-8 sequence at the end of `buf` (0 when it ends on a whole character). */
export function utf8IncompleteTail(buf, start = 0) {
  for (let back = 1; back <= 3 && buf.length - back >= start; back++) {
    const b = buf[buf.length - back];
    if ((b & 0xc0) === 0x80) continue; // continuation: keep looking for the lead byte
    const need = b >= 0xf0 ? 4 : b >= 0xe0 ? 3 : b >= 0xc0 ? 2 : 1;
    return need > back ? back : 0;
  }
  return 0;
}

/** Mask a relay chunk (Buffer or string); returns the input unchanged when nothing matched. */
export function maskChunk(masker, chunk) {
  if (!masker || chunk == null) return chunk;
  try {
    if (!Buffer.isBuffer(chunk)) {
      const text = String(chunk);
      const masked = masker.mask(text);
      return masked === text ? chunk : masked;
    }
    // #509: keep an incomplete UTF-8 sequence at either edge as raw bytes (a relay
    // buffer may split a character); decoding it would insert U+FFFD and the
    // re-encode would destroy the bytes the neighbouring buffer needs.
    const head = utf8LeadingContinuation(chunk);
    const tail = utf8IncompleteTail(chunk, head);
    const mid = chunk.subarray(head, chunk.length - tail);
    const text = mid.toString('utf8');
    const masked = masker.mask(text);
    if (masked === text) return chunk;
    return Buffer.concat([chunk.subarray(0, head), Buffer.from(masked, 'utf8'), chunk.subarray(chunk.length - tail)]);
  } catch { return chunk; }
}

/**
 * Mask one pre-encoded canonical transcript event (a JSON document): decode it,
 * mask its fields structurally, re-encode. Text detectors never run on the
 * serialized form, so escaped quotes can't hide a credential or break framing.
 * Non-JSON input falls back to plain-text masking.
 */
export function maskTranscriptChunk(masker, chunk) {
  if (!masker || chunk == null) return chunk;
  const text = Buffer.isBuffer(chunk) ? chunk.toString('utf8') : String(chunk);
  let parsed;
  try { parsed = JSON.parse(text); } catch { return maskChunk(masker, chunk); }
  if (!parsed || typeof parsed !== 'object') return maskChunk(masker, chunk);
  const before = masker.total();
  const masked = masker.maskDeep(parsed);
  if (masker.total() === before) return chunk;
  const out = JSON.stringify(masked);
  return Buffer.isBuffer(chunk) ? Buffer.from(out, 'utf8') : out;
}

/** A logger whose every message string passes through `masker` first. */
export function maskLogger(logger, masker) {
  if (!logger || !masker) return logger;
  const wrap = (fn) => (typeof fn === 'function'
    ? (...args) => fn.apply(logger, args.map((a) => (typeof a === 'string' ? masker.mask(a) : a)))
    : fn);
  return new Proxy(logger, {
    get(target, prop) {
      const v = Reflect.get(target, prop);
      return ['info', 'warn', 'error', 'debug', 'log', 'success', 'trace'].includes(prop) ? wrap(v) : v;
    },
  });
}

/** Mask the captured harness output of a runAgentJob result (stdout/stderr/error). */
export function maskAgentResult(result, masker) {
  if (!masker || !result || typeof result !== 'object') return result;
  const out = { ...result };
  for (const k of ['stderr', 'error']) if (typeof out[k] === 'string') out[k] = masker.mask(out[k]);
  if (typeof out.stdout === 'string') out.stdout = maskStdoutKeepingResults(out.stdout, masker);
  // A capture cap may have cut a known secret in half: redact the clipped edge too.
  if (out.truncated === true && typeof out.stdout === 'string' && masker.maskEdges) out.stdout = masker.maskEdges(out.stdout);
  if (out.stderrTruncated === true && typeof out.stderr === 'string' && masker.maskEdges) out.stderr = masker.maskEdges(out.stderr);
  return out;
}

const RESULT_SENTINEL = '::nano:result::';
const maskJsonText = (text, masker) => {
  try {
    const obj = JSON.parse(text);
    if (obj && typeof obj === 'object') return JSON.stringify(masker.maskDeep(obj));
  } catch { /* not JSON: plain masking */ }
  return null;
};

/**
 * #509 review: mask stdout without breaking the machine-readable result channels
 * (`::nano:result:: {json}` lines and fenced JSON blocks). Text masking can splice a
 * `[redacted:…]` marker into a bare JSON number (a numeric known secret), making the
 * result unparseable; parsed result JSON is masked value-by-value and re-serialized.
 */
export function maskStdoutKeepingResults(stdout, masker) {
  const parts = [];
  let last = 0;
  const re = /(```[^\n]*\r?\n)([\s\S]*?)(```)/g;
  for (const m of stdout.matchAll(re)) {
    const json = maskJsonText(m[2].trim(), masker);
    if (json === null) continue;
    parts.push(maskSentinelLines(stdout.slice(last, m.index), masker), m[1], json, '\n', m[3]);
    last = m.index + m[0].length;
  }
  parts.push(maskSentinelLines(stdout.slice(last), masker));
  return parts.join('');
}

function maskSentinelLines(text, masker) {
  if (!text.includes(RESULT_SENTINEL)) return masker.mask(text);
  // #509: contiguous non-sentinel lines are masked as ONE block, so multi-line
  // shapes (a PEM private key) are still detected when a result line follows.
  const out = [];
  let run = [];
  const flush = () => { if (run.length) { out.push(masker.mask(run.join('\n'))); run = []; } };
  for (const line of text.split('\n')) {
    const idx = line.indexOf(RESULT_SENTINEL);
    const json = idx < 0 ? null : maskJsonText(line.slice(idx + RESULT_SENTINEL.length).trim(), masker);
    if (json === null) { run.push(line); continue; }
    flush();
    out.push(`${masker.mask(line.slice(0, idx))}${RESULT_SENTINEL} ${json}`);
  }
  flush();
  return out.join('\n');
}

/**
 * Wrap a settle seam so every outcome leaving the worker is masked: completion
 * variables, and fail errorMessage + variables. The per-kind redaction counts
 * (never values) ride along as the `secretRedactions` variable when non-zero.
 */
export function maskSettleJob(settleJob, masker) {
  if (!masker) return settleJob;
  const withCounts = (vars) => {
    const masked = masker.maskDeep(vars && typeof vars === 'object' ? vars : {});
    // Only the masker's own counts are authoritative; drop any caller-supplied value.
    if (masked && typeof masked === 'object') delete masked.secretRedactions;
    return masker.total() > 0 ? { ...masked, secretRedactions: masker.counts() } : masked;
  };
  return {
    ...settleJob,
    complete: (variables) => settleJob.complete(withCounts(variables)),
    fail: (opts) => {
      const o = { ...(opts || {}) };
      if (typeof o.errorMessage === 'string') o.errorMessage = masker.mask(o.errorMessage);
      if (o.variables && typeof o.variables === 'object') o.variables = withCounts(o.variables);
      else if (masker.total() > 0) o.variables = { secretRedactions: masker.counts() };
      return settleJob.fail(o);
    },
  };
}

/** #509 review: register a lazily resolved explicit secret (e.g. the clone credential) before a durable sink; best-effort. */
export function registerExplicitSecret(masker, resolve) {
  try { const v = resolve(); if (masker && typeof v === 'string' && v) masker.addValues([v], { explicit: true }); } catch { /* best-effort */ }
}

// #509 review: the PASSWORD embedded in an http(s) repository URL's userinfo
// (raw + percent-decoded). Usernames are deliberately excluded (ordinary
// identifiers such as `x-access-token` or a login would over-redact).
export function urlPasswordValues(url) {
  const s = typeof url === 'string' ? url.trim() : '';
  if (!s) return [];
  let u;
  try { u = new URL(s); } catch { return []; }
  if (!/^https?:$/i.test(u.protocol) || !u.password) return [];
  const out = new Set([u.password]);
  try { const dec = decodeURIComponent(u.password); if (dec) out.add(dec); } catch { /* raw only */ }
  return [...out];
}
