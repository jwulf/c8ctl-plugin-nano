// Issue #777: attribute agent-authored GitHub comments.
//
// Agents post under the operator's own GitHub account, so nano-workforce tells an agent's comment
// from the operator's by a hidden marker line. The broker appends it to every comment, review body
// and review-thread reply it forwards, instead of relying on the agent's prompt to do it.
//
// Pure string → string code with NO imports: this file is copied beside the gh/git shims together
// with gh-broker.mjs (`installBrokerModules`), which parses the argv and calls `attributeParsedCall`.

export const AGENT_COMMENT_MARKER = '<!-- nano-agent -->';

/**
 * True when a Markdown PROSE line is exactly the canonical marker, as nano-workforce's attribution
 * reader requires: a variant spelling (`<!--nano-agent-->`), a line indented as code (4+ spaces /
 * a tab), a line inside a fenced code block, an HTML quoting block (`<pre>`, `<code>`,
 * `<blockquote>`, …) or an inline-code span (also one spanning lines) does not count, so the
 * marker is still added.
 */
export function hasAgentMarker(text) {
  if (typeof text !== 'string') return false;
  let fence = null;
  const prose = [];
  for (const line of text.split(/\r?\n/)) {
    const f = /^ {0,3}(`{3,}|~{3,})/.exec(line);
    if (f) {
      if (!fence) fence = f[1];
      else if (f[1][0] === fence[0] && f[1].length >= fence.length && !line.slice(f[0].length).trim()) fence = null;
      prose.push('');
      continue;
    }
    prose.push(fence || /^( {4}|\t)/.test(line) ? '' : line);
  }
  // Blank out HTML quoting blocks and inline-code spans (both may span lines; newlines are kept).
  const blank = (m) => m.replace(/[^\n]/g, ' ');
  const rest = prose.join('\n')
    .replace(HTML_QUOTE_BLOCK_RE, blank)
    .replace(/(?<!`)(`+)(?!`)[\s\S]*?[^`]\1(?!`)/g, blank);
  return rest.split('\n').some((line) => line.trim() === AGENT_COMMENT_MARKER);
}
const HTML_QUOTE_BLOCK_RE = /<(pre|code|blockquote|textarea|script|style|tt|samp|kbd)\b[^>]*>[\s\S]*?(?:<\/\1\s*>|$)/gi;

/**
 * Put the marker on its own line FIRST, unless a prose line already carries it: a marker appended
 * after the text could land inside an unclosed fence or HTML block and not count. A blank body
 * stays blank (gh/GitHub reject or ignore it).
 */
export function withAgentMarker(body) {
  if (typeof body !== 'string' || !body.trim() || hasAgentMarker(body)) return body;
  return `${AGENT_COMMENT_MARKER}\n\n${body}`;
}

const BODY_FLAGS = { text: ['-b', '--body'], file: ['-F', '--body-file'] };
const CLOSE_FLAGS = { text: ['-c', '--comment'], file: [] };
/** gh commands that post a comment/review → the flags that carry its text. */
const COMMENT_COMMANDS = new Map([
  ['issue comment', BODY_FLAGS], ['pr comment', BODY_FLAGS], ['pr review', BODY_FLAGS], ['discussion comment', BODY_FLAGS],
  ['issue close', CLOSE_FLAGS], ['issue reopen', CLOSE_FLAGS], ['pr close', CLOSE_FLAGS], ['pr reopen', CLOSE_FLAGS],
]);

/** REST endpoints (normalized path) whose POST creates a comment, a thread reply or a review. */
const COMMENT_API_PATHS = [
  /(^|\/)comments$/,
  /(^|\/)pulls\/[^/]+\/comments\/[^/]+\/replies$/,
  /(^|\/)pulls\/[^/]+\/reviews$/,
  /(^|\/)pulls\/[^/]+\/reviews\/[^/]+\/events$/,
];
/** GraphQL mutations that create a comment, a thread reply or a review. */
const COMMENT_MUTATIONS = new Set([
  'addComment', 'addDiscussionComment', 'addPullRequestReview', 'addPullRequestReviewComment',
  'addPullRequestReviewThread', 'addPullRequestReviewThreadReply', 'submitPullRequestReview',
]);

/** Mark every string under a `body` key of a JSON value, recursively. */
function markBodies(value) {
  if (Array.isArray(value)) return value.map(markBodies);
  if (!value || typeof value !== 'object') return value;
  return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, k === 'body' && typeof v === 'string' ? withAgentMarker(v) : markBodies(v)]));
}

const GQL_TOKEN_RE = /"""(?:\\"""|[^])*?"""|"(?:\\.|[^"\\\n])*"|#[^\n]*|\$?[A-Za-z_]\w*|[()[\]{}:=]/g;

/** The value of a GraphQL block string's raw content (spec: BlockStringValue). */
export function blockStringValue(raw) {
  const lines = raw.replace(/\\"""/g, '"""').split(/\r\n|\n|\r/);
  let common = null;
  for (const l of lines.slice(1)) {
    const ind = /^[ \t]*/.exec(l)[0].length;
    if (ind < l.length && (common === null || ind < common)) common = ind;
  }
  if (common) for (let i = 1; i < lines.length; i++) lines[i] = lines[i].slice(common);
  while (lines.length && !lines[0].trim()) lines.shift();
  while (lines.length && !lines[lines.length - 1].trim()) lines.pop();
  return lines.join('\n');
}

/** Append the marker inside a GraphQL string literal, keeping its quoting. */
function markGraphqlString(lit) {
  if (lit.startsWith('"""')) {
    // Decode the block string to its real value (GraphQL BlockStringValue: unescape, dedent, trim
    // blank edge lines), then emit the marked value as a plain quoted string: a block string would
    // re-dedent around the new first line and change the body's whitespace.
    const text = blockStringValue(lit.slice(3, -3));
    if (!text.trim() || hasAgentMarker(text)) return lit;
    return JSON.stringify(`${AGENT_COMMENT_MARKER}\n\n${text}`);
  }
  const raw = lit.slice(1, -1);
  const text = raw.replace(/\\(.)/g, (_, c) => (c === 'n' || c === 'r' ? '\n' : c));
  return !text.trim() || hasAgentMarker(text) ? lit : `"${AGENT_COMMENT_MARKER}\\n\\n${raw}"`;
}

/**
 * Scan a GraphQL document for comment mutations. Returns the document with the marker added to
 * literal `body` arguments, plus the variables that feed those mutations: `bodyVars` are the text
 * itself (`body: $x`), `objectVars` hold it somewhere inside (`input: $x`).
 *
 * Variables are operation-local, so they are tracked per operation: `operationName` selects the
 * operation whose variables are returned (all operations when it is not given or not found), and a
 * variable default is marked only in an operation that feeds a comment mutation with it. Fragments
 * can be spread into any operation, so their variables count for every operation.
 */
export function attributeGraphqlDocument(doc, operationName = null) {
  const tokens = [...doc.matchAll(GQL_TOKEN_RE)].filter((m) => !m[0].startsWith('#'));
  const edits = new Map();
  const mark = (tok) => { if (tok[0].startsWith('"')) edits.set(tok.index, tok[0]); };
  /** Mark the `body: "…"` literals of the object/list value starting at tokens[i]; returns its last index. */
  const markObject = (i) => {
    let depth = 0;
    for (; i < tokens.length; i++) {
      const t = tokens[i][0];
      if (t === '{' || t === '[') depth++;
      else if (t === '}' || t === ']') { if (--depth === 0) return i; } else if (tokens[i - 1]?.[0] === ':' && tokens[i - 2]?.[0] === 'body') mark(tokens[i]);
    }
    return i;
  };
  // Split into top-level definitions: a definition ends when its selection set closes.
  const defs = [];
  for (let i = 0; i < tokens.length;) {
    const start = i; let braces = 0; let parens = 0; let opened = false;
    for (; i < tokens.length; i++) {
      const t = tokens[i][0];
      if (t === '(') parens++;
      else if (t === ')') parens--;
      else if (t === '{') { braces++; if (parens === 0) opened = true; } else if (t === '}') braces--;
      if (opened && braces === 0 && parens === 0) { i++; break; }
    }
    const kw = tokens[start][0];
    const named = ['query', 'mutation', 'subscription', 'fragment'].includes(kw) && /^[A-Za-z_]/.test(tokens[start + 1]?.[0] ?? '');
    defs.push({ start, end: i, fragment: kw === 'fragment', name: named ? tokens[start + 1][0] : null, bodyVars: new Set(), objectVars: new Set() });
  }
  for (const def of defs) {
    for (let i = def.start; i < def.end; i++) {
      if (!COMMENT_MUTATIONS.has(tokens[i][0]) || tokens[i + 1]?.[0] !== '(') continue;
      let depth = 0;
      for (i += 1; i < def.end; i++) {
        const t = tokens[i][0];
        if (t === '(') depth++;
        else if (t === ')') { if (--depth === 0) break; } else if (tokens[i - 1][0] === ':') {
          const isBody = tokens[i - 2]?.[0] === 'body';
          if (t.startsWith('$')) (isBody ? def.bodyVars : def.objectVars).add(t.slice(1));
          else if (isBody) mark(tokens[i]);
        }
      }
    }
  }
  const ops = defs.filter((d) => !d.fragment);
  for (const frag of defs.filter((d) => d.fragment)) {
    for (const op of ops) { for (const v of frag.bodyVars) op.bodyVars.add(v); for (const v of frag.objectVars) op.objectVars.add(v); }
  }
  // Variable definitions (`$x: Type = default`): an omitted variable takes its default, so mark it too.
  for (const op of ops) {
    for (let i = op.start; i < op.end; i++) {
      const t = tokens[i][0];
      if (!t.startsWith('$') || tokens[i + 1]?.[0] !== ':') continue;
      const name = t.slice(1);
      if (!op.bodyVars.has(name) && !op.objectVars.has(name)) continue;
      let j = i + 2;
      while (j < op.end && !['=', ')'].includes(tokens[j][0]) && !tokens[j][0].startsWith('$')) j++;
      if (tokens[j]?.[0] !== '=' || j >= op.end) continue;
      const v = tokens[j + 1];
      if (!v) continue;
      if (op.bodyVars.has(name)) mark(v);
      if (op.objectVars.has(name) && (v[0] === '{' || v[0] === '[')) markObject(j + 1);
    }
  }
  const named = typeof operationName === 'string' && operationName ? ops.filter((o) => o.name === operationName) : [];
  const selected = named.length ? named : ops.length ? ops : defs;
  const bodyVars = new Set(selected.flatMap((o) => [...o.bodyVars]));
  const objectVars = new Set(selected.flatMap((o) => [...o.objectVars]));
  let out = ''; let last = 0;
  for (const [index, lit] of [...edits].sort((a, b) => a[0] - b[0])) {
    out += doc.slice(last, index) + markGraphqlString(lit);
    last = index + lit.length;
  }
  return { doc: out + doc.slice(last), bodyVars, objectVars };
}

const isTyped = (f) => f.name === '-F' || f.name === '--field';
const isField = (f) => isTyped(f) || f.name === '-f' || f.name === '--raw-field';

/** Split a `key=value` api field; `fromStdin` for `-F key=@-`. Null when the flag is not one. */
function parseField(f) {
  if (!isField(f) || typeof f.value !== 'string') return null;
  const eq = f.value.indexOf('=');
  if (eq < 0) return null;
  const value = f.value.slice(eq + 1);
  return { key: f.value.slice(0, eq), value, fromStdin: isTyped(f) && value === '@-' };
}

function parseJsonObject(text) {
  try { const j = JSON.parse(text.replace(/^\uFEFF/, '')); return j && typeof j === 'object' && !Array.isArray(j) ? j : null; } catch { return null; }
}

/** The flag's argv tokens with a new value (an unchanged flag keeps the caller's own spelling). */
const flagRaw = (f, value) => (value === f.value ? f.raw : f.raw.length === 1 && f.name.startsWith('--') ? [`${f.name}=${value}`] : [f.name, value]);

/**
 * Add the marker to an allowed gh call. `items` is `parseArgs().items` of the arguments after the
 * command path, `method`/`path` describe a `gh api` call, `stdin` is the decoded request stdin.
 * Returns { args, stdin }: the arguments to run (rebuilt from `items`) and the stdin to send, both
 * unchanged when the call posts no comment.
 */
export function attributeParsedCall({ key, items, method = null, path = null, stdin }) {
  let input = stdin;
  const markStdin = (fn) => { if (typeof input === 'string') input = fn(input); };
  const rebuild = (fn) => ({ args: items.flatMap((it) => (it.flag && typeof it.flag.value === 'string' ? flagRaw(it.flag, fn(it.flag)) : it.raw)), stdin: input });
  const markJsonStdin = (fn) => markStdin((text) => {
    const j = parseJsonObject(text);
    if (!j) return text;
    const next = fn(j);
    return JSON.stringify(next) === JSON.stringify(j) ? text : JSON.stringify(next);
  });
  /** Mark the fields whose key `isBody` accepts, wherever their text comes from. */
  const markFields = (isBody, other = (f) => f.value) => rebuild((f) => {
    const p = parseField(f);
    if (!p || !isBody(p.key)) return other(f);
    if (p.fromStdin) { markStdin(withAgentMarker); return f.value; }
    const marked = withAgentMarker(p.value);
    return marked === p.value ? f.value : `${p.key}=${marked}`;
  });

  const flags = COMMENT_COMMANDS.get(key);
  if (flags) {
    if (items.some((it) => it.flag && flags.file.includes(it.flag.name) && it.flag.value === '-')) markStdin(withAgentMarker);
    return rebuild((f) => (flags.text.includes(f.name) ? withAgentMarker(f.value) : f.value));
  }
  if (key !== 'api') return rebuild((f) => f.value);
  const inputFromStdin = items.some((it) => it.flag?.name === '--input' && it.flag.value === '-');

  if (path === 'graphql') {
    const bodyVars = new Set(); const objectVars = new Set();
    // The selected operation (`operationName`): variables belong to one operation, not the document.
    let opName = null;
    for (const it of items) { const p = it.flag && parseField(it.flag); if (p?.key === 'operationName' && !p.fromStdin) opName = p.value; }
    const scan = (doc, name = opName) => {
      const r = attributeGraphqlDocument(doc, name);
      for (const v of r.bodyVars) bodyVars.add(v);
      for (const v of r.objectVars) objectVars.add(v);
      return r.doc;
    };
    if (inputFromStdin) {
      markJsonStdin((j) => {
        if (typeof j.query !== 'string') return j;
        const query = scan(j.query, typeof j.operationName === 'string' ? j.operationName : null);
        if (!j.variables || typeof j.variables !== 'object') return { ...j, query };
        const variables = Object.fromEntries(Object.entries(j.variables).map(([k, v]) => [k, bodyVars.has(k) ? withAgentMarker(v) : objectVars.has(k) ? markBodies(v) : v]));
        return { ...j, query, variables };
      });
    }
    // The document can come after its variables in argv, so read it before marking the variables.
    const docs = new Map();
    for (const it of items) {
      const p = it.flag && parseField(it.flag);
      if (!p || p.key !== 'query') continue;
      if (p.fromStdin) markStdin(scan);
      else docs.set(it.flag, `query=${scan(p.value)}`);
    }
    const isBody = (k) => bodyVars.has(k) || (k.endsWith('[body]') && objectVars.has(k.slice(0, k.indexOf('['))));
    return markFields(isBody, (f) => docs.get(f) ?? f.value);
  }

  if (method !== 'POST' || typeof path !== 'string' || !COMMENT_API_PATHS.some((re) => re.test(path))) return rebuild((f) => f.value);
  // A review carries its own body and may carry inline comments (`comments[].body`).
  if (inputFromStdin) markJsonStdin((j) => ({ ...j, ...(typeof j.body === 'string' ? { body: withAgentMarker(j.body) } : {}), ...(Array.isArray(j.comments) ? { comments: markBodies(j.comments) } : {}) }));
  return markFields((k) => k === 'body' || (k.startsWith('comments[') && k.endsWith('[body]')));
}
