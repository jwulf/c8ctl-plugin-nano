// A small TOML reader for checks that must not be fooled by comments, strings or layout (issue #745).
//
// It reads a whole document and lists every key with its scalar value. It checks only what it needs to
// find keys safely, so it is not a validator, but anything it does not understand throws: callers treat
// that as "unknown". Errors never quote the document, which may hold credentials.

const ESCAPES = { b: '\b', t: '\t', n: '\n', f: '\f', r: '\r', e: '\x1b', '"': '"', '\\': '\\' };

/**
 * Every `key = value` in `text`, in order, as `{ path, value }`. `path` is the full key including its
 * table. `value` is the string for a TOML string, otherwise `undefined` (number, boolean, date, array).
 * An inline table is listed key by key; an empty one is `{ path, value: undefined, table: true }`.
 * @param {string} text
 * @returns {Array<{ path: string[], value: string | undefined, table?: boolean }>}
 */
export function tomlEntries(text) {
  const src = String(text).replace(/^\uFEFF/, '');
  const out = [];
  let i = 0;
  const fail = (what) => { throw new Error(`invalid TOML: ${what} at offset ${i}`); };
  const match = (re) => { re.lastIndex = i; const m = re.exec(src); if (m) i += m[0].length; return m; };
  const spaces = () => match(/[ \t]*/y);
  const comment = () => match(/#[^\n]*/y);
  const blank = () => { do match(/\s*/y); while (comment()); };
  const endOfLine = () => { spaces(); comment(); if (i < src.length && !match(/\r?\n/y)) fail('unexpected text'); };
  const expect = (ch) => { if (src[i] !== ch) fail(`expected ${ch}`); i++; };

  const string = () => {
    const quote = src[i];
    const multi = src.startsWith(quote.repeat(3), i);
    i += multi ? 3 : 1;
    if (multi) match(/\r?\n/y);
    let s = '';
    for (;;) {
      if (i >= src.length) fail('unterminated string');
      if (multi && src.startsWith(quote.repeat(3), i)) {
        // Up to two quotes may directly precede the closing delimiter.
        const run = match(quote === '"' ? /"{3,5}/y : /'{3,5}/y)[0].length;
        return s + quote.repeat(run - 3);
      }
      const ch = src[i];
      if (!multi && ch === quote) { i++; return s; }
      if (!multi && ch === '\n') fail('unterminated string');
      if (ch !== '\\' || quote === "'") { s += ch; i++; continue; }
      i++;
      if (multi && match(/[ \t]*\r?\n\s*/y)) continue; // line-ending backslash
      const hex = match(/x([0-9a-fA-F]{2})|u([0-9a-fA-F]{4})|U([0-9a-fA-F]{8})/y);
      if (hex) { s += String.fromCodePoint(parseInt(hex[1] ?? hex[2] ?? hex[3], 16)); continue; }
      if (!Object.hasOwn(ESCAPES, src[i] ?? '')) fail('unknown escape');
      s += ESCAPES[src[i++]];
    }
  };

  const keyPath = () => {
    const path = [];
    do {
      spaces();
      path.push(src[i] === '"' || src[i] === "'" ? string() : (match(/[\w-]+/y) ?? fail('expected a key'))[0]);
      spaces();
    } while (match(/\./y));
    return path;
  };

  const value = (path, emit) => {
    spaces();
    const ch = src[i];
    if (ch === '"' || ch === "'") { emit({ path, value: string() }); return; }
    if (ch === '[') {
      i++;
      for (blank(); src[i] !== ']'; blank()) {
        value(path, () => {});
        blank();
        if (src[i] !== ']') expect(',');
      }
      i++;
      emit({ path, value: undefined });
      return;
    }
    if (ch === '{') {
      i++;
      blank();
      if (src[i] === '}') emit({ path, value: undefined, table: true });
      while (src[i] !== '}') {
        const key = keyPath();
        expect('=');
        value([...path, ...key], emit);
        blank();
        if (src[i] !== '}') { expect(','); blank(); }
      }
      i++;
      return;
    }
    // Number, boolean or date; a date and its time may be separated by one space.
    if (!match(/\d{4}-\d\d-\d\d \d\d:[\w:.+-]+|[\w:.+-]+/y)) fail('expected a value');
    emit({ path, value: undefined });
  };

  let table = [];
  for (blank(); i < src.length; blank()) {
    if (src[i] === '[') {
      const close = match(/\[\[?/y)[0].length;
      table = keyPath();
      for (let n = 0; n < close; n++) expect(']');
    } else {
      const key = keyPath();
      expect('=');
      value([...table, ...key], (entry) => out.push(entry));
    }
    endOfLine();
  }
  return out;
}
