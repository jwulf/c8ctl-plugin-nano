// The structured HTTP auth classifier (issues #466, #625). Raw-JS twin of
// `isAuthError` in supervisor/src/reconcile.ts; keep the two in step
// (http-auth-status.test.mjs runs the same table against both).
//
// Rule: walk the bounded `cause` chain; on each link look for a structured HTTP
// status in these places, in order: `status`, `statusCode`, `response.status`,
// `response.statusCode`, `response.data.status`, `response.body.status`,
// `data.status`, `body.status` (RFC 9457 problem-detail bodies). A status is a
// number, or a string of exactly three digits, in 100..599. The FIRST status
// found decides: 401/403 => auth, anything else => not auth. No status => not
// auth. Message text and `code` fields are never inspected: a `code` is not an
// HTTP status (it is ECONNRESET, a gRPC code, an SDK enum…), and message text
// is ambiguous ("retrying after 403s", ids containing 401). Sources must attach
// the status instead (the C8 REST reader does: work/auto-job-types.mjs).

export const AUTH_HTTP_STATUSES = new Set([401, 403]);
export const AUTH_CHAIN_DEPTH = 7;

export function structuredHttpStatus(v) {
  let n;
  if (typeof v === 'number') n = v;
  else if (typeof v === 'string' && /^\s*\d{3}\s*$/.test(v)) n = Number(v.trim());
  else return undefined;
  return Number.isInteger(n) && n >= 100 && n <= 599 ? n : undefined;
}

const obj = (v) => (v && typeof v === 'object' ? v : undefined);

function candidates(c) {
  const r = obj(c.response);
  return [c.status, c.statusCode, r?.status, r?.statusCode,
    obj(r?.data)?.status, obj(r?.body)?.status, obj(c.data)?.status, obj(c.body)?.status];
}

/** First structured HTTP status in the bounded cause chain, or undefined. */
export function findHttpStatus(err) {
  let cur = err;
  for (let i = 0; obj(cur) && i < AUTH_CHAIN_DEPTH; i++) {
    for (const v of candidates(cur)) {
      const n = structuredHttpStatus(v);
      if (n !== undefined) return n;
    }
    cur = cur.cause;
  }
  return undefined;
}

export function isHttpAuthError(err) {
  if (!(err instanceof Error)) return false;
  const n = findHttpStatus(err);
  return n !== undefined && AUTH_HTTP_STATUSES.has(n);
}
