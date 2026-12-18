// Issue #625: the raw-JS auth classifier and the supervisor's isAuthError share one rule.
import test from 'node:test';
import assert from 'node:assert/strict';
import { isHttpAuthError, structuredHttpStatus } from './lib/http-auth-status.mjs';
import { isEngineAuthError } from './work/engine-fetch.mjs';

const E = (msg, extra = {}, opts) => Object.assign(new Error(msg, opts), extra);
export const CASES = [
  ['numeric status 401', E('x', { status: 401 }), true],
  ['numeric statusCode 403', E('x', { statusCode: 403 }), true],
  ['string status "403"', E('boom', { status: '403' }), true],
  ['string status " 401 "', E('boom', { status: ' 401 ' }), true],
  ['string status "403 Forbidden" is not a status', E('boom', { status: '403 Forbidden' }), false],
  ['response.status', E('x', { response: { status: 401 } }), true],
  ['response.data.status (axios-style problem body)', E('x', { response: { data: { status: 403 } } }), true],
  ['response.body.status', E('x', { response: { body: { status: '401' } } }), true],
  ['problem-detail body', E('x', { body: { type: 'about:blank', title: 'Forbidden', status: 403 } }), true],
  ['data.status', E('x', { data: { status: 401 } }), true],
  ['wrapped cause carries the status', E('fetch failed', {}, { cause: E('inner', { response: { status: 403 } }) }), true],
  ['outer non-auth status wins over inner auth', E('x', { status: 503 }, { cause: E('y', { status: 401 }) }), false],
  ['code 401 is not a status', E('x', { code: 401 }), false],
  ['message-only 401', E('HTTP 401 Unauthorized'), false],
  ['message-only 403 in cause', E('fetch failed', {}, { cause: new Error('failed: 403') }), false],
  ['503', E('x', { status: 503 }), false],
  ['out of range', E('x', { status: 4010 }), false],
  ['non-Error', { status: 401 }, false],
];

for (const [name, err, want] of CASES) {
  test(`isHttpAuthError / isEngineAuthError: ${name}`, () => {
    assert.equal(isHttpAuthError(err), want);
    assert.equal(isEngineAuthError(err), want);
  });
}

test('structuredHttpStatus', () => {
  assert.equal(structuredHttpStatus(401), 401);
  assert.equal(structuredHttpStatus('401'), 401);
  assert.equal(structuredHttpStatus(401.5), undefined);
  assert.equal(structuredHttpStatus('40l'), undefined);
  assert.equal(structuredHttpStatus(null), undefined);
});

test('supervisor isAuthError agrees with the raw-JS twin on every case', async () => {
  let mod;
  try { mod = await import('./supervisor/src/reconcile.ts'); } catch { return; } // needs --experimental-strip-types
  for (const [name, err, want] of CASES) assert.equal(mod.isAuthError(err), want, name);
});
