// Tests for the Gap-2 result re-emit nudge (#678): a clean agent run that emits
// no machine-readable result gets exactly one bounded re-emit turn before the
// harness accepts an empty result. The re-run is injected so these tests never
// spawn a real model.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { buildResultNudgePrompt, resolveAgentResultWithNudge, buildAgentStdin } from './c8ctl-plugin.js';

const nudgeFixture = () => ({
  profile: { name: 'copilot', rank: 'senior', model: 'Opus', capabilities: ['pr-review'] },
  job: { jobKey: '1', type: 'senior:pr-review', variables: { prompt: 'original task' } },
  envelope: { task: { prompt: 'original task', allowPr: false }, setup: {} },
});

function tmpResultFile() {
  const dir = mkdtempSync(join(tmpdir(), 'nudge-'));
  return { dir, file: join(dir, 'result.json') };
}

test('buildResultNudgePrompt steers a re-emit, forbids redoing work, echoes prior output', () => {
  const p = buildResultNudgePrompt('...prior transcript: verdict APPROVE...');
  assert.match(p, /AGENT_RESULT_FILE/);
  assert.match(p, /Do NOT redo the work/);
  assert.match(p, /::nano:result::/);
  assert.match(p, /verdict APPROVE/, 'echoes the prior output as context');
});

test('buildResultNudgePrompt caps the echoed transcript', () => {
  const huge = 'x'.repeat(100_000);
  const p = buildResultNudgePrompt(huge);
  // The prompt is the fixed scaffold plus a capped tail of the transcript, never the whole thing.
  assert.ok(p.length < 40_000, `nudge prompt should be capped, got ${p.length}`);
});

test('buildResultNudgePrompt leads with the stdout sentinel when no result file is available', () => {
  const withFile = buildResultNudgePrompt('prior', { hasResultFile: true });
  assert.match(withFile, /> "\$AGENT_RESULT_FILE"/, 'file path is the primary instruction when a file exists');

  const noFile = buildResultNudgePrompt('prior', { hasResultFile: false });
  assert.match(noFile, /::nano:result::/, 'still offers the stdout sentinel');
  assert.match(noFile, /unset\/empty/, 'explains AGENT_RESULT_FILE is unavailable');
  assert.doesNotMatch(noFile, /> "\$AGENT_RESULT_FILE"/, 'does not tell the agent to write an unusable file');
});

test('nudges once and recovers a dropped result (agent writes the file on the re-emit turn)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    let reruns = 0;
    const result = { ok: true, stdout: 'Round complete — converged (prose only, no JSON emitted).' };
    const rerun = async (text) => {
      reruns++;
      assert.match(text, /AGENT_RESULT_FILE/);
      // Simulate the agent obeying the nudge: write the structured result.
      writeFileSync(file, JSON.stringify({ status: 'converged', summary: 'recovered' }));
      return { ok: true, stdout: '::nano:result:: {"status":"converged"}' };
    };
    const { stdout, nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(nudged, true);
    assert.equal(reruns, 1, 'nudges exactly once');
    // The result file the caller reads afterwards now carries the recovered result.
    const { readAgentResultFile } = await import('./c8ctl-plugin.js');
    assert.deepEqual(readAgentResultFile(file), { status: 'converged', summary: 'recovered' });
    assert.match(stdout, /::nano:result::/, 'nudge stdout is appended for the caller-side parse');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('does NOT nudge a run whose agent reported a blocked ACP outcome (it escalates instead)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    let reruns = 0;
    const rerun = async () => { reruns++; return { ok: true, stdout: '' }; };
    const blocked = { ok: true, stdout: 'Blocked: need GH_TOKEN', acpOutcome: { status: 'blocked', summary: 'need GH_TOKEN' } };
    assert.equal((await resolveAgentResultWithNudge({ result: blocked, resultFile: file, rerun })).nudged, false);
    assert.equal(reruns, 0);
    // A `completed` outcome carries no job-specific status, so the nudge still runs.
    const completed = { ok: true, stdout: 'Opened PR #5', acpOutcome: { status: 'completed', summary: 'Opened PR #5' } };
    assert.equal((await resolveAgentResultWithNudge({ result: completed, resultFile: file, rerun })).nudged, true);
    assert.equal(reruns, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('an empty / reserved-keys-only result file does NOT shadow a blocked ACP outcome (no nudge)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    let reruns = 0;
    const rerun = async () => { reruns++; return { ok: true, stdout: '' }; };
    // The agent wrote a result FILE, but it carries no effective vars: an empty
    // object, or only reserved / io.nanobpm.* keys. Raw `??` precedence would let
    // this present-but-empty object win over the `blocked` ACP outcome and force a
    // needless nudge; the outcome must short-circuit it instead.
    for (const empty of ['{}', '{"io.nanobpm.agentResult":{"x":1}}', '{"status":null}']) {
      writeFileSync(file, empty);
      const blocked = { ok: true, stdout: 'Blocked: need GH_TOKEN', acpOutcome: { status: 'blocked', summary: 'need GH_TOKEN' } };
      const { nudged, acpOutcome } = await resolveAgentResultWithNudge({ result: blocked, resultFile: file, rerun });
      assert.equal(nudged, false, `empty result ${empty} must not shadow the blocked outcome`);
      assert.deepEqual(acpOutcome, { status: 'blocked', summary: 'need GH_TOKEN' });
    }
    assert.equal(reruns, 0, 'the blocked outcome escalates — never nudged');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('a null-valued-only result file (no ACP outcome) still triggers the nudge (#263)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    // `{"status":null}` survives sanitizeResultVars key-wise (status is not a
    // reserved key) but carries NO effective value, so with no ACP outcome to fall
    // back on it is exactly the dropped-result case the nudge must recover: a
    // key-count-only predicate would wrongly treat it as usable and skip the nudge.
    for (const empty of ['{"status":null}', '{"summary":null,"status":null}']) {
      writeFileSync(file, empty);
      let reruns = 0;
      const rerun = async () => { reruns++; return { ok: true, stdout: '::nano:result:: {"status":"addressed"}' }; };
      const result = { ok: true, stdout: 'did work but only wrote a null-valued result' };
      const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
      assert.equal(nudged, true, `null-valued result ${empty} must not be treated as usable`);
      assert.equal(reruns, 1);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('propagates the rerun turn OWN acpOutcome back to the caller (#263)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    // First turn wrote no result and no outcome; the nudge turn reports a `blocked`
    // outcome via `_meta.outcome` but writes no file/sentinel. The nudge's outcome
    // must be surfaced to the caller so workAgent escalates and records it.
    const result = { ok: true, stdout: 'did work, dropped result, no outcome' };
    const rerun = async () => ({ ok: true, stdout: 'still no file', acpOutcome: { status: 'blocked', summary: 'need GH_TOKEN on the rerun' } });
    const { nudged, acpOutcome } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(nudged, true);
    assert.deepEqual(acpOutcome, { status: 'blocked', summary: 'need GH_TOKEN on the rerun' },
      'the rerun turn\'s outcome reaches the caller instead of being discarded');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('falls back to the first-turn acpOutcome when the rerun reports none (#263)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    // The first turn already carried a `completed` outcome (which does not skip the
    // nudge). The nudge turn reports no outcome, so the first turn's is preserved.
    const result = { ok: true, stdout: 'opened PR', acpOutcome: { status: 'completed', summary: 'opened PR #7' } };
    const rerun = async () => ({ ok: true, stdout: 'still no result' });
    const { nudged, acpOutcome } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(nudged, true);
    assert.deepEqual(acpOutcome, { status: 'completed', summary: 'opened PR #7' },
      'the first turn\'s outcome is kept when the rerun reports none');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('the no-nudge early return echoes the incoming acpOutcome (#263)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    const blocked = { ok: true, stdout: 'Blocked: need GH_TOKEN', acpOutcome: { status: 'blocked', summary: 'need GH_TOKEN' } };
    const { nudged, acpOutcome } = await resolveAgentResultWithNudge({ result: blocked, resultFile: file, rerun: async () => ({ ok: true, stdout: '' }) });
    assert.equal(nudged, false);
    assert.deepEqual(acpOutcome, { status: 'blocked', summary: 'need GH_TOKEN' },
      'the early return still surfaces the outcome the caller relies on');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('does NOT nudge when the first turn already produced a result', async () => {
  const { dir, file } = tmpResultFile();
  try {
    writeFileSync(file, JSON.stringify({ status: 'addressed' }));
    let reruns = 0;
    const result = { ok: true, stdout: 'did the work' };
    const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun: async () => { reruns++; return { ok: true, stdout: '' }; } });
    assert.equal(nudged, false);
    assert.equal(reruns, 0, 'no re-run when a result already exists');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('nudges when the result file is an empty object (no effective vars)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    writeFileSync(file, JSON.stringify({}));
    let reruns = 0;
    const result = { ok: true, stdout: 'did the work but emitted an empty {}' };
    const rerun = async () => { reruns++; writeFileSync(file, JSON.stringify({ status: 'addressed' })); return { ok: true, stdout: '::nano:result:: {"status":"addressed"}' }; };
    const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(nudged, true, 'an empty {} is not a usable result — must nudge');
    assert.equal(reruns, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('nudges when the result carries only reserved keys (sanitized away to nothing)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    // Reserved / io.nanobpm.* keys are stripped by sanitizeResultVars, leaving no
    // effective vars — downstream sees no status, so this must still nudge.
    writeFileSync(file, JSON.stringify({ 'io.nanobpm.agentResult': { exitCode: 0 } }));
    let reruns = 0;
    const result = { ok: true, stdout: 'did the work but only reserved keys landed' };
    const rerun = async () => { reruns++; writeFileSync(file, JSON.stringify({ status: 'converged' })); return { ok: true, stdout: '::nano:result:: {"status":"converged"}' }; };
    const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(nudged, true, 'reserved-keys-only is not a usable result — must nudge');
    assert.equal(reruns, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('does NOT nudge a silent run (no stdout) — that is a crash/hang, not a dropped result', async () => {
  const { dir, file } = tmpResultFile();
  try {
    let reruns = 0;
    const result = { ok: true, stdout: '   ' };
    const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun: async () => { reruns++; return { ok: true, stdout: '' }; } });
    assert.equal(nudged, false);
    assert.equal(reruns, 0);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('does NOT nudge a failed run', async () => {
  const { dir, file } = tmpResultFile();
  try {
    let reruns = 0;
    const result = { ok: false, stdout: 'boom' };
    const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun: async () => { reruns++; return { ok: true, stdout: '' }; } });
    assert.equal(nudged, false);
    assert.equal(reruns, 0);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('nudges and recovers via the stdout sentinel when resultFile is null (temp dir creation failed)', async () => {
  // No result file could be created, so recovery is possible ONLY via the
  // `::nano:result::` stdout sentinel. The nudge must still fire and recover.
  let reruns = 0;
  const result = { ok: true, stdout: 'did the work but dropped the result' };
  const rerun = async () => { reruns++; return { ok: true, stdout: '::nano:result:: {"status":"addressed","summary":"recovered via stdout"}' }; };
  const { stdout, nudged } = await resolveAgentResultWithNudge({ result, resultFile: null, rerun });
  assert.equal(nudged, true, 'nudges even without a result file');
  assert.equal(reruns, 1, 'nudges exactly once');
  assert.match(stdout, /::nano:result:: \{"status":"addressed"/, 'appends the recovered sentinel to stdout');
});

test('does NOT nudge when resultFile is null but stdout already carries a sentinel result', async () => {
  let reruns = 0;
  const result = { ok: true, stdout: '::nano:result:: {"status":"converged","summary":"all done"}' };
  const { nudged } = await resolveAgentResultWithNudge({ result, resultFile: null, rerun: async () => { reruns++; return { ok: true, stdout: '' }; } });
  assert.equal(nudged, false, 'a usable stdout-only result needs no nudge');
  assert.equal(reruns, 0);
});

test('the nudge re-caps combined stdout to MAX_CAPTURE_BYTES, keeping the tail sentinel and flagging truncation', async () => {
  const MAX = 1_048_576; // MAX_CAPTURE_BYTES (1 MiB)
  // First turn already filled the whole capture cap with prose (truncated true),
  // then the nudge appends a recovery sentinel. The combined output must be
  // trimmed back to the cap, keep the trailing sentinel, and report truncation.
  const result = { ok: true, stdout: 'X'.repeat(MAX), truncated: true };
  const sentinel = '::nano:result:: {"status":"addressed","summary":"recovered after a huge first turn"}';
  const rerun = async () => ({ ok: true, stdout: sentinel });
  const { stdout, nudged, truncated } = await resolveAgentResultWithNudge({ result, resultFile: null, rerun });
  assert.equal(nudged, true);
  assert.equal(truncated, true, 'reports truncation when the combined output exceeds the cap');
  assert.ok(Buffer.byteLength(stdout, 'utf8') <= MAX, 'combined stdout is capped to MAX_CAPTURE_BYTES');
  assert.ok(stdout.endsWith(sentinel), 'keeps the tail so the recovery sentinel survives');
});

test('the nudge does NOT flag truncation when the combined output fits under the cap', async () => {
  const result = { ok: true, stdout: 'did work, dropped result' };
  const rerun = async () => ({ ok: true, stdout: '::nano:result:: {"status":"addressed","summary":"ok"}' });
  const { truncated } = await resolveAgentResultWithNudge({ result, resultFile: null, rerun });
  assert.equal(truncated, false, 'small combined output is not marked truncated');
});

test('the nudge preserves the FIRST-turn truncation flag even when the combined output fits the cap', async () => {
  // The first turn was already truncated, but the returned stdout still begins
  // with that clipped stdout0. A short nudge leaves capped.truncated false, so the
  // function must OR in the incoming flag rather than reporting truncated: false.
  const result = { ok: true, stdout: 'did work, dropped result', truncated: true };
  const rerun = async () => ({ ok: true, stdout: '::nano:result:: {"status":"addressed","summary":"ok"}' });
  const { nudged, truncated } = await resolveAgentResultWithNudge({ result, resultFile: null, rerun });
  assert.equal(nudged, true);
  assert.equal(truncated, true, 'first-turn truncation is preserved through the nudge');
});

test('the no-nudge early return echoes the incoming truncated flag (not a hardcoded false)', async () => {
  // Already-usable result short-circuits the nudge; the returned `stdout` is the
  // incoming (already truncated) stdout, so the returned `truncated` must reflect
  // that instead of a hardcoded false.
  let reruns = 0;
  const result = { ok: true, stdout: '::nano:result:: {"status":"converged","summary":"done"}', truncated: true };
  const { nudged, truncated } = await resolveAgentResultWithNudge({ result, resultFile: null, rerun: async () => { reruns++; return { ok: true, stdout: '' }; } });
  assert.equal(nudged, false, 'a usable result skips the nudge');
  assert.equal(reruns, 0);
  assert.equal(truncated, true, 'early return preserves the incoming truncated flag');
});

test('a throwing / still-empty re-emit turn degrades safely (nudged, but no crash)', async () => {
  const { dir, file } = tmpResultFile();
  try {
    const result = { ok: true, stdout: 'prose only' };
    // rerun throws — must be swallowed; stdout unchanged; still reported as nudged.
    const { stdout, nudged } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun: async () => { throw new Error('nudge run failed'); } });
    assert.equal(nudged, true);
    assert.equal(stdout, 'prose only');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('non-nudge stdin is the plain JSON job envelope for every mode', () => {
  const { profile, job, envelope } = nudgeFixture();
  for (const acp of [false, true]) {
    const stdin = buildAgentStdin(profile, job, envelope, { nudgePayload: null, acp });
    const parsed = JSON.parse(stdin);
    assert.equal(parsed.jobKey, '1');
    assert.equal(parsed.prompt, 'original task');
    assert.equal(parsed.task.task.prompt, 'original task');
  }
});

test('a nudge keeps the JSON envelope for non-ACP and only overrides the prompt fields', () => {
  const { profile, job, envelope } = nudgeFixture();
  const nudge = buildResultNudgePrompt('prior output');
  const stdin = buildAgentStdin(profile, job, envelope, { nudgePayload: nudge, acp: false });
  // Non-ACP harnesses read JSON off stdin — the envelope shape must survive.
  const parsed = JSON.parse(stdin);
  assert.equal(parsed.jobKey, '1', 'still the structured job envelope, not a bare string');
  assert.equal(parsed.prompt, nudge, 'top-level prompt reflects the nudge');
  assert.equal(parsed.task.task.prompt, nudge, 'reserved task.task.prompt reflects the nudge');
  // The shared envelope must not be mutated by the override.
  assert.equal(envelope.task.prompt, 'original task', 'source envelope is left untouched');
});

test('a nudge is delivered as the raw prompt string in ACP mode', () => {
  const { profile, job, envelope } = nudgeFixture();
  const nudge = buildResultNudgePrompt('prior output');
  const stdin = buildAgentStdin(profile, job, envelope, { nudgePayload: nudge, acp: true });
  // ACP writes stdin verbatim as the session/prompt text — it must be the raw nudge.
  assert.equal(stdin, nudge);
});

// #301: a turn cut off by its budget (max_turn_requests) must not be nudged into
// a false "completed".
test('#301 acpStopReasonFrom / isTruncatedStopReason', async () => {
  const { acpStopReasonFrom, isTruncatedStopReason } = await import('./c8ctl-plugin.js');
  assert.equal(acpStopReasonFrom({ stopReason: 'max_turn_requests' }), 'max_turn_requests');
  assert.equal(acpStopReasonFrom({}), null);
  assert.equal(isTruncatedStopReason('end_turn'), false);
  assert.equal(isTruncatedStopReason(null), false);
  assert.equal(isTruncatedStopReason('max_turn_requests'), true);
  assert.equal(isTruncatedStopReason('max_tokens'), true);
});

test('#301 end_turn nudge no longer asserts completion and allows blocked', () => {
  const p = buildResultNudgePrompt('prior', { stopReason: 'end_turn' });
  assert.doesNotMatch(p, /You already completed the task/);
  assert.match(p, /blocked/);
});

test('#301 max_turn_requests sends a budget continuation, not the "already completed" nudge', async () => {
  const { dir, file } = tmpResultFile();
  try {
    let sent = null;
    const lines = [];
    const out = await resolveAgentResultWithNudge({
      result: { ok: true, stdout: 'working… stopped after 300 LLM calls', stopReason: 'max_turn_requests' },
      resultFile: file,
      logger: { info: (m) => lines.push(m), warn: (m) => lines.push(m) },
      rerun: async (text) => { sent = text; writeFileSync(file, JSON.stringify({ status: 'completed' })); return { ok: true, stdout: 'done' }; },
    });
    assert.equal(out.nudged, true);
    assert.doesNotMatch(sent, /You already completed/);
    assert.doesNotMatch(sent, /Do NOT redo the work, re-run tools, edit files, push/);
    assert.match(sent, /CUT OFF/);
    assert.match(sent, /max_turn_requests/);
    assert.match(sent, /commit/);
    assert.ok(lines.some((l) => /stopReason=max_turn_requests/.test(l)), 'stop reason is logged');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('#301 a max_turn_requests "completed" without delivery is downgraded to blocked', async () => {
  const { downgradeBudgetStopResult } = await import('./c8ctl-plugin.js');
  const raw = { status: 'completed', summary: 'all green' };
  const noGit = downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: null });
  assert.equal(noGit.status, 'blocked');
  assert.equal(noGit.claimedStatus, 'completed');
  assert.equal(noGit.stopReason, 'max_turn_requests');
  assert.match(noGit.question, /max_turn_requests/);
  const notPushed = downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: { commits: [], pushed: false } });
  assert.equal(notPushed.status, 'blocked');
  assert.equal(downgradeBudgetStopResult(null, { stopReason: 'max_tokens' }).status, 'blocked');
  // Delivered → untouched. (An OPEN PR proves delivery; a bare `found` with no
  // state fails closed — see the #302 isWorkDelivered tests below.)
  assert.equal(downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: { pr: { found: true, number: 1, state: 'OPEN' } } }), raw);
  assert.equal(downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: { commits: ['a'], pushed: true } }), raw);
  // end_turn / absent → untouched; honest blocked → untouched.
  assert.equal(downgradeBudgetStopResult(raw, { stopReason: 'end_turn' }), raw);
  assert.equal(downgradeBudgetStopResult(raw, {}), raw);
  const blocked = { status: 'blocked', question: 'q' };
  assert.equal(downgradeBudgetStopResult(blocked, { stopReason: 'max_turn_requests' }), blocked);
});

test('#301 buildResultEnvelope records stopReason', async () => {
  const { buildResultEnvelope } = await import('./c8ctl-plugin.js');
  if (typeof buildResultEnvelope !== 'function') return;
  const env = buildResultEnvelope({ ok: true, stdout: '', stopReason: 'max_turn_requests', budgetDowngraded: true }, {});
  assert.equal(env.stopReason, 'max_turn_requests');
  assert.equal(env.budgetDowngraded, true);
});

// --- Copilot review on #302 (round 2) ---------------------------------------

// discussion_r4464312531: a budget-cut continuation must NOT tell the agent to
// push — the fresh nudge session runs without the task's branch/push policy, so
// a push could bypass `branch.push=false` / publish to the base. Commit locally
// only; the harness (finalizeGit) pushes when the task allows it.
test('#302 the budget-continuation nudge asks for a LOCAL commit only, never a push', () => {
  const p = buildResultNudgePrompt('prior', { stopReason: 'max_turn_requests' });
  assert.match(p, /commit/i, 'still asks the agent to preserve work by committing');
  assert.doesNotMatch(p, /do NOT push|pushes for you|supervisor owns/i, 'no stale push-ownership guidance (#449)');
  assert.doesNotMatch(p, /and push them to your branch/i, 'the old "commit and push" instruction is gone');
});

// discussion_r4464312576: `reconcileAgentPr` searches `--state all`, so a CLOSED,
// unmerged PR on the branch must NOT count as delivery proof — only OPEN/MERGED.
test('#302 isWorkDelivered excludes closed, unmerged PRs from the delivery proof', async () => {
  const { isWorkDelivered } = await import('./c8ctl-plugin.js');
  // No git at all → not delivered.
  assert.equal(isWorkDelivered(null), false);
  assert.equal(isWorkDelivered(undefined), false);
  // Open / merged PR → delivered.
  assert.equal(isWorkDelivered({ pr: { found: true, state: 'OPEN' } }), true);
  assert.equal(isWorkDelivered({ pr: { found: true, state: 'MERGED' } }), true);
  // Closed, unmerged PR with no pushed commits → NOT delivered.
  assert.equal(isWorkDelivered({ pr: { found: true, state: 'CLOSED' } }), false);
  // A closed PR must not mask the commit proof either way.
  assert.equal(isWorkDelivered({ pr: { found: true, state: 'CLOSED' }, pushed: true, commits: ['a'] }), true,
    'pushed commits still prove delivery even alongside a closed PR');
  assert.equal(isWorkDelivered({ pr: { found: true, state: 'CLOSED' }, pushed: false, commits: [] }), false);
  // An unknown/absent PR state fails closed (not delivered on the PR alone).
  assert.equal(isWorkDelivered({ pr: { found: true } }), false);
  // Commit proof unchanged (no PR).
  assert.equal(isWorkDelivered({ pushed: true, commits: ['a'] }), true);
  assert.equal(isWorkDelivered({ pushed: false, commits: ['a'] }), false);
  assert.equal(isWorkDelivered({ pushed: true, commits: [] }), false);
});

// discussion_r4464312576 (cont.): a budget-cut "completed" whose only "delivery"
// is a closed, unmerged PR is downgraded to blocked.
test('#302 a max_turn_requests "completed" backed only by a closed PR is downgraded to blocked', async () => {
  const { downgradeBudgetStopResult } = await import('./c8ctl-plugin.js');
  const raw = { status: 'completed', summary: 'done' };
  const closedPr = { pr: { found: true, state: 'CLOSED', number: 7 }, pushed: false, commits: [] };
  const out = downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: closedPr });
  assert.equal(out.status, 'blocked', 'a closed, unmerged PR is not delivery — downgrade to blocked');
  assert.equal(out.claimedStatus, 'completed');
  // An OPEN PR still counts as delivered → untouched.
  assert.equal(downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: { pr: { found: true, state: 'OPEN' } } }), raw);
});

// "Previously missed" (Copilot review on #302, round 3): `needs_input` is a
// supported non-success status carrying the actual `question` a human must
// answer. A budget-cut `needs_input` must be preserved, not rewritten to
// `blocked` with the generic budget-retry question (which loses the real one).
test('#302 a max_turn_requests needs_input keeps its status and question', async () => {
  const { downgradeBudgetStopResult } = await import('./c8ctl-plugin.js');
  const raw = { status: 'needs_input', summary: 'need a base branch', question: 'which base branch?' };
  // No delivery → still preserved (needs_input is an honest non-success).
  assert.equal(downgradeBudgetStopResult(raw, { stopReason: 'max_turn_requests', git: null }), raw);
  assert.equal(downgradeBudgetStopResult(raw, { stopReason: 'max_tokens', git: { pushed: false, commits: [] } }), raw);
  // A claimed success is still downgraded (needs_input does not mask it).
  const done = { status: 'completed', summary: 'done' };
  assert.equal(downgradeBudgetStopResult(done, { stopReason: 'max_turn_requests', git: null }).status, 'blocked');
});

// discussion_r4464312610: the nudge turn's OWN stopReason must propagate so the
// delivery check fires when EITHER turn was cut off.
test('#302 resolveAgentResultWithNudge propagates the nudge turn stopReason', async () => {
  const { dir, file } = tmpResultFile();
  try {
    // First turn ended cleanly (end_turn) but dropped its result; the nudge turn
    // is ITSELF cut off (max_turn_requests) after writing "completed". The
    // effective stopReason must be the nudge's truncated reason.
    const result = { ok: true, stdout: 'did work, dropped result', stopReason: 'end_turn' };
    const rerun = async () => {
      writeFileSync(file, JSON.stringify({ status: 'completed' }));
      return { ok: true, stdout: 'wrote result', stopReason: 'max_turn_requests' };
    };
    const out = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(out.nudged, true);
    assert.equal(out.stopReason, 'max_turn_requests', 'the truncated nudge reason becomes the effective reason');
    assert.equal(out.nudgeStopReason, 'max_turn_requests', 'the nudge turn own reason is surfaced for audit');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('#302 a clean nudge keeps the first turn stopReason as the effective one', async () => {
  const { dir, file } = tmpResultFile();
  try {
    // First turn was budget-cut; the nudge turn ends cleanly. The effective reason
    // stays the first turn's truncated reason (the nudge recovered the result).
    const result = { ok: true, stdout: 'cut off mid-work', stopReason: 'max_turn_requests' };
    const rerun = async () => {
      writeFileSync(file, JSON.stringify({ status: 'blocked', summary: 'partial', question: 'continue?' }));
      return { ok: true, stdout: 'done', stopReason: 'end_turn' };
    };
    const out = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    assert.equal(out.stopReason, 'max_turn_requests', 'a clean nudge does not erase the first turn truncated reason');
    assert.equal(out.nudgeStopReason, 'end_turn', 'the nudge own reason is still recorded');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('#302 the downgrade check applies when the NUDGE turn was cut off (first turn end_turn)', async () => {
  // End-to-end of the review scenario: first turn end_turn + dropped result, the
  // nudge writes status:"completed" but is cut off (max_turn_requests) and no PR /
  // pushed commits exist. Feeding the propagated effective stopReason into the
  // downgrade must turn the false "completed" into "blocked".
  const { downgradeBudgetStopResult } = await import('./c8ctl-plugin.js');
  const { dir, file } = tmpResultFile();
  try {
    const result = { ok: true, stdout: 'did work, dropped result', stopReason: 'end_turn' };
    const rerun = async () => {
      writeFileSync(file, JSON.stringify({ status: 'completed', summary: 'all done' }));
      return { ok: true, stdout: 'wrote result', stopReason: 'max_turn_requests' };
    };
    const { stopReason: effectiveStopReason } = await resolveAgentResultWithNudge({ result, resultFile: file, rerun });
    // The caller feeds the effective reason into the delivery check.
    const { readAgentResultFile } = await import('./c8ctl-plugin.js');
    const raw = readAgentResultFile(file);
    const honest = downgradeBudgetStopResult(raw, { stopReason: effectiveStopReason, git: { pr: null, pushed: false, commits: [] } });
    assert.equal(honest.status, 'blocked', 'a nudge cut off after a false "completed" is downgraded');
    assert.equal(honest.claimedStatus, 'completed');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('#302 buildResultEnvelope records the nudge stopReason', async () => {
  const { buildResultEnvelope } = await import('./c8ctl-plugin.js');
  if (typeof buildResultEnvelope !== 'function') return;
  const env = buildResultEnvelope({ ok: true, stdout: '', stopReason: 'max_turn_requests', nudgeStopReason: 'max_turn_requests' }, {});
  assert.equal(env.stopReason, 'max_turn_requests');
  assert.equal(env.nudgeStopReason, 'max_turn_requests', 'the nudge turn reason reaches the audit envelope');
});

test('a result behind a symlinked ancestor of the workspace is not read (review #335)', async (t) => {
  const fs = await import('node:fs');
  const base = mkdtempSync(join(tmpdir(), 'nudge-anc-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const ws = join(base, 'ws'); const outside = join(base, 'outside');
  fs.mkdirSync(join(ws, '.git'), { recursive: true }); fs.mkdirSync(outside);
  writeFileSync(join(outside, 'result.json'), JSON.stringify({ status: 'converged' }));
  fs.symlinkSync(outside, join(ws, '.git', 'nano-result'));
  const file = join(ws, '.git', 'nano-result', 'result.json');
  const { readAgentResultFile } = await import('./c8ctl-plugin.js');
  assert.equal(readAgentResultFile(file, ws), null);
  let reruns = 0;
  const { nudged } = await resolveAgentResultWithNudge({ result: { ok: true, stdout: 'prose' }, resultFile: file, resultRoot: ws, rerun: async () => { reruns++; return { ok: true, stdout: '' }; } });
  assert.equal(nudged, true);
  assert.equal(reruns, 1);
});

test('a memory-killed nudge surfaces its out-of-memory error (#565)', async () => {
  const { resolveAgentResultWithNudge: resolve } = await import('./work/agent-result-resolve.mjs');
  const result = { ok: true, stdout: 'did work, no result' };
  const oom = await resolve({ result, resultFile: null, rerun: async () => ({ ok: false, error: 'out-of-memory: run used 9 GB, limit 6 GB (run ceiling)', stdout: '' }) });
  assert.equal(oom.nudged, true);
  assert.match(oom.memoryError, /^out-of-memory:/);
  const other = await resolve({ result, resultFile: null, rerun: async () => ({ ok: false, error: 'boom', stdout: '' }) });
  assert.equal(other.memoryError, null);
});
