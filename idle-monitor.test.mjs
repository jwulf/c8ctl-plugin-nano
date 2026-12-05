// Deterministic tests for createIdleLivenessMonitor (issue #399).
//
// Every test here runs on node:test's mocked timers: time only moves when the
// test calls `clock.tick(ms)`, so each probe fires exactly when the test steps
// to it and the assertions run between probes — never on a wall-clock sleep
// that can land on a probe boundary and race two timers due at the same
// instant (nano-bpm #2527). CPU "progress" is modelled by the sampler itself
// (it advances on each call) instead of a competing real setInterval.
//
// The guard test at the bottom keeps it that way: it fails if a real-time
// sleep/interval appears in this file, or if a deterministic monitor test is
// added back to agent-workers.test.mjs.
import './test-support/hermetic-service.mjs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

import { createIdleLivenessMonitor as realCreateIdleLivenessMonitor } from './c8ctl-plugin.js';

// Captured before any test enables mocked timers. node:test's MockTimers swaps
// globalThis.setTimeout while enabled, so a monitor built while the global is
// still this real one would schedule its probes on wall-clock time (#399).
const REAL_SET_TIMEOUT = globalThis.setTimeout;

// Every monitor in this file is built through this wrapper, which fails the
// test at runtime unless the mocked clock is active. This replaces a textual
// per-test scan, which could not see through helpers or test boundaries.
function createIdleLivenessMonitor(opts) {
  assert.notEqual(globalThis.setTimeout, REAL_SET_TIMEOUT,
    'createIdleLivenessMonitor built on real timers: call useClock(t) first (issue #399)');
  return realCreateIdleLivenessMonitor(opts);
}

// Enable mocked timers for this test and return a stepping helper.
function useClock(t) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  return {
    tick: (ms) => t.mock.timers.tick(ms),
    /** Advance `n` probe windows of `ms` each. */
    probes: (n, ms) => { for (let i = 0; i < n; i += 1) t.mock.timers.tick(ms); },
  };
}

// Build a monitor with explicit defaults for the mechanisms a test is NOT
// about: no activity hold, a hold cap far away, no extra samplers.
function monitor(opts) {
  const state = { killed: 0 };
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234,
    isSettled: () => false,
    maxActivityHoldMs: 60 * 60 * 1000,
    onIdleKill: () => { state.killed += 1; },
    ...opts,
  });
  return { mon, state };
}

test('createIdleLivenessMonitor defers while subtree CPU advances, kills when it stalls', (t) => {
  const clock = useClock(t);
  let advancing = true;
  let cpu = 0;
  const { mon, state } = monitor({
    idleTimeoutMs: 30, recoveryWindowMs: 30,
    sampleCpu: () => ({ descendants: 1, cpu: advancing ? (cpu += 3) : cpu }),
  });
  mon.arm();
  clock.probes(6, 30); // baseline + 5 probes of progress
  assert.equal(state.killed, 0, 'a subtree that keeps advancing CPU is never killed');
  advancing = false;
  clock.tick(30); // first flat window
  assert.equal(state.killed, 1, 'a stalled (flat-CPU) subtree ages out on the first flat probe');
  clock.probes(5, 30);
  mon.stop();
  assert.equal(state.killed, 1, 'killed exactly once');
});

test('createIdleLivenessMonitor with a coarse (ps) sampler needs cumulative flat time >= resolution before killing', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 30, recoveryWindowMs: 30,
    sampleCpu: () => ({ descendants: 1, cpu: 7, resolutionMs: 1000 }),
  });
  mon.arm();
  // Probe 1 baselines; each later probe adds 30ms flat. 33 flat probes = 990ms.
  clock.probes(34, 30);
  assert.equal(state.killed, 0, 'flat time below the sampler resolution is not a stall');
  clock.tick(30); // 34th flat probe → 1020ms >= 1000ms
  mon.stop();
  assert.equal(state.killed, 1, 'once cumulative flat time reaches the resolution the subtree ages out');
});

test('createIdleLivenessMonitor with a coarse (ps) sampler still defers while CPU advances', (t) => {
  const clock = useClock(t);
  let cpu = 0;
  const { mon, state } = monitor({
    idleTimeoutMs: 30, recoveryWindowMs: 30,
    sampleCpu: () => ({ descendants: 1, cpu: (cpu += 1), resolutionMs: 1000 }),
  });
  mon.arm();
  clock.probes(60, 30); // 1800ms, well past the resolution
  mon.stop();
  assert.equal(state.killed, 0, 'advancing CPU keeps resetting the flat accumulator');
});

test('createIdleLivenessMonitor treats a CPU regression as progress (busy descendant exited), not a stall', (t) => {
  const clock = useClock(t);
  const samples = [100, 40, 40];
  let i = 0;
  const { mon, state } = monitor({
    idleTimeoutMs: 20, recoveryWindowMs: 20,
    sampleCpu: () => ({ descendants: 1, cpu: samples[Math.min(i++, samples.length - 1)] }),
  });
  mon.arm();
  clock.tick(20); // probe 1: baseline at 100
  assert.equal(state.killed, 0);
  clock.tick(20); // probe 2: regression to 40 → progress
  assert.equal(state.killed, 0, 'a CPU regression (descendant exit) is not treated as a stall');
  clock.tick(20); // probe 3: flat at 40 → stall
  mon.stop();
  assert.equal(state.killed, 1, 'once CPU truly stalls the subtree ages out');
});

test('createIdleLivenessMonitor kills immediately when there is no live descendant', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 15, recoveryWindowMs: 100,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
  });
  mon.arm();
  clock.tick(14);
  assert.equal(state.killed, 0, 'not before the idle timeout');
  clock.tick(1);
  mon.stop();
  assert.equal(state.killed, 1, 'a childless silent agent ages out on silence');
});

test('createIdleLivenessMonitor kills on silence when the subtree is unsampleable (fallback)', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 15, recoveryWindowMs: 100,
    sampleCpu: () => null,
  });
  mon.arm();
  clock.tick(14);
  assert.equal(state.killed, 0);
  clock.tick(1);
  mon.stop();
  assert.equal(state.killed, 1, 'no usable sample → the legacy silence-only liveness applies');
});

test('createIdleLivenessMonitor arm() resets the silence window on output', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 30, recoveryWindowMs: 30,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
  });
  mon.arm();
  for (let i = 0; i < 4; i += 1) { clock.tick(29); mon.arm(); }
  assert.equal(state.killed, 0, 'continuous output keeps re-arming so the idle-kill never fires');
  clock.tick(30);
  mon.stop();
  assert.equal(state.killed, 1, 'a full silent window after the last output kills');
});

test('createIdleLivenessMonitor is inert when idleTimeoutMs is not positive', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 0, recoveryWindowMs: 0,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
  });
  assert.equal(mon.enabled, false);
  mon.arm();
  clock.tick(60_000);
  mon.stop();
  assert.equal(state.killed, 0, 'idle-timeout disabled (0) → no idle-kill');
});

// #313: an in-flight tool call (ACP) holds off the idle-kill while it runs.
test('createIdleLivenessMonitor defers while an activity hold (in-flight tool call) is set, kills once it clears', (t) => {
  const clock = useClock(t);
  let held = true;
  const { mon, state } = monitor({
    idleTimeoutMs: 30, recoveryWindowMs: 30,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    isActivityHold: () => held,
    maxActivityHoldMs: 60_000, // about the hold, not its cap
  });
  mon.arm();
  clock.probes(5, 30);
  assert.equal(state.killed, 0, 'an in-flight tool call defers the idle-kill');
  held = false;
  clock.tick(30);
  mon.stop();
  assert.equal(state.killed, 1, 'once the tool call completes the quiescent agent ages out');
});

// #313: out-of-tree workspace CPU (sccache) defers even a childless subtree.
test('createIdleLivenessMonitor defers while an extra (workspace) sampler shows advancing CPU', (t) => {
  const clock = useClock(t);
  let active = true;
  let wsCpu = 0;
  const { mon, state } = monitor({
    idleTimeoutMs: 30, recoveryWindowMs: 30,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    extraSamplers: [() => ({ processes: 1, cpu: active ? (wsCpu += 5) : wsCpu })],
  });
  mon.arm();
  clock.probes(6, 30); // workspace baseline + 5 advancing probes
  assert.equal(state.killed, 0, 'workspace CPU activity outside the agent tree defers the idle-kill');
  active = false;
  clock.tick(30);
  mon.stop();
  assert.equal(state.killed, 1, 'once the workspace goes quiet the childless agent ages out');
});

test('createIdleLivenessMonitor does not defer on a flat extra-sampler reading', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 25, recoveryWindowMs: 25,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    extraSamplers: [() => ({ processes: 1, cpu: 42 })],
  });
  mon.arm();
  clock.tick(25); // probe 1: workspace baseline
  assert.equal(state.killed, 0);
  clock.tick(25); // probe 2: flat → kill
  mon.stop();
  assert.equal(state.killed, 1, 'a workspace process burning NO CPU is not activity');
});

test('createIdleLivenessMonitor ignores a throwing extra sampler', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 25, recoveryWindowMs: 25,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    extraSamplers: [() => { throw new Error('lsof exploded'); }],
  });
  mon.arm();
  clock.tick(25);
  assert.equal(state.killed, 0);
  clock.tick(25);
  mon.stop();
  assert.equal(state.killed, 1, 'a failing workspace sampler degrades to subtree-only liveness');
});

test('createIdleLivenessMonitor logs the reason for each defer/kill decision', (t) => {
  const clock = useClock(t);
  const lines = [];
  const { mon, state } = monitor({
    idleTimeoutMs: 20, recoveryWindowMs: 20,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    logger: { info: (m) => lines.push(m) },
  });
  mon.arm();
  clock.tick(20);
  mon.stop();
  assert.equal(state.killed, 1);
  assert.ok(lines.some((l) => /idle-watchdog/.test(l) && /idle-killing/.test(l)), JSON.stringify(lines));
});

// #313 review: the activity hold is finite.
test('createIdleLivenessMonitor caps an indefinite activity hold and then idle-kills a quiescent agent', (t) => {
  const clock = useClock(t);
  const { mon, state } = monitor({
    idleTimeoutMs: 20, recoveryWindowMs: 20,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }),
    isActivityHold: () => true,
    maxActivityHoldMs: 60,
  });
  mon.arm();
  clock.probes(3, 20); // holds: 20, 40, 60ms
  assert.equal(state.killed, 0, 'the hold defers up to its cap');
  clock.tick(20); // cap reached → CPU probes decide → childless → kill
  mon.stop();
  assert.equal(state.killed, 1, 'a hung tool call cannot defer the idle-kill forever');
});

test('createIdleLivenessMonitor default hold cap is finite (4 idle windows)', (t) => {
  const clock = useClock(t);
  let killed = 0;
  const mon = createIdleLivenessMonitor({
    getPid: () => 1234, idleTimeoutMs: 15, recoveryWindowMs: 15, isSettled: () => false,
    sampleCpu: () => ({ descendants: 0, cpu: 0 }), isActivityHold: () => true,
    onIdleKill: () => { killed += 1; },
  });
  mon.arm();
  clock.probes(4, 15); // default cap = 60ms → 4 held probes
  assert.equal(killed, 0);
  clock.tick(15);
  mon.stop();
  assert.equal(killed, 1);
});

// #313 review: coarse workspace sampler resolution is honoured on both paths.
for (const descendants of [0, 1]) {
  test(`createIdleLivenessMonitor honours workspace sampler resolution (descendants=${descendants})`, (t) => {
    const clock = useClock(t);
    const { mon, state } = monitor({
      idleTimeoutMs: 20, recoveryWindowMs: 20,
      sampleCpu: () => ({ descendants, cpu: 7 }),
      extraSamplers: [() => ({ processes: 1, cpu: 3, resolutionMs: 150 })],
    });
    mon.arm();
    // Probe 1 baselines the workspace; each later probe adds 20ms flat.
    // 7 flat probes = 140ms < 150ms.
    clock.probes(8, 20);
    assert.equal(state.killed, 0, 'flat workspace CPU below its resolution must not kill');
    clock.tick(20); // 160ms >= 150ms
    mon.stop();
    assert.equal(state.killed, 1, 'once flat time covers the resolution the agent ages out');
  });
}

// #313 review: absent/unreadable readings must not pre-pay a newly live
// sampler's resolution allowance.
for (const before of ['empty', 'unreadable']) {
  test(`createIdleLivenessMonitor resets workspace flat time when a sampler goes ${before} -> live`, (t) => {
    const clock = useClock(t);
    let live = false;
    let cpu = 0;
    const { mon, state } = monitor({
      idleTimeoutMs: 20, recoveryWindowMs: 20,
      sampleCpu: () => ({ descendants: 1, cpu: live ? cpu : (cpu += 1) }),
      extraSamplers: [() => {
        if (live) return { processes: 1, cpu: 3, resolutionMs: 150 };
        if (before === 'unreadable') throw new Error('lsof failed');
        return { processes: 0, cpu: 0 };
      }],
    });
    mon.arm();
    clock.probes(12, 20); // 240ms of empty/unreadable readings, subtree progressing
    assert.equal(state.killed, 0);
    live = true;
    clock.tick(20); // newly live → flat accumulator restarts at 0
    clock.probes(7, 20); // 140ms of live-flat < 150ms
    assert.equal(state.killed, 0, 'a newly live workspace process gets its full resolution window');
    clock.tick(20); // 160ms
    mon.stop();
    assert.equal(state.killed, 1);
  });
}

test('createIdleLivenessMonitor defers when short-lived descendants churn with equal aggregate CPU, kills once hung (#308)', (t) => {
  const clock = useClock(t);
  let churning = true;
  let nextPid = 500;
  const { mon, state } = monitor({
    getPid: () => 100,
    idleTimeoutMs: 25, recoveryWindowMs: 25,
    sampleCpu: () => ({ descendants: 2, cpu: 0, pids: churning ? [201, ++nextPid] : [201, nextPid], resolutionMs: 0 }),
  });
  mon.arm();
  clock.probes(6, 25);
  assert.equal(state.killed, 0, 'churning short-lived descendants must not be idle-killed with flat aggregate CPU');
  churning = false;
  clock.tick(25);
  mon.stop();
  assert.equal(state.killed, 1, 'once the pid set stops changing and CPU stays flat, the subtree is idle-killed');
});

// #308 review: bounded childless-gap grace. Step through a sample sequence one
// probe at a time and return the probe number at which the idle-kill fired.
function runSeqMonitor(t, { subtree, extra = null, maxProbes = 20 }) {
  const clock = useClock(t);
  let calls = 0; let killedAt = null;
  const at = (seq, i) => seq[Math.min(i, seq.length - 1)];
  const mon = createIdleLivenessMonitor({
    getPid: () => 100,
    idleTimeoutMs: 15,
    recoveryWindowMs: 15,
    isSettled: () => false,
    sampleCpu: () => at(subtree, calls++),
    extraSamplers: extra ? [() => at(extra, calls - 1)] : null,
    onIdleKill: () => { killedAt = calls; },
  });
  mon.arm();
  for (let i = 0; i < maxProbes && killedAt == null; i += 1) clock.tick(15);
  mon.stop();
  return killedAt;
}

test('createIdleLivenessMonitor: subtree 1 → 0 → 1 survives the childless gap (#308)', (t) => {
  const one = (pid) => ({ descendants: 1, cpu: 0, pids: [pid], resolutionMs: 0 });
  const zero = { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 };
  const seq = [one(201), zero];
  for (let p = 202; p < 230; p += 1) seq.push(one(p));
  const killedAt = runSeqMonitor(t, { subtree: seq });
  assert.equal(killedAt, null, `the gap sample must not kill (killed at probe ${killedAt})`);
});

test('createIdleLivenessMonitor: subtree 1 → 0 → 0 kills after one grace window (#308)', (t) => {
  const killedAt = runSeqMonitor(t, { subtree: [
    { descendants: 1, cpu: 0, pids: [201], resolutionMs: 0 },
    { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
    { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
  ] });
  assert.equal(killedAt, 3, 'second consecutive childless sample is killed');
});

test('createIdleLivenessMonitor: workspace [A] → [B] → [] grants a recovery window, [] → [] kills (#308)', (t) => {
  const childless = { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 };
  const killedAt = runSeqMonitor(t, {
    subtree: [childless],
    extra: [
      { processes: 1, cpu: 0, pids: [301], resolutionMs: 0 },
      { processes: 1, cpu: 0, pids: [302], resolutionMs: 0 },
      { processes: 0, cpu: 0, pids: [], resolutionMs: 0 },
      { processes: 0, cpu: 0, pids: [], resolutionMs: 0 },
    ],
  });
  assert.equal(killedAt, 4, 'last workspace worker exiting defers once; a second empty sample ages out');
});

test('createIdleLivenessMonitor: subtree 1 → 0 → 0 with an empty workspace sampler still kills on probe 3 (#308)', (t) => {
  const empty = { processes: 0, cpu: 0, pids: [], resolutionMs: 0 };
  const killedAt = runSeqMonitor(t, {
    subtree: [
      { descendants: 1, cpu: 0, pids: [201], resolutionMs: 0 },
      { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
      { descendants: 0, cpu: 0, pids: [], resolutionMs: 0 },
    ],
    extra: [empty],
  });
  assert.equal(killedAt, 3, 'the childless grace window consumes the workspace baseline');
});

// ---------------------------------------------------------------------------
// Guard (#399): the race class must not come back.
// ---------------------------------------------------------------------------

/**
 * Return a message for every createIdleLivenessMonitor call in `src` that is NOT inside the
 * callback of an allowlisted top-level test. A test's extent ends at its first column-0 `})`, so
 * code after it (e.g. a helper defined between tests) is never folded into the exemption, and
 * only factory calls are counted, so a test that merely calls a helper cannot slip through.
 */
function realTimeMonitorOffenders(src, allowlist) {
  const allowed = [];
  for (const m of src.matchAll(/^test\(\s*(['"`])(.*?)\1/gm)) {
    if (!allowlist.some((re) => re.test(m[2]))) continue;
    const end = src.slice(m.index).search(/^\}\)/m);
    allowed.push([m.index, end < 0 ? m.index : m.index + end]);
  }
  const out = [];
  for (const m of src.matchAll(/createIdleLivenessMonitor\s*\(/g)) {
    if (allowed.some(([a, b]) => m.index > a && m.index < b)) continue;
    out.push(`line ${src.slice(0, m.index).split('\n').length} calls createIdleLivenessMonitor outside an allowlisted real-time test; move it to idle-monitor.test.mjs on mocked timers (issue #399)`);
  }
  return out;
}

// The one monitor test that must stay on real time: it drives a REAL process
// subtree through the real `ps` sampler, so mocked timers cannot apply.
const REAL_TIME_ALLOWLIST = [/survives a real silent subtree/];

test('guard (#399): idle-monitor tests never wait on real time', () => {
  const self = readFileSync(new URL(import.meta.url), 'utf8');
  // Build the needles so this guard's own source does not match them.
  // `\s*` before `(` also covers a space or line break between the timer name and its call paren, so
  // scan the whole source and report the line each match starts on.
  const realTimer = new RegExp(['\\bset', '(?:Timeout|Interval|Immediate)\\s*\\(|timers/', 'promises'].join(''), 'g');
  const offenders = [...self.matchAll(realTimer)].map((m) => [self.slice(0, m.index).split('\n').length, m[0]]);
  assert.deepEqual(offenders, [], 'idle-monitor.test.mjs must step time with the mocked clock, never sleep on real timers');
  // Mocked-clock use is enforced at runtime by the createIdleLivenessMonitor wrapper; here only
  // make sure nothing bypasses it by calling the real factory directly.
  const direct = [...self.matchAll(new RegExp(['\\brealCreate', 'IdleLivenessMonitor\\s*\\('].join(''), 'g'))];
  assert.equal(direct.length, 1, 'only the wrapper may call the real createIdleLivenessMonitor');

  const other = readFileSync(new URL('./agent-workers.test.mjs', import.meta.url), 'utf8');
  assert.deepEqual(realTimeMonitorOffenders(other, REAL_TIME_ALLOWLIST), []);
});

test('guard (#399): a helper placed after the allowlisted test does not inherit its exemption', () => {
  const call = ['createIdle', 'LivenessMonitor('].join('');
  const src = [
    "test('x survives a real silent subtree', async () => {", `  ${call}{});`, '});',
    'function runSeqMonitor() {', `  return ${call}{});`, '}',
    "test('later', () => { runSeqMonitor(); });",
  ].join('\n');
  const offenders = realTimeMonitorOffenders(src, REAL_TIME_ALLOWLIST);
  assert.equal(offenders.length, 1);
  assert.match(offenders[0], /^line 5 /);
  assert.deepEqual(realTimeMonitorOffenders(src.split('\n').slice(0, 3).join('\n'), REAL_TIME_ALLOWLIST), []);
});
