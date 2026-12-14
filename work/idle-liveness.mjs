// Progress-aware idle liveness monitor for agent jobs (#130, #313). Moved from c8ctl-plugin.js.

import { pidSetChanged, sampleSubtreeCpu } from './liveness.mjs';

/**
 * Concatenate captured Buffer chunks into a UTF-8 string, dropping a trailing
 * incomplete multibyte sequence (which the byte cap may have split) so decoding
 * never emits a replacement char or pushes the string over the byte cap.
 */

/**
 * Kill a spawned child and its whole process tree. With `detached: true` on
 * POSIX the child leads its own process group, so a negative PID signals every
 * process in that group (shell wrapper + the actual harness command). Falls
 * back to a plain child.kill() on Windows or if the group signal fails.
 */

// ---- Progress-aware idle liveness (#130) ---------------------------------
// The idle-liveness kill used to treat terminal silence as "wedged": a harness
// that emitted no stdout/stderr for `idleTimeoutMs` was killed, which stops the
// broker lock extension and lets the job be reclaimed. But an agent running a
// long, QUIET subprocess (e.g. a cold `./mvnw -q … | tail` reactor build) can
// produce zero output for 10+ minutes while actively progressing — a silence
// that is NOT a hang. The fix: before the idle-kill fires, probe the spawned
// process subtree; if a descendant is doing work (aggregate CPU time across the
// tree is advancing) treat the agent as live and defer the kill instead of
// reclaiming a job that is genuinely making forward progress. Only a quiescent
// tree — no live descendant, or descendants burning no CPU across the window —
// ages out and is killed, so a truly wedged agent is still reclaimed.

/**
 * Parse a `ps`-style CPU time field (`[[dd-]hh:]mm:ss[.frac]`) into whole
 * seconds. Best-effort: an unrecognised token yields 0 so a single odd line
 * never poisons the aggregate.
 */

/**
 * Sample the process subtree rooted at `rootPid` from Linux `/proc`.
 * Returns `{ descendants, cpu, pids }` — the count of live descendant processes
 * (excluding the root), the aggregate CPU time (utime+stime, in clock ticks)
 * summed across the WHOLE subtree including the root, and the sorted array of
 * live descendant PIDs — or `null` when the tree cannot be read (e.g. `/proc`
 * unavailable). The descendant count is the presence gate (a childless silent
 * agent still ages out on silence); the CPU aggregate and descendant PID-set
 * turnover are the progress signals (a present-but-hung `java` burning no CPU
 * with an unchanged PID set still ages out; a silent `cargo`/`rustc` tree
 * cycling short-lived children registers progress even when aggregate CPU lands
 * on the same value across samples, #308).
 */

/**
 * Non-Linux fallback: sample the subtree via a one-shot `ps`. Heavier than the
 * `/proc` read (it spawns a process) but only runs during an idle window, which
 * is rare by construction. Returns `{ descendants, cpu, pids, resolutionMs }`
 * (cpu in whole seconds here) plus `resolutionMs: 1000` to flag the coarse
 * whole-second CPU granularity — the monitor uses that so a probe window shorter
 * than a whole-second tick can't read flat CPU and false-kill a still-progressing
 * but low-churn subtree. Also captures `pids` so short-lived child churn (e.g.
 * `cargo` spawning/reaping `rustc` workers between samples) is detected as
 * progress even if aggregate whole-second CPU happens to tie (#308). Returns
 * `null` when `ps` is unavailable/unparsable.
 */

/**
 * Sample the aggregate CPU + descendant count of the process subtree rooted at
 * `rootPid`. Linux reads `/proc`; other POSIX platforms fall back to `ps`.
 * Returns `null` when sampling is unsupported/failed, so callers degrade to the
 * legacy silence-only liveness rather than mis-killing.
 */

// ---- Workspace-CPU liveness + in-flight tool holds (#313) ------------------
// The #130 subtree probe only sees processes INSIDE the agent's own process
// tree. Real work often happens OUTSIDE that tree: `cargo` builds through a
// shared `sccache` server (a daemon parented to launchd/init, not the agent),
// and a long foreground bash tool call can compile/test silently for minutes
// (nanobpm/nano-bpm#1664 attempt 1 was idle-killed at 216 turns / 156 min with
// a build genuinely running). Two extra liveness signals close that gap:
//  1. `sampleWorkspaceCpu` — aggregate CPU of ANY process whose cwd is inside
//     the agent's workspace (the sccache/rustc case: the daemon's compile
//     workers chdir into the worktree they compile for).
//  2. an in-flight-tool-call hold — while the agent has an ACP tool call still
//     open (a bash call it started has not reported a terminal status) it is
//     treated as active; the call's own timeout / the absolute hard cap still
//     bound a genuinely hung call.
// Both ride the monitor below as extra samplers consulted only during an idle
// window, so a truly quiescent agent still ages out exactly as before.

/** Default upper bound for the workspace-cwd scan (pid count). */

/**
 * Canonicalize a workspace root for cwd prefix checks. The kernel reports a
 * process cwd as the PHYSICAL path (`/proc/<pid>/cwd`, lsof), so a root reached
 * through a symlink (e.g. `C8CTL_NANO_HOME` under a symlinked dir, or macOS
 * `/tmp` → `/private/tmp`) must be realpath'd or every in-workspace process
 * fails the prefix check. Returns the list of distinct roots to accept (the
 * physical one plus the lexical one), or `[]` when the input is unusable.
 */

/** True when `cwd` is one of `roots` or lies beneath one. */

/**
 * Linux: aggregate CPU (utime+stime ticks) of every process whose cwd resolves
 * inside `workspaceDir` — regardless of parentage — via `/proc/<pid>/cwd`
 * symlinks. Returns `{ processes, cpu }` (cpu in clock ticks, matching the
 * `/proc` subtree sampler), or `null` when the workspace is unusable (so the
 * caller degrades to subtree-only liveness rather than mis-killing). A process
 * counted here is NOT a descendant of the agent, so it is a pure CPU-progress
 * signal, never a presence signal. Bounded by `scanLimit` pids so a wedged
 * /proc read can't stall the watchdog. `readCwd`/`listPids` are injectable for
 * tests.
 */

/**
 * Non-Linux fallback (macOS): aggregate CPU of processes whose cwd is inside
 * `workspaceDir`, via a bounded `lsof` + `ps`. Heavier (two short-lived
 * spawns) but runs only during an idle window. Returns
 * `{ processes, cpu, resolutionMs: 1000 }` (cpu in whole seconds, so the
 * coarse-resolution flat-CPU rule applies) or `null` when unavailable.
 */

/**
 * Sample aggregate CPU of processes working inside `workspaceDir` regardless of
 * parentage (the sccache/shared-daemon case, #313). Linux reads `/proc`; macOS
 * falls back to `lsof`+`ps`; other platforms return `null` (unsupported → the
 * monitor degrades to subtree-only liveness). The result shape mirrors the
 * subtree sampler (`cpu` in ticks on Linux, whole seconds under `ps`) with
 * `processes` instead of `descendants`.
 */

/**
 * Build a progress-aware idle-liveness monitor shared by the pipe/PTY/ACP
 * capture paths. `arm()` is called on every output chunk (and once at start) to
 * (re)start the silence window; `stop()` is called when the run settles.
 *
 * When the silence window elapses the monitor probes the subtree via `sampleCpu`
 * instead of killing outright:
 *  - no usable sample OR no live descendant → the tree is childless/quiescent →
 *    `onIdleKill()` (preserves the legacy "silence == wedged" behaviour, so a
 *    genuinely wedged agent with no children still ages out).
 *  - a live descendant whose aggregate CPU advanced since the last probe → the
 *    tree is doing work → defer another probe window (`recoveryWindowMs`, or the
 *    idle window when unset) instead of killing.
 *  - a live descendant whose aggregate CPU regressed → a busy descendant exited
 *    (its ticks no longer count) → that is progress, not a stall → re-baseline
 *    and defer instead of killing.
 *  - a live descendant whose CPU was exactly unchanged across a probe window →
 *    a candidate stall, but only a *confirmed* stall once the cumulative flat
 *    time reaches the sampler's CPU-time resolution (`sample.resolutionMs`, e.g.
 *    the whole-second `ps` fallback reports 1000ms). A probe window shorter than
 *    that resolution can read flat CPU while a low-churn subtree is still
 *    progressing but hasn't crossed the next whole-second tick, so a single flat
 *    read under a coarse sampler must NOT kill; the fine-grained `/proc` path
 *    carries no resolution and so ages out on the first flat window as before →
 *    `onIdleKill()`.
 * #313 extensions:
 *  - `extraSamplers`: additional activity probes (e.g. the workspace-cwd CPU
 *    scan covering out-of-tree sccache/rustc daemons). Each returns
 *    `{ processes, cpu, resolutionMs? } | null`; advancing CPU on ANY sampler
 *    defers the kill. Extra samplers are pure progress signals — they never
 *    satisfy the presence gate (a childless agent with a busy workspace daemon
 *    still needs its own live descendant to count as present... EXCEPT that a
 *    workspace daemon burning CPU IS evidence the agent's work is in flight, so
 *    when an extra sampler shows advancing CPU the kill is deferred even with
 *    no live descendant: the agent may be blocked reading a pipe its daemon
 *    fills. A flat/zero extra sample never kills on its own — presence is
 *    judged from the subtree as before).
 *  - `isActivityHold`: an in-flight-tool-call latch (ACP). While it returns
 *    true the agent has an open tool call, so silence is expected; the kill is
 *    deferred window-by-window. The absolute `--job-timeout` hard cap (and the
 *    tool call's own timeout, enforced by the agent) remain the bound for a
 *    genuinely hung call.
 *  - `logger`: when given, the monitor logs WHY it considered the agent active
 *    or idle at each probe (diagnosability, #313).
 * The first elapse with live descendants takes a baseline (a single sample can't
 * show movement) and re-probes after the recovery window. The absolute
 * `--job-timeout` hard cap remains the ultimate backstop, untouched by this.
 */
/**
 * True when two samples both carry `pids` arrays and their live PID sets differ
 * (a child exited or a new child spawned between samples). Used by the idle
 * watchdog (#308) so a silent build spawning many short-lived children (e.g.
 * `cargo` cycling `rustc` workers under macOS's coarse whole-second `ps`) is
 * recognised as active even if the aggregate CPU happens to tie across samples.
 * A hung process tree keeps the exact same PID set and flat CPU, so it still
 * ages out and gets idle-killed.
 */

export function createIdleLivenessMonitor({ getPid, idleTimeoutMs, recoveryWindowMs, onIdleKill, isSettled, sampleCpu = sampleSubtreeCpu, extraSamplers = null, isActivityHold = null, maxActivityHoldMs, logger = null }) {
  const enabled = idleTimeoutMs && idleTimeoutMs > 0;
  const probeWindow = recoveryWindowMs && recoveryWindowMs > 0 ? recoveryWindowMs : idleTimeoutMs;
  let timer = null;
  let prev = null; // last subtree CPU probe taken during the current silent stretch
  let prevExtra = null; // last per-extra-sampler CPU readings (array parallel to extraSamplers)
  let extraBaselined = false; // true once the extra samplers have a baseline to compare against
  let extraResolutionMs = 0; // coarsest resolution among live extra samples at the last probe
  let flatMs = 0;  // cumulative time observed with flat CPU since the last movement/baseline
  let lastWindow = idleTimeoutMs; // duration of the currently pending probe window
  let extraFlatMs = 0; // cumulative flat time across the extra (workspace) samplers
  let holdMs = 0; // cumulative silent time deferred by the activity hold this stretch
  // #313: the activity hold must be FINITE — `nano work` defaults to no hard cap,
  // so an announced-then-hung tool call would otherwise defer forever. Default:
  // 4 idle windows (configurable). Past it, the hold is ignored and the normal
  // CPU probes decide (real silent work still defers via CPU progress).
  const holdCap = Number.isFinite(maxActivityHoldMs) && maxActivityHoldMs >= 0 ? maxActivityHoldMs : (idleTimeoutMs > 0 ? idleTimeoutMs * 4 : 0);
  const settled = () => (typeof isSettled === 'function' ? isSettled() : false);
  const clear = () => { if (timer) { clearTimeout(timer); timer = null; } };
  const schedule = (ms) => { lastWindow = ms; timer = setTimeout(onElapse, ms); };
  const log = (msg) => { try { logger?.info?.(`[idle-watchdog] ${msg}`); } catch { /* best effort */ } };
  const extras = Array.isArray(extraSamplers) ? extraSamplers.filter((s) => typeof s === 'function') : [];
  const held = () => { try { return typeof isActivityHold === 'function' && isActivityHold(); } catch { return false; } };
  function onElapse() {
    timer = null;
    if (settled()) return;
    const elapsed = lastWindow;
    // #313: an in-flight tool call (the agent started a bash call that has not
    // reported a terminal status) means the silence is expected — defer. The
    // call's own timeout / the absolute hard cap still bound a hung call.
    if (held()) {
      if (holdMs < holdCap) {
        holdMs += elapsed;
        log(`silent for >= ${elapsed}ms but a tool call is still in flight; deferring the idle-kill (hold ${holdMs}/${holdCap}ms)`);
        prev = null; prevExtra = null; extraBaselined = false; flatMs = 0; extraFlatMs = 0;
        schedule(probeWindow);
        return;
      }
      log(`a tool call has been in flight for >= ${holdMs}ms (hold cap ${holdCap}ms); falling back to CPU-progress probes`);
    }
    const pid = typeof getPid === 'function' ? getPid() : undefined;
    const sample = pid != null ? sampleCpu(pid) : null;
    // #313: consult the extra (workspace-cwd) samplers. Advancing CPU on any of
    // them is work attributable to this agent even when it lives outside the
    // agent's process tree (a shared sccache daemon), so it defers the kill —
    // INCLUDING when the subtree itself looks childless/quiescent.
    let extraActive = false;
    if (extras.length) {
      const next = [];
      extraResolutionMs = 0;
      for (let i = 0; i < extras.length; i += 1) {
        let s = null;
        try { s = extras[i](); } catch { s = null; }
        next.push(s);
        if (!s || !Number.isFinite(s.cpu)) continue;
        if (s.processes > 0 && Number.isFinite(s.resolutionMs)) extraResolutionMs = Math.max(extraResolutionMs, s.resolutionMs);
        const before = prevExtra && prevExtra[i];
        if (before != null && Number.isFinite(before.cpu) && s.cpu !== before.cpu) extraActive = true;
        if (before != null && pidSetChanged(before.pids, s.pids)) extraActive = true;
      }
      const hadBaseline = prevExtra != null;
      const prevReadings = prevExtra || [];
      prevExtra = next;
      if (extraActive) {
        log(`silent for >= ${elapsed}ms but a workspace process outside the agent tree is burning CPU (e.g. sccache/rustc); deferring the idle-kill`);
        prev = sample; flatMs = 0; extraFlatMs = 0;
        schedule(probeWindow);
        return;
      }
      // Flat time only counts while a workspace sampler stays LIVE (a reading
      // with processes > 0) across consecutive probes. Empty / unreadable
      // readings must not pre-pay a sampler's resolution allowance: when any
      // sampler transitions absent/unreadable → live, restart the accumulator
      // so a fresh process gets its full resolution window before a kill.
      const isLive = (r) => r != null && Number.isFinite(r.cpu) && r.processes > 0;
      let newlyLive = false; let continuedLive = false;
      for (let i = 0; i < next.length; i += 1) {
        if (!isLive(next[i])) continue;
        if (hadBaseline && isLive(prevReadings[i])) continuedLive = true; else newlyLive = true;
      }
      if (newlyLive || !continuedLive) extraFlatMs = 0;
      else extraFlatMs += elapsed;
    }
    // A live workspace process read flat, but a coarse sampler (whole-second
    // `ps`) can read flat across a sub-resolution window while still working:
    // only treat workspace CPU as idle once the flat time covers its resolution.
    const extraIdleConfirmed = extraFlatMs >= extraResolutionMs;
    // Childless / unsampleable / dead tree → silence is very likely a hang.
    // Two exceptions before declaring a kill:
    //  1. If we previously saw live descendants (`prev != null`) and `sample`
    //     shows the root is still alive (`sample != null`) with 0 descendants,
    //     the probe may have landed in the brief gap between one short-lived
    //     child exiting and the next spawning (e.g. `cargo` between `rustc`
    //     invocations, #308). Don't kill on a single childless sample when we
    //     just saw live children — re-baseline (`prev = null`) and re-check
    //     after one probe window. A genuinely finished/childless silent agent
    //     will read `descendants === 0` again on the next window and be killed.
    //  2. With extra (workspace) samplers wired we cannot yet distinguish "no
    //     workspace work" from "a workspace daemon whose baseline we have not
    //     taken" on a single reading — so take ONE baseline probe window before
    //     killing, exactly like the subtree first-elapse baseline below.
    if (!sample || sample.descendants <= 0) {
      if (sample && prev != null && prev.descendants > 0) {
        log(`silent for >= ${elapsed}ms with 0 descendants right after ${prev.descendants} live descendant(s) — child may have just exited between spawns; re-checking in ${probeWindow}ms`);
        prev = null;
        flatMs = 0;
        // The workspace samplers were already read this probe (prevExtra is
        // set), so this grace window doubles as their baseline — don't grant
        // a second baseline window on the next childless probe.
        if (extras.length) extraBaselined = true;
        schedule(probeWindow);
        return;
      }
      if (extras.length && !extraBaselined) {
        // Consume the baseline: the NEXT elapse compares against prevExtra and
        // either defers (workspace CPU moved) or kills (flat).
        extraBaselined = true;
        log(`silent for >= ${elapsed}ms with ${!sample ? 'an unsampleable tree' : 'no live descendant'}; baselining the workspace CPU probe and re-checking in ${probeWindow}ms`);
        schedule(probeWindow);
        return;
      }
      if (!extraIdleConfirmed) {
        log(`silent for >= ${elapsed}ms with ${!sample ? 'an unsampleable tree' : 'no live descendant'}; workspace CPU flat for ${extraFlatMs}ms < sampler resolution ${extraResolutionMs}ms, re-checking in ${probeWindow}ms`);
        schedule(probeWindow);
        return;
      }
      log(`silent for >= ${elapsed}ms with ${!sample ? 'an unsampleable tree' : 'no live descendant'} and no workspace CPU; idle-killing`);
      onIdleKill();
      return;
    }
    if (prev != null) {
      // Aggregate CPU advanced across the window → the tree is doing work; defer.
      if (sample.cpu > prev.cpu) {
        log(`silent for >= ${elapsed}ms but subtree CPU advanced (${prev.cpu} → ${sample.cpu}); deferring the idle-kill`);
        prev = sample; flatMs = 0; schedule(probeWindow); return;
      }
      // Aggregate CPU REGRESSED → `sampleSubtreeCpu*` only sums CPU for live
      // PIDs, so the total can legitimately drop when a busy descendant exits
      // (its ticks stop counting) even though the subtree just made progress.
      // A regression is activity, not a stall: re-baseline and defer rather
      // than mis-killing a silent-but-busy job.
      if (sample.cpu < prev.cpu) {
        log(`silent for >= ${elapsed}ms but subtree CPU regressed (${prev.cpu} → ${sample.cpu}; a busy descendant exited) — progress, not a stall; deferring the idle-kill`);
        prev = sample; flatMs = 0; schedule(probeWindow); return;
      }
      // Descendant PID set CHANGED → short-lived children exited/spawned (e.g.
      // `cargo` cycling `rustc` invocations on macOS where coarse whole-second
      // `ps` can read an equal aggregate CPU across samples, #308). Process
      // turnover inside a live subtree is forward progress, not a hang.
      if (pidSetChanged(prev.pids, sample.pids)) {
        log(`silent for >= ${elapsed}ms but subtree descendant PID set changed (${prev.descendants} → ${sample.descendants}, cpu ${sample.cpu}) — short-lived child turnover is progress; deferring the idle-kill`);
        prev = sample; flatMs = 0; schedule(probeWindow); return;
      }
      // Live descendants but CPU exactly unchanged across a full window → a
      // candidate stall. Only confirm it once we have observed flat CPU for at
      // least the sampler's CPU-time resolution: a probe window shorter than the
      // granularity (the whole-second `ps` fallback) can read flat while a
      // low-churn subtree is still progressing but hasn't crossed the next tick.
      flatMs += elapsed;
      const resolutionMs = Number.isFinite(sample.resolutionMs) ? sample.resolutionMs : 0;
      if (flatMs >= resolutionMs && extraIdleConfirmed) {
        log(`silent for >= ${elapsed}ms with a live but CPU-flat subtree (${sample.descendants} descendant(s), cpu ${sample.cpu}) and no workspace CPU; idle-killing`);
        onIdleKill();
        return;
      }
      schedule(probeWindow);
      return;
    }
    // First elapse with live descendants: baseline, then re-probe (can't judge
    // progress from one sample).
    log(`silent for >= ${elapsed}ms with ${sample.descendants} live descendant(s); baselining CPU (${sample.cpu}) and re-probing in ${probeWindow}ms`);
    prev = sample;
    flatMs = 0;
    schedule(probeWindow);
  }
  return {
    enabled: !!enabled,
    arm() {
      if (!enabled || settled()) return;
      prev = null; // output resumed → a fresh silent stretch starts
      prevExtra = null;
      extraBaselined = false;
      flatMs = 0;
      extraFlatMs = 0;
      extraResolutionMs = 0;
      holdMs = 0;
      clear();
      schedule(idleTimeoutMs);
    },
    stop() { clear(); },
  };
}
