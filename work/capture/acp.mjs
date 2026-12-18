// ACP capture executor (C3 #110). Moved from c8ctl-plugin.js.

import { spawn } from 'node:child_process';
import { StringDecoder } from 'node:string_decoder';
import { sessionAcp as agenticSessionAcp } from '../../agentic.mjs';
import { acpUpdateToDisplayChunk } from '../../acp-transcript-producer.mjs';
import { getLogger } from '../../lib/paths.mjs';
import { shQuote } from '../agent-command.mjs';
import { awaitKill, joinCapped, reflectAbort, killTreeFor, sampleWorkspaceCpu, trackProcessGroup } from '../liveness.mjs';
import { AGENT_RESULT_FILE_ENV, acpStopReasonFrom, readAgentResultFile } from '../agent-result.mjs';
import { ACP_INTERRUPT_BYTE, ACP_MAX_LINE_BYTES, MAX_CAPTURE_BYTES, acpOutcomeFrom, acpPostTurnGraceMs, acpSessionNewParams, commandStartIndex, locateShellWrapperScript, unquoteShellWord } from '../harness-shell.mjs';
import { createSandboxLineScanner, resultRootFor } from '../agent-result-path.mjs';
import { createIdleLivenessMonitor } from '../idle-liveness.mjs';
import { createFirstTokenDeadline, isFirstTokenProgress, resolveFirstTokenTimeoutMs } from '../first-token-deadline.mjs';

// ---- ACP capture (C3 #110 — the third harness path, "minimal mode") ---------
// Some ACP agents are native (`copilot --acp`, `qwen --experimental-acp`,
// `opencode acp`), some ride an adapter (`claude-code-acp`, `pi-acp`). In every
// case the profile's command + `--arg`s already assemble the ACP invocation; we
// only append a default `--acp` switch when the assembled line doesn't already
// select ACP, so a native/adapter invocation is never doubled. This mirrors how
// the pipe path spawns the line under a shell.
export function ensureAcpFlag(commandLine) {
  // A shell wrapper runs the harness INSIDE its `-c <script>`. Tokens AFTER the
  // script are the shell's positional params ($0, $1, …), NOT arguments to the
  // wrapped command, and the shell's own options come BEFORE the script — so an
  // ACP selector is only meaningful INSIDE the script. Handle the wrapper FIRST,
  // before the outer-token scan, so a trailing `--acp` that is really the `-c`
  // script's `$0` (`sh -c 'copilot' --acp`) is NOT mistaken for a live selector
  // (which would leave the harness in pipe mode while an ACP worker sends it ACP
  // frames, and falsely pass `protocol: pipe` validation — thread 4118839872).
  // Recurse into the script: a selector already present leaves it unchanged;
  // otherwise inject `--acp` INTO the script (so it reaches the harness, not the
  // outer `$0`), rebuilding the `-c` argument. The inner script shrinks each
  // level, so the mutual recursion with `locateShellWrapperScript` terminates.
  const wrapperLoc = locateShellWrapperScript(commandLine);
  if (wrapperLoc) {
    const inner = unquoteShellWord(wrapperLoc.tokens[wrapperLoc.scriptIndex]);
    const ensuredInner = ensureAcpFlag(inner);
    if (ensuredInner === inner) return commandLine; // ACP already selected inside
    const rebuilt = wrapperLoc.tokens.slice();
    // Re-quote the rewritten script as one POSIX literal so it survives the
    // shell as a single `-c` argument; other tokens keep their original quoting.
    rebuilt[wrapperLoc.scriptIndex] = shQuote(ensuredInner);
    return rebuilt.join(' ');
  }
  // Not a shell wrapper. Detection must survive buildAgentCommandLine()'s POSIX
  // single-quoting: a structured `--arg acp` (or `--arg --acp`) lands here as the
  // quoted token 'acp' / '--acp', so a naive `\bacp\b` on the raw line would miss
  // it and wrongly append a second --acp. Tokenise the line, strip the shell
  // quoting (both POSIX single-quotes from buildAgentCommandLine() AND
  // double-quotes a legacy `profile.command` may bake in, e.g. `copilot "--acp"`),
  // and match:
  //   - a native ACP selector `acp`/`-acp`/`--acp` (subcommand or switch) as a
  //     WHOLE token, in ANY position (it may be the command or an argument), or
  //   - an adapter command whose basename ends in `-acp` (claude-agent-acp,
  //     pi-acp) — but ONLY the command token (the first token past any leading
  //     env-assignment / `env`-wrapper prefix, see commandIndex below), since an
  //     *argument* that merely ends in `-acp` (e.g. `--model foo-acp`) is not an
  //     ACP selector. Matching whole tokens/basenames (not a substring) also
  //     avoids the false positive of a path that merely contains `/acp/`.
  // A shell WORD is a contiguous run of quoted and/or unquoted segments with no
  // whitespace between them, so a `\S+` token boundary is wrong: an env prefix
  // whose value is quoted and contains spaces (e.g. `FOO='a b' claude-code-acp`)
  // is a SINGLE word `FOO=a b`, but `\S+` would split it into `FOO='a` and `b'`,
  // corrupting commandIndex so the real `*-acp` command token is never checked
  // (and `--acp` wrongly appended). Glue adjacent segments into one word.
  const tokens = commandLine.match(/(?:'(?:[^']|'\\'')*'|"(?:[^"\\]|\\.)*"|[^\s'"]+)+/g) || [];
  // Strip shell quoting across ALL of a word's segments (a word may mix quoted
  // and unquoted runs, e.g. `FOO='a b'`), yielding the logical value.
  const unquote = unquoteShellWord;
  // The `*-acp` adapter suffix identifies the COMMAND token, but the command is
  // not always token 0: a shell command line may be prefixed with a contiguous
  // run of env assignments (`NAME=value`, e.g. the `ACP=true` in
  // `ACP=true claude-code-acp`) and/or an `env` wrapper (`env claude-agent-acp`).
  // Skip that leading prefix so the adapter check lands on the real command token
  // (thread 4118839851). Only a *leading* prefix counts — once a real command
  // token appears, later `FOO=bar` tokens are arguments.
  const commandIndex = commandStartIndex(tokens);
  for (let i = 0; i < tokens.length; i++) {
    let tok = unquote(tokens[i]);
    // Normalise a GNU-style `--opt=value` selector to its option-NAME part, so
    // `--acp=true` / `--experimental-acp=true` are detected as ACP selectors and
    // never doubled. Only the option NAME selects ACP — a `--model=foo-acp`
    // VALUE must not trigger (its name `--model` doesn't end in `-acp`).
    // Strip `=value` ONLY for switch tokens (those starting with `-`): a
    // non-switch token that happens to contain `=` — a leading env assignment
    // like `ACP=true copilot` or a bare value `acp=true` — must NOT be truncated
    // to `acp` and mis-detected as an ACP selector (a false positive that would
    // wrongly skip appending `--acp`).
    const name = tok.startsWith('-') ? tok.replace(/=.*$/s, '') : tok;
    const base = name.replace(/^.*[\\/]/, ''); // basename, for path-form commands
    if (/^-{0,2}acp$/i.test(base)) return commandLine;
    // A switch that NAMES acp, e.g. qwen's hidden `--experimental-acp` (present
    // in the shipped cli.js but not in `qwen --help`) — a long/short option
    // whose flag name ends in `-acp`. Matched in ANY position, since it is an
    // argument to the harness command (not the command token). A bare value that
    // merely ends in `-acp` (e.g. `--model foo-acp`) does NOT start with `-`, so
    // it is not a switch and still (correctly) triggers the append below.
    if (/^--?[a-z0-9][a-z0-9-]*-acp$/i.test(name)) return commandLine;
    if (i === commandIndex && /-acp$/i.test(base)) return commandLine;
  }
  // No ACP selector on the line. This is not a shell wrapper (those are handled
  // at the top), so the harness runs directly — append the default `--acp`.
  return `${commandLine} --acp`;
}


export function spawnCaptureAcp({ command, args = [], cwd, env, stdinData, timeoutMs, idleTimeoutMs, recoveryWindowMs, relayTap = null, stream = false, streamPrefix = '', onStreamOut, onStreamErr, permission = 'yolo', shell = false, onAcpUpdate = null, abortSignal = null, onSpawn = null, resumePlan = null, secretMasker = null, firstTokenTimeoutMs }) {
  // #509: diagnostics are masked BEFORE any cut, so a truncation never leaves an
  // unrecognisable fragment of a known secret behind.
  const maskDiag = (text, clipped = false) => {
    if (!secretMasker || typeof text !== 'string') return text;
    try {
      let out = secretMasker.mask(text);
      if (clipped && typeof secretMasker.maskEdges === 'function') out = secretMasker.maskEdges(out);
      return out;
    } catch { return text; }
  };
  return new Promise((resolve) => {
    const logger = getLogger();
    const humanChunks = [];
    let humanBytes = 0;
    let humanTruncated = false;
    const stderrChunks = [];
    const sandboxScan = createSandboxLineScanner();
    let stderrBytes = 0;
    let stderrTruncated = false;
    let settled = false;
    let timer = null;
    let idleMon = null;
    let firstToken = null;
    let detachSteer = null;
    let child;
    let onAbort = null;
    let sessionId = null;
    let nextId = 1;
    const pending = new Map();
    let childClosed = null; // { code, signal } once the child exits
    let promptResolved = false; // the main session/prompt turn sent + resolved
    let acpOutcome = null; // the turn's `_meta.outcome`, if the agent reported one
    let acpStopReason = null; // the turn's ACP `stopReason` (#301)
    let settleTimer = null; // post-turn grace before force-reaping a lingering agent
    // One-time warning latch for the reserved escalate/filter policies so the
    // deferral is observable (not silent) but never spams a warning per request.
    let interimWarned = false;
    // #137: count of canonical transcript chunks actually PUBLISHED to the relay's
    // transcript-chunk seam, plus a one-time latch for the fallback floor. Some ACP
    // agents (e.g. copilot 1.0.82 on some hosts) complete a turn without ever
    // emitting a mappable `session/update`, so `emitTranscript` never fires and the
    // cockpit drill-in would show an empty session. When the turn completes having
    // published zero chunks, we synthesise ONE structured floor chunk so the
    // drill-in shows the outcome instead of nothing (see `maybeEmitTranscriptFloor`).
    let transcriptChunksPublished = 0;
    let floorEmitted = false;
    // #275: did the harness ever send a real `session/update`? The synthetic floor
    // is captured into stdout even when it did not, so the empty-job guard needs to
    // tell "stdout carries agent work" from "stdout is ONLY the synthetic floor"
    // (thread 4118913047). Any session/update — mapped chunk OR fallback text —
    // flips this; the floor never does.
    let sawRealTranscript = false;

    // #313: ACP tool calls currently in flight (`toolCallId` → true). A
    // `tool_call` notification with a non-terminal status opens the call; a
    // `tool_call`/`tool_call_update` with a terminal status closes it. While
    // any call is open the idle watchdog treats the agent as ACTIVE (a long
    // silent bash call is work, not a hang) — the call's own timeout and the
    // absolute job hard cap still bound a genuinely hung call.
    const inFlightToolCalls = new Map();
    const ACP_TOOL_TERMINAL_STATUSES = new Set(['completed', 'failed', 'cancelled', 'canceled']);
    const noteToolCallUpdate = (update) => {
      if (!update || typeof update !== 'object') return;
      const kind = update.sessionUpdate || update.type;
      if (kind !== 'tool_call' && kind !== 'tool_call_update') return;
      const id = update.toolCallId;
      if (id == null) return;
      const status = typeof update.status === 'string' ? update.status.toLowerCase() : '';
      if (ACP_TOOL_TERMINAL_STATUSES.has(status)) inFlightToolCalls.delete(id);
      else if (!inFlightToolCalls.has(id)) {
        inFlightToolCalls.set(id, true);
        try { logger.info?.(`[idle-watchdog] tool call in flight (${update.title || id}${status ? `, status ${status}` : ''}) — the idle-kill is held while it runs`); } catch { /* best effort */ }
      }
    };

    // Live "spy" tee (--stream), line-buffered, mirroring the other paths.
    // Separate line buffers per lane (stdout-human vs stderr) so a partial line
    // on one lane never interleaves mid-line with the other — matching pipe/PTY.
    // stderr routes through its own sink (`onStreamErr`) so it keeps its warn/
    // error severity instead of being flattened onto the stdout sink; it falls
    // back to the stdout sink (then process.stdout) when no error sink is wired.
    const STREAM_TEE_LINE_CAP = 64 * 1024;
    const defaultTeeOut = (line) => process.stdout.write(`${line}\n`);
    const outSink = stream ? (onStreamOut || defaultTeeOut) : null;
    const errSink = stream ? (onStreamErr || onStreamOut || defaultTeeOut) : null;
    const teeSink = outSink; // truthy iff --stream is on (shared streaming guard)
    const makeTee = (sink) => {
      let partial = '';
      return (text, final) => {
        if (!sink) return;
        partial += text;
        let nl;
        while ((nl = partial.indexOf('\n')) !== -1) {
          sink(`${streamPrefix}${partial.slice(0, nl)}`);
          partial = partial.slice(nl + 1);
        }
        while (partial.length >= STREAM_TEE_LINE_CAP) {
          sink(`${streamPrefix}${partial.slice(0, STREAM_TEE_LINE_CAP)}`);
          partial = partial.slice(STREAM_TEE_LINE_CAP);
        }
        if (final && partial) { sink(`${streamPrefix}${partial}`); partial = ''; }
      };
    };
    const tee = makeTee(outSink);
    const teeErr = makeTee(errSink);

    const humanStdout = () => joinCapped(humanChunks);

    // Local mirrors of a human text chunk: the --stream spy tee and the byte-
    // capped stdout capture (what the result envelope carries). Deliberately does
    // NOT touch the relay lane, so a canonical-transcript update can mirror its
    // human text locally (for the result + spy) WITHOUT also re-emitting raw text
    // onto the relay lane — which carries the canonical transcript chunk instead.
    const captureHuman = (text) => {
      if (!text) return;
      const buf = Buffer.from(text, 'utf8');
      if (teeSink) tee(text, false);
      const remaining = MAX_CAPTURE_BYTES - humanBytes;
      if (remaining <= 0) { humanTruncated = true; return; }
      if (buf.length > remaining) { humanChunks.push(buf.subarray(0, remaining)); humanBytes = MAX_CAPTURE_BYTES; humanTruncated = true; }
      else { humanChunks.push(buf); humanBytes += buf.length; }
    };

    // Emit a human-meaningful text chunk on the SAME lanes the pipe/pty paths
    // use: the relay tap (framed + jobKey-tagged by the caller) and the local
    // --stream spy tee. Byte-capped like the raw captures. This is the minimal-
    // mode text path — used for stderr, and as the fallback for any session/update
    // that has no canonical transcript mapping (or when the relay exposes no
    // transcript-chunk seam).
    const emitHuman = (text) => {
      if (!text) return;
      if (relayTap && typeof relayTap.onData === 'function') {
        try { relayTap.onData(text); } catch { /* relay best-effort */ }
      }
      captureHuman(text);
    };

    let reaping = null;
    let forcedReapStarted = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (idleMon) idleMon.stop();
      if (firstToken) firstToken.stop();
      if (settleTimer) { clearTimeout(settleTimer); settleTimer = null; }
      if (detachSteer) { try { detachSteer(); } catch { /* best effort */ } detachSteer = null; }
      if (onAbort && abortSignal) { try { abortSignal.removeEventListener('abort', onAbort); } catch { /* best effort */ } onAbort = null; }
      // #137: a turn that completed but produced no mappable session/update gets a
      // synthesised structured floor so the cockpit drill-in isn't empty. Only for
      // a resolved turn (`promptResolved`) — a handshake/spawn failure has nothing
      // to floor and its error is surfaced in the result envelope. Best-effort and
      // guarded, so it can never turn a settle into a throw. Runs before the tee is
      // flushed so a --stream watcher sees the floored line too.
      if (promptResolved) { try { maybeEmitTranscriptFloor(); } catch { /* floor best-effort */ } }
      if (teeSink) { tee('', true); teeErr('', true); }
      // Reap the child if it is still alive (turn resolved but agent lingering).
      try { if (child && childClosed === null && !reaping) reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
      // #275: flag when the ONLY captured stdout is the synthetic transcript floor
      // (the turn resolved but no real session/update ever arrived). The empty-job
      // guard reads this so a no-op ACP husk is not made to look non-empty by its own
      // floor (thread 4118913047).
      const floorOnly = floorEmitted && !sawRealTranscript;
      let resolved = acpOutcome ? { ...result, acpOutcome } : result;
      if (acpStopReason) resolved = { ...resolved, stopReason: acpStopReason };
      if (floorOnly) resolved = { ...resolved, acpTranscriptFloorOnly: true };
      // #407/#560: let a SIGTERM'd harness finish shutting down before the run resolves.
      // A force-reaped child may exit on the SIGTERM (or another signal), so record
      // its actual exit once the shutdown settles; keep the fallback otherwise.
      const withActualExit = () => {
        if (!resolved.forcedReap || !child) return resolved;
        const code = childClosed ? childClosed.code : child.exitCode;
        const sig = childClosed ? childClosed.signal : child.signalCode;
        if ((code === null || code === undefined) && (sig === null || sig === undefined)) return resolved;
        return { ...resolved, exitCode: code ?? null, signal: sig ?? null };
      };
      Promise.resolve(reaping || awaitKill(child)).catch(() => {}).then(() => resolve(reflectAbort(withActualExit(), abortSignal)));
    };

    // --- JSON-RPC 2.0 plumbing (newline-delimited framing) -------------------
    const send = (obj) => {
      try { child.stdin.write(`${JSON.stringify(obj)}\n`); } catch { /* child gone; close handler settles */ }
    };
    const request = (method, params) => new Promise((res, rej) => {
      const id = nextId++;
      pending.set(id, { res, rej });
      send({ jsonrpc: '2.0', id, method, params });
    });
    const notify = (method, params) => send({ jsonrpc: '2.0', method, params });
    const respond = (id, result) => send({ jsonrpc: '2.0', id, result });
    const respondError = (id, code, message) => send({ jsonrpc: '2.0', id, error: { code, message } });

    // Pick the "allow-always" option (yolo / safe-interim structural path). ACP
    // permission options carry a `kind` (allow_always|allow_once|reject_*). We
    // prefer allow_always, then allow_once, then the first option; this is the
    // conservative structural default the interim policy also uses.
    const pickAllowOption = (options) => {
      const list = Array.isArray(options) ? options : [];
      return list.find((o) => o && o.kind === 'allow_always')
        || list.find((o) => o && o.kind === 'allow_once')
        || list[0]
        || null;
    };

    const handlePermission = (id, params) => {
      const options = params?.options;
      const allow = pickAllowOption(options);
      const grant = () => {
        if (allow && allow.optionId != null) {
          respond(id, { outcome: { outcome: 'selected', optionId: allow.optionId } });
        } else {
          // No option to select (malformed request) — cancel rather than hang.
          respond(id, { outcome: { outcome: 'cancelled' } });
        }
      };
      switch (permission) {
        case 'yolo':
          // The ONLY fully-enforced policy: auto-allow-always, no human, sub-ms
          // local round-trip.
          grant();
          break;
        // TODO(#559): implement escalate/filter — the real permission-event +
        // escalation bridge (block-until-answered for escalate; auto-allow
        // reads/edits + escalate destructive ops for filter) lands with the
        // companion nano-workforce#559 task. Until then these reserved policies
        // must NOT masquerade as enforced: warn once, then fall through to the
        // safe interim structural policy (same allow-always grant as yolo).
        case 'escalate':
        case 'filter':
        default:
          if (!interimWarned) {
            interimWarned = true;
            logger.warn?.(`ACP permission policy '${permission}' is not yet enforced in this build; requests handled by interim policy pending nano-workforce#559`);
          }
          grant();
          break;
      }
    };

    // Extract plain text from an ACP content value (string, {type,text}, or an
    // array of content blocks). Shared by the typed-envelope mapper and the
    // human-text describer so both agree on what the "text" of an update is.
    const acpTextOf = (content) => {
      if (content == null) return '';
      if (typeof content === 'string') return content;
      if (Array.isArray(content)) return content.map(acpTextOf).join('');
      if (typeof content === 'object') return typeof content.text === 'string' ? content.text : '';
      return '';
    };

    // Serialise an ACP session/update into a short human-readable line. This is
    // the minimal-mode TEXT for the existing cockpit lane (the fallback), not a
    // typed envelope.
    const describeUpdate = (update) => {
      if (!update || typeof update !== 'object') return '';
      const kind = update.sessionUpdate || update.type || 'update';
      switch (kind) {
        case 'agent_message_chunk':
          return acpTextOf(update.content);
        case 'agent_thought_chunk':
          return `\u{1F4AD} ${acpTextOf(update.content)}`;
        case 'user_message_chunk':
          return acpTextOf(update.content);
        case 'tool_call': {
          const title = update.title || update.toolCallId || 'tool';
          return `\u2699 [tool: ${title}${update.status ? ` — ${update.status}` : ''}]\n`;
        }
        case 'tool_call_update': {
          const title = update.title || update.toolCallId || 'tool';
          return `\u2699 [tool: ${title}${update.status ? ` — ${update.status}` : ''}]\n`;
        }
        case 'plan':
          return `\u{1F4CB} [plan updated]\n`;
        default:
          return `[${kind}]\n`;
      }
    };

    // #110 / nanobpm/nano-ide#534 / jwulf/c8ctl-plugin-nano#206: map an ACP
    // session/update to the CANONICAL transcript-chunk wire form via the shared
    // `@nanobpm/agentic` seams. `acpUpdateToDisplayChunk` (this plugin's producer)
    // wraps the canonical bridge (`classifyUpdate` composed with
    // `encodeTranscriptEvent`) and additionally carries the ACP `messageId` / role /
    // delta semantics into the shared additive `MessageEvent` contract (#566) so a
    // consumer folding these chunks through `deriveDisplay` reconstructs
    // transport-fragmented deltas into coherent blocks and keeps distinct
    // same-speaker messages apart — degrading to byte-identical bridge output when
    // the provider omits identity. It returns the exact `{ nwfTranscriptEvent: 1,
    // kind, … }` bytes the cockpit's `parseTranscriptEvent` decodes, or `null` for an
    // update with no canonical meaning (an `ignored` classification: a plan, an
    // intermediate tool_call_update, a non-text chunk, or a malformed update). No
    // envelope grammar or vocab is hand-rolled here — the marker, version, kinds and
    // additive fields all come from the package, so a producer and a consumer can
    // never diverge on the wire again. `null` (and any throw) falls through to the
    // minimal human-text path below, so nothing is ever dropped.
    const encodeTranscriptChunk = (update) => {
      try { return acpUpdateToDisplayChunk(update, { sessionAcp: agenticSessionAcp }); }
      catch { return null; }
    };

    // Publish a session/update: prefer the canonical transcript chunk on the
    // relay's transcript-chunk seam; fall back to the minimal human-text path when
    // the update has no canonical mapping OR the relay exposes no transcript seam,
    // so nothing is ever dropped (no regression vs minimal mode).
    const emitTranscript = (update) => {
      // A real `session/update` reached us — agent work, distinct from the synthetic
      // floor below (thread 4118913047).
      sawRealTranscript = true;
      // Only substantive progress disarms it; setup metadata does not (#155 review).
      if (firstToken && isFirstTokenProgress(update)) firstToken.satisfy();
      const chunk = encodeTranscriptChunk(update);
      if (chunk && relayTap && typeof relayTap.relayTranscriptChunk === 'function') {
        // Only skip the text fallback when the chunk publish ACTUALLY succeeded.
        // If the seam throws (a downstream tap implementation, not just the
        // built-in best-effort guard), the chunk never reached the relay lane — so
        // we must fall through to the text path or that update would be silently
        // dropped, breaking the "nothing is ever dropped" guarantee.
        let published = false;
        try { relayTap.relayTranscriptChunk(chunk); published = true; } catch { /* relay best-effort */ }
        if (published) {
          transcriptChunksPublished++;
          // Mirror the human text locally (spy tee + captured stdout) so the
          // result envelope and --stream spy are unchanged — without re-emitting
          // raw text onto the relay lane, which now carries the canonical chunk.
          captureHuman(describeUpdate(update));
          return;
        }
        // Chunk publish threw → fall through to the text lane below.
      }
      // Fallback: minimal text-chunk path (relay text + spy tee + capture).
      emitHuman(describeUpdate(update));
    };

    // #137: build the human-readable text for a fallback transcript FLOOR — used
    // only when a turn completed having produced no mappable session/update, so
    // the cockpit drill-in shows the run's OUTCOME instead of an empty session.
    // Prefer the agent's own structured result (from $AGENT_RESULT_FILE: summary,
    // status, pr), then its stderr diagnostics, then a fixed explanatory note.
    const buildFloorText = () => {
      const resultPath = env && typeof env === 'object' ? env[AGENT_RESULT_FILE_ENV] : null;
      const res = readAgentResultFile(resultPath, resultRootFor(resultPath, cwd)); // #335: confine to workspace
      if (res && typeof res === 'object') {
        const parts = [];
        if (typeof res.summary === 'string' && res.summary.trim()) parts.push(res.summary.trim());
        if (typeof res.status === 'string' && res.status.trim()) parts.push(`(status: ${res.status.trim()})`);
        if (typeof res.pr === 'string' && res.pr.trim()) parts.push(`PR: ${res.pr.trim()}`);
        else if (res.pr && typeof res.pr === 'object' && typeof res.pr.url === 'string' && res.pr.url.trim()) parts.push(`PR: ${res.pr.url.trim()}`);
        if (parts.length) return parts.join(' ');
      }
      const diag = maskDiag(joinCapped(stderrChunks), stderrTruncated).trim();
      if (diag) {
        // Surface the tail of the agent's stderr (its own diagnostics) as the
        // floor — capped so a chatty agent can't blow up a single transcript card.
        const FLOOR_DIAG_CAP = 2_000;
        const tail = diag.length > FLOOR_DIAG_CAP ? `…${diag.slice(diag.length - FLOOR_DIAG_CAP)}` : diag;
        return `Agent published no structured/canonical transcript content. Diagnostics:\n${tail}`;
      }
      return 'Agent completed the turn but published no structured/canonical transcript content, so no transcript messages were produced.';
    };

    // #137: synthesise ONE structured transcript-chunk FLOOR when a completed turn
    // published zero canonical chunks. The floor rides the SAME canonical bridge
    // (an `agent_message_chunk` run through `acpUpdateToTranscriptChunk`) so the
    // cockpit renders a real assistant-message card — never a hand-rolled envelope
    // — and honours the acceptance's "structured/raw transcript floor" so the
    // drill-in shows something useful rather than an empty session. Idempotent
    // (one-time latch), inert unless the relay exposes the transcript-chunk seam,
    // and skipped entirely when any real chunk already reached the lane.
    const maybeEmitTranscriptFloor = () => {
      if (floorEmitted) return;
      if (transcriptChunksPublished > 0) return;
      if (!relayTap || typeof relayTap.relayTranscriptChunk !== 'function') return;
      floorEmitted = true;
      const text = buildFloorText();
      if (!text) return;
      const chunk = encodeTranscriptChunk({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } });
      if (!chunk) {
        // Canonical bridge couldn't produce a chunk (bridge throw or unmapped
        // classification) → emit the floor on the text lane rather than dropping
        // it, exactly like `emitTranscript`, so the cockpit transcript is never
        // left empty in the very failure mode this floor exists to mitigate.
        emitHuman(text);
        return;
      }
      // Only skip the text lane when the chunk publish ACTUALLY succeeded. If the
      // seam throws (a downstream tap implementation bug, not just the built-in
      // best-effort guard), the floor never reached the relay lane — so fall back
      // to the text lane, exactly like `emitTranscript`, or the cockpit transcript
      // could still be empty in that failure mode.
      let published = false;
      try { relayTap.relayTranscriptChunk(chunk); published = true; } catch { /* relay best-effort */ }
      if (published) {
        transcriptChunksPublished++;
        // Mirror locally (spy tee + captured stdout) so a --stream watcher and the
        // result envelope also reflect the floor, matching the mapped-update path.
        captureHuman(text);
        return;
      }
      // Chunk publish threw → emit the floor on the text lane (relay text + spy
      // tee + capture) so nothing is dropped.
      emitHuman(text);
    };

    const handleMessage = (msg) => {
      if (!msg || typeof msg !== 'object') return;
      // A response to one of OUR requests.
      if (msg.id !== undefined && msg.method === undefined && (msg.result !== undefined || msg.error !== undefined)) {
        const p = pending.get(msg.id);
        if (p) {
          pending.delete(msg.id);
          if (msg.error) p.rej(new Error(msg.error.message || `rpc error ${msg.error.code}`));
          else p.res(msg.result);
        }
        return;
      }
      // A request or notification FROM the agent.
      if (typeof msg.method === 'string') {
        if (msg.method === 'session/update') {
          noteToolCallUpdate(msg.params?.update);
          emitTranscript(msg.params?.update);
          // #194: durable engine-native producer seam. In parallel with the
          // transcript-chunk relay overlay, hand the SAME raw `session/update` to
          // the AgentInstance producer so each ACP turn is appended to the engine's
          // append-only AgentHistory. Best-effort and non-blocking (the producer
          // enqueues its own SDK append), so a producer failure never disturbs the
          // ACP loop or the transcript relay. Inert when no producer is wired.
          if (onAcpUpdate) { try { onAcpUpdate(msg.params?.update); } catch { /* producer best-effort */ } }
          return;
        }
        if (msg.method === 'session/request_permission') {
          if (msg.id !== undefined) handlePermission(msg.id, msg.params);
          return;
        }
        // Unknown request → method-not-found; unknown notification → ignore.
        if (msg.id !== undefined) respondError(msg.id, -32601, `method not found: ${msg.method}`);
      }
    };

    // --- spawn ---------------------------------------------------------------
    try {
      child = spawn(command, args, { cwd, stdio: ['pipe', 'pipe', 'pipe'], env, detached: process.platform !== 'win32', shell });
      trackProcessGroup(child);
    } catch (err) {
      finish({ ok: false, exitCode: null, stdout: '', stderr: '', error: err.message, truncated: false, stderrTruncated: false });
      return;
    }
    if (onSpawn) { try { onSpawn(child.pid); } catch { /* best effort */ } }

    // #202: abort (stop --force) — finish() reaps the still-alive child via
    // killTree, so settle as aborted and let it reap the ACP harness group.
    if (abortSignal) {
      const abortNow = () => finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: 'aborted', aborted: true, truncated: humanTruncated, stderrTruncated });
      if (abortSignal.aborted) { abortNow(); return; }
      onAbort = abortNow;
      abortSignal.addEventListener('abort', onAbort);
    }

    timer = timeoutMs && timeoutMs > 0
      ? setTimeout(() => {
          try { reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
          finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `timed out after ${timeoutMs}ms`, timedOut: true, truncated: humanTruncated, stderrTruncated });
        }, timeoutMs)
      : null;

    const armIdle = () => { if (!forcedReapStarted) idleMon.arm(); };
    idleMon = createIdleLivenessMonitor({
      getPid: () => child?.pid,
      idleTimeoutMs,
      recoveryWindowMs,
      isSettled: () => settled,
      logger,
      // #313: while an ACP tool call is in flight the agent is active even
      // when totally silent (a long foreground bash compile/test). Bounded by
      // the call's own timeout and the absolute job hard cap.
      isActivityHold: () => inFlightToolCalls.size > 0,
      // #313: also count CPU burned by processes whose cwd is inside the
      // agent's workspace, wherever they sit in the process tree — a shared
      // sccache daemon (parented to launchd/init, not the agent) compiling
      // this worktree is real work and must hold off the idle-kill.
      extraSamplers: cwd ? [() => sampleWorkspaceCpu(cwd, { excludePids: [child?.pid] })] : null,
      onIdleKill: () => {
        try { reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `no output and no subtree progress for >= ${idleTimeoutMs}ms (idle)`, timedOut: true, idle: true, truncated: humanTruncated, stderrTruncated });
      },
    });
    armIdle();

    // #155: bound a run that never gets a first token (a hung provider request
    // keeps the idle monitor busy/re-armed but produces no session/update).
    const ftMs = resolveFirstTokenTimeoutMs(firstTokenTimeoutMs);
    firstToken = createFirstTokenDeadline({
      deadlineMs: ftMs,
      isSettled: () => settled || forcedReapStarted,
      onExpire: () => {
        try { logger?.info?.(`[first-token] no agent session/update within ${ftMs}ms of spawn; killing the stalled harness`); } catch { /* best effort */ }
        try { reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `no first token from the agent within ${ftMs}ms (stalled request)`, timedOut: true, idle: true, firstTokenTimeout: true, truncated: humanTruncated, stderrTruncated });
      },
    });
    firstToken.start();

    // Newline-delimited JSON-RPC parser over stdout. Progress on stdout re-arms
    // the idle liveness timer (every frame counts as progress). A StringDecoder
    // buffers any multibyte UTF-8 sequence split across chunk boundaries so the
    // assembled JSON text is never corrupted (a partial code point is held back
    // until the continuation byte arrives, rather than emitting U+FFFD).
    let rxBuf = '';
    const rxDecoder = new StringDecoder('utf8');
    child.stdout.on('data', (d) => {
      armIdle();
      rxBuf += rxDecoder.write(Buffer.isBuffer(d) ? d : Buffer.from(d));
      let nl;
      while ((nl = rxBuf.indexOf('\n')) !== -1) {
        const line = rxBuf.slice(0, nl).trim();
        rxBuf = rxBuf.slice(nl + 1);
        if (!line) continue;
        let msg;
        try {
          msg = JSON.parse(line);
        } catch {
          // stdout is a pure newline-delimited JSON-RPC stream; a line that
          // isn't JSON is a framing/protocol violation, not noise. Silently
          // skipping it would mask a misconfigured agent as an opaque idle
          // timeout (and keep re-arming the idle timer on garbage). Fail fast
          // with an explicit error, mirroring the un-terminated-frame cap below.
          const safeLine = maskDiag(line);
          const preview = safeLine.length > 200 ? `${safeLine.slice(0, 200)}…` : safeLine;
          rxBuf = '';
          try { reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
          finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `ACP framing violation: non-JSON line on stdout: ${preview}`, truncated: humanTruncated, stderrTruncated });
          return;
        }
        try { handleMessage(msg); } catch { /* one bad frame must not wedge the loop */ }
      }
      // No newline in the (now line-free) tail past the cap → the peer is
      // streaming an unbounded frame. Fail rather than buffer to exhaustion.
      if (Buffer.byteLength(rxBuf, 'utf8') > ACP_MAX_LINE_BYTES) {
        rxBuf = '';
        try { reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
        finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `ACP framing violation: un-terminated JSON-RPC frame exceeded ${ACP_MAX_LINE_BYTES} bytes`, truncated: humanTruncated, stderrTruncated });
      }
    });

    child.stderr.on('data', (d) => {
      armIdle();
      const buf = Buffer.isBuffer(d) ? d : Buffer.from(d);
      // Forward stderr to the SAME live lanes the pipe/PTY paths use — the
      // --stream spy tee and the relay tap — so agent diagnostics are visible
      // during execution rather than only after it finishes. This is safe
      // precisely because stdout is the pure JSON-RPC channel here: stderr never
      // carries protocol frames, so teeing/relaying it can't corrupt the
      // relayed human stream.
      const text = buf.toString('utf8');
      // #335: log the sandbox mode the harness reports (once).
      { const sb = sandboxScan.push(text); if (sb) { try { getLogger().info(`[acp] harness sandbox: ${sb.mode}${sb.source ? ` (${sb.source})` : ''}`); } catch { /* best effort */ } } }
      if (teeSink) teeErr(text, false);
      if (relayTap && typeof relayTap.onData === 'function') {
        try { relayTap.onData(text); } catch { /* relay best-effort */ }
      }
      const remaining = MAX_CAPTURE_BYTES - stderrBytes;
      if (remaining <= 0) { stderrTruncated = true; return; }
      if (buf.length > remaining) { stderrChunks.push(buf.subarray(0, remaining)); stderrBytes = MAX_CAPTURE_BYTES; stderrTruncated = true; }
      else { stderrChunks.push(buf); stderrBytes += buf.length; }
    });

    child.stdin.on('error', () => { /* peer may close first; close handler settles */ });

    child.on('error', (err) => {
      finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: err.message, truncated: humanTruncated, stderrTruncated });
    });
    child.on('close', (code, signal) => {
      childClosed = { code, signal: signal ?? null };
      if (settleTimer) { clearTimeout(settleTimer); settleTimer = null; }
      // A post-turn forced reap settles from its own path with the observed signal.
      if (forcedReapStarted) return;
      // Flush the UTF-8 decoder's held-back bytes (an incomplete multibyte
      // sequence at EOF) and drain any now-complete newline-delimited frames,
      // so a final frame that arrives in the same read as EOF isn't dropped.
      // Whatever remains after that is an un-terminated tail on what is supposed
      // to be a pure newline-delimited JSON-RPC stream — a framing violation we
      // must NOT let masquerade as success.
      let unterminatedTail = '';
      let framingViolation = '';
      try {
        rxBuf += rxDecoder.end();
        let nl;
        while ((nl = rxBuf.indexOf('\n')) !== -1) {
          const line = rxBuf.slice(0, nl).trim();
          rxBuf = rxBuf.slice(nl + 1);
          if (!line) continue;
          let msg;
          try {
            msg = JSON.parse(line);
          } catch {
            // A final newline-delimited frame that isn't JSON is a framing/
            // protocol violation on what must be a pure JSON-RPC stream — the
            // same rule the `data` handler enforces. Silently swallowing it here
            // would let a malformed shutdown masquerade as a clean success, so
            // record it and fail below instead of ignoring the parse error.
            framingViolation = line;
            break;
          }
          try { handleMessage(msg); } catch { /* one bad frame must not wedge shutdown */ }
        }
        if (!framingViolation) unterminatedTail = rxBuf.trim();
      } catch { /* decoder flush best effort */ }
      rxBuf = '';
      // Settle on the child's ACTUAL exit — this is what avoids racing the
      // caller's $AGENT_RESULT_FILE read: the file's write/flush is guaranteed
      // complete once the process is gone. Success requires BOTH the main
      // session/prompt turn to have resolved AND a clean exit AND no leftover
      // un-terminated frame — an early exit (e.g. code 0 during the handshake,
      // before the turn completes), any non-zero exit, or a dangling tail is a
      // failure, never a false success.
      const ok = promptResolved && code === 0 && !unterminatedTail && !framingViolation;
      // On failure, populate an explicit `error` so callers/logs explain WHY —
      // otherwise an early exit (code 0 before the turn resolved) surfaces as a
      // confusing bare "exit code 0" with no detail.
      let error;
      if (!ok) {
        if (framingViolation && promptResolved && code === 0) {
          const safeLine = maskDiag(framingViolation);
          const preview = safeLine.length > 200 ? `${safeLine.slice(0, 200)}…` : safeLine;
          error = `ACP framing violation: non-JSON line on stdout at exit: ${preview}`;
        } else if (unterminatedTail && promptResolved && code === 0) {
          const safeTail = maskDiag(unterminatedTail);
          const preview = safeTail.length > 200 ? `${safeTail.slice(0, 200)}…` : safeTail;
          error = `ACP framing violation: un-terminated JSON-RPC frame on stdout at exit: ${preview}`;
        } else {
          const how = signal ? `signal ${signal}` : `code ${code}`;
          error = promptResolved
            ? `ACP agent exited with ${how} (session/prompt completed)`
            : `ACP agent exited with ${how} before the session/prompt turn completed`;
        }
      }
      finish({ ok, exitCode: code, signal: signal ?? null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), ...(error ? { error } : {}), truncated: humanTruncated, stderrTruncated });
    });

    // Steer + cancel via the relay tap — NO PTY. Wired once the session exists.
    const attachSteerIfAny = () => {
      if (!relayTap || typeof relayTap.attachSteer !== 'function') return;
      detachSteer = relayTap.attachSteer((data) => {
        const text = typeof data === 'string' ? data : Buffer.from(data).toString('utf8');
        if (text.includes(ACP_INTERRUPT_BYTE)) {
          // Ctrl-C / ETX → interrupt the live turn.
          if (sessionId != null) notify('session/cancel', { sessionId });
          return;
        }
        const steer = text.replace(/[\r\n]+$/, '');
        if (!steer) return;
        // Mid-turn steer → a fresh prompt on the live session (fire-and-forget;
        // its own resolution is not part of the main turn sequence).
        if (sessionId != null) {
          request('session/prompt', { sessionId, prompt: [{ type: 'text', text: steer }] }).catch(() => {});
        }
      });
    };

    // --- drive the handshake + turn -----------------------------------------
    (async () => {
      const init = await request('initialize', {
        protocolVersion: 1,
        clientCapabilities: { fs: { readTextFile: false, writeTextFile: false } },
      });
      const created = await request('session/new', acpSessionNewParams({ cwd: cwd || process.cwd(), init, resumePlan }));
      sessionId = created?.sessionId ?? null;
      attachSteerIfAny();
      // Deliver the task envelope as the prompt (from stdinData, matching the
      // pipe/pty paths which write the same payload to stdin).
      const prompted = await request('session/prompt', {
        sessionId,
        prompt: [{ type: 'text', text: String(stdinData ?? '') }],
      });
      // #509: mask the full summary before acpOutcomeFrom's 8,000-char cut.
      const promptedOutcome = prompted?._meta?.outcome;
      acpOutcome = acpOutcomeFrom(promptedOutcome && typeof promptedOutcome.summary === 'string'
        ? { ...prompted, _meta: { ...prompted._meta, outcome: { ...promptedOutcome, summary: maskDiag(promptedOutcome.summary) } } }
        : prompted);
      acpStopReason = acpStopReasonFrom(prompted);
      // End-of-turn: the main session/prompt request resolved. Mark it so the
      // `close` handler can tell a completed turn from an early/handshake exit.
      promptResolved = true;
      if (firstToken) firstToken.satisfy();
      // The agent has written $AGENT_RESULT_FILE; close stdin so it can flush and
      // exit, then let the child's `close` event settle the promise. Settling on
      // the real exit (not here) avoids racing the caller's result-file read and
      // surfaces a late non-zero exit as a failure instead of a false success. A
      // well-behaved agent exits promptly once stdin closes; force-reap a
      // lingering one after a short grace so a finished turn is never held hostage
      // to the full timeout.
      try { child.stdin.end(); } catch { /* already gone */ }
      if (childClosed === null) {
        settleTimer = setTimeout(() => {
          settleTimer = null;
          if (!child || childClosed !== null) return;
          forcedReapStarted = true;
          // The turn is complete: a hard-cap or idle firing during this graceful
          // reap must not settle a delivered turn as a timeout. Abort still wins.
          if (timer) { clearTimeout(timer); timer = null; }
          if (idleMon) idleMon.stop();
          if (firstToken) firstToken.stop();
          try { reaping = killTreeFor(child, abortSignal); } catch { /* best effort */ }
          // The turn completed and the result file is already written, so this
          // is still a success — but the child did NOT exit on its own; we
          // force-reaped it. Report the OBSERVED shutdown (SIGTERM if the group
          // exited on it, SIGKILL if escalation was needed) once reaping is done,
          // plus `forcedReap` so audits can spot agents that hang on shutdown.
          // Wait on the child's `exit`, not `close`: a detached descendant may
          // keep the stdio pipes open after the harness itself has exited.
          const exited = () => childClosed !== null || child.exitCode !== null || child.signalCode !== null;
          const waitExit = () => new Promise((r) => {
            if (exited()) { r(); return; }
            const t = setTimeout(r, 500); t.unref?.();
            child.once('exit', () => { clearTimeout(t); r(); });
          });
          // Report the ACTUAL terminating signal / exit code; never infer one.
          Promise.resolve(reaping).catch(() => {}).then(waitExit).then(() => finish({
            ok: true,
            exitCode: childClosed ? childClosed.code : (child.exitCode ?? null),
            signal: childClosed ? childClosed.signal : (child.signalCode ?? null),
            forcedReap: true,
            stdout: humanStdout(),
            stderr: joinCapped(stderrChunks),
            truncated: humanTruncated,
            stderrTruncated,
          }));
        }, acpPostTurnGraceMs());
        if (typeof settleTimer.unref === 'function') settleTimer.unref();
      }
    })().catch((err) => {
      finish({ ok: false, exitCode: null, stdout: humanStdout(), stderr: joinCapped(stderrChunks), error: `acp: ${err?.message || err}`, truncated: humanTruncated, stderrTruncated });
    });
  });
}
