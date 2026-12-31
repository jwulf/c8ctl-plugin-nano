#!/usr/bin/env node
// nwf stop gate (issue #778): a nano-coder / Claude Code `Stop` hook installed per job by the
// worker (work/stop-gate.mjs). Self-contained (no imports outside Node built-ins): it is copied
// into the job's result dir, outside the workspace. Usage: node stop-gate-hook.mjs <config.json>
//
// The gate: the repo's `scripts/check.sh` / `.nwf/check.sh`, else the envelope `command`, else
// no gate. Pass → exit 0. Fail → exit 2 with the output tail on stderr (the agent keeps going).
// After `maxAttempts` failures → exit 0 (`exhausted`). An infra error (missing command, timeout,
// unreachable state) → exit 0. The attempt state lives in the worker: this process runs in the
// harness sandbox and cannot persist anything outside the workspace, so it asks over a per-job
// socket (stop-gate-state.mjs) and blocks the agent ONLY when the worker answered "block".
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, realpathSync } from 'node:fs';
import { connect } from 'node:net';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';

export const REPO_CHECK_SCRIPTS = ['scripts/check.sh', '.nwf/check.sh'];

export function tailOutput(text, lines = 80, bytes = 8192) {
  let s = String(text ?? '');
  const parts = s.split('\n');
  if (parts.length && parts[parts.length - 1] === '') parts.pop();
  s = parts.slice(-Math.max(1, lines)).join('\n');
  const buf = Buffer.from(s, 'utf8');
  if (buf.length > bytes) s = buf.subarray(buf.length - bytes).toString('utf8').replace(/^\uFFFD+/, '');
  return s;
}

export function pickGateCommand(workspaceDir, command) {
  for (const rel of REPO_CHECK_SCRIPTS) {
    if (workspaceDir && existsSync(join(workspaceDir, rel))) return { kind: 'repo', label: rel, argv: ['bash', rel] };
  }
  if (typeof command === 'string' && command.trim()) return { kind: 'command', label: command.trim(), argv: ['bash', '-c', command.trim()] };
  return null;
}

// The output line naming the command a shell could not run (`sh: 1: biome: not found`), or null. A
// `not found` line wins over the other diagnostics, which also occur in benign output.
export function notRunnableLine(output) {
  const lines = String(output ?? '').split('\n').map((l) => l.trim());
  const hit = lines.find((l) => /: not found$|command not found/i.test(l))
    ?? lines.find((l) => /permission denied|cannot execute|no such file or directory/i.test(l));
  return hit ? hit.slice(0, 300) : null;
}

// Why a gate exited 126/127. A repo script is only picked when it exists, so there the command that
// could not run is one INSIDE the script.
function notRunnableReason(gate, code, output) {
  const line = notRunnableLine(output);
  const what = gate.kind === 'repo'
    ? `${gate.label}: the script exists but a command inside it is not runnable (exit ${code}); are its dependencies installed?`
    : `${gate.label}: command not runnable (exit ${code})`;
  return line ? `${what}: ${line}` : what;
}

// The exit code for a config this process cannot read (EX_CONFIG). Without it the worker's socket is
// unknown, so the installed hook command passes the code on to the worker and exits 0 itself.
export const CONFIG_UNREADABLE_EXIT = 78;

// One request/reply with the worker; rejects on any transport failure or refusal.
export function askWorker(config, req, timeoutMs = 10_000) {
  return new Promise((resolve, reject) => {
    const sock = connect(config.socketPath);
    let buf = '';
    const fail = (e) => { clearTimeout(timer); sock.destroy(); reject(e); };
    const timer = setTimeout(() => fail(new Error('no reply from the worker')), timeoutMs);
    sock.setEncoding('utf8');
    sock.on('connect', () => sock.write(`${JSON.stringify({ ...req, token: config.token })}\n`));
    sock.on('data', (d) => { buf += d; });
    sock.on('error', fail);
    sock.on('end', () => {
      let res = null;
      try { res = JSON.parse(buf); } catch { /* reported below */ }
      if (!res?.ok) { fail(new Error(res?.error || 'connection closed without a reply')); return; }
      clearTimeout(timer);
      resolve(res);
    });
  });
}

export function runGate(argv, { cwd, timeoutMs }) {
  return new Promise((resolve) => {
    let out = '';
    let timedOut = false;
    let child;
    try {
      child = spawn(argv[0], argv.slice(1), { cwd, stdio: ['ignore', 'pipe', 'pipe'], detached: process.platform !== 'win32' });
    } catch (e) { resolve({ spawnError: e?.message || String(e) }); return; }
    const onData = (d) => { out += d; if (out.length > 4 * 1024 * 1024) out = out.slice(-1024 * 1024); };
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);
    const kill = (sig) => { try { process.kill(-child.pid, sig); } catch { try { child.kill(sig); } catch { /* gone */ } } };
    const timer = setTimeout(() => { timedOut = true; kill('SIGTERM'); setTimeout(() => kill('SIGKILL'), 2000); }, timeoutMs);
    child.on('error', (e) => { clearTimeout(timer); resolve({ spawnError: e?.message || String(e), output: out }); });
    let exited = null;
    let settled = false;
    let drainTimer = null;
    const finish = () => {
      if (settled) return;
      settled = true;
      if (drainTimer) clearTimeout(drainTimer);
      resolve({ code: exited.code, signal: exited.signal, timedOut, output: out });
    };
    // Take the outcome from 'exit': 'close' waits for the pipes, which a background descendant
    // can hold open long past the main process's exit (misreporting a real result as a timeout).
    child.on('exit', (code, signal) => {
      clearTimeout(timer);
      exited = { code, signal };
      // Reap the whole process group on every exit path, so no background descendant that
      // ignored SIGTERM or detached its stdio can keep mutating the workspace after the gate returns.
      if (process.platform !== 'win32') { try { process.kill(-child.pid, 'SIGKILL'); } catch { /* group gone */ } }
      // Drain remaining output on 'close', bounded in case a descendant left the group and holds a pipe.
      drainTimer = setTimeout(() => { try { child.stdout.destroy(); child.stderr.destroy(); } catch { /* ignore */ } finish(); }, 1000);
    });
    child.on('close', () => { if (exited) finish(); });
  });
}

// One Stop-hook invocation: returns { exit, stderr }.
export async function evaluateStopGate(config, { run = runGate, ask = (req) => askWorker(config, req) } = {}) {
  const gate = pickGateCommand(config.workspaceDir, config.command);
  const timeoutMs = Math.max(1000, Number(config.timeoutMs) || 540_000);
  try {
    if (!gate) { await ask({ op: 'record', outcome: 'none' }); return { exit: 0, stderr: '' }; }
    if (!(await ask({ op: 'begin' })).run) return { exit: 0, stderr: '' };
    const r = await run(gate.argv, { cwd: config.workspaceDir, timeoutMs });
    const infra = r.spawnError ? `could not run ${gate.label}: ${r.spawnError}`
      : r.timedOut ? `${gate.label} timed out after ${Math.round(timeoutMs / 1000)}s`
        : r.signal ? `${gate.label} was killed by ${r.signal}`
          : r.code === 126 || r.code === 127 ? notRunnableReason(gate, r.code, r.output) : null;
    if (infra) { await ask({ op: 'record', outcome: 'error', detail: infra }); return { exit: 0, stderr: `stop gate skipped: ${infra}\n` }; }
    if (r.code === 0) { await ask({ op: 'record', outcome: 'passed' }); return { exit: 0, stderr: '' }; }
    const tail = tailOutput(r.output, Number(config.tailLines) || 80, Number(config.tailBytes) || 8192);
    const res = await ask({ op: 'record', outcome: 'failed', detail: `${gate.label} still failing:\n${tail}` });
    if (!res.block) return { exit: 0, stderr: '' };
    return { exit: 2, stderr: `The stop gate \`${gate.label}\` failed (attempt ${res.failures} of ${config.maxAttempts}). Fix the failures below, commit, and finish again.\n\n${tail}\n` };
  } catch (e) {
    // Without a recorded attempt the limit cannot be enforced, so never block. A check that had
    // started is reported by the worker as an infra error (its result was never recorded).
    return { exit: 0, stderr: `stop gate skipped: ${e?.message || e}\n` };
  }
}

async function main() {
  let config;
  try { config = JSON.parse(readFileSync(process.argv[2], 'utf8')); } catch (e) {
    process.stderr.write(`stop gate skipped: cannot read the hook config (${e?.code || 'invalid JSON'})\n`);
    process.exitCode = CONFIG_UNREADABLE_EXIT;
    return;
  }
  try { readFileSync(0); } catch { /* the hook payload is not needed */ }
  const res = await evaluateStopGate(config);
  if (res.stderr) process.stderr.write(res.stderr);
  process.exitCode = res.exit;
}

const isMain = () => { try { return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url)); } catch { return false; } };
if (process.argv[1] && isMain()) main();
