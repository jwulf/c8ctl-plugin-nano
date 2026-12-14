// Decision workers (`protocol: decide`): a job is answered by one
// `nano-coder --decide -` run instead of an agent loop. Pure helpers; the
// monolith (c8ctl-plugin.js) spawns the process and settles the job.
//
// The task's prompt (normally its `linkName: prompt` linked resource) is the
// decision document nano-coder reads: `{"questions": {name: {"type":
// "choice"|"noul"|"predicate"|"score", "instructions", "criteria"|"levels"}}}`
// or the single-question shorthand `{"question", "options", "criteria"}`
// (see nano-coder's docs/decisions.md). This module adds the `state` from the
// job and maps the answers back into one process variable.

import { createSecretMasker } from './lib/secret-mask.mjs';

/** The process variable the answers are written to when none is named. */
export const DECIDE_DEFAULT_VARIABLE = 'decision';

/** Largest state handed to nano-coder, in bytes (nano-coder caps the whole document at 1 MiB). */
export const DECIDE_MAX_STATE_BYTES = 768 * 1024;

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);

/** Job variables that are harness plumbing, never decision evidence. */
function isPlumbing(name) {
  return name.startsWith('io.nanobpm.') || ['prompt', 'appendPrompt', 'task', 'decisionState', 'decisionVariable'].includes(name);
}

/**
 * Build nano-coder's `--decide` input for a job.
 *
 * `state` precedence: the `decisionState` variable; else the document's
 * `stateVariables` (a list of variable names to pass); else the document's own
 * `state`/`context`; else every job variable except harness plumbing.
 * The answers variable is the `decisionVariable` header or variable, else
 * `decision`.
 *
 * @returns {{ ok: true, input: string, resultVariable: string } | { ok: false, error: string }}
 */
export function buildDecideRequest({ prompt, variables = {}, customHeaders = {} }) {
  const vars = isObject(variables) ? variables : {};
  const headers = isObject(customHeaders) ? customHeaders : {};
  const resultVariable = String(vars.decisionVariable ?? headers.decisionVariable ?? DECIDE_DEFAULT_VARIABLE).trim();
  if (!IDENT.test(resultVariable)) {
    return { ok: false, error: `decisionVariable ${JSON.stringify(resultVariable)} is not a plain variable name` };
  }
  if (typeof prompt !== 'string' || !prompt.trim()) {
    return { ok: false, error: 'decide protocol: the task has no prompt; link the decision JSON as its prompt resource' };
  }
  let doc;
  try {
    doc = JSON.parse(prompt);
  } catch (err) {
    return { ok: false, error: `decide protocol: the task prompt is not JSON (${err.message}); it must be the decision document` };
  }
  if (!isObject(doc)) return { ok: false, error: 'decide protocol: the task prompt must be a JSON object' };

  const out = { ...doc };
  delete out.stateVariables;
  let state;
  if (vars.decisionState !== undefined && vars.decisionState !== null) {
    state = vars.decisionState;
  } else if (doc.stateVariables !== undefined) {
    if (!Array.isArray(doc.stateVariables) || !doc.stateVariables.every((n) => typeof n === 'string')) {
      return { ok: false, error: 'decide protocol: stateVariables must be a list of variable names' };
    }
    state = {};
    for (const n of doc.stateVariables) if (n in vars) state[n] = vars[n];
  } else if (doc.state !== undefined || doc.context !== undefined) {
    state = undefined; // the document carries its own state
  } else {
    state = {};
    for (const [k, v] of Object.entries(vars)) if (!isPlumbing(k)) state[k] = v;
  }
  if (state !== undefined) {
    delete out.context;
    out.state = state;
    const bytes = Buffer.byteLength(JSON.stringify(state), 'utf8');
    if (bytes > DECIDE_MAX_STATE_BYTES) {
      return { ok: false, error: `decide protocol: the state is ${bytes} bytes (limit ${DECIDE_MAX_STATE_BYTES}); name the variables it needs with stateVariables` };
    }
  }
  return { ok: true, input: JSON.stringify(out), resultVariable };
}

/** The harness arguments for a decide run: the profile's args, `--decide -`, and `--model` unless the args already pick one. */
export function decideArgs(profileArgs = [], model = '') {
  const args = [...profileArgs];
  const hasModel = args.some((a) => a === '--model' || a === '-m' || String(a).startsWith('--model='));
  if (model && !hasModel) args.push('--model', model);
  args.push('--decide', '-');
  return args;
}

/** The last line of `text` that parses as a JSON object, or null. */
function lastJsonObject(text) {
  const lines = String(text || '').split('\n').map((l) => l.trim()).filter(Boolean);
  for (let i = lines.length - 1; i >= 0; i--) {
    try {
      const v = JSON.parse(lines[i]);
      if (isObject(v)) return v;
    } catch {
      // not JSON: keep looking further up
    }
  }
  return null;
}

// Mask BEFORE truncating: a cut through a credential leaves a fragment no
// shape/known-value detector recognises (issue #509).
const tail = (s, n = 1500, mask = (x) => createSecretMasker().mask(x)) => {
  const t = mask(String(s || '')).trim();
  return t.length > n ? `…${t.slice(-n)}` : t;
};

/**
 * Turn a finished `nano-coder --decide` run into a job settlement.
 * Exit 0 with answers completes the job with `{[resultVariable]: {answers,
 * model, attempts}}`. Exit 2 (the decision document or state is invalid) can't
 * succeed on retry: fail with no retries so an incident surfaces the modelling
 * error. Anything else (exit 1: request failed or no valid answer; a timeout; a
 * crash) is retryable.
 *
 * @returns {{ kind: 'complete', variables: object } | { kind: 'fail', message: string, retryable: boolean }}
 */
export function interpretDecideRun(run, resultVariable = DECIDE_DEFAULT_VARIABLE, { secretValues = [], masker = null } = {}) {
  const m = masker || createSecretMasker({ values: secretValues });
  const mask = (x) => m.mask(x);
  // #509: a capture cap may clip a known value at an edge; maskEdges catches the fragment.
  const edged = (truncated) => (truncated && typeof m.maskEdges === 'function' ? (x) => m.maskEdges(m.mask(x)) : mask);
  const cutOut = (x) => tail(x, 1500, edged(run?.truncated === true));
  const cutErr = (x) => tail(x, 1500, edged(run?.stderrTruncated === true));
  if (!run || run.exitCode === null || run.exitCode === undefined) {
    return { kind: 'fail', retryable: true, message: `decide run did not finish: ${mask(String(run?.error || 'no exit status'))}` };
  }
  const json = lastJsonObject(run.stdout);
  if (run.exitCode === 0) {
    if (!json || !isObject(json.answers)) {
      return { kind: 'fail', retryable: true, message: `decide run printed no answers: ${cutOut(run.stdout) || '(no output)'}` };
    }
    const value = { answers: json.answers };
    if (typeof json.model === 'string') value.model = json.model;
    if (Number.isFinite(json.attempts)) value.attempts = json.attempts;
    return { kind: 'complete', variables: { [resultVariable]: value } };
  }
  const why = (json && typeof json.error === 'string' && mask(json.error)) || cutErr(run.stderr) || cutOut(run.stdout) || `exit ${run.exitCode}`;
  if (run.exitCode === 2) return { kind: 'fail', retryable: false, message: `invalid decision input: ${why}` };
  return { kind: 'fail', retryable: true, message: `decision failed (exit ${run.exitCode}): ${why}` };
}
