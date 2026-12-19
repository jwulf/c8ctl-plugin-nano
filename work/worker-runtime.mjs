// Issue #299: identify the plugin (and agent CLI) version that ran each job in
// worker logs, incident errorMessages and job variables, so a stale fleet is
// visible without inspecting the worker host — even when no AgentInstance (and
// so no provenance) was ever created.
import { hostname } from 'node:os';

export const WORKER_RUNTIME_KEY = 'workerRuntime';

/** `[c8ctl-plugin-nano@1.2.3, nano-coder@4.5.6]`; '' when nothing is known. */
export function formatRuntimeTag({ plugin, agentCli, agentCliName } = {}) {
  const parts = [`c8ctl-plugin-nano@${plugin || 'unknown'}`];
  if (agentCli) parts.push(`${agentCliName || 'agent'}@${agentCli}`);
  return `[${parts.join(', ')}]`;
}

/** The job variable written on complete AND fail. */
export function workerRuntimeVariable({ plugin, agentCli, host } = {}) {
  return { plugin: plugin || null, agentCli: agentCli || null, host: host === undefined ? safeHost() : host };
}

function safeHost() { try { return hostname(); } catch { return null; } }

/**
 * Decorate fail options with the runtime tag (appended to errorMessage, kept
 * within the cap by trimming the message, never the tag) and `workerRuntime`.
 * With a `masker`, the runtime snapshot is masked BEFORE it is attached, so a
 * credential in a probed version string never reaches a durable sink.
 * @param {any} opts
 * @param {any} runtime
 * @param {Record<string, any>} [opts2]
 */
export function runtimeFailOptions(opts, runtime, { maxMessage = 2000, masker } = {}) {
  const r = maskRuntime(runtime, masker);
  const o = { ...(opts || {}) };
  const tag = ` ${formatRuntimeTag(r)}`;
  if (typeof o.errorMessage === 'string') o.errorMessage = o.errorMessage.slice(0, Math.max(0, maxMessage - tag.length)) + tag;
  o.variables = withCounts({ ...(o.variables && typeof o.variables === 'object' ? o.variables : {}), [WORKER_RUNTIME_KEY]: workerRuntimeVariable(r) }, masker);
  return o;
}

// Review on PR 671: the outer maskSettleJob snapshots secretRedactions before the
// runtime fields are masked here, so refresh the counts after runtime masking.
function withCounts(vars, masker) {
  if (!masker || typeof masker.total !== 'function' || !(masker.total() > 0)) return vars;
  return { ...vars, secretRedactions: masker.counts() };
}

function maskRuntime(runtime, masker) {
  const r = runtime && typeof runtime === 'object' ? runtime : {};
  if (!masker) return r;
  try { const m = masker.maskDeep(r); return m && typeof m === 'object' ? m : {}; } catch { return {}; }
}

/**
 * Wrap a settler so every completion and failure carries `workerRuntime`, and
 * every failure a runtime tag in its errorMessage. `getRuntime` is called at
 * settle time (the agent CLI version is probed lazily). Pass the job `masker`:
 * an outer maskSettleJob runs BEFORE these fields are added, so they are masked here.
 * @param {any} settleJob
 * @param {any} getRuntime
 * @param {Record<string, any>} [opts2]
 */
export function withWorkerRuntime(settleJob, getRuntime, { maxMessage = 2000, masker } = {}) {
  const rt = () => { try { return getRuntime() || {}; } catch { return {}; } };
  return {
    ...settleJob,
    complete: (variables) => { const r = maskRuntime(rt(), masker); return settleJob.complete(withCounts({ ...(variables && typeof variables === 'object' ? variables : {}), [WORKER_RUNTIME_KEY]: workerRuntimeVariable(r) }, masker)); },
    fail: (opts) => settleJob.fail(runtimeFailOptions(opts, rt(), { maxMessage, masker })),
  };
}
