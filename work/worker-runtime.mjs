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
 * Wrap a settler so every completion carries `workerRuntime` and every failure
 * carries it too, plus a runtime tag appended to the errorMessage (kept within
 * the 2000-char cap by trimming the message, never the tag).
 * `getRuntime` is called at settle time (the agent CLI version is probed lazily).
 */
export function withWorkerRuntime(settleJob, getRuntime, { maxMessage = 2000 } = {}) {
  const rt = () => { try { return getRuntime() || {}; } catch { return {}; } };
  return {
    ...settleJob,
    complete: (variables) => settleJob.complete({ ...(variables && typeof variables === 'object' ? variables : {}), [WORKER_RUNTIME_KEY]: workerRuntimeVariable(rt()) }),
    fail: (opts) => {
      const r = rt();
      const o = { ...(opts || {}) };
      const tag = ` ${formatRuntimeTag(r)}`;
      if (typeof o.errorMessage === 'string') o.errorMessage = o.errorMessage.slice(0, Math.max(0, maxMessage - tag.length)) + tag;
      o.variables = { ...(o.variables && typeof o.variables === 'object' ? o.variables : {}), [WORKER_RUNTIME_KEY]: workerRuntimeVariable(r) };
      return settleJob.fail(o);
    },
  };
}
