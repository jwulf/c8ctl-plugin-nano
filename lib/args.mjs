// Argument and flag parsing helpers. Moved from c8ctl-plugin.js.



// ---------------------------------------------------------------------------
// Argument parsing
// ---------------------------------------------------------------------------

export const VALID_SUBCOMMANDS = ['start', 'stop', 'status', 'logs', 'log', 'restart', 'pause', 'resume', 'clean', 'set', 'unset', 'config', 'update', 'hire', 'assign', 'work', 'supervisor', 'workforce', 'fence-check', 'tls', 'proxy'];

/**
 * Parse positional args + flags into a normalized request.
 * Positional 0 = subcommand, positional 1 = node count (start/restart) or
 * node id (logs).
 */
export function parseRequest(args, flags) {
  const subcommand = args[0];
  const positional = args.slice(1).filter((a) => !a.startsWith('-'));

  const intFlag = (name) => {
    const v = flags?.[name];
    if (v === undefined || v === null || v === '') return undefined;
    const n = Number.parseInt(String(v), 10);
    return Number.isFinite(n) ? n : undefined;
  };

  return {
    subcommand,
    positional,
    nodes: intFlag('nodes'),
    basePort: intFlag('port'),
    partitions: intFlag('partitions'),
    rf: intFlag('rf'),
    raft: flags?.raft,
    follow: Boolean(flags?.follow),
    purge: Boolean(flags?.purge),
    force: Boolean(flags?.force),
    capture: Boolean(flags?.capture),
    inMemory: Boolean(flags?.['in-memory'] || flags?.['no-journal']),
    historyMax: intFlag('history-max'),
    startTimeout: flags?.['start-timeout'],
    console: flags?.console,
    workspace: Boolean(flags?.workspace),
    check: Boolean(flags?.check),
    binary: flags?.binary,
    clusterTls: flags?.['cluster-tls'],
    topology: Boolean(flags?.topology),
    // Unparsed, for the strict checks of a multi-host start (lib/cluster-topology.mjs).
    raw: {
      nodeId: flags?.['node-id'], nodes: flags?.nodes, partitions: flags?.partitions,
      rf: flags?.rf, port: flags?.port, listen: flags?.listen,
    },
  };
}

/**
 * Resolve the broker long-poll window (ms) each `activateJobs` request is held
 * open before returning empty. A longer window keeps an idle worker on ONE open
 * connection for that whole window instead of reconnecting every few seconds,
 * cutting the number of connection establishments — and thus the number of
 * chances to hit a transient connect failure (ECONNREFUSED / connect-timeout)
 * on a flaky link.
 *
 * The value is passed straight through to the SDK as `pollTimeoutMs` → the
 * broker's `requestTimeout`. A value of zero or less is mapped to the default:
 * a non-positive window would leave pooled activation requests stalled and
 * blocking fresh requests of the same type, so it is never passed through. Parsing is `parseInt`-style: only a flag with no leading integer
 * (absent, blank, or non-numeric such as `"abc"`) falls back to the default,
 * while a leading integer with trailing junk (e.g. `"30000ms"`) is honoured as
 * that integer.
 *
 * @returns {number}
 */
export function derivePollTimeoutMs(flagValue, dflt = 30_000) {
  if (flagValue === undefined || flagValue === null || String(flagValue).trim() === '') {
    return dflt;
  }
  const n = Number.parseInt(String(flagValue), 10);
  return Number.isFinite(n) && n > 0 ? n : dflt;
}
