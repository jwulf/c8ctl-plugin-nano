// The `nano supervisor` command. Moved from c8ctl-plugin.js.

import { getLogger } from '../../lib/paths.mjs';
import { coerceBool } from '../../lib/hires.mjs';
import { runningSupervisor } from '../../lib/supervisor-client.mjs';
import { SUPERVISOR_SERVICE_VERB, supervisorSecretCmd } from './service.mjs';
import { attachSupervisorConsole, startSupervisorWithServicePolicy, supervisorAddCmd, supervisorLogsCmd, supervisorReloadCmd, supervisorReloadCredentialsCmd, supervisorRemoveCmd, supervisorRestartCmd, supervisorStartCmd, supervisorStatusCmd, supervisorStopCmd, supervisorUpgradeCmd } from './client.mjs';
import { runSupervisorDaemon } from './daemon.mjs';
import { runSupervisorServiceAnchor, supervisorInstallCmd, supervisorUninstallCmd } from './lifecycle.mjs';

/** Dispatch the `supervisor` subcommand's action. */
export async function supervisorCommand(req, flags, ctx) {
  const action = (req.positional[0] || '').toLowerCase();
  switch (action) {
    case '__daemon':
      await runSupervisorDaemon();
      return;
    case SUPERVISOR_SERVICE_VERB:
      await runSupervisorServiceAnchor();
      return;
    case '':
    case 'attach': {
      // Same session-independence policy as `supervisor start`: a bare `attach`
      // must not spawn a session-bound daemon that an SSH logout wedges.
      const state = await startSupervisorWithServicePolicy();
      await attachSupervisorConsole(runningSupervisor() || state);
      return;
    }
    case 'start':
      await supervisorStartCmd(req, flags, ctx);
      return;
    case 'install':
      await supervisorInstallCmd();
      return;
    case 'uninstall':
      await supervisorUninstallCmd();
      return;
    case 'status':
    case 'list':
    case 'ls':
      await supervisorStatusCmd();
      return;
    case 'add':
      await supervisorAddCmd(req, flags, ctx);
      return;
    case 'remove':
    case 'rm':
      await supervisorRemoveCmd(req, flags);
      return;
    case 'restart':
      await supervisorRestartCmd(req);
      return;
    case 'reload':
      // `reload --daemon` is the daemon-upgrade alias (issue #309): the plain
      // op rolls WORKER code; this rolls the daemon process itself.
      if (flags?.daemon) { await supervisorUpgradeCmd(); return; }
      await supervisorReloadCmd(req, flags);
      return;
    case 'upgrade':
      await supervisorUpgradeCmd();
      return;
    case 'reload-credentials':
      await supervisorReloadCredentialsCmd(req);
      return;
    case 'secret':
    case 'secrets':
      await supervisorSecretCmd(req.positional.slice(1));
      return;
    case 'stop':
      await supervisorStopCmd(coerceBool(flags?.force, false), { keepFleet: coerceBool(flags?.['keep-fleet'], false) });
      return;
    case 'logs':
    case 'log':
      supervisorLogsCmd(req);
      return;
    default:
      getLogger().error(`Unknown supervisor action "${action}". Use: start|install|uninstall|status|add|remove|restart|reload|upgrade|reload-credentials|secret|stop|logs|attach`);
      process.exit(1);
  }
}
