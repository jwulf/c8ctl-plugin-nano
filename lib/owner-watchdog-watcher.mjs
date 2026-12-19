// Detached owner-watchdog process (issue https://github.com/jwulf/c8ctl-plugin-nano/issues/292).
// argv: <ownerPid> <ownerToken> <targetPid> <targetToken> [intervalMs]
import { runOwnerWatch } from './owner-watchdog.mjs';

const [ownerPid, ownerToken, targetPid, targetToken, interval] = process.argv.slice(2);
await runOwnerWatch({
  ownerPid: Number(ownerPid), ownerToken, targetPid: Number(targetPid), targetToken,
  intervalMs: Number(interval) > 0 ? Number(interval) : 500,
});
process.exit(0);
