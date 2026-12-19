// Engine networking: happy eyeballs, IPv4-first, local-network TCC hints and setup abort. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import * as nodeNet from 'node:net';
import * as nodeDns from 'node:dns';
import { platform as osPlatform } from 'node:os';
import { SUPERVISOR_SERVICE_LABEL_PREFIX } from '../lib/supervisor-client.mjs';

export function enableEngineHappyEyeballs(opts = {}) {
  try {
    // Destructure INSIDE the try so a non-object arg (e.g. `null`) fails open
    // like any other throw rather than blowing up before the guard.
    const { net = nodeNet, attemptTimeoutMs = 250 } = opts || {};
    if (net && typeof net.setDefaultAutoSelectFamily === 'function') {
      net.setDefaultAutoSelectFamily(true);
      // The attempt timeout is an optional refinement: once the primary family
      // default is asserted the contract is satisfied, so a throw here must not
      // retract our `true`. Swallow it independently.
      try {
        if (typeof net.setDefaultAutoSelectFamilyAttemptTimeout === 'function'
            && Number.isFinite(attemptTimeoutMs) && attemptTimeoutMs > 0) {
          net.setDefaultAutoSelectFamilyAttemptTimeout(attemptTimeoutMs);
        }
      } catch {
        // Fail-open on the optional timeout setter; the family default still holds.
      }
      return true;
    }
  } catch {
    // Fail-open: Happy-Eyeballs is a connectivity optimisation, never a start gate.
  }
  return false;
}

// The Node DNS result-order token that ranks any A (IPv4) record ahead of an
// AAAA (IPv6) one, so a host advertised over mDNS (`*.local`) that answers with
// an unreachable IPv6 link-local `fe80::…` FIRST is still connected over its
// reachable IPv4 A record. Used both process-wide (setDefaultResultOrder) and as
// the `--dns-result-order` value propagated into the forked agent's NODE_OPTIONS.
export const DNS_RESULT_ORDER_IPV4_FIRST = 'ipv4first';

export function preferIpv4Resolution(opts = {}) {
  try {
    // Destructure INSIDE the try so a non-object arg (e.g. `null`) fails open
    // like any other throw rather than blowing up before the guard.
    const { dns = nodeDns, order = DNS_RESULT_ORDER_IPV4_FIRST } = opts || {};
    if (dns && typeof dns.setDefaultResultOrder === 'function') {
      dns.setDefaultResultOrder(order);
      return true;
    }
  } catch {
    // Fail-open: DNS ordering is a connectivity optimisation, never a start gate.
  }
  return false;
}

export function ipv4FirstNodeOptions(existing = '') {
  const flag = `--dns-result-order=${DNS_RESULT_ORDER_IPV4_FIRST}`;
  const cur = typeof existing === 'string' ? existing.trim() : '';
  // An explicit operator ordering (any `--dns-result-order=…`) wins untouched.
  if (/--dns-result-order[=\s]/.test(cur)) return cur;
  return cur ? `${cur} ${flag}` : flag;
}

export function withIpv4FirstNodeOptions(env) {
  const base = env && typeof env === 'object' ? env : {};
  return { ...base, NODE_OPTIONS: ipv4FirstNodeOptions(base.NODE_OPTIONS) };
}

export function isUnderLaunchdSupervisorService(env = process.env) {
  const xpc = env?.XPC_SERVICE_NAME;
  return typeof xpc === 'string' && xpc.startsWith(SUPERVISOR_SERVICE_LABEL_PREFIX);
}

export function isPrivateLanIPv4(address) {
  if (typeof address !== 'string') return false;
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(address);
  if (!m) return false;
  const a = Number(m[1]);
  const b = Number(m[2]);
  if (a > 255 || b > 255 || Number(m[3]) > 255 || Number(m[4]) > 255) return false;
  if (a === 10) return true; // 10.0.0.0/8
  if (a === 172 && b >= 16 && b <= 31) return true; // 172.16.0.0/12
  if (a === 192 && b === 168) return true; // 192.168.0.0/16
  if (a === 169 && b === 254) return true; // 169.254.0.0/16 link-local
  return false;
}

// Walk an error and its `.cause` chain (undici wraps the OS-level `code`/`address`
// under `.cause`), returning the first defined value of `field`. Bounded depth so
// a self-referential cause can't loop.
export function errorChainField(error, field, maxDepth = 6) {
  let e = error;
  for (let i = 0; i < maxDepth && e && typeof e === 'object'; i++) {
    if (e[field] !== undefined && e[field] !== null) return e[field];
    e = e.cause;
  }
  return undefined;
}

/**
 * @param {Record<string, any>} [opts]
 */
export function isLikelyLocalNetworkTccBlock({ error, platform = osPlatform(), env = process.env } = {}) {
  if (platform !== 'darwin') return false;
  if (!isUnderLaunchdSupervisorService(env)) return false;
  if (errorChainField(error, 'code') !== 'EHOSTUNREACH') return false;
  return isPrivateLanIPv4(errorChainField(error, 'address'));
}

export function localNetworkTccHint() {
  return [
    '↳ This looks like macOS Local Network Privacy blocking the supervisor service.',
    '  The gui/$UID LaunchAgent has no Local Network grant, so it cannot reach a LAN',
    '  engine (an interactive SSH/Terminal session can). Common fixes (see the',
    '  README "macOS Local Network Privacy" section for the full list, including',
    '  running the daemon as root):',
    '    • System Settings → Privacy & Security → Local Network → enable Node.js',
    '      (may show as "Node.js Foundation" / "App Background Activity"), then',
    '      `c8ctl nano supervisor stop && c8ctl nano supervisor start`.',
    '    • Route over a VPN or overlay network (tunnel interfaces are exempt): point',
    '      the engine at its overlay address, e.g. NANO_REST_URL=http://engine.example.com:8080',
    '    • Or run in the SSH session (`c8ctl nano supervisor uninstall`) and pin a',
    '      tmux/SSH session so the fleet does not die on logout. Note: over SSH,',
    '      `supervisor start` auto-reparents back under launchd (same block) unless',
    '      you set C8CTL_NANO_NO_LAUNCHD=1 or start from a local Terminal.',
  ].join('\n');
}

export function checkSetupAbort(abortSignal, { jobType, jobKey, stage, logger } = {}) {
  if (!abortSignal || abortSignal.aborted !== true) return false;
  // The invariant that holds at EVERY stage is the same: we stop and DO NOT settle,
  // so the job is yielded for retry. What has already happened by this point is NOT
  // the same across stages, though — the earlier "no repo side effects / no transcript
  // husk" wording was inaccurate at `agent-instance` (an instance may have minted, then
  // discarded here) and especially at `repo-provisioning`/`relay-open` (the throwaway
  // clone + config + branch setup may already exist). Describe only what is TRUE for
  // this stage so operators investigating a cleaned-up but partially-provisioned run
  // are not misled (issue #222).
  const sideEffectNote = stage === 'prompt'
    ? 'stopping before any side effect (no transcript, no repo work, no settle)'
    : stage === 'agent-instance'
      ? 'any AgentInstance minted this run is discarded (no COMPLETED update); stopping without a settle'
      : stage === 'repo-provisioning' || stage === 'relay-open'
        ? 'any partially-provisioned throwaway workspace is removed best-effort on the way out (a failed removal is left for the age-gated reaper; the entry gate may have created none yet) and no transcript is completed; stopping without a settle'
        : 'stopping without a settle';
  logger?.warn?.(`[${jobType}] job ${jobKey} aborted during setup (${stage}) — lease loss/force-stop won the race; ${sideEffectNote} (the job is being yielded for retry).`);
  return true;
}
