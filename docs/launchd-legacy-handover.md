# Manual check: legacy-predecessor handover under launchd (macOS)

Linux runs this check automatically: `supervisor-legacy-handover.integration.test.mjs`
runs in the CI `systemd-it` job (issue #380). GitHub's macOS runners have no usable
per-user `gui/$UID` launchd domain, so on macOS you run the same scenarios by hand
before a release that changes the supervisor handover, stop or lock code.

Use a throwaway state home so your real fleet is not touched. Every step waits on a
state you can see (`launchctl print`, `supervisor status`, files). Never use a fixed
sleep.

```sh
export C8CTL_NANO_HOME="$(mktemp -d)/home"
LEGACY=1.82.4                      # the previous release
```

## 1. Bring up the previous release under launchd

```sh
c8ctl load plugin c8ctl-plugin-nano@$LEGACY   # managed install; npm -g would update a separate copy
c8ctl nano supervisor install
# The plist is io.nanobpm.c8ctl-nano.supervisor.<hash>.plist; pick the one for THIS state home.
LABEL=$(basename "$(grep -l "$C8CTL_NANO_HOME" ~/Library/LaunchAgents/io.nanobpm.c8ctl-nano.supervisor.*.plist)" .plist)
test -n "$LABEL" || echo "no LaunchAgent for $C8CTL_NANO_HOME"
# A throwaway profile in THIS state home (config.json lives under $C8CTL_NANO_HOME).
# The harness never runs: no process is deployed, so the worker only sits idle,
# which is all the handover needs. `true` exists on every macOS host.
c8ctl nano start                            # local engine for the worker to poll
c8ctl nano hire --name handover-check --rank senior --command true \
  --model none --capabilities handover-check
c8ctl nano hire --list                      # handover-check listed
c8ctl nano supervisor add handover-check
c8ctl nano supervisor status                # daemon version == $LEGACY, worker handover-check listed
launchctl print gui/$(id -u)/$LABEL | grep -E 'state|pid|runs'   # note pid and "runs"
```

## 2. Mixed-version upgrade, then stop

```sh
c8ctl load plugin c8ctl-plugin-nano@<candidate>   # the build under test
c8ctl nano supervisor upgrade
c8ctl nano supervisor status                # daemon version == candidate
launchctl print gui/$(id -u)/$LABEL         # same pid as step 1 (the anchor), "runs" unchanged
c8ctl nano supervisor stop
launchctl print gui/$(id -u)/$LABEL         # state = not running, "runs" unchanged (no respawn)
```

## 3. Stop durability across a crashed successor

Real workers acknowledge the watchdog retarget at once and `supervisor upgrade`
returns as soon as the predecessor retires, so hold the handover open with an
explicit acknowledgement gate: freeze the worker so it cannot ack.

```sh
# Reinstall $LEGACY and repeat step 1 (the profile from step 1 is reused;
# `hire` again only if you started with a fresh $C8CTL_NANO_HOME), then:
WPID=<worker pid>                             # PID column of `c8ctl nano supervisor status`
kill -STOP "$WPID"                            # the gate: no retarget ack until SIGCONT
c8ctl load plugin c8ctl-plugin-nano@<candidate>
c8ctl nano supervisor upgrade &               # asynchronous: it waits on the frozen worker
UP=$!
cat "$C8CTL_NANO_HOME/supervisor-service-anchor.json"   # wait until "children" lists TWO pids
c8ctl nano supervisor status                  # upgrade: adopting; note both daemon pids
c8ctl nano supervisor stop &                  # accepted by the successor
cat "$C8CTL_NANO_HOME/supervisor-stop-pending.json"
# Proceed only when the record matches THIS handover: predecessorPid = old daemon,
# successorPid = new daemon, clearFleet: true. Otherwise kill nothing and start over.
kill -9 <successor pid>                       # crash it before the predecessor retires
kill -CONT "$WPID"                            # release the gate
wait $UP
```

Expected: the legacy predecessor rolls back and performs the stop. The service
ends not running, launchd does not respawn it ("runs" unchanged), and
`fleet.json` has no workers.

## 4. Lock recovery after a crash

Leave a crashed holder's lock with a FRESH (future) mtime, so the age bound cannot
clean it up and only the legacy-mirror dead-owner recovery can. `$LEGACY` has no
`withPendingStopLock`, so create the lock with plain filesystem calls, exactly
as a holder that died after acquiring it would leave it:

```sh
node -e "const fs=require('fs');const p=process.env.C8CTL_NANO_HOME+'/supervisor-stop-pending.json.lock';fs.mkdirSync(require('path').dirname(p),{recursive:true});fs.writeFileSync(p,'999999.0.dead',{flag:'wx',mode:0o600});const t=new Date(Date.now()+3600e3);fs.utimesSync(p,t,t)"
```

Then run the gated handover of step 3 with the candidate (the mirror only runs
while the legacy predecessor is still adopting, so a plain step 2 — which retires
the predecessor before the stop — would not exercise it): freeze the worker, start
`supervisor upgrade &`, wait for two anchor children, and send `supervisor stop &`
DURING adoption. Verify `supervisor-stop-pending.json` matches this handover
(predecessorPid = old daemon, successorPid = new daemon), then release the gate with
`kill -CONT "$WPID"` WITHOUT killing the successor, and `wait $UP`. Expected: `supervisor stop` exits 0, the service
stops without a respawn, `supervisor-stop-pending.json.lock` is gone, and the daemon log contains
`legacy pending-stop mirror recovered a crashed holder's lock` (emitted only by
that recovery path).

## 5. No shutdown-signal loop

For each scenario above, check the daemon log (`supervisor logs` lists its path, `<logs>/supervisor/daemon.log`). You should see
at most a few `received SIG…` / `forwarded SIG…` / `deferring SIG…` lines per stop,
not a repeating stream. Clean up with `c8ctl nano supervisor uninstall`, `c8ctl nano stop`, then
`rm -rf "$(dirname "$C8CTL_NANO_HOME")"`.
