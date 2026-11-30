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
npm install -g c8ctl-plugin-nano@$LEGACY    # or: c8ctl plugin install c8ctl-plugin-nano@$LEGACY
c8ctl nano supervisor install
LABEL=$(basename "$(ls -t ~/Library/LaunchAgents/*c8ctl-nano-supervisor*.plist | head -1)" .plist)
c8ctl nano supervisor add <hired-profile>
c8ctl nano supervisor status                # daemon version == $LEGACY, worker listed
launchctl print gui/$(id -u)/$LABEL | grep -E 'state|pid|runs'   # note pid and "runs"
```

## 2. Mixed-version upgrade, then stop

```sh
npm install -g c8ctl-plugin-nano@<candidate>   # the build under test
c8ctl nano supervisor upgrade
c8ctl nano supervisor status                # daemon version == candidate
launchctl print gui/$(id -u)/$LABEL         # same pid as step 1 (the anchor), "runs" unchanged
c8ctl nano supervisor stop
launchctl print gui/$(id -u)/$LABEL         # state = not running, "runs" unchanged (no respawn)
```

## 3. Stop durability across a crashed successor

Reinstall `$LEGACY` and repeat step 1. Then install the candidate and start
`c8ctl nano supervisor upgrade`. While `supervisor status` shows
`upgrade: adopting` (two daemon pids in `supervisor-service-anchor.json` `children`):

```sh
c8ctl nano supervisor stop &                # accepted by the successor
cat "$C8CTL_NANO_HOME/supervisor-stop-pending.json"   # successorPid = new daemon, clearFleet: true
kill -9 <successor pid>                     # crash it before the predecessor retires
```

Expected: the legacy predecessor rolls back and performs the stop. The service
ends not running, launchd does not respawn it ("runs" unchanged), and
`fleet.json` has no workers.

## 4. Lock recovery after a crash

With the service on `$LEGACY`, leave a crashed holder's lock and make it stale:

```sh
node --input-type=module -e "const m = await import('$(npm root -g)/c8ctl-plugin-nano/c8ctl-plugin.js'); m.withPendingStopLock(() => process.kill(process.pid, 'SIGKILL'))"
touch -t 200001010000 "$C8CTL_NANO_HOME/supervisor-stop-pending.json.lock"
```

Then run step 2 with the candidate. Expected: `supervisor stop` exits 0, the service
stops without a respawn, and `supervisor-stop-pending.json.lock` is gone.

## 5. No shutdown-signal loop

For each scenario above, check the daemon log (`supervisor logs` lists its path, `<logs>/supervisor/daemon.log`). You should see
at most a few `received SIG…` / `forwarded SIG…` / `deferring SIG…` lines per stop,
not a repeating stream. Clean up with `c8ctl nano supervisor uninstall`.
