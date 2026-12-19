# Protecting a fleet host from running out of memory

A host running a supervised worker fleet runs agent jobs whose memory use you cannot
predict: a Rust build can take several GB per `rustc`, and a runaway test can grow until the
host runs out. On Linux the kernel's OOM killer then picks a victim from the whole host,
which may be the engine, the gateway or an interactive operator session rather than the
runaway job. This guide layers protections so that a memory burst fails one job, which is
retried, and nothing else.

The layers, from most specific to least:

1. **Per-run limits** (this plugin, `memoryLimits`): each agent run gets its own cgroup, and
   the runs share a pool. When the pool runs out, the largest run is killed and its job
   fails, retryably.
2. **A fleet cap** on the supervisor's systemd unit: a backstop for anything the per-run
   limits do not cover (worker processes themselves, or per-run limits turned off).
3. **`OOMPolicy=continue`** on the supervisor unit, so that one OOM kill does not stop the
   whole fleet.
4. **OOM-score protection** for the services that must survive (engine, gateway, operator
   sessions), so that a host-wide OOM picks a job instead.
5. Optionally, **a concurrency limit** for known memory-heavy tools such as `cargo`.

Size the numbers for the host. The examples assume a 31 GB Linux host with no swap.

## 1. Per-run limits

Put this in the plugin's `config.json`
(`~/.local/share/c8ctl-nano/config.json`). Use `config.json` when you roll the change in with
`supervisor reload` (below): reload only picks up the `config.json` `memoryLimits` change. The
`NANO_MEMORY_*` environment variables (see "Agent memory limits" in the README) are inherited
from the supervisor daemon, so exporting them in a shell does nothing for a running fleet;
setting them means changing the supervisor unit/service environment and restarting the
supervisor, not just reloading it:

```json
"memoryLimits": { "mode": "cgroup", "reserve": "6G", "runCeiling": "12G" }
```

- `reserve` is what the runs together may never use. It must cover everything else on the
  host: the OS, the supervisor and workers, and, if the host also runs the engine, the
  workflow app or the gateway, those too (use about 8 GB there).
- `runCeiling` caps a single run. Set it above your largest legitimate job (a full Rust test
  build) and below the pool, so that one runaway cannot use the whole pool.
- If systemd scopes are unavailable, `cgroup` and `auto` both fall back to the sampling
  watchdog. Check the startup log line for the mode that is actually in effect.

Workers read this at startup. Roll them onto it without aborting jobs:

```bash
c8ctl nano supervisor reload     # start replacements, then drain the old workers
```

The reload surges before it drains: each replacement worker starts and takes new jobs while
the old worker finishes its in-flight jobs, and those jobs keep the limits (or lack of them)
they started with. During the roll the host can therefore run up to twice the usual number of
jobs, the old ones unlimited. On a host that is already short of memory, reload when the fleet
is quiet, or pause intake first, so the rollout has temporary headroom.

Each worker then logs a line like:

```text
memory limits: cgroup — pool 25.3 GB (reserve 6.0 GB), run ceiling 12.0 GB
```

Runs then live in scopes under `nano-agents.slice`, which you can inspect with
`systemctl --user status nano-agents.slice`.

## 2. Fleet cap on the supervisor unit

Find the supervisor unit with `systemctl --user list-units 'c8ctl-nano-supervisor-*'`, then
add a drop-in, for example
`~/.config/systemd/user/c8ctl-nano-supervisor-<id>.service.d/memory.conf`:

```ini
[Service]
MemoryHigh=24G
MemoryMax=26G
MemorySwapMax=0
OOMPolicy=continue
```

Apply it live, without restarting anything:

```bash
systemctl --user daemon-reload
systemctl --user show c8ctl-nano-supervisor-<id>.service -p MemoryHigh,MemoryMax,OOMPolicy
```

In `cgroup` mode the two budgets are independent: run scopes live under
`nano-agents.slice`, outside the supervisor unit, so the unit's `MemoryMax` does not count
them. Size the supervisor cap to fit inside `reserve`, after allowing for the OS and any other
services on the host (with the 6 GB reserve above, something like `MemoryHigh=2G`,
`MemoryMax=3G`). The larger example above only applies when runs stay inside the service,
i.e. in `watchdog` mode or with memory limits `off`.

Leave enough below `MemoryMax` for everything outside the unit. A cap set too close to the
host's RAM does not help: a runaway reaches the host-wide OOM before the cgroup's limit.
`MemoryHigh` throttles the workers (they get slow) before `MemoryMax` kills. Many `high`
events in the unit's `memory.events` mean the fleet is too large for the cap.

## 3. `OOMPolicy=continue`

The default `OOMPolicy` for a service is `stop`. When the kernel OOM-kills any process in the
unit, systemd stops the **whole** supervisor and every worker with it. `continue` (shown in
the drop-in above) keeps the other workers running, and the plugin retries the job that was
killed. Check this after every edit to the drop-in: it is easy to lose when rewriting the
file.

## 4. Protect the services that must survive

The kernel prefers processes with a higher `oom_score_adj`. A negative value needs root, and
it is inherited by children forked afterwards:

```bash
# engine, workflow app, gateway, operator session…
sudo sh -c 'echo -800 > /proc/<pid>/oom_score_adj'
```

For services under a system unit, set `OOMScoreAdjust=-800` in that unit to make it
permanent. Under the systemd **user** manager a negative value is refused, so re-apply it
after the process restarts (for example after deploying a new app version).

To also guarantee memory to an interactive session (say, an operator agent), give its
cgroup and **every ancestor** a `MemoryMin`. A child's protection only takes effect up to
what its parents also protect:

```bash
cat /proc/<pid>/cgroup                       # e.g. …/user-1000.slice/session-17.scope
sudo systemctl set-property --runtime user.slice MemoryMin=1G MemoryLow=2G
sudo systemctl set-property --runtime user-1000.slice MemoryMin=1G MemoryLow=2G
sudo systemctl set-property --runtime session-17.scope MemoryMin=1G MemoryLow=2G
```

`--runtime` settings last until reboot, or until the session scope ends.

## 5. Optional: limit concurrent heavy builds

Per-run limits kill the largest job once the pool is full. If several workers often build the
same large Rust workspace at once, it costs less to queue the builds than to kill one. A
small `cargo` wrapper placed ahead of `~/.cargo/bin` on the supervisor's `PATH` can take one
of N `flock` slots for `build`, `test`, `check`, `clippy`, `run`, `bench` and `nextest`, and
run the other subcommands immediately. Keep the lock files in a directory that the worker
sandbox can write, such as `~/.local/share/c8ctl-nano/agent-runs/`. Do not let the child
inherit the lock descriptor: a daemon the build starts (an `sccache` server, for example)
would hold the slot forever.

## Checking

```bash
systemctl --user show c8ctl-nano-supervisor-<id>.service -p MemoryHigh,MemoryMax,OOMPolicy
systemctl --user show nano-agents.slice -p MemoryMax,MemoryHigh
grep -h 'memory limits:' ~/.local/share/c8ctl-nano/logs/supervisor/worker-*.log | tail -3   # shows the expected mode
cat /sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/app.slice/c8ctl-nano-supervisor-<id>.service/memory.events
journalctl -k --since today | grep -i 'killed process'
```

On macOS there are no cgroups. `mode: auto` uses the watchdog, and the host-level layers
(2–4) do not apply.
