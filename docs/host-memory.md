# Host memory telemetry (issue #720)

The supervisor daemon can report **simultaneous host memory measurements** to Workforce
(nano-workforce issue #1824, contract `hostMemory.v1`), which Velocity → Capacity shows per host.
It is advisory only: it changes no scheduling, enforcement or admission control.

## What is sampled

One sample per host per tick (default every 60 s; bounded to 30 s – 10 min), taken by the supervisor
daemon — never per command:

| Field | Linux | macOS |
| --- | --- | --- |
| `totalBytes` / `availableBytes` | `/proc/meminfo` `MemTotal` / `MemAvailable` | `os.totalmem()` / `vm_stat` free + inactive + speculative pages (purgeable overlaps the page lists, so it is not added) |
| `swapUsedBytes` | `SwapTotal − SwapFree` | `sysctl vm.swapusage` `used` |
| `swapIn/OutBytesPerSec` | `/proc/vmstat` `pswpin`/`pswpout` × `getconf PAGESIZE` | `vm_stat` `Swapins`/`Swapouts` × its page size |
| `pressure` / `pressureSource` | PSI `some avg10` (< 10 normal, < 40 warning, else critical), `linux-psi` | `kern.memorystatus_vm_pressure_level` 1/2/4, `macos-memory-pressure` |
| `workerTreeRssBytes`, `workerCount`, `missingWorkerCount` | one `ps` table per tick | same |

- **Unsupported is `null`, never 0.** A platform or kernel without a reading (no PSI, other OS, a
  failing probe) sends `null`. Swap rates are `null` on the first sample, when a counter went
  backwards (reboot/reset) or when no time elapsed; they are computed from the measured elapsed time.
- **Worker memory is a same-tick sum.** Every supervised worker (including a retiring old-code child
  during a roll) is a tree root; all trees are walked in the **same** `ps` table and a process
  reachable from two trees is counted once. Independent per-command peaks are never summed.
- **Partial coverage.** A worker whose pid vanished between the inventory and the `ps` read counts
  in `missingWorkerCount`. When `ps` itself fails, the RSS is `null` and coverage is unknown
  (`missingWorkerCount: null`).
- **Estimate.** RSS counts pages shared between processes (shared libraries, copy-on-write) once per
  process, so the sum overstates the unique memory of the trees.
- No commands, paths or pids are sent — only the contract fields.

## Configuration (off by default)

Nothing is sampled or sent until an ingest URL is configured explicitly:

```json
// <C8CTL_NANO_HOME>/config.json
{ "hostMemory": { "url": "https://workforce.example.com", "intervalMs": 60000, "host": "worker-1" } }
```

| Setting | Env (wins) | Meaning |
| --- | --- | --- |
| `url` | `NANO_HOST_MEMORY_URL` | The Workforce app origin (incl. a routing prefix); `/app/api/agentic/host-memory` is appended. `https` only (plain `http` only to `localhost`), no credentials in the URL. |
| `intervalMs` | `NANO_HOST_MEMORY_INTERVAL_MS` | Cadence, clamped to 30 s – 10 min. |
| `host` | `NANO_HOST_MEMORY_HOST` | The enrolled worker host name (default: the OS host name, as a token). |
| `enabled: false` | `NANO_HOST_MEMORY=off` | Disables it regardless of the URL. |

The request carries `x-hook-secret` = the agentic ingest secret the workers already hold
(`NANO_AGENTIC_SECRET`, else `NANO_PR_WEBHOOK_SECRET`, from the environment or `secrets.env`).
No operator credential is used. Redirects are never followed (the secret is not forwarded).

## Failure behaviour

- Samples are buffered (bounded to one day at the default cadence; oldest dropped) and sent in
  batches of up to 100. Samples older than the app's retention are dropped before sending.
- Network errors, 408/429 and 5xx back off exponentially (capped at 30 min) and resend the same
  samples; duplicates are ignored by the app.
- 401/403/404/405/410 (secret not accepted, or an older Workforce without the route) log one line and
  pause sending for an hour — no retry storm.
- Other 4xx drop the batch. Nothing here can block, fail or slow a worker; teardown stops the timer
  and makes one flush attempt bounded to 3 s. During a daemon upgrade the old daemon stops sampling
  at handover.

## Rollout and rollback

1. Deploy the Workforce side (nano-workforce #1824) first; confirm the host is enrolled.
2. On one worker host set `hostMemory.url` (or `NANO_HOST_MEMORY_URL`) and restart the supervisor
   (`supervisor reload` or the service). The daemon log shows
   `host memory telemetry: sampling every 60s as host '<host>'`.
3. Check Velocity → Capacity → Host memory, then roll out to the remaining hosts.

Rollback: remove the URL or set `NANO_HOST_MEMORY=off` and restart the supervisor. Nothing else
depends on it; buffered samples are discarded.
