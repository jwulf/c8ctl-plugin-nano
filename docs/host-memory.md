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

## Host key (issue #726)

Workforce binds host memory samples to a **per-host key**: ingest refuses a batch without a valid
`x-host-key` (HTTP 401) and rejects any sample whose `host` is not the key's host. Keys are **issued
by an operator** on the Workforce side — the supervisor never claims one.

**Install a key**

1. On the Workforce host, issue the key for this worker host (the `host` name above):

   ```sh
   npm run host-key:issue -- <app db> <host>
   ```

2. On the worker host, write it to the key file and make it private:

   ```sh
   install -m 600 /dev/null ~/.local/share/c8ctl-nano/host-memory.key   # <stateHome>/host-memory.key
   printf '%s\n' '<key>' > ~/.local/share/c8ctl-nano/host-memory.key
   ```

3. Run `supervisor reload` (or restart the supervisor). The key file is also re-read on every tick,
   so a new key is picked up within one interval even without a reload.

**Rotate a key:** `npm run host-key:issue -- <app db> <host> --rotate` on the Workforce host, then
replace the key file content as above. Samples refused with the old key stay buffered and are resent
once the new key is loaded.

| Setting | Env | Meaning |
| --- | --- | --- |
| `keyFile` | `NANO_HOST_MEMORY_KEY_FILE` | Path of the key file (preferred). Default `<stateHome>/host-memory.key`. |
| `key` | — | Inline key in config.json (used only when no key file is configured). |

- The key is never logged, never sent in telemetry and never put in the environment: a key in an
  environment variable (`NANO_HOST_MEMORY_KEY`) is ignored with a warning, and the host-key variables
  are stripped from every worker's environment, so agent processes cannot inherit it.
- The supervisor warns (without printing the key) when the key file is readable by other users, and
  refuses a key file inside the agent runs directory (job workspaces readable by agents).
- **No key configured:** one log line says an operator must issue one; samples are buffered (bounded)
  but not sent, since they would certainly be refused.
- **HTTP 401** (key missing, wrong or revoked): a log line (at most once an hour) says an operator must
  issue or rotate the key. Samples stay in the bounded buffer; sending resumes as soon as a different
  key is loaded (or retries with the same key after an hour).

## Failure behaviour

- Samples are buffered (bounded to one day at the default cadence; oldest dropped) and sent in
  batches of up to 100. Samples older than the app's retention are dropped before sending.
- Network errors, 408/429 and 5xx back off exponentially (capped at 30 min) and resend the same
  samples; duplicates are ignored by the app.
- 401: see [Host key](#host-key-issue-726).
- 403/404/405/410 (secret not accepted, or an older Workforce without the route) log one line and
  pause sending for an hour — no retry storm.
- Other 4xx drop the batch. Nothing here can block, fail or slow a worker.
- Teardown and daemon handover (issue #725): the timer stops and one flush attempt is made, bounded
  to 3 s. That attempt ignores a transient backoff (network/5xx) but honours a refusal cooldown
  (401/403/404/405/410). Any samples still unsent are discarded with one log line giving the count
  (the data is display-only). During a daemon upgrade the old daemon stops sampling at handover and
  the successor starts with an empty buffer.

## Rollout and rollback

1. Deploy the Workforce side (nano-workforce #1824) first; confirm the host is enrolled and install
   its host key (see above).
2. On one worker host set `hostMemory.url` in config.json and run `supervisor reload` (issue #725:
   reload re-reads `hostMemory` and starts, restarts or stops the producer). The daemon log shows
   `host memory telemetry: sampling every 60s as host '<host>' (enabled on reload)`. An
   environment variable (`NANO_HOST_MEMORY_URL`, …) is read from the daemon's own environment, so a
   change there needs a supervisor restart instead.
3. Check Velocity → Capacity → Host memory, then roll out to the remaining hosts.

Rollback: remove the URL (or set `"enabled": false`) and run `supervisor reload`, or set
`NANO_HOST_MEMORY=off` and restart the supervisor. Nothing else
depends on it; buffered samples are discarded.
