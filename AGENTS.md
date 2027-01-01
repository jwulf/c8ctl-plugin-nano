# AGENTS.md — c8ctl-plugin-nano

Implementation contract for coding agents working on this plugin.

## What this is

A [c8ctl](https://github.com/camunda/c8ctl) plugin that manages a local
[nanobpmn](https://github.com/jwulf/nano-bpm) cluster via a single `nano`
command (includes `start|status|stop|logs|restart|hire|work`).

## No internal infrastructure in public artefacts

Never put internal infrastructure details in issues, PRs, comments, commit
messages, code, tests or docs: host or machine names, network or VPN names and
providers, IP addresses, ports, tunnels, URLs of private instances, or account
names. Describe them by role ("the engine host", "a worker host", "a reverse
proxy in front of the engine"). Use `example.com` / `localhost` in samples.

## Plugin contract

- Entry point is **`c8ctl-plugin.js`** (plain ESM JavaScript). Node.js does not
  strip TypeScript types inside `node_modules`, so the **agent-edited monolith
  and the `*.mjs` sidecars stay raw JS** — do not convert them to TypeScript.
  The **one sanctioned exception** is the quarantined `supervisor/` module (see
  "Supervisor runtime (Effect)" below): it is authored in TypeScript and
  esbuild-bundled to a single committed `supervisor.dist.js` that the monolith
  loads via `await import()`. The build step and the `effect` dependency are
  confined to that module; everything else remains build-free raw JS.
- Required export: `commands` (an object keyed by command name).
- Optional export: `metadata` (drives `c8ctl help` text and examples).
- `package.json` `keywords` must include `c8ctl` and `c8ctl-plugin`.
- The command name is `nano`; do not rename it to a built-in (`list`, `get`,
  `create`, `deploy`, …) — built-ins always win.

## Module layout (the monolith is being split)

`c8ctl-plugin.js` grew to ~29k lines and nearly every change touched it, so
parallel agent branches conflicted constantly. It is being split into raw-JS
ES modules, one area at a time (still build-free `.mjs`; the TypeScript rule
above is unchanged). The target layout:

```
c8ctl-plugin.js   entry only: metadata, the command table, re-exports
lib/              shared leaves: config, paths, argument parsing, process helpers
commands/         one module per engine command (start, stop, status, update, processos, workforce, …)
work/             the `nano hire` / `nano work` harness, split by concern (spawn + capture helpers in work/capture/)
supervisor/js/    the supervisor daemon, client and service (raw JS; the TypeScript core stays in supervisor/src)
```

Rules (guarded by `module-structure.test.mjs`):

- **New code goes into a module, not into `c8ctl-plugin.js`.** The entry file
  has a line budget (`ENTRY_MAX_LINES`) that only goes down. A change that needs
  to add code to the monolith moves that code (or the area it belongs to) into a
  module instead; move PRs lower the budget by what they move.
- **No module imports `c8ctl-plugin.js`.** Dependencies point from the entry to
  modules, never back. Tests may import the entry.
- **No import cycles** between local modules.
- **`lib/` is the bottom layer:** a `lib/` module imports only other `lib/`
  modules (plus Node built-ins and npm packages).
- **Move PRs are moves only.** No behaviour change in the same PR, so review is
  `git diff --color-moved`. The entry keeps re-exporting every symbol it
  exported before, so existing tests and importers keep working; new tests
  import from the module directly.
- **Module-level state moves with its owner.** Importers cannot assign to an
  imported `let`; if tests or other modules need to replace a hook, the owning
  module exports a setter.
- **Publish directories, not files:** `package.json` `files` lists the module
  directories; `packaging.test.mjs` checks every module the entry reaches is
  published.

**How to move code:** use `scripts/split-entry.mjs` rather than cutting by hand.
`node scripts/split-entry.mjs deps <start:end> …` reports what a range of the
entry needs from the rest of it (it can move when that is empty, or lists only
code you move along with it), what the entry uses from it, and any `let` assigned
from outside. `node scripts/split-entry.mjs move <spec.json>` then moves the
ranges into new modules unchanged, adds `export` to the moved declarations,
generates every import, and makes the entry import and re-export what it needs.
It refuses a move that would leave a module depending on the entry, cut a
statement, or move a `let` that code left behind assigns. See the header of the
script for the spec format and the steps after a move.

## Host memory telemetry (issue #720, `supervisor/js/host-memory.mjs`, `docs/host-memory.md`)

The supervisor DAEMON (not workers) samples the host once per tick when `hostMemory.url` /
`NANO_HOST_MEMORY_URL` is set (off otherwise; `NANO_HOST_MEMORY=off` wins) and POSTs `hostMemory.v1`
batches (nano-workforce #1824 contract; fixture copy in `test-support/fixtures/host-memory-v1.json`) to
`/app/api/agentic/host-memory` with `x-hook-secret` = the agentic ingest secret. Worker RSS is one `ps`
table per tick, distinct pids across trees (`sumWorkerTrees`); unreadable metrics are `null`, never 0.
Bounded buffer + backoff; 401/403/404/405/410 pause an hour. Advisory: no admission/enforcement.
Per-host key (issue #726): `x-host-key` from `<stateHome>/host-memory.key` (`hostMemory.keyFile` /
`NANO_HOST_MEMORY_KEY_FILE`, else inline `hostMemory.key`; never an env value), re-read every tick and on
`reload`; no key → nothing sent; 401 → buffered until a different key loads. `stripHostKeyEnv` keeps it
out of worker envs; a key file inside the agent runs root is refused.
Tests: `supervisor/js/host-memory.test.mjs`.

## Job-type preference (issue #797, `supervisor/src/priority.ts`)

When several types have work, a round no longer hands the slot to whichever long-poll answered first: it
collects every batch that arrived (plus a `gatherWindowMs` window, default 50ms) and dispatches by the
configured tier order. An activated job that gets no slot has one owner and one rule (operator ruling, `supervisor/src/hand-back.ts`):
hand it back to the engine at once (`fail`, retries preserved: no retry used, no incident) and mark its type as waiting so aging applies.
That covers round losers, a stop during the gather window, and jobs that arrive after their poll ended (`onLateJobs`, REST pool and Falcon;
neither keeps a job). Never hold or renew a losing job. A failed hand-back is retried only within the lease left, then the lease expires.
config.json `jobTypePriority`:
`{ order: [["rebase","fix-ci"],["pr-review",…],["feature"],["*"],["analysis",…]], agingMs, gatherWindowMs }`
(patterns match the full type or its task segment, trailing `*` = prefix, bare `*` = unlisted types;
`false` or an empty order = first come, no aging). Aging lifts a type one tier per `agingMs` (default 2 min) while a
job of it waits for a slot, so low types are not starved; a type with no waiting work does not age. A type aged past
every preferred type is asked alone first (`overdue`, up to 1s; no answer ends its wait), so a slow answer cannot cost it the slot.
A type whose polls are always cut off before they answer (e.g. revoked Falcon credits) never shows waiting work, so once per `agingMs`
(at least 30s) without having been heard a round gathers up to 1s (`unheard`); that round still dispatches by the order. A tick
does the probe or the longer gather, never both (issue #800): when both are due the gather runs (it asks the overdue types too), so these waits
hold a free slot for at most 1s plus the normal gather window. The longer gather counts from the start of polling (a later first
batch gets only the normal window), gives a rank tie to the overdue types (a round after an empty probe does not), and no answer ends a
type's wait only if no late job of it arrived meanwhile (`mark`/`noAnswer`) and a small lease did not cap the gather below the
probe's 1s or end it early (then the type is owed a probe, `probeOwed`, kept per type until it is asked that long or gives a job).
Polls outlive their round (issue #822, `supervisor/src/open-polls.ts`): a request still unanswered when the round ends stays open, detached,
at most one per type, and the next round that asks for the type takes it over. A detached poll never holds a job (it is handed back in the same step) and ends
after its request; drain, a closed admission gate, a type no longer served and shutdown stop it (REST: the pool passes a late answer to `onLateJobs`; Falcon: the credit is revoked).
A type whose last answer took longer than 1s is not probed. Once overdue it is asked AHEAD of the free slot, at varying intervals (5s, down to 1s per slot missed), and a tick that
finds such a poll about to answer runs the longer gather. Each early answer costs a hand-back, so do not shorten the intervals lightly.
Measured on a real engine with `scripts/bench-open-polls.mjs` (issue #846; 1, 4 and 8 one-slot workers, constant work, one run of 180s each, a new engine per
run): 5-6 hand-backs per slot and minute (5 with one worker, 6 with eight), about 10 with a type that needs 1.2s to answer, whatever the number of workers; no
retry is lost. Doubling both intervals (they only matter for such a slow type) saved 6-10%, in one of six runs 21%, so they stay.
These clocks start after the admission check, which runs once for the first polls of a round.
Elapsed time here and every tracker time is monotonic (`supervisor/src/monotonic.ts`), never the wall clock. The gather window is
capped at a third of the initial lock.
A round ends when a type it does not poll gets a free slot (`pollSetChanged`). Capability checks are unchanged. The order is logged at start and every multi-type choice
logs `job-type preference: chose X (tier n) over Y (tier m)`. Tests: `supervisor/test/priority.test.ts`,
`supervisor/test/open-polls.test.ts` (simulated hours), `supervisor-late-jobs.test.mjs` (both real clients).

## Cluster TLS (`nano tls`, `--cluster-tls`, issue #426)

`nano tls init|issue|status` wraps the bundled server's `cluster-tls init|issue`
(`buildClusterTlsArgs`/`tlsCommand`), storing material 0600/0700 under
`getClusterTlsDir()` (`<stateHome>/cluster-tls`, or config `clusterTlsDir` from
`tls init --dir`): `ca/ca.pem`, `nodes/<node>/<node>.pem` (local node i =
`node-<i>`). Re-issue stages into a temp dir and swaps on success (the server
never overwrites). `resolveClusterTls` picks the multi-node mode (flag > exported
`NANOBPMN_CLUSTER_TLS` > exported cert vars > plugin files for every node >
`auto`) and returns a per-node env patch (`applyEnvPatch`) plus the
`NANOBPMN_NODES` scheme (`https` in files mode). The mode is recorded in the state
file and `nano status` prints it with cert expiry (`clusterTlsStatusLines`).
Tests: `cluster-tls.test.mjs`.

## Multi-host cluster node (issue #790, `lib/cluster-topology.mjs`, `commands/multi-host.mjs`)

`nano start --node-id <i> --nodes <url>,<url>,...` runs ONE node whose peers are on other hosts.
`resolveTopology` parses the flags strictly and compares them with `<stateHome>/cluster-topology.json`
(kept apart from `cluster.json`, which `stop` clears); a plain start uses the stored one, a conflict is
refused, a damaged file is an error. `prepareMultiHost` makes every check without side effects (existing
data, listen address, API token, secret, TLS files), and `checkReplacement` adds the binary (`--version` must run), console profile,
remote-auth (`checkReplacementAuth`: `[security]` TOML settings are unverifiable, so only the running node's `authDigest` proves them) and
port checks (`checkBindable` with `heldBindings`, the ports the running node gives back); `restartCluster` and
`start --force` run both BEFORE stopping anything. Never echo a `--nodes` entry in an error (it can hold credentials). Never generate a cluster secret here (`refuseGeneratedSecret`) and never touch
data that has no stored topology. State carries `multiHost: { nodeId, nodes, listen }` and `nodes` holds only
the local node, so its id is not its array index. `status` probes peers directly (`probePeers`): the engine's
`/v2/topology` reports dead peers as healthy. Only `clean --topology` removes the file.
Tests: `multi-host.test.mjs` (stub server lifecycle), `multi-host-e2e.test.mjs` (real server, three state homes;
skips without a binary, set `NANO_E2E_BINARY`; required in the "Multi-host cluster" CI job).

## Failover proxy (`nano proxy`, issue #791, `commands/proxy-core.mjs`)

One loopback proxy per client machine in front of an RF>1 cluster. `proxy-core.mjs` is the server,
`proxy.mjs` the command and the `nano status` lines, `proxy-service.mjs` the LaunchAgent / systemd user
service (one per port, reusing the builders of `supervisor/js/service.mjs`). Invariants:

- **No replay.** The upstream connection (and TLS handshake) is completed before any request byte is written;
  only a failure before that tries another node. Never hand a request to an agent or client that retries.
- A node's answer (4xx, backpressure 503, even to a probe) says nothing about its health. Exception: a probe answered
  502/504 failed, because that is all a reverse proxy in front of a dead node shows.
- Routing is sticky: only a down node loses the traffic, a returning one never takes it back. Going down
  destroys every connection to that node.
- Never log request data, headers or node response bodies.

Tests: `commands/proxy-core.test.mjs`, `commands/proxy.test.mjs`, `commands/proxy.integration.test.mjs`
(real RF=3 cluster, node killed under a Falcon worker; needs `NANOBPMN_BINARY`, else skipped), and
`commands/proxy-service.integration.test.mjs` (issue #799: install and uninstall through the real `c8ctl` CLI and the real
launchd / `systemd --user`; opt-in `NANO_LAUNCHD_IT=1` / `NANO_SYSTEMD_IT=1`, required in the CI jobs
`process-sweep-macos` and `systemd-it`; uses its own throwaway label only).

## Runtime APIs

At runtime c8ctl injects `globalThis.c8ctl`. This plugin uses
`globalThis.c8ctl.getLogger()` (output-mode aware) for all output — always go
through the local `getLogger()` helper, which falls back to `console` when run
outside c8ctl. The `work` command additionally uses
`globalThis.c8ctl.createClient()` to obtain the bundled `@camunda8/orchestration-cluster-api`
SDK client (job workers) — do **not** add the SDK as a dependency or use raw
`fetch`; the client comes from the host runtime.

## CLI agent workers (`hire` / `work`)

- `hire` persists an agent profile (name, rank, command, model, capabilities,
  optional `sandbox`/`image`, and an optional static harness `env` map) to
  `config.json`; `work` registers one job worker per token in the
  rank×capability matrix.
- Each job runs the profile `command` one-shot with the job serialized to
  **stdin** (never interpolated into argv — the trust boundary). The reserved
  **task envelope** (`io.nanobpm.agentTask`, headers=defaults ← variables=overrides,
  coerced/normalized to schema v1) rides in the payload as `task`; the result is
  written back under `io.nanobpm.agentResult`. These envelope field names are a
  **frozen contract** (the nano-ide element-template pack targets them) — extend,
  don't rename.
- Sandboxes: `none` runs on the host; `docker`/`podman` run each job in a
  throwaway `--rm` container labelled `nano.managed=1`/`nano.worker`/`nano.jobKey`/
  `nano.run`, log-capped, force-removed on timeout. Cleanup is **label-scoped**
  (never `system prune`), age-gated, and skips in-flight run ids. Secrets are
  resolved by **name** (pluggable resolver; `host` only) and forwarded as
  `-e NAME` so values never hit argv/`docker inspect`.
- **Decision workers (`protocol: decide`, `decide.mjs`).** A `decide` role answers
  each job with one `<command> <args> --model <model> --decide -` run (`runDecideJob`):
  the task prompt is nano-coder's decision JSON (plus our `stateVariables`), the
  state is `decisionState` → `stateVariables` → the document's state → all non-plumbing
  variables, and the answers land in ONE variable (`decisionVariable`, default
  `decision`). No workspace/git/AgentInstance/nudge/empty-job guard. Exit 1 is
  retryable; exit 2 and a non-JSON prompt fail with retries 0. Host only (a container
  sandbox is refused at hire and work). Under `--auto`, tasks with the property
  `io.nanobpm.agentTask.protocol=decide` go only to decide workers, which take nothing
  else (`scanAgentTaskLeaves(..., {protocol})`, threaded through `resolveAutoJobTypes`
  and the supervisor reconcile `scan`). Tests: `decide.test.mjs` (stub harness).
- Harness **env** (non-secret startup config, e.g. permission toggles): a static
  `env` map on the profile (`hire --env NAME=VALUE`, repeatable), extended/
  overridden at work time (`work --env`). Applied on host + container; per-job
  `setup.env` layers on top, and reserved `AGENT_*` + resolved secrets always win
  (user env can't shadow them). Secret values go through `secretRefs`, not `--env`.
- **Provider timeout from the idle budget (issue #305).** Every harness spawn
  (host + container) gets `NANO_CODER_PROVIDER_TIMEOUT_SECS = floor(idleMs/1000/2)`
  (`deriveProviderTimeoutSecs`, from the job's effective idle timeout; unset when
  there is no idle kill or the budget is < 2s), layered UNDER the profile/setup env
  so an operator override wins. `nano work` warns at startup when a profile env
  sets it >= the idle budget (`providerTimeoutWarning`). Invariant (tested in
  `provider-timeout.test.mjs`): the derived value is always strictly below the idle kill.
- Git provisioning (host, `sandbox=none` + `repository.url`): clone into a
  throwaway `<state>/agent-runs/run-*` workspace → checkout/create the branch →
  run the harness with that workspace as `cwd` → push the branch (`branch.push`)
  → reconcile the **agent-opened** PR (`task.allowPr`, via `gh pr list --head`).
  The repo token is delivered via `GIT_ASKPASS` (env) and **redacted** from all
  logs/results — never in argv or the remote URL. When no `GITHUB_TOKEN` is
  exported the token comes from a cached `gh auth token` read (issue #293): the
  cache is a record `{ token, fingerprint, scopes, since, lastCheck }` with a
  TTL (`NANO_GH_TOKEN_TTL_MS`, default 5m), re-read off the job path by a
  worker-lifetime timer (`startGhAuthTokenRefresh`) that DEFERS a tick while a
  job is active, so a `gh auth login` / `refresh` while the fleet runs is adopted
  once the worker is next idle and the following tick runs — bounded by the
  in-flight job's remaining duration plus up to one interval, never a stale
  process-lifetime memo. That defer is itself BOUNDED
  (`NANO_GH_TOKEN_MAX_DEFER_MS`, default 4 intervals): under sustained
  back-to-back load a worker is never idle at a tick, so once a PRIMED cache is
  stale beyond the bound the timer re-reads DESPITE an active job (still async,
  never `spawnSync`, so it can't stall the job), capping staleness at a few
  intervals instead of the worker's whole busy lifetime (an UNSET cache is never
  primed mid-job). A clone/push that fails with an auth/OAuth-scope error
  (`isGitAuthFailure`) forces one re-read and retries once before failing. That
  re-read is **non-destructive** — it does NOT null the cache first, so a
  transiently-failing re-read can't erase a still-valid (possibly newer, from a
  `reload-credentials` swap) cached credential; the retry fires only when the
  re-read yields a token DIFFERENT from the one that failed. The token's
  **fingerprint + scopes** (never the value) are logged at
  startup and on change, ride the activity marker (`ghAuthTokenInfo()`) into a
  `supervisor status` **GH AUTH** column, and `supervisor reload-credentials`
  (SIGUSR1) requests an immediate async forced re-read fleet-wide without
  draining in-flight jobs — it does NOT null the cache first but swaps it
  atomically when the new token lands, so a worker keeps serving the still-valid
  old token (and a job started right after the command may still get it) until
  the re-read settles. A push
  failure is **non-fatal**
  and sets `pushFailed` (the authoritative "work is stranded / workspace
  preserved" flag) so the worker still completes the job and the process model
  drives the merge; a clone/checkout failure sheds (retryable `ProvisionError`).
  When work is stranded the run **workspace is PRESERVED** for recovery (holding
  the `strandedCommits` list — only usable while the clone's objects exist).
  `pushError` accompanies only an **attempted-and-rejected** push; a
  branch-mismatch or incomplete-scan finalize **refuses to push** and sets
  `pushFailed` (+`branchMismatch`/`scanError`) *without* `pushError`. `scanError`
  marks a **best-effort/partial** `strandedCommits` list (a remote-reachability
  scan that could not complete). Otherwise workspaces are reaped like containers
  (age-gated, in-flight skipped) and deleted per-job unless `--keep-runs`.
  Container-side cloning
  (strong isolation) is a later increment; container jobs don't clone yet.
- **Merged PR, deleted head branch (issue #835, `work/merged-pr-noop.mjs`).** When the clone fails because the requested
  branch is not on the remote and the job (`fix-ci`, `rebase`, `pr-review`) names a PR (`prUrl`, or `repo` + `prNumber`), the
  worker reads the PR with `gh`. Only a confirmed `MERGED` PR whose head is that branch of the cloned repository (`err.clonedUrl`: the github.com repository of the https URL in the failing clone's own git trace (an unlinked file, since the URL can hold a credential), so after `insteadOf` rewrites, never the requested one nor one looked up afterwards; null for SSH and plain http, which keeps the failure) completes the job, with no agent run
  (the AgentInstance is minted only after provisioning, so none is left `INITIALIZING`):
  `{ status: null, prGone: "merged", summary, question: null, dependsOn: null, pushed: false }`. `status` stays null: the
  nano-workforce loops then re-read the PR and end as merged, while an unknown token is an invalid review round there.
  Everything else (open, closed, unreadable, no PR, timeout, auth) fails as before. Setup failures before the mint settle through
  `failBeforeMint`, which first looks (read-only) for a finished AgentInstance (#250): its zero-retry incident wins.
  A rejected no-op completion never spends a retry on throttling or an unknown outcome (`settleMergedPrNoop`): 429 hands the job back, retries unchanged; no status, 408 or 5xx sends nothing more.
  Tests: `work/merged-pr-noop.test.mjs`, `disk-gate-wiring.test.mjs` (real worker).
- **Adopting a rebase left off the work branch (issue #673, `work/adopt-rebase.mjs`).** When the harness
  rebased on a scratch branch / detached HEAD and checked the work branch back out, `finalizeGit` moves the
  work branch to the stray tip (`adoptRebasedStray`) only when it is unambiguous: exactly one stray tip, no
  rebase/merge in progress, the tip contains `origin/<base>` while the old work branch does not, and every
  work-branch commit is in the tip by patch-id (`git cherry`). It then pushes with `--force-with-lease` against
  the old `origin/<branch>` when needed (never for a base branch) and records `adoptedStray`. Anything else keeps the refuse-and-preserve
  path. Host jobs also get a "Stay on your work branch" prompt note (`withWorkBranchNote`).
  Tests: `work/adopt-rebase.test.mjs`.
- **Superseded commits (issue #805, `work/superseded-commits.mjs`).** A stray that was part of the work branch's own
  reflog history (or a detached-HEAD step of a rebase of that branch) is superseded, not stranded, when HEAD ended on the
  work branch and its tip is a commit the reflog shows this run WROTE (`wasWrittenHere`; a reset or fast-forward to fetched history is not): `finalizeGit` pushes and lists it in `supersededCommits`. If
  `origin/<branch>` holds a replaced tip, the push uses `--force-with-lease` on that tip, only when every commit it removes
  was there at clone time, was written by this run or is carried by patch-id (never another author's commit that was only fetched or visited by a reset), and never for a base branch. After the push the commits go to `<stateHome>/superseded-commits/<runId>.bundle`
  (host only, never pushed: an amend may have removed a secret; pruned after 7 days by `pruneSupersededBundles`, at worker startup, on every `--reap-interval` and before a new bundle; self-contained except for base-branch history); with no bundle the workspace is kept.
  A failed scan leaves them strays. A branch with nothing new (hard reset) is refused with `branchMismatch.dropped`.
  Tests: `work/superseded-commits.test.mjs`, `disk-gate-wiring.test.mjs` (the worker's prune).
- **nwf stop gate (issue #778, `work/stop-gate.mjs` + `work/stop-gate-hook.mjs`).** When the envelope carries
  `io.nanobpm.agentTask.stopGate` (`{ enabled, maxAttempts, tailLines, tailBytes, jobTypes, command? }`, normalized as
  `envelope.stopGate`) and the job type's task segment (`senior:feature` → `feature`) is in `jobTypes`, a HOST job with a
  provisioned workspace gets a `Stop` hook in `<workspace>/.claude/settings.local.json` (git-excluded via
  `.git/info/exclude`, never installed when that file is tracked, restored/removed before finalization). Both files are
  touched only through `work/confined-file.mjs` (no symlinked directory is ever followed). The hook (copied 0444 into
  `<res-*>/stop-gate/`) runs `scripts/check.sh` / `.nwf/check.sh`, else `stopGate.command`, else nothing: pass → exit 0;
  fail → exit 2 with the last `tailLines`/`tailBytes` of output; `maxAttempts` failures → exit 0 + `exhausted`; infra error
  (not runnable, timeout, killed) → exit 0 + `friction` (126/127 from an existing repo script is reported as a command
  inside it not being runnable, with the first `not found` output line). The hook runs in the harness sandbox and cannot write outside the
  workspace, so the attempt state lives in the WORKER (`work/stop-gate-state.mjs`), reached over a per-job socket in the
  short job TMPDIR; the hook blocks only when the worker answered "block", so lost state never blocks. A hook that cannot read its copied script or config cannot reach that socket, so
  the hook's shell command also records its exit code as the target of the symlink `.git/nano-stop-gate-status` (never opened, so a planted link or FIFO is harmless); `cleanup()` reads it and turns any code but 0/2 into
  `stopGate: error` + `friction` (issue #784). Every result of an
  installed gate gets `stopGate`/`stopGateAttempts` (every check started, passes included; `maxAttempts` counts failures
  only) (+`stopGateSummary` when exhausted), merged at settlement, after the empty-job guard judged the agent's own
  variables. Project hooks need a trusted repo (`--acp`/`--yolo` trust it).
  Tests: `work/stop-gate.test.mjs`, `work/confined-file.test.mjs`.
- **Per-run ownership marker (issue #549, `work/run-ownership.mjs`).** `finalizeGit` adds `runOwnership`
  to the git result (forwarded in `io.nanobpm.agentResult`): `{ version, runId, branch, startSha, headSha,
  runCommits, scanError, pushed, branchCreatedByPush, headOwned, ownsBranch }`. `runCommits` is the work
  branch `--not startSha --remotes`, scanned before the supervisor's push, so commits of a pre-existing
  branch the agent fetched are excluded; `branchCreatedByPush` is the server's `[new branch]` line for
  the supervisor's own push. `ownsBranch` (all branch commits are run commits, head included, branch
  created by this push) fails closed, e.g. when the agent pushed the branch itself.
  Tests: `work/run-ownership.test.mjs`.
- **Per-job TMPDIR (issue #336).** Every HOST job's harness gets
  `TMPDIR`/`TMP`/`TEMP` (`jobTmpEnv`) pointing at a private dir inside its run dir
  (`jobTmpDirFor`: `<clone>/.git/nano-tmp` — inside the sandbox-writable workspace
  but never in the worktree — else `<cwd>/.nano-tmp`, else `<res-*>/tmp`), layered
  under profile/setup env (operator override wins) and deleted when the job is reaped
  (even when the run dir is preserved for recovery). Containers keep their own `/tmp`.
  A per-job TMPDIR longer than `JOB_TMP_MAX_PATH` (measured in bytes) is
  exposed via a short `nj-<hex>` symlink (`boundJobTmpPath`) so AF_UNIX socket binds fit:
  under `<os.tmpdir()>`, falling back to `/tmp` (non-Windows) when that base is itself too
  long; if no candidate alias fits in bytes it fails open and keeps the long path. The
  alias is removed in the job finally.
- **Disk admission (issue #801, `work/disk-admission.mjs`).** A job needs `free >= floor + outstanding reservations +
  expected size` on the agent-runs disk (container: the engine data root); `os.tmpdir()` on another disk needs its floor.
  Floor: `--min-free-mb` > `NANO_MIN_FREE_MB` > `defaultDiskFloorBytes` (the server's disk-pressure reserve,
  `serverDiskReserveBytes`, plus a margin; keep it above that); `0` = off. Expected size: config.json `jobDiskReserveMb` /
  `NANO_JOB_DISK_RESERVE_MB` (env wins), default 10 GiB or 10% of a small disk (a configured size is never capped); decide workers reserve nothing. One file per
  running job in `<stateHome>/disk-reservations` (`NANO_DISK_RESERVATIONS_DIR` to share across state homes), usage refreshed
  by `du` each minute (container: plus the writable layer, `container inspect --size` against the launch's daemon; only dirs on the reserved filesystem count); a file whose worker is dead (pid + start token) is removed. `createDiskGate` runs in `admitPoll` and shares the
  registry's quiesce latch with the secret preflight (`holdLeasing`: open only when neither holds it), re-checks every 30s and
  sets `blocked: { kind: 'disk' }` on the activity marker. `reserve()` after a claim is the backstop, on the disk of the daemon THIS launch uses (setup env and secrets merged; a remote daemon is not checked): check and reserve under
  one host lock, a shed uses no retry. Everything fails open. `test-support/hermetic-service.mjs` sets the floor to 0, so tests do not
  depend on the machine's disk. Tests: `work/disk-admission.test.mjs`, `disk-gate-wiring.test.mjs`.
- **Result file inside the sandbox (issue #335, `work/agent-result-path.mjs`).** nano-coder >= 1.30
  confines writes to the job workspace, so a host job's `$AGENT_RESULT_FILE` is
  `<clone>/.git/nano-result/result.json` (outside the worktree; `<cwd>/.nano-result/` for a
  repo-less run dir; the `res-*` dir only without a cwd). It is copied into the `res-*` dir
  (`collectAgentResultFile`) before finalization reaps the workspace. The ACP path logs the
  `nano-coder: sandbox <mode>` line from the harness stderr as `[acp] harness sandbox: …`.
- **Test concurrency (issue #681, `lib/test-concurrency.mjs`).** Every HOST job's harness gets
  `TEST_CONCURRENCY` (default 2; config.json `testConcurrency` or `NANO_TEST_CONCURRENCY`, env wins,
  `off`/`0` disables), layered under profile/setup env so an operator override wins. Tests:
  `lib/test-concurrency.test.mjs`.
- **Engine isolation (issue #444, `lib/engine-isolation.mjs`).** Every HOST job (and decide run) gets
  `CAMUNDA_BASE_URL`/`CAMUNDA_REST_ADDRESS`/`ZEEBE_REST_ADDRESS`/`CAMUNDA_CLUSTER_URL`/`NANO_REST_URL`/`NANO_BASE_URL` pointed at a disposable
  engine (config.json `agentEngine.url` / `NANO_AGENT_ENGINE_URL`, e.g. a `nano start --in-memory` on another port)
  or, by default, at a closed loopback address, and engine credential vars (incl. `NANO_REST_TOKEN`/`NANOBPM_API_TOKEN`) blanked, so integration tests can't
  deploy into the host's production engine. Layered under profile/setup env (a job meant to reach an engine sets
  it explicitly). Opt out with `agentEngine: "host"` or `NANO_AGENT_ENGINE=host` (env wins). Tests:
  `lib/engine-isolation.test.mjs`.
  **Connection guard (issue #749, `lib/engine-guard-preload.mjs`):** the same patch sets `NANO_ENGINE_GUARD`
  (`{ports}`: 8080, every port in the worker's engine address vars, `agentEngine.blockPorts` /
  `NANO_AGENT_ENGINE_BLOCK_PORTS`; the disposable engine's port exempt) and `withEngineGuardNodeOptions` adds a
  `--import` preload to the harness `NODE_OPTIONS`, so every Node process of the job (c8ctl, test runners) gets
  ECONNREFUSED connecting to those ports on any local address (loopback, unspecified, interface addresses, the
  hostname), even with an explicit `--baseUrl`. A job meant to reach the host engine blanks `NANO_ENGINE_GUARD`.
  Tests: `lib/engine-guard.test.mjs` (real c8ctl e2e).
  **Sandbox-readable guard files (issue #779, `lib/engine-guard-assets.mjs`):** agents may be denied the plugin
  directory (it sits beside c8ctl connection profiles), so `applyEngineGuard` copies the preload, its policy import and
  `engine-netguard.py` to `<stateHome>/engine-guard/<content-hash>/` (files 0444, dir 0555, the hash keeps them in step
  with the installed version) and points `NODE_OPTIONS`/the netguard line there. The gh/git shim copies in `<res-*>/bin`
  are 0444 too. Before the harness (and decide runs) `preflightNodeOptions` runs `node -e 0` with only the TRUSTED installed preload URL (`--import=<preloadUrl>`, never parsed from the job's `NODE_OPTIONS`) (job-controlled `--import`/`--require` entries never run on the host; spawned without a shell unless wrapped) under the
  same kernel guard; a failure, or a copy that cannot be made, fails the job with a worker-configuration error and the
  agent is not run — the guard is never dropped. Tests: `lib/engine-guard-assets.test.mjs`.
  **Kernel guard for non-Node clients (issue #765, `lib/engine-netguard.mjs` + `.py`):** on Linux 6.7+ (Landlock
  TCP rules) with `python3` (absolute path cached by the probe), the host harness line (and decide runs) is wrapped so `engine-netguard.py` applies a
  Landlock policy refusing TCP connect to the `NANO_ENGINE_GUARD` ports (on EVERY address, remote too; shared ports 80/443 are never kernel-blocked, `SHARED_PORTS`) and execs it;
  every descendant (curl, Java, Go) inherits it. It sits inside the memory scope wrapper. Fail-open with one warning
  when unsupported (the preload still guards Node); `NANO_ENGINE_NETGUARD=off` disables it. Tests:
  `lib/engine-netguard.test.mjs`.
- **Supervisor secret files denied at launch (issue #745, `lib/supervisor-secret-files.mjs`, `work/read-confinement.mjs`,
  `docs/supervisor-secret-files.md`).** Every HOST job (and decide run) gets the live `supervisorSecretFiles()` list in
  `NANO_CODER_SANDBOX_DENY_READ`, applied last (`withLaunchDenyRead`) so no env layer can drop it. Never claim confinement from the
  harness name alone: `assessReadConfinement` checks the version (>= 1.74.0), that the executable is native (not a wrapper script), the arguments (`parseNanoCoderArgs`), sandbox mode and `read_confine`, and any doubt keeps
  the warning. The checks run unsandboxed in the worker, so job env (`jobEnv`) must never choose a file they run or read.
  Tests: `work/read-confinement.test.mjs`, `read-confinement.integration.test.mjs` (real nano-coder; "Read confinement" CI job).
- **Agent memory isolation (issue #717, `lib/agent-memory.mjs`).** Every HOST job (and decide run) gets
  `NANO_CODER_MEMORY_DIR=<stateHome>/agent-memory/memory` (created owner-only, 0700), so fleet jobs never recall or
  write the operator's interactive memory store. Isolation needs a nano-coder release that reads this variable
  (nanobpm/nano-coder#609); older versions ignore it and keep using the operator store. `NANO_CODER_CONFIG` is not
  touched. Layered under profile/setup env (an explicit value there wins). Opt out with config.json
  `agentMemory: "shared"` or `NANO_AGENT_MEMORY=shared` (env wins). Fail-open. Tests: `lib/agent-memory.test.mjs`.
- **Per-job build environment (issue #413, `build-env.mjs`).** Host jobs get env from the
  data table `BUILD_ENV_TOOLCHAINS` (`resolveBuildEnvConfig` merges config.json `buildEnv` +
  `NANO_BUILD_*`): class-1 per-run output under `jobBuildDirFor` (beside the TMPDIR), class-2
  shared cache paths (LRU-capped by the async, non-overlapping `sweepSharedCaches` on the reap interval, evicting whole package units per `unitDepth`, never single files inside one; files used since
  the oldest live job — `liveJobsSince` markers under `<state>/build-env/live` — are never
  evicted), class-3 daemons disabled by env or per-run (sccache on `<job TMPDIR>/sccache.sock`, only on hosts with `/proc` — disabled on macOS/Windows,
  stopped by `releaseJobBuildEnv` BEFORE the TMPDIR is removed, on every exit path). Layered
  under profile/setup env. Tests: `build-env.test.mjs`.
- **JS dependencies before the first turn (issue #507, `js-deps.mjs`, `docs/js-deps.md`).** By DEFAULT
  nothing runs on the host: `ensureJsDeps` returns `source: 'sandbox'` rows whose `command`
  (`sandboxInstallCommand`: `env -u <credentials> … --ignore-scripts`) `withJsDepsNote` appends to the
  prompt, so the agent installs inside its sandbox. Only with the host opt-in (`jsDeps.host`,
  `NANO_JS_DEPS_HOST=on`) does the worker, for a HOST job with a provisioned workspace, install locked deps in the root (and `jsDeps.dirs` /
  `NANO_JS_DEPS_DIRS`) when a lockfile exists and `node_modules` does not: `npm ci` / `pnpm|yarn
  install --frozen-lockfile`, always `--ignore-scripts` unless the HOST opts in (`jsDeps.scripts`,
  `NANO_JS_DEPS_SCRIPTS=on`; a repo can never opt in — the install runs outside the sandbox).
  Duration is logged; a hit in `<stateHome>/js-deps/<hash>` (lockfile+package.json+manager) is
  copied instead. With scripts off, a repo `.npmrc` setting a code-running key (`git`, `script-shell`, `node-options`, …) skips the install (`repoNpmrcRisk`). Fail-open; skipped on Windows (.cmd launchers need a shell). `NANO_JS_DEPS=off` disables. Biome's `BIOME_HOME`/`BIOME_LOG_PATH` are
  build-env per-run dirs (never `~/.biome`). Tests: `js-deps.test.mjs`.
- **Host c8ctl state isolation (issue #431, `c8ctl-isolation.mjs`).** Every HOST job's
  harness gets a private, empty `C8CTL_DATA_DIR` (`<res-*>/c8ctl-data`, reaped with the
  result dir) via `lockedEnv`, so profile/setup env cannot point it back at the host; the
  worker keeps its real dir. The host dir (`hostC8ctlDataDir`) `profiles.json`/`plugins.json`/
  `session.json` are fingerprinted before the job and re-checked in `releaseJobBuildEnv`
  (every exit path): any change is logged loudly naming job + repo; a DELETED file is
  restored from the snapshot, a modified one only reported (may be a legit concurrent
  operator change). `C8CTL_NANO_HOME` is deliberately NOT redirected (agents may need to
  inspect the fleet; a redirect would also orphan fence/state paths). Tests:
  `c8ctl-isolation.test.mjs`.
- **`gh` broker (issue #433, `gh-broker.mjs` + `gh-broker-shim.mjs`).** The job sandbox
  can't read `~/.config/gh` (nano-coder read confinement — keep it), so every HOST job
  with a GitHub repo gets a credential-less `gh` shim at `<res-*>/bin/gh`, prepended to
  `PATH` via `lockedEnv` (all runners: nano-coder, copilot, claude, goose). The shim sends
  argv + stdin + cwd over a per-job unix socket (`<job TMPDIR>/ghb.sock`, the short aliased
  TMPDIR every sandbox may already use) to the WORKER, which runs the real `gh` with the
  host credentials, streaming stdout/stderr/exit back. Policy (issue #449): **pass-through —
  the broker isolates the credential, it does not restrict what agents do.** Every built-in gh
  command and every `gh api` method/path runs; `evaluateGhPolicy` (pure, table-tested) denies only
  credential exfiltration (`auth token`, `auth status -t/--show-token`, `auth login/logout/refresh/
  setup-git/switch`), host code execution (`extension`/`ext`, `alias` and any non-built-in command
  i.e. an alias/extension invocation, `copilot`, `codespace`, `browse`, `--web`/`--editor`), host
  configuration (`config set`), host filesystem I/O (`pr checkout`/`co`, `repo clone`, release/run
  downloads, `release upload`, `--attach*`, host `@file`/`--input`/`--body-file`/`-F` paths and
  file positionals — the shim inlines sandbox files as stdin), caller `-q/--jq` and `-t/--template`
  (gh's evaluators can read the credentialed env), and foreign hosts (`--hostname`, `GH_HOST`, a
  host-qualified `-R`, `gh api` URLs) — every deny names the reason and says "credential isolation".
  Since issue #510 it also denies commands that create **lasting credentials or reach secrets**
  (`ssh-key`/`gpg-key`/`repo deploy-key` add|delete, `secret`/`variable` set|delete, and `gh api`
  writes — any method but GET/HEAD, after `normalizeApiPath` — to `/user/*`, `/authorizations`,
  `/applications/*`, `repos/*/keys`, Actions/Dependabot/Codespaces/environment secrets+variables,
  repo/org hooks, collaborators/invitations, org members; GraphQL mutations by name,
  `DENIED_GRAPHQL_MUTATIONS`, incl. a `--input -` body) with "the operator must do this".
  The real `gh` runs from a neutral cwd (`BROKER_EXEC_CWD`) with `brokerExecEnv` (`GH_HOST` pinned
  to github.com, prompts off, git config neutralized); the agent's repo reaches it as `GH_REPO`
  (the shim's `GH_REPO`, else the cwd's github.com `origin`), and a selector-less `gh pr <x>` /
  `pr create` gets the agent's branch. No other agent env passes through. Each call is audit-logged (`[gh-broker] job K (eik E) ALLOW|DENY …`). `git push` brokering is
  issue #438 / PR #440 (same deny-list approach, per #449).
  **Workforce rules (issue #777).** Two agent rules are enforced here, not only in prompts. (1) `attributeGhCall`
  (`gh-broker-attribution.mjs`) puts the hidden `<!-- nano-agent -->` line first (so an unclosed fence cannot swallow it), unless a prose line already carries it, to every
  comment the broker posts: `pr|issue|discussion comment`, `pr review`, `issue|pr close|reopen -c`, `gh api` POSTs to
  `…/comments`, `…/replies`, `pulls/N/reviews` and its `/events`, and the GraphQL `addComment` / `addPullRequestReview*` /
  `submitPullRequestReview` / `addDiscussionComment` mutations (text in argv, stdin, JSON, a literal or a variable).
  `gh api` edits (PATCH/PUT) are not marked: they may target a human's comment. (2) `appOwnedDenial` refuses
  `gh pr ready` and every reviewer change (`pr edit --add-reviewer/--remove-reviewer`, `pr create --reviewer`, writes to
  `requested_reviewers`, and the GraphQL equivalents), because the nano-workforce app does both; these denials say
  "workforce rule", not "credential isolation". `gh-broker.mjs` may import only that module: both are copied beside the
  shims (`installBrokerModules`). Tests: `gh-broker-attribution.test.mjs`.
- **Credential isolation (issue #470, `gh-broker.mjs`).** While the broker is on (`NANO_GH_BROKER`
  not `off`) EVERY host harness — not only jobs whose broker started — has `GITHUB_TOKEN`/`GH_TOKEN`/
  `GITHUB_PAT`/`GH_PAT`/enterprise variants and the `authRef` name stripped, plus any variable whose
  VALUE carries one of those credentials (`scrubCredentialEnv`; values gathered by `credentialValuesFor`
  from the worker env, resolved secrets, the repo token and `secrets.env`). A spawn-time sentinel
  (`credentialSentinel`) refuses to start the harness if a value still leaks. `supervisor status` prints
  `Credential isolation: effective|NOT effective` (`credentialIsolationStatus`). Containers are out of
  scope (no broker there). Tests: `credential-isolation.test.mjs`.
- **`git push` broker (issue #438, `gh-broker.mjs` + `git-broker-shim.mjs`).** A `git` shim
  in the same `<res-*>/bin` execs the REAL git (path resolved at install, never recursing)
  for every subcommand except `push`, which goes over the same socket (`kind: 'git-push'`)
  to `evaluatePushPolicy` (pure, table-tested in `git-push-broker.test.mjs`). Since issue #449 it is
  **pass-through**: the brokered push behaves EXACTLY like the agent's own `git push` — the agent's
  argv runs UNCHANGED with the real git in the job worktree, so git resolves the remote
  (`gitPushRemoteOf` = `%(push:remotename)`), refspecs, `push.default`, `-u`, leases, `--dry-run`/`-n`,
  `--porcelain` and the tracking refs. Never reimplement any of that in the broker. The complete
  deny-list is `PUSH_DENY_DOCS` (README and this file carry it verbatim between the markers; a test
  checks both and that every entry is enforced):

<!-- push-deny-list:begin -->
- `--receive-pack` / `--exec` (and their abbreviations): they run a program
- `--signed`: it would run a host signing program from repository config
- `--recurse-submodules` other than `=no`: it would push other repositories
- `-c` overrides other than `advice.*`/`color.*`/`user.*`/`i18n.*`/`core.quotePath` (they are not forwarded; use `git config`), and always of `core.sshCommand`, `credential.*`, `*.helper` or `url.*.insteadOf`/`pushInsteadOf`
- git global options before `push` other than `-C`/`-c` (e.g. `--git-dir`)
- a destination URL, or a remote with any push URL, that is not one github.com repository
- a remote name that is not configured
- a cwd outside the job workspace's own top level (nested checkouts / other worktrees)
- any push when the task sets `branch.push=false`
- more than 64 refspecs in one push
- repository config with a `url.*.insteadOf`/`pushInsteadOf` rule equal to a URL the broker pins
- a configured remote named like the destination URL
- a destination remote with `remote.<name>.vcs` (remote helper) or `remote.<name>.receivepack` set
- repository config that sets a client certificate or key (`http.sslCert`, `http.sslKey` or their type/password settings)
- a forced update (`--force`, `--force-with-lease`, `+refspec`, `--mirror`) or deletion of a protected/base branch (the job's base, `branch.base`, `repository.baseRef`, `main`, `master`); force-pushing the job's own work branch is allowed; `--no-verify` and a `remote.<name>.mirror` destination are refused because they would bypass the host pre-push guard that checks git's resolved ref updates
<!-- push-deny-list:end -->

  The allowed push runs on the host via `brokeredAgentPush` → `runPushAsync(pushWithAuthRecovery)`
  — the SAME generator `finalizeGit` drives with `runPushSync` (one push implementation;
  only two `credArgs(), 'push'` sites, both in it) — with `brokerPushEnv` pinning hooks/
  sshCommand/TLS off. Only the connection is pinned: every raw url/pushurl of the destination
  (`remoteRawUrls`) is rewritten by `url.<target>.insteadOf`/`pushInsteadOf` (the longest possible
  match) to the validated repo URL with a per-push nonce username, at which `brokerPushUrlConfig` pins
  proxy/curloptResolve/CA/extraHeader/client-cert. The request cwd must be the provisioned workspace's own top level and every push URL of the destination remote must be one github.com repo. The push env also pins `push.recurseSubmodules=no`, `push.gpgSign=false`, `core.gitProxy=none`, only the push URL's transport (`protocol.allow=never` + that scheme), and the HOST-approved proxy (also `remote.<name>.proxy`); an SSH-provisioned job (no token) pushes over SSH through a connection gate (`core.sshCommand` → `sshPushGateAllows`: only `git@github.com` receive-pack of the validated repo), the SSH counterpart of the HTTPS credential scope, so a remote URL changed after validation cannot reach another repo. Over HTTPS the token comes ONLY from a broker credential helper scoped to the validated repo (issue #472, `brokerCredentialConfig`/`brokerCredentialAllows`: `credential.helper=` cleared, `credential.https://github.com/OWNER/REPO.git.helper`, `credential.useHttpPath=true`; answers only protocol https + host github.com + that path) carried in `GIT_CONFIG_*` (so `credArgs(env)` adds no `-c credential.helper=` that would clear it); the askpass refuses every prompt. Never gate on the URL username: git 2.56 strips it before send-pack. `git-push-broker-http.test.mjs` pushes for real against an authenticated local smart-HTTP server (CI: git 2.43 and 2.5x). A timeout/abort kills the push's whole process group (SIGTERM→SIGKILL). `NANO_GIT_PUSH_BROKER=off` disables it. No host credential helper ever
  enters the sandbox.
  **Supported git versions (issue #630).** `git-version-matrix.test.mjs` runs each command line with the
  real git and through the shim and compares them by `GIT_TRACE` (and a listener for `git://`, which git speaks in-process): the shim never starts a network transport
  itself. It also checks the option tables against `git push|fetch --help-all` and runs the local-only bypass
  in a Landlock sandbox. The `git-version-matrix` CI job runs it and the other broker suites on git 2.43.7,
  2.51.3, 2.54.1 and 2.56.1, built from pinned tarballs by `scripts/build-git.sh`. When a git release adds an
  option, add it to `FETCH_KNOWN_LONG`/`FETCH_VALUE_OPTS`/`GIT_VALUE_OPTS` (or the push tables); an option
  `gitDestinationIsLocal` does not know is never local.
  **Partial-clone publishing end to end (issue #719).** `partial-clone-push-e2e.test.mjs` runs the real worker on
  `blob:none` clones against local HTTPS and SSH servers (`test-support/git-servers.mjs`, throwaway credentials) through
  the broker and through finalization: hydration, token recovery, a symlinked object store, and agent-planted
  `.git/config`. It is in the `git-version-matrix` job. Credentialed host git in the workspace also needs
  `work/workspace-git-guard.mjs`: `routePins` keeps the agent's proxy and TLS settings out of finalization, and
  `guardWorkspaceGit` wraps the WIP-checkpoint runner (no repository program runs, and no filter or diff driver of any config scope: a host driver's command can name a workspace file; `GIT_WORK_TREE` is pinned to the workspace, so `core.worktree` cannot make it read other directories; remote commands
  are refused once a fetch or push URL of `origin` (each list has its own baseline, `readOrigin`), the object store, refs or reflogs lead elsewhere; a fetch never writes FETCH_HEAD or enters a submodule, and the pack programs are fixed by option, since `remote.origin.uploadpack`/`receivepack` beat the pins). Checkpoint commands that contact no remote get no variable that holds the token (wrapped or encoded ones included; a config entry in the environment is removed alone, so the other settings still apply; only `readOrigin` keeps `insteadOf` entries), and all but pure lookups run with a throwaway `GIT_DIR` (`work/private-git-dir.mjs`, issue #840)
  and a copy of the few inert settings in force in the workspace (replayed at the end of `GIT_CONFIG_PARAMETERS`, above all other config, since a host `includeIf` does not match the private directory and what it overrides would come back; agent-written metadata is read with a size limit, and beyond it the checkpoint is refused), so a filter driver or submodule the agent adds while git starts has no effect: never add a setting that names a program to `INERT_KEYS`, and give `git add` its own `GIT_INDEX_FILE`. `hostGitHttp` always returns a CA file and directory to pin, so a repository's CA never stays in force. `NANO_ASKPASS_HOST` (`askpassHost`) limits the token to the repository's https host (github.com for an SSH clone of github.com); without it the askpass answers nothing, so every other SSH, plain http or local-path job never sends its token.
  Tests: `work/workspace-git-guard.test.mjs`.
  When the broker is active on a non-`allowPr` job, `GITHUB_TOKEN`/`GH_TOKEN`/enterprise
  variants and the resolved `authRef` secret are stripped from the harness env
  (`brokerTokenStripNames`); `NANO_GH_BROKER_KEEP_TOKEN=1` (default off) keeps them for
  harnesses that need the token for model auth (e.g. the github-copilot provider).
  `NANO_GH_BROKER=off` disables it; not on Windows or containers.  **Shim-side conveniences (issue #443):** `shimPrepare` (pure) runs in the sandbox before the request is sent: `-q/--jq` and `-t/--template` (not the `-t` title of `pr|issue create|edit`) are stripped and applied LOCALLY to the brokered stdout (`applyShimFilter`: sandbox `jq -r`, or the `renderGoTemplate` subset), `api -F k=@path` is read in the sandbox and sent as `-f k=<contents>`, a missing `-R` on `issue`/`pr`/`run` is inferred from the cwd's git remote (`cwdGitRepo`, still scope-checked), and `gh auth …` (except `auth status`, which reaches the broker) is answered locally; the command path is resolved (`-R` hoisted) before any shim rewrite, and `release create -F`, `secret|variable set -f/--env-file` files are inlined like `--body-file`. The broker policy is unchanged and still denies the raw forms. `withGhBrokerNote` appends a "gh through the broker" note to the job prompt when the broker is active. Tests: `gh-broker.test.mjs`.
- **GitHub usage of brokered calls (issue #553, `work/gh-usage.mjs`).** For every ALLOWED gh call the
  broker calls its `usage` hook (`startGhBroker({ usage })`, fire-and-forget; gh-broker.mjs imports
  nothing for it) and the worker-wide `createGhUsageReporter` records `{ts, host, worker, jobType, jobKey,
  repo, command, pool, exitCode, rateLimited, durationMs, cost?}` — the nwf wire contract
  `githubUsage.agentCalls`. `command` is a normalised class (`ghCommandClass`: only `[a-z-]` words, never
  args), `pool` a guess (`api rest` → core, else graphql), `rateLimited` from stderr. `cost` is a `gh api
  rate_limit` `used` delta, sampled only for calls with no other brokered call in flight. One `[gh-usage]`
  debug line per call; batches (200 records / 60s) POST to `<agentic origin>/app/api/agentic/github-usage`
  (the discovered hub's URL incl. its routing prefix, or an explicit agentic URL; `NANO_GH_USAGE_URL` overrides, `x-hook-secret` = the secure-mode agentic secret; the buffer is drained, bounded, at worker exit), with exponential
  backoff and a bounded buffer that drops (and counts) the oldest. The auth lookup is bounded (3s, fails open) and `stop({ deadlineMs })` aborts the in-flight lookup/POST via an AbortSignal at the shutdown deadline, logging the records it drops. `NANO_GH_USAGE=off` disables shipping, even with `NANO_GH_USAGE_URL` set.
  Tests: `work/gh-usage.test.mjs`.
- **Secret masking (issue #509, `lib/secret-mask.mjs`).** Every sink that leaves the worker or
  outlives the job is masked with one function (`createSecretMasker`): the transcript relay
  (`relayTap` chunks via `maskChunk`), the durable AgentInstance transcript (`maskDeep` of each ACP
  update), captured harness stdout/stderr (`maskAgentResult`), the job outcome/fail envelope
  (`maskSettleJob`, which adds `secretRedactions: { kind: n }` when anything was masked), the
  supervisor/worker log ring (`createLogRing`, process masker) and WIP checkpoints (skip on the
  masker's known values incl. encoded forms). Detectors: known values (resolved secretRefs, repo/gh
  token, secret-named worker env: engine password, agentic secret, LLM keys) with base64/base64url/
  URL-encoded forms; token shapes (GitHub, AWS, Slack, Stripe, `sk-`, JWT, PEM); secret-named keys
  (`token`, `password`, `Authorization`, `user:pass@`, `*_KEY`; only literal values with >= 2
  character classes, never `${…}` refs or code). Output is `[redacted:<kind>]`. Tests:
  `secret-mask.test.mjs` (per sink + false positives).
- **Pre-push secret scan (issue #439, `work/push-secret-scan.mjs`).** `pushWithAuthRecovery` (so both
  the brokered agent push and finalizeGit's safety-net push) runs `prePushCheck` before any credentialed
  git: `scanPushForSecrets` scans every commit reachable from HEAD/local branches and not from a
  remote-tracking ref (`git log -p`, commit messages + ADDED lines only, credential-free,
  `GIT_NO_LAZY_FETCH`) for the job's secret values (the job masker's known values + the repo token) and
  `SECRET_CONTENT_PATTERNS`, and refuses the push naming the commit and match kind (never the value).
  In a partial clone the blobs the walk needs are first listed (`rev-list --missing=print`) and fetched in batches as `hydrate` steps, which `pushWithAuthRecovery` runs as credentialed fetches (issue #715) — including the pre-image blobs of paths a walked commit changes against an excluded boundary parent; nothing (a failed fetch or a refused audit) is cached across steps or retries; the scan itself stays lazy-fetch-free and a `git log` failure names git's stderr. Every fetch of explicit blob ids pins `fetch.negotiationAlgorithm=noop` (`NO_HAVES_CONFIG`, issue #803): with `have` lines a server using reachability bitmaps
  omits blobs it thinks the clone has ("did not send all necessary objects"). If hydration still fails, one unfiltered `--refetch` of the base and the push's destination branches (`pushDestRefs`: refspecs, `remote.<r>.push`, `push.default`; a ref the remote lacks is dropped alone) runs (`--refmap=`: no tracking ref moves), then the scan
  is retried once; the full git error is in the worker log and the refusal. An incomplete scan fails closed. `NANO_PUSH_SECRET_SCAN=off` disables it. Tests: `push-secret-scan.test.mjs`, `push-scan-hydration.test.mjs`.
- **Partial clones + `git fetch` broker (issue #505, `lib/partial-clone.mjs`).** A blob-filtered
  (`repository.filter`) workspace is hydrated on the host before the harness starts: `origin/<base>`
  is fetched when the single-branch clone lacks it, and every missing blob of HEAD, `origin/<base>`
  and their merge base is downloaded in batched `git fetch origin <oid>…` calls
  (`hydratePartialClone`, a generator driven sync by provisioning and async by the broker), so the
  sandboxed agent's rebase/merge/`git diff origin/<base>...HEAD` never lazy-fetch. The git shim also
  brokers `git fetch` (`kind: 'git-fetch'`, `evaluateFetchPolicy`, pure): pass-through like push, denying
  only `--upload-pack`/`-u`, `--all`/`--multiple`, `--stdin`, submodule recursion, URL destinations and
  remotes whose URLs are not one github.com repo. The host fetch refuses repository `fetch.bundleURI` and writes `FETCH_HEAD` into a private
  git dir (`lib/fetch-head-isolation.mjs`, `commondir` → the workspace store), published by exclusive
  create + rename so an agent-planted `.git/FETCH_HEAD` symlink is replaced, never written through. It runs through the SAME credential/URL-pinning path
  as the brokered push (`brokeredAgentPush` with `verb: 'fetch'`; `remote.<n>.uploadpack` is refused)
  and re-hydrates afterwards (`brokeredFetchAndHydrate`). `git pull` is not brokered (git runs its
  internal fetch from the exec path, bypassing the shim). Tests: `partial-clone.test.mjs`,
  `git-fetch-broker.test.mjs`.
- **Harness process groups at worker exit (issue #393, `work/liveness.mjs`).** Every detached harness
  spawn (pipe + ACP capture) is registered with `trackProcessGroup` until its whole group is gone;
  the worker's `onExit` (including the "exiting now" path of a stuck force abort) and a
  `process.on('exit')` hook call `killAllProcessGroupsSync`, which SIGKILLs every remaining group so
  no descendant outlives the worker. Tests: `work/process-groups.test.mjs`, and
  `work/pty-teardown.integration.test.mjs` (issue #637: real worker, real node-pty harness, both exits of a
  stuck force abort with the hang injected, and a SIGTERM during the exit sweep, whose handlers stay installed
  until the sweep is done; opt-in with `NANO_PTY_IT=1`, run by CI on Linux and macOS). On macOS `loadPtyModule` sets the
  execute bit node-pty's `spawn-helper` is published without; if it can't, PTY roles fall back to a pipe.
- **Yield on a force stop (issue #814, `yieldJobs` in `work/worker-lifecycle.mjs`).** SIGTERM/SIGINT hands every
  in-flight job back (`settle.fail`, retries preserved) in parallel and waits for the answers, at most
  `WORKER_YIELD_TIMEOUT_MS` (5s, below `STOP_GRACE_MS`). At the deadline only that request is cancelled; the process is
  not force-exited then, because a recovery checkpoint may still be running. Only a stuck runtime interrupt or a
  repeated signal forces the exit, and `createWorkerStopLifecycle` arms that backstop after the yields and `onExit` (orphan
  sweep), never before. `settle.*` returns promises, never Effects.
  Tests: `work/force-stop-yield.test.mjs`.
- **First-token deadline (issue #155, `work/first-token-deadline.mjs`).** `spawnCaptureAcp` arms a
  deadline at spawn (`NANO_FIRST_TOKEN_TIMEOUT_MS`, default 10 min, `0`/`off` disables, option
  `firstTokenTimeoutMs` wins); the first real `session/update` (or a resolved prompt) disarms it.
  On expiry the tree is killed and the run fails `timedOut`+`idle`+`firstTokenTimeout` (retryable),
  independent of idle-liveness deferrals. Pipe/PTY runners are exempt (one-shot CLIs print only at
  the end). Tests: `first-token-deadline.test.mjs`.
- **Engine auth rejected (issue #502, `work/engine-health.mjs`).** A structured 401/403 on activation
  (`engineAuthStatus`: `status`/`statusCode`/`response.status` on the error or its `cause`, never a
  message regex) moves `engineHealth` to `auth-rejected` after `authFailures` (3) consecutive rejections
  or `authAfterMs` (60s) (`NANO_ENGINE_AUTH_REJECTED_FAILURES|_MS`, profile `engine.authRejected*`), with
  one transition log line and one on recovery. `supervisor status` shows STATE `auth-rejected`, an
  `ENGINE AUTH` column (`ok` / `REJECTED 401 since HH:MMZ`), `engineAuth` in JSON and the fix hint.
  While rejected the worker fingerprints (hashes only) the c8ctl `profiles.json`/`session.json`; on a
  change it drains so the supervisor restarts it with the new credential. Tests:
  `engine-auth-rejected.test.mjs`.
- **Graceful cancel + job process sweep (issue #560, `work/job-sweep.mjs`).** `killTree` sends
  SIGTERM to the harness group, then SIGKILL after `NANO_KILL_GRACE_MS` (default 10000). Host
  harnesses get `NANO_JOB_RUN`/`NANO_JOB_OWNER` (`jobRunEnv`, via `lockedEnv`); the job finally runs
  `sweepJobProcesses` (exact tag, or cwd inside the run workspace; never the worker or its untagged
  descendants) BEFORE the workspace goes, logs it and sets `result.processSweep` →
  `io.nanobpm.agentResult.leakedProcesses`. Worker startup runs `sweepStaleJobProcesses` (dead owner,
  or a deleted `run-*` cwd). Linux `/proc`, macOS `ps eww` + `lsof`, no-op on Windows. Tests:
  `job-sweep.test.mjs` (CI runs it on macOS too).
- **Per-run memory limits (issue #565, `lib/memory-limits.mjs`).** All agent runs share a pool
  (`total − reserve`, config `memoryLimits.reserve` / `NANO_MEMORY_RESERVE`, default `15%`); any run
  may grow into what is free, but none past `runCeiling` (`NANO_MEMORY_RUN_CEILING`, default `60%` of
  the pool). Mode (`memoryLimits.mode` / `NANO_MEMORY_LIMITS`: `auto|cgroup|watchdog|off`, default `off` — enforcement is opt-in): on Linux
  `auto` probes a systemd user scope once; when it works each host run starts as
  `systemd-run --user --scope --slice=nano-agents.slice -p MemoryMax=<ceiling> -p MemorySwapMax=0`
  (the slice gets `MemoryMax=<pool> MemorySwapMax=0`, the scope `memory.oom.group=1`). Otherwise
  (macOS, no delegation) a ~1s watchdog sums each run's tree (descendants by PPID plus the process
  group) across every worker via `<stateHome>/memory/runs/*.json`, kills a run over its ceiling, and
  the largest run when the pool is over budget. Registry entries carry the pid's start token (epoch seconds from the numeric `ps -o etime`, timezone-independent); a reused pid is discarded, never signalled, and run membership persists across reparenting. In cgroup mode the scope is resolved by its exact unit (`ControlGroup`), the pool monitor kills the largest scope via `cgroup.kill`, and `memory.events` is watched so an OOM is never lost to `--collect`. Run membership also includes the run's session (Linux `ps sid`), so a grandchild that left the group and was reparented before any sample is still enforced; macOS `ps` has no session id, so there an orphan (child of pid 1) is attributed by its `NANO_JOB_RUN` tag (`ps -E`) plus a cwd inside the run workspace (`tagOrphans`, `orphanBelongsTo`; the registry entry carries `tag`/`roots`/`seq`, issue #678), to one run only, the last one tracked (`seq`, not the one-second start token); runs that share a tag split the process table (`accountRuns`): what one of them holds is never counted or killed with another, also below an adopted orphan; an orphan a sample could not read (`orphanMayBelongTo`) is not attributed but keeps the registry entry of any run it may belong to; `memory.oom.group=1` is armed in-scope by the wrapper's own `sh` BEFORE the harness starts (`OOM_GROUP_ARM`) and a failed write is reported (stderr + worker log), never swallowed (issue #639). Decide runs are limited too; a container exit 137 (not a timeout) is the OOM failure; supervisor services keep `NANO_MEMORY_*`. Containers get `--memory/--memory-swap=<ceiling>`. An
  OOM kill fails the job retryably with `out-of-memory: run used X GB, limit Y`. Optional:
  `admissionFree` (`NANO_MEMORY_ADMISSION_FREE`) sheds new jobs while the pool is short;
  `nodeHeap` (`NANO_MEMORY_NODE_HEAP`, size or `auto`) adds `--max-old-space-size` to the harness
  `NODE_OPTIONS`. Never `RLIMIT_AS`. Tests: `memory-limits.test.mjs`, `lib/memory-orphans.test.mjs`;
  `memory-scope-oom.integration.test.mjs` (real scope, kernel OOM; opt-in `NANO_SYSTEMD_IT=1`, required in the CI
  `systemd-it` job; runs in its own throwaway slice, never in `nano-agents.slice`);
  `memory-orphans.integration.test.mjs` (real macOS; opt-in `NANO_MACOS_MEMORY_IT=1`, run by the macOS CI job).
- **Engine reachability (issue #543, `work/engine-health.mjs`).** Every raw `activate` outcome
  feeds `createEngineHealth`: N consecutive failures (`NANO_ENGINE_UNREACHABLE_FAILURES` / profile
  `engine.unreachableFailures`, default 5) or failures with no successful poll for
  `NANO_ENGINE_UNREACHABLE_MS` / `engine.unreachableAfterMs` (default 180000) flip the worker to
  `engine-unreachable`; the next success (activation OR discovery) flips it back, resets the failure streak and cancels a running recovery hook; the time threshold counts from the first failure of the current streak, and the hook runs only once N consecutive probes failed with no success between. Readers (`coerceEngineHealth`) accept old and new payload shapes. A worker that is merely idle is never flagged.
  Each transition logs ONE line, rides the activity marker (`engineHealth`), `supervisor status`
  (STATE `engine-unreachable`, ENGINE `host (unreachable)`, plus a `⚠` line also shown by `nano status`)
  and the agentic presence capability (`engineHealth`, re-registered on transition). While down the
  per-type `activation error` lines collapse to one per 30s. Optional recovery hook
  (`--on-engine-unreachable <cmd>` > `NANO_ENGINE_UNREACHABLE_HOOK` > profile `engine.unreachableHook`)
  runs via the shell once per transition into unreachable, rate-limited
  (`engine.unreachableHookIntervalMs`, default 5 min). Tests: `engine-health.test.mjs`.
- **Falcon job transport (issue #548, `work/falcon-engine.mjs`).** The supervisor's engine port
  has a Falcon (WebSocket push) implementation beside REST: one `camunda.openJobStream()` per
  worker, a `withLease: true` subscription per type, and each race `activate` GRANTS that type's
  batch of credits and REVOKES them when it ends (win, timeout or interruption), so credits exist
  only while the scheduler asks for that type. A job pushed to a losing call is buffered for the
  next round (dropped once its initial lock nearly lapsed). `complete`/`fail` go through the
  pushed job (SDK socket + 429/503 → REST + outcome-unknown rules, never an automatic failJob);
  `extendLock` and jobs from an earlier stream use REST with their lease token. Mode:
  `--transport` > profile `transport` > `NANO_WORKER_TRANSPORT` > `CAMUNDA_WORKER_TRANSPORT` >
  `auto` (Falcon when the host SDK has `openJobStream` and the engine offers Falcon with leases,
  else REST; `falcon` fails instead). The transport in use is logged, rides the activity marker
  (`transport`) and the `supervisor status` ENGINE cell (`host [falcon]`). Drain revokes every
  credit. A job the engine pushed just before it saw a revoke has no credit left, and the SDK drops it
  (`falcon.stream.overBudget`): `reportUncredited` wraps the subscription's private `onPush` (no public report exists yet:
  https://github.com/camunda/orchestration-cluster-api-js/issues/1187) and passes such a leased job to `onLateJobs`. For it to
  arrive, a stream or subscription whose credits were taken back less than `revokeGraceMs` (1s) ago is closed only after
  that time (issue #846). What is taken back is counted from grants and arrived jobs (`unmet`), not from the subscription's
  `credits`: a job that crossed an earlier revoke uses up a later grant's credit there. Real-engine cases: the `falcon:` tests of `activation-pool-broker-e2e.test.mjs`. Falcon is the default on Nano (issue #636): the minimum c8ctl is `4.8.0-alpha.118`
  (`MIN_C8CTL_FOR_FALCON`, mirrored in package.json `c8ctl.minVersion`), the first whose bundled
  SDK detects leased activation on Nano (`nano.falconPath`); an older c8ctl falls back to REST naming
  that version — also when `openJobStream` exists but `leaseSupported` is false (alpha.104–117,
  `leaseUnsupportedReason`, issue #696), instead of blaming the engine.
  Tests: `falcon-engine.test.mjs` (the race runs against both transports).
- **Secret preflight (issue #467, `secret-preflight.mjs`).** A host, non-decide worker
  checks GITHUB_TOKEN (resolver, then a forced async `gh auth token`) BEFORE its activation
  loop starts; while it (or a secret a job reported missing) is unresolvable the registry is
  quiesced (no activateJobs), the activity marker carries `blocked: { reason, sinceMs }`, and
  `supervisor status` shows STATE `blocked` + the reason (also `nano status`). It re-checks on
  a backoff (5s → 120s) and resumes without a restart; a drain keeps the gate shut.
  `NANO_SECRET_PREFLIGHT=off` disables it. Required up front: GITHUB_TOKEN, or the comma list in `NANO_SECRET_PREFLIGHT_REQUIRE` (empty = only secrets a job reported missing; invalid names such as the blank-`authRef` sentinel are never watched). The supervisor's `admitPoll` dep re-runs a sync check (resolver + cached gh token) before EVERY activation poll/retry and a closed gate (or drain latch) ends the activation round; a check superseded by a newer missing-secret report never reopens admission. The missing-secret message names the real cause
  (`describeGhAuthReadOutcome`: "gh not found on PATH (PATH=…)" vs "gh auth token failed:
  stderr"), points at `gh auth login`, and every provisioning `errorMessage` goes through
  `sanitizeJobErrorMessage` (no angle brackets, max 500 chars) and `failProvisioningJob`
  (a rejected failJob is logged as an error and retried once with a minimal message).
  `supervisor install`/`start` add the directory holding `gh` to the service/daemon PATH
  (`withGhOnPath`) and warn when gh is not found. Tests: `secret-preflight.test.mjs`.
- **Recovered-delivery PRs (issue #477, `recovered-pr.mjs`).** The gh broker records the agent's
  last `gh pr create` (raw argv + stdin; `lastPrCreate()` on the broker handle — `gh-broker.mjs` is
  copied beside the shim, so it must import no other module than `gh-broker-attribution.mjs`). When `finalizeGit` pushed the branch
  and no PR exists (and the agent attempted one or reported `opened`/`escalated`), it opens the PR
  itself (`openRecoveredPr`): title/body from that attempt (`parsePrCreateAttempt`), else the first
  commit subject + commit bodies + the report `summary`, keeping the commits' closing keyword
  (`buildRecoveredPrContent`); ready only when the agent succeeded (`agentSucceeded`: clean harness exit + a success report status), else draft (blocked, needs_input, escalated, failed, crashed, timed out, no report) or when the agent asked for a draft; always ends with
  `RECOVERED_PR_FOOTER`. Tests: `recovered-pr.test.mjs`, `agent-workers.test.mjs` (#477).
- **CPU split by affinity (issue #511, `lib/cpu-affinity.mjs`).** On Linux the supervisor daemon
  splits the host CPUs among its live workers (`planCpuAffinity`: 8 CPUs, 2 workers → 0-3 / 4-7) and
  pins each worker's threads and descendants with `taskset -a -p -c` (jobs inherit it, so Node/cargo/
  nextest size themselves to the share). It re-splits on every worker start/death and re-applies on a
  15s timer (adopted workers, jobs started mid-change), and after an upgrade adopts the fleet. It splits only the
  daemon's allowed CPUs (`Cpus_allowed_list`; unknown → skip), includes live retiring (surge) children, and applies
  asynchronously (bounded `taskset`s, non-overlapping passes, only new/changed pids). `NANO_SUPERVISOR_CPU_RESERVE` / config
  `supervisor.cpuReserve` keeps the first n CPUs free; config `supervisor.workerCpus: {id: "0-3"}`
  pins a worker explicitly; `NANO_SUPERVISOR_CPU_AFFINITY=off` disables. A new worker is spawned already pinned (`taskset -c <its planned share>`, `initialCpus`/`pinnedSpawnCommand`), and `supervisor install` writes the CPU env controls (`CPU_CONTROL_ENV_KEYS`) into the unit/plist. Container jobs get `--cpuset-cpus` only for a confirmed-local daemon (`containerEndpoint`: remote `DOCKER_HOST`/`CONTAINER_HOST` or a non-default Docker CLI context, or a podman default system connection / `active_service` → skipped; skipped for rootless podman/docker unless the cpuset controller is delegated; `NANO_CONTAINER_CPUSET=off` opts out). `supervisor status` shows a
  CPUS column. Tests: `cpu-affinity.test.mjs`.
- **Read-only trees in agent-runs (issue #482).** Every agent-runs removal (job cleanup,
  `reapChildRunDirs`, orphan reclamation, worker namespace) goes through `forceRemoveTree`
  (on EACCES/EPERM it `chmod u+w`s the dirs under the tree, never following symlinks, and
  retries) and logs failures at warn. `reclaimOrphanNamespaces` deletes `owner.json` LAST, and
  reclaims an OWNERLESS namespace whose name-encoded pid is dead/reused
  (`parseNamespaceName`/`ownerlessNamespaceLiveness`, only when `minAgeMs` > 0). A live marker with
  no harness pid older than `minAgeMs` no longer pins a namespace unless a process's cwd is inside it
  (`processCwdInsideDir`; an unreadable same-uid cwd counts as unknown, so it stays pinned); harness pids record a start token
  (`harnessStarts`) to detect reuse. Host jobs get `GOFLAGS=… -modcacherw` (`goModCacheRwEnv`,
  layered under profile env). Tests: `reclaim-readonly.test.mjs`.
- **Adopted-worker stdio (issue #459, `worker-stdio.mjs`).** On the ringed log path a
  worker's stdout/stderr are pipes into the daemon that SPAWNED it; an upgrade successor
  only adopts it and cannot inherit those pipe ends. The daemon passes the log path as
  `NANO_SUPERVISOR_WORKER_LOG`; the worker's `installDaemonStdioDetach` switches its
  output to a worker-owned `createLogRing` on that file at the upgrade retarget (before
  the predecessor exits) and, as a safety net, on any EPIPE — so a busy worker never
  dies writing to a dead daemon. An adopted worker's death reason no longer fakes
  `code 1` (the successor can't waitpid a non-child). Tests: `worker-stdio.test.mjs`.
- **Engine fetch resilience (issue #323).** The reconcile loop only runs for
  `--auto` workers (its result is applied solely via `autoWorkerId`). Hand-rolled
  non-activation engine fetches (`withEngineAuthFetch` → reconcile reader, the
  prompt-resource fetch) go through `withTransientFetchRetry`: ECONNRESET/
  ECONNREFUSED/ETIMEDOUT/EPIPE/UND_ERR_SOCKET/TLS-handshake disconnects and HTTP
  429/502/503/504 are retried (4 attempts, 250ms base, 4s cap, jittered); 4xx never;
  the caller's abort signal stays the outer bound. The `--auto` startup read (`resolveAutoJobTypes`) aborts its signal on timeout and the reconcile reader forwards the Effect interruption signal, so no retry starts after the deadline. Warnings include the
  `cause.code`/`cause.message`, and `nano work` log lines carry an ISO-8601 prefix
  (text output mode only).
- **Incremental `--auto` discovery (issue #445, `xml-cache.mjs`).** Definition XML is
  cached on disk (`<stateHome>/xml-cache/<sha256(engine url)[:16]>/<key>.bpmn`, atomic
  writes, fail-open, shared by every worker on the host; `NANO_XML_CACHE=off` disables)
  via `withDiskXmlCache` around `defaultC8RestReader`. Missing XML is fetched 8 at a time
  (`reconcile(..., concurrency)` / `mapSettledBounded`) and a failed fetch keeps the rest:
  the supervisor reconcile caches only scanned leaves (`leavesByKey`, no XML in the heap),
  publishes the partial job types, and leaves `keySetHash` unset so the next pass fetches
  only the missing keys. The startup read (`resolveAutoJobTypes`) uses the same disk cache
  and returns partial types (`onPartial`); it throws only when every fetch fails, and on its deadline returns the job types of the XML that already landed. The cache key folds only scheme/host case; `nano clean`/`stop --purge` delete it (a data reset re-mints keys). A reconcile pass with every fetch failed and nothing cached FAILS (keeps the running set); `keySetHash` "" never short-circuits. Tests:
  `xml-cache.test.mjs`, `supervisor/test/reconcile.test.ts`.
- **Cold-start listing and discovery state (issue #453, `work/definition-search.mjs`).** The key list is read
  8 pages at a time (`searchDefinitionKeys`, not the package's sequential one). `page.totalItems` only sizes a round;
  the end is always a page that is not full, and any failed page fails the listing (a short list would drop live types).
  Until a pass has read every definition, the activity marker carries `discovery: { state: 'partial'|'failed', read, total }`
  (cleared through the runtime's `onReconciled`), and `supervisor status` shows it in the JOB cell. Readiness does not
  wait for it: a partial worker is ready on the types it has, a failed one has no types and so is not. Measure with
  `node scripts/bench-auto-discovery.mjs` (in-process fake engine). Tests: `work/definition-search.test.mjs`.
- **Resume on re-activation (issue #239, `agent-resume.mjs`).** A re-activated
  agent job **resumes from the prior agent's state** instead of cold-rerunning, so
  at-least-once re-delivery is a *continuation*, not a duplicate of external side
  effects. Before spawning the harness, `workAgent` calls `readPriorTranscript`
  (best-effort, injected SDK read seam) to fetch the durable engine-native
  `AgentInstance`/`AgentHistory` transcript (#194) for this `elementInstanceKey` —
  **engine-backed, so cross-machine** — and, when it carries real prior work,
  `seedResumeEnvelope` reframes `envelope.task.prompt` as a continuation (rendered
  transcript + recovery-scope contract). Committed work is recovered from the
  pushed branch **only when the envelope alone can PROVE this activation re-checks-out
  the branch the prior run pushed onto** — `repository.ref` names a KNOWN non-base branch
  (base resolved with provisioning's precedence, `branch.base` then `repository.baseRef`,
  required non-blank; a conventional default name `main`/`master` is conservatively
  treated as base-like since provisioning also fallback-branches the resolved remote
  default) with no pinned `repository.sha` and `branch.push !== false`, AND
  `branch.create === ref`. Provisioning re-clones `ref` each activation; with
  `create === ref` its honored `checkout -B <create>` is a no-op keeping the workspace on
  it. The **ref-only** shape (no `branch.create`) is deliberately **transcript-only**
  even though provisioning's #270 `checkedOut && wantPush` arm often DOES push the
  checked-out PR head: that push-vs-fallback decision hinges on provisioning
  **resolving the remote default** (a checked-out branch that IS the default is base-like
  and fallback-branched; an unresolvable default fails closed), and resume gating runs
  **before the clone with no network**, so it can never prove a bare `ref` is not the
  repo's (possibly CUSTOM, e.g. `trunk`) default — it mirrors provisioning's
  fail-closed stance rather than over-claim recovery for a fallback-branched run (issue
  #270 follow-up). The #270 provisioning fix (pushing the PR head) is unaffected — only
  the resume PROMPT wording is conservative.
  Any other shape — a bare-URL / base-only clone, a `branch.create` that names a
  DIFFERENT branch than `ref`, a `ref`/`create` that equals (or cannot be proven distinct
  from) the base, or a per-run fallback branch — is NOT re-fetched, so such a run is
  classified **transcript-only** (the recovery preamble points at the transcript, not a
  branch that isn't there). Unless WIP
  checkpoints (below) restore them, **uncommitted deltas are lost** (workspace is throwaway). Gated to external agent jobs;
  a read failure / no read surface / no prior work / `NANO_AGENT_RESUME=off` falls
  through to the legacy cold rerun (`effectiveEnvelope === envelope`). The prompt
  seed is the only change — repository/setup are untouched, and the AgentInstance
  producer still records the ORIGINAL system prompt.
- **Transcript provenance (issue #243, `agent-instance.mjs`).** The opening
  `CONFIGURATION` turn already carries `model`/`provider`/`systemPrompt`/`limits`.
  Camunda pins that `definition` shape and nanobpmn promises **parity**, so we do
  NOT invent top-level fields; instead `buildProvenanceContent` rides the turn's
  `content[]` — the same `{ contentType:'OBJECT', object }` variant the producer
  already emits for structured tool results — with a marked
  (`kind:'nanobpm.provenance/v1'`) blob: `agentName` (profile name), `runtimeVersion`
  (the plugin `package.json` version == the nano **supervisor** version), best-effort
  `agentCliVersion` (a bounded, once-per-worker `probeAgentCliVersion` of the harness
  `command --version` — HOST execution only, since a container job runs the harness
  inside its image where a same-named host binary would misattribute the version, so
  container workers leave it unset; skipped too when the `NANO_AGENT_INSTANCE=off`
  kill-switch is set (the probe's only consumer is the AgentInstance producer), when
  the host SDK client lacks `createAgentInstance`/`updateAgentInstance` (the producer
  then degrades to a disabled facade, so probing is pure waste — the probe is deferred
  until the FIRST external-agent activation and gated on that capability), or when
  the profile carries extra args (an interpreter-style `node agent.js` would probe the
  interpreter, not the harness) — the field is omitted rather than misattributed; the
  probe further refuses an embedded-argument/compound `command` (and a RELATIVE-path
  `command` like `./harness`, whose resolution against the worker's cwd — not the
  per-job cwd the harness actually launches from — is ambiguous; a bare PATH-resolved
  name is likewise omitted when the resolved `PATH` carries a relative/empty
  (cwd-dependent) entry; only cwd-independent bare PATH names and absolute paths are
  probed) and runs (once, cached)
  under the WORKER-STATIC probe env — `process.env` merged with the profile `env`
  only, NOT the per-job `setup.env`, since the once-per-worker cache would otherwise
  leak one job's `setup.env`-derived reading to every later job on that worker — so
  `${command} --version` can neither execute a script nor resolve
  a different PATH binary than a stable representative run (and a worker that only
  services ordinary jobs never probes at all); a
  bounded `maxBuffer` caps the capture; a probe that returns a non-zero/`error` result
  omits the field rather than record its diagnostics; `NANO_AGENT_CLI_PROBE=off`
  disables it), and `host`/`pid`
  diagnostics. All optional: a turn with no substantive identity emits no block, so
  the wire is byte-unchanged for a bare run. A first-class typed field would need a
  **generic** upstream Camunda extension (an `attributes` map), tracked in #243.
- **AgentInstance preconditions, 409-adopt, permanent-4xx (issue #289,
  `agent-instance.mjs` + `c8ctl-plugin.js`).** Durable transcripts need the HOST c8ctl
  SDK to expose `createAgentInstance`/`updateAgentInstance` (the plugin version is
  irrelevant — the SDK ships with c8ctl). When it doesn't (e.g. `@camunda8/cli`
  4.1.0-alpha.2 bundling `@camunda8/orchestration-cluster-api` 9.1.5), the producer is a
  disabled facade and every job silently records nothing. So: (a) `nano work` **fails
  loudly at worker start** on any agentic profile when the host SDK lacks the verbs,
  naming the host `@camunda8/cli` + `@camunda8/orchestration-cluster-api` versions
  (`probeHostSdkInfo`, resolved by walking an ordered resolver chain rooted at the
  host c8ctl entry (`C8CTL_NANO_ENTRY`/`process.argv[1]`, canonicalized through its
  launcher symlink so a globally installed CLI's nested SDK still resolves) and the
  resolved `@camunda8/cli` package before falling back to the plugin's own module graph —
  the plugin graph alone may not expose the host's nested SDK in a managed
  install layout) and
  the minimum SDK (`>= 10.0.0-alpha.45`); `NANO_AGENT_INSTANCE=off` silences it. (b) The
  per-job "producer unavailable" line reports WHICH precondition failed via the facade's
  `unavailableReason` getter (SDK create, SDK update, ACP classifier, or not-external)
  plus the host SDK versions, instead of merging the causes. (c) A createAgentInstance
  **409 "already associated with agent instance N"** is now **ADOPTED**
  (`parseAssociatedInstanceKey` → latch N, replay the pre-mint buffer, resume appending)
  rather than retried — the retry loop was observed burning up to 79 futile attempts and
  recording no transcript, because a prior interrupted run left the instance open "for a
  retry to continue" and the retry re-created instead of adopting. (d) A **permanent 4xx**
  create rejection (`isPermanentCreateStatus`: 4xx except 429/408; 409 is adopted first)
  now **stops** immediately and disables the producer (a 404 "element instance is not
  active" from a cancelled job, a 400 "invalid agent history") rather than retrying a
  rejection that can never succeed. Both the adopt and the permanent-4xx classification
  read the status/body via `describeSdkError`, which walks a **bounded `cause` chain**
  (first non-null status / non-empty body from the outermost error inward wins) so a
  cause-wrapped SDK 409/404 — a shape this repo already treats as supported
  (`isLeaseLostSettleError`) — is adopted/classified instead of surfacing `status ===
  null` and continuing the retry loop this change exists to stop. **Token metrics (`metrics.inputTokens/outputTokens`)
  stay 0 for ACP-mode runs by design**: ACP's `session/update` stream carries
  context-window occupancy, not per-turn token counts (a documented `@nanobpm/agentic`
  fidelity gap), so the producer records real counts only when an update actually carries
  a `usage` block and never fabricates them. **Still open (tracked follow-up):**
  terminalizing a stuck instance when its job is *cancelled / force-stopped with no
  retry* (the 409-adopt fix resolves the retry-driven stuck case; the no-retry SLA-cancel
  residual needs a reliable cancel signal + the engine's cancel terminal-status
  semantics).
- **Agent plans (`agent-instance.mjs` + `agent-resume.mjs`).** ACP `plan` updates
  are recorded as an ASSISTANT turn (no tool calls) whose `content[]` is a TEXT
  checklist (what the cockpit renders) plus an OBJECT `kind:'nanobpm.plan/v1'` blob
  carrying the ACP `entries` and, when the agent sent one, its full `_meta.plan`
  (dropped past `PLAN_OBJECT_CAP_CHARS`). Parity-safe for the same reason as
  provenance: no invented fields. One turn per DISTINCT plan (content-hash dedup);
  pre-mint only the latest plan is kept, outside the pre-mint caps. On resume,
  `latestPlan` reads it back, `renderPlan` restates it in its own delimited section
  of the resume prompt (budget `RESUME_PLAN_CAP_CHARS`; plan turns are skipped in
  the transcript render), and `resolveEffectiveEnvelope` returns it as `plan`. It is
  sent in `session/new` `_meta.plan` (with `planInPrompt:true`, so the agent does not
  restate it again) ONLY when the agent's `initialize` advertised
  `agentCapabilities._meta.planSeed === true` (`acpSessionNewParams`) — every other
  agent gets byte-identical params. No plan recorded → prompt byte-unchanged.
  `NANO_AGENT_PLAN=off` disables recording and seeding.
- **WIP checkpoints (issue #264, `agent-checkpoint.mjs`).** `NANO_AGENT_CHECKPOINT`
  = `auto` (default) | `on` | `off`; `checkpointEligibility` gates `auto` to provisioned
  jobs on a **symbolic working branch** that **push** (`branch.push !== false`) an
  **authenticated** clone — authentication is NOT token-only: a repo token, an
  author-embedded HTTPS-userinfo remote, or an SSH remote (`isAuthenticatedRemote`,
  or provisioning's own stamped `authenticated`) each qualify, so a credentialed
  non-token clone still checkpoints — and every mode
  needs an `elementInstanceKey`. `setupWorkspaceCheckpoints` (c8ctl-plugin.js) runs after provisioning: it fetches
  `refs/nano/wip/<elementInstanceKey>`, restores it (`restoreCheckpoint`: fast-forward
  to the snapshot's parent + lay the tree down UNCOMMITTED when the fresh HEAD is an
  ancestor; else `git apply --3way` of the `Nano-Checkpoint-Base` → snapshot diff; else
  skip) and appends `withCheckpointNote` to the effective envelope. Snapshots are
  shadow commits through a temp `GIT_INDEX_FILE` (the agent's HEAD/index/refs are never
  written). Paths are reverted to HEAD when deny-listed, oversized, or `containsSecret`
  (the job's resolved secret values + repo token + `SECRET_CONTENT_PATTERNS`). Pushes use
  `--force-with-lease` against the last sha this run owns; `classifyPushFailure` →
  `lease` (take over ONLY if the ref was moved by the run we superseded, per the
  `Nano-Checkpoint-Run` trailer, else stop), `policy`/`auth` (stop, warn), `transient`
  (retry next trigger). Git runs async (never `spawnSync`) so pushes don't block the ACP
  loop. The checkpointer is fed from `onAcpUpdate` (completed/failed
  `tool_call_update`, `plan`), rate-limited, with a safety-net timer; flushed on abort
  and on a failed run, stopped before `finalizeGit`, the ref deleted after a clean
  finalize (kept on any push failure), and `close()` drains in-flight git work before
  the run dir is reaped. A background `sweepStaleCheckpoints` (throttled per remote by
  `shouldSweep`) deletes other stale `refs/nano/wip/*` refs (recovery refs have their own
  rule, see issue #297 below) past
  `NANO_AGENT_CHECKPOINT_TTL_MS` (7d) or >1h old
  whose element instance `getElementInstance` reports COMPLETED/TERMINATED (an error/404
  is never treated as terminal). It then runs `sweepStaleAgentWorkBranches` for stale
  `nano/agent-work/*` fallback branches, which must never lose work: open-PR heads (and
  unknown PR status — fail closed) are kept, tips contained in a non-fallback branch are
  deleted, anything else is archived to `refs/nano/archive/agent-work/<ms>/…` before the
  leased delete; archives are purged past `NANO_AGENT_WORK_ARCHIVE_TTL_MS` (90d). `agentCheckpoint` is written via
  `camunda.createElementInstanceVariables` (`local:true`), best-effort, warning once.
  Tests: `agent-checkpoint.test.mjs` (real temp repos + bare remote).
- **Checkpoint resume hygiene (issue #623, `agent-checkpoint.mjs`).** Snapshots also leave out NEW
  paths under `.scratch/` (`SCRATCH_PATTERNS`, excluded `scratch`) and changed paths the repo marks
  `linguist-generated` in `.gitattributes` (`generatedPaths`, excluded `generated`); `.gitignore`d
  paths were already skipped by `add -A`. `restoreCheckpoint` skips a snapshot whose changes are already
  in the fresh HEAD or in `deliveredShas` (setup fetches the remote working branch tip = an open PR's
  head) via `checkpointContainedIn` → `alreadyDelivered` (ref not retained; the note says "already
  delivered"). A real restore returns `manifest` (`restoreManifest`: unpushed commits, uncommitted paths,
  paths differing from the remote tip), printed by `checkpointRestoredNote` with a debug/partial-edit
  warning. Tests: `checkpoint-resume-hygiene.test.mjs`.
- **SLA-cancel-safe checkpoints (issue #295, `agent-checkpoint.mjs`).** The #264 GC
  treated an element-terminal WIP ref as an orphan, but an SLA **boundary timer**
  cancels the *element* (→ TERMINATED) while its *process* keeps waiting for a human
  to answer the escalation — so the sweep deleted the exact checkpoint a resume needs.
  Four changes close that: (a) **process-instance-aware orphan probe**
  (`makeOrphanProbe`): a WIP ref is an orphan only when its element is terminal **AND**,
  when the host SDK exposes `getProcessInstance`, its process is also
  COMPLETED/TERMINATED/CANCELED; an element terminal inside a still-ACTIVE process is
  **spared** (fail-closed — any missing key / unreachable / thrown lookup spares the ref;
  the 7d TTL stays the backstop). Degrades to the legacy element-only check when the SDK
  lacks `getProcessInstance`. (b) **Predecessor adoption on resume**: a resumed run
  re-enters the task as a NEW element instance (new key), so its deterministic
  `refs/nano/wip/<newKey>` is empty. The interrupted run records its ref in a
  **process-scoped** `resumeFromCheckpoint` variable (written at `processInstanceKey`
  with `local:true`, so it survives element re-entry); on resume
  `predecessorCheckpointRef` reads it and `pushNamedRef` copies the predecessor ref
  under this run's key so restore/ownership/discard run unchanged. Because that
  correlation keys on the **static `elementId`** (not an occurrence id), it is
  AMBIGUOUS under parallel multi-instance of one agent-task element in a single process
  instance — which is **out of scope for resume** (no nano-workforce process fans one
  agent-task element out that way). Because counting ACTIVE occurrences cannot establish
  occurrence identity (index lag can hide a live sibling, and a terminal sibling drops
  out of the ACTIVE result yet may have been the slot's last writer), NO engine query
  makes an elementId-correlated self-record adoption provably safe. So a self-recorded
  (object) predecessor is **never auto-adopted** — `makeOccurrenceGuard` fails closed by
  construction and the restore path starts clean (transcript-only) rather than risk
  restoring a sibling occurrence's state. The ONLY predecessor trusted is the explicit,
  occurrence-authoritative ref the process delivers as a bare **string**:
  `resumeRefIsExplicit` bypasses the correlation when that string is present
  (nano-workforce#891 plugs in with no further plugin change). After a successful
  adoption the process-scoped pointer is **advanced** to this run's newly-copied ref, so
  a no-new-checkpoint completion can't leave a stale predecessor pointer for the next
  activation. (c) **Durable
  recovery refs**: on a force-stop/abort or failed (SLA-cancelled) run,
  `preserveRecovery` promotes the latest snapshot to `refs/nano/recovered/<eik>`
  (`recoveredCheckpointRef`) — **outside** the `refs/nano/wip/*` namespace, so it
  survives the per-checkpoint WIP cleanup (`discardAfterAck`) that only deletes WIP
  refs. Its cleanup is explicit (issue #297): the sweep deletes a recovery ref (>1h old)
  only when `makeRecoveredRefProbe` answers `finished` (element, process and every calling
  process terminal). **Age never authorises it**, and there is no element-only fallback:
  an active run, a failed/404 lookup or an SDK without `getProcessInstance` keeps the ref.
  Refs whose run is `unknown` go only if the operator sets
  `NANO_AGENT_RECOVERED_UNKNOWN_TTL_MS` (default 0 = keep). At most `maxLookups` are looked
  up per sweep, in random order so kept refs can't starve the rest; `maxDeletes` is shared with
  the WIP refs, and the sweep's abort signal cancels a lookup in flight. The process-scoped
  pointer writes made after an abort (WIP and recovery) go through `findNewerPointer`
  (`work/recovery-pointer.mjs`): skipped when the slot names a newer activation, where this
  run's own WIP/recovery refs and the ref it was activated with don't count as newer. How the recovery point is
  *reported*
  depends on HOW the run ended. A **non-aborted failed** run (a non-ok result that
  did NOT interrupt the runner — e.g. a harness non-zero exit) settles normally and
  surfaces `recoveryRef`/`recoverySha` in the job outcome (`buildResultEnvelope`).
  But a **force-stopped run OR an SLA lease-loss cancellation** both take the *aborted*
  early return (`settle.fail`, `result.aborted === true`): the supervisor heartbeat
  treats the SLA cancel's lease-loss 404 as terminal and interrupts the runner, so it
  reaches the SAME aborted branch as a force-stop. That branch returns before
  `buildResultEnvelope`, so it produces **no outcome envelope** — `recoveryRef`/
  `recoverySha` are NOT emitted there. Instead it records the recovery point through
  the **process-scoped `resumeFromCheckpoint`** variable (so a resumed element
  re-entry can discover it), and the pushed `refs/nano/recovered/<eik>` ref itself is
  the authoritative, durable recovery handle (recoverable without any job result).
  All recovery-ref writes are **fenced** (Copilot review on #296): predecessor
  adoption is create-only and the recovery promotion leases against the sha it observed
  on `refs/nano/recovered/<eik>`, so a slower/stale activation can never blind-force
  over a newer run's recovery point (`pushNamedRef`/`observeRemoteRefSha`). That lease
  is only a compare-and-swap, so it is **reinforced by run identity** and **fails
  closed** (Copilot review on #296, F7/F10): an existing recovery ref is overwritten
  only when its `Nano-Checkpoint-Run` trailer **positively identifies** it as this run
  or the run it explicitly superseded (`prior.runId`); a foreign (newer/concurrent)
  run's point is kept, and any case where ownership **cannot be established** — the
  ownership fetch threw/failed, or the ref carries no run trailer — **refuses** the
  overwrite rather than falling through to the CAS, so a transient read failure can't
  let a stale activation clobber a newer recovery point. The
  force-stop flush+promote is **bounded** by `FORCE_STOP_RECOVERY_MS` and made genuinely
  **cancellable**: the checkpoint-path git runner is driven by a **dedicated
  recovery-deadline `AbortController`** — NOT the job's `abortSignal` (Copilot review on
  #296, F9). The recovery path (flush + `preserveRecovery`) runs only once
  `result.aborted` is observed, i.e. AFTER the job signal has fired, so binding git to
  that signal made `createGitRunner` fail every recovery command (`[aborted]`) and
  defeated the whole #295 recovery; the dedicated controller keeps git usable after the
  harness abort and is cancelled (`checkpointing.abortRecovery()`, armed from the
  force-stop block) only when the recovery budget expires — tearing the in-flight push
  down (SIGTERM→SIGKILL) so the chain settles promptly instead of running to
  `gitTimeoutMs`. That `abortRecovery()` also aborts the background **GC sweep**, and the
  force-stop path anchors **ONE shared absolute deadline** (`forceStopDeadline`) when the
  recovery block begins: the recover race and the post-abort `close()` drain BOTH bound
  against the *same* deadline (`close()` gets only the REMAINING budget,
  `Math.max(closeFloorMs, forceStopDeadline - Date.now())`, never a fresh full one), so
  recovery **and** the (up to 120s) GC cleanup together fit inside a single
  `FORCE_STOP_RECOVERY_MS` window instead of consuming it twice and being SIGKILLed
  mid-cleanup (Copilot review on #296). The floor is `closeFloorMs` (the git kill grace,
  `gitKillGraceMs`), **not** a bare `1`: `abortRecovery()` is armed to fire
  `gitKillGraceMs` *before* `forceStopDeadline`, so the git SIGKILL lands by the deadline
  and the floor reserves just enough of the remaining window for `close()` to actually
  drain the now-SIGTERMed git process — a `Math.max(1, …)` floor would let `close()`
  abandon the drain after 1 ms while git was still dying, then reap the workspace under a
  live process (Copilot review on #296). The supervisor's `forceStopWorker` waits
  `STOP_GRACE_MS + FORCE_STOP_RECOVERY_MS` before
  its SIGKILL backstop, so a worker can finish writing the recovery ref before it is
  killed (a worker that exits sooner is reaped immediately). (d) The GC reclaim log
  reports `ref@sha [why]`
  (the sweep's `deleted` entries now carry the `sha`). Tests: the `#295 …` cases in
  `agent-checkpoint.test.mjs`.
- **Lease fence (issue #320, `nano-fence.mjs` + `fence-check.mjs`).** Harness
  contract: every job gets `NANO_FENCE` (a file beside the result file; container
  path `/nano-agent/fence`) and, on host, `NANO_FENCE_CHECK`/`NANO_FENCE_SOCKET`/
  `NANO_FENCE_TOKEN`. The runtime heartbeat calls the runner's `onLeaseLost(job,
  reason)` hook (`dispatch.ts`, reason from `leaseLostReason`) BEFORE the race
  interrupts the run, which writes the fence. `fence-check` (`c8 nano fence-check`
  or `node "$NANO_FENCE_CHECK"`) asks the worker over the local socket to run a
  fresh lease-fenced `extendLock` (`createSupervisorDeps().checkLease`); exit 0
  held, 1 lost (fence written — only on `isLeaseLostError`), 75 unknown/transient.
  Frozen contract (nwf briefs rely on it) — extend, don't rename. Tests:
  `nano-fence.test.mjs`, `#320` cases in `supervisor/test/dispatch.test.ts`.
- **Agentic WS auth (issue #365).** Both agentic WebSocket legs — the discovery
  tunnel probe (`probeAgenticChannel` `headers`) and the real channel connect
  (`createAuthedWebsocketTransport` in `agentic-endpoint.mjs`, replacing the bare
  upstream `websocketTransport` (nanobpm/nano-ide#655) via `createRawEmitConnect`
  `wsAuthHeaders`) — send engine auth from `resolveAgenticWsAuthHeaders`, which
  reuses `createEngineAuthResolver` (one credential source with REST) behind a
  same-origin gate (WS origin must match the profile `restAddress` / broker REST
  base). Headers are re-resolved on every (re)connect (OAuth refresh). A tunnel
  probe that fails with 401/403 (checked via a plain GET) yields an advisory naming
  the auth rejection instead of "not discoverable". Tests: `agentic-ws-auth.test.mjs`.
- **Agent outcomes (`acpOutcomeFrom` / `resultVarsFromAcpOutcome`).** A
  `session/prompt` result may carry `_meta.outcome` `{status:'completed'|'blocked',
  summary}` (rusty-harness's `report_outcome`). `spawnCaptureAcp` surfaces it as
  `result.acpOutcome` (absent otherwise — result shape unchanged), and
  `buildResultEnvelope` records it as `io.nanobpm.agentResult.outcome`. It is a
  LAST-RESORT result: only when the agent wrote no result file / sentinel does
  `blocked` become `{status:'blocked', summary, question}` (the workforce escalation
  arm) and skip the re-emit nudge. `completed` implies no vars (job-specific status
  values can't be guessed), so the normal result / nudge path is unchanged.

- **Drained worker always exits (issue #339).** While draining, if the runtime
  registry still reports in-flight work but the worker's own `activeJobs` has been
  empty for `NANO_WORKER_DRAIN_STUCK_MS` (default 60s) the count is treated as
  leaked and teardown proceeds (logged). After the lifecycle ends a supervised
  worker arms an unref'd exit backstop (`NANO_WORKER_EXIT_BACKSTOP_MS`, default 10s)
  that logs `process.getActiveResourcesInfo()` and force-exits. The daemon also
  escalates SIGTERM → SIGKILL (after `STOP_GRACE_MS`) for a SIGUSR2'd worker whose
  activity marker shows no running job for `NANO_SUPERVISOR_STOPPING_IDLE_MS`
  (default 180s; `stoppingWorkerEscalation`). Tests: `worker-drain-exit.test.mjs`.

## Worker supervisor (`supervisor`)

- Runs/manages a fleet of `nano work` children from one terminal. `nano work`
  needs the host runtime (`createClient`), so worker loops **cannot** run in a
  bare detached process — the supervisor is a **process manager**, not an
  in-process multiplexer.
- A **detached daemon** (`nano supervisor __daemon`, spawned detached+`unref`'d,
  re-invoked via `process.execPath` + the c8ctl entry from `process.argv[1]` /
  `C8CTL_NANO_ENTRY`) spawns one `c8ctl nano work <profile> [flags]` child per
  worker (inheriting `process.env`, so each child gets its own runtime + SDK
  client — all `work` logic is reused unchanged), restarts crashes with capped
  exponential backoff (`supervisorBackoffMs`), and serves a **control socket**
  (Unix socket / Windows named pipe, newline-delimited JSON via `encodeFrame`/
  `decodeFrames`).
- State file `supervisor.json` (`{ pid, socket, logFile, workers:[…] }`); logs
  under `logs/supervisor/`. Management subcommands (`status|add|remove|restart|
  reload|stop|logs`) are thin socket clients (`supervisorRequest`) needing no
  interactive surface; the interactive `attach` console streams events and can
  **detach** (Ctrl-D / `detach`, leaving the daemon running) or `stop` the fleet.
  Its line grammar is the pure, exported `parseSupervisorConsoleCommand` (help:
  `SUPERVISOR_CONSOLE_HELP`). It hot-reloads too: `reload` streams the worker roll
  (`streamSupervisorReload` with `onDetach`, so the console's Ctrl-C detaches it)
  and `upgrade` / `reload --daemon` runs `runSupervisorUpgrade` (outcome-returning;
  the CLI `supervisorUpgradeCmd` maps `error` to exit 1), then **reattaches** to
  whichever daemon owns the socket; the old socket's close is expected and not
  reported as a lost connection. Tests: the `attach console` cases in
  `supervisor-daemon.test.mjs` (a real daemon driven over pipes);
  Ctrl-C during the handoff in a real terminal (node-pty) in `supervisor-handoff-pty.test.mjs`, which
  skips without a usable PTY and is required in CI (`NANO_PTY_TEST_REQUIRED=1`).
- **Bounded worker teardown (issue #328).** A worker's runtime interrupt
  (`SupervisorFiber.interrupt`) is raced against `NANO_WORKER_TEARDOWN_TIMEOUT_MS`
  (default 30s, `raceTeardown`) on both graceful drain and force abort; on expiry it
  warns and exits anyway (plus an unref'd `process.exit` backstop, since the stuck
  fiber's sockets can keep the loop alive). `finished` (teardown started) is distinct
  from `exited` (resolved), so a SIGTERM/SIGINT during a stuck graceful teardown exits
  immediately instead of being ignored; signal handlers use `on`, not `once`.
  Root cause: `superviseAgentic`/`acquireAgentic` retried the agentic `connect`
  forever inside an `acquireRelease` ACQUIRE, which Effect runs uninterruptibly, so
  an unreachable hub made the runtime interrupt wait forever. The acquire is now
  wrapped in `Effect.interruptible` (`supervisor/test/teardown-328.test.ts`).
- **Hot code reload (rolling drain+respawn).** `supervisor reload [target]` (and
  `workforce reload`) adopt updated on-disk plugin code into the running fleet
  with **zero fleet downtime**: the daemon rolls through the target workers (default
  `all`) **surge-then-drain** (issue #340: `runSurgeRoll`): the new-code
  replacement is spawned FIRST beside the old child (per-spawn activity file;
  the old child moves to `w.retiring`), and the old child is drained only once
  the replacement is ready — `readyAt` AND `jobTypeCount > 0` (polling ≥1 job
  type), bounded by `NANO_SUPERVISOR_RELOAD_READY_TIMEOUT_MS` (default 120s). A
  never-ready replacement is killed, its old child is NOT drained, and the roll
  reports it in `reloaded.failed` (`ok:false`). Idle workers swap at once; busy
  workers' old children drain in PARALLEL, with at most `surge` replacements
  booting at once (`--surge N|all`, `NANO_SUPERVISOR_RELOAD_SURGE`, default 1).
  Status rows carry `version`, `drainingMs`, `stoppingIdleMs` (wedge) and
  `retiring[]`; the wedge escalation also covers retiring children. The
  original per-worker shape was: gracefully draining (the same `SIGUSR2` quiesce
  as stop — finish in-flight jobs, then exit) and respawning it so the new
  `nano work` child re-reads the updated `c8ctl-plugin.js` + sidecars +
  `supervisor.dist.js` from disk. Because each worker is a separate process,
  respawning it is what adopts the new code — so after `nano update`, a rolling
  `reload` picks up all **worker-side** logic (job running, agent instances,
  provisioning, agentic, the Effect runtime workers load) without stopping the
  fleet. The `reload` socket op is **streaming** (draining can take arbitrarily
  long) and ends with a terminal `reloaded` frame; **Ctrl-C detaches** the client
  while the daemon keeps rolling. The drain runs OUTSIDE the op lock (so a
  `stop --force`/`remove`/`restart` can still interrupt it), and the respawn is
  guarded by the same **child-identity check** as `restart` (only respawn if the
  drained child is still the worker's current child) so a concurrent
  force-stop/restart/remove never leaks a duplicate or revives a removed worker;
  a reload is refused while another is in progress, respects `shuttingDown`, and
  **never clears `supervisor.json`** (it is not a stop). (#340 supersedes the old one-at-a-time drain-first shape: the replacement is
  surged and must be READY before the old child drains, so capacity never dips
  — even for a single-worker fleet — and a never-ready replacement fails the
  roll instead of advancing anyway.) While a rolling reload
  is in progress the `status` frame also carries `reload: { inProgress, current,
  targets, reloaded, total }` and the render prints
  `reload: rolling N/M adopted — surging <id> — do not restart the daemon`
  so a detached operator (or anyone who only polls `status`) can see the roll
  is live.
- **Rolling daemon hot-upgrade (issue #309).** `supervisor upgrade` (alias
  `supervisor reload --daemon`) adopts new SUPERVISOR-side code — the daemon's own
  process-manager logic, which `reload` cannot touch (the daemon keeps the module
  graph it imported at start) — **without stopping the fleet or killing in-flight
  jobs**. It swaps the parent process, not the workers:
  1. the CLI spawns a **successor** daemon (detached, `NANO_SUPERVISOR_UPGRADE=1`)
     running the on-disk (post-`nano update`) code;
  2. the successor asks the old daemon to **quiesce** (the `prepare-upgrade` op:
     the accept loop closes, mutations and worker respawns are refused, the
     `upgrade` status block latches `quiesced`), then unlinks + rebinds the
     canonical control socket and **adopts** the old daemon's workers from the
     persisted `supervisor.json` — each live pid becomes an adopted worker with a
     synthetic ChildProcess-shaped handle and an unref'd pid-liveness poll
     (`NANO_SUPERVISOR_ADOPT_POLL_MS`, default 2s) feeding the SAME restart-backoff
     path a spawned child's exit would (the workers are never signaled, so
     in-flight jobs run undisturbed);
  3. the successor finishes the swap itself: it writes each live worker's
     `<activityFile>.upgrade` sidecar (the successor pid), SIGUSR2s the workers to
     **retarget their parent-death watchdogs** at it (the worker's SIGUSR2 handler
     reads the sidecar — authoritative, since the successor pid could not have
     ridden the worker's spawn env — then `NANO_SUPERVISOR_UPGRADE_PID`; a retarget
     re-arms `installParentDeathWatchdog` at the new pid and skips the ppid leg,
     because the old daemon's exit reparents the worker to init ON PURPOSE), waits
     (bounded, `NANO_SUPERVISOR_UPGRADE_ACK_TIMEOUT_MS`, default 15s) for each
     worker's `watchdogPid` activity-marker ack, then SIGUSR1s the old daemon —
     which persists a final snapshot and exits 0 WITHOUT touching the workers or
     clearing the state file. A SIGUSR1 outside a quiesce is ignored (it must
     never strand the fleet with no daemon).
  **Deadlines (issues #342, #768)** are budgets without PROGRESS (`lib/quiesce-deadline.mjs`), so they hold
  after a Ctrl-C detach too: the quiesce re-arms per finished admitted stop/mutation, the worker-marker gate
  (`awaitSnapshotCompat`) per marker that appears, the ack wait per worker signalled/acked/exited. The successor records
  each in `supervisor-upgrade-progress.json`, which re-arms the CLI wait and the detached console's
  (`awaitDetachedHandoff`, which also ends when the successor dies). Fixed on purpose, because none spans a quiesce:
  the anchor spawn wait, the console's 10s reattach and `SUPERVISOR_HANDOFF_RETIRE_WAIT_MS`.
  Tests: `lib/quiesce-deadline.test.mjs`, `supervisor-detached-upgrade.test.mjs`.
  Workers never die mid-job; only the parent is swapped. A successor that cannot
  reach a quiesced old daemon in time exits 1 and leaves the fleet untouched; an
  old daemon that crashes mid-handoff leaves its workers adopted by the successor
  (their watchdogs treat the successor as parent once it signals them). The
  `upgrade` status block (`{ state, fromVersion, toVersion, … }`) rides the daemon
  descriptor, the persisted state, and the socket-unreachable fallback, and
  `supervisor status` renders it as `upgrade: rolling <from> → <to>` — the same
  visibility as the worker roll. Unix-only (the watchdog retarget relies on
  SIGUSR2); on Windows use `supervisor stop` + `start`. **Installed services
  (issue #361):** the launchd/systemd service runs a **service anchor**
  (`nano supervisor __service`, `runSupervisorServiceAnchor`) as its main process,
  which runs `__daemon` as its child. With a service installed, the CLI does NOT
  spawn a detached successor — it SIGUSR2s the anchor (pid/child in
  `supervisor-service-anchor.json`), which spawns the successor in-service; the
  old daemon's exit 0 doesn't end the service, and the anchor exits only when its
  last daemon exits, with that status (crash-restart / clean-stop semantics kept).
  `chooseUpgradeHandover` picks `detached` (no service) / `service` (anchor owns
  the running daemon) / `refuse` (legacy `__daemon` unit, or daemon outside the
  anchor) — refuse prints the `supervisor install` migration. **Stops across a
  handover (issue #367)** — never lost, fleet stopped exactly once: a quiesced
  predecessor DEFERS a signal stop (`pendingUpgradeStop`); a rollback performs it
  WITHOUT respawning down workers, a handover forwards it over the socket (falling
  back to SIGTERM on the successor pid). Daemon signal handlers are `on` (shutdown
  is idempotent), so a repeated stop can't kill a daemon mid-cleanup. A successor
  still in its boot window exits 0 untouched on a stop (`bootStopHandler`); a
  successor stopped mid-handoff SIGUSR1-releases its predecessor after stopping the
  fleet (so it retires instead of rolling back and respawning). A stop is never undone by rollback: the successor first RECORDS it (`supervisor-stop-pending.json`, keyed by its pid — `recordSupervisorPendingStop`), then carries it out; if it dies before the predecessor retires, the predecessor's rollback reads the record (`readSupervisorPendingStop`) and performs the stop instead of reviving the fleet. **Issue #373:** the record is the single on-disk stop intent for a handover (keyed by successor AND predecessor pid) and is written BEFORE any further handover step by every party: the quiesced predecessor when it defers a signal stop, and the successor when it ACCEPTS an explicit `stop` (with `clearFleet`, before erasing `fleet.json`). Records for the same handover MERGE monotonically (`clearFleet`/`force` sticky), so a later keep-fleet signal stop can never resurrect a cleared fleet. Rollback reads it (stop, never respawn/recreate); once the predecessor retires the successor reads it too and performs a stop whose forward was lost. **Issue #376:** the legacy-record mirror (for pre-#373 predecessors) breaks a STALE `.lock` (owner pid from its token is dead, or older than the stale bound) and waits on a HELD one only briefly; if the legacy record still can't be written `recordSupervisorPendingStop` returns false, so a socket stop is REFUSED (`guardHandoffStop`) and a signal-path stop aborts the handover by signalling the predecessor directly (`abortHandoverWithStop`) instead of trusting its rollback. The retirement exit
  code 86 is used only under the anchor (`handoverExitCode`, via
  `NANO_SUPERVISOR_ANCHOR_PID`) — elsewhere 0, so no unit sees a failure; the
  anchor counts a child killed by the stop signal it forwarded as a clean exit.
  **Real-systemd coverage (issue #371):** `supervisor-systemd.integration.test.mjs`
  installs the real `systemd --user` unit and asserts upgrade-then-stop and
  stop-during-upgrade (via `supervisor stop` and `systemctl --user stop`) leave
  the unit `inactive`/`success` with `NRestarts` unchanged. Opt-in
  (`NANO_SYSTEMD_IT=1`, Linux); run by the CI `systemd-it` job, skipped by `npm test`. **Legacy predecessor (issue #380):** `supervisor-legacy-handover.integration.test.mjs` (same opt-in/CI job) installs the unit on a PREVIOUS RELEASE (npm tarball, `NANO_LEGACY_VERSION`, default 1.82.4) and upgrades to the checkout: mixed-version upgrade-then-stop, a successor-accepted stop surviving the successor's SIGKILL (legacy rollback stops, fleet not recreated), a crashed holder's pending-stop lock recovered, and a bounded count of stop receipts/forwards (no signal loop). macOS/launchd: manual check in `docs/launchd-legacy-handover.md`. `status` surfaces a code update the running daemon hasn't
  adopted: the frame carries `pluginVersion` (the version on disk, re-read each
  call) alongside the daemon's running `version`, and the render flags "update
  available — run `supervisor reload` … and `supervisor upgrade`" when they
  diverge.
  **Control-socket ownership (issue #338):** a unix listener whose path is
  unlinked keeps LISTENing on the orphaned inode while every client gets ENOENT,
  so a failed handoff could leave a live-but-unmanageable daemon. A serving daemon
  records the dev/ino of the path it bound and re-checks it every
  `NANO_SUPERVISOR_SOCKET_CHECK_MS` (default 5s, `0` disables; skipped while
  quiesced/handed-over/shutting down): a VANISHED (or dead-replaced) path is
  re-bound owner-only; a path held by another LIVE listener is never stolen. The
  upgrade rollback re-binds through the same helper. Test daemons self-reap when
  the test runner dies (`NANO_TEST_RUNNER_PID` in the shim) and teardown removes
  their sockets.
- **Graceful drain on stop (issue #202).** `supervisor stop` (and `workforce
  stop`) **drain by default**: the daemon quiesces each `nano work` child with a
  `SIGUSR2` (registry `quiesce()` latches the activation loop so it leases NO new
  job — authoritative over `--auto` reconcile), the child lets its in-flight jobs
  finish and exits, and the streaming stop client live-updates the shrinking
  in-flight count. **Ctrl-C detaches the client** (the daemon keeps draining in
  the background). `--force` aborts instead: `SIGTERM`/`SIGINT` interrupts the
  runtime, whose interruption **cancels** each running job's `AbortSignal` (the
  `makeJobRunner` seam → `runAgentJob` killTree's the harness process group) and
  yields the job (`settle.fail`, retries preserved → immediately retryable); a
  `--force` request also **escalates** a drain already in progress. The drain
  waits INDEFINITELY (a force stop is the only escape hatch); `stop --force`
  keeps the grace-window + SIGKILL backstop on the daemon pid. A daemon-driven
  signal shutdown (its own SIGTERM/SIGINT/SIGHUP) stays a fast force stop. The
  stop socket op streams status and ends with a terminal `stopped` frame, so the
  streaming stop client (which waits indefinitely) sees a clean end-of-response
  instead of a bare socket close; a one-shot `supervisorRequest({op:'stop'})` only
  observes that frame if the drain completes within its fixed 15s response
  deadline, and otherwise times out client-side while the daemon keeps draining.
- **Session-independent service (`install`/`uninstall`, issue #196).** On macOS a
  supervisor started over SSH is bound to the SSH login session's launchd domain;
  on logout macOS tears it down and the fleet **wedges** (activation spins on
  `activateJobs failed: fetch failed`, claims zero jobs) rather than exiting.
  `setsid` is insufficient — the daemon must live in a persistent `gui/$UID`
  launchd domain. `supervisor install`/`uninstall` write + bootstrap a per-user
  **LaunchAgent** (`gui/$UID`, `RunAtLoad`, crash-only `KeepAlive`) on macOS, and a
  `systemd --user` unit + `loginctl enable-linger` on Linux (a no-op with guidance
  where `systemd --user` is absent, since the `setsid` path already survives
  logout there). Label/unit names are hashed off the state home so distinct
  `C8CTL_NANO_HOME`s don't collide; the service inherits only a curated env (never
  the whole SSH env). `supervisor start` over SSH on macOS **without** the service
  auto-reparents into `gui/$UID` (or warns, pointing at `install`, when it can't /
  `C8CTL_NANO_NO_LAUNCHD=1`). Linux is unaffected (KillUserProcesses=no).
- Invariants: `stop` always clears `supervisor.json` (no stale marker wedges a
  future start); `remove`/`stop` cancel a pending restart; a `restart` swaps the
  child under a **child-identity guard** so a late old-child exit is never
  misattributed to the new child (no spurious restart / duplicate leak); the
  daemon never runs a worker loop itself. Forwarded flags come from
  `WORK_FORWARD_FLAGS` via `reconstructWorkArgs` (only real `work` flags).

## Supervisor runtime (Effect) — `supervisor/`

The **single-owner activation runtime** (issue #154) is a quarantined TypeScript
module under `supervisor/src/`, esbuild-bundled (Effect **tree-shaken in**, pinned
to v4) to a single committed `supervisor.dist.js`. The raw-JS monolith consumes
it lazily via `loadSupervisorRuntime()` (`await import('./supervisor.dist.js')`),
so the ~100 KB Effect surface only loads when the runtime is actually used and
every other code path stays Effect-free.

- **Architecture.** One per-host supervisor owns polling, per-type capacity
  accounting, and dispatch — replacing the old design where every named `work`
  process was a full, independent supervisor (its own 1 + N reconcile crawl **and**
  its own per-type SDK long-polls, all gated by a *process-wide* capacity-1
  `singleFlight`). Pieces: **worker registry + capability map** (`registry.ts`,
  per-type free-slot accounting), **capacity-gated activation** (`activation.ts`,
  one `raceAll` long-poll per serviceable-with-capacity type, `maxJobsToActivate=1`,
  losers interrupted → lapse; a type's poll ERROR is retried inside that type's
  loop with capped exponential backoff (`errorBackoffInitialMs`→`errorBackoffMaxMs`)
  and never ends its branch — `raceAll` only fails once every branch has failed, so
  an exiting branch would silently unsubscribe its type until another type got a
  job; an empty poll answered sooner than `minEmptyPollIntervalMs` waits out the
  remainder, so a non-long-polling engine can't cause a hot loop), **dispatch + lock lifecycle** (`dispatch.ts`, short
  lock → extend-winner-before-start → periodic extender; never touch a lapsed job),
  **cached reconcile** (`reconcile.ts`, fetch only new keys, skip the crawl when the
  key-set hash is unchanged), **hand-back** (`hand-back.ts`, a job without a slot returns to the engine at once),
  **agentic connection** (`agentic.ts`, `acquireRelease` teardown on
  interruption; `superviseAgentic` reconnect-resync), the **claim registry +
  ownership frames** (`ownership.ts`, explicit instance-tagged `register`/`claim`/
  `transcript`/`release`, the race-free `instance → jobKeys` source of truth), and
  the **presence projection + steer lane** (`presence.ts`, issue #163 — one
  multiplexed connection carries every supervised agent: a projection fiber derives
  `register`/`heartbeat`/`deregister` from the registry on a `Schedule` cadence, and
  a per-instance `SteerRouter` fans inbound steer bytes back to the right agent so N
  agents' streams never cross). `supervisor.ts` composes them behind `Schedule`
  cadences.
- **Concrete agentic endpoint (issues #160, #186).** The `AgenticEndpoint` the
  supervisor injects as `deps.agenticEndpoint` is a thin, deterministically-testable
  Effect adapter (`emit.ts`, `makeAgenticEndpoint`) that lifts a plain, Effect-free
  `RawEmitClient` — ONE multiplexed host connection — into the Effect
  `AgenticHandle`. Since #186 the raw client is itself a thin adapter over
  `@nanobpm/agentic/emit`'s `AgenticEmitClient` (the blessed emit client): the
  monolith no longer hand-rolls a parallel emit/ownership layer or its own
  `t/<instance>/<jobKey>` stream id — it adapts the package client and its injective
  `composeStreamId`/`parseStreamId` codec (`stream = String(jobKey)`). The wire is
  CONSUMED through the monolith's single import surface (`agentic-endpoint.mjs` →
  `agentic.mjs` → `@nanobpm/agentic` `^0.13.0`'s `emit` client, `claim`/`release`
  families 8/9 + additive negotiation), so it is NOT bundled into the quarantined
  Effect module. The monolith composes the two via `createAgenticEndpoint()`. Every
  frame carries its `instance` EXPLICITLY (one connection, N workers);
  `claim`/`release`/steer are OMITTED from the handle when the negotiated protocol
  lacks them, so an old hub degrades to a no-op rather than a protocol error.
  **Reconnect + resync is owned by the emit client**: it re-emits presence + active
  claims from its write-through shadow on every reconnect (fed by `ownership.ts`,
  which stays the authority + single write path), so `superviseAgentic` no longer
  drives a manual registry resync — it only re-installs the inbound steer router.
  The adapter still owns the inbound-steer seam (the emit client is a pure emitter):
  it decodes each inbound relay DELIVERY frame and routes it via `parseStreamId`.
- **Concrete engine + deps seam (issue #156).** The same "monolith supplies a
  plain Effect-free client, a TS lift wraps it into an Effect port" pattern extends
  to the remaining edges. `adapters.ts` lifts a raw `RawEngineClient`
  (`activate`/`extendLock`), `RawReconcileReader`, and `RawJobRunner` into their
  Effect ports (`makeEngineClient`/`makeReconcileReader`/`makeJobRunner`), wraps a
  monolith logger with `asLogger`, and assembles them with `makeSupervisorDeps` —
  every promise rejection mapped into the `SupervisorError` channel. The concrete
  engine wire is `supervisor-engine.mjs` (`createRawEngineClient`): direct C8 v2
  REST, Effect-free with an injectable `fetch`, so it stays OUT of the quarantined
  bundle. **SDK-preference convention (PR #180, issue #179):** EVERY engine method
  that has a typed `@camunda8` SDK method PREFERS the injected `camunda` client and
  hand-rolls the raw REST `call(...)` only as a standalone / wire-test fallback —
  `activate`→`activateJobs` (`POST /v2/jobs/activation`), `extendLock`→`updateJob`
  (`PATCH /v2/jobs/{key}`, NOT the drifted `/timeout` sub-route that 404s),
  `complete`→`completeJob` (`POST /v2/jobs/{key}/completion`), `fail`→`failJob`
  (`POST /v2/jobs/{key}/failure`). There is NO sanctioned raw-only method: the SDK's
  managed `createJobWorker` loop can't express the supervisor's global-capacity
  race, but `activate` uses the single-shot `activateJobs` primitive that loop wraps
  — its input body (`JobActivationRequest`) is 1:1 with the raw POST and its returned
  `CancelablePromise.cancel()` aborts the in-flight long-poll, wired to the Effect
  fiber's interruption signal (`makeEngineClient` threads the `tryPromise`
  `AbortSignal` into `raw.activate(req, signal)`) so a losing `raceAll` fiber stops
  its poll at once. This is ENFORCED by
  `supervisor-engine-sdk-preference.test.mjs` (a source-scanning `node --test`
  lint, since the repo has no ESLint): a new engine method hitting a raw route
  must either add an SDK-preference guard or be added to that test's raw-only
  allowlist with a reason. The monolith
  composes the whole runtime via `createSupervisorDeps()` → a `makeSupervisor`-ready
  `deps`. NOTE: this lands the composition seam; the hot-path FLIP (retiring the
  per-type SDK pollers / `createSingleFlight` / per-worker reconcile crawl and
  driving `makeSupervisor().run` from `workAgent`) is deferred — it deletes
  crash-safety code and can only be validated against a live engine.
- **Ports, not globals.** Everything at the process edge (engine
  `activate`/`extendLock`, reconcile reader, job runner, agentic endpoint, logger)
  is an injected interface in `ports.ts`, so the runtime is driven deterministically
  under Effect's `TestClock` with in-memory fakes, and the monolith supplies real
  adapters (its keep-alive reader, `createClient()` SDK, `runAgentJob`).
- **Build / test.** `npm run build:supervisor` (esbuild → `supervisor.dist.js`),
  `npm run typecheck:supervisor` (tsc, `--noEmit`), `npm run test:supervisor`
  (`node --experimental-strip-types --test supervisor/test/*.test.ts`). All three
  run in `npm test`, alongside the existing `node --check` + `node --test`. Tests
  are **red-first, deterministic** — drive time via `TestClock`, never wall-clock
  sleeps or `flaky`. Rebuild the committed `supervisor.dist.js` whenever you touch
  `supervisor/src/**` (CI and `prepublishOnly` rebuild it too). `npm test` runs
  `npm run check:bundle` **first** — it rebuilds the bundle from source and
  `git diff`s it against the committed copy, so a stale `supervisor.dist.js`
  **reddens CI** rather than being silently rebuilt later in the same `npm test`
  run; on failure it tells you to run `npm run build:supervisor` and commit the
  result.

### Writing Effect (v4) — read the vendored source first

This repo is AI-agent-edited, and agents write far better idiomatic Effect from
**source** than from docs. Effect source is vendored (as source, for reference)
under `repos/effect`:

- Treat `repos/effect` as **read-only reference**. Prefer its examples/tests over
  generated guesses, and **read `repos/effect/LLMS.md` before writing any Effect
  code**.
- **Do not import from `repos/effect`.** App code imports the normal pinned
  `effect` dependency; the vendored tree is reference only.
- `repos/**` is excluded from editor auto-import/search/watch (`.vscode/settings.json`)
  and is **git-ignored** — populate it with `npm run vendor:effect` (a thin wrapper
  over `git subtree`, pinned to the same `effect` version). Quick-reference notes
  for the modules we lean on live in `agent-patterns/effect-*.md`.



- Each nanobpmn node is the single server binary, configured by env vars:
  `PORT`, `NANOBPMN_NODE_ID`, `NANOBPMN_NODES`, `NANOBPMN_PARTITIONS`,
  `NANOBPMN_RF`, `NANOBPMN_RAFT` (when RF>1), `NANOBPMN_DATA_DIR`,
  `NANOBPMN_WORKSPACE_DIR`.
- Nodes are spawned **detached + unref'd** so they outlive the CLI invocation.
- A JSON state file (`cluster.json`) records `{ nodes:[{id,port,pid,url,dataDir,logFile}], partitions, rf, raft, binary, workspaceDir, ... }`.
- Persistent user settings live in `config.json` (`binary`, `workspaceDir`),
  set via `nano set bin|model-dir` and shown via `nano config`.
  `binaryOverride` (`lib/config.mjs`) reports an override (`set bin` / `NANOBPMN_BINARY`) and whether its file
  exists; a missing one is never reported as "not installed". Tests: `commands/binary-override.test.mjs`.
- Health is the binary's always-on `GET /v2/topology` (200 == reachable).
- Liveness is `process.kill(pid, 0)` (ESRCH == dead, EPERM == alive).
- Stop is SIGTERM → grace window → SIGKILL stragglers.

## Persistent vs ephemeral storage

- **Workspace** (`NANOBPMN_WORKSPACE_DIR`, default `<stateHome>/workspace`) holds
  `models/` and `workers/`. Shared by all nodes; the authoring source of truth.
- **Engine data** (`NANOBPMN_DATA_DIR`, `<stateHome>/data/node-<i>`) is per-node and
  ephemeral (journal/snapshots/spill).
- `nano clean` and `stop --purge` delete engine data; **neither touches the
  workspace** (only `nano clean --workspace` does, explicitly).

## Invariants to preserve

- `start` must refuse to run over a live cluster unless `--force`.
- `start` must pre-flight that target ports are free.
- `start` must point every node at the **same** workspace dir (shared models/workers).
- `stop` must always clear the state file (even on partial failure) so a stale
  marker never permanently blocks future starts.
- `stop` keeps `data/` unless `--purge`; the workspace is never removed by `stop`.
- `clean` must refuse while any node is alive, and must preserve the workspace
  unless `--workspace` is given.
- Single-node (`nano start` with no count) must be byte-equivalent to a normal
  single-node nanobpmn launch (no `NANOBPMN_NODES`, RF=1, no Raft) apart from the
  managed data/workspace dirs.

## Local dev loop

```bash
node --check c8ctl-plugin.js                       # syntax
c8ctl load plugin --from file://$(pwd)             # install
c8ctl help | grep nano                             # verify registration
c8ctl nano start 3 && c8ctl nano status            # smoke test
c8ctl nano stop --purge                            # clean up
```

Requires a built nanobpmn binary (see README "Locating the binary").

## Platform binary packages

The server binary ships per platform as `@nanobpm/c8ctl-plugin-nano-<os>-<arch>`
(optionalDependencies of the root meta-package). `lib/platforms.mjs` is the single
source of truth; `scripts/{build,stamp-optional-deps,publish}-platform-packages.mjs`
and runtime resolution (`platformForHost`) all read it, so adding a target is a
one-row edit there plus a matching cross-compile leg in the Nano BPM CI that
uploads an asset named exactly `PLATFORMS[].asset`.

- **32-bit ARM caveat:** `process.arch` is `'arm'` for *both* armv6 and armv7,
  so those two packages share `os:linux`/`cpu:arm` and npm installs both on any
  ARM32 host. `platformForHost` disambiguates at runtime via the host ARM
  version (`process.config.variables.arm_version`), preferring the exact build
  and falling back to armv6 (which also runs on armv7) when unknown.
- **Bootstrapping a NEW platform package (one-time):** OIDC trusted publishing
  needs the package to already exist on npm, so a brand-new package name must be
  published once with a token before CI can take over. From a clean checkout
  with the real binary assets in `./binaries` (download and verify them with
  `scripts/fetch-binaries.sh jwulf/c8ctl-plugin-nano nanobpmn-binary.json ./binaries`,
  the marker names a release only after the Nano BPM CI has run a
  tagged release):
  ```bash
  npm whoami                                     # be logged in (token/2FA)
  node scripts/build-platform-packages.mjs <version> ./binaries
  cd npm-platforms/@nanobpm/c8ctl-plugin-nano-linux-armv7 && npm publish --access public && cd -
  cd npm-platforms/@nanobpm/c8ctl-plugin-nano-linux-armv6 && npm publish --access public && cd -
  ```
  Then on npmjs.com add a **Trusted Publisher** for each new package pointing at
  `jwulf/c8ctl-plugin-nano` → `release.yml`. After that, `release.yml` publishes
  them via OIDC like every other package. Until the Trusted Publisher exists,
  `publish-platform-packages.mjs` records the package as missing and fails the
  run *without* publishing the root meta-package (so installs never point at a
  version whose platform packages are absent).

## Quality bar before considering work done

- `node --check c8ctl-plugin.js` passes.
- For any change under `supervisor/src/**`: `npm run typecheck:supervisor`,
  `npm run build:supervisor`, and `npm run test:supervisor` all pass, and the
  regenerated `supervisor.dist.js` is committed.
- The plugin loads and `c8ctl nano` prints usage.
- A multi-node `start` → `status` → `stop` cycle leaves no orphan processes and
  no stale state file.

## Pinned toolchains (issue #504, `toolchain-provision.mjs`)

After checkout and before the sandboxed harness starts, a HOST job reads the repo's
toolchain pin files (`TOOLCHAIN_PROVIDERS`; Rust: `rust-toolchain.toml` / legacy
`rust-toolchain` — `channel`, `components`, `targets`) and installs the pin in the
worker, unsandboxed: `rustup toolchain install <channel> --profile minimal` with the
declared components/targets plus `clippy` and `rustfmt`. A present toolchain is skipped; an installed toolchain missing
some components/targets is SHARED, so it is never updated or reinstalled — only the missing
parts are added (`rustup component|target add --toolchain`, `rustInstall`, issue #506).
(`rustup toolchain list` / `component list --installed`); installs are serialised by a
host-wide mkdir lock under `<stateHome>/toolchains/<provider>.lock`. Every value reaching
argv is validated first (`RUST_CHANNEL_RE`: `1.x[.y]`, `stable`, `beta`, `nightly[-YYYY-MM-DD]`).
A failed or invalid pin never blocks the job: the prompt gets a "Pinned toolchain
unavailable" note (`withToolchainNote`), the harness gets `NANO_TOOLCHAIN_UNAVAILABLE`, and
the worker log a warning. Add an ecosystem by adding a provider entry.
After a Rust pin is present/installed, `toolchainStoreLock` resolves the store with
`rustup show home` (worker env, never job/profile/setup env) and puts `RUSTUP_HOME` into the
job's `lockedEnv` (the #431 pattern), so a profile/setup env cannot point the sandboxed agent
at a different store than provisioning used; a diverging profile/setup `RUSTUP_HOME` is warned
and reported (`store-mismatch`) in the note and `NANO_TOOLCHAIN_UNAVAILABLE`, as is a store the
host cannot read (`store-unreadable`). `CARGO_HOME` is not locked (build-env redirects it);
rustup's proxies resolve the toolchain through `RUSTUP_HOME`. The store must stay readable by
the sandbox (nano-coder confines reads of credential dirs, not `~/.rustup`).
`NANO_TOOLCHAIN_PROVISION=off` disables it. Tests: `toolchain-provision.test.mjs`.

**Extra toolchains and cargo tools (issue #555, `provision-manifest.mjs`, `docs/provision-manifest.md`).**
A repo's `.nano/provision.toml` (`[rust] toolchains = [{ channel, components, targets }]`,
`cargo-tools = [...]`) is provisioned right after the pin, with the same validated rustup path
(`rust.lock`), skip-if-installed, failure note/env and off switch. Cargo tools come from the
`CARGO_TOOLS` allowlist only: prebuilt tarball (cargo-nextest: `get.nexte.st`) into
`$CARGO_HOME/bin`, else `cargo install --locked`; skipped when on PATH (`cargo-tools.lock`).
Tests: `provision-manifest.test.mjs`.

## Alire crates (issue #545, `alire-provision.mjs`)

For a HOST job whose workspace has an `alire.toml`, the worker runs `alr` on the host before
the sandboxed harness starts (`planAlireProvision`: `settings --global --set dependencies.shared
false`, `toolchain --select` only when the host has no settings to copy, `update`,
`build --stop-after=post-fetch`), with a PER-JOB `ALIRE_SETTINGS_DIR` (seeded from the host settings, with `toolchain.dir` pinned to the host store `hostToolchainDir` unless the host sets `cache.dir`/`toolchain.dir`;
so the toolchain selection carries over) and `XDG_RUNTIME_DIR`/`TMPDIR` under the job
TMPDIR. Dependencies therefore land in the workspace (`./alire/cache`), never the shared
`~/.local/share/alire` store; the harness gets the same `ALIRE_SETTINGS_DIR`/`XDG_RUNTIME_DIR`.
A missing/unwritable `/dev/shm` on Linux is logged once per job (gnatprove semaphore failures)
and noted in the prompt. Failures never block: prompt note + `NANO_ALIRE_UNAVAILABLE`.
`alr` gets an allowlisted env (`alrHostEnv`: PATH/HOME/locale/proxy, never credentials). `update`/`build --stop-after=post-fetch` run the post-fetch actions of the crate and every dependency, so they run on the host only when the host sets `NANO_ALIRE_ACTIONS=on`; otherwise the private settings/runtime env is still prepared and returned, and the prompt note (`deferred`, naming any `alireTomlRisk` reason) tells the agent to run `alr -n update` in its sandbox; `toolchain --select` is skipped only when the host settings really select a toolchain (`settingsSelectToolchain`). `NANO_ALIRE_PROVISION=off` disables it. Tests: `alire-provision.test.mjs`.

## Orphaned harness commands (issue #407, `lib/orphan-reaper.mjs`)

`killTree` sends `SIGTERM` to the harness process group, then `SIGKILL` after
`NANO_KILL_GRACE_MS` (default 10000; 0 = immediate), so nano-coder can stop the
`setsid` command sessions it started. As a backstop, removing a job run dir or job
TMPDIR (`removeRunTree(..., { killOrphans: true })`) first SIGKILLs every process
whose cwd is inside it (`/proc/*/cwd` on Linux, `lsof -d cwd` elsewhere) and logs
each one as `[cleanup] killed orphan pid …`. `NANO_ORPHAN_REAP=off` disables it.
Tests: `lib/orphan-reaper.test.mjs`.

## Owner watchdog for test-spawned daemons (issue #292, `lib/owner-watchdog.mjs`)

When `C8CTL_NANO_TEST_OWNER_PID` is set (the hermetic test harness stamps its own pid in
`test-support/hermetic-service.mjs`), the supervisor daemon and every worker call
`armOwnerWatchdog()` at startup: a detached watcher (own process group, `owner-watchdog-watcher.mjs`)
SIGKILLs that process by pid once the owner is gone or recycled, after re-verifying the target's
start identity. Probes are three-way (`gone`/`changed`/`unreadable`); `unreadable` retries, never
fails open. No-op without the variable and outside Linux/macOS. The hermetic `after` hook also
removes listener-less control sockets the run left and test temp dirs older than a day.
Tests: `owner-watchdog.test.mjs`.

## `nano work` against a real broker (issues #694, #772)

`work/linked-prompt-broker-e2e.test.mjs` runs `c8ctl nano work` (the pinned `@camunda8/cli`, this checkout as its
plugin) against a disposable engine on a random loopback port: a stub harness must receive the deployed `prompt.md`, read
once through the SDK's typed `getResourceContentBinary`. It skips without a server binary (`NANO_E2E_BINARY` or the
installed platform package) and is required in the "Linked prompt against a real broker" CI job (`NANO_E2E_REQUIRED=1`).
The engine, the isolated c8ctl environment and the skip rule are `startBroker`/`skip` in `test-support/broker-e2e.mjs`;
use them for new tests of this kind (`startEngine` when only the engine is needed).
`work/terminal-resume-broker-e2e.test.mjs` (same CI job) loses a settlement: the worker dies after setting its
AgentInstance to `IDLE`, and the redelivered job must raise an incident without running the harness (issue #250),
unless `NANO_AGENT_RESUME_TERMINAL=rerun` is set.

## Activation pool against a real gateway (issue #627)

`activation-pool-broker-e2e.test.mjs` runs the activation pool through the host SDK (the client c8ctl builds) against a
disposable engine, behind a TCP tap that counts connections and activation requests: long-poll reuse, cancellation,
worker shutdown, and lease recovery when the Effect race is interrupted before, in and after the tick two answers
complete. The Falcon revoke/close crossing is forced, not timed (issue #849): `test-support/falcon-gate.mjs` keeps the engine's
pushed job back until the worker's revoke or close is on the wire. Same skip rule; required in the "Activation pool against a real gateway" CI job. The raw-`fetch` unit
regression stays in `activation-connection-churn.test.mjs`.

## SDK type checking (`npm run typecheck:worker`, issues #686, #712)

The SDK types come from c8ctl itself: `@camunda8/cli` is a **dev** dependency pinned exactly to
the plugin's minimum c8ctl (`c8ctl.minVersion` in package.json, `MIN_C8CTL_FOR_FALCON`), and
`types/c8ctl-sdk.ts` derives `CamundaClient` as
`ReturnType<C8ctlPluginRuntime['createClient']>` (from `@camunda8/cli/runtime`), so the SDK
version always follows c8ctl's own pin — there is no separate SDK dev dependency to drift. At
runtime the client still comes from `globalThis.c8ctl.createClient()`. `sdk-types-pin.test.mjs`
fails when the `@camunda8/cli` pin and `c8ctl.minVersion` disagree (bump both together).
`tsconfig.worker.json` type-checks the `// @ts-check`
modules that call the SDK (`work/linked-prompt.mjs`, `work/recovery-pointer.mjs`,
`work/workspace-checkpoints.mjs`, `work/engine-fetch.mjs`, `supervisor-engine.mjs`,
`agent-resume.mjs`, `work/work-command.mjs`), so a missing or wrong argument fails CI. Type the
injected client with `Pick<CamundaClient, '<method>'>`; `work/work-command.mjs` types the
client it gets from `createClient()` as `CamundaClient` (issue #707). Import both types from `types/c8ctl-sdk.ts`. Put new SDK calls in a
checked module. Unchecked modules that a checked one imports may need a JSDoc `@param` on
options objects (TypeScript otherwise infers them from the destructuring defaults only).
The source-scan guard `work/sdk-consistency.test.mjs` is retired: the type check replaces it.
SDK test fakes are typed too (issue #708): wrap a fake client in `sdkFake({...})` from
`test-support/sdk-fake.mjs` (type `SdkFake` in `types/c8ctl-sdk.ts`: `Partial<CamundaClient>` with the
real parameter types, loose returns; `pendingCancelable` for a never-settling CancelablePromise). Extra
non-SDK members (a `calls` recorder) stay visible on the result; to swap one method later use
`Object.assign(client, sdkFake({ method: … }))`. Every test file that builds an SDK fake is
`// @ts-check` and listed in `tsconfig.worker.json` (issue #762), so a fake cannot accept a call shape
the real SDK rejects. New SDK fakes follow the same pattern.

## Serving-nothing workers and supervisor add/remove/start (issue #333, `work/serving-nothing.mjs`)

A non-`--auto` worker checks (at start, then every 5 min, best effort) whether any job type it polls is a
deployed agent job type. When none is, it logs `SERVING NOTHING` and publishes `servingNothing` on its
activity marker; `supervisor status` shows `serving-nothing (…)` in the JOB cell instead of `idle`.
`supervisor add --instances N` sends N add requests (`addSupervisorInstances`), recovering a dropped
`--instances` from argv. add/remove wait `SUPERVISOR_MUTATION_TIMEOUT_MS` (covers the worker force-stop
backstop). `supervisor start` with no restored workers says why and how to re-add them.
Tests: `work/serving-nothing.test.mjs`.
