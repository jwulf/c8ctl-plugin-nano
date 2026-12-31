# Supervisor secret files and host-mode agents (issue #729)

Host-mode agent harnesses (`sandbox: none`) run as the same OS user as the
supervisor. File mode `0600` therefore does not stop an agent from reading the
supervisor's secret files. The list (`lib/supervisor-secret-files.mjs`,
`supervisorSecretFiles`) is resolved from the live config:

- `<stateHome>/secrets.env` and any configured secrets file (`--secret-resolver file:…`)
- the host-memory key file (`NANO_HOST_MEMORY_KEY_FILE`, else `hostMemory.keyFile`,
  else `<stateHome>/host-memory.key`)
- `config.json`, when it holds an inline `hostMemory.key`

## Which harnesses enforce it

| Harness | Reads of the list blocked? |
| --- | --- |
| nano-coder >= 1.74.0, sandbox on | Yes. The worker passes the list at launch (issue #745); file tools and sandboxed commands both refuse it. |
| nano-coder, older or with its sandbox or `read_confine` off | No. It ignores the list, and the worker warns. |
| copilot, claude, goose, other host commands | No. They have no read confinement the worker can set. |
| container sandboxes (`docker`/`podman`) | Yes: the files are not mounted into the container. |

## How nano-coder gets the list

For every host job the worker resolves the list again from the live config and adds
it to `NANO_CODER_SANDBOX_DENY_READ` in the harness environment. nano-coder adds
those paths to its `[sandbox] deny_read`; the operator's config is not changed. Paths
already in that variable (worker, profile or job env) are kept, and no profile or job
env can remove the worker's. A path containing the list separator (`:`) cannot be
passed, so it is left out and named in the warning.

The variable is set for every host harness, but only a nano-coder that enforces it is
reported as confined. The worker checks, at start and again for each job:

- the installed version (`nano-coder --version`, >= 1.74.0; not checked when
  `NANO_AGENT_CLI_PROBE=off`)
- the executable is the native binary, not a script, which could add `--sandbox off`
- the arguments, read as nano-coder reads them (an unknown one makes the answer unknown)
- the sandbox mode: `--sandbox`, else `NANO_CODER_SANDBOX`, else `[sandbox] mode`,
  else on for headless runs and off on a terminal (`terminal: pty`)
- `[sandbox] read_confine`, which must not be `off`

If any of these fails or can't be determined (for example a wrapper script, a compound
shell command, or a config that is not a regular file or can't be parsed), `nano work` logs a warning with the reason and the files the
harness can read. Each distinct message is logged once per worker.

The npm package installs a launcher script that replaces itself with the native binary on
its first run. Where it can't (a read-only install), the worker keeps warning; point the
profile command at the platform package's `bin/nano-coder` instead. A compiled wrapper
can't be told apart from nano-coder, so don't use one that changes the sandbox settings.

The checks run in the worker, outside any sandbox, so they run and read only what the
worker's and the profile's env select. A job env that changes `PATH`, `HOME`,
`XDG_CONFIG_HOME`, `NANO_CODER_CONFIG`, or a loader or shell start-up variable gets the
warning instead.

On Linux, nano-coder refuses to run sandboxed commands when a denied path lies inside
a directory they can write to. Keep secret files out of agent workspaces and temp
directories.

Keep the host key out of `config.json` (use a key file) and prefer a container
sandbox where agents must not see these files and the harness can't enforce the list.

Tests: `lib/supervisor-secret-files.test.mjs`, `work/read-confinement.test.mjs`, and
`read-confinement.integration.test.mjs` (a real nano-coder child; required in the
"Read confinement" CI job).
