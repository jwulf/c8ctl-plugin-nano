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
| nano-coder | Not yet. Its `[sandbox] deny_read` can enforce it, but there is no launch-time option to add paths without rewriting the operator's config. Requested in nanobpm/nano-coder#620. |
| copilot, claude, goose, other host commands | No. They have no read confinement the worker can set. |
| container sandboxes (`docker`/`podman`) | Yes: the files are not mounted into the container. |

Until a harness can enforce the list, `nano work` logs one warning at start
naming the files a host-mode harness can read. Keep the host key out of
`config.json` (use a key file) and prefer a container sandbox where agents must
not see these files.
