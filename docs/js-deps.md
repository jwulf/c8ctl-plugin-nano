# JS dependencies before the agent starts (`jsDeps`)

When a host job's workspace (its root, or a directory in `jsDeps.dirs` /
`NANO_JS_DEPS_DIRS=a,b`) has `package.json` and a lockfile but no `node_modules`,
the job gets its locked dependencies before it does real work.

## Default: install inside the agent sandbox

By default the worker runs **nothing** on the host. It either restores a cached
`node_modules` (a plain file copy, see below) or appends a "JavaScript dependencies"
section to the job prompt with the exact command for the agent to run inside its
sandbox, for example:

    env -u GITHUB_TOKEN -u GH_TOKEN … -u NODE_OPTIONS COREPACK_ENV_FILE=0 … npm ci --no-audit --no-fund --ignore-scripts

- Lifecycle scripts are always suppressed: `npm ci --ignore-scripts`,
  `pnpm install --frozen-lockfile --ignore-scripts --ignore-pnpmfile`,
  `yarn install --frozen-lockfile --ignore-scripts --no-default-rc`. Yarn 2+ is not
  installed (it runs the repository's `yarnPath` release and plugins).
- No credentials reach the installer: `GITHUB_TOKEN`, `GH_TOKEN`, `GITHUB_PAT`,
  `GH_PAT`, the enterprise variants, `GIT_ASKPASS`, `SSH_AUTH_SOCK`, the job's own
  `authRef` name and `NODE_OPTIONS` are unset with `env -u`; Corepack project config is
  locked off.
- `jsDeps.scripts` / `NANO_JS_DEPS_SCRIPTS` have no effect in this mode.

## Opt-in: install on the host

    { "jsDeps": { "host": true } }          # config.json
    NANO_JS_DEPS_HOST=on                     # or the environment (wins over config)

The worker then runs the installer itself, outside the sandbox, before the harness
starts, with the same flags and a scrubbed environment, and caches the result under
`<stateHome>/js-deps/<hash>` (newest `jsDeps.cacheEntries`, default 8). Only in this
mode can the host enable lifecycle scripts (`jsDeps.scripts: true` or
`NANO_JS_DEPS_SCRIPTS=on`); a repository can never opt in. A repository `.npmrc` that
sets a program-running key skips the install. Failures only warn.

## Other settings

`NANO_JS_DEPS=off` (or `jsDeps.enabled: false`) disables the feature; `jsDeps.timeoutMs`
bounds a host install (default 10 minutes). Not on Windows.

## Crash recovery (issue #529)

While the worker installs or restores a directory's `node_modules` on the host it keeps a
pending marker (`.git/nano-js-deps/pending-<hash>` in the workspace's git dir, or
`.nano-js-deps-pending` beside `node_modules` without one). If the worker is killed mid-install
or mid-restore, the next run sees the marker, removes the partial `node_modules` and installs
(or restores) again instead of treating it as complete. A failed or cancelled install removes its
partial tree only after the installer has exited, so workspace cleanup never races a live
installer. Cache staging directories (`.tmp-*`, `.evict-*`) abandoned by a killed worker are
reclaimed at the start of every host run, before any restore.
