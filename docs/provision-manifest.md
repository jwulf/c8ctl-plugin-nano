# Repo-declared extra toolchains and cargo tools (`.nano/provision.toml`)

`rust-toolchain.toml` pins one toolchain, which the worker installs on the host (issue #504).
Some repos also need tools that file cannot declare, and the job sandbox cannot install them
because `~/.rustup` and `~/.cargo` are read-only inside it:

- a **secondary toolchain**, e.g. a pinned nightly used only for `rustfmt` (`make fmt-check`);
- **cargo tools** such as `cargo-nextest`.

Declare them in `.nano/provision.toml` at the repository root:

```toml
[rust]
toolchains = [{ channel = "nightly-2026-06-26", components = ["rustfmt"] }]
cargo-tools = ["cargo-nextest"]
```

Before the harness starts, a host job (with a provisioned workspace) reads the manifest
(`provision-manifest.mjs`) and installs what is missing, outside the sandbox:

- **Toolchains** (`channel` plus optional `components`, `targets`) go through the same validated
  `rustup` path as the pinned toolchain: a missing toolchain is installed with
  `rustup toolchain install <channel> --profile minimal`; an installed one only gets its missing
  components/targets added (it is shared, so it is never updated). Channels must match
  `1.x[.y]`, `stable`, `beta`, `nightly[-YYYY-MM-DD]`.
- **Cargo tools** must be on the allowlist (`CARGO_TOOLS`). A tool already on `PATH` or in
  `$CARGO_HOME/bin` (`~/.cargo/bin`) is skipped. Otherwise the prebuilt release is downloaded
  and unpacked into `~/.cargo/bin`, falling back to `cargo install --locked <crate>`.

  | Tool | Prebuilt installer |
  | --- | --- |
  | `cargo-nextest` | `https://get.nexte.st/latest/<linux\|linux-arm\|mac\|windows-tar>` |

Installs are serialised by the host lock under `<stateHome>/toolchains/` (`rust.lock` for
toolchains, `cargo-tools.lock` for cargo tools). A failed install, an unknown tool or a
malformed manifest never blocks the job: the prompt gets the "Pinned toolchain unavailable"
note, the harness gets `NANO_TOOLCHAIN_UNAVAILABLE`, and the worker logs a warning.

The manifest is read like a pin file: no symlinks (neither `.nano` nor the file), at most
64 KiB. Supported TOML: `[section]` headers, strings, arrays and inline tables; unknown
sections and keys are ignored. `NANO_TOOLCHAIN_PROVISION=off` disables it together with
pinned toolchains. Tests: `provision-manifest.test.mjs`.
