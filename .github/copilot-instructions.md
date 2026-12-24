# Review guide for c8ctl-plugin-nano

This is the one review guide for this repo. Copilot and every nano-workforce reviewer read it.

## What failure means here — always Important
- A wedged or orphaned worker/daemon: a job never completed or failed, an unbounded wait, a process left running after drain or stop.
- Lost or duplicated work: a commit not pushed, a job completed twice, a checkpoint or resume that drops state, a non-atomic state-file write.
- A credential leak or fail-open guard: a token reaching the agent sandbox, a broker shim that lets a denied `gh`/`git` call through, a secret scan that passes an unknown shape.
- A broken upgrade or handover: a supervisor restart or hot upgrade that drops in-flight jobs, or a release that publishes untested binaries.
- A broken plugin contract: the `nano` command, its exports or published `files` no longer load under c8ctl.
- Internal infrastructure (host names, IPs, private URLs) in a public artefact.

## How to report a finding
- Every behaviour claim needs `file:line` evidence and a concrete failing input or scenario.
- If the bug is one instance of a pattern, say so and name the pattern, so the whole class gets fixed.
- Start a style or naming comment with `Nit:`.

## Skip — CI already enforces these
- `npm run lint` (`node --check`), `typecheck:supervisor` and `typecheck:worker` (`tsc`), `check:bundle`.
- `module-structure.test.mjs` (entry line budget, no cycles, `lib/` layering) and `packaging.test.mjs`.
- The `node --test` suite, including the systemd handover and brokered-push integration jobs.
- Conventional Commits (commitlint) and DCO sign-off.
- Generated files (`supervisor.dist.js`, `CHANGELOG.md`, `binaries/`, `npm-platforms/`) and lockfiles (`package-lock.json`).

## Nits
- Style and naming are nits: at most 5 per review, and only on the first review of a PR.
- Nits beyond that cap are declined with a pointer to this guide.

## Re-review
- Review only the delta since your last review.
- Don't re-raise a point already resolved, or declined with a rationale.
