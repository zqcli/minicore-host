# Development, Testing & Release Guide

> - **Purpose**: Team engineering standards, quality gates, testing rules, native CI setup, and paired Host-TUI release packaging workflow.
> - **Baseline**: `0.15.5` · **Updated**: `2026-12-04`
> - **Update when**: Team workflow conventions, CI gates, test environment caveats, or release/packaging steps change.

## Table of Contents

- [Team engineering & handover standards](#team-engineering--handover-standards)
- [Quality gates & testing rules](#quality-gates--testing-rules)
- [Native CI & platform prerequisites](#native-ci--platform-prerequisites)
- [Release packaging & cross-repo pairing](#release-packaging--cross-repo-pairing)

---

## Team engineering & handover standards

All contributors and coding agents follow these working standards so handovers
stay predictable across sessions and repositories:

1. **Design first for non-trivial changes**: Before modifying protocol schemas,
   persistence formats, configuration rules or ownership invariants, outline the
   design trade-offs and confirm key decisions first.
2. **Strict repository ownership (fix root causes, never work around)**:
   Backend execution, protocol, storage and delegation bugs are fixed in
   `minicore-host`. Frontends must never fabricate Host state or add local
   workarounds. Leave unrelated sibling repositories untouched unless explicitly
   in scope.
3. **Protect persisted data without legacy schema shims**: Never corrupt or
   silently rewrite valid persisted Sessions, while avoiding legacy config
   aliases, deprecated wire variants or migration layers — reject unsupported
   formats explicitly (see [SPEC.md](../SPEC.md) Rule 4).
4. **Hard verification gate & clean builders**: Every change must pass
   formatting, strict Clippy, workspace tests and strict rustdoc using
   `--locked` before handoff or push. Document any check that could not run
   (e.g. root-user permission tests) and clean temporary remote `target/`
   artifacts after verification.
5. **Controlled Git, paired releases & green CI**: Keep changes in the local
   working tree until explicitly asked to commit, push or tag. Before pushing,
   run `git fetch` to verify upstream has no newer commits. Commit subjects use
   `type(scope): summary` (English, lowercase, imperative, no trailing period,
   no co-author trailers); stage explicit paths and never force-push or commit
   build outputs, temporary files or credentials. For cross-repo changes, land
   and push `minicore-host` first, pin the exact commit SHA in `minicore-tui`,
   and confirm all CI jobs pass across both repositories.
6. **Progressive-disclosure docs kept in sync**: Keep `AGENTS.md` concise as
   the navigation map, give every doc a `Purpose` / `Baseline` / `Updated` /
   `Update when` header, omit version numbers from filenames, remove obsolete
   archive/task docs, and update [SPEC.md](../SPEC.md), [docs/guide.md](guide.md),
   [docs/architecture.md](architecture.md), [docs/requirements.md](requirements.md)
   and [CHANGELOG.md](../CHANGELOG.md) in the same logical change.

## Quality gates & testing rules

Rust stable is selected in `rust-toolchain.toml`. Run `rustup update stable`
to update an existing installation, then run the full local gate:

```sh
./scripts/check.sh
```

Individual commands (always pass `--locked`):

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
cargo test --workspace --doc --locked
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --locked
```

### Testing rules

- **Real owners, named doubles**: Production behavior tests use real `Host`,
  `AgentOwner`, `SessionController`, storage and `host-runtime` primitives.
  Only model/HTTP/resource boundaries may use explicitly named controllable
  doubles; never present fixture tests as live-provider or frontend validation.
- **Synchronize with gates and events, not `sleep`**.
- **Counting test cases**: Use `cargo test --workspace --all-targets --locked -- --list`;
  nested storage subprocess probe output is not an extra test case.
- **Running tests as `root` on Linux**: `owner_diagnostics::lifecycle::accepted_partial_creation_survives_dropped_wait_and_reports_actual_default_save_failure`
  relies on `chmod 0500` returning `PermissionDenied`, which Linux `root`
  bypasses (`CAP_DAC_OVERRIDE`). Run tests as a non-root user (as CI does), or
  note that specific skip if verifying in a root build container.
- **Test-only storage inspection**: Cross-crate corruption/mapping fixtures live
  behind `minicore-host-storage`'s non-default `test-support` feature (dev
  dependencies only; never enabled in release builds).

## Native CI & platform prerequisites

The [CI workflow](../.github/workflows/ci.yml) runs on branch pushes, `v*` tag
pushes, pull requests and manual dispatch. It resolves Rust stable once per
workflow. Quality, native tests and packaging use that exact release with the
committed `Cargo.lock`:

- **Quality job (`ubuntu-24.04`)**: runs full `scripts/check.sh` with full Git
  history (`fetch-depth: 0`) for committed whitespace checks.
- **Other native test jobs**: `macos-15` (ARM64), `macos-15-intel` (x64), and
  `windows-2025` (x64). Windows also runs storage and Host process contracts as
  a standard non-admin user, reusing the workspace test executables.
- **Minimum Rust**: a separate, compile-only Linux job checks the workspace
  and test targets on Rust `1.90.0`, matching the declared `rust-version`.
- **Packaging**: all four native packages depend on the quality, platform
  test, and minimum-compiler checks.
- **CI resource control**: CI disables incremental compilation and debug symbols
  in dev/test profiles to keep disk and linker memory bounded on clean runners.

### Platform prerequisites

- **Unix storage**: real file/directory `fsync`, atomic same-directory rename
  and advisory file locks.
- **Windows storage**: local NTFS with real volume, file identity and ACL
  checks. See [crates/host-storage/README.md](../crates/host-storage/README.md).
- **Bash tool**: `/bin/bash` on Unix; native Git Bash on Windows bound to a
  Windows Job Object with completion monitoring.

## Release packaging & cross-repo pairing

Host and Runtime compile into one single executable (`minicore-host` /
`minicore-host.exe`):

```sh
cargo build --package minicore-host --release --locked --target <target>
```

| Runner | Target | Archive |
| --- | --- | --- |
| `ubuntu-24.04` | `x86_64-unknown-linux-gnu` | `.tar.gz` |
| `macos-15` | `aarch64-apple-darwin` | `.tar.gz` |
| `macos-15-intel` | `x86_64-apple-darwin` | `.tar.gz` |
| `windows-2025` | `x86_64-pc-windows-msvc` | `.zip` |

`scripts/package-release.py` stages `bin/minicore-host`, `example-config/`,
`crates/*/README.md`, `README.md`, `SPEC.md`, `CHANGELOG.md` and `docs/guide.md`,
runs a native `--help` smoke check (asserting empty stdout and usage on stderr),
verifies archive contents and SHA-256 hashes, and preserves `0755` executable
bits on Unix.

### Paired release with `minicore-tui`

1. Bump workspace version in `Cargo.toml` and exact protocol pin in
   `crates/host-storage/Cargo.toml`; update `Cargo.lock` and `CHANGELOG.md`.
2. Pass full checks, commit and push `minicore-host` `dev` to `origin`.
3. In `../minicore-tui`, pin all `minicore-host-*` dependencies in `Cargo.toml`
   to the exact pushed `minicore-host` commit SHA (never commit local `[patch]`
   overrides), refresh `Cargo.lock` against GitHub, pass full TUI checks and
   push `minicore-tui`.
