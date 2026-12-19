# Development, Testing & Release Guide

> - **Purpose**: Operational playbook for quality gates, test environment caveats, native CI setup, and paired Host-TUI release packaging. Engineering rules live in [docs/rules.md](rules.md).
> - **Baseline**: `0.26.2` · **Updated**: `2026-12-19`
> - **Update when**: Quality-gate commands, test environment caveats, CI jobs, or release/packaging steps change.

## Table of Contents

- [Quality gates & test environment notes](#quality-gates--test-environment-notes)
- [Native CI & platform prerequisites](#native-ci--platform-prerequisites)
- [Release packaging & cross-repo pairing](#release-packaging--cross-repo-pairing)

---

> [!IMPORTANT]
> All engineering, protocol, error-design, ownership, testing, Git, and documentation rules are consolidated in **[docs/rules.md](rules.md)**. This guide covers commands, environment caveats, CI, and release procedures only.

## Quality gates & test environment notes

Rust stable is selected in `rust-toolchain.toml`. Run `rustup update stable`
to update an existing installation, then run the full local gate:

```sh
./scripts/check.sh
```

Individual commands (always pass `--locked`):

```sh
./scripts/check-whitespace.sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked
cargo test --workspace --doc --locked
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --locked
```

The Host workspace tests cover native assembly and process plugins. Run ACP
and Antigravity integration tests in the separate `minicore-extension` repository.

### Test environment notes

- **Counting test cases**: Use `cargo test --workspace --all-targets --locked -- --list`;
  nested storage subprocess probe output is not an extra test case.
- **macOS open-file limit**: Raise `ulimit -n 8192` before running the full
  workspace test suite on macOS to avoid `EMFILE` (`Too many open files`).
- **Running tests as `root` on Linux**: `owner_diagnostics::lifecycle::accepted_partial_creation_survives_dropped_wait_and_reports_actual_default_save_failure`
  relies on `chmod 0500` returning `PermissionDenied`, which Linux `root`
  bypasses (`CAP_DAC_OVERRIDE`). Run tests as a non-root user (as CI does), or
  note that specific skip if verifying in a root build container.
- **Test-only storage inspection**: Cross-crate corruption/mapping fixtures live
  behind `minicore-host-core`'s non-default `test-support` feature (dev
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
  checks. See [crates/host-core/README.md](../crates/host-core/README.md).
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
`crates/*/README.md` (all 5 workspace crates),
`README.md`, `SPEC.md`, `CHANGELOG.md` and `docs/guide.md`,
runs a native `--help` smoke check (asserting empty stdout and usage on stderr),
verifies archive contents and SHA-256 hashes, and preserves `0755` executable
bits on Unix.

### Paired release with `minicore-tui`

1. Bump workspace version and internal crate dependency pins in `Cargo.toml`;
   update `Cargo.lock`, `CHANGELOG.md`, and affected docs.
2. Pass full checks, then (once authorized) commit and push `minicore-host` to `origin`.
3. Pin `../minicore-extension` to that Host revision, refresh its lockfile and
   verify the v4 integration. Publish only with explicit authorization.
4. In `../minicore-tui`, pin `minicore-ext-agy` to the matching published Extension
   revision and all 5 direct `minicore-host*` dependencies in `Cargo.toml`
   (`minicore-host`, `minicore-host-core`, `minicore-host-protocol`, `minicore-host-runtime`,
   `minicore-host-provider`) to the exact pushed `minicore-host` commit SHA (never commit
   local `[patch]` overrides), refresh `Cargo.lock` against GitHub, pass full TUI checks,
   and push `minicore-tui` only with explicit authorization.
