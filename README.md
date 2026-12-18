# minicore-host

> - **Purpose**: Human landing page, quickstart, and top-level documentation index for `minicore-host`.
> - **Baseline**: `0.24.0` · **Updated**: `2026-12-18`
> - **Update when**: Quickstart commands, core capabilities, or top-level doc links change. Keep detailed config/approval rules in `docs/guide.md`.

Multi-agent, multi-session Host backend workspace for MiniCore (7 crates). The
workspace implements [SPEC.md](SPEC.md) (design v4.11.22) with strict owner
boundaries, native durable storage, Session-owned Turn execution,
OpenAI-compatible providers (Chat Completions and Responses SSE/WSS), scoped
workspace/diff queries, native `usage.query` telemetry indexing, and the
owner-bound `agent` delegation tool.

The CLI and embedders share `minicore_host::default_host_builder()`. It combines
native resources with in-process extension packages registered through
`ExtensionRegistry`. Both features are enabled by default: `ext-acp` provides
the ACP driver framework; `ext-agy` adds the Antigravity adapter.
Use [extensions.json](example-config/extensions.json) to toggle packages,
declare `depends_on` or launch trusted protocol v3 processes without rebuilding Host.
Discover tools, hooks, commands, drivers and model providers with `host.extensions`; invoke a
`host` or `session` command with `extension.call`. Frontends own plugin UI.
See [build options and plugin setup](docs/guide.md#extension-features).

## Quick start

Build with Rust stable, selected by `rust-toolchain.toml`.

```sh
cargo build --package minicore-host --release --locked
target/release/minicore-host --config-dir ./config --stdio
```

Start with the [configuration & tool approval guide](docs/guide.md) and the
complete starter template in [example-config/host.json](example-config/host.json).
Prefer `"$ENV_VAR"` credential references instead of literal keys.

## Documentation

| Document | Purpose |
|---|---|
| [docs/rules.md](docs/rules.md) | Authoritative engineering, protocol, error-design, testing & Git rules |
| [SPEC.md](SPEC.md) | Complete normative backend specification |
| [docs/error-codes.md](docs/error-codes.md) | Complete `1xxx–4xxx` error code registry, `FaultDetails`, `CallError` & `diagnostic_id` guide |
| [docs/guide.md](docs/guide.md) | JSON config directory, providers/models, `default_model` fallback & tool approval |
| [docs/architecture.md](docs/architecture.md) | Ownership tree, crate layering, lock boundaries & invariants |
| [docs/development.md](docs/development.md) | Quality gates, test environment caveats, native CI & release packaging |
| [docs/requirements.md](docs/requirements.md) | Active backend feature roadmap & bug tracker |
| [CHANGELOG.md](CHANGELOG.md) | Versioned release history |
| [crates/host/README.md](crates/host/README.md) | Standalone executable CLI, typed client & stdio/WSS transports |

## Local checks

Run `./scripts/check.sh` for whitespace, formatting, strict Clippy, workspace
tests, doctests and strict rustdoc checks. See [docs/development.md](docs/development.md)
for platform prerequisites and CI packaging details.
