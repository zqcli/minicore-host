# minicore-host

> - **Purpose**: Human landing page, quickstart, and top-level documentation index for `minicore-host`.
> - **Baseline**: `0.28.0` · **Updated**: `2026-12-30`
> - **Update when**: Quickstart commands, core capabilities, or top-level doc links change. Keep detailed config/approval rules in `docs/guide.md`.

Multi-agent, multi-session Host backend workspace for MiniCore (5 crates). The
workspace implements the [0.28.0 specification](SPEC.md) with strict owner
boundaries, native durable storage, Session-owned Turn execution,
OpenAI-compatible providers (Chat Completions and Responses SSE/WSS), scoped
workspace/diff queries, native `usage.query` telemetry indexing, and
[cross-Session collaboration](docs/guide.md#cross-session-collaboration).
Use the `agent` tool to create a Session, send ordinary messages, or delegate
a single Turn to an existing Session. Track execution and result delivery
separately with `session.delegations`.

Host owns Sessions directly. Keep a stable Session ID while changing Agent,
model or workspace independently. [Preview a rebind](docs/guide.md#switching-agents)
to check model compatibility and whether history may cross backends.

The CLI and embedders share `minicore_host::default_host_builder()`. It provides
native resources with no pre-registered extension packages. Embedders can add
an `ExtensionPackage` with `with_extension()`. For Antigravity, [install the
standalone adapter](docs/guide.md#extension-features) from `minicore-extension`.
Protocol v4 process drivers, including `minicore-ext-agy serve`, must declare
[strict recovery](SPEC.md#本机进程协议与权限) and durable resume at initialization.
Use [extensions.json](example-config/extensions.json) to toggle packages,
declare `depends_on` or launch trusted protocol v4 processes without rebuilding Host.
Discover tools, hooks, commands, drivers and model providers with `host.extensions`; invoke a
`host` or `session` command with `extension.call`. Frontends own plugin UI.
See [plugin setup](docs/guide.md#extension-features).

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
