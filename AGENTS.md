# AGENTS.md

> - **Purpose**: AI agent entry point and progressive-disclosure navigation map for `minicore-host`.
> - **Baseline**: `0.27.1` · **Updated**: `2026-12-29`
> - **Update when**: Workspace crate layout, quality-gate commands, doc routes, or non-negotiable rules change. Current package version lives in `Cargo.toml`.

`minicore-host` is the Rust 2024 multi-agent, multi-session backend workspace
(5 crates). It owns execution, Agents, Sessions, providers, built-in tools,
credentials, durable storage, compaction, workspace queries, usage indexing and
WSS/stdio transports. Current package version and Rust toolchain live in
`Cargo.toml` and `rust-toolchain.toml`.

## Commands

- Full quality gate: `./scripts/check.sh`
- Format: `cargo fmt --all -- --check`
- Lint: `cargo clippy --workspace --all-targets --locked -- -D warnings`
- Test: `cargo test --workspace --all-targets --locked`
- Docs: `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked`

## Workspace Map

| Crate | Responsibility (see crate `README.md` for details) |
|---|---|
| `crates/host-protocol` | Shared JSON-RPC envelopes (`src/rpc.rs`), canonical IDs, snapshots, sanitized `HostConfigDescription` & `UsageQuery*` and `ExtensionCall*` DTOs, 61 resource RPCs, embedded-`target` request/receipt contracts, and `Fault`/`CallError` (82 registered `FaultKind` leaves) |
| `crates/host-runtime` | Shared bounded frame I/O (`src/framing.rs`), stateless model/tool execution primitives and structured `diagnostics` pipeline (`diagnostic_events!`, no Host owner deps) |
| `crates/host-provider` | OpenAI-compatible Chat Completions and Responses (SSE/WSS) adapters, coarse HTTP-status error classification, and shared rustls root-store / proxy validators |
| `crates/host-core` | Direct owners (`Host` -> `AgentOwner` and `SessionController` with decomposed `session/` sub-modules: `transcript/`, `runner/`, `live_output/`, `compactor/`, `query/`, `diagnostics/`), `control/`, `config/`, `storage/`, `compaction/`, `workspace/`, `local_tools/` (`read`, `write`, `edit`, `apply_patch`, `bash`), `collaboration/` (Host-owned `CollaborationRegistry`, cross-Session messaging, delegation & `agent` tool), `hooks/`, `extensions/`, `runtime_resources/`, and single-ledger event-push `usage/` (`usage/index.json` schema v8) |
| `crates/host` | Shared `default_host_builder()`, typed in-process `HostClient`/`SessionClient`, stdio JSON-RPC, authenticated `serve_wss`/`serve_ws` (`MAX_PREAUTH_WIRE_BYTES = 64 KiB`), and standalone `minicore-host` CLI executable |

In `crates/host-core/src/`, `extensions/mod.rs` defines the `ModelProvider` SPI.
`runtime_resources/model.rs` binds prepared models, `runtime_resources/outbound.rs`
prepares HTTP transports and headers, `runtime_resources/prompt.rs` builds native
prompts, and `runtime_resources/external_agent.rs` binds external Turns and compaction.
`extensions/process/adapters.rs` enforces strict recovery for v4 process drivers;
`extensions/process/transport.rs` separates inspection, Turn and general request slots.
`history_tool.rs` implements read-only `find_history`; `session/history_projection/mod.rs`
defines the active-route projection shared with external history handoff.

## Documentation (Read On Demand)

| When working on... | Read |
|---|---|
| Engineering, protocol, error-design, testing & Git rules (read before non-trivial work) | [docs/rules.md](docs/rules.md) |
| Evidence and follow-ups for redundant validation, projection, copying or persistence | [docs/redundancy-review.md](docs/redundancy-review.md) |
| Quick start, workspace summary & human overview | [README.md](README.md) |
| Normative execution, ownership or protocol semantics | [SPEC.md](SPEC.md) + relevant `crates/<crate>/README.md` |
| Error codes (`1xxx–4xxx`), `FaultDetails`, `CallError` & `diagnostic_id` | [docs/error-codes.md](docs/error-codes.md) |
| Project module overview, ownership tree, lock boundaries & invariants | [docs/architecture.md](docs/architecture.md) ([Module overview](docs/architecture.md#module-overview)) |
| JSON config directory, `default_model` fallback, tool approval | [docs/guide.md](docs/guide.md) |
| `extensions.json`, generation leases, `extension.call`, process protocol v4, drivers and model providers | [Extension features](docs/guide.md#extension-features), [architecture](docs/architecture.md#extension-lifecycle), [wire contract](SPEC.md#本机进程协议与权限) |
| Quality-gate commands, CI setup, platform prerequisites & release packaging | [docs/development.md](docs/development.md) |
| Planned features, roadmap and verified backend bugs | [docs/requirements.md](docs/requirements.md) |
| Release history | [CHANGELOG.md](CHANGELOG.md) |

## Cross-Repo Navigation

MiniCore is organized into four sibling repositories under the same parent directory:
- **Backend (`../minicore-host`)**: this repository (execution, protocol, storage, tools).
- **Extensions (`../minicore-extension`)**: ACP driver framework and standalone `minicore-ext-agy serve` process. Host and TUI use protocol v4 via `extensions.json`; neither pins the adapter. See [installation](docs/guide.md#extension-features).
- **Terminal Frontend (`../minicore-tui`)**: fullscreen ratatui TUI embedding Host in-process → `../minicore-tui/AGENTS.md` (requirements: `../minicore-tui/docs/requirements.md`).
- **Web Frontend (`../minicore-web`)**: browser client connecting over WSS/WS → `../minicore-web/AGENTS.md`.

Fix backend defects here; never work around Host faults in a frontend. For
cross-repo changes, land and verify `minicore-host` first, then pin the pushed
commit SHA in `minicore-tui/Cargo.toml` (see [docs/development.md](docs/development.md)).

## Hard Red Lines (Full Rules: [docs/rules.md](docs/rules.md))

- Follow [docs/rules.md](docs/rules.md) for all engineering, protocol-benchmarking, error-design, ownership and verification rules.
- Always use `--locked`; keep `host-runtime` free of Host owner dependencies; never hold owner state locks across I/O or child calls.
- No fake success, implicit retries, legacy compatibility shims, or real credentials in code, logs, RPC responses, fixtures, or examples (use `"$ENV_VAR"`).
- Do not commit, push, or tag unless explicitly requested (`type(scope): summary`, stage explicit paths, never force-push).
- Update [docs/error-codes.md](docs/error-codes.md) in the same change as any `FaultKind` / `FaultDetails` / `CallError` change, and refresh `Baseline` and `Updated` headers on any edited doc.
