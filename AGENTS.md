# AGENTS.md

> - **Purpose**: AI agent entry point and progressive-disclosure navigation map for `minicore-host`.
> - **Baseline**: `0.14.12` · **Updated**: `2026-12-03`
> - **Update when**: Workspace crate layout, quality-gate commands, doc routes, or non-negotiable rules change. Current package version lives in `Cargo.toml`.

`minicore-host` is the Rust 2024 multi-agent, multi-session backend workspace
(14 crates). It owns execution, Agents, Sessions, providers, built-in tools,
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
| `crates/host-protocol` | Canonical IDs, snapshots, RPC schemas and wire contracts |
| `crates/host-runtime` | Internal model/tool execution primitives (no Host owner deps) |
| `crates/host-config` | `host.json`, `agents/*.json`, `roles/*.json` loader & fallback resolution |
| `crates/host-storage` | Owner-scoped durable JSON/JSONL storage (schema v3) |
| `crates/host-provider` | OpenAI-compatible Chat Completions and Responses (SSE/WSS) adapters |
| `crates/host-core` | Direct owners (`Host` -> `AgentOwner` -> `SessionController`), turns, usage index |
| `crates/host-compaction` | Context compaction planner, summary engine and markers |
| `crates/host-workspace` | Scoped directory listing and live Git status/diff queries |
| `crates/host-local-tools` | Built-in `read`, `write`, `edit`, `bash` tool implementations |
| `crates/host-tools` | Owner-bound `agent` delegation tool, scope isolation and receipts |
| `crates/host-resources` | Production resource builder and tool approval policy wiring |
| `crates/host-transport` | Typed in-process `HostClient`, stdio and WSS/WS transport servers |
| `crates/host-diagnostics` | Structured diagnostics and file/stderr log routing |
| `crates/host-app` | Standalone `minicore-host` CLI executable |

## Documentation (Read On Demand)

| When working on... | Read |
|---|---|
| Quick start, workspace summary & human overview | [README.md](README.md) |
| Normative execution, ownership or protocol semantics | [SPEC.md](SPEC.md) + relevant `crates/<crate>/README.md` |
| Project module overview, ownership tree, lock boundaries & invariants | [docs/architecture.md](docs/architecture.md) ([Module overview](docs/architecture.md#module-overview)) |
| JSON config directory, `default_model` fallback, tool approval | [docs/guide.md](docs/guide.md) |
| Dev standards, testing rules, CI gates, packaging & release | [docs/development.md](docs/development.md) |
| Planned features, roadmap and verified backend bugs | [docs/requirements.md](docs/requirements.md) |
| Release history | [CHANGELOG.md](CHANGELOG.md) |

## Cross-Repo Navigation

MiniCore is organized into three sibling repositories under the same parent directory:
- **Backend (`../minicore-host`)**: this repository (execution, protocol, storage, tools).
- **Terminal Frontend (`../minicore-tui`)**: fullscreen ratatui TUI embedding Host in-process → `../minicore-tui/AGENTS.md` (requirements: `../minicore-tui/docs/requirements.md`).
- **Web Frontend (`../minicore-web`)**: browser client connecting over WSS/WS → `../minicore-web/AGENTS.md`.

Fix backend defects here; never work around Host faults in a frontend. For
cross-repo changes, land and verify `minicore-host` first, then pin the pushed
commit SHA in `minicore-tui/Cargo.toml` (see [docs/development.md](docs/development.md)).

## Non-Negotiable Rules

- Keep direct ownership (`Host -> Agent -> SessionController`); never hold owner
  state locks across I/O or child calls. Accepted work must outlive a caller's wait.
- Keep `host-runtime` free of Host owner dependencies; always use `--locked` and
  preserve pinned dependency revisions.
- No fake success, implicit retries, compatibility shims or secret values in logs,
  RPC responses, fixtures or examples (use `"$ENV_VAR"` in examples).
- Develop on `dev` / topic branches; do not commit, push or tag unless explicitly
  requested. Commit subjects use `type(scope): summary` (English, imperative, no
  trailing period, no co-author trailers); stage explicit paths and never force-push.
- Whenever you modify a document, refresh its header `Baseline` and `Updated`
  date in the same change.
