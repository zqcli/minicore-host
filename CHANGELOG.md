# Changelog

> - **Purpose**: Versioned release history of user- and frontend-visible changes in `minicore-host`.
> - **Baseline**: `0.13.10` · **Updated**: `2026-11-30`
> - **Update when**: Prepend a new version section before tagging or bumping `Cargo.toml`; never rewrite historical release entries.

All notable changes to `minicore-host` are documented in this file.

## 0.13.10 — 2026-11-30

- Load OS system root certificates (`rustls-native-certs`) merged with bundled
  `webpki-roots` across model HTTP/SSE, Responses WebSocket (`wss`), and
  `load_tls_client_config`, with optional per-outbound `ca_cert_file` PEM bundles.
- Add named outbound transport profiles (`network.outbounds.<name>`,
  `network.default_outbound`, and per-provider `outbound` with built-in reserved
  `"direct"`), supporting explicit `http://`, `https://`, `socks5://` and
  `socks5h://` proxies, `no_proxy` bypass lists, `connect_timeout_ms`, and
  `"$ENV_VAR"` indirection across both HTTP/SSE and Responses WSS while ignoring
  ambient process proxy environment variables.
- Support optional custom model request `headers` on `providers.<key>` and
  `models[]` in both Map (`{"Key": "$ENV"}`) and key-omitted List
  (`["Key: Value", "$RAW_HEADER_ENV"]`) forms, merging provider then model
  headers with case-insensitive overwrite on matching names, append on distinct
  names, framing-header protection, and sensitive value redaction.
- Exclude all `"$ENV_VAR"` names referenced by `network.outbounds` and `headers`
  from local `bash` tool subprocess environments (`ToolEnvironmentExclusions`),
  keeping local tools direct while `agent` subagent model turns naturally follow
  each child Session's configured model provider outbound.

## 0.13.9 — 2026-11-29

- Retain completed temporary (`memory`) delegated child Sessions across two
  bounded layers instead of reclaiming them immediately at child Turn completion:
  - Cascade reclamation when the owning delegation root Session closes or is
    deleted (`scope.rs` / `collaboration.rs`).
  - Bound resident settled temporary children globally via a 64-entry LRU
    (`MAX_RETAINED_TEMPORARY_CHILDREN = 64`), keeping post-Turn child transcripts
    and details inspectable from frontends while preserving bounded terminal
    receipts once evicted.

## 0.13.8 — 2026-11-29

- Add demand-paged conversation trees and independent Session copies
  (`session.tree.get`, `session.tree.select`, `session.fork`), backed by an
  on-demand tree index (`host-storage/src/tree_index.rs`) and isolated branch
  observations.
- Align repository documentation to the unified `4 + 4` progressive-disclosure
  layout (`AGENTS.md`, `README.md`, `SPEC.md`, `CHANGELOG.md`, and
  `docs/{guide,architecture,development,requirements}.md`) with cross-repo
  navigation to sibling MiniCore repositories.
- Remove obsolete historical task folders (`tasks/`), `PROJECT.md` and one-off
  validation JSON/handoff artifacts from `docs/`; update `scripts/package-release.py`
  to bundle `CHANGELOG.md` and `docs/guide.md`.

## 0.13.6 — 2026-11-29

- Retain Session tool file writes outside the workspace in the session edit
  journal and reuse validated cold history pages for faster pagination.

## 0.13.5 — 2026-11-28

- Support optional `default_model` in `host.json` and automatic 3-level
  default-model fallback (Agent `session_defaults.model` → Host `default_model`
  → first configured model in `models`) on startup and reload for open persisted
  Sessions whose saved model was removed or renamed, adjusting incompatible
  `reasoning` and non-Responses `web_search` settings while leaving valid and
  closed Sessions untouched.
- Upgrade `agent` delegation tool orchestration (`F1`):
  - Add `target: { kind: "parent" }` and enforce strict delegation-scope routing
    isolation blocking `agent_default` and cross-scope sends (`H7`).
  - Add batch `inspect(target: { kind: "children" })` (`H3`) and retain bounded
    terminal receipts (`lifecycle: "closed"`, `ephemeral_released: true`) for
    released `memory` children instead of returning `AGENT_SESSION_NOT_FOUND` (`H2`).
  - Add root-scope active child cap (`MAX_SCOPE_ACTIVE_CHILDREN = 12`, `H4`),
    member spawn permission enforcement (`H9`), and `wait(mode: "any" | "all", targets)`
    preserving user `Steer` wake-up priority (`H10`).
- Add read-only `usage.query` protocol method, `HostClient::usage_query`,
  incremental derived index (`data_root/usage/index.json`) and durable ephemeral
  memory-task ledger (`data_root/usage/ephemeral.jsonl`), exposing only
  `provider · api_key_env` names (never secret values).
- Expose per-response `model` and wall-clock `timing` (`first_token_ms`,
  `duration_ms`) on `ModelResponseData`.

## 0.13.2 — 2026-11-28

- Consolidate session configuration update entries and pair validation with
  `minicore-tui 0.13.2`.

## 0.13.0 — 2026-11-28

- Simplify internal Host/Runtime API boundaries while preserving SPEC v4.11.13
  wire and storage format v3 compatibility.

## 0.12.18 — 2026-11-26

- Split named `providers` from `models` in `host.json`; default Responses
  upstream streaming to SSE with opt-in `stream: "wss"`.
- Add opt-in `workspace.list` file metadata and bounded first-user Session
  previews in catalogs without reading history on catalog queries.
