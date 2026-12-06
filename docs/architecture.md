# Architecture

> - **Purpose**: Workspace module overview, direct ownership hierarchy, crate layering, concurrency boundaries, and core execution invariants.
> - **Baseline**: `0.15.11` · **Updated**: `2026-12-06`
> - **Update when**: Adding/splitting crates or major modules, changing lock/ownership boundaries, storage schema, or execution/compaction/usage architecture.

## Table of Contents

- [Module overview](#module-overview)
- [Ownership hierarchy](#ownership-hierarchy)
- [Crate layering](#crate-layering)
- [Concurrency & lock boundaries](#concurrency--lock-boundaries)
- [Turn execution, compaction & delegation](#turn-execution-compaction--delegation)
- [Usage telemetry index](#usage-telemetry-index)
- [Security & credential boundaries](#security--credential-boundaries)

---

## Module overview

High-level map of the workspace crates, key internal modules, and tooling scripts (consult each `crates/<crate>/README.md` for deeper crate contracts):

| Area / Crate | Key modules & files | Role |
|---|---|---|
| [`crates/host-protocol`](../crates/host-protocol/README.md) | `id.rs`, `rpc.rs`, `ownership.rs`, `message.rs`, `session_tree.rs`, `interaction.rs`, `compaction.rs`, `config.rs`, `fault.rs` | Canonical IDs, snapshots, RPC wire schemas (incl. paged tree & fork), receipts and fault contracts ([error codes](error-codes.md)) |
| [`crates/host-runtime`](../crates/host-runtime/README.md) | `execution.rs`, `model/`, `tools/`, `history.rs`, `prompt.rs`, `interaction.rs` | Stateless model/tool execution primitives (no Host owner deps) |
| [`crates/host-config`](../crates/host-config/README.md) | `directory.rs`, `host.rs`, `provider_file.rs`, `paths.rs`, `scaffold.rs` | `host.json`, `agents/*.json`, `roles/*.json` parsing, `default_model` fallback & scaffolding |
| [`crates/host-storage`](../crates/host-storage/README.md) | `filesystem.rs`, `journal/`, `tree.rs`, `tree_index.rs`, `objects.rs`, `records.rs`, `compaction.rs`, `strict_json.rs` | Schema v3 atomic JSON/JSONL persistence, demand-paged tree index and exclusive OS data-root leases |
| [`crates/host-provider`](../crates/host-provider/README.md) | `request/`, `responses/`, `sse.rs`, `stream.rs`, `config.rs`, `error.rs` | OpenAI-compatible Chat Completions & Responses (SSE/WSS) adapters |
| [`crates/host-core`](../crates/host-core/README.md) | `host/`, `agent/`, `session/` (`tree.rs`, `history.rs`), `session_tree.rs`, `backend/`, `configuration/`, `query/`, `collaboration.rs`, `usage.rs`, `persistence.rs` | Direct owners (`Host -> AgentOwner -> SessionController`), Turn driver, conversation trees & fork, reload, delegation and `usage.query` index |
| [`crates/host-compaction`](../crates/host-compaction/README.md) | planner & summary modules | Context compaction planner, summary generation and durable markers |
| [`crates/host-workspace`](../crates/host-workspace/README.md) | `edits.rs`, workspace listing & Git diff modules | Scoped directory listing (`workspace.list`), live Git status/diff queries and session file-edit journal |
| [`crates/host-local-tools`](../crates/host-local-tools/README.md) | `files/`, `patch/`, `command/`, `scope.rs`, `schema.rs` | Built-in `read`, `write`, `edit`, `bash` tools with workspace scope checks |
| [`crates/host-tools`](../crates/host-tools/README.md) | `tool.rs`, `core_adapter/`, `scope.rs`, `registry.rs`, `action.rs` | Owner-bound `agent` delegation tool, budget/scope isolation and receipts |
| [`crates/host-resources`](../crates/host-resources/README.md) | production resource builder & policy wiring | Wires providers, built-in tools and `ToolPolicy` approval into a runnable Host |
| [`crates/host-transport`](../crates/host-transport/README.md) | `client/`, `rpc/`, `wss.rs`, `operations.rs`, `deadline.rs` | Typed `HostClient::in_process`, stdio JSON-RPC and WSS/WS servers |
| [`crates/host-diagnostics`](../crates/host-diagnostics/README.md) | structured logging & sink routing | Secret-safe structured diagnostics and file/stderr log targets |
| [`crates/host-app`](../crates/host-app/README.md) | `main.rs`, `cli.rs`, `process.rs`, `signals.rs`, `transport.rs` | Standalone `minicore-host` CLI process, signal handling and graceful shutdown |
| `scripts/` | `check.sh`, `check-whitespace.sh`, `package-release.py`, `windows-user-tests.ps1`, perf scripts | Local quality gates, release archive packaging and benchmark helpers |

## Ownership hierarchy

MiniCore Host enforces strict direct ownership with zero cross-layer mutation
shortcuts:

```text
Host
 └── AgentOwner (1..N, persistent or memory)
      └── SessionController (0..N, persistent or memory)
           ├── Turn driver (single active public Turn per Session)
           ├── Input queues (next-step steer / next-turn follow-up)
           ├── Durable storage handles (session.json + history.jsonl)
           └── Delegation scope & bounded terminal receipts
```

- **Host** owns the incarnation identity, bound configuration directory,
  credential environment names, shared provider/tool resource graph, graceful &
  force shutdown barriers, and the derived `usage` index.
- **AgentOwner** owns Agent metadata, default Session binding, and child
  Session registry.
- **SessionController** owns the full Turn lifecycle, builds complete model
  requests, drives internal continuation loops directly through `host-runtime`
  model/tool primitives, and serializes persistence checkpoints.

## Crate layering

Dependencies flow strictly downward (cycles are forbidden):

1. **Contracts & primitives**: `host-protocol` (canonical wire/storage types),
   `host-runtime` (stateless model/tool execution primitives; never depends on
   Host owner crates), `host-diagnostics`.
2. **Infrastructure**: `host-config`, `host-storage` (schema v3 atomic files &
   exclusive OS data-root leases), `host-provider` (OpenAI Chat Completions &
   Responses SSE/WSS), `host-workspace` (scoped file list & Git diff),
   `host-compaction`.
3. **Owners & tools**: `host-core` (`Host`, `AgentOwner`, `SessionController`,
   `usage` aggregation), `host-local-tools` (`read`, `write`, `edit`, `bash`),
   `host-tools` (owner-bound `agent` delegation tool & scope isolation),
   `host-resources` (production builder + `ToolPolicy` wiring).
4. **Transport & CLI**: `host-transport` (`HostClient::in_process`, stdio,
   WSS/WS servers), `host-app` (`minicore-host` binary).

Consult each crate's `crates/<crate>/README.md` for module-level contracts and
[SPEC.md](../SPEC.md) for the complete normative baseline.

## Concurrency & lock boundaries

- **Never hold owner state mutexes across I/O, disk commits, network requests or
  child owner calls.** Snapshot required state under lock, drop the guard, run
  the async/disk operation, then re-acquire and commit with revision checks.
- **Accepted work outlives caller waits**: disconnecting a client, dropping a
  future, or cancelling a waiter never silently aborts an accepted metadata
  save, history write, reload or Turn finalization.
- **Independent revisions**: controller/config revisions and runner/load
  revisions advance independently; stale Turn or interaction results never
  replace newer active state.
- **Truthful receipts**: mutation receipts confirm admission or real completion,
  never synthetic success. `PersistenceState::Persisted` alone means durably
  saved on disk.

## Turn execution, compaction & delegation

- A public Turn freezes its effective model, reasoning, tools, approval policy,
  Role/Agent instructions and workspace at Turn start.
- Ordinary and compaction model calls share transport safety and explicit
  deadlines; transient retries occur only before output begins. Compaction
  utility requests explicitly set `WebSearchMode::Off`, produce structured
  iterative handoff summaries where newer turns/steering supersede earlier
  goals, and carry turn-scoped source-aware `ContinuationHint` directives
  (preserving continuation framing across repeated mid-turn compactions while
  filtering out `[delegation result]` and peer chatter).
- The `agent` delegation tool binds strictly to the calling root delegation
  scope:
  - `send(target: { kind: "parent" })` resolves the exact parent Session;
    `agent_default` and cross-scope targets are rejected inside delegated scopes.
  - `inspect(target: { kind: "team" })` returns active and settled scope members;
    released `memory` children retain bounded terminal receipts
    (`lifecycle: "closed"`, `ephemeral_released: true`).
  - `wait(timeout_ms?, members?)` blocks cleanly and wakes immediately on any
    consumable `Steer` input (human or agent), watched member settlement, or
    timeout while returning live `children` summaries.
  - Each root scope enforces a single Host `max_active_team_members` ceiling
    (default 12). Authorized Leads share that pool with the root; the scope
    reserves capacity before creation or admission and reports it in team
    inspection. `allow_delegation` grants permission, not a separate quota.
  - `Host::session_pause` halts active Turns at their next safe step boundary
    and cascades `PauseReason::ParentPaused` recursively to open delegated
    descendants (with newly registered delegations under a paused parent
    inheriting `ParentPaused`). `Host::session_resume` clears `ParentPaused` on
    descendants while preserving any explicitly paused (`PauseReason::Explicit`)
    child or subtree; directly resuming a `ParentPaused` child unpauses it.

## Usage telemetry index

`Host::usage_query` (`usage.query` RPC) owns all cross-session and scoped
delegation-tree aggregation:
- Maintains an incremental derived index at `<data-root>/usage/index.json`
  (schema v2, tracking per-session `last_activity_ms`, `scanned_records`,
  `delegated_by`, `delegation_root`, `member_name`, `messages`, and per-tool
  `by_tool` counts) plus a durable ephemeral ledger at
  `<data-root>/usage/ephemeral.jsonl` recorded before memory retirement or explicit
  Session deletion. Deleted records contribute only to unscoped usage; titles,
  previews and delegation labels are omitted from retained deletion records.
- Supports optional `root_session` and `session` filters so frontends can
  inspect individual delegated subagents (including reclaimed `memory` tasks)
  and combined root+descendant totals without scanning `<data-root>/sessions`.

## Security & credential boundaries

- API keys resolved from `$ENV_VAR` or literal config are never returned over
  RPC, written to `session.json` / `history.jsonl` / `usage/index.json`, or
  emitted in diagnostics. Key breakdowns expose only `provider · api_key_env`
  profile labels.
- Tool approval (`ask` / `read_only` / `auto`) controls Host-trusted built-in
  and statically registered tools; it is not an OS sandbox.
- Public faults (`1xxx–4xxx`), `CallError` client provenance, and zero-body
  `host.log` metadata correlation (`diagnostic_id`) are documented in
  [docs/error-codes.md](error-codes.md).
