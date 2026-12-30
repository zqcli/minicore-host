# Architecture

> - **Purpose**: Workspace module overview, direct ownership hierarchy, crate layering, concurrency boundaries, and core execution invariants.
> - **Baseline**: `0.28.0` · **Updated**: `2026-12-30`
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
| [`crates/host-protocol`](../crates/host-protocol/README.md) | `id.rs`, `rpc.rs`, `rebind.rs`, `history.rs`, `ownership.rs`, `connection.rs`, `agent_control.rs`, `session_control.rs`, `delegation.rs`, `message.rs`, `input.rs`, `descriptions.rs`, `extension_call.rs`, `usage.rs`, `reload.rs`, `receipt.rs`, `session_tree.rs`, `compaction.rs`, `config/`, `catalog.rs`, `fault.rs` | Shared JSON-RPC envelopes (`rpc.rs`), canonical IDs, snapshots, sanitized `HostConfigDescription`, package discovery & `ExtensionCall*` DTOs, `UsageQuery*` DTOs, 61 RPC request/receipt contracts, paged tree/fork, and `Fault`/`CallError` (82 registered `FaultKind` leaves; [error codes](error-codes.md)) |
| [`crates/host-runtime`](../crates/host-runtime/README.md) | `execution.rs`, `framing.rs`, `model/`, `tools/`, `history.rs`, `prompt.rs`, `diagnostics/` | Stateless model/tool execution primitives (including `PendingInteraction` in `tools/policy.rs`), cancellable bounded line framing (`framing.rs`), and structured `diagnostics` pipeline (`diagnostic_events!`, zero Host owner deps) |
| [`crates/host-provider`](../crates/host-provider/README.md) | `startup.rs`, `request/`, `responses/`, `outbound.rs`, `sse.rs`, `stream/`, `config.rs`, `error.rs`, `diagnostics.rs` | OpenAI-compatible Chat Completions & Responses (SSE/WSS) adapters, shared startup/timeout helper (`startup.rs`), shared stream controls, coarse HTTP-status error classification, and shared rustls root-store / proxy / header validators |
| [`crates/host-core`](../crates/host-core/README.md) | `host/`, `agent/`, `session/` (`transcript/`, `runner/`, `live_output/`, `compactor/`, `query/`, `diagnostics/`), `control/`, `config/`, `storage/`, `backend.rs`, `compaction/`, `workspace/`, `local_tools/`, `collaboration/`, `hooks/`, `extensions/`, `runtime_resources/`, `usage/` | Direct owners (`Host -> {AgentOwner, SessionController, CollaborationRegistry}`), `SessionState` 9 sub-states, atomic JSON/JSONL storage & `HistoryBackend` (`JournalHistory` with tail rollback / `MemoryHistory` with true `session.unload` RAM release), compaction, workspace/Git queries, built-in `read`/`write`/`edit`/`apply_patch`/`bash` tools, cross-Session messaging and delegation via `agent`, extension contracts, `OwnerResources` assembly, and single-ledger event-push `usage/index.json` (schema v9) |
| [`crates/host`](../crates/host/README.md) | `client/`, `client.rs`, `rpc/`, `rpc.rs`, `wss.rs`, `operations.rs`, `output.rs`, `main.rs`, `app/` | Typed in-process `HostClient`/`SessionClient`, stdio JSON-RPC, authenticated `serve_wss`/`serve_ws` (`MAX_PREAUTH_WIRE_BYTES = 64 KiB`), and standalone `minicore-host` CLI executable |
| `scripts/` | `check.sh`, `check-whitespace.sh`, `package-release.py`, `windows-user-tests.ps1`, perf scripts | Local quality gates, release archive packaging and benchmark helpers |

## Ownership hierarchy

MiniCore Host enforces strict direct ownership with zero cross-layer mutation
shortcuts:

```text
Host
 ├── CollaborationRegistry (cross-Session delegation and result delivery)
 ├── AgentOwner (0..N, persistent or memory)
 └── SessionController (0..N, persistent or memory)
      ├── Turn driver (single active public Turn per Session)
      ├── Input queues (next-step steer / next-turn follow-up)
      └── Durable storage handles (session.json + history.jsonl)
```

- **Host** owns the incarnation identity, bound configuration directory,
  credential environment names, shared provider/tool resource graph, graceful &
  force shutdown barriers, and the derived `usage` index.
- **AgentOwner** owns Agent metadata and lifecycle. Host indexes Session
  controllers by stable `SessionId`; Agent membership follows the binding.
  `SessionMembershipChanged` exposes changes without rewriting past executions.
- **SessionController** owns the full Turn lifecycle, builds complete model
  requests, drives internal continuation loops directly through `host-runtime`
  model/tool primitives, and serializes persistence checkpoints.

`ConfigurationOwner` publishes generations. `OwnerResources` lets Agent and
Session owners follow those publications or use a direct `ResourceResolver`.
Each resolver represents one immutable view. For external sources it binds an
`ExternalAgentRunner` using the model and Session source. `ExternalAgentCapabilities`
describes prompt append and compaction; the driver determines peer support.

## Crate layering

The five crates form an acyclic graph. The main dependency path is:

```text
host → host-core → host-provider → host-runtime → host-protocol
```

1. **Contracts & execution primitives**: `host-protocol` (canonical wire/storage
   types, sanitized `HostConfigDescription` & `UsageQuery*` DTOs,
   `Fault`/`CallError`), `host-runtime` (stateless model/tool execution
   primitives + structured `diagnostics` pipeline with `diagnostic_events!`;
   never depends on Host owner crates).
2. **Provider adapters**: `host-provider` (OpenAI-compatible Chat Completions &
   Responses SSE/WSS adapters, coarse HTTP-status error classification, and shared
   `load_rustls_root_store` / `validate_proxy_url`).
3. **Owners and extension contracts**: `host-core` has no `ext-*` dependencies.
   `ExtensionRegistry` stores built-in and process contributions in one `packages`
   table. A single `ToolBindings` index maps each name to its ID, `ToolSpec`
   and `ToolBinder`; process tools bind directly from that spec. Hooks
   prepare prompt fragments, gate tool calls and observe lifecycle events.
   `ExternalAgentDriver` owns configuration normalization, Turn resolution,
   compaction and cleanup. `ToolProvider` declares tools and binds executors
   without delegation authority.
   `CommandProvider` receives scoped command context through `extension.call`.
   `ModelProvider` binds one Runtime `Model` per configured model in the
   candidate. Native Turns retain Host tool execution, retries and usage tracking.
4. **Packages and assembly**: `host` exposes `default_host_builder()` for the
   CLI and embedders. It calls `HostResourceBuilder::builtins()` with an empty
   extension registry. Embedders can add an `ExtensionPackage` with `with_extension()`.
   Both CLI and TUI load AGY as a standalone process via `extensions.json`.

### Transport boundaries

[Protocol envelopes](../crates/host-protocol/src/rpc.rs) parameterize request IDs,
methods, payloads and errors. [Runtime framing](../crates/host-runtime/src/framing.rs)
provides complete-message readers and writers, bounded line I/O and JSON
encoding with size limits. Each transport sets its own limits. Host stdio and WebSocket adapters
own connection admission, operation rights and subscriptions. Process plugins
use separate stdio connections, numeric Host request IDs, callback routes and
grants. Sharing the envelope and byte handling grants no control-plane access.

### Extension lifecycle

`PackageRegistrar` collects each package in isolation. The builder derives a
candidate from the static registry and `extensions.json`. Host excludes `ui`
from its configuration fingerprint. It validates `depends_on`, starts enabled
processes by dependency level and ID, checks protocol v4 before decoding declarations,
and checks grants, required contributions and name conflicts before publication.
Discovery reads one configuration snapshot. Disabled packages retain an entry
but expose no active contributions. A rejected candidate cannot replace the
active registry.

`backend.grants.automation` in `extensions.json` bounds a process's direct RPCs.
`ext.initialize` negotiates capability; only a published generation can activate
it via `ext.host_ready`. The connection registry binds authority to the generation
and process instance without taking the Operator slot. Access is shared by Agent
binding across `user`, `agent` and `automation` Session origins (omitting
`created_by_session_id` in Automation projections while retaining the remaining
six visibility guards). Automation supports read-only `session.delegations`,
`StateEvent::Delegation`, and `SubscriptionScope::Host` filtered by authorized
Agents (whole-record frozen-endpoint matching for delegations, with projected
queue byte budgets and Host-scope resync). It provides no transitive tool or OS
sandbox. Revocation closes subscriptions independently of in-flight Turn leases.

`ExtensionRuntimeSupervisor` reserves one slot per generation, with its own
admission state, leases, process instances and retirement task. A Turn pins its
resources, gates and observers together. Commands and external compaction also
hold leases. Reload closes old admission; each retiring generation waits for its
own leases before shutting down its instances. Force shutdown signals cancellation
before waiting on leases. Each process has three pools, each bounded by
`max_concurrency`: `turn_slots` for `driver.turn.start`, `inspect_slots` for
both modes of `driver.config.inspect`, and `slots` for other requests such as
tools, hooks and compaction. A busy Turn can still call a tool on the same
process, and inspection uses neither pool. Host owns callback routing,
remote Session persistence and completion. Commands carry business `args` and
`data`. Only `session` scope passes the Session reference, configuration revision
and optional workspace root.

A dispatched external Session is registered in one close-route table. A
published Host keeps that table across resource generations; a direct resolver
has its own. Closing a remote generation leaves later generations untouched.
Driver callbacks and replacement cleanup run outside owner locks.

Candidate preparation computes dependency levels and credential names once.
Every child launch combines the candidate names with the live exclusion history.
Successful publication extends that history. `Host::tool_environment_exclusions()`
returns a shared handle to local embedders only; it has no WebSocket or RPC
endpoint. Bind it to a fresh builder before preparing a replacement candidate.

The [v4 protocol](../SPEC.md#本机进程协议与权限) negotiates drivers and model
providers independently. The single stdout reader routes callbacks by Turn
token and model events by stream token. A terminal reply seals its model queue;
Runtime drains admitted events before consuming the terminal result. Driver
cancellation waits for a reply or process-tree cleanup before Session reuse.
The reader routes individual Host-tool cancellations by request ID and Turn
token. Cancellation leaves a narrow settlement window for a pending strict
creation. Normal reload retains old-generation leases until in-flight work ends.
Compaction has its own token for live environment exclusions only.

The v4 handshake accepts process drivers only with `strict_recovery: true`
and durable resume. Configuration validation and runtime scope resolution
use asynchronous inspection without a synchronous fallback. Resume runs
inside `driver.turn.start`; creation uses `turn.remote_creation` and dispatch
requires a separate `turn.dispatched` acknowledgement. `remote_generation`
fences retired executions. Host withdraws `ExternalContinuity` confirmation
before remote writes. Recovery alone grants neither delivery nor history coverage.

For strict drivers (`recovery_scope` set), the Host sink serializes creation
under `metadata_lock`. `begin_remote_creation` saves `external_creation` before
`session/new`; only definitive non-creation permits `abort_remote_creation`.
An unresolved reservation blocks another creation. On success, `persist_recovery`
immediately replaces the reservation with `external_recovery` (reference and
scope). Persistent Sessions save each transition before publication. Both states
belong to the Host Session across config, source and Agent changes. A new Session
ID inherits neither. AGY reuses or resumes the bound ID inside `run_turn` without
another identity write. An incompatible identity blocks use and stays recorded.

Tree selection checks the Session's remote state across all drivers. A remote
association or pending creation blocks in-place selection (`3304`); otherwise
native selection rules apply.

Process drivers cannot replace a failed resume with a fresh conversation or
import structured history in batches. When a new conversation needs history,
Host projects it into one compact handoff. A soft history budget controls
selection; the hard transport limit applies to the complete serialized frame.
`ExternalHistoryCoverage::CompactHandoff`
records omitted Turns and truncated items separately.

`find_history` uses the same portable projection. Its Turn capability snapshots
the bound Session's active route up to the start of the Turn. Scanning runs
outside owner locks. Tool-capable models get the read-only tool in their
effective tool set without changing persisted Session selections.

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
- **Session origin**: `session.json` (`SESSION_SCHEMA_VERSION = 4`) requires
  immutable `data.origin` (`SessionOrigin`), independent of message source and
  Agent rebinds. Host, Agent and history remain v3. Old v3 Sessions require
  [manual migration](guide.md#persistent-storage-format); Host isolates them
  individually as `SessionHistoryLoadFailed` without conversion or fallback.
- **Atomic metadata persistence & journal tail rollback**: a rebind guards the
  observed binding and preview revisions and replaces one `session.json`.
  History attribution comes only from recorded execution facts; rebind never
  infers missing origins from Agent membership.
  `Confirmed` publishes membership, `NotPublished` retains the old binding,
  and `UncertainSync` fences the Session for `session.reconcile`. History appends
  roll back partial bytes via `set_len` on write/sync failure and record
  `block_reason` on `SessionStateData` until explicit `session.resume`.
- **Truthful state & receipts**: mutation receipts confirm admission or real
  completion, never synthetic success. `SessionStateData.owned_work` is the
  single canonical owned-work summary (`model`, `tools`, `preparing`,
  `compaction`, `tool_cleanup`, `result_handoff`). Direct
  control receipts omit redundant `.kind` wrapper tags and return immediately
  without a server-side `Receipt` polling store; `host.reload` awaits completion
  and returns terminal `HostReloadResult` directly.

## Turn execution, compaction & delegation

- A public Turn freezes its effective model, reasoning, tools, approval policy,
  Role/Agent instructions and workspace at Turn start.
- `session.update` and `session.rebind` apply explicit prompt changes next Turn.
  Background reload and `agent.update` refresh inherited prompts after compaction.
  Native history projection preserves compatible replay; `host-provider` uses
  portable history for foreign replay, excludes private Responses summaries and
  degrades tool exchanges that span incompatible waves.
- The Host owns `CollaborationRegistry` directly. It correlates each task
  message with its own Turn and result delivery. Historical associations do
  not restore pending work or grant control of a Session.
- Ordinary and compaction model calls share transport safety and explicit
  deadlines; transient retries occur only before output begins. Compaction
  utility requests explicitly set `WebSearchMode::Off`, produce structured
  iterative handoff summaries where newer turns/steering supersede earlier
  goals, and carry turn-scoped source-aware `ContinuationHint` directives
  (preserving continuation framing across repeated mid-turn compactions while
  filtering out `[delegation result]` and peer chatter).
- `agent` exposes six actions across Sessions in one Host trust domain:
  - `create` records `created_by_session_id`. Without `text` the Session is
    idle; with `text`, `AgentOwner` initializes it in the background and
    `initial_task_id` gives the task first claim on the first Turn, deferring
    initial `message.accepted` publication until after registration.
  - `delegate` targets an existing Session without changing its Agent profile.
    Native model/reasoning overrides last one Turn; ACP rejects overrides. Both
    `delegate` and `send` freeze target `SessionRef` and `binding_revision`
    before async approval and `before_toolcall` gates in `ask` and `auto` modes.
  - `send` uses the ordinary batched Agent input lane without a result hook.
  - Delegated Turns pass immutable `task_message_id` to v4 `tools.call` context
    and `hook.before_toolcall` (`turn.task_message_id` capability).
  - `inspect` defaults to the caller's collaboration overview. Reading another
    Session's history requires approval in `ask` mode.
  - `wait` observes input or delegation settlement; a wakeup is not success.
  - `control` cancels only the caller's own active delegation. Close is limited
    to memory Sessions and persistent Sessions created by the caller. Pause
    and resume affect only the addressed Session.
- `session.delegate` returns admission facts. `StateEvent::Delegation` and
  `session.delegations` expose execution separately from result delivery.
  A queued task that never ran has no Turn ID. Unrelated queued messages or
  later Turns cannot delay or replace the delegated Turn's outcome.
- Stable `session_id` addresses and caller-local aliases are independent of
  titles and message attribution. Dynamic delegation facts travel with
  `Input context` for native and external ACP Turns; `<delegations>` reports
  changes at the prompt tail, keeping `<session_context>` stable for KV reuse.

## Usage telemetry index

`Host::usage_query` (`usage.query` RPC) owns all cross-session and scoped
delegation-tree aggregation via single-ledger event-push tracking:
- Maintains a single incremental ledger at `<data-root>/usage/index.json`
  (`schema_version: 9`, per-session `last_activity_ms`, `created_by_session_id`,
  `messages`, and hourly model and tool rollups). There is no
  separate `usage/ephemeral.jsonl`; on `session.delete`, `agent.delete`, or
  temporary `memory` child reclamation, accumulated usage remains in
  `usage/index.json` with titles and previews cleared in place.
- Supports optional `root_session` and `session` filters so frontends can
  inspect individual delegated subagents (including reclaimed `memory` tasks)
  and combined root+descendant totals without scanning `<data-root>/sessions`.
  Root queries that include descendants traverse the recursive
  `created_by_session_id` creation tree and count each Session once;
  `delegated_tasks` counts launch `ToolResult` anchors once per delegation.
- Bootstrapping, startup reconciliation and deletion catch up confirmed history
  by record position; display activity timestamps do not establish completeness.
  Loaded Sessions expose only their confirmed history prefix to this index.
- Queries read the in-memory ledger after initialization and schedule the existing
  Host writer. A persistence barrier saves one accepted snapshot; later mutations
  remain dirty for the next pass. The actual blocking write retains its I/O lock
  and data-root lease even if its caller stops waiting.
- Peak RPM/TPM sum the selected sessions and models within each natural minute,
  then take the maximum. The ledger accepts only the current schema version
  declared above, keyed by stable `SessionId`. Reads validate identities,
  duplicate keys and rollup references without rewriting the file. Unsupported
  or inconsistent indexes fail explicitly.

## Security & credential boundaries

- API keys resolved from `$ENV_VAR` or literal config are never returned over
  RPC, written to `session.json` / `history.jsonl` / `usage/index.json`, or
  emitted in diagnostics. Key breakdowns expose only `provider · api_key_env`
  profile labels.
- Tool approval (`ask` / `auto`) controls Host-trusted built-in
  and statically registered tools; it is not an OS sandbox.
- Public faults (`1xxx–4xxx`), `CallError` client provenance, and zero-body
  `host.log` metadata correlation (`diagnostic_id`) are documented in
  [docs/error-codes.md](error-codes.md).
