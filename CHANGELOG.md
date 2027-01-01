# Changelog

> - **Purpose**: Versioned release history of user- and frontend-visible changes in `minicore-host`.
> - **Baseline**: `0.28.3` · **Updated**: `2027-01-01`
> - **Update when**: Prepend a new version section before tagging or bumping `Cargo.toml`; never rewrite historical release entries.

All notable changes to `minicore-host` are documented in this file.

## [Unreleased]

## [0.28.3] - 2027-01-01
- Permit explicitly granted Automation processes to start independent native root delegations via `session.delegate`, using exact operation/message identities, per-Turn model selection, and the shared native admission/settlement path.
- Keep live `turn.delegate` invocations and default-denied root authority distinct, with exact source attribution and native child-team lineage.

## [0.28.2] - 2027-01-01

- Restrict Host/Agent observation baselines to current work and active Turn
  output positions, retaining unsettled delegations. Read completed history
  and idle Session catalogs explicitly. This intentionally changes the broad
  initial snapshot; precise Session/Turn observations and later live pushes
  keep their existing contract. All frame and queue limits remain unchanged.

## [0.28.1] - 2027-01-01

### Invocation-scoped Extension delegation

- Add the explicitly granted Automation reverse method `turn.delegate` for
  one native delegation within a live, approved process-tool invocation. Both
  source and target Agents must be authorized; the effect retains its genuine
  parent Session, Turn and ToolCall association without a second model call.
  Existing-Session delegation forwards optional native nested-delegation
  permission, model and reasoning selections without altering Session defaults.
- Fix single-Turn model overrides with explicit `web_search: off`: a provider
  without hosted web search may run the turn, while `live` and `cached` still
  require support.
- Reuse native existing-Session delegation and delegated memory-Session
  creation, including Host admission, limit and ancestry checks, receipt
  handling, completion delivery and reclamation. Reject stale or consumed
  invocations and revoked grants; distinguish definite non-acceptance from
  delivery uncertainty. Existing Operator RPC `session.delegate` remains
  Operator-only.

## [0.28.0] - 2026-12-30

### Breaking: Storage v5, Usage v9, and ownership cleanup

- **Session metadata schema v5**: `SESSION_SCHEMA_VERSION` is now `5` (Host,
  Agent, and history schemas remain `3`). Removed the obsolete `data.parent`
  field from `SessionData` and `delegated_by` from `SessionInfo` and
  `SessionSummary`. Unmigrated v4 `session.json` records and records containing
  `data.parent`—as well as `history.jsonl` records containing removed
  `DelegationAssociation` (`root`, `outcome`, `terminal_turn_id`) or
  `MessageSource::Agent` (`member`) fields—are rejected without rewriting the
  original file. See the
  [migration guide](docs/guide.md#persistent-storage-format).
- **Usage ledger schema v9**: `usage/index.json` now requires
  `schema_version = 9` (rejecting v8 without rewriting). Removed persisted
  `delegated_by` and `is_delegated` fields from the ledger and replaced
  `SessionUsageRow.delegated_by` with `created_by_session_id` (deriving
  `is_delegated` from `created_by_session_id.is_some()`). Removed
  `UsageQueryRequest::includes_session()`, unifying root+descendant queries on a
  single recursive creation-tree closure (`created_by_session_id`), and
  preserved anonymized creation-tree bridge rows when deleting unmetered
  intermediate creators so descendant usage and recovery faults remain
  attributable. Fixed `delegated_tasks` double-counting so each delegation is
  counted once from its launch `ToolResult` anchor rather than again on handoff
  delivery (offline v8→v9 migration steps recompute intact histories and disclose
  the limit for deleted/reclaimed entries).
- **Automation visibility**: Retained the five active visibility guards
  (`binding_revision == 0`, `forked_from.is_none()`, `inherited_len == 0`,
  `pending_reconcile_op.is_none()`, `!reclaimed`) after removing the obsolete
  `delegated_by` field.

### Breaking: Delegation DTOs, MessageSource, and anchored history reads

- **`DelegationAssociation` & `DelegationSnapshot`**: Added
  `parent_task_message_id: Option<MessageId>` to both DTOs so nested task
  lineage is authoritative without relying on client observation order. Removed
  redundant `root`, `outcome`, and `terminal_turn_id` fields from
  `DelegationAssociation`, added `#[serde(deny_unknown_fields)]`, unified
  terminal accessors (`outcome()`, `terminal_turn_id()`, `fault()`) over
  `terminal: Option<DelegationTerminal>`, and added authoritative
  `DelegationSnapshot::to_association()`.
- **`MessageSource::Agent`**: Removed the dead `member` field from
  `AgentSenderContext` and `MessageSource::Agent`.
- **Anchored history pagination**: Added optional `anchor_turn_id: Option<TurnId>`
  to `HistoryReadRequest` (mutually exclusive with `cursor`) to locate a Turn on
  the active route directly from either `forward` or `backward` direction,
  returning `FaultKind::SessionTurnNotFound` when the Turn is absent from the
  active route.

### Internal collaboration and observation refinements

- Release frozen per-tool-call agent targets immediately on
  `ToolBatchEvent::Finished` while retaining Turn drop cleanup as a fallback.
- Short-circuit empty `!states && !outputs` subscription baselines without
  skipping narrow Turn validation, and consolidate bounded JSON byte counting
  into shared `LimitedByteCounter` / `measure_json_bounded` helpers.
- Check active cross-Session edges under a single `CollaborationRegistry` read
  lock without allocating temporary vectors, and check fallback history records
  before `Arc::make_mut` cloning when updating delegation associations.

## [0.27.2] - 2026-12-30

### Automation observation and cross-Session visibility

- Allow Automation connections to observe and control `origin: agent` Sessions
  bound to their authorized Agents while omitting `created_by_session_id` in
  Automation `SessionSummary` and `SessionInfo` projections and keeping the
  remaining six visibility guards (`delegated_by`, `binding_revision == 0`,
  `forked_from`, `inherited_len == 0`, `pending_reconcile_op`, `!reclaimed`).
- Defer `agent(create)` initial-task `message.accepted` publication until after
  Session registration so subscribers do not receive message events before the
  Session is registered.
- Open read-only `session.delegations` (14 allowed Automation methods),
  `StateEvent::Delegation`, and `SubscriptionScope::Host` for Automation.
  `Host` subscriptions enforce per-event source-agent filtering against
  `policy.agents`, cover Host scopes on `resync_automation_agent`, apply
  whole-record frozen-endpoint authorization to delegation snapshots and
  associations, and charge outbound queue byte budgets on the projected event.

### Extension v4 protocol and collaboration fencing

- Advertise `turn.task_message_id` in v4 `ext.initialize` `host_capabilities`
  and pass immutable `task_message_id` (omitted when absent) from
  `TurnPreparation` to v4 `tools.call.params.context` and
  `hook.before_toolcall.params`. Rust SPI note: `TurnSource`,
  `ToolBindContext`, and `ToolcallHookContext` in `minicore-host-core` add
  `pub task_message_id: Option<MessageId>` (wire-optional in protocol v4;
  Rust struct-literal callers pass `None` for ordinary Turns or the bound
  delegation task ID).
- Freeze `ResolvedTarget` (`session` and `binding_revision`) before async
  approval and `before_toolcall` gates in both `ask` and `auto` modes for
  `agent(delegate)` and `agent(send)` (unicast and `children` broadcast), and
  re-verify frozen `BindingExpectation::Revision`, `alias` and `children`
  membership before enqueueing.

### Responses WebSocket transport and diagnostics

- Remove reused-connection send-error retry classification in
  `minicore-host-provider`; send/flush errors now report
  `RequestOutcomeUnknown` with `Unknown` delivery and no retry, evicting the
  socket cleanly. Deduplicate WebSocket dial/lease construction and add
  structured scalar diagnostics (`reused`, `connection_age_ms`, `idle_ms`,
  `error_stage`, `received_app_frame`, `close_code`) to
  `model.transport_finished`.

## [0.27.1] - 2026-12-29

### Breaking changes

- Protocol v4 process drivers must declare `strict_recovery: true` and durable
  resume. Remove separate session preparation, structured and chunked history
  import, `turn.remote_session` and synchronous configuration fallback.
- `usage/index.json` now requires schema v8. Host rejects v7 without rewriting
  it. Root queries follow `created_by_session_id` and `delegated_by`. Remove
  `delegation_root` and `member_name` from the ledger and usage rows, and
  `delegation_root` from Session metadata.
- Use `SessionForkOrigin.anchor` instead of the `turn_id` alias and
  `compact_handoff` instead of `explicit_trimmed`. Runtime assistant `content`
  now requires an object with `parts` and optional `provider_replay`.
- Remove unused public APIs including `ShutdownTracker`, `SessionCreate::resolved_mode`
  and `SessionJournal::loaded_records`. Use `take_loaded_history` and `append_batch`
  for production journal access; `append_entries` moves to test support.

### Execution and tests

- Give `driver.config.inspect` its own `max_concurrency` pool (`inspect_slots`)
  so validation and runtime inspection do not contend with Turns, tools or compaction.
- Share test fixtures for provider replay, retry waits, driver panic handling,
  Session lifecycle and transport diagnostics.

## [0.27.0] - 2026-12-29

### Breaking Changes

- In `host.json`, replace `"max_active_team_members": 12` with
  `"max_active_delegations": 12`. The limit now applies across the entire
  Host. Set `max_delegation_depth` to override the new default of `4`.
- Replace team handles and scope controls with stable Session IDs and optional
  caller-local aliases. `agent` now exposes `create`, `delegate`, `send`,
  `inspect`, `wait` and `control`. Omit `text` to create an idle Session;
  use `delegate` for a new task on an existing Session. `send` never starts
  a delegation. Cancellation is task-specific; close protects persistent
  Sessions created outside the caller.
- Remove `team.retire_scope`, `FaultKind::SessionTeamScopeActive` (3105) and
  cascading `PauseReason::ParentPaused`. Pause and resume are Session-local.

### Cross-Session delegation

- Add `session.delegate`, `session.delegations` and `StateEvent::Delegation`
  (61 public RPCs, 82 registered fault kinds). Each task settles against its
  own Turn or explicitly reports `not_executed`. Result delivery is separate.
- Move dynamic delegation context out of the static prompt prefix and into
  native and ACP input context. Show live changes in `<delegations>`.

## [0.26.13] - 2026-12-25

- Isolate individual invalid or inaccessible Session records; preserve failure of untrusted shared storage and protect ownership-sensitive deletion. Reuse confirmed recovery metadata rather than loading it twice.
- Retire a delegation team without closing its root Session or interrupting its current Turn; explicit root Session close still owns whole-team cleanup.
- Preserve actual path, usage persistence, output spill, and tree-index failures in diagnostics; do not invent unavailable team observations or approve unresolved paths.
- **Breaking:** external driver success must report delivery; model retries require explicit eligibility. Respect complete Responses tool argument snapshots over streamed drafts.

## [0.26.12] - 2026-12-23

- [Install AGY as a standalone process](docs/guide.md#extension-features) for both CLI and embedded Host. Replace the old static registration with an `extensions.json` entry; retain the existing data root and profile.
- Extend process protocol v4 with opt-in strict recovery, explicit dispatch, configuration inspection, profile attribution and idle supervision. Cancellation allows a pending remote creation to settle; reload drains admitted work.
- Support concurrent Host tools with per-request cancellation, acknowledged wave metadata, compaction failure reasons and usage, live credential exclusions and process-tree cleanup.

## [0.26.11] - 2026-12-22

- Agents with `supports_tools: true` now get read-only `find_history` by default. Search or page through the current Session's active route, with a 24 KiB Host response limit. ACP peers need HTTP MCP for tools; set `supports_tools: false` for chat-only peers without MCP.
- External drivers without structured replay receive one compact first-turn history format. Host budgets history separately from the transport frame and reports omissions and truncation in `ExternalHistoryCoverage::CompactHandoff`. Existing `ExplicitTrimmed` checkpoints remain readable.
- **Breaking: wire and Rust API.** Remove `message.send.bootstrap_fit`, `BootstrapFitPolicy` and the corresponding `SessionClient::send_message` argument. `history_scope` still applies to one send.

## [0.26.10] - 2026-12-21

- Process extensions can use `backend.grants.automation` in `extensions.json` to call an Agent-scoped subset of existing JSON-RPC methods. After `ext.initialize`, `ext.host_ready` activates a restricted connection without taking the human Operator slot. End-to-end backpressure and per-Session input limits bound the channel.
- Record immutable `SessionOrigin` separately from each message's source. `MessageSource::Automation` identifies the sending extension. Unauthorized calls return `1004 / HOST_ACCESS_FORBIDDEN`.
- **Breaking: manually migrate v3 Sessions.** `session.json` now requires `schema_version = 4` and `data.origin`. Host, Agent and history records remain v3. Host provides no v3 Session reader or automatic migration. Unmigrated Sessions are isolated individually as `SessionHistoryLoadFailed`; Host and persistent Agents can still start. See the [migration guide](docs/guide.md#persistent-storage-format).

## [0.26.9] - 2026-12-21

- Project Session trees at saved user and assistant messages, including failed turns without a final reply. Branching at an assistant keeps that message in history and removes unmatched tool calls from model context.

### 0.26.8 — Session lifetime binding and AGY recovery

- Bind the AGY conversation ID to the Host Session across interruptions, persistent restart, configuration changes and Agent switches. Reuse or resume only that ID.
- Block in-place tree selection for all drivers while a remote conversation is associated or creation is pending. Use `/new` or `/fork`. Otherwise native selection remains available.
- Require the current 0.26.8 storage format. Object and history schemas remain v3; users must migrate older data themselves.
- Require the current v7 `usage/index.json` format. Host no longer migrates v6 and leaves rejected indexes untouched.
- Reserve creation before `session/new` and save the ID immediately on success. An unknown creation outcome blocks another attempt. Recovery never authorizes replay.
- With Extension `0.26.8`, active prompts share an inactivity timeout. Preserve AGY upstream error messages after credential redaction (`4299`) separately from local disconnects and timeouts (`4211`).

## [0.26.4] - 2026-12-20

- Group retained Sessions for the requested page of Agents in one pass, preserving the catalog wire shape and binding checks.
- Reuse the Turn's prior tool-call ID set across Native model steps without copying it or relaxing duplicate-ID rejection.
- Share the tree-preview node and page projection between live and indexed reads. Keep the existing wire fields and cache schema.
- Keep the loaded persistent transcript with the Session instead of retaining another copy in the Journal. Loaded saved-Turn reads use confirmed Session records; cold reads use the validated journal.
- Route external Session close through one ownership table per Host or independent resolver. Keep reload, exact remote-generation close, and dispatch admission semantics.
- **Rust API:** Replace `HistoryBackend::read_saved_turn` with `read_saved_history`; the storage tree page API now uses the shared `SessionTreeData` / `SessionTreeNode` types.
- Remove the unused usage Agent name, completed-Turn ordering mirror, and reclaimed-Session ID tombstones. Retained Turn results, current Session bindings, team settlement history, and fault codes are unchanged.

## [0.26.3] - 2026-12-19

- Refactored the Responses streaming decoder and request/replay adapter in `minicore-host-provider` to match `pi`'s event-consumer design: two-stage open-world JSON dispatch by `type`, `BTreeMap<usize, Slot>` indexing by `output_index` with lazy `output_item.done` slot creation, removal of the brittle `Part` sub-state machine, and explicit static diagnostic failure reasons.
- Accepted `response.completed` / `response.done` with empty `output: []` once streamed items have finished (matching OpenAI Codex WSS/SSE streams), backfilled missing `encrypted_content` from `completed.output` when present (Azure OpenAI), mapped `response.incomplete` with `reason = "max_output_tokens"` to `ModelFinishReason::Length` when no tool calls or unfinished web searches are present and valid output was produced, and accepted UTF-8 binary WebSocket frames.
- Made Responses wire fields open-world (`phase`, `SearchAction`, `SearchSource`, verbatim JSON `reasoning` replay items, empty `encrypted_content` normalization, idempotent `web_search_call` progress), clamped `max_output_tokens` to at least `16`, sanitized cross-source `call_id` / `message.id` / `fc_` tool item IDs, and degraded non-portable replay metadata safely to canonical history.
- Preserved MiniCore's delivery-state boundary (`NotStarted` / `Started` / `Unknown`), unfinished-tool-call rejection, zero-output completion rejection, credential redaction, and stateless full-`input` WebSocket pooling.

## [0.26.2] - 2026-12-19

- **Breaking: `PromptProvider` SPI.** `PromptRequest.history` now takes either `PromptHistory::Runtime` or `PromptHistory::Projected`. Native Session requests project once and expose only target-safe messages to custom providers, keeping incompatible reasoning private. `NativeProjection` moved into `session/history_projection/native.rs`.
- Native requests skip unused External delivery facts. Rebind previews count serialized bytes as they stream, and `team_tail` no longer duplicates `last_sent`.
- Fixed a close task registration race in `agent/close.rs` by holding the same lock across `spawn` and `close_tasks.insert`.
- `CompactionSource` and `OwnedCompactionWork` now derive `Eq` and `PartialEq`. Merged `host/src/client/connection.rs` into `client.rs` and removed identity mappings for `WebSearchMode` and `ReasoningPreference` plus duplicate resource setup and deserialization helpers.

## [0.26.1] - 2026-12-19

- **Breaking: address Sessions by stable ID.** Host owns Sessions independently of Agent bindings. Removed default Session routing, `agent.set_default_session` and fault 2203. The catalog now has 60 RPCs and 82 registered `FaultKind` leaves.
- Added `session.rebind.preview`, `session.rebind`, `session.reconcile` and `team.retire_scope`. Guard mutations with `BindingExpectation`; reconcile uncertain publication before continuing. External tree selection supports explicit remote reset.
- **Extension protocol v4** isolates remote generations and separates resume preparation, structured history import, text bootstrap and Turn settlement. Persistent dispatch invalidates prior continuity before sending.
- Native replay projects incompatible records into portable history. Explicit Session prompt changes take effect next Turn; background template changes refresh after compaction.
- Team membership follows live state. Usage schema v7 atomically migrates validated v6 entries to stable Session keys.

## [0.25.0] - 2026-12-19

- **Breaking: Host no longer bundles the Antigravity driver.** `minicore-ext-acp` and `minicore-ext-agy` moved to the independent `minicore-extension` repository. Remove the `ext-acp` and `ext-agy` Cargo features. Embedders using AGY must register `AgyPackage` explicitly with `default_host_builder()?.with_extension(...)`.
- **Breaking: network selection is HTTP-only.** Remove `network` and `request_timeout_ms` from external driver and extension model providers. Provider descriptions omit both network names for these providers. For HTTP, `active_network` represents an explicit override, even when equal to `default_network`. Reload replays the latest eligible overrides atomically.
- **Breaking: extension commands carry business data only.** Move command-specific pagination and version tokens into `args` and `data`. Read the Agent ID from the Session reference. Host and Session revision checks still apply. Built-ins reject nonempty `settings`; the single-pass declaration reader rejects duplicate keys, positional substitutes for objects and null grants.
- **Breaking: Rust extension and runtime contracts.** Driver capabilities belong to `ExternalAgentDriver`. `ExternalDriverResolveRequest.tool_specs: Vec<ToolSpec>` replaces `mcp_specs_builder` and removes `build_mcp_agent_context_note`; external agents inject collaboration context solely through `systemPrompt.append`. Turn sinks start a model step without a peer index and request approval without a call ID (invalid external tool names fail with `TurnModelRequestFailed` instead of substituting a placeholder); process callbacks still require a valid call ID. External compaction carries a prepared binding across the persistence boundary.
- **Breaking: removed implicit fallbacks and redundant shapes.**
  - Startup and `host.reload` no longer migrate open Sessions whose configured model was removed from the catalog (`reconcile_missing_model_owned`, `resolve_fallback_model`, and diagnostic `session.model_migrated` removed). Existing Sessions retain their model setting and report `SessionResourceMissing` at the next Turn binding.
  - Removed `HistoryEntry::Summary` and `HistoryItemData::Summary`; compaction summaries persist only as `HistoryEntry::Compaction` / `HistoryItemData::Compaction`.
  - Directory configuration accepts `approval` strictly under `session_defaults.execution.approval` and rejects top-level `session_defaults.approval`.
  - Protocol tagged unit variants now use Rust empty-struct variant syntax (`{}`) with `deny_unknown_fields`: `MessageSource::User {}`, `CreateStep::{Pending, Running, Succeeded, NotAttempted} {}`, `CompactionOutcome::{Unchanged, Cancelled} {}`, and `CompactionState::{Preparing, Summarizing, Merging} {}`. Wire JSON keeps its tagged object encoding (for example `{"kind":"user"}`, `{"status":"pending"}`, `{"outcome":"unchanged"}`).
  - `ModelRetryProgress` is now an enum (`Waiting { .. }` / `Requesting { .. }`) tagged by `phase`, replacing `ModelRetryPhase`.
  - Removed `host-runtime::interaction` wrappers (`InteractionKind`, `InteractionAnswer`); `PendingInteraction` carries `approval: ApprovalRequest` directly and `ToolBatchHost::request_interaction` replies with `ApprovalDecision`.
  - Removed `host-core::tools` compatibility facade (`ScopeManager`), `local_tools/environment.rs` (`HostCommandEnvironment`), and `SessionUsageLabels.{default_model, created_at_ms}`; use `host-core::team::TeamManager` and `ToolEnvironmentExclusions` directly.
  - Unified compaction entry points into `compaction::{estimate_context, prepare, prepare_automatic}` with trailing `anchor: Option<UsageAnchor>` and `history_indices: Option<&[usize]>`.
  - Consolidated `host-protocol` (`host_control.rs`, `collaboration.rs`, `resources.rs`), `host-core` output pagination (`turn_output_read` / `toolcall_output_read` now resolve identity and text range under one lock), `host-provider` stream controls/header validators, and `host` client/RPC modules (`HostService`, `client/host.rs`, `rpc/wire.rs`, `rpc/framing.rs`, `deadline.rs`, `app/signals.rs`, `app/transport.rs`). `HostClient::host_extensions` and `extension_call` take `CallOptions` explicitly.
- **Security and isolation.** Public proxy URLs omit credentials. Fresh embedded builders can inherit the Host's live credential exclusions. Unscoped drivers reject saved scoped sessions; process drivers require an exact resume domain. A saturated Session-close queue warns without terminating unrelated Turns.
- Shared JSON-RPC envelopes and frame I/O keep control and plugin routing separate. Extension tools use a single binding index and each generation drains its own leases. `host.info` now advertises directory reload only when both the directory and preparer are bound.

## [0.24.0] - 2026-12-18

- **Breaking: process extensions require protocol v3.** `ext.initialize` exchanges instance, logging and Host capabilities, with independent `driver` and `model_provider` declarations. Explicitly grant `driver_approval` and `model_provider` as needed. See the [migration example](docs/guide.md#connect-a-non-rust-plugin).
- Native Agents can use the `ModelProvider` SPI or ordered process model streams through a tagged extension API. `host.extensions` reports model support separately from drivers. Runtime retains delivery-aware retries; oversized requests fail locally. Process models exclude hosted search and opaque replay.
- Process drivers gain checked resume domains, a pausable Turn timeout, cancellation across reloads, coalesced steering, dynamic prompt fragments, independent approval and observed tool start/output/finish callbacks. Drivers can report context usage, titles and external compaction; manual compaction has four explicit outcomes.
- `ExternalAgentCompactionRequest` now tracks cleanup internally. External Rust callers should use `ExternalAgentCompactionRequest::new` instead of struct literals.
- Process tools receive read-only Turn identity. Hooks can target Agents or Sessions without narrowing globally required hooks; `turn.finished` includes the outcome.
- Process logging supports `none`, `own` and rate-limited `host` diagnostics. Valid RPC business errors carry an extension source prefix and use Host fault classifications; malformed replies retain safe summaries.

## [0.23.2] - 2026-12-17

- Added a Windows-only in-process ConPTY API for local terminal clients. Native program launch binds the pseudoconsole and a private kill-on-close Job at creation. Explicit cleanup checks both the root process and the Job completion notification. No changes to Host RPCs, Session storage or the built-in Bash tool.

## [0.23.0] - 2026-12-17

- **Breaking — usage:** Removed `QuotaProvider`, `usage.quota` (58 → 57 resource RPCs), `UsageQuota*`/`Quota*` DTOs, `packages[].quota`, `grants.quota`/`required.quota`, process `quota.query` and `ext-agy` account probes. `usage.query` reads the local ledger. AGY quota inspection belongs to a frontend modal plugin.
- **Breaking — configuration:** Move `host.json.extensions` to [standalone `<config-dir>/extensions.json`](docs/guide.md#configure-packages) and nest backend settings under `backend`. The old field is rejected. Host ignores `ui` and excludes it from the configuration fingerprint. Duplicate extension IDs, positional arrays in place of objects and ambiguous built-in entries without `backend` fail validation.
- **Dependencies:** Each entry can declare `depends_on` alongside `enabled` and `backend`. Host rejects duplicate, self, missing and cyclic dependencies, and enabled entries depending on disabled ones. Processes start by topological level, then ID.
- **Breaking — commands:** `extension_call.rs` replaces `extension_ui.rs` and its presentation DTOs (`ExtensionView*`, actions and warnings). Commands take business arguments, `revision_token` and `cursor`, and return `data` with optional `revision_token` and `next_cursor`. `ExtensionCommandDescription.requires_session` becomes `scope: "host" | "session"`. Host-scoped calls reject `session` and `expected_session_revision` and omit `session` from process requests.
- **Breaking — process protocol:** `EXT_PROTOCOL_VERSION = 2`. Host checks `ext_protocol_version` in the `ext.initialize` response before decoding the full declaration.

## [0.22.1] - 2026-12-16

- Responses models can set `models[].stream` to `sse` or `wss` independently of other models on the same provider. An omitted or `null` value inherits `providers.<key>.stream`, which defaults to `sse`. Chat Completions and external drivers reject explicit model transports with `HostConfigInvalid`.
- `ModelSettings.stream` and `ModelDescription.stream` expose the optional model override. Both omit the field when unset. Rust struct literals that inherit the provider setting should use `stream: None`.

## [0.22.0] - 2026-12-16

### Breaking Wire / API Changes

- Decode `TurnResultSnapshot` as a flat tagged union. `origin` must be the string `"retained"` or `"saved"`. Both use strictly position-ordered `records` instead of `data`/`history`/`partials`. Only retained results carry `load_id`, `info` and `config`; saved results require `terminal` after every record. Missing, mixed and unknown top-level fields are rejected.
- `HostExtensionsSnapshot` drops the `external_agents` mirror. Read `packages[].external_agent` for driver capabilities and `packages[].quota` for independent quota support.
- `QueuedInputRecord` preserves `delegations`. `AgentCreateResult` and `SessionCreateResult` group `delivery`, `queue`, `controller_revision`, `load_id` and `start_error` under `accepted: Option<MessageAcceptedFacts>`.
- `ToolInvocation.arguments` is now a private `Arc<Value>`. Use `invocation.arguments()` to borrow or `invocation.shared_arguments()` to share it. The `minicore-host` SDK now re-exports `protocol`, `Host` and `HostResourceBuilder` at the crate root.

### Architecture & Performance

- Removed the `InboxState.messages` side table and slot synchronization. `OwnerResources` separates configuration publication from immutable resource views; `ConfigurationOwner` no longer implements `ResourceResolver`.
- Consolidated `ExtensionRegistry` into one `packages` table and indexed `ProcessToolProvider` bindings by tool name.
- ACP and process plugins share bounded line reads to prevent unbounded allocation on unterminated frames. ACP retains an 8 KiB stderr ring buffer.
- Shared provider startup logic, inlined RPC correlation tables and added lazy TTL eviction for AGY quota entries.
- Model output reads slice borrowed segments. Usage accounting computes rates in one pass and passes lightweight `UsageRecordFact` values to the ledger.

## [0.21.0] - 2026-12-16

- Added `ExtensionId`, atomic package registration and package health and capabilities in `host.extensions`. Configure `enabled`, `grants` and `required` in `host.json`; reload switches built-ins and process packages while in-flight work keeps its generation. Force shutdown cancels before draining.
- Added supervised stdio JSON-RPC plugins for tools, hooks and commands, with credential environment exclusions from first launch, bounded frames, correlated tool streams, cancellation and child cleanup. Operators can use `extension.call` with optional Session context and declarative list/detail views. Invalid presentation yields a warning without losing command data.
- Added process drivers with Turn-scoped callbacks, persisted remote Session bindings, separate Turn concurrency and optional compaction. Process quota queries receive only matching targets; failed or misattributed batches produce source-specific error rows alongside healthy results.

## [0.20.0] - 2026-12-16

- Added lifecycle Hooks and an in-process `ExtensionRegistry` for `ExternalAgentDriver`, `ToolProvider` and `QuotaProvider`. The read-only `host.extensions` RPC lists registered external drivers and their capabilities.
- Split ACP and Antigravity into `minicore-ext-acp` and `minicore-ext-agy`. The CLI and embedders share `default_host_builder()` with both features enabled by default.
- Strengthened ACP/MCP execution identity isolation and shutdown tracking. Native tools, team collaboration, Chat Completions, Responses and all five prompt templates remain built in with unchanged defaults.

## [0.17.10] - 2026-12-15

- Renamed the Rust configuration, runner and resource APIs for non-native execution to External Agent. Use `AgentSource::is_external()` to identify these sources.
- **Breaking JSON change:** Rename `harness` to `external_agent` in configuration, saved Agent and Session records, and external session references before upgrading. The old key is rejected.
- `ExternalAgentCapabilities` reports driver support for system prompt append, compaction and quota queries. Live peers may negotiate fewer features.

## 0.17.8 — 2026-12-15

- AGY quota probes use the same Gemini and app-data directories as ACP sessions. Relative profiles resolve from the Host working directory. Separate app-data directories no longer share a cached result.
- Rust API: `AgyLaunchSpec` no longer exposes `usage_home` or `is_isolated_profile`. Use `env` and `gemini_dir` for the effective launch settings.

## 0.17.6 — 2026-12-14

- Allow AGY to select [`apply_patch`](docs/guide.md#multi-file-patches) through
  the same MCP tool binding and ACP permissions as `edit`.

## 0.17.5 — 2026-12-14

- Add opt-in native [`apply_patch`](docs/guide.md#multi-file-patches) for
  exact multi-file text changes with one approval and per-file change records.

## 0.17.4 — 2026-12-13

- Let embedders exclude their own credential environment variables from local tools across reloads.
- Release the remote operator when an embedded listener stops, even if its key matches the underlying Host key. The standalone remote configuration is unchanged.

## 0.17.3 — 2026-12-13

- Retry eligible pre-delivery rejections, including HTTP 425 and 500, within the original attempt and time budgets. An HTTP status alone no longer overrides an unknown delivery or a permanent failure.
- Report nonzero Bash exits and signal termination as failed tool results while retaining output, process facts and the ability to continue the Turn.
- Guide Agents toward targeted file tools, checking prior effects before continuing work, and keeping credentials out of history-based workflows.
- Keep the working directory in native prompts without automatically reading the root `AGENTS.md`. Top-level and delegated Agents read rules for the project and task at hand.
- Simplify delegation and AGY bridge prompts. Preserve explicit Session Role and instruction overrides independently through restart, fork and compaction. Older records without inheritance information retain both saved fields.

## 0.17.2 — 2026-12-12

- Unify Team routing and roster target selection, reserve the root label, and remove the unused secondary dispatch path.
- Prefetch adjacent cold history pages and retain only confirmed, previously unaccounted usage records during recovery.
- Use the same delivery evidence for equivalent Responses failure frames and avoid echoing invalid environment reference values in configuration faults.

## 0.17.1 — 2026-12-12

- Finish delegated Session handoffs outside the Host admission lock. A rejected dispatch no longer reserves the child, and settlement reports only the latest Turn's response or partial response.
- Reconcile every healthy Session's confirmed usage even when one history cannot be read. Affected usage scopes return the native history fault instead of silently reporting an incomplete total.
- Build resident subscription baselines by grouping relevant saved records in one pass. Hash live workspace Diff contents only when continuation requires it.
- Apply explicit ACP reasoning choices only when the harness advertises and confirms them. Invalidate previous context occupancy on confirmed external compaction; exclude unmetered tool-display waves from usage request counts.

- Apply all 16 findings from the consumer-driven Host redundancy audit: select requested history outputs/tools directly, move owned DTO/ACP payloads, avoid discarded command-stream clones and duplicate usage bootstrap, skip unchanged usage writes, reuse scoped storage directory handles, and remove proven repeated decoding, validation and diagnostic serialization. Keep protocol, filesystem, public mutable-value and asynchronous lifecycle boundaries.
- Preserve ordinary `provider_replay` keys in tool arguments exposed by Agent history inspection. Decode subscription baselines once while retaining cleanup when a valid subscription ID accompanies a malformed baseline.
- Avoid preparing model catalog/subagent text when the existing prompt prefix is pinned; preserve pinned content across Host reloads and refresh at compaction. Isolate ACP quota cache entries by authentication, explicit environment and isolated usage home without exposing those key values.
- **Breaking — Rust storage/compaction APIs**: remove the echo-only `ObjectSave` return value from Host/Agent/Session saves and creates, which now return `Result<(), StorageError>`; remove the unused `CompactionCandidate.request` field while retaining candidate projection, progress checks and post-commit prompt preparation. RPC and storage schemas are unchanged by this follow-up.
- Record implemented simplifications and explicit keep/remove decisions in `docs/redundancy-review.md`; retain the reusable rules in `docs/rules.md`. Remove an unregistered obsolete history-test file after moving its useful repeated-input provenance case into the active suite.
- **Breaking — Responses replay v2** retains completed native message items and projects them directly into subsequent requests. Remove normalized text-range bookkeeping, history slicing/coverage validation, and the unused Runtime replay byte-count serialization. Display parts remain separate from raw provider messages; old range-based v1 replay remains readable as history but is rejected for native continuation without rewriting it.
- Stop hashing immutable tool-edit snapshot bodies for every diff page; bind those cursors to the existing journal identity and query options. Preserve live workspace diff content checks, avoid hashing a new file-managed Host configuration twice, and replace redundant history-test SHA-256 assertions with direct byte comparisons.
- Complete ACP manual compaction through the existing Session controls, with command discovery, cancellation, confirmed external checkpoints, shared Host history/usage recording, and explicit failures for unconfirmed results. Do not turn ordinary summaries or token drops into successful compaction.
- Reuse Host memory/persistent storage for ACP conversations, confirm external session IDs before submitting prompts, and reject missing or mismatched resume targets instead of silently starting an empty conversation.
- Validate explicit ACP reasoning changes, include harness environment changes in process reuse, preserve one-time permission decisions and cancellation, and settle unfinished tools from all response waves.
- Preserve unconfirmed history and write faults across Load, Unload, Close and controlled Shutdown; explicit Resume verifies the original journal before clearing a write fault, including failed cold tree selections with no retained tail.
- Reconcile usage against confirmed history at startup and before deletion, independently of activity timestamps. Keep queries independent of index fsync, retain the actual writer's lock and data-root lease after waiter cancellation, and bound each flush barrier to one accepted snapshot.
- **Breaking — Usage index schema v6** records natural-minute buckets for combined peak RPM/TPM. Older indexes fail explicitly and remain untouched; there is no automatic migration or overwrite.
- Preserve concurrent Agent lifecycle changes when committing metadata, and retry temporary-member LRU trimming when previously busy members become idle.
- Preserve the last Turn of each settled delegation in the optional
  `terminal_turn_id` field, including the parent's durable result notification.
  Historical task previews can now exclude later work in a reused child Session;
  older records remain readable with an absent endpoint.

## 0.17.0 — 2026-12-10

- **Workspace & Test Matrix Consolidation (`15 -> 5` crates, `144 -> 5` integration binaries)**:
  - Consolidate workspace crates into `minicore-host-protocol`, `minicore-host-runtime`, `minicore-host-provider`, `minicore-host-core`, and `minicore-host` (library + CLI binary), unifying `host-acp`, `host-compaction`, `host-config`, `host-diagnostics`, `host-local-tools`, `host-resources`, `host-storage`, `host-tools`, `host-workspace`, `host-transport`, and `host-app`.
  - Decompose every oversized production source file across the workspace so every non-test `.rs` file stays `<= 600` LOC (max `557` LOC) and decompose `SessionState` from 74 flat fields into 13 domain sub-states (`transcript/`, `runner/`, `live_output/`, `compactor/`, `query/`, `diagnostics/`, `team_slot`).
- **Breaking — Direct Atomic Persistence & Journal Tail Rollback**:
  - Remove two-phase half-committed `PersistenceState` (`Pending`/`Persisted`/`Failed`/`NotApplicable`), `AgentInfo`/`AgentSummary.{metadata_saving, metadata_fault}`, `SessionStateData`/`SessionSummary.metadata_fault`, `SessionOwnedWork.{history_save, metadata_save}`, `SessionContextData.history_save`, `TurnInfo`/`TurnStateData.{persistence, persistence_fault}`, `CompactionOutcome::Compacted.persistence`, `CompactionState::Committing.{persistence, fault}`, and cross-RPC `HistoryBackend::reconcile` byte replay.
  - Perform atomic metadata saves (`temp + sync + rename`) under the owner I/O lock before mutating in-memory state (returning `Err(Fault)` without mutating prior state on disk failure), and roll back partial journal appends via `set_len` on write/sync failure.
- **Breaking — Single-Track Team Collaboration (`team/`)**:
  - Replace the 4-layer callback bridge (`ScopeHooks`, `DelegationSink`, `ScopePermit`, `DelegationPermit`, `DelegationRegistration`, `DelegationCompletion`, `DelegationDisposition`) and `tools/scope.rs` + `session/collaboration.rs` with the single-track `team/` engine (`TeamManager` + `SessionController` `TeamSlot`), synchronously sealing descendant scopes on root close/delete/force-shutdown while preserving all 5 `agent` tool actions, `<current-team>` tail snapshots, `<delegation-result>` handoffs, and temporary memory LRU (`64`).
  - Simplify `DelegationAssociation` to `{ root, parent, origin, child, name, task_message_id, outcome: Option<TurnOutcome> }`.
- **Breaking — Single-Ledger Event-Push Usage Engine (`usage/index.json` Schema v5)**:
  - Replace lazy full-history scanning and `usage/ephemeral.jsonl` dual-ledger retention hooks with an incremental event-push `UsageTracker` persisted to `usage/index.json` (`schema_version = 5`), anonymizing labels in-place on Session/Agent deletion or ephemeral memory retirement while preserving aggregate token/cost/minute rollups.

## 0.16.0 — 2026-12-07

- Propagate the owning Session ID (`ModelCallContext::session_id` / `ModelCallParams::session_id`) from ordinary Session turns to provider adapters while leaving one-off compaction summaries uncached, matching `pi`.
- Align all outbound model requests with `pi`'s prompt-cache and session-affinity headers: send `prompt_cache_key` (clamped to 64 Unicode chars) on Responses SSE/WSS (and `api.openai.com` Chat Completions SSE) and attach `session-id` and `x-client-request-id` on both Responses WSS handshakes and SSE POST requests (plus `x-session-affinity` on Chat Completions SSE and `x-session-id` on OpenRouter), with explicit `custom_headers` taking precedence.
- Add per-session persistent WebSocket connection reuse in `OpenAiResponsesModel` (5-minute idle TTL, 45-minute max age, ephemeral fallback when busy, pre-send liveness probe for idle Close/Ping frames, immediate eviction on error/cancel/drop, and isolated pools per `with_outbound`) while preserving stateless full-`input` Host history truth.
- Refine `agent` tool description (neutral mechanics, 6 explicit parent/child dispatch patterns, and concise action reference without scenario bias) and `subagent.md` (subagent identity, lifecycle, and collaboration capabilities without prescribing task execution details).

## 0.15.12 — 2026-12-06

- Add provider-hosted `web_search` (`model.web_search`, `AssistantPart::WebSearch`) end-to-end across protocol, runtime, provider, and session history.
- Align OpenAI Responses (WSS & SSE) and Chat Completions SSE stream adapters with official OpenAI SDK and `pi` tolerances: remove redundant `sequence_number` enforcement, ignore unknown non-error events/delta fields, support `response.done`, EOF flush, keepalives, and trailing usage/finish chunks while keeping strict execution-safety boundaries.
- Protect completed `Stop` final answers from being hijacked by queued `agent_next_step` inputs (only human steering continues the same Turn; queued agent steers run cleanly in the next Turn).
- Simplify `agent(wait)` to `(timeout_ms?, members?)` with a 300s default timeout and uniform immediate wake-up on any consumable `steer` or watched member settlement; update `agent` tool guidance and `subagent.md` to check team completion before finalizing and let the Agent judge mid-wait wakeups autonomously.
- Prevent usage-less interrupted/failed `Partial` records from poisoning `usage.query` totals, component breakdowns (`INPUT`/`OUTPUT`/`CACHE`), cache hit rate, or injecting phantom `unknown` models/keys.
- Consolidate engineering rules in `docs/rules.md` and add `docs/error-codes.md` reference.

## 0.15.9 — 2026-12-05

- Retain final memory Session usage on normal close and restart without including titles, member labels or conversation text in new ledger rows.
- Rebuild the usage index from confirmed history and avoid recounting overlapping query results. A final retention write failure does not disable healthy usage queries.
- Count reported ordinary, partial and compaction usage; distinguish known subtotals from complete totals and use the actual bound provider.
- Associate a Session with its historical delegation only when it first accepts a delegated input.

## 0.15.8 — 2026-12-04

- Use the Host default model for open Sessions whose configured model was removed; retain successful configuration changes when a Session migration fails and report a partial reload.
- Continue Agent inspect history at the first record not returned in the requested direction, even when the tool's output limit shortens a page.

## 0.15.7 — 2026-12-04

- Keep default Agent inspect history in chronological order and retain the newest records when its byte budget truncates the page.
- Report the effective Session role in team inspection and reuse lightweight owner data instead of reading full configurations and inboxes repeatedly.
- Preserve registered faults through usage reads, metadata saves, tool/policy execution, model requests, CLI startup, and client transports. Do not report failed or partial usage as complete.
- Respect upstream `Retry-After` for already eligible model retries; keep ordinary tool failures and genuine refusals distinct from internal faults.

## 0.15.6 — 2026-12-04

- Keep recorded usage in Overall totals after a Session is deleted. Deleted Sessions no longer appear in per-Session usage or Top Sessions.

## 0.15.5 — 2026-12-04

- Reject retired retry settings in persisted Agent and Session configuration instead of silently dropping them. Stored records and transcripts are not rewritten.
- Remove the obsolete embedding-only configuration publication hook; use the canonical Host reload path.
- Require shared RPC registration and WSS verification for new public business APIs.

## 0.15.4 — 2026-12-03

- Configure ordinary model retries once with top-level `host.json` `model_retries` (default one retry); remove per-Agent and per-Session retry counts. Retry only eligible failures before any output and run each compaction summary chunk once.
- Use the configured Responses SSE or WSS transport exclusively, without fallback.
- Reuse the fixed prompt prefix for every Step of a bound Turn and avoid full prompt estimation when the usage anchor is below the compaction threshold.
- Provide editable example subagent guidance for Lead handoffs, early waits, and peer replies; keep only tool behavior in the built-in description.

## 0.15.3 — 2026-12-03

- Track the stable Rust toolchain for development and CI; retain a separate check of the declared minimum version.
- Share one delegation capacity pool per root team. Only explicitly authorized members may delegate further, without granting that permission to their children.
- Keep ordinary messages to idle peers on the same Session, and keep tracked continuation with the original direct parent.
- Publish the recent Turn outcome only after confirmed settlement.
- Do not use token usage recorded before the current compaction marker to estimate the compacted prompt.
- Remove unreachable failure-pause handling and redundant input, storage, provider validation and fixture logic.

## 0.15.0 — 2026-12-03

- **Unified Main + Subagent Execution Lifecycle (`SessionStatus` + `last_outcome`)**:
  - Added authoritative 8-state `SessionStatus` (`idle`, `running`, `waiting_input`, `paused`, `compacting`, `blocked`, `closing`, `closed`) with `as_str()`, `can_send()`, `is_active()`, and `derive(...)` in `minicore-host-protocol`, applied identically to BOTH Main/Root Sessions and Delegated Child Sessions.
  - Added orthogonal `last_outcome: Option<TurnOutcome>` (`completed`, `failed`, `cancelled`) to `SessionStateData`, `SessionSummary`, and durable `SessionData` (`session.json`, backward-compatible with `schema v3`), updated on Turn settlement, branch switch, and history reload.
  - Replaced open retained subagent `"completed"` / `"settled"` lifecycle labels with `"idle"` (`can_send: true`, keeping full conversation history ready for follow-ups), reserving `"closed"` (explicit `control(close_session)`) and `"released"` (memory LRU eviction) as terminal non-sendable states (`can_send: false`).
- **Unified `team.inspect` & `wait.children` (`members` Array)**:
  - Replaced split `active` / `settled` arrays and `active_count` / `settled_count` / `member_state` / `session_retained` fields with a single unified `members` array plus `running_count`, `idle_count`, and `closed_count` (`running_count + idle_count + closed_count == members.len()`).
  - `team.inspect` now includes `root` at `depth: 0` alongside all delegated members using the exact same `state`, `last_outcome`, `can_send`, and `pending_inbox` schema; `inspect(member)` attaches top-level `state`, `last_outcome`, and `can_send`.
  - Updated built-in `subagent.md` protocol prompt and `agent` tool schema to describe the unified `idle` / `closed` / `released` lifecycle and unified `team.inspect` payload.

## 0.14.12 — 2026-12-03

- **External Prompt Files & Top-Level `host.json` `prompts` Block**:
  - Replaced top-level `host.json` `instructions` / `instructions_file` with a unified `prompts` object (`host`, `subagent`, `compaction`, `compaction_continuation`) referencing UTF-8 `.md` files relative to `<config-dir>`, backed by resolved plain-text `HostConfig.prompts: HostPrompts` (`None` falls back to built-in Markdown defaults; an empty `subagent` file explicitly disables protocol injection; blank compaction prompts are rejected).
  - Unified all prompt file path resolution across `host.json`, `roles/*.json`, and `agents/*.json` to be relative to `<config-dir>` (e.g. `"prompts/roles/coding.md"`) with canonical directory-containment validation.
  - Merged the two mid-turn compaction continuation notes into a single configurable `compaction_continuation` prompt, added `CompactionPrompts` / `generate_with_prompts` in `host-compaction`, and threaded Turn-frozen / hot-reloadable compaction prompts via `ResourceResolver::compaction_prompts`.
  - Updated `create_config_directory` scaffolding and `example-config/` to emit ready-to-edit Markdown files under `prompts/` (`host.md`, `subagent.md`, `compaction.md`, `compaction-continuation.md`, `roles/coding.md`) and hot-reload prompt changes via `/reload` without restarting Host.
- **Consolidated `SPEC.md` Rules (25 → 16) & Engineering Standards**:
  - Reorganized `SPEC.md` `# 1. 范围与规则` into 4 themed groups (16 non-overlapping normative rules) incorporating KV prompt-cache stability, bounded fast-fail retries, upstream-anchored factual metrics, credential/network isolation, `InputLanes` dual-lane scheduling, and bounded finished-`memory` 64-LRU eviction, and aligned `docs/development.md`.

## 0.14.11 — 2026-12-02

- **Normative Architectural Simplification Rules (`SPEC.md` Rules 22–25)**:
  - Codified single-layer ownership, canonical end-to-end naming, minimal orthogonal primitives, and clean canonical schemas directly into `SPEC.md` `# 1. 范围与规则`.
- **Single-Source Provider Ownership & Provider-Neutral Config Types**:
  - Renamed `OpenAiModelApi` -> `ProviderApi`, `OpenAiModelSettings` -> `ModelSettings`, `ModelHeaderEntry` -> `ProviderHeaderEntry`, and `InlineModelKeys` -> `InlineSecrets` (keyed per provider instead of duplicated per model).
  - Removed all 7 duplicated provider fields (`api`, `endpoint`, `api_key_env`, `request_timeout_ms`, `stream`, `network`, `headers`) from `ModelSettings`; `HostConfig.providers` is now the single source of truth validated and prepared once per provider in `HostResourceBuilder` (`HostCredentials.provider_keys`).
  - Removed redundant `api` from `ModelDescription` (authoritatively exposed by `ProviderDescription.api`, linked via non-optional `ModelDescription.provider: String`).
- **Capability-Driven `web_search` Consolidation**:
  - Removed duplicate `OpenAiWebSearch` in favor of unified `WebSearchMode`, added `ProviderApi::supports_web_search()` / `supports_stream_transport()` and `ModelDescription.supports_web_search`, eliminating hardcoded `Responses` protocol checks across `host-config`, `host-core`, and frontends.
- **Canonical `remote` & `network` Naming Completion**:
  - Renamed `RestartField::NetworkListen` -> `RestartField::RemoteListen`, `HostFacilities.network_authentication` -> `HostFacilities.remote_authentication`, `HostCredentials.network_access_key` -> `HostCredentials.remote_access_key`, and internal `outbound` network helpers/fields in `host-config` and `host-resources` to `network`.
- **Single-Layer Provider `network.select` Overrides**:
  - Removed the redundant Host-level `global_network_override` layer (`HostResourceSummary.active_network`, `NetworkDescription.is_active`, and `RuntimeNetworkOverrides.global`); `network.select` now manages per-provider overrides directly (`provider: None` atomically applies or clears all configured providers), yielding a clean 3-level precedence (`provider runtime override > provider.network > default_network > "direct"`).
- **Lean `ExecutionSettings` & Streamlined `agent` Tool Schema**:
  - Added serde defaults across `ExecutionSettings`, `CompactionSettings`, and `SessionDefaults`, and removed internal `prompt_timeout_ms` / `policy_timeout_ms` knobs from `ExecutionSettings`, `ExecutionSettingsPatch`, and `example-config/agents/assistant.json`.
  - Tightened `host-tools` (`agent` tool): removed redundant `HostTarget` / `CreateAction::Agent.target`, `from_agent_id`, `CreateAction::Session.target`, `SendTarget::AgentDefault`, `InspectTarget::Message`, and `InspectTarget::Receipt` (`agent` / `from_agent` accept both config keys and 20-char `AgentId`s).

## 0.14.10 — 2026-12-02

- **Per-Model `default_reasoning` Configuration**:
  - Added `host.json` `models[].default_reasoning`, `OpenAiModelSettings.default_reasoning`, and `ModelDescription.default_reasoning` (validated against `reasoning` / `supported_reasoning`), with `effective_default_reasoning()` resolving explicit `default_reasoning`, else `auto` when supported, else the first supported level.
  - Automatic missing-model reconciliation respects `fallback.default_reasoning` when migrating open Sessions onto a fallback model.
- **Canonical Top-Level `network` / `default_network` / `remote` & Provider-Scoped `headers` / `network`**:
  - Split `host.json` cleanly into top-level `network` (flat map of named `NetworkProfile` entries with optional `description`), `default_network`, and `remote` (`listen`, `access_key_env`), matching `/network` and `/remote`.
  - Scoped custom `headers` and outbound `network` strictly to `providers.<key>` (removing `models[].headers` and Session-level `network`), preserving sanitized `HostConfig.providers` for multi-provider deployments where concurrent Sessions on different providers use independent outbound transports simultaneously.
- **New Read-Only Catalog & Runtime Switching Interfaces (`provider.list`, `network.list`, `network.select`) & DTO Enrichments**:
  - Added `provider.list` (`ProviderDescription`: `name`, `api`, `stream`, `request_timeout_ms`, `default_network`, `active_network`, `custom_header_count`), `network.list` (`NetworkDescription`: sanitized profile summary with live `available` / `unavailable_reason`), and `network.select` (runtime provider-scoped or Host-wide outbound override across Turns, compaction, and subagents, without mutating Session configs or restarting Host).
  - Enriched `ModelDescription` with `provider`, `HostResourceSummary` with `providers` / `networks` / `default_model` / `default_network` / `active_network`, and `SessionContextData` / `ContextTurnBinding` with `reasoning` (keeping Session DTOs free of provider-specific `network` and adapter-specific `web_search`).

## 0.14.9 — 2026-12-02

- **Unified Member Inspection & Seamless Post-Settlement `send(member)` Continuation**:
  - `agent(inspect, target:{kind:"member", ...})` and `agent(inspect, target:{kind:"team"})` now report factual `member_state` (`running`, `paused`, `waiting_input`, `finishing`, `completed`, `failed`, `cancelled`, `released`) and `session_retained` across all active and settled scope members.
  - `agent(send, target:{kind:"member", member:"..."})` now works regardless of whether the target member is currently active or already completed: sending to a completed member whose Session is still retained automatically re-delegates that exact Session with its full conversation history, original member handle, and automatic final-reply handoff, while released/closed sessions report a clear refusal instead of creating an empty session.
  - Reactivating a settled member removes its stale settled entry from `team.inspect` and uses a monotonic `settled_seq` counter for `wait(mode:"any")` so multi-round continuations wake reliably on each completion.

## 0.14.7 — 2026-12-02

- **Structured Iterative Compaction & Long-Running Subagent Reliability**:
  - Explicitly disable hosted `web_search` (`WebSearchMode::Off`) on compaction summarization utility requests in `host-compaction` so Responses models with default `web_search` enabled never invoke web search while summarizing conversation history.
  - Upgrade the compaction summarizer prompt to a structured iterative handoff layout (`Current Objective & Constraints`, `Instruction Timeline & Shifts`, `Completed & Superseded Work`, `Key Files, Symbols & Tool Facts`, `Active Delegations & Team State`, `Current Work & Immediate Next Step`) where newer turns and mid-turn steering supersede earlier directions instead of resurrecting stale prompts.
  - Decouple mid-turn continuation framing (`ContinuationHint`) from single-user verbatim matching: always append a continuation note across 2nd+ automatic compactions within long Turns, filter verbatim carry-over strictly to authoritative directives of the active Turn (`MessageSource::User` on top-level sessions; `User` or non-result `Parent` messages on delegated subagents, never `[delegation result]` or peer chatter), cap verbatim carry-over at `4 KiB`, and fall back to summary+continuation before failing with `NoProgress`.
- **Cascade `/pause` & `/continue` to Delegated Subagents (`PauseReason::ParentPaused`)**:
  - `Host::session_pause` now cascades `PauseReason::ParentPaused` to all open descendant delegated sessions (including nested subagent trees) and newly registered delegations under a paused parent, halting child Turns at their next safe step boundary.
  - `Host::session_resume` clears `ParentPaused` on descendants while preserving any individually paused (`PauseReason::Explicit`) child or subtree; explicitly resuming a `ParentPaused` child directly unpauses that child.
- **Scoped Session & Delegation-Tree Usage Queries**:
  - `StoredSessionUsage` and `SessionUsageRow` now retain `delegated_by`, `delegation_root`, `member_name`, per-tool call/success counts (`by_tool`), and message counts (`messages`) across both `usage/index.json` (schema v2) and durable `usage/ephemeral.jsonl` memory-session ledgers.
  - `UsageQueryRequest` adds optional `root_session` and `session` filters so frontends can inspect individual delegated subagents (including reclaimed `StorageMode::Memory` tasks) and root+descendant totals natively via `usage.query`.

## 0.14.3 — 2026-12-01

- Reject delegated waits that would include the calling session. The root can still wait for its entire scope.
- Share single-session message dispatch and inspection paths; use `inspect(team)` instead of `inspect(children)`. The `send(children)` broadcast is unchanged.

## 0.14.2 — 2026-12-01

- **Safe-Boundary `/pause` for Active Multi-Step Turns**:
  - `SessionController::run_steps` now honors explicit `session.pause` at safe
    Turn step boundaries (before each `ModelRequest` admission and before
    starting a `ToolBatch`), clearing `active.info.phase` to `None` while
    waiting on `changed` / `cancellation` / Turn deadline so running multi-step
    Turns genuinely halt instead of continuing through remaining tool rounds.
  - Resuming via `session.resume` continues seamlessly from the exact paused
    boundary without losing history or tool outputs; cancelling or stopping
    while paused before a tool batch still authors `Cancelled` `ToolResult`
    entries without executing any tool.
- **Subagent `agent(send)` vs. Final Reply Protocol Guidance**:
  - Refine `SUBAGENT_PROTOCOL` in `host-resources` to clarify that
    `agent(send, target: {"kind": "parent"})` is for mid-task questions,
    blockers, or urgent interim updates, and instruct subagents not to repeat
    details already sent shortly before finishing—instead writing a concise
    final wrap-up citing the earlier `message_id` and topic plus any new delta.

## 0.14.1 — 2026-12-01

- **Pure `inspect(team)` & Turn-static `[System 4]` (Zero Prefix Cache Invalidation)**:
  - Remove dynamic `delegation.team` from `[System 4]` and freeze `[System 4]`
    via `OnceLock` on the Turn's first active prompt preparation so `[System 0..5]`
    stays byte-for-byte immutable across multi-step Turns even when teammates
    spawn or settle, preserving upstream Prefix Prompt Cache hits.
  - Add `agent(inspect, target: {"kind": "team"})` returning authoritative live
    scope state (`self`, `parent`, `active[]`, `settled[]`) with real Host
    runtime states (`starting`, `running`, `waiting_input`, `paused`, `finishing`,
    `idle`, `settled`), `pending_inbox: { steer, follow_up }`, `agent`, `role`,
    `parent_member`, `depth`, and settled receipts. Share the same projection
    builder with `inspect(children)`.
- **Subagent Hosted `web_search` Support & Inheritance**:
  - Add optional `settings.web_search` (`"live" | "cached" | "off"`) to
    `AgentSettingsPatch` and the `agent` tool schema.
  - Inherit the caller's `web_search` preference automatically when creating a
    subagent on a Responses API model, while dropping inherited `web_search`
    cleanly if the subagent explicitly switches to a Chat Completions model.
- **Compact Unescaped Delegation Result Delivery**:
  - Replace double-escaped JSON blobs in `notification_text` with a compact
    `[delegation result] member=<m> outcome=<o> session=<sid>` header followed
    by optional `fault:` / `persistence_fault:` / `discarded_inputs:` metadata
    lines and the raw unescaped Markdown final reply body, removing duplicated
    envelope identifiers and saving input tokens.
- **Hybrid Context Compaction Estimation & Denoised Counting**:
  - Replace full serialized internal `ModelRequest` byte counting (`bytes / 4`)
    with semantic estimation that strips `provider_replay` (preventing double
    counting with `parts`) and `ReasoningContent.signature`, prefers plaintext
    reasoning text/summary, and bounds pure opaque encrypted reasoning to a
    small fixed ceiling (`<= 256` tokens).
  - Introduce `UsageAnchor` hybrid counting (`EstimateBasis::Hybrid`): anchor to
    the latest same-model completed `HistoryItem::Assistant` upstream `usage`
    (`uncached + cache_read + cache_write` prompt tokens + `output_tokens`) and
    estimate only strictly post-anchor delta items, with apples-to-apples
    `NoProgress` comparison and calibrated group splitting.

## 0.14.0 — 2026-11-30

- Separate Session queued inputs into two independent instances of a reusable
  `InputLanes` queue abstraction (`user_inputs` and `agent_inputs`), keeping
  Agent-origin `steer` (`agent_next_step`) and `follow_up` (`agent_next_turn`)
  messages completely isolated from the User input lanes (`next_step` /
  `next_turn`). Preserve human priority when taking turn batches (`user`
  `next-step` → `agent` `next-step` → single `user` `next-turn` → batch of all
  blocked `agent` `next-turn` inputs).
- Extend `InputList`, `SessionStateData`, `SessionSummary`, and
  `ContextQueuedInputs` with `agent_next_step` / `agent_next_turn`, add
  `received_at: Option<Timestamp>` to `QueuedInputRecord`, add
  `channel: Option<InputChannel>` to `InputRemoveResult`, and expose
  `role: String` on `AgentSummary` and `SessionSummary`.
- Enrich `MessageSource::Agent` authoritatively on Host with `member`,
  `agent_name`, `role`, `relation` (`parent` / `child` / `peer` / `self`), and
  `message_kind` (`message` / `result`), and include `mode` and `received_at`
  in the model `Input context` header for Agent-origin inputs while keeping
  User-origin prompt context unchanged.
- Fix TLS ALPN negotiation in `crates/host-provider/src/outbound.rs` to
  advertise `http/1.1` only (preventing `hyper`/`reqwest` `h2` panics when
  building without the `http2` feature against HTTP/2-capable TLS endpoints).

## 0.13.11 — 2026-11-30

- Concatenate nonempty `Role.instructions` and `Agent.instructions` (`\n\n`) into
  a single `ModelMessage::System` message instead of separate messages; when
  `agent(create)` specifies `settings.instructions`, append it after the target
  Agent's instructions rather than overwriting them.
- Auto-load bounded workspace root `AGENTS.md` (32 KiB cap, canonical workspace
  containment check blocking outside symlinks) for top-level non-delegated
  Sessions only; delegated subagents receive only `Workspace directory: <path>`.
- Inject `available_agents` (`agent`, `role`, `description`, `default_model`,
  `tools`, `self`) into top-level and `allow_delegation:true` Sessions so models
  discover declared Agents on the first request without matching mutable UI
  display names.
- Isolate ordinary subagent prompts (`allow_delegation:false`) from
  `available_agents`/`available_models` and inject per-request live `delegation`
  context (`self`, `parent`, `allow_delegation`, live `team` with read-only
  `agent_id`/`session_id`) plus concise subagent collaboration & final-handoff
  rules.
- Unify delegated instance naming on a parent-assigned, scope-unique `member`
  handle (replacing separate `Session.name` / instance name while preserving
  explicit ID-based targets across every action), and add symmetrical
  `parent` / `member` / `children` routing across `send` (single, peer-to-peer,
  and direct-children broadcast), `inspect` (parent, active/settled member, and
  children overview), `wait(members)`, and `control({ member })`.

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
