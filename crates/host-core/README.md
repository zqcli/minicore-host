# In-process owners

> - **Purpose**: Internal architecture and contracts for `minicore-host-core` (`Host -> {AgentOwner, SessionController, CollaborationRegistry}`).
> - **Baseline**: `0.28.1` · **Updated**: `2027-01-01`
> - **Update when**: Changing direct owner modules, extension/hook contracts, persistence/rollback rules, cross-Session collaboration, or usage ledger contracts.

`minicore-host-core` implements Host-owned Agent and Session registries. The existing Session task drives a whole Turn and calls the internal `host-runtime` model and tool primitives directly. Memory and persistent Sessions share the same queues, configuration binding and result handling. A connection grants access; it never replaces the target's direct owner.

This crate implements the in-process business owners alongside configuration loading (`config/`), control/connection gating (`control/`), durable storage (`storage/` + `HistoryBackend` unifying `JournalHistory` with tail rollback and `MemoryHistory` with true `session.unload` RAM release), compaction (`compaction/`), workspace/Git inspection (`workspace/`), built-in local (`local_tools/`: `read`, `write`, `edit`, `apply_patch`, `bash`; `ToolEnvironmentExclusions` implements `CommandEnvironment` directly), cross-Session messaging and delegation (`collaboration/` with the Host-owned `CollaborationRegistry`), lifecycle hooks (`hooks/`), extension package registry, supervisor and process-plugin runtime (`extensions/`, `extensions/process/`), single-ledger event-push telemetry (`usage/` ledger at `usage/index.json`, schema v9), and production resource assembly (`runtime_resources/`). Concrete drivers live outside this workspace. Transport servers and CLI executable assembly live in `crates/host`. Runtime (`crates/host-runtime`) is a workspace package with no separate loop lifecycle or history/input callbacks. Implemented APIs do not by themselves establish live-provider or TUI acceptance.

External-agent drivers supplied by embedders or process plugins plug into
`SessionController` through the extension contracts in `extensions/` and
`resources.rs`. External checkpoint observations use Host's existing history
backend; they never replace native history coverage. See the [external Agent
session guide](../../docs/guide.md#external-agent-sessions) and
[extension packages](../../docs/guide.md#extension-features) for storage
modes, grants and lifecycle limits.

## Source organization

On Windows, `windows_pty` exposes a synchronous, in-process pseudoconsole and
process-tree owner. The caller supplies the complete child environment, runs
input and output independently, and keeps draining output during console close.
`try_wait` only observes the root; `terminate_and_wait` requires both the root
wait and the private Job's `ACTIVE_PROCESS_ZERO` notification. This platform
API has no Host owner, RPC, panel configuration or rendering responsibilities.

`session.rs` keeps `SessionController` and `SessionState` across focused modules under `session/` (`transcript/`, `runner/`, `live_output/`, `compactor/`, `query/`, `diagnostics/`, `input`, `loading`, `metadata`, `close`, `deletion`, and `retirement`), while crate-root [`observation.rs`](src/observation.rs) owns event and subscription projection. `query/` reads actual retained/saved data. `session/compactor/` prepares a request from the Session's shared history view and retains one manual/automatic commit path. Ordinary steps borrow the same history storage rather than copy a second cumulative history; only actual compaction captures an engine snapshot.

`config/extensions.rs` validates declarations from `extensions.json` and computes `depends_on` levels. `extensions/registry.rs` resolves dependencies against registered built-ins and starts processes in level and ID order. `extensions/process/adapters.rs` checks protocol v4 before decoding contributions. `extensions/mod.rs` defines the native `ModelProvider` SPI. The process adapter binds Runtime models independently of external Agent drivers; see the [wire contract](../../SPEC.md#本机进程协议与权限).

AGY uses the standalone process backend; the generic `ExtensionPackage` SPI remains available to embedders. Protocol v4 process drivers must declare `strict_recovery: true` and durable resume. `driver.config.inspect` validates candidate configuration before publication and resolves recovery identity at execution time. Both modes share `inspect_slots`, bounded by `max_concurrency` independently of Turns, tools and compaction. The Session owns durable creation and dispatch state; the process transport owns callback admission, per-call cancellation and process-tree cleanup.

`backend.rs` defines the `HistoryBackend` trait and its `JournalHistory` / `MemoryHistory` implementations (releasing in-memory loaded buffers cleanly on `session.unload` while keeping cold reads available); `resources.rs` defines the immutable `ResourceResolver` and external-agent execution/compaction ports. `extensions/registry.rs` holds package records and a shared tool binding index for built-in and process tools. `extensions/supervisor.rs` manages admission, leases and retirement per generation. `turn_binding.rs` contains active-Turn authority, while `collaboration/` implements the `agent` tool and per-Turn result handoff. Public crate-root exports remain available. Agent shutdown uses the existing strategy type, with monotonic graceful-to-force progression, instead of a numeric phase convention.

`runtime_resources/model.rs` owns prepared models and the lazy model-name catalog.
`runtime_resources/outbound.rs` prepares HTTP headers and transports. External
drivers and extension models reject `network` and `request_timeout_ms`; only HTTP
providers participate in runtime network selection. `runtime_resources/prompt.rs`
builds native prompts and `<session_context>` blocks (without MCP tool-description
concatenation). `runtime_resources/external_agent.rs` binds external Turns,
passes `tool_specs: Vec<ToolSpec>` directly on `ExternalDriverResolveRequest`,
and rechecks the directory, cancellation and driver after the compaction save.
External approval requests with invalid tool names return `TurnModelRequestFailed`
instead of substituting a placeholder name.

`extension.call` routes command-specific arguments and business data. For Session
commands the owner projects only the Session reference, configuration revision
and optional workspace root. The reference already contains the Agent ID.

Before preparing a replacement with a fresh builder, use
`builder.with_environment_exclusions(host.tool_environment_exclusions())`.
`Host::tool_environment_exclusions()` tracks cumulative credential names for
child launch filtering and is available only through the in-process SDK.

`InboxState` keeps delegation associations directly on queued input records.
`OwnerResources` (`configuration.rs`) cleanly separates published
`ConfigurationOwner` generations from direct immutable `ResourceResolver`
instances (tests/embedders) without implementing `ResourceResolver` on
`ConfigurationOwner`.

Shared core test fixtures live in `session/tests/support.rs` and `tests/`.

## Persistent initialization

`Host::open_persistent(path, initial_settings, resources).await` acquires the exclusive data root before constructing executable owners. A new root saves its identity; an existing root uses its saved Host ID and supported settings. Each open receives a fresh incarnation. The name-only `HostSettings` is an embedding construction convenience, converted to the single complete `HostConfig` disk shape. Directory composition uses `Host::open_directory_configured(data_root, config_dir, prepare)` and the `runtime_resources` builder. It reads current directory values on every startup; `open_configured` remains the separate programmatic embedding entry. Config queries, immutable resource catalogs, and accepted reload publication belong to Host; raw keys and execution handles are never stored in the record.

Host loads Session metadata once into `host/registry.rs` by stable `SessionId`.
Agent membership follows the current binding. `host/rebind.rs` coordinates the
preview, reservation and publication with `session/rebind.rs`. An uncertain
sync fences the binding until reconciliation. History remains unloaded until
the Session validates it. Execution handles, queues, pauses, Load IDs, active
Turns and tool processes are never reconstructed. Closed Sessions remain closed.

File-managed owner records retain configuration references and fingerprints, not
bodies. Directory startup resolves every saved key before any record write;
missing declarations fail startup or reload rather than restore old defaults.
Independent programmatic Hosts and dynamic Agents retain inline configuration.
Constructor/source mismatches are errors. Session effective configuration remains
independent. Identity records use schema 3 and flat `agents/<id>.json` plus
`sessions/<id>/` paths; old formats/layouts are not migrated.

An unavailable shared storage root, collection or lease fails Host startup.
An individual unreadable or invalid Session is isolated without blocking healthy
siblings. Known owners receive existing load-failure facts; unknown or untrusted
bindings are reported only as Host recovery diagnostics and must not be guessed.
Incomplete ownership discovery must not authorize destructive Agent deletion.
Unsupported data is never overwritten with defaults.

P/P, P/M and M/M are supported. M/P is rejected. Memory descendants of a persistent Host retain its root lease during accepted work but create no identity/history files of their own.

## Acceptance and completion

- `create_agent_async` and `create_session_async` register owned work before disk I/O. Aborting the caller's wait or revoking its connection does not cancel that work. The returned receipt describes actual completed creation steps, partial failure, and initial-message delivery facts. An accepted initial message may still have an independently running Turn.
- Every creation invocation has independent work state. `operation_id` is correlation data, not an idempotency or replay key; creation calls return their concrete `AgentCreateReceipt` / `SessionCreateReceipt` directly without a retained `Receipt` polling store. Published object/message IDs are never borrowed from another invocation.
- `update_agent_async` and `update_session_async` own accepted saves through disk confirmation and in-memory metadata commit even after the caller stops waiting. Failed writes return `Err(Fault)` and keep prior metadata intact; successful commits preserve concurrent lifecycle changes. Agent metadata changes are accepted in Active/Stopped, not while initialization or stop is still running.
- `load_session` accepts owned loading work and refuses to overwrite unconfirmed history or clear a write fault. `resume` validates required unloaded history even with an empty inbox; a write fault instead uses the verified append-recovery path, including an empty retained tail. Uncertain writes stay blocked. A later explicit pause wins over an earlier pending resume. Inspect the Session snapshot/subscription for completion and its real blocking fault. Closed never reopens.
- `close_session` fences reception and starts owned close work. The Session saves and publishes `closed`. Failure leaves a visible `closing` state and the original save context.
- `shutdown` returns the canonical immediate actual strategy/lifecycle receipt, then owns graceful draining or force cancellation, joins, saves and resource release. Both strategies retain history write faults and unconfirmed tails as shutdown blockers, including when execution has already settled. Explicit force can upgrade graceful; repeated requests report current facts without restarting work or retrying saves. Paused backlog remains observable while draining.
- `stop_agent` fences new execution/creation and waits for its accepted work and children. Child state changes wake the parent's aggregate without cross-owner state access. `start_agent` resumes Stopped or is a no-op for Active; it cannot promote unfinished Creating/Stopping/retirement states.

Creation uses `create_agent_async` and `create_session_async` for both storage modes and requires a live Tokio runtime. The synchronous configuration convenience entries remain available for memory ownership without a runtime. Persistent mutation uses the asynchronous entries; it never silently substitutes a memory backend. A completed creation or metadata waiter follows retirement of that temporary worker. A completed Turn snapshot or accepted stop/close/shutdown receipt is not a task-join promise. Host `stopped` requires the actual descendant and resource-release barriers.


## Canonical direct controls

`agent_stop`, `session_pause/resume/load/unload/close/cancel`, `turn_cancel`,
and `session_compact/cancel` accept the shared operation request types and
return their concrete receipts directly (without `.kind` wrapper tags or a
retained `Receipt` polling store). Each direct owner forms the facts under the
same short lock that accepts the mutation. Later load, save, stop or close
progress does not rewrite that receipt; ongoing work is observed through
`SessionStateData.owned_work` (the single canonical owned-work summary) and
observation events. Older convenience calls share these mutations rather than
separate business paths.

## Save and reload boundaries

Session history is written through real storage before tools run on a complete response, after each tool batch and at Turn ending. The Session binds each input with its identity once and accepts authoritative complete or partial driver results directly. On write/sync failure, `JournalHistory` rolls back partial bytes via `set_len` and sets `block_reason` on the Session until explicit `session.resume`; primary execution outcomes are never rewritten and tools are never rerun.

Public history records carry the original Session-local `position`, owner-captured
UTC `recorded_at`, and applicable original `turn_id` / `response_index`. Input
content retains `received_at`, MessageId, trusted source, scheduling mode and reply
association. Repeated MessageIds and equal text do not identify a record. Complete
responses, tool results, partials, summaries, compaction coverage markers and Turn
terminal facts remain distinct. Terminal facts include actual request/tool-round
and model-attempt counts. Bound-message and completion events reuse those positions;
unbound accepted messages have no invented history position. Retained and cold
Turn-result reads project these same records without renumbering or old execution
recovery.

Session details and list summaries expose `created_at`, `last_activity_at`, model,
reasoning and workspace. Activity is the maximum of actual accepted business
fact times, never query time, file mtime, ID order or token callbacks. Input
acceptance and original history boundaries register metadata saves on the existing
Session owner. An in-flight metadata save preserves its original candidate; newer
activity is coalesced after successful settlement before exposing quiescence.
Failures retain the original candidate for explicit reconciliation.

All disk work runs outside owner/access locks. The backend's separate disk-only mutex protects its journal and original pending range. Reload reopens and validates the actual file only when no pending/uncertain history save owns it. `SessionJournal::take_loaded_history()` transfers the validated opening history to its owner once. Later writes use `append_batch`; unload and reload never reuse the opening snapshot. A failed reload does not replace retained memory with an unvalidated prefix, truncate files or skip bad records.

The data-root lease lasts through accepted work, including memory execution and detached caller waits. It does not serialize unrelated Sessions. Controlled Host shutdown retains the directory through genuine joins, pending saves and cleanup, then drops the resource graph even if old observers or Host handles remain. Persistent Sessions are not implicitly closed or deleted.

Closed memory Sessions are removed only after their work and resources retire. Their results and body reads then return missing-source Faults, not retained tombstones. Empty memory Agents retire at the same owner boundary that admits new Session creation; persistent Agents remain. An ordinary completed/cancelled Turn or a retained inbox does not by itself reclaim a Session.

The first version has no recovery entry for an unpublished creation whose necessary save failed. Such failures cannot be relabeled successful controlled shutdown, and repeated shutdown is not a retry. Dropping the final root `Arc<Host>` after an already-failed save without controlled shutdown is uncontrolled instance destruction, not a `stopped` claim. No permanent self-retention architecture is provided for that case.

## Verification and remaining scope

Tests use temporary files, production owners, real Runtime and explicitly named scripted/gated model fixtures. The HTTP integration test uses the real provider adapter against a local test server. These are not live-provider or TUI validation.

Run `scripts/check.sh` from the workspace root for formatting, tests, strict
all-target Clippy and rustdoc. Tasks 006, 008, 009 and 012 preserve their original
checkpoints; current composed results and remaining acceptance work are recorded
in `../../CHANGELOG.md`, not inferred from those older counts.

Current owner modules implement configuration/reload, explicit owned deletion,
canonical controls, delegation/result handoff, output/event reads, compact
single-ledger event-push `usage.query` (`usage/index.json` schema v9, with in-place label anonymization on deletion/retirement), and running approval interaction answers.
`crates/host` provides the shared typed/stdio/WSS routes. These implementation
boundaries do not claim actual TUI integration.

## Session-owned compaction

`session_compact` accepts manual utility work directly at an idle usable Session.
It shares admission with Turn preparation, creates no Turn, and leaves both
message queues writable but unconsumed until the work and its save settle.
Explicit pause survives completion. `session_compact_cancel` targets the original
manual operation only; a late cancellation cannot cancel a later compaction.
The original receipt retains its formation-time facts. Session state exposes
current activity; late cancellation reads the original retained outcome.

Automatic compaction runs before a Session model request with the public
Turn's frozen model and settings. Only unhanded inputs and the final incomplete
accepted exchange are protected; earlier saved batches from that same Turn can
be covered. Utility usage is separate from normal response indexes and usage.

Raw native history remains append-only. The latest confirmed coverage marker
projects one summary plus uncovered raw history for the model, while original
content and TurnResult slicing remain intact. Marker saves use the existing
Session journal boundary. Cancel-before-commit performs no marker append;
commit-before-cancel retains the necessary save and does not claim rollback.
The Session retains accepted work through cancellation and required saves.
An explicit `session_resume`
continues only the original failed save and candidate without rerunning utility
or tools. Force/close and resource retirement retain their real worker joins.

See [`tests/`](tests/) and [docs/development.md](../../docs/development.md) for
the current in-process owner, extension, lifecycle hook, and storage verification
suites. No live-model or TUI validation is claimed.

## Source-owned observation

`Host::events_subscribe` returns a local `EventSubscription` with its fixed
`SubscribeResult` baseline and a `recv` stream. `crates/host` carries these
same payloads through typed subscriptions and stdio/WSS push notifications.
Registration is connection-bound and precedes per-owner baseline collection.
Host/Agent/Session/Turn scopes continue covering later direct descendants.
Dropping a handle or ending its connection never cancels Session work.

`session.delegate` and `agent(delegate)` assign one task to an existing
Session. `agent(create)` records `created_by_session_id` independently of
historical delegation metadata. A supplied task gets first claim via
`initial_task_id`, deferring `message.accepted` publication until after Session
registration; ordinary `send` messages use the batched Agent lane. `agent(delegate)`
and `agent(send)` freeze `ResolvedTarget` (`session` and `binding_revision`)
before async approval or `before_toolcall` gates in both `ask` and `auto` modes
and re-verify the frozen revision, alias and `children` membership before execution.
`session.delegations` and `StateEvent::Delegation` expose separate `execution`
and `delivery` facts. `DelegationTerminal::Executed` identifies the actual
Turn and outcome; `NotExecuted` records a fault without inventing a Turn.
Tool associations and consumed result messages preserve recorded facts without
rewriting startup results, restoring execution or retaining child histories.

`turn_output_read` and `toolcall_output_read` resolve Turn/ToolCall identity and
the explicit UTF-8 `[start, end)` byte range under a single Session lock. `end`
is fixed for one catch-up operation; `max_bytes` chooses a page, rounding forward
only when needed to return one complete UTF-8 character.
Streamed text, complete Runtime history, execution completion and persistence
confirmation remain distinct facts. The Session increments one response index
throughout the public Turn. Tool identity includes the original Turn.

Streaming tool output flows directly through `ToolBatchContext.output_emitter`
(`session/runner/native.rs`, `session/runner/external_agent/coordinator.rs`),
which Runtime binds into a call-scoped `BoundToolOutputSink` exposed to tools
via `ToolContext::emit_output()` (`host-runtime/src/tools/tool.rs`). Final
`ToolResult` text is not re-emitted as invented process output.

The Session receives model-call progress directly from the shared driver.
`TurnInfo` and `turn.state` carry `ModelRetryProgress::{Waiting { .. }, Requesting { .. }}`
with actual attempt counts, the original response index, structured Fault and
source RFC3339 retry time (only in `Waiting`).
`HistoryEntry::Summary` and `HistoryItemData::Summary` are removed; compaction
summaries persist strictly as `HistoryEntry::Compaction`.
`compaction::{estimate_context, prepare, prepare_automatic}` unify optional
`anchor: Option<UsageAnchor>` and `history_indices: Option<&[usize]>`.
`SessionUsageLabels` excludes unused `default_model` and `created_at_ms` fields.
A waiting cancellation does not increment the actual-call count. Retry clearing
is a normal state change, including for state-only subscribers.

`Host::history_read` accepts `direction` (`forward` by default, or `backward` for
a recent window) and captures an exclusive `upper_bound` on the first page. Every
page remains oldest-to-newest; the opaque cursor binds Session, Host incarnation,
direction, next boundary and the same fixed upper bound. Later appends stay outside
that window. Loaded histories slice only the requested rows. Cold persistent reads
validate the whole file before projecting a page, without loading a Runner or
restoring old execution. The public projection exposes record facts, not raw JSONL
or internal Loop identities. Public interaction IDs are stable
Host-format IDs mapped by the original Session to actual Runtime interactions;
request, state and settlement projections reuse them. `Host::answer_interaction`
routes through the original Session interaction owner and is exposed by the
shared transport operation table.

`Host::turn_result_snapshot` also reads actual saved terminal results after
persistent reopen, without restoring old execution. `TurnResultSnapshot` carries
ordered `records` and either `origin: "retained"` with `info`, `config` and
`load_id`, or `origin: "saved"` with `terminal` after all records. Current active/finalizing
ownership takes precedence over disk reads (see `src/query.rs`).

Host directory selection (`workspace_roots/list/mkdir`) normally needs no
Session. Opt-in file browsing can use a Session's committed workspace via its
owner query for that list request only. Configured roots still publish with the
Host snapshot. `mkdir` retains its owned worker, shutdown barrier and receipt.
See the [directory API](../host/README.md#directory-selection-and-file-references).

## Declared configuration ownership

The `config` module owns pure Host values, path selection and JSON/Role loading. Host
re-exports its values and owns resource preparation, stable identities, durable
publication and reload receipts. Directory startup preserves saved identities
and history while preparing this startup's source configuration, including
logging and network. It never starts with saved defaults and reloads afterward.

Declared Agent keys live in optional `configuration_source` owner metadata,
separate from native `AgentConfig`. The first Agent save binds the key. Later
startup/reload reuses that identity without creating another Session.
Missing declarations fail before startup writes or reload publication, retaining
existing records and the running configuration. File-managed Agents reject ordinary
configuration/name updates. Explicit deletion keeps the existing lifecycle and exact
child scope; it does not edit declarations. Other owner controls and independent
Session updates keep their semantics.

`host.reload` owns directory parsing, full validation, Host publication and
sequential direct Agent updates, awaiting completion and returning terminal
`HostReloadResult` (`applied`, `partially_applied`, `restart_required`, or
`failed`) directly. Startup and reload preserve existing Session model settings
without automatic migration; removing a referenced model surfaces
`SessionResourceMissing` on the next Turn binding. Individual Agent failure
produces `partially_applied` (`session_error: None`), with no rollback or
automatic retry. Its accepted worker remains part of shutdown ownership after a
caller disconnects.
See [the configuration guide](../../docs/guide.md) for the public layout.
