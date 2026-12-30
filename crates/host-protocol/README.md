# MiniCore Host protocol foundation

> - **Purpose**: Shared wire DTOs, IDs, Fault registry (`src/fault.rs`), and canonical 61-method RPC catalog (`src/catalog.rs`).
> - **Baseline**: `0.28.0` · **Updated**: `2026-12-30`
> - **Update when**: Public wire DTOs, ID grammars, Fault kinds, or RPC catalog entries change.

Shared value contracts for the design in [SPEC.md](../../SPEC.md).
This crate does not implement Host services, authentication, execution, storage,
transports, or TUI integration. A method's presence in the canonical catalog is
not a claim that its handler is implemented.

## Source organization

Public value types remain available from the crate root. Functional families
keep their requests, facts, and receipts together:

- [`rpc.rs`](src/rpc.rs) provides shared generic JSON-RPC 2.0 request,
  notification, response and error envelopes.
- [`connection.rs`](src/connection.rs) contains caller wait options, actual
  connection/control facts, and Host shutdown contracts.
- [`agent_control.rs`](src/agent_control.rs) and
  [`session_control.rs`](src/session_control.rs) contain the respective owner
  controls (including `ApprovalDecision`, `ApprovalRisk`, and
  `InteractionAnswerRequest`). Agent start and stop share one module.
- [`metadata.rs`](src/metadata.rs) contains Agent/Session metadata updates and
  their shared save/commit result; [`input.rs`](src/input.rs) contains the two
  input queues (`QueuedInputRecord` includes optional `delegation_task_id` and
  omits empty `delegations`) and explicit input removal.
- [`compaction.rs`](src/compaction.rs) contains manual compaction and cancellation
  requests alongside their progress, result, and receipt types.
- [`descriptions.rs`](src/descriptions.rs) contains sanitized, secret-free
  `HostConfigDescription`, `ProviderDescription`, `ModelDescription`,
  `NetworkDescription`, `LogDescription`, `RemoteDescription`, and package-level
  extension discovery DTOs (`HostExtensionsSnapshot`, `ExtensionPackageDescription`,
  `ExtensionCommandScope`, and `ExternalAgentCapabilityDescription`).
  `ExtensionPackageDescription.model_provider` reports model support independently
  of `external_agent`. `ProviderApi::Extension` uses a tagged object; a bare
  driver ID still selects `ProviderApi::External`.
  `ModelDescription.stream` reports the explicit Responses model override
  (`sse` or `wss`). When omitted, the model inherits `ProviderDescription.stream`,
  with `sse` as the Responses default.
- [`config/external_agent.rs`](src/config/external_agent.rs) defines validated
  `ExtensionId` and `ExternalAgentId` configuration names, `AgentSource`, and
  `OrderedJsonObject` extension settings.
- [`extension_call.rs`](src/extension_call.rs) contains `ExtensionCallRequest` and
  `ExtensionCallResult` for command data, revision tokens and pagination.
  Only `session` scope accepts an `ExtensionCallSession` (`session_id`, `binding`) and an optional
  `expected_session_revision`; `host` scope rejects both.
- [`ownership.rs`](src/ownership.rs) contains `SessionOrigin` and the recorded
  `DelegationAssociation` shared across queues, history and observations. Its
  optional `parent_task_message_id` links nested tasks and its single optional
  `terminal` distinguishes a Turn outcome from a failure before execution.
- [`delegation.rs`](src/delegation.rs) defines `session.delegate` acceptance,
  per-Turn model and reasoning overrides, and `session.delegations` snapshots
  (with `parent_task_message_id` and `DelegationSnapshot::to_association()`).
  Execution status and result delivery to the caller are independent.
- [`rebind.rs`](src/rebind.rs) defines binding previews, changes and reconciliation.
  Use `blocking_kinds` for control flow and `blocking_reasons` for display.
  Omitted overrides preserve the Session selection;
  explicit null clears only `workspace` or `web_search`.
- [`history.rs`](src/history.rs) defines execution and replay provenance,
  portable history entries, continuity and delivery facts. `history_scope` applies
  to one send. Version 0.26.11 removes `message.send.bootstrap_fit` and
  `BootstrapFitPolicy`. Protocol v4 process drivers use strict recovery and
  do not support structured history import. Text handoff
  coverage uses `compact_handoff` with `omitted_turns` and `truncated_items`.
- [`observation.rs`](src/observation.rs) defines scopes, source identities,
  UTF-8 range contracts, and `ModelRetryProgress` (`Waiting` / `Requesting`).
- [`usage.rs`](src/usage.rs) contains `UsageQueryRequest`/`UsageQueryResult` DTOs.
- [`reload.rs`](src/reload.rs) contains `HostReloadRequest` and terminal
  `HostReloadResult` (`applied`, `partially_applied`, `restart_required`,
  `failed`).
- [`receipt.rs`](src/receipt.rs) contains creation receipt contracts; concrete
  control receipts omit redundant `.kind` wrapper tags via `control_receipt!`.
- [`descriptions.rs`](src/descriptions.rs) also contains `ToolListRequest` and
  `ToolListTarget`. The `minicore-host` crate reexports these same types.
- [`catalog.rs`](src/catalog.rs) remains the sole method-name catalog. Transport
  operation definitions refer to its `Method` variants.

Splitting these modules into families preserves root exports and direct business
ownership; intentional wire changes are tracked in [CHANGELOG.md](../../CHANGELOG.md).

## Invariants

- Generated MiniCore object/operation IDs are distinct Rust newtypes, encoded as
  exactly 20 lowercase symbols from `0123456789abcdefghjkmnpqrstvwxyz`.
  `new_id()` and `Type::new()` return errors when the OS CSPRNG fails. There is
  no weak fallback, prefix, sorting meaning or application deduplication service.
  Configuration-named identifiers (`ExtensionId`, `ExternalAgentId`) use their
  own validated slug grammar and reserved-name checks (`src/config/external_agent.rs`).
  Upstream ToolCall IDs remain unchanged.
- Live Session targets contain only `session_id`. `SessionRef` freezes the Agent
  and Session at the time of a historical fact. Binding-sensitive requests must
  supply `binding` as `{"mode":"current"}` or `{"mode":"revision","binding_revision":3}`.
  Session mode inherits its direct Agent when omitted; a memory Agent cannot own
  a persistent Session.
- `Revision`, `BindingRevision`, `ConfigRevision` and `ControllerRevision` use unsigned `u64` integers
  in Rust and JSON, not IDs or timestamps. Consumers must retain integer precision
  and compare only within the documented Host incarnation and owner scope. Owners
  must use checked increments. Wall-clock metadata is separately encoded by `Timestamp` as UTC RFC3339;
  comparison uses chronological instants, with input offsets normalized to UTC.
- Requests carry text, message correlation and a target, never CallerContext,
  operation rights, attachment payloads or caller waiting options. Paths are not
  read or rewritten by message contracts. `message.send` accepts empty text at
  the protocol boundary. `session.delegate` requires nonblank task text.
- `session.delegate` returns `task_message_id`, `accepted` and a `snapshot` under
  `result`. Execution can be `not_executed` with no Turn ID or Turn outcome.
  `session.delegations` lists incoming and outgoing tasks for a `target`, or
  looks up exactly one `task_message_id` or `operation_id` with an optional
  `target`. An exact lookup reports `found` or `not_retained` explicitly.
- `SessionOrigin` records who created a Session. `MessageSource` records who
  sent each message. Both use `kind: "automation"` with an `automation_id` of
  type `ExtensionId` for Automation. User and Automation messages share the
  main FIFO (`InputChannel::User`).
- `MessageAcceptedFacts` (`delivery`, `queue`, `controller_revision`, `load_id`,
  `start_error`) describes acceptance, actual queue and already-known startup
  facts. `message.send` returns it in `result`; `AgentCreateResult` and
  `SessionCreateResult` carry it under optional `result.accepted` (rejecting
  explicit `null`). It never implies a bound Turn, successful execution or saved
  history.
- Create receipt identities exactly match published objects. Earlier successful
  steps survive later failure. Message fields appear only for a requested message
  and acceptance facts only for a succeeded message step. Progress queries may
  contain pending/running; `validate_call_return()` rejects them in ordinary
  creation-call returns.
- Fault type/code pairs and explicit classification are registered centrally in
  `src/fault.rs` (82 registered `FaultKind` leaves) and cataloged in
  [docs/error-codes.md](../../docs/error-codes.md)
  (kept in sync by `tests/suite/unknown_faults.rs`). Details are typed and limited to
  relevant branches. Retry hints are not retry permission. `CallError` preserves
  client-side timeout/connection/protocol provenance rather than manufacturing
  server facts.
- `UpstreamDetails` preserves safe provider type/code, HTTP status and request ID
  on registered model, interrupted-stream and compaction failure branches.
  The safe readable reason stays in `Fault.message` without duplicating
  structured metadata text lines; saved terminal history keeps that same reason.
  Source metadata is not a retry authorization or a new error-storage service.

## Configuration

Effective `AgentConfig` and `SessionConfig` are complete values. Fields reused by
SessionDefaults, creation overrides and update patches have identical types.
Patches replace complete structures and arrays; an empty tool array clears tools.
Only `workspace` accepts null to clear. Omission on creation selects the captured
Agent default; omission on update retains the current independent Session value.
Candidate construction does not mutate the original, and invalid in-process
configurations fail serialization too.

`AgentConfig.instructions` and `SessionConfig.instructions` are optional text
(default empty), alongside `Role.instructions`. They use the same name in
creation overrides and update patches; omission retains/selects the owner value,
empty text clears it and null is rejected. Directory loading resolves the Role
reference before owners receive native configurations. Agent declaration keys
are optional owner `configuration_source` metadata, never configuration fields.
`HostReloadRequest` contains only `operation_id` and `expected_revision`;
`host.reload` awaits completion and returns terminal `HostReloadResult` directly
(`applied`, `partially_applied`, `restart_required`, or `failed`), preserving
per-Agent facts without a retained `Receipt` polling store.

The `default` model in `Default` implementations is an unresolved selection
reference, not evidence of a configured provider. `ConfigResources` validates
actual Host references without sending model requests, executing tools, replacing
resources, changing process cwd or granting permissions. Production owners must
perform this check and appropriate version/state checks before publishing values.

Supported Session execution settings include Runtime timeouts, compaction,
and per-Turn tool approval (`model_retries` is configured at Host level in
`host.json`). `execution.approval` defaults to `ask`, with `auto`
as the explicit alternative. No event capacity, tool-round cap, entity
limit, input-size limit or application quota is introduced. The inherited Runtime ModelRef grammar
(1–256 bytes) and model retry/deadline legal ranges are documented constraints of
that dependency, not new Host admission controls.

## Calls and staging

In-process `Host` methods place the trusted owner-created `CallerContext` outside the
request. `HostClient` / `SessionClient` take caller-side `CallOptions`, with a positive integer
millisecond deadline defaulting to 30000. The client times the entire wait once
using its monotonic clock. These value contracts do not cancel work, retry writes,
rebind old connections, or claim that a stopped waiter stops accepted execution.

JSON-RPC message.send params are exactly SendMessage. A normal result contains
the full receipt, without a serialized Rust Result wrapper. `RpcResponse<T>`
rejects simultaneous result/error. Business Faults are error.data and retain their
own code separately from the JSON-RPC code. Timeout/connection errors remain local.
Owners construct registered Fault leaves. Deserialization also preserves newer
unrecognized peer leaves and opaque details; `kind()` then returns `None`.
Registered type/code/details combinations remain strictly validated.

Tagged unit variants use Rust empty-struct variant syntax (`{}`) with `#[serde(deny_unknown_fields)]`:
`SessionOrigin::{User, Agent} {}`, `MessageSource::User {}`,
`CreateStep::{Pending, Running, Succeeded, NotAttempted} {}`,
`CompactionOutcome::{Unchanged, Cancelled} {}`, and
`CompactionState::{Preparing, Summarizing, Merging} {}`.
Wire JSON retains the discriminator tag object (for example `{"kind":"user"}`,
`{"status":"pending"}`, `{"outcome":"unchanged"}`) and rejects unexpected fields.

`PUBLIC_METHODS` and `METHOD_CATALOG` enumerate 61 resource methods, including
`session.rebind.preview`, `session.rebind`, `session.reconcile`, `session.delegate`
and `session.delegations`.
Host state events are not a new `host.state` method. The catalog describes canonical
names, interaction forms and access requirements; the transport router reports
its supported methods. `events.unsubscribe` requires ownership of the observation
rather than Host business-operation rights.

The obsolete implementation-stage Rust API (`ImplementationStage`, `planned_stage`,
`MethodAvailability`, `MethodCapability`, `staged_catalog`, and `require_implemented`)
has been removed. The registered `HOST_METHOD_UNAVAILABLE` Fault remains available
for a canonical method without an active handler.

## Validation and limits

See [`tests/`](tests/) and [docs/development.md](../../docs/development.md) for
verification commands. Tests cover
ID grammar and unbiased encoding; ownership/mode/config rules; invalid request and
receipt combinations; Fault registry and typed details; connection/control facts;
method completeness; and local/RPC wire equivalence. These are contract tests, not
live provider, Runtime, storage durability, WSS or TUI acceptance tests.

This crate is a member of the root workspace and uses its committed `Cargo.lock`.
No standalone workspace, lockfile or local Runtime patch is required.

## Stable history observation

`HistoryReadRequest` carries `cursor`, positive `limit`, optional `direction`
(`forward` by default, `backward` for tail-first reading), and optional
`anchor_turn_id` (mutually exclusive with `cursor` for direct active-route Turn
positioning). `HistoryPageData` returns `items`, `next_cursor` and the captured
exclusive `upper_bound`. Each page is oldest-to-newest, and later appends do not
enter the fixed pagination window. Cursors bind the actual Session, Host
incarnation and requested direction.

Core history records expose original native positions and applicable Turn/response
identity, with UTC owner timestamps. Bound-input and completion events and saved
Turn results use the same positions. Unbound inputs and cold saved results do not
acquire fabricated record positions or LoadIds. `turn.result` (`TurnResultSnapshot`,
defined in [`../host-core/src/query.rs`](../host-core/src/query.rs)) flattens
`origin: "retained" | "saved"` alongside strictly ordered `records` (`item` /
`partial`) and branch-specific fields (`load_id`/`info`/`config` vs `terminal`).
Host object schema 3 and history schema 3 retain these facts; old envelope
versions are rejected without migration.

`DirectoryRoots`, `DirectoryListRequest/Result` and `DirectoryMkdirRequest/Receipt`
are Host-level directory selection contracts. `DirectoryListRequest` can opt in
to files and reference a Session workspace for that read. `workspace.mkdir` uses
the existing control receipt envelope and Host Fault registry. See the
[directory API](../host/README.md#directory-selection-and-file-references).
