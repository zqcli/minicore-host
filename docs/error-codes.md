# Error Codes & Diagnostic Taxonomy

> - **Purpose**: Authoritative registry of all MiniCore `FaultKind` error codes (`1xxx–4xxx`), `FaultDetails` schemas, client `CallError` mappings, internal-to-public error boundaries, and `diagnostic_id` log correlation.
> - **Baseline**: `0.26.10` · **Updated**: `2026-12-21`
> - **Update when**: Adding or modifying any `FaultKind`, `FaultClass`, `FaultDetails` schema, `allows_retry_after_ms` flag, or `CallError` mapping in [`crates/host-protocol/src/fault.rs`](../crates/host-protocol/src/fault.rs). Keep normative error-handling semantics in [SPEC.md](../SPEC.md#11-异常与错误处理).

## Table of Contents

- [Architecture & error boundaries](#architecture--error-boundaries)
- [Registration & maintenance rules](#registration--maintenance-rules)
- [Domain overview](#domain-overview)
- [1xxx — Host & client transport (`HOST_*`)](#1xxx--host--client-transport-host_)
- [2xxx — Agent (`AGENT_*`)](#2xxx--agent-agent_)
- [3xxx — Session (`SESSION_*`)](#3xxx--session-session_)
- [4xxx — Turn & model (`TURN_*`)](#4xxx--turn--model-turn_)
- [Structured `FaultDetails` schemas & `CallError`](#structured-faultdetails-schemas--callerror)
- [Related documentation](#related-documentation)

---

## Architecture & error boundaries

MiniCore separates **external raw failures**, **internal execution errors**, **public protocol faults**, and **client presentation**:

1. **External raw sources** (`crates/host-provider`, `crates/host-core` `local_tools` & `extensions`, external drivers, OS/Git):
   - Provider HTTP/SSE/WebSocket errors are credential-redacted and parsed to pass through actual upstream messages and structured metadata (`http_status`, `provider_type`, `provider_code`, `request_id`, `retry_after`).
   - Ordinary tool business failures (missing file, non-zero exit code, signal-killed/timed-out command, fixable arguments) return structured `ToolResultOutcome::Failed` to the model rather than failing the Turn.
2. **Internal execution primitives** (`crates/host-runtime`):
   - `ModelError` (`ModelErrorKind`, `DeliveryState`, `RetryHint`, `DiagnosticSummary`, `ModelUpstreamDetails`) governs `ModelDriver`'s single bounded retry boundary.
   - `ToolError` (`Cancelled`, `Failed(Option<Box<str>>)`, `TimedOut`, `Panicked`, `InvalidInvocation(Option<Box<str>>)`, `Internal(Option<Box<str>>)` — bounded to 256 sanitized UTF-8 bytes) separates cancellation/business failures from tool infrastructure faults (`Internal`/`Panicked`).
3. **Public protocol & log boundary** (`crates/host-protocol`, `crates/host-runtime` `diagnostics`, `crates/host-core`, `crates/host`):
   - Owners fold internal errors into registered `Fault` values (`type`, `code`, `message`, optional `diagnostic_id`, typed `details`, optional `retry_after_ms`).
   - Primary Turn, Compaction, Session preparation, History write, Tool cleanup, and Host shutdown faults attach a short `diagnostic_id` (`d_` + 8 canonical symbols via `Fault::ensure_diagnostic_id()`, preserving any origin ID) so UI `/error` views and `host.log` records correlate 1-to-1.
   - **`host.log` privacy contract**: diagnostic logs record scalar metadata only (`fault_type`, `fault_code`, `diagnostic_id`, `upstream_status`, `upstream_request_id`, `provider_type`, `provider_code`, `retry_after_ms`) — never prompts, outputs, credentials, or raw error text.
4. **Client presentation** (`../minicore-tui`, `../minicore-web`):
   - Clients display `Fault` / `CallError` via shared formatters (e.g. `minicore-tui/src/fault.rs`), never parse `Fault.message` for control flow, and retain unrecognized future leaves (`UnrecognizedIdentity`) without fabricating a known class.

---

## Registration & maintenance rules

- **Single source of truth**: Every registered leaf code is defined once in the `fault_registry!` macro in [`crates/host-protocol/src/fault.rs`](../crates/host-protocol/src/fault.rs). Never hand-type numeric codes or type strings at call sites.
- **Immutability**: Once a numeric code is published, never reassign it to a different meaning.
- **Minimal orthogonal taxonomy**: Only add a new leaf code when callers or frontends genuinely need a distinct programmatic branch or domain diagnostic. Do **not** add vendor-specific model codes — use the existing `42xx` leaves plus raw upstream passthrough in `Fault.message` and `UpstreamDetails`.
- **Mandatory doc sync**: Whenever `fault_registry!` changes, update the tables below in the same change. Automated test `error_codes_doc_matches_fault_registry` in [`crates/host-protocol/tests/suite/unknown_faults.rs`](../crates/host-protocol/tests/suite/unknown_faults.rs) enforces that every registered `FaultKind` code and `type_name` is documented here.

---

## Domain overview

| Range | Prefix | Count | Ownership & scope |
| --- | --- | --- | --- |
| `1000–1999` | `HOST_` | 22 | Host service, access control, shared storage, catalogs, config, Host workspace queries, and Host unexpected internals (`1999`) |
| `2000–2999` | `AGENT_` | 7 | Agent configuration, lifecycle, lookup, deletion, and Agent unexpected internals (`2999`) |
| `3000–3999` | `SESSION_` | 43 | Session lifecycle, busy state, input/queue, history read/write, config/resources, binding/rebind, outputs/cursors, interactions, compaction, Session workspace/diff, deletion, and Session unexpected internals (`3999`) |
| `4000–4999` | `TURN_` | 11 | Turn execution, model upstream & local/stream failures (`4201–4299`), external session lookup (`4301`), and Turn unexpected internals (`4999`) |

Total registered leaves: **83**.

---

## 1xxx — Host & client transport (`HOST_*`)

| Code | Type | Details | `retry_after_ms` | Meaning & typical trigger |
| --- | --- | --- | --- | --- |
| `1001` | `HOST_ACCESS_INVALID` | None | No | Caller authentication/access credentials or connection handshake are invalid or rejected |
| `1002` | `HOST_ACCESS_READ_ONLY` | None | No | Mutation requested over a read-only Host connection or while another controller holds write control |
| `1003` | `HOST_OWNERSHIP_MISMATCH` | None | No | Target reference does not belong to this Host instance or incarnation |
| `1004` | `HOST_ACCESS_FORBIDDEN` | None | No | Caller connection is authenticated but forbidden from calling this method or accessing this target (e.g. restricted Automation scope) |
| `1101` | `HOST_STORAGE_UNAVAILABLE` | None | No | Shared Host storage root or durable metadata backend is unavailable, locked, or failed I/O |
| `1201` | `HOST_AGENT_NOT_FOUND` | None | No | Referenced `AgentId` does not exist on this Host |
| `1301` | `HOST_LIFECYCLE_UNAVAILABLE` | None | No | Host is starting, draining, stopping, or stopped and cannot accept this operation |
| `1401` | `HOST_METHOD_UNAVAILABLE` | None | No | Requested RPC method is disabled or unavailable on this Host/transport |
| `1501` | `HOST_OBSERVATION_INVALID` | None | No | Observation subscription parameters or scope are invalid |
| `1503` | `HOST_OBSERVATION_RESYNC_REQUIRED` | None | No | Live event stream lagged or reset; client must re-read authoritative snapshots |
| `1601` | `HOST_CONFIG_INVALID` | None | No | Host configuration (`host.json`, reload candidate, network selection, or directory schema) failed validation |
| `1602` | `HOST_CONFIG_CONFLICT` | None | No | Host configuration reload or update conflicts with active state or requires a process restart |
| `1701` | `HOST_WORKSPACE_PATH_INVALID` | None | No | Host workspace path syntax is invalid (empty, NUL, disallowed traversal, or malformed) |
| `1702` | `HOST_WORKSPACE_OUTSIDE_ROOTS` | None | No | Requested Host workspace path escapes configured workspace roots |
| `1703` | `HOST_WORKSPACE_NOT_FOUND` | None | No | Requested Host workspace path does not exist |
| `1704` | `HOST_WORKSPACE_NOT_DIRECTORY` | None | No | Target Host workspace path exists but is not a directory |
| `1705` | `HOST_WORKSPACE_ALREADY_EXISTS` | None | No | Directory creation target already exists |
| `1706` | `HOST_WORKSPACE_RANGE_INVALID` | None | No | Host workspace listing page limit or range parameter is out of bounds |
| `1707` | `HOST_WORKSPACE_CURSOR_INVALID` | None | No | Host workspace pagination cursor is malformed or invalid |
| `1708` | `HOST_WORKSPACE_IO_FAILED` | None | No | OS filesystem I/O failed while listing or creating a Host workspace directory |
| `1709` | `HOST_WORKSPACE_UNSUPPORTED` | None | No | Host workspace query is unsupported in the current Host configuration or platform |
| `1999` | `HOST_INTERNAL_UNEXPECTED` | None | No | Unexpected internal Host failure, invariant violation, or task panic |

---

## 2xxx — Agent (`AGENT_*`)

| Code | Type | Details | `retry_after_ms` | Meaning & typical trigger |
| --- | --- | --- | --- | --- |
| `2101` | `AGENT_CONFIG_INVALID` | None | No | Agent configuration or update candidate failed validation; prior configuration remains active |
| `2102` | `AGENT_CONFIG_CONFLICT` | None | No | Agent configuration update conflicts with current revision, mode, or active state |
| `2201` | `AGENT_LIFECYCLE_UNAVAILABLE` | None | No | Agent is stopped, stopping, or disabled and cannot perform the requested action |
| `2202` | `AGENT_SESSION_NOT_FOUND` | None | No | Referenced `SessionId` does not exist under this Agent |
| `2301` | `AGENT_DELETE_INVALID` | None | No | Agent cannot be deleted in its current state (e.g. active work or invalid delete precondition) |
| `2302` | `AGENT_DELETE_FAILED` | None | No | Agent deletion failed during cleanup or storage removal |
| `2999` | `AGENT_INTERNAL_UNEXPECTED` | None | No | Unexpected internal Agent failure, invariant violation, or task panic |

---

## 3xxx — Session (`SESSION_*`)

| Code | Type | Details | `retry_after_ms` | Meaning & typical trigger |
| --- | --- | --- | --- | --- |
| `3101` | `SESSION_LIFECYCLE_CLOSED` | None | No | Operation is forbidden on an already `closed` Session |
| `3102` | `SESSION_LIFECYCLE_CLOSING` | None | No | Operation rejected because the Session is `closing` or being deleted |
| `3103` | `SESSION_BUSY` | None | No | Session is currently running a Turn, compacting, or executing a conflicting operation |
| `3104` | `SESSION_DELEGATION_ACTIVE` | None | No | Operation rejected because the Session is an active delegated child inside a live Team scope |
| `3105` | `SESSION_TEAM_SCOPE_ACTIVE` | None | No | Operation rejected because the root Session still owns an active or unretired Team scope |
| `3106` | `SESSION_RECONCILE_REQUIRED` | None | No | Session metadata persistence outcome is uncertain and requires explicit reconciliation before further execution |
| `3201` | `SESSION_TURN_NOT_FOUND` | None | No | Referenced `TurnId` does not exist in this Session |
| `3202` | `SESSION_INPUT_NOT_FOUND` | None | No | Referenced queued `MessageId` was not found (e.g. already bound or removed) |
| `3203` | `SESSION_INPUT_ALREADY_BOUND` | None | No | Queued input cannot be edited/removed because it is already bound to a Turn |
| `3204` | `SESSION_INPUT_INVALID` | None | No | Submitted message or queue update failed validation (e.g. invalid target, empty/malformed payload) |
| `3205` | `SESSION_OWNERSHIP_MISMATCH` | None | No | Reference or delegation scope does not match this Session |
| `3301` | `SESSION_HISTORY_WRITE_FAILED` | `HistoryWrite` | No | Appending or syncing `history.jsonl` failed (`stage: "write" \| "sync"`); Session blocks further unsafe writes |
| `3302` | `SESSION_HISTORY_LOAD_FAILED` | `HistoryLoad` | No | Reading or validating `history.jsonl` failed (corrupt/truncated record), with `line`/`byte_offset` when known |
| `3303` | `SESSION_HISTORY_CAPACITY_EXCEEDED` | None | No | Projected history and prompt exceed target wire frame or context capacity without silent truncation |
| `3304` | `SESSION_TREE_UNSUPPORTED` | None | No | In-place tree selection is unavailable while a remote conversation is associated with the Session or its creation is pending, regardless of driver. Use `/new` or `/fork` |
| `3401` | `SESSION_CONFIG_INVALID` | None | No | Session configuration, overrides, fork/tree selection, or model preference failed validation; includes incompatible recovery identity. Host retains the binding |
| `3402` | `SESSION_CONFIG_CONFLICT` | None | No | Session configuration conflicts with current revision or immutable constraints, or a strict remote creation remains unresolved and blocks another creation |
| `3403` | `SESSION_RESOURCE_MISSING` | None | No | Required execution resource (configured model, provider, toolset, or runtime executor) is unavailable |
| `3404` | `SESSION_BINDING_CONFLICT` | None | No | Session Agent binding revision does not match the caller's expected binding revision |
| `3405` | `SESSION_REBIND_PREVIEW_STALE` | None | No | Session, Agent, Host, or history state drifted after `session.rebind.preview`; re-preview before committing |
| `3501` | `SESSION_OUTPUT_NOT_FOUND` | None | No | Referenced tool output or artifact does not exist in this Session |
| `3502` | `SESSION_OUTPUT_RANGE_INVALID` | None | No | Requested byte/line range for tool output or history window is invalid |
| `3503` | `SESSION_HISTORY_CURSOR_INVALID` | None | No | Paged history or tree query cursor is invalid or out of range |
| `3504` | `SESSION_TOOLCALL_NOT_FOUND` | None | No | Referenced `ToolCallId` does not exist in this Session |
| `3601` | `SESSION_INTERACTION_NOT_PENDING` | None | No | Approval interaction is no longer pending (already settled or cancelled) |
| `3602` | `SESSION_INTERACTION_ANSWER_INVALID` | None | No | Submitted interaction answer does not match the pending request schema or allowed options |
| `3701` | `SESSION_COMPACTION_NOT_FOUND` | None | No | Referenced compaction operation does not exist or has no active compaction to cancel |
| `3702` | `SESSION_COMPACTION_FAILED` | `Upstream` | No | Context compaction failed (utility model error, timeout, or commit failure); original context remains intact |
| `3801` | `SESSION_WORKSPACE_UNAVAILABLE` | None | No | Session has no configured workspace or workspace root is inaccessible |
| `3802` | `SESSION_WORKSPACE_PATH_INVALID` | None | No | Session workspace file/diff path is invalid or escapes the workspace root |
| `3803` | `SESSION_WORKSPACE_PATH_NOT_FOUND` | None | No | Requested file or directory does not exist in the Session workspace |
| `3804` | `SESSION_WORKSPACE_RANGE_INVALID` | None | No | Requested file/diff range or page limit is invalid |
| `3805` | `SESSION_WORKSPACE_CURSOR_INVALID` | None | No | Session workspace or diff pagination cursor is invalid |
| `3806` | `SESSION_WORKSPACE_READ_FAILED` | None | No | Reading file contents or Git change data in the Session workspace failed |
| `3807` | `SESSION_WORKSPACE_UNSUPPORTED` | None | No | Requested workspace or diff capability is unsupported (e.g. binary file or unsupported mode) |
| `3808` | `SESSION_WORKSPACE_NOT_REPOSITORY` | None | No | Git status/diff requested for a Session workspace that is not inside a Git repository |
| `3809` | `SESSION_CHANGE_NOT_FOUND` | None | No | Requested changed file entry is no longer present in the diff source |
| `3810` | `SESSION_CHANGE_SOURCE_UNAVAILABLE` | None | No | Requested diff source (e.g. Git binary or session edit journal) is unavailable |
| `3811` | `SESSION_WORKSPACE_QUERY_CANCELLED` | None | No | Session workspace or diff query was cancelled before completion |
| `3812` | `SESSION_WORKSPACE_QUERY_DEADLINE` | None | No | Session workspace or diff query exceeded its execution deadline |
| `3901` | `SESSION_DELETE_INVALID` | None | No | Session cannot be deleted in its current state |
| `3902` | `SESSION_DELETE_FAILED` | None | No | Session deletion failed during cleanup or storage removal |
| `3999` | `SESSION_INTERNAL_UNEXPECTED` | None | No | Unexpected internal Session failure, invariant violation, or task panic |

---

## 4xxx — Turn & model (`TURN_*`)

| Code | Type | Details | `retry_after_ms` | Meaning & typical trigger |
| --- | --- | --- | --- | --- |
| `4201` | `TURN_MODEL_UPSTREAM_RATE_LIMITED` | `Upstream` | Yes | Upstream provider rejected request due to short-term rate limiting (HTTP `429` or recognized rate-limit code) |
| `4202` | `TURN_MODEL_UPSTREAM_OVERLOADED` | `Upstream` | Yes | Upstream provider explicitly reported temporary overload / service unavailability (e.g. HTTP `503`/`529` or overload type) |
| `4203` | `TURN_MODEL_UPSTREAM_QUOTA_EXHAUSTED` | `Upstream` | No | Upstream provider rejected request due to exhausted quota, balance, or billing limit (no automatic retry) |
| `4204` | `TURN_MODEL_UPSTREAM_AUTHENTICATION_FAILED` | `Upstream` | No | Upstream provider rejected credentials (HTTP `401`/`403` auth failure) |
| `4205` | `TURN_MODEL_RESPONSE_REJECTED` | `Upstream` | No | Model response was explicitly refused or blocked by upstream content/safety policy |
| `4206` | `TURN_MODEL_OUTPUT_LIMIT` | `Upstream` | No | Model terminated because output reached the configured/upstream output token limit |
| `4210` | `TURN_MODEL_STREAM_INTERRUPTED` | `Upstream` | No | Established SSE or WebSocket stream dropped or ended before a terminal completion event (`IncompleteResponse` / `StreamInterrupted`); partial output is preserved |
| `4211` | `TURN_MODEL_REQUEST_FAILED` | `Upstream` | No | Local/transport-side model request failure or generic temporary availability failure: missing local credentials, local request encoding/compatibility failure (e.g. cross-protocol replay mismatch, unsupported reasoning, invalid WS URL), DNS/TCP/TLS/proxy connect failure, local `request_timeout_ms` / `model_timeout` expiry (including mid-stream after HTTP `200`/`101`), `Unavailable` (HTTP `425`/`500`/unlisted `5xx`), or unknown delivery outcome |
| `4299` | `TURN_MODEL_UPSTREAM_UNCLASSIFIED` | `Upstream` | No | Confirmed upstream rejection (`http_status >= 400` or upstream `provider_type`/`provider_code`, including `InvalidRequest` and `ContextOverflow`) or malformed/unexpected upstream response not matched to `4201–4206` / `4211`; actual upstream message is passed through in `Fault.message` |
| `4301` | `TURN_EXTERNAL_SESSION_NOT_FOUND` | None | No | External Agent backend explicitly confirmed that the referenced remote session no longer exists or its resume domain no longer matches |
| `4999` | `TURN_INTERNAL_UNEXPECTED` | None | No | Unexpected internal Turn failure: Runtime/provider/tool panic, tool infrastructure/cleanup failure (`ToolError::Internal`/`Panicked`), or internal invariant violation |

AGY returns explicit ACP upstream errors as `4299`, preserving the original
`message` in `Fault.message` except for credential redaction. Do not expose the
RPC `data` object or reclassify errors by message text. Local disconnects and
timeouts remain `4211`. Neither code establishes prompt delivery or permits
automatic replay. Only definitive rejection of `session/new` releases its
creation reservation; an unknown outcome leaves it in place.

---

## Structured `FaultDetails` schemas & `CallError`

| Schema | Allowed codes | Fields |
| --- | --- | --- |
| `HistoryWrite` | `3301` | `stage: "write" \| "sync"` |
| `HistoryLoad` | `3302` | `line?: u64` (1-based), `byte_offset?: u64` |
| `Upstream` | `3702`, `4201–4206`, `4210`, `4211`, `4299` | `http_status?: u16` (omitted for local failures after HTTP `200`/`101`), `provider_type?: string`, `provider_code?: string`, `request_id?: string` |
| `Unrecognized` | Unknown future leaves only | Opaque JSON value preserved verbatim by older clients |

### Client-side `CallError` mapping

`CallError` preserves caller-side provenance without fabricating a server `Receipt` or `Business(Fault)`:

| `CallError` variant | Mapped code & type | Extra metadata |
| --- | --- | --- |
| `Business(Fault)` | Original `Fault` code & type | `Fault.details`, `retry_after_ms`, `diagnostic_id` |
| `WaitTimeout { wait_timeout_ms }` | `1801` `HOST_CLIENT_WAIT_TIMEOUT` | `wait_timeout_ms` (client-local wait deadline) |
| `Connection { message }` | `1802` `HOST_CLIENT_CONNECTION_FAILED` | Sanitized transport disconnect/connect message |
| `Protocol { message }` | `1803` `HOST_CLIENT_PROTOCOL_FAILED` | Local wire/framing validation message |
| `RpcProtocol { rpc_code, message }` | `1803` `HOST_CLIENT_PROTOCOL_FAILED` | Peer JSON-RPC `rpc_code` kept separate from MiniCore code |

---

## Related documentation

- Normative error & logging specification: [SPEC.md §11](../SPEC.md#11-异常与错误处理) · [SPEC.md §12](../SPEC.md#12-统一运行日志)
- Single-source Rust registry: [`crates/host-protocol/src/fault.rs`](../crates/host-protocol/src/fault.rs) · [`crates/host-protocol/README.md`](../crates/host-protocol/README.md)
- Workspace architecture & standards: [docs/architecture.md](architecture.md) · [docs/development.md](development.md) · [docs/requirements.md](requirements.md)
- Terminal frontend presentation: [`../minicore-tui/src/fault.rs`](../../minicore-tui/src/fault.rs) · [`../minicore-tui/docs/architecture.md`](../../minicore-tui/docs/architecture.md)
