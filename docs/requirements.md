# Backend Requirements & Bug Tracker

> - **Purpose**: Active feature roadmap and verified backend bugs owned by `minicore-host` (keep items version-free).
> - **Baseline**: `0.26.8` · **Updated**: `2026-12-21`
> - **Update when**: Adding a new Host requirement or verified bug, moving status (`[ ]` / `[-]` / `[x]`), or closing completed work.
> - **Cross-repo**: Terminal frontend → `../minicore-tui/docs/requirements.md` · Web frontend → `../minicore-web/AGENTS.md`
> - **Status legend**: `[ ]` Planned · `[-]` In progress · `[x]` Completed

---

## Active Bugs & Improvements

### Shutdown & Lifecycle

- [-] **`H24` [P0] Keep active AGY prompts alive and resume the same AGY Session after interruption** (with `../minicore-extension` and TUI `T27`)
  - **Status**: Implemented locally in Host and Extension `0.26.8`; the formal pairing has not been pushed. The former per-prompt deadline caused `4211` even 3.2 s after a successful read.
  - **Extension**: Use `external_agent.prompt_idle_timeout_ms` (default to `model_timeout_ms`) for a shared ACP prompt inactivity timer. Reset on nonempty model/reasoning deltas, real tool progress or completion, dispatched Steer and prompt replies. Ignore keepalives, repeated status and metadata. Pause for approvals and actual Host MCP execution under its own tool budget; handle concurrent calls and cancellation. Keep Stop responsive, require every prompt to settle and bound the wait for missing earlier replies after the latest completes. Distinguish idle expiry from missing acknowledgements in diagnostics. Leave setup, compaction, native model and process-driver budgets unchanged.
  - **Lifetime identity**: For strict drivers (`recovery_scope` set), keep the original remote ID for the life of the Host Session across configuration, source and Agent binding changes. Reuse or `session/resume` only that ID. On mismatch or resume failure retain it and fail before dispatch, without `TextBootstrap`. New Session IDs are independent. Preserve other drivers' recovery and bootstrap policies.
  - **Branch selection**: For every driver, reject in-place selection while a remote conversation is associated or creation is pending (`3304`). Use `/new` or `/fork`. Otherwise retain native tree selection.
  - **Creation**: Await Host sink `begin_remote_creation` before `session/new` to save `Creating`. Call `abort_remote_creation` only on confirmed non-creation. Unknown outcomes block another creation, including after persistent restart. On success immediately await `persist_recovery` before business input; do not repeat it on resume.
  - **Errors and delivery**: Preserve the credential-redacted AGY upstream message under `4299`. Keep local disconnects and timeouts separate (`4211`). Fence the old execution, preserve `uncertain_or_interrupted` independently of recovery and error classification, and never automatically replay business input.
  - **Verify**: Exercise active streams, silence, approvals, long tools, overlapping Steers, Stop and interrupted hot/cold recovery with a controlled ACP peer. Contrast explicit creation rejection with a lost reply. Check identity across source switches and rebind, independent fork/duplicate IDs, blocked branch selection across drivers and native selection without a remote association or pending creation, no duplicate prompt and no dispatch on an incompatible or unavailable target.

- [ ] **`H17` [P2] Secondary internal error & diagnostic cleanup (`compaction`, `prompt`, `transport`, `config`)**
  - **Location**: `crates/host-core/src/{compaction/utility.rs,config/{host,directory}.rs,runtime_resources/{builder,approval}.rs,team/,storage/error.rs,workspace/error.rs,diagnostics.rs}`, `crates/host-runtime/src/{prompt.rs,model/error.rs,model/driver.rs,tools/batch.rs,diagnostics/}`, `crates/host/src/{wss.rs,operations.rs,rpc/,app/{cli,diagnostics}.rs}`
  - **Problem**: Secondary internal boundaries still collapse or mislabel errors: compaction local request-build errors return `CompactionError::InvalidResponse`; prompt preparation 30s timeouts masquerade as `PromptError::Cancelled`; `batch.rs` formats `"tool failed: tool execution failed"` stutter and `"0s"` sub-second display; `ModelError::Display` prints raw Debug fields without `diagnostic.message()`; remote WSS/TLS/PEM loader errors drop HTTP upgrade status and `io::ErrorKind`; config/resource/startup diagnostics omit offending env var/model/tool names or swallow `InitError`; and several storage/workspace/diagnostic errors expose raw Rust `{:?}` formatting or swallow worker `JoinError` panic vs cancel distinction. (`ToolError` bounded detail preservation across `local_tools` / `tools` is already completed.)
  - **Plan**: Clean up these secondary error boundaries without adding new `FaultKind` codes or leaking credentials/payloads: distinguish prompt timeouts from cancellations, map compaction request-build errors to configuration/request failure, preserve safe WSS/TLS/PEM/config identifiers, and replace remaining raw `{:?}` error strings.

- [ ] **`H18` [P3] Evaluate dedicated `ContextOverflow` error code (`42xx`) for programmatic `/compact` guidance**
  - **Location**: `crates/host-protocol/src/fault.rs`, `crates/host-core/src/session/runner/mod.rs`, `docs/error-codes.md`
  - **Problem**: `ModelErrorKind::ContextOverflow` currently maps to `4299 TURN_MODEL_UPSTREAM_UNCLASSIFIED`. Because clients may not parse `Fault.message` for control flow (`SPEC.md` §11), frontends cannot programmatically distinguish context-window overflow from generic upstream errors to offer a one-click `/compact` prompt.
  - **Plan**: Keep `4299` until frontends commit to a dedicated context-overflow recovery affordance; if needed, evaluate introducing a minimal registered leaf (e.g. `4207`) and updating `docs/error-codes.md` and `SPEC.md` together.

- [x] **`H19` [P3] Remove redundant `host-runtime` `DiagnosticCode` / `DiagnosticCategory` and `Fault.message` metadata double-write**
  - **Location**: `crates/host-runtime/src/error.rs`, `crates/host-provider/src/error.rs`, `crates/host-core/src/session/runner/mod.rs`
  - **Resolution**: Removed `DiagnosticCode` and `DiagnosticCategory` from `crates/host-runtime/src/error.rs` (leaving `DiagnosticSummary { message, retryable }`), and removed redundant embedded `provider_type` / `provider_code` / `request_id` text lines from `Fault.message` while preserving them in structured `FaultDetails::Upstream`.

- [ ] **`H16` [P2] Graceful shutdown draining wake safeguard & structured blocker summary**
  - **Location**: `crates/host-core/src/host/{shutdown,query}.rs`, `crates/host-core/src/session/retirement.rs`
  - **Problem**: `HostProcessSnapshot` only exposes `lifecycle`, `shutdown_strategy`, and `shutdown_fault`, so during `HostLifecycle::Draining` frontends cannot display why shutdown is still waiting (active Turns, paused Sessions with queued input, pending interactions, or active saves). Additionally, if a schedulable Session ever retains queued input without an active driver when entering `draining`, `begin_host_shutdown_owned(false)` does not issue a defensive wake.
  - **Plan**: Issue a defensive `wake()` on `begin_host_shutdown_owned(false)` when a Session is still schedulable with queued input and `driver_running == false`, and expose a compact read-only draining blocker summary on `HostProcessSnapshot` (active Turns, paused Sessions with queued input, pending interactions, pending saves) while strictly preserving the `SPEC.md` contract of never auto-forcing or silently discarding queued work (coordinated with `../minicore-tui/docs/requirements.md` `T19`).

### Usage Accounting

- [x] **`H15` [P2] Isolate retained usage write failures from unrelated queries**
  - **Location**: `crates/host-core/src/host/usage.rs`, `crates/host-core/src/usage/`
  - **Problem**: A failed write while retaining a memory Session's usage can cause every later usage query on that Host to fail, including exact queries for unaffected Sessions.
  - **Plan**: Normal retirement writes a frozen usage snapshot up to three times. A final failure logs the Host fault without blocking unrelated queries or claiming retained usage; ledger read faults still surface.

### Provider & Tool Observability

- [ ] **`H23` TODO: Extension Model Provider Network Switching** — Deferred by decision. Keep `ProviderDescription` and the `/network` interaction unchanged. Revisit network selection for extension-backed models when a concrete provider requires it.

- [-] **`H12` [P2] Hosted `web_search` execution & URL citation visibility (`ModelEvent` / `AssistantPart`)**
  - **Location**: `crates/host-runtime/src/model/`, `crates/host-provider/src/responses/`, `crates/host-core/src/session/{live_output,runner}/`, `crates/host-core/src/storage/`
  - **Status**: `ModelEvent::WebSearchUpdate` and `AssistantPart::WebSearch` (streaming `in_progress` / `searching` / `completed`, query/domains/sources, Turn events, and durable history persistence) are implemented. Structured `UrlCitation` / `AssistantPart::Citation` display primitives remain open (provider currently preserves URL annotations on replay items only).
  - **Plan**: Evaluate adding provider-neutral `ModelEvent::UrlCitation` / `AssistantPart::Citation` if frontends need dedicated citation display beyond replay preservation (coordinated with `../minicore-tui/docs/requirements.md`).

### Security & Transport

- [x] **`H1` [P1] Enforce strict pre-auth WS/WSS frame & message limits and isolate per-connection faults**
  - **Location**: `crates/host/src/wss.rs` (`serve_ws` / `serve_wss`; called by `../minicore-tui/src/host/remote.rs`)
  - **Resolution**: Enforced `MAX_PREAUTH_WIRE_BYTES = 64 KiB` (`64 * 1024`) via `PreAuthLimitedIo` on incoming WS/WSS streams until `initialize` access-key authentication succeeds, bypassing the counter via an atomic acquire load once authenticated, and isolating per-connection tasks inside `JoinSet`.

### Delegation & Observability

- [-] **`H5` [P2] Preserve L2 descendant summaries after `memory` child release and enrich `host.log`**
  - **Location**: `crates/host-core/src/team/` delegation archive and structured diagnostics
  - **Problem**: After `memory` L1/L2 children retire, Root archives retain only direct L1 entries (losing L2 tree visibility on reconnect), and `host.log` omits `delegation_name` and `delegated_by`.
  - **Plan**: Carry compact `descendants` metadata (`session_id`, `parent_session_id`, `name`, `outcome`, timestamps) in L1 handoffs/Root archives (remaining); `host.log` now logs `delegation_name` and `delegated_by` on delegation lifecycle and handoff events.

- [ ] **`H11` [P2] Per-request message processing receipts (`first_request_index`, `responded`) & `wait(message)`**
  - **Location**: `crates/host-core/src/types.rs`, `crates/host-core/src/session/{input.rs,runner/}`, `crates/host-core/src/team/tool.rs`
  - **Problem**: `MessageBinding` currently stops at `Bound { turn_id }`, so in long multi-step Turns a caller cannot determine which `request_index` first incorporated a steered message, whether that model response has returned, or whether currently executing tools predate the message.
  - **Plan**: Track optional `first_request_index` and response completion state on `MessageRecord`, expose `request_index` on active tool snapshots, and add optional `wait` support for message incorporation/response completion without polling.

### Session Metadata

- [ ] **`H6` [P2] Optional automatic initial Session title from first user prompt**
  - **Location**: `crates/host-core` Session metadata / first-user input path
  - **Problem**: New Sessions without manual `/rename` keep an empty `title`, producing repetitive `Untitled session` rows in clients that rely on `title` (coordinated with `../minicore-web` `W6`; TUI already uses `first_user_preview`).
  - **Plan**: Evaluate deriving a bounded initial default title (~36 chars) or keeping explicit `title` separate from `first_user_preview` consistently across clients while preserving `/rename` overrides.

### Discovery & Workspace Instructions

- [ ] **`H13` [P2] Seek past the cursor before building Session summaries**
  - **Location**: `crates/host-core/src/agent/discovery.rs` and `crates/host-core/src/agent.rs`
  - **Problem**: Each `session.list` page clones every child handle and projects Sessions before the cursor.
  - **Plan**: Start in the existing ordered map after the exclusive cursor and query bounded candidates outside the Agent lock. Preserve filtering, lookahead, and deleted-cursor semantics; measure the same workload with a large catalog before and after.

- [x] **`H14` [P2] Report unreadable workspace instructions**
  - **Resolution**: Removed automatic workspace `AGENTS.md` loading. Agents check the rules for each target project through ordinary file tools, which report read failures directly.

---

## Completed Milestones

- [x] **0.26.2** — Single-pass Native prompt projection, streaming rebind byte counts and race-free close task registration.
- [x] **0.26.1** — Host-owned Sessions, guarded rebind and reconciliation, explicit team retirement, portable history and protocol v4 remote continuity. Usage v7 preserves Session identity across Agent switches.
- [x] **`H22` [P1] Extension capability parity (`0.24.0`)** — Delivered [process protocol v3](../SPEC.md#本机进程协议与权限), independent driver approval and model grants, native and process model providers, scoped hooks, tool identity, structured logging and source-marked faults. Drivers now support domain-checked resume, steering, observed tool lifecycles, approval, dynamic prompts, context and title updates, and explicit compaction outcomes.

- [x] **`H20` [P1] Local usage ledger only (`0.23.0`)** — Removed `QuotaProvider`, `usage.quota`, quota DTOs, discovery, grants, requirements, process queries and AGY probes. Host retains `usage.query`; AGY account inspection belongs to a frontend plugin modal (TUI `T25`).
- [x] **`H21` [P1] Separate extension backends and UI (`0.23.0`)** — Moved declarations to `extensions.json`; Host ignores `ui` and validates `depends_on` for duplicate, self, missing, disabled and cyclic dependencies before topologically ordered process startup. Replaced presentation DTOs with business-only `extension_call.rs`, `host`/`session` command scope and version-first `EXT_PROTOCOL_VERSION = 2` negotiation (TUI `T26`).

- [x] **Architecture & Wire Simplification (`0.22.0`)** — Flattened `TurnResultSnapshot` into tagged `TurnResultOrigin` (`retained` / `saved`) with unified ordered `records` and strict wire validation; dropped `HostExtensionsSnapshot.external_agents` in favor of package-level `quota` + `external_agent`; propagated `QueuedInputRecord.delegations` and unified `MessageAcceptedFacts`; replaced `InboxState.messages` mirror table with queue-authoritative state + `bound_ids` / `first_preview`; introduced `OwnerResources`, unified `ExtensionRegistry.packages`, shared `Arc<Value>` tool arguments, shared bounded framing (`host-runtime/src/framing.rs`), and single-pass usage rate aggregation.
- [x] **Extension Package Architecture & Process Plugins (`0.20.0–0.21.0`)** — Extracted `crates/ext-acp` and `crates/ext-agy` out of `host-core`; added `ExtensionRegistry`, `ExtensionSupervisor` generation leases, `host.extensions` and `extension.call` RPCs (58 resource methods total), `host.json.extensions` toggle/grant/required enforcement, out-of-process stdio plugins (tools, commands, hooks, drivers, quota providers), and unified `minicore_host::default_host_builder()`.
- [x] **Multi-file `apply_patch` tool & Responses `web_search` streaming** — Added built-in `apply_patch` (native + ACP MCP) and provider-neutral `ModelEvent::WebSearchUpdate` / `AssistantPart::WebSearch`.
- [x] **Unified Main + Subagent Session Execution Lifecycle (`SessionStatus` + `last_outcome` & unified `team.inspect`)** — Introduced authoritative 8-state `SessionStatus` (`idle`, `running`, `waiting_input`, `paused`, `compacting`, `blocked`, `closing`, `closed`) paired with orthogonal `last_outcome: Option<TurnOutcome>` (`completed`, `failed`, `cancelled`, persisted in `SessionData` / `session.json`) on both `SessionStateData` and `SessionSummary`; unified `agent(inspect, target:{kind:"team"})` and `wait.children` onto a single `members` array (including `root` at depth 0 in `team.inspect`) with `running_count`/`idle_count`/`closed_count` and per-member `state`/`last_outcome`/`can_send`/`pending_inbox`, replacing misleading `completed`/`settled` lifecycle labels for open retained members with `idle` (`can_send: true`) while reserving `closed` and `released` as terminal states (`can_send: false`).
- [x] **External Prompt Files & Top-Level `host.json` `prompts` Block** — Replaced `instructions`/`instructions_file` with unified `<config-dir>`-relative `prompts` (`host`, `subagent`, `compaction`, `compaction_continuation`), hot-reloaded via `/reload`.
- [x] **Unified member status inspection & seamless post-settlement `send(member)` continuation** — `inspect(team)` and `inspect(member)` report factual `state` and `can_send` across all members; `send({ target: { kind: "member", member } })` can address retained `idle` members without discarding history. An original direct parent starts a tracked continuation with a final handoff; a teammate sends an ordinary message, not a new delegation. Completions keep monotonic `settled_seq`.
- [x] **Structured iterative compaction & long-running subagent reliability** — Explicitly disabled `web_search` on compaction utility requests, upgraded summarizer prompt to an iterative structured handoff where newer turns/steering supersede earlier goals, and added turn-scoped source-aware `ContinuationHint` (preserving continuation framing across 2nd+ mid-turn compactions and filtering out `[delegation result]` / peer messages with a 4 KiB verbatim cap).
- [x] **Cascade `/pause` & `/continue` across delegated subtrees (`PauseReason::ParentPaused`)** — `Host::session_pause` halts active Turns at safe step boundaries and cascades `ParentPaused` to open delegated descendants (including newly registered children under a paused parent); `Host::session_resume` clears `ParentPaused` while preserving any individually paused (`Explicit`) child or subtree, and explicitly resuming a `ParentPaused` child unpauses it directly.
- [x] **Scoped delegation usage attribution (`usage/index.json` v6 & `root_session`/`session` filters)** — Retained `delegated_by`, `delegation_root`, `member_name`, `messages`, and per-tool `by_tool` counts in the single-ledger `usage/index.json` (with in-place label anonymization on deletion or memory retirement), with optional `root_session` and `session` filters on `UsageQueryRequest`.
- [x] **Default model & automatic stale-session fallback** — Use Host `default_model`, or the first configured model if omitted, on startup/reload for open persisted Sessions whose saved model was removed or renamed, leaving valid and closed Sessions untouched.
- [x] **`F1` [P1] `agent` delegation tool orchestration overhaul (`H2`, `H3`, `H4`, `H7`, `H8`, `H9`, `H10`)**:
  - `create` guides `resource: "session"` (default `memory`) + inline initial `text` (`H8`, `H10`).
  - `send` adds `target: { kind: "parent" }` and blocks implicit and cross-scope sends inside delegated scopes (`H7`).
  - `inspect` exposes compact default summaries + scope-wide `target: { kind: "team" }` (`H3`) and bounded terminal receipts (`lifecycle: "closed"`, `ephemeral_released: true`) for released `memory` children (`H2`).
  - `wait` uses minimal `(timeout_ms?, members?)` parameters and stays immediately wakeable on any `Steer` input or watched member settlement (`H10`).
  - `team/scope/` enforces the `host.json.max_active_team_members` shared cap (default 12, `H4`) and member spawn permission (`H9`), without per-Lead quotas.
- [x] **`F2` [P1] Native `usage.query` aggregation engine & derived index** — Added read-only `usage.query` RPC, `HostClient::usage_query`, and single-ledger incremental `data_root/usage/index.json` (originally schema v6, with in-place label anonymization on deletion/retirement) with `by_model`, `by_key` (`provider · api_key_env` only, never secrets), `daily`, `hourly_tokens` and `top_sessions`.
- [x] **Per-response telemetry** — Exposed `model` and wall-clock `timing` (`first_token_ms`, `duration_ms`) on `ModelResponseData`.
