# Backend Requirements & Bug Tracker

> - **Purpose**: Active feature roadmap and verified backend bugs owned by `minicore-host` (keep items version-free).
> - **Baseline**: `0.15.11` · **Updated**: `2026-12-06`
> - **Update when**: Adding a new Host requirement or verified bug, moving status (`[ ]` / `[-]` / `[x]`), or closing completed work.
> - **Cross-repo**: Terminal frontend → `../minicore-tui/docs/requirements.md` · Web frontend → `../minicore-web/AGENTS.md`
> - **Status legend**: `[ ]` Planned · `[-]` In progress · `[x]` Completed

---

## Active Bugs & Improvements

### Shutdown & Lifecycle

- [ ] **`H17` [P2] Secondary internal error & diagnostic cleanup (`compaction`, `prompt`, `transport`, `config`)**
  - **Location**: `crates/host-compaction/src/utility.rs`, `crates/host-runtime/src/{prompt.rs,model/error.rs,model/driver/*,tools/batch.rs}`, `crates/host-transport/src/{wss,operations,rpc/*}.rs`, `crates/host-config/src/{host,directory}.rs`, `crates/host-resources/src/{builder,approval}.rs`, `crates/host-tools/src/scope.rs`, `crates/host-storage/src/error.rs`, `crates/host-workspace/src/error.rs`, `crates/host-diagnostics/src/lib.rs`, `crates/host-app/src/{cli,diagnostics}.rs`
  - **Problem**: Secondary internal boundaries still collapse or mislabel errors: compaction local request-build errors return `CompactionError::InvalidResponse`; prompt preparation 30s timeouts masquerade as `PromptError::Cancelled`; `batch.rs` formats `"tool failed: tool execution failed"` stutter and `"0s"` sub-second display; `ModelError::Display` prints raw Debug fields without `diagnostic.message()`; remote WSS/TLS/PEM loader errors drop HTTP upgrade status and `io::ErrorKind`; config/resource/startup diagnostics omit offending env var/model/tool names or swallow `InitError`; and several storage/workspace/diagnostic errors expose raw Rust `{:?}` formatting or swallow worker `JoinError` panic vs cancel distinction. (`ToolError` bounded detail preservation across `host-local-tools` / `host-tools` is already completed.)
  - **Plan**: Clean up these secondary error boundaries without adding new `FaultKind` codes or leaking credentials/payloads: distinguish prompt timeouts from cancellations, map compaction request-build errors to configuration/request failure, preserve safe WSS/TLS/PEM/config identifiers, and replace remaining raw `{:?}` error strings.

- [ ] **`H18` [P3] Evaluate dedicated `ContextOverflow` error code (`42xx`) for programmatic `/compact` guidance**
  - **Location**: `crates/host-protocol/src/fault.rs`, `crates/host-core/src/session/execution.rs`, `docs/error-codes.md`
  - **Problem**: `ModelErrorKind::ContextOverflow` currently maps to `4299 TURN_MODEL_UPSTREAM_UNCLASSIFIED`. Because clients may not parse `Fault.message` for control flow (`SPEC.md` §11), frontends cannot programmatically distinguish context-window overflow from generic upstream errors to offer a one-click `/compact` prompt.
  - **Plan**: Keep `4299` until frontends commit to a dedicated context-overflow recovery affordance; if needed, evaluate introducing a minimal registered leaf (e.g. `4207`) and updating `docs/error-codes.md` and `SPEC.md` together.

- [ ] **`H19` [P3] Evaluate slimming redundant `host-runtime` `DiagnosticCode` / `DiagnosticCategory` and `Fault.message` metadata double-write**
  - **Location**: `crates/host-runtime/src/error.rs`, `crates/host-provider/src/error.rs`, `crates/host-core/src/session/execution.rs`
  - **Problem**: `host-runtime`'s `DiagnosticCode` (14 variants) and `DiagnosticCategory` (7 variants) largely duplicate `ModelErrorKind` + `FaultKind` and are mostly discarded during `Fault` conversion. Separately, `host-provider` embeds `provider_type` / `provider_code` / `request_id` text lines inside `Fault.message` while also populating `FaultDetails::Upstream`, preserving readability in durable `TurnFinished.reason` at the cost of client-side deduplication heuristics.
  - **Plan**: Evaluate pruning unused `DiagnosticCode` indirection internally, and revisit whether durable `TurnFinished` ever carries structured fault summary fields before removing embedded metadata lines from `Fault.message`.

- [ ] **`H16` [P2] Graceful shutdown draining wake safeguard & structured blocker summary**
  - **Location**: `crates/host-core/src/host/{shutdown,process}.rs`, `crates/host-core/src/session/retirement.rs`
  - **Problem**: `HostProcessSnapshot` only exposes `lifecycle`, `shutdown_strategy`, and `shutdown_fault`, so during `HostLifecycle::Draining` frontends cannot display why shutdown is still waiting (active Turns, paused Sessions with queued input, pending interactions, or active saves). Additionally, if a schedulable Session ever retains queued input without an active driver when entering `draining`, `begin_host_shutdown_owned(false)` does not issue a defensive wake.
  - **Plan**: Issue a defensive `wake()` on `begin_host_shutdown_owned(false)` when a Session is still schedulable with queued input and `driver_running == false`, and expose a compact read-only draining blocker summary on `HostProcessSnapshot` (active Turns, paused Sessions with queued input, pending interactions, pending saves) while strictly preserving the `SPEC.md` contract of never auto-forcing or silently discarding queued work (coordinated with `../minicore-tui/docs/requirements.md` `T19`).

### Usage Accounting

- [x] **`H15` [P2] Isolate retained usage write failures from unrelated queries**
  - **Location**: `crates/host-core/src/host/usage.rs`, `crates/host-core/src/usage.rs`
  - **Problem**: A failed write while retaining a memory Session's usage can cause every later usage query on that Host to fail, including exact queries for unaffected Sessions.
  - **Plan**: Normal retirement writes a frozen usage snapshot up to three times. A final failure logs the Host fault without blocking unrelated queries or claiming retained usage; ledger read faults still surface.

### Provider & Tool Observability

- [ ] **`H12` [P2] Hosted `web_search` execution & URL citation visibility (`ModelEvent` / `AssistantPart`)**
  - **Location**: `crates/host-runtime/src/model.rs`, `crates/host-provider/src/openai/responses.rs`, `crates/host-core/src/session/execution.rs`, `crates/host-storage`
  - **Problem**: Responses API hosted `web_search_call` streaming events (`in_progress` / `searching` / `completed`, query/domains/sources) and `url_citation` output annotations are currently ignored by the provider adapter, so frontends cannot display live search progress or clickable sources/citations, nor persist search facts in session history.
  - **Plan**: Add provider-neutral hosted search events (`ModelEvent::WebSearchUpdate` / `UrlCitation`) and `AssistantPart::WebSearch` / `AssistantPart::Citation` variants, map OpenAI Responses `response.web_search_call.*`, `output_item.done (web_search_call)`, and `output_text.annotation.added (url_citation)` into those canonical primitives, and surface them through Turn events and durable history (coordinated with `../minicore-tui/docs/requirements.md`).

### Security & Transport

- [ ] **`H1` [P1] Enforce strict pre-auth WS/WSS frame & message limits and isolate per-connection faults**
  - **Location**: `crates/host-transport` (`serve_ws` / `serve_wss`; called by `../minicore-tui/src/host/remote.rs`)
  - **Problem**: Unauthenticated connections currently bypass `max_frame_size` / `max_message_size` before completing `initialize` access-key auth, allowing memory-amplification DoS or listener disruption.
  - **Plan**: Enforce tight pre-auth limits (e.g. `64 KiB`), raise to normal protocol bounds only after authentication succeeds, and isolate per-connection task errors from the listener loop.

### Delegation & Observability

- [-] **`H5` [P2] Preserve L2 descendant summaries after `memory` child release and enrich `host.log`**
  - **Location**: `crates/host-core` & `crates/host-tools` delegation archive and structured diagnostics
  - **Problem**: After `memory` L1/L2 children retire, Root archives retain only direct L1 entries (losing L2 tree visibility on reconnect), and `host.log` omits `delegation_name` and `delegated_by`.
  - **Plan**: Carry compact `descendants` metadata (`session_id`, `parent_session_id`, `name`, `outcome`, timestamps) in L1 handoffs/Root archives (remaining); `host.log` now logs `delegation_name` and `delegated_by` on delegation lifecycle and handoff events.

- [ ] **`H11` [P2] Per-request message processing receipts (`first_request_index`, `responded`) & `wait(message)`**
  - **Location**: `crates/host-core/src/types.rs`, `crates/host-core/src/session/{input,execution}.rs`, `crates/host-tools/src/core_adapter/inspect.rs`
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

- [ ] **`H14` [P2] Report unreadable workspace instructions**
  - **Location**: `crates/host-resources/src/{prompt,resolver}.rs`
  - **Problem**: When a top-level Session's workspace `AGENTS.md` exists but cannot be read, the Turn continues as if instructions were absent.
  - **Plan**: Distinguish missing or empty instructions from read or validation failure using the existing Fault mechanism. Keep containment, the 32 KiB limit, and the current behavior for delegated Sessions.

---

## Completed Milestones

- [x] **Unified Main + Subagent Session Execution Lifecycle (`SessionStatus` + `last_outcome` & unified `team.inspect`)** — Introduced authoritative 8-state `SessionStatus` (`idle`, `running`, `waiting_input`, `paused`, `compacting`, `blocked`, `closing`, `closed`) paired with orthogonal `last_outcome: Option<TurnOutcome>` (`completed`, `failed`, `cancelled`, persisted in `SessionData` / `session.json`) on both `SessionStateData` and `SessionSummary`; unified `agent(inspect, target:{kind:"team"})` and `wait.children` onto a single `members` array (including `root` at depth 0 in `team.inspect`) with `running_count`/`idle_count`/`closed_count` and per-member `state`/`last_outcome`/`can_send`/`pending_inbox`, replacing misleading `completed`/`settled` lifecycle labels for open retained members with `idle` (`can_send: true`) while reserving `closed` and `released` as terminal states (`can_send: false`).
- [x] **External Prompt Files & Top-Level `host.json` `prompts` Block** — Replaced `instructions`/`instructions_file` with unified `<config-dir>`-relative `prompts` (`host`, `subagent`, `compaction`, `compaction_continuation`), hot-reloaded via `/reload`.
- [x] **Unified member status inspection & seamless post-settlement `send(member)` continuation** — `inspect(team)` and `inspect(member)` report factual `state` and `can_send` across all members; `send({ target: { kind: "member", member } })` can address retained `idle` members without discarding history. An original direct parent starts a tracked continuation with a final handoff; a teammate sends an ordinary message, not a new delegation. Completions keep monotonic `settled_seq`.
- [x] **Structured iterative compaction & long-running subagent reliability** — Explicitly disabled `web_search` on compaction utility requests, upgraded summarizer prompt to an iterative structured handoff where newer turns/steering supersede earlier goals, and added turn-scoped source-aware `ContinuationHint` (preserving continuation framing across 2nd+ mid-turn compactions and filtering out `[delegation result]` / peer messages with a 4 KiB verbatim cap).
- [x] **Cascade `/pause` & `/continue` across delegated subtrees (`PauseReason::ParentPaused`)** — `Host::session_pause` halts active Turns at safe step boundaries and cascades `ParentPaused` to open delegated descendants (including newly registered children under a paused parent); `Host::session_resume` clears `ParentPaused` while preserving any individually paused (`Explicit`) child or subtree, and explicitly resuming a `ParentPaused` child unpauses it directly.
- [x] **Scoped delegation usage attribution (`usage/index.json` v2 & `root_session`/`session` filters)** — Retained `delegated_by`, `delegation_root`, `member_name`, `messages`, and per-tool `by_tool` counts in both `usage/index.json` and `usage/ephemeral.jsonl`, with optional `root_session` and `session` filters on `UsageQueryRequest`.
- [x] **Default model & automatic stale-session fallback** — Use Host `default_model`, or the first configured model if omitted, on startup/reload for open persisted Sessions whose saved model was removed or renamed, leaving valid and closed Sessions untouched.
- [x] **`F1` [P1] `agent` delegation tool orchestration overhaul (`H2`, `H3`, `H4`, `H7`, `H8`, `H9`, `H10`)**:
  - `create` guides `resource: "session"` (default `memory`) + inline initial `text` (`H8`, `H10`).
  - `send` adds `target: { kind: "parent" }` and blocks `agent_default` / cross-scope sends inside delegated scopes (`H7`).
  - `inspect` exposes compact default summaries + scope-wide `target: { kind: "team" }` (`H3`) and bounded terminal receipts (`lifecycle: "closed"`, `ephemeral_released: true`) for released `memory` children (`H2`).
  - `wait` uses minimal `(timeout_ms?, members?)` parameters and stays immediately wakeable on any `Steer` input or watched member settlement (`H10`).
  - `scope.rs` enforces the `host.json.max_active_team_members` shared cap (default 12, `H4`) and member spawn permission (`H9`), without per-Lead quotas.
- [x] **`F2` [P1] Native `usage.query` aggregation engine & derived index** — Added read-only `usage.query` RPC, `HostClient::usage_query`, incremental `data_root/usage/index.json` and durable `data_root/usage/ephemeral.jsonl` with `by_model`, `by_key` (`provider · api_key_env` only, never secrets), `daily`, `hourly_tokens` and `top_sessions`.
- [x] **Per-response telemetry** — Exposed `model` and wall-clock `timing` (`first_token_ms`, `duration_ms`) on `ModelResponseData`.
