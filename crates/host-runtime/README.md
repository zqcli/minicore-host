# Internal Host execution

> - **Purpose**: Internal model/tool execution boundaries and structured `diagnostics` pipeline (`diagnostic_events!`, zero Host owner deps).
> - **Baseline**: `0.27.1` · **Updated**: `2026-12-29`
> - **Update when**: Execution outcomes, model facts, diagnostics pipeline, or owner handoff contracts change.

This workspace library is derived from minicore-runtime 0.10.0 at
[`3aa47629929906832dcb309afb7d242c1ae3e53f`](https://github.com/zqcli/minicore-runtime/tree/3aa47629929906832dcb309afb7d242c1ae3e53f).
The source declares the same MIT OR Apache-2.0 license as this workspace.

Session owns the complete Turn and its history. This library provides the
model-call and tool execution mechanisms and their shared native values.
Provider HTTP/protocol adaptation remains in host-provider; actual side effects
and resource cleanup remain in the concrete tool implementations.

`PromptRequest.history` accepts one `PromptHistory` input. Standalone callers
wrap their `HistoryView` in `Runtime`; Session requests supply `Projected` with
owned, target-safe messages and the history head identity. Custom providers can
call `into_messages()` for either input. Preserve the canonical messages in
order and return `PreparedPrompt.history_indices` when interleaving context.

`ModelDriver` borrows the already selected model and directly awaits one logical
request. It owns protocol assembly, delivery-aware retry, deadline/cancellation,
and panic isolation. Its returned report contains actual attempt count, retry
wait, response or failure, usage, and partial output; observations do not supply
these facts.

Assistant history uses one `ModelMessage::Assistant` representation with optional
provider replay. Canonical parts and opaque replay remain separate; provider
adapters still validate and project their own replay formats. Assistant `content`
is an object with `parts` and optional `provider_replay`. Runtime does not serialize replay
again to cache an unused byte count; replay contents stay excluded from Debug.
Hosted web search progress flows through `ModelEvent::WebSearchUpdate` /
`ModelCallEvent::WebSearchUpdate` and settles into `AssistantPart::WebSearch`
on both completed responses and partials.

`ModelError` keeps its adapter-sanitized readable cause in `DiagnosticSummary`
(`diagnostic.message` and `retryable`, with no redundant `DiagnosticCode` or
`DiagnosticCategory` enums). Optional `ModelUpstreamDetails` retains actual HTTP
status, provider type/code and request ID and Retry-After wait without a raw
response or recursive exception object. The wait is a provider fact, not
permission to retry or proof of non-delivery. The driver preserves those facts
when normalizing an observed error to Started/Never, when waiting for a permitted
retry, and when returning partial output. Debug reports only source status,
retry wait and text sizes; explicit serialization carries the safe facts.

`ModelCallParams` carries the owner's optional execution deadline. The driver
combines it with the configured model timeout once per logical request and gives
each provider attempt a `ModelCallContext` with that same effective deadline.
An absent execution deadline does not create an artificial Turn deadline.

`run_tool_batch` awaits the validated response's tools in order under the same
frozen execution snapshot. `ToolPolicy` evaluates synchronously (`ToolDecision`
with `ApprovalRisk` / `ApprovalDecision`); `PendingInteraction` lives in
`tools/policy.rs` (`approval: ApprovalRequest`) and `ToolBatchHost::request_interaction`
receives `oneshot::Sender<ApprovalDecision>` directly (the separate `interaction.rs`
wrapper module is removed). `ToolBatchContext.output_emitter` binds a per-call
`BoundToolOutputSink` exposed to tools via `ToolContext::emit_output()` with no
Host owner dependency. The batch returns ordered results and any stop reason; the
concrete tool owners still confirm actual cleanup before the Session finishes.
Ordinary tool failures (`ToolExecutionOutcome::Failed`) remain correctable
results. Internal faults and broken policy/input contracts stop the batch,
preserving the failed call and cancelling unstarted calls; only a real policy/user
refusal produces a denied result.

The `diagnostics` module (`diagnostic_events!`, `Context`, `EventSpec`, `Guard`,
`Health`, `LoggingStatus`) provides the shared structured JSONL diagnostic
pipeline with zero Host owner dependencies.

The `framing` module ([`src/framing.rs`](src/framing.rs)) provides cancellable,
strictly bounded line reading (`read_bounded_line`) that preserves buffered
bytes across cancellation and rejects oversized lines without unbounded memory
growth. The process extension transport in `host-core` supplies its own frame limits.

`ToolSpec` shares immutable, checked declarations. A selected `ToolSet` freezes
the exact declaration read from each implementation; checked factory binding
compares that same value with its registration. Execution wrappers map the bound
model or tools while retaining those declarations and the validated selection.
`ToolInvocation` stores validated JSON object arguments privately as `Arc<Value>`,
constructed via `ToolInvocation::new` / `ToolInvocation::from_shared` and read
via `arguments(&self) -> &Value` or `shared_arguments(&self) -> Arc<Value>` so
`ToolCall -> ToolInvocation -> ToolPolicy / Tool::execute` avoids deep JSON
clones while preserving exact wire formats and redacted `Debug`.

There is no spawned loop, independent control plane, input/history callback, or
accumulated history report. `LoopId` remains a native correlation value so existing
history records keep their format. See [SPEC.md](../../SPEC.md) and
[Architecture](../../docs/architecture.md).
