# Source and licensing provenance

> - **Purpose**: Provider implementation sources, licensing and upstream contract references.
> - **Baseline**: `0.26.3` · **Updated**: `2026-12-19`
> - **Update when**: Imported implementation sources or provider replay references change.

This crate implements OpenAI-compatible Chat Completions and Responses adapters against
MiniCore Runtime's actual Model trait. It does not embed or emulate the Agent
or Runtime owner layers.

The transport, SSE framing, request-history projection, error delivery-state
classification, and usage normalization were informed by these source files in
`zqcli/minicore-agent` at commit
`f36a87366d8e2fe0a1c8216463887902e471c739`:

- `src/models/openai.rs`
- `src/models/openai/{request,sse,http_error,errors,terminal}.rs`

The pinned upstream implements the **Responses API**, not Chat Completions.
Chat request encoding, choice/tool delta handling, and `finish_reason` plus
`[DONE]`/clean-EOF completion handling here are new. The CR/LF/multiline SSE framing and error
classification patterns are selectively adapted, not a wholesale module copy.
The upstream package declares `MIT OR Apache-2.0` in Cargo.toml; this crate uses
the same dual license. That checkout has no separate LICENSE or NOTICE file.
Original upstream copyrights and the choice of upstream license remain intact.

The Host 0.11.0 Responses implementation also consulted that same pinned Agent
checkout's `src/models/openai/{request,reasoning,replay,terminal,tools}.rs`.
It reuses the established request shapes, distinctions between provisional and
completed reasoning items, native item/call identity, and disjoint usage mapping.
The Host implementation uses its existing safe transport, framer, classifier and
Runtime boundary. It does not import the Agent's event quotas, duplicate argument
parsing, or suffix-based completion reconciliation; unrecognized non-error
streaming events and unknown output item types are tolerated open-world without
marking delivery `Started`, completing a response, or authorizing tools.
Native replay retains message, reasoning and web-search items plus tool
identities; completed arguments remain exclusively Runtime-owned.

The 2026-12-11 replay simplification checked native-output reuse against
[Pi's Responses adapter](https://github.com/earendil-works/pi/blob/7cf495dd7a90b837afe3ca5eaf35180f561e4b8f/packages/ai/src/api/openai-responses-shared.ts)
and [Codex's context manager](https://github.com/openai/codex/blob/0c62cf6cbf623f3518d2b9bf333fc2baef14cb46/codex-rs/core/src/context_manager/history.rs).
The v2 format removes local normalized text ranges and their reconstruction
checks; original message bodies are retained separately from display parts.

The 2026-12-19 Responses decoder and replay refactor aligned directly with
`@earendil-works/pi-ai`'s `openai-responses-shared.js`, `openai-responses.js`,
`openai-codex-responses.js`, and `utils/hash.js`: two-stage `Value` dispatch
with priority error envelopes, sparse `BTreeMap<usize, Slot>` accumulation
without a `Part` sub-state machine, Codex empty terminal `output: []` handling,
Azure `encrypted_content` backfill (`pi#6409`), `max_output_tokens` mapping to
`ModelFinishReason::Length` (when no tool calls, completed or unfinished, no
unfinished `web_search` items, and valid output exist), `max_output_tokens >= 16`
clamping (`pi#6265`), deterministic
`short_hash` sanitization for `call_id` and >64-byte `message.id`, `fc_`
function item ID filtering with `status: "completed"` (`pi#12367`), raw JSON
reasoning replay objects, open-world `phase` and search action/source handling,
safe portable degradation for mismatched `v2` replay, and UTF-8 WebSocket
binary frame acceptance.

Responses wire fields and lifecycle were checked against the official OpenAI
API documentation on 2026-11-13:

- <https://developers.openai.com/api/reference/resources/responses/methods/create>
- <https://developers.openai.com/api/reference/resources/responses/streaming-events>

These establish stateless encrypted-reasoning inclusion, assistant `phase`,
separate output item IDs and function `call_id`, the completed reasoning item as
the replay source, and distinct completed/failed/incomplete terminal events.
Tests use explicitly scripted loopback HTTP/SSE replies, not live service output.

`minicore-host-runtime` is a sibling crate in this workspace, referenced by
workspace path dependency and versioned with the workspace in `Cargo.toml`.

Current transport and error-handling invariants:

- Pre-start HTTP status classification (`src/error/mod.rs`) treats `408`, `425`,
  non-quota `429`, `500`, and `502`/`503`/`504`/`529` as retryable hints
  (honoring `Retry-After` / `x-ratelimit-reset-*`); other unlisted `5xx`,
  explicit quota/auth/invalid-request rejections, and already-started responses
  do not authorize retries.
- reqwest protocol retries and redirects are explicitly disabled.
- HTTPS is required except literal loopback HTTP. URL credentials, query and
  fragment are rejected. API keys are accepted only through a nonserializable
  secret argument or the named environment variable.
- Provider error messages are credential-redacted and length-bounded for
  `DiagnosticSummary` (`src/error/extract.rs`), while structured metadata
  (`http_status`, `provider_type`, `provider_code`, `request_id`, `retry_after`)
  is carried separately; transport logs and `Debug` omit raw bodies and secrets.
- Streamed text/reasoning, accumulated tool arguments and HTTP error bodies
  have no adapter byte quota. Provider deltas are forwarded without artificial
  event-size splitting. Runtime still validates ToolCallId/ToolName grammar and
  JSON parser nesting safety; malformed streams never fabricate completion.
- HTTP error classification consumes the complete body under the original
  cancellation/deadline. Retryability is decided from HTTP status, structured
  error codes, delivery state, and retry headers rather than raw response prose.
