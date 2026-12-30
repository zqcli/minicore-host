# minicore-host-provider

> - **Purpose**: OpenAI-compatible provider transport, streaming and history projection contracts.
> - **Baseline**: `0.27.2` · **Updated**: `2026-12-30`
> - **Update when**: Provider wire behavior, replay formats or model request boundaries change.

A `minicore_host_runtime::model::Model` adapter for OpenAI-compatible
**Chat Completions** and **Responses**, with HTTP SSE and opt-in Responses
WebSockets. No endpoint is called by construction.
No default model, token cap, automatic retry layer or fake completion exists.

```rust,no_run
use std::{collections::BTreeSet, sync::Arc};
use minicore_host_provider::{OpenAiChatConfig, OpenAiChatModel};
use minicore_host_runtime::model::{Model, ModelDescriptor, ReasoningPreference};

let descriptor = ModelDescriptor::new(
    "production/chat".parse()?,
    128_000, // Set the actual configured provider/model capability.
    BTreeSet::from([ReasoningPreference::Auto]),
    true,
)?;
let config = OpenAiChatConfig::new(
    "https://api.openai.com/v1/chat/completions",
    "your-authorized-model",
    descriptor,
);
let model: Arc<dyn Model> = Arc::new(OpenAiChatModel::from_env(config, "OPENAI_API_KEY")?);
# Ok::<(), Box<dyn std::error::Error>>(())
```

For an explicitly configured Responses endpoint, use its own client:

```rust,no_run
use std::collections::BTreeSet;
use minicore_host_provider::{OpenAiResponsesConfig, OpenAiResponsesModel};
use minicore_host_runtime::model::{ModelDescriptor, ReasoningPreference};

let descriptor = ModelDescriptor::new(
    "production/responses".parse()?,
    128_000, // Set the actual configured provider/model capability.
    BTreeSet::from([ReasoningPreference::Auto, ReasoningPreference::High]),
    true,
)?;
let config = OpenAiResponsesConfig::new(
    "https://api.openai.com/v1/responses",
    "your-authorized-model",
    descriptor,
);
let model = OpenAiResponsesModel::from_env(config, "OPENAI_API_KEY")?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

Bind that `Arc<dyn Model>` in the Host resource resolver and Runtime
ExecutionConfig. The secret must remain Host-private; do not place it in
Session defaults, public descriptors, RPC results or query URLs. No credential
is serialized by this crate. Diagnostics and Debug omit endpoint/body/secrets.

The supplied endpoint is exact. HTTPS certificate validation remains enabled,
trusting OS system root certificates merged with bundled `webpki-roots` plus any
explicit `OutboundConfig::ca_pem` bundle (also exposed via
`load_rustls_root_store` and `validate_proxy_url` for shared Host TLS/proxy
setup; `validate_http_header_name` and `validate_http_header_value` expose
shared header validation). Only numeric loopback IP addresses can use HTTP for local fixtures.
Redirects are refused, preventing bearer forwarding. Ambient process proxy
variables are ignored; outbound `http://`, `https://`, `socks5://` and
`socks5h://` proxies, `no_proxy` bypass rules, and validated `CustomHeaders`
apply only when explicitly configured on `OutboundTransport` and the model
config across both HTTP/SSE and Responses WebSockets.

Chat Completions supports one streamed choice (`n=1`), text, `reasoning_content` / `reasoning`,
refusal text, parallel function calls with original provider IDs, assistant/tool
history, explicit reasoning effort, request-supplied output token limit, usage
and finish metadata. Usage categories are normalized to Runtime's disjoint
input/output/reasoning/cache counts; missing details remain unknown. Raw
provider numeric counts and the exact finish reason are retained in replay
metadata, including unknown future finish reasons.

Ordinary frames decode directly to typed provider fields. A separate error
envelope is read only when normal decoding fails, so a structured rejection
still takes precedence over malformed normal fields. Duplicate recognized
typed-message and error-envelope fields are rejected rather than repaired
through a generic JSON object; error payload classification keeps its existing rules.
The whole frame must be valid UTF-8. Unused extension fields follow serde's
skip behavior; fields used by the adapter keep their typed validation.

Chat Completions requires a provider `finish_reason` and completes either on SSE
`[DONE]` or on a clean EOF after `finish_reason` (matching the OpenAI SDK and
`pi`). The shared SSE framer flushes a trailing event lacking a final blank line
at EOF, skips empty/whitespace-only `data:` keepalives, and routes `event: error`
payloads through upstream error classification. Unknown `delta` fields,
metadata/prompt-filter chunks with empty `choices`, updated `usage` chunks, and
redundant `reasoning` / `reasoning_content` pairs are accepted cleanly, while
EOF without `finish_reason`, malformed frames, mismatched indices and empty
output fail explicitly.
Runtime alone accumulates raw tool arguments and parses their JSON object at
tool end; it does not repair control characters or incomplete JSON. The adapter
never retains a second cumulative argument buffer after a tool starts, and never
synthesizes empty success or missing arguments. Fully received frames produce
partial progress before later failure. Tool
ID/name fragments that are not yet a valid Runtime ToolCallStart are retained
in ModelPartial.provider_replay under `minicore-host.openai-chat.partial.v1` on
failure, never made executable. An unknown finish cannot authorize tools.

At the provider's valid protocol endpoint, finish/usage replay metadata is
delivered before tool ends. Its `minicore-host.openai-chat.v1` format can therefore
appear in a failed ModelPartial when Runtime rejects arguments; the format is
not a successful-response marker. If one tool validates before a later tool
fails, the partial retains that verified call and the remaining raw arguments.
The whole model call still fails, and none of its tools may execute. Only the
ModelDriver result distinguishes a complete response from a partial.

Runtime alone retries a model call. Chat Completions and Responses share a
single attempt-startup path ([`src/startup.rs`](src/startup.rs)) that enforces
deadline, cancellation, first-event framing/rejection, and diagnostic lifecycle.
The adapter sends exactly one request per `start`; only verified
connection-before-send failure or recognized pre-start temporary rejection has a
retry hint. Role-only output already counts as Started. Cancellation/deadline
while sending have Unknown delivery; cancellation,
timeout or errors after provider events have Started delivery and never retry.
Recognized pre-event SSE rejections preserve the response HTTP status and the
same parsed `Retry-After` / `Retry-After-ms` lower bound as HTTP error responses.
The absolute hint is captured when headers arrive, so parsing the body does not
restart its clock. Runtime stops if the remaining wait exceeds its 30-second
limit or does not fit the original deadline; the adapter never clamps the hint,
waits or resends. A header does not make Unknown, Started, quota or authentication
failures retryable.

Provider errors retain their original `message` text after redacting credentials
bound to the attempt and bounding oversized bodies safely. `DiagnosticSummary`
carries the clean HTTP status and redacted upstream message (or local fallback
when no message is present) without duplicating structured metadata lines;
`ModelError.upstream` records `http_status`, `provider_type`, `provider_code`,
`request_id`, and `retry_after`: `FaultDetails::Upstream` exposes the first four
fields, while `retry_after_ms` sits at the top level of `Fault` on applicable
branches. HTTP status codes classify coarsely by caller action (`401`/`403` ->
`AuthRejected`; `408` -> retryable `Timeout`; `425` -> retryable `Unavailable`;
`429` -> permanent `QuotaExceeded` on explicit quota codes, otherwise retryable
`RateLimited` honoring `Retry-After` / `x-ratelimit-reset-*`;
`400`/`404`/`413`/`422` -> `ContextOverflow` on context-limit codes, otherwise
`InvalidRequest`; `502`/`503`/`504`/`529` -> retryable `ProviderUnavailable`;
`500` -> retryable `Unavailable`; other unlisted `5xx` -> non-retryable
`Unavailable`, and permanent rejections or already-started responses never
retry). LF/TAB and Unicode are
retained; other control characters are escaped visibly for Runtime's text
contract. Transport logs and Debug omit message and provider text. Responses
incomplete reasons remain visible in the failure and credential-safe partial
metadata; failed requests never authorize unfinished tools.

## Responses

`OpenAiResponsesModel` uses HTTP SSE by default. To use Responses over
WebSockets, set `OpenAiResponsesConfig::use_websocket` in Rust. In
[`host.json`](../../docs/guide.md#providers--models), `models[].stream`
(`sse` or `wss`) overrides `providers.<key>.stream` for that model.
Plain HTTP/WS is limited to numeric loopback. This is the
outbound model stream, not the inbound Host/TUI/Web transport.

The configured transport is strict. WS failures never send an SSE request;
Runtime may retry an eligible ordinary failure on the same transport only.
Both paths share the decoder, cancellation and one absolute deadline.

When a caller provides `ModelCallContext::session_id` (populated with the
owning Session ID for ordinary Turns and omitted for one-off compaction calls,
matching `pi`), requests align with `pi`'s caching and affinity conventions:

- **Responses (SSE & WSS)**: send `prompt_cache_key` clamped to 64 Unicode
  scalar values (`OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH`) and attach `session-id`
  and `x-client-request-id` headers on both SSE POSTs and WebSocket handshakes
  (or `x-session-id` on `openrouter.ai`; when `session_id` is absent on WSS,
  the handshake falls back to `loop_id` for `session-id` / `x-client-request-id`
  without pooling). Explicit `CustomHeaders` always override defaults.
- **Chat Completions (SSE)**: attach `session-id`, `x-client-request-id`, and
  `x-session-affinity` (or `x-session-id` on `openrouter.ai`) when `session_id`
  is present, and send `prompt_cache_key` in the JSON body only on
  `api.openai.com` endpoints so strict third-party Chat proxies are unaffected.
- **Per-session WSS connection reuse**: matching `pi`'s
  `openai-codex-responses.ts` lifecycle, `OpenAiResponsesModel` maintains a
  per-session WebSocket pool (5-minute idle TTL, 45-minute max age to avoid
  OpenAI's 60-minute forced close, ephemeral socket fallback if the session's
  primary socket is busy, pre-send non-blocking liveness probe for idle server
  Close/Ping frames, and immediate eviction on any error, cancellation,
  timeout, or mid-stream drop). Send/flush errors on reused sockets classify
  strictly as `RequestOutcomeUnknown` (`Unknown` delivery, never retried) and
  evict the socket; `model.transport_finished` records WS scalar diagnostics
  (`reused`, `connection_age_ms`, `idle_ms`, `error_stage`,
  `received_app_frame`, `close_code`). `with_outbound` creates an isolated pool
  so sockets are never shared across distinct outbound profiles.

SSE sends `stream: true`; WS sends `type: "response.create"` over the session's
pooled socket (or an ephemeral socket when no `session_id` is provided). Both
send full `input`, `store: false`, `truncation: disabled`, and
`include: ["reasoning.encrypted_content"]`. Unlike `pi`'s optional
`previous_response_id` delta mode, MiniCore intentionally keeps stateless full
`input` over the reused WSS connection: live single-account benchmarks confirm
identical prefix cache hit rates and latency while keeping Host history as the
single source of truth without provider-internal retry loops or proxy
incompatibilities. An output limit is sent only when supplied by Runtime, and
is clamped to a minimum of `16` (matching `pi#6265`). System messages remain
`"role": "system"`. Declared function schemas are forwarded
without silently enabling strict schema conversion. Configured reasoning effort
is forwarded; reasoning-capable descriptors also request an automatic summary.

Hosted web search is off unless configured on the model or overridden for a Session. The adapter adds
`web_search` and requests `web_search_call.action.sources` from the same
Responses provider over either transport. The provider performs the search; no
local ToolCall is emitted. Search lifecycle stages, actions and source lists are
projected to Runtime `WebSearchUpdate` events and `AssistantPart::WebSearch`,
while raw URL annotations remain in provider replay metadata rather than being
synthesized into assistant text.

Supported output consists of assistant text/refusal messages, reasoning text and
summary parts, function calls, and provider-managed web searches. Unknown
server-side output item types (such as `mcp_call`, `image_generation_call`,
`code_interpreter_call`, `computer_call`, or future extensions) and gateway
metadata on `response.created` / `response.in_progress` are tolerated open-world
without aborting the turn. Provider token counts are recorded faithfully without
rejecting turns on upstream `total_tokens` arithmetic discrepancies.

Matching `pi`'s Responses decoder (`openai-responses-shared.js`), frames parse
UTF-8 JSON to `serde_json::Value` first (supporting UTF-8 WebSocket binary
frames as well as text frames), prioritize upstream error envelopes before
routing by `type`, and track items in a sparse `BTreeMap<usize, Slot>` keyed by
`output_index` without a `Part` sub-state machine. `sequence_number`,
`item_id`, `content_index`, `content_part.*`, `*.done` text snapshots, and
unrecognized non-error events (such as keepalive/heartbeat frames,
`response.metadata`, `codex.response.metadata`, `responsesapi.websocket_timing`,
or future extension events) are tolerated without marking delivery `Started`,
completing a response, or authorizing a tool. `output_item.done` lazily creates
slots when `output_item.added` is omitted and backfills unemitted text,
reasoning, tool arguments, and search updates; `web_search_call` progress events
advance idempotently; unknown `phase` values (without control characters),
unknown search actions/sources, and empty `encrypted_content: ""` strings are
accepted open-world. Error envelopes are always classified as upstream failures.

Distinct nonempty reasoning parts/items are separated by one LF when neither
side already supplies CR or LF. Same-part chunks concatenate; empty parts and
repeated completion snapshots add no separator. Done-only reasoning follows the
same rule.

A valid `response.completed` (or Codex `response.done`, including empty
`output: []` after streamed items or snapshot-only `output` when no items were
streamed) completes the protocol; missing `encrypted_content` in reasoning
`output_item.done` is backfilled by `id` from `response.output` (matching Azure
`pi#6409`). When `response.incomplete` (or `response.done` with
`status: "incomplete"`) carries `incomplete_details.reason == "max_output_tokens"`,
no tool calls (completed or unfinished), no unfinished web search items, and
valid output, it finishes cleanly with `ModelFinishReason::Length` and releases
pooled WebSocket connections.
Any other incomplete reason, failed response, error event, unfinished tool
call, empty completion with zero output, refusal mixed with tool calls, `[DONE]`
without a terminal completion, malformed event, interruption, or EOF returns a
failure with actual partial data.
`response.created` already establishes Started delivery, even before visible
text. Native completion/usage metadata is emitted before tool ends; Runtime
alone validates arguments and returns the authoritative complete/partial result.
No tool from a failed model request becomes executable.

Completed history uses `minicore-host.openai-responses.v2` replay metadata. Native
reasoning items are stored as raw JSON objects from `output_item.done` (with
empty `encrypted_content: ""` stripped and future provider fields preserved);
provisional encrypted content in `output_item.added` is never replayed. Original
function item IDs and call IDs, item order and assistant `phase` are preserved.
Completed native message items are retained and passed back as input, without
local text checksums, normalized byte ranges, coverage checks or reconstruction
from display text. This preserves the original message content and annotations;
Runtime's normalized display parts remain separate, so message text is also
present in the replay payload. Raw streamed content and annotations are retained
when completion snapshots omit them. Function arguments still come from Runtime's
validated ToolCall. Native metadata stays opaque to Runtime and is excluded
from diagnostics and public progress.

This follows the native-output history approach used by
[the Responses conversation-state examples](https://developers.openai.com/api/docs/guides/conversation-state.md)
and [Codex's context manager](https://github.com/openai/codex/blob/0c62cf6cbf623f3518d2b9bf333fc2baef14cb46/codex-rs/core/src/context_manager/history.rs).
Request projection still handles model changes and actual tool-call identity;
it does not compare a second reconstruction of each saved message.

The completed format may also appear in a ModelPartial after Runtime rejects an
argument at tool end; its format tag never proves success. Earlier failures use
`minicore-host.openai-responses.partial.v2`, preserving completed native reasoning,
received status/usage, and an invalid tool header where applicable. Partial replay
is not accepted as complete input. Same-format `v2` replay structs tolerate
unknown fields for forward compatibility; corrupted, incomplete, or mismatched
`v2` replay payloads safely degrade to portable canonical projection (preserving
text and tool calls while dropping unsafe native reasoning and rendering
`WebSearch` parts as `<historical-web-search>` observations) instead of failing
the turn. Cross-source `call_id`s outside `[a-zA-Z0-9_-]` or longer than 64
bytes are deterministically hashed and truncated with 1:1 pairing between
`function_call` and `function_call_output` (valid IDs <= 64 bytes stay
unchanged). Same-model replay retains `function_call.id` only when prefixed
with `fc_` and <= 64 bytes, always emits `status: "completed"` on replayed
`function_call` items (`pi#12367`), and compresses `message.id` > 64 bytes to
`msg_<short_hash>`. Model changes retain ordinary history while dropping
model-bound reasoning, message IDs/phases and message encrypted content. The old
range-based v1 payload is not accepted for native continuation; stored history
remains readable and is never rewritten or automatically migrated.

## Validation baseline

The production manifest uses the internal `host-runtime` workspace package.
Its shared `ModelDriver` returns authoritative complete/partial responses and
actual per-request retry-wait elapsed time. A complete Unknown response retains
its original finish reason; the Session accepts that response before ending the
Turn with the corresponding failure. Provider tests call the real driver and
explicit tool batches, without a standalone AgentLoop lifecycle, sharing the
loopback fixture server in [`../../tests/support/provider.rs`](../../tests/support/provider.rs).
Run `cargo test -p minicore-host-provider --all-targets --locked` from the
workspace root (see [docs/development.md](../../docs/development.md) for full
workspace verification).

## Explicit remaining scope

- Anthropic, Gemini and other provider-specific adapters.
- Images, audio, video, legacy `function_call` and opaque encrypted/signature
  reasoning history outside the native Responses format. Unknown Responses
  output item types and non-error events are ignored safely; unused extension
  fields are skipped.
- Provider-specific compatibility options and non-Bearer authentication.
- Live authorized endpoint validation and unchanged TUI integration. Loopback
  fixtures validate real transport and Runtime, not live model quality/access.

See [`PROVENANCE.md`](PROVENANCE.md), [`tests/`](tests/), and
[docs/development.md](../../docs/development.md) for source provenance and
current verification commands.
