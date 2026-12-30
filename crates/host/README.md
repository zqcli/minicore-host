# MiniCore Host executable and transports

> - **Purpose**: Standalone Host startup, built-ins and transport ownership.
> - **Baseline**: `0.28.0` · **Updated**: `2026-12-30`
> - **Update when**: Changing the executable, built-ins or transport behavior.

`minicore-host` assembles the existing Host owners, canonical persistent storage,
production resource preparer, stdio and authenticated WSS transports. It is one
local process, not a daemon manager. TUI embeds the same Host and shared JSON
configuration loader; each frontend owns its own UI settings.

The SDK re-exports `protocol`, `Host` and `HostResourceBuilder` from
`minicore_host`. `default_host_builder()` supplies the CLI's native resources
without registering any extension packages. Embedders can call `with_extension()`
before `prepare()`. The CLI supports [process plugins](../../docs/guide.md#extension-features).

For a fresh builder replacing an embedded Host's resources, call
`builder.with_environment_exclusions(host.tool_environment_exclusions())`
before `prepare()`: candidate preparation can already start child processes.
`Host::tool_environment_exclusions()` returns a live SDK handle unavailable through RPC or WebSocket.

## Start a Host

Copy the complete [example directory](../../example-config), edit its
provider settings, and supply the credential environment variable before starting:

```sh
cargo run --locked -p minicore-host -- --config-dir /absolute/minicore-config --stdio
```

`--config-dir` defaults to `~/.minicore/config`. `--data-root` is
optional and independently defaults to `~/.minicore/data`. Relative overrides are resolved
against the startup working directory. The storage owner acquires its canonical
directory exclusively before executable owners are created. Reopening preserves
Host and Agent identities and Session history, with a new Host incarnation;
providers, logging and network use this startup's directory values. Unfinished
execution and queues are not reconstructed. Another process cannot execute
against that data root.

`host.json` is required. Optional `extensions.json` supplies package declarations
and dependencies; Host ignores `ui`. Files in `agents/*.json` and `roles/*.json` declare separate
Agents and reusable Roles. Stable Agent keys preserve identity across file
renames, reloads and restarts. Host ignores frontend files. See the
[configuration guide](../../docs/guide.md) for complete examples,
three-layer instructions, managed Agents and TUI ownership.

`host.reload` accepts only `operation_id` and `expected_revision`. It rereads the
startup-bound directory, validates the complete candidate, and delegates updates
to actual owners. Follow its receipt for applied, partially applied, failed or
restart-required results. There is no file watcher, candidate/path RPC input or
legacy `--config` fallback.

See [providers and models](../../docs/guide.md#providers--models) for a
complete shared-provider example and the flat-list migration. For Responses,
`models[].stream` (`sse` or `wss`) overrides `providers.<key>.stream`.
The outbound default is SSE. Choosing WSS does not
enable the Host's [client listener](#wss-and-client-ownership).

The builtins are `read`, `write`, `edit`, `apply_patch`, `bash`, and the flat-schema
`agent` tool. Its six actions are `create` (delegate to a new Session), `delegate`
(delegate to an existing Session), `send` (ordinary message), `inspect`, `wait`,
and `control`. Delegation covers one Turn. Registration does not enable tools:
`HostConfig.tools` selects available definitions and each Session's `tools`
selects its bound set, both using entries such as `{"name":"read"}`. The
template's empty list intentionally enables none. [`apply_patch`](../../docs/guide.md#multi-file-patches)
is available to native agents. Local tools require a bound
workspace; they do not use the process's current directory as a fallback.

`workspace_roots` explicitly enables directory selection before a Session exists.
For example, set `"workspace_roots":["/home/user/projects"]` (or the actual absolute
Windows path, such as `"C:\\Users\\User\\projects"`). Every root must already be a
directory; preparation fixes its canonical path. The default empty list exposes
none and does not fall back to HOME or cwd. An opt-in `workspace.list` file
query can also browse the explicitly referenced Session's workspace; `roots`
and `mkdir` still use only configured roots. See
[directory selection and file references](#directory-selection-and-file-references).
Roots can change by editing `host.json` and calling `host.reload`. The returned
path is on the Host machine, not necessarily on the client.

Session `execution.approval` defaults to `"ask"`, including when omitted.
Mutating calls and outside-workspace calls request approval with
`allow_once`/`deny` answers; builtin `read` (inside the workspace or spilled
tool output logs) and `agent` inspect/wait do not. `"auto"` permits inside- and
outside-workspace tool calls without approval prompts. The policy stays frozen
through the current Turn. See [resource assembly](../host-core/README.md)
for policy and binding details.

Production bash children omit configured model/network credential environment
names, including previously published names for this Host lifetime. This is
name-based environment exclusion, not output redaction or same-user OS
isolation; already running children are unchanged. See the
[local-tool boundary](../host-core/README.md).

A Host file with empty models and no Agent declarations permits management only.
Each declared Agent is created with an initial Session, without a task message.
Additional dynamic Agents and Sessions use canonical RPC. On stdio, send
one UTF-8 JSON-RPC object per LF-terminated line and first complete `initialize`
with `{}`. Stdout is reserved exclusively for protocol frames, including during
startup failure, help, panic and shutdown. `--help` writes only to stderr.

## WSS and client ownership

Set `remote.listen` to the desired socket address and
`remote.access_key_env` to the access key's environment variable name. Supply
both `--tls-cert /path/chain.pem` and `--tls-key /path/key.pem`. The certificate
chain and matching private key are process inputs; the CLI serves authenticated
WSS (trusted embeddings may call `serve_ws` for loopback or reverse-proxy TLS
termination), and there is no anonymous fallback, self-signed certificate
generation or disabled TLS validation.
A network listener may run alone or alongside `--stdio`.

Every WSS peer, including loopback, must initialize with its access key before
business access. The first actual initialized stdio or WSS connection receives
the operation right; later connections are read-only. The process supervisor
has a narrow non-serializable lifecycle capability and never takes a hidden
client/operator slot. Disconnect ends only that connection. Existing observers
do not automatically become operators; a later initialized connection may.

Port zero is supported. The `host.started` diagnostic with
`component="host.process"` includes the actual `listen_port`, without logging
configured addresses, paths or keys. The owner startup record is a separate fact.

## Controlled exit

- `host.shutdown` is a normal operation-checked RPC. `graceful` drains accepted
  work; an explicit `force` can upgrade it. Both wait for the real owner cleanup
  before the process exits, not merely for cancellation delivery.
- SIGINT and SIGTERM request graceful shutdown through the process capability.
  Repeated signals remain graceful. No grace deadline escalates to force.
- Stdio EOF or an I/O/framing failure closes that connection, releases its
  operation right, and leaves the Host and accepted work running. Use RPC or a
  signal for controlled exit. A transport failure is reported as a nonzero process
  exit after eventual controlled cleanup, without cancelling accepted work.
- Explicitly paused backlog can keep graceful shutdown draining. An original
  required save/cleanup failure keeps its actual stopping state and data-root
  lease. Repeated shutdown does not repair or retry that original save.
- Queries and explicit force remain usable while draining. Persistent Sessions
  are not implicitly closed or deleted. External kill/crash is abnormal and is
  never reported as successful stopped cleanup.

After Host reports actual stopped, the process closes listener tasks, then ends
its runtime without waiting for Tokio's uncancellable parked stdin read. Only
then does it ask the single diagnostics worker for a one-second best-effort
flush. This diagnostic budget is not a business timeout or persistence proof.

## Diagnostics and verification limits

The effective `LogSettings` installs one structured pipeline after root
acquisition. It uses stderr or the exact configured absolute file path, without
fallback, automatic directory creation or rotation. The actual file writer owns
its exclusive lease through real completion, even if bounded flush times out.
Use externally managed stderr for rotation. Initialization failures are safe
static summaries; credentials, config bodies, paths, prompts and panic payloads
are not printed.

Before opening a configured output file, the application resolves its normal
filesystem path and rejects `host.json` and the Host-owned `agents` storage
subtree. This protects metadata and Session history from diagnostic append.
A dedicated directory such as `data-root/logs` is allowed; create it explicitly.
This startup check is not a filesystem sandbox or protection against arbitrary
external hardlinks and concurrent path replacement.

`host.process` events cover actual startup, shutdown requests/state, transport
failures and process cleanup. They complement the direct Host/Agent/Session/Turn,
model, tool, compaction and result-handoff diagnostics; they do not replace them.
Match both `component` and `event` when selecting a boundary: for example,
`host.owner` and `host.process` each report their own actual `host.stopped` fact.

`host.info.logging` reads the installed pipeline's process-wide health, with
`status` and available `dropped_records`/`write_failures` counters. Embeddings
without a bound health handle report disabled with unknown counters omitted.
The real executable binding is covered by `app_diagnostic_health` in the `crates/host` integration suite.
Health, process events and successful diagnostic flush do not prove business saves.

The subprocess suite uses the real executable, OS pipes and signals, filesystem
leases, production HTTP adapter against a gated local HTTP/SSE fixture, and
locally generated TLS certificates. It validates identity/reopen, access rights,
accepted-work survival, controlled and abnormal exit, stdout isolation and file
output ownership. It is not live-provider, external-device or TUI validation.
The CI matrix runs the native executable and Runtime integration on Linux,
macOS (Intel and Apple Silicon), and Windows. Bash requires `/bin/bash` on Unix
and Git Bash on Windows; Git queries require the platform's Git executable.
Unix process groups and Windows Job Objects retain child cleanup ownership.
Platform-specific signal/FIFO tests remain scoped to the OS mechanism they test;
ordinary tool, approval, credential, lease, and process tests run on each platform.
Exact runner results and remaining platform limits are tracked in
[`../../docs/development.md`](../../docs/development.md).

```sh
cargo test --locked -p minicore-host --all-targets
cargo clippy --locked -p minicore-host --all-targets -- -D warnings
```

Task 043 records the original immutable executable checkpoint; current composed
validation and its limits are tracked in [CHANGELOG.md](../../CHANGELOG.md).

---

## Typed, stdio and authenticated WSS adapters

This crate connects the existing `Host` owners to a typed client and a trusted
stdio channel or TLS WebSocket connection. The library surface (`minicore_host`) exposes in-process, stdio, and authenticated WSS clients/servers alongside the `minicore-host` CLI executable (`src/main.rs` and `src/app/`).
The application still constructs the real resource resolver and opens its memory
or persistent Host. No fixture model or process configuration is installed.
Network listeners and TLS configurations are explicitly supplied by the embedding
application; network access is disabled until configured on the Host.

## Source organization

The public entry points remain reexported from the crate root. The implementation
is grouped by the boundary each module adapts:

- [`src/client.rs`](src/client.rs) owns connection setup and the typed local
  `Operation::execute` call path. It works with [`src/operations.rs`](src/operations.rs) and
  [`src/client/session.rs`](src/client/session.rs) to provide `HostClient` methods
  (including `host_extensions(CallOptions)` and `extension_call(request, CallOptions)`)
  and the address-only `SessionClient` context. [`src/client/subscription.rs`](src/client/subscription.rs)
  keeps observation setup and the public stream lifetime together.
- [Runtime framing](../host-runtime/src/framing.rs) handles complete frames;
  [protocol envelopes](../host-protocol/src/rpc.rs) carry JSON-RPC messages;
  [`src/rpc.rs`](src/rpc.rs) handles Host request and observation details;
  [`src/rpc/server.rs`](src/rpc/server.rs) initializes connections and dispatches
  requests to their existing owners.
- [`src/rpc/client.rs`](src/rpc/client.rs) keeps pending calls, setup buffering,
  the RAII waiter, and subscription cancellation association together. Its
  [correlation tests](src/rpc/client/observation_correlation_tests.rs) exercise
  early resync and cancellation after stream registration.
- [`src/operations.rs`](src/operations.rs) maps the protocol's existing `Method`
  variants to typed requests and real handlers. Streaming subscription setup
  retains its distinct path.

The query suites (`query_contracts` and `query_recovery`, with `drop_cleanup`
and `retained_cleanup` scenario modules) preserve separate writer gates: one is
explicitly armed before SDK Drop, while the other selects the actual `ended=false`
cleanup response. Both reuse the shared pipe fixture. Diagnostic integration
binaries remain separate so each can install its own process-global subscriber.

## Typed entry points

- `HostClient::in_process(host)` registers one trusted embedding connection.
  Every business call uses the original Rust DTO and actual Host method. There is
  no JSON encoding/decoding on this path.
- `HostClient::stdio(reader, writer, options)` initializes one trusted channel and
  returns the same typed method results through JSON-RPC.
- `HostClient::wss(url, tls, access_key, options)` establishes authenticated WSS
  with one deadline covering TCP, verified TLS, WebSocket setup and initialization.
- `client.session(SessionTarget)` bundles only a target address and a shared client.
  It creates no registration ID, authority claim or server-side current Session.
  Different Session contexts can issue concurrent calls on the same connection.
- Cloning a client shares that connection. `close()` invalidates all its clones;
  dropping the last client/context closes it. This does not cancel accepted work.

Every ordinary call takes `CallOptions` separately. The default is 30,000 ms;
explicit overrides must be positive integer milliseconds. One Tokio monotonic
clock budget includes request preparation, writer queuing and the complete
response decoding. Neither the timeout nor caller authority enters business
parameters. Timeout returns the existing `CallError::WaitTimeout`; it removes
only that client's waiter. There are no automatic resends, rollback, execution
cancellation or shared-connection closure on one call timeout. Business failures
remain `CallError::Business(Fault)`; connection and protocol failures preserve
those separate error branches. A response arriving later is consumed under its
original transport ID and does not execute another request.

### Delegation and Session waits

- `SessionClient::delegate(binding, operation_id, text, model, reasoning, options)`
  calls `session.delegate` for the addressed Session. Text must be nonblank;
  optional model and reasoning selections apply only to that Turn. To supply a
  `message_id`, use `SessionClient::delegate_request(SessionDelegateRequest, options)`
  or `HostClient::session_delegate` with the same request and options.
  The receipt's `result` contains `task_message_id`, `accepted` and `snapshot`.
- `SessionClient::delegations(options)` lists incoming and outgoing delegations.
  `HostClient::session_delegations(SessionDelegationsRequest, options)` also supports
  exact lookup by `task_message_id` or `operation_id`, optionally scoped to a Session.
  `session.delegate` requires operation rights; `session.delegations` permits reads.
  `session.delegate` is unavailable to Automation; `session.delegations` is
  available read-only to Automation, filtered to records whose frozen endpoints
  all belong to the extension's authorized Agents.
  Nested tasks carry the immediate `parent_task_message_id` on both snapshots
  and recorded associations. Use `DelegationSnapshot::to_association()` for
  tool-originated tasks. Association `terminal` is absent while active; the
  `outcome()`, `terminal_turn_id()` and `fault()` accessors read that field.
- `HostClient::wait_delegation(task_message_id, target, options)` returns
  `NotRetained` or `Found` with a terminal execution snapshot. Check `execution`
  for the outcome; `delivery` can still be `pending` when execution ends.
- `SessionClient::wait_idle(options)` returns a `SessionSnapshot` when no Turn,
  preparation, compaction, result handoff or queued input remains. A paused,
  blocked, closing or closed Session returns its actual snapshot immediately.
  Inspect `status` and `last_outcome` before drawing conclusions about success.

Both waits subscribe to state before reading the authoritative snapshot. They
accept only newer matching revisions and repeat subscription and read on a
stream gap or `events.resync_required`, within the original `CallOptions` deadline.
Neither helper reconnects or cancels accepted work.

## Minimal framing and initialization

`serve_stdio(host, reader, writer)` serves generic async IO whose trusted origin
was established by the embedding application. Real OS pipe pairs and Tokio
duplex streams are tested. Passing arbitrary unauthenticated network IO does not
make it trusted; use `serve_wss` for the authenticated network boundary.

One UTF-8 JSON object occupies one LF-terminated line. Newlines inside JSON text
are escaped normally. CRLF is also valid JSON whitespace. There is no added frame
size, request count or send-buffer quota. Existing business/Runtime validation
still applies, without adding transport text limits. EOF in a partial
frame is a connection error, not a complete request/response. Batch arrays are
not supported and receive `-32600`.

Before business calls, send exactly a JSON-RPC 2.0 request named `initialize`
with `{}` parameters and a string/integer transport ID. It returns the existing
`ConnectionInfo` directly. `initialize` is excluded from the resource-method
catalog; it is channel setup, not a new client identity API. No version/capability negotiation or authentication
claims are accepted in its parameters. A malformed or notification-only
initialize does not register a connection. Only the first valid initialization
on a channel calls `Host::connect`; duplicate initialization is rejected.

The first actual completed Host registration acquires free operation rights.
Existing observers remain read-only after that operator disconnects; a new
connection is required to acquire the freed right. Dispatch retains the original
`CallerContext` so each direct owner still checks validity at acceptance. EOF,
read/write error or dropping the server future closes its `ConnectionHandle`.
Accepted owner work remains independent of those transport tasks.

`close()` ends both client directions; it is not an output-drain handshake.
If the peer closes its read end while a response or notification is being
written, `serve_stdio` can return `BrokenPipe`. An embedding that needs a clean
stdio server exit should finish its calls, close the request pipe, await the
server, then release the response reader. This does not add an observation ACK.

Requests dispatch concurrently. A slow create or `host.reload` cannot serialize
unrelated controls/queries behind it. One writer owns each output stream; no
business-state lock is held while writing. Per-connection bookkeeping contains
pending response correlation and live observations, never a business operation/result store.

For methods without parameters, send `{}`. Methods with an independent target
carry `target` plus that method's ordinary fields in `params`. For example:

```json
{
  "jsonrpc": "2.0",
  "id": "transport-17",
  "method": "session.pause",
  "params": {
    "target": { "session_id": "<SessionId>" },
    "binding": { "mode": "revision", "binding_revision": 1 },
    "operation_id": "<OperationId>"
  }
}
```

These placeholders illustrate field layout only; real IDs use the protocol's
validated ID format. `message.send`, `agent.create`, `session.create` and
`host.reload` and `host.shutdown` carry their existing request DTO directly. Transport IDs never
replace `MessageId` or `OperationId`. `result` contains the whole actual receipt,
including accepted/start-error and partial-create facts, without an extra local
`Result` wrapper. A business rejection uses JSON-RPC `-32000`, with the complete
Fault in `error.data`. Registered leaves keep strict type/code/details checks;
newer unknown leaves retain their original type, code, message and opaque details
inside errors, receipts and queries. `Fault::kind()` is `None` for those leaves,
never a guessed known class. Unknown methods use `-32601`, malformed requests
`-32600`, malformed JSON `-32700`, and invalid parameters `-32602`. Canonical
methods without an adapter return `HOST_METHOD_UNAVAILABLE` (1401). Client-to-server notifications are ignored
and never dispatch `message.send` or other business work.

Within a creation receipt, `result.accepted` carries `MessageAcceptedFacts`
only when the initial message was accepted. `message.send` returns those facts
directly in the receipt's `result`.

## Implemented routing scope

`SUPPORTED_METHODS` contains all 61 SPEC §8 resource routes:

- Host: `host.info`, `host.config.get`, `host.reload`, `host.shutdown`, `host.extensions`.
- Extensions: `extension.call` requires operation right and follows the command's `host` or `session` scope. Command-specific pagination or versioning belongs in `args` and returned `data`.
- Resources & Network: `provider.list`, `model.list`, `network.list`, `network.select`, `tool.list`.
- Usage: `usage.query` reads the Host's [v9 ledger](../../docs/architecture.md#usage-telemetry-index).
- Host directory selection: `workspace.roots`, `workspace.list`, `workspace.mkdir`.
- Session workspace: `workspace.files`, `workspace.status`.
- Changes: `changes.list`, `changes.diff`.
- Agent: `agent.create`, `agent.get`, `agent.list`, `agent.update`, `agent.start`,
  `agent.stop`, `agent.delete`.
- Binding: `session.rebind.preview`, `session.rebind`, `session.reconcile`.
- Delegation: `session.delegate`, `session.delegations`.
- Session: `session.create`, `session.get`, `session.list`, `session.update`, `session.state`,
  `session.load`, `session.unload`, `session.pause`, `session.resume`,
  `session.cancel`, `session.close`, `session.delete`, `session.history.read`,
  `session.tree.get`, `session.tree.select`, `session.fork`,
  `session.context`, `session.compact`, `session.compact.cancel`.
- Message & Input: `message.send`, `input.list`, `input.remove`.
- Turn: `turn.cancel`, `turn.result`, `turn.output.read`.
- Tool calls: `toolcall.get`, `toolcall.output.read`.
- Observations: `events.subscribe`, `events.unsubscribe`.
- Interactions: `interaction.answer`.

The list describes actual routing, not complete product acceptance. Ordinary
operations share `src/operations.rs`; `events.subscribe` uses the real client/RPC
subscription path. Lists retain basic current-owner results. `turn.result` returns
`host_id`, `host_incarnation`, `agent_id`, `session_id`, `turn_id`, `origin` and
`records` at the top level alongside the fields required by `origin`:

- `retained` adds `load_id`, `info` and `config` without extending retention.
- `saved` adds only `terminal`, whose position follows every record. After a
  persistent reopen, this result requires no load or execution restart.

`origin` must be a string. Unknown, missing or mixed top-level fields are rejected. `records` are strictly
ordered by `position`. Complete items use `record: "item"`; unfinished responses
use `record: "partial"`. Public response indexes are exposed without Runtime Loop
IDs, request indexes or provider replay payloads. Example saved result:

```json
{
  "host_id": "00000000000000000001", "host_incarnation": "00000000000000000002",
  "agent_id": "00000000000000000003", "session_id": "00000000000000000004",
  "turn_id": "00000000000000000005", "origin": "saved", "records": [],
  "terminal": {
    "position": 0, "recorded_at": "2026-12-16T00:00:00Z", "finished_at": "2026-12-16T00:00:00Z",
    "requests": 0, "tool_rounds": 0, "model_attempts": [], "outcome": "cancelled", "reason": null
  }
}
```

`session.history.read` takes `{ target, request: { limit, direction, cursor, anchor_turn_id } }`
and returns `SessionHistorySnapshot`. The optional `anchor_turn_id` starts the
first page at the Turn's first record for `forward`, or its last record for
`backward`, on the active route. Continue with `cursor` alone; supplying both
is invalid. Reads of retained or cold persistent history do not create a Runner
or restore old Turns. Text reads take the original Session,
Turn plus response index or ToolCall, and `request: { channel, start, end,
max_bytes }`. `end` is the fixed catch-up endpoint; all positions are UTF-8 bytes.
Missing/reclaimed sources return the real owner's Fault, not an empty success.

`HostClient::config`, `models` and `tools` use the same operation table and real
Host configuration owners on all three connections. `host.config.get` and
`model.list` take `{}`. `tool.list` takes `{}` for available tools, or
`{ "target": AgentRef }` / `{ "target": SessionTarget }` for that owner's committed
enabled selection. `ToolListRequest` and `ToolListTarget` are protocol query DTOs, reexported here
for the existing typed API.
Mixed or incomplete references are rejected, and an Agent's Host qualifier is
never stripped. A Session may select tools outside its Agent's default list.

These queries are available to read-only connections. Results preserve complete
model references and original Runtime `ToolSpec` declarations in lexical order,
without new resource IDs, per-item kind tags, executors, or credential values.
`host.config.get` returns the sanitized, secret-free `HostConfigDescription`
view (config revision, `default_model`, `selected_network`,
providers, models, networks, `workspace_roots`, logging, and optional remote
listener summary without key bytes). It is not a copy of the `host.json`
[provider declarations](../../docs/guide.md#providers--models). It can include
environment variable names, not key bytes. An empty enabled set is distinct
from a missing target or a selected tool removed by a successful configuration
reload; those missing cases retain the owner's Fault. Known references can be
used directly without first calling either list method.

`network.select` targets one HTTP provider or all HTTP providers when `provider`
is omitted. External drivers and extension models reject `network` and
`request_timeout_ms`; their descriptions omit both network names. For HTTP,
use `active_network` when present, otherwise `default_network`. An explicit
selection matching the default remains visible until cleared with `network: null`.

### Session catalog previews

`session.get`, `session.list` items, and the Session summaries in `agent.get`
and `agent.list` may include `first_user_preview`. It is a single-line excerpt
of the first accepted user-origin input, at most 160 Unicode characters,
including an ellipsis if truncated. Agent messages and delegation results do
not supply it. The field is absent when unavailable.

The explicit `title` remains separate. For a picker label use a nonempty title,
otherwise a nonempty preview, otherwise the Session ID. Renaming or clearing the
title does not replace the preview; neither field changes the Session identity.
Persistent Sessions store the preview in `session.json`. Older records without
it recover it during normal history loading, not as a side effect of a catalog
query. Catalog clients need not scan history to get a label.

`HostClient::reload` and `host.reload` accept `HostReloadRequest` directly:
`operation_id` and `expected_revision`. The request contains neither a candidate
nor a directory. Host rereads its startup-bound configuration directory using
the application preparer from `HostResourceBuilder` or an explicit embedding.
`host.info.capabilities.configuration_reload` and reload admission both require
a bound directory and preparer. Operation rights, lifecycle and revision/reservation checks stay at the
actual Host acceptance boundary. There is no `host.reload_config` alias.

`host.reload` awaits completion and returns terminal `HostReloadResult`
(`applied`, `partially_applied`, `restart_required`, or `failed`) directly,
without a retained receipt polling store. All
declarations and resources are validated first. Host then publishes once and
delegates each Agent change to its direct owner; per-key results preserve actual
IDs, revisions and creation receipt steps. There is no cross-object rollback.
Restart-only changes apply no Host or Agent values.

Preparation/save failures are returned in `HostReloadResult::Failed` (or
`PartiallyApplied`), while rejection before acceptance is a business Fault.
Duplicate operation IDs create separate invocations; they are not replay keys.
No transport cache or automatic retry is involved. Caller timeout, disconnect,
or key invalidation cannot cancel accepted preparation/publication/cleanup.
The prepared `Host::reload_configuration` Rust API remains available to
programmatic embeddings without a directory binding. See the
[configuration guide](../../docs/guide.md).

## Manual compaction

`SessionClient::compact(CompactRequest, options)` and
`SessionClient::cancel_compact(CompactCancelRequest, options)` route directly to
`Host::session_compact` and `Host::session_compact_cancel`. Independent RPC calls
use the same flat target and operation fields as other Session controls:

- `session.compact`: `{ target: SessionTarget, binding: BindingExpectation, operation_id: OperationId }`.
- `session.compact.cancel`: `{ target: SessionTarget, binding: BindingExpectation, operation_id: OperationId,
  target_operation_id: OperationId }`.

The cancellation has its own operation ID and explicitly targets the original
manual operation. JSON-RPC IDs only correlate wire calls; no operation ID is
replaced or generated at the server. Unknown fields, missing targets and invalid
IDs are rejected. Caller authority and wait timeouts are not business parameters.

The actual Session owner checks current connection rights, lifecycle, history
availability and competing Turn/compaction work. An accepted manual operation
does not create a Turn or queue a message. Its utility work, history commit and
applicable saving continue independently of the client waiter and connection.
Messages still enter the two existing queues; completion or cancellation neither
clears those queues nor clears explicit pause. Other Sessions continue normally.

The returned `CompactReceipt` is an immutable fact snapshot returned directly
without `.kind` wrapper tags or a retained polling store. Later
progress is available in `session.state` (`owned_work.compaction`) and its
existing state events, including the original manual
operation ID and real utility outcome. Those events can arrive before the call
receipt without changing what that receipt means. `CompactCancelReceipt` reports
whether this request claimed cancellation and the target's then-known facts;
it does not promise immediate stop or rollback. A late cancel of an older
operation never targets a newer compaction or Turn. Missing original operations
return the owner's Fault rather than a guessed result. Timeout, aborted caller
and connection loss never automatically cancel or replay accepted compaction.

## Shared observations and client content

`HostClient::subscribe(request, options)` returns a `ClientSubscription` with its
`SubscribeResult<StateEvent>` and asynchronous `recv()`. Only setup has the
ordinary call deadline. The established stream has no 30-second timeout.
`HostClient::unsubscribe` and dropping a subscription end just that observation,
without closing other streams, cancelling work, or retaining a Session/Runner.
An observation itself keeps its shared connection handle until dropped.
Read-only clients can manage only their own connection-bound observations.

The server uses standard JSON-RPC notifications:

- `events.push` has the existing `SubscriptionPush<ObservationEvent>` as params.
- `events.resync_required` has `ResyncRequired` as params, outside business events
  and category filtering. It ends only the named subscription.

The SDK separates notifications from responses, buffers early notifications by
subscription ID while setup is pending, and registers the returned baseline
without resurrecting an already ended stream. A late result from timed-out or
abandoned setup cancels only its actual registration. It neither closes the
shared connection nor repeats business execution. Old unsubscribe/resync frames
cannot affect a new subscription. Raw stream consumers handle resubscription
explicitly; the [SDK waits](#delegation-and-session-waits) manage their own streams.

`OutputBuffer` is an optional client-owned helper for one exact source/channel.
It accepts the initial watermark, actual output/completion events and range-read
results. It retains late noncontiguous pieces, returns a fixed missing interval
with `next_read`, and merges overlapping UTF-8 bytes once. Completion before the
last body bytes is not treated as complete content. A source read Fault remains
visible to the caller; already received text is preserved. It does not silently
retry, resubscribe, retain source owners or invent missing content. Callers apply
state snapshots by the documented controller/Runner revisions, not output offsets.

Presentation clients can call `retain_tail(max_bytes)` after a merge to discard
an already observed contiguous prefix at a UTF-8 boundary. `start()` and `end()`
remain absolute source offsets; clipping does not fill missing data or change
completion. This bounds the retained contiguous text only, not disjoint pending
ranges awaiting gap reads. The default retains the complete observed prefix.

Production process/configuration loading is assembled by the `minicore-host` binary target (`src/main.rs` and `src/app/`). Live-provider operation and actual TUI integration remain
outside the validation described here.
Tests use real Host/Runtime owners, actual OS pipes and loopback TLS with named,
gated model/tool fixtures. Ordering relays delay genuine Host frames rather than
manufacturing their business contents. Correlation unit tests are distinguished
from end-to-end transport tests. No external-provider or TUI result is implied.

## Network authentication and key publication

`serve_wss(host, listener, Arc<tls::ServerConfig>)` serves actual TLS WebSockets
(and `serve_ws(host, listener)` serves authenticated plain WebSockets for
loopback or reverse-proxy TLS termination). Both reject startup unless Host
construction or the trusted `Host::configure_network_access(Some(key))`
embedding hook has supplied a nonblank key. A missing key never grants anonymous
access. TLS certificates, listeners and client trust roots are supplied
explicitly; the library never loads credentials or disables TLS verification.
`HostClient::wss` rejects plain `ws://` clients.

A WSS client sends one text JSON-RPC `initialize` request whose parameters are
exactly `{ "access_key": "..." }`. Even loopback must authenticate. Before that
request succeeds, no business reads, subscriptions or writes are dispatched.
Authentication plus registration share the Host connection acceptance boundary.
Invalid or unfinished initialization occupies no operation right; a reconnected
client is a new connection and never inherits rights. Configured secret state is
not serializable and its Debug implementation is redacted. Authentication failure
messages never include supplied keys or raw authentication input.

Canonical reload publishes the complete candidate and actual key invalidation
at one Host-owned boundary, only after preparation and necessary saving succeed.
Restart-required candidates do not partially apply. A failed candidate or an
unchanged actual key preserves authenticated connections and subscriptions.
A committed key change immediately revokes old network connections and their
operation right, regardless of socket cleanup timing. Trusted local/stdio
connections and accepted business work survive. The initiating WSS connection may end before receiving its result; reconnect
explicitly using the new key and read `host.config.get` or `host.info`, without
resending the reload. The replacement is a new connection with ordinary
first-arrival operation-right rules.

WSS and stdio use the same request decoder, business dispatch, error/result
mapping and client correlation. WSS uses one complete text message per request
or response; fragmented text is not complete until its final continuation frame.
Binary application messages are rejected. Ping/pong and TLS/RFC framing rules
remain enabled. Before `initialize` authentication succeeds, `serve_wss` and
`serve_ws` enforce a strict `MAX_PREAUTH_WIRE_BYTES = 64 KiB` incoming byte cap
per connection via `PreAuthLimitedIo`; once authenticated, tungstenite
frame/message size limits are disabled and responses use unbounded application
queues. Transport tests use generated localhost certificates, actual TCP/TLS/WebSocket traffic and real Host/Runtime owners with named model fixtures.
They are not live-provider or CLI/TUI validation.

## Exact interaction answers

`SessionClient::answer_interaction` accepts `InteractionAnswerRequest { target, binding,
operation_id, interaction_id, decision }` where `decision` is
`ApprovalDecision` (`"allow_once" | "deny"`). RPC parameters are `{ target:
SessionTarget, binding: BindingExpectation, operation_id, interaction_id, decision }`. The owner resolves the
public ID to its original Runtime waiting point, validates current operation
rights and identities, and invokes that real slot exactly once. An answered
`InteractionAnswerReceipt` means the slot accepted the answer, not tool/Turn
completion.

Answers do not enqueue messages or clear pause. A new operator may answer a
still-pending old interaction. Wrong Load, other interactions, resolved waits and
late answers are rejected. Runtime answer-versus-cancel decides the actual fact;
the Session publishes answered only after Runtime acceptance. A private in-flight
fence holds final interaction settlement/reclamation until that synchronous
control call returns, with no Session lock held across the Runtime call or wait.

## Workspace and retained edits

`SessionClient::workspace_files`, `workspace_status`, `changes_list` and
`changes_diff` route through the explicit Session's direct owners. All are
available to read-only clients. RPC parameters are `{ target: SessionTarget,
request: <workspace request> }`; status takes only `{ target: SessionTarget }`.
Returned `WorkspaceSnapshot<T>` flattens the actual Session identity and puts
the existing backend result in `data`.
Filesystem/Git results include the committed `config_revision` that selected
the root. Session/Turn tool observations have no current configuration revision.

Workspace reads clone that Session's committed configuration before binding the
root and performing I/O outside owner locks. An active Turn keeps its original
workspace after Session configuration changes; queries never borrow that Turn
or a client-selected current page. Git changes are current workspace facts with
`workspace_unknown` origin. Their existing `ChangeRef::Workspace` includes a
`workspace_scope` fingerprint of the original canonical root. Diff rejects a
different root with `SESSION_CHANGE_NOT_FOUND` before Git/content reads, even
when HEAD and status happen to match. Two Sessions using the same root can read
that reference; this source marker is not an authorization credential. Session/Turn changes come only from the Session's
actual captured tool observations, and diffs use their exact before/after bytes
without reading a current file to fill missing history.

The backend's UTF-8 byte ranges, explicit page sizes, bound continuations, local
path containment and external-filter rejection remain unchanged. Invalid
ranges/cursors, missing sources, unsupported content and I/O failure are public
Faults, not complete empty pages. Unload retains existing observations. Source
reclamation removes them; after persistent reopen, Session-wide old edit
coverage is explicitly missing while new retained Turn observations remain
queryable. There is no additional durable edit database.

`CallOptions` remains a client wait budget, not a workspace or business execution
deadline. It is never serialized or connected to the active Turn's cancellation.
The low-level Host methods accept the backend's optional `QueryContext` for an
embedding's own query cancellation; that context also cannot cancel a Turn.

## Explicit owned-data deletion

`SessionClient::delete` and `HostClient::delete_agent` share the same direct-owner
admission and cleanup through typed calls, stdio and authenticated TLS WSS.

- `session.delete` takes `{ target: SessionTarget, binding: BindingExpectation, operation_id, close?: boolean }`.
  Omitted/false `close` requires an already closed, settled Session. True requests
  normal close, required result/save/tool cleanup and then only its owned data.
- `agent.delete` takes `{ target: AgentRef, operation_id, scope? }`. Omitted scope
  is `{ "kind": "empty" }`, requiring a stopped Agent with no retained Sessions.
  Explicit cascade is `{ "kind": "sessions", "session_ids": [...], "close": true }`.
  IDs must exactly cover the currently bound Sessions; omission of `close` does
  not authorize stopping/closing them. Unknown fields/duplicate IDs are rejected.

The control receipt is formed when its actual owner accepts and fences the
work. It never claims that files have already been removed. Agent get and
Session state expose the corresponding current deletion work, including partial
failure. Later progress never rewrites the receipt. Success removes the actual
source, so subsequent source reads return not-found. A Session delete receipt
belongs to its Agent; an Agent delete receipt belongs to Host, subject to those
owners' real lifetimes. Other child-owned receipts are not copied to a cache.

Cascade deletion never follows physical nesting as authorization. Root scope
close may settle registered descendants through their real owners while their
persistent directories remain intact unless explicitly included. Received
launch ToolResults/completion messages and independent workspace artifacts are
not deleted. A filesystem error may follow partial removal and is reported as
such, without rollback, implicit retry or fabricated full deletion.

## Directory selection and file references

These methods are available through `HostClient` and the same stdio/WSS operation
handlers. `workspace.roots` takes `{}` and returns `{roots:[{name,path}]}`.
By default, `workspace.list` takes an absolute `path`, positive `limit`, and
optional `hidden` (default `false`) and `cursor`. It returns direct child
directories under configured `workspace_roots` without needing a Session.
The result is `{path,parent,entries:[{name,path}],next_cursor}`. Use a selected
directory as `WorkspaceRef.path`. `hidden` includes dot-prefixed entries.

Set `include_files: true` to list regular files as well. A file entry carries
`is_file: true`; directories omit it. For this mode only, optional
`workspace_session: SessionId` lets Host add that Session's configured
workspace to the allowed roots for the read. A Session with no workspace adds
nothing. Other Sessions, HOME and the process working directory are not
implicit roots. `workspace.roots` and `workspace.mkdir` are unchanged.

A direct absolute file path returns canonical metadata only, not file bytes.
For example, after `initialize`, replace the IDs and path below with those on
your Host:

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "workspace.list",
  "params": {
    "path": "/home/user/project/README.md",
    "include_files": true,
    "workspace_session": {
      "agent_id": "0123456789abcdefghjk",
      "session_id": "23456789abcdefghjkmn"
    },
    "limit": 50
  }
}
```

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "is_file": true,
    "path": "/home/user/project/README.md",
    "parent": null,
    "entries": [],
    "next_cursor": null
  }
}
```

Paths are canonical absolute Host-platform paths. Use the returned `parent`
to navigate up; it is `null` at the allowed boundary, and raw `..` components
are rejected. Symlinks cannot expose paths outside the allowed roots. Pass
`next_cursor` back unchanged for the next directory page; it is bound to the
effective roots, directory, `hidden` and `include_files`. The page size may change.

`workspace.mkdir` takes `{operation_id,parent,name}`. Only the current operator can
submit it. It creates exactly one child and returns `DirectoryMkdirReceipt`
directly (`result:{status:"created",path}` or `result:{status:"failed",error}`),
without `.kind` wrapper tags or a retained receipt polling store. Caller timeout
or disconnection never cancels the write. Existing entries fail, and an operation
ID does not deduplicate invocations. All reads require a valid connection;
read-only peers do not gain mkdir rights when the operator disconnects.

Host directory errors are registered at 1701–1709: invalid path, outside roots,
not found, not directory, already exists, invalid page size, invalid cursor,
filesystem failure and unsupported path encoding. They retain the ordinary Fault
and JSON-RPC error/receipt placement; underlying OS diagnostics are not exposed.
