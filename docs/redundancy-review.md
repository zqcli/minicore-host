# Host Redundancy Review

> - **Purpose**: Record the cause, implemented simplifications and retained boundaries from the audit prompted by redundant Responses replay integrity machinery.
> - **Baseline**: `0.26.2`, audited commit [`bded8d9`](https://github.com/zqcli/minicore-host/commit/bded8d964678c4a36d9714db3109ee9d3efa0d4c) · **Updated**: `2026-12-19`
> - **Update when**: A finding or its relevant contract changes. Keep reusable engineering rules in [rules.md](rules.md), not in this report.
> - **Archive note**: Historical audit snapshot from `0.17.10` (5-crate workspace). ACP and AGY modules moved into `crates/ext-acp` and `crates/ext-agy` in `0.20.0`, and further simplifications landed in `0.22.0` (see [CHANGELOG.md](../CHANGELOG.md)). Both crates have since moved to `minicore-extension`. The ACP paths below refer to Host commit `cdcae4c` before migration.

## Scope and status

The source audit covered all five Host workspace crates. Six specialist reviews
covered Runtime/provider; storage/usage/workspace; owners/team/queries;
RPC/protocol; ACP/resources/configuration; and tools/compaction. Findings were
deduplicated and their producer-to-consumer paths checked.

**R01–R16 are implemented.** Three parallel implementation groups and the primary
reviewer completed the changes and cross-reviewed the affected boundaries. The
additional prefix, compaction-candidate and quota-key decisions below are also
implemented. Contract-dependent candidates have explicit keep/remove decisions;
they are not an instruction to delete every similar-looking check.

The earlier native Responses replay simplification is already in `bded8d9`.
This follow-up extends the same rules to unused derived values, repeated
normalization/decoding, oversized intermediate projections, no-op persistence
and obsolete defense layers. Cost descriptions identify source-level work;
they are not measured speedups or claims about compiler optimization.

## Why the replay problem happened

The old design used normalized Runtime display content to rebuild provider
protocol history. It then accumulated and persisted text/reasoning digests to
prove that the reconstruction matched earlier content. This made a locally
introduced representation mismatch look like an independent integrity boundary.

Removing the hash algorithm alone did not remove the underlying problem:
normalized ranges, slice assembly and coverage checks replaced it. Keeping native
provider items for replay removed the need for that second consistency proof.
Display parts still have their own consumer, so retaining them is an explicit
representation trade-off. Preparing valid model input remains necessary; the
unnecessary work was reconstructing native protocol content from a display view
and checking that reconstruction against another local representation.

The lesson is to ask who needs a derived value and what decision changes before
optimizing how to compute it. Tests of a digest, range bookkeeping or echo receipt
cannot themselves establish a production purpose. This diagnosis concerns the
architecture, not the original authors' intentions. The durable rules are
[Shared principles 6–9](rules.md#1-shared-engineering-and-design-principles)
and the boundary/testing additions in sections 2 and 3.

## Implemented findings

Priority describes the original finding: **P1** is observable data loss; **P2**
is avoidable work on execution/query/startup paths; **P3** is low-frequency,
small-object or diagnostic cleanup.

### R01 · P1 · Preserve business keys in tool arguments

[team/history.rs](../crates/host-core/src/team/history.rs) no longer recursively
removes every `provider_replay` key from public history DTOs. Those DTOs already
exclude internal replay; a remaining structured key can belong to ordinary tool
arguments. The renamed `cap_content_strings` keeps the actual byte budget, UTF-8
truncation and pagination behavior. A regression preserves both top-level and
nested-array business keys. Tool results are text in the current DTO: JSON inside
their strings was not traversed by this old recursive key-removal code.

### R02 · P2 · Project only the requested output or tool

[query/output.rs](../crates/host-core/src/session/query/output.rs) selects the
requested response/channel or tool directly from retained history. It no longer
reconstructs every response body and tool payload before removing one entry.
[live_output/baseline.rs](../crates/host-core/src/session/live_output/baseline.rs)
computes watermarks from borrowed parts and builds tool states without cloning
arguments/results. [team_slot.rs](../crates/host-core/src/session/team_slot.rs)
also selects the requested tool state.

The live-body read path remains unchanged. Last-record-wins response selection,
reasoning/text channel order, empty and opaque-only responses, UTF-8 ranges,
source/revision facts and tool settlement/delegations remain covered. Selection
uses the existing records; no new cache or persistent index was added.

### R03 · P2 · Pass only the history head identity to the team tail

[BoundPrompt::prepare](../crates/host-core/src/runtime_resources/prompt.rs) passes
`Option<HistoryHead>` to [team_tail::project_with_anchors](../crates/host-core/src/runtime_resources/team_tail.rs).
The head identifies compaction resets without borrowing the first item or cloning
history. Anchors and provenance indices still govern append-only placement;
the team tail no longer keeps a separate `last_sent` copy.

[NativeProjection](../crates/host-core/src/session/history_projection/native.rs)
projects Session history once per Native request. `PromptHistory::Projected`
provides the target-safe messages and head identity without exposing raw Runtime
history to the prompt provider. Native selection skips External delivery facts.
[Rebind previews](../crates/host-core/src/session/rebind.rs) use
[portable_bytes](../crates/host-core/src/session/history_projection/external.rs)
to stream portable history into a counting writer instead of buffering the entire
serialization for its length.

### R04 · P2 · Avoid cloning discarded command streams

[CommandResult::for_model / for_model_spilled](../crates/host-core/src/local_tools/records.rs)
construct results from scalar fields, projected stdout/stderr and a clone of
`cleanup_errors`. They no longer use `..self.clone()` to copy the complete streams
and immediately discard them. The borrowed public interface, complete owner
output, head/tail limits, exact non-UTF-8 bytes, spill files and cleanup facts stay.

### R05 · P2 · Skip duplicate usage bootstrap and unchanged writes

[ensure_usage_ready_owned](../crates/host-core/src/host/usage.rs) reports whether
this call completed the cold-history bootstrap. Startup skips its second scan
only in that case. Existing indexes still receive catch-up; an interrupted
bootstrap remains retryable through the original record-position deduplication.

[UsageLedger::record_records](../crates/host-core/src/usage/tracker.rs) marks dirty
only for a new entry, changed labels or an advanced ingestion position. Unchanged
catch-up does not submit another index write. Position advancement without token
usage still counts as a change. Dirty generations, writer ownership, root leases
and flush barriers retain their concurrent-persistence responsibilities.

### R06 · P2 · Decode subscription baselines once

[Pending::receive](../crates/host/src/rpc/client.rs) extracts and validates only
`subscription_id`; the final caller decodes the full baseline once. Existing
early/late notification correlation and cancellation cleanup remain intact.
A real-Host relay regression returns a valid ID with a malformed baseline,
checks that the identified server subscription is unsubscribed, and verifies
that subsequent subscription and ordinary RPC calls still work.

### R07 · P2 · Consume temporary TurnResult rows

[retained_result_snapshot](../crates/host-core/src/session/query/mod.rs) and
[saved::project_records](../crates/host-core/src/session/transcript/saved.rs)
use an iterator of owned public rows. The final projection moves item, partial,
terminal and delegation fields instead of cloning them from a disposable vector.
Native/public projection, filtering, positions, timestamps, source and usage facts
remain unchanged across retained and cold results.

### R08 · P2 · Move owned ACP JSON to its consumer

`dispatch_frame` in `crates/ext-acp/src/protocol/transport.rs` takes owned
reply/update fields and moves updates to their listener or pre-attach usage
buffer. Error precedence, permissions, command discovery and listener races stay.
ACP configuration handling in `crates/ext-acp/src/protocol/mod.rs` likewise
consumes owned options. MCP `handle_tool_call` in `crates/ext-acp/src/mcp/tools.rs`
borrows params before cloning only fields needed by the execution task, while
[wrap_session_context](../crates/host-core/src/runtime_resources/prompt.rs)
consumes its locally built map. No JSON cache or transport layer was added.

### R09 · P2 · Transfer ACP staging payloads into formal history

`commit_wave_assistant` in `crates/ext-acp/src/projector.rs` takes reasoning,
text and tool arguments from staging. Tracked tool IDs and settlement state stay
available for later waves, cancellation and final usage. This avoids copying
argument trees and retaining consumed staging buffers, not every String-to-Arc
conversion.

`assistant_committed` is set before the sink call and is not evidence of durable
acceptance. Projector tests cover rejection before acceptance and acceptance
followed by an error without duplicate resubmission. The existing real-owner
save-failure test separately verifies that accepted formal history remains
queryable after persistence fails. These are distinct layers of coverage.

### R10 · P2 · Reuse one validated directory within a storage operation

[SessionStore::open_journal](../crates/host-core/src/storage/objects.rs) and
[read_history](../crates/host-core/src/storage/journal/read.rs) obtain the directory
once and load metadata through a private `load_from_directory` helper. They no
longer reopen the complete ancestor chain or probe history existence before the
actual reader/writer opens it. Standalone `load` retains its existence contract.

The actual metadata/history operations still verify attachment, ownership, schema,
permissions and file identity. History opening does not create a missing file.
Lease/FileStamp checks, atomic writes and rejection of changed external files
remain. Tests explicitly exercise missing history and mismatched Session metadata
through load, history read and journal open. Reuse is scoped to one operation.

### R11 · P3 · Keep validation at public configuration entries

[HostResourceBuilder](../crates/host-core/src/runtime_resources/builder.rs) no
longer validates the same unmodified configuration in its private helper.
`prepare` and `prepare_with_credentials` each validate before preparing resources;
the independently public `PreparedHostConfiguration::new` also validates.
The ordinary prepare chain drops from three passes to two. Credential, resource
and tool-declaration checks continue to validate their separate facts.

### R12 · P3 · Reuse owned configuration and borrow read-only fields

[SessionConfig::from_agent](../crates/host-protocol/src/config/patch.rs) applies
patches through a private consuming helper. Public borrowed `apply_patch` keeps
its independent-snapshot and original-on-failure semantics.
[AgentCreate::validate](../crates/host-protocol/src/message.rs) borrows defaults,
and [AgentConfigurationResult::validate](../crates/host-protocol/src/reload.rs)
validates a borrowed key without a temporary copied DTO.

### R13 · P3 · Validate owned strings without a throwaway allocation

`TryFrom<String>` for [ToolCallId](../crates/host-protocol/src/id.rs) and
[ModelRef](../crates/host-protocol/src/config/mod.rs) shares a private borrowed
validator with `new`, then consumes its original string. The accepted grammar
stays unchanged. The removed allocation was a discarded validation-only box;
`into_boxed_str` may reuse the caller's allocation.

### R14 · P2/P3 · Remove proven repeated decoding and header work

- [Responses event fallback](../crates/host-provider/src/responses/events.rs)
  uses a [Value-based error extractor](../crates/host-provider/src/error/extract.rs)
  instead of reparsing the same JSON bytes. The raw HTTP/plaintext entry, error
  precedence, request IDs and secret redaction remain.
- [AssistantPart / ModelMessage decoding](../crates/host-runtime/src/model/message.rs)
  no longer rescans a just-normalized part or normalizes already decoded replay
  parts again. Final message validation and public mutable-value checks remain.
- [Chat stream tools](../crates/host-provider/src/stream/mod.rs) retain the typed
  ID in their existing started state. Duplicate-ID scans run when an ID changes;
  argument-only deltas and end events reuse the validated ID. Fragmented headers,
  header mutation rejection, ordering and non-executable partial calls stay.

### R15 · P3 · Remove echo receipts and unused wrappers

[ObjectSave](../crates/host-core/src/storage/objects.rs) was only an echo of the
input `config_revision`. It is removed; `HostStore::save_host`, `AgentStore::save`
and `SessionStore::{create, create_with_history, save}` now return
`Result<(), StorageError>`. Real writes, failures and read-back tests remain.
This is a public Rust API change; disk and wire formats are unchanged.

The unused `strict_json::from_slice`/`from_str` wrapper pair and the redundant
`load_without_agent` wrapper are also removed. The used strict decoder retains
its preservation contract, as explained below.

### R16 · P3 · Remove decorative Debug serialization

[ToolSpec::fmt](../crates/host-runtime/src/tools/tool.rs) no longer serializes a
whole schema merely to print `schema_bytes`. Its unused `json_bytes` counting
writer is removed from [value.rs](../crates/host-runtime/src/value.rs). Names,
cheap lengths/key counts and redaction checks remain. This saves work when Debug
is formatted; it was not part of every model request.

## Resolved contract and lifecycle candidates

| Candidate | Decision and concrete reason |
|---|---|
| Storage `strict_json::decode` round trip | **Keep.** It enforces unknown nested-field rejection, exact-number preservation and rejection of normalization/data loss across generic Host configuration and Runtime types. Removing it changes accepted stored input; replacing it with field tracking or another decoder would add a new framework. Only unused wrappers were removed. |
| Recursive public DTO / broad history validation | **Keep public boundaries.** Mutable fields and in-process callers can bypass deserialization. R11–R14 remove proven local repetition without adding trusted/unchecked wrapper types. |
| Chat `ProviderReplay` finish/usage metadata | **Keep diagnostic and partial facts.** These are not fields sent in the next Chat request; raw unknown finish reasons and partial failure data have a documented diagnostic purpose in the [provider contract](../crates/host-provider/README.md). |
| Pinned prefix still prepares ignored inputs | **Implemented.** [Native binding](../crates/host-core/src/runtime_resources/external_agent.rs) checks the existing pinned agent context before building model-name strings and subagent text. Misses retain lazy rendering after capability activation. Existing Sessions stay pinned across Host reloads and refresh at manual/automatic compaction; structural Session updates still invalidate the prefix. No second cache. |
| Bridge synchronization before ACP process reuse | **Keep.** Existing synchronization also repairs externally modified plugin files before a Turn. Moving it to spawn changes that repair behavior, and there is no established contract that a live backend only reads these files at spawn. No unsupported lifecycle assumption is introduced. |
| `CompactionCandidate.request` | **Removed.** The candidate no longer retains an unused complete request. Temporary projection still validates the candidate, drives continuation fallback and estimates NoProgress. The Host prepares the next prompt after owner commit and prefix refresh. Removing this public Rust field is an API break, not a storage/wire change. |

At the audited revision, the ACP quota cache key was extended to isolate auth
methods, environments and usage homes. Host 0.23.0 removed the probe and cache
entirely; see the [release history](../CHANGELOG.md#0230---2026-12-17).

## Mechanisms deliberately retained

| Mechanism | Concrete consumer or changing boundary |
|---|---|
| Live workspace content hashes, path/handle checks and repeated pre-write capture | Files/symlinks can change between observation and replacement; prevent stale reads/writes from claiming success. |
| Host configuration fingerprint, workspace/query identity and ACP process fingerprint | Select publication, cursor scope or process reuse; these are identity/invalidation keys. Release checksums retain their distribution-integrity purpose. |
| Storage leases, FileStamp, confirmed-prefix reconciliation and atomic persistence | External mutation, canceled writers and interrupted writes affect confirmed state. |
| Usage ledger, ingestion positions and dirty generations | Aggregate queries, deleted/memory-session retention, deduplication and concurrent flush correctness. R05 removes no-op work around them. |
| Compactor revision/identity/cancellation/snapshot checks | Model work spans an asynchronous interval; configuration, active Turn and history can change before commit. |
| RPC early/late correlation and output overlap/UTF-8 checks | Notification/reply ordering, cancellation, reconnect baselines and independently received ranges. |
| Native MCP result versus AGY-visible text, and native Responses replay versus display parts | Different consumers; AGY-visible team tails must not pollute native tool history. |
| Tool parsing, permission/owner admission and process cleanup facts | Convert untrusted requests into authorized execution and distinguish cancellation from actual termination. |
| Tree index, prefix/team-tail state, command catalog and usage-attach buffer | History navigation, prompt semantics and asynchronous capability/listener arrival. |

## Compatibility and verification

The follow-up makes two public Rust API changes: storage saves no longer return
`ObjectSave`, and `CompactionCandidate` no longer exposes `request`. In-repository
callers are updated; external Rust consumers must adapt if they used those APIs.
This follow-up changes neither RPC/storage schemas nor dependencies and introduces
no validation framework, persistent index or additional cache.

The complete [workspace gate](../scripts/check.sh) passes: whitespace, formatting,
strict Clippy, all targets, doctests and strict rustdoc. Local Linux coverage is
1,305 unit/integration tests plus 7 doctests. Four existing performance measurements
and the authenticated live-AGY case remain explicitly ignored; mock-process ACP
tests do not establish live-account compatibility.

Focused regressions cover business-key preservation, target output/tool projection,
watermarks, usage no-op writes, malformed subscription cleanup, ACP ownership and
sink failures, quota identity, storage rejection, prefix refresh and compaction
projection. Cross-review checked producer/consumer paths and retained owner,
filesystem and asynchronous boundaries.

An unregistered 2,122-line `session/query/history_tests.rs` file used obsolete APIs
and did not participate in test execution. It is removed after moving its useful
repeated-input position/timestamp case into registered `query/saved_tests.rs`;
current registered tests already cover the other live/cold lifecycle contracts.
Its deletion is test cleanup and must not be counted as production simplification
or as removal of 2,122 lines of previously running coverage.
