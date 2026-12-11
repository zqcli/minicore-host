# Host Redundancy Review

> - **Purpose**: Record the evidence, scope and smallest follow-up changes from the audit prompted by redundant Responses replay integrity machinery.
> - **Baseline**: `0.17.0`, audited commit [`bded8d9`](https://github.com/zqcli/minicore-host/commit/bded8d964678c4a36d9714db3109ee9d3efa0d4c) · **Updated**: `2026-12-11`
> - **Update when**: A finding is implemented, disproved or changes with its relevant contract. Keep reusable engineering rules in [rules.md](rules.md), not in this report.

## Scope and status

This is a source audit of all five Host workspace crates. Six specialist reviews
covered Runtime/provider; storage/usage/workspace; owners/team/queries;
RPC/protocol; ACP/resources/configuration; and tools/compaction. Findings were
deduplicated and their producer-to-consumer paths checked. Tests named below are
existing behavior coverage or proposed regression checks for a future fix; their
existence does not mean the redundant implementation has been changed.

**This change adds rules and an audit record. It does not implement the production
changes below.** The earlier replay simplification is already in `bded8d9`.
The cost descriptions identify source-level traversals, allocations or I/O;
they are not measured speedups or claims about compiler optimization.

The audit extends beyond SHA-256 to derived fields without readers, repeated
normalization/decoding, oversized intermediate projections, no-op persistence,
and obsolete defense layers. A repeated check is not automatically redundant:
an external input, public mutable value, asynchronous gap or changing filesystem
can make it necessary again.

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

The lesson from the code evolution is to ask who needs a derived value and what
decision changes before optimizing how to compute it. Tests of a digest, range
bookkeeping or echo receipt cannot themselves establish a production purpose.
This diagnosis concerns the architecture, not the original authors' intentions.
The durable rules are [Shared principles 6–9](rules.md#1-shared-engineering-and-design-principles)
and the boundary/testing additions in sections 2 and 3.

## Confirmed findings and smallest follow-ups

Priority is relative within this audit: **P1** is observable data loss; **P2** is
avoidable work on normal execution/query/startup paths; **P3** is low-frequency,
small-object or diagnostic cleanup. These are implementation candidates, not
instructions to remove all similar-looking checks in bulk.

### R01 · P1 · Recursive replay removal can delete tool business data

In [team/history.rs](../crates/host-core/src/team/history.rs),
`compact_history_items` receives public `HistoryRecordData`, serializes it, then
`strip_replay_and_cap_strings` recursively removes every `provider_replay` key.
The public response/partial DTOs have already excluded the actual internal replay
field. A remaining key can instead be ordinary nested tool arguments or output.
The extra defense therefore has no internal replay to remove and can alter
legitimate data shown by `agent inspect` history.

Delete only the recursive key removal and rename the string-capping helper.
Keep its actual byte budget, UTF-8 truncation and pagination semantics. Existing
team history order/budget tests remain relevant; add a regression that preserves
a nested business key with this name. Budget serialization has a real consumer
and is not covered by this deletion.

### R02 · P2 · Small reads and watermarks reconstruct an entire Turn

[query/output.rs](../crates/host-core/src/session/query/output.rs) calls
`reconstruct_turn_models(...).remove(index)` for one response/channel/range and
`reconstruct_turn_tools(...).remove(id)` for one tool. In
[live_output/baseline.rs](../crates/host-core/src/session/live_output/baseline.rs),
completed-Turn baselines reconstruct model bodies only to read their lengths,
and full tool data only to emit states. [team_slot.rs](../crates/host-core/src/session/team_slot.rs)
also reconstructs all tools for a single completed-tool update. Normal completion
evicts the live model/tool maps, so this is an ordinary retained-history path.

Select the requested response/channel or tool directly. Compute watermarks from
part lengths and tool states without materializing unrelated bodies/arguments.
Start with a simple target-only projection; no new cache or persistent index is
needed. This also reduces work performed under the Session owner lock.
Preserve last-record-wins behavior, partial/complete response indices, empty
channels, opaque reasoning, UTF-8 range rules and delegation facts. Existing
query tests cover empty/tool-only responses and queryability after save failure;
targeted output-watermark and tool-selection coverage is needed when implementing.

### R03 · P2 · A first-item consumer receives a cloned history

[BoundPrompt::prepare](../crates/host-core/src/runtime_resources/prompt.rs)
unconditionally collects cloned `HistoryItem`s before preparing every Step.
Its sole reader is the optional team-tail projection, whose
[project_with_anchors](../crates/host-core/src/runtime_resources/team_tail.rs)
only reads `history.first()`. With no team tail the entire copy is unused; with
a tail all but the first item is unused.

Keep the `Copy` history view and pass its first borrowed item. This removes the
whole-record/parts traversal and container copies. Most text, arguments and
replay payloads are shared by `Arc`, so this is not a deep copy of every payload.
Keep the head marker, anchors and provenance indices: they govern compaction
resets and append-only prompt placement. Existing team-tail and real-Host prefix
refresh/input-provenance tests constrain those semantics.

### R04 · P2 · Truncated command results clone the discarded full streams

[CommandResult::for_model / for_model_spilled](../crates/host-core/src/local_tools/records.rs)
construct new stdout/stderr projections, then use `..self.clone()` for the other
fields. That derived clone includes the original `String`/`Vec<u8>` streams,
which are immediately discarded. The spilled variant is used for normal bash
exit and timeout results in [command.rs](../crates/host-core/src/local_tools/command.rs).

Construct the result from scalar fields, projected streams and a clone of
`cleanup_errors` only. Keep the public borrowed interface. Preserve complete
owner output, model head/tail limits, exact non-UTF-8 bytes, spill files and real
process/cleanup facts. Existing large-output, nonzero-exit, timeout and spill
tests cover the observable behavior; no clone-count test framework is needed.

### R05 · P2 · Usage startup repeats a scan and marks unchanged data dirty

In [host/usage.rs](../crates/host-core/src/host/usage.rs), a missing index makes
`ensure_usage_ready_owned` scan cold histories to bootstrap. The startup caller
then unconditionally scans them again. Cold reads do not populate a shared
history cache, so this repeats disk reading and decoding before record-position
deduplication discards already ingested entries.

Separately, [UsageLedger::record_records](../crates/host-core/src/usage/tracker.rs)
unconditionally calls `mark_dirty`, even when labels and ingested positions are
unchanged. Opening an already up-to-date index can therefore schedule another
whole-index write/sync despite adding no facts.

Return a local indication that bootstrap already performed startup catch-up;
skip only that duplicate scan. Mark dirty only for a new entry, changed labels
or an advanced ingestion position. Keep the normal catch-up for an existing
stale index, `dirty_generation`, writer ownership and flush barriers. Do not use
activity timestamps as a substitute for confirmed-history positions. Existing
missing-index/restart/deletion and overlapping-ingestion tests are relevant;
extend the no-op case to check the absence of a newly dirty snapshot.

### R06 · P2 · Subscription correlation decodes the full baseline for an ID

[Pending::receive](../crates/host/src/rpc/client.rs) clones a reply `Value` and
decodes `SubscribeResult<StateEvent>` only to obtain `subscription_id`. The
generic `call` then decodes that same complete result again for the caller.

The receiver should extract and validate only the ID; the final consumer should
decode the full baseline once. Keep early notifications, completed setup
correlation, late replies after timeout, resync termination and unsubscribe on
cancellation. After ID-only registration, a failure to decode the remaining
baseline must trigger `PendingCall` cleanup and unsubscribe the identified
server subscription. Existing observation ordering/correlation tests cover the
races; add this malformed-baseline cleanup
case when implementing. Do not replace these correlation states with a new cache.

### R07 · P2 · TurnResult creates and then recopies disposable DTOs

[retained_result_snapshot](../crates/host-core/src/session/query/mod.rs) and
[turn_result_snapshot / project_records](../crates/host-core/src/session/transcript/saved.rs)
first project native records into an owned `Vec<HistoryRecordData>`, then borrow
that temporary vector and clone its item/partial/delegation contents again.
The intermediate rows have no other consumer.

Let the final projection consume an iterator of owned rows and move their fields.
Preserve the native-to-public projection, Turn filtering, recorded usage, tree
positions and retained/saved result equivalence. The accepted-history-after-save-
failure and native-position/input-time tests provide actual contract coverage.

### R08 · P2 · Owned ACP JSON is copied at each forwarding layer

[dispatch_frame](../crates/host-core/src/acp/protocol/transport.rs) owns its `msg`
but clones `result`, or clones `params` and then `update`; the buffered-usage
branch clones the update once more. Ordinary streaming updates therefore copy
the same JSON subtree at multiple levels before dropping their original owner.

Consume those fields with `take`/`remove`, then move the update to its selected
consumer. Keep error precedence, async permissions, command discovery, usage
buffering before listener attachment and the original update content. Existing
command-catalog and real ACP/MCP tests are useful but do not directly cover every
dispatch branch; any added tests should target those behaviors.

The same ownership rule applies to two smaller sites: borrow `params` in
[MCP handle_tool_call](../crates/host-core/src/acp/mcp/tools.rs) before copying only
the fields needed by the execution task, and consume the locally created map in
[wrap_session_context](../crates/host-core/src/runtime_resources/prompt.rs).
Neither needs another transport abstraction or JSON cache.

### R09 · P2 · Submitting ACP waves copies and retains staging payloads

[commit_wave_assistant](../crates/host-core/src/acp/projector.rs) marks a wave
submitted using `assistant_committed`, then clones reasoning and tool arguments
and copies text into the formal history. Original arguments remain in the tracked-tool map until the end
of the Turn, although later settlement only needs its lifecycle fields.

The proposed simplification moves staging content into the history with
`mem::take` and mutable tool lookup; retain IDs, settlement state and the tracking
records. This avoids argument-tree copies and retained staging buffers, not every String-to-Arc
conversion. Preserve assistant-before-tool-result ordering, earlier-wave cleanup,
final usage and commit-failure handling. The flag is set before the sink call,
so it is not proof of durable acceptance. Verify both rejection before acceptance
and acceptance followed by a flush failure before applying the ownership change;
the existing recording sink always succeeds. Existing pre-steer/multi-wave and
earlier-wave cancellation tests are the starting point, not coverage of those
failure cases.

### R10 · P2 · One storage operation reopens the same owner metadata chain

[SessionStore::open_journal](../crates/host-core/src/storage/objects.rs) and
[read_history](../crates/host-core/src/storage/journal/read.rs) call `load` and
then independently obtain the directory again. Both routes traverse Host/Agent
ownership metadata; the first also opens the history for existence before the
actual reader/writer opens it. The immediate repeat performs disk reads and
strict decoding of the same ancestor records.

Within one operation, obtain a validated directory handle once and use a private
load-from-that-directory path. Preserve checks on the actual handle and file
identity when opening it. This is a scoped reuse proposal, not permission to
cache trusted directories indefinitely. Ownership mismatches, path replacement,
lease/FileStamp checks, atomic writes and unknown external mutations remain real
boundaries. Storage owner-listing, lease, concurrent-save and mutation-rejection
tests must still pass.

### R11 · P3 · The private configuration helper repeats a public check

[HostResourceBuilder](../crates/host-core/src/runtime_resources/builder.rs) passes
the same unmodified configuration through `prepare`, `prepare_with_sources`, and
[PreparedHostConfiguration::new](../crates/host-core/src/configuration.rs);
each calls `HostConfig::validate`. This is startup/reload work, not per-Step work.

Keep the check in `prepare`; move the private helper's check into
`prepare_with_credentials`. Retain the independent check in the public
`PreparedHostConfiguration::new`. This reduces the ordinary `prepare` chain from
three passes to two without adding a validated/unchecked wrapper system. Credential,
resource and tool-declaration checks address different facts and stay.

### R12 · P3 · Configuration helpers copy values used only temporarily

[SessionConfig::from_agent](../crates/host-protocol/src/config/patch.rs) constructs
an owned configuration and calls borrowed `apply_patch`, which immediately clones
the entire temporary. A private consuming patch helper lets `from_agent` reuse
its owned value while public `apply_patch` keeps its independent-snapshot
semantics. Preserve candidate validation and the original-on-failure contract.

In [AgentCreate::validate](../crates/host-protocol/src/message.rs), borrow the
optional default-session options instead of cloning them for read-only access.
In [AgentConfigurationResult::validate](../crates/host-protocol/src/reload.rs),
validate the borrowed key instead of constructing a temporary DTO containing its
copy. These are local ownership changes, not a generic validation framework.

### R13 · P3 · Owning constructors are used as throwaway validators

`TryFrom<String>` for [ToolCallId](../crates/host-protocol/src/id.rs) and
[ModelRef](../crates/host-protocol/src/config/mod.rs) call `Self::new(&value)?`,
discard the newly allocated `Box<str>`, then consume the original string.
Use one private borrowed validator from both constructors. Preserve the exact
grammar. The redundant allocation is the discarded box; `into_boxed_str` can
reuse the existing string allocation, so do not claim two fresh allocations in
every case.

### R14 · P2/P3 · Known internal decoding paths repeat work

- [Responses events](../crates/host-provider/src/responses/events.rs): after typed
  event decoding fails, the fallback parses a `Value`, then
  [extract_upstream_error](../crates/host-provider/src/error/extract.rs) reparses
  the same bytes. Reuse a Value-based error extractor while retaining the raw
  HTTP/plaintext entry. This affects fallback/error/extension handling, not every
  ordinary token. Preserve top-level error precedence, request IDs, output facts
  and secret redaction.
- [AssistantPart / ModelMessage deserialization](../crates/host-runtime/src/model/message.rs):
  a text part is normalized then immediately rescanned; the replay message branch
  normalizes its already decoded parts again. Remove only these proven local
  duplicate passes. Keep final emptiness/tool-order validation and public API
  checks for independently constructed values.
- [Chat stream tool headers](../crates/host-provider/src/stream/mod.rs): the fixed
  tool ID is reconstructed on start, argument deltas and end, while duplicate
  IDs are scanned across all tools on every delta. Keep the validated ID in the
  existing started state and check duplicates when a header changes. Preserve
  fragmented headers, mutation rejection, ordering and non-executable partial
  calls. Do not add parallel cached state beside the existing state machine.

### R15 · P3 · Echo receipts and unused wrappers have no production reader

[ObjectSave](../crates/host-core/src/storage/objects.rs) returns the input record's
`config_revision`. In-repository production callers only need success; tests
compare the echo to the input. Return `Result<()>` and remove the receipt and
echo-only assertions, keeping actual persistence/read-back tests. This changes
the public Rust API, so record that explicitly; it does not change disk or wire
formats. External consumers cannot be inferred from an in-repository search.

The `#[allow(dead_code)]` `from_slice`/`from_str` wrappers in
[strict_json.rs](../crates/host-core/src/storage/strict_json.rs) have no callers
outside this unused wrapper pair. Remove them without replacing them. This does
not imply that the used strict decoder or its preservation contract is redundant.

### R16 · P3 · Debug formatting serializes an entire schema to count bytes

[ToolSpec::fmt](../crates/host-runtime/src/tools/tool.rs) uses
[json_bytes](../crates/host-runtime/src/value.rs) to traverse and serialize the
complete tool schema into a counting writer. Its only consumer is `schema_bytes`
in Debug output. Remove that decorative measurement and its now-private orphan
helper; keep name, cheap lengths/key counts and redaction coverage. This runs
when Debug is formatted, not on every model request.

## Candidates that require a contract or lifecycle decision

| Candidate | Why the extra work exists | Decision needed before simplifying |
|---|---|---|
| Storage `strict_json::decode`: decode, re-encode, recursively compare | Rejects unsupported nested fields and normalization/data loss; several nested Runtime types do not enforce the same policy alone | Decide whether native codecs will enforce that policy directly, preserve extensions, or intentionally relax rejection. Removing `preserve` alone changes accepted stored input. Keep duplicate-field/exact-number/corruption tests relevant to the chosen policy. |
| Recursive public DTO and broad history validation | Public mutable fields and in-process callers can bypass deserialization or change values | Do not remove public full validation merely because wire decoding already checked children. Small repeated checks rarely justify new local/full or trusted/unchecked frameworks. |
| Chat `ProviderReplay` finish/usage metadata | Next Chat request does not send these fields, but raw diagnostics/partial facts are retained by the current contract | Decide whether those facts need persistence. If unnecessary, remove the complete wrapper path; if needed, document the diagnostic consumer accurately. |
| Pinned prompt prefix hit still prepares catalog inputs | A Turn builds model strings/subagent text that a pinned context may ignore | Move construction to the existing miss path only if binding-time configuration, capability activation, reload and compaction refresh semantics stay intact. No second cache. |
| Bridge plugin synchronization before deciding to reuse ACP process | Repeated mkdir/read/compare may also restore externally modified plugin files | Establish when the live backend reads the files and the intended repair policy before restricting synchronization to spawn. |
| `CompactionCandidate.request` retention | Host does not send that stored request directly, but its construction drives continuation removal/NoProgress and the type is a public API | Separate retaining the field from computing the valid candidate. Preserve post-commit prefix refresh and the public API decision. |

An adjacent correctness issue surfaced in [ACP quota caching](../crates/host-core/src/acp/quota.rs):
the key uses profile/directory/command while probing also depends on auth method
and explicit environment. Different configurations can share a cached result.
The cache is useful because it skips a subprocess; review its identity inputs
separately instead of removing it as redundancy.

## Mechanisms deliberately retained

| Mechanism | Concrete consumer or changing boundary |
|---|---|
| Live workspace content hashes, path/handle checks and repeated pre-write capture | Files/symlinks can change between observation and replacement; prevent stale reads/writes from claiming success. |
| Host configuration fingerprint, workspace/query identity and ACP process fingerprint | Select publication, cursor scope or process reuse; these are identity/invalidation keys rather than replay self-proof. Release artifact checksums also retain their distribution-integrity purpose. |
| Storage leases, FileStamp, confirmed-prefix reconciliation and atomic persistence | External mutation, canceled writers and interrupted writes change what can safely be accepted as confirmed state. |
| Usage ledger, ingestion positions and dirty generations | Actual aggregate queries, deleted/memory-session retention, deduplication and concurrent-flush correctness. R05 targets no-op work around them. |
| Compactor revision/identity/cancellation/snapshot checks | Model work spans an asynchronous interval; configuration, active Turn and history can change before commit. |
| RPC early/late subscription correlation and output overlap/UTF-8 checks | Real notification/reply ordering, cancellation, reconnect baseline and independently received output ranges. |
| Native MCP result versus AGY-visible text, and native Responses replay versus display parts | Different consumers and content contracts; AGY text can include a team tail that must not pollute native tool history. |
| Tool argument parsing, permission/owner admission and process cleanup facts | Convert untrusted tool requests into authorized execution and distinguish request cancellation from actual process/pipe termination. |
| Tree index, prefix/team-tail state, command catalog and usage-attach buffer | Bounded history navigation, prompt-prefix semantics and real asynchronous capability/listener arrival. |

## Suggested implementation order

1. Fix R01 with a business-key preservation regression.
2. Remove the direct normal-path waste in R02–R09, grouping changes by owner or
   transport so existing behavior tests stay focused. Use selection, borrowing,
   moving and change detection rather than new caches or validation layers.
3. Handle R10 with filesystem-boundary review; make R11–R16 small independent
   cleanups and call out the ObjectSave public API change.
4. Resolve the contract candidates independently. The source audit does not
   establish that every check in the repository is unnecessary or that any
   particular percentage of runtime will be saved.
