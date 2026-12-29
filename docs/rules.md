# Engineering Rules

> - **Purpose**: Single authoritative source of engineering, architecture, protocol, error-handling, verification, and Git rules for `minicore-host`.
> - **Baseline**: `0.27.0` · **Updated**: `2026-12-29`
> - **Update when**: Any engineering principle, protocol boundary rule, error-design rule, verification gate, or cross-repo collaboration discipline changes. Keep normative backend semantics in [SPEC.md](../SPEC.md) and build/CI/release procedures in [docs/development.md](development.md).

Read this document before non-trivial implementation work. [AGENTS.md](../AGENTS.md) stays a concise navigation map with top-level red lines; this document consolidates the rules that previously lived across multiple files.

## Table of Contents

- [1. Shared engineering and design principles](#1-shared-engineering-and-design-principles)
- [2. Backend, protocol, and error rules](#2-backend-protocol-and-error-rules)
- [3. Verification, Git, and documentation discipline](#3-verification-git-and-documentation-discipline)

---

## 1. Shared engineering and design principles

1. **Benchmark mature products first — justify every divergence.**
   Before designing or constraining any external protocol, wire decoder, error taxonomy, or interaction pattern, check how official SDKs and battle-tested implementations (such as the official OpenAI SDK, `pi`, or the Anthropic SDK) solve it. Whenever MiniCore's design differs from mainstream consensus, explicitly ask *why everyone else designed it that way* and *why MiniCore genuinely needs a different boundary*. Keep a divergence only when the reason is real and documented; otherwise converge on the proven design instead of inventing arbitrary local checks or ineffective local fallbacks.
2. **Primitives over rigid policy — leave judgment to the Agent and prompts.**
   Programs and tools should provide clean, orthogonal, high-freedom primitives and honest factual observability, rather than hardcoding brittle behavioral micro-management or narrow mode splits. Leave contextual judgment calls (such as deciding whether a message that woke `wait` is a question requiring an immediate reply versus a routine progress update to ignore while continuing to wait, or how to coordinate subtasks) to the Agent guided by concise prompts and tool descriptions; reserve hard program enforcement strictly for real correctness, security/ownership, lifecycle, and UI invariants.
3. **Evidence first, design before code.**
   Diagnose runtime and protocol defects from real facts (structured logs, `diagnostic_id`, controlled captures) rather than guessing. Before changing protocol schemas, persistence formats, configuration rules, or ownership invariants, outline trade-offs and confirm key decisions first.
4. **Strict repository ownership and single source of truth.**
   Fix backend execution, protocol, storage, provider, and delegation defects in `minicore-host`; frontends must never fabricate Host state or add local workarounds. Use one path for one job: reuse shared primitives and remove superseded duplicate code rather than keeping parallel implementations. Leave unrelated sibling repositories untouched unless explicitly in scope.
5. **Protect valid persisted data without legacy shims.**
   Never corrupt or silently rewrite valid persisted Sessions, while avoiding legacy config aliases, deprecated wire variants, or dual-write migration layers — reject unsupported formats explicitly (see [SPEC.md](../SPEC.md) Rule 4).
6. **Require an actual consumer for every derived value and check.**
   Trace its producer, the production reader and the decision or observation that reader changes. A stored digest, counter, mirror, cache, index or validation pass needs a concrete purpose; a dedicated test or a hypothetical future consumer does not supply one. Include calculation frequency, data traversed, retained copies and invalidation cost in that judgment. Do not serialize or rebuild a full payload merely to decorate Debug output or populate a field that no operational path uses. Cheap existing metadata and bounded diagnostics remain useful.
7. **Keep the authoritative representation for each purpose.**
   Preserve protocol-native identities and opaque payloads when the provider requires them, and derive display/query views from their appropriate source. Do not reconstruct protocol data from normalized display text and then build a second mechanism to prove that reconstruction matches the original. Distinct representations may be justified by distinct consumers; state their authority and the memory/storage trade-off instead of maintaining two competing sources of truth. A cache or projection is not evidence independent of the source that produced it.
8. **Do only the work required by the requested result.**
   A single-object or bounded-range read should not assemble every sibling object and discard the rest. Derive watermarks and counts from existing lengths or facts without materializing bodies. Reuse an already parsed input rather than serializing and parsing it again. Borrow values for read-only validation and consume disposable owned values instead of cloning another complete intermediate. Prefer a direct traversal or projection over adding a cache, registry or revision mechanism solely to hide avoidable work; introduce an index only when its real consumer and invalidation rules justify it.
9. **Remove an unnecessary mechanism as a whole.**
   Replacing SHA-256 with another digest, text ranges or full-value comparison does not simplify a design that never needed a second consistency proof. Remove the obsolete fields, accumulation, reconstruction, comparisons, dedicated helpers, errors and implementation-only tests together. Preserve tests of actual wire output, persistence, permissions and lifecycle behavior. Report compatibility changes and resource trade-offs; fewer source lines alone do not establish a better design.

10. **Contain failure and control at the actual owner boundary.**
    A fault in one persisted object blocks that object's use, not every sibling. Reject the whole owner only when its shared storage, authorization or another required shared invariant cannot be established. Report the precise safe failure location; do not hide unknown ownership, invent success, or permit destructive decisions based on incomplete discovery. For cross-Session `agent` controls, cancel only the caller's own active delegation, never an unrelated Turn. Close only memory Sessions or persistent Sessions created by the caller. Pause and resume affect only the addressed Session.

### Case study: Responses replay

The former replay path hashed text and reasoning while streaming, saved those
digests and recomputed them from history before the next request. Removing the
hashes in [e468a74](https://github.com/zqcli/minicore-host/commit/e468a74e5defb3d690c51a5faebefd936a66fca5) left a replacement system of normalized byte ranges, display
text reconstruction and coverage checks. [bded8d9](https://github.com/zqcli/minicore-host/commit/bded8d964678c4a36d9714db3109ee9d3efa0d4c) removed that system and retained
native message items for protocol replay, with Runtime display parts kept for
their separate consumer. The change also removed an unused replay-size
serialization and repeated body hashing of immutable tool-edit snapshots.

The architectural diagnosis from that code evolution is that representation
differences created a local consistency problem, and local optimization changed
its implementation instead of questioning its purpose. Mechanism-focused tests
can then preserve unnecessary work without establishing a separate consumer.
The review question is what real boundary or consumer requires the work. These
rules are review reasoning, not a request for a new runtime validation framework.
See [the broader Host redundancy review](redundancy-review.md) for the follow-up
audit, including checks whose real consumers justify keeping them.

## 2. Backend, protocol, and error rules

1. **External protocol boundaries: tolerant on extensions, strict on execution safety.**
   Outbound provider adapters (HTTP / SSE / WSS) stay open-world on unknown non-error events, unknown fields, and harmless ecosystem differences (e.g., do not enforce redundant `sequence_number` ordering over ordered TCP streams, `deny_unknown_fields` on streaming deltas, or rigid non-essential framing rules that official SDKs and `pi` intentionally omit). Concentrate strict validation exclusively on real execution-safety boundaries: error frames always take precedence, retries are authorized only when `DeliveryState::NotStarted`, streams never succeed without a valid terminal completion event, and unfinished or invalid tool calls are never authorized for execution.
   Validate at the boundary where input becomes trusted, or where the relevant facts can actually change. Passing an already validated immutable value between internal functions does not create a new trust boundary. Public in-process constructors or mutable fields, persisted input, fresh permission/ownership decisions and changing filesystem contents can require independent checks; do not remove them merely because another path also calls `validate`. Distinguish content-integrity checks from identity keys, cache invalidation and publication checksums by following their consumers.
2. **Coarse action-oriented error codes and lossless upstream passthrough.**
   Classify errors by ownership boundary and caller action rather than inventing fine-grained codes or manual translations for every upstream network/API failure mode. Carry upstream failures under stable categories with credential-redacted original messages and structured metadata (`http_status`, `provider_type`, `provider_code`, `request_id`). Every observable fault must carry a `diagnostic_id` and be emitted to structured logs. Any change to `FaultKind`, `FaultDetails`, or `CallError` in `crates/host-protocol/src/fault.rs` must update [docs/error-codes.md](error-codes.md) in the same change (enforced by `crates/host-protocol/tests/suite/unknown_faults.rs`).
3. **Direct ownership, lock discipline, and crate boundaries.**
   Host directly owns Agents, SessionControllers and the cross-Session `CollaborationRegistry`; each Session has a versioned Agent binding. Never hold owner state locks across I/O or child calls. Accepted work must outlive a caller's wait. Keep `host-runtime` free of Host owner dependencies. Never emit fake success or perform implicit retries outside the Runtime retry boundary. Keep `.rs` modules cohesive and decomposed by responsibility (`<= 600` pure-production LOC per `.rs` file).
4. **Zero credential leakage.**
   Never place real credentials or secrets in source code, logs, RPC responses, diagnostics, fixtures, tests, or examples (use `"$ENV_VAR"` in examples). Strip known credential environment variables from child processes (built-in `bash`, process extensions, external agents) and block their reintroduction via explicit `env` overrides.
5. **Prompt layering by purpose: static configuration prefix vs append-only runtime tail.**
   - Keep Host instructions, independently optional Role and Agent instructions, the working directory, and applicable Session identity and catalogs in the native prefix. Never auto-read root `AGENTS.md`; Agents read rules for the actual project and task. AGY passes the directory separately via ACP.
   - After an applied `host.reload` or restart, new Sessions use current prompts. Preserve bound prefixes across reload; refresh Host instructions, inherited instructions and catalogs only after successful manual or automatic compaction. Preserve explicit Session overrides for Role and `instructions` independently across restart and compaction.
   - Project per-Turn delegation facts through `Input context` for native and ACP drivers. Append `<delegations>` and lifecycle events without rewriting history or the static `<session_context>`. Keep `agent` actions and arguments in [collaboration/tool/schema.rs](../crates/host-core/src/collaboration/tool/schema.rs).

## 3. Verification, Git, and documentation discipline

1. **Hard quality gates and real-owner tests.**
   Always pass `--locked` and preserve pinned dependency revisions. Every change must pass formatting, strict Clippy (`-D warnings`), workspace tests, doctests, and strict rustdoc (`RUSTDOCFLAGS="-D warnings"`) before handoff (see [docs/development.md](development.md) for exact commands). Production behavior tests use real `Host`, `AgentOwner`, `SessionController`, storage, and `host-runtime` primitives; only model/HTTP/resource boundaries may use explicitly named controllable doubles. Synchronize with gates and events, never `sleep`. Document any check that could not run and clean temporary remote `target/` artifacts.
   Tests must establish an observable contract or a concrete regression, not preserve a redundant implementation. When original bytes or values are already available, compare them directly instead of hashing them and testing the hash library again. Removing redundant work must retain coverage of the actual boundary; add or repeat checks only to resolve a concrete remaining risk or satisfy a required gate.
2. **Controlled Git and paired releases.**
   Develop on `dev` / topic branches; never commit, push, or tag unless explicitly requested. Run `git fetch` before pushing to confirm upstream has no newer commits. Commit subjects use `type(scope): summary` (English, lowercase, imperative, no trailing period, no co-author trailers); stage explicit paths and never force-push or commit build artifacts, temporary scripts, or credentials. For cross-repo changes, land and push `minicore-host` first, then pin the exact commit SHA in `minicore-tui`.
3. **Progressive-disclosure documentation hygiene.**
   Keep [AGENTS.md](../AGENTS.md) concise as the navigation map and red-line index, keep engineering rules consolidated here in `docs/rules.md` (do not duplicate rule paragraphs across docs), keep [SPEC.md](../SPEC.md) focused on normative backend semantics, and keep [docs/development.md](development.md) focused on build/test/CI/release operations. Give every doc a `Purpose` / `Baseline` / `Updated` / `Update when` header, refresh `Baseline` and `Updated` whenever a doc changes, omit version numbers from filenames, and update affected docs in the same logical change.
