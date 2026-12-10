# Engineering Rules

> - **Purpose**: Single authoritative source of engineering, architecture, protocol, error-handling, verification, and Git rules for `minicore-host`.
> - **Baseline**: `0.17.0` · **Updated**: `2026-12-10`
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

## 2. Backend, protocol, and error rules

1. **External protocol boundaries: tolerant on extensions, strict on execution safety.**
   Outbound provider adapters (HTTP / SSE / WSS) stay open-world on unknown non-error events, unknown fields, and harmless ecosystem differences (e.g., do not enforce redundant `sequence_number` ordering over ordered TCP streams, `deny_unknown_fields` on streaming deltas, or rigid non-essential framing rules that official SDKs and `pi` intentionally omit). Concentrate strict validation exclusively on real execution-safety boundaries: error frames always take precedence, retries are authorized only when `DeliveryState::NotStarted`, streams never succeed without a valid terminal completion event, and unfinished or invalid tool calls are never authorized for execution.
2. **Coarse action-oriented error codes and lossless upstream passthrough.**
   Classify errors by ownership boundary and caller action rather than inventing fine-grained codes or manual translations for every upstream network/API failure mode. Carry upstream failures under stable categories with credential-redacted original messages and structured metadata (`http_status`, `provider_type`, `provider_code`, `request_id`). Every observable fault must carry a `diagnostic_id` and be emitted to structured logs. Any change to `FaultKind`, `FaultDetails`, or `CallError` in `crates/host-protocol/src/fault.rs` must update [docs/error-codes.md](error-codes.md) in the same change (enforced by `crates/host-protocol/tests/suite/unknown_faults.rs`).
3. **Direct ownership, lock discipline, and crate boundaries.**
   Keep direct ownership (`Host -> Agent -> SessionController`); never hold owner state locks across I/O or child calls. Accepted work must outlive a caller's wait. Keep `host-runtime` free of Host owner dependencies. Never emit fake success or perform implicit retries outside the Runtime retry boundary. Keep `.rs` modules cohesive and decomposed by responsibility (`<= 600` pure-production LOC per `.rs` file).
4. **Zero credential leakage.**
   Never place real credentials or secrets in source code, logs, RPC responses, diagnostics, fixtures, tests, or examples (use `"$ENV_VAR"` in examples).
5. **Prompt layering by purpose: static configuration prefix vs append-only runtime tail.**
   Classify prompt context strictly by purpose rather than fear of future edits:
   - **Configuration information belongs in the static prompt prefix** (`host`, `role`, `agent`, `available_agents`, `available_models`, `workspace`, `AGENTS.md`, and fixed session identity). Do not move configuration out of the prefix merely because it can be edited later.
   - **MiniCore configuration update model**: configuration edits generally do not take effect inside already-running sessions; brand-new sessions pick up changes immediately on explicit `host.reload` or process restart. Existing sessions keep their bound static prompt prefix pinned in memory across `host.reload` so Prefix KV Cache stays intact, and refresh to the latest Host/Agent/workspace/catalog prefix on their next compaction boundary (automatic compaction or manual `/compact`), unless an explicit `session.update` overrides a session field directly.
   - **High-frequency, configuration-independent runtime state belongs in the append-only tail** (such as live delegated team member states and runtime collaboration/lifecycle events). Keep such runtime state out of the static prefix, append new updates only at the end of the current request/history, and never mutate previously emitted history entries so earlier prompt prefixes stay byte-for-byte cacheable.

## 3. Verification, Git, and documentation discipline

1. **Hard quality gates and real-owner tests.**
   Always pass `--locked` and preserve pinned dependency revisions. Every change must pass formatting, strict Clippy (`-D warnings`), workspace tests, doctests, and strict rustdoc (`RUSTDOCFLAGS="-D warnings"`) before handoff (see [docs/development.md](development.md) for exact commands). Production behavior tests use real `Host`, `AgentOwner`, `SessionController`, storage, and `host-runtime` primitives; only model/HTTP/resource boundaries may use explicitly named controllable doubles. Synchronize with gates and events, never `sleep`. Document any check that could not run and clean temporary remote `target/` artifacts.
2. **Controlled Git and paired releases.**
   Develop on `dev` / topic branches; never commit, push, or tag unless explicitly requested. Run `git fetch` before pushing to confirm upstream has no newer commits. Commit subjects use `type(scope): summary` (English, lowercase, imperative, no trailing period, no co-author trailers); stage explicit paths and never force-push or commit build artifacts, temporary scripts, or credentials. For cross-repo changes, land and push `minicore-host` first, then pin the exact commit SHA in `minicore-tui`.
3. **Progressive-disclosure documentation hygiene.**
   Keep [AGENTS.md](../AGENTS.md) concise as the navigation map and red-line index, keep engineering rules consolidated here in `docs/rules.md` (do not duplicate rule paragraphs across docs), keep [SPEC.md](../SPEC.md) focused on normative backend semantics, and keep [docs/development.md](development.md) focused on build/test/CI/release operations. Give every doc a `Purpose` / `Baseline` / `Updated` / `Update when` header, refresh `Baseline` and `Updated` whenever a doc changes, omit version numbers from filenames, and update affected docs in the same logical change.
