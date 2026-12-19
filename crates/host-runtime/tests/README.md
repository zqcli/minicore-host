# Internal execution tests

> - **Purpose**: Contract test map for `minicore-host-runtime`.
> - **Baseline**: `0.26.2` · **Updated**: `2026-12-19`
> - **Update when**: Test modules in `tests/suite/` or unit contract coverage change.

The unit suite retains the original model-driver protocol, retry, cancellation,
deadline, panic, port-settlement, web-search assembly, bounded line framing
(`src/framing.rs`), text normalization, JSON nesting and tool-value coverage.
Tool arguments remain raw JSON until validation; completed calls release their
raw buffers and remain available in partial results. Test-only channels observe
direct driver calls without introducing a production runner task.

The single `tests/integration.rs` harness mounts 12 contract modules under `tests/suite/`:

| Module (`tests/suite/`) | Contract |
| --- | --- |
| `execution_contract.rs` | Native history formats, shared views, execution budgets, capability snapshots and `PromptHistory::{Runtime, Projected}` prompt projection (including owned message reuse) |
| `model_partial_contract.rs` | Direct model-call partials, raw invalid arguments, exact escaped controls and Unicode, request identity, usage without content, ambiguous usage, actual retry facts and observation isolation |
| `tool_batch_contract.rs` | Ordered tools, output emitter forwarding, ordinary failures, policy denial, approval and input, cancellation, deadline scopes and accepted-answer retention |
| `model_port_contract.rs` | Provider-facing request, response and context contract |
| `model_error_contract.rs` | Delivery state and retry-hint construction |
| `tool_policy_interaction_contract.rs` | Policy and interaction values and answer validation |
| `tool_set_contract.rs` | Frozen tool registration, schemas and implementations |
| `dto_contracts.rs` | Model/tool wire values, shared `Arc<Value>` arguments, normalization and unrestricted payloads |
| `value_contracts.rs` | Text and JSON validation without application capacity quotas |
| `provider_replay.rs` | Opaque replay, nesting safety and native wire compatibility |
| `diagnostics_pipeline.rs` | Structured JSONL diagnostic pipeline, filtering, redaction and thread isolation |
| `diagnostics_file_lease.rs` | Cross-process file lease exclusivity and timeout retention |

Standalone loop controls, reports, watches, callback handoffs and mutable-config
contracts were removed with those interfaces. The corresponding Session execution,
input boundaries, history saving, interaction ownership and finalization are
verified in `host-core` and the existing Host integration targets.

Run `cargo test -p minicore-host-runtime --all-targets --locked` and
`cargo test -p minicore-host-runtime --doc --locked` from the workspace root.
Run a single suite module with `cargo test -p minicore-host-runtime --test integration --locked <module_name>`.
All adapters in this suite are test doubles; provider HTTP coverage belongs to
`host-provider` and the Host integration targets.
