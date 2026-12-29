//! Unified `minicore-host` integration test suite.

#[path = "support/app.rs"]
mod app_support;
#[path = "support/app_tool.rs"]
mod app_tool_support;
#[path = "support/mod.rs"]
mod common;
#[path = "support/compaction.rs"]
mod compaction_common;
#[path = "support/diagnostic.rs"]
mod diagnostic_support;
#[path = "support/observation.rs"]
mod observation_common;
#[path = "support/os_pipe.rs"]
mod os_pipe;
#[path = "support/reload.rs"]
mod reload_common;
#[path = "support/workspace.rs"]
mod workspace_common;
#[path = "support/wss.rs"]
mod wss_common;

// Required top-level `process` module name by `scripts/windows-user-tests.ps1`.
#[path = "suite/process.rs"]
mod process;

#[path = "suite/adapters.rs"]
mod adapters;
#[path = "suite/app_diagnostic_health.rs"]
mod app_diagnostic_health;
#[path = "suite/app_log_readiness.rs"]
mod app_log_readiness;
#[path = "suite/app_tool_approval.rs"]
mod app_tool_approval;
#[path = "suite/automation_extension.rs"]
mod automation_extension;
#[path = "suite/collaboration_sdk.rs"]
mod collaboration_sdk;
#[path = "suite/compaction.rs"]
mod compaction;
#[path = "suite/credential_environment.rs"]
mod credential_environment;
#[path = "suite/deletion.rs"]
mod deletion;
#[path = "suite/diagnostic_agent_stop.rs"]
mod diagnostic_agent_stop;
#[path = "suite/diagnostic_business_flows.rs"]
mod diagnostic_business_flows;
#[path = "suite/diagnostic_calls.rs"]
mod diagnostic_calls;
#[path = "suite/diagnostic_cleanup.rs"]
mod diagnostic_cleanup;
#[path = "suite/diagnostic_close_bridge.rs"]
mod diagnostic_close_bridge;
#[path = "suite/diagnostic_compaction.rs"]
mod diagnostic_compaction;
#[path = "suite/diagnostic_controls.rs"]
mod diagnostic_controls;
#[path = "suite/diagnostic_force.rs"]
mod diagnostic_force;
#[path = "suite/diagnostic_handoff.rs"]
mod diagnostic_handoff;
#[path = "suite/diagnostic_health.rs"]
mod diagnostic_health;
#[path = "suite/diagnostic_initialize.rs"]
mod diagnostic_initialize;
#[path = "suite/diagnostic_metadata_operations.rs"]
mod diagnostic_metadata_operations;
#[path = "suite/diagnostic_model.rs"]
mod diagnostic_model;
#[path = "suite/diagnostic_preparation.rs"]
mod diagnostic_preparation;
#[path = "suite/diagnostic_storage.rs"]
mod diagnostic_storage;
#[path = "suite/diagnostic_terminal_failures.rs"]
mod diagnostic_terminal_failures;
#[path = "suite/diagnostic_tools.rs"]
mod diagnostic_tools;
#[path = "suite/directory_picker.rs"]
mod directory_picker;
#[path = "suite/discovery.rs"]
mod discovery;
#[path = "suite/extension_golden.rs"]
mod extension_golden;
#[path = "suite/history_partials.rs"]
mod history_partials;
#[path = "suite/interaction_answers.rs"]
mod interaction_answers;
#[path = "suite/observation_order.rs"]
mod observation_order;
#[path = "suite/observation_shutdown.rs"]
mod observation_shutdown;
#[path = "suite/observation_tools.rs"]
mod observation_tools;
#[path = "suite/observations.rs"]
mod observations;
#[path = "suite/ordinary_tools.rs"]
mod ordinary_tools;
#[path = "suite/public_controls.rs"]
mod public_controls;
#[path = "suite/query_contracts.rs"]
mod query_contracts;
#[path = "suite/query_recovery.rs"]
mod query_recovery;
#[path = "suite/reload.rs"]
mod reload;
#[path = "suite/resource_queries.rs"]
mod resource_queries;
#[path = "suite/saved_result_contract.rs"]
mod saved_result_contract;
#[path = "suite/session_context.rs"]
mod session_context;
#[path = "suite/session_tree.rs"]
mod session_tree;
#[path = "suite/tool_identity.rs"]
mod tool_identity;
#[path = "suite/usage_parity.rs"]
mod usage_parity;
#[path = "suite/wait_budget.rs"]
mod wait_budget;
#[path = "suite/workspace.rs"]
mod workspace;
#[path = "suite/ws_local.rs"]
mod ws_local;
#[path = "suite/wss.rs"]
mod wss;
