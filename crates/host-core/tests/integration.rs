mod owner_diagnostics;
mod support;

#[path = "suite/collaboration_v2.rs"]
mod collaboration_v2;
#[path = "suite/compaction_engine.rs"]
mod compaction_engine;
#[path = "suite/compaction_http.rs"]
mod compaction_http;
#[path = "suite/config_directories.rs"]
mod config_directories;
#[path = "suite/config_outbound_headers.rs"]
mod config_outbound_headers;
#[path = "suite/configuration_directory.rs"]
mod configuration_directory;
#[path = "suite/credential_environment.rs"]
mod credential_environment;
#[path = "suite/delegation_owners.rs"]
mod delegation_owners;
#[path = "suite/deletion.rs"]
mod deletion;
#[path = "suite/deletion_fences.rs"]
mod deletion_fences;
#[path = "suite/discovery.rs"]
mod discovery;
#[path = "suite/entity_retirement.rs"]
mod entity_retirement;
#[path = "suite/extension_golden.rs"]
mod extension_golden;
#[path = "suite/extension_tools.rs"]
mod extension_tools;
#[path = "suite/history_continuation.rs"]
mod history_continuation;
#[path = "suite/host_shutdown.rs"]
mod host_shutdown;
#[path = "suite/http_host.rs"]
mod http_host;
#[path = "suite/lifecycle_hooks.rs"]
mod lifecycle_hooks;
#[path = "suite/local_tools_file_permissions.rs"]
mod local_tools_file_permissions;
#[path = "suite/local_tools_files.rs"]
mod local_tools_files;
#[path = "suite/local_tools_http_runtime.rs"]
mod local_tools_http_runtime;
#[path = "suite/local_tools_patch.rs"]
mod local_tools_patch;
#[path = "suite/local_tools_process.rs"]
mod local_tools_process;
#[path = "suite/local_tools_runtime_boundary.rs"]
mod local_tools_runtime_boundary;
#[path = "suite/native_configuration_reads.rs"]
mod native_configuration_reads;
#[path = "suite/persistent_owners.rs"]
mod persistent_owners;
#[path = "suite/process_control.rs"]
mod process_control;
#[path = "suite/process_driver_strict.rs"]
mod process_driver_strict;
#[path = "suite/prompt_history.rs"]
mod prompt_history;
#[path = "suite/resource_resume.rs"]
mod resource_resume;
#[path = "suite/resources_input_provenance.rs"]
mod resources_input_provenance;
#[path = "suite/resources_local_tools.rs"]
mod resources_local_tools;
#[path = "suite/resources_responses.rs"]
mod resources_responses;
#[path = "suite/resources_tool_approval.rs"]
mod resources_tool_approval;
#[path = "suite/runtime_owners.rs"]
mod runtime_owners;
#[path = "suite/saved_turn_results.rs"]
mod saved_turn_results;
#[path = "suite/scoped_observation.rs"]
mod scoped_observation;
#[path = "suite/session_context.rs"]
mod session_context;
#[path = "suite/session_fork.rs"]
mod session_fork;
#[path = "suite/storage.rs"]
mod storage;
#[path = "suite/tool_cleanup.rs"]
mod tool_cleanup;
#[path = "suite/tools_agent_inspect.rs"]
mod tools_agent_inspect;
#[path = "suite/tools_contracts.rs"]
mod tools_contracts;
#[path = "suite/tools_delegation_acceptance_fences.rs"]
mod tools_delegation_acceptance_fences;
#[path = "suite/tools_host_integration.rs"]
mod tools_host_integration;
#[path = "suite/tools_inspect_history_paging.rs"]
mod tools_inspect_history_paging;
#[path = "suite/tools_inspect_recovery.rs"]
mod tools_inspect_recovery;
#[path = "suite/workspace_edit_journal.rs"]
mod workspace_edit_journal;
#[path = "suite/workspace_filesystem.rs"]
mod workspace_filesystem;
#[path = "suite/workspace_git_changes.rs"]
mod workspace_git_changes;
