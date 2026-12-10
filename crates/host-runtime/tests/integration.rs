#[allow(dead_code)]
mod support;

#[path = "suite/diagnostics_file_lease.rs"]
mod diagnostics_file_lease;
#[path = "suite/diagnostics_pipeline.rs"]
mod diagnostics_pipeline;
#[path = "suite/dto_contracts.rs"]
mod dto_contracts;
#[path = "suite/execution_contract.rs"]
mod execution_contract;
#[path = "suite/model_error_contract.rs"]
mod model_error_contract;
#[path = "suite/model_partial_contract.rs"]
mod model_partial_contract;
#[path = "suite/model_port_contract.rs"]
mod model_port_contract;
#[path = "suite/provider_replay.rs"]
mod provider_replay;
#[path = "suite/tool_batch_contract.rs"]
mod tool_batch_contract;
#[path = "suite/tool_policy_interaction_contract.rs"]
mod tool_policy_interaction_contract;
#[path = "suite/tool_set_contract.rs"]
mod tool_set_contract;
#[path = "suite/value_contracts.rs"]
mod value_contracts;
