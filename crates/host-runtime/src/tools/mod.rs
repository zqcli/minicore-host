mod batch;
mod policy;
mod set;
mod tool;
mod types;

pub use policy::{
    ApprovalDecision, ApprovalRequest, ApprovalRisk, PendingInteraction, ToolDecision, ToolPolicy,
    ToolPolicyError, ToolPolicyRequest,
};
pub(crate) use set::EnabledTool;
pub use set::{ToolSet, ToolSetBuilder, ToolSetError};
pub use tool::{
    BoundToolOutputSink, Tool, ToolContext, ToolExecutionOutcome, ToolFuture, ToolInvocation,
    ToolOutput, ToolOutputEmitter, ToolSpec,
};
pub use types::{
    MAX_TOOL_ERROR_DETAIL_BYTES, ToolError, ToolErrorKind, ToolName, ToolNameError,
    ToolResultOutcome, ToolValueError,
};

pub use batch::{
    ToolBatchContext, ToolBatchEvent, ToolBatchHost, ToolBatchReport, ToolBatchStop,
    ToolCallReport, ToolDecisionSource, ToolGateFuture, run_tool_batch, run_tool_call,
};
