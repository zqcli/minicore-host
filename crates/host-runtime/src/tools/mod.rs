mod batch;
mod context;
mod input;
mod policy;
mod progress;
mod set;
mod tool;
mod types;

pub use context::ToolContext;
pub use input::{ToolInputAnswer, ToolInputAnswerKind, ToolInputRequest};
pub use policy::{
    ApprovalDecision, ApprovalRequest, ApprovalRisk, ToolDecision, ToolPolicy, ToolPolicyError,
    ToolPolicyFuture, ToolPolicyRequest,
};
pub(crate) use progress::ToolProgressEmitter;
pub use progress::{ToolProgress, ToolProgressError, ToolProgressSink};
pub(crate) use set::EnabledTool;
pub use set::{ToolSet, ToolSetBuilder, ToolSetError};
pub use tool::{Tool, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput, ToolSpec};
pub use types::{
    MAX_TOOL_ERROR_DETAIL_BYTES, ToolError, ToolErrorKind, ToolName, ToolNameError,
    ToolResultOutcome, ToolValueError,
};

pub use batch::{
    ToolBatchContext, ToolBatchEvent, ToolBatchHost, ToolBatchReport, ToolBatchStop, run_tool_batch,
};
