mod driver;
mod error;
mod message;
mod model_ref;
mod port;
mod replay;
mod request;
mod response;
mod retry;
mod usage;
mod web_search;

pub use error::{
    DeliveryState, ModelError, ModelErrorKind, ModelUpstreamDetails, ModelValueError, RetryHint,
};
pub use message::{AssistantPart, ModelMessage, ReasoningContent, ToolCall};
pub use model_ref::{ModelRef, ModelRefError};
pub use port::{Model, ModelCallContext, ModelDescriptor, ModelStartFuture, ModelStream};
pub use replay::ProviderReplay;
pub use request::{
    ModelLimits, ModelLimitsError, ModelRequest, ReasoningPreference, WebSearchMode,
};
pub use response::{
    IncompleteToolCall, ModelEvent, ModelFinishReason, ModelPartial, ModelResponse,
};
pub use retry::ModelRetryProgress;
pub use usage::{ModelCredentialSource, ModelTiming, ModelUsageSource, Usage};
pub use web_search::{WebSearchAction, WebSearchCall, WebSearchPhase, WebSearchSource};

pub(crate) use driver::{MAX_MODEL_CALL_TIMEOUT, MAX_MODEL_RETRY_DELAY};
pub use driver::{
    ModelCallEvent, ModelCallParams, ModelCallReport, ModelDriver, ModelDriverConfig,
    ModelDriverFailure,
};
