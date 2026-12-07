use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use futures_util::Stream;
use tokio_util::sync::CancellationToken;

use crate::ids::LoopId;

use super::{ModelError, ModelEvent, ModelUsageSource};
use super::{ModelRef, ModelRequest, ModelValueError, ReasoningPreference};

#[derive(Clone, Eq, PartialEq)]
pub struct ModelDescriptor {
    pub model_ref: ModelRef,
    pub context_window: u64,
    pub supported_reasoning: BTreeSet<ReasoningPreference>,
    pub supports_tools: bool,
}

impl ModelDescriptor {
    pub fn new(
        model_ref: ModelRef,
        context_window: u64,
        supported_reasoning: BTreeSet<ReasoningPreference>,
        supports_tools: bool,
    ) -> Result<Self, ModelValueError> {
        let descriptor = Self {
            model_ref,
            context_window,
            supported_reasoning,
            supports_tools,
        };
        descriptor.validate()?;
        Ok(descriptor)
    }

    pub fn validate(&self) -> Result<(), ModelValueError> {
        if self.context_window == 0 || self.supported_reasoning.is_empty() {
            return Err(ModelValueError::InvalidDescriptor);
        }
        Ok(())
    }

    pub fn supports_reasoning(&self, preference: ReasoningPreference) -> bool {
        self.supported_reasoning.contains(&preference)
    }
}

impl fmt::Debug for ModelDescriptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ModelDescriptor")
            .field("model_ref", &self.model_ref)
            .field("context_window", &self.context_window)
            .field("supported_reasoning", &self.supported_reasoning)
            .field("supports_tools", &self.supports_tools)
            .finish()
    }
}

#[derive(Clone)]
pub struct ModelCallContext {
    /// Native correlation supplied by the owning Turn or compaction operation.
    pub loop_id: LoopId,
    /// Zero-based request index within that owning execution.
    pub request_index: u32,
    pub cancellation: CancellationToken,
    /// The effective deadline of this actual provider attempt, set by the model driver.
    pub deadline: Instant,
    /// Optional opaque affinity key (typically the owning Session ID) used by
    /// providers for prompt cache routing, session affinity headers, and
    /// per-session transport reuse. `None` opts out of cache/connection affinity
    /// (for example one-off utility/compaction requests).
    pub session_id: Option<Arc<str>>,
}

impl ModelCallContext {
    pub fn new(
        loop_id: LoopId,
        request_index: u32,
        cancellation: CancellationToken,
        deadline: Instant,
    ) -> Self {
        Self {
            loop_id,
            request_index,
            cancellation,
            deadline,
            session_id: None,
        }
    }

    pub fn with_session_id(mut self, session_id: impl Into<Arc<str>>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }
}

impl fmt::Debug for ModelCallContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ModelCallContext")
            .field("loop_id", &self.loop_id)
            .field("request_index", &self.request_index)
            .field("cancelled", &self.cancellation.is_cancelled())
            .field("deadline", &self.deadline)
            .field("session_id", &self.session_id)
            .finish()
    }
}

pub type ModelStartFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ModelStream, ModelError>> + Send + 'a>>;

pub type ModelStream = Pin<Box<dyn Stream<Item = Result<ModelEvent, ModelError>> + Send + 'static>>;

pub trait Model: Send + Sync + 'static {
    fn descriptor(&self) -> &ModelDescriptor;

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        None
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a>;
}

impl<T: Model + ?Sized> Model for Arc<T> {
    fn descriptor(&self) -> &ModelDescriptor {
        (**self).descriptor()
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        (**self).usage_source()
    }

    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        (**self).start(request, context)
    }
}
