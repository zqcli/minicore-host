use super::spec;
use minicore_host_runtime::tools::{
    Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolFuture, ToolInvocation, ToolOutput,
    ToolSpec,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

pub struct FakeTool {
    pub spec: ToolSpec,
    pub calls: Arc<AtomicUsize>,
}

impl FakeTool {
    pub fn new(name: &str) -> Self {
        Self {
            spec: spec(name, name),
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Tool for FakeTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn execute<'a>(&'a self, _invocation: ToolInvocation, context: ToolContext) -> ToolFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            assert!(context.deadline > Instant::now() - Duration::from_secs(1));
            if context.cancellation.is_cancelled() {
                return Err(ToolError::Cancelled);
            }
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("done").unwrap(),
            ))
        })
    }
}
