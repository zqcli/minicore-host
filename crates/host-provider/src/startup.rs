//! One transport attempt. Only Runtime may decide to retry a rejected request.

use std::{collections::VecDeque, time::Instant};

use futures_util::{StreamExt, stream};
use minicore_host_runtime::model::{
    ModelCallContext, ModelError, ModelErrorKind, ModelEvent, ModelStream,
};
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::{OpenAiConnection, diagnostics, error, sse};

pub(crate) struct StreamControl {
    pub(crate) pending: VecDeque<ModelEvent>,
    pub(crate) pending_error: Option<ModelError>,
    pub(crate) cancellation: CancellationToken,
    pub(crate) deadline: TokioInstant,
    pub(crate) timeout_scope: error::TimeoutScope,
    pub(crate) done: bool,
}

impl StreamControl {
    pub(crate) fn new(
        cancellation: CancellationToken,
        deadline: TokioInstant,
        timeout_scope: error::TimeoutScope,
    ) -> Self {
        Self {
            pending: VecDeque::new(),
            pending_error: None,
            cancellation,
            deadline,
            timeout_scope,
            done: false,
        }
    }

    pub(crate) fn poll_ready(&mut self) -> Option<Result<ModelEvent, ModelError>> {
        if let Some(event) = self.pending.pop_front() {
            return Some(Ok(event));
        }
        self.pending_error.take().map(Err)
    }

    pub(crate) async fn read_frame(
        &self,
        read: impl Future<Output = Result<Option<sse::Frame>, error::FrameError>>,
    ) -> Result<Option<sse::Frame>, error::FrameError> {
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => Err(error::FrameError::cancelled()),
            _ = tokio::time::sleep_until(self.deadline) => Err(error::FrameError::timeout()),
            frame = read => frame,
        }
    }
}

pub(super) async fn start<S, F>(
    connection: &OpenAiConnection,
    mut context: ModelCallContext,
    api: &'static str,
    stream_transport: &'static str,
    open: impl AsyncFnOnce(
        ModelCallContext,
        error::TimeoutScope,
        &mut diagnostics::Request,
    ) -> Result<S, ModelError>,
    next: fn(S) -> F,
) -> Result<ModelStream, ModelError>
where
    S: Send + 'static,
    F: Future<Output = Option<(Result<ModelEvent, ModelError>, S)>> + Send + 'static,
{
    let mut diagnostic = diagnostics::Request::start(
        &context,
        diagnostics::RequestMetadata {
            api,
            stream_transport,
            model: connection.descriptor.model_ref.as_str().to_owned(),
            provider: connection
                .usage_source
                .as_ref()
                .map(|source| source.provider.clone()),
            network: connection.outbound.name().map(str::to_owned),
        },
    );
    let span = diagnostic.span();
    let result = async {
        if context.cancellation.is_cancelled() {
            return Err(error::local_with_message(
                ModelErrorKind::Cancelled,
                "model request cancelled",
            ));
        }
        if Instant::now() >= context.deadline {
            return Err(error::local_with_message(
                ModelErrorKind::Timeout,
                error::TimeoutScope::ModelDeadline.describe("model request"),
            ));
        }
        let (deadline, scope) =
            error::TimeoutScope::for_request(context.deadline, connection.request_timeout);
        context.deadline = deadline.into_std();
        let state = open(context, scope, &mut diagnostic).await?;
        // Expose an initial rejection through start(), before Runtime observes a stream.
        let (first, state) = next(state).await.ok_or_else(|| {
            error::unknown_with_message(
                ModelErrorKind::IncompleteResponse,
                "model stream ended before emitting any events",
            )
        })?;
        let first = first?;
        diagnostic.observe_event(&first);
        Ok((first, state))
    }
    .instrument(span)
    .await;
    match result {
        Ok((first, state)) => {
            let events = stream::once(async move { Ok(first) }).chain(stream::unfold(state, next));
            Ok(diagnostic.observe(Box::pin(events)))
        }
        Err(error) => {
            diagnostic.failed(&error);
            Err(error)
        }
    }
}
