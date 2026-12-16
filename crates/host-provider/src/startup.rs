//! One transport attempt. Only Runtime may decide to retry a rejected request.

use std::time::Instant;

use futures_util::{StreamExt, stream};
use minicore_host_runtime::model::{
    ModelCallContext, ModelError, ModelErrorKind, ModelEvent, ModelStream,
};
use tracing::Instrument;

use crate::{OpenAiChatModel, diagnostics, error};

pub(super) async fn start<S, F>(
    connection: &OpenAiChatModel,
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
