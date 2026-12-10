use super::*;
use minicore_host_runtime::model::{DeliveryState, RetryHint};

fn state(chunk: &'static [u8]) -> State {
    State {
        frames: Frames::new(Box::pin(futures_util::stream::iter([Ok(
            bytes::Bytes::from_static(chunk),
        )]))),
        error_context: error::ResponseContext::fixture(200),
        pending: VecDeque::new(),
        pending_error: None,
        cancellation: CancellationToken::new(),
        deadline: Instant::now() + std::time::Duration::from_secs(60),
        timeout_scope: error::TimeoutScope::ModelDeadline,
        done: false,
        seen: false,
        has_output: false,
        tools: Vec::new(),
        finish: None,
        usage: None,
        raw_usage: None,
        response_id: None,
    }
}

#[tokio::test]
async fn interruption_drains_parsed_frame_but_preempts_buffered_terminal_frame() {
    for kind in [ModelErrorKind::Cancelled, ModelErrorKind::Timeout] {
        let state = state(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think\",\"content\":\"text\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n");
        let (event, mut state) = next(state).await.unwrap();
        assert!(matches!(event.unwrap(), ModelEvent::ReasoningDelta { .. }));
        if kind == ModelErrorKind::Cancelled {
            state.cancellation.cancel();
        } else {
            state.deadline = Instant::now();
        }
        let (event, state) = next(state).await.unwrap();
        assert!(matches!(event.unwrap(), ModelEvent::TextDelta { .. }));
        let (event, state) = next(state).await.unwrap();
        assert!(
            matches!(event.unwrap(), ModelEvent::ProviderReplay { replay }
                if replay.format() == PARTIAL_REPLAY_FORMAT)
        );
        let (event, state) = next(state).await.unwrap();
        let error = event.unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.delivery(), DeliveryState::Started);
        assert!(next(state).await.is_none());
    }
}

#[test]
fn ignored_extensions_cannot_hide_invalid_utf8() {
    for frame in [
        b"{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"text\"}}],\"extension\":\"\xff\"}"
            .as_slice(),
        b"{\"choices\":false,\"error\":{\"code\":\"rate_limit_exceeded\"},\"extension\":\"\xff\"}"
            .as_slice(),
    ] {
        let mut state = state(b"");
        let error = state
            .handle(&sse::Frame {
                event: None,
                data: bytes::Bytes::from_static(frame),
            })
            .unwrap_err();
        assert_eq!(error.kind(), ModelErrorKind::InvalidProviderResponse);
        assert_eq!(error.delivery(), DeliveryState::Unknown);
        assert_eq!(*error.retry_hint(), RetryHint::Never);
        assert!(state.pending.is_empty());
        assert!(!state.seen);
    }
}
