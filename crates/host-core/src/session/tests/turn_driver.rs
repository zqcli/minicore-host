//! Deterministic races at the Session's direct request boundary.
use super::*;
use minicore_host_runtime::{
    model::{AssistantPart, ModelMessage, ProviderReplay, ReasoningContent},
    prompt::{
        PreparedPrompt, PromptError, PromptFuture, PromptHistory, PromptProvider, PromptRequest,
    },
};
use std::time::Duration;

fn replay_origin(api_family: ReplayApiFamily) -> ReplayOrigin {
    ReplayOrigin {
        api_family,
        provider_id: "test".into(),
        provider_model: "model".into(),
        compatibility_domain: "domain".into(),
    }
}

fn append_records(session: &SessionController, records: Vec<HistoryRecord>) {
    let mut state = session.lock();
    state.transcript.records.get_or_insert_default();
    for record in records {
        state.transcript.push_record(record).unwrap();
    }
    state.transcript.rebuild_context().unwrap();
}

async fn run_native(
    session: &SessionController,
    provider: &dyn PromptProvider,
) -> Result<PreparedPrompt, PromptError> {
    let (history, target) = {
        let state = session.lock();
        let chat = replay_origin(ReplayApiFamily::ChatCompletions);
        (
            compactor::prompt::RequestHistory::new(&state).unwrap(),
            history_projection::NativeProjection::capture_for(&state, Some(&chat)).unwrap(),
        )
    };
    let before = crate::prompt_history::HISTORY_REWRITES.get();
    let result = history
        .run_prompt(
            provider,
            target,
            LoopId::new().unwrap(),
            0,
            model(vec![]).descriptor(),
            ReasoningPreference::Auto,
            &[],
            &CancellationToken::new(),
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await;
    assert_eq!(crate::prompt_history::HISTORY_REWRITES.get() - before, 1);
    result
}

struct InterleavedPrompt(Vec<usize>);
impl PromptProvider for InterleavedPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        Box::pin(async move {
            let PromptHistory::Projected { mut messages, .. } = request.history else {
                panic!("raw Responses history must not reach a Chat prompt provider");
            };
            assert!(matches!(
                &messages[1],
                ModelMessage::Assistant { parts, provider_replay: None }
                    if matches!(parts.as_slice(), [AssistantPart::Text(_)])
            ));
            messages.insert(0, ModelMessage::system("custom prefix").unwrap());
            messages.insert(3, ModelMessage::user("custom anchor").unwrap());
            Ok(PreparedPrompt {
                messages,
                history_indices: Some(self.0.clone()),
            })
        })
    }
}

#[tokio::test]
async fn native_projection_preserves_prefix_and_interleaved_team_anchors() {
    let (fixture, _, _) = fixture();
    let session = &fixture.session;
    let mut records = test_history_records(&session.id, compaction::seed_entries(2));
    let first = &mut records[1];
    first.replay_origin = Some(replay_origin(ReplayApiFamily::Responses));
    let HistoryEntry::Runtime {
        item: HistoryItem::Assistant(assistant),
        ..
    } = &mut first.entry
    else {
        unreachable!()
    };
    assistant.provider_replay = Some(
        ProviderReplay::new(
            "minicore-host.openai-responses.v1",
            serde_json::json!({"private": "opaque-replay"}),
        )
        .unwrap(),
    );
    assistant.content.push(AssistantPart::Reasoning(
        ReasoningContent::new(Some("private summary".into()), None, None, None).unwrap(),
    ));
    let tail = records.split_off(3);
    let owner = Arc::clone(session);
    let bound = crate::runtime_resources::test_bound_prompt(session.id.clone(), move || {
        let state = owner.lock();
        let transcript = &state.transcript;
        assert_eq!(Arc::strong_count(transcript.records.as_ref().unwrap()), 1);
        assert_eq!(Arc::strong_count(&transcript.tree), 1);
        Some(format!("team-{}", transcript.position))
    });
    for (entries, expected_len) in [(records, 4), (tail, 7)] {
        append_records(session, entries);
        let prepared = run_native(session, &bound).await.unwrap();
        assert_eq!(prepared.messages.len(), expected_len);
        assert!(
            matches!(&prepared.messages[0], ModelMessage::System(s) if s.contains("Host framework instructions."))
        );
        assert!(matches!(
            &prepared.messages[2],
            ModelMessage::Assistant { parts, provider_replay: None }
                if matches!(parts.as_slice(), [AssistantPart::Text(s)] if s.starts_with("old answer 0"))
        ));
        assert_eq!(prepared.messages[3], ModelMessage::user("team-3").unwrap());
        if expected_len == 7 {
            assert_eq!(prepared.history_indices, Some(vec![1, 2, 4, 5]));
            assert_eq!(prepared.messages[6], ModelMessage::user("team-6").unwrap());
        }
    }
    let custom = run_native(session, &InterleavedPrompt(vec![1, 2, 4, 5]))
        .await
        .unwrap();
    assert_eq!(
        custom.messages[0],
        ModelMessage::system("custom prefix").unwrap()
    );
    assert_eq!(
        custom.messages[3],
        ModelMessage::user("custom anchor").unwrap()
    );
    assert!(
        matches!(&custom.messages[4], ModelMessage::User(s) if s.starts_with("Input context") && s.contains("old task 1"))
    );
    for invalid in [vec![1, 2, 4], vec![1, 2, 4, 4], vec![1, 2, 4, 6]] {
        assert_eq!(
            run_native(session, &InterleavedPrompt(invalid))
                .await
                .unwrap_err(),
            PromptError::InvalidHistory
        );
    }
}

#[tokio::test(start_paused = true)]
async fn custom_prompt_errors_and_deadlines_cancel_the_retained_child() {
    struct FailingPrompt {
        wait: bool,
        child: Mutex<Option<CancellationToken>>,
    }
    impl PromptProvider for FailingPrompt {
        fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
            *self.child.lock().unwrap() = Some(request.cancellation);
            if self.wait {
                Box::pin(std::future::pending())
            } else {
                Box::pin(async { Err(PromptError::EmptyPrompt) })
            }
        }
    }
    let (fixture, _, _) = fixture();
    let session = &fixture.session;
    append_records(
        session,
        test_history_records(&session.id, compaction::seed_entries(1)),
    );
    for (wait, expected) in [
        (true, PromptError::Cancelled),
        (false, PromptError::EmptyPrompt),
    ] {
        let prompt = FailingPrompt {
            wait,
            child: Mutex::new(None),
        };
        assert_eq!(run_native(session, &prompt).await.unwrap_err(), expected);
        let child = prompt.child.into_inner().unwrap().unwrap();
        assert!(child.is_cancelled());
    }
}

#[tokio::test]
async fn upstream_reason_and_source_survive_turn_result_state_and_saved_terminal() {
    let error = upstream_rejection();
    let model = Arc::new(RejectedModel {
        descriptor: model(Vec::new()).descriptor.clone(),
        error: error.clone(),
        calls: AtomicUsize::new(0),
    });
    struct DefaultRetryResources(Arc<dyn Model>);
    impl ResourceResolver for DefaultRetryResources {
        fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
            config
                .validate()
                .map_err(|e| Fault::new(FaultKind::SessionConfigInvalid, e.to_string()))
        }
        fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
            Box::pin(async move {
                Ok(BoundResources {
                    replay_origin: None,
                    execution: ExecutionConfig::new(
                        self.0.clone(),
                        ReasoningPreference::Auto,
                        ToolSet::default(),
                        None,
                        Arc::new(DefaultPromptProvider::new(None)),
                    )
                    .unwrap(),
                    options: ExecutionOptions::default(),
                })
            })
        }
    }
    let fixture = setup(Arc::new(DefaultRetryResources(model.clone())), |inner| {
        inner
    });
    send(&fixture, "upstream error fixture");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let result = fixture
        .session
        .state
        .lock()
        .unwrap()
        .runner
        .completed
        .values()
        .next()
        .unwrap()
        .result
        .clone();
    let fault = result.info.fault.as_ref().unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::TurnModelUpstreamUnclassified));
    assert_eq!(fault.message(), error.diagnostic().message().as_str());
    let Some(FaultDetails::Upstream(source)) = fault.details() else {
        panic!("upstream details missing")
    };
    assert_eq!(source.http_status, Some(503));
    assert_eq!(source.provider_type.as_deref(), Some("future_type"));
    assert_eq!(source.provider_code.as_deref(), Some("future_code"));
    assert_eq!(source.request_id.as_deref(), Some("req_original"));
    let state = SessionController::turn_state(&result.info, 1);
    assert_eq!(state.fault.as_ref(), Some(fault));
    let saved = records(&fixture);
    assert!(
        matches!(&saved.last().unwrap().entry, HistoryEntry::TurnFinished { outcome: TurnOutcome::Failed, reason: Some(reason), .. } if reason == fault.message())
    );
    // The upstream 503 cannot authorize replay when delivery is unknown.
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.info.model_attempts, [1]);
    assert!(
        fixture
            .session
            .snapshot(&fixture.connection.caller())
            .unwrap()
            .data
            .pause_reasons
            .is_empty()
    );
}

struct GatedPrompt {
    calls: AtomicUsize,
    entered: Semaphore,
    release: Semaphore,
    boundaries: Mutex<Vec<(u32, tokio::time::Instant)>>,
}
impl PromptProvider for GatedPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            self.boundaries
                .lock()
                .unwrap()
                .push((request.request_index, request.deadline));
            if call == 0 {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            DefaultPromptProvider::new(None).prepare(request).await
        })
    }
}
struct CapturingModel {
    inner: Arc<FixtureModel>,
    requests: Mutex<Vec<ModelRequest>>,
    session_ids: Mutex<Vec<Option<Arc<str>>>>,
}
impl Model for CapturingModel {
    fn descriptor(&self) -> &ModelDescriptor {
        self.inner.descriptor()
    }
    fn start<'a>(
        &'a self,
        request: ModelRequest,
        context: ModelCallContext,
    ) -> ModelStartFuture<'a> {
        self.requests.lock().unwrap().push(request.clone());
        self.session_ids
            .lock()
            .unwrap()
            .push(context.session_id.clone());
        self.inner.start(request, context)
    }
}
struct PreparingResources {
    model: Arc<CapturingModel>,
    prompt: Arc<dyn PromptProvider>,
}
impl ResourceResolver for PreparingResources {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            Ok(BoundResources {
                replay_origin: None,
                execution: ExecutionConfig::new(
                    self.model.clone(),
                    ReasoningPreference::Auto,
                    ToolSet::default(),
                    None,
                    self.prompt.clone(),
                )
                .unwrap(),
                options: ExecutionOptions::default(),
            })
        })
    }
}
fn fixture() -> (Fixture, Arc<CapturingModel>, Arc<GatedPrompt>) {
    let model = Arc::new(CapturingModel {
        inner: model(vec![final_events("done")]),
        requests: Mutex::new(Vec::new()),
        session_ids: Mutex::new(Vec::new()),
    });
    let prompt = Arc::new(GatedPrompt {
        calls: AtomicUsize::new(0),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        boundaries: Mutex::new(Vec::new()),
    });
    let resources = Arc::new(PreparingResources {
        model: model.clone(),
        prompt: prompt.clone(),
    });
    (setup(resources, |inner| inner), model, prompt)
}
async fn entered(prompt: &GatedPrompt) {
    tokio::time::timeout(Duration::from_secs(5), prompt.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}
fn input(fixture: &Fixture, mode: MessageMode) -> MessageId {
    let message_id = MessageId::new().unwrap();
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            MessageInput {
                message_id: message_id.clone(),
                mode,
                text: "same text".into(),
                in_reply_to: None,
            },
        )
        .unwrap();
    message_id
}

#[tokio::test]
async fn steering_during_preparation_preserves_duplicate_ids_order_and_deadline() {
    let (fixture, model, prompt) = fixture();
    let first = input(&fixture, MessageMode::FollowUp);
    entered(&prompt).await;
    let second = input(&fixture, MessageMode::Steer);
    fixture
        .session
        .send(
            &fixture.connection.caller(),
            MessageInput {
                message_id: second.clone(),
                mode: MessageMode::Steer,
                text: "same text".into(),
                in_reply_to: None,
            },
        )
        .unwrap();
    prompt.release.add_permits(1);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    let boundaries = prompt.boundaries.lock().unwrap();
    assert_eq!(boundaries.len(), 2);
    assert_eq!(boundaries[0], boundaries[1]);
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let session_ids = model.session_ids.lock().unwrap();
    assert_eq!(
        session_ids.as_slice(),
        &[Some(Arc::from(fixture.session.id.as_str()))]
    );
    let messages = requests[0]
        .messages()
        .iter()
        .filter_map(|message| match message {
            ModelMessage::User(text) => Some(text.as_ref()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(messages.len(), 3);
    assert!(messages[0].contains(first.as_str()));
    assert!(messages[1].contains(second.as_str()));
    assert!(messages[2].contains(second.as_str()));
    assert!(
        messages
            .iter()
            .all(|message| message.ends_with("same text"))
    );
    let saved = records(&fixture);
    let ids = saved
        .iter()
        .filter_map(|record| match &record.entry {
            HistoryEntry::Input { message_id, .. } => Some(message_id),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![&first, &second, &second]);
}

#[tokio::test]
async fn cancellation_after_binding_before_model_keeps_each_input_once_without_model_call() {
    let (fixture, model, prompt) = fixture();
    let message_id = input(&fixture, MessageMode::FollowUp);
    entered(&prompt).await;
    let turn_id = fixture
        .session
        .state
        .lock()
        .unwrap()
        .runner
        .active
        .as_ref()
        .unwrap()
        .info
        .id
        .clone();
    let (cancel, _) = fixture
        .session
        .cancel(
            &fixture.connection.caller(),
            Some(&turn_id),
            true,
            None,
            BindingExpectation::Current {},
        )
        .unwrap();
    assert_eq!(cancel, controls::CancelStatus::Claimed);
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    assert!(model.requests.lock().unwrap().is_empty());
    let result = fixture
        .session
        .turn_result(&fixture.connection.caller(), &turn_id)
        .unwrap();
    assert_eq!(result.info.outcome, Some(TurnOutcome::Cancelled));
    assert_eq!(result.info.requests, 0);
    let snapshot = fixture
        .session
        .turn_result_snapshot(&fixture.connection.caller(), &turn_id)
        .await
        .unwrap();
    assert!(matches!(
        &snapshot.history()[..],
        [crate::TurnHistoryItemData {
            item: HistoryItemData::User { .. },
            ..
        }]
    ));
    let saved = records(&fixture);
    assert!(
        matches!(&saved[..], [HistoryRecord { entry: HistoryEntry::Input { message_id: id, .. }, .. },
        HistoryRecord { entry: HistoryEntry::TurnFinished { outcome: TurnOutcome::Cancelled, .. }, .. }] if id == &message_id)
    );
}

#[tokio::test]
async fn failed_model_finishes_preserve_their_classification_and_actual_output() {
    for (reason, kind) in [
        (
            ModelFinishReason::Unknown,
            FaultKind::TurnModelUpstreamUnclassified,
        ),
        (
            ModelFinishReason::ToolCalls,
            FaultKind::TurnModelUpstreamUnclassified,
        ),
        (ModelFinishReason::Length, FaultKind::TurnModelOutputLimit),
        (
            ModelFinishReason::Refused,
            FaultKind::TurnModelResponseRejected,
        ),
        (
            ModelFinishReason::ContentFiltered,
            FaultKind::TurnModelResponseRejected,
        ),
    ] {
        let fixture = setup(
            Arc::new(Resources {
                model: model(vec![vec![
                    ModelEvent::text_delta("actual complete content"),
                    ModelEvent::Finish { reason },
                ]]),
                tools: ToolSet::default(),
            }),
            |inner| inner,
        );
        send(&fixture, "run malformed response");
        until(&fixture, |state| state.runner.completed.len() == 1).await;
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.values().next().unwrap();
        assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
        assert_eq!(result.info.fault.as_ref().unwrap().kind(), Some(kind));
        let turn_id = &result.info.id;
        let turn_history: Vec<HistoryItem> = state
            .transcript
            .records
            .as_deref()
            .unwrap()
            .iter()
            .filter(|record| record.entry.turn_id() == Some(turn_id))
            .filter_map(|record| record.runtime_item())
            .collect();
        let turn_partials: Vec<_> = state
            .transcript
            .records
            .as_deref()
            .unwrap()
            .iter()
            .filter_map(|record| match &record.entry {
                HistoryEntry::Partial {
                    turn_id: tid,
                    partial,
                    ..
                } if tid == turn_id => Some(partial),
                _ => None,
            })
            .collect();
        if reason != ModelFinishReason::ToolCalls {
            assert!(
                matches!(&turn_history[..], [HistoryItem::User(_), HistoryItem::Assistant(value)] if value.finish_reason == reason)
            );
            assert!(turn_partials.is_empty());
        } else {
            // The shared assembler rejects ToolCalls without any calls before
            // producing a complete response; preserve its genuine partial.
            assert!(matches!(&turn_history[..], [HistoryItem::User(_)]));
            assert_eq!(turn_partials.len(), 1);
        }
    }
}

struct PanickingPrompt {
    on_poll: bool,
    children: Mutex<Vec<CancellationToken>>,
}
impl PromptProvider for PanickingPrompt {
    fn prepare<'a>(&'a self, request: PromptRequest<'a>) -> PromptFuture<'a> {
        self.children
            .lock()
            .unwrap()
            .push(request.cancellation.clone());
        assert!(self.on_poll, "declared prompt construction panic");
        Box::pin(async { panic!("declared prompt polling panic") })
    }
}
#[tokio::test]
async fn prompt_panics_cancel_retained_child_and_do_not_start_model() {
    for on_poll in [false, true] {
        let model = Arc::new(CapturingModel {
            inner: model(vec![]),
            requests: Mutex::new(Vec::new()),
            session_ids: Mutex::new(Vec::new()),
        });
        let prompt = Arc::new(PanickingPrompt {
            on_poll,
            children: Mutex::new(Vec::new()),
        });
        let fixture = setup(
            Arc::new(PreparingResources {
                model: model.clone(),
                prompt: prompt.clone(),
            }),
            |inner| inner,
        );
        send(&fixture, "panic boundary fixture");
        until(&fixture, |state| state.runner.completed.len() == 1).await;
        assert!(model.requests.lock().unwrap().is_empty());
        let children = prompt.children.lock().unwrap();
        assert_eq!(children.len(), 1);
        assert!(children[0].is_cancelled());
        let state = fixture.session.state.lock().unwrap();
        let result = state.runner.completed.values().next().unwrap();
        assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
        assert_eq!(
            result.info.fault.as_ref().unwrap().kind(),
            Some(FaultKind::TurnInternalUnexpected)
        );
    }
}

#[test]
fn local_model_failures_do_not_claim_an_upstream_rejection() {
    use minicore_host_runtime::model::{ModelError, ModelErrorKind};
    for (kind, expected) in [
        (ModelErrorKind::Internal, FaultKind::TurnInternalUnexpected),
        (ModelErrorKind::Panicked, FaultKind::TurnInternalUnexpected),
        (
            ModelErrorKind::InvalidRequest,
            FaultKind::TurnModelRequestFailed,
        ),
        (ModelErrorKind::Timeout, FaultKind::TurnModelRequestFailed),
        (
            ModelErrorKind::TransportUnavailable,
            FaultKind::TurnModelRequestFailed,
        ),
        (
            ModelErrorKind::RequestOutcomeUnknown,
            FaultKind::TurnModelRequestFailed,
        ),
    ] {
        let error = ModelError::unknown(
            kind,
            minicore_host_runtime::error::DiagnosticSummary::new(
                Text::new("actual local model failure"),
                false,
            )
            .unwrap(),
        );
        let fault = runtime_model_fault(&error);
        assert_eq!(fault.kind(), Some(expected));
        assert_eq!(fault.message(), "actual local model failure");
        assert!(fault.details().is_none());
    }
}

#[tokio::test]
async fn tool_internal_failure_finishes_the_turn_without_another_model_request() {
    struct BrokenTool(ToolSpec);
    impl Tool for BrokenTool {
        fn spec(&self) -> &ToolSpec {
            &self.0
        }
        fn execute<'a>(&'a self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'a> {
            Box::pin(async {
                Err(minicore_host_runtime::tools::ToolError::internal(
                    "fixture cleanup pipe failed",
                ))
            })
        }
    }
    let mut tools = ToolSet::builder();
    tools.register(BrokenTool(
        ToolSpec::new(
            "broken".parse().unwrap(),
            "broken test tool",
            serde_json::json!({}),
        )
        .unwrap(),
    ));
    let call_id = "broken-call".parse().unwrap();
    let model = model(vec![
        vec![
            ModelEvent::ToolCallStart {
                tool_call_id: call_id,
                tool_name: "broken".parse().unwrap(),
            },
            ModelEvent::tool_call_arguments_delta("broken-call".parse().unwrap(), "{}"),
            ModelEvent::ToolCallEnd {
                tool_call_id: "broken-call".parse().unwrap(),
            },
            ModelEvent::Finish {
                reason: ModelFinishReason::ToolCalls,
            },
        ],
        final_events("must not continue"),
    ]);
    let fixture = setup(
        Arc::new(Resources {
            model: model.clone(),
            tools: tools.build().unwrap(),
        }),
        |inner| inner,
    );
    send(&fixture, "run internal-failure fixture");
    until(&fixture, |state| state.runner.completed.len() == 1).await;
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    let state = fixture.session.state.lock().unwrap();
    let result = &state.runner.completed.values().next().unwrap().result;
    assert_eq!(result.info.outcome, Some(TurnOutcome::Failed));
    let fault = result.info.fault.as_ref().unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::TurnInternalUnexpected));
    assert!(
        fault.message().contains("fixture cleanup pipe failed"),
        "expected tool error detail in fault message: {}",
        fault.message()
    );
    assert!(
        fault
            .diagnostic_id()
            .is_some_and(|id| id.starts_with("d_") && id.len() == 10),
        "expected generated diagnostic_id on Turn fault: {:?}",
        fault.diagnostic_id()
    );
    let turn_history: Vec<HistoryItem> = state
        .transcript
        .records
        .as_deref()
        .unwrap()
        .iter()
        .filter(|record| record.entry.turn_id() == Some(&result.info.id))
        .filter_map(|record| record.runtime_item())
        .collect();
    assert!(
        matches!(&turn_history[..], [HistoryItem::User(_), HistoryItem::Assistant(_), HistoryItem::ToolResult(tool)]
        if tool.outcome == minicore_host_runtime::tools::ToolResultOutcome::Failed
        && tool.output.content().as_str()
            == "tool operation failed internally: fixture cleanup pipe failed")
    );
}

#[tokio::test]
async fn hosted_web_search_streams_output_activity_and_persists_without_tool_rounds() {
    use crate::observation::{ActivityEvent, ObservationEvent, ObservationNotification};
    use minicore_host_runtime::model::{WebSearchAction, WebSearchPhase, WebSearchSource};

    let enriched = WebSearchAction::Search {
        query: Some("minicore specs".into()),
        queries: Vec::new(),
        sources: vec![WebSearchSource::Url {
            url: "https://example.com/spec".into(),
        }],
    };
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![vec![
                ModelEvent::WebSearchUpdate {
                    id: "ws_live".into(),
                    phase: WebSearchPhase::InProgress,
                    action: None,
                },
                ModelEvent::WebSearchUpdate {
                    id: "ws_live".into(),
                    phase: WebSearchPhase::Searching,
                    action: None,
                },
                ModelEvent::WebSearchUpdate {
                    id: "ws_live".into(),
                    phase: WebSearchPhase::Completed,
                    action: Some(enriched.clone()),
                },
                ModelEvent::text_delta("Verified from web."),
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    let mut sub = fixture
        .access
        .observation
        .register(
            &fixture.connection.caller(),
            &fixture.access,
            SubscribeRequest {
                push_kinds: None,
                scope: SubscriptionScope::Session {
                    session_id: fixture.session.id.clone(),
                },
                categories: BTreeSet::from([EventCategory::Output, EventCategory::Completion]),
            },
        )
        .unwrap();

    send(&fixture, "check web search");
    until(&fixture, |state| state.runner.completed.len() == 1).await;

    let mut phases = Vec::new();
    let mut finished_has_search = false;
    loop {
        let Some(notification) = tokio::time::timeout(Duration::from_secs(3), sub.recv())
            .await
            .expect("observation event")
            .unwrap()
        else {
            break;
        };
        if let ObservationNotification::Event(push) = notification {
            match push.event {
                ObservationEvent::Activity(ActivityEvent::WebSearch { data, .. }) => {
                    assert_eq!(data.id, "ws_live");
                    phases.push((data.phase, data.action));
                }
                ObservationEvent::Activity(ActivityEvent::ModelFinished { data, .. }) => {
                    finished_has_search = data.result.content.iter().any(|part| {
                        part.as_web_search().is_some_and(|call| {
                            call.id() == "ws_live" && call.action() == Some(&enriched)
                        })
                    });
                }
                ObservationEvent::Activity(ActivityEvent::TurnFinished { .. }) => break,
                _ => {}
            }
        }
    }
    assert_eq!(
        phases,
        vec![
            (WebSearchPhase::InProgress, None),
            (WebSearchPhase::Searching, None),
            (WebSearchPhase::Completed, Some(enriched.clone())),
        ]
    );
    assert!(finished_has_search);

    let state = fixture.session.state.lock().unwrap();
    let result = &state.runner.completed.values().next().unwrap().result;
    assert_eq!(result.info.outcome, Some(TurnOutcome::Completed));
    assert_eq!(result.info.tool_rounds, 0);
    let turn_history: Vec<HistoryItem> = state
        .transcript
        .records
        .as_deref()
        .unwrap()
        .iter()
        .filter(|record| record.entry.turn_id() == Some(&result.info.id))
        .filter_map(|record| record.runtime_item())
        .collect();
    assert!(matches!(
        &turn_history[..],
        [HistoryItem::User(_), HistoryItem::Assistant(assistant)]
            if assistant.content.len() == 2
                && assistant.content[0].as_web_search().is_some_and(|call| call.action() == Some(&enriched))
    ));
}
