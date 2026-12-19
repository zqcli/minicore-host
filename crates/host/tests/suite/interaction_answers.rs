//! Answers reach actual Runtime approval waiting points across transports.
use crate::common::*;
use crate::observation_common::*;
use crate::wss_common;
use minicore_host::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::{
    model::{ModelEvent, ModelFinishReason},
    tools::*,
};
use std::{sync::Arc, time::Duration};

fn call(events: &Events) {
    let id: minicore_host_runtime::ToolCallId = "same-call-id".parse().unwrap();
    events
        .send(ModelEvent::ToolCallStart {
            tool_call_id: id.clone(),
            tool_name: "ask_fixture".parse().unwrap(),
        })
        .unwrap();
    events
        .send(ModelEvent::tool_call_arguments_delta(id.clone(), "{}"))
        .unwrap();
    events
        .send(ModelEvent::ToolCallEnd { tool_call_id: id })
        .unwrap();
    events
        .send(ModelEvent::Finish {
            reason: ModelFinishReason::ToolCalls,
        })
        .unwrap();
}
async fn pending(sub: &mut ClientSubscription) -> (ToolCallIdentity, InteractionId) {
    loop {
        if let ObservationEvent::Activity(ActivityEvent::InteractionRequested {
            source,
            interaction_id,
            data,
        }) = next(sub).await
        {
            assert!(matches!(data, InteractionRequestData::Approval { .. }));
            return (source, interaction_id);
        }
    }
}
async fn observed(client: &HostClient, session: &SessionClient) -> ClientSubscription {
    client
        .subscribe(
            request(
                scope(&session.target()),
                &[EventCategory::Interaction, EventCategory::Completion],
            ),
            options(2000),
        )
        .await
        .unwrap()
}
fn kind(error: CallError) -> Option<FaultKind> {
    match error {
        CallError::Business(fault) => fault.kind(),
        _ => None,
    }
}

struct ApprovalPolicy;
impl ToolPolicy for ApprovalPolicy {
    fn decide(&self, _: ToolPolicyRequest<'_>) -> Result<ToolDecision, ToolPolicyError> {
        ToolDecision::require_approval(
            ApprovalRequest::new("permit actual fixture tool", ApprovalRisk::Low).unwrap(),
        )
    }
}
struct CountingTool {
    spec: ToolSpec,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}
impl Tool for CountingTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute<'a>(&'a self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'a> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async {
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("actually executed").unwrap(),
            ))
        })
    }
}
struct ApprovalResources {
    base: Arc<dyn ResourceResolver>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}
impl ResourceResolver for ApprovalResources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.base.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            let mut bound = self.base.resolve(config).await?;
            let mut tools = ToolSet::builder();
            tools.register(CountingTool {
                spec: ToolSpec::new(
                    "ask_fixture".parse().unwrap(),
                    "count actual execution",
                    serde_json::json!({"type":"object"}),
                )
                .unwrap(),
                calls: self.calls.clone(),
            });
            bound.execution = minicore_host_runtime::ExecutionConfig::new(
                bound.execution.model().clone(),
                bound.execution.reasoning(),
                tools.build().unwrap(),
                Some(Arc::new(ApprovalPolicy)),
                bound.execution.prompt().clone(),
            )
            .unwrap();
            Ok(bound)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approval_answers_allow_or_deny_and_survive_operator_replacement_and_pause() {
    for decision in [ApprovalDecision::AllowOnce, ApprovalDecision::Deny] {
        for transport in 0..3 {
            let (base, events, mut started) = resources(2, None);
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let host = Host::memory(Arc::new(ApprovalResources {
                base,
                calls: calls.clone(),
            }))
            .unwrap();
            let server = if transport == 2 {
                Some(wss_common::Server::start(host.clone()).await)
            } else {
                None
            };
            let (operator, pipe) = match &server {
                Some(server) => (server.client(wss_common::FIRST).await.unwrap(), None),
                None if transport == 1 => {
                    let (client, task) = stdio_pipes(host.clone()).await;
                    (client, Some(task))
                }
                _ => (HostClient::in_process(host.clone()).unwrap(), None),
            };
            let session = create(&operator).await;
            let mut sub = observed(&operator, &session).await;
            session
                .send(
                    BindingExpectation::Current {},
                    input("approval"),
                    options(2000),
                )
                .await
                .unwrap();
            started.recv().await.unwrap();
            call(&events[0]);
            let (source, id) = pending(&mut sub).await;
            assert_eq!(id.as_str().len(), 20);
            assert_eq!(
                kind(
                    session
                        .answer_interaction(
                            BindingExpectation::Current {},
                            op_id(),
                            InteractionId::new().unwrap(),
                            decision,
                            options(2000),
                        )
                        .await
                        .unwrap_err()
                ),
                Some(FaultKind::SessionInteractionNotPending)
            );
            let observer = HostClient::in_process(host.clone()).unwrap();
            assert_eq!(
                kind(
                    observer
                        .session(session.target())
                        .answer_interaction(
                            BindingExpectation::Current {},
                            op_id(),
                            id.clone(),
                            decision,
                            options(2000)
                        )
                        .await
                        .unwrap_err()
                ),
                Some(FaultKind::HostAccessReadOnly)
            );
            session
                .pause(BindingExpectation::Current {}, op_id(), options(2000))
                .await
                .unwrap();
            operator.close();
            tokio::time::timeout(Duration::from_secs(3), async {
                while observer.info(options(2000)).await.unwrap().control.occupied {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let (replacement, replacement_pipe) = match &server {
                Some(server) => (server.client(wss_common::FIRST).await.unwrap(), None),
                None if transport == 1 => {
                    let (client, task) = stdio_pipes(host.clone()).await;
                    (client, Some(task))
                }
                _ => (HostClient::in_process(host.clone()).unwrap(), None),
            };
            assert!(replacement.initial_info().can_operate);
            let target = replacement.session(session.target());
            let mut sub = observed(&replacement, &target).await;
            let receipt = target
                .answer_interaction(
                    BindingExpectation::Current {},
                    op_id(),
                    id.clone(),
                    decision,
                    options(2000),
                )
                .await
                .unwrap();
            assert_eq!(receipt.result.status, InteractionAnswerStatus::Answered);
            assert_eq!(receipt.interaction_id, id);
            assert_eq!(
                target.state(options(2000)).await.unwrap().data.scheduling,
                Scheduling::Paused
            );
            assert!(
                target
                    .answer_interaction(
                        BindingExpectation::Current {},
                        op_id(),
                        id.clone(),
                        decision,
                        options(2000)
                    )
                    .await
                    .is_err()
            );
            let mut resolutions = 0;
            let mut tool_result = None;
            while resolutions == 0 || tool_result.is_none() {
                match next(&mut sub).await {
                    ObservationEvent::Activity(ActivityEvent::InteractionResolved {
                        interaction_id,
                        data,
                        ..
                    }) => {
                        assert_eq!(interaction_id, id);
                        assert_eq!(data.resolution, InteractionResolution::Answered);
                        resolutions += 1;
                    }
                    ObservationEvent::Activity(ActivityEvent::ToolFinished { data, .. }) => {
                        tool_result = Some(data.result);
                    }
                    _ => {}
                }
            }
            assert_eq!(
                target.state(options(2000)).await.unwrap().data.scheduling,
                Scheduling::Paused
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(80), started.recv())
                    .await
                    .is_err(),
                "next model step must wait while Session remains explicitly paused"
            );
            target
                .resume(BindingExpectation::Current {}, op_id(), options(2000))
                .await
                .unwrap();
            started.recv().await.unwrap();
            finish(&events[1]);
            loop {
                if let ObservationEvent::Activity(ActivityEvent::TurnFinished {
                    source: ended,
                    ..
                }) = next(&mut sub).await
                {
                    assert_eq!(ended, source.turn);
                    break;
                }
            }
            assert_eq!(resolutions, 1);
            let outcome = tool_result.unwrap().outcome;
            assert_eq!(
                outcome,
                if decision == ApprovalDecision::AllowOnce {
                    ToolResultOutcome::Success
                } else {
                    ToolResultOutcome::Denied
                }
            );
            assert_eq!(
                calls.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(decision == ApprovalDecision::AllowOnce)
            );
            replacement.close();
            observer.close();
            if let Some(task) = replacement_pipe {
                task.await.unwrap().unwrap();
            }
            if let Some(task) = pipe {
                task.await.unwrap().unwrap();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_before_answer_rejects_it_and_answer_before_cancel_keeps_the_answered_fact() {
    for answer_first in [false, true] {
        let (base, events, mut started) = resources(2, None);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let host = Host::memory(Arc::new(ApprovalResources {
            base,
            calls: calls.clone(),
        }))
        .unwrap();
        let (client, server) = stdio_pipes(host).await;
        let session = create(&client).await;
        let mut sub = observed(&client, &session).await;
        session
            .send(
                BindingExpectation::Current {},
                input("order"),
                options(2000),
            )
            .await
            .unwrap();
        started.recv().await.unwrap();
        call(&events[0]);
        let (source, id) = pending(&mut sub).await;
        if answer_first {
            session
                .answer_interaction(
                    BindingExpectation::Current {},
                    op_id(),
                    id.clone(),
                    ApprovalDecision::AllowOnce,
                    options(2000),
                )
                .await
                .unwrap();
        }
        session
            .cancel_turn(
                BindingExpectation::Current {},
                op_id(),
                source.turn.turn_id.clone(),
                false,
                options(2000),
            )
            .await
            .unwrap();
        if !answer_first {
            assert!(
                session
                    .answer_interaction(
                        BindingExpectation::Current {},
                        op_id(),
                        id.clone(),
                        ApprovalDecision::AllowOnce,
                        options(2000),
                    )
                    .await
                    .is_err()
            );
        }
        let mut resolutions = Vec::new();
        loop {
            match next(&mut sub).await {
                ObservationEvent::Activity(ActivityEvent::InteractionResolved {
                    interaction_id,
                    data,
                    ..
                }) => {
                    assert_eq!(interaction_id, id);
                    resolutions.push(data.resolution);
                }
                ObservationEvent::Activity(ActivityEvent::TurnFinished {
                    source: actual,
                    data,
                }) => {
                    assert_eq!(actual, source.turn);
                    assert_eq!(data.outcome, Some(TurnOutcome::Cancelled));
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(
            resolutions,
            vec![if answer_first {
                InteractionResolution::Answered
            } else {
                InteractionResolution::Cancelled
            }]
        );
        client.close();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_session_interactions_with_reused_tool_ids_answer_only_the_named_wait() {
    let (base, events, mut started) = resources(4, None);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let host = Host::memory(Arc::new(ApprovalResources {
        base,
        calls: calls.clone(),
    }))
    .unwrap();
    let (client, server) = stdio_pipes(host).await;
    let first = create(&client).await;
    let second = create(&client).await;
    let mut a = observed(&client, &first).await;
    let mut b = observed(&client, &second).await;
    first
        .send(
            BindingExpectation::Current {},
            input("first"),
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    call(&events[0]);
    let (source_a, id_a) = pending(&mut a).await;
    second
        .send(
            BindingExpectation::Current {},
            input("second"),
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    call(&events[1]);
    let (source_b, id_b) = pending(&mut b).await;
    assert_eq!(source_a.tool_call_id, source_b.tool_call_id);
    assert_ne!(id_a, id_b);
    assert_eq!(
        kind(
            second
                .answer_interaction(
                    BindingExpectation::Current {},
                    op_id(),
                    id_a.clone(),
                    ApprovalDecision::AllowOnce,
                    options(2000)
                )
                .await
                .unwrap_err()
        ),
        Some(FaultKind::SessionInteractionNotPending)
    );
    first
        .answer_interaction(
            BindingExpectation::Current {},
            op_id(),
            id_a,
            ApprovalDecision::AllowOnce,
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    assert!(
        second
            .state(options(2000))
            .await
            .unwrap()
            .data
            .pending_interactions
            .iter()
            .any(|pending| pending.interaction_id == id_b)
    );
    second
        .answer_interaction(
            BindingExpectation::Current {},
            op_id(),
            id_b,
            ApprovalDecision::AllowOnce,
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    finish(&events[2]);
    finish(&events[3]);
    turn_finished(&mut a).await;
    turn_finished(&mut b).await;
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    client.close();
    server.await.unwrap().unwrap();
}

#[test]
fn answer_payload_rejects_unregistered_shapes() {
    let target = SessionTarget {
        session_id: SessionId::new().unwrap(),
    };
    let op = OperationId::new().unwrap();
    let id = InteractionId::new().unwrap();
    for value in [
        serde_json::json!({"binding":{"mode":"current"},"target": target, "operation_id": op, "interaction_id": id, "decision": "always"}),
        serde_json::json!({"binding":{"mode":"current"},"target": target, "operation_id": op, "interaction_id": id, "decision": "allow_once", "permission": "admin"}),
        serde_json::json!({"decision": "allow_once"}),
    ] {
        assert!(serde_json::from_value::<InteractionAnswerRequest>(value).is_err());
    }
}

struct DeadlineResources {
    base: Arc<dyn ResourceResolver>,
}
impl ResourceResolver for DeadlineResources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.base.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            let mut bound = self.base.resolve(config).await?;
            bound.options.deadline = Some(tokio::time::Instant::now() + Duration::from_secs(2));
            Ok(bound)
        })
    }
}
#[derive(Clone, Copy)]
enum BeforeDeadline {
    Pending,
    Answer,
    Cancel,
}
async fn settle_at_original_deadline(before: BeforeDeadline) {
    let (base, events, mut started) = resources(2, None);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let base: Arc<dyn ResourceResolver> = Arc::new(ApprovalResources {
        base,
        calls: calls.clone(),
    });
    let host = Host::memory(Arc::new(DeadlineResources { base })).unwrap();
    let (client, server) = stdio_pipes(host).await;
    let session = create(&client).await;
    let mut sub = observed(&client, &session).await;
    session
        .send(
            BindingExpectation::Current {},
            input("original deadline"),
            options(2000),
        )
        .await
        .unwrap();
    started.recv().await.unwrap();
    call(&events[0]);
    let (source, id) = pending(&mut sub).await;
    match before {
        BeforeDeadline::Pending => {}
        BeforeDeadline::Answer => {
            session
                .answer_interaction(
                    BindingExpectation::Current {},
                    op_id(),
                    id.clone(),
                    ApprovalDecision::AllowOnce,
                    options(2000),
                )
                .await
                .unwrap();
            started.recv().await.unwrap();
        }
        BeforeDeadline::Cancel => {
            session
                .cancel_turn(
                    BindingExpectation::Current {},
                    op_id(),
                    source.turn.turn_id.clone(),
                    false,
                    options(2000),
                )
                .await
                .unwrap();
        }
    }
    let mut resolutions = Vec::new();
    let mut tool_results = Vec::new();
    loop {
        match next(&mut sub).await {
            ObservationEvent::Activity(ActivityEvent::InteractionResolved {
                source: actual,
                interaction_id,
                data,
            }) => {
                assert_eq!(actual, source);
                assert_eq!(interaction_id, id);
                resolutions.push(serde_json::to_value(data.resolution).unwrap());
            }
            ObservationEvent::Activity(ActivityEvent::ToolFinished { data, .. }) => {
                tool_results.push(data.result.outcome);
            }
            ObservationEvent::Activity(ActivityEvent::TurnFinished {
                source: actual,
                data,
            }) => {
                assert_eq!(actual, source.turn);
                assert_eq!(data.outcome, Some(TurnOutcome::Cancelled));
                break;
            }
            _ => {}
        }
    }
    assert!(
        session
            .answer_interaction(
                BindingExpectation::Current {},
                op_id(),
                id,
                ApprovalDecision::AllowOnce,
                options(2000)
            )
            .await
            .is_err()
    );
    assert!(
        session
            .state(options(2000))
            .await
            .unwrap()
            .data
            .pending_interactions
            .is_empty()
    );
    let (resolution, tool_outcome) = match before {
        BeforeDeadline::Pending => ("expired", ToolResultOutcome::Cancelled),
        BeforeDeadline::Cancel => ("cancelled", ToolResultOutcome::Cancelled),
        BeforeDeadline::Answer => ("answered", ToolResultOutcome::Success),
    };
    assert_eq!(resolutions, [serde_json::json!(resolution)]);
    assert_eq!(tool_results, [tool_outcome]);
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        usize::from(matches!(before, BeforeDeadline::Answer))
    );
    client.close();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn original_deadline_expires_cancels_and_keeps_answered_approval() {
    for before in [
        BeforeDeadline::Pending,
        BeforeDeadline::Answer,
        BeforeDeadline::Cancel,
    ] {
        settle_at_original_deadline(before).await;
    }
}
