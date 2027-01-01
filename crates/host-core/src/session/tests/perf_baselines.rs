//! Ignored micro-benchmarks and staged baselines for input binding (1k / 10k / 50k),
//! request preparation + provenance projection, observation fan-out, and serial tool batching.
//! Run with:
//!   cargo test --release --locked -p minicore-host-core --lib perf_baselines -- --ignored --nocapture
use super::*;
use crate::control::ConnectionRegistry;
use crate::observation::{ActivityEvent, ObservationEvent};
use minicore_host_protocol::{ModelOutputIdentity, OutputDelta};
use minicore_host_runtime::{
    AssistantHistory, Text, UserHistory, UserMessageKind,
    model::{AssistantPart, ModelFinishReason, ToolCall, Usage},
    prompt::{PromptHistory, PromptProvider, PromptRequest},
    tools::{ToolBatchContext, ToolBatchEvent, ToolBatchHost, ToolBatchStop, run_tool_batch},
};
use std::time::{Duration, Instant};

fn seed_session_with_messages(count: usize) -> Fixture {
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    {
        let mut state = fixture.session.state.lock().unwrap();
        state.transcript.loaded = true;
        state.transcript.records = Some(Arc::new(Vec::new()));
        state
            .inbox
            .bound_ids
            .extend((0..count).map(|_| MessageId::new().unwrap()));
        // Keep queue order monotonic past the seeded records.
        for _ in 0..count {
            let _ = state.inbox.user.alloc_order(InputQueue::NextTurn).unwrap();
        }
    }
    fixture
}

fn attach_active_turn(session: &Arc<SessionController>, turn_id: &TurnId) -> crate::TurnCapability {
    let binding = crate::PreparedTurnBinding::new(
        session,
        crate::TurnSource {
            host_id: session.host_id.clone(),
            host_incarnation: session.incarnation.clone(),
            task_message_id: None,
            session: SessionRef {
                agent_id: session.agent_id(),
                session_id: session.id.clone(),
            },
            turn: TurnRef {
                session_id: session.id.clone(),
                turn_id: turn_id.clone(),
            },
        },
        &session.access,
    );
    let (activation, cleanup) = binding.activate();
    let mut state = session.state.lock().unwrap();
    let start_history = state.transcript.runtime_items.len();
    let config = state.info.config.clone();
    let descriptor = ModelDescriptor::new(
        "test/model".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto]),
        true,
    )
    .unwrap();
    state.runner.active = Some(runner::ActiveTurn {
        delegation: None,
        delegation_accepted_at: None,
        binding_revision: 0,
        remote_generation: 0,
        external_turn: Default::default(),
        replay_origin: None,
        history_scope: Default::default(),
        binding_epoch: state.binding_epoch,
        started_at: Instant::now(),
        _activation: activation,
        tool_cleanup: runner::tool_cleanup::ToolCleanupWork::new(cleanup),
        context_binding: crate::context::BoundContextConfiguration::new(&config, &descriptor),
        usage_source: None,
        info: TurnInfo {
            id: turn_id.clone(),
            session_id: session.id.clone(),
            load_id: LoadId::new().unwrap(),
            state: TurnState::Running,
            config_revision: state.info.config_revision,
            config,
            outcome: None,
            requests: 0,
            tool_rounds: 0,
            phase: None,
            model_retry: None,
            model_attempts: Vec::new(),
            fault: None,
            cleanup_faults: Vec::new(),
            context_used_tokens: None,
            context_window_tokens: None,
        },
        loop_id: LoopId::new().unwrap(),
        cancellation: CancellationToken::new(),
        bound_inputs: Vec::new(),
        start_history,
        start_record: state.transcript.position as usize,
        save_cursor: start_history,
        pending_partial: None,
        deadline_expired: false,
        partial_accepted: false,
        terminal_accepted: false,
        pending_interaction: None,
        approval_active: None,
    });
    binding.capability()
}

#[tokio::test]
async fn finished_discards_only_the_matching_target_and_turn_drop_releases_the_rest() {
    use crate::turn_binding::ApprovedAgentTarget;
    use minicore_host_runtime::tools::ToolResultOutcome;

    let f = seed_session_with_messages(0);
    let turn_id = TurnId::new().unwrap();
    let capability = attach_active_turn(&f.session, &turn_id);
    let ids = ["interrupted", "other", "unobserved"].map(|id| ToolCallId::new(id).unwrap());
    for id in &ids {
        capability.record_approved_agent_target(id, ApprovedAgentTarget::Children(Vec::new()));
    }
    let finish = |turn_id, call_id| {
        runner::interaction::SessionToolHost {
            session: f.session.clone(),
            turn_id,
        }
        .observe(ToolBatchEvent::Finished {
            call_id,
            outcome: ToolResultOutcome::Cancelled,
            output_bytes: 0,
        });
    };
    finish(TurnId::new().unwrap(), ids[1].clone());
    finish(turn_id, ids[0].clone());
    assert!(capability.take_approved_agent_target(&ids[0]).is_none());
    assert!(capability.take_approved_agent_target(&ids[1]).is_some());
    drop(f.session.lock().runner.active.take());
    assert!(capability.take_approved_agent_target(&ids[2]).is_none());
}

#[tokio::test]
async fn duplicate_message_ids_bind_independently_and_remain_removable_while_queued() {
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![final_events("a"), final_events("b")]),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    let id = MessageId::new().unwrap();
    let enqueue = |text: &str| {
        session
            .send(
                &caller,
                MessageInput {
                    message_id: id.clone(),
                    mode: MessageMode::FollowUp,
                    text: text.into(),
                    in_reply_to: None,
                },
            )
            .unwrap()
    };
    let remove = || {
        session.remove_control(
            &caller,
            InputRemoveRequest {
                binding: BindingExpectation::Current {},
                target: session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
                message_id: id.clone(),
                expected_controller_revision: None,
            },
        )
    };
    session.pause(&caller).unwrap();
    // A reopened Session must wait for the journal before choosing its preview.
    session.lock().transcript.preview_needs_history = true;
    enqueue(&"界".repeat(1024));
    remove().unwrap();
    assert_eq!(
        remove().unwrap_err().kind(),
        Some(FaultKind::SessionInputNotFound)
    );
    enqueue("first");
    enqueue("second");
    session.resume(&caller).unwrap();
    until(&fixture, |s| s.runner.completed.len() == 2).await;
    let (first, second) = {
        let state = session.lock();
        let second = state.runner.last_visible_result.as_ref().unwrap().clone();
        let first = state
            .runner
            .completed
            .keys()
            .find(|id| *id != &second)
            .unwrap()
            .clone();
        (first, second)
    };
    for (turn, expected, position) in [(&first, "first", 0), (&second, "second", 3)] {
        let result = session
            .retained_result_snapshot(&caller, turn)
            .unwrap()
            .unwrap();
        assert_eq!(result.history().len(), 2);
        let input = result.history()[0];
        assert_eq!(input.position, position);
        assert!(
            matches!(&input.item, HistoryItemData::User {message_id: Some(bound), text, ..} if bound == &id && text == expected)
        );
    }
    session.pause(&caller).unwrap();
    enqueue("remove despite earlier binding");
    remove().unwrap();
    session
        .control(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: session.session_ref().into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Unload,
        )
        .unwrap();
    assert_eq!(
        remove().unwrap_err().kind(),
        Some(FaultKind::SessionInputAlreadyBound)
    );
    let state = session.lock();
    assert!(!state.inbox.has_any_input());
    assert!(state.transcript.records.is_none());
    assert!(state.transcript.runtime_items.is_empty());
    assert_eq!(
        state.info.first_user_preview.as_deref(),
        Some(format!("{}…", "界".repeat(159)).as_str())
    );
}

#[tokio::test]
#[ignore = "performance measurement; run with --release -- --ignored --nocapture"]
async fn perf_input_binding_1k_10k_50k() {
    const ITERS: usize = 200;
    for &existing in &[1_000usize, 10_000, 50_000] {
        let fixture = seed_session_with_messages(existing);
        let turn_id = TurnId::new().unwrap();
        attach_active_turn(&fixture.session, &turn_id);
        let mut total_bind = Duration::ZERO;
        {
            let mut state = fixture.session.state.lock().unwrap();
            for i in 0..ITERS {
                let message = MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::Steer,
                    text: format!("bench steer message {i}"),
                    in_reply_to: None,
                };
                let runtime = UserInput::text(&message.text).unwrap();
                let _ = fixture
                    .session
                    .accept_message_locked(&mut state, message, runtime, MessageSource::User {})
                    .unwrap();
                let started = Instant::now();
                let batch = take_batch(&mut state, false, &turn_id);
                let _records = fixture.session.accept_bound_inputs(&mut state, batch);
                total_bind += started.elapsed();
            }
        }
        let per_bind_us = total_bind.as_secs_f64() * 1_000_000.0 / (ITERS as f64);
        println!(
            "[perf_input_binding] existing={existing:>6} iters={ITERS} total_ms={:.3} per_bind_us={per_bind_us:.2}",
            total_bind.as_secs_f64() * 1_000.0
        );
    }
}

#[tokio::test]
#[ignore = "performance baseline; run with --release -- --ignored --nocapture"]
async fn perf_request_preparation_and_provenance_baseline() {
    let provider = DefaultPromptProvider::new(Some(Text::new("Host framework instructions.")));
    let descriptor = ModelDescriptor::new(
        "test/model".parse().unwrap(),
        128_000,
        BTreeSet::from([ReasoningPreference::Auto]),
        true,
    )
    .unwrap();
    let loop_id = LoopId::new().unwrap();
    let turn_id = TurnId::new().unwrap();
    let now = Timestamp::now();
    for &turns in &[25usize, 100, 250] {
        let mut raw = Vec::with_capacity(turns * 2);
        let mut provenance = transcript::provenance::InputProvenance::default();
        for i in 0..turns {
            let source = if i % 2 == 0 {
                MessageSource::User {}
            } else {
                MessageSource::Agent {
                    source: SessionRef {
                        agent_id: AgentId::new().unwrap(),
                        session_id: SessionId::new().unwrap(),
                    },
                    agent_name: Some("Coder".into()),
                    role: Some("engineer".into()),
                    relation: Some(AgentMessageRelation::Child),
                    message_kind: Some(AgentMessageKind::Result),
                }
            };
            let user = UserHistory {
                loop_id,
                kind: UserMessageKind::Prompt,
                input: UserInput::text(format!("Prompt turn {i}: {}", "x".repeat(200))).unwrap(),
            };
            let entry = HistoryEntry::Input {
                received_at: now,
                turn_id: turn_id.clone(),
                message_id: MessageId::new().unwrap(),
                source,
                mode: MessageMode::Steer,
                in_reply_to: None,
                user: user.clone(),
            };
            provenance.record(raw.len(), &entry);
            raw.push(HistoryItem::User(user));
            raw.push(HistoryItem::Assistant(AssistantHistory {
                loop_id,
                request_index: i as u32,
                model: "test/model".parse().unwrap(),
                reasoning: ReasoningPreference::Auto,
                content: vec![AssistantPart::Text(
                    format!("Reply {i}: {}", "y".repeat(300)).into(),
                )],
                provider_replay: None,
                finish_reason: ModelFinishReason::Stop,
                usage: Usage::new(100, 50, 0),
                timing: None,
            }));
        }
        let view = minicore_host_runtime::HistoryView::new(&[], &raw);
        let iters = 100usize;
        let mut prepare_total = Duration::ZERO;
        let mut provenance_total = Duration::ZERO;
        let cancel = CancellationToken::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        for step in 0..iters {
            let t0 = Instant::now();
            let prompt = provider
                .prepare(PromptRequest {
                    loop_id,
                    request_index: step as u32,
                    history: PromptHistory::Runtime(view),
                    model: &descriptor,
                    reasoning: ReasoningPreference::Auto,
                    tools: &[],
                    cancellation: cancel.clone(),
                    deadline,
                })
                .await
                .unwrap();
            prepare_total += t0.elapsed();
            let t1 = Instant::now();
            let _projected = provenance.project(view, prompt).unwrap();
            provenance_total += t1.elapsed();
        }
        println!(
            "[perf_request_prep] items={:>4} (user_msgs={:>3}) iters={iters} prepare_us={:.2} provenance_us={:.2}",
            raw.len(),
            turns,
            prepare_total.as_secs_f64() * 1_000_000.0 / iters as f64,
            provenance_total.as_secs_f64() * 1_000_000.0 / iters as f64,
        );
    }
}

#[tokio::test]
#[ignore = "performance baseline; run with --release -- --ignored --nocapture"]
async fn perf_native_run_prompt_with_bound_prompt() {
    let descriptor = model(vec![]).descriptor.clone();
    let cancel = CancellationToken::new();
    let loop_id = LoopId::new().unwrap();
    const ITERS: u32 = 100;
    for turns in [25, 100, 250] {
        let fixture = seed_session_with_messages(0);
        let session = &fixture.session;
        let prompt = crate::runtime_resources::test_bound_prompt(session.id.clone(), || None);
        let history = {
            let mut state = session.lock();
            for record in test_history_records(&session.id, compaction::seed_entries(turns)) {
                state.transcript.push_record(record).unwrap();
            }
            state.transcript.rebuild_context().unwrap();
            compactor::prompt::RequestHistory::new(&state).unwrap()
        };
        let mut elapsed = Duration::ZERO;
        for index in 0..ITERS {
            let target = history_projection::NativeProjection::capture(&session.lock()).unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let start = Instant::now();
            let prepared = history
                .run_prompt(
                    &prompt,
                    target,
                    loop_id,
                    index,
                    &descriptor,
                    ReasoningPreference::Auto,
                    &[],
                    &cancel,
                    deadline,
                )
                .await
                .unwrap();
            elapsed += start.elapsed();
            assert_eq!(prepared.messages.len(), 2 * turns + 1);
        }
        println!(
            "[perf_native_run_prompt] items={} iters={ITERS} run_prompt_us={:.2}",
            history.view().len(),
            elapsed.as_secs_f64() * 1_000_000.0 / f64::from(ITERS),
        );
    }
}

#[tokio::test]
#[ignore = "performance baseline; run with --release -- --ignored --nocapture"]
async fn perf_observation_fanout_baseline() {
    let host_id = HostId::new().unwrap();
    let incarnation = HostIncarnation::new().unwrap();
    let agent_id = AgentId::new().unwrap();
    let session_id = SessionId::new().unwrap();
    let turn_id = TurnId::new().unwrap();
    let load_id = LoadId::new().unwrap();
    let event = ObservationEvent::Activity(ActivityEvent::ModelOutput {
        source: ModelOutputIdentity {
            turn: TurnIdentity {
                session: SessionIdentity {
                    host_id: host_id.clone(),
                    host_incarnation: incarnation.clone(),
                    agent_id: agent_id.clone(),
                    session_id: session_id.clone(),
                },
                turn_id,
                load_id: Some(load_id),
            },
            response_index: 0,
        },
        data: OutputDelta {
            channel: "text".into(),
            start: 128,
            end: 150,
            text: "streaming token chunk ".into(),
        },
    });
    const EVENTS: usize = 10_000;
    for &subs in &[1usize, 10, 50] {
        let registry = ConnectionRegistry::new(host_id.clone(), incarnation.clone());
        let conn = registry.connect().unwrap();
        let caller = conn.caller();
        let mut active = Vec::with_capacity(subs);
        for _ in 0..subs {
            active.push(
                registry
                    .observation
                    .register(
                        &caller,
                        &registry,
                        SubscribeRequest {
                            push_kinds: None,
                            scope: SubscriptionScope::Session {
                                session_id: session_id.clone(),
                            },
                            categories: BTreeSet::from([EventCategory::Output]),
                        },
                    )
                    .unwrap(),
            );
        }
        let started = Instant::now();
        for _ in 0..EVENTS {
            registry.observation.publish_scoped(event.clone(), true);
        }
        let elapsed = started.elapsed();
        drop(active);
        println!(
            "[perf_observation_fanout] subs={subs:>2} events={EVENTS} total_ms={:.3} per_event_us={:.2}",
            elapsed.as_secs_f64() * 1_000.0,
            elapsed.as_secs_f64() * 1_000_000.0 / EVENTS as f64,
        );
    }
}

struct BenchReadTool {
    spec: ToolSpec,
    delay: Duration,
}
impl Tool for BenchReadTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn execute<'a>(&'a self, _: ToolInvocation, _: ToolContext) -> ToolFuture<'a> {
        let delay = self.delay;
        Box::pin(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Ok(ToolExecutionOutcome::Completed(
                ToolOutput::new("ok").unwrap(),
            ))
        })
    }
}
struct NoopBatchHost;
impl ToolBatchHost for NoopBatchHost {
    fn observe(&self, _: ToolBatchEvent) {}
    fn request_interaction(
        &self,
        _: minicore_host_runtime::PendingInteraction,
        _: tokio::sync::oneshot::Sender<ApprovalDecision>,
    ) -> Result<(), ToolBatchStop> {
        Ok(())
    }
    fn finish_interaction(&self, _: minicore_host_runtime::InteractionId) {}
}

#[tokio::test]
#[ignore = "performance baseline; run with --release -- --ignored --nocapture"]
async fn perf_tool_batch_serial_baseline() {
    let host: Arc<dyn ToolBatchHost> = Arc::new(NoopBatchHost);
    for (label, delay) in [
        ("zero_io_4_calls", Duration::ZERO),
        ("5ms_io_4_calls", Duration::from_millis(5)),
    ] {
        let mut builder = ToolSet::builder();
        builder.register_arc(Arc::new(BenchReadTool {
            spec: ToolSpec::new(
                "bench_read".parse().unwrap(),
                "bench read",
                serde_json::json!({"type": "object"}),
            )
            .unwrap(),
            delay,
        }));
        let execution = ExecutionConfig::new(
            model(vec![]),
            ReasoningPreference::Auto,
            builder.build().unwrap(),
            None,
            Arc::new(DefaultPromptProvider::new(None)),
        )
        .unwrap();
        let owned_calls: Vec<ToolCall> = (0..4)
            .map(|i| {
                ToolCall::new(
                    format!("call-{i}").parse().unwrap(),
                    "bench_read".parse().unwrap(),
                    serde_json::json!({}),
                    0,
                )
                .unwrap()
            })
            .collect();
        let refs: Vec<&ToolCall> = owned_calls.iter().collect();
        let iters = if delay.is_zero() { 500 } else { 10 };
        let started = Instant::now();
        for _ in 0..iters {
            let report = run_tool_batch(
                &execution,
                &refs,
                ToolBatchContext {
                    loop_id: LoopId::new().unwrap(),
                    request_index: 0,
                    cancellation: CancellationToken::new(),
                    deadline: None,
                    tool_timeout: Duration::from_secs(5),
                    output_emitter: None,
                },
                Arc::clone(&host),
            )
            .await;
            assert!(report.stop.is_none());
            assert_eq!(report.results.len(), 4);
        }
        let elapsed = started.elapsed();
        println!(
            "[perf_tool_batch] case={label:<16} iters={iters:>3} total_ms={:.3} per_batch_ms={:.3}",
            elapsed.as_secs_f64() * 1_000.0,
            elapsed.as_secs_f64() * 1_000.0 / iters as f64,
        );
    }
}
