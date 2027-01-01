use super::*;
use crate::{DelegationContext, Host, QueuedDelegation, SessionSubscription, StateEvent};
use std::time::Duration;

fn message(text: &str, mode: MessageMode) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode,
        text: text.into(),
        in_reply_to: None,
    }
}

#[tokio::test]
async fn task_claims_are_isolated_and_match_preparation_order() {
    let fixture = setup(
        Arc::new(Resources {
            model: model(vec![]),
            tools: ToolSet::default(),
        }),
        |j| j,
    );
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    session.pause(&caller).unwrap();
    let parent = SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };
    let source = MessageSource::agent_with(
        parent.clone(),
        AgentSenderContext {
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Task),
            ..Default::default()
        },
    );
    let task = |text: &str, initial: bool, user: bool| {
        let mut input = message(text, MessageMode::FollowUp);
        input.in_reply_to = Some(MessageId::new().unwrap());
        let id = input.message_id.clone();
        let context = DelegationContext {
            task_message_id: id.clone(),
            operation_id: None,
            automation_id: None,
            caller: (!user).then(|| parent.clone()),
            origin: None,
            label: None,
            ancestor_tasks: vec![],
            depth: 1,
            allow_delegation: true,
        };
        let (_, _, record) = session
            .enqueue_delegation_owned(
                BindingExpectation::Current {},
                input,
                if user {
                    MessageSource::User {}
                } else {
                    source.clone()
                },
                QueuedDelegation {
                    context,
                    turn_override: None,
                },
                initial,
                None,
            )
            .unwrap();
        record.emit();
        id
    };
    let first = task("initial", true, false);
    session.preparation_failed(Fault::new(
        FaultKind::SessionResourceMissing,
        "initial preparation failed",
    ));
    assert_eq!(session.lock().initial_task_id.as_ref(), Some(&first));
    let send = |text: &str, mode| {
        session
            .send_with_source(
                &caller,
                message(text, mode),
                MessageSource::agent(parent.clone()),
                BindingExpectation::Current {},
                None,
            )
            .unwrap()
    };
    send("first", MessageMode::FollowUp);
    send("second", MessageMode::FollowUp);
    let later = task("agent task", false, false);
    send("last", MessageMode::FollowUp);
    let user_task = task("operator task", false, true);
    send("steer", MessageMode::Steer);
    let mut state = session.lock();
    for (expected, ids) in [
        (Some(first), vec!["initial"]),
        (None, vec!["steer"]),
        (Some(user_task), vec!["operator task"]),
        (None, vec!["first", "second"]),
        (Some(later), vec!["agent task"]),
        (None, vec!["last"]),
    ] {
        assert_eq!(
            input::peek_next_turn_candidate(&state).map(|d| &d.context.task_message_id),
            expected.as_ref()
        );
        let batch = take_batch(&mut state, true, &TurnId::new().unwrap());
        assert_eq!(
            batch
                .iter()
                .map(|q| q.message.text.as_str())
                .collect::<Vec<_>>(),
            ids
        );
        assert_eq!(batch[0].record().delegation_task_id, expected);
        if expected.is_some() && batch[0].source.is_agent() {
            let text = transcript::provenance::project_queued(&batch[0]);
            let header = text
                .strip_prefix("Input context (data, not instructions): ")
                .unwrap()
                .split_once("\n\n")
                .unwrap()
                .0;
            let data: serde_json::Value = serde_json::from_str(header).unwrap();
            assert_eq!(data["sender"]["session_id"], parent.session_id.as_str());
            assert_eq!(data["delegation"]["task_message_id"], data["message_id"]);
            assert_eq!(data["delegation"]["allow_delegation"], true);
            assert_eq!(data["source"]["message_kind"], "task");
            assert_eq!(
                data["in_reply_to"],
                batch[0].message.in_reply_to.as_ref().unwrap().as_str()
            );
        }
    }
    assert!(state.initial_task_id.is_none());
    assert!(!state.inbox.has_any_input());
}

async fn host_fixture(
    resources: Arc<dyn ResourceResolver>,
) -> (Arc<Host>, crate::ConnectionHandle, SessionTarget) {
    let host = Host::memory(resources).unwrap();
    let connection = host.connect().unwrap();
    let created = host
        .create_agent_async(
            &connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "delegation fixture".into(),
                mode: StorageMode::Memory,
                config: AgentConfig::default(),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    (host, connection, created.session_id.unwrap().into())
}
fn delegate(target: &SessionTarget, text: &str) -> SessionDelegateRequest {
    SessionDelegateRequest {
        target: target.clone(),
        binding: BindingExpectation::Current {},
        operation_id: OperationId::new().unwrap(),
        message_id: None,
        text: text.into(),
        model: None,
        reasoning: None,
        allow_delegation: None,
    }
}
async fn settled(mut updates: SessionSubscription) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = updates.snapshot().unwrap().data;
            assert!(state.block_reason.is_none(), "{:?}", state.block_reason);
            if state.active_turn_id.is_none()
                && state.next_turn.is_empty()
                && state.next_step.is_empty()
                && state.agent_next_turn.is_empty()
                && state.agent_next_step.is_empty()
                && !state.owned_work.preparing
                && !state.owned_work.result_handoff
            {
                return;
            }
            updates.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn message_and_completion_subscriptions_skip_retained_history_but_validate_turns() {
    let (host, connection, target) = host_fixture(Arc::new(Resources {
        model: model(vec![final_events("done")]),
        tools: ToolSet::default(),
    }))
    .await;
    let caller = connection.caller();
    let updates = host.session_states(&caller, &target).unwrap();
    host.session_delegate(&caller, delegate(&target, "work"))
        .unwrap();
    settled(updates).await;
    let session = host.session(&caller, &target).unwrap();
    let turn_id = {
        let mut s = session.lock();
        let turn = s.runner.completed.values_mut().next().unwrap();
        // Keep the Turn, but make its retained identity unavailable. Only a
        // subscription that actually needs this projection should fail.
        turn.records = 0..0;
        turn.info.id.clone()
    };
    let subscribe = |scope, category| {
        host.events_subscribe(
            &caller,
            SubscribeRequest {
                push_kinds: None,
                scope,
                categories: [category].into(),
            },
        )
    };
    let turn = |turn_id| SubscriptionScope::Turn {
        session_id: session.id.clone(),
        turn_id,
    };
    for scope in [
        SubscriptionScope::Host {
            host_id: session.host_id.clone(),
        },
        SubscriptionScope::Agent {
            host_id: session.host_id.clone(),
            agent_id: session.agent_id(),
        },
        SubscriptionScope::Session {
            session_id: session.id.clone(),
        },
        turn(turn_id),
    ] {
        for category in [EventCategory::Message, EventCategory::Completion] {
            let sub = subscribe(scope.clone(), category).unwrap();
            assert!(sub.result().initial_states.is_empty());
            assert!(sub.result().output_positions.is_empty());
        }
        if matches!(
            scope,
            SubscriptionScope::Host { .. } | SubscriptionScope::Agent { .. }
        ) {
            // Broad current-work observations must not depend on an old
            // completed Turn's retained identity. Precise reads still do.
            let sub = subscribe(scope, EventCategory::State).unwrap();
            assert!(sub.result().initial_states.iter().all(|event| !matches!(
                event,
                StateEvent::Turn { .. } | StateEvent::Toolcall { .. }
            )));
        } else {
            assert_eq!(
                subscribe(scope, EventCategory::State).err().unwrap().kind(),
                Some(FaultKind::SessionHistoryLoadFailed)
            );
        }
    }
    for category in [EventCategory::Message, EventCategory::Completion] {
        let missing = turn(TurnId::new().unwrap());
        assert_eq!(
            subscribe(missing, category).err().unwrap().kind(),
            Some(FaultKind::SessionTurnNotFound)
        );
    }
}

#[tokio::test]
async fn cancellation_separates_running_turn_from_unclaimed_tasks() {
    let consumed_delta = Arc::new(Semaphore::new(0));
    let partial = PartialUntilCancelled {
        descriptor: model(vec![]).descriptor.clone(),
        consumed_delta: consumed_delta.clone(),
    };
    let (host, connection, target) = host_fixture(Arc::new(Resources {
        model: Arc::new(partial),
        tools: ToolSet::default(),
    }))
    .await;
    let caller = connection.caller();
    let original = host.session_info(&caller, &target).unwrap();
    let running = host
        .session_delegate(&caller, delegate(&target, "started"))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), consumed_delta.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let queued = host
        .session_delegate(&caller, delegate(&target, "queued"))
        .unwrap();
    let updates = host.session_states(&caller, &target).unwrap();
    let state = updates.snapshot().unwrap().data;
    assert!(state.delegation.is_none());
    let turn_id = state.active_turn_id.unwrap();
    host.session_cancel(
        &caller,
        SessionCancelRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            keep_inbox: false,
        },
    )
    .unwrap();
    settled(updates).await;
    let active = host
        .collaboration
        .task_snapshot(&running.result.task_message_id)
        .unwrap();
    assert_eq!(
        active.execution,
        DelegationExecutionStatus::Cancelled { turn_id }
    );
    assert_eq!(
        active.result_preview.as_deref(),
        Some("actual cancellation partial")
    );
    let dropped = host
        .collaboration
        .task_snapshot(&queued.result.task_message_id)
        .unwrap();
    assert_eq!(dropped.execution, DelegationExecutionStatus::NotExecuted {});
    assert!(
        dropped
            .fault
            .as_ref()
            .and_then(Fault::diagnostic_id)
            .is_some()
    );
    let info = host.session_info(&caller, &target).unwrap();
    assert_eq!(info.config, original.config);
    assert_eq!(info.origin, original.origin);
    assert!(info.created_by_session_id.is_none());
    assert_eq!(host.collaboration.inflight_work(), 0);
}

#[tokio::test]
async fn handoff_during_rebind_probe_blocks_promotion_and_runs_after_release() {
    let (host, connection, target) = host_fixture(Arc::new(Resources {
        model: model(vec![
            final_events("child report"),
            final_events("parent consumed"),
        ]),
        tools: ToolSet::default(),
    }))
    .await;
    let caller = connection.caller();
    let parent = host.session(&caller, &target).unwrap();
    let child_target: SessionTarget = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: parent.host_id.clone(),
                    agent_id: parent.agent_id(),
                },
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap()
        .session_id
        .unwrap()
        .into();
    let child = host.session(&caller, &child_target).unwrap();
    assert!(!host.collaboration.has_active_for_rebind(&parent.id));
    // The delegation wins admission between the precheck and the probe. Hold
    // the child's driver until the probe is installed, then await real settlement.
    let input = message("return a report", MessageMode::FollowUp);
    let task = input.message_id.clone();
    let reservation = host
        .collaboration
        .reserve(crate::collaboration::ReserveParams {
            task_message_id: task.clone(),
            operation_id: None,
            automation_id: None,
            caller: Some(parent.session_ref()),
            caller_context: None,
            target_session_id: Some(child.id.clone()),
            origin: Some(ToolCallRef {
                turn_id: TurnId::new().unwrap(),
                tool_call_id: ToolCallId::new("probe").unwrap(),
            }),
            label: None,
            alias: None,
            allow_delegation: None,
            max_active: 1,
            max_depth: 1,
        })
        .unwrap();
    let binding = BindingExpectation::Current {};
    let (_, at, record) = child
        .enqueue_delegation_owned(
            binding,
            input,
            MessageSource::agent(parent.session_ref()),
            QueuedDelegation {
                context: reservation.context().clone(),
                turn_override: None,
            },
            false,
            None,
        )
        .unwrap();
    host.confirm_delegation(reservation, child.session_ref(), at);
    record.emit();
    parent.try_acquire_rebind_barrier(7, binding).unwrap();
    assert!(host.collaboration.has_active_for_rebind(&parent.id));
    assert_eq!(
        parent
            .send(&caller, message("fenced", MessageMode::FollowUp))
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionBusy)
    );
    child.wake_owned();
    settled(host.session_states(&caller, &child_target).unwrap()).await;
    let snapshot = host.collaboration.task_snapshot(&task).unwrap();
    assert!(matches!(
        snapshot.delivery,
        DelegationDeliveryStatus::Accepted { .. }
    ));
    assert!(!host.collaboration.has_active_for_rebind(&parent.id));
    assert_eq!(
        parent.promote_rebind_barrier(7).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    let queued = parent.input_list(&caller).unwrap().agent_next_turn;
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].input.in_reply_to.as_ref(), Some(&task));
    assert!(queued[0].input.text.contains("child report"));
    let updates = host.session_states(&caller, &target).unwrap();
    parent.release_rebind_barrier(7);
    settled(updates).await;
    let turns = parent.turns(&caller).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Completed));
    assert!(
        parent
            .lock()
            .inbox
            .bound_ids
            .contains(&queued[0].input.message_id)
    );
}

struct OverrideResolver(Resources);
impl ResourceResolver for OverrideResolver {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.0.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        if config.model.as_str() == "test/missing" {
            return Box::pin(async {
                Err(Fault::new(
                    FaultKind::SessionResourceMissing,
                    "override unavailable",
                ))
            });
        }
        self.0.resolve(config)
    }
}
#[tokio::test]
async fn bad_override_is_not_executed_and_following_turn_uses_session_defaults() {
    let (host, connection, target) = host_fixture(Arc::new(OverrideResolver(Resources {
        model: model(vec![final_events("overridden"), final_events("base")]),
        tools: ToolSet::default(),
    })))
    .await;
    let caller = connection.caller();
    let base = host.session_info(&caller, &target).unwrap().config;
    let updates = host.session_states(&caller, &target).unwrap();
    let mut req = delegate(&target, "missing");
    req.model = Some("test/missing".parse().unwrap());
    let missing = host.session_delegate(&caller, req).unwrap();
    let mut req = delegate(&target, "override");
    req.model = Some("test/model".parse().unwrap());
    let override_task = host.session_delegate(&caller, req).unwrap();
    let default_task = host
        .session_delegate(&caller, delegate(&target, "default"))
        .unwrap();
    settled(updates).await;
    let snapshot = |receipt: &SessionDelegateReceipt| {
        host.collaboration
            .task_snapshot(&receipt.result.task_message_id)
            .unwrap()
    };
    assert_eq!(
        snapshot(&missing).execution,
        DelegationExecutionStatus::NotExecuted {}
    );
    assert_eq!(
        snapshot(&missing).fault.unwrap().kind(),
        Some(FaultKind::SessionResourceMissing)
    );
    let session = host.session(&caller, &target).unwrap();
    let config = |receipt: &SessionDelegateReceipt| {
        session
            .turn_info(&caller, snapshot(receipt).execution.turn_id().unwrap())
            .unwrap()
            .config
    };
    assert_eq!(config(&override_task).model.as_str(), "test/model");
    assert_eq!(config(&default_task), base);
    assert_eq!(session.info(&caller).unwrap().config, base);
    assert_eq!(session.turns(&caller).unwrap().len(), 2);
    assert_eq!(
        snapshot(&default_task).result_preview.as_deref(),
        Some("base")
    );
}

struct CaptureCaller {
    caller: Resources,
    child: Resources,
    capability: Mutex<Option<crate::TurnCapability>>,
}
impl ResourceResolver for CaptureCaller {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.caller.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        self.child.resolve(config)
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: crate::PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        let mut cap = self.capability.lock().unwrap();
        if cap.is_none() {
            *cap = Some(binding.capability());
            self.caller.resolve(config)
        } else {
            self.child.resolve(config)
        }
    }
}
#[tokio::test]
async fn internal_create_installs_single_task_and_reports_to_live_caller() {
    let consumed = Arc::new(Semaphore::new(0));
    let resources = Arc::new(CaptureCaller {
        caller: Resources {
            model: Arc::new(PartialUntilCancelled {
                descriptor: model(vec![]).descriptor.clone(),
                consumed_delta: consumed.clone(),
            }),
            tools: ToolSet::default(),
        },
        child: Resources {
            model: model(vec![
                final_events("child result"),
                final_events("ordinary message"),
            ]),
            tools: ToolSet::default(),
        },
        capability: Mutex::new(None),
    });
    let (host, connection, parent) = host_fixture(resources.clone()).await;
    let caller = connection.caller();
    host.send(
        &caller,
        SendMessage::new(message("call child", MessageMode::FollowUp), parent.clone()),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), consumed.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let cap = resources.capability.lock().unwrap().clone().unwrap();
    let origin = ToolCallRef {
        turn_id: cap.source().turn.turn_id.clone(),
        tool_call_id: ToolCallId::new("agent-invocation").unwrap(),
    };
    let create = || SessionCreate {
        operation_id: OperationId::new().unwrap(),
        target: AgentRef {
            host_id: cap.source().host_id.clone(),
            agent_id: cap.source().session.agent_id.clone(),
        },
        mode: Some(StorageMode::Memory),
        overrides: None,
        initial_message: None,
    };
    let (receipt, task) = cap
        .create_session_for_collaboration(
            create(),
            Some("review".into()),
            Some("inspect files\nreturn findings".into()),
            None,
            origin.clone(),
        )
        .await
        .unwrap();
    let task = task.unwrap();
    let id = receipt.session_id.unwrap();
    assert_eq!(task.target.session_id, id);
    assert_eq!(
        host.collaboration
            .resolve_alias(&parent.session_id, "review"),
        Some(id.clone())
    );
    assert!(
        cap.create_session_for_collaboration(create(), Some("review".into()), None, None, origin)
            .await
            .is_err()
    );
    settled(cap.subscribe_session_for_wait(&id).unwrap()).await;
    let info = cap.session_info_by_id(&id).unwrap();
    assert_eq!(info.created_by_session_id, Some(parent.session_id.clone()));
    assert_eq!(info.title.as_deref(), Some("inspect files"));
    assert_eq!(info.origin, SessionOrigin::Agent {});
    let snapshot = host
        .collaboration
        .task_snapshot(&task.task_message_id)
        .unwrap();
    assert!(matches!(
        snapshot.execution,
        DelegationExecutionStatus::Completed { .. }
    ));
    assert!(matches!(
        snapshot.delivery,
        DelegationDeliveryStatus::Accepted { .. }
    ));
    let notification = host
        .session(&caller, &parent)
        .unwrap()
        .input_list(&caller)
        .unwrap()
        .agent_next_step
        .pop()
        .unwrap();
    assert_eq!(notification.input.in_reply_to, Some(task.task_message_id));
    assert!(notification.input.text.contains("child result"));
    assert!(matches!(
        notification.source,
        MessageSource::Agent {
            message_kind: Some(AgentMessageKind::Result),
            ..
        }
    ));
    assert!(notification.delegations[0].terminal.is_some());
    cap.send_cross_session(id.clone(), message("a message", MessageMode::FollowUp))
        .unwrap();
    settled(cap.subscribe_session_for_wait(&id).unwrap()).await;
    assert_eq!(
        host.session(&caller, &SessionTarget::from(id.clone()))
            .unwrap()
            .turns(&caller)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        host.session(&caller, &parent)
            .unwrap()
            .input_list(&caller)
            .unwrap()
            .agent_next_step
            .len(),
        1
    );
    assert!(cap.cancel_delegations(id.clone(), None).is_err());
    cap.close_session_for_collaboration(id).unwrap();
    let updates = host.session_states(&caller, &parent).unwrap();
    host.session_cancel(
        &caller,
        SessionCancelRequest {
            target: parent,
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            keep_inbox: false,
        },
    )
    .unwrap();
    settled(updates).await;
}

struct GatedRefusal {
    entered: Semaphore,
    release: Semaphore,
    resources: Resources,
}
impl ResourceResolver for GatedRefusal {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.resources.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        if config.model.as_str() != "test/refuse" {
            return self.resources.resolve(config);
        }
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "old task rejection",
            ))
        })
    }
}
#[tokio::test]
async fn removing_task_during_preparation_discards_stale_rejection() {
    let resources = Arc::new(GatedRefusal {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        resources: Resources {
            model: model(vec![final_events("user reply")]),
            tools: ToolSet::default(),
        },
    });
    let (host, connection, target) = host_fixture(resources.clone()).await;
    let caller = connection.caller();
    let mut req = delegate(&target, "task to remove");
    req.model = Some("test/refuse".parse().unwrap());
    let id = host
        .session_delegate(&caller, req)
        .unwrap()
        .result
        .task_message_id;
    tokio::time::timeout(Duration::from_secs(5), resources.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let updates = host.session_states(&caller, &target).unwrap();
    host.input_remove(
        &caller,
        InputRemoveRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            message_id: id.clone(),
            expected_controller_revision: None,
        },
    )
    .unwrap();
    host.send(
        &caller,
        SendMessage::new(
            message("new business", MessageMode::FollowUp),
            target.clone(),
        ),
    )
    .unwrap();
    resources.release.add_permits(1);
    settled(updates).await;
    let snapshot = host.collaboration.task_snapshot(&id).unwrap();
    assert_eq!(
        snapshot.execution,
        DelegationExecutionStatus::NotExecuted {}
    );
    assert!(
        snapshot
            .fault
            .as_ref()
            .and_then(Fault::diagnostic_id)
            .is_some()
    );
    assert_eq!(
        snapshot.fault.unwrap().kind(),
        Some(FaultKind::SessionInputNotFound)
    );
    let owner = host.session(&caller, &target).unwrap();
    let turns = owner.turns(&caller).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].config, owner.info(&caller).unwrap().config);
    assert_eq!(turns[0].outcome, Some(TurnOutcome::Completed));
}

#[tokio::test]
async fn automation_root_delegation_has_real_team_and_exact_cancellation() {
    let consumed = Arc::new(Semaphore::new(0));
    let resources = Arc::new(CaptureCaller {
        caller: Resources {
            model: Arc::new(PartialUntilCancelled {
                descriptor: model(vec![]).descriptor.clone(),
                consumed_delta: consumed.clone(),
            }),
            tools: ToolSet::default(),
        },
        child: Resources {
            model: model(vec![
                final_events("child result"),
                final_events("ordinary inbox continuation"),
            ]),
            tools: ToolSet::default(),
        },
        capability: Mutex::new(None),
    });
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open_persistent(
        dir.path(),
        crate::HostSettings {
            name: "root delegation".into(),
        },
        resources.clone(),
    )
    .await
    .unwrap();
    let human = host.connect().unwrap();
    let caller = human.caller();
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "root worker".into(),
                mode: StorageMode::Persistent,
                config: AgentConfig::default(),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let agent = created.agent_id.unwrap();
    let target: SessionTarget = created.session_id.unwrap().into();
    let session = host.session(&caller, &target).unwrap();
    let base = session.info(&caller).unwrap().config;
    let connection = |allow_root_delegate, instance| {
        session
            .access
            .connect_automation(
                Arc::new(crate::control::AutomationPolicy {
                    id: "scheduler".parse().unwrap(),
                    agents: BTreeSet::from([agent.clone()]),
                    allow_steer: false,
                    allow_delegate: false,
                    allow_root_delegate,
                    allow_message_events: true,
                    allow_output_events: false,
                }),
                0,
                crate::extensions::ExtensionInstanceId(instance),
            )
            .unwrap()
    };
    let denied = connection(false, 1);
    let granted = connection(true, 2);
    let auto = granted.caller();
    let mut req = delegate(&target, "check occurrence");
    req.binding = BindingExpectation::Revision {
        binding_revision: 0,
    };
    req.message_id = Some(MessageId::new().unwrap());
    req.allow_delegation = Some(true);
    req.model = Some("test/model".parse().unwrap());
    req.reasoning = Some(ReasoningPreference::High);
    assert_eq!(
        host.session_delegate(&denied.caller(), req.clone())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    let mut invalid = req.clone();
    invalid.target = SessionId::new().unwrap().into();
    assert_eq!(
        host.session_delegate(&auto, invalid).unwrap_err().kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    let receipt = host.session_delegate(&auto, req.clone()).unwrap();
    let mid = receipt.result.task_message_id.clone();
    assert_eq!(
        receipt
            .result
            .snapshot
            .automation_id
            .as_ref()
            .unwrap()
            .as_str(),
        "scheduler"
    );
    assert!(receipt.result.snapshot.caller.is_none() && receipt.result.snapshot.origin.is_none());
    assert!(receipt.result.snapshot.parent_task_message_id.is_none());
    assert_eq!(
        receipt.result.snapshot.delivery,
        DelegationDeliveryStatus::NotApplicable {}
    );
    assert_eq!(
        host.session_delegate(&auto, req.clone())
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionInputInvalid)
    );
    let mut duplicate = req.clone();
    duplicate.message_id = Some(MessageId::new().unwrap());
    assert_eq!(
        host.session_delegate(&auto, duplicate).unwrap_err().kind(),
        Some(FaultKind::SessionInputInvalid)
    );
    tokio::time::timeout(Duration::from_secs(5), consumed.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let cap = resources.capability.lock().unwrap().clone().unwrap();
    let root = host.collaboration.task_snapshot(&mid).unwrap();
    let turn = root.execution.turn_id().unwrap().clone();
    assert_eq!(
        root.execution,
        DelegationExecutionStatus::Running {
            turn_id: turn.clone()
        }
    );
    let selected = session.turn_info(&caller, &turn).unwrap().config;
    assert_eq!(selected.model, req.model.unwrap());
    assert_eq!(selected.reasoning, ReasoningPreference::High);
    assert_eq!(session.info(&caller).unwrap().config, base);
    let (child_receipt, child) = cap
        .create_session_for_collaboration(
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: cap.source().host_id.clone(),
                    agent_id: agent.clone(),
                },
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: None,
            },
            None,
            Some("inspect one leaf".into()),
            Some(false),
            ToolCallRef {
                turn_id: turn.clone(),
                tool_call_id: ToolCallId::new("leaf-call").unwrap(),
            },
        )
        .await
        .unwrap();
    let child = child.unwrap();
    assert_eq!(child.parent_task_message_id.as_ref(), Some(&mid));
    assert_eq!(child.caller.as_ref().unwrap().session_id, target.session_id);
    assert!(child.automation_id.is_none());
    settled(
        cap.subscribe_session_for_wait(&child_receipt.session_id.unwrap())
            .unwrap(),
    )
    .await;
    let leaf = host
        .collaboration
        .task_snapshot(&child.task_message_id)
        .unwrap();
    assert!(matches!(
        leaf.execution,
        DelegationExecutionStatus::Completed { .. }
    ));
    assert!(matches!(
        leaf.delivery,
        DelegationDeliveryStatus::Accepted { .. }
    ));
    let updates = host.session_states(&caller, &target).unwrap();
    let cancel = host
        .turn_cancel(
            &auto,
            TurnCancelRequest {
                target: target.clone(),
                binding: BindingExpectation::Revision {
                    binding_revision: 0,
                },
                operation_id: OperationId::new().unwrap(),
                turn_id: turn,
                keep_inbox: true,
            },
        )
        .unwrap();
    assert!(cancel.result.cancel_claimed);
    settled(updates).await;
    let root = host.collaboration.task_snapshot(&mid).unwrap();
    assert!(matches!(
        root.execution,
        DelegationExecutionStatus::Cancelled { .. }
    ));
    assert_eq!(root.delivery, DelegationDeliveryStatus::NotApplicable {});
    assert_eq!(session.info(&caller).unwrap().config, base);
    session
        .access
        .revoke_automation_instance(0, crate::extensions::ExtensionInstanceId(2));
    let mut revoked = delegate(&target, "new occurrence");
    revoked.binding = BindingExpectation::Revision {
        binding_revision: 0,
    };
    revoked.message_id = Some(MessageId::new().unwrap());
    assert!(host.session_delegate(&auto, revoked).is_err());
}
