//! Real owner tests. Only model calls and the resource preparation boundary are gated.
use crate::support::{
    gated_host::{Fixture, ModelCall, Resources},
    input_context,
};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_runtime::model::ModelMessage;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    sync::{Semaphore, mpsc},
    time::timeout,
};

#[path = "collaboration_v2/external.rs"]
mod external;

const LIMIT: Duration = Duration::from_secs(10);

fn operation() -> OperationId {
    OperationId::new().unwrap()
}
fn control(target: &SessionRef) -> SessionControlRequest {
    SessionControlRequest {
        target: target.into(),
        operation_id: operation(),
        binding: BindingExpectation::Current {},
    }
}
async fn create(f: &Fixture, mode: StorageMode) -> SessionRef {
    let mut config = AgentConfig::default();
    config.session_defaults.model = "fixture/default".parse().unwrap();
    config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    config.session_defaults.execution.compaction.enabled = false;
    let receipt = f
        .host
        .create_agent_async(
            &f.connection.caller(),
            AgentCreate {
                operation_id: operation(),
                name: "collaboration fixture".into(),
                mode,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}
async fn start(f: &mut Fixture, session: &SessionRef) -> ModelCall {
    f.send(session, "human input");
    f.next(session).await
}
fn origin(call: &ModelCall, id: &str) -> ToolCallRef {
    ToolCallRef {
        turn_id: call.source.turn.turn_id.clone(),
        tool_call_id: id.parse().unwrap(),
    }
}
fn delegate(
    call: &ModelCall,
    target: &SessionRef,
    id: &str,
    allow: bool,
) -> Result<MessageId, Fault> {
    call.capability
        .delegate_to_session(
            target.session_id.clone(),
            id.into(),
            None,
            None,
            Some(allow),
            origin(call, id),
        )
        .map(|(_, snapshot)| snapshot.task_message_id)
}
fn operator_request(target: &SessionRef) -> SessionDelegateRequest {
    SessionDelegateRequest {
        target: target.into(),
        binding: BindingExpectation::Current {},
        operation_id: operation(),
        message_id: None,
        text: "operator task".into(),
        model: None,
        reasoning: None,
    }
}
fn lookup(f: &Fixture, id: &MessageId) -> DelegationSnapshot {
    let facts = f
        .host
        .session_delegations(
            &f.connection.caller(),
            SessionDelegationsRequest {
                target: None,
                task_message_id: Some(id.clone()),
                operation_id: None,
            },
        )
        .unwrap();
    let Some(DelegationLookupStatus::Found { delegation }) = facts.lookup else {
        panic!("missing task {id}")
    };
    *delegation
}
fn input(call: &ModelCall) -> (input_context::Context, &str) {
    let Some(ModelMessage::User(text)) = call.request.messages().last() else {
        panic!("missing user input")
    };
    input_context::decode(text)
}
fn begin_shutdown(f: &Fixture, strategy: HostShutdownStrategy) {
    f.host
        .shutdown(
            &f.connection.caller(),
            HostShutdownRequest {
                operation_id: operation(),
                strategy,
            },
        )
        .unwrap();
}
async fn stopped(f: &Fixture) {
    let control = f.host.process_control();
    timeout(LIMIT, async {
        let mut state = control.snapshot().unwrap();
        while state.lifecycle != HostLifecycle::Stopped {
            assert!(state.shutdown_fault.is_none(), "{state:?}");
            state = control.changed(&state).await.unwrap();
        }
        assert!(state.shutdown_fault.is_none());
    })
    .await
    .expect("Host shutdown reached Stopped");
}
async fn force(f: &Fixture) {
    begin_shutdown(f, HostShutdownStrategy::Force);
    stopped(f).await;
}
async fn persistent(path: &Path) -> Fixture {
    let (calls, rx) = mpsc::unbounded_channel();
    let host = Host::open_persistent(
        path,
        HostSettings {
            name: "persistent collaboration".into(),
        },
        Arc::new(Resources { calls }),
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    Fixture {
        host,
        connection,
        calls: rx,
    }
}
async fn preview(f: &Fixture, source: &SessionRef, target: &SessionRef) -> SessionRebindPreview {
    f.host
        .session_rebind_preview(
            &f.connection.caller(),
            SessionRebindPreviewRequest {
                target: source.into(),
                target_agent_id: target.agent_id.clone(),
                overrides: Default::default(),
            },
        )
        .await
        .unwrap()
}
fn rebind(p: SessionRebindPreview) -> SessionRebindRequest {
    SessionRebindRequest {
        target: p.session_id.into(),
        operation_id: operation(),
        target_agent_id: p.target_agent_id,
        expected_host_incarnation: p.host_incarnation,
        expected_host_config_revision: p.host_config_revision,
        binding: BindingExpectation::Revision {
            binding_revision: p.binding_revision,
        },
        expected_session_config_revision: p.session_config_revision,
        expected_target_agent_config_revision: p.target_agent_config_revision,
        expected_route_generation: p.route_generation,
        expected_history_position: p.history_position,
        overrides: p.overrides,
    }
}

#[tokio::test]
async fn fixed_sessions_keep_identity_across_restart_and_close_authority_follows_the_creator() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = persistent(dir.path()).await;
    let a = create(&f, StorageMode::Persistent).await;
    let b = create(&f, StorageMode::Persistent).await;
    let automation_agent = create(&f, StorageMode::Persistent).await;
    let a_call = start(&mut f, &a).await;
    a_call.tool(
        "create-idle",
        json!({"action":"create","mode":"persistent","alias":"owned"}),
    );
    let a_call = f.next(&a).await;
    let owned = SessionRef {
        agent_id: a.agent_id.clone(),
        session_id: serde_json::from_value(a_call.last_tool_result()["session_id"].clone())
            .unwrap(),
    };
    assert_eq!(
        a_call
            .capability
            .session_info_by_id(&owned.session_id)
            .unwrap()
            .created_by_session_id
            .as_ref(),
        Some(&a.session_id)
    );
    assert_eq!(
        a_call
            .capability
            .close_session_for_collaboration(b.session_id.clone())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    let disposable = create(&f, StorageMode::Memory).await;
    a_call
        .capability
        .close_session_for_collaboration(disposable.session_id)
        .unwrap();
    a_call.tool(
        "send-fixed",
        json!({"action":"send","mode":"follow_up","target":b.session_id,"text":"ordinary"}),
    );
    let (a_call, b_call) = f.delegated_calls(&a).await;
    assert_eq!(b_call.source.session, b);
    assert_eq!(input(&b_call).1, "ordinary");
    assert!(b_call.capability.active_delegation_context().is_none());
    b_call.complete("received");
    f.finished(&b_call.source).await;
    a_call.complete("finished");
    f.finished(&a_call.source).await;
    begin_shutdown(&f, HostShutdownStrategy::Graceful);
    stopped(&f).await;
    drop(f);

    // Seed a separate Automation-origin Session through the real storage API.
    // It has no history, creator or active association at restart.
    let c = SessionRef {
        agent_id: automation_agent.agent_id.clone(),
        session_id: SessionId::new().unwrap(),
    };
    {
        let root = storage::DataRoot::acquire(dir.path()).unwrap();
        let store = root.host(a_call.source.host_id.clone());
        let mut data = store
            .session(automation_agent.session_id, StorageMode::Persistent)
            .load()
            .unwrap()
            .data;
        data.origin = SessionOrigin::Automation {
            automation_id: "fixture".parse().unwrap(),
        };
        store
            .session(c.session_id.clone(), StorageMode::Persistent)
            .create(&storage::SessionRecord::new(
                c.session_id.clone(),
                c.agent_id.clone(),
                data,
            ))
            .unwrap();
    }
    let mut f = persistent(dir.path()).await;
    let caller = f.connection.caller();
    let p = preview(&f, &owned, &b).await;
    let receipt = f.host.session_rebind(&caller, rebind(p)).await.unwrap();
    assert_eq!(receipt.result.binding_revision, 1);
    let mut stale = operator_request(&owned);
    stale.binding = BindingExpectation::Revision {
        binding_revision: 0,
    };
    assert_eq!(
        f.host.session_delegate(&caller, stale).unwrap_err().kind(),
        Some(FaultKind::SessionBindingConflict)
    );
    let mut parent = start(&mut f, &a).await;
    parent
        .capability
        .close_session_for_collaboration(owned.session_id)
        .unwrap();
    for target in [&b, &c] {
        let before = parent
            .capability
            .session_info_by_id(&target.session_id)
            .unwrap();
        assert_eq!(
            matches!(before.origin, SessionOrigin::Automation { .. }),
            target == &c
        );
        parent.tool(
            &format!("send-{}", target.session_id),
            json!({"action":"send","target":target.session_id,"text":"after restart"}),
        );
        let (next, ordinary) = f.delegated_calls(&a).await;
        assert_eq!(&ordinary.source.session, target);
        assert_eq!(ordinary.source.task_message_id, None);
        assert_eq!(input(&ordinary).1, "after restart");
        ordinary.complete("ordinary done");
        f.finished(&ordinary.source).await;
        next.tool(
            &format!("task-{}", target.session_id),
            json!({"action":"delegate","target":target.session_id,"text":"one task"}),
        );
        let (next, task) = f.delegated_calls(&a).await;
        let ctx = task.capability.active_delegation_context().unwrap();
        assert_eq!(
            task.source.task_message_id.as_ref(),
            Some(&ctx.task_message_id)
        );
        assert_eq!(ctx.caller.as_ref(), Some(&a));
        assert_eq!(
            next.last_tool_result()["task_message_id"],
            json!(ctx.task_message_id)
        );
        task.complete("task done");
        f.finished(&task.source).await;
        let after = next
            .capability
            .session_info_by_id(&target.session_id)
            .unwrap();
        assert_eq!(after.origin, before.origin);
        assert!(after.delegated_by.is_none() && after.created_by_session_id.is_none());
        assert_eq!(
            next.capability
                .close_session_for_collaboration(target.session_id.clone())
                .unwrap_err()
                .kind(),
            Some(FaultKind::HostAccessForbidden)
        );
        parent = next;
    }
    force(&f).await;
}

#[tokio::test]
async fn active_outgoing_work_blocks_rebind_and_route_selection_even_after_callers_turn() {
    let mut f = Fixture::new();
    let a = create(&f, StorageMode::Memory).await;
    let b = create(&f, StorageMode::Memory).await;
    let caller = f.connection.caller();
    let parent = start(&mut f, &a).await;
    let id = delegate(&parent, &b, "work", false).unwrap();
    let child = f.next(&b).await;
    parent.complete("launched");
    f.finished(&parent.source).await;
    for (source, destination) in [(&a, &b), (&b, &a)] {
        let p = preview(&f, source, destination).await;
        assert!(
            p.blocking_kinds
                .contains(&RebindBlockerKind::DelegationActive)
        );
        assert_eq!(
            f.host
                .session_rebind(&caller, rebind(p))
                .await
                .unwrap_err()
                .kind(),
            Some(FaultKind::SessionDelegationActive)
        );
    }
    assert_eq!(
        f.host
            .session_tree_select(
                &caller,
                &(&a).into(),
                SessionTreeSelectRequest {
                    binding: BindingExpectation::Current {},
                    anchor: None,
                    edit_prompt: false,
                }
            )
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionDelegationActive)
    );
    assert_eq!(
        lookup(&f, &id).execution.turn_id(),
        Some(&child.source.turn.turn_id)
    );
    force(&f).await;
}

struct PrepareGate {
    inner: Resources,
    entered: Semaphore,
    release: Semaphore,
    missing_model: AtomicBool,
}
impl ResourceResolver for PrepareGate {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.inner.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        self.inner.resolve(config)
    }
    fn resolve_for_turn<'a>(
        &'a self,
        config: &'a SessionConfig,
        binding: PreparedTurnBinding,
    ) -> ResourceFuture<'a> {
        Box::pin(async move {
            if config.model.as_str() != "fixture/default" {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                if config.model.as_str() == "fixture/bad"
                    && self.missing_model.load(Ordering::Acquire)
                {
                    return Err(Fault::new(
                        FaultKind::SessionResourceMissing,
                        "fixture model unavailable",
                    ));
                }
            }
            self.inner.resolve_for_turn(config, binding).await
        })
    }
}
impl PrepareGate {
    fn fixture() -> (Fixture, Arc<Self>) {
        let (calls, rx) = mpsc::unbounded_channel();
        let gate = Arc::new(Self {
            inner: Resources { calls },
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            missing_model: AtomicBool::new(true),
        });
        let host = Host::memory(gate.clone()).unwrap();
        let connection = host.connect().unwrap();
        (
            Fixture {
                host,
                connection,
                calls: rx,
            },
            gate,
        )
    }
    async fn preparing(&self) {
        timeout(LIMIT, self.entered.acquire())
            .await
            .expect("preparation entered")
            .unwrap()
            .forget();
    }
}
fn overridden(call: &ModelCall, target: &SessionRef, model: &str) -> MessageId {
    call.capability
        .delegate_to_session(
            target.session_id.clone(),
            "override".into(),
            None,
            Some(TurnModelOverride {
                model: Some(model.parse().unwrap()),
                reasoning: Some(ReasoningPreference::High),
            }),
            None,
            origin(call, "override"),
        )
        .unwrap()
        .1
        .task_message_id
}

#[tokio::test]
async fn human_input_during_preparation_does_not_inherit_or_consume_an_agent_override() {
    let (mut f, gate) = PrepareGate::fixture();
    let a = create(&f, StorageMode::Memory).await;
    let b = create(&f, StorageMode::Memory).await;
    let parent = start(&mut f, &a).await;
    let task = overridden(&parent, &b, "fixture/override");
    gate.preparing().await;
    let user_id = f.send(&b, "priority human input");
    gate.release.add_permits(1);
    let first = f.next(&b).await;
    assert_eq!(first.model.as_str(), "fixture/default");
    assert_eq!(first.request.reasoning(), ReasoningPreference::Auto);
    assert_eq!(input(&first).0.message_id, user_id);
    assert!(first.capability.active_delegation_context().is_none());
    first.complete("human done");
    gate.preparing().await;
    gate.release.add_permits(1);
    let second = f.next(&b).await;
    assert_eq!(second.model.as_str(), "fixture/override");
    assert_eq!(second.request.reasoning(), ReasoningPreference::High);
    assert_eq!(input(&second).0.message_id, task);
    assert_eq!(
        second
            .capability
            .session_info_by_id(&b.session_id)
            .unwrap()
            .config
            .model
            .as_str(),
        "fixture/default"
    );
    force(&f).await;
}

#[tokio::test]
async fn denied_override_and_stale_prepare_failure_cannot_block_or_pop_the_next_task() {
    for withdraw in [false, true] {
        let (mut f, gate) = PrepareGate::fixture();
        let a = create(&f, StorageMode::Memory).await;
        let b = create(&f, StorageMode::Memory).await;
        let parent = start(&mut f, &a).await;
        let bad = overridden(&parent, &b, "fixture/bad");
        gate.preparing().await;
        let good = delegate(&parent, &b, "next", false).unwrap();
        if withdraw {
            parent
                .capability
                .cancel_delegations(b.session_id.clone(), Some(bad.clone()))
                .unwrap();
        }
        gate.release.add_permits(1);
        let next = f.next(&b).await;
        assert_eq!(input(&next).0.message_id, good);
        assert_eq!(next.model.as_str(), "fixture/default");
        assert!(
            next.capability
                .session_state(&b)
                .unwrap()
                .data
                .block_reason
                .is_none()
        );
        let rejected = lookup(&f, &bad);
        assert_eq!(
            rejected.execution,
            DelegationExecutionStatus::NotExecuted {}
        );
        assert_eq!(
            rejected.fault.unwrap().kind(),
            Some(if withdraw {
                FaultKind::SessionInputNotFound
            } else {
                FaultKind::SessionResourceMissing
            })
        );
        assert!(matches!(
            rejected.delivery,
            DelegationDeliveryStatus::Accepted { .. }
        ));
        force(&f).await;
    }
}

#[tokio::test]
async fn cancelling_only_own_tasks_never_falls_back_to_the_current_human_turn() {
    let mut f = Fixture::new();
    let a = create(&f, StorageMode::Memory).await;
    let b = create(&f, StorageMode::Memory).await;
    let c = create(&f, StorageMode::Memory).await;
    let a = start(&mut f, &a).await;
    let c = start(&mut f, &c).await;
    let human = start(&mut f, &b).await;
    let first = delegate(&a, &b, "from-a", false).unwrap();
    let other = delegate(&c, &b, "from-c", false).unwrap();
    let cancelled = a
        .capability
        .cancel_delegations(b.session_id.clone(), None)
        .unwrap();
    assert_eq!(cancelled["cancelled_task_message_ids"], json!([first]));
    assert_eq!(
        lookup(&f, &first).execution,
        DelegationExecutionStatus::NotExecuted {}
    );
    assert_eq!(
        lookup(&f, &other).execution,
        DelegationExecutionStatus::Queued {}
    );
    human.capability.check_active().unwrap();
    human.complete("human completed");
    let survivor = f.next(&b).await;
    assert_eq!(input(&survivor).0.message_id, other);
    f.send(&b, "next human");
    survivor.complete("task completed");
    let next = f.next(&b).await;
    assert_eq!(input(&next).1, "next human");
    assert_eq!(
        c.capability
            .cancel_delegations(b.session_id.clone(), None)
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    next.capability.check_active().unwrap();
    next.complete("still alive");
    f.finished(&next.source).await;
    force(&f).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_delegations_are_cycle_checked_without_blocking_ordinary_steering() {
    let mut f = Fixture::new();
    let a = create(&f, StorageMode::Memory).await;
    let b = create(&f, StorageMode::Memory).await;
    let left = start(&mut f, &a).await;
    let right = start(&mut f, &b).await;
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let race = |call: &ModelCall, target: &SessionRef| {
        let cap = call.capability.clone();
        let target = target.session_id.clone();
        let origin = origin(call, "race");
        let gate = gate.clone();
        tokio::spawn(async move {
            gate.wait().await;
            cap.delegate_to_session(target, "race".into(), None, None, None, origin)
        })
    };
    let (ab, ba) = tokio::try_join!(race(&left, &b), race(&right, &a)).unwrap();
    let fault = match (ab, ba) {
        (Err(fault), Ok(_)) | (Ok(_), Err(fault)) => fault,
        pair => panic!("expected one admitted edge: {pair:?}"),
    };
    assert_eq!(fault.kind(), Some(FaultKind::SessionInputInvalid));
    assert!(fault.message().contains("cycle"));
    let mut wait_left = Box::pin(left.capability.wait_input());
    let mut wait_right = Box::pin(right.capability.wait_input());
    assert!(futures_util::poll!(&mut wait_left).is_pending());
    assert!(futures_util::poll!(&mut wait_right).is_pending());
    for (source, dest) in [(&left, &b), (&right, &a)] {
        source
            .capability
            .send_cross_session(
                dest.session_id.clone(),
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    text: "steer".into(),
                    mode: MessageMode::Steer,
                    in_reply_to: None,
                },
            )
            .unwrap();
    }
    timeout(LIMIT, async { tokio::try_join!(wait_left, wait_right) })
        .await
        .unwrap()
        .unwrap();
    force(&f).await;
}

#[tokio::test]
async fn delegation_depth_and_ancestor_checks_follow_task_lineage() {
    let (mut f, _) = Fixture::with_configuration(HostConfig {
        max_delegation_depth: std::num::NonZeroUsize::new(3).unwrap(),
        ..Default::default()
    });
    let a = create(&f, StorageMode::Memory).await;
    let b = create(&f, StorageMode::Memory).await;
    let c = create(&f, StorageMode::Memory).await;
    let d = create(&f, StorageMode::Memory).await;
    let first = start(&mut f, &a).await;
    delegate(&first, &b, "ab", true).unwrap();
    let second = f.next(&b).await;
    let middle = delegate(&second, &c, "bc", true).unwrap();
    let third = f.next(&c).await;
    assert!(delegate(&third, &d, "too-deep", true).is_err());
    delegate(&third, &d, "cd", false).unwrap();
    let last = f.next(&d).await;
    for (call, depth, allowed) in [(&second, 1, true), (&third, 2, true), (&last, 3, false)] {
        let ctx = call.capability.active_delegation_context().unwrap();
        assert_eq!((ctx.depth, ctx.allow_delegation), (depth, allowed));
    }
    // C finishes while its descendant D and the earlier A -> B edge are live.
    // Churn C's acknowledged results until the intermediate B -> C record is gone.
    third.complete("delegated to D");
    f.finished(&third.source).await;
    let caller = f.connection.caller();
    f.host.session_pause(&caller, control(&c)).unwrap();
    for _ in 0..MAX_SETTLED_PER_SESSION {
        let id = f
            .host
            .session_delegate(&caller, operator_request(&c))
            .unwrap()
            .result
            .task_message_id;
        f.host
            .input_remove(
                &caller,
                InputRemoveRequest {
                    target: (&c).into(),
                    operation_id: operation(),
                    binding: BindingExpectation::Current {},
                    message_id: id,
                    expected_controller_revision: None,
                },
            )
            .unwrap();
    }
    assert!(last.collaboration.task_snapshot(&middle).is_none());
    assert_eq!(
        last.capability
            .close_session_for_collaboration(a.session_id.clone())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    let e = create(&f, StorageMode::Memory).await;
    assert!(delegate(&last, &e, "no-grant", false).is_err());
    force(&f).await;
}

#[tokio::test]
async fn idle_create_checks_both_the_turn_grant_and_the_live_depth_before_reserving_aliases() {
    for granted in [false, true] {
        let (mut f, resources) = Fixture::with_configuration(HostConfig::default());
        let parent = create(&f, StorageMode::Memory).await;
        let child = create(&f, StorageMode::Memory).await;
        let caller = f.connection.caller();
        let origin = start(&mut f, &parent).await;
        delegate(&origin, &child, "dispatch", granted).unwrap();
        let mut call = f.next(&child).await;
        let task = call.capability.active_delegation_context().unwrap();
        assert_eq!((task.depth, task.allow_delegation), (1, granted));
        // A grant cannot be issued at the depth limit. Lower the live limit after
        // admission to exercise the depth check independently of the grant check.
        let rejection = if granted {
            let config = HostConfig {
                max_delegation_depth: std::num::NonZeroUsize::MIN,
                ..Default::default()
            };
            let prepared =
                PreparedHostConfiguration::new(config, resources, Vec::new(), None).unwrap();
            f.host
                .reload_configuration(&caller, 0, prepared)
                .await
                .unwrap();
            assert_eq!(
                call.capability.max_delegation_depth().unwrap().get(),
                task.depth
            );
            "delegation would exceed the maximum depth"
        } else {
            "current delegation does not permit a further delegation"
        };
        let agent = AgentRef {
            host_id: call.source.host_id.clone(),
            agent_id: child.agent_id.clone(),
        };
        for (id, args) in [
            ("named", json!({"action":"create","alias":"idle"})),
            ("unnamed", json!({"action":"create"})),
        ] {
            call.tool(id, args);
            call = f.next(&child).await;
            assert_eq!(call.last_tool_result()["error"]["message"], rejection);
            let sessions = f.host.sessions(&caller, &agent).unwrap();
            assert_eq!(sessions.len(), 1);
            assert_eq!(sessions[0].id, child.session_id);
            assert_eq!(
                call.collaboration.resolve_alias(&child.session_id, "idle"),
                None
            );
            assert_eq!(call.collaboration.inflight_work(), 0);
        }
        force(&f).await;
    }
}

#[tokio::test]
async fn initial_delegation_stays_first_after_blocked_preparation_and_explicit_resume() {
    let (mut f, gate) = PrepareGate::fixture();
    let root = create(&f, StorageMode::Memory).await;
    let parent = start(&mut f, &root).await;
    parent.tool(
        "create",
        json!({
            "action":"create", "text":"initial task", "model":"fixture/bad"
        }),
    );
    let parent = f.next(&root).await;
    let receipt = parent.last_tool_result();
    let task: MessageId = serde_json::from_value(receipt["task_message_id"].clone()).unwrap();
    let child = SessionRef {
        agent_id: root.agent_id.clone(),
        session_id: serde_json::from_value(receipt["session_id"].clone()).unwrap(),
    };
    gate.preparing().await;
    let caller = f.connection.caller();
    let mut states = f.host.session_states(&caller, &(&child).into()).unwrap();
    gate.release.add_permits(1);
    let blocked = timeout(LIMIT, async {
        loop {
            if let Some(reason) = states.snapshot().unwrap().data.block_reason {
                break reason;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("resource refusal blocks startup");
    assert_eq!(
        blocked.fault.unwrap().kind(),
        Some(FaultKind::SessionResourceMissing)
    );
    let human = f.send(&child, "ordinary input while blocked");
    assert_eq!(
        lookup(&f, &task).execution,
        DelegationExecutionStatus::Queued {}
    );
    assert!(states.snapshot().unwrap().data.block_reason.is_some());
    gate.missing_model.store(false, Ordering::Release);
    f.host.session_resume(&caller, control(&child)).unwrap();
    gate.preparing().await;
    gate.release.add_permits(1);
    let initial = f.next(&child).await;
    assert_eq!(input(&initial).0.message_id, task);
    assert_eq!(
        initial
            .capability
            .active_delegation_context()
            .unwrap()
            .task_message_id,
        task
    );
    initial.complete("initial task done");
    gate.preparing().await;
    gate.release.add_permits(1);
    let next = f.next(&child).await;
    assert_eq!(input(&next).0.message_id, human);
    assert!(next.capability.active_delegation_context().is_none());
    next.complete("human done");
    f.finished(&next.source).await;
    force(&f).await;
}

#[tokio::test]
async fn dropping_the_creation_wait_preserves_initial_priority_and_releases_the_reservation() {
    let (mut f, gate) = PrepareGate::fixture();
    let a = create(&f, StorageMode::Memory).await;
    let parent = start(&mut f, &a).await;
    let req = SessionCreate {
        target: AgentRef {
            host_id: parent.source.host_id.clone(),
            agent_id: a.agent_id.clone(),
        },
        operation_id: operation(),
        mode: Some(StorageMode::Memory),
        initial_message: None,
        overrides: Some(SessionOverrides(SessionConfigPatch {
            model: Some("fixture/held".parse().unwrap()),
            ..Default::default()
        })),
    };
    // On the current-thread runtime the owner cannot run until this wait yields.
    let mut creation = Box::pin(parent.capability.create_session_for_collaboration(
        req,
        Some("held".into()),
        Some("initial task".into()),
        None,
        origin(&parent, "create"),
    ));
    assert!(futures_util::poll!(&mut creation).is_pending());
    assert_eq!(parent.collaboration.inflight_work(), 1);
    drop(creation);
    gate.preparing().await;
    let id = parent
        .collaboration
        .resolve_alias(&a.session_id, "held")
        .unwrap();
    let b = SessionRef {
        session_id: id,
        agent_id: a.agent_id.clone(),
    };
    assert_eq!(parent.collaboration.inflight_work(), 0);
    let human = f.send(&b, "human arrived during preparation");
    gate.release.add_permits(1);
    let initial = f.next(&b).await;
    let ctx = initial.capability.active_delegation_context().unwrap();
    assert_eq!(input(&initial).1, "initial task");
    assert_eq!(ctx.caller.as_ref(), Some(&a));
    initial.complete("initial task done");
    gate.preparing().await;
    gate.release.add_permits(1);
    let next = f.next(&b).await;
    assert_eq!(input(&next).0.message_id, human);
    assert!(next.capability.active_delegation_context().is_none());
    assert!(matches!(
        lookup(&f, &ctx.task_message_id).delivery,
        DelegationDeliveryStatus::Accepted { .. }
    ));
    next.complete("human done");
    f.finished(&next.source).await;
    parent
        .capability
        .close_session_for_collaboration(b.session_id)
        .unwrap();
    force(&f).await;
}

#[tokio::test]
async fn idle_memory_caller_with_an_outgoing_task_survives_lru_pressure() {
    let mut f = Fixture::new();
    let root = create(&f, StorageMode::Memory).await;
    let target = create(&f, StorageMode::Memory).await;
    let creator = start(&mut f, &root).await;
    let idle = async |index: usize| {
        let (r, task) = creator
            .capability
            .create_session_for_collaboration(
                SessionCreate {
                    target: AgentRef {
                        host_id: creator.source.host_id.clone(),
                        agent_id: root.agent_id.clone(),
                    },
                    operation_id: operation(),
                    mode: Some(StorageMode::Memory),
                    initial_message: None,
                    overrides: None,
                },
                None,
                None,
                None,
                origin(&creator, &format!("idle-{index}")),
            )
            .await
            .unwrap();
        assert!(task.is_none());
        SessionRef {
            agent_id: r.agent_id,
            session_id: r.session_id.unwrap(),
        }
    };
    let caller = idle(0).await;
    let parent = start(&mut f, &caller).await;
    let id = delegate(&parent, &target, "outgoing", false).unwrap();
    let running = f.next(&target).await;
    parent.complete("dispatched");
    f.finished(&parent.source).await;
    let oldest = idle(1).await;
    for index in 2..=DEFAULT_MAX_RETAINED_MEMORY_SESSIONS + 1 {
        idle(index).await;
    }
    timeout(LIMIT, async {
        while creator
            .capability
            .session_info_by_id(&oldest.session_id)
            .is_ok()
            || creator.collaboration.inflight_work() != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("idle overflow reclaimed");
    assert!(
        creator
            .capability
            .session_info_by_id(&caller.session_id)
            .is_ok()
    );
    running.complete("still deliverable");
    let handoff = f.next(&caller).await;
    assert_eq!(input(&handoff).0.in_reply_to.as_ref(), Some(&id));
    force(&f).await;
}

#[tokio::test]
async fn stopped_agent_preserves_a_queued_delegation_until_one_restart() {
    let mut f = Fixture::new();
    let target = create(&f, StorageMode::Memory).await;
    let caller = f.connection.caller();
    let agent = AgentRef {
        host_id: f.host.info(&caller).unwrap().host_id,
        agent_id: target.agent_id.clone(),
    };
    f.host.session_pause(&caller, control(&target)).unwrap();
    let task = f
        .host
        .session_delegate(&caller, operator_request(&target))
        .unwrap()
        .result
        .task_message_id;
    f.host
        .agent_stop(
            &caller,
            AgentStopRequest {
                target: agent.clone(),
                operation_id: operation(),
            },
        )
        .unwrap();
    timeout(LIMIT, async {
        while f.host.agent_info(&caller, &agent).unwrap().lifecycle != AgentLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued work must not prevent Agent stop");
    assert_eq!(
        lookup(&f, &task).execution,
        DelegationExecutionStatus::Queued {}
    );
    f.host
        .agent_start(
            &caller,
            AgentStartRequest {
                target: agent,
                operation_id: operation(),
            },
        )
        .unwrap();
    f.host.session_resume(&caller, control(&target)).unwrap();
    let call = f.next(&target).await;
    assert_eq!(input(&call).0.message_id, task);
    call.complete("executed exactly once");
    f.finished(&call.source).await;
    let history = crate::support::all_history(&f.host, &caller, &target)
        .await
        .unwrap();
    assert_eq!(history.iter().filter(|row| matches!(&row.item, HistoryItemData::User { message_id: Some(id), .. } if id == &task)).count(), 1);
    assert!(
        f.host
            .input_list(&caller, &(&target).into())
            .unwrap()
            .next_turn
            .is_empty()
    );
    force(&f).await;
}

#[tokio::test]
async fn shutdown_waits_for_cross_owner_handoff_and_settles_cleared_queues() {
    for strategy in [HostShutdownStrategy::Graceful, HostShutdownStrategy::Force] {
        let mut f = Fixture::new();
        let a = create(&f, StorageMode::Memory).await;
        let b = create(&f, StorageMode::Memory).await;
        let parent = start(&mut f, &a).await;
        let task = delegate(&parent, &b, "handoff", false).unwrap();
        let child = f.next(&b).await;
        parent.complete("waiting for result");
        f.finished(&parent.source).await;
        let queued = (strategy == HostShutdownStrategy::Force).then(|| {
            f.host
                .session_delegate(&f.connection.caller(), operator_request(&b))
                .unwrap()
                .result
                .task_message_id
        });
        begin_shutdown(&f, strategy);
        if strategy == HostShutdownStrategy::Graceful {
            child.complete("delivered before stop");
            let receipt = f.next(&a).await;
            assert_eq!(input(&receipt).0.in_reply_to.as_ref(), Some(&task));
            assert!(input(&receipt).1.contains("delivered before stop"));
            receipt.complete("ack");
        }
        stopped(&f).await;
        let snapshot = parent.collaboration.task_snapshot(&task).unwrap();
        assert!(snapshot.execution.is_terminal() && snapshot.delivery.is_settled());
        if let Some(id) = queued {
            let dropped = parent.collaboration.task_snapshot(&id).unwrap();
            assert_eq!(dropped.execution, DelegationExecutionStatus::NotExecuted {});
            assert!(dropped.fault.is_some());
        } else {
            assert!(matches!(
                snapshot.delivery,
                DelegationDeliveryStatus::Accepted { .. }
            ));
        }
    }
}
