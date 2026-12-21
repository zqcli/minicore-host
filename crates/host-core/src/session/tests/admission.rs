use super::*;

struct GatedPrefix {
    resources: Resources,
    callbacks: AtomicUsize,
    entered: Semaphore,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    refreshed: AtomicBool,
    bound: Mutex<Option<bool>>,
}

impl ResourceResolver for GatedPrefix {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.resources.validate(config)
    }

    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        *self.bound.lock().unwrap() = Some(self.refreshed.load(Ordering::SeqCst));
        self.resources.resolve(config)
    }

    fn invalidate_session_prefix(&self, _: &SessionId) {
        if self.callbacks.fetch_add(1, Ordering::SeqCst) != 0 {
            return;
        }
        self.entered.add_permits(1);
        self.release.lock().unwrap().recv().unwrap();
        self.refreshed.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_manual_completion_fences_turn_binding_until_prefix_refresh() {
    let (release, gate) = std::sync::mpsc::channel();
    let resolver = Arc::new(GatedPrefix {
        callbacks: AtomicUsize::new(0),
        resources: Resources {
            model: model(vec![final_events("fresh")]),
            tools: ToolSet::default(),
        },
        entered: Semaphore::new(0),
        release: Mutex::new(gate),
        refreshed: AtomicBool::new(false),
        bound: Mutex::new(None),
    });
    let fixture = setup(resolver.clone(), |inner| inner);
    install_metadata_owner(&fixture);
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    session
        .control(
            &caller,
            SessionControlRequest {
                binding: BindingExpectation::Current {},
                target: (&session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            SessionControlAction::Load,
        )
        .unwrap();
    until(&fixture, |s| s.transcript.loaded && !s.runner.preparing).await;
    session
        .compact(
            &caller,
            CompactRequest {
                binding: BindingExpectation::Current {},
                target: (&session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        resolver.entered.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    assert!(matches!(
        session
            .context(&caller)
            .await
            .unwrap()
            .data
            .compaction
            .unwrap()
            .state,
        CompactionState::Finished {
            result: CompactionOutcome::Unchanged {}
        }
    ));
    send(&fixture, "during prefix refresh");
    // Finishing an overlapping update must not drop the compaction fence.
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        session.update_control(&caller, prompt_update(session)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(resolver.callbacks.load(Ordering::SeqCst), 2);
    {
        let s = session.lock();
        assert!(s.inbox.has_any_input());
        assert!(!s.runner.driver_running);
    }
    assert_eq!(*resolver.bound.lock().unwrap(), None);
    release.send(()).unwrap();
    until(&fixture, |s| {
        s.runner.last_outcome == Some(TurnOutcome::Completed)
    })
    .await;
    assert_eq!(*resolver.bound.lock().unwrap(), Some(true));
}

struct ReentrantInvalidation {
    session: Weak<SessionController>,
    observed: Mutex<Option<(BindingRevision, Option<u64>)>>,
}

impl ResourceResolver for ReentrantInvalidation {
    fn validate(&self, _: &SessionConfig) -> Result<(), Fault> {
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        panic!("metadata changes do not prepare a Turn")
    }
    fn invalidate_session_prefix(&self, _: &SessionId) {
        let session = self.session.upgrade().unwrap();
        let snapshot = {
            let s = session
                .state
                .try_lock()
                .expect("resolver may reenter the Session");
            (s.binding.binding_revision, s.rebind_barrier)
        };
        *self.observed.lock().unwrap() = Some(snapshot);
        panic!("injected resolver panic after a successful reentrant read")
    }
}

fn idle_fixture() -> (Fixture, AgentId) {
    let fixture = setup(
        Arc::new(Resources {
            model: model(Vec::new()),
            tools: ToolSet::default(),
        }),
        |inner| inner,
    );
    install_metadata_owner(&fixture);
    let target = AgentId::new().unwrap();
    let host = &fixture.host_store;
    host.agent(target.clone(), StorageMode::Persistent)
        .save(&AgentRecord::new(
            target.clone(),
            host.id().clone(),
            AgentData {
                configuration: crate::storage::AgentConfiguration::Inline {
                    name: "rebind target".into(),
                    config: AgentConfig::default(),
                },
                mode: StorageMode::Persistent,
                config_revision: 1,
            },
        ))
        .unwrap();
    (fixture, target)
}

#[tokio::test]
async fn rebind_fences_admission_and_only_matching_owner_can_release() {
    let (fixture, target) = idle_fixture();
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    let current = BindingExpectation::Current {};
    session.set_initial_delivery_pending(true);
    assert!(
        matches!(session.try_acquire_rebind_barrier(1,current),Err(f) if f.kind()==Some(FaultKind::SessionBusy))
    );
    session.set_initial_delivery_pending(false);
    let preview = session.preview_rebind_state(&caller).unwrap();
    assert!(!preview.cold_loaded);
    assert_eq!(
        (preview.history_position, preview.route_generation),
        (None, None)
    );
    assert_eq!(preview.coverage, ExternalHistoryCoverage::Unknown {});
    let before = session.try_acquire_rebind_barrier(2, current).unwrap();
    session.release_rebind_barrier(1);
    assert_eq!(
        session.check_binding_owned(current).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    let message = MessageInput {
        message_id: MessageId::new().unwrap(),
        text: "fenced message".into(),
        mode: MessageMode::FollowUp,
        in_reply_to: None,
    };
    assert_eq!(
        session.send(&caller, message).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    assert!(!session.lock().inbox.has_any_input());
    let (_, eof, _, _) = session.load_cold_history_for_rebind(2).await.unwrap();
    assert_eq!(eof, 0);
    let plan = session
        .prepare_rebind_record(2, &target, 1, before.config.clone(), eof)
        .unwrap();
    session
        .persist_rebind_record(plan.record.clone())
        .await
        .unwrap();
    let resolver = Arc::new(ReentrantInvalidation {
        session: Arc::downgrade(session),
        observed: Mutex::new(None),
    });
    *session.resources.lock().unwrap() = Some(resolver.clone().into());
    session.commit_rebind_in_memory(
        2,
        target.clone(),
        1,
        Arc::new(Mutex::new((Role::default(), String::new()))),
        Arc::new(AtomicBool::new(true)),
        2,
        before.config,
        plan.record,
    );
    assert_eq!(*resolver.observed.lock().unwrap(), None);
    assert_eq!(
        session.check_binding_owned(current).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    session.finish_rebind_post_commit(2);
    assert_eq!(*resolver.observed.lock().unwrap(), Some((1, Some(2))));
    assert_eq!(session.info(&caller).unwrap().agent_id, target);
    assert_eq!(session.check_binding_owned(current).unwrap(), 1);
    assert_eq!(
        session
            .check_binding_owned(BindingExpectation::Revision {
                binding_revision: 0
            })
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionBindingConflict)
    );
    session.on_agent_enabled_changed(&before.agent_id, 0, 99, false, None);
    session.on_agent_enabled_changed(&target, 1, 1, false, None);
    assert_eq!(session.lock().binding.last_applied_agent_lifecycle_epoch, 2);
    assert_eq!(fixture.store.load().unwrap().agent_id, target);
}

#[tokio::test]
async fn uncertain_publication_requires_exact_operation_before_recovery() {
    let (fixture, target) = idle_fixture();
    let session = &fixture.session;
    let automation = automation_connection(&fixture);
    assert!(session.info(&automation.caller()).unwrap().origin.is_user());
    let current = BindingExpectation::Current {};
    let before = session.try_acquire_rebind_barrier(3, current).unwrap();
    let (_, eof, _, _) = session.load_cold_history_for_rebind(3).await.unwrap();
    let plan = session
        .prepare_rebind_record(3, &target, 1, before.config, eof)
        .unwrap();
    session.persist_rebind_record(plan.record).await.unwrap();
    let operation = OperationId::new().unwrap();
    session.mark_reconcile_required(
        3,
        operation.clone(),
        err(FaultKind::SessionHistoryWriteFailed, "injected sync fault"),
    );
    session.release_rebind_barrier(3);
    assert_eq!(
        session.info(&automation.caller()).unwrap_err().kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    let caller = fixture.connection.caller();
    let pending = || {
        let info = session.info(&caller).unwrap();
        let snapshot = session.snapshot(&caller).unwrap();
        assert_eq!(
            info.pending_reconcile_operation_id,
            snapshot.data.pending_reconcile_operation_id
        );
        info.pending_reconcile_operation_id
    };
    assert_eq!(pending().as_ref(), Some(&operation));
    assert_eq!(
        session.check_binding_owned(current).unwrap_err().kind(),
        Some(FaultKind::SessionReconcileRequired)
    );
    assert!(
        session
            .reconcile_from_disk(&OperationId::new().unwrap(), |_| panic!(
                "wrong operation must not resolve an Agent"
            ))
            .await
            .is_err()
    );
    assert_eq!(pending().as_ref(), Some(&operation));
    let result = session
        .reconcile_from_disk(&operation, |id| {
            assert_eq!(id, &target);
            Ok((
                1,
                Arc::new(Mutex::new((Role::default(), String::new()))),
                Arc::new(AtomicBool::new(true)),
                1,
            ))
        })
        .await
        .unwrap();
    assert_eq!(result.resolved_agent_id, target);
    assert_eq!(pending(), None);
    assert!(session.info(&caller).unwrap().origin.is_user());
    assert!(fixture.store.load().unwrap().data.origin.is_user());
    assert_eq!(
        session.info(&automation.caller()).unwrap_err().kind(),
        Some(FaultKind::HostAccessForbidden)
    );
    assert_eq!(session.check_binding_owned(current).unwrap(), 1);
}

fn prompt_update(session: &SessionController) -> SessionUpdateRequest {
    SessionUpdateRequest {
        target: (&session.id).into(),
        binding: BindingExpectation::Current {},
        operation_id: OperationId::new().unwrap(),
        expected_config_revision: 0,
        changes: SessionUpdateChanges {
            config: SessionConfigPatch {
                instructions: Some("new prompt".into()),
                ..Default::default()
            },
            title: NullablePatch::Unchanged,
        },
    }
}

#[tokio::test]
async fn restored_metadata_floor_and_update_survive_reentrant_resolver_panic() {
    let (fixture, _) = idle_fixture();
    let session = &fixture.session;
    session.seed_metadata_revision(832);
    session.seed_metadata_revision(42);
    assert_eq!(session.lock().metadata_revision, 832);
    let resolver = Arc::new(ReentrantInvalidation {
        session: Arc::downgrade(session),
        observed: Mutex::new(None),
    });
    *session.resources.lock().unwrap() = Some(resolver.clone().into());
    let caller = fixture.connection.caller();
    session
        .update_control(&caller, prompt_update(session))
        .await
        .unwrap();
    assert_eq!(*resolver.observed.lock().unwrap(), Some((0, None)));
    assert_eq!(
        session.info(&caller).unwrap().config.instructions,
        "new prompt"
    );
    assert_eq!(fixture.store.load().unwrap().data.config_revision, 1);
    let state = session.lock();
    assert_eq!(state.metadata.invalidating_prefix, 0);
    let labels = SessionController::labels_from_state(&state).unwrap();
    assert!(labels.metadata_revision > 832);
}

#[tokio::test]
async fn team_retirement_fences_load_resume_tree_and_metadata_before_claim() {
    let (fixture, _) = idle_fixture();
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    let binding = BindingExpectation::Current {};
    let control = |kind| {
        session.control(
            &caller,
            SessionControlRequest {
                binding,
                target: (&session.id).into(),
                operation_id: OperationId::new().unwrap(),
            },
            kind,
        )
    };
    let select = || SessionTreeSelectRequest {
        binding,
        anchor: None,
        edit_prompt: false,
    };
    session.begin_team_retire().unwrap();
    for fault in [
        control(SessionControlAction::Load).unwrap_err(),
        control(SessionControlAction::Resume).unwrap_err(),
        session.tree_select(&caller, select()).await.unwrap_err(),
        session
            .export_for_fork(&caller, None, binding)
            .await
            .unwrap_err(),
        session
            .update_control(&caller, prompt_update(session))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(fault.kind(), Some(FaultKind::SessionBusy));
    }
    {
        let s = session.lock();
        assert!(!s.transcript.loaded && !s.runner.preparing);
        assert!(s.runner.load_task.is_none() && s.runner.append_task.is_none());
        assert_eq!(s.metadata.update_saving, 0);
        assert!(SessionController::idle_for_reclaim_locked(&s));
    }
    session.end_team_retire();
    control(SessionControlAction::Load).unwrap();
    until(&fixture, |s| s.transcript.loaded && !s.runner.preparing).await;
    control(SessionControlAction::Unload).unwrap();
    control(SessionControlAction::Resume).unwrap();
    until(&fixture, |s| s.transcript.loaded && !s.runner.preparing).await;
    session.tree_select(&caller, select()).await.unwrap();
    assert!(
        session
            .export_for_fork(&caller, None, binding)
            .await
            .unwrap()
            .records
            .is_empty()
    );
    session
        .update_control(&caller, prompt_update(session))
        .await
        .unwrap();
}

#[tokio::test]
async fn team_retirement_fences_resume_of_unconfirmed_history() {
    use crate::backend::TestAppendFault;
    let (fixture, backend) = failure_setup(
        model(vec![final_events("retry the journal only")]),
        ToolSet::default(),
        vec![
            Some(TestAppendFault::Prefix(10)),
            Some(TestAppendFault::NoWrite),
            Some(TestAppendFault::NoWrite),
        ],
    );
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    send(&fixture, "fail then recover");
    until_blocked(&fixture).await;
    let appends = backend.appends.load(Ordering::SeqCst);
    session.begin_team_retire().unwrap();
    assert_eq!(
        session.resume(&caller).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    {
        let s = session.lock();
        assert_eq!(
            s.lifecycle.block_reason.as_ref().unwrap().kind(),
            Some(FaultKind::SessionHistoryWriteFailed)
        );
        assert!(s.transcript.flushed_position < s.transcript.position);
        assert!(!s.runner.preparing);
        assert!(SessionController::idle_for_reclaim_locked(&s));
    }
    assert_eq!(backend.appends.load(Ordering::SeqCst), appends);
    session.end_team_retire();
    session.resume(&caller).unwrap();
    until(&fixture, |s| {
        !s.runner.preparing && s.lifecycle.block_reason.is_none()
    })
    .await;
    assert_eq!(records(&fixture).len(), 3);
}

#[tokio::test]
async fn team_retirement_fences_new_inputs_and_rejects_queued_peer_work() {
    let (fixture, _) = idle_fixture();
    let session = &fixture.session;
    let caller = fixture.connection.caller();
    session.lock().lifecycle.paused = true;
    let input = || MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: "independent peer work".into(),
        in_reply_to: None,
    };
    session.begin_team_retire().unwrap();
    assert_eq!(
        session
            .compact(
                &caller,
                CompactRequest {
                    target: (&session.id).into(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                }
            )
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionBusy)
    );
    assert_eq!(
        session.send(&caller, input()).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    assert!(!session.lock().inbox.has_any_input());
    session.end_team_retire();
    session.send(&caller, input()).unwrap();
    assert_eq!(
        session.begin_team_retire().unwrap_err().kind(),
        Some(FaultKind::SessionTeamScopeActive)
    );
    session.begin_root_team_retire().unwrap();
    assert_eq!(
        session.send(&caller, input()).unwrap_err().kind(),
        Some(FaultKind::SessionBusy)
    );
    session.end_team_retire();
    session.send(&caller, input()).unwrap();
}
