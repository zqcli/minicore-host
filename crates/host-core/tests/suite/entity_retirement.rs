//! Independent acceptance checks: production Host/Journal/Runtime with a
//! deterministic in-process model fixture; no live provider or TUI coverage.
use crate::support::retirement as fixture;
use fixture::{create, input, request, resources, settings, until};
use minicore_host_core::*;
use minicore_host_protocol::*;
use std::sync::{Arc, atomic::Ordering};
use tokio::sync::Semaphore;

fn pause_session(host: &Host, caller: &CallerContext, target: &SessionRef) -> Result<(), Fault> {
    host.session_pause(
        caller,
        SessionControlRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .map(|_| ())
}
fn close_session(host: &Host, caller: &CallerContext, target: &SessionRef) -> Result<(), Fault> {
    host.session_close(
        caller,
        SessionCloseRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
        },
    )
    .map(|_| ())
}

#[tokio::test]
async fn closed_memory_sources_disappear_without_observer_retention() {
    let (resources, entered, release, calls) = resources();
    let host = Host::memory(resources).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, StorageMode::Memory).await;
    let observer = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    let message = input("memory body must not become a tombstone");
    host.send(&caller, SendMessage::new(message.clone(), target.clone()))
        .unwrap();
    entered.acquire().await.unwrap().forget();
    release.add_permits(1);
    let turn = crate::support::settled_turn_infos(&host, &caller, &target, 1)
        .await
        .pop()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        host.turn_result_snapshot(&caller, &SessionTarget::from(&target), &turn.id)
            .await
            .is_ok()
    );
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Open
    );
    close_session(&host, &caller, &target).unwrap();
    // Observer presence cannot keep closed memory registered or its bodies readable.
    until(|| {
        host.session_state(&caller, &SessionTarget::from(&target))
            .err()
    })
    .await;
    assert!(
        host.turn_result_snapshot(&caller, &SessionTarget::from(&target), &turn.id)
            .await
            .is_err()
    );
    assert!(
        host.input_list(&caller, &SessionTarget::from(&target))
            .is_err()
    );
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .is_err()
    );
    assert!(host.agents(&caller).unwrap().is_empty());
    drop(observer);
}

#[tokio::test]
async fn ordinary_memory_keeps_multiple_turns_and_cancelled_paused_backlog_until_close() {
    let (resources, entered, release, calls) = resources();
    let host = Host::memory(resources).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, StorageMode::Memory).await;
    host.send(
        &caller,
        SendMessage::new(input("first ordinary turn"), target.clone()),
    )
    .unwrap();
    entered.acquire().await.unwrap().forget();
    release.add_permits(1);
    crate::support::settled_turn_infos(&host, &caller, &target, 1).await;
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Open
    );
    host.send(
        &caller,
        SendMessage::new(input("second ordinary turn"), target.clone()),
    )
    .unwrap();
    entered.acquire().await.unwrap().forget();
    pause_session(&host, &caller, &target).unwrap();
    let queued = input("keep the accepted inbox");
    host.send(&caller, SendMessage::new(queued.clone(), target.clone()))
        .unwrap();
    assert!(
        host.session_cancel(
            &caller,
            SessionCancelRequest {
                binding: BindingExpectation::Current {},
                target: target.session_id.clone().into(),
                operation_id: OperationId::new().unwrap(),
                keep_inbox: true,
            }
        )
        .unwrap()
        .result
        .cancel_claimed
    );
    let turns = crate::support::settled_turn_infos(&host, &caller, &target, 2).await;
    let cancelled = turns.into_iter().last().unwrap();
    assert_eq!(cancelled.outcome, Some(TurnOutcome::Cancelled));
    assert!(
        host.turn_result_snapshot(&caller, &SessionTarget::from(&target), &cancelled.id)
            .await
            .is_ok()
    );
    let state = host
        .session_state(&caller, &SessionTarget::from(&target))
        .unwrap();
    assert_eq!(state.data.scheduling, Scheduling::Paused);
    assert_eq!(state.data.next_turn.len(), 1);
    assert_eq!(state.data.lifecycle, SessionLifecycle::Open);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let observer = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    close_session(&host, &caller, &target).unwrap();
    until(|| {
        host.session_state(&caller, &SessionTarget::from(&target))
            .err()
    })
    .await;
    assert!(observer.snapshot().is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(host.agents(&caller).unwrap().is_empty());
}

#[tokio::test]
async fn closing_memory_session_preserves_persistent_agent_and_sibling() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, _, _, _) = resources();
    let host = Host::open_persistent(directory.path(), settings(), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let result = host
        .create_agent_async(&caller, request(StorageMode::Persistent))
        .await
        .unwrap();
    let agent = AgentRef {
        host_id: result.host_id,
        agent_id: result.agent_id.unwrap(),
    };
    let sibling = result.session_id.unwrap();
    let created = host
        .create_session_async(
            &caller,
            SessionCreate {
                target: agent.clone(),
                operation_id: OperationId::new().unwrap(),
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: agent.agent_id.clone(),
        session_id: created.session_id.unwrap(),
    };
    let observer = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    close_session(&host, &caller, &target).unwrap();
    until(|| {
        host.session_state(&caller, &SessionTarget::from(&target))
            .err()
    })
    .await;
    assert!(observer.snapshot().is_err());
    let sessions = host.sessions(&caller, &agent).unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].id, sibling);
    assert_eq!(
        host.agent_info(&caller, &agent).unwrap().lifecycle,
        AgentLifecycle::Active
    );
    let saved: minicore_host_core::storage::AgentRecord = serde_json::from_slice(
        &std::fs::read(
            directory
                .path()
                .join("agents")
                .join(format!("{}.json", target.agent_id)),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(saved.id, agent.agent_id);
    assert!(
        !directory
            .path()
            .join("sessions")
            .join(target.session_id.to_string())
            .exists()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_close_races_new_session_admission_at_the_agent_boundary() {
    for _ in 0..32 {
        let (resources, _, _, _) = resources();
        let host = Host::memory(resources).unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let old = create(&host, &caller, StorageMode::Memory).await;
        let agent = AgentRef {
            host_id: host.info(&caller).unwrap().host_id,
            agent_id: old.agent_id.clone(),
        };
        let start = Arc::new(tokio::sync::Barrier::new(2));
        let creation = {
            let host = host.clone();
            let caller = caller.clone();
            let agent = agent.clone();
            let start = start.clone();
            tokio::spawn(async move {
                start.wait().await;
                host.create_session_async(
                    &caller,
                    SessionCreate {
                        operation_id: OperationId::new().unwrap(),
                        target: agent,
                        mode: Some(StorageMode::Memory),
                        overrides: None,
                        initial_message: None,
                    },
                )
                .await
            })
        };
        start.wait().await;
        close_session(&host, &caller, &old).unwrap();
        match creation.await.unwrap() {
            Ok(receipt) => {
                assert!(receipt.result.steps.session.succeeded());
                let current = SessionRef {
                    agent_id: agent.agent_id.clone(),
                    session_id: receipt.session_id.unwrap(),
                };
                assert!(
                    host.session_state(&caller, &SessionTarget::from(&current))
                        .is_ok()
                );
                assert_eq!(
                    host.agent_info(&caller, &agent).unwrap().lifecycle,
                    AgentLifecycle::Active
                );
                close_session(&host, &caller, &current).unwrap();
            }
            Err(fault) => assert!(
                matches!(
                    fault.kind(),
                    Some(FaultKind::HostAgentNotFound | FaultKind::AgentLifecycleUnavailable)
                ),
                "{fault:?}"
            ),
        }
        until(|| host.agents(&caller).unwrap().is_empty().then_some(())).await;
    }
}

struct ValidationGate {
    inner: Arc<dyn ResourceResolver>,
    enabled: std::sync::atomic::AtomicBool,
    entered: Semaphore,
    released: (std::sync::Mutex<bool>, std::sync::Condvar),
}
impl ResourceResolver for ValidationGate {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        // Deliberate test-only owner-boundary gate, not production I/O in validate.
        if self.enabled.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            let released = self.released.0.lock().unwrap();
            drop(
                self.released
                    .1
                    .wait_while(released, |released| !*released)
                    .unwrap(),
            );
        }
        self.inner.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        self.inner.resolve(config)
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn accepted_creation_prevents_empty_memory_agent_retirement() {
    let (resources, _, _, _) = resources();
    let gate = Arc::new(ValidationGate {
        inner: resources,
        enabled: false.into(),
        entered: Semaphore::new(0),
        released: (false.into(), std::sync::Condvar::new()),
    });
    let host = Host::memory(gate.clone()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let original = create(&host, &caller, StorageMode::Memory).await;
    let agent = AgentRef {
        host_id: host.info(&caller).unwrap().host_id,
        agent_id: original.agent_id.clone(),
    };
    gate.enabled.store(true, Ordering::SeqCst);
    let creation = {
        let host = host.clone();
        let caller = caller.clone();
        let agent = agent.clone();
        tokio::spawn(async move {
            host.create_session_async(
                &caller,
                SessionCreate {
                    operation_id: OperationId::new().unwrap(),
                    target: agent,
                    mode: None,
                    overrides: None,
                    initial_message: None,
                },
            )
            .await
        })
    };
    gate.entered.acquire().await.unwrap().forget();
    close_session(&host, &caller, &original).unwrap();
    assert!(host.agent_info(&caller, &agent).is_ok());
    assert!(host.sessions(&caller, &agent).unwrap().is_empty());
    *gate.released.0.lock().unwrap() = true;
    gate.released.1.notify_all();
    let accepted = creation.await.unwrap().unwrap();
    assert!(accepted.result.steps.session.succeeded());
    let target = SessionRef {
        agent_id: agent.agent_id,
        session_id: accepted.session_id.unwrap(),
    };
    assert!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .is_ok()
    );
    close_session(&host, &caller, &target).unwrap();
    until(|| host.agents(&caller).unwrap().is_empty().then_some(())).await;
}

#[test]
fn idle_memory_close_reclaims_without_a_tokio_executor() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (resources, _, _, _) = resources();
    let host = Host::memory(resources).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let created = runtime
        .block_on(host.create_agent_async(&caller, request(StorageMode::Memory)))
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    drop(runtime);
    assert!(tokio::runtime::Handle::try_current().is_err());
    let observer = host
        .session_states(&caller, &SessionTarget::from(&target))
        .unwrap();
    close_session(&host, &caller, &target).unwrap();
    assert!(
        host.session_state(&caller, &SessionTarget::from(&target))
            .is_err()
    );
    assert!(observer.snapshot().is_err());
    assert!(host.agents(&caller).unwrap().is_empty());
}

#[tokio::test]
async fn host_end_reclaims_memory_bodies_without_closing_persistent_sessions() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, entered, release, _) = resources();
    let host = Host::open_persistent(directory.path(), settings(), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let persistent = create(&host, &caller, StorageMode::Persistent).await;
    let memory = create(&host, &caller, StorageMode::Memory).await;
    let observer = host
        .session_states(&caller, &SessionTarget::from(&memory))
        .unwrap();
    let message = input("ephemeral body belongs only to this run");
    host.send(&caller, SendMessage::new(message.clone(), memory.clone()))
        .unwrap();
    entered.acquire().await.unwrap().forget();
    release.add_permits(1);
    let turn = crate::support::settled_turn_infos(&host, &caller, &memory, 1)
        .await
        .pop()
        .unwrap();
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Graceful,
        },
    )
    .unwrap();
    until(|| (host.info(&caller).unwrap().lifecycle == HostLifecycle::Stopped).then_some(())).await;
    assert!(observer.snapshot().is_err());
    assert!(
        crate::support::all_history(&host, &caller, &memory)
            .await
            .is_err()
    );
    assert!(
        host.input_list(&caller, &SessionTarget::from(&memory))
            .is_err()
    );
    assert!(
        host.turn_result_snapshot(&caller, &SessionTarget::from(&memory), &turn.id)
            .await
            .is_err()
    );
    assert_eq!(
        host.session_state(&caller, &SessionTarget::from(&persistent))
            .unwrap()
            .data
            .lifecycle,
        SessionLifecycle::Open
    );
    assert!(minicore_host_core::storage::DataRoot::acquire(directory.path()).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_async_closes_do_not_lose_retirement_handoffs() {
    let directory = tempfile::tempdir().unwrap();
    let (resources, entered, _, calls) = resources();
    let host = Host::open_persistent(directory.path(), settings(), resources)
        .await
        .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let original = create(&host, &caller, StorageMode::Persistent).await;
    let agent = AgentRef {
        host_id: host.info(&caller).unwrap().host_id,
        agent_id: original.agent_id,
    };
    let mut observations = Vec::new();
    let mut targets = Vec::new();
    for _ in 0..16 {
        let receipt = host
            .create_session_async(
                &caller,
                SessionCreate {
                    operation_id: OperationId::new().unwrap(),
                    target: agent.clone(),
                    mode: Some(StorageMode::Memory),
                    overrides: None,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        let target = SessionRef {
            agent_id: agent.agent_id.clone(),
            session_id: receipt.session_id.unwrap(),
        };
        observations.push(
            host.session_states(&caller, &SessionTarget::from(&target))
                .unwrap(),
        );
        host.send(
            &caller,
            SendMessage::new(input("ordinary active memory work"), target.clone()),
        )
        .unwrap();
        entered.acquire().await.unwrap().forget();
        targets.push(target);
    }
    let mut closes = Vec::new();
    for target in targets {
        let host = host.clone();
        let caller = caller.clone();
        closes.push(tokio::spawn(async move {
            close_session(&host, &caller, &target)
        }));
        tokio::task::yield_now().await;
    }
    for close in closes {
        close.await.unwrap().unwrap();
    }
    until(|| {
        host.sessions(&caller, &agent)
            .ok()
            .filter(|sessions| sessions.len() == 1)
    })
    .await;
    assert!(
        observations
            .iter()
            .all(|observer| observer.snapshot().is_err())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 16);
}
